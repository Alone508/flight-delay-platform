"""Low-latency inference for versioned Spark ML classifiers."""
import datetime as dt
import json
import math
import os
from contextlib import closing
from pathlib import Path

import mysql.connector
from kafka import KafkaConsumer

DEFAULT_MODEL = Path(__file__).resolve().parents[1] / "models/preflight-v4.json"


ROTATION = ["fleet_volume", "fleet_late", "fleet_backlog", "fleet_delay", "inbound_volume",
            "inbound_late", "inbound_pressure", "inbound_tight", "link_confidence", "turn_minutes",
            "incoming_delay", "turn_pressure", "incoming_arrived"]


def validate_policy(config):
    params = config["calibration"]
    if not (0 < config["watch_threshold"] < config["threshold"] < config["high_threshold"] < 1
            and len(params["intercepts"]) == 12 and 0 < params["slope"] < math.inf
            and all(map(math.isfinite, params["intercepts"]))):
        raise ValueError("invalid alert policy")


def load_model(path=DEFAULT_MODEL):
    model = json.loads(Path(path).read_text())
    if model.get("fallback") == "preflight-v3.2":
        backup = load_model(DEFAULT_MODEL.with_name("preflight-v3.2.json"))
        if set(model["horizons"]) != {"120", "30"}:
            raise ValueError("missing propagation horizon")
        for lead, part in model["horizons"].items():
            if part:
                validate_policy(part)
                part["backup"] = backup["horizons"][lead]
            else:
                model["horizons"][lead] = backup["horizons"][lead]
        return model
    if "base" not in model:
        return model
    # The policy references immutable local weights, never a path from an event.
    if model["base"] != "preflight-v3.1" or set(model["horizons"]) != {"120", "30"}:
        raise ValueError("unsupported calibration base or horizons")
    base = json.loads(DEFAULT_MODEL.with_name("preflight-v3.1.json").read_text())
    if base["version"] != model["base"]:
        raise ValueError("incorrect calibration base")
    for lead, config in model["horizons"].items():
        validate_policy(config)
        base["horizons"][lead].update(config)
    base["version"] = model["version"]
    return base


def utc(text):
    stamp = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("UTC timestamp requires an offset")
    return stamp.astimezone(dt.timezone.utc).replace(tzinfo=None)


def features(event):
    f = event["flight"]
    scheduled = dt.datetime.fromisoformat(event["scheduled_time"])
    issued = dt.datetime.fromisoformat(event["source_time"])
    lead = event["lead"]
    if lead not in (120, 30) or scheduled - issued != dt.timedelta(minutes=lead):
        raise ValueError("invalid forecast horizon")
    weather = event.get("weather") or {}
    if weather:
        expected = issued.replace(minute=0, second=0, microsecond=0) - dt.timedelta(hours=1)
        if dt.datetime.fromisoformat(event["weather_at"]) != expected:
            raise ValueError("weather must refer to the last completed hour")
    recent = event.get("recent") or {}
    count, late = recent.get("count", 0), recent.get("late", 0)
    if not 0 <= late <= count:
        raise ValueError("invalid observed departure counts")
    dynamic = {}
    rotation = event.get("rotation")
    if rotation is not None:
        if rotation.get("as_of") != event["source_time"]:
            raise ValueError("rotation observation time mismatch")
        for key in ROTATION:
            value = rotation.get(key)
            if not isinstance(value, (float, int)) or not math.isfinite(value) or value < 0:
                raise ValueError("invalid rotation feature " + key)
            if key in ("fleet_late", "fleet_backlog", "inbound_late", "inbound_tight",
                       "link_confidence", "incoming_arrived") and value > 1:
                raise ValueError("invalid rotation rate " + key)
            dynamic[key] = value
    for key in ("30", "60", "360", "severe"):
        n, delayed = recent.get(key, (0, 0))
        if not 0 <= delayed <= n:
            raise ValueError("invalid window counts")
        if key == "severe":
            dynamic["severe_rate"] = (delayed + .25) / (n + 5)
        else:
            dynamic["rate_" + key] = (delayed + .9) / (n + 5)
    dynamic["rate_trend"] = dynamic["rate_60"] - dynamic["rate_360"]
    return dict(**dynamic, temp=weather["temp"] if weather.get("temp") is not None else -99.,
                rain_3h=weather.get("rain_3h") or 0., wind_change=weather.get("wind_change") or 0.,
                lead=lead, recent_count=count, recent_rate=(late + 0.9) / (count + 5),
                clock=scheduled.hour, dow=scheduled.weekday(), season=scheduled.month,
                airline=f["airline"], origin=f["origin"], dest=f["dest"],
                hour=str(scheduled.hour), weekday=str(scheduled.weekday()), month=str(scheduled.month),
                distance=f["distance"], duration=f["crs_elapsed_time"], scheduled=f["scheduled"],
                wind=weather.get("wind") or 0., precip=weather.get("precip") or 0.,
                weather_missing=int(weather.get("wind") is None))


def tree_value(node, x):
    while isinstance(node, list):
        key, split, left, right = node
        node = left if x[key] <= split else right
    return node


def calibrate(raw, month, params):
    if not params or raw in (0., 1.):
        return raw
    z = params["slope"] * math.log(raw / (1 - raw)) + params["intercepts"][month - 1]
    return 1 / (1 + math.exp(-max(-700., min(700., z))))


def select_part(part, x):
    if "backup" in part and "fleet_volume" not in x:
        return part["backup"]
    return part


def probability(model, x):
    if model.get("schema") == 2:
        model = model["horizons"][str(x["lead"])]
    model = select_part(model, x)
    raw = raw_probability(model, x)
    return calibrate(raw, x["season"], model["calibration"]) if "calibration" in model else raw


def raw_probability(model, x):
    if model.get("kind") == "lightgbm":
        row = dict(x, route=x["origin"] + "/" + x["dest"],
                   carrier_origin=x["airline"] + "/" + x["origin"])
        for name, rates in model["history"].items():
            row[name + "_rate"] = rates.get(row[name], .18)
        margin = sum(tree_value(tree, row) for tree in model["trees"])
        return 1 / (1 + math.exp(-max(-700., min(700., margin))))
    if "ensemble" in model:
        return sum(part["weight"] * probability(part["model"], x) for part in model["ensemble"])
    if "trees" in model:
        raw = sum(w * tree_value(node, x) for w, node in zip(model["weights"], model["trees"]))
        if model["kind"] == "rf":
            return raw / sum(model["weights"])
        return 1 / (1 + math.exp(-2 * raw))
    z = model["intercept"] + sum(x[k] * v for k, v in model["numeric"].items())
    z += sum(v.get(x[k], 0.) for k, v in model["categories"].items())
    if not math.isfinite(z):
        raise ValueError("non-finite input")
    return 1 / (1 + math.exp(-max(-700., z)))


def apply(cur, event, model):
    run, seq = event.get("run_id") or "live", event["seq"]
    sent = utc(event["event_time"])
    flight = event["flight"]
    if event["event_type"] == "flight_plan":
        if event["scheduled_time"][:10] < model["valid_from"]:
            raise ValueError("event predates holdout period")
        selected = model["horizons"][str(event["lead"])] if model["schema"] == 2 else model
        x = features(event)
        selected = select_part(selected, x)
        version = model.get("fallback") if "fallback" in model and not selected.get("rotation") else model["version"]
        x["high_threshold"] = selected.get("high_threshold", 2 * selected["threshold"])
        raw = raw_probability(selected, x)
        score = calibrate(raw, x["season"], selected.get("calibration"))
        if "calibration" in selected:
            x.update(raw_score=raw, watch_threshold=selected["watch_threshold"])
        speed = float(event["speedup"]) if run != "live" else 1.
        if not math.isfinite(speed) or speed <= 0:
            raise ValueError("invalid clock rate")
        deadline = (sent + dt.timedelta(minutes=event["lead"] / speed)
                    if run != "live" else utc(event["departure_utc"]))
        cur.execute(
            "INSERT INTO preflight_score (run_id,seq,horizon,airline,fl_number,origin,dest,scheduled_time,"
            "issued_for,scored_at,deadline,speedup,model_version,score,threshold,features) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6),%s,%s,%s,%s,%s,%s) "
            "ON DUPLICATE KEY UPDATE seq=VALUES(seq)",
            (run, seq, event["lead"], x["airline"], flight["fl_number"], x["origin"], x["dest"],
             event["scheduled_time"], event["source_time"], deadline, speed, version,
             score, selected["threshold"], json.dumps(x, allow_nan=False)))
    elif event["event_type"] == "flight_status":
        cur.execute("INSERT INTO preflight_outcome (run_id,seq,departure_marker) VALUES (%s,%s,%s) "
                    "ON DUPLICATE KEY UPDATE departure_marker=COALESCE(departure_marker,VALUES(departure_marker))",
                    (run, seq, sent))
    else:
        cur.execute("INSERT INTO preflight_outcome (run_id,seq,result_at,arr_delay,cancelled,diverted) "
                    "VALUES (%s,%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE "
                    "arr_delay=IF(result_at IS NULL,VALUES(arr_delay),arr_delay),"
                    "cancelled=IF(result_at IS NULL,VALUES(cancelled),cancelled),"
                    "diverted=IF(result_at IS NULL,VALUES(diverted),diverted),"
                    "result_at=COALESCE(result_at,VALUES(result_at))",
                    (run, seq, sent, flight.get("arr_delay"), flight["cancelled"], flight["diverted"]))


def connect():
    return mysql.connector.connect(host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3306")), database=os.getenv("MYSQL_DATABASE", "flight_delay"),
        user=os.getenv("MYSQL_FLIGHT_USER", "flight"), password=os.environ["MYSQL_FLIGHT_PASSWORD"])


def main():
    model = load_model(os.getenv("PREFLIGHT_MODEL", DEFAULT_MODEL))
    configs = [model["horizons"][k] for k in ("120", "30")] if model["schema"] == 2 else [model]
    if model["schema"] not in (1, 2) or any(not 0 < item["threshold"] < 1 for item in configs):
        raise ValueError("unsupported model")
    consumer = KafkaConsumer(os.getenv("PREFLIGHT_TOPIC", "flight-events"),
                             bootstrap_servers="localhost:9092", group_id=os.getenv("PREFLIGHT_GROUP", "preflight-v1"),
                             auto_offset_reset="earliest", enable_auto_commit=False, value_deserializer=json.loads)
    print("serving", model["version"], flush=True)
    try:
        while True:
            batch = consumer.poll(timeout_ms=250, max_records=500)
            if not batch:
                continue
            events = [m.value for messages in batch.values() for m in messages
                      if m.value.get("event_type") in ("flight_plan", "flight_result") or
                      (m.value.get("event_type") == "flight_status" and m.value.get("forecast"))]
            if events:
                with closing(connect()) as conn, closing(conn.cursor()) as cur:
                    for event in events:
                        apply(cur, event, model)
                    conn.commit()
            consumer.commit()
    finally:
        consumer.close(autocommit=False)


if __name__ == "__main__":
    main()
