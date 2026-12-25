#!/usr/bin/env python3
"""航班事件回放器：把历史 CSV 压缩到墙钟时间轴，追加 JSON Lines。

event_time  = 实际发送时刻（UTC）
source_time = 原始航班计划起飞时间（机场当地时间）
speedup=1440 表示 1 个历史日压缩到 1 个现实分钟。

用法（先 source scripts/env.sh）：
  python -I collector/flight_replay.py --start-date 2019-01-01 --end-date 2019-01-10 --speedup 1440
  python -I collector/flight_replay.py --limit 100 --speedup 200000   # 快速联调
  python -I collector/flight_replay.py --reset                        # 新批次，保留已有日志
"""
from __future__ import annotations

import argparse
import select
from bisect import bisect_left
from collections import defaultdict
import datetime as dt
import json
import os
import sys
import uuid
import math
import fcntl
import hashlib
import pyarrow.dataset as ds
import time
from pathlib import Path

import pandas as pd

PROJECT_DIR = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
DEFAULT_CSV = os.environ.get("FLIGHT_CSV", str(PROJECT_DIR / "data/raw/flights_sample_3m.csv"))
DEFAULT_OUT = str(PROJECT_DIR / "data/logs/flight_events.log")
DEFAULT_OFFSET = str(PROJECT_DIR / "data/logs/flight_events.offset")
USECOLS = [
    "FL_DATE", "AIRLINE_CODE", "FL_NUMBER", "ORIGIN", "DEST", "CRS_DEP_TIME",
    "DEP_DELAY", "ARR_DELAY", "CANCELLED", "DIVERTED", "DISTANCE", "CRS_ELAPSED_TIME",
]


def log(msg: str) -> None:
    print(f"[replay {dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


def iso_z(t: dt.datetime) -> str:
    return t.astimezone(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def load_rows(csv_path: Path, start: str, end: str) -> pd.DataFrame:
    parts = []
    reader = pd.read_csv(
        csv_path,
        usecols=USECOLS,
        dtype=str,
        chunksize=500_000,
        keep_default_na=False,
        na_values=[""],
    )
    for chunk in reader:
        mask = (chunk["FL_DATE"] >= start) & (chunk["FL_DATE"] <= end)
        if mask.any():
            parts.append(chunk.loc[mask])
    if not parts:
        raise SystemExit(f"日期区间 {start} ~ {end} 内没有数据")
    df = pd.concat(parts, ignore_index=True)
    df["crs_dep_time"] = (
        df["CRS_DEP_TIME"].astype(str).str.strip().str.split(".").str[0].str.zfill(4)
    )
    df = df[df["crs_dep_time"].str.fullmatch(r"\d{4}")]
    df = df[(df["crs_dep_time"].str[2:].astype(int) < 60) & (df["crs_dep_time"].str[:2].astype(int) < 24)]
    df["source_dt"] = pd.to_datetime(
        df["FL_DATE"] + " " + df["crs_dep_time"], format="%Y-%m-%d %H%M", errors="coerce"
    )
    df = df.dropna(subset=["source_dt"])
    df["event_id"] = (
        df["FL_DATE"] + "|" + df["ORIGIN"] + "|" + df["FL_NUMBER"] + "|" + df["crs_dep_time"]
    )
    df = df.sort_values(["source_dt", "event_id"], kind="mergesort").reset_index(drop=True)
    log(f"载入 {len(df):,} 条事件（{df['source_dt'].min()} ~ {df['source_dt'].max()}）")
    if df.empty:
        raise SystemExit("无有效计划时间")
    return df


def num(v, default=0.0):
    try:
        if pd.isna(v) or v == "":
            return default
        x = float(v)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def build_event(row: pd.Series, event_time: dt.datetime) -> dict:
    src = row["source_dt"].to_pydatetime()
    return {
        "event_id": row["event_id"],
        "event_type": "flight_status",
        "event_time": iso_z(event_time),
        "source_time": src.isoformat(),
        "flight": {
            "fl_date": row["FL_DATE"],
            "airline": row["AIRLINE_CODE"],
            "fl_number": int(num(row["FL_NUMBER"], 0)),
            "origin": row["ORIGIN"],
            "dest": row["DEST"],
            "crs_dep_time": row["crs_dep_time"],
            "dep_delay": num(row["DEP_DELAY"], None),
            "arr_delay": num(row["ARR_DELAY"], None),
            "cancelled": int(num(row["CANCELLED"], 0)),
            "diverted": int(num(row["DIVERTED"], 0)),
            "distance": int(num(row["DISTANCE"], 0)),
            "crs_elapsed_time": num(row["CRS_ELAPSED_TIME"]),
        },
    }


def read_offset(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}


def history(df, path):
    files = sorted(path.glob("*.parquet"))
    if not files:
        log("缺少历史天气，天气字段将留空")
        return {}
    days = ds.field("fl_date")
    table = ds.dataset(files, format="parquet")
    columns = [c for c in ["origin", "fl_date", "dep_hour", "visib", "wind", "precip", "flight_category", "temp"] if c in table.schema.names]
    table = table.to_table(
        columns=columns,
        filter=(days >= (df.source_dt.min() - dt.timedelta(hours=5)).date().isoformat()) & (days <= df.FL_DATE.max()))
    result = {}
    for r in table.to_pylist():
        key = (r["origin"], r["fl_date"], r["dep_hour"])
        result[key] = {"visib": num(r["visib"], None), "wind": num(r["wind"], None),
                       "temp": num(r.get("temp"), None),
                       "precip": num(r.get("precip"), None), "flight_category": r["flight_category"]}
    return result


def save(path, state):
    state["updated_at"] = iso_z(dt.datetime.now(dt.timezone.utc))
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(state, allow_nan=False), encoding="utf-8")
    tmp.replace(path)


def timeline(df, predict):
    items = []
    for i, row in enumerate(df.itertuples()):
        when = row.source_dt
        items.append((when, 1, i, "flight_status", 0))
        if predict:
            for lead in (120, 30):
                items.append((when - dt.timedelta(minutes=lead), 0, i, "flight_plan", lead))
            # Use outcomes only to schedule the separate result, never to select plans.
            elapsed = num(row.CRS_ELAPSED_TIME) + num(row.ARR_DELAY)
            minutes = 0 if num(row.CANCELLED) else max(1, elapsed)
            items.append((when + dt.timedelta(minutes=minutes), 2, i, "flight_result", 0))
    return sorted(items)


def departure_index(df):
    """Prefix counts for prior flights, scoped to local day and origin, sorted by schedule."""
    index = defaultdict(lambda: ([], [0], [0]))
    for row in df.itertuples():
        delay = num(row.DEP_DELAY, None)
        if num(row.CANCELLED) or delay is None:
            continue
        times, late, severe = index[(row.FL_DATE, row.ORIGIN)]
        times.append(row.source_dt)
        late.append(late[-1] + int(delay >= 15))
        severe.append(severe[-1] + int(delay >= 60))
    return index


def recent_counts(index, row, when, dynamic=False):
    # Only include flights whose 15-minute delay status is already observable.
    times, late, severe = index[(row.FL_DATE, row.ORIGIN)]
    start = bisect_left(times, when - dt.timedelta(minutes=195))
    end = bisect_left(times, when - dt.timedelta(minutes=15))
    result = {"count": end - start, "late": late[end] - late[start]}
    if dynamic:
        for size in (30, 60, 360):
            first = bisect_left(times, when - dt.timedelta(minutes=size + 15))
            result[str(size)] = [end - first, late[end] - late[first]]
        first = bisect_left(times, when - dt.timedelta(minutes=240))
        last = bisect_left(times, when - dt.timedelta(minutes=60))
        result["severe"] = [last - first, severe[last] - severe[first]]
    return result


def plan_weather(weather, origin, obs):
    def lookup(hour):
        return weather.get((origin, hour.date().isoformat(), hour.hour))

    current = lookup(obs)
    if not current:
        return None
    previous = [lookup(obs - dt.timedelta(hours=h)) or {} for h in (1, 2)]
    rain = sum(hour.get("precip") or 0. for hour in [current, *previous])
    wind, old = current.get("wind"), previous[-1].get("wind")
    return dict(current, rain_3h=rain, wind_change=wind - old if None not in (wind, old) else 0.)


def forecast_event(row, when, kind, lead, weather, speedup):
    now = dt.datetime.now(dt.timezone.utc)
    if kind == "flight_plan":
        obs = when.floor("h") - dt.timedelta(hours=1)
        return dict(event_type=kind, event_id=row.event_id, source_time=when.isoformat(),
                    event_time=iso_z(now), scheduled_time=row.source_dt.isoformat(),
                    lead=lead, speedup=speedup, weather_at=obs.isoformat(),
                    weather=plan_weather(weather, row.ORIGIN, obs),
                    flight=dict(airline=row.AIRLINE_CODE, fl_number=int(num(row.FL_NUMBER)),
                                origin=row.ORIGIN, dest=row.DEST, distance=num(row.DISTANCE),
                                scheduled=int(row.scheduled), crs_elapsed_time=num(row.CRS_ELAPSED_TIME)))
    event = build_event(row, now)
    event.update(event_type=kind, source_time=when.isoformat(), forecast=True)
    if kind == "flight_status":
        event["flight"].pop("arr_delay")
    return event


def rotation_history(df, root):
    """Load only requested month partitions. A missing month uses the v3.2 scorer."""
    result = {}
    start, end = df.source_dt.min().normalize(), df.source_dt.max().normalize()
    for month in pd.period_range(start, end, freq="M"):
        for lead in (120, 30):
            path = root / str(lead) / f"{month}.parquet"
            if not path.exists():
                continue
            rows = pd.read_parquet(path, filters=[("fl_date", ">=", start), ("fl_date", "<=", end)])
            for row in rows.to_dict("records"):
                key = (lead, row.pop("fl_date").date().isoformat(), row.pop("airline"), row.pop("fl_number"),
                       row.pop("origin"), row.pop("dest"), row.pop("crs_dep_time"))
                result[key] = row
    return result


def attach_rotation(event, row, rotations):
    key = (event["lead"], row.FL_DATE, row.AIRLINE_CODE, event["flight"]["fl_number"],
           row.ORIGIN, row.DEST, row.crs_dep_time)
    if key in rotations:
        event["rotation"] = dict(rotations[key], as_of=event["source_time"])


def replay(df, out_path, offset_path, speedup, limit, loop, weather=None, reset=False, predict=False,
           rotation_dir=None, web_date=None):
    out_path.parent.mkdir(parents=True, exist_ok=True)
    offset_path.parent.mkdir(parents=True, exist_ok=True)
    weather = weather or {}
    if predict:
        if df.source_dt.min().year < 2023:
            raise ValueError("预测模式需使用 2023 年起的留出数据")
        rotations = rotation_history(df, rotation_dir) if rotation_dir else {}
        departures = departure_index(df)
        df = df.assign(scheduled=df.groupby(["ORIGIN", df.source_dt.dt.floor("h")])["event_id"].transform("size"))
    items = timeline(df, predict)
    with out_path.open("a", encoding="utf-8") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if web_date and reset and offset_path.exists() and not read_offset(offset_path).get("finished"):
            raise ValueError("已有未完成的回放")
        state = {} if reset else read_offset(offset_path)
        if web_date and not reset and (not state or state.get("web_date") != web_date):
            raise ValueError("回放日期或位点不匹配")
        if state.get("finished"):
            if not loop:
                log("已完成，重新开始请使用 --reset")
                return
            state = {}
        if state and not state.get("run_id"):
            raise SystemExit("旧版偏移文件，请使用 --reset 开始独立批次")
        if not state and offset_path.exists() and not reset and not loop:
            raise SystemExit("偏移文件损坏，请检查后使用 --reset")
        digest = hashlib.sha256(pd.util.hash_pandas_object(df, index=False).values.tobytes()).hexdigest()
        signature = [str(df.source_dt.min()), str(df.source_dt.max()), len(df), str(out_path.resolve()), digest]
        if predict and rotations:
            # Do not silently resume against different historical inputs.
            snapshot = hashlib.sha256()
            for key, values in sorted(rotations.items()):
                snapshot.update(json.dumps([key, values], sort_keys=True, allow_nan=False).encode())
            signature.append(snapshot.hexdigest())
        if state and (state["range"] != signature or state.get("predict", False) != predict):
            raise SystemExit("回放范围变化，请使用 --reset")
        while True:
            if not state:
                state = dict(run_id=uuid.uuid4().hex, range=signature, written=0, total=len(df),
                             started_at=iso_z(dt.datetime.now(dt.timezone.utc)), finished=False,
                             weather_matches=0, predict=predict, cursor=0, plans=0, results=0)
            if web_date:
                state["web_date"] = web_date
            start = state["written"]
            stop = min(start + limit, len(df)) if limit else len(df)
            state.update(speedup=speedup, status="RUNNING", resumed_at=iso_z(dt.datetime.now(dt.timezone.utc)))
            save(offset_path, state)
            try:
                cursor = state.get("cursor", start)
                anchor = items[cursor][0]
                clock = time.monotonic()
                for position in range(cursor, len(items)):
                    # A pause is acknowledged only between complete events.
                    if web_date and select.select([0], [], [], 0)[0]:
                        break
                    src, _, i, kind, lead = items[position]
                    row = df.iloc[i]
                    target = clock + (src - anchor).total_seconds() / speedup
                    while (wait := target - time.monotonic()) > 0:
                        if web_date:
                            if select.select([0], [], [], min(wait, 5))[0]:
                                break
                        else:
                            time.sleep(min(wait, 5))
                        if wait > 5:
                            save(offset_path, state)
                    if web_date and select.select([0], [], [], 0)[0]:
                        break
                    event = (forecast_event(row, src, kind, lead, weather, speedup) if predict
                             else build_event(row, dt.datetime.now(dt.timezone.utc)))
                    event.update(run_id=state["run_id"], seq=i + 1)
                    if kind == "flight_plan":
                        attach_rotation(event, row, rotations)
                        event["recent"] = recent_counts(departures, row, src, dynamic=True)
                    if kind == "flight_status":
                        current = weather.get((row.ORIGIN, row.FL_DATE, src.hour))
                        event["weather"] = {k: v for k, v in current.items() if k != "temp"} if current else None
                    fh.write(json.dumps(event, allow_nan=False) + "\n")
                    fh.flush()
                    state.update(cursor=position + 1, last_source_time=event["source_time"],
                                 last_event_id=event["event_id"], last_sent_at=event["event_time"],
                                 finished=position + 1 == len(items))
                    if kind == "flight_status":
                        state["written"] += 1
                        state["weather_matches"] += int(event["weather"] is not None)
                    else:
                        state["plans" if kind == "flight_plan" else "results"] += 1
                    save(offset_path, state)
                    if state["written"] == stop and stop < len(df):
                        break
            except (KeyboardInterrupt, Exception) as exc:
                state["status"] = "PAUSED" if isinstance(exc, KeyboardInterrupt) else "FAILED"
                save(offset_path, state)
                raise
            state["status"] = "FINISHED" if state["finished"] else "PAUSED"
            save(offset_path, state)
            log(f"{state['run_id']} {state['status']} {state['written']}/{len(df)}")
            if not loop or limit:
                return
            time.sleep(2)
            state = {}


def main() -> int:
    ap = argparse.ArgumentParser(description="Flight event replayer")
    ap.add_argument("--web", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--csv", default=DEFAULT_CSV)
    ap.add_argument("--start-date", default="2019-01-01")
    ap.add_argument("--end-date", default="2019-01-10")
    ap.add_argument("--speedup", type=float, default=1440.0,
                    help="历史秒 / 现实秒；1440 = 1 历史日/现实分钟")
    ap.add_argument("--limit", type=int, default=None, help="本轮最多写入条数")
    ap.add_argument("--predict", action="store_true", help="2023 年起启用计划、两次预测与到达结果")
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--reset", action="store_true")
    ap.add_argument("--output", default=DEFAULT_OUT)
    ap.add_argument("--offset-file", default=DEFAULT_OFFSET)
    ap.add_argument("--rotation-dir", type=Path, default=PROJECT_DIR / "data/rotation/features")
    ap.add_argument("--weather-dir", type=Path, default=PROJECT_DIR / "data/weather/parts")
    args = ap.parse_args()

    if not math.isfinite(args.speedup) or args.speedup <= 0 or (args.limit is not None and args.limit <= 0):
        ap.error("倍速和条数必须为正数")
    df = load_rows(Path(args.csv), args.start_date, args.end_date)
    replay(df, Path(args.output), Path(args.offset_file), args.speedup, args.limit, args.loop,
           history(df, args.weather_dir), args.reset, args.predict, args.rotation_dir,
           args.start_date if args.web else None)
    return 0


if __name__ == "__main__":
    sys.exit(main())
