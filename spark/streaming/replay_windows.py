"""Replay projections. Wall time controls delivery, source minutes drive statistics."""
from collections import defaultdict, deque
from contextlib import closing
from datetime import timedelta

import happybase

WINDOW = timedelta(minutes=60)
MIN_SAMPLES = 5


def episodes(rows, now, classify):
    """Rebuild in source order so late corrections and microbatch boundaries are immaterial."""
    recent = deque()
    active = None
    events = []
    count = delayed = total = 0
    # Evaluate expirations even in quiet minutes. A sparse window cannot sustain an alarm.
    arrivals = {r["stat_time"]: r for r in rows}
    times = set(arrivals) | {t + WINDOW for t in arrivals if t + WINDOW <= now}
    for minute in sorted(times):
        while recent and recent[0]["stat_time"] <= minute - WINDOW:
            old = recent.popleft()
            count -= old["eligible"]
            delayed -= int(old["delayed_flights"])
            total -= (old["avg_dep_delay"] or 0) * old["eligible"]
        row = arrivals.get(minute)
        if row:
            recent.append(row)
            count += row["eligible"]
            delayed += int(row["delayed_flights"])
            total += (row["avg_dep_delay"] or 0) * row["eligible"]
        avg = total / count if count else 0
        ratio = delayed / count if count else 0
        level = classify(avg, ratio) if count >= MIN_SAMPLES else "RECOVERED"
        if level == "RECOVERED":
            if active:
                active.update(recovered_at=minute, updated_time=minute, level=level)
                active = None
            continue
        if active is None:
            active = dict(alert_time=minute, recovered_at=None, triggers=0, peak_level=level)
            events.append(active)
        if level == "CRITICAL":
            active["peak_level"] = level
        active.update(updated_time=minute, level=level, samples=count, avg_delay=avg,
                      delayed_ratio=ratio, triggers=active["triggers"] + 1)
    return events


def project(conn, table, run, records, classify, write_airports):
    # One Spark writer. Rebuild episodes from immutable run facts, never increment on retry.
    with closing(conn.cursor(dictionary=True)) as cur:
        cur.executemany(
            "INSERT INTO replay_event (run_id,seq,event_id,airport,stat_time,sent_at,delay_minutes,"
            "cancelled,weather_matched,visib,wind,flight_category) VALUES "
            "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE seq=VALUES(seq)",
            records)
        cur.execute("SELECT * FROM replay_kpi WHERE run_id=%s ORDER BY stat_time", (run,))
        rows = cur.fetchall()
        changed = {(r[3], r[4]) for r in records}
        groups = defaultdict(list)
        snapshots = []
        for r in rows:
            airport, minute = r["airport"], r["stat_time"]
            groups[airport].append(r)
            if (airport, minute) in changed:
                snapshots.append((minute, run + "|" + airport, int(r["departures"]),
                                  int(r["delayed_flights"]), int(r["cancelled"]), r["avg_dep_delay"] or 0.0))
        write_airports(table, snapshots)
        cur.execute("DELETE FROM replay_alert WHERE run_id=%s", (run,))
        alerts = [(run, airport, e["alert_time"], e["updated_time"], e["recovered_at"], e["level"],
                   e["peak_level"], e["samples"], e["triggers"], e["avg_delay"], e["delayed_ratio"])
                  for airport, history in groups.items()
                  for e in episodes(history, rows[-1]["stat_time"], classify)]
        if alerts:
            cur.executemany("INSERT INTO replay_alert (run_id,airport,alert_time,updated_time,recovered_at,"
                            "level,peak_level,samples,triggers,avg_delay,delayed_ratio) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", alerts)
    return [(r["stat_time"], r["airport"], int(r["departures"]), int(r["delayed_flights"]),
             int(r["cancelled"]), r["avg_dep_delay"], float(r["ontime_rate"]) if r["ontime_rate"] is not None else None)
            for r in rows if (r["airport"], r["stat_time"]) in changed]


def process(batch, batch_id, connect, classify, write_airports, output):
    groups = defaultdict(list)
    for r in batch.collect():
        if len(r.run_id) != 32 or any(c not in "0123456789abcdef" for c in r.run_id):
            raise ValueError("invalid replay id")
        f, w = r.flight, r.weather
        delay = None if f.cancelled else f.dep_delay
        groups[r.run_id].append((r.run_id, r.seq, r.event_id, f.origin, r.source_minute, r.event_time,
                                 delay, f.cancelled, int(w is not None), w.visib if w else None,
                                 w.wind if w else None, w.flight_category if w else None))
    for run, records in groups.items():
        with closing(connect()) as conn, closing(happybase.Connection("localhost", 9090, timeout=30000)) as hb:
            updates = project(conn, hb.table("airport_realtime"), run, records, classify, write_airports)
            schema = ("stat_time timestamp, airport string, departures long, delayed_flights long, "
                      "cancelled long, avg_dep_delay double, ontime_rate double")
            # Replace only this microbatch on retry. Later batches can correct a minute.
            batch.sparkSession.createDataFrame(updates, schema).coalesce(1).write.mode("overwrite").parquet(
                f"{output}/run_id={run}/batch_id={batch_id}")
            conn.commit()
        print(f"[replay] batch={batch_id} run={run} inputs={len(records)}", flush=True)
