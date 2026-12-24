"""Read-only audit of one paused or completed replay against MySQL and HBase."""
import argparse
import json
import sys
from contextlib import closing
from pathlib import Path

import happybase

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from spark.streaming.realtime_kpi import mysql_conn


def audit_predictions(cur, state):
    errors = []
    run = state["run_id"]
    cur.execute("SELECT COUNT(*) n, SUM(timely=0) late, SUM(score<0 OR score>1 OR "
                "TIMESTAMPDIFF(MINUTE,issued_for,scheduled_time)<>horizon) invalid "
                "FROM preflight_evaluation WHERE run_id=%s", (run,))
    scores = cur.fetchone()
    if scores["n"] != state["plans"] or scores["invalid"]:
        errors.append(f"plan count or score error: {scores}, sent={state['plans']}")
    cur.execute("SELECT COUNT(departure_marker) departures,COUNT(result_at) results "
                "FROM preflight_outcome WHERE run_id=%s", (run,))
    outcomes = cur.fetchone()
    if outcomes["departures"] != state["written"] or outcomes["results"] != state["results"]:
        errors.append(f"forecast outcome mismatch: {outcomes}")
    if state["finished"]:
        cur.execute("SELECT seq FROM preflight_evaluation WHERE run_id=%s GROUP BY seq "
                    "HAVING COUNT(*)<>2 OR COUNT(result_at)<>2 OR COUNT(departure_marker)<>2 LIMIT 1", (run,))
        if cur.fetchone() or scores["n"] != 2 * state["total"]:
            errors.append("incomplete plan/result pairs")
    print(f"forecast scores={scores['n']} late={scores['late'] or 0} results={outcomes['results']}")
    return errors


def audit(conn, table, state, parquet=None):
    errors = []
    run = state["run_id"]
    with closing(conn.cursor(dictionary=True)) as cur:
        if state.get("predict"):
            errors.extend(audit_predictions(cur, state))
        cur.execute("SELECT COUNT(*) n, MIN(seq) lo, MAX(seq) hi, SUM(weather_matched) weather "
                    "FROM replay_event WHERE run_id=%s", (run,))
        facts = cur.fetchone()
        n = facts["n"]
        if not n or n != state["written"] or facts["lo"] != 1 or facts["hi"] != n:
            errors.append(f"sequence/count: {facts}, sent={state['written']}")
        if facts["weather"] != state["weather_matches"]:
            errors.append("weather count mismatch")
        cur.execute("SELECT * FROM replay_kpi WHERE run_id=%s", (run,))
        windows = cur.fetchall()
        cur.execute("SELECT airport FROM replay_alert WHERE run_id=%s GROUP BY airport "
                    "HAVING SUM(recovered_at IS NULL)>1 OR MIN(samples)<5 OR "
                    "SUM((level='RECOVERED')<>(recovered_at IS NOT NULL))>0", (run,))
        for row in cur.fetchall():
            errors.append(f"alert lifecycle: {row}")
    if parquet:
        import pyarrow.dataset as ds
        # Batch directories are immutable except a retry of the same batch.
        dataset = ds.dataset(parquet.rstrip("/") + "/run_id=" + run, format="parquet", partitioning="hive")
        latest = {}
        for r in dataset.to_table().to_pylist():
            key = (r["airport"], r["stat_time"])
            if key not in latest or r["batch_id"] > latest[key]["batch_id"]:
                latest[key] = r
        for w in windows:
            r = latest.pop((w["airport"], w["stat_time"]), None)
            fields = ["departures", "delayed_flights", "cancelled", "avg_dep_delay"]
            if r is None or any(r[f] != w[f] for f in fields):
                errors.append(f"Parquet mismatch: {w['airport']} {w['stat_time']}")
        if latest:
            errors.append(f"extra Parquet windows: {len(latest)}")
    if sum(w["received"] for w in windows) != n:
        errors.append("window count mismatch")
    expected = {}
    for w in windows:
        key = f"{run}|{w['airport']}|{w['stat_time']:%Y-%m-%d %H:%M}".encode()
        expected[key] = (int(w["departures"]), int(w["delayed_flights"]), int(w["cancelled"]),
                         round(w["avg_dep_delay"], 2) if w["eligible"] else None)
    for key, cells in table.scan(row_prefix=(run + "|").encode()):
        actual = (int(cells[b"m:departures"]), int(cells[b"m:delayed"]), int(cells[b"m:cancelled"]),
                  float(cells[b"m:avg_dep_delay"]) if cells[b"m:avg_dep_delay"] else None)
        if expected.pop(key, None) != actual:
            errors.append(f"HBase mismatch: {key}")
    if expected:
        errors.append(f"missing HBase windows: {len(expected)}")
    print(f"run={run} received={n} windows={len(windows)} errors={len(errors)}")
    return errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--offset-file", type=Path, default=ROOT / "data/logs/flight_events.offset")
    parser.add_argument("--parquet", help="Optional local copy of the HDFS replay_kpi root")
    args = parser.parse_args()
    state = json.loads(args.offset_file.read_text())
    if not state.get("run_id"):
        sys.exit("尚无新版回放批次")
    with closing(mysql_conn()) as conn, closing(happybase.Connection("localhost", 9090)) as hb:
        errors = audit(conn, hb.table("airport_realtime"), state, args.parquet)
    if errors:
        sys.exit("\n".join(errors[:10]))
