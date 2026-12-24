"""Regression tests for plan isolation, refresh, replay resume and result reconciliation."""
import datetime as dt
import json
import sys
import tempfile
import unittest
import uuid
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from collector.flight_replay import load_rows, replay
from spark.streaming.preflight import DEFAULT_MODEL, apply, connect, features, probability


class PreflightTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        csv = root / "schedule.csv"
        csv.write_text("FL_DATE,AIRLINE_CODE,FL_NUMBER,ORIGIN,DEST,CRS_DEP_TIME,DEP_DELAY,ARR_DELAY,"
                       "CANCELLED,DIVERTED,DISTANCE,CRS_ELAPSED_TIME\n"
                       "2023-01-02,AA,13,JFK,LAX,0010,5,15,0,0,2000,300\n"
                       "2023-01-02,AA,14,JFK,DEN,0040,,,1,0,1800,200\n")
        self.df = load_rows(csv, "2023-01-02", "2023-01-02")
        self.path = root / "events"
        self.offset = root / "state"
        self.model = json.loads(DEFAULT_MODEL.read_text())

    def play(self, limit=None):
        weather = {("JFK", "2023-01-01", 21): {"wind": 4., "precip": 1.},
                   ("JFK", "2023-01-01", 22): {"wind": 22., "precip": 4.}}
        replay(self.df, self.path, self.offset, 10000000, limit, False, weather, predict=True)
        return [json.loads(line) for line in self.path.read_text().splitlines()]

    def test_clock_and_resume(self):
        self.play(1)
        events = self.play()
        self.assertEqual(len(events), 8)
        self.assertEqual(len(set(e["run_id"] for e in events)), 1)
        self.assertEqual([e["source_time"] for e in events], sorted(e["source_time"] for e in events))
        for seq in (1, 2):
            first, second, status, result = [e for e in events if e["seq"] == seq]
            self.assertEqual([first["lead"], second["lead"]], [120, 30])
            self.assertEqual(first["flight"]["scheduled"], 2)
            self.assertEqual(result["event_type"], "flight_result")
            self.assertNotIn("arr_delay", status["flight"])
            for plan in (first, second):
                self.assertFalse({"dep_delay", "arr_delay", "cancelled", "diverted"} & plan["flight"].keys())
        self.assertEqual(json.loads(self.offset.read_text())["results"], 2)

    def test_time_boundary(self):
        a, b = [e for e in self.play() if e["seq"] == 1 and e["event_type"] == "flight_plan"]
        self.assertEqual(features(a)["wind"], 4.)
        self.assertEqual(features(b)["wind"], 22.)
        score = probability(self.model, features(a))
        self.assertNotEqual(score, probability(self.model, features(b)))
        a["flight"].update(arr_delay=500, dep_delay=500, cancelled=1)
        self.assertEqual(score, probability(self.model, features(a)))
        a["weather_at"] = a["scheduled_time"]
        with self.assertRaises(ValueError):
            features(a)

    def test_out_of_order_and_retry(self):
        # A private transaction is rolled back even when an assertion fails.
        events = self.play()
        run = uuid.uuid4().hex
        now = dt.datetime.now(dt.timezone.utc)
        with closing(connect()) as conn, closing(conn.cursor()) as cur:
            try:
                for e in reversed(events):
                    e.update(run_id=run, speedup=1, event_time=(now - dt.timedelta(minutes=5)).isoformat())
                    apply(cur, e, self.model)
                    apply(cur, e, self.model)
                cur.execute("SELECT seq,timely,actual FROM preflight_evaluation WHERE run_id=%s ORDER BY seq", (run,))
                self.assertEqual(cur.fetchall(), [(1,0,1),(1,0,1),(2,0,None),(2,0,None)])
            finally:
                conn.rollback()


if __name__ == "__main__":
    unittest.main(verbosity=2)
