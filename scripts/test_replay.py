"""Deterministic replay regression tests, no production writes."""
import datetime as dt
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from collector.flight_replay import replay, load_rows, history, read_offset
from spark.streaming.realtime_kpi import alert_level
from spark.streaming.replay_windows import episodes


class ReplayTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.events = self.root / "events"
        self.offset = self.root / "offset"
        csv = self.root / "sample.csv"
        csv.write_text("FL_DATE,AIRLINE_CODE,FL_NUMBER,ORIGIN,DEST,CRS_DEP_TIME,DEP_DELAY,ARR_DELAY,"
                       "CANCELLED,DIVERTED,DISTANCE,CRS_ELAPSED_TIME\n"
                       "2019-01-01,UA,7,SFO,ORD,0959,,,1,0,10,60\n"
                       "2019-01-01,UA,8,SFO,ORD,1000,15,13,0,0,10,60\n"
                       "2019-01-01,UA,9,SFO,ORD,1000,0,2,0,0,10,60\n")
        self.df = load_rows(csv, "2019-01-01", "2019-01-01")

    def play(self, **kw):
        replay(self.df, self.events, self.offset, loop=False, speedup=1000000, **kw)
        return read_offset(self.offset)

    def test_resume_and_reset(self):
        first = self.play(limit=2)
        self.assertEqual(first["status"], "PAUSED")
        done = self.play(limit=1)
        self.assertEqual(done["run_id"], first["run_id"])
        self.assertEqual((done["status"], done["written"]), ("FINISHED", 3))
        self.play(limit=None)
        fresh = self.play(limit=None, reset=True)
        self.assertNotEqual(done["run_id"], fresh["run_id"])
        lines = [json.loads(s) for s in self.events.read_text().splitlines()]
        self.assertEqual([e["seq"] for e in lines], [1, 2, 3, 1, 2, 3])
        self.assertEqual(lines[0]["source_time"], "2019-01-01T09:59:00")
        self.assertIsNone(lines[0]["flight"]["dep_delay"])

    def test_web_pause_preserves_run(self):
        day = "2019-01-01"
        with patch("collector.flight_replay.select.select", return_value=([0], [], [])):
            paused = self.play(limit=None, web_date=day, reset=True)
        self.assertEqual((paused["status"], paused["cursor"]), ("PAUSED", 0))
        with self.assertRaises(ValueError):
            self.play(limit=None, web_date=day, reset=True)
        with self.assertRaises(ValueError):
            self.play(limit=None, web_date="2019-01-02")
        with patch("collector.flight_replay.select.select", return_value=([], [], [])):
            done = self.play(limit=None, web_date=day)
        self.assertEqual(done["run_id"], paused["run_id"])
        self.assertEqual((done["status"], done["written"]), ("FINISHED", 3))

    def test_changed_source(self):
        self.play(limit=1)
        self.df.loc[1, "AIRLINE_CODE"] = "XX"
        with self.assertRaises(SystemExit):
            self.play(limit=1)

    def test_weather(self):
        pq.write_table(pa.Table.from_pylist([dict(origin="SFO", fl_date="2019-01-01", dep_hour=10,
                                                 visib=8., wind=3., flight_category="VFR")]),
                       self.root / "SFO.parquet")
        weather = history(self.df, self.root)
        state = self.play(limit=None, weather=weather)
        self.assertEqual(state["weather_matches"], 2)
        lines = [json.loads(s) for s in self.events.read_text().splitlines()]
        self.assertIsNone(lines[0]["weather"])
        self.assertEqual(lines[1]["weather"]["wind"], 3.)

    def test_alerts(self):
        start = dt.datetime(2019, 1, 1)
        def minute(i):
            return start + dt.timedelta(minutes=i)
        def row(i, n, delayed):
            return dict(stat_time=minute(i), eligible=n, delayed_flights=delayed, avg_dep_delay=10)
        rows = [row(0, 4, 2), row(1, 1, 0), row(2, 3, 3), row(3, 12, 0)]
        self.assertFalse(episodes(rows[:1], minute(0), alert_level))
        result = episodes(rows, minute(3), alert_level)
        self.assertEqual(len(result), 1)
        self.assertEqual((result[0]["alert_time"], result[0]["peak_level"], result[0]["recovered_at"]),
                         (minute(1), "CRITICAL", minute(3)))
        self.assertEqual(episodes(rows[:2], minute(1), alert_level)[0]["level"], "WARN")
        self.assertEqual(episodes(rows[:2], minute(60), alert_level)[0]["level"], "RECOVERED")


if __name__ == "__main__":
    unittest.main(verbosity=2)
