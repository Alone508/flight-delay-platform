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
from collector.flight_replay import plan_weather, departure_index, recent_counts, load_rows, replay
from spark.batch.select_preflight import evaluate, tune
import numpy as np
from spark.streaming.preflight import DEFAULT_MODEL, apply, load_model, calibrate, connect, features, probability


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
        self.model = load_model()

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

    def test_history_cutoff(self):
        row = self.df.iloc[0]
        index = departure_index(self.df)
        for minutes, expected in [(15, 0), (16, 1), (195, 1), (196, 0)]:
            x = recent_counts(index, row, row.source_dt + dt.timedelta(minutes=minutes))
            self.assertEqual(x, {"count": expected, "late": 0})
        self.df.loc[0, "DEP_DELAY"] = "120"
        self.assertEqual(recent_counts(departure_index(self.df), row,
                                      row.source_dt + dt.timedelta(minutes=16))["late"], 1)

    def test_weather_trend_crosses_midnight(self):
        obs = dt.datetime(2023, 1, 2, 0)
        weather = {("JFK", "2023-01-01", 22): dict(wind=4., precip=.5),
                   ("JFK", "2023-01-01", 23): dict(wind=5., precip=1.),
                   ("JFK", "2023-01-02", 0): dict(wind=7., precip=2.),
                   ("JFK", "2023-01-02", 1): dict(wind=99., precip=99.)}
        result = plan_weather(weather, "JFK", obs)
        self.assertEqual((result["rain_3h"], result["wind_change"]), (3.5, 3.))
        self.assertIsNone(plan_weather(weather, "UNKNOWN", obs))

    def test_dynamic_windows(self):
        self.df.loc[0, "DEP_DELAY"] = "120"
        row = self.df.iloc[0]
        index = departure_index(self.df)
        for minutes in (15, 16, 45, 46, 60, 61, 75, 76, 240, 241, 375, 376):
            recent = recent_counts(index, row, row.source_dt + dt.timedelta(minutes=minutes), dynamic=True)
            for size in (30, 60, 360):
                self.assertEqual(recent[str(size)], [int(15 < minutes <= size + 15)] * 2)
            self.assertEqual(recent["severe"], [int(60 < minutes <= 240)] * 2)
        plan = self.play()[0]
        plan["recent"]["severe"] = [1, 2]
        with self.assertRaises(ValueError):
            features(plan)

    def test_gate(self):
        from spark.batch.fit_dynamic import improves
        base = dict(roc_auc=.65, positive_f1=.4, recall=.65)
        good = dict(roc_auc=.66, positive_f1=.41, recall=.60)
        self.assertTrue(improves(good, base))
        for change in (dict(recall=.59), dict(positive_f1=.4), dict(roc_auc=.65)):
            self.assertFalse(improves(dict(good, **change), base))

    def test_calibration(self):
        from scipy.special import expit, logit
        old = load_model(DEFAULT_MODEL.with_name("preflight-v3.1.json"))
        calibrated = load_model(DEFAULT_MODEL.with_name("preflight-v3.2.json"))
        self.assertEqual(calibrate(.4, 1, None), .4)
        for plan in self.play()[:2]:
            x = features(plan)
            params = calibrated["horizons"][str(x["lead"])]["calibration"]
            raw = probability(old, x)
            for month in range(1, 13):
                expected = expit(params["slope"] * logit(raw) + params["intercepts"][month - 1])
                self.assertAlmostEqual(calibrate(raw, month, params), expected)
                if month == x["season"]:
                    self.assertAlmostEqual(probability(calibrated, x), expected)
            self.assertEqual(calibrate(0., 1, params), 0.)
            self.assertEqual(calibrate(1., 1, params), 1.)

    def test_policy_validation(self):
        policy = json.loads(DEFAULT_MODEL.read_text())
        invalid = self.path.with_suffix(".json")
        policy["horizons"]["30"]["watch_threshold"] = 1
        invalid.write_text(json.dumps(policy))
        with self.assertRaises(ValueError):
            load_model(invalid)

    def test_version_and_fallback(self):
        self.assertEqual(self.model["schema"], 2)
        old = json.loads(DEFAULT_MODEL.with_name("preflight-lr-v1.json").read_text())
        for event in self.play():
            if event["event_type"] != "flight_plan":
                continue
            event.pop("recent")
            x = features(event)
            self.assertAlmostEqual(x["recent_rate"], .18)
            selected = self.model["horizons"][str(event["lead"])]
            self.assertGreater(selected["high_threshold"], selected["threshold"])
            self.assertEqual(probability(self.model, x), probability(selected, x))
            self.assertTrue(0 < probability(old, x) < 1)

    def test_tied_scores_and_validation_floor(self):
        y = np.array([1., 0., 1., 0.])
        p = np.array([.8, .6, .6, .1])
        cut = tune(y, p)
        result = evaluate(y, p, cut)
        self.assertAlmostEqual(result["roc_auc"], .875)
        self.assertAlmostEqual(result["positive_f1"], .8)
        self.assertGreaterEqual(result["recall"], .6)
        self.assertEqual(evaluate(y, p, .6)["warnings"], 1)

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
