"""Causality, rotation linkage and publication tests without network access."""
import sys
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark/batch"))
from collector.rotation import patterns, signals
from fit_rotation import qualifies
from spark.streaming.preflight import ROTATION, features, select_part, load_model, DEFAULT_MODEL, probability


class RotationTests(unittest.TestCase):
    def setUp(self):
        self.plan = pd.DataFrame([dict(start=600, airline="AA", origin="JFK",
                                       in_number=42, confidence=.7)])
        # Arrival scheduled at 09:15 after 90 minutes of flight. At 08:00
        # only the first 15 minutes of departure delay can be observed.
        self.schedule = pd.DataFrame([
            dict(start=465, end=555, airline="AA", origin="ORD", dest="JFK",
                 duration=90, fl_number=42, dep_delay=80., arr_delay=70.),
            dict(start=600, end=700, airline="AA", origin="JFK", dest="DEN",
                 duration=100, fl_number=1, dep_delay=0., arr_delay=0.),
            dict(start=440, end=600, airline="AA", origin="JFK", dest="ORD",
                 duration=160, fl_number=2, dep_delay=80., arr_delay=80.)])

    def test_future_outcomes(self):
        before = signals(self.plan, self.schedule, 120)
        self.assertEqual(before.incoming_delay[0], 15.)
        self.assertEqual(before.fleet_volume[0], 1)
        self.assertEqual(set(before.columns), set(ROTATION))
        self.schedule.loc[:, ["dep_delay", "arr_delay"]] = 400.
        pd.testing.assert_frame_equal(before, signals(self.plan, self.schedule, 120))
        self.assertEqual(signals(self.plan, self.schedule, 30).incoming_delay[0], 105.)

    def test_future_early_departure(self):
        # At 08:00 an inbound scheduled 08:40 to 09:40 has not yet
        # departed, regardless of whether it later leaves five minutes early.
        self.schedule.loc[0, ["start", "end", "duration", "dep_delay"]] = [520, 580, 60, -5]
        before = signals(self.plan, self.schedule, 120)
        self.schedule.loc[0, "dep_delay"] = 20.
        pd.testing.assert_frame_equal(before, signals(self.plan, self.schedule, 120))
        self.assertEqual(before.turn_pressure[0], 10.)

    def test_turn_and_arrival(self):
        s = signals(self.plan, self.schedule, 30).iloc[0]
        self.assertEqual((s.turn_minutes, s.turn_pressure, s.incoming_arrived), (45., 65., 0.))
        self.schedule.loc[0, "arr_delay"] = 10.
        s = signals(self.plan, self.schedule, 30).iloc[0]
        self.assertEqual((s.incoming_delay, s.incoming_arrived, s.turn_pressure), (10., 1., 0.))

    def test_ambiguous_or_unknown(self):
        twice = pd.concat([self.schedule, self.schedule])
        self.assertEqual(signals(self.plan, twice, 30).link_confidence[0], 0)
        self.plan["airline"] = "XX"
        result = signals(self.plan, self.schedule, 30)
        self.assertEqual(result.fleet_volume[0], 0)
        self.assertTrue(np.isfinite(result.to_numpy()).all())

    def test_tail_history(self):
        first = self.schedule.iloc[:2].assign(tail="N123AA")
        self.assertTrue(patterns(first).empty)
        second = first.assign(start=first.start + 1440, end=first.end + 1440)
        result = patterns(pd.concat([first, second]))
        self.assertEqual(result.in_number.tolist(), [42])
        self.assertAlmostEqual(result.confidence.iloc[0], 2/5)
        second.loc[0, "tail"] = "N456BB"
        self.assertTrue(patterns(pd.concat([first, second])).empty)

    def test_input_and_fallback(self):
        part = {"rotation": True, "backup": {"kind": "previous"}}
        plan = dict(scheduled_time="2023-01-01T10:00:00", source_time="2023-01-01T08:00:00",
                    lead=120, flight=dict(airline="AA", origin="JFK", dest="DEN",
                                         distance=1200, crs_elapsed_time=200, scheduled=10))
        self.assertIs(select_part(part, features(plan)), part["backup"])
        plan["rotation"] = dict(signals(self.plan, self.schedule, 120).iloc[0], as_of=plan["source_time"])
        self.assertIs(select_part(part, features(plan)), part)
        plan["rotation"]["as_of"] = plan["scheduled_time"]
        with self.assertRaises(ValueError):
            features(plan)

    def test_missing_input_preserves_calibrated_baseline(self):
        previous = load_model(DEFAULT_MODEL.with_name("preflight-v3.2.json"))
        current = load_model()
        for lead in (30, 120):
            plan = dict(scheduled_time="2023-01-01T10:00:00",
                        source_time="2023-01-01T08:00:00" if lead == 120 else "2023-01-01T09:30:00",
                        lead=lead, flight=dict(airline="AA", origin="JFK", dest="DEN",
                                              distance=1200, crs_elapsed_time=200, scheduled=10))
            x = features(plan)
            self.assertEqual(probability(current, x), probability(previous, x))
            plan["rotation"] = dict(signals(self.plan, self.schedule, lead).iloc[0], as_of=plan["source_time"])
            self.assertTrue(0 < probability(current, features(plan)) < 1)

    def test_gate(self):
        base = dict(roc_auc=.67, positive_f1=.44, brier=.16, recall=.61, fp=100, fn=70)
        better = dict(base, roc_auc=.72, positive_f1=.49, brier=.14, fp=90, fn=55)
        self.assertTrue(qualifies(better, base))
        for change in (dict(fp=101), dict(fn=71), dict(recall=.59), dict(brier=.16),
                       dict(roc_auc=.67), dict(positive_f1=.44)):
            self.assertFalse(qualifies(dict(better, **change), base))


if __name__ == "__main__":
    unittest.main(verbosity=2)
