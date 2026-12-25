"""Offline tests for prediction explanations and the automatic publication gate."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import retrain
from spark.streaming import preflight as service


class ModelOpsTests(unittest.TestCase):
    def test_explanation_recalculates_probability(self):
        model = service.load_model()["horizons"]["30"]
        x = service.features(dict(scheduled_time="2023-06-15T17:00:00", source_time="2023-06-15T16:30:00",
                                  lead=30, flight=dict(origin="JFK", dest="ORD", airline="AA", distance=740,
                                                       crs_elapsed_time=130, scheduled=25)))
        x.update(dict.fromkeys(service.ROTATION, 0))
        x.update(link_confidence=.8, turn_minutes=40, incoming_delay=100, turn_pressure=90,
                 inbound_late=.8, fleet_late=.65)
        original = x.copy()
        score = service.probability(model, x)
        factors = service.explain(model, x, score)
        self.assertEqual(x, original)
        self.assertTrue(0 < len(factors) <= 3)
        self.assertEqual(sorted(factors, key=lambda f: -abs(f["delta"])), factors)
        for factor in factors:
            self.assertNotEqual(factor["group"], "weather")
            ref = dict(x, **service.REFERENCES[factor["group"]])
            self.assertAlmostEqual(score-service.probability(model, ref), factor["delta"], places=5)

    def test_both_horizons_required(self):
        old = dict(roc_auc=.75, positive_f1=.48, recall=.68, fp=200, fn=100, brier=.14)
        new = dict(roc_auc=.76, positive_f1=.49, recall=.69, fp=190, fn=90, brier=.13)
        report = {k: dict(winner="rotation", validation=dict(base=old, rotation=new.copy()))
                  for k in ("120", "30")}
        self.assertTrue(retrain.accepted(report, "base"))
        report["30"]["validation"]["rotation"] = old
        self.assertFalse(retrain.accepted(report, "base"))
        report["30"]["winner"] = "base"
        self.assertFalse(retrain.accepted(report, "base"))

    def test_atomic_activation_and_stale_candidate(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(service, "REGISTRY", Path(tmp)), \
                patch.object(retrain, "REGISTRY", Path(tmp)), patch.dict(service.os.environ, {"PREFLIGHT_MODEL": ""}):
            staging = Path(tmp) / "staging"
            staging.mkdir()
            model = json.loads(service.DEFAULT_MODEL.read_text())
            for name in ("first", "stale"):
                model["version"] = name
                (staging / (name+".json")).write_text(json.dumps(model))
            retrain.publish(staging / "first.json", service.DEFAULT_MODEL)
            self.assertEqual(service.load_model(service.active_path())["version"], "first")
            with self.assertRaises(ValueError):
                retrain.publish(staging / "stale.json", service.DEFAULT_MODEL)
            self.assertEqual(service.active_path().stem, "first")

    def test_failed_job_does_not_activate(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(retrain, "REGISTRY", Path(tmp)), \
                patch.object(retrain, "snapshot_id", return_value=("snapshot", 2023)), \
                patch.object(retrain.subprocess, "run", side_effect=RuntimeError("failed training")), \
                patch.dict(service.os.environ, {"PREFLIGHT_MODEL": ""}):
            with self.assertRaises(RuntimeError):
                retrain.retrain()
            self.assertEqual(json.loads((Path(tmp)/"status.json").read_text())["status"], "FAILED")
            self.assertFalse((Path(tmp)/"active.json").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
