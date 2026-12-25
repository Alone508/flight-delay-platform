"""Run from project root after source scripts/env.sh with .venv/bin/python scripts/test_correctness.py."""
import datetime as dt
import json
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from pyspark.ml.linalg import Vectors
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark.batch import train_model as model
from spark.streaming import hbase_sink as sink, realtime_kpi as kpi


def snapshot(total, delayed, cancelled, avg):
    return (dt.datetime(2023, 1, 1), "ABC", total, delayed, cancelled, avg,
            1 - delayed / (total - cancelled) if total > cancelled else 0, None, None, None)


class SinkTests(unittest.TestCase):
    def test_arrival_status(self):
        from collector import backfill_hbase_detail as backfill
        for module in (sink, backfill):
            self.assertEqual(module.status_of(dict(dep_delay=-8, arr_delay=25)), "delayed")
            self.assertEqual(module.status_of(dict(dep_delay=30, arr_delay=14)), "ontime")
            self.assertEqual(module.status_of(dict(cancelled=1)), "cancelled")
            for value in (None, float("nan"), "NaN"):
                self.assertEqual(module.b(value), b"")
                self.assertEqual(module.status_of(dict(arr_delay=value)), "unknown")

    def test_recovery(self):
        with closing(kpi.mysql_conn()) as conn, closing(conn.cursor()) as cur:
            for name in ("ads_realtime_kpi", "ads_alerts"):
                cur.execute(f"SHOW CREATE TABLE {name}")
                cur.execute(cur.fetchone()[1].replace("CREATE TABLE", "CREATE TEMPORARY TABLE", 1))

            def update(row, expected):
                kpi.write_mysql(conn, [row])
                cur.execute("SELECT level FROM ads_alerts")
                self.assertEqual(cur.fetchall(), [(expected,)] if expected else [])

            update(snapshot(11, 3, 1, 30), None)
            update(snapshot(12, 4, 1, 31), "WARN")
            update(snapshot(12, 4, 1, 31), "WARN")
            update(snapshot(16, 8, 1, 61), "CRITICAL")
            update(snapshot(32, 8, 1, 29), "RECOVERED")
            update(snapshot(32, 8, 1, 29), "RECOVERED")
            update(snapshot(33, 9, 1, 31), "WARN")
            cur.execute("SELECT departures, delayed_flights FROM ads_realtime_kpi")
            self.assertEqual(cur.fetchall(), [(33, 9)])

    def test_snapshots(self):
        table = MagicMock()
        put = table.batch.return_value.__enter__.return_value.put
        for row in [snapshot(2, 1, 0, 15), snapshot(5, 1, 1, 10), snapshot(5, 1, 1, 10)]:
            kpi.write_airports(table, [row])
        key, data = put.call_args.args
        self.assertEqual(key, b"ABC|2023-01-01 00:00")
        self.assertEqual(data[b"m:departures"], b"5")
        self.assertEqual(data[b"m:delayed"], b"1")

    def test_offsets(self):
        args = SimpleNamespace(max_messages=2, flush_size=50, flush_interval=1,
                               thrift_host="localhost", thrift_port=9090)
        event = dict(event_type="flight_status", flight=dict(
            fl_date="2023-01-01", origin="ABC", fl_number=1, crs_dep_time="0900"))
        consumer = MagicMock()
        consumer.poll.return_value = {p: [SimpleNamespace(value=event, offset=n)]
                                      for p, n in [("p0", 7), ("p1", 12)]}
        with patch.object(sink.time, "sleep"), patch.object(sink.happybase, "Connection",
                                                           side_effect=OSError("offline")):
            with self.assertRaises(OSError):
                sink.consume(consumer, args)
        consumer.commit.assert_not_called()
        with patch.object(sink, "write_details") as write:
            consumer.commit.side_effect = lambda **kw: write.assert_called_once()
            sink.consume(consumer, args)
        offsets = consumer.commit.call_args.kwargs["offsets"]
        self.assertEqual({k: v.offset for k, v in offsets.items()}, {"p0": 8, "p1": 13})


class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("flight-correctness")
                     .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
                     .config("spark.ui.showConsoleProgress", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_kpi(self):
        rows = [dict(event_type="flight_status", event_time=dt.datetime(2023, 1, 1),
                     flight=dict(origin=airport, dep_delay=delay, cancelled=cancel))
                for airport, delay, cancel in [("ABC", 15., 0), ("ABC", 5., 0), ("ABC", None, 0),
                                               ("ABC", 100., 1), ("XYZ", None, 1)]]
        a, b = kpi.aggregate(self.spark.createDataFrame(rows, kpi.EVENT_SCHEMA)).orderBy("airport").collect()
        self.assertEqual((a.departures, a.cancelled, a.delayed_flights, a.avg_dep_delay, a.ontime_rate),
                         (3, 1, 1, 10., 0.5))
        self.assertIsNone(b.ontime_rate)
        self.assertIsNone(b.avg_dep_delay)

    def test_late_window(self):
        snapshots = []
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "events"
            source.mkdir()
            stream = self.spark.readStream.schema(kpi.EVENT_SCHEMA).json(source.as_uri())
            query = (kpi.aggregate(stream).writeStream.outputMode("update")
                     .option("checkpointLocation", Path(tmp).as_uri() + "/checkpoint")
                     .foreachBatch(lambda df, _: snapshots.extend(df.collect())).start())
            try:
                for i, (minute, delay) in enumerate([(0, 30), (1, 15), (0, 0)]):
                    event = dict(event_type="flight_status", event_time=f"2023-01-01T00:0{minute}:00Z",
                                 flight=dict(origin="ABC", dep_delay=delay, cancelled=0))
                    (source / f"{i}.json").write_text(json.dumps(event))
                    query.processAllAvailable()
            finally:
                query.stop()
        last = snapshots[-1]
        self.assertEqual(last.window, snapshots[0].window)
        self.assertEqual((last.departures, last.delayed_flights, last.avg_dep_delay), (2, 1, 15.))

    def test_history(self):
        rows = [(dt.date.fromisoformat(day), "ABC", "XYZ", 9, "AA", "01", 1, label)
                for day, label in [("2021-01-01", 1.), ("2021-01-01", 0.), ("2021-01-02", 1.),
                                   ("2022-01-01", 0.), ("2023-01-01", 1.)]]
        df = self.spark.createDataFrame(rows, "fl_date origin dest dep_hour airline_code month_s day_of_week label".split())
        out = model.add_rates(model.add_traffic(df)).orderBy("fl_date").collect()
        self.assertEqual([r.origin_hour_traffic for r in out], [2, 2, 1, 1, 1])
        for name in model.RATE_KEYS:
            self.assertAlmostEqual(out[2][name], .18)
            self.assertGreater(out[3][name], .18)
            self.assertEqual(out[3][name], out[4][name])

    def test_recent_flags(self):
        from spark.batch.train_preflight import recent_departures
        rows = [("2023-01-01", "ABC", "AA", int(t[:2]), t, delay, cancel)
                for t, delay, cancel in [("0700", 80., 0), ("0830", 0., 0), ("0900", 60., 1),
                                         ("0915", 99., 0), ("0944", 15., 0), ("1000", 5., 0)]]
        df = self.spark.createDataFrame(rows, "fl_date origin airline_code dep_hour crs_dep_time dep_delay cancelled".split())
        result = recent_departures(model.add_recent(df), dynamic=True).filter("crs_dep_time='1000'").first()
        self.assertEqual((result.count_120, result.late_120), (1, 1))
        self.assertEqual((result.count_30, result.late_30), (2, 1))
        self.assertEqual(result.recent_count, 4)
        self.assertAlmostEqual(result.rate_30_30, .18)
        self.assertAlmostEqual(result.rate_60_30, .9 / 6)
        self.assertAlmostEqual(result.severe_rate_120, .05)
        self.assertAlmostEqual(result.severe_rate_30, 1.25 / 6)
        self.assertAlmostEqual(result.severe_rate, 1.25 / 7)

    def test_models(self):
        df = self.spark.createDataFrame([(Vectors.dense([i % 2]), float(i % 3 == 0))
                                         for i in range(60)], ["features", "label"])
        for estimator in (model.LogisticRegression(maxIter=3), model.RandomForestClassifier(numTrees=3, seed=7),
                          model.GBTClassifier(maxIter=2, seed=7)):
            with self.subTest(estimator=estimator), tempfile.TemporaryDirectory() as tmp:
                fitted = estimator.fit(df)
                model.set_threshold(fitted, .1)
                fitted.save("file:" + tmp + "/model")
                fitted = type(fitted).load("file:" + tmp + "/model")
                pred = fitted.transform(df)
                scores = pred.select("probability", "prediction").collect()
                self.assertTrue(any(.1 < r.probability[1] < .5 for r in scores))
                for r in scores:
                    self.assertEqual(r.prediction, float(r.probability[1] > .1))
                metrics = model.evaluate(pred)
                self.assertAlmostEqual(metrics["positive_f1"], .5)
                self.assertAlmostEqual(metrics["f1"], 1 / 6)


if __name__ == "__main__":
    unittest.main(verbosity=2)
