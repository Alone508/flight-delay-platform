"""Train and export an MLlib logistic model for the low-latency Kafka consumer."""
import argparse
import json
import math
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window, functions as F

CATEGORIES = ["airline", "origin", "dest", "hour", "weekday", "month"]
NUMERIC = ["distance", "duration", "scheduled", "wind", "precip", "weather_missing"]


def recent_departures(schedule, dynamic=False):
    # Same-day samples, [issue - 195 min, issue - 15 min). The delay flag is known
    # by 15 minutes after scheduled departure, even for a still-waiting flight.
    minute = F.col("dep_hour") * 60 + F.substring("crs_dep_time", 3, 2).cast("int")
    observed = F.when((F.col("cancelled") == 0) & F.col("dep_delay").isNotNull(),
                      (F.col("dep_delay") >= 15).cast("int"))
    for lead in (120, 30):
        w = Window.partitionBy("fl_date", "origin").orderBy(minute).rangeBetween(-lead-195, -lead-16)
        schedule = (schedule.withColumn(f"count_{lead}", F.count(observed).over(w))
                    .withColumn(f"late_{lead}", F.coalesce(F.sum(observed).over(w), F.lit(0))))
        if dynamic:
            for size in (30, 60, 360):
                window = Window.partitionBy("fl_date", "origin").orderBy(minute).rangeBetween(
                    -lead-15-size, -lead-16)
                rate = (F.coalesce(F.sum(observed).over(window), F.lit(0)) + .9) / (F.count(observed).over(window) + 5)
                schedule = schedule.withColumn(f"rate_{size}_{lead}", rate)
            severe = F.when(observed.isNotNull(), (F.col("dep_delay") >= 60).cast("int"))
            known = Window.partitionBy("fl_date", "origin").orderBy(minute).rangeBetween(-lead-240, -lead-61)
            schedule = schedule.withColumn(f"severe_rate_{lead}",
                (F.coalesce(F.sum(severe).over(known), F.lit(0)) + .25) / (F.count(severe).over(known) + 5))
    return schedule


def samples(spark, full=False, dynamic=False):
    schedule = spark.read.parquet("hdfs://localhost:9000/flight/dwd/flight").select(
        "fl_date", "origin", "dest", "fl_number", "crs_dep_time", "dep_hour", "arr_delay", "dep_delay", "diverted",
        "cancelled", "distance", "crs_elapsed_time", F.col("airline_code").alias("airline"))
    hour = Window.partitionBy("fl_date", "origin", "dep_hour")
    if full:
        schedule = recent_departures(schedule, dynamic)
    # Count the schedule before filtering by outcomes or sampling.
    schedule = (schedule.withColumn("scheduled", F.count("*").over(hour))
                .filter("cancelled=0 AND arr_delay IS NOT NULL AND distance IS NOT NULL")
                .filter(F.col("diverted") == 0 if full else F.pmod(F.xxhash64("fl_date", "airline", "origin", "fl_number"), F.lit(10)) == 0)
                .withColumn("label", (F.col("arr_delay") >= 15).cast("double"))
                .withColumn("hour", F.col("dep_hour").cast("string"))
                .withColumn("weekday", F.expr("pmod(dayofweek(fl_date)+5,7)").cast("string"))
                .withColumn("month", F.month("fl_date").cast("string"))
                .withColumn("duration", F.coalesce("crs_elapsed_time", F.lit(0.0)))
                .withColumn("lead", F.explode(F.array(F.lit(120), F.lit(30))))
                .withColumn("scheduled_time", F.to_timestamp(
                    F.concat_ws(" ", "fl_date", "crs_dep_time"), "yyyy-MM-dd HHmm"))
                .withColumn("obs", F.expr("date_trunc('hour', scheduled_time - make_interval(0,0,0,0,0,lead,0)) - interval 1 hour")))
    extra = []
    if full:
        count = F.when(F.col("lead") == 120, F.col("count_120")).otherwise(F.col("count_30"))
        late = F.when(F.col("lead") == 120, F.col("late_120")).otherwise(F.col("late_30"))
        schedule = (schedule.withColumn("recent_count", count)
                    .withColumn("recent_rate", (late + 0.9) / (count + 5))
                    .withColumn("clock", F.col("dep_hour").cast("double"))
                    .withColumn("dow", F.col("weekday").cast("double"))
                    .withColumn("season", F.col("month").cast("double")))
        extra = ["recent_count", "recent_rate", "clock", "dow", "season"]
    if dynamic:
        for name in ("rate_30", "rate_60", "rate_360", "severe_rate"):
            schedule = schedule.withColumn(name, F.when(F.col("lead") == 120, F.col(name + "_120"))
                                           .otherwise(F.col(name + "_30")))
            extra.append(name)
        schedule = schedule.withColumn("rate_trend", F.col("rate_60") - F.col("rate_360"))
        extra += ["rate_trend", "temp", "rain_3h", "wind_change", "fl_number", "crs_dep_time"]
    weather = (spark.read.parquet("hdfs://localhost:9000/flight/dwd/weather_hourly")
               .select("origin", F.expr("cast(fl_date as timestamp) + make_interval(0,0,0,0,dep_hour,0,0)").alias("obs"),
                       "wind", "precip", "temp").dropDuplicates(["origin", "obs"]))
    if dynamic:
        hours = Window.partitionBy("origin").orderBy(F.col("obs").cast("long"))
        weather = (weather.withColumn("rain_3h", F.sum("precip").over(hours.rangeBetween(-7200, 0)))
                   .withColumn("wind_change", F.col("wind") - F.first("wind").over(hours.rangeBetween(-7200, -7200))))
    defaults = {"wind": 0., "precip": 0.}
    if dynamic:
        defaults.update(temp=-99., wind_change=0., rain_3h=0.)
    return (schedule.join(weather, ["origin", "obs"], "left")
            .withColumn("weather_missing", F.col("wind").isNull().cast("double"))
            .fillna(defaults)
            .select("fl_date", "lead", "label", *NUMERIC, *CATEGORIES, *extra))


def threshold(scored):
    # Evaluate strict score > t on the validation split without collecting every score.
    bins = scored.groupBy(F.ceil(F.col("score") * 100).alias("bin")).agg(
        F.sum("label").alias("pos"), F.count("*").alias("n")).collect()
    positives = sum(r.pos for r in bins)
    def f1(i):
        tp = sum(r.pos for r in bins if r.bin > i)
        count = sum(r.n for r in bins if r.bin > i)
        return 2 * tp / (positives + count) if positives + count else 0
    return max(range(5, 96), key=f1) / 100


def fit_lr(train, numeric, reg):
    indices = [k + "_idx" for k in CATEGORIES]
    vectors = [k + "_oh" for k in CATEGORIES]
    model = Pipeline(stages=[
        StringIndexer(inputCols=CATEGORIES, outputCols=indices, handleInvalid="keep"),
        OneHotEncoder(inputCols=indices, outputCols=vectors, dropLast=True),
        VectorAssembler(inputCols=numeric + vectors, outputCol="features"),
        LogisticRegression(maxIter=35, regParam=reg),
    ]).fit(train)
    return model


def export_lr(model, numeric):
    lr = model.stages[-1]
    weights = lr.coefficients.toArray().tolist()
    artifact = dict(intercept=lr.intercept, numeric=dict(zip(numeric, weights)),
                    categories={})
    offset = len(numeric)
    for key, labels in zip(CATEGORIES, model.stages[0].labelsArray):
        artifact["categories"][key] = dict(zip(labels, weights[offset:offset + len(labels)]))
        offset += len(labels)
    assert offset == len(weights)
    return artifact


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True, help="New versioned JSON file")
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Choose a new version. Published artifacts are immutable.")
    spark = (SparkSession.builder.appName("train_preflight").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "24").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    df = samples(spark).cache()
    train = df.filter("fl_date < '2022-01-01'")
    val = df.filter("fl_date >= '2022-01-01' AND fl_date < '2022-12-28'")
    test = df.filter("fl_date >= '2023-01-01'")
    counts = [x.count() for x in (train, val, test)]
    print("feature rows by split", counts, flush=True)
    model = fit_lr(train, NUMERIC, 0.01)
    def score(frame):
        return model.transform(frame).withColumn("score", vector_to_array("probability")[1])
    cut = threshold(score(val))
    pred = score(test).cache()
    auc = BinaryClassificationEvaluator().evaluate(pred)
    artifact = export_lr(model, NUMERIC)
    artifact.update(version=args.output.stem, schema=1, valid_from="2023-01-01",
                    threshold=cut, split_rows=counts, test_auc=auc)
    lr = model.stages[-1]
    for r in pred.select(*CATEGORIES, *NUMERIC, "score").limit(500).collect():
        margin = lr.intercept + sum(r[k] * v for k, v in artifact["numeric"].items())
        margin += sum(v.get(r[k], 0) for k, v in artifact["categories"].items())
        assert abs(1 / (1 + math.exp(-margin)) - r.score) < 1e-9
    print("validation threshold", cut, "test ROC-AUC", auc)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as out:
        json.dump(artifact, out, indent=2, allow_nan=False)
        out.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
