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


def samples(spark):
    schedule = spark.read.parquet("hdfs://localhost:9000/flight/dwd/flight").select(
        "fl_date", "origin", "dest", "fl_number", "crs_dep_time", "dep_hour", "arr_delay",
        "cancelled", "distance", "crs_elapsed_time", F.col("airline_code").alias("airline"))
    hour = Window.partitionBy("fl_date", "origin", "dep_hour")
    # Count the schedule before filtering by outcomes or sampling.
    schedule = (schedule.withColumn("scheduled", F.count("*").over(hour))
                .filter("cancelled=0 AND arr_delay IS NOT NULL AND distance IS NOT NULL")
                .filter(F.pmod(F.xxhash64("fl_date", "airline", "origin", "fl_number"), F.lit(10)) == 0)
                .withColumn("label", (F.col("arr_delay") >= 15).cast("double"))
                .withColumn("hour", F.col("dep_hour").cast("string"))
                .withColumn("weekday", F.expr("pmod(dayofweek(fl_date)+5,7)").cast("string"))
                .withColumn("month", F.month("fl_date").cast("string"))
                .withColumn("duration", F.coalesce("crs_elapsed_time", F.lit(0.0)))
                .withColumn("lead", F.explode(F.array(F.lit(120), F.lit(30))))
                .withColumn("scheduled_time", F.to_timestamp(
                    F.concat_ws(" ", "fl_date", "crs_dep_time"), "yyyy-MM-dd HHmm"))
                .withColumn("obs", F.expr("date_trunc('hour', scheduled_time - make_interval(0,0,0,0,0,lead,0)) - interval 1 hour")))
    weather = (spark.read.parquet("hdfs://localhost:9000/flight/dwd/weather_hourly")
               .select("origin", F.expr("cast(fl_date as timestamp) + make_interval(0,0,0,0,dep_hour,0,0)").alias("obs"),
                       "wind", "precip").dropDuplicates(["origin", "obs"]))
    return (schedule.join(weather, ["origin", "obs"], "left")
            .withColumn("weather_missing", F.col("wind").isNull().cast("double"))
            .fillna({"wind": 0., "precip": 0.})
            .select("fl_date", "lead", "label", *NUMERIC, *CATEGORIES))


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
    indices = [k + "_idx" for k in CATEGORIES]
    vectors = [k + "_oh" for k in CATEGORIES]
    model = Pipeline(stages=[
        StringIndexer(inputCols=CATEGORIES, outputCols=indices, handleInvalid="keep"),
        OneHotEncoder(inputCols=indices, outputCols=vectors, dropLast=True),
        VectorAssembler(inputCols=NUMERIC + vectors, outputCol="features"),
        LogisticRegression(maxIter=35, regParam=0.01),
    ]).fit(train)
    def score(frame):
        return model.transform(frame).withColumn("score", vector_to_array("probability")[1])
    cut = threshold(score(val))
    pred = score(test).cache()
    auc = BinaryClassificationEvaluator().evaluate(pred)
    lr = model.stages[-1]
    weights = lr.coefficients.toArray().tolist()
    artifact = dict(version=args.output.stem, schema=1, valid_from="2023-01-01",
                    threshold=cut, intercept=lr.intercept, numeric=dict(zip(NUMERIC, weights)),
                    categories={}, split_rows=counts, test_auc=auc)
    offset = len(NUMERIC)
    for key, labels in zip(CATEGORIES, model.stages[0].labelsArray):
        artifact["categories"][key] = dict(zip(labels, weights[offset:offset + len(labels)]))
        offset += len(labels)
    assert offset == len(weights)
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
