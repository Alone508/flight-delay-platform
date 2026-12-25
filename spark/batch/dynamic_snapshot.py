"""Generate paired training and evaluation data from a single DWD snapshot."""
import argparse
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from train_preflight import samples


def add_history(df, boundary="2021-12-30"):
    # One observation per flight per horizon. Freeze the same prior for every
    # validation and test row so the consumer needs no test-period outcomes.
    day = F.datediff("fl_date", F.lit("1970-01-01"))
    observed = F.when(F.col("fl_date") < boundary, F.col("label"))
    for key in ("airline", "origin", "dest", "route", "carrier_origin"):
        window = Window.partitionBy("lead", key).orderBy(day).rangeBetween(Window.unboundedPreceding, -3)
        df = df.withColumn(key + "_rate", (F.coalesce(F.sum(observed).over(window), F.lit(0)) + 3.6)
                           / (F.count(observed).over(window) + 20))
    return df


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("--test-year", type=int, default=2023)
    args = parser.parse_args()
    root = args.work.resolve()
    boundary = f"{args.test_year-2}-12-30"
    spark = SparkSession.builder.appName("dynamic-snapshot").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    df = (samples(spark, full=True, dynamic=True)
          .withColumn("route", F.concat_ws("/", "origin", "dest"))
          .withColumn("carrier_origin", F.concat_ws("/", "airline", "origin")))
    df.write.parquet((root / "plans").as_uri())
    df = spark.read.parquet((root / "plans").as_uri())
    # Export priors directly from training rows, including groups absent in validation.
    hist = df.filter((F.col("lead") == 30) & (F.col("fl_date") < boundary))
    for key in ("airline", "origin", "dest", "route", "carrier_origin"):
        hist.groupBy(key).agg(((F.sum("label") + 3.6) / (F.count("*") + 20)).alias("rate")).write.parquet(
            (root / key).as_uri())
    add_history(df, boundary).drop("route", "carrier_origin").write.partitionBy("lead").parquet((root / "dynamic").as_uri())
    spark.stop()
