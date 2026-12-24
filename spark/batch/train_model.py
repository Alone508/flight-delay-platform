#!/usr/bin/env python3
"""MLlib 延误预测：时间切分 + 目标编码 + LR/RF/GBT。

用法：
  spark-submit --master 'local[4]' --driver-memory 2g spark/batch/train_model.py
  spark-submit ... spark/batch/train_model.py --models lr,gbt --tree-sample 1

切分：2019-2021 训练，2022 验证，2023 测试（时间切分，避免随机泄漏）。
标签：arr_delay >= 15（仅未取消且到达延误非空）。
按计划起飞小时构造滞后特征；DELAY_DUE_* / DEP_DELAY / ARR_DELAY 等事后字段不进入特征。
"""
from __future__ import annotations

import argparse
import datetime as dt
from contextlib import closing
import json
import os
import sys
from pathlib import Path

import mysql.connector
from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression, LogisticRegressionModel, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import (
    OneHotEncoder,
    OneHotEncoderModel,
    StandardScaler,
    StringIndexer,
    StringIndexerModel,
    VectorAssembler,
)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

DWD = "hdfs://localhost:9000/flight/dwd/flight"
MODEL_ROOT = "hdfs://localhost:9000/flight/ml/model"
PRED_ROOT = "hdfs://localhost:9000/flight/dws/predictions"
MYSQL_DB = os.environ.get("MYSQL_DATABASE", "flight_delay")
MYSQL_URL = (
    f"jdbc:mysql://127.0.0.1:3306/{MYSQL_DB}"
    "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
    "&rewriteBatchedStatements=true&characterEncoding=utf8"
)
CAT_COLS = ["airline_code", "origin", "dest", "month_s", "day_of_week_s"]
NUM_COLS = [
    "rate_30", "rate_60", "rate_360", "rate_trend", "severe_rate",
    "recent_count", "recent_rate", "carrier_recent_rate", "dep_hour", "distance", "crs_elapsed_time", "is_weekend", "is_holiday",
    "origin_hour_traffic", "dest_hour_traffic",
    "airline_rate", "origin_rate", "dest_rate", "route_rate", "airline_origin_rate",
    "airline_month_rate", "origin_month_rate", "airline_route_rate", "origin_dow_hour_rate",
    "origin_lag3_day_rate", "airline_lag3_day_rate", "origin_prev_dep_delay",
    "weather_visib", "weather_wind", "weather_precip", "weather_cat",
    "dest_visib", "dest_wind", "dest_precip", "dest_cat",
]
WEATHER_PATH = "hdfs://localhost:9000/flight/dwd/weather_hourly"
US_HOLIDAYS = [
    "2019-01-01", "2019-01-21", "2019-02-18", "2019-05-27", "2019-07-04", "2019-09-02", "2019-11-28", "2019-12-25",
    "2020-01-01", "2020-01-20", "2020-02-17", "2020-05-25", "2020-07-04", "2020-09-07", "2020-11-26", "2020-12-25",
    "2021-01-01", "2021-01-18", "2021-02-15", "2021-05-31", "2021-07-04", "2021-09-06", "2021-11-25", "2021-12-25",
    "2022-01-01", "2022-01-17", "2022-02-21", "2022-05-30", "2022-07-04", "2022-09-05", "2022-11-24", "2022-12-25",
    "2023-01-01", "2023-01-16", "2023-02-20", "2023-05-29", "2023-07-04", "2023-09-04", "2023-11-23", "2023-12-25",
]


def mysql_conn():
    return mysql.connector.connect(
        host="127.0.0.1", port=3306,
        user=os.environ.get("MYSQL_FLIGHT_USER", "flight"),
        password=os.environ["MYSQL_FLIGHT_PASSWORD"],
        database=MYSQL_DB,
    )


RATE_KEYS = {
    "airline_rate": ["airline_code"],
    "origin_rate": ["origin"],
    "dest_rate": ["dest"],
    "route_rate": ["origin", "dest"],
    "airline_origin_rate": ["airline_code", "origin"],
    "airline_month_rate": ["airline_code", "month_s"],
    "origin_month_rate": ["origin", "month_s"],
    "airline_route_rate": ["airline_code", "origin", "dest"],
    "origin_dow_hour_rate": ["origin", "day_of_week", "dep_hour"],
}


def add_rates(df: DataFrame) -> DataFrame:
    # Freeze at the train boundary. Use a constant cold start, never the full sample mean.
    day = F.datediff("fl_date", F.lit("1970-01-01"))
    history = F.when(F.col("fl_date") < "2022-01-01", F.col("label"))
    for name, keys in RATE_KEYS.items():
        w = Window.partitionBy(*keys).orderBy(day).rangeBetween(Window.unboundedPreceding, -3)
        alpha = {"airline_route_rate": 30.0, "origin_dow_hour_rate": 50.0}.get(name, 20.0)
        df = df.withColumn(name, (F.coalesce(F.sum(history).over(w), F.lit(0.0)) + alpha * 0.18)
                           / (F.count(history).over(w) + alpha))
    return df


def add_traffic(schedule: DataFrame) -> DataFrame:
    # Count scheduled services before filtering on outcomes, including cancellations.
    for airport in ("origin", "dest"):
        w = Window.partitionBy("fl_date", airport, "dep_hour")
        schedule = schedule.withColumn(f"{airport}_hour_traffic", F.count("*").over(w))
    return schedule


def add_recent(schedule):
    # Offline estimate at scheduled departure. Only use flags already observable
    # before this minute, including earlier flights that have not yet departed.
    minute = F.col("dep_hour") * 60 + F.substring("crs_dep_time", 3, 2).cast("int")
    late = F.when((F.col("cancelled") == 0) & F.col("dep_delay").isNotNull(),
                  (F.col("dep_delay") >= 15).cast("int"))
    airport = Window.partitionBy("fl_date", "origin").orderBy(minute).rangeBetween(-195, -16)
    carrier = Window.partitionBy("fl_date", "origin", "airline_code").orderBy(minute).rangeBetween(-375, -16)
    def rate(w):
        return (F.coalesce(F.sum(late).over(w), F.lit(0)) + 0.9) / (F.count(late).over(w) + 5)
    by_origin = Window.partitionBy("fl_date", "origin").orderBy(minute)
    # A 60-minute delay flag is only known once the full hour has passed.
    severe = F.when(late.isNotNull(), (F.col("dep_delay") >= 60).cast("int"))
    known = by_origin.rangeBetween(-240, -61)
    return (schedule.withColumn("rate_30", rate(by_origin.rangeBetween(-45, -16)))
            .withColumn("rate_60", rate(by_origin.rangeBetween(-75, -16)))
            .withColumn("rate_360", rate(by_origin.rangeBetween(-375, -16)))
            .withColumn("rate_trend", F.col("rate_60") - F.col("rate_360"))
            .withColumn("severe_rate", (F.coalesce(F.sum(severe).over(known), F.lit(0)) + 0.25)
                        / (F.count(severe).over(known) + 5))
            .withColumn("recent_count", F.count(late).over(airport))
            .withColumn("recent_rate", rate(airport))
            .withColumn("carrier_recent_rate", rate(carrier)))


def set_threshold(model, threshold: float):
    if isinstance(model, LogisticRegressionModel):
        model.setThreshold(threshold)
    else:
        # Spark chooses argmax(probability[i] / thresholds[i]).
        model.setThresholds([1.0 - threshold, threshold])


def build_prep_stages(numeric=NUM_COLS) -> list:
    stages = []
    for c in CAT_COLS:
        stages.append(StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep"))
    for c in CAT_COLS:
        stages.append(OneHotEncoder(inputCol=c + "_idx", outputCol=c + "_oh", handleInvalid="keep"))
    stages.append(
        VectorAssembler(
            inputCols=[c + "_oh" for c in CAT_COLS] + numeric,
            outputCol="features",
            handleInvalid="keep",
        )
    )
    return stages


def feature_names(model: PipelineModel, n_features: int, numeric=NUM_COLS) -> list[str]:
    idx_labels: dict[str, list] = {}
    names: list[str] = []
    for stage in model.stages:
        if isinstance(stage, StringIndexerModel):
            idx_labels[stage.getOutputCol()] = list(stage.labels)
        elif isinstance(stage, OneHotEncoderModel):
            in_col = stage.getInputCol()
            cat = in_col[:-4] if in_col.endswith("_idx") else in_col
            labels = idx_labels.get(in_col, [])
            sizes = list(stage.categorySizes)
            size = int(sizes[0]) if sizes else 0
            drop_last = bool(stage.getDropLast())
            # handleInvalid=keep 会额外占一个维度（invalid bucket），dropLast 不再减少维度
            n_dims = size if stage.getHandleInvalid() == "keep" else size - (1 if drop_last and size > 1 else 0)
            for i in range(max(0, n_dims)):
                lab = labels[i] if i < len(labels) else "__invalid__"
                names.append(f"{cat}={lab}")
    names.extend(numeric)
    if len(names) != n_features:
        names = [f"f{i}" for i in range(n_features)]
    return names


def top_importance(model: PipelineModel, numeric=NUM_COLS) -> list[dict]:
    final = model.stages[-1]
    if hasattr(final, "featureImportances"):
        vals = list(final.featureImportances.toArray())
    elif hasattr(final, "coefficients"):
        vals = list(abs(float(x)) for x in final.coefficients.toArray())
    else:
        return []
    names = feature_names(model, len(vals), numeric)
    pairs = sorted(zip(names, vals), key=lambda kv: kv[1], reverse=True)[:15]
    return [{"feature": k, "importance": round(float(v), 6)} for k, v in pairs]


def evaluate(pred: DataFrame) -> dict:
    auc = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    ).evaluate(pred)
    pr_auc = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(pred)
    acc = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    ).evaluate(pred)
    f1 = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1"
    ).evaluate(pred)
    prec = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="precisionByLabel", metricLabel=1.0
    ).evaluate(pred)
    rec = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="recallByLabel", metricLabel=1.0
    ).evaluate(pred)
    cm = {f"{int(r['label'])}->{int(r['prediction'])}": int(r["count"])
          for r in pred.groupBy("label", "prediction").count().collect()}
    positive_f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
    return {"pr_auc": pr_auc, "positive_f1": positive_f1, "auc": auc, "accuracy": acc, "f1": f1, "precision": prec, "recall": rec, "cm": cm}


def tune_threshold(model: PipelineModel, val_df: DataFrame) -> float:
    scored = model.transform(val_df).select(vector_to_array("probability")[1].alias("p"), "label")
    bins = scored.groupBy(F.ceil(F.col("p") * 100).alias("bin")).agg(
        F.sum("label").alias("pos"), F.count("*").alias("n")).collect()
    positives = sum(r.pos for r in bins)
    def f1(i):
        tp = sum(r.pos for r in bins if r.bin > i)
        count = sum(r.n for r in bins if r.bin > i)
        return 2 * tp / (positives + count) if positives + count else 0
    return max(range(5, 96), key=f1) / 100


def write_metrics(model_name: str, version: str, val: dict, test: dict,
                  importance: list[dict], threshold: float) -> None:
    conn = mysql_conn()
    cur = conn.cursor()
    cur.execute("SHOW COLUMNS FROM ads_model_metrics LIKE 'pr_auc'")
    if not cur.fetchone():
        cur.execute("ALTER TABLE ads_model_metrics ADD COLUMN pr_auc DOUBLE NULL")
    cur.execute(
        """
        INSERT INTO ads_model_metrics
          (model_name, model_version, auc, val_auc, threshold, accuracy, f1, precision_score, recall_score,
           confusion_matrix, feature_importance, train_time, pr_auc)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON DUPLICATE KEY UPDATE pr_auc=VALUES(pr_auc), auc=VALUES(auc), val_auc=VALUES(val_auc), threshold=VALUES(threshold),
          accuracy=VALUES(accuracy), f1=VALUES(f1), precision_score=VALUES(precision_score),
          recall_score=VALUES(recall_score), confusion_matrix=VALUES(confusion_matrix),
          feature_importance=VALUES(feature_importance), train_time=VALUES(train_time)
        """,
        (
            model_name, version,
            float(test["auc"]), float(val["auc"]), float(threshold),
            float(test["accuracy"]), float(test["f1"]),
            float(test["precision"]), float(test["recall"]),
            json.dumps(test["cm"], ensure_ascii=False),
            json.dumps(importance, ensure_ascii=False),
            dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), float(test["pr_auc"]),
        ),
    )
    conn.commit()
    cur.close()
    conn.close()
    print(f"metrics {model_name}: val_auc={val['auc']:.4f} test_auc={test['auc']:.4f} "
          f"threshold={threshold:.2f} weighted_f1={test['f1']:.4f} positive_f1={test['positive_f1']:.4f} precision={test['precision']:.3f} recall={test['recall']:.3f}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--feature-path", help="Create a reusable Parquet feature snapshot")
    ap.add_argument("--rotation-path", help="BTS as-of features at departure (lead 0)")
    ap.add_argument("--reuse-features", action="store_true")
    ap.add_argument("--min-val-auc", type=float, default=0.0, help="Minimum validation AUC to publish")
    ap.add_argument("--models", default="lr,rf,gbt")
    ap.add_argument("--tree-sample", type=float, default=1.0)
    ap.add_argument("--top-predictions", type=int, default=5000)
    args = ap.parse_args()
    wanted = [m.strip().lower() for m in args.models.split(",") if m.strip()]

    spark = SparkSession.builder.appName("train_model").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if args.reuse_features:
        base = spark.read.parquet(args.feature_path)
    else:
        base = build_features(spark)
        if args.feature_path:
            base.write.parquet(args.feature_path)
            base = spark.read.parquet(args.feature_path)
    numeric = NUM_COLS
    if args.rotation_path:
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
        from spark.streaming.preflight import ROTATION
        numeric = NUM_COLS + ROTATION
        keys = ["fl_date", "airline_code", "fl_number", "origin", "dest", "crs_dep_time"]
        rotation = (spark.read.parquet(args.rotation_path).withColumnRenamed("airline", "airline_code")
                    .withColumn("fl_date", F.to_date("fl_date")).select(*keys, *ROTATION))
        if rotation.groupBy(*keys).count().where("count > 1").take(1):
            raise ValueError("duplicate BTS flight keys")
        base = base.join(rotation, keys, "left")
    train_and_publish(spark, base, args, wanted, numeric)
    spark.stop()


def build_features(spark):
    schedule = spark.read.parquet(DWD).select(
        "fl_date", "airline_code", "fl_number", "origin", "dest", "crs_dep_time", "dep_hour",
        "month", "day_of_week", "distance", "crs_elapsed_time", "cancelled", "dep_delay", "arr_delay",
    )
    base = (
        add_recent(add_traffic(schedule))
        .filter((F.col("cancelled") == 0) & F.col("arr_delay").isNotNull())
        .filter(F.col("distance").isNotNull())
        .withColumn("label", (F.col("arr_delay") >= 15).cast("double"))
        .withColumn("month_s", F.lpad(F.col("month").cast("string"), 2, "0"))
        .withColumn("day_of_week_s", F.col("day_of_week").cast("string"))
        .withColumn("is_weekend", F.when(F.col("day_of_week") >= 6, 1).otherwise(0))
        .withColumn("is_holiday", F.when(F.col("fl_date").cast("string").isin(*US_HOLIDAYS), 1).otherwise(0))
    )
    try:
        weather = (
            spark.read.parquet(WEATHER_PATH)
            .withColumn("fl_date", F.to_date("fl_date"))
            .dropDuplicates(["origin", "fl_date", "dep_hour"])
            .withColumn(
                "weather_cat",
                F.when(F.col("flight_category") == "VFR", 3)
                .when(F.col("flight_category") == "MVFR", 2)
                .when(F.col("flight_category") == "IFR", 1)
                .when(F.col("flight_category") == "LIFR", 0)
                .otherwise(-1),
            )
        )
        w_origin = weather.select(
            "origin", F.date_add("fl_date", F.when(F.col("dep_hour") == 23, 1).otherwise(0)).alias("fl_date"),
            ((F.col("dep_hour") + 1) % 24).alias("dep_hour"),
            F.col("visib").alias("weather_visib"),
            F.col("wind").alias("weather_wind"),
            F.col("precip").alias("weather_precip"),
            "weather_cat",
        )
        w_dest = weather.select(
            F.col("origin").alias("dest"), F.date_add("fl_date", 1).alias("fl_date"), "dep_hour",
            F.col("visib").alias("dest_visib"),
            F.col("wind").alias("dest_wind"),
            F.col("precip").alias("dest_precip"),
            F.col("weather_cat").alias("dest_cat"),
        )
        base = base.join(w_origin, ["origin", "fl_date", "dep_hour"], "left")
        base = base.join(w_dest, ["dest", "fl_date", "dep_hour"], "left")
        print(f"weather history (origin+dest) joined from {WEATHER_PATH}")
    except Exception as exc:
        print(f"weather history unavailable: {exc}")
        for c in ("weather_visib", "weather_wind", "weather_precip", "dest_visib", "dest_wind", "dest_precip"):
            base = base.withColumn(c, F.lit(-1.0))
        base = base.withColumn("weather_cat", F.lit(-1))
        base = base.withColumn("dest_cat", F.lit(-1))
    for c in ("crs_elapsed_time", "weather_visib", "weather_wind", "weather_precip",
              "dest_visib", "dest_wind", "dest_precip"):
        base = base.withColumn(c, F.coalesce(F.col(c), F.lit(-1.0)))
    base = base.withColumn("weather_cat", F.coalesce(F.col("weather_cat"), F.lit(-1)))
    base = base.withColumn("dest_cat", F.coalesce(F.col("dest_cat"), F.lit(-1)))

    # 滞后三天，给跨夜、跨时区及长延误航班留出抵达时间
    day = F.datediff("fl_date", F.lit("1970-01-01"))
    for key, name in (("origin", "origin_lag3_day_rate"), ("airline_code", "airline_lag3_day_rate")):
        lag = Window.partitionBy(key).orderBy(day).rangeBetween(-3, -3)
        base = base.withColumn(name, F.coalesce(F.avg("label").over(lag), F.lit(0.18)))

    # 同机场前 2-4 小时的平均起飞延误（前序航班已完成，避免同时刻信息泄漏）
    # Only use departures observed before the next-but-one hour starts.
    minute = F.substring("crs_dep_time", 3, 2).cast("int")
    hourly = (schedule.filter((F.col("cancelled") == 0) & (minute + F.col("dep_delay") < 120))
              .groupBy("origin", "fl_date", "dep_hour").agg(F.avg("dep_delay").alias("_hour_dep")))
    hours = schedule.select("origin", "fl_date", "dep_hour").distinct()
    w = Window.partitionBy("origin", "fl_date").orderBy("dep_hour").rangeBetween(-4, -2)
    hourly = (hours.join(hourly, ["origin", "fl_date", "dep_hour"], "left")
              .withColumn("origin_prev_dep_delay", F.avg("_hour_dep").over(w)).drop("_hour_dep"))
    base = base.join(hourly, ["origin", "fl_date", "dep_hour"], "left")
    base = base.fillna({"origin_prev_dep_delay": 0.0})
    base = add_rates(base.drop("cancelled", "arr_delay", "dep_delay", "month"))
    return base


def train_and_publish(spark, base, args, wanted, numeric=NUM_COLS):
    base = base.persist(StorageLevel.MEMORY_AND_DISK)
    if args.rotation_path and base.where("fleet_volume IS NULL").take(1):
        raise ValueError("incomplete BTS coverage")
    base.count()
    train = base.filter(F.col("fl_date") < "2022-01-01")
    val = base.filter((F.col("fl_date") >= "2022-01-01") & (F.col("fl_date") < "2023-01-01"))
    test = base.filter(F.col("fl_date") >= "2023-01-01")
    print(f"rows train={train.count()} val={val.count()} test={test.count()}")

    tree_train = train.sample(False, args.tree_sample, seed=42).cache() if args.tree_sample < 1 else train
    print(f"tree_train={tree_train.count()} (sample={args.tree_sample})")

    prep = build_prep_stages(numeric)
    # Trees use historical rate encodings in place of sparse dummy columns.
    tree_prep = [VectorAssembler(inputCols=numeric, outputCol="features")]
    pipelines = {
        "lr": Pipeline(stages=prep + [
            StandardScaler(inputCol="features", outputCol="scaled", withMean=False, withStd=True),
            LogisticRegression(featuresCol="scaled", labelCol="label", maxIter=50, regParam=0.01),
        ]),
        "rf": Pipeline(stages=tree_prep + [
            RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=50,
                                   maxDepth=7, maxBins=32, subsamplingRate=1.0, seed=42),
        ]),
        "gbt": Pipeline(stages=tree_prep + [
            GBTClassifier(labelCol="label", featuresCol="features", maxIter=40,
                          maxDepth=5, stepSize=0.1, maxBins=32, seed=42),
        ]),
    }
    ts = dt.datetime.now().strftime("%Y%m%d%H%M%S")
    results = {}
    for name in wanted:
        if name not in pipelines:
            print(f"skip unknown model {name}")
            continue
        data = tree_train if name in ("rf", "gbt") else train
        print(f"=== training {name} on {data.count()} rows ===")
        model = pipelines[name].fit(data)
        threshold = tune_threshold(model, val)
        final = model.stages[-1]
        set_threshold(final, threshold)
        val_pred = model.transform(val).select("label", "rawPrediction", "prediction").cache()
        test_pred = model.transform(test).select("label", "rawPrediction", "prediction", "probability",
            "fl_date", "airline_code", "fl_number", "origin", "dest", "crs_dep_time").cache()
        val_metrics = evaluate(val_pred)
        test_metrics = evaluate(test_pred)
        version = f"{name}-v{'2.3' if args.rotation_path else '2.2'}-{ts}"
        importance = top_importance(model, numeric)
        print("evaluation", json.dumps(dict(version=version, threshold=threshold, val=val_metrics, test=test_metrics)), flush=True)
        write_metrics(name, version, val_metrics, test_metrics, importance, threshold)
        results[name] = {
            "model": model, "version": version, "val": val_metrics, "test": test_metrics,
            "test_pred": test_pred, "importance": importance,
        }
        val_pred.unpersist()

    best_name = max(results, key=lambda k: results[k]["val"]["auc"])
    best = results[best_name]
    for k, v in results.items():
        if k != best_name:
            v["test_pred"].unpersist()
    print(f"best model by val AUC: {best_name} ({best['val']['auc']:.4f})")
    with closing(mysql_conn()) as conn, closing(conn.cursor()) as cur:
        cur.execute("SELECT MAX(m.val_auc) FROM ads_predictions p "
                    "JOIN ads_model_metrics m ON p.model_version=m.model_version")
        published = cur.fetchone()[0]
    floor = max(args.min_val_auc, published or 0.)
    if not best["val"]["auc"] > floor:
        print("Validation gate not met, keeping the previous publication")
        return
    best["model"].write().save(f"{MODEL_ROOT}/{best['version']}")

    pred = (
        best["test_pred"]
        .withColumn("predict_score", vector_to_array("probability")[1])
        .withColumn("predict_label", F.col("prediction").cast("int"))
        .withColumn("model_version", F.lit(best["version"]))
        .select("fl_date", "airline_code", "fl_number", "origin", "dest", "crs_dep_time",
                "predict_score", "predict_label", "model_version")
    )
    pred.write.mode("errorifexists").option("compression", "snappy").parquet(
        f"{PRED_ROOT}/{best['version']}"
    )
    top = pred.orderBy(F.desc("predict_score")).limit(args.top_predictions)
    rows = [tuple(row) for row in top.collect()]
    if not rows:
        raise ValueError("empty prediction set")
    conn = mysql_conn()
    try:
        cur = conn.cursor()
        stage = f"ads_predictions_stage_{ts}"
        cur.execute(f"CREATE TABLE {stage} LIKE ads_predictions")
        cur.executemany(f"INSERT INTO {stage} (fl_date,airline_code,fl_number,origin,dest,"
                        "crs_dep_time,predict_score,predict_label,model_version) VALUES "
                        "(%s,%s,%s,%s,%s,%s,%s,%s,%s)", rows)
        cur.execute(f"SELECT COUNT(*) FROM {stage} WHERE model_version=%s AND predict_score BETWEEN 0 AND 1",
                    (best["version"],))
        if cur.fetchone()[0] != len(rows):
            raise ValueError("invalid staging table")
        conn.commit()
        cur.execute(f"RENAME TABLE ads_predictions TO ads_predictions_backup_{ts}, {stage} TO ads_predictions")
    finally:
        conn.close()
    print(f"predictions written: top={args.top_predictions} model={best['version']}")
    print("feature importance top:", json.dumps(best["importance"], ensure_ascii=False))
    base.unpersist()


if __name__ == "__main__":
    main()
