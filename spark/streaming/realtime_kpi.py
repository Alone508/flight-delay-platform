#!/usr/bin/env python3
"""Spark Structured Streaming：Kafka flight-events -> 1 分钟机场 KPI。

输出：
  - MySQL ads_realtime_kpi（按 stat_time+airport 幂等 upsert）
  - MySQL ads_alerts（平均延误 >30 分钟或延误比例 >30%）
  - HDFS /flight/dws/realtime_kpi（Parquet append）

用法：
  spark-submit --master 'local[4]' --driver-memory 2g \
    spark/streaming/realtime_kpi.py --starting-offsets latest
"""
from __future__ import annotations

import argparse
import datetime as dt
import math
import os

import happybase
import mysql.connector
from contextlib import closing
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

MYSQL_DB = os.environ.get("MYSQL_DATABASE", "flight_delay")
HDFS_OUT = "hdfs://localhost:9000/flight/dws/realtime_kpi"

EVENT_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("seq", T.IntegerType()),
    T.StructField("weather", T.StructType([
        T.StructField("wind", T.DoubleType()), T.StructField("visib", T.DoubleType()),
        T.StructField("flight_category", T.StringType()),
    ])),
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("source_time", T.TimestampType()),
    T.StructField("flight", T.StructType([
        T.StructField("fl_date", T.StringType()),
        T.StructField("airline", T.StringType()),
        T.StructField("fl_number", T.IntegerType()),
        T.StructField("origin", T.StringType()),
        T.StructField("dest", T.StringType()),
        T.StructField("crs_dep_time", T.StringType()),
        T.StructField("dep_delay", T.DoubleType()),
        T.StructField("arr_delay", T.DoubleType()),
        T.StructField("cancelled", T.IntegerType()),
        T.StructField("diverted", T.IntegerType()),
        T.StructField("distance", T.IntegerType()),
        T.StructField("crs_elapsed_time", T.DoubleType()),
    ])),
])


def fnum(v, default: float = 0.0) -> float:
    try:
        x = float(v)
        return default if math.isnan(x) or math.isinf(x) else x
    except (TypeError, ValueError):
        return default


def fnum_or_none(v):
    if v is None:
        return None
    x = fnum(v, default=float("nan"))
    return None if math.isnan(x) else x


def mysql_conn():
    return mysql.connector.connect(
        host=os.environ.get("MYSQL_HOST", "127.0.0.1"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ.get("MYSQL_FLIGHT_USER", "flight"),
        password=os.environ["MYSQL_FLIGHT_PASSWORD"],
        database=MYSQL_DB,
    )


def load_weather() -> dict[str, tuple]:
    try:
        conn = mysql_conn()
        cur = conn.cursor()
        cur.execute("SELECT airport, visib, wind, flight_category FROM weather_latest")
        rows = {r[0]: (r[1], r[2], r[3]) for r in cur.fetchall()}
        cur.close()
        conn.close()
        return rows
    except Exception as exc:
        print(f"[realtime] weather_latest 读取失败: {exc}", flush=True)
        return {}


def aggregate(parsed: DataFrame) -> DataFrame:
    flights = (
        parsed.filter((F.col("event_type") == "flight_status") & F.col("event_time").isNotNull())
        .filter(F.col("flight.origin").isNotNull())
        .withWatermark("event_time", "5 minutes")
    )

    # 保留原聚合状态布局，取消与未知延误都不参与均值。
    delay = F.col("flight.dep_delay")
    cancelled = F.coalesce(F.col("flight.cancelled"), F.lit(0))
    valid = (cancelled == 0) & delay.isNotNull() & ~F.isnan(delay)
    eligible = F.col("departures") - F.col("cancelled")
    return (
        flights.groupBy(F.window("event_time", "1 minute"), F.col("flight.origin").alias("airport"))
        .agg(
            F.count(F.when(valid | (cancelled == 1), 1)).alias("departures"),
            F.sum(F.when(valid & (delay >= 15), 1).otherwise(0)).alias("delayed_flights"),
            F.sum(F.when(cancelled == 1, 1).otherwise(0)).alias("cancelled"),
            F.avg(F.when(valid, delay)).alias("avg_dep_delay"),
        )
        .withColumn("ontime_rate", F.when(eligible > 0, 1 - F.col("delayed_flights") / eligible))
    )


def alert_level(avg_delay, ratio):
    if avg_delay > 60 or ratio > 0.5:
        return "CRITICAL"
    if avg_delay > 30 or ratio > 0.3:
        return "WARN"
    return "RECOVERED"


def sync_alert(cur, row):
    stat_time, airport, departures, delayed, cancelled, avg_delay = row[:6]
    eligible = departures - cancelled
    ratio = delayed / eligible if eligible else 0.0
    level = alert_level(avg_delay, ratio)
    reason = f"avg_dep_delay={avg_delay:.1f}, delayed_ratio={ratio:.2f}"
    # KPI upsert already holds the exclusive (stat_time, airport) lock in this transaction.
    cur.execute("SELECT id FROM ads_alerts WHERE airport=%s AND alert_time=%s "
                "ORDER BY id DESC LIMIT 1 FOR UPDATE", (airport, stat_time))
    existing = cur.fetchone()
    values = (level, reason, avg_delay, ratio)
    if existing:
        cur.execute("UPDATE ads_alerts SET level=%s, reason=%s, avg_delay=%s, delayed_ratio=%s "
                    "WHERE id=%s", values + (existing[0],))
    elif level != "RECOVERED":
        cur.execute("INSERT INTO ads_alerts (alert_time,airport,level,reason,avg_delay,delayed_ratio) "
                    "VALUES (%s,%s,%s,%s,%s,%s)", (stat_time, airport) + values)


def write_mysql(conn, kpi_rows):
    with closing(conn.cursor()) as cur:
        cur.executemany(
            "INSERT INTO ads_realtime_kpi "
            "(stat_time, airport, departures, delayed_flights, cancelled, avg_dep_delay, ontime_rate, visib, wind, flight_category) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
            "ON DUPLICATE KEY UPDATE departures=VALUES(departures), delayed_flights=VALUES(delayed_flights), "
            "cancelled=VALUES(cancelled), avg_dep_delay=VALUES(avg_dep_delay), ontime_rate=VALUES(ontime_rate), "
            "visib=VALUES(visib), wind=VALUES(wind), flight_category=VALUES(flight_category)",
            kpi_rows,
        )
        for row in kpi_rows:
            sync_alert(cur, row)
    conn.commit()


def write_airports(table, rows):
    # Spark update mode supplies full window snapshots, including late corrections.
    with table.batch() as batch:
        for row in rows:
            ts, airport, total, delayed, cancelled, avg = row[:6]
            values = {"departures": total, "delayed": delayed, "cancelled": cancelled,
                      "avg_dep_delay": round(avg, 2) if total > cancelled else "",
                      "updated_at": dt.datetime.now().isoformat(timespec="seconds")}
            batch.put(f"{airport}|{ts:%Y-%m-%d %H:%M}".encode(),
                      {f"m:{k}".encode(): str(v).encode() for k, v in values.items()})


def handle_batch(batch_df: DataFrame, batch_id: int) -> None:
    # Two actions on a stateful microbatch must use the same materialized snapshot.
    batch = batch_df.withColumn("stat_time", F.col("window.start")).drop("window").persist()
    try:
        write_snapshot(batch, batch_id)
    finally:
        batch.unpersist()


def write_snapshot(batch: DataFrame, batch_id: int) -> None:
    rows = batch.collect()
    if not rows:
        return
    weather = load_weather()
    kpi_rows = []
    for r in rows:
        visib, wind, cat = weather.get(r.airport, (None, None, None))
        # Legacy NOT NULL columns use 0 for empty windows. API exposes NULL.
        kpi_rows.append((r.stat_time, r.airport, r.departures, r.delayed_flights, r.cancelled,
                         fnum(r.avg_dep_delay), fnum(r.ontime_rate),
                         fnum_or_none(visib), fnum_or_none(wind), cat))
    with closing(happybase.Connection(host="localhost", port=9090, timeout=10000)) as conn:
        write_airports(conn.table("airport_realtime"), kpi_rows)
    with closing(mysql_conn()) as conn:
        write_mysql(conn, kpi_rows)
    batch.write.mode("append").option("compression", "snappy").parquet(HDFS_OUT)
    print(f"[realtime] batch={batch_id} rows={len(rows)}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topic", default="flight-events")
    ap.add_argument("--checkpoint", default="hdfs://localhost:9000/flight/checkpoint/realtime")
    ap.add_argument("--replay-output", default="hdfs://localhost:9000/flight/dws/replay_kpi")
    ap.add_argument("--trigger", default="10 seconds")
    ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--timeout", type=int, default=0, help="秒；0 表示一直运行")
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("realtime_kpi")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.streaming.checkpointLocation", args.checkpoint)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")
    ).select("e.*")

    from replay_windows import process

    # Independent checkpoint: old wall-clock watermarks must never discard a historical run.
    replay = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap_servers)
              .option("subscribe", args.topic).option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 5000).load()
              .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
              .select("e.*").filter(F.col("run_id").isNotNull() & (F.col("event_type") == "flight_status"))
              .withColumn("source_minute", F.date_trunc("minute", "source_time")))
    replay_query = (replay.writeStream
                    .option("checkpointLocation", args.checkpoint.rstrip("/") + "_replay")
                    .trigger(processingTime=args.trigger)
                    .foreachBatch(lambda df, i: process(df, i, mysql_conn, alert_level, write_airports, args.replay_output))
                    .start())
    agg = aggregate(parsed.filter(F.col("run_id").isNull()))

    query = (
        agg.writeStream.outputMode("update")
        .foreachBatch(handle_batch)
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=args.trigger)
        .start()
    )
    print(f"[realtime] started query={query.id} checkpoint={args.checkpoint}", flush=True)
    if args.timeout > 0:
        spark.streams.awaitAnyTermination(args.timeout)
        replay_query.stop()
        if query.isActive:
            query.stop()
        print("[realtime] stopped by timeout", flush=True)
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
