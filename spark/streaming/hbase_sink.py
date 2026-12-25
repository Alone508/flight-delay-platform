#!/usr/bin/env python3
"""独立 Kafka -> HBase 写入进程（happybase / HBase Thrift 9090）。

写航班明细，机场窗口由 realtime_kpi.py 统一写入：
  flight_detail     rowkey = fl_date|origin|fl_number|crs_dep_time, cf=info

用法（先启动 hbase thrift）：
  python -I spark/streaming/hbase_sink.py --starting-offsets earliest
  python -I spark/streaming/hbase_sink.py --max-messages 100
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import time
from contextlib import closing

import happybase
from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata


def log(msg: str) -> None:
    print(f"[hbase-sink {dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


def b(v) -> bytes:
    return b"" if v is None or str(v).lower() == "nan" else str(v).encode("utf-8")


def status_of(f: dict) -> str:
    if int(f.get("cancelled") or 0) == 1:
        return "cancelled"
    if not b(f.get("arr_delay")):
        return "unknown"
    if float(f["arr_delay"]) >= 15:
        return "delayed"
    return "ontime"


def write_details(args, detail_rows):
    for attempt in range(3):
        try:
            with closing(happybase.Connection(host=args.thrift_host, port=args.thrift_port,
                                              timeout=10000)) as conn:
                with conn.table("flight_detail").batch() as batch:
                    for rowkey, data in detail_rows:
                        batch.put(rowkey, data)
            return
        except Exception as exc:
            log(f"flush failed ({attempt + 1}/3): {exc}")
            if attempt == 2:
                raise
            time.sleep(2)


def consume(consumer, args):
    processed = 0
    while True:
        # One poll per commit. No buffered records survive a rebalance or idle tail.
        size = args.flush_size
        if args.max_messages:
            size = min(size, args.max_messages - processed)
        records = consumer.poll(timeout_ms=int(args.flush_interval * 1000), max_records=size)
        detail_rows = []
        offsets = {}
        for partition, messages in records.items():
            for msg in messages:
                offsets[partition] = OffsetAndMetadata(msg.offset + 1, "", -1)
                event = msg.value
                # In forecast mode the status event deliberately omits the arrival result.
                detail_type = "flight_result" if event.get("forecast") else "flight_status"
                if event.get("event_type") != detail_type:
                    continue
                f = event.get("flight") or {}
                fl_date = f.get("fl_date")
                origin = f.get("origin")
                if not fl_date or not origin or f.get("fl_number") is None or not f.get("crs_dep_time"):
                    raise ValueError("incomplete flight key")
                rowkey = f"{fl_date}|{origin}|{f.get('fl_number')}|{f.get('crs_dep_time')}"
                detail_rows.append((
                    rowkey,
                    {
                        b"info:airline": b(f.get("airline")),
                        b"info:dest": b(f.get("dest")),
                        b"info:dep_delay": b(f.get("dep_delay")),
                        b"info:arr_delay": b(f.get("arr_delay")),
                        b"info:cancelled": b(f.get("cancelled")),
                        b"info:status": b(status_of(f)),
                        b"info:updated_at": b(event.get("event_time")),
                    },
                ))
        if detail_rows:
            write_details(args, detail_rows)
        if offsets:
            consumer.commit(offsets=offsets)
            processed += len(detail_rows)
            log(f"committed detail={len(detail_rows)} total={processed}")
        if args.max_messages and processed >= args.max_messages:
            return


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topic", default="flight-events")
    ap.add_argument("--group-id", default="hbase-sink")
    ap.add_argument("--thrift-host", default="localhost")
    ap.add_argument("--thrift-port", type=int, default=9090)
    ap.add_argument("--starting-offsets", default="earliest", choices=["latest", "earliest"])
    ap.add_argument("--flush-size", type=int, default=100)
    ap.add_argument("--flush-interval", type=float, default=2.0)
    ap.add_argument("--max-messages", type=int, default=0, help="0 表示一直运行")
    args = ap.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        auto_offset_reset=args.starting_offsets,
        enable_auto_commit=False,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    try:
        consume(consumer, args)
    finally:
        consumer.close(autocommit=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
