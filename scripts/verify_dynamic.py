"""Compare replay inputs to the Spark snapshot without touching live streams."""
import argparse
import datetime as dt
import math
import sys
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from collector.flight_replay import (DEFAULT_CSV, PROJECT_DIR, departure_index, forecast_event,
                                     history, load_rows, recent_counts, rotation_history, attach_rotation)
from spark.streaming.preflight import features


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("--rotation", type=Path, help="compare BTS propagation inputs too")
    parser.add_argument("--day", default="2023-06-15")
    args = parser.parse_args()
    df = load_rows(Path(DEFAULT_CSV), args.day, args.day)
    weather = history(df, PROJECT_DIR / "data/weather/parts")
    index = departure_index(df)
    rotations = rotation_history(df, args.rotation) if args.rotation else {}
    df["scheduled"] = df.groupby(["ORIGIN", df.source_dt.dt.floor("h")])["event_id"].transform("size")
    table = pq.read_table(args.work / "dynamic", filters=[("fl_date", "=", dt.date.fromisoformat(args.day))])
    if args.rotation:
        import pandas as pd
        rows = table.to_pandas(date_as_object=False)
        keys = ["fl_date", "airline", "fl_number", "origin", "dest", "crs_dep_time", "lead"]
        extra = pd.concat([pd.read_parquet(args.rotation / str(h) / (args.day[:7] + ".parquet"))
                           .assign(lead=h) for h in (30, 120)])
        joined = rows.merge(extra, on=keys, validate="one_to_one")
        assert len(joined) == len(table)
        records = joined.to_dict("records")
    else:
        records = table.to_pylist()
    expected = {(r["airline"], r["fl_number"], r["origin"], r["dest"], r["crs_dep_time"], r["lead"]): r
                for r in records}
    assert len(expected) == len(table) > 0
    for row in df.itertuples():
        for lead in (120, 30):
            issued = row.source_dt - dt.timedelta(minutes=lead)
            plan = forecast_event(row, issued, "flight_plan", lead, weather, 1)
            plan["recent"] = recent_counts(index, row, issued, dynamic=True)
            attach_rotation(plan, row, rotations)
            if args.rotation:
                assert "rotation" in plan
            f = plan["flight"]
            key = (f["airline"], f["fl_number"], f["origin"], f["dest"], row.crs_dep_time, lead)
            target = expected.pop(key, None)
            if target is None:
                continue
            for name, value in features(plan).items():
                ref = target[name]
                if isinstance(value, str):
                    assert value == ref, (key, name, value, ref)
                else:
                    assert math.isclose(value, ref, abs_tol=1e-7), (key, name, value, ref)
    assert not expected, len(expected)
    print(f"{args.day}: {len(table)} plans match Spark")


if __name__ == "__main__":
    main()
