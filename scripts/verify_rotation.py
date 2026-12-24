"""Retrospective tail audit only. Never feed these matches into the model."""
import argparse
from pathlib import Path
import sys

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from collector.rotation import KEY, ROOT, patterns, minutes, read_month


def audit(root, month):
    previous = read_month(root, month-1)
    current = read_month(root, month)
    cutoff = month.start_time - pd.Timedelta(days=3)
    links = patterns(previous[previous.fl_date < cutoff])
    targets = pd.read_parquet(root / "features/30" / f"{month}.parquet")
    targets = targets[targets.link_confidence > 0].copy()
    targets["crs_dep_time"] = targets.crs_dep_time.astype(int)
    dep = targets.fl_date.to_numpy(dtype="datetime64[D]").astype("int64")*1440 + minutes(targets.crs_dep_time)
    targets["end"] = dep - targets.turn_minutes.astype(int)
    keys = ["airline", "origin", "dest", "fl_number"]
    plans = targets.merge(links[keys + ["in_number"]], on=keys, validate="many_to_one")
    arrivals = pd.concat([previous[previous.fl_date >= cutoff], current])
    arrivals = arrivals[["airline", "dest", "end", "fl_number", "tail"]].rename(
        columns={"dest": "origin", "fl_number": "in_number", "tail": "prior"})
    inbound_key = ["airline", "origin", "end", "in_number"]
    pairs = plans.merge(arrivals.drop_duplicates(inbound_key, keep=False), on=inbound_key, validate="many_to_one")
    pairs = pairs.merge(current[KEY + ["tail"]].drop_duplicates(KEY, keep=False), on=KEY)
    valid = pairs["tail"].str.fullmatch("N[A-Z0-9]{2,5}", na=False) & pairs.prior.str.fullmatch("N[A-Z0-9]{2,5}", na=False)
    correct = pairs["tail"] == pairs.prior
    confident = valid & (pairs.link_confidence >= .5)
    return [len(targets), int(valid.sum()), int((valid & correct).sum()),
            int(confident.sum()), int((confident & correct).sum())]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--start", default="2023-01")
    parser.add_argument("--end", default="2023-08")
    args = parser.parse_args()
    for period in pd.period_range(args.start, args.end, freq="M"):
        print(period, *audit(args.root, period), flush=True)
