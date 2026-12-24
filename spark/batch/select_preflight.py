"""Choose per-horizon models on validation data, then report on untouched test flights."""
import argparse
import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]


def stats(y, p, cut):
    positive = p > cut
    hits = int(y[positive].sum())
    predicted = int(positive.sum())
    actual = int(y.sum())
    return dict(threshold=float(cut), precision=hits / max(1, predicted), recall=hits / max(1, actual),
                positive_f1=2 * hits / max(1, actual + predicted), hits=hits, warnings=predicted,
                actual=actual, rows=len(y))


def evaluate(y, p, cut):
    # Group equal scores so tie order cannot affect either area.
    order = np.argsort(-p)
    ends = np.r_[np.flatnonzero(np.diff(p[order])), len(y)-1]
    tp = np.cumsum(y[order])[ends]
    fp = ends + 1 - tp
    recall = np.r_[0., tp / tp[-1]]
    precision = tp / (ends + 1)
    return dict(stats(y, p, cut),
                roc_auc=float(np.trapezoid(recall, np.r_[0., fp / fp[-1]])),
                pr_auc=float(np.trapezoid(np.r_[precision[0], precision], recall)),
                brier=float(np.mean((y - p) ** 2)))


def tune(y, p):
    # O(n log n) once rather than scanning a million rows for every threshold.
    order = np.argsort(p)
    cuts = np.arange(1, 901) / 1000
    positions = np.searchsorted(p[order], cuts, side="right")
    prefix = np.r_[0, np.cumsum(y[order])]
    hits = prefix[-1] - prefix[positions]
    recall = hits / prefix[-1]
    f1 = 2 * hits / (prefix[-1] + len(y) - positions)
    eligible = np.where(recall >= .60)[0]
    if not len(eligible):
        raise ValueError("No threshold satisfies validation recall")
    return float(cuts[eligible[np.argmax(f1[eligible])]])


def combinations():
    for name in ("lr", "lr_light", "rf", "gbt"):
        yield {name: 1.}
    for lr in ("lr", "lr_light"):
        for tree in ("rf", "gbt"):
            for weight in (.25, .5, .75):
                yield {lr: weight, tree: 1 - weight}


def blend(frame, weights):
    return sum(frame[k].to_numpy() * w for k, w in weights.items())


def choose(val):
    y = val.label.to_numpy()
    candidates = []
    for weights in combinations():
        p = blend(val, weights)
        row = stats(y, p, tune(y, p))
        row["weights"] = weights
        candidates.append(row)
    return max(candidates, key=lambda r: (r["positive_f1"], r["precision"])), candidates


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    v1 = json.loads((ROOT / "models/preflight-lr-v1.json").read_text())
    artifact = dict(version=args.output.stem, schema=2, valid_from="2023-01-01", horizons={})
    report = {}
    for lead in ("120", "30"):
        df = pq.read_table(args.work / f"scores-{lead}").to_pandas()
        val = df[df.fl_date.astype(str) < "2023-01-01"]
        winner, candidates = choose(val)
        weights, cut = winner["weights"], winner["threshold"]
        pv = blend(val, weights)
        high = max(cut + .001, round(float(np.quantile(pv, .90)), 4))
        models = json.loads((args.work / f"candidates-{lead}.json").read_text())
        artifact["horizons"][lead] = dict(threshold=cut, high_threshold=high,
            ensemble=[dict(name=k, weight=w, model=models[k]) for k, w in weights.items()])
        test = df[df.fl_date.astype(str) >= "2023-01-01"]
        y = test.label.to_numpy()
        p = blend(test, weights)
        comparison = dict(baseline=evaluate(y, test.baseline.to_numpy(), v1["threshold"]),
                          selected=evaluate(y, p, cut), high_risk=stats(y, p, high))
        month = test.fl_date.astype(str).str[:7]
        monthly = {m: stats(y[mask], p[mask], cut) for m in sorted(month.unique())
                   for mask in [(month == m).to_numpy()]}
        report[lead] = dict(validation=candidates, winner=winner, test=comparison, monthly=monthly)
        print(lead, weights, comparison)
    with args.output.open("x") as f:
        json.dump(artifact, f, allow_nan=False, separators=(",", ":"))
        f.write("\n")
    (args.work / "report.json").write_text(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
