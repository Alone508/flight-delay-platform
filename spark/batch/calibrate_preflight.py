"""Pair v3.1 scores by flight, calibrate on past observations and evaluate alert policies."""
import argparse
import datetime as dt
import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
from scipy.special import expit, logit

if __package__:
    from .fit_dynamic import ALL, check
else:
    from fit_dynamic import ALL, check

KEY = ["fl_date", "airline", "fl_number", "origin", "dest", "crs_dep_time"]


def tree_scores(part, df):
    cols = {k: df[k].to_numpy() for k in ALL}
    margin = np.zeros(len(df))

    def visit(node, ix):
        if isinstance(node, list):
            key, cut, left, right = node
            low = cols[key][ix] <= cut
            visit(left, ix[low])
            visit(right, ix[~low])
        else:
            margin[ix] += node

    for tree in part["trees"]:
        visit(tree, np.arange(len(df)))
    return expit(margin)


def paired(root, model):
    frames = []
    for lead, col in [("120", "early"), ("30", "late")]:
        part = model["horizons"][lead]
        df = pq.read_table(root / "dynamic" / ("lead=" + lead),
                           filters=[("fl_date", ">=", dt.date(2022, 1, 1))]).to_pandas(date_as_object=False)
        df[col] = tree_scores(part, df)
        check(part, df, df[col].to_numpy())
        frames.append(df[KEY + ["label", col]])
    data = frames[0].merge(frames[1], on=KEY + ["label"], validate="one_to_one")
    assert len(data) == len(frames[0]) == len(frames[1])
    return data[["fl_date", "label", "early", "late"]]


def fit(raw, labels, months, weight):
    # Logistic recalibration with a shared slope. Shrink monthly intercepts
    # toward the global intercept to reduce sensitivity to one unusual month.
    z = logit(raw)
    a, b = 1., 0.
    for _ in range(10):
        p = expit(a*z + b)
        w = p*(1-p)
        delta = np.linalg.solve([[w.sum(), w @ z], [w @ z, w @ (z*z)]],
                                [(labels-p).sum(), (labels-p) @ z])
        b += delta[0]
        a += delta[1]
        if np.max(np.abs(delta)) < 1e-9:
            break
    if not np.isfinite([a, b]).all() or a <= 0:
        raise ValueError("invalid Platt coefficients")
    offsets = []
    for m in range(1, 13):
        use = months == m
        x, y = a*z[use] + b, labels[use]
        offset = 0.
        if len(x) and weight:
            for _ in range(8):
                p = expit(x + offset)
                offset += (y-p).sum() / (p*(1-p)).sum()
        offsets.append(float(b + weight * offset))
    return dict(slope=float(a), intercepts=offsets)


def transform(raw, month, params):
    return expit(params["slope"] * logit(raw) + np.array(params["intercepts"])[month-1])


def metrics(y, p, cut):
    predicted = p > cut
    hits = int(y[predicted].sum())
    fp, fn = int(predicted.sum()) - hits, int(y.sum()) - hits
    bins = np.minimum((10*p).astype(int), 9)
    return dict(rows=len(y), hits=hits, fp=fp, fn=fn, precision=hits/max(1, hits+fp),
                recall=hits/max(1, hits+fn), f1=2*hits/max(1, 2*hits+fp+fn),
                brier=float(np.mean((y-p)**2)),
                ece=float(np.abs(np.bincount(bins, weights=y-p)).sum()/len(y)))


def balanced_cut(y, p, before):
    # Balance relative reductions in false alarms and misses, keeping the recall floor.
    order = np.argsort(p)
    cuts = np.arange(1501, 4000) / 10000
    idx = np.searchsorted(p[order], cuts, side="right")
    fn = np.r_[0., np.cumsum(y[order])][idx]
    fp = len(y) - idx - (y.sum()-fn)
    gain = np.minimum(1-fn/before["fn"], 1-fp/before["fp"])
    gain[fn > .4*y.sum()] = -np.inf
    return float(cuts[np.argmax(gain)]), float(gain.max())


def choose(y, raw, month, folds, old):
    candidates = {}
    for weight in (0., .5, 1.):
        pred = np.empty_like(raw)
        for f in np.unique(folds):
            train = folds != f
            params = fit(raw[train], y[train], month[train], weight)
            pred[~train] = transform(raw[~train], month[~train], params)
        candidates[weight] = pred
    brier = {k: float(np.mean((p-y)**2)) for k, p in candidates.items()}
    weight = min(brier, key=brier.get)
    p = candidates[weight]
    before = metrics(y, raw, old)
    threshold, gain = balanced_cut(y, p, before)
    after = metrics(y, p, threshold)
    print("validation", weight, threshold, brier, before, after, flush=True)
    if after["brier"] >= before["brier"] or gain < 0:
        raise ValueError("validation gate failed")
    policy = dict(calibration=fit(raw, y, month, weight), threshold=threshold,
                  watch_threshold=.15, high_threshold=.40)
    return policy, dict(baseline=before, selected=after, brier_by_weight=brier, weight=weight)


def flight_metrics(y, early, late):
    both = early & late
    warned = early | late
    hits = int(y[warned].sum())
    return dict(warned=int(warned.sum()), hits=hits, fp=int(warned.sum())-hits, fn=int(y.sum())-hits,
                precision=float(hits/warned.sum()), recall=float(hits/y.sum()),
                first_minutes=float(30 + 90*early.sum()/warned.sum()), persistent=int(both.sum()),
                cleared=int((early & ~late).sum()), new=int((late & ~early).sum()))


def experiment(data, model):
    val = data[(data.fl_date >= "2022-01-01") & (data.fl_date < "2022-12-28")]
    test = data[data.fl_date >= "2023-01-01"]
    policy, report = {}, {}
    for lead, col in [("120", "early"), ("30", "late")]:
        old = model["horizons"][lead]["threshold"]
        policy[lead], validation = choose(val.label.to_numpy(), val[col].to_numpy(),
            val.fl_date.dt.month.to_numpy(), (val.fl_date.dt.day_of_year.to_numpy()-1)//7 % 4, old)
        report[lead] = dict(validation=validation)
    y = test.label.to_numpy()
    previous, selected = [], []
    for lead, col in [("120", "early"), ("30", "late")]:
        config = policy[lead]
        raw = test[col].to_numpy()
        p = transform(raw, test.fl_date.dt.month.to_numpy(), config["calibration"])
        old = model["horizons"][lead]["threshold"]
        previous.append(raw > old)
        selected.append(p > config["threshold"])
        report[lead]["test"] = dict(previous_high=metrics(y, raw, model["horizons"][lead]["high_threshold"]),
                                     baseline=metrics(y, raw, old), selected=metrics(y, p, config["threshold"]),
                                     high=metrics(y, p, config["high_threshold"]))
    report["flights"] = dict(baseline=flight_metrics(y, *previous), selected=flight_metrics(y, *selected))
    return policy, report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    base = Path(__file__).resolve().parents[1] / "models/preflight-v3.1.json"
    model = json.loads(base.read_text())
    policy, report = experiment(paired(args.work, model), model)
    with args.output.open("x") as f:
        json.dump(dict(version=args.output.stem, base=model["version"], horizons=policy), f,
                  indent=2, allow_nan=False)
    (args.work / "calibration.json").write_text(json.dumps(report, indent=2, allow_nan=False))
