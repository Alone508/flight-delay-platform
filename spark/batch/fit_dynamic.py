"""Compare dynamic models against the deployed v2 on paired, chronological splits."""
import argparse
import json
from pathlib import Path
import sys

import lightgbm as lgb
import numpy as np
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.batch.select_preflight import evaluate, tune
from spark.streaming.preflight import probability

BASE = ["distance", "duration", "scheduled", "clock", "dow", "season", "wind", "precip",
        "weather_missing", "recent_count", "recent_rate"]
WINDOWS = ["rate_30", "rate_60", "rate_360", "rate_trend", "severe_rate"]
HISTORY = ["airline", "origin", "dest", "route", "carrier_origin"]
RATES = [key + "_rate" for key in HISTORY]
WEATHER = ["temp", "rain_3h", "wind_change"]
ALL = BASE + WINDOWS + RATES + WEATHER


def v2_scores(model, df):
    """Vectorized equivalent of the existing JSON scorer, checked against the consumer."""
    if "ensemble" in model:
        return sum(part["weight"] * v2_scores(part["model"], df) for part in model["ensemble"])
    if "trees" not in model:
        margin = model["intercept"] + sum(df[k].to_numpy() * v for k, v in model["numeric"].items())
        for k, lookup in model["categories"].items():
            margin += df[k].astype(str).map(lookup).fillna(0.).to_numpy(dtype=float)
        return 1 / (1 + np.exp(-margin))
    cols = {key: df[key].to_numpy() for key in BASE}
    scores = np.zeros(len(df))

    def accumulate(node, ix, weight):
        if not isinstance(node, list):
            scores[ix] += weight * node
            return
        name, threshold, left, right = node
        low = cols[name][ix] <= threshold
        accumulate(left, ix[low], weight)
        accumulate(right, ix[~low], weight)

    for node, weight in zip(model["trees"], model["weights"]):
        accumulate(node, np.arange(len(df)), weight)
    if model["kind"] == "rf":
        return scores / sum(model["weights"])
    return 1 / (1 + np.exp(-2 * scores))


def export_node(node, columns):
    if "leaf_value" in node:
        return node["leaf_value"]
    if node["decision_type"] != "<=":
        raise ValueError("Only numeric LightGBM splits supported")
    return [columns[node["split_feature"]], node["threshold"],
            export_node(node["left_child"], columns), export_node(node["right_child"], columns)]


def improves(candidate, baseline):
    return (candidate["recall"] >= .60 and candidate["roc_auc"] > baseline["roc_auc"]
            and candidate["positive_f1"] > baseline["positive_f1"])


def check(model, df, scores):
    ix = np.linspace(0, len(df) - 1, 500, dtype=int)
    actual = [probability(model, row) for row in df.iloc[ix].to_dict("records")]
    np.testing.assert_allclose(actual, scores[ix], atol=1e-9, rtol=0)


def fit(root, lead, old, history):
    df = pq.read_table(root / "dynamic" / ("lead=" + lead)).to_pandas(
        categories=["origin", "dest", "airline", "hour", "weekday", "month", "crs_dep_time"],
        date_as_object=False)
    if not np.isfinite(df[ALL].to_numpy()).all():
        raise ValueError("non-finite training feature")
    dates = df.fl_date
    tr = df.loc[dates < "2022-01-01", ALL + ["label", "fl_date"]]
    val = df[(dates >= "2022-01-01") & (dates < "2022-12-28")]
    test = df[dates >= "2023-01-01"]
    del df
    y = val.label.to_numpy()
    scores = v2_scores(old, val)
    check(old, val, scores)
    baseline = evaluate(y, scores, old["threshold"])
    print(lead, "v2", baseline, flush=True)
    report = dict(train=len(tr), baseline=baseline, screen={}, full={})
    sample = tr.sample(frac=.12, random_state=42)

    def train(rows, columns, rounds, weights=None):
        data = lgb.Dataset(rows[columns], label=rows.label, weight=weights)
        model = lgb.train(dict(objective="binary", num_threads=4, learning_rate=.08, num_leaves=31,
                               min_data_in_leaf=150, max_bin=63, verbosity=-1, seed=42,
                               deterministic=True, force_col_wise=True), data, num_boost_round=rounds)
        pred = model.predict(val[columns], num_threads=4)
        return model, pred, evaluate(y, pred, tune(y, pred))

    screens = {"base": BASE, "windows": BASE + WINDOWS, "history": BASE + WINDOWS + RATES,
               "all": ALL, "recent_only": ALL, "decay": ALL}
    for name, columns in screens.items():
        rows = sample[sample.fl_date >= "2021-01-01"] if name == "recent_only" else sample
        weights = .7 ** (2021 - rows.fl_date.dt.year) if name == "decay" else None
        _, _, result = train(rows, columns, 45, weights)
        report["screen"][name] = result
        print(lead, name, result["roc_auc"], result["positive_f1"], flush=True)

    eligible = []
    for name in ("history", "all", "decay"):
        weights = .7 ** (2021 - tr.fl_date.dt.year) if name == "decay" else None
        model, pred, result = train(tr, screens[name], 140, weights)
        report["full"][name] = result
        print(lead, name, result, flush=True)
        if improves(result, baseline):
            eligible.append((result["positive_f1"], name, model, pred))
    if not eligible:
        report["winner"] = "v2"
        return old, report
    _, winner, model, pred = max(eligible)
    report["winner"] = winner
    cut = report["full"][winner]["threshold"]
    artifact = dict(kind="lightgbm", threshold=cut, high_threshold=max(cut+.001, round(float(np.quantile(pred, .9)), 4)),
                    history=history, trees=[export_node(t["tree_structure"], screens[winner]) for t in model.dump_model()["tree_info"]])
    check(artifact, val, pred)
    # Only after validation has fixed the model and threshold.
    new = model.predict(test[screens[winner]], num_threads=4)
    previous = v2_scores(old, test)
    check(artifact, test, new)
    check(old, test, previous)
    labels = test.label.to_numpy()
    report["test"] = dict(baseline=evaluate(labels, previous, old["threshold"]), selected=evaluate(labels, new, cut))
    print(lead, report["test"], flush=True)
    return artifact, report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    base = Path(__file__).resolve().parents[1] / "models/preflight-v2.json"
    old = json.loads(base.read_text())
    history = {}
    for key in HISTORY:
        frame = pq.read_table(args.work / key).to_pandas()
        history[key] = dict(zip(frame[key], frame.rate))
    report, horizons = {}, {}
    for lead in ("120", "30"):
        horizons[lead], report[lead] = fit(args.work, lead, old["horizons"][lead], history)
        (args.work / "comparison.json").write_text(json.dumps(report, indent=2, allow_nan=False))
    if any(row["winner"] != "v2" for row in report.values()):
        with args.output.open("x") as f:
            json.dump(dict(old, version=args.output.stem, horizons=horizons), f, allow_nan=False, separators=(",", ":"))


if __name__ == "__main__":
    main()
