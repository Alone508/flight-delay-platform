"""Full flight-level comparison against v3.2, with validation-only calibration and gates."""
import argparse
import json
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pyarrow.parquet as pq

from fit_dynamic import ALL, HISTORY, check, export_node, improves
from calibrate_preflight import KEY, balanced_cut, fit, flight_metrics, metrics, transform, tree_scores
from select_preflight import evaluate
from spark.streaming.preflight import ROTATION, load_model

MODELS = Path(__file__).resolve().parents[1] / "models"


def frame(snapshot, rotation, lead):
    df = pq.read_table(snapshot / "dynamic" / ("lead=" + lead)).to_pandas(date_as_object=False)
    df["season"] = df.season.astype(int)  # Spark stores the calendar month as a double.
    extra = pq.read_table(rotation / lead).to_pandas(date_as_object=False)
    joined = df.merge(extra, on=KEY, how="left", validate="one_to_one")
    if joined[ROTATION].isna().any().any():
        raise ValueError("incomplete rotation snapshot")
    return joined


def calibrated(y, raw, dates):
    # Keep the v3.2 shrinkage and weekly folds fixed across both arms.
    months = dates.dt.month.to_numpy()
    folds = (dates.dt.day_of_year.to_numpy()-1)//7 % 4
    pred = np.empty_like(raw)
    for fold in range(4):
        ix = folds != fold
        params = fit(raw[ix], y[ix], months[ix], .5)
        pred[~ix] = transform(raw[~ix], months[~ix], params)
    return pred, fit(raw, y, months, .5)


def summary(y, pred, cut):
    return dict(evaluate(y, pred, cut), **{k: v for k, v in metrics(y, pred, cut).items()
                                           if k in ("fp", "fn", "ece")})


def qualifies(new, old):
    return (improves(new, old) and new["brier"] < old["brier"]
            and new["fp"] <= old["fp"] and new["fn"] <= old["fn"])


def run(df, lead, baseline, history):
    train = df[df.fl_date < "2022-01-01"]
    val = df[(df.fl_date >= "2022-01-01") & (df.fl_date < "2022-12-28")]
    test = df[df.fl_date >= "2023-01-01"]
    y = val.label.to_numpy()
    old_cut = baseline["threshold"]
    old_raw = tree_scores(baseline, val)
    old_val, _ = calibrated(y, old_raw, val.fl_date)
    before = summary(y, old_val, old_cut)
    old_fitted = transform(old_raw, val.fl_date.dt.month.to_numpy(), baseline["calibration"])
    check(baseline, val, old_fitted)
    report = dict(train=len(train), validation=dict(v32=before), linked=int((df.link_confidence > 0).sum()))
    print(lead, "baseline", before, flush=True)
    winner = None
    for name, extra in [("airport", ROTATION[:8]), ("rotation", ROTATION)]:
        cols = ALL + extra
        dataset = lgb.Dataset(train[cols], label=train.label)
        model = lgb.train(dict(objective="binary", num_threads=4, learning_rate=.08, num_leaves=31,
                               min_data_in_leaf=150, max_bin=63, verbosity=-1, seed=42,
                               deterministic=True, force_col_wise=True), dataset, num_boost_round=140)
        raw = model.predict(val[cols], num_threads=4)
        pred, params = calibrated(y, raw, val.fl_date)
        threshold, _ = balanced_cut(y, pred, before)
        result = summary(y, pred, threshold)
        report["validation"][name] = result
        print(lead, name, result, flush=True)
        if not qualifies(result, before):
            continue
        if winner is None or result["positive_f1"] > winner[0]:
            winner = (result["positive_f1"], name, cols, model, params, threshold, raw)
    if winner is None:
        report["winner"] = "v32"
        return {}, report, None

    _, name, cols, model, params, cut, raw = winner
    artifact = dict(kind="lightgbm", rotation=True, threshold=cut, watch_threshold=.15, high_threshold=.40,
                    history=history, calibration=params,
                    trees=[export_node(t["tree_structure"], cols) for t in model.dump_model()["tree_info"]])
    check(artifact, val, transform(raw, val.fl_date.dt.month.to_numpy(), params))
    report["winner"] = name
    labels = test.label.to_numpy()
    month = test.fl_date.dt.month.to_numpy()
    previous = transform(tree_scores(baseline, test), month, baseline["calibration"])
    selected = transform(model.predict(test[cols], num_threads=4), month, params)
    check(baseline, test, previous)
    check(artifact, test, selected)
    report["test"] = dict(v32=summary(labels, previous, old_cut), selected=summary(labels, selected, cut))
    print(lead, "test", report["test"], flush=True)
    actions = test[KEY + ["label"]].copy()
    actions["old" + lead] = previous > old_cut
    actions["new" + lead] = selected > cut
    return artifact, report, actions


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("rotation", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    baseline = load_model(MODELS / "preflight-v3.2.json")
    report, parts, history, actions = {}, {}, {}, {}
    for k in HISTORY:
        rates = pq.read_table(args.snapshot / k).to_pandas()
        history[k] = dict(zip(rates[k], rates.rate))
    for lead in ("120", "30"):
        parts[lead], report[lead], actions[lead] = run(
            frame(args.snapshot, args.rotation, lead), lead, baseline["horizons"][lead], history)
    if all(parts.values()):
        joined = actions["120"].merge(actions["30"], on=KEY + ["label"], validate="one_to_one")
        assert len(joined) == len(actions["120"]) == len(actions["30"])
        report["flights"] = {
            k: flight_metrics(joined.label.to_numpy(), joined[k+"120"].to_numpy(), joined[k+"30"].to_numpy())
            for k in ("old", "new")}
    args.output.with_suffix(".metrics.json").write_text(json.dumps(report, indent=2, allow_nan=False))
    if any(parts.values()):
        with args.output.open("x") as out:
            json.dump(dict(schema=2, version=args.output.stem, fallback=baseline["version"],
                           valid_from="2023-01-01", horizons=parts), out, allow_nan=False, separators=(",", ":"))


if __name__ == "__main__":
    main()
