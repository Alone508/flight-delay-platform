"""Full MLlib candidates. Store immutable intermediate outputs for repeatable comparisons."""
import argparse
import json
from pathlib import Path
import sys

from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from train_preflight import CATEGORIES, NUMERIC, samples, fit_lr, export_lr

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from spark.streaming.preflight import probability

LR_FEATURES = NUMERIC + ["recent_count", "recent_rate"]
TREE_FEATURES = LR_FEATURES + ["clock", "dow", "season"]


def export_node(node, forest):
    if node.numDescendants() == 0:
        if forest:
            counts = list(node.impurityStats().stats())
            return counts[1] / sum(counts) if sum(counts) else 0.
        return node.prediction()
    split = node.split()
    return [TREE_FEATURES[split.featureIndex()], split.threshold(),
            export_node(node.leftChild(), forest), export_node(node.rightChild(), forest)]


def export_trees(model, forest):
    return dict(kind="rf" if forest else "gbt", weights=list(model.treeWeights),
                trees=[export_node(tree._java_obj.rootNode(), forest) for tree in model.trees])


def baseline(df, artifact):
    margin = F.lit(artifact["intercept"])
    for name, weight in artifact["numeric"].items():
        margin += F.col(name) * weight
    for name, mapping in artifact["categories"].items():
        lookup = F.create_map(*[F.lit(i) for pair in mapping.items() for i in pair])
        margin += F.coalesce(lookup[F.col(name)], F.lit(0.))
    return df.withColumn("baseline", 1 / (1 + F.exp(-margin)))


def fit(df, lead, dest, v1):
    subset = df.filter(F.col("lead") == lead)
    train = subset.filter("fl_date < '2022-01-01'").cache()
    evaluation = subset.filter("fl_date >= '2022-01-01' AND (fl_date < '2022-12-28' OR fl_date >= '2023-01-01')")
    print("lead", lead, "training rows", train.count(), flush=True)
    scored = baseline(evaluation, v1)
    candidates = {}
    for reg, key in [(0.01, "lr"), (0.001, "lr_light")]:
        lr = fit_lr(train, LR_FEATURES, reg)
        candidates[key] = export_lr(lr, LR_FEATURES)
        scored = lr.transform(scored).withColumn(key, vector_to_array("probability")[1]).select(
            *evaluation.columns, "baseline", *candidates.keys())
        print(lead, key, "trained", flush=True)

    assembler = VectorAssembler(inputCols=TREE_FEATURES, outputCol="features")
    trees = assembler.transform(train).select("features", "label").cache()
    scored = assembler.transform(scored)
    for key, clf in [
        ("rf", RandomForestClassifier(numTrees=40, maxDepth=8, maxBins=32, seed=42)),
        ("gbt", GBTClassifier(maxIter=35, maxDepth=5, stepSize=0.12, maxBins=32, seed=42))
    ]:
        fitted = clf.fit(trees)
        candidates[key] = export_trees(fitted, key == "rf")
        scored = fitted.transform(scored).withColumn(key, vector_to_array("probability")[1]).drop(
            "rawPrediction", "probability", "prediction")
        print(lead, key, "trained", flush=True)
    trees.unpersist()
    train.unpersist()
    scored = scored.drop("features").cache()
    for row in scored.limit(500).collect():
        for key, artifact in dict(candidates, baseline=v1).items():
            diff = abs(probability(artifact, row.asDict()) - row[key])
            if diff > 1e-9:
                raise ValueError(f"{key} Spark parity failure: {diff}")
    scored.select("fl_date", "label", "baseline", *candidates.keys()).write.parquet(
        (dest / f"scores-{lead}").as_uri())
    (dest / f"candidates-{lead}.json").write_text(json.dumps(candidates, allow_nan=False))
    scored.unpersist()
    print(lead, "saved and parity checked", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path, help="local experiment directory; one immutable data snapshot per experiment")
    parser.add_argument("--lead", type=int, choices=(30, 120))
    args = parser.parse_args()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    spark = SparkSession.builder.appName("preflight-full").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    features = work / "features"
    if not (features / "_SUCCESS").exists():
        samples(spark, full=True).write.partitionBy("lead").parquet(features.as_uri())
    df = spark.read.parquet(features.as_uri())
    v1 = json.loads((Path(__file__).resolve().parents[1] / "models/preflight-lr-v1.json").read_text())
    for lead in ([args.lead] if args.lead else [120, 30]):
        fit(df, lead, work, v1)
    spark.stop()


if __name__ == "__main__":
    main()
