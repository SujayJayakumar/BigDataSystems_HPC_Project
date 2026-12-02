#!/usr/bin/env python3
"""Inspect coefficient stability across training-node and training-time subsets."""

import argparse
import csv
import math
from pathlib import Path
import time

from pyspark import StorageLevel
from pyspark.sql import functions as F

from m100.io import read_json, write_json
from m100.modeling import fit_model, label_counts
from m100.runtime import capture_runtime, start_spark


def ranks(values):
    ordered = sorted(range(len(values)), key=lambda i: values[i])
    result = [0.0] * len(values)
    begin = 0
    while begin < len(values):
        end = begin + 1
        while end < len(values) and values[ordered[end]] == values[ordered[begin]]:
            end += 1
        for i in ordered[begin:end]:
            result[i] = (begin + end - 1) / 2
        begin = end
    return result


def agreement(left, right):
    keys = sorted(set(left) & set(right))
    a, b = ranks([left[k] for k in keys]), ranks([right[k] for k in keys])
    ma, mb = sum(a) / len(a), sum(b) / len(b)
    numerator = sum((x - ma) * (y - mb) for x, y in zip(a, b))
    denominator = math.sqrt(
        sum((x - ma) ** 2 for x in a) * sum((y - mb) ** 2 for y in b)
    )
    topa = set(sorted(left, key=lambda k: (-left[k], k))[:5])
    topb = set(sorted(right, key=lambda k: (-right[k], k))[:5])
    return {
        "spearman_sensor_effect": numerator / denominator if denominator else None,
        "top5_jaccard": len(topa & topb) / len(topa | topb),
        "features_compared": len(keys),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="/workspace/data/processed/study")
    parser.add_argument(
        "--reference", default="/workspace/outputs/final/models/lr_current_median"
    )
    parser.add_argument("--output", default="/workspace/results/study/stability.json")
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--hold-ui", type=int, default=0)
    args = parser.parse_args()
    manifest = read_json(Path(args.data) / "manifest.json")
    reference = read_json(Path(args.reference) / "metadata.json")
    columns = reference["usable_features"]
    reference_effect = {c: 0.0 for c in columns}
    with (Path(args.reference) / "feature_weights.csv").open() as f:
        for row in csv.DictReader(f):
            reference_effect[row["feature"].replace("missing:", "", 1)] += abs(
                float(row["scaled_weight"])
            )
    spark = start_spark("m100-feature-stability", 8, args.evidence)
    result = {
        "definition": "Per-sensor sum of absolute coefficient times observed training SD, including its missingness indicator. Inspection proxy, not causal importance.",
        "reference": reference_effect,
        "subsets": {},
        "comparisons": {},
    }
    try:
        frame = spark.read.parquet(str(Path(args.data) / "features")).filter(
            "period = 'train' AND node_group = 'seen'"
        )
        nodes = reference["training_nodes"]
        bounds = frame.agg(
            F.min("target_time").alias("lo"), F.max("target_time").alias("hi")
        ).first()
        midpoint = bounds["lo"] + (bounds["hi"] - bounds["lo"]) / 2
        subsets = {
            "node_half_a": frame.filter(F.col("node_id").isin(nodes[::2])),
            "node_half_b": frame.filter(F.col("node_id").isin(nodes[1::2])),
            "early_training": frame.filter(F.col("target_time") < F.lit(midpoint)),
            "late_training": frame.filter(F.col("target_time") >= F.lit(midpoint)),
        }
        for name, subset in subsets.items():
            selected = subset.select("label", *columns).persist(StorageLevel.DISK_ONLY)
            try:
                counts = label_counts(selected)
                if not counts.get("0") or not counts.get("1"):
                    result["subsets"][name] = {
                        "status": "untrainable_single_class",
                        "counts": counts,
                    }
                    continue
                start = time.perf_counter()
                model, names, counts, _ = fit_model(
                    selected, columns, "median", "logistic", manifest["config"]
                )
                stats = (
                    selected.agg(
                        *[
                            e
                            for i, c in enumerate(columns)
                            for e in [
                                F.count(c).alias(f"n{i}"),
                                F.stddev_pop(c).alias(f"s{i}"),
                            ]
                        ]
                    )
                    .first()
                    .asDict()
                )
                total = sum(counts.values())
                scale = {c: float(stats[f"s{i}"] or 0) for i, c in enumerate(columns)}
                scale.update(
                    {
                        "missing:"
                        + c: math.sqrt(
                            stats[f"n{i}"] / total * (1 - stats[f"n{i}"] / total)
                        )
                        for i, c in enumerate(columns)
                    }
                )
                effect = {c: 0.0 for c in columns}
                for feature, weight in zip(names, model.stages[-1].coefficients):
                    effect[feature.replace("missing:", "", 1)] += abs(
                        float(weight) * scale[feature]
                    )
                model.write().overwrite().save(
                    str(Path(args.evidence) / name / "model")
                )
                result["subsets"][name] = {
                    "status": "completed",
                    "counts": counts,
                    "elapsed_seconds": time.perf_counter() - start,
                    "sensor_effect": effect,
                }
                result["comparisons"][name] = agreement(reference_effect, effect)
                print("Stability:", name, result["comparisons"][name], flush=True)
            finally:
                selected.unpersist()
        drop = Path(
            "/workspace/outputs/final/models/lr_current_drop/feature_weights.csv"
        )
        if drop.exists():
            effects = {c: 0.0 for c in columns}
            with drop.open() as f:
                for row in csv.DictReader(f):
                    effects[row["feature"].replace("missing:", "", 1)] += abs(
                        float(row["scaled_weight"])
                    )
            result["cleaning_drop_effect"] = effects
            result["comparisons"]["drop_vs_median"] = agreement(
                reference_effect, effects
            )
        write_json(args.output, result)
        capture_runtime(spark, args.evidence, args.hold_ui)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
