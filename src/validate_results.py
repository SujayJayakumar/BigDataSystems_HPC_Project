#!/usr/bin/env python3
"""Validate system outputs after all timed trials; validation is not timed work."""

import argparse
from pathlib import Path

from pyspark.sql import functions as F

from m100.io import read_json, write_json
from m100.runtime import capture_runtime, start_spark


def compare_batch(spark, left_path, right_path):
    left_metrics, right_metrics = read_json(
        Path(left_path) / "metrics.json"
    ), read_json(Path(right_path) / "metrics.json")
    for key in [
        "manifest_fingerprint",
        "model_bundle_fingerprint",
        "policy_fingerprint",
    ]:
        if left_metrics[key] != right_metrics[key]:
            raise ValueError("Cannot compare mismatched " + key)
    keys = ["node_id", "timestamp", "target_time"]
    left = spark.read.parquet(str(Path(left_path) / "scores"))
    right = spark.read.parquet(str(Path(right_path) / "scores"))
    for frame in [left, right]:
        if frame.groupBy(*keys).count().filter("count > 1").limit(1).count():
            raise ValueError("Duplicate score keys invalidate row-by-row comparison")
    combined = (
        left.withColumn("_left", F.lit(1))
        .alias("l")
        .join(right.withColumn("_right", F.lit(1)).alias("r"), keys, "full")
    )
    result = (
        combined.agg(
            F.count("*").alias("joined_rows"),
            F.sum(
                (F.col("l._left").isNull() | F.col("r._right").isNull()).cast("long")
            ).alias("unmatched_keys"),
            F.sum((~F.col("l.label").eqNullSafe(F.col("r.label"))).cast("long")).alias(
                "label_mismatches"
            ),
            F.sum(
                (~F.col("l.decision").eqNullSafe(F.col("r.decision"))).cast("long")
            ).alias("decision_mismatches"),
            F.max(F.abs(F.col("l.raw_risk") - F.col("r.raw_risk"))).alias(
                "max_abs_raw_risk"
            ),
            F.max(F.abs(F.col("l.risk_score") - F.col("r.risk_score"))).alias(
                "max_abs_risk"
            ),
        )
        .first()
        .asDict()
    )
    result["passed"] = (
        not result["unmatched_keys"]
        and not result["label_mismatches"]
        and not result["decision_mismatches"]
        and result["max_abs_risk"] is not None
        and result["max_abs_risk"] <= 1e-10
        and result["max_abs_raw_risk"] <= 1e-10
    )
    if not result["passed"]:
        raise ValueError("Batch output equivalence failed: " + str(result))
    return result


def compare_stream(spark, left_path, right_path):
    lm, rm = read_json(Path(left_path) / "metrics.json"), read_json(
        Path(right_path) / "metrics.json"
    )
    for key in [
        "manifest_fingerprint",
        "model_bundle_fingerprint",
        "policy_fingerprint",
    ]:
        if lm[key] != rm[key]:
            raise ValueError("Streaming fingerprints differ")
    keys = ["node_group", "node_id", "window_start", "window_end"]
    left = (
        spark.read.parquet(lm["final_snapshot"])
        .withColumn("_left", F.lit(1))
        .alias("l")
    )
    right = (
        spark.read.parquet(rm["final_snapshot"])
        .withColumn("_right", F.lit(1))
        .alias("r")
    )
    combined = left.join(right, keys, "full")
    differences = [
        ~F.col("l." + c).eqNullSafe(F.col("r." + c))
        for c in ["records", "positives", "alerts", "abstentions", "risk_row_hash_sum"]
    ]
    mismatch = differences[0]
    for condition in differences[1:]:
        mismatch = mismatch | condition
    result = (
        combined.agg(
            F.count("*").alias("joined_groups"),
            F.sum(
                (F.col("l._left").isNull() | F.col("r._right").isNull()).cast("long")
            ).alias("unmatched_keys"),
            F.sum(mismatch.cast("long")).alias("exact_counter_or_hash_mismatches"),
            F.max(F.abs(F.col("l.risk_sum") - F.col("r.risk_sum"))).alias(
                "max_abs_risk_sum"
            ),
        )
        .first()
        .asDict()
    )
    result["passed"] = (
        not result["unmatched_keys"]
        and not result["exact_counter_or_hash_mismatches"]
        and result["max_abs_risk_sum"] <= 1e-8
    )
    if not result["passed"]:
        raise ValueError("Streaming output equivalence failed: " + str(result))
    return result


def common_cleaning_cohort(spark, median_path, drop_path):
    from pyspark.ml.evaluation import BinaryClassificationEvaluator

    keys = ["node_id", "timestamp", "target_time"]
    median = spark.read.parquet(str(Path(median_path) / "scores")).alias("m")
    drop = spark.read.parquet(str(Path(drop_path) / "scores")).alias("d")
    common = median.join(drop, keys, "inner")
    result = {
        "rows": common.count(),
        "definition": "Intersection of actually scored keys; both models evaluated on identical complete-case test rows",
    }
    for name, prefix in [("median", "m"), ("drop", "d")]:
        frame = common.select(
            F.col(prefix + ".label").alias("label"),
            F.col(prefix + ".risk_score").alias("score"),
        )
        counts = frame.groupBy("label").count().collect()
        result[name + "_pr_auc"] = (
            float(
                BinaryClassificationEvaluator(
                    labelCol="label", rawPredictionCol="score", metricName="areaUnderPR"
                ).evaluate(frame)
            )
            if len(counts) == 2
            else None
        )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--hold-ui", type=int, default=0)
    args = parser.parse_args()
    runs = read_json(args.runs)
    spark = start_spark("m100-equivalence-validation", 8, args.evidence)
    result = {"batch": [], "streaming": []}
    try:
        for kind, compare in [("batch", compare_batch), ("streaming", compare_stream)]:
            reference = runs[kind][0]["output"]
            for run in runs[kind][1:]:
                result[kind].append(
                    {
                        "reference": reference,
                        "candidate": run["output"],
                        "result": compare(spark, reference, run["output"]),
                    }
                )
        median = "/workspace/outputs/final/evaluations/lr_current_median"
        drop = "/workspace/outputs/final/evaluations/lr_current_drop"
        if (Path(drop) / "metrics.json").exists():
            result["common_cleaning_cohort"] = common_cleaning_cohort(
                spark, median, drop
            )
        write_json(args.output, result)
        print("All recorded system equivalence checks passed.", flush=True)
        capture_runtime(spark, args.evidence, args.hold_ui)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
