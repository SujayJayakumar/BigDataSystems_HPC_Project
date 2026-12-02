#!/usr/bin/env python3
"""Load a saved model, score Parquet input, and optionally evaluate; never fit."""

import argparse
from pathlib import Path
import time

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from m100.evaluation import evaluate_scores
from m100.features import add_features, read_nodes
from m100.io import digest, read_json, utc_now, write_json
from m100.modeling import calibrated_scores, compact_scores, load_bundle
from m100.runtime import capture_runtime, save_plan, settings, start_spark


def test_rows(spark, data_path, manifest):
    cutoff = manifest["validation_end"]
    year, month = int(cutoff[:4]), int(cutoff[5:7])
    return (
        spark.read.parquet(str(data_path))
        .filter(
            (F.col("year") > year)
            | ((F.col("year") == year) & (F.col("month") >= month))
        )
        .filter(F.col("target_time") >= F.lit(cutoff).cast("timestamp"))
        .filter(F.col("period") == "test")
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="/workspace/data/processed/study")
    parser.add_argument(
        "--layout-path",
        help="Override prepared feature-table location for a storage experiment",
    )
    parser.add_argument("--model", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument(
        "--execution", choices=["baseline", "optimized"], default="optimized"
    )
    parser.add_argument(
        "--latest",
        action="store_true",
        help="Score latest raw readings without future labels",
    )
    parser.add_argument("--raw-data", default="/workspace/data/raw/parquet")
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--hold-ui", type=int, default=0)
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    manifest = read_json(Path(args.data) / "manifest.json")
    quality = read_json(Path(args.data) / "quality.json")
    cfg = manifest["config"]
    spark = start_spark(
        "m100-score-" + output.name, cfg["shuffle_partitions"], args.evidence
    )
    scores = None
    try:
        load_started = time.perf_counter()
        model, calibrator, metadata = load_bundle(args.model)
        if metadata["manifest_fingerprint"] != manifest["fingerprint"]:
            raise ValueError("Model and data-manifest fingerprints differ.")
        model_load_seconds = time.perf_counter() - load_started
        started, started_at = time.perf_counter(), utc_now()
        if args.latest:
            files = sorted(
                p
                for rack in cfg["racks"]
                for p in (Path(args.raw_data) / f"rack_{rack}").rglob("*.parquet")
            )
            raw = read_nodes(spark, files, cfg["sensors"])
            maxima = raw.groupBy("node_id").agg(F.max("timestamp").alias("_latest"))
            recent = (
                raw.join(F.broadcast(maxima), "node_id")
                .filter(
                    F.col("timestamp").cast("long")
                    >= F.col("_latest").cast("long") - cfg["history_seconds"]
                )
                .drop("_latest")
            )
            rows = add_features(
                recent,
                cfg["sensors"],
                cfg["history_seconds"],
                False,
                cfg["target_seconds"],
            )
            latest = Window.partitionBy("node_id").orderBy(F.desc("timestamp"))
            rows = (
                rows.withColumn("_last", F.row_number().over(latest))
                .filter("_last = 1")
                .drop("_last")
            )
        else:
            rows = test_rows(
                spark, args.layout_path or Path(args.data) / "features", manifest
            )
        spark.sparkContext.setJobGroup(
            "score-model", "Apply fixed saved model; no model fitting"
        )
        scores = compact_scores(
            calibrated_scores(model, calibrator, rows, metadata["policy"]),
            not args.latest,
        )
        if args.execution == "optimized":
            scores = scores.persist(StorageLevel.DISK_ONLY)
        save_plan(scores, Path(args.evidence) / "score_plan_before.txt")
        if args.latest:
            metrics = {
                "latest_rows": scores.count(),
                "decisions": {
                    r["decision"]: r["count"]
                    for r in scores.groupBy("decision").count().collect()
                },
            }
        else:
            metrics = evaluate_scores(
                spark, scores, quality["evaluation_population"], cfg["score_bins"]
            )
        spark.sparkContext.setJobGroup(
            "write-scores", "Write scores to persistent Parquet by target year/month"
        )
        (
            scores.withColumn("year", F.year("target_time"))
            .withColumn("month", F.month("target_time"))
            .write.mode("overwrite")
            .partitionBy("year", "month")
            .parquet(str(output / "scores"))
        )
        elapsed = time.perf_counter() - started
        metrics.update(
            {
                "status": "completed",
                "started_at_utc": started_at,
                "finished_at_utc": utc_now(),
                "elapsed_seconds": elapsed,
                "model_load_seconds_excluded": model_load_seconds,
                "manifest_fingerprint": manifest["fingerprint"],
                "model_bundle_fingerprint": metadata["model_bundle_fingerprint"],
                "policy_fingerprint": digest(metadata["policy"]),
                "execution": args.execution,
                "layout": (
                    args.raw_data
                    if args.latest
                    else args.layout_path or str(Path(args.data) / "features")
                ),
                "parameters": vars(args),
                "spark": settings(spark),
                "timing_boundary": (
                    "Raw-Parquet read, causal feature construction for latest readings, fixed-model scoring, decision counts and Parquet writing; persistence construction included; model load and UI capture excluded."
                    if args.latest
                    else "Prepared-Parquet read, fixed-model scoring, all evaluation actions and Parquet writing; explicit persistence construction included; model load and UI capture excluded."
                ),
            }
        )
        write_json(output / "metrics.json", metrics)
        write_json(Path(args.evidence) / "metrics.json", metrics)
        save_plan(scores, Path(args.evidence) / "score_plan_after.txt")
        print(
            f"Scoring complete in {elapsed:.2f}s; execution={args.execution}; layout={metrics['layout']}",
            flush=True,
        )
        for group, m in metrics.get("cohorts", {}).items():
            print(
                f"{group}: PR-AUC={m.get('pr_auc')}, coverage={m.get('coverage')}, recall={m.get('recall_all_eligible')}, false alerts/node-day={m.get('false_alerts_per_node_day')}",
                flush=True,
            )
        if args.latest:
            scores.orderBy(F.desc("risk_score")).show(12, truncate=False)
        if args.execution == "optimized":
            scores.unpersist()
        scores = None
        capture_runtime(spark, args.evidence, args.hold_ui)
    finally:
        if scores is not None and args.execution == "optimized":
            scores.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
