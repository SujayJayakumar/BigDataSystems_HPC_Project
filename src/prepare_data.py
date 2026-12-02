#!/usr/bin/env python3
"""Freeze a real-data study corpus and write causal features as Parquet."""

import argparse
from collections import Counter
from datetime import timedelta
from pathlib import Path
import time

from pyspark import StorageLevel
from pyspark.sql import functions as F

from m100.features import add_features, assign_splits, read_nodes
from m100.io import digest, feature_columns, read_json, utc_now, write_json
from m100.runtime import capture_runtime, save_plan, settings, start_spark


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="/workspace/configs/study.json")
    parser.add_argument("--data", default="/workspace/data/raw/parquet")
    parser.add_argument("--output", default="/workspace/data/processed/study")
    parser.add_argument(
        "--evidence", default="/workspace/outputs/final/prepare/evidence"
    )
    parser.add_argument("--hold-ui", type=int, default=0)
    args = parser.parse_args()
    cfg = read_json(args.config)
    root, output = Path(args.data), Path(args.output)
    files = sorted(
        p for rack in cfg["racks"] for p in (root / f"rack_{rack}").rglob("*.parquet")
    )
    if not files or any(
        not list((root / f"rack_{rack}").rglob("*.parquet")) for rack in cfg["racks"]
    ):
        raise SystemExit("Each configured rack must be downloaded and extracted first.")
    nodes = [p.stem for p in files]
    if len(set(nodes)) != len(nodes):
        raise SystemExit(
            "Node filenames must be globally unique in the selected corpus."
        )
    inventory = [
        {"path": str(p.relative_to(root)), "bytes": p.stat().st_size} for p in files
    ]
    spark = start_spark("m100-study-prepare", cfg["shuffle_partitions"], args.evidence)
    started, started_at = time.perf_counter(), utc_now()
    prepared = None
    try:
        spark.sparkContext.setJobGroup(
            "prepare-quality", "Validate input and node/time uniqueness"
        )
        rows = read_nodes(spark, files, cfg["sensors"])
        raw_rows = rows.count()
        duplicate = (
            rows.groupBy("node_id", "timestamp")
            .count()
            .filter("count > 1")
            .limit(1)
            .count()
        )
        if duplicate:
            raise ValueError(
                "Duplicate node/timestamp pairs require an explicit resolution policy."
            )
        missing = (
            rows.agg(
                *[
                    F.sum(F.col(s).isNull().cast("long")).alias(s)
                    for s in cfg["sensors"]
                ]
            )
            .first()
            .asDict()
        )
        spark.sparkContext.setJobGroup(
            "prepare-window", "Per-node next label and causal one-hour sensor features"
        )
        prepared = add_features(
            rows, cfg["sensors"], cfg["history_seconds"], True, cfg["target_seconds"]
        ).persist(StorageLevel.DISK_ONLY)
        save_plan(prepared, Path(args.evidence) / "feature_plan.txt")
        bounds = prepared.agg(
            F.min("target_time").alias("lo"),
            F.max("target_time").alias("hi"),
            F.count("*").alias("rows"),
        ).first()
        lo, hi = bounds["lo"], bounds["hi"]
        if lo is None or hi is None or lo >= hi:
            raise ValueError("Insufficient labeled data for a chronological split.")
        span = (hi - lo).total_seconds()
        manifest = {
            "schema_version": 1,
            "created_at_utc": utc_now(),
            "config": cfg,
            "input_files": inventory,
            "input_bytes": sum(x["bytes"] for x in inventory),
            "nodes": sorted(nodes),
            "heldout_nodes": sorted(nodes)[:: cfg["heldout_every_nth_node"]],
            "target_time_min": lo.isoformat(),
            "target_time_max": hi.isoformat(),
            "train_end": (
                lo + timedelta(seconds=span * cfg["train_fraction"])
            ).isoformat(),
            "validation_end": (
                lo + timedelta(seconds=span * cfg["validation_end_fraction"])
            ).isoformat(),
            "base_features": cfg["sensors"],
            "rolling_features": feature_columns(cfg["sensors"], "rolling"),
            "feature_definition": "Current sensors plus trailing inclusive 3600-second means, max-minus-min ranges, and current-minus-oldest-observed slopes per elapsed hour; no future sensor values.",
            "target_definition": "Next recorded Nagios value 0 versus 1/2, with an exact 900-second horizon. Unknown/missing targets and other gaps excluded.",
        }
        manifest["fingerprint"] = digest(
            {k: v for k, v in manifest.items() if k != "created_at_utc"}
        )
        split = assign_splits(prepared, manifest)
        quality = {
            "raw_rows_with_valid_timestamp": raw_rows,
            "eligible_labeled_rows": bounds["rows"],
            "excluded_rows_unknown_or_missing_target_or_non900s_gap": raw_rows
            - bounds["rows"],
            "duplicate_node_time_found": False,
            "sensor_missing_rows": missing,
            "cohorts": [
                r.asDict()
                for r in split.groupBy("period", "node_group", "label")
                .count()
                .collect()
            ],
        }
        quality["evaluation_population"] = [
            r.asDict()
            for r in split.withColumn(
                "target_month", F.date_format("target_time", "yyyy-MM")
            )
            .groupBy("period", "node_group", "target_month")
            .agg(
                F.count("*").alias("eligible_rows"),
                F.sum("label").cast("long").alias("eligible_positives"),
                F.sum("onset").alias("eligible_onsets"),
                F.countDistinct(F.struct("node_id", F.to_date("target_time"))).alias(
                    "observed_node_days"
                ),
            )
            .collect()
        ]
        spark.sparkContext.setJobGroup(
            "prepare-write", "Persist feature table by target year and month"
        )
        (
            split.withColumn("year", F.year("target_time"))
            .withColumn("month", F.month("target_time"))
            .repartition(cfg["shuffle_partitions"], "year", "month")
            .write.mode("overwrite")
            .partitionBy("year", "month")
            .parquet(str(output / "features"))
        )
        quality.update(
            {
                "started_at_utc": started_at,
                "elapsed_seconds": time.perf_counter() - started,
                "spark": settings(spark),
            }
        )
        write_json(output / "manifest.json", manifest)
        write_json(output / "quality.json", quality)
        write_json(Path(args.evidence) / "manifest.json", manifest)
        write_json(Path(args.evidence) / "quality.json", quality)
        print(
            f"Prepared {bounds['rows']:,} labeled rows from {len(files)} files ({manifest['input_bytes']:,} bytes)",
            flush=True,
        )
        print(f"Held-out nodes: {manifest['heldout_nodes']}", flush=True)
        print(f"Preparation: {quality['elapsed_seconds']:.2f} s", flush=True)
        prepared.unpersist()
        prepared = None
        capture_runtime(spark, args.evidence, args.hold_ui)
    finally:
        if prepared is not None:
            prepared.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
