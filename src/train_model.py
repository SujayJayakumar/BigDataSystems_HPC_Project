#!/usr/bin/env python3
"""Train and save a reusable model bundle; do not score the test period."""

import argparse
import csv
import math
from pathlib import Path
import time

from pyspark import StorageLevel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from m100.evaluation import choose_policy
from m100.io import digest, file_digest, read_json, utc_now, write_json
from m100.modeling import (
    calibration_input,
    fit_calibrator,
    fit_model,
    label_counts,
    raw_scores,
    training_frame,
)
from m100.runtime import capture_runtime, save_plan, settings, start_spark


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="/workspace/data/processed/study")
    parser.add_argument("--output", required=True)
    parser.add_argument("--features", choices=["current", "rolling"], default="current")
    parser.add_argument("--cleaning", choices=["median", "drop"], default="median")
    parser.add_argument("--model", choices=["logistic", "gbt"], default="logistic")
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--hold-ui", type=int, default=0)
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    manifest = read_json(Path(args.data) / "manifest.json")
    cfg = manifest["config"]
    spark = start_spark(
        "m100-train-" + output.name, cfg["shuffle_partitions"], args.evidence
    )
    started, started_at = time.perf_counter(), utc_now()
    train = validation = None
    metadata = {
        "schema_version": 1,
        "status": "started",
        "started_at_utc": started_at,
        "manifest_fingerprint": manifest["fingerprint"],
        "parameters": vars(args),
        "config": cfg,
        "model_kind": args.model,
        "feature_kind": args.features,
        "cleaning": args.cleaning,
        "training_nodes": [
            n for n in manifest["nodes"] if n not in manifest["heldout_nodes"]
        ],
        "heldout_nodes": manifest["heldout_nodes"],
        "train_end": manifest["train_end"],
        "validation_end": manifest["validation_end"],
    }
    try:
        data = spark.read.parquet(str(Path(args.data) / "features"))
        candidate = (
            manifest["base_features"]
            if args.features == "current"
            else manifest["rolling_features"]
        )
        original_train = data.filter("period = 'train' AND node_group = 'seen'")
        original_counts = label_counts(original_train)
        stats = (
            original_train.agg(
                *[
                    e
                    for i, c in enumerate(candidate)
                    for e in [
                        F.count(F.col(c)).alias(f"n{i}"),
                        F.stddev_pop(F.col(c)).alias(f"s{i}"),
                    ]
                ]
            )
            .first()
            .asDict()
        )
        usable = [c for i, c in enumerate(candidate) if stats[f"n{i}"] > 0]
        metadata.update(
            {
                "requested_features": candidate,
                "usable_features": usable,
                "all_missing_training_features": [
                    c for c in candidate if c not in usable
                ],
                "training_counts_before_cleaning": original_counts,
            }
        )
        train = training_frame(
            original_train.select("label", *usable), usable, args.cleaning
        ).persist(StorageLevel.DISK_ONLY)
        counts = label_counts(train)
        metadata["training_counts_after_cleaning"] = counts
        if not counts.get("0") or not counts.get("1"):
            raise ValueError(
                "Cleaning removed a training class; refusing to invent a trainable comparison."
            )
        spark.sparkContext.setJobGroup(
            "fit-model", "Fit model using earlier seen-node training data only"
        )
        save_plan(train, Path(args.evidence) / "training_plan.txt")
        fit_start = time.perf_counter()
        model, names, counts, weights = fit_model(
            train, usable, args.cleaning, args.model, cfg
        )
        metadata["fit_seconds"] = time.perf_counter() - fit_start
        metadata["class_weights"] = weights
        model.write().overwrite().save(str(output / "model"))
        classifier = model.stages[-1]
        if args.model == "logistic":
            values = [float(x) for x in classifier.coefficients]
            metadata["solver_iterations"] = classifier.summary.totalIterations
            metadata["objective_history"] = [
                float(x) for x in classifier.summary.objectiveHistory
            ]
        else:
            values = [float(x) for x in classifier.featureImportances]
            metadata["trees"] = len(classifier.trees)
        total = sum(original_counts.values())
        scales = {c: float(stats[f"s{i}"] or 0) for i, c in enumerate(candidate)}
        scales.update(
            {
                "missing:"
                + c: math.sqrt((1 - stats[f"n{i}"] / total) * (stats[f"n{i}"] / total))
                for i, c in enumerate(candidate)
            }
        )
        with (output / "feature_weights.csv").open(
            "w", encoding="utf-8", newline=""
        ) as dest:
            writer = csv.writer(dest)
            writer.writerow(
                ["feature", "weight", "observed_training_sd", "scaled_weight", "kind"]
            )
            for name, value in zip(names, values):
                writer.writerow(
                    [
                        name,
                        value,
                        scales.get(name, 1),
                        (
                            value * scales.get(name, 1)
                            if args.model == "logistic"
                            else value
                        ),
                        (
                            "coefficient_times_observed_sd"
                            if args.model == "logistic"
                            else "impurity_importance"
                        ),
                    ]
                )
        spark.sparkContext.setJobGroup(
            "fit-calibration",
            "Platt calibration and threshold selection on validation only",
        )
        val = data.filter("period = 'validation' AND node_group = 'seen'")
        validation = (
            raw_scores(model, val)
            .select("node_id", "target_time", "label", "raw_risk")
            .persist(StorageLevel.DISK_ONLY)
        )
        val_counts = label_counts(validation)
        calibrator = (
            fit_calibrator(validation)
            if val_counts.get("0") and val_counts.get("1")
            else None
        )
        metadata["validation_counts_scored"] = val_counts
        metadata["calibration_fitted"] = calibrator is not None
        if calibrator:
            calibrator.write().overwrite().save(str(output / "calibrator"))
            policy_scores = calibrator.transform(
                calibration_input(validation)
            ).withColumn("risk_score", vector_to_array("_calibration_probability")[1])
            metadata["calibration_logit_coefficient"] = float(
                calibrator.coefficients[0]
            )
            metadata["calibration_intercept"] = float(calibrator.intercept)
        else:
            policy_scores = validation.withColumn("risk_score", F.col("raw_risk"))
        metadata["policy"] = choose_policy(
            policy_scores, cfg["threshold_grid"], cfg["false_alert_budget_per_node_day"]
        )
        metadata["model_bundle_fingerprint"] = digest(
            {
                str(p.relative_to(output)): file_digest(p)
                for name in ["model", "calibrator"]
                for p in sorted((output / name).rglob("*"))
                if p.is_file()
            }
        )
        metadata.update(
            {
                "status": "completed",
                "training_total_seconds": time.perf_counter() - started,
                "completed_at_utc": utc_now(),
                "spark": settings(spark),
                "interpretation": "Training and validation only; test and held-out-node labels were not used for fitting or policy selection.",
            }
        )
        write_json(output / "metadata.json", metadata)
        write_json(Path(args.evidence) / "training_metrics.json", metadata)
        print(
            f"Saved {args.model} model: {output}; fit {metadata['fit_seconds']:.2f}s; training/calibration {metadata['training_total_seconds']:.2f}s",
            flush=True,
        )
        train.unpersist()
        train = None
        validation.unpersist()
        validation = None
        capture_runtime(spark, args.evidence, args.hold_ui)
    except Exception as exc:
        metadata.update(
            {
                "status": "failed",
                "error": str(exc),
                "elapsed_seconds": time.perf_counter() - started,
            }
        )
        write_json(output / "failure.json", metadata)
        write_json(Path(args.evidence) / "failure.json", metadata)
        raise
    finally:
        if train is not None:
            train.unpersist()
        if validation is not None:
            validation.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
