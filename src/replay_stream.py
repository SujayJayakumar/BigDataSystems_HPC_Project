#!/usr/bin/env python3
"""Bounded Structured Streaming replay with a fixed pretrained risk model."""

import argparse
import contextlib
import io
import json
from pathlib import Path
import time
from urllib.parse import unquote, urlparse

from pyspark.sql import functions as F

from m100.io import digest, read_json, utc_now, write_json
from m100.modeling import calibrated_scores, load_bundle
from m100.runtime import capture_runtime, settings, start_spark


def checkpoint_files(checkpoint):
    names = set()
    directory = Path(checkpoint) / "sources" / "0"
    for path in directory.iterdir():
        if not path.is_file() or not path.name[0].isdigit():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.startswith("{"):
                continue
            record = json.loads(line)
            if "path" in record:
                names.add(Path(unquote(urlparse(record["path"]).path)).name)
    return names


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="/workspace/data/processed/study")
    parser.add_argument("--layouts", default="/workspace/data/processed/study/layouts")
    parser.add_argument("--profile", choices=["baseline", "optimized"], required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--hold-ui", type=int, default=0)
    args = parser.parse_args()
    manifest = read_json(Path(args.data) / "manifest.json")
    layouts = read_json(Path(args.layouts) / "layouts.json")
    feed = layouts["stream_feeds"][args.profile]
    source, output = Path(feed["path"]), Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    checkpoint = output / "checkpoint"
    if checkpoint.exists():
        raise SystemExit("A fresh replay requires a new output/checkpoint directory.")
    spark = start_spark(
        "m100-stream-" + output.name,
        manifest["config"]["shuffle_partitions"],
        args.evidence,
    )
    spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", "1000")
    query = None
    try:
        load_start = time.perf_counter()
        model, calibrator, metadata = load_bundle(args.model)
        if metadata["manifest_fingerprint"] != manifest["fingerprint"]:
            raise ValueError("Model and replay corpus fingerprints differ.")
        model_load_seconds = time.perf_counter() - load_start
        started_at, started = utc_now(), time.perf_counter()
        max_files = 1 if args.profile == "baseline" else 8
        schema = spark.read.parquet(str(source)).schema
        incoming = (
            spark.readStream.schema(schema)
            .option("maxFilesPerTrigger", max_files)
            .parquet(str(source))
        )
        scored = calibrated_scores(model, calibrator, incoming, metadata["policy"])
        aggregate = (
            scored.groupBy("node_group", "node_id", F.window("target_time", "1 day"))
            .agg(
                F.count("*").alias("records"),
                F.sum("label").cast("long").alias("positives"),
                F.sum((F.col("decision") == "alert").cast("long")).alias("alerts"),
                F.sum((F.col("decision") == "abstain").cast("long")).alias(
                    "abstentions"
                ),
                F.sum("risk_score").alias("risk_sum"),
                F.sum(
                    F.xxhash64("node_id", "timestamp", F.round("risk_score", 12)).cast(
                        "decimal(38,0)"
                    )
                ).alias("risk_row_hash_sum"),
            )
            .select(
                "node_group",
                "node_id",
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "records",
                "positives",
                "alerts",
                "abstentions",
                "risk_sum",
                "risk_row_hash_sum",
            )
        )

        def write_snapshot(batch, batch_id):
            # Publish a pointer only after the version's Parquet job finishes.
            # Readers can retain the previous complete version during refresh.
            destination = output / "snapshots" / f"batch-{batch_id:06d}"
            if (destination / "_SUCCESS").exists():
                batch.count()  # Consume stateful batch even on an idempotent retry.
            else:
                batch.write.mode("overwrite").parquet(str(destination))
            pointer = output / "latest.json.tmp"
            write_json(
                pointer,
                {
                    "batch_id": batch_id,
                    "path": str(destination),
                    "published_at_utc": utc_now(),
                },
            )
            pointer.replace(output / "latest.json")

        query = (
            aggregate.writeStream.outputMode("complete")
            .foreachBatch(write_snapshot)
            .option("checkpointLocation", str(checkpoint))
            .trigger(availableNow=True)
            .queryName("m100_" + output.name.replace("-", "_"))
            .start()
        )
        query.awaitTermination()
        elapsed = time.perf_counter() - started
        progress = list(query.recentProgress)
        write_json(Path(args.evidence) / "progress.json", progress)
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            query.explain(extended=True)
        (Path(args.evidence) / "stream_plan.txt").write_text(
            buffer.getvalue(), encoding="utf-8"
        )
        processed = checkpoint_files(checkpoint)
        expected_files = set(feed["file_names"])
        if processed != expected_files:
            raise ValueError(
                f"Source file reconciliation failed: {len(processed)} versus {len(expected_files)} files"
            )
        final_snapshot = read_json(output / "latest.json")["path"]
        final = spark.read.parquet(final_snapshot)
        totals = final.agg(
            F.sum("records").alias("rows"), F.count("*").alias("groups")
        ).first()
        expected_rows = feed["row_signature"]["rows"]
        if totals["rows"] != expected_rows:
            raise ValueError(
                f'Stream aggregate lost or duplicated input: {totals["rows"]} != {expected_rows}'
            )
        active_batches = [p for p in progress if p.get("numInputRows", 0) > 0]
        trigger_ms = [
            p.get("durationMs", {}).get("triggerExecution", 0) for p in active_batches
        ]
        result = {
            "status": "completed",
            "profile": args.profile,
            "started_at_utc": started_at,
            "elapsed_seconds": elapsed,
            "model_load_seconds_excluded": model_load_seconds,
            "input_rows_expected": expected_rows,
            "final_records": int(totals["rows"]),
            "final_groups": totals["groups"],
            "source_files_expected": len(expected_files),
            "final_snapshot": final_snapshot,
            "source_files_processed": len(processed),
            "source_files_reconciled": True,
            "progress_input_rows": sum(p.get("numInputRows", 0) for p in progress),
            "nonempty_microbatches": len(active_batches),
            "total_progress_records": len(progress),
            "snapshots_written": len(list((output / "snapshots").glob("batch-*"))),
            "trigger_duration_ms": trigger_ms,
            "max_files_per_trigger": max_files,
            "source_feed": feed,
            "manifest_fingerprint": manifest["fingerprint"],
            "model_bundle_fingerprint": metadata["model_bundle_fingerprint"],
            "policy_fingerprint": digest(metadata["policy"]),
            "spark": settings(spark),
            "parameters": vars(args),
            "termination": "availableNow bounded replay plus exact source-file and final-record reconciliation",
            "semantics": "Precomputed causal feature rows; fixed model; complete-mode per-node/day risk aggregates; no watermark or late-row dropping.",
            "sink": "Versioned complete Parquet snapshots; latest.json pointer replaced after each successful write on the local filesystem. No distributed transaction or fault-injection claim.",
            "comparison_caveat": "All source files exist before start. Input layout and snapshot cadence change together; this measures bounded throughput, not live-arrival latency. Feature computation and source sharding are separate setup costs.",
        }
        write_json(output / "metrics.json", result)
        write_json(Path(args.evidence) / "metrics.json", result)
        print(
            f"Streaming {args.profile}: {elapsed:.2f}s; {totals['rows']:,} records; {len(active_batches)} nonempty batches; all source files reconciled",
            flush=True,
        )
        capture_runtime(spark, args.evidence, args.hold_ui)
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
