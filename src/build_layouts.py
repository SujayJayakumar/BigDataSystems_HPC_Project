#!/usr/bin/env python3
"""Build equivalent Parquet and replay-source layouts; measure construction separately."""

import argparse
from pathlib import Path
import time

from pyspark import StorageLevel
from pyspark.sql import functions as F

from m100.io import read_json, utc_now, write_json
from m100.runtime import capture_runtime, save_plan, settings, start_spark


def signature(frame):
    columns = [F.col(c) for c in sorted(frame.columns)]
    row = frame.agg(
        F.count("*").alias("rows"),
        F.sum(F.xxhash64(F.lit("a"), *columns).cast("decimal(38,0)")).alias("a"),
        F.sum(F.xxhash64(F.lit("b"), *columns).cast("decimal(38,0)")).alias("b"),
    ).first()
    return {
        "rows": row["rows"],
        "hash_a_sum": str(row["a"]),
        "hash_b_sum": str(row["b"]),
    }


def inventory(path):
    files = sorted(Path(path).rglob("*.parquet"))
    return {
        "files": len(files),
        "bytes": sum(p.stat().st_size for p in files),
        "file_names": [p.name for p in files],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="/workspace/data/processed/study")
    parser.add_argument("--output", default="/workspace/data/processed/study/layouts")
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--hold-ui", type=int, default=0)
    args = parser.parse_args()
    manifest = read_json(Path(args.data) / "manifest.json")
    spark = start_spark(
        "m100-parquet-layouts", manifest["config"]["shuffle_partitions"], args.evidence
    )
    cached = None
    started = time.perf_counter()
    try:
        cached = spark.read.parquet(str(Path(args.data) / "features")).persist(
            StorageLevel.DISK_ONLY
        )
        expected = signature(cached)
        common_seconds = time.perf_counter() - started
        result = {
            "created_at_utc": utc_now(),
            "manifest_fingerprint": manifest["fingerprint"],
            "common_read_materialization_seconds": common_seconds,
            "row_signature": expected,
            "signature_definition": "Row count and sums of two salted Spark xxhash64 row hashes, independent of row order; diagnostic checksums, not cryptographic equality proofs",
            "layouts": {},
            "stream_feeds": {},
        }
        output = Path(args.output)
        for name in ["baseline", "partitioned"]:
            begin = time.perf_counter()
            path = output / name
            spark.sparkContext.setJobGroup(
                "layout-" + name, "Construct " + name + " Parquet layout"
            )
            if name == "baseline":
                cached.repartition(128).write.mode("overwrite").parquet(str(path))
            else:
                cached.repartition(8, "year", "month").write.mode(
                    "overwrite"
                ).partitionBy("year", "month").parquet(str(path))
            seconds = time.perf_counter() - begin
            actual = signature(spark.read.parquet(str(path)))
            if actual != expected:
                raise ValueError("Storage-layout row signatures differ: " + name)
            result["layouts"][name] = {
                "path": str(path),
                "construction_seconds": seconds,
                "signature_matches": True,
                **inventory(path),
            }
            print(f'Layout {name}: {result["layouts"][name]}', flush=True)
        test = cached.filter("period = 'test'").drop("year", "month")
        expected_test = signature(test)
        for name, partitions in [("baseline", 64), ("optimized", 8)]:
            begin = time.perf_counter()
            path = output / ("stream_" + name)
            spark.sparkContext.setJobGroup(
                "stream-feed-" + name, "Construct fixed bounded replay feed"
            )
            test.repartition(partitions).write.mode("overwrite").parquet(str(path))
            seconds = time.perf_counter() - begin
            actual = signature(spark.read.parquet(str(path)))
            if actual != expected_test:
                raise ValueError("Streaming feed row signatures differ: " + name)
            result["stream_feeds"][name] = {
                "path": str(path),
                "construction_seconds": seconds,
                "row_signature": actual,
                **inventory(path),
            }
        result.update(
            {"total_seconds": time.perf_counter() - started, "spark": settings(spark)}
        )
        write_json(output / "layouts.json", result)
        write_json(Path(args.evidence) / "layouts.json", result)
        cached.unpersist()
        cached = None
        capture_runtime(spark, args.evidence, args.hold_ui)
    finally:
        if cached is not None:
            cached.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
