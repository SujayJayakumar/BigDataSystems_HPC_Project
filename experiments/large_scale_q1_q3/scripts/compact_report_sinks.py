#!/usr/bin/env python3
"""Compact the verified analytical Parquet sinks without changing row values."""
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path("/workspace")
BASE = ROOT / "evidence" / "spark_study" / "optimized"
DEST = ROOT / "data" / "processed" / "phase4_compacted"
TARGETS = {
    "Q1_monthly_quality": 1,
    "Q2_node_hour_ambient": 4,
    "Q3_hourly_with_node_profile": 4,
}


def parquet_stats(path):
    files = list(path.glob("part-*.parquet"))
    return {"files": len(files), "bytes": sum(f.stat().st_size for f in files)}


def main():
    DEST.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("m100-compact-report-sinks")
             .master("local[*]").config("spark.sql.shuffle.partitions", "64").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    results = {"method": "coalesce before Parquet write; no columns or row transformations",
               "queries": []}
    try:
        for name, partitions in TARGETS.items():
            src = BASE / name
            dst = DEST / name
            df = spark.read.parquet(str(src))
            input_rows = df.count()
            before = parquet_stats(src)
            started = time.perf_counter()
            df.coalesce(partitions).write.mode("overwrite").parquet(str(dst))
            write_seconds = time.perf_counter() - started
            compact = spark.read.parquet(str(dst))
            output_rows = compact.count()
            forward_differences = df.exceptAll(compact).count()
            reverse_differences = compact.exceptAll(df).count()
            after = parquet_stats(dst)
            if output_rows != input_rows or forward_differences or reverse_differences:
                raise RuntimeError(f"{name}: row count changed: {input_rows} -> {output_rows}")
            results["queries"].append({
                "name": name, "rows_before": input_rows, "rows_after": output_rows,
                "source_only_rows": forward_differences, "compacted_only_rows": reverse_differences,
                "coalesce_partitions": partitions, "parquet_files_before": before["files"],
                "parquet_files_after": after["files"], "bytes_before": before["bytes"],
                "bytes_after": after["bytes"], "file_count_reduction_pct":
                    round(100 * (before["files"] - after["files"]) / before["files"], 2),
                "compaction_write_seconds": round(write_seconds, 3),
                "output_path": str(dst)
            })
        path = DEST / "compaction_results.json"
        path.write_text(json.dumps(results, indent=2), encoding="utf-8")
        print(json.dumps(results, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
