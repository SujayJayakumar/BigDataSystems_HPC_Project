#!/usr/bin/env python3
"""Measured Spark workload for the M100 data-engineering project.

Runs three named batch queries and compares a fixed 200-partition baseline with
a measured optimization variant (fewer shuffle partitions and a broadcast join).
The input is read-only; each query writes its durable Parquet result under the
selected output directory and saves its physical plan and run metadata.
"""
from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def quantiles(values):
    xs = sorted(values)
    if not xs:
        return {}
    def at(p):
        return xs[min(len(xs) - 1, round((len(xs) - 1) * p))]
    return {"min": xs[0], "median": statistics.median(xs), "p95": at(.95), "max": xs[-1]}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--data", default="/workspace/data/raw/parquet")
    ap.add_argument("--output", default="/workspace/evidence/spark_study")
    ap.add_argument("--variant", choices=("baseline", "partitions_only", "broadcast_only", "predicate_only", "optimized"), required=True)
    ap.add_argument("--partitions", type=int, default=64,
                    help="Optimized shuffle partition count; baseline always uses 200")
    ap.add_argument("--queries", nargs="+", choices=("Q1", "Q2", "Q3"), default=("Q1", "Q2", "Q3"),
                    help="Optionally run a subset, e.g. --queries Q3 for an isolated join test")
    args = ap.parse_args()
    data = Path(args.data)
    files = sorted(data.rglob("*.parquet"))
    if not files:
        raise SystemExit(f"No Parquet files found under {data}")
    input_bytes = sum(p.stat().st_size for p in files)
    root = Path(args.output) / args.variant
    root.mkdir(parents=True, exist_ok=True)
    (Path(args.output) / "eventlogs").mkdir(parents=True, exist_ok=True)
    parts = 200 if args.variant in ("baseline", "broadcast_only", "predicate_only") else args.partitions
    broadcast_profile = args.variant in ("broadcast_only", "optimized")
    spark = (SparkSession.builder.appName(f"m100-spark-study-{args.variant}")
             .config("spark.sql.shuffle.partitions", str(parts))
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.autoBroadcastJoinThreshold", "104857600" if broadcast_profile else "-1")
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", "file:///workspace/evidence/spark_study/eventlogs")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = (spark.read.option("mergeSchema", "true").parquet(*[str(p) for p in files])
               .select("timestamp", "value", "ambient_avg", "ambient_max",
                       F.input_file_name().alias("_path")))
        base = (raw.withColumn("node_id", F.regexp_extract("_path", r"([^/\\]+)\.parquet$", 1))
                .withColumn("rack", F.regexp_extract("_path", r"rack_([^/\\]+)[/\\]", 1))
                .withColumn("ts", F.col("timestamp").cast("timestamp"))
                .withColumn("hour", F.date_trunc("hour", "ts")))
        valid = base.filter(F.col("ts").isNotNull())

        # Read-side diagnostics are small and define the cohort used by Q2/Q3.
        node_profile = (valid.groupBy("rack", "node_id")
                        .agg(F.count(F.lit(1)).alias("rows"),
                             F.sum(F.when(F.col("value") == 2, 1).otherwise(0)).alias("critical_intervals"),
                             F.sum(F.when(F.col("value") == 3, 1).otherwise(0)).alias("unknown_intervals"),
                             F.sum(F.when(F.col("value").isNull(), 1).otherwise(0)).alias("missing_status"),
                             F.avg(F.col("ambient_avg").isNull().cast("double")).alias("ambient_missing_rate")))
        profile_rows = node_profile.collect()
        row_skew = quantiles([int(r["rows"]) for r in profile_rows])
        row_skew["max_to_median"] = (row_skew["max"] / row_skew["median"] if row_skew.get("median") else None)

        # Q1: monthly quality and Nagios-status profile, after dropping invalid timestamps.
        q1 = (valid.withColumn("month", F.date_trunc("month", "ts"))
              .groupBy("rack", "month")
              .agg(F.count("*").alias("rows"),
                   F.sum(F.when(F.col("value").isNull(), 1).otherwise(0)).alias("missing_status"),
                   F.sum(F.when(F.col("value") == 3, 1).otherwise(0)).alias("unknown_status"),
                   F.avg(F.col("ambient_avg").isNull().cast("double")).alias("ambient_missing_rate")))

        # Q2: hourly ambient-temperature rollup; only valid timestamps and available
        # ambient averages contribute. Node and rack keys retain operational grain.
        if args.variant == "predicate_only":
            # Keep the semantics identical while placing the direct Parquet-column
            # null predicate before timestamp-derived expressions. Confirm actual
            # pushdown in the saved physical plan before claiming it helped.
            q2_input = (base.filter(F.col("ambient_avg").isNotNull())
                        .filter(F.col("ts").isNotNull()))
        else:
            q2_input = valid.filter(F.col("ambient_avg").isNotNull())
        q2 = (q2_input.groupBy("rack", "node_id", "hour")
              .agg(F.avg("ambient_avg").alias("ambient_avg_hour"),
                   F.max("ambient_max").alias("ambient_peak_hour"),
                   F.count("*").alias("intervals")))

        # Q3: combine hourly measurements with each node's data-quality/status profile.
        q3 = q2.join(node_profile, ["rack", "node_id"], "inner")
        if broadcast_profile:
            q3 = q2.join(F.broadcast(node_profile), ["rack", "node_id"], "inner")

        queries = [
            ("Q1_monthly_quality", q1,
             "Filter: timestamp is present. Group by rack and calendar month; report row, missing-status, UNKNOWN-status and ambient-missing summaries."),
            ("Q2_node_hour_ambient", q2,
             "Filters: timestamp and ambient_avg are present. Group by rack, node and hour; compute average ambient temperature, hourly peak and interval count."),
            ("Q3_hourly_with_node_profile", q3,
             "Inner join Q2 hourly rollups to per-node row/status/missingness profile on rack,node. Baseline sort-merge; optimized broadcast profile."),
        ]
        result = {
            "variant": args.variant, "input_path": str(data), "input_files": len(files),
            "input_bytes": input_bytes, "shuffle_partitions": parts,
            "adaptive_execution": False,
            "broadcast_join": broadcast_profile,
            "early_ambient_predicate": args.variant == "predicate_only",
            "selected_queries": args.queries,
            "node_row_count_distribution": row_skew,
            "node_count": len(profile_rows), "queries": []
        }
        selected = {"Q1": "Q1_monthly_quality", "Q2": "Q2_node_hour_ambient", "Q3": "Q3_hourly_with_node_profile"}
        queries = [item for item in queries if item[0] == selected[item[0][:2]] and item[0][:2] in args.queries]
        for name, df, description in queries:
            (root / f"{name}.explain.txt").write_text(df._jdf.queryExecution().toString(), encoding="utf-8")
            group = f"{args.variant}:{name}"
            spark.sparkContext.setJobGroup(group, name, True)
            started = time.perf_counter()
            out = root / name
            df.write.mode("overwrite").parquet(str(out))
            elapsed = time.perf_counter() - started
            count = spark.read.parquet(str(out)).count()
            result["queries"].append({
                "name": name, "description": description,
                "filter": {"Q1": "ts IS NOT NULL", "Q2": "ts IS NOT NULL AND ambient_avg IS NOT NULL", "Q3": "Q2 filter then INNER JOIN on rack,node_id"}[name[:2]],
                "output_rows": count, "elapsed_seconds_including_parquet_write": round(elapsed, 3),
                "sink": str(out), "physical_plan_file": f"{name}.explain.txt"
            })
            spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
            spark.sparkContext.setLocalProperty("spark.job.description", None)
        (root / "run.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
        print(json.dumps(result, indent=2, default=str), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
