#!/usr/bin/env python3
"""Validate saved Spark-study sinks and summarize coverage and node imbalance."""
import json
import statistics
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

root = Path("/workspace/evidence/spark_study")
data = Path("/workspace/data/raw/parquet")
spark = (SparkSession.builder.appName("m100-study-output-audit")
         .config("spark.sql.shuffle.partitions", "64").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
try:
    q1 = spark.read.parquet(str(root / "baseline" / "Q1_monthly_quality"))
    q2 = spark.read.parquet(str(root / "baseline" / "Q2_node_hour_ambient"))
    q3 = spark.read.parquet(str(root / "baseline" / "Q3_hourly_with_node_profile"))
    q1tot = q1.agg(F.sum("rows").alias("valid_ts_rows"),
                   F.sum("missing_status").alias("missing_status"),
                   F.sum("unknown_status").alias("unknown_status")).first().asDict()
    q2tot = q2.agg(F.sum("intervals").alias("ambient_present_rows"),
                   F.count("*").alias("hourly_groups")).first().asDict()
    raw = (spark.read.option("recursiveFileLookup", "true").option("mergeSchema", "true")
           .parquet(str(data)).select("timestamp", "value"))
    rawtot = raw.agg(F.count("*").alias("all_rows"),
                     F.sum(F.when(F.col("timestamp").isNull(), 1).otherwise(0)).alias("timestamp_null_rows"),
                     F.sum(F.when(F.col("value") == 0, 1).otherwise(0)).alias("status_ok"),
                     F.sum(F.when(F.col("value") == 1, 1).otherwise(0)).alias("status_warning"),
                     F.sum(F.when(F.col("value") == 2, 1).otherwise(0)).alias("status_critical"),
                     F.sum(F.when(F.col("value") == 3, 1).otherwise(0)).alias("status_unknown"),
                     F.sum(F.when(F.col("value").isNull(), 1).otherwise(0)).alias("status_missing")).first().asDict()
    nodes = (q3.select("rack", "node_id", "rows", "critical_intervals", "unknown_intervals", "missing_status")
             .dropDuplicates(["rack", "node_id"]).collect())
    row_counts = sorted(int(r["rows"]) for r in nodes)
    med = statistics.median(row_counts) if row_counts else 0
    summary = {
        "valid_timestamp_rows": int(q1tot["valid_ts_rows"] or 0),
        "all_source_rows": int(rawtot["all_rows"] or 0),
        "timestamp_null_rows_excluded": int(rawtot["timestamp_null_rows"] or 0),
        "rows_used_by_Q2_ambient_filter": int(q2tot["ambient_present_rows"] or 0),
        "valid_timestamp_rows_with_missing_ambient_avg": int((q1tot["valid_ts_rows"] or 0) - (q2tot["ambient_present_rows"] or 0)),
        "missing_Nagios_status_rows": int(q1tot["missing_status"] or 0),
        "UNKNOWN_Nagios_status_rows": int(q1tot["unknown_status"] or 0),
        "Nagios_status_counts": {k:int(rawtot[k] or 0) for k in ("status_ok","status_warning","status_critical","status_unknown","status_missing")},
        "Q2_hourly_output_groups": int(q2tot["hourly_groups"] or 0),
        "nodes_in_Q3_output": len(nodes),
        "node_rows_min": min(row_counts) if row_counts else None,
        "node_rows_median": med,
        "node_rows_p95": row_counts[min(len(row_counts)-1, round((len(row_counts)-1)*.95))] if row_counts else None,
        "node_rows_max": max(row_counts) if row_counts else None,
        "nodes_below_10pct_of_median": [{"rack":r["rack"],"node_id":r["node_id"],"rows":r["rows"]} for r in nodes if med and r["rows"] < med*.1],
    }
    (root / "data_audit.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
finally:
    spark.stop()
