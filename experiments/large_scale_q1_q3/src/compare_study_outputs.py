#!/usr/bin/env python3
"""Compare baseline and optimized Parquet outputs by key and value."""
import json
from functools import reduce
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path("/workspace/evidence/spark_study")
CHECKS = [
    ("Q1_monthly_quality", "optimized", ["rack", "month"]),
    ("Q2_node_hour_ambient", "optimized", ["rack", "node_id", "hour"]),
    ("Q2_node_hour_ambient", "partitions_only", ["rack", "node_id", "hour"]),
    ("Q3_hourly_with_node_profile", "broadcast_only", ["rack", "node_id", "hour"]),
    ("Q3_hourly_with_node_profile", "optimized", ["rack", "node_id", "hour"]),
]

spark = (SparkSession.builder.appName("m100-study-output-equivalence")
         .config("spark.sql.shuffle.partitions", "64").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
results = []
try:
    for name, variant, keys in CHECKS:
        left = spark.read.parquet(str(ROOT / "baseline" / name)).alias("l")
        right = spark.read.parquet(str(ROOT / variant / name)).alias("r")
        cols = [field.name for field in left.schema.fields]
        if cols != [field.name for field in right.schema.fields]:
            raise ValueError(f"Column mismatch: baseline vs {variant}/{name}")
        on = reduce(lambda a, b: a & b,
                    [F.col(f"l.`{k}`").eqNullSafe(F.col(f"r.`{k}`")) for k in keys])
        joined = left.join(right, on, "full_outer")
        left_missing = F.col(f"l.`{keys[0]}`").isNull()
        right_missing = F.col(f"r.`{keys[0]}`").isNull()
        differences = []
        for col in cols:
            if col in keys:
                continue
            a, b = F.col(f"l.`{col}`"), F.col(f"r.`{col}`")
            field = next(f for f in left.schema.fields if f.name == col)
            same = a.eqNullSafe(b)
            if field.dataType.typeName() in ("double", "float"):
                same = same | (a.isNotNull() & b.isNotNull() & (F.abs(a - b) <= F.lit(1e-9)))
            differences.append(~same)
        mismatch = left_missing | right_missing
        if differences:
            mismatch = mismatch | reduce(lambda a, b: a | b, differences)
        counts = joined.agg(
            F.count(F.lit(1)).alias("joined_keys"),
            F.sum(mismatch.cast("long")).alias("mismatched_rows"),
            F.sum(left_missing.cast("long")).alias("missing_from_baseline"),
            F.sum(right_missing.cast("long")).alias("missing_from_comparison"),
        ).first().asDict()
        results.append({"query": name, "comparison": variant, **{k: int(v or 0) for k, v in counts.items()},
                        "float_tolerance": 1e-9, "equivalent": int(counts["mismatched_rows"] or 0) == 0})
        print(json.dumps(results[-1]))
    out = ROOT / "output_equivalence.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"OUTPUT={out}")
finally:
    spark.stop()
