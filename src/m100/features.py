"""Causal sensor features and next-interval labels shared by every model."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def q(name):
    return F.col("`" + name.replace("`", "``") + "`")


def read_nodes(spark, files, sensors):
    raw = spark.read.option("mergeSchema", "true").parquet(*[str(p) for p in files])
    if "timestamp" not in raw.columns:
        raise ValueError("Input must contain timestamp")
    expressions = [F.col("timestamp").cast("timestamp").alias("timestamp")]
    expressions.append(
        (
            F.col("value").cast("int")
            if "value" in raw.columns
            else F.lit(None).cast("int")
        ).alias("current_status")
    )
    for sensor in sensors:
        value = (
            q(sensor).cast("double")
            if sensor in raw.columns
            else F.lit(None).cast("double")
        )
        expressions.append(
            F.when(F.isnan(value) | (F.abs(value) == float("inf")), None)
            .otherwise(value)
            .alias(sensor)
        )
    return (
        raw.select(*expressions, F.input_file_name().alias("_source"))
        .withColumn("node_id", F.regexp_extract("_source", r"([^/\\]+)\.parquet$", 1))
        .filter(F.col("timestamp").isNotNull())
        .drop("_source")
    )


def add_features(rows, sensors, history_seconds=3600, labeled=True, target_seconds=900):
    rows = rows.withColumn("_seconds", F.col("timestamp").cast("long"))
    ordered = Window.partitionBy("node_id").orderBy("_seconds")
    history = ordered.rangeBetween(-history_seconds, 0)
    if labeled:
        rows = rows.withColumn(
            "target_time", F.lead("timestamp").over(ordered)
        ).withColumn("_next_status", F.lead("current_status").over(ordered))
    additions = []
    for index, sensor in enumerate(sensors):
        value = q(sensor)
        first = F.first(
            F.when(
                value.isNotNull(),
                F.struct(F.col("_seconds").alias("time"), value.alias("value")),
            ),
            ignorenulls=True,
        ).over(history)
        additions += [
            F.avg(value).over(history).alias(sensor + "__mean1h"),
            (F.max(value).over(history) - F.min(value).over(history)).alias(
                sensor + "__range1h"
            ),
            first.alias(f"_oldest_{index}"),
        ]
    rows = rows.select("*", *additions)
    trends = []
    for index, sensor in enumerate(sensors):
        first = F.col(f"_oldest_{index}")
        hours = (F.col("_seconds") - first["time"]) / 3600.0
        trends.append(
            F.when(hours > 0, (q(sensor) - first["value"]) / hours).alias(
                sensor + "__trend1h"
            )
        )
    rows = rows.select("*", *trends).drop(
        *[f"_oldest_{i}" for i in range(len(sensors))]
    )
    if labeled:
        rows = (
            rows.filter(F.col("_next_status").isin(0, 1, 2))
            .filter(
                F.col("target_time").cast("long") - F.col("_seconds") == target_seconds
            )
            .withColumn("label", (F.col("_next_status") != 0).cast("double"))
            .withColumn(
                "onset",
                ((F.col("current_status") == 0) & (F.col("label") == 1)).cast("int"),
            )
            .drop("_next_status")
        )
    else:
        rows = rows.withColumn(
            "target_time",
            F.from_unixtime(F.col("_seconds") + target_seconds).cast("timestamp"),
        )
    return rows.drop("_seconds")


def assign_splits(rows, manifest):
    return rows.withColumn(
        "period",
        F.when(
            F.col("target_time") < F.lit(manifest["train_end"]).cast("timestamp"),
            "train",
        )
        .when(
            F.col("target_time") < F.lit(manifest["validation_end"]).cast("timestamp"),
            "validation",
        )
        .otherwise("test"),
    ).withColumn(
        "node_group",
        F.when(F.col("node_id").isin(manifest["heldout_nodes"]), "heldout").otherwise(
            "seen"
        ),
    )
