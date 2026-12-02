"""Spark setup and evidence collection, kept outside model implementation."""

import json
import time
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession

from .io import utc_now, write_json


def start_spark(name, partitions=8, evidence=None):
    builder = (
        SparkSession.builder.appName(name)
        .config("spark.sql.shuffle.partitions", partitions)
        .config("spark.sql.session.timeZone", "UTC")
    )
    if evidence:
        events = Path(evidence).resolve() / "events"
        events.mkdir(parents=True, exist_ok=True)
        builder = builder.config("spark.eventLog.enabled", "true").config(
            "spark.eventLog.dir", events.as_uri()
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def save_plan(frame, path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    text = frame.sparkSession._jvm.PythonSQLUtils.explainString(
        frame._jdf.queryExecution(), "formatted"
    )
    Path(path).write_text(text, encoding="utf-8")


def capture_runtime(spark, directory, hold_seconds=0):
    """Save counters after timing; optionally hold UI for a CDP screenshot."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    app_id = spark.sparkContext.applicationId
    base = "http://127.0.0.1:4040/api/v1/applications"
    for name, endpoint in [
        ("applications", ""),
        ("jobs", f"/{app_id}/jobs"),
        ("stages", f"/{app_id}/stages"),
        ("executors", f"/{app_id}/executors"),
        ("sql", f"/{app_id}/sql"),
        ("storage", f"/{app_id}/storage/rdd"),
    ]:
        try:
            with urllib.request.urlopen(base + endpoint, timeout=10) as response:
                write_json(directory / f"{name}.json", json.load(response))
        except Exception as exc:
            write_json(directory / f"{name}_capture_error.json", {"error": str(exc)})
    write_json(
        directory / "application.json",
        {
            "application_id": app_id,
            "name": spark.sparkContext.appName,
            "captured_at_utc": utc_now(),
            "ui_hold_seconds": hold_seconds,
        },
    )
    if hold_seconds:
        (directory / "ui_ready").write_text(app_id)
        deadline = time.monotonic() + hold_seconds
        while time.monotonic() < deadline and not (directory / "release_ui").exists():
            time.sleep(0.5)


def settings(spark):
    return {
        "version": spark.version,
        "master": spark.sparkContext.master,
        "driver_memory": spark.sparkContext.getConf().get(
            "spark.driver.memory", "default"
        ),
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
        "session_timezone": spark.conf.get("spark.sql.session.timeZone"),
    }
