"""Small correctness checks for leakage, time horizons, and saved-model inference."""

import sys
from datetime import datetime, timedelta
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.classification import LogisticRegression
from m100.features import add_features, assign_splits
from m100.io import write_json
from m100.modeling import calibrated_scores, fit_model, load_bundle, raw_scores


class WorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.appName("m100-correctness-tests")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def rows(self, values):
        start = datetime(2022, 1, 1)
        return self.spark.createDataFrame(
            [
                ("node", start + timedelta(seconds=t), status, value)
                for t, status, value in values
            ],
            "node_id string, timestamp timestamp, current_status int, sensor double",
        )

    def test_future_sensor_changes_do_not_change_past_features(self):
        original = [(i * 900, 0, float(i * 2)) for i in range(8)]
        changed = [
            (t, status, value if t <= 2700 else value + 10000)
            for t, status, value in original
        ]
        columns = [
            "timestamp",
            "sensor",
            "sensor__mean1h",
            "sensor__range1h",
            "sensor__trend1h",
        ]
        left = (
            add_features(self.rows(original), ["sensor"], labeled=False)
            .filter(F.col("timestamp") <= datetime(2022, 1, 1, 0, 45))
            .select(*columns)
            .orderBy("timestamp")
            .collect()
        )
        right = (
            add_features(self.rows(changed), ["sensor"], labeled=False)
            .filter(F.col("timestamp") <= datetime(2022, 1, 1, 0, 45))
            .select(*columns)
            .orderBy("timestamp")
            .collect()
        )
        self.assertEqual(left, right)
        self.assertAlmostEqual(left[-1]["sensor__trend1h"], 8.0)

    def test_exact_horizon_and_unknown_targets(self):
        frame = self.rows([(0, 0, 1.0), (900, 2, 2.0), (2700, 0, 3.0), (3600, 3, 4.0)])
        labeled = (
            add_features(frame, ["sensor"]).select("label", "target_time").collect()
        )
        self.assertEqual(len(labeled), 1)
        self.assertEqual(labeled[0]["label"], 1.0)

    def test_heldout_nodes_and_chronological_periods(self):
        frame = self.spark.createDataFrame(
            [
                ("seen", datetime(2022, 1, 1)),
                ("held", datetime(2022, 1, 2)),
                ("seen", datetime(2022, 1, 3)),
            ],
            "node_id string, target_time timestamp",
        )
        result = (
            assign_splits(
                frame,
                {
                    "heldout_nodes": ["held"],
                    "train_end": "2022-01-02",
                    "validation_end": "2022-01-03",
                },
            )
            .orderBy("target_time")
            .collect()
        )
        self.assertEqual([x["period"] for x in result], ["train", "validation", "test"])
        self.assertEqual(result[1]["node_group"], "heldout")

    def test_saved_model_scores_unlabeled_rows_without_fit(self):
        train = self.spark.createDataFrame(
            [
                (float(i % 7 == 0), None if i % 11 == 0 else float(i % 20))
                for i in range(140)
            ],
            "label double, sensor double",
        )
        model, _, _, _ = fit_model(
            train, ["sensor"], "median", "logistic", {"logistic_iterations": 3}
        )
        incoming = self.spark.createDataFrame([(None,), (4.0,)], "sensor double")
        expected = raw_scores(model, incoming).select("raw_risk").collect()
        with tempfile.TemporaryDirectory(prefix="m100-model-test-") as temp:
            model.write().save(str(Path(temp) / "model"))
            write_json(Path(temp) / "metadata.json", {"calibration_fitted": False})
            with patch.object(
                LogisticRegression,
                "fit",
                side_effect=AssertionError("Inference must not fit"),
            ):
                loaded, calibrator, _ = load_bundle(temp)
                actual = (
                    calibrated_scores(
                        loaded,
                        calibrator,
                        incoming,
                        {"alert_threshold": 0.5, "monitor_threshold": 0.25},
                    )
                    .select("raw_risk")
                    .collect()
                )
            self.assertEqual(expected, actual)


if __name__ == "__main__":
    unittest.main(verbosity=2)
