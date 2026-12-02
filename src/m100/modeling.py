"""Fit and load model bundles; scoring functions never call fit()."""

from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.feature import Imputer, SQLTransformer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from .features import q
from .io import read_json


def preprocessing(columns, cleaning):
    if cleaning == "drop":
        where = " AND ".join(f"`{c}` IS NOT NULL" for c in columns)
        return [
            SQLTransformer(statement=f"SELECT * FROM __THIS__ WHERE {where}"),
            VectorAssembler(
                inputCols=columns, outputCol="features", handleInvalid="error"
            ),
        ], columns
    flags = [f"__missing_{i}" for i in range(len(columns))]
    indicators = ", ".join(
        f"CASE WHEN `{c}` IS NULL THEN 1.0 ELSE 0.0 END AS `{f}`"
        for c, f in zip(columns, flags)
    )
    imputed = [f"__imputed_{i}" for i in range(len(columns))]
    return [
        SQLTransformer(statement="SELECT *, " + indicators + " FROM __THIS__"),
        Imputer(
            strategy="median", relativeError=0.01, inputCols=columns, outputCols=imputed
        ),
        VectorAssembler(
            inputCols=imputed + flags, outputCol="features", handleInvalid="error"
        ),
    ], columns + ["missing:" + c for c in columns]


def training_frame(frame, columns, cleaning):
    return frame.dropna(subset=columns) if cleaning == "drop" else frame


def label_counts(frame):
    return {
        str(int(r["label"])): int(r["count"])
        for r in frame.groupBy("label").count().collect()
    }


def fit_model(train, columns, cleaning, kind, config):
    counts = label_counts(train)
    if not counts.get("0") or not counts.get("1"):
        raise ValueError(
            f"Both training classes are required after cleaning; got {counts}"
        )
    total = sum(counts.values())
    weights = {label: total / (2 * count) for label, count in counts.items()}
    train = train.withColumn(
        "class_weight",
        F.when(F.col("label") == 1, weights["1"]).otherwise(weights["0"]),
    )
    prep, names = preprocessing(columns, cleaning)
    if kind == "logistic":
        estimator = LogisticRegression(
            featuresCol="features",
            labelCol="label",
            weightCol="class_weight",
            maxIter=config["logistic_iterations"],
            regParam=0.01,
            elasticNetParam=0.0,
        )
    else:
        estimator = GBTClassifier(
            featuresCol="features",
            labelCol="label",
            weightCol="class_weight",
            maxIter=config["gbt_iterations"],
            maxDepth=config["gbt_depth"],
            maxBins=16,
            minInstancesPerNode=20,
            stepSize=0.1,
            seed=config["seed"],
        )
    return Pipeline(stages=prep + [estimator]).fit(train), names, counts, weights


def raw_scores(model, frame):
    return model.transform(frame).withColumn(
        "raw_risk", vector_to_array("probability")[1]
    )


def calibration_input(frame):
    clipped = F.greatest(F.lit(1e-6), F.least(F.lit(1 - 1e-6), F.col("raw_risk")))
    frame = frame.withColumn("_logit", F.log(clipped / (1 - clipped)))
    return VectorAssembler(
        inputCols=["_logit"], outputCol="calibration_features"
    ).transform(frame)


def fit_calibrator(validation_scores):
    counts = label_counts(validation_scores)
    if not counts.get("0") or not counts.get("1"):
        raise ValueError(f"Validation calibration requires both classes; got {counts}")
    return LogisticRegression(
        featuresCol="calibration_features",
        labelCol="label",
        predictionCol="_calibration_prediction",
        probabilityCol="_calibration_probability",
        rawPredictionCol="_calibration_raw",
        maxIter=30,
        regParam=0.01,
        standardization=False,
    ).fit(calibration_input(validation_scores))


def calibrated_scores(model, calibrator, frame, policy):
    scored = raw_scores(model, frame)
    if calibrator is not None:
        scored = calibrator.transform(calibration_input(scored)).withColumn(
            "risk_score", vector_to_array("_calibration_probability")[1]
        )
    else:
        scored = scored.withColumn("risk_score", F.col("raw_risk"))
    return scored.withColumn(
        "decision",
        F.when(F.col("risk_score") >= policy["alert_threshold"], "alert")
        .when(F.col("risk_score") < policy["monitor_threshold"], "monitor")
        .otherwise("abstain"),
    )


def load_bundle(path):
    from pyspark.ml.classification import LogisticRegressionModel

    path = Path(path)
    metadata = read_json(path / "metadata.json")
    model = PipelineModel.load(str(path / "model"))
    calibrator = (
        LogisticRegressionModel.load(str(path / "calibrator"))
        if metadata["calibration_fitted"]
        else None
    )
    return model, calibrator, metadata


def compact_scores(frame, labeled=True):
    columns = [
        "node_id",
        "timestamp",
        "target_time",
        "raw_risk",
        "risk_score",
        "decision",
    ]
    if labeled:
        columns += ["label", "onset", "node_group", "period"]
    return frame.select(*columns)
