"""Evaluation definitions shared by science runs and timed system trials."""

from collections import defaultdict

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import functions as F


def choose_policy(scores, grid, budget):
    """Fit a deterministic policy using validation data only."""
    counts = scores.agg(
        F.count("*").alias("rows"),
        F.sum("label").alias("positives"),
        F.countDistinct(F.struct("node_id", F.to_date("target_time"))).alias(
            "node_days"
        ),
    ).first()
    candidates = []
    expressions = []
    for index, threshold in enumerate(grid):
        alert = F.col("risk_score") >= threshold
        expressions += [
            F.sum((alert & (F.col("label") == 1)).cast("long")).alias(f"tp{index}"),
            F.sum((alert & (F.col("label") == 0)).cast("long")).alias(f"fp{index}"),
        ]
    totals = scores.agg(*expressions).first().asDict()
    for index, threshold in enumerate(grid):
        tp, fp = totals[f"tp{index}"] or 0, totals[f"fp{index}"] or 0
        positives = counts["positives"] or 0
        recall = tp / positives if positives else 0.0
        precision = tp / (tp + fp) if tp + fp else 0.0
        f1 = (
            2 * precision * recall / (precision + recall) if precision + recall else 0.0
        )
        far = fp / counts["node_days"] if counts["node_days"] else 0.0
        candidates.append(
            {
                "threshold": threshold,
                "tp": tp,
                "fp": fp,
                "precision": precision,
                "recall": recall,
                "f1": f1,
                "false_alerts_per_node_day": far,
            }
        )
    feasible = [x for x in candidates if x["false_alerts_per_node_day"] <= budget]
    best = max(feasible or candidates, key=lambda x: (x["f1"], x["threshold"]))
    return {
        "alert_threshold": best["threshold"],
        "monitor_threshold": best["threshold"] / 2,
        "selection": "Highest validation F1 subject to false-alert budget; ties choose higher threshold",
        "monitor_rule": "Half the alert threshold; heuristic review band, not a confidence interval",
        "false_alert_budget_per_node_day": budget,
        "validation_candidates": candidates,
        "validation_rows_scored": counts["rows"],
        "validation_node_days_scored": counts["node_days"],
    }


def _sum_histogram(rows, eligible, bins):
    if not rows:
        return {
            "scored_rows": 0,
            "eligible_rows": eligible["eligible_rows"],
            "coverage": 0.0,
            "pr_auc_binned_approx": None,
            "recall_all_eligible": 0.0 if eligible["eligible_positives"] else None,
        }
    totals = {
        key: sum(r[key] or 0 for r in rows)
        for key in [
            "n",
            "p",
            "score_sum",
            "error_sum",
            "raw_error_sum",
            "tp",
            "fp",
            "abstain",
            "abstain_pos",
            "onsets",
            "onset_tp",
        ]
    }
    n, p, tp, fp = totals["n"], totals["p"], totals["tp"], totals["fp"]
    by_bin = defaultdict(lambda: [0, 0])
    for r in rows:
        by_bin[r["bucket"]][0] += r["n"]
        by_bin[r["bucket"]][1] += r["p"]
    cumulative_n = cumulative_p = 0
    previous_recall, previous_precision, area = 0.0, 1.0, 0.0
    curve = []
    for bucket, (count, positive) in sorted(by_bin.items(), reverse=True):
        cumulative_n += count
        cumulative_p += positive
        recall = cumulative_p / p if p else 0.0
        precision = cumulative_p / cumulative_n
        area += (recall - previous_recall) * (precision + previous_precision) / 2
        curve.append([recall, precision])
        previous_recall, previous_precision = recall, precision
    calibration = defaultdict(lambda: [0, 0, 0.0])
    for r in rows:
        bucket = min(9, int(r["bucket"] * 10 / bins))
        calibration[bucket][0] += r["n"]
        calibration[bucket][1] += r["p"]
        calibration[bucket][2] += r["score_sum"]
    calibration_curve = [
        {"rows": x[0], "mean_prediction": x[2] / x[0], "positive_fraction": x[1] / x[0]}
        for _, x in sorted(calibration.items())
    ]
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / p if p else None
    f1 = (
        2 * precision * recall / (precision + recall)
        if recall is not None and precision + recall
        else 0.0
    )
    return {
        "eligible_rows": eligible["eligible_rows"],
        "eligible_positives": eligible["eligible_positives"],
        "scored_rows": n,
        "scored_positives": p,
        "coverage": (
            n / eligible["eligible_rows"] if eligible["eligible_rows"] else None
        ),
        "prevalence_scored": p / n,
        "tp": tp,
        "fp": fp,
        "fn_scored": p - tp,
        "precision": precision,
        "recall_scored": recall,
        "recall_all_eligible": (
            tp / eligible["eligible_positives"]
            if eligible["eligible_positives"]
            else None
        ),
        "f1_scored": f1,
        "observed_node_days": eligible["observed_node_days"],
        "false_alerts_per_node_day": (
            fp / eligible["observed_node_days"]
            if eligible["observed_node_days"]
            else None
        ),
        "abstention_fraction": totals["abstain"] / n,
        "recall_among_nonabstained": (
            tp / (p - totals["abstain_pos"]) if p > totals["abstain_pos"] else None
        ),
        "brier_calibrated": totals["error_sum"] / n,
        "brier_raw": totals["raw_error_sum"] / n,
        "ece_10_bins": sum(
            x["rows"] / n * abs(x["mean_prediction"] - x["positive_fraction"])
            for x in calibration_curve
        ),
        "calibration_curve": calibration_curve,
        "onsets_scored": totals["onsets"],
        "detected_onsets": totals["onset_tp"],
        "onset_recall_all_eligible": (
            totals["onset_tp"] / eligible["eligible_onsets"]
            if eligible["eligible_onsets"]
            else None
        ),
        "lead_minutes_detected_onsets": 15.0 if totals["onset_tp"] else None,
        "lead_time_definition": "Exact next-interval horizon on detected normal-to-anomaly transitions; not a variable failure-warning lead time",
        "pr_auc_binned_approx": area if p and p < n else None,
        "pr_curve_binned": curve,
    }


def evaluate_scores(spark, scores, population, bins=10000):
    """One histogram pass plus standard Spark PR-AUC for each node cohort."""
    alert = F.col("decision") == "alert"
    working = scores.withColumn(
        "target_month", F.date_format("target_time", "yyyy-MM")
    ).withColumn(
        "bucket",
        F.least(F.lit(bins - 1), F.floor(F.col("risk_score") * bins)).cast("int"),
    )
    spark.sparkContext.setJobGroup(
        "evaluate-histogram",
        "Coverage, threshold metrics, calibration and monthly histogram",
    )
    histogram = [
        r.asDict()
        for r in working.groupBy("node_group", "target_month", "bucket")
        .agg(
            F.count("*").alias("n"),
            F.sum("label").cast("long").alias("p"),
            F.sum("risk_score").alias("score_sum"),
            F.sum(F.pow(F.col("risk_score") - F.col("label"), 2)).alias("error_sum"),
            F.sum(F.pow(F.col("raw_risk") - F.col("label"), 2)).alias("raw_error_sum"),
            F.sum((alert & (F.col("label") == 1)).cast("long")).alias("tp"),
            F.sum((alert & (F.col("label") == 0)).cast("long")).alias("fp"),
            F.sum((F.col("decision") == "abstain").cast("long")).alias("abstain"),
            F.sum(
                ((F.col("decision") == "abstain") & (F.col("label") == 1)).cast("long")
            ).alias("abstain_pos"),
            F.sum("onset").alias("onsets"),
            F.sum((alert & (F.col("onset") == 1)).cast("long")).alias("onset_tp"),
        )
        .collect()
    ]
    result = {
        "cohorts": {},
        "months": {},
        "histogram_bins": bins,
        "monthly_pr_auc_definition": "Trapezoidal PR area after score quantization to fixed bins; approximate",
        "global_pr_auc_definition": "Spark BinaryClassificationEvaluator areaUnderPR; numBins=1000",
        "false_alert_denominator": "Distinct eligible node/target-date pairs before cleaning; repeated alerts count as repeated alerts",
    }
    for group in ["seen", "heldout"]:
        eligible_parts = [
            r for r in population if r["period"] == "test" and r["node_group"] == group
        ]
        eligible = {
            key: sum(r[key] or 0 for r in eligible_parts)
            for key in [
                "eligible_rows",
                "eligible_positives",
                "eligible_onsets",
                "observed_node_days",
            ]
        }
        group_rows = [r for r in histogram if r["node_group"] == group]
        metric = _sum_histogram(group_rows, eligible, bins)
        if metric.get("scored_positives", 0) not in (0, metric["scored_rows"]):
            spark.sparkContext.setJobGroup(
                "evaluate-pr-" + group, "Standard Spark test PR-AUC: " + group
            )
            metric["pr_auc"] = float(
                BinaryClassificationEvaluator(
                    labelCol="label",
                    rawPredictionCol="risk_score",
                    metricName="areaUnderPR",
                    numBins=1000,
                ).evaluate(scores.filter(F.col("node_group") == group))
            )
        else:
            metric["pr_auc"] = None
        result["cohorts"][group] = metric
        result["months"][group] = {}
        for part in sorted(eligible_parts, key=lambda x: x["target_month"]):
            month_rows = [
                r for r in group_rows if r["target_month"] == part["target_month"]
            ]
            result["months"][group][part["target_month"]] = _sum_histogram(
                month_rows, part, bins
            )
    return result
