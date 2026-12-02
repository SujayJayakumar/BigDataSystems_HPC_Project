#!/usr/bin/env python3
"""Quickly display artifacts from a completed M100 Spark baseline run."""
import argparse
import csv
import json
from pathlib import Path

from experiment_results import format_summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='/workspace/outputs/median')
    parser.add_argument('--rows', type=int, default=8)
    parser.add_argument('--summary-only', action='store_true',
                        help='Print saved metrics without starting Spark or reading score tables')
    args = parser.parse_args()
    root = Path(args.output)
    metrics_path = root / 'baseline_metrics.json'
    weights_path = root / 'top_feature_weights.csv'
    scores_path = root / 'baseline_scores'

    if not metrics_path.is_file():
        raise SystemExit(f'Completed baseline metrics not found under {root}. Run the baseline first.')

    metrics = json.loads(metrics_path.read_text(encoding='utf-8'))
    print(format_summary(metrics))
    print(f'METRICS_PATH={metrics_path}')
    if args.summary_only:
        return

    if not weights_path.is_file() or not scores_path.is_dir():
        raise SystemExit(f'Completed model weights and score tables not found under {root}.')
    print('\nTOP ABSOLUTE LOGISTIC COEFFICIENTS (first-pass feature explanation)')
    with weights_path.open(newline='', encoding='utf-8') as source:
        for row in list(csv.DictReader(source))[:5]:
            print(f"{row['feature']}: {float(row['coefficient']):+.6f}")

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName('m100-baseline-output-demo').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        scores = spark.read.parquet(str(scores_path))
        print('\nSAVED HELD-OUT RISK SCORES')
        scores.select('node_id', 'timestamp', 'target_time', 'label', 'risk_score', 'decision') \
            .limit(max(1, args.rows)).show(max(1, args.rows), truncate=42)
        print(f'SCORES_PATH={scores_path}')
        print(f'METRICS_PATH={metrics_path}')
        print(f'WEIGHTS_PATH={weights_path}')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
