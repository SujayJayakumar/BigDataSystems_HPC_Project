"""Display saved metrics and keep a history of completed runs.

This module uses only Python's standard library, so saved results can be
inspected without starting Spark.
"""
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


def format_duration(seconds):
    """Format elapsed seconds as a readable duration."""
    minutes, remaining = divmod(float(seconds), 60)
    hours, minutes = divmod(int(minutes), 60)
    if hours:
        return f'{hours}h {minutes}m {remaining:.1f}s'
    if minutes:
        return f'{minutes}m {remaining:.1f}s'
    return f'{remaining:.1f}s'


def format_summary(metrics):
    """Return a short description of metrics from a completed baseline."""
    return '\n'.join([
        'M100 baseline results',
        f"  Cleaning strategy: {metrics['cleaning_strategy']}",
        f"  Node files read:   {metrics['input_files']:,}",
        f"  Sensor columns:    {metrics['sensor_feature_count']:,}",
        f"  Test rows scored:  {metrics['test_rows']:,}",
        f"  Test PR-AUC:       {metrics['test_pr_auc']:.6f}",
        f"  Solver iterations: {metrics['max_iterations']}",
        f"  Alert threshold:   {metrics['baseline_threshold']:g}",
        f"  Pipeline fit time: {format_duration(metrics['fit_seconds'])}",
        f"  Total run time:    {format_duration(metrics['total_seconds'])}",
    ])


def record_completed_run(output_root, *, metrics, parameters, inputs,
                         spark_settings, started_at):
    """Append one completed-run record without replacing earlier records.

    Runs should execute sequentially. History preserves metrics and execution
    context; models and score files still follow the pipeline's overwrite
    behavior, so use distinct output roots to retain separate artifacts.
    """
    output_root = Path(output_root)
    output_root.mkdir(parents=True, exist_ok=True)
    record = {
        'run_id': uuid4().hex,
        'status': 'completed',
        'started_at_utc': started_at,
        'completed_at_utc': datetime.now(timezone.utc).isoformat(),
        'parameters': dict(parameters),
        'inputs': inputs,
        'spark': spark_settings,
        'artifacts_directory': str(output_root / metrics['cleaning_strategy']),
        'metrics': dict(metrics),
    }
    history_path = output_root / 'experiment_runs.jsonl'
    with history_path.open('a', encoding='utf-8', newline='\n') as history:
        history.write(json.dumps(record) + '\n')
    return history_path
