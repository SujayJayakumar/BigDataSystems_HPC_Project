"""Compile existing experiment artifacts; never train or time a model."""
import csv
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import shlex


ROOT = Path(__file__).resolve().parents[2]
DEBUG = ROOT / 'evidence/debug'
BEGIN = '<!-- BEGIN RECORDED EXPERIMENT RESULTS -->'
END = '<!-- END RECORDED EXPERIMENT RESULTS -->'


def load(relative):
    return json.loads((ROOT / relative).read_text(encoding='utf-8'))


def link(relative, label=None):
    return f'[{label or relative}]({relative})'


def table(headers, rows):
    def cell(value):
        return str(value).replace('|', '\\|').replace('\n', ' ')
    return '\n'.join([
        '| ' + ' | '.join(map(cell, headers)) + ' |',
        '| ' + ' | '.join('---' for _ in headers) + ' |',
        *('| ' + ' | '.join(map(cell, row)) + ' |' for row in rows),
    ])


def instant(value):
    return datetime.fromisoformat(value.replace('GMT', '+00:00'))


def stage_seconds(stage):
    return (instant(stage['completionTime']) - instant(stage['submissionTime'])).total_seconds()


def percentile(values, fraction):
    values = sorted(values)
    position = fraction * (len(values) - 1)
    lower = math.floor(position)
    upper = math.ceil(position)
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


def mib(value):
    return f'{value / 1024**2:.3f}'


def main():
    metrics = load('evidence/debug/smoke_outputs/median/baseline_metrics.json')
    receipt = load('evidence/debug/smoke-run.json')
    summary = load('evidence/debug/run-summary.json')
    source = load('evidence/debug/source-receipt.json')
    readiness = load('evidence/debug/environment_check.json')
    stages = load('evidence/debug/stages.json')
    jobs = load('evidence/debug/jobs.json')
    plans = load('evidence/debug/plan-index.json')['executions']
    capture = load('evidence/debug/output/playwright/capture-manifest.json')
    storage = load('evidence/debug/live-storage.json')
    requirements = load('evidence/debug/project_context.json')
    with (DEBUG / 'smoke_outputs/median/top_feature_weights.csv').open(encoding='utf-8', newline='') as f:
        weights = list(csv.DictReader(f))

    assert receipt['exit_code'] == 0
    assert metrics['input_files'] == 2 and metrics['max_iterations'] == 2
    assert summary['optimization_comparison_available'] is False
    complete = [s for s in stages if s['status'] == 'COMPLETE']
    ranked = sorted(complete, key=stage_seconds, reverse=True)
    assert len(complete) == summary['completed_stage_count']
    assert ranked[0]['stageId'] == 50

    tasks = defaultdict(list)
    event_logs = sorted(p for p in (DEBUG / 'events').iterdir() if p.is_file() and not p.name.startswith('.'))
    application_end = None
    for path in event_logs:
        with path.open(encoding='utf-8') as events:
            for line in events:
                event = json.loads(line)
                if event.get('Event') == 'SparkListenerApplicationEnd':
                    application_end = event['Timestamp']
                if event.get('Event') != 'SparkListenerTaskEnd' or event['Stage ID'] not in (50, 56):
                    continue
                info = event['Task Info']
                if info.get('Failed') or info.get('Killed'):
                    continue
                task_metrics = event['Task Metrics']
                shuffle = task_metrics.get('Shuffle Read Metrics', {})
                tasks[event['Stage ID']].append({
                    'index': info['Index'],
                    'wall_seconds': (info['Finish Time'] - info['Launch Time']) / 1000,
                    'executor_run_ms': task_metrics['Executor Run Time'],
                    'shuffle_read_bytes': shuffle.get('Remote Bytes Read', 0) + shuffle.get('Local Bytes Read', 0),
                })
    task_statistics = {}
    for stage_id, observations in tasks.items():
        saved = next(s for s in complete if s['stageId'] == stage_id)
        assert len(observations) == saved['numCompleteTasks']
        assert sum(t['executor_run_ms'] for t in observations) == saved['executorRunTime']
        assert sum(t['shuffle_read_bytes'] for t in observations) == saved['shuffleReadBytes']
        durations = [t['wall_seconds'] for t in observations]
        task_statistics[str(stage_id)] = {
            'task_count': len(observations),
            'min_wall_seconds': min(durations),
            'median_wall_seconds': percentile(durations, .5),
            'p95_wall_seconds': percentile(durations, .95),
            'max_wall_seconds': max(durations),
            'tasks_with_nonzero_shuffle_read': sum(t['shuffle_read_bytes'] > 0 for t in observations),
        }

    run_start = datetime.fromisoformat(receipt['started_at_utc'])
    run_end = datetime.fromisoformat(receipt['ended_at_utc'])
    est = timezone(timedelta(hours=-5), name='EST')
    wrapper_seconds = (run_end - run_start).total_seconds()
    selected = sorted(source['parquet_files'], key=lambda x: x['name'])[:metrics['input_files']]
    selected_bytes = sum(x['bytes'] for x in selected)
    available_bytes = sum(x['bytes'] for x in source['parquet_files'])
    host_bytes = requirements['environment_observed']['host_memory_bytes']
    train_counts = metrics['train_label_counts']
    train_total = sum(train_counts.values())
    derived = {
        'source': 'Existing artifacts only; no new model fitting or performance trial',
        'selected_files': selected,
        'selected_parquet_bytes': selected_bytes,
        'available_rack_parquet_bytes': available_bytes,
        'training_rows': train_total,
        'training_anomaly_fraction': train_counts['1.0'] / train_total,
        'wrapper_elapsed_seconds': wrapper_seconds,
        'application_end_epoch_ms': application_end,
        'task_statistics': task_statistics,
    }
    (DEBUG / 'writeup_statistics.json').write_text(json.dumps(derived, indent=2) + '\n', encoding='utf-8')

    # This plot is a view of already-recorded stage timings, not a new experiment.
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    figure_dir = DEBUG / 'figures'
    figure_dir.mkdir(exist_ok=True)
    top = ranked[:5]
    names = {
        50: '50: evaluator-triggered work', 56: '56: combineByKey',
        27: '27: training summarizer', 21: '21: median quantiles',
        29: '29: logistic-loss aggregation',
    }
    fig, ax = plt.subplots(figsize=(10, 4.5), layout='constrained')
    bars = ax.barh([names[s['stageId']] for s in top], [stage_seconds(s) for s in top],
                   color=['#28597d'] + ['#789fb9'] * 4)
    ax.invert_yaxis()
    ax.set_xlabel('Stage wall time (seconds)')
    ax.set_title('Five longest completed stages: two-file diagnostic run', loc='left', pad=14)
    ax.set_xlim(0, stage_seconds(top[0]) * 1.18)
    ax.bar_label(bars, fmt='%.1f s', padding=5)
    ax.spines[['top', 'right']].set_visible(False)
    ax.set_axisbelow(True)
    ax.grid(axis='x', alpha=.2)
    fig.savefig(figure_dir / 'stage_durations.png', dpi=160)
    plt.close(fig)

    parts = [
        '# M100 HPC Node Health Risk Application: Recorded Experiments',
        'Compiled on December 2, 2026 from the repository artifacts listed below. This document separates verified measurements, derived summaries, readiness checks, and historical claims. No new training or performance trial was run to produce this writeup.',
        '## 1. What the evidence currently supports',
        table(['Record', 'Status', 'Scope'], [
            ['Spark readiness check', 'Passed', 'Synthetic range of 1,000 integers; environment validation only'],
            ['Real-data diagnostic baseline', 'Verified locally; exit code 0', 'Two rack-37 node files; median cleaning; two logistic-regression iterations'],
            ['Earlier Phase 2 presentation result', 'Reported in slides; raw results unavailable locally', '15 files; 416 sensors; reported PR-AUC 0.412'],
            ['Baseline versus optimized system', 'Not completed', 'No measured optimized run, output-equivalence check, or speedup'],
            ['December 2 cleanup and logging checks', 'Passed', 'Syntax, Docker CLI import, saved-metrics display, temporary history-append check'],
        ]),
        'The verified model run is a development check. It does not establish full-dataset accuracy, performance on unseen nodes, an improvement from optimization, or completion of the three approved research questions.',
        '## 2. Application and measured pipeline',
        'The application uses a node\'s sensor readings at time t to predict its next recorded Nagios status. Nagios 0 is normal; 1 or 2 is an anomaly; an unknown or missing next status is excluded. This is an operational label, not a confirmed hardware-fault diagnosis. A gap in recorded readings can make the prediction horizon longer than 15 minutes.',
        '```mermaid\nflowchart LR\n    A["Two node Parquet files"] --> B["Per-node order and next-record labels"]\n    B --> C["Chronological split"]\n    C --> D["Fit median imputation, missing flags and logistic regression"]\n    D --> E["Score later records"]\n    E --> F["PR-AUC, saved model, scores and coefficients"]\n```',
        'The existing window orders each node and creates next-record targets. One-hour rolling means, ranges, and trends have not been implemented. Fitting and scoring still run together in `run_baseline.py`; a training-only / prediction-only separation is not implemented.',
        '## 3. Dataset provenance and the actual input',
        f'The public M100 source is referenced by DOI [10.5281/zenodo.7541722](https://doi.org/10.5281/zenodo.7541722). The source manifest describes about 24.8 GB of archives. Locally, the verified download is rack `37.tar`: {source["archive_bytes"]:,} bytes, containing {len(source["parquet_files"])} node Parquet files. Its verified MD5 is `{source["verified_md5"]}`.',
        f'The diagnostic selected the first two filenames in sorted order, totaling **{selected_bytes:,} bytes ({selected_bytes / 1e6:.3f} MB)**. All 15 extracted files total {available_bytes:,} bytes. Archive size, extracted-data size, and the selected experimental input are different quantities; the archive and extracted copy are not two independent datasets.',
        table(['Selected node file', 'Bytes'], [[x['name'], f'{x["bytes"]:,}'] for x in selected]),
        f'The recorded host memory was {host_bytes:,} bytes. The course\'s rough 10%-of-memory floor is therefore about {host_bytes * .1 / 1e6:.1f} MB. The selected slice is about {selected_bytes / host_bytes * 100:.2f}% of host memory; the available single rack is also below that floor. The full source is large enough, but it was not processed in this run.',
        'Sources: ' + link('evidence/debug/source-receipt.json', 'download/extraction receipt') + ', ' + link('data/source_manifest.json', 'official source manifest') + ', ' + link('evidence/debug/project_context.json', 'published experiment context') + '.',
        '## 4. Execution environment and model configuration',
        table(['Setting', 'Value'], [
            ['Application ID', summary['application_id']],
            ['Spark', readiness['spark_version']],
            ['Deployment', 'One Docker container; local Spark execution'],
            ['Spark master', 'local[2] — two Spark task threads'],
            ['Driver memory', '2g'],
            ['Recorded Docker memory allocation', f'{requirements["environment_observed"]["docker_memory_bytes"]:,} bytes'],
            ['Recorded Docker CPUs available', requirements['environment_observed']['docker_cpus']],
            ['Pinned numerical dependencies', 'NumPy 1.24.4; pandas 1.5.3'],
            ['Cleaning', 'Training-median imputation plus one missingness flag per sensor'],
            ['Imputer relative error', '0.01'],
            ['Model', 'Class-weighted Spark ML LogisticRegression'],
            ['Regularization', 'regParam=0.01; elasticNetParam=0.0 (L2)'],
            ['Maximum solver iterations for this run', metrics['max_iterations']],
            ['Alert decision threshold', metrics['baseline_threshold']],
            ['Score cache', 'DISK_ONLY'],
            ['Score output partitioning', 'Target year and month'],
        ]),
        'The 8g driver request in the earlier launch commands exceeded this Docker allocation. Changing the request to 2g made the configuration suitable for this machine, but it is a setup correction with no measured before/after speedup. Docker exposes more CPUs than the two task threads selected for this run.',
        'The run used 392 numeric sensor columns and 392 missingness flags, yielding 784 assembled model features. All 392 sensors had at least one nonmissing training value; none were excluded as entirely missing in training. Medians and class weights were learned from the training period.',
        '## 5. Chronological split and label balance',
        'The 70/15/15 division applies to elapsed target-time range, not guaranteed percentages of rows. The stored dataset times below do not include a timezone offset; they are reproduced as recorded, without converting them to Eastern time.',
        table(['Boundary', 'Recorded target time'], [
            ['Earliest target', metrics['target_time_min']],
            ['Training ends before', metrics['train_end']],
            ['Validation starts', metrics['train_end']],
            ['Validation ends before / testing starts', metrics['validation_end']],
            ['Latest target', metrics['target_time_max']],
        ]),
        table(['Training class', 'Rows', 'Share', 'Derived class weight'], [
            [label, f'{train_counts[key]:,}', f'{train_counts[key] / train_total * 100:.3f}%', f'{train_total / (2 * train_counts[key]):.6f}']
            for key, label in [('0.0', 'Normal (0)'), ('1.0', 'Anomaly (1)')]
        ]),
        f'Training contains {train_total:,} rows. The weights above are calculated from the saved counts using the baseline formula `total_training_rows / (2 * class_rows)`. They are derived values, not additional measurements. The validation split is constructed but is not used for threshold tuning or model selection. Validation row count and test-class counts were not saved.',
        '## 6. Verified model-run results',
        table(['Metric', 'Recorded result'], [
            ['Input node files', metrics['input_files']],
            ['Sensor columns / usable sensors', f'{metrics["sensor_feature_count"]} / {metrics["usable_feature_count"]}'],
            ['Test rows scored', f'{metrics["test_rows"]:,}'],
            ['Test PR-AUC', f'{metrics["test_pr_auc"]:.15f}'],
            ['Pipeline fitting time', f'{metrics["fit_seconds"]:.6f} s (about {metrics["fit_seconds"] / 60:.2f} min)'],
            ['Pipeline elapsed time', f'{metrics["total_seconds"]:.6f} s (about {metrics["total_seconds"] / 60:.2f} min)'],
            ['Process exit code', receipt['exit_code']],
            ['Successful Spark jobs', sum(j['status'] == 'SUCCEEDED' for j in jobs)],
            ['Completed stages', len(complete)],
            ['Skipped stages', sum(s['status'] == 'SKIPPED' for s in stages)],
        ]),
        'PR-AUC is an area under the precision–recall curve; 0.12349 is not 12.349% accuracy. The run used only two solver iterations, and convergence was not established. There is no recorded test-prevalence baseline or complete operational evaluation against which to judge the score.',
        'The fitting timer covers `pipeline.fit(train)`, including imputation fitting and logistic-regression fitting. The pipeline timer also covers setup, data actions, model saving, evaluation, score writing, coefficient export, and the final count up to the metric timestamp. The difference between total and fit time is not a separately isolated scoring measurement.',
        table(['Execution timestamp / duration', 'Recorded or derived value'], [
            ['Wrapper start, UTC', run_start.isoformat()],
            ['Wrapper start, Eastern', run_start.astimezone(est).isoformat()],
            ['Wrapper end, UTC', run_end.isoformat()],
            ['Wrapper end, Eastern', run_end.astimezone(est).isoformat()],
            ['Wrapper elapsed, derived', f'{wrapper_seconds:.6f} s'],
        ]),
        'Wrapper elapsed includes Docker/process overhead, shutdown, and a bounded hold for collecting the live Spark UI. That hold occurs after the pipeline metric was recorded and is not included in `total_seconds`. API snapshots were collected while the driver remained alive, so their application `completed` field can still be false. The process receipt records exit 0 and the event log contains the application-end event.',
        'Primary sources: ' + link('evidence/debug/smoke_outputs/median/baseline_metrics.json', 'metrics') + ', ' + link('evidence/debug/smoke-run.json', 'execution receipt') + ', ' + link('evidence/debug/baseline-smoke.log', 'raw log') + ', ' + link('evidence/debug/run-summary.json', 'stage summary') + '.',
        '## 7. Spark runtime evidence',
        '### Longest stages',
        '![Five longest completed stages](evidence/debug/figures/stage_durations.png)',
        table(['Stage', 'Operation', 'Wall time (s)', 'Tasks', 'Sum of task executor time (s)', 'Shuffle read (MiB)', 'Disk spill (MiB)'], [
            [s['stageId'], '`' + s['name'].replace('/workspace/src/', '') + '`', f'{stage_seconds(s):.3f}', s['numTasks'], f'{s["executorRunTime"] / 1000:.3f}', mib(s['shuffleReadBytes']), mib(s['diskBytesSpilled'])]
            for s in ranked[:5]
        ]),
        'Stage wall time is completion minus submission. Summed task executor time accumulates time across tasks and can exceed wall time because tasks run concurrently. These timings are not independent trials and should not be added together to reconstruct total application time.',
        'The longest completed stage is 50, at 390.887 seconds. Its action was triggered by `BinaryClassificationEvaluator`, but Spark is lazy: the stage can also execute pending upstream transformations and materialize cached scored rows. Its name does not prove that PR-AUC arithmetic alone consumed that time. The measured pipeline includes a per-node label window; it does not include the proposed one-hour rolling features.',
        '### Task durations reconstructed from the original event log',
        table(['Stage', 'Tasks', 'Min wall (s)', 'Median wall (s)', '95th percentile wall (s)', 'Max wall (s)', 'Tasks reading nonzero shuffle bytes'], [
            [stage_id, s['task_count'], f'{s["min_wall_seconds"]:.3f}', f'{s["median_wall_seconds"]:.3f}', f'{s["p95_wall_seconds"]:.3f}', f'{s["max_wall_seconds"]:.3f}', s['tasks_with_nonzero_shuffle_read']]
            for stage_id, s in sorted(task_statistics.items(), key=lambda x: int(x[0]))
        ]),
        'These are task finish-minus-launch wall durations, including more than executor run time. Quantiles use linear interpolation between sorted observations. They therefore differ from the Spark stage UI summary row named Duration, which uses executor run time. Task counts, executor-time totals, and shuffle-byte totals were checked against the saved stage counters.',
        'The distribution describes this two-node slice. It does not by itself prove key skew in the full dataset or establish the cause of every long task. A stage with 200 tasks on two task threads is a reason to test partition settings, not evidence that a particular new setting is faster.',
        '### Cache and warning observations',
        table(['Cached RDD in mid-run snapshot', 'Storage', 'Cached partitions', 'Memory bytes', 'Disk bytes'], [
            [s['id'], s['storageLevel'], f'{s["numCachedPartitions"]}/{s["numPartitions"]}', s['memoryUsed'], f'{s["diskUsed"]:,}'] for s in storage
        ]),
        'The scored-test DataFrame was already cached on disk. A claim that the baseline has no caching would be incorrect. The raw log also records insufficient memory for training block `rdd_97_1` and a fallback to disk after 177.4 MiB had been computed. It reports unavailable native Hadoop/BLAS implementations, truncated plan string representations, and large task binaries. These warnings did not prevent completion, and their individual runtime effects were not isolated.',
        'Sources: ' + link('evidence/debug/stages.json', 'all stage counters') + ', ' + link('evidence/debug/jobs.json', 'all jobs') + ', ' + link('evidence/debug/live-storage.json', 'mid-run cache snapshot') + ', ' + link('evidence/debug/writeup_statistics.json', 'derived task statistics') + '.',
        '## 8. Physical plans and screenshots',
        'The retained formatted plans include scan, project, filter, exchange, sort, window, and aggregate operators. Static and adaptive-update captures are kept separately. Runtime warnings indicate that some plan string representations were truncated; the captures are retained as produced.',
    ]

    plan_rows = []
    for execution_id, info in sorted(plans.items(), key=lambda x: int(x[0])):
        captures = sorted((DEBUG / 'plans').glob(f'{int(execution_id):04d}*.txt'))
        plan_links = ', '.join(link(p.relative_to(ROOT).as_posix(), p.stem) for p in captures)
        duration = (info['ended_at_epoch_ms'] - info['started_at_epoch_ms']) / 1000
        plan_rows.append([execution_id, '`' + info['description'].replace('/workspace/src/', '') + '`', f'{duration:.3f}', plan_links])
    parts += [
        table(['SQL execution', 'Description', 'Execution wall time (s)', 'Plan captures'], plan_rows),
        'SQL execution durations are action-level spans, not independent additions to stage or pipeline durations. Spark ML also uses RDD operations, so these eight SQL entries do not enumerate every unit of model or evaluator work.',
        table(['Screenshot', 'What it actually shows'], [
            [link('evidence/debug/output/playwright/jobs.png', 'Jobs overview'), 'The captured application jobs'],
            [link('evidence/debug/output/playwright/stages.png', 'Stages overview'), 'All completed and skipped stages, including actual longest stage 50'],
            [link('evidence/debug/output/playwright/stage-76.png', 'Stage 76 detail'), 'A later one-task count stage; not the longest stage'],
        ]),
        f'The capture script initially mishandled Spark timestamps ending in `GMT` and selected stage {capture["captured_detail_stage"]} for its detail screenshot. The files and manifest were relabeled after review, and the parser was corrected. There is no dedicated detail screenshot for stage 50. The stages overview, stage counters, and event log provide its measured duration. No measurement was rerun to obtain screenshots. See the ' + link('evidence/debug/output/playwright/capture-manifest.json', 'capture manifest') + '.',
        '## 9. Exported model coefficients',
        'The following is the entire exported top-30 coefficient table, ordered by absolute coefficient as in the original CSV. It is not the full vector of 784 fitted coefficients. All 30 exported entries are missingness indicators in this run. Coefficient magnitude depends on feature units and correlated inputs; this table is an inspection aid, not causal attribution or a validated feature-stability analysis.',
        table(['Feature', 'Coefficient'], [[row['feature'], row['coefficient']] for row in weights]),
        'Source: ' + link('evidence/debug/smoke_outputs/median/top_feature_weights.csv', 'coefficient CSV') + '. The fitted pipeline is stored locally under `evidence/debug/smoke_outputs/median/model/`; trained-model files are not published in Git.',
        '## 10. Earlier presentation result: retained as an unverified historical claim',
        table(['Quantity', 'Claim in Phase 2 slides / speaker notes'], [
            ['Input', '15 files from rack 37'],
            ['Sensor features', '416'],
            ['Held-out test records', '185,955'],
            ['Test PR-AUC', '0.412'],
            ['Runtime', '2,795 s in speaker notes; about 47 minutes on the slide'],
        ]),
        'The claim is in slide 4 and its speaker notes in ' + link('presentation/deliverables/M100_Phase2_Implementation_Update.pptx', 'the Phase 2 implementation update') + '. The referenced original `outputs/median/baseline_metrics.json` and matching execution evidence are not present in this checkout. The local two-file run is a separate run with a different workload and two solver iterations. Do not combine the two scores as a model improvement result or divide their runtimes to claim a system speedup.',
        '## 11. Readiness and maintenance checks',
        table(['Check', 'Recorded result', 'Meaning'], [
            ['Spark readiness', f"{readiness['rows']:,} synthetic integers; sum {readiness['sum']:,}; status {readiness['status']}", 'Confirms the environment executes a small Spark job; not anomaly-model evidence'],
            ['Original launcher syntax', 'PowerShell parsing and Linux Bash syntax passed after LF correction', 'Historical setup checks; those redundant launchers were later removed'],
            ['December 2 Python syntax', 'experiment_results.py, run_baseline.py, show_baseline_demo.py compiled', 'Reporting-code validation'],
            ['December 2 Docker CLI import', 'run_baseline.py --help exited successfully inside Spark image', 'No fitting or data experiment was performed'],
            ['Saved-result display', 'Summary-only mode displayed existing metrics without Spark', 'Reads the completed diagnostic run'],
            ['History append', 'Two temporary records preserved earlier content and used distinct IDs', 'Verification records were deleted; they are not model experiments'],
        ]),
        'The readiness source is ' + link('evidence/debug/environment_check.json', 'environment_check.json') + ' with its ' + link('evidence/debug/environment-check.log', 'raw log') + '. Maintenance checks are recorded in ' + link('evidence/debug/assistance-log.json', 'the assistance log') + '.',
        'The `.sh` and `.ps1` launchers and their unused shell-only Git attributes were removed. Direct Docker commands remain in ' + link('README.md', 'README.md') + '. The December 2 changes added readable summaries and completion-only history in ' + link('src/experiment_results.py', 'experiment_results.py') + '; they did not change fitting or scoring mathematics.',
        'Future successful runs append `experiment_runs.jsonl` under their chosen output root. The December 1 run predates this logger, so its original receipt and metrics remain the authoritative record. No historical experiment entry was fabricated. Failed attempts are not captured by this completion-only logger. Model and score artifacts still overwrite when the same output directory is reused.',
        '## 12. What has not been measured',
        table(['Approved comparison / deliverable', 'Current evidence'], [
            ['Median imputation versus row dropping', 'Only the median two-file diagnostic is verified; no matched drop run'],
            ['Single-interval versus one-hour rolling features', 'Rolling features not implemented; no comparison'],
            ['Logistic regression versus boosted trees', 'Only logistic regression is implemented and verified here'],
            ['Held-out nodes', 'No deliberate node holdout protocol or result'],
            ['Performance by later month', 'Scores are partitioned by year/month; monthly metrics are not recorded'],
            ['Threshold tuning and calibration', 'Validation data unused; fixed threshold 0.5'],
            ['Recall, precision, false alerts per node-day', 'Not recorded for the held-out test period'],
            ['Lead time and anomaly-onset evaluation', 'Not recorded; next-status target includes ongoing anomalies'],
            ['Abstention decisions', 'Not implemented; existing decisions are alert or monitor'],
            ['Cleaned-data persistence and file compaction', 'Planned; current saved persistent outputs are the model and scores'],
            ['Separate training and prediction commands', 'Not implemented'],
            ['Baseline versus optimized runtime', 'No optimized trial'],
            ['Baseline versus optimized output equivalence', 'Not checked'],
        ]),
        'A controlled system comparison must keep input files, target definition, features, cleaning, split boundaries, weights, model settings, hardware, and logical output fixed. Matching timed boundaries should include any cache construction and required output writes. Record plans and counters and check row keys, labels, and prediction differences before treating timings as comparable. Changing data size or solver iterations creates a different workload. At present there is no optimized runtime, so no speedup value can be calculated from this evidence.',
        'Partition tuning and reuse of expensive intermediate data are candidate experiments suggested by the trace. They remain hypotheses. More persistence also consumes resources; the existing disk cache and memory warnings are reasons to measure the tradeoff rather than claim a benefit in advance.',
        '## 13. Files, tools, and how to inspect the results',
        table(['Tool / component', 'Use in this work'], [
            ['Python / PySpark', 'Data preparation, labels, chronological splits, and pipeline orchestration'],
            ['Spark ML', 'Median imputation, feature-vector assembly, class-weighted logistic regression, and PR-AUC evaluation'],
            ['Docker / Compose', 'Pinned Spark environment with workspace mounted at /workspace'],
            ['Parquet', 'Node inputs and saved test-score tables'],
            ['Spark UI, REST snapshots, event log', 'Jobs, stages, plans, task timings, cache and spill evidence'],
            ['Chrome CDP / Playwright; raw CDP fallback', 'Authenticated course-source reads and screenshots in the existing Chrome session'],
            ['Python standard library', 'Receipts, JSON/JSONL records, coefficient CSV, evidence extraction, and summary display'],
            ['Matplotlib', 'The stage-duration chart in this writeup, derived from existing counters'],
            ['Git', 'Repository source and change tracking'],
        ]),
        'To display the saved diagnostic metrics from the repository directory, without Spark or retraining:',
        '```bash\npython src/show_baseline_demo.py --output evidence/debug/smoke_outputs/median --summary-only\n```',
        'The historical command below is reproduced from the execution receipt. It was run before the reporting-only source changes. It invokes an observer wrapper that holds the UI after measurement; it is retained for provenance, not presented as a fresh execution:',
        '```text\n' + shlex.join(receipt['command']) + '\n```',
        'The diagnostic model directory contains 24 files totaling 148,602 bytes, and its score directory contains 22 files totaling 508,293 bytes, including filesystem metadata and success markers. These are saved-artifact sizes, not source sizes or Spark input-byte metrics.',
        table(['Artifact', 'Contents'], [
            [link('evidence/debug/smoke-run.json'), 'Original command, UTC process timestamps, exit status'],
            [link('evidence/debug/smoke_outputs/median/baseline_metrics.json'), 'Original model metrics and split boundaries'],
            ['`evidence/debug/smoke_outputs/median/model/` (local only)', 'Fitted Spark ML pipeline; not published'],
            ['`evidence/debug/smoke_outputs/median/baseline_scores/` (local only)', 'Partitioned held-out score rows; not published'],
            [link('evidence/debug/smoke_outputs/median/top_feature_weights.csv'), 'Exported top-30 coefficients'],
            [link('evidence/debug/baseline-smoke.log'), 'Original stdout/stderr'],
            [link('evidence/debug/applications.json'), 'Application snapshot during UI hold'],
            [link('evidence/debug/jobs.json'), '41 successful jobs'],
            [link('evidence/debug/stages.json'), '43 completed and 34 skipped stage records'],
            [link('evidence/debug/executors.json'), 'Executor counters'],
            [link('evidence/debug/sql.json'), 'SQL execution snapshot'],
            [link('evidence/debug/plan-index.json'), 'SQL execution / stage associations'],
            [link('evidence/debug/plans/'), '8 static and 18 adaptive-update plan captures'],
            [link('evidence/debug/events/local-1796108371672'), 'Original completed Spark JSON event log'],
            [link('evidence/debug/run-summary.json'), 'Verified runtime and longest-stage index'],
            [link('evidence/debug/live-storage.json'), 'Mid-run cache snapshot'],
            [link('evidence/debug/live-stages.json'), 'Intermediate stage snapshot; superseded by final stages.json'],
            [link('evidence/debug/stage-76-task-summary.json'), 'REST task summary for stage 76, not stage 50'],
            [link('evidence/debug/stage-76-tasks.json'), 'REST task rows for stage 76'],
            [link('evidence/debug/output/playwright/capture-manifest.json'), 'Screenshot identity, capture time, and corrected selection issue'],
            [link('evidence/debug/source-receipt.json'), 'Archive checksum and extracted file inventory'],
            [link('evidence/debug/compose-config.json'), 'Resolved Compose configuration'],
            [link('evidence/debug/writeup_statistics.json'), 'Derived sizes, class balance, wrapper duration, and task quantiles'],
            [link('evidence/tools/compile_writeup.py'), 'Compiler for this evidence-based writeup'],
        ]),
        'Selected experiment evidence is published alongside this file, including the referenced metrics, counters, plans, event log, chart, screenshots, and compiler. The raw dataset, fitted model, score Parquet tables, and private course documents remain local. Other generated artifacts remain ignored by Git; publishing this selected snapshot does not enable automatic publication of future experiment outputs.',
        '## Appendix A. All completed stages',
        'All attempts listed below are completed attempts from the saved REST snapshot. MiB means 1,048,576 bytes. The source JSON retains further counters and timestamps.',
        table(['Stage', 'Operation', 'Tasks', 'Wall (s)', 'Shuffle read (MiB)', 'Disk spill (MiB)'], [
            [s['stageId'], '`' + s['name'].replace('/workspace/src/', '') + '`', s['numTasks'], f'{stage_seconds(s):.3f}', mib(s['shuffleReadBytes']), mib(s['diskBytesSpilled'])]
            for s in sorted(complete, key=lambda s: s['stageId'])
        ]),
        'Skipped stage IDs: ' + ', '.join(str(s['stageId']) for s in sorted(stages, key=lambda s: s['stageId']) if s['status'] == 'SKIPPED') + '. Skipped stages are not extra timed completions. Their presence alone does not establish cross-trial caching or stage reuse; there was only one verified real-data trial here.',
        '## Appendix B. All downloaded rack-37 node files',
        table(['Parquet file', 'Bytes', 'Selected for diagnostic'], [
            [x['name'], f'{x["bytes"]:,}', 'Yes' if x in selected else 'No'] for x in source['parquet_files']
        ]),
        '## Appendix C. Original metric record',
        '```json\n' + json.dumps(metrics, indent=2) + '\n```',
        '## Assistance and provenance',
        'OpenAI Codex assisted with collecting instructions, setup/debugging, running the existing diagnostic baseline, extracting evidence, reporting-code cleanup, and compiling this document from saved artifacts. This compilation is AI-assisted and is not represented as independently student-authored analysis. The student authors remain responsible for reviewing the evidence and any course submission requirements. No new training, optimized trial, or coursework submission occurred while compiling this file. The ' + link('evidence/debug/assistance-log.json', 'assistance log') + ' records the earlier work and maintenance checks.',
    ]
    body = BEGIN + '\n\n' + '\n\n'.join(parts) + '\n\n' + END + '\n'
    target = ROOT / 'WRITEUP.md'
    previous = target.read_text(encoding='utf-8') if target.exists() else ''
    if BEGIN in previous and END in previous:
        before, _, rest = previous.partition(BEGIN)
        _, _, after = rest.partition(END)
        text = before + body.rstrip('\n') + after
    elif previous.strip():
        text = previous.rstrip() + '\n\n' + body
    else:
        text = body
    target.write_text(text, encoding='utf-8')
    print(f'Wrote {target.name}: {len(text.splitlines())} lines; {len(complete)} completed stages; {len(weights)} exported coefficients.')
    print(json.dumps(task_statistics, indent=2))


if __name__ == '__main__':
    main()
