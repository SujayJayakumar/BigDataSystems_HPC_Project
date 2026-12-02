<!-- BEGIN RECORDED EXPERIMENT RESULTS -->

# M100 HPC Node Health Risk Application: Recorded Experiments

Compiled on December 2, 2026 from the repository artifacts listed below. This document separates verified measurements, derived summaries, readiness checks, and historical claims. No new training or performance trial was run to produce this writeup.

## 1. What the evidence currently supports

| Record | Status | Scope |
| --- | --- | --- |
| Spark readiness check | Passed | Synthetic range of 1,000 integers; environment validation only |
| Real-data diagnostic baseline | Verified locally; exit code 0 | Two rack-37 node files; median cleaning; two logistic-regression iterations |
| Earlier Phase 2 presentation result | Reported in slides; raw results unavailable locally | 15 files; 416 sensors; reported PR-AUC 0.412 |
| Baseline versus optimized system | Not completed | No measured optimized run, output-equivalence check, or speedup |
| December 2 cleanup and logging checks | Passed | Syntax, Docker CLI import, saved-metrics display, temporary history-append check |

The verified model run is a development check. It does not establish full-dataset accuracy, performance on unseen nodes, an improvement from optimization, or completion of the three approved research questions.

## 2. Application and measured pipeline

The application uses a node's sensor readings at time t to predict its next recorded Nagios status. Nagios 0 is normal; 1 or 2 is an anomaly; an unknown or missing next status is excluded. This is an operational label, not a confirmed hardware-fault diagnosis. A gap in recorded readings can make the prediction horizon longer than 15 minutes.

```mermaid
flowchart LR
    A["Two node Parquet files"] --> B["Per-node order and next-record labels"]
    B --> C["Chronological split"]
    C --> D["Fit median imputation, missing flags and logistic regression"]
    D --> E["Score later records"]
    E --> F["PR-AUC, saved model, scores and coefficients"]
```

The existing window orders each node and creates next-record targets. One-hour rolling means, ranges, and trends have not been implemented. Fitting and scoring still run together in `run_baseline.py`; a training-only / prediction-only separation is not implemented.

## 3. Dataset provenance and the actual input

The public M100 source is referenced by DOI [10.5281/zenodo.7541722](https://doi.org/10.5281/zenodo.7541722). The source manifest describes about 24.8 GB of archives. Locally, the verified download is rack `37.tar`: 435,834,880 bytes, containing 15 node Parquet files. Its verified MD5 is `357f8d854509b06b21333f9f71526761`.

The diagnostic selected the first two filenames in sorted order, totaling **58,638,724 bytes (58.639 MB)**. All 15 extracted files total 435,820,768 bytes. Archive size, extracted-data size, and the selected experimental input are different quantities; the archive and extracted copy are not two independent datasets.

| Selected node file | Bytes |
| --- | --- |
| 740.parquet | 27,965,251 |
| 741.parquet | 30,673,473 |

The recorded host memory was 8,362,713,088 bytes. The course's rough 10%-of-memory floor is therefore about 836.3 MB. The selected slice is about 0.70% of host memory; the available single rack is also below that floor. The full source is large enough, but it was not processed in this run.

Sources: [download/extraction receipt](../../evidence/debug/source-receipt.json), [official source manifest](../../data/source_manifest.json), [published experiment context](../../evidence/debug/project_context.json).

## 4. Execution environment and model configuration

| Setting | Value |
| --- | --- |
| Application ID | local-1796108371672 |
| Spark | 3.5.3 |
| Deployment | One Docker container; local Spark execution |
| Spark master | local[2] — two Spark task threads |
| Driver memory | 2g |
| Recorded Docker memory allocation | 3,990,482,944 bytes |
| Recorded Docker CPUs available | 8 |
| Pinned numerical dependencies | NumPy 1.24.4; pandas 1.5.3 |
| Cleaning | Training-median imputation plus one missingness flag per sensor |
| Imputer relative error | 0.01 |
| Model | Class-weighted Spark ML LogisticRegression |
| Regularization | regParam=0.01; elasticNetParam=0.0 (L2) |
| Maximum solver iterations for this run | 2 |
| Alert decision threshold | 0.5 |
| Score cache | DISK_ONLY |
| Score output partitioning | Target year and month |

The 8g driver request in the earlier launch commands exceeded this Docker allocation. Changing the request to 2g made the configuration suitable for this machine, but it is a setup correction with no measured before/after speedup. Docker exposes more CPUs than the two task threads selected for this run.

The run used 392 numeric sensor columns and 392 missingness flags, yielding 784 assembled model features. All 392 sensors had at least one nonmissing training value; none were excluded as entirely missing in training. Medians and class weights were learned from the training period.

## 5. Chronological split and label balance

The 70/15/15 division applies to elapsed target-time range, not guaranteed percentages of rows. The stored dataset times below do not include a timezone offset; they are reproduced as recorded, without converting them to Eastern time.

| Boundary | Recorded target time |
| --- | --- |
| Earliest target | 2020-05-11T17:45:00 |
| Training ends before | 2022-01-10T20:33:00 |
| Validation starts | 2022-01-10T20:33:00 |
| Validation ends before / testing starts | 2022-05-21T09:09:00 |
| Latest target | 2022-09-28T21:45:00 |

| Training class | Rows | Share | Derived class weight |
| --- | --- | --- | --- |
| Normal (0) | 95,509 | 98.472% | 0.507758 |
| Anomaly (1) | 1,482 | 1.528% | 32.723009 |

Training contains 96,991 rows. The weights above are calculated from the saved counts using the baseline formula `total_training_rows / (2 * class_rows)`. They are derived values, not additional measurements. The validation split is constructed but is not used for threshold tuning or model selection. Validation row count and test-class counts were not saved.

## 6. Verified model-run results

| Metric | Recorded result |
| --- | --- |
| Input node files | 2 |
| Sensor columns / usable sensors | 392 / 392 |
| Test rows scored | 24,794 |
| Test PR-AUC | 0.123489843442214 |
| Pipeline fitting time | 283.153343 s (about 4.72 min) |
| Pipeline elapsed time | 1201.417472 s (about 20.02 min) |
| Process exit code | 0 |
| Successful Spark jobs | 41 |
| Completed stages | 43 |
| Skipped stages | 34 |

PR-AUC is an area under the precision–recall curve; 0.12349 is not 12.349% accuracy. The run used only two solver iterations, and convergence was not established. There is no recorded test-prevalence baseline or complete operational evaluation against which to judge the score.

The fitting timer covers `pipeline.fit(train)`, including imputation fitting and logistic-regression fitting. The pipeline timer also covers setup, data actions, model saving, evaluation, score writing, coefficient export, and the final count up to the metric timestamp. The difference between total and fit time is not a separately isolated scoring measurement.

| Execution timestamp / duration | Recorded or derived value |
| --- | --- |
| Wrapper start, UTC | 2026-12-01T06:59:25.854816+00:00 |
| Wrapper start, Eastern | 2026-12-01T01:59:25.854816-05:00 |
| Wrapper end, UTC | 2026-12-01T07:20:55.451509+00:00 |
| Wrapper end, Eastern | 2026-12-01T02:20:55.451509-05:00 |
| Wrapper elapsed, derived | 1289.596693 s |

Wrapper elapsed includes Docker/process overhead, shutdown, and a bounded hold for collecting the live Spark UI. That hold occurs after the pipeline metric was recorded and is not included in `total_seconds`. API snapshots were collected while the driver remained alive, so their application `completed` field can still be false. The process receipt records exit 0 and the event log contains the application-end event.

Primary sources: [metrics](../../evidence/debug/smoke_outputs/median/baseline_metrics.json), [execution receipt](../../evidence/debug/smoke-run.json), [raw log](../../evidence/debug/baseline-smoke.log), [stage summary](../../evidence/debug/run-summary.json).

## 7. Spark runtime evidence

### Longest stages

![Five longest completed stages](../../evidence/debug/figures/stage_durations.png)

| Stage | Operation | Wall time (s) | Tasks | Sum of task executor time (s) | Shuffle read (MiB) | Disk spill (MiB) |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | `rdd at BinaryClassificationEvaluator.scala:131` | 390.887 | 200 | 752.317 | 166.859 | 14.992 |
| 56 | `combineByKey at BinaryClassificationMetrics.scala:191` | 191.559 | 200 | 380.708 | 0.363 | 0.000 |
| 27 | `treeAggregate at Summarizer.scala:233` | 60.842 | 2 | 114.180 | 166.859 | 14.992 |
| 21 | `approxQuantile at Imputer.scala:176` | 55.663 | 2 | 105.103 | 166.859 | 14.992 |
| 29 | `treeAggregate at RDDLossFunction.scala:61` | 55.553 | 2 | 95.359 | 166.859 | 14.992 |

Stage wall time is completion minus submission. Summed task executor time accumulates time across tasks and can exceed wall time because tasks run concurrently. These timings are not independent trials and should not be added together to reconstruct total application time.

The longest completed stage is 50, at 390.887 seconds. Its action was triggered by `BinaryClassificationEvaluator`, but Spark is lazy: the stage can also execute pending upstream transformations and materialize cached scored rows. Its name does not prove that PR-AUC arithmetic alone consumed that time. The measured pipeline includes a per-node label window; it does not include the proposed one-hour rolling features.

### Task durations reconstructed from the original event log

| Stage | Tasks | Min wall (s) | Median wall (s) | 95th percentile wall (s) | Max wall (s) | Tasks reading nonzero shuffle bytes |
| --- | --- | --- | --- | --- | --- | --- |
| 50 | 200 | 1.044 | 2.064 | 6.206 | 109.840 | 2 |
| 56 | 200 | 1.416 | 1.856 | 2.313 | 2.813 | 200 |

These are task finish-minus-launch wall durations, including more than executor run time. Quantiles use linear interpolation between sorted observations. They therefore differ from the Spark stage UI summary row named Duration, which uses executor run time. Task counts, executor-time totals, and shuffle-byte totals were checked against the saved stage counters.

The distribution describes this two-node slice. It does not by itself prove key skew in the full dataset or establish the cause of every long task. A stage with 200 tasks on two task threads is a reason to test partition settings, not evidence that a particular new setting is faster.

### Cache and warning observations

| Cached RDD in mid-run snapshot | Storage | Cached partitions | Memory bytes | Disk bytes |
| --- | --- | --- | --- | --- |
| 172 | Disk Serialized 1x Replicated | 200/200 | 0 | 82,431,008 |

The scored-test DataFrame was already cached on disk. A claim that the baseline has no caching would be incorrect. The raw log also records insufficient memory for training block `rdd_97_1` and a fallback to disk after 177.4 MiB had been computed. It reports unavailable native Hadoop/BLAS implementations, truncated plan string representations, and large task binaries. These warnings did not prevent completion, and their individual runtime effects were not isolated.

Sources: [all stage counters](../../evidence/debug/stages.json), [all jobs](../../evidence/debug/jobs.json), [mid-run cache snapshot](../../evidence/debug/live-storage.json), [derived task statistics](../../evidence/debug/writeup_statistics.json).

## 8. Physical plans and screenshots

The retained formatted plans include scan, project, filter, exchange, sort, window, and aggregate operators. Static and adaptive-update captures are kept separately. Runtime warnings indicate that some plan string representations were truncated; the captures are retained as produced.

| SQL execution | Description | Execution wall time (s) | Plan captures |
| --- | --- | --- | --- |
| 0 | `first at run_baseline.py:72` | 4.431 | [0000-adaptive-001](../../evidence/debug/plans/0000-adaptive-001.txt), [0000-adaptive-002](../../evidence/debug/plans/0000-adaptive-002.txt), [0000-adaptive-003](../../evidence/debug/plans/0000-adaptive-003.txt), [0000](../../evidence/debug/plans/0000.txt) |
| 1 | `collect at run_baseline.py:85` | 3.934 | [0001-adaptive-001](../../evidence/debug/plans/0001-adaptive-001.txt), [0001-adaptive-002](../../evidence/debug/plans/0001-adaptive-002.txt), [0001-adaptive-003](../../evidence/debug/plans/0001-adaptive-003.txt), [0001](../../evidence/debug/plans/0001.txt) |
| 2 | `first at run_baseline.py:88` | 36.473 | [0002-adaptive-001](../../evidence/debug/plans/0002-adaptive-001.txt), [0002-adaptive-002](../../evidence/debug/plans/0002-adaptive-002.txt), [0002-adaptive-003](../../evidence/debug/plans/0002-adaptive-003.txt), [0002](../../evidence/debug/plans/0002.txt) |
| 3 | `head at Imputer.scala:259` | 3.996 | [0003](../../evidence/debug/plans/0003.txt) |
| 4 | `parquet at Imputer.scala:310` | 3.185 | [0004-adaptive-001](../../evidence/debug/plans/0004-adaptive-001.txt), [0004-adaptive-002](../../evidence/debug/plans/0004-adaptive-002.txt), [0004](../../evidence/debug/plans/0004.txt) |
| 5 | `parquet at LogisticRegression.scala:1316` | 1.395 | [0005-adaptive-001](../../evidence/debug/plans/0005-adaptive-001.txt), [0005-adaptive-002](../../evidence/debug/plans/0005-adaptive-002.txt), [0005](../../evidence/debug/plans/0005.txt) |
| 6 | `parquet at <unknown>:0` | 18.018 | [0006-adaptive-001](../../evidence/debug/plans/0006-adaptive-001.txt), [0006-adaptive-002](../../evidence/debug/plans/0006-adaptive-002.txt), [0006](../../evidence/debug/plans/0006.txt) |
| 7 | `count at <unknown>:0` | 30.383 | [0007-adaptive-001](../../evidence/debug/plans/0007-adaptive-001.txt), [0007-adaptive-002](../../evidence/debug/plans/0007-adaptive-002.txt), [0007-adaptive-003](../../evidence/debug/plans/0007-adaptive-003.txt), [0007](../../evidence/debug/plans/0007.txt) |

SQL execution durations are action-level spans, not independent additions to stage or pipeline durations. Spark ML also uses RDD operations, so these eight SQL entries do not enumerate every unit of model or evaluator work.

| Screenshot | What it actually shows |
| --- | --- |
| [Jobs overview](../../evidence/debug/output/playwright/jobs.png) | The captured application jobs |
| [Stages overview](../../evidence/debug/output/playwright/stages.png) | All completed and skipped stages, including actual longest stage 50 |
| [Stage 76 detail](../../evidence/debug/output/playwright/stage-76.png) | A later one-task count stage; not the longest stage |

The capture script initially mishandled Spark timestamps ending in `GMT` and selected stage 76 for its detail screenshot. The files and manifest were relabeled after review, and the parser was corrected. There is no dedicated detail screenshot for stage 50. The stages overview, stage counters, and event log provide its measured duration. No measurement was rerun to obtain screenshots. See the [capture manifest](../../evidence/debug/output/playwright/capture-manifest.json).

## 9. Exported model coefficients

The following is the entire exported top-30 coefficient table, ordered by absolute coefficient as in the original CSV. It is not the full vector of 784 fitted coefficients. All 30 exported entries are missingness indicators in this run. Coefficient magnitude depends on feature units and correlated inputs; this table is an inspection aid, not causal attribution or a validated feature-stability analysis.

| Feature | Coefficient |
| --- | --- |
| missing:gpu1_mem_temp_avg | 0.029228361769992724 |
| missing:gpu1_mem_temp_std | 0.029228361769992724 |
| missing:gpu1_mem_temp_min | 0.029228361769992724 |
| missing:gpu1_mem_temp_max | 0.029228361769992724 |
| missing:gpu4_mem_temp_avg | 0.029223508089736464 |
| missing:gpu4_mem_temp_std | 0.029223508089736464 |
| missing:gpu4_mem_temp_min | 0.029223508089736464 |
| missing:gpu4_mem_temp_max | 0.029223508089736464 |
| missing:gpu3_mem_temp_avg | 0.029223080366860006 |
| missing:gpu3_mem_temp_std | 0.029223080366860006 |
| missing:gpu3_mem_temp_min | 0.029223080366860006 |
| missing:gpu3_mem_temp_max | 0.029223080366860006 |
| missing:dimm0_temp_avg | 0.02906471917102727 |
| missing:dimm0_temp_std | 0.02906471917102727 |
| missing:dimm0_temp_min | 0.02906471917102727 |
| missing:dimm0_temp_max | 0.02906471917102727 |
| missing:dimm10_temp_avg | 0.02906471917102727 |
| missing:dimm10_temp_std | 0.02906471917102727 |
| missing:dimm10_temp_min | 0.02906471917102727 |
| missing:dimm10_temp_max | 0.02906471917102727 |
| missing:dimm11_temp_avg | 0.02906471917102727 |
| missing:dimm11_temp_std | 0.02906471917102727 |
| missing:dimm11_temp_min | 0.02906471917102727 |
| missing:dimm11_temp_max | 0.02906471917102727 |
| missing:dimm12_temp_avg | 0.02906471917102727 |
| missing:dimm12_temp_std | 0.02906471917102727 |
| missing:dimm12_temp_min | 0.02906471917102727 |
| missing:dimm12_temp_max | 0.02906471917102727 |
| missing:dimm13_temp_avg | 0.02906471917102727 |
| missing:dimm13_temp_std | 0.02906471917102727 |

Source: [coefficient CSV](../../evidence/debug/smoke_outputs/median/top_feature_weights.csv). The fitted pipeline is stored locally under `evidence/debug/smoke_outputs/median/model/`; trained-model files are not published in Git.

## 10. Earlier presentation result: retained as an unverified historical claim

| Quantity | Claim in Phase 2 slides / speaker notes |
| --- | --- |
| Input | 15 files from rack 37 |
| Sensor features | 416 |
| Held-out test records | 185,955 |
| Test PR-AUC | 0.412 |
| Runtime | 2,795 s in speaker notes; about 47 minutes on the slide |

The claim is in slide 4 and its speaker notes in [the Phase 2 implementation update](../../presentation/deliverables/M100_Phase2_Implementation_Update.pptx). The referenced original `outputs/median/baseline_metrics.json` and matching execution evidence are not present in this checkout. The local two-file run is a separate run with a different workload and two solver iterations. Do not combine the two scores as a model improvement result or divide their runtimes to claim a system speedup.

## 11. Readiness and maintenance checks

| Check | Recorded result | Meaning |
| --- | --- | --- |
| Spark readiness | 1,000 synthetic integers; sum 499,500; status passed | Confirms the environment executes a small Spark job; not anomaly-model evidence |
| Original launcher syntax | PowerShell parsing and Linux Bash syntax passed after LF correction | Historical setup checks; those redundant launchers were later removed |
| December 2 Python syntax | experiment_results.py, run_baseline.py, show_baseline_demo.py compiled | Reporting-code validation |
| December 2 Docker CLI import | run_baseline.py --help exited successfully inside Spark image | No fitting or data experiment was performed |
| Saved-result display | Summary-only mode displayed existing metrics without Spark | Reads the completed diagnostic run |
| History append | Two temporary records preserved earlier content and used distinct IDs | Verification records were deleted; they are not model experiments |

The readiness source is [environment_check.json](../../evidence/debug/environment_check.json) with its [raw log](../../evidence/debug/environment-check.log). Maintenance checks are recorded in [the assistance log](../../evidence/debug/assistance-log.json).

The `.sh` and `.ps1` launchers and their unused shell-only Git attributes were removed. Direct Docker commands remain in [README.md](../../README.md). The December 2 changes added readable summaries and completion-only history in [experiment_results.py](../../src/experiment_results.py); they did not change fitting or scoring mathematics.

Future successful runs append `experiment_runs.jsonl` under their chosen output root. The December 1 run predates this logger, so its original receipt and metrics remain the authoritative record. No historical experiment entry was fabricated. Failed attempts are not captured by this completion-only logger. Model and score artifacts still overwrite when the same output directory is reused.

## 12. What has not been measured

| Approved comparison / deliverable | Current evidence |
| --- | --- |
| Median imputation versus row dropping | Only the median two-file diagnostic is verified; no matched drop run |
| Single-interval versus one-hour rolling features | Rolling features not implemented; no comparison |
| Logistic regression versus boosted trees | Only logistic regression is implemented and verified here |
| Held-out nodes | No deliberate node holdout protocol or result |
| Performance by later month | Scores are partitioned by year/month; monthly metrics are not recorded |
| Threshold tuning and calibration | Validation data unused; fixed threshold 0.5 |
| Recall, precision, false alerts per node-day | Not recorded for the held-out test period |
| Lead time and anomaly-onset evaluation | Not recorded; next-status target includes ongoing anomalies |
| Abstention decisions | Not implemented; existing decisions are alert or monitor |
| Cleaned-data persistence and file compaction | Planned; current saved persistent outputs are the model and scores |
| Separate training and prediction commands | Not implemented |
| Baseline versus optimized runtime | No optimized trial |
| Baseline versus optimized output equivalence | Not checked |

A controlled system comparison must keep input files, target definition, features, cleaning, split boundaries, weights, model settings, hardware, and logical output fixed. Matching timed boundaries should include any cache construction and required output writes. Record plans and counters and check row keys, labels, and prediction differences before treating timings as comparable. Changing data size or solver iterations creates a different workload. At present there is no optimized runtime, so no speedup value can be calculated from this evidence.

Partition tuning and reuse of expensive intermediate data are candidate experiments suggested by the trace. They remain hypotheses. More persistence also consumes resources; the existing disk cache and memory warnings are reasons to measure the tradeoff rather than claim a benefit in advance.

## 13. Files, tools, and how to inspect the results

| Tool / component | Use in this work |
| --- | --- |
| Python / PySpark | Data preparation, labels, chronological splits, and pipeline orchestration |
| Spark ML | Median imputation, feature-vector assembly, class-weighted logistic regression, and PR-AUC evaluation |
| Docker / Compose | Pinned Spark environment with workspace mounted at /workspace |
| Parquet | Node inputs and saved test-score tables |
| Spark UI, REST snapshots, event log | Jobs, stages, plans, task timings, cache and spill evidence |
| Chrome CDP / Playwright; raw CDP fallback | Authenticated course-source reads and screenshots in the existing Chrome session |
| Python standard library | Receipts, JSON/JSONL records, coefficient CSV, evidence extraction, and summary display |
| Matplotlib | The stage-duration chart in this writeup, derived from existing counters |
| Git | Repository source and change tracking |

To display the saved diagnostic metrics from the repository directory, without Spark or retraining:

```bash
python src/show_baseline_demo.py --output evidence/debug/smoke_outputs/median --summary-only
```

The historical command below is reproduced from the execution receipt. It was run before the reporting-only source changes. It invokes an observer wrapper that holds the UI after measurement; it is retained for provenance, not presented as a fresh execution:

```text
docker compose run --rm --service-ports spark /opt/spark/bin/spark-submit --driver-memory 2g --master 'local[2]' --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file:///workspace/evidence/debug/events /workspace/evidence/debug/observe_baseline.py --data /workspace/data/raw/parquet/rack_37 --max-files 2 --max-iter 2 --output /workspace/evidence/debug/smoke_outputs
```

The diagnostic model directory contains 24 files totaling 148,602 bytes, and its score directory contains 22 files totaling 508,293 bytes, including filesystem metadata and success markers. These are saved-artifact sizes, not source sizes or Spark input-byte metrics.

| Artifact | Contents |
| --- | --- |
| [evidence/debug/smoke-run.json](../../evidence/debug/smoke-run.json) | Original command, UTC process timestamps, exit status |
| [evidence/debug/smoke_outputs/median/baseline_metrics.json](../../evidence/debug/smoke_outputs/median/baseline_metrics.json) | Original model metrics and split boundaries |
| `evidence/debug/smoke_outputs/median/model/` (local only) | Fitted Spark ML pipeline; not published |
| `evidence/debug/smoke_outputs/median/baseline_scores/` (local only) | Partitioned held-out score rows; not published |
| [evidence/debug/smoke_outputs/median/top_feature_weights.csv](../../evidence/debug/smoke_outputs/median/top_feature_weights.csv) | Exported top-30 coefficients |
| [evidence/debug/baseline-smoke.log](../../evidence/debug/baseline-smoke.log) | Original stdout/stderr |
| [evidence/debug/applications.json](../../evidence/debug/applications.json) | Application snapshot during UI hold |
| [evidence/debug/jobs.json](../../evidence/debug/jobs.json) | 41 successful jobs |
| [evidence/debug/stages.json](../../evidence/debug/stages.json) | 43 completed and 34 skipped stage records |
| [evidence/debug/executors.json](../../evidence/debug/executors.json) | Executor counters |
| [evidence/debug/sql.json](../../evidence/debug/sql.json) | SQL execution snapshot |
| [evidence/debug/plan-index.json](../../evidence/debug/plan-index.json) | SQL execution / stage associations |
| [evidence/debug/plans/](../../evidence/debug/plans/) | 8 static and 18 adaptive-update plan captures |
| [evidence/debug/events/local-1796108371672](../../evidence/debug/events/local-1796108371672) | Original completed Spark JSON event log |
| [evidence/debug/run-summary.json](../../evidence/debug/run-summary.json) | Verified runtime and longest-stage index |
| [evidence/debug/live-storage.json](../../evidence/debug/live-storage.json) | Mid-run cache snapshot |
| [evidence/debug/live-stages.json](../../evidence/debug/live-stages.json) | Intermediate stage snapshot; superseded by final stages.json |
| [evidence/debug/stage-76-task-summary.json](../../evidence/debug/stage-76-task-summary.json) | REST task summary for stage 76, not stage 50 |
| [evidence/debug/stage-76-tasks.json](../../evidence/debug/stage-76-tasks.json) | REST task rows for stage 76 |
| [evidence/debug/output/playwright/capture-manifest.json](../../evidence/debug/output/playwright/capture-manifest.json) | Screenshot identity, capture time, and corrected selection issue |
| [evidence/debug/source-receipt.json](../../evidence/debug/source-receipt.json) | Archive checksum and extracted file inventory |
| [evidence/debug/compose-config.json](../../evidence/debug/compose-config.json) | Resolved Compose configuration |
| [evidence/debug/writeup_statistics.json](../../evidence/debug/writeup_statistics.json) | Derived sizes, class balance, wrapper duration, and task quantiles |
| [evidence/tools/compile_writeup.py](../../evidence/tools/compile_writeup.py) | Compiler for this evidence-based writeup |

Selected experiment evidence is published alongside this file, including the referenced metrics, counters, plans, event log, chart, screenshots, and compiler. The raw dataset, fitted model, score Parquet tables, and private course documents remain local. Other generated artifacts remain ignored by Git; publishing this selected snapshot does not enable automatic publication of future experiment outputs.

## Appendix A. All completed stages

All attempts listed below are completed attempts from the saved REST snapshot. MiB means 1,048,576 bytes. The source JSON retains further counters and timestamps.

| Stage | Operation | Tasks | Wall (s) | Shuffle read (MiB) | Disk spill (MiB) |
| --- | --- | --- | --- | --- | --- |
| 0 | `parquet at <unknown>:0` | 2 | 0.807 | 0.000 | 0.000 |
| 1 | `first at run_baseline.py:72` | 2 | 2.354 | 0.000 | 0.000 |
| 3 | `first at run_baseline.py:72` | 1 | 0.999 | 1.150 | 0.000 |
| 6 | `first at run_baseline.py:72` | 1 | 0.148 | 0.000 | 0.000 |
| 7 | `collect at run_baseline.py:85` | 2 | 1.446 | 0.000 | 0.000 |
| 9 | `collect at run_baseline.py:85` | 1 | 1.837 | 1.150 | 0.000 |
| 12 | `collect at run_baseline.py:85` | 1 | 0.065 | 0.000 | 0.000 |
| 13 | `first at run_baseline.py:88` | 2 | 12.300 | 0.000 | 0.000 |
| 15 | `first at run_baseline.py:88` | 2 | 22.178 | 166.859 | 14.992 |
| 18 | `first at run_baseline.py:88` | 1 | 1.361 | 0.000 | 0.000 |
| 19 | `approxQuantile at Imputer.scala:176` | 2 | 12.361 | 0.000 | 0.000 |
| 21 | `approxQuantile at Imputer.scala:176` | 2 | 55.663 | 166.859 | 14.992 |
| 22 | `head at Imputer.scala:259` | 1 | 0.754 | 0.000 | 0.000 |
| 23 | `head at Imputer.scala:259` | 1 | 3.002 | 0.000 | 0.000 |
| 24 | `rdd at Instrumentation.scala:62` | 2 | 13.435 | 0.000 | 0.000 |
| 25 | `rdd at LogisticRegression.scala:512` | 2 | 13.195 | 0.000 | 0.000 |
| 27 | `treeAggregate at Summarizer.scala:233` | 2 | 60.842 | 166.859 | 14.992 |
| 29 | `treeAggregate at RDDLossFunction.scala:61` | 2 | 55.553 | 166.859 | 14.992 |
| 31 | `treeAggregate at RDDLossFunction.scala:61` | 2 | 1.836 | 0.000 | 0.000 |
| 33 | `treeAggregate at RDDLossFunction.scala:61` | 2 | 1.306 | 0.000 | 0.000 |
| 35 | `treeAggregate at RDDLossFunction.scala:61` | 2 | 0.339 | 0.000 | 0.000 |
| 36 | `rdd at ClassificationSummary.scala:58` | 2 | 16.575 | 0.000 | 0.000 |
| 37 | `rdd at ClassificationSummary.scala:191` | 2 | 18.328 | 0.000 | 0.000 |
| 38 | `runJob at SparkHadoopWriter.scala:83` | 1 | 0.413 | 0.000 | 0.000 |
| 39 | `runJob at SparkHadoopWriter.scala:83` | 1 | 0.413 | 0.000 | 0.000 |
| 40 | `parquet at Imputer.scala:310` | 2 | 0.941 | 0.000 | 0.000 |
| 42 | `parquet at Imputer.scala:310` | 1 | 1.460 | 0.002 | 0.000 |
| 43 | `runJob at SparkHadoopWriter.scala:83` | 1 | 0.354 | 0.000 | 0.000 |
| 44 | `runJob at SparkHadoopWriter.scala:83` | 1 | 0.449 | 0.000 | 0.000 |
| 45 | `parquet at LogisticRegression.scala:1316` | 1 | 0.159 | 0.000 | 0.000 |
| 47 | `parquet at LogisticRegression.scala:1316` | 1 | 0.570 | 0.003 | 0.000 |
| 48 | `rdd at BinaryClassificationEvaluator.scala:131` | 2 | 17.490 | 0.000 | 0.000 |
| 50 | `rdd at BinaryClassificationEvaluator.scala:131` | 200 | 390.887 | 166.859 | 14.992 |
| 52 | `map at BinaryClassificationMetrics.scala:51` | 200 | 21.350 | 0.000 | 0.000 |
| 53 | `sortByKey at BinaryClassificationMetrics.scala:192` | 200 | 3.379 | 0.363 | 0.000 |
| 56 | `combineByKey at BinaryClassificationMetrics.scala:191` | 200 | 191.559 | 0.363 | 0.000 |
| 57 | `count at BinaryClassificationMetrics.scala:200` | 200 | 51.128 | 4.249 | 0.000 |
| 61 | `collect at BinaryClassificationMetrics.scala:240` | 200 | 55.104 | 4.249 | 0.000 |
| 65 | `first at BinaryClassificationMetrics.scala:138` | 1 | 0.904 | 0.024 | 0.000 |
| 69 | `collect at AreaUnderCurve.scala:44` | 200 | 50.270 | 4.225 | 0.000 |
| 71 | `parquet at <unknown>:0` | 200 | 15.351 | 0.000 | 0.000 |
| 73 | `count at <unknown>:0` | 200 | 27.371 | 0.000 | 0.000 |
| 76 | `count at <unknown>:0` | 1 | 1.783 | 0.011 | 0.000 |

Skipped stage IDs: 2, 4, 5, 8, 10, 11, 14, 16, 17, 20, 26, 28, 30, 32, 34, 41, 46, 49, 51, 54, 55, 58, 59, 60, 62, 63, 64, 66, 67, 68, 70, 72, 74, 75. Skipped stages are not extra timed completions. Their presence alone does not establish cross-trial caching or stage reuse; there was only one verified real-data trial here.

## Appendix B. All downloaded rack-37 node files

| Parquet file | Bytes | Selected for diagnostic |
| --- | --- | --- |
| 740.parquet | 27,965,251 | Yes |
| 741.parquet | 30,673,473 | Yes |
| 743.parquet | 28,181,123 | No |
| 744.parquet | 28,129,397 | No |
| 745.parquet | 28,516,276 | No |
| 746.parquet | 31,992,293 | No |
| 747.parquet | 28,152,653 | No |
| 750.parquet | 30,257,276 | No |
| 751.parquet | 29,266,322 | No |
| 752.parquet | 30,753,569 | No |
| 753.parquet | 28,620,622 | No |
| 755.parquet | 28,766,251 | No |
| 756.parquet | 27,045,807 | No |
| 757.parquet | 27,681,949 | No |
| 758.parquet | 29,818,506 | No |

## Appendix C. Original metric record

```json
{
  "input_files": 2,
  "sensor_feature_count": 392,
  "usable_feature_count": 392,
  "all_missing_in_train": [],
  "nagios_label_mapping": "next value 0 (OK) -> normal; 1 (WARNING) or 2 (CRITICAL) -> anomaly; 3 (UNKNOWN) and null excluded",
  "train_label_counts": {
    "0.0": 95509,
    "1.0": 1482
  },
  "target_time_min": "2020-05-11T17:45:00",
  "target_time_max": "2022-09-28T21:45:00",
  "train_end": "2022-01-10T20:33:00",
  "validation_end": "2022-05-21T09:09:00",
  "cleaning_strategy": "median",
  "model": "class-weighted Spark ML LogisticRegression; telemetry at t predicts next recorded interval",
  "test_pr_auc": 0.12348984344221357,
  "baseline_threshold": 0.5,
  "max_iterations": 2,
  "test_rows": 24794,
  "fit_seconds": 283.15334272384644,
  "total_seconds": 1201.4174716472626,
  "interpretation_note": "Nagios status is an operational label, not a confirmed hardware-fault cause."
}
```

## Assistance and provenance

OpenAI Codex assisted with collecting instructions, setup/debugging, running the existing diagnostic baseline, extracting evidence, reporting-code cleanup, and compiling this document from saved artifacts. This compilation is AI-assisted and is not represented as independently student-authored analysis. The student authors remain responsible for reviewing the evidence and any course submission requirements. No new training, optimized trial, or coursework submission occurred while compiling this file. The [assistance log](../../evidence/debug/assistance-log.json) records the earlier work and maintenance checks.

<!-- END RECORDED EXPERIMENT RESULTS -->
