# M100: Node Risk and System Experiments

Sujay Jayakumar and Yi Hung Lim · December 2, 2026 · Option B

## Scope and method

Predict Nagios anomaly status **exactly 15 minutes ahead** from node telemetry; 0 is normal, 1/2 anomalous, unknown/missing targets and other time gaps are excluded. These are operational alerts, not confirmed hardware failures. [M100](https://doi.org/10.5281/zenodo.7541722) provides rack archives with per-node Parquet files and 15-minute summaries (CC BY 4.0).

The measured slice is **32 nodes, racks 17/37, 945,660,812 raw Parquet bytes**, 16 predeclared power/temperature/fan channels: 2,704,347 valid-time rows → 2,413,869 eligible examples; 290,478 excluded; no duplicate node/timestamps. It exceeds 10% of this host's 8.36 GB RAM; the full 24.8 GB source was not processed. Dates span May 2020–September 2022. Frozen target-time boundaries: training before **2022-01-10 19:39 UTC**, validation before **2022-05-21 08:42 UTC**, then test. Seven systematically selected nodes are held out entirely; 25 nodes supply training/validation. Test: **309,975 seen-node rows (3,207 positives)** and **86,793 held-out rows (686 positives)**.

Python/PySpark builds causal per-node windows and partitioned Parquet → `train_model.py` fits and saves preprocessing, model, calibration and policy → `score_model.py` / `replay_stream.py` load that bundle. Scoring never fits. Medians, class weights and features use training only; unweighted logit calibration and threshold selection use seen-node validation only. Alert threshold maximizes validation F1 over a frozen grid subject to ≤0.5 false alerts per observed node-day; monitor is half that threshold, with abstain between. This band is a review heuristic. Calibration and policy share validation, so validation quality is optimistic; test remains untouched.

## Q1–Q2: Cleaning, history and nonlinear model

All paired entries below are **seen / held-out** test nodes. PR-AUC uses Spark's 1,000-bin evaluator; recall counts every eligible positive, including unscored drop rows. False-alert rate counts repeated alerts per eligible node/date. LR is capped at 20 iterations (L2=0.01); GBT at eight depth-three trees. Fit, total training/calibration and scoring times below are separate from the controlled system benchmarks.

| Variant | PR-AUC | Recall | False alerts/day | Coverage | Fit/train/score s | Alert ≥ |
| --- | --- | --- | --- | --- | --- | --- |
| LR current + median | 0.438 / 0.524 | 0.352 / 0.520 | 0.0009 / 0.0011 | 1.000 / 1.000 | 30.0 / 78.0 / 27.6 | 0.02 |
| LR current + drop | 0.040 / 0.018 | 0.000 / 0.000 | 0.0000 / 0.0000 | 0.985 / 0.981 | 14.5 / 49.3 / 22.7 | 1 |
| LR rolling + median | 0.442 / 0.572 | 0.390 / 0.569 | 0.0076 / 0.0098 | 1.000 / 1.000 | 141.5 / 243.6 / 39.2 | 0.02 |
| GBT current + median | 0.272 / 0.540 | 0.000 / 0.000 | 0.0000 / 0.0000 | 1.000 / 1.000 | 52.3 / 112.5 / 24.0 | 1 |

![Cleaning and model comparison](results/study/figures/quality.png)

**Cleaning:** drop retains 60.0% / 48.0% of eligible positives, despite ~98% row coverage. On the **same 390,464 complete-case test keys**, median PR-AUC=0.035, drop=0.033: similar ranking. The whole-population difference largely concerns coverage and missingness signal. **History:** trailing inclusive one-hour mean/range/slope adds 48 features to 16 current readings, plus missing flags; slope is current minus oldest observed value per elapsed hour. Rolling LR improves PR-AUC/recall at higher fit cost and false-alert rate. **Tree:** the fixed shallow GBT is mixed. Drop and GBT choose threshold 1, yielding no alerts under this grid/budget; test results were not used to retune them.

<!-- PAGE -->
## Q3: Stability and calibration

![Time and feature stability](results/study/figures/stability.png)

| Test month | Current PR* | Current recall | Rolling PR* | Rolling recall | Positives |
| --- | --- | --- | --- | --- | --- |
| 2022-05 | NA / 0.000 | NA / 0.000 | NA / 0.000 | NA / 0.000 | 0 / 1 |
| 2022-06 | 0.053 / 0.009 | 0.000 / 0.000 | 0.052 / 0.008 | 0.000 / 0.000 | 422 / 42 |
| 2022-07 | 0.618 / 0.628 | 0.507 / 0.561 | 0.660 / 0.674 | 0.557 / 0.613 | 2219 / 636 |
| 2022-08 | 0.053 / NA | 0.009 / NA | 0.051 / NA | 0.016 / NA | 434 / 0 |
| 2022-09 | 0.025 / 0.000 | 0.008 / 0.000 | 0.081 / 0.000 | 0.061 / 0.000 | 132 / 7 |

*Monthly PR-AUC is a fixed 10,000-score-bin approximation. Pairs remain seen / held-out; NA means no positives and an undefined metric. Small positive counts make estimates fragile; later-month recall is not stable. Seven held-out nodes form one deterministic split, not node cross-validation.*

Sensor effects sum absolute coefficient × observed training SD, including missing flags. Four extra fits use **training-only** node halves or early/late time halves; agreement compares each with the full current-median fit. This is a rank inspection proxy, not causal importance.

| Training comparison | Top-5 Jaccard | Spearman |
| --- | --- | --- |
| node half a | 0.667 | 0.765 |
| node half b | 0.429 | 0.615 |
| early training | 0.667 | 0.582 |
| late training | 0.667 | 0.638 |
| drop vs median | 0.667 | 0.882 |

Training-subset top-five overlap ranges from 0.43 to 0.67: partial stability. The largest full-fit scaled associations are GPU-0 core temperature, CPU-0 memory power and DIMM-8 temperature.

| Variant | Raw Brier | Calibrated Brier | ECE, 10 bins | Abstain fraction |
| --- | --- | --- | --- | --- |
| LR current + median | 0.1365 / 0.1550 | 0.0099 / 0.0075 | 0.0052 / 0.0024 | 0.028 / 0.042 |
| LR current + drop | 0.1442 / 0.1639 | 0.0062 / 0.0038 | 0.0014 / 0.0014 | 0.000 / 0.000 |
| LR rolling + median | 0.1268 / 0.1417 | 0.0095 / 0.0071 | 0.0048 / 0.0021 | 0.084 / 0.104 |
| GBT current + median | 0.1255 / 0.1431 | 0.0102 / 0.0078 | 0.0050 / 0.0024 | 0.000 / 0.000 |

Calibration reduces weighted-model probability error on this test slice; drift remains. Current-median onset recall is 0.229 / 0.318. Detected normal→anomaly transitions have a 15-minute lead **by target construction**, not a measured variable hardware-failure warning horizon. Complete curves, coefficients, validation candidates, cohort counts and all four model result records are in [results/study](results/study).

<!-- PAGE -->
## Controlled PySpark/Parquet and streaming comparisons

Same saved current-median model, calibrated policy, corpus, output population and Spark settings throughout; model fingerprints are checked. Spark 3.5.3 / Java 11 / Python 3.8 in Docker; `local[2]`, 2 GB driver, eight SQL shuffle partitions, UTC. AQE is on for batch; Spark disables it inside streaming queries. Docker has 3.99 GB RAM and eight available CPUs. Each timed trial gets a fresh Spark process; jobs run sequentially in **baseline–optimized–optimized–baseline** order. OS filesystem caches were not flushed. Two repetitions per main profile describe these runs, not statistical significance.

**Batch baseline:** 128 unpartitioned, mixed-month Parquet shards; repeated read/score lineage across evaluation actions and score writing. **Optimized:** year/month partition pruning and 29 compacted files, plus `DISK_ONLY` persistence of the narrow score table reused by those actions. Cache construction is timed. A single layout-only trial keeps recomputation as an exploratory ablation. Timers include prepared-data read, fixed-model transform, evaluation and Parquet output; common model loading and UI capture are excluded.

**Streaming baseline:** 64 pre-existing feature-ready Parquet files, one per trigger; **optimized:** eight files, up to eight per trigger. Both score with the fixed model and shuffle into node/day aggregates. `availableNow` drains the bounded input; fresh checkpoints and exact file reconciliation verify completion. Complete-mode snapshots publish immutable Parquet versions, then replace a local latest pointer. No watermark drops rows. File layout, microbatch size and snapshot cadence change together: this is a bounded throughput comparison, with fewer intermediate publications, not live-arrival latency or raw-sensor rolling-feature streaming.

| Trial | Input layout | Elapsed s | Nonempty batches |
| --- | --- | --- | --- |
| batch_b1 | baseline | 66.68 | — |
| batch_o1 | partitioned | 24.38 | — |
| batch_o2 | partitioned | 29.29 | — |
| batch_b2 | baseline | 62.32 | — |
| batch_layout_only | partitioned | 30.00 | — |
| stream_b1 | 64 files | 232.39 | 64 |
| stream_o1 | 8 files | 17.64 | 1 |
| stream_o2 | 8 files | 18.96 | 1 |
| stream_b2 | 64 files | 226.50 | 64 |

![Measured system timings](results/study/figures/systems.png)

**Measured median speedup:** batch **2.40×** (64.50→26.84s); bounded streaming **12.54×** (229.45→18.30s). These are independent comparisons, not model-training or batch-versus-stream speedups. All four batch candidates match the reference's 396,768 keys, labels and decisions, with score error ≤1e-10. Three streaming candidates match final daily counters and rounded-score hashes, with risk-sum error ≤1e-8; every replay consumes 396,768 records and every expected file.

<!-- PAGE -->
## Bottleneck, decisions and scaling

The proposal predicted node/time shuffle and spill. The earlier two-file diagnostic observed a 390.9 s window stage; its 392-channel workload differs from this study and supplies **no speedup denominator**. Current before/after counters below sum completed stages, including model-load/setup work in the process; they are diagnostic context, not query-only byte attribution. Exact plans, application identities, raw counters and logs are linked through [the evidence index](results/study/evidence_index.json).

| Run | Stages | Tasks | Input MB* | Shuffle read MB* | Spill MB | Slowest stage s |
| --- | --- | --- | --- | --- | --- | --- |
| batch_b1 | 35 | 133 | 499.9 | 20.1 | 0.0 | 15.26 |
| batch_o1 | 36 | 66 | 45.6 | 19.9 | 0.0 | 5.84 |
| stream_b1 | 149 | 598 | 24.3 | 8.2 | 0.0 | 3.75 |
| stream_o1 | 23 | 32 | 13.9 | 0.4 | 0.0 | 5.90 |

![Pipeline and shuffle boundaries](results/study/figures/pipeline.png)

Spark process input-byte counters fall from 499.9 to 45.6 MB and tasks from 133 to 66 in the first pair; the slowest histogram stage falls from 15.26 to 5.84 s. These counters include repeated/cache reads, not unique physical dataset bytes. Partition predicates and disk-backed `InMemoryTableScan` reuse support the scan/recomputation diagnosis; the layout-only trial suggests layout supplies most of this gain. These changes do not remove preparation's node/time sort. Decisions: 16 predeclared channels, saved preprocessing, container-local scratch, and versioned snapshots that retain the last complete report during refresh.

One-time feature preparation: **350.82s**. Common layout read/materialization: **76.04s**; baseline/partitioned construction: **146.39 / 120.38s**; streaming source sharding: **48.87 / 56.86s**. Layout verification is additional setup. Partition construction alone amortizes after about 3.2 repeated queries at observed median batch savings, excluding common preparation/model training. Full layout-build elapsed: **533.96s**. Do not hide these costs in a query-only claim.

At **10×**, first pressure is disk/cache capacity, file/task count and node-window shuffle; compact to useful file sizes, prune columns/months, and repartition by node for feature construction while measuring skew. At **100×**, a cluster/object store and durable sink become necessary; the retained complete-mode historical state and full snapshots grow without bound. A production stream needs event-time retention, an output mode that permits state eviction, and an appropriate transactional/idempotent sink. These are projections; no multi-node scaling was measured.

## Reproduce, demo and limits

`python tools/run_models.py` runs four training/scoring variants; `python tools/run_systems.py` builds layouts, runs controlled trials, checks equality/stability, and scores latest raw rows. The verified demo scored **32 nodes** in **32.24s**, all monitor decisions, without future labels or fitting. `python tools/show_results.py` displays saved results without Docker/training. [README](README.md) gives setup and separate commands. [Slides](presentation/deliverables/M100_Final.pptx) and [brief demo notes](presentation/NOTES.md) accompany this report. Four workflow tests and all full-data equality checks passed.

Limits: two convenience racks / 32 nodes / 16 channels; one held-out split; few anomalies in some months; coarse frozen policy grid; no live-arrival, fault-injection or distributed scaling claim. The raw replay features are prepared beforehand. No end-to-end production dashboard or Kafka broker is needed for this bounded demonstration. Earlier diagnostic details remain in [the historical appendix](results/legacy/diagnostic_writeup.md), explicitly outside the controlled comparison.

Tools: PySpark SQL/windows for preparation; Spark ML for persisted LR/GBT and calibration; Parquet/Snappy for storage; Structured Streaming/checkpoints for replay; Docker for pinned runtime; Chrome CDP for instructions and Spark UI evidence after timing; Python/Matplotlib/ReportLab for result tables, figures and PDF; PptxGenJS for editable slides. AI assisted code, experiments, documentation and presentation drafting; this disclosure does not imply course permission or independent student authorship. No coursework was submitted automatically.

References: [M100 data](https://doi.org/10.5281/zenodo.7541722); [Spark SQL tuning, v3.5.3](https://github.com/apache/spark/blob/v3.5.3/docs/sql-performance-tuning.md); [Structured Streaming, v3.5.3](https://github.com/apache/spark/blob/v3.5.3/docs/structured-streaming-programming-guide.md). Detailed machine-readable results, every trial time and source hashes accompany this writeup.
