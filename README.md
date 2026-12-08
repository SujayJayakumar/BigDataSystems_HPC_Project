# M100 node risk and PySpark systems study

Sujay Jayakumar and Yi Hung Lim · Big Data Systems, Option B

Predict the next **15-minute Nagios anomaly status** from HPC telemetry. Python/PySpark prepares causal features, trains models separately, and loads saved models for batch scoring or bounded Structured Streaming replay. The system comparison changes Parquet layout, score reuse and streaming batch size while keeping the trained logistic model fixed.

Start with the compact [writeup](WRITEUP.md) ([PDF](WRITEUP.pdf)), [updated presentation package](presentation/updated_2026/README.md) and [earlier editable PPTX](presentation/deliverables/M100_Final.pptx), and [demo notes](presentation/NOTES.md). Recorded metrics, all trial times, plots and correctness results are in [results/study](results/study). Display them without Spark or training:

```text
python tools/show_results.py
```

## Reproduce

Requires Docker Compose and host Python 3.10+. Run from this directory. The pinned image supplies Spark 3.5.3, Java 11, Python 3.8, NumPy and pandas. Allow several GB of disk; the measured configuration uses a 2 GB driver and two local task threads inside roughly 4 GB Docker memory.

```text
docker compose build spark
python scripts/download_m100.py --racks 17 37
python scripts/extract_dataset.py --racks 17 37
python tools/execute.py --name prepare --script prepare_data.py --evidence outputs/final/prepare/evidence
python tools/run_models.py
python tools/run_systems.py
```

Use fresh evidence/output directories for a new experiment. Preparation refuses an existing receipt. The study runners resume successful recorded cases and preserve failed attempts; they do not silently overwrite measured trials. For an entirely new study, move the old `outputs/final` and `results/study` aside first. Keep trials sequential. The optional UI observer connects to an existing Chrome CDP session on port 9222; metrics and logs remain valid if screenshots are unavailable.

Separate single-model commands, with distinct output folders:

```text
python tools/execute.py --name train --script train_model.py --evidence outputs/manual/train -- --output /workspace/outputs/manual/model --features current --cleaning median --model logistic
python tools/execute.py --name score --script score_model.py --evidence outputs/manual/score -- --model /workspace/outputs/manual/model --output /workspace/outputs/manual/test --execution optimized
python tools/execute.py --name latest --script score_model.py --evidence outputs/manual/latest -- --model /workspace/outputs/manual/model --output /workspace/outputs/manual/latest_scores --latest
```

`train_model.py` uses training and validation only. `score_model.py` loads preprocessing, model, calibrator and alert policy; it never trains. `--latest` uses the latest raw observations without future labels. For a separate replay, after layout construction:

```text
python tools/execute.py --name replay --script replay_stream.py --evidence outputs/manual/replay -- --model /workspace/outputs/manual/model --profile optimized --output /workspace/outputs/manual/replay_output
```

## Folders and tools

| Location | Purpose |
| --- | --- |
| `configs/study.json` | Frozen sensors, splits, model settings and policy grid |
| `src/m100/` | Shared I/O, causal features, model helpers, evaluation and Spark evidence |
| `src/prepare_data.py`, `train_model.py`, `score_model.py` | Separate preparation, fitting and prediction commands |
| `src/build_layouts.py`, `replay_stream.py`, `validate_results.py`, `check_stability.py` | Equivalent storage layouts, bounded stream, output checks and feature stability |
| `tools/` | Sequential experiment runners, Chrome CDP capture and report/result tools |
| `tests/` | Causality, exact target horizon, split isolation and scoring-without-fit checks |
| `data/` | Public source manifest; downloaded/processed data are local and ignored |
| `outputs/` | Local models, score Parquet, checkpoints, full logs and event logs; ignored |
| `results/study/` | Published experiment metrics, figures and evidence snapshot |
| `presentation/` | Editable slides, JavaScript source and brief speaker/demo notes |
| `evidence/debug/`, `results/legacy/` | Historical diagnostic record; excluded from new speedup calculations |

Spark SQL/windows prepare features; Spark ML fits LR/GBT and calibration; Snappy Parquet stores tables; Structured Streaming handles replay/checkpoints; Docker pins the runtime. All Spark application code is Python. Node/PptxGenJS is used only for slides and Chrome capture. No Kafka broker is required for the file-source replay.

The study processes 32 nodes and 16 predefined channels. Streaming consumes precomputed causal feature rows and measures bounded throughput. See the writeup for exact populations, costs, correctness tolerances and limitations. `src/run_baseline.py` and `show_baseline_demo.py` retain the older diagnostic workflow; use the separate commands above for the completed study.

Tests: `docker compose run --rm spark /opt/spark/bin/spark-submit --driver-memory 2g --master "local[2]" /workspace/tests/test_workflow.py`.

To rebuild the report, install `matplotlib` and `reportlab`, then run `python tools/build_report.py`. For editable slides, use Node 22+, run `npm ci` in `presentation/source`, then `node build_deck.cjs`. Rebuilding documents reads results without rerunning Spark. The deck's PDF was exported and visually checked in PowerPoint.

Data: Borghesi et al. (2023), [M100 anomaly-detection dataset](https://doi.org/10.5281/zenodo.7541722), CC BY 4.0. AI assistance is disclosed in [AI_USAGE.md](AI_USAGE.md). No coursework was submitted automatically.

