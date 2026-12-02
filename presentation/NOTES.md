# Presentation and demo notes

Scheduled December 8, order 9. Target: 12 minutes including a 2-minute demo, then 3 minutes of questions.

1. **Problem (1 min):** next-interval operational status; 32 nodes, 16 channels; frozen chronological/node splits. Explain saved training → independent scoring.
2. **Cleaning (1 min):** positive coverage and matched complete-case comparison. Missing telemetry can carry signal; dropping serves a different population.
3. **Features/model (1 min):** rolling LR improves PR-AUC at higher compute cost; GBT is mixed. Show no-alert policies.
4. **Stability (1 min):** months and training subsets vary. Sensor ranks are associations; the 15-minute lead is fixed by the target.
5. **Batch system (1.5 min):** fixed model; constructed fragmented baseline → partitioned/compacted Parquet plus narrow disk-persisted scores. Include setup costs and output checks.
6. **Streaming (1.5 min):** bounded feature-ready file replay, 64 versus one main microbatch. Throughput includes fewer snapshots; it is not live latency.
7. **Decisions/scaling (1 min):** single-machine evidence; retained complete-mode state/full snapshots limit scale. Explain 10×/100× changes.
8. **Demo and close (2–3 min):** display results, show separate commands, inspect scored output/replay snapshot, then limits/questions.

## Demo

Open `WRITEUP.pdf`, the system figure, `results/study/correctness.json` and a repository terminal. Keep saved results as the fallback.

```text
python tools/show_results.py
```

This prints all model/system results without training. Show `outputs/final/models/lr_current_median/metadata.json`: training dates, saved policy and fingerprint. Then show `results/study/demo_metrics.json`; `parameters.output` identifies the demo folder and its `evidence/run.log` contains printed risk rows. Predictions use latest archived raw readings without future labels.

For a live rerun, choose a fresh directory and use the README's `--latest` command. It starts Spark and loads a saved model; allow roughly a minute and verify it beforehand. Local models/data are absent from Git: reproduce them first on a new machine.

Open an optimized replay's `latest.json`, follow its snapshot path, and show matching counters in `correctness.json`. Readers advance only after the version's `_SUCCESS` marker exists. Do not rerun the entire suite during the talk.

If asked: PR-AUC measures ranking under imbalance; recall includes excluded positives; false-alert rate counts repeated alerts per eligible node-day; no-alert policies are a limitation. AI assistance is disclosed in the repository and writeup.
