# Larger-corpus Spark query study (alternate)

This folder preserves a separate 226-node Spark SQL study. It is supplementary to the current main-branch model and systems study; its query timings and metrics are from a different workload and must not be merged into those comparisons.

## Input and questions

The input was 226 node-level Parquet files: 6,489,956,602 bytes (about 6.49 GB) and 19,014,739 raw rows. The data files and generated Parquet sinks are intentionally not committed. The analysis can be reproduced after placing the 226-file subset at /workspace/data/raw/parquet. The underlying M100 source is Zenodo record 7541722: https://doi.org/10.5281/zenodo.7541722. Add the published study-subset record link here when available.

- Q1: monthly rack-level row counts and missing/unknown Nagios status and ambient readings.
- Q2: hourly rack/node ambient averages and peaks.
- Q3: Q2 plus a per-node status and missingness profile, joined into hourly output.

Spark 3.5.3 ran in Docker local[*] with AQE disabled. The baseline used 200 shuffle partitions and no broadcast. The optimized run used 64 partitions and broadcast the 226-row node profile for Q3.

## Recorded results

| Query | Baseline | Optimized | Speedup | Elapsed reduction |
|---|---:|---:|---:|---:|
| Q1 | 60.859 s | 40.848 s | 1.49x | 32.9% |
| Q2 | 185.940 s | 79.414 s | 2.34x | 57.3% |
| Q3 | 395.825 s | 113.656 s | 3.48x | 71.3% |

A Q2 partition sweep measured 32 partitions at 97.762 s, 64 partitions at 74.693 s median over three runs (70.616–117.269 s), and 128 partitions at 146.631 s. A broadcast-only Q3 run had a 194.068 s median (2.04x over baseline). Output-equivalence checks found zero row mismatches. Separate sink compaction reduced 191 output files to 9, with zero bidirectional row differences; its 22.447 s is not included in the query timings.

Node volumes were nearly balanced (median 86,648 rows, maximum 86,651); there was no material high-volume-node skew or spill to claim as fixed. The attempted early-filter variant showed no pushed filters and was not retained as an optimization.

## Contents and limits

- src/ and scripts/: measured query runner, comparison/audit helpers, figure generation, and sink-compaction check.
- evidence/spark_study/: run records, physical plans, stage metrics, output checks, and 20 Spark History Server screenshots.
- evidence/phase4_figures/: three query figures, an architecture diagram, source tables, and compaction verification.

The separate small model prototype results from the earlier 15-file subset are not included in this branch package. Do not cite its accuracy as if it came from this 226-node query workload. The query outputs and input data are excluded to keep the code repository small; use the published data link above and rerun the scripts for outputs.
