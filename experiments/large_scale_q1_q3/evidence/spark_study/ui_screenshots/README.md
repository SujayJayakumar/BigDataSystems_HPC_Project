# Spark History Server captures

These PNGs are captures of completed jobs in Spark 3.5.3 History Server, served from persisted event logs. The job detail pages show the real query label, success state, elapsed job duration, completed stages, tasks, input/output sizes, and shuffle reads/writes. The stage detail pages show Summary Metrics and task rows for the selected slow stages. These are paired with full timing metadata and physical plans in the parent `spark_study` folder.

| Screenshot | Run | What it shows |
|---|---|---|
| `baseline_jobs.png` | Baseline app `local-1796141202768` | All baseline query jobs and their stage/task counts |
| `baseline_Q1_job3.png` | Baseline app | Q1 monthly quality stages |
| `baseline_Q2_job6.png` | Baseline app | Q2 hourly ambient stages |
| `baseline_Q3_job9.png` | Baseline app | Q3 baseline join and aggregation stages |
| `optimized_Q1_job3.png` | Combined optimized app `local-1796142323850` | Q1 after the shared 64-partition setting |
| `optimized_Q2_job6.png` | Combined optimized app | Q2 after 64 partitions |
| `optimized_Q3_job10.png` | Combined optimized app | Q3 after 64 partitions and broadcast profile |
| `partitions64_Q2_job3.png` | Final isolated 64-partition repeat `local-1796191993355` | Q2 partition-only run |
| `broadcast_Q3_job4.png` | Isolated broadcast app `local-1796189751633` | Q3 broadcast-only run |
| `partition32_Q2_job3.png` | 32-partition app `local-1796190353273` | Lower partition-count sweep |
| `partition128_Q2_job3.png` | 128-partition app `local-1796190539645` | Higher partition-count sweep |
| `predicate_only_Q2_job3.png` | Early-filter app `local-1796191052413` | Negative pushdown experiment |
| `baseline_Q1_stage4.png` | Baseline app | Q1 slow scan/partial-aggregate stage metrics |
| `baseline_Q2_stage9.png` | Baseline app | Q2 slow scan/partial-aggregate stage metrics |
| `baseline_Q3_stage16.png` | Baseline app | Q3 shuffle/join stage metrics |
| `optimized_Q1_stage4.png` | Combined optimized app | Q1 slow-stage metrics after tuning |
| `optimized_Q2_stage9.png` | Combined optimized app | Q2 slow-stage metrics after 64 partitions |
| `optimized_Q3_stage16.png` | Combined optimized app | Q3 slow-stage metrics after broadcast and 64 partitions |
| `partitions64_Q2_stage4.png` | Final isolated 64-partition repeat | Q2 stage metrics for the partition-only run |
| `broadcast_Q3_stage6.png` | Isolated broadcast app | Q3 stage metrics for the broadcast-only run |

The original Phase 2 plans and whole-query timings are retained. The screenshots are supplementary UI evidence; exact stage task metrics are in `stage_metrics.csv`, and exact executed physical-plan strings are in each query's `.explain.txt` file.




