# Phase 4 figures and values

These figures are generated from the saved optimized Parquet outputs under `evidence/spark_study/optimized/`. They are downstream summaries for reporting and do not alter the measured Q1–Q3 workloads. Insert the SVG files for crisp scaling; PNG files are previews.

- `q1_monthly_data_quality.svg`: Q1 monthly missing Nagios status and missing ambient-average rates. Rates are weighted by record counts across rack-month groups. Source table: `q1_monthly_quality_figure_data.csv`.
- `q2_hourly_ambient_profile.svg`: Q2's mean hourly averages and mean hourly peaks across node-hour groups, by hour of day. These are unweighted node-hour means, not an interval-weighted global sensor mean. Source table: `q2_hour_of_day_figure_data.csv`.
- `q3_node_coverage_vs_critical_rate.svg`: Q3's per-node ambient missing percentage versus critical Nagios intervals per 1,000 records. It includes nodes with at least 1,000 records (222 of 226); four one-record nodes are omitted from the rate plot. The y-axis is logarithmic. Pearson r is descriptive only and does not imply causation. Source table: `q3_node_profiles_figure_data.csv`.
- `implemented_pipeline_architecture.svg`: implemented source, separate analytics/model branches, sinks, and optimized shuffle/join boundaries.
- `report_values.json`: exact data summary values used to identify the plotted patterns.

The month results include months with incomplete Nagios coverage. March and April 2020 have 100% missing status values in this study subset; interpret these as label coverage gaps rather than evidence of no anomalies.

- compaction_results.json: downstream compaction verification: Q1 63→1 file; Q2/Q3 64→4 each; bidirectional row differences are zero. This post-query write is not included in the query timing comparisons.
- implemented_pipeline_architecture.svg shows these compacted sink layouts.
