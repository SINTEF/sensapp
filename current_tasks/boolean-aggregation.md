# Boolean series can be aggregated, other types answer 400

## Report

From a SensApp client, on 0.5.1: every aggregation of a boolean series (`step` + `aggregation`)
answers 500, so the client only reads its 9 boolean series raw.

## Cause

Only Integer, Numeric and Float series are aggregated in SQL. Every other type falls back to the
raw read and `apply_query_options`, whose `aggregate_sensor_data` returns a plain `anyhow` error.
`From<anyhow::Error> for AppError` turns that into an anonymous 500. The same for `simplify` on a
non-numeric series, and for cross-series aggregation. BigQuery bailed the same way.

The fallback also has a latent problem: it reads at most `max_query_samples + 1` raw rows and
aggregates them afterwards, so a long range would lose its last buckets without an error. Boolean
aggregation must therefore be done in SQL, not by this fallback.

## Plan

1. **400 for an operation the type does not support.** A typed `UnsupportedForSensorType` error
   (`storage::common`), used by the aggregation, simplify, cross-series and BigQuery checks,
   mapped to 400 in `AppError`. Router test with a string series.
2. **Boolean aggregation in SQL**, `true` = 1 and `false` = 0, on every backend. The results have
   the types of the integer aggregation (Integer; Float for `avg`). `avg` is the share of samples
   that are true, not a share of time: documented, consistent with numeric series.

## Progress

- [x] Step 1: typed error, 400, router test (fails with 500 on 0.5.1). SQLite and PostgreSQL green.
- [ ] Step 2
