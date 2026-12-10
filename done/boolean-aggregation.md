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
- [x] Step 2: `aggregated_kind` treats Boolean like Integer. PostgreSQL, TimescaleDB, SQLite and
  ClickHouse aggregate booleans in their many-series read (`read_aggregated_bulk`), which the
  one-series read calls through `selector::read_aggregated_one`; the value is cast to an integer in
  the bucketing CTE (SQLite stores 0/1 already, ClickHouse reads from a `toInt64` subquery). DuckDB
  passes the table to its integer function, BigQuery casts in `value_expression` (unit test only,
  no live run). Router test `a_boolean_series_is_aggregated_as_zeros_and_ones`, 7 aggregations
  over 2 buckets, green on SQLite, PostgreSQL, TimescaleDB, ClickHouse and DuckDB. Documented in
  `docs/DATAMODEL.md`, the OpenAPI description and the CHANGELOG.

Out of scope, in `ideas/boolean-series-in-selectors-and-charts.md`: booleans in aggregated
selectors and `/api/v1/query`, and in the explorer charts.

## Status

Done on 10 December 2026. Full suites green: SQLite (373 lib + 400 integration), PostgreSQL
(373 + 400), TimescaleDB (372 + 392), ClickHouse (376 + 402), DuckDB (383 integration). BigQuery
not run live. `frontend/openapi.json` and the generated client were refreshed for the new
description of `aggregation`.

## Review corrections

From a second review on 10 December 2026 (BigQuery live run left out, as decided):

- An aggregation of a type that cannot be aggregated is refused before the samples are read, on
  PostgreSQL, TimescaleDB, SQLite, ClickHouse and DuckDB (DuckDB fell through to a raw read).
- The cross-series error names the series again (`series` field), and its last plain `anyhow`
  error is typed too. PostgreSQL's aggregated read says "cannot be aggregated" in every arm.
- Docs: `FRONTEND.md` no longer says the server cannot aggregate booleans; `DATAMODEL.md` says that
  a raw boolean series cannot be simplified, an aggregated one can.
- Tests: the boolean router test also covers a read without `start`, a `limit` of one bucket,
  `simplify` on aggregated buckets and the 400 on a raw boolean series; a unit test checks the
  message with a series name and the 400 under a `.context(...)`. SQLite and PostgreSQL full suites
  green, the new tests green on TimescaleDB, ClickHouse and DuckDB.

## Release

Shipped in 0.5.2 (PR 69, tag v0.5.2, 10 December 2026). Smoke-tested from the published artifacts: image
`ghcr.io/sintef/sensapp:0.5.2` on SQLite (publish a boolean series, avg/sum/max/last over 2 buckets give the
expected 0.5/1/1/0 and 1/2/1/1, a string series answers 400) and chart 0.3.2 (appVersion and image tag 0.5.2).
