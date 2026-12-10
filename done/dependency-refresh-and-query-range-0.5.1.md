# Dependency Refresh, Query Range, and 0.5.1

## Goal

Refresh the direct dependencies (Rust, frontend, Python SDK) to their latest working versions, check the
linters everywhere, add `start`/`end` to `GET /api/v1/query` so label-based aggregations can bucket any
historical window on calendar boundaries, close the matching Python SDK gap, and release 0.5.1.

## Why `start`/`end` on `/api/v1/query`

`GET /series/{uuid}` takes `start`, `end`, and `step`, and its buckets start at `start`. The label-based
query (`sum by (room) (temperature[30d])`) only has the selector range, so its window is always
`[now − range, now]` and its buckets start at an arbitrary second. Daily sums over a label set, for a given
month, were not possible.

## Python SDK gap

`SensAppClient.query()` sends only `query` and `format`: it can't pass `step`, so cross-series buckets
through the SDK are always one bucket for the whole window.

## Progress

- [x] Rust: compatible updates, geo 0.34 and prometheus-client 0.26 (no code change). sqlx 0.9.1 bundles
  SQLite 3.54: the RUSTSEC-2026-0459 ignore and its idea file are gone. chrono stays (Arrow needs it).
- [x] Frontend: compatible updates and jest-dom 8. TypeScript 7 still blocked by typescript-eslint, @types/node
  stays on 24 (Node of CI and Docker). minimatch override removed, cross-spawn override added (critical
  advisories published 29 Nov 2026, failing `npm audit` on main too).
- [x] Python SDK: lock refresh. mypy --strict added to the dev tools and CI: 22 errors fixed.
- [x] Linters: clippy `-D warnings` on every backend, rustfmt, ruff check and format, eslint, tsc, npm audit,
  cargo audit were already in CI. The gap was Python type checking.
- [x] `/api/v1/query`: `start` and `end`, unit test of the window rules, integration test on SQLite, PostgreSQL,
  TimescaleDB, ClickHouse, DuckDB.
- [x] Python SDK: `query(start=, end=, step=)`, mocked and live tests (8 live tests pass against SQLite).
- [x] Versions 0.5.1 (chart 0.3.1), changelog.
- [x] CI green on PR 66, merged, v0.5.1 tagged and released; image and chart 0.3.1 smoke-tested (publish, windowed query, /ui/).

## Left out

- The Python SDK keeps its own version (0.1.0), it is not published.
- GitHub Actions and pre-commit hook versions were not part of this refresh (locked in PR 64).
