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

- [ ] Rust: compatible updates (`cargo update`), then `geo` 0.34 and `prometheus-client` 0.26.
- [ ] Frontend: `npm outdated`, compatible and major updates that work.
- [ ] Python SDK: refresh the lock file and bounds.
- [ ] Linters: clippy, ruff, eslint, typecheck in CI; look for gaps.
- [ ] `/api/v1/query`: `start` and `end`.
- [ ] Python SDK: `query(step=, start=, end=)`.
- [ ] Release 0.5.1.
