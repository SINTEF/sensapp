# Boolean series in selectors and in the explorer charts

Since the `boolean-aggregation` task, `GET /series/{uuid}` aggregates a boolean series in the database,
`true` being 1 (see `docs/DATAMODEL.md`). Two places still treat booleans as not aggregatable:

## Selectors and `/api/v1/query`

`read_aggregated_selector_in_bulk` and the cross-series reads look for sensors with `numeric_only = true`,
so a boolean series is not part of an aggregated selector (`avg by (room) (door_open)`). Every backend's
`read_aggregated_samples` now accepts `SensorType::Boolean`, so the read itself is there. What is missing:

- a "can be aggregated" filter next to `numeric_only` in each `find_selector_sensors` (the Prometheus readers
  must keep excluding booleans), and `Boolean` in the type loop of `read_aggregated_selector_in_bulk`;
- the cross-series accumulators (`|v| Some(if *v { 1.0 } else { 0.0 })`).

Open question: should a selector that mixes integers and booleans be summed together? PromQL would.

## Explorer charts and downloads

The frontend reads boolean series raw (`snippets.ts`, `DownloadDialog.tsx`, the Colors section of
`docs/FRONTEND.md`), drawn as 0/1 steps. Over a long window, an `avg` per step (the share of true samples) would be lighter and readable as
a duty cycle, but it is no longer an on/off line. To decide with the user before changing it.
