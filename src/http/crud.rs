use crate::datamodel::SensAppDateTime;
use crate::datamodel::SensorType;
use crate::exporters::{ArrowConverter, CsvConverter, JsonlConverter, SenMLConverter};
use crate::http::app_error::AppError;
use crate::http::state::HttpServerState;
use crate::storage::query::{LabelMatcher, MatcherType};
use crate::storage::{Aggregation, SensorDataQueryOptions, SimplifyOptions};
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use regex::Regex;
use rusty_promql_parser::{Expr, expr};
use serde::Deserialize;
use serde_json::{Value, json};
use std::str::FromStr;
use std::time::Instant;

pub(crate) mod promql_duration {
    use anyhow::{Result, anyhow};
    use nom::{
        Parser,
        branch::alt,
        bytes::complete::tag,
        character::complete::digit1,
        combinator::{map, map_res},
        multi::many1,
        sequence::pair,
    };

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum DurationUnit {
        Millisecond,
        Second,
        Minute,
        Hour,
        Day,
        Week,
        Year,
    }

    impl DurationUnit {
        const fn millis(self) -> i64 {
            match self {
                Self::Millisecond => 1,
                Self::Second => 1_000,
                Self::Minute => 60_000,
                Self::Hour => 3_600_000,
                Self::Day => 86_400_000,
                Self::Week => 604_800_000,
                Self::Year => 31_536_000_000,
            }
        }
    }

    fn duration_unit(input: &str) -> nom::IResult<&str, DurationUnit> {
        alt((
            map(tag("ms"), |_| DurationUnit::Millisecond),
            map(tag("s"), |_| DurationUnit::Second),
            map(tag("m"), |_| DurationUnit::Minute),
            map(tag("h"), |_| DurationUnit::Hour),
            map(tag("d"), |_| DurationUnit::Day),
            map(tag("w"), |_| DurationUnit::Week),
            map(tag("y"), |_| DurationUnit::Year),
        ))
        .parse(input)
    }

    fn duration_component(input: &str) -> nom::IResult<&str, (i64, DurationUnit)> {
        pair(map_res(digit1, |s: &str| s.parse::<i64>()), duration_unit).parse(input)
    }

    pub fn parse_duration_millis(input: &str) -> Result<i64> {
        let (remaining, parts) = many1(duration_component)
            .parse(input)
            .map_err(|_| anyhow!("Invalid duration '{}'", input))?;
        if !remaining.is_empty() {
            return Err(anyhow!("Invalid duration '{}'", input));
        }

        let mut total_ms = 0i64;
        for (value, unit) in parts {
            let component = value
                .checked_mul(unit.millis())
                .ok_or_else(|| anyhow!("Duration '{}' is too large", input))?;
            total_ms = total_ms
                .checked_add(component)
                .ok_or_else(|| anyhow!("Duration '{}' is too large", input))?;
        }

        // A step of zero has no buckets: Prometheus refuses it too
        if total_ms == 0 {
            return Err(anyhow!("Duration '{}' must be greater than zero", input));
        }
        if total_ms > crate::storage::data_query::MAX_STEP_MS {
            return Err(anyhow!(
                "Duration '{}' is longer than the years 1 to 9999 that can be stored",
                input
            ));
        }

        Ok(total_ms)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ExportFormat {
    Senml, // SenML JSON format (RFC 8428) - also accessible as "json"
    Csv,   // Comma-separated values
    Jsonl, // JSON Lines (one JSON object per line)
    Arrow, // Apache Arrow IPC stream format (.arrow)
}

impl ExportFormat {
    /// Parse format from file extension
    pub fn from_extension(ext: &str) -> Option<Self> {
        match ext.to_lowercase().as_str() {
            "json" | "senml" => Some(ExportFormat::Senml), // Both json and senml map to SenML
            "csv" => Some(ExportFormat::Csv),
            "jsonl" | "ndjson" => Some(ExportFormat::Jsonl), // Support both extensions
            "arrow" | "ipc" => Some(ExportFormat::Arrow),    // Apache Arrow IPC stream format
            _ => None,
        }
    }

    /// Get the appropriate Content-Type header
    pub fn content_type(&self) -> &'static str {
        match self {
            ExportFormat::Senml => "application/json", // SenML is JSON
            ExportFormat::Csv => "text/csv",
            ExportFormat::Jsonl => "application/x-ndjson",
            ExportFormat::Arrow => "application/vnd.apache.arrow.stream",
        }
    }

    /// The extension of a downloaded file
    pub fn extension(&self) -> &'static str {
        match self {
            ExportFormat::Senml => "json",
            ExportFormat::Csv => "csv",
            ExportFormat::Jsonl => "jsonl",
            ExportFormat::Arrow => "arrow",
        }
    }
}

/// Parse ISO8601/RFC3339 datetime string to SensAppDateTime using hifitime
///
/// Supports formats like:
/// - 2024-01-15T10:30:00Z
/// - 2024-01-15T10:30:00.123Z
/// - 2024-01-15T10:30:00+01:00
/// - 2024-01-15 (date only, treated as midnight UTC)
fn parse_datetime_string(datetime_str: &str) -> Result<SensAppDateTime, String> {
    // Use hifitime's built-in parsing
    SensAppDateTime::from_gregorian_str(datetime_str)
        .map_err(|e| format!("Invalid datetime format '{}': {}", datetime_str, e))
}

#[derive(Debug, Deserialize)]
pub struct SensorDataQuery {
    pub start: Option<String>,
    pub end: Option<String>,
    pub limit: Option<usize>,
    pub format: Option<String>,
    pub step: Option<String>,
    pub aggregation: Option<String>,
    pub simplify: Option<bool>,
    pub simplify_tolerance: Option<f64>,
    pub simplify_high_quality: Option<bool>,
    pub download: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct LastSampleQuery {
    pub start: Option<String>,
    pub end: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct DeleteSamplesQuery {
    pub start: Option<String>,
    pub end: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AvailabilityQuery {
    pub start: String,
    pub end: String,
    pub step: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SeriesQuery {
    pub metric: Option<String>,
    /// PromQL-style label selector (e.g., `{env="prod",region=~"us.*"}`)
    pub selector: Option<String>,
    pub limit: Option<usize>,
    pub bookmark: Option<String>,
}

/// Query parameters for metrics filtering
#[derive(Debug, Deserialize)]
pub struct MetricsQuery {
    /// Filter metrics by name (substring match)
    pub name: Option<String>,
    /// Filter metrics by name using regex
    pub name_regex: Option<String>,
    /// Filter metrics by sensor type (float, integer, string, boolean, location, json, blob, numeric)
    pub r#type: Option<String>,
}

/// Convert PromQL LabelMatchOp to SensApp MatcherType
fn convert_label_match_op(op: rusty_promql_parser::LabelMatchOp) -> MatcherType {
    match op {
        rusty_promql_parser::LabelMatchOp::Equal => MatcherType::Equal,
        rusty_promql_parser::LabelMatchOp::NotEqual => MatcherType::NotEqual,
        rusty_promql_parser::LabelMatchOp::RegexMatch => MatcherType::RegexMatch,
        rusty_promql_parser::LabelMatchOp::RegexNotMatch => MatcherType::RegexNotMatch,
    }
}

/// Parse a PromQL selector string and extract label matchers.
/// Accepts formats like:
/// - `{env="prod"}` - label matchers only
/// - `my_metric{env="prod"}` - the metric name is a `__name__` matcher, as in Prometheus
///
/// An invalid regex, `offset` and `@` are refused: SensApp would otherwise ignore them.
pub(crate) fn parse_selector_to_matchers(selector: &str) -> Result<Vec<LabelMatcher>, AppError> {
    super::limits::check_promql_length(selector)?;
    super::limits::on_promql_parser_stack(|| parse_selector(selector))
}

fn parse_selector(selector: &str) -> Result<Vec<LabelMatcher>, AppError> {
    // If the selector is just braces with labels, wrap it in a placeholder metric name
    let without_name = selector.trim().starts_with('{');
    let query_str = if without_name {
        format!("dummy{}", selector)
    } else {
        selector.to_string()
    };

    let (rest, ast) = expr(&query_str).map_err(|e| {
        AppError::bad_request(anyhow::anyhow!(
            "Failed to parse selector '{}': {:?}",
            selector,
            e
        ))
    })?;

    if !rest.trim().is_empty() {
        return Err(AppError::bad_request(anyhow::anyhow!(
            "Unexpected trailing content in selector: '{}'",
            rest
        )));
    }

    let Expr::VectorSelector(vs) = ast else {
        return Err(AppError::bad_request(anyhow::anyhow!(
            "Selector must be a simple label selector like '{{env=\"prod\"}}'"
        )));
    };
    if vs.offset.is_some() || vs.at.is_some() {
        return Err(AppError::bad_request(anyhow::anyhow!(
            "offset and @ are not supported in a selector"
        )));
    }
    let name = vs
        .name
        .filter(|_| !without_name)
        .map(|name| LabelMatcher::eq("__name__", name));
    name.into_iter()
        .map(Ok)
        .chain(vs.matchers.iter().map(|m| {
            LabelMatcher::try_new(
                m.name.clone(),
                m.value.clone(),
                convert_label_match_op(m.op),
            )
            .map_err(AppError::bad_request)
        }))
        .collect()
}

/// Label matchers applied to sensors in memory, with the meaning the storage backends give
/// them: `__name__` is the sensor name, a regex matches the whole value, and a negative matcher
/// matches a sensor that does not have the label. Each regex is compiled once.
pub(crate) struct SensorFilter {
    matchers: Vec<(LabelMatcher, Option<Regex>)>,
}

impl SensorFilter {
    pub(crate) fn new(matchers: Vec<LabelMatcher>) -> Result<Self, AppError> {
        let matchers = matchers
            .into_iter()
            .map(|matcher| {
                let regex = matcher
                    .matcher_type
                    .is_regex()
                    // The value of a regex matcher is already anchored
                    .then(|| Regex::new(&matcher.value).map_err(AppError::bad_request))
                    .transpose()?;
                Ok((matcher, regex))
            })
            .collect::<Result<_, AppError>>()?;
        Ok(Self { matchers })
    }

    pub(crate) fn matches(&self, sensor: &crate::datamodel::Sensor) -> bool {
        self.matchers.iter().all(|(matcher, regex)| {
            let value = if matcher.is_name_matcher() {
                Some(sensor.name.as_str())
            } else {
                sensor
                    .labels
                    .iter()
                    .find(|(name, _)| name == &matcher.name)
                    .map(|(_, value)| value.as_str())
            };
            let found = match (regex, value) {
                (_, None) => false,
                (Some(regex), Some(value)) => regex.is_match(value),
                (None, Some(value)) => value == matcher.value,
            };
            match matcher.matcher_type {
                MatcherType::Equal | MatcherType::RegexMatch => found,
                MatcherType::NotEqual | MatcherType::RegexNotMatch => !found,
            }
        })
    }
}

fn sensor_type_name(sensor_type: SensorType) -> &'static str {
    match sensor_type {
        SensorType::Integer => "integer",
        SensorType::Numeric => "numeric",
        SensorType::Float => "float",
        SensorType::String => "string",
        SensorType::Boolean => "boolean",
        SensorType::Location => "location",
        SensorType::Blob => "blob",
        SensorType::Json => "json",
    }
}

pub(crate) fn parse_optional_time_bounds(
    start: Option<&String>,
    end: Option<&String>,
) -> Result<(Option<SensAppDateTime>, Option<SensAppDateTime>), AppError> {
    let start_time = match start {
        Some(value) => Some(parse_datetime_string(value).map_err(|e| {
            AppError::bad_request(anyhow::anyhow!("Invalid start datetime: {}", e))
        })?),
        None => None,
    };

    let end_time =
        match end {
            Some(value) => Some(parse_datetime_string(value).map_err(|e| {
                AppError::bad_request(anyhow::anyhow!("Invalid end datetime: {}", e))
            })?),
            None => None,
        };

    if let (Some(start_time), Some(end_time)) = (start_time, end_time)
        && start_time > end_time
    {
        return Err(AppError::bad_request(anyhow::anyhow!(
            "'start' must be less than or equal to 'end'"
        )));
    }

    Ok((start_time, end_time))
}

fn last_sample_json(samples: &crate::datamodel::TypedSamples) -> Option<(String, Value)> {
    match samples {
        crate::datamodel::TypedSamples::Integer(samples) => samples
            .last()
            .map(|sample| (sample.datetime.to_rfc3339(), json!(sample.value))),
        crate::datamodel::TypedSamples::Numeric(samples) => samples.last().map(|sample| {
            (
                sample.datetime.to_rfc3339(),
                json!(sample.value.to_string()),
            )
        }),
        crate::datamodel::TypedSamples::Float(samples) => samples.last().map(|sample| {
            (
                sample.datetime.to_rfc3339(),
                crate::exporters::float_to_json(sample.value),
            )
        }),
        crate::datamodel::TypedSamples::String(samples) => samples
            .last()
            .map(|sample| (sample.datetime.to_rfc3339(), json!(sample.value))),
        crate::datamodel::TypedSamples::Boolean(samples) => samples
            .last()
            .map(|sample| (sample.datetime.to_rfc3339(), json!(sample.value))),
        crate::datamodel::TypedSamples::Location(samples) => samples.last().map(|sample| {
            (
                sample.datetime.to_rfc3339(),
                json!({
                    "longitude": sample.value.x(),
                    "latitude": sample.value.y(),
                }),
            )
        }),
        crate::datamodel::TypedSamples::Blob(samples) => samples
            .last()
            .map(|sample| (sample.datetime.to_rfc3339(), json!(sample.value))),
        crate::datamodel::TypedSamples::Json(samples) => samples
            .last()
            .map(|sample| (sample.datetime.to_rfc3339(), sample.value.clone())),
    }
}

/// List unique metrics (measurement types) with aggregated information in DCAT catalog format.
#[utoipa::path(
    get,
    path = "/metrics",
    security(("bearer" = ["read"])),
    tag = "SensApp",
    params(
        ("name" = Option<String>, Query, description = "Filter metrics by name (substring match)"),
        ("name_regex" = Option<String>, Query, description = "Filter metrics by name using regex pattern"),
        ("type" = Option<String>, Query, description = "Filter metrics by sensor type (float, integer, string, boolean, location, json, blob, numeric)")
    ),
    responses(
        (status = 200, description = "Metrics catalog in DCAT format", body = Value),
        (status = 503, description = "The storage backend is unavailable: retry later"),
        (status = 504, description = "The request took longer than SENSAPP_HTTP_SERVER_TIMEOUT_SECONDS, usually because the storage backend hangs")
    )
)]
pub async fn list_metrics(
    State(state): State<HttpServerState>,
    access: Option<axum::Extension<crate::http::auth::AccessContext>>,
    Query(query): Query<MetricsQuery>,
) -> Result<Json<Value>, AppError> {
    let state = state.with_access(access.map(|extension| extension.0));
    let metrics_registry = state.metrics.clone();
    let started = Instant::now();

    let result = async move {
        let metrics = state.storage.list_metrics().await?;

        let name_regex = match &query.name_regex {
            Some(pattern) => Some(Regex::new(pattern).map_err(|e| {
                AppError::bad_request(anyhow::anyhow!(
                    "Invalid regex pattern '{}': {}",
                    pattern,
                    e
                ))
            })?),
            None => None,
        };

        let type_filter = match &query.r#type {
            Some(type_str) => Some(SensorType::from_str(type_str).map_err(|e| {
                AppError::bad_request(anyhow::anyhow!(
                    "Invalid sensor type '{}': {}. Valid types: float, integer, string, boolean, location, json, blob, numeric",
                    type_str, e
                ))
            })?),
            None => None,
        };

        let filtered_metrics: Vec<_> = metrics
            .into_iter()
            .filter(|metric| {
                if let Some(name_filter) = &query.name
                    && !metric
                        .name
                        .to_lowercase()
                        .contains(&name_filter.to_lowercase())
                {
                    return false;
                }

                if let Some(regex) = &name_regex
                    && !regex.is_match(&metric.name)
                {
                    return false;
                }

                if let Some(type_filter) = &type_filter
                    && &metric.sensor_type != type_filter
                {
                    return false;
                }

                true
            })
            .collect();

        let datasets: Vec<Value> = filtered_metrics
            .iter()
            .map(|metric| {
            // Create keywords from metric type and label dimensions
            let mut keywords = vec!["metric", "aggregated", "time-series"];
            keywords.push(match metric.sensor_type {
                crate::datamodel::SensorType::Integer => "integer",
                crate::datamodel::SensorType::Float => "float",
                crate::datamodel::SensorType::String => "string",
                crate::datamodel::SensorType::Boolean => "boolean",
                crate::datamodel::SensorType::Location => "location",
                crate::datamodel::SensorType::Json => "json",
                crate::datamodel::SensorType::Blob => "blob",
                crate::datamodel::SensorType::Numeric => "numeric",
            });

            // Add label dimensions as keywords
            for label_key in &metric.label_keys {
                keywords.push(label_key);
            }

            let mut dataset = json!({
                "@type": "dcat:Dataset",
                "@id": metric.name.clone(),
                "dct:identifier": format!("metric:{}", metric.name),
                "dct:title": metric.name,
                "dct:description": format!("Aggregated metric '{}' containing {} time series with dimensions: {}",
                    metric.name,
                    metric.series_count,
                    if metric.label_keys.is_empty() {
                        "none".to_string()
                    } else {
                        metric.label_keys.join(", ")
                    }
                ),
                "dcat:keyword": keywords,
                "dct:format": "DCAT",
                "dcat:mediaType": "application/json",
                "sensor:type": metric.sensor_type,
                "sensor:seriesCount": metric.series_count,
                "sensor:labelDimensions": metric.label_keys,
                "dct:temporal": {
                    "@type": "dct:PeriodOfTime"
                },
                "dcat:distribution": [
                    {
                        "@type": "dcat:Distribution",
                        "dcat:accessURL": format!("/series?metric={}", urlencoding::encode(&metric.name)),
                        "dcat:mediaType": "application/json",
                        "dct:format": "DCAT Series Catalog",
                        "dct:description": format!("All {} time series for this metric", metric.series_count)
                    }
                ]
            });

            // Only include the unit field if the metric has a unit
            if let Some(unit) = &metric.unit {
                dataset["sensor:unit"] = json!(unit.name);
            }

                dataset
            })
            .collect();

        let catalog = json!({
            "@context": {
                "dcat": "http://www.w3.org/ns/dcat#",
                "dct": "http://purl.org/dc/terms/",
                "foaf": "http://xmlns.com/foaf/0.1/",
                "sensor": "http://sensapp.io/ns/sensor#"
            },
            "@type": "dcat:Catalog",
            "@id": "sensapp_metrics_catalog",
            "dct:title": "SensApp Metrics Catalog",
            "dct:description": "Catalog of aggregated metrics available in SensApp platform",
            "dct:publisher": {
                "@type": "foaf:Organization",
                "foaf:name": "SensApp"
            },
            "dcat:dataset": datasets
        });

        Ok::<_, AppError>((Json(catalog), filtered_metrics.len()))
    }
    .await;

    metrics_registry.observe_operation_result(
        "read",
        "list_metrics",
        started.elapsed(),
        result.is_ok(),
    );
    if let Ok((_, items)) = &result {
        metrics_registry.observe_series("read", "list_metrics", *items);
    }

    result.map(|(catalog, _)| catalog)
}

/// Fill a page after applying catalog filters. Storage bookmarks point to raw series, so a page
/// always ends where a storage page ends, and its bookmark is that storage page's own: a storage
/// page that holds more matches than the page still lacks is read again, half as long.
async fn list_filtered_series(
    storage: &dyn crate::storage::StorageInstance,
    metric: Option<&str>,
    limit: usize,
    bookmark: Option<&str>,
    filter: Option<&SensorFilter>,
    access: Option<&crate::http::auth::AccessContext>,
) -> Result<crate::storage::ListSeriesResult, AppError> {
    let mut cursor = bookmark.map(str::to_owned);
    let mut series = Vec::with_capacity(limit);
    let mut scan = limit.max(crate::storage::DEFAULT_LIST_SERIES_LIMIT);
    loop {
        let missing = limit - series.len();
        let page = storage
            .list_series(metric, Some(scan.max(missing)), cursor.as_deref())
            .await?;
        let matches: Vec<_> = page
            .series
            .into_iter()
            .filter(|sensor| {
                access.is_none_or(|access| access.can_access(sensor))
                    && filter.is_none_or(|filter| filter.matches(sensor))
            })
            .collect();
        if matches.len() > missing {
            // Never more than `missing` once `scan` is down to it
            scan = (scan / 2).max(missing);
            continue;
        }
        series.extend(matches);
        cursor = page.bookmark;
        if series.len() == limit || cursor.is_none() {
            break;
        }
    }
    Ok(crate::storage::ListSeriesResult {
        series,
        bookmark: cursor,
    })
}

/// List all series (time series) in DCAT catalog format.
#[utoipa::path(
    get,
    path = "/series",
    security(("bearer" = ["read"])),
    tag = "SensApp",
    params(
        ("metric" = Option<String>, Query, description = "Filter series by metric name"),
        ("selector" = Option<String>, Query, description = "PromQL-style label selector (e.g., '{env=\"prod\",region=~\"us.*\"}')"),
        ("limit" = Option<usize>, Query, description = "Series per page, 256 by default, 16384 at most"),
        ("bookmark" = Option<String>, Query, description = "Cursor of the next page: the `bookmark` of the `hydra:next` link of the previous page")
    ),
    responses(
        (status = 200, description = "Time series catalog in DCAT format. A full page has a `hydra:view` with the link to the next page", body = Value),
        (status = 503, description = "The storage backend is unavailable: retry later"),
        (status = 504, description = "The request took longer than SENSAPP_HTTP_SERVER_TIMEOUT_SECONDS, usually because the storage backend hangs")
    )
)]
pub async fn list_series(
    State(state): State<HttpServerState>,
    access: Option<axum::Extension<crate::http::auth::AccessContext>>,
    Query(query): Query<SeriesQuery>,
) -> Result<axum::response::Response, AppError> {
    let access = access.map(|extension| extension.0);
    let metrics_registry = state.metrics.clone();
    let started = Instant::now();

    let result = async move {
        let limit = query.limit.map(|l| l.clamp(1, crate::storage::MAX_LIST_SERIES_LIMIT));

        let filter = match &query.selector {
            Some(selector) => Some(SensorFilter::new(parse_selector_to_matchers(selector)?)?),
            None => None,
        };

        let result = if filter.is_some() || access.is_some() {
            list_filtered_series(
                state.storage.as_ref(),
                query.metric.as_deref(),
                limit.unwrap_or(crate::storage::DEFAULT_LIST_SERIES_LIMIT),
                query.bookmark.as_deref(),
                filter.as_ref(),
                access.as_ref(),
            )
            .await?
        } else {
            state
                .storage
                .list_series(query.metric.as_deref(), limit, query.bookmark.as_deref())
                .await?
        };
        let filtered_sensors = result.series;

        let datasets: Vec<Value> = filtered_sensors
            .iter()
            .map(|sensor| {
            // Create keywords from sensor type, unit, and labels
            let mut keywords = vec!["sensor", "IoT", "time-series"];
            keywords.push(match sensor.sensor_type {
                crate::datamodel::SensorType::Integer => "integer",
                crate::datamodel::SensorType::Float => "float",
                crate::datamodel::SensorType::String => "string",
                crate::datamodel::SensorType::Boolean => "boolean",
                crate::datamodel::SensorType::Location => "location",
                crate::datamodel::SensorType::Json => "json",
                crate::datamodel::SensorType::Blob => "blob",
                crate::datamodel::SensorType::Numeric => "numeric",
            });

            // Add label keys as keywords
            for (key, _) in sensor.labels.iter() {
                keywords.push(key);
            }

            let sensor_uuid = sensor.uuid.to_string();

            // Build Prometheus-style ID like: metric_name{label1="value1",label2="value2"}
            let prometheus_id = if sensor.labels.is_empty() {
                sensor.name.clone()
            } else {
                let labels_str = sensor.labels.iter()
                    .map(|(k, v)| format!("{}=\"{}\"", k, v))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("{}{{{}}}", sensor.name, labels_str)
            };

            let mut dataset = json!({
                "@type": "dcat:Dataset",
                "@id": prometheus_id,
                "dct:identifier": sensor_uuid,
                "dct:title": sensor.name,
                "dct:description": format!("Sensor data from {} ({})", sensor.name, sensor.sensor_type),
                "dcat:keyword": keywords,
                "dct:format": "JSON",
                "dcat:mediaType": "application/json",
                "sensor:type": sensor.sensor_type,
                "sensor:labels": sensor.labels.iter().map(|(k, v)| json!({k: v})).collect::<Vec<_>>(),
                "dct:temporal": {
                    "@type": "dct:PeriodOfTime"
                },
                "dcat:distribution": [
                    {
                        "@type": "dcat:Distribution",
                        "dcat:downloadURL": format!("/series/{}?format=senml", sensor_uuid),
                        "dcat:mediaType": "application/senml+json",
                        "dct:format": "SenML JSON"
                    },
                    {
                        "@type": "dcat:Distribution",
                        "dcat:downloadURL": format!("/series/{}?format=csv", sensor_uuid),
                        "dcat:mediaType": "text/csv",
                        "dct:format": "CSV"
                    },
                    {
                        "@type": "dcat:Distribution",
                        "dcat:downloadURL": format!("/series/{}?format=jsonl", sensor_uuid),
                        "dcat:mediaType": "application/x-ndjson",
                        "dct:format": "JSON Lines"
                    }
                ]
            });

            // Only include the unit field if the sensor has a unit
            if let Some(unit) = &sensor.unit {
                dataset["sensor:unit"] = json!(unit.name);
            }

                dataset
            })
            .collect();

        let mut catalog = json!({
        "@context": {
            "dcat": "http://www.w3.org/ns/dcat#",
            "dct": "http://purl.org/dc/terms/",
            "foaf": "http://xmlns.com/foaf/0.1/",
            "hydra": "http://www.w3.org/ns/hydra/core#"
        },
        "@type": "dcat:Catalog",
        "@id": "sensapp_series_catalog",
        "dct:title": "SensApp Series Catalog",
        "dct:description": "Catalog of available time series in SensApp platform",
        "dct:publisher": {
            "@type": "foaf:Organization",
            "foaf:name": "SensApp"
        },
        "dcat:dataset": datasets
    });

        let link_header = if let Some(bookmark) = &result.bookmark {
        // Build the next page URL
        let mut next_url = format!(
            "/series?limit={}&bookmark={}",
            limit.unwrap_or(crate::storage::DEFAULT_LIST_SERIES_LIMIT),
            bookmark
        );
        if let Some(metric) = &query.metric {
            next_url = format!("{}&metric={}", next_url, urlencoding::encode(metric));
        }
        if let Some(selector) = &query.selector {
            next_url = format!("{}&selector={}", next_url, urlencoding::encode(selector));
        }

        // Add Hydra view to catalog
        catalog["hydra:view"] = json!({
            "@type": "hydra:PartialCollectionView",
            "hydra:next": next_url,
            "hydra:itemsPerPage": limit.unwrap_or(crate::storage::DEFAULT_LIST_SERIES_LIMIT)
        });

        // Return Link header value
        Some(format!("<{}>; rel=\"next\"", next_url))
        } else {
            None
        };

        let mut response = axum::response::Response::builder()
            .status(200)
            .header("Content-Type", "application/json");

        if let Some(link) = link_header {
            response = response.header("Link", link);
        }

        let body = serde_json::to_string(&catalog).map_err(|e| {
            AppError::internal_server_error(anyhow::anyhow!("Failed to serialize catalog: {}", e))
        })?;

        let response = response.body(axum::body::Body::from(body)).map_err(|e| {
            AppError::internal_server_error(anyhow::anyhow!("Failed to build response: {}", e))
        })?;

        Ok::<_, AppError>((response, filtered_sensors.len()))
    }
    .await;

    metrics_registry.observe_operation_result(
        "read",
        "list_series",
        started.elapsed(),
        result.is_ok(),
    );
    if let Ok((_, series)) = &result {
        metrics_registry.observe_series("read", "list_series", *series);
    }

    result.map(|(response, _)| response)
}

/// Get series data in various formats based on query parameter.
#[utoipa::path(
    get,
    path = "/series/{series_uuid}",
    security(("bearer" = ["read"])),
    tag = "SensApp",
    params(
        ("series_uuid" = String, Path, description = "UUID of the series"),
        ("format" = Option<String>, Query, description = "Output format: senml, csv, jsonl or arrow (default: senml)"),
        ("start" = Option<String>, Query, description = "Start datetime in ISO 8601 format (e.g., '2024-01-15T10:30:00Z')"),
        ("end" = Option<String>, Query, description = "End datetime in ISO 8601 format (e.g., '2024-01-15T11:00:00Z')"),
        ("limit" = Option<usize>, Query, description = "Maximum number of samples (at most 100,000). Returns the oldest N samples of the window, in time order, and silently drops the rest. With simplify, it bounds the rows read before simplification"),
        ("step" = Option<String>, Query, description = "Bucket width using Prometheus duration syntax (e.g., '1h', '5m', '1d')"),
        ("aggregation" = Option<String>, Query, description = "Aggregation function: avg, min, max, sum, count, first, last. Numeric and boolean series only; booleans are aggregated as 0 and 1, so avg is the share of true samples. Other types answer HTTP 400"),
        ("simplify" = Option<bool>, Query, description = "Explicitly enable simplify-based point reduction. Applied to the rows read for the window (after bucketing when step is set); more than 100,000 rows to simplify is rejected with HTTP 400 instead of being truncated, so use step/aggregation or a narrower start/end"),
        ("simplify_tolerance" = Option<f64>, Query, description = "Dimensionless simplify tolerance on normalized time/value coordinates"),
        ("simplify_high_quality" = Option<bool>, Query, description = "Use Douglas-Peucker only when simplifying"),
        ("download" = Option<bool>, Query, description = "Answer with 'Content-Disposition: attachment' and a file name: the series name, its labels, the window and the step (e.g. 'temperature_room-kitchen_20261006T090000Z_20261006T100000Z_5m-avg.csv'), so that a browser or 'curl -OJ' saves a file")
    ),
    responses(
        (status = 200, description = "Series data in requested format", body = Value),
        (status = 404, description = "Series not found"),
        (status = 400, description = "Invalid format"),
        (status = 503, description = "The storage backend is unavailable: retry later"),
        (status = 504, description = "The request took longer than SENSAPP_HTTP_SERVER_TIMEOUT_SECONDS, usually because the storage backend hangs")
    )
)]
pub async fn get_series_data(
    State(state): State<HttpServerState>,
    access: Option<axum::Extension<crate::http::auth::AccessContext>>,
    Path(series_uuid): Path<String>,
    Query(query): Query<SensorDataQuery>,
) -> Result<axum::response::Response, AppError> {
    let state = state.with_access(access.map(|extension| extension.0));
    let metrics_registry = state.metrics.clone();
    let started = Instant::now();

    let result = async move {
        let format = match query.format.as_deref() {
            Some(format_str) => ExportFormat::from_extension(format_str).ok_or_else(|| {
                AppError::bad_request(anyhow::anyhow!(
                    "Unsupported export format '{}'. Supported formats: senml, csv, jsonl, arrow",
                    format_str
                ))
            })?,
            None => ExportFormat::Senml,
        };

        // Storage gets the canonical spelling: an upper-case or hyphen-less UUID is the same series
        let series_uuid = uuid::Uuid::from_str(&series_uuid)
            .map_err(|_| {
                AppError::bad_request(anyhow::anyhow!("Invalid UUID format: '{}'", series_uuid))
            })?
            .to_string();

        let (start_time, end_time) =
            parse_optional_time_bounds(query.start.as_ref(), query.end.as_ref())?;

        let step_ms = match query.step.as_deref() {
            Some(step) => Some(promql_duration::parse_duration_millis(step).map_err(|e| {
                AppError::bad_request(anyhow::anyhow!("Invalid step duration: {}", e))
            })?),
            None => None,
        };

        let aggregation = match query.aggregation.as_deref() {
            Some(value) => Some(
                value
                    .parse::<Aggregation>()
                    .map_err(AppError::bad_request)?,
            ),
            None => None,
        };

        let simplify = if query.simplify.unwrap_or(false) {
            let tolerance = query.simplify_tolerance.ok_or_else(|| {
                AppError::bad_request(anyhow::anyhow!(
                    "'simplify_tolerance' is required when simplify=true"
                ))
            })?;
            Some(SimplifyOptions {
                tolerance,
                high_quality: query.simplify_high_quality.unwrap_or(false),
            })
        } else {
            if query.simplify_tolerance.is_some() || query.simplify_high_quality.is_some() {
                return Err(AppError::bad_request(anyhow::anyhow!(
                    "'simplify=true' is required when simplify options are provided"
                )));
            }
            None
        };

        if query
            .limit
            .is_some_and(|limit| limit > state.max_query_samples)
        {
            return Err(AppError::bad_request(anyhow::anyhow!(
                "limit cannot exceed {}",
                state.max_query_samples
            )));
        }

        let query_options = SensorDataQueryOptions {
            start_time,
            end_time,
            limit: Some(
                query
                    .limit
                    .unwrap_or(state.max_query_samples.saturating_add(1)),
            ),
            step_ms,
            aggregation,
            simplify,
        };

        query_options.validate().map_err(AppError::bad_request)?;

        // Simplify runs here, after the sample cap check, so that a read cut at the cap
        // is rejected instead of being simplified into a result that looks complete.
        let storage_options = SensorDataQueryOptions {
            simplify: None,
            ..query_options
        };

        let series_data = state
            .storage
            .query_sensor_data_advanced(&series_uuid, &storage_options)
            .await?;

        let series_data = match series_data {
            Some(data) => data,
            None => {
                return Err(AppError::not_found(anyhow::anyhow!(
                    "Series with UUID '{}' not found",
                    series_uuid
                )));
            }
        };

        crate::http::limits::validate_direct_sample_count(
            series_data.samples.len(),
            state.max_query_samples,
        )?;

        let series_data = match query_options.simplify {
            // CPU-bound, and a request timeout cannot interrupt it: off the async workers
            Some(simplify_options) => {
                crate::http::app_error::run_blocking(move || {
                    crate::storage::common::simplify_sensor_data(series_data, simplify_options)
                        .map_err(AppError::from)
                })
                .await?
            }
            None => series_data,
        };

        let sample_count = series_data.samples.len();

        let disposition = query.download.unwrap_or(false).then(|| {
            let bucket = query.step.as_deref().zip(query_options.aggregation);
            crate::http::download::content_disposition(&crate::http::download::file_name(
                &series_data.sensor,
                start_time,
                end_time,
                bucket,
                format.extension(),
            ))
        });

        let mut response = match format {
            ExportFormat::Senml => {
                let json_value = SenMLConverter::to_senml_json(&series_data)
                    .map_err(AppError::internal_server_error)?;
                axum::response::Response::builder()
                    .header("content-type", format.content_type())
                    .body(json_value.to_string().into())
            }
            ExportFormat::Csv => {
                let csv_content =
                    CsvConverter::to_csv(&series_data).map_err(AppError::internal_server_error)?;
                axum::response::Response::builder()
                    .header("content-type", format.content_type())
                    .body(csv_content.into())
            }
            ExportFormat::Jsonl => {
                let jsonl_content = JsonlConverter::to_jsonl(&series_data)
                    .map_err(AppError::internal_server_error)?;
                axum::response::Response::builder()
                    .header("content-type", format.content_type())
                    .body(jsonl_content.into())
            }
            ExportFormat::Arrow => {
                let arrow_bytes = ArrowConverter::to_arrow_stream(&series_data)
                    .map_err(AppError::internal_server_error)?;
                axum::response::Response::builder()
                    .header("content-type", format.content_type())
                    .body(arrow_bytes.into())
            }
        }
        .map_err(|e| {
            AppError::internal_server_error(anyhow::anyhow!("Failed to build response: {}", e))
        })?;

        if let Some(disposition) = disposition {
            response
                .headers_mut()
                .insert(axum::http::header::CONTENT_DISPOSITION, disposition);
        }

        Ok::<_, AppError>((response, sample_count))
    }
    .await;

    metrics_registry.observe_operation_result(
        "read",
        "get_series_data",
        started.elapsed(),
        result.is_ok(),
    );
    if let Ok((_, sample_count)) = &result {
        metrics_registry.observe_series("read", "get_series_data", 1);
        metrics_registry.observe_samples("read", "get_series_data", *sample_count);
    }

    result.map(|(response, _)| response)
}

/// Get the most recent sample for a series, optionally within a bounded time window.
#[utoipa::path(
    get,
    path = "/series/{series_uuid}/last",
    security(("bearer" = ["read"])),
    tag = "SensApp",
    params(
        ("series_uuid" = String, Path, description = "UUID of the series"),
        ("start" = Option<String>, Query, description = "Optional inclusive start datetime in ISO 8601 format"),
        ("end" = Option<String>, Query, description = "Optional inclusive end datetime in ISO 8601 format")
    ),
    responses(
        (status = 200, description = "Latest sample for the requested series", body = Value),
        (status = 404, description = "Series not found or no sample matched the requested window"),
        (status = 400, description = "Invalid query parameters"),
        (status = 503, description = "The storage backend is unavailable: retry later"),
        (status = 504, description = "The request took longer than SENSAPP_HTTP_SERVER_TIMEOUT_SECONDS, usually because the storage backend hangs")
    )
)]
pub async fn get_series_last_sample(
    State(state): State<HttpServerState>,
    access: Option<axum::Extension<crate::http::auth::AccessContext>>,
    Path(series_uuid): Path<String>,
    Query(query): Query<LastSampleQuery>,
) -> Result<Json<Value>, AppError> {
    let state = state.with_access(access.map(|extension| extension.0));
    let metrics_registry = state.metrics.clone();
    let started = Instant::now();

    let result = async move {
        // Storage gets the canonical spelling: an upper-case or hyphen-less UUID is the same series
        let series_uuid = uuid::Uuid::from_str(&series_uuid)
            .map_err(|_| {
                AppError::bad_request(anyhow::anyhow!("Invalid UUID format: '{}'", series_uuid))
            })?
            .to_string();

        let (start_time, end_time) =
            parse_optional_time_bounds(query.start.as_ref(), query.end.as_ref())?;

        let sensor_data = state
            .storage
            .query_sensor_data_latest(&series_uuid, start_time, end_time)
            .await?
            .ok_or_else(|| {
                AppError::not_found(anyhow::anyhow!(
                    "Series with UUID '{}' has no sample in the requested window",
                    series_uuid
                ))
            })?;

        let (timestamp, value) = last_sample_json(&sensor_data.samples).ok_or_else(|| {
            AppError::not_found(anyhow::anyhow!(
                "Series with UUID '{}' has no sample in the requested window",
                series_uuid
            ))
        })?;

        Ok::<_, AppError>(Json(json!({
            "series_uuid": sensor_data.sensor.uuid,
            "sensor_name": sensor_data.sensor.name,
            "sensor_type": sensor_type_name(sensor_data.sensor.sensor_type),
            "unit": sensor_data.sensor.unit.as_ref().map(|unit| unit.name.clone()),
            "timestamp": timestamp,
            "value": value,
        })))
    }
    .await;

    metrics_registry.observe_operation_result(
        "read",
        "get_series_last_sample",
        started.elapsed(),
        result.is_ok(),
    );
    if result.is_ok() {
        metrics_registry.observe_series("read", "get_series_last_sample", 1);
        metrics_registry.observe_samples("read", "get_series_last_sample", 1);
    }

    result
}

/// Delete a series: all its samples, its labels and the sensor itself.
///
/// Publishing the same sensor again recreates it with the same UUID.
/// Requires the `delete` scope when authentication is enabled.
#[utoipa::path(
    delete,
    path = "/series/{series_uuid}",
    security(("bearer" = ["delete"])),
    tag = "Admin",
    params(
        ("series_uuid" = String, Path, description = "UUID of the series to delete")
    ),
    responses(
        (status = 204, description = "Series deleted"),
        (status = 400, description = "Invalid UUID"),
        (status = 403, description = "The token does not have the delete scope"),
        (status = 404, description = "Series not found"),
        (status = 501, description = "The storage backend does not support deletion"),
        (status = 503, description = "The storage backend is unavailable: retry later"),
        (status = 504, description = "The request took longer than SENSAPP_HTTP_SERVER_TIMEOUT_SECONDS, usually because the storage backend hangs")
    )
)]
pub async fn delete_series(
    State(state): State<HttpServerState>,
    access: Option<axum::Extension<crate::http::auth::AccessContext>>,
    Path(series_uuid): Path<String>,
) -> Result<StatusCode, AppError> {
    let access = access.map(|extension| extension.0);
    let subject = access.as_ref().map(|access| access.subject.clone());
    let state = state.with_access(access);
    let metrics_registry = state.metrics.clone();
    let started = Instant::now();

    let result = async move {
        let parsed_uuid = uuid::Uuid::from_str(&series_uuid).map_err(|_| {
            AppError::bad_request(anyhow::anyhow!("Invalid UUID format: '{}'", series_uuid))
        })?;

        if !state
            .storage
            .delete_series(&parsed_uuid.to_string())
            .await?
        {
            return Err(AppError::not_found(anyhow::anyhow!(
                "Series with UUID '{}' not found",
                series_uuid
            )));
        }

        tracing::info!(series = %parsed_uuid, subject = ?subject, "Deleted series");
        Ok::<_, AppError>(StatusCode::NO_CONTENT)
    }
    .await;

    metrics_registry.observe_operation_result(
        "delete",
        "delete_series",
        started.elapsed(),
        result.is_ok(),
    );
    if result.is_ok() {
        metrics_registry.observe_series("delete", "delete_series", 1);
    }

    result
}

/// Delete the samples of a series between `start` and `end`, both inclusive.
///
/// Both bounds are required, so that a request cannot wipe a whole series by
/// accident (use `DELETE /series/{series_uuid}` for that). `start` equal to `end`
/// deletes the samples at one exact timestamp. The sensor and its labels are kept.
/// Requires the `delete` scope when authentication is enabled.
#[utoipa::path(
    delete,
    path = "/series/{series_uuid}/samples",
    security(("bearer" = ["delete"])),
    tag = "Admin",
    params(
        ("series_uuid" = String, Path, description = "UUID of the series"),
        ("start" = String, Query, description = "Inclusive start datetime in ISO 8601 format"),
        ("end" = String, Query, description = "Inclusive end datetime in ISO 8601 format")
    ),
    responses(
        (status = 200, description = "Number of deleted samples", body = Value),
        (status = 400, description = "Invalid UUID, or missing or invalid time bounds"),
        (status = 403, description = "The token does not have the delete scope"),
        (status = 404, description = "Series not found"),
        (status = 501, description = "The storage backend does not support deletion"),
        (status = 503, description = "The storage backend is unavailable: retry later"),
        (status = 504, description = "The request took longer than SENSAPP_HTTP_SERVER_TIMEOUT_SECONDS, usually because the storage backend hangs")
    )
)]
pub async fn delete_series_samples(
    State(state): State<HttpServerState>,
    access: Option<axum::Extension<crate::http::auth::AccessContext>>,
    Path(series_uuid): Path<String>,
    Query(query): Query<DeleteSamplesQuery>,
) -> Result<Json<Value>, AppError> {
    let access = access.map(|extension| extension.0);
    let subject = access.as_ref().map(|access| access.subject.clone());
    let state = state.with_access(access);
    let metrics_registry = state.metrics.clone();
    let started = Instant::now();

    let result = async move {
        let parsed_uuid = uuid::Uuid::from_str(&series_uuid).map_err(|_| {
            AppError::bad_request(anyhow::anyhow!("Invalid UUID format: '{}'", series_uuid))
        })?;

        let (start_time, end_time) =
            parse_optional_time_bounds(query.start.as_ref(), query.end.as_ref())?;
        let (Some(start_time), Some(end_time)) = (start_time, end_time) else {
            return Err(AppError::bad_request(anyhow::anyhow!(
                "Both 'start' and 'end' are required to delete samples"
            )));
        };

        let deleted_samples = state
            .storage
            .delete_series_samples(&parsed_uuid.to_string(), start_time, end_time)
            .await?
            .ok_or_else(|| {
                AppError::not_found(anyhow::anyhow!(
                    "Series with UUID '{}' not found",
                    series_uuid
                ))
            })?;

        tracing::info!(
            series = %parsed_uuid,
            subject = ?subject,
            deleted_samples,
            "Deleted samples"
        );
        Ok::<_, AppError>((
            Json(json!({
                "series_uuid": parsed_uuid,
                "deleted_samples": deleted_samples,
            })),
            deleted_samples,
        ))
    }
    .await;

    metrics_registry.observe_operation_result(
        "delete",
        "delete_series_samples",
        started.elapsed(),
        result.is_ok(),
    );
    if let Ok((_, deleted_samples)) = &result {
        metrics_registry.observe_samples(
            "delete",
            "delete_series_samples",
            usize::try_from(*deleted_samples).unwrap_or(usize::MAX),
        );
    }

    result.map(|(response, _)| response)
}

/// Get presence and optional bucket coverage for a series over a time window.
#[utoipa::path(
    get,
    path = "/series/{series_uuid}/availability",
    security(("bearer" = ["read"])),
    tag = "SensApp",
    params(
        ("series_uuid" = String, Path, description = "UUID of the series"),
        ("start" = String, Query, description = "Inclusive start datetime in ISO 8601 format"),
        ("end" = String, Query, description = "Inclusive end datetime in ISO 8601 format"),
        ("step" = Option<String>, Query, description = "Optional bucket width using Prometheus duration syntax for coverage calculation")
    ),
    responses(
        (status = 200, description = "Availability information for the requested series and window", body = Value),
        (status = 404, description = "Series not found"),
        (status = 400, description = "Invalid query parameters"),
        (status = 503, description = "The storage backend is unavailable: retry later"),
        (status = 504, description = "The request took longer than SENSAPP_HTTP_SERVER_TIMEOUT_SECONDS, usually because the storage backend hangs")
    )
)]
pub async fn get_series_availability(
    State(state): State<HttpServerState>,
    access: Option<axum::Extension<crate::http::auth::AccessContext>>,
    Path(series_uuid): Path<String>,
    Query(query): Query<AvailabilityQuery>,
) -> Result<Json<Value>, AppError> {
    let state = state.with_access(access.map(|extension| extension.0));
    let metrics_registry = state.metrics.clone();
    let started = Instant::now();

    let result = async move {
        // Storage gets the canonical spelling: an upper-case or hyphen-less UUID is the same series
        let series_uuid = uuid::Uuid::from_str(&series_uuid)
            .map_err(|_| {
                AppError::bad_request(anyhow::anyhow!("Invalid UUID format: '{}'", series_uuid))
            })?
            .to_string();

        let (start_time, end_time) =
            parse_optional_time_bounds(Some(&query.start), Some(&query.end))?;
        let start_time = start_time.expect("validated required start time");
        let end_time = end_time.expect("validated required end time");
        let parsed_step_ms = match query.step.as_deref() {
            Some(step) => Some(promql_duration::parse_duration_millis(step).map_err(|e| {
                AppError::bad_request(anyhow::anyhow!("Invalid step duration: {}", e))
            })?),
            None => None,
        };

        let summary = state
            .storage
            .query_sensor_data_availability(&series_uuid, start_time, end_time, parsed_step_ms)
            .await?
            .ok_or_else(|| {
                AppError::not_found(anyhow::anyhow!(
                    "Series with UUID '{}' not found",
                    series_uuid
                ))
            })?;

        let sample_count = summary.sample_count;

        let (step_value, covered_buckets, total_buckets, coverage_ratio) =
            if let (Some(step), Some(step_ms)) = (query.step.as_deref(), parsed_step_ms) {
                let step_us = step_ms
                    .checked_mul(1000)
                    .ok_or_else(|| AppError::bad_request(anyhow::anyhow!("step is too large")))?;

                let start_us = crate::storage::common::datetime_to_micros(&start_time);
                let end_us = crate::storage::common::datetime_to_micros(&end_time);
                let window_us = end_us.checked_sub(start_us).ok_or_else(|| {
                    AppError::bad_request(anyhow::anyhow!("the time window is too large"))
                })?;
                let total = (window_us.div_euclid(step_us) + 1).max(1) as usize;
                let covered = summary.covered_buckets.unwrap_or(0);

                (
                    Some(step.to_string()),
                    Some(covered),
                    Some(total),
                    Some(covered as f64 / total as f64),
                )
            } else {
                (None, None, None, None)
            };

        Ok::<_, AppError>((
            Json(json!({
                "series_uuid": summary.sensor.uuid,
                "sensor_name": summary.sensor.name,
                "start": start_time.to_rfc3339(),
                "end": end_time.to_rfc3339(),
                "present": summary.sample_count > 0,
                "sample_count": summary.sample_count,
                "first_sample_at": summary.first_sample_at.map(|value| value.to_rfc3339()),
                "last_sample_at": summary.last_sample_at.map(|value| value.to_rfc3339()),
                "step": step_value,
                "covered_buckets": covered_buckets,
                "total_buckets": total_buckets,
                "coverage_ratio": coverage_ratio,
            })),
            sample_count,
        ))
    }
    .await;

    metrics_registry.observe_operation_result(
        "read",
        "get_series_availability",
        started.elapsed(),
        result.is_ok(),
    );
    if let Ok((_, sample_count)) = &result {
        metrics_registry.observe_series("read", "get_series_availability", 1);
        metrics_registry.observe_samples("read", "get_series_availability", *sample_count);
    }

    result.map(|(response, _)| response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_export_format_from_extension() {
        assert_eq!(
            ExportFormat::from_extension("json"),
            Some(ExportFormat::Senml)
        );
        assert_eq!(
            ExportFormat::from_extension("senml"),
            Some(ExportFormat::Senml)
        );
        assert_eq!(ExportFormat::from_extension("csv"), Some(ExportFormat::Csv));
        assert_eq!(
            ExportFormat::from_extension("jsonl"),
            Some(ExportFormat::Jsonl)
        );
        assert_eq!(
            ExportFormat::from_extension("ndjson"),
            Some(ExportFormat::Jsonl)
        );
        assert_eq!(
            ExportFormat::from_extension("arrow"),
            Some(ExportFormat::Arrow)
        );
        assert_eq!(
            ExportFormat::from_extension("ipc"),
            Some(ExportFormat::Arrow)
        );
        assert_eq!(ExportFormat::from_extension("txt"), None);
    }

    #[test]
    fn test_export_format_content_type() {
        assert_eq!(ExportFormat::Senml.content_type(), "application/json");
        assert_eq!(ExportFormat::Csv.content_type(), "text/csv");
        assert_eq!(ExportFormat::Jsonl.content_type(), "application/x-ndjson");
        assert_eq!(
            ExportFormat::Arrow.content_type(),
            "application/vnd.apache.arrow.stream"
        );
    }

    #[test]
    fn test_parse_datetime_string() {
        // Test basic ISO 8601 format
        let result = parse_datetime_string("2024-01-15T10:30:00Z");
        assert!(result.is_ok());

        // Test with fractional seconds
        let result = parse_datetime_string("2024-01-15T10:30:00.123Z");
        assert!(result.is_ok());

        // Test with timezone offset
        let result = parse_datetime_string("2024-01-15T10:30:00+01:00");
        assert!(result.is_ok());

        // Test with negative timezone offset
        let result = parse_datetime_string("2024-01-15T10:30:00-05:00");
        assert!(result.is_ok());

        // Test invalid format
        let result = parse_datetime_string("invalid-date");
        assert!(result.is_err());

        // Test malformed format
        let result = parse_datetime_string("2024-13-45T25:75:99Z");
        assert!(result.is_err());

        // Test date-only format (should succeed - hifitime treats as midnight)
        let result = parse_datetime_string("2024-01-15");
        assert!(result.is_ok(), "Date-only format should parse to midnight");
    }

    #[test]
    fn test_parse_datetime_timezone_conversion() {
        use crate::storage::common::datetime_to_micros;

        // Test that times in different timezones are properly converted to UTC microseconds
        let utc_time = parse_datetime_string("2024-01-15T10:30:00Z").unwrap();
        let plus_one_time = parse_datetime_string("2024-01-15T11:30:00+01:00").unwrap();
        let minus_five_time = parse_datetime_string("2024-01-15T05:30:00-05:00").unwrap();

        // All should be equal when converted to UTC microseconds
        let utc_micros = datetime_to_micros(&utc_time);
        let plus_one_micros = datetime_to_micros(&plus_one_time);
        let minus_five_micros = datetime_to_micros(&minus_five_time);

        assert_eq!(utc_micros, plus_one_micros);
        assert_eq!(utc_micros, minus_five_micros);
    }

    #[test]
    fn test_parse_datetime_precision() {
        use crate::storage::common::datetime_to_micros;

        // Test microsecond precision
        let base_time = parse_datetime_string("2024-01-15T10:30:00Z").unwrap();
        let with_millis = parse_datetime_string("2024-01-15T10:30:00.001Z").unwrap();

        let base_micros = datetime_to_micros(&base_time);
        let with_millis_micros = datetime_to_micros(&with_millis);

        // Should differ by 1000 microseconds (1 millisecond)
        assert_eq!(with_millis_micros - base_micros, 1000);
    }

    #[test]
    fn test_parse_datetime_edge_cases() {
        // Test leap year
        let result = parse_datetime_string("2024-02-29T00:00:00Z");
        assert!(result.is_ok(), "Should handle leap year correctly");

        // Test non-leap year (should fail)
        let result = parse_datetime_string("2023-02-29T00:00:00Z");
        assert!(
            result.is_err(),
            "Should reject invalid date in non-leap year"
        );

        // Test end of year
        let result = parse_datetime_string("2024-12-31T23:59:59Z");
        assert!(result.is_ok(), "Should handle end of year");
    }

    #[test]
    fn test_parse_duration_millis() {
        assert_eq!(
            promql_duration::parse_duration_millis("5m").unwrap(),
            300_000
        );
        assert_eq!(
            promql_duration::parse_duration_millis("1h30m").unwrap(),
            5_400_000
        );
        assert_eq!(
            promql_duration::parse_duration_millis("250ms").unwrap(),
            250
        );
        assert!(promql_duration::parse_duration_millis("bad").is_err());
        assert!(promql_duration::parse_duration_millis("0s").is_err());
        assert!(promql_duration::parse_duration_millis("0h0m").is_err());
    }

    #[test]
    fn test_prometheus_id_generation() {
        use crate::datamodel::{Sensor, SensorType, sensapp_vec::SensAppLabels, unit::Unit};
        use smallvec::smallvec;
        use uuid::Uuid;

        // Test with no labels
        let sensor_no_labels = Sensor::new(
            Uuid::new_v4(),
            "temperature".to_string(),
            SensorType::Float,
            Some(Unit::new("celsius".to_string(), None)),
            None,
        );

        let prometheus_id = if sensor_no_labels.labels.is_empty() {
            sensor_no_labels.name.clone()
        } else {
            let labels_str = sensor_no_labels
                .labels
                .iter()
                .map(|(k, v)| format!("{}=\"{}\"", k, v))
                .collect::<Vec<_>>()
                .join(",");
            format!("{}{{{}}}", sensor_no_labels.name, labels_str)
        };
        assert_eq!(prometheus_id, "temperature");

        // Test with single label
        let mut labels_single: SensAppLabels = smallvec![];
        labels_single.push(("location".to_string(), "office".to_string()));
        let sensor_single_label = Sensor::new(
            Uuid::new_v4(),
            "temperature".to_string(),
            SensorType::Float,
            Some(Unit::new("celsius".to_string(), None)),
            Some(labels_single),
        );

        let prometheus_id = if sensor_single_label.labels.is_empty() {
            sensor_single_label.name.clone()
        } else {
            let labels_str = sensor_single_label
                .labels
                .iter()
                .map(|(k, v)| format!("{}=\"{}\"", k, v))
                .collect::<Vec<_>>()
                .join(",");
            format!("{}{{{}}}", sensor_single_label.name, labels_str)
        };
        assert_eq!(prometheus_id, "temperature{location=\"office\"}");

        // Test with multiple labels (should be sorted)
        let mut labels_multiple: SensAppLabels = smallvec![];
        labels_multiple.push(("location".to_string(), "office".to_string()));
        labels_multiple.push(("device".to_string(), "sensor1".to_string()));
        let sensor_multiple_labels = Sensor::new(
            Uuid::new_v4(),
            "temperature".to_string(),
            SensorType::Float,
            Some(Unit::new("celsius".to_string(), None)),
            Some(labels_multiple),
        );

        let prometheus_id = if sensor_multiple_labels.labels.is_empty() {
            sensor_multiple_labels.name.clone()
        } else {
            let labels_str = sensor_multiple_labels
                .labels
                .iter()
                .map(|(k, v)| format!("{}=\"{}\"", k, v))
                .collect::<Vec<_>>()
                .join(",");
            format!("{}{{{}}}", sensor_multiple_labels.name, labels_str)
        };
        // Labels should be sorted by key (device comes before location)
        assert_eq!(
            prometheus_id,
            "temperature{device=\"sensor1\",location=\"office\"}"
        );
    }

    #[test]
    fn test_dcat_catalog_structure() {
        // Test metrics catalog structure
        let metrics_catalog = json!({
            "@context": {
                "dcat": "http://www.w3.org/ns/dcat#",
                "dct": "http://purl.org/dc/terms/",
                "foaf": "http://xmlns.com/foaf/0.1/",
                "sensor": "http://sensapp.io/ns/sensor#"
            },
            "@type": "dcat:Catalog",
            "@id": "sensapp_metrics_catalog",
            "dct:title": "SensApp Metrics Catalog",
            "dct:description": "Catalog of aggregated metrics available in SensApp platform",
            "dcat:dataset": [{
                "@type": "dcat:Dataset",
                "@id": "temperature",
                "dct:identifier": "metric:temperature",
                "dct:title": "temperature"
            }]
        });

        // Validate required DCAT fields are present
        assert_eq!(metrics_catalog["@type"], "dcat:Catalog");
        assert_eq!(metrics_catalog["@id"], "sensapp_metrics_catalog");
        assert!(metrics_catalog["dcat:dataset"].is_array());

        // Test series catalog structure
        let series_catalog = json!({
            "@context": {
                "dcat": "http://www.w3.org/ns/dcat#",
                "dct": "http://purl.org/dc/terms/",
                "foaf": "http://xmlns.com/foaf/0.1/"
            },
            "@type": "dcat:Catalog",
            "@id": "sensapp_series_catalog",
            "dct:title": "SensApp Series Catalog",
            "dct:description": "Catalog of available time series in SensApp platform",
            "dcat:dataset": [{
                "@type": "dcat:Dataset",
                "@id": "temperature{location=\"office\"}",
                "dct:identifier": "uuid-here",
                "dcat:distribution": [{
                    "@type": "dcat:Distribution",
                    "dcat:downloadURL": "/series/uuid-here?format=senml",
                    "dcat:mediaType": "application/senml+json",
                    "dct:format": "SenML JSON"
                }]
            }]
        });

        // Validate required DCAT fields are present
        assert_eq!(series_catalog["@type"], "dcat:Catalog");
        assert_eq!(series_catalog["@id"], "sensapp_series_catalog");
        assert!(series_catalog["dcat:dataset"].is_array());

        // Validate distribution format
        let distribution = &series_catalog["dcat:dataset"][0]["dcat:distribution"][0];
        assert_eq!(distribution["dcat:mediaType"], "application/senml+json");
        assert!(
            distribution["dcat:downloadURL"]
                .as_str()
                .unwrap()
                .starts_with("/series/")
        );
    }
}
