//! PostgreSQL storage backend for SensApp.
//!
//! This module is split into several submodules:
//! - `mod.rs` (this file): Core struct, connection, and StorageInstance trait implementation
//! - `queries.rs`: Single-sensor sample query methods
//! - `batch_queries.rs`: Optimized batch query methods for multiple sensors
//! - `matchers.rs`: Label matcher query building for Prometheus-style queries
//! - `postgresql_publishers.rs`: Value publishing functions
//! - `selector.rs`: Bulk read of the series of a selector
//!
//! The registration of sensors (`storage::pg_sensor_registration`) and the dictionary of strings
//! (`storage::pg_strings`) are shared with the TimescaleDB backend.

use super::{
    DEFAULT_QUERY_LIMIT, SensorAvailabilitySummary, StorageError, StorageInstance,
    common::{VALUE_TABLES, datetime_to_micros},
};
use crate::datamodel::sensapp_datetime::SensAppDateTimeExt;
use crate::datamodel::{
    Metric, SensAppDateTime, Sensor, SensorData, SensorType, TypedSamples, batch::Batch,
};
use crate::datamodel::{sensapp_vec::SensAppLabels, unit::Unit};
use anyhow::{Context, Result};
use async_trait::async_trait;
use smallvec::smallvec;
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{str::FromStr, sync::Arc};
use uuid::Uuid;

// Submodules with impl blocks for PostgresStorage
mod batch_queries;
mod matchers;
mod queries;
mod selector;

pub mod postgresql_publishers;

use super::pg_sensor_registration::register_sensors;
use super::pg_strings::ensure_string_ids;
use postgresql_publishers::*;

#[derive(Debug)]
pub struct PostgresStorage {
    pool: PgPool,
    /// Drop the samples that are stored already when writing, see `pg_samples`
    deduplicate_on_ingest: AtomicBool,
}

impl PostgresStorage {
    pub async fn connect(connection_string: &str) -> Result<Self> {
        let connect_options = PgConnectOptions::from_str(connection_string)
            .context("Failed to create postgres connection options")?;

        let max_connections = std::env::var("SENSAPP_PG_POOL_MAX_CONNECTIONS")
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(10);

        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            // Plan every statement with its parameters. sqlx prepares statements and PostgreSQL
            // reuses a generic plan after five executions, where an absent time bound is not known
            // to be absent: with a generic plan a week of 1.33 M samples took 31 ms with BRIN
            // instead of 3 ms (a sequential scan) and a read without bounds 312 ms instead of
            // 117 ms (a bitmap scan and a sort), whichever way the bounds are written. The planning
            // of a custom plan costs a fraction of a millisecond. Same setting as the TimescaleDB
            // backend, for another reason.
            .after_connect(|connection, _metadata| {
                Box::pin(async move {
                    sqlx::query("SET plan_cache_mode = force_custom_plan")
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            })
            .connect_with(crate::storage::pg_session::with_timeouts(
                connect_options,
                connection_string,
            ))
            .await
            .context("Failed to create postgres pool")?;

        Ok(Self {
            pool,
            deduplicate_on_ingest: AtomicBool::new(false),
        })
    }

    async fn get_sensor_metadata(&self, sensor_uuid: &str) -> Result<Option<(i64, Sensor)>> {
        let parsed_uuid = Uuid::from_str(sensor_uuid).context("Failed to parse sensor UUID")?;

        #[derive(sqlx::FromRow)]
        struct SensorRow {
            sensor_id: Option<i64>,
            uuid: Option<Uuid>,
            name: Option<String>,
            r#type: Option<String>,
            unit_name: Option<String>,
            unit_description: Option<String>,
        }

        let sensor_row = sqlx::query_as::<_, SensorRow>(
            r#"
            SELECT s.sensor_id AS sensor_id, s.uuid, s.name, s.type, u.name AS unit_name, u.description AS unit_description
            FROM sensors s
            LEFT JOIN units u ON s.unit = u.id
            WHERE s.uuid = $1
            "#,
        )
        .bind(parsed_uuid)
        .fetch_optional(&self.pool)
        .await?;

        let Some(sensor_row) = sensor_row else {
            return Ok(None);
        };

        let sensor_uuid = sensor_row.uuid.ok_or_else(|| {
            anyhow::Error::from(StorageError::missing_field(
                "UUID",
                None,
                sensor_row.name.as_deref(),
            ))
        })?;

        let sensor_name = sensor_row.name.ok_or_else(|| {
            anyhow::Error::from(StorageError::missing_field("name", Some(sensor_uuid), None))
        })?;

        let sensor_type_str = sensor_row.r#type.ok_or_else(|| {
            anyhow::Error::from(StorageError::missing_field(
                "type",
                Some(sensor_uuid),
                Some(&sensor_name),
            ))
        })?;

        let sensor_type = SensorType::from_str(&sensor_type_str).map_err(|e| {
            anyhow::Error::from(StorageError::invalid_data_format(
                &format!("Failed to parse sensor type '{}': {}", sensor_type_str, e),
                Some(sensor_uuid),
                Some(&sensor_name),
            ))
        })?;

        let unit = match (sensor_row.unit_name, sensor_row.unit_description) {
            (Some(name), description) => Some(Unit::new(name, description)),
            _ => None,
        };

        let sensor_id = sensor_row.sensor_id.ok_or_else(|| {
            anyhow::Error::from(StorageError::missing_field(
                "sensor_id",
                Some(sensor_uuid),
                Some(&sensor_name),
            ))
        })?;

        #[derive(sqlx::FromRow)]
        struct LabelRow {
            label_name: String,
            label_value: String,
        }

        let labels_rows: Vec<LabelRow> = sqlx::query_as(
            r#"
            SELECT lnd.name as label_name, ldd.description as label_value
            FROM labels l
            JOIN labels_name_dictionary lnd ON l.name = lnd.id
            JOIN labels_description_dictionary ldd ON l.description = ldd.id
            WHERE l.sensor_id = $1
            "#,
        )
        .bind(sensor_id)
        .fetch_all(&self.pool)
        .await?;

        let mut labels: SensAppLabels = smallvec![];
        for label_row in labels_rows {
            labels.push((label_row.label_name, label_row.label_value));
        }

        let sensor = Sensor::new(sensor_uuid, sensor_name, sensor_type, unit, Some(labels));

        Ok(Some((sensor_id, sensor)))
    }

    fn sensor_table_name(sensor_type: SensorType) -> &'static str {
        match sensor_type {
            SensorType::Integer => "integer_values",
            SensorType::Numeric => "numeric_values",
            SensorType::Float => "float_values",
            SensorType::String => "string_values",
            SensorType::Boolean => "boolean_values",
            SensorType::Location => "location_values",
            SensorType::Json => "json_values",
            SensorType::Blob => "blob_values",
        }
    }

    async fn query_sensor_data_latest_once(
        &self,
        sensor_uuid: &str,
        start_time: Option<SensAppDateTime>,
        end_time: Option<SensAppDateTime>,
    ) -> Result<crate::storage::common::LatestRead> {
        let Some((sensor_id, sensor)) = self.get_sensor_metadata(sensor_uuid).await? else {
            return Ok(crate::storage::common::LatestRead::Nothing);
        };

        let start_time_us = start_time.as_ref().map(datetime_to_micros);
        let end_time_us = end_time.as_ref().map(datetime_to_micros);
        let table_name = Self::sensor_table_name(sensor.sensor_type);

        let Some(latest_timestamp_us) = self
            .query_latest_timestamp_us(table_name, sensor_id, start_time_us, end_time_us)
            .await?
        else {
            return Ok(crate::storage::common::LatestRead::Nothing);
        };

        let samples = match sensor.sensor_type {
            SensorType::Integer => {
                self.query_integer_samples(
                    sensor_id,
                    Some(latest_timestamp_us),
                    Some(latest_timestamp_us),
                    Some(1),
                )
                .await?
            }
            SensorType::Numeric => {
                self.query_numeric_samples(
                    sensor_id,
                    Some(latest_timestamp_us),
                    Some(latest_timestamp_us),
                    Some(1),
                )
                .await?
            }
            SensorType::Float => {
                self.query_float_samples(
                    sensor_id,
                    Some(latest_timestamp_us),
                    Some(latest_timestamp_us),
                    Some(1),
                )
                .await?
            }
            SensorType::String => {
                self.query_string_samples(
                    sensor_id,
                    Some(latest_timestamp_us),
                    Some(latest_timestamp_us),
                    Some(1),
                )
                .await?
            }
            SensorType::Boolean => {
                self.query_boolean_samples(
                    sensor_id,
                    Some(latest_timestamp_us),
                    Some(latest_timestamp_us),
                    Some(1),
                )
                .await?
            }
            SensorType::Location => {
                self.query_location_samples(
                    sensor_id,
                    Some(latest_timestamp_us),
                    Some(latest_timestamp_us),
                    Some(1),
                )
                .await?
            }
            SensorType::Json => {
                self.query_json_samples(
                    sensor_id,
                    Some(latest_timestamp_us),
                    Some(latest_timestamp_us),
                    Some(1),
                )
                .await?
            }
            SensorType::Blob => {
                self.query_blob_samples(
                    sensor_id,
                    Some(latest_timestamp_us),
                    Some(latest_timestamp_us),
                    Some(1),
                )
                .await?
            }
        };
        // The samples of that time were deleted between the two statements
        if samples.is_empty() {
            return Ok(crate::storage::common::LatestRead::Raced);
        }

        Ok(crate::storage::common::LatestRead::Found(Box::new(
            SensorData::new(sensor, samples),
        )))
    }

    async fn query_latest_timestamp_us(
        &self,
        table_name: &'static str,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
    ) -> Result<Option<i64>> {
        let sql = format!(
            r#"
            SELECT MAX(timestamp_us) AS timestamp_us
            FROM {table_name}
            WHERE sensor_id = $1
            AND timestamp_us >= COALESCE($2::BIGINT, -9223372036854775807)
            AND timestamp_us <= COALESCE($3::BIGINT, 9223372036854775807)
            "#
        );

        let timestamp_us: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(sensor_id)
            .bind(start_time)
            .bind(end_time)
            .fetch_one(&self.pool)
            .await?;

        Ok(timestamp_us)
    }

    async fn query_availability_summary_native(
        &self,
        table_name: &'static str,
        sensor_id: i64,
        sensor: Sensor,
        start_time: i64,
        end_time: i64,
        step_ms: Option<i64>,
    ) -> Result<SensorAvailabilitySummary> {
        #[derive(sqlx::FromRow)]
        struct Row {
            sample_count: i64,
            first_sample_at: Option<i64>,
            last_sample_at: Option<i64>,
            covered_buckets: Option<i64>,
        }

        let row: Row = if let Some(step_ms) = step_ms {
            let step_us = step_ms.checked_mul(1000).context("step is too large")?;
            let sql = format!(
                r#"
                SELECT
                    COUNT(*)::bigint AS sample_count,
                    MIN(timestamp_us) AS first_sample_at,
                    MAX(timestamp_us) AS last_sample_at,
                    COUNT(DISTINCT ((timestamp_us - $1) / $2))::bigint AS covered_buckets
                FROM {table_name}
                WHERE sensor_id = $3
                AND timestamp_us >= $4
                AND timestamp_us <= $5
                "#
            );

            sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(start_time)
                .bind(step_us)
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .fetch_one(&self.pool)
                .await?
        } else {
            let sql = format!(
                r#"
                SELECT
                    COUNT(*)::bigint AS sample_count,
                    MIN(timestamp_us) AS first_sample_at,
                    MAX(timestamp_us) AS last_sample_at,
                    NULL::bigint AS covered_buckets
                FROM {table_name}
                WHERE sensor_id = $1
                AND timestamp_us >= $2
                AND timestamp_us <= $3
                "#
            );

            sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .fetch_one(&self.pool)
                .await?
        };

        Ok(SensorAvailabilitySummary {
            sensor,
            sample_count: row.sample_count.max(0) as usize,
            first_sample_at: row
                .first_sample_at
                .map(SensAppDateTime::from_unix_microseconds_i64),
            last_sample_at: row
                .last_sample_at
                .map(SensAppDateTime::from_unix_microseconds_i64),
            covered_buckets: row.covered_buckets.map(|value| value.max(0) as usize),
        })
    }
}

#[async_trait]
impl StorageInstance for PostgresStorage {
    async fn create_or_migrate(&self) -> Result<()> {
        crate::storage::pg_session::run_migrations(
            &self.pool,
            &sqlx::migrate!("src/storage/postgresql/migrations"),
        )
        .await
    }
    async fn publish(&self, batch: Arc<Batch>) -> Result<()> {
        crate::storage::common::retry_publish(|| self.publish_once(&batch)).await
    }

    async fn vacuum(&self) -> Result<()> {
        let mut connection = crate::storage::pg_session::maintenance_connection(&self.pool).await?;
        sqlx::query("VACUUM")
            .execute(&mut connection)
            .await
            .context("Failed to vacuum database")?;

        Ok(())
    }

    async fn set_deduplicate_on_ingest(&self, enabled: bool) -> Result<()> {
        self.deduplicate_on_ingest.store(enabled, Ordering::Relaxed);
        Ok(())
    }

    async fn deduplicate_samples(&self) -> Result<u64> {
        // One statement per table, each atomic: a table that is done stays done if a later one
        // fails. Within a group of equal samples the first one written is kept. `(tableoid, ctid)`
        // identifies a row of a partitioned table; the table names and the columns come from
        // static lists.
        let mut connection = crate::storage::pg_session::maintenance_connection(&self.pool).await?;
        let mut removed = 0;
        for table in VALUE_TABLES {
            let columns = crate::storage::common::duplicate_key_columns(table, "timestamp_us");
            let sql = format!(
                "DELETE FROM {table} WHERE (tableoid, ctid) IN (\
                   SELECT tableoid, ctid FROM (\
                     SELECT tableoid, ctid, \
                            row_number() OVER (PARTITION BY {columns} ORDER BY ctid) AS duplicate_rank \
                     FROM {table}) ranked \
                   WHERE duplicate_rank > 1)"
            );
            removed += sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut connection)
                .await
                .with_context(|| format!("Failed to remove the duplicate samples of {table}"))?
                .rows_affected();
        }
        Ok(removed)
    }

    async fn delete_series(&self, sensor_uuid: &str) -> Result<bool> {
        let parsed_uuid = Uuid::from_str(sensor_uuid).context("Failed to parse sensor UUID")?;
        crate::storage::pg_sensor_registration::delete_series(&self.pool, parsed_uuid, false).await
    }

    async fn delete_series_samples(
        &self,
        sensor_uuid: &str,
        start_time: SensAppDateTime,
        end_time: SensAppDateTime,
    ) -> Result<Option<u64>> {
        let Some((sensor_id, sensor)) = self.get_sensor_metadata(sensor_uuid).await? else {
            return Ok(None);
        };

        let table = match sensor.sensor_type {
            SensorType::Integer => "integer_values",
            SensorType::Numeric => "numeric_values",
            SensorType::Float => "float_values",
            SensorType::String => "string_values",
            SensorType::Boolean => "boolean_values",
            SensorType::Location => "location_values",
            SensorType::Json => "json_values",
            SensorType::Blob => "blob_values",
        };
        // `table` comes from the match above
        let result = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE sensor_id = $1 AND timestamp_us BETWEEN $2 AND $3"
        )))
        .bind(sensor_id)
        .bind(datetime_to_micros(&start_time))
        .bind(datetime_to_micros(&end_time))
        .execute(&self.pool)
        .await?;

        Ok(Some(result.rows_affected()))
    }

    async fn list_series(
        &self,
        metric_filter: Option<&str>,
        limit: Option<usize>,
        bookmark: Option<&str>,
    ) -> Result<crate::storage::ListSeriesResult> {
        #[derive(sqlx::FromRow)]
        struct SensorRow {
            sensor_id: Option<i64>,
            uuid: Option<Uuid>,
            name: Option<String>,
            r#type: Option<String>,
            unit_name: Option<String>,
            unit_description: Option<String>,
            labels: Option<sqlx::types::Json<HashMap<String, String>>>,
        }

        // Parse bookmark as sensor_id
        let bookmark_id: Option<i64> = if let Some(bookmark_str) = bookmark {
            Some(bookmark_str.parse::<i64>().map_err(|e| {
                anyhow::Error::from(StorageError::invalid_data_format(
                    &format!("Invalid bookmark format: {}", e),
                    None,
                    None,
                ))
            })?)
        } else {
            None
        };

        // Validate and apply limit
        let effective_limit = limit
            .unwrap_or(crate::storage::DEFAULT_LIST_SERIES_LIMIT)
            .min(crate::storage::MAX_LIST_SERIES_LIMIT);
        let fetch_limit = effective_limit.saturating_add(1);

        // Query sensors with their metadata using the catalog view, optionally filtered by metric name
        // Use bookmark for cursor-based pagination (sensor_id > bookmark)
        let sensor_rows: Vec<SensorRow> = sqlx::query_as(
            r#"
            SELECT sensor_id, uuid, name, type, unit_name, unit_description, labels
            FROM sensor_catalog_view
            WHERE ($1::TEXT IS NULL OR name = $1)
              AND ($2::BIGINT IS NULL OR sensor_id > $2)
            ORDER BY sensor_id ASC
            LIMIT $3
            "#,
        )
        .bind(metric_filter)
        .bind(bookmark_id)
        .bind(fetch_limit as i64)
        .fetch_all(&self.pool)
        .await?;

        let has_more = sensor_rows.len() > effective_limit;
        let mut sensors = Vec::new();
        let mut last_sensor_id: Option<i64> = None;

        for sensor_row in sensor_rows.into_iter().take(effective_limit) {
            // Keep track of the last sensor_id for bookmark
            last_sensor_id = sensor_row.sensor_id;

            let sensor_uuid = sensor_row
                .uuid
                .ok_or_else(|| {
                    StorageError::missing_field("UUID", None, sensor_row.name.as_deref())
                })
                .map_err(anyhow::Error::from)?;

            let sensor_name = sensor_row
                .name
                .ok_or_else(|| StorageError::missing_field("name", Some(sensor_uuid), None))
                .map_err(anyhow::Error::from)?;

            let sensor_type_str = sensor_row
                .r#type
                .ok_or_else(|| {
                    StorageError::missing_field("type", Some(sensor_uuid), Some(&sensor_name))
                })
                .map_err(anyhow::Error::from)?;

            let sensor_type = SensorType::from_str(&sensor_type_str).map_err(|e| {
                anyhow::Error::from(StorageError::invalid_data_format(
                    &format!("Failed to parse sensor type '{}': {}", sensor_type_str, e),
                    Some(sensor_uuid),
                    Some(&sensor_name),
                ))
            })?;

            let unit = match (sensor_row.unit_name, sensor_row.unit_description) {
                (Some(name), description) => Some(Unit::new(name, description)),
                _ => None,
            };

            let labels: Option<SensAppLabels> = if let Some(labels_json) = sensor_row.labels {
                let mut labels: SensAppLabels = smallvec![];
                for (label_name, label_value) in labels_json.0 {
                    labels.push((label_name, label_value));
                }

                Some(labels)
            } else {
                None
            };

            let sensor = Sensor::new(sensor_uuid, sensor_name, sensor_type, unit, labels);

            sensors.push(sensor);
        }

        // Determine if there's a next page based on whether we got the full limit
        // If we got exactly the limit, there might be more pages, so return the last sensor_id as bookmark
        let next_bookmark = if has_more {
            last_sensor_id.map(|id| id.to_string())
        } else {
            None
        };

        Ok(crate::storage::ListSeriesResult {
            series: sensors,
            bookmark: next_bookmark,
        })
    }

    async fn list_metrics(&self) -> Result<Vec<crate::datamodel::Metric>> {
        #[derive(sqlx::FromRow)]
        struct MetricsRow {
            metric_name: Option<String>,
            r#type: Option<String>,
            unit_name: Option<String>,
            unit_description: Option<String>,
            series_count: Option<i64>,
            label_keys: Option<Vec<String>>,
        }

        // Query metrics summary using the view
        let metrics_rows: Vec<MetricsRow> = sqlx::query_as(
            r#"
            SELECT metric_name, type, unit_name, unit_description, series_count, label_keys
            FROM metrics_summary
            ORDER BY metric_name ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        let mut metrics = Vec::new();

        for metrics_row in metrics_rows {
            let metric_name = metrics_row.metric_name.ok_or_else(|| {
                anyhow::Error::from(StorageError::missing_field("metric_name", None, None))
            })?;

            let sensor_type_str = metrics_row.r#type.ok_or_else(|| {
                anyhow::Error::from(StorageError::missing_field(
                    "type",
                    None,
                    Some(&metric_name),
                ))
            })?;

            let sensor_type = SensorType::from_str(&sensor_type_str).map_err(|e| {
                anyhow::Error::from(StorageError::invalid_data_format(
                    &format!("Failed to parse sensor type '{}': {}", sensor_type_str, e),
                    None,
                    Some(&metric_name),
                ))
            })?;

            let unit = match (metrics_row.unit_name, metrics_row.unit_description) {
                (Some(name), description) => Some(Unit::new(name, description)),
                _ => None,
            };

            let series_count = metrics_row.series_count.ok_or_else(|| {
                anyhow::Error::from(StorageError::missing_field(
                    "series_count",
                    None,
                    Some(&metric_name),
                ))
            })?;

            // Handle optional label_keys array
            let label_keys = metrics_row.label_keys.unwrap_or_default();

            let metric = Metric::new(metric_name, sensor_type, unit, series_count, label_keys);

            metrics.push(metric);
        }

        Ok(metrics)
    }

    async fn query_sensor_data(
        &self,
        sensor_uuid: &str,
        start_time: Option<SensAppDateTime>,
        end_time: Option<SensAppDateTime>,
        limit: Option<usize>,
    ) -> Result<Option<crate::datamodel::SensorData>> {
        let Some((sensor_id, sensor)) = self.get_sensor_metadata(sensor_uuid).await? else {
            return Ok(None);
        };

        let start_time_us = start_time.as_ref().map(datetime_to_micros);
        let end_time_us = end_time.as_ref().map(datetime_to_micros);

        // Query samples based on sensor type (methods defined in queries.rs)
        let samples = match sensor.sensor_type {
            SensorType::Integer => {
                self.query_integer_samples(sensor_id, start_time_us, end_time_us, limit)
                    .await?
            }
            SensorType::Numeric => {
                self.query_numeric_samples(sensor_id, start_time_us, end_time_us, limit)
                    .await?
            }
            SensorType::Float => {
                self.query_float_samples(sensor_id, start_time_us, end_time_us, limit)
                    .await?
            }
            SensorType::String => {
                self.query_string_samples(sensor_id, start_time_us, end_time_us, limit)
                    .await?
            }
            SensorType::Boolean => {
                self.query_boolean_samples(sensor_id, start_time_us, end_time_us, limit)
                    .await?
            }
            SensorType::Location => {
                self.query_location_samples(sensor_id, start_time_us, end_time_us, limit)
                    .await?
            }
            SensorType::Json => {
                self.query_json_samples(sensor_id, start_time_us, end_time_us, limit)
                    .await?
            }
            SensorType::Blob => {
                self.query_blob_samples(sensor_id, start_time_us, end_time_us, limit)
                    .await?
            }
        };

        Ok(Some(SensorData::new(sensor, samples)))
    }

    async fn query_sensor_data_advanced(
        &self,
        sensor_uuid: &str,
        options: &crate::storage::SensorDataQueryOptions,
    ) -> Result<Option<SensorData>> {
        options.validate()?;

        if let (Some(step_ms), Some(aggregation)) = (options.step_ms, options.aggregation) {
            if let Some((sensor_id, mut sensor)) = self.get_sensor_metadata(sensor_uuid).await? {
                let start_time_us = options.start_time.as_ref().map(datetime_to_micros);
                let end_time_us = options.end_time.as_ref().map(datetime_to_micros);
                let origin_us = start_time_us.unwrap_or(0);

                let samples = match sensor.sensor_type {
                    SensorType::Integer => {
                        self.query_integer_samples_aggregated(
                            sensor_id,
                            start_time_us,
                            end_time_us,
                            step_ms,
                            origin_us,
                            aggregation,
                            options.limit,
                        )
                        .await?
                    }
                    SensorType::Numeric => {
                        self.query_numeric_samples_aggregated(
                            sensor_id,
                            start_time_us,
                            end_time_us,
                            step_ms,
                            origin_us,
                            aggregation,
                            options.limit,
                        )
                        .await?
                    }
                    SensorType::Float => {
                        self.query_float_samples_aggregated(
                            sensor_id,
                            start_time_us,
                            end_time_us,
                            step_ms,
                            origin_us,
                            aggregation,
                            options.limit,
                        )
                        .await?
                    }
                    SensorType::Boolean => {
                        let read = crate::storage::selector::AggregatedRead {
                            start_us: start_time_us,
                            end_us: end_time_us,
                            step_ms,
                            aggregation,
                        };
                        let limit = options.limit.unwrap_or(DEFAULT_QUERY_LIMIT);
                        crate::storage::selector::read_aggregated_one(
                            self,
                            SensorType::Boolean,
                            sensor_id,
                            &read,
                            limit,
                        )
                        .await?
                    }
                    _ => {
                        let raw = self
                            .query_sensor_data(
                                sensor_uuid,
                                options.start_time,
                                options.end_time,
                                options.limit,
                            )
                            .await?;
                        return raw
                            .map(|sensor_data| {
                                crate::storage::common::apply_query_options(sensor_data, options)
                            })
                            .transpose();
                    }
                };

                sensor.sensor_type = match &samples {
                    TypedSamples::Integer(_) => SensorType::Integer,
                    TypedSamples::Numeric(_) => SensorType::Numeric,
                    TypedSamples::Float(_) => SensorType::Float,
                    _ => sensor.sensor_type,
                };
                if aggregation.output_is_count() {
                    sensor.unit = None;
                }

                let query_options = crate::storage::SensorDataQueryOptions {
                    start_time: options.start_time,
                    end_time: options.end_time,
                    limit: options.limit,
                    step_ms: None,
                    aggregation: None,
                    simplify: options.simplify,
                };

                let sensor_data = SensorData::new(sensor, samples);
                return crate::storage::common::apply_query_options(sensor_data, &query_options)
                    .map(Some);
            }

            return Ok(None);
        }

        let raw = self
            .query_sensor_data(
                sensor_uuid,
                options.start_time,
                options.end_time,
                options.limit,
            )
            .await?;

        raw.map(|sensor_data| crate::storage::common::apply_query_options(sensor_data, options))
            .transpose()
    }

    async fn query_sensor_data_latest(
        &self,
        sensor_uuid: &str,
        start_time: Option<SensAppDateTime>,
        end_time: Option<SensAppDateTime>,
    ) -> Result<Option<SensorData>> {
        // A delete between the two statements of a try is not a missing series: try again
        for _ in 0..crate::storage::common::LATEST_ATTEMPTS {
            match self
                .query_sensor_data_latest_once(sensor_uuid, start_time, end_time)
                .await?
            {
                crate::storage::common::LatestRead::Found(data) => return Ok(Some(*data)),
                crate::storage::common::LatestRead::Nothing => return Ok(None),
                crate::storage::common::LatestRead::Raced => {}
            }
        }
        Ok(None)
    }

    async fn query_sensor_data_availability(
        &self,
        sensor_uuid: &str,
        start_time: SensAppDateTime,
        end_time: SensAppDateTime,
        step_ms: Option<i64>,
    ) -> Result<Option<SensorAvailabilitySummary>> {
        let Some((sensor_id, sensor)) = self.get_sensor_metadata(sensor_uuid).await? else {
            return Ok(None);
        };

        let summary = self
            .query_availability_summary_native(
                Self::sensor_table_name(sensor.sensor_type),
                sensor_id,
                sensor,
                datetime_to_micros(&start_time),
                datetime_to_micros(&end_time),
                step_ms,
            )
            .await?;

        Ok(Some(summary))
    }

    async fn query_sensors_by_labels(
        &self,
        matchers: &[super::LabelMatcher],
        start_time: Option<SensAppDateTime>,
        end_time: Option<SensAppDateTime>,
        limit: Option<usize>,
        numeric_only: bool,
    ) -> Result<Vec<SensorData>> {
        // If no matchers, return empty result (Prometheus behavior)
        if matchers.is_empty() {
            return Ok(Vec::new());
        }

        // Separate name matchers (__name__) from label matchers
        let (name_matchers, label_matchers): (Vec<_>, Vec<_>) =
            matchers.iter().partition(|m| m.is_name_matcher());

        // Find matching sensors with full metadata (optimized: 2 queries instead of N+1)
        let sensors = self
            .find_sensors_by_matchers(&name_matchers, &label_matchers, numeric_only, None)
            .await?;

        if sensors.is_empty() {
            return Ok(Vec::new());
        }

        // Convert datetime to microseconds for batch queries
        let start_time_us = start_time.as_ref().map(datetime_to_micros);
        let end_time_us = end_time.as_ref().map(datetime_to_micros);

        // Combine sensors with their samples
        let mut samples_map = self
            .batch_query_samples(&sensors, start_time_us, end_time_us, limit)
            .await?;

        // Combine sensors with their samples
        let results: Vec<SensorData> = sensors
            .into_iter()
            .map(|(sensor_id, sensor)| {
                let samples = samples_map
                    .remove(&sensor_id)
                    .unwrap_or_else(|| TypedSamples::Float(smallvec![]));
                SensorData::new(sensor, samples)
            })
            .collect();

        Ok(results)
    }

    async fn query_selector(
        &self,
        matchers: &[super::LabelMatcher],
        start_time: Option<SensAppDateTime>,
        end_time: Option<SensAppDateTime>,
        numeric_only: bool,
        max_series: usize,
        max_samples: usize,
    ) -> Result<super::SelectorRead> {
        crate::storage::selector::read_selector_in_bulk(
            self,
            matchers,
            start_time,
            end_time,
            numeric_only,
            max_series,
            max_samples,
        )
        .await
    }

    async fn query_selector_aggregated(
        &self,
        matchers: &[super::LabelMatcher],
        options: &super::SensorDataQueryOptions,
        max_series: usize,
        max_samples: usize,
    ) -> Result<super::SelectorRead> {
        crate::storage::selector::read_aggregated_selector_in_bulk(
            self,
            matchers,
            options,
            max_series,
            max_samples,
        )
        .await
    }

    /// Health check for PostgreSQL storage
    /// Executes a simple SELECT 1 query to verify database connectivity
    async fn health_check(&self) -> Result<()> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .context("PostgreSQL health check failed")?;
        Ok(())
    }

    /// Clean up all test data from the database
    /// This removes all sensor data but keeps the schema intact
    /// Uses DELETE statements in dependency order to avoid foreign key conflicts
    #[cfg(any(test, feature = "test-utils"))]
    async fn cleanup_test_data(&self) -> Result<()> {
        // Use a transaction to ensure atomicity
        let mut tx = self.pool.begin().await?;

        // Step 1: Delete all value tables (they reference sensors but nothing references them)
        sqlx::query("DELETE FROM blob_values")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM json_values")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM location_values")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM boolean_values")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM string_values")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM float_values")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM numeric_values")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM integer_values")
            .execute(&mut *tx)
            .await?;

        // Step 2: Delete labels (references sensors and dictionaries)
        sqlx::query("DELETE FROM labels").execute(&mut *tx).await?;

        // Step 3: Delete sensors (references units, but we'll preserve units for tests)
        sqlx::query("DELETE FROM sensors").execute(&mut *tx).await?;

        // Step 4: Delete dictionary tables (but preserve units for test data)
        sqlx::query("DELETE FROM strings_values_dictionary")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM labels_description_dictionary")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM labels_name_dictionary")
            .execute(&mut *tx)
            .await?;

        // Note: We preserve the units table to avoid foreign key violations in tests
        // But we need to ensure common test units exist

        // Insert common test units if they don't exist (using ON CONFLICT DO NOTHING for idempotency)
        sqlx::query("INSERT INTO units (name, description) VALUES ('°C', 'Celsius') ON CONFLICT ((md5(name))) DO NOTHING")
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO units (name, description) VALUES ('%', 'Percentage') ON CONFLICT ((md5(name))) DO NOTHING")
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO units (name, description) VALUES ('m', 'Meters') ON CONFLICT ((md5(name))) DO NOTHING")
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO units (name, description) VALUES ('kg', 'Kilograms') ON CONFLICT ((md5(name))) DO NOTHING")
            .execute(&mut *tx).await?;

        // Reset sequences for clean test data
        sqlx::query("ALTER SEQUENCE sensors_sensor_id_seq RESTART WITH 1")
            .execute(&mut *tx)
            .await?;
        sqlx::query("ALTER SEQUENCE strings_values_dictionary_id_seq RESTART WITH 1")
            .execute(&mut *tx)
            .await?;
        sqlx::query("ALTER SEQUENCE labels_description_dictionary_id_seq RESTART WITH 1")
            .execute(&mut *tx)
            .await?;
        sqlx::query("ALTER SEQUENCE labels_name_dictionary_id_seq RESTART WITH 1")
            .execute(&mut *tx)
            .await?;

        tx.commit()
            .await
            .context("Failed to commit test data cleanup transaction")?;

        Ok(())
    }
}

impl PostgresStorage {
    async fn publish_once(&self, batch: &Batch) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        // The connections plan every statement with its parameters (see `connect`), which suits
        // the reads. A write is `INSERT .. SELECT unnest($1, $2, $3)` over thousands of values:
        // planning those as constants again at every batch took 200 ms, and the load of 1.33 M
        // samples 50 s instead of 19 s. Back to the default for this transaction only.
        sqlx::query("SET LOCAL plan_cache_mode = auto")
            .execute(&mut *transaction)
            .await?;
        let sensors: Vec<&crate::datamodel::Sensor> = batch
            .sensors
            .iter()
            .map(|single_sensor_batch| single_sensor_batch.sensor.as_ref())
            .collect();
        let sensor_ids = register_sensors(&mut transaction, &sensors, &[]).await?;

        let mut guards = Vec::with_capacity(batch.sensors.len());
        for single_sensor_batch in batch.sensors.as_ref() {
            let sensor_id = *sensor_ids
                .get(&single_sensor_batch.sensor.uuid)
                .context("a sensor of the batch was not registered")?;
            guards.push((sensor_id, single_sensor_batch.samples.read().await));
        }
        let samples: Vec<(i64, &TypedSamples)> = guards
            .iter()
            .map(|(sensor_id, guard)| (*sensor_id, &**guard))
            .collect();

        // Deduplicating: one writer at a time per series, see `lock_series`
        let deduplicate = self.deduplicate_on_ingest.load(Ordering::Relaxed);
        if deduplicate {
            let ids: Vec<i64> = samples.iter().map(|(sensor_id, _)| *sensor_id).collect();
            crate::storage::pg_samples::lock_series(&mut transaction, &ids).await?;
        }
        // The ids of all the distinct strings of the batch, then all the samples, in bulk
        let strings: std::collections::BTreeSet<&str> = samples
            .iter()
            .filter_map(|(_, samples)| match samples {
                TypedSamples::String(values) => Some(values),
                _ => None,
            })
            .flatten()
            .map(|sample| sample.value.as_str())
            .collect();
        let string_ids = ensure_string_ids(&mut transaction, strings).await?;

        if deduplicate {
            crate::storage::pg_samples::prefer_hash_join(&mut transaction).await?;
        }
        publish_numeric_samples(&mut transaction, &samples, deduplicate).await?;
        publish_string_samples(&mut transaction, &samples, &string_ids, deduplicate).await?;
        for (sensor_id, samples) in samples {
            self.publish_other_values(&mut transaction, sensor_id, samples, deduplicate)
                .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    /// The types that are not written in bulk: booleans, locations, json and blobs. The numeric
    /// types and the strings were written by `publish_numeric_samples` and `publish_string_samples`.
    async fn publish_other_values(
        &self,
        transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        sensor_id: i64,
        samples: &TypedSamples,
        deduplicate: bool,
    ) -> Result<()> {
        match samples {
            TypedSamples::Integer(_)
            | TypedSamples::Numeric(_)
            | TypedSamples::Float(_)
            | TypedSamples::String(_) => {}
            TypedSamples::Boolean(values) => {
                publish_boolean_values(transaction, sensor_id, values, deduplicate).await?;
            }
            TypedSamples::Location(values) => {
                publish_location_values(transaction, sensor_id, values, deduplicate).await?;
            }
            TypedSamples::Blob(values) => {
                publish_blob_values(transaction, sensor_id, values, deduplicate).await?;
            }
            TypedSamples::Json(values) => {
                publish_json_values(transaction, sensor_id, values, deduplicate).await?;
            }
        }

        Ok(())
    }
}

// Unit tests are covered by the integration tests in tests/crud_dcat_api.rs
// which test the full end-to-end functionality including the HTTP endpoints
