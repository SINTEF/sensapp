use super::sqlite_publishers::*;
use super::sqlite_utilities::{ensure_string_values, register_sensors};
use super::storage_query_helpers::{
    sqlite_bucketed_cte, sqlite_first_last_query, sqlite_float_expression, sqlite_group_by_clause,
    sqlite_integer_expression,
};
use crate::datamodel::batch::{Batch, SingleSensorBatch};
use crate::datamodel::sensapp_datetime::SensAppDateTimeExt;
use crate::datamodel::unit::Unit;
use crate::datamodel::{
    Metric, Sample, SensAppDateTime, Sensor, SensorData, SensorType, TypedSamples,
    sensapp_vec::SensAppLabels,
};
use crate::storage::{
    Aggregation, DEFAULT_LIST_SERIES_LIMIT, DEFAULT_QUERY_LIMIT, MAX_LIST_SERIES_LIMIT,
    SensorAvailabilitySummary, SensorDataQueryOptions, StorageError, StorageInstance,
    common::{VALUE_TABLES, datetime_to_micros},
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use geo::Point;
use rust_decimal::Decimal;
use serde_json::Value as JsonValue;
use smallvec::smallvec;
use sqlx::{Sqlite, Transaction};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::collections::{BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use uuid::Uuid;

// SQLite implementation
#[derive(Debug)]
pub struct SqliteStorage {
    /// The reads
    pub(super) pool: SqlitePool,
    /// The writes, one connection: SQLite has one writer at a time, so the writers of this
    /// process wait for their turn in the pool, in order, instead of holding a connection of the
    /// readers while they wait for the lock (`busy_timeout`). Under 16 writers, a read took 43 ms
    /// instead of under 1 ms. An in-memory database is one connection's, so it shares `pool`.
    write_pool: SqlitePool,
    /// Drop the samples that are stored already when writing, see `sqlite_publishers`
    deduplicate_on_ingest: AtomicBool,
}

impl SqliteStorage {
    pub async fn connect(connection_string: &str) -> Result<Self> {
        let connect_options = SqliteConnectOptions::from_str(connection_string)
            .context("Failed to create sqlite connection options")?
            // Create the database file if it doesn't exist
            .create_if_missing(true)
            // The Wall mode should perform better for SensApp
            // It is the default in sqlx, but we want to make sure it stays that way
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            // Foreign keys have a performance impact, they are disabled by default
            // in SQLite, but we want to make sure they stay disabled.
            .foreign_keys(false)
            // Set a busy timeout of 5 seconds
            .busy_timeout(Duration::from_secs(5))
            // Enable REGEXP support using Rust's regex crate
            // This registers a regexp() function so we can use `col REGEXP 'pattern'` in SQL
            .with_regexp();

        let in_memory =
            connection_string.contains(":memory:") || connection_string.contains("mode=memory");
        let pool = sqlx::SqlitePool::connect_with(connect_options.clone())
            .await
            .context("Failed to create sqlite pool")?;
        let write_pool = if in_memory {
            pool.clone()
        } else {
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(connect_options)
                .await
                .context("Failed to create the sqlite write pool")?
        };

        Ok(Self {
            pool,
            write_pool,
            deduplicate_on_ingest: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl StorageInstance for SqliteStorage {
    async fn create_or_migrate(&self) -> Result<()> {
        // Implement schema creation or migration logic here
        sqlx::migrate!("src/storage/sqlite/migrations")
            .run(&self.write_pool)
            .await
            .context("Failed to migrate database")?;

        Ok(())
    }
    async fn publish(&self, batch: Arc<Batch>) -> Result<()> {
        // IMMEDIATE takes the write lock when the transaction starts, so concurrent writers wait
        // for each other (the busy timeout). A deferred transaction reads first, and when another
        // writer commits in between, its first write fails at once with "database is locked",
        // whatever the busy timeout.
        let mut transaction = self.write_pool.begin_with("BEGIN IMMEDIATE").await?;

        // The sensors and the strings of the whole batch are registered first, with a few
        // statements, see `sqlite_utilities`.
        let sensors: Vec<&Sensor> = batch
            .sensors
            .iter()
            .map(|single_sensor_batch| single_sensor_batch.sensor.as_ref())
            .collect();
        let sensor_ids = register_sensors(&mut transaction, &sensors).await?;
        let mut strings: BTreeSet<String> = BTreeSet::new();
        for single_sensor_batch in batch.sensors.as_ref() {
            if let TypedSamples::String(samples) = &*single_sensor_batch.samples.read().await {
                strings.extend(samples.iter().map(|sample| sample.value.clone()));
            }
        }
        let string_ids = ensure_string_values(
            &mut transaction,
            strings.iter().map(String::as_str).collect(),
        )
        .await?;

        for single_sensor_batch in batch.sensors.as_ref() {
            let sensor_id = sensor_ids[&single_sensor_batch.sensor.uuid];
            self.publish_single_sensor_batch(
                &mut transaction,
                single_sensor_batch,
                sensor_id,
                &string_ids,
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    async fn vacuum(&self) -> Result<()> {
        // Vacuum the SQLite database to reclaim space and optimize performance
        sqlx::query("VACUUM")
            .execute(&self.write_pool)
            .await
            .context("Failed to vacuum database")?;
        Ok(())
    }

    async fn set_deduplicate_on_ingest(&self, enabled: bool) -> Result<()> {
        self.deduplicate_on_ingest.store(enabled, Ordering::Relaxed);
        Ok(())
    }

    async fn deduplicate_samples(&self) -> Result<u64> {
        // One statement per series, each its own transaction: one statement per table held the
        // write lock for 0.9 s per million rows, and the writes of other processes fail after
        // the 5 s of `busy_timeout`. The first row written (the smallest rowid) of each group
        // of equal samples is kept. The table names and the columns come from static lists.
        let mut removed = 0;
        for table in VALUE_TABLES {
            let columns = crate::storage::common::duplicate_key_columns(table, "timestamp_us");
            let sensor_ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT DISTINCT sensor_id FROM {table}"
            )))
            .fetch_all(&self.pool)
            .await?;
            let sql = format!(
                "DELETE FROM {table} WHERE sensor_id = ?1 AND rowid NOT IN \
                   (SELECT MIN(rowid) FROM {table} WHERE sensor_id = ?1 GROUP BY {columns})"
            );
            for sensor_id in sensor_ids {
                removed += sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(sensor_id)
                    .execute(&self.write_pool)
                    .await
                    .with_context(|| format!("Failed to remove the duplicate samples of {table}"))?
                    .rows_affected();
            }
        }
        Ok(removed)
    }

    async fn delete_series(&self, sensor_uuid: &str) -> Result<bool> {
        let parsed_uuid = Uuid::from_str(sensor_uuid).context("Failed to parse sensor UUID")?;
        let uuid_string = parsed_uuid.to_string();
        // BEGIN IMMEDIATE takes the write lock up front, so that a concurrent delete waits
        // (up to busy_timeout) instead of failing at once with SQLITE_BUSY_SNAPSHOT: a deferred
        // transaction that reads first cannot be upgraded to a write after another commit.
        let mut transaction = self.write_pool.begin_with("BEGIN IMMEDIATE").await?;

        let sensor_id: Option<i64> =
            sqlx::query_scalar("SELECT sensor_id FROM sensors WHERE uuid = ?")
                .bind(&uuid_string)
                .fetch_optional(&mut *transaction)
                .await?;
        let Some(sensor_id) = sensor_id else {
            return Ok(false);
        };

        for table in VALUE_TABLES {
            // `table` comes from the static VALUE_TABLES list
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE sensor_id = ?"
            )))
            .bind(sensor_id)
            .execute(&mut *transaction)
            .await?;
        }
        sqlx::query("DELETE FROM labels WHERE sensor_id = ?")
            .bind(sensor_id)
            .execute(&mut *transaction)
            .await?;
        sqlx::query("DELETE FROM sensors WHERE sensor_id = ?")
            .bind(sensor_id)
            .execute(&mut *transaction)
            .await?;

        transaction.commit().await?;
        Ok(true)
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
            "DELETE FROM {table} WHERE sensor_id = ? AND timestamp_us BETWEEN ? AND ?"
        )))
        .bind(sensor_id)
        .bind(datetime_to_micros(&start_time))
        .bind(datetime_to_micros(&end_time))
        .execute(&self.write_pool)
        .await?;

        Ok(Some(result.rows_affected()))
    }

    async fn list_series(
        &self,
        metric_filter: Option<&str>,
        limit: Option<usize>,
        bookmark: Option<&str>,
    ) -> Result<crate::storage::ListSeriesResult> {
        let bookmark_id = if let Some(bookmark_str) = bookmark {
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

        let effective_limit = limit
            .unwrap_or(DEFAULT_LIST_SERIES_LIMIT)
            .min(MAX_LIST_SERIES_LIMIT);
        let fetch_limit = effective_limit.saturating_add(1) as i64;

        #[derive(sqlx::FromRow)]
        struct SensorRow {
            sensor_id: Option<i64>,
            uuid: String,
            name: String,
            r#type: String,
            unit_name: Option<String>,
            unit_description: Option<String>,
        }

        // Query sensors with cursor pagination based on sensor_id.
        let sensor_rows: Vec<SensorRow> = sqlx::query_as(
            r#"
            SELECT sensor_id, uuid, name, type, unit_name, unit_description
            FROM sensor_catalog_view
            WHERE (?1 IS NULL OR name = ?1)
              AND (?2 IS NULL OR sensor_id > ?2)
            ORDER BY sensor_id ASC
            LIMIT ?3
            "#,
        )
        .bind(metric_filter)
        .bind(bookmark_id)
        .bind(fetch_limit)
        .fetch_all(&self.pool)
        .await?;

        let has_more = sensor_rows.len() > effective_limit;
        let mut sensors = Vec::new();
        let mut last_sensor_id = None;

        for sensor_row in sensor_rows.into_iter().take(effective_limit) {
            // Parse sensor metadata with improved error handling
            let sensor_uuid = Uuid::parse_str(&sensor_row.uuid).map_err(|e| {
                anyhow::Error::from(StorageError::invalid_data_format(
                    &format!("Failed to parse sensor UUID '{}': {}", sensor_row.uuid, e),
                    None,
                    Some(&sensor_row.name),
                ))
            })?;

            let sensor_name = &sensor_row.name;
            let sensor_type_str = &sensor_row.r#type;

            let sensor_type = SensorType::from_str(sensor_type_str).map_err(|e| {
                anyhow::Error::from(StorageError::invalid_data_format(
                    &format!("Failed to parse sensor type '{}': {}", sensor_type_str, e),
                    Some(sensor_uuid),
                    Some(sensor_name),
                ))
            })?;

            let unit = match sensor_row.unit_name {
                Some(name) if !name.is_empty() => {
                    Some(Unit::new(name, sensor_row.unit_description))
                }
                _ => None,
            };

            // Query labels for this sensor with proper error context
            let sensor_id = sensor_row.sensor_id.ok_or_else(|| {
                anyhow::Error::from(StorageError::missing_field(
                    "sensor_id",
                    Some(sensor_uuid),
                    Some(sensor_name),
                ))
            })?;
            last_sensor_id = Some(sensor_id);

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
                WHERE l.sensor_id = ?
                "#,
            )
            .bind(sensor_id)
            .fetch_all(&self.pool)
            .await
            .with_context(|| {
                format!(
                    "Failed to query labels for sensor UUID={} name='{}'",
                    sensor_uuid, sensor_name
                )
            })?;

            let mut labels: SensAppLabels = smallvec![];
            for label_row in labels_rows {
                labels.push((label_row.label_name, label_row.label_value));
            }

            let sensor = Sensor::new(
                sensor_uuid,
                sensor_name.to_string(),
                sensor_type,
                unit,
                Some(labels),
            );

            sensors.push(sensor);
        }

        Ok(crate::storage::ListSeriesResult {
            series: sensors,
            bookmark: if has_more {
                last_sensor_id.map(|sensor_id| sensor_id.to_string())
            } else {
                None
            },
        })
    }

    async fn list_metrics(&self) -> Result<Vec<crate::datamodel::Metric>> {
        #[derive(sqlx::FromRow)]
        struct MetricsRow {
            metric_name: Option<String>,
            r#type: Option<String>,
            unit_name: String,
            unit_description: Option<String>,
            series_count: i64,
            label_keys: Option<String>,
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

            // Handle unit - SQLite returns concrete String or NULL
            let unit = if !metrics_row.unit_name.is_empty() {
                Some(Unit::new(
                    metrics_row.unit_name,
                    metrics_row.unit_description,
                ))
            } else {
                None
            };

            // Handle series_count - it's already an i64
            let series_count = metrics_row.series_count;

            // A JSON array, as a label name may hold a comma
            let label_keys = match metrics_row.label_keys {
                Some(keys) => serde_json::from_str(&keys)
                    .context("Failed to parse the label keys of a metric")?,
                None => Vec::new(),
            };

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
    ) -> Result<Option<SensorData>> {
        // Parse UUID
        let parsed_uuid = Uuid::from_str(sensor_uuid).context("Failed to parse sensor UUID")?;

        #[derive(sqlx::FromRow)]
        struct SensorMetadataRow {
            sensor_id: Option<i64>,
            uuid: String,
            name: String,
            r#type: String,
            unit_name: Option<String>,
            unit_description: Option<String>,
        }

        // Query sensor metadata by UUID
        let uuid_string = parsed_uuid.to_string();
        let sensor_row: Option<SensorMetadataRow> = sqlx::query_as(
            r#"
            SELECT s.sensor_id, s.uuid, s.name, s.type, u.name as unit_name, u.description as unit_description
            FROM sensors s
            LEFT JOIN units u ON s.unit = u.id
            WHERE s.uuid = ?
            "#
        )
        .bind(&uuid_string)
        .fetch_optional(&self.pool)
        .await?;

        let sensor_row = match sensor_row {
            Some(row) => row,
            None => return Ok(None),
        };

        // Parse sensor metadata with improved error handling
        let sensor_uuid = Uuid::parse_str(&sensor_row.uuid).map_err(|e| {
            anyhow::Error::from(StorageError::invalid_data_format(
                &format!("Failed to parse sensor UUID '{}': {}", sensor_row.uuid, e),
                None,
                Some(&sensor_row.name),
            ))
        })?;

        let sensor_name = &sensor_row.name;
        let sensor_type_str = &sensor_row.r#type;

        let sensor_type = SensorType::from_str(sensor_type_str).map_err(|e| {
            anyhow::Error::from(StorageError::invalid_data_format(
                &format!("Failed to parse sensor type '{}': {}", sensor_type_str, e),
                Some(sensor_uuid),
                Some(sensor_name),
            ))
        })?;

        let unit = match (sensor_row.unit_name, sensor_row.unit_description) {
            (Some(name), description) if !name.is_empty() => Some(Unit::new(name, description)),
            _ => None,
        };

        // Query labels for this sensor with proper error context
        let sensor_id = sensor_row.sensor_id.ok_or_else(|| {
            anyhow::Error::from(StorageError::missing_field(
                "sensor_id",
                Some(sensor_uuid),
                Some(sensor_name),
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
            WHERE l.sensor_id = ?
            "#,
        )
        .bind(sensor_id)
        .fetch_all(&self.pool)
        .await
        .with_context(|| {
            format!(
                "Failed to query labels for sensor UUID={} name='{}'",
                sensor_uuid, sensor_name
            )
        })?;

        let mut labels: SensAppLabels = smallvec![];
        for label_row in labels_rows {
            labels.push((label_row.label_name, label_row.label_value));
        }

        let sensor = Sensor::new(
            sensor_uuid,
            sensor_name.to_string(),
            sensor_type,
            unit,
            Some(labels),
        );

        // Convert datetime parameters to microseconds for database queries
        let start_time_micros = start_time.as_ref().map(datetime_to_micros);
        let end_time_micros = end_time.as_ref().map(datetime_to_micros);

        // Query samples based on sensor type
        let samples = match sensor_type {
            SensorType::Integer => {
                self.query_integer_samples(sensor_id, start_time_micros, end_time_micros, limit)
                    .await?
            }
            SensorType::Numeric => {
                self.query_numeric_samples(sensor_id, start_time_micros, end_time_micros, limit)
                    .await?
            }
            SensorType::Float => {
                self.query_float_samples(sensor_id, start_time_micros, end_time_micros, limit)
                    .await?
            }
            SensorType::String => {
                self.query_string_samples(sensor_id, start_time_micros, end_time_micros, limit)
                    .await?
            }
            SensorType::Boolean => {
                self.query_boolean_samples(sensor_id, start_time_micros, end_time_micros, limit)
                    .await?
            }
            SensorType::Location => {
                self.query_location_samples(sensor_id, start_time_micros, end_time_micros, limit)
                    .await?
            }
            SensorType::Json => {
                self.query_json_samples(sensor_id, start_time_micros, end_time_micros, limit)
                    .await?
            }
            SensorType::Blob => {
                self.query_blob_samples(sensor_id, start_time_micros, end_time_micros, limit)
                    .await?
            }
        };

        Ok(Some(SensorData::new(sensor, samples)))
    }

    async fn query_sensor_data_advanced(
        &self,
        sensor_uuid: &str,
        options: &SensorDataQueryOptions,
    ) -> Result<Option<SensorData>> {
        options.validate()?;

        if let (Some(step_ms), Some(aggregation)) = (options.step_ms, options.aggregation) {
            if let Some((sensor_id, mut sensor)) = self.get_sensor_metadata(sensor_uuid).await? {
                let start_time_us = options.start_time.as_ref().map(datetime_to_micros);
                let end_time_us = options.end_time.as_ref().map(datetime_to_micros);
                let step_us = step_ms.checked_mul(1000).context("step is too large")?;
                let origin_us = start_time_us.unwrap_or(0);

                let samples = match sensor.sensor_type {
                    SensorType::Integer => {
                        self.query_integer_samples_aggregated(
                            sensor_id,
                            start_time_us,
                            end_time_us,
                            step_us,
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
                            step_us,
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
                            step_us,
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

                let post_query_options = SensorDataQueryOptions {
                    start_time: options.start_time,
                    end_time: options.end_time,
                    limit: options.limit,
                    step_ms: None,
                    aggregation: None,
                    simplify: options.simplify,
                };

                return crate::storage::common::apply_query_options(
                    SensorData::new(sensor, samples),
                    &post_query_options,
                )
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
        matchers: &[crate::storage::LabelMatcher],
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

        // Find matching sensors with full metadata
        let sensors = self
            .find_sensors_by_matchers(&name_matchers, &label_matchers, numeric_only, None)
            .await?;

        if sensors.is_empty() {
            return Ok(Vec::new());
        }

        // Convert datetime to microseconds for batch queries
        let start_time_us = start_time.as_ref().map(datetime_to_micros);
        let end_time_us = end_time.as_ref().map(datetime_to_micros);

        // Query samples for all matching sensors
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
        matchers: &[crate::storage::LabelMatcher],
        start_time: Option<SensAppDateTime>,
        end_time: Option<SensAppDateTime>,
        numeric_only: bool,
        max_series: usize,
        max_samples: usize,
    ) -> Result<crate::storage::SelectorRead> {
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
        matchers: &[crate::storage::LabelMatcher],
        options: &crate::storage::SensorDataQueryOptions,
        max_series: usize,
        max_samples: usize,
    ) -> Result<crate::storage::SelectorRead> {
        crate::storage::selector::read_aggregated_selector_in_bulk(
            self,
            matchers,
            options,
            max_series,
            max_samples,
        )
        .await
    }

    /// Health check for SQLite storage
    /// Executes a simple SELECT 1 query to verify database connectivity
    async fn health_check(&self) -> Result<()> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .context("SQLite health check failed")?;
        Ok(())
    }

    /// Clean up all test data from the database
    /// This removes all sensor data but keeps the schema intact
    /// Uses DELETE statements in dependency order to avoid foreign key conflicts
    #[cfg(any(test, feature = "test-utils"))]
    async fn cleanup_test_data(&self) -> Result<()> {
        // Use a transaction to ensure atomicity
        let mut tx = self.write_pool.begin().await?;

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

        // Insert common test units if they don't exist (using INSERT OR IGNORE for idempotency)
        sqlx::query("INSERT OR IGNORE INTO units (name, description) VALUES ('°C', 'Celsius')")
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO units (name, description) VALUES ('%', 'Percentage')")
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO units (name, description) VALUES ('m', 'Meters')")
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO units (name, description) VALUES ('kg', 'Kilograms')")
            .execute(&mut *tx)
            .await?;

        // Reset SQLite sequences for clean test data
        sqlx::query("DELETE FROM sqlite_sequence WHERE name IN ('sensors', 'strings_values_dictionary', 'labels_description_dictionary', 'labels_name_dictionary')")
            .execute(&mut *tx).await.ok(); // Ignore errors if table doesn't exist

        tx.commit()
            .await
            .context("Failed to commit test data cleanup transaction")?;

        Ok(())
    }
}

impl SqliteStorage {
    async fn get_sensor_metadata(&self, sensor_uuid: &str) -> Result<Option<(i64, Sensor)>> {
        let parsed_uuid = Uuid::from_str(sensor_uuid).context("Failed to parse sensor UUID")?;
        let uuid_string = parsed_uuid.to_string();

        #[derive(sqlx::FromRow)]
        struct SensorMetadataRow {
            sensor_id: Option<i64>,
            uuid: String,
            name: String,
            r#type: String,
            unit_name: Option<String>,
            unit_description: Option<String>,
        }

        let sensor_row: Option<SensorMetadataRow> = sqlx::query_as(
            r#"
            SELECT s.sensor_id, s.uuid, s.name, s.type, u.name as unit_name, u.description as unit_description
            FROM sensors s
            LEFT JOIN units u ON s.unit = u.id
            WHERE s.uuid = ?
            "#,
        )
        .bind(&uuid_string)
        .fetch_optional(&self.pool)
        .await?;

        let Some(sensor_row) = sensor_row else {
            return Ok(None);
        };

        let sensor_uuid = Uuid::parse_str(&sensor_row.uuid).map_err(|e| {
            anyhow::Error::from(StorageError::invalid_data_format(
                &format!("Failed to parse sensor UUID '{}': {}", sensor_row.uuid, e),
                None,
                Some(&sensor_row.name),
            ))
        })?;

        let sensor_type = SensorType::from_str(&sensor_row.r#type).map_err(|e| {
            anyhow::Error::from(StorageError::invalid_data_format(
                &format!("Failed to parse sensor type '{}': {}", sensor_row.r#type, e),
                Some(sensor_uuid),
                Some(&sensor_row.name),
            ))
        })?;

        let unit = match (sensor_row.unit_name, sensor_row.unit_description) {
            (Some(name), description) if !name.is_empty() => Some(Unit::new(name, description)),
            _ => None,
        };

        let sensor_id = sensor_row.sensor_id.ok_or_else(|| {
            anyhow::Error::from(StorageError::missing_field(
                "sensor_id",
                Some(sensor_uuid),
                Some(&sensor_row.name),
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
            WHERE l.sensor_id = ?
            "#,
        )
        .bind(sensor_id)
        .fetch_all(&self.pool)
        .await
        .with_context(|| {
            format!(
                "Failed to query labels for sensor UUID={} name='{}'",
                sensor_uuid, sensor_row.name
            )
        })?;

        let mut labels: SensAppLabels = smallvec![];
        for label_row in labels_rows {
            labels.push((label_row.label_name, label_row.label_value));
        }

        Ok(Some((
            sensor_id,
            Sensor::new(
                sensor_uuid,
                sensor_row.name,
                sensor_type,
                unit,
                Some(labels),
            ),
        )))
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
            WHERE sensor_id = ?
            AND timestamp_us >= COALESCE(?, -9223372036854775807)
            AND timestamp_us <= COALESCE(?, 9223372036854775807)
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
                    COUNT(*) AS sample_count,
                    MIN(timestamp_us) AS first_sample_at,
                    MAX(timestamp_us) AS last_sample_at,
                    COUNT(DISTINCT ((timestamp_us - ?) / ?)) AS covered_buckets
                FROM {table_name}
                WHERE sensor_id = ?
                AND timestamp_us >= ?
                AND timestamp_us <= ?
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
                    COUNT(*) AS sample_count,
                    MIN(timestamp_us) AS first_sample_at,
                    MAX(timestamp_us) AS last_sample_at,
                    NULL AS covered_buckets
                FROM {table_name}
                WHERE sensor_id = ?
                AND timestamp_us >= ?
                AND timestamp_us <= ?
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

    async fn publish_single_sensor_batch(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        single_sensor_batch: &SingleSensorBatch,
        sensor_id: i64,
        string_ids: &HashMap<&str, i64>,
    ) -> Result<()> {
        let deduplicate = self.deduplicate_on_ingest.load(Ordering::Relaxed);
        {
            let samples_guard = single_sensor_batch.samples.read().await;
            match &*samples_guard {
                TypedSamples::Integer(samples) => {
                    publish_integer_values(transaction, sensor_id, samples, deduplicate).await?;
                }
                TypedSamples::Numeric(samples) => {
                    publish_numeric_values(transaction, sensor_id, samples, deduplicate).await?;
                }
                TypedSamples::Float(samples) => {
                    publish_float_values(transaction, sensor_id, samples, deduplicate).await?;
                }
                TypedSamples::String(samples) => {
                    publish_string_values(transaction, sensor_id, samples, string_ids, deduplicate)
                        .await?;
                }
                TypedSamples::Boolean(samples) => {
                    publish_boolean_values(transaction, sensor_id, samples, deduplicate).await?;
                }
                TypedSamples::Location(samples) => {
                    publish_location_values(transaction, sensor_id, samples, deduplicate).await?;
                }
                TypedSamples::Blob(samples) => {
                    publish_blob_values(transaction, sensor_id, samples, deduplicate).await?;
                }
                TypedSamples::Json(samples) => {
                    publish_json_values(transaction, sensor_id, samples, deduplicate).await?;
                }
            }
        }
        Ok(())
    }

    async fn query_integer_samples(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        #[derive(sqlx::FromRow)]
        struct IntegerValueRow {
            timestamp_us: i64,
            value: i64,
        }

        let limit_value = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;
        let rows: Vec<IntegerValueRow> = sqlx::query_as(
            r#"
            SELECT timestamp_us, value FROM integer_values
            WHERE sensor_id = ?
            AND timestamp_us >= COALESCE(?, -9223372036854775807)
            AND timestamp_us <= COALESCE(?, 9223372036854775807)
            ORDER BY timestamp_us ASC, rowid ASC
            LIMIT ?
            "#,
        )
        .bind(sensor_id)
        .bind(start_time)
        .bind(end_time)
        .bind(limit_value)
        .fetch_all(&self.pool)
        .await?;

        let mut samples = smallvec![];
        for row in rows {
            let datetime = SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us);
            let value = row.value;
            samples.push(Sample { datetime, value });
        }

        Ok(TypedSamples::Integer(samples))
    }

    #[allow(clippy::too_many_arguments)]
    async fn query_integer_samples_aggregated(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        step_us: i64,
        origin_us: i64,
        aggregation: Aggregation,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        let limit = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;

        match aggregation {
            Aggregation::Avg => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    value: f64,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "{} SELECT bucket_us AS timestamp_us, AVG(value) AS value {}",
                    sqlite_bucketed_cte("integer_values"),
                    sqlite_group_by_clause()
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Float(samples))
            }
            Aggregation::Count => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    value: i64,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "{} SELECT bucket_us AS timestamp_us, COUNT(*) AS value {}",
                    sqlite_bucketed_cte("integer_values"),
                    sqlite_group_by_clause()
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
            Aggregation::First | Aggregation::Last | Aggregation::Latest => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    value: i64,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(sqlite_first_last_query(
                    "integer_values",
                    aggregation,
                    "value",
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
            _ => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    value: i64,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "{} SELECT bucket_us AS timestamp_us, {} AS value {}",
                    sqlite_bucketed_cte("integer_values"),
                    sqlite_integer_expression(aggregation),
                    sqlite_group_by_clause()
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await
                .map_err(crate::storage::common::sql_sum_overflow)?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn query_float_samples_aggregated(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        step_us: i64,
        origin_us: i64,
        aggregation: Aggregation,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        let limit = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;

        match aggregation {
            Aggregation::Count => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    value: i64,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "{} SELECT bucket_us AS timestamp_us, COUNT(*) AS value {}",
                    sqlite_bucketed_cte("float_values"),
                    sqlite_group_by_clause()
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
            Aggregation::First | Aggregation::Last | Aggregation::Latest => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    value: f64,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(sqlite_first_last_query(
                    "float_values",
                    aggregation,
                    "value",
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Float(samples))
            }
            _ => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    // NULL when the sum or the average of +Inf and -Inf is NaN, which SQLite cannot hold
                    value: Option<f64>,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "{} SELECT bucket_us AS timestamp_us, {} AS value {}",
                    sqlite_bucketed_cte("float_values"),
                    sqlite_float_expression(aggregation),
                    sqlite_group_by_clause()
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: row.value.unwrap_or(f64::NAN),
                    });
                }
                Ok(TypedSamples::Float(samples))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn query_numeric_samples_aggregated(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        step_us: i64,
        origin_us: i64,
        aggregation: Aggregation,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        let limit = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;

        match aggregation {
            Aggregation::Count => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    value: i64,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "{} SELECT bucket_us AS timestamp_us, COUNT(*) AS value {}",
                    sqlite_bucketed_cte("numeric_values"),
                    sqlite_group_by_clause()
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
            Aggregation::First | Aggregation::Last | Aggregation::Latest => {
                #[derive(sqlx::FromRow)]
                struct Row {
                    timestamp_us: i64,
                    value: String,
                }

                let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(sqlite_first_last_query(
                    "numeric_values",
                    aggregation,
                    "CAST(value AS TEXT)",
                )))
                .bind(sensor_id)
                .bind(start_time)
                .bind(end_time)
                .bind(step_us)
                .bind(origin_us)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;

                let mut samples = smallvec![];
                for row in rows {
                    samples.push(Sample {
                        datetime: SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us),
                        value: Decimal::from_str_exact(&row.value)
                            .context("Failed to parse aggregated SQLite numeric value")?,
                    });
                }
                Ok(TypedSamples::Numeric(samples))
            }
            // SQLite stores the values as text, and its MIN and MAX compare text, its SUM and AVG
            // go through a float: the buckets are computed here, exactly, from the stored values
            Aggregation::Min | Aggregation::Max | Aggregation::Sum | Aggregation::Avg => {
                // `usize::MAX` is a limit of -1 for SQLite: no limit
                let TypedSamples::Numeric(samples) = self
                    .query_numeric_samples(sensor_id, start_time, end_time, Some(usize::MAX))
                    .await?
                else {
                    unreachable!("numeric samples")
                };
                let mut buckets = crate::storage::common::aggregate_numeric_samples(
                    &samples,
                    origin_us,
                    step_us,
                    aggregation,
                )?;
                if let TypedSamples::Numeric(buckets) = &mut buckets {
                    buckets.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
                }
                Ok(buckets)
            }
        }
    }

    async fn query_numeric_samples(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        #[derive(sqlx::FromRow)]
        struct NumericValueRow {
            timestamp_us: i64,
            value: String,
        }

        let limit_value = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;
        let rows: Vec<NumericValueRow> = sqlx::query_as(
            r#"
            SELECT timestamp_us, value FROM numeric_values
            WHERE sensor_id = ?
            AND timestamp_us >= COALESCE(?, -9223372036854775807)
            AND timestamp_us <= COALESCE(?, 9223372036854775807)
            ORDER BY timestamp_us ASC, rowid ASC
            LIMIT ?
            "#,
        )
        .bind(sensor_id)
        .bind(start_time)
        .bind(end_time)
        .bind(limit_value)
        .fetch_all(&self.pool)
        .await?;

        let mut samples = smallvec![];
        for row in rows {
            let datetime = SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us);
            let value =
                Decimal::from_str_exact(&row.value).context("Failed to parse decimal value")?;
            samples.push(Sample { datetime, value });
        }

        Ok(TypedSamples::Numeric(samples))
    }

    async fn query_float_samples(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        #[derive(sqlx::FromRow)]
        struct FloatValueRow {
            timestamp_us: i64,
            value: f64,
        }

        let limit_value = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;
        let rows: Vec<FloatValueRow> = sqlx::query_as(
            r#"
            SELECT timestamp_us, value FROM float_values
            WHERE sensor_id = ?
            AND timestamp_us >= COALESCE(?, -9223372036854775807)
            AND timestamp_us <= COALESCE(?, 9223372036854775807)
            ORDER BY timestamp_us ASC, rowid ASC
            LIMIT ?
            "#,
        )
        .bind(sensor_id)
        .bind(start_time)
        .bind(end_time)
        .bind(limit_value)
        .fetch_all(&self.pool)
        .await?;

        let mut samples = smallvec![];
        for row in rows {
            let datetime = SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us);
            let value = row.value;
            samples.push(Sample { datetime, value });
        }

        Ok(TypedSamples::Float(samples))
    }

    async fn query_string_samples(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        #[derive(sqlx::FromRow)]
        struct StringValueRow {
            timestamp_us: i64,
            string_value: String,
        }

        let limit_value = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;
        let rows: Vec<StringValueRow> = sqlx::query_as(
            r#"
            SELECT sv.timestamp_us, svd.value as string_value
            FROM string_values sv
            JOIN strings_values_dictionary svd ON sv.value = svd.id
            WHERE sv.sensor_id = ?
            AND sv.timestamp_us >= COALESCE(?, -9223372036854775807)
            AND sv.timestamp_us <= COALESCE(?, 9223372036854775807)
            ORDER BY sv.timestamp_us ASC
            LIMIT ?
            "#,
        )
        .bind(sensor_id)
        .bind(start_time)
        .bind(end_time)
        .bind(limit_value)
        .fetch_all(&self.pool)
        .await?;

        let mut samples = smallvec![];
        for row in rows {
            let datetime = SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us);
            let value = row.string_value;
            samples.push(Sample { datetime, value });
        }

        Ok(TypedSamples::String(samples))
    }

    async fn query_boolean_samples(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        #[derive(sqlx::FromRow)]
        struct BooleanValueRow {
            timestamp_us: i64,
            value: i64,
        }

        let limit_value = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;
        let rows: Vec<BooleanValueRow> = sqlx::query_as(
            r#"
            SELECT timestamp_us, value FROM boolean_values
            WHERE sensor_id = ?
            AND timestamp_us >= COALESCE(?, -9223372036854775807)
            AND timestamp_us <= COALESCE(?, 9223372036854775807)
            ORDER BY timestamp_us ASC, rowid ASC
            LIMIT ?
            "#,
        )
        .bind(sensor_id)
        .bind(start_time)
        .bind(end_time)
        .bind(limit_value)
        .fetch_all(&self.pool)
        .await?;

        let mut samples = smallvec![];
        for row in rows {
            let datetime = SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us);
            let value = row.value != 0;
            samples.push(Sample { datetime, value });
        }

        Ok(TypedSamples::Boolean(samples))
    }

    async fn query_location_samples(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        #[derive(sqlx::FromRow)]
        struct LocationValueRow {
            timestamp_us: i64,
            latitude: f64,
            longitude: f64,
        }

        let limit_value = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;
        let rows: Vec<LocationValueRow> = sqlx::query_as(
            r#"
            SELECT timestamp_us, latitude, longitude FROM location_values
            WHERE sensor_id = ?
            AND timestamp_us >= COALESCE(?, -9223372036854775807)
            AND timestamp_us <= COALESCE(?, 9223372036854775807)
            ORDER BY timestamp_us ASC, rowid ASC
            LIMIT ?
            "#,
        )
        .bind(sensor_id)
        .bind(start_time)
        .bind(end_time)
        .bind(limit_value)
        .fetch_all(&self.pool)
        .await?;

        let mut samples = smallvec![];
        for row in rows {
            let datetime = SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us);
            let value = Point::new(row.longitude, row.latitude);
            samples.push(Sample { datetime, value });
        }

        Ok(TypedSamples::Location(samples))
    }

    async fn query_json_samples(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        #[derive(sqlx::FromRow)]
        struct JsonValueRow {
            timestamp_us: i64,
            value: Vec<u8>,
        }

        let limit_value = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;
        let rows: Vec<JsonValueRow> = sqlx::query_as(
            r#"
            SELECT timestamp_us, value FROM json_values
            WHERE sensor_id = ?
            AND timestamp_us >= COALESCE(?, -9223372036854775807)
            AND timestamp_us <= COALESCE(?, 9223372036854775807)
            ORDER BY timestamp_us ASC, rowid ASC
            LIMIT ?
            "#,
        )
        .bind(sensor_id)
        .bind(start_time)
        .bind(end_time)
        .bind(limit_value)
        .fetch_all(&self.pool)
        .await?;

        let mut samples = smallvec![];
        for row in rows {
            let datetime = SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us);
            let value: JsonValue =
                serde_json::from_slice(&row.value).context("Failed to parse JSON value")?;
            samples.push(Sample { datetime, value });
        }

        Ok(TypedSamples::Json(samples))
    }

    async fn query_blob_samples(
        &self,
        sensor_id: i64,
        start_time: Option<i64>,
        end_time: Option<i64>,
        limit: Option<usize>,
    ) -> Result<TypedSamples> {
        #[derive(sqlx::FromRow)]
        struct BlobValueRow {
            timestamp_us: i64,
            value: Vec<u8>,
        }

        let limit_value = limit.unwrap_or(DEFAULT_QUERY_LIMIT) as i64;
        let rows: Vec<BlobValueRow> = sqlx::query_as(
            r#"
            SELECT timestamp_us, value FROM blob_values
            WHERE sensor_id = ?
            AND timestamp_us >= COALESCE(?, -9223372036854775807)
            AND timestamp_us <= COALESCE(?, 9223372036854775807)
            ORDER BY timestamp_us ASC, rowid ASC
            LIMIT ?
            "#,
        )
        .bind(sensor_id)
        .bind(start_time)
        .bind(end_time)
        .bind(limit_value)
        .fetch_all(&self.pool)
        .await?;

        let mut samples = smallvec![];
        for row in rows {
            let datetime = SensAppDateTime::from_unix_microseconds_i64(row.timestamp_us);
            let value = row.value;
            samples.push(Sample { datetime, value });
        }

        Ok(TypedSamples::Blob(samples))
    }
}
