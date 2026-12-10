use super::{
    Aggregation, DEFAULT_QUERY_LIMIT, SensorAvailabilitySummary, SensorDataQueryOptions,
    StorageError, StorageInstance, common::VALUE_TABLES,
};
use crate::datamodel::sensapp_vec::SensAppLabels;
use crate::datamodel::{
    Metric, Sample, SensAppDateTime, Sensor, SensorData, SensorType, TypedSamples, batch::Batch,
    unit::Unit,
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use base64::prelude::*;
use clickhouse::Client;
use geo::Point;
use serde_json::Value as JsonValue;
use std::{str::FromStr, sync::Arc};
use uuid::Uuid;

pub mod clickhouse_publishers;
pub mod clickhouse_utilities;
mod connection;
mod matchers;
mod selector;

use crate::storage::{DEFAULT_LIST_SERIES_LIMIT, MAX_LIST_SERIES_LIMIT};
use clickhouse_publishers::ClickHousePublisher;
pub use clickhouse_utilities::classify_clickhouse_error;
use clickhouse_utilities::{
    datetime_to_micros, decimal_from_clickhouse_raw, map_clickhouse_error, micros_to_datetime,
    register_sensors, uuid_to_sensor_id,
};
use connection::{ConnectionParams, quote_identifier};

/// Tables are partitioned by month. ClickHouse refuses an insert touching more than 100
/// partitions by default, which would reject a backfill of more than 8 years of history in a
/// single request. 2400 partitions is 200 years: a limit against absurd timestamps only.
const MAX_PARTITIONS_PER_INSERT: u32 = 2400;

/// How long the readiness check waits for ClickHouse to answer `SELECT 1`.
const HEALTH_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

pub struct ClickHouseStorage {
    client: Client,
    database: Option<String>,
    endpoint_url: String,
    user: String,
    password: Option<String>,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct LatestTimestampRow {
    timestamp_us: i64,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct AvailabilitySummaryWithStepRow {
    sample_count: u64,
    first_sample_at: Option<i64>,
    last_sample_at: Option<i64>,
    covered_buckets: u64,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct AvailabilitySummaryRow {
    sample_count: u64,
    first_sample_at: Option<i64>,
    last_sample_at: Option<i64>,
}

impl std::fmt::Debug for ClickHouseStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseStorage")
            .field("client", &"<ClickHouse Client>")
            .finish()
    }
}

impl ClickHouseStorage {
    /// The start of the bucket of a sample. Select it under another name than `timestamp_us`
    /// (`AS bucket_us`): ClickHouse resolves an alias in `WHERE`, so `timestamp_us >= ?` would test
    /// the bucket instead of the sample, and the samples outside of the window would be counted.
    ///
    /// The start is at or before the sample: `intDiv` truncates towards zero, which put a sample
    /// before the origin (before 1970 without a start) in the next bucket.
    fn aggregated_bucket_expr(query: &AggregatedSamplesQuery) -> String {
        format!(
            "timestamp_us - positiveModulo(timestamp_us - {}, {})",
            query.origin_us, query.step_us
        )
    }

    /// What is selected as the timestamp of a bucket (`AS bucket_us`): its start, or for `Latest`
    /// the timestamp of the last sample it holds.
    fn aggregated_bucket_select(query: &AggregatedSamplesQuery) -> String {
        match query.aggregation {
            Aggregation::Latest => "max(timestamp_us)".to_string(),
            _ => Self::aggregated_bucket_expr(query),
        }
    }

    /// What the buckets are grouped by: the alias of the start of the bucket, or for `Latest`,
    /// whose alias is an aggregate, the expression of the start.
    fn aggregated_group_by(query: &AggregatedSamplesQuery) -> String {
        match query.aggregation {
            Aggregation::Latest => Self::aggregated_bucket_expr(query),
            _ => "bucket_us".to_string(),
        }
    }

    pub async fn connect(connection_string: &str) -> Result<Self> {
        let ConnectionParams {
            endpoint_url,
            user,
            password,
            database,
        } = ConnectionParams::parse(connection_string)?;

        let mut client = Client::default()
            .with_url(&endpoint_url)
            .with_user(&user)
            .with_setting(
                "max_partitions_per_insert_block",
                MAX_PARTITIONS_PER_INSERT.to_string(),
            );

        if let Some(password) = &password {
            client = client.with_password(password);
        }

        if let Some(database) = &database {
            client = client.with_database(database);
        }

        Ok(Self {
            client,
            database,
            endpoint_url,
            user,
            password,
        })
    }

    /// Run migrations by executing SQL files
    async fn run_migrations(&self) -> Result<()> {
        // First, create the database if it doesn't exist
        if let Some(database) = &self.database {
            // Create a client without database specification to create the database
            let mut create_db_client = Client::default()
                .with_url(&self.endpoint_url)
                .with_user(&self.user);

            if let Some(password) = &self.password {
                create_db_client = create_db_client.with_password(password);
            }

            let create_db_query = format!(
                "CREATE DATABASE IF NOT EXISTS {}",
                quote_identifier(database)
            );

            create_db_client
                .query(&create_db_query)
                .execute()
                .await
                .context("Failed to create database")?;
        }

        self.reject_legacy_metadata_tables().await?;

        // Read and execute the migration SQL
        let migration_sql = include_str!("migrations/20240223133248_init.sql");

        // Split by semicolon and execute each statement
        let statements: Vec<&str> = migration_sql.split(';').collect();

        for (i, statement) in statements.iter().enumerate() {
            let statement = statement.trim();

            // Remove inline comments and clean up the statement
            let clean_statement = statement
                .lines()
                .filter(|line| !line.trim().starts_with("--") && !line.trim().is_empty())
                .collect::<Vec<_>>()
                .join("\n")
                .trim()
                .to_string();

            // Skip if no SQL content after removing comments
            if clean_statement.is_empty() {
                continue;
            }

            self.client
                .query(&clean_statement)
                .execute()
                .await
                .with_context(|| {
                    format!(
                        "Failed to execute migration statement {}: {}",
                        i + 1,
                        clean_statement
                    )
                })?;
        }

        Ok(())
    }

    /// `units`, `sensors` and `labels` used to be plain `MergeTree` tables, which cannot be read
    /// with `FINAL`. `CREATE TABLE IF NOT EXISTS` leaves them untouched, so say it clearly at
    /// startup instead of failing on the first query. Those databases are also incompatible
    /// with the current sensor ids, and were only ever used before the first release.
    async fn reject_legacy_metadata_tables(&self) -> Result<()> {
        let engine: Option<String> = self
            .client
            .query(
                "SELECT engine FROM system.tables \
                 WHERE database = currentDatabase() AND name = 'sensors'",
            )
            .fetch_optional()
            .await
            .context("Failed to read the engine of the sensors table")?;
        if engine.as_deref() == Some("MergeTree") {
            anyhow::bail!(
                "This ClickHouse database was created by an older SensApp, before the first \
                 release, and cannot be used: create a new database, or drop this one"
            );
        }
        Ok(())
    }

    /// Refuse a database whose sensors were keyed another way, see `check_sensor_keys`.
    async fn check_stored_sensor_keys(&self) -> Result<()> {
        #[derive(clickhouse::Row, serde::Deserialize)]
        struct StoredKey {
            #[serde(with = "clickhouse::serde::uuid")]
            uuid: Uuid,
            sensor_id: u64,
        }
        let rows: Vec<StoredKey> = self
            .client
            .query(&format!(
                "SELECT uuid, sensor_id FROM sensors LIMIT {}",
                crate::storage::common::SENSOR_KEY_GUARD_ROWS
            ))
            .fetch_all()
            .await
            .context("Failed to read the keys of the stored sensors")?;
        let keys: Vec<(Uuid, u64)> = rows
            .into_iter()
            .map(|row| (row.uuid, row.sensor_id))
            .collect();
        crate::storage::common::check_stored_sensor_keys(&keys)
    }

    async fn get_sensor_metadata(&self, sensor_uuid: &str) -> Result<Option<(u64, Sensor)>> {
        let uuid = Uuid::from_str(sensor_uuid).map_err(|e| {
            StorageError::invalid_data_format(
                &format!("Invalid UUID '{}': {}", sensor_uuid, e),
                None,
                None,
            )
        })?;

        let sensor_id = uuid_to_sensor_id(&uuid)?;

        let sensor_query = r#"
            SELECT
                s.uuid,
                s.name,
                s.type,
                u.name AS unit_name,
                u.description AS unit_description
            FROM sensors s FINAL
            LEFT JOIN units u FINAL ON s.unit = u.id
            WHERE s.sensor_id = ?
            LIMIT 1
        "#;

        #[derive(clickhouse::Row, serde::Deserialize)]
        struct SensorMetadataRow {
            #[serde(with = "clickhouse::serde::uuid")]
            uuid: Uuid,
            name: String,
            r#type: String,
            unit_name: String,
            unit_description: Option<String>,
        }

        let mut sensor_cursor = self
            .client
            .query(sensor_query)
            .bind(sensor_id)
            .fetch::<SensorMetadataRow>()
            .map_err(|e| map_clickhouse_error(e, Some(uuid), None))?;

        // Another UUID may have the same key: it is never stored, see `register_sensors`
        let Some(row) = sensor_cursor.next().await?.filter(|row| row.uuid == uuid) else {
            return Ok(None);
        };

        let sensor_type = SensorType::from_str(&row.r#type).map_err(|e| {
            StorageError::invalid_data_format(
                &format!("Failed to parse sensor type '{}': {}", row.r#type, e),
                Some(row.uuid),
                Some(&row.name),
            )
        })?;

        let unit = if !row.unit_name.is_empty() {
            Some(Unit {
                name: row.unit_name,
                description: row.unit_description,
            })
        } else {
            None
        };

        let labels_query =
            "SELECT name, COALESCE(description, '') FROM labels FINAL WHERE sensor_id = ?";
        let mut labels_cursor = self
            .client
            .query(labels_query)
            .bind(sensor_id)
            .fetch::<(String, String)>()
            .map_err(|e| map_clickhouse_error(e, Some(row.uuid), Some(&row.name)))?;

        let mut labels = Vec::new();
        while let Some((label_name, label_description)) = labels_cursor.next().await? {
            labels.push((label_name, label_description));
        }

        Ok(Some((
            sensor_id,
            Sensor {
                uuid: row.uuid,
                name: row.name,
                sensor_type,
                unit,
                labels: SensAppLabels::from(labels),
            },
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

    /// Runs `DELETE FROM table WHERE condition` until no row matches the condition any more.
    ///
    /// A lightweight delete is a mutation, and ClickHouse 24.8 can lose one while background
    /// merges run: the mutation is reported as done and the rows stay, for ever. A plain
    /// `ReplacingMergeTree` table and 24 parallel deletes lose one in 8 runs out of 100, and
    /// none in 100 with this check; a second attempt always sufficed. `mutations_sync` does not
    /// help and the heavy `ALTER TABLE .. DELETE` is worse. The delete is idempotent, so doing
    /// it again is safe, including from several SensApp instances at once.
    async fn delete_until_gone(
        &self,
        table: &str,
        condition: &str,
        bind: impl Fn(clickhouse::query::Query) -> clickhouse::query::Query,
    ) -> Result<()> {
        const MAX_ATTEMPTS: u32 = 5;
        for _ in 0..MAX_ATTEMPTS {
            // Lightweight deletes are synchronous by default (lightweight_deletes_sync = 2)
            // and rows are physically removed by later merges or OPTIMIZE.
            bind(
                self.client
                    .query(&format!("DELETE FROM {table} WHERE {condition}")),
            )
            .execute()
            .await?;
            let remaining: u64 = bind(
                self.client
                    .query(&format!("SELECT count() FROM {table} WHERE {condition}")),
            )
            .fetch_one()
            .await?;
            if remaining == 0 {
                return Ok(());
            }
        }
        Err(anyhow::anyhow!(
            "{table} still has rows matching `{condition}` after {MAX_ATTEMPTS} deletes"
        ))
    }

    /// Deletes the samples of a sensor id that has no sensor row, until there are none or a
    /// publish registers the sensor again (the samples are then those of the new series).
    ///
    /// A publish that found the sensor before a delete removed it writes its samples after: they
    /// are left without a sensor row, and would come back with the series when it is published
    /// again. A lost lightweight delete (see `delete_until_gone`) leaves samples too. The delete of
    /// a series calls this at its end, and the delete of a series that does not exist as well, so
    /// that a later delete removes what an earlier one left.
    async fn delete_samples_without_sensor(&self, sensor_id: u64) -> Result<()> {
        const MAX_ATTEMPTS: u32 = 5;
        // One query for the 8 tables: the first row of each table that has samples of the id
        let tables_with_samples = VALUE_TABLES
            .iter()
            .map(|table| format!("(SELECT '{table}' FROM {table} WHERE sensor_id = ? LIMIT 1)"))
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        for _ in 0..MAX_ATTEMPTS {
            let sensors: u64 = self
                .client
                .query("SELECT count() FROM sensors WHERE sensor_id = ?")
                .bind(sensor_id)
                .fetch_one()
                .await?;
            if sensors > 0 {
                return Ok(());
            }
            let mut query = self.client.query(&tables_with_samples);
            for _ in VALUE_TABLES {
                query = query.bind(sensor_id);
            }
            let tables: Vec<String> = query.fetch_all().await?;
            if tables.is_empty() {
                return Ok(());
            }
            for table in VALUE_TABLES {
                if tables.iter().any(|name| name == table) {
                    self.client
                        .query(&format!("DELETE FROM {table} WHERE sensor_id = ?"))
                        .bind(sensor_id)
                        .execute()
                        .await?;
                }
            }
        }
        Err(anyhow::anyhow!(
            "samples of sensor id {sensor_id} are still left without their sensor after \
             {MAX_ATTEMPTS} deletes"
        ))
    }

    async fn query_latest_timestamp_us(
        &self,
        table_name: &str,
        sensor_id: u64,
        start_time_us: Option<i64>,
        end_time_us: Option<i64>,
    ) -> Result<Option<i64>> {
        let query = format!(
            "SELECT timestamp_us FROM {table_name} WHERE sensor_id = ?{} ORDER BY timestamp_us DESC LIMIT 1",
            clickhouse_time_where(start_time_us, end_time_us)
        );

        let mut cursor = self.client.query(&query).bind(sensor_id);
        if let Some(start_time_us) = start_time_us {
            cursor = cursor.bind(start_time_us);
        }
        if let Some(end_time_us) = end_time_us {
            cursor = cursor.bind(end_time_us);
        }

        let mut rows = cursor
            .fetch::<LatestTimestampRow>()
            .map_err(|e| map_clickhouse_error(e, None, None))?;

        Ok(rows.next().await?.map(|row| row.timestamp_us))
    }

    async fn query_availability_summary_native(
        &self,
        table_name: &str,
        sensor_id: u64,
        sensor: Sensor,
        start_time_us: i64,
        end_time_us: i64,
        step_ms: Option<i64>,
    ) -> Result<SensorAvailabilitySummary> {
        if let Some(step_ms) = step_ms {
            let step_us = step_ms.checked_mul(1000).context("step is too large")?;
            let query = format!(
                r#"
                SELECT
                    count() AS sample_count,
                    minOrNull(timestamp_us) AS first_sample_at,
                    maxOrNull(timestamp_us) AS last_sample_at,
                    countDistinct(intDiv(timestamp_us - ?, ?)) AS covered_buckets
                FROM {table_name}
                WHERE sensor_id = ?
                  AND timestamp_us >= ?
                  AND timestamp_us <= ?
                "#
            );

            let mut rows = self
                .client
                .query(&query)
                .bind(start_time_us)
                .bind(step_us)
                .bind(sensor_id)
                .bind(start_time_us)
                .bind(end_time_us)
                .fetch::<AvailabilitySummaryWithStepRow>()
                .map_err(|e| map_clickhouse_error(e, Some(sensor.uuid), Some(&sensor.name)))?;

            let row = rows
                .next()
                .await?
                .unwrap_or(AvailabilitySummaryWithStepRow {
                    sample_count: 0,
                    first_sample_at: None,
                    last_sample_at: None,
                    covered_buckets: 0,
                });

            return Ok(SensorAvailabilitySummary {
                sensor,
                sample_count: row.sample_count as usize,
                first_sample_at: row.first_sample_at.map(micros_to_datetime),
                last_sample_at: row.last_sample_at.map(micros_to_datetime),
                covered_buckets: Some(row.covered_buckets as usize),
            });
        }

        let query = format!(
            r#"
            SELECT
                count() AS sample_count,
                minOrNull(timestamp_us) AS first_sample_at,
                maxOrNull(timestamp_us) AS last_sample_at
            FROM {table_name}
            WHERE sensor_id = ?
              AND timestamp_us >= ?
              AND timestamp_us <= ?
            "#
        );

        let mut rows = self
            .client
            .query(&query)
            .bind(sensor_id)
            .bind(start_time_us)
            .bind(end_time_us)
            .fetch::<AvailabilitySummaryRow>()
            .map_err(|e| map_clickhouse_error(e, Some(sensor.uuid), Some(&sensor.name)))?;

        let row = rows.next().await?.unwrap_or(AvailabilitySummaryRow {
            sample_count: 0,
            first_sample_at: None,
            last_sample_at: None,
        });

        Ok(SensorAvailabilitySummary {
            sensor,
            sample_count: row.sample_count as usize,
            first_sample_at: row.first_sample_at.map(micros_to_datetime),
            last_sample_at: row.last_sample_at.map(micros_to_datetime),
            covered_buckets: None,
        })
    }
}

struct AggregatedSamplesQuery {
    sensor_id: u64,
    start_time_us: Option<i64>,
    end_time_us: Option<i64>,
    step_us: i64,
    origin_us: i64,
    aggregation: Aggregation,
    limit: Option<usize>,
}

#[async_trait]
impl StorageInstance for ClickHouseStorage {
    async fn create_or_migrate(&self) -> Result<()> {
        self.run_migrations()
            .await
            .context("Failed to run ClickHouse migrations")?;
        self.check_stored_sensor_keys().await?;
        Ok(())
    }

    async fn publish(&self, batch: Arc<Batch>) -> Result<()> {
        let sensors: Vec<&Sensor> = batch
            .sensors
            .iter()
            .map(|single_sensor_batch| single_sensor_batch.sensor.as_ref())
            .collect();
        register_sensors(&self.client, &sensors).await?;

        let mut publisher = ClickHousePublisher::new(&self.client);

        for single_sensor_batch in batch.sensors.as_ref() {
            publisher
                .publish_single_sensor_batch(single_sensor_batch)
                .await?;
        }

        // Commit all inserters in parallel
        publisher.commit_all().await?;

        Ok(())
    }

    async fn vacuum(&self) -> Result<()> {
        // ClickHouse doesn't have a traditional VACUUM operation
        // Instead, we can trigger OPTIMIZE for all tables to merge parts
        let tables = vec![
            "integer_values",
            "numeric_values",
            "float_values",
            "string_values",
            "boolean_values",
            "location_values",
            "json_values",
            "blob_values",
        ];

        for table in tables {
            let query = format!("OPTIMIZE TABLE {}", table);
            self.client
                .query(&query)
                .execute()
                .await
                .with_context(|| format!("Failed to optimize table {}", table))?;
        }

        Ok(())
    }

    async fn deduplicate_samples(&self) -> Result<u64> {
        // ClickHouse does not say how many rows a merge dropped: count before and after. The
        // result is an estimate when other statements write or delete meanwhile (inserts lower
        // it, deletes raise it, `saturating_sub` floors it at 0). This
        // rewrites the data of every table (OPTIMIZE .. FINAL), so it costs what a full merge
        // costs, and a request that waits for it can time out while ClickHouse carries on.
        let mut removed = 0;
        for table in VALUE_TABLES {
            let count_sql = format!("SELECT count() FROM {table}");
            let before: u64 = self
                .client
                .query(&count_sql)
                .fetch_one()
                .await
                .with_context(|| format!("Failed to count the samples of {table}"))?;
            let columns = crate::storage::common::duplicate_key_columns(table, "timestamp_us");
            self.client
                .query(&format!(
                    "OPTIMIZE TABLE {table} FINAL DEDUPLICATE BY {columns}"
                ))
                .execute()
                .await
                .with_context(|| format!("Failed to remove the duplicate samples of {table}"))?;
            let after: u64 = self
                .client
                .query(&count_sql)
                .fetch_one()
                .await
                .with_context(|| format!("Failed to count the samples of {table}"))?;
            removed += before.saturating_sub(after);
        }
        Ok(removed)
    }

    async fn delete_series(&self, sensor_uuid: &str) -> Result<bool> {
        let uuid = Uuid::from_str(sensor_uuid).map_err(|e| {
            StorageError::invalid_data_format(
                &format!("Invalid UUID '{}': {}", sensor_uuid, e),
                None,
                None,
            )
        })?;
        let sensor_id = uuid_to_sensor_id(&uuid)?;
        let Some((_, sensor)) = self.get_sensor_metadata(sensor_uuid).await? else {
            // A publish that overlapped an earlier delete may have left samples behind
            self.delete_samples_without_sensor(sensor_id).await?;
            return Ok(false);
        };

        // ClickHouse has no transaction: the samples first, as no publish registers the sensor
        // again while its row exists, then the labels and the sensor row
        let table = Self::sensor_table_name(sensor.sensor_type);
        self.client
            .query(&format!("DELETE FROM {table} WHERE sensor_id = ?"))
            .bind(sensor_id)
            .execute()
            .await
            .with_context(|| format!("Failed to delete series rows from {table}"))?;
        for table in ["labels", "sensors"] {
            self.delete_until_gone(table, "sensor_id = ?", |query| query.bind(sensor_id))
                .await
                .with_context(|| format!("Failed to delete series rows from {table}"))?;
        }
        self.delete_samples_without_sensor(sensor_id).await?;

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

        let table = Self::sensor_table_name(sensor.sensor_type);
        let start_us = datetime_to_micros(&start_time);
        let end_us = datetime_to_micros(&end_time);

        // Lightweight deletes do not report the number of deleted rows, so count first.
        let count_sql = format!(
            "SELECT count() FROM {table} WHERE sensor_id = ? AND timestamp_us BETWEEN ? AND ?"
        );
        let count: u64 = self
            .client
            .query(&count_sql)
            .bind(sensor_id)
            .bind(start_us)
            .bind(end_us)
            .fetch_one()
            .await
            .with_context(|| format!("Failed to count samples to delete from {table}"))?;

        if count > 0 {
            self.delete_until_gone(
                table,
                "sensor_id = ? AND timestamp_us BETWEEN ? AND ?",
                |query| query.bind(sensor_id).bind(start_us).bind(end_us),
            )
            .await
            .with_context(|| format!("Failed to delete samples from {table}"))?;
        }

        Ok(Some(count))
    }

    async fn list_series(
        &self,
        metric_filter: Option<&str>,
        limit: Option<usize>,
        bookmark: Option<&str>,
    ) -> Result<crate::storage::ListSeriesResult> {
        let bookmark_id = if let Some(bookmark_str) = bookmark {
            Some(bookmark_str.parse::<u64>().map_err(|e| {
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
        let fetch_limit = effective_limit.saturating_add(1);

        let (query, use_filter, use_bookmark) =
            match (metric_filter.is_some(), bookmark_id.is_some()) {
                (true, true) => (
                    r#"
                    SELECT s.sensor_id, s.uuid, s.name, s.type,
                           COALESCE(u.name, '') as unit_name,
                           COALESCE(u.description, '') as unit_description
                    FROM sensors s FINAL
                    LEFT JOIN units u FINAL ON s.unit = u.id
                    WHERE s.name = ? AND s.sensor_id > ?
                    ORDER BY s.sensor_id ASC
                    LIMIT ?
                "#,
                    true,
                    true,
                ),
                (true, false) => (
                    r#"
                    SELECT s.sensor_id, s.uuid, s.name, s.type,
                           COALESCE(u.name, '') as unit_name,
                           COALESCE(u.description, '') as unit_description
                    FROM sensors s FINAL
                    LEFT JOIN units u FINAL ON s.unit = u.id
                    WHERE s.name = ?
                    ORDER BY s.sensor_id ASC
                    LIMIT ?
                "#,
                    true,
                    false,
                ),
                (false, true) => (
                    r#"
                    SELECT s.sensor_id, s.uuid, s.name, s.type,
                           COALESCE(u.name, '') as unit_name,
                           COALESCE(u.description, '') as unit_description
                    FROM sensors s FINAL
                    LEFT JOIN units u FINAL ON s.unit = u.id
                    WHERE s.sensor_id > ?
                    ORDER BY s.sensor_id ASC
                    LIMIT ?
                "#,
                    false,
                    true,
                ),
                (false, false) => (
                    r#"
                    SELECT s.sensor_id, s.uuid, s.name, s.type,
                           COALESCE(u.name, '') as unit_name,
                           COALESCE(u.description, '') as unit_description
                    FROM sensors s FINAL
                    LEFT JOIN units u FINAL ON s.unit = u.id
                    ORDER BY s.sensor_id ASC
                    LIMIT ?
                "#,
                    false,
                    false,
                ),
            };

        #[derive(clickhouse::Row, serde::Deserialize)]
        struct SensorRow {
            sensor_id: u64,
            #[serde(with = "clickhouse::serde::uuid")]
            uuid: Uuid,
            name: String,
            r#type: String,
            unit_name: String,
            unit_description: String,
        }

        let mut query_builder = self.client.query(query);
        if use_filter {
            query_builder = query_builder.bind(metric_filter.unwrap());
        }
        if use_bookmark {
            query_builder = query_builder.bind(bookmark_id.unwrap());
        }
        let mut cursor = query_builder
            .bind(fetch_limit as u64)
            .fetch::<SensorRow>()
            .map_err(|e| map_clickhouse_error(e, None, None))?;

        // Process sensors directly from cursor
        let mut sensors = Vec::new();
        let mut last_sensor_id = None;
        let mut has_more = false;

        while let Some(row) = cursor.next().await? {
            if sensors.len() == effective_limit {
                has_more = true;
                break;
            }

            let sensor_id = row.sensor_id;
            last_sensor_id = Some(sensor_id);
            let uuid = row.uuid;
            let name = row.name;
            let sensor_type_str = row.r#type;

            let sensor_type = SensorType::from_str(&sensor_type_str).map_err(|e| {
                StorageError::invalid_data_format(
                    &format!("Failed to parse sensor type '{}': {}", sensor_type_str, e),
                    Some(uuid),
                    Some(&name),
                )
            })?;

            // Create unit from JOIN result if unit name exists (not empty string)
            let unit = if !row.unit_name.is_empty() {
                Some(Unit {
                    name: row.unit_name,
                    description: if row.unit_description.is_empty() {
                        None
                    } else {
                        Some(row.unit_description)
                    },
                })
            } else {
                None
            };

            sensors.push((
                sensor_id,
                Sensor {
                    uuid,
                    name,
                    sensor_type,
                    unit,
                    labels: SensAppLabels::new(),
                },
            ));
        }

        // One query for the labels of the whole page, not one per series
        let sensor_ids: Vec<u64> = sensors.iter().map(|(sensor_id, _)| *sensor_id).collect();
        let mut labels = self.labels_of_sensors(&sensor_ids).await?;
        let sensors: Vec<Sensor> = sensors
            .into_iter()
            .map(|(sensor_id, mut sensor)| {
                sensor.labels = labels.remove(&sensor_id).unwrap_or_default();
                sensor
            })
            .collect();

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
        let query = r#"
            SELECT
                s.name AS name,
                s.type AS type,
                count(DISTINCT s.sensor_id) AS sensor_count,
                arraySort(groupUniqArrayArray(k.keys)) AS label_keys
            FROM sensors AS s FINAL
            LEFT JOIN (
                SELECT sensor_id, groupUniqArray(name) AS keys FROM labels GROUP BY sensor_id
            ) AS k ON k.sensor_id = s.sensor_id
            GROUP BY s.name, s.type
            ORDER BY s.name ASC
        "#;

        #[derive(clickhouse::Row, serde::Deserialize)]
        struct MetricRow {
            name: String,
            #[serde(rename = "type")]
            type_str: String,
            sensor_count: u64,
            label_keys: Vec<String>,
        }

        let mut cursor = self
            .client
            .query(query)
            .fetch::<MetricRow>()
            .map_err(|e| map_clickhouse_error(e, None, None))?;

        let mut metrics = Vec::new();

        while let Some(MetricRow {
            name,
            type_str,
            sensor_count,
            label_keys,
        }) = cursor.next().await?
        {
            let sensor_type = SensorType::from_str(&type_str).map_err(|e| {
                StorageError::invalid_data_format(
                    &format!("Failed to parse sensor type '{}': {}", type_str, e),
                    None,
                    Some(&name),
                )
            })?;

            let metric = Metric::new(
                name,
                sensor_type,
                None, // unit - we'll need to query this separately if needed
                sensor_count as i64,
                label_keys,
            );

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
        let uuid = Uuid::from_str(sensor_uuid).map_err(|e| {
            StorageError::invalid_data_format(
                &format!("Invalid UUID '{}': {}", sensor_uuid, e),
                None,
                None,
            )
        })?;

        let sensor_id = uuid_to_sensor_id(&uuid)?;

        // First, get sensor metadata
        let sensor_query = r#"
            SELECT
                s.uuid,
                s.name,
                s.type,
                u.name AS unit_name,
                u.description AS unit_description
            FROM sensors s FINAL
            LEFT JOIN units u FINAL ON s.unit = u.id
            WHERE s.sensor_id = ?
            LIMIT 1
        "#;

        #[derive(clickhouse::Row, serde::Deserialize)]
        struct SensorMetadataRow {
            #[serde(with = "clickhouse::serde::uuid")]
            uuid: Uuid,
            name: String,
            r#type: String,
            unit_name: String, // Changed from Option<String> to String
            unit_description: Option<String>,
        }

        let mut sensor_cursor = self
            .client
            .query(sensor_query)
            .bind(sensor_id)
            .fetch::<SensorMetadataRow>()
            .map_err(|e| map_clickhouse_error(e, Some(uuid), None))?;

        // Another UUID may have the same key: it is never stored, see `register_sensors`
        let Some(row) = sensor_cursor.next().await?.filter(|row| row.uuid == uuid) else {
            return Ok(None);
        };

        let uuid = row.uuid;
        let name = row.name;
        let sensor_type_str = row.r#type;

        let sensor_type = SensorType::from_str(&sensor_type_str).map_err(|e| {
            StorageError::invalid_data_format(
                &format!("Failed to parse sensor type '{}': {}", sensor_type_str, e),
                Some(uuid),
                Some(&name),
            )
        })?;

        // Create unit from query results
        let unit = if !row.unit_name.is_empty() {
            Some(Unit {
                name: row.unit_name,
                description: row.unit_description,
            })
        } else {
            None
        };

        // Get labels
        let labels_query =
            "SELECT name, COALESCE(description, '') FROM labels FINAL WHERE sensor_id = ?";
        let mut labels_cursor = self
            .client
            .query(labels_query)
            .bind(sensor_id)
            .fetch::<(String, String)>()
            .map_err(|e| map_clickhouse_error(e, Some(uuid), Some(&name)))?;

        let mut labels = Vec::new();
        while let Some((label_name, label_description)) = labels_cursor.next().await? {
            labels.push((label_name, label_description));
        }

        // Query samples based on sensor type and time range
        let samples = self
            .query_samples_by_type(
                sensor_id,
                &sensor_type,
                start_time,
                end_time,
                limit.unwrap_or(DEFAULT_QUERY_LIMIT),
            )
            .await?;

        let sensor_data = SensorData {
            sensor: Sensor {
                uuid,
                name,
                sensor_type,
                unit,
                labels: SensAppLabels::from(labels),
            },
            samples,
        };

        Ok(Some(sensor_data))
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
                let aggregation_query = AggregatedSamplesQuery {
                    sensor_id,
                    start_time_us,
                    end_time_us,
                    step_us: step_ms.checked_mul(1000).context("step is too large")?,
                    origin_us: start_time_us.unwrap_or(0),
                    aggregation,
                    limit: options.limit,
                };

                let samples = match sensor.sensor_type {
                    SensorType::Integer => {
                        self.query_integer_samples_aggregated(&aggregation_query)
                            .await?
                    }
                    SensorType::Numeric => {
                        self.query_numeric_samples_aggregated(&aggregation_query)
                            .await?
                    }
                    SensorType::Float => {
                        self.query_float_samples_aggregated(&aggregation_query)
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
        let Some((sensor_id, sensor)) = self.get_sensor_metadata(sensor_uuid).await? else {
            return Ok(None);
        };

        let start_time_us = start_time.as_ref().map(datetime_to_micros);
        let end_time_us = end_time.as_ref().map(datetime_to_micros);
        let table_name = Self::sensor_table_name(sensor.sensor_type);

        // The newest time is read, then its samples: a delete of that time between the two
        // statements leaves nothing, although older samples may remain. Try again.
        for _ in 0..crate::storage::common::LATEST_ATTEMPTS {
            let Some(latest_timestamp_us) = self
                .query_latest_timestamp_us(table_name, sensor_id, start_time_us, end_time_us)
                .await?
            else {
                return Ok(None);
            };

            let samples = self
                .query_samples_by_type(
                    sensor_id,
                    &sensor.sensor_type,
                    Some(micros_to_datetime(latest_timestamp_us)),
                    Some(micros_to_datetime(latest_timestamp_us)),
                    1,
                )
                .await?;
            if !samples.is_empty() {
                return Ok(Some(SensorData::new(sensor, samples)));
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
        if matchers.is_empty() {
            return Ok(Vec::new());
        }

        let (name_matchers, label_matchers): (Vec<_>, Vec<_>) = matchers
            .iter()
            .partition(|matcher| matcher.is_name_matcher());

        let sensors = self
            .find_sensors_by_matchers(&name_matchers, &label_matchers, numeric_only, None)
            .await?;

        if sensors.is_empty() {
            return Ok(Vec::new());
        }

        let limit = limit.unwrap_or(DEFAULT_QUERY_LIMIT);
        let mut results = Vec::with_capacity(sensors.len());

        for (sensor_id, sensor) in sensors {
            let samples = self
                .query_samples_by_type(sensor_id, &sensor.sensor_type, start_time, end_time, limit)
                .await?;

            results.push(SensorData::new(sensor, samples));
        }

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

    /// Health check for ClickHouse storage
    /// Executes a simple SELECT 1 query to verify database connectivity
    async fn health_check(&self) -> Result<()> {
        // Bounded, so that a hung ClickHouse makes readiness fail fast: probes and the metrics
        // scrape are not willing to wait for the HTTP request timeout.
        tokio::time::timeout(
            HEALTH_CHECK_TIMEOUT,
            self.client.query("SELECT 1").execute(),
        )
        .await
        .map_err(|_| StorageError::Unavailable("health check timed out".to_string()))?
        .context("ClickHouse health check failed")?;
        Ok(())
    }

    #[cfg(any(test, feature = "test-utils"))]
    async fn cleanup_test_data(&self) -> Result<()> {
        clickhouse_utilities::test_utils::cleanup_test_data(&self.client).await
    }
}

impl ClickHouseStorage {
    async fn query_integer_samples_aggregated(
        &self,
        query: &AggregatedSamplesQuery,
    ) -> Result<TypedSamples> {
        let limit = query.limit.unwrap_or(DEFAULT_QUERY_LIMIT);
        let bucket_expr = Self::aggregated_bucket_select(query);
        let group_by = Self::aggregated_group_by(query);
        let where_clause = clickhouse_time_where(query.start_time_us, query.end_time_us);

        match query.aggregation {
            Aggregation::Avg => {
                #[derive(clickhouse::Row, serde::Deserialize)]
                struct Row {
                    bucket_us: i64,
                    value: f64,
                }

                let sql = format!(
                    "SELECT {bucket_expr} AS bucket_us, avg(value) AS value FROM integer_values WHERE sensor_id = ?{where_clause} GROUP BY {group_by} ORDER BY bucket_us ASC LIMIT {limit}"
                );
                let mut cursor = self.client.query(&sql).bind(query.sensor_id);
                if let Some(start_time_us) = query.start_time_us {
                    cursor = cursor.bind(start_time_us);
                }
                if let Some(end_time_us) = query.end_time_us {
                    cursor = cursor.bind(end_time_us);
                }
                let mut rows_cursor = cursor
                    .fetch::<Row>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;
                let mut samples = smallvec::smallvec![];
                while let Some(row) = rows_cursor
                    .next()
                    .await
                    .map_err(|e| map_clickhouse_error(e, None, None))?
                {
                    samples.push(Sample {
                        datetime: micros_to_datetime(row.bucket_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Float(samples))
            }
            Aggregation::Count => {
                #[derive(clickhouse::Row, serde::Deserialize)]
                struct Row {
                    bucket_us: i64,
                    value: i64,
                }

                let sql = format!(
                    "SELECT {bucket_expr} AS bucket_us, toInt64(count()) AS value FROM integer_values WHERE sensor_id = ?{where_clause} GROUP BY {group_by} ORDER BY bucket_us ASC LIMIT {limit}"
                );
                let mut cursor = self.client.query(&sql).bind(query.sensor_id);
                if let Some(start_time_us) = query.start_time_us {
                    cursor = cursor.bind(start_time_us);
                }
                if let Some(end_time_us) = query.end_time_us {
                    cursor = cursor.bind(end_time_us);
                }
                let mut rows_cursor = cursor
                    .fetch::<Row>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;
                let mut samples = smallvec::smallvec![];
                while let Some(row) = rows_cursor
                    .next()
                    .await
                    .map_err(|e| map_clickhouse_error(e, None, None))?
                {
                    samples.push(Sample {
                        datetime: micros_to_datetime(row.bucket_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
            _ => {
                #[derive(clickhouse::Row, serde::Deserialize)]
                struct Row {
                    bucket_us: i64,
                    value: i64,
                }

                let expression = clickhouse_integer_expression(query.aggregation);
                let sql = format!(
                    "SELECT {bucket_expr} AS bucket_us, {expression} AS value FROM integer_values WHERE sensor_id = ?{where_clause} GROUP BY {group_by} ORDER BY bucket_us ASC LIMIT {limit}"
                );
                let mut cursor = self.client.query(&sql).bind(query.sensor_id);
                if let Some(start_time_us) = query.start_time_us {
                    cursor = cursor.bind(start_time_us);
                }
                if let Some(end_time_us) = query.end_time_us {
                    cursor = cursor.bind(end_time_us);
                }
                let mut rows_cursor = cursor
                    .fetch::<Row>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;
                let mut samples = smallvec::smallvec![];
                while let Some(row) = rows_cursor
                    .next()
                    .await
                    .map_err(|e| map_clickhouse_error(e, None, None))?
                {
                    samples.push(Sample {
                        datetime: micros_to_datetime(row.bucket_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
        }
    }

    async fn query_float_samples_aggregated(
        &self,
        query: &AggregatedSamplesQuery,
    ) -> Result<TypedSamples> {
        let limit = query.limit.unwrap_or(DEFAULT_QUERY_LIMIT);
        let bucket_expr = Self::aggregated_bucket_select(query);
        let group_by = Self::aggregated_group_by(query);
        let where_clause = clickhouse_time_where(query.start_time_us, query.end_time_us);

        match query.aggregation {
            Aggregation::Count => {
                #[derive(clickhouse::Row, serde::Deserialize)]
                struct Row {
                    bucket_us: i64,
                    value: i64,
                }

                let sql = format!(
                    "SELECT {bucket_expr} AS bucket_us, toInt64(count()) AS value FROM float_values WHERE sensor_id = ?{where_clause} GROUP BY {group_by} ORDER BY bucket_us ASC LIMIT {limit}"
                );
                let mut cursor = self.client.query(&sql).bind(query.sensor_id);
                if let Some(start_time_us) = query.start_time_us {
                    cursor = cursor.bind(start_time_us);
                }
                if let Some(end_time_us) = query.end_time_us {
                    cursor = cursor.bind(end_time_us);
                }
                let mut rows_cursor = cursor
                    .fetch::<Row>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;
                let mut samples = smallvec::smallvec![];
                while let Some(row) = rows_cursor
                    .next()
                    .await
                    .map_err(|e| map_clickhouse_error(e, None, None))?
                {
                    samples.push(Sample {
                        datetime: micros_to_datetime(row.bucket_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
            _ => {
                #[derive(clickhouse::Row, serde::Deserialize)]
                struct Row {
                    bucket_us: i64,
                    value: f64,
                }

                let expression = clickhouse_float_expression(query.aggregation);
                let sql = format!(
                    "SELECT {bucket_expr} AS bucket_us, {expression} AS value FROM float_values WHERE sensor_id = ?{where_clause} GROUP BY {group_by} ORDER BY bucket_us ASC LIMIT {limit}"
                );
                let mut cursor = self.client.query(&sql).bind(query.sensor_id);
                if let Some(start_time_us) = query.start_time_us {
                    cursor = cursor.bind(start_time_us);
                }
                if let Some(end_time_us) = query.end_time_us {
                    cursor = cursor.bind(end_time_us);
                }
                let mut rows_cursor = cursor
                    .fetch::<Row>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;
                let mut samples = smallvec::smallvec![];
                while let Some(row) = rows_cursor
                    .next()
                    .await
                    .map_err(|e| map_clickhouse_error(e, None, None))?
                {
                    samples.push(Sample {
                        datetime: micros_to_datetime(row.bucket_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Float(samples))
            }
        }
    }

    async fn query_numeric_samples_aggregated(
        &self,
        query: &AggregatedSamplesQuery,
    ) -> Result<TypedSamples> {
        let limit = query.limit.unwrap_or(DEFAULT_QUERY_LIMIT);
        let bucket_expr = Self::aggregated_bucket_select(query);
        let group_by = Self::aggregated_group_by(query);
        let where_clause = clickhouse_time_where(query.start_time_us, query.end_time_us);

        match query.aggregation {
            Aggregation::Count => {
                #[derive(clickhouse::Row, serde::Deserialize)]
                struct Row {
                    bucket_us: i64,
                    value: i64,
                }

                let sql = format!(
                    "SELECT {bucket_expr} AS bucket_us, toInt64(count()) AS value FROM numeric_values WHERE sensor_id = ?{where_clause} GROUP BY {group_by} ORDER BY bucket_us ASC LIMIT {limit}"
                );
                let mut cursor = self.client.query(&sql).bind(query.sensor_id);
                if let Some(start_time_us) = query.start_time_us {
                    cursor = cursor.bind(start_time_us);
                }
                if let Some(end_time_us) = query.end_time_us {
                    cursor = cursor.bind(end_time_us);
                }
                let mut rows_cursor = cursor
                    .fetch::<Row>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;
                let mut samples = smallvec::smallvec![];
                while let Some(row) = rows_cursor
                    .next()
                    .await
                    .map_err(|e| map_clickhouse_error(e, None, None))?
                {
                    samples.push(Sample {
                        datetime: micros_to_datetime(row.bucket_us),
                        value: row.value,
                    });
                }
                Ok(TypedSamples::Integer(samples))
            }
            _ => {
                #[derive(clickhouse::Row, serde::Deserialize)]
                struct Row {
                    bucket_us: i64,
                    value: i128,
                }

                let expression = clickhouse_numeric_expression(query.aggregation);
                let sql = format!(
                    "SELECT {bucket_expr} AS bucket_us, {expression} AS value FROM numeric_values WHERE sensor_id = ?{where_clause} GROUP BY {group_by} ORDER BY bucket_us ASC LIMIT {limit}"
                );
                let mut cursor = self.client.query(&sql).bind(query.sensor_id);
                if let Some(start_time_us) = query.start_time_us {
                    cursor = cursor.bind(start_time_us);
                }
                if let Some(end_time_us) = query.end_time_us {
                    cursor = cursor.bind(end_time_us);
                }
                let mut rows_cursor = cursor
                    .fetch::<Row>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;
                let mut samples = smallvec::smallvec![];
                while let Some(row) = rows_cursor
                    .next()
                    .await
                    .map_err(|e| map_clickhouse_error(e, None, None))?
                {
                    samples.push(Sample {
                        datetime: micros_to_datetime(row.bucket_us),
                        value: decimal_from_clickhouse_raw(row.value)?,
                    });
                }
                Ok(TypedSamples::Numeric(samples))
            }
        }
    }

    /// Query samples by type with time range filtering
    async fn query_samples_by_type(
        &self,
        sensor_id: u64,
        sensor_type: &SensorType,
        start_time: Option<SensAppDateTime>,
        end_time: Option<SensAppDateTime>,
        limit: usize,
    ) -> Result<TypedSamples> {
        // Initialize typed_samples based on sensor_type
        let mut typed_samples = match sensor_type {
            SensorType::Integer => TypedSamples::Integer(smallvec::smallvec![]),
            SensorType::Numeric => TypedSamples::Numeric(smallvec::smallvec![]),
            SensorType::Float => TypedSamples::Float(smallvec::smallvec![]),
            SensorType::String => TypedSamples::String(smallvec::smallvec![]),
            SensorType::Boolean => TypedSamples::Boolean(smallvec::smallvec![]),
            SensorType::Location => TypedSamples::Location(smallvec::smallvec![]),
            SensorType::Json => TypedSamples::Json(smallvec::smallvec![]),
            SensorType::Blob => TypedSamples::Blob(smallvec::smallvec![]),
        };

        // Build time range conditions
        let mut time_conditions = Vec::new();
        let mut bind_values = Vec::new();

        bind_values.push(sensor_id.to_string());

        if let Some(start) = start_time {
            time_conditions.push("timestamp_us >= ?");
            bind_values.push(datetime_to_micros(&start).to_string());
        }

        if let Some(end) = end_time {
            time_conditions.push("timestamp_us <= ?");
            bind_values.push(datetime_to_micros(&end).to_string());
        }

        let time_where = if time_conditions.is_empty() {
            String::new()
        } else {
            format!(" AND {}", time_conditions.join(" AND "))
        };

        match sensor_type {
            SensorType::Integer => {
                let query = format!(
                    "SELECT timestamp_us, value FROM integer_values WHERE sensor_id = ?{} ORDER BY timestamp_us ASC LIMIT {}",
                    time_where, limit
                );

                let mut cursor = self.client.query(&query).bind(sensor_id);

                for bind_value in bind_values.into_iter().skip(1) {
                    cursor = cursor.bind(bind_value.parse::<i64>()?);
                }

                let mut result_cursor = cursor
                    .fetch::<(i64, i64)>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;

                if let TypedSamples::Integer(ref mut samples) = typed_samples {
                    while let Some((timestamp_us, value)) = result_cursor.next().await? {
                        samples.push(Sample {
                            datetime: micros_to_datetime(timestamp_us),
                            value,
                        });
                    }
                }
            }
            SensorType::Numeric => {
                let query = format!(
                    "SELECT timestamp_us, value FROM numeric_values WHERE sensor_id = ?{} ORDER BY timestamp_us ASC LIMIT {}",
                    time_where, limit
                );

                let mut cursor = self.client.query(&query).bind(sensor_id);

                for bind_value in bind_values.into_iter().skip(1) {
                    cursor = cursor.bind(bind_value.parse::<i64>()?);
                }

                let mut result_cursor = cursor
                    .fetch::<(i64, i128)>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;

                if let TypedSamples::Numeric(ref mut samples) = typed_samples {
                    while let Some((timestamp_us, value_raw)) = result_cursor.next().await? {
                        samples.push(Sample {
                            datetime: micros_to_datetime(timestamp_us),
                            value: decimal_from_clickhouse_raw(value_raw)?,
                        });
                    }
                }
            }
            SensorType::Float => {
                let query = format!(
                    "SELECT timestamp_us, value FROM float_values WHERE sensor_id = ?{} ORDER BY timestamp_us ASC LIMIT {}",
                    time_where, limit
                );

                let mut cursor = self.client.query(&query).bind(sensor_id);

                for bind_value in bind_values.into_iter().skip(1) {
                    cursor = cursor.bind(bind_value.parse::<i64>()?);
                }

                let mut result_cursor = cursor
                    .fetch::<(i64, f64)>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;

                if let TypedSamples::Float(ref mut samples) = typed_samples {
                    while let Some((timestamp_us, value)) = result_cursor.next().await? {
                        samples.push(Sample {
                            datetime: micros_to_datetime(timestamp_us),
                            value,
                        });
                    }
                }
            }
            SensorType::String => {
                let query = format!(
                    "SELECT timestamp_us, value FROM string_values WHERE sensor_id = ?{} ORDER BY timestamp_us ASC LIMIT {}",
                    time_where, limit
                );

                let mut cursor = self.client.query(&query).bind(sensor_id);

                for bind_value in bind_values.into_iter().skip(1) {
                    cursor = cursor.bind(bind_value.parse::<i64>()?);
                }

                let mut result_cursor = cursor
                    .fetch::<(i64, String)>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;

                if let TypedSamples::String(ref mut samples) = typed_samples {
                    while let Some((timestamp_us, value)) = result_cursor.next().await? {
                        samples.push(Sample {
                            datetime: micros_to_datetime(timestamp_us),
                            value,
                        });
                    }
                }
            }
            SensorType::Boolean => {
                let query = format!(
                    "SELECT timestamp_us, value FROM boolean_values WHERE sensor_id = ?{} ORDER BY timestamp_us ASC LIMIT {}",
                    time_where, limit
                );

                let mut cursor = self.client.query(&query).bind(sensor_id);

                for bind_value in bind_values.into_iter().skip(1) {
                    cursor = cursor.bind(bind_value.parse::<i64>()?);
                }

                let mut result_cursor = cursor
                    .fetch::<(i64, bool)>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;

                if let TypedSamples::Boolean(ref mut samples) = typed_samples {
                    while let Some((timestamp_us, value)) = result_cursor.next().await? {
                        samples.push(Sample {
                            datetime: micros_to_datetime(timestamp_us),
                            value,
                        });
                    }
                }
            }
            SensorType::Location => {
                let query = format!(
                    "SELECT timestamp_us, latitude, longitude FROM location_values WHERE sensor_id = ?{} ORDER BY timestamp_us ASC LIMIT {}",
                    time_where, limit
                );

                let mut cursor = self.client.query(&query).bind(sensor_id);

                for bind_value in bind_values.into_iter().skip(1) {
                    cursor = cursor.bind(bind_value.parse::<i64>()?);
                }

                let mut result_cursor = cursor
                    .fetch::<(i64, f64, f64)>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;

                if let TypedSamples::Location(ref mut samples) = typed_samples {
                    while let Some((timestamp_us, latitude, longitude)) =
                        result_cursor.next().await?
                    {
                        samples.push(Sample {
                            datetime: micros_to_datetime(timestamp_us),
                            value: Point::new(longitude, latitude),
                        });
                    }
                }
            }
            SensorType::Json => {
                let query = format!(
                    "SELECT timestamp_us, value FROM json_values WHERE sensor_id = ?{} ORDER BY timestamp_us ASC LIMIT {}",
                    time_where, limit
                );

                let mut cursor = self.client.query(&query).bind(sensor_id);

                for bind_value in bind_values.into_iter().skip(1) {
                    cursor = cursor.bind(bind_value.parse::<i64>()?);
                }

                let mut result_cursor = cursor
                    .fetch::<(i64, String)>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;

                if let TypedSamples::Json(ref mut samples) = typed_samples {
                    while let Some((timestamp_us, value_str)) = result_cursor.next().await? {
                        let value: JsonValue = serde_json::from_str(&value_str).map_err(|e| {
                            StorageError::invalid_data_format(
                                &format!("Failed to parse JSON value: {}", e),
                                None,
                                None,
                            )
                        })?;

                        samples.push(Sample {
                            datetime: micros_to_datetime(timestamp_us),
                            value,
                        });
                    }
                }
            }
            SensorType::Blob => {
                let query = format!(
                    "SELECT timestamp_us, value FROM blob_values WHERE sensor_id = ?{} ORDER BY timestamp_us ASC LIMIT {}",
                    time_where, limit
                );

                let mut cursor = self.client.query(&query).bind(sensor_id);

                for bind_value in bind_values.into_iter().skip(1) {
                    cursor = cursor.bind(bind_value.parse::<i64>()?);
                }

                let mut result_cursor = cursor
                    .fetch::<(i64, String)>()
                    .map_err(|e| map_clickhouse_error(e, None, None))?;

                if let TypedSamples::Blob(ref mut samples) = typed_samples {
                    while let Some((timestamp_us, value_str)) = result_cursor.next().await? {
                        let value = base64::prelude::BASE64_STANDARD
                            .decode(&value_str)
                            .map_err(|e| {
                                StorageError::invalid_data_format(
                                    &format!("Failed to decode base64 blob: {}", e),
                                    None,
                                    None,
                                )
                            })?;

                        samples.push(Sample {
                            datetime: micros_to_datetime(timestamp_us),
                            value,
                        });
                    }
                }
            }
        }

        Ok(typed_samples)
    }
}

fn clickhouse_time_where(start_time_us: Option<i64>, end_time_us: Option<i64>) -> String {
    let mut conditions = String::new();
    if start_time_us.is_some() {
        conditions.push_str(" AND timestamp_us >= ?");
    }
    if end_time_us.is_some() {
        conditions.push_str(" AND timestamp_us <= ?");
    }
    conditions
}

/// The aggregate of the values of a bucket. Sums are computed on a wider type and cast back with
/// `accurateCast`, which fails when the result does not fit: `sum` of `Int64` and of
/// `Decimal(38, 8)` wraps silently. The Numeric average is the exact sum divided by the count,
/// truncated to 8 decimals: `avg` of a decimal is a `Float64`.
fn clickhouse_integer_expression(aggregation: Aggregation) -> &'static str {
    match aggregation {
        Aggregation::Min => "min(value)",
        Aggregation::Max => "max(value)",
        Aggregation::Sum => "accurateCast(sum(toInt128(value)), 'Int64')",
        Aggregation::First => "argMin(value, timestamp_us)",
        Aggregation::Last | Aggregation::Latest => "argMax(value, timestamp_us)",
        Aggregation::Avg | Aggregation::Count => unreachable!("handled separately"),
    }
}

fn clickhouse_float_expression(aggregation: Aggregation) -> &'static str {
    match aggregation {
        Aggregation::Avg => "avg(value)",
        Aggregation::Min => "min(value)",
        Aggregation::Max => "max(value)",
        Aggregation::Sum => "sum(value)",
        Aggregation::First => "argMin(value, timestamp_us)",
        Aggregation::Last | Aggregation::Latest => "argMax(value, timestamp_us)",
        Aggregation::Count => unreachable!("handled separately"),
    }
}

fn clickhouse_numeric_expression(aggregation: Aggregation) -> &'static str {
    match aggregation {
        // The sum must fit in a `Decimal`, as on the other backends, where the average is the
        // sum divided by the count
        Aggregation::Avg => {
            "accurateCast((sum(toDecimal256(value, 8)) + throwIf(abs(sum(toDecimal256(value, 8))) > toDecimal256('79228162514264337593543950335', 0), 'the sum of a bucket does not fit')) / count(), 'Decimal(38, 8)')"
        }
        Aggregation::Min => "min(value)",
        Aggregation::Max => "max(value)",
        Aggregation::Sum => "accurateCast(sum(toDecimal256(value, 8)), 'Decimal(38, 8)')",
        Aggregation::First => "argMin(value, timestamp_us)",
        Aggregation::Last | Aggregation::Latest => "argMax(value, timestamp_us)",
        Aggregation::Count => unreachable!("handled separately"),
    }
}

#[cfg(test)]
mod connection_tests {
    use super::*;

    #[tokio::test]
    async fn supports_http_and_https_connection_strings() {
        let plain = ClickHouseStorage::connect("clickhouse://reader:secret@localhost/sensapp")
            .await
            .unwrap();
        assert_eq!(plain.endpoint_url, "http://localhost:8123");

        let secure = ClickHouseStorage::connect("clickhouses://reader:secret@example.com/sensapp")
            .await
            .unwrap();
        assert_eq!(secure.endpoint_url, "https://example.com:8443");
        assert_eq!(secure.database.as_deref(), Some("sensapp"));

        let custom_port =
            ClickHouseStorage::connect("clickhouses://reader:secret@example.com:9443/sensapp")
                .await
                .unwrap();
        assert_eq!(custom_port.endpoint_url, "https://example.com:9443");

        crate::storage::storage_factory::create_storage_from_connection_string(
            "clickhouses://reader:secret@example.com/sensapp",
        )
        .await
        .unwrap();
    }
    /// A server that accepts the connection and never answers must not block readiness.
    #[tokio::test(start_paused = true)]
    async fn health_check_gives_up_on_a_hung_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket); // never read, never answer
            }
        });

        let storage = ClickHouseStorage::connect(&format!("clickhouse://127.0.0.1:{port}/hung"))
            .await
            .unwrap();
        let started = tokio::time::Instant::now();
        let error = storage.health_check().await.unwrap_err();

        assert!(started.elapsed() <= HEALTH_CHECK_TIMEOUT + std::time::Duration::from_secs(1));
        assert!(
            matches!(
                error.downcast_ref::<StorageError>(),
                Some(StorageError::Unavailable(_))
            ),
            "{error:#}"
        );
    }
}
