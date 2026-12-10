//! Aggregating the series that are not numbers. A boolean series is aggregated as integers, `true`
//! being 1 and `false` 0. A string series cannot be aggregated or simplified: the client is told
//! so with a 400, not an anonymous 500. These tests run on the backend selected by
//! `TEST_DATABASE_URL`, through the real router.

use crate::common::{DatabaseType, TestDb};
use anyhow::Result;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use sensapp::config::load_configuration_for_tests;
use sensapp::datamodel::batch_builder::BatchBuilder;
use sensapp::datamodel::{Sample, Sensor, SensorType, TypedSamples};
use sensapp::http::metrics::HttpMetrics;
use sensapp::http::server::{RouterSettings, build_router};
use sensapp::http::state::HttpServerState;
use sensapp::storage::StorageInstance;
use serde_json::Value;
use serial_test::serial;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;
use uuid::Uuid;

static INIT: std::sync::Once = std::sync::Once::new();

fn ensure_config() {
    INIT.call_once(|| {
        load_configuration_for_tests().expect("Failed to load configuration for tests");
    });
}

fn app(storage: Arc<dyn StorageInstance>) -> Router {
    let state = HttpServerState {
        name: Arc::new("SensApp Test".to_string()),
        storage,
        metrics: Arc::new(HttpMetrics::new()),
        influxdb_with_numeric: false,
        max_query_samples: sensapp::http::limits::DEFAULT_MAX_QUERY_SAMPLES,
        auth: None,
    };
    let settings = RouterSettings {
        max_body_bytes: 1024 * 1024,
        request_timeout: Duration::from_secs(30),
        write_timeout: Duration::from_secs(30),
        maintenance_timeout: Duration::from_secs(30),
        max_concurrent_writes: 4,
        body_read_timeout: Duration::from_secs(30),
        ui_dir: None,
    };
    build_router(state, &settings)
}

async fn get(app: &Router, path: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).to_string())
}

/// 2024-01-01T00:00:00Z
const T0: f64 = 1_704_067_200.0;

fn at(seconds: f64) -> hifitime::Epoch {
    hifitime::Epoch::from_unix_seconds(T0 + seconds)
}

async fn write(
    storage: &Arc<dyn StorageInstance>,
    sensor_type: SensorType,
    samples: TypedSamples,
) -> Result<String> {
    let sensor = Arc::new(Sensor::new_without_uuid(
        format!("non_numeric_{}", Uuid::new_v4().simple()),
        sensor_type,
        None,
        None,
    )?);
    let mut batch_builder = BatchBuilder::new()?;
    batch_builder.add(sensor.clone(), samples).await?;
    batch_builder.send_what_is_left(storage.clone()).await?;
    Ok(sensor.uuid.to_string())
}

#[tokio::test]
#[serial]
async fn a_string_series_cannot_be_aggregated_or_simplified() -> Result<()> {
    ensure_config();
    let test_db = TestDb::new().await?;
    // RRDcached only stores numbers
    if test_db.db_type == DatabaseType::RRDcached {
        return Ok(());
    }
    let storage = test_db.storage();
    let uuid = write(
        &storage,
        SensorType::String,
        TypedSamples::String(
            vec![
                Sample {
                    datetime: at(0.0),
                    value: "on".to_string(),
                },
                Sample {
                    datetime: at(1.0),
                    value: "off".to_string(),
                },
            ]
            .into(),
        ),
    )
    .await?;
    let app = app(storage);

    let (status, body) = get(&app, &format!("/series/{uuid}?step=1h&aggregation=avg")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.contains("aggregation is not supported for String series"),
        "{body}"
    );

    let (status, body) = get(
        &app,
        &format!("/series/{uuid}?simplify=true&simplify_tolerance=0.1"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.contains("simplify is not supported for String series"),
        "{body}"
    );

    // Without either, the series reads as before
    let (status, body) = get(&app, &format!("/series/{uuid}?format=jsonl")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body.lines().count(), 2, "{body}");
    Ok(())
}

#[tokio::test]
#[serial]
async fn a_boolean_series_is_aggregated_as_zeros_and_ones() -> Result<()> {
    ensure_config();
    let test_db = TestDb::new().await?;
    // RRDcached only stores numbers
    if test_db.db_type == DatabaseType::RRDcached {
        return Ok(());
    }
    let storage = test_db.storage();
    // Two buckets of an hour: true, false, true, true, then false alone
    let values = [
        (0.0, true),
        (1.0, false),
        (2.0, true),
        (3.0, true),
        (3600.0, false),
    ];
    let uuid = write(
        &storage,
        SensorType::Boolean,
        TypedSamples::Boolean(
            values
                .iter()
                .map(|&(seconds, value)| Sample {
                    datetime: at(seconds),
                    value,
                })
                .collect::<Vec<_>>()
                .into(),
        ),
    )
    .await?;
    let app = app(storage);
    let start = "2024-01-01T00:00:00Z";

    for (aggregation, expected) in [
        ("avg", [Value::from(0.75), Value::from(0.0)]),
        ("sum", [Value::from(3), Value::from(0)]),
        ("count", [Value::from(4), Value::from(1)]),
        ("min", [Value::from(0), Value::from(0)]),
        ("max", [Value::from(1), Value::from(0)]),
        ("first", [Value::from(1), Value::from(0)]),
        ("last", [Value::from(1), Value::from(0)]),
    ] {
        let (status, body) = get(
            &app,
            &format!("/series/{uuid}?format=jsonl&start={start}&step=1h&aggregation={aggregation}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{aggregation}: {body}");
        let values: Vec<Value> = body
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["value"].clone())
            .collect();
        assert_eq!(values, expected, "{aggregation}: {body}");
    }

    let read = |query: &str| {
        let app = app.clone();
        let path = format!("/series/{uuid}?format=jsonl&step=1h&aggregation=avg{query}");
        async move {
            let (status, body) = get(&app, &path).await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            body.lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap()["value"].clone())
                .collect::<Vec<Value>>()
        }
    };
    // Without a start, the buckets start at 0: on the hour, as the samples
    assert_eq!(read("").await, [Value::from(0.75), Value::from(0.0)]);
    // The limit counts buckets, not samples
    assert_eq!(
        read(&format!("&start={start}&limit=1")).await,
        [Value::from(0.75)]
    );
    // The buckets are Floats, so they can be simplified
    assert_eq!(
        read("&simplify=true&simplify_tolerance=0.1").await,
        [Value::from(0.75), Value::from(0.0)]
    );
    // A raw boolean series cannot
    let (status, body) = get(
        &app,
        &format!("/series/{uuid}?simplify=true&simplify_tolerance=0.1"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.contains("simplify is not supported for Boolean series"),
        "{body}"
    );
    Ok(())
}
