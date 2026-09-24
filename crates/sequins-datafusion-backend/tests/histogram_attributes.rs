//! Histogram rows carry an `attributes` column; cold files written before the
//! column existed must stay queryable alongside new rows.

use arrow::array::{
    Array, ArrayRef, Float64Array, ListArray, StringViewArray, TimestampNanosecondArray,
    UInt64Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use opentelemetry_proto::tonic::{
    collector::metrics::v1::ExportMetricsServiceRequest,
    common::v1::{any_value::Value, AnyValue, KeyValue},
    metrics::v1::{
        metric::Data, Histogram, HistogramDataPoint, Metric, ResourceMetrics, ScopeMetrics,
    },
    resource::v1::Resource,
};
use sequins_arrow_schema::SignalType;
use sequins_datafusion_backend::DataFusionBackend;
use sequins_storage::{
    config::{ColdTierConfig, CompanionIndexConfig, HotTierConfig, LifecycleConfig, StorageConfig},
    Storage,
};
use sequins_traits::{OtlpIngest, QueryApi};
use sequins_types::models::Duration;
use std::sync::Arc;

async fn make_backend() -> (Arc<Storage>, DataFusionBackend, tempfile::TempDir) {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let config = StorageConfig {
        node_id: None,
        hot_tier: HotTierConfig {
            max_age: Duration::from_minutes(60),
            max_entries: 10_000,
        },
        cold_tier: ColdTierConfig {
            uri: sequins_cold_tier::helpers::path_to_file_uri(temp_dir.path()),
            row_block_size: 1000,
            compact_encodings: false,
            companion_index: CompanionIndexConfig {
                tantivy_enabled: false,
                bloom_enabled: false,
                trigram_enabled: false,
                cardinality_threshold: 100,
                bloom_fpr: 0.01,
            },
            index_path: None,
            max_attribute_columns: 256,
            object_store: Default::default(),
        },
        lifecycle: LifecycleConfig {
            retention: Duration::from_hours(24),
            flush_interval: Duration::from_minutes(5),
            cleanup_interval: Duration::from_hours(1),
        },
    };
    let storage = Arc::new(Storage::new(config).await.unwrap());
    let backend = DataFusionBackend::new(storage.clone());
    (storage, backend, temp_dir)
}

fn now_minus_secs(secs: u64) -> u64 {
    sequins_types::NowTime::now_ns(&sequins_types::SystemNowTime) - secs * 1_000_000_000
}

/// A histogram batch in the layout used before the `attributes` column.
fn legacy_histogram_batch(time_ns: u64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("series_id", DataType::UInt64, false),
        Field::new("metric_id", DataType::Utf8View, false),
        Field::new(
            "time_unix_nano",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("count", DataType::UInt64, false),
        Field::new("sum", DataType::Float64, false),
        Field::new(
            "bucket_counts",
            DataType::List(Arc::new(Field::new("item", DataType::UInt64, false))),
            false,
        ),
        Field::new(
            "explicit_bounds",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, false))),
            false,
        ),
    ]));
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(vec![7u64])),
        Arc::new(StringViewArray::from(vec!["legacy-metric"])),
        Arc::new(TimestampNanosecondArray::from(vec![time_ns as i64])),
        Arc::new(UInt64Array::from(vec![3u64])),
        Arc::new(Float64Array::from(vec![6.0])),
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::UInt64, false)),
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(UInt64Array::from(vec![1u64, 2])),
            None,
        )),
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Float64, false)),
            OffsetBuffer::new(vec![0, 1].into()),
            Arc::new(Float64Array::from(vec![5.0])),
            None,
        )),
    ];
    RecordBatch::try_new(schema, arrays).unwrap()
}

fn histogram_request(time_ns: u64) -> ExportMetricsServiceRequest {
    let point = HistogramDataPoint {
        attributes: vec![KeyValue {
            key: "route".into(),
            value: Some(AnyValue {
                value: Some(Value::StringValue("/fast".into())),
            }),
        }],
        time_unix_nano: time_ns,
        count: 2,
        sum: Some(12.0),
        bucket_counts: vec![1, 1],
        explicit_bounds: vec![5.0],
        ..Default::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".into(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("hist-svc".into())),
                    }),
                }],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "latency".into(),
                    data: Some(Data::Histogram(Histogram {
                        data_points: vec![point],
                        aggregation_temporality: 2,
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// Collect the `attributes` column of every row a query returns.
async fn attribute_values(backend: &DataFusionBackend, query: &str) -> Vec<Option<String>> {
    use sequins_flight::{decode_metadata, ipc_to_batch, SeqlMetadata};
    let mut stream = backend.query(query).await.expect("query failed");
    let mut values = Vec::new();
    while let Some(frame) = stream.next().await {
        let frame = frame.expect("stream error");
        if let Some(SeqlMetadata::Data { .. }) = decode_metadata(&frame.app_metadata) {
            let batch = ipc_to_batch(&frame.data_body).unwrap();
            let column = batch
                .column_by_name("attributes")
                .expect("attributes column in result");
            let column = arrow::compute::cast(column, &DataType::Utf8).unwrap();
            let column = column
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            for row in 0..column.len() {
                values.push(if column.is_null(row) {
                    None
                } else {
                    Some(column.value(row).to_string())
                });
            }
        }
    }
    values
}

#[tokio::test]
async fn legacy_cold_histograms_read_alongside_new_rows() {
    let (storage, backend, _temp) = make_backend().await;

    // A cold file in the pre-attributes layout.
    storage
        .cold_tier_arc()
        .read()
        .await
        .write_signal(
            SignalType::Histograms,
            legacy_histogram_batch(now_minus_secs(60)),
        )
        .await
        .expect("write legacy cold histogram");

    // A new row through the normal ingest path (hot tier).
    storage
        .ingest_metrics(histogram_request(now_minus_secs(30)))
        .await
        .unwrap();

    let mut values = attribute_values(&backend, "histograms last 1h").await;
    values.sort();
    assert_eq!(
        values,
        vec![None, Some(r#"{"route":"/fast"}"#.to_string())],
        "legacy row reads null attributes; new row carries its labels"
    );
}
