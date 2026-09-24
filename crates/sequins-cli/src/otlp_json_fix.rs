//! Workaround for OTLP/JSON metrics that `opentelemetry-proto` 0.31 drops.
//!
//! In that crate, `ExponentialHistogramDataPoint`, its `Buckets`,
//! `SummaryDataPoint`, `ValueAtQuantile`, and `Exemplar` lack
//! `#[serde(default)]` and string-encoded 64-bit integer support. Spec-compliant
//! OTLP/JSON omits default-valued fields and encodes 64-bit integers as strings,
//! so those messages fail to deserialize. Because the metric's `data` oneof is a
//! flattened `Option`, the failure is silent: the metric is kept with no data
//! (and catalogued as a gauge).
//!
//! This rewrites affected request bodies into a shape those structs accept:
//! it fills omitted fields, turns string-encoded integers into numbers, and
//! empties exemplar lists (Sequins does not store OTLP exemplars). Protobuf
//! requests are unaffected and pass through untouched.

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::header;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value};

/// Matches sequins-server's OTLP HTTP body limit.
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

/// Axum middleware: normalize JSON bodies posted to `/v1/metrics`.
pub async fn normalize_metrics_json(request: Request, next: Next) -> Response {
    let is_json = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        // sequins-server treats a missing content type as JSON.
        .map_or(true, |ct| ct.contains("application/json"));
    if request.uri().path() != "/v1/metrics" || !is_json {
        return next.run(request).await;
    }

    let (mut parts, body) = request.into_parts();
    let bytes = match to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(e) => {
            return (axum::http::StatusCode::PAYLOAD_TOO_LARGE, e.to_string()).into_response()
        }
    };
    // Leave unparseable bodies for sequins-server to reject with its own error.
    let body = match serde_json::from_slice::<Value>(&bytes) {
        Ok(mut value) => {
            normalize_request(&mut value);
            serde_json::to_vec(&value)
                .map(Body::from)
                .unwrap_or(Body::from(bytes))
        }
        Err(_) => Body::from(bytes),
    };
    parts.headers.remove(header::CONTENT_LENGTH);
    next.run(Request::from_parts(parts, body)).await
}

/// Rewrite an `ExportMetricsServiceRequest` JSON value in place.
pub fn normalize_request(request: &mut Value) {
    for resource in array_mut(request, "resourceMetrics") {
        for scope in array_mut(resource, "scopeMetrics") {
            for metric in array_mut(scope, "metrics") {
                normalize_metric(metric);
            }
        }
    }
}

fn normalize_metric(metric: &mut Value) {
    let Some(metric) = metric.as_object_mut() else {
        return;
    };
    for (kind, data) in metric.iter_mut() {
        let points = match kind.as_str() {
            "gauge" | "sum" | "histogram" | "exponentialHistogram" | "summary" => {
                array_mut(data, "dataPoints")
            }
            _ => continue,
        };
        for point in points {
            let Some(point) = point.as_object_mut() else {
                continue;
            };
            match kind.as_str() {
                "summary" => normalize_summary_point(point),
                other => {
                    // Present-but-empty: the exponential point requires the
                    // field, and `Exemplar` itself cannot be decoded.
                    point.insert("exemplars".to_string(), Value::Array(Vec::new()));
                    if other == "exponentialHistogram" {
                        normalize_exponential_point(point);
                    }
                }
            }
        }
    }
}

fn normalize_exponential_point(point: &mut Map<String, Value>) {
    for key in ["startTimeUnixNano", "timeUnixNano", "count", "zeroCount"] {
        integer_field(point, key);
    }
    for key in ["scale", "flags"] {
        integer_field(point, key);
    }
    point
        .entry("zeroThreshold")
        .or_insert_with(|| Value::from(0.0));
    point
        .entry("attributes")
        .or_insert_with(|| Value::Array(Vec::new()));
    for side in ["positive", "negative"] {
        if let Some(Value::Object(buckets)) = point.get_mut(side) {
            integer_field(buckets, "offset");
            match buckets
                .entry("bucketCounts")
                .or_insert_with(|| Value::Array(Vec::new()))
            {
                Value::Array(counts) => counts.iter_mut().for_each(integer_value),
                other => *other = Value::Array(Vec::new()),
            }
        }
    }
}

fn normalize_summary_point(point: &mut Map<String, Value>) {
    for key in ["startTimeUnixNano", "timeUnixNano", "count", "flags"] {
        integer_field(point, key);
    }
    point.entry("sum").or_insert_with(|| Value::from(0.0));
    point
        .entry("attributes")
        .or_insert_with(|| Value::Array(Vec::new()));
    match point
        .entry("quantileValues")
        .or_insert_with(|| Value::Array(Vec::new()))
    {
        Value::Array(quantiles) => {
            for quantile in quantiles.iter_mut().filter_map(Value::as_object_mut) {
                quantile
                    .entry("quantile")
                    .or_insert_with(|| Value::from(0.0));
                quantile.entry("value").or_insert_with(|| Value::from(0.0));
            }
        }
        other => *other = Value::Array(Vec::new()),
    }
}

/// Default a missing integer field to 0 and decode a string-encoded one.
fn integer_field(object: &mut Map<String, Value>, key: &str) {
    integer_value(object.entry(key).or_insert_with(|| Value::from(0)));
}

fn integer_value(value: &mut Value) {
    if let Value::String(text) = value {
        if let Ok(unsigned) = text.parse::<u64>() {
            *value = Value::from(unsigned);
        } else if let Ok(signed) = text.parse::<i64>() {
            *value = Value::from(signed);
        }
    }
}

/// Mutable elements of `value[key]` when it is an array; empty otherwise.
fn array_mut<'a>(value: &'a mut Value, key: &str) -> std::slice::IterMut<'a, Value> {
    match value.get_mut(key) {
        Some(Value::Array(items)) => items.iter_mut(),
        _ => [].iter_mut(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::metrics::v1::metric::Data;
    use serde_json::json;

    fn request_with(metric: Value) -> Value {
        json!({"resourceMetrics": [{"scopeMetrics": [{"metrics": [metric]}]}]})
    }

    fn decode(value: &Value) -> Option<Data> {
        let request: ExportMetricsServiceRequest =
            serde_json::from_value(value.clone()).expect("request decodes");
        request.resource_metrics[0].scope_metrics[0].metrics[0]
            .data
            .clone()
    }

    #[test]
    fn spec_compliant_exponential_histogram_decodes_after_normalizing() {
        // Omitted defaults and string-encoded 64-bit integers, as OTLP/JSON
        // exporters send them.
        let mut request = request_with(json!({
            "name": "payload",
            "exponentialHistogram": {
                "aggregationTemporality": 2,
                "dataPoints": [{
                    "attributes": [{"key": "route", "value": {"stringValue": "/x"}}],
                    "timeUnixNano": "1790267727199000000",
                    "count": "3",
                    "sum": 60.0,
                    "scale": 2,
                    "positive": {"offset": 3, "bucketCounts": ["1", "2"]},
                    "exemplars": [{"timeUnixNano": "1", "asDouble": 1.0, "spanId": "abcd"}]
                }]
            }
        }));
        assert!(decode(&request).is_none(), "the dependency drops it as-is");

        normalize_request(&mut request);
        match decode(&request) {
            Some(Data::ExponentialHistogram(histogram)) => {
                let point = &histogram.data_points[0];
                assert_eq!(point.time_unix_nano, 1_790_267_727_199_000_000);
                assert_eq!(point.count, 3);
                assert_eq!(point.scale, 2);
                assert_eq!(point.positive.as_ref().unwrap().bucket_counts, vec![1, 2]);
                assert!(point.exemplars.is_empty());
            }
            other => panic!("expected an exponential histogram, got {other:?}"),
        }
    }

    #[test]
    fn explicit_histogram_with_exemplars_decodes_after_normalizing() {
        let mut request = request_with(json!({
            "name": "latency",
            "histogram": {
                "dataPoints": [{
                    "timeUnixNano": "1790267727199000000",
                    "count": 1,
                    "bucketCounts": [1, 0],
                    "explicitBounds": [10.0],
                    "exemplars": [{"timeUnixNano": "1", "asDouble": 4.0, "spanId": "abcd"}]
                }]
            }
        }));
        assert!(decode(&request).is_none(), "exemplars break it as-is");
        normalize_request(&mut request);
        assert!(matches!(decode(&request), Some(Data::Histogram(_))));
    }

    #[test]
    fn summary_decodes_after_normalizing() {
        let mut request = request_with(json!({
            "name": "rpc",
            "summary": {"dataPoints": [{
                "timeUnixNano": "1790267727199000000",
                "count": "4",
                "quantileValues": [{"quantile": 0.5, "value": 2.0}, {"quantile": 1.0}]
            }]}
        }));
        normalize_request(&mut request);
        assert!(matches!(decode(&request), Some(Data::Summary(_))));
    }

    #[test]
    fn gauges_keep_their_string_timestamps() {
        // NumberDataPoint expects string-encoded timestamps; leave them alone.
        let mut request = request_with(json!({
            "name": "temp",
            "gauge": {"dataPoints": [{"timeUnixNano": "1790267727199000000", "asDouble": 1.5}]}
        }));
        normalize_request(&mut request);
        let point = &request["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]["gauge"]
            ["dataPoints"][0];
        assert_eq!(point["timeUnixNano"], "1790267727199000000");
        assert!(matches!(decode(&request), Some(Data::Gauge(_))));
    }
}
