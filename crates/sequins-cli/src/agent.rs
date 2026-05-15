use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::query_adapter::{execute_snapshot_query, SnapshotQueryResult};

#[derive(Debug, Clone)]
pub struct ServicesArgs {
    pub target: String,
    pub window: String,
}

#[derive(Debug, Clone)]
pub struct TracesArgs {
    pub target: String,
    pub window: String,
    pub service: Option<String>,
    pub limit: usize,
}

#[derive(Debug, Clone)]
pub struct LogsArgs {
    pub target: String,
    pub window: String,
    pub service: Option<String>,
    pub limit: usize,
}

#[derive(Debug, Clone)]
pub struct MetricsArgs {
    pub target: String,
    pub window: String,
    pub service: Option<String>,
    pub limit: usize,
    pub bin: String,
}

#[derive(Debug, Clone)]
pub struct OverviewArgs {
    pub target: String,
    pub window: String,
    pub service: Option<String>,
    pub trace_limit: usize,
    pub log_limit: usize,
    pub metric_limit: usize,
    pub bin: String,
}

#[derive(Debug, Clone, Serialize)]
struct AgentResponse<T>
where
    T: Serialize,
{
    query: Value,
    time_range: Value,
    results: T,
    warnings: Vec<String>,
    stats: Value,
}

#[derive(Debug, Clone, Serialize)]
struct ServiceSummary {
    service_name: String,
    resource_ids: Vec<u32>,
    resource_count: usize,
}

#[derive(Debug, Clone, Serialize)]
struct TraceSummary {
    trace_id: String,
    root_span_name: String,
    root_service: String,
    span_count: usize,
    service_names: Vec<String>,
    has_error: bool,
    start_time_unix_nano: String,
    end_time_unix_nano: String,
    total_duration_ns: String,
}

#[derive(Debug, Clone, Serialize)]
struct LogSummary {
    timestamp_unix_nano: String,
    service_name: String,
    severity_text: String,
    severity_number: u64,
    body: String,
    trace_id: Option<String>,
    span_id: Option<String>,
    attributes: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize)]
struct MetricSummary {
    metric_id: String,
    name: String,
    description: String,
    unit: String,
    metric_type: String,
    service_name: String,
    latest_value: Option<f64>,
    latest_time_unix_nano: Option<String>,
    point_count: usize,
}

pub async fn execute_services(args: ServicesArgs) -> Result<()> {
    let query = format!("resources last {}", args.window);
    let snapshot = execute_snapshot_query(&query, &args.target).await?;
    let results = build_service_summaries(&snapshot);
    print_json(AgentResponse {
        query: json!({
            "kind": "services",
            "target": args.target,
            "seql": query,
        }),
        time_range: json!({ "window": args.window }),
        results,
        warnings: snapshot.warnings,
        stats: stats_value(&snapshot),
    })
}

pub async fn execute_traces(args: TracesArgs) -> Result<()> {
    let query = traces_query(&args.window, args.service.as_deref(), args.limit);
    let snapshot = execute_snapshot_query(&query, &args.target).await?;
    let results = build_trace_summaries(&snapshot)?;
    print_json(AgentResponse {
        query: json!({
            "kind": "traces",
            "target": args.target,
            "service": args.service,
            "limit": args.limit,
            "seql": query,
        }),
        time_range: json!({ "window": args.window }),
        results,
        warnings: snapshot.warnings,
        stats: stats_value(&snapshot),
    })
}

pub async fn execute_logs(args: LogsArgs) -> Result<()> {
    let query = logs_query(&args.window, args.service.as_deref(), args.limit);
    let snapshot = execute_snapshot_query(&query, &args.target).await?;
    let results = build_log_summaries(&snapshot.primary.rows);
    print_json(AgentResponse {
        query: json!({
            "kind": "logs",
            "target": args.target,
            "service": args.service,
            "limit": args.limit,
            "seql": query,
        }),
        time_range: json!({ "window": args.window }),
        results,
        warnings: snapshot.warnings,
        stats: stats_value(&snapshot),
    })
}

pub async fn execute_metrics(args: MetricsArgs) -> Result<()> {
    let query = metrics_query(&args.window, args.service.as_deref(), &args.bin, args.limit);
    let snapshot = execute_snapshot_query(&query, &args.target).await?;
    let results = build_metric_summaries(&snapshot, args.limit);
    print_json(AgentResponse {
        query: json!({
            "kind": "metrics",
            "target": args.target,
            "service": args.service,
            "limit": args.limit,
            "bin": args.bin,
            "seql": query,
        }),
        time_range: json!({ "window": args.window, "bin": args.bin }),
        results,
        warnings: snapshot.warnings,
        stats: stats_value(&snapshot),
    })
}

pub async fn execute_overview(args: OverviewArgs) -> Result<()> {
    let services_snapshot =
        execute_snapshot_query(&format!("resources last {}", args.window), &args.target).await?;
    let traces_snapshot = execute_snapshot_query(
        &traces_query(&args.window, args.service.as_deref(), args.trace_limit),
        &args.target,
    )
    .await?;
    let logs_snapshot = execute_snapshot_query(
        &logs_query(&args.window, args.service.as_deref(), args.log_limit),
        &args.target,
    )
    .await?;
    let metrics_snapshot = execute_snapshot_query(
        &metrics_query(
            &args.window,
            args.service.as_deref(),
            &args.bin,
            args.metric_limit,
        ),
        &args.target,
    )
    .await?;

    let services = build_service_summaries(&services_snapshot);
    let traces = build_trace_summaries(&traces_snapshot)?;
    let logs = build_log_summaries(&logs_snapshot.primary.rows);
    let metrics = build_metric_summaries(&metrics_snapshot, args.metric_limit);

    let error_traces = traces.iter().filter(|trace| trace.has_error).count();
    let error_logs = logs
        .iter()
        .filter(|log| log.severity_number >= 17 || log.severity_text.eq_ignore_ascii_case("error"))
        .count();

    let results = json!({
        "summary": {
            "service_count": services.len(),
            "trace_count": traces.len(),
            "error_trace_count": error_traces,
            "log_count": logs.len(),
            "error_log_count": error_logs,
            "metric_count": metrics.len(),
        },
        "services": services,
        "traces": traces,
        "logs": logs,
        "metrics": metrics,
    });

    let mut warnings = Vec::new();
    warnings.extend(services_snapshot.warnings);
    warnings.extend(traces_snapshot.warnings);
    warnings.extend(logs_snapshot.warnings);
    warnings.extend(metrics_snapshot.warnings);

    print_json(AgentResponse {
        query: json!({
            "kind": "overview",
            "target": args.target,
            "service": args.service,
            "trace_limit": args.trace_limit,
            "log_limit": args.log_limit,
            "metric_limit": args.metric_limit,
            "bin": args.bin,
        }),
        time_range: json!({ "window": args.window, "bin": args.bin }),
        results,
        warnings,
        stats: json!({
            "services": services_snapshot.stats,
            "traces": traces_snapshot.stats,
            "logs": logs_snapshot.stats,
            "metrics": metrics_snapshot.stats,
        }),
    })
}

fn build_service_summaries(snapshot: &SnapshotQueryResult) -> Vec<ServiceSummary> {
    let mut grouped: BTreeMap<String, BTreeSet<u32>> = BTreeMap::new();
    for row in &snapshot.primary.rows {
        let Some(service_name) = string_field(row, "service_name") else {
            continue;
        };
        if service_name.is_empty() {
            continue;
        }
        let resource_id = u32_field(row, "resource_id");
        let entry = grouped.entry(service_name).or_default();
        if let Some(resource_id) = resource_id {
            entry.insert(resource_id);
        }
    }

    grouped
        .into_iter()
        .map(|(service_name, ids)| ServiceSummary {
            service_name,
            resource_count: ids.len(),
            resource_ids: ids.into_iter().collect(),
        })
        .collect()
}

fn build_trace_summaries(snapshot: &SnapshotQueryResult) -> Result<Vec<TraceSummary>> {
    let mut grouped: HashMap<String, Vec<&Map<String, Value>>> = HashMap::new();
    for row in &snapshot.primary.rows {
        let trace_id = string_field(row, "trace_id").unwrap_or_default();
        if trace_id.is_empty() {
            continue;
        }
        grouped.entry(trace_id).or_default().push(row);
    }

    let mut summaries = grouped
        .into_iter()
        .map(|(trace_id, rows)| {
            let min_start = rows
                .iter()
                .filter_map(|row| i64_field(row, "start_time_unix_nano"))
                .min()
                .unwrap_or(0);
            let max_end = rows
                .iter()
                .filter_map(|row| i64_field(row, "end_time_unix_nano"))
                .max()
                .unwrap_or(min_start);
            let root = rows
                .iter()
                .find(|row| option_string_field(row, "parent_span_id").is_none())
                .copied()
                .or_else(|| {
                    rows.iter()
                        .min_by_key(|row| {
                            i64_field(row, "start_time_unix_nano").unwrap_or(i64::MAX)
                        })
                        .copied()
                })
                .context("Trace rows unexpectedly missing root span data")?;

            let service_names = rows
                .iter()
                .filter_map(|row| string_field(row, "service_name"))
                .filter(|name| !name.is_empty())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();

            Ok::<_, anyhow::Error>(TraceSummary {
                trace_id,
                root_span_name: string_field(root, "name").unwrap_or_default(),
                root_service: string_field(root, "service_name").unwrap_or_default(),
                span_count: rows.len(),
                service_names,
                has_error: rows
                    .iter()
                    .any(|row| u64_field(row, "status").unwrap_or(0) == 2),
                start_time_unix_nano: min_start.to_string(),
                end_time_unix_nano: max_end.to_string(),
                total_duration_ns: (max_end - min_start).max(0).to_string(),
            })
        })
        .collect::<Result<Vec<_>>>()?;

    summaries.sort_by(|left, right| right.start_time_unix_nano.cmp(&left.start_time_unix_nano));
    Ok(summaries)
}

fn build_log_summaries(rows: &[Map<String, Value>]) -> Vec<LogSummary> {
    rows.iter()
        .map(|row| {
            let attributes = row
                .iter()
                .filter(|(key, _)| {
                    !matches!(
                        key.as_str(),
                        "log_id"
                            | "time_unix_nano"
                            | "observed_time_unix_nano"
                            | "service_name"
                            | "severity_text"
                            | "severity_number"
                            | "body"
                            | "trace_id"
                            | "span_id"
                            | "resource_id"
                            | "scope_id"
                            | "_overflow_attrs"
                    )
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<BTreeMap<_, _>>();

            LogSummary {
                timestamp_unix_nano: i64_field(row, "time_unix_nano").unwrap_or(0).to_string(),
                service_name: string_field(row, "service_name").unwrap_or_default(),
                severity_text: string_field(row, "severity_text").unwrap_or_default(),
                severity_number: u64_field(row, "severity_number").unwrap_or(0),
                body: string_field(row, "body").unwrap_or_default(),
                trace_id: option_string_field(row, "trace_id"),
                span_id: option_string_field(row, "span_id"),
                attributes,
            }
        })
        .collect()
}

fn build_metric_summaries(snapshot: &SnapshotQueryResult, limit: usize) -> Vec<MetricSummary> {
    let datapoints = snapshot.tables.get("datapoints");
    let mut latest_by_metric: HashMap<String, (i64, f64, usize)> = HashMap::new();

    if let Some(datapoints) = datapoints {
        for row in &datapoints.rows {
            let metric_id = string_field(row, "metric_id").unwrap_or_default();
            if metric_id.is_empty() {
                continue;
            }
            let bucket = i64_field(row, "bucket")
                .or_else(|| row.values().nth(0).and_then(value_to_i64))
                .unwrap_or(0);
            let value = f64_field(row, "val")
                .or_else(|| row.values().nth(2).and_then(value_to_f64))
                .unwrap_or(0.0);

            let entry = latest_by_metric
                .entry(metric_id)
                .or_insert((bucket, value, 0));
            entry.2 += 1;
            if bucket >= entry.0 {
                *entry = (bucket, value, entry.2);
            }
        }
    }

    snapshot
        .primary
        .rows
        .iter()
        .take(limit)
        .map(|row| {
            let metric_id = string_field(row, "metric_id").unwrap_or_default();
            let latest = latest_by_metric.get(&metric_id).copied();
            MetricSummary {
                metric_id,
                name: string_field(row, "name").unwrap_or_default(),
                description: string_field(row, "description").unwrap_or_default(),
                unit: string_field(row, "unit").unwrap_or_default(),
                metric_type: string_field(row, "metric_type").unwrap_or_default(),
                service_name: string_field(row, "service_name").unwrap_or_default(),
                latest_value: latest.map(|(_, value, _)| value),
                latest_time_unix_nano: latest.map(|(bucket, _, _)| bucket.to_string()),
                point_count: latest.map(|(_, _, count)| count).unwrap_or(0),
            }
        })
        .collect()
}

fn stats_value(snapshot: &SnapshotQueryResult) -> Value {
    match &snapshot.stats {
        Some(stats) => json!(stats),
        None => Value::Null,
    }
}

fn traces_query(window: &str, service: Option<&str>, limit: usize) -> String {
    let mut parts = vec![format!("traces last {}", window)];
    if let Some(service) = service {
        parts.push(format!(
            "where service_name = '{}'",
            escape_seql_string(service)
        ));
    }
    parts.push("sort start_time_unix_nano desc".to_string());
    parts.push(format!("take {}", limit));
    parts.join(" | ")
}

fn logs_query(window: &str, service: Option<&str>, limit: usize) -> String {
    let mut parts = vec![format!("logs last {}", window)];
    if let Some(service) = service {
        parts.push(format!(
            "where service_name = '{}'",
            escape_seql_string(service)
        ));
    }
    parts.push("sort time_unix_nano desc".to_string());
    parts.push(format!("take {}", limit));
    parts.join(" | ")
}

fn metrics_query(window: &str, service: Option<&str>, bin: &str, limit: usize) -> String {
    let mut parts = vec![format!("metrics last {}", window)];
    if let Some(service) = service {
        parts.push(format!(
            "where service_name = '{}'",
            escape_seql_string(service)
        ));
    }
    parts.push("where metric_type != 'histogram'".to_string());
    parts.push("sort service_name asc".to_string());
    parts.push("sort name asc".to_string());
    parts.push(format!("take {}", limit));
    let base = parts.join(" | ");
    format!(
        "{base} <- (datapoints | group by {{ ts() bin {bin} as bucket, metric_id }} {{ avg(value) as val }}) as datapoints"
    )
}

fn string_field(row: &Map<String, Value>, key: &str) -> Option<String> {
    row.get(key).and_then(value_to_string)
}

fn option_string_field(row: &Map<String, Value>, key: &str) -> Option<String> {
    row.get(key)
        .and_then(value_to_string)
        .filter(|value| !value.is_empty())
}

fn u32_field(row: &Map<String, Value>, key: &str) -> Option<u32> {
    row.get(key)
        .and_then(value_to_u64)
        .and_then(|value| u32::try_from(value).ok())
}

fn u64_field(row: &Map<String, Value>, key: &str) -> Option<u64> {
    row.get(key).and_then(value_to_u64)
}

fn i64_field(row: &Map<String, Value>, key: &str) -> Option<i64> {
    row.get(key).and_then(value_to_i64)
}

fn f64_field(row: &Map<String, Value>, key: &str) -> Option<f64> {
    row.get(key).and_then(value_to_f64)
}

fn value_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}

fn value_to_u64(value: &Value) -> Option<u64> {
    match value {
        Value::Number(number) => number
            .as_u64()
            .or_else(|| number.as_i64().and_then(|value| u64::try_from(value).ok())),
        Value::String(value) => value.parse().ok(),
        _ => None,
    }
}

fn value_to_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number
            .as_i64()
            .or_else(|| number.as_u64().and_then(|value| i64::try_from(value).ok())),
        Value::String(value) => value.parse().ok(),
        _ => None,
    }
}

fn value_to_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64(),
        Value::String(value) => value.parse().ok(),
        _ => None,
    }
}

fn escape_seql_string(value: &str) -> String {
    value.replace('\'', "''")
}

fn print_json<T>(value: T) -> Result<()>
where
    T: Serialize,
{
    println!(
        "{}",
        serde_json::to_string_pretty(&value).context("Failed to serialize JSON output")?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(pairs: &[(&str, Value)]) -> Map<String, Value> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect()
    }

    #[test]
    fn builds_service_summary_groups() {
        let snapshot = SnapshotQueryResult {
            primary: crate::query_adapter::SnapshotTable {
                rows: vec![
                    row(&[
                        ("service_name", Value::String("api".to_string())),
                        ("resource_id", Value::Number(1.into())),
                    ]),
                    row(&[
                        ("service_name", Value::String("api".to_string())),
                        ("resource_id", Value::Number(2.into())),
                    ]),
                ],
                ..Default::default()
            },
            ..Default::default()
        };

        let services = build_service_summaries(&snapshot);
        assert_eq!(services.len(), 1);
        assert_eq!(services[0].resource_count, 2);
    }

    #[test]
    fn builds_trace_summary_from_rows() {
        let snapshot = SnapshotQueryResult {
            primary: crate::query_adapter::SnapshotTable {
                rows: vec![
                    row(&[
                        ("trace_id", Value::String("trace-a".to_string())),
                        ("span_id", Value::String("span-root".to_string())),
                        ("name", Value::String("GET /".to_string())),
                        ("service_name", Value::String("api".to_string())),
                        ("start_time_unix_nano", Value::String("100".to_string())),
                        ("end_time_unix_nano", Value::String("200".to_string())),
                        ("status", Value::Number(1.into())),
                    ]),
                    row(&[
                        ("trace_id", Value::String("trace-a".to_string())),
                        ("span_id", Value::String("span-child".to_string())),
                        ("parent_span_id", Value::String("span-root".to_string())),
                        ("name", Value::String("db".to_string())),
                        ("service_name", Value::String("db".to_string())),
                        ("start_time_unix_nano", Value::String("120".to_string())),
                        ("end_time_unix_nano", Value::String("180".to_string())),
                        ("status", Value::Number(2.into())),
                    ]),
                ],
                ..Default::default()
            },
            ..Default::default()
        };

        let traces = build_trace_summaries(&snapshot).unwrap();
        assert_eq!(traces.len(), 1);
        assert!(traces[0].has_error);
        assert_eq!(traces[0].root_span_name, "GET /");
        assert_eq!(
            traces[0].service_names,
            vec!["api".to_string(), "db".to_string()]
        );
    }

    #[test]
    fn builds_metric_summaries_with_latest_point() {
        let snapshot = SnapshotQueryResult {
            primary: crate::query_adapter::SnapshotTable {
                rows: vec![row(&[
                    ("metric_id", Value::String("metric-a".to_string())),
                    ("name", Value::String("http.requests".to_string())),
                    ("description", Value::String("requests".to_string())),
                    ("unit", Value::String("1".to_string())),
                    ("metric_type", Value::String("counter".to_string())),
                    ("service_name", Value::String("api".to_string())),
                ])],
                ..Default::default()
            },
            tables: BTreeMap::from([(
                "datapoints".to_string(),
                crate::query_adapter::SnapshotTable {
                    rows: vec![
                        row(&[
                            ("bucket", Value::Number(100.into())),
                            ("metric_id", Value::String("metric-a".to_string())),
                            ("val", json!(3.5)),
                        ]),
                        row(&[
                            ("bucket", Value::Number(200.into())),
                            ("metric_id", Value::String("metric-a".to_string())),
                            ("val", json!(4.0)),
                        ]),
                    ],
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };

        let metrics = build_metric_summaries(&snapshot, 10);
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].latest_time_unix_nano, Some("200".to_string()));
        assert_eq!(metrics[0].latest_value, Some(4.0));
        assert_eq!(metrics[0].point_count, 2);
    }
}
