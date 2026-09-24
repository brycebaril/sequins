use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::query_adapter::{execute_snapshot_query, SnapshotQueryResult, SnapshotTable};

#[derive(Debug, Clone, Serialize)]
pub struct ServicesArgs {
    pub target: String,
    pub window: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct TracesArgs {
    pub target: String,
    pub window: String,
    pub service: Option<String>,
    pub limit: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct LogsArgs {
    pub target: String,
    pub window: String,
    pub service: Option<String>,
    pub limit: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsArgs {
    pub target: String,
    pub window: String,
    pub service: Option<String>,
    pub limit: usize,
    pub bin: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OverviewArgs {
    pub target: String,
    pub window: String,
    pub service: Option<String>,
    pub trace_limit: usize,
    pub log_limit: usize,
    pub metric_limit: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryArgs {
    pub target: String,
    pub seql: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentResponse<T>
where
    T: Serialize,
{
    pub query: Value,
    pub time_range: Value,
    pub results: T,
    pub warnings: Vec<String>,
    pub stats: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct ServiceSummary {
    service_name: String,
    resource_ids: Vec<u32>,
    resource_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct TraceSummary {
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
pub struct LogSummary {
    timestamp_unix_nano: String,
    service_name: String,
    severity_text: String,
    severity_number: u64,
    body: String,
    trace_id: Option<String>,
    span_id: Option<String>,
    attributes: BTreeMap<String, Value>,
}

/// Series reported per metric; the most recently updated are kept.
const MAX_SERIES_PER_METRIC: usize = 20;

#[derive(Debug, Clone, Serialize)]
pub struct MetricSummary {
    metric_id: String,
    name: String,
    description: String,
    unit: String,
    metric_type: String,
    service_name: String,
    point_count: usize,
    /// Distinct attribute sets seen in the window, before truncation.
    series_count: usize,
    series_truncated: bool,
    series: Vec<MetricSeries>,
}

/// One attribute set (label combination) of a metric.
#[derive(Debug, Clone, Serialize)]
pub struct MetricSeries {
    attributes: BTreeMap<String, Value>,
    latest_value: f64,
    latest_time_unix_nano: String,
    point_count: usize,
    /// Counters only: increase between the first and last point in the
    /// window, assuming cumulative temporality (the OTel SDK default). A drop
    /// in value is treated as a counter reset to zero. Temporality is not
    /// stored, so this is wrong for delta-temporality exporters, and it
    /// cannot see increments made before the first point in the window.
    #[serde(skip_serializing_if = "Option::is_none")]
    observed_increase: Option<f64>,
    /// Oldest first; only buckets containing points. Omitted when the caller
    /// did not ask for bucketing (overview).
    #[serde(skip_serializing_if = "Option::is_none")]
    buckets: Option<Vec<MetricBucket>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricBucket {
    start_time_unix_nano: String,
    /// Last value observed in the bucket.
    value: f64,
    point_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct RawQueryResults {
    pub primary: SnapshotTable,
    pub tables: BTreeMap<String, SnapshotTable>,
}

pub async fn execute_services(args: ServicesArgs) -> Result<()> {
    print_json(render_services(args).await?)
}

pub async fn execute_traces(args: TracesArgs) -> Result<()> {
    print_json(render_traces(args).await?)
}

pub async fn execute_logs(args: LogsArgs) -> Result<()> {
    print_json(render_logs(args).await?)
}

pub async fn execute_metrics(args: MetricsArgs) -> Result<()> {
    print_json(render_metrics(args).await?)
}

pub async fn execute_overview(args: OverviewArgs) -> Result<()> {
    print_json(render_overview(args).await?)
}

pub async fn render_services(args: ServicesArgs) -> Result<AgentResponse<Vec<ServiceSummary>>> {
    let query = format!("resources last {}", args.window);
    let snapshot = execute_snapshot_query(&query, &args.target).await?;
    let results = build_service_summaries(&snapshot);
    let stats = stats_value(&snapshot);
    let warnings = snapshot.warnings.clone();
    Ok(AgentResponse {
        query: json!({
            "kind": "services",
            "target": args.target,
            "seql": query,
        }),
        time_range: json!({ "window": args.window }),
        results,
        warnings,
        stats,
    })
}

pub async fn render_traces(args: TracesArgs) -> Result<AgentResponse<Vec<TraceSummary>>> {
    let summary = load_trace_summaries(
        &args.target,
        &args.window,
        args.service.as_deref(),
        args.limit,
    )
    .await?;
    Ok(AgentResponse {
        query: json!({
            "kind": "traces",
            "target": args.target,
            "service": args.service,
            "limit": args.limit,
            "seql": summary.query,
        }),
        time_range: json!({ "window": args.window }),
        results: summary.results,
        warnings: summary.warnings,
        stats: summary.stats,
    })
}

pub async fn render_logs(args: LogsArgs) -> Result<AgentResponse<Vec<LogSummary>>> {
    let query = logs_query(&args.window, args.service.as_deref(), args.limit);
    let snapshot = execute_snapshot_query(&query, &args.target).await?;
    let results = build_log_summaries(&snapshot.primary.rows);
    let stats = stats_value(&snapshot);
    let warnings = snapshot.warnings.clone();
    Ok(AgentResponse {
        query: json!({
            "kind": "logs",
            "target": args.target,
            "service": args.service,
            "limit": args.limit,
            "seql": query,
        }),
        time_range: json!({ "window": args.window }),
        results,
        warnings,
        stats,
    })
}

pub async fn render_metrics(args: MetricsArgs) -> Result<AgentResponse<Vec<MetricSummary>>> {
    let summary = load_metric_summaries(
        &args.target,
        &args.window,
        args.service.as_deref(),
        args.limit,
        Some(&args.bin),
    )
    .await?;
    Ok(AgentResponse {
        query: json!({
            "kind": "metrics",
            "target": args.target,
            "service": args.service,
            "limit": args.limit,
            "bin": args.bin,
            "seql": summary.query,
        }),
        time_range: json!({ "window": args.window, "bin": args.bin }),
        results: summary.results,
        warnings: summary.warnings,
        stats: summary.stats,
    })
}

pub async fn render_overview(args: OverviewArgs) -> Result<AgentResponse<Value>> {
    let services_snapshot =
        execute_snapshot_query(&format!("resources last {}", args.window), &args.target).await?;
    let trace_summary = load_trace_summaries(
        &args.target,
        &args.window,
        args.service.as_deref(),
        args.trace_limit,
    )
    .await?;
    let logs_snapshot = execute_snapshot_query(
        &logs_query(&args.window, args.service.as_deref(), args.log_limit),
        &args.target,
    )
    .await?;
    let metric_summary = load_metric_summaries(
        &args.target,
        &args.window,
        args.service.as_deref(),
        args.metric_limit,
        None,
    )
    .await?;

    let services = build_service_summaries(&services_snapshot);
    let traces = trace_summary.results;
    let logs = build_log_summaries(&logs_snapshot.primary.rows);
    let metrics = metric_summary.results;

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
    warnings.extend(trace_summary.warnings);
    warnings.extend(logs_snapshot.warnings);
    warnings.extend(metric_summary.warnings);

    Ok(AgentResponse {
        query: json!({
            "kind": "overview",
            "target": args.target,
            "service": args.service,
            "trace_limit": args.trace_limit,
            "log_limit": args.log_limit,
            "metric_limit": args.metric_limit,
        }),
        time_range: json!({ "window": args.window }),
        results,
        warnings,
        stats: json!({
            "services": services_snapshot.stats,
            "traces": trace_summary.stats,
            "logs": logs_snapshot.stats,
            "metrics": metric_summary.stats,
        }),
    })
}

pub async fn render_query(args: QueryArgs) -> Result<AgentResponse<RawQueryResults>> {
    let snapshot = execute_snapshot_query(&args.seql, &args.target).await?;
    let stats = stats_value(&snapshot);
    let warnings = snapshot.warnings.clone();
    Ok(AgentResponse {
        query: json!({
            "kind": "query",
            "target": args.target,
            "seql": args.seql,
        }),
        time_range: Value::Null,
        results: RawQueryResults {
            primary: snapshot.primary,
            tables: snapshot.tables,
        },
        warnings,
        stats,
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

#[derive(Debug)]
struct SummaryBundle<T> {
    query: Value,
    results: T,
    warnings: Vec<String>,
    stats: Value,
}

async fn load_trace_summaries(
    target: &str,
    window: &str,
    service: Option<&str>,
    limit: usize,
) -> Result<SummaryBundle<Vec<TraceSummary>>> {
    let resources_query = format!("resources last {}", window);
    let resources_snapshot = execute_snapshot_query(&resources_query, target).await?;
    let resource_services = build_resource_service_lookup(&resources_snapshot.primary.rows);
    let filtered_resource_ids =
        resource_ids_for_service(&resources_snapshot.primary.rows, service).collect::<Vec<_>>();

    let index_query =
        trace_index_query_with_resources(window, service, &filtered_resource_ids, limit);
    let index_snapshot = execute_snapshot_query(&index_query, target).await?;
    let trace_order = build_trace_order(&index_snapshot.primary.rows);

    if trace_order.is_empty() {
        let mut warnings = resources_snapshot.warnings;
        warnings.extend(index_snapshot.warnings);
        return Ok(SummaryBundle {
            query: json!({
                "resources": resources_query,
                "index": index_query,
                "details": Value::Null,
            }),
            results: Vec::new(),
            warnings,
            stats: json!({
                "resources": resources_snapshot.stats,
                "trace_index": index_snapshot.stats,
                "trace_rows": Value::Null,
            }),
        });
    }

    let detail_query = trace_details_query(window, &trace_order);
    let detail_snapshot = execute_snapshot_query(&detail_query, target).await?;

    let mut warnings = resources_snapshot.warnings;
    warnings.extend(index_snapshot.warnings);
    warnings.extend(detail_snapshot.warnings);

    Ok(SummaryBundle {
        query: json!({
            "resources": resources_query,
            "index": index_query,
            "details": detail_query,
        }),
        results: build_trace_summaries(
            &detail_snapshot.primary.rows,
            &trace_order,
            &resource_services,
        )?,
        warnings,
        stats: json!({
            "resources": resources_snapshot.stats,
            "trace_index": index_snapshot.stats,
            "trace_rows": detail_snapshot.stats,
        }),
    })
}

fn build_trace_order(rows: &[Map<String, Value>]) -> Vec<String> {
    rows.iter()
        .filter_map(|row| string_field(row, "trace_id"))
        .filter(|trace_id| !trace_id.is_empty())
        .collect()
}

fn build_trace_summaries(
    rows: &[Map<String, Value>],
    trace_order: &[String],
    resource_services: &HashMap<u32, String>,
) -> Result<Vec<TraceSummary>> {
    let mut grouped: HashMap<String, Vec<&Map<String, Value>>> = HashMap::new();
    for row in rows {
        let trace_id = string_field(row, "trace_id").unwrap_or_default();
        if trace_id.is_empty() {
            continue;
        }
        grouped.entry(trace_id).or_default().push(row);
    }

    trace_order
        .iter()
        .filter_map(|trace_id| {
            grouped
                .remove(trace_id)
                .map(|rows| (trace_id.clone(), rows))
        })
        .map(|(trace_id, rows)| {
            let observed_span_ids = rows
                .iter()
                .filter_map(|row| option_string_field(row, "span_id"))
                .collect::<BTreeSet<_>>();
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
                        .filter(|row| {
                            option_string_field(row, "parent_span_id")
                                .map(|parent| !observed_span_ids.contains(&parent))
                                .unwrap_or(false)
                        })
                        .min_by_key(|row| {
                            i64_field(row, "start_time_unix_nano").unwrap_or(i64::MAX)
                        })
                        .copied()
                })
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
                .filter_map(|row| trace_service_name(row, resource_services))
                .filter(|name| !name.is_empty())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();

            Ok::<_, anyhow::Error>(TraceSummary {
                trace_id,
                root_span_name: string_field(root, "name").unwrap_or_default(),
                root_service: trace_service_name(root, resource_services).unwrap_or_default(),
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
        .collect::<Result<Vec<_>>>()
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

/// `bin` buckets each series' points; `None` reports series without buckets.
async fn load_metric_summaries(
    target: &str,
    window: &str,
    service: Option<&str>,
    limit: usize,
    bin: Option<&str>,
) -> Result<SummaryBundle<Vec<MetricSummary>>> {
    let bin_ns = bin.map(parse_bin_nanos).transpose()?;
    let catalog_query = metrics_catalog_query(window, service, limit);
    let catalog_snapshot = execute_snapshot_query(&catalog_query, target).await?;
    let metric_rows = dedupe_metric_rows(&catalog_snapshot.primary.rows, limit);
    let metric_ids = metric_rows
        .iter()
        .filter_map(|row| string_field(row, "metric_id"))
        .filter(|metric_id| !metric_id.is_empty())
        .collect::<Vec<_>>();

    if metric_ids.is_empty() {
        return Ok(SummaryBundle {
            query: json!({
                "catalog": catalog_query,
                "datapoints": Value::Null,
                "bin": bin,
            }),
            results: Vec::new(),
            warnings: catalog_snapshot.warnings,
            stats: json!({
                "catalog": catalog_snapshot.stats,
                "datapoints": Value::Null,
            }),
        });
    }

    let datapoints_query = metric_datapoints_query(window, &metric_ids);
    let datapoints_snapshot = execute_snapshot_query(&datapoints_query, target).await?;

    let mut warnings = catalog_snapshot.warnings;
    warnings.extend(datapoints_snapshot.warnings);

    Ok(SummaryBundle {
        query: json!({
            "catalog": catalog_query,
            "datapoints": datapoints_query,
            "bin": bin,
        }),
        results: build_metric_summaries(&metric_rows, &datapoints_snapshot.primary.rows, bin_ns),
        warnings,
        stats: json!({
            "catalog": catalog_snapshot.stats,
            "datapoints": datapoints_snapshot.stats,
        }),
    })
}

fn dedupe_metric_rows(rows: &[Map<String, Value>], limit: usize) -> Vec<Map<String, Value>> {
    let mut seen = BTreeSet::new();
    let mut deduped = Vec::new();
    for row in rows {
        let Some(metric_id) = string_field(row, "metric_id") else {
            continue;
        };
        if metric_id.is_empty() || !seen.insert(metric_id) {
            continue;
        }
        deduped.push(row.clone());
        if deduped.len() >= limit {
            break;
        }
    }
    deduped
}

/// Parse a SeQL duration (`30s`, `5m`, …) into nanoseconds.
fn parse_bin_nanos(bin: &str) -> Result<i64> {
    let duration: sequins_traits::Duration = serde_json::from_value(Value::String(bin.to_string()))
        .map_err(|e| anyhow::anyhow!("Invalid bin '{bin}': {e}"))?;
    let nanos = duration.as_nanos();
    if nanos <= 0 {
        anyhow::bail!("Invalid bin '{bin}': must be greater than zero");
    }
    Ok(nanos)
}

/// A datapoint's attribute set, from the JSON `attributes` column.
fn datapoint_attributes(row: &Map<String, Value>) -> BTreeMap<String, Value> {
    let parsed = match row.get("attributes") {
        Some(Value::String(text)) => serde_json::from_str::<Value>(text).ok(),
        Some(value @ Value::Object(_)) => Some(value.clone()),
        _ => None,
    };
    match parsed {
        Some(Value::Object(map)) => map.into_iter().collect(),
        _ => BTreeMap::new(),
    }
}

#[derive(Default)]
struct SeriesAccumulator {
    attributes: BTreeMap<String, Value>,
    latest: Option<(i64, f64)>,
    point_count: usize,
    /// bucket start → (timestamp of last point, its value, point count)
    buckets: BTreeMap<i64, (i64, f64, usize)>,
    /// (timestamp, value) pairs, for counter increases
    points: Vec<(i64, f64)>,
}

/// Reset-aware increase across time-ordered cumulative counter values: a
/// drop means the counter restarted from zero, so the new value counts in
/// full (Prometheus `increase` semantics, without extrapolation).
fn observed_increase(points: &mut [(i64, f64)]) -> f64 {
    points.sort_by_key(|(timestamp, _)| *timestamp);
    points
        .windows(2)
        .map(|pair| {
            let (previous, current) = (pair[0].1, pair[1].1);
            if current >= previous {
                current - previous
            } else {
                current
            }
        })
        .sum()
}

impl SeriesAccumulator {
    fn add(&mut self, timestamp: i64, value: f64, bin_ns: Option<i64>) {
        self.point_count += 1;
        self.points.push((timestamp, value));
        let newer = match self.latest {
            Some((latest, _)) => timestamp >= latest,
            None => true,
        };
        if newer {
            self.latest = Some((timestamp, value));
        }
        if let Some(bin_ns) = bin_ns {
            let start = timestamp - timestamp.rem_euclid(bin_ns);
            let bucket = self.buckets.entry(start).or_insert((timestamp, value, 0));
            bucket.2 += 1;
            if timestamp >= bucket.0 {
                bucket.0 = timestamp;
                bucket.1 = value;
            }
        }
    }

    fn finish(mut self, bucketed: bool, counter: bool) -> MetricSeries {
        let (latest_time, latest_value) = self.latest.unwrap_or((0, 0.0));
        MetricSeries {
            attributes: self.attributes,
            latest_value,
            latest_time_unix_nano: latest_time.to_string(),
            point_count: self.point_count,
            observed_increase: counter.then(|| observed_increase(&mut self.points)),
            buckets: bucketed.then(|| {
                self.buckets
                    .into_iter()
                    .map(|(start, (_, value, point_count))| MetricBucket {
                        start_time_unix_nano: start.to_string(),
                        value,
                        point_count,
                    })
                    .collect()
            }),
        }
    }
}

fn build_metric_summaries(
    metric_rows: &[Map<String, Value>],
    datapoint_rows: &[Map<String, Value>],
    bin_ns: Option<i64>,
) -> Vec<MetricSummary> {
    // metric_id → canonical attribute key → series
    let mut series_by_metric: HashMap<String, BTreeMap<String, SeriesAccumulator>> = HashMap::new();

    for row in datapoint_rows {
        let metric_id = string_field(row, "metric_id").unwrap_or_default();
        if metric_id.is_empty() {
            continue;
        }
        let timestamp = i64_field(row, "time_unix_nano").unwrap_or(0);
        let value = f64_field(row, "value").unwrap_or(0.0);
        let attributes = datapoint_attributes(row);
        // BTreeMap serializes with sorted keys, so equal sets share a key.
        let key = serde_json::to_string(&attributes).unwrap_or_default();

        series_by_metric
            .entry(metric_id)
            .or_default()
            .entry(key)
            .or_insert_with(|| SeriesAccumulator {
                attributes,
                ..Default::default()
            })
            .add(timestamp, value, bin_ns);
    }

    metric_rows
        .iter()
        .map(|row| {
            let metric_id = string_field(row, "metric_id").unwrap_or_default();
            let series_map = series_by_metric.remove(&metric_id).unwrap_or_default();
            let series_count = series_map.len();
            let point_count = series_map.values().map(|s| s.point_count).sum();

            // Keep the most recently updated series, then list them in stable
            // attribute order.
            let mut series: Vec<(String, SeriesAccumulator)> = series_map.into_iter().collect();
            series.sort_by(|(a_key, a), (b_key, b)| {
                let a_time = a.latest.map(|(t, _)| t);
                let b_time = b.latest.map(|(t, _)| t);
                b_time.cmp(&a_time).then_with(|| a_key.cmp(b_key))
            });
            series.truncate(MAX_SERIES_PER_METRIC);
            series.sort_by(|(a_key, _), (b_key, _)| a_key.cmp(b_key));

            // Monotonic OTLP sums are stored as "counter".
            let metric_type = string_field(row, "metric_type").unwrap_or_default();
            let counter = metric_type == "counter";
            MetricSummary {
                metric_id,
                name: string_field(row, "name").unwrap_or_default(),
                description: string_field(row, "description").unwrap_or_default(),
                unit: string_field(row, "unit").unwrap_or_default(),
                metric_type,
                service_name: string_field(row, "service_name").unwrap_or_default(),
                point_count,
                series_count,
                series_truncated: series_count > MAX_SERIES_PER_METRIC,
                series: series
                    .into_iter()
                    .map(|(_, series)| series.finish(bin_ns.is_some(), counter))
                    .collect(),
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

fn trace_index_query_with_resources(
    window: &str,
    service: Option<&str>,
    resource_ids: &[u32],
    limit: usize,
) -> String {
    let mut parts = vec![format!("traces last {}", window)];
    if let Some(service) = service {
        if resource_ids.is_empty() {
            parts.push(format!(
                "where service_name_attr = '{}'",
                escape_seql_string(service)
            ));
        } else {
            let resource_ids = resource_ids
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(", ");
            parts.push(format!("where resource_id in [{resource_ids}]"));
        }
    }
    parts.push(
        "group by { trace_id } { min(start_time_unix_nano) as start_time_unix_nano }".to_string(),
    );
    parts.push("sort start_time_unix_nano desc".to_string());
    parts.push(format!("take {}", limit));
    parts.join(" | ")
}

fn trace_details_query(window: &str, trace_ids: &[String]) -> String {
    let escaped = trace_ids
        .iter()
        .map(|trace_id| format!("'{}'", escape_seql_string(trace_id)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("traces last {window} | where trace_id in [{escaped}] | sort start_time_unix_nano desc")
}

pub fn logs_query(window: &str, service: Option<&str>, limit: usize) -> String {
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

fn metrics_catalog_query(window: &str, service: Option<&str>, limit: usize) -> String {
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
    parts.join(" | ")
}

fn metric_datapoints_query(window: &str, metric_ids: &[String]) -> String {
    let escaped = metric_ids
        .iter()
        .map(|metric_id| format!("'{}'", escape_seql_string(metric_id)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("datapoints last {window} | where metric_id in [{escaped}] | sort time_unix_nano desc")
}

fn string_field(row: &Map<String, Value>, key: &str) -> Option<String> {
    row.get(key).and_then(value_to_string)
}

fn trace_service_name(
    row: &Map<String, Value>,
    resource_services: &HashMap<u32, String>,
) -> Option<String> {
    string_field(row, "service_name")
        .filter(|value| !value.is_empty())
        .or_else(|| string_field(row, "service_name_attr").filter(|value| !value.is_empty()))
        .or_else(|| {
            u32_field(row, "resource_id").and_then(|resource_id| {
                resource_services
                    .get(&resource_id)
                    .cloned()
                    .filter(|value| !value.is_empty())
            })
        })
}

fn build_resource_service_lookup(rows: &[Map<String, Value>]) -> HashMap<u32, String> {
    rows.iter()
        .filter_map(|row| {
            let resource_id = u32_field(row, "resource_id")?;
            let service_name = string_field(row, "service_name")?;
            if service_name.is_empty() {
                None
            } else {
                Some((resource_id, service_name))
            }
        })
        .collect()
}

fn resource_ids_for_service<'a>(
    rows: &'a [Map<String, Value>],
    service: Option<&'a str>,
) -> impl Iterator<Item = u32> + 'a {
    rows.iter().filter_map(move |row| {
        let requested = service?;
        let resource_id = u32_field(row, "resource_id")?;
        let service_name = string_field(row, "service_name")?;
        if service_name == requested {
            Some(resource_id)
        } else {
            None
        }
    })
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

        let traces = build_trace_summaries(
            &snapshot.primary.rows,
            &["trace-a".to_string()],
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(traces.len(), 1);
        assert!(traces[0].has_error);
        assert_eq!(traces[0].root_span_name, "GET /");
        assert_eq!(
            traces[0].service_names,
            vec!["api".to_string(), "db".to_string()]
        );
    }

    #[test]
    fn builds_trace_summary_with_service_name_attr_fallback() {
        let rows = vec![row(&[
            ("trace_id", Value::String("trace-a".to_string())),
            ("span_id", Value::String("span-root".to_string())),
            ("name", Value::String("HTTP POST".to_string())),
            (
                "service_name_attr",
                Value::String("demo-worker".to_string()),
            ),
            ("start_time_unix_nano", Value::String("100".to_string())),
            ("end_time_unix_nano", Value::String("300".to_string())),
            ("status", Value::Number(0.into())),
        ])];

        let traces =
            build_trace_summaries(&rows, &["trace-a".to_string()], &HashMap::new()).unwrap();
        assert_eq!(traces[0].root_service, "demo-worker");
        assert_eq!(traces[0].service_names, vec!["demo-worker".to_string()]);
    }

    #[test]
    fn builds_trace_summary_with_resource_service_lookup() {
        let rows = vec![
            row(&[
                ("trace_id", Value::String("trace-a".to_string())),
                ("span_id", Value::String("root".to_string())),
                ("parent_span_id", Value::Null),
                ("name", Value::String("HTTP POST".to_string())),
                ("resource_id", Value::Number(2238475425u64.into())),
                ("start_time_unix_nano", Value::Number(1000.into())),
                ("end_time_unix_nano", Value::Number(2000.into())),
                ("status", Value::Number(0.into())),
            ]),
            row(&[
                ("trace_id", Value::String("trace-a".to_string())),
                ("span_id", Value::String("child".to_string())),
                ("parent_span_id", Value::String("root".to_string())),
                (
                    "name",
                    Value::String("loadbalancer.POST./generate".to_string()),
                ),
                ("resource_id", Value::Number(2238475425u64.into())),
                ("start_time_unix_nano", Value::Number(1000.into())),
                ("end_time_unix_nano", Value::Number(1900.into())),
                ("status", Value::Number(0.into())),
            ]),
        ];
        let resource_services = HashMap::from([(2238475425u32, "demo-loadbalancer".to_string())]);

        let traces =
            build_trace_summaries(&rows, &["trace-a".to_string()], &resource_services).unwrap();

        assert_eq!(traces[0].root_service, "demo-loadbalancer");
        assert_eq!(
            traces[0].service_names,
            vec!["demo-loadbalancer".to_string()]
        );
    }

    #[test]
    fn builds_trace_summary_prefers_span_with_missing_parent_over_earliest_child() {
        let rows = vec![
            row(&[
                ("trace_id", Value::String("trace-a".to_string())),
                ("span_id", Value::String("redis-keys".to_string())),
                ("parent_span_id", Value::String("manual-span".to_string())),
                ("name", Value::String("keys".to_string())),
                ("resource_id", Value::Number(2238475425u64.into())),
                ("start_time_unix_nano", Value::Number(1000.into())),
                ("end_time_unix_nano", Value::Number(1200.into())),
                ("status", Value::Number(0.into())),
            ]),
            row(&[
                ("trace_id", Value::String("trace-a".to_string())),
                ("span_id", Value::String("manual-span".to_string())),
                ("parent_span_id", Value::String("http-span".to_string())),
                (
                    "name",
                    Value::String("loadbalancer.POST./generate".to_string()),
                ),
                ("resource_id", Value::Number(2238475425u64.into())),
                ("start_time_unix_nano", Value::Number(1000.into())),
                ("end_time_unix_nano", Value::Number(2000.into())),
                ("status", Value::Number(0.into())),
            ]),
            row(&[
                ("trace_id", Value::String("trace-a".to_string())),
                ("span_id", Value::String("http-span".to_string())),
                (
                    "parent_span_id",
                    Value::String("missing-upstream".to_string()),
                ),
                ("name", Value::String("HTTP POST".to_string())),
                ("resource_id", Value::Number(2238475425u64.into())),
                ("start_time_unix_nano", Value::Number(1000.into())),
                ("end_time_unix_nano", Value::Number(3000.into())),
                ("status", Value::Number(0.into())),
            ]),
        ];
        let resource_services = HashMap::from([(2238475425u32, "demo-loadbalancer".to_string())]);

        let traces =
            build_trace_summaries(&rows, &["trace-a".to_string()], &resource_services).unwrap();

        assert_eq!(traces[0].root_span_name, "HTTP POST");
        assert_eq!(traces[0].root_service, "demo-loadbalancer");
    }

    fn metric_row(metric_id: &str) -> Map<String, Value> {
        row(&[
            ("metric_id", Value::String(metric_id.to_string())),
            ("name", Value::String("orders_total".to_string())),
            ("description", Value::String("orders".to_string())),
            ("unit", Value::String("1".to_string())),
            ("metric_type", Value::String("counter".to_string())),
            ("service_name", Value::String("api".to_string())),
        ])
    }

    fn point(metric_id: &str, time: i64, value: f64, attributes: &str) -> Map<String, Value> {
        row(&[
            ("time_unix_nano", Value::Number(time.into())),
            ("metric_id", Value::String(metric_id.to_string())),
            ("value", json!(value)),
            ("attributes", Value::String(attributes.to_string())),
        ])
    }

    #[test]
    fn metric_summaries_report_each_attribute_set() {
        let points = vec![
            point("m", 100, 1.0, r#"{"status":"ok"}"#),
            point("m", 200, 2.0, r#"{"status":"ok"}"#),
            point("m", 150, 1.0, r#"{"status":"failed"}"#),
        ];

        let metrics = build_metric_summaries(&[metric_row("m")], &points, None);
        assert_eq!(metrics.len(), 1);
        let metric = &metrics[0];
        assert_eq!(metric.point_count, 3);
        assert_eq!(metric.series_count, 2);
        assert!(!metric.series_truncated);

        // Stable attribute order: "failed" sorts before "ok".
        let failed = &metric.series[0];
        assert_eq!(failed.attributes["status"], "failed");
        assert_eq!(failed.latest_value, 1.0);
        assert_eq!(failed.point_count, 1);
        let ok = &metric.series[1];
        assert_eq!(ok.attributes["status"], "ok");
        assert_eq!(ok.latest_value, 2.0);
        assert_eq!(ok.latest_time_unix_nano, "200");
        assert_eq!(ok.point_count, 2);
        assert!(ok.buckets.is_none(), "no buckets without a bin");
    }

    #[test]
    fn attribute_key_order_does_not_split_series() {
        let points = vec![
            point("m", 100, 1.0, r#"{"a":"1","b":"2"}"#),
            point("m", 200, 2.0, r#"{"b":"2","a":"1"}"#),
        ];
        let metrics = build_metric_summaries(&[metric_row("m")], &points, None);
        assert_eq!(metrics[0].series_count, 1);
        assert_eq!(metrics[0].series[0].point_count, 2);
    }

    #[test]
    fn metric_series_are_bucketed_by_bin() {
        let points = vec![
            point("m", 5, 1.0, "{}"),
            point("m", 25, 3.0, "{}"),
            point("m", 15, 2.0, "{}"),
            point("m", 45, 4.0, "{}"),
        ];
        let metrics = build_metric_summaries(&[metric_row("m")], &points, Some(30));
        let buckets = metrics[0].series[0].buckets.as_ref().expect("buckets");
        let summary: Vec<_> = buckets
            .iter()
            .map(|b| (b.start_time_unix_nano.as_str(), b.value, b.point_count))
            .collect();
        // Last value per bucket, oldest bucket first.
        assert_eq!(summary, vec![("0", 3.0, 3), ("30", 4.0, 1)]);
        assert!(metrics[0].series[0].attributes.is_empty());
    }

    #[test]
    fn metric_series_are_capped_to_most_recent() {
        let points: Vec<_> = (0..(MAX_SERIES_PER_METRIC as i64 + 5))
            .map(|i| point("m", i, i as f64, &format!(r#"{{"id":"{i:03}"}}"#)))
            .collect();
        let metrics = build_metric_summaries(&[metric_row("m")], &points, None);
        let metric = &metrics[0];
        assert_eq!(metric.series_count, MAX_SERIES_PER_METRIC + 5);
        assert!(metric.series_truncated);
        assert_eq!(metric.series.len(), MAX_SERIES_PER_METRIC);
        // The five oldest series (ids 000-004) are the ones dropped.
        assert_eq!(metric.series[0].attributes["id"], "005");
    }

    #[test]
    fn metric_without_points_has_no_series() {
        let metrics = build_metric_summaries(&[metric_row("m")], &[], Some(30));
        assert_eq!(metrics[0].series_count, 0);
        assert!(metrics[0].series.is_empty());
    }

    #[test]
    fn counter_increase_is_reset_aware_and_time_ordered() {
        // Out of order on purpose; in time order: 1, 3, 5, reset to 2, 4.
        let points = vec![
            point("m", 30, 5.0, "{}"),
            point("m", 10, 1.0, "{}"),
            point("m", 50, 4.0, "{}"),
            point("m", 20, 3.0, "{}"),
            point("m", 40, 2.0, "{}"),
        ];
        let metrics = build_metric_summaries(&[metric_row("m")], &points, None);
        // (3-1) + (5-3) + 2 (reset) + (4-2)
        assert_eq!(metrics[0].series[0].observed_increase, Some(8.0));
    }

    #[test]
    fn counter_increase_needs_two_points() {
        let metrics =
            build_metric_summaries(&[metric_row("m")], &[point("m", 10, 7.0, "{}")], None);
        assert_eq!(metrics[0].series[0].observed_increase, Some(0.0));
    }

    #[test]
    fn gauges_have_no_increase() {
        let mut gauge = metric_row("m");
        gauge.insert(
            "metric_type".to_string(),
            Value::String("gauge".to_string()),
        );
        let points = vec![point("m", 10, 1.0, "{}"), point("m", 20, 5.0, "{}")];
        let metrics = build_metric_summaries(&[gauge], &points, None);
        assert_eq!(metrics[0].series[0].observed_increase, None);
        let json = serde_json::to_value(&metrics[0]).unwrap();
        assert!(json["series"][0].get("observed_increase").is_none());
    }

    #[test]
    fn parses_bin_durations() {
        assert_eq!(parse_bin_nanos("30s").unwrap(), 30_000_000_000);
        assert_eq!(parse_bin_nanos("1m").unwrap(), 60_000_000_000);
        assert!(parse_bin_nanos("soon").is_err());
        assert!(parse_bin_nanos("0s").is_err());
    }

    #[test]
    fn dedupes_metric_rows_by_metric_id() {
        let rows = vec![
            row(&[
                ("metric_id", Value::String("metric-a".to_string())),
                ("name", Value::String("one".to_string())),
            ]),
            row(&[
                ("metric_id", Value::String("metric-a".to_string())),
                ("name", Value::String("duplicate".to_string())),
            ]),
            row(&[
                ("metric_id", Value::String("metric-b".to_string())),
                ("name", Value::String("two".to_string())),
            ]),
        ];

        let deduped = dedupe_metric_rows(&rows, 10);
        assert_eq!(deduped.len(), 2);
        assert_eq!(string_field(&deduped[0], "name").as_deref(), Some("one"));
        assert_eq!(string_field(&deduped[1], "name").as_deref(), Some("two"));
    }

    #[tokio::test]
    async fn render_query_exposes_snapshot_tables() {
        let result = AgentResponse {
            query: json!({"kind": "query"}),
            time_range: Value::Null,
            results: RawQueryResults {
                primary: SnapshotTable::default(),
                tables: BTreeMap::new(),
            },
            warnings: vec![],
            stats: Value::Null,
        };
        let value = serde_json::to_value(result).unwrap();
        assert!(value.get("results").is_some());
    }

    #[tokio::test]
    async fn live_agent_surfaces_produce_usable_summaries_when_target_is_configured() {
        let Ok(target) = std::env::var("SEQUINS_LIVE_TARGET") else {
            return;
        };

        let traces = render_traces(TracesArgs {
            target: target.clone(),
            window: "15m".to_string(),
            service: None,
            limit: 10,
        })
        .await
        .expect("trace summary query should succeed");
        let metrics = render_metrics(MetricsArgs {
            target,
            window: "15m".to_string(),
            service: None,
            limit: 10,
            bin: "30s".to_string(),
        })
        .await
        .expect("metric summary query should succeed");

        assert!(
            !traces.results.is_empty() || !metrics.results.is_empty(),
            "expected at least one trace or metric summary from the live target"
        );

        if let Some(trace) = traces.results.first() {
            assert!(
                !trace.root_span_name.is_empty(),
                "trace summaries should include a root span name"
            );
            assert!(
                trace.total_duration_ns != "0",
                "trace summaries should report a non-zero total duration when spans exist"
            );
        }

        if let Some(series) = metrics
            .results
            .iter()
            .flat_map(|metric| metric.series.iter())
            .next()
        {
            assert_ne!(
                series.latest_time_unix_nano, "0",
                "metric series should carry a real latest datapoint timestamp"
            );
        }
    }
}
