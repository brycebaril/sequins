//! `sequins serve` — a lightweight local OTLP collector for development.
//!
//! One process owns one store and exposes:
//! - OTLP/gRPC ingest (default 4317) and OTLP/HTTP ingest (default 4318)
//! - an Arrow Flight SQL query endpoint (default 4319) that every
//!   `--target http://…` CLI command and `sequins mcp` can query
//!
//! Without `--data` the store lives in a temporary directory that is deleted
//! on exit, so each run starts clean.

use anyhow::{Context, Result};
use sequins_datafusion_backend::DataFusionBackend;
use sequins_server::OtlpServer;
use sequins_storage::{Storage, StorageConfig};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;

use crate::flight::SequinsFlightSqlService;
use crate::query_adapter::normalize_local_uri;

/// Hosts bound when `--bind` is not given. SDKs usually target `localhost`,
/// which may resolve to either loopback family (IPv6 first on Windows).
const DEFAULT_HOSTS: &[&str] = &["127.0.0.1", "::1"];

#[derive(Debug, Clone)]
pub struct ServeArgs {
    /// Persistent store directory; `None` means a temporary store.
    pub data: Option<PathBuf>,
    /// Optional storage config (hot-tier limits, retention, …).
    pub config: Option<PathBuf>,
    /// Hosts to bind; empty means [`DEFAULT_HOSTS`].
    pub bind: Vec<String>,
    pub grpc_port: u16,
    pub http_port: u16,
    pub query_port: u16,
}

/// A started server; call [`RunningServer::shutdown`] to stop it cleanly.
pub struct RunningServer {
    storage: Arc<Storage>,
    flush_task: JoinHandle<()>,
    listeners: Vec<JoinHandle<()>>,
    store_display: String,
    temp_dir: Option<tempfile::TempDir>,
    hosts: Vec<String>,
    args: ServeArgs,
}

pub async fn execute(args: ServeArgs) -> Result<()> {
    let server = RunningServer::start(args).await?;
    server.print_banner();

    shutdown_signal().await?;
    eprintln!("\nShutting down...");
    server.shutdown().await
}

/// Resolves on Ctrl-C, plus SIGTERM on Unix (process managers, containers)
/// and Ctrl-Break / console close on Windows.
async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate =
            signal(SignalKind::terminate()).context("Failed to listen for SIGTERM")?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.context("Failed to listen for Ctrl-C")?,
            _ = terminate.recv() => {}
        }
    }
    #[cfg(windows)]
    {
        use tokio::signal::windows::{ctrl_break, ctrl_close};
        let mut brk = ctrl_break().context("Failed to listen for Ctrl-Break")?;
        let mut close = ctrl_close().context("Failed to listen for console close")?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.context("Failed to listen for Ctrl-C")?,
            _ = brk.recv() => {}
            _ = close.recv() => {}
        }
    }
    #[cfg(not(any(unix, windows)))]
    tokio::signal::ctrl_c()
        .await
        .context("Failed to listen for Ctrl-C")?;
    Ok(())
}

impl RunningServer {
    pub async fn start(args: ServeArgs) -> Result<Self> {
        let mut config = match &args.config {
            Some(path) => crate::load_config(path)?,
            None => StorageConfig::default(),
        };

        let mut temp_dir = None;
        let store_display = match (&args.data, &args.config) {
            (Some(dir), _) => {
                std::fs::create_dir_all(dir)
                    .with_context(|| format!("Failed to create {}", dir.display()))?;
                config.cold_tier.uri = normalize_local_uri(&dir.to_string_lossy())?;
                dir.display().to_string()
            }
            // A config file without --data keeps the config's own store uri.
            (None, Some(_)) => config.cold_tier.uri.clone(),
            (None, None) => {
                let dir = tempfile::Builder::new()
                    .prefix("sequins-serve-")
                    .tempdir()
                    .context("Failed to create temporary store directory")?;
                config.cold_tier.uri = normalize_local_uri(&dir.path().to_string_lossy())?;
                let display = format!("{} (temporary, deleted on exit)", dir.path().display());
                temp_dir = Some(dir);
                display
            }
        };

        let storage = Arc::new(
            Storage::new(config)
                .await
                .with_context(|| format!("Failed to open store at {store_display}"))?,
        );
        // Periodic hot→cold flush + WAL checkpoint; nothing else starts it.
        let flush_task = Storage::start_background_flush(storage.clone());
        let backend: Arc<DataFusionBackend> = Arc::new(DataFusionBackend::new(storage.clone()));

        let explicit_bind = !args.bind.is_empty();
        let requested: Vec<String> = if explicit_bind {
            args.bind.clone()
        } else {
            DEFAULT_HOSTS.iter().map(|h| h.to_string()).collect()
        };

        let mut listeners = Vec::new();
        let mut hosts = Vec::new();
        for host in requested {
            match bind_host(&host, &args, &storage, &backend).await {
                Ok(mut tasks) => {
                    listeners.append(&mut tasks);
                    hosts.push(host);
                }
                // A default host may be unavailable (e.g. IPv6 disabled); only
                // hosts the user asked for are fatal.
                Err(e) if !explicit_bind && !hosts.is_empty() => {
                    tracing::warn!(host = %host, error = %e, "skipping unavailable default bind host");
                }
                Err(e) => {
                    for task in &listeners {
                        task.abort();
                    }
                    storage.shutdown();
                    return Err(e);
                }
            }
        }

        Ok(Self {
            storage,
            flush_task,
            listeners,
            store_display,
            temp_dir,
            hosts,
            args,
        })
    }

    fn print_banner(&self) {
        let host = display_host(&self.hosts);
        let query = format!("http://{}:{}", host, self.args.query_port);
        eprintln!("sequins serve: local OTLP collector");
        eprintln!("  store       {}", self.store_display);
        eprintln!("  bound to    {}", self.hosts.join(", "));
        eprintln!("  OTLP gRPC   http://{}:{}", host, self.args.grpc_port);
        eprintln!("  OTLP HTTP   http://{}:{}", host, self.args.http_port);
        eprintln!("  query       {query}");
        eprintln!();
        eprintln!("  sequins overview --target {query}");
        eprintln!("  sequins traces   --target {query} --window 5m");
        eprintln!("  sequins mcp      --target {query}");
        eprintln!();
        eprintln!("Press Ctrl-C to stop.");
    }

    /// Stop accepting data, flush the hot tier and WAL, and remove a temporary
    /// store.
    pub async fn shutdown(self) -> Result<()> {
        for task in &self.listeners {
            task.abort();
        }
        for task in self.listeners {
            let _ = task.await;
        }

        // The background task does a final flush + checkpoint on shutdown.
        self.storage.shutdown();
        let _ = self.flush_task.await;
        let flushed = self.storage.wal().flush().await;

        drop(self.storage);
        if let Some(dir) = self.temp_dir {
            // Best effort: on Windows a lingering handle can block removal.
            let _ = dir.close();
        }
        flushed.context("Failed to flush WAL on shutdown")
    }
}

/// The host to print in URLs: `localhost` when both loopbacks are bound.
fn display_host(hosts: &[String]) -> String {
    let loopback = |h: &String| h == "127.0.0.1" || h == "::1" || h == "localhost";
    if hosts.iter().all(loopback) {
        "localhost".to_string()
    } else {
        match hosts.first().map(String::as_str) {
            Some("0.0.0.0") | Some("::") => "localhost".to_string(),
            Some(h) if h.contains(':') => format!("[{h}]"),
            Some(h) => h.to_string(),
            None => "localhost".to_string(),
        }
    }
}

fn socket_addr(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Bind OTLP gRPC, OTLP HTTP, and the query endpoint on one host. Returns once
/// all three listeners are bound, or the first bind error.
async fn bind_host(
    host: &str,
    args: &ServeArgs,
    storage: &Arc<Storage>,
    backend: &Arc<DataFusionBackend>,
) -> Result<Vec<JoinHandle<()>>> {
    let mut tasks = Vec::new();
    let result = async {
        let grpc_addr = socket_addr(host, args.grpc_port);
        let (tx, rx) = std::sync::mpsc::channel();
        let server = OtlpServer::new(storage.clone());
        let addr = grpc_addr.clone();
        tasks.push(tokio::spawn(async move {
            if let Err(e) = server.serve_grpc_only(&addr, tx).await {
                tracing::error!(addr = %addr, error = %e, "OTLP gRPC server exited");
            }
        }));
        wait_ready(rx).await?;

        // Served here rather than via OtlpServer::serve_http_only so the
        // OTLP/JSON metrics workaround can wrap the router.
        let http_addr = socket_addr(host, args.http_port);
        let listener = tokio::net::TcpListener::bind(&http_addr)
            .await
            .with_context(|| format!("Failed to bind OTLP HTTP to {http_addr}"))?;
        let router = OtlpServer::new(storage.clone())
            .router()
            .layer(axum::middleware::from_fn(
                crate::otlp_json_fix::normalize_metrics_json,
            ));
        tasks.push(tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                tracing::error!(addr = %http_addr, error = %e, "OTLP HTTP server exited");
            }
        }));

        let query_addr = socket_addr(host, args.query_port);
        let listener = tokio::net::TcpListener::bind(&query_addr)
            .await
            .with_context(|| format!("Failed to bind query endpoint to {query_addr}"))?;
        let service = SequinsFlightSqlService::new(backend.clone()).into_server();
        tasks.push(tokio::spawn(async move {
            if let Err(e) = tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
            {
                tracing::error!(addr = %query_addr, error = %e, "query endpoint exited");
            }
        }));
        Ok::<_, anyhow::Error>(())
    }
    .await;

    match result {
        Ok(()) => Ok(tasks),
        Err(e) => {
            for task in &tasks {
                task.abort();
            }
            Err(e)
        }
    }
}

async fn wait_ready(rx: std::sync::mpsc::Receiver<std::result::Result<(), String>>) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        rx.recv_timeout(Duration::from_secs(5))
            .context("listener did not become ready within 5s")?
            .map_err(|e| anyhow::anyhow!(e))
    })
    .await
    .context("readiness wait panicked")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_adapter::execute_snapshot_query;

    /// Serializes server tests: ports are reserved then released before the
    /// server binds them, so concurrent tests could otherwise collide.
    static SERVE_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn test_args() -> ServeArgs {
        // Hold all three listeners at once so the ports are distinct.
        let listeners: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let port = |i: usize| listeners[i].local_addr().unwrap().port();
        ServeArgs {
            data: None,
            config: None,
            bind: vec!["127.0.0.1".to_string()],
            grpc_port: port(0),
            http_port: port(1),
            query_port: port(2),
        }
    }

    fn now_nanos() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn otlp_http_ingest_is_queryable_through_query_endpoint() {
        let _serial = SERVE_TESTS.lock().await;
        let args = test_args();
        let (http_port, query_port) = (args.http_port, args.query_port);
        let server = RunningServer::start(args).await.expect("server starts");

        let start = now_nanos() - 1_000_000_000;
        let body = serde_json::json!({
            "resourceSpans": [{
                "resource": {"attributes": [
                    {"key": "service.name", "value": {"stringValue": "serve-test"}}
                ]},
                "scopeSpans": [{
                    "scope": {"name": "test"},
                    "spans": [{
                        "traceId": "5b8efff798038103d269b633813fc60c",
                        "spanId": "eee19b7ec3c1b174",
                        "name": "GET /checkout",
                        "kind": 2,
                        "startTimeUnixNano": start.to_string(),
                        "endTimeUnixNano": (start + 5_000_000).to_string()
                    }]
                }]
            }]
        });
        let response = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{http_port}/v1/traces"))
            .json(&body)
            .send()
            .await
            .expect("OTLP HTTP request");
        assert!(
            response.status().is_success(),
            "ingest failed: {}",
            response.status()
        );

        let target = format!("http://127.0.0.1:{query_port}");
        let result = execute_snapshot_query("spans last 1h | select name", &target)
            .await
            .expect("remote query");
        let names: Vec<_> = result
            .primary
            .rows
            .iter()
            .filter_map(|row| row.get("name").and_then(|v| v.as_str()))
            .collect();
        assert_eq!(names, vec!["GET /checkout"]);

        server.shutdown().await.expect("clean shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sql_statements_are_served() {
        let _serial = SERVE_TESTS.lock().await;
        let args = test_args();
        let query_port = args.query_port;
        let server = RunningServer::start(args).await.expect("server starts");

        let client =
            sequins_client::RemoteClient::new(&format!("http://127.0.0.1:{query_port}")).unwrap();
        let stream = sequins_traits::QueryApi::sql(&client, "SELECT 1 AS one").await;
        assert!(stream.is_ok(), "SQL query failed: {:?}", stream.err());

        server.shutdown().await.expect("clean shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn port_conflict_is_reported() {
        let _serial = SERVE_TESTS.lock().await;
        let blocker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut args = test_args();
        args.grpc_port = blocker.local_addr().unwrap().port();
        let err = RunningServer::start(args)
            .await
            .err()
            .expect("bind must fail");
        assert!(
            format!("{err:#}").contains("bind"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn json_histograms_are_summarized_per_series() {
        let _serial = SERVE_TESTS.lock().await;
        let args = test_args();
        let (http_port, query_port) = (args.http_port, args.query_port);
        let server = RunningServer::start(args).await.expect("server starts");

        let now = now_nanos();
        let route = |r: &str| serde_json::json!([{"key": "route", "value": {"stringValue": r}}]);
        // Shaped like OTLP/JSON exporters send it: 64-bit integers as strings
        // and default-valued fields (flags, zeroThreshold, ...) omitted.
        let body = serde_json::json!({"resourceMetrics": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "hist-test"}}
            ]},
            "scopeMetrics": [{"scope": {"name": "t"}, "metrics": [
                {"name": "payload_bytes", "unit": "By", "exponentialHistogram": {
                    "aggregationTemporality": 2,
                    "dataPoints": [{
                        "attributes": route("/upload"),
                        "timeUnixNano": now.to_string(),
                        "count": "4",
                        "sum": 80.0,
                        "positive": {"offset": 3, "bucketCounts": ["2", "2"]}
                    }]
                }},
                {"name": "latency", "unit": "ms", "histogram": {
                    "aggregationTemporality": 2,
                    "dataPoints": [{
                        "attributes": route("/fast"),
                        "timeUnixNano": now.to_string(),
                        "count": 10,
                        "sum": 50.0,
                        "bucketCounts": [10, 0, 0],
                        "explicitBounds": [10.0, 100.0]
                    }]
                }}
            ]}]
        }]});
        let response = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{http_port}/v1/metrics"))
            .json(&body)
            .send()
            .await
            .expect("OTLP HTTP request");
        assert!(response.status().is_success(), "{}", response.status());

        let summary = crate::agent::render_metrics(crate::agent::MetricsArgs {
            target: format!("http://127.0.0.1:{query_port}"),
            window: "1h".to_string(),
            service: None,
            limit: 10,
            bin: "30s".to_string(),
        })
        .await
        .expect("metrics summary");
        let results = serde_json::to_value(&summary.results).unwrap();
        let metric = |name: &str| {
            results
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["name"] == name)
                .unwrap_or_else(|| panic!("{name} missing from {results:#}"))
                .clone()
        };

        let payload = metric("payload_bytes");
        assert_eq!(payload["metric_type"], "histogram");
        assert_eq!(payload["series"][0]["attributes"]["route"], "/upload");
        assert_eq!(payload["series"][0]["histogram"]["count"], 4);
        assert_eq!(payload["series"][0]["histogram"]["p50"], 16.0);

        let latency = metric("latency");
        assert_eq!(latency["series"][0]["attributes"]["route"], "/fast");
        assert_eq!(latency["series"][0]["histogram"]["mean"], 5.0);

        server.shutdown().await.expect("clean shutdown");
    }

    #[test]
    fn display_host_prefers_localhost_for_loopback() {
        let both = vec!["127.0.0.1".to_string(), "::1".to_string()];
        assert_eq!(display_host(&both), "localhost");
        assert_eq!(display_host(&["0.0.0.0".to_string()]), "localhost");
        assert_eq!(display_host(&["192.168.1.5".to_string()]), "192.168.1.5");
        assert_eq!(socket_addr("::1", 4317), "[::1]:4317");
        assert_eq!(socket_addr("127.0.0.1", 4317), "127.0.0.1:4317");
    }
}
