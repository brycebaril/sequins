//! Sequins CLI — query, ingest, and configuration operations
//!
//! The clustered production daemon lives in `sequins-pro`; `sequins serve` is a
//! lightweight single-process OTLP collector + query endpoint for local
//! development.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use sequins_storage::StorageConfig;
use std::fs;
use std::path::PathBuf;

mod agent;
mod flight;
mod ingest;
mod mcp;
mod query;
mod query_adapter;
mod serve;
mod storage;

#[derive(Parser, Debug)]
#[command(name = "sequins")]
#[command(about = "Sequins CLI - query, ingest, and configuration operations")]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// List discovered services as stable JSON for local tooling
    Services {
        /// Database path (local) or query endpoint URL (remote)
        #[arg(short, long)]
        target: String,

        /// Sliding window used for discovery
        #[arg(long, default_value = "24h")]
        window: String,
    },

    /// Summarize recent traces as stable JSON for local tooling
    Traces {
        /// Database path (local) or query endpoint URL (remote)
        #[arg(short, long)]
        target: String,

        /// Sliding window to inspect
        #[arg(long, default_value = "15m")]
        window: String,

        /// Optional service name filter
        #[arg(long)]
        service: Option<String>,

        /// Maximum number of rows to inspect
        #[arg(long, default_value_t = 200)]
        limit: usize,
    },

    /// Summarize recent logs as stable JSON for local tooling
    Logs {
        /// Database path (local) or query endpoint URL (remote)
        #[arg(short, long)]
        target: String,

        /// Sliding window to inspect
        #[arg(long, default_value = "15m")]
        window: String,

        /// Optional service name filter
        #[arg(long)]
        service: Option<String>,

        /// Maximum number of rows to inspect
        #[arg(long, default_value_t = 200)]
        limit: usize,
    },

    /// Summarize recent metrics as stable JSON for local tooling
    Metrics {
        /// Database path (local) or query endpoint URL (remote)
        #[arg(short, long)]
        target: String,

        /// Sliding window to inspect
        #[arg(long, default_value = "15m")]
        window: String,

        /// Optional service name filter
        #[arg(long)]
        service: Option<String>,

        /// Maximum number of metric descriptors to inspect
        #[arg(long, default_value_t = 100)]
        limit: usize,

        /// Time bucket used when summarizing metric datapoints
        #[arg(long, default_value = "30s")]
        bin: String,
    },

    /// Return a compact multi-signal snapshot as stable JSON for local tooling
    Overview {
        /// Database path (local) or query endpoint URL (remote)
        #[arg(short, long)]
        target: String,

        /// Sliding window to inspect
        #[arg(long, default_value = "15m")]
        window: String,

        /// Optional service name filter
        #[arg(long)]
        service: Option<String>,

        /// Maximum number of trace rows to inspect
        #[arg(long, default_value_t = 50)]
        trace_limit: usize,

        /// Maximum number of log rows to inspect
        #[arg(long, default_value_t = 50)]
        log_limit: usize,

        /// Maximum number of metric descriptors to inspect
        #[arg(long, default_value_t = 50)]
        metric_limit: usize,

        /// Time bucket used when summarizing metric datapoints
        #[arg(long, default_value = "30s")]
        bin: String,
    },

    /// Execute a SeQL query
    Query {
        /// SeQL query string
        query: String,

        /// Database path (local) or query endpoint URL (remote)
        #[arg(short, long)]
        target: String,

        /// Output format
        #[arg(short, long, default_value = "table")]
        format: OutputFormat,

        /// Run as a live query: emit the initial snapshot, then stream updates
        /// continuously as new data is ingested (until interrupted with Ctrl-C).
        /// Best paired with `--format jsonl` for piping.
        #[arg(short, long)]
        live: bool,
    },

    /// Run a local OTLP collector with a query endpoint for development
    ///
    /// Receives OTLP over gRPC and HTTP and serves queries to any
    /// `--target http://localhost:<query-port>` command or `sequins mcp`.
    Serve {
        /// Persistent store directory. Omit for a temporary store that is
        /// deleted on exit.
        #[arg(short, long)]
        data: Option<PathBuf>,

        /// Storage configuration file (hot-tier limits, retention, ...)
        #[arg(short, long)]
        config: Option<PathBuf>,

        /// Host to bind (repeatable). Defaults to both loopbacks, 127.0.0.1
        /// and ::1; use 0.0.0.0 to accept telemetry from containers.
        #[arg(short, long)]
        bind: Vec<String>,

        /// OTLP/gRPC port
        #[arg(long, default_value_t = 4317)]
        grpc_port: u16,

        /// OTLP/HTTP port
        #[arg(long, default_value_t = 4318)]
        http_port: u16,

        /// Query endpoint (Arrow Flight SQL) port
        #[arg(long, default_value_t = 4319)]
        query_port: u16,
    },

    /// Run the native Sequins MCP server over stdio
    Mcp {
        /// Default database path (local) or query endpoint URL (remote)
        #[arg(short, long)]
        target: String,
    },

    /// Ingest telemetry data from OTLP files
    Ingest {
        /// Path to OTLP data file
        file: PathBuf,

        /// Signal type (auto-detected if not specified)
        #[arg(short, long, value_enum)]
        signal: Option<SignalType>,

        /// Format (auto-detected if not specified)
        #[arg(short, long, value_enum)]
        format: Option<IngestFormat>,

        /// Database path (local) or OTLP endpoint URL (remote)
        #[arg(short, long)]
        target: String,
    },

    /// Generate a default configuration file
    Init {
        /// Output path
        #[arg(short, long, default_value = "sequins-storage.yaml")]
        output: PathBuf,

        /// Overwrite existing file
        #[arg(short, long)]
        force: bool,
    },

    /// Validate a configuration file
    Validate {
        /// Path to configuration file
        #[arg(short, long, default_value = "sequins-storage.yaml")]
        config: PathBuf,
    },

    /// Show version information
    Version,
}

#[derive(Debug, Clone, ValueEnum)]
pub enum OutputFormat {
    /// Human-readable table
    Table,
    /// JSON output
    Json,
    /// JSON Lines (one object per line)
    Jsonl,
}

#[derive(Debug, Clone, ValueEnum)]
pub enum SignalType {
    /// Trace spans
    Traces,
    /// Log entries
    Logs,
    /// Metrics
    Metrics,
    /// Profiles
    Profiles,
}

#[derive(Debug, Clone, ValueEnum)]
pub enum IngestFormat {
    /// Protocol Buffers (binary)
    Protobuf,
    /// JSON
    Json,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .json()
        // stdout carries command output (JSON results, MCP messages).
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();

    match cli.command {
        Command::Services { target, window } => {
            agent::execute_services(agent::ServicesArgs { target, window }).await
        }

        Command::Traces {
            target,
            window,
            service,
            limit,
        } => {
            agent::execute_traces(agent::TracesArgs {
                target,
                window,
                service,
                limit,
            })
            .await
        }

        Command::Logs {
            target,
            window,
            service,
            limit,
        } => {
            agent::execute_logs(agent::LogsArgs {
                target,
                window,
                service,
                limit,
            })
            .await
        }

        Command::Metrics {
            target,
            window,
            service,
            limit,
            bin,
        } => {
            agent::execute_metrics(agent::MetricsArgs {
                target,
                window,
                service,
                limit,
                bin,
            })
            .await
        }

        Command::Overview {
            target,
            window,
            service,
            trace_limit,
            log_limit,
            metric_limit,
            bin,
        } => {
            agent::execute_overview(agent::OverviewArgs {
                target,
                window,
                service,
                trace_limit,
                log_limit,
                metric_limit,
                bin,
            })
            .await
        }

        Command::Query {
            query: query_str,
            target,
            format,
            live,
        } => query::execute(query_str, target, format, live).await,

        Command::Serve {
            data,
            config,
            bind,
            grpc_port,
            http_port,
            query_port,
        } => {
            serve::execute(serve::ServeArgs {
                data,
                config,
                bind,
                grpc_port,
                http_port,
                query_port,
            })
            .await
        }

        Command::Mcp { target } => mcp::serve(mcp::McpArgs { target }).await,

        Command::Ingest {
            file,
            signal,
            format,
            target,
        } => ingest::execute(file, signal, format, target).await,

        Command::Init { output, force } => {
            if output.exists() && !force {
                anyhow::bail!(
                    "Configuration file already exists at {}. Use --force to overwrite.",
                    output.display()
                );
            }

            let config = StorageConfig::default();
            let yaml =
                serde_yaml::to_string(&config).context("Failed to serialize configuration")?;
            fs::write(&output, yaml)
                .with_context(|| format!("Failed to write to {}", output.display()))?;

            println!("Created configuration at {}", output.display());
            Ok(())
        }

        Command::Validate { config } => {
            let _ = load_config(&config)?;
            println!("Configuration is valid: {}", config.display());
            Ok(())
        }

        Command::Version => {
            println!("sequins {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
    }
}

fn load_config(path: &PathBuf) -> Result<StorageConfig> {
    let yaml =
        fs::read_to_string(path).with_context(|| format!("Failed to read {}", path.display()))?;
    StorageConfig::from_yaml(&yaml).map_err(|e| anyhow::anyhow!("Invalid configuration: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_parse_query_command() {
        let args = vec![
            "sequins",
            "query",
            "spans | select trace_id",
            "--target",
            "http://localhost:8080",
            "--format",
            "json",
        ];
        let cli = Cli::try_parse_from(args);
        assert!(cli.is_ok(), "Expected query command to parse successfully");

        match cli.unwrap().command {
            Command::Query {
                query,
                target,
                format,
                live,
            } => {
                assert_eq!(query, "spans | select trace_id");
                assert_eq!(target, "http://localhost:8080");
                assert!(matches!(format, OutputFormat::Json));
                assert!(!live, "live should default to false");
            }
            _ => panic!("Expected Query command"),
        }
    }

    #[test]
    fn test_cli_parse_query_live_flag() {
        let args = vec![
            "sequins",
            "query",
            "logs last 1h",
            "--target",
            "http://localhost:8080",
            "--live",
            "--format",
            "jsonl",
        ];
        let cli = Cli::try_parse_from(args).expect("live query should parse");
        match cli.command {
            Command::Query { live, format, .. } => {
                assert!(live, "--live should set the live flag");
                assert!(matches!(format, OutputFormat::Jsonl));
            }
            _ => panic!("Expected Query command"),
        }
    }

    #[test]
    fn test_cli_parse_ingest_command() {
        let args = vec![
            "sequins",
            "ingest",
            "traces.json",
            "--signal",
            "traces",
            "--format",
            "json",
            "--target",
            "/path/to/db",
        ];
        let cli = Cli::try_parse_from(args);
        assert!(cli.is_ok(), "Expected ingest command to parse successfully");

        match cli.unwrap().command {
            Command::Ingest {
                file,
                signal,
                format,
                target,
            } => {
                assert_eq!(file, PathBuf::from("traces.json"));
                assert!(matches!(signal, Some(SignalType::Traces)));
                assert!(matches!(format, Some(IngestFormat::Json)));
                assert_eq!(target, "/path/to/db");
            }
            _ => panic!("Expected Ingest command"),
        }
    }

    #[test]
    fn test_cli_parse_init_command() {
        let args = vec![
            "sequins",
            "init",
            "--output",
            "custom-config.yaml",
            "--force",
        ];
        let cli = Cli::try_parse_from(args);
        assert!(cli.is_ok(), "Expected init command to parse successfully");

        match cli.unwrap().command {
            Command::Init { output, force } => {
                assert_eq!(output, PathBuf::from("custom-config.yaml"));
                assert!(force);
            }
            _ => panic!("Expected Init command"),
        }
    }

    #[test]
    fn test_cli_parse_validate_command() {
        let args = vec!["sequins", "validate", "--config", "my-config.yaml"];
        let cli = Cli::try_parse_from(args);
        assert!(
            cli.is_ok(),
            "Expected validate command to parse successfully"
        );

        match cli.unwrap().command {
            Command::Validate { config } => {
                assert_eq!(config, PathBuf::from("my-config.yaml"));
            }
            _ => panic!("Expected Validate command"),
        }
    }

    #[test]
    fn test_cli_parse_version_command() {
        let args = vec!["sequins", "version"];
        let cli = Cli::try_parse_from(args);
        assert!(
            cli.is_ok(),
            "Expected version command to parse successfully"
        );

        assert!(matches!(cli.unwrap().command, Command::Version));
    }

    #[test]
    fn test_cli_parse_services_command() {
        let args = vec![
            "sequins",
            "services",
            "--target",
            "C:\\tmp\\sequins",
            "--window",
            "6h",
        ];
        let cli = Cli::try_parse_from(args);
        assert!(
            cli.is_ok(),
            "Expected services command to parse successfully"
        );

        match cli.unwrap().command {
            Command::Services { target, window } => {
                assert_eq!(target, "C:\\tmp\\sequins");
                assert_eq!(window, "6h");
            }
            _ => panic!("Expected Services command"),
        }
    }

    #[test]
    fn test_cli_parse_overview_command() {
        let args = vec![
            "sequins",
            "overview",
            "--target",
            "http://localhost:4319",
            "--service",
            "api",
        ];
        let cli = Cli::try_parse_from(args);
        assert!(
            cli.is_ok(),
            "Expected overview command to parse successfully"
        );

        match cli.unwrap().command {
            Command::Overview {
                target,
                service,
                trace_limit,
                log_limit,
                metric_limit,
                ..
            } => {
                assert_eq!(target, "http://localhost:4319");
                assert_eq!(service.as_deref(), Some("api"));
                assert_eq!(trace_limit, 50);
                assert_eq!(log_limit, 50);
                assert_eq!(metric_limit, 50);
            }
            _ => panic!("Expected Overview command"),
        }
    }

    #[test]
    fn test_cli_parse_mcp_command() {
        let args = vec!["sequins", "mcp", "--target", "http://localhost:4319"];
        let cli = Cli::try_parse_from(args);
        assert!(cli.is_ok(), "Expected mcp command to parse successfully");

        match cli.unwrap().command {
            Command::Mcp { target } => {
                assert_eq!(target, "http://localhost:4319");
            }
            _ => panic!("Expected Mcp command"),
        }
    }

    #[test]
    fn test_cli_parse_serve_defaults() {
        let cli = Cli::try_parse_from(["sequins", "serve"]).expect("serve should parse");
        match cli.command {
            Command::Serve {
                data,
                config,
                bind,
                grpc_port,
                http_port,
                query_port,
            } => {
                assert!(data.is_none());
                assert!(config.is_none());
                assert!(bind.is_empty());
                assert_eq!((grpc_port, http_port, query_port), (4317, 4318, 4319));
            }
            _ => panic!("Expected Serve command"),
        }
    }

    #[test]
    fn test_cli_parse_serve_options() {
        let cli = Cli::try_parse_from([
            "sequins",
            "serve",
            "--data",
            "./otel",
            "--bind",
            "0.0.0.0",
            "--query-port",
            "5319",
        ])
        .expect("serve should parse");
        match cli.command {
            Command::Serve {
                data,
                bind,
                query_port,
                ..
            } => {
                assert_eq!(data, Some(PathBuf::from("./otel")));
                assert_eq!(bind, vec!["0.0.0.0".to_string()]);
                assert_eq!(query_port, 5319);
            }
            _ => panic!("Expected Serve command"),
        }
    }

    #[test]
    fn test_cli_parse_invalid_arguments() {
        // Missing required argument
        let args = vec!["sequins", "query"];
        let cli = Cli::try_parse_from(args);
        assert!(cli.is_err(), "Expected error when query string is missing");

        // Invalid subcommand
        let args = vec!["sequins", "invalid-command"];
        let cli = Cli::try_parse_from(args);
        assert!(cli.is_err(), "Expected error for invalid subcommand");
    }
}
