# Sequins

**Local-first OpenTelemetry visualization tool for distributed systems**

Sequins is a desktop-native observability platform that provides developers with a rich interface for exploring traces, logs, metrics, and profiles. Unlike cloud-based platforms, Sequins runs entirely on your machine, offering zero-latency visualization and complete data privacy.

---

## Features

- **Embedded OTLP endpoint** - gRPC (port 4317), HTTP (port 4318), and HTTP+JSON support
- **Distributed trace timeline** - Explore request flows across services
- **Log search** - Full-text search with structured data expansion
- **Metrics dashboards** - Latency, throughput, and resource usage visualization
- **Flame graphs** - CPU and memory profiling visualization
- **Local-first storage** - All data stored locally in embedded database

## Local Development Server

`sequins serve` runs a lightweight, single-process OTLP collector for testing
and verifying instrumentation during development. No Docker required:

```bash
sequins serve                      # temporary store, deleted on exit
sequins serve --data ./otel-data   # persistent store
sequins serve --bind 0.0.0.0       # also accept telemetry from containers
```

It exposes:

- OTLP/gRPC on `4317` and OTLP/HTTP (protobuf or JSON) on `4318`
- a query endpoint on `4319` that any `--target` command and `sequins mcp` can use

By default it binds both loopback addresses (`127.0.0.1` and `::1`), so SDKs
configured with `localhost` connect whichever address family they resolve.
Point your app at it with the standard SDK environment variables:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
sequins overview --target http://localhost:4319 --window 5m
```

## Agent-Friendly CLI Queries

For local tooling and AI agents, the CLI exposes stable JSON-first summary
commands that can target either a local store path or a running query
endpoint (such as `sequins serve`):

```bash
sequins services --target ./data/sequins --window 24h
sequins traces --target http://localhost:4319 --window 15m --limit 100
sequins logs --target ./data/sequins --window 15m --service api --limit 100
sequins metrics --target http://localhost:4319 --window 15m --bin 30s
sequins overview --target ./data/sequins --window 15m
```

These commands are read-only and return structured JSON with predictable
top-level fields like `query`, `time_range`, `results`, `warnings`, and
`stats`, which makes them easy to wrap from an MCP server or shell-based
automation.

## MCP Support

The CLI includes a native, stdio-based MCP server for local AI tooling:

```bash
sequins mcp --target ./data/sequins
```

The MCP server is read-only in v1 and exposes:

- Tools: `overview`, `services`, `traces`, `logs`, `metrics`, and advanced `query`
- Resources: server metadata and a compact current overview snapshot
- Prompts: common local diagnosis workflows for summarization, service
  error investigation, and trace/log comparison

Each tool uses the same local-path or daemon-target semantics as the CLI,
starts from the configured default target, and allows per-call target
overrides when needed. Messages are newline-delimited JSON over stdio (the MCP
stdio transport); `Content-Length` framing is also accepted.

To register it with an MCP client, point the client at `sequins mcp --target
http://localhost:4319` while `sequins serve` is running.
