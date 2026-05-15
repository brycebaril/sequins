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

## Headless Mode

Sequins can run as a local OTLP backend without any GUI clients. The supported headless entrypoint is:

```bash
sequins start --config sequins-storage.yaml
```

By default the daemon exposes these localhost-friendly surfaces:

- OTLP gRPC on `4317`
- OTLP HTTP on `4318`
- Arrow Flight SQL on `4319`
- Management HTTP on `8081`

`sequins start` is the intended local backend surface for SDK testing, local telemetry capture, and external tooling that wants to query a running Sequins daemon. GUI apps are optional clients on top of the same storage and query surfaces.

## Agent-Friendly CLI Queries

For local tooling and AI agents, Sequins now exposes stable JSON-first summary commands that can target either a local store path or a running daemon:

```bash
sequins services --target ./data/sequins --window 24h
sequins traces --target http://localhost:4319 --window 15m --limit 100
sequins logs --target ./data/sequins --window 15m --service api --limit 100
sequins metrics --target http://localhost:4319 --window 15m --bin 30s
sequins overview --target ./data/sequins --window 15m
```

These commands are read-only and return structured JSON with predictable top-level fields like `query`, `time_range`, `results`, `warnings`, and `stats`, which makes them easy to wrap from an MCP server or shell-based automation.

## MCP Support

Sequins also includes a native, stdio-based MCP server for local AI tooling:

```bash
sequins mcp --target ./data/sequins
```

The MCP server is read-only in v1 and exposes:

- Tools: `overview`, `services`, `traces`, `logs`, `metrics`, and advanced `query`
- Resources: server metadata and a compact current overview snapshot
- Prompts: common local diagnosis workflows for summarization, service error investigation, and trace/log comparison

Each tool uses the same local-path or daemon-target semantics as the CLI, starts from the configured default target, and allows per-call target overrides when needed.
