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
