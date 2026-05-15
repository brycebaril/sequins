use anyhow::{anyhow, Context, Result};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::io::{BufRead, BufReader, Read, Write};

use crate::agent;
use crate::query_adapter::resolve_query_target;

const MCP_PROTOCOL_VERSION: &str = "2024-11-05";
const SERVER_NAME: &str = "sequins";

#[derive(Debug, Clone)]
pub struct McpArgs {
    pub target: String,
}

#[derive(Debug, Clone)]
struct McpState {
    default_target: String,
}

#[derive(Debug, Clone, Serialize)]
struct ToolDef {
    name: &'static str,
    description: &'static str,
    input_schema: Value,
}

#[derive(Debug, Clone, Serialize)]
struct ResourceDef {
    uri: &'static str,
    name: &'static str,
    description: &'static str,
    mime_type: &'static str,
}

#[derive(Debug, Clone, Serialize)]
struct PromptDef {
    name: &'static str,
    description: &'static str,
    arguments: Vec<PromptArgDef>,
}

#[derive(Debug, Clone, Serialize)]
struct PromptArgDef {
    name: &'static str,
    description: &'static str,
    required: bool,
}

pub async fn serve(args: McpArgs) -> Result<()> {
    resolve_query_target(&args.target)
        .with_context(|| format!("Invalid default target '{}'", args.target))?;

    let state = McpState {
        default_target: args.target,
    };

    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    let mut reader = BufReader::new(stdin.lock());
    let mut writer = stdout.lock();

    while let Some(request) = read_message(&mut reader)? {
        let response = handle_message(&state, request).await;
        if let Some(response) = response {
            write_message(&mut writer, &response)?;
        }
    }

    Ok(())
}

async fn handle_message(state: &McpState, request: Value) -> Option<Value> {
    let id = request.get("id").cloned();
    let method = request.get("method").and_then(Value::as_str)?;
    let params = request.get("params").cloned().unwrap_or(Value::Null);

    if id.is_none() {
        if method == "notifications/initialized" {
            return None;
        }
        return None;
    }

    let id = id.unwrap();
    let result = match method {
        "initialize" => Ok(initialize_result(&params)),
        "tools/list" => Ok(tools_list_result()),
        "tools/call" => tools_call_result(state, &params).await,
        "resources/list" => Ok(resources_list_result()),
        "resources/read" => resources_read_result(state, &params).await,
        "prompts/list" => Ok(prompts_list_result()),
        "prompts/get" => prompts_get_result(&params),
        _ => Err(anyhow!("Method not found: {}", method)),
    };

    Some(match result {
        Ok(result) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        }),
        Err(error) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32000,
                "message": error.to_string(),
            }
        }),
    })
}

fn initialize_result(params: &Value) -> Value {
    let requested_version = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or(MCP_PROTOCOL_VERSION);

    json!({
        "protocolVersion": if requested_version == MCP_PROTOCOL_VERSION {
            requested_version
        } else {
            MCP_PROTOCOL_VERSION
        },
        "capabilities": {
            "tools": { "listChanged": false },
            "resources": { "subscribe": false, "listChanged": false },
            "prompts": { "listChanged": false }
        },
        "serverInfo": {
            "name": SERVER_NAME,
            "version": env!("CARGO_PKG_VERSION")
        }
    })
}

fn tools_list_result() -> Value {
    let tools = tool_definitions()
        .into_iter()
        .map(|tool| {
            json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": tool.input_schema,
            })
        })
        .collect::<Vec<_>>();

    json!({ "tools": tools })
}

async fn tools_call_result(state: &McpState, params: &Value) -> Result<Value> {
    let tool_name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing tool name"))?;
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let arguments = arguments
        .as_object()
        .cloned()
        .ok_or_else(|| anyhow!("Tool arguments must be an object"))?;

    let result = match tool_name {
        "overview" => {
            let args = agent::OverviewArgs {
                target: target_from_args(state, &arguments),
                window: string_arg_with_default(&arguments, "window", "15m"),
                service: optional_string_arg(&arguments, "service"),
                trace_limit: usize_arg_with_default(&arguments, "trace_limit", 50)?,
                log_limit: usize_arg_with_default(&arguments, "log_limit", 50)?,
                metric_limit: usize_arg_with_default(&arguments, "metric_limit", 50)?,
                bin: string_arg_with_default(&arguments, "bin", "30s"),
            };
            serde_json::to_value(agent::render_overview(args).await?)?
        }
        "services" => {
            let args = agent::ServicesArgs {
                target: target_from_args(state, &arguments),
                window: string_arg_with_default(&arguments, "window", "24h"),
            };
            serde_json::to_value(agent::render_services(args).await?)?
        }
        "traces" => {
            let args = agent::TracesArgs {
                target: target_from_args(state, &arguments),
                window: string_arg_with_default(&arguments, "window", "15m"),
                service: optional_string_arg(&arguments, "service"),
                limit: usize_arg_with_default(&arguments, "limit", 200)?,
            };
            serde_json::to_value(agent::render_traces(args).await?)?
        }
        "logs" => {
            let args = agent::LogsArgs {
                target: target_from_args(state, &arguments),
                window: string_arg_with_default(&arguments, "window", "15m"),
                service: optional_string_arg(&arguments, "service"),
                limit: usize_arg_with_default(&arguments, "limit", 200)?,
            };
            serde_json::to_value(agent::render_logs(args).await?)?
        }
        "metrics" => {
            let args = agent::MetricsArgs {
                target: target_from_args(state, &arguments),
                window: string_arg_with_default(&arguments, "window", "15m"),
                service: optional_string_arg(&arguments, "service"),
                limit: usize_arg_with_default(&arguments, "limit", 100)?,
                bin: string_arg_with_default(&arguments, "bin", "30s"),
            };
            serde_json::to_value(agent::render_metrics(args).await?)?
        }
        "query" => {
            let seql = required_string_arg(&arguments, "seql")?;
            let args = agent::QueryArgs {
                target: target_from_args(state, &arguments),
                seql,
            };
            serde_json::to_value(agent::render_query(args).await?)?
        }
        _ => return Err(anyhow!("Unknown tool '{}'", tool_name)),
    };

    Ok(json!({
        "content": [
            {
                "type": "text",
                "text": serde_json::to_string_pretty(&result)?,
            }
        ],
        "structuredContent": result,
        "isError": false,
    }))
}

fn resources_list_result() -> Value {
    let resources = resource_definitions()
        .into_iter()
        .map(|resource| {
            json!({
                "uri": resource.uri,
                "name": resource.name,
                "description": resource.description,
                "mimeType": resource.mime_type,
            })
        })
        .collect::<Vec<_>>();

    json!({ "resources": resources })
}

async fn resources_read_result(state: &McpState, params: &Value) -> Result<Value> {
    let uri = params
        .get("uri")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing resource uri"))?;

    let body = match uri {
        "sequins://server" => json!({
            "name": SERVER_NAME,
            "version": env!("CARGO_PKG_VERSION"),
            "protocol_version": MCP_PROTOCOL_VERSION,
            "default_target": state.default_target,
            "tools": tool_definitions().into_iter().map(|tool| tool.name).collect::<Vec<_>>(),
            "resources": resource_definitions().into_iter().map(|resource| resource.uri).collect::<Vec<_>>(),
            "prompts": prompt_definitions().into_iter().map(|prompt| prompt.name).collect::<Vec<_>>(),
        }),
        "sequins://overview/current" => serde_json::to_value(
            agent::render_overview(agent::OverviewArgs {
                target: state.default_target.clone(),
                window: "15m".to_string(),
                service: None,
                trace_limit: 25,
                log_limit: 25,
                metric_limit: 25,
                bin: "30s".to_string(),
            })
            .await?,
        )?,
        _ => return Err(anyhow!("Unknown resource uri '{}'", uri)),
    };

    Ok(json!({
        "contents": [
            {
                "uri": uri,
                "mimeType": "application/json",
                "text": serde_json::to_string_pretty(&body)?,
            }
        ]
    }))
}

fn prompts_list_result() -> Value {
    let prompts = prompt_definitions()
        .into_iter()
        .map(|prompt| {
            json!({
                "name": prompt.name,
                "description": prompt.description,
                "arguments": prompt.arguments.into_iter().map(|arg| json!({
                    "name": arg.name,
                    "description": arg.description,
                    "required": arg.required,
                })).collect::<Vec<_>>(),
            })
        })
        .collect::<Vec<_>>();

    json!({ "prompts": prompts })
}

fn prompts_get_result(params: &Value) -> Result<Value> {
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing prompt name"))?;
    let arguments = params
        .get("arguments")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let message = match name {
        "summarize-local-telemetry" => {
            let window =
                optional_string_arg(&arguments, "window").unwrap_or_else(|| "15m".to_string());
            format!(
                "Summarize recent local telemetry with the `overview` tool using window `{}`. Highlight services, errors, and any obviously interesting traces, logs, or metrics.",
                window
            )
        }
        "investigate-service-errors" => {
            let service = optional_string_arg(&arguments, "service").ok_or_else(|| {
                anyhow!("Prompt 'investigate-service-errors' requires argument 'service'")
            })?;
            let window =
                optional_string_arg(&arguments, "window").unwrap_or_else(|| "15m".to_string());
            format!(
                "Investigate errors for service `{}` over `{}`. Start with `overview`, then use `logs` and `traces` with the same service filter. Explain likely failure modes and include the strongest supporting evidence.",
                service, window
            )
        }
        "compare-trace-log-signals" => {
            let service = optional_string_arg(&arguments, "service").ok_or_else(|| {
                anyhow!("Prompt 'compare-trace-log-signals' requires argument 'service'")
            })?;
            let window =
                optional_string_arg(&arguments, "window").unwrap_or_else(|| "15m".to_string());
            format!(
                "Compare trace and log signals for service `{}` over `{}`. Use the `traces` and `logs` tools, correlate by time and any shared trace context, and summarize where the two signals agree or diverge.",
                service, window
            )
        }
        _ => return Err(anyhow!("Unknown prompt '{}'", name)),
    };

    Ok(json!({
        "description": message,
        "messages": [
            {
                "role": "user",
                "content": {
                    "type": "text",
                    "text": message,
                }
            }
        ]
    }))
}

fn tool_definitions() -> Vec<ToolDef> {
    vec![
        ToolDef {
            name: "overview",
            description: "Return a compact multi-signal summary of recent local telemetry.",
            input_schema: json_schema_object(&[
                optional_string_property("target", "Override the default Sequins target."),
                optional_string_property("window", "Sliding window such as 15m or 1h."),
                optional_string_property("service", "Optional service name filter."),
                optional_integer_property("trace_limit", "Maximum trace rows to inspect."),
                optional_integer_property("log_limit", "Maximum log rows to inspect."),
                optional_integer_property("metric_limit", "Maximum metric descriptors to inspect."),
                optional_string_property("bin", "Metric aggregation bucket such as 30s."),
            ]),
        },
        ToolDef {
            name: "services",
            description: "List discovered services in a recent window.",
            input_schema: json_schema_object(&[
                optional_string_property("target", "Override the default Sequins target."),
                optional_string_property("window", "Sliding window such as 24h."),
            ]),
        },
        ToolDef {
            name: "traces",
            description: "Summarize recent traces with optional service filtering.",
            input_schema: json_schema_object(&[
                optional_string_property("target", "Override the default Sequins target."),
                optional_string_property("window", "Sliding window such as 15m."),
                optional_string_property("service", "Optional service name filter."),
                optional_integer_property("limit", "Maximum trace rows to inspect."),
            ]),
        },
        ToolDef {
            name: "logs",
            description: "Summarize recent logs with optional service filtering.",
            input_schema: json_schema_object(&[
                optional_string_property("target", "Override the default Sequins target."),
                optional_string_property("window", "Sliding window such as 15m."),
                optional_string_property("service", "Optional service name filter."),
                optional_integer_property("limit", "Maximum log rows to inspect."),
            ]),
        },
        ToolDef {
            name: "metrics",
            description: "Summarize recent metric identities and latest datapoints.",
            input_schema: json_schema_object(&[
                optional_string_property("target", "Override the default Sequins target."),
                optional_string_property("window", "Sliding window such as 15m."),
                optional_string_property("service", "Optional service name filter."),
                optional_integer_property("limit", "Maximum metric descriptors to inspect."),
                optional_string_property("bin", "Metric aggregation bucket such as 30s."),
            ]),
        },
        ToolDef {
            name: "query",
            description: "Execute an advanced snapshot SeQL query and return all result tables with schema metadata.",
            input_schema: json_schema_object_with_required(
                &[
                    optional_string_property("target", "Override the default Sequins target."),
                    required_string_property("seql", "The snapshot SeQL query to execute."),
                ],
                &["seql"],
            ),
        },
    ]
}

fn resource_definitions() -> Vec<ResourceDef> {
    vec![
        ResourceDef {
            uri: "sequins://server",
            name: "Sequins Server Metadata",
            description:
                "Default target, supported tools, prompts, resources, and version metadata.",
            mime_type: "application/json",
        },
        ResourceDef {
            uri: "sequins://overview/current",
            name: "Current Overview",
            description: "A compact overview snapshot using the default target and a 15m window.",
            mime_type: "application/json",
        },
    ]
}

fn prompt_definitions() -> Vec<PromptDef> {
    vec![
        PromptDef {
            name: "summarize-local-telemetry",
            description:
                "Guide an agent to summarize recent local telemetry using the overview tool.",
            arguments: vec![PromptArgDef {
                name: "window",
                description: "Sliding window such as 15m or 1h.",
                required: false,
            }],
        },
        PromptDef {
            name: "investigate-service-errors",
            description: "Guide an agent to investigate errors for a single service.",
            arguments: vec![
                PromptArgDef {
                    name: "service",
                    description: "Service name to investigate.",
                    required: true,
                },
                PromptArgDef {
                    name: "window",
                    description: "Sliding window such as 15m or 1h.",
                    required: false,
                },
            ],
        },
        PromptDef {
            name: "compare-trace-log-signals",
            description: "Guide an agent to compare trace and log signals for one service.",
            arguments: vec![
                PromptArgDef {
                    name: "service",
                    description: "Service name to compare.",
                    required: true,
                },
                PromptArgDef {
                    name: "window",
                    description: "Sliding window such as 15m or 1h.",
                    required: false,
                },
            ],
        },
    ]
}

fn required_string_arg(arguments: &Map<String, Value>, key: &str) -> Result<String> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| anyhow!("Missing required argument '{}'", key))
}

fn optional_string_arg(arguments: &Map<String, Value>, key: &str) -> Option<String> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
}

fn string_arg_with_default(arguments: &Map<String, Value>, key: &str, default: &str) -> String {
    optional_string_arg(arguments, key).unwrap_or_else(|| default.to_string())
}

fn usize_arg_with_default(
    arguments: &Map<String, Value>,
    key: &str,
    default: usize,
) -> Result<usize> {
    match arguments.get(key) {
        None => Ok(default),
        Some(value) => {
            let value = value
                .as_u64()
                .ok_or_else(|| anyhow!("Argument '{}' must be an unsigned integer", key))?;
            usize::try_from(value).map_err(|_| anyhow!("Argument '{}' is out of range", key))
        }
    }
}

fn target_from_args(state: &McpState, arguments: &Map<String, Value>) -> String {
    optional_string_arg(arguments, "target").unwrap_or_else(|| state.default_target.clone())
}

fn optional_string_property(
    name: &'static str,
    description: &'static str,
) -> (&'static str, Value) {
    (
        name,
        json!({
            "type": "string",
            "description": description,
        }),
    )
}

fn required_string_property(
    name: &'static str,
    description: &'static str,
) -> (&'static str, Value) {
    optional_string_property(name, description)
}

fn optional_integer_property(
    name: &'static str,
    description: &'static str,
) -> (&'static str, Value) {
    (
        name,
        json!({
            "type": "integer",
            "minimum": 0,
            "description": description,
        }),
    )
}

fn json_schema_object(properties: &[(&'static str, Value)]) -> Value {
    json_schema_object_with_required(properties, &[])
}

fn json_schema_object_with_required(
    properties: &[(&'static str, Value)],
    required: &[&'static str],
) -> Value {
    let mut map = Map::new();
    for (name, value) in properties {
        map.insert((*name).to_string(), value.clone());
    }

    json!({
        "type": "object",
        "properties": map,
        "required": required,
        "additionalProperties": false,
    })
}

fn read_message<R>(reader: &mut BufReader<R>) -> Result<Option<Value>>
where
    R: Read,
{
    let mut content_length = None;
    let mut line = String::new();

    loop {
        line.clear();
        let bytes = reader.read_line(&mut line)?;
        if bytes == 0 {
            return Ok(None);
        }

        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }

        let (name, value) = trimmed
            .split_once(':')
            .ok_or_else(|| anyhow!("Invalid MCP header line '{}'", trimmed))?;
        if name.eq_ignore_ascii_case("Content-Length") {
            content_length = Some(
                value
                    .trim()
                    .parse::<usize>()
                    .context("Invalid Content-Length header")?,
            );
        }
    }

    let content_length = content_length.ok_or_else(|| anyhow!("Missing Content-Length header"))?;
    let mut body = vec![0u8; content_length];
    reader.read_exact(&mut body)?;
    serde_json::from_slice(&body).context("Failed to parse MCP JSON body")
}

fn write_message<W>(writer: &mut W, body: &Value) -> Result<()>
where
    W: Write,
{
    let encoded = serde_json::to_vec(body).context("Failed to encode MCP response")?;
    write!(writer, "Content-Length: {}\r\n\r\n", encoded.len())?;
    writer.write_all(&encoded)?;
    writer.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initialize_reports_capabilities() {
        let result = initialize_result(&json!({"protocolVersion": MCP_PROTOCOL_VERSION}));
        assert_eq!(
            result["protocolVersion"],
            Value::String(MCP_PROTOCOL_VERSION.to_string())
        );
        assert!(result["capabilities"]["tools"].is_object());
    }

    #[tokio::test]
    async fn unknown_tool_returns_error() {
        let state = McpState {
            default_target: "file:///tmp/sequins".to_string(),
        };
        let result = tools_call_result(
            &state,
            &json!({
                "name": "unknown",
                "arguments": {}
            }),
        )
        .await;
        assert!(result.is_err());
    }

    #[test]
    fn prompts_require_service_when_expected() {
        let result = prompts_get_result(&json!({
            "name": "investigate-service-errors",
            "arguments": {}
        }));
        assert!(result.is_err());
    }

    #[test]
    fn reads_and_writes_content_length_messages() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;
        let request = format!(
            "Content-Length: {}\r\n\r\n{}",
            body.len(),
            std::str::from_utf8(body).unwrap()
        );
        let mut reader = BufReader::new(request.as_bytes());
        let parsed = read_message(&mut reader).unwrap().unwrap();
        assert_eq!(parsed["method"], Value::String("tools/list".to_string()));

        let mut output = Vec::new();
        write_message(&mut output, &json!({"jsonrpc":"2.0","id":1,"result":{}})).unwrap();
        let text = String::from_utf8(output).unwrap();
        assert!(text.starts_with("Content-Length: "));
    }
}
