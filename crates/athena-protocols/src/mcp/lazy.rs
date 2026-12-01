//! Model-facing discovery is selective even though standard MCP tools/list
//! necessarily transfers the upstream catalog's schemas to this client.
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalRequest, AthenaError, McpServerSpec, SandboxMode, Tool,
    ToolExecutionContext, ToolOutput, ToolSchema,
};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use super::client::McpClient;

type ConnectionKey = (String, PathBuf, String);

#[derive(Default)]
struct CachedConnection {
    client: Option<McpClient>,
    schemas: Option<Vec<ToolSchema>>,
}

pub(crate) struct LazyMcpBridgeTool {
    servers: BTreeMap<String, McpServerSpec>,
    clients: Mutex<BTreeMap<ConnectionKey, Arc<Mutex<CachedConnection>>>>,
}

fn error(message: impl Into<String>) -> AthenaError {
    AthenaError::Tool { tool: "mcp_call".into(), message: message.into() }
}

fn output(value: Value) -> Result<ToolOutput, AthenaError> {
    Ok(ToolOutput {
        output: serde_json::to_string(&value)?,
        is_error: false,
        metadata: BTreeMap::new(),
    })
}

impl LazyMcpBridgeTool {
    pub(crate) fn new(servers: BTreeMap<String, McpServerSpec>) -> Self {
        Self { servers, clients: Mutex::new(BTreeMap::new()) }
    }

    async fn approve(
        ctx: &ToolExecutionContext,
        summary: String,
        command_or_path: String,
    ) -> Result<(), AthenaError> {
        if ctx.sandbox_mode != SandboxMode::Restricted { return Ok(()); }
        let decision = ctx.approval_gate.request_approval(ApprovalRequest {
            id: uuid::Uuid::new_v4().to_string(),
            session_id: ctx.session_id.clone(),
            tool_name: "mcp_call".into(),
            summary,
            command_or_path,
            prefix_rule_candidate: None,
            created_at: chrono::Utc::now(),
        }).await?;
        match decision {
            ApprovalDecision::Deny { .. } => Err(error("MCP operation was denied by the session's approval gate")),
            _ => Ok(()),
        }
    }

    async fn connection(
        &self,
        server: &str,
        spec: &McpServerSpec,
        ctx: &ToolExecutionContext,
    ) -> Result<Arc<Mutex<CachedConnection>>, AthenaError> {
        // Neither launch approval nor a transport established by another
        // session/workspace is authority for this one. The per-entry mutex also
        // prevents concurrent first discovery from launching duplicate servers.
        let cwd = std::fs::canonicalize(&ctx.cwd).unwrap_or_else(|_| ctx.cwd.clone());
        let key = (ctx.session_id.clone(), cwd, server.to_owned());
        let entry = self.clients.lock().await.entry(key).or_default().clone();
        let mut connection = entry.lock().await;
        if connection.client.is_none() {
            if let McpServerSpec::Stdio { command, args, .. } = spec {
                Self::approve(
                    ctx,
                    format!("Launch workspace MCP server {server}"),
                    std::iter::once(command.as_str()).chain(args.iter().map(String::as_str))
                        .collect::<Vec<_>>().join(" "),
                ).await?;
            }
            connection.client = Some(McpClient::connect(spec, &ctx.cwd).await?);
        }
        drop(connection);
        Ok(entry)
    }

    async fn schemas(entry: &Arc<Mutex<CachedConnection>>) -> Result<Vec<ToolSchema>, AthenaError> {
        let mut connection = entry.lock().await;
        if connection.schemas.is_none() {
            let client = connection.client.as_ref().expect("connected MCP entry");
            let mut schemas: Vec<_> = client.tools().await?.into_iter().map(|tool| tool.schema()).collect();
            schemas.sort_by(|left, right| left.name.cmp(&right.name));
            connection.schemas = Some(schemas);
        }
        Ok(connection.schemas.as_ref().expect("loaded MCP catalog").clone())
    }
}

#[async_trait]
impl Tool for LazyMcpBridgeTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "mcp_call".into(),
            description: format!(
                "Find and invoke MCP tools on servers ({}). Use search_tools for names/descriptions, get_tool_schema for one selected schema, then call_tool. list_tools retains the full-schema legacy path.",
                self.servers.keys().cloned().collect::<Vec<_>>().join(", ")
            ),
            input_schema: json!({
                "type":"object",
                "properties":{
                    "server":{"type":"string","description":"Configured MCP server name"},
                    "action":{"type":"string","enum":["search_tools","get_tool_schema","list_tools","call_tool"]},
                    "query":{"type":"string","maxLength":1024,"description":"Case-insensitive name/description search; empty matches all"},
                    "offset":{"type":"integer","minimum":0},
                    "limit":{"type":"integer","minimum":1,"maximum":50,"default":20},
                    "tool_name":{"type":"string","description":"Exact remote name for get_tool_schema or call_tool"},
                    "arguments":{"type":"object","description":"Arguments passed to call_tool"}
                },
                "required":["server","action"],"additionalProperties":false
            }),
            // The discovery entry point must be present in the initial request.
            defer_loading: false,
            read_only: false,
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        let server = args.get("server").and_then(Value::as_str).ok_or_else(|| error("missing string field server"))?;
        let action = args.get("action").and_then(Value::as_str).ok_or_else(|| error("missing string field action"))?;
        if !matches!(action, "search_tools" | "get_tool_schema" | "list_tools" | "call_tool") {
            return Err(error(format!("unsupported action {action}")));
        }
        let spec = self.servers.get(server).ok_or_else(|| error(format!("unknown MCP server {server}")))?;
        let tool_name = if matches!(action, "get_tool_schema" | "call_tool") {
            Some(args.get("tool_name").and_then(Value::as_str).filter(|name| !name.is_empty())
                .ok_or_else(|| error(format!("missing tool_name for {action}")))?)
        } else { None };
        let call_args = args.get("arguments").cloned().unwrap_or_else(|| json!({}));
        if action == "call_tool" {
            if !call_args.is_object() { return Err(error("arguments must be an object")); }
            // Always check the current session before any connection or call,
            // including cached HTTP clients and previously approved stdio ones.
            Self::approve(
                ctx,
                format!("Invoke MCP tool {server}::{} with {call_args}", tool_name.unwrap()),
                format!("mcp:{server}:{} {call_args}", tool_name.unwrap()),
            ).await?;
        }
        let (query, offset, limit) = if action == "search_tools" {
            let query = args.get("query").map_or(Ok(""), |value| value.as_str().ok_or_else(|| error("query must be a string")))?;
            if query.chars().count() > 1024 { return Err(error("query exceeds 1024 characters")); }
            let unsigned = |field: &str, default: u64| -> Result<u64, AthenaError> {
                args.get(field).map_or(Ok(default), |value| value.as_u64().ok_or_else(|| error(format!("{field} must be an unsigned integer"))))
            };
            let offset = unsigned("offset", 0)?;
            let limit = unsigned("limit", 20)?;
            if !(1..=50).contains(&limit) { return Err(error("limit must be between 1 and 50")); }
            (query.to_lowercase(), usize::try_from(offset).unwrap_or(usize::MAX), limit as usize)
        } else { (String::new(), 0, 0) };
        let entry = self.connection(server, spec, ctx).await?;
        match action {
            "search_tools" => {
                let schemas = Self::schemas(&entry).await?;
                let matches: Vec<_> = schemas.iter().filter(|schema| {
                    schema.name.to_lowercase().contains(&query) || schema.description.to_lowercase().contains(&query)
                }).collect();
                let tools: Vec<_> = matches.iter().skip(offset).take(limit).map(|schema| json!({
                    "name":schema.name,
                    "description":schema.description.chars().take(512).collect::<String>()
                })).collect();
                let end = offset.saturating_add(tools.len());
                output(json!({"server":server,"total":matches.len(),"tools":tools,
                    "next_offset":if end < matches.len() { Some(end) } else { None }}))
            }
            "get_tool_schema" => {
                let schemas = Self::schemas(&entry).await?;
                let schema = schemas.iter().find(|schema| Some(schema.name.as_str()) == tool_name)
                    .ok_or_else(|| error(format!("unknown MCP tool {}", tool_name.unwrap())))?;
                output(serde_json::to_value(schema)?)
            }
            "list_tools" => output(serde_json::to_value(Self::schemas(&entry).await?)?),
            "call_tool" => {
                let client = entry.lock().await.client.clone().expect("connected MCP entry");
                let result = client.request("tools/call", json!({"name":tool_name.unwrap(),"arguments":call_args})).await?;
                let mut result_output = output(result.clone())?;
                result_output.is_error = result["isError"].as_bool().unwrap_or(false);
                Ok(result_output)
            }
            _ => unreachable!("action validated before connection"),
        }
    }
}
