//! Antigravity customization, lifecycle hooks, MCP/ACP/A2A protocols, the gateway
//! control plane with its embedded dashboard, benchmark suite plumbing, and verified skills.
pub mod a2a;
pub mod acp;
pub mod bench;
pub mod cron;
pub mod customizations;
pub mod gateway;
pub mod hooks;
pub mod mcp;
pub mod skill_synth;

use std::{path::Path, sync::Arc};
use async_trait::async_trait;
use athena_contract::{AthenaError, CustomizationBundle, CustomizationProvider, HookInputCommon,
    LifecycleHookBridge, PreToolHookOutcome, StopHookOutcome, Tool};
use serde_json::{json, Value};
use hooks::{HookOutput, HookRunner};

#[derive(Default)]
pub struct AthenaProtocolHub;

impl AthenaProtocolHub {
    pub fn new() -> Self { Self }

    /// Invocation hooks are exposed separately because the shared lifecycle trait
    /// has no invocation callbacks. Embedders can call these around provider IO.
    pub async fn on_pre_invocation(&self, common: &HookInputCommon, invocation: Value, step_idx: usize) -> Result<Vec<HookOutput>, AthenaError> {
        HookRunner::discover(Path::new(&common.cwd))?.run("PreInvocation", common, hooks::invocation_payload(invocation, step_idx)).await
    }

    pub async fn on_post_invocation(&self, common: &HookInputCommon, invocation: Value, step_idx: usize) -> Result<Vec<HookOutput>, AthenaError> {
        HookRunner::discover(Path::new(&common.cwd))?.run("PostInvocation", common, hooks::invocation_payload(invocation, step_idx)).await
    }
}

#[async_trait]
impl LifecycleHookBridge for AthenaProtocolHub {
    async fn on_session_start(&self, common: &HookInputCommon) -> Result<Vec<String>, AthenaError> {
        let outputs = HookRunner::discover(Path::new(&common.cwd))?.run("SessionStart", common, json!({})).await?;
        Ok(outputs.into_iter().flat_map(|out| out.inject_steps).filter_map(|step| {
            step.as_str().map(str::to_owned).or_else(|| {
                step.pointer("/systemMessage/systemMessage")
                    .or_else(|| step.get("message"))
                    .or_else(|| step.get("text"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
        }).collect())
    }

    async fn on_pre_tool_use(&self, common: &HookInputCommon, call_id: &str, tool_name: &str, args: &Value, step_idx: usize) -> Result<PreToolHookOutcome, AthenaError> {
        let outputs = HookRunner::discover(Path::new(&common.cwd))?.run("PreToolUse", common, hooks::tool_payload(call_id, tool_name, args, step_idx)).await?;
        let mut outcome = PreToolHookOutcome { decision: "allow".into(), reason: None, overwrite: None };
        let rank = |d: &str| match d { "deny" => 3, "force_ask" => 2, "ask" => 1, _ => 0 };
        for output in outputs {
            if let Some(decision) = output.decision {
                if rank(&decision) >= rank(&outcome.decision) { outcome.decision = decision; outcome.reason = output.reason; }
            }
            if let Some(overwrite) = output.overwrite { outcome.overwrite.get_or_insert_with(Default::default).extend(overwrite); }
        }
        Ok(outcome)
    }

    async fn on_post_tool_use(&self, common: &HookInputCommon, call_id: &str, tool_name: &str, args: &Value, step_idx: usize, error: Option<&str>) -> Result<(), AthenaError> {
        let mut extra = hooks::tool_payload(call_id, tool_name, args, step_idx);
        extra["error"] = json!(error);
        HookRunner::discover(Path::new(&common.cwd))?.run("PostToolUse", common, extra).await?;
        Ok(())
    }

    async fn on_stop(&self, common: &HookInputCommon, execution_num: usize, termination_reason: &str, continuation_active: bool, fully_idle: bool) -> Result<StopHookOutcome, AthenaError> {
        let outputs = HookRunner::discover(Path::new(&common.cwd))?.run("Stop", common, json!({
            "executionNum":execution_num,"terminationReason":termination_reason,"continuationActive":continuation_active,"fullyIdle":fully_idle
        })).await?;
        let mut outcome = StopHookOutcome { decision: "stop".into(), reason: None };
        for output in outputs {
            if output.decision.as_deref() == Some("continue") { outcome.decision = "continue".into(); outcome.reason = output.reason; }
        }
        Ok(outcome)
    }
}

#[async_trait]
impl CustomizationProvider for AthenaProtocolHub {
    async fn load_customizations(&self, cwd: &Path) -> Result<CustomizationBundle, AthenaError> {
        let global = dirs::home_dir().map(|home| home.join(".gemini/config"));
        customizations::load(cwd, global.as_deref())
    }

    fn skill_tools(&self, bundle: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
        let mut tools = customizations::skill_tools(bundle);
        tools.push(Arc::new(skill_synth::SynthesizeSkill::new()));
        if !bundle.mcp_servers.is_empty() {
            tools.push(Arc::new(LazyMcpBridgeTool::new(bundle.mcp_servers.clone())));
        }
        tools
    }
}

struct LazyMcpBridgeTool {
    servers: std::collections::BTreeMap<String, athena_contract::McpServerSpec>,
    clients: tokio::sync::Mutex<std::collections::BTreeMap<String, mcp::client::McpClient>>,
}

impl LazyMcpBridgeTool {
    fn new(servers: std::collections::BTreeMap<String, athena_contract::McpServerSpec>) -> Self {
        Self {
            servers,
            clients: tokio::sync::Mutex::new(std::collections::BTreeMap::new()),
        }
    }
}

#[async_trait]
impl Tool for LazyMcpBridgeTool {
    fn schema(&self) -> athena_contract::ToolSchema {
        let server_names: Vec<String> = self.servers.keys().cloned().collect();
        athena_contract::ToolSchema {
            name: "mcp_call".into(),
            description: format!(
                "Lazily list or invoke tools on configured MCP servers ({})",
                server_names.join(", ")
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string", "description": "Configured MCP server name" },
                    "action": { "type": "string", "enum": ["list_tools", "call_tool"] },
                    "tool_name": { "type": "string", "description": "Required when action is call_tool" },
                    "arguments": { "type": "object", "description": "Arguments passed to call_tool" }
                },
                "required": ["server", "action"],
                "additionalProperties": false
            }),
            defer_loading: true,
            read_only: false,
        }
    }

    async fn execute(
        &self,
        args: Value,
        ctx: &athena_contract::ToolExecutionContext,
    ) -> Result<athena_contract::ToolOutput, AthenaError> {
        let server = args
            .get("server")
            .and_then(Value::as_str)
            .ok_or_else(|| AthenaError::Tool {
                tool: "mcp_call".into(),
                message: "missing string field `server`".into(),
            })?;
        let action = args
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| AthenaError::Tool {
                tool: "mcp_call".into(),
                message: "missing string field `action`".into(),
            })?;
        let spec = self.servers.get(server).ok_or_else(|| AthenaError::Tool {
            tool: "mcp_call".into(),
            message: format!("unknown MCP server `{server}`"),
        })?;
        let client = {
            let mut guard = self.clients.lock().await;
            if let Some(existing) = guard.get(server) {
                existing.clone()
            } else {
                let connected = mcp::client::McpClient::connect(spec, &ctx.cwd).await?;
                guard.insert(server.to_owned(), connected.clone());
                connected
            }
        };
        match action {
            "list_tools" => {
                let discovered = client.tools().await?;
                let schemas: Vec<_> = discovered.into_iter().map(|t| t.schema()).collect();
                Ok(athena_contract::ToolOutput {
                    output: serde_json::to_string(&schemas)?,
                    is_error: false,
                    metadata: Default::default(),
                })
            }
            "call_tool" => {
                let tool_name = args
                    .get("tool_name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| AthenaError::Tool {
                        tool: "mcp_call".into(),
                        message: "missing `tool_name` for call_tool".into(),
                    })?;
                let call_args = args.get("arguments").cloned().unwrap_or_else(|| json!({}));
                let result = client
                    .request("tools/call", json!({ "name": tool_name, "arguments": call_args }))
                    .await?;
                Ok(athena_contract::ToolOutput {
                    output: serde_json::to_string(&result)?,
                    is_error: result["isError"].as_bool().unwrap_or(false),
                    metadata: Default::default(),
                })
            }
            other => Err(AthenaError::Tool {
                tool: "mcp_call".into(),
                message: format!("unsupported action `{other}`"),
            }),
        }
    }
}
