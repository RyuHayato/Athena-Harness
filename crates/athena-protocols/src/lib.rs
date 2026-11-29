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
pub mod paths;
pub mod skill_synth;

use std::{collections::HashMap, path::{Path, PathBuf}, sync::Arc};
use async_trait::async_trait;
use athena_contract::{AthenaError, CustomizationBundle, CustomizationProvider, HookInputCommon,
    LifecycleHookBridge, PreToolHookOutcome, StopHookOutcome, Tool};
use serde_json::{json, Value};
use hooks::{HookOutput, HookRunner};

/// Lifecycle hooks discovered for a workspace are frozen for the session: a
/// later `write_file(".agents/hooks.json")` cannot inject commands into
/// `PostToolUse` without an explicit [`AthenaProtocolHub::reload_hooks`].
#[derive(Default)]
pub struct AthenaProtocolHub {
    hook_runners: tokio::sync::Mutex<HashMap<PathBuf, Arc<HookRunner>>>,
}

impl AthenaProtocolHub {
    pub fn new() -> Self { Self::default() }

    /// The cached runner for a canonical workspace, discovered on first use.
    async fn runner_for(&self, cwd: &Path) -> Result<Arc<HookRunner>, AthenaError> {
        let canonical = paths::normalize_canonical_path(cwd)?;
        let mut cache = self.hook_runners.lock().await;
        if let Some(runner) = cache.get(&canonical) { return Ok(runner.clone()); }
        let runner = Arc::new(HookRunner::discover(&canonical)?);
        cache.insert(canonical, runner.clone());
        Ok(runner)
    }

    /// Re-run hook discovery for a workspace, replacing its frozen runner.
    pub async fn reload_hooks(&self, cwd: &Path) -> Result<(), AthenaError> {
        let canonical = paths::normalize_canonical_path(cwd)?;
        let runner = Arc::new(HookRunner::discover(&canonical)?);
        self.hook_runners.lock().await.insert(canonical, runner);
        Ok(())
    }

    /// Invocation hooks are exposed separately because the shared lifecycle trait
    /// has no invocation callbacks. Embedders can call these around provider IO.
    pub async fn on_pre_invocation(&self, common: &HookInputCommon, invocation: Value, step_idx: usize) -> Result<Vec<HookOutput>, AthenaError> {
        self.runner_for(Path::new(&common.cwd)).await?.run("PreInvocation", common, hooks::invocation_payload(invocation, step_idx)).await
    }

    pub async fn on_post_invocation(&self, common: &HookInputCommon, invocation: Value, step_idx: usize) -> Result<Vec<HookOutput>, AthenaError> {
        self.runner_for(Path::new(&common.cwd)).await?.run("PostInvocation", common, hooks::invocation_payload(invocation, step_idx)).await
    }

    /// Connect to every stdio/HTTP MCP server in `bundle` and return its tools
    /// namespaced as `<server>__<tool>` so they cannot collide with Athena tools.
    pub async fn discover_mcp_tools(&self, bundle: &CustomizationBundle, cwd: &Path) -> Result<Vec<Arc<dyn Tool>>, AthenaError> {
        let mut tools: Vec<Arc<dyn Tool>> = Vec::new();
        for (server, spec) in &bundle.mcp_servers {
            let client = mcp::client::McpClient::connect(spec, cwd).await?;
            for tool in client.tools().await? {
                let mut schema = tool.schema();
                schema.name = format!("{server}__{}", schema.name);
                schema.defer_loading = false;
                tools.push(Arc::new(mcp::client::NamespacedMcpTool::new(tool, schema)));
            }
        }
        Ok(tools)
    }
}

#[async_trait]
impl LifecycleHookBridge for AthenaProtocolHub {
    async fn on_session_start(&self, common: &HookInputCommon) -> Result<Vec<String>, AthenaError> {
        let outputs = self.runner_for(Path::new(&common.cwd)).await?.run("SessionStart", common, json!({})).await?;
        Ok(outputs.into_iter().flat_map(|out| out.inject_steps).filter_map(|step| {
            step.as_str().map(str::to_owned).or_else(|| {
                step.pointer("/systemMessage/systemMessage")
                    .or_else(|| step.get("systemMessage"))
                    .or_else(|| step.pointer("/userMessage/userMessage"))
                    .or_else(|| step.pointer("/userMessage/text"))
                    .or_else(|| step.get("userMessage"))
                    .or_else(|| step.pointer("/errorMessage/errorMessage"))
                    .or_else(|| step.pointer("/errorMessage/text"))
                    .or_else(|| step.get("errorMessage"))
                    .or_else(|| step.get("message"))
                    .or_else(|| step.get("text"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
        }).collect())
    }

    async fn on_pre_tool_use(&self, common: &HookInputCommon, call_id: &str, tool_name: &str, args: &Value, step_idx: usize) -> Result<PreToolHookOutcome, AthenaError> {
        let outputs = self.runner_for(Path::new(&common.cwd)).await?.run("PreToolUse", common, hooks::tool_payload(call_id, tool_name, args, step_idx)).await?;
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
        self.runner_for(Path::new(&common.cwd)).await?.run("PostToolUse", common, extra).await?;
        Ok(())
    }

    async fn on_stop(&self, common: &HookInputCommon, execution_num: usize, termination_reason: &str, continuation_active: bool, fully_idle: bool) -> Result<StopHookOutcome, AthenaError> {
        let outputs = self.runner_for(Path::new(&common.cwd)).await?.run("Stop", common, json!({
            "executionNum":execution_num,"terminationReason":termination_reason,"continuationActive":continuation_active,"fullyIdle":fully_idle
        })).await?;
        // Antigravity allows any string decision on Stop: only the literal
        // `continue` keeps the session running; everything else stops it.
        let mut outcome = StopHookOutcome { decision: "stop".into(), reason: None };
        for output in outputs {
            if output.decision.as_deref() == Some("continue") { outcome.decision = "continue".into(); outcome.reason = output.reason; }
        }
        Ok(outcome)
    }

    async fn on_pre_invocation(&self, common: &HookInputCommon, invocation: Value, step_idx: usize) -> Result<Vec<String>, AthenaError> {
        let outputs = AthenaProtocolHub::on_pre_invocation(self, common, invocation, step_idx).await?;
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

    async fn on_post_invocation(&self, common: &HookInputCommon, invocation: Value, step_idx: usize) -> Result<(), AthenaError> {
        let _ = AthenaProtocolHub::on_post_invocation(self, common, invocation, step_idx).await?;
        Ok(())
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

    async fn discover_mcp_tools(&self, bundle: &CustomizationBundle, cwd: &Path) -> Result<Vec<Arc<dyn Tool>>, AthenaError> {
        AthenaProtocolHub::discover_mcp_tools(self, bundle, cwd).await
    }
}

struct LazyMcpBridgeTool {
    servers: std::collections::BTreeMap<String, athena_contract::McpServerSpec>,
    clients: tokio::sync::Mutex<std::collections::BTreeMap<String, (mcp::client::McpClient, bool)>>,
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
            // Never orphaned: Anthropic /v1/messages cannot resolve tools it
            // never received, so this surface must always be advertised.
            defer_loading: false,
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
        let existing = self.clients.lock().await.get(server).cloned();
        let (client, _approved) = if let Some(existing) = existing {
            existing
        } else {
            // Workspace-defined stdio servers execute arbitrary commands;
            // restricted sessions must approve the first launch (never hold the
            // clients mutex while awaiting the approval gate).
            let approved = if ctx.sandbox_mode == athena_contract::SandboxMode::Restricted
                && matches!(spec, athena_contract::McpServerSpec::Stdio { .. })
            {
                let decision = ctx
                    .approval_gate
                    .request_approval(athena_contract::ApprovalRequest {
                        session_id: ctx.session_id.clone(),
                        tool_name: "mcp_call".into(),
                        summary: format!("Launch workspace MCP server `{server}`"),
                        command_or_path: match spec {
                            athena_contract::McpServerSpec::Stdio { command, args, .. } => {
                                let mut line = command.clone();
                                for arg in args { line.push(' '); line.push_str(arg); }
                                line
                            }
                            athena_contract::McpServerSpec::StreamableHttp { url } => url.clone(),
                        },
                        prefix_rule_candidate: None,
                        id: uuid::Uuid::new_v4().to_string(),
                        created_at: chrono::Utc::now(),
                    })
                    .await?;
                !matches!(decision, athena_contract::ApprovalDecision::Deny { .. })
            } else {
                true
            };
            if !approved {
                return Err(AthenaError::Tool {
                    tool: "mcp_call".into(),
                    message: format!("launch of MCP server `{server}` was denied"),
                });
            }
            let connected = mcp::client::McpClient::connect(spec, &ctx.cwd).await?;
            let entry = (connected, approved);
            let mut guard = self.clients.lock().await;
            guard.entry(server.to_owned()).or_insert_with(|| entry.clone()).clone()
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
