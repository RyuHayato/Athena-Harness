//! Antigravity customization, lifecycle hooks, MCP/ACP/A2A protocols, the gateway
//! control plane with its embedded dashboard, benchmark suite plumbing, and verified skills.
pub mod a2a;
pub mod acp;
pub mod bench;
pub mod clarify;
pub mod cron;
pub mod customizations;
pub mod gateway;
pub mod hooks;
pub mod mcp;
pub mod paths;
mod skill_catalog;
pub mod skill_synth;

use std::{collections::HashMap, path::{Path, PathBuf}, sync::Arc};
use async_trait::async_trait;
use athena_contract::{AthenaError, CustomizationBundle, CustomizationProvider, HookInputCommon,
    LifecycleHookBridge, PreToolHookOutcome, StopHookOutcome, Tool};
use serde_json::{json, Value};
use hooks::{HookOutput, HookRunner};
use mcp::lazy::LazyMcpBridgeTool;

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
        let global = customizations::global_config_root();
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
