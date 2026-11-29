//! Antigravity (`agy`) customization discovery (`AGENTS.md`, `GEMINI.md`, `SKILL.md`),
//! root `hooks.json` camelCase runner, hardened MCP client/server, ACP IDE server,
//! and verified skill synthesizer (`athena-protocols`).
//!
//! Exclusive write lease: **Agent 3**.
//! Keep `AthenaProtocolHub` and `AthenaProtocolHub::new()` intact so `athena-app` links cleanly.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CustomizationBundle, CustomizationProvider, HookInputCommon, LifecycleHookBridge,
    PreToolHookOutcome, StopHookOutcome, Tool,
};
use serde_json::Value;

#[derive(Default)]
pub struct AthenaProtocolHub;

impl AthenaProtocolHub {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl LifecycleHookBridge for AthenaProtocolHub {
    async fn on_session_start(&self, _common: &HookInputCommon) -> Result<Vec<String>, AthenaError> {
        Ok(Vec::new())
    }

    async fn on_pre_tool_use(
        &self,
        _common: &HookInputCommon,
        _call_id: &str,
        _tool_name: &str,
        _args: &Value,
        _step_idx: usize,
    ) -> Result<PreToolHookOutcome, AthenaError> {
        Ok(PreToolHookOutcome {
            decision: "allow".to_string(),
            reason: None,
            overwrite: None,
        })
    }

    async fn on_post_tool_use(
        &self,
        _common: &HookInputCommon,
        _call_id: &str,
        _tool_name: &str,
        _args: &Value,
        _step_idx: usize,
        _error: Option<&str>,
    ) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn on_stop(
        &self,
        _common: &HookInputCommon,
        _execution_num: usize,
        _termination_reason: &str,
        _continuation_active: bool,
        _fully_idle: bool,
    ) -> Result<StopHookOutcome, AthenaError> {
        Ok(StopHookOutcome {
            decision: "stop".to_string(),
            reason: None,
        })
    }
}

#[async_trait]
impl CustomizationProvider for AthenaProtocolHub {
    async fn load_customizations(&self, _cwd: &Path) -> Result<CustomizationBundle, AthenaError> {
        Ok(CustomizationBundle::default())
    }

    fn skill_tools(&self, _bundle: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }
}
