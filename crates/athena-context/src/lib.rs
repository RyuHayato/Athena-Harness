//! Per-model KV-cache-preserving context engine & `gpt-6.1-sol` Gearbox (`athena-context`).
//!
//! Exclusive write lease: **Agent 1**.
//! Keep `AthenaContextEngine` and `AthenaContextEngine::new()` intact so
//! `athena-app` links cleanly after parallel execution.

use std::sync::Arc;

use athena_contract::{
    ContentBlock, ContextEngine, ConversationTurn, ModelInvocationRequest, ModelTarget,
    ReasoningEffort, ServiceTier, TaskPhase, Tool, ToolSchema,
};

#[derive(Default)]
pub struct AthenaContextEngine;

impl AthenaContextEngine {
    pub fn new() -> Self {
        Self
    }
}

impl ContextEngine for AthenaContextEngine {
    fn select_gear(
        &self,
        base_target: &ModelTarget,
        phase: TaskPhase,
        _token_pressure: f32,
        retry_count: u32,
    ) -> ModelTarget {
        let mut target = base_target.clone();
        let (effort, tier) = match phase {
            TaskPhase::Index => (ReasoningEffort::Low, ServiceTier::Flex),
            TaskPhase::Plan => (ReasoningEffort::Xhigh, ServiceTier::Standard),
            TaskPhase::Implement => (ReasoningEffort::High, ServiceTier::Standard),
            TaskPhase::InteractiveEdit => (ReasoningEffort::Medium, ServiceTier::Ultrafast),
            TaskPhase::Verify => (ReasoningEffort::High, ServiceTier::Fast),
        };
        target.reasoning_effort = Some(if retry_count > 0 { effort.bump() } else { effort });
        target.service_tier = Some(tier);
        target
    }

    fn assemble_request(
        &self,
        session_id: &str,
        target: &ModelTarget,
        system_instructions: &str,
        repo_map: &str,
        tools: Vec<ToolSchema>,
        turns: Vec<ConversationTurn>,
        previous_response_id: Option<String>,
    ) -> ModelInvocationRequest {
        let mut static_system_blocks = vec![ContentBlock::Text {
            text: system_instructions.to_string(),
            cache_control: None,
        }];
        if !repo_map.is_empty() {
            static_system_blocks.push(ContentBlock::Text {
                text: repo_map.to_string(),
                cache_control: None,
            });
        }
        ModelInvocationRequest {
            session_id: session_id.to_string(),
            target: target.clone(),
            static_system_blocks,
            tools,
            turns,
            previous_response_id,
            store: false,
        }
    }

    fn model_context_tools(&self) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }
}
