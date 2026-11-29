//! Phase-specific gears for targets that explicitly support reasoning.

use athena_contract::{ModelTarget, ReasoningEffort, ServiceTier, TaskPhase, WireProtocol};

pub fn select_gear(
    base_target: &ModelTarget,
    phase: TaskPhase,
    token_pressure: f32,
    retry_count: u32,
) -> ModelTarget {
    // A model id alone must not enable OpenAI fields on an unrelated protocol.
    let is_workhorse = base_target.wire_protocol == WireProtocol::OpenaiResponses
        && base_target.model_id.starts_with("gpt-6");
    if !is_workhorse && base_target.reasoning_effort.is_none() {
        return base_target.clone();
    }
    let mut target = base_target.clone();
    let (mut effort, tier) = match phase {
        TaskPhase::Index => (ReasoningEffort::Low, ServiceTier::Flex),
        TaskPhase::Plan => (ReasoningEffort::Xhigh, ServiceTier::Standard),
        TaskPhase::Implement => (ReasoningEffort::High, ServiceTier::Standard),
        TaskPhase::InteractiveEdit => (ReasoningEffort::Medium, ServiceTier::Ultrafast),
        TaskPhase::Verify => (ReasoningEffort::High, ServiceTier::Fast),
    };
    // Saturation bounds the loop even for a hostile retry_count.
    for _ in 0..retry_count.min(4) {
        effort = effort.bump();
    }
    if token_pressure > 0.75 {
        effort = effort.bump();
    }
    target.reasoning_effort = Some(effort);
    // OpenAI service-tier names are only meaningful on OpenAI protocols.
    if matches!(
        target.wire_protocol,
        WireProtocol::OpenaiResponses | WireProtocol::OpenaiChatCompletions
    ) {
        target.service_tier = Some(tier);
    }
    target
}
