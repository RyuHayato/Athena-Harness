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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hostile_pressure_and_retry_counts_saturate_without_panicking() {
        let base = ModelTarget::gpt_6_1_sol_default();
        // NaN pressure never trips the extra bump; u32::MAX retries clamp to
        // the bounded bump loop.
        let geared = select_gear(&base, TaskPhase::Verify, f32::NAN, u32::MAX);
        assert_eq!(geared.reasoning_effort, Some(ReasoningEffort::Max));
        assert_eq!(geared.service_tier, Some(ServiceTier::Fast));
        let pressure_geared = select_gear(&base, TaskPhase::Verify, 0.9, 0);
        // Verify starts at High; one pressure bump lands on Xhigh.
        assert_eq!(pressure_geared.reasoning_effort, Some(ReasoningEffort::Xhigh));
        let pressured_plan = select_gear(&base, TaskPhase::Plan, 0.9, 0);
        assert_eq!(pressured_plan.reasoning_effort, Some(ReasoningEffort::Max));
        // Non-reasoning targets without a configured effort pass through.
        let mut plain = ModelTarget::gpt_6_1_sol_default();
        plain.wire_protocol = WireProtocol::OpenaiChatCompletions;
        plain.model_id = "glm-5.3-flash".into();
        plain.reasoning_effort = None;
        let passed = select_gear(&plain, TaskPhase::Plan, 0.1, 0);
        assert_eq!(passed.reasoning_effort, None);
        assert_eq!(passed.model_id, "glm-5.3-flash");
    }
}
