//! Session policy belongs to runtime, not a context cache or model gear.
use athena_context::{assembler, AthenaContextEngine, CacheTtlPolicy};
use athena_contract::{ContextEngine, ModelTarget, TaskPhase, WireProtocol};

#[test]
fn context_assembly_defaults_policy_without_inferring_research_from_session_or_target() {
    for protocol in [
        WireProtocol::OpenaiResponses,
        WireProtocol::AnthropicMessages,
        WireProtocol::OpenaiChatCompletions,
        WireProtocol::CliBridge,
    ] {
        let engine = AthenaContextEngine::new();
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.wire_protocol = protocol;
        for phase in [
            TaskPhase::Index,
            TaskPhase::Plan,
            TaskPhase::Implement,
            TaskPhase::Verify,
        ] {
            let geared = engine.select_gear(&target, phase, 0.0, 0);
            let mut request = engine.assemble_request(
                "research-named-session",
                &geared,
                "Inspect only",
                "",
                Vec::new(),
                Vec::new(),
                None,
            );
            assert!(!request.research_mode);
            // The immutable session owner stamps policy after assembly. A later
            // assembly cannot inherit it through the context engine's cache.
            request.research_mode = true;
            assert!(request.research_mode);
            assert!(
                !engine
                    .assemble_request(
                        "research-named-session",
                        &geared,
                        "Inspect only",
                        "",
                        Vec::new(),
                        Vec::new(),
                        None
                    )
                    .research_mode
            );
        }
        let policy = CacheTtlPolicy::default();
        let direct = assembler::assemble_request_with_cache_ttl(
            "direct",
            &target,
            "",
            "",
            Vec::new(),
            Vec::new(),
            None,
            policy.active_static_ttl,
            policy.turn_breakpoint_ttl,
        );
        assert!(!direct.research_mode);
    }
}
