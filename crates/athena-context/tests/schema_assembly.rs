mod fixtures {
    pub mod schema_request;
}

use athena_context::AthenaContextEngine;
use athena_contract::{ContextEngine, WireProtocol};
use fixtures::schema_request;

#[test]
fn measured_requests_match_production_assembly_without_textual_schema_copies() {
    let engine = AthenaContextEngine::new();
    for protocol in [
        WireProtocol::OpenaiResponses,
        WireProtocol::AnthropicMessages,
        WireProtocol::OpenaiChatCompletions,
        WireProtocol::CliBridge,
    ] {
        for count in [2, 100] {
            let expected = schema_request::request(protocol, count);
            let mut tools = expected.tools.clone();
            tools.reverse(); // Input order must not affect the cached prefix.
            let assembled = engine.assemble_request(
                &expected.session_id,
                &expected.target,
                schema_request::INSTRUCTIONS,
                schema_request::REPO_MAP,
                tools,
                expected.turns.clone(),
                None,
            );
            assert_eq!(assembled, expected);
            let system = serde_json::to_string(&assembled.static_system_blocks).unwrap();
            assert!(!system.contains("required_scope_token"));
            assert_eq!(assembled.tools.len(), count);
        }
    }
}
