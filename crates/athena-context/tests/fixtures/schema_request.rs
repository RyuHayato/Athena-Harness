//! Shared inputs and expected assembly used by the context test and the real
//! provider HTTP capture test. No live provider or API credential is involved.
use athena_contract::{
    CacheControl, ContentBlock, ConversationTurn, ModelInvocationRequest, ModelTarget, ToolSchema,
    TurnRole, WireProtocol,
};
use serde_json::json;

pub const INSTRUCTIONS: &str =
    "Project rules: inspect before editing; report observed check outcomes.";
pub const REPO_MAP: &str = "src/lib.rs: public fn inspect_target(path: &str)";

pub fn request(protocol: WireProtocol, count: usize) -> ModelInvocationRequest {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.wire_protocol = protocol;
    target.model_id = "fixture-model".into();
    target.reasoning_effort = None;
    target.service_tier = None;
    target.max_output_tokens = 256;
    target.supports_deferred_tools = false;
    let anthropic = protocol == WireProtocol::AnthropicMessages;
    ModelInvocationRequest {
        research_mode: false,
        session_id: "schema-measurement".into(),
        target,
        static_system_blocks: vec![
            ContentBlock::Text {
                text: INSTRUCTIONS.into(),
                cache_control: anthropic.then_some(CacheControl::Ephemeral1h),
            },
            ContentBlock::Text {
                text: REPO_MAP.into(),
                cache_control: anthropic.then_some(CacheControl::Ephemeral5m),
            },
        ],
        tools: (0..count)
            .map(|index| ToolSchema {
                name: format!("inspect_{index:03}"),
                description: "Inspect a named UTF-8 target using the required scoped options."
                    .into(),
                input_schema: json!({
                    "type":"object",
                    "properties": {
                        "target":{"type":"string","description":"Exact target path (雪)."},
                        "options":{"type":"object","properties":{
                            "required_scope_token":{"type":"string","enum":["workspace_only"]}
                        },"required":["required_scope_token"],"additionalProperties":false}
                    },
                    "required":["target","options"],
                    "additionalProperties":false
                }),
                defer_loading: false,
                read_only: true,
            })
            .collect(),
        turns: vec![ConversationTurn {
            id: "user-1".into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: "Find the target and return its location.".into(),
                cache_control: None,
            }],
            created_at: "2026-11-30T00:00:00Z".parse().unwrap(),
            pinned: false,
            folded_into_turn_id: None,
        }],
        previous_response_id: None,
        store: false,
    }
}

/// The pre-change assembler serialized every core schema in a system block.
/// Replay that exact shape through the current transport to isolate this one
/// assembly change from all provider-specific framing.
#[allow(dead_code)]
pub fn before(mut request: ModelInvocationRequest) -> ModelInvocationRequest {
    let anthropic = request.target.wire_protocol == WireProtocol::AnthropicMessages;
    if let ContentBlock::Text { cache_control, .. } = &mut request.static_system_blocks[0] {
        *cache_control = None;
    }
    request.static_system_blocks.insert(
        1,
        ContentBlock::Text {
            text: format!(
                "Core tool digest (deterministic JSON):\n{}",
                serde_json::to_string(&request.tools).unwrap()
            ),
            cache_control: anthropic.then_some(CacheControl::Ephemeral1h),
        },
    );
    request
}
