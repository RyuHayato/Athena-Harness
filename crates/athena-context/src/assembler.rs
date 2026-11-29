//! Assembly keeps mutable history and model gears out of the cached prefix.

use athena_contract::{
    CacheControl, ContentBlock, ConversationTurn, ModelInvocationRequest, ModelTarget, ToolSchema,
    WireProtocol,
};
use sha2::{Digest, Sha256};

/// Hash the static prompt and tool schemas, not mutable history or gear settings.
/// Callers can compare this digest while appending turns or changing effort.
pub fn prefix_fingerprint(req: &ModelInvocationRequest) -> String {
    let bytes = serde_json::to_vec(&(&req.static_system_blocks, &req.tools))
        .expect("contract prefix types always serialize to JSON");
    hex::encode(Sha256::digest(bytes))
}

#[allow(clippy::too_many_arguments)]
pub fn assemble_request(
    session_id: &str,
    target: &ModelTarget,
    system_instructions: &str,
    repo_map: &str,
    mut tools: Vec<ToolSchema>,
    turns: Vec<ConversationTurn>,
    previous_response_id: Option<String>,
) -> ModelInvocationRequest {
    tools.sort_by_cached_key(|tool| {
        (
            tool.name.clone(),
            serde_json::to_string(tool).expect("tool schemas serialize to JSON"),
        )
    });
    let core_tools: Vec<_> = tools
        .iter()
        .filter(|tool| !(target.supports_deferred_tools && tool.defer_loading))
        .collect();
    let digest = serde_json::to_string(&core_tools).expect("tool schemas serialize to JSON");
    let anthropic = target.wire_protocol == WireProtocol::AnthropicMessages;
    let mut static_system_blocks = vec![
        ContentBlock::Text {
            text: system_instructions.to_owned(),
            // The digest breakpoint also caches all preceding instructions.
            // Reserve marker slots for tool definitions and a tagged turn.
            cache_control: None,
        },
        ContentBlock::Text {
            text: format!("Core tool digest (deterministic JSON):\n{digest}"),
            cache_control: anthropic.then_some(CacheControl::Ephemeral1h),
        },
    ];
    if !repo_map.is_empty() {
        static_system_blocks.push(ContentBlock::Text {
            text: repo_map.to_owned(),
            cache_control: anthropic.then_some(CacheControl::Ephemeral5m),
        });
    }
    ModelInvocationRequest {
        session_id: session_id.to_owned(),
        target: target.clone(),
        static_system_blocks,
        tools,
        turns,
        previous_response_id,
        store: false,
    }
}
