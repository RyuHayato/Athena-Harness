//! Assembly keeps mutable history and model gears out of the cached prefix.

use athena_contract::{
    CacheControl, ContentBlock, ConversationTurn, ModelInvocationRequest, ModelTarget, ToolSchema,
    WireProtocol,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Adaptive cache TTL selection for static Anthropic prefix blocks.
///
/// Long autonomous coding loops hammer the same static prefix with only
/// short idle gaps, so `Ephemeral1h` writes amortize across many requests.
/// Sessions that idle beyond `idle_cadence_secs` between requests find a
/// cold prefix either way, so the cheaper `Ephemeral5m` write is selected.
/// Recent-turn breakpoints (repo maps and tagged turns) always use the
/// shorter `turn_breakpoint_ttl` because they churn with the transcript.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct CacheTtlPolicy {
    /// Idle gap (seconds) at or beyond which static prefixes are assumed cold.
    pub idle_cadence_secs: u64,
    /// Static system + tool-digest blocks while the session stays active.
    pub active_static_ttl: CacheControl,
    /// Static blocks after the session idled past the cadence.
    pub idle_static_ttl: CacheControl,
    /// Recent-churn breakpoints such as repo map blocks and recent turns.
    pub turn_breakpoint_ttl: CacheControl,
}

impl Default for CacheTtlPolicy {
    fn default() -> Self {
        Self {
            idle_cadence_secs: 600,
            active_static_ttl: CacheControl::Ephemeral1h,
            idle_static_ttl: CacheControl::Ephemeral5m,
            turn_breakpoint_ttl: CacheControl::Ephemeral5m,
        }
    }
}

impl CacheTtlPolicy {
    /// Select the static-block TTL from the observed inter-request idle gap.
    /// `None` (first request of a session) counts as active: a brand-new
    /// session is by definition in a working loop.
    pub fn static_ttl_for(&self, idle_gap_secs: Option<i64>) -> CacheControl {
        match idle_gap_secs {
            // Clock skew (negative gaps) stays on the active path.
            Some(secs) if secs >= 0 && secs as u64 >= self.idle_cadence_secs => {
                self.idle_static_ttl
            }
            _ => self.active_static_ttl,
        }
    }
}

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
    tools: Vec<ToolSchema>,
    turns: Vec<ConversationTurn>,
    previous_response_id: Option<String>,
) -> ModelInvocationRequest {
    // Legacy signature keeps the historical always-active 1h/5m shape.
    assemble_request_with_cache_ttl(
        session_id,
        target,
        system_instructions,
        repo_map,
        tools,
        turns,
        previous_response_id,
        CacheTtlPolicy::default().static_ttl_for(None),
        CacheTtlPolicy::default().turn_breakpoint_ttl,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn assemble_request_with_cache_ttl(
    session_id: &str,
    target: &ModelTarget,
    system_instructions: &str,
    repo_map: &str,
    mut tools: Vec<ToolSchema>,
    turns: Vec<ConversationTurn>,
    previous_response_id: Option<String>,
    static_ttl: CacheControl,
    turn_breakpoint_ttl: CacheControl,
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
    // An empty instruction payload must never emit an empty `system[0]` text
    // block: Anthropic rejects blank text content outright.
    let mut static_system_blocks = Vec::new();
    if !system_instructions.trim().is_empty() {
        static_system_blocks.push(ContentBlock::Text {
            text: system_instructions.to_owned(),
            // The digest breakpoint also caches all preceding instructions.
            // Reserve marker slots for tool definitions and a tagged turn.
            cache_control: None,
        });
    }
    static_system_blocks.push(ContentBlock::Text {
        text: format!("Core tool digest (deterministic JSON):\n{digest}"),
        cache_control: anthropic.then_some(static_ttl),
    });
    if !repo_map.is_empty() {
        static_system_blocks.push(ContentBlock::Text {
            text: repo_map.to_owned(),
            cache_control: anthropic.then_some(turn_breakpoint_ttl),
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
