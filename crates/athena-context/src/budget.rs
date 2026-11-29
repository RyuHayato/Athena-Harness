//! Deterministic, tokenizer-independent prompt budget estimates.
//!
//! This intentionally estimates tokens rather than claiming tokenizer parity:
//! ASCII word runs are grouped in fours, while punctuation and non-ASCII scalar
//! values count individually. Recognized image and attachment text markers add
//! fixed conservative overhead because the contract has no native asset block.
//! The same input always produces the same result.

use athena_contract::{
    ContentBlock, ConversationTurn, ModelInvocationRequest, ToolSchema, TurnRole,
};
use serde::{Deserialize, Serialize};

/// Conservative fixed reserve per visible image/attachment marker. This is not
/// a claim about image-resolution or provider-specific multimodal tokenization.
pub const ASSET_MARKER_OVERHEAD_TOKENS: usize = 256;

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BudgetPolicy {
    /// Override the target's output-token reserve; absent uses its configured cap.
    pub output_reserve_tokens: Option<usize>,
    /// Additional input headroom reserved for provider-side framing and drift.
    pub safety_margin_tokens: usize,
    /// Cumulative session cost guardrail in USD; None leaves cost unlimited.
    pub max_session_cost_usd: Option<f64>,
    /// Cumulative input-plus-output token guardrail; None leaves tokens unlimited.
    pub max_session_tokens: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BudgetEstimate {
    pub estimated_input_tokens: usize,
    pub context_window_tokens: usize,
    pub output_reserve_tokens: usize,
    pub safety_margin_tokens: usize,
    pub available_input_tokens: usize,
    pub remaining_input_tokens: usize,
    pub overflow_input_tokens: usize,
    pub token_pressure: f32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnBudget {
    pub turn_id: String,
    pub role: TurnRole,
    pub estimated_tokens: usize,
    pub pinned: bool,
    pub folded_into_turn_id: Option<String>,
}

pub fn estimate_text_tokens(text: &str) -> usize {
    let mut tokens = 0usize;
    let mut ascii_word = 0usize;
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            ascii_word = ascii_word.saturating_add(1);
            continue;
        }
        tokens = tokens.saturating_add(ascii_word.saturating_add(3) / 4);
        ascii_word = 0;
        if ch.is_ascii_whitespace() {
            if ch == '\n' || ch == '\r' {
                tokens = tokens.saturating_add(1);
            }
        } else {
            // A Unicode scalar remains one conservative unit rather than being
            // split at a UTF-8 byte boundary.
            tokens = tokens.saturating_add(1);
        }
    }
    tokens
        .saturating_add(ascii_word.saturating_add(3) / 4)
        .saturating_add(asset_marker_overhead(text))
}

fn asset_marker_overhead(text: &str) -> usize {
    let lower = text.to_ascii_lowercase();
    // Count explicit markers, not the ordinary words "image"/"attachment".
    // Multiple representations in one block conservatively reserve per marker.
    [
        "![",
        "<image",
        "[image",
        "<attachment",
        "[attachment",
        "attachment://",
        "data:image/",
    ]
    .iter()
    .fold(0usize, |sum, marker| {
        sum.saturating_add(
            lower
                .match_indices(*marker)
                .count()
                .saturating_mul(ASSET_MARKER_OVERHEAD_TOKENS),
        )
    })
}

pub fn estimate_block_tokens(block: &ContentBlock) -> usize {
    let content = match block {
        ContentBlock::Text { text, .. } => estimate_text_tokens(text),
        ContentBlock::Thinking { text, signature } => estimate_text_tokens(text)
            .saturating_add(signature.as_deref().map_or(0, estimate_text_tokens)),
        ContentBlock::EncryptedReasoning { encrypted_content } => {
            estimate_text_tokens(encrypted_content)
        }
        ContentBlock::Compaction { payload, signature } => estimate_text_tokens(payload)
            .saturating_add(signature.as_deref().map_or(0, estimate_text_tokens)),
        ContentBlock::ToolUse { id, name, args } => estimate_text_tokens(id)
            .saturating_add(estimate_text_tokens(name))
            .saturating_add(estimate_text_tokens(&args.to_string())),
        ContentBlock::ToolResult {
            tool_call_id,
            tool_name,
            content,
            ..
        } => estimate_text_tokens(tool_call_id)
            .saturating_add(estimate_text_tokens(tool_name))
            .saturating_add(estimate_text_tokens(content)),
    };
    content.saturating_add(3)
}

pub fn estimate_turn_tokens(turn: &ConversationTurn) -> usize {
    turn.blocks.iter().fold(4usize, |sum, block| {
        sum.saturating_add(estimate_block_tokens(block))
    })
}

fn estimate_tool_tokens(tool: &ToolSchema) -> usize {
    estimate_text_tokens(&tool.name)
        .saturating_add(estimate_text_tokens(&tool.description))
        .saturating_add(estimate_text_tokens(&tool.input_schema.to_string()))
        .saturating_add(8)
}

pub fn estimate_request_tokens(req: &ModelInvocationRequest) -> usize {
    let static_tokens = req.static_system_blocks.iter().fold(0usize, |sum, block| {
        sum.saturating_add(estimate_block_tokens(block))
    });
    let tool_tokens = req
        .tools
        .iter()
        .filter(|tool| !(req.target.supports_deferred_tools && tool.defer_loading))
        .fold(0usize, |sum, tool| {
            sum.saturating_add(estimate_tool_tokens(tool))
        });
    req.turns
        .iter()
        .fold(static_tokens.saturating_add(tool_tokens), |sum, turn| {
            sum.saturating_add(estimate_turn_tokens(turn))
        })
}

pub fn estimate_budget(req: &ModelInvocationRequest, policy: BudgetPolicy) -> BudgetEstimate {
    let context_window_tokens = req.target.max_context_tokens;
    let output_reserve_tokens = policy
        .output_reserve_tokens
        .unwrap_or(req.target.max_output_tokens);
    let available_input_tokens = context_window_tokens
        .saturating_sub(output_reserve_tokens)
        .saturating_sub(policy.safety_margin_tokens);
    let estimated_input_tokens = estimate_request_tokens(req);
    let remaining_input_tokens = available_input_tokens.saturating_sub(estimated_input_tokens);
    let overflow_input_tokens = estimated_input_tokens.saturating_sub(available_input_tokens);
    let token_pressure = if available_input_tokens == 0 {
        if estimated_input_tokens > 0 {
            1.0
        } else {
            0.0
        }
    } else {
        (estimated_input_tokens as f64 / available_input_tokens as f64).min(1.0) as f32
    };
    BudgetEstimate {
        estimated_input_tokens,
        context_window_tokens,
        output_reserve_tokens,
        safety_margin_tokens: policy.safety_margin_tokens,
        available_input_tokens,
        remaining_input_tokens,
        overflow_input_tokens,
        token_pressure,
    }
}

pub fn pressure_with_input_override(
    req: &ModelInvocationRequest,
    policy: BudgetPolicy,
    estimated_input_tokens: usize,
) -> f32 {
    let estimate = estimate_budget(req, policy);
    if estimate.available_input_tokens == 0 {
        if estimated_input_tokens > 0 {
            1.0
        } else {
            0.0
        }
    } else {
        (estimated_input_tokens as f64 / estimate.available_input_tokens as f64).min(1.0) as f32
    }
}

/// Evaluate cumulative session usage against a `BudgetPolicy`. Returns the
/// complete `session budget exceeded: ...` message when either cap is
/// exceeded, or `None` while the session remains within budget. Non-finite
/// or negative cost caps are treated as unconfigured.
pub fn budget_violation(
    policy: &BudgetPolicy,
    session_tokens: u64,
    session_cost_usd: f64,
) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    let max_cost = policy
        .max_session_cost_usd
        .filter(|limit| limit.is_finite() && *limit >= 0.0);
    if max_cost.is_some_and(|limit| session_cost_usd > limit) {
        parts.push(format!(
            "cumulative cost ${:.6} exceeds cap ${:.6}",
            session_cost_usd,
            max_cost.expect("cost cap checked above")
        ));
    }
    if let Some(limit) = policy.max_session_tokens {
        if session_tokens > limit {
            parts.push(format!(
                "cumulative {session_tokens} tokens exceeds cap {limit} tokens"
            ));
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(format!("session budget exceeded: {}", parts.join("; ")))
    }
}
