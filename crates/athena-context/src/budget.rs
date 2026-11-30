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

/// Realistic vision budget for one embedded image payload. Providers bill a
/// base64 screenshot as a fixed-size vision block, never as raw ASCII, so a
/// 1 MiB screenshot must not masquerade as ~250,000 input tokens.
pub const VISION_IMAGE_TOKENS: usize = 1_600;

/// Only explicit image anchors qualify; long unmarked ASCII runs are text.
const DATA_URI_PREFIX: &str = "data:image/";
const ATTACHMENT_TAG: &str = "<attachment";

fn is_base64_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'=')
}

/// Locate the next recognized image anchor: an inline `data:image/` URI or an
/// `<attachment` tag. Returns the offset and whether it is the data URI form.
fn find_next_anchor(text: &str) -> Option<(usize, bool)> {
    let data = text.find(DATA_URI_PREFIX).map(|at| (at, true));
    let attach = text.find(ATTACHMENT_TAG).map(|at| (at, false));
    match (data, attach) {
        (Some(data), Some(attach)) => Some(if data.0 <= attach.0 { data } else { attach }),
        (found, None) => found,
        (None, found) => found,
    }
}

/// `(run_offset, run_length)` of the base64 payload following
/// `data:image/<subtype>;base64,` inside `rest`.
fn data_uri_payload_span(rest: &str) -> Option<(usize, usize)> {
    let bytes = rest.as_bytes();
    let mut index = 0usize;
    while index < bytes.len()
        && (bytes[index].is_ascii_alphanumeric() || matches!(bytes[index], b'.' | b'+' | b'-'))
    {
        index += 1;
    }
    if index == 0 {
        return None;
    }
    let after = rest[index..].strip_prefix(";base64,")?;
    let run = after
        .bytes()
        .take_while(|byte| is_base64_byte(*byte))
        .count();
    (run > 0).then_some((index + ";base64,".len(), run))
}

/// Span of the base64 payload inside the `data` attribute of an
/// `<attachment ...>` tag. Handles both raw and JSON-escaped quotes so
/// serialized blocks are recognized identically.
fn attachment_payload_span(tag_text: &str) -> Option<(usize, usize)> {
    let rest = &tag_text[ATTACHMENT_TAG.len()..];
    let end = rest.find(['<', '>'])?;
    let attributes = &rest[..end];
    if !rest[end..].starts_with('>') || !attributes.starts_with(char::is_whitespace) {
        return None;
    }
    if !attributes.ends_with('/') {
        let (body, _) = rest[end + 1..].split_once("</attachment>")?;
        if body.contains(ATTACHMENT_TAG) {
            return None;
        }
    }
    let (_, mime) = attachment_attribute(attributes, "media_type=")?;
    if !mime
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("image/"))
        || mime.len() == 6
    {
        return None;
    }
    let (at, data) = attachment_attribute(attributes, "data=")?;
    if data.is_empty() || !data.bytes().all(is_base64_byte) {
        return None;
    }
    let start = ATTACHMENT_TAG.len() + at;
    Some((start, start + data.len()))
}

fn attachment_attribute<'a>(attributes: &'a str, key: &str) -> Option<(usize, &'a str)> {
    let (at, _) = attributes
        .match_indices(key)
        .find(|(at, _)| attributes[..*at].ends_with(char::is_whitespace))?;
    let after = &attributes[at + key.len()..];
    let quote = ["\"", r#"\""#]
        .into_iter()
        .find(|quote| after.starts_with(*quote))?;
    let value_start = at + key.len() + quote.len();
    let (value, _) = attributes[value_start..].split_once(quote)?;
    Some((value_start, value))
}

/// Byte ranges of every embedded image payload in `text`.
fn image_payload_spans(text: &str) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut cursor = 0usize;
    while let Some((offset, is_data_uri)) = find_next_anchor(&text[cursor..]) {
        let at = cursor + offset;
        if is_data_uri {
            match data_uri_payload_span(&text[at + DATA_URI_PREFIX.len()..]) {
                Some((run_offset, run_len)) => {
                    let start = at + DATA_URI_PREFIX.len() + run_offset;
                    spans.push((start, start + run_len));
                    cursor = start + run_len;
                }
                None => cursor = at + DATA_URI_PREFIX.len(),
            }
        } else {
            match attachment_payload_span(&text[at..]) {
                Some((start, end)) => {
                    spans.push((at + start, at + end));
                    cursor = at + end;
                }
                None => cursor = at + ATTACHMENT_TAG.len(),
            }
        }
    }
    spans
}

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

impl BudgetPolicy {
    /// Model-controlled limits may tighten, but never replace, operator caps.
    pub fn with_model_limits(self, limits: Self) -> Self {
        Self {
            max_session_cost_usd: match (
                self.max_session_cost_usd
                    .filter(|limit| limit.is_finite() && *limit >= 0.0),
                limits.max_session_cost_usd
                    .filter(|limit| limit.is_finite() && *limit >= 0.0),
            ) {
                (Some(operator), Some(model)) => Some(operator.min(model)),
                (Some(limit), None) | (None, Some(limit)) => Some(limit),
                // Retain an invalid operator setting for inspection; invalid
                // model limits must never hide a valid operator ceiling.
                (None, None) => self.max_session_cost_usd,
            },
            max_session_tokens: match (self.max_session_tokens, limits.max_session_tokens) {
                (Some(operator), Some(model)) => Some(operator.min(model)),
                (operator, model) => operator.or(model),
            },
            ..self
        }
    }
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
    // Embedded image payloads count as a realistic vision budget; the
    // surrounding prose (data-URI prefixes, attachment tags) still earns the
    // ordinary marker overhead on the residual text.
    let mut tokens = 0usize;
    let mut from = 0;
    for (start, end) in image_payload_spans(text) {
        tokens = tokens
            .saturating_add(estimate_plain_text(&text[from..start]))
            .saturating_add(VISION_IMAGE_TOKENS);
        from = end;
    }
    tokens.saturating_add(estimate_plain_text(&text[from..]))
}

fn estimate_plain_text(text: &str) -> usize {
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
///
/// The guard fails closed on corrupted spend: a NaN or infinite cumulative
/// cost counts as exceeded whenever a cap is configured (a NaN comparison can
/// never trip the cap on its own, which would silently disable the guard), and
/// a negative — nonsensical — figure clamps to zero instead of offsetting real
/// spend.
pub fn budget_violation(
    policy: &BudgetPolicy,
    session_tokens: u64,
    session_cost_usd: f64,
) -> Option<String> {
    budget_violation_with_cost(policy, session_tokens, Some(session_cost_usd))
}

/// `None` means at least one usage record is unpriced, never zero dollars.
/// Unknown spend blocks USD caps without affecting token-only policies.
/// The numeric compatibility entry point above cannot recover unknown pricing
/// once a caller has already converted it to zero.
pub fn budget_violation_with_cost(
    policy: &BudgetPolicy,
    session_tokens: u64,
    session_cost_usd: Option<f64>,
) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if let Some(limit) = policy
        .max_session_cost_usd
        .filter(|limit| limit.is_finite() && *limit >= 0.0)
    {
        match session_cost_usd {
            Some(cost) if cost.is_finite() => {
                if cost.max(0.0) > limit {
                    parts.push(format!(
                        "cumulative cost ${:.6} exceeds cap ${limit:.6}",
                        cost.max(0.0),
                    ));
                }
            }
            _ => parts.push(format!(
                "cumulative cost is unknown; cannot verify USD cap ${limit:.6}"
            )),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_model_limits_cannot_disable_operator_hard_caps() {
        let operator = BudgetPolicy {
            max_session_cost_usd: Some(1.0),
            max_session_tokens: Some(100),
            ..BudgetPolicy::default()
        };
        for invalid in [f64::NAN, f64::INFINITY, -1.0] {
            let effective = operator.with_model_limits(BudgetPolicy {
                max_session_cost_usd: Some(invalid),
                max_session_tokens: Some(1000),
                ..BudgetPolicy::default()
            });
            assert_eq!(effective.max_session_cost_usd, Some(1.0));
            assert_eq!(effective.max_session_tokens, Some(100));
            assert!(budget_violation_with_cost(&effective, 0, None).is_some());
            assert!(budget_violation_with_cost(&effective, 0, Some(1.01)).is_some());
            let effective = BudgetPolicy {
                max_session_cost_usd: Some(invalid),
                ..BudgetPolicy::default()
            }.with_model_limits(operator);
            assert_eq!(effective.max_session_cost_usd, Some(1.0));
        }
    }

    #[test]
    fn budget_guard_fails_closed_on_corrupted_spend() {
        let policy = BudgetPolicy {
            max_session_cost_usd: Some(5.0),
            ..BudgetPolicy::default()
        };
        assert!(
            budget_violation(&policy, 0, f64::NAN).is_some(),
            "NaN spend must fail closed instead of silently disabling the cap"
        );
        assert!(budget_violation(&policy, 0, f64::INFINITY).is_some());
        // Negative spend is nonsense, not credit: it clamps to zero.
        assert!(budget_violation(&policy, 0, -10.0).is_none());
        assert!(budget_violation(&policy, 0, 4.0).is_none());
        assert!(budget_violation(&policy, 0, 6.0).is_some());
        // Without a configured cap nothing can be violated.
        assert!(budget_violation(&BudgetPolicy::default(), 0, f64::NAN).is_none());
        assert!(budget_violation(&BudgetPolicy::default(), 0, 100.0).is_none());
        // Token caps keep working independently of the cost figure; a NaN
        // figure alone (no cost cap configured) cannot violate anything.
        let tokens = BudgetPolicy {
            max_session_tokens: Some(100),
            ..BudgetPolicy::default()
        };
        assert!(budget_violation(&tokens, 101, 0.0).is_some());
        assert!(budget_violation(&tokens, 99, f64::NAN).is_none());
        // NaN trips a cost cap even while tokens remain well under theirs.
        let capped = BudgetPolicy {
            max_session_tokens: Some(100),
            max_session_cost_usd: Some(5.0),
            ..BudgetPolicy::default()
        };
        assert!(budget_violation(&capped, 50, f64::NAN).is_some());
        assert!(budget_violation(&capped, 50, 4.0).is_none());
    }
}
