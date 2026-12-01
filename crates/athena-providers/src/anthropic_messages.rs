//! Anthropic Messages transport, including signed thinking and native compaction.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CacheControl, CompactionResult, ContentBlock, DeltaStream, DiscoveredModel,
    ModelInvocationRequest, ModelTarget, ProviderAdapter, ReasoningEffort, StreamDelta, TurnRole,
    WireProtocol,
};
use reqwest::Client;
use serde_json::{json, Value};

const DEFAULT_BASE: &str = "https://api.anthropic.com";
const BETAS: &str = "context-management-2025-06-27,compact-2026-01-12";
const ADVANCED_TOOL_USE_BETA: &str = "advanced-tool-use-2025-11-20";
/// Opaque-state tag: replayed as a native Anthropic `redacted_thinking` block
/// while every other protocol treats the payload as ordinary opaque bytes.
pub const REDACTED_THINKING_TAG: &str = "anthropic_redacted:";
/// Hard ceiling for Claude `max_tokens`; upstream rejects larger values even
/// when the target profile inherited an OpenAI-scale 128_000 default.
const CLAUDE_MAX_OUTPUT_TOKENS_CAP: usize = 64_000;
/// Compaction responses carry opaque state; bound the body read defensively.
const MAX_COMPACT_BODY_BYTES: usize = 16 * 1024 * 1024;

/// `anthropic-beta` features required by this request. Deferred tool loading
/// mixed with always-loaded schemas needs the advanced tool-use beta.
pub fn beta_header(req: &ModelInvocationRequest) -> String {
    let mixed = !req.research_mode && req.target.supports_deferred_tools
        && req.tools.iter().any(|tool| tool.defer_loading)
        && req.tools.iter().any(|tool| !tool.defer_loading);
    if mixed {
        format!("{BETAS},{ADVANCED_TOOL_USE_BETA}")
    } else {
        BETAS.to_owned()
    }
}

#[derive(Clone)]
pub struct AnthropicMessagesAdapter {
    client: Client,
}

impl AnthropicMessagesAdapter {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    pub fn payload(&self, req: &ModelInvocationRequest) -> Result<Value, AthenaError> {
        payload(req)
    }

    pub async fn stream_with_key(
        &self,
        req: ModelInvocationRequest,
        key: Option<&str>,
    ) -> Result<DeltaStream, AthenaError> {
        if req.target.wire_protocol != self.wire_protocol() {
            return Err(AthenaError::Config(
                "Messages adapter requires an Anthropic Messages target".into(),
            ));
        }
        let body = messages_payload(&req, false)?;
        let beta = beta_header(&req);
        let response = crate::transport::post(
            &self.client,
            &req,
            "/v1/messages",
            DEFAULT_BASE,
            key,
            &body,
            &[
                ("anthropic-version", "2023-06-01"),
                ("anthropic-beta", beta.as_str()),
            ],
        )
        .await?;
        let mut parser = AnthropicEventParser::default().with_model(&req.target.model_id);
        Ok(crate::sse::json_stream(response, move |value| {
            parser.parse(value)
        }))
    }

    pub async fn compact_with_key(
        &self,
        req: ModelInvocationRequest,
        key: Option<&str>,
    ) -> Result<CompactionResult, AthenaError> {
        if req.target.wire_protocol != self.wire_protocol() {
            return Err(AthenaError::Config(
                "Messages adapter requires an Anthropic Messages target".into(),
            ));
        }
        // The compact endpoint replaces exactly the turns it received, so
        // pinned turns stay out of both the payload and the replaced id list.
        let mut req = req;
        req.turns.retain(|turn| !turn.pinned);
        let mut body = messages_payload(&req, false)?;
        body["stream"] = json!(false);
        body["context_management"] = json!({"edits": [{
            "type": "compact_20260112",
            "trigger": {"type": "input_tokens", "value": 1}
        }]});
        let beta = beta_header(&req);
        let response = crate::transport::post(
            &self.client,
            &req,
            "/v1/messages",
            DEFAULT_BASE,
            key,
            &body,
            &[
                ("anthropic-version", "2023-06-01"),
                ("anthropic-beta", beta.as_str()),
            ],
        )
        .await?;
        let value =
            crate::transport::read_json_body(response, MAX_COMPACT_BODY_BYTES, "Anthropic compaction")
                .await?;
        parse_compaction(&req, &value)
    }
}

impl Default for AnthropicMessagesAdapter {
    fn default() -> Self {
        Self::new(crate::transport::default_client())
    }
}

#[async_trait]
impl ProviderAdapter for AnthropicMessagesAdapter {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::AnthropicMessages
    }

    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        let key = crate::vault::AuthVault::new()
            .acquire(crate::router::MultiProtocolRouter::pool_id(&req.target))?;
        self.stream_with_key(req, key.as_ref().map(|key| key.secret()))
            .await
    }

    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        let key = crate::vault::AuthVault::new()
            .acquire(crate::router::MultiProtocolRouter::pool_id(&req.target))?;
        self.compact_with_key(req, key.as_ref().map(|key| key.secret()))
            .await
    }
    async fn discover_models(
        &self,
        base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        let mut headers = BTreeMap::from([
            ("anthropic-version".to_owned(), "2023-06-01".to_owned()),
            ("anthropic-beta".to_owned(), BETAS.to_owned()),
        ]);
        if let Some(key) = crate::vault::AuthVault::new().acquire("anthropic")? {
            headers.insert("x-api-key".into(), key.secret().to_owned());
        }
        let configured = crate::transport::env_base_url(self.wire_protocol());
        let models = crate::discovery::discover_models(
            &self.client,
            Some(base_url.or(configured.as_deref()).unwrap_or(DEFAULT_BASE)),
            None,
            &headers,
        )
        .await?;
        Ok(crate::discovery::into_contract_models(
            "anthropic",
            WireProtocol::AnthropicMessages,
            models,
        ))
    }
}

pub fn cache_control(control: CacheControl) -> Value {
    json!({"type": "ephemeral", "ttl": match control {
        CacheControl::Ephemeral5m => "5m",
        CacheControl::Ephemeral1h => "1h",
    }})
}

fn block_value(block: &ContentBlock) -> Value {
    match block {
        ContentBlock::Text {
            text,
            cache_control: control,
        } => {
            let mut value = json!({"type": "text", "text": text});
            if let Some(control) = control {
                value["cache_control"] = cache_control(*control);
            }
            value
        }
        ContentBlock::Thinking {
            text,
            signature: Some(signature),
        } => {
            json!({"type": "thinking", "thinking": text, "signature": signature})
        }
        ContentBlock::Thinking {
            text,
            signature: None,
        } => {
            json!({"type": "text", "text": text})
        }
        // Foreign opaque state stays in the portable transcript; it must never be
        // submitted as an Anthropic signature or invented native thinking block.
        ContentBlock::EncryptedReasoning { encrypted_content } => json!({
            "type": "text", "text": format!("<athena_encrypted_reasoning>{encrypted_content}</athena_encrypted_reasoning>")
        }),
        ContentBlock::Compaction {
            payload,
            signature: None,
        } => {
            json!({"type": "text", "text": format!("<athena_compaction>{payload}</athena_compaction>")})
        }
        ContentBlock::Compaction {
            payload,
            signature: Some(signature),
        } => {
            let mut value = json!({"type": "compaction", "content": payload});
            value["signature"] = json!(signature);
            value
        }
        ContentBlock::ToolUse { id, name, args } => {
            json!({"type": "tool_use", "id": id, "name": name, "input": args})
        }
        ContentBlock::ToolResult {
            tool_call_id,
            content,
            is_error,
            cache_control: control,
            ..
        } => {
            let mut value = json!({"type": "tool_result", "tool_use_id": tool_call_id,
                "content": content, "is_error": is_error});
            if let Some(control) = control {
                value["cache_control"] = cache_control(*control);
            }
            value
        }
    }
}

fn portable_block(block: &ContentBlock) -> Value {
    if matches!(block, ContentBlock::Text { .. }) {
        return block_value(block);
    }
    let mut value = json!({"type":"text","text":json!(block).to_string()});
    if let ContentBlock::ToolResult {
        cache_control: Some(control),
        ..
    } = block
    {
        value["cache_control"] = cache_control(*control);
    }
    value
}

/// Project user-side text into native `text` + `image` content blocks. Only
/// explicit `data:image/...;base64,...` URIs and `<attachment .../>` tags are
/// lifted; ordinary text stays verbatim. An explicit cache breakpoint on the
/// source block moves onto the final projected block so it still covers the
/// whole original range.
fn projected_text_blocks(block: &ContentBlock) -> Vec<Value> {
    let ContentBlock::Text {
        text,
        cache_control: control,
    } = block
    else {
        return vec![block_value(block)];
    };
    let segments = crate::multimodal::split_at_images(text);
    if crate::multimodal::is_plain_text(&segments) {
        return vec![block_value(block)];
    }
    let mut blocks: Vec<Value> = segments
        .into_iter()
        .map(|segment| match segment {
            crate::multimodal::TextSegment::Text(text) => json!({"type":"text","text":text}),
            crate::multimodal::TextSegment::Image(image) => json!({
                "type": "image",
                "source": {
                    "type": "base64",
                    "media_type": image.media_type,
                    "data": image.data_base64,
                }
            }),
        })
        .collect();
    if let (Some(control), Some(last)) = (control, blocks.last_mut()) {
        last["cache_control"] = cache_control(*control);
    }
    blocks
}

fn push_block(messages: &mut Vec<Value>, role: &str, block: Value) {
    if messages
        .last()
        .is_some_and(|message| message["role"] == role)
    {
        if let Some(content) = messages
            .last_mut()
            .and_then(|message| message["content"].as_array_mut())
        {
            content.push(block);
        }
    } else {
        messages.push(json!({"role":role,"content":[block]}));
    }
}

// Native tool grammars require complete, adjacent call/result transactions.
// Foreign or truncated transcripts are still useful context: retain their
// original JSON as ordinary text instead of submitting invalid native blocks.
fn normalize_tool_transactions(messages: &mut [Value]) {
    let mut call_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut result_counts: BTreeMap<String, usize> = BTreeMap::new();
    for block in messages
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
    {
        match block["type"].as_str() {
            Some("tool_use") => {
                *call_counts
                    .entry(block["id"].as_str().unwrap_or("").to_owned())
                    .or_default() += 1
            }
            Some("tool_result") => {
                *result_counts
                    .entry(block["tool_use_id"].as_str().unwrap_or("").to_owned())
                    .or_default() += 1
            }
            _ => {}
        }
    }
    let mut valid = BTreeSet::new();
    for (index, message) in messages.iter().enumerate() {
        if message["role"] != "assistant" {
            continue;
        }
        let Some(blocks) = message["content"].as_array() else {
            continue;
        };
        let calls: Vec<_> = blocks
            .iter()
            .filter(|block| block["type"] == "tool_use")
            .collect();
        if calls.is_empty() {
            continue;
        }
        let results = messages
            .get(index + 1)
            .filter(|message| message["role"] == "user")
            .and_then(|message| message["content"].as_array());
        let all_paired = calls.iter().all(|call| {
            let id = call["id"].as_str().unwrap_or("");
            !id.is_empty()
                && call["name"].as_str().is_some_and(|name| !name.is_empty())
                && call["input"].is_object()
                && call_counts.get(id) == Some(&1)
                && result_counts.get(id) == Some(&1)
                && results.is_some_and(|blocks| {
                    blocks
                        .iter()
                        .any(|block| block["type"] == "tool_result" && block["tool_use_id"] == id)
                })
        });
        if all_paired {
            valid.extend(
                calls
                    .iter()
                    .filter_map(|call| call["id"].as_str())
                    .map(str::to_owned),
            );
        }
    }
    for message in messages {
        if let Some(blocks) = message["content"].as_array_mut() {
            for block in blocks.iter_mut() {
                let id = match block["type"].as_str() {
                    Some("tool_use") => block["id"].as_str(),
                    Some("tool_result") => block["tool_use_id"].as_str(),
                    _ => None,
                };
                if id.is_some_and(|id| !valid.contains(id)) {
                    let control = block.get("cache_control").cloned();
                    *block = json!({"type":"text","text":block["_athena_portable"].as_str().unwrap_or("")});
                    if let Some(control) = control {
                        block["cache_control"] = control;
                    }
                } else if let Some(object) = block.as_object_mut() {
                    object.remove("_athena_portable");
                }
            }
            // Anthropic requires tool results before any text in the user
            // message following a tool-use message. Stable sorting retains
            // order within both groups.
            blocks.sort_by_key(|block| block["type"] != "tool_result");
        }
    }
}

/// Merge adjacent `Thinking` fragments within an assistant turn so a
/// multi-fragment reasoning block arrives as one coherently signed block.
fn coalesce_thinking(blocks: &[ContentBlock]) -> Vec<ContentBlock> {
    let mut coalesced: Vec<ContentBlock> = Vec::with_capacity(blocks.len());
    for block in blocks {
        if let ContentBlock::Thinking { text, signature } = block {
            if let Some(ContentBlock::Thinking {
                text: merged,
                signature: merged_signature,
            }) = coalesced.last_mut()
            {
                // A signature seals exactly the preceding thinking block. A
                // following thought must never be spliced into those bytes.
                if merged_signature.as_deref().is_none_or(str::is_empty) {
                    merged.push_str(text);
                    *merged_signature = signature.clone();
                    continue;
                }
            }
        }
        coalesced.push(block.clone());
    }
    coalesced
}

/// Anthropic requires signed `thinking` and `redacted_thinking` blocks to lead
/// their assistant message; everything else (including unsigned portable
/// reasoning) follows so multi-turn thinking never fails signature checks.
fn assistant_thinking_first(messages: &mut [Value]) {
    for message in messages
        .iter_mut()
        .filter(|message| message["role"] == "assistant")
    {
        let Some(blocks) = message["content"].as_array_mut() else {
            continue;
        };
        let leads = |block: &Value| {
            block["type"] == "redacted_thinking"
                || (block["type"] == "thinking" && block["signature"].is_string())
        };
        if !blocks.iter().any(leads) {
            continue;
        }
        let mut head = Vec::new();
        let mut tail = Vec::new();
        for block in blocks.drain(..) {
            if leads(&block) {
                head.push(block);
            } else {
                tail.push(block);
            }
        }
        head.extend(tail);
        *blocks = head;
    }
}

/// Drop empty `text` wire blocks. An explicit breakpoint on a dropped block
/// moves onto the next non-empty sibling so the marker is never orphaned.
fn sanitize_blocks(blocks: &mut Vec<Value>) {
    let mut carried: Option<Value> = None;
    let mut kept: Vec<Value> = Vec::with_capacity(blocks.len());
    for block in blocks.drain(..) {
        let empty_text =
            block["type"] == "text" && block["text"].as_str().is_none_or(str::is_empty);
        if empty_text {
            carried = carried.or_else(|| block.get("cache_control").cloned());
            continue;
        }
        let block = match carried.take() {
            Some(control) if block.get("cache_control").is_none() => {
                let mut block = block;
                block["cache_control"] = control;
                block
            }
            _ => block,
        };
        kept.push(block);
    }
    *blocks = kept;
}

/// Serialize one mid-conversation instruction block as a user-side reminder.
fn reminder_block(block: &ContentBlock) -> Value {
    let inner = match block {
        ContentBlock::Text { text, .. } => text.clone(),
        other => json!(other).to_string(),
    };
    let mut value = json!({"type": "text", "text": format!("<system-reminder>{inner}</system-reminder>")});
    if let ContentBlock::Text {
        cache_control: Some(control),
        ..
    } = block
    {
        value["cache_control"] = cache_control(*control);
    }
    value
}

/// Once a `5m` marker appears on the wire, every later marker must also be
/// `5m`: a `1h` after a shorter prefix can never be reused and is downgraded.
fn enforce_monotonic_ttl(tools: &mut [Value], system: &mut [Value], messages: &mut [Value]) {
    fn visit(blocks: &mut [Value], seen_short: &mut bool) {
        for block in blocks.iter_mut() {
            let Some(object) = block.as_object_mut() else {
                continue;
            };
            let Some(control) = object.get_mut("cache_control") else {
                continue;
            };
            match control.get("ttl").and_then(Value::as_str) {
                Some("5m") => *seen_short = true,
                Some("1h") if *seen_short => *control = json!({"type": "ephemeral", "ttl": "5m"}),
                _ => {}
            }
        }
    }
    let mut seen_short = false;
    visit(tools, &mut seen_short);
    visit(system, &mut seen_short);
    for message in messages.iter_mut() {
        if let Some(blocks) = message["content"].as_array_mut() {
            visit(blocks, &mut seen_short);
        }
    }
}

/// Map reasoning effort onto an Anthropic thinking budget that always obeys
/// `1024 <= budget_tokens < max_tokens` for Claude targets.
fn thinking_budget_tokens(target: &ModelTarget, max_tokens: usize) -> Option<usize> {
    if !target.model_id.starts_with("claude-") || max_tokens <= 1024 {
        return None;
    }
    let requested = match target.reasoning_effort? {
        ReasoningEffort::High => 8_192,
        ReasoningEffort::Xhigh => 16_384,
        ReasoningEffort::Max => 32_768,
        ReasoningEffort::Low | ReasoningEffort::Medium => return None,
    };
    let budget = requested.min(max_tokens - 1).max(1024);
    (budget < max_tokens).then_some(budget)
}

fn is_deferred_tool(tool: &Value) -> bool {
    tool.get("defer_loading") == Some(&json!(true))
}

/// Serialize explicit breakpoints without mutating the caller's history.
/// The public projection retains its historical single-tool cache marker.
/// The HTTP transport omits that marker when the only schema is deferred.
pub fn payload(req: &ModelInvocationRequest) -> Result<Value, AthenaError> {
    messages_payload(req, true)
}

fn messages_payload(req: &ModelInvocationRequest, legacy_single_tool_marker: bool) -> Result<Value, AthenaError> {
    let mut system: Vec<Value> = req
        .static_system_blocks
        .iter()
        .map(portable_block)
        .collect();
    let mut messages: Vec<Value> = Vec::new();
    let mut dialog_seen = false;
    for turn in &req.turns {
        if matches!(turn.role, TurnRole::System | TurnRole::Developer) {
            if !dialog_seen {
                // Only the pre-dialog prefix hoists into top-level `system`.
                system.extend(turn.blocks.iter().map(portable_block));
            } else {
                // Mid-conversation instructions ride as user reminders so the
                // transcript never ends with an assistant-only prefill and the
                // cached system prefix stays stable mid-session.
                for block in &turn.blocks {
                    push_block(&mut messages, "user", reminder_block(block));
                }
            }
            continue;
        }
        dialog_seen = true;
        let coalesced;
        let blocks: &[ContentBlock] = if turn.role == TurnRole::Assistant {
            coalesced = coalesce_thinking(&turn.blocks);
            &coalesced
        } else {
            &turn.blocks
        };
        for block in blocks {
            let role = match block {
                ContentBlock::ToolUse { .. } => "assistant",
                ContentBlock::ToolResult { .. } => "user",
                _ if turn.role == TurnRole::Assistant => "assistant",
                _ => "user",
            };
            let values: Vec<Value> = match block {
                // User-side text may carry inline multimodal assets.
                ContentBlock::Text { .. } if role == "user" => projected_text_blocks(block),
                _ => {
                    let mut value = match block {
                        ContentBlock::Thinking {
                            signature: Some(signature),
                            ..
                        } if role == "assistant" && !signature.is_empty() => block_value(block),
                        ContentBlock::Thinking { .. } => portable_block(block),
                        ContentBlock::EncryptedReasoning { encrypted_content }
                            if role == "assistant"
                                && encrypted_content.starts_with(REDACTED_THINKING_TAG) =>
                        {
                            json!({"type": "redacted_thinking",
                                "data": &encrypted_content[REDACTED_THINKING_TAG.len()..]})
                        }
                        ContentBlock::Compaction {
                            signature: Some(signature),
                            ..
                        } if role == "assistant" && !signature.is_empty() => block_value(block),
                        ContentBlock::Compaction { .. } => portable_block(block),
                        _ => block_value(block),
                    };
                    if matches!(
                        block,
                        ContentBlock::ToolUse { .. } | ContentBlock::ToolResult { .. }
                    ) {
                        value["_athena_portable"] = json!(json!(block).to_string());
                    }
                    vec![value]
                }
            };
            for value in values {
                push_block(&mut messages, role, value);
            }
        }
    }
    for message in &mut messages {
        if let Some(blocks) = message["content"].as_array_mut() {
            sanitize_blocks(blocks);
        }
    }
    sanitize_blocks(&mut system);
    messages.retain(|message| {
        message["content"]
            .as_array()
            .is_some_and(|blocks| !blocks.is_empty())
    });
    normalize_tool_transactions(&mut messages);
    assistant_thinking_first(&mut messages);
    let mut tools: Vec<Value> = req
        .tools
        .iter()
        .map(|tool| {
            let mut value = json!({"name": tool.name, "description": tool.description,
            "input_schema": tool.input_schema});
            // Research exposes only the runtime's audited functions. Sending
            // them eagerly also prevents an implicit provider-native search
            // tool from being added for a mixed deferred catalog.
            if !req.research_mode && req.target.supports_deferred_tools && tool.defer_loading {
                value["defer_loading"] = json!(true);
            }
            value
        })
        .collect();
    let mixed_deferred = req.target.supports_deferred_tools
        && tools.iter().any(is_deferred_tool)
        && tools.iter().any(|tool| !is_deferred_tool(tool));
    if mixed_deferred
        && !tools
            .iter()
            .any(|tool| tool["name"].as_str().is_some_and(|name| name.starts_with("tool_search_tool_")))
    {
        tools.push(json!({"type": "tool_search_tool_bm25_20251119", "name": "tool_search_tool_bm25"}));
    }
    // Anthropic accepts four breakpoints. Keep only the newest four explicit
    // turn tags instead of rejecting the request, then static tags in prefix
    // order, and spend a remaining slot on the newest non-deferred tool.
    let mut marker_positions: Vec<(usize, usize)> = Vec::new();
    for (message_index, message) in messages.iter().enumerate() {
        if let Some(blocks) = message["content"].as_array() {
            for (block_index, block) in blocks.iter().enumerate() {
                if block.get("cache_control").is_some() {
                    marker_positions.push((message_index, block_index));
                }
            }
        }
    }
    if marker_positions.len() > 4 {
        let keep_from = marker_positions.len() - 4;
        for (message_index, block_index) in &marker_positions[..keep_from] {
            if let Some(block) = messages[*message_index]["content"]
                .as_array_mut()
                .and_then(|blocks| blocks.get_mut(*block_index))
                .and_then(|block| block.as_object_mut())
            {
                block.remove("cache_control");
            }
        }
    }
    let mut remaining = 4usize.saturating_sub(marker_positions.len().min(4));
    // Tools precede system and messages on the wire, so put their 1h marker
    // before any shorter-lived system marker whenever there is a free slot.
    if remaining > 0 {
        let marker = tools.iter().rposition(|tool| !is_deferred_tool(tool))
            .or_else(|| (legacy_single_tool_marker && tools.len() == 1).then_some(0));
        if let Some(index) = marker {
            tools[index]["cache_control"] = cache_control(CacheControl::Ephemeral1h);
            remaining -= 1;
        }
    }
    for block in &mut system {
        if block.get("cache_control").is_some() {
            if remaining > 0 {
                remaining -= 1;
            } else if let Some(object) = block.as_object_mut() {
                object.remove("cache_control");
            }
        }
    }
    enforce_monotonic_ttl(&mut tools, &mut system, &mut messages);
    let mut max_tokens = req.target.max_output_tokens;
    if req.target.model_id.starts_with("claude-") {
        max_tokens = max_tokens.min(CLAUDE_MAX_OUTPUT_TOKENS_CAP);
    }
    let mut value = json!({"model": req.target.model_id, "max_tokens": max_tokens, "stream": true});
    if !system.is_empty() {
        value["system"] = json!(system);
    }
    value["messages"] = json!(messages);
    if !tools.is_empty() {
        value["tools"] = json!(tools);
    }
    if let Some(budget) = thinking_budget_tokens(&req.target, max_tokens) {
        value["thinking"] = json!({"type": "enabled", "budget_tokens": budget});
    }
    Ok(value)
}

pub fn parse_compaction(
    req: &ModelInvocationRequest,
    response: &Value,
) -> Result<CompactionResult, AthenaError> {
    let block = response["content"]
        .as_array()
        .and_then(|blocks| blocks.iter().find(|block| block["type"] == "compaction"))
        .ok_or_else(|| {
            AthenaError::Protocol("Anthropic returned no native compaction block".into())
        })?;
    let payload = block["content"]
        .as_str()
        .or_else(|| block["payload"].as_str())
        .ok_or_else(|| AthenaError::Protocol("Anthropic compaction block has no content".into()))?
        .to_owned();
    let signature = block["signature"]
        .as_str()
        .filter(|signature| !signature.is_empty())
        .ok_or_else(|| AthenaError::Protocol("Anthropic compaction block has no signature".into()))?
        .to_owned();
    let original_bytes: usize = req
        .turns
        .iter()
        .filter_map(|turn| serde_json::to_vec(turn).ok())
        .map(|value| value.len())
        .sum();
    let tokens_saved = response["tokens_saved"]
        .as_u64()
        .map(|value| value as usize)
        .unwrap_or_else(|| (original_bytes / 4).saturating_sub(payload.len().div_ceil(4)));
    Ok(CompactionResult {
        compacted_block: ContentBlock::Compaction {
            payload,
            signature: Some(signature),
        },
        replaced_turn_ids: req
            .turns
            .iter()
            .filter(|turn| !turn.pinned)
            .map(|turn| turn.id.clone())
            .collect(),
        tokens_saved,
    })
}

#[derive(Default)]
struct ActiveBlock {
    kind: String,
    id: String,
    name: String,
    json: String,
    input: Value,
    /// `signature_delta` fragments coalesce here until the block stops.
    signature: String,
}

/// Stateful event decoder; byte framing is delegated to the shared SSE reader.
#[derive(Default)]
pub struct AnthropicEventParser {
    blocks: BTreeMap<u64, ActiveBlock>,
    response_id: Option<String>,
    input_tokens: u64,
    cached_tokens: u64,
    cache_write_tokens: u64,
    output_tokens: u64,
    finished: bool,
    pricing: Option<crate::vault::TokenPricing>,
}

impl AnthropicEventParser {
    /// Enable model-family cost accounting for the parsed stream.
    pub fn with_model(mut self, model_id: &str) -> Self {
        self.pricing = crate::vault::TokenPricing::for_model(model_id);
        self
    }

    pub fn parse(&mut self, value: Value) -> Result<Vec<StreamDelta>, AthenaError> {
        let mut output = Vec::new();
        match value["type"].as_str().unwrap_or("") {
            "message_start" => {
                let message = &value["message"];
                self.response_id = message["id"].as_str().map(str::to_owned);
                self.cached_tokens = message["usage"]["cache_read_input_tokens"]
                    .as_u64()
                    .unwrap_or(0);
                self.cache_write_tokens = message["usage"]["cache_creation_input_tokens"]
                    .as_u64()
                    .unwrap_or(0);
                self.input_tokens = message["usage"]["input_tokens"].as_u64().unwrap_or(0)
                    + self.cache_write_tokens
                    + self.cached_tokens;
                self.output_tokens = message["usage"]["output_tokens"].as_u64().unwrap_or(0);
            }
            "content_block_start" => {
                let block = &value["content_block"];
                let kind = block["type"].as_str().unwrap_or("").to_owned();
                let index = value["index"].as_u64().unwrap_or(0);
                let mut entry = ActiveBlock {
                    kind: kind.clone(),
                    id: block["id"].as_str().unwrap_or("").to_owned(),
                    name: block["name"].as_str().unwrap_or("").to_owned(),
                    json: String::new(),
                    input: block.get("input").cloned().unwrap_or_else(|| json!({})),
                    signature: String::new(),
                };
                match kind.as_str() {
                    "text" => {
                        if let Some(text) = block["text"].as_str().filter(|text| !text.is_empty()) {
                            output.push(StreamDelta::TextDelta {
                                delta: text.to_owned(),
                            });
                        }
                    }
                    "thinking" => {
                        if let Some(text) =
                            block["thinking"].as_str().filter(|text| !text.is_empty())
                        {
                            output.push(StreamDelta::ThinkingDelta {
                                delta: text.to_owned(),
                                signature: None,
                            });
                        }
                        if let Some(signature) =
                            block["signature"].as_str().filter(|text| !text.is_empty())
                        {
                            entry.signature.push_str(signature);
                        }
                    }
                    // Opaque redacted reasoning round-trips through the
                    // portable `EncryptedReasoning` tag.
                    "redacted_thinking" => {
                        if let Some(data) = block["data"].as_str() {
                            output.push(StreamDelta::EncryptedReasoning {
                                encrypted_content: format!("{REDACTED_THINKING_TAG}{data}"),
                            });
                        }
                    }
                    _ => {}
                }
                self.blocks.insert(index, entry);
            }
            "content_block_delta" => {
                let delta = &value["delta"];
                match delta["type"].as_str().unwrap_or("") {
                    "text_delta" => output.push(StreamDelta::TextDelta {
                        delta: delta["text"].as_str().unwrap_or("").to_owned(),
                    }),
                    "thinking_delta" => output.push(StreamDelta::ThinkingDelta {
                        delta: delta["thinking"].as_str().unwrap_or("").to_owned(),
                        signature: None,
                    }),
                    "signature_delta" => {
                        let signature = delta["signature"].as_str().unwrap_or("");
                        let index = value["index"].as_u64().unwrap_or(0);
                        if let Some(entry) = self.blocks.get_mut(&index) {
                            // Multi-fragment signatures coalesce onto the
                            // block's single stop event.
                            entry.signature.push_str(signature);
                        } else {
                            output.push(StreamDelta::ThinkingDelta {
                                delta: String::new(),
                                signature: (!signature.is_empty()).then(|| signature.to_owned()),
                            });
                        }
                    }
                    "input_json_delta" => {
                        let index = value["index"].as_u64().unwrap_or(0);
                        let block = self.blocks.get_mut(&index).ok_or_else(|| {
                            AthenaError::Protocol(format!(
                                "Anthropic JSON delta for unknown block {index}"
                            ))
                        })?;
                        let fragment = delta["partial_json"].as_str().unwrap_or("");
                        if block.json.len().saturating_add(fragment.len()) > 16 * 1024 * 1024 {
                            return Err(AthenaError::Protocol(
                                "Anthropic tool arguments exceeded 16 MiB".into(),
                            ));
                        }
                        block.json.push_str(fragment);
                    }
                    _ => {}
                }
            }
            "content_block_stop" => {
                if let Some(block) = self.blocks.remove(&value["index"].as_u64().unwrap_or(0)) {
                    match block.kind.as_str() {
                        "tool_use" => {
                            output.push(StreamDelta::ToolCall {
                                id: block.id,
                                name: block.name,
                                args: if block.json.is_empty() {
                                    block.input
                                } else {
                                    serde_json::from_str(&block.json)?
                                },
                            });
                        }
                        "thinking" if !block.signature.is_empty() => {
                            output.push(StreamDelta::ThinkingDelta {
                                delta: String::new(),
                                signature: Some(block.signature),
                            });
                        }
                        // `server_tool_use` and `tool_search_tool_result`
                        // blocks are provider-managed: end them silently
                        // instead of emitting pseudo tool calls or text.
                        _ => {}
                    }
                }
            }
            "message_delta" => {
                if let Some(tokens) = value["usage"]["output_tokens"].as_u64() {
                    self.output_tokens = tokens;
                }
                if let Some(reason) = value["delta"]["stop_reason"].as_str() {
                    self.finish(reason, &mut output);
                }
            }
            "message_stop" => self.finish("end_turn", &mut output),
            "error" => {
                return Err(AthenaError::Provider {
                    provider: "anthropic".into(),
                    status: None,
                    retry_after_secs: None,
                    message: value["error"]["message"]
                        .as_str()
                        .unwrap_or("Anthropic stream error")
                        .to_owned(),
                });
            }
            _ => {}
        }
        Ok(output)
    }

    fn finish(&mut self, reason: &str, output: &mut Vec<StreamDelta>) {
        if self.finished {
            return;
        }
        self.finished = true;
        let cost_usd = self
            .pricing
            .map(|pricing| {
                let plain_input = self
                    .input_tokens
                    .saturating_sub(self.cached_tokens)
                    .saturating_sub(self.cache_write_tokens);
                pricing.cost_full_usd(
                    plain_input,
                    self.cached_tokens,
                    self.cache_write_tokens,
                    self.output_tokens,
                    None,
                )
            })
            .unwrap_or(0.0);
        output.push(StreamDelta::Usage {
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cached_input_tokens: self.cached_tokens,
            cost_usd,
        });
        output.push(StreamDelta::ResponseMeta {
            response_id: self.response_id.clone(),
            stop_reason: reason.to_owned(),
        });
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use athena_contract::{ConversationTurn, ModelTarget, ToolSchema};
    use chrono::Utc;
    use futures::TryStreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    pub(crate) async fn mock_http(
        body: String,
        content_type: &'static str,
    ) -> (String, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let header_end = loop {
                let mut chunk = [0; 1024];
                let count = socket.read(&mut chunk).await.unwrap();
                assert!(count > 0);
                bytes.extend_from_slice(&chunk[..count]);
                if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                    break end + 4;
                }
            };
            let headers = String::from_utf8_lossy(&bytes[..header_end]);
            let length = headers
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|value| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            while bytes.len() < header_end + length {
                let mut chunk = [0; 1024];
                let count = socket.read(&mut chunk).await.unwrap();
                assert!(count > 0);
                bytes.extend_from_slice(&chunk[..count]);
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            for chunk in body.as_bytes().chunks(3) {
                socket.write_all(chunk).await.unwrap();
                tokio::task::yield_now().await;
            }
            String::from_utf8(bytes).unwrap()
        });
        (base, task)
    }

    fn request() -> ModelInvocationRequest {
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.wire_protocol = WireProtocol::AnthropicMessages;
        target.supports_deferred_tools = true;
        ModelInvocationRequest {
            research_mode: false,
            session_id: "test".into(),
            target,
            static_system_blocks: vec![ContentBlock::Text {
                text: "stable".into(),
                cache_control: Some(CacheControl::Ephemeral1h),
            }],
            tools: vec![ToolSchema {
                name: "search".into(),
                description: "search".into(),
                input_schema: json!({"type":"object"}),
                defer_loading: true,
                read_only: true,
            }],
            turns: vec![ConversationTurn {
                id: "t1".into(),
                parent_id: None,
                role: TurnRole::Assistant,
                blocks: vec![
                    ContentBlock::Thinking {
                        text: "private".into(),
                        signature: Some("signed==".into()),
                    },
                    ContentBlock::Text {
                        text: "answer".into(),
                        cache_control: Some(CacheControl::Ephemeral5m),
                    },
                ],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            }],
            previous_response_id: None,
            store: false,
        }
    }

    #[test]
    fn explicit_cache_deferred_tools_and_signatures_round_trip() {
        let req = request();
        let body = payload(&req).unwrap();
        assert_eq!(
            body["system"][0]["cache_control"],
            json!({"type":"ephemeral","ttl":"1h"})
        );
        assert_eq!(body["tools"][0]["defer_loading"], true);
        assert_eq!(body["tools"][0]["cache_control"]["ttl"], "1h");
        assert_eq!(body["messages"][0]["content"][0]["signature"], "signed==");
        assert_eq!(
            body["messages"][0]["content"][1]["cache_control"]["ttl"],
            "5m"
        );
        let mut unsupported = req;
        unsupported.target.supports_deferred_tools = false;
        assert!(payload(&unsupported).unwrap()["tools"][0]
            .get("defer_loading")
            .is_none());
    }

    #[test]
    fn foreign_compaction_is_portable_and_cache_markers_are_bounded() {
        let mut req = request();
        req.static_system_blocks = vec![
            ContentBlock::Text {
                text: "static".into(),
                cache_control: Some(CacheControl::Ephemeral1h)
            };
            3
        ];
        req.turns[0].blocks.push(ContentBlock::Compaction {
            payload: "[{\"encrypted_content\":\"opaque\"}]".into(),
            signature: None,
        });
        let body = payload(&req).unwrap();
        let markers = body.to_string().matches("cache_control").count();
        assert_eq!(markers, 4);
        assert_eq!(body["messages"][0]["content"][2]["type"], "text");
        assert!(body["messages"][0]["content"][2]["text"]
            .as_str()
            .unwrap()
            .contains("encrypted_content"));
        req.turns[0].pinned = true;
        let compact = parse_compaction(
            &req,
            &json!({"content":[{"type":"compaction","content":"native","signature":"sig"}]}),
        )
        .unwrap();
        assert!(compact.replaced_turn_ids.is_empty());
    }

    #[test]
    fn history_normalizes_tool_roles_and_preserves_orphan_details_as_text() {
        let mut req = request();
        let turn = |id: &str, role, blocks| ConversationTurn {
            id: id.into(),
            parent_id: None,
            role,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        };
        req.turns = vec![
            turn(
                "orphan",
                TurnRole::Tool,
                vec![ContentBlock::ToolResult {
                    tool_call_id: "missing".into(),
                    tool_name: "lost_tool".into(),
                    content: "raw error".into(),
                    is_error: true,
                    cache_control: None,
                }],
            ),
            turn(
                "call",
                TurnRole::User,
                vec![ContentBlock::ToolUse {
                    id: "pair".into(),
                    name: "search".into(),
                    args: json!({"q":"rust"}),
                }],
            ),
            turn(
                "result",
                TurnRole::User,
                vec![
                    ContentBlock::Text {
                        text: "look here".into(),
                        cache_control: None,
                    },
                    ContentBlock::ToolResult {
                        tool_call_id: "pair".into(),
                        tool_name: "search".into(),
                        content: "found".into(),
                        is_error: false,
                        cache_control: Some(CacheControl::Ephemeral5m),
                    },
                ],
            ),
            turn(
                "incomplete",
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "incomplete".into(),
                    name: "future_tool".into(),
                    args: json!({"n":1}),
                }],
            ),
            turn(
                "foreign",
                TurnRole::User,
                vec![ContentBlock::Thinking {
                    text: "foreign thought".into(),
                    signature: Some("user-signature".into()),
                }],
            ),
        ];
        let body = payload(&req).unwrap();
        assert_eq!(body["messages"][0]["content"][0]["type"], "text");
        assert!(body["messages"][0]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("lost_tool"));
        assert_eq!(body["messages"][1]["role"], "assistant");
        assert_eq!(body["messages"][1]["content"][0]["type"], "tool_use");
        assert_eq!(body["messages"][2]["content"][0]["type"], "tool_result");
        assert_eq!(
            body["messages"][2]["content"][0]["cache_control"]["ttl"],
            "5m"
        );
        assert_eq!(body["messages"][2]["content"][1]["text"], "look here");
        assert_eq!(body["messages"][3]["content"][0]["type"], "text");
        assert!(body["messages"][3]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("future_tool"));
        assert_eq!(body["messages"][4]["content"][0]["type"], "text");
        assert!(body["messages"][4]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("user-signature"));
        assert!(!body.to_string().contains("_athena_portable"));
    }

    #[test]
    fn incremental_tool_json_thinking_signature_and_usage() {
        let mut parser = AnthropicEventParser::default();
        parser.parse(json!({"type":"message_start","message":{"id":"msg1","usage":{"input_tokens":10,"cache_read_input_tokens":20}}})).unwrap();
        parser.parse(json!({"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"c1","name":"search","input":{}}})).unwrap();
        for fragment in ["{\"q\":", "\"rust\"}"] {
            assert!(parser.parse(json!({"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":fragment}})).unwrap().is_empty());
        }
        let tool = parser
            .parse(json!({"type":"content_block_stop","index":2}))
            .unwrap();
        assert_eq!(
            tool,
            vec![StreamDelta::ToolCall {
                id: "c1".into(),
                name: "search".into(),
                args: json!({"q":"rust"})
            }]
        );
        assert_eq!(parser.parse(json!({"type":"content_block_delta","index":1,"delta":{"type":"signature_delta","signature":"signed"}})).unwrap(),
            vec![StreamDelta::ThinkingDelta { delta: String::new(), signature: Some("signed".into()) }]);
        let end = parser.parse(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":8}})).unwrap();
        assert!(matches!(
            end[0],
            StreamDelta::Usage {
                input_tokens: 30,
                output_tokens: 8,
                cached_input_tokens: 20,
                ..
            }
        ));
        assert!(parser
            .parse(json!({"type":"message_stop"}))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn compaction_preserves_signed_payload_and_rejects_text_summary() {
        let req = request();
        let result = parse_compaction(&req, &json!({"content":[{"type":"compaction","content":"opaque context","signature":"sig"}],"tokens_saved":123})).unwrap();
        assert_eq!(
            result.compacted_block,
            ContentBlock::Compaction {
                payload: "opaque context".into(),
                signature: Some("sig".into())
            }
        );
        assert_eq!(result.replaced_turn_ids, vec!["t1"]);
        assert_eq!(result.tokens_saved, 123);
        assert!(
            parse_compaction(&req, &json!({"content":[{"type":"text","text":"summary"}]})).is_err()
        );
    }

    const WAVE3_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

    #[test]
    fn user_text_with_data_uri_projects_native_base64_image_blocks() {
        let mut req = request();
        req.turns = vec![ConversationTurn {
            id: "u-img".into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: format!("before data:image/png;base64,{WAVE3_PNG} after"),
                cache_control: Some(CacheControl::Ephemeral5m),
            }],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }];
        let body = payload(&req).unwrap();
        let content = body["messages"][0]["content"].as_array().unwrap();
        assert_eq!(content.len(), 3);
        assert_eq!(content[0]["type"], "text");
        assert_eq!(content[0]["text"], "before ");
        assert_eq!(content[1]["type"], "image");
        assert_eq!(content[1]["source"]["type"], "base64");
        assert_eq!(content[1]["source"]["media_type"], "image/png");
        assert_eq!(content[1]["source"]["data"], WAVE3_PNG);
        assert_eq!(content[2]["type"], "text");
        assert_eq!(content[2]["text"], " after");
        // The URI form must be gone from the wire, replaced by the structured
        // source, and the cache breakpoint lands on the final projected block.
        assert!(!body.to_string().contains("data:image/"));
        assert_eq!(content[2]["cache_control"]["ttl"], "5m");
        assert!(content[0].get("cache_control").is_none());
        // Plain user text stays untouched, and assistant text never projects.
        let mut plain = request();
        plain.turns = vec![ConversationTurn {
            id: "plain".into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: "just words".into(),
                cache_control: None,
            }],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }];
        let plain_body = payload(&plain).unwrap();
        let plain_content = &plain_body["messages"][0]["content"];
        assert_eq!(plain_content.as_array().unwrap().len(), 1);
        assert_eq!(plain_content[0]["text"], "just words");
        let mut assistant = request();
        let inline = format!("assistant sees data:image/png;base64,{WAVE3_PNG} inline");
        assistant.turns = vec![ConversationTurn {
            id: "a-img".into(),
            parent_id: None,
            role: TurnRole::Assistant,
            blocks: vec![ContentBlock::Text {
                text: inline.clone(),
                cache_control: None,
            }],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }];
        let assistant_body = payload(&assistant).unwrap();
        let assistant_content = &assistant_body["messages"][0]["content"];
        assert_eq!(assistant_content.as_array().unwrap().len(), 1);
        assert_eq!(assistant_content[0]["type"], "text");
        assert_eq!(assistant_content[0]["text"], inline);
    }

    #[test]
    fn messages_transport_does_not_mark_an_all_deferred_tool_list() {
        let mut req = request();
        for count in 1..=2 {
            let wire = messages_payload(&req, false).unwrap();
            let tools = wire["tools"].as_array().unwrap();
            assert_eq!(tools.len(), count);
            assert!(tools.iter().all(|tool| is_deferred_tool(tool) && tool.get("cache_control").is_none()));
            let mut next = req.tools[0].clone();
            next.name = "second".into();
            req.tools.push(next);
        }
    }

    #[test]
    fn mixed_deferred_tools_inject_bm25_and_move_the_cache_marker() {
        let mut req = request();
        req.tools.push(ToolSchema {
            name: "always_loaded".into(),
            description: "core".into(),
            input_schema: json!({"type":"object"}),
            defer_loading: false,
            read_only: true,
        });
        // Mixed schemas need the advanced tool-use beta and a tool search
        // entry point for the deferred ones.
        assert!(beta_header(&req).contains(ADVANCED_TOOL_USE_BETA));
        let body = payload(&req).unwrap();
        let tools = body["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 3);
        assert_eq!(tools[2]["type"], "tool_search_tool_bm25_20251119");
        // The breakpoint rides the newest always-loaded schema (the injected
        // search tool); deferred tools never carry `cache_control`.
        assert_eq!(tools[2]["cache_control"]["ttl"], "1h");
        for tool in tools.iter().take(2) {
            assert!(tool.get("cache_control").is_none());
        }
        // An explicit tool_search_tool_* suppresses the injection but keeps
        // the beta header and marker placement rules.
        req.tools.push(ToolSchema {
            name: "tool_search_tool_regex".into(),
            description: "search".into(),
            input_schema: json!({"type":"object"}),
            defer_loading: false,
            read_only: true,
        });
        let body = payload(&req).unwrap();
        let tools = body["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 3);
        assert_eq!(tools[2]["name"], "tool_search_tool_regex");
        assert_eq!(tools[2]["cache_control"]["ttl"], "1h");
    }

    #[test]
    fn empty_text_blocks_drop_and_carry_breakpoints_and_blank_system_never_emits() {
        let mut req = request();
        req.static_system_blocks = vec![
            ContentBlock::Text {
                text: String::new(),
                cache_control: Some(CacheControl::Ephemeral1h),
            },
            ContentBlock::Text {
                text: "real instructions".into(),
                cache_control: None,
            },
            ContentBlock::Text {
                text: String::new(),
                cache_control: None,
            },
        ];
        req.turns = vec![ConversationTurn {
            id: "u".into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![
                ContentBlock::Text {
                    text: String::new(),
                    cache_control: None,
                },
                ContentBlock::Text {
                    text: "hello".into(),
                    cache_control: None,
                },
            ],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }];
        let body = payload(&req).unwrap();
        // No empty text blocks anywhere on the wire, and the carried
        // breakpoint landed on the adjacent non-empty system block.
        let content = body["messages"][0]["content"].as_array().unwrap();
        assert_eq!(content.len(), 1);
        assert_eq!(content[0]["text"], "hello");
        assert_eq!(
            body["system"][0]["cache_control"],
            json!({"type":"ephemeral","ttl":"1h"})
        );
        assert_eq!(body["system"][0]["text"], "real instructions");
        assert_eq!(body["system"].as_array().unwrap().len(), 1);
        // A completely blank static prefix emits no `system` key at all, so a
        // request with no instructions never produces an empty system[0].
        let mut blank = request();
        blank.static_system_blocks.clear();
        blank.turns[0].blocks = vec![ContentBlock::Text {
            text: "hi".into(),
            cache_control: None,
        }];
        let blank_body = payload(&blank).unwrap();
        assert!(blank_body.get("system").is_none());
    }

    #[test]
    fn thinking_coalesces_redacted_state_round_trips_and_leads_assistant_messages() {
        let mut req = request();
        req.static_system_blocks = vec![];
        req.turns = vec![
            ConversationTurn {
                id: "a1".into(),
                parent_id: None,
                role: TurnRole::Assistant,
                blocks: vec![
                    // Text arrives first in the transcript but signed thinking
                    // must lead the wire message.
                    ContentBlock::Text {
                        text: "answer".into(),
                        cache_control: None,
                    },
                    ContentBlock::Thinking {
                        text: "part one ".into(),
                        signature: None,
                    },
                    ContentBlock::Thinking {
                        text: "part two".into(),
                        signature: Some("sig-a".into()),
                    },
                    ContentBlock::EncryptedReasoning {
                        encrypted_content: "anthropic_redacted:sealed-blob".into(),
                    },
                ],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            },
            ConversationTurn {
                id: "a2".into(),
                parent_id: None,
                role: TurnRole::Assistant,
                blocks: vec![ContentBlock::Text {
                    text: "second turn".into(),
                    cache_control: None,
                }],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            },
        ];
        let body = payload(&req).unwrap();
        let first = body["messages"][0]["content"].as_array().unwrap();
        // Order: signed thinking, redacted thinking, then text.
        assert_eq!(first[0]["type"], "thinking");
        assert_eq!(first[0]["thinking"], "part one part two");
        assert_eq!(first[0]["signature"], "sig-a");
        assert_eq!(first[1]["type"], "redacted_thinking");
        assert_eq!(first[1]["data"], "sealed-blob");
        assert_eq!(first[2]["type"], "text");
        assert_eq!(first[2]["text"], "answer");
        assert!(!body.to_string().contains("anthropic_redacted:"));
    }

    #[test]
    fn completed_thinking_blocks_keep_their_own_signatures_and_opaque_bytes() {
        let mut req = request();
        req.turns[0].blocks = vec![
            ContentBlock::Thinking {
                text: "one".into(),
                signature: Some("seal-one".into()),
            },
            ContentBlock::Thinking {
                text: "tw".into(),
                signature: None,
            },
            ContentBlock::Thinking {
                text: "o".into(),
                signature: Some("seal-two".into()),
            },
            ContentBlock::EncryptedReasoning {
                encrypted_content: format!("{REDACTED_THINKING_TAG}{REDACTED_THINKING_TAG}blob"),
            },
        ];
        let body = payload(&req).unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([
                {"type":"thinking", "thinking":"one", "signature":"seal-one"},
                {"type":"thinking", "thinking":"two", "signature":"seal-two"},
                {"type":"redacted_thinking", "data":format!("{REDACTED_THINKING_TAG}blob")}
            ])
        );
    }

    #[test]
    fn signature_delta_fragments_coalesce_onto_the_block_stop() {
        let mut parser = AnthropicEventParser::default();
        parser
            .parse(json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"why"}}))
            .unwrap();
        for fragment in ["sig-one", "-and-", "sig-two"] {
            let events = parser
                .parse(json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":fragment}}))
                .unwrap();
            assert!(events.is_empty(), "fragments must not emit early");
        }
        let stop = parser
            .parse(json!({"type":"content_block_stop","index":0}))
            .unwrap();
        assert_eq!(
            stop,
            vec![StreamDelta::ThinkingDelta {
                delta: String::new(),
                signature: Some("sig-one-and-sig-two".into()),
            }]
        );
    }

    #[test]
    fn redacted_and_server_tool_blocks_parse_cleanly() {
        let mut parser = AnthropicEventParser::default().with_model("claude-sonnet-4-5");
        let redacted = parser
            .parse(json!({"type":"content_block_start","index":0,"content_block":{"type":"redacted_thinking","data":"opaque-redaction"}}))
            .unwrap();
        assert_eq!(
            redacted,
            vec![StreamDelta::EncryptedReasoning {
                encrypted_content: "anthropic_redacted:opaque-redaction".into(),
            }]
        );
        // Server-managed tool search blocks accumulate fragments and end
        // without emitting tool calls or text.
        parser
            .parse(json!({"type":"content_block_start","index":1,"content_block":{"type":"server_tool_use","id":"srv","name":"tool_search_tool_bm25"}}))
            .unwrap();
        parser
            .parse(json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"query\":"}}))
            .unwrap();
        assert!(parser
            .parse(json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"\"q\"}"}}))
            .unwrap()
            .is_empty());
        assert!(parser
            .parse(json!({"type":"content_block_stop","index":1}))
            .unwrap()
            .is_empty());
        parser
            .parse(json!({"type":"content_block_start","index":2,"content_block":{"type":"tool_search_tool_result","tool_use_id":"srv","content":[]}}))
            .unwrap();
        assert!(parser
            .parse(json!({"type":"content_block_stop","index":2}))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn mid_session_developer_turns_become_user_reminders_and_claude_limits_apply() {
        let mut req = request();
        req.target.model_id = "claude-sonnet-4-5".into();
        req.target.max_output_tokens = 128_000;
        req.target.reasoning_effort = Some(ReasoningEffort::Max);
        req.static_system_blocks = vec![];
        req.turns = vec![
            ConversationTurn {
                id: "lead-sys".into(),
                parent_id: None,
                role: TurnRole::System,
                blocks: vec![ContentBlock::Text {
                    text: "leading rules".into(),
                    cache_control: None,
                }],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            },
            ConversationTurn {
                id: "u1".into(),
                parent_id: None,
                role: TurnRole::User,
                blocks: vec![ContentBlock::Text {
                    text: "question".into(),
                    cache_control: None,
                }],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            },
            ConversationTurn {
                id: "mid-dev".into(),
                parent_id: None,
                role: TurnRole::Developer,
                blocks: vec![ContentBlock::Text {
                    text: "new constraint".into(),
                    cache_control: None,
                }],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            },
        ];
        let body = payload(&req).unwrap();
        // Leading system hoists; mid-conversation developer rides as a user
        // reminder so `messages` never ends with an assistant-only prefill.
        assert_eq!(body["system"][0]["text"], "leading rules");
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["role"], "user");
        let content = messages[0]["content"].as_array().unwrap();
        assert_eq!(content.len(), 2);
        assert_eq!(content[0]["text"], "question");
        assert!(content[1]["text"].as_str().unwrap().starts_with("<system-reminder>"));
        assert!(content[1]["text"].as_str().unwrap().contains("new constraint"));
        // Claude targets clamp 128K output and map Max effort onto a
        // compatible thinking budget (1024 <= budget < max_tokens).
        assert_eq!(body["max_tokens"], 64_000);
        assert_eq!(
            body["thinking"],
            json!({"type":"enabled","budget_tokens":32_768})
        );
        // A non-Claude target keeps its configured output cap and no thinking.
        let openai_profile = request();
        let plain = payload(&openai_profile).unwrap();
        assert_eq!(plain["max_tokens"], 128_000);
        assert!(plain.get("thinking").is_none());
    }

    #[test]
    fn explicit_turn_breakpoints_keep_newest_four_and_ttl_order_stays_monotonic() {
        let mut req = request();
        req.static_system_blocks = vec![];
        let mut turns = Vec::new();
        for index in 0..6 {
            turns.push(ConversationTurn {
                id: format!("t{index}"),
                parent_id: None,
                role: TurnRole::User,
                blocks: vec![ContentBlock::Text {
                    text: format!("turn {index}"),
                    // Older turns tag 1h, the two newest tag 5m.
                    cache_control: if index >= 4 {
                        Some(CacheControl::Ephemeral5m)
                    } else {
                        Some(CacheControl::Ephemeral1h)
                    },
                }],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            });
        }
        req.turns = turns;
        let body = payload(&req).unwrap();
        // Six explicit markers collapse to the newest four (t2..t5), so the
        // two oldest 1h tags disappear instead of erroring the request.
        let markers: Vec<String> = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .filter_map(|block| block["cache_control"]["ttl"].as_str().map(str::to_owned))
            .collect();
        assert_eq!(markers, vec!["1h", "1h", "5m", "5m"]);
        // Once a 5m marker appears on the wire, no longer-lived 1h marker
        // may follow it.
        let serialized = body.to_string();
        let first_5m = serialized.find("\"ttl\":\"5m\"").expect("5m marker");
        assert!(!serialized[first_5m..].contains("\"ttl\":\"1h\""));
    }

    #[tokio::test]
    async fn local_http_stream_handles_split_sse_and_forwards_auth_headers() {
        let events = [
            json!({"type":"message_start","message":{"id":"msg_local","usage":{"input_tokens":3}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello 🦀"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}),
            json!({"type":"message_stop"}),
        ].iter().map(|event| format!("data: {event}\r\n\r\n")).collect();
        let (base, server) = mock_http(events, "text/event-stream").await;
        let mut req = request();
        req.target.base_url = Some(base);
        req.target
            .custom_headers
            .insert("x-athena-test".into(), "custom-value".into());
        let adapter = AnthropicMessagesAdapter::default();
        let output: Vec<_> = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            adapter
                .stream_with_key(req, Some("test-key"))
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        })
        .await
        .unwrap();
        assert!(output.contains(&StreamDelta::TextDelta {
            delta: "hello 🦀".into()
        }));
        assert!(output.contains(&StreamDelta::ResponseMeta {
            response_id: Some("msg_local".into()),
            stop_reason: "end_turn".into()
        }));
        let captured = server.await.unwrap();
        assert!(captured.starts_with("POST /v1/messages "));
        let lower = captured.to_ascii_lowercase();
        assert!(lower.contains("x-api-key: test-key"));
        assert!(lower.contains("anthropic-version: 2023-06-01"));
        assert!(lower.contains("anthropic-beta: context-management-2025-06-27,compact-2026-01-12"));
        assert!(lower.contains("x-athena-test: custom-value"));
    }

    #[tokio::test]
    async fn local_http_compaction_returns_native_signature() {
        let response = json!({"content":[{"type":"compaction","content":"opaque","signature":"signed-local"}],"tokens_saved":10}).to_string();
        let (base, server) = mock_http(response, "application/json").await;
        let mut req = request();
        req.target.base_url = Some(base);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            AnthropicMessagesAdapter::default().compact_with_key(req, Some("test-key")),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            result.compacted_block,
            ContentBlock::Compaction {
                payload: "opaque".into(),
                signature: Some("signed-local".into())
            }
        );
        let captured = server.await.unwrap();
        let body: Value = serde_json::from_str(captured.split_once("\r\n\r\n").unwrap().1).unwrap();
        assert_eq!(body["stream"], false);
        assert_eq!(
            body["context_management"]["edits"][0]["type"],
            "compact_20260112"
        );
    }
}
