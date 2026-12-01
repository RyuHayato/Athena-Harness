use crate::{sse, transport, vault::TokenPricing};
use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, ContentBlock, ConversationTurn, DeltaStream, DiscoveredModel,
    ModelInvocationRequest, ProviderAdapter, StreamDelta, TurnRole, WireProtocol,
};
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// Compaction responses carry opaque state; bound the body read defensively
/// against broken or hostile content-length claims.
const MAX_COMPACT_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Default)]
pub struct SamplingOptions {
    pub temperature: Option<f64>,
    pub top_p: Option<f64>,
    pub logprobs: Option<bool>,
}

#[derive(Clone)]
pub struct OpenaiResponsesAdapter {
    client: Client,
    sampling: SamplingOptions,
}
impl OpenaiResponsesAdapter {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            sampling: SamplingOptions::default(),
        }
    }
    pub fn with_sampling(mut self, sampling: SamplingOptions) -> Self {
        self.sampling = sampling;
        self
    }
    pub fn payload(&self, req: &ModelInvocationRequest) -> Result<Value, AthenaError> {
        let mut body = payload(req)?;
        if req.target.reasoning_effort.is_none() && !req.target.model_id.starts_with("gpt-6") {
            if let Some(v) = self.sampling.temperature {
                body["temperature"] = json!(v);
            }
            if let Some(v) = self.sampling.top_p {
                body["top_p"] = json!(v);
            }
            if let Some(v) = self.sampling.logprobs {
                body["logprobs"] = json!(v);
            }
        }
        Ok(body)
    }
    pub async fn stream_with_key(
        &self,
        req: ModelInvocationRequest,
        key: Option<&str>,
    ) -> Result<DeltaStream, AthenaError> {
        if req.target.wire_protocol != self.wire_protocol() {
            return Err(AthenaError::Config(
                "Responses adapter requires a Responses target".into(),
            ));
        }
        let body = self.payload(&req)?;
        let response = transport::post(
            &self.client,
            &req,
            "/v1/responses",
            "https://api.openai.com",
            key,
            &body,
            &[],
        )
        .await?;
        let mut parser = ResponsesParser::new(req.target.model_id.clone(), req.target.service_tier);
        Ok(sse::json_stream(response, move |event| parser.parse(event)))
    }
    pub async fn compact_with_key(
        &self,
        req: ModelInvocationRequest,
        key: Option<&str>,
    ) -> Result<CompactionResult, AthenaError> {
        if req.target.wire_protocol != self.wire_protocol() {
            return Err(AthenaError::Config(
                "Responses adapter requires a Responses target".into(),
            ));
        }
        // Compaction replaces exactly the turns it received; pinned turns must
        // stay out of both the compacted payload and `replaced_turn_ids`.
        let mut req = req;
        req.turns.retain(|turn| !turn.pinned);
        let mut body = payload(&req)?;
        for name in [
            "stream",
            "store",
            "include",
            "tools",
            "reasoning",
            "service_tier",
            "max_output_tokens",
            "previous_response_id",
        ] {
            body.as_object_mut().expect("object").remove(name);
        }
        let response = transport::post(
            &self.client,
            &req,
            "/v1/responses/compact",
            "https://api.openai.com",
            key,
            &body,
            &[],
        )
        .await?;
        let value =
            transport::read_json_body(response, MAX_COMPACT_BODY_BYTES, "Responses compaction")
                .await?;
        parse_compaction(&req, &value)
    }
}
impl Default for OpenaiResponsesAdapter {
    fn default() -> Self {
        Self::new(transport::default_client())
    }
}

/// Call ids with exactly one preceding `ToolUse` and exactly one following
/// `ToolResult` in transcript order. The Responses API requires strict ordered
/// 1:1 call/result pairs; anything else projects as portable text.
fn strictly_paired_call_ids(turns: &[ConversationTurn]) -> HashSet<String> {
    let mut call_count: HashMap<&str, usize> = HashMap::new();
    let mut result_count: HashMap<&str, usize> = HashMap::new();
    let mut outstanding: HashSet<&str> = HashSet::new();
    let mut paired: HashSet<String> = HashSet::new();
    for turn in turns {
        for block in &turn.blocks {
            match block {
                ContentBlock::ToolUse { id, name, args } if !id.is_empty() => {
                    *call_count.entry(id.as_str()).or_default() += 1;
                    if turn.role == TurnRole::Assistant && !name.is_empty() && args.is_object() {
                        outstanding.insert(id.as_str());
                    }
                }
                ContentBlock::ToolResult {
                    tool_call_id, ..
                } if !tool_call_id.is_empty() => {
                    *result_count.entry(tool_call_id.as_str()).or_default() += 1;
                    if outstanding.contains(tool_call_id.as_str()) {
                        paired.insert(tool_call_id.clone());
                    }
                }
                _ => {}
            }
        }
    }
    paired.retain(|id| call_count.get(id.as_str()) == Some(&1) && result_count.get(id.as_str()) == Some(&1));
    paired
}

/// Render the static prompt identity for the `instructions` field so stateless
/// replays and compaction never bake the system prompt into `input`.
fn static_instructions(req: &ModelInvocationRequest) -> Result<String, AthenaError> {
    let mut parts = Vec::with_capacity(req.static_system_blocks.len());
    for block in &req.static_system_blocks {
        match block {
            ContentBlock::Text { text, .. } => parts.push(text.clone()),
            other => parts.push(serde_json::to_string(other)?),
        }
    }
    Ok(parts.join("\n\n"))
}

fn native_reasoning(role: TurnRole, content: &str) -> bool {
    role == TurnRole::Assistant
        && !content.starts_with(crate::anthropic_messages::REDACTED_THINKING_TAG)
}

fn text_message(role: TurnRole, text: &str) -> Value {
    json!({"role": role_name(role), "content": [{"type": if role == TurnRole::Assistant {"output_text"} else {"input_text"}, "text": text}]})
}

fn role_name(role: TurnRole) -> &'static str {
    match role {
        TurnRole::System => "system",
        TurnRole::Developer => "developer",
        TurnRole::Assistant => "assistant",
        TurnRole::User | TurnRole::Tool => "user",
    }
}

pub fn payload(req: &ModelInvocationRequest) -> Result<Value, AthenaError> {
    let mut input = Vec::new();
    let paired_calls = strictly_paired_call_ids(&req.turns);
    for turn in &req.turns {
        // Unsigned thinking summaries fold into the native reasoning item when
        // the same assistant turn carries decryptable state; alone they stay
        // portable so foreign reasoning is never lost.
        let fold_summaries = turn.role == TurnRole::Assistant
            && turn
                .blocks
                .iter()
                .any(|block| matches!(block, ContentBlock::EncryptedReasoning { encrypted_content } if native_reasoning(turn.role, encrypted_content)));
        let mut pending_summaries: Vec<String> = if fold_summaries {
            turn.blocks
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Thinking {
                        text,
                        signature: None,
                    } => Some(text.clone()),
                    _ => None,
                })
                .collect()
        } else {
            Vec::new()
        };
        let mut summary_emitted = false;
        for block in &turn.blocks {
            if fold_summaries
                && matches!(
                    block,
                    ContentBlock::Thinking {
                        signature: None,
                        ..
                    }
                )
            {
                continue;
            }
            if let ContentBlock::EncryptedReasoning { encrypted_content } = block {
                if native_reasoning(turn.role, encrypted_content)
                    && !summary_emitted
                    && !pending_summaries.is_empty()
                {
                    let summaries: Vec<Value> = std::mem::take(&mut pending_summaries)
                        .into_iter()
                        .map(|text| json!({"type": "summary_text", "text": text}))
                        .collect();
                    input.push(json!({"type": "reasoning", "encrypted_content": encrypted_content,
                        "summary": summaries}));
                    summary_emitted = true;
                    continue;
                }
            }
            let paired = match block {
                ContentBlock::ToolUse { id, .. } => {
                    turn.role == TurnRole::Assistant && paired_calls.contains(id)
                }
                ContentBlock::ToolResult { tool_call_id, .. } => paired_calls.contains(tool_call_id),
                _ => true,
            };
            if paired {
                append_block(&mut input, turn.role, block)?;
            } else {
                // Already serialized portable state is text, not image markup.
                input.push(text_message(turn.role, &serde_json::to_string(block)?));
            }
        }
    }
    let tools: Vec<Value> = req.tools.iter().map(|t| json!({"type":"function", "name":t.name, "description":t.description, "parameters":t.input_schema})).collect();
    let mut body = json!({"model":req.target.model_id, "input":input, "tools":tools, "stream":true,
        "store":req.store, "include":["reasoning.encrypted_content"], "max_output_tokens":req.target.max_output_tokens});
    let instructions = static_instructions(req)?;
    if !instructions.is_empty() {
        body["instructions"] = json!(instructions);
    }
    if let Some(effort) = req.target.reasoning_effort {
        body["reasoning"] = json!({"effort":effort.as_api_str(), "summary":"auto"});
    }
    if let Some(tier) = req.target.service_tier {
        body["service_tier"] = json!(tier.as_api_str());
    }
    if req.store {
        if let Some(id) = &req.previous_response_id {
            body["previous_response_id"] = json!(id);
        }
    }
    Ok(body)
}

fn append_block(
    input: &mut Vec<Value>,
    role: TurnRole,
    block: &ContentBlock,
) -> Result<(), AthenaError> {
    let text_message = |text: &str| text_message(role, text);
    match block {
        ContentBlock::Text { text, .. } if matches!(role, TurnRole::User | TurnRole::Tool) => {
            // User-side text may carry inline multimodal assets: project the
            // recognized markers into native `input_image` parts and keep
            // every other byte of the original text verbatim.
            let segments = crate::multimodal::split_at_images(text);
            if crate::multimodal::is_plain_text(&segments) {
                input.push(text_message(text));
            } else {
                let content: Vec<Value> = segments
                    .into_iter()
                    .map(|segment| match segment {
                        crate::multimodal::TextSegment::Text(text) => {
                            json!({"type":"input_text", "text":text})
                        }
                        crate::multimodal::TextSegment::Image(image) => json!({
                            "type":"input_image",
                            "image_url": format!("data:{};base64,{}", image.media_type, image.data_base64)
                        }),
                    })
                    .collect();
                input.push(json!({"role":role_name(role), "content":content}));
            }
        }
        ContentBlock::Text { text, .. } => input.push(text_message(text)),
        ContentBlock::Thinking { text, signature } => input.push(text_message(&json!({"thinking":text,"signature":signature}).to_string())),
        ContentBlock::EncryptedReasoning { encrypted_content } if !native_reasoning(role, encrypted_content) => input.push(text_message(&serde_json::to_string(block)?)),
        ContentBlock::EncryptedReasoning { encrypted_content } => input.push(json!({"type":"reasoning", "encrypted_content":encrypted_content, "summary":[]})),
        ContentBlock::Compaction { payload, signature:Some(signature) } => input.push(text_message(&json!({"compaction":payload,"signature":signature}).to_string())),
        ContentBlock::Compaction { payload, signature:None } => {
            if let Ok(value) = serde_json::from_str::<Value>(payload) {
                if let Some(items) = value.as_array().filter(|items|items.iter().any(is_opaque_state)) { input.extend(items.iter().cloned()); }
                else if is_opaque_state(&value) { input.push(value); }
                else { input.push(text_message(payload)); }
            } else { input.push(text_message(payload)); }
        }
        ContentBlock::ToolUse { id, name, args } => input.push(json!({"type":"function_call", "call_id":id, "name":name, "arguments":serde_json::to_string(args)?})),
        ContentBlock::ToolResult { tool_call_id, content, .. } => input.push(json!({"type":"function_call_output", "call_id":tool_call_id, "output":content})),
    }
    Ok(())
}

fn is_opaque_state(item: &Value) -> bool {
    matches!(item["type"].as_str(), Some("reasoning" | "compaction"))
        && item["encrypted_content"].is_string()
}

pub fn parse_compaction(
    req: &ModelInvocationRequest,
    value: &Value,
) -> Result<CompactionResult, AthenaError> {
    let output = value
        .get("output")
        .and_then(Value::as_array)
        .ok_or_else(|| AthenaError::Protocol("Responses compaction omitted output items".into()))?;
    if !output.iter().any(|item| {
        matches!(item["type"].as_str(), Some("compaction" | "reasoning"))
            && item["encrypted_content"].is_string()
    }) {
        return Err(AthenaError::Protocol(
            "Responses compaction omitted encrypted state".into(),
        ));
    }
    // Keep the complete array, including typed compaction items and retained
    // messages. It is sent back byte-for-byte at the JSON value level.
    let compacted_block = ContentBlock::Compaction {
        payload: serde_json::to_string(output)?,
        signature: None,
    };
    let before = value
        .pointer("/usage/input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let after = value
        .pointer("/usage/output_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Ok(CompactionResult {
        compacted_block,
        replaced_turn_ids: req
            .turns
            .iter()
            .filter(|t| !t.pinned)
            .map(|t| t.id.clone())
            .collect(),
        tokens_saved: before.saturating_sub(after) as usize,
    })
}

pub struct ResponsesParser {
    model: String,
    tier: Option<athena_contract::ServiceTier>,
    calls: HashMap<String, Value>,
    /// `response.function_call_arguments.delta` fragments per item id (or
    /// output index when the provider omits ids).
    call_args: HashMap<String, String>,
    emitted_calls: HashSet<String>,
    encrypted: HashSet<String>,
    text_emitted: HashMap<(String, usize), String>,
    thinking_emitted: HashMap<(String, usize), String>,
}
impl ResponsesParser {
    pub fn new(model: String, tier: Option<athena_contract::ServiceTier>) -> Self {
        Self {
            model,
            tier,
            calls: HashMap::new(),
            call_args: HashMap::new(),
            emitted_calls: HashSet::new(),
            encrypted: HashSet::new(),
            text_emitted: HashMap::new(),
            thinking_emitted: HashMap::new(),
        }
    }
    fn item(
        &mut self,
        item: &Value,
        index: usize,
        partial: bool,
        events: &mut Vec<StreamDelta>,
    ) -> Result<(), AthenaError> {
        let item_id = item["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("output-{index}"));
        match item["type"].as_str().unwrap_or("") {
            "function_call" => {
                // Never dispatch a truncated function, even if its partial
                // arguments happen to be syntactically valid JSON.
                if matches!(item["status"].as_str(), Some("incomplete" | "in_progress")) {
                    return Ok(());
                }
                let cached = self.calls.get(&item_id);
                let field = |name: &str| {
                    item[name].as_str().filter(|s| !s.is_empty()).or_else(|| {
                        cached
                            .and_then(|v| v[name].as_str())
                            .filter(|s| !s.is_empty())
                    })
                };
                let Some(id) = field("call_id").or_else(|| field("id")) else {
                    return if partial {
                        Ok(())
                    } else {
                        Err(AthenaError::Protocol("function call omitted id".into()))
                    };
                };
                if self.emitted_calls.contains(id) {
                    return Ok(());
                }
                let Some(name) = field("name") else {
                    return if partial {
                        Ok(())
                    } else {
                        Err(AthenaError::Protocol("function call omitted name".into()))
                    };
                };
                let explicit = item
                    .get("arguments")
                    .filter(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.trim().is_empty()))
                    .or_else(|| {
                        cached.and_then(|v| v.get("arguments")).filter(|v| {
                            !v.is_null() && v.as_str().is_none_or(|s| !s.trim().is_empty())
                        })
                    });
                let args = match explicit {
                    Some(obj @ Value::Object(_)) => Some(obj.clone()),
                    // A zero-argument call may stream the literal `null`; it
                    // dispatches as an empty object instead of failing the
                    // whole stream with a protocol error.
                    Some(Value::String(raw)) => serde_json::from_str::<Value>(raw)
                        .map(|value| if value.is_null() { json!({}) } else { value })
                        .ok(),
                    Some(_) => None,
                    None => match self
                        .call_args
                        .get(&item_id)
                        .filter(|s| !s.trim().is_empty())
                    {
                        Some(raw) => serde_json::from_str::<Value>(raw)
                            .map(|value| if value.is_null() { json!({}) } else { value })
                            .ok(),
                        None if !partial => Some(json!({})),
                        None => None,
                    },
                };
                let Some(args) = args.filter(Value::is_object) else {
                    return if partial {
                        Ok(())
                    } else {
                        Err(AthenaError::Protocol(
                            "function arguments must be a JSON object".into(),
                        ))
                    };
                };
                events.push(StreamDelta::ToolCall {
                    id: id.into(),
                    name: name.into(),
                    args,
                });
                self.emitted_calls.insert(id.into());
            }
            "reasoning" | "compaction" => {
                if let Some(content) = item["encrypted_content"].as_str() {
                    if self.encrypted.insert(content.into()) {
                        events.push(StreamDelta::EncryptedReasoning {
                            encrypted_content: content.into(),
                        });
                    }
                }
                if let Some(summary) = item["summary"].as_array() {
                    for (index, part) in summary.iter().enumerate() {
                        if let Some(text) = part["text"].as_str() {
                            if let Some(delta) = snapshot_suffix(
                                &mut self.thinking_emitted,
                                (item_id.clone(), index),
                                text,
                            )? {
                                events.push(StreamDelta::ThinkingDelta {
                                    delta,
                                    signature: None,
                                });
                            }
                        }
                    }
                }
            }
            "message" => {
                if let Some(content) = item["content"].as_array() {
                    for (index, block) in content.iter().enumerate() {
                        if let Some(text) =
                            block["text"].as_str().or_else(|| block["refusal"].as_str())
                        {
                            if let Some(delta) = snapshot_suffix(
                                &mut self.text_emitted,
                                (item_id.clone(), index),
                                text,
                            )? {
                                events.push(StreamDelta::TextDelta { delta });
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
    pub fn parse(&mut self, value: Value) -> Result<Vec<StreamDelta>, AthenaError> {
        let mut events = Vec::new();
        match value["type"].as_str().unwrap_or("") {
            "response.output_text.done" | "response.refusal.done" => {
                let key = event_text_key(&value, "content_index");
                if let Some(text) = value["text"].as_str().or_else(|| value["refusal"].as_str()) {
                    if let Some(delta) = snapshot_suffix(&mut self.text_emitted, key, text)? {
                        events.push(StreamDelta::TextDelta { delta });
                    }
                }
            }
            "response.reasoning_summary_text.done" => {
                let key = event_text_key(&value, "summary_index");
                if let Some(text) = value["text"].as_str() {
                    if let Some(delta) = snapshot_suffix(&mut self.thinking_emitted, key, text)? {
                        events.push(StreamDelta::ThinkingDelta {
                            delta,
                            signature: None,
                        });
                    }
                }
            }
            "response.output_text.delta" | "response.refusal.delta" => {
                let key = event_text_key(&value, "content_index");
                self.text_emitted
                    .entry(key)
                    .or_default()
                    .push_str(value["delta"].as_str().unwrap_or(""));
                events.push(StreamDelta::TextDelta {
                    delta: value["delta"].as_str().unwrap_or("").into(),
                });
            }
            "response.reasoning_summary_text.delta" => {
                let key = event_text_key(&value, "summary_index");
                let delta = value["delta"].as_str().unwrap_or("");
                self.thinking_emitted
                    .entry(key)
                    .or_default()
                    .push_str(delta);
                events.push(StreamDelta::ThinkingDelta {
                    delta: delta.into(),
                    signature: None,
                });
            }
            "response.output_item.added" => {
                let item = &value["item"];
                if item["type"] == "function_call" {
                    let key = item["id"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .map(str::to_owned)
                        .unwrap_or_else(|| event_call_key(&value));
                    self.calls.insert(key, item.clone());
                }
            }
            "response.output_item.done" => self.item(
                &value["item"],
                value["output_index"].as_u64().unwrap_or(0) as usize,
                false,
                &mut events,
            )?,
            "response.function_call_arguments.delta" => {
                let fragment = value["delta"].as_str().unwrap_or("");
                let key = event_call_key(&value);
                let accumulated = self.call_args.entry(key).or_default();
                if accumulated.len().saturating_add(fragment.len()) > 16 * 1024 * 1024 {
                    return Err(AthenaError::Protocol(
                        "Responses tool arguments exceeded 16 MiB".into(),
                    ));
                }
                accumulated.push_str(fragment);
            }
            "response.function_call_arguments.done" => {
                let key = event_call_key(&value);
                let index = value["output_index"].as_u64().unwrap_or(0) as usize;
                let mut item = self.calls.remove(&key).unwrap_or_else(|| {
                    json!({
                        "type":"function_call", "id":value["item_id"]
                    })
                });
                for name in ["arguments", "name", "call_id"] {
                    if let Some(v) = value.get(name).filter(|v| !v.is_null()) {
                        item[name] = v.clone();
                    }
                }
                // An added item is initially in_progress. arguments.done seals
                // its arguments but must not invent a call_id from the item id.
                item.as_object_mut()
                    .expect("function item")
                    .remove("status");
                if item["name"].as_str().is_some_and(|s| !s.is_empty())
                    && item["call_id"].as_str().is_some_and(|s| !s.is_empty())
                {
                    // A length-limited stream may still send arguments.done
                    // with partial JSON. Defer unresolved calls to item.done.
                    self.item(&item, index, true, &mut events)?;
                }
                self.calls.insert(key, item);
            }
            // An incomplete response is a finished partial turn: flush the
            // output items and usage instead of surfacing a retryable error.
            "response.completed" | "response.incomplete" => {
                let incomplete = value["type"] == "response.incomplete";
                let response = &value["response"];
                if let Some(output) = response["output"].as_array() {
                    for (index, item) in output.iter().enumerate() {
                        self.item(item, index, incomplete, &mut events)?;
                    }
                }
                let usage = &response["usage"];
                if usage.is_object() {
                    let input = usage["input_tokens"].as_u64().unwrap_or(0);
                    let output = usage["output_tokens"].as_u64().unwrap_or(0);
                    let cached = usage
                        .pointer("/input_tokens_details/cached_tokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let cost = TokenPricing::for_model(&self.model)
                        .map(|pricing| pricing.cost_usd(input, cached, output, self.tier))
                        .unwrap_or(0.0);
                    events.push(StreamDelta::Usage {
                        input_tokens: input,
                        output_tokens: output,
                        cached_input_tokens: cached,
                        cost_usd: cost,
                    });
                }
                let stop_reason = if incomplete {
                    response["incomplete_details"]["reason"]
                        .as_str()
                        .unwrap_or("incomplete")
                        .to_owned()
                } else {
                    response["status"].as_str().unwrap_or("completed").to_owned()
                };
                events.push(StreamDelta::ResponseMeta {
                    response_id: response["id"].as_str().map(str::to_string),
                    stop_reason,
                });
            }
            "error" | "response.failed" => {
                // `response.failed` nests the error under the response object.
                let error = if value["error"].is_object() {
                    &value["error"]
                } else {
                    &value["response"]["error"]
                };
                let message = error["message"]
                    .as_str()
                    .or_else(|| value["message"].as_str())
                    .unwrap_or("stream terminated");
                let kind = error["type"]
                    .as_str()
                    .or_else(|| error["code"].as_str())
                    .or_else(|| value["code"].as_str());
                let status = match kind {
                    Some("invalid_request_error") | Some("context_length_exceeded") => Some(400),
                    Some("rate_limit_exceeded") => Some(429),
                    _ => None,
                };
                return Err(AthenaError::Provider {
                    provider: "openai".into(),
                    status,
                    retry_after_secs: None,
                    message: format!("stream failed: {message}"),
                });
            }
            _ => {}
        }
        Ok(events)
    }
}

/// Delta events without a usable `item_id` key on the output index so
/// parallel tool calls never collide on the empty string.
fn event_call_key(value: &Value) -> String {
    match value["item_id"].as_str().filter(|id| !id.is_empty()) {
        Some(id) => id.to_owned(),
        None => format!("output-{}", value["output_index"].as_u64().unwrap_or(0)),
    }
}

fn event_text_key(value: &Value, index_field: &str) -> (String, usize) {
    (
        event_call_key(value),
        value[index_field].as_u64().unwrap_or(0) as usize,
    )
}
fn snapshot_suffix(
    map: &mut HashMap<(String, usize), String>,
    key: (String, usize),
    text: &str,
) -> Result<Option<String>, AthenaError> {
    let previous = map.entry(key).or_default();
    if text == previous {
        return Ok(None);
    }
    let suffix = text
        .strip_prefix(previous.as_str())
        .ok_or_else(|| {
            AthenaError::Protocol("provider snapshot conflicts with delivered text".into())
        })?
        .to_owned();
    *previous = text.into();
    Ok((!suffix.is_empty()).then_some(suffix))
}

#[async_trait]
impl ProviderAdapter for OpenaiResponsesAdapter {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::OpenaiResponses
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
        let key = crate::vault::AuthVault::new().acquire("openai")?;
        let configured = transport::env_base_url(self.wire_protocol());
        let models = crate::discovery::discover_models(
            &self.client,
            base_url.or(configured.as_deref()),
            key.as_ref().map(|key| key.secret()),
            &Default::default(),
        )
        .await?;
        Ok(crate::discovery::into_contract_models(
            "openai",
            WireProtocol::OpenaiResponses,
            models,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request() -> ModelInvocationRequest {
        ModelInvocationRequest {
            research_mode: false,
            session_id: "s".into(),
            target: athena_contract::ModelTarget::gpt_6_1_sol_default(),
            static_system_blocks: vec![],
            tools: vec![],
            turns: vec![],
            previous_response_id: None,
            store: false,
        }
    }
    #[test]
    fn sampling_guard_and_encrypted_roundtrip() {
        let mut req = request();
        req.turns.push(athena_contract::ConversationTurn {
            id: "r".into(),
            parent_id: None,
            role: TurnRole::Assistant,
            blocks: vec![ContentBlock::EncryptedReasoning {
                encrypted_content: "opaque+/=\n".into(),
            }],
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        });
        let adapter = OpenaiResponsesAdapter::default().with_sampling(SamplingOptions {
            temperature: Some(0.7),
            top_p: Some(0.9),
            logprobs: Some(true),
        });
        let body = adapter.payload(&req).unwrap();
        for name in ["temperature", "top_p", "logprobs"] {
            assert!(body.get(name).is_none());
        }
        assert_eq!(body["input"][0]["encrypted_content"], "opaque+/=\n");
        assert_eq!(body["reasoning"]["summary"], "auto");
        assert_eq!(body["store"], false);
        req.target.reasoning_effort = None;
        assert!(adapter.payload(&req).unwrap().get("temperature").is_none());
        req.target.model_id = "legacy".into();
        assert_eq!(adapter.payload(&req).unwrap()["temperature"], 0.7);
    }
    #[test]
    fn function_done_deduplicates_and_reasoning_is_retained() {
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        parser.parse(json!({"type":"response.output_item.added","item":{"type":"function_call","id":"i","call_id":"c","name":"tool"}})).unwrap();
        let events = parser.parse(json!({"type":"response.function_call_arguments.done","item_id":"i","arguments":"{\"x\":1}"})).unwrap();
        assert_eq!(events.len(), 1);
        assert!(parser.parse(json!({"type":"response.output_item.done","item":{"type":"function_call","call_id":"c","name":"tool","arguments":"{\"x\":1}"}})).unwrap().is_empty());
        assert!(matches!(parser.parse(json!({"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"abc"}})).unwrap()[0],StreamDelta::EncryptedReasoning{..}));
    }
    #[test]
    fn compact_output_items_survive_as_typed_input() {
        let req = request();
        let output = json!([{ "type":"compaction","encrypted_content":"sealed" },{"role":"user","content":"keep"}]);
        let result = parse_compaction(&req, &json!({"output":output})).unwrap();
        let mut input = vec![];
        append_block(&mut input, TurnRole::Assistant, &result.compacted_block).unwrap();
        assert_eq!(json!(input), output);
    }

    #[test]
    fn item_snapshots_emit_each_part_once_and_recover_unstreamed_suffix() {
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        let first =
            json!({"id":"m1","type":"message","content":[{"type":"output_text","text":"first"}]});
        let second =
            json!({"id":"m2","type":"message","content":[{"type":"output_text","text":"second"}]});
        let third =
            json!({"id":"m3","type":"message","content":[{"type":"output_text","text":"third"}]});
        let mut events=parser.parse(json!({"type":"response.output_text.delta","item_id":"m1","content_index":0,"delta":"fi"})).unwrap();
        events.extend(
            parser
                .parse(json!({"type":"response.output_item.done","item":first}))
                .unwrap(),
        );
        events.extend(
            parser
                .parse(json!({"type":"response.output_item.done","item":second}))
                .unwrap(),
        );
        events.extend(
            parser
                .parse(
                    json!({"type":"response.completed","response":{"output":[first,second,third]}}),
                )
                .unwrap(),
        );
        let text: String = events
            .iter()
            .filter_map(|e| {
                if let StreamDelta::TextDelta { delta } = e {
                    Some(delta.as_str())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(text, "firstsecondthird");
    }

    #[test]
    fn foreign_signatures_and_json_summaries_do_not_become_native_items() {
        let mut input = vec![];
        for block in [
            ContentBlock::Thinking {
                text: "think".into(),
                signature: Some("signed".into()),
            },
            ContentBlock::Compaction {
                payload: "{\"type\":\"summary\"}".into(),
                signature: Some("seal".into()),
            },
            ContentBlock::Compaction {
                payload: "[{\"role\":\"user\",\"content\":\"summary\"}]".into(),
                signature: None,
            },
        ] {
            append_block(&mut input, TurnRole::Assistant, &block).unwrap();
        }
        assert!(input.iter().all(|i| i["role"] == "assistant"));
        assert!(input[0]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("signed"));
        assert!(input[1]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("seal"));
    }

    const WAVE3_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

    #[test]
    fn user_text_with_data_uri_projects_native_input_image_parts() {
        let mut req = request();
        req.turns.push(athena_contract::ConversationTurn {
            id: "u1".into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![
                ContentBlock::Text {
                    text: format!("before data:image/png;base64,{WAVE3_PNG} after"),
                    cache_control: None,
                },
                ContentBlock::Text {
                    text: format!("<attachment media_type=\"image/jpeg\" data=\"{WAVE3_PNG}\"/>"),
                    cache_control: None,
                },
                ContentBlock::Text {
                    text: "plain words only".into(),
                    cache_control: None,
                },
            ],
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        });
        let body = payload(&req).unwrap();
        let input = body["input"].as_array().unwrap();
        let first = &input[0]["content"];
        assert_eq!(first.as_array().unwrap().len(), 3);
        assert_eq!(first[0]["type"], "input_text");
        assert_eq!(first[0]["text"], "before ");
        assert_eq!(first[1]["type"], "input_image");
        assert_eq!(
            first[1]["image_url"],
            format!("data:image/png;base64,{WAVE3_PNG}")
        );
        assert_eq!(first[2]["type"], "input_text");
        assert_eq!(first[2]["text"], " after");
        let second = &input[1]["content"];
        assert_eq!(second.as_array().unwrap().len(), 1);
        assert_eq!(second[0]["type"], "input_image");
        assert_eq!(
            second[0]["image_url"],
            format!("data:image/jpeg;base64,{WAVE3_PNG}")
        );
        // Ordinary text remains a byte-identical single input_text part.
        let third = &input[2]["content"];
        assert_eq!(third.as_array().unwrap().len(), 1);
        assert_eq!(third[0]["type"], "input_text");
        assert_eq!(third[0]["text"], "plain words only");
    }

    #[test]
    fn assistant_text_and_embedded_state_never_project_images() {
        let mut req = request();
        let inline = format!("assistant sees data:image/png;base64,{WAVE3_PNG} inline");
        req.turns.push(athena_contract::ConversationTurn {
            id: "a1".into(),
            parent_id: None,
            role: TurnRole::Assistant,
            blocks: vec![ContentBlock::Text {
                text: inline.clone(),
                cache_control: None,
            }],
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        });
        let body = payload(&req).unwrap();
        let content = &body["input"][0]["content"];
        assert_eq!(content.as_array().unwrap().len(), 1);
        assert_eq!(content[0]["type"], "output_text");
        assert_eq!(content[0]["text"], inline);
    }

    #[test]
    fn static_blocks_ride_instructions_and_compaction_excludes_pinned_turns() {
        let mut req = request();
        req.static_system_blocks = vec![ContentBlock::Text {
            text: "stable persona".into(),
            cache_control: None,
        }];
        let mut pinned = athena_contract::ConversationTurn {
            id: "pinned".into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: "critical".into(),
                cache_control: None,
            }],
            created_at: chrono::Utc::now(),
            pinned: true,
            folded_into_turn_id: None,
        };
        req.turns = vec![
            pinned.clone(),
            athena_contract::ConversationTurn {
                id: "old".into(),
                parent_id: None,
                role: TurnRole::User,
                blocks: vec![ContentBlock::Text {
                    text: "history".into(),
                    cache_control: None,
                }],
                created_at: chrono::Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            },
        ];
        let body = payload(&req).unwrap();
        assert_eq!(body["instructions"], "stable persona");
        let input = body["input"].as_array().unwrap();
        assert!(!serde_json::to_string(&input)
            .unwrap()
            .contains("stable persona"));
        // Full generation requests keep the pinned turn and the anchor.
        assert_eq!(input.len(), 2);

        // Compaction replaces exactly what it saw: pinned turns stay out of
        // both the payload and `replaced_turn_ids`.
        let mut compact = req.clone();
        compact.turns.retain(|turn| !turn.pinned);
        let compact_body = payload(&compact).unwrap();
        let compact_input = compact_body["input"].as_array().unwrap();
        assert_eq!(compact_input.len(), 1);
        assert!(!serde_json::to_string(&compact_input).unwrap().contains("critical"));
        let result = parse_compaction(&compact, &json!({"output":[{"type":"compaction","encrypted_content":"sealed"}]})).unwrap();
        assert_eq!(result.replaced_turn_ids, vec!["old"]);
        let _ = &mut pinned;
    }

    #[test]
    fn unsigned_thinking_folds_into_the_reasoning_summary() {
        let mut req = request();
        req.turns.push(athena_contract::ConversationTurn {
            id: "r".into(),
            parent_id: None,
            role: TurnRole::Assistant,
            blocks: vec![
                ContentBlock::EncryptedReasoning {
                    encrypted_content: "opaque==".into(),
                },
                ContentBlock::Thinking {
                    text: "why I chose plan B".into(),
                    signature: None,
                },
                // Signed foreign thinking stays portable text.
                ContentBlock::Thinking {
                    text: "sealed thought".into(),
                    signature: Some("sig==".into()),
                },
            ],
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        });
        let body = payload(&req).unwrap();
        let input = body["input"].as_array().unwrap();
        assert_eq!(input.len(), 2);
        let reasoning = &input[0];
        assert_eq!(reasoning["type"], "reasoning");
        assert_eq!(reasoning["encrypted_content"], "opaque==");
        assert_eq!(
            reasoning["summary"],
            json!([{"type":"summary_text","text":"why I chose plan B"}])
        );
        // The unsigned summary must not leak as assistant output_text JSON.
        for item in input {
            if item["type"] == "message" {
                for part in item["content"].as_array().unwrap() {
                    assert_ne!(part["type"], "output_text");
                    assert_ne!(part["text"], "why I chose plan B");
                }
            }
        }
        assert!(serde_json::to_string(&input).unwrap().contains("sealed thought"));
        // Without decryptable state in the turn, unsigned thinking stays
        // portable so foreign reasoning is never silently dropped.
        let mut portable = request();
        portable.turns.push(athena_contract::ConversationTurn {
            id: "p".into(),
            parent_id: None,
            role: TurnRole::Assistant,
            blocks: vec![ContentBlock::Thinking {
                text: "foreign only".into(),
                signature: None,
            }],
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        });
        let portable_body = payload(&portable).unwrap();
        assert!(serde_json::to_string(&portable_body["input"])
            .unwrap()
            .contains("foreign only"));
    }

    #[test]
    fn strictly_paired_tool_transactions_survive_and_orphans_project_as_text() {
        let turn = |id: &str, role, blocks| athena_contract::ConversationTurn {
            id: id.into(),
            parent_id: None,
            role,
            blocks,
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        };
        // A clean ordered 1:1 transaction survives natively; an unordered
        // result and an unmatched call project as portable text.
        let mut req = request();
        req.turns = vec![
            turn(
                "bad",
                TurnRole::User,
                vec![ContentBlock::ToolResult {
                    tool_call_id: "late".into(),
                    tool_name: "lookup".into(),
                    content: "orphan result".into(),
                    is_error: false,
                    cache_control: None,
                }],
            ),
            turn(
                "call",
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "good".into(),
                    name: "lookup".into(),
                    args: json!({"q":1}),
                }],
            ),
            turn(
                "result",
                TurnRole::User,
                vec![
                    ContentBlock::ToolResult {
                        tool_call_id: "good".into(),
                        tool_name: "lookup".into(),
                        content: "answer".into(),
                        is_error: false,
                        cache_control: None,
                    },
                ],
            ),
            turn(
                "solo",
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "future".into(),
                    name: "future_tool".into(),
                    args: json!({}),
                }],
            ),
        ];
        let body = payload(&req).unwrap();
        let input = body["input"].as_array().unwrap();
        let native: Vec<&Value> = input
            .iter()
            .filter(|item| {
                matches!(
                    item["type"].as_str(),
                    Some("function_call" | "function_call_output")
                )
            })
            .collect();
        assert_eq!(native.len(), 2);
        assert_eq!(native[0]["type"], "function_call");
        assert_eq!(native[0]["call_id"], "good");
        assert_eq!(native[1]["type"], "function_call_output");
        assert_eq!(native[1]["call_id"], "good");
        let serialized = serde_json::to_string(&input).unwrap();
        assert!(serialized.contains("orphan result"));
        assert!(serialized.contains("future"));

        // A duplicated call id breaks strict 1:1 pairing: no native items at
        // all, everything rides as portable text.
        let mut duplicated = request();
        duplicated.turns = vec![
            turn(
                "call",
                TurnRole::Assistant,
                vec![
                    ContentBlock::ToolUse {
                        id: "twice".into(),
                        name: "lookup".into(),
                        args: json!({"q":1}),
                    },
                    ContentBlock::ToolUse {
                        id: "twice".into(),
                        name: "lookup".into(),
                        args: json!({"q":2}),
                    },
                ],
            ),
            turn(
                "result",
                TurnRole::User,
                vec![ContentBlock::ToolResult {
                    tool_call_id: "twice".into(),
                    tool_name: "lookup".into(),
                    content: "answer".into(),
                    is_error: false,
                    cache_control: None,
                }],
            ),
        ];
        let duplicated_body = payload(&duplicated).unwrap();
        let duplicated_input = duplicated_body["input"].as_array().unwrap();
        assert!(duplicated_input.iter().all(|item| item["type"] != "function_call"));
        assert!(duplicated_input.iter().all(|item| item["type"] != "function_call_output"));
    }

    #[test]
    fn incomplete_responses_flush_partials_and_errors_map_statuses() {
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        let events = parser
            .parse(json!({
                "type":"response.incomplete",
                "response":{
                    "id":"resp-1",
                    "status":"incomplete",
                    "incomplete_details":{"reason":"max_output_tokens"},
                    "output":[
                        {"type":"message","id":"m1","content":[{"type":"output_text","text":"partial answer"}]},
                        {"type":"function_call","call_id":"c1","name":"lookup","arguments":"{\"q\":1}"}
                    ],
                    "usage":{"input_tokens":90,"output_tokens":40,"input_tokens_details":{"cached_tokens":30}}
                }
            }))
            .unwrap();
        assert!(events.contains(&StreamDelta::TextDelta {
            delta: "partial answer".into()
        }));
        assert!(events.contains(&StreamDelta::ToolCall {
            id: "c1".into(),
            name: "lookup".into(),
            args: json!({"q":1})
        }));
        assert!(matches!(
            events.iter().find(|delta| matches!(delta, StreamDelta::Usage { .. })),
            Some(StreamDelta::Usage {
                input_tokens: 90,
                output_tokens: 40,
                cached_input_tokens: 30,
                ..
            })
        ));
        assert!(events.contains(&StreamDelta::ResponseMeta {
            response_id: Some("resp-1".into()),
            stop_reason: "max_output_tokens".into(),
        }));

        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        for (event, expected) in [
            (
                json!({"type":"error","error":{"type":"invalid_request_error","message":"bad field"}}),
                Some(400),
            ),
            (
                json!({"type":"response.failed","response":{"error":{"code":"context_length_exceeded","message":"too long"}}}),
                Some(400),
            ),
            (
                json!({"type":"error","error":{"code":"rate_limit_exceeded","message":"slow down"}}),
                Some(429),
            ),
            (
                json!({"type":"error","error":{"message":"mystery failure"}}),
                None,
            ),
        ] {
            let error = parser.parse(event).unwrap_err();
            match error {
                AthenaError::Provider { status, message, .. } => {
                    assert_eq!(status, expected);
                    assert!(message.contains("stream failed"));
                }
                other => panic!("expected provider error, found {other:?}"),
            }
        }
    }

    #[test]
    fn redacted_thinking_and_malformed_transactions_stay_literal_across_provider_switch() {
        let mut req = request();
        let turn = |role, blocks| ConversationTurn {
            id: "test".into(),
            parent_id: None,
            role,
            blocks,
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        };
        let redaction = format!("{}sealed", crate::anthropic_messages::REDACTED_THINKING_TAG);
        req.turns = vec![
            turn(
                TurnRole::Assistant,
                vec![
                    ContentBlock::Thinking {
                        text: "an unsigned thought".into(),
                        signature: None,
                    },
                    ContentBlock::EncryptedReasoning {
                        encrypted_content: redaction.clone(),
                    },
                ],
            ),
            turn(
                TurnRole::User,
                vec![
                    ContentBlock::ToolUse {
                        id: "bad".into(),
                        name: "search".into(),
                        args: json!({}),
                    },
                    ContentBlock::ToolResult {
                        tool_call_id: "bad".into(),
                        tool_name: "search".into(),
                        content: "data:image/png;base64,AAAA".into(),
                        is_error: false,
                        cache_control: None,
                    },
                ],
            ),
        ];
        let body = payload(&req).unwrap();
        let input = body["input"].as_array().unwrap();
        assert_eq!(input.len(), 4);
        assert!(input.iter().all(
            |item| item.get("type").is_none() && item["content"].as_array().unwrap().len() == 1
        ));
        for (item, expected) in input.iter().zip([
            "an unsigned thought",
            redaction.as_str(),
            "search",
            "data:image/png;base64,AAAA",
        ]) {
            assert!(item["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains(expected));
        }
    }

    #[test]
    fn refusal_done_recovers_missing_text_without_repeating_the_terminal_snapshot() {
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        let mut out = parser
            .parse(json!({"type":"response.refusal.delta","item_id":"m1","delta":"Cannot"}))
            .unwrap();
        out.extend(parser.parse(json!({"type":"response.refusal.done","item_id":"m1","refusal":"Cannot comply."})).unwrap());
        out.extend(parser.parse(json!({"type":"response.completed","response":{"output":[{"id":"m1","type":"message","content":[{"type":"refusal","refusal":"Cannot comply."}]}]}})).unwrap());
        assert!(
            matches!(out.as_slice(), [StreamDelta::TextDelta { delta: first }, StreamDelta::TextDelta { delta: suffix }, StreamDelta::ResponseMeta { .. }] if first == "Cannot" && suffix == " comply.")
        );
    }

    #[test]
    fn index_only_arguments_done_uses_the_right_parallel_call_once() {
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        for index in [1, 3] {
            parser.parse(json!({"type":"response.output_item.added","output_index":index,
                "item":{"id":"","type":"function_call","status":"in_progress","call_id":format!("c{index}"),"name":"search"}})).unwrap();
            parser
                .parse(
                    json!({"type":"response.function_call_arguments.delta","output_index":index,
                "delta":json!({"n":index}).to_string()}),
                )
                .unwrap();
        }
        for index in [3, 1] {
            let done = parser
                .parse(json!({"type":"response.function_call_arguments.done","output_index":index}))
                .unwrap();
            assert_eq!(
                done,
                vec![StreamDelta::ToolCall {
                    id: format!("c{index}"),
                    name: "search".into(),
                    args: json!({"n":index})
                }]
            );
            assert!(parser
                .parse(
                    json!({"type":"response.output_item.done","output_index":index,
                "item":{"type":"function_call","call_id":format!("c{index}"),"name":"search"}})
                )
                .unwrap()
                .is_empty());
        }
    }

    #[test]
    fn incomplete_terminal_keeps_usage_but_never_dispatches_a_partial_function() {
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        let events = parser.parse(json!({"type":"response.incomplete", "response":{
            "incomplete_details":{"reason":"max_output_tokens"}, "usage":{"output_tokens":99}, "output":[
                {"type":"message","content":[{"type":"output_text","text":"partial"}]},
                {"type":"function_call","status":"incomplete","call_id":"a","name":"search","arguments":"{}"},
                {"type":"function_call","call_id":"b","name":"search","arguments":"{\"q\":"}
            ]}})).unwrap();
        assert!(
            matches!(events.as_slice(), [StreamDelta::TextDelta { .. }, StreamDelta::Usage { output_tokens: 99, .. }, StreamDelta::ResponseMeta { stop_reason, .. }] if stop_reason == "max_output_tokens")
        );
    }

    #[test]
    fn null_argument_strings_dispatch_empty_objects_instead_of_stream_errors() {
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        let events = parser
            .parse(json!({"type":"response.completed","response":{"id":"r","status":"completed",
                "output":[{"type":"function_call","call_id":"c1","name":"ping","arguments":"null"}]}}))
            .unwrap();
        assert!(events.contains(&StreamDelta::ToolCall {
            id: "c1".into(),
            name: "ping".into(),
            args: json!({})
        }));
        // Truncated fragments still never dispatch (the empty-string case).
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        let events = parser
            .parse(json!({"type":"response.completed","response":{"id":"r","status":"completed",
                "output":[{"type":"function_call","call_id":"c2","name":"ping","arguments":""}]}}))
            .unwrap();
        assert!(events.contains(&StreamDelta::ToolCall {
            id: "c2".into(),
            name: "ping".into(),
            args: json!({})
        }));
    }

    #[test]
    fn argument_deltas_accumulate_and_empty_ids_key_on_output_index() {
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        // Two parallel calls arrive without usable item ids.
        for output_index in [0u64, 1] {
            for fragment in ["{\"q\":", format!("{output_index}}}") .as_str()] {
                parser
                    .parse(json!({
                        "type":"response.function_call_arguments.delta",
                        "item_id":"",
                        "output_index":output_index,
                        "delta":fragment
                    }))
                    .unwrap();
            }
        }
        let mut calls: Vec<(String, String, Value)> = Vec::new();
        for output_index in 0..2u64 {
            let item = json!({
                "id":"",
                "type":"function_call",
                "call_id":format!("c{output_index}"),
                "name":if output_index == 0 {"lookup_a"} else {"lookup_b"}
            });
            let done = parser
                .parse(json!({
                    "type":"response.output_item.done",
                    "output_index":output_index,
                    "item":item
                }))
                .unwrap();
            for delta in done {
                if let StreamDelta::ToolCall { id, name, args } = delta {
                    calls.push((id, name, args));
                }
            }
        }
        let calls: Vec<_> = calls
            .iter()
            .map(|(id, name, args)| (id.as_str(), name.as_str(), args))
            .collect();
        assert_eq!(
            calls,
            vec![
                ("c0", "lookup_a", &json!({"q":0})),
                ("c1", "lookup_b", &json!({"q":1})),
            ]
        );
        // Oversized accumulation fails fast.
        let mut parser = ResponsesParser::new("gpt-6.1-sol".into(), None);
        let huge = "x".repeat(16 * 1024 * 1024);
        assert!(parser
            .parse(json!({
                "type":"response.function_call_arguments.delta",
                "item_id":"i","output_index":0,"delta":huge
            }))
            .is_ok());
        assert!(parser
            .parse(json!({
                "type":"response.function_call_arguments.delta",
                "item_id":"i","output_index":0,"delta":"overflow"
            }))
            .is_err());
    }
}
