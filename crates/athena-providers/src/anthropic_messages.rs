//! Anthropic Messages transport, including signed thinking and native compaction.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CacheControl, CompactionResult, ContentBlock, DeltaStream, DiscoveredModel,
    ModelInvocationRequest, ProviderAdapter, StreamDelta, TurnRole, WireProtocol,
};
use reqwest::Client;
use serde_json::{json, Value};

const DEFAULT_BASE: &str = "https://api.anthropic.com";
const BETAS: &str = "context-management-2025-06-27,compact-2026-01-12";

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
        let body = payload(&req)?;
        let response = crate::transport::post(
            &self.client,
            &req,
            "/v1/messages",
            DEFAULT_BASE,
            key,
            &body,
            &[
                ("anthropic-version", "2023-06-01"),
                ("anthropic-beta", BETAS),
            ],
        )
        .await?;
        let mut parser = AnthropicEventParser::default();
        Ok(crate::sse::json_stream(response, move |value| {
            parser.parse(value)
        }))
    }

    pub async fn compact_with_key(
        &self,
        req: ModelInvocationRequest,
        key: Option<&str>,
    ) -> Result<CompactionResult, AthenaError> {
        let mut body = payload(&req)?;
        body["stream"] = json!(false);
        body["context_management"] = json!({"edits": [{
            "type": "compact_20260112",
            "trigger": {"type": "input_tokens", "value": 1}
        }]});
        let response = crate::transport::post(
            &self.client,
            &req,
            "/v1/messages",
            DEFAULT_BASE,
            key,
            &body,
            &[
                ("anthropic-version", "2023-06-01"),
                ("anthropic-beta", BETAS),
            ],
        )
        .await?;
        let value: Value = response.json().await.map_err(|error| {
            AthenaError::Protocol(format!("invalid Anthropic compaction response: {error}"))
        })?;
        parse_compaction(&req, &value)
    }
}

impl Default for AnthropicMessagesAdapter {
    fn default() -> Self {
        Self::new(Client::new())
    }
}

#[async_trait]
impl ProviderAdapter for AnthropicMessagesAdapter {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::AnthropicMessages
    }

    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        let key = std::env::var("ANTHROPIC_API_KEY").ok();
        self.stream_with_key(req, key.as_deref()).await
    }

    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        let key = std::env::var("ANTHROPIC_API_KEY").ok();
        self.compact_with_key(req, key.as_deref()).await
    }
    async fn discover_models(
        &self,
        base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        let mut headers = BTreeMap::from([
            ("anthropic-version".to_owned(), "2023-06-01".to_owned()),
            ("anthropic-beta".to_owned(), BETAS.to_owned()),
        ]);
        if let Ok(key) = std::env::var("ANTHROPIC_API_KEY") {
            headers.insert("x-api-key".into(), key);
        }
        let models = crate::discovery::discover_models(
            &self.client,
            Some(base_url.unwrap_or(DEFAULT_BASE)),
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

/// Serialize explicit breakpoints without mutating the caller's history.
pub fn payload(req: &ModelInvocationRequest) -> Result<Value, AthenaError> {
    let mut system: Vec<Value> = req
        .static_system_blocks
        .iter()
        .map(portable_block)
        .collect();
    let mut messages: Vec<Value> = Vec::new();
    for turn in &req.turns {
        if matches!(turn.role, TurnRole::System | TurnRole::Developer) {
            system.extend(turn.blocks.iter().map(portable_block));
            continue;
        }
        for block in &turn.blocks {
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
    normalize_tool_transactions(&mut messages);
    let mut tools: Vec<Value> = req
        .tools
        .iter()
        .map(|tool| {
            let mut value = json!({"name": tool.name, "description": tool.description,
            "input_schema": tool.input_schema});
            if req.target.supports_deferred_tools && tool.defer_loading {
                value["defer_loading"] = json!(true);
            }
            value
        })
        .collect();
    // Anthropic accepts four breakpoints. Preserve all explicit turn tags first,
    // then static tags in prefix order, and use the final slot for tool schemas.
    let turn_markers = messages
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flat_map(|blocks| blocks.iter())
        .filter(|block| block.get("cache_control").is_some())
        .count();
    if turn_markers > 4 {
        return Err(AthenaError::Config(
            "Anthropic supports at most four explicit turn cache breakpoints".into(),
        ));
    }
    let mut remaining = 4 - turn_markers;
    // Tools precede system and messages on the wire, so put their 1h marker
    // before any shorter-lived system marker whenever there is a free slot.
    if remaining > 0 {
        if let Some(last) = tools.last_mut() {
            last["cache_control"] = cache_control(CacheControl::Ephemeral1h);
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
    let mut value = json!({"model": req.target.model_id, "max_tokens": req.target.max_output_tokens,
        "system": system, "messages": messages, "stream": true});
    if !tools.is_empty() {
        value["tools"] = json!(tools);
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
}

/// Stateful event decoder; byte framing is delegated to the shared SSE reader.
#[derive(Default)]
pub struct AnthropicEventParser {
    blocks: BTreeMap<u64, ActiveBlock>,
    response_id: Option<String>,
    input_tokens: u64,
    cached_tokens: u64,
    output_tokens: u64,
    finished: bool,
}

impl AnthropicEventParser {
    pub fn parse(&mut self, value: Value) -> Result<Vec<StreamDelta>, AthenaError> {
        let mut output = Vec::new();
        match value["type"].as_str().unwrap_or("") {
            "message_start" => {
                let message = &value["message"];
                self.response_id = message["id"].as_str().map(str::to_owned);
                self.cached_tokens = message["usage"]["cache_read_input_tokens"]
                    .as_u64()
                    .unwrap_or(0);
                self.input_tokens = message["usage"]["input_tokens"].as_u64().unwrap_or(0)
                    + message["usage"]["cache_creation_input_tokens"]
                        .as_u64()
                        .unwrap_or(0)
                    + self.cached_tokens;
                self.output_tokens = message["usage"]["output_tokens"].as_u64().unwrap_or(0);
            }
            "content_block_start" => {
                let block = &value["content_block"];
                let kind = block["type"].as_str().unwrap_or("").to_owned();
                if kind == "text" {
                    if let Some(text) = block["text"].as_str().filter(|text| !text.is_empty()) {
                        output.push(StreamDelta::TextDelta {
                            delta: text.to_owned(),
                        });
                    }
                } else if kind == "thinking" {
                    if let Some(text) = block["thinking"].as_str().filter(|text| !text.is_empty()) {
                        output.push(StreamDelta::ThinkingDelta {
                            delta: text.to_owned(),
                            signature: None,
                        });
                    }
                    if let Some(signature) =
                        block["signature"].as_str().filter(|text| !text.is_empty())
                    {
                        output.push(StreamDelta::ThinkingDelta {
                            delta: String::new(),
                            signature: Some(signature.to_owned()),
                        });
                    }
                }
                self.blocks.insert(
                    value["index"].as_u64().unwrap_or(0),
                    ActiveBlock {
                        kind,
                        id: block["id"].as_str().unwrap_or("").to_owned(),
                        name: block["name"].as_str().unwrap_or("").to_owned(),
                        json: String::new(),
                        input: block.get("input").cloned().unwrap_or_else(|| json!({})),
                    },
                );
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
                    "signature_delta" => output.push(StreamDelta::ThinkingDelta {
                        delta: String::new(),
                        signature: delta["signature"].as_str().map(str::to_owned),
                    }),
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
                    if block.kind == "tool_use" {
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
        output.push(StreamDelta::Usage {
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cached_input_tokens: self.cached_tokens,
            cost_usd: 0.0,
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
