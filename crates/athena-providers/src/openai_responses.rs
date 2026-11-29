use crate::{sse, transport, vault::TokenPricing};
use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, ContentBlock, DeltaStream, DiscoveredModel,
    ModelInvocationRequest, ProviderAdapter, StreamDelta, TurnRole, WireProtocol,
};
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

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
        let value: Value = response
            .json()
            .await
            .map_err(|_| AthenaError::Protocol("invalid Responses compaction JSON".into()))?;
        parse_compaction(&req, &value)
    }
}
impl Default for OpenaiResponsesAdapter {
    fn default() -> Self {
        Self::new(Client::new())
    }
}

pub fn payload(req: &ModelInvocationRequest) -> Result<Value, AthenaError> {
    let mut input = Vec::new();
    for block in &req.static_system_blocks {
        append_block(&mut input, TurnRole::System, block)?;
    }
    for turn in &req.turns {
        for block in &turn.blocks {
            let paired = match block {
                ContentBlock::ToolUse{id,..} => turn.role==TurnRole::Assistant && req.turns.iter().flat_map(|t|&t.blocks).any(|b|matches!(b,ContentBlock::ToolResult{tool_call_id,..} if tool_call_id==id)),
                ContentBlock::ToolResult{tool_call_id,..} => req.turns.iter().filter(|t|t.role==TurnRole::Assistant).flat_map(|t|&t.blocks).any(|b|matches!(b,ContentBlock::ToolUse{id,..} if id==tool_call_id)),
                _=>true,
            };
            if paired {
                append_block(&mut input, turn.role, block)?;
            } else {
                append_block(
                    &mut input,
                    turn.role,
                    &ContentBlock::Text {
                        text: serde_json::to_string(block)?,
                        cache_control: None,
                    },
                )?;
            }
        }
    }
    let tools: Vec<Value> = req.tools.iter().map(|t| json!({"type":"function", "name":t.name, "description":t.description, "parameters":t.input_schema})).collect();
    let mut body = json!({"model":req.target.model_id, "input":input, "tools":tools, "stream":true,
        "store":req.store, "include":["reasoning.encrypted_content"], "max_output_tokens":req.target.max_output_tokens});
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
    let role_name = match role {
        TurnRole::System => "system",
        TurnRole::Developer => "developer",
        TurnRole::Assistant => "assistant",
        TurnRole::User | TurnRole::Tool => "user",
    };
    let text_message = |text: &str| json!({"role":role_name, "content":[{"type":if role == TurnRole::Assistant {"output_text"} else {"input_text"}, "text":text}]});
    match block {
        ContentBlock::Text { text, .. } if role != TurnRole::Assistant => {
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
                input.push(json!({"role":role_name, "content":content}));
            }
        }
        ContentBlock::Text { text, .. } => input.push(text_message(text)),
        ContentBlock::Thinking { text, signature } => input.push(text_message(&json!({"thinking":text,"signature":signature}).to_string())),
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
        events: &mut Vec<StreamDelta>,
    ) -> Result<(), AthenaError> {
        let item_id = item["id"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("output-{index}"));
        match item["type"].as_str().unwrap_or("") {
            "function_call" => {
                let id = item["call_id"]
                    .as_str()
                    .or_else(|| item["id"].as_str())
                    .ok_or_else(|| AthenaError::Protocol("function call omitted id".into()))?;
                if !self.emitted_calls.contains(id) {
                    let name =
                        item["name"]
                            .as_str()
                            .filter(|n| !n.is_empty())
                            .ok_or_else(|| {
                                AthenaError::Protocol("function call omitted name".into())
                            })?;
                    let args = match item.get("arguments") {
                        Some(Value::String(s)) => serde_json::from_str(s)?,
                        Some(value) => value.clone(),
                        None => json!({}),
                    };
                    events.push(StreamDelta::ToolCall {
                        id: id.into(),
                        name: name.into(),
                        args,
                    });
                    self.emitted_calls.insert(id.into());
                }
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
                        if let Some(text) = block["text"].as_str() {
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
            "response.output_text.delta" => {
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
                if let Some(id) = value["item"]["id"].as_str() {
                    self.calls.insert(id.into(), value["item"].clone());
                }
            }
            "response.output_item.done" => self.item(
                &value["item"],
                value["output_index"].as_u64().unwrap_or(0) as usize,
                &mut events,
            )?,
            "response.function_call_arguments.done" => {
                let item_id = value["item_id"].as_str().unwrap_or("");
                let mut item = self
                    .calls
                    .get(item_id)
                    .cloned()
                    .unwrap_or_else(|| json!({"type":"function_call", "id":item_id}));
                for name in ["arguments", "name", "call_id"] {
                    if let Some(v) = value.get(name) {
                        item[name] = v.clone();
                    }
                }
                // Some endpoints emit the function name only on item.done.
                if item["name"].is_string() {
                    self.item(&item, 0, &mut events)?;
                }
                self.calls.insert(item_id.into(), item);
            }
            "response.completed" => {
                let response = &value["response"];
                if let Some(output) = response["output"].as_array() {
                    for (index, item) in output.iter().enumerate() {
                        self.item(item, index, &mut events)?;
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
                    let cost = if self.model == "gpt-6.1-sol" {
                        TokenPricing::GPT_6_1_SOL.cost_usd(input, cached, output, self.tier)
                    } else {
                        0.0
                    };
                    events.push(StreamDelta::Usage {
                        input_tokens: input,
                        output_tokens: output,
                        cached_input_tokens: cached,
                        cost_usd: cost,
                    });
                }
                events.push(StreamDelta::ResponseMeta {
                    response_id: response["id"].as_str().map(str::to_string),
                    stop_reason: response["status"].as_str().unwrap_or("completed").into(),
                });
            }
            "error" | "response.failed" | "response.incomplete" => {
                return Err(AthenaError::Provider {
                    provider: "openai".into(),
                    status: None,
                    retry_after_secs: None,
                    message: format!(
                        "stream terminated: {}",
                        value["type"].as_str().unwrap_or("error")
                    ),
                });
            }
            _ => {}
        }
        Ok(events)
    }
}

fn event_text_key(value: &Value, index_field: &str) -> (String, usize) {
    (
        value["item_id"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("output-{}", value["output_index"].as_u64().unwrap_or(0))),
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
        self.stream_with_key(req, std::env::var("OPENAI_API_KEY").ok().as_deref())
            .await
    }
    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        self.compact_with_key(req, std::env::var("OPENAI_API_KEY").ok().as_deref())
            .await
    }
    async fn discover_models(
        &self,
        base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        let key = std::env::var("OPENAI_API_KEY").ok();
        let models = crate::discovery::discover_models(
            &self.client,
            base_url,
            key.as_deref(),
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
}
