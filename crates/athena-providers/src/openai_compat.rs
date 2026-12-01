//! Configurable Chat Completions adapter for local and hosted compatible servers.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, ContentBlock, DeltaStream, DiscoveredModel,
    ModelInvocationRequest, ModelTarget, ProviderAdapter, ReasoningEffort, StreamDelta, TurnRole,
    WireProtocol,
};
use reqwest::Client;
use serde_json::{json, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompatCapabilities {
    pub supports_native_tools: bool,
    pub supports_reasoning_content: bool,
}

impl Default for CompatCapabilities {
    fn default() -> Self {
        Self {
            supports_native_tools: true,
            supports_reasoning_content: false,
        }
    }
}

/// Provider-specific wire dialect for Chat Completions targets, detected from
/// the request target so a shared adapter speaks each server's native options.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompatDialect {
    /// Generic OpenAI-compatible server; no provider-specific fields emitted.
    #[default]
    Auto,
    /// Z.ai / Zhipu GLM (e.g. `glm-5.3-flash`): native `thinking` switch,
    /// recommended sampling defaults, and `reasoning_content` replay.
    GlmFlash,
}

impl CompatDialect {
    /// Z.ai / Zhipu GLM endpoints: a `zhipu`/`zai`/`glm` provider id, or a
    /// GLM-4/GLM-5 model family id (case-insensitive).
    pub fn from_target(target: &ModelTarget) -> Self {
        let provider = target.provider_id.to_ascii_lowercase();
        let model = target.model_id.to_ascii_lowercase();
        if matches!(provider.as_str(), "zhipu" | "zai" | "glm")
            || model.starts_with("glm-5")
            || model.starts_with("glm-4")
        {
            Self::GlmFlash
        } else {
            Self::Auto
        }
    }
}

#[derive(Clone)]
pub struct OpenaiCompatAdapter {
    client: Client,
    capabilities: CompatCapabilities,
    sampling: crate::openai_responses::SamplingOptions,
}

impl OpenaiCompatAdapter {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            capabilities: CompatCapabilities::default(),
            sampling: crate::openai_responses::SamplingOptions::default(),
        }
    }

    pub fn with_capabilities(mut self, capabilities: CompatCapabilities) -> Self {
        self.capabilities = capabilities;
        self
    }

    /// Optional sampling overrides. For GLM targets these replace Z.ai's
    /// recommended defaults; unset fields keep the dialect defaults.
    pub fn with_sampling(
        mut self,
        sampling: crate::openai_responses::SamplingOptions,
    ) -> Self {
        self.sampling = sampling;
        self
    }

    pub fn capabilities(&self) -> CompatCapabilities {
        self.capabilities
    }

    pub fn payload(&self, req: &ModelInvocationRequest) -> Result<Value, AthenaError> {
        let body = payload(req, self.capabilities)?;
        Ok(apply_glm_thinking_and_sampling(body, req, &self.sampling))
    }

    pub async fn stream_with_key(
        &self,
        mut req: ModelInvocationRequest,
        key: Option<&str>,
    ) -> Result<DeltaStream, AthenaError> {
        if req.target.wire_protocol != self.wire_protocol() {
            return Err(AthenaError::Config(
                "Chat Completions adapter requires a Chat Completions target".into(),
            ));
        }
        if req.target.base_url.is_none() {
            req.target.base_url = glm_env_base_url(&req.target);
        }
        let body = self.payload(&req)?;
        let response = crate::transport::post(
            &self.client,
            &req,
            "/v1/chat/completions",
            "https://api.openai.com",
            key,
            &body,
            &[],
        )
        .await?;
        // Unique per-stream fallback ids keep parallel streams from colliding
        // on `fallback_call_0` while ToolCallFallbackParser::default() keeps
        // the deterministic prefix for unit tests.
        let stream_prefix = format!("compat-call-{}-", uuid::Uuid::new_v4().simple());
        let mut parser = CompatEventParser::new(self.capabilities)
            .with_stream_prefix(stream_prefix)
            .with_model(&req.target.model_id);
        Ok(crate::sse::json_stream_with_finish(
            response,
            move |frame| {
                match frame {
                    Some(value) => parser.parse_chunk(value),
                    None if parser.finished => Ok(parser.take_tail()),
                    // Keep an unfinished textual tag readable, but never finalize
                    // native tool calls without a finish_reason.
                    None => parser.fallback.finish(),
                }
            },
        ))
    }

    pub async fn compact_with_key(
        &self,
        _req: ModelInvocationRequest,
        _key: Option<&str>,
    ) -> Result<CompactionResult, AthenaError> {
        Err(AthenaError::Config(
            "Chat Completions has no native stateless compaction endpoint".into(),
        ))
    }
}

impl Default for OpenaiCompatAdapter {
    fn default() -> Self {
        Self::new(crate::transport::default_client())
    }
}

#[async_trait]
impl ProviderAdapter for OpenaiCompatAdapter {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::OpenaiChatCompletions
    }

    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        let key = crate::vault::AuthVault::new()
            .acquire(crate::router::MultiProtocolRouter::pool_id(&req.target))?;
        self.stream_with_key(req, key.as_ref().map(|key| key.secret()))
            .await
    }

    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        self.compact_with_key(req, None).await
    }

    async fn discover_models(
        &self,
        base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        let key = crate::vault::AuthVault::new().acquire("custom")?;
        let configured = crate::transport::env_base_url(self.wire_protocol());
        let models = crate::discovery::discover_models(
            &self.client,
            base_url.or(configured.as_deref()),
            key.as_ref().map(|key| key.secret()),
            &Default::default(),
        )
        .await?;
        Ok(crate::discovery::into_contract_models(
            "custom",
            WireProtocol::OpenaiChatCompletions,
            models,
        ))
    }
}

fn portable_text(block: &ContentBlock) -> String {
    match block {
        ContentBlock::Text { text, .. } | ContentBlock::Thinking { text, signature: None } => text.clone(),
        ContentBlock::Thinking { text, signature: Some(signature) } => json!({"thinking":text,"signature":signature}).to_string(),
        ContentBlock::EncryptedReasoning { encrypted_content } => json!({"encrypted_content":encrypted_content}).to_string(),
        ContentBlock::Compaction { payload, signature } => json!({"compaction":payload,"signature":signature}).to_string(),
        ContentBlock::ToolUse { id, name, args } => format!("<tool_call>{}</tool_call>", json!({"id":id,"name":name,"arguments":args})),
        ContentBlock::ToolResult { tool_call_id, tool_name, content, is_error, .. } => json!({"tool_call_id":tool_call_id,"tool_name":tool_name,"content":content,"is_error":is_error}).to_string(),
    }
}

/// Project user-side text into Chat Completions multimodal content parts.
fn image_content_parts(text: &str) -> Option<Vec<Value>> {
    let segments = crate::multimodal::split_at_images(text);
    if crate::multimodal::is_plain_text(&segments) {
        return None;
    }
    Some(
        segments
            .into_iter()
            .map(|segment| match segment {
                crate::multimodal::TextSegment::Text(text) => {
                    json!({"type": "text", "text": text})
                }
                crate::multimodal::TextSegment::Image(image) => json!({
                    "type": "image_url",
                    "image_url": {"url": format!("data:{};base64,{}", image.media_type, image.data_base64)}
                }),
            })
            .collect(),
    )
}

fn push_message(
    messages: &mut Vec<Value>,
    role: &str,
    text: &mut Vec<String>,
    calls: &mut Vec<Value>,
    reasoning: &mut Vec<String>,
) {
    if text.is_empty() && calls.is_empty() && reasoning.is_empty() {
        return;
    }
    let mut message = json!({"role":role,"content":text.join("\n")});
    if !calls.is_empty() {
        message["tool_calls"] = json!(std::mem::take(calls));
    }
    if !reasoning.is_empty() {
        message["reasoning_content"] = json!(reasoning.join("\n"));
    }
    text.clear();
    reasoning.clear();
    messages.push(message);
}

fn normalize_tool_transactions(messages: &mut [Value]) {
    let mut call_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut result_counts: BTreeMap<String, usize> = BTreeMap::new();
    for message in messages.iter() {
        if let Some(calls) = message["tool_calls"].as_array() {
            for call in calls {
                *call_counts
                    .entry(call["id"].as_str().unwrap_or("").to_owned())
                    .or_default() += 1;
            }
        }
        if message["role"] == "tool" {
            *result_counts
                .entry(message["tool_call_id"].as_str().unwrap_or("").to_owned())
                .or_default() += 1;
        }
    }
    let mut valid = BTreeSet::new();
    for (index, message) in messages.iter().enumerate() {
        let Some(calls) = message["tool_calls"].as_array() else {
            continue;
        };
        let results: Vec<_> = messages[index + 1..]
            .iter()
            .take_while(|message| message["role"] == "tool")
            .collect();
        let all_paired = results.len() == calls.len()
            && calls.iter().all(|call| {
                let id = call["id"].as_str().unwrap_or("");
                !id.is_empty()
                    && call["function"]["name"]
                        .as_str()
                        .is_some_and(|name| !name.is_empty())
                    && call_counts.get(id) == Some(&1)
                    && result_counts.get(id) == Some(&1)
                    && results.iter().any(|message| message["tool_call_id"] == id)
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
        if message.get("tool_calls").is_some() {
            let all_valid = message["tool_calls"].as_array().is_some_and(|calls| {
                calls
                    .iter()
                    .all(|call| call["id"].as_str().is_some_and(|id| valid.contains(id)))
            });
            if !all_valid {
                if let Some(calls) = message
                    .as_object_mut()
                    .and_then(|object| object.remove("tool_calls"))
                {
                    let prefix = message["content"].as_str().unwrap_or("");
                    message["content"] = json!(format!(
                        "{prefix}\n<athena_tool_calls>{calls}</athena_tool_calls>"
                    ));
                }
            }
        }
        if message["role"] == "tool"
            && !message["tool_call_id"]
                .as_str()
                .is_some_and(|id| valid.contains(id))
        {
            let text = message["_athena_portable"]
                .as_str()
                .unwrap_or("")
                .to_owned();
            *message = json!({"role":"user","content":text});
        } else if let Some(object) = message.as_object_mut() {
            object.remove("_athena_portable");
        }
    }
}

/// Apply the GLM-5.x wire defaults onto a built Chat Completions body:
/// `reasoning_effort` maps onto the native `thinking` switch (`Medium` and up
/// enable it, `Low` disables it), and Z.ai's recommended sampling defaults
/// (`temperature: 1.0`, `top_p: 0.95`) ride along whenever reasoning is active,
/// unless the adapter was configured with explicit overrides.
fn apply_glm_thinking_and_sampling(
    mut body: Value,
    req: &ModelInvocationRequest,
    sampling: &crate::openai_responses::SamplingOptions,
) -> Value {
    if CompatDialect::from_target(&req.target) != CompatDialect::GlmFlash {
        return body;
    }
    match req.target.reasoning_effort {
        Some(ReasoningEffort::Low) => {
            body["thinking"] = json!({"type": "disabled"});
        }
        Some(_) => {
            body["thinking"] = json!({"type": "enabled"});
            body["temperature"] = json!(sampling.temperature.unwrap_or(1.0));
            body["top_p"] = json!(sampling.top_p.unwrap_or(0.95));
        }
        None => {}
    }
    body
}

/// Resolve the endpoint for a GLM target without an explicit base URL:
/// `ZAI_BASE_URL` / `ZHIPU_BASE_URL` first, then the aggregate Chat
/// Completions override, then Z.ai's official endpoint for zhipu-family
/// providers so `zai:glm-5.3-flash` works out of the box.
fn glm_env_base_url(target: &ModelTarget) -> Option<String> {
    resolve_glm_base_url(target, |name| std::env::var(name).ok())
}

fn resolve_glm_base_url(
    target: &ModelTarget,
    env: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    if CompatDialect::from_target(target) != CompatDialect::GlmFlash {
        return None;
    }
    let configured = |name: &str| {
        env(name)
            .map(|base| base.trim().to_owned())
            .filter(|base| !base.is_empty())
    };
    ["ZAI_BASE_URL", "ZHIPU_BASE_URL"]
        .iter()
        .find_map(|name| configured(name))
        .or_else(|| configured("CUSTOM_OPENAI_BASE_URL"))
        .or_else(|| {
            match target.provider_id.to_ascii_lowercase().as_str() {
                "zhipu" | "zai" | "glm" => {
                    Some("https://open.bigmodel.cn/api/paas/v4".to_owned())
                }
                _ => None,
            }
        })
}

pub fn payload(
    req: &ModelInvocationRequest,
    capabilities: CompatCapabilities,
) -> Result<Value, AthenaError> {
    let mut capabilities = capabilities;
    // GLM replays unsigned reasoning natively through `reasoning_content`, so
    // multi-turn GLM-5.3-Flash tool chains keep their reasoning continuity
    // regardless of the adapter-wide capability flags.
    if CompatDialect::from_target(&req.target) == CompatDialect::GlmFlash {
        capabilities.supports_reasoning_content = true;
    }
    let mut messages = Vec::new();
    if !req.static_system_blocks.is_empty() {
        messages.push(json!({"role":"system","content":req.static_system_blocks.iter().map(portable_text).collect::<Vec<_>>().join("\n")}));
    }
    if !capabilities.supports_native_tools && !req.tools.is_empty() {
        let mut schemas = req.tools.clone();
        schemas.sort_by(|left, right| left.name.cmp(&right.name));
        messages.push(json!({"role":"system","content":format!(
            "Available tools: {}\nTo call a tool emit <tool_call>{{\"name\":\"tool_name\",\"arguments\":{{}}}}</tool_call>. Arguments must be a JSON object. Emit one complete block per call.",
            serde_json::to_string(&schemas)?
        )}));
    }
    let mut dialog_seen = false;
    for turn in &req.turns {
        let role = match turn.role {
            // Post-prefix developer instructions ride as user turns so a
            // trailing instruction never produces an assistant-only tail or a
            // system message in the middle of a tool transaction.
            TurnRole::Developer if dialog_seen => "user",
            TurnRole::System | TurnRole::Developer => "system",
            TurnRole::User => "user",
            TurnRole::Assistant => "assistant",
            TurnRole::Tool => "user",
        };
        if matches!(
            turn.role,
            TurnRole::User | TurnRole::Assistant | TurnRole::Tool
        ) {
            dialog_seen = true;
        }
        let mut text = Vec::new();
        let mut calls = Vec::new();
        let mut reasoning = Vec::new();
        for block in &turn.blocks {
            match block {
                ContentBlock::ToolUse { id, name, args }
                    if capabilities.supports_native_tools && turn.role == TurnRole::Assistant =>
                {
                    calls.push(json!({"id":id,"type":"function","function":{"name":name,"arguments":serde_json::to_string(args)?}}));
                }
                ContentBlock::ToolResult {
                    tool_call_id,
                    content,
                    ..
                } if capabilities.supports_native_tools => {
                    push_message(&mut messages, role, &mut text, &mut calls, &mut reasoning);
                    messages.push(
                        json!({"role":"tool","tool_call_id":tool_call_id,"content":content,
                        "_athena_portable":portable_text(block)}),
                    );
                }
                ContentBlock::Thinking {
                    text: thinking,
                    signature: None,
                } if capabilities.supports_reasoning_content
                    && turn.role == TurnRole::Assistant =>
                {
                    reasoning.push(thinking.clone());
                }
                // User-side text may carry inline multimodal assets; project
                // them into native image_url content parts.
                ContentBlock::Text { text: body, .. } if role == "user" => {
                    if let Some(parts) = image_content_parts(body) {
                        push_message(&mut messages, role, &mut text, &mut calls, &mut reasoning);
                        messages.push(json!({"role":role,"content":parts}));
                    } else {
                        text.push(body.clone());
                    }
                }
                other => text.push(portable_text(other)),
            }
        }
        push_message(&mut messages, role, &mut text, &mut calls, &mut reasoning);
    }
    normalize_tool_transactions(&mut messages);
    let mut body = json!({"model":req.target.model_id,"messages":messages,"stream":true,
        "max_tokens":req.target.max_output_tokens,"stream_options":{"include_usage":true}});
    if capabilities.supports_native_tools && !req.tools.is_empty() {
        body["tools"] = json!(req
            .tools
            .iter()
            .map(|tool| json!({"type":"function","function":{
                "name":tool.name,"description":tool.description,"parameters":tool.input_schema
            }}))
            .collect::<Vec<_>>());
    }
    Ok(body)
}

const OPEN: &str = "<tool_call>";
const CLOSE: &str = "</tool_call>";
const MAX_PENDING_TOOL_BYTES: usize = 1024 * 1024;

/// Incremental, deterministic fallback. JSON is parsed before looking for the
/// closing tag, so a closing tag inside a JSON string cannot terminate a call.
/// Malformed blocks remain ordinary text and can never invoke a tool.
pub struct ToolCallFallbackParser {
    buffer: String,
    next_id: u64,
    rejected_block: bool,
    rejected_string: bool,
    rejected_escape: bool,
    id_prefix: String,
}

impl Default for ToolCallFallbackParser {
    fn default() -> Self {
        Self {
            buffer: String::new(),
            next_id: 0,
            rejected_block: false,
            rejected_string: false,
            rejected_escape: false,
            id_prefix: "fallback_call_".to_owned(),
        }
    }
}

impl ToolCallFallbackParser {
    pub fn push(&mut self, delta: &str) -> Result<Vec<StreamDelta>, AthenaError> {
        self.buffer.push_str(delta);
        self.drain(false)
    }

    pub fn finish(&mut self) -> Result<Vec<StreamDelta>, AthenaError> {
        self.drain(true)
    }

    /// Give synthetic call ids a stream-unique namespace.
    pub fn with_id_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.id_prefix = prefix.into();
        self
    }

    fn drain(&mut self, eof: bool) -> Result<Vec<StreamDelta>, AthenaError> {
        let mut output = Vec::new();
        loop {
            // Once a block exceeds the bound it is ordinary text until its
            // closing marker. This avoids invoking an inner tag embedded in an
            // oversized JSON string and limits unresolved state to a tag tail.
            if self.rejected_block {
                let mut length = self.buffer.len();
                let mut closed = false;
                for (index, character) in self.buffer.char_indices() {
                    if !self.rejected_string && character == '<' {
                        let tail = &self.buffer[index..];
                        if tail.starts_with(CLOSE) {
                            length = index + CLOSE.len();
                            closed = true;
                            break;
                        }
                        if !eof && CLOSE.starts_with(tail) {
                            length = index;
                            break;
                        }
                    }
                    if self.rejected_escape {
                        self.rejected_escape = false;
                    } else if self.rejected_string && character == '\\' {
                        self.rejected_escape = true;
                    } else if character == '"' {
                        self.rejected_string = !self.rejected_string;
                    }
                }
                if length > 0 {
                    output.push(StreamDelta::TextDelta {
                        delta: self.buffer.drain(..length).collect(),
                    });
                }
                if closed {
                    self.rejected_block = false;
                    self.rejected_string = false;
                    self.rejected_escape = false;
                    continue;
                }
                break;
            }
            let Some(start) = self.buffer.find(OPEN) else {
                let keep = if eof {
                    0
                } else {
                    (1..OPEN.len())
                        .rev()
                        .find(|&length| self.buffer.ends_with(&OPEN[..length]))
                        .unwrap_or(0)
                };
                let length = self.buffer.len() - keep;
                if length > 0 {
                    output.push(StreamDelta::TextDelta {
                        delta: self.buffer.drain(..length).collect(),
                    });
                }
                break;
            };
            if start > 0 {
                output.push(StreamDelta::TextDelta {
                    delta: self.buffer.drain(..start).collect(),
                });
            }
            if self.buffer.len() > MAX_PENDING_TOOL_BYTES {
                self.rejected_block = true;
                continue;
            }
            let body = &self.buffer[OPEN.len()..];
            let mut values = serde_json::Deserializer::from_str(body).into_iter::<Value>();
            let parsed = values.next();
            let consumed = values.byte_offset();
            match parsed {
                Some(Ok(value)) => {
                    let remaining = &body[consumed..];
                    let whitespace = remaining.len() - remaining.trim_start().len();
                    let closing = &remaining[whitespace..];
                    if closing.starts_with(CLOSE) {
                        let length = OPEN.len() + consumed + whitespace + CLOSE.len();
                        let id = format!("{}{}", self.id_prefix, self.next_id);
                        match tool_from_value(&value, id) {
                            Some(call) => {
                                self.next_id += 1;
                                self.buffer.drain(..length);
                                output.push(call);
                            }
                            None => output.push(StreamDelta::TextDelta {
                                delta: self.buffer.drain(..length).collect(),
                            }),
                        }
                        continue;
                    }
                    if !eof && (closing.is_empty() || CLOSE.starts_with(closing)) {
                        break;
                    }
                }
                Some(Err(error)) if error.is_eof() && !eof => break,
                None if !eof => break,
                _ => {}
            }
            // Reuse bounded lexical recovery for malformed JSON too, so a
            // quoted closing marker cannot expose an embedded executable tag.
            self.rejected_block = true;
        }
        Ok(output)
    }
}

fn tool_from_value(value: &Value, fallback_id: String) -> Option<StreamDelta> {
    let function = value.get("function").unwrap_or(value);
    let name = function["name"].as_str()?.trim();
    if name.is_empty() {
        return None;
    }
    let mut args = function
        .get("arguments")
        .or_else(|| function.get("parameters"))
        .or_else(|| function.get("input"))
        .or_else(|| function.get("args"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    if let Some(encoded) = args.as_str() {
        // Zero-argument tools from Flash-class servers arrive as "" or "null"
        // instead of "{}"; repairable near-JSON is fixed deterministically,
        // and unrepairable text keeps the whole call lossless (ordinary text,
        // never a tool invocation).
        args = crate::json_repair::parse_or_repair_tool_json(encoded)
            .ok()
            .map(|value| if value.is_null() { json!({}) } else { value })?;
    }
    if !args.is_object() {
        return None;
    }
    Some(StreamDelta::ToolCall {
        id: value["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or(fallback_id),
        name: name.to_owned(),
        args,
    })
}

pub fn parse_tool_calls(text: &str) -> Result<Vec<StreamDelta>, AthenaError> {
    let mut parser = ToolCallFallbackParser::default();
    let mut output = parser.push(text)?;
    output.extend(parser.finish()?);
    Ok(output)
}

#[derive(Default)]
struct NativeCall {
    id: String,
    name: String,
    arguments: String,
}

pub struct CompatEventParser {
    capabilities: CompatCapabilities,
    fallback: ToolCallFallbackParser,
    calls: BTreeMap<u64, NativeCall>,
    /// Maps fragment ids to call slots for providers that stream parallel
    /// `tool_calls` without the OpenAI `index` field.
    call_slots: HashMap<String, u64>,
    response_id: Option<String>,
    finished: bool,
    finish_reason: Option<String>,
    usage: Option<StreamDelta>,
    usage_emitted: bool,
    pricing: Option<crate::vault::TokenPricing>,
}

impl CompatEventParser {
    pub fn new(capabilities: CompatCapabilities) -> Self {
        Self {
            capabilities,
            fallback: ToolCallFallbackParser::default(),
            calls: BTreeMap::new(),
            call_slots: HashMap::new(),
            response_id: None,
            finished: false,
            finish_reason: None,
            usage: None,
            usage_emitted: false,
            pricing: None,
        }
    }

    /// Namespace synthetic fallback call ids for this stream.
    pub fn with_stream_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.fallback = self.fallback.with_id_prefix(prefix);
        self
    }

    /// Enable model-family cost accounting for the parsed stream.
    pub fn with_model(mut self, model_id: &str) -> Self {
        self.pricing = crate::vault::TokenPricing::for_model(model_id);
        self
    }

    /// Resolve the accumulation slot for one streamed `tool_calls` fragment.
    ///
    /// Fragments normally key on the OpenAI `index` field. Some compatible
    /// servers stream parallel calls without any index: an id-bearing fragment
    /// without one must open a fresh slot (or resume the id's existing slot)
    /// instead of silently concatenating its arguments onto call 0. When an
    /// authoritative index arrives for an id that previously occupied an
    /// index-less slot, the accumulated state migrates only into an untouched
    /// index slot, so neither partial state nor a duplicate call survives.
    fn call_slot_for(&mut self, fragment: &Value) -> u64 {
        let index = fragment["index"].as_u64();
        let id = fragment["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        if let Some(index) = index {
            if let Some(id) = &id {
                if let Some(previous) = self.call_slots.insert(id.clone(), index) {
                    if previous != index {
                        if let Some(state) = self.calls.remove(&previous) {
                            let target = self.calls.entry(index).or_default();
                            if target.id.is_empty()
                                && target.name.is_empty()
                                && target.arguments.is_empty()
                            {
                                *target = state;
                            }
                        }
                    }
                }
            }
            return index;
        }
        if let Some(slot) = id.as_deref().and_then(|id| self.call_slots.get(id).copied()) {
            return slot;
        }
        let slot = self.calls.keys().next_back().map_or(0, |last| last + 1);
        if let Some(id) = id {
            self.call_slots.insert(id, slot);
        }
        slot
    }

    pub fn parse(&mut self, value: Value) -> Result<Vec<StreamDelta>, AthenaError> {
        // Preserve eager choice completion for standalone parser callers.
        let mut output = self.parse_chunk(value)?;
        if self.finished {
            output.extend(self.take_tail());
        }
        Ok(output)
    }

    fn take_tail(&mut self) -> Vec<StreamDelta> {
        let mut output = Vec::new();
        if let Some(usage) = self.usage.take() {
            self.usage_emitted = true;
            output.push(usage);
        }
        if let Some(stop_reason) = self.finish_reason.take() {
            output.push(StreamDelta::ResponseMeta {
                response_id: self.response_id.clone(),
                stop_reason,
            });
        }
        output
    }

    fn parse_chunk(&mut self, value: Value) -> Result<Vec<StreamDelta>, AthenaError> {
        if let Some(error) = value.get("error").filter(|e| !e.is_null()) {
            return Err(AthenaError::Provider {
                provider: "openai-compatible".into(),
                status: None,
                retry_after_secs: None,
                message: error["message"]
                    .as_str()
                    .unwrap_or("Chat Completions stream error")
                    .to_owned(),
            });
        }
        if let Some(id) = value["id"].as_str() {
            self.response_id = Some(id.to_owned());
        }
        let mut output = Vec::new();
        // Usage snapshots coalesce: keep the newest until the stream ends so
        // incremental usage chunks are emitted once, at stream completion.
        if let Some(usage) = value
            .get("usage")
            .filter(|usage| usage.is_object() && !self.usage_emitted)
        {
            let input_tokens = usage["prompt_tokens"].as_u64().unwrap_or(0);
            let output_tokens = usage["completion_tokens"].as_u64().unwrap_or(0);
            let cached_input_tokens = usage["prompt_tokens_details"]["cached_tokens"]
                .as_u64()
                .unwrap_or(0);
            let cost_usd = self
                .pricing
                .map(|pricing| {
                    pricing.cost_usd(input_tokens, cached_input_tokens, output_tokens, None)
                })
                .unwrap_or(0.0);
            self.usage = Some(StreamDelta::Usage {
                input_tokens,
                output_tokens,
                cached_input_tokens,
                cost_usd,
            });
        }
        if self.finished {
            return Ok(output);
        }
        let Some(choices) = value["choices"].as_array() else {
            return Ok(output);
        };
        // The contract represents a single assistant response. Requests never
        // request n > 1, so secondary choices cannot share call state.
        for choice in choices
            .iter()
            .filter(|choice| choice["index"].as_u64().unwrap_or(0) == 0)
        {
            let delta = &choice["delta"];
            if let Some(text) = delta["content"].as_str() {
                if self.capabilities.supports_native_tools {
                    if !text.is_empty() {
                        output.push(StreamDelta::TextDelta {
                            delta: text.to_owned(),
                        });
                    }
                } else {
                    output.extend(self.fallback.push(text)?);
                }
            }
            // Inbound reasoning always streams, whatever the outbound replay
            // capability (`supports_reasoning_content` governs only history
            // projection). Gemini and DeepSeek spell it `reasoning`.
            for field in ["reasoning_content", "reasoning"] {
                if let Some(thinking) = delta[field].as_str().filter(|t| !t.is_empty()) {
                    output.push(StreamDelta::ThinkingDelta {
                        delta: thinking.to_owned(),
                        signature: None,
                    });
                }
            }
            if let Some(calls) = delta["tool_calls"].as_array() {
                for fragment in calls {
                    let key = self.call_slot_for(fragment);
                    let call = self.calls.entry(key).or_default();
                    // Gemini/LiteLLM/Azure/vLLM resend the complete id and
                    // function name on every chunk; only genuinely new
                    // fragments may append.
                    if let Some(id) = fragment["id"].as_str().filter(|id| !id.is_empty()) {
                        if call.id.is_empty() {
                            call.id = id.to_owned();
                        } else if call.id != id {
                            call.id.push_str(id);
                        }
                    }
                    if let Some(name) = fragment["function"]["name"].as_str().filter(|n| !n.is_empty())
                    {
                        if call.name.is_empty() {
                            call.name = name.to_owned();
                        } else if call.name != name {
                            call.name.push_str(name);
                        }
                    }
                    if let Some(arguments) = fragment["function"]["arguments"].as_str() {
                        if call.arguments.len().saturating_add(arguments.len()) > 16 * 1024 * 1024 {
                            return Err(AthenaError::Protocol(
                                "Chat Completions tool arguments exceeded 16 MiB".into(),
                            ));
                        }
                        call.arguments.push_str(arguments);
                    }
                }
            }
            if let Some(reason) = choice["finish_reason"].as_str() {
                if !self.finished {
                    self.finished = true;
                    output.extend(self.fallback.finish()?);
                    self.call_slots.clear();
                    for (index, call) in std::mem::take(&mut self.calls) {
                        if call.name.is_empty() {
                            return Err(AthenaError::Protocol(format!(
                                "native tool call {index} has no name"
                            )));
                        }
                        output.push(StreamDelta::ToolCall {
                            id: if call.id.is_empty() {
                                format!("native_call_{index}")
                            } else {
                                call.id
                            },
                            name: call.name,
                            args: if call.arguments.trim().is_empty() {
                                json!({})
                            } else {
                                crate::json_repair::parse_or_repair_tool_json(&call.arguments)?
                            },
                        });
                    }
                    self.finish_reason = Some(reason.to_owned());
                }
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::ConversationTurn;
    use athena_contract::{ModelTarget, ToolSchema};
    use chrono::Utc;
    use futures::TryStreamExt;

    #[test]
    fn fallback_handles_every_split_and_closing_tag_inside_json_string() {
        let text = "before <tool_call>{\"name\":\"run\",\"arguments\":{\"s\":\"</tool_call> 🦀\"}}</tool_call> after";
        for split in 0..=text.len() {
            if !text.is_char_boundary(split) {
                continue;
            }
            let mut parser = ToolCallFallbackParser::default();
            let mut output = parser.push(&text[..split]).unwrap();
            output.extend(parser.push(&text[split..]).unwrap());
            output.extend(parser.finish().unwrap());
            let visible: String = output
                .iter()
                .filter_map(|delta| match delta {
                    StreamDelta::TextDelta { delta } => Some(delta.as_str()),
                    _ => None,
                })
                .collect();
            let tools: Vec<_> = output
                .iter()
                .filter(|delta| matches!(delta, StreamDelta::ToolCall { .. }))
                .collect();
            assert_eq!(visible, "before  after", "split {split}");
            assert_eq!(
                tools,
                vec![&StreamDelta::ToolCall {
                    id: "fallback_call_0".into(),
                    name: "run".into(),
                    args: json!({"s":"</tool_call> 🦀"})
                }]
            );
        }
    }

    #[test]
    fn malformed_and_incomplete_tags_are_lossless_text() {
        for text in [
            "a<tool_call>bad json</tool_call>b",
            "<tool_call>{\"name\":\"x\"}",
            "tail <tool_ca",
            "<tool_call>{\"name\":\"x\",\"arguments\":[]}</tool_call>",
            "<tool_call>{\"name\":bad,\"s\":\"</tool_call><tool_call>{\\\"name\\\":\\\"injected\\\"}</tool_call>\"}</tool_call>",
        ] {
            let output = parse_tool_calls(text).unwrap();
            let joined: String = output
                .into_iter()
                .map(|delta| match delta {
                    StreamDelta::TextDelta { delta } => delta,
                    _ => panic!("invalid input called a tool"),
                })
                .collect();
            assert_eq!(joined, text);
        }
    }

    #[test]
    fn oversized_unresolved_blocks_remain_bounded_lossless_and_cannot_invoke_inner_tags() {
        let mut parser = ToolCallFallbackParser::default();
        let first = format!(
            "<tool_call>{{\"name\":\"large\",\"arguments\":{{\"payload\":\"{}",
            "x".repeat(MAX_PENDING_TOOL_BYTES)
        );
        let mut output = parser.push(&first).unwrap();
        assert!(parser.buffer.len() < CLOSE.len());
        let second =
            "</tool_call><tool_call>{\"name\":\"injected\"}</tool_call>\"}}</tool_call> tail";
        output.extend(parser.push(second).unwrap());
        output.extend(parser.finish().unwrap());
        assert!(output
            .iter()
            .all(|delta| matches!(delta, StreamDelta::TextDelta { .. })));
        let joined: String = output
            .into_iter()
            .filter_map(|delta| match delta {
                StreamDelta::TextDelta { delta } => Some(delta),
                _ => None,
            })
            .collect();
        assert_eq!(joined, first + second);
        assert!(parser.buffer.is_empty());
    }

    #[test]
    fn native_history_keeps_complete_transactions_and_projects_orphans_portably() {
        let turn = |id: &str, role, blocks| ConversationTurn {
            id: id.into(),
            parent_id: None,
            role,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        };
        let turns = vec![
            turn(
                "orphan",
                TurnRole::Tool,
                vec![ContentBlock::ToolResult {
                    tool_call_id: "missing".into(),
                    tool_name: "orphan_tool".into(),
                    content: "raw failure".into(),
                    is_error: true,
                    cache_control: None,
                }],
            ),
            turn(
                "call",
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "pair".into(),
                    name: "search".into(),
                    args: json!({"q":"rust"}),
                }],
            ),
            turn(
                "result",
                TurnRole::Tool,
                vec![ContentBlock::ToolResult {
                    tool_call_id: "pair".into(),
                    tool_name: "search".into(),
                    content: "found".into(),
                    is_error: false,
                    cache_control: None,
                }],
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
        ];
        let req = ModelInvocationRequest {
            research_mode: false,
            session_id: "normalize".into(),
            target: ModelTarget::gpt_6_1_sol_default(),
            static_system_blocks: vec![],
            tools: vec![],
            turns,
            previous_response_id: None,
            store: false,
        };
        let body = payload(&req, CompatCapabilities::default()).unwrap();
        assert_eq!(body["messages"][0]["role"], "user");
        assert!(body["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("orphan_tool"));
        assert_eq!(body["messages"][1]["tool_calls"][0]["id"], "pair");
        assert_eq!(body["messages"][2]["role"], "tool");
        assert_eq!(body["messages"][2]["tool_call_id"], "pair");
        assert!(body["messages"][3].get("tool_calls").is_none());
        assert!(body["messages"][3]["content"]
            .as_str()
            .unwrap()
            .contains("future_tool"));
        assert!(!body.to_string().contains("_athena_portable"));
    }

    #[test]
    fn multiple_calls_nested_function_and_encoded_arguments() {
        let output = parse_tool_calls("<tool_call>{\"function\":{\"name\":\"a\",\"arguments\":\"{\\\"n\\\":1}\"}}</tool_call><tool_call>{\"name\":\"b\",\"parameters\":{}}</tool_call>").unwrap();
        assert_eq!(
            output,
            vec![
                StreamDelta::ToolCall {
                    id: "fallback_call_0".into(),
                    name: "a".into(),
                    args: json!({"n":1})
                },
                StreamDelta::ToolCall {
                    id: "fallback_call_1".into(),
                    name: "b".into(),
                    args: json!({})
                }
            ]
        );
    }

    #[test]
    fn native_tool_fragments_and_reasoning_are_normalized_once() {
        let mut parser = CompatEventParser::new(CompatCapabilities {
            supports_native_tools: true,
            supports_reasoning_content: true,
        });
        let first = parser.parse(json!({"id":"chat1","choices":[{"index":0,"delta":{"reasoning_content":"think","tool_calls":[{"index":0,"id":"c1","function":{"name":"search","arguments":"{\"q\":"}}]}}]})).unwrap();
        assert_eq!(
            first,
            vec![StreamDelta::ThinkingDelta {
                delta: "think".into(),
                signature: None
            }]
        );
        parser.parse(json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"rust\"}"}}]}}]})).unwrap();
        let end = parser
            .parse(json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}))
            .unwrap();
        assert_eq!(
            end[0],
            StreamDelta::ToolCall {
                id: "c1".into(),
                name: "search".into(),
                args: json!({"q":"rust"})
            }
        );
        assert_eq!(end.len(), 2);
        assert!(parser
            .parse(json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn capability_flags_control_native_schema_and_fallback_instruction() {
        let req = ModelInvocationRequest {
            research_mode: false,
            session_id: "test".into(),
            target: ModelTarget::gpt_6_1_sol_default(),
            static_system_blocks: vec![],
            turns: vec![],
            tools: vec![ToolSchema {
                name: "search".into(),
                description: "Search".into(),
                input_schema: json!({"type":"object"}),
                defer_loading: false,
                read_only: true,
            }],
            previous_response_id: None,
            store: false,
        };
        let native = payload(&req, CompatCapabilities::default()).unwrap();
        assert_eq!(native["tools"][0]["function"]["name"], "search");
        let fallback = payload(
            &req,
            CompatCapabilities {
                supports_native_tools: false,
                supports_reasoning_content: false,
            },
        )
        .unwrap();
        assert!(fallback.get("tools").is_none());
        assert!(fallback["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("<tool_call>"));
    }

    #[tokio::test]
    async fn local_http_fallback_stream_preserves_text_and_tool_call() {
        let chunks = [
            json!({"id":"compat-local","choices":[{"index":0,"delta":{"reasoning_content":"reason","content":"start <tool_ca"}}]}),
            json!({"choices":[{"index":0,"delta":{"content":"ll>{\"name\":\"search\",\"arguments\":{\"q\":\"rust\"}}</tool_call> tail"}}]}),
            json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4}}),
        ];
        let events = chunks
            .iter()
            .map(|value| format!("data: {value}\n\n"))
            .collect::<String>()
            + "data: [DONE]\n\n";
        let (base, server) =
            crate::anthropic_messages::tests::mock_http(events, "text/event-stream").await;
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.base_url = Some(base);
        target.wire_protocol = WireProtocol::OpenaiChatCompletions;
        target
            .custom_headers
            .insert("x-custom".into(), "local".into());
        let req = ModelInvocationRequest {
            research_mode: false,
            session_id: "local".into(),
            target,
            static_system_blocks: vec![],
            tools: vec![],
            turns: vec![],
            previous_response_id: None,
            store: false,
        };
        let adapter = OpenaiCompatAdapter::default().with_capabilities(CompatCapabilities {
            supports_native_tools: false,
            supports_reasoning_content: true,
        });
        let output = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            adapter
                .stream_with_key(req.clone(), Some("compat-key"))
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        })
        .await
        .unwrap();
        let text: String = output
            .iter()
            .filter_map(|delta| match delta {
                StreamDelta::TextDelta { delta } => Some(delta.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "start  tail");
        // The adapter seeds a unique per-stream fallback id namespace.
        let tools: Vec<_> = output
            .iter()
            .filter_map(|delta| match delta {
                StreamDelta::ToolCall { id, name, args } => Some((id, name, args)),
                _ => None,
            })
            .collect();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].1, "search");
        assert_eq!(tools[0].2, &json!({"q":"rust"}));
        assert!(
            tools[0].0.starts_with("compat-call-") && tools[0].0.ends_with('0'),
            "unexpected fallback id: {}",
            tools[0].0
        );
        assert!(output.contains(&StreamDelta::ThinkingDelta {
            delta: "reason".into(),
            signature: None
        }));
        let captured = server.await.unwrap().to_ascii_lowercase();
        assert!(captured.starts_with("post /v1/chat/completions "));
        assert!(captured.contains("authorization: bearer compat-key"));
        assert!(captured.contains("x-custom: local"));
    }

    #[test]
    fn repeated_native_id_and_name_chunks_are_not_concatenated() {
        let mut parser = CompatEventParser::new(CompatCapabilities::default());
        // Gemini/LiteLLM/Azure/vLLM resend the full id and name per chunk.
        for _ in 0..3 {
            parser
                .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                    {"index":0,"id":"call_abc","function":{"name":"search","arguments":""}}
                ]}}]}))
                .unwrap();
        }
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"index":0,"function":{"arguments":"{\"q\":\"rust\"}"}}
            ]}}]}))
            .unwrap();
        let end = parser
            .parse(json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}))
            .unwrap();
        assert!(end.contains(&StreamDelta::ToolCall {
            id: "call_abc".into(),
            name: "search".into(),
            args: json!({"q":"rust"})
        }));
        // A genuinely split id still concatenates.
        let mut parser = CompatEventParser::new(CompatCapabilities::default());
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"index":0,"id":"call_","function":{"name":"look","arguments":""}}
            ]}}]}))
            .unwrap();
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"index":0,"id":"split","function":{"name":"up","arguments":"{}"}}
            ]}}]}))
            .unwrap();
        let end = parser
            .parse(json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}))
            .unwrap();
        assert!(end.contains(&StreamDelta::ToolCall {
            id: "call_split".into(),
            name: "lookup".into(),
            args: json!({})
        }));
    }

    #[test]
    fn index_less_parallel_tool_calls_never_collapse_into_one_slot() {
        let mut parser = CompatEventParser::new(CompatCapabilities::default());
        for (id, name, prefix) in [
            ("call_a", "fa", "{\"x\":"),
            ("call_b", "fb", "{\"y\":"),
        ] {
            parser
                .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                    {"id":id,"function":{"name":name,"arguments":prefix}}
                ]}}]}))
                .unwrap();
        }
        // Interleaved index-less continuations resume their own slot.
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"id":"call_b","function":{"arguments":"2}"}}]}}]}))
            .unwrap();
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"id":"call_a","function":{"arguments":"1}"}}]}}]}))
            .unwrap();
        let end = parser
            .parse(json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}))
            .unwrap();
        assert!(end.contains(&StreamDelta::ToolCall {
            id: "call_a".into(),
            name: "fa".into(),
            args: json!({"x":1})
        }));
        assert!(end.contains(&StreamDelta::ToolCall {
            id: "call_b".into(),
            name: "fb".into(),
            args: json!({"y":2})
        }));
    }

    #[test]
    fn late_index_binds_the_id_slot_without_duplicating_state() {
        let mut parser = CompatEventParser::new(CompatCapabilities::default());
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"id":"call_a","function":{"name":"fa","arguments":"{\"x\":"}}]}}]}))
            .unwrap();
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"index":0,"id":"call_a","function":{"arguments":"1}"}}]}}]}))
            .unwrap();
        let end = parser
            .parse(json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}))
            .unwrap();
        assert!(end.contains(&StreamDelta::ToolCall {
            id: "call_a".into(),
            name: "fa".into(),
            args: json!({"x":1})
        }));
    }

    #[test]
    fn fallback_parser_repairs_flash_class_near_json_arguments() {
        // A fenced payload with a trailing comma inside the arguments string
        // dispatches instead of degrading the whole call to plain text.
        let fenced = "<tool_call>{\"name\":\"write\",\"arguments\":\"```json\\n{\\\"path\\\":\\\"a.rs\\\",}\\n```\"}</tool_call>";
        let output = parse_tool_calls(fenced).unwrap();
        assert_eq!(
            output,
            vec![StreamDelta::ToolCall {
                id: "fallback_call_0".into(),
                name: "write".into(),
                args: json!({"path":"a.rs"})
            }]
        );
    }

    #[test]
    fn native_truncated_and_raw_newline_arguments_repair_on_finish() {
        let mut parser = CompatEventParser::new(CompatCapabilities::default());
        // The fragment is valid JSON, but the decoded arguments carry a raw
        // newline inside the string literal — invalid on re-parse.
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"index":0,"id":"c1","function":{"name":"write","arguments":"{\"path\":\"a.rs\",\"content\":\"line1\nline2\"}"}}
            ]}}]}))
            .unwrap();
        let end = parser
            .parse(json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}))
            .unwrap();
        assert!(end.contains(&StreamDelta::ToolCall {
            id: "c1".into(),
            name: "write".into(),
            args: json!({"path":"a.rs","content":"line1\nline2"})
        }));

        // Truncation of one closing delimiter balances deterministically.
        let mut parser = CompatEventParser::new(CompatCapabilities::default());
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"index":0,"id":"c2","function":{"name":"read","arguments":"{\"path\":\"a.rs\",\"start_line\":1"}}
            ]}}]}))
            .unwrap();
        let end = parser
            .parse(json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}))
            .unwrap();
        assert!(end.contains(&StreamDelta::ToolCall {
            id: "c2".into(),
            name: "read".into(),
            args: json!({"path":"a.rs","start_line":1})
        }));
    }

    #[test]
    fn empty_and_null_argument_strings_dispatch_empty_objects() {
        let text = concat!(
            "<tool_call>{\"name\":\"ping\",\"arguments\":\"\"}</tool_call>",
            "<tool_call>{\"name\":\"pong\",\"arguments\":\"   \"}</tool_call>",
            "<tool_call>{\"name\":\"pang\",\"arguments\":\"null\"}</tool_call>"
        );
        let calls: Vec<_> = parse_tool_calls(text)
            .unwrap()
            .into_iter()
            .filter_map(|delta| match delta {
                StreamDelta::ToolCall { name, args, .. } => Some((name, args)),
                _ => None,
            })
            .collect();
        assert_eq!(
            calls,
            vec![
                ("ping".to_owned(), json!({})),
                ("pong".to_owned(), json!({})),
                ("pang".to_owned(), json!({})),
            ]
        );
    }

    #[test]
    fn glm_dialect_detection_covers_providers_and_model_families() {
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.wire_protocol = WireProtocol::OpenaiChatCompletions;
        for (provider, model, expected) in [
            ("zhipu", "glm-5.3-flash", CompatDialect::GlmFlash),
            ("zai", "glm-5.3-flash", CompatDialect::GlmFlash),
            ("GLM", "glm-5.3-flash", CompatDialect::GlmFlash),
            ("custom", "glm-5.3-flash", CompatDialect::GlmFlash),
            ("custom", "GLM-4.6-Air", CompatDialect::GlmFlash),
            ("custom", "qwen3-32b", CompatDialect::Auto),
            ("custom", "glmfoo", CompatDialect::Auto),
        ] {
            target.provider_id = provider.into();
            target.model_id = model.into();
            assert_eq!(CompatDialect::from_target(&target), expected, "{provider}:{model}");
        }
    }

    #[test]
    fn glm_flash_maps_thinking_sampling_and_replays_reasoning() {
        let turn = |id: &str, role, blocks| ConversationTurn {
            id: id.into(),
            parent_id: None,
            role,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        };
        let assistant_thinking = || {
            turn(
                "a1",
                TurnRole::Assistant,
                vec![
                    ContentBlock::Thinking {
                        text: "why".into(),
                        signature: None,
                    },
                    ContentBlock::ToolUse {
                        id: "c1".into(),
                        name: "search".into(),
                        args: json!({"q":"rust"}),
                    },
                ],
            )
        };
        let request = |target: ModelTarget| ModelInvocationRequest {
            research_mode: false,
            session_id: "glm".into(),
            target,
            static_system_blocks: vec![],
            tools: vec![],
            turns: vec![
                assistant_thinking(),
                // The paired result keeps the tool transaction native.
                turn(
                    "r1",
                    TurnRole::Tool,
                    vec![ContentBlock::ToolResult {
                        tool_call_id: "c1".into(),
                        tool_name: "search".into(),
                        content: "found".into(),
                        is_error: false,
                        cache_control: None,
                    }],
                ),
            ],
            previous_response_id: None,
            store: false,
        };
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.provider_id = "zhipu".into();
        target.model_id = "glm-5.3-flash".into();
        target.wire_protocol = WireProtocol::OpenaiChatCompletions;

        // Reasoning active: native thinking switch plus Z.ai sampling defaults.
        target.reasoning_effort = Some(ReasoningEffort::High);
        let body = OpenaiCompatAdapter::default().payload(&request(target.clone())).unwrap();
        assert_eq!(body["thinking"], json!({"type":"enabled"}));
        assert_eq!(body["temperature"], 1.0);
        assert_eq!(body["top_p"], 0.95);
        // Unsigned assistant reasoning replays natively for continuity.
        assert_eq!(body["messages"][0]["reasoning_content"], "why");
        assert_eq!(body["messages"][0]["tool_calls"][0]["id"], "c1");
        assert_eq!(body["messages"][1]["role"], "tool");
        // Effort maps Xhigh/Max the same way.
        for effort in [
            ReasoningEffort::Medium,
            ReasoningEffort::High,
            ReasoningEffort::Xhigh,
            ReasoningEffort::Max,
        ] {
            target.reasoning_effort = Some(effort);
            let body = OpenaiCompatAdapter::default().payload(&request(target.clone())).unwrap();
            assert_eq!(body["thinking"], json!({"type":"enabled"}), "{effort:?}");
        }

        // Low effort disables thinking and emits no sampling defaults.
        target.reasoning_effort = Some(ReasoningEffort::Low);
        let body = OpenaiCompatAdapter::default().payload(&request(target.clone())).unwrap();
        assert_eq!(body["thinking"], json!({"type":"disabled"}));
        assert!(body.get("temperature").is_none());
        assert!(body.get("top_p").is_none());

        // No effort configured: no GLM-specific fields at all.
        target.reasoning_effort = None;
        let body = OpenaiCompatAdapter::default().payload(&request(target.clone())).unwrap();
        assert!(body.get("thinking").is_none());
        assert!(body.get("temperature").is_none());
        // Replay still works: reasoning continuity is effort-independent.
        assert_eq!(body["messages"][0]["reasoning_content"], "why");

        // Explicit sampling overrides replace the dialect defaults.
        target.reasoning_effort = Some(ReasoningEffort::High);
        let body = OpenaiCompatAdapter::default()
            .with_sampling(crate::openai_responses::SamplingOptions {
                temperature: Some(0.2),
                top_p: None,
                logprobs: None,
            })
            .payload(&request(target.clone()))
            .unwrap();
        assert_eq!(body["temperature"], 0.2);
        assert_eq!(body["top_p"], 0.95);
    }

    /// Test double for the environment lookup: explicit overrides only.
    fn env_lookup(
        overrides: Vec<(&'static str, &'static str)>,
    ) -> impl Fn(&str) -> Option<String> {
        move |name: &str| {
            overrides
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        }
    }

    #[test]
    fn glm_base_url_resolution_prefers_specific_env_then_custom_then_official() {
        let env = env_lookup;
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.provider_id = "zai".into();
        target.model_id = "glm-5.3-flash".into();
        target.wire_protocol = WireProtocol::OpenaiChatCompletions;
        assert_eq!(
            resolve_glm_base_url(&target, env(vec![])),
            Some("https://open.bigmodel.cn/api/paas/v4".to_owned())
        );
        assert_eq!(
            resolve_glm_base_url(&target, env(vec![("ZAI_BASE_URL", "https://api.z.ai/api/paas/v4")])),
            Some("https://api.z.ai/api/paas/v4".to_owned())
        );
        assert_eq!(
            resolve_glm_base_url(&target, env(vec![("ZHIPU_BASE_URL", "  ")])),
            Some("https://open.bigmodel.cn/api/paas/v4".to_owned()),
            "blank ZHIPU_BASE_URL falls through"
        );
        // The GLM-specific variables outrank the aggregate custom override.
        assert_eq!(
            resolve_glm_base_url(
                &target,
                env(vec![
                    ("ZHIPU_BASE_URL", "https://open.bigmodel.cn/api/paas/v4"),
                    ("CUSTOM_OPENAI_BASE_URL", "http://localhost:8000/v1")
                ])
            ),
            Some("https://open.bigmodel.cn/api/paas/v4".to_owned())
        );
        // A GLM model id under a generic provider keeps aggregate behavior
        // and no implicit official endpoint.
        target.provider_id = "custom".into();
        assert_eq!(resolve_glm_base_url(&target, env(vec![])), None);
        assert_eq!(
            resolve_glm_base_url(&target, env(vec![("CUSTOM_OPENAI_BASE_URL", "http://localhost:8000/v1")])),
            Some("http://localhost:8000/v1".to_owned())
        );
        // Non-GLM targets never receive a GLM endpoint.
        target.model_id = "qwen3-32b".into();
        assert_eq!(
            resolve_glm_base_url(&target, env(vec![("ZAI_BASE_URL", "https://api.z.ai")])),
            None
        );
    }

    #[tokio::test]
    async fn trailing_usage_only_chunk_wins_once_before_terminal_meta() {
        for ending in ["data: [DONE]\n\n", ""] {
            let chunks = [
                json!({"id":"chat-test","choices":[{"delta":{"content":"ok"}}]}),
                json!({"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":1}}),
                json!({"choices":[],"usage":{"prompt_tokens":15,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":9}}}),
            ];
            let body = chunks
                .iter()
                .map(|v| format!("data: {v}\n\n"))
                .collect::<String>()
                + ending;
            let (base, server) =
                crate::anthropic_messages::tests::mock_http(body, "text/event-stream").await;
            let mut target = ModelTarget::gpt_6_1_sol_default();
            target.wire_protocol = WireProtocol::OpenaiChatCompletions;
            target.base_url = Some(base);
            let req = ModelInvocationRequest {
                research_mode: false,
                session_id: "trailer".into(),
                target,
                static_system_blocks: vec![],
                tools: vec![],
                turns: vec![],
                previous_response_id: None,
                store: false,
            };
            let events: Vec<_> = OpenaiCompatAdapter::default()
                .stream_with_key(req, None)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert!(
                matches!(events.as_slice(), [StreamDelta::TextDelta { delta },
                StreamDelta::Usage { input_tokens: 15, output_tokens: 3, cached_input_tokens: 9, .. },
                StreamDelta::ResponseMeta { stop_reason, .. }] if delta == "ok" && stop_reason == "stop")
            );
            server.await.unwrap();
        }
    }

    #[test]
    fn usage_emits_once_at_stream_end_and_reasoning_always_streams() {
        let mut parser = CompatEventParser::new(CompatCapabilities {
            supports_native_tools: true,
            // Outbound replay stays disabled; inbound reasoning still streams.
            supports_reasoning_content: false,
        });
        let mut deltas = parser
            .parse(json!({"choices":[{"index":0,"delta":{"reasoning_content":"think one","content":"he"}}]}))
            .unwrap();
        deltas.extend(
            parser
                .parse(json!({"choices":[{"index":0,"delta":{"reasoning":"think two","content":"llo"}}]}))
                .unwrap(),
        );
        // Incremental usage chunks never emit mid-stream...
        deltas.extend(
            parser
                .parse(json!({"choices":[{"index":0,"delta":{}}],"usage":{"prompt_tokens":10,"completion_tokens":3}}))
                .unwrap(),
        );
        assert!(deltas.contains(&StreamDelta::ThinkingDelta {
            delta: "think one".into(),
            signature: None
        }));
        assert!(deltas.contains(&StreamDelta::ThinkingDelta {
            delta: "think two".into(),
            signature: None
        }));
        assert!(deltas
            .iter()
            .all(|delta| !matches!(delta, StreamDelta::Usage { .. })));
        // ...they coalesce onto the single end-of-stream emission.
        let end = parser
            .parse(json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":25,"completion_tokens":9,"prompt_tokens_details":{"cached_tokens":5}}}))
            .unwrap();
        assert_eq!(
            end.iter().find(|delta| matches!(delta, StreamDelta::Usage { .. })),
            Some(&StreamDelta::Usage {
                input_tokens: 25,
                output_tokens: 9,
                cached_input_tokens: 5,
                cost_usd: 0.0,
            })
        );
        assert!(end
            .iter()
            .any(|delta| matches!(delta, StreamDelta::ResponseMeta { .. })));
        assert_eq!(end.iter().filter(|delta| matches!(delta, StreamDelta::Usage { .. })).count(), 1);
    }

    #[test]
    fn user_images_project_to_image_url_parts_and_developer_turns_map_post_prefix() {
        const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
        let turn = |id: &str, role, blocks| ConversationTurn {
            id: id.into(),
            parent_id: None,
            role,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        };
        let req = ModelInvocationRequest {
            research_mode: false,
            session_id: "vision".into(),
            target: ModelTarget::gpt_6_1_sol_default(),
            static_system_blocks: vec![],
            tools: vec![],
            turns: vec![
                turn(
                    "system",
                    TurnRole::System,
                    vec![ContentBlock::Text {
                        text: "top rules".into(),
                        cache_control: None,
                    }],
                ),
                turn(
                    "u1",
                    TurnRole::User,
                    vec![ContentBlock::Text {
                        text: format!("look data:image/png;base64,{PNG} now"),
                        cache_control: None,
                    }],
                ),
                turn(
                    "dev",
                    TurnRole::Developer,
                    vec![ContentBlock::Text {
                        text: "stay terse".into(),
                        cache_control: None,
                    }],
                ),
            ],
            previous_response_id: None,
            store: false,
        };
        let body = payload(&req, CompatCapabilities::default()).unwrap();
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0]["role"], "system");
        // Multimodal user text becomes a typed content array.
        assert_eq!(messages[1]["role"], "user");
        let content = messages[1]["content"].as_array().unwrap();
        assert_eq!(content.len(), 3);
        assert_eq!(content[0]["type"], "text");
        assert_eq!(content[0]["text"], "look ");
        assert_eq!(content[1]["type"], "image_url");
        assert_eq!(
            content[1]["image_url"]["url"],
            format!("data:image/png;base64,{PNG}")
        );
        assert_eq!(content[2]["type"], "text");
        assert_eq!(content[2]["text"], " now");
        // Post-prefix developer instructions ride as a user turn instead of
        // inserting a second system message mid-conversation.
        assert_eq!(messages[2]["role"], "user");
        assert_eq!(messages[2]["content"], json!("stay terse"));
    }
}
