//! Authenticated official CLI bridges. Executables are invoked directly, never through a shell.
//!
//! The returned stream owns the process. Dropping it kills the child and aborts its stderr
//! reader; stderr is drained concurrently with stdout to prevent pipe backpressure deadlocks.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, DeltaStream, ModelInvocationRequest, ProviderAdapter,
    StreamDelta, WireProtocol,
};
use futures::stream;
use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};
use tokio::task::JoinHandle;

/// Supported authenticated CLI command dialects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CliKind {
    Antigravity,
    Claude,
    Codex,
}

impl CliKind {
    fn parse(value: &str) -> Option<Self> {
        match value
            .trim_start_matches("cli://")
            .to_ascii_lowercase()
            .as_str()
        {
            "agy" | "antigravity" | "google-antigravity" => Some(Self::Antigravity),
            "claude" | "anthropic" | "claude-cli" => Some(Self::Claude),
            "codex" | "openai" | "codex-cli" => Some(Self::Codex),
            _ => None,
        }
    }

    fn executable(self) -> &'static str {
        match self {
            Self::Antigravity => "agy",
            Self::Claude => "claude",
            Self::Codex => "codex",
        }
    }

    fn arguments(self, prompt: String) -> Vec<String> {
        match self {
            Self::Antigravity | Self::Claude => vec![
                "-p".into(),
                prompt,
                "--output-format".into(),
                "stream-json".into(),
            ],
            Self::Codex => vec!["exec".into(), "--json".into(), prompt],
        }
    }
}

/// Configurable bridge to the user's already-authenticated official CLIs.
#[derive(Debug, Clone)]
pub struct CliBridge {
    executables: BTreeMap<CliKind, PathBuf>,
    kind: Option<CliKind>,
    post_eof_timeout: Duration,
    stderr_limit: usize,
    max_line_bytes: usize,
}

impl Default for CliBridge {
    fn default() -> Self {
        Self {
            executables: BTreeMap::new(),
            kind: None,
            post_eof_timeout: Duration::from_secs(2),
            stderr_limit: 64 * 1024,
            max_line_bytes: 16 * 1024 * 1024,
        }
    }
}

impl CliBridge {
    pub fn new() -> Self {
        Self::default()
    }

    /// Select a CLI regardless of the request's provider name.
    pub fn with_kind(mut self, kind: CliKind) -> Self {
        self.kind = Some(kind);
        self
    }

    /// Override a trusted executable path without introducing command-string parsing.
    pub fn with_executable(mut self, kind: CliKind, executable: impl Into<PathBuf>) -> Self {
        self.executables.insert(kind, executable.into());
        self
    }

    /// Bound both process exit and stderr draining once stdout reaches EOF.
    pub fn with_post_eof_timeout(mut self, timeout: Duration) -> Self {
        self.post_eof_timeout = timeout;
        self
    }

    /// Keep only this many trailing stderr bytes while continuing to drain the pipe.
    pub fn with_stderr_limit(mut self, bytes: usize) -> Self {
        self.stderr_limit = bytes;
        self
    }

    /// Oversized JSONL records fail explicitly instead of being silently truncated.
    pub fn with_max_line_bytes(mut self, bytes: usize) -> Self {
        self.max_line_bytes = bytes.max(1);
        self
    }

    fn command(&self, req: &ModelInvocationRequest) -> Result<Command, AthenaError> {
        let kind = self
            .kind
            .or_else(|| req.target.base_url.as_deref().and_then(CliKind::parse))
            .or_else(|| CliKind::parse(&req.target.provider_id))
            .ok_or_else(|| {
                AthenaError::Config(format!(
                    "unknown CLI provider {}; configure agy, claude, or codex",
                    req.target.provider_id
                ))
            })?;
        // Preserve every block, including opaque reasoning and signed thinking.
        let prompt = serde_json::to_string(&json!({
            "system": req.static_system_blocks,
            "tools": req.tools,
            "conversation": req.turns,
        }))?;
        let executable = self
            .executables
            .get(&kind)
            .cloned()
            .unwrap_or_else(|| PathBuf::from(kind.executable()));
        let mut command = Command::new(executable);
        command.args(kind.arguments(prompt));
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command.kill_on_drop(true);
        Ok(command)
    }
}

#[async_trait]
impl ProviderAdapter for CliBridge {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::CliBridge
    }

    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        let provider = req.target.provider_id.clone();
        let mut child = self.command(&req)?.spawn().map_err(|error| {
            provider_error(
                &provider,
                format!("could not spawn authenticated CLI: {error}"),
            )
        })?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| provider_error(&provider, "missing stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| provider_error(&provider, "missing stderr"))?;
        let state = CliStreamState {
            child,
            stdout: BufReader::new(stdout),
            stderr: StderrDrain::new(stderr, self.stderr_limit),
            parser: CliJsonlParser::new(),
            pending: VecDeque::new(),
            provider,
            done: false,
            post_eof_timeout: self.post_eof_timeout,
            max_line_bytes: self.max_line_bytes,
        };
        Ok(Box::pin(stream::unfold(state, |mut state| async move {
            let next = state.next().await;
            next.map(|item| (item, state))
        })))
    }

    async fn compact(&self, _req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        Err(AthenaError::Config(
            "official CLI bridges do not expose stateless compaction".into(),
        ))
    }
}

fn provider_error(provider: &str, message: impl Into<String>) -> AthenaError {
    AthenaError::Provider {
        provider: provider.to_owned(),
        status: None,
        retry_after_secs: None,
        message: message.into(),
    }
}

struct CliStreamState {
    child: Child,
    stdout: BufReader<ChildStdout>,
    stderr: StderrDrain,
    parser: CliJsonlParser,
    pending: VecDeque<StreamDelta>,
    provider: String,
    done: bool,
    post_eof_timeout: Duration,
    max_line_bytes: usize,
}

impl CliStreamState {
    async fn next(&mut self) -> Option<Result<StreamDelta, AthenaError>> {
        loop {
            if let Some(delta) = self.pending.pop_front() {
                return Some(Ok(delta));
            }
            if self.done {
                return None;
            }
            match read_bounded_line(&mut self.stdout, self.max_line_bytes).await {
                Ok(Some(line)) => match self.parser.parse_line(&line) {
                    Ok(deltas) => self.pending.extend(deltas),
                    Err(error) => {
                        self.done = true;
                        let _ = self.child.start_kill();
                        return Some(Err(error));
                    }
                },
                Err(error) => {
                    self.done = true;
                    let _ = self.child.start_kill();
                    return Some(Err(provider_error(&self.provider, error.to_string())));
                }
                Ok(None) => {
                    self.done = true;
                    let status =
                        tokio::time::timeout(self.post_eof_timeout, self.child.wait()).await;
                    let status = match status {
                        Ok(Ok(status)) => status,
                        Ok(Err(error)) => {
                            return Some(Err(provider_error(&self.provider, error.to_string())))
                        }
                        Err(_) => {
                            let _ = self.child.start_kill();
                            let _ = tokio::time::timeout(self.post_eof_timeout, self.child.wait())
                                .await;
                            self.stderr.finish(self.post_eof_timeout).await;
                            return Some(Err(provider_error(
                                &self.provider,
                                "CLI did not exit within the configured timeout after stdout EOF",
                            )));
                        }
                    };
                    self.stderr.finish(self.post_eof_timeout).await;
                    if !status.success() {
                        return Some(Err(provider_error(
                            &self.provider,
                            format!("CLI exited with {status}: {}", self.stderr.diagnostics()),
                        )));
                    }
                    match self.parser.finish() {
                        Ok(deltas) => self.pending.extend(deltas),
                        Err(error) => return Some(Err(error)),
                    }
                }
            }
        }
    }
}

/// Read a UTF-8 record across arbitrary pipe-read splits with a strict allocation bound.
async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    maximum: usize,
) -> Result<Option<String>, std::io::Error> {
    let mut record = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if record.is_empty() {
                return Ok(None);
            }
            break;
        }
        let end = available.iter().position(|byte| *byte == b'\n');
        let count = end.map_or(available.len(), |index| index + 1);
        if record.len().saturating_add(count) > maximum {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "CLI JSONL record exceeds configured limit",
            ));
        }
        record.extend_from_slice(&available[..count]);
        reader.consume(count);
        if end.is_some() {
            break;
        }
    }
    String::from_utf8(record)
        .map(Some)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
}

struct StderrDrain {
    task: JoinHandle<()>,
    tail: Arc<Mutex<VecDeque<u8>>>,
}

impl StderrDrain {
    fn new<R: AsyncRead + Unpin + Send + 'static>(mut reader: R, maximum: usize) -> Self {
        let tail = Arc::new(Mutex::new(VecDeque::new()));
        let output = Arc::clone(&tail);
        let task = tokio::spawn(async move {
            let mut chunk = [0_u8; 8192];
            while let Ok(count) = reader.read(&mut chunk).await {
                if count == 0 {
                    break;
                }
                let mut tail = output
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for byte in &chunk[..count] {
                    if maximum > 0 {
                        if tail.len() == maximum {
                            tail.pop_front();
                        }
                        tail.push_back(*byte);
                    }
                }
            }
        });
        Self { task, tail }
    }

    async fn finish(&mut self, timeout: Duration) {
        if tokio::time::timeout(timeout, &mut self.task).await.is_err() {
            self.task.abort();
        }
    }

    fn diagnostics(&self) -> String {
        let bytes: Vec<_> = self
            .tail
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .copied()
            .collect();
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

impl Drop for StderrDrain {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Default)]
struct ToolBuffer {
    id: String,
    name: String,
    initial: Value,
    arguments: String,
}

/// Stateful JSONL normalization for Claude/Antigravity messages and Codex exec events.
///
/// Retain a parser for the whole stream to join partial arguments and avoid replaying
/// text and tool calls when a CLI reports its final assistant-message snapshot.
#[derive(Default)]
pub struct CliJsonlParser {
    response_id: Option<String>,
    tools: BTreeMap<u64, ToolBuffer>,
    emitted_tools: HashSet<String>,
    streamed_text: String,
    streamed_thinking: String,
    completed_items: HashSet<String>,
    emitted_meta: bool,
    emitted_usage: bool,
    input_tokens: u64,
    output_tokens: u64,
    cached_input_tokens: u64,
    cost_usd: f64,
}

impl CliJsonlParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn parse_line(&mut self, line: &str) -> Result<Vec<StreamDelta>, AthenaError> {
        let line = line.trim().trim_start_matches('\u{feff}');
        if line.is_empty() {
            return Ok(Vec::new());
        }
        let event: Value = serde_json::from_str(line)
            .map_err(|error| AthenaError::Protocol(format!("invalid CLI JSONL record: {error}")))?;
        self.parse_event(&event)
    }

    fn parse_event(&mut self, event: &Value) -> Result<Vec<StreamDelta>, AthenaError> {
        let mut output = Vec::new();
        let kind = event["type"].as_str().unwrap_or_default();
        if kind == "stream_event" {
            return self.parse_event(&event["event"]);
        }
        if event["is_error"].as_bool() == Some(true) || kind == "error" || kind == "turn.failed" {
            let message = event
                .pointer("/error/message")
                .and_then(Value::as_str)
                .or_else(|| event["message"].as_str())
                .or_else(|| event["result"].as_str())
                .unwrap_or("CLI reported an error");
            return Err(provider_error("cli", message));
        }
        match kind {
            "thread.started" => {
                self.response_id = string_at(event, "thread_id");
            }
            "message_start" => {
                self.streamed_text.clear();
                self.streamed_thinking.clear();
                self.response_id = string_at(&event["message"], "id");
                if let Some(usage) = event["message"].get("usage") {
                    self.usage(usage, &mut output);
                }
            }
            "content_block_start" => {
                let block = &event["content_block"];
                if block["type"] == "tool_use" {
                    let index = event["index"].as_u64().unwrap_or(0);
                    self.tools.insert(
                        index,
                        ToolBuffer {
                            id: string_at(block, "id")
                                .unwrap_or_else(|| format!("cli-tool-{index}")),
                            name: string_at(block, "name").unwrap_or_default(),
                            initial: block.get("input").cloned().unwrap_or_else(|| json!({})),
                            arguments: String::new(),
                        },
                    );
                } else if block["type"] == "text" {
                    self.text(
                        block["text"].as_str().unwrap_or_default(),
                        false,
                        &mut output,
                    );
                } else if block["type"] == "thinking" {
                    self.thinking(
                        block["thinking"].as_str().unwrap_or_default(),
                        string_at(block, "signature"),
                        false,
                        &mut output,
                    );
                }
            }
            "content_block_delta" => {
                let delta = &event["delta"];
                match delta["type"].as_str().unwrap_or_default() {
                    "text_delta" => self.text(
                        delta["text"].as_str().unwrap_or_default(),
                        false,
                        &mut output,
                    ),
                    "thinking_delta" => self.thinking(
                        delta["thinking"].as_str().unwrap_or_default(),
                        None,
                        false,
                        &mut output,
                    ),
                    "signature_delta" => {
                        self.thinking("", string_at(delta, "signature"), false, &mut output)
                    }
                    "input_json_delta" => {
                        let index = event["index"].as_u64().unwrap_or(0);
                        let tool = self.tools.get_mut(&index).ok_or_else(|| {
                            AthenaError::Protocol(
                                "CLI tool argument delta has no content_block_start".into(),
                            )
                        })?;
                        tool.arguments
                            .push_str(delta["partial_json"].as_str().unwrap_or_default());
                    }
                    _ => {}
                }
            }
            "content_block_stop" => {
                let index = event["index"].as_u64().unwrap_or(0);
                if let Some(tool) = self.tools.remove(&index) {
                    self.tool(tool, &mut output)?;
                }
            }
            "message_delta" => {
                if let Some(usage) = event.get("usage") {
                    self.usage(usage, &mut output);
                }
                if let Some(reason) = event.pointer("/delta/stop_reason").and_then(Value::as_str) {
                    self.meta(reason, &mut output);
                }
            }
            "message_stop" => self.meta("end_turn", &mut output),
            "assistant" | "message" => {
                let message = event.get("message").unwrap_or(event);
                if let Some(id) = string_at(message, "id") {
                    if self
                        .response_id
                        .as_ref()
                        .is_some_and(|previous| previous != &id)
                    {
                        self.streamed_text.clear();
                        self.streamed_thinking.clear();
                    }
                    self.response_id = Some(id);
                }
                if let Some(blocks) = message["content"].as_array() {
                    self.blocks(blocks, &mut output)?;
                } else if let Some(text) = message["content"].as_str() {
                    self.text(text, true, &mut output);
                }
                if let Some(usage) = message.get("usage") {
                    self.usage(usage, &mut output);
                }
                if let Some(reason) = message["stop_reason"].as_str() {
                    self.meta(reason, &mut output);
                }
            }
            "item.completed" => {
                let item = &event["item"];
                if let Some(id) = string_at(item, "id") {
                    if !self.completed_items.insert(id) {
                        return Ok(output);
                    }
                }
                match item["type"].as_str().unwrap_or_default() {
                    "agent_message" => self.text(
                        item["text"].as_str().unwrap_or_default(),
                        false,
                        &mut output,
                    ),
                    "reasoning" => self.thinking(
                        item["text"].as_str().unwrap_or_default(),
                        None,
                        false,
                        &mut output,
                    ),
                    "function_call" | "tool_use" => {
                        self.blocks(std::slice::from_ref(item), &mut output)?
                    }
                    _ => {}
                }
            }
            "turn.completed" => {
                if let Some(usage) = event.get("usage") {
                    self.usage(usage, &mut output);
                }
                self.meta("end_turn", &mut output);
            }
            "result" => {
                if let Some(text) = event["result"].as_str() {
                    self.text(text, true, &mut output);
                }
                if let Some(usage) = event.get("usage") {
                    if !self.emitted_usage {
                        self.usage(usage, &mut output);
                    }
                }
                if self.response_id.is_none() {
                    self.response_id = string_at(event, "session_id");
                }
                self.meta(event["subtype"].as_str().unwrap_or("end_turn"), &mut output);
            }
            "text" | "text_delta" | "response.output_text.delta" => {
                let text = event["delta"]
                    .as_str()
                    .or_else(|| event["text"].as_str())
                    .unwrap_or_default();
                self.text(text, false, &mut output);
            }
            "thinking" | "thinking_delta" | "response.reasoning_summary_text.delta" => {
                let text = event["delta"]
                    .as_str()
                    .or_else(|| event["thinking"].as_str())
                    .or_else(|| event["text"].as_str())
                    .unwrap_or_default();
                self.thinking(text, string_at(event, "signature"), false, &mut output);
            }
            "tool_call" => {
                self.blocks(std::slice::from_ref(event), &mut output)?;
            }
            "usage" => self.usage(event.get("usage").unwrap_or(event), &mut output),
            "response.completed" => {
                let response = &event["response"];
                if let Some(id) = string_at(response, "id") {
                    self.response_id = Some(id);
                }
                if let Some(usage) = response.get("usage") {
                    self.usage(usage, &mut output);
                }
                self.meta(
                    response["status"].as_str().unwrap_or("completed"),
                    &mut output,
                );
            }
            // Initialization, tool execution progress and telemetry are not assistant text.
            _ => {}
        }
        Ok(output)
    }

    fn text(&mut self, text: &str, replay: bool, output: &mut Vec<StreamDelta>) {
        let text = if replay {
            text.strip_prefix(&self.streamed_text).unwrap_or(text)
        } else {
            text
        };
        if !text.is_empty() {
            self.streamed_text.push_str(text);
            output.push(StreamDelta::TextDelta { delta: text.into() });
        }
    }

    fn thinking(
        &mut self,
        text: &str,
        signature: Option<String>,
        replay: bool,
        output: &mut Vec<StreamDelta>,
    ) {
        let text = if replay {
            text.strip_prefix(&self.streamed_thinking).unwrap_or(text)
        } else {
            text
        };
        if !text.is_empty() || signature.is_some() {
            self.streamed_thinking.push_str(text);
            output.push(StreamDelta::ThinkingDelta {
                delta: text.into(),
                signature,
            });
        }
    }

    fn blocks(
        &mut self,
        blocks: &[Value],
        output: &mut Vec<StreamDelta>,
    ) -> Result<(), AthenaError> {
        let previous_text = self.streamed_text.clone();
        let previous_thinking = self.streamed_thinking.clone();
        let mut text_offset = 0;
        let mut thinking_offset = 0;
        for block in blocks {
            match block["type"].as_str().unwrap_or_default() {
                "text" => {
                    let text = block["text"].as_str().unwrap_or_default();
                    self.text(
                        snapshot_suffix(text, &previous_text, text_offset),
                        false,
                        output,
                    );
                    text_offset += text.len();
                }
                "thinking" => {
                    let text = block["thinking"].as_str().unwrap_or_default();
                    self.thinking(
                        snapshot_suffix(text, &previous_thinking, thinking_offset),
                        string_at(block, "signature"),
                        false,
                        output,
                    );
                    thinking_offset += text.len();
                }
                "tool_use" | "function_call" | "tool_call" => {
                    let id = string_at(block, "id")
                        .or_else(|| string_at(block, "call_id"))
                        .ok_or_else(|| {
                            AthenaError::Protocol("CLI tool call is missing its id".into())
                        })?;
                    let arguments = block
                        .get("input")
                        .or_else(|| block.get("args"))
                        .or_else(|| block.get("arguments"))
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    let (initial, arguments) = if let Value::String(arguments) = arguments {
                        (Value::Null, arguments)
                    } else {
                        (arguments, String::new())
                    };
                    self.tool(
                        ToolBuffer {
                            id,
                            name: string_at(block, "name").unwrap_or_default(),
                            initial,
                            arguments,
                        },
                        output,
                    )?;
                }
                "encrypted_reasoning" | "reasoning" => {
                    if let Some(encrypted_content) = string_at(block, "encrypted_content") {
                        output.push(StreamDelta::EncryptedReasoning { encrypted_content });
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn tool(&mut self, tool: ToolBuffer, output: &mut Vec<StreamDelta>) -> Result<(), AthenaError> {
        if self.emitted_tools.contains(&tool.id) {
            return Ok(());
        }
        let args = if tool.arguments.is_empty() {
            tool.initial
        } else {
            serde_json::from_str(&tool.arguments).map_err(|error| {
                AthenaError::Protocol(format!("invalid CLI tool arguments: {error}"))
            })?
        };
        self.emitted_tools.insert(tool.id.clone());
        output.push(StreamDelta::ToolCall {
            id: tool.id,
            name: tool.name,
            args,
        });
        Ok(())
    }

    fn usage(&mut self, usage: &Value, output: &mut Vec<StreamDelta>) {
        // Usage events are provider snapshots, matching the HTTP adapters.
        self.emitted_usage = true;
        if let Some(tokens) = usage["input_tokens"].as_u64() {
            self.input_tokens = tokens;
        }
        if let Some(tokens) = usage["output_tokens"].as_u64() {
            self.output_tokens = tokens;
        }
        if let Some(tokens) = usage["cached_input_tokens"]
            .as_u64()
            .or_else(|| usage["cache_read_input_tokens"].as_u64())
            .or_else(|| {
                usage
                    .pointer("/input_tokens_details/cached_tokens")
                    .and_then(Value::as_u64)
            })
        {
            self.cached_input_tokens = tokens;
        }
        if let Some(cost) = usage["cost_usd"].as_f64() {
            self.cost_usd = cost;
        }
        output.push(StreamDelta::Usage {
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cached_input_tokens: self.cached_input_tokens,
            cost_usd: self.cost_usd,
        });
    }

    fn meta(&mut self, reason: &str, output: &mut Vec<StreamDelta>) {
        if !self.emitted_meta {
            self.emitted_meta = true;
            output.push(StreamDelta::ResponseMeta {
                response_id: self.response_id.clone(),
                stop_reason: reason.into(),
            });
        }
    }

    /// Complete pending tool records and emit completion metadata at a successful EOF.
    pub fn finish(&mut self) -> Result<Vec<StreamDelta>, AthenaError> {
        let mut output = Vec::new();
        for (_, tool) in std::mem::take(&mut self.tools) {
            self.tool(tool, &mut output)?;
        }
        self.meta("end_turn", &mut output);
        Ok(output)
    }
}

fn string_at(value: &Value, field: &str) -> Option<String> {
    value[field].as_str().map(str::to_owned)
}

fn snapshot_suffix<'a>(text: &'a str, previous: &str, offset: usize) -> &'a str {
    let Some(remaining) = previous.get(offset..) else {
        return text;
    };
    if remaining.starts_with(text) {
        ""
    } else {
        text.strip_prefix(remaining).unwrap_or(text)
    }
}

/// Normalize a self-contained record. Use CliJsonlParser for multi-record streams.
pub fn parse_cli_line(line: &str) -> Result<Vec<StreamDelta>, AthenaError> {
    CliJsonlParser::new().parse_line(line)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::ModelTarget;
    use tokio::io::AsyncWriteExt;

    fn request(provider: &str) -> ModelInvocationRequest {
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.wire_protocol = WireProtocol::CliBridge;
        target.provider_id = provider.into();
        ModelInvocationRequest {
            session_id: "session".into(),
            target,
            static_system_blocks: Vec::new(),
            tools: Vec::new(),
            turns: Vec::new(),
            previous_response_id: None,
            store: false,
        }
    }

    #[test]
    fn official_commands_pass_prompt_as_one_argument() {
        let prompt = "user text; $(never-run) & quotation \"".to_string();
        assert_eq!(
            CliKind::Codex.arguments(prompt.clone()),
            vec!["exec", "--json", &prompt]
        );
        for kind in [CliKind::Claude, CliKind::Antigravity] {
            assert_eq!(
                kind.arguments(prompt.clone()),
                vec!["-p", &prompt, "--output-format", "stream-json"]
            );
        }
        let command = CliBridge::new()
            .command(&request("claude"))
            .expect("command");
        assert_eq!(command.as_std().get_program(), "claude");
        assert_eq!(command.as_std().get_args().count(), 4);
    }

    #[test]
    fn codex_jsonl_normalizes_text_reasoning_usage_and_thread() {
        let mut parser = CliJsonlParser::new();
        assert!(parser
            .parse_line(r#"{"type":"thread.started","thread_id":"thread-1"}"#)
            .expect("thread")
            .is_empty());
        assert_eq!(parser.parse_line(r#"{"type":"item.completed","item":{"id":"item-1","type":"agent_message","text":"hello"}}"#).expect("message"),
            vec![StreamDelta::TextDelta { delta: "hello".into() }]);
        assert!(parser.parse_line(r#"{"type":"item.completed","item":{"id":"item-1","type":"agent_message","text":"hello"}}"#).expect("duplicate").is_empty());
        assert_eq!(
            parser
                .parse_line(
                    r#"{"type":"item.completed","item":{"type":"reasoning","text":"check"}}"#
                )
                .expect("reasoning"),
            vec![StreamDelta::ThinkingDelta {
                delta: "check".into(),
                signature: None
            }]
        );
        let final_events = parser.parse_line(r#"{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":3,"cached_input_tokens":4}}"#).expect("complete");
        assert_eq!(
            final_events,
            vec![
                StreamDelta::Usage {
                    input_tokens: 10,
                    output_tokens: 3,
                    cached_input_tokens: 4,
                    cost_usd: 0.0
                },
                StreamDelta::ResponseMeta {
                    response_id: Some("thread-1".into()),
                    stop_reason: "end_turn".into()
                },
            ]
        );
        assert!(parser.finish().expect("finish").is_empty());
    }

    #[test]
    fn claude_tool_arguments_signatures_and_final_replay() {
        let mut parser = CliJsonlParser::new();
        let text = parser.parse_line(r#"{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}}"#).expect("text");
        assert_eq!(
            text,
            vec![StreamDelta::TextDelta {
                delta: "hello".into()
            }]
        );
        assert!(parser
            .parse_line(
                r#"{"type":"assistant","message":{"content":[{"type":"text","text":"hello"}]}}"#
            )
            .expect("replay")
            .is_empty());
        assert_eq!(parser.parse_line(r#"{"type":"content_block_delta","delta":{"type":"signature_delta","signature":"signed"}}"#).expect("signature"),
            vec![StreamDelta::ThinkingDelta { delta: String::new(), signature: Some("signed".into()) }]);
        parser.parse_line(r#"{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"tool-1","name":"search","input":{}}}"#).expect("start");
        parser.parse_line(r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"q\":"}}"#).expect("args 1");
        parser.parse_line(r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"\"rust\"}"}}"#).expect("args 2");
        assert_eq!(
            parser
                .parse_line(r#"{"type":"content_block_stop","index":1}"#)
                .expect("stop"),
            vec![StreamDelta::ToolCall {
                id: "tool-1".into(),
                name: "search".into(),
                args: json!({"q": "rust"})
            }]
        );
        assert!(parser.parse_line(r#"{"type":"assistant","message":{"content":[{"type":"tool_use","id":"tool-1","name":"search","input":{"q":"rust"}}]}}"#).expect("tool replay").is_empty());
    }

    #[test]
    fn agy_jsonl_and_reported_errors() {
        assert_eq!(
            parse_cli_line(
                r#"{"type":"assistant","message":{"content":[{"type":"text","text":"ready"}]}}"#
            )
            .expect("agy"),
            vec![StreamDelta::TextDelta {
                delta: "ready".into()
            }]
        );
        assert!(
            parse_cli_line(r#"{"type":"result","is_error":true,"result":"login required"}"#)
                .is_err()
        );
        assert!(parse_cli_line("{broken").is_err());
        assert!(parse_cli_line(" \r\n").expect("blank").is_empty());
    }

    #[test]
    fn final_multiblock_snapshot_does_not_duplicate_streamed_text() {
        let mut parser = CliJsonlParser::new();
        parser
            .parse_line(r#"{"type":"text_delta","delta":"onetwo"}"#)
            .expect("delta");
        assert!(parser.parse_line(r#"{"type":"assistant","message":{"content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]}}"#).expect("snapshot").is_empty());
        assert_eq!(parser.parse_line(r#"{"type":"assistant","message":{"content":[{"type":"text","text":"one"},{"type":"text","text":"two!"}]}}"#).expect("extended snapshot"),
            vec![StreamDelta::TextDelta { delta: "!".into() }]);
    }

    #[test]
    fn usage_retains_input_when_output_only_delta_arrives() {
        let mut parser = CliJsonlParser::new();
        parser.parse_line(r#"{"type":"message_start","message":{"id":"m1","usage":{"input_tokens":12,"cache_read_input_tokens":5}}}"#).expect("input usage");
        assert_eq!(
            parser
                .parse_line(r#"{"type":"message_delta","usage":{"output_tokens":7}}"#)
                .expect("output usage"),
            vec![StreamDelta::Usage {
                input_tokens: 12,
                output_tokens: 7,
                cached_input_tokens: 5,
                cost_usd: 0.0
            }]
        );
    }

    // This test is also a shell-free native child-process fixture. The parent consumes
    // libtest's preamble through the explicit marker; process::exit avoids its epilogue.
    #[test]
    fn cli_process_fixture() {
        let Some(mode) = std::env::var_os("ATHENA_CLI_TEST_FIXTURE_MODE") else {
            return;
        };
        use std::io::Write;
        println!("ATHENA_CLI_FIXTURE_START");
        std::io::stdout().flush().expect("marker");
        match mode.to_str().expect("fixture mode") {
            "stderr_failure" => {
                let mut stderr = std::io::stderr().lock();
                stderr
                    .write_all(&vec![b'x'; 128 * 1024])
                    .expect("large stderr");
                stderr.write_all(b"fixture failure tail").expect("tail");
                stderr.flush().expect("stderr");
                println!(r#"{{"type":"text","text":"partial"}}"#);
                std::process::exit(7);
            }
            "heartbeat" => {
                println!(r#"{{"type":"text","text":"started"}}"#);
                std::io::stdout().flush().expect("delta");
                let path = PathBuf::from(
                    std::env::var_os("ATHENA_CLI_TEST_HEARTBEAT").expect("heartbeat path"),
                );
                for tick in 0..1000 {
                    std::fs::write(&path, tick.to_string()).expect("write heartbeat");
                    std::thread::sleep(Duration::from_millis(10));
                }
                std::process::exit(0);
            }
            "success" => {
                print!(r#"{{"type":"text","text":"complete"}}"#);
                std::io::stdout().flush().expect("delta");
                std::process::exit(0);
            }
            _ => std::process::exit(3),
        }
    }

    async fn native_fixture(mode: &str, heartbeat: Option<&std::path::Path>) -> CliStreamState {
        let mut command = Command::new(std::env::current_exe().expect("test exe"));
        command
            .args([
                "--exact",
                "cli_bridge::tests::cli_process_fixture",
                "--nocapture",
            ])
            .env("ATHENA_CLI_TEST_FIXTURE_MODE", mode)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(path) = heartbeat {
            command.env("ATHENA_CLI_TEST_HEARTBEAT", path);
        }
        let mut child = command.spawn().expect("spawn native fixture");
        let mut stdout = BufReader::new(child.stdout.take().expect("stdout"));
        let stderr = StderrDrain::new(child.stderr.take().expect("stderr"), 64);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let mut line = String::new();
                assert!(
                    stdout.read_line(&mut line).await.expect("marker line") > 0,
                    "fixture marker missing"
                );
                if line.trim() == "ATHENA_CLI_FIXTURE_START" {
                    break;
                }
            }
        })
        .await
        .expect("fixture initialization timeout");
        CliStreamState {
            child,
            stdout,
            stderr,
            parser: CliJsonlParser::new(),
            pending: VecDeque::new(),
            provider: "fixture".into(),
            done: false,
            post_eof_timeout: Duration::from_millis(250),
            max_line_bytes: 1024,
        }
    }

    #[tokio::test]
    async fn native_process_drains_large_stderr_and_reports_nonzero_exit() {
        let mut state = native_fixture("stderr_failure", None).await;
        assert_eq!(
            state.next().await.expect("delta").expect("text"),
            StreamDelta::TextDelta {
                delta: "partial".into()
            }
        );
        let error = state
            .next()
            .await
            .expect("status")
            .expect_err("nonzero exit");
        assert!(error.to_string().contains("fixture failure tail"));
        assert!(state.next().await.is_none());
        assert!(state.stderr.tail.lock().expect("tail").len() <= 64);
    }

    #[tokio::test]
    async fn native_process_accepts_final_line_without_newline_and_reaps_child() {
        let mut state = native_fixture("success", None).await;
        assert_eq!(
            state.next().await.expect("delta").expect("text"),
            StreamDelta::TextDelta {
                delta: "complete".into()
            }
        );
        assert!(matches!(
            state.next().await,
            Some(Ok(StreamDelta::ResponseMeta { .. }))
        ));
        assert!(state.next().await.is_none());
        assert!(state
            .child
            .try_wait()
            .expect("status")
            .expect("reaped child")
            .success());
    }

    #[tokio::test]
    async fn dropping_stream_state_kills_native_child() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let heartbeat = temp.path().join("heartbeat.txt");
        let mut state = native_fixture("heartbeat", Some(&heartbeat)).await;
        assert_eq!(
            state.next().await.expect("started").expect("text"),
            StreamDelta::TextDelta {
                delta: "started".into()
            }
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while !heartbeat.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("heartbeat start");
        drop(state);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let first = std::fs::read(&heartbeat).expect("heartbeat after kill");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            first,
            std::fs::read(&heartbeat).expect("stable heartbeat"),
            "dropped stream left CLI running"
        );
    }

    #[tokio::test]
    async fn split_utf8_jsonl_and_final_record_without_newline() {
        let (mut writer, reader) = tokio::io::duplex(3);
        let task = tokio::spawn(async move {
            let bytes =
                "{\"type\":\"text\",\"text\":\"🦀\"}\r\n{\"type\":\"text\",\"text\":\"done\"}";
            for byte in bytes.as_bytes() {
                writer.write_all(&[*byte]).await.expect("write byte");
            }
        });
        let mut reader = BufReader::with_capacity(2, reader);
        let first = read_bounded_line(&mut reader, 128)
            .await
            .expect("line")
            .expect("first");
        assert_eq!(
            parse_cli_line(&first).expect("json"),
            vec![StreamDelta::TextDelta {
                delta: "🦀".into()
            }]
        );
        let second = read_bounded_line(&mut reader, 128)
            .await
            .expect("line")
            .expect("second");
        assert_eq!(
            parse_cli_line(&second).expect("json"),
            vec![StreamDelta::TextDelta {
                delta: "done".into()
            }]
        );
        assert!(read_bounded_line(&mut reader, 128)
            .await
            .expect("eof")
            .is_none());
        task.await.expect("writer task");
    }

    #[tokio::test]
    async fn stderr_is_drained_with_bounded_memory_and_timeout() {
        let (mut writer, reader) = tokio::io::duplex(16);
        let mut drain = StderrDrain::new(reader, 4);
        writer
            .write_all(b"long diagnostic tail")
            .await
            .expect("drain must avoid backpressure");
        // Descendant processes can retain a pipe after their parent exits.
        drain.finish(Duration::from_millis(20)).await;
        assert_eq!(drain.diagnostics(), "tail");
        tokio::task::yield_now().await;
        assert!(drain.task.is_finished());
    }

    #[tokio::test]
    async fn oversized_record_and_missing_executable_are_errors() {
        let mut reader = BufReader::new(&b"12345\n"[..]);
        assert_eq!(
            read_bounded_line(&mut reader, 4)
                .await
                .expect_err("limit")
                .kind(),
            std::io::ErrorKind::InvalidData
        );
        let dir = tempfile::TempDir::new().expect("tempdir");
        let bridge =
            CliBridge::new().with_executable(CliKind::Codex, dir.path().join("missing-cli.exe"));
        assert!(bridge.stream(request("codex")).await.is_err());
        assert!(bridge.compact(request("codex")).await.is_err());
        assert!(CliBridge::new()
            .stream(request("untrusted-command"))
            .await
            .is_err());
    }
}
