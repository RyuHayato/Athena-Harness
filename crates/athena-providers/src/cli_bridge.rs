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

/// Keep the JSON argument below common Windows command-line and Unix per-argument limits.
const DEFAULT_SDK_REQUEST_LIMIT: usize = 20 * 1024;

/// Prompts larger than this ride over piped stdin instead of argv, avoiding
/// the 32K UTF-16 `CreateProcessW` cap and the 8K `.cmd` shim limit alike.
const STDIN_PROMPT_THRESHOLD_UTF16: usize = 8_000;

/// Upper bound for one streamed tool-argument accumulation.
const MAX_TOOL_ARGUMENT_BYTES: usize = 16 * 1024 * 1024;

/// Default quiet period after which a silent CLI child is considered hung.
const DEFAULT_LINE_IDLE_TIMEOUT: Duration = Duration::from_secs(120);

#[cfg(any(windows, test))]
const WINDOWS_COMMAND_LINE_LIMIT: usize = 32_767;

/// Count UTF-16 units after the quoting used for ordinary Windows process args.
/// Runs of backslashes are doubled before a quote and before a closing quote.
#[cfg(any(windows, test))]
fn windows_quoted_arg_units(value: impl IntoIterator<Item = u16>, force_quotes: bool) -> usize {
    let units: Vec<_> = value.into_iter().collect();
    let quoted =
        force_quotes || units.is_empty() || units.iter().any(|&unit| matches!(unit, 9 | 32));
    let mut count = if quoted { 2usize } else { 0usize };
    let mut backslashes = 0usize;
    for unit in units {
        if unit == 92 {
            backslashes = backslashes.saturating_add(1);
            continue;
        }
        let escaped = if unit == 34 {
            backslashes.saturating_mul(2).saturating_add(2)
        } else {
            backslashes.saturating_add(1)
        };
        count = count.saturating_add(escaped);
        backslashes = 0;
    }
    count.saturating_add(if quoted {
        backslashes.saturating_mul(2)
    } else {
        backslashes
    })
}

#[cfg(any(windows, test))]
fn windows_command_line_units(
    executable: impl IntoIterator<Item = u16>,
    arguments: &[String],
) -> usize {
    // The executable is always quoted; include every separator and the NUL.
    arguments.iter().fold(
        windows_quoted_arg_units(executable, true).saturating_add(1),
        |count, argument| {
            count
                .saturating_add(1)
                .saturating_add(windows_quoted_arg_units(argument.encode_utf16(), false))
        },
    )
}

#[cfg(windows)]
fn validate_windows_command_line(
    executable: &std::ffi::OsStr,
    arguments: &[String],
) -> Result<(), AthenaError> {
    use std::os::windows::ffi::OsStrExt;

    let count = windows_command_line_units(executable.encode_wide(), arguments);
    if count > WINDOWS_COMMAND_LINE_LIMIT {
        return Err(AthenaError::Config(format!(
            "quoted CLI Windows command line requires {count} UTF-16 units, exceeding the {WINDOWS_COMMAND_LINE_LIMIT}-unit limit including its terminating NUL"
        )));
    }
    Ok(())
}

/// Embedded bridge for the optional google.antigravity Python SDK.
const ANTIGRAVITY_SDK_SCRIPT: &str = r#"
import asyncio, json, sys
from collections.abc import Mapping

def emit(value):
    # ASCII JSON escapes are lossless even on a legacy Windows pipe code page.
    sys.stdout.write(json.dumps(value, ensure_ascii=True, separators=(",", ":"), default=str) + "\n")
    sys.stdout.flush()

def text_of(block):
    if block.get("type", "") == "text": return block.get("text", "")
    # Foreign signed/opaque blocks cannot be natively resumed by this SDK.
    # Preserve the complete block, including signatures and tool linkage.
    return json.dumps(block, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

def value_of(obj, *names, default=None):
    for name in names:
        value = obj.get(name) if isinstance(obj, Mapping) else getattr(obj, name, None)
        if value is not None: return value
    return default

async def main():
    try:
        from google.antigravity import Agent, LocalAgentConfig
    except Exception as exc:
        emit({"type":"error", "code":"antigravity_sdk_unavailable", "message":"Could not load google.antigravity Agent and LocalAgentConfig", "exception_type":type(exc).__name__})
        return 2
    try:
        payload = sys.argv[1] if len(sys.argv) > 1 else "-"
        # A "-" payload means the request arrived over piped stdin, which
        # bypasses the Windows CreateProcessW and .cmd argument limits.
        request = json.loads(sys.stdin.buffer.read() if payload == "-" else payload)
        target = request.get("target", {})
        system_parts = [text_of(block) for block in request.get("static_system_blocks", [])]
        tools = request.get("tools", [])
        if tools:
            system_parts.append("Harness tool schemas (report matching calls through the SDK tool-call stream):\n" + json.dumps(tools, ensure_ascii=False))
        system = "\n\n".join(part for part in system_parts if part)
        lines = []
        for turn in request.get("turns", []):
            role = turn.get("role", "unknown")
            body = "\n".join(text for text in (text_of(block) for block in turn.get("blocks", [])) if text)
            if body:
                lines.append("[" + role + "]\n" + body)
        prompt = "\n\n".join(lines)
        if not prompt:
            prompt = "Continue the session using the supplied instructions."
        config = LocalAgentConfig(model=target.get("model_id"), system_instructions=system)
        async with Agent(config=config) as agent:
            response = await agent.chat(prompt)
            async def text_stream():
                async for chunk in response:
                    text = chunk if isinstance(chunk, str) else value_of(chunk, "text", "content", default="")
                    if text: emit({"type":"text_delta", "delta":str(text)})
            async def thinking_stream():
                async for thought in response.thoughts:
                    text = thought if isinstance(thought, str) else value_of(thought, "text", "content", default=str(thought))
                    signature = value_of(thought, "signature")
                    emit({"type":"thinking_delta", "delta":str(text or ""), "signature":signature})
            async def tool_stream():
                index = 0
                async for call in response.tool_calls:
                    name = value_of(call, "name", "tool_name", default="unknown")
                    args = value_of(call, "args", "arguments", "input", default={})
                    if isinstance(args, Mapping): args = dict(args)
                    elif hasattr(args, "model_dump"): args = args.model_dump(mode="json")
                    elif hasattr(args, "to_dict"): args = args.to_dict()
                    call_id = value_of(call, "id", "call_id", default="antigravity-tool-" + str(index))
                    emit({"type":"tool_call", "id":str(call_id), "name":str(name), "args":args})
                    index += 1
            await asyncio.gather(text_stream(), thinking_stream(), tool_stream())
        return 0
    except Exception as exc:
        emit({"type":"error", "code":"antigravity_sdk_request_failed", "message":"Antigravity SDK request failed", "exception_type":type(exc).__name__})
        return 1

raise SystemExit(asyncio.run(main()))
"#;

/// Supported authenticated CLI command dialects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CliKind {
    Antigravity,
    AntigravitySdk,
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
            "agy-sdk" | "antigravity-sdk" | "google-antigravity-sdk" => Some(Self::AntigravitySdk),
            "claude" | "anthropic" | "claude-cli" => Some(Self::Claude),
            "codex" | "openai" | "codex-cli" => Some(Self::Codex),
            _ => None,
        }
    }

    fn executable(self) -> &'static str {
        match self {
            Self::Antigravity => "agy",
            Self::AntigravitySdk => "python",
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
            Self::AntigravitySdk => vec![
                "-u".into(),
                "-c".into(),
                ANTIGRAVITY_SDK_SCRIPT.into(),
                prompt,
            ],
        }
    }

    fn launch_arguments(self, prompt: Option<&str>) -> Vec<String> {
        let mut args = match (self, prompt) {
            (Self::Antigravity | Self::Claude, None) => {
                vec!["-p".into(), "--output-format".into(), "stream-json".into()]
            }
            _ => self.arguments(prompt.unwrap_or("-").to_owned()),
        };
        if self == Self::Claude {
            args.push("--verbose".into());
        }
        args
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
    python_interpreter: Option<PathBuf>,
    python_path: Option<PathBuf>,
    sdk_request_limit: Option<usize>,
    line_idle_timeout: Duration,
}

impl Default for CliBridge {
    fn default() -> Self {
        Self {
            executables: BTreeMap::new(),
            kind: None,
            post_eof_timeout: Duration::from_secs(2),
            stderr_limit: 64 * 1024,
            max_line_bytes: 16 * 1024 * 1024,
            python_interpreter: None,
            python_path: None,
            sdk_request_limit: None,
            line_idle_timeout: DEFAULT_LINE_IDLE_TIMEOUT,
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

    /// Override the Python interpreter used only by the Antigravity SDK dialect.
    pub fn with_python_interpreter(mut self, executable: impl Into<PathBuf>) -> Self {
        self.python_interpreter = Some(executable.into());
        self
    }

    /// Add an optional import search path for the child Python interpreter.
    pub fn with_python_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.python_path = Some(path.into());
        self
    }

    /// Impose a hard SDK request cap, clamped to the portable argv limit. Without
    /// an explicit cap, requests above the argv limit travel over stdin instead.
    pub fn with_sdk_request_limit(mut self, bytes: usize) -> Self {
        self.sdk_request_limit = Some(bytes.clamp(1, DEFAULT_SDK_REQUEST_LIMIT));
        self
    }

    /// Abort a child that streams no output line for this long (default 120s).
    pub fn with_line_idle_timeout(mut self, timeout: Duration) -> Self {
        self.line_idle_timeout = timeout;
        self
    }

    /// Build the child command plus any payload that must be delivered over
    /// piped stdin (Codex and the SDK use `-`; Claude and agy omit the prompt).
    fn command(
        &self,
        mut req: ModelInvocationRequest,
    ) -> Result<(Command, Option<String>), AthenaError> {
        // This adapter can be called directly, with an explicitly configured
        // dialect and even a misleading HTTP target. Enforce policy before
        // choosing a dialect, serializing input, or constructing a command.
        if req.research_mode {
            return Err(AthenaError::Config(
                "native CLI/SDK transport is unavailable in research mode".into(),
            ));
        }
        let kind = self
            .kind
            .or_else(|| req.target.base_url.as_deref().and_then(CliKind::parse))
            .or_else(|| CliKind::parse(&req.target.provider_id))
            .ok_or_else(|| {
                AthenaError::Config(format!(
                    "unknown CLI provider {}; configure agy, claude, or codex",
                    redact_secrets(&req.target.provider_id)
                ))
            })?;
        // Never put HTTP headers into a subprocess payload (argv *or* stdin).
        req.target.custom_headers.clear();
        let (executable, payload, pipe) = if kind == CliKind::AntigravitySdk {
            let payload = serde_json::to_string(&req)?;
            let units = payload.encode_utf16().count();
            if let Some(limit) = self.sdk_request_limit {
                if units > limit {
                    return Err(AthenaError::Config(format!(
                        "serialized Antigravity SDK request exceeds the {limit}-character process argument limit"
                    )));
                }
            }
            let executable = self
                .python_interpreter
                .clone()
                .or_else(|| self.executables.get(&kind).cloned())
                .unwrap_or_else(|| PathBuf::from(kind.executable()));
            // Also count UTF-8 bytes: a non-ASCII request may exceed the argv
            // budget even when it contains relatively few UTF-16 units.
            let pipe = payload.len() > DEFAULT_SDK_REQUEST_LIMIT;
            (executable, payload, pipe)
        } else {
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
            let pipe = prompt.encode_utf16().count() > STDIN_PROMPT_THRESHOLD_UTF16;
            (executable, prompt, pipe)
        };
        let arguments = kind.launch_arguments((!pipe).then_some(payload.as_str()));
        let stdin_payload = pipe.then_some(payload);
        #[cfg(windows)]
        validate_windows_command_line(executable.as_os_str(), &arguments)?;
        let mut command = Command::new(executable);
        command.args(arguments);
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        if stdin_payload.is_some() {
            command.stdin(Stdio::piped());
        } else {
            command.stdin(Stdio::null());
        }
        if kind == CliKind::AntigravitySdk {
            if let Some(path) = &self.python_path {
                command.env("PYTHONPATH", path);
            }
        }
        command.kill_on_drop(true);
        Ok((command, stdin_payload))
    }
}

#[async_trait]
impl ProviderAdapter for CliBridge {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::CliBridge
    }

    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        let provider = req.target.provider_id.clone();
        let (mut command, stdin_payload) = self.command(req)?;
        let mut child = command.spawn().map_err(|error| {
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
        let stdin_write = if let Some(payload) = stdin_payload {
            let mut stdin = child
                .stdin
                .take()
                .ok_or_else(|| provider_error(&provider, "missing stdin"))?;
            // Read stdout and stderr concurrently with delivery: any of the three
            // pipes can be smaller than a request. Dropping stdin supplies EOF.
            Some(tokio::spawn(async move {
                use tokio::io::AsyncWriteExt;
                stdin.write_all(payload.as_bytes()).await?;
                stdin.shutdown().await
            }))
        } else {
            None
        };
        let state = CliStreamState {
            child,
            stdin_write,
            stdout: BufReader::new(stdout),
            stderr: StderrDrain::new(stderr, self.stderr_limit),
            parser: CliJsonlParser::new(),
            pending: VecDeque::new(),
            provider,
            done: false,
            post_eof_timeout: self.post_eof_timeout,
            max_line_bytes: self.max_line_bytes,
            line_idle_timeout: self.line_idle_timeout,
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

fn provider_error(provider: &str, message: impl AsRef<str>) -> AthenaError {
    AthenaError::Provider {
        provider: redact_secrets(provider),
        status: None,
        retry_after_secs: None,
        message: redact_secrets(message.as_ref()),
    }
}

struct CliStreamState {
    child: Child,
    stdin_write: Option<JoinHandle<std::io::Result<()>>>,
    stdout: BufReader<ChildStdout>,
    stderr: StderrDrain,
    parser: CliJsonlParser,
    pending: VecDeque<StreamDelta>,
    provider: String,
    done: bool,
    post_eof_timeout: Duration,
    max_line_bytes: usize,
    line_idle_timeout: Duration,
}

impl Drop for CliStreamState {
    fn drop(&mut self) {
        if let Some(writer) = &self.stdin_write {
            writer.abort();
        }
    }
}

impl CliStreamState {
    async fn terminate(&mut self) {
        if let Some(writer) = &self.stdin_write {
            writer.abort();
        }
        let _ = self.child.start_kill();
        let _ = tokio::time::timeout(self.post_eof_timeout, self.child.wait()).await;
        self.stderr.task.abort();
    }

    async fn finish_stdin(&mut self) -> Result<(), AthenaError> {
        if let Some(writer) = &mut self.stdin_write {
            match tokio::time::timeout(self.post_eof_timeout, &mut *writer).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(error))) => {
                    return Err(provider_error(
                        &self.provider,
                        format!("CLI stdin write failed: {error}"),
                    ))
                }
                Ok(Err(error)) => {
                    return Err(provider_error(
                        &self.provider,
                        format!("CLI stdin writer failed: {error}"),
                    ))
                }
                Err(_) => {
                    writer.abort();
                    return Err(provider_error(
                        &self.provider,
                        "CLI stdin delivery timed out",
                    ));
                }
            }
        }
        Ok(())
    }
    async fn next(&mut self) -> Option<Result<StreamDelta, AthenaError>> {
        loop {
            if let Some(delta) = self.pending.pop_front() {
                return Some(Ok(delta));
            }
            if self.done {
                return None;
            }
            let read = tokio::time::timeout(
                self.line_idle_timeout,
                read_bounded_line(&mut self.stdout, self.max_line_bytes),
            )
            .await;
            match read {
                Err(_elapsed) => {
                    self.done = true;
                    self.terminate().await;
                    return Some(Err(provider_error(
                        &self.provider,
                        format!(
                            "CLI produced no output within the configured {:?} idle timeout",
                            self.line_idle_timeout
                        ),
                    )));
                }
                Ok(Ok(Some(line))) => match self.parser.parse_line(&line) {
                    Ok(deltas) => self.pending.extend(deltas),
                    Err(error) => {
                        self.done = true;
                        self.terminate().await;
                        return Some(Err(error));
                    }
                },
                Ok(Err(error)) => {
                    self.done = true;
                    self.terminate().await;
                    return Some(Err(provider_error(&self.provider, error.to_string())));
                }
                Ok(Ok(None)) => {
                    self.done = true;
                    let status =
                        tokio::time::timeout(self.post_eof_timeout, self.child.wait()).await;
                    let status = match status {
                        Ok(Ok(status)) => status,
                        Ok(Err(error)) => {
                            return Some(Err(provider_error(&self.provider, error.to_string())));
                        }
                        Err(_) => {
                            self.terminate().await;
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
                    if let Err(error) = self.finish_stdin().await {
                        return Some(Err(error));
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
    tail: Arc<Mutex<StderrTail>>,
}

#[derive(Default)]
struct StderrTail {
    bytes: VecDeque<u8>,
    // Once a credential prefix has rolled out of the retained window, its
    // suffix is indistinguishable from harmless text. Hide that partial line.
    hide_first_line: bool,
}

impl StderrTail {
    fn push(&mut self, byte: u8, maximum: usize) {
        if maximum == 0 {
            return;
        }
        if self.bytes.len() == maximum {
            match self.bytes[0].to_ascii_lowercase() {
                b'\n' => self.hide_first_line = false,
                b's' | b'b' | b'a' if !self.hide_first_line => {
                    self.hide_first_line =
                        [b"sk-".as_slice(), b"bearer", b"ant-api"]
                            .iter()
                            .any(|prefix| {
                                self.bytes
                                    .iter()
                                    .zip(prefix.iter())
                                    .all(|(a, b)| a.eq_ignore_ascii_case(b))
                            });
                }
                _ => {}
            }
            self.bytes.pop_front();
        }
        self.bytes.push_back(byte);
    }

    fn diagnostics(&self) -> String {
        let mut bytes = self.bytes.iter().copied();
        if self.hide_first_line {
            bytes.by_ref().find(|byte| *byte == b'\n');
        }
        redact_secrets(&String::from_utf8_lossy(&bytes.collect::<Vec<_>>()))
    }
}

impl StderrDrain {
    fn new<R: AsyncRead + Unpin + Send + 'static>(mut reader: R, maximum: usize) -> Self {
        let tail = Arc::new(Mutex::new(StderrTail::default()));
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
                    tail.push(*byte, maximum);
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
        self.tail
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .diagnostics()
    }
}

/// Credential-shaped substrings never reach operator-visible diagnostics.
fn redact_secrets(text: &str) -> String {
    static PATTERN: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let pattern = PATTERN.get_or_init(|| {
        regex::Regex::new(r"(?i)bearer[ 	]+[a-z0-9._~+/=-]+|(?:sk-|ant-api)[a-z0-9_-]+")
            .expect("redaction pattern")
    });
    pattern.replace_all(text, "[REDACTED]").into_owned()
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
    input_tokens: u64,
    output_tokens: u64,
    cached_input_tokens: u64,
    cost_usd: f64,
    /// Bit-level snapshot of the last emitted usage so identical repeats are
    /// suppressed (`Option` distinguishes "nothing emitted yet").
    last_emitted_usage: Option<(u64, u64, u64, u64)>,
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
                        let fragment = delta["partial_json"].as_str().unwrap_or_default();
                        if tool.arguments.len().saturating_add(fragment.len())
                            > MAX_TOOL_ARGUMENT_BYTES
                        {
                            return Err(AthenaError::Protocol(
                                "CLI tool arguments exceeded 16 MiB".into(),
                            ));
                        }
                        tool.arguments.push_str(fragment);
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
                let cost = event["total_cost_usd"].as_f64();
                if let Some(cost) = cost {
                    self.cost_usd = cost;
                }
                if cost.is_some() || event.get("usage").is_some() {
                    self.usage(&event["usage"], &mut output);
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
        let args = if tool.arguments.trim().is_empty() {
            // Whitespace-only or string-typed empty arguments dispatch the
            // streamed initial input (or an empty object), never an error.
            if tool.initial.is_null() {
                json!({})
            } else {
                tool.initial
            }
        } else {
            crate::json_repair::parse_or_repair_tool_json(&tool.arguments).map_err(|error| {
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
        // Emit only when the snapshot changes so repeated usage records
        // (message_start, message_delta, result, ...) are never triple-counted
        // by downstream telemetry.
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
        let snapshot = (
            self.input_tokens,
            self.output_tokens,
            self.cached_input_tokens,
            self.cost_usd.to_bits(),
        );
        if self.last_emitted_usage == Some(snapshot) {
            return;
        }
        self.last_emitted_usage = Some(snapshot);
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
    use futures::StreamExt;
    use tokio::io::AsyncWriteExt;

    fn request(provider: &str) -> ModelInvocationRequest {
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.wire_protocol = WireProtocol::CliBridge;
        target.provider_id = provider.into();
        ModelInvocationRequest {
            research_mode: false,
            session_id: "session".into(),
            target,
            static_system_blocks: Vec::new(),
            tools: Vec::new(),
            turns: Vec::new(),
            previous_response_id: None,
            store: false,
        }
    }

    fn required_parameter_tool() -> athena_contract::ToolSchema {
        athena_contract::ToolSchema {
            name: "scoped_lookup".into(),
            description: "Inspect an authorized target".into(),
            input_schema: json!({
                "type":"object","properties":{
                    "target":{"type":"string"},
                    "scope_token":{"type":"string","enum":["workspace_only"]}
                },
                "required":["target","scope_token"],"additionalProperties":false
            }),
            defer_loading: false,
            read_only: true,
        }
    }

    #[test]
    fn every_cli_dialect_receives_full_schemas_once_over_argv_or_stdin() {
        for kind in [CliKind::Antigravity, CliKind::Claude, CliKind::Codex, CliKind::AntigravitySdk] {
            for count in [2, 100] {
                let mut req = request("fixture");
                req.static_system_blocks.push(athena_contract::ContentBlock::Text {
                    text: "Project rule: inspect before editing.".into(),
                    cache_control: None,
                });
                req.tools = (0..count).map(|index| {
                    let mut tool = required_parameter_tool();
                    tool.name = format!("scoped_lookup_{index:03}");
                    tool
                }).collect();
                let (command, pipe) = CliBridge::new().with_kind(kind).command(req.clone()).unwrap();
                let args: Vec<_> = command.as_std().get_args().map(|v| v.to_str().unwrap()).collect();
                let payload = pipe.as_deref().unwrap_or_else(|| match kind {
                    CliKind::Antigravity | CliKind::Claude => args[1],
                    CliKind::Codex => args[2],
                    CliKind::AntigravitySdk => args[3],
                });
                let body: Value = serde_json::from_str(payload).unwrap();
                assert_eq!(body["tools"], json!(req.tools));
                let system = if kind == CliKind::AntigravitySdk { &body["static_system_blocks"] } else { &body["system"] };
                assert_eq!(system, &json!(req.static_system_blocks));
                assert!(!system.to_string().contains("scope_token"));
                assert_eq!(payload.matches("workspace_only").count(), count);
                assert_eq!(pipe.is_some(), count == 100);
            }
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
        let (command, stdin_payload) = CliBridge::new()
            .command(request("claude"))
            .expect("command");
        assert!(stdin_payload.is_none());
        assert_eq!(command.as_std().get_program(), "claude");
        let args: Vec<_> = command.as_std().get_args().collect();
        // `claude -p --output-format stream-json` needs --verbose.
        assert_eq!(args.len(), 5);
        assert_eq!(args[4], "--verbose");
    }

    #[test]
    fn antigravity_sdk_aliases_use_bounded_serialized_request_argument() {
        for alias in ["agy-sdk", "antigravity-sdk", "google-antigravity-sdk"] {
            assert_eq!(CliKind::parse(alias), Some(CliKind::AntigravitySdk));
        }
        let bridge = CliBridge::new().with_python_interpreter("python");
        let mut req = request("agy-sdk");
        req.target
            .custom_headers
            .insert("x-private".into(), "header-canary".into());
        let (command, stdin_payload) = bridge.command(req).expect("sdk command");
        assert!(stdin_payload.is_none());
        assert_eq!(command.as_std().get_program(), "python");
        let args: Vec<_> = command.as_std().get_args().collect();
        assert_eq!(args[0], "-u");
        assert_eq!(args[1], "-c");
        assert!(args[2].to_string_lossy().contains("google.antigravity"));
        let serialized: Value = serde_json::from_str(args[3].to_str().expect("json argument"))
            .expect("serialized request");
        assert_eq!(serialized["session_id"], "session");
        assert_eq!(serialized["target"]["custom_headers"], json!({}));
        assert!(!args[3].to_string_lossy().contains("header-canary"));
        let limited = CliBridge::new().with_sdk_request_limit(1);
        assert!(limited.command(request("agy-sdk")).is_err());
        let mut large = request("agy-sdk");
        large
            .target
            .custom_headers
            .insert("x-private".into(), "header-canary".into());
        large
            .static_system_blocks
            .push(athena_contract::ContentBlock::Text {
                text: "z".repeat(48 * 1024),
                cache_control: None,
            });
        assert!(CliBridge::new()
            .with_sdk_request_limit(DEFAULT_SDK_REQUEST_LIMIT)
            .command(large.clone())
            .is_err());
        let (command, payload) = bridge.command(large).expect("default SDK stdin fallback");
        assert_eq!(command.as_std().get_args().last().unwrap(), "-");
        let payload = payload.expect("piped SDK request");
        assert!(!payload.contains("header-canary"));
        let sanitized: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(sanitized["target"]["custom_headers"], json!({}));
    }

    #[test]
    fn windows_command_line_accounts_for_escaping_and_utf16_boundary() {
        assert_eq!(windows_quoted_arg_units("".encode_utf16(), false), 2);
        assert_eq!(windows_quoted_arg_units(r#"a\"b"#.encode_utf16(), false), 6);
        assert_eq!(windows_quoted_arg_units("a b\\".encode_utf16(), false), 7);
        let mut argument = format!("{}é", "😀".repeat(16_380));
        assert_eq!(
            windows_command_line_units("py".encode_utf16(), &[argument.clone()]),
            WINDOWS_COMMAND_LINE_LIMIT
        );
        argument.push('界');
        assert_eq!(
            windows_command_line_units("py".encode_utf16(), &[argument]),
            WINDOWS_COMMAND_LINE_LIMIT + 1
        );
    }

    // The fixture writes raw stdin to a sibling file and emits one JSONL record
    // after EOF. No provider executable, authentication, network, or Python needed.
    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn large_cli_prompts_arrive_byte_for_byte_on_stdin() {
        let temp = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let fixture = {
            let path = temp.path().join("fixture.cmd");
            std::fs::write(&path, concat!(
                "@echo off\r\nset \"SINK=%~dp0payload.json\"\r\n",
                "powershell.exe -NoProfile -NonInteractive -Command \"$ErrorActionPreference='Stop'; ",
                "$f=[IO.File]::Create($env:SINK); try { [Console]::OpenStandardInput().CopyTo($f) } finally { $f.Dispose() }\" || exit /b 1\r\n",
                "echo {\"type\":\"text\",\"text\":\"received\"}\r\n",
            )).unwrap();
            path
        };
        #[cfg(unix)]
        let fixture = {
            use std::os::unix::fs::PermissionsExt;
            let path = temp.path().join("fixture");
            std::fs::write(
                &path,
                r#"#!/bin/sh
cat > "${0%/*}/payload.json" || exit 1
printf '%s\n' '{"type":"text","text":"received"}'
"#,
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
            path
        };
        let text = "é\"\\ & $(not-executed)\n".repeat(4096);
        for (kind, name, expected_args) in [
            (
                CliKind::Claude,
                "claude",
                vec!["-p", "--output-format", "stream-json", "--verbose"],
            ),
            (
                CliKind::Antigravity,
                "agy",
                vec!["-p", "--output-format", "stream-json"],
            ),
            (CliKind::Codex, "codex", vec!["exec", "--json", "-"]),
        ] {
            let mut req = request(name);
            req.target
                .custom_headers
                .insert("x-private".into(), "header-canary".into());
            req.static_system_blocks
                .push(athena_contract::ContentBlock::Text {
                    text: text.clone(),
                    cache_control: None,
                });
            let bridge = CliBridge::new()
                .with_executable(kind, &fixture)
                .with_line_idle_timeout(Duration::from_secs(10));
            let (command, payload) = bridge.command(req.clone()).unwrap();
            assert_eq!(
                command
                    .as_std()
                    .get_args()
                    .map(|arg| arg.to_str().unwrap())
                    .collect::<Vec<_>>(),
                expected_args
            );
            let payload = payload.expect("no prompt argument");
            assert!(payload.len() > 40 * 1024 && !payload.contains("header-canary"));
            let deltas =
                futures::TryStreamExt::try_collect::<Vec<_>>(bridge.stream(req).await.unwrap())
                    .await
                    .unwrap();
            assert!(
                matches!(deltas.as_slice(), [StreamDelta::TextDelta {delta}, StreamDelta::ResponseMeta { .. }] if delta == "received")
            );
            let received = std::fs::read(temp.path().join("payload.json")).unwrap();
            assert!(received == payload.as_bytes(), "{name} stdin differed");
            let json: Value = serde_json::from_slice(&received).unwrap();
            assert_eq!(json["system"][0]["text"].as_str(), Some(text.as_str()));
            std::fs::remove_file(temp.path().join("payload.json")).unwrap();
        }
    }

    #[cfg(windows)]
    #[test]
    fn sdk_quote_heavy_argument_is_rejected_before_process_spawn() {
        let mut req = request("agy-sdk");
        req.turns.push(athena_contract::ConversationTurn {
            id: "escaped-turn".into(),
            parent_id: None,
            role: athena_contract::TurnRole::User,
            blocks: vec![athena_contract::ContentBlock::Text {
                text: r#"\""#.repeat(4_300),
                cache_control: None,
            }],
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        });
        assert!(
            serde_json::to_string(&req).unwrap().encode_utf16().count() < DEFAULT_SDK_REQUEST_LIMIT
        );
        match CliBridge::new().command(req) {
            Err(AthenaError::Config(message)) => {
                assert!(message.contains("Windows command line"), "{message}");
            }
            _ => panic!("quote-heavy SDK request must fail before spawning Python"),
        }
    }

    fn find_python() -> Option<PathBuf> {
        let configured = std::env::var_os("ATHENA_TEST_PYTHON").map(PathBuf::from);
        let candidates = configured
            .into_iter()
            .chain([PathBuf::from("python"), PathBuf::from("python3")]);
        candidates.into_iter().find(|path| {
            std::process::Command::new(path)
                .arg("--version")
                .stdin(Stdio::null())
                .output()
                .is_ok_and(|output| output.status.success())
        })
    }

    #[tokio::test]
    async fn embedded_antigravity_sdk_uses_mock_package_and_normalizes_streams() {
        let Some(python) = find_python() else {
            eprintln!("skipping Antigravity SDK process test: Python interpreter unavailable");
            return;
        };
        let temp = tempfile::TempDir::new().expect("tempdir");
        let package = temp.path().join("google").join("antigravity");
        std::fs::create_dir_all(&package).expect("fake package directory");
        std::fs::write(temp.path().join("google").join("__init__.py"), "").expect("package init");
        std::fs::write(
            package.join("__init__.py"),
            r#"
import json, sys
from collections import UserDict
from types import SimpleNamespace

class LocalAgentConfig:
    def __init__(self, model, system_instructions):
        self.model = model
        self.system_instructions = system_instructions

class Response:
    def __init__(self):
        self.values = iter(["sdk answer", {"text":"dict answer"}, UserDict({"content":"mapping answer"})])
    def __aiter__(self): return self
    async def __anext__(self):
        try: return next(self.values)
        except StopIteration: raise StopAsyncIteration
    @property
    def thoughts(self):
        async def values():
            yield SimpleNamespace(text="sdk reasoning", signature="signed-thought")
            yield {"content":"dict reasoning", "signature":"dict-signature"}
            yield UserDict({"text":"mapping reasoning", "signature":"mapping-signature"})
        return values()
    @property
    def tool_calls(self):
        async def values():
            yield SimpleNamespace(id="sdk-call-1", name="lookup", args={"q": "rust"})
            yield {"call_id":"dict-call", "tool_name":"dict_lookup", "arguments":{"q":"python"}}
            yield UserDict({"id":"mapping-call", "name":"mapping_lookup", "input":UserDict({"q":"mapping"})})
        return values()

class Agent:
    def __init__(self, config): self.config = config
    async def __aenter__(self): return self
    async def __aexit__(self, *args): return False
    async def chat(self, prompt):
        assert self.config.model == "gpt-6.1-sol"
        assert "[user]" in prompt and "preserved turn" in prompt
        system_parts = self.config.system_instructions.split("\n\n")
        assert json.loads(system_parts[0]) == {
            "type":"thinking", "text":"system thought", "signature":"system-signature"
        }
        assert system_parts[1] == "Project rule: inspect before editing."
        schema_prefix = "Harness tool schemas (report matching calls through the SDK tool-call stream):\n"
        assert len(system_parts) == 3 and system_parts[2].startswith(schema_prefix)
        schemas = json.loads(system_parts[2][len(schema_prefix):])
        assert len(schemas) == 1 and schemas[0]["name"] == "scoped_lookup"
        schema = schemas[0]["input_schema"]
        assert schema["required"] == ["target", "scope_token"]
        assert schema["properties"]["scope_token"]["enum"] == ["workspace_only"]
        assert schema["additionalProperties"] is False
        assert self.config.system_instructions.count("workspace_only") == 1
        assert "Core tool digest" not in self.config.system_instructions
        blocks = [json.loads(line) for line in prompt.splitlines() if line.startswith("{")]
        assert blocks == [
            {"type":"thinking", "text":"prior thought\nretained", "signature":"thinking-signature"},
            {"type":"encrypted_reasoning", "encrypted_content":"opaque+/=payload"},
            {"type":"compaction", "payload":"signed compact payload", "signature":"compaction-signature"},
            {"type":"tool_use", "id":"prior-call", "name":"lookup", "args":{"q":"history"}},
            {"type":"tool_result", "tool_call_id":"prior-call", "tool_name":"lookup",
             "content":"lookup failed\nretained", "is_error":True, "cache_control":"ephemeral1h"},
        ]
        for line in prompt.splitlines():
            if line.startswith("{"):
                assert line == json.dumps(json.loads(line), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        response = Response()
        if sys.argv[1] == "-":
            assert prompt.endswith("SDK-pipe/" + "界é" * 12000 + "/end")
            response.values = iter(["SDK stdin reçu"])
        return response
"#,
        )
        .expect("fake SDK fixture");

        let mut req = request("google-antigravity-sdk");
        req.static_system_blocks
            .push(athena_contract::ContentBlock::Thinking {
                text: "system thought".into(),
                signature: Some("system-signature".into()),
            });
        req.static_system_blocks.push(athena_contract::ContentBlock::Text {
            text: "Project rule: inspect before editing.".into(),
            cache_control: None,
        });
        req.tools.push(required_parameter_tool());
        req.turns.push(athena_contract::ConversationTurn {
            id: "turn-1".into(),
            parent_id: None,
            role: athena_contract::TurnRole::User,
            blocks: vec![
                athena_contract::ContentBlock::Text {
                    text: "preserved turn".into(),
                    cache_control: None,
                },
                athena_contract::ContentBlock::Thinking {
                    text: "prior thought\nretained".into(),
                    signature: Some("thinking-signature".into()),
                },
                athena_contract::ContentBlock::EncryptedReasoning {
                    encrypted_content: "opaque+/=payload".into(),
                },
                athena_contract::ContentBlock::Compaction {
                    payload: "signed compact payload".into(),
                    signature: Some("compaction-signature".into()),
                },
                athena_contract::ContentBlock::ToolUse {
                    id: "prior-call".into(),
                    name: "lookup".into(),
                    args: json!({"q":"history"}),
                },
                athena_contract::ContentBlock::ToolResult {
                    tool_call_id: "prior-call".into(),
                    tool_name: "lookup".into(),
                    content: "lookup failed\nretained".into(),
                    is_error: true,
                    cache_control: Some(athena_contract::CacheControl::Ephemeral1h),
                },
            ],
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        });
        let bridge = CliBridge::new()
            .with_python_interpreter(python)
            .with_python_path(temp.path());
        let mut stream = bridge.stream(req.clone()).await.expect("spawn SDK bridge");
        let mut deltas = Vec::new();
        while let Some(delta) = stream.next().await {
            deltas.push(delta.expect("SDK NDJSON event"));
        }
        assert!(deltas.contains(&StreamDelta::TextDelta {
            delta: "sdk answer".into()
        }));
        assert!(deltas.contains(&StreamDelta::ThinkingDelta {
            delta: "sdk reasoning".into(),
            signature: Some("signed-thought".into())
        }));
        assert!(deltas.contains(&StreamDelta::ToolCall {
            id: "sdk-call-1".into(),
            name: "lookup".into(),
            args: json!({"q": "rust"})
        }));
        for text in ["dict answer", "mapping answer"] {
            assert!(deltas.contains(&StreamDelta::TextDelta { delta: text.into() }));
        }
        for (text, signature) in [
            ("dict reasoning", "dict-signature"),
            ("mapping reasoning", "mapping-signature"),
        ] {
            assert!(deltas.contains(&StreamDelta::ThinkingDelta {
                delta: text.into(),
                signature: Some(signature.into()),
            }));
        }
        for (id, name, query) in [
            ("dict-call", "dict_lookup", "python"),
            ("mapping-call", "mapping_lookup", "mapping"),
        ] {
            assert!(deltas.contains(&StreamDelta::ToolCall {
                id: id.into(),
                name: name.into(),
                args: json!({"q":query}),
            }));
        }
        assert!(matches!(
            deltas.last(),
            Some(StreamDelta::ResponseMeta { .. })
        ));

        req.turns[0]
            .blocks
            .push(athena_contract::ContentBlock::Text {
                text: format!("SDK-pipe/{}/end", "界é".repeat(12_000)),
                cache_control: None,
            });
        let deltas = futures::TryStreamExt::try_collect::<Vec<_>>(
            bridge.stream(req).await.expect("spawn piped SDK"),
        )
        .await
        .expect("piped SDK events");
        assert!(deltas.contains(&StreamDelta::TextDelta {
            delta: "SDK stdin reçu".into()
        }));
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

    #[test]
    fn repeated_usage_is_suppressed_but_changed_final_snapshots_survive() {
        let mut parser = CliJsonlParser::new();
        let first = parser.parse_line(r#"{"type":"message_start","message":{"usage":{"input_tokens":12,"output_tokens":0,"cache_read_input_tokens":5}}}"#).unwrap();
        assert_eq!(first.len(), 1);
        assert!(parser
            .parse_line(r#"{"type":"message_delta","usage":{"output_tokens":0}}"#)
            .unwrap()
            .is_empty());
        let final_record = r#"{"type":"result","usage":{"output_tokens":7},"total_cost_usd":0.25}"#;
        let deltas = parser.parse_line(final_record).unwrap();
        assert!(deltas.contains(&StreamDelta::Usage {
            input_tokens: 12,
            output_tokens: 7,
            cached_input_tokens: 5,
            cost_usd: 0.25
        }));
        assert!(parser.parse_line(final_record).unwrap().is_empty());
        assert!(parser.finish().unwrap().is_empty());
    }

    #[test]
    fn streamed_tool_arguments_accept_16_mib_and_reject_one_more_byte() {
        let mut parser = CliJsonlParser::new();
        parser.parse_line(r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"large","name":"test"}}"#).unwrap();
        let mut fragment = json!({"type":"content_block_delta", "index":0, "delta":{"type":"input_json_delta","partial_json":"a".repeat(1024 * 1024)}});
        for _ in 0..16 {
            assert!(parser.parse_event(&fragment).unwrap().is_empty());
        }
        fragment["delta"]["partial_json"] = json!("a");
        assert!(
            matches!(parser.parse_event(&fragment), Err(AthenaError::Protocol(message)) if message.contains("16 MiB"))
        );
        assert_eq!(parser.tools[&0].arguments.len(), 16 * 1024 * 1024);
    }

    #[test]
    fn cli_tool_arguments_repair_near_json_and_empty_strings() {
        // A raw newline inside the accumulated arguments string is escaped
        // deterministically instead of failing the whole CLI stream.
        let mut parser = CliJsonlParser::new();
        parser.parse_line(r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t1","name":"write","input":{}}}"#).unwrap();
        let fragment = "{\"path\":\"a.rs\",\"content\":\"line1\nline2\"}";
        parser.parse_event(&json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":fragment}})).unwrap();
        let deltas = parser.parse_event(&json!({"type":"content_block_stop","index":0})).unwrap();
        assert!(deltas.contains(&StreamDelta::ToolCall {
            id: "t1".into(),
            name: "write".into(),
            args: json!({"path":"a.rs","content":"line1\nline2"})
        }));

        // A truncated one-delimiter prefix balances on stop.
        let mut parser = CliJsonlParser::new();
        parser.parse_line(r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t2","name":"read","input":{}}}"#).unwrap();
        parser.parse_event(&json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"a.rs\""}})).unwrap();
        let deltas = parser.parse_event(&json!({"type":"content_block_stop","index":0})).unwrap();
        assert!(deltas.contains(&StreamDelta::ToolCall {
            id: "t2".into(),
            name: "read".into(),
            args: json!({"path":"a.rs"})
        }));

        // String-typed empty arguments dispatch an empty object, never an error.
        let mut parser = CliJsonlParser::new();
        let deltas = parser
            .parse_event(&json!({"type":"assistant","message":{"content":[
                {"type":"tool_use","id":"t3","name":"ping","input":""}
            ]}}))
            .unwrap();
        assert!(deltas.contains(&StreamDelta::ToolCall {
            id: "t3".into(),
            name: "ping".into(),
            args: json!({})
        }));
    }

    #[test]
    fn jsonl_error_messages_redact_keys_and_bearer_tokens() {
        for line in [
            r#"{"type":"error","message":"denied sk-secret_abc"}"#,
            r#"{"type":"turn.failed","error":{"message":"denied bEaReR opaque.secret_abc+/="}}"#,
            r#"{"type":"result","is_error":true,"result":"denied ant-api-secret_abc"}"#,
        ] {
            let diagnostic = parse_cli_line(line).unwrap_err().to_string();
            assert!(diagnostic.contains("denied [REDACTED]"));
            assert!(!diagnostic.contains("secret_abc"));
        }
    }

    #[test]
    fn truncated_stderr_cannot_expose_an_unmarked_token_suffix() {
        let diagnostic = b"Authorization: Bearer very-long-token-with-secret_suffix\nretry later";
        for maximum in 1..=diagnostic.len() {
            let mut tail = StderrTail::default();
            for &byte in diagnostic {
                tail.push(byte, maximum);
            }
            let text = tail.diagnostics();
            assert!(!text.contains("suffix"), "maximum {maximum}: {text}");
            if maximum >= 11 {
                assert!(text.ends_with("retry later"));
            }
        }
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
                stderr
                    .write_all(b"\nsk-secret_key Bearer secret_token fixture failure tail")
                    .expect("tail");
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
            "silent" => {
                // Never writes to stdout: exercises the per-line idle timeout.
                std::thread::sleep(Duration::from_secs(5));
                std::process::exit(0);
            }
            "stdin_echo" => {
                // Echoes the piped request size back as a text delta.
                use std::io::Read;
                let mut payload = Vec::new();
                std::io::stdin()
                    .read_to_end(&mut payload)
                    .expect("read piped payload");
                println!(r#"{{"type":"text","text":"received-{}"}}"#, payload.len());
                std::io::stdout().flush().expect("delta");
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
            stdin_write: None,
            stdout,
            stderr,
            parser: CliJsonlParser::new(),
            pending: VecDeque::new(),
            provider: "fixture".into(),
            done: false,
            post_eof_timeout: Duration::from_millis(250),
            max_line_bytes: 1024,
            line_idle_timeout: Duration::from_secs(120),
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
        let diagnostic = error.to_string();
        assert!(diagnostic.contains("fixture failure tail"));
        assert_eq!(diagnostic.matches("[REDACTED]").count(), 2);
        assert!(!diagnostic.contains("secret_key") && !diagnostic.contains("secret_token"));
        assert!(state.next().await.is_none());
        assert!(state.stderr.tail.lock().expect("tail").bytes.len() <= 64);
    }

    #[tokio::test]
    async fn silent_child_hits_line_idle_timeout_and_is_reaped() {
        let mut state = native_fixture("silent", None).await;
        state.line_idle_timeout = CliBridge::new()
            .with_line_idle_timeout(Duration::from_millis(25))
            .line_idle_timeout;
        let error = tokio::time::timeout(Duration::from_secs(3), state.next())
            .await
            .expect("watchdog should fire before the silent child exits")
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(error, AthenaError::Provider { message, .. } if message.contains("idle timeout"))
        );
        assert!(state.next().await.is_none());
        assert!(!state
            .child
            .try_wait()
            .unwrap()
            .expect("timed-out child reaped")
            .success());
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
