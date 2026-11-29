//! Initialized MCP clients. Legacy HTTP+SSE endpoints are deliberately unsupported.
use std::{collections::BTreeMap, path::Path, process::Stdio, sync::Arc, time::Duration};
use async_trait::async_trait;
use athena_contract::{AthenaError, McpServerSpec, Tool, ToolExecutionContext, ToolOutput, ToolSchema};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{process::{Child, ChildStdin, ChildStdout, Command}, sync::Mutex, time::timeout};
use super::rpc::{self, RpcReader, MAX_FRAME_BYTES};

pub const PROTOCOL_VERSION: &str = "2025-11-25";
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &[
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DRAIN_WINDOW: Duration = Duration::from_millis(250);

/// Negotiate an MCP protocol version against the supported set, preferring the
/// peer's version when supported and falling back to [`PROTOCOL_VERSION`].
pub fn negotiate_protocol_version(requested: Option<&str>) -> &'static str {
    requested
        .and_then(|v| SUPPORTED_PROTOCOL_VERSIONS.iter().copied().find(|s| *s == v))
        .unwrap_or(PROTOCOL_VERSION)
}

#[derive(Deserialize)]
struct Config {
    #[serde(rename = "mcpServers", alias = "mcp_servers", default)]
    servers: BTreeMap<String, McpServerSpec>,
}

pub fn parse_config(contents: &str) -> Result<BTreeMap<String, McpServerSpec>, AthenaError> {
    let config: Config = serde_json::from_str(contents)?;
    for spec in config.servers.values() { validate_spec(spec)?; }
    Ok(config.servers)
}

pub fn load_config(path: &Path) -> Result<BTreeMap<String, McpServerSpec>, AthenaError> {
    parse_config(&std::fs::read_to_string(path)?)
}

pub fn validate_spec(spec: &McpServerSpec) -> Result<(), AthenaError> {
    match spec {
        McpServerSpec::Stdio { command, .. } if command.trim().is_empty() =>
            Err(AthenaError::Config("MCP command must not be empty".into())),
        McpServerSpec::StreamableHttp { url } => {
            let parsed = reqwest::Url::parse(url).map_err(|e| AthenaError::Config(e.to_string()))?;
            if parsed.path().trim_end_matches('/').ends_with("/sse") {
                return Err(AthenaError::Config("Legacy MCP /sse endpoints are unsupported. Point url/serverUrl at Streamable HTTP /mcp, or wrap the legacy endpoint with mcp-remote using stdio.".into()));
            }
            if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                return Err(AthenaError::Config("MCP HTTP URL must use http:// or https://".into()));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

struct StdioTransport {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: RpcReader<ChildStdout>,
}

enum Transport {
    Stdio(Box<StdioTransport>),
    Http { client: reqwest::Client, url: String, session_id: Option<String> },
}

struct Connection { transport: Transport, next_id: u64, version: String }

/// Calls are serialized to preserve stdio request ordering and HTTP session headers.
#[derive(Clone)]
pub struct McpClient { inner: Arc<Mutex<Connection>> }

impl McpClient {
    pub async fn connect(spec: &McpServerSpec, cwd: &Path) -> Result<Self, AthenaError> {
        validate_spec(spec)?;
        let transport = match spec {
            McpServerSpec::Stdio { command, args, env } => {
                let mut cmd = Command::new(command);
                cmd.args(args)
                    .envs(env)
                    .current_dir(cwd)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    // Silence child stderr so stdio MCP servers never corrupt TUI raw mode.
                    .stderr(Stdio::null())
                    .kill_on_drop(true);
                #[cfg(windows)]
                cmd.creation_flags(0x08000000);
                let mut child = cmd.spawn()?;
                let stdin = child.stdin.take().ok_or_else(|| AthenaError::Protocol("MCP stdin unavailable".into()))?;
                let stdout = child.stdout.take().ok_or_else(|| AthenaError::Protocol("MCP stdout unavailable".into()))?;
                Transport::Stdio(Box::new(StdioTransport {
                    child,
                    stdin: Some(stdin),
                    stdout: RpcReader::new(stdout),
                }))
            }
            McpServerSpec::StreamableHttp { url } => Transport::Http {
                client: reqwest::Client::builder().timeout(REQUEST_TIMEOUT).redirect(reqwest::redirect::Policy::none())
                    .build().map_err(http_error)?,
                url: url.clone(), session_id: None,
            },
        };
        let client = Self { inner: Arc::new(Mutex::new(Connection { transport, next_id: 1, version: PROTOCOL_VERSION.into() })) };
        let initialized = client.request("initialize", json!({
            "protocolVersion":PROTOCOL_VERSION, "capabilities":{},
            "clientInfo":{"name":"athena","version":env!("CARGO_PKG_VERSION")}
        })).await?;
        let version = initialized["protocolVersion"].as_str().ok_or_else(|| AthenaError::Protocol("MCP initialize missing protocolVersion".into()))?;
        if !SUPPORTED_PROTOCOL_VERSIONS.contains(&version) {
            return Err(AthenaError::Protocol(format!("Unsupported MCP protocol version: {version}")));
        }
        client.inner.lock().await.version = version.into();
        client.notify("notifications/initialized", json!({})).await?;
        Ok(client)
    }

    pub async fn request(&self, method: &str, params: Value) -> Result<Value, AthenaError> {
        let mut connection = self.inner.lock().await;
        let id = connection.next_id;
        connection.next_id += 1;
        let message = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
        let version = connection.version.clone();
        timeout(REQUEST_TIMEOUT, exchange(&mut connection.transport, &version, message)).await
            .map_err(|_| AthenaError::Protocol("MCP request timed out after 30 seconds".into()))?
    }

    pub async fn notify(&self, method: &str, params: Value) -> Result<(), AthenaError> {
        let mut connection = self.inner.lock().await;
        let version = connection.version.clone();
        timeout(REQUEST_TIMEOUT, exchange(&mut connection.transport, &version, rpc::notification(method, params))).await
            .map_err(|_| AthenaError::Protocol("MCP notification timed out".into()))??;
        Ok(())
    }

    pub async fn tools(&self) -> Result<Vec<Arc<dyn Tool>>, AthenaError> {
        let mut tools: Vec<Arc<dyn Tool>> = Vec::new();
        let mut cursor = None;
        let mut seen = std::collections::BTreeSet::new();
        loop {
            let result = self.request("tools/list", cursor.map_or(json!({}), |c| json!({"cursor":c}))).await?;
            let entries = result["tools"].as_array().ok_or_else(|| AthenaError::Protocol("MCP tools/list missing tools array".into()))?;
            for entry in entries {
                let name = entry["name"].as_str().ok_or_else(|| AthenaError::Protocol("MCP tool missing name".into()))?;
                let schema = ToolSchema { name: name.into(),
                    description: entry["description"].as_str().unwrap_or("MCP tool").into(),
                    input_schema: entry.get("inputSchema").cloned().unwrap_or(json!({"type":"object"})),
                    defer_loading: false, read_only: entry["annotations"]["readOnlyHint"].as_bool().unwrap_or(false) };
                tools.push(Arc::new(McpTool { client: self.clone(), schema }));
            }
            match result["nextCursor"].as_str() {
                Some(next) if seen.insert(next.to_owned()) => cursor = Some(next.to_owned()),
                Some(_) => return Err(AthenaError::Protocol("MCP pagination repeated a cursor".into())),
                None => break,
            }
        }
        Ok(tools)
    }

    /// EOF first, then a bounded drain, then kill the full child process tree so
    /// descendants cannot hold inherited pipes or outlive shutdown.
    pub async fn shutdown(&self) -> Result<(), AthenaError> {
        let mut connection = self.inner.lock().await;
        match &mut connection.transport {
            Transport::Stdio(stdio) => {
                drop(stdio.stdin.take());
                let drain = async { while stdio.stdout.next().await?.is_some() {} Ok::<(),AthenaError>(()) };
                let _ = timeout(DRAIN_WINDOW, drain).await;
                if timeout(DRAIN_WINDOW, stdio.child.wait()).await.is_err() {
                    kill_child_tree(&mut stdio.child).await;
                }
            }
            Transport::Http { client, url, session_id } => {
                if let Some(id) = session_id.take() {
                    let _ = timeout(DRAIN_WINDOW, client.delete(url.as_str()).header("Mcp-Session-Id", id).send()).await;
                }
            }
        }
        Ok(())
    }
}

async fn kill_child_tree(child: &mut Child) {
    #[cfg(windows)]
    if let Some(id) = child.id() {
        let _ = timeout(
            Duration::from_millis(500),
            Command::new("taskkill")
                .args(["/PID", &id.to_string(), "/T", "/F"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(0x08000000)
                .status(),
        )
        .await;
    }
    let _ = child.start_kill();
    let _ = timeout(DRAIN_WINDOW, child.wait()).await;
}

fn http_error(error: reqwest::Error) -> AthenaError {
    AthenaError::Protocol(format!("MCP HTTP transport: {error}"))
}

async fn exchange(transport: &mut Transport, version: &str, message: Value) -> Result<Value, AthenaError> {
    let id = message.get("id").cloned();
    match transport {
        Transport::Stdio(stdio) => {
            let stdin = stdio.stdin.as_mut().ok_or_else(|| AthenaError::Protocol("MCP client is shut down".into()))?;
            rpc::write(stdin, &message).await?;
            let Some(id) = id else { return Ok(Value::Null) };
            loop {
                let incoming = stdio.stdout.next().await?.ok_or_else(|| AthenaError::Protocol("MCP server closed stdout".into()))?;
                if incoming["jsonrpc"] != "2.0" { return Err(AthenaError::Protocol("Invalid MCP JSON-RPC version".into())); }
                if incoming.get("method").is_some() {
                    if let Some(call_id) = incoming.get("id") {
                        let reply = if incoming["method"] == "ping" { rpc::success(call_id.clone(), json!({})) }
                            else { rpc::error(call_id.clone(), -32601, "Client capability not available") };
                        rpc::write(stdin, &reply).await?;
                    }
                    continue;
                }
                if incoming["id"] == id { return response_result(incoming); }
                return Err(AthenaError::Protocol("MCP response id does not match request".into()));
            }
        }
        Transport::Http { client, url, session_id } => {
            let mut request = client.post(url.as_str()).header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", version).json(&message);
            if let Some(session) = session_id.as_deref() { request = request.header("Mcp-Session-Id", session); }
            let response = request.send().await.map_err(http_error)?;
            if !response.status().is_success() {
                return Err(AthenaError::Protocol(format!("MCP HTTP status {}", response.status())));
            }
            if let Some(session) = response.headers().get("Mcp-Session-Id") {
                *session_id = Some(session.to_str().map_err(|_| AthenaError::Protocol("Invalid MCP session header".into()))?.into());
            }
            if id.is_none() { return Ok(Value::Null); }
            let sse = response.headers().get("content-type").and_then(|h| h.to_str().ok())
                .is_some_and(|s| s.starts_with("text/event-stream"));
            let mut stream = response.bytes_stream();
            let mut body = Vec::new();
            while let Some(chunk) = stream.next().await {
                body.extend_from_slice(&chunk.map_err(http_error)?);
                if body.len() > MAX_FRAME_BYTES { return Err(AthenaError::Protocol("MCP HTTP body exceeds 4 MiB".into())); }
                if sse {
                    while let Some((position, delimiter)) = sse_boundary(&body) {
                        let event = body.drain(..position + delimiter).collect::<Vec<_>>();
                        let text = String::from_utf8(event).map_err(|_| AthenaError::Protocol("MCP SSE is not UTF-8".into()))?;
                        let data = text.lines().filter_map(|line| line.strip_prefix("data:"))
                            .map(|line| line.strip_prefix(' ').unwrap_or(line)).collect::<Vec<_>>().join("\n");
                        if data.is_empty() { continue; }
                        let value: Value = serde_json::from_str(&data)?;
                        if value.get("id") == id.as_ref() { return response_result(value); }
                    }
                }
            }
            if sse { return Err(AthenaError::Protocol("MCP HTTP stream ended before response".into())); }
            let value: Value = serde_json::from_slice(&body)?;
            if value.get("id") != id.as_ref() { return Err(AthenaError::Protocol("MCP HTTP response id mismatch".into())); }
            response_result(value)
        }
    }
}

fn sse_boundary(bytes: &[u8]) -> Option<(usize, usize)> {
    [
        bytes.windows(2).position(|w| w == b"\n\n").map(|p| (p, 2)),
        bytes.windows(4).position(|w| w == b"\r\n\r\n").map(|p| (p, 4)),
    ]
    .into_iter()
    .flatten()
    .min_by_key(|(pos, _)| *pos)
}

fn response_result(value: Value) -> Result<Value, AthenaError> {
    if value["jsonrpc"] != "2.0" { return Err(AthenaError::Protocol("Invalid MCP JSON-RPC version".into())); }
    if let Some(error) = value.get("error") { return Err(AthenaError::Protocol(format!("MCP RPC error: {error}"))); }
    value.get("result").cloned().ok_or_else(|| AthenaError::Protocol("MCP response missing result".into()))
}

struct McpTool { client: McpClient, schema: ToolSchema }
#[async_trait]
impl Tool for McpTool {
    fn schema(&self) -> ToolSchema { self.schema.clone() }
    async fn execute(&self, args: Value, _ctx: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        let result = self.client.request("tools/call", json!({"name":self.schema.name,"arguments":args})).await?;
        Ok(ToolOutput { output: serde_json::to_string(&result)?, is_error: result["isError"].as_bool().unwrap_or(false), metadata: BTreeMap::new() })
    }
}

/// Wrapper exposing a remote MCP tool under a `<server>__<tool>` namespace
/// while forwarding calls to the inner tool with its original remote name.
pub struct NamespacedMcpTool {
    inner: Arc<dyn Tool>,
    schema: ToolSchema,
}

impl NamespacedMcpTool {
    pub fn new(inner: Arc<dyn Tool>, schema: ToolSchema) -> Self {
        Self { inner, schema }
    }
}

#[async_trait]
impl Tool for NamespacedMcpTool {
    fn schema(&self) -> ToolSchema { self.schema.clone() }
    async fn execute(&self, args: Value, ctx: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        self.inner.execute(args, ctx).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_boundary_picks_earliest_delimiter() {
        let mixed = b"data: a\r\n\r\ndata: b\n\n";
        assert_eq!(sse_boundary(mixed), Some((7, 4)));
        let lf_first = b"data: a\n\ndata: b\r\n\r\n";
        assert_eq!(sse_boundary(lf_first), Some((7, 2)));
    }
}
