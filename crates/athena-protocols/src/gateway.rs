//! Compact HTTP/SSE control plane and outbound channel adapters.
//!
//! Channel notifications are rendered as external messages and never enter a
//! ConversationTurn; only explicitly submitted prompts go to the session.
use std::{collections::HashMap, io, net::SocketAddr, sync::Arc, time::{Duration, Instant}};

use async_trait::async_trait;
use athena_contract::{ApprovalDecision, AthenaError, HarnessKernel, HarnessSession, SubagentSpec, TaskPhase};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Mutex,
    time::timeout,
};

use crate::{a2a::A2aHub, bench, paths::resolve_model_target};

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const BENCH_TIMEOUT: Duration = Duration::from_secs(600);
const DASHBOARD_HTML: &str = include_str!("dashboard.html");
/// Upper bound on cached sessions; the oldest entries are evicted past this.
const MAX_SESSIONS: usize = 1024;
/// Headers that must stay unique; duplicates of anything else are comma-joined.
const SINGLETON_HEADERS: &[&str] = &[
    "host",
    "content-length",
    "content-type",
    "authorization",
    "origin",
    "transfer-encoding",
];

#[derive(Clone)]
struct SessionEntry {
    session: Arc<dyn HarnessSession>,
    inserted: Instant,
}

#[derive(Clone)]
pub struct GatewayServer {
    kernel: Arc<dyn HarnessKernel>,
    bearer_token: Option<Arc<str>>,
    sessions: Arc<Mutex<HashMap<String, SessionEntry>>>,
    a2a: Arc<A2aHub>,
}

impl GatewayServer {
    pub fn new(kernel: Arc<dyn HarnessKernel>, bearer_token: Option<String>) -> Self {
        let a2a = Arc::new(A2aHub::new(kernel.clone()));
        Self {
            kernel,
            // `ATHENA_GATEWAY_TOKEN=""` must behave like "no token configured".
            bearer_token: bearer_token.filter(|token| !token.trim().is_empty()).map(Arc::from),
            sessions: Arc::new(Mutex::new(HashMap::new())),
            a2a,
        }
    }

    /// Serve accepted connections until the listener closes or this future is cancelled.
    pub async fn serve(self, listener: TcpListener) -> Result<(), AthenaError> {
        validate_bind_policy(listener.local_addr()?, self.bearer_token.is_some())?;
        loop {
            let (stream, _) = listener.accept().await?;
            let this = self.clone();
            tokio::spawn(async move {
                if let Err(error) = this.handle_stream(stream).await { tracing::debug!(%error, "gateway connection ended"); }
            });
        }
    }

    pub async fn bind_and_serve(self, address: SocketAddr) -> Result<(), AthenaError> {
        let listener = TcpListener::bind(address).await?;
        tracing::info!(address = %listener.local_addr()?, "gateway listening");
        self.serve(listener).await
    }

    async fn track_session(&self, id: String, session: Arc<dyn HarnessSession>) {
        let mut sessions = self.sessions.lock().await;
        sessions.insert(id, SessionEntry { session, inserted: Instant::now() });
        if sessions.len() > MAX_SESSIONS {
            if let Some(oldest) = sessions.iter().min_by_key(|(_, entry)| entry.inserted).map(|(id, _)| id.clone()) {
                sessions.remove(&oldest);
            }
        }
    }

    async fn handle_stream(&self, stream: TcpStream) -> Result<(), AthenaError> {
        let (read, mut write) = stream.into_split();
        let mut reader = BufReader::new(read);
        let request = match timeout(IO_TIMEOUT, read_request(&mut reader)).await {
            Ok(Ok(Some(request))) => request,
            Ok(Ok(None)) => return Ok(()),
            Ok(Err(error)) => { write_response(&mut write, 400, json!({"error":error.to_string()})).await?; return Ok(()); }
            Err(_) => { write_response(&mut write, 408, json!({"error":"request read timed out"})).await?; return Ok(()); }
        };
        let path = request.path.split('?').next().unwrap_or(&request.path).to_owned();
        if let Some(token) = self.bearer_token.as_deref() {
            if !authorized(request.headers.get("authorization").map(String::as_str), token) {
                // Let an unauthenticated browser still load the dashboard shell so
                // it can prompt for the bearer token; every API route stays 401 JSON.
                let wants_html = path == "/dashboard"
                    && request.headers.get("accept").is_some_and(|accept| {
                        accept.to_ascii_lowercase().contains("text/html")
                    });
                if wants_html {
                    write_raw(&mut write, 401, "text/html; charset=utf-8", DASHBOARD_HTML.as_bytes()).await?;
                } else {
                    write_response(&mut write, 401, json!({"error":"unauthorized"})).await?;
                }
                return Ok(());
            }
        }
        if request.method == "POST" {
            if let Some(rejection) = post_security_rejection(&request) {
                write_response(&mut write, rejection.0, json!({"error":rejection.1})).await?;
                return Ok(());
            }
        }
        let body: Value = if request.body.is_empty() { json!({}) } else {
            match serde_json::from_slice(&request.body) {
                Ok(value) => value,
                Err(error) => {
                    if path == "/a2a" { write_response(&mut write, 400, crate::a2a::parse_error_response()).await?; }
                    else { write_response(&mut write, 400, json!({"error":format!("invalid JSON: {error}")})).await?; }
                    return Ok(());
                }
            }
        };
        match (request.method.as_str(), path.as_str()) {
            ("GET", "/v1/health") => write_response(&mut write, 200, json!({"status":"ok"})).await?,
            ("POST", "/v1/sessions") => self.create_session(body, &mut write).await?,
            ("POST", "/v1/swarm") => self.run_swarm(body, &mut write).await?,
            ("GET", well_known) if well_known == "/.well-known/agent.json" || well_known == "/.well-known/agent-card.json" => {
                let host = request.headers.get("host").cloned().unwrap_or_default();
                let base = if host.is_empty() { "http://localhost".to_owned() } else { format!("http://{host}") };
                write_response(&mut write, 200, serde_json::to_value(self.a2a.agent_card(&base))?).await?
            }
            ("POST", "/a2a") => {
                let (status, payload) = self.a2a.handle_rpc(&body).await;
                write_response(&mut write, status, payload).await?
            }
            ("GET", "/dashboard") => write_raw(&mut write, 200, "text/html; charset=utf-8", DASHBOARD_HTML.as_bytes()).await?,
            ("POST", "/v1/bench") => self.run_bench(body, &mut write).await?,
            ("POST", route) if route.starts_with("/v1/sessions/") && route.ends_with("/prompt") => {
                let id = percent_decode(&route["/v1/sessions/".len()..route.len() - "/prompt".len()]);
                if id.is_empty() || id.contains('/') { write_response(&mut write, 404, json!({"error":"session not found"})).await?; }
                else { self.prompt(&id, body, &mut write).await?; }
            }
            ("POST", route) if route.starts_with("/v1/sessions/") && route.contains("/approvals/") => {
                let suffix = &route["/v1/sessions/".len()..];
                if let Some((session_id, request_id)) = suffix.split_once("/approvals/") {
                    self.resolve_approval(&percent_decode(session_id), &percent_decode(request_id), body, &mut write).await?;
                } else { write_response(&mut write, 404, json!({"error":"route not found"})).await?; }
            }
            _ => write_response(&mut write, 404, json!({"error":"route not found"})).await?,
        }
        Ok(())
    }

    async fn create_session<W: AsyncWrite + Unpin>(&self, body: Value, writer: &mut W) -> Result<(), AthenaError> {
        let session = if let Some(id) = body.get("session_id").or_else(|| body.get("sessionId")).or_else(|| body.get("id")).and_then(Value::as_str) {
            self.kernel.resume_session(id).await?
        } else {
            let cwd = body.get("cwd").and_then(Value::as_str).map(std::path::PathBuf::from).unwrap_or(std::env::current_dir()?);
            let target = resolve_model_target(body.get("model").and_then(Value::as_str));
            self.kernel.create_session(cwd, target).await?
        };
        let id = session.session_id().to_owned();
        self.track_session(id.clone(), session).await;
        write_response(writer, 201, json!({"session_id":id,"sessionId":id})).await
    }

    async fn prompt<W: AsyncWrite + Unpin>(&self, session_id: &str, body: Value, writer: &mut W) -> Result<(), AthenaError> {
        let Some(prompt) = body.get("prompt").and_then(Value::as_str).filter(|s| !s.trim().is_empty()).map(str::to_owned) else {
            write_response(writer, 400, json!({"error":"prompt must be a nonempty string"})).await?;
            return Ok(());
        };
        let session = match self.session(session_id).await {
            Some(session) => session,
            None => match self.kernel.resume_session(session_id).await {
                Ok(session) => { self.track_session(session_id.to_owned(), session.clone()).await; session }
                Err(error) => { write_response(writer, 404, json!({"error":error.to_string()})).await?; return Ok(()); }
            },
        };
        let mut events = match session.submit_prompt(prompt, TaskPhase::Implement).await {
            Ok(events) => events,
            Err(error) => { write_response(writer, 500, json!({"error":error.to_string()})).await?; return Ok(()); }
        };
        writer.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n").await?;
        writer.flush().await?;
        while let Some(event) = events.next().await {
            let frame = match event {
                Ok(event) => { let mut bytes = b"data: ".to_vec(); bytes.extend(serde_json::to_vec(&event)?); bytes.extend_from_slice(b"\n\n"); bytes }
                Err(error) => format!("event: error\ndata: {}\n\n", json!({"error":error.to_string()})).into_bytes(),
            };
            if frame.len() > MAX_BODY_BYTES { write_chunk(writer, b"event: error\ndata: {\"error\":\"event exceeds 1 MiB\"}\n\n").await?; break; }
            let failed = frame.starts_with(b"event: error");
            write_chunk(writer, &frame).await?;
            if failed { break; }
        }
        writer.write_all(b"0\r\n\r\n").await?;
        writer.flush().await?;
        Ok(())
    }

    async fn resolve_approval<W: AsyncWrite + Unpin>(&self, session_id: &str, request_id: &str, body: Value, writer: &mut W) -> Result<(), AthenaError> {
        if session_id.is_empty() || request_id.is_empty() || request_id.contains('/') {
            write_response(writer, 404, json!({"error":"approval not found"})).await?; return Ok(());
        }
        let value = body.get("decision").cloned().unwrap_or(body);
        let decision: ApprovalDecision = match parse_decision(value) {
            Ok(decision) => decision,
            Err(error) => { write_response(writer, 400, json!({"error":format!("invalid approval decision: {error}")})).await?; return Ok(()); }
        };
        let session = match self.session(session_id).await {
            Some(session) => session,
            None => match self.kernel.resume_session(session_id).await {
                Ok(session) => session,
                Err(error) => { write_response(writer, 404, json!({"error":error.to_string()})).await?; return Ok(()); }
            },
        };
        match session.resolve_approval(request_id, decision).await {
            Ok(()) => write_response(writer, 200, json!({"resolved":true,"request_id":request_id})).await,
            Err(error) => write_response(writer, 404, json!({"error":error.to_string()})).await,
        }
    }

    async fn run_swarm<W: AsyncWrite + Unpin>(&self, body: Value, writer: &mut W) -> Result<(), AthenaError> {
        let specs: Vec<SubagentSpec> = match serde_json::from_value(body.get("specs").cloned().unwrap_or(Value::Null)) {
            Ok(specs) => specs,
            Err(error) => { write_response(writer, 400, json!({"error":format!("invalid specs: {error}")})).await?; return Ok(()); }
        };
        let cwd = body.get("cwd").and_then(Value::as_str).map(std::path::PathBuf::from).unwrap_or(std::env::current_dir()?);
        let concurrency = body.get("max_concurrency").and_then(Value::as_u64).unwrap_or(3).clamp(1, 64) as usize;
        match timeout(Duration::from_secs(300), self.kernel.run_swarm(cwd, specs, concurrency)).await {
            Ok(Ok(results)) => write_response(writer, 200, json!({"results":results})).await,
            Ok(Err(error)) => write_response(writer, 500, json!({"error":error.to_string()})).await,
            Err(_) => write_response(writer, 504, json!({"error":"swarm timed out after 300 seconds"})).await,
        }
    }

    async fn run_bench<W: AsyncWrite + Unpin>(&self, body: Value, writer: &mut W) -> Result<(), AthenaError> {
        let tasks = match bench::parse_eval_tasks(&body) {
            Ok(tasks) => tasks,
            Err(error) => { write_response(writer, 400, json!({"error":error.to_string()})).await?; return Ok(()); }
        };
        let k = bench::parse_k(&body);
        let max_concurrency = bench::parse_concurrency(&body);
        match timeout(BENCH_TIMEOUT, self.kernel.run_eval_suite(tasks, k, max_concurrency)).await {
            Ok(Ok(report)) => write_response(writer, 200, serde_json::to_value(report)?).await,
            Ok(Err(error)) => write_response(writer, 500, json!({"error":error.to_string()})).await,
            Err(_) => write_response(writer, 504, json!({"error":"benchmark suite timed out after 600 seconds"})).await,
        }
    }

    async fn session(&self, id: &str) -> Option<Arc<dyn HarnessSession>> {
        self.sessions.lock().await.get(id).map(|entry| entry.session.clone())
    }
}

/// Reject a listener that exposes unauthenticated gateway routes beyond loopback.
pub fn validate_bind_policy(address: SocketAddr, has_bearer_token: bool) -> Result<(), AthenaError> {
    if address.ip().is_loopback() || has_bearer_token {
        Ok(())
    } else {
        Err(AthenaError::Config(format!(
            "refusing to bind gateway on non-loopback address {address} without a nonempty bearer token"
        )))
    }
}

/// CSRF / DNS-rebinding hardening for state-mutating POSTs:
/// - the `Host` header must resolve to loopback (no remote rebinding);
/// - a browser-supplied `Origin` must resolve to loopback (no cross-site POST);
/// - bodies must be `application/json` (no form-encoded cross-site posts).
fn post_security_rejection(request: &HttpRequest) -> Option<(u16, String)> {
    let host = request.headers.get("host").map(String::as_str).unwrap_or_default();
    if !is_local_host(host) {
        return Some((403, format!("refusing non-local Host header `{host}`")));
    }
    if let Some(origin) = request.headers.get("origin").map(String::as_str) {
        if !is_local_origin(origin) {
            return Some((403, format!("refusing foreign Origin `{origin}`")));
        }
    }
    let content_type = request.headers.get("content-type").map(String::as_str);
    match content_type {
        Some(value) => {
            let mime = value.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
            if mime != "application/json" {
                return Some((415, format!("state-mutating POST requires application/json, got `{value}`")));
            }
        }
        None if !request.body.is_empty() => {
            return Some((415, "state-mutating POST requires an application/json Content-Type".into()));
        }
        None => {}
    }
    None
}

fn is_local_host(host: &str) -> bool {
    let host = host.trim();
    if host.is_empty() {
        return true; // HTTP/1.0 clients may omit Host entirely.
    }
    let authority = host.rsplit_once(':').filter(|(_, port)| port.chars().all(|c| c.is_ascii_digit())).map_or(host, |(authority, _)| authority);
    let authority = authority.trim_start_matches('[').trim_end_matches(']');
    if authority.eq_ignore_ascii_case("localhost") || authority.ends_with(".localhost") {
        return true;
    }
    authority.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn is_local_origin(origin: &str) -> bool {
    let origin = origin.trim();
    if origin.eq_ignore_ascii_case("null") {
        return false;
    }
    match reqwest::Url::parse(origin) {
        Ok(url) => match url.host_str() {
            Some(host) => is_local_host(host),
            None => false,
        },
        Err(_) => false,
    }
}

fn parse_decision(value: Value) -> Result<ApprovalDecision, serde_json::Error> {
    if let Some(action) = value.as_str() {
        let normalized = action.trim().to_ascii_lowercase().replace('-', "_");
        let mapped = match normalized.as_str() {
            "allowonce" | "allow_once" => Some(json!({"action":"allow_once"})),
            "deny" => Some(json!({"action":"deny"})),
            _ => None,
        };
        if let Some(mapped) = mapped { return serde_json::from_value(mapped); }
        if normalized == "allowprefix" || normalized == "allow_prefix" {
            // A bare allow_prefix shorthand carries no prefix to trust; require
            // callers to send the structured form with a nonempty prefix.
            return Err(serde::de::Error::custom("allow_prefix requires a nonempty prefix; send {\"action\":\"allow_prefix\",\"prefix\":\"...\"}"));
        }
    }
    if value.as_object().is_some_and(|map| {
        map.get("action").and_then(Value::as_str).is_some_and(|action| action == "allow_prefix")
    }) && value.get("prefix").and_then(Value::as_str).is_none_or(|prefix| prefix.trim().is_empty())
    {
        return Err(serde::de::Error::custom("allow_prefix requires a nonempty prefix"));
    }
    serde_json::from_value(value)
}

struct HttpRequest { method: String, path: String, headers: HashMap<String, String>, body: Vec<u8> }

async fn read_crlf_line<R: AsyncBufRead + Unpin>(reader: &mut R, remaining: usize) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    loop {
        let bytes = reader.fill_buf().await?;
        if bytes.is_empty() { return if line.is_empty() { Ok(None) } else { Err(io::Error::new(io::ErrorKind::UnexpectedEof, "incomplete HTTP line")) }; }
        let count = bytes.iter().position(|b| *b == b'\n').map_or(bytes.len(), |i| i + 1);
        if line.len() + count > remaining { return Err(io::Error::new(io::ErrorKind::InvalidData, "HTTP headers exceed 64 KiB")); }
        line.extend_from_slice(&bytes[..count]); reader.consume(count);
        if line.last() == Some(&b'\n') {
            if line.len() < 2 || line[line.len() - 2] != b'\r' { return Err(io::Error::new(io::ErrorKind::InvalidData, "HTTP lines must end with CRLF")); }
            line.truncate(line.len() - 2); return Ok(Some(line));
        }
    }
}

async fn read_request<R: AsyncRead + Unpin>(reader: &mut BufReader<R>) -> io::Result<Option<HttpRequest>> {
    let mut used = 0usize;
    let request_line = match read_crlf_line(reader, MAX_HEADER_BYTES).await? { Some(line) => line, None => return Ok(None) };
    used += request_line.len() + 2;
    let text = std::str::from_utf8(&request_line).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "request line is not UTF-8"))?;
    let mut parts = text.split_whitespace();
    let method = parts.next().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing method"))?;
    let path = parts.next().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing path"))?;
    let version = parts.next().unwrap_or_default();
    if !version.starts_with("HTTP/1.") || parts.next().is_some() { return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP request line")); }
    let mut headers: HashMap<String, String> = HashMap::new();
    loop {
        let line = read_crlf_line(reader, MAX_HEADER_BYTES.saturating_sub(used)).await?.ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "headers not terminated"))?;
        used += line.len() + 2;
        if line.is_empty() { break; }
        let text = std::str::from_utf8(&line).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "header is not UTF-8"))?;
        let (name, value) = text.split_once(':').ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "malformed HTTP header"))?;
        let name = name.trim().to_ascii_lowercase();
        if name.is_empty() { return Err(io::Error::new(io::ErrorKind::InvalidData, "empty HTTP header")); }
        match headers.get_mut(&name) {
            Some(existing) => {
                if SINGLETON_HEADERS.contains(&name.as_str()) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, format!("duplicate singleton HTTP header: {name}")));
                }
                existing.push(',');
                existing.push_str(value.trim());
            }
            None => { headers.insert(name, value.trim().to_owned()); }
        }
    }
    if headers.contains_key("transfer-encoding") { return Err(io::Error::new(io::ErrorKind::InvalidData, "chunked request bodies are unsupported; use Content-Length")); }
    let length = headers.get("content-length").map(|v| v.parse::<usize>()).transpose().map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid Content-Length"))?.unwrap_or(0);
    if length > MAX_BODY_BYTES { return Err(io::Error::new(io::ErrorKind::InvalidData, "request body exceeds 1 MiB")); }
    let mut body = vec![0u8; length]; reader.read_exact(&mut body).await?;
    Ok(Some(HttpRequest { method: method.to_owned(), path: path.to_owned(), headers, body }))
}

async fn write_response<W: AsyncWrite + Unpin>(writer: &mut W, status: u16, body: Value) -> Result<(), AthenaError> {
    let payload = serde_json::to_vec(&body)?;
    write_raw(writer, status, "application/json", &payload).await
}

async fn write_raw<W: AsyncWrite + Unpin>(writer: &mut W, status: u16, content_type: &str, payload: &[u8]) -> Result<(), AthenaError> {
    let reason = match status { 200 => "OK", 201 => "Created", 400 => "Bad Request", 401 => "Unauthorized", 403 => "Forbidden", 404 => "Not Found", 408 => "Request Timeout", 415 => "Unsupported Media Type", 500 => "Internal Server Error", 504 => "Gateway Timeout", _ => "Error" };
    writer.write_all(format!("HTTP/1.1 {status} {reason}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", payload.len()).as_bytes()).await?;
    writer.write_all(payload).await?; writer.flush().await?; Ok(())
}

async fn write_chunk<W: AsyncWrite + Unpin>(writer: &mut W, data: &[u8]) -> Result<(), AthenaError> {
    writer.write_all(format!("{:X}\r\n", data.len()).as_bytes()).await?; writer.write_all(data).await?; writer.write_all(b"\r\n").await?; writer.flush().await?; Ok(())
}

fn authorized(header: Option<&str>, expected: &str) -> bool {
    let supplied = header.and_then(|value| value.strip_prefix("Bearer ")).unwrap_or("");
    // Hashing makes the comparison fixed width; all digest bytes are compared without early exit.
    let expected = Sha256::digest(expected.as_bytes()); let supplied = Sha256::digest(supplied.as_bytes());
    let difference = expected.iter().zip(supplied.iter()).fold(0u8, |acc, (a, b)| acc | (a ^ b));
    difference == 0 && header.is_some_and(|value| value.starts_with("Bearer "))
}

/// Decode `%XX` escapes in a URL path segment (the dashboard routes ids through
/// `encodeURIComponent`). Invalid or truncated escapes are preserved verbatim
/// so ids containing a literal `%` still round-trip unchanged.
fn percent_decode(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 3 <= bytes.len()
            && bytes[index + 1..index + 3].iter().all(u8::is_ascii_hexdigit)
        {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("");
            if let Ok(value) = u8::from_str_radix(hex, 16) {
                out.push(value);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listener_bind_policy_requires_loopback_or_a_bearer_token() {
        let loopback = "127.0.0.1:7878".parse().unwrap();
        let public_v4 = "0.0.0.0:7878".parse().unwrap();
        let public_v6 = "[::]:7878".parse().unwrap();
        assert!(validate_bind_policy(loopback, false).is_ok());
        assert!(validate_bind_policy(public_v4, false).is_err());
        assert!(validate_bind_policy(public_v6, false).is_err());
        assert!(validate_bind_policy(public_v4, true).is_ok());
        assert!(validate_bind_policy(public_v6, true).is_ok());
    }

    #[test]
    fn percent_decode_decodes_escapes_and_preserves_invalid_sequences() {
        assert_eq!(percent_decode("sess%2F1"), "sess/1");
        assert_eq!(percent_decode("req%20id"), "req id");
        assert_eq!(percent_decode("plain-id"), "plain-id");
        assert_eq!(percent_decode("a%2B"), "a+");
        assert_eq!(percent_decode("a%2Bb"), "a+b");
        // Truncated and non-hex escapes stay verbatim so literal `%` ids survive.
        assert_eq!(percent_decode("trail%2"), "trail%2");
        assert_eq!(percent_decode("bad%zz"), "bad%zz");
        assert_eq!(percent_decode("%"), "%");
        // Multi-byte UTF-8 ids decode from their percent-encoded bytes.
        assert_eq!(percent_decode("%E6%97%A5%E6%9C%AC"), "日本");
    }

    #[test]
    fn percent_decode_does_not_split_route_markers_on_encoded_slashes() {
        // Encoded separators inside an id must not become new route boundaries:
        // the route split happens on the raw path, decoding happens afterwards.
        let route = "/v1/sessions/a%2Fb/approvals/r%2Fc";
        let suffix = &route["/v1/sessions/".len()..];
        let (session_id, request_id) = suffix.split_once("/approvals/").unwrap();
        assert_eq!(percent_decode(session_id), "a/b");
        assert_eq!(percent_decode(request_id), "r/c");
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelNotification {
    pub session_id: String,
    pub status: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_url: Option<String>,
}

impl ChannelNotification {
    pub fn compact_text(&self) -> String {
        let mut text = format!("Athena {} · {}\n{}", self.status, self.session_id, self.message);
        if let Some(url) = &self.approval_url { text.push_str(&format!("\nApprove: {url}")); }
        text
    }
}

/// Outbound channel messages never modify a session or its prompt history.
#[async_trait]
pub trait ChannelAdapter: Send + Sync { async fn send(&self, notification: &ChannelNotification) -> Result<(), AthenaError>; }

#[derive(Default)]
pub struct ChannelNotifier { adapters: std::collections::BTreeMap<String, Arc<dyn ChannelAdapter>> }
impl ChannelNotifier {
    pub fn new() -> Self { Self::default() }
    pub fn with_adapter(mut self, name: impl Into<String>, adapter: Arc<dyn ChannelAdapter>) -> Self { self.adapters.insert(name.into(), adapter); self }
}
#[async_trait]
impl crate::cron::CronNotifier for ChannelNotifier {
    async fn notify(&self, channel: &str, message: &str) -> Result<(), AthenaError> {
        let adapter = self.adapters.get(channel).ok_or_else(|| AthenaError::Config(format!("cron notification channel `{channel}` is not configured")))?;
        adapter.send(&ChannelNotification { session_id: "cron".into(), status: "scheduled job".into(), message: message.into(), approval_url: None }).await
    }
}

pub struct TelegramBotAdapter { client: reqwest::Client, api_base: String, token: String, chat_id: String }
impl TelegramBotAdapter {
    pub fn new(token: impl Into<String>, chat_id: impl Into<String>) -> Self { Self::with_api_base("https://api.telegram.org", token, chat_id) }
    pub fn with_api_base(api_base: impl Into<String>, token: impl Into<String>, chat_id: impl Into<String>) -> Self {
        Self { client: reqwest::Client::new(), api_base: api_base.into().trim_end_matches('/').to_owned(), token: token.into(), chat_id: chat_id.into() }
    }
    pub fn payload(&self, notification: &ChannelNotification) -> Value { json!({"chat_id":self.chat_id,"text":notification.compact_text()}) }
}
#[async_trait]
impl ChannelAdapter for TelegramBotAdapter {
    async fn send(&self, notification: &ChannelNotification) -> Result<(), AthenaError> { dispatch(&self.client, &format!("{}/bot{}/sendMessage", self.api_base, self.token), &self.payload(notification)).await }
}

pub struct DiscordWebhookAdapter { client: reqwest::Client, webhook_url: String }
impl DiscordWebhookAdapter {
    pub fn new(url: impl Into<String>) -> Self { Self { client: reqwest::Client::new(), webhook_url: url.into() } }
    pub fn payload(&self, notification: &ChannelNotification) -> Value { json!({"content":notification.compact_text()}) }
}
#[async_trait]
impl ChannelAdapter for DiscordWebhookAdapter {
    async fn send(&self, notification: &ChannelNotification) -> Result<(), AthenaError> { dispatch(&self.client, &self.webhook_url, &self.payload(notification)).await }
}

pub struct SlackWebhookAdapter { client: reqwest::Client, webhook_url: String }
impl SlackWebhookAdapter {
    pub fn new(url: impl Into<String>) -> Self { Self { client: reqwest::Client::new(), webhook_url: url.into() } }
    pub fn payload(&self, notification: &ChannelNotification) -> Value { json!({"text":notification.compact_text()}) }
}
#[async_trait]
impl ChannelAdapter for SlackWebhookAdapter {
    async fn send(&self, notification: &ChannelNotification) -> Result<(), AthenaError> { dispatch(&self.client, &self.webhook_url, &self.payload(notification)).await }
}

async fn dispatch(client: &reqwest::Client, url: &str, payload: &Value) -> Result<(), AthenaError> {
    let response = timeout(IO_TIMEOUT, client.post(url).json(payload).send()).await
        .map_err(|_| AthenaError::Protocol("channel webhook timed out".into()))?
        .map_err(|error| AthenaError::Protocol(format!("channel webhook failed: {error}")))?;
    if !response.status().is_success() { return Err(AthenaError::Protocol(format!("channel webhook returned HTTP {}", response.status()))); }
    Ok(())
}
