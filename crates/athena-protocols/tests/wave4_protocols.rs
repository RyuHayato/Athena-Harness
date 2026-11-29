//! Wave-4 protocol coverage: MCP delegation/approval roundtrips, concurrent ACP
//! cancel + permission + content-array prompts, `hooks.md` hook_dir CWD,
//! installed-plugin discovery with inherits/filters, gateway CSRF hardening and
//! the 401 HTML dashboard bootstrap, the A2A cancel race with model inference,
//! and the skill overwrite rollback ledger.
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use athena_contract::*;
use athena_protocols::customizations::load;
use athena_protocols::hooks::{validate_config, HookRunner};
use athena_protocols::mcp::rpc::RpcReader;
use athena_protocols::skill_synth::SynthesizeSkill;
use athena_protocols::{a2a::A2aHub, gateway::GatewayServer, mcp::server};
use chrono::Utc;
use futures::stream;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

// ---------------------------------------------------------------------------
// Shared mocks
// ---------------------------------------------------------------------------

fn text_event(session_id: &str, delta: &str) -> HarnessEvent {
    HarnessEvent::StreamDelta {
        session_id: session_id.to_owned(),
        delta: StreamDelta::TextDelta { delta: delta.to_owned() },
        timestamp: Utc::now(),
    }
}

#[derive(Default)]
struct GateState {
    resolved: Mutex<Vec<(String, ApprovalDecision)>>,
}

/// Queues one approval per turn, then parks (hang) or resumes only after the
/// approval is resolved, mimicking a real approval-gated tool call.
struct GateSession {
    session_id: String,
    state: Arc<GateState>,
    hang: bool,
}

impl GateSession {
    fn hanging(state: Arc<GateState>) -> Arc<Self> {
        Arc::new(Self { session_id: "wave4-session".into(), state, hang: true })
    }
    fn gated(state: Arc<GateState>) -> Arc<Self> {
        Arc::new(Self { session_id: "wave4-session".into(), state, hang: false })
    }
}

#[async_trait]
impl HarnessSession for GateSession {
    fn session_id(&self) -> &str { &self.session_id }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        let baseline = self.state.resolved.lock().unwrap().len();
        let sid = self.session_id.clone();
        let state = Arc::clone(&self.state);
        let hang = self.hang;
        Ok(Box::pin(stream::unfold((0u32, baseline, sid, state, hang), |ctx| async move {
            let (mut idx, baseline, sid, state, hang) = ctx;
            if idx < 1 {
                let request = ApprovalRequest {
                    id: "approval-1".into(),
                    session_id: sid.clone(),
                    tool_name: "shell".into(),
                    summary: "run the test suite".into(),
                    command_or_path: "cargo test".into(),
                    prefix_rule_candidate: Some("cargo test".into()),
                    created_at: Utc::now(),
                };
                idx += 1;
                return Some((
                    Ok(HarnessEvent::ApprovalQueued { request, timestamp: Utc::now() }),
                    (idx, baseline, sid, state, hang),
                ));
            }
            if hang {
                // Park forever; the ACP server drops this stream on cancel.
                std::future::pending::<()>().await;
                return None;
            }
            // Resume only once the queued approval was resolved (bounded so a
            // broken harness cannot wedge the test binary forever).
            let deadline = Instant::now() + Duration::from_secs(15);
            while state.resolved.lock().unwrap().len() <= baseline {
                if Instant::now() >= deadline { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if idx == 1 {
                return Some((
                    Ok(text_event(&sid, "resumed after approval")),
                    (idx + 1, baseline, sid, state, hang),
                ));
            }
            None
        })))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok("checkpoint".into()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok("fork".into()) }
    async fn resolve_approval(&self, request_id: &str, decision: ApprovalDecision) -> Result<(), AthenaError> {
        self.state.resolved.lock().unwrap().push((request_id.into(), decision));
        Ok(())
    }
    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}

/// Hands out a fresh gated session per create and refuses resume, proving MCP
/// `athena_resolve_approval` uses the live in-flight session map.
#[derive(Default)]
struct GateKernel {
    targets: Mutex<Vec<ModelTarget>>,
}

#[async_trait]
impl HarnessKernel for GateKernel {
    async fn create_session(&self, _cwd: PathBuf, target: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        self.targets.lock().unwrap().push(target);
        Ok(GateSession::gated(Arc::new(GateState::default())))
    }
    async fn resume_session(&self, _id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Storage("resume intentionally unsupported".into()))
    }
    async fn search_sessions(&self, _query: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
}

struct EchoSession {
    resolved: Mutex<Vec<(String, ApprovalDecision)>>,
}
#[async_trait]
impl HarnessSession for EchoSession {
    fn session_id(&self) -> &str { "gw-session" }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _: String, _: TaskPhase) -> Result<EventStream, AthenaError> {
        Ok(Box::pin(stream::iter(vec![Ok(text_event("gw-session", "ok"))])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok(String::new()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok(String::new()) }
    async fn resolve_approval(&self, id: &str, decision: ApprovalDecision) -> Result<(), AthenaError> {
        self.resolved.lock().unwrap().push((id.into(), decision));
        Ok(())
    }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}

struct EchoKernel;
#[async_trait]
impl HarnessKernel for EchoKernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(EchoSession { resolved: Mutex::new(Vec::new()) }))
    }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(EchoSession { resolved: Mutex::new(Vec::new()) }))
    }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
}

/// Session whose prompt stream never ends: the A2A driver stays parked until
/// `tasks/cancel` interrupts it.
struct ParkedSession;
#[async_trait]
impl HarnessSession for ParkedSession {
    fn session_id(&self) -> &str { "parked-session" }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _: String, _: TaskPhase) -> Result<EventStream, AthenaError> {
        Ok(Box::pin(stream::pending()))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok(String::new()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok(String::new()) }
    async fn resolve_approval(&self, _: &str, _: ApprovalDecision) -> Result<(), AthenaError> { Ok(()) }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}

// ---------------------------------------------------------------------------
// MCP: delegation -> approval_required -> resolve roundtrip
// ---------------------------------------------------------------------------

/// Interactive MCP client over a duplex so the test can await one response
/// before sending the next request.
struct McpConn {
    writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    reader: RpcReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    task: tokio::task::JoinHandle<Result<(), AthenaError>>,
}

impl McpConn {
    async fn new(kernel: Arc<dyn HarnessKernel>) -> Self {
        let (client, server_io) = tokio::io::duplex(64 * 1024);
        let (reader, writer) = tokio::io::split(client);
        let (server_read, server_write) = tokio::io::split(server_io);
        let task = tokio::spawn(server::serve(server_read, server_write, kernel));
        Self { writer, reader: RpcReader::new(reader), task }
    }

    async fn send(&mut self, request: &Value) {
        self.writer.write_all(&serde_json::to_vec(request).unwrap()).await.unwrap();
        self.writer.write_all(b"\n").await.unwrap();
    }

    async fn next_frame(&mut self) -> Value {
        timeout(Duration::from_secs(20), self.reader.next()).await.unwrap().unwrap().unwrap()
    }

    /// Read frames until the JSON-RPC response with `id` arrives.
    async fn response(&mut self, id: u64) -> Value {
        loop {
            let frame = self.next_frame().await;
            if frame.get("id").and_then(Value::as_u64) == Some(id) {
                return frame;
            }
        }
    }

    async fn close(mut self) {
        let _ = self.writer.shutdown().await;
        let _ = self.task.await.unwrap();
    }
}

#[tokio::test]
async fn mcp_delegate_returns_approval_required_then_resolves_live_session() {
    let kernel = Arc::new(GateKernel::default());
    let mut conn = McpConn::new(kernel).await;
    conn.send(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})).await;
    let init = conn.response(1).await;
    assert_eq!(init["result"]["protocolVersion"], "2025-11-25");

    conn.send(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"athena_delegate_task","arguments":{
        "prompt":"fix the parser","cwd":".","autoApprove":false}}})).await;
    let delegated = conn.response(2).await;
    assert_eq!(delegated["result"]["isError"], false);
    let payload: Value = serde_json::from_str(delegated["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["status"], "approval_required");
    assert_eq!(payload["sessionId"], "wave4-session");
    assert_eq!(payload["pendingApprovals"][0]["id"], "approval-1");
    assert_eq!(payload["pendingApprovals"][0]["summary"], "run the test suite");

    // Resolve must succeed even though `resume_session` always fails: the
    // server resolves against the live session kept in its session map.
    conn.send(&json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"athena_resolve_approval","arguments":{
        "sessionId":"wave4-session","requestId":"approval-1","decision":{"action":"allow_once"}}}})).await;
    let resolved = conn.response(3).await;
    assert_eq!(resolved["result"]["isError"], false);

    // The background collector finishes after the resolution unblocks the stream.
    conn.send(&json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"athena_search_sessions","arguments":{"query":"x"}}})).await;
    let tail = conn.response(4).await;
    assert_eq!(tail["result"]["isError"], false);
    conn.close().await;
}

#[tokio::test]
async fn mcp_delegate_auto_approve_resolves_queued_requests_inline() {
    let kernel = Arc::new(GateKernel::default());
    let mut conn = McpConn::new(kernel).await;
    conn.send(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})).await;
    conn.response(1).await;
    conn.send(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"athena_delegate_task","arguments":{
        "prompt":"fix the parser","autoApprove":true}}})).await;
    let delegated = conn.response(2).await;
    let payload: Value = serde_json::from_str(delegated["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["status"], "completed");
    assert_eq!(payload["text"], "resumed after approval");
    assert_eq!(payload["pendingApprovals"].as_array().unwrap().len(), 0);
    conn.close().await;
}

#[tokio::test]
async fn mcp_negotiates_protocol_version_and_sanitizes_error_ids() {
    let kernel = Arc::new(GateKernel::default());
    let mut conn = McpConn::new(kernel).await;
    conn.send(&json!({"jsonrpc":"2.0","id":"str-id","method":"initialize","params":{"protocolVersion":"2024-11-05"}})).await;
    let frame = conn.response_str_id("str-id").await;
    assert_eq!(frame["result"]["protocolVersion"], "2024-11-05");
    conn.send(&json!({"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"1999-01-01"}})).await;
    assert_eq!(conn.response(2).await["result"]["protocolVersion"], "2025-11-25");
    conn.close().await;

    // Parse errors and invalid envelopes answer with a sanitized null id.
    let (mut client, server_io) = tokio::io::duplex(16 * 1024);
    let (server_read, server_write) = tokio::io::split(server_io);
    let server_task = tokio::spawn(server::serve(server_read, server_write, Arc::new(GateKernel::default())));
    client.write_all(b"definitely not json\n").await.unwrap();
    client.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":{\"bad\":true},\"method\":\"tools/list\"}\n").await.unwrap();
    client.shutdown().await.unwrap();
    let mut output = Vec::new();
    client.read_to_end(&mut output).await.unwrap();
    server_task.await.unwrap().unwrap();
    let responses: Vec<Value> = String::from_utf8(output).unwrap().lines()
        .map(|line| serde_json::from_str(line).unwrap()).collect();
    let parse_error = responses.iter().find(|r| r["error"]["code"] == -32700).unwrap();
    assert!(parse_error["id"].is_null());
    let invalid = responses.iter().find(|r| r["error"]["code"] == -32600).unwrap();
    assert!(invalid["id"].is_null(), "object ids must be sanitized to null on -32600");
}

impl McpConn {
    async fn response_str_id(&mut self, id: &str) -> Value {
        loop {
            let frame = self.next_frame().await;
            if frame.get("id").and_then(Value::as_str) == Some(id) {
                return frame;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ACP: content-block prompts, concurrent cancel, permission resolution
// ---------------------------------------------------------------------------

#[tokio::test]
async fn acp_prompt_accepts_content_blocks_and_cancel_denies_pending_approvals() {
    struct SharedKernel {
        session: Arc<GateSession>,
    }
    #[async_trait]
    impl HarnessKernel for SharedKernel {
        async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Ok(self.session.clone())
        }
        async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Ok(self.session.clone())
        }
        async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
    }

    let shared = GateSession::hanging(Arc::new(GateState::default()));
    let kernel = Arc::new(SharedKernel { session: shared.clone() });
    let (client, server_io) = tokio::io::duplex(64 * 1024);
    let (mut client_reader, mut client_writer) = tokio::io::split(client);
    let (server_reader, server_writer) = tokio::io::split(server_io);
    let server_task = tokio::spawn(athena_protocols::acp::serve(server_reader, server_writer, kernel));

    let requests = [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"."}}),
        // Zed ACP content-block array prompt (not a bare string).
        json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{
            "sessionId":"wave4-session",
            "prompt":[{"type":"text","text":"refactor "},{"type":"text","text":"the parser"}]}}),
    ];
    for request in requests {
        client_writer.write_all(&serde_json::to_vec(&request).unwrap()).await.unwrap();
        client_writer.write_all(b"\n").await.unwrap();
    }

    let mut reader = RpcReader::new(&mut client_reader);
    let mut permission_request = None;
    let mut cancel_response = None;
    let mut prompt_response = None;
    let mut cancel_sent = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while (cancel_response.is_none() || prompt_response.is_none()) && Instant::now() < deadline {
        let Some(frame) = timeout(Duration::from_secs(5), reader.next()).await.unwrap().unwrap() else { break };
        if frame["method"] == "session/update"
            && frame["params"]["update"]["sessionUpdate"] == "permission_request"
        {
            permission_request = Some(frame["params"]["update"]["data"].clone());
            if !cancel_sent {
                // Send cancel only once the approval is live on the session.
                let cancel = json!({"jsonrpc":"2.0","id":4,"method":"session/cancel","params":{"sessionId":"wave4-session"}});
                client_writer.write_all(&serde_json::to_vec(&cancel).unwrap()).await.unwrap();
                client_writer.write_all(b"\n").await.unwrap();
                cancel_sent = true;
            }
        }
        if frame.get("id").and_then(Value::as_u64) == Some(4) {
            cancel_response = Some(frame["result"].clone());
        }
        if frame.get("id").and_then(Value::as_u64) == Some(3) {
            prompt_response = Some(frame["result"].clone());
        }
    }
    client_writer.shutdown().await.unwrap();
    drop(client_writer);
    drop(reader);
    drop(client_reader);
    server_task.await.unwrap().unwrap();

    let request = permission_request.expect("permission_request notification must stream while the prompt runs");
    assert_eq!(request["requestId"], "approval-1");
    let cancel_result = cancel_response.expect("session/cancel must respond");
    assert_eq!(cancel_result["cancelled"], true);
    let prompt_result = prompt_response.expect("session/prompt must respond after cancel");
    assert_eq!(prompt_result["stopped"], true);
    assert_eq!(prompt_result["stopReason"], "cancelled");
    assert_eq!(prompt_result["sessionId"], "wave4-session");

    let resolved = shared.state.resolved.lock().unwrap();
    assert_eq!(resolved.len(), 1, "cancel must auto-deny the pending approval exactly once");
    assert_eq!(resolved[0].0, "approval-1");
    assert!(matches!(resolved[0].1, ApprovalDecision::Deny { .. }));
}

#[tokio::test]
async fn acp_session_permission_resolves_live_approval_and_errors_are_per_request() {
    let (client, server_io) = tokio::io::duplex(64 * 1024);
    let (mut client_reader, mut client_writer) = tokio::io::split(client);
    let (server_reader, server_writer) = tokio::io::split(server_io);
    let server_task = tokio::spawn(athena_protocols::acp::serve(server_reader, server_writer, Arc::new(EchoKernel)));
    let requests = [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"."}}),
        json!({"jsonrpc":"2.0","id":3,"method":"session/permission","params":{
            "sessionId":"gw-session","requestId":"approval-9","decision":"allow_once"}}),
        // Invalid params -> -32602, and the server keeps serving afterwards.
        json!({"jsonrpc":"2.0","id":4,"method":"session/permission","params":{}}),
        // Bare allow_prefix without a prefix -> -32602.
        json!({"jsonrpc":"2.0","id":5,"method":"session/request_permission","params":{
            "sessionId":"gw-session","requestId":"approval-10","decision":"allow_prefix"}}),
        // Unknown method -> -32601.
        json!({"jsonrpc":"2.0","id":6,"method":"session/unknown","params":{}}),
        json!({"jsonrpc":"2.0","id":7,"method":"shutdown","params":{}}),
    ];
    let mut input = Vec::new();
    for request in requests {
        input.extend(serde_json::to_vec(&request).unwrap());
        input.push(b'\n');
    }
    client_writer.write_all(&input).await.unwrap();
    client_writer.shutdown().await.unwrap();

    let mut reader = RpcReader::new(&mut client_reader);
    let mut frames = Vec::<Value>::new();
    loop {
        let Some(frame) = reader.next().await.unwrap() else { break };
        frames.push(frame);
        if frames.iter().any(|f| f.get("id").and_then(Value::as_u64) == Some(7)) {
            break;
        }
    }
    server_task.await.unwrap().unwrap();

    let permission = frames.iter().find(|f| f.get("id").and_then(Value::as_u64) == Some(3)).expect("permission response");
    assert_eq!(permission["result"]["resolved"], true);
    assert_eq!(permission["result"]["decision"], "allow_once");
    let invalid = frames.iter().find(|f| f.get("id").and_then(Value::as_u64) == Some(4)).expect("invalid-params response");
    assert_eq!(invalid["error"]["code"], -32602);
    let bare_prefix = frames.iter().find(|f| f.get("id").and_then(Value::as_u64) == Some(5)).expect("bare prefix response");
    assert_eq!(bare_prefix["error"]["code"], -32602);
    let unknown = frames.iter().find(|f| f.get("id").and_then(Value::as_u64) == Some(6)).expect("unknown method response");
    assert_eq!(unknown["error"]["code"], -32601);
}

// ---------------------------------------------------------------------------
// Hooks: hook_dir CWD + omitted "type"
// ---------------------------------------------------------------------------

#[tokio::test]
async fn hooks_run_in_the_hook_dir_and_omit_type_defaults_to_command() {
    let temp = TempDir::new().unwrap();
    let hook_dir = temp.path().join("nested/deeper");
    std::fs::create_dir_all(&hook_dir).unwrap();
    let payload_cwd = temp.path().join("elsewhere");
    std::fs::create_dir_all(&payload_cwd).unwrap();
    #[cfg(windows)]
    let command = r#"powershell -NoLogo -NoProfile -Command "(Get-Location).Path | Set-Content -LiteralPath cwd.txt""#.to_owned();
    #[cfg(not(windows))]
    let command = "pwd > cwd.txt".to_owned();
    // `type` deliberately omitted: hooks.md defaults it to "command".
    let path = hook_dir.join("hooks.json");
    std::fs::write(&path, json!({"SessionStart":[{"command":command}]}).to_string()).unwrap();
    let runner = HookRunner::from_paths(&[(path, temp.path().into())]).unwrap()
        .with_data_root(temp.path());
    let common = HookInputCommon {
        conversation_id: "c".into(),
        workspace_paths: vec![payload_cwd.display().to_string()],
        transcript_path: "t".into(),
        artifact_directory_path: "a".into(),
        model_name: "gpt-6.1-sol".into(),
        last_user_input: None,
        hook_event_name: "placeholder".into(),
        cwd: payload_cwd.display().to_string(),
    };
    runner.run("SessionStart", &common, json!({})).await.unwrap();
    let recorded = std::fs::read_to_string(hook_dir.join("cwd.txt")).unwrap();
    let recorded = PathBuf::from(recorded.trim());
    let expected = athena_protocols::paths::normalize_canonical_path(&hook_dir).unwrap();
    assert_eq!(
        athena_protocols::paths::normalize_canonical_path(&recorded).unwrap(),
        expected,
        "hook must execute with CWD set to the directory containing hooks.json, not payload cwd"
    );
}

#[test]
fn hook_validation_accepts_omitted_type_and_empty_matcher_but_rejects_other_types() {
    let ok = json!({"PreToolUse":[{"matcher":"","hooks":[{"command":"echo hi"}]}]});
    assert!(validate_config(&ok).is_ok(), "empty matcher is match-all and omitted type defaults to command");
    let bad = json!({"SessionStart":[{"type":"prompt","command":"x"}]});
    assert!(validate_config(&bad).is_err());
}

// ---------------------------------------------------------------------------
// Customizations: installed-plugin discovery, inherits, and filters
// ---------------------------------------------------------------------------

fn write_skill(dir: &Path, name: &str) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("SKILL.md"), format!("---\nname: {name}\ndescription: demo\n---\nbody")).unwrap();
}

#[test]
fn installed_plugins_discovered_from_agents_plugins_with_disable_semantics() {
    let temp = TempDir::new().unwrap();
    std::fs::create_dir(temp.path().join(".git")).unwrap();
    let plugins = temp.path().join(".agents/plugins");
    write_skill(&plugins.join("alpha/skills/inner"), "alpha-skill");
    std::fs::write(plugins.join("alpha/plugin.json"), json!({"name":"alpha-plugin"}).to_string()).unwrap();
    // Manifest-disabled plugin.
    write_skill(&plugins.join("beta/skills/inner"), "beta-skill");
    std::fs::write(plugins.join("beta/plugin.json"), json!({"name":"beta-plugin","disabled":true}).to_string()).unwrap();
    // Config-disabled plugin (keyed by directory name).
    write_skill(&plugins.join("gamma/skills/inner"), "gamma-skill");
    std::fs::write(temp.path().join("config.json"), json!({"plugins":{"gamma":{"enabled":false}}}).to_string()).unwrap();

    let bundle = load(temp.path(), None).unwrap();
    let names: Vec<&str> = bundle.discovered_skills.iter().map(|s| s.name.as_str()).collect();
    assert!(names.contains(&"alpha-skill"), "installed plugins auto-discover: {names:?}");
    assert!(!names.contains(&"beta-skill"), "plugin.json disabled:true must skip the plugin");
    assert!(!names.contains(&"gamma-skill"), "config.json plugins.<name>.enabled=false must skip the plugin");
}

#[test]
fn skills_manifest_supports_inherits_repo_root_fallback_and_filters() {
    let temp = TempDir::new().unwrap();
    std::fs::create_dir(temp.path().join(".git")).unwrap();
    // Parent manifest referenced through `inherits` relative to the child manifest.
    write_skill(&temp.path().join("shared/parent"), "parent-skill");
    std::fs::write(temp.path().join("parent-skills.json"), json!({"skills":[{"path":"shared/parent"}]}).to_string()).unwrap();
    std::fs::create_dir_all(temp.path().join(".agents")).unwrap();
    std::fs::write(
        temp.path().join(".agents/skills.json"),
        json!({"inherits":"../parent-skills.json","skills":[{"path":"repo-only"}]}).to_string(),
    ).unwrap();
    // Repo-root relative fallback target: `.agents/skills.json` declares a path
    // that only exists when resolved from the repository root.
    write_skill(&temp.path().join("repo-only"), "repo-only-skill");
    std::fs::write(temp.path().join("skills.json"), json!({"inherits":"filter-skills.json"}).to_string()).unwrap();
    // Filtered skills: `include_only` keeps a subset; `exclude` drops a member.
    write_skill(&temp.path().join("inc/keep"), "inc-keep");
    write_skill(&temp.path().join("inc/skip"), "inc-skip");
    write_skill(&temp.path().join("exc/stay"), "exc-stay");
    write_skill(&temp.path().join("exc/drop"), "exc-drop");
    std::fs::write(
        temp.path().join("filter-skills.json"),
        json!({"skills":[
            {"path":"inc","include_only":["inc-keep"]},
            {"path":"exc","exclude":["exc-drop"]}
        ]}).to_string(),
    ).unwrap();

    let bundle = load(temp.path(), None).unwrap();
    let names: Vec<&str> = bundle.discovered_skills.iter().map(|s| s.name.as_str()).collect();
    assert!(names.contains(&"parent-skill"), "inherits chains load parent manifests: {names:?}");
    assert!(names.contains(&"repo-only-skill"), "repo-root relative fallback resolves declared paths");
    assert!(names.contains(&"inc-keep"), "include_only keeps matching skills: {names:?}");
    assert!(!names.contains(&"inc-skip"), "include_only filters non-matching skills");
    assert!(names.contains(&"exc-stay"), "exclude keeps non-matching skills");
    assert!(!names.contains(&"exc-drop"), "exclude drops matching skills");
    assert_eq!(
        names.iter().filter(|name| **name == "inc-keep").count(),
        1,
        "filters must not duplicate skills across passes"
    );
}

// ---------------------------------------------------------------------------
// Gateway: CSRF/Origin hardening + 401 HTML dashboard bootstrap
// ---------------------------------------------------------------------------

async fn spawn_gateway(token: Option<String>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = GatewayServer::new(Arc::new(EchoKernel), token);
    let task = tokio::spawn(async move { let _ = server.serve(listener).await; });
    (format!("http://{addr}"), task)
}

async fn raw_request(addr: &str, raw: &str) -> (u16, String) {
    let target = addr.trim_start_matches("http://").to_owned();
    let mut conn = TcpStream::connect(&target).await.unwrap();
    conn.write_all(raw.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    let _ = timeout(Duration::from_secs(5), conn.read_to_end(&mut buf)).await;
    let text = String::from_utf8_lossy(&buf).to_string();
    let status = text.lines().next().unwrap_or("HTTP/1.1 500 X").split_whitespace().nth(1).and_then(|s| s.parse::<u16>().ok()).unwrap_or(0);
    (status, text)
}

#[tokio::test]
async fn dashboard_401_bootstraps_html_for_browsers_and_json_for_clients() {
    let (base, task) = spawn_gateway(Some("secret".into())).await;
    let client = reqwest::Client::new();
    let browser = client.get(format!("{base}/dashboard")).header("accept", "text/html,application/xhtml+xml").send().await.unwrap();
    assert_eq!(browser.status(), reqwest::StatusCode::UNAUTHORIZED, "wave3_gateway.rs:211 requires status 401");
    assert_eq!(browser.headers().get(reqwest::header::CONTENT_TYPE).unwrap(), "text/html; charset=utf-8");
    let html = browser.text().await.unwrap();
    assert!(html.contains("<!doctype html>"));
    assert!(html.contains("Athena Harness"), "unauthenticated browsers must still receive the dashboard shell");
    let api = client.get(format!("{base}/dashboard")).send().await.unwrap();
    assert_eq!(api.status(), reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(api.headers().get(reqwest::header::CONTENT_TYPE).unwrap(), "application/json");
    let authorized = client.get(format!("{base}/dashboard")).bearer_auth("secret").send().await.unwrap();
    assert_eq!(authorized.status(), reqwest::StatusCode::OK);
    task.abort();
}

#[tokio::test]
async fn gateway_rejects_foreign_origin_non_local_host_and_non_json_posts() {
    let (base, task) = spawn_gateway(None).await;
    let client = reqwest::Client::new();
    let foreign_origin = client.post(format!("{base}/v1/sessions"))
        .header("origin", "https://evil.example")
        .json(&json!({"cwd":"."})).send().await.unwrap();
    assert_eq!(foreign_origin.status(), reqwest::StatusCode::FORBIDDEN, "cross-site Origin must be rejected");
    let form_post = client.post(format!("{base}/v1/sessions"))
        .header("content-type", "application/x-www-form-urlencoded")
        .body("cwd=.")
        .send().await.unwrap();
    assert_eq!(form_post.status(), reqwest::StatusCode::UNSUPPORTED_MEDIA_TYPE, "form-encoded CSRF posts must be rejected");
    let body = "{\"cwd\":\".\"}";
    let (status, _) = raw_request(
        &base,
        &format!("POST /v1/sessions HTTP/1.1\r\nhost: evil.example:7878\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()),
    ).await;
    assert_eq!(status, 403, "non-local Host headers must be rejected (DNS rebinding)");
    let same_origin = client.post(format!("{base}/v1/sessions"))
        .header("origin", &base)
        .json(&json!({"cwd":"."})).send().await.unwrap();
    assert_eq!(same_origin.status(), reqwest::StatusCode::CREATED, "loopback same-origin posts are allowed");
    task.abort();
}

#[tokio::test]
async fn gateway_joins_duplicate_headers_and_rejects_singleton_duplicates() {
    let (base, task) = spawn_gateway(None).await;
    let (status, _) = raw_request(&base, "GET /v1/health HTTP/1.1\r\nhost: 127.0.0.1\r\naccept: application/json\r\naccept: text/html\r\nconnection: close\r\n\r\n").await;
    assert_eq!(status, 200, "duplicate non-singleton headers are comma-joined, not rejected");
    let (status, _) = raw_request(&base, "GET /v1/health HTTP/1.1\r\nhost: 127.0.0.1\r\nauthorization: Bearer a\r\nauthorization: Bearer b\r\nconnection: close\r\n\r\n").await;
    assert_eq!(status, 400, "duplicate singleton headers must be rejected");
    task.abort();
}

#[tokio::test]
async fn empty_gateway_token_is_filtered_and_agent_card_serves_on_both_routes() {
    let (base, task) = spawn_gateway(Some("   ".into())).await;
    let client = reqwest::Client::new();
    let health = client.get(format!("{base}/v1/health")).send().await.unwrap();
    assert_eq!(health.status(), reqwest::StatusCode::OK, "empty ATHENA_GATEWAY_TOKEN must mean unauthenticated");
    for route in ["/.well-known/agent.json", "/.well-known/agent-card.json"] {
        let card = client.get(format!("{base}{route}")).send().await.unwrap();
        assert_eq!(card.status(), reqwest::StatusCode::OK);
        let body: Value = card.json().await.unwrap();
        assert_eq!(body["name"], "Athena Harness");
    }
    task.abort();
}

#[tokio::test]
async fn gateway_rejects_bare_allow_prefix_and_accepts_structured_prefix() {
    let (base, task) = spawn_gateway(None).await;
    let client = reqwest::Client::new();
    let created = client.post(format!("{base}/v1/sessions")).json(&json!({"cwd":"."})).send().await.unwrap();
    let session_id = created.json::<Value>().await.unwrap()["session_id"].as_str().unwrap().to_owned();
    let bare = client.post(format!("{base}/v1/sessions/{session_id}/approvals/a1"))
        .json(&json!({"decision":"allow_prefix"})).send().await.unwrap();
    assert_eq!(bare.status(), reqwest::StatusCode::BAD_REQUEST, "bare allow_prefix carries no prefix and must be rejected");
    let structured = client.post(format!("{base}/v1/sessions/{session_id}/approvals/a1"))
        .json(&json!({"decision":{"action":"allow_prefix","prefix":"cargo test"}})).send().await.unwrap();
    assert_eq!(structured.status(), reqwest::StatusCode::OK);
    task.abort();
}

// ---------------------------------------------------------------------------
// A2A: cancel race with driver_done + model inference
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a2a_cancel_waits_for_the_driver_and_infers_claude_models() {
    struct RecordingKernel {
        targets: Mutex<Vec<ModelTarget>>,
    }
    #[async_trait]
    impl HarnessKernel for RecordingKernel {
        async fn create_session(&self, _: PathBuf, target: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            self.targets.lock().unwrap().push(target);
            Ok(Arc::new(ParkedSession))
        }
        async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Ok(Arc::new(ParkedSession))
        }
        async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
    }
    let kernel = Arc::new(RecordingKernel { targets: Mutex::new(Vec::new()) });
    let hub = A2aHub::new(kernel.clone() as Arc<dyn HarnessKernel>);

    let send = hub.handle_rpc(&json!({
        "jsonrpc":"2.0","id":1,"method":"tasks/send",
        "params":{"model":"claude-opus-4-1","message":{"parts":[{"kind":"text","text":"work"}]}}
    })).await;
    assert_eq!(send.0, 200);
    let task_id = send.1["result"]["id"].as_str().unwrap().to_owned();

    // The inferred claude-* model must arrive as an AnthropicMessages target.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let last = kernel.targets.lock().unwrap().last().cloned();
        if let Some(target) = last {
            assert_eq!(target.wire_protocol, WireProtocol::AnthropicMessages);
            assert_eq!(target.model_id, "claude-opus-4-1");
            break;
        }
        assert!(Instant::now() < deadline, "driver never created a session");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let cancel = hub.handle_rpc(&json!({"jsonrpc":"2.0","id":2,"method":"tasks/cancel","params":{"id":task_id}})).await;
    assert_eq!(cancel.1["result"]["status"]["state"], "canceled");
    // After the driver settles, the task stays stably canceled.
    let get = hub.handle_rpc(&json!({"jsonrpc":"2.0","id":3,"method":"tasks/get","params":{"id":task_id}})).await;
    assert_eq!(get.1["result"]["status"]["state"], "canceled");
}

// ---------------------------------------------------------------------------
// Skill synthesis: overwrite rollback ledger
// ---------------------------------------------------------------------------

#[tokio::test]
async fn skill_overwrite_records_previous_bundle_in_rollback_ledger() {
    struct AllowGate;
    #[async_trait]
    impl ApprovalGate for AllowGate {
        async fn request_approval(&self, _req: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
            Ok(ApprovalDecision::AllowOnce)
        }
    }
    let temp = TempDir::new().unwrap();
    std::fs::create_dir(temp.path().join(".git")).unwrap();
    let tool = SynthesizeSkill::new();
    let ctx = ToolExecutionContext {
        session_id: "s".into(),
        cwd: temp.path().to_path_buf(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::ApplyPatch,
        approval_gate: Arc::new(AllowGate),
    };
    let v1 = "---\nname: evolving\ndescription: demo\n---\nversion one body";
    let v2 = "---\nname: evolving\ndescription: demo\n---\nversion two body";
    tool.execute(json!({"slug":"evolving","skill_md":v1}), &ctx).await.unwrap();
    // Without overwrite=true replacement is rejected.
    assert!(tool.execute(json!({"slug":"evolving","skill_md":v2}), &ctx).await.is_err());
    let result = tool.execute(json!({"slug":"evolving","skill_md":v2,"overwrite":true}), &ctx).await.unwrap();
    assert_eq!(result.metadata["overwritten"], json!(true));

    let live = std::fs::read_to_string(temp.path().join(".agents/skills/evolving/SKILL.md")).unwrap();
    assert_eq!(live, v2);
    let ledger = std::fs::read_to_string(temp.path().join(".agents/skills/.ledger.jsonl")).unwrap();
    let entry: Value = serde_json::from_str(ledger.lines().last().unwrap()).unwrap();
    assert_eq!(entry["slug"], "evolving");
    let expected_sha: String = Sha256::digest(v1.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(entry["previous_sha256"], expected_sha);
    assert_eq!(entry["previous_skill_md"], v1);
    // Without overwrite the error message points at the ledger escape hatch.
    let error = tool.execute(json!({"slug":"evolving","skill_md":v1}), &ctx).await.unwrap_err();
    assert!(error.to_string().contains("overwrite=true"));
}

// Keep the async-read imports used even if test shapes change.
#[allow(unused)]
async fn _read_bound<R: AsyncRead + Unpin>(reader: R) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut reader = reader;
    reader.read_to_end(&mut buf).await?;
    Ok(buf)
}
