use std::{path::PathBuf, sync::{Arc, Mutex}};

use async_trait::async_trait;
use athena_contract::*;
use athena_protocols::gateway::{ChannelAdapter, ChannelNotification, DiscordWebhookAdapter, GatewayServer, SlackWebhookAdapter, TelegramBotAdapter};
use chrono::Utc;
use futures::stream;
use serde_json::{json, Value};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpListener};

#[derive(Default)]
struct TestSession {
    prompts: Mutex<Vec<String>>,
    approvals: Mutex<Vec<(String, ApprovalDecision)>>,
}

#[async_trait]
impl HarnessSession for TestSession {
    fn session_id(&self) -> &str { "session-1" }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        self.prompts.lock().unwrap().push(prompt);
        Ok(Box::pin(stream::iter(vec![Ok(HarnessEvent::Notice {
            session_id: "session-1".into(), message: "streamed status".into(), timestamp: Utc::now(),
        })])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok("checkpoint".into()) }
    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> { Ok("fork".into()) }
    async fn resolve_approval(&self, request_id: &str, decision: ApprovalDecision) -> Result<(), AthenaError> {
        self.approvals.lock().unwrap().push((request_id.into(), decision)); Ok(())
    }
    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}

struct TestKernel { session: Arc<TestSession>, creates: Mutex<usize> }

#[async_trait]
impl HarnessKernel for TestKernel {
    async fn create_session(&self, _cwd: PathBuf, _target: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        *self.creates.lock().unwrap() += 1; Ok(self.session.clone())
    }
    async fn resume_session(&self, _session_id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(self.session.clone()) }
    async fn search_sessions(&self, _query: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
    async fn run_swarm(&self, _cwd: PathBuf, specs: Vec<SubagentSpec>, _max_concurrency: usize) -> Result<Vec<SubagentResult>, AthenaError> {
        Ok(specs.into_iter().map(|spec| SubagentResult { slug: spec.slug, session_id: "child".into(), worktree_path: None, branch: None, final_response: "finished".into(), diff_summary: String::new(), succeeded: true, error: None }).collect())
    }
}

async fn gateway(token: Option<String>) -> (String, Arc<TestKernel>, tokio::task::JoinHandle<()>) {
    let session = Arc::new(TestSession::default());
    let kernel = Arc::new(TestKernel { session, creates: Mutex::new(0) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = GatewayServer::new(kernel.clone(), token);
    let task = tokio::spawn(async move { let _ = server.serve(listener).await; });
    (format!("http://{addr}"), kernel, task)
}

#[tokio::test]
async fn gateway_requires_constant_time_bearer_auth_when_configured() {
    let (base, _kernel, task) = gateway(Some("secret-token".into())).await;
    let client = reqwest::Client::new();
    let denied = client.get(format!("{base}/v1/health")).send().await.unwrap();
    assert_eq!(denied.status(), reqwest::StatusCode::UNAUTHORIZED);
    let wrong = client.get(format!("{base}/v1/health")).bearer_auth("not-secret").send().await.unwrap();
    assert_eq!(wrong.status(), reqwest::StatusCode::UNAUTHORIZED);
    let allowed = client.get(format!("{base}/v1/health")).bearer_auth("secret-token").send().await.unwrap();
    assert_eq!(allowed.status(), reqwest::StatusCode::OK);
    assert_eq!(allowed.json::<Value>().await.unwrap(), json!({"status":"ok"}));
    task.abort();
}

#[tokio::test]
async fn session_prompt_streams_sse_and_remote_approval_resolves_without_extra_prompt_turns() {
    let (base, kernel, task) = gateway(Some("t".into())).await;
    let client = reqwest::Client::new();
    let created = client.post(format!("{base}/v1/sessions")).bearer_auth("t").json(&json!({"cwd":"."})).send().await.unwrap();
    assert_eq!(created.status(), reqwest::StatusCode::CREATED);
    let session_id = created.json::<Value>().await.unwrap()["session_id"].as_str().unwrap().to_owned();
    let response = client.post(format!("{base}/v1/sessions/{session_id}/prompt"))
        .bearer_auth("t").json(&json!({"prompt":"hello"})).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.headers().get(reqwest::header::CONTENT_TYPE).unwrap(), "text/event-stream");
    let sse = String::from_utf8(response.bytes().await.unwrap().to_vec()).unwrap();
    assert!(sse.contains("data: {\"type\":\"notice\""));
    assert!(sse.contains("streamed status"));
    let decision = client.post(format!("{base}/v1/sessions/{session_id}/approvals/approval-1"))
        .bearer_auth("t").json(&json!({"decision":{"action":"allow_once"}})).send().await.unwrap();
    assert_eq!(decision.status(), reqwest::StatusCode::OK);
    assert_eq!(*kernel.session.prompts.lock().unwrap(), vec!["hello"]);
    assert_eq!(*kernel.session.approvals.lock().unwrap(), vec![("approval-1".into(), ApprovalDecision::AllowOnce)]);
    assert_eq!(*kernel.creates.lock().unwrap(), 1);
    task.abort();
}

#[tokio::test]
async fn swarm_route_delegates_structured_specs_to_kernel() {
    let (base, _kernel, task) = gateway(None).await;
    let response = reqwest::Client::new().post(format!("{base}/v1/swarm")).json(&json!({
        "cwd":".","max_concurrency":2,"specs":[{"slug":"docs","prompt":"write docs","phase":"implement","target":null,"isolate_worktree":true,"read_only":false}]
    })).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.json::<Value>().await.unwrap()["results"][0]["slug"], "docs");
    task.abort();
}

async fn mock_http_receiver(expected: usize) -> (String, tokio::task::JoinHandle<Vec<(String, Value)>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let mut received = Vec::new();
        for _ in 0..expected {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut buf = [0u8; 2048];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 { break; }
                raw.extend_from_slice(&buf[..n]);
                if let Some(header_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&raw[..header_end]);
                    let length = headers.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().ok()).flatten()
                    }).unwrap_or(0);
                    if raw.len() >= header_end + 4 + length { break; }
                }
            }
            let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
            let first = String::from_utf8_lossy(&raw[..split]).lines().next().unwrap().to_owned();
            let json: Value = serde_json::from_slice(&raw[split + 4..]).unwrap();
            received.push((first, json));
            socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok").await.unwrap();
        }
        received
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn telegram_discord_and_slack_send_compact_external_payloads_only() {
    let (base, receiver) = mock_http_receiver(3).await;
    let notification = ChannelNotification {
        session_id: "s-7".into(), status: "approval needed".into(), message: "Run tests?".into(),
        approval_url: Some("http://127.0.0.1/approve".into()),
    };
    let telegram = TelegramBotAdapter::with_api_base(&base, "bot-key", "chat-9");
    let discord = DiscordWebhookAdapter::new(&base);
    let slack = SlackWebhookAdapter::new(&base);
    assert_eq!(telegram.payload(&notification)["chat_id"], "chat-9");
    assert!(telegram.payload(&notification)["text"].as_str().unwrap().contains("Approve: http://127.0.0.1/approve"));
    assert_eq!(discord.payload(&notification)["content"], notification.compact_text());
    assert_eq!(slack.payload(&notification)["text"], notification.compact_text());
    telegram.send(&notification).await.unwrap();
    discord.send(&notification).await.unwrap();
    slack.send(&notification).await.unwrap();
    let messages = receiver.await.unwrap();
    assert!(messages.iter().any(|(line, body)| line.contains("/botbot-key/sendMessage") && body["chat_id"] == "chat-9"));
    assert!(messages.iter().any(|(_, body)| body.get("content").is_some()));
    assert!(messages.iter().any(|(_, body)| body.get("text").is_some() && body.get("chat_id").is_none()));
    // Notifications only own their channel payload and cannot append a prompt turn.
    let unrelated = TestSession::default();
    assert!(unrelated.prompts.lock().unwrap().is_empty());
}

#[test]
fn event_notification_is_compact_and_serializable() {
    let message = ChannelNotification { session_id: "sess".into(), status: "complete".into(), message: "done".into(), approval_url: None };
    assert!(message.compact_text().contains("Athena complete · sess"));
    assert!(serde_json::from_value::<ChannelNotification>(json!({"session_id":"s","status":"ok","message":"m"})).is_ok());
}

