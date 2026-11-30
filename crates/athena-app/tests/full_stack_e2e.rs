//! Full-stack end-to-end tests linking all 10 Athena Harness crates together
//! (`athena-contract`, `athena-providers`, `athena-context`, `athena-tools`,
//! `athena-runtime`, `athena-memory`, `athena-eval`, `athena-protocols`,
//! `athena-cli`, and `athena-app`) against local loopback SSE mock servers.

use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use athena_cli::{run_headless_with_policy, OutputFormat};
use athena_context::{AthenaContextEngine, BudgetPolicy};
use athena_contract::{
    AthenaError, EditStrategy, EvalAssertion, EvalTaskSpec, EventStream, HarnessEvent,
    HarnessKernel, MemoryEngine, MemoryQuery, ModelTarget, ReasoningEffort, SandboxMode,
    ServiceTier, SessionConfig, StreamDelta, TaskPhase, WireProtocol,
};
use athena_eval::AthenaEvalRunner;
use athena_memory::AthenaMemoryStore;
use athena_protocols::AthenaProtocolHub;
use athena_providers::{vault::AuthVault, MultiProtocolRouter};
use athena_runtime::AthenaKernel;
use athena_tools::AthenaToolset;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "athena-e2e-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp workspace");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

async fn next_event(stream: &mut EventStream) -> Option<Result<HarnessEvent, AthenaError>> {
    poll_fn(|cx| stream.as_mut().poll_next(cx)).await
}

type MockResponder = Box<dyn Fn(&str) -> (u16, &'static str, String) + Send + Sync>;

async fn spawn_mock_http_server(
    responders: Vec<MockResponder>,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback mock server");
    let addr = listener.local_addr().expect("local addr");
    let queue = Arc::new(Mutex::new(VecDeque::from(responders)));
    let recorded = Arc::new(Mutex::new(Vec::<String>::new()));
    let recorded_clone = recorded.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let queue = queue.clone();
            let recorded = recorded_clone.clone();
            tokio::spawn(async move {
                let body = read_http_request_body(&mut socket).await;
                recorded.lock().unwrap().push(body.clone());
                let responder = queue.lock().unwrap().pop_front();
                let (status, content_type, response_body) = match responder {
                    Some(handler) => handler(&body),
                    None => (
                        500,
                        "application/json",
                        r#"{"error":{"message":"unexpected extra request"}}"#.to_owned(),
                    ),
                };
                let reason = match status {
                    200 => "OK",
                    400 => "Bad Request",
                    _ => "Internal Server Error",
                };
                let header = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    response_body.len()
                );
                let _ = socket.write_all(header.as_bytes()).await;
                let _ = socket.write_all(response_body.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (format!("http://{addr}"), recorded)
}

async fn read_http_request_body(socket: &mut tokio::net::TcpStream) -> String {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let header_end = loop {
        let n = socket.read(&mut buf).await.unwrap_or(0);
        if n == 0 {
            return String::new();
        }
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let headers = String::from_utf8_lossy(&raw[..header_end]);
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    while raw.len() < header_end + content_length {
        let n = socket.read(&mut buf).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&buf[..n]);
    }
    String::from_utf8_lossy(&raw[header_end..raw.len().min(header_end + content_length)])
        .into_owned()
}

fn build_full_stack(
    data_dir: &Path,
    budget: BudgetPolicy,
    sandbox: SandboxMode,
    verification: bool,
) -> (Arc<AthenaKernel>, Arc<AthenaMemoryStore>) {
    let vault = AuthVault::new();
    vault.register("openai", "sk-test-openai-key");
    vault.register("anthropic", "sk-ant-test-key");
    vault.register("zhipu", "sk-zhipu-test-key");
    let provider = Arc::new(MultiProtocolRouter::with_vault(Arc::new(vault)));
    let context = Arc::new(AthenaContextEngine::new().with_budget_policy(budget));
    let toolset = Arc::new(AthenaToolset::new());
    let protocols = Arc::new(AthenaProtocolHub::new());
    let memory = Arc::new(
        AthenaMemoryStore::open(data_dir.join("memory.db")).expect("open memory store"),
    );
    let eval = Arc::new(AthenaEvalRunner::new());
    let kernel = Arc::new(
        AthenaKernel::open(
            data_dir.join("state.db"),
            provider,
            context,
            toolset,
            protocols.clone(),
            protocols,
        )
        .expect("open kernel")
        .with_memory(memory.clone())
        .with_eval(eval)
        .with_sandbox_mode(sandbox)
        .with_verification(verification),
    );
    (kernel, memory)
}

fn openai_sse_tool_call(id: &str, name: &str, args_json: &str, input: u64, output: u64) -> String {
    let escaped_args = args_json.replace('\\', "\\\\").replace('"', "\\\"");
    format!(
        "event: response.output_item.done\n\
data: {{\"type\":\"response.output_item.done\",\"item\":{{\"type\":\"function_call\",\"id\":\"fc_{id}\",\"call_id\":\"{id}\",\"name\":\"{name}\",\"arguments\":\"{escaped_args}\"}}}}\n\n\
event: response.completed\n\
data: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"resp_{id}\",\"status\":\"completed\",\"usage\":{{\"input_tokens\":{input},\"output_tokens\":{output},\"input_tokens_details\":{{\"cached_tokens\":0}}}}}}}}\n\n"
    )
}

fn openai_sse_text(resp_id: &str, text: &str, input: u64, output: u64) -> String {
    format!(
        "event: response.output_text.delta\n\
data: {{\"type\":\"response.output_text.delta\",\"delta\":\"{text}\"}}\n\n\
event: response.completed\n\
data: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"{resp_id}\",\"status\":\"completed\",\"usage\":{{\"input_tokens\":{input},\"output_tokens\":{output},\"input_tokens_details\":{{\"cached_tokens\":0}}}}}}}}\n\n"
    )
}

#[tokio::test]
async fn full_stack_openai_eval_handles_write_and_compound_shell_without_deadlock() {
    let data_dir = TempDirGuard::new("eval-data");
    let (kernel, _) = build_full_stack(
        data_dir.path(),
        BudgetPolicy::default(),
        SandboxMode::Restricted,
        false,
    );

    let (base_url, recorded) = spawn_mock_http_server(vec![
        Box::new(|_body| {
            (
                200,
                "text/event-stream",
                openai_sse_tool_call(
                    "call_w1",
                    "write_file",
                    r#"{"path":"hello.txt","content":"ATHENA_E2E_OK\n","overwrite":true}"#,
                    100,
                    20,
                ),
            )
        }),
        Box::new(|_body| {
            let cmd = r#"{"command":"echo step1 && echo step2"}"#;
            (
                200,
                "text/event-stream",
                openai_sse_tool_call("call_s1", "shell", cmd, 120, 20),
            )
        }),
        Box::new(|body| {
            assert!(
                body.contains("step2"),
                "compound shell output must reach next model turn: {body}"
            );
            (
                200,
                "text/event-stream",
                openai_sse_text("resp_done", "EVAL_COMPLETE", 140, 15),
            )
        }),
    ])
    .await;

    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base_url);

    let task = EvalTaskSpec {
        id: "e2e-write-and-shell".into(),
        prompt: "Write hello.txt and run a compound shell command.".into(),
        seed_files: BTreeMap::new(),
        target: Some(target),
        assertions: vec![
            EvalAssertion::FileExists {
                path: "hello.txt".into(),
            },
            EvalAssertion::FileContains {
                path: "hello.txt".into(),
                needle: "ATHENA_E2E_OK".into(),
            },
            EvalAssertion::ExitCodeZero {
                command: "echo verified && echo ok".into(),
            },
            EvalAssertion::ResponseContains {
                needle: "EVAL_COMPLETE".into(),
            },
        ],
        timeout_secs: 30,
    };

    let report = tokio::time::timeout(
        Duration::from_secs(20),
        kernel.run_eval_suite(vec![task], 1, 1),
    )
    .await
    .expect("real full-stack eval must not deadlock on compound shell approval")
    .expect("eval suite result");

    assert_eq!(report.cases.len(), 1);
    assert_eq!(
        report.cases[0].successes, 1,
        "failure reasons: {:?}",
        report.cases[0].failure_reasons
    );
    assert_eq!(report.mean_pass_at_1, 1.0);
    assert_eq!(recorded.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn full_stack_anthropic_thinking_signature_and_empty_rules_roundtrip() {
    let data_dir = TempDirGuard::new("anth-data");
    let workspace = TempDirGuard::new("anth-ws");
    std::fs::write(workspace.path().join("note.txt"), "hello-anthropic\n").unwrap();

    let (kernel, _) = build_full_stack(
        data_dir.path(),
        BudgetPolicy::default(),
        SandboxMode::Restricted,
        false,
    );

    let (base_url, _) = spawn_mock_http_server(vec![
        // Turn 1: strict Anthropic validation + stream thinking_delta + signature_delta + read_file
        Box::new(|body| {
            if body.contains(r#""text":"""#) {
                return (
                    400,
                    "application/json",
                    r#"{"error":{"type":"invalid_request_error","message":"empty text block"}}"#
                        .to_owned(),
                );
            }
            let sse = concat!(
                "event: message_start\n",
                "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"usage\":{\"input_tokens\":80,\"output_tokens\":0}}}\n\n",
                "event: content_block_start\n",
                "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
                "event: content_block_delta\n",
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"part1 \"}}\n\n",
                "event: content_block_delta\n",
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"part2\"}}\n\n",
                "event: content_block_delta\n",
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig_abc_123\"}}\n\n",
                "event: content_block_stop\n",
                "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "event: content_block_start\n",
                "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"read_file\",\"input\":{}}}\n\n",
                "event: content_block_delta\n",
                "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"note.txt\\\"}\"}}\n\n",
                "event: content_block_stop\n",
                "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
                "event: message_delta\n",
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":25}}\n\n",
                "event: message_stop\n",
                "data: {\"type\":\"message_stop\"}\n\n"
            );
            (200, "text/event-stream", sse.to_owned())
        }),
        // Turn 2: assert coalesced signed thinking block came back intact
        Box::new(|body| {
            let has_coalesced_thinking = body.contains(r#""type":"thinking""#)
                && body.contains(r#""thinking":"part1 part2""#)
                && body.contains(r#""signature":"sig_abc_123""#);
            let has_file_contents = body.contains("hello-anthropic");
            if !has_coalesced_thinking || !has_file_contents {
                return (
                    400,
                    "application/json",
                    format!(
                        "{{\"error\":{{\"message\":\"missing coalesced thinking or file content in: {}\"}}}}",
                        body.replace('"', "'")
                    ),
                );
            }
            let sse = concat!(
                "event: message_start\n",
                "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_2\",\"usage\":{\"input_tokens\":120,\"output_tokens\":0}}}\n\n",
                "event: content_block_start\n",
                "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                "event: content_block_delta\n",
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ANTHROPIC_OK\"}}\n\n",
                "event: content_block_stop\n",
                "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "event: message_delta\n",
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":10}}\n\n",
                "event: message_stop\n",
                "data: {\"type\":\"message_stop\"}\n\n"
            );
            (200, "text/event-stream", sse.to_owned())
        }),
    ])
    .await;

    let target = ModelTarget {
        provider_id: "anthropic".into(),
        model_id: "claude-sonnet-4-5".into(),
        base_url: Some(base_url),
        wire_protocol: WireProtocol::AnthropicMessages,
        reasoning_effort: Some(ReasoningEffort::High),
        service_tier: Some(ServiceTier::Standard),
        preferred_edit_strategy: EditStrategy::StrReplace,
        max_context_tokens: 200_000,
        max_output_tokens: 16_384,
        supports_deferred_tools: true,
        supports_model_context_api: false,
        custom_headers: BTreeMap::new(),
    };

    let session = kernel
        .create_session(workspace.path().to_path_buf(), target)
        .await
        .expect("create session");
    let mut stream = session
        .submit_prompt("Read note.txt".into(), TaskPhase::Implement)
        .await
        .expect("submit prompt");
    let mut text = String::new();
    while let Some(item) = next_event(&mut stream).await {
        if let HarnessEvent::StreamDelta {
            delta: StreamDelta::TextDelta { delta },
            ..
        } = item.expect("anthropic roundtrip must succeed without HTTP 400")
        {
            text.push_str(&delta);
        }
    }
    assert_eq!(text, "ANTHROPIC_OK");
}

#[tokio::test]
async fn full_stack_budget_guardrail_and_memory_flywheel() {
    let data_dir = TempDirGuard::new("budget-data");
    let workspace = TempDirGuard::new("budget-ws");
    std::fs::write(
        workspace.path().join("MEMORY.md"),
        "- architecture/compiler: Always run cargo clippy with -D warnings.\n",
    )
    .unwrap();

    let (kernel, memory) = build_full_stack(
        data_dir.path(),
        BudgetPolicy {
            max_session_tokens: Some(150),
            ..BudgetPolicy::default()
        },
        SandboxMode::Restricted,
        false,
    );

    let (base_url, recorded) = spawn_mock_http_server(vec![
        // Turn 1: exceeds 150 token budget (120 + 60 = 180)
        Box::new(|body| {
            assert!(
                body.contains("Always run cargo clippy with -D warnings"),
                "MEMORY.md must be imported into the prompt digest before Turn 1: {body}"
            );
            (
                200,
                "text/event-stream",
                openai_sse_text("resp_1", "Noted.", 120, 60),
            )
        }),
    ])
    .await;

    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base_url);

    let session = kernel
        .create_session(workspace.path().to_path_buf(), target)
        .await
        .expect("create session");

    // Turn 1: includes explicit user preference so post-turn curation persists it.
    let mut stream1 = session
        .submit_prompt(
            "Always use ripgrep instead of grep when searching code.".into(),
            TaskPhase::Plan,
        )
        .await
        .expect("submit turn 1");
    while let Some(ev) = next_event(&mut stream1).await {
        ev.expect("turn 1 succeeds");
    }

    // Turn 2: must be stopped by ContextEngine::check_budget BEFORE calling provider!
    let mut stream2 = session
        .submit_prompt("Do another step.".into(), TaskPhase::Plan)
        .await
        .expect("submit turn 2");
    let mut saw_budget_error = false;
    while let Some(ev) = next_event(&mut stream2).await {
        if let Err(err) = ev {
            if err.to_string().contains("budget") {
                saw_budget_error = true;
            }
        }
    }
    assert!(saw_budget_error, "Turn 2 must fail with session budget exceeded");
    assert_eq!(
        recorded.lock().unwrap().len(),
        1,
        "provider must not be invoked after budget exhaustion"
    );

    // Give background post-turn memory curation a moment to persist the preference.
    let mut found_curated = false;
    for _ in 0..25 {
        let recalled = memory
            .recall(&MemoryQuery {
                query: "ripgrep".into(),
                workspace: Some(workspace.path().to_path_buf()),
                category: None,
                limit: 5,
            })
            .await
            .unwrap();
        if recalled.iter().any(|entry| entry.content.contains("ripgrep")) {
            found_curated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        found_curated,
        "background post-turn memory curation must persist explicit user preferences"
    );
}

#[tokio::test]
async fn full_stack_headless_cli_auto_denies_and_yolo_approves() {
    let data_dir = TempDirGuard::new("cli-data");
    let workspace = TempDirGuard::new("cli-ws");
    let (kernel, _) = build_full_stack(
        data_dir.path(),
        BudgetPolicy::default(),
        SandboxMode::Restricted,
        false,
    );

    let (base_url, recorded) = spawn_mock_http_server(vec![
        // Session 1 (auto_approve = false): tool call gets auto-denied immediately
        Box::new(|_| {
            (
                200,
                "text/event-stream",
                openai_sse_tool_call(
                    "call_deny",
                    "shell",
                    r#"{"command":"echo a && echo b"}"#,
                    50,
                    10,
                ),
            )
        }),
        Box::new(|body| {
            assert!(
                body.contains("headless non-interactive mode") || body.contains("denied"),
                "model should receive denial feedback: {body}"
            );
            (
                200,
                "text/event-stream",
                openai_sse_text("resp_deny", "DENIED_OK", 60, 10),
            )
        }),
        // Session 2 (auto_approve = true / --yolo): tool call executes
        Box::new(|_| {
            (
                200,
                "text/event-stream",
                openai_sse_tool_call(
                    "call_yolo",
                    "shell",
                    r#"{"command":"echo yolo_a && echo yolo_b"}"#,
                    50,
                    10,
                ),
            )
        }),
        Box::new(|body| {
            assert!(
                body.contains("yolo_b"),
                "yolo session must execute compound shell command: {body}"
            );
            (
                200,
                "text/event-stream",
                openai_sse_text("resp_yolo", "YOLO_OK", 60, 10),
            )
        }),
    ])
    .await;

    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base_url);

    let s1 = kernel
        .create_session(workspace.path().to_path_buf(), target.clone())
        .await
        .unwrap();
    let mut out1 = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        run_headless_with_policy(s1, "run shell".into(), OutputFormat::Text, &mut out1, false),
    )
    .await
    .expect("headless auto-deny must not deadlock")
    .unwrap();
    assert_eq!(String::from_utf8(out1).unwrap(), "DENIED_OK");

    let s2 = kernel
        .create_session(workspace.path().to_path_buf(), target)
        .await
        .unwrap();
    let mut out2 = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        run_headless_with_policy(s2, "run shell".into(), OutputFormat::Text, &mut out2, true),
    )
    .await
    .expect("headless --yolo must execute cleanly")
    .unwrap();
    assert_eq!(String::from_utf8(out2).unwrap(), "YOLO_OK");
    assert_eq!(recorded.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn full_stack_session_cancel_releases_submit_lock_while_approval_pending() {
    let data_dir = TempDirGuard::new("cancel-data");
    let workspace = TempDirGuard::new("cancel-ws");
    let (kernel, _) = build_full_stack(
        data_dir.path(),
        BudgetPolicy::default(),
        SandboxMode::Restricted,
        false,
    );

    let (base_url, _) = spawn_mock_http_server(vec![
        Box::new(|_| {
            (
                200,
                "text/event-stream",
                openai_sse_tool_call(
                    "call_block",
                    "shell",
                    r#"{"command":"echo x && echo y"}"#,
                    40,
                    10,
                ),
            )
        }),
        Box::new(|_| {
            (
                200,
                "text/event-stream",
                openai_sse_text("resp_after_cancel", "RECOVERED_AFTER_CANCEL", 40, 10),
            )
        }),
    ])
    .await;

    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base_url);

    let config = SessionConfig::new(workspace.path().to_path_buf(), target);
    let session = kernel.create_session_with_config(config).await.unwrap();
    let mut stream = session
        .submit_prompt("trigger approval".into(), TaskPhase::Implement)
        .await
        .unwrap();

    // Wait until ApprovalQueued arrives, then invoke explicit session.cancel().
    let mut saw_approval = false;
    while let Some(ev) = tokio::time::timeout(Duration::from_secs(5), next_event(&mut stream))
        .await
        .expect("approval event arrives promptly")
    {
        if matches!(ev, Ok(HarnessEvent::ApprovalQueued { .. })) {
            saw_approval = true;
            session.cancel().await.unwrap();
            break;
        }
    }
    assert!(saw_approval, "expected ApprovalQueued before cancel");
    drop(stream);

    // Next turn on the same session must NOT deadlock on submit_lock!
    let mut stream2 = session
        .submit_prompt("continue after cancel".into(), TaskPhase::Plan)
        .await
        .unwrap();
    let mut reply = String::new();
    while let Some(ev) = tokio::time::timeout(Duration::from_secs(5), next_event(&mut stream2))
        .await
        .expect("subsequent turn after cancel must not deadlock")
    {
        if let HarnessEvent::StreamDelta {
            delta: StreamDelta::TextDelta { delta },
            ..
        } = ev.unwrap()
        {
            reply.push_str(&delta);
        }
    }
    assert_eq!(reply, "RECOVERED_AFTER_CANCEL");
}

#[tokio::test]
async fn full_stack_glm_53_flash_json_repair_and_wave5_outline_tool() {
    let data_dir = TempDirGuard::new("glm-data");
    let workspace = TempDirGuard::new("glm-ws");
    std::fs::write(
        workspace.path().join("lib.rs"),
        "pub fn compute_orbit(x: f64) -> f64 {\n    x * 2.0\n}\n",
    )
    .unwrap();

    let (kernel, _) = build_full_stack(
        data_dir.path(),
        BudgetPolicy::default(),
        SandboxMode::Restricted,
        false,
    );

    let (base_url, recorded) = spawn_mock_http_server(vec![
        // Turn 1: verify GLM-5.3-Flash dialect fields, stream reasoning_content +
        // malformed trailing-comma tool call for the Wave-5 `outline_file` tool.
        Box::new(|body| {
            assert!(
                body.contains(r#""model":"glm-5.3-flash""#),
                "request must target glm-5.3-flash: {body}"
            );
            assert!(
                body.contains(r#""thinking":{"type":"enabled"}"#),
                "request must enable Z.ai GLM thinking mode: {body}"
            );
            let sse = concat!(
                "data: {\"id\":\"cmpl_1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"reasoning_content\":\"Inspecting lib.rs outline.\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"cmpl_1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_glm_1\",\"type\":\"function\",\"function\":{\"name\":\"outline_file\",\"arguments\":\"{\\\"path\\\":\\\"lib.rs\\\",}\"}}]},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"cmpl_1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"prompt_tokens\":60,\"completion_tokens\":18}}\n\n",
                "data: [DONE]\n\n"
            );
            (200, "text/event-stream", sse.to_owned())
        }),
        // Turn 2: assert reasoning_content replay AND real `outline_file` symbol output.
        Box::new(|body| {
            assert!(
                body.contains("Inspecting lib.rs outline."),
                "GLM reasoning_content must replay on Turn 2: {body}"
            );
            assert!(
                body.contains("compute_orbit"),
                "repaired outline_file tool output must reach Turn 2: {body}"
            );
            let sse = concat!(
                "data: {\"id\":\"cmpl_2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"GLM_WAVE5_OK\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"cmpl_2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":90,\"completion_tokens\":8}}\n\n",
                "data: [DONE]\n\n"
            );
            (200, "text/event-stream", sse.to_owned())
        }),
    ])
    .await;

    let target = ModelTarget {
        provider_id: "zhipu".into(),
        model_id: "glm-5.3-flash".into(),
        base_url: Some(format!("{base_url}/api/paas/v4")),
        wire_protocol: WireProtocol::OpenaiChatCompletions,
        reasoning_effort: Some(ReasoningEffort::High),
        service_tier: Some(ServiceTier::Standard),
        preferred_edit_strategy: EditStrategy::Hashline,
        max_context_tokens: 1_000_000,
        max_output_tokens: 32_768,
        supports_deferred_tools: false,
        supports_model_context_api: false,
        custom_headers: BTreeMap::new(),
    };

    let session = kernel
        .create_session(workspace.path().to_path_buf(), target)
        .await
        .expect("create glm session");
    let mut stream = session
        .submit_prompt("Outline lib.rs".into(), TaskPhase::Implement)
        .await
        .expect("submit glm prompt");
    let mut text = String::new();
    let mut thinking = String::new();
    while let Some(ev) = next_event(&mut stream).await {
        match ev.expect("glm roundtrip must succeed") {
            HarnessEvent::StreamDelta {
                delta: StreamDelta::TextDelta { delta },
                ..
            } => text.push_str(&delta),
            HarnessEvent::StreamDelta {
                delta: StreamDelta::ThinkingDelta { delta, .. },
                ..
            } => thinking.push_str(&delta),
            _ => {}
        }
    }
    assert_eq!(thinking, "Inspecting lib.rs outline.");
    assert_eq!(text, "GLM_WAVE5_OK");
    assert_eq!(recorded.lock().unwrap().len(), 2);
}
