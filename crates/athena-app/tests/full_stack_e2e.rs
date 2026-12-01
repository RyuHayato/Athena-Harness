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

#[path = "support/serial19.rs"]
mod serial19;
#[path = "support/research20.rs"]
mod research20;
#[path = "support/clarification21.rs"]
mod clarification21;
#[path = "support/isolated22.rs"]
mod isolated22;
#[path = "support/timeout_diagnostics.rs"]
mod timeout_diagnostics;
#[path = "support/credentials23.rs"]
mod credentials23;

#[tokio::test]
async fn profile_api_key_env_pool_reaches_provider_without_default_key_leak() {
    credentials23::profile_api_key_env_reaches_the_wire().await;
}

#[tokio::test]
async fn isolated_app_unavailable_fresh_and_cold_never_falls_back_to_host() {
    isolated22::unavailable_startup().await;
}

#[tokio::test]
async fn clarification_cold_app_answer_continue_cancel_and_headless_outputs() {
    clarification21::cold_app().await;
}

#[tokio::test]
async fn research_app_entry_preserves_workspace_fresh_resumed_delegated_and_forked() {
    research20::app_entry().await;
}

#[tokio::test]
async fn research_app_preopen_guards_leave_rejected_workspace_unchanged() {
    research20::preopen_guards().await;
}

#[tokio::test]
async fn ordered_recovery_reports_observed_failure() {
    serial19::ordered_recovery().await;
}

#[tokio::test]
async fn interrupted_edit_reopens_with_uncertainty_without_repeating_effect() {
    serial19::interrupted_edit().await;
}

#[test]
fn interrupted_edit_process_helper() {
    serial19::interrupted_edit_process_helper();
}

#[tokio::test]
async fn native_read_only_child_contains_bypass_parent_after_reopen() {
    serial19::bypass_child().await;
}

#[tokio::test]
async fn composed_paired_tool_exposure_is_matched_offline() {
    serial19::composed_paired().await;
}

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

fn compound_echo(first: &str, second: &str) -> String {
    if cfg!(windows) { format!("echo {first}; echo {second}") }
    else { format!("echo {first} && echo {second}") }
}

async fn spawn_mock_http_server(
    responders: Vec<MockResponder>,
) -> (String, Arc<Mutex<Vec<String>>>) {
    spawn_mock_http_server_traced(responders, None).await
}

async fn spawn_mock_http_server_traced(
    responders: Vec<MockResponder>,
    trace: Option<timeout_diagnostics::Trace>,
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
            let trace = trace.clone();
            tokio::spawn(async move {
                let body = read_http_request_body(&mut socket).await;
                let request_number = {
                    let mut requests = recorded.lock().unwrap();
                    requests.push(body.clone());
                    requests.len()
                };
                if let Some(trace) = &trace {
                    trace.mark(format!("provider.request number={request_number} bytes={}", body.len()));
                }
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
                if let Some(trace) = &trace {
                    trace.mark(format!("provider.response_sent number={request_number} status={status}"));
                }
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
    build_full_stack_traced(data_dir, budget, sandbox, verification, None)
}

fn build_full_stack_traced(
    data_dir: &Path,
    budget: BudgetPolicy,
    sandbox: SandboxMode,
    verification: bool,
    trace: Option<timeout_diagnostics::Trace>,
) -> (Arc<AthenaKernel>, Arc<AthenaMemoryStore>) {
    let vault = AuthVault::new();
    vault.register("openai", "sk-test-openai-key");
    vault.register("anthropic", "sk-ant-test-key");
    vault.register("zhipu", "sk-zhipu-test-key");
    let provider = Arc::new(MultiProtocolRouter::with_vault(Arc::new(vault)));
    let context = Arc::new(AthenaContextEngine::new().with_budget_policy(budget));
    let toolset: Arc<dyn athena_contract::ToolsetProvider> = Arc::new(AthenaToolset::new());
    let toolset = match &trace {
        Some(trace) => timeout_diagnostics::toolset(toolset, trace.clone()),
        None => toolset,
    };
    let protocols = Arc::new(AthenaProtocolHub::new());
    let hooks: Arc<dyn athena_contract::LifecycleHookBridge> = protocols.clone();
    let hooks = match &trace {
        Some(trace) => timeout_diagnostics::hooks(hooks, trace.clone()),
        None => hooks,
    };
    let memory = Arc::new(
        AthenaMemoryStore::open(data_dir.join("memory.db")).expect("open memory store"),
    );
    let eval: Arc<dyn athena_contract::EvalEngine> = Arc::new(AthenaEvalRunner::new());
    let eval = match &trace {
        Some(trace) => timeout_diagnostics::evaluator(eval, trace.clone()),
        None => eval,
    };
    let kernel = Arc::new(
        AthenaKernel::open(
            data_dir.join("state.db"),
            provider,
            context,
            toolset,
            hooks,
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
    let trace = timeout_diagnostics::Trace::new("compound_eval");
    let shell_command = compound_echo("step1", "step2");
    let emitted_command = shell_command.clone();
    let receipt_trace = trace.clone();
    let data_dir = TempDirGuard::new("eval-data");
    let (kernel, _) = build_full_stack_traced(
        data_dir.path(),
        BudgetPolicy::default(),
        SandboxMode::Restricted,
        false,
        Some(trace.clone()),
    );

    let (base_url, recorded) = spawn_mock_http_server_traced(vec![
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
        Box::new(move |_body| {
            let cmd = serde_json::json!({"command": emitted_command}).to_string();
            (
                200,
                "text/event-stream",
                openai_sse_tool_call("call_s1", "shell", &cmd, 120, 20),
            )
        }),
        Box::new(move |body| {
            receipt_trace.assert_shell_success(body, "call_s1", &shell_command, &["step1", "step2"]);
            (
                200,
                "text/event-stream",
                openai_sse_text("resp_done", "EVAL_COMPLETE", 140, 15),
            )
        }),
    ], Some(trace.clone()))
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

    // The original 20s functional budget includes provider, approval, tools,
    // graders and finalization. Only the real baseline and two real Git
    // checkpoints have separate 30s readiness bounds.
    trace.mark("test.functional20s.begin readiness30s.each expected=baseline1/checkpoints2");
    let report = trace.within_readiness(
        Duration::from_secs(20),
        timeout_diagnostics::ReadinessCounts { baseline: 1, checkpoints: 2 },
        kernel.run_eval_suite(vec![task], 1, 1),
    )
    .await
    .unwrap_or_else(|error| panic!(
        "real full-stack eval must not deadlock on compound shell approval: {error:?}; requests={}; trace={:#?}",
        recorded.lock().unwrap().len(), trace.summary()
    ))
    .expect("eval suite result");

    assert_eq!(report.cases.len(), 1);
    assert_eq!(
        report.cases[0].successes, 1,
        "failure reasons: {:?}",
        report.cases[0].failure_reasons
    );
    assert_eq!(report.mean_pass_at_1, 1.0);
    assert_eq!(recorded.lock().unwrap().len(), 3);
    trace.mark("test.complete requests=3");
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
    let trace = timeout_diagnostics::Trace::new("headless_cli");
    let denied_command = compound_echo("a", "b");
    let emitted_denied_command = denied_command.clone();
    let denied_trace = trace.clone();
    let yolo_command = compound_echo("yolo_a", "yolo_b");
    let emitted_yolo_command = yolo_command.clone();
    let yolo_trace = trace.clone();
    let data_dir = TempDirGuard::new("cli-data");
    let workspace = TempDirGuard::new("cli-ws");
    let (kernel, _) = build_full_stack_traced(
        data_dir.path(),
        BudgetPolicy::default(),
        SandboxMode::Restricted,
        false,
        Some(trace.clone()),
    );

    let (base_url, recorded) = spawn_mock_http_server_traced(vec![
        // Session 1 (auto_approve = false): tool call gets auto-denied immediately
        Box::new(move |_| {
            (
                200,
                "text/event-stream",
                openai_sse_tool_call(
                    "call_deny",
                    "shell",
                    &serde_json::json!({"command": emitted_denied_command}).to_string(),
                    50,
                    10,
                ),
            )
        }),
        Box::new(move |body| {
            denied_trace.assert_shell_denied(body, "call_deny", &denied_command);
            (
                200,
                "text/event-stream",
                openai_sse_text("resp_deny", "DENIED_OK", 60, 10),
            )
        }),
        // Session 2 (auto_approve = true / --yolo): tool call executes
        Box::new(move |_| {
            (
                200,
                "text/event-stream",
                openai_sse_tool_call(
                    "call_yolo",
                    "shell",
                    &serde_json::json!({"command": emitted_yolo_command}).to_string(),
                    50,
                    10,
                ),
            )
        }),
        Box::new(move |body| {
            yolo_trace.assert_shell_success(body, "call_yolo", &yolo_command, &["yolo_a", "yolo_b"]);
            (
                200,
                "text/event-stream",
                openai_sse_text("resp_yolo", "YOLO_OK", 60, 10),
            )
        }),
    ], Some(trace.clone()))
    .await;

    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base_url);

    let s1 = kernel
        .create_session(workspace.path().to_path_buf(), target.clone())
        .await
        .unwrap();
    let s1 = timeout_diagnostics::session(s1, trace.clone());
    let mut out1 = Vec::new();
    trace.mark("headless.auto_deny.functional10s.begin readiness30s expected=checkpoint1");
    trace.within_readiness(
        Duration::from_secs(10),
        timeout_diagnostics::ReadinessCounts { baseline: 0, checkpoints: 1 },
        run_headless_with_policy(s1, "run shell".into(), OutputFormat::Text, &mut out1, false),
    )
    .await
    .unwrap_or_else(|error| panic!(
        "headless auto-deny must not deadlock: {error:?}; requests={}; output_bytes={}; trace={:#?}",
        recorded.lock().unwrap().len(), out1.len(), trace.summary()
    ))
    .unwrap();
    assert_eq!(String::from_utf8(out1).unwrap(), "DENIED_OK");
    trace.mark("headless.auto_deny10s.complete");

    let s2 = kernel
        .create_session(workspace.path().to_path_buf(), target)
        .await
        .unwrap();
    let s2 = timeout_diagnostics::session(s2, trace.clone());
    let mut out2 = Vec::new();
    trace.mark("headless.yolo.functional10s.begin readiness30s expected=checkpoint1");
    trace.within_readiness(
        Duration::from_secs(10),
        timeout_diagnostics::ReadinessCounts { baseline: 0, checkpoints: 1 },
        run_headless_with_policy(s2, "run shell".into(), OutputFormat::Text, &mut out2, true),
    )
    .await
    .unwrap_or_else(|error| panic!(
        "headless --yolo must execute cleanly: {error:?}; requests={}; output_bytes={}; trace={:#?}",
        recorded.lock().unwrap().len(), out2.len(), trace.summary()
    ))
    .unwrap();
    assert_eq!(String::from_utf8(out2).unwrap(), "YOLO_OK");
    assert_eq!(recorded.lock().unwrap().len(), 4);
    trace.mark("test.complete requests=4");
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

    let (base_url, recorded_requests) = spawn_mock_http_server(vec![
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
    let started = std::time::Instant::now();
    let mut event_trace = Vec::new();
    let event_label = |event: &Result<HarnessEvent, AthenaError>| match event {
        Ok(event) => {
            let value = serde_json::to_value(event).unwrap();
            format!("{}:{}", value["type"].as_str().unwrap_or("unknown"),
                value.pointer("/turn/role").or_else(|| value.pointer("/delta/type"))
                    .and_then(serde_json::Value::as_str).unwrap_or(""))
        }
        Err(error) => format!("error:{error}"),
    };
    let mut stream = session
        .submit_prompt("trigger approval".into(), TaskPhase::Implement)
        .await
        .unwrap();

    // The real toolset checkpoints before entering shell execution. Its six
    // to seven Git subprocesses are readiness work, not approval latency.
    // Bound that phase independently while preserving the cancellation checks.
    let checkpoint_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut saw_checkpoint = false;
    while let Some(ev) = tokio::time::timeout_at(checkpoint_deadline, next_event(&mut stream))
        .await
        .unwrap_or_else(|error| panic!("checkpoint readiness: {error}; elapsed={:?}; requests={}; events={event_trace:?}",
            started.elapsed(), recorded_requests.lock().unwrap().len()))
    {
        event_trace.push(format!("{:?} {}", started.elapsed(), event_label(&ev)));
        assert!(!matches!(ev, Ok(HarnessEvent::ApprovalQueued { .. })),
            "shell approval must follow the workspace checkpoint");
        if matches!(ev, Ok(HarnessEvent::CheckpointCreated { .. })) {
            saw_checkpoint = true;
            break;
        }
    }
    assert!(saw_checkpoint, "expected workspace checkpoint before shell approval");

    // Wait until ApprovalQueued arrives, then invoke explicit session.cancel().
    let mut saw_approval = false;
    while let Some(ev) = tokio::time::timeout(Duration::from_secs(5), next_event(&mut stream))
        .await
        .unwrap_or_else(|error| panic!("approval event arrives promptly: {error}; elapsed={:?}; requests={}; events={event_trace:?}",
            started.elapsed(), recorded_requests.lock().unwrap().len()))
    {
        event_trace.push(format!("{:?} {}", started.elapsed(), event_label(&ev)));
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
        .unwrap_or_else(|error| panic!("subsequent turn after cancel must not deadlock: {error}; elapsed={:?}; requests={}; events={event_trace:?}",
            started.elapsed(), recorded_requests.lock().unwrap().len()))
    {
        event_trace.push(format!("{:?} {}", started.elapsed(), event_label(&ev)));
        if let HarnessEvent::StreamDelta {
            delta: StreamDelta::TextDelta { delta },
            ..
        } = ev.unwrap()
        {
            reply.push_str(&delta);
        }
    }
    assert_eq!(reply, "RECOVERED_AFTER_CANCEL");
    eprintln!("cancellation trace: elapsed={:?}; requests={}; events={event_trace:?}",
        started.elapsed(), recorded_requests.lock().unwrap().len());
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
