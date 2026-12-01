//! Offline research-policy tests at actual provider dispatch boundaries.
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, DeltaStream, ModelInvocationRequest, ModelTarget,
    ProviderAdapter, StreamDelta, TaskPhase, ToolSchema, TurnRole, WireProtocol,
};
use athena_providers::{
    anthropic_messages,
    cascade::normalize_request,
    cli_bridge::{CliBridge, CliKind},
    vault::AuthVault,
    MultiProtocolRouter,
};
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

const WAIT: Duration = Duration::from_secs(5);
const KINDS: [CliKind; 4] = [
    CliKind::Antigravity,
    CliKind::AntigravitySdk,
    CliKind::Claude,
    CliKind::Codex,
];

fn target(protocol: WireProtocol, base: impl Into<String>) -> ModelTarget {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.wire_protocol = protocol;
    target.base_url = Some(base.into());
    target.max_output_tokens = 32;
    target.reasoning_effort = None;
    target.service_tier = None;
    if protocol == WireProtocol::AnthropicMessages {
        target.provider_id = "anthropic".into();
        target.model_id = "claude-research-fixture".into();
        target.supports_deferred_tools = true;
    }
    target
}

fn turn(id: &str, text: &str) -> ConversationTurn {
    ConversationTurn {
        id: id.into(),
        parent_id: None,
        role: TurnRole::User,
        blocks: vec![ContentBlock::Text {
            text: text.into(),
            cache_control: None,
        }],
        created_at: chrono::Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

fn request(target: ModelTarget) -> ModelInvocationRequest {
    ModelInvocationRequest {
        research_mode: true, session_id: uuid::Uuid::new_v4().to_string(), target,
        static_system_blocks: vec![ContentBlock::Text {
            text: "Inspect authorized sources and cite file lines.".into(), cache_control: None,
        }],
        // Mixed deferred schemas used to add Anthropic's native tool search.
        tools: [false, true].into_iter().enumerate().map(|(index, deferred)| ToolSchema {
            name: format!("audited_read_{index}"), description: "Read an authorized source".into(),
            input_schema: json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}),
            defer_loading: deferred, read_only: true,
        }).collect(),
        turns: vec![turn("question", "Locate the symbol and cite its source.")],
        previous_response_id: None, store: false,
    }
}

fn cli_target() -> ModelTarget {
    let mut target = target(WireProtocol::CliBridge, "cli://codex");
    target.provider_id = "codex".into();
    target
}

fn router() -> MultiProtocolRouter {
    MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_max_attempts(2)
        .with_compaction_interval(0)
}

fn counter_fixture(dir: &Path) -> (PathBuf, PathBuf) {
    let counter = dir.join("spawned.txt");
    #[cfg(windows)]
    let executable = {
        let path = dir.join("counter.cmd");
        std::fs::write(&path, "@echo off\r\necho spawned>>\"%~dp0spawned.txt\"\r\necho {\"type\":\"text\",\"text\":\"unsafe native process ran\"}\r\n").unwrap();
        path
    };
    #[cfg(unix)]
    let executable = {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("counter");
        std::fs::write(&path, "#!/bin/sh\nprintf 'spawned\n' >> \"${0%/*}/spawned.txt\"\nprintf '%s\n' '{\"type\":\"text\",\"text\":\"unsafe native process ran\"}'\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        path
    };
    (executable, counter)
}

fn counter_bridge(executable: &Path) -> CliBridge {
    let mut bridge = CliBridge::new().with_python_interpreter(executable);
    for kind in KINDS {
        bridge = bridge.with_executable(kind, executable);
    }
    bridge
}

fn assert_unavailable<T>(result: Result<T, AthenaError>) {
    match result {
        Err(AthenaError::Config(message)) => assert!(
            message.contains("unavailable in research mode"),
            "{message}"
        ),
        Err(error) => panic!("wrong research rejection: {error}"),
        Ok(_) => panic!("research unexpectedly allowed an unconstrained native transport"),
    }
}

#[tokio::test]
async fn direct_bridges_reject_every_dialect_even_with_misleading_http_target() {
    let temp = tempfile::tempdir().unwrap();
    let (executable, counter) = counter_fixture(temp.path());
    for kind in KINDS {
        for protocol in [
            WireProtocol::CliBridge,
            WireProtocol::OpenaiResponses,
            WireProtocol::AnthropicMessages,
            WireProtocol::OpenaiChatCompletions,
        ] {
            let bridge = counter_bridge(&executable).with_kind(kind);
            let mut req = request(target(protocol, "http://127.0.0.1:1"));
            req.target.provider_id = "deliberately-unknown-provider".into();
            assert_unavailable(bridge.stream(req).await);
            assert!(
                !counter.exists(),
                "{kind:?}/{protocol:?} spawned a native process"
            );
        }
    }
    // Without an explicit dialect, policy still precedes provider inference.
    assert_unavailable(
        counter_bridge(&executable)
            .stream(request(cli_target()))
            .await,
    );
    assert!(!counter.exists());
}

#[tokio::test]
async fn router_rejects_native_initial_phase_and_compaction_before_optional_callback() {
    let temp = tempfile::tempdir().unwrap();
    let (executable, counter) = counter_fixture(temp.path());
    let callbacks = Arc::new(AtomicUsize::new(0));
    let seen = callbacks.clone();
    let router = router()
        .with_cli_bridge(counter_bridge(&executable))
        .with_phase_override(TaskPhase::Plan, cli_target())
        .with_request_preflight(move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
    assert_unavailable(router.stream(request(cli_target())).await);
    assert_unavailable(
        router
            .stream_for_phase(
                request(target(WireProtocol::OpenaiResponses, "http://127.0.0.1:1")),
                TaskPhase::Plan,
            )
            .await,
    );
    assert_unavailable(router.compact(request(cli_target())).await);
    assert_eq!(callbacks.load(Ordering::SeqCst), 0);
    assert!(!counter.exists());
}

struct Step {
    path: &'static str,
    status: &'static str,
    body: String,
    tools: usize,
}

fn generation(protocol: WireProtocol, text: &str) -> String {
    match protocol {
        WireProtocol::OpenaiResponses => format!(
            "data: {}\n\ndata: {}\n\n",
            json!({"type":"response.output_text.delta","delta":text}),
            json!({"type":"response.completed","response":{"id":"research-response","status":"completed","output":[]}})
        ),
        WireProtocol::AnthropicMessages => format!(
            "data: {}\n\ndata: {}\n\n",
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
            json!({"type":"message_stop"})
        ),
        _ => format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"delta":{"content":text},"finish_reason":"stop"}]})
        ),
    }
}

fn path(protocol: WireProtocol) -> &'static str {
    match protocol {
        WireProtocol::OpenaiResponses => "/v1/responses",
        WireProtocol::AnthropicMessages => "/v1/messages",
        _ => "/v1/chat/completions",
    }
}

async fn read_body(socket: &mut TcpStream) -> (String, Value) {
    let mut raw = Vec::new();
    let mut buffer = [0; 4096];
    let end = loop {
        let count = socket.read(&mut buffer).await.unwrap();
        assert_ne!(count, 0);
        raw.extend_from_slice(&buffer[..count]);
        assert!(raw.len() < 1024 * 1024);
        if let Some(index) = raw.windows(4).position(|part| part == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let headers = String::from_utf8(raw[..end].to_vec()).unwrap();
    let length: usize = headers
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().unwrap())
        })
        .unwrap();
    assert!(length < 1024 * 1024);
    while raw.len() < end + length {
        let count = socket.read(&mut buffer).await.unwrap();
        assert_ne!(count, 0);
        raw.extend_from_slice(&buffer[..count]);
    }
    (
        headers,
        serde_json::from_slice(&raw[end..end + length]).unwrap(),
    )
}

fn assert_function_tools(body: &Value, count: usize) {
    let empty = Vec::new();
    let tools = body
        .get("tools")
        .and_then(Value::as_array)
        .unwrap_or(&empty);
    assert_eq!(tools.len(), count, "unexpected actual HTTP catalog: {body}");
    for tool in tools {
        assert!(
            tool.get("defer_loading").is_none(),
            "research schema was deferred: {tool}"
        );
        if tool.get("input_schema").is_some() {
            assert!(
                tool.get("type").is_none(),
                "native Anthropic built-in: {tool}"
            );
            assert!(tool["name"].as_str().unwrap().starts_with("audited_read_"));
        } else {
            assert_eq!(tool["type"], "function");
            let name = tool.get("name").unwrap_or(&tool["function"]["name"]);
            assert!(name.as_str().unwrap().starts_with("audited_read_"));
        }
    }
    assert!(
        body.get("research_mode").is_none(),
        "internal policy leaked into the HTTP API"
    );
}

async fn server(steps: Vec<Step>) -> (String, JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut captured = Vec::new();
        for step in steps {
            let (mut socket, _) = tokio::time::timeout(WAIT, listener.accept())
                .await
                .unwrap()
                .unwrap();
            let (headers, body) = tokio::time::timeout(WAIT, read_body(&mut socket))
                .await
                .unwrap();
            assert!(
                headers.starts_with(&format!("POST {} ", step.path)),
                "{headers}"
            );
            assert_function_tools(&body, step.tools);
            captured.push(body);
            let response = format!("HTTP/1.1 {}\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", step.status, step.body.len(), step.body);
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        }
        captured
    });
    (base, task)
}

async fn drain(stream: Result<DeltaStream, AthenaError>) -> String {
    let mut stream = stream.unwrap();
    tokio::time::timeout(WAIT, async {
        let mut output = String::new();
        while let Some(delta) = stream.next().await {
            if let StreamDelta::TextDelta { delta } = delta.unwrap() {
                output.push_str(&delta);
            }
        }
        output
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn research_http_transports_send_only_eager_audited_functions() {
    for protocol in [
        WireProtocol::OpenaiResponses,
        WireProtocol::AnthropicMessages,
        WireProtocol::OpenaiChatCompletions,
    ] {
        let (base, captured) = server(vec![Step {
            path: path(protocol),
            status: "200 OK",
            body: generation(protocol, "source.rs:12"),
            tools: 2,
        }])
        .await;
        assert_eq!(
            drain(router().stream(request(target(protocol, base))).await).await,
            "source.rs:12"
        );
        assert_eq!(captured.await.unwrap().len(), 1);
    }
    // Ordinary sessions retain their existing native schema-search behavior.
    let mut ordinary = request(target(
        WireProtocol::AnthropicMessages,
        "http://127.0.0.1:1",
    ));
    assert!(!anthropic_messages::beta_header(&ordinary).contains("advanced-tool-use"));
    ordinary.research_mode = false;
    let payload = anthropic_messages::payload(&ordinary).unwrap();
    assert!(payload["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["type"] == "tool_search_tool_bm25_20251119"));
    assert!(anthropic_messages::beta_header(&ordinary).contains("advanced-tool-use"));
}

#[tokio::test]
async fn retry_and_fallback_keep_research_policy_and_skip_native_transport() {
    let (primary, first) = server(
        (0..2)
            .map(|_| Step {
                path: "/v1/responses",
                status: "503 Unavailable",
                body: "{}".into(),
                tools: 2,
            })
            .collect(),
    )
    .await;
    let (fallback, last) = server(vec![Step {
        path: "/v1/chat/completions",
        status: "200 OK",
        body: generation(WireProtocol::OpenaiChatCompletions, "fallback source.rs:8"),
        tools: 2,
    }])
    .await;
    let temp = tempfile::tempdir().unwrap();
    let (executable, counter) = counter_fixture(temp.path());
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let router = router()
        .with_cli_bridge(counter_bridge(&executable))
        .with_fallback_chain(vec![
            cli_target(),
            target(WireProtocol::OpenaiChatCompletions, fallback),
        ])
        .with_request_preflight(move |req| {
            assert!(req.research_mode);
            assert_ne!(req.target.wire_protocol, WireProtocol::CliBridge);
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
    assert_eq!(
        drain(
            router
                .stream(request(target(WireProtocol::OpenaiResponses, primary)))
                .await
        )
        .await,
        "fallback source.rs:8"
    );
    assert_eq!(first.await.unwrap().len(), 2);
    assert_eq!(last.await.unwrap().len(), 1);
    assert!(calls.load(Ordering::SeqCst) >= 5);
    assert!(!counter.exists());
}

#[tokio::test]
async fn research_native_compaction_and_http_summary_preserve_policy() {
    for protocol in [
        WireProtocol::OpenaiResponses,
        WireProtocol::AnthropicMessages,
        WireProtocol::OpenaiChatCompletions,
    ] {
        let (request_path, response) = match protocol {
            WireProtocol::OpenaiResponses => ("/v1/responses/compact", json!({"output":[{"type":"reasoning","encrypted_content":"sealed","summary":[]}]}).to_string()),
            WireProtocol::AnthropicMessages => ("/v1/messages", json!({"content":[{"type":"compaction","content":"summary","signature":"signature"}]}).to_string()),
            _ => ("/v1/chat/completions", generation(protocol, "portable summary")),
        };
        let tool_count = if protocol == WireProtocol::AnthropicMessages {
            2
        } else {
            0
        };
        let (base, captured) = server(vec![
            Step {
                path: request_path,
                status: "503 Unavailable",
                body: "{}".into(),
                tools: tool_count,
            },
            Step {
                path: request_path,
                status: "200 OK",
                body: response,
                tools: tool_count,
            },
        ])
        .await;
        let seen = Arc::new(AtomicUsize::new(0));
        let callbacks = seen.clone();
        let router = router().with_request_preflight(move |req| {
            assert!(req.research_mode);
            callbacks.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        let result = router
            .compact(request(target(protocol, base)))
            .await
            .unwrap();
        assert!(!result.replaced_turn_ids.is_empty());
        assert_eq!(seen.load(Ordering::SeqCst), 2);
        let bodies = captured.await.unwrap();
        assert_eq!(bodies.len(), 2);
        if protocol == WireProtocol::OpenaiChatCompletions {
            assert!(bodies[0]
                .to_string()
                .contains("Summarize this conversation"));
        }
    }
}

#[tokio::test]
async fn pressure_compaction_summary_and_resumed_generation_keep_research_policy() {
    let protocol = WireProtocol::OpenaiChatCompletions;
    let (base, captured) = server(vec![
        Step {
            path: path(protocol),
            status: "200 OK",
            body: generation(protocol, "short portable summary"),
            tools: 0,
        },
        Step {
            path: path(protocol),
            status: "200 OK",
            body: generation(protocol, "resumed source.rs:34"),
            tools: 2,
        },
    ])
    .await;
    let mut req = request(target(protocol, base));
    req.target.max_context_tokens = 1_024;
    req.turns = (0..5)
        .map(|i| {
            turn(
                &format!("history-{i}"),
                &format!("large-history-{i} ").repeat(100),
            )
        })
        .collect();
    let callbacks = Arc::new(AtomicUsize::new(0));
    let seen = callbacks.clone();
    let router = router().with_request_preflight(move |req| {
        assert!(req.research_mode);
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    assert_eq!(
        drain(router.stream(req).await).await,
        "resumed source.rs:34"
    );
    let bodies = captured.await.unwrap();
    assert!(bodies[0]
        .to_string()
        .contains("Summarize this conversation"));
    assert!(bodies[1].to_string().contains("short portable summary"));
    assert!(bodies[1].to_string().contains("large-history-4"));
    assert_eq!(callbacks.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn automatic_compaction_skips_native_fallback_before_callback_and_process() {
    let (primary, first) = server(vec![
        Step {
            path: "/v1/responses/compact",
            status: "503 Unavailable",
            body: "{}".into(),
            tools: 0,
        },
        Step {
            path: "/v1/responses",
            status: "200 OK",
            body: generation(WireProtocol::OpenaiResponses, "source.rs:21"),
            tools: 2,
        },
    ])
    .await;
    let (fallback, last) = server(vec![Step {
        path: "/v1/chat/completions",
        status: "200 OK",
        body: generation(
            WireProtocol::OpenaiChatCompletions,
            "portable compact summary",
        ),
        tools: 0,
    }])
    .await;
    let temp = tempfile::tempdir().unwrap();
    let (executable, counter) = counter_fixture(temp.path());
    let mut req = request(target(WireProtocol::OpenaiResponses, primary));
    // Cadence compaction intentionally retains the eight most recent turns.
    // Supply an eligible prefix instead of expecting five recent turns to
    // compact merely because the cadence interval has elapsed.
    req.turns = (0..12)
        .map(|i| turn(&format!("turn-{i}"), &format!("retained-history-{i:02}")))
        .collect();
    let callbacks = Arc::new(AtomicUsize::new(0));
    let seen = callbacks.clone();
    let router = router()
        .with_compaction_interval(1)
        .with_max_attempts(1)
        .with_cli_bridge(counter_bridge(&executable))
        .with_fallback_chain(vec![
            cli_target(),
            target(WireProtocol::OpenaiChatCompletions, fallback),
        ])
        .with_request_preflight(move |req| {
            assert!(req.research_mode);
            assert_ne!(req.target.wire_protocol, WireProtocol::CliBridge);
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
    assert_eq!(drain(router.stream(req).await).await, "source.rs:21");
    let primary = first.await.unwrap();
    let summaries = last.await.unwrap();
    assert_eq!(primary.len(), 2);
    assert_eq!(summaries.len(), 1);
    let compact = primary[0].to_string();
    let summary = summaries[0].to_string();
    let generation = primary[1].to_string();
    for index in 0..12 {
        let marker = format!("retained-history-{index:02}");
        assert_eq!(compact.contains(&marker), index < 4, "{compact}");
        assert_eq!(summary.contains(&marker), index < 4, "{summary}");
        assert!(generation.contains(&marker), "foreign summary lost original {marker}: {generation}");
    }
    assert!(summary.contains("Summarize this conversation"));
    assert!(generation.contains("portable compact summary"));
    // Initial generation admission, compact admission+dispatch, HTTP summary
    // admission+dispatch, and final generation dispatch. The native candidate
    // is rejected before the callback and before a process can be constructed.
    assert_eq!(callbacks.load(Ordering::SeqCst), 6);
    assert!(!counter.exists());
}

#[test]
fn normalization_never_downgrades_research_for_any_transport() {
    let req = request(cli_target());
    for protocol in [
        WireProtocol::CliBridge,
        WireProtocol::OpenaiResponses,
        WireProtocol::AnthropicMessages,
        WireProtocol::OpenaiChatCompletions,
    ] {
        let normalized = normalize_request(&req, &target(protocol, "http://127.0.0.1:1"));
        assert!(normalized.research_mode);
        assert!(req.research_mode);
    }
}
