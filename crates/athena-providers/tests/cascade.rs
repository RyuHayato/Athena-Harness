//! Local-only regression coverage for provider cascade boundaries.
use std::{sync::Arc, time::Duration};

use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, DeltaStream, ModelInvocationRequest, ModelTarget,
    ProviderAdapter, StreamDelta, TaskPhase, ToolSchema, TurnRole, WireProtocol,
};
use athena_providers::{vault::AuthVault, MultiProtocolRouter};
use chrono::Utc;
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(5);
const NO_REPLAY_WAIT: Duration = Duration::from_millis(250);

async fn listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let base = format!(
        "http://{}",
        listener.local_addr().expect("listener address")
    );
    (listener, base)
}

async fn accept(listener: &TcpListener) -> TcpStream {
    timeout(WAIT, listener.accept())
        .await
        .expect("HTTP accept timeout")
        .expect("accept HTTP connection")
        .0
}

async fn read_request(socket: &mut TcpStream) -> (String, Value) {
    timeout(WAIT, async {
        let mut raw = Vec::new();
        let mut buffer = [0u8; 2048];
        let header_end = loop {
            let count = socket.read(&mut buffer).await.expect("read HTTP headers");
            assert_ne!(count, 0, "HTTP headers ended early");
            raw.extend_from_slice(&buffer[..count]);
            assert!(raw.len() < 128 * 1024, "unexpectedly large request");
            if let Some(index) = raw.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                break index + 4;
            }
        };
        let headers = String::from_utf8(raw[..header_end].to_vec()).expect("UTF-8 headers");
        let length: usize = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().expect("content length"))
            })
            .expect("content-length header");
        assert!(length < 128 * 1024);
        while raw.len() < header_end + length {
            let count = socket.read(&mut buffer).await.expect("read HTTP body");
            assert_ne!(count, 0, "HTTP body ended early");
            raw.extend_from_slice(&buffer[..count]);
        }
        let body =
            serde_json::from_slice(&raw[header_end..header_end + length]).expect("JSON request");
        (headers, body)
    })
    .await
    .expect("HTTP request read timeout")
}

async fn respond(socket: &mut TcpStream, status: &str, extra_headers: &str, body: &str) {
    timeout(WAIT, async {
        let head = format!("HTTP/1.1 {status}\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n", body.len());
        socket.write_all(head.as_bytes()).await.expect("HTTP response headers");
        socket.write_all(body.as_bytes()).await.expect("HTTP response body");
        socket.shutdown().await.expect("close response");
    }).await.expect("HTTP response write timeout");
}

/// A wrong Content-Length forces a transport error rather than a protocol-only EOF.
async fn truncate_response(socket: &mut TcpStream, partial_body: &str) {
    timeout(WAIT, async {
        let head = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", partial_body.len() + 100);
        socket.write_all(head.as_bytes()).await.expect("truncated response headers");
        socket.write_all(partial_body.as_bytes()).await.expect("truncated response body");
        socket.shutdown().await.expect("interrupt HTTP body");
    }).await.expect("truncated response write timeout");
}

fn openai_response(text: &str, response_id: &str) -> String {
    format!(
        "data: {}\n\ndata: {}\n\n",
        json!({"type":"response.output_text.delta", "output_index":0, "item_id":"message-1", "delta":text}),
        json!({"type":"response.completed", "response":{"id":response_id,"status":"completed","output":[]}})
    )
}

fn anthropic_response(text: &str, response_id: &str) -> String {
    [
        json!({"type":"message_start","message":{"id":response_id,"usage":{"input_tokens":10}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}),
        json!({"type":"message_stop"}),
    ].into_iter().map(|value| format!("data: {value}\n\n")).collect()
}

fn target(base: String, protocol: WireProtocol) -> ModelTarget {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base);
    target.wire_protocol = protocol;
    target.max_output_tokens = 256;
    if protocol == WireProtocol::AnthropicMessages {
        target.provider_id = "anthropic".into();
        target.model_id = "claude-cascade-test".into();
        target.reasoning_effort = None;
        target.service_tier = None;
        target.supports_deferred_tools = true;
    }
    target
}

fn request(primary: ModelTarget) -> ModelInvocationRequest {
    ModelInvocationRequest {
        research_mode: false,
        session_id: "cascade-session".into(),
        target: primary,
        static_system_blocks: vec![ContentBlock::Text {
            text: "Preserve the full session history.".into(),
            cache_control: None,
        }],
        tools: vec![ToolSchema {
            name: "lookup".into(),
            description: "Lookup a fact".into(),
            input_schema: json!({"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}),
            defer_loading: false,
            read_only: true,
        }],
        turns: vec![
            turn(
                "user-1",
                TurnRole::User,
                vec![ContentBlock::Text {
                    text: "original user question".into(),
                    cache_control: None,
                }],
            ),
            turn(
                "assistant-1",
                TurnRole::Assistant,
                vec![
                    ContentBlock::Thinking {
                        text: "preserved architectural reasoning".into(),
                        signature: Some("retained-signature".into()),
                    },
                    ContentBlock::Text {
                        text: "I will inspect the evidence.".into(),
                        cache_control: None,
                    },
                    ContentBlock::ToolUse {
                        id: "call-1".into(),
                        name: "lookup".into(),
                        args: json!({"q":"rust borrowing"}),
                    },
                ],
            ),
            turn(
                "tool-1",
                TurnRole::Tool,
                vec![ContentBlock::ToolResult {
                    tool_call_id: "call-1".into(),
                    tool_name: "lookup".into(),
                    content: "preserved lookup result".into(),
                    is_error: false,
                    cache_control: None,
                }],
            ),
        ],
        previous_response_id: Some("openai-prior".into()),
        store: false,
    }
}

fn turn(id: &str, role: TurnRole, blocks: Vec<ContentBlock>) -> ConversationTurn {
    ConversationTurn {
        id: id.into(),
        parent_id: None,
        role,
        blocks,
        created_at: Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

async fn drain(mut stream: DeltaStream) -> Vec<StreamDelta> {
    timeout(WAIT, async {
        let mut deltas = Vec::new();
        while let Some(delta) = stream.next().await {
            deltas.push(delta.expect("successful stream delta"));
        }
        deltas
    })
    .await
    .expect("stream drain timeout")
}

async fn invoke(router: &MultiProtocolRouter, req: ModelInvocationRequest) -> DeltaStream {
    timeout(WAIT, router.stream(req))
        .await
        .expect("provider initialization timeout")
        .expect("provider stream")
}

#[tokio::test]
async fn exhausted_primary_keys_cascade_to_anthropic_without_losing_history() {
    let (primary_listener, primary_base) = listener().await;
    let (fallback_listener, fallback_base) = listener().await;
    let primary = tokio::spawn(async move {
        let mut keys = Vec::new();
        for expected in ["first-primary-key", "second-primary-key"] {
            let mut socket = accept(&primary_listener).await;
            let (headers, body) = read_request(&mut socket).await;
            assert!(headers.starts_with("POST /v1/responses "));
            assert!(headers
                .to_ascii_lowercase()
                .contains(&format!("authorization: bearer {expected}")));
            assert_eq!(body["model"], "gpt-6.1-sol");
            assert!(body["input"]
                .to_string()
                .contains("preserved lookup result"));
            keys.push(expected);
            respond(
                &mut socket,
                "429 Too Many Requests",
                "Retry-After: 120\r\n",
                "",
            )
            .await;
        }
        keys
    });
    let fallback = tokio::spawn(async move {
        let mut socket = accept(&fallback_listener).await;
        let (headers, body) = read_request(&mut socket).await;
        assert!(headers.starts_with("POST /v1/messages "));
        assert!(headers
            .to_ascii_lowercase()
            .contains("x-api-key: fallback-key"));
        assert_eq!(body["model"], "claude-cascade-test");
        assert!(body.get("previous_response_id").is_none());
        let messages = body["messages"].as_array().expect("messages");
        let blocks: Vec<_> = messages
            .iter()
            .flat_map(|message| message["content"].as_array().expect("content blocks"))
            .collect();
        assert!(blocks
            .iter()
            .any(|block| block["type"] == "text" && block["text"] == "original user question"));
        assert!(blocks.iter().any(|block| block["type"] == "thinking"
            && block["thinking"] == "preserved architectural reasoning"
            && block["signature"] == "retained-signature"));
        assert!(blocks.iter().any(|block| block["type"] == "tool_use"
            && block["id"] == "call-1"
            && block["input"]["q"] == "rust borrowing"));
        assert!(blocks.iter().any(|block| block["type"] == "tool_result"
            && block["tool_use_id"] == "call-1"
            && block["content"] == "preserved lookup result"));
        respond(
            &mut socket,
            "200 OK",
            "",
            &anthropic_response("fallback answer", "anthropic-fallback"),
        )
        .await;
    });
    let vault = Arc::new(AuthVault::new());
    vault.register("openai", "first-primary-key");
    vault.register("openai", "second-primary-key");
    vault.register("anthropic", "fallback-key");
    let router = MultiProtocolRouter::with_vault(Arc::clone(&vault))
        .with_max_attempts(3)
        .with_fallback_chain(vec![target(fallback_base, WireProtocol::AnthropicMessages)]);
    let deltas = drain(
        invoke(
            &router,
            request(target(primary_base, WireProtocol::OpenaiResponses)),
        )
        .await,
    )
    .await;
    assert!(deltas.contains(&StreamDelta::TextDelta {
        delta: "fallback answer".into()
    }));
    assert!(deltas.iter().any(|delta| matches!(delta, StreamDelta::ResponseMeta { response_id: Some(id), .. } if id == "anthropic-fallback")));
    match vault.acquire("openai") {
        Err(AthenaError::RateLimited {
            retry_after_secs: Some(seconds),
            ..
        }) => assert!((115..=121).contains(&seconds)),
        _ => panic!("both 429 keys must remain quarantined"),
    }
    assert_eq!(
        vault
            .acquire("anthropic")
            .expect("fallback pool")
            .expect("fallback key")
            .secret(),
        "fallback-key"
    );
    assert_eq!(
        timeout(WAIT, primary)
            .await
            .expect("primary server timeout")
            .expect("primary server"),
        ["first-primary-key", "second-primary-key"]
    );
    timeout(WAIT, fallback)
        .await
        .expect("fallback server timeout")
        .expect("fallback server");
}

#[tokio::test]
async fn transport_failure_before_first_delta_cascades() {
    let (primary_listener, primary_base) = listener().await;
    let (fallback_listener, fallback_base) = listener().await;
    let primary = tokio::spawn(async move {
        let mut socket = accept(&primary_listener).await;
        let (headers, _) = read_request(&mut socket).await;
        assert!(headers.starts_with("POST /v1/responses "));
        truncate_response(
            &mut socket,
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"never delivered",
        )
        .await;
    });
    let fallback = tokio::spawn(async move {
        let mut socket = accept(&fallback_listener).await;
        let (headers, _) = read_request(&mut socket).await;
        assert!(headers.starts_with("POST /v1/messages "));
        respond(
            &mut socket,
            "200 OK",
            "",
            &anthropic_response("recovered before output", "recovered"),
        )
        .await;
    });
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_max_attempts(1)
        .with_fallback_chain(vec![target(fallback_base, WireProtocol::AnthropicMessages)]);
    let deltas = drain(
        invoke(
            &router,
            request(target(primary_base, WireProtocol::OpenaiResponses)),
        )
        .await,
    )
    .await;
    assert_eq!(
        deltas
            .iter()
            .filter_map(|delta| match delta {
                StreamDelta::TextDelta { delta } => Some(delta.as_str()),
                _ => None,
            })
            .collect::<String>(),
        "recovered before output"
    );
    timeout(WAIT, primary)
        .await
        .expect("primary server timeout")
        .expect("primary server");
    timeout(WAIT, fallback)
        .await
        .expect("fallback server timeout")
        .expect("fallback server");
}

#[tokio::test]
async fn transport_failure_after_delivered_text_never_replays_to_fallback() {
    let (primary_listener, primary_base) = listener().await;
    let (fallback_listener, fallback_base) = listener().await;
    let primary = tokio::spawn(async move {
        let mut socket = accept(&primary_listener).await;
        read_request(&mut socket).await;
        let text_event = format!(
            "data: {}\n\ndata: {{\"unfinished\":",
            json!({"type":"response.output_text.delta","item_id":"message-1","delta":"already delivered"})
        );
        truncate_response(&mut socket, &text_event).await;
        assert!(
            timeout(NO_REPLAY_WAIT, primary_listener.accept())
                .await
                .is_err(),
            "partially delivered response was retried"
        );
    });
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_max_attempts(2)
        .with_fallback_chain(vec![target(fallback_base, WireProtocol::AnthropicMessages)]);
    let mut stream = invoke(
        &router,
        request(target(primary_base, WireProtocol::OpenaiResponses)),
    )
    .await;
    assert_eq!(
        timeout(WAIT, stream.next())
            .await
            .expect("first delta timeout")
            .expect("first delta")
            .expect("first text"),
        StreamDelta::TextDelta {
            delta: "already delivered".into()
        }
    );
    assert!(timeout(WAIT, stream.next())
        .await
        .expect("transport error timeout")
        .expect("transport error")
        .is_err());
    assert!(timeout(WAIT, stream.next())
        .await
        .expect("EOF timeout")
        .is_none());
    assert!(
        timeout(NO_REPLAY_WAIT, fallback_listener.accept())
            .await
            .is_err(),
        "fallback received a replay after visible text"
    );
    timeout(WAIT, primary)
        .await
        .expect("primary server timeout")
        .expect("primary server");
}

#[tokio::test]
async fn phase_override_routes_plan_and_keeps_implement_on_primary() {
    let (primary_listener, primary_base) = listener().await;
    let (planner_listener, planner_base) = listener().await;
    let primary = tokio::spawn(async move {
        let mut socket = accept(&primary_listener).await;
        let (headers, body) = read_request(&mut socket).await;
        assert!(headers.starts_with("POST /v1/responses "));
        assert_eq!(body["model"], "gpt-6.1-sol");
        respond(
            &mut socket,
            "200 OK",
            "",
            &openai_response("implementation", "openai-implementation"),
        )
        .await;
    });
    let planner = tokio::spawn(async move {
        let mut socket = accept(&planner_listener).await;
        let (headers, body) = read_request(&mut socket).await;
        assert!(headers.starts_with("POST /v1/messages "));
        assert_eq!(body["model"], "claude-planner");
        respond(
            &mut socket,
            "200 OK",
            "",
            &anthropic_response("plan", "anthropic-plan"),
        )
        .await;
    });
    let mut planner_target = target(planner_base, WireProtocol::AnthropicMessages);
    planner_target.model_id = "claude-planner".into();
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_max_attempts(1)
        .with_phase_override(TaskPhase::Plan, planner_target);
    let req = request(target(primary_base, WireProtocol::OpenaiResponses));
    let planned = timeout(WAIT, router.stream_for_phase(req.clone(), TaskPhase::Plan))
        .await
        .expect("plan timeout")
        .expect("plan stream");
    let plan = drain(planned).await;
    assert!(plan.contains(&StreamDelta::TextDelta {
        delta: "plan".into()
    }));
    let implemented = timeout(WAIT, router.stream_for_phase(req, TaskPhase::Implement))
        .await
        .expect("implement timeout")
        .expect("implement stream");
    let implementation = drain(implemented).await;
    assert!(implementation.contains(&StreamDelta::TextDelta {
        delta: "implementation".into()
    }));
    timeout(WAIT, primary)
        .await
        .expect("primary server timeout")
        .expect("primary server");
    timeout(WAIT, planner)
        .await
        .expect("planner server timeout")
        .expect("planner server");
}

#[tokio::test]
async fn primary_request_after_successful_fallback_clears_foreign_response_id() {
    let (primary_listener, primary_base) = listener().await;
    let (fallback_listener, fallback_base) = listener().await;
    let primary = tokio::spawn(async move {
        let mut socket = accept(&primary_listener).await;
        let (_, first_body) = read_request(&mut socket).await;
        assert_eq!(first_body["previous_response_id"], "openai-prior");
        respond(&mut socket, "503 Service Unavailable", "", "").await;
        let mut socket = accept(&primary_listener).await;
        let (headers, resumed_body) = read_request(&mut socket).await;
        assert!(headers.starts_with("POST /v1/responses "));
        assert!(
            resumed_body.get("previous_response_id").is_none(),
            "foreign response id leaked to OpenAI: {resumed_body}"
        );
        respond(
            &mut socket,
            "200 OK",
            "",
            &openai_response("primary resumed", "openai-resumed"),
        )
        .await;
    });
    let fallback = tokio::spawn(async move {
        let mut socket = accept(&fallback_listener).await;
        let (headers, _) = read_request(&mut socket).await;
        assert!(headers.starts_with("POST /v1/messages "));
        respond(
            &mut socket,
            "200 OK",
            "",
            &anthropic_response("fallback answered", "foreign-anthropic-id"),
        )
        .await;
    });
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_max_attempts(1)
        .with_fallback_chain(vec![target(fallback_base, WireProtocol::AnthropicMessages)]);
    let mut req = request(target(primary_base, WireProtocol::OpenaiResponses));
    // Stateful mode makes this assertion meaningful: store:false strips IDs
    // regardless of which provider produced them.
    req.store = true;
    let fallback_deltas = drain(invoke(&router, req.clone()).await).await;
    let foreign_id = fallback_deltas
        .iter()
        .find_map(|delta| match delta {
            StreamDelta::ResponseMeta {
                response_id: Some(id),
                ..
            } => Some(id.clone()),
            _ => None,
        })
        .expect("fallback response id");
    assert_eq!(foreign_id, "foreign-anthropic-id");
    req.previous_response_id = Some(foreign_id);
    let resumed = drain(invoke(&router, req).await).await;
    assert!(resumed.contains(&StreamDelta::TextDelta {
        delta: "primary resumed".into()
    }));
    timeout(WAIT, primary)
        .await
        .expect("primary server timeout")
        .expect("primary server");
    timeout(WAIT, fallback)
        .await
        .expect("fallback server timeout")
        .expect("fallback server");
}
