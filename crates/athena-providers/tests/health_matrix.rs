//! Router-level circuit-breaker coverage: a tripped target must cost zero
//! timeout delay on the fallback cascade, and the `Closed -> Open ->
//! HalfOpen -> Closed` lifecycle must run end-to-end over local HTTP.

use std::{sync::Arc, time::Duration};

use athena_contract::{
    ContentBlock, ConversationTurn, DeltaStream, ModelInvocationRequest, ModelTarget,
    ProviderAdapter, StreamDelta, TurnRole, WireProtocol,
};
use athena_providers::{
    health::HealthPolicy, vault::AuthVault, CircuitState, HealthMatrix, MultiProtocolRouter,
};
use chrono::Utc;
use futures::StreamExt;
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(5);
const ZERO_WAIT: Duration = Duration::from_millis(250);
const REOPEN: Duration = Duration::from_millis(150);

async fn listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
    let base = format!("http://{}", listener.local_addr().expect("listener address"));
    (listener, base)
}

async fn accept(listener: &TcpListener) -> TcpStream {
    timeout(WAIT, listener.accept())
        .await
        .expect("HTTP accept timeout")
        .expect("accept HTTP connection")
        .0
}

async fn read_request(socket: &mut TcpStream) -> String {
    timeout(WAIT, async {
        let mut raw = Vec::new();
        let mut buffer = [0u8; 2048];
        loop {
            let count = socket.read(&mut buffer).await.expect("read HTTP request");
            assert_ne!(count, 0, "HTTP request ended early");
            raw.extend_from_slice(&buffer[..count]);
            if raw.windows(4).any(|window| window == b"\r\n\r\n") {
                // Requests in this suite are tiny; one read round is enough
                // because Content-Length bodies fit the initial buffer.
                let headers = String::from_utf8_lossy(&raw).to_string();
                let length: usize = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().expect("content length"))
                    })
                    .unwrap_or(0);
                let header_end = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                while raw.len() < header_end + length {
                    let count = socket.read(&mut buffer).await.expect("read HTTP body");
                    assert_ne!(count, 0, "HTTP body ended early");
                    raw.extend_from_slice(&buffer[..count]);
                }
                return String::from_utf8(raw).expect("UTF-8 request");
            }
        }
    })
    .await
    .expect("HTTP request read timeout")
}

async fn respond(socket: &mut TcpStream, status: &str, body: &str) {
    timeout(WAIT, async {
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        socket.write_all(head.as_bytes()).await.expect("response headers");
        socket.write_all(body.as_bytes()).await.expect("response body");
        socket.shutdown().await.expect("close response");
    })
    .await
    .expect("HTTP response write timeout");
}

fn openai_sse(text: &str, response_id: &str) -> String {
    format!(
        "data: {}\n\ndata: {}\n\n",
        json!({"type":"response.output_text.delta","output_index":0,"item_id":"message-1","delta":text}),
        json!({"type":"response.completed","response":{"id":response_id,"status":"completed","output":[]}})
    )
}

fn anthropic_sse(text: &str) -> String {
    [
        json!({"type":"message_start","message":{"id":"m","usage":{"input_tokens":10}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}),
        json!({"type":"message_stop"}),
    ]
    .into_iter()
    .map(|value| format!("data: {value}\n\n"))
    .collect()
}

fn primary_target(base: String) -> ModelTarget {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base);
    target.max_output_tokens = 256;
    target
}

fn fallback_target(base: String) -> ModelTarget {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.provider_id = "anthropic".into();
    target.model_id = "claude-health-test".into();
    target.wire_protocol = WireProtocol::AnthropicMessages;
    target.base_url = Some(base);
    target.reasoning_effort = None;
    target.service_tier = None;
    target.supports_deferred_tools = true;
    target.max_output_tokens = 256;
    target
}

fn request(session: &str, primary: ModelTarget) -> ModelInvocationRequest {
    ModelInvocationRequest {
        session_id: session.into(),
        target: primary,
        static_system_blocks: vec![],
        tools: vec![],
        turns: vec![ConversationTurn {
            id: "history".into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: "keep this history".into(),
                cache_control: None,
            }],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }],
        previous_response_id: None,
        store: false,
    }
}

async fn drain(mut stream: DeltaStream) -> String {
    timeout(WAIT, async {
        let mut text = String::new();
        while let Some(delta) = stream.next().await {
            if let StreamDelta::TextDelta { delta } = delta.expect("stream delta") {
                text.push_str(&delta);
            }
        }
        text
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
async fn open_circuit_skips_the_primary_with_zero_delay_and_recovers_via_probe() {
    let (primary_listener, primary_base) = listener().await;
    let (fallback_listener, fallback_base) = listener().await;
    let primary = tokio::spawn(async move {
        // Requests 1 and 2 fail; the third connection is the HalfOpen probe.
        for _ in 0..2 {
            let mut socket = accept(&primary_listener).await;
            let request = read_request(&mut socket).await;
            assert!(request.starts_with("POST /v1/responses "));
            respond(&mut socket, "503 Service Unavailable", "{}").await;
        }
        let mut socket = accept(&primary_listener).await;
        let request = read_request(&mut socket).await;
        assert!(request.starts_with("POST /v1/responses "));
        respond(&mut socket, "200 OK", &openai_sse("probe recovered", "openai-probe")).await;
    });
    let fallback = tokio::spawn(async move {
        // Requests 1, 2, and 3 land here; the probe request must not.
        for index in 0..3 {
            let mut socket = accept(&fallback_listener).await;
            let request = read_request(&mut socket).await;
            assert!(request.starts_with("POST /v1/messages "));
            assert!(request.contains("keep this history"));
            respond(
                &mut socket,
                "200 OK",
                &anthropic_sse(&format!("fallback {index}")),
            )
            .await;
        }
        assert!(
            timeout(ZERO_WAIT, fallback_listener.accept()).await.is_err(),
            "the HalfOpen probe must not be diverted to the fallback"
        );
    });

    let matrix = Arc::new(HealthMatrix::with_policy(HealthPolicy {
        trip_threshold: 2,
        open_duration_ms: REOPEN.as_millis() as u64,
        rolling_window: 16,
    }));
    let primary_key = ("openai".to_owned(), "gpt-6.1-sol".to_owned());
    let fallback_key = ("anthropic".to_owned(), "claude-health-test".to_owned());
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_health_matrix(matrix.clone())
        .with_fallback_chain(vec![fallback_target(fallback_base)])
        .with_max_attempts(1);

    // Requests 1 and 2: primary fails twice, cascade answers each time.
    for index in 0..2 {
        let text = drain(
            invoke(
                &router,
                request(&format!("s{index}"), primary_target(primary_base.clone())),
            )
            .await,
        )
        .await;
        assert_eq!(text, format!("fallback {index}"));
    }
    let primary_health = matrix.snapshot_for(&primary_key).unwrap();
    assert!(matches!(primary_health.circuit, CircuitState::Open { .. }));
    assert_eq!(primary_health.consecutive_failures, 2);
    assert_eq!(primary_health.failed_requests, 2);
    assert!(primary_health.error_rate == 1.0);
    assert_eq!(
        matrix.snapshot_for(&fallback_key).unwrap().circuit,
        CircuitState::Closed
    );

    // Request 3: the open circuit is skipped with zero wasted timeout delay.
    let started = std::time::Instant::now();
    let text = drain(
        invoke(&router, request("s3", primary_target(primary_base.clone()))).await,
    )
    .await;
    assert_eq!(text, "fallback 2");
    assert!(
        started.elapsed() < ZERO_WAIT,
        "open-circuit skip must be immediate, took {:?}",
        started.elapsed()
    );
    // Still Open: no probe was consumed by the denied request.
    assert!(matches!(
        matrix.snapshot_for(&primary_key).unwrap().circuit,
        CircuitState::Open { .. }
    ));

    // Request 4 after the reopen deadline: exactly one HalfOpen probe reaches
    // the primary and its success closes the circuit again.
    tokio::time::sleep(REOPEN + Duration::from_millis(60)).await;
    let text = drain(invoke(&router, request("s4", primary_target(primary_base))).await).await;
    assert_eq!(text, "probe recovered");
    let recovered = matrix.snapshot_for(&primary_key).unwrap();
    assert_eq!(recovered.circuit, CircuitState::Closed);
    assert_eq!(recovered.consecutive_failures, 0);
    assert_eq!(recovered.successful_requests, 1);
    assert!(recovered.rolling_ttft_ms.is_some());

    // The fallback served exactly the three non-probe requests.
    let fallback_health = matrix.snapshot_for(&fallback_key).unwrap();
    assert_eq!(fallback_health.successful_requests, 3);
    assert!(fallback_health.streaming_deltas_per_sec.is_some());
    assert!(fallback_health.rolling_ttft_ms.is_some());

    timeout(WAIT, primary).await.expect("primary server timeout").expect("primary server");
    timeout(WAIT, fallback).await.expect("fallback server timeout").expect("fallback server");

    // Router-facing observability lists every touched target, sorted.
    let snapshots = router.health_snapshots();
    let keys: Vec<_> = snapshots
        .iter()
        .map(|snapshot| (snapshot.provider_id.as_str(), snapshot.model_id.as_str()))
        .collect();
    assert_eq!(
        keys,
        vec![("anthropic", "claude-health-test"), ("openai", "gpt-6.1-sol")]
    );
}

#[tokio::test]
async fn tripped_circuit_never_burns_internal_retries_against_an_open_target() {
    let (primary_listener, primary_base) = listener().await;
    let (fallback_listener, fallback_base) = listener().await;
    let primary = tokio::spawn(async move {
        // A single connection proves the internal retry loop aborted at the
        // breaker instead of exhausting max_attempts against a dead target.
        let mut socket = accept(&primary_listener).await;
        read_request(&mut socket).await;
        respond(&mut socket, "503 Service Unavailable", "{}").await;
        assert!(timeout(ZERO_WAIT, primary_listener.accept()).await.is_err());
    });
    let fallback = tokio::spawn(async move {
        let mut socket = accept(&fallback_listener).await;
        read_request(&mut socket).await;
        respond(&mut socket, "200 OK", &anthropic_sse("cascade saved")).await;
    });
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_health_policy(HealthPolicy {
            trip_threshold: 1,
            open_duration_ms: 60_000,
            rolling_window: 8,
        })
        .with_fallback_chain(vec![fallback_target(fallback_base)])
        // Without the breaker this would retry the 503 five times.
        .with_max_attempts(5);
    let text = drain(
        invoke(&router, request("retry", primary_target(primary_base))).await,
    )
    .await;
    assert_eq!(text, "cascade saved");
    assert!(matches!(
        router.health_snapshots()
            .iter()
            .find(|s| s.provider_id == "openai")
            .unwrap()
            .circuit,
        CircuitState::Open { .. }
    ));
    timeout(WAIT, primary).await.expect("primary server timeout").expect("primary server");
    timeout(WAIT, fallback).await.expect("fallback server timeout").expect("fallback server");
}
