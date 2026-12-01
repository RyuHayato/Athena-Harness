//! Router-level circuit-breaker coverage: a tripped target must cost zero
//! timeout delay on the fallback cascade, and the `Closed -> Open ->
//! HalfOpen -> Closed` lifecycle must run end-to-end over local HTTP.

use std::{sync::Arc, time::Duration};

use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, DeltaStream, ModelInvocationRequest, ModelTarget,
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
        research_mode: false,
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
        respond(
            &mut socket,
            "200 OK",
            &openai_sse("probe recovered", "openai-probe"),
        )
        .await;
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
            timeout(ZERO_WAIT, fallback_listener.accept())
                .await
                .is_err(),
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
    let text =
        drain(invoke(&router, request("s3", primary_target(primary_base.clone()))).await).await;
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

    timeout(WAIT, primary)
        .await
        .expect("primary server timeout")
        .expect("primary server");
    timeout(WAIT, fallback)
        .await
        .expect("fallback server timeout")
        .expect("fallback server");

    // Router-facing observability lists every touched target, sorted.
    let snapshots = router.health_snapshots();
    let keys: Vec<_> = snapshots
        .iter()
        .map(|snapshot| (snapshot.provider_id.as_str(), snapshot.model_id.as_str()))
        .collect();
    assert_eq!(
        keys,
        vec![
            ("anthropic", "claude-health-test"),
            ("openai", "gpt-6.1-sol")
        ]
    );
}

async fn expect_status(router: &MultiProtocolRouter, req: ModelInvocationRequest, expected: u16) {
    match timeout(WAIT, router.stream(req))
        .await
        .expect("router deadline")
    {
        Err(AthenaError::Provider { status, .. }) => assert_eq!(status, Some(expected)),
        Err(other) => panic!("unexpected provider error: {other}"),
        Ok(_) => panic!("expected HTTP {expected}, got a stream"),
    }
}

fn assert_bearer(request: &str, expected: &str) {
    let credentials: Vec<_> = request
        .lines()
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.split_once(':'))
        .filter(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .map(|(_, value)| value.trim())
        .collect();
    assert_eq!(credentials, [format!("Bearer {expected}")]);
}

// Seed a reproducible immediately eligible half-open probe via the public
// matrix interface. All admissions and recovery outcomes go through the router.
fn tripped_router(vault: Arc<AuthVault>, target: &ModelTarget) -> MultiProtocolRouter {
    let matrix = Arc::new(HealthMatrix::with_policy(HealthPolicy {
        trip_threshold: 1,
        open_duration_ms: 0,
        rolling_window: 8,
    }));
    matrix.record_failure(
        &(target.provider_id.clone(), target.model_id.clone()),
        &AthenaError::Provider {
            provider: target.provider_id.clone(),
            status: Some(503),
            retry_after_secs: None,
            message: "test outage".into(),
        },
    );
    MultiProtocolRouter::with_vault(vault).with_health_matrix(matrix)
}

#[tokio::test]
async fn cancelling_half_open_request_before_response_releases_probe() {
    let (listener, base) = listener().await;
    let target = primary_target(base);
    let vault = Arc::new(AuthVault::new());
    vault.register(target.provider_id.as_str(), "test-key");
    let router = Arc::new(tripped_router(vault, &target).with_max_attempts(1));
    let pending = {
        let router = router.clone();
        let req = request("blocked-probe", target.clone());
        tokio::spawn(async move { router.stream(req).await.is_ok() })
    };
    let mut stalled = accept(&listener).await;
    read_request(&mut stalled).await; // no response headers, hence no outcome
    assert_eq!(router.health_snapshots()[0].circuit, CircuitState::HalfOpen);
    expect_status(&router, request("concurrent", target.clone()), 503).await;
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    drop(stalled);
    let snapshot = &router.health_snapshots()[0];
    assert_eq!(snapshot.circuit, CircuitState::HalfOpen);
    assert_eq!(snapshot.total_requests, 1);

    let server = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        read_request(&mut socket).await;
        respond(&mut socket, "200 OK", &openai_sse("recovered", "r")).await;
    });
    assert_eq!(
        drain(invoke(&router, request("replacement", target)).await).await,
        "recovered"
    );
    server.await.unwrap();
    let recovered = &router.health_snapshots()[0];
    assert_eq!(recovered.circuit, CircuitState::Closed);
    assert_eq!(
        (recovered.failed_requests, recovered.successful_requests),
        (1, 1)
    );
}

#[tokio::test]
async fn unauthorized_half_open_request_releases_probe_for_a_fresh_key() {
    let (listener, base) = listener().await;
    let target = primary_target(base);
    let vault = Arc::new(AuthVault::new());
    vault.register(&target.provider_id, "retired");
    let router = tripped_router(vault, &target).with_max_attempts(1);
    let server = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        assert_bearer(&read_request(&mut socket).await, "retired");
        respond(&mut socket, "401 Unauthorized", "").await;
        let mut socket = accept(&listener).await;
        assert_bearer(&read_request(&mut socket).await, "replacement");
        respond(&mut socket, "200 OK", &openai_sse("ok", "r")).await;
    });
    expect_status(&router, request("unauthorized", target.clone()), 401).await;
    let snapshot = &router.health_snapshots()[0];
    assert_eq!(snapshot.circuit, CircuitState::HalfOpen);
    assert_eq!((snapshot.failed_requests, snapshot.total_requests), (1, 1));
    assert!(matches!(
        router.vault().acquire(&target.provider_id),
        Err(AthenaError::Auth { .. })
    ));
    router.vault().register(&target.provider_id, "replacement");
    assert_eq!(
        drain(invoke(&router, request("reauthorized", target)).await).await,
        "ok"
    );
    server.await.unwrap();
    let recovered = &router.health_snapshots()[0];
    assert_eq!(recovered.circuit, CircuitState::Closed);
    assert_eq!(recovered.consecutive_failures, 0);
}

#[tokio::test]
async fn half_open_probe_rotates_four_rate_limited_keys_and_only_trips_on_exhaustion() {
    let (listener, base) = listener().await;
    let target = primary_target(base);
    let vault = Arc::new(AuthVault::new());
    for k in 1..=5 {
        vault.register(&target.provider_id, format!("key{k}"));
    }
    let router = tripped_router(vault, &target).with_max_attempts(5);
    let server = tokio::spawn(async move {
        for k in 1..=5 {
            let mut socket = accept(&listener).await;
            let req = read_request(&mut socket).await;
            assert_bearer(&req, &format!("key{k}"));
            if k == 5 {
                respond(&mut socket, "200 OK", &openai_sse("key5", "r")).await;
                break;
            }
            // Exercise both HTTP-level and first-frame SSE 429s; neither kind
            // of per-key failure is a target outage while another key remains.
            if k == 3 {
                let body = format!(
                    "data: {}\n\n",
                    json!({"type":"error", "error":{"code":"rate_limit_exceeded"}})
                );
                respond(&mut socket, "200 OK", &body).await;
            } else {
                respond(&mut socket, "429 Too Many Requests", "").await;
            }
        }
        // On the next invocation only the fifth key remains eligible. If it
        // too sees a 429, this time it *is* a target-level failure.
        let mut socket = accept(&listener).await;
        assert_bearer(&read_request(&mut socket).await, "key5");
        respond(&mut socket, "429 Too Many Requests", "").await;
    });
    assert_eq!(
        drain(invoke(&router, request("rotate", target.clone())).await).await,
        "key5"
    );
    let rotated = &router.health_snapshots()[0];
    assert_eq!(rotated.circuit, CircuitState::Closed);
    assert_eq!(
        (rotated.failed_requests, rotated.successful_requests),
        (1, 1)
    );
    expect_status(&router, request("exhausted", target), 429).await;
    server.await.unwrap();
    let exhausted = &router.health_snapshots()[0];
    assert!(matches!(exhausted.circuit, CircuitState::Open { .. }));
    assert_eq!(
        (exhausted.failed_requests, exhausted.total_requests),
        (2, 3)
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
    let text = drain(invoke(&router, request("retry", primary_target(primary_base))).await).await;
    assert_eq!(text, "cascade saved");
    assert!(matches!(
        router
            .health_snapshots()
            .iter()
            .find(|s| s.provider_id == "openai")
            .unwrap()
            .circuit,
        CircuitState::Open { .. }
    ));
    timeout(WAIT, primary)
        .await
        .expect("primary server timeout")
        .expect("primary server");
    timeout(WAIT, fallback)
        .await
        .expect("fallback server timeout")
        .expect("fallback server");
}
