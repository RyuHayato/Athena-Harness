use athena_contract::{
    ContentBlock, ConversationTurn, ModelInvocationRequest, ModelTarget, ProviderAdapter,
    StreamDelta, TurnRole,
};
use athena_providers::{
    openai_responses::OpenaiResponsesAdapter, vault::AuthVault, MultiProtocolRouter,
};
use chrono::Utc;
use futures::StreamExt;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

async fn read_request(socket: &mut TcpStream) -> (String, Value) {
    let mut raw = Vec::new();
    let mut chunk = [0u8; 2048];
    let header_end = loop {
        let n = socket.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0, "missing HTTP request");
        raw.extend_from_slice(&chunk[..n]);
        if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
    };
    let header = String::from_utf8(raw[..header_end].to_vec()).unwrap();
    let size: usize = header
        .lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .map(str::trim)
                .map(str::to_owned)
        })
        .unwrap()
        .parse()
        .unwrap();
    while raw.len() < header_end + size {
        let n = socket.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0);
        raw.extend_from_slice(&chunk[..n]);
    }
    (
        header,
        serde_json::from_slice(&raw[header_end..header_end + size]).unwrap(),
    )
}
async fn respond(socket: &mut TcpStream, status: &str, headers: &str, body: &str, split: usize) {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    for chunk in body.as_bytes().chunks(split.max(1)) {
        socket.write_all(chunk).await.unwrap();
        tokio::task::yield_now().await;
    }
    socket.shutdown().await.unwrap();
}
fn request(base: String) -> ModelInvocationRequest {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base);
    ModelInvocationRequest {
        research_mode: false,
        session_id: "session".into(),
        target,
        static_system_blocks: vec![],
        tools: vec![],
        turns: vec![],
        previous_response_id: None,
        store: false,
    }
}
fn completion() -> String {
    format!(
        "data: {}\n\n",
        json!({"type":"response.completed","response":{"id":"resp","status":"completed","usage":{"input_tokens":100,"output_tokens":20,"input_tokens_details":{"cached_tokens":80}},"output":[]}})
    )
}

#[tokio::test]
async fn responses_sse_byte_chunks_and_key_failover() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        let (header, body) = read_request(&mut first).await;
        assert!(header
            .to_ascii_lowercase()
            .contains("authorization: bearer first"));
        assert_eq!(body["store"], false);
        respond(
            &mut first,
            "429 Too Many Requests",
            "Retry-After: 120\r\n",
            "",
            1,
        )
        .await;
        let (mut second, _) = listener.accept().await.unwrap();
        let (header, body) = read_request(&mut second).await;
        assert!(header
            .to_ascii_lowercase()
            .contains("authorization: bearer second"));
        assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
        let text = format!(
            "data: {}\r\n\r\ndata: {}\n\n{}",
            json!({"type":"response.output_text.delta","delta":"雪🦀"}),
            json!({"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"opaque=="}}),
            completion()
        );
        respond(
            &mut second,
            "200 OK",
            "Content-Type: text/event-stream\r\n",
            &text,
            1,
        )
        .await;
    });
    let vault = Arc::new(AuthVault::new());
    vault.register("openai", "first");
    vault.register("openai", "second");
    let router = MultiProtocolRouter::with_vault(vault.clone());
    let mut stream = router.stream(request(base)).await.unwrap();
    let mut deltas = vec![];
    while let Some(delta) = stream.next().await {
        deltas.push(delta.unwrap());
    }
    assert!(deltas.contains(&StreamDelta::TextDelta {
        delta: "雪🦀".into()
    }));
    assert!(deltas.contains(&StreamDelta::EncryptedReasoning {
        encrypted_content: "opaque==".into()
    }));
    assert_eq!(vault.acquire("openai").unwrap().unwrap().secret(), "second");
    server.await.unwrap();
}

#[tokio::test]
async fn automatically_compacts_at_sixty_unique_turns_once() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (header, body) = read_request(&mut socket).await;
        assert!(header.starts_with("POST /v1/responses/compact "));
        assert!(body.get("stream").is_none());
        assert_eq!(body["input"].as_array().unwrap().len(), 51); // pinned + recent eight retained
        respond(&mut socket,"200 OK","Content-Type: application/json\r\n",&json!({"output":[{"type":"compaction","encrypted_content":"compact=="}],"usage":{"input_tokens":500,"output_tokens":50}}).to_string(),3).await;
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (header, body) = read_request(&mut socket).await;
            assert!(header.starts_with("POST /v1/responses "));
            let input = body["input"].as_array().unwrap();
            assert_eq!(input.len(), 10);
            assert!(input.iter().any(
                |item| item["type"] == "compaction" && item["encrypted_content"] == "compact=="
            ));
            assert!(input
                .iter()
                .any(|item| item["content"][0]["text"] == "turn0"));
            respond(
                &mut socket,
                "200 OK",
                "Content-Type: text/event-stream\r\n",
                &completion(),
                9,
            )
            .await;
        }
    });
    let mut req = request(base);
    req.turns = (0..60)
        .map(|n| ConversationTurn {
            id: format!("t{n}"),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: format!("turn{n}"),
                cache_control: None,
            }],
            created_at: Utc::now(),
            pinned: n == 0,
            folded_into_turn_id: None,
        })
        .collect();
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()));
    assert_eq!(router.compaction_interval(), 60);
    for _ in 0..2 {
        let mut stream = router.stream(req.clone()).await.unwrap();
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
    }
    server.await.unwrap();
}

#[tokio::test]
async fn interrupted_stream_surfaces_error_instead_of_silent_success() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request(&mut socket).await;
        respond(
            &mut socket,
            "200 OK",
            "Content-Type: text/event-stream\r\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n",
            2,
        )
        .await;
    });
    let mut stream = OpenaiResponsesAdapter::default()
        .stream_with_key(request(base), None)
        .await
        .unwrap();
    assert!(matches!(
        stream.next().await.unwrap().unwrap(),
        StreamDelta::TextDelta { .. }
    ));
    assert!(stream.next().await.unwrap().is_err());
    assert!(stream.next().await.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn native_compaction_endpoint_preserves_full_output_array() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let output = json!([{"type":"reasoning","encrypted_content":"carry=="},{"type":"compaction","encrypted_content":"compact=="}]);
    let expected = output.clone();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (header, _) = read_request(&mut socket).await;
        assert!(header.starts_with("POST /v1/responses/compact "));
        respond(
            &mut socket,
            "200 OK",
            "Content-Type: application/json\r\n",
            &json!({"output":output}).to_string(),
            1,
        )
        .await;
    });
    let result = OpenaiResponsesAdapter::default()
        .compact_with_key(request(base), None)
        .await
        .unwrap();
    match result.compacted_block {
        ContentBlock::Compaction { payload, .. } => {
            assert_eq!(serde_json::from_str::<Value>(&payload).unwrap(), expected)
        }
        _ => panic!("missing compaction"),
    }
    server.await.unwrap();
}

#[tokio::test]
async fn transient_server_error_retries_a_single_key_pool() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for status in ["503 Service Unavailable", "200 OK"] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (header, _) = read_request(&mut socket).await;
            assert!(header
                .to_ascii_lowercase()
                .contains("authorization: bearer only"));
            respond(
                &mut socket,
                status,
                "Content-Type: text/event-stream\r\n",
                if status.starts_with("200") {
                    completion()
                } else {
                    String::new()
                }
                .as_str(),
                10,
            )
            .await;
        }
    });
    let vault = Arc::new(AuthVault::new());
    vault.register("openai", "only");
    let router = MultiProtocolRouter::with_vault(vault);
    let mut stream = router.stream(request(base)).await.unwrap();
    while let Some(delta) = stream.next().await {
        delta.unwrap();
    }
    server.await.unwrap();
}

#[tokio::test]
async fn auth_failure_disables_key_and_fails_over() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for (key, status) in [("bad", "401 Unauthorized"), ("good", "200 OK")] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (header, _) = read_request(&mut socket).await;
            assert!(header
                .to_ascii_lowercase()
                .contains(&format!("authorization: bearer {key}")));
            respond(
                &mut socket,
                status,
                "Content-Type: text/event-stream\r\n",
                if key == "good" {
                    completion()
                } else {
                    String::new()
                }
                .as_str(),
                10,
            )
            .await;
        }
    });
    let vault = Arc::new(AuthVault::new());
    vault.register("openai", "bad");
    vault.register("openai", "good");
    let router = MultiProtocolRouter::with_vault(vault.clone());
    let mut stream = router.stream(request(base)).await.unwrap();
    while let Some(delta) = stream.next().await {
        delta.unwrap();
    }
    for _ in 0..3 {
        assert_eq!(vault.acquire("openai").unwrap().unwrap().secret(), "good");
    }
    server.await.unwrap();
}

#[tokio::test]
async fn repeated_sixty_turn_compactions_recover_readable_history_on_provider_switch() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for boundary in 1..=2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (header, body) = read_request(&mut socket).await;
            assert!(header.starts_with("POST /v1/responses/compact "));
            if boundary == 2 {
                assert!(body["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["encrypted_content"] == "seal1"));
            }
            respond(&mut socket,"200 OK","Content-Type: application/json\r\n",&json!({"output":[{"type":"compaction","encrypted_content":format!("seal{boundary}")}]}).to_string(),7).await;
            let (mut socket, _) = listener.accept().await.unwrap();
            let (_, body) = read_request(&mut socket).await;
            assert_eq!(body["input"].as_array().unwrap().len(), 9);
            respond(
                &mut socket,
                "200 OK",
                "Content-Type: text/event-stream\r\n",
                &completion(),
                8,
            )
            .await;
        }
        let (mut socket, _) = listener.accept().await.unwrap();
        let (header, body) = read_request(&mut socket).await;
        assert!(header.starts_with("POST /v1/chat/completions "));
        let text = serde_json::to_string(&body["messages"]).unwrap();
        for i in 0..120 {
            assert!(
                text.contains(&format!("readable-turn-{i}-end")),
                "missing turn {i}"
            );
        }
        assert!(text.contains("seal1"));
        assert!(text.contains("seal2"));
        let finish = format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"id":"custom","choices":[{"delta":{},"finish_reason":"stop"}]})
        );
        respond(
            &mut socket,
            "200 OK",
            "Content-Type: text/event-stream\r\n",
            &finish,
            3,
        )
        .await;
    });
    let mut req = request(base);
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()));
    for n in [60, 120] {
        req.turns = (0..n)
            .map(|i| ConversationTurn {
                id: format!("turn-{i}"),
                parent_id: None,
                role: TurnRole::User,
                blocks: vec![ContentBlock::Text {
                    text: format!("readable-turn-{i}-end"),
                    cache_control: None,
                }],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            })
            .collect();
        let mut stream = router.stream(req.clone()).await.unwrap();
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
    }
    req.target.wire_protocol = athena_contract::WireProtocol::OpenaiChatCompletions;
    req.target.provider_id = "local".into();
    req.target.model_id = "custom".into();
    let mut stream = router.stream(req).await.unwrap();
    while let Some(delta) = stream.next().await {
        delta.unwrap();
    }
    server.await.unwrap();
}
