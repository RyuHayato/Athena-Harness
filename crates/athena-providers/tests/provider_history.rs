//! Captured loopback requests from production routing, compaction and restore.
#[path = "fixtures/history.rs"]
mod fixture;

use athena_contract::{
    AthenaError, DeltaStream, ModelInvocationRequest, ProviderAdapter, TurnRole, WireProtocol,
};
use athena_providers::{vault::AuthVault, MultiProtocolRouter};
use futures::StreamExt;
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(10);

async fn read(socket: &mut TcpStream) -> (String, Value) {
    timeout(WAIT, async {
        let mut bytes = Vec::new();
        let mut buffer = [0; 4096];
        let (end, length) = loop {
            let count = socket.read(&mut buffer).await.unwrap();
            assert_ne!(count, 0);
            bytes.extend_from_slice(&buffer[..count]);
            assert!(bytes.len() < 1024 * 1024);
            if let Some(end) = bytes.windows(4).position(|b| b == b"\r\n\r\n") {
                let headers = std::str::from_utf8(&bytes[..end]).unwrap();
                let length: usize = headers
                    .lines()
                    .find_map(|line| {
                        line.split_once(':')
                            .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                            .map(|(_, length)| length.trim().parse().unwrap())
                    })
                    .unwrap();
                break (end + 4, length);
            }
        };
        while bytes.len() < end + length {
            let count = socket.read(&mut buffer).await.unwrap();
            assert_ne!(count, 0);
            bytes.extend_from_slice(&buffer[..count]);
        }
        (
            String::from_utf8(bytes[..end].to_vec()).unwrap(),
            serde_json::from_slice(&bytes[end..end + length]).unwrap(),
        )
    })
    .await
    .expect("request timeout")
}

async fn respond(socket: &mut TcpStream, status: u16, body: &str) {
    let head = format!("HTTP/1.1 {status} Fixture\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

fn response(wire: WireProtocol) -> String {
    match wire {
        WireProtocol::OpenaiResponses => format!(
            "data: {}\n\n",
            json!({"type":"response.completed","response":{"id":"fixture-response","status":"completed","output":[]}})
        ),
        WireProtocol::AnthropicMessages => "data: {\"type\":\"message_stop\"}\n\n".into(),
        WireProtocol::OpenaiChatCompletions => format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"id":"fixture-response","choices":[{"delta":{},"finish_reason":"stop"}]})
        ),
        _ => unreachable!(),
    }
}

fn compaction_response(wire: WireProtocol) -> String {
    match wire {
        WireProtocol::OpenaiResponses => json!({"output":[{"type":"compaction","encrypted_content":fixture::SEAL}]}).to_string(),
        WireProtocol::AnthropicMessages => json!({"content":[{"type":"compaction","content":fixture::SUMMARY,"signature":fixture::SIGNATURE}]}).to_string(),
        WireProtocol::OpenaiChatCompletions => format!("data: {}\n\ndata: {}\n\ndata: [DONE]\n\n", json!({"choices":[{"delta":{"content":fixture::SUMMARY},"finish_reason":null}]}), json!({"choices":[{"delta":{},"finish_reason":"stop"}]})),
        _ => unreachable!(),
    }
}

async fn drain(stream: DeltaStream) {
    timeout(WAIT, async {
        let mut stream = stream;
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
    })
    .await
    .expect("stream timeout");
}

async fn invoke(
    router: &MultiProtocolRouter,
    request: ModelInvocationRequest,
) -> Result<DeltaStream, AthenaError> {
    timeout(WAIT, router.stream(request))
        .await
        .expect("dispatch timeout")
}

fn history(wire: WireProtocol, body: &Value) -> &Value {
    match wire {
        WireProtocol::OpenaiResponses => &body["input"],
        _ => &body["messages"],
    }
}

/// Check native grammar by call ID, not by substring presence in portable text.
fn assert_pairs(wire: WireProtocol, body: &Value, prefixes: &[&str]) {
    let mut calls = BTreeMap::new();
    let mut results = BTreeMap::new();
    match wire {
        WireProtocol::OpenaiResponses => {
            for block in body["input"].as_array().unwrap() {
                let target = match block["type"].as_str() {
                    Some("function_call") => &mut calls,
                    Some("function_call_output") => &mut results,
                    _ => continue,
                };
                *target
                    .entry(block["call_id"].as_str().unwrap().to_owned())
                    .or_insert(0) += 1;
            }
        }
        WireProtocol::AnthropicMessages => {
            for message in body["messages"].as_array().unwrap() {
                for block in message["content"].as_array().unwrap() {
                    if block["type"] == "tool_result" {
                        assert_eq!(
                            block["is_error"],
                            block["tool_use_id"].as_str().unwrap().ends_with("-error")
                        );
                    }
                    let (target, key) = match block["type"].as_str() {
                        Some("tool_use") => (&mut calls, "id"),
                        Some("tool_result") => (&mut results, "tool_use_id"),
                        _ => continue,
                    };
                    *target
                        .entry(block[key].as_str().unwrap().to_owned())
                        .or_insert(0) += 1;
                }
            }
        }
        WireProtocol::OpenaiChatCompletions => {
            for message in body["messages"].as_array().unwrap() {
                if let Some(items) = message["tool_calls"].as_array() {
                    for call in items {
                        *calls
                            .entry(call["id"].as_str().unwrap().to_owned())
                            .or_insert(0) += 1;
                    }
                }
                if message["role"] == "tool" {
                    *results
                        .entry(message["tool_call_id"].as_str().unwrap().to_owned())
                        .or_insert(0) += 1;
                }
            }
        }
        _ => unreachable!(),
    }
    let expected: BTreeMap<_, _> = prefixes
        .iter()
        .flat_map(|prefix| [format!("{prefix}-success"), format!("{prefix}-error")])
        .map(|id| (id, 1))
        .collect();
    assert_eq!(calls, expected, "call projection {wire:?}: {body}");
    assert_eq!(
        results, expected,
        "orphaned/duplicated result {wire:?}: {body}"
    );
    if !prefixes.is_empty() {
        let text = history(wire, body).to_string();
        for prefix in prefixes {
            assert!(text.contains(&format!("{prefix} successful source bytes")));
            assert!(text.contains(&format!("{prefix} failed check: missing file")));
        }
    }
}

fn assert_thinking(wire: WireProtocol, body: &Value) {
    let value = history(wire, body);
    assert!(value.to_string().contains(fixture::ENCRYPTED));
    match wire {
        WireProtocol::AnthropicMessages => {
            let mut signed_count = 0;
            for message in body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| message["role"] == "assistant")
            {
                let blocks = message["content"].as_array().unwrap();
                let signed: Vec<_> = blocks
                    .iter()
                    .filter(|block| block["type"] == "thinking")
                    .collect();
                if signed.is_empty() {
                    continue;
                }
                assert_eq!(blocks[0]["type"], "thinking");
                for block in signed {
                    signed_count += 1;
                    assert_eq!(block["thinking"], fixture::THINKING);
                    assert_eq!(block["signature"], fixture::SIGNATURE);
                }
            }
            assert!(signed_count > 0, "thinking/signature was lost");
        }
        _ => {
            // Foreign signatures remain portable bytes, never native reasoning seals.
            assert!(value.to_string().contains(fixture::SIGNATURE));
            assert!(value.to_string().contains(fixture::THINKING));
            if wire == WireProtocol::OpenaiResponses {
                assert!(value
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|block| block["type"] == "reasoning"
                        && block["encrypted_content"] == fixture::ENCRYPTED));
            }
        }
    }
}

async fn exercise_long_history(origin: WireProtocol, switched: WireProtocol) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut captured = Vec::new();
        for (index, wire) in [origin, origin, origin, switched].into_iter().enumerate() {
            let (mut socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
            let (headers, body) = read(&mut socket).await;
            let first = index == 0;
            if first && origin == WireProtocol::OpenaiResponses {
                assert!(headers.starts_with("POST /v1/responses/compact "));
            }
            if first && origin == WireProtocol::AnthropicMessages {
                assert_eq!(
                    body["context_management"]["edits"][0]["type"],
                    "compact_20260112"
                );
            }
            respond(
                &mut socket,
                200,
                &if first {
                    compaction_response(wire)
                } else {
                    response(wire)
                },
            )
            .await;
            captured.push(body);
        }
        captured
    });
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new())).with_max_attempts(1);
    let mut request = fixture::request(origin);
    request.target.base_url = Some(base.clone());
    drain(invoke(&router, request.clone()).await.unwrap()).await;
    request = fixture::resumed(request);
    drain(invoke(&router, request.clone()).await.unwrap()).await;
    request.target = fixture::target(switched);
    request.target.base_url = Some(base);
    request.previous_response_id = Some("foreign-anchor-must-not-leak".into());
    drain(invoke(&router, request).await.unwrap()).await;
    let captured = timeout(WAIT, server).await.unwrap().unwrap();
    for (index, body) in captured.iter().enumerate() {
        let wire = if index == 3 { switched } else { origin };
        assert!(
            body.to_string().contains(fixture::PROJECT),
            "first and later requests need project instructions"
        );
        assert!(body.get("previous_response_id").is_none());
        if index == 0 {
            assert_pairs(wire, body, &["early"]);
        } else {
            assert!(body.to_string().contains(fixture::PINNED));
            assert_pairs(
                wire,
                body,
                if index == 3 {
                    &["early", "recent"]
                } else {
                    &["recent"]
                },
            );
            assert_thinking(wire, body);
            if index < 3 {
                match origin {
                    WireProtocol::OpenaiResponses => assert!(body["input"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|block| block["type"] == "compaction"
                            && block["encrypted_content"] == fixture::SEAL)),
                    WireProtocol::AnthropicMessages => assert!(body["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .flat_map(|message| message["content"].as_array().unwrap())
                        .any(|block| block["type"] == "compaction"
                            && block["content"] == fixture::SUMMARY
                            && block["signature"] == fixture::SIGNATURE)),
                    WireProtocol::OpenaiChatCompletions => {
                        assert!(history(wire, body).to_string().contains(fixture::SUMMARY))
                    }
                    _ => unreachable!(),
                }
            }
            if index >= 2 {
                assert!(history(wire, body).to_string().contains(fixture::RESUME));
            }
            if index == 3 {
                for i in 0..54 {
                    assert!(
                        history(wire, body)
                            .to_string()
                            .contains(&format!("historical-detail-{i}-end")),
                        "lost archived turn {i}"
                    );
                }
            }
        }
        eprintln!(
            "PROMPT11_REQUEST {}",
            json!({"origin":origin,"projected_wire":wire,"index":index,"canonical_json_bytes":serde_json::to_vec(body).unwrap().len(),"native_tool_pairs":if index == 3 {4} else {2},"project_instructions":true,"has_previous_response_id":body.get("previous_response_id").is_some(),"resumed":index >= 2})
        );
    }
}

#[tokio::test]
async fn responses_long_history_compacts_resumes_and_restores_on_anthropic() {
    exercise_long_history(
        WireProtocol::OpenaiResponses,
        WireProtocol::AnthropicMessages,
    )
    .await;
}
#[tokio::test]
async fn anthropic_long_history_compacts_resumes_and_restores_on_responses() {
    exercise_long_history(
        WireProtocol::AnthropicMessages,
        WireProtocol::OpenaiResponses,
    )
    .await;
}
#[tokio::test]
async fn compat_long_history_summarizes_resumes_and_restores_on_responses() {
    exercise_long_history(
        WireProtocol::OpenaiChatCompletions,
        WireProtocol::OpenaiResponses,
    )
    .await;
}

#[tokio::test]
async fn rejected_continuation_replays_full_history_once_including_explicit_delta() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut captured = Vec::new();
        for index in 0..5 {
            let (mut socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
            let (_, body) = read(&mut socket).await;
            let rejected = index == 1 || index == 3;
            let (status, code) = if index == 1 {
                (404, "previous_response_not_found")
            } else {
                (400, "invalid_previous_response_id")
            };
            respond(&mut socket, if rejected { status } else { 200 }, &if rejected { json!({"error":{"type":"invalid_request_error","code":code,"param":"previous_response_id","message":"secret-canary-not-for-errors"}}).to_string() } else { response(WireProtocol::OpenaiResponses) }).await;
            captured.push(body);
        }
        captured
    });
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_max_attempts(1)
        .with_compaction_interval(0);
    let mut request = fixture::request(WireProtocol::OpenaiResponses);
    request.target.base_url = Some(base);
    request.store = true;
    drain(invoke(&router, request.clone()).await.unwrap()).await;
    request = fixture::resumed(request);
    request.previous_response_id = Some("expired".into());
    drain(invoke(&router, request.clone()).await.unwrap()).await;
    request.turns = vec![fixture::turn(
        "explicit-delta",
        TurnRole::User,
        vec![fixture::text("delta-only resume")],
    )];
    request.previous_response_id = Some("also-expired".into());
    drain(invoke(&router, request).await.unwrap()).await;
    let captured = timeout(WAIT, server).await.unwrap().unwrap();
    for index in [1, 3] {
        assert!(captured[index]["previous_response_id"].is_string());
        assert_eq!(captured[index]["input"].as_array().unwrap().len(), 1);
    }
    for index in [2, 4] {
        assert!(captured[index].get("previous_response_id").is_none());
        assert_pairs(
            WireProtocol::OpenaiResponses,
            &captured[index],
            &["early", "recent"],
        );
        for expected in [fixture::PROJECT, fixture::PINNED, fixture::RESUME] {
            assert!(captured[index].to_string().contains(expected));
        }
    }
    assert!(captured[4].to_string().contains("delta-only resume"));
    eprintln!(
        "PROMPT11_CONTINUATION {}",
        json!({"requests":captured.len(),"explicit_404_replay":true,"explicit_400_replay":true,"delta_only_replay_restores_history":true,"canonical_json_bytes":captured.iter().map(|body|serde_json::to_vec(body).unwrap().len()).collect::<Vec<_>>() })
    );
}

#[tokio::test]
async fn a_second_rejection_is_returned_without_a_second_full_replay() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for index in 0..2 {
            let (mut socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
            let (_, body) = read(&mut socket).await;
            assert_eq!(body.get("previous_response_id").is_some(), index == 0);
            respond(
                &mut socket,
                404,
                &json!({"error":{"code":"previous_response_not_found"}}).to_string(),
            )
            .await;
        }
        assert!(
            timeout(Duration::from_millis(150), listener.accept())
                .await
                .is_err(),
            "full-history fallback repeated"
        );
    });
    let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
        .with_max_attempts(3)
        .with_compaction_interval(0);
    let mut request = fixture::request(WireProtocol::OpenaiResponses);
    request.target.base_url = Some(base);
    request.store = true;
    request.previous_response_id = Some("expired".into());
    match invoke(&router, request).await {
        Err(AthenaError::Provider {
            status: Some(404), ..
        }) => {}
        Err(error) => panic!("unexpected rejection {error}"),
        Ok(_) => panic!("rejected replay unexpectedly succeeded"),
    }
    timeout(WAIT, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn unrelated_http_failures_never_trigger_full_history_continuation_replay() {
    for status in [400, 404, 503] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
            read(&mut socket).await;
            respond(&mut socket, status, &json!({"error":{"code":"model_not_found","message":"previous_response_id secret-canary-not-for-errors"}}).to_string()).await;
            assert!(
                timeout(Duration::from_millis(150), listener.accept())
                    .await
                    .is_err(),
                "unrelated failure retried full history"
            );
        });
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_max_attempts(1)
            .with_compaction_interval(0);
        let mut request = fixture::request(WireProtocol::OpenaiResponses);
        request.target.base_url = Some(base);
        request.store = true;
        request.previous_response_id = Some("unknown-anchor".into());
        let error = match invoke(&router, request).await {
            Err(error) => error,
            Ok(_) => panic!("unrelated failure unexpectedly succeeded"),
        };
        assert!(!error.to_string().contains("secret-canary"));
        timeout(WAIT, server).await.unwrap().unwrap();
    }
}
