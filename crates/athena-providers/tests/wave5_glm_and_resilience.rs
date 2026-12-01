//! Wave-5 resilience suite: split-chunk multi-byte SSE, first-class Z.ai /
//! Zhipu GLM-5.3-Flash dialect support, deterministic tool-JSON repair, and
//! wire edge-case regressions.
//!
//! Note: the compressor/compaction-forecast half of Wave-5 lives in
//! `athena-context/tests/wave5_compressor_and_forecast.rs` — the read-only
//! workspace manifests forbid adding cross-crate test dependencies.

use athena_contract::{
    ContentBlock, ConversationTurn, EditStrategy, ModelInvocationRequest, ModelTarget,
    ReasoningEffort, StreamDelta, TurnRole, WireProtocol,
};
use athena_providers::cascade::parse_fallback_chain;
use athena_providers::json_repair::parse_or_repair_tool_json;
use athena_providers::openai_compat::{
    CompatCapabilities, CompatDialect, CompatEventParser, OpenaiCompatAdapter, parse_tool_calls,
};
use athena_providers::sse::SseDecoder;
use athena_providers::transport::{endpoint, retry_after};
use athena_providers::vault::{AuthVault, TokenPricing};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

// ---------------------------------------------------------------------------
// Local HTTP mock shared by the GLM streaming tests.
// ---------------------------------------------------------------------------

async fn read_request(socket: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut header_end = None;
    let mut content_length = 0usize;
    loop {
        let mut chunk = [0u8; 2048];
        let count = socket.read(&mut chunk).await.unwrap();
        assert!(count > 0, "client closed before complete HTTP request");
        bytes.extend_from_slice(&chunk[..count]);
        if header_end.is_none() {
            if let Some(position) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                let end = position + 4;
                let headers = String::from_utf8_lossy(&bytes[..end]);
                content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                header_end = Some(end);
            }
        }
        if header_end.is_some_and(|end| bytes.len() >= end + content_length) {
            return String::from_utf8(bytes).unwrap();
        }
    }
}

async fn write_sse(socket: &mut TcpStream, body: &str) {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
}

/// A listener whose base URL already ends in the Z.ai version segment
/// (`/api/paas/v4` shape), exercising the smart path join end to end.
fn v4_listener() -> (TcpListener, String) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    (
        TcpListener::from_std(listener).unwrap(),
        format!("http://{address}/v4"),
    )
}

fn glm_target(base: String, effort: Option<ReasoningEffort>) -> ModelTarget {
    ModelTarget {
        provider_id: "zhipu".into(),
        model_id: "glm-5.3-flash".into(),
        base_url: Some(base),
        wire_protocol: WireProtocol::OpenaiChatCompletions,
        reasoning_effort: effort,
        service_tier: None,
        preferred_edit_strategy: EditStrategy::ApplyPatch,
        max_context_tokens: 1_000_000,
        max_output_tokens: 32_768,
        supports_deferred_tools: false,
        supports_model_context_api: false,
        custom_headers: Default::default(),
    }
}

fn glm_request(target: ModelTarget, turns: Vec<ConversationTurn>) -> ModelInvocationRequest {
    ModelInvocationRequest {
        research_mode: false,
        session_id: "wave5-glm".into(),
        target,
        static_system_blocks: vec![],
        tools: vec![],
        turns,
        previous_response_id: None,
        store: false,
    }
}

fn assistant_thinking_turn(id: &str, thought: &str, call_id: &str) -> ConversationTurn {
    ConversationTurn {
        id: id.into(),
        parent_id: None,
        role: TurnRole::Assistant,
        blocks: vec![
            ContentBlock::Thinking {
                text: thought.into(),
                signature: None,
            },
            ContentBlock::ToolUse {
                id: call_id.into(),
                name: "write_file".into(),
                args: json!({"path": "a.rs"}),
            },
        ],
        created_at: chrono::Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

fn tool_result_turn(id: &str, call_id: &str) -> ConversationTurn {
    ConversationTurn {
        id: id.into(),
        parent_id: None,
        role: TurnRole::Tool,
        blocks: vec![ContentBlock::ToolResult {
            tool_call_id: call_id.into(),
            tool_name: "write_file".into(),
            content: "written".into(),
            is_error: false,
            cache_control: None,
        }],
        created_at: chrono::Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

async fn collect_stream(
    req: ModelInvocationRequest,
    key: Option<&str>,
) -> Vec<Result<StreamDelta, athena_contract::AthenaError>> {
    tokio::time::timeout(Duration::from_secs(5), async {
        OpenaiCompatAdapter::default()
            .stream_with_key(req, key)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await
    })
    .await
    .expect("stream must finish within 5s")
}

// ---------------------------------------------------------------------------
// Split-chunk multi-byte UTF-8 SSE frames.
// ---------------------------------------------------------------------------

#[test]
fn sse_multibyte_split_at_every_byte_boundary_preserves_emoji_and_cjk() {
    let raw = "data: {\"delta\":\"🦀🦀\"}\n\ndata: {\"delta\":\"世界€\"}\n\ndata: [DONE]\n\n";
    for split in 0..=raw.len() {
        let mut decoder = SseDecoder::default();
        let mut frames = decoder
            .push(Bytes::copy_from_slice(&raw.as_bytes()[..split]))
            .unwrap();
        frames.extend(
            decoder
                .push(Bytes::copy_from_slice(&raw.as_bytes()[split..]))
                .unwrap(),
        );
        frames.extend(decoder.finish().unwrap());
        assert_eq!(
            frames,
            vec![
                "{\"delta\":\"🦀🦀\"}".to_owned(),
                "{\"delta\":\"世界€\"}".to_owned(),
                "[DONE]".to_owned(),
            ],
            "split {split}"
        );
    }
}

#[test]
fn sse_multibyte_split_across_three_chunks_still_decodes_once() {
    // A 4-byte emoji cut in the middle of its continuation bytes.
    let frame = "data: {\"delta\":\"🦀ok\"}\n\n";
    let bytes = frame.as_bytes();
    for (a, b) in [(8usize, 10usize), (9, 11), (10, 12)] {
        let mut decoder = SseDecoder::default();
        let mut frames = decoder.push(Bytes::copy_from_slice(&bytes[..a])).unwrap();
        frames.extend(decoder.push(Bytes::copy_from_slice(&bytes[a..b])).unwrap());
        frames.extend(decoder.push(Bytes::copy_from_slice(&bytes[b..])).unwrap());
        frames.extend(decoder.finish().unwrap());
        assert_eq!(frames, vec!["{\"delta\":\"🦀ok\"}"], "cut {a}/{b}");
    }
}

// ---------------------------------------------------------------------------
// Z.ai / Zhipu GLM-5.3-Flash native dialect on a local mock HTTP server.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn zai_v4_base_url_joins_chat_completions_and_emits_glm_defaults() {
    let (listener, base) = v4_listener();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let raw = read_request(&mut socket).await;
        // The /v4 base joins as /v4/chat/completions, never /v4/v1/... .
        assert!(raw.starts_with("POST /v4/chat/completions "), "{raw}");
        let body: Value = serde_json::from_str(raw.split_once("\r\n\r\n").unwrap().1).unwrap();
        assert_eq!(body["model"], "glm-5.3-flash");
        assert_eq!(body["thinking"], json!({"type":"enabled"}));
        assert_eq!(body["temperature"], 1.0);
        assert_eq!(body["top_p"], 0.95);
        assert!(raw.to_ascii_lowercase().contains("authorization: bearer zai-key"));
        let events = concat!(
            "data: {\"id\":\"chat-glm\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"think\"}}]}\n\n",
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\n",
            "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":3,\"prompt_tokens_details\":{\"cached_tokens\":2}}}\n\n",
            "data: [DONE]\n\n"
        );
        write_sse(&mut socket, events).await;
    });
    let req = glm_request(
        glm_target(base, Some(ReasoningEffort::High)),
        vec![],
    );
    let deltas = collect_stream(req, Some("zai-key")).await;
    assert!(deltas.iter().any(
        |delta| matches!(delta, Ok(StreamDelta::ThinkingDelta { delta: thought, .. }) if thought == "think")
    ));
    assert!(deltas.iter().any(
        |delta| matches!(delta, Ok(StreamDelta::TextDelta { delta: text }) if text == "answer")
    ));
    assert!(deltas.iter().any(|delta| matches!(
        delta,
        Ok(StreamDelta::ResponseMeta { stop_reason, .. }) if stop_reason == "stop"
    )));
    // GLM family pricing rode the stream automatically.
    assert!(deltas.iter().any(|delta| matches!(
        delta,
        Ok(StreamDelta::Usage {
            input_tokens: 10,
            output_tokens: 3,
            cached_input_tokens: 2,
            cost_usd,
        }) if (cost_usd - TokenPricing::GLM_FLASH.cost_usd(10, 2, 3, None)).abs() < 1e-12
    )));
    server.await.unwrap();
}

#[tokio::test]
async fn glm_streamed_tool_calls_roundtrip_on_the_native_wire() {
    let (listener, base) = v4_listener();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request(&mut socket).await;
        let events = concat!(
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"write_file\",\"arguments\":\"{\\\"path\\\":\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"a.rs\\\"}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        write_sse(&mut socket, events).await;
    });
    let req = glm_request(glm_target(base, Some(ReasoningEffort::Medium)), vec![]);
    let deltas = collect_stream(req, None).await;
    assert!(deltas.iter().any(|delta| matches!(
        delta,
        Ok(StreamDelta::ToolCall { id, name, args })
            if id == "call_1" && name == "write_file" && args == &json!({"path":"a.rs"})
    )));
    server.await.unwrap();
}

#[tokio::test]
async fn glm_streamed_repaired_arguments_dispatch_on_finish() {
    let (listener, base) = v4_listener();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request(&mut socket).await;
        // The provider double-escapes incorrectly: the accumulated arguments
        // re-parse with a raw newline inside the string literal.
        let arguments = "{\"path\":\"a.rs\",\"content\":\"line1\nline2\"}";
        let fragment = json!({"index":0,"id":"c1","function":{"name":"write_file","arguments":arguments}});
        let first = serde_json::to_string(
            &json!({"choices":[{"index":0,"delta":{"tool_calls":[fragment]}}]}),
        )
        .unwrap();
        let finish = serde_json::to_string(&json!({
            "choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]
        }))
        .unwrap();
        let events = format!("data: {first}\n\ndata: {finish}\n\ndata: [DONE]\n\n");
        write_sse(&mut socket, &events).await;
    });
    let req = glm_request(glm_target(base, None), vec![]);
    let deltas = collect_stream(req, None).await;
    assert!(deltas.iter().any(|delta| matches!(
        delta,
        Ok(StreamDelta::ToolCall { name, args, .. })
            if name == "write_file" && args == &json!({"path":"a.rs","content":"line1\nline2"})
    )));
    server.await.unwrap();
}

#[test]
fn glm_payload_maps_low_and_absent_effort_onto_the_thinking_switch() {
    // Low effort: native thinking disabled, no sampling defaults.
    let low = glm_request(glm_target("http://127.0.0.1:1/v4".into(), Some(ReasoningEffort::Low)), vec![]);
    let body = OpenaiCompatAdapter::default().payload(&low).unwrap();
    assert_eq!(body["thinking"], json!({"type":"disabled"}));
    assert!(body.get("temperature").is_none());
    assert!(body.get("top_p").is_none());
    // No effort: no GLM-specific fields at all.
    let none = glm_request(glm_target("http://127.0.0.1:1/v4".into(), None), vec![]);
    let body = OpenaiCompatAdapter::default().payload(&none).unwrap();
    assert!(body.get("thinking").is_none());
    assert!(body.get("temperature").is_none());
}

#[test]
fn glm_multi_turn_reasoning_replays_via_reasoning_content() {
    let turns = vec![
        assistant_thinking_turn("a1", "why one", "c1"),
        tool_result_turn("r1", "c1"),
        assistant_thinking_turn("a2", "why two", "c2"),
        tool_result_turn("r2", "c2"),
    ];
    let req = glm_request(glm_target("http://127.0.0.1:1/v4".into(), Some(ReasoningEffort::High)), turns);
    let body = OpenaiCompatAdapter::default().payload(&req).unwrap();
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[0]["reasoning_content"], "why one");
    assert_eq!(messages[0]["tool_calls"][0]["id"], "c1");
    assert_eq!(messages[1]["role"], "tool");
    assert_eq!(messages[2]["reasoning_content"], "why two");
    assert_eq!(messages[3]["role"], "tool");
    // Reasoning continuity survives without a wire signature.
    assert_eq!(CompatDialect::from_target(&req.target), CompatDialect::GlmFlash);
}

// ---------------------------------------------------------------------------
// ZAI_API_KEY <-> ZHIPU_API_KEY resolution.
// ---------------------------------------------------------------------------

#[test]
fn zai_and_zhipu_env_keys_authenticate_both_pools() {
    const CHILD: &str = "ATHENA_TEST_WAVE5_ZAI_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "zai_and_zhipu_env_keys_authenticate_both_pools"])
            .env(CHILD, "1")
            .env("ZAI_API_KEY", "zai-secret")
            .env("ZHIPU_API_KEYS", "zhipu-one, zhipu-two")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }
    let vault = AuthVault::new();
    for provider in ["zai", "zhipu"] {
        let mut secrets = Vec::new();
        for _ in 0..3 {
            secrets.push(
                vault
                    .acquire(provider)
                    .unwrap()
                    .expect("aliased pool has keys")
                    .secret()
                    .to_owned(),
            );
        }
        secrets.sort();
        assert_eq!(secrets, ["zai-secret", "zhipu-one", "zhipu-two"]);
    }
}

// ---------------------------------------------------------------------------
// Pricing, cascade targets, and transport matrices.
// ---------------------------------------------------------------------------

#[test]
fn glm_and_deepseek_family_pricing_applies_automatically() {
    assert_eq!(
        TokenPricing::for_model("glm-5.3-flash"),
        Some(TokenPricing::GLM_FLASH)
    );
    assert_eq!(
        TokenPricing::for_model("deepseek-chat"),
        Some(TokenPricing::DEEPSEEK)
    );
    assert_eq!(TokenPricing::for_model("glm-4.6"), None);
    // 1M in + 1M out at GLM list rates: $0.60 + $2.20.
    assert_eq!(TokenPricing::GLM_FLASH.cost_usd(1_000_000, 0, 1_000_000, None), 2.8);
}

#[test]
fn glm_cascade_chain_targets_use_native_limits() {
    for entry in ["zai:glm-5.3-flash", "zhipu:glm-5.3-flash"] {
        let chain = parse_fallback_chain(entry).unwrap();
        assert_eq!(chain[0].wire_protocol, WireProtocol::OpenaiChatCompletions);
        assert_eq!(chain[0].max_context_tokens, 1_000_000);
        assert_eq!(chain[0].max_output_tokens, 32_768);
    }
}

#[test]
fn retry_after_decimals_whitespace_and_absurd_values_are_safe() {
    assert_eq!(retry_after("  12  "), Some(12));
    assert_eq!(retry_after("1.5"), Some(2));
    assert_eq!(retry_after("0.1"), Some(1));
    assert_eq!(retry_after("7200"), Some(3_600));
    assert_eq!(retry_after("NaN"), None);
    assert_eq!(retry_after("nonsense"), None);
}

#[test]
fn versioned_base_urls_join_without_duplication() {
    assert_eq!(
        endpoint("https://open.bigmodel.cn/api/paas/v4", "/v1/chat/completions"),
        "https://open.bigmodel.cn/api/paas/v4/chat/completions"
    );
    assert_eq!(
        endpoint("https://api.z.ai/api/paas/v4/", "/v1/chat/completions"),
        "https://api.z.ai/api/paas/v4/chat/completions"
    );
    assert_eq!(
        endpoint("http://localhost:8000/v1", "/v1/chat/completions"),
        "http://localhost:8000/v1/chat/completions"
    );
    assert_eq!(
        endpoint("http://127.0.0.1:8000", "/v1/chat/completions"),
        "http://127.0.0.1:8000/v1/chat/completions"
    );
    assert_eq!(
        endpoint("https://api.openai.com", "/v1/responses"),
        "https://api.openai.com/v1/responses"
    );
}

// ---------------------------------------------------------------------------
// Deterministic tool-JSON repair engine.
// ---------------------------------------------------------------------------

#[test]
fn json_repair_ladder_covers_fences_raw_newlines_trailing_commas_and_truncation() {
    // Fast path stays untouched.
    assert_eq!(
        parse_or_repair_tool_json("{\"q\":\"rust\"}").unwrap(),
        json!({"q":"rust"})
    );
    // Empty payloads are zero-argument calls.
    assert_eq!(parse_or_repair_tool_json("   ").unwrap(), json!({}));
    // Fenced + trailing comma + raw newlines compose.
    let raw = "```json\n{\"path\":\"a.rs\",\"content\":\"line1\nline2\",}\n```";
    assert_eq!(
        parse_or_repair_tool_json(raw).unwrap(),
        json!({"path":"a.rs","content":"line1\nline2"})
    );
    // One- and two-delimiter truncation balances into objects.
    assert_eq!(
        parse_or_repair_tool_json("{\"path\":\"a.rs\"").unwrap(),
        json!({"path":"a.rs"})
    );
    assert_eq!(
        parse_or_repair_tool_json("{\"list\":[1,2").unwrap(),
        json!({"list":[1,2]})
    );
    // Unrepairable input keeps the error semantics.
    assert!(parse_or_repair_tool_json("{\"a\":\"unterminated").is_err());
    assert!(parse_or_repair_tool_json("{\"a\": @@@ }").is_err());
}

#[test]
fn json_repair_rejects_oversized_payloads_without_repairs() {
    let oversized = format!("\"{}\"", "x".repeat(16 * 1024 * 1024 + 1));
    let error = parse_or_repair_tool_json(&oversized).unwrap_err();
    assert!(error.to_string().contains("16 MiB"), "{error}");
}

// ---------------------------------------------------------------------------
// Native streaming edge cases.
// ---------------------------------------------------------------------------

#[test]
fn index_less_parallel_tool_call_fragments_never_collapse() {
    let mut parser = CompatEventParser::new(CompatCapabilities::default());
    for (id, name, prefix) in [
        ("call_a", "fa", "{\"x\":"),
        ("call_b", "fb", "{\"y\":"),
    ] {
        parser
            .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
                {"id":id,"function":{"name":name,"arguments":prefix}}]}}]}))
            .unwrap();
    }
    parser
        .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
            {"id":"call_b","function":{"arguments":"2}"}}]}}]}))
        .unwrap();
    parser
        .parse(json!({"choices":[{"index":0,"delta":{"tool_calls":[
            {"id":"call_a","function":{"arguments":"1}"}}]}}]}))
        .unwrap();
    let end = parser
        .parse(json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}))
        .unwrap();
    assert!(end.contains(&StreamDelta::ToolCall {
        id: "call_a".into(),
        name: "fa".into(),
        args: json!({"x":1})
    }));
    assert!(end.contains(&StreamDelta::ToolCall {
        id: "call_b".into(),
        name: "fb".into(),
        args: json!({"y":2})
    }));
}

#[test]
fn empty_and_null_argument_strings_dispatch_empty_objects() {
    let text = concat!(
        "<tool_call>{\"name\":\"ping\",\"arguments\":\"\"}</tool_call>",
        "<tool_call>{\"name\":\"pang\",\"arguments\":\"null\"}</tool_call>"
    );
    let calls: Vec<_> = parse_tool_calls(text)
        .unwrap()
        .into_iter()
        .filter_map(|delta| match delta {
            StreamDelta::ToolCall { name, args, .. } => Some((name, args)),
            _ => None,
        })
        .collect();
    assert_eq!(
        calls,
        vec![
            ("ping".to_owned(), json!({})),
            ("pang".to_owned(), json!({})),
        ]
    );
}
