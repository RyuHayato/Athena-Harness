//! Captures bytes sent by the production HTTP transports, rather than sizing
//! the contract request or estimating tokens. Shared fixtures are checked
//! against production context assembly in context/tests/schema_assembly.rs.
#[path = "../../athena-context/tests/fixtures/schema_request.rs"]
mod fixture;

use athena_contract::{ModelInvocationRequest, WireProtocol};
use athena_providers::{
    anthropic_messages::AnthropicMessagesAdapter,
    openai_compat::{CompatCapabilities, OpenaiCompatAdapter},
    openai_responses::OpenaiResponsesAdapter,
};
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn capture(mut request: ModelInvocationRequest) -> (Vec<u8>, Value) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    request.target.base_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    let protocol = request.target.wire_protocol;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut raw = Vec::new();
        let mut chunk = [0; 8192];
        let (header_end, size) = loop {
            let n = socket.read(&mut chunk).await.unwrap();
            assert_ne!(n, 0, "incomplete request headers");
            raw.extend_from_slice(&chunk[..n]);
            if let Some(at) = raw.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                let header = std::str::from_utf8(&raw[..at]).unwrap();
                let size: usize = header
                    .lines()
                    .find_map(|line| {
                        line.split_once(':')
                            .filter(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                            .map(|(_, value)| value.trim().parse().unwrap())
                    })
                    .unwrap();
                break (at + 4, size);
            }
        };
        while raw.len() < header_end + size {
            let n = socket.read(&mut chunk).await.unwrap();
            assert_ne!(n, 0, "incomplete request body");
            raw.extend_from_slice(&chunk[..n]);
        }
        let body = raw[header_end..header_end + size].to_vec();
        let response = match protocol {
            WireProtocol::OpenaiResponses => "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"status\":\"completed\",\"output\":[]}}\n\n",
            WireProtocol::AnthropicMessages => "data: {\"type\":\"message_stop\"}\n\n",
            WireProtocol::OpenaiChatCompletions => "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
            _ => unreachable!(),
        };
        let headers = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len());
        socket.write_all(headers.as_bytes()).await.unwrap();
        socket.write_all(response.as_bytes()).await.unwrap();
        socket.shutdown().await.unwrap();
        body
    });
    let mut stream = match protocol {
        WireProtocol::OpenaiResponses => OpenaiResponsesAdapter::default()
            .stream_with_key(request, None)
            .await
            .unwrap(),
        WireProtocol::AnthropicMessages => AnthropicMessagesAdapter::default()
            .stream_with_key(request, None)
            .await
            .unwrap(),
        WireProtocol::OpenaiChatCompletions => OpenaiCompatAdapter::default()
            .stream_with_key(request, None)
            .await
            .unwrap(),
        _ => unreachable!(),
    };
    while let Some(delta) = stream.next().await {
        delta.unwrap();
    }
    let bytes = server.await.unwrap();
    let body = serde_json::from_slice(&bytes).unwrap();
    (bytes, body)
}

fn parts(protocol: WireProtocol, body: &Value) -> (Value, Value, Value) {
    let (system, history) = match protocol {
        WireProtocol::OpenaiResponses => (body["instructions"].clone(), body["input"].clone()),
        WireProtocol::AnthropicMessages => (body["system"].clone(), body["messages"].clone()),
        WireProtocol::OpenaiChatCompletions => {
            let messages = body["messages"].as_array().unwrap();
            (
                json!(messages
                    .iter()
                    .filter(|v| v["role"] == "system")
                    .collect::<Vec<_>>()),
                json!(messages
                    .iter()
                    .filter(|v| v["role"] != "system")
                    .collect::<Vec<_>>()),
            )
        }
        _ => unreachable!(),
    };
    (system, body["tools"].clone(), history)
}

fn json_bytes(value: &Value) -> usize {
    serde_json::to_vec(value).unwrap().len()
}

fn assert_required_schema(protocol: WireProtocol, declarations: &Value, count: usize) {
    let tools = declarations.as_array().unwrap();
    assert_eq!(tools.len(), count);
    for (index, tool) in tools.iter().enumerate() {
        let declaration = if protocol == WireProtocol::OpenaiChatCompletions {
            &tool["function"]
        } else {
            tool
        };
        assert_eq!(declaration["name"], format!("inspect_{index:03}"));
        let schema = if protocol == WireProtocol::AnthropicMessages {
            &declaration["input_schema"]
        } else {
            &declaration["parameters"]
        };
        assert_eq!(schema["required"], json!(["target", "options"]));
        assert_eq!(
            schema["properties"]["options"]["required"],
            json!(["required_scope_token"])
        );
        assert_eq!(
            schema["properties"]["options"]["properties"]["required_scope_token"]["enum"],
            json!(["workspace_only"])
        );
        assert_eq!(schema["additionalProperties"], false);
    }
}

#[tokio::test]
async fn captured_requests_remove_duplicate_schemas_and_preserve_wire_meaning() {
    for protocol in [
        WireProtocol::OpenaiResponses,
        WireProtocol::AnthropicMessages,
        WireProtocol::OpenaiChatCompletions,
    ] {
        for count in [2, 100] {
            let request = fixture::request(protocol, count);
            let (before_bytes, before) = capture(fixture::before(request.clone())).await;
            let (after_bytes, after) = capture(request).await;
            let (old_system, old_tools, old_history) = parts(protocol, &before);
            let (system, tools, history) = parts(protocol, &after);
            assert_eq!(tools, old_tools, "schema/cache marker changed");
            assert_eq!(history, old_history, "history changed");
            assert_required_schema(protocol, &tools, count);
            assert!(old_system.to_string().contains("required_scope_token"));
            assert!(!system.to_string().contains("required_scope_token"));
            assert!(system.to_string().contains(fixture::INSTRUCTIONS));
            assert!(before_bytes.len() > after_bytes.len() + 450 * count);
            if protocol == WireProtocol::AnthropicMessages {
                assert_eq!(
                    after["system"][0]["cache_control"],
                    json!({"type":"ephemeral","ttl":"1h"})
                );
                assert_eq!(
                    after["system"][1]["cache_control"],
                    json!({"type":"ephemeral","ttl":"5m"})
                );
                assert_eq!(
                    after["tools"][count - 1]["cache_control"],
                    json!({"type":"ephemeral","ttl":"1h"})
                );
            }
            // Components count serialized field VALUES; total additionally
            // includes field names, separators, model/options and framing.
            println!(
                "{}",
                json!({"protocol":protocol,"catalog":count,"measurement":"captured_http_body_utf8_bytes",
                "before":{"total":before_bytes.len(),"system":json_bytes(&old_system),"tools":json_bytes(&old_tools),"history":json_bytes(&old_history)},
                "after":{"total":after_bytes.len(),"system":json_bytes(&system),"tools":json_bytes(&tools),"history":json_bytes(&history)}})
            );
        }
    }
}

#[test]
fn text_only_compat_keeps_the_full_schema_and_invocation_instructions() {
    let request = fixture::request(WireProtocol::OpenaiChatCompletions, 2);
    let body = OpenaiCompatAdapter::default()
        .with_capabilities(CompatCapabilities {
            supports_native_tools: false,
            supports_reasoning_content: false,
        })
        .payload(&request)
        .unwrap();
    assert!(body.get("tools").is_none());
    let messages = body["messages"].as_array().unwrap();
    let system: Vec<_> = messages.iter().filter(|v| v["role"] == "system").collect();
    let text = system
        .iter()
        .map(|v| v["content"].as_str().unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(text.matches("Available tools:").count(), 1);
    assert!(text.contains("<tool_call>"));
    assert!(text.contains("required_scope_token"));
    assert!(text.contains("workspace_only"));
    assert!(!text.contains("Core tool digest"));
    let declaration = system[1]["content"]
        .as_str()
        .unwrap()
        .strip_prefix("Available tools: ")
        .unwrap()
        .split_once('\n')
        .unwrap()
        .0;
    let tools: Vec<athena_contract::ToolSchema> = serde_json::from_str(declaration).unwrap();
    assert_eq!(tools, request.tools);
}
