use athena_contract::McpServerSpec;
use athena_protocols::mcp::{client, rpc, server};
use serde_json::json;

#[test]
fn rpc_mcp_rejects_legacy_sse_with_actionable_message() {
    let error = client::validate_spec(&McpServerSpec::StreamableHttp { url: "https://example.test/sse".into() }).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("/sse"));
    assert!(message.contains("/mcp"));
    assert!(message.contains("mcp-remote"));
}

#[test]
fn rpc_mcp_parses_stdio_and_streamable_http_aliases() {
    let config = r#"{"mcpServers":{"local":{"command":"athena","args":["mcp","serve"],"env":{"A":"B"}},"remote":{"serverUrl":"https://example.test/mcp"}}}"#;
    let servers = client::parse_config(config).unwrap();
    assert!(matches!(servers.get("local"), Some(McpServerSpec::Stdio { command, args, .. }) if command == "athena" && args == &["mcp".to_owned(), "serve".to_owned()]));
    assert!(matches!(servers.get("remote"), Some(McpServerSpec::StreamableHttp { url }) if url.ends_with("/mcp")));
}

#[tokio::test]
async fn rpc_newline_framing_round_trips_json_without_stdout_side_channels() {
    let (mut client_side, server_side) = tokio::io::duplex(1024);
    let mut reader = rpc::RpcReader::new(server_side);
    rpc::write(&mut client_side, &json!({"jsonrpc":"2.0","id":7,"method":"ping"})).await.unwrap();
    let frame = reader.next().await.unwrap().unwrap();
    assert_eq!(frame["id"], 7);
    assert!(rpc::validate_request(&frame));
}

#[test]
fn rpc_server_exposes_only_athena_tools_with_json_schemas() {
    let tools = server::tool_definitions();
    let tools = tools.as_array().unwrap();
    assert_eq!(tools.len(), 3);
    for tool in tools {
        assert!(tool["name"].as_str().unwrap().starts_with("athena_"));
        assert_eq!(tool["inputSchema"]["type"], "object");
    }
}

#[test]
fn rpc_http_url_validation_rejects_non_http_and_accepts_mcp() {
    assert!(client::validate_spec(&McpServerSpec::StreamableHttp { url: "ftp://example.test/mcp".into() }).is_err());
    assert!(client::validate_spec(&McpServerSpec::StreamableHttp { url: "https://example.test/mcp".into() }).is_ok());
}
