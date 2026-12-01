use athena_contract::McpServerSpec;
use athena_protocols::mcp::{client, rpc, server};
use athena_contract::{AthenaError, DiscoveredModel, HarnessKernel, HarnessSession, ModelTarget, SubagentResult, SubagentSpec, TrajectoryFormat, SessionSummary};
use async_trait::async_trait;
use std::{path::PathBuf, sync::Arc};
use serde_json::{json, Value};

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
    assert_eq!(tools.len(), 9);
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

struct ExtensionKernel;
#[async_trait]
impl HarnessKernel for ExtensionKernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Err(AthenaError::Storage("unused".into())) }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Err(AthenaError::Storage("unused".into())) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
    async fn run_swarm(&self, _: PathBuf, specs: Vec<SubagentSpec>, _: usize) -> Result<Vec<SubagentResult>, AthenaError> {
        Ok(specs.into_iter().map(|spec| SubagentResult { slug: spec.slug, session_id: "child".into(), worktree_path: None, branch: None, final_response: "ok".into(), diff_summary: "clean".into(), succeeded: true, error: None }).collect())
    }
    async fn export_trajectory(&self, id: &str, format: TrajectoryFormat) -> Result<String, AthenaError> { Ok(format!("raw:{id}:{format:?}")) }
    async fn export_trajectory_redacted(&self, id: &str, format: TrajectoryFormat) -> Result<String, AthenaError> { Ok(format!("{id}:{format:?}")) }
    async fn discover_models(&self, _: Option<&str>) -> Result<Vec<DiscoveredModel>, AthenaError> {
        Ok(vec![DiscoveredModel { provider_id: "test".into(), model_id: "test-model".into(), wire_protocol: athena_contract::WireProtocol::OpenaiResponses, context_window: Some(100), supports_tools: Some(true) }])
    }
}

#[tokio::test]
async fn rpc_wave2_tools_call_swarm_export_and_model_discovery() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let messages = vec![
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"athena_swarm_fanout","arguments":{"cwd":".","specs":[{"slug":"one","prompt":"task","phase":"implement","target":null,"isolate_worktree":true,"read_only":false}],"maxConcurrency":2}}}),
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"athena_export_trajectory","arguments":{"sessionId":"s1","format":"markdown"}}}),
        json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"athena_discover_models","arguments":{"baseUrl":"http://local"}}}),
    ];
    let mut input = Vec::new();
    for message in messages { input.extend(serde_json::to_vec(&message).unwrap()); input.push(b'\n'); }
    let (mut client, endpoint) = tokio::io::duplex(16 * 1024);
    let (server_read, server_write) = tokio::io::split(endpoint);
    let server_task = tokio::spawn(server::serve(server_read, server_write, Arc::new(ExtensionKernel)));
    client.write_all(&input).await.unwrap(); client.shutdown().await.unwrap();
    let mut output = Vec::new(); client.read_to_end(&mut output).await.unwrap();
    server_task.await.unwrap().unwrap();
    let responses: Vec<Value> = String::from_utf8(output).unwrap().lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    let find = |id| responses.iter().find(|response| response["id"] == id).unwrap();
    assert_eq!(find(2)["result"]["structuredContent"]["result"][0]["slug"], "one");
    assert_eq!(find(3)["result"]["structuredContent"]["result"]["trajectory"], "s1:Markdown", "MCP must use the redacted export, never the raw audit trail");
    assert_eq!(find(3)["result"]["structuredContent"]["result"]["redacted"], true);
    assert_eq!(find(4)["result"]["structuredContent"]["result"][0]["model_id"], "test-model");
}
