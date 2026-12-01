//! Offline production-path MCP discovery and permission regressions.
use std::{collections::BTreeMap, path::Path, sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}}};

use async_trait::async_trait;
use athena_contract::{ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError,
    CustomizationBundle, CustomizationProvider, EditStrategy, McpServerSpec, SandboxMode,
    Tool, ToolExecutionContext};
use athena_protocols::AthenaProtocolHub;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpListener, task::JoinHandle};

#[derive(Default)]
struct Gate {
    deny: AtomicBool,
    requests: Mutex<Vec<ApprovalRequest>>,
}

#[async_trait]
impl ApprovalGate for Gate {
    async fn request_approval(&self, request: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
        self.requests.lock().unwrap().push(request);
        Ok(if self.deny.load(Ordering::SeqCst) {
            ApprovalDecision::Deny { feedback: Some("fixture denial".into()) }
        } else { ApprovalDecision::AllowOnce })
    }
}

fn context(cwd: &Path, session: &str, gate: Arc<Gate>) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: session.into(), cwd: cwd.to_owned(), worktree_path: None,
        sandbox_mode: SandboxMode::Restricted, edit_strategy: EditStrategy::ApplyPatch,
        approval_gate: gate,
    }
}

fn remote_tools() -> Vec<Value> {
    (0..100).map(|index| json!({
        "name":format!("fixture_{index:03}"),
        "description":format!("Synthetic operation number {index:03}; select by its exact number."),
        "inputSchema":{"type":"object","properties":{
            format!("payload_{index:03}"):{"type":"string","description":"A required nested fixture value"},
            "options":{"type":"object","properties":{"enabled":{"type":"boolean"}},"required":["enabled"],"additionalProperties":false}
        },"required":[format!("payload_{index:03}"),"options"],"additionalProperties":false},
        "annotations":{"readOnlyHint":false}
    })).collect()
}

fn bundle(spec: McpServerSpec) -> CustomizationBundle {
    let mut bundle = CustomizationBundle::default();
    bundle.mcp_servers.insert("fixture".into(), spec);
    bundle
}

fn bridge(bundle: &CustomizationBundle) -> Arc<dyn Tool> {
    AthenaProtocolHub::new().skill_tools(bundle).into_iter()
        .find(|tool| tool.schema().name == "mcp_call").unwrap()
}

#[derive(Default)]
struct WireLog {
    messages: Vec<Value>,
    request_body_bytes: usize,
    list_response_body_bytes: usize,
}

struct Server {
    url: String,
    log: Arc<Mutex<WireLog>>,
    task: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) { self.task.abort(); }
}

impl Server {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let log = Arc::new(Mutex::new(WireLog::default()));
        let shared = log.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let (header_end, length) = loop {
                    let mut chunk = [0; 8192];
                    let read = socket.read(&mut chunk).await.unwrap();
                    if read == 0 { break (0, 0); }
                    request.extend_from_slice(&chunk[..read]);
                    if let Some(offset) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..offset]);
                        let length = headers.lines().find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().unwrap())
                        }).unwrap_or(0);
                        break (offset + 4, length);
                    }
                };
                if header_end == 0 { continue; }
                while request.len() < header_end + length {
                    let mut chunk = [0; 8192];
                    let read = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    request.extend_from_slice(&chunk[..read]);
                }
                let message: Value = serde_json::from_slice(&request[header_end..header_end + length]).unwrap();
                {
                    let mut log = shared.lock().unwrap();
                    log.request_body_bytes += length;
                    log.messages.push(message.clone());
                }
                let result = match message["method"].as_str().unwrap() {
                    "initialize" => json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}}),
                    "tools/list" => json!({"tools":remote_tools()}),
                    "tools/call" => json!({"content":[{"type":"text","text":"executed once"}],"isError":false}),
                    "notifications/initialized" => Value::Null,
                    method => panic!("unexpected MCP request {method}"),
                };
                let body = if let Some(id) = message.get("id") {
                    serde_json::to_vec(&json!({"jsonrpc":"2.0","id":id,"result":result})).unwrap()
                } else { Vec::new() };
                if message["method"] == "tools/list" {
                    shared.lock().unwrap().list_response_body_bytes += body.len();
                }
                let status = if body.is_empty() { "202 Accepted" } else { "200 OK" };
                let header = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                socket.write_all(header.as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        Self { url, log, task }
    }

    fn count(&self, method: &str) -> usize {
        self.log.lock().unwrap().messages.iter().filter(|message| message["method"] == method).count()
    }
}

#[tokio::test]
async fn lazy_100_tool_discovery_retrieves_one_schema_and_measures_real_wire_boundaries() {
    let server = Server::start().await;
    let bundle = bundle(McpServerSpec::StreamableHttp { url: server.url.clone() });
    let bridge = bridge(&bundle);
    let temp = TempDir::new().unwrap();
    let gate = Arc::new(Gate::default());
    let ctx = context(temp.path(), "owner", gate);
    let initial = serde_json::to_vec(&vec![bridge.schema()]).unwrap();
    assert!(!String::from_utf8_lossy(&initial).contains("payload_"));
    assert_eq!(server.log.lock().unwrap().messages.len(), 0, "initial declaration must not connect");

    let found = bridge.execute(json!({"server":"fixture","action":"search_tools","query":"fixture_041"}), &ctx).await.unwrap();
    let found: Value = serde_json::from_str(&found.output).unwrap();
    assert_eq!(found["total"], 1);
    assert_eq!(found["tools"][0]["name"], "fixture_041");
    assert!(!found.to_string().contains("input_schema"));
    assert!(!found.to_string().contains("payload_"));
    assert_eq!(server.count("tools/list"), 1);
    let wire_after_search = server.log.lock().unwrap().messages.len();

    let selected = bridge.execute(json!({"server":"fixture","action":"get_tool_schema","tool_name":"fixture_041"}), &ctx).await.unwrap();
    let selected: Value = serde_json::from_str(&selected.output).unwrap();
    assert!(selected.is_object(), "exactly one schema, not the catalog");
    assert_eq!(selected["name"], "fixture_041");
    assert_eq!(selected["input_schema"]["required"], json!(["payload_041","options"]));
    assert!(!selected.to_string().contains("payload_040"));
    assert_eq!(server.log.lock().unwrap().messages.len(), wire_after_search, "selected schema is served from the standard MCP catalog cache");

    let result = bridge.execute(json!({"server":"fixture","action":"call_tool","tool_name":"fixture_041",
        "arguments":{"payload_041":"value","options":{"enabled":true}}}), &ctx).await.unwrap();
    assert!(!result.is_error);
    assert_eq!(server.count("tools/call"), 1);
    let lazy_wire_count = server.log.lock().unwrap().messages.len();
    let lazy_request_bytes = server.log.lock().unwrap().request_body_bytes;
    let upstream_catalog_bytes = server.log.lock().unwrap().list_response_body_bytes;
    assert_eq!(lazy_wire_count, 4, "initialize + initialized notification + tools/list + tools/call");
    assert!(upstream_catalog_bytes > 40_000, "standard upstream MCP still transfers every schema");

    // The existing eager production entry point remains usable and namespaced.
    let eager = AthenaProtocolHub::new().discover_mcp_tools(&bundle, temp.path()).await.unwrap();
    assert_eq!(eager.len(), 100);
    let eager_schemas: Vec<_> = eager.iter().map(|tool| tool.schema()).collect();
    let eager_declaration_bytes = serde_json::to_vec(&eager_schemas).unwrap().len();
    eager.iter().find(|tool| tool.schema().name == "fixture__fixture_041").unwrap()
        .execute(json!({"payload_041":"value","options":{"enabled":true}}), &ctx).await.unwrap();
    assert_eq!(server.count("tools/call"), 2);
    assert_eq!(server.log.lock().unwrap().messages.len() - lazy_wire_count, 4);
    let saved = eager_declaration_bytes - initial.len();
    assert!(saved > 40_000);
    println!("OFFLINE synthetic-100: initial_lazy_declaration_bytes={} eager_declaration_bytes={} declaration_bytes_saved={} selected_model_schemas=1 model_tool_round_trips_lazy=3 eager=1 extra=2 upstream_http_exchanges_lazy=4 eager=4 extra=0 upstream_tools_list_response_body_bytes={} lazy_request_body_bytes={}; no live model/provider", initial.len(), eager_declaration_bytes, saved, upstream_catalog_bytes, lazy_request_bytes);
}

#[tokio::test]
async fn http_cached_connections_never_reuse_invocation_permission_across_sessions() {
    let server = Server::start().await;
    let bridge = bridge(&bundle(McpServerSpec::StreamableHttp { url: server.url.clone() }));
    let temp = TempDir::new().unwrap();
    let gate = Arc::new(Gate::default());
    let owner = context(temp.path(), "owner", gate.clone());
    let call = json!({"server":"fixture","action":"call_tool","tool_name":"fixture_041","arguments":{}});
    bridge.execute(call.clone(), &owner).await.unwrap();
    assert_eq!(server.count("tools/call"), 1);
    let before_denied = server.log.lock().unwrap().messages.len();
    gate.deny.store(true, Ordering::SeqCst);
    assert!(bridge.execute(call.clone(), &owner).await.unwrap_err().to_string().contains("denied"));
    let other = context(temp.path(), "other-session", gate.clone());
    assert!(bridge.execute(call, &other).await.unwrap_err().to_string().contains("denied"));
    assert_eq!(server.log.lock().unwrap().messages.len(), before_denied, "denied calls must perform zero upstream IO, including no new initialization");
    assert_eq!(server.count("tools/call"), 1);
    let requests = gate.requests.lock().unwrap();
    assert_eq!(requests.len(), 3, "AllowOnce is not cached as blanket invocation approval");
    assert_eq!(requests[2].session_id, "other-session");
    assert!(requests.iter().all(|request| request.command_or_path.starts_with("mcp:fixture:fixture_041 ")));
}

#[tokio::test]
async fn lazy_discovery_is_bounded_and_invalid_requests_do_not_connect() {
    let server = Server::start().await;
    let bridge = bridge(&bundle(McpServerSpec::StreamableHttp { url: server.url.clone() }));
    let temp = TempDir::new().unwrap();
    let ctx = context(temp.path(), "owner", Arc::new(Gate::default()));
    for args in [
        json!({"server":"fixture","action":"unknown"}),
        json!({"server":"fixture","action":"get_tool_schema"}),
        json!({"server":"fixture","action":"call_tool","tool_name":"fixture_041","arguments":[]}),
        json!({"server":"fixture","action":"search_tools","limit":51}),
        json!({"server":"fixture","action":"search_tools","offset":-1}),
    ] { assert!(bridge.execute(args, &ctx).await.is_err()); }
    assert_eq!(server.log.lock().unwrap().messages.len(), 0);
    let page = bridge.execute(json!({"server":"fixture","action":"search_tools","limit":2,"offset":1}), &ctx).await.unwrap();
    let page: Value = serde_json::from_str(&page.output).unwrap();
    assert_eq!(page["total"], 100);
    assert_eq!(page["tools"].as_array().unwrap().len(), 2);
    assert_eq!(page["tools"][0]["name"], "fixture_001");
    assert_eq!(page["next_offset"], 3);
    assert!(bridge.execute(json!({"server":"fixture","action":"get_tool_schema","tool_name":"guessed"}), &ctx).await.is_err());
    let legacy = bridge.execute(json!({"server":"fixture","action":"list_tools"}), &ctx).await.unwrap();
    let legacy: Value = serde_json::from_str(&legacy.output).unwrap();
    assert_eq!(legacy.as_array().unwrap().len(), 100, "existing explicit full-schema path remains available");
    assert_eq!(server.count("tools/list"), 1);
}

#[cfg(windows)]
#[tokio::test]
async fn stdio_cached_launch_and_calls_are_scoped_to_the_current_session() {
    let temp = TempDir::new().unwrap();
    let script = temp.path().join("synthetic-mcp.ps1");
    let tools_path = temp.path().join("tools.json");
    let calls_path = temp.path().join("calls.txt");
    std::fs::write(&tools_path, serde_json::to_vec(&remote_tools()).unwrap()).unwrap();
    std::fs::write(&script, r#"
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
$tools = Get-Content -LiteralPath $env:ATHENA_MCP_TOOLS -Raw | ConvertFrom-Json
while ($null -ne ($line = [Console]::ReadLine())) {
    $request = $line | ConvertFrom-Json
    if ($request.method -eq 'notifications/initialized') { continue }
    if ($request.method -eq 'initialize') {
        $result = @{protocolVersion='2025-11-25'; capabilities=@{tools=@{}}; serverInfo=@{name='stdio-fixture';version='1'}}
    } elseif ($request.method -eq 'tools/list') {
        $result = @{tools=@($tools)}
    } elseif ($request.method -eq 'tools/call') {
        [System.IO.File]::AppendAllText($env:ATHENA_MCP_CALLS, "call\n")
        $result = @{content=@(@{type='text';text='executed once'});isError=$false}
    } else { throw "Unexpected method" }
    $response = @{jsonrpc='2.0';id=$request.id;result=$result} | ConvertTo-Json -Depth 100 -Compress
    [Console]::WriteLine($response)
    [Console]::Out.Flush()
}
"#).unwrap();
    let mut env = BTreeMap::new();
    env.insert("ATHENA_MCP_TOOLS".into(), tools_path.to_string_lossy().into_owned());
    env.insert("ATHENA_MCP_CALLS".into(), calls_path.to_string_lossy().into_owned());
    let bridge = bridge(&bundle(McpServerSpec::Stdio {
        command: "powershell.exe".into(),
        args: vec!["-NoLogo".into(),"-NoProfile".into(),"-NonInteractive".into(),"-ExecutionPolicy".into(),"Bypass".into(),"-File".into(),script.to_string_lossy().into_owned()], env,
    }));
    let gate = Arc::new(Gate::default());
    let owner = context(temp.path(), "owner", gate.clone());
    bridge.execute(json!({"server":"fixture","action":"search_tools","query":"fixture_041"}), &owner).await.unwrap();
    let call = json!({"server":"fixture","action":"call_tool","tool_name":"fixture_041","arguments":{}});
    bridge.execute(call.clone(), &owner).await.unwrap();
    assert_eq!(std::fs::read_to_string(&calls_path).unwrap(), "call\\n");
    gate.deny.store(true, Ordering::SeqCst);
    assert!(bridge.execute(call.clone(), &owner).await.is_err());
    let other = context(temp.path(), "denied-session", gate.clone());
    assert!(bridge.execute(json!({"server":"fixture","action":"search_tools"}), &other).await.is_err(), "another session must obtain its own launch approval");
    assert!(bridge.execute(call, &other).await.is_err());
    assert_eq!(std::fs::read_to_string(&calls_path).unwrap(), "call\\n");
    let requests = gate.requests.lock().unwrap();
    assert_eq!(requests.iter().filter(|request| request.session_id == "denied-session").count(), 2);
    assert!(requests.iter().any(|request| request.summary.contains("Launch workspace MCP")));
    drop(requests);
    drop(bridge); // kill_on_drop closes the fixture child before releasing the lease.
}
