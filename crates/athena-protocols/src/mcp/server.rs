//! MCP stdio endpoint. Only `rpc::write` writes to the supplied output stream.
use std::{path::PathBuf, sync::Arc, time::Duration};
use athena_contract::{ApprovalDecision, AthenaError, HarnessEvent, HarnessKernel, ModelTarget, StreamDelta, TaskPhase};
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::{io::{AsyncRead, AsyncWrite}, task::JoinSet, time::timeout};
use super::{client::PROTOCOL_VERSION, rpc::{self, RpcReader}};

pub async fn serve_stdio(kernel: Arc<dyn HarnessKernel>) -> Result<(), AthenaError> {
    serve(tokio::io::stdin(), tokio::io::stdout(), kernel).await
}

pub async fn serve<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(reader: R, mut writer: W, kernel: Arc<dyn HarnessKernel>) -> Result<(), AthenaError> {
    let mut reader = RpcReader::new(reader);
    let mut initialized = false;
    let mut eof = false;
    let mut requests = JoinSet::new();
    loop {
        tokio::select! {
            incoming = reader.next(), if !eof => {
                let message = match incoming {
                    Ok(Some(message)) => message,
                    Ok(None) => { eof = true; continue; },
                    Err(AthenaError::Serde(_)) => { rpc::write(&mut writer, &rpc::error(Value::Null, -32700, "Parse error")).await?; continue; },
                    Err(error) => return Err(error),
                };
                let id = message.get("id").cloned();
                if !rpc::validate_request(&message) {
                    rpc::write(&mut writer, &rpc::error(id.unwrap_or(Value::Null), -32600, "Invalid Request")).await?; continue;
                }
                let method = message["method"].as_str().unwrap_or_default();
                if method == "initialize" {
                    if let Some(id) = id {
                        initialized = true;
                        rpc::write(&mut writer, &rpc::success(id, json!({
                            "protocolVersion":PROTOCOL_VERSION, "capabilities":{"tools":{"listChanged":false}},
                            "serverInfo":{"name":"athena-harness","version":env!("CARGO_PKG_VERSION")}
                        }))).await?;
                    }
                    continue;
                }
                let Some(id) = id else { continue };
                if !initialized {
                    rpc::write(&mut writer, &rpc::error(id, -32002, "Initialize the MCP session first")).await?; continue;
                }
                match method {
                    "ping" => rpc::write(&mut writer, &rpc::success(id, json!({}))).await?,
                    "tools/list" => rpc::write(&mut writer, &rpc::success(id, json!({"tools":tool_definitions()}))).await?,
                    "tools/call" => {
                        if requests.len() >= 32 {
                            rpc::write(&mut writer, &rpc::error(id, -32000, "Too many concurrent requests")).await?; continue;
                        }
                        let kernel = kernel.clone();
                        let params = message.get("params").cloned().unwrap_or(Value::Null);
                        requests.spawn(async move {
                            let result = timeout(Duration::from_secs(300), call_tool(kernel, params)).await;
                            match result {
                                Ok(Ok(result)) => rpc::success(id, result),
                                Ok(Err(error)) => rpc::success(id, json!({"isError":true,"content":[{"type":"text","text":error.to_string()}]})),
                                Err(_) => rpc::error(id, -32000, "Task timed out after 300 seconds"),
                            }
                        });
                    }
                    _ => rpc::write(&mut writer, &rpc::error(id, -32601, "Method not found")).await?,
                }
            }
            completed = requests.join_next(), if !requests.is_empty() => {
                if let Some(completed) = completed {
                    let response = completed.map_err(|e| AthenaError::Protocol(format!("MCP request task failed: {e}")))?;
                    rpc::write(&mut writer, &response).await?;
                }
            }
            else => break,
        }
    }
    Ok(())
}

pub fn tool_definitions() -> Value {
    json!([
        {"name":"athena_delegate_task","description":"Delegate a task to an Athena model session. Resume using sessionId.",
         "inputSchema":{"type":"object","properties":{"prompt":{"type":"string"},"cwd":{"type":"string"},"sessionId":{"type":"string"},"model":{"type":"string"}},"required":["prompt"]}},
        {"name":"athena_search_sessions","description":"Search saved Athena sessions.","annotations":{"readOnlyHint":true},
         "inputSchema":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}},
        {"name":"athena_resolve_approval","description":"Resolve a queued Athena tool permission.",
         "inputSchema":{"type":"object","properties":{"sessionId":{"type":"string"},"requestId":{"type":"string"},"decision":{"type":"object","description":"ApprovalDecision: action allow_once, allow_prefix with prefix, or deny with optional feedback"}},"required":["sessionId","requestId","decision"]}}
    ])
}

fn required<'a>(args: &'a Value, name: &str) -> Result<&'a str, AthenaError> {
    args[name].as_str().filter(|s| !s.trim().is_empty()).ok_or_else(|| AthenaError::Protocol(format!("Missing nonempty {name}")))
}

async fn call_tool(kernel: Arc<dyn HarnessKernel>, params: Value) -> Result<Value, AthenaError> {
    let args = &params["arguments"];
    let result = match required(&params, "name")? {
        "athena_search_sessions" => serde_json::to_value(kernel.search_sessions(required(args, "query")?).await?)?,
        "athena_resolve_approval" => {
            let session = kernel.resume_session(required(args, "sessionId")?).await?;
            let decision: ApprovalDecision = serde_json::from_value(args["decision"].clone())?;
            session.resolve_approval(required(args, "requestId")?, decision).await?;
            json!({"resolved":true})
        }
        "athena_delegate_task" => {
            let prompt = required(args, "prompt")?.to_string();
            let session = if let Some(id) = args["sessionId"].as_str() { kernel.resume_session(id).await? } else {
                let mut target = ModelTarget::gpt_6_1_sol_default();
                if let Some(model) = args["model"].as_str() { target.model_id = model.into(); }
                let cwd = args["cwd"].as_str().map(PathBuf::from).unwrap_or(std::env::current_dir()?);
                kernel.create_session(cwd, target).await?
            };
            let mut stream = session.submit_prompt(prompt, TaskPhase::Implement).await?;
            let mut text = String::new();
            let mut approvals = Vec::new();
            while let Some(event) = stream.next().await {
                match event? {
                    HarnessEvent::StreamDelta { delta: StreamDelta::TextDelta { delta }, .. } => {
                        if text.len() + delta.len() > 1024 * 1024 { return Err(AthenaError::Protocol("Delegated task response exceeds 1 MiB".into())); }
                        text.push_str(&delta);
                    }
                    HarnessEvent::ApprovalQueued { request, .. } => approvals.push(request),
                    _ => {}
                }
            }
            json!({"sessionId":session.session_id(),"text":text,"pendingApprovals":approvals})
        }
        other => return Err(AthenaError::Protocol(format!("Unknown MCP tool {other}"))),
    };
    Ok(json!({"isError":false,"content":[{"type":"text","text":serde_json::to_string(&result)?}],"structuredContent":{"result":result}}))
}
