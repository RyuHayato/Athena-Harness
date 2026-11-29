use std::{collections::HashMap, path::PathBuf, sync::{atomic::{AtomicBool, Ordering}, Arc}, time::Duration};
use athena_contract::{AthenaError, HarnessEvent, HarnessKernel, HarnessSession, ModelTarget, StreamDelta, TaskPhase};
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::{io::{AsyncRead, AsyncWrite}, sync::Mutex, time::timeout};
use super::mcp::rpc::{self, RpcReader};

pub async fn serve_stdio(kernel: Arc<dyn HarnessKernel>) -> Result<(), AthenaError> { serve(tokio::io::stdin(), tokio::io::stdout(), kernel).await }
pub async fn serve<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(reader: R, mut writer: W, kernel: Arc<dyn HarnessKernel>) -> Result<(), AthenaError> {
    let mut input = RpcReader::new(reader); let mut initialized = false;
    let mut sessions: HashMap<String, Arc<dyn HarnessSession>> = HashMap::new();
    let cancelled: Arc<Mutex<HashMap<String, Arc<AtomicBool>>>> = Arc::new(Mutex::new(HashMap::new()));
    while let Some(message) = input.next().await? {
        if !rpc::validate_request(&message) { rpc::write(&mut writer, &rpc::error(message.get("id").cloned().unwrap_or(Value::Null), -32600, "Invalid Request")).await?; continue; }
        let id = message.get("id").cloned(); let method = message["method"].as_str().unwrap_or_default(); let params = message.get("params").cloned().unwrap_or_else(|| json!({}));
        if method == "initialize" {
            initialized = true; if let Some(id) = id { rpc::write(&mut writer, &rpc::success(id, json!({"protocolVersion":1,"capabilities":{"prompt":true,"cancel":true,"permissions":true},"agentInfo":{"name":"athena-harness","version":env!("CARGO_PKG_VERSION")}}))).await?; } continue;
        }
        let Some(id) = id else { if method == "exit" { break; } continue; };
        if !initialized { rpc::write(&mut writer, &rpc::error(id, -32002, "initialize must be called first")).await?; continue; }
        match method {
            "session/new" => { let cwd = params.get("cwd").or_else(|| params.get("workingDirectory")).and_then(Value::as_str).map(PathBuf::from).unwrap_or(std::env::current_dir()?); let mut target = ModelTarget::gpt_6_1_sol_default(); if let Some(model) = params.get("model").and_then(Value::as_str) { target.model_id = model.into(); } let session = kernel.create_session(cwd, target).await?; let sid = session.session_id().to_owned(); sessions.insert(sid.clone(), session); rpc::write(&mut writer, &rpc::success(id, json!({"sessionId":sid}))).await?; }
            "session/load" => { let sid = params.get("sessionId").and_then(Value::as_str).ok_or_else(|| AthenaError::Protocol("session/load requires sessionId".into()))?; let session = kernel.resume_session(sid).await?; sessions.insert(sid.into(), session); rpc::write(&mut writer, &rpc::success(id, json!({"sessionId":sid}))).await?; }
            "session/prompt" => {
                let sid = params.get("sessionId").and_then(Value::as_str).ok_or_else(|| AthenaError::Protocol("session/prompt requires sessionId".into()))?; let prompt = params.get("prompt").or_else(|| params.get("text")).and_then(Value::as_str).ok_or_else(|| AthenaError::Protocol("session/prompt requires prompt".into()))?; let Some(session) = sessions.get(sid).cloned() else { rpc::write(&mut writer, &rpc::error(id, -32004, "unknown session")).await?; continue; };
                let token = Arc::new(AtomicBool::new(false)); cancelled.lock().await.insert(sid.into(), token.clone()); let mut stream = timeout(Duration::from_secs(300), session.submit_prompt(prompt.into(), TaskPhase::Implement)).await.map_err(|_| AthenaError::Protocol("prompt setup timed out".into()))??;
                while let Some(event) = stream.next().await { if token.load(Ordering::Relaxed) { break; } let event = event?; if let Some(update) = event_to_update(sid, &event) { rpc::write(&mut writer, &rpc::notification("session/update", update)).await?; } }
                let stopped = token.load(Ordering::Relaxed); cancelled.lock().await.remove(sid); rpc::write(&mut writer, &rpc::success(id, json!({"sessionId":sid,"stopped":stopped}))).await?;
            }
            "session/cancel" => { let sid = params.get("sessionId").and_then(Value::as_str).ok_or_else(|| AthenaError::Protocol("session/cancel requires sessionId".into()))?; let map = cancelled.lock().await; if let Some(token) = map.get(sid) { token.store(true, Ordering::Relaxed); } rpc::write(&mut writer, &rpc::success(id, json!({"sessionId":sid,"cancelled":map.contains_key(sid)}))).await?; }
            "session/request_permission" | "session/permission" => rpc::write(&mut writer, &rpc::success(id, json!({"decision":params.get("decision").and_then(Value::as_str).unwrap_or("deny")}))).await?,
            "shutdown" => { rpc::write(&mut writer, &rpc::success(id, Value::Null)).await?; break; }
            _ => rpc::write(&mut writer, &rpc::error(id, -32601, format!("method not found: {method}"))).await?,
        }
    } Ok(())
}
fn event_to_update(session_id: &str, event: &HarnessEvent) -> Option<Value> {
    let (kind, data) = match event {
        HarnessEvent::StreamDelta { delta: StreamDelta::TextDelta { delta }, .. } => ("agent_message_chunk", json!({"text":delta})),
        HarnessEvent::StreamDelta { delta: StreamDelta::ThinkingDelta { delta, .. }, .. } => ("agent_thought_chunk", json!({"text":delta})),
        HarnessEvent::ToolStarted { tool_name, call_id, .. } => ("tool_call", json!({"callId":call_id,"name":tool_name,"status":"running"})),
        HarnessEvent::ToolCompleted { tool_name, call_id, is_error, duration_ms, .. } => { let status = if *is_error { "failed" } else { "completed" }; ("tool_call", json!({"callId":call_id,"name":tool_name,"status":status,"durationMs":duration_ms})) },
        HarnessEvent::Notice { message, .. } => ("notice", json!({"text":message})),
        HarnessEvent::ApprovalQueued { request, .. } => ("permission_request", json!({"requestId":request.id,"tool":request.tool_name,"summary":request.summary})),
        _ => return None,
    }; Some(json!({"sessionId":session_id,"update":{"sessionUpdate":kind,"data":data}}))
}
