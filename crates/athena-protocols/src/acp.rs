//! Agent Client Protocol (Zed ACP) stdio server.
//!
//! The read loop never blocks on a running turn: prompts execute in spawned
//! tasks that emit frames through a shared writer channel, while `serve`
//! multiplexes `input.next()` and `out_rx.recv()` in `tokio::select!`. That
//! keeps `W` free of `Send + 'static` bounds while keeping `session/cancel`
//! and `session/permission` immediately responsive during streaming.
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use athena_contract::{
    ApprovalDecision, AthenaError, HarnessEvent, HarnessKernel, HarnessSession, StreamDelta,
    TaskPhase,
};
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, Mutex, Notify},
    task::JoinHandle,
    time::timeout,
};

use super::mcp::rpc::{self, RpcReader};
use crate::{clarify, paths::{builtin_target_resolver, normalize_canonical_path, TargetResolver}};

pub async fn serve_stdio(kernel: Arc<dyn HarnessKernel>) -> Result<(), AthenaError> {
    serve(tokio::io::stdin(), tokio::io::stdout(), kernel).await
}

/// [`serve_stdio`] resolving `session/new` model names through `resolver`.
pub async fn serve_stdio_with_resolver(kernel: Arc<dyn HarnessKernel>, resolver: Arc<dyn TargetResolver>) -> Result<(), AthenaError> {
    serve_with_resolver(tokio::io::stdin(), tokio::io::stdout(), kernel, resolver).await
}

struct ActivePrompt {
    session: Arc<dyn HarnessSession>,
    token: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
    pending: Arc<Mutex<Vec<String>>>,
    handle: JoinHandle<()>,
}

async fn deny_pending(session: &Arc<dyn HarnessSession>, pending: &Arc<Mutex<Vec<String>>>) {
    let ids = std::mem::take(&mut *pending.lock().await);
    for id in ids {
        let _ = session
            .resolve_approval(
                &id,
                ApprovalDecision::Deny {
                    feedback: Some("cancelled via session/cancel".into()),
                },
            )
            .await;
    }
}

pub async fn serve<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: R,
    writer: W,
    kernel: Arc<dyn HarnessKernel>,
) -> Result<(), AthenaError> {
    serve_with_resolver(reader, writer, kernel, builtin_target_resolver()).await
}

pub async fn serve_with_resolver<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: R,
    mut writer: W,
    kernel: Arc<dyn HarnessKernel>,
    resolver: Arc<dyn TargetResolver>,
) -> Result<(), AthenaError> {
    let mut input = RpcReader::new(reader);
    let (out_tx, mut out_rx) = mpsc::channel::<Value>(256);
    let mut out_tx_holder = Some(out_tx);
    let mut initialized = false;
    let mut eof = false;
    let mut out_closed = false;
    let mut sessions: HashMap<String, Arc<dyn HarnessSession>> = HashMap::new();
    let active: Arc<Mutex<HashMap<String, ActivePrompt>>> = Arc::new(Mutex::new(HashMap::new()));

    loop {
        if eof && out_closed {
            break;
        }
        tokio::select! {
            outgoing = out_rx.recv(), if !out_closed => {
                match outgoing {
                    Some(frame) => rpc::write(&mut writer, &frame).await?,
                    None => { out_closed = true; }
                }
            }
            incoming = input.next(), if !eof => {
                let message = match incoming {
                    Ok(Some(message)) => message,
                    Ok(None) => {
                        eof = true;
                        // Drop our copy of out_tx so out_rx closes naturally once
                        // all in-flight prompt tasks finish emitting their frames.
                        out_tx_holder = None;
                        continue;
                    }
                    Err(AthenaError::Serde(_)) => {
                        rpc::write(&mut writer, &rpc::error(Value::Null, -32700, "Parse error")).await?;
                        continue;
                    }
                    Err(error) => {
                        let _ = rpc::write(&mut writer, &rpc::error(Value::Null, -32000, error.to_string())).await;
                        return Err(error);
                    }
                };
                if !rpc::validate_request(&message) {
                    rpc::write(&mut writer, &rpc::error(safe_id(message.get("id")), -32600, "Invalid Request")).await?;
                    continue;
                }
                let id = message.get("id").cloned();
                let method = message["method"].as_str().unwrap_or_default().to_owned();
                let params = message.get("params").cloned().unwrap_or_else(|| json!({}));
                if method == "initialize" {
                    initialized = true;
                    if let Some(id) = id {
                        rpc::write(&mut writer, &rpc::success(id, json!({
                            "protocolVersion": 1,
                            "capabilities": { "prompt": true, "cancel": true, "permissions": true },
                            "agentInfo": { "name": "athena-harness", "version": env!("CARGO_PKG_VERSION") }
                        }))).await?;
                    }
                    continue;
                }
                let Some(id) = id else {
                    if method == "exit" {
                        cancel_all_active(&active).await;
                        break;
                    }
                    if method == "session/cancel" {
                        if let Some(sid) = params.get("sessionId").and_then(Value::as_str) {
                            cancel_session(&active, sid).await;
                        }
                    }
                    continue;
                };
                if !initialized {
                    rpc::write(&mut writer, &rpc::error(id, -32002, "initialize must be called first")).await?;
                    continue;
                }
                match method.as_str() {
                    "session/new" => {
                        let cwd = params.get("cwd").or_else(|| params.get("workingDirectory")).and_then(Value::as_str)
                            .map(|raw| normalize_canonical_path(PathBuf::from(raw).as_path()).unwrap_or_else(|_| PathBuf::from(raw)))
                            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
                        let created = match resolver.resolve(params.get("model").and_then(Value::as_str), &cwd) {
                            Ok(target) => kernel.create_session(cwd, target).await,
                            Err(error) => Err(error),
                        };
                        match created {
                            Ok(session) => {
                                let sid = session.session_id().to_owned();
                                sessions.insert(sid.clone(), session);
                                rpc::write(&mut writer, &rpc::success(id, json!({"sessionId": sid}))).await?;
                            }
                            Err(error) => {
                                rpc::write(&mut writer, &rpc::error(id, -32000, error.to_string())).await?;
                            }
                        }
                    }
                    "session/load" => {
                        let Some(sid) = params.get("sessionId").and_then(Value::as_str).filter(|s| !s.trim().is_empty()).map(str::to_owned) else {
                            rpc::write(&mut writer, &rpc::error(id, -32602, "session/load requires sessionId")).await?;
                            continue;
                        };
                        match kernel.resume_session(&sid).await {
                            Ok(session) => {
                                sessions.insert(sid.clone(), session);
                                rpc::write(&mut writer, &rpc::success(id, json!({"sessionId": sid}))).await?;
                            }
                            Err(error) => {
                                rpc::write(&mut writer, &rpc::error(id, -32000, error.to_string())).await?;
                            }
                        }
                    }
                    "session/prompt" => {
                        let Some(sid) = params.get("sessionId").and_then(Value::as_str).filter(|s| !s.trim().is_empty()).map(str::to_owned) else {
                            rpc::write(&mut writer, &rpc::error(id, -32602, "session/prompt requires sessionId")).await?;
                            continue;
                        };
                        let Some(prompt) = prompt_text(&params) else {
                            rpc::write(&mut writer, &rpc::error(id, -32602, "session/prompt requires prompt")).await?;
                            continue;
                        };
                        let Some(session) = sessions.get(&sid).cloned() else {
                            rpc::write(&mut writer, &rpc::error(id, -32004, "unknown session")).await?;
                            continue;
                        };
                        if active.lock().await.contains_key(&sid) {
                            rpc::write(&mut writer, &rpc::error(id, -32000, "a prompt is already running for this session")).await?;
                            continue;
                        }
                        let Some(task_tx) = out_tx_holder.clone() else {
                            rpc::write(&mut writer, &rpc::error(id, -32000, "server is shutting down")).await?;
                            continue;
                        };
                        let token = Arc::new(AtomicBool::new(false));
                        let cancel_notify = Arc::new(Notify::new());
                        let pending: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
                        let active_map = active.clone();
                        let handle = tokio::spawn(run_prompt(
                            session.clone(),
                            sid.clone(),
                            prompt,
                            token.clone(),
                            cancel_notify.clone(),
                            pending.clone(),
                            active_map,
                            id,
                            task_tx,
                        ));
                        active.lock().await.insert(
                            sid,
                            ActivePrompt {
                                session,
                                token,
                                cancel_notify,
                                pending,
                                handle,
                            },
                        );
                    }
                    "session/cancel" => {
                        let Some(sid) = params.get("sessionId").and_then(Value::as_str).filter(|s| !s.trim().is_empty()).map(str::to_owned) else {
                            rpc::write(&mut writer, &rpc::error(id, -32602, "session/cancel requires sessionId")).await?;
                            continue;
                        };
                        let cancelled = cancel_session(&active, &sid).await;
                        rpc::write(&mut writer, &rpc::success(id, json!({"sessionId": sid, "cancelled": cancelled}))).await?;
                    }
                    "session/request_permission" | "session/permission" => {
                        let Some(request_id) = params
                            .get("requestId")
                            .or_else(|| params.get("id"))
                            .and_then(Value::as_str)
                            .filter(|s| !s.trim().is_empty())
                            .map(str::to_owned)
                        else {
                            rpc::write(&mut writer, &rpc::error(id, -32602, "session/permission requires requestId")).await?;
                            continue;
                        };
                        let decision = match parse_decision(&params) {
                            Ok(decision) => decision,
                            Err(msg) => {
                                rpc::write(&mut writer, &rpc::error(id, -32602, msg)).await?;
                                continue;
                            }
                        };
                        let session = if let Some(sid) = params.get("sessionId").and_then(Value::as_str) {
                            sessions.get(sid).cloned()
                        } else {
                            active.lock().await.values().next().map(|p| p.session.clone())
                        };
                        let Some(session) = session else {
                            rpc::write(&mut writer, &rpc::error(id, -32004, "unknown session")).await?;
                            continue;
                        };
                        match session.resolve_approval(&request_id, decision.clone()).await {
                            Ok(()) => {
                                let guard = active.lock().await;
                                for prompt in guard.values() {
                                    prompt.pending.lock().await.retain(|queued| queued != &request_id);
                                }
                                let decision_label = params
                                    .get("decision")
                                    .and_then(Value::as_str)
                                    .map(str::to_owned)
                                    .unwrap_or_else(|| match &decision {
                                        ApprovalDecision::AllowOnce => "allow_once".into(),
                                        ApprovalDecision::AllowPrefix { .. } => "allow_prefix".into(),
                                        ApprovalDecision::Deny { .. } => "deny".into(),
                                    });
                                rpc::write(&mut writer, &rpc::success(id, json!({
                                    "resolved": true,
                                    "requestId": request_id,
                                    "decision": decision_label
                                }))).await?;
                            }
                            Err(error) => {
                                rpc::write(&mut writer, &rpc::error(id, -32000, error.to_string())).await?;
                            }
                        }
                    }
                    "shutdown" => {
                        cancel_all_active(&active).await;
                        rpc::write(&mut writer, &rpc::success(id, Value::Null)).await?;
                        break;
                    }
                    other => {
                        rpc::write(&mut writer, &rpc::error(id, -32601, format!("method not found: {other}"))).await?;
                    }
                }
            }
            else => break,
        }
    }
    Ok(())
}

async fn cancel_session(active: &Arc<Mutex<HashMap<String, ActivePrompt>>>, sid: &str) -> bool {
    let entry = active.lock().await.get(sid).map(|p| {
        (
            p.session.clone(),
            p.token.clone(),
            p.cancel_notify.clone(),
            p.pending.clone(),
        )
    });
    if let Some((session, token, notify, pending)) = entry {
        token.store(true, Ordering::SeqCst);
        // Stop the runtime turn itself (provider stream, running tools and any
        // clarification continuation), not only this server's event pump.
        let _ = session.cancel().await;
        deny_pending(&session, &pending).await;
        notify.notify_waiters();
        true
    } else {
        false
    }
}

async fn cancel_all_active(active: &Arc<Mutex<HashMap<String, ActivePrompt>>>) {
    let entries: Vec<ActivePrompt> = active.lock().await.drain().map(|(_, v)| v).collect();
    for entry in entries {
        entry.token.store(true, Ordering::SeqCst);
        let _ = entry.session.cancel().await;
        deny_pending(&entry.session, &entry.pending).await;
        entry.cancel_notify.notify_waiters();
        entry.handle.abort();
    }
}

fn safe_id(id: Option<&Value>) -> Value {
    match id {
        Some(value) if value.is_null() || value.is_string() || value.is_number() => value.clone(),
        _ => Value::Null,
    }
}

/// Accepts a plain string (`prompt` or `text`) or Zed ACP content-block arrays
/// such as `[{"type":"text","text":"..."}]`.
fn prompt_text(params: &Value) -> Option<String> {
    let value = params.get("prompt").or_else(|| params.get("text"))?;
    if let Some(text) = value.as_str() {
        return (!text.trim().is_empty()).then(|| text.to_owned());
    }
    if let Some(blocks) = value.as_array() {
        let chunks: Vec<&str> = blocks
            .iter()
            .filter(|block| {
                block
                    .get("type")
                    .and_then(Value::as_str)
                    .is_none_or(|kind| kind == "text")
            })
            .filter_map(|block| block.get("text").and_then(Value::as_str))
            .filter(|chunk| !chunk.is_empty())
            .collect();
        if !chunks.is_empty() {
            return Some(chunks.join("\n"));
        }
    }
    None
}

fn parse_decision(params: &Value) -> Result<ApprovalDecision, String> {
    let value = params.get("decision").cloned().unwrap_or_else(|| json!("deny"));
    if let Some(action) = value.as_str() {
        let normalized = action.trim().to_ascii_lowercase().replace('-', "_");
        return match normalized.as_str() {
            "allow" | "allowonce" | "allow_once" | "allow_always" => Ok(ApprovalDecision::AllowOnce),
            "allowprefix" | "allow_prefix" => {
                let prefix = params
                    .get("prefix")
                    .and_then(Value::as_str)
                    .filter(|p| !p.trim().is_empty())
                    .ok_or_else(|| "allow_prefix requires a nonempty `prefix`".to_owned())?;
                Ok(ApprovalDecision::AllowPrefix {
                    prefix: prefix.to_owned(),
                })
            }
            "deny" | "deny_once" | "reject" | "cancelled" => Ok(ApprovalDecision::Deny {
                feedback: params
                    .get("feedback")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            }),
            other => Err(format!("invalid permission decision `{other}`")),
        };
    }
    serde_json::from_value::<ApprovalDecision>(value)
        .map_err(|error| format!("invalid permission decision: {error}"))
}

#[allow(clippy::too_many_arguments)]
async fn run_prompt(
    session: Arc<dyn HarnessSession>,
    sid: String,
    prompt: String,
    token: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
    pending: Arc<Mutex<Vec<String>>>,
    active_map: Arc<Mutex<HashMap<String, ActivePrompt>>>,
    id: Value,
    tx: mpsc::Sender<Value>,
) {
    let outcome: Result<(), AthenaError> = async {
        let setup = tokio::select! {
            _ = cancel_notify.notified() => return Ok(()),
            res = timeout(Duration::from_secs(300), session.submit_prompt(prompt, TaskPhase::Implement)) => res,
        };
        let mut stream = setup.map_err(|_| AthenaError::Protocol("prompt setup timed out".into()))??;
        loop {
            if token.load(Ordering::SeqCst) {
                break;
            }
            let next_item = tokio::select! {
                _ = cancel_notify.notified() => break,
                item = stream.next() => item,
            };
            let Some(event) = next_item else { break };
            let event = event?;
            match &event {
                HarnessEvent::ApprovalQueued { request, .. } => {
                    pending.lock().await.push(request.id.clone());
                }
                HarnessEvent::ApprovalResolved { request_id, .. } => {
                    pending.lock().await.retain(|queued| queued != request_id);
                }
                _ => {}
            }
            if let Some(update) = event_to_update(&sid, &event) {
                if tx.send(rpc::notification("session/update", update)).await.is_err() {
                    break;
                }
            }
        }
        Ok(())
    }
    .await;

    let stopped = token.load(Ordering::SeqCst);
    if stopped {
        deny_pending(&session, &pending).await;
    }
    // A turn that paused on a durable question ended its stream normally; say
    // so explicitly instead of letting the client read it as a finished task.
    let clarification = match (&outcome, stopped) {
        (Ok(()), false) => clarify::pending_question(session.as_ref()).await.ok().flatten(),
        _ => None,
    };
    active_map.lock().await.remove(&sid);
    let stop_reason = if stopped { "cancelled" } else { "end_turn" };
    let frame = match outcome {
        Ok(()) => {
            let mut result = json!({"sessionId": sid, "stopped": stopped, "stopReason": stop_reason});
            if let Some(question) = &clarification {
                result["clarificationRequired"] = json!(true);
                result["clarification"] = clarify::question_json(question);
            }
            rpc::success(id, result)
        }
        Err(error) => rpc::error(id, -32000, error.to_string()),
    };
    let _ = tx.send(frame).await;
}

fn event_to_update(session_id: &str, event: &HarnessEvent) -> Option<Value> {
    let (kind, data) = match event {
        HarnessEvent::StreamDelta {
            delta: StreamDelta::TextDelta { delta },
            ..
        } => ("agent_message_chunk", json!({"text": delta})),
        HarnessEvent::StreamDelta {
            delta: StreamDelta::ThinkingDelta { delta, .. },
            ..
        } => ("agent_thought_chunk", json!({"text": delta})),
        HarnessEvent::ToolStarted {
            tool_name, call_id, ..
        } => (
            "tool_call",
            json!({"callId": call_id, "name": tool_name, "status": "running"}),
        ),
        HarnessEvent::ToolCompleted {
            tool_name,
            call_id,
            is_error,
            duration_ms,
            ..
        } => {
            let status = if *is_error { "failed" } else { "completed" };
            (
                "tool_call",
                json!({"callId": call_id, "name": tool_name, "status": status, "durationMs": duration_ms}),
            )
        }
        HarnessEvent::Notice { .. } if clarify::notice_question(event, session_id).is_some() => {
            let question = clarify::notice_question(event, session_id)?;
            ("clarification_request", clarify::question_json(&question))
        }
        HarnessEvent::Notice { message, .. } => ("notice", json!({"text": message})),
        HarnessEvent::ApprovalQueued { request, .. } => (
            "permission_request",
            json!({
                "requestId": request.id,
                "tool": request.tool_name,
                "summary": request.summary,
                "commandOrPath": request.command_or_path,
                "prefixRuleCandidate": request.prefix_rule_candidate
            }),
        ),
        _ => return None,
    };
    Some(json!({"sessionId": session_id, "update": {"sessionUpdate": kind, "data": data}}))
}
