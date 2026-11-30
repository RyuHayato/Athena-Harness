//! Replay persisted turns and events into training rollouts and engineering audits.
use crate::store::EventStore;
use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, HarnessEvent, StreamDelta, TrajectoryFormat,
    TurnRole,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

#[derive(Deserialize)]
struct EventEnvelope {
    event: HarnessEvent,
}

pub(crate) async fn export(
    store: &EventStore,
    session_id: &str,
    format: TrajectoryFormat,
) -> Result<String, AthenaError> {
    let (cwd, title) = store
        .session_details(session_id)
        .await?
        .ok_or_else(|| AthenaError::Storage(format!("unknown session {session_id}")))?;
    let turns = store.turns(session_id).await?;
    let event_jsonl = store.export_jsonl(session_id).await?;
    let events = event_jsonl
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str::<EventEnvelope>(line).map(|e| e.event))
        .collect::<Result<Vec<_>, _>>()?;
    match format {
        TrajectoryFormat::AtroposJsonl => atropos(session_id, &turns, &events),
        TrajectoryFormat::OpenhandsJsonl => openhands(session_id, &turns, &events),
        TrajectoryFormat::Markdown => Ok(markdown(
            session_id,
            &title,
            &cwd.to_string_lossy(),
            &turns,
            &events,
        )),
    }
}

/// Like [`export`], but with high-confidence credentials redacted so the
/// export is safe to share outside the workspace audit trail.
pub(crate) async fn export_redacted(
    store: &EventStore,
    session_id: &str,
    format: TrajectoryFormat,
) -> Result<String, AthenaError> {
    let exported = export(store, session_id, format).await?;
    Ok(redact_high_confidence_secrets(&exported))
}

/// Regex replacements for high-confidence credential shapes: `sk-…` API keys,
/// `ant-api…` tokens, GitHub `ghp_…` personal access tokens, and `AKIA…`
/// AWS access key ids.
fn secret_patterns() -> &'static [regex::Regex] {
    static PATTERNS: std::sync::OnceLock<Vec<regex::Regex>> = std::sync::OnceLock::new();
    PATTERNS.get_or_init(|| {
        [
            r"\bsk-[A-Za-z0-9_-]{8,}",
            r"\bant-api[A-Za-z0-9_-]{6,}",
            r"\bghp_[A-Za-z0-9]{16,}\b",
            r"\bAKIA[A-Z0-9]{16}\b",
        ]
        .iter()
        .map(|pattern| {
            regex::Regex::new(pattern).expect("static credential pattern compiles")
        })
        .collect()
    })
}

/// Replace high-confidence credential tokens with `[REDACTED]`.
pub(crate) fn redact_high_confidence_secrets(text: &str) -> String {
    let mut out = text.to_owned();
    for pattern in secret_patterns() {
        out = pattern.replace_all(&out, "[REDACTED]").into_owned();
    }
    out
}

/// Step-level latency, cache, recovery, and checkpoint analytics.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Analytics {
    pub tool_calls: usize,
    /// Tool calls that errored and were later followed by a successful call of
    /// the same tool — the failed->recovered chains.
    pub recovered_chains: usize,
    pub total_duration_ms: u64,
    pub cache_hit_percent: f64,
    pub checkpoint_count: usize,
}

fn analytics(events: &[HarnessEvent]) -> Analytics {
    let mut tool_calls = 0usize;
    let mut recovered_chains = 0usize;
    let mut total_duration_ms = 0u64;
    let mut checkpoint_count = 0usize;
    let mut errored_tools: HashMap<&str, bool> = HashMap::new();
    let (mut input, mut cached) = (0u64, 0u64);
    for event in events {
        match event {
            HarnessEvent::ToolCompleted {
                tool_name,
                is_error,
                duration_ms,
                ..
            } => {
                tool_calls += 1;
                total_duration_ms = total_duration_ms.saturating_add(*duration_ms);
                let seen_error = errored_tools.entry(tool_name.as_str()).or_default();
                if *is_error {
                    *seen_error = true;
                } else if *seen_error {
                    recovered_chains += 1;
                    *seen_error = false;
                }
            }
            HarnessEvent::CheckpointCreated { .. } => checkpoint_count += 1,
            HarnessEvent::StreamDelta {
                delta:
                    StreamDelta::Usage {
                        input_tokens,
                        cached_input_tokens,
                        ..
                    },
                ..
            } => {
                input = input.saturating_add(*input_tokens);
                cached = cached.saturating_add(*cached_input_tokens);
            }
            _ => {}
        }
    }
    let cache_hit_percent = if input == 0 {
        0.0
    } else {
        ((cached as f64 / input as f64) * 100.0 * 10.0).round() / 10.0
    };
    Analytics {
        tool_calls,
        recovered_chains,
        total_duration_ms,
        cache_hit_percent,
        checkpoint_count,
    }
}

/// A rollout is one JSONL record containing the complete active conversation.
/// Tool result blocks become separate OpenAI messages, preserving each call ID.
fn atropos(
    session_id: &str,
    turns: &[ConversationTurn],
    events: &[HarnessEvent],
) -> Result<String, AthenaError> {
    let mut messages = Vec::new();
    let mut tool_calls = Vec::new();
    let mut reasoning = Vec::new();
    for turn in turns {
        let mut content = Vec::new();
        let mut calls = Vec::new();
        let mut thoughts = Vec::new();
        let mut results = Vec::new();
        let mut compactions = Vec::new();
        for block in &turn.blocks {
            match block {
                ContentBlock::Text { text, .. } => content.push(text.as_str()),
                ContentBlock::Thinking { text, signature } => {
                    thoughts.push(text.as_str());
                    reasoning.push(json!({"turn_id":turn.id,"text":text,"signature":signature}));
                }
                ContentBlock::EncryptedReasoning { encrypted_content } => {
                    reasoning
                        .push(json!({"turn_id":turn.id,"encrypted_content":encrypted_content}));
                }
                ContentBlock::Compaction { payload, signature } => {
                    compactions.push(json!({"payload":payload,"signature":signature}));
                }
                ContentBlock::ToolUse { id, name, args } => {
                    let call = json!({
                        "id":id,"type":"function",
                        "function":{"name":name,"arguments":serde_json::to_string(args)?}
                    });
                    tool_calls
                        .push(json!({"turn_id":turn.id,"id":id,"name":name,"arguments":args}));
                    calls.push(call);
                }
                ContentBlock::ToolResult {
                    tool_call_id,
                    tool_name,
                    content,
                    is_error,
                    ..
                } => {
                    results.push(json!({
                        "role":"tool","tool_call_id":tool_call_id,"name":tool_name,
                        "content":content,"is_error":is_error
                    }));
                }
            }
        }
        // The model's tool-call message must be followed immediately by all
        // corresponding tool results. Loop-breaker advice shares their native
        // turn, but becomes a developer message only after the results.
        if turn.role == TurnRole::Tool {
            messages.append(&mut results);
        }
        if turn.role != TurnRole::Tool
            || !content.is_empty()
            || !thoughts.is_empty()
            || !compactions.is_empty()
        {
            // Runtime advisory text in a tool turn has no call ID. Preserve it
            // as developer guidance rather than creating an invalid tool message.
            let role = if turn.role == TurnRole::Tool {
                "developer"
            } else {
                role(turn.role)
            };
            let mut message = json!({"role":role,"content":content.join("\n")});
            if !calls.is_empty() {
                message["tool_calls"] = json!(calls);
            }
            if !thoughts.is_empty() {
                message["reasoning_content"] = json!(thoughts.join(""));
            }
            if !compactions.is_empty() {
                message["context_compactions"] = json!(compactions);
            }
            messages.push(message);
        }
        messages.extend(results);
    }
    let verification = verification_status(turns, events);
    let rollout = json!({
        "session_id":session_id,"messages":messages,"tool_calls":tool_calls,
        "reasoning":reasoning,"verification_passed":verification == Some(true),
        "verification_status":verification_label(verification),
        "verification_scope":"protected_files_gate",
        "usage":usage(events),"usage_scope":"session_lifetime",
    });
    Ok(format!("{}\n", serde_json::to_string(&rollout)?))
}

fn usage(events: &[HarnessEvent]) -> Value {
    let (mut input, mut cached, mut output, mut cost) = (0u64, 0u64, 0u64, 0.0);
    for event in events {
        if let HarnessEvent::StreamDelta {
            delta:
                StreamDelta::Usage {
                    input_tokens,
                    output_tokens,
                    cached_input_tokens,
                    cost_usd,
                },
            ..
        } = event
        {
            input = input.saturating_add(*input_tokens);
            cached = cached.saturating_add(*cached_input_tokens);
            output = output.saturating_add(*output_tokens);
            cost += cost_usd;
        }
    }
    json!({"input_tokens":input,"cached_input_tokens":cached,"output_tokens":output,"cost_usd":cost})
}

/// Verification is evidence based: a final answer alone is not proof that a
/// compiler, tests, or even the protected-file gate ran.
fn verification_status(turns: &[ConversationTurn], events: &[HarnessEvent]) -> Option<bool> {
    let active_head = turns.last()?;
    let mut event_head: Option<&ConversationTurn> = None;
    let mut status = None;
    for event in events {
        match event {
            HarnessEvent::TurnAppended { turn, .. } => {
                event_head = Some(turn);
                // Any continuation needs fresh evidence. This also prevents a
                // pass on an abandoned head from surviving undo or a new branch.
                status = None;
            }
            HarnessEvent::VerificationFailed { .. } => {
                status = event_head
                    .filter(|turn| turn.id == active_head.id)
                    .map(|_| false);
            }
            HarnessEvent::Notice { message, .. } if message == "Verification passed." => {
                status = event_head
                    .filter(|turn| turn.id == active_head.id && turn.role == TurnRole::Assistant)
                    .filter(|turn| {
                        !turn
                            .blocks
                            .iter()
                            .any(|block| matches!(block, ContentBlock::ToolUse { .. }))
                    })
                    .map(|_| true);
            }
            HarnessEvent::ToolStarted { .. }
            | HarnessEvent::StreamDelta { .. }
            | HarnessEvent::CheckpointCreated { .. }
            | HarnessEvent::SessionStarted { .. } => status = None,
            HarnessEvent::Notice { message, .. }
                if message.starts_with("Session failed:")
                    || message.starts_with("Stopped after reaching") =>
            {
                status = None
            }
            _ => {}
        }
    }
    status
}

fn verification_label(status: Option<bool>) -> &'static str {
    match status {
        Some(true) => "passed",
        Some(false) => "failed",
        None => "not recorded",
    }
}

fn role(role: TurnRole) -> &'static str {
    match role {
        TurnRole::System => "system",
        TurnRole::Developer => "developer",
        TurnRole::User => "user",
        TurnRole::Assistant => "assistant",
        TurnRole::Tool => "tool",
    }
}

/// OpenHands-style events retain action/observation envelopes and causal IDs.
/// Persisted turns supply complete text; streaming text is not emitted twice.
fn openhands(
    session_id: &str,
    turns: &[ConversationTurn],
    events: &[HarnessEvent],
) -> Result<String, AthenaError> {
    let mut out = Vec::new();
    let mut causes = HashMap::new();
    let persisted_turns: HashSet<_> = events
        .iter()
        .filter_map(|e| match e {
            HarnessEvent::TurnAppended { turn, .. } => Some(turn.id.as_str()),
            _ => None,
        })
        .collect();
    // Fork inherits its ancestry as turns, then records new events of its own.
    // Retain that prefix even after the fork has received another prompt.
    for turn in turns
        .iter()
        .take_while(|turn| !persisted_turns.contains(turn.id.as_str()))
    {
        openhands_turn(turn, &mut out, &mut causes);
    }
    for event in events {
        match event {
            HarnessEvent::TurnAppended { turn, .. } => openhands_turn(turn, &mut out, &mut causes),
            HarnessEvent::StreamDelta {
                delta: StreamDelta::Usage { .. },
                timestamp,
                ..
            } => {
                out.push(json!({"observation":"usage","source":"environment","timestamp":timestamp,"content":"","extras":event}));
            }
            HarnessEvent::StreamDelta { .. } => {}
            HarnessEvent::ApprovalQueued { request, timestamp } => {
                out.push(json!({"action":"request_approval","source":"agent","timestamp":timestamp,"args":request}));
            }
            HarnessEvent::ApprovalResolved {
                request_id,
                decision,
                timestamp,
            } => {
                out.push(json!({"observation":"approval","source":"environment","timestamp":timestamp,"content":"","extras":{"request_id":request_id,"decision":decision}}));
            }
            HarnessEvent::CheckpointCreated {
                shadow_commit_sha,
                turn_id,
                timestamp,
                ..
            } => {
                out.push(json!({"observation":"checkpoint","source":"environment","timestamp":timestamp,"content":shadow_commit_sha,"extras":{"turn_id":turn_id}}));
            }
            HarnessEvent::VerificationFailed {
                reason,
                tampered_files,
                timestamp,
                ..
            } => {
                out.push(json!({"observation":"verification","source":"environment","timestamp":timestamp,"content":reason,"extras":{"passed":false,"tampered_files":tampered_files}}));
            }
            HarnessEvent::Notice {
                message, timestamp, ..
            } => {
                out.push(json!({"observation":"info","source":"environment","timestamp":timestamp,"content":message}));
            }
            HarnessEvent::ToolStarted {
                call_id,
                tool_name,
                timestamp,
                ..
            } => {
                out.push(json!({"observation":"tool_status","source":"environment","timestamp":timestamp,"content":"started","extras":{"tool_call_id":call_id,"tool_name":tool_name}}));
            }
            HarnessEvent::ToolCompleted {
                call_id,
                tool_name,
                is_error,
                duration_ms,
                timestamp,
                ..
            } => {
                out.push(json!({"observation":"tool_status","source":"environment","timestamp":timestamp,"content":"completed","extras":{"tool_call_id":call_id,"tool_name":tool_name,"is_error":is_error,"duration_ms":duration_ms}}));
            }
            HarnessEvent::SessionStarted { cwd, timestamp, .. } => {
                out.push(json!({"observation":"state","source":"environment","timestamp":timestamp,"content":"session_started","extras":{"cwd":cwd}}));
            }
        }
    }
    let mut jsonl = String::new();
    for (id, mut event) in out.into_iter().enumerate() {
        event["id"] = json!(id);
        event["session_id"] = json!(session_id);
        jsonl.push_str(&serde_json::to_string(&event)?);
        jsonl.push('\n');
    }
    Ok(jsonl)
}

fn openhands_turn(
    turn: &ConversationTurn,
    out: &mut Vec<Value>,
    causes: &mut HashMap<String, usize>,
) {
    let source = match turn.role {
        TurnRole::Assistant => "agent",
        TurnRole::User => "user",
        _ => "environment",
    };
    for block in &turn.blocks {
        let mut event = match block {
            ContentBlock::Text { text, .. } => {
                json!({"action":"message","source":source,"args":{"content":text},"role":role(turn.role)})
            }
            ContentBlock::Thinking { text, signature } => {
                json!({"action":"think","source":"agent","args":{"thought":text,"signature":signature}})
            }
            ContentBlock::EncryptedReasoning { encrypted_content } => {
                json!({"observation":"reasoning","source":"agent","content":"","extras":{"encrypted_content":encrypted_content}})
            }
            ContentBlock::Compaction { payload, signature } => {
                json!({"observation":"context","source":"environment","content":payload,"extras":{"signature":signature}})
            }
            ContentBlock::ToolUse { id, name, args } => {
                causes.insert(id.clone(), out.len());
                json!({"action":tool_action(name),"source":"agent","args":args,"tool_call_id":id,"tool_name":name})
            }
            ContentBlock::ToolResult {
                tool_call_id,
                tool_name,
                content,
                is_error,
                ..
            } => {
                json!({"observation":tool_action(tool_name),"source":"environment","content":content,"cause":causes.get(tool_call_id),"extras":{"tool_call_id":tool_call_id,"tool_name":tool_name,"is_error":is_error}})
            }
        };
        event["timestamp"] = json!(turn.created_at);
        event["turn_id"] = json!(turn.id);
        out.push(event);
    }
}

fn tool_action(name: &str) -> &'static str {
    match name {
        "shell" | "exec_command" | "run_command" => "run",
        "read_file" => "read",
        "write_file" => "write",
        "apply_patch" | "str_replace" | "hashline_edit" => "edit",
        _ => "call_tool",
    }
}

fn markdown(
    session_id: &str,
    title: &str,
    cwd: &str,
    turns: &[ConversationTurn],
    events: &[HarnessEvent],
) -> String {
    let stats = analytics(events);
    let mut out = format!("# Engineering trajectory audit\n\nSession: {session_id}\n\nTitle: {title}\n\nWorkspace: {cwd}\n\nVerification status: {}\n\nVerification scope: protected file integrity\n\nTool calls: {}\nFailed-then-recovered tool chains: {}\nTotal tool duration ms: {}\nCache hit percent: {:.1}\nCheckpoint count: {}\n\n## Turns\n", verification_label(verification_status(turns, events)), stats.tool_calls, stats.recovered_chains, stats.total_duration_ms, stats.cache_hit_percent, stats.checkpoint_count);
    for (index, turn) in turns.iter().enumerate() {
        out.push_str(&format!(
            "\n### Turn {}: {}\n\nID: {} | {}\n",
            index + 1,
            role(turn.role),
            turn.id,
            turn.created_at
        ));
        for block in &turn.blocks {
            match block {
                ContentBlock::Text { text, .. } => fenced(&mut out, "", text),
                ContentBlock::Thinking { text, .. } => {
                    out.push_str("\nReasoning:\n");
                    fenced(&mut out, "", text);
                }
                ContentBlock::EncryptedReasoning { encrypted_content } => {
                    out.push_str("\nEncrypted reasoning (opaque):\n");
                    fenced(&mut out, "", encrypted_content);
                }
                ContentBlock::Compaction { payload, .. } => {
                    out.push_str("\nContext compaction:\n");
                    fenced(&mut out, "", payload);
                }
                ContentBlock::ToolUse { id, name, args } => {
                    out.push_str(&format!("\nTool call: {name} ({id})\n"));
                    fenced(&mut out, "json", &args.to_string());
                }
                ContentBlock::ToolResult {
                    tool_call_id,
                    tool_name,
                    content,
                    is_error,
                    ..
                } => {
                    out.push_str(&format!(
                        "\nTool result: {tool_name} ({tool_call_id}); error: {is_error}\n"
                    ));
                    fenced(&mut out, "", content);
                }
            }
        }
    }
    out.push_str("\n## Tool calls\n");
    for event in events {
        if let HarnessEvent::ToolCompleted {
            call_id,
            tool_name,
            is_error,
            duration_ms,
            timestamp,
            ..
        } = event
        {
            out.push_str(&format!(
                "\n- {timestamp}: {tool_name} ({call_id}), {duration_ms} ms, error: {is_error}\n"
            ));
        }
    }
    out.push_str("\n## Checkpoints\n");
    for event in events {
        if let HarnessEvent::CheckpointCreated {
            shadow_commit_sha,
            turn_id,
            timestamp,
            ..
        } = event
        {
            out.push_str(&format!(
                "\n- {timestamp}: {shadow_commit_sha} (turn {turn_id})\n"
            ));
        }
    }
    out.push_str("\n## Approvals\n");
    for event in events {
        match event {
            HarnessEvent::ApprovalQueued { request, timestamp } => {
                out.push_str(&format!(
                    "\n- {timestamp}: queued {} for {}: {}\n",
                    request.id, request.tool_name, request.summary
                ));
                fenced(&mut out, "", &request.command_or_path);
            }
            HarnessEvent::ApprovalResolved {
                request_id,
                decision,
                timestamp,
            } => out.push_str(&format!(
                "\n- {timestamp}: resolved {request_id}: {decision:?}\n"
            )),
            _ => {}
        }
    }
    out.push_str("\n## Verification and notices\n");
    for event in events {
        match event {
            HarnessEvent::VerificationFailed {
                reason,
                tampered_files,
                timestamp,
                ..
            } => {
                out.push_str(&format!("\n- {timestamp}: verification failed: {reason}\n"));
                for path in tampered_files {
                    out.push_str(&format!("  - {path}\n"));
                }
            }
            HarnessEvent::Notice {
                message, timestamp, ..
            } => out.push_str(&format!("\n- {timestamp}: {message}\n")),
            _ => {}
        }
    }
    out.push_str("\n## Usage\n\nScope: session lifetime (including abandoned or undone turns).\n");
    fenced(&mut out, "json", &usage(events).to_string());
    out
}

fn fenced(out: &mut String, language: &str, content: &str) {
    let longest = content.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    let fence = "`".repeat(longest.max(2) + 1);
    out.push_str(&format!("\n{fence}{language}\n{content}\n{fence}\n"));
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{ApprovalDecision, ApprovalRequest};
    use chrono::Utc;

    fn turn(
        id: &str,
        parent: Option<&str>,
        role: TurnRole,
        blocks: Vec<ContentBlock>,
    ) -> ConversationTurn {
        ConversationTurn {
            id: id.into(),
            parent_id: parent.map(str::to_owned),
            role,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }
    fn text(content: &str) -> ContentBlock {
        ContentBlock::Text {
            text: content.into(),
            cache_control: None,
        }
    }
    async fn append_turn(store: &EventStore, turn: ConversationTurn) {
        store.append_turn("s", turn.clone()).await.unwrap();
        store
            .append_event(HarnessEvent::TurnAppended {
                session_id: "s".into(),
                turn,
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
    }
    async fn notice(store: &EventStore, message: &str) {
        store
            .append_event(HarnessEvent::Notice {
                session_id: "s".into(),
                message: message.into(),
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
    }
    async fn fixture() -> (tempfile::TempDir, EventStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = EventStore::open(dir.path().join("trajectory.sqlite")).unwrap();
        store
            .create_session("s", dir.path(), "Export test")
            .await
            .unwrap();
        append_turn(
            &store,
            turn("u1", None, TurnRole::User, vec![text("inspect and edit")]),
        )
        .await;
        append_turn(
            &store,
            turn(
                "a1",
                Some("u1"),
                TurnRole::Assistant,
                vec![
                    ContentBlock::Thinking {
                        text: "inspect before editing".into(),
                        signature: Some("sig".into()),
                    },
                    ContentBlock::EncryptedReasoning {
                        encrypted_content: "opaque".into(),
                    },
                    ContentBlock::ToolUse {
                        id: "call-read".into(),
                        name: "read_file".into(),
                        args: json!({"path":"main.rs"}),
                    },
                    ContentBlock::ToolUse {
                        id: "call-write".into(),
                        name: "write_file".into(),
                        args: json!({"path":"main.rs","content":"fixed"}),
                    },
                ],
            ),
        )
        .await;
        store
            .append_event(HarnessEvent::CheckpointCreated {
                session_id: "s".into(),
                shadow_commit_sha: "abc123".into(),
                turn_id: "a1".into(),
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
        for (id, name, is_error) in [
            ("call-read", "read_file", false),
            ("call-write", "write_file", true),
        ] {
            store
                .append_event(HarnessEvent::ToolStarted {
                    session_id: "s".into(),
                    call_id: id.into(),
                    tool_name: name.into(),
                    timestamp: Utc::now(),
                })
                .await
                .unwrap();
            store
                .append_event(HarnessEvent::ToolCompleted {
                    session_id: "s".into(),
                    call_id: id.into(),
                    tool_name: name.into(),
                    is_error,
                    duration_ms: 12,
                    timestamp: Utc::now(),
                })
                .await
                .unwrap();
        }
        append_turn(
            &store,
            turn(
                "t1",
                Some("a1"),
                TurnRole::Tool,
                vec![
                    text("Loop breaker: inspect before retrying."),
                    ContentBlock::ToolResult {
                        tool_call_id: "call-read".into(),
                        tool_name: "read_file".into(),
                        content: "old source".into(),
                        is_error: false,
                        cache_control: None,
                    },
                    ContentBlock::ToolResult {
                        tool_call_id: "call-write".into(),
                        tool_name: "write_file".into(),
                        content: "compiler error\n```rs\nbroken\n```".into(),
                        is_error: true,
                        cache_control: None,
                    },
                ],
            ),
        )
        .await;
        append_turn(
            &store,
            turn(
                "a2",
                Some("t1"),
                TurnRole::Assistant,
                vec![text("fixed after error")],
            ),
        )
        .await;
        append_turn(
            &store,
            turn("u2", Some("a2"), TurnRole::User, vec![text("verify")]),
        )
        .await;
        let request = ApprovalRequest {
            id: "approval-1".into(),
            session_id: "s".into(),
            tool_name: "verification_gate".into(),
            summary: "approve test change".into(),
            command_or_path: "tests/a.rs".into(),
            prefix_rule_candidate: None,
            created_at: Utc::now(),
        };
        store
            .append_event(HarnessEvent::ApprovalQueued {
                request,
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
        store
            .append_event(HarnessEvent::ApprovalResolved {
                request_id: "approval-1".into(),
                decision: ApprovalDecision::AllowOnce,
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
        store
            .append_event(HarnessEvent::VerificationFailed {
                session_id: "s".into(),
                reason: "protected file changed".into(),
                tampered_files: vec!["tests/a.rs".into()],
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
        for n in [100, 200] {
            store
                .append_event(HarnessEvent::StreamDelta {
                    session_id: "s".into(),
                    delta: StreamDelta::Usage {
                        input_tokens: n,
                        output_tokens: 10,
                        cached_input_tokens: n / 2,
                        cost_usd: 0.25,
                    },
                    timestamp: Utc::now(),
                })
                .await
                .unwrap();
        }
        append_turn(
            &store,
            turn(
                "a3",
                Some("u2"),
                TurnRole::Assistant,
                vec![text("verified")],
            ),
        )
        .await;
        notice(&store, "Verification passed.").await;
        notice(&store, "Session completed.").await;
        (dir, store)
    }

    #[tokio::test]
    async fn atropos_exports_multiturn_openai_messages_reasoning_and_usage() {
        let (_dir, store) = fixture().await;
        let jsonl = export(&store, "s", TrajectoryFormat::AtroposJsonl)
            .await
            .unwrap();
        assert_eq!(jsonl.lines().count(), 1);
        assert!(jsonl.ends_with('\n'));
        let rollout: Value = serde_json::from_str(jsonl.trim()).unwrap();
        assert_eq!(rollout["session_id"], "s");
        let messages = rollout["messages"].as_array().unwrap();
        assert_eq!(messages.iter().filter(|m| m["role"] == "user").count(), 2);
        assert_eq!(messages[1]["tool_calls"][0]["id"], "call-read");
        let args: Value = serde_json::from_str(
            messages[1]["tool_calls"][0]["function"]["arguments"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(args["path"], "main.rs");
        assert_eq!(messages[2]["tool_call_id"], "call-read");
        assert_eq!(messages[3]["tool_call_id"], "call-write");
        assert_eq!(messages[3]["is_error"], true);
        assert_eq!(messages[4]["role"], "developer");
        assert_eq!(
            messages[4]["content"],
            "Loop breaker: inspect before retrying."
        );
        assert_eq!(rollout["tool_calls"].as_array().unwrap().len(), 2);
        assert_eq!(rollout["reasoning"][0]["signature"], "sig");
        assert_eq!(rollout["reasoning"][1]["encrypted_content"], "opaque");
        assert_eq!(rollout["verification_passed"], true);
        assert_eq!(rollout["verification_scope"], "protected_files_gate");
        assert_eq!(rollout["usage_scope"], "session_lifetime");
        assert_eq!(rollout["usage"]["input_tokens"], 300);
        assert_eq!(rollout["usage"]["cached_input_tokens"], 150);
        assert_eq!(rollout["usage"]["output_tokens"], 20);
        assert_eq!(rollout["usage"]["cost_usd"], 0.5);
    }

    #[tokio::test]
    async fn atropos_preserves_compaction_only_tool_turn_as_developer_context() {
        let dir = tempfile::tempdir().unwrap();
        let store = EventStore::open(dir.path().join("compaction.sqlite")).unwrap();
        store.create_session("s", dir.path(), "test").await.unwrap();
        append_turn(
            &store,
            turn("u", None, TurnRole::User, vec![text("continue")]),
        )
        .await;
        append_turn(
            &store,
            turn(
                "compacted",
                Some("u"),
                TurnRole::Tool,
                vec![ContentBlock::Compaction {
                    payload: "preserved context summary".into(),
                    signature: Some("context-sig".into()),
                }],
            ),
        )
        .await;
        let rollout: Value = serde_json::from_str(
            export(&store, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["messages"][1]["role"], "developer");
        assert_eq!(
            rollout["messages"][1]["context_compactions"][0]["payload"],
            "preserved context summary"
        );
        assert_eq!(
            rollout["messages"][1]["context_compactions"][0]["signature"],
            "context-sig"
        );
    }

    #[tokio::test]
    async fn openhands_exports_actions_observations_and_causal_tool_ids() {
        let (_dir, store) = fixture().await;
        let jsonl = export(&store, "s", TrajectoryFormat::OpenhandsJsonl)
            .await
            .unwrap();
        let events = jsonl
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        for (index, event) in events.iter().enumerate() {
            assert_eq!(event["id"], index);
            assert_eq!(event["session_id"], "s");
            assert!(event.get("action").is_some() ^ event.get("observation").is_some());
        }
        let read = events.iter().find(|e| e["action"] == "read").unwrap();
        assert_eq!(read["args"]["path"], "main.rs");
        let result = events.iter().find(|e| e["observation"] == "read").unwrap();
        assert_eq!(result["cause"], read["id"]);
        assert_eq!(result["extras"]["tool_call_id"], "call-read");
        assert_eq!(result["content"], "old source");
        assert_eq!(
            events
                .iter()
                .filter(|e| e["observation"] == "usage")
                .count(),
            2
        );
        assert!(events.iter().any(|e| e["action"] == "request_approval"));
        assert!(events.iter().any(|e| e["observation"] == "approval"));
        assert!(events.iter().any(|e| e["observation"] == "checkpoint"));
        assert_eq!(
            events
                .iter()
                .filter(|e| e["action"] == "message" && e["args"]["content"] == "verified")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn markdown_exports_complete_audit_and_safe_code_fences() {
        let (_dir, store) = fixture().await;
        let report = export(&store, "s", TrajectoryFormat::Markdown)
            .await
            .unwrap();
        for expected in [
            "# Engineering trajectory audit",
            "Verification status: passed",
            "Verification scope: protected file integrity",
            "## Turns",
            "## Tool calls",
            "## Checkpoints",
            "## Approvals",
            "## Verification and notices",
            "## Usage",
            "abc123",
            "approval-1",
            "AllowOnce",
            "verification failed",
            "Reasoning:",
            "call-write",
            "error: true",
            "````\ncompiler error",
        ] {
            assert!(report.contains(expected), "missing {expected} in {report}");
        }
    }

    #[tokio::test]
    async fn unknown_session_is_rejected_for_every_format() {
        let dir = tempfile::tempdir().unwrap();
        let store = EventStore::open(dir.path().join("unknown.sqlite")).unwrap();
        for format in [
            TrajectoryFormat::AtroposJsonl,
            TrajectoryFormat::OpenhandsJsonl,
            TrajectoryFormat::Markdown,
        ] {
            assert!(
                matches!(export(&store, "missing", format).await, Err(AthenaError::Storage(message)) if message.contains("unknown session missing"))
            );
        }
    }

    #[tokio::test]
    async fn verification_requires_evidence_and_resets_for_new_prompts() {
        let dir = tempfile::tempdir().unwrap();
        let store = EventStore::open(dir.path().join("verification.sqlite")).unwrap();
        store.create_session("s", dir.path(), "test").await.unwrap();
        append_turn(&store, turn("u", None, TurnRole::User, vec![text("hello")])).await;
        append_turn(
            &store,
            turn("a", Some("u"), TurnRole::Assistant, vec![text("done")]),
        )
        .await;
        let rollout: Value = serde_json::from_str(
            export(&store, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["verification_passed"], false);
        assert_eq!(rollout["verification_status"], "not recorded");
        notice(&store, "Verification passed.").await;
        append_turn(
            &store,
            turn("next", Some("a"), TurnRole::User, vec![text("next task")]),
        )
        .await;
        let rollout: Value = serde_json::from_str(
            export(&store, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["verification_status"], "not recorded");
        store
            .append_event(HarnessEvent::VerificationFailed {
                session_id: "s".into(),
                reason: "failed".into(),
                tampered_files: vec![],
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
        let rollout: Value = serde_json::from_str(
            export(&store, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["verification_status"], "failed");
    }

    #[tokio::test]
    async fn verification_pass_expires_after_continuation_and_tool_execution() {
        let (_dir, store) = fixture().await;
        append_turn(
            &store,
            turn(
                "continue",
                Some("a3"),
                TurnRole::Developer,
                vec![text("Stop hook requested continuation")],
            ),
        )
        .await;
        let rollout: Value = serde_json::from_str(
            export(&store, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["verification_passed"], false);
        append_turn(
            &store,
            turn(
                "next-call",
                Some("continue"),
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "later-write".into(),
                    name: "write_file".into(),
                    args: json!({"path":"later.rs"}),
                }],
            ),
        )
        .await;
        // A pass marker cannot verify an assistant tool-call turn.
        notice(&store, "Verification passed.").await;
        let rollout: Value = serde_json::from_str(
            export(&store, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["verification_status"], "not recorded");

        let (_other_dir, other) = fixture().await;
        other
            .append_event(HarnessEvent::ToolStarted {
                session_id: "s".into(),
                call_id: "later".into(),
                tool_name: "write_file".into(),
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
        let rollout: Value = serde_json::from_str(
            export(&other, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["verification_passed"], false);
    }

    #[tokio::test]
    async fn verification_pass_expires_on_persisted_session_failure() {
        let (_dir, store) = fixture().await;
        notice(&store, "Session failed: provider stream interrupted").await;
        let rollout: Value = serde_json::from_str(
            export(&store, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["verification_passed"], false);
        assert_eq!(rollout["verification_status"], "not recorded");
        let markdown = export(&store, "s", TrajectoryFormat::Markdown)
            .await
            .unwrap();
        assert!(markdown.contains("Verification status: not recorded"));
    }

    #[tokio::test]
    async fn verification_does_not_reuse_abandoned_head_pass_after_undo() {
        let (_dir, store) = fixture().await;
        // Branch from a verified head, verify another answer, then abandon it.
        append_turn(
            &store,
            turn(
                "new-user",
                Some("a3"),
                TurnRole::User,
                vec![text("new task")],
            ),
        )
        .await;
        append_turn(
            &store,
            turn(
                "new-final",
                Some("new-user"),
                TurnRole::Assistant,
                vec![text("new answer")],
            ),
        )
        .await;
        notice(&store, "Verification passed.").await;
        store.undo_last_turn("s").await.unwrap();
        store.undo_last_turn("s").await.unwrap();
        assert_eq!(store.turns("s").await.unwrap().last().unwrap().id, "a3");
        let rollout: Value = serde_json::from_str(
            export(&store, "s", TrajectoryFormat::AtroposJsonl)
                .await
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(rollout["verification_passed"], false);
        assert_eq!(rollout["verification_status"], "not recorded");
        assert_eq!(rollout["usage_scope"], "session_lifetime");
        assert!(rollout["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|m| m["content"] != "new answer"));
    }

    #[tokio::test]
    async fn openhands_preserves_forked_turns_without_events() {
        let (_dir, store) = fixture().await;
        let fork = store.fork_session("s", "a3").await.unwrap();
        let next = turn(
            "fork-u",
            Some("a3"),
            TurnRole::User,
            vec![text("fork followup")],
        );
        store.append_turn(&fork, next.clone()).await.unwrap();
        store
            .append_event(HarnessEvent::TurnAppended {
                session_id: fork.clone(),
                turn: next,
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
        let jsonl = export(&store, &fork, TrajectoryFormat::OpenhandsJsonl)
            .await
            .unwrap();
        let events = jsonl
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert!(events.iter().any(|e| e["args"]["content"] == "verified"));
        assert!(events
            .iter()
            .any(|e| e["extras"]["tool_call_id"] == "call-write"));
        assert_eq!(events.last().unwrap()["args"]["content"], "fork followup");
    }

    #[tokio::test]
    async fn markdown_header_reports_step_level_analytics() {
        let (_dir, store) = fixture().await;
        let report = export(&store, "s", TrajectoryFormat::Markdown)
            .await
            .unwrap();
        // Fixture: 2 tool completions (12 ms each), write_file never recovers,
        // usage input 300 / cached 150, 1 checkpoint.
        assert!(report.contains("Tool calls: 2"), "{report}");
        assert!(report.contains("Failed-then-recovered tool chains: 0"), "{report}");
        assert!(report.contains("Total tool duration ms: 24"), "{report}");
        assert!(report.contains("Cache hit percent: 50.0"), "{report}");
        assert!(report.contains("Checkpoint count: 1"), "{report}");
        // The pre-existing header sections must survive intact.
        assert!(report.contains("# Engineering trajectory audit"));
        assert!(report.contains("Verification status: passed"));
        assert!(report.contains("## Turns"));
    }

    #[tokio::test]
    async fn recovered_chains_count_error_then_later_success_of_the_same_tool() {
        let dir = tempfile::tempdir().unwrap();
        let store = EventStore::open(dir.path().join("recovery.sqlite")).unwrap();
        store
            .create_session("s", dir.path(), "recovery")
            .await
            .unwrap();
        append_turn(&store, turn("u", None, TurnRole::User, vec![text("fix it")])).await;
        for (index, is_error) in [true, false].into_iter().enumerate() {
            let call_id = format!("call-{index}");
            store
                .append_event(HarnessEvent::ToolStarted {
                    session_id: "s".into(),
                    call_id: call_id.clone(),
                    tool_name: "write_file".into(),
                    timestamp: Utc::now(),
                })
                .await
                .unwrap();
            store
                .append_event(HarnessEvent::ToolCompleted {
                    session_id: "s".into(),
                    call_id,
                    tool_name: "write_file".into(),
                    is_error,
                    duration_ms: 5,
                    timestamp: Utc::now(),
                })
                .await
                .unwrap();
        }
        let report = export(&store, "s", TrajectoryFormat::Markdown)
            .await
            .unwrap();
        assert!(report.contains("Tool calls: 2"), "{report}");
        assert!(report.contains("Failed-then-recovered tool chains: 1"), "{report}");
        assert!(report.contains("Total tool duration ms: 10"), "{report}");
        assert!(report.contains("Cache hit percent: 0.0"), "{report}");
    }

    #[tokio::test]
    async fn export_redacted_redacts_high_confidence_credentials_and_keeps_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let store = EventStore::open(dir.path().join("secrets.sqlite")).unwrap();
        store
            .create_session("s", dir.path(), "secret export")
            .await
            .unwrap();
        let secrets = "key sk-proj-abc123DEFghi_jkl-987 and ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ12 plus AKIAIOSFODNN7EXAMPLE and ant-api-1234567890abcdef";
        append_turn(
            &store,
            turn("u", None, TurnRole::User, vec![text(secrets)]),
        )
        .await;
        let plain = export(&store, "s", TrajectoryFormat::Markdown)
            .await
            .unwrap();
        for token in [
            "sk-proj-abc123DEFghi_jkl-987",
            "ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ12",
            "AKIAIOSFODNN7EXAMPLE",
            "ant-api-1234567890abcdef",
        ] {
            assert!(plain.contains(token), "default export must stay unredacted");
        }
        let redacted = export_redacted(&store, "s", TrajectoryFormat::Markdown)
            .await
            .unwrap();
        for token in [
            "sk-proj-abc123DEFghi_jkl-987",
            "ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ12",
            "AKIAIOSFODNN7EXAMPLE",
            "ant-api-1234567890abcdef",
        ] {
            assert!(!redacted.contains(token), "{token} leaked into redacted export");
        }
        assert_eq!(redacted.matches("[REDACTED]").count(), 4);
        assert!(redacted.contains("# Engineering trajectory audit"));
        assert!(redacted.contains("key [REDACTED] and [REDACTED] plus [REDACTED] and [REDACTED]"));
    }

    #[test]
    fn secret_redaction_matches_only_high_confidence_tokens() {
        let safe = redact_high_confidence_secrets(
            "sk- short, the word sk- alone, git skunkworks, and ant-api stays",
        );
        assert_eq!(
            safe,
            "sk- short, the word sk- alone, git skunkworks, and ant-api stays"
        );
        let redacted =
            redact_high_confidence_secrets("Bearer sk-abcdefgh12345678 ends here");
        assert_eq!(redacted, "Bearer [REDACTED] ends here");
        assert_eq!(
            redact_high_confidence_secrets("aws=AKIAIOSFODNN7EXAMPLE;"),
            "aws=[REDACTED];"
        );
    }
}
