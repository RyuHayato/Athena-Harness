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
    ensure_exportable(store, session_id).await?;
    let turns = store.turns(session_id).await?;
    let event_jsonl = store.export_jsonl(session_id).await?;
    let events = event_jsonl
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str::<EventEnvelope>(line).map(|e| e.event))
        .collect::<Result<Vec<_>, _>>()?;
    let instructions = crate::project_checks::recorded_project_instructions(&turns, &events);
    let report = crate::project_checks::collect(store, session_id, &cwd, &turns, &instructions,
        crate::project_checks::integrity_result(&turns, &events)).await?;
    let exported = match format {
        TrajectoryFormat::AtroposJsonl => atropos(session_id, &turns, &events),
        TrajectoryFormat::OpenhandsJsonl => openhands(session_id, &turns, &events),
        TrajectoryFormat::Markdown => Ok(markdown(
            session_id,
            &title,
            &cwd.to_string_lossy(),
            &turns,
            &events,
        )),
    }?;
    crate::project_checks::decorate_export(exported, format, session_id, &report)
}

/// Persisted session policy, not the caller, decides whether a transcript may
/// leave the store. Research transcripts quote inspected sources and isolated
/// transcripts describe guest state; neither is exportable through any surface.
/// Forks and native children inherit the policy row, so they are covered too.
/// A malformed persisted descriptor fails closed (`session_policy` errors).
pub(crate) async fn ensure_exportable(store: &EventStore, session_id: &str) -> Result<(), AthenaError> {
    let policy = store.session_policy(session_id).await?;
    if policy.research_mode {
        return Err(AthenaError::Config(
            "research safety: exporting a research session is unavailable".into(),
        ));
    }
    if policy.execution.is_some() {
        return Err(crate::execution::unavailable("export is unsupported for isolated sessions"));
    }
    Ok(())
}

/// Like [`export`], but with high-confidence credentials redacted so the
/// export is safe to share outside the workspace audit trail. JSONL formats are
/// redacted value-by-value, so every line remains valid JSON.
pub(crate) async fn export_redacted(
    store: &EventStore,
    session_id: &str,
    format: TrajectoryFormat,
) -> Result<String, AthenaError> {
    let exported = export(store, session_id, format).await?;
    match format {
        TrajectoryFormat::Markdown => Ok(redact_high_confidence_secrets(&exported)),
        TrajectoryFormat::AtroposJsonl | TrajectoryFormat::OpenhandsJsonl => redact_jsonl(&exported),
    }
}

const REDACTED: &str = "[REDACTED]";
const REDACTED_KEY: &str = "[REDACTED PRIVATE KEY]";

/// Credential shapes kept aligned with `athena-memory`'s secret firewall
/// (`store::reject_secrets`). Each rule rewrites only the secret span; the
/// replacement never contains characters that a rule (or JSON) treats
/// specially, so redaction is idempotent and cannot open or close a string.
struct Rule {
    pattern: regex::Regex,
    replace: fn(&regex::Captures<'_>) -> String,
}

fn rules() -> &'static [Rule] {
    static RULES: std::sync::OnceLock<Vec<Rule>> = std::sync::OnceLock::new();
    RULES.get_or_init(|| {
        let rule = |pattern: &str, replace: fn(&regex::Captures<'_>) -> String| Rule {
            pattern: regex::Regex::new(pattern).expect("static credential pattern compiles"),
            replace,
        };
        let whole: fn(&regex::Captures<'_>) -> String = |_| REDACTED.to_owned();
        vec![
            // PEM private keys: a complete block, then a dangling (truncated) header
            // with its following base64 lines. Escaped `\n` covers JSON-encoded text.
            rule(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----(?:\\[nrt]|[\sA-Za-z0-9+/=:,.-])*?-----END [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----", |_| REDACTED_KEY.to_owned()),
            rule(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----(?:(?:\r?\n|\\r\\n|\\n)+[A-Za-z0-9+/=:, -]+)*", |_| REDACTED_KEY.to_owned()),
            // scheme://user:password@host keeps the user and host for auditing.
            rule(r#"\b([A-Za-z][A-Za-z0-9+.-]*://)([^/\s:@"'\\]+):([^/\s@"'\\]+)@"#, |c| format!("{}{}:{REDACTED}@", &c[1], &c[2])),
            rule(r"(?i)\b(authorization\s*:\s*basic\s+)[A-Za-z0-9+/]{8,}={0,2}", |c| format!("{}{REDACTED}", &c[1])),
            rule(r"(?i)\b(bearer\s+)([A-Za-z0-9._~+/-]{11,}=*)", |c| {
                let token = &c[2];
                let generic = matches!(token.to_ascii_lowercase().as_str(),
                    "token" | "tokens" | "authentication" | "authorization" | "credentials" | "header" | "headers");
                // Prose such as "bearer token-based" is not a credential: require a
                // digit or a long opaque value, mirroring high-confidence matching.
                let opaque = token.bytes().any(|b| b.is_ascii_digit()) || token.len() >= 20;
                if generic || !opaque { c[0].to_owned() } else { format!("{}{REDACTED}", &c[1]) }
            }),
            rule(r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}", whole),
            // Same prefix and length as the memory firewall. Real `sk-` keys carry
            // digits or are long opaque strings; short all-letter names such as
            // `sk-learn-bench` stay intact (the firewall exempts that one too).
            rule(r"\bsk-[A-Za-z0-9_-]{10,}", |c| {
                let opaque = c[0].bytes().any(|b| b.is_ascii_digit()) || c[0].len() >= 24;
                if opaque { REDACTED.to_owned() } else { c[0].to_owned() }
            }),
            rule(r"\bant-api[A-Za-z0-9_-]{10,}", whole),
            rule(r"\bgh[pousr]_[A-Za-z0-9]{20,}", whole),
            rule(r"\bgithub_pat_[A-Za-z0-9_]{20,}", whole),
            rule(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b", whole),
            rule(r"\bAIza[0-9A-Za-z_-]{35}", whole),
            rule(r"\bxox[baprs]-[0-9A-Za-z-]{10,}", whole),
            rule(r"\bhf_[A-Za-z0-9]{20,}", whole),
            // Quoted literal assignments only: `password = compute()` in a code
            // diff is not a secret, `password = "hunter2hunter2"` is.
            rule(r#"(?i)\b((?:api[_-]?key|access[_-]?token|auth[_-]?token|refresh[_-]?token|client[_-]?secret|secret[_-]?key|secret|password|passwd)["']?\s*[=:]\s*)(["'])[^"'\s\\]{8,}(["'])"#,
                |c| format!("{}{}{REDACTED}{}", &c[1], &c[2], &c[3])),
            // Shell / dotenv assignments (`DB_PASSWORD=s3cretvalue`): no spaces
            // around `=`, a value with a digit, and not a call such as `f(x)`.
            rule(r"(?i)\b([A-Z0-9_]*(?:api[_-]?key|access[_-]?token|auth[_-]?token|refresh[_-]?token|client[_-]?secret|secret[_-]?key|secret|password|passwd)=)([A-Za-z0-9+/_.~-]{8,})(\(?)",
                |c| {
                    let call = !c[3].is_empty();
                    let opaque = c[2].bytes().any(|b| b.is_ascii_digit());
                    if call || !opaque { c[0].to_owned() } else { format!("{}{REDACTED}", &c[1]) }
                }),
        ]
    })
}

/// Replace high-confidence credential spans with `[REDACTED]`.
pub(crate) fn redact_high_confidence_secrets(text: &str) -> String {
    let mut out = text.to_owned();
    for rule in rules() {
        let next = match rule.pattern.replace_all(&out, |c: &regex::Captures<'_>| (rule.replace)(c)) {
            std::borrow::Cow::Borrowed(_) => None,
            std::borrow::Cow::Owned(next) => Some(next),
        };
        if let Some(next) = next { out = next; }
    }
    out
}

/// Object keys whose string values are credentials regardless of shape
/// (structured counterpart of the memory firewall's `key=value` rule).
fn sensitive_key(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase().replace('-', "_");
    matches!(normalized.as_str(),
        "api_key" | "apikey" | "access_token" | "auth_token" | "refresh_token" | "client_secret"
        | "secret_key" | "secret" | "password" | "passwd" | "authorization" | "x_api_key")
}

fn redact_value(value: &mut Value) {
    match value {
        Value::String(text) => {
            let redacted = redact_high_confidence_secrets(text);
            if redacted != *text { *text = redacted; }
        }
        Value::Array(items) => items.iter_mut().for_each(redact_value),
        Value::Object(map) => {
            for (key, mut item) in std::mem::take(map) {
                match &mut item {
                    Value::String(text) if sensitive_key(&key) && text.len() >= 8 && text != REDACTED => {
                        *text = REDACTED.to_owned();
                    }
                    _ => redact_value(&mut item),
                }
                map.insert(redact_high_confidence_secrets(&key), item);
            }
        }
        _ => {}
    }
}

fn redact_jsonl(text: &str) -> Result<String, AthenaError> {
    let mut out = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let (body, newline) = match line.strip_suffix('\n') { Some(body) => (body, "\n"), None => (line, "") };
        if body.trim().is_empty() { out.push_str(line); continue; }
        let mut value: Value = serde_json::from_str(body)?;
        redact_value(&mut value);
        out.push_str(&serde_json::to_string(&value)?);
        out.push_str(newline);
    }
    Ok(out)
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
pub(crate) fn verification_status(turns: &[ConversationTurn], events: &[HarnessEvent]) -> Option<bool> {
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
        let last_message = events
            .iter()
            .rev()
            .find(|event| event["action"] == "message")
            .unwrap();
        assert_eq!(last_message["args"]["content"], "fork followup");
        let verification = events.last().unwrap();
        assert_eq!(verification["observation"], "verification_report");
        assert_eq!(verification["extras"]["turn_id"], "fork-u");
        assert_eq!(verification["extras"]["project_checks"][0]["status"], "not_run");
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

    /// Every shape the athena-memory firewall rejects, with the exact span kept.
    const CREDENTIAL_SHAPES: &[(&str, &str)] = &[
        ("Authorization: Bearer abcDEF123456ghiJKL", "Authorization: Bearer [REDACTED]"),
        ("key sk-proj-abc123DEFghi_jkl-987 end", "key [REDACTED] end"),
        ("anthropic sk-ant-api03-AbCdEfGh123", "anthropic [REDACTED]"),
        ("legacy ant-api-1234567890abcdef", "legacy [REDACTED]"),
        ("gh ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ12 / gho_ABCDEFGHIJKLMNOPQRSTUVWXYZ12", "gh [REDACTED] / [REDACTED]"),
        ("pat github_pat_11ABCDEFG0123456789_abcdefghijklmnop", "pat [REDACTED]"),
        ("aws=AKIAIOSFODNN7EXAMPLE; sts ASIAIOSFODNN7EXAMPLE", "aws=[REDACTED]; sts [REDACTED]"),
        ("google AIzaSyA-1234567890abcdefghijklmnopqrstu", "google [REDACTED]"),
        ("slack xoxb-1234567890-abcdefghij and xoxp-0987654321-zz", "slack [REDACTED] and [REDACTED]"),
        ("hf hf_abcdefghijklmnopqrstuvwxyz", "hf [REDACTED]"),
        ("jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U", "jwt [REDACTED]"),
        ("git clone https://deploy:hunter2pass@github.com/org/repo.git", "git clone https://deploy:[REDACTED]@github.com/org/repo.git"),
        ("DATABASE_URL postgres://app:s3cr3t@db.internal:5432/app", "DATABASE_URL postgres://app:[REDACTED]@db.internal:5432/app"),
        ("Authorization: Basic dXNlcjpwYXNzd29yZA==", "Authorization: Basic [REDACTED]"),
        ("password = \"hunter2hunter2\"", "password = \"[REDACTED]\""),
        ("{\"api_key\": \"plain-looking-value\"}", "{\"api_key\": \"[REDACTED]\"}"),
        ("export DB_PASSWORD=s3cretvalue9 && run", "export DB_PASSWORD=[REDACTED] && run"),
        ("-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA1234\nabcd+/==\n-----END RSA PRIVATE KEY-----\nafter", "[REDACTED PRIVATE KEY]\nafter"),
        ("\"-----BEGIN PRIVATE KEY-----\\nMIIBVQIBADANBg\\n-----END PRIVATE KEY-----\"", "\"[REDACTED PRIVATE KEY]\""),
        ("truncated -----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAA\nAAAA\n```", "truncated [REDACTED PRIVATE KEY]\n```"),
    ];

    #[test]
    fn redaction_covers_every_memory_firewall_credential_shape() {
        for (input, expected) in CREDENTIAL_SHAPES {
            assert_eq!(&redact_high_confidence_secrets(input), expected, "input: {input}");
        }
    }

    #[test]
    fn redaction_is_idempotent() {
        for (input, _) in CREDENTIAL_SHAPES {
            let once = redact_high_confidence_secrets(input);
            assert_eq!(redact_high_confidence_secrets(&once), once, "input: {input}");
        }
    }

    #[test]
    fn redaction_leaves_code_diffs_and_prose_untouched() {
        for safe in [
            "pip install sk-learn-bench && sk-learn-bench --help",
            "let password = compute_password(&salt);\npassword: String,\nfn api_key(&self) -> &str { &self.api_key }",
            "diff --git a/src/auth.rs b/src/auth.rs\n-    let token = header.bearer();\n+    let token = header.bearer_token()?;",
            "The bearer token-based flow sends Bearer authentication headers.",
            "API_KEY=${OPENAI_API_KEY} secret_key=config.secret_key DB_PASSWORD=$(vault read db)",
            "curl http://localhost:8080/v1/models and git@github.com:org/repo.git",
            "Set password = compute_hash_v2(input) before AKIA prefix checks.",
            "-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE\n-----END PUBLIC KEY-----",
        ] {
            assert_eq!(redact_high_confidence_secrets(safe), safe);
        }
    }

    #[tokio::test]
    async fn redacted_jsonl_exports_stay_valid_json_without_credentials() {
        let (_dir, store) = fixture().await;
        let tricky = "token \"sk-proj-abc123DEFghi_jkl-987\" path C:\\tmp\\x\n-----BEGIN EC PRIVATE KEY-----\nMHcCAQEEIIrYSSNQFaA2Hwf1duRSxKtLYX5CB04fSeQ6tF1aY/PuoAoGCCqGSM49\n-----END EC PRIVATE KEY-----\nurl https://bot:pa55word@example.test/x";
        let secret_spans = ["sk-proj-abc123DEFghi_jkl-987", "MHcCAQEEIIrYSSNQFaA2Hwf1", "pa55word", "plain-looking-value", "abc123def456ghiJKL"];
        append_turn(&store, turn("u9", Some("a3"), TurnRole::User, vec![text(tricky)])).await;
        append_turn(&store, turn("a9", Some("u9"), TurnRole::Assistant, vec![ContentBlock::ToolUse {
            id: "call-secret".into(),
            name: "http_fetch".into(),
            args: json!({"url":"https://example.test","api_key":"plain-looking-value","headers":{"Authorization":"Bearer abc123def456ghiJKL"}}),
        }])).await;
        for format in [TrajectoryFormat::AtroposJsonl, TrajectoryFormat::OpenhandsJsonl] {
            let raw = export(&store, "s", format).await.unwrap();
            assert!(raw.contains("sk-proj-abc123DEFghi_jkl-987"), "raw audit export is unchanged");
            let redacted = export_redacted(&store, "s", format).await.unwrap();
            assert_eq!(redacted.lines().count(), raw.lines().count(), "{format:?}");
            assert_eq!(redacted.ends_with('\n'), raw.ends_with('\n'));
            for line in redacted.lines().filter(|line| !line.trim().is_empty()) {
                serde_json::from_str::<Value>(line).unwrap_or_else(|e| panic!("{format:?} line is not JSON ({e}): {line}"));
            }
            for span in secret_spans {
                assert!(!redacted.contains(span), "{format:?} leaked {span}: {redacted}");
            }
            assert!(redacted.contains("[REDACTED]") && redacted.contains("[REDACTED PRIVATE KEY]"), "{format:?}");
            assert!(redacted.contains("https://bot:[REDACTED]@example.test/x"), "{format:?}");
            assert!(redacted.contains("C:\\\\tmp"), "non-secret escapes survive: {format:?}");
        }
        let markdown = export_redacted(&store, "s", TrajectoryFormat::Markdown).await.unwrap();
        for span in secret_spans {
            assert!(!markdown.contains(span), "markdown leaked {span}");
        }
    }

    #[tokio::test]
    async fn research_and_isolated_sessions_refuse_raw_and_redacted_export_including_forks() {
        let (dir, store) = fixture().await;
        let formats = [TrajectoryFormat::Markdown, TrajectoryFormat::AtroposJsonl, TrajectoryFormat::OpenhandsJsonl];
        let mut policy = store.session_policy("s").await.unwrap();
        policy.research_mode = true;
        store.set_session_policy("s", policy).await.unwrap();
        let fork = store.fork_session("s", "a1").await.unwrap();
        for id in ["s", fork.as_str()] {
            for format in formats {
                let raw = export(&store, id, format).await.unwrap_err().to_string();
                let redacted = export_redacted(&store, id, format).await.unwrap_err().to_string();
                assert!(raw.contains("research safety") && redacted.contains("research safety"), "{id} {format:?}: {raw} / {redacted}");
            }
        }
        store.create_session("iso", dir.path(), "isolated").await.unwrap();
        let isolated = crate::store::SessionPolicy {
            execution: Some(crate::execution::SessionExecutionDescriptor {
                version: 1,
                backend_id: "docker".into(),
                owner_session_id: uuid::Uuid::new_v4().to_string(),
                source: dir.path().to_path_buf(),
                config: json!({}),
                generation: 1,
            }),
            ..Default::default()
        };
        store.set_session_policy("iso", isolated).await.unwrap();
        for format in formats {
            let raw = export(&store, "iso", format).await.unwrap_err().to_string();
            let redacted = export_redacted(&store, "iso", format).await.unwrap_err().to_string();
            assert!(raw.contains("isolated backend unavailable") && redacted.contains("isolated backend unavailable"), "{raw} / {redacted}");
        }
    }
}
