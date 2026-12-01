//! Deterministic extraction of explicit preferences, repository architecture
//! conventions, and verified compiler-diagnostic recoveries.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, MemoryCategory, MemoryEntry, TurnRole,
};
use chrono::Utc;
use sha2::{Digest, Sha256};

use crate::graph::extract_file_paths;
use crate::store::{reject_secrets, validate_entry, MemoryOrigin};
use crate::AthenaMemoryStore;

use athena_contract::CompletedToolExecution;

const RUNTIME_ORIGIN: MemoryOrigin = MemoryOrigin::RuntimeObserved;
const SUPPLIED_ORIGIN: MemoryOrigin = MemoryOrigin::CallerSupplied;

fn with_origin(content: String, origin: MemoryOrigin) -> String {
    format!("{content}\n[origin: {}]", origin.label())
}

fn stable_id(session_id: &str, category: MemoryCategory, key: &str, content: &str) -> String {
    let mut hash = Sha256::new();
    let category = format!("{category:?}");
    for part in [session_id, category.as_str(), key, content] {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    format!("curated-{}", hex::encode(hash.finalize()))
}

fn entry(
    workspace: Option<&Path>,
    session_id: &str,
    category: MemoryCategory,
    key: String,
    content: String,
) -> MemoryEntry {
    MemoryEntry {
        id: stable_id(session_id, category, &key, &content),
        workspace: workspace.map(Path::to_path_buf),
        category,
        key,
        content,
        confidence: 0.95,
        provenance_session_id: Some(session_id.to_owned()),
        updated_at: Utc::now(),
        superseded_by: None,
    }
}

/// Split on sentence punctuation only when it ends a word, so versions like
/// `cargo clippy 0.29` or `rust 1.75.0` stay inside a single statement.
fn sentences(line: &str) -> Vec<&str> {
    let mut statements = Vec::new();
    let mut start = 0;
    for (index, ch) in line.char_indices() {
        if matches!(ch, '.' | '!' | '?') {
            let after = index + ch.len_utf8();
            if line[after..].is_empty() || line[after..].starts_with(char::is_whitespace) {
                statements.push(&line[start..=index]);
                start = after;
            }
        }
    }
    if start < line.len() {
        statements.push(&line[start..]);
    }
    statements
}

fn preference(statement: &str) -> Option<(String, String)> {
    let normalized = statement.trim().trim_matches(['-', '*', '+', ' ']);
    let normalized = normalized
        .strip_suffix(['.', '!', '?'])
        .unwrap_or(normalized);
    let normalized = normalized.trim_end();
    if normalized.is_empty() {
        return None;
    }
    let lower = normalized.to_ascii_lowercase();
    let directive = ["always use ", "prefer ", "never run "]
        .into_iter()
        .find(|directive| lower.starts_with(directive))?;
    let subject = normalized[directive.len()..].trim();
    if subject.is_empty() || subject.chars().count() > 240 {
        return None;
    }
    let key_subject = subject.split_whitespace().collect::<Vec<_>>().join(" ");
    Some((
        format!("preference/{}", key_subject.to_lowercase()),
        normalized.to_owned(),
    ))
}

/// Explicit repository architecture conventions, e.g. `"In this repo, …"`,
/// `"Architecture rule: …"`, `"Never modify …"`, `"Protected path: …"`.
fn architecture_rule(statement: &str) -> Option<(String, String)> {
    let normalized = statement.trim().trim_matches(['-', '*', '+', ' ']);
    let normalized = normalized
        .strip_suffix(['.', '!', '?'])
        .unwrap_or(normalized);
    let normalized = normalized.trim_end();
    if normalized.is_empty() {
        return None;
    }
    let lower = normalized.to_ascii_lowercase();
    const DIRECTIVES: [(&str, &str); 4] = [
        ("in this repo, ", "architecture/"),
        ("architecture rule: ", "architecture/"),
        ("never modify ", "architecture/never modify "),
        ("protected path: ", "protected/"),
    ];
    let (directive, prefix) = DIRECTIVES
        .into_iter()
        .find(|(directive, _)| lower.starts_with(directive))?;
    let subject = normalized[directive.len()..].trim();
    if subject.is_empty() || subject.chars().count() > 240 {
        return None;
    }
    let key_subject = subject.split_whitespace().collect::<Vec<_>>().join(" ");
    Some((format!("{prefix}{key_subject}"), normalized.to_owned()))
}

/// One typed fact extracted from a user statement, preference rules first.
fn explicit_rule(statement: &str) -> Option<(MemoryCategory, String, String)> {
    if let Some((key, content)) = preference(statement) {
        return Some((MemoryCategory::UserPreference, key, content));
    }
    let (key, content) = architecture_rule(statement)?;
    Some((MemoryCategory::ArchitectureFact, key, content))
}

fn is_edit_tool(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    ["edit", "write", "patch", "apply", "replace"]
        .into_iter()
        .any(|marker| lower.contains(marker))
}

struct ObservedCall<'a, 'b> {
    task: usize,
    started: usize,
    completed: usize,
    id: &'a str,
    name: &'a str,
    args: &'b serde_json::Value,
    content: &'b str,
    is_error: bool,
}

fn completed_shell_success(execution: &CompletedToolExecution) -> bool {
    if execution
        .output
        .metadata
        .get("status")
        .and_then(serde_json::Value::as_str)
        == Some("running")
        || serde_json::from_str::<serde_json::Value>(&execution.output.output)
            .ok()
            .and_then(|value| {
                value
                    .get("status")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            })
            .as_deref()
            == Some("running")
    {
        return false;
    }
    if execution.tool_name != "shell" {
        return !execution.output.is_error;
    }
    if execution
        .effective_args
        .get("background")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        return false;
    }
    let metadata = &execution.output.metadata;
    metadata.get("status").and_then(serde_json::Value::as_str) == Some("exited")
        && metadata.get("success").and_then(serde_json::Value::as_bool) == Some(true)
        && metadata
            .get("exit_code")
            .and_then(serde_json::Value::as_i64)
            == Some(0)
        && metadata
            .get("output_complete")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
        && metadata
            .get("timed_out")
            .and_then(serde_json::Value::as_bool)
            == Some(false)
        && !execution.output.is_error
}

fn completed_shell_failure(execution: &CompletedToolExecution) -> bool {
    if execution.tool_name != "shell" {
        return execution.output.is_error;
    }
    let metadata = &execution.output.metadata;
    let terminal_failure = (metadata.get("status").and_then(serde_json::Value::as_str)
        == Some("exited")
        && metadata
            .get("exit_code")
            .and_then(serde_json::Value::as_i64)
            .is_some_and(|code| code != 0))
        || (metadata.get("status").and_then(serde_json::Value::as_str) == Some("timed_out")
            && metadata
                .get("timed_out")
                .and_then(serde_json::Value::as_bool)
                == Some(true));
    !execution
        .effective_args
        .get("background")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
        && terminal_failure
        && execution.output.is_error
}

/// Results require a preceding call and a matching completed journal record.
/// Original ToolUse arguments are used only to identify a call; recovery targets
/// always come from the journal's effective, post-hook arguments. A pending call
/// cannot cross a new user prompt.
fn observed_calls<'a, 'b>(
    turns: &'a [ConversationTurn],
    session_id: &str,
    evidence: &'b [CompletedToolExecution],
) -> Vec<ObservedCall<'a, 'b>> {
    let mut pending = HashMap::new();
    let mut seen = HashSet::new();
    let mut calls = Vec::new();
    let mut task = 0;
    let mut sequence = 0;
    for turn in turns {
        if turn.role == TurnRole::User {
            task += 1;
            pending.clear();
            seen.clear();
        }
        for block in &turn.blocks {
            sequence += 1;
            if task == 0 {
                continue;
            }
            match block {
                ContentBlock::ToolUse { id, name, args } if turn.role == TurnRole::Assistant => {
                    if seen.insert(id.as_str()) {
                        pending.insert(
                            id.as_str(),
                            (sequence, turn.id.as_str(), name.as_str(), args),
                        );
                    } else {
                        // Ambiguous reused IDs cannot supply trustworthy evidence.
                        pending.remove(id.as_str());
                    }
                }
                ContentBlock::ToolResult {
                    tool_call_id,
                    tool_name,
                    content,
                    is_error,
                    ..
                } if turn.role == TurnRole::Tool => {
                    if let Some((started, assistant_turn_id, name, _model_args)) =
                        pending.remove(tool_call_id.as_str())
                    {
                        if name == tool_name {
                            let matching: Vec<_> = evidence
                                .iter()
                                .filter(|execution| {
                                    execution.session_id == session_id
                                        && execution.assistant_turn_id == assistant_turn_id
                                        && execution.call_id == tool_call_id.as_str()
                                        && execution.tool_name == tool_name.as_str()
                                })
                                .collect();
                            if matching.len() != 1 {
                                continue;
                            }
                            let execution = matching[0];
                            // Runtime diagnostics may enrich an edit's displayed result.
                            // Its completed receipt still establishes the edit; shell
                            // outcomes always require an exact transcript match.
                            let diagnostic_edit = !execution.output.is_error
                                && matches!(name, "write_file" | "apply_patch" | "str_replace" | "hashline_edit")
                                && content.starts_with(&execution.output.output)
                                && ["\nDiagnostic error: ", "\nDiagnostics unavailable: "].iter()
                                    .any(|prefix| content[execution.output.output.len()..].starts_with(prefix));
                            if (!diagnostic_edit && execution.output.output != *content)
                                || execution.output.is_error != *is_error
                            {
                                continue;
                            }
                            let valid = if execution.output.is_error {
                                completed_shell_failure(execution)
                            } else {
                                completed_shell_success(execution)
                            };
                            if !valid {
                                continue;
                            }
                            calls.push(ObservedCall {
                                task,
                                started,
                                completed: sequence,
                                id: tool_call_id,
                                name,
                                args: &execution.effective_args,
                                content: &execution.output.output,
                                is_error: execution.output.is_error,
                            });
                        }
                    }
                }
                _ => {}
            }
        }
    }
    calls
}

fn command<'b>(call: &ObservedCall<'_, 'b>) -> Option<&'b str> {
    call.args
        .get("command")
        .and_then(serde_json::Value::as_str)
        .filter(|command| !command.trim().is_empty())
}

fn same_check(failed: &ObservedCall<'_, '_>, later: &ObservedCall<'_, '_>) -> bool {
    // Exact argument equality deliberately includes cwd, environment and target
    // selectors. Guessing shell equivalence could certify a different check.
    failed.task == later.task
        && later.started > failed.completed
        && failed.name == later.name
        && failed.args == later.args
}

fn curate_entries(
    workspace: Option<&Path>,
    session_id: &str,
    turns: &[ConversationTurn],
    origin: MemoryOrigin,
    evidence: &[CompletedToolExecution],
) -> Vec<MemoryEntry> {
    let mut entries = HashMap::<(u8, String), MemoryEntry>::new();
    for turn in turns.iter().filter(|turn| turn.role == TurnRole::User) {
        for block in &turn.blocks {
            if let ContentBlock::Text { text, .. } = block {
                if reject_secrets(text).is_err() {
                    continue;
                }
                for statement in text.lines().flat_map(|line| sentences(line)) {
                    if let Some((category, key, content)) = explicit_rule(statement) {
                        let candidate = entry(
                            workspace,
                            session_id,
                            category,
                            key.clone(),
                            with_origin(content, origin),
                        );
                        if validate_entry(&candidate).is_ok() {
                            entries.insert((category as u8, key), candidate);
                        }
                    }
                }
            }
        }
    }

    let calls = observed_calls(turns, session_id, evidence);
    for failed in calls.iter().filter(|call| call.is_error) {
        let Some(success) = calls
            .iter()
            .find(|later| !later.is_error && same_check(failed, later))
        else {
            continue;
        };
        let tool_name = failed.name;
        let error_text = failed.content;
        let success_text = success.content;
        let command = command(success);
        // Scan complete sources before truncation can hide a credential.
        if [tool_name, failed.id, success.id, error_text, success_text]
            .into_iter()
            .chain(command)
            .chain(
                [failed.args.to_string(), success.args.to_string()]
                    .iter()
                    .map(String::as_str),
            )
            .any(|text| reject_secrets(text).is_err())
        {
            continue;
        }
        let summarize = |text: &str, max_chars: usize| {
            let mut result = text.chars().take(max_chars).collect::<String>();
            if text.chars().count() > max_chars {
                result.push('…');
            }
            result
        };
        let diagnostic = error_text.contains("Diagnostic error:");
        let diagnostic_file = if diagnostic {
            extract_file_paths(error_text).into_iter().next()
        } else {
            None
        };
        let category = if diagnostic || command.is_none() {
            MemoryCategory::BugPostmortem
        } else {
            MemoryCategory::CommandRecipe
        };
        let key = if let Some(path) = &diagnostic_file {
            format!("postmortem/{path}")
        } else if diagnostic {
            format!("postmortem/{tool_name}")
        } else {
            command.map_or_else(
                || format!("recovery/{tool_name}/{}", summarize(error_text.trim(), 64)),
                |command| format!("recipe/{tool_name}/{}", summarize(command.trim(), 120)),
            )
        };
        let edit = calls.iter().rfind(|call| {
            call.task == failed.task
                && !call.is_error
                && is_edit_tool(call.name)
                && call.started > failed.completed
                && call.completed < success.started
        });
        let location = diagnostic_file.as_deref().unwrap_or(tool_name);
        let prefix = if diagnostic {
            format!(
                "Diagnostic error in {location}: {}",
                summarize(error_text.trim(), 400)
            )
        } else {
            format!(
                "After {tool_name} failed with: {}",
                summarize(error_text.trim(), 400)
            )
        };
        let repair = edit.map_or_else(String::new, |edit| {
            format!("Recovered after a {} edit.\n", edit.name)
        });
        let check = command.map_or_else(|| format!("{tool_name} {}", success.args), str::to_owned);
        let content = with_origin(format!(
            "{prefix}\n{repair}The verified recovery was: {check}\nSuccessful result: {}\nEvidence: failed call {}; successful call {}.",
            summarize(success_text.trim(), 500), failed.id, success.id,
        ), RUNTIME_ORIGIN);
        let candidate = entry(workspace, session_id, category, key.clone(), content);
        if validate_entry(&candidate).is_ok() {
            entries.insert((category as u8, key), candidate);
        }
    }
    let mut entries: Vec<_> = entries.into_values().collect();
    entries.sort_by(|a, b| (a.category as u8, &a.key).cmp(&(b.category as u8, &b.key)));
    entries
}

impl AthenaMemoryStore {
    /// Extract preferences and architecture conventions from runtime-observed
    /// conversation turns. Turn text alone cannot certify tool recoveries; use
    /// `curate_from_execution_evidence` with completed journal records for those.
    /// Identical inputs produce stable IDs and atomic updates.
    pub async fn curate_from_turns(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
    ) -> Result<Vec<String>, AthenaError> {
        // Conversation turns do not contain post-hook arguments or durable
        // completion state, so this compatibility path preserves preferences
        // but cannot certify execution recoveries.
        self.curate_with_origin(workspace, session_id, turns, RUNTIME_ORIGIN, &[])
            .await
    }

    /// Curate turns supplied by the memory_curate tool. User-supplied results
    /// are not execution evidence, while explicit preferences retain origin.
    pub async fn curate_supplied_turns(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
    ) -> Result<Vec<String>, AthenaError> {
        self.curate_with_origin(workspace, session_id, turns, SUPPLIED_ORIGIN, &[])
            .await
    }

    /// Curate runtime-observed turns using completed, call-correlated journal
    /// records. Only this path may create verified recovery memories.
    pub async fn curate_from_execution_evidence(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
        evidence: &[CompletedToolExecution],
    ) -> Result<Vec<String>, AthenaError> {
        self.curate_with_origin(workspace, session_id, turns, RUNTIME_ORIGIN, evidence)
            .await
    }

    async fn curate_with_origin(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
        origin: MemoryOrigin,
        evidence: &[CompletedToolExecution],
    ) -> Result<Vec<String>, AthenaError> {
        let entries = curate_entries(workspace, session_id, turns, origin, evidence);
        let ids = entries.iter().map(|entry| entry.id.clone()).collect();
        self.import_curated_entries(entries.clone(), origin).await?;
        for postmortem in entries
            .iter()
            .filter(|entry| entry.category == MemoryCategory::BugPostmortem)
        {
            // Content-only extraction: keys like `postmortem/<path>` are
            // labels and would corrupt the referenced-path set.
            let paths = extract_file_paths(&postmortem.content);
            if paths.is_empty() {
                continue;
            }
            for other in entries.iter().filter(|entry| entry.id != postmortem.id) {
                let shared = extract_file_paths(&other.content)
                    .into_iter()
                    .any(|path| paths.contains(&path));
                if shared {
                    let relation = if other.category == MemoryCategory::CommandRecipe {
                        "fixes"
                    } else {
                        "relates_to"
                    };
                    self.link_entries(&postmortem.id, &other.id, relation, 1.0)
                        .await?;
                }
            }
        }
        Ok(ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{ContentBlock, ConversationTurn, TurnRole};

    fn turn(role: TurnRole, blocks: Vec<ContentBlock>) -> ConversationTurn {
        ConversationTurn {
            id: uuid::Uuid::new_v4().to_string(),
            parent_id: None,
            role,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }

    #[test]
    fn version_numbers_stay_inside_single_preferences() {
        let entries = curate_entries(
            None,
            "session-split",
            &[turn(
                TurnRole::User,
                vec![ContentBlock::Text {
                    text: "Always use rustfmt. Prefer cargo clippy 0.29 on this workspace.".into(),
                    cache_control: None,
                }],
            )],
            RUNTIME_ORIGIN,
            &[],
        );
        let preferred = entries
            .iter()
            .find(|entry| entry.key.starts_with("preference/cargo"))
            .unwrap();
        assert!(preferred.content.contains("0.29"), "{}", preferred.content);
        assert!(!entries.iter().any(|entry| entry.content.trim() == "29"));
        // Punctuation that ends a word still splits statements.
        assert_eq!(sentences("Stop. Start").len(), 2);
        assert_eq!(sentences("rust 1.75.0 and clippy 0.29").len(), 1);
        assert_eq!(sentences("Just a period. Another! Third? Done").len(), 4);
    }

    #[tokio::test]
    async fn turn_only_curation_preserves_preferences_without_certifying_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let store = AthenaMemoryStore::open(dir.path().join("curator.sqlite")).unwrap();
        let turns = vec![
            turn(
                TurnRole::User,
                vec![ContentBlock::Text {
                    text: "Always use rustfmt. Never run cargo clean.".into(),
                    cache_control: None,
                }],
            ),
            turn(
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "a".into(),
                    name: "shell".into(),
                    args: serde_json::json!({"command":"cargo test --manifest-path crates/athena-memory/Cargo.toml"}),
                }],
            ),
            turn(
                TurnRole::Tool,
                vec![ContentBlock::ToolResult {
                    tool_call_id: "a".into(),
                    tool_name: "shell".into(),
                    content: "could not find manifest".into(),
                    is_error: true,
                    cache_control: None,
                }],
            ),
            turn(
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "b".into(),
                    name: "shell".into(),
                    args: serde_json::json!({"command":"cargo test --manifest-path crates/athena-memory/Cargo.toml"}),
                }],
            ),
            turn(
                TurnRole::Tool,
                vec![ContentBlock::ToolResult {
                    tool_call_id: "b".into(),
                    tool_name: "shell".into(),
                    content: "test result: ok".into(),
                    is_error: false,
                    cache_control: None,
                }],
            ),
        ];
        let ids = store
            .curate_from_turns(Some(dir.path()), "session-curator", &turns)
            .await
            .unwrap();
        assert_eq!(ids.len(), 2);
        assert_eq!(
            ids,
            store
                .curate_from_turns(Some(dir.path()), "session-curator", &turns)
                .await
                .unwrap()
        );
        let active = store.active_entries(dir.path()).await.unwrap();
        assert_eq!(active.len(), 2);
        assert!(!active
            .iter()
            .any(|entry| entry.category == MemoryCategory::CommandRecipe));
        assert!(active
            .iter()
            .any(|entry| entry.content.contains("Always use rustfmt")));
    }
}
