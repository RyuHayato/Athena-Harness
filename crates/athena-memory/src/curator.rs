//! Deterministic extraction of explicit preferences, repository architecture
//! conventions, and verified compiler-diagnostic recoveries.

use std::collections::HashMap;
use std::path::Path;

use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, MemoryCategory, MemoryEntry, TurnRole,
};
use chrono::Utc;
use sha2::{Digest, Sha256};

use crate::graph::extract_file_paths;
use crate::store::{reject_secrets, validate_entry};
use crate::AthenaMemoryStore;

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
    let normalized = normalized.strip_suffix(['.', '!', '?']).unwrap_or(normalized);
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
    let normalized = normalized.strip_suffix(['.', '!', '?']).unwrap_or(normalized);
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

fn tool_text(block: &ContentBlock) -> Option<(&str, bool, &str)> {
    match block {
        ContentBlock::ToolResult {
            tool_name,
            content,
            is_error,
            ..
        } => Some((tool_name, *is_error, content)),
        _ => None,
    }
}

fn curate_entries(
    workspace: Option<&Path>,
    session_id: &str,
    turns: &[ConversationTurn],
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
                        let candidate = entry(workspace, session_id, category, key.clone(), content);
                        if validate_entry(&candidate).is_ok() {
                            entries.insert((category as u8, key), candidate);
                        }
                    }
                }
            }
        }
    }

    for (error_index, error_turn) in turns.iter().enumerate() {
        for error_block in &error_turn.blocks {
            let Some((tool_name, true, error_text)) = tool_text(error_block) else {
                continue;
            };
            let Some((success_index, success_text)) = turns
                .iter()
                .enumerate()
                .skip(error_index + 1)
                .find_map(|(index, turn)| {
                    turn.blocks.iter().filter_map(tool_text).find_map(
                        |(success_tool, is_error, text)| {
                            (success_tool == tool_name && !is_error).then_some((index, text))
                        },
                    )
                })
            else {
                continue;
            };
            let command = turns[..=success_index]
                .iter()
                .flat_map(|turn| turn.blocks.iter())
                .filter_map(|block| match block {
                    ContentBlock::ToolUse { name, args, .. } if name == tool_name => args
                        .get("command")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned),
                    _ => None,
                })
                .next_back();
            // Check complete sources before summaries can cut a credential in half.
            if [tool_name, error_text, success_text]
                .into_iter()
                .chain(command.as_deref())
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
            // A compiler-diagnostic chain is a postmortem keyed to the file it
            // concerns, even when the recovery happened to run a command.
            let diagnostic = error_text.contains("Diagnostic error:");
            let diagnostic_file = if diagnostic {
                extract_file_paths(error_text).into_iter().next()
            } else {
                None
            };
            let category = if diagnostic {
                MemoryCategory::BugPostmortem
            } else if command.is_some() {
                MemoryCategory::CommandRecipe
            } else {
                MemoryCategory::BugPostmortem
            };
            let key = if let Some(path) = &diagnostic_file {
                format!("postmortem/{path}")
            } else if diagnostic {
                format!("postmortem/{tool_name}")
            } else {
                command.as_ref().map_or_else(
                    || format!("recovery/{tool_name}/{}", summarize(error_text.trim(), 64)),
                    |command| format!("recipe/{tool_name}/{}", summarize(command.trim(), 120)),
                )
            };
            let content = if diagnostic {
                let edit_tool = turns[error_index + 1..=success_index]
                    .iter()
                    .flat_map(|turn| turn.blocks.iter())
                    .filter_map(|block| match block {
                        ContentBlock::ToolUse { name, .. } if is_edit_tool(name) => {
                            Some(name.as_str())
                        }
                        _ => None,
                    })
                    .next_back();
                let location = diagnostic_file.as_deref().unwrap_or(tool_name);
                match (edit_tool, command) {
                    (Some(edit_tool), Some(command)) => format!(
                        "Diagnostic error in {location}: {}\nRecovered after a {edit_tool} edit, verified with: {command}\nSuccessful result: {}",
                        summarize(error_text.trim(), 400),
                        summarize(success_text.trim(), 500)
                    ),
                    (Some(edit_tool), None) => format!(
                        "Diagnostic error in {location}: {}\nRecovered after a {edit_tool} edit; a later {tool_name} invocation succeeded: {}",
                        summarize(error_text.trim(), 400),
                        summarize(success_text.trim(), 500)
                    ),
                    (None, Some(command)) => format!(
                        "Diagnostic error in {location}: {}\nThe verified recovery was: {command}\nSuccessful result: {}",
                        summarize(error_text.trim(), 400),
                        summarize(success_text.trim(), 500)
                    ),
                    (None, None) => format!(
                        "Diagnostic error in {location}: {}\nA later invocation succeeded: {}",
                        summarize(error_text.trim(), 400),
                        summarize(success_text.trim(), 500)
                    ),
                }
            } else if let Some(command) = command {
                format!(
                    "After {tool_name} failed with: {}\nThe verified recovery was: {command}\nSuccessful result: {}",
                    summarize(error_text.trim(), 400),
                    summarize(success_text.trim(), 500)
                )
            } else {
                format!(
                    "{tool_name} failed with: {}\nA later invocation succeeded: {}",
                    summarize(error_text.trim(), 400),
                    summarize(success_text.trim(), 500)
                )
            };
            let candidate = entry(workspace, session_id, category, key.clone(), content);
            if validate_entry(&candidate).is_ok() {
                entries.insert((category as u8, key), candidate);
            }
        }
    }
    let mut entries: Vec<_> = entries.into_values().collect();
    entries.sort_by(|a, b| (a.category as u8, &a.key).cmp(&(b.category as u8, &b.key)));
    entries
}

impl AthenaMemoryStore {
    /// Extract explicit user preferences, repository architecture conventions,
    /// and tool recoveries (including compiler-diagnostic postmortems) from a
    /// completed conversation. Identical inputs produce stable IDs and atomic
    /// updates; postmortems gain `fixes` edges to recovered recipes and
    /// `relates_to` edges to entries referencing the same files.
    pub async fn curate_from_turns(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
    ) -> Result<Vec<String>, AthenaError> {
        let entries = curate_entries(workspace, session_id, turns);
        let ids = entries.iter().map(|entry| entry.id.clone()).collect();
        self.import_entries(entries.clone()).await?;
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
                    text: "Always use rustfmt. Prefer cargo clippy 0.29 on this workspace."
                        .into(),
                    cache_control: None,
                }],
            )],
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
    async fn curates_preferences_and_verified_recoveries_idempotently() {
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
        assert_eq!(ids.len(), 3);
        assert_eq!(
            ids,
            store
                .curate_from_turns(Some(dir.path()), "session-curator", &turns)
                .await
                .unwrap()
        );
        let active = store.active_entries(dir.path()).await.unwrap();
        assert_eq!(active.len(), 3);
        assert!(active
            .iter()
            .any(|entry| entry.category == MemoryCategory::CommandRecipe));
        assert!(active
            .iter()
            .any(|entry| entry.content.contains("Always use rustfmt")));
    }
}
