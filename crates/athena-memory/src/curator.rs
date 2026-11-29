//! Deterministic extraction of explicit preferences and verified recoveries.

use std::collections::HashMap;
use std::path::Path;

use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, MemoryCategory, MemoryEntry, TurnRole,
};
use chrono::Utc;
use sha2::{Digest, Sha256};

use crate::store::validate_entry;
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

fn preference(statement: &str) -> Option<(String, String)> {
    let normalized = statement.trim().trim_matches(['-', '*', '+', ' ']);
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
                for statement in text.lines().flat_map(|line| line.split(['.', '!', '?'])) {
                    if let Some((key, content)) = preference(statement) {
                        let candidate = entry(
                            workspace,
                            session_id,
                            MemoryCategory::UserPreference,
                            key.clone(),
                            content,
                        );
                        if validate_entry(&candidate).is_ok() {
                            entries.insert((MemoryCategory::UserPreference as u8, key), candidate);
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
            let category = if command.is_some() {
                MemoryCategory::CommandRecipe
            } else {
                MemoryCategory::BugPostmortem
            };
            let summarize = |text: &str, max_chars: usize| {
                let mut result = text.chars().take(max_chars).collect::<String>();
                if text.chars().count() > max_chars {
                    result.push('…');
                }
                result
            };
            let key = command.as_ref().map_or_else(
                || format!("recovery/{tool_name}/{}", summarize(error_text.trim(), 64)),
                |command| format!("recipe/{tool_name}/{}", summarize(command.trim(), 120)),
            );
            let content = if let Some(command) = command {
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
    /// Extract explicit user preferences and tool recoveries from a completed
    /// conversation. Identical inputs produce stable IDs and atomic updates.
    pub async fn curate_from_turns(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
    ) -> Result<Vec<String>, AthenaError> {
        let entries = curate_entries(workspace, session_id, turns);
        let ids = entries.iter().map(|entry| entry.id.clone()).collect();
        self.import_entries(entries).await?;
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
