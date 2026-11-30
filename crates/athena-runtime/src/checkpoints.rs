//! Session-scoped checkpoint listing and rewind-to-checkpoint tools.
//!
//! `checkpoint_list` is a read-only inventory of the active chain's shadow
//! checkpoints. `checkpoint_restore` rewinds both the workspace files (via the
//! toolset shadow snapshot) and the persisted active turn pointer back to a
//! chosen checkpoint SHA or turn id; in `SandboxMode::Restricted` it requires
//! an explicit approval first.
use crate::store::EventStore;
use athena_contract::{
    ApprovalDecision, ApprovalRequest, AthenaError, Tool, ToolExecutionContext, ToolOutput,
    ToolSchema, ToolsetProvider,
};
use chrono::Utc;
use serde::Serialize;
use serde_json::json;
use std::sync::Arc;

/// One restorable checkpoint of the active conversation chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CheckpointRecord {
    pub index: usize,
    pub turn_id: String,
    pub shadow_commit_sha: String,
    pub timestamp: String,
    pub turn_preview: String,
}

/// Maximum characters kept in a checkpoint turn preview.
const PREVIEW_CHARS: usize = 80;

pub(crate) fn tools(
    store: EventStore,
    toolset: Arc<dyn ToolsetProvider>,
) -> Vec<Arc<dyn Tool>> {
    vec![
        Arc::new(CheckpointListTool { store: store.clone() }),
        Arc::new(CheckpointRestoreTool { store, toolset }),
    ]
}

fn turn_preview(turn: &athena_contract::ConversationTurn) -> String {
    let text = turn
        .blocks
        .iter()
        .find_map(|block| match block {
            athena_contract::ContentBlock::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .unwrap_or_default();
    let preview: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = preview.chars();
    let truncated: String = chars.by_ref().take(PREVIEW_CHARS).collect();
    if chars.next().is_some() {
        let mut cut: String = preview.chars().take(PREVIEW_CHARS - 1).collect();
        cut.push('…');
        cut
    } else {
        truncated
    }
}

async fn active_chain_records(
    store: &EventStore,
    session_id: &str,
) -> Result<Vec<CheckpointRecord>, AthenaError> {
    let events = store.checkpoint_records(session_id).await?;
    let turns = store.turns(session_id).await?;
    // Only checkpoints whose turn still sits on the active chain are
    // restorable state; abandoned branches keep their events but are hidden.
    let on_chain: std::collections::HashSet<&str> =
        turns.iter().map(|turn| turn.id.as_str()).collect();
    let mut records = Vec::new();
    for event in events {
        if !on_chain.contains(event.turn_id.as_str()) {
            continue;
        }
        let turn = turns.iter().find(|turn| turn.id == event.turn_id);
        records.push(CheckpointRecord {
            index: records.len(),
            turn_id: event.turn_id,
            shadow_commit_sha: event.shadow_commit_sha,
            timestamp: event.timestamp.to_rfc3339(),
            turn_preview: turn.map(turn_preview).unwrap_or_default(),
        });
    }
    Ok(records)
}

struct CheckpointListTool {
    store: EventStore,
}

#[async_trait::async_trait]
impl Tool for CheckpointListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "checkpoint_list".into(),
            description:
                "List the named checkpoints recorded for this session (index, turn id, shadow commit SHA, timestamp, prompt preview)."
                    .into(),
            input_schema: json!({"type":"object","properties":{}}),
            defer_loading: false,
            read_only: true,
        }
    }

    async fn execute(
        &self,
        _args: serde_json::Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let records = active_chain_records(&self.store, &ctx.session_id).await?;
        Ok(ToolOutput {
            output: serde_json::to_string(&records)?,
            is_error: false,
            metadata: Default::default(),
        })
    }
}

#[derive(serde::Deserialize)]
struct RestoreArgs {
    /// Checkpoint shadow commit SHA or turn id to rewind to.
    checkpoint: String,
}

struct CheckpointRestoreTool {
    store: EventStore,
    toolset: Arc<dyn ToolsetProvider>,
}

#[async_trait::async_trait]
impl Tool for CheckpointRestoreTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "checkpoint_restore".into(),
            description:
                "Rewind the workspace files and the conversation turn pointer back to a recorded checkpoint (by shadow commit SHA or turn id)."
                    .into(),
            input_schema: json!({
                "type":"object",
                "properties":{
                    "checkpoint":{"type":"string","description":"Shadow commit SHA or turn id from checkpoint_list"}
                },
                "required":["checkpoint"]
            }),
            defer_loading: false,
            read_only: false,
        }
    }

    async fn execute(
        &self,
        args: serde_json::Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let args: RestoreArgs = serde_json::from_value(args)?;
        let records = active_chain_records(&self.store, &ctx.session_id).await?;
        let record = records
            .iter()
            .find(|record| {
                record.shadow_commit_sha == args.checkpoint || record.turn_id == args.checkpoint
            })
            .cloned()
            .ok_or_else(|| AthenaError::Tool {
                tool: "checkpoint_restore".into(),
                message: format!(
                    "unknown checkpoint {} for session {}; call checkpoint_list first",
                    args.checkpoint, ctx.session_id
                ),
            })?;
        if ctx.sandbox_mode == athena_contract::SandboxMode::Restricted {
            let request = ApprovalRequest {
                id: uuid::Uuid::new_v4().to_string(),
                session_id: ctx.session_id.clone(),
                tool_name: "checkpoint_restore".into(),
                summary: format!(
                    "Rewind workspace and conversation to checkpoint {} (turn {})",
                    record.shadow_commit_sha, record.turn_id
                ),
                command_or_path: record.shadow_commit_sha.clone(),
                prefix_rule_candidate: None,
                created_at: Utc::now(),
            };
            match ctx.approval_gate.request_approval(request).await? {
                ApprovalDecision::AllowOnce | ApprovalDecision::AllowPrefix { .. } => {}
                ApprovalDecision::Deny { feedback } => {
                    return Ok(ToolOutput {
                        output: format!(
                            "checkpoint restore denied: {}",
                            feedback.unwrap_or_else(|| "approval denied".into())
                        ),
                        is_error: true,
                        metadata: Default::default(),
                    });
                }
            }
        }
        // Restore files first: a failed snapshot restore must never leave the
        // persisted head pointing at unrestored files.
        if !record.shadow_commit_sha.is_empty() {
            self.toolset
                .restore_snapshot(&ctx.cwd, &record.shadow_commit_sha)
                .await?;
        }
        self.store
            .restore_to_turn(&ctx.session_id, &record.turn_id)
            .await?;
        let message = format!(
            "Restored checkpoint {} (turn {}); conversation rewound.",
            record.shadow_commit_sha, record.turn_id
        );
        self.store
            .append_event(athena_contract::HarnessEvent::Notice {
                session_id: ctx.session_id.clone(),
                message: message.clone(),
                timestamp: Utc::now(),
            })
            .await?;
        Ok(ToolOutput {
            output: serde_json::to_string(&json!({
                "restored_turn_id": record.turn_id,
                "restored_shadow_commit_sha": record.shadow_commit_sha,
                "checkpoint_timestamp": record.timestamp,
                "message": message,
            }))?,
            is_error: false,
            metadata: Default::default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{ContentBlock, ConversationTurn, TurnRole};
    use chrono::Utc as ChronoUtc;

    fn turn_with_text(id: &str, text: &str) -> ConversationTurn {
        ConversationTurn {
            id: id.into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: text.into(),
                cache_control: None,
            }],
            created_at: ChronoUtc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }

    #[test]
    fn previews_collapse_whitespace_and_truncate_without_panic() {
        let short = turn_with_text("a", "fix the parser bug");
        assert_eq!(turn_preview(&short), "fix the parser bug");
        let spaced = turn_with_text("b", "  keep\n\tit  tidy  ");
        assert_eq!(turn_preview(&spaced), "keep it tidy");
        let long = turn_with_text("c", &"x".repeat(500));
        let preview = turn_preview(&long);
        assert_eq!(preview.chars().count(), PREVIEW_CHARS);
        assert!(preview.ends_with('…'));
        let empty = turn_with_text("d", "");
        assert_eq!(turn_preview(&empty), "");
    }

    #[tokio::test]
    async fn active_chain_records_hide_abandoned_branch_checkpoints() {
        let dir = tempfile::tempdir().unwrap();
        let store = EventStore::open(dir.path().join("cp.sqlite")).unwrap();
        store
            .create_session("s", dir.path(), "checkpoints")
            .await
            .unwrap();
        let mut kept = turn_with_text("keep", "persisted prompt");
        kept.parent_id = None;
        store.append_turn("s", kept.clone()).await.unwrap();
        let mut abandoned = turn_with_text("drop", "abandoned prompt");
        abandoned.parent_id = Some("keep".into());
        store.append_turn("s", abandoned.clone()).await.unwrap();
        store
            .restore_to_turn("s", "keep")
            .await
            .unwrap();
        for (turn_id, sha) in [("keep", "sha-keep"), ("drop", "sha-drop")] {
            store
                .append_event(athena_contract::HarnessEvent::CheckpointCreated {
                    session_id: "s".into(),
                    shadow_commit_sha: sha.into(),
                    turn_id: turn_id.into(),
                    timestamp: ChronoUtc::now(),
                })
                .await
                .unwrap();
        }
        let records = active_chain_records(&store, "s").await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].index, 0);
        assert_eq!(records[0].turn_id, "keep");
        assert_eq!(records[0].shadow_commit_sha, "sha-keep");
        assert_eq!(records[0].turn_preview, "persisted prompt");
    }
}
