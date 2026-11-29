//! Narrow, typed tools for persistent memory. Workspace scope comes from the
//! execution context and cannot be overridden by tool arguments.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, ConversationTurn, MemoryCategory, MemoryEngine, MemoryEntry, MemoryQuery, Tool,
    ToolExecutionContext, ToolOutput, ToolSchema,
};
use chrono::Utc;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::AthenaMemoryStore;

const MAX_RECALL_LIMIT: usize = 1_000;

#[derive(Clone, Copy)]
enum Operation {
    Remember,
    Recall,
    Forget,
    Profile,
    Curate,
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::Remember => "memory_remember",
            Self::Recall => "memory_recall",
            Self::Forget => "memory_forget",
            Self::Profile => "memory_profile",
            Self::Curate => "memory_curate",
        }
    }

    fn read_only(self) -> bool {
        matches!(self, Self::Recall | Self::Profile)
    }
}

struct MemoryTool {
    store: AthenaMemoryStore,
    operation: Operation,
}

pub(crate) fn memory_tools(store: &AthenaMemoryStore) -> Vec<Arc<dyn Tool>> {
    [
        Operation::Remember,
        Operation::Recall,
        Operation::Forget,
        Operation::Profile,
        Operation::Curate,
    ]
    .into_iter()
    .map(|operation| {
        Arc::new(MemoryTool {
            store: store.clone(),
            operation,
        }) as Arc<dyn Tool>
    })
    .collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RememberArgs {
    category: MemoryCategory,
    key: String,
    content: String,
    #[serde(default)]
    global: bool,
    #[serde(default = "default_confidence")]
    confidence: f32,
}

fn default_confidence() -> f32 {
    1.0
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecallArgs {
    query: String,
    #[serde(default)]
    category: Option<MemoryCategory>,
    #[serde(default = "default_limit")]
    limit: usize,
}

fn default_limit() -> usize {
    10
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForgetArgs {
    id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileArgs {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CurateArgs {
    turns: Vec<ConversationTurn>,
}

fn tool_error(name: &str, message: &str) -> AthenaError {
    AthenaError::Tool {
        tool: name.to_owned(),
        message: message.to_owned(),
    }
}

fn decode<T: DeserializeOwned>(args: Value, name: &str) -> Result<T, AthenaError> {
    if !args.is_object() {
        return Err(tool_error(name, "arguments must be a JSON object"));
    }
    // Deserialization errors can quote supplied values, including secrets. Keep
    // the error independent of the argument contents.
    serde_json::from_value(args)
        .map_err(|_| tool_error(name, "invalid arguments; follow the tool input schema"))
}

fn output(value: Value) -> ToolOutput {
    ToolOutput {
        output: value.to_string(),
        is_error: false,
        metadata: BTreeMap::new(),
    }
}

fn category_schema() -> Value {
    json!({
        "type": "string",
        "enum": ["architecture_fact", "user_preference", "bug_postmortem", "command_recipe"]
    })
}

fn profile_category_order(category: MemoryCategory) -> u8 {
    match category {
        MemoryCategory::UserPreference => 0,
        MemoryCategory::ArchitectureFact => 1,
        MemoryCategory::CommandRecipe => 2,
        MemoryCategory::BugPostmortem => 3,
    }
}

#[async_trait]
impl Tool for MemoryTool {
    fn schema(&self) -> ToolSchema {
        let (description, input_schema) = match self.operation {
            Operation::Remember => (
                "Save a typed fact, superseding any active fact with the same workspace, category, and key. Secrets are rejected. Set global to make it available in every workspace.",
                json!({
                    "type": "object",
                    "properties": {
                        "category": category_schema(),
                        "key": {"type": "string", "minLength": 1},
                        "content": {"type": "string", "minLength": 1},
                        "global": {"type": "boolean", "default": false},
                        "confidence": {"type": "number", "minimum": 0, "maximum": 1, "default": 1}
                    },
                    "required": ["category", "key", "content"],
                    "additionalProperties": false
                }),
            ),
            Operation::Recall => (
                "Search active workspace and global memories with hybrid lexical and hashed-vector ranking. An empty query lists active memories.",
                json!({
                    "type": "object",
                    "properties": {
                        "query": {"type": "string"},
                        "category": category_schema(),
                        "limit": {"type": "integer", "minimum": 1, "maximum": MAX_RECALL_LIMIT, "default": 10}
                    },
                    "required": ["query"],
                    "additionalProperties": false
                }),
            ),
            Operation::Forget => (
                "Soft-retire an active memory by id within the current workspace or global scope, preserving its audit history.",
                json!({
                    "type": "object",
                    "properties": {"id": {"type": "string", "minLength": 1}},
                    "required": ["id"],
                    "additionalProperties": false
                }),
            ),
            Operation::Profile => (
                "Read the active user preferences and architecture facts visible to the current workspace, in deterministic order.",
                json!({
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false
                }),
            ),
            Operation::Curate => (
                "Extract explicit user preferences and verified tool recoveries from supplied conversation turns.",
                json!({
                    "type": "object",
                    "properties": {"turns": {"type": "array", "items": {"type": "object"}}},
                    "required": ["turns"],
                    "additionalProperties": false
                }),
            ),
        };
        ToolSchema {
            name: self.operation.name().to_owned(),
            description: description.to_owned(),
            input_schema,
            defer_loading: false,
            read_only: self.operation.read_only(),
        }
    }

    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let name = self.operation.name();
        match self.operation {
            Operation::Remember => {
                let args: RememberArgs = decode(args, name)?;
                if args.key.trim().is_empty() || args.content.trim().is_empty() {
                    return Err(tool_error(name, "key and content must not be blank"));
                }
                if !args.confidence.is_finite() || !(0.0..=1.0).contains(&args.confidence) {
                    return Err(tool_error(
                        name,
                        "confidence must be finite and between 0 and 1",
                    ));
                }
                let entry = MemoryEntry {
                    id: Uuid::new_v4().to_string(),
                    workspace: if args.global {
                        None
                    } else {
                        Some(ctx.cwd.clone())
                    },
                    category: args.category,
                    key: args.key,
                    content: args.content,
                    confidence: args.confidence,
                    provenance_session_id: Some(ctx.session_id.clone()),
                    updated_at: Utc::now(),
                    superseded_by: None,
                };
                let id = self.store.remember(entry).await?;
                Ok(output(json!({"id": id})))
            }
            Operation::Recall => {
                let args: RecallArgs = decode(args, name)?;
                if args.limit == 0 || args.limit > MAX_RECALL_LIMIT {
                    return Err(tool_error(name, "limit must be between 1 and 1000"));
                }
                let entries = self
                    .store
                    .recall(&MemoryQuery {
                        query: args.query,
                        workspace: Some(ctx.cwd.clone()),
                        category: args.category,
                        limit: args.limit,
                    })
                    .await?;
                Ok(output(serde_json::to_value(entries)?))
            }
            Operation::Forget => {
                let args: ForgetArgs = decode(args, name)?;
                if args.id.trim().is_empty() {
                    return Err(tool_error(name, "id must not be blank"));
                }
                let forgotten = self.store.forget_scoped(&args.id, &ctx.cwd).await?;
                Ok(output(json!({"id": args.id, "forgotten": forgotten})))
            }
            Operation::Profile => {
                let _: ProfileArgs = decode(args, name)?;
                let mut entries = self.store.active_entries(&ctx.cwd).await?;
                entries.retain(|entry| {
                    matches!(
                        entry.category,
                        MemoryCategory::UserPreference | MemoryCategory::ArchitectureFact
                    )
                });
                entries.sort_by(|a, b| {
                    profile_category_order(a.category)
                        .cmp(&profile_category_order(b.category))
                        .then_with(|| a.key.cmp(&b.key))
                        .then_with(|| a.workspace.cmp(&b.workspace))
                        .then_with(|| a.id.cmp(&b.id))
                });
                Ok(output(serde_json::to_value(entries)?))
            }
            Operation::Curate => {
                let args: CurateArgs = decode(args, name)?;
                let ids = self
                    .store
                    .curate_from_turns(Some(&ctx.cwd), &ctx.session_id, &args.turns)
                    .await?;
                Ok(output(json!({"ids": ids})))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{
        ApprovalDecision, ApprovalGate, ApprovalRequest, ContentBlock, ConversationTurn,
        EditStrategy, SandboxMode, TurnRole,
    };

    struct UnusedGate;

    #[async_trait]
    impl ApprovalGate for UnusedGate {
        async fn request_approval(
            &self,
            _request: ApprovalRequest,
        ) -> Result<ApprovalDecision, AthenaError> {
            Err(AthenaError::Config(
                "memory tools should not call the approval gate".into(),
            ))
        }
    }

    fn context(cwd: &std::path::Path) -> ToolExecutionContext {
        ToolExecutionContext {
            session_id: "tool-validation-test".into(),
            cwd: cwd.to_path_buf(),
            worktree_path: None,
            sandbox_mode: SandboxMode::Restricted,
            edit_strategy: EditStrategy::ApplyPatch,
            approval_gate: Arc::new(UnusedGate),
        }
    }

    #[tokio::test]
    async fn malformed_arguments_cannot_change_memory_or_echo_values() {
        let directory = tempfile::tempdir().unwrap();
        let store = AthenaMemoryStore::open(directory.path().join("memory.db")).unwrap();
        let ctx = context(directory.path());
        let tools = memory_tools(&store);
        let invalid = [
            (
                "memory_remember",
                json!({"category": "architecture_fact", "key": "k", "content": "v", "confidence": -0.1}),
            ),
            (
                "memory_remember",
                json!({"category": "architecture_fact", "key": "k", "content": "v", "confidence": 1.1}),
            ),
            (
                "memory_remember",
                json!({"category": "architecture_fact", "key": "  ", "content": "v"}),
            ),
            (
                "memory_remember",
                json!({"category": "architecture_fact", "key": "k", "content": "v", "global": "false"}),
            ),
            (
                "memory_remember",
                json!({"category": "architecture_fact", "key": "k", "content": "v", "workspace": "elsewhere"}),
            ),
            (
                "memory_remember",
                json!({"category": "sk-never-echo-this-value", "key": "k", "content": "v"}),
            ),
            ("memory_recall", json!({"query": "anything", "limit": 0})),
            ("memory_recall", json!({"query": "anything", "limit": -1})),
            ("memory_recall", json!({"query": "anything", "limit": 1001})),
            (
                "memory_recall",
                json!({"query": "anything", "workspace": "elsewhere"}),
            ),
            ("memory_forget", json!({"id": " \t"})),
            ("memory_forget", json!({"id": "any", "global": true})),
            ("memory_profile", json!({"workspace": "elsewhere"})),
            ("memory_profile", json!([])),
        ];
        for (name, arguments) in invalid {
            let tool = tools
                .iter()
                .find(|tool| tool.schema().name == name)
                .unwrap();
            let error = tool.execute(arguments, &ctx).await.unwrap_err();
            assert!(!error.to_string().contains("sk-never-echo-this-value"));
        }
        assert!(store
            .active_entries(directory.path())
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn remember_rejects_multiline_credentials_without_echoing_them() {
        let directory = tempfile::tempdir().unwrap();
        let store = AthenaMemoryStore::open(directory.path().join("memory.db")).unwrap();
        let ctx = context(directory.path());
        let tools = memory_tools(&store);
        let remember = tools
            .iter()
            .find(|tool| tool.schema().name == "memory_remember")
            .unwrap();
        for content in [
            "Authorization: Bearer\nCREDENTIAL_VALUE_DO_NOT_ECHO",
            "api_key\n=\nCREDENTIAL_VALUE_DO_NOT_ECHO",
        ] {
            let error = remember
                .execute(
                    json!({
                        "category": "architecture_fact", "key": "connection", "content": content
                    }),
                    &ctx,
                )
                .await
                .unwrap_err();
            assert!(!error.to_string().contains("CREDENTIAL_VALUE_DO_NOT_ECHO"));
        }
        assert!(store
            .active_entries(directory.path())
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn memory_curate_tool_saves_explicit_user_preferences() {
        let directory = tempfile::tempdir().unwrap();
        let store = AthenaMemoryStore::open(directory.path().join("curate-tool.sqlite")).unwrap();
        let ctx = context(directory.path());
        let curate = memory_tools(&store)
            .into_iter()
            .find(|tool| tool.schema().name == "memory_curate")
            .unwrap();
        let turn = ConversationTurn {
            id: "user-turn".into(),
            parent_id: None,
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: "Always use rustfmt".into(),
                cache_control: None,
            }],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        };
        let result = curate
            .execute(json!({"turns": [turn]}), &ctx)
            .await
            .unwrap();
        let response: Value = serde_json::from_str(&result.output).unwrap();
        assert_eq!(response["ids"].as_array().unwrap().len(), 1);
        let entries = store.active_entries(directory.path()).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].category, MemoryCategory::UserPreference);
        assert_eq!(
            entries[0].provenance_session_id.as_deref(),
            Some("tool-validation-test")
        );
    }
}
