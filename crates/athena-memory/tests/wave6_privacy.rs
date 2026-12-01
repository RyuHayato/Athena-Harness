//! Wave-6 privacy regressions use synthetic credentials and temporary stores.

mod common;

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, ContentBlock, ConversationTurn,
    EditStrategy, MemoryCategory, MemoryEngine, MemoryEntry, SandboxMode, ToolExecutionContext,
    TurnRole,
};
use athena_memory::AthenaMemoryStore;
use chrono::Utc;
use serde_json::json;

fn fact(id: &str, workspace: Option<&Path>) -> MemoryEntry {
    MemoryEntry {
        id: id.into(),
        workspace: workspace.map(Path::to_path_buf),
        category: MemoryCategory::ArchitectureFact,
        key: id.into(),
        content: "The parser owns src/parser.rs".into(),
        confidence: 0.9,
        provenance_session_id: Some("wave6-synthetic".into()),
        updated_at: Utc::now(),
        superseded_by: None,
    }
}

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

fn result(content: String, is_error: bool) -> ContentBlock {
    ContentBlock::ToolResult {
        tool_call_id: if is_error {
            "synthetic-failure"
        } else {
            "synthetic-success"
        }
        .into(),
        tool_name: "shell".into(),
        content,
        is_error,
        cache_control: None,
    }
}

#[tokio::test]
async fn secret_metadata_rejection_preserves_history_fts_and_edges_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("privacy.sqlite");
    let store = AthenaMemoryStore::open(&db).unwrap();
    let original = fact("original", Some(dir.path()));
    store.remember(original.clone()).await.unwrap();
    store
        .remember(fact("neighbor", Some(dir.path())))
        .await
        .unwrap();
    store
        .link_entries("original", "neighbor", "fixes", 0.8)
        .await
        .unwrap();

    for field in ["id", "key", "content", "session", "workspace"] {
        let mut rejected = fact("rejected", Some(dir.path()));
        let secret = "sk-proj-SYNTHETIC_CREDENTIAL_123456";
        match field {
            "id" => rejected.id = secret.into(),
            "key" => rejected.key = secret.into(),
            "content" => rejected.content = secret.into(),
            "session" => rejected.provenance_session_id = Some(secret.into()),
            "workspace" => rejected.workspace = Some(dir.path().join(secret)),
            _ => unreachable!(),
        }
        let error = store
            .remember(rejected.clone())
            .await
            .unwrap_err()
            .to_string();
        assert!(!error.contains(secret));
        let mut successor = original.clone();
        successor.id = "successor".into();
        successor.content = "replacementterm".into();
        let error = store
            .import_entries(vec![successor, rejected])
            .await
            .unwrap_err()
            .to_string();
        assert!(!error.contains(secret));
        assert_eq!(store.history("original").await.unwrap().len(), 1);
        assert!(store.history("successor").await.unwrap().is_empty());
        assert_eq!(store.active_entries(dir.path()).await.unwrap().len(), 2);
        assert_eq!(
            store.related("original", 1, 10).await.unwrap()[0].weight,
            0.8
        );
    }
    let connection = rusqlite::Connection::open(&db).unwrap();
    let matches: i64 = connection
        .query_row(
            "SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'replacementterm'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(matches, 0);
    let edges: i64 = connection
        .query_row("SELECT count(*) FROM memory_edges", [], |row| row.get(0))
        .unwrap();
    assert_eq!(edges, 2, "explicit and auto-linked edges remain unchanged");
}

#[tokio::test]
async fn lowercase_bearer_and_basic_authorization_are_rejected_without_echo() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("headers.sqlite")).unwrap();
    for secret in [
        "sk-learn-bench-SYNTHETIC_CREDENTIAL_123456",
        "Authorization: Bearer syntheticcredentialvalue",
        "Bearer syntheticcredentialvalue",
        "Authorization: Basic c3ludGhldGljOnBhc3N3b3Jk",
        "refresh_token=syntheticcredentialvalue",
    ] {
        let mut entry = fact("header", None);
        entry.content = secret.into();
        let error = store.remember(entry).await.unwrap_err().to_string();
        assert!(!error.contains(secret));
    }
    assert!(store.active_entries(dir.path()).await.unwrap().is_empty());
}

#[tokio::test]
async fn markdown_checks_decoded_metadata_before_rebinding_or_replacing_ids() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("markdown.sqlite")).unwrap();
    std::fs::write(
        dir.path().join("USER.md"),
        "- safe: Prefer concise replies\n",
    )
    .unwrap();
    for field in ["workspace", "id", "provenance_session_id", "category"] {
        let mut entry = serde_json::to_value(fact("structured", Some(dir.path()))).unwrap();
        entry[field] = json!("sk-proj-SYNTHETIC_CREDENTIAL_123456");
        entry["source_fingerprint"] = json!("edited");
        // Raw Markdown scanning cannot see a JSON-escaped credential prefix.
        let encoded = serde_json::to_string(&entry)
            .unwrap()
            .replace("sk-", "\\u0073k-");
        std::fs::write(
            dir.path().join("MEMORY.md"),
            format!("```athena-memory\n{encoded}\n```\n"),
        )
        .unwrap();
        let error = store
            .import_markdown_files(dir.path())
            .await
            .unwrap_err()
            .to_string();
        assert!(!error.contains("SYNTHETIC_CREDENTIAL"));
        assert!(store.active_entries(dir.path()).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn invalid_metadata_cannot_partially_import_and_session_bounds_are_in_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("metadata.sqlite")).unwrap();
    for (session, workspace) in [
        ("é".repeat(129), None),
        ("nul\0session".into(), None),
        (
            "safe-session".into(),
            Some(dir.path().join("nul\0workspace")),
        ),
    ] {
        let mut invalid = fact("invalid", workspace.as_deref());
        invalid.provenance_session_id = Some(session);
        assert!(store
            .import_entries(vec![fact("safe", None), invalid])
            .await
            .is_err());
        assert!(store.history("safe").await.unwrap().is_empty());
    }
    let mut boundary = fact("boundary", None);
    boundary.provenance_session_id = Some("é".repeat(128));
    store.remember(boundary).await.unwrap();
    assert_eq!(store.active_entries(dir.path()).await.unwrap().len(), 1);
}

#[tokio::test]
async fn curator_scans_full_recovery_sources_before_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("curator.sqlite")).unwrap();
    for in_error in [true, false] {
        let limit = if in_error { 400 } else { 500 };
        // The retained summary ends in a partial credential without its value.
        let sensitive = format!(
            "{} password=SYNTHETIC_CREDENTIAL_123456",
            "x".repeat(limit - 10)
        );
        let turns = vec![
            turn(
                TurnRole::User,
                vec![ContentBlock::Text {
                    text: "Repair the build".into(),
                    cache_control: None,
                }],
            ),
            turn(
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "synthetic-failure".into(),
                    name: "shell".into(),
                    args: json!({"command": "cargo check"}),
                }],
            ),
            turn(
                TurnRole::Tool,
                vec![result(
                    if in_error {
                        sensitive.clone()
                    } else {
                        "build failed".into()
                    },
                    true,
                )],
            ),
            turn(
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "synthetic-success".into(),
                    name: "shell".into(),
                    args: json!({"command": "cargo check"}),
                }],
            ),
            turn(
                TurnRole::Tool,
                vec![result(
                    if in_error {
                        "build passed".into()
                    } else {
                        sensitive
                    },
                    false,
                )],
            ),
        ];
        assert!(store
            .curate_from_execution_evidence(
                Some(dir.path()),
                "synthetic-session",
                &turns,
                &common::completed_executions("synthetic-session", &turns),
            )
            .await
            .unwrap()
            .is_empty());
        assert!(store.active_entries(dir.path()).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn graph_rejections_do_not_echo_endpoint_credentials_or_write_edges() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("graph.sqlite");
    let store = AthenaMemoryStore::open(&db).unwrap();
    store.remember(fact("safe", None)).await.unwrap();
    let secret = "sk-proj-SYNTHETIC_CREDENTIAL_123456";
    for (source, target) in [(secret, "safe"), ("safe", secret)] {
        let error = store
            .link_entries(source, target, "fixes", 1.0)
            .await
            .unwrap_err()
            .to_string();
        assert!(!error.contains(secret));
    }
    let connection = rusqlite::Connection::open(&db).unwrap();
    let edges: i64 = connection
        .query_row("SELECT count(*) FROM memory_edges", [], |row| row.get(0))
        .unwrap();
    assert_eq!(edges, 0);
}

struct NoApproval;

#[async_trait]
impl ApprovalGate for NoApproval {
    async fn request_approval(
        &self,
        _request: ApprovalRequest,
    ) -> Result<ApprovalDecision, AthenaError> {
        Err(AthenaError::Config(
            "memory tools require no approval".into(),
        ))
    }
}

#[tokio::test]
async fn graph_tools_cannot_link_or_traverse_foreign_workspaces_even_via_globals() {
    let dir = tempfile::tempdir().unwrap();
    let alpha = dir.path().join("alpha");
    let beta = dir.path().join("beta");
    let store = AthenaMemoryStore::open(dir.path().join("scope.sqlite")).unwrap();
    for (id, workspace) in [
        ("alpha", Some(alpha.as_path())),
        ("beta", Some(beta.as_path())),
        ("global", None),
        ("bridge", Some(alpha.as_path())),
    ] {
        let mut entry = fact(id, workspace);
        entry.content = format!("{id} isolated fact");
        store.remember(entry).await.unwrap();
    }
    // Trusted ID-addressed callers may construct cross-workspace topology.
    store
        .link_entries("global", "beta", "fixes", 1.0)
        .await
        .unwrap();
    store
        .link_entries("beta", "bridge", "fixes", 1.0)
        .await
        .unwrap();
    store
        .link_entries("alpha", "global", "fixes", 1.0)
        .await
        .unwrap();
    let ctx = ToolExecutionContext {
        session_id: "wave6-tools".into(),
        cwd: alpha,
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::ApplyPatch,
        approval_gate: Arc::new(NoApproval),
    };
    let tools = store.memory_tools();
    let related = tools
        .iter()
        .find(|tool| tool.schema().name == "memory_related")
        .unwrap();
    let output = related
        .execute(json!({"id": "global", "max_hops": 2}), &ctx)
        .await
        .unwrap();
    let entries: serde_json::Value = serde_json::from_str(&output.output).unwrap();
    let ids: Vec<_> = entries
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["entry"]["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        ["alpha"],
        "foreign nodes cannot serve as traversal bridges"
    );
    assert!(related.execute(json!({"id": "beta"}), &ctx).await.is_err());
    let link = tools
        .iter()
        .find(|tool| tool.schema().name == "memory_link")
        .unwrap();
    assert!(link
        .execute(
            json!({"source_id": "alpha", "target_id": "beta", "relation": "fixes"}),
            &ctx
        )
        .await
        .is_err());
    assert!(store
        .related("alpha", 1, 10)
        .await
        .unwrap()
        .iter()
        .all(|row| row.entry.id != "beta"));
}
