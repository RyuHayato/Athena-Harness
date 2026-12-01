//! Recovery facts require correlated evidence from a single user task.
mod common;

use athena_contract::{ContentBlock, ConversationTurn, MemoryCategory, TurnRole};
use athena_memory::AthenaMemoryStore;
use chrono::Utc;
use serde_json::{json, Value};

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

fn user(text: &str) -> ConversationTurn {
    turn(
        TurnRole::User,
        vec![ContentBlock::Text {
            text: text.into(),
            cache_control: None,
        }],
    )
}

fn call(id: &str, name: &str, args: Value) -> ContentBlock {
    ContentBlock::ToolUse {
        id: id.into(),
        name: name.into(),
        args,
    }
}

fn shell(id: &str, command: &str) -> ContentBlock {
    call(id, "shell", json!({"command": command}))
}

fn result(id: &str, name: &str, content: &str, is_error: bool) -> ConversationTurn {
    turn(
        TurnRole::Tool,
        vec![ContentBlock::ToolResult {
            tool_call_id: id.into(),
            tool_name: name.into(),
            content: content.into(),
            is_error,
            cache_control: None,
        }],
    )
}

fn failure() -> Vec<ConversationTurn> {
    vec![
        user("Fix the parser test"),
        turn(
            TurnRole::Assistant,
            vec![shell("failed", "cargo test -p parser")],
        ),
        result("failed", "shell", "parser test failed", true),
    ]
}

#[tokio::test]
async fn interleaved_calls_use_their_own_arguments_and_results() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("memory.sqlite")).unwrap();
    let mut turns = failure();
    turns.extend([
        turn(
            TurnRole::Assistant,
            vec![shell("unrelated", "cargo test -p formatter")],
        ),
        result("unrelated", "shell", "FORMATTER_OK", false),
        turn(
            TurnRole::Assistant,
            vec![call(
                "repair",
                "str_replace",
                json!({"path": "src/parser.rs"}),
            )],
        ),
        result("repair", "str_replace", "updated src/parser.rs", false),
        // The unrelated call is deliberately last in the assistant batch.
        turn(
            TurnRole::Assistant,
            vec![
                shell("verified", "cargo test -p parser"),
                shell("last", "git status"),
            ],
        ),
        result("last", "shell", "CLEAN_GIT", false),
        result("verified", "shell", "PARSER_OK", false),
    ]);
    let ids = store
        .curate_from_execution_evidence(
            Some(dir.path()),
            "session",
            &turns,
            &common::completed_executions("session", &turns),
        )
        .await
        .unwrap();
    assert_eq!(ids.len(), 1);
    let entries = store.active_entries(dir.path()).await.unwrap();
    let recipe = &entries[0];
    assert_eq!(recipe.category, MemoryCategory::CommandRecipe);
    assert_eq!(recipe.key, "recipe/shell/cargo test -p parser");
    for expected in [
        "PARSER_OK",
        "str_replace",
        "failed call failed",
        "successful call verified",
    ] {
        assert!(recipe.content.contains(expected), "{}", recipe.content);
    }
    assert!(!recipe.content.contains("FORMATTER_OK"));
    assert!(!recipe.content.contains("CLEAN_GIT"));
    assert!(!recipe.content.contains("git status"));
    assert_eq!(
        ids,
        store
            .curate_from_execution_evidence(
                Some(dir.path()),
                "session",
                &turns,
                &common::completed_executions("session", &turns),
            )
            .await
            .unwrap()
    );
    assert_eq!(entries, store.active_entries(dir.path()).await.unwrap());
}

#[tokio::test]
async fn unrelated_checks_and_changed_working_directories_do_not_certify_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("memory.sqlite")).unwrap();
    let mut turns = failure();
    turns.extend([
        turn(
            TurnRole::Assistant,
            vec![
                shell("other-target", "cargo test -p other"),
                call(
                    "other-cwd",
                    "shell",
                    json!({"command": "cargo test -p parser", "cwd": "other"}),
                ),
            ],
        ),
        result("other-target", "shell", "success", false),
        result("other-cwd", "shell", "success", false),
    ]);
    assert!(store
        .curate_from_execution_evidence(
            Some(dir.path()),
            "session",
            &turns,
            &common::completed_executions("session", &turns),
        )
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn new_user_task_breaks_recovery_and_pending_call_correlation() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("memory.sqlite")).unwrap();
    let mut turns = failure();
    turns.extend([
        turn(
            TurnRole::Assistant,
            vec![shell("pending", "cargo test -p parser")],
        ),
        user("Check the parser for another task"),
        result("pending", "shell", "success from old task", false),
        turn(
            TurnRole::Assistant,
            vec![shell("new", "cargo test -p parser")],
        ),
        result("new", "shell", "success from new task", false),
    ]);
    assert!(store
        .curate_from_execution_evidence(
            Some(dir.path()),
            "session",
            &turns,
            &common::completed_executions("session", &turns),
        )
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn already_running_check_or_unmatched_results_cannot_certify_repair() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("memory.sqlite")).unwrap();
    let turns = vec![
        user("Fix the parser"),
        turn(
            TurnRole::Assistant,
            vec![
                shell("failed", "cargo test -p parser"),
                shell("concurrent", "cargo test -p parser"),
                shell("wrong-name", "cargo test -p parser"),
            ],
        ),
        result("failed", "shell", "failed", true),
        result("concurrent", "shell", "passed", false),
        result("orphan", "shell", "passed", false),
        result("wrong-name", "diagnostics", "passed", false),
        turn(
            TurnRole::Assistant,
            vec![
                shell("duplicate", "cargo test -p parser"),
                shell("duplicate", "cargo test -p parser"),
            ],
        ),
        result("duplicate", "shell", "passed", false),
    ];
    assert!(store
        .curate_from_execution_evidence(
            Some(dir.path()),
            "session",
            &turns,
            &common::completed_executions("session", &turns),
        )
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn orphan_failure_cannot_borrow_a_later_commands_target() {
    let dir = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("memory.sqlite")).unwrap();
    let turns = vec![
        user("Fix the parser"),
        result("unknown", "shell", "failed", true),
        turn(
            TurnRole::Assistant,
            vec![shell("passed", "cargo test -p parser")],
        ),
        result("passed", "shell", "passed", false),
    ];
    assert!(store
        .curate_from_execution_evidence(
            Some(dir.path()),
            "session",
            &turns,
            &common::completed_executions("session", &turns),
        )
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn path_based_checks_require_the_same_target_and_preserve_workspace_scope() {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("memory.sqlite")).unwrap();
    let mut turns = vec![
        user("Restore the missing parser fixture"),
        turn(
            TurnRole::Assistant,
            vec![call(
                "missing",
                "read_file",
                json!({"path": "fixtures/parser.json"}),
            )],
        ),
        result("missing", "read_file", "file missing", true),
        turn(
            TurnRole::Assistant,
            vec![call(
                "other",
                "read_file",
                json!({"path": "fixtures/other.json"}),
            )],
        ),
        result("other", "read_file", "OTHER_FIXTURE", false),
    ];
    assert!(store
        .curate_from_execution_evidence(
            Some(dir.path()),
            "session",
            &turns,
            &common::completed_executions("session", &turns),
        )
        .await
        .unwrap()
        .is_empty());
    turns.extend([
        turn(
            TurnRole::Assistant,
            vec![call(
                "restored",
                "read_file",
                json!({"path": "fixtures/parser.json"}),
            )],
        ),
        result("restored", "read_file", "PARSER_FIXTURE", false),
    ]);
    assert_eq!(
        store
            .curate_from_execution_evidence(
                Some(dir.path()),
                "session",
                &turns,
                &common::completed_executions("session", &turns),
            )
            .await
            .unwrap()
            .len(),
        1
    );
    let entries = store.active_entries(dir.path()).await.unwrap();
    assert_eq!(entries[0].category, MemoryCategory::BugPostmortem);
    assert!(entries[0].content.contains("PARSER_FIXTURE"));
    assert!(entries[0].content.contains("fixtures/parser.json"));
    assert!(!entries[0].content.contains("OTHER_FIXTURE"));
    assert!(store.active_entries(other.path()).await.unwrap().is_empty());
}

#[tokio::test]
async fn dyn_receipt_bridge_attributes_diagnostic_edits_but_rejects_shell_display_mismatch() {
    for shell_mismatch in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = AthenaMemoryStore::open(dir.path().join("memory.sqlite")).unwrap();
        let mut turns = failure();
        turns.extend([
            turn(
                TurnRole::Assistant,
                vec![call(
                    "repair",
                    "write_file",
                    json!({"path":"src/parser.rs","content":"fixed"}),
                )],
            ),
            result("repair", "write_file", "Wrote src/parser.rs", false),
            turn(
                TurnRole::Assistant,
                vec![shell("verified", "cargo test -p parser")],
            ),
            result("verified", "shell", "PASS", false),
        ]);
        let evidence = common::completed_executions("session", &turns);
        // Match the real runtime boundary: the receipt is recorded before
        // successful edit diagnostics are appended to model-visible content.
        for turn in &mut turns {
            for block in &mut turn.blocks {
                if let ContentBlock::ToolResult {
                    tool_call_id,
                    content,
                    ..
                } = block
                {
                    if tool_call_id == "repair" {
                        content.push_str("\nDiagnostic error: src/parser.rs:1 fixture message");
                    } else if tool_call_id == "verified" && shell_mismatch {
                        content.push_str("\nDiagnostic error: forged shell enrichment");
                    }
                }
            }
        }
        let engine: &dyn athena_contract::MemoryEngine = &store;
        let ids = engine
            .curate_from_execution_evidence(Some(dir.path()), "session", &turns, &evidence)
            .await
            .unwrap();
        assert_eq!(ids.len(), usize::from(!shell_mismatch));
        let entries = store.active_entries(dir.path()).await.unwrap();
        if !shell_mismatch {
            assert!(entries[0].content.contains("write_file edit"));
            assert!(!entries[0].content.contains("fixture message"));
        } else {
            assert!(entries.is_empty());
        }
    }
}
