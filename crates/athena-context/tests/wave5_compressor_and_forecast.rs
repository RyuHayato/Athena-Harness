//! Wave-5 context suite: lossless observation compression, the compaction
//! forecast exposed through `context_inspect`, and NaN-poisoning guards.
//!
//! Note: the GLM/wire/repair half of Wave-5 lives in
//! `athena-providers/tests/wave5_glm_and_resilience.rs` — the read-only
//! workspace manifests forbid adding cross-crate test dependencies.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use athena_context::{
    compress_verbose_observations, AthenaContextEngine, BudgetPolicy, CompressionStats,
    UsageTelemetry, COMPRESS_MIN_RUN_LINES, COMPRESS_RECENT_PROTECTED_TURNS,
};
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, ContentBlock, ContextEngine,
    ConversationTurn, EditStrategy, ModelTarget, SandboxMode, Tool, ToolExecutionContext,
    ToolSchema, TurnRole,
};
use chrono::Utc;
use serde_json::{json, Value};

fn turn(id: &str, role: TurnRole, blocks: Vec<ContentBlock>) -> ConversationTurn {
    ConversationTurn {
        id: id.into(),
        parent_id: None,
        role,
        blocks,
        created_at: Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

fn tool_result(id: &str, content: String) -> ContentBlock {
    ContentBlock::ToolResult {
        tool_call_id: id.into(),
        tool_name: "cargo_test".into(),
        content,
        is_error: false,
        cache_control: None,
    }
}

/// 40 cargo progress lines followed by compiler error/warning/summary lines.
fn build_spam() -> String {
    let mut log = String::new();
    for index in 0..40 {
        log.push_str(&format!("   Compiling crate{index} v0.1.{index}\n"));
    }
    log.push_str("error[E0432]: unresolved import `foo`\n");
    log.push_str("warning: unused variable `x`\n");
    log.push_str("error: could not compile `demo` (bin \"demo\") due to 1 previous error\n");
    log.push_str("warning: `demo` (bin \"demo\") generated 1 warning\n");
    log
}

#[test]
fn compressor_shrinks_build_spam_over_70_percent_and_keeps_error_spans_verbatim() {
    let mut turns = vec![turn("t1", TurnRole::User, vec![tool_result("c1", build_spam())])];
    let original_len = build_spam().len();
    let stats: CompressionStats = compress_verbose_observations(&mut turns, 0);
    assert_eq!(stats.turns_compressed, 1);
    assert_eq!(stats.blocks_compressed, 1);
    let ContentBlock::ToolResult { content, .. } = &turns[0].blocks[0] else {
        panic!("expected tool result");
    };
    // 100% of the error/warning/summary spans survive byte-for-byte.
    for span in [
        "error[E0432]: unresolved import `foo`",
        "warning: unused variable `x`",
        "error: could not compile `demo` (bin \"demo\") due to 1 previous error",
        "warning: `demo` (bin \"demo\") generated 1 warning",
    ] {
        assert!(content.contains(span), "missing: {span}");
    }
    // The progress run collapsed.
    assert!(content.contains("[collapsed 39 cargo progress lines]"), "{content}");
    // Byte shrink > 70% of the original payload.
    let saved_fraction = 1.0 - (content.len() as f64 / original_len as f64);
    assert!(saved_fraction > 0.70, "saved fraction {saved_fraction:.2}");
    assert_eq!(stats.bytes_saved, original_len - content.len());
    // 44 source lines become 6 (kept line + collapse marker + 4 protected).
    assert_eq!(stats.lines_removed, 38);
}

#[test]
fn compressor_never_touches_pinned_or_recent_turns() {
    let mut pinned = turn("pinned", TurnRole::User, vec![tool_result("p1", build_spam())]);
    pinned.pinned = true;
    let mut turns = vec![
        turn("old", TurnRole::User, vec![tool_result("t1", build_spam())]),
        pinned,
    ];
    for index in 0..COMPRESS_RECENT_PROTECTED_TURNS {
        turns.push(turn(
            &format!("recent-{index}"),
            TurnRole::User,
            vec![tool_result(&format!("r{index}"), build_spam())],
        ));
    }
    let stats = compress_verbose_observations(&mut turns, COMPRESS_RECENT_PROTECTED_TURNS);
    assert_eq!(stats.turns_compressed, 1);
    let ContentBlock::ToolResult { content: pinned_content, .. } = &turns[1].blocks[0] else {
        panic!("expected tool result");
    };
    assert!(pinned_content.contains("   Compiling crate39 v0.1.39"));
    let ContentBlock::ToolResult { content: recent_content, .. } = &turns[2].blocks[0] else {
        panic!("expected tool result");
    };
    assert!(recent_content.contains("   Compiling crate39 v0.1.39"));
    let ContentBlock::ToolResult { content: old_content, .. } = &turns[0].blocks[0] else {
        panic!("expected tool result");
    };
    assert!(old_content.contains("[collapsed 39 cargo progress lines]"));
}

#[test]
fn compressor_leaves_small_or_boundary_runs_untouched() {
    // A run of exactly COMPRESS_MIN_RUN_LINES progress lines must not collapse
    // (collapse needs strictly more than the bound).
    let mut log = String::new();
    for index in 0..COMPRESS_MIN_RUN_LINES {
        log.push_str(&format!("   Compiling crate{index} v0.1.{index}\n"));
    }
    log.push_str("error: could not compile `demo`\n");
    let mut turns = vec![turn("t", TurnRole::User, vec![tool_result("c", log.clone())])];
    let stats = compress_verbose_observations(&mut turns, 0);
    let ContentBlock::ToolResult { content, .. } = &turns[0].blocks[0] else {
        panic!("expected tool result");
    };
    assert_eq!(*content, log, "boundary run must stay verbatim");
    assert_eq!(stats, CompressionStats::default());
}

// ---------------------------------------------------------------------------
// Engine wiring: assembly compresses before pruning; inspect forecasts.
// ---------------------------------------------------------------------------

fn tool(name: &str) -> ToolSchema {
    ToolSchema {
        name: name.into(),
        description: format!("Use {name}"),
        input_schema: json!({"type":"object","properties":{}}),
        defer_loading: false,
        read_only: true,
    }
}

struct Gate;

#[async_trait]
impl ApprovalGate for Gate {
    async fn request_approval(
        &self,
        _req: ApprovalRequest,
    ) -> Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::AllowOnce)
    }
}

fn execution_context(session: &str) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: session.to_owned(),
        cwd: PathBuf::new(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::ApplyPatch,
        approval_gate: Arc::new(Gate),
    }
}

fn context_tool(engine: &AthenaContextEngine, name: &str) -> Arc<dyn Tool> {
    engine
        .model_context_tools()
        .into_iter()
        .find(|tool| tool.schema().name == name)
        .unwrap()
}

#[test]
fn assemble_request_compresses_older_observations_before_pruning() {
    let engine = AthenaContextEngine::new();
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.max_context_tokens = 1_000;
    target.max_output_tokens = 256;
    // The spam turns must sit outside the newest-8 protected window, so pad
    // the middle with filler turns.
    let mut turns = vec![
        turn("old", TurnRole::User, vec![tool_result("t1", build_spam())]),
    ];
    for index in 0..(COMPRESS_RECENT_PROTECTED_TURNS - 1) {
        turns.push(turn(
            &format!("filler-{index}"),
            TurnRole::User,
            vec![ContentBlock::Text {
                text: format!("filler {index}"),
                cache_control: None,
            }],
        ));
    }
    turns.push(turn(
        "protected",
        TurnRole::User,
        vec![tool_result("t2", build_spam())],
    ));
    let request = engine.assemble_request("wave5", &target, "instructions", "repo map", vec![tool("read")], turns, None);
    // Pressure exceeds 0.45: the old turn's log collapsed...
    let old = request
        .turns
        .iter()
        .find(|turn| turn.id == "old")
        .expect("old turn present");
    let ContentBlock::ToolResult { content, .. } = &old.blocks[0] else {
        panic!("expected tool result");
    };
    assert!(content.contains("[collapsed 39 cargo progress lines]"), "{content}");
    assert!(content.contains("error[E0432]: unresolved import `foo`"));
    // ...while the protected recent turn kept the full spam.
    let recent = request
        .turns
        .iter()
        .find(|turn| turn.id == "protected")
        .expect("protected turn present");
    let ContentBlock::ToolResult { content, .. } = &recent.blocks[0] else {
        panic!("expected tool result");
    };
    assert!(content.contains("   Compiling crate39 v0.1.39"));
}

#[tokio::test]
async fn context_inspect_reports_estimated_turns_until_compaction() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    for index in 0..3 {
        engine.assemble_request(
            "forecast",
            &target,
            "instructions",
            "",
            vec![],
            vec![turn(&format!("t{index}"), TurnRole::User, vec![ContentBlock::Text {
                text: format!("turn {index}"),
                cache_control: None,
            }])],
            None,
        );
    }
    let inspection: Value = serde_json::from_str(
        &context_tool(&engine, "context_inspect")
            .execute(json!({}), &execution_context("forecast"))
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert_eq!(inspection["turns_since_compaction"], 3);
    assert_eq!(inspection["compaction_interval_turns"], 60);
    assert_eq!(inspection["estimated_turns_until_compaction"], 57);
    assert_eq!(inspection["compaction_due"], false);
}

// ---------------------------------------------------------------------------
// NaN/negative usage poisoning guards.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn nan_usage_never_poisons_budget_or_telemetry() {
    let engine = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        max_session_cost_usd: Some(1.0),
        ..BudgetPolicy::default()
    });
    let target = ModelTarget::gpt_6_1_sol_default();
    engine.assemble_request(
        "guarded",
        &target,
        "instructions",
        "",
        vec![],
            vec![turn("t0", TurnRole::User, vec![ContentBlock::Text {
                text: "hello".to_owned(),
                cache_control: None,
            }])],
        None,
    );
    // A corrupted NaN cost is dropped, never accumulated.
    engine.record_usage("guarded", 100, 10, 100, f64::NAN);
    let telemetry = engine.cache_telemetry("guarded").unwrap();
    assert_eq!(telemetry.total_cost_usd, 0.0);
    assert!(engine.check_budget("guarded").is_ok());
    // Real overspend still trips the guard.
    engine.record_usage("guarded", 100, 10, 100, 2.0);
    let telemetry = engine.cache_telemetry("guarded").unwrap();
    assert_eq!(telemetry.total_cost_usd, 2.0);
    assert!(engine.check_budget("guarded").is_err());
    // Cached fractions stay consistent after the poisoned attempt.
    assert_eq!(telemetry.total_input_tokens, 200);
    assert_eq!(telemetry.total_cached_tokens, 20);
    let _ = UsageTelemetry::default();
}
