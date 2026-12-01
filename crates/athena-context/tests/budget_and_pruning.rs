//! Wave-3 integration coverage: stale tool-output pruning under token
//! pressure, adaptive Anthropic cache TTLs, and hard budget guardrails.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use athena_context::{AthenaContextEngine, BudgetPolicy, CacheTtlPolicy, UsageTelemetry};
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, CacheControl, ContentBlock,
    ContextEngine, ConversationTurn, EditStrategy, ModelInvocationRequest, ModelTarget,
    SandboxMode, Tool, ToolExecutionContext, ToolSchema, TurnRole, WireProtocol,
};
use chrono::Utc;
use serde_json::{json, Value};

fn turn(id: &str, text: &str) -> ConversationTurn {
    ConversationTurn {
        id: id.to_owned(),
        parent_id: None,
        role: TurnRole::User,
        blocks: vec![ContentBlock::Text {
            text: text.to_owned(),
            cache_control: None,
        }],
        created_at: Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

fn blocks_turn(id: &str, blocks: Vec<ContentBlock>) -> ConversationTurn {
    ConversationTurn {
        id: id.to_owned(),
        parent_id: None,
        role: TurnRole::User,
        blocks,
        created_at: Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

fn read_use(call_id: &str, path: &str) -> ContentBlock {
    ContentBlock::ToolUse {
        id: call_id.to_owned(),
        name: "read_file".into(),
        args: json!({"path": path}),
    }
}

fn read_result(call_id: &str, payload: String) -> ContentBlock {
    ContentBlock::ToolResult {
        tool_call_id: call_id.to_owned(),
        tool_name: "read_file".into(),
        content: payload,
        is_error: false,
        cache_control: None,
    }
}

fn tool(name: &str) -> ToolSchema {
    ToolSchema {
        name: name.to_owned(),
        description: format!("Use {name}"),
        input_schema: json!({"type":"object","properties":{}}),
        defer_loading: false,
        read_only: true,
    }
}

fn anthropic_target(max_context: usize, max_output: usize) -> ModelTarget {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.provider_id = "anthropic".into();
    target.model_id = "claude-sonnet-4-5".into();
    target.wire_protocol = WireProtocol::AnthropicMessages;
    target.max_context_tokens = max_context;
    target.max_output_tokens = max_output;
    target
}

/// Eight-turn tail plus a superseded heavy `read_file` in the prune zone.
fn pressured_history() -> Vec<ConversationTurn> {
    let mut turns = vec![
        turn("kickoff", "start the task"),
        blocks_turn("use-1", vec![read_use("call-1", "src/main.rs")]),
        blocks_turn("result-1", vec![read_result("call-1", "a".repeat(12_000))]),
        blocks_turn("use-2", vec![read_use("call-2", "src/main.rs")]),
    ];
    for index in 0..8 {
        turns.push(turn(&format!("recent-{index}"), "filler text"));
    }
    turns
}

fn assemble(
    engine: &AthenaContextEngine,
    session: &str,
    target: &ModelTarget,
    turns: Vec<ConversationTurn>,
) -> ModelInvocationRequest {
    engine.assemble_request(
        session,
        target,
        "Stable instructions",
        "src/main.rs",
        vec![tool("read_file"), tool("edit_file")],
        turns,
        None,
    )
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

fn result_content(request: &ModelInvocationRequest, turn_id: &str) -> String {
    let turn = request
        .turns
        .iter()
        .find(|turn| turn.id == turn_id)
        .expect("turn present");
    match &turn.blocks[0] {
        ContentBlock::ToolResult { content, .. } => content.clone(),
        other => panic!("expected tool result, found {other:?}"),
    }
}

fn pruned_after_read(old: Value, successor: &str, args: Value, failed: bool) -> bool {
    let mut turns = vec![
        blocks_turn(
            "old-call",
            vec![ContentBlock::ToolUse {
                id: "c1".into(),
                name: "read_file".into(),
                args: old,
            }],
        ),
        blocks_turn("old-result", vec![read_result("c1", "x".repeat(3000))]),
        blocks_turn(
            "successor",
            vec![ContentBlock::ToolUse {
                id: "c2".into(),
                name: successor.into(),
                args,
            }],
        ),
        blocks_turn(
            "outcome",
            vec![ContentBlock::ToolResult {
                tool_call_id: "c2".into(),
                tool_name: successor.into(),
                content: "outcome".into(),
                is_error: failed,
                cache_control: None,
            }],
        ),
    ];
    for i in 0..athena_context::PRUNE_RECENT_TURN_WINDOW {
        turns.push(turn(&format!("tail-{i}"), "recent"));
    }
    let stats = athena_context::prune_stale_tool_outputs(&mut turns);
    let ContentBlock::ToolResult { content, .. } = &turns[1].blocks[0] else {
        panic!("expected old result")
    };
    if stats.pruned_results == 0 {
        assert_eq!(content, &"x".repeat(3000));
        false
    } else {
        assert_eq!(stats.pruned_results, 1);
        assert!(content.contains("superseded by newer turn successor;"));
        true
    }
}

#[test]
fn failed_edits_and_reads_do_not_supersede_successful_observations() {
    let path = json!({"path":"src/main.rs"});
    for tool in ["str_replace", "read_file"] {
        assert!(!pruned_after_read(path.clone(), tool, path.clone(), true));
        assert!(pruned_after_read(path.clone(), tool, path.clone(), false));
    }
}

#[test]
fn ranged_reads_only_supersede_covered_observations() {
    let full = json!({"path":"f"});
    let lines = json!({"path":"f", "start_line":4, "end_line":8});
    let offsets = json!({"path":"f", "offset":3, "limit":5});
    for (old, new, pruned) in [
        (full.clone(), lines.clone(), false),
        (lines.clone(), full.clone(), true),
        (lines.clone(), json!({"path":"f", "start_line":8}), false),
        (lines.clone(), json!({"path":"f", "end_line":8}), true),
        (offsets.clone(), lines, false),
        (full, offsets.clone(), false),
        (offsets.clone(), json!({"path":"f", "offset":100}), false),
        (offsets, json!({"path":"f", "limit":8}), true),
    ] {
        assert_eq!(
            pruned_after_read(old.clone(), "read_file", new.clone(), false),
            pruned,
            "{old} -> {new}"
        );
    }
}

#[test]
fn only_real_patch_directives_supersede_normalized_paths() {
    let patch = json!({"patch":"*** Begin Patch\n*** Update File: ./src/a\n@@\n *** Delete File: not-a-target\n*** Move to: src/b\n*** Add File: src/c\n+new\n*** Delete File: src/d\n*** End Patch"});
    for path in [r".\src\a", "src/b", "src/c", "./src/d"] {
        let old = json!({"file_path":path});
        assert!(!pruned_after_read(
            old.clone(),
            "preview_patch",
            patch.clone(),
            false
        ));
        assert!(!pruned_after_read(
            old.clone(),
            "preview_diff",
            patch.clone(),
            false
        ));
        assert!(
            pruned_after_read(old, "apply_patch", patch.clone(), false),
            "{path}"
        );
    }
    assert!(!pruned_after_read(
        json!({"path":"not-a-target"}),
        "apply_patch",
        patch,
        false
    ));
}

#[test]
fn high_pressure_assembly_prunes_superseded_reads_and_store_keeps_originals() {
    let engine = AthenaContextEngine::new();
    let target = anthropic_target(5_000, 1_000);
    let history = pressured_history();
    let request = assemble(&engine, "prune", &target, history.clone());
    assert_eq!(
        result_content(&request, "result-1"),
        "[pruned stale tool output: 12000 bytes superseded by newer turn use-2; original retained in store]"
    );
    // Tool transactions remain paired for provider-native grammars.
    let stale_turn = request.turns.iter().find(|t| t.id == "result-1").unwrap();
    match &stale_turn.blocks[0] {
        ContentBlock::ToolResult { tool_call_id, .. } => assert_eq!(tool_call_id, "call-1"),
        other => panic!("unexpected block {other:?}"),
    }
    // The raw stored turns are untouched: originals retained in the store.
    let stored = engine.session_snapshot("prune").unwrap();
    let stored_result = stored.turns.iter().find(|turn| turn.id == "result-1").unwrap();
    match &stored_result.blocks[0] {
        ContentBlock::ToolResult { content, .. } => {
            assert_eq!(content.len(), 12_000);
            assert!(content.starts_with("aaa"));
        }
        other => panic!("unexpected block {other:?}"),
    }
    // The observed budget reflects the pruned projection, not the raw bytes.
    let observed = stored.budget_estimate.unwrap().estimated_input_tokens;
    assert!(observed < 12_000 / 4, "pruned estimate {observed} must be well below the raw payload tokens");
}

#[test]
fn low_pressure_assembly_never_prunes() {
    let engine = AthenaContextEngine::new();
    let target = anthropic_target(1_050_000, 128_000);
    let request = assemble(&engine, "relaxed", &target, pressured_history());
    assert_eq!(result_content(&request, "result-1").len(), 12_000);
}

#[tokio::test]
async fn context_pin_protects_stale_results_from_pressure_pruning() {
    let engine = AthenaContextEngine::new();
    let target = anthropic_target(5_000, 1_000);
    let history = pressured_history();
    assemble(&engine, "guarded", &target, history.clone());
    context_tool(&engine, "context_pin")
        .execute(json!({"turn_ids":["result-1"]}), &execution_context("guarded"))
        .await
        .unwrap();
    let request = assemble(&engine, "guarded", &target, history);
    assert_eq!(result_content(&request, "result-1").len(), 12_000);
}

#[test]
fn recent_window_results_survive_high_pressure_even_with_newer_reads() {
    let engine = AthenaContextEngine::new();
    let target = anthropic_target(5_000, 1_000);
    // Nine turns: only the first sits outside the recent-8 window, so the
    // heavy result (index 7) and its superseder (index 8) stay protected.
    let mut turns = vec![turn("lead", "filler text")];
    for index in 0..6 {
        turns.push(turn(&format!("mid-{index}"), "filler text"));
    }
    turns.push(blocks_turn(
        "result-r",
        vec![read_result("call-r", "b".repeat(12_000))],
    ));
    turns.push(blocks_turn("use-r2", vec![read_use("call-r2", "src/late.rs")]));
    assert_eq!(turns.len(), 9);
    let request = assemble(&engine, "recent", &target, turns);
    assert_eq!(result_content(&request, "result-r").len(), 12_000);
}

#[test]
fn adaptive_cache_ttl_selects_1h_while_active_and_5m_after_idle() {
    // Zero idle cadence: every subsequent assembly counts as idled past the
    // cadence, making the downgrade observable without sleeping.
    let engine = AthenaContextEngine::new().with_cache_ttl_policy(CacheTtlPolicy {
        idle_cadence_secs: 0,
        ..CacheTtlPolicy::default()
    });
    let target = anthropic_target(1_050_000, 128_000);
    let first = assemble(&engine, "ttl", &target, vec![turn("a", "one")]);
    match &first.static_system_blocks[0] {
        ContentBlock::Text { cache_control, .. } => {
            assert_eq!(cache_control, &Some(CacheControl::Ephemeral1h));
        }
        other => panic!("expected static instruction block, found {other:?}"),
    }
    let second = assemble(&engine, "ttl", &target, vec![turn("a", "one")]);
    match &second.static_system_blocks[0] {
        ContentBlock::Text { cache_control, .. } => {
            assert_eq!(cache_control, &Some(CacheControl::Ephemeral5m));
        }
        other => panic!("expected static instruction block, found {other:?}"),
    }
    // Repo map breakpoints stay on the recent-churn TTL in both assemblies.
    for request in [&first, &second] {
        match &request.static_system_blocks[1] {
            ContentBlock::Text {
                text,
                cache_control,
            } => {
                assert_eq!(text, "src/main.rs");
                assert_eq!(cache_control, &Some(CacheControl::Ephemeral5m));
            }
            other => panic!("expected repo map block, found {other:?}"),
        }
    }
    // The default policy keeps long autonomous loops on 1h even across calls.
    let default_engine = AthenaContextEngine::new();
    for _ in 0..2 {
        let request = assemble(&default_engine, "steady", &target, vec![turn("a", "one")]);
        match &request.static_system_blocks[0] {
            ContentBlock::Text { cache_control, .. } => {
                assert_eq!(cache_control, &Some(CacheControl::Ephemeral1h));
            }
            other => panic!("expected static instruction block, found {other:?}"),
        }
    }
    // Non-Anthropic wires never receive cache markers.
    let mut openai = ModelTarget::gpt_6_1_sol_default();
    openai.max_context_tokens = 1_050_000;
    openai.max_output_tokens = 128_000;
    let request = assemble(&engine, "openai-ttl", &openai, vec![turn("a", "one")]);
    assert!(request
        .static_system_blocks
        .iter()
        .all(|block| matches!(block, ContentBlock::Text { cache_control: None, .. })));
}

#[test]
fn check_budget_enforces_hard_usd_and_token_ceilings() {
    let engine = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        max_session_cost_usd: Some(1.0),
        max_session_tokens: Some(100),
        ..BudgetPolicy::default()
    });
    let target = ModelTarget::gpt_6_1_sol_default();
    assemble(&engine, "budget", &target, vec![turn("a", "one")]);
    // No usage yet: within budget, and unknown sessions always pass.
    assert!(engine.check_budget("budget").is_ok());
    assert!(engine.check_budget("unknown-session").is_ok());
    let store = engine.context_store();
    store.record_usage_current(
        "budget",
        UsageTelemetry {
            input_tokens: 60,
            cached_input_tokens: 10,
            output_tokens: 40,
            cost_usd: 0.5,
        },
    );
    // Exactly at both caps is still within budget.
    assert!(engine.check_budget("budget").is_ok());
    store.record_usage_current(
        "budget",
        UsageTelemetry {
            input_tokens: 5,
            cached_input_tokens: 0,
            output_tokens: 0,
            cost_usd: 0.6,
        },
    );
    let error = engine.check_budget("budget").unwrap_err();
    match &error {
        AthenaError::Config(message) => {
            assert!(message.starts_with("session budget exceeded: "), "{message}");
            assert!(
                message.contains("cost $1.100000 exceeds cap $1.000000"),
                "{message}"
            );
            assert!(
                message.contains("cumulative 105 tokens exceeds cap 100 tokens"),
                "{message}"
            );
        }
        other => panic!("expected Config error, found {other:?}"),
    }
    assert!(error.to_string().contains("session budget exceeded:"));
}

#[test]
fn unpriced_usage_remains_unknown_and_blocks_only_usd_budgets() {
    let policy = BudgetPolicy {
        max_session_cost_usd: Some(5.0),
        max_session_tokens: Some(100),
        ..BudgetPolicy::default()
    };
    let engine = AthenaContextEngine::new().with_budget_policy(policy);
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.model_id = "gpt-6.2-sol".into();
    let request = assemble(&engine, "unpriced", &target, vec![]);
    assert!(engine.check_request_budget(&request, None).is_err());
    engine.context_store().record_usage_with_cost(
        "unpriced",
        &request,
        UsageTelemetry { input_tokens: 10, ..UsageTelemetry::default() },
        None,
    );
    let error = engine.check_budget("unpriced").unwrap_err().to_string();
    assert!(error.contains("cost is unknown"), "{error}");
    engine.context_store().record_usage_with_cost(
        "unpriced",
        &request,
        UsageTelemetry { output_tokens: 5, ..UsageTelemetry::default() },
        Some(0.5),
    );
    assert_eq!(engine.context_store().cumulative_session_usage("unpriced"), (15, None));
    assert!(engine.check_budget("unpriced").is_err());
    assert!(engine.check_budget("separate").is_ok());

    let tokens_only = AthenaContextEngine::with_store(engine.context_store())
        .with_budget_policy(BudgetPolicy {
            max_session_tokens: Some(100),
            ..BudgetPolicy::default()
        });
    assert!(tokens_only.check_budget("unpriced").is_ok());
    let mut small = request.clone();
    small.target.max_output_tokens = 1;
    small.tools.clear();
    small.static_system_blocks.clear();
    assert!(tokens_only.check_request_budget(&small, None).is_ok());
    tokens_only.context_store().record_usage_current_with_cost(
        "unpriced",
        UsageTelemetry { input_tokens: 100, ..UsageTelemetry::default() },
        None,
    );
    assert!(tokens_only.check_budget("unpriced").is_err());
}

#[test]
fn preflight_checks_projected_spend_and_zero_is_a_known_cost() {
    let engine = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        max_session_cost_usd: Some(1.0),
        ..BudgetPolicy::default()
    });
    let request = assemble(&engine, "known", &ModelTarget::gpt_6_1_sol_default(), vec![]);
    assert!(engine.check_request_budget(&request, Some(0.0)).is_ok());
    assert!(engine.check_request_budget(&request, Some(1.0)).is_ok());
    assert!(engine.check_request_budget(&request, Some(1.01)).is_err());
    engine.context_store().record_usage_with_cost(
        "known", &request, UsageTelemetry::default(), Some(0.75),
    );
    assert!(engine.check_request_budget(&request, Some(0.25)).is_ok());
    assert!(engine.check_request_budget(&request, Some(0.26)).is_err());
    assert!(engine.check_request_budget(&request, None).is_err());
    assert!(engine.check_request_budget(&request, Some(f64::NAN)).is_err());
    assert!(engine.check_request_budget(&request, Some(-1.0)).is_err());
}

#[tokio::test]
async fn installing_a_usd_cap_after_unpriced_usage_fails_closed() {
    let engine = AthenaContextEngine::new();
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.model_id = "gpt-6.2".into();
    let request = assemble(&engine, "late-cap", &target, vec![]);
    engine.context_store().record_usage_with_cost(
        "late-cap", &request, UsageTelemetry::default(), None,
    );
    assert!(engine.check_budget("late-cap").is_ok());
    let tool = context_tool(&engine, "context_set_budget");
    let output = tool.execute(
        json!({"max_session_cost_usd": 0.0}), &execution_context("late-cap"),
    ).await.unwrap();
    let value: Value = serde_json::from_str(&output.output).unwrap();
    assert_eq!(value["budget_exceeded"], true);
    assert_eq!(value["cost_known"], false);
    assert!(engine.check_budget("late-cap").is_err());
    tool.execute(
        json!({"max_session_cost_usd": null}), &execution_context("late-cap"),
    ).await.unwrap();
    assert!(engine.check_budget("late-cap").is_ok());
    let zero = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        max_session_cost_usd: Some(0.0),
        ..BudgetPolicy::default()
    });
    assert!(zero.check_request_budget(&request, Some(0.0)).is_ok());
    assert!(zero.check_request_budget(&request, None).is_err());
}

#[tokio::test]
async fn model_budget_tool_cannot_raise_or_clear_operator_caps() {
    let engine = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        max_session_cost_usd: Some(1.0),
        max_session_tokens: Some(100),
        ..BudgetPolicy::default()
    });
    let target = ModelTarget::gpt_6_1_sol_default();
    let request = assemble(&engine, "hard", &target, vec![]);
    let tool = context_tool(&engine, "context_set_budget");
    for args in [
        json!({"max_session_cost_usd": 1000.0, "max_session_tokens": 1000}),
        json!({"max_session_cost_usd": null, "max_session_tokens": null}),
    ] {
        let output = tool.execute(args, &execution_context("hard")).await.unwrap();
        let value: Value = serde_json::from_str(&output.output).unwrap();
        assert_eq!(value["max_session_cost_usd"], 1.0);
        assert_eq!(value["max_session_tokens"], 100);
        assert_eq!(value["operator_max_session_cost_usd"], 1.0);
        assert_eq!(value["operator_max_session_tokens"], 100);
    }
    tool.execute(
        json!({"max_session_cost_usd": 0.5, "max_session_tokens": 50}),
        &execution_context("hard"),
    ).await.unwrap();
    assemble(&engine, "hard", &target, vec![]);
    engine.context_store().record_usage_with_cost(
        "hard", &request, UsageTelemetry { input_tokens: 60, ..UsageTelemetry::default() }, Some(0.75),
    );
    assert!(engine.check_budget("hard").is_err());
    tool.execute(
        json!({"max_session_cost_usd": null, "max_session_tokens": null}),
        &execution_context("hard"),
    ).await.unwrap();
    assert!(engine.check_budget("hard").is_ok());
    engine.context_store().record_usage_with_cost(
        "hard", &request, UsageTelemetry::default(), None,
    );
    let output = tool.execute(json!({}), &execution_context("hard")).await.unwrap();
    let value: Value = serde_json::from_str(&output.output).unwrap();
    assert_eq!(value["cost_known"], false);
    assert_eq!(value["cumulative_session_cost_usd"], Value::Null);
    assert_eq!(value["budget_exceeded"], true);
    let output = context_tool(&engine, "context_inspect")
        .execute(json!({}), &execution_context("hard")).await.unwrap();
    let value: Value = serde_json::from_str(&output.output).unwrap();
    assert_eq!(value["session_guardrails"]["cost_known"], false);
    assert_eq!(value["session_guardrails"]["max_session_cost_exceeded"], true);
}

#[tokio::test]
async fn context_set_budget_tool_inspects_caps_and_overrides_dynamically() {
    let engine = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        max_session_cost_usd: Some(10.0),
        ..BudgetPolicy::default()
    });
    let target = ModelTarget::gpt_6_1_sol_default();
    assemble(&engine, "spend", &target, vec![turn("a", "one")]);
    let budget_tool = context_tool(&engine, "context_set_budget");
    budget_tool
        .execute(json!({"max_session_cost_usd": 0.01}), &execution_context("spend"))
        .await
        .unwrap();
    let store = engine.context_store();
    store.record_usage_current(
        "spend",
        UsageTelemetry {
            input_tokens: 400,
            cached_input_tokens: 0,
            output_tokens: 100,
            cost_usd: 2.0,
        },
    );
    // A model limit can tighten the operator ceiling.
    assert!(engine.check_budget("spend").is_err());
    assert!(!budget_tool.schema().read_only);

    // Empty args: inspect current caps and usage without changing anything.
    let inspected: Value = serde_json::from_str(
        &budget_tool
            .execute(json!({}), &execution_context("spend"))
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert_eq!(inspected["policy_updated"], false);
    assert_eq!(inspected["max_session_cost_usd"], 0.01);
    assert_eq!(inspected["max_session_tokens"], Value::Null);
    assert_eq!(inspected["cumulative_session_cost_usd"], 2.0);
    assert_eq!(inspected["cumulative_session_tokens"], 500);
    assert_eq!(inspected["budget_exceeded"], true);

    // Raise the cost cap dynamically: the engine guardrail passes again.
    let raised: Value = serde_json::from_str(
        &budget_tool
            .execute(
                json!({"max_session_cost_usd": 10.0}),
                &execution_context("spend"),
            )
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert_eq!(raised["policy_updated"], true);
    assert_eq!(raised["budget_exceeded"], false);
    assert!(engine.check_budget("spend").is_ok());

    // Tight token caps flip the guardrail to a clear configuration error.
    budget_tool
        .execute(json!({"max_session_tokens": 10}), &execution_context("spend"))
        .await
        .unwrap();
    match engine.check_budget("spend") {
        Err(AthenaError::Config(message)) => {
            assert_eq!(
                message,
                "session budget exceeded: cumulative 500 tokens exceeds cap 10 tokens"
            );
        }
        other => panic!("expected config error, found {other:?}"),
    }

    // Explicit null clears a cap; the other one persists.
    let cleared: Value = serde_json::from_str(
        &budget_tool
            .execute(
                json!({"max_session_tokens": null}),
                &execution_context("spend"),
            )
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert_eq!(cleared["max_session_cost_usd"], 10.0);
    assert_eq!(cleared["max_session_tokens"], Value::Null);
    assert_eq!(cleared["budget_exceeded"], false);
    assert!(engine.check_budget("spend").is_ok());

    // Validation and session isolation.
    for args in [
        json!({"max_session_cost_usd": -1.0}),
        json!({"max_session_tokens": -5}),
        json!({"max_session_cost_usd": "one"}),
        json!({"max_session_tokens": 1.5}),
    ] {
        assert!(
            budget_tool
                .execute(args, &execution_context("spend"))
                .await
                .is_err(),
            "invalid args must be rejected"
        );
    }
    assert!(budget_tool
        .execute(json!({}), &execution_context("missing-session"))
        .await
        .is_err());
    // Dynamic caps are session-scoped.
    assert!(engine.check_budget("other-session").is_ok());
}
