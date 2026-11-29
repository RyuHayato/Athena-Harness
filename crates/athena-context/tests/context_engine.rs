use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use athena_context::{gearbox::select_gear, prefix_fingerprint, AthenaContextEngine};
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, CacheControl, CompactionResult,
    ContentBlock, ContextEngine, ConversationTurn, EditStrategy, ModelInvocationRequest,
    ModelTarget, ReasoningEffort, SandboxMode, ServiceTier, TaskPhase, Tool, ToolExecutionContext,
    ToolSchema, TurnRole, WireProtocol,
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

fn tool(name: &str) -> ToolSchema {
    ToolSchema {
        name: name.to_owned(),
        description: format!("Use {name}"),
        input_schema: json!({"type":"object","properties":{"z":{"type":"string"},"a":{"type":"integer"}}}),
        defer_loading: false,
        read_only: true,
    }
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
        vec![tool("read"), tool("edit")],
        turns,
        None,
    )
}

fn context_tool(engine: &AthenaContextEngine, name: &str) -> Arc<dyn Tool> {
    engine
        .model_context_tools()
        .into_iter()
        .find(|tool| tool.schema().name == name)
        .unwrap()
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

#[test]
fn gearbox_selects_all_five_phase_profiles() {
    let base = ModelTarget::gpt_6_1_sol_default();
    for (phase, effort, tier) in [
        (TaskPhase::Index, ReasoningEffort::Low, ServiceTier::Flex),
        (
            TaskPhase::Plan,
            ReasoningEffort::Xhigh,
            ServiceTier::Standard,
        ),
        (
            TaskPhase::Implement,
            ReasoningEffort::High,
            ServiceTier::Standard,
        ),
        (
            TaskPhase::InteractiveEdit,
            ReasoningEffort::Medium,
            ServiceTier::Ultrafast,
        ),
        (TaskPhase::Verify, ReasoningEffort::High, ServiceTier::Fast),
    ] {
        let target = select_gear(&base, phase, 0.75, 0);
        assert_eq!(target.reasoning_effort, Some(effort));
        assert_eq!(target.service_tier, Some(tier));
        assert_eq!(target.custom_headers, base.custom_headers);
        assert_eq!(target.max_context_tokens, base.max_context_tokens);
    }
}

#[test]
fn gearbox_bumps_on_pressure_and_retries_and_saturates() {
    let base = ModelTarget::gpt_6_1_sol_default();
    assert_eq!(
        select_gear(&base, TaskPhase::Index, 0.751, 0).reasoning_effort,
        Some(ReasoningEffort::Medium)
    );
    assert_eq!(
        select_gear(&base, TaskPhase::Index, 0.8, 1).reasoning_effort,
        Some(ReasoningEffort::High)
    );
    assert_eq!(
        select_gear(&base, TaskPhase::Index, 0.0, u32::MAX).reasoning_effort,
        Some(ReasoningEffort::Max)
    );
    assert_eq!(
        select_gear(&base, TaskPhase::Index, f32::NAN, 0).reasoning_effort,
        Some(ReasoningEffort::Low)
    );
}

#[test]
fn gearbox_does_not_inject_unsupported_fields() {
    let mut base = ModelTarget::gpt_6_1_sol_default();
    base.model_id = "local-small".into();
    base.wire_protocol = WireProtocol::OpenaiChatCompletions;
    base.reasoning_effort = None;
    base.service_tier = None;
    assert_eq!(select_gear(&base, TaskPhase::Plan, 1.0, 10), base);
    base.model_id = "gpt-6-custom-proxy".into();
    assert_eq!(select_gear(&base, TaskPhase::Plan, 1.0, 10), base);
    base.wire_protocol = WireProtocol::AnthropicMessages;
    base.reasoning_effort = Some(ReasoningEffort::High);
    assert_eq!(
        select_gear(&base, TaskPhase::Verify, 0.0, 0).service_tier,
        None
    );
}

#[test]
fn static_prefix_is_byte_identical_across_tool_order_history_and_gear_changes() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let mut first = assemble(&engine, "one", &target, vec![turn("a", "first")]);
    let mut second = engine.assemble_request(
        "two",
        &select_gear(&target, TaskPhase::Plan, 1.0, 2),
        "Stable instructions",
        "src/main.rs",
        vec![tool("edit"), tool("read")],
        vec![turn("a", "first"), turn("b", "second")],
        Some("resp-previous".to_owned()),
    );
    assert_eq!(
        serde_json::to_vec(&first.static_system_blocks).unwrap(),
        serde_json::to_vec(&second.static_system_blocks).unwrap()
    );
    assert_eq!(prefix_fingerprint(&first), prefix_fingerprint(&second));
    assert_eq!(prefix_fingerprint(&first).len(), 64);
    second.tools[0].description.push_str(" changed");
    assert_ne!(prefix_fingerprint(&first), prefix_fingerprint(&second));
    first.static_system_blocks.push(ContentBlock::Text {
        text: "change".into(),
        cache_control: None,
    });
    assert_ne!(
        prefix_fingerprint(&first),
        prefix_fingerprint(&assemble(&engine, "one", &target, vec![]))
    );
    assert!(!first.store);
}

#[test]
fn anthropic_prefix_orders_instructions_tool_digest_and_repo_cache_breakpoints() {
    let engine = AthenaContextEngine::new();
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.wire_protocol = WireProtocol::AnthropicMessages;
    target.supports_deferred_tools = true;
    let mut deferred = tool("huge-deferred-mcp");
    deferred.defer_loading = true;
    let request = engine.assemble_request(
        "s",
        &target,
        "instructions",
        "repo map",
        vec![deferred, tool("core")],
        vec![],
        None,
    );
    assert!(
        matches!(&request.static_system_blocks[0], ContentBlock::Text { text, cache_control: None } if text == "instructions")
    );
    match &request.static_system_blocks[1] {
        ContentBlock::Text {
            text,
            cache_control,
        } => {
            assert_eq!(cache_control, &Some(CacheControl::Ephemeral1h));
            assert!(text.contains("core"));
            assert!(!text.contains("huge-deferred-mcp"));
        }
        _ => panic!("expected digest text"),
    }
    assert!(
        matches!(&request.static_system_blocks[2], ContentBlock::Text { text, cache_control: Some(CacheControl::Ephemeral5m) } if text == "repo map")
    );
    assert_eq!(request.tools.len(), 2);
}

#[tokio::test]
async fn context_tools_pin_fold_and_inspect_share_state_with_assembly() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let original = vec![
        turn("architecture", "Keep this critical decision"),
        turn("verbose", "stale details"),
    ];
    let before = assemble(&engine, "s", &target, original.clone());
    let ctx = execution_context("s");
    let pin = context_tool(&engine, "context_pin");
    pin.execute(json!({"turn_ids":["architecture"]}), &ctx)
        .await
        .unwrap();
    let fold = context_tool(&engine, "context_fold");
    assert!(fold
        .execute(
            json!({"turn_ids":["architecture"],"summary":"discard"}),
            &ctx
        )
        .await
        .is_err());
    let folded = fold
        .execute(
            json!({"turn_ids":["verbose"],"summary":"The stale details were resolved."}),
            &ctx,
        )
        .await
        .unwrap();
    let folded: Value = serde_json::from_str(&folded.output).unwrap();
    assert_eq!(folded["prefix_preserved"], true);
    let after = assemble(&engine, "s", &target, original);
    assert_eq!(after.turns.len(), 3);
    assert!(after.turns[0].pinned);
    assert_eq!(before.turns[1].blocks, after.turns[1].blocks);
    assert_eq!(
        after.turns[1].folded_into_turn_id.as_deref(),
        folded["summary_turn_id"].as_str()
    );
    assert_eq!(prefix_fingerprint(&before), prefix_fingerprint(&after));
    let inspector = context_tool(&engine, "context_inspect");
    assert!(inspector.schema().read_only);
    let inspection: Value =
        serde_json::from_str(&inspector.execute(json!({}), &ctx).await.unwrap().output).unwrap();
    assert_eq!(inspection["turns"].as_array().unwrap().len(), 3);
    assert_eq!(inspection["turns"][0]["pinned"], true);
    assert!(inspection["estimated_history_tokens"].as_u64().unwrap() > 0);
    assert_eq!(inspection["compaction_interval_turns"], 60);
}

#[tokio::test]
async fn fold_tombstone_keeps_its_insertion_point_before_future_turns() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let old = turn("old", "details");
    assemble(&engine, "s", &target, vec![old.clone()]);
    context_tool(&engine, "context_fold")
        .execute(
            json!({"turn_ids":["old"],"summary":"resolved"}),
            &execution_context("s"),
        )
        .await
        .unwrap();
    let after = assemble(
        &engine,
        "s",
        &target,
        vec![old.clone(), turn("new", "continue")],
    );
    assert_eq!(after.turns[0].id, "old");
    assert!(after.turns[1].id.starts_with("context-fold-"));
    assert_eq!(after.turns[2].id, "new");
    let repeat = assemble(&engine, "s", &target, vec![old, turn("new", "continue")]);
    assert_eq!(after.turns[1], repeat.turns[1]);
    assert_eq!(repeat.turns.len(), 3);
}

#[tokio::test]
async fn native_compaction_removes_folded_turns_only_after_confirmed_boundary() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let old = turn("old", "details");
    assemble(&engine, "s", &target, vec![old.clone()]);
    context_tool(&engine, "context_fold")
        .execute(
            json!({"turn_ids":["old"],"summary":"resolved"}),
            &execution_context("s"),
        )
        .await
        .unwrap();
    let before = assemble(&engine, "s", &target, vec![old.clone()]);
    assert_eq!(before.turns[0].id, "old");
    let summary_id = before.turns[1].id.clone();
    let opaque = ContentBlock::EncryptedReasoning {
        encrypted_content: "opaque+/=native".into(),
    };
    let boundary = engine
        .apply_compaction(
            "s",
            CompactionResult {
                compacted_block: opaque.clone(),
                replaced_turn_ids: vec!["old".into(), summary_id],
                tokens_saved: 100,
            },
        )
        .unwrap();
    let after = assemble(&engine, "s", &target, vec![old]);
    assert_eq!(after.turns.len(), 1);
    assert_eq!(after.turns[0].id, boundary.id);
    assert_eq!(after.turns[0].blocks, vec![opaque]);
    assert_eq!(prefix_fingerprint(&before), prefix_fingerprint(&after));
    assert_eq!(engine.session_snapshot("s").unwrap().turns.len(), 3);
    context_tool(&engine, "context_pin")
        .execute(json!({"turn_ids":["old"]}), &execution_context("s"))
        .await
        .unwrap();
    let restored = assemble(&engine, "s", &target, vec![turn("old", "details")]);
    assert_eq!(restored.turns[0].id, "old");
    assert!(restored.turns[0].pinned);
}

#[test]
fn compacted_payload_and_signature_round_trip_and_pins_cannot_be_replaced() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let mut pinned = turn("pinned", "decision");
    pinned.pinned = true;
    let original = vec![pinned, turn("old", "noise")];
    assemble(&engine, "s", &target, original.clone());
    let result = CompactionResult {
        compacted_block: ContentBlock::Compaction {
            payload: "opaque".into(),
            signature: Some("signature".into()),
        },
        replaced_turn_ids: vec!["pinned".into()],
        tokens_saved: 10,
    };
    assert!(engine.apply_compaction("s", result.clone()).is_err());
    let mut result = result;
    result.replaced_turn_ids = vec!["old".into()];
    engine.apply_compaction("s", result.clone()).unwrap();
    let after = assemble(&engine, "s", &target, original);
    assert_eq!(after.turns.len(), 2);
    assert_eq!(after.turns[0].id, "pinned");
    assert_eq!(after.turns[1].blocks, vec![result.compacted_block]);
}

#[test]
fn folded_metadata_without_native_boundary_never_drops_history() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let mut old = turn("old", "details");
    old.folded_into_turn_id = Some("not-a-native-boundary".into());
    let after = assemble(
        &engine,
        "s",
        &target,
        vec![old, turn("not-a-native-boundary", "summary")],
    );
    assert_eq!(after.turns.len(), 2);
}

#[tokio::test]
async fn tool_mutations_are_atomic_validated_and_session_isolated() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    for session in ["one", "two"] {
        assemble(
            &engine,
            session,
            &target,
            vec![turn("a", "details"), turn("b", "more")],
        );
    }
    let pin = context_tool(&engine, "context_pin");
    let ctx = execution_context("one");
    assert!(pin
        .execute(json!({"turn_ids":["a","missing"]}), &ctx)
        .await
        .is_err());
    assert!(!engine.session_snapshot("one").unwrap().turns[0].pinned);
    assert!(pin
        .execute(json!({"turn_ids":["a"],"pinned":"yes"}), &ctx)
        .await
        .is_err());
    pin.execute(json!({"turn_ids":["a"]}), &ctx).await.unwrap();
    assert!(!engine.session_snapshot("two").unwrap().turns[0].pinned);
    pin.execute(json!({"turn_ids":["a"],"pinned":false}), &ctx)
        .await
        .unwrap();
    let fold = context_tool(&engine, "context_fold");
    for args in [
        json!({"turn_ids":[],"summary":"x"}),
        json!({"turn_ids":["a"],"summary":"  "}),
        json!({"turn_ids":[1],"summary":"x"}),
        json!([]),
    ] {
        assert!(fold.execute(args, &ctx).await.is_err());
    }
    assert!(fold
        .execute(
            json!({"turn_ids":["a"],"summary":"x"}),
            &execution_context("missing")
        )
        .await
        .is_err());
    fold.execute(json!({"turn_ids":["a","a"],"summary":"resolved"}), &ctx)
        .await
        .unwrap();
    assert!(fold
        .execute(json!({"turn_ids":["a"],"summary":"repeat"}), &ctx)
        .await
        .is_err());
    assert_eq!(engine.session_snapshot("one").unwrap().turns.len(), 3);
}

#[test]
fn native_compaction_cadence_counts_sixty_unique_turns_not_reassemblies() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    assert!(!engine.compaction_due("unknown"));
    let turns: Vec<_> = (0..59)
        .map(|i| turn(&format!("turn-{i}"), "text"))
        .collect();
    assemble(&engine, "s", &target, turns.clone());
    assemble(&engine, "s", &target, turns.clone());
    assert!(!engine.compaction_due("s"));
    let mut turns = turns;
    turns.push(turn("turn-59", "text"));
    assemble(&engine, "s", &target, turns.clone());
    assert!(engine.compaction_due("s"));
    engine
        .apply_compaction(
            "s",
            CompactionResult {
                compacted_block: ContentBlock::Compaction {
                    payload: "opaque".into(),
                    signature: None,
                },
                replaced_turn_ids: turns.iter().map(|turn| turn.id.clone()).collect(),
                tokens_saved: 100,
            },
        )
        .unwrap();
    assemble(&engine, "s", &target, turns.clone());
    assert!(!engine.compaction_due("s"));
    for i in 60..120 {
        turns.push(turn(&format!("turn-{i}"), "text"));
    }
    assemble(&engine, "s", &target, turns);
    assert!(engine.compaction_due("s"));
    assert_eq!(
        engine.session_snapshot("s").unwrap().turns_since_compaction,
        60
    );
}

#[test]
fn cloned_engine_and_store_share_session_state() {
    let engine = AthenaContextEngine::new();
    let clone = engine.clone();
    assemble(
        &engine,
        "s",
        &ModelTarget::gpt_6_1_sol_default(),
        vec![turn("a", "text")],
    );
    assert_eq!(clone.session_snapshot("s").unwrap().turns.len(), 1);
    let other = AthenaContextEngine::with_store(engine.context_store());
    assert_eq!(other.session_snapshot("s").unwrap().turns.len(), 1);
    assert_eq!(engine.model_context_tools().len(), 3);
}

#[test]
fn subsequent_native_compaction_retires_earlier_boundary_and_keeps_opaque_payload() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let old = turn("old", "details");
    assemble(&engine, "s", &target, vec![old.clone()]);
    let first = engine
        .apply_compaction(
            "s",
            CompactionResult {
                compacted_block: ContentBlock::EncryptedReasoning {
                    encrypted_content: "first+/=".into(),
                },
                replaced_turn_ids: vec!["old".into()],
                tokens_saved: 10,
            },
        )
        .unwrap();
    let next = turn("next", "new details");
    let first_request = assemble(&engine, "s", &target, vec![old.clone(), next.clone()]);
    assert_eq!(first_request.turns.len(), 2);
    assert_eq!(first_request.turns[0].id, first.id);
    assert_eq!(first_request.turns[1].id, "next");
    let second = engine
        .apply_compaction(
            "s",
            CompactionResult {
                compacted_block: ContentBlock::Compaction {
                    payload: "second opaque".into(),
                    signature: Some("signed".into()),
                },
                replaced_turn_ids: first_request
                    .turns
                    .iter()
                    .map(|turn| turn.id.clone())
                    .collect(),
                tokens_saved: 10,
            },
        )
        .unwrap();
    let projected = assemble(
        &engine,
        "s",
        &target,
        vec![old.clone(), next.clone(), turn("tail", "continue")],
    );
    assert_eq!(projected.turns.len(), 2);
    assert_eq!(projected.turns[0], second);
    assert_eq!(projected.turns[1].id, "tail");
    assert_eq!(engine.session_snapshot("s").unwrap().turns.len(), 5);
    let mut cross_provider = target;
    cross_provider.wire_protocol = WireProtocol::AnthropicMessages;
    let preserved = assemble(
        &engine,
        "s",
        &cross_provider,
        vec![old, next, turn("tail", "continue")],
    );
    assert_eq!(preserved.turns.len(), 5);
    assert_eq!(preserved.turns[1].blocks, first.blocks);
    assert_eq!(preserved.turns[3].blocks, second.blocks);
}

#[tokio::test]
async fn fold_and_pin_preserve_every_original_content_byte_and_prefix_fingerprint() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let mut signed = turn("signed", "context");
    signed.blocks.extend([
        ContentBlock::Thinking {
            text: "private rationale".into(),
            signature: Some("signed+/=".into()),
        },
        ContentBlock::EncryptedReasoning {
            encrypted_content: "encrypted+/=\nopaque".into(),
        },
    ]);
    let original = vec![signed, turn("foldable", "verbose repeated details")];
    let before = assemble(&engine, "s", &target, original.clone());
    let original_blocks: Vec<_> = before
        .turns
        .iter()
        .map(|turn| serde_json::to_vec(&turn.blocks).unwrap())
        .collect();
    let ctx = execution_context("s");
    context_tool(&engine, "context_pin")
        .execute(json!({"turn_ids":["signed"]}), &ctx)
        .await
        .unwrap();
    context_tool(&engine, "context_fold")
        .execute(json!({"turn_ids":["foldable"],"summary":"resolved"}), &ctx)
        .await
        .unwrap();
    let after = assemble(&engine, "s", &target, original);
    assert_eq!(prefix_fingerprint(&before), prefix_fingerprint(&after));
    for (index, blocks) in original_blocks.iter().enumerate() {
        assert_eq!(
            &serde_json::to_vec(&after.turns[index].blocks).unwrap(),
            blocks
        );
    }
    assert_eq!(after.turns[0].blocks, before.turns[0].blocks);
}

#[test]
fn rejected_native_compactions_are_atomic_and_cannot_filter_a_missing_boundary() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let originals = vec![turn("one", "details"), turn("two", "more details")];
    assemble(&engine, "s", &target, originals.clone());
    for result in [
        CompactionResult {
            compacted_block: ContentBlock::Text {
                text: "not opaque".into(),
                cache_control: None,
            },
            replaced_turn_ids: vec!["one".into()],
            tokens_saved: 10,
        },
        CompactionResult {
            compacted_block: ContentBlock::EncryptedReasoning {
                encrypted_content: "opaque".into(),
            },
            replaced_turn_ids: vec![],
            tokens_saved: 10,
        },
        CompactionResult {
            compacted_block: ContentBlock::EncryptedReasoning {
                encrypted_content: "opaque".into(),
            },
            replaced_turn_ids: vec!["one".into(), "missing".into()],
            tokens_saved: 10,
        },
    ] {
        assert!(engine.apply_compaction("s", result).is_err());
        assert_eq!(engine.session_snapshot("s").unwrap().turns, originals);
    }
    let request = assemble(&engine, "s", &target, originals.clone());
    assert_eq!(request.turns, originals);
}
