use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use athena_context::{
    budget::{estimate_text_tokens, estimate_turn_tokens},
    gearbox::select_gear,
    prefix_fingerprint, AthenaContextEngine, BudgetPolicy, UsageTelemetry,
};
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

#[tokio::test]
async fn pin_fold_and_native_compaction_follow_transitive_call_pairs() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let result = |call: &str| ContentBlock::ToolResult {
        tool_call_id: call.into(),
        tool_name: "lookup".into(),
        content: format!("result {call}"),
        is_error: false,
        cache_control: None,
    };
    let mut left = turn("left", "");
    left.role = TurnRole::Tool;
    left.blocks = vec![result("a")];
    let mut right = turn("right", "");
    right.role = TurnRole::Tool;
    right.blocks = vec![result("b")];
    let mut both = turn("both", "");
    both.role = TurnRole::Assistant;
    both.blocks = ["a", "b"]
        .map(|id| ContentBlock::ToolUse {
            id: id.into(),
            name: "lookup".into(),
            args: json!({}),
        })
        .into();
    let history = vec![both, left, right, turn("other", "unrelated")];
    let ctx = execution_context("pairs");
    let pin = context_tool(&engine, "context_pin");
    let fold = context_tool(&engine, "context_fold");
    let compact = || CompactionResult {
        compacted_block: ContentBlock::EncryptedReasoning {
            encrypted_content: "opaque".into(),
        },
        replaced_turn_ids: vec!["left".into()],
        tokens_saved: 10,
    };

    // Pin a call before its parallel results arrive. On reassembly the new
    // partners must be protected as well, without pinning unrelated turns.
    assemble(&engine, "pairs", &target, history[..1].to_vec());
    pin.execute(json!({"turn_ids":["both"]}), &ctx)
        .await
        .unwrap();
    let protected = assemble(&engine, "pairs", &target, history.clone());
    assert!(protected.turns[..3].iter().all(|turn| turn.pinned));
    assert!(!protected.turns[3].pinned);
    assert!(engine.apply_compaction("pairs", compact()).is_err());
    assert!(fold
        .execute(json!({"turn_ids":["left"],"summary":"not allowed"}), &ctx)
        .await
        .is_err());
    assert_eq!(
        engine.session_snapshot("pairs").unwrap().turns,
        protected.turns
    );

    pin.execute(json!({"turn_ids":["right"],"pinned":false}), &ctx)
        .await
        .unwrap();
    let output = fold
        .execute(json!({"turn_ids":["left"],"summary":"resolved"}), &ctx)
        .await
        .unwrap();
    let parsed: Value = serde_json::from_str(&output.output).unwrap();
    assert_eq!(parsed["turn_ids"], json!(["both", "left", "right"]));
    let local = assemble(&engine, "pairs", &target, history.clone());
    for (original, folded) in history[..3].iter().zip(&local.turns) {
        assert_eq!(
            folded.folded_into_turn_id.as_deref(),
            parsed["summary_turn_id"].as_str()
        );
        assert_eq!(folded.blocks, original.blocks);
    }
    let boundary = engine.apply_compaction("pairs", compact()).unwrap();
    let native = assemble(&engine, "pairs", &target, history.clone());
    assert_eq!(
        native
            .turns
            .iter()
            .map(|t| t.id.as_str())
            .collect::<Vec<_>>(),
        [
            "other",
            parsed["summary_turn_id"].as_str().unwrap(),
            boundary.id.as_str()
        ]
    );
    // Recover the entire archived transaction by pinning only the far end.
    pin.execute(json!({"turn_ids":["right"]}), &ctx)
        .await
        .unwrap();
    let restored = assemble(&engine, "pairs", &target, history.clone());
    for (original, projected) in history[..3].iter().zip(&restored.turns) {
        assert_eq!(projected.blocks, original.blocks);
        assert!(projected.pinned);
    }
}

#[test]
fn non_native_wires_and_missing_anthropic_signatures_keep_archived_turns() {
    let target = ModelTarget::gpt_6_1_sol_default();
    for signature in [None, Some(String::new()), Some("signed".into())] {
        let engine = AthenaContextEngine::new();
        let original = turn("original", "must be recoverable");
        assemble(&engine, "s", &target, vec![original.clone()]);
        let boundary = engine
            .apply_compaction(
                "s",
                CompactionResult {
                    compacted_block: ContentBlock::Compaction {
                        payload: "summary".into(),
                        signature: signature.clone(),
                    },
                    replaced_turn_ids: vec![original.id.clone()],
                    tokens_saved: 0,
                },
            )
            .unwrap();
        for wire in [
            WireProtocol::AnthropicMessages,
            WireProtocol::OpenaiChatCompletions,
            WireProtocol::CliBridge,
        ] {
            let mut next = target.clone();
            next.wire_protocol = wire;
            let req = assemble(&engine, "s", &next, vec![original.clone()]);
            let replayable =
                wire == WireProtocol::AnthropicMessages && signature.as_deref() == Some("signed");
            assert_eq!(
                req.turns.len(),
                if replayable { 1 } else { 2 },
                "{wire:?} {signature:?}"
            );
            if !replayable {
                assert_eq!(req.turns[0].blocks, original.blocks);
            }
            assert_eq!(req.turns.last(), Some(&boundary));
        }
    }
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
    // Wave-3 adds context_set_budget alongside inspect/fold/pin.
    assert_eq!(engine.model_context_tools().len(), 4);
}

#[test]
fn session_limit_is_512_and_evicts_by_access_not_creation_order() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let put =
        |id: usize| engine.assemble_request(&id.to_string(), &target, "", "", vec![], vec![], None);
    for id in 0..512 {
        put(id);
    }
    // Exercise two different access paths before crossing the limit. A miss
    // must not allocate an entry, and reassembling must not duplicate one.
    assert!(engine.session_snapshot("missing").is_none());
    assert!(engine.session_snapshot("0").is_some());
    put(1);
    put(512);
    assert!(engine.session_snapshot("2").is_none());
    put(513);
    assert!(engine.session_snapshot("3").is_none());
    for id in (0..514).filter(|id| ![2, 3].contains(id)) {
        assert!(
            engine.session_snapshot(&id.to_string()).is_some(),
            "lost session {id}"
        );
    }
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
    // Anthropic now projects natively-replayable boundaries too: folds into
    // the signed compaction summary hide exactly as on OpenAI, while the
    // fold behind the OpenAI-only encrypted boundary still restores its
    // original because Anthropic cannot decrypt that opaque state.
    let mut cross_provider = target;
    cross_provider.wire_protocol = WireProtocol::AnthropicMessages;
    let preserved = assemble(
        &engine,
        "s",
        &cross_provider,
        vec![old, next, turn("tail", "continue")],
    );
    assert_eq!(
        preserved
            .turns
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>(),
        vec!["old", second.id.as_str(), "tail"]
    );
}

/// A foreign OpenAI-only encrypted boundary never hides its originals on
/// Anthropic: the protocol cannot decrypt the opaque state, so the archival
/// turns stay in the projection until a native compaction retires them.
#[test]
fn anthropic_keeps_originals_behind_openai_only_encrypted_boundaries() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let old = turn("old", "details");
    assemble(&engine, "s", &target, vec![old.clone()]);
    engine
        .apply_compaction(
            "s",
            CompactionResult {
                compacted_block: ContentBlock::EncryptedReasoning {
                    encrypted_content: "opaque+/=".into(),
                },
                replaced_turn_ids: vec!["old".into()],
                tokens_saved: 10,
            },
        )
        .unwrap();
    let mut anthropic = target;
    anthropic.wire_protocol = WireProtocol::AnthropicMessages;
    let preserved = assemble(&engine, "s", &anthropic, vec![old.clone()]);
    assert_eq!(preserved.turns.len(), 2);
    assert_eq!(preserved.turns[0].id, "old");
    let boundary_id = preserved.turns[1].id.clone();
    engine
        .apply_compaction(
            "s",
            CompactionResult {
                compacted_block: ContentBlock::Compaction {
                    payload: "anthropic-native".into(),
                    signature: Some("signed".into()),
                },
                replaced_turn_ids: vec!["old".into(), boundary_id],
                tokens_saved: 10,
            },
        )
        .unwrap();
    let projected = assemble(&engine, "s", &anthropic, vec![old]);
    assert_eq!(projected.turns.len(), 1);
    match &projected.turns[0].blocks[0] {
        ContentBlock::Compaction {
            payload, signature, ..
        } => {
            assert_eq!(payload, "anthropic-native");
            assert_eq!(signature.as_deref(), Some("signed"));
        }
        other => panic!("expected native compaction block, found {other:?}"),
    }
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

#[test]
fn budget_estimator_is_deterministic_and_counts_unicode_structures_and_tool_transactions() {
    assert_eq!(estimate_text_tokens("abcd"), 1);
    assert_eq!(estimate_text_tokens("abcde"), 2);
    assert_eq!(estimate_text_tokens("猫🦀"), 2);
    assert_eq!(estimate_text_tokens("a\nb"), 3);
    let mut item = turn("t", "abcd");
    item.blocks.push(ContentBlock::ToolUse {
        id: "call-1".into(),
        name: "search".into(),
        args: json!({"q":"rust"}),
    });
    item.blocks.push(ContentBlock::ToolResult {
        tool_call_id: "call-1".into(),
        tool_name: "search".into(),
        content: "found".into(),
        is_error: false,
        cache_control: None,
    });
    let first = estimate_turn_tokens(&item);
    assert!(first > estimate_text_tokens("abcd"));
    assert_eq!(first, estimate_turn_tokens(&item));
}

#[test]
fn budget_estimator_reserves_explicit_image_and_attachment_marker_overhead() {
    use athena_context::budget::ASSET_MARKER_OVERHEAD_TOKENS;
    assert_eq!(
        estimate_text_tokens("[image]"),
        ASSET_MARKER_OVERHEAD_TOKENS + 4
    );
    assert_eq!(
        estimate_text_tokens("[attachment]"),
        ASSET_MARKER_OVERHEAD_TOKENS + 5
    );
    assert_eq!(
        estimate_text_tokens("[IMAGE]"),
        estimate_text_tokens("[image]")
    );
    for marker in [
        "![chart](chart.png)",
        "<image src='x'/>",
        "data:image/png;base64,abc",
        "attachment://report.pdf",
    ] {
        assert!(estimate_text_tokens(marker) > ASSET_MARKER_OVERHEAD_TOKENS);
    }
    assert!(
        estimate_text_tokens("ordinary image and attachment words") < ASSET_MARKER_OVERHEAD_TOKENS
    );
    assert_eq!(
        estimate_text_tokens("[image] [attachment]"),
        ASSET_MARKER_OVERHEAD_TOKENS * 2 + 9
    );
}

#[test]
fn megabyte_image_spans_charge_per_image_and_leave_surrounding_text_alone() {
    use athena_context::budget::VISION_IMAGE_TOKENS;

    let payload = "Az+/".repeat(1024 * 1024 / 4);
    // Include URL and attachment forms in one block, including JSON-escaped
    // quotes as encountered when the estimator serializes tool arguments.
    let caption = "real caption ".repeat(400);
    let render = |data: &str| {
        format!(
            r#"猫 data:image/png;base64,{data} {caption}<attachment data="{data}" media_type="image/jpeg"/> <attachment media_type=\"image/png\" data=\"{data}\"/> tail"#
        )
    };
    let framing = estimate_text_tokens(&render(""));
    let tokens = estimate_text_tokens(&render(&payload));
    assert_eq!(tokens, framing + 3 * VISION_IMAGE_TOKENS);
    assert!(tokens < 10_000, "three images and a caption cost {tokens}");
    // An unmarked payload or a non-image attachment is still ordinary text.
    let text = "A".repeat(1024 * 1024);
    let pdf = |data: &str| format!(r#"<attachment media_type="application/pdf" data="{data}"/>"#);
    assert_eq!(estimate_text_tokens(&text), text.len() / 4);
    assert_eq!(
        estimate_text_tokens(&pdf(&text)),
        estimate_text_tokens(&pdf("")) + text.len() / 4
    );
}

#[test]
fn budget_policy_estimates_input_pressure_and_accepts_explicit_usage_override() {
    let engine = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        output_reserve_tokens: Some(30),
        safety_margin_tokens: 10,
        max_session_cost_usd: None,
        max_session_tokens: None,
    });
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.max_context_tokens = 100;
    target.max_output_tokens = 20;
    let request = engine.assemble_request(
        "budget-session",
        &target,
        "instructions",
        "repo",
        vec![tool("lookup")],
        vec![turn("one", "text")],
        None,
    );
    let estimate = engine.estimate_budget(&request);
    assert_eq!(estimate.context_window_tokens, 100);
    assert_eq!(estimate.output_reserve_tokens, 30);
    assert_eq!(estimate.safety_margin_tokens, 10);
    assert_eq!(estimate.available_input_tokens, 60);
    assert_eq!(
        estimate.estimated_input_tokens,
        athena_context::budget::estimate_request_tokens(&request)
    );
    let mut deferred_request = request.clone();
    deferred_request.target.supports_deferred_tools = true;
    deferred_request.tools[0].defer_loading = true;
    let deferred_estimate = engine.estimate_budget(&deferred_request);
    assert!(deferred_estimate.estimated_input_tokens < estimate.estimated_input_tokens);
    assert_eq!(
        estimate.remaining_input_tokens + estimate.overflow_input_tokens,
        estimate
            .estimated_input_tokens
            .abs_diff(estimate.available_input_tokens)
    );
    assert!(
        (engine.estimate_request_token_pressure(&request) - estimate.token_pressure).abs()
            < 0.00001
    );
    assert_eq!(
        engine.estimate_token_pressure_with_override(&request, 30),
        0.5
    );
    assert_eq!(
        engine.estimate_token_pressure_with_override(&request, 90),
        1.0
    );
    assert!(engine.estimate_request_token_pressure(&request) > 0.0);
    let zero_capacity = engine.with_budget_policy(BudgetPolicy {
        output_reserve_tokens: Some(100),
        safety_margin_tokens: 1,
        max_session_cost_usd: None,
        max_session_tokens: None,
    });
    assert_eq!(zero_capacity.estimate_request_token_pressure(&request), 1.0);
}

#[tokio::test]
async fn usage_cache_telemetry_and_prefix_invalidations_are_scoped_by_session_target() {
    let engine = AthenaContextEngine::new();
    let target = ModelTarget::gpt_6_1_sol_default();
    let first = assemble(&engine, "one", &target, vec![turn("a", "text")]);
    let _same_prefix = assemble(
        &engine,
        "one",
        &target,
        vec![turn("a", "text"), turn("b", "later")],
    );
    let initial = engine.target_cache_telemetry("one", &target).unwrap();
    assert_eq!(initial.prefix_invalidations, 0);
    let altered = engine.assemble_request(
        "one",
        &target,
        "changed instructions",
        "src/main.rs",
        vec![tool("read"), tool("edit")],
        vec![turn("a", "text")],
        None,
    );
    engine.record_request_usage(
        "one",
        &altered,
        UsageTelemetry {
            input_tokens: 100,
            cached_input_tokens: 25,
            output_tokens: 20,
            cost_usd: 0.125,
        },
    );
    engine.record_request_usage(
        "one",
        &altered,
        UsageTelemetry {
            input_tokens: 100,
            cached_input_tokens: 50,
            output_tokens: 10,
            cost_usd: 0.25,
        },
    );
    let telemetry = engine.target_cache_telemetry("one", &target).unwrap();
    assert_eq!(telemetry.prefix_invalidations, 1);
    assert_eq!(telemetry.request_count, 2);
    assert_eq!(telemetry.input_tokens, 200);
    assert_eq!(telemetry.cached_input_tokens, 75);
    assert_eq!(telemetry.output_tokens, 30);
    assert_eq!(telemetry.cost_usd, 0.375);
    assert_eq!(telemetry.cached_input_fraction, 0.375);
    assert_eq!(telemetry.last_cached_input_tokens, 50);
    assert_eq!(
        engine
            .session_snapshot("one")
            .unwrap()
            .budget_estimate
            .unwrap()
            .estimated_input_tokens,
        100
    );
    let altered_fingerprint = prefix_fingerprint(&altered);
    assert_eq!(
        telemetry.latest_prefix_fingerprint.as_deref(),
        Some(altered_fingerprint.as_str())
    );
    assert!(engine.target_cache_telemetry("two", &target).is_none());
    let mut other_model = target.clone();
    other_model.model_id = "other-model".into();
    let other = assemble(&engine, "one", &other_model, vec![turn("a", "text")]);
    assert_ne!(prefix_fingerprint(&first), prefix_fingerprint(&altered));
    // The digest tracks literal cached prefix bytes while telemetry state is
    // separated by target identity even when two targets share that prefix.
    assert_eq!(prefix_fingerprint(&other), prefix_fingerprint(&first));
    let other_telemetry = engine.target_cache_telemetry("one", &other_model).unwrap();
    assert_eq!(other_telemetry.prefix_invalidations, 0);
    assert_eq!(other_telemetry.request_count, 0);
    let inspect: Value = serde_json::from_str(
        &context_tool(&engine, "context_inspect")
            .execute(json!({}), &execution_context("one"))
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert!(inspect["budget_estimate"]["estimated_input_tokens"]
        .as_u64()
        .is_some());
    assert!(inspect["telemetry_by_target"]
        .as_object()
        .unwrap()
        .values()
        .any(|value| value["cached_input_fraction"] == 0.375));
    assert_eq!(inspect["cache_health"]["cache_hit_percent"], 37.5);
    assert_eq!(inspect["cache_health"]["prefix_invalidations"], 1);
    assert!(
        (inspect["cache_health"]["estimated_savings_usd"]
            .as_f64()
            .unwrap()
            - 75.0 * 1.90 / 1_000_000.0)
            .abs()
            < 1e-12
    );
}

#[test]
fn current_usage_bridge_attributes_latest_target_and_returns_session_snapshot() {
    let engine = AthenaContextEngine::new();
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.service_tier = Some(ServiceTier::Flex);
    let store = engine.context_store();
    store.record_usage_current("missing", UsageTelemetry::default());
    assert!(store.cache_telemetry_snapshot("missing").is_none());
    let first = assemble(&engine, "bridge", &target, vec![turn("one", "first")]);
    store.record_usage_current(
        "bridge",
        UsageTelemetry {
            input_tokens: 1_000_000,
            cached_input_tokens: 500_000,
            output_tokens: 100,
            cost_usd: 1.0,
        },
    );
    let snapshot = store.cache_telemetry_snapshot("bridge").unwrap();
    assert_eq!(snapshot.total_input_tokens, 1_000_000);
    assert_eq!(snapshot.total_cached_tokens, 500_000);
    assert_eq!(snapshot.total_output_tokens, 100);
    assert_eq!(snapshot.total_cost_usd, 1.0);
    assert!((snapshot.estimated_savings_usd - 0.475).abs() < 1e-12);
    assert_eq!(snapshot.prefix_invalidations, 0);
    assert_eq!(
        store
            .cache_telemetry("bridge", &target)
            .unwrap()
            .latest_prefix_fingerprint,
        Some(prefix_fingerprint(&first))
    );
    // Tier changes share target totals, while savings use each call's tier.
    target.service_tier = Some(ServiceTier::Fast);
    assemble(&engine, "bridge", &target, vec![turn("one", "first")]);
    store.record_usage_current(
        "bridge",
        UsageTelemetry {
            input_tokens: 1_000_000,
            cached_input_tokens: 1_000_000,
            ..UsageTelemetry::default()
        },
    );
    let gpt = store.cache_telemetry("bridge", &target).unwrap();
    assert!((gpt.estimated_savings_usd - 4.275).abs() < 1e-12);
    assert!(gpt.estimated_savings_basis.contains("$1.90"));
    let mut anthropic = target.clone();
    anthropic.provider_id = "anthropic".into();
    anthropic.model_id = "claude-sonnet".into();
    anthropic.wire_protocol = WireProtocol::AnthropicMessages;
    assemble(&engine, "bridge", &anthropic, vec![turn("one", "first")]);
    store.record_usage_current(
        "bridge",
        UsageTelemetry {
            input_tokens: 1_000_000,
            cached_input_tokens: 1_000_000,
            output_tokens: 50,
            cost_usd: 0.5,
        },
    );
    let aggregate = store.cache_telemetry_snapshot("bridge").unwrap();
    assert_eq!(aggregate.total_input_tokens, 3_000_000);
    assert_eq!(aggregate.total_cached_tokens, 2_500_000);
    assert_eq!(aggregate.total_output_tokens, 150);
    assert_eq!(aggregate.total_cost_usd, 1.5);
    assert!((aggregate.estimated_savings_usd - 6.975).abs() < 1e-12);
    let claude = store.cache_telemetry("bridge", &anthropic).unwrap();
    assert!(claude.estimated_savings_basis.contains("$3.00"));
    assert_eq!(store.cache_telemetry("bridge", &target).unwrap(), gpt);
    assert!(store
        .cache_telemetry_snapshot("different-session")
        .is_none());
}

#[tokio::test]
async fn inspect_session_guardrails_use_cumulative_usage_across_targets() {
    let engine = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        max_session_cost_usd: Some(1.0),
        max_session_tokens: Some(100),
        ..BudgetPolicy::default()
    });
    let target = ModelTarget::gpt_6_1_sol_default();
    assemble(&engine, "guardrails", &target, vec![turn("one", "first")]);
    let store = engine.context_store();
    store.record_usage_current(
        "guardrails",
        UsageTelemetry {
            input_tokens: 60,
            cached_input_tokens: 20,
            output_tokens: 40,
            cost_usd: 1.0,
        },
    );
    let tool = context_tool(&engine, "context_inspect");
    let at_limit: Value = serde_json::from_str(
        &tool
            .execute(json!({}), &execution_context("guardrails"))
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    assert_eq!(
        at_limit["session_guardrails"]["max_session_cost_exceeded"],
        false
    );
    assert_eq!(
        at_limit["session_guardrails"]["max_session_tokens_exceeded"],
        false
    );
    let mut other = target.clone();
    other.model_id = "other-model".into();
    assemble(&engine, "guardrails", &other, vec![turn("two", "second")]);
    store.record_usage_current(
        "guardrails",
        UsageTelemetry {
            input_tokens: 1,
            cost_usd: 0.25,
            ..UsageTelemetry::default()
        },
    );
    let exceeded: Value = serde_json::from_str(
        &tool
            .execute(json!({}), &execution_context("guardrails"))
            .await
            .unwrap()
            .output,
    )
    .unwrap();
    let guards = &exceeded["session_guardrails"];
    assert_eq!(guards["cumulative_session_tokens"], 101);
    assert_eq!(guards["cumulative_session_cost_usd"], 1.25);
    assert_eq!(guards["max_session_cost_exceeded"], true);
    assert_eq!(guards["max_session_tokens_exceeded"], true);
    assert_eq!(
        exceeded["telemetry_by_target"].as_object().unwrap().len(),
        2
    );
}

#[tokio::test]
async fn telemetry_saturates_and_ignores_nonfinite_costs_without_invalid_json() {
    let engine = AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
        max_session_cost_usd: Some(f64::NAN),
        max_session_tokens: Some(u64::MAX),
        ..BudgetPolicy::default()
    });
    let target = ModelTarget::gpt_6_1_sol_default();
    assemble(&engine, "extreme", &target, vec![turn("one", "first")]);
    let store = engine.context_store();
    for cost in [f64::NAN, f64::INFINITY, -1.0, f64::MAX, f64::MAX] {
        store.record_usage_current(
            "extreme",
            UsageTelemetry {
                input_tokens: u64::MAX,
                cached_input_tokens: u64::MAX,
                output_tokens: u64::MAX,
                cost_usd: cost,
            },
        );
    }
    let snapshot = store.cache_telemetry_snapshot("extreme").unwrap();
    assert_eq!(snapshot.total_input_tokens, u64::MAX);
    assert_eq!(snapshot.total_cached_tokens, u64::MAX);
    assert_eq!(snapshot.total_output_tokens, u64::MAX);
    assert_eq!(snapshot.total_cost_usd, f64::MAX);
    assert!(snapshot.estimated_savings_usd.is_finite());
    let output = context_tool(&engine, "context_inspect")
        .execute(json!({}), &execution_context("extreme"))
        .await
        .unwrap();
    let inspect: Value = serde_json::from_str(&output.output).unwrap();
    assert!(inspect["session_guardrails"]["max_session_cost_usd"].is_null());
    assert_eq!(
        inspect["session_guardrails"]["max_session_cost_exceeded"],
        false
    );
    assert_eq!(
        inspect["session_guardrails"]["cumulative_session_tokens"],
        u64::MAX
    );
    assert_eq!(
        inspect["session_guardrails"]["max_session_tokens_exceeded"],
        true
    );
    assert_eq!(
        inspect["session_guardrails"]["cumulative_session_tokens_saturated"],
        true
    );
}

#[test]
fn pure_telemetry_helpers_cover_service_tiers_cache_health_and_unknown_models() {
    use athena_context::telemetry::{
        cached_input_fraction, estimated_cached_savings, session_snapshot, snapshot,
    };
    let mut telemetry = athena_context::CacheTelemetry {
        provider_id: "openai".into(),
        model_id: "gpt-6.1-sol".into(),
        ..athena_context::CacheTelemetry::default()
    };
    for (tier, expected) in [
        (None, 1.9),
        (Some(ServiceTier::Flex), 0.95),
        (Some(ServiceTier::Standard), 1.9),
        (Some(ServiceTier::Fast), 3.8),
        (Some(ServiceTier::Ultrafast), 11.4),
    ] {
        telemetry.service_tier = tier;
        assert!((estimated_cached_savings(&telemetry, 1_000_000) - expected).abs() < 1e-12);
    }
    assert_eq!(cached_input_fraction(0, 10), 0.0);
    assert_eq!(cached_input_fraction(100, 25), 0.25);
    assert_eq!(cached_input_fraction(100, 200), 1.0);
    telemetry.model_id = "unknown".into();
    assert_eq!(estimated_cached_savings(&telemetry, u64::MAX), 0.0);
    telemetry.cost_usd = f64::NAN;
    telemetry.estimated_savings_usd = f64::INFINITY;
    let sanitized = snapshot("sanitized", &telemetry);
    assert_eq!(sanitized.total_cost_usd, 0.0);
    assert_eq!(sanitized.estimated_savings_usd, f64::MAX);
    assert!(serde_json::to_string(&sanitized).is_ok());
    telemetry.input_tokens = u64::MAX;
    telemetry.cached_input_tokens = u64::MAX;
    telemetry.output_tokens = u64::MAX;
    telemetry.prefix_invalidations = u64::MAX;
    telemetry.cost_usd = f64::MAX;
    telemetry.estimated_savings_usd = f64::MAX;
    let total = session_snapshot("saturated", [&telemetry, &telemetry]);
    assert_eq!(total.total_input_tokens, u64::MAX);
    assert_eq!(total.total_cached_tokens, u64::MAX);
    assert_eq!(total.total_output_tokens, u64::MAX);
    assert_eq!(total.prefix_invalidations, u64::MAX);
    assert_eq!(total.total_cost_usd, f64::MAX);
    assert_eq!(total.estimated_savings_usd, f64::MAX);
}

#[tokio::test]
async fn context_engine_trait_aggregates_session_models_and_reports_unlimited_defaults() {
    let engine = AthenaContextEngine::new();
    let policy = engine.budget_policy();
    assert_eq!(policy.max_session_cost_usd, None);
    assert_eq!(policy.max_session_tokens, None);
    let history = vec![turn(
        "one",
        "a conversation large enough to exceed one token",
    )];
    assert_eq!(
        ContextEngine::estimate_token_pressure(&engine, &history, 1),
        1.0
    );
    assert_eq!(
        ContextEngine::estimate_token_pressure(&engine, &[], 100),
        0.0
    );
    assert_eq!(
        ContextEngine::estimate_token_pressure(&engine, &history, 0),
        0.0
    );
    assert!(ContextEngine::cache_telemetry(&engine, "unobserved").is_none());

    let mut openai = ModelTarget::gpt_6_1_sol_default();
    openai.service_tier = Some(ServiceTier::Standard);
    for instructions in ["initial prefix", "changed prefix"] {
        ContextEngine::assemble_request(
            &engine,
            "trait-session",
            &openai,
            instructions,
            "repo",
            vec![],
            history.clone(),
            None,
        );
    }
    ContextEngine::record_usage(&engine, "trait-session", 100, 40, 10, 0.1);
    let mut anthropic = openai.clone();
    anthropic.provider_id = "anthropic".into();
    anthropic.model_id = "claude-sonnet".into();
    anthropic.wire_protocol = WireProtocol::AnthropicMessages;
    for instructions in ["initial prefix", "changed prefix"] {
        ContextEngine::assemble_request(
            &engine,
            "trait-session",
            &anthropic,
            instructions,
            "repo",
            vec![],
            history.clone(),
            None,
        );
    }
    ContextEngine::record_usage(&engine, "trait-session", 200, 100, 20, 0.3);
    let cumulative = ContextEngine::cache_telemetry(&engine, "trait-session").unwrap();
    assert_eq!(cumulative.total_input_tokens, 300);
    assert_eq!(cumulative.total_cached_tokens, 140);
    assert_eq!(cumulative.total_output_tokens, 30);
    assert!((cumulative.total_cost_usd - 0.4).abs() < 1e-12);
    assert!((cumulative.estimated_savings_usd - 0.000346).abs() < 1e-12);
    assert_eq!(cumulative.prefix_invalidations, 2);
    assert_eq!(
        engine
            .target_cache_telemetry("trait-session", &openai)
            .unwrap()
            .input_tokens,
        100
    );
    assert_eq!(
        engine
            .target_cache_telemetry("trait-session", &anthropic)
            .unwrap()
            .input_tokens,
        200
    );

    let output = context_tool(&engine, "context_inspect")
        .execute(json!({}), &execution_context("trait-session"))
        .await
        .unwrap();
    let inspect: Value = serde_json::from_str(&output.output).unwrap();
    let guards = &inspect["session_guardrails"];
    assert!(guards["max_session_cost_usd"].is_null());
    assert!(guards["max_session_tokens"].is_null());
    assert_eq!(guards["max_session_cost_configuration_valid"], true);
    assert_eq!(guards["max_session_cost_exceeded"], false);
    assert_eq!(guards["max_session_tokens_exceeded"], false);
    assert_eq!(guards["cumulative_session_tokens"], 330);
}
