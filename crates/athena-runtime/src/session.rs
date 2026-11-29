//! Concurrent, event-streaming implementation of a harness session.
use crate::{approvals::ApprovalQueue, store::EventStore, verifier::ProtectedFileVerifier};
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, ContentBlock, ContextEngine,
    CustomizationBundle, CustomizationProvider, EditStrategy, EventStream, HarnessEvent,
    HarnessKernel, HarnessSession, HookInputCommon, LifecycleHookBridge, MemoryEngine, ModelTarget,
    ProviderAdapter, StreamDelta, TaskPhase, Tool, ToolExecutionContext, ToolOutput, ToolSchema,
    ToolsetProvider, TurnRole,
};
use chrono::Utc;
use futures::{stream, StreamExt};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Instant,
};
use tokio::sync::{mpsc, Mutex};
use uuid::Uuid;

const MAX_MODEL_STEPS: usize = 64;
const MAX_STOP_CONTINUATIONS: usize = 3;

pub struct Session {
    inner: Arc<SessionInner>,
}
struct SessionInner {
    id: String,
    cwd: PathBuf,
    target: RwLock<ModelTarget>,
    provider: Arc<dyn ProviderAdapter>,
    context: Arc<dyn ContextEngine>,
    toolset: Arc<dyn ToolsetProvider>,
    hooks: Arc<dyn LifecycleHookBridge>,
    customizations: Arc<dyn CustomizationProvider>,
    memory: Option<Arc<dyn MemoryEngine>>,
    kernel: Option<Arc<dyn HarnessKernel>>,
    read_only: bool,
    worktree_path: Option<PathBuf>,
    approval_gate: Arc<ApprovalQueue>,
    store: EventStore,
    turns: Mutex<Vec<athena_contract::ConversationTurn>>,
    setup: Mutex<Option<SessionSetup>>,
    submit_lock: Mutex<()>,
    snapshots: Mutex<Vec<String>>,
    verifier: Mutex<Option<ProtectedFileVerifier>>,
    approval_events: Mutex<mpsc::UnboundedReceiver<HarnessEvent>>,
    approved_protected_paths: Mutex<Vec<PathBuf>>,
    last_response_id: Mutex<Option<String>>,
}
#[derive(Clone)]
struct SessionSetup {
    bundle: CustomizationBundle,
    repo_map: String,
}
#[derive(Clone)]
struct PendingCall {
    id: String,
    name: String,
    args: Value,
}
struct PreparedCall {
    call: PendingCall,
    tool: Option<Arc<dyn Tool>>,
    args: Value,
    schema: Option<ToolSchema>,
    denied: Option<String>,
}
#[derive(Clone)]
struct EventEmitter {
    tx: mpsc::Sender<Result<HarnessEvent, AthenaError>>,
    store: EventStore,
}
impl Clone for PreparedCall {
    fn clone(&self) -> Self {
        Self {
            call: self.call.clone(),
            tool: self.tool.clone(),
            args: self.args.clone(),
            schema: self.schema.clone(),
            denied: self.denied.clone(),
        }
    }
}

impl Session {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: String,
        cwd: PathBuf,
        target: ModelTarget,
        provider: Arc<dyn ProviderAdapter>,
        context: Arc<dyn ContextEngine>,
        toolset: Arc<dyn ToolsetProvider>,
        hooks: Arc<dyn LifecycleHookBridge>,
        customizations: Arc<dyn CustomizationProvider>,
        store: EventStore,
        approval_gate: Arc<ApprovalQueue>,
        approval_events: mpsc::UnboundedReceiver<HarnessEvent>,
    ) -> Self {
        Self {
            inner: Arc::new(SessionInner {
                id,
                cwd,
                target: RwLock::new(target),
                provider,
                context,
                toolset,
                hooks,
                customizations,
                memory: None,
                kernel: None,
                read_only: false,
                worktree_path: None,
                approval_gate,
                store,
                turns: Mutex::new(Vec::new()),
                setup: Mutex::new(None),
                submit_lock: Mutex::new(()),
                snapshots: Mutex::new(Vec::new()),
                verifier: Mutex::new(None),
                approval_events: Mutex::new(approval_events),
                approved_protected_paths: Mutex::new(Vec::new()),
                last_response_id: Mutex::new(None),
            }),
        }
    }
    pub(crate) fn with_runtime(
        mut self,
        memory: Option<Arc<dyn MemoryEngine>>,
        kernel: Option<Arc<dyn HarnessKernel>>,
        read_only: bool,
        worktree_path: Option<PathBuf>,
    ) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("configure session before sharing it");
        inner.memory = memory;
        inner.kernel = kernel;
        inner.read_only = read_only;
        inner.worktree_path = worktree_path;
        self
    }
    pub async fn load_turns(&self) -> Result<(), AthenaError> {
        *self.inner.turns.lock().await = self.inner.store.turns(&self.inner.id).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl HarnessSession for Session {
    fn session_id(&self) -> &str {
        &self.inner.id
    }
    fn current_target(&self) -> ModelTarget {
        self.inner
            .target
            .read()
            .expect("target lock poisoned")
            .clone()
    }
    async fn submit_prompt(
        &self,
        prompt: String,
        phase: TaskPhase,
    ) -> Result<EventStream, AthenaError> {
        let (tx, rx) = mpsc::channel(32);
        let emitter = EventEmitter {
            tx,
            store: self.inner.store.clone(),
        };
        let inner = self.inner.clone();
        tokio::spawn(async move {
            let id = inner.id.clone();
            if let Err(e) = drive_prompt(inner, prompt, phase, emitter.clone()).await {
                let _ = notice(&id, format!("Session failed: {e}"), &emitter).await;
                let _ = emitter.tx.send(Err(e)).await;
            }
        });
        Ok(Box::pin(stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        let Some(parent) = self.inner.store.undo_last_turn(&self.inner.id).await? else {
            return Err(AthenaError::Storage("there is no turn to undo".into()));
        };
        let sha = self.inner.snapshots.lock().await.pop().unwrap_or_default();
        if !sha.is_empty() {
            self.inner
                .toolset
                .restore_snapshot(&self.inner.cwd, &sha)
                .await?;
        }
        let mut turns = self.inner.turns.lock().await;
        if let Some(pos) = turns.iter().position(|t| t.id == parent) {
            turns.truncate(pos + 1);
        } else if !turns.is_empty() {
            turns.pop();
        }
        *self.inner.last_response_id.lock().await = None;
        Ok(sha)
    }
    async fn fork_session(&self, from_turn_id: &str) -> Result<String, AthenaError> {
        self.inner
            .store
            .fork_session(&self.inner.id, from_turn_id)
            .await
    }
    async fn resolve_approval(
        &self,
        request_id: &str,
        decision: ApprovalDecision,
    ) -> Result<(), AthenaError> {
        self.inner.approval_gate.resolve(request_id, decision).await
    }
    async fn switch_model(&self, target: ModelTarget) -> Result<(), AthenaError> {
        *self.inner.target.write().expect("target lock poisoned") = target;
        *self.inner.last_response_id.lock().await = None;
        Ok(())
    }
}

async fn drive_prompt(
    inner: Arc<SessionInner>,
    prompt: String,
    phase: TaskPhase,
    tx: EventEmitter,
) -> Result<(), AthenaError> {
    let _guard = inner.submit_lock.lock().await;
    let setup = ensure_setup(&inner, &prompt, &tx).await?;
    if phase == TaskPhase::Implement && inner.verifier.lock().await.is_none() {
        *inner.verifier.lock().await = Some(ProtectedFileVerifier::snapshot(&inner.cwd)?);
    }
    let parent = inner.turns.lock().await.last().map(|t| t.id.clone());
    push_turn(
        &inner,
        turn(TurnRole::User, parent, vec![text(prompt.clone())]),
        &tx,
    )
    .await?;
    let mut retry = 0u32;
    let mut failure: Option<(String, String, String, usize)> = None;
    let mut stop_continuations = 0;
    for step in 0..MAX_MODEL_STEPS {
        let base = inner.target.read().expect("target lock poisoned").clone();
        let turns = inner.turns.lock().await.clone();
        let pressure = inner
            .context
            .estimate_token_pressure(&turns, base.max_context_tokens);
        let gear = inner.context.select_gear(&base, phase, pressure, retry);
        let tools = tools_map(&inner, &setup.bundle, gear.preferred_edit_strategy);
        let mut schemas: Vec<_> = tools.values().map(|t| t.schema()).collect();
        schemas.sort_by(|a, b| a.name.cmp(&b.name));
        let previous_response_id = inner.last_response_id.lock().await.clone();
        let request = inner.context.assemble_request(
            &inner.id,
            &gear,
            &setup.bundle.merged_rules_markdown,
            &setup.repo_map,
            schemas,
            turns,
            previous_response_id,
        );
        let mut deltas = inner.provider.stream(request).await?;
        let mut calls = Vec::new();
        let mut blocks = Vec::new();
        let mut response_text = String::new();
        while let Some(delta) = deltas.next().await {
            let delta = delta?;
            if let StreamDelta::Usage {
                input_tokens,
                cached_input_tokens,
                output_tokens,
                cost_usd,
            } = &delta
            {
                inner.context.record_usage(
                    &inner.id,
                    *input_tokens,
                    *cached_input_tokens,
                    *output_tokens,
                    *cost_usd,
                );
            }
            emit(
                &tx,
                HarnessEvent::StreamDelta {
                    session_id: inner.id.clone(),
                    delta: delta.clone(),
                    timestamp: Utc::now(),
                },
            )
            .await?;
            match delta {
                StreamDelta::TextDelta { delta } => response_text.push_str(&delta),
                StreamDelta::ThinkingDelta { delta, signature } => {
                    blocks.push(ContentBlock::Thinking {
                        text: delta,
                        signature,
                    })
                }
                StreamDelta::EncryptedReasoning { encrypted_content } => {
                    blocks.push(ContentBlock::EncryptedReasoning { encrypted_content })
                }
                StreamDelta::ToolCall { id, name, args } => {
                    calls.push(PendingCall { id, name, args })
                }
                StreamDelta::ResponseMeta { response_id, .. } => {
                    if response_id.is_some() {
                        *inner.last_response_id.lock().await = response_id;
                    }
                }
                StreamDelta::Usage { .. } => {}
            }
        }
        if !response_text.is_empty() {
            blocks.push(text(response_text));
        }
        for c in &calls {
            blocks.push(ContentBlock::ToolUse {
                id: c.id.clone(),
                name: c.name.clone(),
                args: c.args.clone(),
            });
        }
        let parent = inner.turns.lock().await.last().map(|t| t.id.clone());
        push_turn(&inner, turn(TurnRole::Assistant, parent, blocks), &tx).await?;
        if calls.is_empty() {
            if let Some(verifier) = inner.verifier.lock().await.clone() {
                let mut approved = inner.approved_protected_paths.lock().await;
                let changed = verifier.differences(&inner.cwd, &approved)?;
                for path in changed {
                    let request = ApprovalRequest {
                        id: Uuid::new_v4().to_string(),
                        session_id: inner.id.clone(),
                        tool_name: "verification_gate".into(),
                        summary: format!("Approve protected test or CI file change: {path}"),
                        command_or_path: path.clone(),
                        prefix_rule_candidate: None,
                        created_at: Utc::now(),
                    };
                    match request_approval(&inner, request, &tx).await? {
                        ApprovalDecision::AllowOnce | ApprovalDecision::AllowPrefix { .. } => {
                            approved.push(PathBuf::from(path));
                        }
                        ApprovalDecision::Deny { .. } => {}
                    }
                }
                let verification = verifier.verify(&inner.cwd, &approved);
                drop(approved);
                match verification {
                    Ok(()) => {
                        notice(&inner.id, "Verification passed.".into(), &tx).await?;
                    }
                    Err(AthenaError::VerificationBlocked {
                        reason,
                        tampered_files,
                    }) => {
                        emit(
                            &tx,
                            HarnessEvent::VerificationFailed {
                                session_id: inner.id.clone(),
                                reason: reason.clone(),
                                tampered_files: tampered_files.clone(),
                                timestamp: Utc::now(),
                            },
                        )
                        .await?;
                        let evidence = format!(
                            "Verification found protected test or CI changes: {}. Restore or obtain explicit approval, then continue.",
                            tampered_files.join(", ")
                        );
                        notice(&inner.id, evidence.clone(), &tx).await?;
                        let parent = inner.turns.lock().await.last().map(|t| t.id.clone());
                        push_turn(
                            &inner,
                            turn(TurnRole::Developer, parent, vec![text(evidence)]),
                            &tx,
                        )
                        .await?;
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            let common = hook_common(&inner, &gear.model_id, Some(prompt.clone()), "Stop");
            let stop = inner
                .hooks
                .on_stop(
                    &common,
                    step + 1,
                    "model completed without tool calls",
                    stop_continuations > 0,
                    true,
                )
                .await?;
            if stop.decision == "continue" && stop_continuations < MAX_STOP_CONTINUATIONS {
                stop_continuations += 1;
                let msg = stop.reason.unwrap_or_else(|| {
                    "Stop hook requested continuation; continue with a different approach.".into()
                });
                notice(&inner.id, msg.clone(), &tx).await?;
                let parent = inner.turns.lock().await.last().map(|t| t.id.clone());
                push_turn(
                    &inner,
                    turn(TurnRole::Developer, parent, vec![text(msg)]),
                    &tx,
                )
                .await?;
                continue;
            }
            notice(&inner.id, "Session completed.".into(), &tx).await?;
            return Ok(());
        }
        let pre_common = hook_common(&inner, &gear.model_id, Some(prompt.clone()), "PreToolUse");
        let post_common = hook_common(&inner, &gear.model_id, Some(prompt.clone()), "PostToolUse");
        let prepared = prepare(&inner, &pre_common, &calls, &tools, step, &tx).await?;
        let mut outcomes = Vec::new();
        let readonly: Vec<_> = prepared
            .iter()
            .filter(|p| p.schema.as_ref().is_some_and(|s| s.read_only))
            .cloned()
            .collect();
        // One pump serves the whole concurrent batch. Individual read-only tools
        // may request approval too; never serialize their execution on this lock.
        let ro_out = {
            let read_execution = futures::future::join_all(
                readonly
                    .iter()
                    .map(|p| execute(&inner, &post_common, p, step, &tx)),
            );
            tokio::pin!(read_execution);
            let mut receiver = inner.approval_events.lock().await;
            let outputs = loop {
                tokio::select! {
                    outputs = &mut read_execution => break outputs,
                    event = receiver.recv() => {
                        if let Some(event) = event { emit(&tx, event).await?; }
                        else { return Err(AthenaError::Storage("approval event receiver closed".into())); }
                    }
                }
            };
            while let Ok(event) = receiver.try_recv() {
                emit(&tx, event).await?;
            }
            outputs
        };
        for (p, out) in readonly.into_iter().zip(ro_out) {
            outcomes.push((p, out?));
        }
        let writes: Vec<_> = prepared
            .into_iter()
            .filter(|p| !p.schema.as_ref().is_some_and(|s| s.read_only))
            .collect();
        if writes
            .iter()
            .any(|p| p.denied.is_none() && p.tool.is_some())
        {
            let sha = inner
                .toolset
                .snapshot_workspace(&inner.cwd, &format!("before-turn-{}", Uuid::new_v4()))
                .await?;
            inner.snapshots.lock().await.push(sha.clone());
            emit(
                &tx,
                HarnessEvent::CheckpointCreated {
                    session_id: inner.id.clone(),
                    shadow_commit_sha: sha,
                    turn_id: Uuid::new_v4().to_string(),
                    timestamp: Utc::now(),
                },
            )
            .await?;
        }
        for p in writes {
            let out = execute(&inner, &post_common, &p, step, &tx).await?;
            outcomes.push((p, out));
        }
        outcomes.sort_by_key(|(p, _)| {
            calls
                .iter()
                .position(|c| c.id == p.call.id)
                .unwrap_or(usize::MAX)
        });
        let mut result_blocks = Vec::new();
        for (p, out) in outcomes {
            if out.is_error {
                let ah = digest(&p.call.args);
                let eh = digest(&Value::String(out.output.clone()));
                let (pn, pa, pe, n) = failure.take().unwrap_or_default();
                let n = if pn == p.call.name && pa == ah && pe == eh {
                    n + 1
                } else {
                    1
                };
                failure = Some((p.call.name.clone(), ah, eh, n));
                if n >= 3 {
                    retry = retry.saturating_add(1);
                    {
                        let mut t = inner.target.write().expect("target lock poisoned");
                        t.preferred_edit_strategy = match t.preferred_edit_strategy {
                            EditStrategy::ApplyPatch => EditStrategy::StrReplace,
                            EditStrategy::StrReplace => EditStrategy::Hashline,
                            EditStrategy::Hashline => EditStrategy::ApplyPatch,
                        };
                    }
                    let msg = format!(
                        "Loop breaker: tool {} failed identically {n} times. Change strategy and inspect the error before retrying.",
                        p.call.name
                    );
                    notice(&inner.id, msg.clone(), &tx).await?;
                    result_blocks.push(text(msg));
                }
            } else {
                failure = None;
            }
            result_blocks.push(ContentBlock::ToolResult {
                tool_call_id: p.call.id,
                tool_name: p.call.name,
                content: out.output,
                is_error: out.is_error,
                cache_control: None,
            });
        }
        let parent = inner.turns.lock().await.last().map(|t| t.id.clone());
        push_turn(&inner, turn(TurnRole::Tool, parent, result_blocks), &tx).await?;
    }
    notice(
        &inner.id,
        format!("Stopped after reaching the {MAX_MODEL_STEPS}-step session limit."),
        &tx,
    )
    .await?;
    Err(AthenaError::Tool {
        tool: "session".into(),
        message: format!("reached the {MAX_MODEL_STEPS}-step session limit"),
    })
}

fn tools_map(
    inner: &SessionInner,
    bundle: &CustomizationBundle,
    strategy: EditStrategy,
) -> HashMap<String, Arc<dyn Tool>> {
    let mut out = HashMap::new();
    for tool in inner
        .toolset
        .tools_for_strategy(strategy)
        .into_iter()
        .chain(inner.context.model_context_tools())
        .chain(inner.customizations.skill_tools(bundle))
        .chain(
            inner
                .memory
                .as_ref()
                .map(|m| m.memory_tools())
                .unwrap_or_default(),
        )
        .chain(
            inner
                .kernel
                .as_ref()
                .map(|k| crate::swarm::tools(k.clone()))
                .unwrap_or_default(),
        )
    {
        if inner.read_only && !tool.schema().read_only {
            continue;
        }
        out.entry(tool.schema().name.clone()).or_insert(tool);
    }
    out
}
async fn prepare(
    inner: &SessionInner,
    common: &HookInputCommon,
    calls: &[PendingCall],
    tools: &HashMap<String, Arc<dyn Tool>>,
    step: usize,
    tx: &EventEmitter,
) -> Result<Vec<PreparedCall>, AthenaError> {
    let mut out = Vec::new();
    for c in calls {
        let tool = tools.get(&c.name).cloned();
        let schema = tool.as_ref().map(|t| t.schema());
        let mut args = c.args.clone();
        let hook = inner
            .hooks
            .on_pre_tool_use(common, &c.id, &c.name, &args, step)
            .await?;
        if let (Some(obj), Some(overwrite)) = ((&mut args).as_object_mut(), hook.overwrite.clone())
        {
            for (k, v) in overwrite {
                obj.insert(k, v);
            }
        }
        let mut denied = match hook.decision.as_str() {
            "deny" => Some(
                hook.reason
                    .clone()
                    .unwrap_or_else(|| "blocked by pre-tool hook".into()),
            ),
            "allow" | "ask" | "force_ask" => None,
            x => Some(format!("unknown pre-tool decision {x}")),
        };
        if denied.is_none() && matches!(hook.decision.as_str(), "ask" | "force_ask") {
            let req = ApprovalRequest {
                id: Uuid::new_v4().to_string(),
                session_id: inner.id.clone(),
                tool_name: c.name.clone(),
                summary: hook
                    .reason
                    .unwrap_or_else(|| format!("Run tool {}", c.name)),
                command_or_path: args
                    .get("command")
                    .or_else(|| args.get("path"))
                    .map(label)
                    .unwrap_or_default(),
                prefix_rule_candidate: args.get("command").and_then(Value::as_str).and_then(prefix),
                created_at: Utc::now(),
            };
            let decision = request_approval(inner, req, tx).await?;
            match decision {
                ApprovalDecision::AllowOnce | ApprovalDecision::AllowPrefix { .. } => {}
                ApprovalDecision::Deny { feedback } => {
                    denied = Some(feedback.unwrap_or_else(|| "approval denied".into()))
                }
            }
        }
        if tool.is_none() && denied.is_none() {
            denied = Some(format!("tool {} is not available", c.name));
        }
        out.push(PreparedCall {
            call: c.clone(),
            tool,
            args,
            schema,
            denied,
        });
    }
    Ok(out)
}
async fn request_approval(
    inner: &SessionInner,
    request: ApprovalRequest,
    tx: &EventEmitter,
) -> Result<ApprovalDecision, AthenaError> {
    let approval = inner.approval_gate.request_approval(request);
    tokio::pin!(approval);
    let mut receiver = inner.approval_events.lock().await;
    let decision = loop {
        tokio::select! {
            result = &mut approval => break result,
            event = receiver.recv() => {
                if let Some(event) = event {
                    emit(tx, event).await?;
                } else {
                    break Err(AthenaError::Storage("approval event channel closed".into()));
                }
            }
        }
    }?;
    while let Ok(event) = receiver.try_recv() {
        emit(tx, event).await?;
    }
    Ok(decision)
}
async fn execute(
    inner: &SessionInner,
    common: &HookInputCommon,
    p: &PreparedCall,
    step: usize,
    tx: &EventEmitter,
) -> Result<ToolOutput, AthenaError> {
    emit(
        tx,
        HarnessEvent::ToolStarted {
            session_id: inner.id.clone(),
            call_id: p.call.id.clone(),
            tool_name: p.call.name.clone(),
            timestamp: Utc::now(),
        },
    )
    .await?;
    let started = Instant::now();
    let result = if let Some(reason) = &p.denied {
        Ok(ToolOutput {
            output: reason.clone(),
            is_error: true,
            metadata: Default::default(),
        })
    } else if let Some(tool) = &p.tool {
        let approval_gate: Arc<dyn ApprovalGate> = inner.approval_gate.clone();
        let ctx = ToolExecutionContext {
            session_id: inner.id.clone(),
            cwd: inner.cwd.clone(),
            worktree_path: inner.worktree_path.clone(),
            sandbox_mode: athena_contract::SandboxMode::Restricted,
            edit_strategy: inner
                .target
                .read()
                .expect("target lock poisoned")
                .preferred_edit_strategy,
            approval_gate,
        };
        let execution = tool.execute(p.args.clone(), &ctx);
        tokio::pin!(execution);
        if p.schema.as_ref().is_some_and(|schema| !schema.read_only) {
            let mut receiver = inner.approval_events.lock().await;
            let result = loop {
                tokio::select! {
                    result = &mut execution => break result,
                    event = receiver.recv() => {
                        if let Some(event) = event { emit(tx, event).await?; }
                        else { break Err(AthenaError::Storage("approval event receiver closed".into())); }
                    }
                }
            };
            while let Ok(event) = receiver.try_recv() {
                emit(tx, event).await?;
            }
            result
        } else {
            execution.await
        }
    } else {
        Ok(ToolOutput {
            output: "tool unavailable".into(),
            is_error: true,
            metadata: Default::default(),
        })
    };
    let err = result.as_ref().err().map(ToString::to_string);
    inner
        .hooks
        .on_post_tool_use(
            common,
            &p.call.id,
            &p.call.name,
            &p.args,
            step,
            err.as_deref(),
        )
        .await?;
    let mut output = match result {
        Ok(o) => o,
        Err(e) => ToolOutput {
            output: e.to_string(),
            is_error: true,
            metadata: Default::default(),
        },
    };
    if p.denied.is_none()
        && p.tool.is_some()
        && matches!(
            p.call.name.as_str(),
            "write_file" | "apply_patch" | "str_replace" | "hashline_edit"
        )
    {
        let changed_paths = changed_paths(&inner.cwd, &p.args, &output);
        match inner
            .toolset
            .collect_diagnostics(&inner.cwd, &changed_paths)
            .await
        {
            Ok(diagnostics) => {
                for diagnostic in diagnostics
                    .into_iter()
                    .filter(|d| d.severity.eq_ignore_ascii_case("error"))
                {
                    output.output.push_str(&format!(
                        "\nDiagnostic error: {}{}{}{}: {}",
                        diagnostic.file,
                        diagnostic.line.map(|n| format!(":{n}")).unwrap_or_default(),
                        diagnostic
                            .column
                            .map(|n| format!(":{n}"))
                            .unwrap_or_default(),
                        diagnostic
                            .code
                            .map(|c| format!(" [{c}]"))
                            .unwrap_or_default(),
                        diagnostic.message
                    ));
                    output.is_error = true;
                }
            }
            Err(error) => output
                .output
                .push_str(&format!("\nDiagnostics unavailable: {error}")),
        }
    }
    emit(
        tx,
        HarnessEvent::ToolCompleted {
            session_id: inner.id.clone(),
            call_id: p.call.id.clone(),
            tool_name: p.call.name.clone(),
            is_error: output.is_error,
            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            timestamp: Utc::now(),
        },
    )
    .await?;
    Ok(output)
}

/// Collect edited files from tool arguments and structured output, including patch moves.
fn changed_paths(cwd: &std::path::Path, args: &Value, output: &ToolOutput) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    let mut add = |raw: &str| {
        let raw = raw.trim();
        if raw.is_empty() || raw == "/dev/null" {
            return;
        }
        let path = PathBuf::from(raw);
        paths.push(if path.is_absolute() {
            path
        } else {
            cwd.join(path)
        });
    };
    for key in ["path", "file_path"] {
        if let Some(path) = args.get(key).and_then(Value::as_str) {
            add(path);
        }
    }
    for key in ["changed_paths", "modified_paths", "paths"] {
        for source in [args.get(key), output.metadata.get(key)]
            .into_iter()
            .flatten()
        {
            if let Some(list) = source.as_array() {
                for path in list.iter().filter_map(Value::as_str) {
                    add(path);
                }
            }
        }
    }
    if let Some(patch) = args.get("patch").and_then(Value::as_str) {
        for line in patch.lines() {
            for prefix in [
                "*** Add File: ",
                "*** Update File: ",
                "*** Delete File: ",
                "*** Move to: ",
            ] {
                if let Some(path) = line.strip_prefix(prefix) {
                    add(path);
                }
            }
        }
    }
    paths.sort();
    paths.dedup();
    paths
}

async fn ensure_setup(
    inner: &SessionInner,
    prompt: &str,
    tx: &EventEmitter,
) -> Result<SessionSetup, AthenaError> {
    let mut lock = inner.setup.lock().await;
    if let Some(s) = &*lock {
        return Ok(s.clone());
    }
    let mut bundle = inner.customizations.load_customizations(&inner.cwd).await?;
    if let Some(memory) = &inner.memory {
        let digest = memory.render_prompt_digest(&inner.cwd, 4096).await?;
        if !digest.is_empty() {
            bundle.merged_rules_markdown.push_str("\n\n");
            bundle.merged_rules_markdown.push_str(&digest);
        }
    }
    let memory = crate::store::load_memory_files(&inner.cwd, 32 * 1024)?;
    if !memory.is_empty() {
        bundle
            .merged_rules_markdown
            .push_str("\n\n## Workspace memory\n");
        bundle.merged_rules_markdown.push_str(&memory);
    }
    let repo_map = inner.toolset.generate_repo_map(&inner.cwd).await?;
    let target = inner.target.read().expect("target lock poisoned").clone();
    let common = hook_common(inner, &target.model_id, Some(prompt.into()), "SessionStart");
    let notices = inner.hooks.on_session_start(&common).await?;
    emit(
        tx,
        HarnessEvent::SessionStarted {
            session_id: inner.id.clone(),
            cwd: inner.cwd.clone(),
            timestamp: Utc::now(),
        },
    )
    .await?;
    for n in notices {
        notice(&inner.id, n, tx).await?;
    }
    let setup = SessionSetup { bundle, repo_map };
    *lock = Some(setup.clone());
    Ok(setup)
}
async fn push_turn(
    inner: &SessionInner,
    t: athena_contract::ConversationTurn,
    tx: &EventEmitter,
) -> Result<(), AthenaError> {
    inner.store.append_turn(&inner.id, t.clone()).await?;
    inner.turns.lock().await.push(t.clone());
    emit(
        tx,
        HarnessEvent::TurnAppended {
            session_id: inner.id.clone(),
            turn: t,
            timestamp: Utc::now(),
        },
    )
    .await
}
fn hook_common(
    i: &SessionInner,
    model: &str,
    input: Option<String>,
    event_name: &str,
) -> HookInputCommon {
    HookInputCommon {
        conversation_id: i.id.clone(),
        workspace_paths: vec![i.cwd.to_string_lossy().into_owned()],
        transcript_path: String::new(),
        artifact_directory_path: String::new(),
        model_name: model.into(),
        last_user_input: input,
        hook_event_name: event_name.into(),
        cwd: i.cwd.to_string_lossy().into_owned(),
    }
}
fn turn(
    role: TurnRole,
    parent_id: Option<String>,
    blocks: Vec<ContentBlock>,
) -> athena_contract::ConversationTurn {
    athena_contract::ConversationTurn {
        id: Uuid::new_v4().to_string(),
        parent_id,
        role,
        blocks,
        created_at: Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}
fn text(s: String) -> ContentBlock {
    ContentBlock::Text {
        text: s,
        cache_control: None,
    }
}
fn digest(v: &Value) -> String {
    hex::encode(Sha256::digest(serde_json::to_vec(v).unwrap_or_default()))
}
fn prefix(s: &str) -> Option<String> {
    let mut w = s.split_whitespace();
    let a = w.next()?;
    let b = w.next()?;
    if [a, b].iter().all(|x| {
        x.chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-./".contains(c))
    }) {
        Some(format!("{a} {b}"))
    } else {
        None
    }
}
fn label(v: &Value) -> String {
    v.as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| v.to_string())
}
async fn emit(tx: &EventEmitter, event: HarnessEvent) -> Result<(), AthenaError> {
    tx.store.append_event(event.clone()).await?;
    tx.tx
        .send(Ok(event))
        .await
        .map_err(|_| AthenaError::Cancelled)
}
async fn notice(id: &str, message: String, tx: &EventEmitter) -> Result<(), AthenaError> {
    emit(
        tx,
        HarnessEvent::Notice {
            session_id: id.into(),
            message,
            timestamp: Utc::now(),
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use athena_contract::{
        CompactionResult, CustomizationBundle, DeltaStream, ModelInvocationRequest,
        PreToolHookOutcome, StopHookOutcome, WireProtocol,
    };
    use futures::stream;
    use serde_json::json;
    use std::{
        collections::{BTreeMap, VecDeque},
        path::Path,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::Mutex as AsyncMutex;

    #[test]
    fn command_prefix_is_clean() {
        assert_eq!(prefix("cargo test -p x"), Some("cargo test".into()));
        assert_eq!(prefix("cargo test; rm -rf x"), None);
        assert_eq!(prefix("cargo"), None);
    }

    struct ScriptProvider {
        scripts: AsyncMutex<VecDeque<Vec<StreamDelta>>>,
        calls: AtomicUsize,
    }
    #[async_trait]
    impl ProviderAdapter for ScriptProvider {
        fn wire_protocol(&self) -> WireProtocol {
            WireProtocol::OpenaiResponses
        }
        async fn stream(&self, _: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let ds = self.scripts.lock().await.pop_front().unwrap_or_default();
            Ok(Box::pin(stream::iter(ds.into_iter().map(Ok))))
        }
        async fn compact(
            &self,
            _: ModelInvocationRequest,
        ) -> Result<CompactionResult, AthenaError> {
            Err(AthenaError::Protocol("unexpected compact".into()))
        }
    }
    struct TestContext;
    impl ContextEngine for TestContext {
        fn select_gear(&self, b: &ModelTarget, _: TaskPhase, _: f32, _: u32) -> ModelTarget {
            b.clone()
        }
        fn assemble_request(
            &self,
            id: &str,
            target: &ModelTarget,
            system: &str,
            repo: &str,
            tools: Vec<ToolSchema>,
            turns: Vec<athena_contract::ConversationTurn>,
            prev: Option<String>,
        ) -> ModelInvocationRequest {
            ModelInvocationRequest {
                session_id: id.into(),
                target: target.clone(),
                static_system_blocks: vec![ContentBlock::Text {
                    text: format!("{system} {repo}"),
                    cache_control: None,
                }],
                tools,
                turns,
                previous_response_id: prev,
                store: false,
            }
        }
        fn model_context_tools(&self) -> Vec<Arc<dyn Tool>> {
            Vec::new()
        }
    }
    enum Behavior {
        Fanout(Arc<FanoutState>),
        Approval,
        Record(Arc<AsyncMutex<Option<Value>>>),
        Fail,
        Write(PathBuf, String),
    }
    struct TestTool {
        schema: ToolSchema,
        behavior: Behavior,
    }
    #[derive(Default)]
    struct FanoutState {
        active: AtomicUsize,
        maximum: AtomicUsize,
    }
    #[async_trait]
    impl Tool for TestTool {
        fn schema(&self) -> ToolSchema {
            self.schema.clone()
        }
        async fn execute(
            &self,
            args: Value,
            ctx: &ToolExecutionContext,
        ) -> Result<ToolOutput, AthenaError> {
            match &self.behavior {
                Behavior::Approval => {
                    let decision = ctx
                        .approval_gate
                        .request_approval(ApprovalRequest {
                            id: Uuid::new_v4().to_string(),
                            session_id: ctx.session_id.clone(),
                            tool_name: self.schema.name.clone(),
                            summary: "Allow sensitive read".into(),
                            command_or_path: "sensitive.txt".into(),
                            prefix_rule_candidate: None,
                            created_at: Utc::now(),
                        })
                        .await?;
                    if matches!(decision, ApprovalDecision::Deny { .. }) {
                        return Err(AthenaError::Tool {
                            tool: self.schema.name.clone(),
                            message: "read denied".into(),
                        });
                    }
                }
                Behavior::Fanout(s) => {
                    let n = s.active.fetch_add(1, Ordering::SeqCst) + 1;
                    s.maximum.fetch_max(n, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(35)).await;
                    s.active.fetch_sub(1, Ordering::SeqCst);
                }
                Behavior::Record(v) => *v.lock().await = Some(args),
                Behavior::Fail => {
                    return Ok(ToolOutput {
                        output: "repeatable failure".into(),
                        is_error: true,
                        metadata: Default::default(),
                    });
                }
                Behavior::Write(path, contents) => {
                    std::fs::write(path, contents)?;
                }
            }
            Ok(ToolOutput {
                output: "ok".into(),
                is_error: false,
                metadata: Default::default(),
            })
        }
    }
    fn tool(name: &str, read_only: bool, behavior: Behavior) -> Arc<dyn Tool> {
        Arc::new(TestTool {
            schema: ToolSchema {
                name: name.into(),
                description: String::new(),
                input_schema: json!({"type":"object"}),
                defer_loading: false,
                read_only,
            },
            behavior,
        })
    }
    struct TestToolset {
        tools: Vec<Arc<dyn Tool>>,
        snapshots: AtomicUsize,
    }
    #[async_trait]
    impl ToolsetProvider for TestToolset {
        fn tools_for_strategy(&self, _: EditStrategy) -> Vec<Arc<dyn Tool>> {
            self.tools.clone()
        }
        async fn snapshot_workspace(&self, _: &Path, _: &str) -> Result<String, AthenaError> {
            Ok(format!(
                "snapshot-{}",
                self.snapshots.fetch_add(1, Ordering::SeqCst)
            ))
        }
        async fn restore_snapshot(&self, _: &Path, _: &str) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn generate_repo_map(&self, _: &Path) -> Result<String, AthenaError> {
            Ok("repo map".into())
        }
    }
    struct TestHooks {
        overwrite: Option<BTreeMap<String, Value>>,
        continue_first: bool,
        stops: AtomicUsize,
    }
    #[async_trait]
    impl LifecycleHookBridge for TestHooks {
        async fn on_session_start(&self, _: &HookInputCommon) -> Result<Vec<String>, AthenaError> {
            Ok(Vec::new())
        }
        async fn on_pre_tool_use(
            &self,
            _: &HookInputCommon,
            _: &str,
            _: &str,
            _: &Value,
            _: usize,
        ) -> Result<PreToolHookOutcome, AthenaError> {
            Ok(PreToolHookOutcome {
                decision: "allow".into(),
                reason: None,
                overwrite: self.overwrite.clone(),
            })
        }
        async fn on_post_tool_use(
            &self,
            _: &HookInputCommon,
            _: &str,
            _: &str,
            _: &Value,
            _: usize,
            _: Option<&str>,
        ) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn on_stop(
            &self,
            _: &HookInputCommon,
            _: usize,
            _: &str,
            _: bool,
            _: bool,
        ) -> Result<StopHookOutcome, AthenaError> {
            let n = self.stops.fetch_add(1, Ordering::SeqCst);
            if self.continue_first && n == 0 {
                Ok(StopHookOutcome {
                    decision: "continue".into(),
                    reason: Some("keep going".into()),
                })
            } else {
                Ok(StopHookOutcome {
                    decision: "stop".into(),
                    reason: None,
                })
            }
        }
    }
    struct TestCustomizations;
    #[async_trait]
    impl CustomizationProvider for TestCustomizations {
        async fn load_customizations(&self, _: &Path) -> Result<CustomizationBundle, AthenaError> {
            Ok(CustomizationBundle::default())
        }
        fn skill_tools(&self, _: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
            Vec::new()
        }
    }
    fn tool_call(id: &str, name: &str, args: Value) -> StreamDelta {
        StreamDelta::ToolCall {
            id: id.into(),
            name: name.into(),
            args,
        }
    }
    fn response(s: &str) -> Vec<StreamDelta> {
        vec![StreamDelta::TextDelta { delta: s.into() }]
    }
    async fn make_session(
        root: &Path,
        scripts: Vec<Vec<StreamDelta>>,
        tools: Vec<Arc<dyn Tool>>,
        hooks: Arc<TestHooks>,
    ) -> (Session, Arc<ScriptProvider>) {
        let provider = Arc::new(ScriptProvider {
            scripts: AsyncMutex::new(scripts.into()),
            calls: AtomicUsize::new(0),
        });
        let store = EventStore::open(root.join("events.sqlite")).unwrap();
        let id = Uuid::new_v4().to_string();
        store.create_session(&id, root, "test").await.unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let queue = Arc::new(ApprovalQueue::new(id.clone(), tx));
        let session = Session::new(
            id,
            root.to_path_buf(),
            ModelTarget::gpt_6_1_sol_default(),
            provider.clone(),
            Arc::new(TestContext),
            Arc::new(TestToolset {
                tools,
                snapshots: AtomicUsize::new(0),
            }),
            hooks,
            Arc::new(TestCustomizations),
            store,
            queue,
            rx,
        );
        (session, provider)
    }
    async fn collect(
        session: &Session,
        phase: TaskPhase,
    ) -> Vec<Result<HarnessEvent, AthenaError>> {
        session
            .submit_prompt("test prompt".into(), phase)
            .await
            .unwrap()
            .collect()
            .await
    }

    #[tokio::test]
    async fn parallel_read_tools_forward_and_persist_their_approvals() {
        let dir = tempfile::tempdir().unwrap();
        let (session, _) = make_session(
            dir.path(),
            vec![
                vec![
                    tool_call("a", "read_a", json!({})),
                    tool_call("b", "read_b", json!({})),
                ],
                response("done"),
            ],
            vec![
                tool("read_a", true, Behavior::Approval),
                tool("read_b", true, Behavior::Approval),
            ],
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;
        let events = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut events = session
                .submit_prompt("read".into(), TaskPhase::Plan)
                .await
                .unwrap();
            let mut collected = Vec::new();
            while let Some(event) = events.next().await {
                let event = event.unwrap();
                if let HarnessEvent::ApprovalQueued { request, .. } = &event {
                    session
                        .resolve_approval(&request.id, ApprovalDecision::Deny { feedback: None })
                        .await
                        .unwrap();
                }
                collected.push(event);
            }
            collected
        })
        .await
        .expect("read tool approvals must not deadlock the concurrent batch");
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, HarnessEvent::ApprovalQueued { .. }))
                .count(),
            2
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, HarnessEvent::ApprovalResolved { .. }))
                .count(),
            2
        );
        let jsonl = session
            .inner
            .store
            .export_jsonl(session.session_id())
            .await
            .unwrap();
        assert_eq!(jsonl.matches("approval_resolved").count(), 2);
    }

    #[tokio::test]
    async fn read_only_tool_calls_fan_out_concurrently() {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(FanoutState::default());
        let hooks = Arc::new(TestHooks {
            overwrite: None,
            continue_first: false,
            stops: AtomicUsize::new(0),
        });
        let scripts = vec![
            vec![
                tool_call("a", "read_a", json!({})),
                tool_call("b", "read_b", json!({})),
            ],
            response("done"),
        ];
        let (session, provider) = make_session(
            dir.path(),
            scripts,
            vec![
                tool("read_a", true, Behavior::Fanout(state.clone())),
                tool("read_b", true, Behavior::Fanout(state.clone())),
            ],
            hooks,
        )
        .await;
        let events = collect(&session, TaskPhase::Plan).await;
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
        assert!(state.maximum.load(Ordering::SeqCst) >= 2);
    }
    #[tokio::test]
    async fn pre_tool_overwrite_applies_and_stop_can_continue() {
        let dir = tempfile::tempdir().unwrap();
        let received = Arc::new(AsyncMutex::new(None));
        let mut overwrite = BTreeMap::new();
        overwrite.insert("value".into(), json!("new"));
        let hooks = Arc::new(TestHooks {
            overwrite: Some(overwrite),
            continue_first: true,
            stops: AtomicUsize::new(0),
        });
        let scripts = vec![
            vec![tool_call("edit", "edit", json!({"value":"old"}))],
            response("first finish"),
            response("final finish"),
        ];
        let (session, provider) = make_session(
            dir.path(),
            scripts,
            vec![tool("edit", false, Behavior::Record(received.clone()))],
            hooks.clone(),
        )
        .await;
        let events = collect(&session, TaskPhase::Plan).await;
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(received.lock().await.as_ref().unwrap()["value"], "new");
        assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
        assert_eq!(hooks.stops.load(Ordering::SeqCst), 2);
    }
    #[tokio::test]
    async fn loop_breaker_shifts_strategy_after_three_identical_failures() {
        let dir = tempfile::tempdir().unwrap();
        let hooks = Arc::new(TestHooks {
            overwrite: None,
            continue_first: false,
            stops: AtomicUsize::new(0),
        });
        let scripts = vec![
            vec![tool_call("x1", "fail", json!({"same":true}))],
            vec![tool_call("x2", "fail", json!({"same":true}))],
            vec![tool_call("x3", "fail", json!({"same":true}))],
            response("done"),
        ];
        let (session, _) = make_session(
            dir.path(),
            scripts,
            vec![tool("fail", true, Behavior::Fail)],
            hooks,
        )
        .await;
        let events = collect(&session, TaskPhase::Plan).await;
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(
            session.current_target().preferred_edit_strategy,
            EditStrategy::StrReplace
        );
        assert!(events.iter().any(
            |e| matches!(e,Ok(HarnessEvent::Notice{message,..})if message.contains("Loop breaker"))
        ));
    }
    #[tokio::test]
    async fn protected_test_tamper_is_reported_then_repair_allows_completion() {
        let dir = tempfile::tempdir().unwrap();
        let protected = dir.path().join("sample_test.rs");
        std::fs::write(&protected, "assert!(true);").unwrap();
        let hooks = Arc::new(TestHooks {
            overwrite: None,
            continue_first: false,
            stops: AtomicUsize::new(0),
        });
        let scripts = vec![
            vec![tool_call("bad", "tamper", json!({}))],
            response("finish attempt"),
            vec![tool_call("fix", "repair", json!({}))],
            response("done"),
        ];
        let tools = vec![
            tool(
                "tamper",
                false,
                Behavior::Write(protected.clone(), "// weakened".into()),
            ),
            tool(
                "repair",
                false,
                Behavior::Write(protected.clone(), "assert!(true);".into()),
            ),
        ];
        let (session, provider) = make_session(dir.path(), scripts, tools, hooks).await;
        let mut stream = session
            .submit_prompt("test protected verification".into(), TaskPhase::Implement)
            .await
            .unwrap();
        let mut events = Vec::new();
        while let Some(item) = stream.next().await {
            let event = item.unwrap();
            if let HarnessEvent::ApprovalQueued { request, .. } = &event {
                session
                    .resolve_approval(
                        &request.id,
                        ApprovalDecision::Deny {
                            feedback: Some("please repair this change".into()),
                        },
                    )
                    .await
                    .unwrap();
            }
            events.push(Ok::<_, AthenaError>(event));
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
        assert!(events.iter().any(|e|matches!(e,Ok(HarnessEvent::VerificationFailed{tampered_files,..})if tampered_files==&vec!["sample_test.rs".to_owned()])));
        assert_eq!(
            std::fs::read_to_string(protected).unwrap(),
            "assert!(true);"
        );
    }

    #[tokio::test]
    async fn verification_approval_is_path_scoped_and_forwarded_to_stream() {
        let dir = tempfile::tempdir().unwrap();
        let test_file = dir.path().join("sample_test.rs");
        let workflow = dir.path().join(".github/workflows/ci.yml");
        std::fs::create_dir_all(workflow.parent().unwrap()).unwrap();
        std::fs::write(&test_file, "assert!(true);").unwrap();
        std::fs::write(&workflow, "on: push").unwrap();
        let hooks = Arc::new(TestHooks {
            overwrite: None,
            continue_first: false,
            stops: AtomicUsize::new(0),
        });
        let scripts = vec![
            vec![
                tool_call("test", "change_test", json!({})),
                tool_call("ci", "change_ci", json!({})),
            ],
            response("finish attempt"),
            vec![tool_call("repair", "repair_ci", json!({}))],
            response("done"),
        ];
        let tools = vec![
            tool(
                "change_test",
                false,
                Behavior::Write(test_file.clone(), "// weakened".into()),
            ),
            tool(
                "change_ci",
                false,
                Behavior::Write(workflow.clone(), "on: pull_request".into()),
            ),
            tool(
                "repair_ci",
                false,
                Behavior::Write(workflow.clone(), "on: push".into()),
            ),
        ];
        let (session, provider) = make_session(dir.path(), scripts, tools, hooks).await;
        let mut events = session
            .submit_prompt("test protected verification".into(), TaskPhase::Implement)
            .await
            .unwrap();
        let mut collected = Vec::new();
        while let Some(item) = events.next().await {
            let event = item.unwrap();
            if let HarnessEvent::ApprovalQueued { request, .. } = &event {
                let decision = if request.command_or_path == "sample_test.rs" {
                    ApprovalDecision::AllowOnce
                } else {
                    ApprovalDecision::Deny {
                        feedback: Some("restore the workflow".into()),
                    }
                };
                session
                    .resolve_approval(&request.id, decision)
                    .await
                    .unwrap();
            }
            collected.push(event);
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
        assert_eq!(
            collected
                .iter()
                .filter(|e| matches!(e, HarnessEvent::ApprovalQueued { .. }))
                .count(),
            2
        );
        assert!(collected.iter().any(|e| matches!(e,
            HarnessEvent::VerificationFailed { tampered_files, .. }
                if tampered_files == &[".github/workflows/ci.yml"]
        )));
        assert_eq!(std::fs::read_to_string(&test_file).unwrap(), "// weakened");
        assert_eq!(std::fs::read_to_string(&workflow).unwrap(), "on: push");
    }
}
