//! Concurrent, event-streaming implementation of a harness session.
use crate::{approvals::ApprovalQueue, store::EventStore, verifier::ProtectedFileVerifier};
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, CancellationToken, ContentBlock,
    ContextEngine, CustomizationBundle, CustomizationProvider, EditStrategy, EventStream,
    HarnessEvent, HarnessKernel, HarnessSession, HookInputCommon, LifecycleHookBridge,
    MemoryEngine, ModelTarget, ProviderAdapter, SandboxMode, StreamDelta, TaskPhase, Tool,
    ToolExecutionContext, ToolOutput, ToolSchema, ToolsetProvider, TurnRole,
};
use chrono::Utc;
use futures::{stream, StreamExt};
use serde::{Serialize,Deserialize};
use serde_json::Value;
use athena_contract::{ClarificationAnswer,ClarificationQuestion,ClarificationResolution,ClarificationNotice};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Instant,
};
use tokio::sync::{mpsc, Mutex};
use uuid::Uuid;

const MAX_STOP_CONTINUATIONS: usize = 3;

pub struct Session {
    inner: Arc<SessionInner>,
}
struct SessionInner {
    execution: Option<Arc<dyn crate::execution::SessionExecutionControl>>,
    execution_descriptor: RwLock<Option<crate::execution::SessionExecutionDescriptor>>,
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
    research_mode: bool,
    worktree_path: Option<PathBuf>,
    sandbox_mode: SandboxMode,
    verification_enabled: bool,
    swarm_depth: usize,
    max_steps_override: Option<usize>,
    extra_tools: Vec<Arc<dyn Tool>>,
    cancel_token: RwLock<Option<CancellationToken>>,
    approval_gate: Arc<ApprovalQueue>,
    store: EventStore,
    turns: Mutex<Vec<athena_contract::ConversationTurn>>,
    checkpoints: Mutex<Vec<(String, String)>>,
    setup: Mutex<Option<SessionSetup>>,
    submit_lock: Mutex<()>,
    verifier: Mutex<Option<ProtectedFileVerifier>>,
    approval_events: Mutex<mpsc::UnboundedReceiver<HarnessEvent>>,
    approved_protected_paths: Mutex<Vec<PathBuf>>,
    last_response_id: Mutex<Option<String>>,
    continuation_token: RwLock<Option<String>>,
    continuation_cancel: RwLock<Option<CancellationToken>>,
}
#[derive(Clone)]
struct SessionSetup {
    bundle: CustomizationBundle,
    repo_map: String,
    mcp_tools: Vec<Arc<dyn Tool>>,
}
#[derive(Clone,Serialize,Deserialize)]
struct PendingCall {
    id: String,
    name: String,
    args: Value,
    assistant_turn_id: String,
}
#[derive(Clone,Serialize,Deserialize)]
struct SavedDrive {
    #[serde(default)]
    execution:Option<crate::execution::SessionExecutionDescriptor>,
    prompt:String, phase:TaskPhase, prompt_turn_id:String,
    step:usize,max_steps:usize,retry:u32,failures:HashMap<String,(String,String,usize)>,stop_continuations:usize,
    bundle:CustomizationBundle,repo_map:String,target:ModelTarget,
    verifier:Option<ProtectedFileVerifier>,approved_paths:Vec<PathBuf>,
    calls:Vec<PendingCall>,next:usize,outcomes:Vec<(PendingCall,ToolOutput)>,checkpoint_created:bool,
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
                execution: None,
                execution_descriptor: RwLock::new(None),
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
                research_mode: false,
                worktree_path: None,
                sandbox_mode: SandboxMode::Restricted,
                verification_enabled: true,
                swarm_depth: 0,
                max_steps_override: None,
                extra_tools: Vec::new(),
                cancel_token: RwLock::new(None),
                approval_gate,
                store,
                turns: Mutex::new(Vec::new()),
                checkpoints: Mutex::new(Vec::new()),
                setup: Mutex::new(None),
                submit_lock: Mutex::new(()),
                verifier: Mutex::new(None),
                approval_events: Mutex::new(approval_events),
                approved_protected_paths: Mutex::new(Vec::new()),
                last_response_id: Mutex::new(None),
                continuation_token: RwLock::new(None),
                continuation_cancel: RwLock::new(None),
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
    pub(crate) fn with_options(
        mut self,
        sandbox_mode: SandboxMode,
        verification_enabled: bool,
        swarm_depth: usize,
    ) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("configure session before sharing it");
        inner.sandbox_mode = sandbox_mode;
        inner.verification_enabled = verification_enabled;
        inner.swarm_depth = swarm_depth;
        self
    }
    pub(crate) fn with_overrides(
        mut self,
        max_steps: Option<usize>,
        extra_tools: Vec<Arc<dyn Tool>>,
    ) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("configure session before sharing it");
        inner.max_steps_override = max_steps;
        inner.extra_tools = extra_tools;
        self
    }
    pub(crate) fn with_research(mut self, enabled: bool) -> Self {
        Arc::get_mut(&mut self.inner).expect("configure before sharing").research_mode = enabled;
        self
    }
    pub(crate) fn with_execution(mut self, descriptor:crate::execution::SessionExecutionDescriptor, control:Arc<dyn crate::execution::SessionExecutionControl>)->Self {
        let inner=Arc::get_mut(&mut self.inner).expect("configure before sharing");
        inner.execution=Some(control);
        *inner.execution_descriptor.write().expect("execution descriptor lock")=Some(descriptor);
        self
    }
    pub async fn load_turns(&self) -> Result<(), AthenaError> {
        let mut turns = self.inner.store.turns(&self.inner.id).await?;
        reconcile_incomplete_calls(&self.inner, &mut turns).await?;
        *self.inner.turns.lock().await = turns;
        *self.inner.checkpoints.lock().await =
            self.inner.store.checkpoint_events(&self.inner.id).await?;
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
    fn is_research(&self) -> bool { self.inner.research_mode }
    fn workspace(&self) -> Option<PathBuf> { Some(self.inner.cwd.clone()) }
    fn execution_backend(&self)->athena_contract::ExecutionBackendInfo {
        match self.inner.execution_descriptor.read().expect("execution descriptor lock").as_ref() {
            Some(d)=>athena_contract::ExecutionBackendInfo{kind:athena_contract::ExecutionBackendKind::Isolated,backend_id:Some(d.backend_id.clone()),generation:Some(d.generation)},
            None=>Default::default(),
        }
    }
    async fn execution_recovery(&self)->Result<athena_contract::ExecutionRecoveryReport,AthenaError>{
        let _guard=self.inner.submit_lock.try_lock().map_err(|_|crate::execution::unavailable("session is active"))?;
        let control=self.inner.execution.as_ref().ok_or_else(||crate::execution::unavailable("Host has no isolated control"))?;
        refresh_execution(&self.inner,control.current().await?).await
    }
    async fn stop_execution(&self)->Result<athena_contract::ExecutionRecoveryReport,AthenaError>{
        let control=self.inner.execution.as_ref().ok_or_else(||crate::execution::unavailable("Host has no isolated control"))?;
        refresh_execution(&self.inner,control.stop().await?).await
    }
    async fn snapshot_execution(&self,label:&str)->Result<String,AthenaError>{
        let _guard=self.inner.submit_lock.try_lock().map_err(|_|crate::execution::unavailable("session is active"))?;
        check_continuation_claim(&self.inner).await?;
        self.inner.execution.as_ref().ok_or_else(||crate::execution::unavailable("Host has no isolated control"))?.snapshot(label).await
    }
    async fn restore_execution(&self,snapshot_id:&str)->Result<athena_contract::ExecutionRecoveryReport,AthenaError>{
        let _guard=self.inner.submit_lock.try_lock().map_err(|_|crate::execution::unavailable("session is active"))?;
        check_execution_identity(&self.inner,false).await?;
        let control=self.inner.execution.as_ref().ok_or_else(||crate::execution::unavailable("Host has no isolated control"))?;
        refresh_execution(&self.inner,control.restore(snapshot_id).await?).await
    }
    async fn current_clarification(&self)->Result<Option<ClarificationQuestion>,AthenaError>{
        crate::clarification::current(&self.inner.store,&self.inner.id).await
    }
    async fn answer_clarification(&self,id:&str,answer:ClarificationAnswer)->Result<ClarificationResolution,AthenaError>{
        crate::clarification::answer(&self.inner.store,&self.inner.id,id,answer).await
    }
    async fn cancel_clarification(&self,id:&str)->Result<ClarificationResolution,AthenaError>{
        crate::clarification::cancel(&self.inner.store,&self.inner.id,id).await
    }
    async fn continue_clarification(&self,id:&str)->Result<EventStream,AthenaError>{
        if let Some(question)=crate::clarification::current(&self.inner.store,&self.inner.id).await? {
            if question.question_id==id&&question.continuation_status==athena_contract::ClarificationContinuationStatus::Consumed {
                let event=HarnessEvent::Notice{session_id:self.inner.id.clone(),message:serde_json::to_string(&ClarificationNotice::new(question))?,timestamp:Utc::now()};
                return Ok(Box::pin(stream::once(async move{Ok(event)})));
            }
        }
        let record=crate::clarification::claim(&self.inner.store,&self.inner.id,id).await?;
        let token=record.token.clone().ok_or_else(||AthenaError::Config(record.question.reason.clone().unwrap_or_else(||"clarification needs reconciliation".into())))?;
        let prepared=async {
        let mut saved:SavedDrive=serde_json::from_value(record.snapshot)?;
        validate_saved_execution(&self.inner,&saved).await?;
        let answer=record.question.answer.clone().ok_or_else(||AthenaError::Config("clarification has no accepted answer".into()))?;
        let call=saved.calls.iter().find(|c|c.id==record.question.call_id).cloned().ok_or_else(||AthenaError::Storage("clarification call missing from persisted batch".into()))?;
        let out=ToolOutput{output:serde_json::to_string(&serde_json::json!({"question_id":id,"answer":answer,"permission_granted":false}))?,is_error:false,metadata:Default::default()};
        // This is a control result, not an executed tool or approval resolution.
        self.inner.store.completion_fenced(crate::store::CallJournalCompletion{session_id:self.inner.id.clone(),turn_id:call.assistant_turn_id.clone(),call_id:call.id.clone(),output:out.clone(),execution_status:Some("clarification_answer".into())},token.clone()).await?;
        saved.outcomes.push((call,out));
        Ok::<_,AthenaError>(saved)
        }.await;
        let saved=match prepared{Ok(saved)=>saved,Err(error)=>{crate::clarification::release(&self.inner.store,&self.inner.id,&token,false).await?;return Err(error);}};
        let (tx,rx)=mpsc::channel(32);
        let emitter=EventEmitter{tx,store:self.inner.store.clone()};let inner=self.inner.clone();
        let cancel=CancellationToken::new();
        *inner.continuation_cancel.write().expect("continuation cancel lock")=Some(cancel.clone());
        tokio::spawn(async move {
            if let Err(error)=drive_prompt(inner,saved.prompt.clone(),saved.phase,emitter.clone(),Some((saved,token,cancel))).await {let _=emitter.tx.send(Err(error)).await;}
        });
        Ok(Box::pin(stream::unfold(rx, |mut rx| async move {rx.recv().await.map(|item|(item,rx))})))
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
            if let Err(e) = drive_prompt(inner, prompt, phase, emitter.clone(),None).await {
                let _ = notice(&id, format!("Session failed: {e}"), &emitter).await;
                let _ = emitter.tx.send(Err(e)).await;
            }
        });
        Ok(Box::pin(stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        if self.inner.research_mode { return Err(AthenaError::Config("workspace restore is unavailable in research mode".into())); }
        // An active prompt turn mutates the persisted chain and the in-memory
        // turns under `submit_lock`; refuse to interleave rather than corrupt
        // them mid-drive.
        let _submit = self
            .inner
            .submit_lock
            .try_lock()
            .map_err(|_| AthenaError::Storage("cannot undo while a prompt turn is active".into()))?;
        let turns = self.inner.turns.lock().await.clone();
        let prompt_id = turns
            .iter()
            .rev()
            .find(|t| t.role == TurnRole::User)
            .map(|t| t.id.clone());
        let Some(prompt_id) = prompt_id else {
            return Err(AthenaError::Storage("there is no turn to undo".into()));
        };
        let checkpoints = self.inner.checkpoints.lock().await.clone();
        let sha = checkpoints
            .into_iter()
            .find(|(turn_id, _)| turn_id == &prompt_id)
            .map(|(_, sha)| sha)
            .unwrap_or_default();
        // Restore workspace files before rewinding the persisted head so a
        // failed snapshot restore never leaves the store pointing at files
        // that were never rolled back.
        if !sha.is_empty() {
            if let Some(control)=&self.inner.execution {
                refresh_execution(&self.inner,control.restore(&sha).await?).await?;
            } else {
            self.inner
                .toolset
                .restore_snapshot(&self.inner.cwd, &sha)
                .await?;
            }
        }
        let parent = self.inner.store.undo_prompt_turn(&self.inner.id).await?;
        self.inner
            .checkpoints
            .lock()
            .await
            .retain(|(turn_id, _)| turn_id != &prompt_id);
        let mut turns = self.inner.turns.lock().await;
        if let Some(parent) = parent {
            if let Some(pos) = turns.iter().position(|t| t.id == parent) {
                turns.truncate(pos + 1);
            } else {
                *turns = self.inner.store.turns(&self.inner.id).await?;
            }
        } else {
            turns.clear();
        }
        *self.inner.last_response_id.lock().await = None;
        Ok(sha)
    }
    async fn fork_session(&self, from_turn_id: &str) -> Result<String, AthenaError> {
        if self.inner.execution.is_some() { return Err(crate::execution::unavailable("forking an isolated session is unavailable; create a new explicit isolated session")); }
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
        if self.inner.research_mode || self.inner.execution.is_some() { crate::research::validate_target(&target)?; }
        // The drive reads the target and previous-response id every step, so a
        // mid-drive swap would interleave; wait for any active prompt to settle.
        let _submit = self.inner.submit_lock.lock().await;
        let mut policy = self.inner.store.session_policy(&self.inner.id).await?;
        policy.target = Some(target.clone());
        self.inner
            .store
            .set_session_policy(&self.inner.id, policy)
            .await?;
        *self.inner.target.write().expect("target lock poisoned") = target;
        *self.inner.last_response_id.lock().await = None;
        Ok(())
    }
    async fn cancel(&self) -> Result<(), AthenaError> {
        if let Some(token)=self.inner.continuation_cancel.read().expect("continuation cancel lock").as_ref(){token.cancel();}
        if let Some(token) = self
            .inner
            .cancel_token
            .read()
            .expect("cancel token lock poisoned")
            .as_ref()
        {
            token.cancel();
        }
        // The active drive owns approval cleanup under submit_lock. Doing it
        // here after awaiting could cancel approvals belonging to the next drive.
        if let Some(control)=&self.inner.execution { refresh_execution(&self.inner,control.stop().await?).await?; }
        Ok(())
    }
}

struct ActiveSubmission<'a> {
    token: &'a RwLock<Option<CancellationToken>>,
}
impl Drop for ActiveSubmission<'_> {
    fn drop(&mut self) {
        self.token
            .write()
            .expect("cancel token lock poisoned")
            .take();
    }
}

async fn drive_prompt(
    inner: Arc<SessionInner>,
    prompt: String,
    phase: TaskPhase,
    tx: EventEmitter,
    continuation:Option<(SavedDrive,String,CancellationToken)>,
) -> Result<(), AthenaError> {
    let (saved,claim,token)=match continuation {Some((s,t,c))=>(Some(s),Some(t),c),None=>(None,None,CancellationToken::new())};
    let lock = inner.submit_lock.lock();
    tokio::pin!(lock);
    let _guard = tokio::select! {
        biased;
        _ = tx.tx.closed() => {
            if let Some(token)=&claim {crate::clarification::release(&inner.store,&inner.id,token,false).await?;}
            if claim.is_some(){*inner.continuation_cancel.write().expect("continuation cancel lock")=None;}
            return Ok(());
        },
        _ = token.cancelled(), if claim.is_some() => {
            crate::clarification::release(&inner.store,&inner.id,claim.as_deref().expect("claim"),false).await?;
            *inner.continuation_cancel.write().expect("continuation cancel lock")=None;
            return Err(AthenaError::Cancelled);
        },
        guard = &mut lock => guard,
    };
    *inner
        .cancel_token
        .write()
        .expect("cancel token lock poisoned") = Some(token.clone());
    // Declared after the submit guard, so ownership clears before that lock is
    // released, including early returns and unwinding.
    let _active = ActiveSubmission {
        token: &inner.cancel_token,
    };
    *inner.continuation_token.write().expect("claim lock")=claim.clone();
    let mut orphan_calls = Vec::new();
    let outcome = {
        let operation =
            drive_prompt_locked(inner.clone(), prompt, phase, tx.clone(), &mut orphan_calls,saved);
        tokio::pin!(operation);
        tokio::select! {
            result = &mut operation => Some(result),
            _ = tx.tx.closed() => None,
            _ = token.cancelled() => Some(Err(AthenaError::Cancelled)),
        }
    };
    // Recovery/control errors must never strand a completed worker's durable
    // continuation claim. Record cleanup failures, release ownership, then
    // return the control failure after the question has become retryable (or
    // explicitly requires reconciliation for a dispatched operation).
    let mut cleanup_error=cancel_pending_approvals(&inner).await.err();
    if outcome.as_ref().is_none_or(|result|result.is_err()) {
        if let Some(control)=&inner.execution {
            let recovery=match control.stop().await {
                Ok(state)=>refresh_execution(&inner,state).await.map(|_|()),
                Err(error)=>Err(error),
            };
            if let Err(error)=recovery {if cleanup_error.is_none(){cleanup_error=Some(error);}}
        }
    }
    let was_continuation=claim.is_some();
    if let Some(token)=claim {
        let released=crate::clarification::release(&inner.store,&inner.id,&token,outcome.as_ref().is_some_and(|r|r.is_ok())).await;
        *inner.continuation_token.write().expect("claim lock")=None;
        *inner.continuation_cancel.write().expect("continuation cancel lock")=None;
        released?;
        if let Some(q)=crate::clarification::current(&inner.store,&inner.id).await?{clarification_notice(&inner,&tx,q).await?;}
    }
    if let Some(error)=cleanup_error {return Err(error);}
    if outcome.is_none() {
        if !was_continuation {repair_orphans(&inner, &orphan_calls, "event stream closed").await?;}
        publish_verification_report(&inner, &tx).await?;
        return Ok(());
    }
    let result = outcome.expect("checked above");
    if let Err(error) = &result {
        // A continuation is reconciled through its durable question and
        // receipts. An invalidated worker must never append orphan results
        // after losing its branch/claim fence.
        if !was_continuation {
        repair_orphans(&inner, &orphan_calls, &error.to_string()).await?;
        }
    }
    publish_verification_report(&inner, &tx).await?;
    result
}

async fn clarification_notice(inner:&SessionInner,tx:&EventEmitter,question:ClarificationQuestion)->Result<(),AthenaError>{
    notice(&inner.id,serde_json::to_string(&ClarificationNotice::new(question))?,tx).await
}
async fn check_continuation_claim(inner:&SessionInner)->Result<(),AthenaError>{
    check_execution_identity(inner,true).await?;
    let token=inner.continuation_token.read().expect("claim lock").clone();
    if let Some(token)=token {crate::clarification::assert_claim(&inner.store,&inner.id,&token).await?;}
    Ok(())
}
async fn check_execution_identity(inner:&SessionInner,ready:bool)->Result<(),AthenaError>{
    if let Some(control)=&inner.execution {
        let expected=inner.execution_descriptor.read().expect("execution descriptor lock").clone().ok_or_else(||crate::execution::unavailable("missing isolated identity"))?;
        let stored=inner.store.session_policy(&inner.id).await?.execution;
        if stored.as_ref()!=Some(&expected) {return Err(crate::execution::unavailable("stale persisted guest generation"));}
        let state=control.current().await?;
        crate::execution::validate_state(&expected,&state)?;
        if ready {crate::execution::require_ready(&state)?;}
        if state.descriptor!=expected {return Err(crate::execution::unavailable("guest filesystem generation changed; reconnect before continuing"));}
    }
    Ok(())
}
async fn refresh_execution(inner:&SessionInner,state:crate::execution::SessionExecutionState)->Result<athena_contract::ExecutionRecoveryReport,AthenaError>{
    let expected=inner.execution_descriptor.read().expect("execution descriptor lock").clone().ok_or_else(||crate::execution::unavailable("missing isolated identity"))?;
    crate::execution::validate_state(&expected,&state)?;
    crate::execution::persist_state(&inner.store,&expected,&state.descriptor).await?;
    *inner.execution_descriptor.write().expect("execution descriptor lock")=Some(state.descriptor);
    Ok(state.recovery)
}
async fn validate_saved_execution(inner:&SessionInner,saved:&SavedDrive)->Result<(),AthenaError>{
    let current=inner.execution_descriptor.read().expect("execution descriptor lock").clone();
    if saved.execution!=current {return Err(crate::execution::unavailable("paused work belongs to a different guest identity or generation"));}
    check_continuation_claim(inner).await
}

async fn publish_verification_report(inner: &SessionInner, tx: &EventEmitter) -> Result<(), AthenaError> {
    if inner.execution.is_some() { return Ok(()); }
    let turns = inner.store.turns(&inner.id).await?;
    // Setup may fail before the submitted task is recorded. Do not attach a
    // verification report to an empty trajectory in that case.
    if !turns.iter().any(|turn| turn.role == TurnRole::User) {
        return Ok(());
    }
    let events = inner.store.export_jsonl(&inner.id).await?.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|envelope| serde_json::from_value::<HarnessEvent>(envelope["event"].clone()).ok())
        .collect::<Vec<_>>();
    let integrity = crate::project_checks::integrity_result(&turns, &events);
    let instructions = inner.setup.lock().await.as_ref()
        .map(|setup| setup.bundle.merged_rules_markdown.clone()).unwrap_or_default();
    let report = crate::project_checks::collect(&inner.store, &inner.id, &inner.cwd,
        &turns, &instructions, integrity).await?;
    let mut report_json = serde_json::to_value(&report)?;
    if turns.last().is_some_and(|turn| turn.role == TurnRole::User) {
        // Keep the exact submission-time requirements, including Baseline:
        // provenance, for cold exports. Additive JSON leaves v1 readers intact.
        report_json["project_instructions"] = Value::String(instructions);
    }
    let event = HarnessEvent::Notice { session_id: inner.id.clone(),
        message: serde_json::to_string(&report_json)?, timestamp: Utc::now() };
    // Historical evidence remains durable even when the subscriber disconnected.
    inner.store.append_event(event.clone()).await?;
    if !tx.tx.is_closed() {
        let _ = tx.tx.send(Ok(event)).await;
    }
    Ok(())
}

async fn cancel_pending_approvals(inner: &SessionInner) -> Result<(), AthenaError> {
    inner.approval_gate.cancel_pending().await;
    let mut events = inner.approval_events.lock().await;
    while let Ok(event) = events.try_recv() {
        inner.store.append_event(event).await?;
    }
    Ok(())
}

async fn repair_orphans(
    inner: &SessionInner,
    calls: &[PendingCall],
    _reason: &str,
) -> Result<(), AthenaError> {
    if calls.is_empty() {
        return Ok(());
    }
    // Reconcile against the persisted active branch. A checkpoint rewind may
    // have abandoned the calls while execution was in flight.
    let mut active = inner.store.turns(&inner.id).await?;
    reconcile_incomplete_calls(inner, &mut active).await?;
    *inner.turns.lock().await = active;
    Ok(())
}

/// Restore the unfinished assistant call set at the active branch head. A
/// completed receipt becomes its original result; dispatched calls without a
/// receipt are surfaced as ambiguous and are never re-executed on resume.
async fn reconcile_incomplete_calls(
    inner: &SessionInner,
    turns: &mut Vec<athena_contract::ConversationTurn>,
) -> Result<(), AthenaError> {
    let Some((assistant_index, assistant)) = turns
        .iter()
        .enumerate()
        .rev()
        .find(|(_, turn)| {
            turn.role == TurnRole::Assistant
                && turn.blocks.iter().any(|block| matches!(block, ContentBlock::ToolUse { .. }))
        })
    else {
        return Ok(());
    };
    if crate::clarification::protected_turn(&inner.store,&inner.id).await?.as_deref()==Some(assistant.id.as_str()){return Ok(());}
    let seen = turns[assistant_index + 1..]
        .iter()
        .flat_map(|turn| &turn.blocks)
        .filter_map(|block| match block {
            ContentBlock::ToolResult { tool_call_id, .. } => Some(tool_call_id.as_str()),
            _ => None,
        })
        .collect::<std::collections::HashSet<_>>();
    let entries = inner.store.journal_for_turn(&inner.id, &assistant.id).await?;
    let mut missing = Vec::new();
    for block in &assistant.blocks {
        let ContentBlock::ToolUse { id, name, .. } = block else { continue };
        if seen.contains(id.as_str()) {
            continue;
        }
        let entry = entries.iter().find(|entry| entry.call_id == *id);
        let result = match entry {
            Some(entry) if entry.state == "completed" => {
                let output = entry.output.as_ref().ok_or_else(|| {
                    AthenaError::Storage(format!("completed journal call {} has no output", id))
                })?;
                ContentBlock::ToolResult {
                    tool_call_id: id.clone(),
                    tool_name: name.clone(),
                    content: output.output.clone(),
                    is_error: output.is_error,
                    cache_control: None,
                }
            }
            Some(entry) if entry.state == "dispatched" => ContentBlock::ToolResult {
                tool_call_id: id.clone(),
                tool_name: name.clone(),
                content: "ambiguous dispatch; reconcile external effects before retrying this operation".into(),
                is_error: true,
                cache_control: None,
            },
            Some(_) => ContentBlock::ToolResult {
                tool_call_id: id.clone(),
                tool_name: name.clone(),
                content: "interrupted before dispatch; operation was not replayed".into(),
                is_error: true,
                cache_control: None,
            },
            None => ContentBlock::ToolResult {
                tool_call_id: id.clone(),
                tool_name: name.clone(),
                content: "legacy call has no execution receipt; outcome is unknown and was not replayed".into(),
                is_error: true,
                cache_control: None,
            },
        };
        missing.push(result);
    }
    if !missing.is_empty() {
        let recovered = turn(TurnRole::Tool, turns.last().map(|turn| turn.id.clone()), missing);
        // Deterministic ID makes recovery idempotent across concurrent cold resumes.
        let mut recovered = recovered;
        recovered.id = format!("recovery:{}", assistant.id);
        let head = turns.last().expect("assistant has an active head").id.clone();
        *turns = inner.store.recover_turn(&inner.id, &head, recovered).await?;
    }
    Ok(())
}

async fn drive_prompt_locked(
    inner: Arc<SessionInner>,
    prompt: String,
    phase: TaskPhase,
    tx: EventEmitter,
    orphan_calls: &mut Vec<PendingCall>,
    saved:Option<SavedDrive>,
) -> Result<(), AthenaError> {
    // The persisted active chain is authoritative: another client (or a
    // checkpoint restore) may have rewound it since this session's memory was
    // last touched.
    check_continuation_claim(&inner).await?;
    let fresh = inner.store.turns(&inner.id).await?;
    *inner.turns.lock().await = fresh;
    *inner.checkpoints.lock().await = inner.store.checkpoint_events(&inner.id).await?;
    let (setup,prompt_turn_id,mut retry,mut failures,mut stop_continuations,max_steps,start_step,mut resumed_batch)=if let Some(saved)=saved {
        validate_saved_execution(&inner,&saved).await?;
        let setup=SessionSetup{bundle:saved.bundle.clone(),repo_map:saved.repo_map.clone(),mcp_tools:Vec::new()};
        *inner.setup.lock().await=Some(setup.clone());
        *inner.verifier.lock().await=saved.verifier.clone();
        *inner.approved_protected_paths.lock().await=saved.approved_paths.clone();
        *inner.target.write().expect("target lock")=saved.target.clone();
        (setup,saved.prompt_turn_id.clone(),saved.retry,saved.failures.clone(),saved.stop_continuations,saved.max_steps,saved.step,Some(saved))
    } else {
        if crate::clarification::protected_turn(&inner.store,&inner.id).await?.is_some(){return Err(AthenaError::Config("an outstanding clarification must be answered or cancelled before submitting a new prompt".into()));}
    let setup = ensure_setup(&inner, &prompt, &tx).await?;
    if inner.verification_enabled
        && !inner.read_only
        && matches!(
            phase,
            TaskPhase::Implement | TaskPhase::InteractiveEdit | TaskPhase::Verify
        )
        && inner.verifier.lock().await.is_none()
    {
        let root = inner.cwd.clone();
        let verifier = tokio::task::spawn_blocking(move || ProtectedFileVerifier::snapshot(root))
            .await
            .map_err(|error| AthenaError::Tool {
                tool: "verifier".into(),
                message: error.to_string(),
            })??;
        *inner.verifier.lock().await = Some(verifier);
    }
    let parent = inner.turns.lock().await.last().map(|t| t.id.clone());
    let user_turn = turn(TurnRole::User, parent, vec![text(prompt.clone())]);
    let prompt_turn_id = user_turn.id.clone();
    push_turn(&inner, user_turn, &tx).await?;
    // Persist requested check identities before any provider/tool interruption.
    publish_verification_report(&inner, &tx).await?;
    let retry = 0u32;
    let failures: HashMap<String, (String, String, usize)> = HashMap::new();
    let stop_continuations = 0;
    let max_steps = inner
        .max_steps_override
        .unwrap_or_else(|| crate::swarm::step_budget(phase))
        .max(1);
        (setup,prompt_turn_id,retry,failures,stop_continuations,max_steps,0,None)
    };
    for step in start_step..max_steps {
        check_continuation_claim(&inner).await?;
        // A tool (checkpoint_restore) or an outside client may rewind the
        // persisted chain mid-drive; re-sync before parenting the next step.
        let fresh = inner.store.turns(&inner.id).await?;
        {
            let mut turns = inner.turns.lock().await;
            let diverged = turns.last().map(|t| t.id.clone()) != fresh.last().map(|t| t.id.clone());
            *turns = fresh;
            if diverged {
                *inner.last_response_id.lock().await = None;
            }
        }
        *inner.checkpoints.lock().await = inner.store.checkpoint_events(&inner.id).await?;
        inner.context.check_budget(&inner.id)?;
        let base = inner.target.read().expect("target lock poisoned").clone();
        let turns = inner.turns.lock().await.clone();
        let pressure = inner
            .context
            .estimate_token_pressure(&turns, base.max_context_tokens);
        let gear = inner.context.select_gear(&base, phase, pressure, retry);
        let tools = tools_map(&inner, &setup, gear.preferred_edit_strategy);
        let batch=resumed_batch.take();
        let calls = if let Some(batch)=&batch { batch.calls.clone() } else {
        let mut schemas: Vec<_> = tools.values().map(|t| t.schema()).collect();
        schemas.sort_by(|a, b| a.name.cmp(&b.name));
        let previous_response_id = inner.last_response_id.lock().await.clone();
        let mut request = inner.context.assemble_request(
            &inner.id,
            &gear,
            &setup.bundle.merged_rules_markdown,
            &setup.repo_map,
            schemas,
            turns,
            previous_response_id,
        );
        // Function-only transport safety also applies to writable guest tools.
        request.research_mode = inner.research_mode || inner.execution.is_some();
        if request.research_mode { crate::research::validate_target(&request.target)?; }
        let pre_inv_common =
            hook_common(&inner, &gear.model_id, Some(prompt.clone()), "PreInvocation");
        let inv_meta = serde_json::json!({
            "model": gear.model_id,
            "provider": gear.provider_id,
            "turnCount": request.turns.len(),
            "toolCount": request.tools.len(),
        });
        check_continuation_claim(&inner).await?;
        for injected in inner
            .hooks
            .on_pre_invocation(&pre_inv_common, inv_meta.clone(), step)
            .await?
        {
            notice(&inner.id, injected, &tx).await?;
        }
        check_continuation_claim(&inner).await?;
        let mut deltas = inner.provider.stream(request).await?;
        let mut calls = Vec::new();
        let mut blocks = Vec::new();
        let mut response_text = String::new();
        let mut thinking_text = String::new();
        let mut thinking_signature: Option<String> = None;
        let mut thinking_sealed = false;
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
                StreamDelta::TextDelta { delta } => {
                    flush_thinking(
                        &mut blocks,
                        &mut thinking_text,
                        &mut thinking_signature,
                        &mut thinking_sealed,
                    );
                    response_text.push_str(&delta);
                }
                StreamDelta::ThinkingDelta { delta, signature } => {
                    // Anthropic seals each thinking block at `content_block_stop`
                    // with an empty-text delta carrying that block's signature.
                    // Flush before starting the next block so adjacent signed
                    // Anthropic thinking blocks are never merged together.
                    if (thinking_sealed && (!delta.is_empty() || signature.is_some()))
                        || (thinking_signature.is_some()
                            && signature.is_none()
                            && !delta.is_empty())
                    {
                        flush_thinking(
                            &mut blocks,
                            &mut thinking_text,
                            &mut thinking_signature,
                            &mut thinking_sealed,
                        );
                    }
                    let had_text = !thinking_text.is_empty();
                    thinking_text.push_str(&delta);
                    if let Some(signature) = signature {
                        thinking_signature
                            .get_or_insert_with(String::new)
                            .push_str(&signature);
                        if delta.is_empty() && had_text {
                            thinking_sealed = true;
                        }
                    }
                }
                StreamDelta::EncryptedReasoning { encrypted_content } => {
                    flush_thinking(
                        &mut blocks,
                        &mut thinking_text,
                        &mut thinking_signature,
                        &mut thinking_sealed,
                    );
                    blocks.push(ContentBlock::EncryptedReasoning { encrypted_content })
                }
                StreamDelta::ToolCall { id, name, args } => {
                    flush_thinking(
                        &mut blocks,
                        &mut thinking_text,
                        &mut thinking_signature,
                        &mut thinking_sealed,
                    );
                    calls.push(PendingCall { id, name, args, assistant_turn_id: String::new() })
                }
                StreamDelta::ResponseMeta { response_id, .. } => {
                    flush_thinking(
                        &mut blocks,
                        &mut thinking_text,
                        &mut thinking_signature,
                        &mut thinking_sealed,
                    );
                    if response_id.is_some() {
                        *inner.last_response_id.lock().await = response_id;
                    }
                }
                StreamDelta::Usage { .. } => {
                    flush_thinking(
                        &mut blocks,
                        &mut thinking_text,
                        &mut thinking_signature,
                        &mut thinking_sealed,
                    );
                }
            }
        }
        flush_thinking(
            &mut blocks,
            &mut thinking_text,
            &mut thinking_signature,
            &mut thinking_sealed,
        );
        let post_inv_common = hook_common(
            &inner,
            &gear.model_id,
            Some(prompt.clone()),
            "PostInvocation",
        );
        check_continuation_claim(&inner).await?;
        inner
            .hooks
            .on_post_invocation(
                &post_inv_common,
                serde_json::json!({
                    "model": gear.model_id,
                    "toolCallCount": calls.len(),
                    "textBytes": response_text.len(),
                }),
                step,
            )
            .await?;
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
        let assistant_turn = turn(TurnRole::Assistant, parent, blocks);
        let assistant_turn_id = assistant_turn.id.clone();
        for call in &mut calls {
            call.assistant_turn_id = assistant_turn_id.clone();
            inner.store.journal_intent(crate::store::CallJournalIntent {
                session_id: inner.id.clone(),
                turn_id: assistant_turn_id.clone(),
                call_id: call.id.clone(),
                tool_name: call.name.clone(),
                requested_args: call.args.clone(),
            }).await?;
        }
        *orphan_calls = calls.clone();
        push_turn(&inner, assistant_turn, &tx).await?;
        if calls.is_empty() {
            if let Some(verifier) = inner.verifier.lock().await.clone() {
                let mut approved = inner.approved_protected_paths.lock().await;
                let root = inner.cwd.clone();
                let approved_paths = approved.clone();
                let verifier_for_scan = verifier.clone();
                let changed = tokio::task::spawn_blocking(move || {
                    verifier_for_scan.differences(root, &approved_paths)
                })
                .await
                .map_err(|error| AthenaError::Tool {
                    tool: "verifier".into(),
                    message: error.to_string(),
                })??;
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
                let root = inner.cwd.clone();
                let approved_paths = approved.clone();
                let verification =
                    tokio::task::spawn_blocking(move || verifier.verify(root, &approved_paths))
                        .await
                        .map_err(|error| AthenaError::Tool {
                            tool: "verifier".into(),
                            message: error.to_string(),
                        })?;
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
            check_continuation_claim(&inner).await?;
            let stop = inner
                .hooks
                .on_stop(
                    &common,
                    step + 1,
                    "NO_TOOL_CALL",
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
            if let Some(memory) = inner.memory.clone() {
                if !inner.read_only {
                    let turns_snapshot = inner.turns.lock().await.clone();
                    let cwd = inner.cwd.clone();
                    let session_id = inner.id.clone();
                    // Snapshot receipts while this submission still owns the
                    // session lock, alongside its turns and active branch.
                    let evidence = match inner.store.completed_call_evidence(&session_id).await {
                        Ok(records) => records.into_iter().map(|record| {
                            athena_contract::CompletedToolExecution::new(
                                record.session_id, record.assistant_turn_id, record.call_id,
                                record.tool_name, record.effective_args, record.output,
                            )
                        }).collect::<Vec<_>>(),
                        Err(error) => {
                            tracing::debug!(error = %error, "post-turn execution evidence unavailable");
                            Vec::new()
                        }
                    };
                    tokio::spawn(async move {
                        if let Err(error) = memory
                            .curate_from_execution_evidence(Some(&cwd), &session_id, &turns_snapshot, &evidence)
                            .await
                        {
                            tracing::debug!(error = %error, "post-turn memory curation skipped");
                        }
                    });
                }
            }
            notice(&inner.id, "Session completed.".into(), &tx).await?;
            return Ok(());
        }
        calls
        };
        let pre_common = hook_common(&inner, &gear.model_id, Some(prompt.clone()), "PreToolUse");
        let post_common = hook_common(&inner, &gear.model_id, Some(prompt.clone()), "PostToolUse");
        let mut outcomes = batch.as_ref().map(|b|b.outcomes.clone()).unwrap_or_default();
        let mut next = batch.as_ref().map_or(0,|b|b.next);
        let mut checkpoint_created = batch.as_ref().is_some_and(|b|b.checkpoint_created)
            || (batch.is_some() && inner.checkpoints.lock().await.iter().any(|(id,_)|id==&prompt_turn_id));
        *orphan_calls=calls.clone();
        while next < calls.len() {
            let claim=inner.continuation_token.read().expect("claim lock").clone();
            if let Some(token)=&claim {crate::clarification::assert_claim(&inner.store,&inner.id,token).await?;}
            let call=&calls[next];
            if call.name==crate::clarification::TOOL {
                let question=crate::clarification::question(&inner.id,&call.assistant_turn_id,&call.id,&call.args,calls[next+1..].iter().map(|c|c.id.clone()).collect())?;
                let target=inner.target.read().expect("target lock").clone();
                let execution=inner.execution_descriptor.read().expect("execution descriptor lock").clone();
                let snapshot=SavedDrive{execution,prompt:prompt.clone(),phase,prompt_turn_id:prompt_turn_id.clone(),step,max_steps,retry,failures:failures.clone(),stop_continuations,
                    bundle:setup.bundle.clone(),repo_map:setup.repo_map.clone(),target,
                    verifier:inner.verifier.lock().await.clone(),approved_paths:inner.approved_protected_paths.lock().await.clone(),
                    calls:calls.clone(),next:next+1,outcomes,checkpoint_created};
                let old_token=inner.continuation_token.read().expect("claim lock").clone();
                crate::clarification::create(&inner.store,question.clone(),serde_json::to_value(snapshot)?,old_token).await?;
                // The durable exact-batch barrier exists before the event becomes visible.
                *inner.continuation_token.write().expect("claim lock")=None;
                clarification_notice(&inner,&tx,question).await?;
                orphan_calls.clear();
                return Ok(());
            }
            // Reuse a durable completion after a crash; no execute, hooks,
            // diagnostics, or checkpoint can be replayed for this call.
            if batch.is_some() {
                if let Some(entry)=inner.store.journal_for_turn(&inner.id,&call.assistant_turn_id).await?.into_iter().find(|e|e.call_id==call.id) {
                    if entry.state=="completed" {
                        outcomes.push((call.clone(),entry.output.ok_or_else(||AthenaError::Storage("completed continuation call lacks output".into()))?));next+=1;continue;
                    }
                    if entry.state=="dispatched" {return Err(AthenaError::Config("ambiguous continuation dispatch requires reconciliation".into()));}
                }
            }
            // Preserve the model's operation order. Only a consecutive run of
            // independently declared reads can overlap; ordered calls fence
            // reads on both sides, including calls that mutate session state.
            let read_count=calls[next..].iter().take_while(|call| {
                if call.name==crate::clarification::TOOL {return false;}
                let tool=tools.get(&call.name).cloned();
                independent_read(&PreparedCall{call:(*call).clone(),schema:tool.as_ref().map(|t|t.schema()),tool,args:call.args.clone(),denied:None})
            }).count();
            // Recovered calls are inspected individually to preserve exactly-once receipts.
            let end=next+if batch.is_some(){1}else{read_count.max(1)};
            let prepared=prepare(&inner,&pre_common,&calls[next..end],&tools,step,&tx).await?;
            let group=&prepared[..];
            // Guest filesystem snapshots are explicit controls: background
            // process observation/stop must remain usable while tasks run.
            // The backend itself requires a quiescent guest for snapshots.
            if inner.execution.is_none() && !checkpoint_created
                && group.iter().any(|p| {
                    p.denied.is_none()
                        && p.tool.is_some()
                        && !p.schema.as_ref().is_some_and(|schema| schema.read_only)
                })
            {
                check_continuation_claim(&inner).await?;
                let label=format!("before-turn-{}", Uuid::new_v4());
                let sha = inner
                    .toolset
                    .snapshot_workspace(&inner.cwd, &label)
                    .await?;
                inner
                    .checkpoints
                    .lock()
                    .await
                    .push((prompt_turn_id.clone(), sha.clone()));
                emit(
                    &tx,
                    HarnessEvent::CheckpointCreated {
                        session_id: inner.id.clone(),
                        shadow_commit_sha: sha,
                        turn_id: prompt_turn_id.clone(),
                        timestamp: Utc::now(),
                    },
                )
                .await?;
                checkpoint_created = true;
            }
            let outputs = execute_group(&inner, &post_common, group, step, &tx).await?;
            outcomes.extend(group.iter().map(|p|p.call.clone()).zip(outputs));
            next = end;
        }
        // A write tool such as checkpoint_restore may have rewound the
        // persisted chain while executing; re-sync so the tool-result turn
        // parents onto the restored head instead of re-anchoring the old one.
        let fresh = inner.store.turns(&inner.id).await?;
        {
            let mut turns = inner.turns.lock().await;
            let diverged =
                turns.last().map(|t| t.id.clone()) != fresh.last().map(|t| t.id.clone());
            *turns = fresh;
            if diverged {
                *inner.last_response_id.lock().await = None;
            }
        }
        let mut result_blocks = Vec::new();
        let mut breaker_messages = Vec::new();
        for (p, out) in outcomes {
            if out.is_error {
                let ah = digest(&p.args);
                let eh = digest(&Value::String(out.output.clone()));
                let n = failures
                    .get(&p.name)
                    .filter(|(old_args, old_error, _)| old_args == &ah && old_error == &eh)
                    .map_or(1, |(_, _, previous)| previous + 1);
                failures.insert(p.name.clone(), (ah, eh, n));
                let is_edit_tool = matches!(
                    p.name.as_str(),
                    "apply_patch" | "str_replace" | "hashline_edit"
                );
                if n >= 3 && is_edit_tool {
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
                        p.name
                    );
                    notice(&inner.id, msg.clone(), &tx).await?;
                    breaker_messages.push(msg);
                }
            } else {
                failures.remove(&p.name);
            }
            result_blocks.push(ContentBlock::ToolResult {
                tool_call_id: p.id,
                tool_name: p.name,
                content: out.output,
                is_error: out.is_error,
                cache_control: None,
            });
        }
        result_blocks.extend(breaker_messages.into_iter().map(text));
        let parent = inner.turns.lock().await.last().map(|t| t.id.clone());
        push_turn(&inner, turn(TurnRole::Tool, parent, result_blocks), &tx).await?;
        orphan_calls.clear();
    }
    notice(
        &inner.id,
        format!("Stopped after reaching the {max_steps}-step session limit."),
        &tx,
    )
    .await?;
    Err(AthenaError::Tool {
        tool: "session".into(),
        message: format!("reached the {max_steps}-step session limit"),
    })
}

fn flush_thinking(
    blocks: &mut Vec<ContentBlock>,
    text: &mut String,
    signature: &mut Option<String>,
    sealed: &mut bool,
) {
    if !text.is_empty() || signature.is_some() {
        blocks.push(ContentBlock::Thinking {
            text: std::mem::take(text),
            signature: signature.take(),
        });
    }
    *sealed = false;
}

fn tools_map(
    inner: &SessionInner,
    setup: &SessionSetup,
    strategy: EditStrategy,
) -> HashMap<String, Arc<dyn Tool>> {
    let mut out = HashMap::new();
    if inner.execution.is_some() {
        for tool in inner.toolset.tools_for_strategy(strategy) {
            // Factory-installed objects are guest-bound. No host/context/MCP/
            // customization/memory/extra objects can collide with these names.
            if matches!(tool.schema().name.as_str(),"shell"|"shell_output"|"shell_kill") {out.insert(tool.schema().name.clone(),tool);}
        }
        out.insert(crate::clarification::TOOL.into(),Arc::new(crate::clarification::ClarificationTool));
        return out;
    }
    if inner.research_mode {
        let mut tools = inner.toolset.research_tools();
        if let Some(kernel) = &inner.kernel {
            tools.extend(crate::swarm::research_tools(kernel.clone(), inner.store.clone(), inner.swarm_depth));
        }
        for tool in tools { out.entry(tool.schema().name.clone()).or_insert(tool); }
        out.insert(crate::clarification::TOOL.into(),Arc::new(crate::clarification::ClarificationTool));
        return out;
    }
    for tool in inner
        .toolset
        .tools_for_strategy(strategy)
        .into_iter()
        .chain(inner.context.model_context_tools())
        .chain(inner.customizations.skill_tools(&setup.bundle))
        .chain(setup.mcp_tools.iter().cloned())
        .chain(inner.extra_tools.iter().cloned())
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
                .map(|k| {
                    crate::swarm::tools(
                        k.clone(),
                        inner.store.clone(),
                        inner.toolset.clone(),
                        inner.swarm_depth,
                    )
                })
                .unwrap_or_default(),
        )
    {
        if inner.read_only && !tool.schema().read_only {
            continue;
        }
        out.entry(tool.schema().name.clone()).or_insert(tool);
    }
    out.insert(crate::clarification::TOOL.into(),Arc::new(crate::clarification::ClarificationTool));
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
        check_continuation_claim(inner).await?;
        let tool = tools.get(&c.name).cloned();
        let schema = tool.as_ref().map(|t| t.schema());
        let mut args = c.args.clone();
        let hook = inner
            .hooks
            .on_pre_tool_use(common, &c.id, &c.name, &args, step)
            .await?;
        if let (Some(obj), Some(overwrite)) = (args.as_object_mut(), hook.overwrite.clone()) {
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

fn independent_read(p: &PreparedCall) -> bool {
    // The public read_only flag is an explicit declaration for custom tools,
    // but some built-ins use it to mean "does not write workspace files".
    // Their session/context/memory mutations still form ordering barriers.
    p.schema.as_ref().is_some_and(|schema| schema.read_only)
        && !matches!(
            p.call.name.as_str(),
            "request_clarification" | "todo_write"
                | "context_pin"
                | "context_fold"
                | "context_set_budget"
                | "memory_remember"
                | "memory_forget"
                | "memory_curate"
                | "memory_link"
                | "memory_compact"
        )
}

async fn execute_group(
    inner: &SessionInner,
    common: &HookInputCommon,
    group: &[PreparedCall],
    step: usize,
    tx: &EventEmitter,
) -> Result<Vec<ToolOutput>, AthenaError> {
    // A single approval pump owns the receiver for the whole group. It also
    // serves ordered calls whose schema is absent or whose effects are on
    // session state, so neither a nested lock nor a missed event can hang them.
    let execution =
        futures::future::join_all(group.iter().map(|p| execute(inner, common, p, step, tx)));
    tokio::pin!(execution);
    let mut receiver = inner.approval_events.lock().await;
    let outputs = loop {
        tokio::select! {
            outputs = &mut execution => break outputs,
            event = receiver.recv() => {
                if let Some(event) = event { emit(tx, event).await?; }
                else { return Err(AthenaError::Storage("approval event receiver closed".into())); }
            }
        }
    };
    while let Ok(event) = receiver.try_recv() {
        emit(tx, event).await?;
    }
    outputs.into_iter().collect()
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
        let dispatch=crate::store::CallJournalDispatch {
            session_id: inner.id.clone(),
            turn_id: p.call.assistant_turn_id.clone(),
            call_id: p.call.id.clone(),
            effective_args: p.args.clone(),
        };
        let claim=inner.continuation_token.read().expect("claim lock").clone();
        if let Some(token)=claim {inner.store.dispatch_fenced(dispatch,token).await?;} else {inner.store.journal_dispatch(dispatch).await?;}
        let approval_gate: Arc<dyn ApprovalGate> = inner.approval_gate.clone();
        let ctx = ToolExecutionContext {
            session_id: inner.id.clone(),
            cwd: inner.cwd.clone(),
            worktree_path: inner.worktree_path.clone(),
            sandbox_mode: inner.sandbox_mode,
            edit_strategy: inner
                .target
                .read()
                .expect("target lock poisoned")
                .preferred_edit_strategy,
            approval_gate,
        };
        tool.execute(p.args.clone(), &ctx).await
    } else {
        Ok(ToolOutput {
            output: "tool unavailable".into(),
            is_error: true,
            metadata: Default::default(),
        })
    };
    // The execution path, rather than text in the tool result, determines
    // whether an invocation ran. A completed command may still fail.
    let execution_status = if p.tool.is_none() {
        "unavailable"
    } else if p.denied.is_some()
        || matches!(&result, Err(AthenaError::Tool { tool, message }) if tool == "shell" && message == "command denied")
    {
        "blocked"
    } else if result.is_err() {
        "error"
    } else {
        "completed"
    };
    let mut output = match result {
        Ok(o) => o,
        Err(e) => ToolOutput {
            output: e.to_string(),
            is_error: true,
            metadata: Default::default(),
        },
    };
    // Persist the tool's actual result before post-hooks, diagnostics, stream
    // cleanup, or the batched ToolResult turn can fail. A cold resume can
    // therefore recover a completed write without executing it again.
    let completion=crate::store::CallJournalCompletion {
        session_id: inner.id.clone(),
        turn_id: p.call.assistant_turn_id.clone(),
        call_id: p.call.id.clone(),
        output: output.clone(),
        execution_status: Some(execution_status.into()),
    };
    let claim=inner.continuation_token.read().expect("claim lock").clone();
    if let Some(token)=claim {inner.store.completion_fenced(completion,token).await?;}
    else {inner.store.journal_completion(completion).await?;}
    // Preserve structured evidence from the actual completion before hooks
    // or diagnostics can change the user-facing result. Consumers must not
    // infer command success from a model-authored or tool-authored footer.
    let effective_cwd = output.metadata.get("cwd").and_then(Value::as_str)
        .map(str::to_owned).unwrap_or_else(|| inner.cwd.to_string_lossy().into_owned());
    emit(tx, HarnessEvent::Notice {
        session_id: inner.id.clone(),
        message: serde_json::json!({
            "type": "athena.tool_execution_evidence.v1",
            "assistant_turn_id": p.call.assistant_turn_id,
            "call_id": p.call.id,
            "tool_name": p.call.name,
            "args": p.args,
            "cwd": effective_cwd,
            "metadata": output.metadata,
            "is_error": output.is_error,
            "execution_status": execution_status,
        }).to_string(),
        timestamp: Utc::now(),
    }).await?;
    let post_hook_error = if p.denied.is_none() && p.tool.is_some() {
        inner
            .hooks
            .on_post_tool_use(
                common,
                &p.call.id,
                &p.call.name,
                &p.args,
                step,
                output.is_error.then_some(output.output.as_str()),
            )
            .await
            .err()
    } else {
        None
    };
    if inner.execution.is_none() && p.denied.is_none()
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
    if let Some(error) = post_hook_error {
        return Err(error);
    }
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
    let host_effects = !inner.research_mode && inner.execution.is_none();
    let mut bundle = if !host_effects { CustomizationBundle::default() } else { inner.customizations.load_customizations(&inner.cwd).await? };
    if let Some(memory) = &inner.memory {
        if let Err(error) = memory.import_markdown(&inner.cwd).await {
            tracing::warn!(error = %error, "skipped workspace markdown memory import");
        }
        let digest = memory.render_prompt_digest(&inner.cwd, 4096).await?;
        if !digest.is_empty() {
            bundle.merged_rules_markdown.push_str("\n\n");
            bundle.merged_rules_markdown.push_str(&digest);
        }
    }
    let mcp_tools = if inner.sandbox_mode == SandboxMode::Bypass && !bundle.mcp_servers.is_empty() {
        match inner
            .customizations
            .discover_mcp_tools(&bundle, &inner.cwd)
            .await
        {
            Ok(tools) => tools,
            Err(error) => {
                tracing::warn!(error = %error, "MCP tool discovery failed; falling back to lazy mcp_call");
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };
    if host_effects && inner.memory.is_none() {
        let memory = crate::store::load_memory_files(&inner.cwd, 32 * 1024)?;
        if !memory.is_empty() {
            bundle
                .merged_rules_markdown
                .push_str("\n\n## Workspace memory\n");
            bundle.merged_rules_markdown.push_str(&memory);
        }
    }
    let repo_map = if !host_effects { String::new() } else { inner.toolset.generate_repo_map(&inner.cwd).await? };
    let target = inner.target.read().expect("target lock poisoned").clone();
    let common = hook_common(inner, &target.model_id, Some(prompt.into()), "SessionStart");
    let notices = inner.hooks.on_session_start(&common).await?;
    if !notices.is_empty() {
        bundle
            .merged_rules_markdown
            .push_str("\n\n## Session start notices\n");
        for message in &notices {
            bundle.merged_rules_markdown.push_str(message);
            bundle.merged_rules_markdown.push('\n');
        }
    }
    emit(
        tx,
        HarnessEvent::SessionStarted {
            session_id: inner.id.clone(),
            cwd: inner.cwd.clone(),
            timestamp: Utc::now(),
        },
    )
    .await?;
    if inner.research_mode {
        notice(&inner.id, "Research: inspect authorized sources and return file-line or source references; no workspace writes, project subprocesses, hooks, diagnostics, MCP, or native provider tools. Bookkeeping is external.".into(), tx).await?;
    }
    for n in notices {
        notice(&inner.id, n, tx).await?;
    }
    let setup = SessionSetup {
        bundle,
        repo_map,
        mcp_tools,
    };
    *lock = Some(setup.clone());
    Ok(setup)
}
async fn push_turn(
    inner: &SessionInner,
    t: athena_contract::ConversationTurn,
    tx: &EventEmitter,
) -> Result<(), AthenaError> {
    let claim=inner.continuation_token.read().expect("claim lock").clone();
    if let Some(token)=claim {inner.store.append_turn_fenced(inner.id.clone(),t.clone(),token).await?;}
    else {inner.store.append_turn(&inner.id, t.clone()).await?;}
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
        transcript_path: i
            .cwd
            .join(".harness/transcripts")
            .join(format!("{}.jsonl", i.id))
            .to_string_lossy()
            .into_owned(),
        artifact_directory_path: i
            .cwd
            .join(".harness/artifacts")
            .join(&i.id)
            .to_string_lossy()
            .into_owned(),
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
                research_mode: false,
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
        DeferredRecord(Arc<AsyncMutex<Option<Value>>>),
        ReadRecord(Arc<AsyncMutex<Option<Value>>>),
        Read(PathBuf),
        Fail,
        Write(PathBuf, String),
    }
    struct TestTool {
        schema: ToolSchema,
        behavior: Behavior,
    }
    struct FanoutState {
        active: AtomicUsize,
        maximum: AtomicUsize,
        barrier: tokio::sync::Barrier,
    }
    impl Default for FanoutState {
        fn default() -> Self {
            Self {
                active: AtomicUsize::new(0),
                maximum: AtomicUsize::new(0),
                barrier: tokio::sync::Barrier::new(2),
            }
        }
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
                    tokio::time::timeout(std::time::Duration::from_secs(5), s.barrier.wait())
                        .await
                        .expect("independent reads must reach the barrier together");
                    s.active.fetch_sub(1, Ordering::SeqCst);
                }
                Behavior::Record(v) => *v.lock().await = Some(args),
                Behavior::DeferredRecord(v) => {
                    tokio::task::yield_now().await;
                    *v.lock().await = Some(args);
                }
                Behavior::ReadRecord(v) => {
                    return Ok(ToolOutput {
                        output: v
                            .lock()
                            .await
                            .as_ref()
                            .map(Value::to_string)
                            .unwrap_or_default(),
                        is_error: false,
                        metadata: Default::default(),
                    });
                }
                Behavior::Read(path) => {
                    return Ok(ToolOutput {
                        output: std::fs::read_to_string(path)?,
                        is_error: false,
                        metadata: Default::default(),
                    });
                }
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
    async fn thinking_deltas_coalesce_text_and_signatures_before_response_text() {
        let dir = tempfile::tempdir().unwrap();
        let scripts = vec![vec![
            StreamDelta::ThinkingDelta {
                delta: "reason".into(),
                signature: Some("sig-1".into()),
            },
            StreamDelta::ThinkingDelta {
                delta: "ing".into(),
                signature: Some("sig-2".into()),
            },
            StreamDelta::TextDelta {
                delta: "interstitial ".into(),
            },
            StreamDelta::ThinkingDelta {
                delta: "later".into(),
                signature: Some("sig-3".into()),
            },
            StreamDelta::TextDelta {
                delta: "answer".into(),
            },
        ]];
        let (session, _) = make_session(
            dir.path(),
            scripts,
            Vec::new(),
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;

        let events = collect(&session, TaskPhase::Plan).await;
        assert!(events.iter().all(Result::is_ok));
        let turns = session
            .inner
            .store
            .turns(session.session_id())
            .await
            .unwrap();
        let assistant = turns
            .iter()
            .find(|turn| turn.role == TurnRole::Assistant)
            .unwrap();
        assert!(matches!(
            assistant.blocks.as_slice(),
            [
                ContentBlock::Thinking { text, signature: Some(signature) },
                ContentBlock::Thinking { text: later, signature: Some(later_signature) },
                ContentBlock::Text { text: response, .. }
            ] if text == "reasoning"
                && signature == "sig-1sig-2"
                && later == "later"
                && later_signature == "sig-3"
                && response == "interstitial answer"
        ));
    }

    #[tokio::test]
    async fn adjacent_signed_anthropic_thinking_blocks_remain_separate() {
        let dir = tempfile::tempdir().unwrap();
        let scripts = vec![vec![
            StreamDelta::ThinkingDelta {
                delta: "block-1a ".into(),
                signature: None,
            },
            StreamDelta::ThinkingDelta {
                delta: "block-1b".into(),
                signature: None,
            },
            StreamDelta::ThinkingDelta {
                delta: String::new(),
                signature: Some("sig-block-1".into()),
            },
            StreamDelta::ThinkingDelta {
                delta: "block-2".into(),
                signature: None,
            },
            StreamDelta::ThinkingDelta {
                delta: String::new(),
                signature: Some("sig-block-2".into()),
            },
            StreamDelta::TextDelta {
                delta: "done".into(),
            },
        ]];
        let (session, _) = make_session(
            dir.path(),
            scripts,
            Vec::new(),
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;

        let events = collect(&session, TaskPhase::Plan).await;
        assert!(events.iter().all(Result::is_ok));
        let turns = session
            .inner
            .store
            .turns(session.session_id())
            .await
            .unwrap();
        let assistant = turns
            .iter()
            .find(|turn| turn.role == TurnRole::Assistant)
            .unwrap();
        assert!(matches!(
            assistant.blocks.as_slice(),
            [
                ContentBlock::Thinking { text: first, signature: Some(sig1) },
                ContentBlock::Thinking { text: second, signature: Some(sig2) },
                ContentBlock::Text { text: response, .. }
            ] if first == "block-1a block-1b"
                && sig1 == "sig-block-1"
                && second == "block-2"
                && sig2 == "sig-block-2"
                && response == "done"
        ));
    }

    async fn next_approval(events: &mut EventStream) -> String {
        loop {
            let event = tokio::time::timeout(std::time::Duration::from_secs(3), events.next())
                .await
                .expect("approval must arrive")
                .expect("stream must stay open")
                .unwrap();
            if let HarnessEvent::ApprovalQueued { request, .. } = event {
                return request.id;
            }
        }
    }

    async fn barrier_waiting_submission(
        session: &Session,
    ) -> (
        EventStream,
        tokio::task::JoinHandle<Result<(), AthenaError>>,
    ) {
        let (tx, rx) = mpsc::channel(32);
        let emitter = EventEmitter {
            tx,
            store: session.inner.store.clone(),
        };
        let inner = session.inner.clone();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let worker_barrier = barrier.clone();
        let task = tokio::spawn(async move {
            let drive = drive_prompt(inner, "queued prompt".into(), TaskPhase::Plan, emitter,None);
            tokio::pin!(drive);
            // Poll until it is actually parked on the occupied submit lock.
            assert!(futures::poll!(drive.as_mut()).is_pending());
            worker_barrier.wait().await;
            drive.await
        });
        tokio::time::timeout(std::time::Duration::from_secs(3), barrier.wait())
            .await
            .expect("waiter must reach the barrier");
        let events = Box::pin(stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|event| (event, rx))
        }));
        (events, task)
    }

    #[tokio::test]
    async fn dropping_waiter_preserves_active_cancellation_and_approval_ownership() {
        let directory = tempfile::tempdir().unwrap();
        let (session, provider) = make_session(
            directory.path(),
            vec![
                vec![tool_call("active-call", "sensitive", json!({}))],
                response("done"),
            ],
            vec![tool("sensitive", true, Behavior::Approval)],
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;
        let mut active = session
            .submit_prompt("active".into(), TaskPhase::Plan)
            .await
            .unwrap();
        let request_id = next_approval(&mut active).await;
        let active_token = session.inner.cancel_token.read().unwrap().clone().unwrap();
        let (waiter, task) = barrier_waiting_submission(&session).await;
        drop(waiter);
        tokio::time::timeout(std::time::Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!active_token.is_cancelled());
        assert_eq!(session.inner.approval_gate.pending_count().await, 1);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        session
            .resolve_approval(&request_id, ApprovalDecision::AllowOnce)
            .await
            .unwrap();
        let events = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            active.collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(session.inner.approval_gate.pending_count().await, 0);
        assert!(session.inner.cancel_token.read().unwrap().is_none());
        assert!(session.inner.submit_lock.try_lock().is_ok());
    }

    #[tokio::test]
    async fn active_cancel_or_stream_drop_releases_waiter_without_cancelling_its_approval() {
        for drop_active in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let (session, provider) = make_session(
                directory.path(),
                vec![
                    vec![tool_call("first-call", "sensitive", json!({}))],
                    vec![tool_call("queued-call", "sensitive", json!({}))],
                    response("queued completed"),
                    response("after idle cancel"),
                ],
                vec![tool("sensitive", true, Behavior::Approval)],
                Arc::new(TestHooks {
                    overwrite: None,
                    continue_first: false,
                    stops: AtomicUsize::new(0),
                }),
            )
            .await;
            let mut active = session
                .submit_prompt("active".into(), TaskPhase::Plan)
                .await
                .unwrap();
            let first_approval = next_approval(&mut active).await;
            let active_token = session.inner.cancel_token.read().unwrap().clone().unwrap();
            let (mut waiter, task) = barrier_waiting_submission(&session).await;
            if drop_active {
                drop(active);
            } else {
                session.cancel().await.unwrap();
                assert!(
                    active_token.is_cancelled(),
                    "cancel must target the lock holder"
                );
                let events = tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    active.collect::<Vec<_>>(),
                )
                .await
                .unwrap();
                assert!(events
                    .iter()
                    .any(|event| matches!(event, Err(AthenaError::Cancelled))));
            }
            let second_approval = next_approval(&mut waiter).await;
            assert_ne!(first_approval, second_approval);
            assert_eq!(session.inner.approval_gate.pending_count().await, 1);
            assert!(!session
                .inner
                .cancel_token
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .is_cancelled());
            session
                .resolve_approval(&second_approval, ApprovalDecision::AllowOnce)
                .await
                .unwrap();
            let events = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                waiter.collect::<Vec<_>>(),
            )
            .await
            .unwrap();
            assert!(events.iter().all(Result::is_ok));
            task.await.unwrap().unwrap();
            assert_eq!(session.inner.approval_gate.pending_count().await, 0);
            assert!(session.inner.cancel_token.read().unwrap().is_none());
            assert!(session.inner.submit_lock.try_lock().is_ok());
            let turns = session
                .inner
                .store
                .turns(session.session_id())
                .await
                .unwrap();
            assert!(turns.iter().flat_map(|turn| &turn.blocks).any(|block| matches!(block,
                ContentBlock::ToolResult { tool_call_id, is_error: true, content, .. }
                    if tool_call_id == "first-call" && content == "ambiguous dispatch; reconcile external effects before retrying this operation")));
            session.cancel().await.unwrap();
            let events = collect(&session, TaskPhase::Plan).await;
            assert!(events.iter().all(Result::is_ok));
            assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
        }
    }

    #[tokio::test]
    async fn dropping_stream_cancels_approval_repairs_tool_pair_and_releases_submit_lock() {
        let dir = tempfile::tempdir().unwrap();
        let (session, provider) = make_session(
            dir.path(),
            vec![
                vec![tool_call("call-1", "sensitive", json!({}))],
                response("second prompt completed"),
            ],
            vec![tool("sensitive", true, Behavior::Approval)],
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;

        let mut stream = session
            .submit_prompt("first prompt".into(), TaskPhase::Plan)
            .await
            .unwrap();
        loop {
            let event = tokio::time::timeout(std::time::Duration::from_secs(3), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if matches!(event, HarnessEvent::ApprovalQueued { .. }) {
                break;
            }
        }
        drop(stream);

        let events = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            session
                .submit_prompt("second prompt".into(), TaskPhase::Plan)
                .await
                .unwrap()
                .collect::<Vec<_>>(),
        )
        .await
        .expect("a dropped stream must release the session submit lock");
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
        assert_eq!(session.inner.approval_gate.pending_count().await, 0);

        let turns = session
            .inner
            .store
            .turns(session.session_id())
            .await
            .unwrap();
        assert!(turns.windows(3).any(|window| {
            window[0].role == TurnRole::User
                && window[1].role == TurnRole::Assistant
                && window[2].role == TurnRole::Tool
                && window[1].blocks.iter().any(|block| {
                    matches!(block, ContentBlock::ToolUse { id, .. } if id == "call-1")
                })
                && window[2].blocks.iter().any(|block| {
                    matches!(block, ContentBlock::ToolResult { tool_call_id, is_error: true, content, .. } if tool_call_id == "call-1" && content == "ambiguous dispatch; reconcile external effects before retrying this operation")
                })
        }));
        let event_history = session
            .inner
            .store
            .export_jsonl(session.session_id())
            .await
            .unwrap();
        assert!(event_history.contains("approval_resolved"));
    }

    #[tokio::test]
    async fn resumed_session_rehydrates_prompt_checkpoint_for_undo() {
        let dir = tempfile::tempdir().unwrap();
        let (session, _) = make_session(
            dir.path(),
            vec![],
            Vec::new(),
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;
        let prompt = turn(TurnRole::User, None, vec![text("persisted prompt".into())]);
        let prompt_id = prompt.id.clone();
        session
            .inner
            .store
            .append_turn(session.session_id(), prompt)
            .await
            .unwrap();
        session
            .inner
            .store
            .append_turn(
                session.session_id(),
                turn(
                    TurnRole::Assistant,
                    Some(prompt_id.clone()),
                    vec![text("persisted answer".into())],
                ),
            )
            .await
            .unwrap();
        session
            .inner
            .store
            .append_event(HarnessEvent::CheckpointCreated {
                session_id: session.session_id().into(),
                shadow_commit_sha: "first-checkpoint-sha".into(),
                turn_id: prompt_id,
                timestamp: Utc::now(),
            })
            .await
            .unwrap();

        session.load_turns().await.unwrap();
        assert_eq!(session.inner.turns.lock().await.len(), 2);
        assert_eq!(
            session.undo_last_turn().await.unwrap(),
            "first-checkpoint-sha"
        );
        assert!(session.inner.turns.lock().await.is_empty());
        assert!(session
            .inner
            .store
            .turns(session.session_id())
            .await
            .unwrap()
            .is_empty());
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
    async fn mixed_batch_reads_observe_writes_in_call_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("contents.txt");
        std::fs::write(&path, "old bytes").unwrap();
        let (session, _) = make_session(
            dir.path(),
            vec![
                vec![
                    tool_call("before", "read_file", json!({})),
                    tool_call("write", "write_file", json!({})),
                    tool_call("after", "read_file", json!({})),
                    tool_call("unknown", "not_registered", json!({})),
                    tool_call("rewrite", "rewrite", json!({})),
                    tool_call("latest", "read_file", json!({})),
                ],
                response("done"),
            ],
            vec![
                tool("read_file", true, Behavior::Read(path.clone())),
                tool(
                    "write_file",
                    false,
                    Behavior::Write(path.clone(), "new bytes".into()),
                ),
                tool(
                    "rewrite",
                    false,
                    Behavior::Write(path.clone(), "latest bytes".into()),
                ),
            ],
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;
        let events = collect(&session, TaskPhase::Plan).await;
        assert!(events.iter().all(Result::is_ok));
        let started: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                Ok(HarnessEvent::ToolStarted { call_id, .. }) => Some(call_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            started,
            ["before", "write", "after", "unknown", "rewrite", "latest"]
        );
        let turns = session
            .inner
            .store
            .turns(session.session_id())
            .await
            .unwrap();
        let results: Vec<_> = turns
            .iter()
            .flat_map(|turn| &turn.blocks)
            .filter_map(|block| match block {
                ContentBlock::ToolResult {
                    tool_call_id,
                    content,
                    is_error,
                    ..
                } => Some((tool_call_id.as_str(), content.as_str(), *is_error)),
                _ => None,
            })
            .collect();
        assert_eq!(results[0], ("before", "old bytes", false));
        assert_eq!(results[2], ("after", "new bytes", false));
        assert_eq!(results[3].0, "unknown");
        assert!(results[3].2);
        assert_eq!(results[5], ("latest", "latest bytes", false));
        assert_eq!(std::fs::read_to_string(path).unwrap(), "latest bytes");
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, Ok(HarnessEvent::CheckpointCreated { .. })))
                .count(),
            1
        );
        let checkpoint = events
            .iter()
            .position(|event| matches!(event, Ok(HarnessEvent::CheckpointCreated { .. })))
            .unwrap();
        let write = events.iter().position(|event| matches!(event, Ok(HarnessEvent::ToolStarted { call_id, .. }) if call_id == "write")).unwrap();
        assert!(checkpoint < write);
    }

    #[tokio::test]
    async fn todo_write_is_an_ordering_barrier_despite_read_only_schema() {
        let dir = tempfile::tempdir().unwrap();
        let checklist = Arc::new(AsyncMutex::new(None));
        let new_checklist =
            json!({"todos":[{"id":"1","content":"check ordering","status":"in_progress"}]});
        let (session, _) = make_session(
            dir.path(),
            vec![
                vec![
                    tool_call("update", "todo_write", new_checklist.clone()),
                    tool_call("read", "todo_read", json!({})),
                ],
                response("done"),
            ],
            vec![
                tool(
                    "todo_write",
                    true,
                    Behavior::DeferredRecord(checklist.clone()),
                ),
                tool("todo_read", true, Behavior::ReadRecord(checklist)),
            ],
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;
        let events = collect(&session, TaskPhase::Plan).await;
        assert!(events.iter().all(Result::is_ok));
        let turns = session
            .inner
            .store
            .turns(session.session_id())
            .await
            .unwrap();
        assert!(turns.iter().flat_map(|turn| &turn.blocks).any(|block| {
            matches!(block, ContentBlock::ToolResult { tool_call_id, content, is_error: false, .. }
                if tool_call_id == "read" && content == &new_checklist.to_string())
        }));
        assert!(!events
            .iter()
            .any(|event| matches!(event, Ok(HarnessEvent::CheckpointCreated { .. }))));
    }

    #[tokio::test]
    async fn consecutive_reads_overlap_on_both_sides_of_an_ordered_call() {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(FanoutState::default());
        let received = Arc::new(AsyncMutex::new(None));
        let (session, _) = make_session(
            dir.path(),
            vec![
                vec![
                    tool_call("a", "read_a", json!({})),
                    tool_call("b", "read_b", json!({})),
                    tool_call("write", "todo_write", json!({"updated":true})),
                    tool_call("c", "read_a", json!({})),
                    tool_call("d", "read_b", json!({})),
                ],
                response("done"),
            ],
            vec![
                tool("read_a", true, Behavior::Fanout(state.clone())),
                tool("read_b", true, Behavior::Fanout(state.clone())),
                tool("todo_write", true, Behavior::Record(received.clone())),
            ],
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
        )
        .await;
        let events = collect(&session, TaskPhase::Plan).await;
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(state.maximum.load(Ordering::SeqCst), 2);
        assert_eq!(state.active.load(Ordering::SeqCst), 0);
        assert_eq!(
            received.lock().await.as_ref().unwrap(),
            &json!({"updated":true})
        );
        let order: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                Ok(HarnessEvent::ToolStarted { call_id, .. }) => Some(("start", call_id.as_str())),
                Ok(HarnessEvent::ToolCompleted { call_id, .. }) => Some(("done", call_id.as_str())),
                _ => None,
            })
            .collect();
        let position = |kind, id| order.iter().position(|value| *value == (kind, id)).unwrap();
        assert!(position("done", "a") < position("start", "write"));
        assert!(position("done", "b") < position("start", "write"));
        assert!(position("done", "write") < position("start", "c"));
        assert!(position("done", "write") < position("start", "d"));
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
            vec![tool_call("x1", "apply_patch", json!({"same":true}))],
            vec![tool_call("x2", "apply_patch", json!({"same":true}))],
            vec![tool_call("x3", "apply_patch", json!({"same":true}))],
            response("done"),
        ];
        let (session, _) = make_session(
            dir.path(),
            scripts,
            vec![tool("apply_patch", false, Behavior::Fail)],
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

    /// Provider whose stream parks on a channel after the first delta so a
    /// test can hold the session submit lock open for as long as it wants.
    struct GatedProvider {
        gate: Arc<AsyncMutex<mpsc::Receiver<()>>>,
    }
    #[async_trait]
    impl ProviderAdapter for GatedProvider {
        fn wire_protocol(&self) -> WireProtocol {
            WireProtocol::OpenaiResponses
        }
        async fn stream(&self, _: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
            let gate = self.gate.clone();
            let deltas = stream::once(async {
                Ok::<_, AthenaError>(StreamDelta::TextDelta {
                    delta: "working".into(),
                })
            })
            .chain(stream::once(async move {
                gate.lock().await.recv().await;
                Ok(StreamDelta::TextDelta {
                    delta: "done".into(),
                })
            }));
            Ok(Box::pin(deltas))
        }
        async fn compact(
            &self,
            _: ModelInvocationRequest,
        ) -> Result<CompactionResult, AthenaError> {
            Err(AthenaError::Protocol("unexpected compact".into()))
        }
    }

    async fn make_gated_session(root: &Path) -> (Arc<Session>, mpsc::Sender<()>) {
        let (gate_tx, gate_rx) = mpsc::channel(1);
        let provider = Arc::new(GatedProvider {
            gate: Arc::new(AsyncMutex::new(gate_rx)),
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
            provider,
            Arc::new(TestContext),
            Arc::new(TestToolset {
                tools: Vec::new(),
                snapshots: AtomicUsize::new(0),
            }),
            Arc::new(TestHooks {
                overwrite: None,
                continue_first: false,
                stops: AtomicUsize::new(0),
            }),
            Arc::new(TestCustomizations),
            store,
            queue,
            rx,
        );
        (Arc::new(session), gate_tx)
    }

    /// `SessionStarted` is emitted inside the drive after `submit_lock` has
    /// been acquired, so seeing it proves the lock is currently held.
    async fn wait_for_session_start(events: &mut EventStream) {
        loop {
            let event = tokio::time::timeout(std::time::Duration::from_secs(3), events.next())
                .await
                .expect("stream stays live while the prompt is gated")
                .expect("event is ok")
                .expect("stream yields ok events");
            if matches!(event, HarnessEvent::SessionStarted { .. }) {
                break;
            }
        }
    }

    #[tokio::test]
    async fn undo_last_turn_is_rejected_while_a_prompt_turn_is_active() {
        let dir = tempfile::tempdir().unwrap();
        let (session, gate) = make_gated_session(dir.path()).await;
        let mut events = session
            .submit_prompt("first".into(), TaskPhase::Plan)
            .await
            .unwrap();
        wait_for_session_start(&mut events).await;
        let error = session
            .undo_last_turn()
            .await
            .expect_err("undo must refuse while a prompt turn is active");
        assert!(error.to_string().contains("cannot undo while a prompt turn is active"));
        gate.send(()).await.unwrap();
        while events.next().await.is_some() {}
        let sha = session.undo_last_turn().await.unwrap();
        assert!(sha.is_empty(), "no checkpoint was recorded for this turn");
        assert!(session.inner.turns.lock().await.is_empty());
    }

    #[tokio::test]
    async fn switch_model_waits_until_the_active_prompt_turn_releases_the_submit_lock() {
        let dir = tempfile::tempdir().unwrap();
        let (session, gate) = make_gated_session(dir.path()).await;
        let mut events = session
            .submit_prompt("switch target".into(), TaskPhase::Plan)
            .await
            .unwrap();
        wait_for_session_start(&mut events).await;
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.model_id = "switched-model".into();
        let mut switch_task = {
            let session = session.clone();
            let target = target.clone();
            tokio::spawn(async move { session.switch_model(target).await })
        };
        tokio::time::timeout(std::time::Duration::from_millis(120), &mut switch_task)
            .await
            .expect_err("switch_model must stay pending while a prompt turn is active");
        assert!(!switch_task.is_finished());
        gate.send(()).await.unwrap();
        while events.next().await.is_some() {}
        switch_task.await.unwrap().unwrap();
        assert_eq!(session.current_target().model_id, "switched-model");
    }
    struct ClarificationTrapHooks;
    #[async_trait]
    impl LifecycleHookBridge for ClarificationTrapHooks {
        async fn on_session_start(&self,_:&HookInputCommon)->Result<Vec<String>,AthenaError>{panic!("startup replayed")}
        async fn on_pre_tool_use(&self,_:&HookInputCommon,_:&str,_:&str,_:&Value,_:usize)->Result<PreToolHookOutcome,AthenaError>{panic!("stale claim reached an effect-producing prehook")}
        async fn on_post_tool_use(&self,_:&HookInputCommon,_:&str,_:&str,_:&Value,_:usize,_:Option<&str>)->Result<(),AthenaError>{panic!("stale claim reached posthook")}
        async fn on_stop(&self,_:&HookInputCommon,_:usize,_:&str,_:bool,_:bool)->Result<StopHookOutcome,AthenaError>{panic!("stale claim reached stophook")}
    }
    struct ClarificationReceiptHooks;
    #[async_trait]
    impl LifecycleHookBridge for ClarificationReceiptHooks {
        async fn on_session_start(&self,_:&HookInputCommon)->Result<Vec<String>,AthenaError>{panic!("completed call restarted setup")}
        async fn on_pre_tool_use(&self,_:&HookInputCommon,_:&str,_:&str,_:&Value,_:usize)->Result<PreToolHookOutcome,AthenaError>{panic!("completed call replayed prehook")}
        async fn on_post_tool_use(&self,_:&HookInputCommon,_:&str,_:&str,_:&Value,_:usize,_:Option<&str>)->Result<(),AthenaError>{panic!("completed call replayed posthook")}
        async fn on_stop(&self,_:&HookInputCommon,_:usize,_:&str,_:bool,_:bool)->Result<StopHookOutcome,AthenaError>{Ok(StopHookOutcome{decision:"stop".into(),reason:None})}
    }
    #[tokio::test]
    async fn clarification_completed_receipt_before_result_append_is_reused_without_effects(){
        use athena_contract::{ClarificationAnswer as A,ClarificationContinuationStatus as C};
        let directory=tempfile::tempdir().unwrap();let path=directory.path().join("effect.txt");
        let (mut session,provider)=make_session(directory.path(),vec![vec![tool_call("q","request_clarification",json!({"prompt":"Proceed?"})),tool_call("write","write_file",json!({}))],response("done")],vec![tool("write_file",false,Behavior::Write(path.clone(),"replayed".into()))],Arc::new(TestHooks{overwrite:None,continue_first:false,stops:AtomicUsize::new(0)})).await;
        assert!(collect(&session,TaskPhase::Plan).await.iter().all(Result::is_ok));
        let q=session.current_clarification().await.unwrap().unwrap();session.answer_clarification(&q.question_id,A::Text{text:"yes".into()}).await.unwrap();
        let record=crate::clarification::claim(&session.inner.store,&session.inner.id,&q.question_id).await.unwrap();let token=record.token.unwrap();
        session.inner.store.dispatch_fenced(crate::store::CallJournalDispatch{session_id:session.inner.id.clone(),turn_id:q.raising_turn_id.clone(),call_id:"write".into(),effective_args:json!({})},token.clone()).await.unwrap();
        std::fs::write(&path,"original effect").unwrap();
        session.inner.store.completion_fenced(crate::store::CallJournalCompletion{session_id:session.inner.id.clone(),turn_id:q.raising_turn_id.clone(),call_id:"write".into(),output:ToolOutput{output:"original receipt".into(),is_error:false,metadata:Default::default()},execution_status:Some("completed".into())},token.clone()).await.unwrap();
        crate::clarification::release(&session.inner.store,&session.inner.id,&token,false).await.unwrap();
        Arc::get_mut(&mut session.inner).unwrap().hooks=Arc::new(ClarificationReceiptHooks);
        let out=session.continue_clarification(&q.question_id).await.unwrap().collect::<Vec<_>>().await;assert!(out.iter().all(Result::is_ok),"{out:?}");
        assert_eq!(std::fs::read_to_string(path).unwrap(),"original effect");assert_eq!(provider.calls.load(Ordering::SeqCst),2);
        assert_eq!(session.current_clarification().await.unwrap().unwrap().continuation_status,C::Consumed);
        let turns=session.inner.store.turns(&session.inner.id).await.unwrap();
        assert_eq!(turns.iter().flat_map(|t|&t.blocks).filter(|b|matches!(b,ContentBlock::ToolResult{tool_call_id,content,..}if tool_call_id=="write"&&content=="original receipt")).count(),1);
    }
    #[tokio::test]
    async fn clarification_queued_cancel_or_branch_aba_never_prepares_suffix(){
        use athena_contract::{ClarificationAnswer as A,ClarificationContinuationStatus as C};
        for cancel in [true,false] {
            let directory=tempfile::tempdir().unwrap();
            let (mut session,provider)=make_session(directory.path(),vec![vec![tool_call("q","request_clarification",json!({"prompt":"Proceed?"})),tool_call("write","sensitive",json!({}))]],vec![tool("sensitive",false,Behavior::Fail)],Arc::new(TestHooks{overwrite:None,continue_first:false,stops:AtomicUsize::new(0)})).await;
            let out=collect(&session,TaskPhase::Plan).await;assert!(out.iter().all(Result::is_ok));
            let q=session.current_clarification().await.unwrap().unwrap();
            session.answer_clarification(&q.question_id,A::Text{text:"yes".into()}).await.unwrap();
            Arc::get_mut(&mut session.inner).expect("paused worker released").hooks=Arc::new(ClarificationTrapHooks);
            let lock=session.inner.submit_lock.lock().await;
            let stream=session.continue_clarification(&q.question_id).await.unwrap();
            if cancel {session.cancel().await.unwrap();} else {
                let turns=session.inner.store.turns(&session.inner.id).await.unwrap();
                let user=turns.iter().find(|t|t.role==TurnRole::User).unwrap();
                session.inner.store.restore_to_turn(&session.inner.id,&user.id).await.unwrap();
                session.inner.store.restore_to_turn(&session.inner.id,&q.raising_turn_id).await.unwrap();
            }
            drop(lock);
            let out=tokio::time::timeout(std::time::Duration::from_secs(5),stream.collect::<Vec<_>>()).await.unwrap();
            assert!(out.iter().any(Result::is_err),"{out:?}");
            assert_eq!(provider.calls.load(Ordering::SeqCst),1);
            assert_eq!(session.current_clarification().await.unwrap().unwrap().continuation_status,if cancel{C::Ready}else{C::Cancelled});
            assert_eq!(session.inner.store.turns(&session.inner.id).await.unwrap().last().unwrap().id,q.raising_turn_id,"a cancelled or stale worker cannot append orphan results");
        }
    }
}
