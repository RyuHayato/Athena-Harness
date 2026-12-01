//! Async event-sourced kernel, SQLite WAL actor, approval queue, and verifier.
//!
//! Keep `AthenaKernel::open` public for `athena-app` linkage.

mod clarification;
pub mod approvals;
pub mod checkpoints;
pub mod session;
pub mod store;
pub mod swarm;
pub mod swarm_merge;
pub mod trajectory;
pub mod verifier;
pub mod project_checks;
pub mod research;
pub mod execution;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    ApprovalPolicy, AthenaError, ContextEngine, CustomizationProvider, DiscoveredModel, EvalEngine,
    EvalSuiteReport, EvalTaskSpec, HarnessKernel, HarnessSession, LifecycleHookBridge,
    MemoryEngine, ModelTarget, ProviderAdapter, SandboxMode, SessionConfig, SessionSummary,
    SubagentResult, SubagentSpec, Tool, ToolsetProvider, TrajectoryFormat,
};
use std::collections::HashMap;
use std::sync::{Mutex, Weak};
use tokio::sync::mpsc;
use uuid::Uuid;

use approvals::ApprovalQueue;
use session::Session;
use store::EventStore;

#[derive(Clone)]
pub struct AthenaKernel {
    store: EventStore,
    provider: Arc<dyn ProviderAdapter>,
    context: Arc<dyn ContextEngine>,
    toolset: Arc<dyn ToolsetProvider>,
    hooks: Arc<dyn LifecycleHookBridge>,
    customizations: Arc<dyn CustomizationProvider>,
    memory: Option<Arc<dyn MemoryEngine>>,
    eval: Option<Arc<dyn EvalEngine>>,
    live_sessions: Arc<Mutex<HashMap<String, Weak<Session>>>>,
    sandbox_mode: SandboxMode,
    verification_enabled: bool,
    // A model-facing kernel is bound to its owning session. Public user APIs
    // stay unscoped; only native delegation can create durable child grants.
    delegation_parent: Option<String>,
    research_mode: bool,
    execution_request: Option<execution::ExecutionBackendRequest>,
    execution_factory: Option<Arc<dyn execution::SessionExecutionFactory>>,
    execution_scope: bool,
}

impl AthenaKernel {
    pub fn open(
        db_path: impl AsRef<Path>,
        provider: Arc<dyn ProviderAdapter>,
        context: Arc<dyn ContextEngine>,
        toolset: Arc<dyn ToolsetProvider>,
        hooks: Arc<dyn LifecycleHookBridge>,
        customizations: Arc<dyn CustomizationProvider>,
    ) -> Result<Self, AthenaError> {
        Ok(Self {
            store: EventStore::open(db_path)?,
            provider,
            context,
            toolset,
            hooks,
            customizations,
            memory: None,
            eval: None,
            live_sessions: Arc::new(Mutex::new(HashMap::new())),
            sandbox_mode: SandboxMode::Restricted,
            verification_enabled: true,
            delegation_parent: None,
            research_mode: false,
            execution_request: None,
            execution_factory: None,
            execution_scope: false,
        })
    }

    pub fn with_memory(mut self, memory: Arc<dyn MemoryEngine>) -> Self {
        self.memory = Some(memory);
        self
    }

    pub fn with_eval(mut self, eval: Arc<dyn EvalEngine>) -> Self {
        self.eval = Some(eval);
        self
    }

    /// Read trusted, completed execution receipts on this session's active branch.
    pub async fn completed_call_evidence(&self, session_id: &str) -> Result<Vec<store::CompletedCallEvidence>, AthenaError> {
        self.store.completed_call_evidence(session_id).await
    }

    pub fn with_sandbox_mode(mut self, mode: SandboxMode) -> Self {
        self.sandbox_mode = mode;
        self
    }

    pub fn with_verification(mut self, enabled: bool) -> Self {
        self.verification_enabled = enabled;
        self
    }

    pub fn with_execution_backend(mut self, request: execution::ExecutionBackendRequest) -> Self {
        self.execution_request = Some(request);
        self
    }
    pub fn with_execution_factory(mut self, factory: Arc<dyn execution::SessionExecutionFactory>) -> Self {
        self.execution_factory = Some(factory);
        self
    }
    fn isolated_requested(&self) -> bool {
        self.execution_scope || matches!(self.execution_request, Some(execution::ExecutionBackendRequest::Isolated { .. }))
    }
    fn validate_execution_selection(&self, descriptor: Option<&execution::SessionExecutionDescriptor>, cwd: &Path) -> Result<(), AthenaError> {
        if self.execution_scope && descriptor.is_none() { return Err(execution::unavailable("an isolated-scoped kernel cannot open a Host session")); }
        if let Some(descriptor) = descriptor {
            descriptor.validate()?;
            if research::canonical_candidate(cwd)? != research::canonical_candidate(&descriptor.source)? { return Err(execution::unavailable("persisted source mismatch")); }
            let factory = self.execution_factory.as_ref().ok_or_else(||execution::unavailable("no execution factory configured"))?;
            if factory.validate(&descriptor.backend_id, &descriptor.config, cwd)? != descriptor.config { return Err(execution::unavailable("persisted configuration is no longer valid")); }
        }
        match (&self.execution_request, descriptor) {
            (Some(execution::ExecutionBackendRequest::Host), Some(_)) => Err(execution::unavailable("explicit Host conflicts with persisted isolation")),
            (Some(execution::ExecutionBackendRequest::Isolated { backend_id, config }), Some(descriptor)) => {
                if backend_id != &descriptor.backend_id { return Err(execution::unavailable("backend selector mismatch")); }
                if let Some(config) = config {
                    let normalized=self.execution_factory.as_ref().ok_or_else(||execution::unavailable("no execution factory configured"))?.validate(backend_id,config,cwd)?;
                    if normalized != descriptor.config { return Err(execution::unavailable("explicit configuration conflicts with persisted isolation")); }
                }
                Ok(())
            }
            (Some(execution::ExecutionBackendRequest::Isolated { .. }), None) => Err(execution::unavailable("cannot convert a Host session to isolation on resume")),
            _ => Ok(()),
        }
    }
    async fn bind_execution(&self, descriptor: &execution::SessionExecutionDescriptor, reconnect: bool) -> Result<(execution::SessionExecutionDescriptor, execution::ResolvedSessionExecution), AthenaError> {
        let factory=self.execution_factory.as_ref().ok_or_else(||execution::unavailable("no execution factory configured"))?;
        let resolved=if reconnect {factory.reconnect(descriptor).await?} else {factory.create(descriptor).await?};
        let state=resolved.control.current().await?;
        execution::validate_state(descriptor,&state)?;
        execution::persist_state(&self.store,descriptor,&state.descriptor).await?;
        Ok((state.descriptor,resolved))
    }

    fn make_session(&self, id: String, cwd: PathBuf, target: ModelTarget) -> Session {
        self.make_configured_session(id, cwd, target, false, None, 0)
    }

    #[allow(clippy::too_many_arguments)]
    fn make_session_with_policy(
        &self,
        id: String,
        cwd: PathBuf,
        target: ModelTarget,
        mut read_only: bool,
        mut worktree_path: Option<PathBuf>,
        swarm_depth: usize,
        mut sandbox_mode: SandboxMode,
        mut verification_enabled: bool,
        approval_policy: ApprovalPolicy,
        max_steps: Option<usize>,
        extra_tools: Vec<Arc<dyn Tool>>,
        research_mode: bool,
        execution: Option<(execution::SessionExecutionDescriptor, execution::ResolvedSessionExecution)>,
    ) -> Session {
        let isolated = execution.is_some();
        if research_mode {
            read_only = true; worktree_path = None;
            sandbox_mode = SandboxMode::Restricted; verification_enabled = false;
        }
        if isolated { worktree_path = None; sandbox_mode = SandboxMode::Restricted; verification_enabled = false; }
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let approvals = Arc::new(ApprovalQueue::new(id.clone(), event_tx).with_policy(approval_policy));
        let mut scoped_kernel = self.clone();
        scoped_kernel.delegation_parent = Some(id.clone());
        scoped_kernel.sandbox_mode = sandbox_mode;
        scoped_kernel.verification_enabled = verification_enabled;
        scoped_kernel.research_mode = research_mode;
        scoped_kernel.execution_scope = isolated;
        if research_mode || isolated { scoped_kernel.memory = None; }
        let toolset = execution.as_ref().map(|(_,bound)|bound.toolset.clone()).unwrap_or_else(||self.toolset.clone());
        let session = Session::new(
            id,
            cwd,
            target,
            self.provider.clone(),
            self.context.clone(),
            toolset,
            if research_mode || isolated { Arc::new(research::ResearchHooks) } else { self.hooks.clone() },
            self.customizations.clone(),
            self.store.clone(),
            approvals,
            event_rx,
        )
        .with_runtime(
            if research_mode || isolated { None } else { self.memory.clone() },
            Some(Arc::new(scoped_kernel)),
            read_only,
            worktree_path,
        )
        .with_options(sandbox_mode, verification_enabled, swarm_depth)
        .with_overrides(max_steps, if isolated { Vec::new() } else { extra_tools })
        .with_research(research_mode);
        if let Some((descriptor,bound))=execution { session.with_execution(descriptor,bound.control) } else {session}
    }

    fn make_configured_session(
        &self,
        id: String,
        cwd: PathBuf,
        target: ModelTarget,
        read_only: bool,
        worktree_path: Option<PathBuf>,
        swarm_depth: usize,
    ) -> Session {
        self.make_session_with_policy(
            id,
            cwd,
            target,
            read_only,
            worktree_path,
            swarm_depth,
            self.sandbox_mode,
            self.verification_enabled,
            ApprovalPolicy::Interactive,
            None,
            Vec::new(),
            false,
            None,
        )
    }

    pub(crate) async fn create_swarm_session(
        &self,
        cwd: PathBuf,
        target: ModelTarget,
        read_only: bool,
        worktree_path: Option<PathBuf>,
        parent_session_id: Option<&str>,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        if self.isolated_requested() { return Err(execution::unavailable("delegation is unavailable for isolated sessions")); }
        if self.research_mode {
            if !read_only || worktree_path.is_some() { return Err(AthenaError::Config("research delegation requires read_only=true and no worktree".into())); }
            research::validate_target(&target)?;
            research::validate_storage_outside(&[self.store.db_path.as_ref().clone()], std::slice::from_ref(&cwd))?;
        }
        let id = Uuid::new_v4().to_string();
        // A research worker is always confined to its granted workspace, even
        // when the parent explicitly runs editing tools in bypass mode.
        let sandbox_mode = if read_only { SandboxMode::Restricted } else { self.sandbox_mode };
        self.store
            .create_session(&id, &cwd, "Swarm subagent")
            .await?;
        if let Some(parent) = parent_session_id {
            self.store.authorize_child(parent, &id).await?;
        }
        self.store
            .set_session_policy(
                &id,
                store::SessionPolicy {
                    research_mode: self.research_mode,
                    read_only,
                    worktree_path: worktree_path.clone(),
                    target: Some(target.clone()),
                    sandbox_mode,
                    verification_enabled: self.verification_enabled && !self.research_mode,
                    swarm_depth: 1,
                    ..store::SessionPolicy::default()
                },
            )
            .await?;
        let session = self.make_session_with_policy(id.clone(), cwd, target, read_only,
            worktree_path, 1, sandbox_mode, self.verification_enabled,
            ApprovalPolicy::Interactive, None, Vec::new(), self.research_mode, None);
        session.load_turns().await?;
        let session = Arc::new(session);
        self.register_live_session(&id, &session);
        Ok(session)
    }

    fn register_live_session(&self, id: &str, session: &Arc<Session>) -> Arc<Session> {
        let mut live = self
            .live_sessions
            .lock()
            .expect("live session registry poisoned");
        live.retain(|_, session| session.strong_count() > 0);
        if let Some(existing) = live.get(id).and_then(Weak::upgrade) {
            return existing;
        }
        live.insert(id.to_owned(), Arc::downgrade(session));
        session.clone()
    }

    fn live_session(&self, id: &str) -> Option<Arc<Session>> {
        let mut live = self
            .live_sessions
            .lock()
            .expect("live session registry poisoned");
        let session = live.get(id).and_then(Weak::upgrade);
        if session.is_none() {
            live.remove(id);
        }
        session
    }

    /// Three-way merge of managed `.athena-swarm/*` worktrees into the main
    /// workspace, with pre-apply conflict detection and snapshot rollback.
    pub async fn merge_swarm_worktrees(
        &self,
        cwd: &Path,
        worktrees: &[String],
        dry_run: bool,
        cleanup_on_success: bool,
    ) -> Result<swarm_merge::SwarmMergeReport, AthenaError> {
        if self.isolated_requested() { return Err(execution::unavailable("host worktree merge is unavailable for isolated sessions")); }
        swarm_merge::merge(
            self.toolset.as_ref(),
            cwd,
            worktrees,
            dry_run,
            cleanup_on_success,
        )
        .await
    }

    /// Trajectory export with high-confidence credentials redacted for sharing.
    /// Research and isolated sessions are refused here (and in the raw path),
    /// independent of which surface asks.
    pub async fn export_trajectory_redacted(
        &self,
        session_id: &str,
        format: TrajectoryFormat,
    ) -> Result<String, AthenaError> {
        self.ensure_export_scope()?;
        trajectory::export_redacted(&self.store, session_id, format).await
    }

    /// A research- or isolation-scoped kernel (handed to model tools) never
    /// exports, even for a session whose persisted policy would allow it.
    fn ensure_export_scope(&self) -> Result<(), AthenaError> {
        if self.research_mode {
            return Err(AthenaError::Config("research safety: exporting a research session is unavailable".into()));
        }
        if self.isolated_requested() {
            return Err(execution::unavailable("export is unsupported for isolated sessions"));
        }
        Ok(())
    }
}

#[async_trait]
impl HarnessKernel for AthenaKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        if self.research_mode || self.isolated_requested() {
            let mut config = SessionConfig::new(cwd, target);
            config.research_mode = self.research_mode;
            config.sandbox_mode = self.sandbox_mode;
            config.verification_enabled = self.verification_enabled;
            return self.create_session_with_config(config).await;
        }
        let id = Uuid::new_v4().to_string();
        self.store.create_session(&id, &cwd, "New session").await?;
        self.store
            .set_session_policy(
                &id,
                store::SessionPolicy {
                    read_only: false,
                    worktree_path: None,
                    target: Some(target.clone()),
                    sandbox_mode: self.sandbox_mode,
                    verification_enabled: self.verification_enabled,
                    swarm_depth: 0,
                    ..store::SessionPolicy::default()
                },
            )
            .await?;
        let session = self.make_session(id.clone(), cwd, target);
        session.load_turns().await?;
        let session = Arc::new(session);
        self.register_live_session(&id, &session);
        Ok(session)
    }

    async fn create_session_with_config(
        &self,
        mut config: SessionConfig,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        config.research_mode |= self.research_mode;
        if self.execution_scope { return Err(execution::unavailable("isolated sessions cannot create nested sessions")); }
        let id = Uuid::new_v4().to_string();
        let execution = if let Some(execution::ExecutionBackendRequest::Isolated {backend_id,config:backend_config}) = &self.execution_request {
            if config.research_mode || config.worktree_path.is_some() { return Err(execution::unavailable("isolation cannot be combined with research or managed worktrees")); }
            research::validate_target(&config.target)?;
            let factory=self.execution_factory.as_ref().ok_or_else(||execution::unavailable("no execution factory configured"))?;
            let raw=backend_config.as_ref().ok_or_else(||execution::unavailable("fresh isolation requires explicit trusted configuration"))?;
            let source=research::canonical_candidate(&config.cwd)?;
            research::validate_storage_outside(&[self.store.db_path.as_ref().clone()], std::slice::from_ref(&source))?;
            let normalized=factory.validate(backend_id,raw,&source)?;
            let descriptor=execution::SessionExecutionDescriptor{version:1,backend_id:backend_id.clone(),owner_session_id:id.clone(),source,config:normalized,generation:1};
            descriptor.validate()?;
            config.sandbox_mode=SandboxMode::Restricted;config.verification_enabled=false;config.extra_tools.clear();
            Some(descriptor)
        } else {None};
        if config.research_mode {
            if self.research_mode {
                if let Some(parent) = self.delegation_parent.as_deref() {
                    self.store.validate_recall_caller(parent, &config.cwd).await?;
                }
            }
            research::validate_target(&config.target)?;
            research::validate_storage_outside(&[self.store.db_path.as_ref().clone()], &[config.cwd.clone()])?;
            if config.worktree_path.is_some() { return Err(AthenaError::Config("research mode does not create or use managed worktrees".into())); }
            config.sandbox_mode = SandboxMode::Restricted;
            config.read_only = true;
            config.verification_enabled = false;
            config.extra_tools.clear();
        }
        self.store
            .create_session(&id, &config.cwd, "New session")
            .await?;
        self.store
            .set_session_policy(
                &id,
                store::SessionPolicy {
                    execution: execution.clone(),
                    research_mode: config.research_mode,
                    read_only: config.read_only,
                    worktree_path: config.worktree_path.clone(),
                    target: Some(config.target.clone()),
                    sandbox_mode: config.sandbox_mode,
                    verification_enabled: config.verification_enabled,
                    swarm_depth: 0,
                    approval_policy: config.approval_policy,
                    max_steps: config.max_steps,
                },
            )
            .await?;
        let bound=if let Some(descriptor)=execution {Some(self.bind_execution(&descriptor,false).await?)}else{None};
        let session = self.make_session_with_policy(
            id.clone(),
            config.cwd,
            config.target,
            config.read_only,
            config.worktree_path,
            0,
            config.sandbox_mode,
            config.verification_enabled,
            config.approval_policy,
            config.max_steps,
            config.extra_tools,
            config.research_mode,
            bound,
        );
        session.load_turns().await?;
        let session = Arc::new(session);
        self.register_live_session(&id, &session);
        Ok(session)
    }

    async fn resume_session(
        &self,
        session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        if self.execution_scope && self.delegation_parent.as_deref()!=Some(session_id) {
            return Err(execution::unavailable("an isolated-scoped kernel cannot switch session identities"));
        }
        let (cwd, _) = self.store.session_details(session_id).await?
            .ok_or_else(||AthenaError::Storage(format!("unknown session {session_id}")))?;
        let policy = self.store.session_policy(session_id).await?;
        self.validate_execution_selection(policy.execution.as_ref(),&cwd)?;
        if let Some(descriptor)=&policy.execution {
            research::validate_storage_outside(&[self.store.db_path.as_ref().clone()], std::slice::from_ref(&cwd))?;
            if descriptor.owner_session_id!=session_id || policy.research_mode || policy.worktree_path.is_some() { return Err(execution::unavailable("invalid persisted isolated policy")); }
            research::validate_target(policy.target.as_ref().unwrap_or(&ModelTarget::gpt_6_1_sol_default()))?;
        }
        if self.research_mode {
            if !self.store.session_policy(session_id).await?.research_mode {
                return Err(AthenaError::Config("a research-scoped kernel cannot resume an ordinary session".into()));
            }
            if let Some(parent) = self.delegation_parent.as_deref() {
                let (cwd, _) = self.store.session_details(session_id).await?
                    .ok_or_else(|| AthenaError::Storage(format!("unknown session {session_id}")))?;
                self.store.validate_recall_caller(parent, &cwd).await?;
            }
        }
        if let Some(session) = self.live_session(session_id) {
            let session: Arc<dyn HarnessSession> = session;
            return Ok(session);
        }
        if policy.research_mode {
            research::validate_storage_outside(&[self.store.db_path.as_ref().clone()], std::slice::from_ref(&cwd))?;
        }
        let bound=if let Some(descriptor)=&policy.execution {Some(self.bind_execution(descriptor,true).await?)}else{None};
        let target = policy
            .target
            .unwrap_or_else(ModelTarget::gpt_6_1_sol_default);
        if policy.research_mode { research::validate_target(&target)?; }
        let session = self
            .make_session_with_policy(
                session_id.to_owned(),
                cwd,
                target,
                policy.read_only,
                policy.worktree_path,
                policy.swarm_depth,
                policy.sandbox_mode,
                policy.verification_enabled,
                policy.approval_policy,
                policy.max_steps,
                Vec::new(),
                policy.research_mode,
                bound,
            );
        session.load_turns().await?;
        let session = Arc::new(session);
        let session = self.register_live_session(session_id, &session);
        Ok(session)
    }

    async fn search_sessions(&self, query: &str) -> Result<Vec<SessionSummary>, AthenaError> {
        self.store.search_sessions(query, 100).await
    }

    async fn run_swarm(
        &self,
        cwd: PathBuf,
        specs: Vec<SubagentSpec>,
        max_concurrency: usize,
    ) -> Result<Vec<SubagentResult>, AthenaError> {
        if self.isolated_requested() { return Err(execution::unavailable("delegation is unavailable for isolated sessions")); }
        if let Some(parent) = self.delegation_parent.as_deref() {
            self.store.validate_recall_caller(parent, &cwd).await?;
        }
        if self.research_mode && specs.iter().any(|s| !s.read_only || s.isolate_worktree) {
            return Err(AthenaError::Config("research delegation requires read_only=true and isolate_worktree=false".into()));
        }
        swarm::run(self, cwd, specs, max_concurrency).await
    }

    async fn export_trajectory(
        &self,
        session_id: &str,
        format: TrajectoryFormat,
    ) -> Result<String, AthenaError> {
        self.ensure_export_scope()?;
        trajectory::export(&self.store, session_id, format).await
    }

    async fn export_trajectory_redacted(
        &self,
        session_id: &str,
        format: TrajectoryFormat,
    ) -> Result<String, AthenaError> {
        AthenaKernel::export_trajectory_redacted(self, session_id, format).await
    }

    async fn discover_models(
        &self,
        base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        self.provider.discover_models(base_url).await
    }

    fn memory_engine(&self) -> Option<Arc<dyn MemoryEngine>> {
        if self.isolated_requested() {None} else {self.memory.clone()}
    }

    async fn run_eval_suite(
        &self,
        tasks: Vec<EvalTaskSpec>,
        k: usize,
        max_concurrency: usize,
    ) -> Result<EvalSuiteReport, AthenaError> {
        if self.isolated_requested() { return Err(execution::unavailable("host evaluation is unavailable for isolated sessions")); }
        let Some(eval) = self.eval.clone() else {
            return Err(AthenaError::Tool {
                tool: "eval".into(),
                message: "eval engine not configured".into(),
            });
        };
        let kernel: Arc<dyn HarnessKernel> = Arc::new(Self {
            store: self.store.clone(),
            provider: self.provider.clone(),
            context: self.context.clone(),
            toolset: self.toolset.clone(),
            hooks: self.hooks.clone(),
            customizations: self.customizations.clone(),
            memory: self.memory.clone(),
            eval: self.eval.clone(),
            live_sessions: self.live_sessions.clone(),
            sandbox_mode: self.sandbox_mode,
            verification_enabled: self.verification_enabled,
            delegation_parent: None,
            research_mode: false,
            execution_request: self.execution_request.clone(),
            execution_factory: self.execution_factory.clone(),
            execution_scope: self.execution_scope,
        });
        eval.run_suite(kernel, tasks, k, max_concurrency).await
    }
}

#[cfg(test)]
mod live_session_tests {
    use super::*;
    use athena_contract::{
        ApprovalDecision, ApprovalRequest, CompactionResult, ConversationTurn, CustomizationBundle,
        DeltaStream, EditStrategy, EventStream, HookInputCommon, ModelInvocationRequest,
        PreToolHookOutcome, StopHookOutcome, StreamDelta, TaskPhase, Tool, ToolExecutionContext,
        ToolOutput, ToolSchema, WireProtocol,
    };
    use chrono::Utc;
    use futures::{stream, StreamExt};
    use serde_json::{json, Value};
    use std::{
        path::Path,
        sync::atomic::{AtomicUsize, Ordering},
    };

    struct Provider(AtomicUsize);
    #[async_trait]
    impl ProviderAdapter for Provider {
        fn wire_protocol(&self) -> athena_contract::WireProtocol {
            WireProtocol::OpenaiResponses
        }
        async fn stream(&self, _: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
            let deltas = if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                vec![StreamDelta::ToolCall {
                    id: "approval-call".into(),
                    name: "needs_approval".into(),
                    args: json!({}),
                }]
            } else {
                vec![StreamDelta::TextDelta {
                    delta: "done".into(),
                }]
            };
            Ok(Box::pin(stream::iter(deltas.into_iter().map(Ok))))
        }
        async fn compact(
            &self,
            _: ModelInvocationRequest,
        ) -> Result<CompactionResult, AthenaError> {
            Err(AthenaError::Protocol("unexpected compaction".into()))
        }
    }

    struct Context;
    impl ContextEngine for Context {
        fn select_gear(&self, target: &ModelTarget, _: TaskPhase, _: f32, _: u32) -> ModelTarget {
            target.clone()
        }
        fn assemble_request(
            &self,
            id: &str,
            target: &ModelTarget,
            _: &str,
            _: &str,
            tools: Vec<ToolSchema>,
            turns: Vec<ConversationTurn>,
            previous: Option<String>,
        ) -> ModelInvocationRequest {
            ModelInvocationRequest {
                research_mode: false,
                session_id: id.into(),
                target: target.clone(),
                tools,
                turns,
                previous_response_id: previous,
                store: false,
                static_system_blocks: Vec::new(),
            }
        }
        fn model_context_tools(&self) -> Vec<Arc<dyn Tool>> {
            Vec::new()
        }
    }

    struct ApprovalTool;
    #[async_trait]
    impl Tool for ApprovalTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
                name: "needs_approval".into(),
                description: String::new(),
                input_schema: json!({"type":"object"}),
                defer_loading: false,
                read_only: true,
            }
        }
        async fn execute(
            &self,
            _: Value,
            ctx: &ToolExecutionContext,
        ) -> Result<ToolOutput, AthenaError> {
            let decision = ctx
                .approval_gate
                .request_approval(ApprovalRequest {
                    id: "approval-1".into(),
                    session_id: ctx.session_id.clone(),
                    tool_name: "needs_approval".into(),
                    summary: "test approval".into(),
                    command_or_path: "test".into(),
                    prefix_rule_candidate: None,
                    created_at: Utc::now(),
                })
                .await?;
            Ok(ToolOutput {
                output: format!("{decision:?}"),
                is_error: false,
                metadata: Default::default(),
            })
        }
    }
    struct Toolset;
    #[async_trait]
    impl ToolsetProvider for Toolset {
        fn tools_for_strategy(&self, _: EditStrategy) -> Vec<Arc<dyn Tool>> {
            vec![Arc::new(ApprovalTool)]
        }
        async fn snapshot_workspace(&self, _: &Path, _: &str) -> Result<String, AthenaError> {
            Ok("snapshot".into())
        }
        async fn restore_snapshot(&self, _: &Path, _: &str) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn generate_repo_map(&self, _: &Path) -> Result<String, AthenaError> {
            Ok(String::new())
        }
    }
    struct Hooks;
    #[async_trait]
    impl LifecycleHookBridge for Hooks {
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
                overwrite: None,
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
            Ok(StopHookOutcome {
                decision: "stop".into(),
                reason: None,
            })
        }
    }
    struct Customizations;
    #[async_trait]
    impl CustomizationProvider for Customizations {
        async fn load_customizations(&self, _: &Path) -> Result<CustomizationBundle, AthenaError> {
            Ok(CustomizationBundle::default())
        }
        fn skill_tools(&self, _: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
            Vec::new()
        }
    }

    mod recovery {
        include!("recovery_tests.rs");
    }
    mod isolated {
        include!("execution_tests.rs");
    }

    #[tokio::test]
    async fn research_scoped_public_conveniences_cannot_widen_persisted_policy() {
        let dir=tempfile::tempdir().unwrap();
        let workspace=dir.path().join("workspace");std::fs::create_dir(&workspace).unwrap();
        let sibling=dir.path().join("sibling");std::fs::create_dir(&sibling).unwrap();
        let kernel=AthenaKernel::open(dir.path().join("state.sqlite"),Arc::new(Provider(AtomicUsize::new(0))),Arc::new(Context),Arc::new(Toolset),Arc::new(Hooks),Arc::new(Customizations)).unwrap();
        let ordinary=kernel.create_session(workspace.clone(),ModelTarget::gpt_6_1_sol_default()).await.unwrap();
        let mut config=SessionConfig::new(workspace.clone(),ModelTarget::gpt_6_1_sol_default());config.research_mode=true;
        let research=kernel.create_session_with_config(config).await.unwrap();
        let mut scoped=kernel.clone();scoped.research_mode=true;scoped.delegation_parent=Some(research.session_id().into());
        assert!(scoped.resume_session(ordinary.session_id()).await.is_err(),"live ordinary sessions cannot be resumed through a research grant");
        let inherited=scoped.create_session(workspace.clone(),ModelTarget::gpt_6_1_sol_default()).await.unwrap();
        assert!(inherited.is_research());
        assert!(scoped.create_session(sibling.clone(),ModelTarget::gpt_6_1_sol_default()).await.is_err());
        let mut other=SessionConfig::new(sibling,ModelTarget::gpt_6_1_sol_default());other.research_mode=true;
        let other=kernel.create_session_with_config(other).await.unwrap();
        assert!(scoped.resume_session(other.session_id()).await.is_err(),"another research session does not grant its source workspace");
        let ordinary_id=ordinary.session_id().to_owned();drop(ordinary);
        assert!(scoped.resume_session(&ordinary_id).await.is_err(),"cold ordinary sessions cannot downgrade research");
        assert!(scoped.resume_session(research.session_id()).await.unwrap().is_research());
    }

    #[tokio::test]
    async fn dropping_kernel_and_session_releases_state_db_without_polling() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state.db");
        let workspace = dir.path().join("workspace");
        std::fs::create_dir(&workspace).unwrap();
        let kernel = AthenaKernel::open(&db, Arc::new(Provider(AtomicUsize::new(1))), Arc::new(Context), Arc::new(Toolset), Arc::new(Hooks), Arc::new(Customizations)).unwrap();
        let session = kernel.create_session(workspace, ModelTarget::gpt_6_1_sol_default()).await.unwrap();
        let events = session.submit_prompt("say done".into(), TaskPhase::Plan).await.unwrap().collect::<Vec<_>>().await;
        assert!(events.iter().all(Result::is_ok), "{events:?}");
        assert!(events.iter().any(|event| matches!(event, Ok(athena_contract::HarnessEvent::StreamDelta { delta: StreamDelta::TextDelta { delta }, .. }) if delta == "done")));
        drop(session);
        drop(kernel);
        // Deleting an open SQLite database fails on Windows with a sharing
        // violation; immediate success proves the writer closed on drop.
        std::fs::remove_file(&db).expect("kernel drop released state.db");
        dir.close().expect("data directory removable immediately after kernel drop");
    }

    #[tokio::test]
    async fn kernel_enforces_research_and_scope_export_bans_on_raw_and_redacted_paths() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        std::fs::create_dir(&workspace).unwrap();
        let kernel = AthenaKernel::open(dir.path().join("state.sqlite"), Arc::new(Provider(AtomicUsize::new(0))), Arc::new(Context), Arc::new(Toolset), Arc::new(Hooks), Arc::new(Customizations)).unwrap();
        let ordinary = kernel.create_session(workspace.clone(), ModelTarget::gpt_6_1_sol_default()).await.unwrap();
        let mut config = SessionConfig::new(workspace.clone(), ModelTarget::gpt_6_1_sol_default());
        config.research_mode = true;
        let research = kernel.create_session_with_config(config).await.unwrap();
        let dyn_kernel: Arc<dyn HarnessKernel> = Arc::new(kernel.clone());
        for format in [TrajectoryFormat::Markdown, TrajectoryFormat::AtroposJsonl, TrajectoryFormat::OpenhandsJsonl] {
            assert!(dyn_kernel.export_trajectory(ordinary.session_id(), format).await.is_ok());
            assert!(dyn_kernel.export_trajectory_redacted(ordinary.session_id(), format).await.is_ok());
            // Callers that skip the CLI pre-open check (protocol servers, the TUI)
            // still cannot export a research transcript on either path.
            let raw = dyn_kernel.export_trajectory(research.session_id(), format).await.unwrap_err();
            let redacted = dyn_kernel.export_trajectory_redacted(research.session_id(), format).await.unwrap_err();
            assert!(raw.to_string().contains("research safety") && redacted.to_string().contains("research safety"), "{raw} / {redacted}");
        }
        // The kernel handed to a research session's tools exports nothing, even
        // an ordinary session whose own policy would allow it.
        let mut scoped = kernel.clone();
        scoped.research_mode = true;
        assert!(HarnessKernel::export_trajectory(&scoped, ordinary.session_id(), TrajectoryFormat::Markdown).await.unwrap_err().to_string().contains("research safety"));
        assert!(scoped.export_trajectory_redacted(ordinary.session_id(), TrajectoryFormat::Markdown).await.unwrap_err().to_string().contains("research safety"));
        let mut isolated_scope = kernel.clone();
        isolated_scope.execution_scope = true;
        assert!(HarnessKernel::export_trajectory(&isolated_scope, ordinary.session_id(), TrajectoryFormat::Markdown).await.unwrap_err().to_string().contains("isolated backend unavailable"));
        assert!(isolated_scope.export_trajectory_redacted(ordinary.session_id(), TrajectoryFormat::Markdown).await.unwrap_err().to_string().contains("isolated backend unavailable"));
    }

    #[tokio::test]
    async fn resume_returns_live_session_and_preserves_its_pending_approval_queue() {
        let dir = tempfile::tempdir().unwrap();
        let kernel = AthenaKernel::open(
            dir.path().join("events.sqlite"),
            Arc::new(Provider(AtomicUsize::new(0))),
            Arc::new(Context),
            Arc::new(Toolset),
            Arc::new(Hooks),
            Arc::new(Customizations),
        )
        .unwrap();
        let original = kernel
            .create_session(dir.path().to_owned(), ModelTarget::gpt_6_1_sol_default())
            .await
            .unwrap();
        let mut events: EventStream = original
            .submit_prompt("request approval".into(), TaskPhase::Plan)
            .await
            .unwrap();
        let request_id = loop {
            if let athena_contract::HarnessEvent::ApprovalQueued { request, .. } =
                tokio::time::timeout(std::time::Duration::from_secs(3), events.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
            {
                break request.id;
            }
        };
        let resumed = kernel.resume_session(original.session_id()).await.unwrap();
        assert!(Arc::ptr_eq(&original, &resumed));
        resumed
            .resolve_approval(&request_id, ApprovalDecision::AllowOnce)
            .await
            .unwrap();
        let rest = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            events.collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        assert!(rest.into_iter().all(|event| event.is_ok()));
    }
}
