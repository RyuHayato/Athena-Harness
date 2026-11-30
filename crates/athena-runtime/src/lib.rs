//! Async event-sourced kernel, SQLite WAL actor, approval queue, and verifier.
//!
//! Keep `AthenaKernel::open` public for `athena-app` linkage.

pub mod approvals;
pub mod checkpoints;
pub mod session;
pub mod store;
pub mod swarm;
pub mod swarm_merge;
pub mod trajectory;
pub mod verifier;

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

    pub fn with_sandbox_mode(mut self, mode: SandboxMode) -> Self {
        self.sandbox_mode = mode;
        self
    }

    pub fn with_verification(mut self, enabled: bool) -> Self {
        self.verification_enabled = enabled;
        self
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
        read_only: bool,
        worktree_path: Option<PathBuf>,
        swarm_depth: usize,
        sandbox_mode: SandboxMode,
        verification_enabled: bool,
        approval_policy: ApprovalPolicy,
        max_steps: Option<usize>,
        extra_tools: Vec<Arc<dyn Tool>>,
    ) -> Session {
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let approvals = Arc::new(ApprovalQueue::new(id.clone(), event_tx).with_policy(approval_policy));
        Session::new(
            id,
            cwd,
            target,
            self.provider.clone(),
            self.context.clone(),
            self.toolset.clone(),
            self.hooks.clone(),
            self.customizations.clone(),
            self.store.clone(),
            approvals,
            event_rx,
        )
        .with_runtime(
            self.memory.clone(),
            Some(Arc::new(self.clone())),
            read_only,
            worktree_path,
        )
        .with_options(sandbox_mode, verification_enabled, swarm_depth)
        .with_overrides(max_steps, extra_tools)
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
        )
    }

    pub(crate) async fn create_swarm_session(
        &self,
        cwd: PathBuf,
        target: ModelTarget,
        read_only: bool,
        worktree_path: Option<PathBuf>,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        let id = Uuid::new_v4().to_string();
        self.store
            .create_session(&id, &cwd, "Swarm subagent")
            .await?;
        self.store
            .set_session_policy(
                &id,
                store::SessionPolicy {
                    read_only,
                    worktree_path: worktree_path.clone(),
                    target: Some(target.clone()),
                    sandbox_mode: self.sandbox_mode,
                    verification_enabled: self.verification_enabled,
                    swarm_depth: 1,
                },
            )
            .await?;
        let session =
            self.make_configured_session(id.clone(), cwd, target, read_only, worktree_path, 1);
        session.load_turns().await?;
        let session = Arc::new(session);
        self.register_live_session(&id, &session);
        Ok(session)
    }

    fn register_live_session(&self, id: &str, session: &Arc<Session>) {
        let mut live = self
            .live_sessions
            .lock()
            .expect("live session registry poisoned");
        live.retain(|_, session| session.strong_count() > 0);
        live.insert(id.to_owned(), Arc::downgrade(session));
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
    pub async fn export_trajectory_redacted(
        &self,
        session_id: &str,
        format: TrajectoryFormat,
    ) -> Result<String, AthenaError> {
        trajectory::export_redacted(&self.store, session_id, format).await
    }
}

#[async_trait]
impl HarnessKernel for AthenaKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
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
        config: SessionConfig,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        let id = Uuid::new_v4().to_string();
        self.store
            .create_session(&id, &config.cwd, "New session")
            .await?;
        self.store
            .set_session_policy(
                &id,
                store::SessionPolicy {
                    read_only: config.read_only,
                    worktree_path: config.worktree_path.clone(),
                    target: Some(config.target.clone()),
                    sandbox_mode: config.sandbox_mode,
                    verification_enabled: config.verification_enabled,
                    swarm_depth: 0,
                },
            )
            .await?;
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
        if let Some(session) = self.live_session(session_id) {
            let session: Arc<dyn HarnessSession> = session;
            return Ok(session);
        }
        let (cwd, _) = self
            .store
            .session_details(session_id)
            .await?
            .ok_or_else(|| AthenaError::Storage(format!("unknown session {session_id}")))?;
        let policy = self.store.session_policy(session_id).await?;
        let target = policy
            .target
            .unwrap_or_else(ModelTarget::gpt_6_1_sol_default);
        let session = self
            .make_configured_session(
                session_id.to_owned(),
                cwd,
                target,
                policy.read_only,
                policy.worktree_path,
                policy.swarm_depth,
            )
            .with_options(
                policy.sandbox_mode,
                policy.verification_enabled,
                policy.swarm_depth,
            );
        session.load_turns().await?;
        let session = Arc::new(session);
        self.register_live_session(session_id, &session);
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
        swarm::run(self, cwd, specs, max_concurrency).await
    }

    async fn export_trajectory(
        &self,
        session_id: &str,
        format: TrajectoryFormat,
    ) -> Result<String, AthenaError> {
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
        self.memory.clone()
    }

    async fn run_eval_suite(
        &self,
        tasks: Vec<EvalTaskSpec>,
        k: usize,
        max_concurrency: usize,
    ) -> Result<EvalSuiteReport, AthenaError> {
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
