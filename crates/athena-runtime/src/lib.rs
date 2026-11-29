//! Async event-sourced kernel, SQLite WAL actor, approval queue, and verifier.
//!
//! Keep `AthenaKernel::open` public for `athena-app` linkage.

pub mod approvals;
pub mod session;
pub mod store;
pub mod swarm;
pub mod trajectory;
pub mod verifier;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, ContextEngine, CustomizationProvider, DiscoveredModel, EvalEngine,
    EvalSuiteReport, EvalTaskSpec, HarnessKernel, HarnessSession, LifecycleHookBridge,
    MemoryEngine, ModelTarget, ProviderAdapter, SessionSummary, SubagentResult, SubagentSpec,
    ToolsetProvider, TrajectoryFormat,
};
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

    fn make_session(&self, id: String, cwd: PathBuf, target: ModelTarget) -> Session {
        self.make_configured_session(id, cwd, target, false, None)
    }

    fn make_configured_session(
        &self,
        id: String,
        cwd: PathBuf,
        target: ModelTarget,
        read_only: bool,
        worktree_path: Option<PathBuf>,
    ) -> Session {
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let approvals = Arc::new(ApprovalQueue::new(id.clone(), event_tx));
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
                },
            )
            .await?;
        let session = self.make_configured_session(id, cwd, target, read_only, worktree_path);
        session.load_turns().await?;
        Ok(Arc::new(session))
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
        let session = self.make_session(id, cwd, target);
        session.load_turns().await?;
        Ok(Arc::new(session))
    }

    async fn resume_session(
        &self,
        session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        let (cwd, _) = self
            .store
            .session_details(session_id)
            .await?
            .ok_or_else(|| AthenaError::Storage(format!("unknown session {session_id}")))?;
        let policy = self.store.session_policy(session_id).await?;
        let session = self.make_configured_session(
            session_id.to_owned(),
            cwd,
            ModelTarget::gpt_6_1_sol_default(),
            policy.read_only,
            policy.worktree_path,
        );
        session.load_turns().await?;
        Ok(Arc::new(session))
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
        });
        eval.run_suite(kernel, tasks, k, max_concurrency).await
    }
}
