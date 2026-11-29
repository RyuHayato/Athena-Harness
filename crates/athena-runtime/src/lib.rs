//! Async event-sourced kernel, single-writer SQLite WAL actor, non-blocking
//! approval queue, and anti-"polite liar" verification gate (`athena-runtime`).
//!
//! Exclusive write lease: **Agent 2**.
//! Keep `AthenaKernel` and `AthenaKernel::open(...)` intact so `athena-app` links cleanly.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, AthenaError, ContextEngine, CustomizationProvider, EventStream, HarnessEvent,
    HarnessKernel, HarnessSession, LifecycleHookBridge, ModelTarget, ProviderAdapter,
    SessionSummary, TaskPhase, ToolsetProvider,
};
use chrono::Utc;
use futures::stream;
use uuid::Uuid;

pub struct AthenaKernel {
    _db_path: PathBuf,
    _provider: Arc<dyn ProviderAdapter>,
    _context: Arc<dyn ContextEngine>,
    _toolset: Arc<dyn ToolsetProvider>,
    _hooks: Arc<dyn LifecycleHookBridge>,
    _customizations: Arc<dyn CustomizationProvider>,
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
            _db_path: db_path.as_ref().to_path_buf(),
            _provider: provider,
            _context: context,
            _toolset: toolset,
            _hooks: hooks,
            _customizations: customizations,
        })
    }
}

struct StubSession {
    id: String,
    cwd: PathBuf,
    target: RwLock<ModelTarget>,
}

#[async_trait]
impl HarnessSession for StubSession {
    fn session_id(&self) -> &str {
        &self.id
    }

    fn current_target(&self) -> ModelTarget {
        self.target.read().expect("target lock").clone()
    }

    async fn submit_prompt(
        &self,
        _prompt: String,
        _phase: TaskPhase,
    ) -> Result<EventStream, AthenaError> {
        let evt = HarnessEvent::SessionStarted {
            session_id: self.id.clone(),
            cwd: self.cwd.clone(),
            timestamp: Utc::now(),
        };
        Ok(Box::pin(stream::iter(vec![Ok(evt)])))
    }

    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Ok("stub_sha".to_string())
    }

    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
        Ok(Uuid::new_v4().to_string())
    }

    async fn resolve_approval(
        &self,
        _request_id: &str,
        _decision: ApprovalDecision,
    ) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn switch_model(&self, target: ModelTarget) -> Result<(), AthenaError> {
        *self.target.write().expect("target lock") = target;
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
        Ok(Arc::new(StubSession {
            id: Uuid::new_v4().to_string(),
            cwd,
            target: RwLock::new(target),
        }))
    }

    async fn resume_session(
        &self,
        session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(StubSession {
            id: session_id.to_string(),
            cwd: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            target: RwLock::new(ModelTarget::gpt_6_1_sol_default()),
        }))
    }

    async fn search_sessions(&self, _query: &str) -> Result<Vec<SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}
