//! Async event-sourced kernel, SQLite WAL actor, approval queue, and verifier.
//!
//! Keep `AthenaKernel::open` public for `athena-app` linkage.

pub mod approvals;
pub mod session;
pub mod store;
pub mod verifier;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, ContextEngine, CustomizationProvider, HarnessKernel, HarnessSession,
    LifecycleHookBridge, ModelTarget, ProviderAdapter, SessionSummary, ToolsetProvider,
};
use tokio::sync::mpsc;
use uuid::Uuid;

use approvals::ApprovalQueue;
use session::Session;
use store::EventStore;

pub struct AthenaKernel {
    store: EventStore,
    provider: Arc<dyn ProviderAdapter>,
    context: Arc<dyn ContextEngine>,
    toolset: Arc<dyn ToolsetProvider>,
    hooks: Arc<dyn LifecycleHookBridge>,
    customizations: Arc<dyn CustomizationProvider>,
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
        })
    }

    fn make_session(&self, id: String, cwd: PathBuf, target: ModelTarget) -> Session {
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
        let session = self.make_session(
            session_id.to_owned(),
            cwd,
            ModelTarget::gpt_6_1_sol_default(),
        );
        session.load_turns().await?;
        Ok(Arc::new(session))
    }

    async fn search_sessions(&self, query: &str) -> Result<Vec<SessionSummary>, AthenaError> {
        self.store.search_sessions(query, 100).await
    }
}
