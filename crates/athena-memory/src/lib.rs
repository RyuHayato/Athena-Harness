//! Offline hybrid memory with auditable supersession and nonblocking async access.

mod curator;
mod digest;
pub mod graph;
pub mod hygiene;
mod ranking;
mod store;
mod tools;

pub use athena_contract::CompletedToolExecution;
pub use store::normalize_workspace;

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, ConversationTurn, MemoryEngine, MemoryEntry, MemoryQuery, Tool,
};

/// Cloneable handle to a single-writer SQLite memory graph.
#[derive(Clone)]
pub struct AthenaMemoryStore {
    actor: Arc<store::Actor>,
}

impl AthenaMemoryStore {
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self, AthenaError> {
        Ok(Self {
            actor: store::open_actor(db_path.as_ref())?,
        })
    }
}

#[async_trait]
impl MemoryEngine for AthenaMemoryStore {
    async fn remember(&self, entry: MemoryEntry) -> Result<String, AthenaError> {
        self.store_entry(entry).await
    }

    async fn recall(&self, query: &MemoryQuery) -> Result<Vec<MemoryEntry>, AthenaError> {
        self.search_entries(query).await
    }

    async fn forget(&self, id: &str) -> Result<bool, AthenaError> {
        self.retire_entry(id, None).await
    }

    async fn render_prompt_digest(
        &self,
        cwd: &Path,
        max_bytes: usize,
    ) -> Result<String, AthenaError> {
        digest::render_prompt_digest(self, cwd, max_bytes).await
    }

    fn memory_tools(&self) -> Vec<Arc<dyn Tool>> {
        tools::memory_tools(self)
    }

    async fn import_markdown(&self, cwd: &Path) -> Result<(), AthenaError> {
        self.import_markdown_files(cwd).await
    }

    async fn export_markdown(&self, cwd: &Path) -> Result<(), AthenaError> {
        self.export_markdown_files(cwd).await
    }

    async fn curate_from_turns(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
    ) -> Result<Vec<String>, AthenaError> {
        AthenaMemoryStore::curate_from_turns(self, workspace, session_id, turns).await
    }

    async fn curate_from_execution_evidence(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
        evidence: &[CompletedToolExecution],
    ) -> Result<Vec<String>, AthenaError> {
        AthenaMemoryStore::curate_from_execution_evidence(self, workspace, session_id, turns, evidence)
            .await
    }
}
