//! Hybrid episodic, procedural, and user-dialectic memory graph (`athena-memory`).
//!
//! Exclusive write lease: **Wave-3 Agent 3**.
//! Keep `AthenaMemoryStore` and `AthenaMemoryStore::open(...)` intact so
//! `athena-app` links cleanly.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{AthenaError, MemoryEngine, MemoryEntry, MemoryQuery, Tool};

pub struct AthenaMemoryStore {
    _db_path: PathBuf,
}

impl AthenaMemoryStore {
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self, AthenaError> {
        Ok(Self {
            _db_path: db_path.as_ref().to_path_buf(),
        })
    }
}

#[async_trait]
impl MemoryEngine for AthenaMemoryStore {
    async fn remember(&self, entry: MemoryEntry) -> Result<String, AthenaError> {
        Ok(entry.id)
    }

    async fn recall(&self, _query: &MemoryQuery) -> Result<Vec<MemoryEntry>, AthenaError> {
        Ok(Vec::new())
    }

    async fn forget(&self, _id: &str) -> Result<bool, AthenaError> {
        Ok(false)
    }

    async fn render_prompt_digest(
        &self,
        _cwd: &Path,
        _max_bytes: usize,
    ) -> Result<String, AthenaError> {
        Ok(String::new())
    }

    fn memory_tools(&self) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }
}
