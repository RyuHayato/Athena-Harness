//! Polymorphic ACI tools (`hashline`, `apply_patch`, `str_replace`), ConPTY-safe shell,
//! structural repo-map search, Shadow-Git, and Worktree manager (`athena-tools`).
//!
//! Exclusive write lease: **Agent 2**.
//! Keep `AthenaToolset` and `AthenaToolset::new()` intact so `athena-app` links cleanly.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{AthenaError, EditStrategy, Tool, ToolsetProvider};

#[derive(Default)]
pub struct AthenaToolset;

impl AthenaToolset {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl ToolsetProvider for AthenaToolset {
    fn tools_for_strategy(&self, _strategy: EditStrategy) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }

    async fn snapshot_workspace(&self, _cwd: &Path, _label: &str) -> Result<String, AthenaError> {
        Ok("stub_shadow_sha".to_string())
    }

    async fn restore_snapshot(&self, _cwd: &Path, _sha: &str) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn generate_repo_map(&self, _root: &Path) -> Result<String, AthenaError> {
        Ok(String::new())
    }
}
