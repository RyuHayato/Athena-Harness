//! Composition root binary (`athena`) linking all Athena Harness crates.
//!
//! READ-ONLY during parallel agent execution.

use std::path::PathBuf;
use std::sync::Arc;

use athena_context::AthenaContextEngine;
use athena_eval::AthenaEvalRunner;
use athena_memory::AthenaMemoryStore;
use athena_protocols::AthenaProtocolHub;
use athena_providers::MultiProtocolRouter;
use athena_runtime::AthenaKernel;
use athena_tools::AthenaToolset;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let data_dir = std::env::var_os("ATHENA_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            dirs::data_local_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("athena-harness")
        });
    std::fs::create_dir_all(&data_dir)?;
    let db_path = data_dir.join("state.db");
    let memory_db_path = data_dir.join("memory.db");

    let provider = Arc::new(MultiProtocolRouter::new_default());
    let context = Arc::new(AthenaContextEngine::new());
    let toolset = Arc::new(AthenaToolset::new());
    let protocols = Arc::new(AthenaProtocolHub::new());
    let memory = Arc::new(AthenaMemoryStore::open(memory_db_path)?);
    let eval = Arc::new(AthenaEvalRunner::new());
    let kernel = Arc::new(
        AthenaKernel::open(
            db_path,
            provider,
            context,
            toolset,
            protocols.clone(),
            protocols.clone(),
        )?
        .with_memory(memory)
        .with_eval(eval),
    );

    athena_cli::run_from_env(kernel, protocols).await
}
