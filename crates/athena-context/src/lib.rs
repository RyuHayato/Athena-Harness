//! Prefix-stable prompt assembly, reasoning gears, and session context tools.

pub mod assembler;
pub mod context_tools;
pub mod gearbox;

use std::sync::Arc;

use athena_contract::{
    AthenaError, CompactionResult, ContextEngine, ConversationTurn, ModelInvocationRequest,
    ModelTarget, TaskPhase, Tool, ToolSchema,
};

pub use assembler::prefix_fingerprint;
pub use context_tools::{ContextStore, SessionContextSnapshot};

/// A clone shares per-session context with every tool it has issued.
#[derive(Clone, Default)]
pub struct AthenaContextEngine {
    state: ContextStore,
}

impl AthenaContextEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_store(state: ContextStore) -> Self {
        Self { state }
    }

    pub fn context_store(&self) -> ContextStore {
        self.state.clone()
    }

    pub fn session_snapshot(&self, session_id: &str) -> Option<SessionContextSnapshot> {
        self.state.session_snapshot(session_id)
    }

    /// True after 60 newly observed conversation turns since native compaction.
    /// Synthetic summaries and repeated assembly of the same turn do not count.
    pub fn compaction_due(&self, session_id: &str) -> bool {
        self.state.compaction_due(session_id)
    }

    /// Register a successful native compaction, never a speculative local fold.
    /// The original turns remain in the store for inspection and pin recovery.
    pub fn apply_compaction(
        &self,
        session_id: &str,
        result: CompactionResult,
    ) -> Result<ConversationTurn, AthenaError> {
        self.state.apply_compaction(session_id, result)
    }
}

impl ContextEngine for AthenaContextEngine {
    fn select_gear(
        &self,
        base_target: &ModelTarget,
        phase: TaskPhase,
        token_pressure: f32,
        retry_count: u32,
    ) -> ModelTarget {
        gearbox::select_gear(base_target, phase, token_pressure, retry_count)
    }

    fn assemble_request(
        &self,
        session_id: &str,
        target: &ModelTarget,
        system_instructions: &str,
        repo_map: &str,
        tools: Vec<ToolSchema>,
        turns: Vec<ConversationTurn>,
        previous_response_id: Option<String>,
    ) -> ModelInvocationRequest {
        let turns = self.state.assemble_turns(session_id, target, turns);
        assembler::assemble_request(
            session_id,
            target,
            system_instructions,
            repo_map,
            tools,
            turns,
            previous_response_id,
        )
    }

    fn model_context_tools(&self) -> Vec<Arc<dyn Tool>> {
        context_tools::model_context_tools(self.state.clone())
    }
}
