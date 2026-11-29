//! Prefix-stable prompt assembly, reasoning gears, and session context tools.

pub mod assembler;
pub mod budget;
pub mod context_tools;
pub mod gearbox;
pub mod telemetry;

use std::sync::Arc;

use athena_contract::{
    AthenaError, CompactionResult, ContextEngine, ConversationTurn, ModelInvocationRequest,
    ModelTarget, TaskPhase, Tool, ToolSchema,
};

pub use assembler::prefix_fingerprint;
pub use budget::{BudgetEstimate, BudgetPolicy, TurnBudget};
pub use context_tools::{CacheTelemetry, ContextStore, SessionContextSnapshot, UsageTelemetry};

/// A clone shares per-session context with every tool it has issued.
#[derive(Clone, Default)]
pub struct AthenaContextEngine {
    state: ContextStore,
    budget_policy: BudgetPolicy,
}

impl AthenaContextEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_store(state: ContextStore) -> Self {
        Self {
            state,
            budget_policy: BudgetPolicy::default(),
        }
    }

    pub fn with_budget_policy(mut self, policy: BudgetPolicy) -> Self {
        self.budget_policy = policy;
        self
    }

    pub fn budget_policy(&self) -> BudgetPolicy {
        self.budget_policy
    }

    pub fn estimate_budget(&self, request: &ModelInvocationRequest) -> BudgetEstimate {
        budget::estimate_budget(request, self.budget_policy)
    }

    pub fn estimate_request_token_pressure(&self, request: &ModelInvocationRequest) -> f32 {
        self.estimate_budget(request).token_pressure
    }

    /// Use provider/tokenizer usage as a one-call estimate override.
    pub fn estimate_token_pressure_with_override(
        &self,
        request: &ModelInvocationRequest,
        estimated_input_tokens: usize,
    ) -> f32 {
        budget::pressure_with_input_override(request, self.budget_policy, estimated_input_tokens)
    }

    pub fn record_request_usage(
        &self,
        session_id: &str,
        request: &ModelInvocationRequest,
        usage: UsageTelemetry,
    ) {
        self.state.record_usage(session_id, request, usage);
    }

    pub fn target_cache_telemetry(
        &self,
        session_id: &str,
        target: &ModelTarget,
    ) -> Option<CacheTelemetry> {
        self.state.cache_telemetry(session_id, target)
    }

    pub fn estimate_token_pressure(
        &self,
        turns: &[ConversationTurn],
        max_context_tokens: usize,
    ) -> f32 {
        <Self as ContextEngine>::estimate_token_pressure(self, turns, max_context_tokens)
    }

    pub fn record_usage(
        &self,
        session_id: &str,
        input_tokens: u64,
        cached_tokens: u64,
        output_tokens: u64,
        cost_usd: f64,
    ) {
        <Self as ContextEngine>::record_usage(
            self,
            session_id,
            input_tokens,
            cached_tokens,
            output_tokens,
            cost_usd,
        );
    }

    pub fn cache_telemetry(
        &self,
        session_id: &str,
    ) -> Option<athena_contract::CacheTelemetrySnapshot> {
        <Self as ContextEngine>::cache_telemetry(self, session_id)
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
        let request = assembler::assemble_request(
            session_id,
            target,
            system_instructions,
            repo_map,
            tools,
            turns,
            previous_response_id,
        );
        self.state.observe_request(&request, self.budget_policy);
        request
    }

    fn model_context_tools(&self) -> Vec<Arc<dyn Tool>> {
        context_tools::model_context_tools(self.state.clone())
    }

    fn estimate_token_pressure(
        &self,
        turns: &[ConversationTurn],
        max_context_tokens: usize,
    ) -> f32 {
        if max_context_tokens == 0 {
            return 0.0;
        }
        let input_tokens = turns.iter().fold(0usize, |sum, turn| {
            sum.saturating_add(budget::estimate_turn_tokens(turn))
        });
        (input_tokens as f64 / max_context_tokens as f64).clamp(0.0, 1.0) as f32
    }

    fn record_usage(
        &self,
        session_id: &str,
        input_tokens: u64,
        cached_tokens: u64,
        output_tokens: u64,
        cost_usd: f64,
    ) {
        self.state.record_usage_current(
            session_id,
            UsageTelemetry {
                input_tokens,
                cached_input_tokens: cached_tokens,
                output_tokens,
                cost_usd,
            },
        );
    }

    fn cache_telemetry(&self, session_id: &str) -> Option<athena_contract::CacheTelemetrySnapshot> {
        self.state.cache_telemetry_snapshot(session_id)
    }
}
