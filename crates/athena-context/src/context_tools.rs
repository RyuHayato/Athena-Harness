//! Session-scoped tools preserve originals until a confirmed compaction boundary.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::assembler::prefix_fingerprint;
use crate::budget::{estimate_budget, BudgetEstimate, BudgetPolicy, TurnBudget};
use crate::telemetry::{
    cached_input_fraction, estimated_cached_savings, finite_saturating_add, savings_basis,
};
use async_trait::async_trait;
use athena_contract::{
    AthenaError, CacheTelemetrySnapshot, CompactionResult, ContentBlock, ConversationTurn,
    ModelInvocationRequest, ModelTarget, ServiceTier, Tool, ToolExecutionContext, ToolOutput,
    ToolSchema, TurnRole, WireProtocol,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub const DEFAULT_COMPACTION_INTERVAL: usize = 60;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CacheTelemetry {
    pub target_key: String,
    pub provider_id: String,
    pub model_id: String,
    pub wire_protocol: Option<WireProtocol>,
    pub service_tier: Option<ServiceTier>,
    pub estimated_savings_basis: String,
    pub latest_prefix_fingerprint: Option<String>,
    pub prefix_invalidations: u64,
    pub request_count: u64,
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub output_tokens: u64,
    pub cost_usd: f64,
    pub estimated_savings_usd: f64,
    pub cached_input_fraction: f64,
    pub last_input_tokens: u64,
    pub last_cached_input_tokens: u64,
    pub last_output_tokens: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageTelemetry {
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub output_tokens: u64,
    pub cost_usd: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionContextSnapshot {
    /// Archival turns, including originals retained across native compaction.
    pub turns: Vec<ConversationTurn>,
    pub max_context_tokens: usize,
    pub turns_since_compaction: usize,
    pub compaction_due: bool,
    pub budget_estimate: Option<BudgetEstimate>,
    pub telemetry_by_target: BTreeMap<String, CacheTelemetry>,
}

#[derive(Clone)]
struct AnchoredTurn {
    after_turn_id: Option<String>,
    turn: ConversationTurn,
}

#[derive(Default)]
struct SessionState {
    turns: Vec<ConversationTurn>,
    extras: Vec<AnchoredTurn>,
    pinned: BTreeMap<String, bool>,
    folded: BTreeMap<String, String>,
    native_boundaries: BTreeSet<String>,
    seen_turn_ids: BTreeSet<String>,
    last_compaction_count: usize,
    max_context_tokens: usize,
    wire_protocol: Option<WireProtocol>,
    budget_estimate: Option<BudgetEstimate>,
    budget_policy: BudgetPolicy,
    /// Model-controlled limits survive assemblies but cannot loosen operator caps.
    dynamic_budget_policy: Option<BudgetPolicy>,
    unpriced_usage_records: u64,
    budget_target_key: Option<String>,
    last_assembled_target: Option<ModelTarget>,
    last_assembled_target_key: Option<String>,
    last_assembled_prefix_fingerprint: Option<String>,
    last_request_at: Option<chrono::DateTime<chrono::Utc>>,
    telemetry_by_target: BTreeMap<String, CacheTelemetry>,
}

impl SessionState {
    fn effective_budget_policy(&self) -> BudgetPolicy {
        self.budget_policy
            .with_model_limits(self.dynamic_budget_policy.unwrap_or_default())
    }

    fn cumulative_usage(&self) -> (u64, Option<f64>) {
        let (tokens, known_cost) =
            self.telemetry_by_target
                .values()
                .fold((0u64, 0.0f64), |(tokens, cost), telemetry| {
                    (
                        tokens
                            .saturating_add(telemetry.input_tokens)
                            .saturating_add(telemetry.output_tokens),
                        finite_saturating_add(cost, telemetry.cost_usd),
                    )
                });
        (
            tokens,
            (self.unpriced_usage_records == 0).then_some(known_cost),
        )
    }

    fn turns_since_compaction(&self) -> usize {
        self.seen_turn_ids
            .len()
            .saturating_sub(self.last_compaction_count)
    }

    fn snapshot(&self) -> SessionContextSnapshot {
        let turns_since_compaction = self.turns_since_compaction();
        SessionContextSnapshot {
            turns: self.turns.clone(),
            max_context_tokens: self.max_context_tokens,
            turns_since_compaction,
            compaction_due: turns_since_compaction >= DEFAULT_COMPACTION_INTERVAL,
            budget_estimate: self.budget_estimate,
            telemetry_by_target: self.telemetry_by_target.clone(),
        }
    }

    fn apply_overrides(&self, turns: &mut [ConversationTurn]) {
        for turn in turns.iter_mut() {
            if let Some(pinned) = self.pinned.get(&turn.id) {
                turn.pinned = *pinned;
            }
            if let Some(folded) = self.folded.get(&turn.id) {
                turn.folded_into_turn_id = Some(folded.clone());
            }
        }
        // A pin may predate its result, or arrive as metadata in the runtime
        // transcript. Protect the whole transaction known at assembly time.
        let pinned = turns
            .iter()
            .filter(|turn| turn.pinned)
            .map(|turn| turn.id.clone())
            .collect();
        let protected = expand_tool_pairs(turns, &pinned);
        for turn in turns {
            turn.pinned |= protected.contains(&turn.id);
        }
    }

    fn projected_turns(&self) -> Vec<ConversationTurn> {
        let boundaries: BTreeMap<_, _> = self
            .turns
            .iter()
            .enumerate()
            .filter(|(_, turn)| self.native_boundaries.contains(&turn.id))
            .map(|(index, turn)| (turn.id.as_str(), index))
            .collect();
        // Only boundaries the current protocol can replay natively may hide
        // their folded originals. Foreign signatures and readable summaries
        // are portable context, not native state that can replace history.
        let consumable: BTreeSet<usize> = self
            .turns
            .iter()
            .enumerate()
            .filter(|(_, turn)| self.native_boundaries.contains(&turn.id))
            .filter(|(_, turn)| boundary_replays_natively(turn, self.wire_protocol))
            .map(|(index, _)| index)
            .collect();
        self.turns
            .iter()
            .enumerate()
            .filter(|(index, turn)| {
                if turn.pinned {
                    return true;
                }
                match turn
                    .folded_into_turn_id
                    .as_deref()
                    .and_then(|id| boundaries.get(id))
                {
                    // A consumable boundary archives the original natively;
                    // a foreign one must keep restoring its originals.
                    Some(boundary) if *boundary > *index => !consumable.contains(boundary),
                    _ => true,
                }
            })
            .map(|(_, turn)| turn.clone())
            .collect()
    }

    fn append_extra(&mut self, turn: ConversationTurn) {
        self.extras.push(AnchoredTurn {
            after_turn_id: self.turns.last().map(|turn| turn.id.clone()),
            turn: turn.clone(),
        });
        self.turns.push(turn);
    }
}

/// True when the boundary's opaque state replays natively on this protocol,
/// so hiding its folded originals is safe. A foreign state block travels as
/// portable text and must retain the archival turns it cannot decrypt.
fn boundary_replays_natively(turn: &ConversationTurn, wire_protocol: Option<WireProtocol>) -> bool {
    match (turn.blocks.first(), wire_protocol) {
        (
            Some(ContentBlock::EncryptedReasoning { encrypted_content }),
            Some(WireProtocol::OpenaiResponses),
        ) => !encrypted_content.starts_with("anthropic_redacted:"),
        (
            Some(ContentBlock::Compaction {
                payload,
                signature: None,
            }),
            Some(WireProtocol::OpenaiResponses),
        ) => {
            let opaque = |item: &Value| {
                matches!(item["type"].as_str(), Some("reasoning" | "compaction"))
                    && item["encrypted_content"].is_string()
            };
            serde_json::from_str::<Value>(payload).is_ok_and(|value| {
                value
                    .as_array()
                    .map_or_else(|| opaque(&value), |items| items.iter().any(opaque))
            })
        }
        (
            Some(ContentBlock::Compaction {
                signature: Some(signature),
                ..
            }),
            Some(WireProtocol::AnthropicMessages),
        ) => !signature.is_empty(),
        _ => false,
    }
}

/// Retain at most this many sessions, evicting the least recently accessed.
const MAX_STORE_SESSIONS: usize = 512;

#[derive(Default)]
struct StoreInner {
    sessions: BTreeMap<String, SessionState>,
    order: VecDeque<String>,
}

impl StoreInner {
    fn touch(&mut self, id: &str) {
        if self.order.back().is_some_and(|latest| latest == id) {
            return;
        }
        if let Some(at) = self.order.iter().position(|entry| entry == id) {
            let key = self.order.remove(at).expect("position exists");
            self.order.push_back(key);
        }
    }

    fn get_mut(&mut self, id: &str) -> Option<&mut SessionState> {
        self.touch(id);
        self.sessions.get_mut(id)
    }

    fn entry(&mut self, id: &str) -> &mut SessionState {
        if self.sessions.contains_key(id) {
            self.touch(id);
        } else {
            if self.sessions.len() == MAX_STORE_SESSIONS {
                let oldest = self.order.pop_front().expect("full store has entries");
                self.sessions.remove(&oldest);
            }
            self.order.push_back(id.to_owned());
        }
        self.sessions.entry(id.to_owned()).or_default()
    }
}

/// Clones share state, while each session id has isolated turns and mutations.
#[derive(Clone, Default)]
pub struct ContextStore {
    inner: Arc<Mutex<StoreInner>>,
}

impl ContextStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, StoreInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn session_snapshot(&self, session_id: &str) -> Option<SessionContextSnapshot> {
        self.lock()
            .get_mut(session_id)
            .map(|state| state.snapshot())
    }

    pub fn compaction_due(&self, session_id: &str) -> bool {
        self.lock()
            .get_mut(session_id)
            .is_some_and(|state| state.turns_since_compaction() >= DEFAULT_COMPACTION_INTERVAL)
    }

    pub(crate) fn observe_request(&self, req: &ModelInvocationRequest, policy: BudgetPolicy) {
        let mut inner = self.lock();
        let state = inner.entry(&req.session_id);
        state.max_context_tokens = req.target.max_context_tokens;
        state.wire_protocol = Some(req.target.wire_protocol);
        state.budget_estimate = Some(estimate_budget(req, policy));
        state.budget_policy = policy;
        let key = target_key(&req.target);
        let fingerprint = prefix_fingerprint(req);
        state.budget_target_key = Some(key.clone());
        state.last_assembled_target = Some(req.target.clone());
        state.last_assembled_target_key = Some(key);
        state.last_assembled_prefix_fingerprint = Some(fingerprint);
        observe_prefix(state, req);
    }

    /// Record provider-reported usage against this exact session and model target.
    pub fn record_usage(
        &self,
        session_id: &str,
        req: &ModelInvocationRequest,
        usage: UsageTelemetry,
    ) {
        // Preserve numeric-only telemetry's existing invalid-cost filtering.
        // Callers with pricing knowledge must use `record_usage_with_cost`.
        let cost = if usage.cost_usd.is_finite() && usage.cost_usd >= 0.0 {
            usage.cost_usd
        } else {
            0.0
        };
        self.record_usage_with_cost(session_id, req, usage, Some(cost));
    }

    /// Record explicit cost knowledge for the actual provider/fallback target.
    /// `None` remains unknown even after later priced usage is recorded.
    pub fn record_usage_with_cost(
        &self,
        session_id: &str,
        req: &ModelInvocationRequest,
        usage: UsageTelemetry,
        cost_usd: Option<f64>,
    ) {
        let mut inner = self.lock();
        let state = inner.entry(session_id);
        let cost_usd = cost_usd.filter(|cost| cost.is_finite() && *cost >= 0.0);
        if cost_usd.is_none() {
            state.unpriced_usage_records = state.unpriced_usage_records.saturating_add(1);
        }
        let key = target_key(&req.target);
        let fingerprint = prefix_fingerprint(req);
        if state.last_assembled_target_key.as_deref() == Some(key.as_str())
            && state.last_assembled_prefix_fingerprint.as_deref() == Some(fingerprint.as_str())
        {
            state.max_context_tokens = req.target.max_context_tokens;
            state.wire_protocol = Some(req.target.wire_protocol);
            update_budget_with_actual_input(&mut state.budget_estimate, usage.input_tokens);
        }
        let telemetry = state
            .telemetry_by_target
            .entry(key.clone())
            .or_insert_with(|| telemetry_for_target(&req.target, key));
        update_target_metadata(telemetry, &req.target);
        aggregate_usage(telemetry, fingerprint, usage, cost_usd);
    }

    /// Record usage against the most recently assembled session target.
    /// The target and prefix identity are captured during request assembly.
    pub fn record_usage_current(&self, session_id: &str, usage: UsageTelemetry) {
        // Compatibility only: this numeric API cannot distinguish free from
        // unpriced usage. Explicit cost knowledge uses the method below.
        let cost = if usage.cost_usd.is_finite() && usage.cost_usd >= 0.0 {
            usage.cost_usd
        } else {
            0.0
        };
        self.record_usage_current_with_cost(session_id, usage, Some(cost));
    }

    /// Compatibility path for callers that know the assembled target was used.
    /// Routers with fallback selection should use `record_usage_with_cost`.
    pub fn record_usage_current_with_cost(
        &self,
        session_id: &str,
        usage: UsageTelemetry,
        cost_usd: Option<f64>,
    ) {
        let mut inner = self.lock();
        let Some(state) = inner.get_mut(session_id) else {
            return;
        };
        let (Some(key), Some(fingerprint)) = (
            state.last_assembled_target_key.clone(),
            state.last_assembled_prefix_fingerprint.clone(),
        ) else {
            return;
        };
        let Some(target) = state.last_assembled_target.clone() else {
            return;
        };
        if state.budget_target_key.as_deref() == Some(key.as_str()) {
            update_budget_with_actual_input(&mut state.budget_estimate, usage.input_tokens);
        }
        let cost_usd = cost_usd.filter(|cost| cost.is_finite() && *cost >= 0.0);
        if cost_usd.is_none() {
            state.unpriced_usage_records = state.unpriced_usage_records.saturating_add(1);
        }
        let telemetry = state
            .telemetry_by_target
            .entry(key.clone())
            .or_insert_with(|| telemetry_for_target(&target, key));
        update_target_metadata(telemetry, &target);
        aggregate_usage(telemetry, fingerprint, usage, cost_usd);
    }

    /// Return telemetry isolated to the given session and full target identity.
    pub fn cache_telemetry(
        &self,
        session_id: &str,
        target: &ModelTarget,
    ) -> Option<CacheTelemetry> {
        self.lock()
            .get_mut(session_id)
            .and_then(|state| state.telemetry_by_target.get(&target_key(target)))
            .cloned()
    }

    /// Cumulative cache and usage telemetry across every target in this session.
    pub fn cache_telemetry_snapshot(&self, session_id: &str) -> Option<CacheTelemetrySnapshot> {
        let mut inner = self.lock();
        let state = inner.get_mut(session_id)?;
        Some(crate::telemetry::session_snapshot(
            session_id,
            state.telemetry_by_target.values(),
        ))
    }

    /// Current operator caps intersected with session-scoped model limits.
    pub(crate) fn effective_budget_policy(
        &self,
        session_id: &str,
        operator: BudgetPolicy,
    ) -> BudgetPolicy {
        self.lock()
            .get_mut(session_id)
            .map(|state| {
                operator.with_model_limits(state.dynamic_budget_policy.unwrap_or_default())
            })
            .unwrap_or(operator)
    }

    /// Cumulative tokens and explicit cost knowledge across all used targets.
    /// No usage is known zero; any unpriced usage makes the total unknown.
    pub fn cumulative_session_usage(&self, session_id: &str) -> (u64, Option<f64>) {
        self.lock()
            .get_mut(session_id)
            .map(|state| state.cumulative_usage())
            .unwrap_or((0, Some(0.0)))
    }

    pub(crate) fn assemble_turns(
        &self,
        session_id: &str,
        target: &ModelTarget,
        mut turns: Vec<ConversationTurn>,
    ) -> (Vec<ConversationTurn>, Option<i64>) {
        let mut inner = self.lock();
        let state = inner.entry(session_id);
        state.max_context_tokens = target.max_context_tokens;
        state.wire_protocol = Some(target.wire_protocol);
        let extra_ids: BTreeSet<_> = state.extras.iter().map(|extra| &extra.turn.id).collect();
        for turn in &turns {
            if !extra_ids.contains(&turn.id) {
                state.seen_turn_ids.insert(turn.id.clone());
            }
        }
        // Preserve the chronological insertion point of local summaries when
        // the runtime later supplies additional turns from its own transcript.
        for extra in &state.extras {
            if turns.iter().any(|turn| turn.id == extra.turn.id) {
                continue;
            }
            let at = extra
                .after_turn_id
                .as_ref()
                .and_then(|id| turns.iter().position(|turn| &turn.id == id))
                .map(|index| index + 1)
                .unwrap_or(turns.len());
            turns.insert(at, extra.turn.clone());
        }
        state.apply_overrides(&mut turns);
        state.turns = turns;
        // Observed inter-request idle gap drives adaptive Anthropic cache
        // TTL selection for the static prefix.
        let now = Utc::now();
        let idle_gap_secs = state.last_request_at.map(|last| (now - last).num_seconds());
        state.last_request_at = Some(now);
        (state.projected_turns(), idle_gap_secs)
    }

    pub fn apply_compaction(
        &self,
        session_id: &str,
        result: CompactionResult,
    ) -> Result<ConversationTurn, AthenaError> {
        if !matches!(
            result.compacted_block,
            ContentBlock::Compaction { .. } | ContentBlock::EncryptedReasoning { .. }
        ) {
            return Err(tool_error(
                "context_fold",
                "native compaction must return an opaque compaction or encrypted block",
            ));
        }
        let mut inner = self.lock();
        let state = inner
            .get_mut(session_id)
            .ok_or_else(|| tool_error("context_fold", "unknown session"))?;
        let ids: BTreeSet<_> = result.replaced_turn_ids.into_iter().collect();
        // Validate the entire transaction before publishing a boundary. Skipping
        // just its pinned members would leave orphaned tool calls or results.
        let expanded = expand_tool_pairs(&state.turns, &ids);
        validate_ids(state, &expanded, "context_fold", false)?;
        let turn = summary_turn(state, "compact", vec![result.compacted_block]);
        for id in expanded {
            state.folded.insert(id, turn.id.clone());
        }
        for original in &mut state.turns {
            if let Some(id) = state.folded.get(&original.id) {
                original.folded_into_turn_id = Some(id.clone());
            }
        }
        state.native_boundaries.insert(turn.id.clone());
        state.last_compaction_count = state.seen_turn_ids.len();
        state.append_extra(turn.clone());
        Ok(turn)
    }
}

fn summary_turn(state: &SessionState, kind: &str, blocks: Vec<ContentBlock>) -> ConversationTurn {
    ConversationTurn {
        id: format!("context-{kind}-{}", Uuid::new_v4()),
        parent_id: state.turns.last().map(|turn| turn.id.clone()),
        role: TurnRole::Assistant,
        blocks,
        created_at: Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

/// Transitively grow `seeds` across paired `(ToolUse.id, ToolResult.tool_call_id)`
/// turns so pin/fold/compaction never split a tool transaction into orphans.
pub(crate) fn expand_tool_pairs(
    turns: &[ConversationTurn],
    seeds: &BTreeSet<String>,
) -> BTreeSet<String> {
    if seeds.is_empty() {
        return seeds.clone();
    }
    let mut expanded = seeds.clone();
    loop {
        let touched_calls: BTreeSet<&str> = turns
            .iter()
            .filter(|turn| expanded.contains(&turn.id))
            .flat_map(|turn| turn.blocks.iter())
            .filter_map(|block| match block {
                ContentBlock::ToolUse { id, .. } => Some(id.as_str()),
                ContentBlock::ToolResult { tool_call_id, .. } => Some(tool_call_id.as_str()),
                _ => None,
            })
            .collect();
        let before = expanded.len();
        for turn in turns {
            if expanded.contains(&turn.id) {
                continue;
            }
            let paired = turn.blocks.iter().any(|block| match block {
                ContentBlock::ToolUse { id, .. } => touched_calls.contains(id.as_str()),
                ContentBlock::ToolResult { tool_call_id, .. } => {
                    touched_calls.contains(tool_call_id.as_str())
                }
                _ => false,
            });
            if paired {
                expanded.insert(turn.id.clone());
            }
        }
        if expanded.len() == before {
            break;
        }
    }
    expanded
}

fn target_key(target: &ModelTarget) -> String {
    let endpoint_material = serde_json::to_vec(&(
        target.base_url.as_deref().unwrap_or(""),
        &target.custom_headers,
    ))
    .expect("target endpoint settings serialize");
    let endpoint_fingerprint = hex::encode(Sha256::digest(endpoint_material));
    format!(
        "{}|{}|{}|{}",
        target.provider_id,
        target.model_id,
        serde_json::to_string(&target.wire_protocol).expect("wire protocol serializes"),
        endpoint_fingerprint
    )
}

fn observe_prefix(state: &mut SessionState, req: &ModelInvocationRequest) {
    let fingerprint = prefix_fingerprint(req);
    let key = target_key(&req.target);
    let telemetry = state
        .telemetry_by_target
        .entry(key.clone())
        .or_insert_with(|| telemetry_for_target(&req.target, key));
    update_target_metadata(telemetry, &req.target);
    if telemetry
        .latest_prefix_fingerprint
        .as_deref()
        .is_some_and(|previous| previous != fingerprint)
    {
        telemetry.prefix_invalidations = telemetry.prefix_invalidations.saturating_add(1);
    }
    telemetry.latest_prefix_fingerprint = Some(fingerprint);
}

fn telemetry_for_target(target: &ModelTarget, key: String) -> CacheTelemetry {
    let mut telemetry = CacheTelemetry {
        target_key: key,
        provider_id: target.provider_id.clone(),
        model_id: target.model_id.clone(),
        wire_protocol: Some(target.wire_protocol),
        service_tier: target.service_tier,
        ..CacheTelemetry::default()
    };
    update_savings_basis(&mut telemetry);
    telemetry
}

fn update_target_metadata(telemetry: &mut CacheTelemetry, target: &ModelTarget) {
    telemetry.provider_id.clone_from(&target.provider_id);
    telemetry.model_id.clone_from(&target.model_id);
    telemetry.wire_protocol = Some(target.wire_protocol);
    telemetry.service_tier = target.service_tier;
    update_savings_basis(telemetry);
}

fn update_savings_basis(telemetry: &mut CacheTelemetry) {
    telemetry.estimated_savings_basis = savings_basis(telemetry).into();
}

fn aggregate_usage(
    telemetry: &mut CacheTelemetry,
    fingerprint: String,
    usage: UsageTelemetry,
    cost_usd: Option<f64>,
) {
    if telemetry.latest_prefix_fingerprint.is_none() {
        telemetry.latest_prefix_fingerprint = Some(fingerprint);
    }
    telemetry.request_count = telemetry.request_count.saturating_add(1);
    telemetry.input_tokens = telemetry.input_tokens.saturating_add(usage.input_tokens);
    telemetry.cached_input_tokens = telemetry
        .cached_input_tokens
        .saturating_add(usage.cached_input_tokens.min(usage.input_tokens));
    telemetry.output_tokens = telemetry.output_tokens.saturating_add(usage.output_tokens);
    if let Some(cost) = cost_usd {
        telemetry.cost_usd = finite_saturating_add(telemetry.cost_usd, cost);
    }
    telemetry.last_input_tokens = usage.input_tokens;
    telemetry.last_cached_input_tokens = usage.cached_input_tokens.min(usage.input_tokens);
    telemetry.last_output_tokens = usage.output_tokens;
    telemetry.cached_input_fraction =
        cached_input_fraction(telemetry.input_tokens, telemetry.cached_input_tokens);
    telemetry.estimated_savings_usd = finite_saturating_add(
        telemetry.estimated_savings_usd,
        estimated_cached_savings(telemetry, usage.cached_input_tokens.min(usage.input_tokens)),
    );
}

fn update_budget_with_actual_input(estimate: &mut Option<BudgetEstimate>, input_tokens: u64) {
    let Some(estimate) = estimate else {
        return;
    };
    let actual_input = usize::try_from(input_tokens).unwrap_or(usize::MAX);
    estimate.estimated_input_tokens = actual_input;
    estimate.remaining_input_tokens = estimate.available_input_tokens.saturating_sub(actual_input);
    estimate.overflow_input_tokens = actual_input.saturating_sub(estimate.available_input_tokens);
    estimate.token_pressure = if estimate.available_input_tokens == 0 {
        if actual_input > 0 {
            1.0
        } else {
            0.0
        }
    } else {
        (actual_input as f64 / estimate.available_input_tokens as f64).min(1.0) as f32
    };
}

fn tool_error(tool: &str, message: impl Into<String>) -> AthenaError {
    AthenaError::Tool {
        tool: tool.to_owned(),
        message: message.into(),
    }
}

fn turn_ids(args: &Value, tool: &str) -> Result<BTreeSet<String>, AthenaError> {
    let values = args
        .get("turn_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| tool_error(tool, "turn_ids must be an array of strings"))?;
    let mut ids = BTreeSet::new();
    for value in values {
        let id = value
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| tool_error(tool, "turn_ids must contain nonempty strings"))?;
        ids.insert(id.to_owned());
    }
    if ids.is_empty() {
        return Err(tool_error(tool, "turn_ids must not be empty"));
    }
    Ok(ids)
}

fn validate_ids(
    state: &SessionState,
    ids: &BTreeSet<String>,
    tool: &str,
    allow_pinned: bool,
) -> Result<(), AthenaError> {
    if ids.is_empty() {
        return Err(tool_error(tool, "turn_ids must not be empty"));
    }
    for id in ids {
        let turn = state
            .turns
            .iter()
            .find(|turn| &turn.id == id)
            .ok_or_else(|| tool_error(tool, format!("unknown turn: {id}")))?;
        if turn.pinned && !allow_pinned {
            return Err(tool_error(
                tool,
                format!("pinned turn cannot be folded: {id}"),
            ));
        }
    }
    Ok(())
}

/// Return actual tools sharing this store, never process-global session state.
pub fn model_context_tools(store: ContextStore) -> Vec<Arc<dyn Tool>> {
    [
        ContextToolKind::Inspect,
        ContextToolKind::Fold,
        ContextToolKind::Pin,
        ContextToolKind::SetBudget,
    ]
    .into_iter()
    .map(|kind| {
        Arc::new(ContextTool {
            kind,
            store: store.clone(),
        }) as Arc<dyn Tool>
    })
    .collect()
}

#[derive(Clone, Copy)]
enum ContextToolKind {
    Inspect,
    Fold,
    Pin,
    SetBudget,
}

struct ContextTool {
    kind: ContextToolKind,
    store: ContextStore,
}

impl ContextToolKind {
    fn name(self) -> &'static str {
        match self {
            Self::Inspect => "context_inspect",
            Self::Fold => "context_fold",
            Self::Pin => "context_pin",
            Self::SetBudget => "context_set_budget",
        }
    }
}

#[async_trait]
impl Tool for ContextTool {
    fn schema(&self) -> ToolSchema {
        let (description, input_schema) = match self.kind {
            ContextToolKind::Inspect => (
                "Inspect this session's per-turn estimated token budgets, pins, folds, and native compaction cadence.",
                json!({"type":"object","properties":{},"additionalProperties":false}),
            ),
            ContextToolKind::Fold => (
                "Fold stale unpinned turns into a supplied summary. Originals remain in the cached prefix until a successful native compaction boundary.",
                json!({"type":"object","properties":{"turn_ids":{"type":"array","items":{"type":"string"},"minItems":1},"summary":{"type":"string","minLength":1}},"required":["turn_ids","summary"],"additionalProperties":false}),
            ),
            ContextToolKind::Pin => (
                "Pin critical architecture or error turns to protect them from folding. Set pinned=false to unpin.",
                json!({"type":"object","properties":{"turn_ids":{"type":"array","items":{"type":"string"},"minItems":1},"pinned":{"type":"boolean","default":true}},"required":["turn_ids"],"additionalProperties":false}),
            ),
            ContextToolKind::SetBudget => (
                "Inspect or tighten this session's spend limits within operator hard caps. Set max_session_cost_usd and/or max_session_tokens, pass null to clear a model limit (operator caps remain), or call with no arguments to report effective caps and cumulative usage.",
                json!({"type":"object","properties":{"max_session_cost_usd":{"type":["number","null"],"minimum":0},"max_session_tokens":{"type":["integer","null"],"minimum":0}},"additionalProperties":false}),
            ),
        };
        ToolSchema {
            name: self.kind.name().to_owned(),
            description: description.to_owned(),
            input_schema,
            defer_loading: false,
            read_only: matches!(self.kind, ContextToolKind::Inspect),
        }
    }

    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        if !args.is_object() {
            return Err(tool_error(self.kind.name(), "arguments must be an object"));
        }
        let mut inner = self.store.lock();
        let state = inner
            .get_mut(&ctx.session_id)
            .ok_or_else(|| tool_error(self.kind.name(), "unknown session"))?;
        let output = match self.kind {
            ContextToolKind::Inspect => inspect(state),
            ContextToolKind::SetBudget => {
                // Null clears only the model limit. Operator ceilings are
                // intersected separately and can never be raised by this tool.
                let mut policy = state.dynamic_budget_policy.unwrap_or_default();
                let mut updated = false;
                match args.get("max_session_cost_usd") {
                    None => {}
                    Some(Value::Null) => {
                        policy.max_session_cost_usd = None;
                        updated = true;
                    }
                    Some(Value::Number(value)) => {
                        let limit = value.as_f64().ok_or_else(|| {
                            tool_error(
                                self.kind.name(),
                                "max_session_cost_usd must be a finite number",
                            )
                        })?;
                        if !limit.is_finite() || limit < 0.0 {
                            return Err(tool_error(
                                self.kind.name(),
                                "max_session_cost_usd must be a nonnegative finite number",
                            ));
                        }
                        policy.max_session_cost_usd = Some(limit);
                        updated = true;
                    }
                    Some(_) => {
                        return Err(tool_error(
                            self.kind.name(),
                            "max_session_cost_usd must be a number or null",
                        ))
                    }
                }
                match args.get("max_session_tokens") {
                    None => {}
                    Some(Value::Null) => {
                        policy.max_session_tokens = None;
                        updated = true;
                    }
                    Some(Value::Number(value)) => {
                        let limit = value.as_u64().ok_or_else(|| {
                            tool_error(
                                self.kind.name(),
                                "max_session_tokens must be a nonnegative integer",
                            )
                        })?;
                        policy.max_session_tokens = Some(limit);
                        updated = true;
                    }
                    Some(_) => {
                        return Err(tool_error(
                            self.kind.name(),
                            "max_session_tokens must be an integer or null",
                        ))
                    }
                }
                if updated {
                    state.dynamic_budget_policy = Some(policy);
                }
                let effective = state.effective_budget_policy();
                let (tokens, cost) = state.cumulative_usage();
                let violated = crate::budget::budget_violation_with_cost(&effective, tokens, cost);
                json!({
                    "max_session_cost_usd": effective
                        .max_session_cost_usd
                        .filter(|limit| limit.is_finite() && *limit >= 0.0),
                    "max_session_tokens": effective.max_session_tokens,
                    "cumulative_session_cost_usd": cost,
                    "cost_known": cost.is_some(),
                    "unpriced_usage_records": state.unpriced_usage_records,
                    "operator_max_session_cost_usd": state.budget_policy.max_session_cost_usd,
                    "operator_max_session_tokens": state.budget_policy.max_session_tokens,
                    "model_max_session_cost_usd": policy.max_session_cost_usd,
                    "model_max_session_tokens": policy.max_session_tokens,
                    "cumulative_session_tokens": tokens,
                    "budget_exceeded": violated.is_some(),
                    "policy_updated": updated,
                })
            }
            ContextToolKind::Pin => {
                let ids = turn_ids(&args, self.kind.name())?;
                validate_ids(state, &ids, self.kind.name(), true)?;
                // Pinning half of a tool transaction pins the whole pair.
                let ids = expand_tool_pairs(&state.turns, &ids);
                let pinned = match args.get("pinned") {
                    None => true,
                    Some(Value::Bool(value)) => *value,
                    _ => return Err(tool_error(self.kind.name(), "pinned must be a boolean")),
                };
                for id in &ids {
                    state.pinned.insert(id.clone(), pinned);
                }
                for turn in &mut state.turns {
                    if ids.contains(&turn.id) {
                        turn.pinned = pinned;
                    }
                }
                json!({"turn_ids":ids,"pinned":pinned})
            }
            ContextToolKind::Fold => {
                let ids = turn_ids(&args, self.kind.name())?;
                // Folding one half of a tool transaction folds the whole pair.
                let ids = expand_tool_pairs(&state.turns, &ids);
                validate_ids(state, &ids, self.kind.name(), false)?;
                let summary = args
                    .get("summary")
                    .and_then(Value::as_str)
                    .filter(|summary| !summary.trim().is_empty())
                    .ok_or_else(|| {
                        tool_error(self.kind.name(), "summary must be a nonempty string")
                    })?;
                for turn in &state.turns {
                    if ids.contains(&turn.id) && turn.folded_into_turn_id.is_some() {
                        return Err(tool_error(
                            self.kind.name(),
                            format!("turn is already folded: {}", turn.id),
                        ));
                    }
                }
                let turn = summary_turn(
                    state,
                    "fold",
                    vec![ContentBlock::Text {
                        text: format!(
                            "Context fold summary for [{}]:\n{summary}",
                            ids.iter().cloned().collect::<Vec<_>>().join(", ")
                        ),
                        cache_control: None,
                    }],
                );
                for id in &ids {
                    state.folded.insert(id.clone(), turn.id.clone());
                }
                for original in &mut state.turns {
                    if ids.contains(&original.id) {
                        original.folded_into_turn_id = Some(turn.id.clone());
                    }
                }
                let summary_id = turn.id.clone();
                state.append_extra(turn);
                json!({"turn_ids":ids,"summary_turn_id":summary_id,"native_compaction_required":true,"prefix_preserved":true})
            }
        };
        Ok(ToolOutput {
            output: serde_json::to_string(&output)?,
            is_error: false,
            metadata: BTreeMap::new(),
        })
    }
}

fn inspect(state: &SessionState) -> Value {
    let policy = state.effective_budget_policy();
    let cache = crate::telemetry::session_snapshot("", state.telemetry_by_target.values());
    let cache_hit_fraction =
        cached_input_fraction(cache.total_input_tokens, cache.total_cached_tokens);
    let projected = state.projected_turns();
    let total = projected.iter().fold(0usize, |sum, turn| {
        sum.saturating_add(crate::budget::estimate_turn_tokens(turn))
    });
    let projected_ids: BTreeSet<_> = projected.iter().map(|turn| &turn.id).collect();
    let turns: Vec<_> = state
        .turns
        .iter()
        .map(|turn| TurnBudget {
            turn_id: turn.id.clone(),
            role: turn.role,
            estimated_tokens: crate::budget::estimate_turn_tokens(turn),
            pinned: turn.pinned,
            folded_into_turn_id: turn.folded_into_turn_id.clone(),
        })
        .collect();
    let turns_since_compaction = state.turns_since_compaction();
    let (session_tokens, session_cost) =
        state
            .telemetry_by_target
            .values()
            .fold((0u128, 0.0f64), |(tokens, cost), telemetry| {
                let tokens = tokens
                    .saturating_add(u128::from(telemetry.input_tokens))
                    .saturating_add(u128::from(telemetry.output_tokens));
                let cost = finite_saturating_add(cost, telemetry.cost_usd);
                (tokens, cost)
            });
    let max_cost = policy
        .max_session_cost_usd
        .filter(|limit| limit.is_finite() && *limit >= 0.0);
    let session_cost = (state.unpriced_usage_records == 0).then_some(session_cost);
    let cost_exceeded = max_cost.is_some_and(|limit| session_cost.is_none_or(|cost| cost > limit));
    let tokens_exceeded = policy
        .max_session_tokens
        .is_some_and(|limit| session_tokens > u128::from(limit));
    let displayed_session_tokens = u64::try_from(session_tokens).unwrap_or(u64::MAX);
    json!({
        "token_estimate_method":"ascii_alphanumeric_runs_of_four_plus_unicode_scalar_units_and_asset_marker_overhead",
        "max_context_tokens":state.max_context_tokens,
        "estimated_history_tokens":total,
        "estimated_remaining_history_budget":state.max_context_tokens.saturating_sub(total),
        "budget_estimate":state.budget_estimate,
        "estimated_remaining_input_budget":state.budget_estimate.map(|estimate| estimate.remaining_input_tokens),
        "token_pressure":state.budget_estimate.map(|estimate| estimate.token_pressure),
        "turns_since_compaction":turns_since_compaction,
        "compaction_interval_turns":DEFAULT_COMPACTION_INTERVAL,
        "compaction_due":turns_since_compaction >= DEFAULT_COMPACTION_INTERVAL,
        "estimated_turns_until_compaction":DEFAULT_COMPACTION_INTERVAL
            .saturating_sub(turns_since_compaction),
        "cache_health":{
            "cache_hit_percent":cache_hit_fraction * 100.0,
            "cached_input_fraction":cache_hit_fraction,
            "input_tokens":cache.total_input_tokens,
            "cached_tokens":cache.total_cached_tokens,
            "output_tokens":cache.total_output_tokens,
            "total_cost_usd":cache.total_cost_usd,
            "estimated_savings_usd":cache.estimated_savings_usd,
            "prefix_invalidations":cache.prefix_invalidations,
        },
        "session_guardrails":{
            "max_session_cost_usd":max_cost,
            "max_session_cost_configuration_valid":policy.max_session_cost_usd.is_none() || max_cost.is_some(),
            "cumulative_session_cost_usd":session_cost,
            "cost_known":session_cost.is_some(),
            "unpriced_usage_records":state.unpriced_usage_records,
            "max_session_cost_exceeded":cost_exceeded,
            "max_session_tokens":policy.max_session_tokens,
            "cumulative_session_tokens":displayed_session_tokens,
            "cumulative_session_tokens_saturated":session_tokens > u128::from(u64::MAX),
            "max_session_tokens_exceeded":tokens_exceeded,
        },
        "turns":turns.iter().map(|turn| json!({
            "id":turn.turn_id,
            "role":turn.role,
            "estimated_tokens":turn.estimated_tokens,
            "pinned":turn.pinned,
            "folded_into_turn_id":turn.folded_into_turn_id,
            "included_in_request":projected_ids.contains(&turn.turn_id),
        })).collect::<Vec<_>>(),
        "telemetry_by_target":state.telemetry_by_target,
    })
}
