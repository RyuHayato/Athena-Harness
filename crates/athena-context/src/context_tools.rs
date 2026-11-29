//! Session-scoped tools preserve originals until a confirmed compaction boundary.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, ContentBlock, ConversationTurn, ModelTarget, Tool,
    ToolExecutionContext, ToolOutput, ToolSchema, TurnRole, WireProtocol,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

pub const DEFAULT_COMPACTION_INTERVAL: usize = 60;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionContextSnapshot {
    /// Archival turns, including originals retained across native compaction.
    pub turns: Vec<ConversationTurn>,
    pub max_context_tokens: usize,
    pub turns_since_compaction: usize,
    pub compaction_due: bool,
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
}

impl SessionState {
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
        }
    }

    fn apply_overrides(&self, turns: &mut [ConversationTurn]) {
        for turn in turns {
            if let Some(pinned) = self.pinned.get(&turn.id) {
                turn.pinned = *pinned;
            }
            if let Some(folded) = self.folded.get(&turn.id) {
                turn.folded_into_turn_id = Some(folded.clone());
            }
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
        self.turns
            .iter()
            .enumerate()
            .filter(|(index, turn)| {
                if turn.pinned || self.wire_protocol != Some(WireProtocol::OpenaiResponses) {
                    return true;
                }
                !turn
                    .folded_into_turn_id
                    .as_deref()
                    .and_then(|id| boundaries.get(id))
                    .is_some_and(|boundary| *boundary > *index)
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

/// Clones share state, while each session id has isolated turns and mutations.
#[derive(Clone, Default)]
pub struct ContextStore {
    sessions: Arc<RwLock<BTreeMap<String, SessionState>>>,
}

impl ContextStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn session_snapshot(&self, session_id: &str) -> Option<SessionContextSnapshot> {
        self.sessions
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(session_id)
            .map(SessionState::snapshot)
    }

    pub fn compaction_due(&self, session_id: &str) -> bool {
        self.sessions
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(session_id)
            .is_some_and(|state| state.turns_since_compaction() >= DEFAULT_COMPACTION_INTERVAL)
    }

    pub(crate) fn assemble_turns(
        &self,
        session_id: &str,
        target: &ModelTarget,
        mut turns: Vec<ConversationTurn>,
    ) -> Vec<ConversationTurn> {
        let mut sessions = self
            .sessions
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        let state = sessions.entry(session_id.to_owned()).or_default();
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
        state.projected_turns()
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
        let mut sessions = self
            .sessions
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        let state = sessions
            .get_mut(session_id)
            .ok_or_else(|| tool_error("context_fold", "unknown session"))?;
        let ids: BTreeSet<_> = result.replaced_turn_ids.into_iter().collect();
        validate_ids(state, &ids, "context_fold", false)?;
        let turn = summary_turn(state, "compact", vec![result.compacted_block]);
        for id in ids {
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
        let mut sessions = self
            .store
            .sessions
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        let state = sessions
            .get_mut(&ctx.session_id)
            .ok_or_else(|| tool_error(self.kind.name(), "unknown session"))?;
        let output = match self.kind {
            ContextToolKind::Inspect => inspect(state),
            ContextToolKind::Pin => {
                let ids = turn_ids(&args, self.kind.name())?;
                validate_ids(state, &ids, self.kind.name(), true)?;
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

fn estimated_tokens(turn: &ConversationTurn) -> usize {
    // Deliberately labelled an estimate: tokenizer libraries are model-specific.
    let bytes = serde_json::to_vec(&turn.blocks)
        .expect("contract content blocks serialize to JSON")
        .len();
    bytes.saturating_add(3) / 4
}

fn inspect(state: &SessionState) -> Value {
    let projected = state.projected_turns();
    let total: usize = projected.iter().map(estimated_tokens).sum();
    let projected_ids: BTreeSet<_> = projected.iter().map(|turn| &turn.id).collect();
    let turns: Vec<_> = state
        .turns
        .iter()
        .map(|turn| {
            json!({
                "id":turn.id,
                "role":turn.role,
                "estimated_tokens":estimated_tokens(turn),
                "pinned":turn.pinned,
                "folded_into_turn_id":turn.folded_into_turn_id,
                "included_in_request":projected_ids.contains(&turn.id),
            })
        })
        .collect();
    let turns_since_compaction = state.turns_since_compaction();
    json!({
        "token_estimate_method":"serialized_content_bytes_divided_by_four",
        "max_context_tokens":state.max_context_tokens,
        "estimated_history_tokens":total,
        "estimated_remaining_history_budget":state.max_context_tokens.saturating_sub(total),
        "turns_since_compaction":turns_since_compaction,
        "compaction_interval_turns":DEFAULT_COMPACTION_INTERVAL,
        "compaction_due":turns_since_compaction >= DEFAULT_COMPACTION_INTERVAL,
        "turns":turns,
    })
}
