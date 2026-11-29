use crate::{
    anthropic_messages::AnthropicMessagesAdapter,
    cli_bridge::CliBridge,
    openai_compat::{CompatCapabilities, OpenaiCompatAdapter},
    openai_responses::OpenaiResponsesAdapter,
    vault::AuthVault,
};
use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, ContentBlock, ConversationTurn, DeltaStream,
    ModelInvocationRequest, ProviderAdapter, StreamDelta, TurnRole, WireProtocol,
};
use futures::StreamExt;
use reqwest::Client;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct SessionState {
    seen: HashSet<String>,
    since_compaction: usize,
    boundaries: Vec<Boundary>,
    last_target: Option<TargetKey>,
}

#[derive(Clone, PartialEq, Eq)]
struct TargetKey(String, String, WireProtocol, Option<String>);
impl TargetKey {
    fn from_request(req: &ModelInvocationRequest) -> Self {
        Self(
            req.target.provider_id.clone(),
            req.target.model_id.clone(),
            req.target.wire_protocol,
            req.target.base_url.clone(),
        )
    }
}
struct Boundary {
    replaced: HashSet<String>,
    summary: ConversationTurn,
    origin: TargetKey,
    originals: Vec<ConversationTurn>,
}

/// Retries occur only before any streaming output has been delivered. Replaying
/// a partially consumed response could duplicate text or execute tools twice.
pub struct MultiProtocolRouter {
    vault: Arc<AuthVault>,
    responses: OpenaiResponsesAdapter,
    anthropic: AnthropicMessagesAdapter,
    compat: OpenaiCompatAdapter,
    cli: CliBridge,
    sessions: Mutex<HashMap<String, Arc<tokio::sync::Mutex<SessionState>>>>,
    compaction_interval: usize,
    max_attempts: usize,
}
impl MultiProtocolRouter {
    pub fn new_default() -> Self {
        Self::with_vault(Arc::new(AuthVault::from_env()))
    }
    pub fn with_vault(vault: Arc<AuthVault>) -> Self {
        Self::with_client(vault, Client::new())
    }
    pub fn with_client(vault: Arc<AuthVault>, client: Client) -> Self {
        Self {
            vault,
            responses: OpenaiResponsesAdapter::new(client.clone()),
            anthropic: AnthropicMessagesAdapter::new(client.clone()),
            compat: OpenaiCompatAdapter::new(client),
            cli: CliBridge::new(),
            sessions: Mutex::new(HashMap::new()),
            compaction_interval: 60,
            max_attempts: 8,
        }
    }
    pub fn with_compaction_interval(mut self, turns: usize) -> Self {
        self.compaction_interval = turns;
        self
    }
    pub fn with_max_attempts(mut self, attempts: usize) -> Self {
        self.max_attempts = attempts.max(1);
        self
    }
    pub fn with_compat_capabilities(mut self, flags: CompatCapabilities) -> Self {
        self.compat = self.compat.with_capabilities(flags);
        self
    }
    pub fn with_cli_bridge(mut self, cli: CliBridge) -> Self {
        self.cli = cli;
        self
    }
    pub fn vault(&self) -> &Arc<AuthVault> {
        &self.vault
    }
    pub fn compaction_interval(&self) -> usize {
        self.compaction_interval
    }
    /// Release archived compaction history when the owning session is closed.
    pub fn forget_session(&self, session_id: &str) {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_id);
    }
    fn session(&self, id: &str) -> Arc<tokio::sync::Mutex<SessionState>> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(id.into())
            .or_default()
            .clone()
    }
    async fn invoke_stream(
        &self,
        req: ModelInvocationRequest,
        key: Option<&str>,
    ) -> Result<DeltaStream, AthenaError> {
        match req.target.wire_protocol {
            WireProtocol::OpenaiResponses => self.responses.stream_with_key(req, key).await,
            WireProtocol::AnthropicMessages => self.anthropic.stream_with_key(req, key).await,
            WireProtocol::OpenaiChatCompletions => self.compat.stream_with_key(req, key).await,
            WireProtocol::CliBridge => self.cli.stream(req).await,
        }
    }
    fn pool_id(&self, req: &ModelInvocationRequest) -> String {
        if self.vault.key_count(&req.target.provider_id) > 0 {
            return req.target.provider_id.clone();
        }
        match req.target.wire_protocol {
            WireProtocol::OpenaiResponses => "openai",
            WireProtocol::AnthropicMessages => "anthropic",
            _ => "custom",
        }
        .into()
    }
    async fn dispatch_stream(
        &self,
        req: ModelInvocationRequest,
    ) -> Result<DeltaStream, AthenaError> {
        if req.target.wire_protocol == WireProtocol::CliBridge {
            return self.cli.stream(req).await;
        }
        let provider = self.pool_id(&req);
        let mut excluded = HashSet::new();
        let mut last_error = None;
        for attempt in 0..self.max_attempts {
            let lease = match self.vault.acquire_excluding(&provider, &excluded) {
                Ok(lease) => lease,
                Err(error) => {
                    if last_error
                        .as_ref()
                        .is_some_and(|e| matches!(error_status(e).0, 500..=599))
                    {
                        excluded.clear();
                        tokio::time::sleep(std::time::Duration::from_millis(
                            50 * (attempt as u64 + 1),
                        ))
                        .await;
                        self.vault.acquire_excluding(&provider, &excluded)?
                    } else {
                        return Err(last_error.unwrap_or(error));
                    }
                }
            };
            match self
                .invoke_stream(req.clone(), lease.as_ref().map(|k| k.secret()))
                .await
            {
                Ok(stream) => return Ok(stream),
                Err(error) => {
                    if !retryable(&error) {
                        return Err(error);
                    }
                    if let Some(lease) = lease {
                        let (status, delay) = error_status(&error);
                        self.vault.report_status(&provider, &lease, status, delay);
                        excluded.insert(lease.index);
                    } else if attempt + 1 < self.max_attempts {
                        if matches!(error_status(&error).0, 401 | 403 | 429) {
                            return Err(error);
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(
                            50 * (attempt as u64 + 1),
                        ))
                        .await;
                    }
                    last_error = Some(error);
                }
            }
        }
        Err(last_error.unwrap_or_else(|| AthenaError::Config("retry budget exhausted".into())))
    }
    async fn dispatch_compact(
        &self,
        req: ModelInvocationRequest,
    ) -> Result<CompactionResult, AthenaError> {
        if !matches!(
            req.target.wire_protocol,
            WireProtocol::OpenaiResponses | WireProtocol::AnthropicMessages
        ) {
            return self.summarize(req).await;
        }
        let provider = self.pool_id(&req);
        let mut excluded = HashSet::new();
        let mut last_error = None;
        for attempt in 0..self.max_attempts {
            let lease = match self.vault.acquire_excluding(&provider, &excluded) {
                Ok(key) => key,
                Err(error) => {
                    if last_error
                        .as_ref()
                        .is_some_and(|e| matches!(error_status(e).0, 500..=599))
                    {
                        excluded.clear();
                        tokio::time::sleep(std::time::Duration::from_millis(
                            50 * (attempt as u64 + 1),
                        ))
                        .await;
                        self.vault.acquire_excluding(&provider, &excluded)?
                    } else {
                        return Err(last_error.unwrap_or(error));
                    }
                }
            };
            let key = lease.as_ref().map(|k| k.secret());
            let result = match req.target.wire_protocol {
                WireProtocol::OpenaiResponses => {
                    self.responses.compact_with_key(req.clone(), key).await
                }
                _ => self.anthropic.compact_with_key(req.clone(), key).await,
            };
            match result {
                Ok(result) => return Ok(result),
                Err(error) => {
                    if !retryable(&error) {
                        return Err(error);
                    }
                    if let Some(lease) = lease {
                        let (status, delay) = error_status(&error);
                        self.vault.report_status(&provider, &lease, status, delay);
                        excluded.insert(lease.index);
                    } else {
                        if matches!(error_status(&error).0, 401 | 403 | 429) {
                            return Err(error);
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(
                            50 * (attempt as u64 + 1),
                        ))
                        .await;
                    }
                    last_error = Some(error);
                }
            }
        }
        Err(last_error
            .unwrap_or_else(|| AthenaError::Config("compaction retry budget exhausted".into())))
    }
    async fn summarize(
        &self,
        mut req: ModelInvocationRequest,
    ) -> Result<CompactionResult, AthenaError> {
        let replaced_turn_ids = req
            .turns
            .iter()
            .filter(|t| !t.pinned)
            .map(|t| t.id.clone())
            .collect();
        req.tools.clear();
        req.previous_response_id = None;
        req.turns.push(ConversationTurn { id:uuid::Uuid::new_v4().to_string(),parent_id:None,role:TurnRole::User,
            blocks:vec![ContentBlock::Text {text:"Summarize this conversation for continuation. Preserve decisions, constraints, unresolved errors, tool results, file paths and next steps. Return only the continuation summary; do not execute tools.".into(),cache_control:None}],
            created_at:chrono::Utc::now(),pinned:false,folded_into_turn_id:None });
        let mut stream = self.dispatch_stream(req).await?;
        let mut payload = String::new();
        while let Some(delta) = stream.next().await {
            if let StreamDelta::TextDelta { delta } = delta? {
                payload.push_str(&delta);
            }
        }
        if payload.trim().is_empty() {
            return Err(AthenaError::Protocol(
                "compaction returned an empty summary".into(),
            ));
        }
        Ok(CompactionResult {
            compacted_block: ContentBlock::Compaction {
                payload,
                signature: None,
            },
            replaced_turn_ids,
            tokens_saved: 0,
        })
    }
    async fn prepare(
        &self,
        mut req: ModelInvocationRequest,
    ) -> Result<ModelInvocationRequest, AthenaError> {
        let session = self.session(&req.session_id);
        let mut state = session.lock().await;
        let target = TargetKey::from_request(&req);
        if state
            .last_target
            .as_ref()
            .is_some_and(|previous| *previous != target)
        {
            req.previous_response_id = None;
        }
        state.last_target = Some(target.clone());
        for turn in &req.turns {
            if state.seen.insert(turn.id.clone()) {
                state.since_compaction += 1;
            }
        }
        project_boundaries(&mut req, &state.boundaries, &target);
        if self.compaction_interval > 0 && state.since_compaction >= self.compaction_interval {
            let candidates = compaction_candidates(&req.turns);
            if !candidates.is_empty() {
                let mut compact_req = req.clone();
                compact_req
                    .turns
                    .retain(|turn| candidates.contains(&turn.id));
                compact_req.previous_response_id = None;
                let result = self.dispatch_compact(compact_req).await?;
                // Only the requested eligible turns may be retired by a provider.
                let replaced: HashSet<_> = result
                    .replaced_turn_ids
                    .into_iter()
                    .filter(|id| candidates.contains(id))
                    .collect();
                if !replaced.is_empty() {
                    let summary = ConversationTurn {
                        id: format!("compact-{}", uuid::Uuid::new_v4()),
                        parent_id: None,
                        role: TurnRole::Assistant,
                        blocks: vec![result.compacted_block],
                        created_at: chrono::Utc::now(),
                        pinned: false,
                        folded_into_turn_id: None,
                    };
                    let position = req
                        .turns
                        .iter()
                        .position(|t| replaced.contains(&t.id))
                        .unwrap_or(0);
                    let originals = req
                        .turns
                        .iter()
                        .filter(|t| replaced.contains(&t.id))
                        .cloned()
                        .collect();
                    req.turns.retain(|t| !replaced.contains(&t.id));
                    req.turns
                        .insert(position.min(req.turns.len()), summary.clone());
                    req.previous_response_id = None;
                    state.boundaries.push(Boundary {
                        replaced,
                        summary,
                        origin: target.clone(),
                        originals,
                    });
                    state.since_compaction = 0;
                }
            }
        }
        Ok(req)
    }
}
impl Default for MultiProtocolRouter {
    fn default() -> Self {
        Self::new_default()
    }
}

fn project_boundaries(
    req: &mut ModelInvocationRequest,
    boundaries: &[Boundary],
    target: &TargetKey,
) {
    // Foreign models cannot decrypt provider-specific compaction state. Restore
    // its archival turns first, newest boundary first for nested compactions.
    for boundary in boundaries.iter().rev().filter(|b| &b.origin != target) {
        if let Some(position) = req.turns.iter().position(|t| t.id == boundary.summary.id) {
            let missing: Vec<_> = boundary
                .originals
                .iter()
                .filter(|original| !req.turns.iter().any(|t| t.id == original.id))
                .cloned()
                .collect();
            req.turns.splice(position..position, missing);
        }
    }
    for boundary in boundaries {
        let summary_present = req.turns.iter().any(|t| t.id == boundary.summary.id);
        let all_originals_present = boundary
            .replaced
            .iter()
            .all(|id| req.turns.iter().any(|t| &t.id == id));
        // A shorter transcript may represent undo or fork. Never resurrect a
        // summary containing turns that the authoritative caller removed.
        if !summary_present && !all_originals_present {
            continue;
        }
        if &boundary.origin == target {
            let position = req
                .turns
                .iter()
                .position(|t| boundary.replaced.contains(&t.id))
                .unwrap_or(0);
            req.turns
                .retain(|t| !boundary.replaced.contains(&t.id) || t.pinned);
            if !summary_present {
                req.turns
                    .insert(position.min(req.turns.len()), boundary.summary.clone());
            }
        } else if !summary_present {
            let position = req
                .turns
                .iter()
                .rposition(|t| boundary.replaced.contains(&t.id))
                .map_or(req.turns.len(), |i| i + 1);
            req.turns.insert(position, boundary.summary.clone());
        }
        req.previous_response_id = None;
    }
}

fn error_status(error: &AthenaError) -> (u16, Option<u64>) {
    match error {
        AthenaError::Provider {
            status,
            retry_after_secs,
            ..
        } => (status.unwrap_or(503), *retry_after_secs),
        AthenaError::RateLimited {
            retry_after_secs, ..
        } => (429, *retry_after_secs),
        AthenaError::Auth { .. } => (401, None),
        _ => (0, None),
    }
}
fn retryable(error: &AthenaError) -> bool {
    matches!(error_status(error).0, 401 | 403 | 429 | 500..=599)
}

fn compaction_candidates(turns: &[ConversationTurn]) -> HashSet<String> {
    let mut candidates: HashSet<_> = turns
        .iter()
        .take(turns.len().saturating_sub(8))
        .filter(|t| !t.pinned)
        .map(|t| t.id.clone())
        .collect();
    // Keep entire tool transactions when either side is pinned or recent.
    loop {
        let retained_calls: HashSet<_> = turns
            .iter()
            .filter(|t| !candidates.contains(&t.id))
            .flat_map(|t| t.blocks.iter())
            .filter_map(|b| match b {
                ContentBlock::ToolUse { id, .. } => Some(id.clone()),
                ContentBlock::ToolResult { tool_call_id, .. } => Some(tool_call_id.clone()),
                _ => None,
            })
            .collect();
        let before = candidates.len();
        for turn in turns {
            if turn.blocks.iter().any(|b| match b {
                ContentBlock::ToolUse { id, .. } => retained_calls.contains(id),
                ContentBlock::ToolResult { tool_call_id, .. } => {
                    retained_calls.contains(tool_call_id)
                }
                _ => false,
            }) {
                candidates.remove(&turn.id);
            }
        }
        if candidates.len() == before {
            break;
        }
    }
    candidates
}

#[async_trait]
impl ProviderAdapter for MultiProtocolRouter {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::OpenaiResponses
    }
    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        self.dispatch_stream(self.prepare(req).await?).await
    }
    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        self.dispatch_compact(req).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::ModelTarget;
    fn turn(id: &str, block: ContentBlock) -> ConversationTurn {
        ConversationTurn {
            id: id.into(),
            parent_id: None,
            role: TurnRole::Assistant,
            blocks: vec![block],
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }
    fn text_turn(id: &str) -> ConversationTurn {
        turn(
            id,
            ContentBlock::Text {
                text: id.into(),
                cache_control: None,
            },
        )
    }
    fn request(turns: Vec<ConversationTurn>) -> ModelInvocationRequest {
        ModelInvocationRequest {
            session_id: "s".into(),
            target: ModelTarget::gpt_6_1_sol_default(),
            static_system_blocks: vec![],
            tools: vec![],
            turns,
            previous_response_id: Some("old".into()),
            store: false,
        }
    }
    #[test]
    fn foreign_switch_restores_archival_turns_and_keeps_opaque_state() {
        let original = text_turn("original");
        let summary = turn(
            "compact",
            ContentBlock::Compaction {
                payload: "sealed".into(),
                signature: None,
            },
        );
        let mut req = request(vec![summary.clone(), text_turn("recent")]);
        let origin = TargetKey::from_request(&req);
        req.target.wire_protocol = WireProtocol::AnthropicMessages;
        req.target.provider_id = "anthropic".into();
        let target = TargetKey::from_request(&req);
        let boundaries = vec![Boundary {
            replaced: HashSet::from([original.id.clone()]),
            summary: summary.clone(),
            origin: origin.clone(),
            originals: vec![original.clone()],
        }];
        project_boundaries(&mut req, &boundaries, &target);
        assert_eq!(
            req.turns.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            vec!["original", "compact", "recent"]
        );
        assert_eq!(req.turns[0], original);
        assert_eq!(req.turns[1], summary);
        assert!(req.previous_response_id.is_none());
        project_boundaries(&mut req, &boundaries, &origin);
        assert_eq!(
            req.turns.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            vec!["compact", "recent"]
        );
    }
    #[test]
    fn undo_does_not_resurrect_compacted_future_turns() {
        let mut req = request(vec![text_turn("a")]);
        let target = TargetKey::from_request(&req);
        let boundary = Boundary {
            replaced: HashSet::from(["a".into(), "b".into()]),
            summary: text_turn("summary"),
            origin: target.clone(),
            originals: vec![text_turn("a"), text_turn("b")],
        };
        project_boundaries(&mut req, &[boundary], &target);
        assert_eq!(req.turns.len(), 1);
        assert_eq!(req.turns[0].id, "a");
    }
    #[test]
    fn retention_keeps_pins_recent_turns_and_entire_tool_transactions() {
        let mut turns: Vec<_> = (0..20).map(|i| text_turn(&format!("t{i}"))).collect();
        turns[0].pinned = true;
        turns[1].blocks = vec![ContentBlock::ToolUse {
            id: "call".into(),
            name: "tool".into(),
            args: serde_json::json!({}),
        }];
        turns[19].blocks = vec![ContentBlock::ToolResult {
            tool_call_id: "call".into(),
            tool_name: "tool".into(),
            content: "ok".into(),
            is_error: false,
            cache_control: None,
        }];
        let selected = compaction_candidates(&turns);
        assert!(!selected.contains("t0"));
        assert!(!selected.contains("t1"));
        assert!(selected.contains("t2"));
        assert!(!selected.contains("t12"));
    }
}
