use crate::{
    anthropic_messages::AnthropicMessagesAdapter,
    cascade::{fallback_chain_from_env, normalize_request},
    cli_bridge::CliBridge,
    health::{
        HealthKey, HealthMatrix, HealthPolicy, InstrumentedStream, ProbeGuard,
        ProviderHealthSnapshot,
    },
    openai_compat::{CompatCapabilities, OpenaiCompatAdapter},
    openai_responses::OpenaiResponsesAdapter,
    transport::default_client,
    vault::AuthVault,
};
use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, ContentBlock, ConversationTurn, DeltaStream, DiscoveredModel,
    ModelInvocationRequest, ModelTarget, ProviderAdapter, StreamDelta, TaskPhase, TurnRole,
    WireProtocol,
};
use futures::{stream, StreamExt};
use reqwest::Client;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};

/// Bound idle session bookkeeping so a long-lived router never grows without
/// limit; the least recently touched session is evicted past this size.
const MAX_SESSION_ENTRIES: usize = 512;

/// Realistic vision budget for one embedded image payload. Providers bill a
/// base64 screenshot as a fixed-size vision token block, never as raw ASCII.
const VISION_IMAGE_TOKENS: usize = 1_600;

const DATA_URI_PREFIX: &str = "data:image/";
const ATTACHMENT_TAG: &str = "<attachment";

fn is_base64_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'=')
}

/// Locate the next recognized image anchor: an inline `data:image/` URI or an
/// `<attachment` tag. Returns the offset and whether it is the data URI form.
fn find_next_anchor(text: &str) -> Option<(usize, bool)> {
    let data = text.find(DATA_URI_PREFIX).map(|at| (at, true));
    let attach = text.find(ATTACHMENT_TAG).map(|at| (at, false));
    match (data, attach) {
        (Some(data), Some(attach)) => Some(if data.0 <= attach.0 { data } else { attach }),
        (found, None) => found,
        (None, found) => found,
    }
}

/// `(run_offset, run_length)` of the base64 payload following
/// `data:image/<subtype>;base64,` inside `rest`.
fn data_uri_payload_span(rest: &str) -> Option<(usize, usize)> {
    let bytes = rest.as_bytes();
    let mut index = 0usize;
    while index < bytes.len()
        && (bytes[index].is_ascii_alphanumeric() || matches!(bytes[index], b'.' | b'+' | b'-'))
    {
        index += 1;
    }
    if index == 0 {
        return None;
    }
    let after = rest[index..].strip_prefix(";base64,")?;
    let run = after
        .bytes()
        .take_while(|byte| is_base64_byte(*byte))
        .count();
    (run > 0).then_some((index + ";base64,".len(), run))
}

/// Span of the base64 payload inside the `data` attribute of an
/// `<attachment ...>` tag. Handles both raw and JSON-escaped quotes so
/// serialized blocks are recognized identically.
fn attachment_payload_span(tag_text: &str) -> Option<(usize, usize)> {
    let rest = &tag_text[ATTACHMENT_TAG.len()..];
    let end = rest.find(['<', '>'])?;
    let attributes = &rest[..end];
    if !rest[end..].starts_with('>') || !attributes.starts_with(char::is_whitespace) {
        return None;
    }
    if !attributes.ends_with('/') {
        let (body, _) = rest[end + 1..].split_once("</attachment>")?;
        if body.contains(ATTACHMENT_TAG) {
            return None;
        }
    }
    let (_, mime) = attachment_attribute(attributes, "media_type=")?;
    if !mime
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("image/"))
        || mime.len() == 6
    {
        return None;
    }
    let (at, data) = attachment_attribute(attributes, "data=")?;
    if data.is_empty() || !data.bytes().all(is_base64_byte) {
        return None;
    }
    let start = ATTACHMENT_TAG.len() + at;
    Some((start, start + data.len()))
}

fn attachment_attribute<'a>(attributes: &'a str, key: &str) -> Option<(usize, &'a str)> {
    let (at, _) = attributes
        .match_indices(key)
        .find(|(at, _)| attributes[..*at].ends_with(char::is_whitespace))?;
    let after = &attributes[at + key.len()..];
    let quote = ["\"", r#"\""#]
        .into_iter()
        .find(|quote| after.starts_with(*quote))?;
    let value_start = at + key.len() + quote.len();
    let (value, _) = attributes[value_start..].split_once(quote)?;
    Some((value_start, value))
}

/// Byte ranges of every embedded image payload in `text`.
fn image_payload_spans(text: &str) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut cursor = 0usize;
    while let Some((offset, is_data_uri)) = find_next_anchor(&text[cursor..]) {
        let at = cursor + offset;
        if is_data_uri {
            match data_uri_payload_span(&text[at + DATA_URI_PREFIX.len()..]) {
                Some((run_offset, run_len)) => {
                    let start = at + DATA_URI_PREFIX.len() + run_offset;
                    spans.push((start, start + run_len));
                    cursor = start + run_len;
                }
                None => cursor = at + DATA_URI_PREFIX.len(),
            }
        } else {
            match attachment_payload_span(&text[at..]) {
                Some((start, end)) => {
                    spans.push((at + start, at + end));
                    cursor = at + end;
                }
                None => cursor = at + ATTACHMENT_TAG.len(),
            }
        }
    }
    spans
}

#[derive(Default)]
struct SessionState {
    seen: HashSet<String>,
    since_compaction: usize,
    boundaries: Vec<Boundary>,
    last_target: Option<TargetKey>,
    /// Turns already delivered under the current anchor lineage. Lets a
    /// stateful Responses request slice to the post-anchor delta turns
    /// instead of replaying the entire transcript under `previous_response_id`.
    /// Keep the bytes as well as IDs so an explicit delta can recover when
    /// the provider definitively rejects its continuation anchor.
    sent: Vec<ConversationTurn>,
}

/// LRU-bounded session map shared by every router clone.
#[derive(Default)]
struct SessionCache {
    map: HashMap<String, Arc<tokio::sync::Mutex<SessionState>>>,
    order: VecDeque<String>,
}

impl SessionCache {
    fn entry(&mut self, id: &str) -> Arc<tokio::sync::Mutex<SessionState>> {
        if let Some(existing) = self.map.get(id) {
            let existing = existing.clone();
            if let Some(position) = self.order.iter().position(|candidate| candidate == id) {
                self.order.remove(position);
                self.order.push_back(id.to_owned());
            }
            return existing;
        }
        let created = Arc::new(tokio::sync::Mutex::new(SessionState::default()));
        if self.map.len() >= MAX_SESSION_ENTRIES {
            if let Some(oldest) = self.order.pop_front() {
                self.map.remove(&oldest);
            }
        }
        self.map.insert(id.to_owned(), created.clone());
        self.order.push_back(id.to_owned());
        created
    }

    fn remove(&mut self, id: &str) {
        self.map.remove(id);
        self.order.retain(|candidate| candidate != id);
    }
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

type RequestPreflight = dyn Fn(&ModelInvocationRequest) -> Result<(), AthenaError> + Send + Sync;

/// Retries occur only before any streaming output has been delivered. Replaying
/// a partially consumed response could duplicate text or execute tools twice.
pub struct MultiProtocolRouter {
    vault: Arc<AuthVault>,
    responses: OpenaiResponsesAdapter,
    anthropic: AnthropicMessagesAdapter,
    compat: OpenaiCompatAdapter,
    cli: CliBridge,
    health: Arc<HealthMatrix>,
    sessions: Mutex<SessionCache>,
    compaction_interval: usize,
    max_attempts: usize,
    fallback_chain: Vec<ModelTarget>,
    phase_overrides: Vec<(TaskPhase, ModelTarget)>,
    discovery_probe_urls: Option<Vec<String>>,
    request_preflight: Option<Arc<RequestPreflight>>,
    credential_bindings: Vec<CredentialBinding>,
}

/// A profile-level credential override (`api_key_env`). It applies only to
/// targets with the same pool provider, model id and base URL, so the bound
/// keys can never be sent to another provider or endpoint.
#[derive(Clone, Debug)]
struct CredentialBinding {
    provider: String,
    model_id: String,
    base_url: Option<String>,
    pool: String,
}
impl CredentialBinding {
    fn matches(&self, target: &ModelTarget) -> bool {
        MultiProtocolRouter::pool_id(target) == self.provider
            && target.model_id == self.model_id
            && target.base_url == self.base_url
    }
}
impl MultiProtocolRouter {
    pub fn new_default() -> Self {
        Self::with_vault(Arc::new(AuthVault::from_env()))
            .with_fallback_chain(fallback_chain_from_env().unwrap_or_default())
    }
    pub fn with_vault(vault: Arc<AuthVault>) -> Self {
        Self::with_client(vault, default_client())
    }
    pub fn with_client(vault: Arc<AuthVault>, client: Client) -> Self {
        Self {
            vault,
            responses: OpenaiResponsesAdapter::new(client.clone()),
            anthropic: AnthropicMessagesAdapter::new(client.clone()),
            compat: OpenaiCompatAdapter::new(client),
            cli: CliBridge::new(),
            health: Arc::new(HealthMatrix::new()),
            sessions: Mutex::new(SessionCache::default()),
            compaction_interval: 60,
            max_attempts: 8,
            fallback_chain: Vec::new(),
            phase_overrides: Vec::new(),
            discovery_probe_urls: None,
            request_preflight: None,
            credential_bindings: Vec::new(),
        }
    }
    /// Authenticate `target` with the keys in environment variable `env_name`
    /// (a single key or a comma-separated pool) instead of the provider-wide
    /// `<PROVIDER>_API_KEY(S)`. The binding is exact: other models, endpoints
    /// and providers keep their own pools. The first binding for a target wins.
    pub fn with_credential_env(mut self, target: &ModelTarget, env_name: &str) -> Self {
        if target.wire_protocol == WireProtocol::CliBridge
            || self.credential_bindings.iter().any(|binding| binding.matches(target))
        {
            return self;
        }
        let provider = Self::pool_id(target).to_owned();
        let pool = format!("{provider}#env:{}", env_name.trim());
        self.vault.bind_env_pool(pool.clone(), env_name);
        self.credential_bindings.push(CredentialBinding {
            provider,
            model_id: target.model_id.clone(),
            base_url: target.base_url.clone(),
            pool,
        });
        self
    }
    /// The vault pool that authenticates `target`.
    pub(crate) fn credential_pool<'a>(&'a self, target: &'a ModelTarget) -> &'a str {
        self.credential_bindings
            .iter()
            .find(|binding| binding.matches(target))
            .map_or_else(|| Self::pool_id(target), |binding| binding.pool.as_str())
    }
    /// Install a session-aware budget check for every actual dispatch target.
    /// Rejected cascade candidates are skipped before credentials or I/O; the
    /// hook also runs for retries, native compaction, and summary requests.
    /// The shared request contract has no USD policy, so the composition root
    /// must connect this hook to its context engine's `check_request_budget`.
    pub fn with_request_preflight(
        mut self,
        preflight: impl Fn(&ModelInvocationRequest) -> Result<(), AthenaError> + Send + Sync + 'static,
    ) -> Self {
        self.request_preflight = Some(Arc::new(preflight));
        self
    }

    fn check_request_preflight(&self, req: &ModelInvocationRequest) -> Result<(), AthenaError> {
        if req.research_mode && req.target.wire_protocol == WireProtocol::CliBridge {
            // Built-in policy precedes optional caller callbacks, including on
            // fallback, phase, retry, and summary/compaction dispatch paths.
            return Err(AthenaError::Config(
                "native CLI/SDK transport is unavailable in research mode".into(),
            ));
        }
        match &self.request_preflight {
            Some(preflight) => preflight(req),
            None => Ok(()),
        }
    }

    pub fn with_fallback_chain(mut self, chain: Vec<ModelTarget>) -> Self {
        self.fallback_chain = chain;
        self
    }
    pub fn with_fallback_chain_from_env(mut self) -> Result<Self, AthenaError> {
        self.fallback_chain = fallback_chain_from_env()?;
        Ok(self)
    }
    pub fn with_phase_override(mut self, phase: TaskPhase, target: ModelTarget) -> Self {
        if let Some((_, existing)) = self
            .phase_overrides
            .iter_mut()
            .find(|(configured, _)| *configured == phase)
        {
            *existing = target;
        } else {
            self.phase_overrides.push((phase, target));
        }
        self
    }
    pub fn fallback_chain(&self) -> &[ModelTarget] {
        &self.fallback_chain
    }
    /// Override optional local/environment catalog probes. Configured fallback
    /// and phase endpoints are still discovered; an empty list disables probes.
    pub fn with_discovery_probe_urls(mut self, urls: Vec<String>) -> Self {
        self.discovery_probe_urls = Some(urls);
        self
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
    /// Share an externally configured breaker matrix (tests pre-trip circuits,
    /// orchestrators aggregate fleet telemetry across router clones).
    pub fn with_health_matrix(mut self, matrix: Arc<HealthMatrix>) -> Self {
        self.health = matrix;
        self
    }
    pub fn with_health_policy(self, policy: HealthPolicy) -> Self {
        self.with_health_matrix(Arc::new(HealthMatrix::with_policy(policy)))
    }
    /// Per-`(provider_id, model_id)` circuit state and rolling telemetry for
    /// observability dashboards, sorted deterministically by target identity.
    pub fn health_snapshots(&self) -> Vec<ProviderHealthSnapshot> {
        self.health.snapshots()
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
            .entry(id)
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
    pub(crate) fn pool_id(target: &ModelTarget) -> &str {
        if !target.provider_id.is_empty() {
            return &target.provider_id;
        }
        match target.wire_protocol {
            WireProtocol::OpenaiResponses => "openai",
            WireProtocol::AnthropicMessages => "anthropic",
            _ => "custom",
        }
    }
    async fn dispatch_stream(
        &self,
        req: ModelInvocationRequest,
    ) -> Result<DeltaStream, AthenaError> {
        let mut targets = vec![req.target.clone()];
        targets.extend(
            self.fallback_chain
                .iter()
                .filter(|target| **target != req.target)
                .cloned(),
        );
        let mut last_error = None;
        for target in targets {
            let candidate = self.normalize_for_target(&req, &target).await;
            if let Err(error) = self.check_request_preflight(&candidate) {
                last_error = Some(error);
                continue;
            }
            let health_key: HealthKey = (target.provider_id.clone(), target.model_id.clone());
            // A tripped circuit costs zero timeout delay: skip straight to the
            // next cascade entry instead of waiting on a known-dead target.
            let admission = self.health.admit(&health_key);
            if !admission.allowed {
                last_error = Some(AthenaError::Provider {
                    provider: target.provider_id.clone(),
                    status: Some(503),
                    retry_after_secs: self.health.retry_in_secs(&health_key),
                    message: format!(
                        "circuit open for {}/{}; skipping to the next fallback target",
                        target.provider_id, target.model_id
                    ),
                });
                continue;
            }
            // RAII probe ownership: dropped guards release the HalfOpen slot,
            // covering prepare errors and caller-future cancellation alike.
            let guard = ProbeGuard::arm(&self.health, &health_key, admission.probe);
            // A fallback may have a much smaller context window than the
            // primary. Re-evaluate pressure against its own capabilities.
            let (candidate, sent) = match self.prepare(candidate).await {
                Ok(candidate) => candidate,
                Err(error) if retryable(&error) => {
                    last_error = Some(error);
                    continue;
                }
                Err(error) => return Err(error),
            };
            let replay = (candidate.store
                && candidate.target.wire_protocol == WireProtocol::OpenaiResponses
                && candidate.previous_response_id.is_some())
            .then(|| {
                let mut replay = candidate.clone();
                replay.previous_response_id = None;
                replay.turns = sent.clone();
                replay
            });
            let result = self
                .dispatch_stream_target(candidate, admission.probe, guard)
                .await;
            let result = match (result, replay) {
                (Err(error), Some(replay)) if matches!(&error, AthenaError::Provider { status: Some(400 | 404), message, .. } if message == crate::transport::REJECTED_CONTINUATION) =>
                {
                    // Only an explicit rejected anchor permits replay, once.
                    // Transient failures or errors after accepted deltas never
                    // enter this path, avoiding speculative duplicate work.
                    let admission = self.health.admit(&health_key);
                    if !admission.allowed {
                        return Err(error);
                    }
                    let guard = ProbeGuard::arm(&self.health, &health_key, admission.probe);
                    self.dispatch_stream_target(replay, admission.probe, guard)
                        .await
                }
                (result, _) => result,
            };
            match result {
                Ok(stream) => {
                    // The runtime will persist this stream's response id.
                    // Remember the actual provider, rather than the originally
                    // requested target, so a later primary request cannot send
                    // an Anthropic/CLI id to the OpenAI Responses endpoint.
                    let session = self.session(&req.session_id);
                    let mut state = session.lock().await;
                    state.last_target = Some(TargetKey(
                        target.provider_id,
                        target.model_id,
                        target.wire_protocol,
                        target.base_url,
                    ));
                    state.sent = sent;
                    return Ok(stream);
                }
                Err(error) if retryable(&error) => last_error = Some(error),
                Err(error) => return Err(error),
            }
        }
        Err(last_error.unwrap_or_else(|| AthenaError::Config("fallback chain exhausted".into())))
    }

    async fn normalize_for_target(
        &self,
        req: &ModelInvocationRequest,
        target: &ModelTarget,
    ) -> ModelInvocationRequest {
        let mut candidate = normalize_request(req, target);
        let state = self.session(&req.session_id);
        let state = state.lock().await;
        let target_key = TargetKey::from_request(&candidate);
        project_boundaries(&mut candidate, &state.boundaries, &target_key);
        candidate
    }

    async fn dispatch_stream_target(
        &self,
        req: ModelInvocationRequest,
        mut probe: bool,
        mut guard: ProbeGuard,
    ) -> Result<DeltaStream, AthenaError> {
        let health_key: HealthKey = (req.target.provider_id.clone(), req.target.model_id.clone());
        if req.target.wire_protocol == WireProtocol::CliBridge {
            self.check_request_preflight(&req)?;
            let started = Instant::now();
            let inner = match self.cli.stream(req).await {
                Ok(inner) => inner,
                // Dropping the guard releases the HalfOpen probe slot.
                Err(error) => return Err(error),
            };
            let mut stream =
                InstrumentedStream::new(self.health.clone(), health_key, started, inner, probe);
            guard.defuse();
            return match stream.next().await {
                Some(Ok(first)) => Ok(stream::iter([Ok(first)]).chain(stream).boxed()),
                Some(Err(error)) => Err(error),
                None => Ok(stream.boxed()),
            };
        }
        let provider = self.credential_pool(&req.target);
        let mut excluded = HashSet::new();
        let mut last_error = None;
        for attempt in 0..self.max_attempts {
            self.check_request_preflight(&req)?;
            // A circuit tripped mid-dispatch must not keep burning retries
            // against an open target; cascade onward immediately instead.
            if attempt > 0 && !probe {
                let admission = self.health.admit(&health_key);
                if !admission.allowed {
                    break;
                }
                probe = admission.probe;
                guard = ProbeGuard::arm(&self.health, &health_key, probe);
            }
            let lease = match self.vault.acquire_excluding(provider, &excluded) {
                Ok(lease) => lease,
                Err(error) => return Err(last_error.unwrap_or(error)),
            };
            let started = Instant::now();
            let error = match self
                .invoke_stream(req.clone(), lease.as_ref().map(|k| k.secret()))
                .await
            {
                Ok(mut inner) => match inner.next().await {
                    None => return Ok(stream::empty().boxed()),
                    Some(Err(error)) => error,
                    Some(Ok(first)) => {
                        let inner = stream::once(async { Ok(first) }).chain(inner).boxed();
                        let mut stream = InstrumentedStream::new(
                            self.health.clone(),
                            health_key,
                            started,
                            inner,
                            probe,
                        );
                        guard.defuse();
                        // Record the successful contact before handing off the stream.
                        let first = stream.next().await;
                        return Ok(stream::iter(first).chain(stream).boxed());
                    }
                },
                Err(error) => error,
            };
            // HTTP failures and SSE errors before the first delta have the
            // same retry policy. Only an exhausted 429 counts against the target.
            let (status, delay) = error_status(&error);
            if let Some(key) = &lease {
                self.vault.report_status(provider, key, status, delay);
                if matches!(status, 401 | 403 | 429) {
                    excluded.insert(key.index);
                }
            }
            let exhausted = matches!(status, 401 | 403 | 429)
                && !self.vault.has_healthy_untried(provider, &excluded);
            if status != 429 || exhausted {
                self.health.record_failure(&health_key, &error);
                if crate::health::breaker_failure(&error) {
                    guard.defuse();
                    probe = false;
                }
            }
            if !retryable(&error) || exhausted {
                return Err(error);
            }
            last_error = Some(error);
            if attempt + 1 < self.max_attempts {
                tokio::time::sleep(jittered_backoff(25, attempt)).await;
            }
        }
        Err(last_error
            .unwrap_or_else(|| AthenaError::Config("provider retry budget exhausted".into())))
    }
    async fn dispatch_compact(
        &self,
        req: ModelInvocationRequest,
    ) -> Result<CompactionResult, AthenaError> {
        // The public compact contract cannot describe the cryptographic
        // origin of its result. Keep that operation on the requested target;
        // automatic compaction may cascade because it archives that origin.
        let candidate = self.normalize_for_target(&req, &req.target).await;
        self.dispatch_compact_target(candidate).await
    }

    async fn dispatch_compact_with_origin(
        &self,
        req: ModelInvocationRequest,
    ) -> Result<(CompactionResult, TargetKey), AthenaError> {
        let mut targets = vec![req.target.clone()];
        targets.extend(
            self.fallback_chain
                .iter()
                .filter(|target| **target != req.target)
                .cloned(),
        );
        let mut last_error = None;
        for target in targets {
            let candidate = self.normalize_for_target(&req, &target).await;
            if let Err(error) = self.check_request_preflight(&candidate) {
                last_error = Some(error);
                continue;
            }
            let origin = TargetKey::from_request(&candidate);
            match self.dispatch_compact_target(candidate).await {
                Ok(result) => return Ok((result, origin)),
                Err(error) if retryable(&error) => last_error = Some(error),
                Err(error) => return Err(error),
            }
        }
        Err(last_error
            .unwrap_or_else(|| AthenaError::Config("compaction fallback chain exhausted".into())))
    }

    async fn dispatch_compact_target(
        &self,
        req: ModelInvocationRequest,
    ) -> Result<CompactionResult, AthenaError> {
        if !matches!(
            req.target.wire_protocol,
            WireProtocol::OpenaiResponses | WireProtocol::AnthropicMessages
        ) {
            return self.summarize(req).await;
        }
        let provider = self.credential_pool(&req.target);
        let mut excluded = HashSet::new();
        let mut last_error = None;
        for attempt in 0..self.max_attempts {
            self.check_request_preflight(&req)?;
            let lease = match self.vault.acquire_excluding(provider, &excluded) {
                Ok(key) => key,
                Err(error) => {
                    if last_error
                        .as_ref()
                        .is_some_and(|e| matches!(error_status(e).0, 500..=599))
                    {
                        excluded.clear();
                        tokio::time::sleep(jittered_backoff(50, attempt)).await;
                        self.vault.acquire_excluding(provider, &excluded)?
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
                        self.vault.report_status(provider, &lease, status, delay);
                        excluded.insert(lease.index);
                    } else {
                        if matches!(error_status(&error).0, 401 | 403 | 429) {
                            return Err(error);
                        }
                        tokio::time::sleep(jittered_backoff(50, attempt)).await;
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
        // The compaction dispatcher owns fallback and origin tracking.
        // Re-entering the generation cascade here would lose that origin and
        // recursively apply pressure compaction to the summary request.
        let mut stream = self
            .dispatch_stream_target(req, false, ProbeGuard::idle())
            .await?;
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
    ) -> Result<(ModelInvocationRequest, Vec<ConversationTurn>), AthenaError> {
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
        for turn in &req.turns {
            if state.seen.insert(turn.id.clone()) {
                state.since_compaction += 1;
            }
        }
        project_boundaries(&mut req, &state.boundaries, &target);
        let pressure_compaction = req.target.max_context_tokens > 0
            && estimate_request_tokens(&req) as f64 > req.target.max_context_tokens as f64 * 0.80;
        let cadence_compaction =
            self.compaction_interval > 0 && state.since_compaction >= self.compaction_interval;
        if pressure_compaction || cadence_compaction {
            let candidates = if pressure_compaction {
                compaction_candidates_with_recent(&req.turns, 1)
            } else {
                compaction_candidates(&req.turns)
            };
            if !candidates.is_empty() {
                let mut compact_req = req.clone();
                compact_req
                    .turns
                    .retain(|turn| candidates.contains(&turn.id));
                compact_req.previous_response_id = None;
                // Compaction performs async provider calls and target
                // normalization, both of which may need this session lock.
                drop(state);
                let (result, origin) = if pressure_compaction {
                    // Pressure relief must be readable by this target. A
                    // foreign encrypted result would restore the large input
                    // immediately and defeat this capacity guard.
                    (
                        self.dispatch_compact_target(compact_req).await?,
                        target.clone(),
                    )
                } else {
                    self.dispatch_compact_with_origin(compact_req).await?
                };
                state = session.lock().await;
                // Only the requested eligible turns may be retired by a provider.
                let replaced: HashSet<_> = result
                    .replaced_turn_ids
                    .into_iter()
                    .filter(|id| candidates.contains(id))
                    .collect();
                let replaced: HashSet<_> = expand_tool_pairs(&req.turns, &replaced)
                    .intersection(&candidates)
                    .cloned()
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
                        origin,
                        originals,
                    });
                    state.since_compaction = 0;
                    // The compaction endpoint itself may have failed over to
                    // another provider. Restore archived originals whenever
                    // the next generation target cannot decrypt that state.
                    project_boundaries(&mut req, &state.boundaries, &target);
                }
            }
        }
        let mut sent = Vec::new();
        if req.store && req.target.wire_protocol == WireProtocol::OpenaiResponses {
            sent.extend(req.turns.iter().cloned());
            if req.previous_response_id.is_some() && !state.sent.is_empty() && !sent.is_empty() {
                if sent
                    .iter()
                    .map(|turn| &turn.id)
                    .take(state.sent.len())
                    .eq(state.sent.iter().map(|turn| &turn.id))
                    && sent.len() > state.sent.len()
                {
                    req.turns.drain(..state.sent.len());
                } else {
                    let prior: HashSet<_> = state.sent.iter().map(|turn| &turn.id).collect();
                    if sent.iter().any(|turn| prior.contains(&turn.id)) {
                        // Replay or fork: a divergent transcript cannot extend that anchor.
                        req.previous_response_id = None;
                    } else {
                        // The caller already supplied only the post-anchor delta.
                        let mut lineage = state.sent.clone();
                        lineage.append(&mut sent);
                        sent = lineage;
                    }
                }
            }
        }
        drop(state);
        if req.target.max_context_tokens > 0
            && estimate_request_tokens(&req) > req.target.max_context_tokens
        {
            // Never discard pinned/recent content to force a request to fit.
            // Capacity failure is eligible for a larger fallback target.
            return Err(AthenaError::Provider {
                provider: req.target.provider_id.clone(),
                status: Some(503),
                retry_after_secs: None,
                message: "estimated input still exceeds this target's context capacity after safe compaction".into(),
            });
        }
        Ok((req, sent))
    }
}
impl Default for MultiProtocolRouter {
    fn default() -> Self {
        Self::new_default()
    }
}

impl MultiProtocolRouter {
    /// Route a request through a configured phase target. The base provider
    /// contract has no `TaskPhase` field, so phase-aware callers use this
    /// explicit entry point.
    pub async fn stream_for_phase(
        &self,
        mut req: ModelInvocationRequest,
        phase: TaskPhase,
    ) -> Result<DeltaStream, AthenaError> {
        if let Some((_, target)) = self
            .phase_overrides
            .iter()
            .find(|(configured, _)| *configured == phase)
        {
            req = normalize_request(&req, target);
        }
        self.dispatch_stream(req).await
    }

    pub async fn discover_models(
        &self,
        base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        if base_url.is_some_and(|url| url.starts_with("cli://")) {
            return Ok(detect_cli_models(base_url));
        }
        let client = Client::builder()
            .connect_timeout(std::time::Duration::from_secs(2))
            .timeout(std::time::Duration::from_secs(4))
            .build()
            .map_err(|error| {
                AthenaError::Config(format!("model discovery client failed: {error}"))
            })?;
        let configured_targets: Vec<_> = self
            .fallback_chain
            .iter()
            .chain(self.phase_overrides.iter().map(|(_, target)| target))
            .filter(|target| target.wire_protocol != WireProtocol::CliBridge)
            .collect();
        let mut targets: Vec<_> = configured_targets.into_iter().cloned().collect();
        for target in &mut targets {
            if target.base_url.is_none() {
                target.base_url =
                    crate::transport::env_base_url(target.wire_protocol).or_else(|| {
                        Some(
                            match target.wire_protocol {
                                WireProtocol::AnthropicMessages => "https://api.anthropic.com",
                                _ => "https://api.openai.com",
                            }
                            .to_owned(),
                        )
                    });
            }
        }
        if let Some(base_url) = base_url {
            let configured = targets.iter().find(|target| {
                target.base_url.as_deref().is_some_and(|configured| {
                    crate::transport::endpoint(configured, "/v1/models")
                        == crate::transport::endpoint(base_url, "/v1/models")
                })
            });
            if let Some(target) = configured {
                return self.discover_target(&client, target, true).await;
            }
            let (target, trusted) = discovery_probe(base_url);
            return self.discover_target(&client, &target, trusted).await;
        }
        let mut targets: Vec<_> = targets.into_iter().map(|target| (target, true)).collect();
        if let Some(urls) = &self.discovery_probe_urls {
            targets.extend(urls.iter().map(|base| discovery_probe(base)));
        } else {
            for variable in [
                "CUSTOM_OPENAI_BASE_URL",
                "OPENAI_BASE_URL",
                "ANTHROPIC_BASE_URL",
                "OLLAMA_BASE_URL",
            ] {
                if let Ok(base) = std::env::var(variable) {
                    if !base.trim().is_empty() {
                        targets.push(discovery_probe(base.trim()));
                    }
                }
            }
            for base in [
                "http://127.0.0.1:11434/v1",
                "http://127.0.0.1:8000/v1",
                "http://127.0.0.1:1234/v1",
                "http://127.0.0.1:30000/v1",
            ] {
                targets.push(discovery_probe(base));
            }
        }
        let mut seen = HashSet::new();
        targets.retain(|(target, _)| {
            seen.insert(crate::transport::endpoint(
                target.base_url.as_deref().expect("discovery endpoint"),
                "/v1/models",
            ))
        });
        let results = futures::future::join_all(
            targets
                .iter()
                .map(|(target, trusted)| self.discover_target(&client, target, *trusted)),
        )
        .await;
        let mut models = detect_cli_models(None);
        for result in results.into_iter().flatten() {
            models.extend(result);
        }
        models.sort_by(|left, right| {
            (&left.provider_id, &left.model_id).cmp(&(&right.provider_id, &right.model_id))
        });
        models.dedup_by(|left, right| {
            left.provider_id == right.provider_id && left.model_id == right.model_id
        });
        Ok(models)
    }

    async fn discover_target(
        &self,
        client: &Client,
        target: &ModelTarget,
        use_credentials: bool,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        // Probing an unconfigured localhost port must never disclose a key.
        let key = if use_credentials {
            self.vault.acquire(self.credential_pool(target))?
        } else {
            None
        };
        let secret = key.as_ref().map(|key| key.secret());
        let mut headers = std::collections::BTreeMap::<String, String>::new();
        if target.wire_protocol == WireProtocol::AnthropicMessages {
            headers.insert("anthropic-version".into(), "2023-06-01".into());
            if let Some(secret) = secret {
                headers.insert("x-api-key".into(), secret.into());
            }
        }
        for (name, value) in &target.custom_headers {
            headers.retain(|existing, _| !existing.eq_ignore_ascii_case(name));
            headers.insert(name.clone(), value.clone());
        }
        let models = crate::discovery::discover_models(
            client,
            target.base_url.as_deref(),
            if target.wire_protocol == WireProtocol::AnthropicMessages {
                None
            } else {
                secret
            },
            &headers,
        )
        .await?;
        Ok(crate::discovery::into_contract_models(
            &target.provider_id,
            target.wire_protocol,
            models,
        ))
    }
}

fn discovery_probe(base: &str) -> (ModelTarget, bool) {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    let catalog = crate::transport::endpoint(base, "/v1/models");
    let known = [
        (
            "openai",
            WireProtocol::OpenaiResponses,
            Some("https://api.openai.com"),
        ),
        (
            "anthropic",
            WireProtocol::AnthropicMessages,
            Some("https://api.anthropic.com"),
        ),
        ("custom", WireProtocol::OpenaiChatCompletions, None),
    ]
    .into_iter()
    .find(|(_, protocol, default)| {
        crate::transport::env_base_url(*protocol)
            .as_deref()
            .or(*default)
            .is_some_and(|configured| {
                crate::transport::endpoint(configured, "/v1/models") == catalog
            })
    });
    let (provider, protocol, _) =
        known.unwrap_or(("custom", WireProtocol::OpenaiChatCompletions, None));
    target.provider_id = provider.to_owned();
    target.wire_protocol = protocol;
    target.base_url = Some(base.to_owned());
    (target, known.is_some())
}

fn detect_cli_models(base_url: Option<&str>) -> Vec<DiscoveredModel> {
    let requested = base_url
        .and_then(|url| url.strip_prefix("cli://"))
        .filter(|name| !name.is_empty());
    let requested = match requested {
        Some(name) => match crate::discovery::canonical_cli_name(name) {
            Some(name) => Some(name),
            None => return Vec::new(),
        },
        None => None,
    };
    [("agy", "agy"), ("claude", "claude"), ("codex", "codex")]
        .into_iter()
        .filter(|(_, binary)| requested.is_none_or(|name| name == *binary))
        .filter(|(provider, binary)| {
            crate::discovery::detect_cli_executable(provider, Some(binary)).is_some()
        })
        .map(|(provider, binary)| DiscoveredModel {
            provider_id: provider.into(),
            model_id: binary.into(),
            wire_protocol: WireProtocol::CliBridge,
            context_window: None,
            supports_tools: Some(true),
        })
        .collect()
}

/// Transitively grow `seeds` across paired `(ToolUse.id, ToolResult.tool_call_id)`
/// turns so tool transactions are never split into orphaned halves.
fn expand_tool_pairs(turns: &[ConversationTurn], seeds: &HashSet<String>) -> HashSet<String> {
    if seeds.is_empty() {
        return seeds.clone();
    }
    let mut expanded = seeds.clone();
    loop {
        let touched_calls: HashSet<&str> = turns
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
        // Keep whole tool transactions together across pin/fold boundaries.
        let replaced = expand_tool_pairs(&req.turns, &boundary.replaced);
        if &boundary.origin == target {
            let position = req
                .turns
                .iter()
                .position(|t| replaced.contains(&t.id))
                .unwrap_or(0);
            let pins = req
                .turns
                .iter()
                .filter(|turn| turn.pinned)
                .map(|turn| turn.id.clone())
                .collect();
            let protected = expand_tool_pairs(&req.turns, &pins);
            req.turns
                .retain(|t| !replaced.contains(&t.id) || protected.contains(&t.id));
            if !summary_present {
                req.turns
                    .insert(position.min(req.turns.len()), boundary.summary.clone());
            }
        } else if !summary_present {
            let position = req
                .turns
                .iter()
                .rposition(|t| replaced.contains(&t.id))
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

/// Bounded-step backoff with clock-derived jitter so simultaneous retriers
/// never synchronize their retry storms.
fn jittered_backoff(base_ms: u64, attempt: usize) -> std::time::Duration {
    let spread = base_ms.saturating_mul((attempt as u64).saturating_add(1));
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| u64::from(since.subsec_nanos()))
        .unwrap_or(0);
    let jitter = nanos ^ u64::from(u32::wrapping_mul(attempt as u32, 0x9E37_79B9));
    std::time::Duration::from_millis(spread.saturating_add(jitter % (spread / 2 + 1)))
}

fn compaction_candidates(turns: &[ConversationTurn]) -> HashSet<String> {
    compaction_candidates_with_recent(turns, 8)
}

fn compaction_candidates_with_recent(
    turns: &[ConversationTurn],
    recent_turns_to_keep: usize,
) -> HashSet<String> {
    let mut candidates: HashSet<_> = turns
        .iter()
        .take(turns.len().saturating_sub(recent_turns_to_keep))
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

fn estimate_request_tokens(req: &ModelInvocationRequest) -> usize {
    // Keep the provider independent of the context crate while using the same
    // fast word-run/punctuation approximation. Counting serialized framing is
    // conservative for the router's safety threshold.
    fn text_tokens(text: &str) -> usize {
        // Embedded base64 screenshots are billed as vision tokens, not as
        // megabytes of ASCII; counting the raw alphabet rejects legitimate
        // screenshot prompts with a false 503 capacity error.
        let mut start = 0;
        let mut tokens = 0usize;
        for (payload, end) in image_payload_spans(text) {
            tokens = tokens
                .saturating_add(plain_tokens(&text[start..payload]))
                .saturating_add(VISION_IMAGE_TOKENS);
            start = end;
        }
        tokens.saturating_add(plain_tokens(&text[start..]))
    }
    fn plain_tokens(residual: &str) -> usize {
        let mut total = 0usize;
        let mut word = 0usize;
        for character in residual.chars() {
            if character.is_ascii_alphanumeric() || character == '_' {
                word = word.saturating_add(1);
            } else {
                total = total.saturating_add(word.saturating_add(3) / 4);
                word = 0;
                if !character.is_ascii_whitespace() || matches!(character, '\n' | '\r') {
                    total = total.saturating_add(1);
                }
            }
        }
        total.saturating_add(word.saturating_add(3) / 4)
    }
    let mut total = 0usize;
    for block in &req.static_system_blocks {
        total = total.saturating_add(text_tokens(
            &serde_json::to_string(block).unwrap_or_default(),
        ));
    }
    for tool in &req.tools {
        if req.target.supports_deferred_tools && tool.defer_loading {
            continue;
        }
        total = total.saturating_add(8).saturating_add(text_tokens(
            &serde_json::to_string(tool).unwrap_or_default(),
        ));
    }
    for turn in &req.turns {
        total = total.saturating_add(4);
        for block in &turn.blocks {
            total = total.saturating_add(text_tokens(
                &serde_json::to_string(block).unwrap_or_default(),
            ));
        }
    }
    total
}

#[async_trait]
impl ProviderAdapter for MultiProtocolRouter {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::OpenaiResponses
    }
    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        self.dispatch_stream(req).await
    }
    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        self.dispatch_compact(req).await
    }
    async fn discover_models(
        &self,
        base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        MultiProtocolRouter::discover_models(self, base_url).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::ModelTarget;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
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
            research_mode: false,
            session_id: "s".into(),
            target: ModelTarget::gpt_6_1_sol_default(),
            static_system_blocks: vec![],
            tools: vec![],
            turns,
            previous_response_id: Some("old".into()),
            store: false,
        }
    }
    async fn read_request(socket: &mut TcpStream) -> String {
        let mut bytes = Vec::new();
        let mut header_end = None;
        let mut content_length = 0usize;
        loop {
            let mut chunk = [0u8; 2048];
            let count = socket.read(&mut chunk).await.unwrap();
            assert!(count > 0, "client closed before complete HTTP request");
            bytes.extend_from_slice(&chunk[..count]);
            if header_end.is_none() {
                if let Some(position) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                    let end = position + 4;
                    let headers = String::from_utf8_lossy(&bytes[..end]);
                    content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    header_end = Some(end);
                }
            }
            if header_end.is_some_and(|end| bytes.len() >= end + content_length) {
                return String::from_utf8(bytes).unwrap();
            }
        }
    }
    async fn write_response(socket: &mut TcpStream, status: &str, body: &str, content_type: &str) {
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
    }
    fn local_listener() -> (TcpListener, String) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let listener = TcpListener::from_std(listener).unwrap();
        (listener, format!("http://{address}/v1"))
    }

    #[tokio::test]
    async fn profile_credential_env_binds_exact_targets_without_leaking_to_other_pools() {
        // Synthetic credentials live in a child process instead of mutating the
        // multithreaded test process's environment.
        const CHILD: &str = "ATHENA_TEST_ROUTER_CREDENTIAL_ENV_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "router::tests::profile_credential_env_binds_exact_targets_without_leaking_to_other_pools"])
                .env(CHILD, "1")
                .env("ATHENA_TEST_PROFILE_KEY", " profile-one, profile-two ,")
                .env("GROQ_API_KEY", "groq-default")
                .env_remove("GROQ_API_KEYS")
                .env_remove("ATHENA_TEST_UNSET_PROFILE_KEY")
                .env_remove("OPENAI_API_KEY")
                .env_remove("OPENAI_API_KEYS")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "router child failed: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let (listener, url) = local_listener();
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink = captured.clone();
        let server = tokio::spawn(async move {
            for _ in 0..5 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let raw = read_request(&mut socket).await;
                sink.lock().unwrap().push(raw);
                write_response(
                    &mut socket, "200 OK",
                    "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n",
                    "text/event-stream",
                ).await;
            }
        });
        let target = |provider: &str, model: &str| ModelTarget {
            provider_id: provider.into(),
            model_id: model.into(),
            base_url: Some(url.clone()),
            wire_protocol: WireProtocol::OpenaiChatCompletions,
            ..ModelTarget::gpt_6_1_sol_default()
        };
        let profile = target("groq", "profile-model");
        let unset = target("groq", "unset-model");
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_compaction_interval(0)
            .with_max_attempts(1)
            .with_credential_env(&profile, "ATHENA_TEST_PROFILE_KEY")
            .with_credential_env(&unset, "ATHENA_TEST_UNSET_PROFILE_KEY");
        for candidate in [
            profile.clone(),
            profile.clone(),
            target("groq", "default-model"),
            target("openai", "profile-model"),
            unset.clone(),
        ] {
            let mut req = request(vec![text_turn("hi")]);
            req.target = candidate;
            let mut deltas = tokio::time::timeout(std::time::Duration::from_secs(5), router.stream(req))
                .await
                .unwrap()
                .unwrap();
            while let Some(delta) = deltas.next().await {
                delta.unwrap();
            }
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), server).await.unwrap().unwrap();
        let auth = captured
            .lock()
            .unwrap()
            .iter()
            .map(|raw| {
                raw.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("authorization").then(|| value.trim().to_owned())
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            auth,
            [
                // The bound comma-separated pool rotates.
                Some("Bearer profile-one".to_owned()),
                Some("Bearer profile-two".to_owned()),
                // Another model of the same provider keeps GROQ_API_KEY.
                Some("Bearer groq-default".to_owned()),
                // Another provider on the same endpoint never sees the profile key.
                None,
                // An unset override sends no key instead of the provider default.
                None,
            ]
        );
    }
    #[tokio::test]
    async fn budget_preflight_skips_unpriced_primary_before_io_and_uses_known_fallback() {
        let (blocked, blocked_url) = local_listener();
        let (allowed, allowed_url) = local_listener();
        let server = tokio::spawn(async move {
            let (mut socket, _) = allowed.accept().await.unwrap();
            let body = read_request(&mut socket).await;
            assert!(body.contains("gpt-6.1-sol"));
            write_response(
                &mut socket, "200 OK",
                "data: {\"choices\":[{\"delta\":{\"content\":\"priced fallback\"}}]}\n\ndata: [DONE]\n\n",
                "text/event-stream",
            ).await;
        });
        let mut req = request(vec![text_turn("recent")]);
        req.target.model_id = "gpt-6.2-sol".into();
        req.target.base_url = Some(blocked_url);
        req.target.wire_protocol = WireProtocol::OpenaiChatCompletions;
        let mut known = req.target.clone();
        known.model_id = "gpt-6.1-sol".into();
        known.base_url = Some(allowed_url);
        let checked = Arc::new(Mutex::new(Vec::new()));
        let captured = checked.clone();
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_compaction_interval(0)
            .with_fallback_chain(vec![known])
            .with_request_preflight(move |candidate| {
                captured
                    .lock()
                    .unwrap()
                    .push(candidate.target.model_id.clone());
                if crate::vault::TokenPricing::for_model(&candidate.target.model_id).is_none() {
                    return Err(AthenaError::Config("unknown pricing under USD cap".into()));
                }
                Ok(())
            });
        let mut deltas =
            tokio::time::timeout(std::time::Duration::from_secs(5), router.stream(req))
                .await
                .unwrap()
                .unwrap();
        let mut text = String::new();
        while let Some(delta) = deltas.next().await {
            if let StreamDelta::TextDelta { delta } = delta.unwrap() {
                text.push_str(&delta);
            }
        }
        assert_eq!(text, "priced fallback");
        server.await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), blocked.accept())
                .await
                .is_err()
        );
        let checked = checked.lock().unwrap();
        assert_eq!(checked.first().unwrap(), "gpt-6.2-sol");
        assert!(checked.iter().skip(1).all(|model| model == "gpt-6.1-sol"));
    }

    #[tokio::test]
    async fn budget_preflight_rejects_unpriced_fallbacks_and_compaction_without_io() {
        let (listener, url) = local_listener();
        let mut req = request(vec![text_turn("recent")]);
        req.target.model_id = "gpt-6.2".into();
        req.target.base_url = Some(url.clone());
        let mut fallback = req.target.clone();
        fallback.model_id = "gpt-6.2-sol".into();
        let checked = Arc::new(Mutex::new(Vec::new()));
        let captured = checked.clone();
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_fallback_chain(vec![fallback])
            .with_request_preflight(move |candidate| {
                captured
                    .lock()
                    .unwrap()
                    .push(candidate.target.model_id.clone());
                Err(AthenaError::Config("unknown pricing under USD cap".into()))
            });
        assert!(matches!(
            router.stream(req.clone()).await,
            Err(AthenaError::Config(_))
        ));
        assert_eq!(*checked.lock().unwrap(), vec!["gpt-6.2", "gpt-6.2-sol"]);
        assert!(router.compact(req.clone()).await.is_err());
        req.target.wire_protocol = WireProtocol::OpenaiChatCompletions;
        assert!(router.compact(req).await.is_err());
        assert_eq!(checked.lock().unwrap().len(), 4);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn budget_preflight_checks_phase_overrides_before_cli_dispatch() {
        let mut phase_target = ModelTarget::gpt_6_1_sol_default();
        phase_target.model_id = "gpt-6.2-sol".into();
        phase_target.wire_protocol = WireProtocol::CliBridge;
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_phase_override(TaskPhase::Plan, phase_target)
            .with_request_preflight(|candidate| {
                assert_eq!(candidate.target.model_id, "gpt-6.2-sol");
                assert_eq!(candidate.target.wire_protocol, WireProtocol::CliBridge);
                Err(AthenaError::Config("unknown pricing under USD cap".into()))
            });
        assert!(matches!(
            router.stream_for_phase(request(vec![]), TaskPhase::Plan).await,
            Err(AthenaError::Config(message)) if message == "unknown pricing under USD cap"
        ));
    }

    #[tokio::test]
    async fn budget_preflight_rechecks_before_provider_retries() {
        let (listener, url) = local_listener();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request(&mut socket).await;
            write_response(&mut socket, "503 Unavailable", "{}", "application/json").await;
            listener
        });
        let calls = Arc::new(Mutex::new(0));
        let captured = calls.clone();
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_compaction_interval(0)
            .with_request_preflight(move |_| {
                let mut calls = captured.lock().unwrap();
                *calls += 1;
                if *calls > 2 {
                    return Err(AthenaError::Config("USD cap changed before retry".into()));
                }
                Ok(())
            });
        let mut req = request(vec![]);
        req.target.base_url = Some(url);
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(5), router.stream(req)).await.unwrap(),
            Err(AthenaError::Config(message)) if message == "USD cap changed before retry"
        ));
        assert_eq!(*calls.lock().unwrap(), 3);
        let listener = server.await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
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

    #[test]
    fn native_boundary_projection_preserves_pinned_tool_transactions_transitively() {
        let call = |id: &str| ContentBlock::ToolUse {
            id: id.to_owned(),
            name: "read".into(),
            args: serde_json::json!({}),
        };
        let result = |id: &str| ContentBlock::ToolResult {
            tool_call_id: id.to_owned(),
            tool_name: "read".into(),
            content: "ok".into(),
            is_error: false,
            cache_control: None,
        };
        let mut bridge = turn("bridge", result("a"));
        bridge.blocks.push(call("b"));
        let mut req = request(vec![
            turn("call", call("a")),
            bridge,
            turn("result", result("b")),
        ]);
        let target = TargetKey::from_request(&req);
        let boundary = Boundary {
            originals: req.turns.clone(),
            replaced: HashSet::from(["call".to_owned()]),
            origin: target.clone(),
            summary: text_turn("summary"),
        };
        let mut unpinned = req.clone();
        project_boundaries(&mut unpinned, std::slice::from_ref(&boundary), &target);
        assert_eq!(
            unpinned.turns.as_slice(),
            std::slice::from_ref(&boundary.summary)
        );
        req.turns[2].pinned = true;
        project_boundaries(&mut req, &[boundary], &target);
        assert_eq!(
            req.turns.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            ["summary", "call", "bridge", "result"]
        );
    }

    #[tokio::test]
    async fn unconfigured_discovery_probe_does_not_send_the_custom_pool_key() {
        let (listener, base) = local_listener();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let raw = read_request(&mut socket).await.to_ascii_lowercase();
            assert!(!raw.contains("authorization:") && !raw.contains("catalog-secret"));
            write_response(&mut socket, "200 OK", r#"{"data":[]}"#, "application/json").await;
        });
        let vault = Arc::new(AuthVault::new());
        vault.register("custom", "catalog-secret");
        let router = MultiProtocolRouter::with_vault(vault);
        router.discover_models(Some(&base)).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn stateful_responses_requests_slice_to_the_post_anchor_delta() {
        let (listener, base) = local_listener();
        let server = tokio::spawn(async move {
            for (index, (previous, texts)) in [
                (Some("external"), vec!["first", "second"]),
                (Some("r1"), vec!["third"]),
                (None, vec!["first", "second", "third"]),
                (None, vec!["first", "fork"]),
            ]
            .into_iter()
            .enumerate()
            {
                let (mut socket, _) = listener.accept().await.unwrap();
                let raw = read_request(&mut socket).await;
                let body: serde_json::Value =
                    serde_json::from_str(raw.split_once("\r\n\r\n").unwrap().1).unwrap();
                assert_eq!(body["previous_response_id"].as_str(), previous);
                let input = body["input"].as_array().unwrap();
                assert_eq!(
                    input
                        .iter()
                        .map(|item| item["content"][0]["text"].as_str().unwrap())
                        .collect::<Vec<_>>(),
                    texts
                );
                let event = serde_json::json!({"type":"response.completed","response":{"id":format!("r{}", index + 1),"status":"completed","output":[]}});
                write_response(
                    &mut socket,
                    "200 OK",
                    &format!("data: {event}\n\n"),
                    "text/event-stream",
                )
                .await;
            }
        });
        let router =
            MultiProtocolRouter::with_vault(Arc::new(AuthVault::new())).with_max_attempts(1);
        let mut req = request(Vec::new());
        req.store = true;
        req.target.base_url = Some(base);
        for (anchor, ids) in [
            ("external", vec!["first", "second"]),
            ("r1", vec!["first", "second", "third"]),
            ("r2", vec!["first", "second", "third"]),
            ("r3", vec!["first", "fork"]),
        ] {
            req.previous_response_id = Some(anchor.to_owned());
            req.turns = ids.into_iter().map(text_turn).collect();
            let mut stream = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                router.stream(req.clone()),
            )
            .await
            .expect("stateful prepare must not lock its own session twice")
            .unwrap();
            while let Some(delta) = stream.next().await {
                delta.unwrap();
            }
        }
        server.await.unwrap();
    }

    #[test]
    fn screenshot_payloads_fit_the_provider_vision_budget() {
        let data = "A".repeat(1024 * 1024);
        for text in [
            format!("data:image/png;base64,{data}"),
            format!(r#"<attachment media_type="image/png" data="{data}"/>"#),
        ] {
            let turn = turn(
                "screen",
                ContentBlock::Text {
                    text,
                    cache_control: None,
                },
            );
            assert!((VISION_IMAGE_TOKENS..VISION_IMAGE_TOKENS * 2)
                .contains(&estimate_request_tokens(&request(vec![turn]))));
        }
    }

    #[test]
    fn router_session_eviction_honors_recent_access() {
        let mut cache = SessionCache::default();
        for id in 0..MAX_SESSION_ENTRIES {
            cache.entry(&id.to_string());
        }
        let first = cache.entry("0");
        cache.entry("new");
        assert_eq!(cache.map.len(), MAX_SESSION_ENTRIES);
        assert!(!cache.map.contains_key("1"));
        assert!(Arc::ptr_eq(&first, &cache.entry("0")));
    }

    #[tokio::test]
    async fn fallback_cascade_preserves_history_across_openai_to_anthropic() {
        let (primary, primary_url) = local_listener();
        let (fallback, fallback_url) = local_listener();
        let primary_server = tokio::spawn(async move {
            let (mut socket, _) = primary.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            assert!(request.starts_with("POST /v1/responses "));
            write_response(
                &mut socket,
                "503 Service Unavailable",
                "{}",
                "application/json",
            )
            .await;
        });
        let fallback_server = tokio::spawn(async move {
            let (mut socket, _) = fallback.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            assert!(request.starts_with("POST /v1/messages "));
            assert!(request.contains("intact prior turn"));
            let body = r#"data: {"type":"message_start","message":{"id":"m","usage":{"input_tokens":2}}}

data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"fallback"}}

data: {"type":"message_stop"}

"#;
            write_response(&mut socket, "200 OK", body, "text/event-stream").await;
        });

        let mut req = request(vec![text_turn("history")]);
        req.target.base_url = Some(primary_url);
        if let ContentBlock::Text { text, .. } = &mut req.turns[0].blocks[0] {
            *text = "intact prior turn".into();
        }
        let mut anthropic = ModelTarget::gpt_6_1_sol_default();
        anthropic.provider_id = "anthropic".into();
        anthropic.model_id = "claude-sonnet-4-5".into();
        anthropic.wire_protocol = WireProtocol::AnthropicMessages;
        anthropic.base_url = Some(fallback_url);
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_fallback_chain(vec![anthropic])
            .with_max_attempts(1);
        let mut stream = router.stream(req).await.unwrap();
        let mut output = String::new();
        while let Some(delta) = stream.next().await {
            if let StreamDelta::TextDelta { delta } = delta.unwrap() {
                output.push_str(&delta);
            }
        }
        assert_eq!(output, "fallback");
        primary_server.await.unwrap();
        fallback_server.await.unwrap();
    }

    #[tokio::test]
    async fn planner_override_routes_plan_to_selected_target() {
        let (listener, base_url) = local_listener();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            assert!(request.starts_with("POST /v1/messages "));
            assert!(request.contains("claude-opus-planner"));
            assert!(request.contains("plan history"));
            write_response(
                &mut socket,
                "200 OK",
                "data: {\"type\":\"message_stop\"}\n\n",
                "text/event-stream",
            )
            .await;
        });
        let mut planner = ModelTarget::gpt_6_1_sol_default();
        planner.provider_id = "anthropic".into();
        planner.model_id = "claude-opus-planner".into();
        planner.wire_protocol = WireProtocol::AnthropicMessages;
        planner.base_url = Some(base_url);
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_max_attempts(1)
            .with_phase_override(TaskPhase::Plan, planner);
        let mut req = request(vec![text_turn("plan history")]);
        req.target.base_url = Some("http://127.0.0.1:1/v1".into());
        let mut stream = router.stream_for_phase(req, TaskPhase::Plan).await.unwrap();
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn early_pressure_compaction_runs_below_sixty_turns() {
        let (listener, base_url) = local_listener();
        let server = tokio::spawn(async move {
            for expected in ["/v1/responses/compact", "/v1/responses "] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_request(&mut socket).await;
                assert!(request.starts_with(&format!("POST {expected}")));
                if expected.ends_with("compact") {
                    write_response(
                        &mut socket,
                        "200 OK",
                        r#"{"output":[{"type":"reasoning","encrypted_content":"sealed-prefix","summary":[]}],"usage":{"input_tokens":300,"output_tokens":20}}"#,
                        "application/json",
                    )
                    .await;
                } else {
                    assert!(request.contains("sealed-prefix"));
                    let body = r#"data: {"type":"response.completed","response":{"id":"r","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}

"#;
                    write_response(&mut socket, "200 OK", body, "text/event-stream").await;
                }
            }
        });
        let mut req = request(
            (0..5)
                .map(|i| {
                    turn(
                        &format!("turn-{i}"),
                        ContentBlock::Text {
                            text: "large history log line ".repeat(30),
                            cache_control: None,
                        },
                    )
                })
                .collect(),
        );
        req.target.base_url = Some(base_url);
        req.target.max_context_tokens = 512;
        req.target.max_output_tokens = 16;
        let router =
            MultiProtocolRouter::with_vault(Arc::new(AuthVault::new())).with_max_attempts(1);
        let mut stream = router.stream(req).await.unwrap();
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
        server.await.unwrap();
    }

    async fn serve_compat_pressure_compaction(listener: TcpListener) {
        for compacting in [true, false] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            assert!(request.starts_with("POST /v1/chat/completions "));
            if compacting {
                assert!(request.contains("Summarize this conversation"));
                for index in 0..4 {
                    assert!(request.contains(&format!("large-history-{index}")));
                }
            } else {
                assert!(request.contains("portable-short-summary"));
                assert!(request.contains("large-history-4"));
                assert!(!request.contains("large-history-0"));
                assert!(!request.contains("Summarize this conversation"));
            }
            let text = if compacting {
                "portable-short-summary"
            } else {
                "done"
            };
            let body = format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{text}\"}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n"
            );
            write_response(&mut socket, "200 OK", &body, "text/event-stream").await;
        }
    }

    fn large_history_request() -> ModelInvocationRequest {
        request(
            (0..5)
                .map(|index| {
                    turn(
                        &format!("history-{index}"),
                        ContentBlock::Text {
                            text: format!("large-history-{index} ").repeat(100),
                            cache_control: None,
                        },
                    )
                })
                .collect(),
        )
    }

    #[tokio::test]
    async fn custom_small_window_compacts_five_large_turns_before_generation() {
        let (listener, base_url) = local_listener();
        let server = tokio::spawn(serve_compat_pressure_compaction(listener));
        let mut req = large_history_request();
        req.target.provider_id = "local".into();
        req.target.wire_protocol = WireProtocol::OpenaiChatCompletions;
        req.target.base_url = Some(base_url);
        req.target.max_context_tokens = 1_024;
        req.target.max_output_tokens = 32;
        let router =
            MultiProtocolRouter::with_vault(Arc::new(AuthVault::new())).with_max_attempts(1);
        let mut stream = router.stream(req).await.unwrap();
        let mut output = String::new();
        while let Some(delta) = stream.next().await {
            if let StreamDelta::TextDelta { delta } = delta.unwrap() {
                output.push_str(&delta);
            }
        }
        assert_eq!(output, "done");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fallback_rechecks_pressure_against_smaller_target_window() {
        let (primary, primary_url) = local_listener();
        let (fallback, fallback_url) = local_listener();
        let primary_server = tokio::spawn(async move {
            let (mut socket, _) = primary.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            assert!(request.starts_with("POST /v1/responses "));
            assert!(request.contains("large-history-0"));
            write_response(&mut socket, "503 Unavailable", "{}", "application/json").await;
        });
        let fallback_server = tokio::spawn(serve_compat_pressure_compaction(fallback));
        let mut req = large_history_request();
        req.target.base_url = Some(primary_url);
        let mut target = req.target.clone();
        target.provider_id = "local".into();
        target.wire_protocol = WireProtocol::OpenaiChatCompletions;
        target.base_url = Some(fallback_url);
        target.max_context_tokens = 1_024;
        target.max_output_tokens = 32;
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_fallback_chain(vec![target])
            .with_max_attempts(1);
        let mut stream = router.stream(req).await.unwrap();
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
        primary_server.await.unwrap();
        fallback_server.await.unwrap();
    }

    #[tokio::test]
    async fn public_compaction_does_not_return_opaque_state_from_another_provider() {
        let (primary, primary_url) = local_listener();
        let (fallback, fallback_url) = local_listener();
        let server = tokio::spawn(async move {
            let (mut socket, _) = primary.accept().await.unwrap();
            assert!(read_request(&mut socket)
                .await
                .starts_with("POST /v1/responses/compact "));
            write_response(
                &mut socket,
                "429 Too Many Requests",
                "{}",
                "application/json",
            )
            .await;
        });
        let mut req = request(vec![text_turn("keep archival history")]);
        req.target.base_url = Some(primary_url);
        let mut target = req.target.clone();
        target.provider_id = "anthropic".into();
        target.wire_protocol = WireProtocol::AnthropicMessages;
        target.base_url = Some(fallback_url);
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_fallback_chain(vec![target])
            .with_max_attempts(1);
        assert!(router.compact(req).await.is_err());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(75), fallback.accept())
                .await
                .is_err()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn oversized_immutable_prefix_uses_larger_fallback_without_dropping_content() {
        let (primary, primary_url) = local_listener();
        let (fallback, fallback_url) = local_listener();
        let server = tokio::spawn(async move {
            let (mut socket, _) = fallback.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            assert!(request.contains("critical-prefix"));
            assert!(request.contains("pinned architecture"));
            write_response(&mut socket, "200 OK", "data: {\"type\":\"response.completed\",\"response\":{\"output\":[],\"status\":\"completed\"}}\n\n", "text/event-stream").await;
        });
        let mut pinned = text_turn("pinned architecture");
        pinned.pinned = true;
        let mut req = request(vec![pinned]);
        req.target.base_url = Some(primary_url);
        req.target.max_context_tokens = 64;
        req.static_system_blocks.push(ContentBlock::Text {
            text: "critical-prefix ".repeat(1_000),
            cache_control: None,
        });
        let mut larger = req.target.clone();
        larger.base_url = Some(fallback_url);
        larger.max_context_tokens = 32_000;
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_fallback_chain(vec![larger])
            .with_max_attempts(1);
        let mut stream = router.stream(req).await.unwrap();
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(75), primary.accept())
                .await
                .is_err()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn automatic_compaction_exhaustion_cascades_without_losing_originals() {
        let (primary, primary_url) = local_listener();
        let (fallback, fallback_url) = local_listener();
        let primary_server = tokio::spawn(async move {
            let (mut socket, _) = primary.accept().await.unwrap();
            assert!(read_request(&mut socket)
                .await
                .starts_with("POST /v1/responses/compact "));
            write_response(
                &mut socket,
                "429 Too Many Requests",
                "{}",
                "application/json",
            )
            .await;
        });
        let fallback_server = tokio::spawn(async move {
            let (mut socket, _) = fallback.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            assert!(request.starts_with("POST /v1/messages "));
            for index in 0..5 {
                assert!(request.contains(&format!("large-history-{index}")));
            }
            write_response(
                &mut socket,
                "200 OK",
                "data: {\"type\":\"message_stop\"}\n\n",
                "text/event-stream",
            )
            .await;
        });
        let mut req = large_history_request();
        req.target.base_url = Some(primary_url);
        req.target.max_context_tokens = 1_024;
        let mut target = req.target.clone();
        target.provider_id = "anthropic".into();
        target.wire_protocol = WireProtocol::AnthropicMessages;
        target.base_url = Some(fallback_url);
        target.max_context_tokens = 32_000;
        let router = MultiProtocolRouter::with_vault(Arc::new(AuthVault::new()))
            .with_fallback_chain(vec![target])
            .with_max_attempts(1);
        let mut stream = router.stream(req).await.unwrap();
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
        primary_server.await.unwrap();
        fallback_server.await.unwrap();
    }
}
