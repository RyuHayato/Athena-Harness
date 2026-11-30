//! Immutable shared contract types and object-safe async traits for Athena Harness.
//!
//! All sibling crates (`athena-providers`, `athena-context`, `athena-tools`,
//! `athena-runtime`, `athena-protocols`, `athena-cli`) depend ONLY on this
//! contract crate so parallel engineering agents can compile and test
//! concurrently without cross-crate compilation breakage.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub type DeltaStream = BoxStream<'static, Result<StreamDelta, AthenaError>>;
pub type EventStream = BoxStream<'static, Result<HarnessEvent, AthenaError>>;

#[derive(Debug, Error)]
pub enum AthenaError {
    #[error("provider error ({provider}): {message}")]
    Provider {
        provider: String,
        status: Option<u16>,
        retry_after_secs: Option<u64>,
        message: String,
    },
    #[error("rate limited ({provider}), retry after {retry_after_secs:?}s")]
    RateLimited {
        provider: String,
        retry_after_secs: Option<u64>,
    },
    #[error("authentication error ({provider}): {message}")]
    Auth { provider: String, message: String },
    #[error("stale file hash mismatch in {path} at line {line}: expected `{expected}`, actual `{actual}`")]
    StaleEditHash {
        path: String,
        line: usize,
        expected: String,
        actual: String,
        neighborhood: String,
    },
    #[error("tool error ({tool}): {message}")]
    Tool { tool: String, message: String },
    #[error("verification gate blocked completion: {reason}")]
    VerificationBlocked {
        reason: String,
        tampered_files: Vec<String>,
    },
    #[error("storage error: {0}")]
    Storage(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("cancelled")]
    Cancelled,
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WireProtocol {
    OpenaiResponses,
    AnthropicMessages,
    OpenaiChatCompletions,
    CliBridge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

impl ReasoningEffort {
    pub fn as_api_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
            Self::Max => "max",
        }
    }

    pub fn bump(self) -> Self {
        match self {
            Self::Low => Self::Medium,
            Self::Medium => Self::High,
            Self::High => Self::Xhigh,
            Self::Xhigh | Self::Max => Self::Max,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ServiceTier {
    Flex,
    Standard,
    Fast,
    Ultrafast,
}

impl ServiceTier {
    pub fn as_api_str(self) -> &'static str {
        match self {
            Self::Flex => "flex",
            Self::Standard => "standard",
            Self::Fast => "fast",
            Self::Ultrafast => "ultrafast",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EditStrategy {
    ApplyPatch,
    StrReplace,
    Hashline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskPhase {
    Index,
    Plan,
    Implement,
    InteractiveEdit,
    Verify,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheControl {
    Ephemeral5m,
    Ephemeral1h,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelTarget {
    pub provider_id: String,
    pub model_id: String,
    pub base_url: Option<String>,
    pub wire_protocol: WireProtocol,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub service_tier: Option<ServiceTier>,
    pub preferred_edit_strategy: EditStrategy,
    pub max_context_tokens: usize,
    pub max_output_tokens: usize,
    pub supports_deferred_tools: bool,
    pub supports_model_context_api: bool,
    #[serde(default)]
    pub custom_headers: BTreeMap<String, String>,
}

impl ModelTarget {
    /// Default primary workhorse profile for OpenAI `gpt-6.1-sol` over `/v1/responses`.
    pub fn gpt_6_1_sol_default() -> Self {
        Self {
            provider_id: "openai".to_string(),
            model_id: "gpt-6.1-sol".to_string(),
            base_url: None,
            wire_protocol: WireProtocol::OpenaiResponses,
            reasoning_effort: Some(ReasoningEffort::High),
            service_tier: Some(ServiceTier::Standard),
            preferred_edit_strategy: EditStrategy::ApplyPatch,
            max_context_tokens: 1_050_000,
            max_output_tokens: 128_000,
            supports_deferred_tools: false,
            supports_model_context_api: true,
            custom_headers: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    Text {
        text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        cache_control: Option<CacheControl>,
    },
    Thinking {
        text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        signature: Option<String>,
    },
    EncryptedReasoning {
        encrypted_content: String,
    },
    Compaction {
        payload: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        signature: Option<String>,
    },
    ToolUse {
        id: String,
        name: String,
        args: Value,
    },
    ToolResult {
        tool_call_id: String,
        tool_name: String,
        content: String,
        is_error: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        cache_control: Option<CacheControl>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TurnRole {
    System,
    Developer,
    User,
    Assistant,
    Tool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConversationTurn {
    pub id: String,
    pub parent_id: Option<String>,
    pub role: TurnRole,
    pub blocks: Vec<ContentBlock>,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub pinned: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub folded_into_turn_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolSchema {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    #[serde(default)]
    pub defer_loading: bool,
    #[serde(default)]
    pub read_only: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelInvocationRequest {
    pub session_id: String,
    pub target: ModelTarget,
    pub static_system_blocks: Vec<ContentBlock>,
    pub tools: Vec<ToolSchema>,
    pub turns: Vec<ConversationTurn>,
    pub previous_response_id: Option<String>,
    pub store: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamDelta {
    TextDelta {
        delta: String,
    },
    ThinkingDelta {
        delta: String,
        signature: Option<String>,
    },
    EncryptedReasoning {
        encrypted_content: String,
    },
    ToolCall {
        id: String,
        name: String,
        args: Value,
    },
    Usage {
        input_tokens: u64,
        output_tokens: u64,
        cached_input_tokens: u64,
        cost_usd: f64,
    },
    ResponseMeta {
        response_id: Option<String>,
        stop_reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompactionResult {
    pub compacted_block: ContentBlock,
    pub replaced_turn_ids: Vec<String>,
    pub tokens_saved: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxMode {
    Restricted,
    Bypass,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRequest {
    pub id: String,
    pub session_id: String,
    pub tool_name: String,
    pub summary: String,
    pub command_or_path: String,
    pub prefix_rule_candidate: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ApprovalDecision {
    AllowOnce,
    AllowPrefix { prefix: String },
    Deny { feedback: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolOutput {
    pub output: String,
    pub is_error: bool,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HarnessEvent {
    SessionStarted {
        session_id: String,
        cwd: PathBuf,
        timestamp: DateTime<Utc>,
    },
    TurnAppended {
        session_id: String,
        turn: ConversationTurn,
        timestamp: DateTime<Utc>,
    },
    StreamDelta {
        session_id: String,
        delta: StreamDelta,
        timestamp: DateTime<Utc>,
    },
    ToolStarted {
        session_id: String,
        call_id: String,
        tool_name: String,
        timestamp: DateTime<Utc>,
    },
    ToolCompleted {
        session_id: String,
        call_id: String,
        tool_name: String,
        is_error: bool,
        duration_ms: u64,
        timestamp: DateTime<Utc>,
    },
    ApprovalQueued {
        request: ApprovalRequest,
        timestamp: DateTime<Utc>,
    },
    ApprovalResolved {
        request_id: String,
        decision: ApprovalDecision,
        timestamp: DateTime<Utc>,
    },
    CheckpointCreated {
        session_id: String,
        shadow_commit_sha: String,
        turn_id: String,
        timestamp: DateTime<Utc>,
    },
    VerificationFailed {
        session_id: String,
        reason: String,
        tampered_files: Vec<String>,
        timestamp: DateTime<Utc>,
    },
    Notice {
        session_id: String,
        message: String,
        timestamp: DateTime<Utc>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSummary {
    pub session_id: String,
    pub cwd: PathBuf,
    pub title: String,
    pub updated_at: DateTime<Utc>,
    pub turn_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredModel {
    pub provider_id: String,
    pub model_id: String,
    pub wire_protocol: WireProtocol,
    pub context_window: Option<usize>,
    pub supports_tools: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrajectoryFormat {
    AtroposJsonl,
    OpenhandsJsonl,
    Markdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSpec {
    pub slug: String,
    pub prompt: String,
    pub phase: TaskPhase,
    pub target: Option<ModelTarget>,
    pub isolate_worktree: bool,
    pub read_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentResult {
    pub slug: String,
    pub session_id: String,
    pub worktree_path: Option<PathBuf>,
    pub branch: Option<String>,
    pub final_response: String,
    pub diff_summary: String,
    pub succeeded: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticEntry {
    pub file: String,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub severity: String,
    pub code: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheTelemetrySnapshot {
    pub session_id: String,
    pub total_input_tokens: u64,
    pub total_cached_tokens: u64,
    pub total_output_tokens: u64,
    pub total_cost_usd: f64,
    pub estimated_savings_usd: f64,
    pub prefix_invalidations: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryCategory {
    ArchitectureFact,
    UserPreference,
    BugPostmortem,
    CommandRecipe,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryEntry {
    pub id: String,
    pub workspace: Option<PathBuf>,
    pub category: MemoryCategory,
    pub key: String,
    pub content: String,
    pub confidence: f32,
    pub provenance_session_id: Option<String>,
    pub updated_at: DateTime<Utc>,
    pub superseded_by: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryQuery {
    pub query: String,
    pub workspace: Option<PathBuf>,
    pub category: Option<MemoryCategory>,
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EvalAssertion {
    ExitCodeZero { command: String },
    FileContains { path: String, needle: String },
    FileExists { path: String },
    ResponseContains { needle: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvalTaskSpec {
    pub id: String,
    pub prompt: String,
    #[serde(default)]
    pub seed_files: BTreeMap<String, String>,
    pub target: Option<ModelTarget>,
    #[serde(default)]
    pub assertions: Vec<EvalAssertion>,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalCaseReport {
    pub task_id: String,
    pub trials: usize,
    pub successes: usize,
    pub pass_at_1: f64,
    pub pass_at_k: f64,
    pub pass_hat_k: f64,
    pub avg_duration_ms: u64,
    #[serde(default)]
    pub failure_reasons: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalSuiteReport {
    pub k: usize,
    pub cases: Vec<EvalCaseReport>,
    pub mean_pass_at_1: f64,
    pub mean_pass_at_k: f64,
    pub mean_pass_hat_k: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillSummary {
    pub name: String,
    pub description: String,
    pub skill_md_path: PathBuf,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CustomizationBundle {
    pub merged_rules_markdown: String,
    pub discovered_skills: Vec<SkillSummary>,
    pub mcp_servers: BTreeMap<String, McpServerSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum McpServerSpec {
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
    },
    StreamableHttp {
        #[serde(alias = "serverUrl")]
        url: String,
    },
}

/// Antigravity `hooks.json` camelCase common payload fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookInputCommon {
    pub conversation_id: String,
    pub workspace_paths: Vec<String>,
    pub transcript_path: String,
    pub artifact_directory_path: String,
    pub model_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_user_input: Option<String>,
    pub hook_event_name: String,
    pub cwd: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreToolHookOutcome {
    pub decision: String, // "allow" | "deny" | "ask" | "force_ask"
    pub reason: Option<String>,
    pub overwrite: Option<BTreeMap<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopHookOutcome {
    pub decision: String, // "continue" | "stop"
    pub reason: Option<String>,
}

/// Cooperative, cloneable cancellation token using only `std` primitives so
/// `athena-contract` stays dependency-minimal across all workspace crates.
#[derive(Clone, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
    wakers: Arc<Mutex<Vec<Waker>>>,
}

impl std::fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancellationToken")
            .field("is_cancelled", &self.is_cancelled())
            .finish()
    }
}

impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            let wakers = {
                let mut guard = self
                    .wakers
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                std::mem::take(&mut *guard)
            };
            for waker in wakers {
                waker.wake();
            }
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub fn cancelled(&self) -> CancelledFuture<'_> {
        CancelledFuture { token: self }
    }
}

pub struct CancelledFuture<'a> {
    token: &'a CancellationToken,
}

impl Future for CancelledFuture<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.token.is_cancelled() {
            return Poll::Ready(());
        }
        let mut guard = self
            .token
            .wakers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.token.is_cancelled() {
            return Poll::Ready(());
        }
        guard.push(cx.waker().clone());
        Poll::Pending
    }
}

/// Unattended or interactive permission policy for a session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalPolicy {
    /// Emit `ApprovalQueued` and wait for `resolve_approval`.
    #[default]
    Interactive,
    /// Auto-approve queued tool and verifier requests (isolated sandboxes / `--yolo`).
    AutoAllow,
    /// Deny queued requests immediately instead of blocking unattended callers.
    DenyAll,
}

/// Extensible session creation configuration preserving `create_session(cwd, target)`.
#[derive(Clone)]
pub struct SessionConfig {
    pub cwd: PathBuf,
    pub target: ModelTarget,
    pub sandbox_mode: SandboxMode,
    pub approval_policy: ApprovalPolicy,
    pub verification_enabled: bool,
    pub read_only: bool,
    pub worktree_path: Option<PathBuf>,
    pub max_steps: Option<usize>,
    pub extra_tools: Vec<Arc<dyn Tool>>,
}

impl SessionConfig {
    pub fn new(cwd: PathBuf, target: ModelTarget) -> Self {
        Self {
            cwd,
            target,
            sandbox_mode: SandboxMode::Restricted,
            approval_policy: ApprovalPolicy::Interactive,
            verification_enabled: true,
            read_only: false,
            worktree_path: None,
            max_steps: None,
            extra_tools: Vec::new(),
        }
    }

    pub fn headless_eval(cwd: PathBuf, target: ModelTarget) -> Self {
        Self {
            sandbox_mode: SandboxMode::Restricted,
            approval_policy: ApprovalPolicy::AutoAllow,
            verification_enabled: false,
            ..Self::new(cwd, target)
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptHookOutcome {
    #[serde(default)]
    pub block: bool,
    pub reason: Option<String>,
    #[serde(default)]
    pub additional_context: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvalSuiteOptions {
    pub k: usize,
    /// Total trials `n >= k` per task; defaults to `k` when `None`.
    #[serde(default)]
    pub trials: Option<usize>,
    pub max_concurrency: usize,
    #[serde(default = "default_eval_approval_policy")]
    pub approval_policy: ApprovalPolicy,
}

fn default_eval_approval_policy() -> ApprovalPolicy {
    ApprovalPolicy::AutoAllow
}

impl Default for EvalSuiteOptions {
    fn default() -> Self {
        Self {
            k: 1,
            trials: None,
            max_concurrency: 4,
            approval_policy: ApprovalPolicy::AutoAllow,
        }
    }
}

#[async_trait]
pub trait ProviderAdapter: Send + Sync {
    fn wire_protocol(&self) -> WireProtocol;
    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError>;
    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError>;
    async fn discover_models(
        &self,
        _base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        Ok(Vec::new())
    }
}

#[async_trait]
pub trait ApprovalGate: Send + Sync {
    async fn request_approval(&self, req: ApprovalRequest) -> Result<ApprovalDecision, AthenaError>;
}

#[derive(Clone)]
pub struct ToolExecutionContext {
    pub session_id: String,
    pub cwd: PathBuf,
    pub worktree_path: Option<PathBuf>,
    pub sandbox_mode: SandboxMode,
    pub edit_strategy: EditStrategy,
    pub approval_gate: Arc<dyn ApprovalGate>,
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn schema(&self) -> ToolSchema;
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError>;
}

pub trait ContextEngine: Send + Sync {
    fn select_gear(
        &self,
        base_target: &ModelTarget,
        phase: TaskPhase,
        token_pressure: f32,
        retry_count: u32,
    ) -> ModelTarget;

    #[allow(clippy::too_many_arguments)]
    fn assemble_request(
        &self,
        session_id: &str,
        target: &ModelTarget,
        system_instructions: &str,
        repo_map: &str,
        tools: Vec<ToolSchema>,
        turns: Vec<ConversationTurn>,
        previous_response_id: Option<String>,
    ) -> ModelInvocationRequest;

    fn model_context_tools(&self) -> Vec<Arc<dyn Tool>>;

    fn estimate_token_pressure(
        &self,
        turns: &[ConversationTurn],
        max_context_tokens: usize,
    ) -> f32 {
        if max_context_tokens == 0 {
            return 0.0;
        }
        let approx_chars: usize = turns
            .iter()
            .flat_map(|t| &t.blocks)
            .map(|b| match b {
                ContentBlock::Text { text, .. } | ContentBlock::Thinking { text, .. } => text.len(),
                ContentBlock::EncryptedReasoning { encrypted_content } => {
                    encrypted_content.len() / 2
                }
                ContentBlock::Compaction { payload, .. } => payload.len(),
                ContentBlock::ToolUse { name, args, .. } => name.len() + args.to_string().len(),
                ContentBlock::ToolResult { content, .. } => content.len(),
            })
            .sum();
        ((approx_chars / 4) as f32 / max_context_tokens as f32).clamp(0.0, 1.0)
    }

    fn record_usage(
        &self,
        _session_id: &str,
        _input_tokens: u64,
        _cached_tokens: u64,
        _output_tokens: u64,
        _cost_usd: f64,
    ) {
    }

    fn cache_telemetry(&self, _session_id: &str) -> Option<CacheTelemetrySnapshot> {
        None
    }

    fn check_budget(&self, _session_id: &str) -> Result<(), AthenaError> {
        Ok(())
    }

    fn compaction_due(&self, _session_id: &str) -> bool {
        false
    }

    fn apply_compaction(
        &self,
        _session_id: &str,
        _result: CompactionResult,
    ) -> Result<Option<ConversationTurn>, AthenaError> {
        Ok(None)
    }
}

#[async_trait]
pub trait ToolsetProvider: Send + Sync {
    fn tools_for_strategy(&self, strategy: EditStrategy) -> Vec<Arc<dyn Tool>>;
    async fn snapshot_workspace(&self, cwd: &Path, label: &str) -> Result<String, AthenaError>;
    async fn restore_snapshot(&self, cwd: &Path, sha: &str) -> Result<(), AthenaError>;
    async fn generate_repo_map(&self, root: &Path) -> Result<String, AthenaError>;
    async fn collect_diagnostics(
        &self,
        _cwd: &Path,
        _changed_paths: &[PathBuf],
    ) -> Result<Vec<DiagnosticEntry>, AthenaError> {
        Ok(Vec::new())
    }
}

#[async_trait]
pub trait LifecycleHookBridge: Send + Sync {
    async fn on_session_start(&self, common: &HookInputCommon) -> Result<Vec<String>, AthenaError>;
    async fn on_pre_tool_use(
        &self,
        common: &HookInputCommon,
        call_id: &str,
        tool_name: &str,
        args: &Value,
        step_idx: usize,
    ) -> Result<PreToolHookOutcome, AthenaError>;
    async fn on_post_tool_use(
        &self,
        common: &HookInputCommon,
        call_id: &str,
        tool_name: &str,
        args: &Value,
        step_idx: usize,
        error: Option<&str>,
    ) -> Result<(), AthenaError>;
    async fn on_stop(
        &self,
        common: &HookInputCommon,
        execution_num: usize,
        termination_reason: &str,
        continuation_active: bool,
        fully_idle: bool,
    ) -> Result<StopHookOutcome, AthenaError>;
    async fn on_user_prompt_submit(
        &self,
        _common: &HookInputCommon,
        _prompt: &str,
    ) -> Result<PromptHookOutcome, AthenaError> {
        Ok(PromptHookOutcome::default())
    }
    async fn on_pre_invocation(
        &self,
        _common: &HookInputCommon,
        _invocation: Value,
        _step_idx: usize,
    ) -> Result<Vec<String>, AthenaError> {
        Ok(Vec::new())
    }
    async fn on_post_invocation(
        &self,
        _common: &HookInputCommon,
        _invocation: Value,
        _step_idx: usize,
    ) -> Result<(), AthenaError> {
        Ok(())
    }
}

#[async_trait]
pub trait CustomizationProvider: Send + Sync {
    async fn load_customizations(&self, cwd: &Path) -> Result<CustomizationBundle, AthenaError>;
    fn skill_tools(&self, bundle: &CustomizationBundle) -> Vec<Arc<dyn Tool>>;
    async fn discover_mcp_tools(
        &self,
        _bundle: &CustomizationBundle,
        _cwd: &Path,
    ) -> Result<Vec<Arc<dyn Tool>>, AthenaError> {
        Ok(Vec::new())
    }
}

#[async_trait]
pub trait HarnessSession: Send + Sync {
    fn session_id(&self) -> &str;
    fn current_target(&self) -> ModelTarget;
    async fn submit_prompt(
        &self,
        prompt: String,
        phase: TaskPhase,
    ) -> Result<EventStream, AthenaError>;
    async fn undo_last_turn(&self) -> Result<String, AthenaError>;
    async fn fork_session(&self, from_turn_id: &str) -> Result<String, AthenaError>;
    async fn resolve_approval(
        &self,
        request_id: &str,
        decision: ApprovalDecision,
    ) -> Result<(), AthenaError>;
    async fn switch_model(&self, target: ModelTarget) -> Result<(), AthenaError>;
    async fn cancel(&self) -> Result<(), AthenaError> {
        Ok(())
    }
}

#[async_trait]
pub trait MemoryEngine: Send + Sync {
    async fn remember(&self, entry: MemoryEntry) -> Result<String, AthenaError>;
    async fn recall(&self, query: &MemoryQuery) -> Result<Vec<MemoryEntry>, AthenaError>;
    async fn forget(&self, id: &str) -> Result<bool, AthenaError>;
    async fn render_prompt_digest(
        &self,
        cwd: &Path,
        max_bytes: usize,
    ) -> Result<String, AthenaError>;
    fn memory_tools(&self) -> Vec<Arc<dyn Tool>>;
    async fn import_markdown(&self, _cwd: &Path) -> Result<(), AthenaError> {
        Ok(())
    }
    async fn export_markdown(&self, _cwd: &Path) -> Result<(), AthenaError> {
        Ok(())
    }
    async fn curate_from_turns(
        &self,
        _workspace: Option<&Path>,
        _session_id: &str,
        _turns: &[ConversationTurn],
    ) -> Result<Vec<String>, AthenaError> {
        Ok(Vec::new())
    }
}

#[async_trait]
pub trait EvalEngine: Send + Sync {
    async fn run_suite(
        &self,
        kernel: Arc<dyn HarnessKernel>,
        tasks: Vec<EvalTaskSpec>,
        k: usize,
        max_concurrency: usize,
    ) -> Result<EvalSuiteReport, AthenaError>;
    async fn run_suite_with_options(
        &self,
        kernel: Arc<dyn HarnessKernel>,
        tasks: Vec<EvalTaskSpec>,
        options: EvalSuiteOptions,
    ) -> Result<EvalSuiteReport, AthenaError> {
        self.run_suite(kernel, tasks, options.k, options.max_concurrency)
            .await
    }
}

#[async_trait]
pub trait HarnessKernel: Send + Sync {
    async fn create_session(
        &self,
        cwd: PathBuf,
        target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError>;
    async fn create_session_with_config(
        &self,
        config: SessionConfig,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        self.create_session(config.cwd, config.target).await
    }
    async fn resume_session(
        &self,
        session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError>;
    async fn search_sessions(&self, query: &str) -> Result<Vec<SessionSummary>, AthenaError>;
    async fn run_swarm(
        &self,
        _cwd: PathBuf,
        _specs: Vec<SubagentSpec>,
        _max_concurrency: usize,
    ) -> Result<Vec<SubagentResult>, AthenaError> {
        Err(AthenaError::Tool {
            tool: "swarm".into(),
            message: "swarm coordinator not configured".into(),
        })
    }
    async fn export_trajectory(
        &self,
        _session_id: &str,
        _format: TrajectoryFormat,
    ) -> Result<String, AthenaError> {
        Err(AthenaError::Storage(
            "trajectory export not configured".into(),
        ))
    }
    /// User-facing exports must not fall back to the raw audit trail.
    async fn export_trajectory_redacted(
        &self,
        _session_id: &str,
        _format: TrajectoryFormat,
    ) -> Result<String, AthenaError> {
        Err(AthenaError::Storage("redacted trajectory export not configured".into()))
    }
    async fn discover_models(
        &self,
        _base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        Ok(Vec::new())
    }
    fn memory_engine(&self) -> Option<Arc<dyn MemoryEngine>> {
        None
    }
    async fn run_eval_suite(
        &self,
        _tasks: Vec<EvalTaskSpec>,
        _k: usize,
        _max_concurrency: usize,
    ) -> Result<EvalSuiteReport, AthenaError> {
        Err(AthenaError::Tool {
            tool: "eval".into(),
            message: "eval engine not configured".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_gpt61_sol_target_is_responses_api() {
        let target = ModelTarget::gpt_6_1_sol_default();
        assert_eq!(target.model_id, "gpt-6.1-sol");
        assert_eq!(target.wire_protocol, WireProtocol::OpenaiResponses);
        assert_eq!(target.reasoning_effort, Some(ReasoningEffort::High));
        assert_eq!(target.preferred_edit_strategy, EditStrategy::ApplyPatch);
    }

    #[test]
    fn cancellation_token_wakes_and_completes() {
        let token = CancellationToken::new();
        assert!(!token.is_cancelled());
        token.cancel();
        assert!(token.is_cancelled());
        futures::executor::block_on(token.cancelled());
    }
}
