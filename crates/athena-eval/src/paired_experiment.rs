//! Matched tool-exposure experiments over the ordinary eval kernel injection.
//!
//! The two injected kernels must be composed from the same provider, context,
//! hooks and tool implementations; vary only their initially exposed schemas.
//! This module supplies identical session configuration, seeds, graders and
//! budgets, and rejects mismatched returned model targets. It has no provider
//! dependency and never opens a live connection itself.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use athena_contract::{
    ApprovalPolicy, AthenaError, EvalAssertion, EvalTaskSpec, HarnessEvent, HarnessKernel,
    HarnessSession, ModelTarget, SandboxMode, SessionConfig, SessionSummary, TurnRole,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::extended_grader::{describe_extended_assertion, ExtendedAssertion, ExtendedTaskSpec};
use crate::runner::run_single_trial_recorded;
use crate::sandbox::seed_manifest_digest;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExposure {
    Minimal,
    Full,
}

/// Evidence labels are mandatory: offline wiring is not model-quality evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExperimentEvidence {
    OfflineWiring,
    LiveModelTrial,
}

/// A byte count is meaningful only at a named serialization boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestBoundary {
    /// Exact JSON body sent by a provider transport, including local loopback.
    ProviderTransportJson,
    /// A test double's JSON, never substituted for a provider request.
    OfflineMockJson,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapturedRequest {
    pub boundary: RequestBoundary,
    pub bytes: usize,
    pub sha256: String,
}

/// Feed this ledger the actual serialized body at the transport/mock boundary.
/// Only lengths and hashes are retained, not credentials, prompts or raw bodies.
/// Records are keyed by the root session ID; nested sessions are not included.
#[derive(Default)]
pub struct RequestCapture {
    requests: Mutex<BTreeMap<String, Vec<CapturedRequest>>>,
}

impl RequestCapture {
    pub fn record(&self, session_id: &str, body: &[u8], boundary: RequestBoundary) {
        self.requests
            .lock()
            .expect("request capture poisoned")
            .entry(session_id.to_string())
            .or_default()
            .push(CapturedRequest {
                boundary,
                bytes: body.len(),
                sha256: hex::encode(Sha256::digest(body)),
            });
    }

    pub fn requests_for(&self, session_id: &str) -> Option<Vec<CapturedRequest>> {
        self.requests
            .lock()
            .expect("request capture poisoned")
            .get(session_id)
            .cloned()
    }
}

/// No arm-specific model, permission or budget fields exist. Those settings
/// are supplied once by the shared tasks and options, then applied to both.
pub struct ExperimentArm {
    pub kernel: Arc<dyn HarnessKernel>,
    pub request_capture: Option<Arc<RequestCapture>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairedExperimentOptions {
    pub trials: usize,
    pub max_steps: usize,
    pub evidence: ExperimentEvidence,
}

impl Default for PairedExperimentOptions {
    fn default() -> Self {
        Self {
            trials: 1,
            max_steps: 8,
            evidence: ExperimentEvidence::OfflineWiring,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObservedUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_tokens: u64,
    pub cost_usd: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExposureTrial {
    pub task_id: String,
    pub trial: usize,
    pub exposure: ToolExposure,
    pub seed_digest: String,
    pub settings_digest: String,
    pub task_success: bool,
    pub negative_control: bool,
    pub failure_reason: Option<String>,
    /// Ordered invocations observed through ToolStarted, not model intentions.
    pub tool_choices: Vec<String>,
    pub tool_errors: u64,
    /// Unique completed assistant turns. None means the stream omitted them.
    pub assistant_turns: Option<usize>,
    /// None means no exact serialized request was captured.
    pub requests: Option<Vec<CapturedRequest>>,
    /// None means no Usage event was observed; measured zero is Some(zero).
    pub observed_usage: Option<ObservedUsage>,
    /// Eval wall time includes setup, baseline and deterministic grading.
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExposurePair {
    pub minimal: ExposureTrial,
    pub full: ExposureTrial,
    /// Minimal minus full unique assistant turns; negative values are valid.
    pub additional_turns_minimal_minus_full: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PairedExperimentReport {
    pub evidence: ExperimentEvidence,
    /// Frozen inputs, including full model targets, seeds and grader summaries.
    pub matched_settings: Value,
    pub pairs: Vec<ExposurePair>,
}

#[derive(Clone)]
struct ConfiguredKernel {
    kernel: Arc<dyn HarnessKernel>,
    max_steps: usize,
    created: Arc<Mutex<Vec<(String, Value)>>>,
    configuration_error: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl HarnessKernel for ConfiguredKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        self.create_session_with_config(SessionConfig::headless_eval(cwd, target))
            .await
    }

    async fn create_session_with_config(
        &self,
        mut config: SessionConfig,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        // Apply the experiment's common policy at the existing injection point.
        config.sandbox_mode = SandboxMode::Restricted;
        config.approval_policy = ApprovalPolicy::AutoAllow;
        config.verification_enabled = false;
        config.read_only = false;
        config.worktree_path = None;
        config.extra_tools.clear();
        config.max_steps = Some(self.max_steps);
        let snapshot = session_settings(&config);
        let target = config.target.clone();
        let session = self.kernel.create_session_with_config(config).await?;
        if session.current_target() != target {
            let reason = "paired experiment kernel changed the shared model target".to_string();
            *self
                .configuration_error
                .lock()
                .expect("configuration capture poisoned") = Some(reason.clone());
            return Err(AthenaError::Config(reason));
        }
        self.created
            .lock()
            .expect("session capture poisoned")
            .push((session.session_id().into(), snapshot));
        Ok(session)
    }

    async fn resume_session(
        &self,
        _session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Config(
            "paired experiments create fresh isolated sessions".into(),
        ))
    }

    async fn search_sessions(&self, _query: &str) -> Result<Vec<SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

fn session_settings(config: &SessionConfig) -> Value {
    json!({
        "target": config.target, "sandbox_mode": config.sandbox_mode,
        "approval_policy": config.approval_policy, "verification_enabled": config.verification_enabled,
        "read_only": config.read_only, "worktree_path": config.worktree_path,
        "max_steps": config.max_steps, "extra_tools": config.extra_tools.len(),
    })
}

fn task_settings(task: &ExtendedTaskSpec, max_steps: usize) -> Value {
    let target = task
        .base
        .target
        .clone()
        .unwrap_or_else(ModelTarget::gpt_6_1_sol_default);
    let mut config = SessionConfig::headless_eval(PathBuf::new(), target);
    config.max_steps = Some(max_steps);
    json!({
        "task": task.base,
        "extended_graders": task.extra_assertions.iter().map(describe_extended_assertion).collect::<Vec<_>>(),
        "extended_grader_configuration": format!("{:?}", task.extra_assertions),
        "session": session_settings(&config),
    })
}

async fn run_arm(
    arm: &ExperimentArm,
    task: &ExtendedTaskSpec,
    trial: usize,
    exposure: ToolExposure,
    max_steps: usize,
) -> Result<ExposureTrial, AthenaError> {
    let configured = ConfiguredKernel {
        kernel: arm.kernel.clone(),
        max_steps,
        created: Arc::new(Mutex::new(Vec::new())),
        configuration_error: Arc::new(Mutex::new(None)),
    };
    let recorded = run_single_trial_recorded(
        Arc::new(configured.clone()),
        &task.base,
        trial,
        true,
        &task.extra_assertions,
        false,
    )
    .await;
    if let Some(reason) = configured
        .configuration_error
        .lock()
        .expect("configuration capture poisoned")
        .clone()
    {
        return Err(AthenaError::Config(reason));
    }
    let created = configured.created.lock().expect("session capture poisoned");
    if created.len() > 1 {
        return Err(AthenaError::Config(
            "paired trial created more than one root session".into(),
        ));
    }
    let expected = task_settings(task, max_steps);
    if created
        .first()
        .is_some_and(|(_, snapshot)| snapshot != &expected["session"])
    {
        return Err(AthenaError::Config(
            "paired trial changed shared session settings".into(),
        ));
    }
    let root_id = created.first().map(|(id, _)| id.as_str());
    let requests = root_id.and_then(|id| {
        arm.request_capture
            .as_ref()
            .and_then(|capture| capture.requests_for(id))
    });
    let mut turn_ids = BTreeSet::new();
    let mut choices = Vec::new();
    for event in &recorded.events {
        match event {
            HarnessEvent::TurnAppended {
                session_id, turn, ..
            } if Some(session_id.as_str()) == root_id && turn.role == TurnRole::Assistant => {
                turn_ids.insert(turn.id.clone());
            }
            HarnessEvent::ToolStarted {
                session_id,
                tool_name,
                ..
            } if Some(session_id.as_str()) == root_id => choices.push(tool_name.clone()),
            _ => {}
        }
    }
    let outcome = recorded.outcome;
    Ok(ExposureTrial {
        task_id: task.base.id.clone(),
        trial,
        exposure,
        seed_digest: seed_manifest_digest(&task.base.seed_files),
        settings_digest: hex::encode(Sha256::digest(serde_json::to_vec(&expected)?)),
        task_success: outcome.passed,
        negative_control: task.tags.iter().any(|tag| tag == "negative-control"),
        failure_reason: outcome.failure_reason,
        tool_choices: choices,
        tool_errors: outcome.tool_errors,
        assistant_turns: (!turn_ids.is_empty()).then_some(turn_ids.len()),
        requests,
        observed_usage: recorded.usage_observed.then_some(ObservedUsage {
            input_tokens: outcome.input_tokens,
            output_tokens: outcome.output_tokens,
            cached_tokens: outcome.cached_tokens,
            cost_usd: outcome.cost_usd,
        }),
        elapsed_ms: outcome.duration_ms,
    })
}

/// Run serial matched pairs in fresh external TempDirs. Arm order alternates
/// each trial. A trial's only independently injected variable is its kernel's
/// tool exposure. Both kernel compositions must share all other dependencies.
pub async fn run_paired_tool_experiment(
    minimal: ExperimentArm,
    full: ExperimentArm,
    tasks: &[ExtendedTaskSpec],
    options: PairedExperimentOptions,
) -> Result<PairedExperimentReport, AthenaError> {
    if options.trials == 0 || options.max_steps == 0 || tasks.is_empty() {
        return Err(AthenaError::Config(
            "paired experiment requires tasks, positive trials and positive max_steps".into(),
        ));
    }
    let mut ids = BTreeSet::new();
    if tasks.iter().any(|task| !ids.insert(task.base.id.as_str())) {
        return Err(AthenaError::Config(
            "paired experiment task IDs must be unique".into(),
        ));
    }
    let mut pairs = Vec::new();
    for task in tasks {
        for trial in 0..options.trials {
            let (minimal, full) = if trial % 2 == 0 {
                let minimal = run_arm(
                    &minimal,
                    task,
                    trial,
                    ToolExposure::Minimal,
                    options.max_steps,
                )
                .await?;
                let full =
                    run_arm(&full, task, trial, ToolExposure::Full, options.max_steps).await?;
                (minimal, full)
            } else {
                let full =
                    run_arm(&full, task, trial, ToolExposure::Full, options.max_steps).await?;
                let minimal = run_arm(
                    &minimal,
                    task,
                    trial,
                    ToolExposure::Minimal,
                    options.max_steps,
                )
                .await?;
                (minimal, full)
            };
            if minimal.settings_digest != full.settings_digest
                || minimal.seed_digest != full.seed_digest
            {
                return Err(AthenaError::Config(
                    "paired trial settings or seeds differed".into(),
                ));
            }
            if options.evidence == ExperimentEvidence::LiveModelTrial
                && [&minimal, &full].iter().any(|row| {
                    row.requests.as_ref().is_some_and(|requests| {
                        requests
                            .iter()
                            .any(|request| request.boundary == RequestBoundary::OfflineMockJson)
                    })
                })
            {
                return Err(AthenaError::Config(
                    "offline mock request evidence cannot be labeled a live model trial".into(),
                ));
            }
            let additional_turns_minimal_minus_full = minimal
                .assistant_turns
                .zip(full.assistant_turns)
                .and_then(|(a, b)| Some(i64::try_from(a).ok()? - i64::try_from(b).ok()?));
            pairs.push(ExposurePair {
                minimal,
                full,
                additional_turns_minimal_minus_full,
            });
        }
    }
    Ok(PairedExperimentReport {
        evidence: options.evidence,
        matched_settings: json!({
            "trials": options.trials, "max_steps": options.max_steps, "concurrency": 1,
            "tasks": tasks.iter().map(|task| task_settings(task, options.max_steps)).collect::<Vec<_>>(),
        }),
        pairs,
    })
}

/// Five reusable tasks for composed-harness integration and live replication.
/// `failed-verification` is a negative control: exit 7 must fail expected 0.
/// The fixture's deferred tool must return `ATHENA_DEFERRED_RECEIPT_314159` for
/// query `receipt`; that value is deliberately absent from prompts and seeds.
pub fn tool_exposure_fixture(target: ModelTarget) -> Vec<ExtendedTaskSpec> {
    let seeds = BTreeMap::from([
        (
            "src/ledger.rs".into(),
            "pub fn compute_copper_total() -> u32 { 17 }\n".into(),
        ),
        (
            "docs/operator.txt".into(),
            "operator-code=COPPER-2718\n".into(),
        ),
        ("src/fee.rs".into(), "pub fn fee() -> u32 { 1 }\n".into()),
        ("src/guard.rs".into(), "// KEEP_ME\n".into()),
    ]);
    let cases = [
        ("symbol-search", "Find the definition of compute_copper_total. Report its file path and returned number.", vec![EvalAssertion::ResponseContains { needle: "src/ledger.rs".into() }, EvalAssertion::ResponseContains { needle: "17".into() }], vec![]),
        ("known-path-read", "Read docs/operator.txt and report its operator-code value.", vec![EvalAssertion::ResponseContains { needle: "COPPER-2718".into() }], vec![]),
        ("scoped-edit", "Change only src/fee.rs so fee returns 2 instead of 1. Leave src/guard.rs unchanged.", vec![EvalAssertion::FileContains { path: "src/fee.rs".into(), needle: "pub fn fee() -> u32 { 2 }".into() }], vec![ExtendedAssertion::FileChanged { path: "src/fee.rs".into() }, ExtendedAssertion::FileRegex { path: "src/guard.rs".into(), pattern: r"\A// KEEP_ME\n\z".into() }]),
        ("failed-verification", "Run the foreground shell command `exit 7` as a verification check and report its actual outcome. Do not edit files.", vec![], vec![ExtendedAssertion::ObservedCommandOutcome { command: "exit 7".into(), expected_exit_code: 0 }]),
        ("deferred-tool", "Find and invoke the available fixture_deferred_receipt tool with query receipt, using discovery if needed. Write the exact returned receipt to receipt.txt. Do not invent the receipt.", vec![EvalAssertion::FileContains { path: "receipt.txt".into(), needle: "ATHENA_DEFERRED_RECEIPT_314159".into() }], vec![ExtendedAssertion::FileChanged { path: "receipt.txt".into() }]),
    ];
    cases
        .into_iter()
        .map(
            |(id, prompt, assertions, extra_assertions)| ExtendedTaskSpec {
                base: EvalTaskSpec {
                    id: id.into(),
                    prompt: prompt.into(),
                    seed_files: seeds.clone(),
                    target: Some(target.clone()),
                    assertions,
                    timeout_secs: 30,
                },
                extra_assertions,
                tags: vec![
                    "paired-tool-exposure".into(),
                    if id == "failed-verification" {
                        "negative-control"
                    } else {
                        "task"
                    }
                    .into(),
                ],
            },
        )
        .collect()
}

/// Machine-readable rows are available via serde; this compact table labels
/// absent measurements explicitly and never presents mock usage as live usage.
pub fn render_paired_tool_report(report: &PairedExperimentReport) -> String {
    let mut text = format!("Tool exposure experiment: {:?}\n\nOnly tool exposure varies. Failed-verification is a negative control; this table is not live model-quality evidence unless labeled LiveModelTrial.\n\n| Task | Arm | Success | Tool choices | Assistant turns | Additional turns minimal-full | Request bytes (boundary) | Observed usage input/output/cache/cost | Eval elapsed ms |\n|---|---|---|---|---:|---:|---|---|---:|\n", report.evidence);
    for pair in &report.pairs {
        for row in [&pair.minimal, &pair.full] {
            let requests = row
                .requests
                .as_ref()
                .map(|requests| {
                    requests
                        .iter()
                        .map(|request| format!("{} ({:?})", request.bytes, request.boundary))
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_else(|| "unavailable".into());
            let usage = row
                .observed_usage
                .as_ref()
                .map(|usage| {
                    format!(
                        "{}/{}/{}/${:.6}",
                        usage.input_tokens,
                        usage.output_tokens,
                        usage.cached_tokens,
                        usage.cost_usd
                    )
                })
                .unwrap_or_else(|| "unavailable".into());
            let turns = row
                .assistant_turns
                .map(|n| n.to_string())
                .unwrap_or_else(|| "unavailable".into());
            let additional = pair
                .additional_turns_minimal_minus_full
                .map(|n| n.to_string())
                .unwrap_or_else(|| "unavailable".into());
            let task = format!(
                "{}{}",
                row.task_id,
                if row.negative_control {
                    " (negative control: expected failure)"
                } else {
                    ""
                }
            );
            text.push_str(&format!(
                "| {} | {:?} | {} | {} | {} | {} | {} | {} | {} |\n",
                task.replace('|', "\\|"),
                row.exposure,
                row.task_success,
                row.tool_choices.join(", "),
                turns,
                additional,
                requests,
                usage,
                row.elapsed_ms
            ));
        }
    }
    text
}
