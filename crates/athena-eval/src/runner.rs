//! Trial & suite execution: isolated sandboxed agent runs, transcript
//! capture, metric aggregation, and report/serialization utilities.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use athena_contract::{
    ApprovalDecision, ApprovalPolicy, AthenaError, ContentBlock, EvalCaseReport, EvalSuiteReport,
    EvalTaskSpec, HarnessEvent, HarnessKernel, HarnessSession, ModelTarget, SessionConfig,
    StreamDelta, TaskPhase, TurnRole,
};
use chrono::{SecondsFormat, Utc};
use futures::{FutureExt, StreamExt};
use serde_json::Value;
use tokio::task::JoinSet;

use crate::grader;
use crate::metrics::{mean, pass_hat_k, unbiased_pass_at_k};
use crate::sandbox::TrialSandbox;

/// Hard ceiling for suite parallelism (protects against absurd configurations
/// and OS process storms). Matches the CLI / Gateway / MCP concurrency caps.
pub const MAX_CONCURRENCY_CAP: usize = 64;

/// Maximum distinct failure reasons retained per `EvalCaseReport`.
pub const MAX_FAILURE_REASONS: usize = 10;

/// Per-task wall-clock budget applied when a suite omits `timeout_secs`.
pub const DEFAULT_TASK_TIMEOUT_SECS: u64 = 300;

/// Safe floor for a trial's wall-clock budget: a `0s` timeout must never
/// expire before `create_session` even starts running.
pub const MIN_TRIAL_TIMEOUT_SECS: u64 = 1;

/// Tunables for [`execute_suite_with_options`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvalRunOptions {
    /// `k` in the `pass@k` / `pass^k` estimators recorded per case.
    pub k: usize,
    /// Independent trials executed per task. Clamped up to `k` so the
    /// unbiased `pass@k` estimator always has full rank; run `trials >= k`
    /// (e.g. `trials = 10, k = 3`) for a true low-variance estimate.
    pub trials: usize,
    /// Worker bound on concurrent trials (`1..=[`MAX_CONCURRENCY_CAP`]).
    pub max_concurrency: usize,
    /// When `true` (the default `AutoAllow` policy), `ApprovalQueued` events
    /// raised by real kernels inside the isolated disposable trial sandbox
    /// are resolved immediately with `ApprovalDecision::AllowOnce`, so
    /// compound shell commands or file edits never hang a trial until its
    /// timeout waiting for a human approval that will never come.
    pub auto_approve: bool,
}

impl Default for EvalRunOptions {
    /// `k = 1`, `trials = 1`, `max_concurrency = 4`, `auto_approve = true`
    /// (the `AutoAllow` policy).
    fn default() -> Self {
        Self {
            k: 1,
            trials: 1,
            max_concurrency: 4,
            auto_approve: true,
        }
    }
}

/// Outcome of a single `(task, trial_idx)` run.
#[derive(Debug, Clone)]
pub struct TrialOutcome {
    pub passed: bool,
    pub duration_ms: u64,
    pub failure_reason: Option<String>,
    /// Cumulative model usage telemetry reported by the session stream.
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_tokens: u64,
    pub cost_usd: f64,
    /// Number of `ToolStarted` tool invocations observed in the trial.
    pub tool_calls: u64,
    /// Number of `ToolCompleted` invocations that reported `is_error`.
    pub tool_errors: u64,
}

impl TrialOutcome {
    pub(crate) fn failed(reason: String, duration_ms: u64) -> Self {
        Self {
            passed: false,
            duration_ms,
            failure_reason: Some(reason),
            input_tokens: 0,
            output_tokens: 0,
            cached_tokens: 0,
            cost_usd: 0.0,
            tool_calls: 0,
            tool_errors: 0,
        }
    }

    /// Elapsed milliseconds since `started`, saturating at `u64::MAX`.
    fn elapsed_ms(started: Instant) -> u64 {
        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

/// Per-trial usage/tool telemetry snapshot extracted from a
/// [`TranscriptCapture`]. Consumed by the extended graders (`MaxToolCalls`,
/// `MaxCostUsd`, `ZeroToolErrors`) and by artifact summaries.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct TrialTelemetry {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_tokens: u64,
    pub cost_usd: f64,
    pub tool_calls: u64,
    pub tool_errors: u64,
}

impl From<&TranscriptCapture> for TrialTelemetry {
    fn from(capture: &TranscriptCapture) -> Self {
        Self {
            input_tokens: capture.input_tokens,
            output_tokens: capture.output_tokens,
            cached_tokens: capture.cached_input_tokens,
            cost_usd: capture.cost_usd,
            tool_calls: capture.tool_calls,
            tool_errors: capture.tool_errors,
        }
    }
}

/// Captures the final assistant transcript from a session event stream.
///
/// Real `AthenaKernel` sessions emit the same assistant text through two
/// channels: streamed `StreamDelta::TextDelta` tokens **and** a final
/// `HarnessEvent::TurnAppended` carrying the identical
/// `ContentBlock::Text` blocks. Both are tracked separately so the text is
/// recorded exactly once:
///
/// * streamed deltas accumulate into an internal buffer;
/// * a completed assistant turn with non-empty text is the authoritative
///   copy — it is appended to the turn list and retires the buffer;
/// * delta-only kernels (`Respond`) and turn-only kernels
///   (`RespondViaTurn`) each degrade to exactly their own channel.
///
/// Usage and tool telemetry (`StreamDelta::Usage`, `ToolStarted`,
/// `ToolCompleted`) are **not** dropped: they accumulate into the per-trial
/// counters surfaced on [`TrialOutcome`] (input/output/cached tokens, cost,
/// tool calls and tool errors).
///
/// [`TranscriptCapture::transcript`] renders completed turns joined by
/// newlines plus any trailing streamed deltas that no turn consumed.
#[derive(Default)]
pub struct TranscriptCapture {
    streaming_buffer: String,
    completed_turns: Vec<String>,
    input_tokens: u64,
    output_tokens: u64,
    cached_input_tokens: u64,
    cost_usd: f64,
    tool_calls: u64,
    tool_errors: u64,
    usage_observed: bool,
    events: Vec<HarnessEvent>,
}

impl TranscriptCapture {
    pub fn record(&mut self, event: &HarnessEvent) {
        self.events.push(event.clone());
        match event {
            HarnessEvent::StreamDelta {
                delta: StreamDelta::TextDelta { delta },
                ..
            } => self.streaming_buffer.push_str(delta),
            HarnessEvent::StreamDelta {
                delta:
                    StreamDelta::Usage {
                        input_tokens,
                        output_tokens,
                        cached_input_tokens,
                        cost_usd,
                    },
                ..
            } => {
                // Providers report usage per response; a multi-response trial
                // therefore sums its per-response reports into trial totals.
                self.usage_observed = true;
                self.input_tokens = self.input_tokens.saturating_add(*input_tokens);
                self.output_tokens = self.output_tokens.saturating_add(*output_tokens);
                self.cached_input_tokens = self
                    .cached_input_tokens
                    .saturating_add(*cached_input_tokens);
                self.cost_usd += *cost_usd;
            }
            HarnessEvent::ToolStarted { .. } => {
                self.tool_calls = self.tool_calls.saturating_add(1);
            }
            HarnessEvent::ToolCompleted { is_error, .. } => {
                if *is_error {
                    self.tool_errors = self.tool_errors.saturating_add(1);
                }
            }
            HarnessEvent::TurnAppended { turn, .. } if turn.role == TurnRole::Assistant => {
                let mut turn_text = String::new();
                for block in &turn.blocks {
                    if let ContentBlock::Text { text, .. } = block {
                        turn_text.push_str(text);
                    }
                }
                // Only a turn that actually said something retires the
                // streaming buffer; tool-call-only turns must not truncate
                // text captured mid-stream.
                if !turn_text.is_empty() {
                    self.completed_turns.push(turn_text);
                    self.streaming_buffer.clear();
                }
            }
            _ => {}
        }
    }

    /// Render the deduplicated transcript: completed assistant turns joined
    /// by newlines, plus any trailing streamed deltas that no turn consumed.
    pub fn transcript(&self) -> String {
        let mut full = self.completed_turns.join("\n");
        if !self.streaming_buffer.is_empty() {
            if !full.is_empty() {
                full.push('\n');
            }
            full.push_str(&self.streaming_buffer);
        }
        full
    }

    /// Consume the capture, returning the rendered transcript.
    pub fn into_transcript(self) -> String {
        self.transcript()
    }

    /// `true` when nothing was captured at all.
    pub fn is_empty(&self) -> bool {
        self.completed_turns.is_empty() && self.streaming_buffer.is_empty()
    }

    /// Cumulative `StreamDelta::Usage` input tokens.
    pub fn input_tokens(&self) -> u64 {
        self.input_tokens
    }

    /// Cumulative `StreamDelta::Usage` output tokens.
    pub fn output_tokens(&self) -> u64 {
        self.output_tokens
    }

    /// Cumulative `StreamDelta::Usage` cached input tokens.
    pub fn cached_input_tokens(&self) -> u64 {
        self.cached_input_tokens
    }

    /// Cumulative `StreamDelta::Usage` cost in USD.
    pub fn cost_usd(&self) -> f64 {
        self.cost_usd
    }

    /// Number of `ToolStarted` tool invocations observed.
    pub fn tool_calls(&self) -> u64 {
        self.tool_calls
    }

    /// Number of `ToolCompleted` invocations that reported `is_error`.
    pub fn tool_errors(&self) -> u64 {
        self.tool_errors
    }

    /// Distinguishes unavailable usage from an observed, measured zero.
    pub fn usage_observed(&self) -> bool {
        self.usage_observed
    }
}

fn outcome(
    started: Instant,
    failure: Option<String>,
    capture: Option<&TranscriptCapture>,
) -> TrialOutcome {
    let telemetry = capture.map_or_else(TrialTelemetry::default, TrialTelemetry::from);
    TrialOutcome {
        passed: failure.is_none(),
        duration_ms: TrialOutcome::elapsed_ms(started),
        failure_reason: failure,
        input_tokens: telemetry.input_tokens,
        output_tokens: telemetry.output_tokens,
        cached_tokens: telemetry.cached_tokens,
        cost_usd: telemetry.cost_usd,
        tool_calls: telemetry.tool_calls,
        tool_errors: telemetry.tool_errors,
    }
}

/// Run one isolated trial of `task` in its own fresh sandbox:
///
/// 1. create a fresh `tempfile::TempDir` sandbox,
/// 2. validate + materialize `seed_files`,
/// 3. best-effort local git baseline,
/// 4. `kernel.create_session(..)` + `submit_prompt(..)` under a hard
///    `tokio::time::timeout` of `task.timeout_secs.max(1)` seconds, with
///    `ApprovalQueued` requests auto-resolved (`AllowOnce`) so real-kernel
///    trials never deadlock on an approval no human will ever give,
/// 5. grade every [`athena_contract::EvalAssertion`] against **real** sandbox
///    state and the captured assistant transcript.
pub async fn run_single_trial(
    kernel: Arc<dyn HarnessKernel>,
    task: Arc<EvalTaskSpec>,
    trial_idx: usize,
) -> TrialOutcome {
    run_single_trial_with_options(kernel, task, trial_idx, true).await
}

/// [`run_single_trial`] with an explicit approval policy: `auto_approve ==
/// false` leaves `ApprovalQueued` requests pending, so real kernels park on
/// them until the trial timeout rescues the run.
pub async fn run_single_trial_with_options(
    kernel: Arc<dyn HarnessKernel>,
    task: Arc<EvalTaskSpec>,
    trial_idx: usize,
    auto_approve: bool,
) -> TrialOutcome {
    run_single_trial_recorded(kernel, &task, trial_idx, auto_approve, &[], false)
        .await
        .outcome
}

/// Rich-result internal trial record: everything the extended graders and
/// the artifact recorder need beyond the plain [`TrialOutcome`].
pub(crate) struct RecordedTrial {
    /// Pass/fail + duration + telemetry (base **and** extended assertions
    /// folded into the verdict).
    pub outcome: TrialOutcome,
    /// Deduplicated assistant transcript.
    pub transcript: String,
    /// Per-assertion results: contract assertions first (spec order), then
    /// every extended assertion (spec order).
    pub assertion_outcomes: Vec<grader::AssertionOutcome>,
    /// `git add -A` + `git diff HEAD` captured inside the sandbox before
    /// cleanup. `None` when not requested, the baseline is unavailable, or a
    /// git step failed.
    pub patch: Option<String>,
    pub usage_observed: bool,
    /// Observed evidence retained even if the stream terminates abnormally.
    pub events: Vec<HarnessEvent>,
}

fn failed_record(started: Instant, reason: String) -> RecordedTrial {
    RecordedTrial {
        outcome: TrialOutcome::failed(reason, TrialOutcome::elapsed_ms(started)),
        transcript: String::new(),
        assertion_outcomes: Vec::new(),
        patch: None,
        usage_observed: false,
        events: Vec::new(),
    }
}

/// Execute one isolated trial and record everything about it: the plain
/// [`run_single_trial_with_options`] pipeline plus, optionally, extended
/// assertion grading (with live sandbox + telemetry context) and a
/// `git diff HEAD` workspace patch captured before sandbox cleanup.
pub(crate) async fn run_single_trial_recorded(
    kernel: Arc<dyn HarnessKernel>,
    task: &EvalTaskSpec,
    trial_idx: usize,
    auto_approve: bool,
    extra_assertions: &[crate::extended_grader::ExtendedAssertion],
    capture_patch: bool,
) -> RecordedTrial {
    let started = Instant::now();
    let trial_id = format!(
        "{}::trial-{trial_idx}-{}",
        task.id,
        uuid::Uuid::new_v4().simple()
    );
    tracing::debug!(trial_id = %trial_id, "trial starting");

    let sandbox = match TrialSandbox::create().await {
        Ok(sandbox) => sandbox,
        Err(err) => {
            return failed_record(started, format!("sandbox creation failed: {err}"));
        }
    };

    if let Err(err) = sandbox.materialize_seeds(&task.seed_files).await {
        return failed_record(started, format!("seed materialization failed: {err}"));
    }
    // Baseline is best-effort; a missing git binary never fails the trial.
    let _ = sandbox.init_git_baseline().await;
    // Record comparable check outcomes before the agent runs. This lets an
    // extended observed-command assertion distinguish a pre-existing failure
    // from a regression introduced by the trial.
    let baseline_commands = collect_baseline_commands(
        extra_assertions,
        sandbox.root(),
        Duration::from_secs(task.timeout_secs.max(MIN_TRIAL_TIMEOUT_SECS)),
    )
    .await;

    let target: ModelTarget = task
        .target
        .clone()
        .unwrap_or_else(ModelTarget::gpt_6_1_sol_default);
    let timeout = Duration::from_secs(task.timeout_secs.max(MIN_TRIAL_TIMEOUT_SECS));

    // The session handle is retained OUTSIDE the timed future through this
    // slot: when the timeout fires, the dropped future closes the stream (the
    // `EventStream` ends immediately), and only then is the session released —
    // strictly before the sandbox `TempDir` disappears underneath it.
    let session_slot: Arc<Mutex<Option<Arc<dyn HarnessSession>>>> = Arc::new(Mutex::new(None));
    // The timer may drop the running future at any await. Keep evidence owned
    // by the outer trial so both errors and cancellation retain it.
    let mut capture = TranscriptCapture::default();

    let run = {
        let kernel = Arc::clone(&kernel);
        let sandbox_root = sandbox.root().to_path_buf();
        let prompt = task.prompt.clone();
        let session_slot = Arc::clone(&session_slot);
        let capture = &mut capture;
        async move {
            let mut config = SessionConfig::headless_eval(sandbox_root, target);
            // Keep the legacy boolean API's exact behavior: false leaves
            // approvals pending for the trial timeout instead of denying them.
            config.approval_policy = if auto_approve {
                ApprovalPolicy::AutoAllow
            } else {
                ApprovalPolicy::Interactive
            };
            let session = kernel.create_session_with_config(config).await?;
            *session_slot.lock().expect("session slot mutex poisoned") = Some(Arc::clone(&session));
            let mut stream = session.submit_prompt(prompt, TaskPhase::Implement).await?;
            while let Some(event) = stream.next().await {
                match event {
                    Ok(event) => {
                        capture.record(&event);
                        if let HarnessEvent::ApprovalQueued { request, .. } = &event {
                            if auto_approve {
                                // Trials run in a disposable sandbox: allow
                                // once and keep going instead of deadlocking
                                // until `timeout_secs` on a queued approval.
                                let _ = session
                                    .resolve_approval(&request.id, ApprovalDecision::AllowOnce)
                                    .await;
                            }
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
            // Clean, explicit close: the `EventStream` is finished before the
            // session handle and the sandbox are released.
            drop(stream);
            Ok(())
        }
    };

    let release_session = |slot: &Arc<Mutex<Option<Arc<dyn HarnessSession>>>>| {
        *slot.lock().expect("session slot mutex poisoned") = None;
    };

    let terminal_failure = match tokio::time::timeout(timeout, run).await {
        Err(_elapsed) => Some(format!("trial timed out after {}s", timeout.as_secs())),
        Ok(Err(err)) => Some(format!("session error: {err}")),
        Ok(Ok(())) => None,
    };
    release_session(&session_slot);
    let transcript = capture.transcript();
    if let Some(reason) = terminal_failure {
        let patch = if capture_patch {
            sandbox.capture_workspace_patch().await
        } else {
            None
        };
        return RecordedTrial {
            outcome: outcome(started, Some(reason), Some(&capture)),
            transcript,
            assertion_outcomes: Vec::new(),
            patch,
            usage_observed: capture.usage_observed,
            events: capture.events,
        };
    }

    // A task that budgets T seconds overall cannot afford a 30s verification
    // command: bound grader commands by the tighter of the default grader
    // timeout and the task's own timeout budget.
    let grader_command_timeout = grader::DEFAULT_GRADER_COMMAND_TIMEOUT.min(Duration::from_secs(
        task.timeout_secs.max(MIN_TRIAL_TIMEOUT_SECS),
    ));
    let mut outcomes = grader::grade_assertions_with_timeout(
        &sandbox,
        &transcript,
        &task.assertions,
        grader_command_timeout,
    )
    .await;
    if !extra_assertions.is_empty() {
        let telemetry = TrialTelemetry::from(&capture);
        outcomes.extend(
            crate::extended_grader::grade_extended_assertions_with_evidence(
                &sandbox,
                &transcript,
                &telemetry,
                extra_assertions,
                grader_command_timeout,
                &capture.events,
                &task.seed_files,
                &baseline_commands,
            )
            .await,
        );
    }
    let patch = if capture_patch {
        sandbox.capture_workspace_patch().await
    } else {
        None
    };
    let failures: Vec<String> = outcomes
        .iter()
        .filter(|o| !o.passed)
        .map(|o| o.failure_reason())
        .take(3)
        .collect();
    let failure = if outcomes.is_empty() {
        Some("ungraded smoke trial: no assertions configured".to_string())
    } else if failures.is_empty() {
        None
    } else {
        Some(failures.join("; "))
    };
    RecordedTrial {
        outcome: outcome(started, failure, Some(&capture)),
        transcript,
        assertion_outcomes: outcomes,
        patch,
        usage_observed: capture.usage_observed,
        events: capture.events,
    }
}

async fn collect_baseline_commands(
    assertions: &[crate::extended_grader::ExtendedAssertion],
    cwd: &std::path::Path,
    timeout: Duration,
) -> BTreeMap<String, crate::extended_grader::BaselineCommandOutcome> {
    let mut commands = BTreeMap::new();
    for assertion in assertions {
        let crate::extended_grader::ExtendedAssertion::ObservedCommandOutcome { command, .. } =
            assertion
        else {
            continue;
        };
        if commands.contains_key(command) {
            continue;
        }
        let outcome = match crate::shell::run_shell_bounded(command, cwd, timeout).await {
            Ok(result) => crate::extended_grader::BaselineCommandOutcome {
                exit_code: result.exit_code,
                timed_out: result.timed_out,
                cwd: cwd.to_path_buf(),
            },
            Err(_) => crate::extended_grader::BaselineCommandOutcome {
                exit_code: None,
                timed_out: false,
                cwd: cwd.to_path_buf(),
            },
        };
        commands.insert(command.clone(), outcome);
    }
    commands
}

fn aggregate_case(task_id: &str, outcomes: &[TrialOutcome], k: usize) -> EvalCaseReport {
    let trials = outcomes.len();
    let successes = outcomes.iter().filter(|o| o.passed).count();
    let mut failure_reasons: Vec<String> = Vec::new();
    for reason in outcomes
        .iter()
        .filter(|o| !o.passed)
        .filter_map(|o| o.failure_reason.as_deref())
    {
        if !failure_reasons.iter().any(|r| r == reason) {
            failure_reasons.push(reason.to_string());
        }
        if failure_reasons.len() >= MAX_FAILURE_REASONS {
            break;
        }
    }
    EvalCaseReport {
        task_id: task_id.to_string(),
        trials,
        successes,
        pass_at_1: unbiased_pass_at_k(trials, successes, 1),
        pass_at_k: unbiased_pass_at_k(trials, successes, k),
        pass_hat_k: pass_hat_k(trials, successes, k),
        avg_duration_ms: if trials == 0 {
            0
        } else {
            // u128 intermediate: saturated u64 durations must never overflow
            // the sum before the division.
            let total_ms: u128 = outcomes.iter().map(|o| o.duration_ms as u128).sum();
            u64::try_from(total_ms / trials as u128).unwrap_or(u64::MAX)
        },
        failure_reasons,
    }
}

/// Execute the full suite: every `(task, trial)` pair runs in its own fresh
/// sandbox, bounded by a worker pool capped at
/// `max_concurrency.clamp(1, MAX_CONCURRENCY_CAP)`, and results are
/// aggregated into an [`EvalSuiteReport`]. Exactly `k` trials run per task,
/// with approvals auto-resolved.
pub async fn execute_suite(
    kernel: Arc<dyn HarnessKernel>,
    tasks: Vec<EvalTaskSpec>,
    k: usize,
    max_concurrency: usize,
) -> Result<EvalSuiteReport, AthenaError> {
    execute_suite_with_options(
        kernel,
        tasks,
        EvalRunOptions {
            k,
            trials: k,
            max_concurrency,
            auto_approve: true,
        },
    )
    .await
}

/// Execute the full suite with explicit [`EvalRunOptions`]: every task runs
/// `trials` independent trials (clamped to at least `k`), managed by a
/// bounded worker pool with at most `max_concurrency.clamp(1, MAX_CONCURRENCY_CAP)`
/// active trials.
/// Running `trials > k` (e.g. `trials = 10, k = 3`) yields a true
/// low-variance unbiased `pass@k` estimate instead of the degenerate
/// `n == k` draw.
pub async fn execute_suite_with_options(
    kernel: Arc<dyn HarnessKernel>,
    tasks: Vec<EvalTaskSpec>,
    options: EvalRunOptions,
) -> Result<EvalSuiteReport, AthenaError> {
    let k = options.k.max(1);
    let trials = options.trials.max(k);
    let auto_approve = options.auto_approve;
    let max_concurrency = options.max_concurrency.clamp(1, MAX_CONCURRENCY_CAP);
    let task_ids: Vec<String> = tasks.iter().map(|t| t.id.clone()).collect();
    let tasks: Vec<Arc<EvalTaskSpec>> = tasks.into_iter().map(Arc::new).collect();
    let per_task = run_bounded_trials(tasks.len(), trials, max_concurrency, {
        let kernel = Arc::clone(&kernel);
        move |task_idx, trial_idx| {
            run_single_trial_with_options(
                Arc::clone(&kernel),
                Arc::clone(&tasks[task_idx]),
                trial_idx,
                auto_approve,
            )
        }
    })
    .await;

    Ok(aggregate_trial_outcomes(&task_ids, per_task, k))
}

/// Run trial jobs with only `max_concurrency` workers alive at a time.
///
/// The `JoinSet` is owned by this future: cancelling the suite drops it and
/// aborts its active workers instead of detaching them. Jobs are generated
/// lazily, so queued trials do not allocate Tokio tasks or wait on permits.
pub(crate) async fn run_bounded_trials<F, Fut>(
    task_count: usize,
    trials: usize,
    max_concurrency: usize,
    run_trial: F,
) -> Vec<Vec<TrialOutcome>>
where
    F: Fn(usize, usize) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = TrialOutcome> + Send + 'static,
{
    let max_concurrency = max_concurrency.clamp(1, MAX_CONCURRENCY_CAP);
    let mut jobs = (0..task_count)
        .flat_map(|task_idx| (0..trials).map(move |trial_idx| (task_idx, trial_idx)));
    let mut workers = JoinSet::new();
    let mut per_task: Vec<Vec<(usize, TrialOutcome)>> =
        (0..task_count).map(|_| Vec::new()).collect();

    for _ in 0..max_concurrency {
        if let Some((task_idx, trial_idx)) = jobs.next() {
            spawn_trial_worker(&mut workers, &run_trial, task_idx, trial_idx);
        }
    }

    while let Some(joined) = workers.join_next().await {
        let (task_idx, trial_idx, outcome) =
            joined.expect("bounded suite workers are never aborted while joining");
        per_task[task_idx].push((trial_idx, outcome));
        if let Some((task_idx, trial_idx)) = jobs.next() {
            spawn_trial_worker(&mut workers, &run_trial, task_idx, trial_idx);
        }
    }

    per_task
        .into_iter()
        .map(|mut outcomes| {
            outcomes.sort_unstable_by_key(|(trial_idx, _)| *trial_idx);
            outcomes.into_iter().map(|(_, outcome)| outcome).collect()
        })
        .collect()
}

fn spawn_trial_worker<F, Fut>(
    workers: &mut JoinSet<(usize, usize, TrialOutcome)>,
    run_trial: &F,
    task_idx: usize,
    trial_idx: usize,
) where
    F: Fn(usize, usize) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = TrialOutcome> + Send + 'static,
{
    let run_trial = run_trial.clone();
    workers.spawn(async move {
        let result = AssertUnwindSafe(async move { run_trial(task_idx, trial_idx).await })
            .catch_unwind()
            .await;
        let outcome =
            result.unwrap_or_else(|_| TrialOutcome::failed("trial worker panicked".to_string(), 0));
        (task_idx, trial_idx, outcome)
    });
}

/// Aggregate per-task outcomes into a suite report. Outcome order is already
/// restored to trial order by [`run_bounded_trials`].
pub(crate) fn aggregate_trial_outcomes(
    task_ids: &[String],
    per_task: Vec<Vec<TrialOutcome>>,
    k: usize,
) -> EvalSuiteReport {
    let cases: Vec<EvalCaseReport> = task_ids
        .iter()
        .zip(&per_task)
        .map(|(id, outcomes)| aggregate_case(id, outcomes, k))
        .collect();

    let mean_pass_at_1 = mean(&cases.iter().map(|c| c.pass_at_1).collect::<Vec<_>>());
    let mean_pass_at_k = mean(&cases.iter().map(|c| c.pass_at_k).collect::<Vec<_>>());
    let mean_pass_hat_k = mean(&cases.iter().map(|c| c.pass_hat_k).collect::<Vec<_>>());

    EvalSuiteReport {
        k,
        cases,
        mean_pass_at_1,
        mean_pass_at_k,
        mean_pass_hat_k,
    }
}

fn fmt_pct(value: f64) -> String {
    format!("{:.2}%", value * 100.0)
}

fn escape_md(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

/// Render an [`EvalSuiteReport`] as a Markdown leaderboard, ranked by
/// `pass@k` (descending), then `pass^k` (descending), then task id.
pub fn render_markdown_report(report: &EvalSuiteReport) -> String {
    let mut ranked: Vec<&EvalCaseReport> = report.cases.iter().collect();
    ranked.sort_by(|a, b| {
        b.pass_at_k
            .partial_cmp(&a.pass_at_k)
            .unwrap_or(Ordering::Equal)
            .then_with(|| {
                b.pass_hat_k
                    .partial_cmp(&a.pass_hat_k)
                    .unwrap_or(Ordering::Equal)
            })
            .then_with(|| a.task_id.cmp(&b.task_id))
    });

    let mut out = String::new();
    out.push_str("# Athena Eval Suite Report\n\n");
    out.push_str(&format!("- **Trials per task (k)**: {}\n", report.k));
    out.push_str(&format!(
        "- **Generated**: {}\n",
        Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
    ));
    out.push_str(&format!("- **Tasks**: {}\n", report.cases.len()));
    out.push_str(&format!(
        "- **mean pass@1**: {}\n",
        fmt_pct(report.mean_pass_at_1)
    ));
    out.push_str(&format!(
        "- **mean pass@k**: {}\n",
        fmt_pct(report.mean_pass_at_k)
    ));
    out.push_str(&format!(
        "- **mean pass^k**: {}\n",
        fmt_pct(report.mean_pass_hat_k)
    ));
    out.push_str(
        "\n> `pass@k` = unbiased `1 - C(n-c, k)/C(n, k)` estimator (probability of at least\n\
         > one success in k samples); `pass^k` = `(c/n)^k` (probability **every** one of k\n\
         > consecutive trials succeeds — the strict production reliability metric).\n\n",
    );
    out.push_str("## Leaderboard\n\n");
    out.push_str("| Rank | Task | Trials | Successes | pass@1 | pass@k | pass^k | Avg ms |\n");
    out.push_str("|---:|---|---:|---:|---:|---:|---:|---:|\n");
    for (rank, case) in ranked.iter().enumerate() {
        out.push_str(&format!(
            "| {} | `{}` | {} | {} | {} | {} | {} | {} |\n",
            rank + 1,
            escape_md(&case.task_id),
            case.trials,
            case.successes,
            fmt_pct(case.pass_at_1),
            fmt_pct(case.pass_at_k),
            fmt_pct(case.pass_hat_k),
            case.avg_duration_ms,
        ));
    }
    if !ranked.is_empty() {
        out.push_str("\n## Failure reasons\n\n");
        let any = ranked.iter().any(|c| !c.failure_reasons.is_empty());
        if any {
            for case in ranked.iter().filter(|c| !c.failure_reasons.is_empty()) {
                out.push_str(&format!("### `{}`\n\n", escape_md(&case.task_id)));
                for reason in &case.failure_reasons {
                    out.push_str(&format!("- {}\n", escape_md(reason)));
                }
                out.push('\n');
            }
        } else {
            out.push_str("_All trials passed — no failures recorded._\n");
        }
    }
    out
}

/// Load a suite definition from JSON. Accepts either a bare array of
/// [`EvalTaskSpec`]s or an object `{"tasks": [...]}`; empty suites are
/// rejected. Per task:
///
/// * `id` is optional and defaults to `task-{idx+1}` (1-based position);
/// * `timeout_secs` is optional and defaults to `300`;
/// * `prompt` and the assertion shape stay strictly required.
///
/// Assertion tags follow the contract's serde `type` tags: `exit_code_zero`,
/// `file_contains`, `file_exists`, `response_contains`.
///
/// `timeout_secs` defaults to [`DEFAULT_TASK_TIMEOUT_SECS`] when absent; an
/// explicit `timeout_secs: 0` is treated as *unset* (a mistyped budget) and
/// normalized to the same default — a 0s wall clock would expire before
/// `create_session` even starts. The runtime additionally clamps every
/// budget to [`MIN_TRIAL_TIMEOUT_SECS`].
pub fn parse_suite_json(raw: &str) -> Result<Vec<EvalTaskSpec>, AthenaError> {
    let task_items = suite_task_items(raw)?;
    let mut tasks = Vec::with_capacity(task_items.len());
    for (idx, item) in task_items.into_iter().enumerate() {
        let Value::Object(mut map) = item else {
            return Err(AthenaError::Config(format!(
                "task at index {idx} must be a JSON object"
            )));
        };
        map.entry("id".to_string())
            .or_insert_with(|| Value::String(format!("task-{}", idx + 1)));
        map.entry("timeout_secs".to_string())
            .or_insert(Value::from(DEFAULT_TASK_TIMEOUT_SECS));
        let mut task: EvalTaskSpec = serde_json::from_value(Value::Object(map))?;
        if task.timeout_secs == 0 {
            task.timeout_secs = DEFAULT_TASK_TIMEOUT_SECS;
        }
        tasks.push(task);
    }
    Ok(tasks)
}

/// Extract the raw task JSON items from a suite document: either a bare
/// array or an object `{"tasks": [...]}`. Empty suites are rejected. Shared
/// by [`parse_suite_json`] and the extended suite parser.
pub(crate) fn suite_task_items(raw: &str) -> Result<Vec<Value>, AthenaError> {
    let mut value: Value = serde_json::from_str(raw)?;
    let task_items = match value {
        Value::Array(items) => items,
        Value::Object(ref map) if map.contains_key("tasks") => match value["tasks"].take() {
            Value::Array(items) => items,
            other => {
                return Err(AthenaError::Config(format!(
                    "`tasks` must be an array, got: {other}"
                )));
            }
        },
        _ => {
            return Err(AthenaError::Config(
                "suite JSON must be a task array or an object with a `tasks` field".to_string(),
            ));
        }
    };
    if task_items.is_empty() {
        return Err(AthenaError::Config(
            "suite JSON contains no tasks".to_string(),
        ));
    }
    Ok(task_items)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{EvalAssertion, HarnessSession, SessionSummary};

    fn trial(passed: bool, duration_ms: u64, reason: Option<&str>) -> TrialOutcome {
        TrialOutcome {
            passed,
            duration_ms,
            failure_reason: reason.map(str::to_string),
            input_tokens: 0,
            output_tokens: 0,
            cached_tokens: 0,
            cost_usd: 0.0,
            tool_calls: 0,
            tool_errors: 0,
        }
    }

    #[test]
    fn aggregate_case_computes_metrics() {
        let outcomes = vec![
            trial(true, 10, None),
            trial(false, 20, Some("boom")),
            trial(false, 30, Some("boom")),
            trial(true, 40, None),
        ];
        let case = aggregate_case("task-a", &outcomes, 4);
        assert_eq!(case.task_id, "task-a");
        assert_eq!(case.trials, 4);
        assert_eq!(case.successes, 2);
        assert!((case.pass_at_1 - 0.5).abs() < 1e-12);
        // 1 - C(2, 4)/C(4, 4): n - c = 2 < k = 4 => certainty.
        assert!((case.pass_at_k - 1.0).abs() < 1e-12);
        assert!((case.pass_hat_k - 0.0625).abs() < 1e-12);
        assert_eq!(case.avg_duration_ms, 25);
        assert_eq!(case.failure_reasons, vec!["boom".to_string()]);
    }

    #[test]
    fn aggregate_case_dedupes_and_caps_failure_reasons() {
        let outcomes: Vec<TrialOutcome> = (0..30)
            .map(|i| trial(false, 1, Some(&format!("reason-{}", i % 3))))
            .collect();
        let case = aggregate_case("task-b", &outcomes, 30);
        assert_eq!(case.failure_reasons.len(), 3);
    }

    #[test]
    fn aggregate_case_averages_durations_in_u128() {
        // Saturated durations must not overflow the sum (u64 math would
        // panic in debug builds here).
        let outcomes = vec![trial(true, u64::MAX, None), trial(true, 1, None)];
        let case = aggregate_case("task-overflow", &outcomes, 1);
        let expected = u64::try_from((u64::MAX as u128 + 1).div_ceil(2))
            .expect("average of two u64s fits u64");
        assert_eq!(case.avg_duration_ms, expected);
    }

    #[tokio::test]
    async fn cancelling_bounded_trials_drops_active_work_and_never_starts_queued_jobs() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        struct DropCounter(Arc<AtomicUsize>);
        impl Drop for DropCounter {
            fn drop(&mut self) {
                self.0.fetch_add(1, AtomicOrdering::SeqCst);
            }
        }

        let started = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let run_trial = {
            let started = Arc::clone(&started);
            let dropped = Arc::clone(&dropped);
            move |_, _| {
                let started = Arc::clone(&started);
                let dropped = Arc::clone(&dropped);
                async move {
                    started.fetch_add(1, AtomicOrdering::SeqCst);
                    let _guard = DropCounter(dropped);
                    std::future::pending::<TrialOutcome>().await
                }
            }
        };

        let suite = tokio::spawn(run_bounded_trials(1, 8, 2, run_trial));
        tokio::time::timeout(Duration::from_secs(5), async {
            while started.load(AtomicOrdering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both bounded workers should start");
        assert_eq!(started.load(AtomicOrdering::SeqCst), 2);

        suite.abort();
        assert!(suite.await.expect_err("suite was aborted").is_cancelled());
        tokio::time::timeout(Duration::from_secs(5), async {
            while dropped.load(AtomicOrdering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the suite should cancel active workers");
        assert_eq!(
            started.load(AtomicOrdering::SeqCst),
            2,
            "queued jobs must never start"
        );
        assert_eq!(
            dropped.load(AtomicOrdering::SeqCst),
            2,
            "active jobs must be dropped"
        );
    }

    fn text_delta(delta: &str) -> HarnessEvent {
        HarnessEvent::StreamDelta {
            session_id: "t".to_string(),
            delta: StreamDelta::TextDelta {
                delta: delta.to_string(),
            },
            timestamp: Utc::now(),
        }
    }

    fn assistant_turn(text: &str) -> HarnessEvent {
        HarnessEvent::TurnAppended {
            session_id: "t".to_string(),
            turn: athena_contract::ConversationTurn {
                id: "turn".to_string(),
                parent_id: None,
                role: TurnRole::Assistant,
                blocks: vec![ContentBlock::Text {
                    text: text.to_string(),
                    cache_control: None,
                }],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            },
            timestamp: Utc::now(),
        }
    }

    #[test]
    fn transcript_capture_keeps_delta_only_streams() {
        let mut capture = TranscriptCapture::default();
        capture.record(&text_delta("hel"));
        capture.record(&text_delta("lo "));
        capture.record(&text_delta("world"));
        assert_eq!(capture.transcript(), "hello world");
    }

    #[test]
    fn transcript_capture_keeps_turn_only_streams() {
        let mut capture = TranscriptCapture::default();
        capture.record(&assistant_turn("turn text"));
        assert_eq!(capture.transcript(), "turn text");
    }

    #[test]
    fn transcript_capture_dedupes_delta_plus_turn_double_emission() {
        // Real kernels emit the same text as deltas AND a final turn: the
        // transcript must contain it exactly once (never "DONEDONE").
        let mut capture = TranscriptCapture::default();
        capture.record(&text_delta("DONE"));
        capture.record(&assistant_turn("DONE"));
        assert_eq!(capture.transcript(), "DONE");
        assert!(!capture.transcript().contains("DONEDONE"));
    }

    #[test]
    fn transcript_capture_joins_multiple_turns_with_newlines() {
        let mut capture = TranscriptCapture::default();
        capture.record(&assistant_turn("first"));
        capture.record(&text_delta("second"));
        capture.record(&assistant_turn("second"));
        capture.record(&text_delta(" third (deltas only, no turn)"));
        assert_eq!(
            capture.transcript(),
            "first\nsecond\n third (deltas only, no turn)"
        );
    }

    #[test]
    fn transcript_capture_tool_only_turns_do_not_truncate_stream() {
        // A tool-call-only assistant turn (no text blocks) must not retire
        // the in-flight streamed buffer.
        let mut capture = TranscriptCapture::default();
        capture.record(&text_delta("streaming still"));
        capture.record(&HarnessEvent::TurnAppended {
            session_id: "t".to_string(),
            turn: athena_contract::ConversationTurn {
                id: "tool-turn".to_string(),
                parent_id: None,
                role: TurnRole::Assistant,
                blocks: vec![ContentBlock::ToolUse {
                    id: "call-1".to_string(),
                    name: "shell".to_string(),
                    args: serde_json::json!({"command": "ls"}),
                }],
                created_at: Utc::now(),
                pinned: false,
                folded_into_turn_id: None,
            },
            timestamp: Utc::now(),
        });
        assert_eq!(capture.transcript(), "streaming still");
    }

    #[test]
    fn transcript_capture_starts_empty() {
        let capture = TranscriptCapture::default();
        assert!(capture.is_empty());
        assert_eq!(capture.transcript(), "");
        assert_eq!(capture.input_tokens(), 0);
        assert_eq!(capture.output_tokens(), 0);
        assert_eq!(capture.cached_input_tokens(), 0);
        assert_eq!(capture.cost_usd(), 0.0);
        assert_eq!(capture.tool_calls(), 0);
        assert_eq!(capture.tool_errors(), 0);
    }

    fn usage_delta(input: u64, output: u64, cached: u64, cost: f64) -> HarnessEvent {
        HarnessEvent::StreamDelta {
            session_id: "t".to_string(),
            delta: StreamDelta::Usage {
                input_tokens: input,
                output_tokens: output,
                cached_input_tokens: cached,
                cost_usd: cost,
            },
            timestamp: Utc::now(),
        }
    }

    fn tool_started_event(call_id: &str) -> HarnessEvent {
        HarnessEvent::ToolStarted {
            session_id: "t".to_string(),
            call_id: call_id.to_string(),
            tool_name: "shell".to_string(),
            timestamp: Utc::now(),
        }
    }

    fn tool_completed_event(call_id: &str, is_error: bool) -> HarnessEvent {
        HarnessEvent::ToolCompleted {
            session_id: "t".to_string(),
            call_id: call_id.to_string(),
            tool_name: "shell".to_string(),
            is_error,
            duration_ms: 5,
            timestamp: Utc::now(),
        }
    }

    #[test]
    fn transcript_capture_accumulates_usage_and_tool_telemetry() {
        // Usage deltas are per-response reports: totals accumulate across the
        // trial. Tool calls count `ToolStarted`; errors count only
        // `ToolCompleted` events flagged `is_error`.
        let mut capture = TranscriptCapture::default();
        capture.record(&usage_delta(100, 20, 60, 0.01));
        capture.record(&usage_delta(50, 30, 10, 0.005));
        capture.record(&tool_started_event("call-1"));
        capture.record(&tool_started_event("call-2"));
        capture.record(&tool_started_event("call-3"));
        capture.record(&tool_completed_event("call-1", false));
        capture.record(&tool_completed_event("call-2", true));
        capture.record(&tool_started_event("call-4"));
        capture.record(&text_delta("done"));

        assert_eq!(capture.input_tokens(), 150);
        assert_eq!(capture.output_tokens(), 50);
        assert_eq!(capture.cached_input_tokens(), 70);
        assert!((capture.cost_usd() - 0.015).abs() < 1e-12);
        assert_eq!(capture.tool_calls(), 4);
        assert_eq!(capture.tool_errors(), 1);

        let telemetry = TrialTelemetry::from(&capture);
        assert_eq!(telemetry.input_tokens, 150);
        assert_eq!(telemetry.cached_tokens, 70);
        assert_eq!(telemetry.tool_calls, 4);
        assert_eq!(telemetry.tool_errors, 1);
    }

    #[test]
    fn outcome_carries_capture_telemetry_into_trial_outcome() {
        let started = Instant::now();
        let mut capture = TranscriptCapture::default();
        capture.record(&usage_delta(7, 3, 2, 0.25));
        capture.record(&tool_started_event("call-1"));
        capture.record(&tool_completed_event("call-1", true));

        let passed = outcome(started, None, Some(&capture));
        assert!(passed.passed);
        assert_eq!(passed.input_tokens, 7);
        assert_eq!(passed.output_tokens, 3);
        assert_eq!(passed.cached_tokens, 2);
        assert!((passed.cost_usd - 0.25).abs() < 1e-12);
        assert_eq!(passed.tool_calls, 1);
        assert_eq!(passed.tool_errors, 1);

        // Early failure paths (no capture) must still carry zeroed telemetry.
        let failed = outcome(started, Some("boom".to_string()), None);
        assert!(!failed.passed);
        assert_eq!(failed.tool_calls, 0);
        assert_eq!(failed.cost_usd, 0.0);
    }

    #[test]
    fn parse_suite_json_normalizes_zero_timeout_to_default() {
        let raw = r#"[
            {"id": "zero-budget", "prompt": "p", "timeout_secs": 0},
            {"id": "explicit", "prompt": "p", "timeout_secs": 7}
        ]"#;
        let tasks = parse_suite_json(raw).expect("parse");
        // `timeout_secs: 0` would expire before create_session even starts;
        // it is treated as unset and normalized to the default budget.
        assert_eq!(tasks[0].timeout_secs, DEFAULT_TASK_TIMEOUT_SECS);
        assert_eq!(tasks[1].timeout_secs, 7);
    }

    #[test]
    fn parse_suite_json_accepts_array_and_object_forms() {
        let array_json = r#"[
            {
                "id": "fix-parse-bug",
                "prompt": "Fix the parse bug in lib.rs so grep passes.",
                "seed_files": {"lib.rs": "TODO"},
                "assertions": [
                    {"type": "exit_code_zero", "command": "grep -q 42 lib.rs"},
                    {"type": "file_exists", "path": "out/answer.txt"},
                    {"type": "file_contains", "path": "out/answer.txt", "needle": "42"},
                    {"type": "response_contains", "needle": "fixed"}
                ],
                "timeout_secs": 300
            }
        ]"#;
        let tasks = parse_suite_json(array_json).expect("array form");
        assert_eq!(tasks.len(), 1);
        let task = &tasks[0];
        assert_eq!(task.id, "fix-parse-bug");
        assert_eq!(task.timeout_secs, 300);
        assert_eq!(task.seed_files.len(), 1);
        assert_eq!(task.assertions.len(), 4);
        assert!(matches!(
            task.assertions[0],
            EvalAssertion::ExitCodeZero { .. }
        ));

        let object_json = r#"{"tasks": [{"id": "t2", "prompt": "p", "timeout_secs": 5}]}"#;
        let tasks = parse_suite_json(object_json).expect("object form");
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].id, "t2");
        // Defaults kick in: no seed files, no assertions.
        assert!(tasks[0].seed_files.is_empty());
        assert!(tasks[0].assertions.is_empty());
    }

    #[test]
    fn parse_suite_json_rejects_malformed_input() {
        assert!(parse_suite_json("not json at all").is_err());
        assert!(parse_suite_json(r#"{"nope": []}"#).is_err());
        assert!(parse_suite_json(r#"{"tasks": "not-an-array"}"#).is_err());
        // Empty suites are rejected in both forms.
        assert!(parse_suite_json("[]").is_err());
        assert!(parse_suite_json(r#"{"tasks": []}"#).is_err());
        // Non-object task entries are rejected.
        assert!(parse_suite_json(r#"["just a string"]"#).is_err());
        // Missing required fields.
        assert!(parse_suite_json(r#"[{"id": "x"}]"#).is_err());
        // Unknown assertion type tag.
        assert!(parse_suite_json(
            r#"[{"id": "x", "prompt": "p", "timeout_secs": 1, "assertions": [{"type": "magic"}]}]"#
        )
        .is_err());
    }

    #[test]
    fn parse_suite_json_applies_id_and_timeout_defaults() {
        let raw = r#"[
            {"prompt": "first"},
            {"prompt": "second", "id": "named", "timeout_secs": 42}
        ]"#;
        let tasks = parse_suite_json(raw).expect("defaults");
        assert_eq!(tasks.len(), 2);
        // 1-based positional id defaults.
        assert_eq!(tasks[0].id, "task-1");
        assert_eq!(tasks[0].timeout_secs, 300);
        // Explicit values are preserved; missing timeout defaults.
        assert_eq!(tasks[1].id, "named");
        assert_eq!(tasks[1].timeout_secs, 42);
        assert!(tasks[0].seed_files.is_empty());
        assert!(tasks[0].assertions.is_empty());

        // Same defaults through the object form.
        let tasks = parse_suite_json(r#"{"tasks": [{"prompt": "p"}]}"#).expect("object defaults");
        assert_eq!(tasks[0].id, "task-1");
        assert_eq!(tasks[0].timeout_secs, 300);
    }

    #[test]
    fn markdown_report_renders_leaderboard_in_ranked_order() {
        let report = EvalSuiteReport {
            k: 4,
            cases: vec![
                EvalCaseReport {
                    task_id: "flaky-agent".to_string(),
                    trials: 4,
                    successes: 2,
                    pass_at_1: 0.5,
                    pass_at_k: 0.875,
                    pass_hat_k: 0.25,
                    avg_duration_ms: 120,
                    failure_reasons: vec!["assertion failed (response_contains)".to_string()],
                },
                EvalCaseReport {
                    task_id: "solid|agent".to_string(),
                    trials: 4,
                    successes: 4,
                    pass_at_1: 1.0,
                    pass_at_k: 1.0,
                    pass_hat_k: 1.0,
                    avg_duration_ms: 80,
                    failure_reasons: vec![],
                },
            ],
            mean_pass_at_1: 0.75,
            mean_pass_at_k: 0.9375,
            mean_pass_hat_k: 0.625,
        };
        let md = render_markdown_report(&report);
        assert!(md.contains("# Athena Eval Suite Report"));
        assert!(md.contains("**Trials per task (k)**: 4"));
        assert!(md.contains("**mean pass@1**: 75.00%"));
        assert!(md.contains("**mean pass@k**: 93.75%"));
        assert!(md.contains("**mean pass^k**: 62.50%"));
        // Ranking: solid agent (pass@k 1.0) is Rank 1, flaky is Rank 2.
        let solid_rank = md.find("| 1 | `solid\\|agent` |").expect("solid rank 1");
        let flaky_rank = md.find("| 2 | `flaky-agent` |").expect("flaky rank 2");
        assert!(solid_rank < flaky_rank);
        assert!(md.contains("| 100.00% | 100.00% | 100.00% | 80 |"));
        assert!(md.contains("| 50.00% | 87.50% | 25.00% | 120 |"));
        // Pipe in the task id is escaped.
        assert!(!md.contains("| `solid|agent` |"));
        assert!(md.contains("assertion failed (response_contains)"));
    }

    #[test]
    fn markdown_report_handles_empty_suite() {
        let report = EvalSuiteReport {
            k: 1,
            cases: vec![],
            mean_pass_at_1: 0.0,
            mean_pass_at_k: 0.0,
            mean_pass_hat_k: 0.0,
        };
        let md = render_markdown_report(&report);
        assert!(md.contains("**Tasks**: 0"));
        assert!(md.contains("**mean pass@1**: 0.00%"));
        assert!(!md.contains("## Failure reasons"));
    }

    #[tokio::test]
    async fn execute_suite_with_no_tasks_returns_empty_report() {
        struct NullKernel;
        #[async_trait::async_trait]
        impl HarnessKernel for NullKernel {
            async fn create_session(
                &self,
                _cwd: std::path::PathBuf,
                _target: ModelTarget,
            ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
                Err(AthenaError::Cancelled)
            }
            async fn resume_session(
                &self,
                _session_id: &str,
            ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
                Err(AthenaError::Cancelled)
            }
            async fn search_sessions(
                &self,
                _query: &str,
            ) -> Result<Vec<SessionSummary>, AthenaError> {
                Ok(Vec::new())
            }
        }
        let report = execute_suite(Arc::new(NullKernel), vec![], 4, 8)
            .await
            .expect("empty suite");
        assert_eq!(report.k, 4);
        assert!(report.cases.is_empty());
        assert_eq!(report.mean_pass_at_1, 0.0);
    }
}
