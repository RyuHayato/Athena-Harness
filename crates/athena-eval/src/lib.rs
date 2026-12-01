//! Deterministic `pass@k` and `pass^k` harness benchmark & assertion grading engine (`athena-eval`).
//!
//! Exclusive write lease: **Wave-4 Agent 4**.
//! Keep `AthenaEvalRunner` and `AthenaEvalRunner::new()` intact so `athena-app` links cleanly.
//!
//! Layered architecture:
//!
//! * [`metrics`] — exact unbiased `pass@k` (`1 - C(n-c,k)/C(n,k)`, computed
//!   in log space) and strict production-reliability `pass^k` (`(c/n)^k`)
//!   estimators.
//! * [`shell`] — bounded OS shell execution (null stdin, process-tree kills,
//!   wall- and memory-bounded post-EOF pipe drains).
//! * [`sandbox`] — hermetic per-`(task, trial)` `TempDir` sandboxes with
//!   strict seed-path validation (traversal, colons, control chars, Windows
//!   reserved device names, symlink escapes), seed materialization and a
//!   hermetic best-effort local git baseline.
//! * [`grader`] — deterministic reality-assertion grading: exit codes, bytes
//!   on disk (read-capped), and transcript substrings; model claims are never
//!   trusted.
//! * [`runner`] — trial/suite orchestration (semaphore-throttled, approval
//!   auto-resolution inside the disposable sandbox), deduplicated transcript
//!   capture, report aggregation, Markdown leaderboard rendering and JSON
//!   suite loading.

pub mod arena;
pub mod extended_grader;
pub mod grader;
pub mod metrics;
pub mod paired_experiment;
pub mod recorder;
pub mod runner;
pub mod sandbox;
pub mod shell;

use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    ApprovalPolicy, AthenaError, EvalEngine, EvalSuiteOptions, EvalSuiteReport, EvalTaskSpec,
    HarnessKernel,
};

pub use crate::arena::{
    compare_suites, flake_index, render_arena_markdown, SuiteComparisonReport, TaskComparison,
    DEFAULT_FLAKY_THRESHOLD,
};
pub use crate::extended_grader::{
    describe_extended_assertion, execute_extended_suite, grade_extended_assertions,
    parse_extended_assertion, parse_extended_suite_json, ExtendedAssertion, ExtendedTaskSpec,
};
pub use crate::grader::{
    describe_assertion, grade_assertions, grade_assertions_with_timeout, AssertionOutcome,
    DEFAULT_GRADER_COMMAND_TIMEOUT, MAX_GRADED_FILE_BYTES,
};
pub use crate::recorder::{execute_suite_with_artifacts, sanitize_task_id, EvalArtifactConfig};
pub use crate::metrics::{mean, pass_hat_k, unbiased_pass_at_k};
pub use crate::runner::{
    execute_suite, execute_suite_with_options, parse_suite_json, render_markdown_report,
    run_single_trial, run_single_trial_with_options, EvalRunOptions, TranscriptCapture,
    TrialOutcome, TrialTelemetry, DEFAULT_TASK_TIMEOUT_SECS, MAX_CONCURRENCY_CAP,
    MAX_FAILURE_REASONS, MIN_TRIAL_TIMEOUT_SECS,
};
pub use crate::sandbox::{
    seed_manifest_digest, strip_verbatim_prefix, validate_rel_path, TrialSandbox, GIT_STEP_TIMEOUT,
};
pub use crate::shell::{
    os_shell_argv, run_shell_bounded, shell_command, ShellOutcome, KILL_TREE_TIMEOUT,
    MAX_CAPTURE_BYTES, PIPE_DRAIN_TIMEOUT,
};

/// The suite runner wired into `athena-app`. Stateless; safe to share.
#[derive(Default)]
pub struct AthenaEvalRunner;

impl AthenaEvalRunner {
    pub fn new() -> Self {
        Self
    }

    /// Execute a suite with explicit [`EvalRunOptions`] (`trials >= k` for a
    /// true low-variance unbiased `pass@k`, optional approval policy).
    pub async fn execute_suite_with_options(
        &self,
        kernel: Arc<dyn HarnessKernel>,
        tasks: Vec<EvalTaskSpec>,
        options: EvalRunOptions,
    ) -> Result<EvalSuiteReport, AthenaError> {
        runner::execute_suite_with_options(kernel, tasks, options).await
    }

    /// Execute an extended suite ([`ExtendedTaskSpec`]s): contract assertions
    /// grade as usual, extended assertions additionally see the live
    /// [`TrialSandbox`] (git worktree, JSON pointers, regex files) and the
    /// per-trial [`TrialTelemetry`] (tool-call, cost and error budgets).
    pub async fn execute_extended_suite(
        &self,
        kernel: Arc<dyn HarnessKernel>,
        tasks: Vec<ExtendedTaskSpec>,
        options: EvalRunOptions,
    ) -> Result<EvalSuiteReport, AthenaError> {
        extended_grader::execute_extended_suite(kernel, tasks, options).await
    }

    /// Execute a suite with per-trial artifact recording (see
    /// [`recorder`]): `summary.json`, `transcript.txt` and `workspace.patch`
    /// bundles under `artifacts.artifact_dir`, one per `(task, trial)`.
    pub async fn execute_suite_with_artifacts(
        &self,
        kernel: Arc<dyn HarnessKernel>,
        tasks: Vec<EvalTaskSpec>,
        options: EvalRunOptions,
        artifacts: &EvalArtifactConfig,
    ) -> Result<EvalSuiteReport, AthenaError> {
        recorder::execute_suite_with_artifacts(kernel, tasks, options, artifacts).await
    }
}

#[async_trait]
impl EvalEngine for AthenaEvalRunner {
    async fn run_suite(
        &self,
        kernel: Arc<dyn HarnessKernel>,
        tasks: Vec<EvalTaskSpec>,
        k: usize,
        max_concurrency: usize,
    ) -> Result<EvalSuiteReport, AthenaError> {
        runner::execute_suite(kernel, tasks, k, max_concurrency).await
    }

    async fn run_suite_with_options(
        &self,
        kernel: Arc<dyn HarnessKernel>,
        tasks: Vec<EvalTaskSpec>,
        options: EvalSuiteOptions,
    ) -> Result<EvalSuiteReport, AthenaError> {
        let run_options = EvalRunOptions {
            k: options.k,
            trials: options.trials.unwrap_or(options.k).max(options.k),
            max_concurrency: options.max_concurrency,
            auto_approve: options.approval_policy == ApprovalPolicy::AutoAllow,
        };
        runner::execute_suite_with_options(kernel, tasks, run_options).await
    }
}
