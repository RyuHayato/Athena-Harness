//! Deterministic `pass@k` and `pass^k` harness benchmark & assertion grading engine (`athena-eval`).
//!
//! Exclusive write lease: **Wave-3 Agent 4**.
//! Keep `AthenaEvalRunner` and `AthenaEvalRunner::new()` intact so `athena-app` links cleanly.
//!
//! Layered architecture:
//!
//! * [`metrics`] — exact unbiased `pass@k` (`1 - C(n-c,k)/C(n,k)`) and strict
//!   production-reliability `pass^k` (`(c/n)^k`) estimators.
//! * [`shell`] — bounded OS shell execution (null stdin, bounded kills,
//!   bounded post-EOF pipe drains).
//! * [`sandbox`] — hermetic per-`(task, trial)` `TempDir` sandboxes with
//!   strict seed-path validation, seed materialization and a best-effort
//!   local git baseline.
//! * [`grader`] — deterministic reality-assertion grading: exit codes, bytes
//!   on disk, and transcript substrings; model claims are never trusted.
//! * [`runner`] — trial/suite orchestration (semaphore-throttled), transcript
//!   capture, report aggregation, Markdown leaderboard rendering and JSON
//!   suite loading.

pub mod grader;
pub mod metrics;
pub mod runner;
pub mod sandbox;
pub mod shell;

use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, EvalEngine, EvalSuiteReport, EvalTaskSpec, HarnessKernel,
};

pub use crate::grader::{
    describe_assertion, grade_assertions, grade_assertions_with_timeout, AssertionOutcome,
    DEFAULT_GRADER_COMMAND_TIMEOUT,
};
pub use crate::metrics::{mean, pass_hat_k, unbiased_pass_at_k};
pub use crate::runner::{
    execute_suite, parse_suite_json, render_markdown_report, run_single_trial, TranscriptCapture,
    TrialOutcome, MAX_CONCURRENCY_CAP, MAX_FAILURE_REASONS,
};
pub use crate::sandbox::{
    seed_manifest_digest, strip_verbatim_prefix, validate_rel_path, TrialSandbox, GIT_STEP_TIMEOUT,
};
pub use crate::shell::{os_shell_argv, run_shell_bounded, shell_command, ShellOutcome};

/// The suite runner wired into `athena-app`. Stateless; safe to share.
#[derive(Default)]
pub struct AthenaEvalRunner;

impl AthenaEvalRunner {
    pub fn new() -> Self {
        Self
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
}
