//! Trial & suite execution: isolated sandboxed agent runs, transcript
//! capture, metric aggregation, and report/serialization utilities.

use std::cmp::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use athena_contract::{
    AthenaError, ContentBlock, EvalCaseReport, EvalSuiteReport, EvalTaskSpec, HarnessEvent,
    HarnessKernel, ModelTarget, StreamDelta, TaskPhase, TurnRole,
};
use chrono::{SecondsFormat, Utc};
use futures::StreamExt;
use serde_json::Value;
use tokio::sync::Semaphore;

use crate::grader;
use crate::metrics::{mean, pass_hat_k, unbiased_pass_at_k};
use crate::sandbox::TrialSandbox;

/// Hard ceiling for suite parallelism (protects against absurd configurations
/// and OS process storms).
pub const MAX_CONCURRENCY_CAP: usize = 32;

/// Maximum distinct failure reasons retained per `EvalCaseReport`.
pub const MAX_FAILURE_REASONS: usize = 10;

/// Outcome of a single `(task, trial_idx)` run.
#[derive(Debug, Clone)]
pub struct TrialOutcome {
    pub passed: bool,
    pub duration_ms: u64,
    pub failure_reason: Option<String>,
}

impl TrialOutcome {
    fn failed(reason: String, duration_ms: u64) -> Self {
        Self { passed: false, duration_ms, failure_reason: Some(reason) }
    }
}

/// Captures the final assistant transcript from a session event stream:
/// streamed `TextDelta` events plus any assistant `TurnAppended` text blocks.
#[derive(Default)]
pub struct TranscriptCapture {
    text: String,
}

impl TranscriptCapture {
    pub fn record(&mut self, event: &HarnessEvent) {
        match event {
            HarnessEvent::StreamDelta {
                delta: StreamDelta::TextDelta { delta },
                ..
            } => self.text.push_str(delta),
            HarnessEvent::TurnAppended { turn, .. } if turn.role == TurnRole::Assistant => {
                for block in &turn.blocks {
                    if let ContentBlock::Text { text, .. } = block {
                        self.text.push_str(text);
                    }
                }
            }
            _ => {}
        }
    }

    pub fn transcript(&self) -> &str {
        &self.text
    }
}

fn outcome(started: Instant, failure: Option<String>) -> TrialOutcome {
    TrialOutcome {
        passed: failure.is_none(),
        duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        failure_reason: failure,
    }
}

/// Run one isolated trial of `task` in its own fresh sandbox:
///
/// 1. create a fresh `tempfile::TempDir` sandbox,
/// 2. validate + materialize `seed_files`,
/// 3. best-effort local git baseline,
/// 4. `kernel.create_session(..)` + `submit_prompt(..)` under a hard
///    `tokio::time::timeout` of `task.timeout_secs.max(1)` seconds,
/// 5. grade every [`athena_contract::EvalAssertion`] against **real** sandbox
///    state and the captured assistant transcript.
pub async fn run_single_trial(
    kernel: Arc<dyn HarnessKernel>,
    task: Arc<EvalTaskSpec>,
    trial_idx: usize,
) -> TrialOutcome {
    let started = Instant::now();
    let trial_id = format!("{}::trial-{trial_idx}-{}", task.id, uuid::Uuid::new_v4().simple());
    tracing::debug!(trial_id = %trial_id, "trial starting");

    let sandbox = match TrialSandbox::create().await {
        Ok(sandbox) => sandbox,
        Err(err) => return outcome(started, Some(format!("sandbox creation failed: {err}"))),
    };

    if let Err(err) = sandbox.materialize_seeds(&task.seed_files).await {
        return outcome(started, Some(format!("seed materialization failed: {err}")));
    }
    // Baseline is best-effort; a missing git binary never fails the trial.
    let _ = sandbox.init_git_baseline().await;

    let target: ModelTarget = task
        .target
        .clone()
        .unwrap_or_else(ModelTarget::gpt_6_1_sol_default);
    let timeout = Duration::from_secs(task.timeout_secs.max(1));

    let run = {
        let sandbox_root = sandbox.root().to_path_buf();
        let prompt = task.prompt.clone();
        let kernel = Arc::clone(&kernel);
        async move {
            let session = kernel.create_session(sandbox_root, target).await?;
            let mut stream = session.submit_prompt(prompt, TaskPhase::Implement).await?;
            let mut capture = TranscriptCapture::default();
            while let Some(event) = stream.next().await {
                match event {
                    Ok(event) => capture.record(&event),
                    Err(err) => return Err(err),
                }
            }
            Ok(std::mem::take(&mut capture.text))
        }
    };

    let transcript = match tokio::time::timeout(timeout, run).await {
        Err(_elapsed) => {
            return outcome(
                started,
                Some(format!("trial timed out after {}s", timeout.as_secs())),
            );
        }
        Ok(Err(err)) => return outcome(started, Some(format!("session error: {err}"))),
        Ok(Ok(transcript)) => transcript,
    };

    // A task that budgets T seconds overall cannot afford a 30s verification
    // command: bound grader commands by the tighter of the default grader
    // timeout and the task's own timeout budget.
    let grader_command_timeout = grader::DEFAULT_GRADER_COMMAND_TIMEOUT
        .min(Duration::from_secs(task.timeout_secs.max(1)));
    let outcomes =
        grader::grade_assertions_with_timeout(&sandbox, &transcript, &task.assertions, grader_command_timeout)
            .await;
    let failures: Vec<String> = outcomes
        .iter()
        .filter(|o| !o.passed)
        .map(|o| o.failure_reason())
        .take(3)
        .collect();
    let failure = if failures.is_empty() {
        None
    } else {
        Some(failures.join("; "))
    };
    outcome(started, failure)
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
            outcomes.iter().map(|o| o.duration_ms).sum::<u64>() / trials as u64
        },
        failure_reasons,
    }
}

/// Execute the full suite: every `(task, trial)` pair runs in its own fresh
/// sandbox, throttled by a [`Semaphore`] capped at
/// `max_concurrency.clamp(1, MAX_CONCURRENCY_CAP)`, and results are
/// aggregated into an [`EvalSuiteReport`].
pub async fn execute_suite(
    kernel: Arc<dyn HarnessKernel>,
    tasks: Vec<EvalTaskSpec>,
    k: usize,
    max_concurrency: usize,
) -> Result<EvalSuiteReport, AthenaError> {
    let k = k.max(1);
    let max_concurrency = max_concurrency.clamp(1, MAX_CONCURRENCY_CAP);
    let semaphore = Arc::new(Semaphore::new(max_concurrency));

    let task_ids: Vec<String> = tasks.iter().map(|t| t.id.clone()).collect();
    let task_count = tasks.len();

    let mut handles = Vec::with_capacity(task_count * k);
    for task in tasks {
        let task = Arc::new(task);
        for trial_idx in 0..k {
            let kernel = Arc::clone(&kernel);
            let semaphore = Arc::clone(&semaphore);
            let task = Arc::clone(&task);
            handles.push(tokio::spawn(async move {
                let permit = match semaphore.acquire_owned().await {
                    Ok(permit) => permit,
                    Err(err) => return TrialOutcome::failed(format!("limiter closed: {err}"), 0),
                };
                let _permit = permit;
                run_single_trial(kernel, task, trial_idx).await
            }));
        }
    }

    let mut per_task: Vec<Vec<TrialOutcome>> = (0..task_count).map(|_| Vec::new()).collect();
    for (idx, handle) in handles.into_iter().enumerate() {
        let task_idx = idx / k;
        let outcome = match handle.await {
            Ok(outcome) => outcome,
            Err(join_err) => TrialOutcome::failed(format!("trial worker failed: {join_err}"), 0),
        };
        per_task[task_idx].push(outcome);
    }

    let cases: Vec<EvalCaseReport> = task_ids
        .iter()
        .zip(&per_task)
        .map(|(id, outcomes)| aggregate_case(id, outcomes, k))
        .collect();

    let mean_pass_at_1 = mean(&cases.iter().map(|c| c.pass_at_1).collect::<Vec<_>>());
    let mean_pass_at_k = mean(&cases.iter().map(|c| c.pass_at_k).collect::<Vec<_>>());
    let mean_pass_hat_k = mean(&cases.iter().map(|c| c.pass_hat_k).collect::<Vec<_>>());

    Ok(EvalSuiteReport {
        k,
        cases,
        mean_pass_at_1,
        mean_pass_at_k,
        mean_pass_hat_k,
    })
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
    out.push_str(&format!("- **mean pass@1**: {}\n", fmt_pct(report.mean_pass_at_1)));
    out.push_str(&format!("- **mean pass@k**: {}\n", fmt_pct(report.mean_pass_at_k)));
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
        let any = ranked
            .iter()
            .any(|c| !c.failure_reasons.is_empty());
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
/// [`EvalTaskSpec`]s or an object `{"tasks": [...]}`. Assertion tags follow
/// the contract's serde `type` tags: `exit_code_zero`, `file_contains`,
/// `file_exists`, `response_contains`.
pub fn parse_suite_json(raw: &str) -> Result<Vec<EvalTaskSpec>, AthenaError> {
    let value: Value = serde_json::from_str(raw)?;
    let tasks_value = match value {
        Value::Array(_) => value,
        Value::Object(ref map) if map.contains_key("tasks") => value["tasks"].clone(),
        _ => {
            return Err(AthenaError::Config(
                "suite JSON must be a task array or an object with a `tasks` field".to_string(),
            ));
        }
    };
    Ok(serde_json::from_value::<Vec<EvalTaskSpec>>(tasks_value)?)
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
        assert!(matches!(task.assertions[0], EvalAssertion::ExitCodeZero { .. }));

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
        // Missing required fields.
        assert!(parse_suite_json(r#"[{"id": "x"}]"#).is_err());
        // Unknown assertion type tag.
        assert!(parse_suite_json(
            r#"[{"id": "x", "prompt": "p", "timeout_secs": 1, "assertions": [{"type": "magic"}]}]"#
        )
        .is_err());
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
