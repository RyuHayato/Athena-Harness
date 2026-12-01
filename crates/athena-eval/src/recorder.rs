//! Structured trial artifact & git-patch recorder.
//!
//! [`execute_suite_with_artifacts`] runs a suite exactly like the plain
//! runner and additionally persists one self-contained artifact bundle per
//! `(task_id, trial_idx)` pair **before** the trial sandbox is cleaned up:
//!
//! * `summary.json` — pass/fail, duration, failure reason, full usage/tool
//!   telemetry, and per-assertion outcomes;
//! * `transcript.txt` — the deduplicated assistant transcript;
//! * `workspace.patch` — the full `git diff HEAD` (staged via `git add -A`
//!   so freshly created files are included) captured inside the sandbox.
//!
//! Artifacts land under `<artifact_dir>/<sanitized_task_id>/trial-<idx>/`.
//! Task ids are sanitized ([`sanitize_task_id`]) so hostile suite ids can
//! never traverse out of the artifact root or collide on disk.
//!
//! Configuration lives on [`EvalArtifactConfig`] — deliberately **not** on
//! [`EvalRunOptions`], whose struct-literal construction sites elsewhere in
//! the workspace must keep compiling unchanged.

use std::path::PathBuf;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use athena_contract::{AthenaError, EvalSuiteReport, EvalTaskSpec, HarnessKernel};

use crate::runner::{self, EvalRunOptions};

/// Maximum characters retained for the sanitized task-id path component
/// before the disambiguating digest suffix is appended.
const MAX_TASK_ID_COMPONENT_LEN: usize = 96;

/// Configuration for per-trial artifact recording.
///
/// Kept separate from [`EvalRunOptions`] on purpose: `EvalRunOptions` is
/// constructed via struct literals at stable call sites, so adding fields
/// there would break them. Pass this config to
/// [`execute_suite_with_artifacts`] (or
/// [`crate::AthenaEvalRunner::execute_suite_with_artifacts`]) instead.
#[derive(Debug, Clone)]
pub struct EvalArtifactConfig {
    /// Root directory; per-trial artifacts land under
    /// `<artifact_dir>/<sanitized_task_id>/trial-<idx>/`. Created on demand.
    pub artifact_dir: PathBuf,
}

impl EvalArtifactConfig {
    /// Record artifacts under `artifact_dir`.
    pub fn new(artifact_dir: impl Into<PathBuf>) -> Self {
        Self { artifact_dir: artifact_dir.into() }
    }
}

/// Sanitize a task id into a single safe, collision-resistant path
/// component: every character outside `[A-Za-z0-9._-]` becomes `_`, the
/// component is truncated, and whenever the id was mutated (replaced
/// characters, truncation, or an empty id) a short SHA-256 digest suffix is
/// appended so distinct ids (`a/b` vs `a b`) never share a directory and
/// hostile ids (`../..`, `CON`) can never escape or hit reserved names.
pub fn sanitize_task_id(raw: &str) -> String {
    let mut sanitized: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '_'
            }
        })
        .take(MAX_TASK_ID_COMPONENT_LEN)
        .collect();
    if sanitized != raw || sanitized.is_empty() {
        let digest = hex::encode(Sha256::digest(raw.as_bytes()));
        if sanitized.is_empty() {
            sanitized.push_str("task");
        }
        sanitized.push('-');
        sanitized.push_str(&digest[..8]);
    }
    sanitized
}

/// Persist one trial's artifact bundle and return the trial artifact
/// directory. Fails only on real I/O errors (the trial outcome is the
/// caller's decision to surface). Crate-internal: takes the crate-internal
/// [`runner::RecordedTrial`]; external callers use
/// [`execute_suite_with_artifacts`].
pub(crate) fn record_trial_artifacts(
    artifacts: &EvalArtifactConfig,
    task_id: &str,
    trial_idx: usize,
    recorded: &runner::RecordedTrial,
) -> std::io::Result<PathBuf> {
    let trial_dir = artifacts
        .artifact_dir
        .join(sanitize_task_id(task_id))
        .join(format!("trial-{trial_idx}"));
    std::fs::create_dir_all(&trial_dir)?;

    let summary = serde_json::json!({
        "task_id": task_id,
        "trial_idx": trial_idx,
        "passed": recorded.outcome.passed,
        "duration_ms": recorded.outcome.duration_ms,
        "failure_reason": recorded.outcome.failure_reason,
        "input_tokens": recorded.outcome.input_tokens,
        "output_tokens": recorded.outcome.output_tokens,
        "cached_tokens": recorded.outcome.cached_tokens,
        "cost_usd": recorded.outcome.cost_usd,
        "tool_calls": recorded.outcome.tool_calls,
        "tool_errors": recorded.outcome.tool_errors,
        "usage_available": recorded.usage_observed,
        "usage": recorded.usage_observed.then(|| serde_json::json!({
            "input_tokens": recorded.outcome.input_tokens,
            "output_tokens": recorded.outcome.output_tokens,
            "cached_tokens": recorded.outcome.cached_tokens,
            "cost_usd": recorded.outcome.cost_usd,
        })),
        "git_patch_available": recorded.patch.is_some(),
        "assertions": recorded
            .assertion_outcomes
            .iter()
            .map(|outcome| {
                serde_json::json!({
                    "kind": outcome.kind,
                    "summary": outcome.summary,
                    "passed": outcome.passed,
                    "detail": outcome.detail,
                })
            })
            .collect::<Vec<_>>(),
    });
    let payload = serde_json::to_string_pretty(&summary)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    std::fs::write(trial_dir.join("summary.json"), payload)?;
    std::fs::write(trial_dir.join("transcript.txt"), &recorded.transcript)?;
    let events = serde_json::to_vec_pretty(&recorded.events)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    std::fs::write(trial_dir.join("events.json"), events)?;
    // Always present: an empty patch means "no diff captured / clean worktree".
    std::fs::write(trial_dir.join("workspace.patch"), recorded.patch.as_deref().unwrap_or(""))?;
    Ok(trial_dir)
}

/// Execute a suite with per-trial artifact recording: identical execution,
/// throttling and aggregation to [`runner::execute_suite_with_options`],
/// plus [`EvalArtifactConfig`]-directed `summary.json` / `transcript.txt` /
/// `workspace.patch` bundles. The workspace patch is captured inside the
/// trial sandbox before cleanup; a failure to record artifacts fails the
/// affected trial (loudly, with telemetry preserved) rather than silently
/// dropping deliverables.
pub async fn execute_suite_with_artifacts(
    kernel: Arc<dyn HarnessKernel>,
    tasks: Vec<EvalTaskSpec>,
    options: EvalRunOptions,
    artifacts: &EvalArtifactConfig,
) -> Result<EvalSuiteReport, AthenaError> {
    let k = options.k.max(1);
    let trials = options.trials.max(k);
    let task_ids: Vec<String> = tasks.iter().map(|t| t.id.clone()).collect();
    let tasks: Vec<Arc<EvalTaskSpec>> = tasks.into_iter().map(Arc::new).collect();
    let artifact_config = artifacts.clone();
    let per_task = runner::run_bounded_trials(
        tasks.len(),
        trials,
        options.max_concurrency,
        {
            let kernel = Arc::clone(&kernel);
            let auto_approve = options.auto_approve;
            move |task_idx, trial_idx| {
                let kernel = Arc::clone(&kernel);
                let task = Arc::clone(&tasks[task_idx]);
                let artifacts = artifact_config.clone();
                async move {
                    let recorded = runner::run_single_trial_recorded(
                        kernel,
                        &task,
                        trial_idx,
                        auto_approve,
                        &[],
                        true,
                    )
                    .await;
                    let record_result =
                        record_trial_artifacts(&artifacts, &task.id, trial_idx, &recorded);
                    let mut outcome = recorded.outcome;
                    if let Err(err) = record_result {
                        outcome.passed = false;
                        let reason = format!("artifact recording failed: {err}");
                        outcome.failure_reason = Some(match outcome.failure_reason {
                            Some(terminal) => format!("{terminal}; {reason}"),
                            None => reason,
                        });
                    }
                    outcome
                }
            }
        },
    )
    .await;

    Ok(runner::aggregate_trial_outcomes(&task_ids, per_task, k))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grader::AssertionOutcome;
    use crate::runner::TrialOutcome;

    #[test]
    fn sanitize_keeps_clean_ids_unchanged() {
        for clean in ["fix-parse-bug", "task_1.v2", "SWE-bench-42"] {
            assert_eq!(sanitize_task_id(clean), clean);
        }
    }

    #[test]
    fn sanitize_neutralizes_hostile_ids() {
        // Traversal, separators, colons and reserved-ish names all collapse
        // into safe components with digest suffixes.
        for hostile in ["../escape", r"sub\dir", "a:b", "CON", "..", "", "a/b", "a b"] {
            let sanitized = sanitize_task_id(hostile);
            assert!(
                !sanitized.is_empty(),
                "hostile id {hostile:?} must sanitize to a non-empty component"
            );
            for ch in sanitized.chars() {
                assert!(
                    ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'),
                    "hostile id {hostile:?} produced unsafe char {ch:?}"
                );
            }
        }
    }

    #[test]
    fn sanitize_maps_distinct_hostile_ids_to_distinct_components() {
        let a = sanitize_task_id("a/b");
        let b = sanitize_task_id("a b");
        assert_ne!(a, b, "distinct ids must not collide after sanitization");
        assert!(a.starts_with("a_b-"));
        assert!(b.starts_with("a_b-"));

        let empty = sanitize_task_id("");
        assert!(empty.starts_with("task-"));
    }

    #[test]
    fn sanitize_truncates_and_suffixes_long_ids() {
        let long = "x".repeat(300);
        let sanitized = sanitize_task_id(&long);
        // 96 chars + '-' + 8 hex digest.
        assert_eq!(sanitized.len(), MAX_TASK_ID_COMPONENT_LEN + 1 + 8);
        let other = sanitize_task_id(&format!("{long}y"));
        assert_ne!(sanitized, other, "truncated ids must stay distinguishable");
    }

    fn recorded_fixture(passed: bool) -> runner::RecordedTrial {
        runner::RecordedTrial {
            outcome: TrialOutcome {
                passed,
                duration_ms: 123,
                failure_reason: (!passed).then(|| "assertion failed".to_string()),
                input_tokens: 111,
                output_tokens: 22,
                cached_tokens: 33,
                cost_usd: 0.5,
                tool_calls: 4,
                tool_errors: 1,
            },
            transcript: "assistant said DONE".to_string(),
            assertion_outcomes: vec![
                AssertionOutcome {
                    kind: "file_contains",
                    summary: "file `a` contains x".to_string(),
                    passed: true,
                    detail: String::new(),
                },
                AssertionOutcome {
                    kind: "max_tool_calls",
                    summary: "tool calls are at most 3".to_string(),
                    passed: false,
                    detail: "trial used 4 tool calls".to_string(),
                },
            ],
            patch: Some("diff --git a/x b/x\n+new line\n".to_string()),
            usage_observed: true,
            events: Vec::new(),
        }
    }

    #[test]
    fn record_trial_artifacts_writes_all_three_files() {
        let root = tempfile::TempDir::new().expect("artifact root");
        let config = EvalArtifactConfig::new(root.path().join("bundles"));
        let recorded = recorded_fixture(true);

        let trial_dir =
            record_trial_artifacts(&config, "fix-parse-bug", 7, &recorded).expect("record");
        assert!(trial_dir.ends_with("fix-parse-bug/trial-7"));

        let summary_path = trial_dir.join("summary.json");
        let transcript_path = trial_dir.join("transcript.txt");
        let patch_path = trial_dir.join("workspace.patch");
        assert!(summary_path.exists());
        assert!(transcript_path.exists());
        assert!(patch_path.exists());

        let summary: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&summary_path).expect("read")).expect("json");
        assert_eq!(summary["task_id"], "fix-parse-bug");
        assert_eq!(summary["trial_idx"], 7);
        assert_eq!(summary["passed"], true);
        assert_eq!(summary["duration_ms"], 123);
        assert_eq!(summary["input_tokens"], 111);
        assert_eq!(summary["cached_tokens"], 33);
        assert!((summary["cost_usd"].as_f64().expect("cost") - 0.5).abs() < 1e-12);
        assert_eq!(summary["tool_calls"], 4);
        assert_eq!(summary["tool_errors"], 1);
        assert_eq!(summary["git_patch_available"], true);
        let assertions = summary["assertions"].as_array().expect("assertions");
        assert_eq!(assertions.len(), 2);
        assert_eq!(assertions[0]["kind"], "file_contains");
        assert_eq!(assertions[0]["passed"], true);
        assert_eq!(assertions[1]["kind"], "max_tool_calls");
        assert_eq!(assertions[1]["passed"], false);

        assert_eq!(
            std::fs::read_to_string(&transcript_path).expect("transcript"),
            "assistant said DONE"
        );
        assert!(
            std::fs::read_to_string(&patch_path).expect("patch").starts_with("diff --git"),
            "captured patch must be written verbatim"
        );
    }

    #[test]
    fn record_trial_artifacts_writes_empty_patch_when_unavailable() {
        let root = tempfile::TempDir::new().expect("artifact root");
        let config = EvalArtifactConfig::new(root.path());
        let mut recorded = recorded_fixture(false);
        recorded.patch = None;

        let trial_dir = record_trial_artifacts(&config, "failed-task", 0, &recorded).expect("record");
        let summary: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(trial_dir.join("summary.json")).expect("read"),
        )
        .expect("json");
        assert_eq!(summary["passed"], false);
        assert_eq!(summary["failure_reason"], "assertion failed");
        assert_eq!(summary["git_patch_available"], false);
        assert_eq!(
            std::fs::read_to_string(trial_dir.join("workspace.patch")).expect("patch"),
            ""
        );
    }
}
