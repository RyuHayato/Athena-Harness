//! Deterministic reality-assertion grading.
//!
//! The grader never trusts the model's own claims ("polite liar" prevention):
//! every [`EvalAssertion`] is evaluated against the **actual post-run sandbox
//! state** — real process exit codes, real bytes on disk — plus the captured
//! assistant transcript for response-level checks.

use std::time::Duration;

use athena_contract::{AthenaError, EvalAssertion};

use crate::sandbox::TrialSandbox;
use crate::shell::run_shell_bounded;

/// Wall-clock bound applied to each `ExitCodeZero` grader command when no
/// explicit timeout is supplied to [`grade_assertions_with_timeout`].
pub const DEFAULT_GRADER_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

/// Result of evaluating exactly one assertion.
#[derive(Debug, Clone, PartialEq)]
pub struct AssertionOutcome {
    /// Machine name of the assertion kind (`exit_code_zero`, `file_exists`,
    /// `file_contains`, `response_contains`).
    pub kind: &'static str,
    /// One-line human description of what was asserted.
    pub summary: String,
    /// `true` iff the assertion held against real sandbox state.
    pub passed: bool,
    /// Failure detail (empty string when passed).
    pub detail: String,
}

impl AssertionOutcome {
    /// Failure-detail line suitable for `EvalCaseReport::failure_reasons`.
    pub fn failure_reason(&self) -> String {
        if self.detail.is_empty() {
            format!("assertion failed ({}): {}", self.kind, self.summary)
        } else {
            format!("assertion failed ({}): {} — {}", self.kind, self.summary, self.detail)
        }
    }
}

/// Human-readable summary of an assertion (used in reports).
pub fn describe_assertion(assertion: &EvalAssertion) -> String {
    match assertion {
        EvalAssertion::ExitCodeZero { command } => {
            format!("`{command}` exits 0")
        }
        EvalAssertion::FileExists { path } => format!("file `{path}` exists"),
        EvalAssertion::FileContains { path, needle } => {
            format!("file `{path}` contains {needle:?}")
        }
        EvalAssertion::ResponseContains { needle } => {
            format!("assistant response contains {needle:?}")
        }
    }
}

/// Grade all assertions with the default grader command timeout.
pub async fn grade_assertions(
    sandbox: &TrialSandbox,
    transcript: &str,
    assertions: &[EvalAssertion],
) -> Vec<AssertionOutcome> {
    grade_assertions_with_timeout(sandbox, transcript, assertions, DEFAULT_GRADER_COMMAND_TIMEOUT)
        .await
}

/// Grade all assertions against real sandbox state, bounding each
/// `ExitCodeZero` shell command by `command_timeout`.
pub async fn grade_assertions_with_timeout(
    sandbox: &TrialSandbox,
    transcript: &str,
    assertions: &[EvalAssertion],
    command_timeout: Duration,
) -> Vec<AssertionOutcome> {
    let mut outcomes = Vec::with_capacity(assertions.len());
    for assertion in assertions {
        let outcome = match assertion {
            EvalAssertion::ExitCodeZero { command } => {
                grade_exit_code_zero(sandbox, command, command_timeout).await
            }
            EvalAssertion::FileExists { path } => grade_file_exists(sandbox, path).await,
            EvalAssertion::FileContains { path, needle } => {
                grade_file_contains(sandbox, path, needle).await
            }
            EvalAssertion::ResponseContains { needle } => {
                grade_response_contains(transcript, needle)
            }
        };
        outcomes.push(outcome);
    }
    outcomes
}

fn sandbox_err(context: &str, err: AthenaError) -> AssertionOutcome {
    AssertionOutcome {
        kind: "sandbox",
        summary: context.to_string(),
        passed: false,
        detail: format!("sandbox rejected the path: {err}"),
    }
}

async fn grade_exit_code_zero(
    sandbox: &TrialSandbox,
    command: &str,
    command_timeout: Duration,
) -> AssertionOutcome {
    let summary = format!("`{command}` exits 0");
    match run_shell_bounded(command, sandbox.root(), command_timeout).await {
        Ok(outcome) => {
            if outcome.timed_out {
                AssertionOutcome {
                    kind: "exit_code_zero",
                    summary,
                    passed: false,
                    detail: format!(
                        "command exceeded the {}s grader timeout and was killed",
                        command_timeout.as_secs()
                    ),
                }
            } else if outcome.exit_code == Some(0) {
                AssertionOutcome {
                    kind: "exit_code_zero",
                    summary,
                    passed: true,
                    detail: String::new(),
                }
            } else {
                let stderr_tail: String = outcome
                    .stderr
                    .lines()
                    .last()
                    .unwrap_or("")
                    .chars()
                    .take(200)
                    .collect();
                AssertionOutcome {
                    kind: "exit_code_zero",
                    summary,
                    passed: false,
                    detail: format!(
                        "exit code was {:?}{}",
                        outcome.exit_code,
                        if stderr_tail.is_empty() {
                            String::new()
                        } else {
                            format!("; stderr tail: {stderr_tail}")
                        }
                    ),
                }
            }
        }
        Err(err) => AssertionOutcome {
            kind: "exit_code_zero",
            summary,
            passed: false,
            detail: format!("failed to spawn shell: {err}"),
        },
    }
}

async fn grade_file_exists(sandbox: &TrialSandbox, path: &str) -> AssertionOutcome {
    let summary = format!("file `{path}` exists");
    let resolved = match sandbox.resolve_confined(path) {
        Ok(p) => p,
        Err(err) => return sandbox_err(&summary, err),
    };
    // Symlink-metadata (not follow-the-link) so a dangling or escaping
    // symlink cannot be confused with a real file; resolve_confined already
    // canonicalizes and rejects escapes.
    match tokio::fs::symlink_metadata(&resolved).await {
        Ok(meta) if meta.is_file() => AssertionOutcome {
            kind: "file_exists",
            summary,
            passed: true,
            detail: String::new(),
        },
        Ok(meta) if meta.is_dir() => AssertionOutcome {
            kind: "file_exists",
            summary,
            passed: false,
            detail: "path exists but is a directory".to_string(),
        },
        Ok(_) => AssertionOutcome {
            kind: "file_exists",
            summary,
            passed: false,
            detail: "path exists but is neither a regular file nor a directory".to_string(),
        },
        Err(_) => AssertionOutcome {
            kind: "file_exists",
            summary,
            passed: false,
            detail: "no such file in the trial sandbox".to_string(),
        },
    }
}

async fn grade_file_contains(sandbox: &TrialSandbox, path: &str, needle: &str) -> AssertionOutcome {
    let summary = format!("file `{path}` contains {needle:?}");
    let resolved = match sandbox.resolve_confined(path) {
        Ok(p) => p,
        Err(err) => return sandbox_err(&summary, err),
    };
    match tokio::fs::read(&resolved).await {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => {
                if text.contains(needle) {
                    AssertionOutcome {
                        kind: "file_contains",
                        summary,
                        passed: true,
                        detail: String::new(),
                    }
                } else {
                    let tail: String = text.chars().rev().take(200).collect::<String>().chars().rev().collect();
                    AssertionOutcome {
                        kind: "file_contains",
                        summary,
                        passed: false,
                        detail: format!(
                            "needle absent (file is {} bytes; tail: {:?})",
                            text.len(),
                            tail
                        ),
                    }
                }
            }
            Err(_) => AssertionOutcome {
                kind: "file_contains",
                summary,
                passed: false,
                detail: "file exists but is not valid UTF-8".to_string(),
            },
        },
        Err(_) => AssertionOutcome {
            kind: "file_contains",
            summary,
            passed: false,
            detail: "no such readable file in the trial sandbox".to_string(),
        },
    }
}

fn grade_response_contains(transcript: &str, needle: &str) -> AssertionOutcome {
    let summary = format!("assistant response contains {needle:?}");
    if transcript.contains(needle) {
        AssertionOutcome {
            kind: "response_contains",
            summary,
            passed: true,
            detail: String::new(),
        }
    } else {
        let tail: String = transcript.chars().rev().take(200).collect::<String>().chars().rev().collect();
        AssertionOutcome {
            kind: "response_contains",
            summary,
            passed: false,
            detail: format!("needle absent from transcript (tail: {tail:?})"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    async fn sandbox_with(seeds: &[(&str, &str)]) -> TrialSandbox {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        let mut map = BTreeMap::new();
        for (path, content) in seeds {
            map.insert((*path).to_string(), (*content).to_string());
        }
        sandbox.materialize_seeds(&map).await.expect("seeds");
        sandbox
    }

    #[tokio::test]
    async fn exit_code_zero_passes_on_success_command() {
        let sandbox = sandbox_with(&[]).await;
        let outcome = grade_exit_code_zero(&sandbox, "echo ok", Duration::from_secs(15)).await;
        assert!(outcome.passed, "detail: {}", outcome.detail);
    }

    #[tokio::test]
    async fn exit_code_zero_fails_on_nonzero_exit_and_reports_it() {
        let sandbox = sandbox_with(&[]).await;
        let command = if cfg!(windows) { "exit /b 7" } else { "exit 7" };
        let outcome = grade_exit_code_zero(&sandbox, command, Duration::from_secs(15)).await;
        assert!(!outcome.passed);
        assert!(outcome.detail.contains("7"), "detail: {}", outcome.detail);
        assert!(
            outcome.failure_reason().contains("exit_code_zero"),
            "reason: {}",
            outcome.failure_reason()
        );
    }

    #[tokio::test]
    async fn exit_code_zero_runs_inside_the_sandbox() {
        let sandbox = sandbox_with(&[("marker.txt", "AT-42")]).await;
        // The command must see the seeded file => it truly runs in the sandbox.
        let command = if cfg!(windows) {
            "findstr AT-42 marker.txt > nul"
        } else {
            "grep -q AT-42 marker.txt"
        };
        let outcome = grade_exit_code_zero(&sandbox, command, Duration::from_secs(15)).await;
        assert!(outcome.passed, "detail: {}", outcome.detail);
    }

    #[tokio::test]
    async fn exit_code_zero_is_bounded_by_timeout() {
        let sandbox = sandbox_with(&[]).await;
        let command = if cfg!(windows) {
            "ping -n 120 127.0.0.1 > nul"
        } else {
            "sleep 120"
        };
        let started = std::time::Instant::now();
        let outcome = grade_exit_code_zero(&sandbox, command, Duration::from_millis(700)).await;
        let elapsed = started.elapsed();
        assert!(!outcome.passed);
        assert!(
            outcome.detail.contains("timeout"),
            "detail: {}",
            outcome.detail
        );
        assert!(
            elapsed < Duration::from_secs(15),
            "hung grader command was not bounded: {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn file_exists_grades_correctly() {
        let sandbox = sandbox_with(&[("present.txt", "x"), ("dir_child/nested.txt", "y")]).await;
        tokio::fs::create_dir_all(sandbox.root().join("a_dir"))
            .await
            .expect("dir");
        for path in ["present.txt", "dir_child/nested.txt"] {
            let outcome = grade_file_exists(&sandbox, path).await;
            assert!(outcome.passed, "{path}: {}", outcome.detail);
        }
        let missing = grade_file_exists(&sandbox, "absent.txt").await;
        assert!(!missing.passed);
        assert!(missing.detail.contains("no such file"));
        let dir = grade_file_exists(&sandbox, "a_dir").await;
        assert!(!dir.passed, "directories must not satisfy file_exists");
        for bad in ["../escape.txt", "C:\\Windows\\evil.txt", "a:b"] {
            let outcome = grade_file_exists(&sandbox, bad).await;
            assert!(!outcome.passed, "{bad} must be rejected");
            assert!(
                outcome.detail.contains("sandbox rejected"),
                "{bad}: {}",
                outcome.detail
            );
        }
    }

    #[tokio::test]
    async fn file_contains_grades_correctly() {
        let sandbox = sandbox_with(&[("src/lib.rs", "pub fn answer() -> u32 { 42 }")]).await;
        let hit = grade_file_contains(&sandbox, "src/lib.rs", "-> u32").await;
        assert!(hit.passed, "detail: {}", hit.detail);
        let miss = grade_file_contains(&sandbox, "src/lib.rs", "-> u64").await;
        assert!(!miss.passed);
        let missing_file = grade_file_contains(&sandbox, "nope.txt", "anything").await;
        assert!(!missing_file.passed);
    }

    #[tokio::test]
    async fn file_contains_rejects_non_utf8_payload() {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        tokio::fs::write(sandbox.root().join("blob.bin"), [0xFF, 0xFE, 0x00, 0x81u8])
            .await
            .expect("binary write");
        let outcome = grade_file_contains(&sandbox, "blob.bin", "x").await;
        assert!(!outcome.passed);
        assert!(outcome.detail.contains("not valid UTF-8"));
    }

    #[tokio::test]
    async fn response_contains_grades_transcript_only() {
        let transcript = "I created the file and ran the tests. FINAL: all green.";
        assert!(grade_response_contains(transcript, "FINAL: all green").passed);
        let miss = grade_response_contains(transcript, "I promise it works");
        assert!(!miss.passed);
        // Exact, case-sensitive: no polite-lie leniency.
        assert!(!grade_response_contains(transcript, "final: all green").passed);
    }

    #[tokio::test]
    async fn grade_assertions_reports_each_kind() {
        let sandbox = sandbox_with(&[("artifact.txt", "DONE:42")]).await;
        let transcript = "Wrote artifact.txt. DONE:42 confirmed.";
        let outcomes = grade_assertions(
            &sandbox,
            transcript,
            &[
                EvalAssertion::FileExists { path: "artifact.txt".to_string() },
                EvalAssertion::FileContains {
                    path: "artifact.txt".to_string(),
                    needle: "DONE:42".to_string(),
                },
                EvalAssertion::ResponseContains { needle: "DONE:42".to_string() },
                EvalAssertion::ExitCodeZero {
                    command: if cfg!(windows) { "exit /b 0" } else { "exit 0" }.to_string(),
                },
                EvalAssertion::ExitCodeZero {
                    command: if cfg!(windows) { "exit /b 2" } else { "exit 2" }.to_string(),
                },
                EvalAssertion::FileExists { path: "../out.txt".to_string() },
            ],
        )
        .await;
        assert_eq!(outcomes.len(), 6);
        let passed: Vec<bool> = outcomes.iter().map(|o| o.passed).collect();
        assert_eq!(passed, vec![true, true, true, true, false, false]);
        assert_eq!(outcomes[4].kind, "exit_code_zero");
        assert_eq!(outcomes[5].kind, "sandbox");
        assert!(outcomes[5].failure_reason().contains("../out.txt"));
    }

    #[tokio::test]
    async fn empty_assertions_vacuously_pass() {
        let sandbox = sandbox_with(&[]).await;
        let outcomes = grade_assertions(&sandbox, "", &[]).await;
        assert!(outcomes.is_empty());
    }
}
