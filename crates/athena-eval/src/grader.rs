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

/// Hard cap on the bytes [`grade_file_contains`] will read from one file.
/// Eval payloads are small text artifacts; a runaway generated blob must be
/// rejected up-front instead of being loaded into grader memory.
pub const MAX_GRADED_FILE_BYTES: u64 = 16 * 1024 * 1024;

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

/// Substring containment for graded files, tolerant of Windows line endings.
///
/// Exact bytes are matched first (no silent loosening of the deterministic
/// grader). Only when that fails, the needle is multi-line, authored with
/// bare `\n`, and the file text carries `\r` characters does the match retry
/// against a CRLF-normalized copy of the text — an agent that wrote
/// `fn main() {\r\n    println!("ok");\r\n}` must not be rejected solely
/// because the suite JSON authored the needle with `\n`.
pub(crate) fn file_contains_with_line_endings(text: &str, needle: &str) -> bool {
    if text.contains(needle) {
        return true;
    }
    if needle.contains('\n') && !needle.contains('\r') && text.contains('\r') {
        return text.replace("\r\n", "\n").contains(needle);
    }
    false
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
    // Plain follow-the-link metadata: `resolve_confined` already
    // canonicalized the longest existing ancestor and rejected escaping and
    // dangling symlinks, so in-sandbox file symlinks grade identically to
    // `FileContains` (which also follows links when reading).
    match tokio::fs::metadata(&resolved).await {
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
    // Size gate before reading: a runaway artifact is a clear failure, not a
    // grader OOM.
    if let Ok(meta) = tokio::fs::metadata(&resolved).await {
        if meta.len() > MAX_GRADED_FILE_BYTES {
            return AssertionOutcome {
                kind: "file_contains",
                summary,
                passed: false,
                detail: format!(
                    "file is {} bytes, above the {} MiB grading read cap",
                    meta.len(),
                    MAX_GRADED_FILE_BYTES / (1024 * 1024)
                ),
            };
        }
    }
    match tokio::fs::read(&resolved).await {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => {
                if file_contains_with_line_endings(&text, needle) {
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
    async fn file_contains_accepts_crlf_files_for_multiline_lf_needles() {
        // Windows-authored file with CRLF line endings; the suite JSON needle
        // uses bare LF. Raw byte search fails; the CRLF-normalized retry must
        // not reject a correct solution solely for its line endings.
        let crlf_source = "fn main() {\r\n    println!(\"ok\");\r\n}\r\n";
        let sandbox = sandbox_with(&[("src/main.rs", crlf_source)]).await;
        let lf_needle = "fn main() {\n    println!(\"ok\");\n}";
        let hit = grade_file_contains(&sandbox, "src/main.rs", lf_needle).await;
        assert!(hit.passed, "detail: {}", hit.detail);

        // Single-line needles are unaffected by the normalization path.
        let single = grade_file_contains(&sandbox, "src/main.rs", "println!").await;
        assert!(single.passed, "detail: {}", single.detail);

        // A genuinely absent multi-line needle still fails.
        let miss = grade_file_contains(&sandbox, "src/main.rs", "fn main() {\n    todo!()\n}").await;
        assert!(!miss.passed);
    }

    #[test]
    fn crlf_needles_and_lf_files_match_exactly_only() {
        // A needle that itself carries \r must only match exact bytes: the
        // normalization retry is reserved for LF-only multi-line needles.
        let crlf_text = "a\r\nb\r\n";
        assert!(file_contains_with_line_endings(crlf_text, "a\r\nb"));
        assert!(!file_contains_with_line_endings(crlf_text, "a\rb"));
        // LF-only files match LF needles through the exact-byte fast path.
        assert!(file_contains_with_line_endings("a\nb\n", "a\nb"));
        assert!(!file_contains_with_line_endings("a\nb\n", "a\nX"));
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

    #[cfg(unix)]
    #[tokio::test]
    async fn in_sandbox_file_symlinks_grade_consistently() {
        let sandbox = sandbox_with(&[("real.txt", "SYMLINK-TARGET-42")]).await;
        std::os::unix::fs::symlink("real.txt", sandbox.root().join("alias.txt"))
            .expect("create in-sandbox symlink");
        let exists = grade_file_exists(&sandbox, "alias.txt").await;
        assert!(exists.passed, "in-sandbox file symlink must count as existing: {}", exists.detail);
        let contains = grade_file_contains(&sandbox, "alias.txt", "SYMLINK-TARGET-42").await;
        assert!(contains.passed, "detail: {}", contains.detail);

        // Escaping symlinks still fail everywhere.
        std::os::unix::fs::symlink("/etc", sandbox.root().join("escape.txt"))
            .expect("create escaping symlink");
        assert!(!grade_file_exists(&sandbox, "escape.txt").passed);
        assert!(!grade_file_contains(&sandbox, "escape.txt", "x").passed);

        // Dangling symlinks still fail everywhere.
        std::os::unix::fs::symlink("gone.txt", sandbox.root().join("dangling.txt"))
            .expect("create dangling symlink");
        assert!(!grade_file_exists(&sandbox, "dangling.txt").passed);
        assert!(!grade_file_contains(&sandbox, "dangling.txt", "x").passed);
    }

    #[tokio::test]
    async fn oversized_files_are_rejected_before_reading() {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        // Sparse over-cap file: no bytes written, but the metadata check must
        // reject it before any read.
        let huge = tokio::fs::File::create(sandbox.root().join("huge.txt"))
            .await
            .expect("create");
        huge.set_len(MAX_GRADED_FILE_BYTES + 1).await.expect("sparse len");
        drop(huge);
        let outcome = grade_file_contains(&sandbox, "huge.txt", "needle").await;
        assert!(!outcome.passed);
        assert!(
            outcome.detail.contains("grading read cap"),
            "detail: {}",
            outcome.detail
        );

        // Exactly at the cap is still graded normally (needle absent from a
        // zero-filled file).
        let exact = tokio::fs::File::create(sandbox.root().join("exact.txt"))
            .await
            .expect("create");
        exact.set_len(MAX_GRADED_FILE_BYTES).await.expect("sparse len");
        drop(exact);
        let outcome = grade_file_contains(&sandbox, "exact.txt", "needle").await;
        assert!(!outcome.passed);
        assert!(
            outcome.detail.contains("needle absent"),
            "at-cap file must be graded, detail: {}",
            outcome.detail
        );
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
