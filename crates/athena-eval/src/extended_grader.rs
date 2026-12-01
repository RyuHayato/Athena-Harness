//! Extended reality graders: richer post-trial assertions layered on top of
//! the contract's [`EvalAssertion`] set **without touching
//! `athena-contract`**.
//!
//! Where the contract graders only see exit codes, file bytes and the
//! transcript, extended assertions additionally observe the live
//! [`TrialSandbox`] (git worktree state) and the per-trial
//! [`TrialTelemetry`] (token usage, cost, tool calls/errors) captured by the
//! runner. This enables budget and reliability gates — `MaxToolCalls`,
//! `MaxCostUsd`, `ZeroToolErrors` — plus regex/JSON-pointer/git-diff
//! reality checks, all still fully deterministic and local.
//!
//! Suite JSON stays compatible: [`parse_extended_suite_json`] accepts plain
//! `parse_suite_json` documents unchanged, mixed `assertions` arrays
//! (contract + extended tags interleaved), and a task-level
//! `extra_assertions` list plus free-form `tags` metadata.

use std::time::Duration;

use athena_contract::{
    AthenaError, ContentBlock, EvalAssertion, EvalSuiteReport, EvalTaskSpec, HarnessEvent, TurnRole,
};
use regex::Regex;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

use crate::grader::{self, AssertionOutcome};
use crate::runner::{self, EvalRunOptions, TrialTelemetry};
use crate::sandbox::TrialSandbox;

/// A post-trial assertion beyond the contract set. Contract assertions are
/// wrapped verbatim ([`ExtendedAssertion::Contract`]) so a single list can
/// mix both kinds.
#[derive(Debug, Clone, PartialEq)]
pub enum ExtendedAssertion {
    /// A standard contract assertion (`exit_code_zero`, `file_contains`,
    /// `file_exists`, `response_contains`) graded by the native grader.
    Contract(EvalAssertion),
    /// The file must **not** contain the needle (matching semantics mirror
    /// `file_contains`, including CRLF tolerance for multi-line LF needles).
    FileNotContains { path: String, needle: String },
    /// The file's text must match the regex (`regex` crate syntax).
    FileRegex { path: String, pattern: String },
    /// The assistant transcript must match the regex.
    ResponseRegex { pattern: String },
    /// The JSON file at `path` must resolve `pointer` (RFC 6901) to a value
    /// equal to `expected`.
    JsonPointerEquals {
        path: String,
        pointer: String,
        expected: Value,
    },
    /// The sandbox worktree must differ from the baseline commit
    /// (`git diff HEAD` non-empty) — proof the agent actually changed
    /// something, not just claimed to.
    GitDiffNonEmpty,
    /// The fixture file's bytes must differ from the task's seeded baseline.
    FileChanged { path: String },
    /// The agent must run this exact shell command and its observed foreground
    /// process exit code must equal expected_exit_code. Checks run from the
    /// seeded sandbox root so the pre-agent baseline is comparable.
    ObservedCommandOutcome {
        command: String,
        expected_exit_code: i32,
    },
    /// Per-trial tool-invocation budget: at most `max` `ToolStarted` calls.
    MaxToolCalls { max: u64 },
    /// Per-trial spend budget: at most `max_usd` dollars of model usage.
    MaxCostUsd { max_usd: f64 },
    /// No `ToolCompleted` event may report `is_error`.
    ZeroToolErrors,
}

/// A task spec carrying extended (and optional contract) assertions plus
/// free-form tags. `base` remains a plain [`EvalTaskSpec`] so standard
/// tooling (sandboxes, seeds, timeouts) works unchanged.
#[derive(Debug, Clone, PartialEq)]
pub struct ExtendedTaskSpec {
    /// The underlying contract task spec (prompt, seeds, target, budget,
    /// contract assertions).
    pub base: EvalTaskSpec,
    /// Extended assertions graded against sandbox state + trial telemetry.
    pub extra_assertions: Vec<ExtendedAssertion>,
    /// Free-form suite-author metadata (e.g. `["swe-bench", "hard"]`).
    pub tags: Vec<String>,
}

/// Human-readable summary of an extended assertion (used in reports).
pub fn describe_extended_assertion(assertion: &ExtendedAssertion) -> String {
    match assertion {
        ExtendedAssertion::Contract(inner) => grader::describe_assertion(inner),
        ExtendedAssertion::FileNotContains { path, needle } => {
            format!("file `{path}` does not contain {needle:?}")
        }
        ExtendedAssertion::FileRegex { path, pattern } => {
            format!("file `{path}` matches regex {pattern:?}")
        }
        ExtendedAssertion::ResponseRegex { pattern } => {
            format!("assistant response matches regex {pattern:?}")
        }
        ExtendedAssertion::JsonPointerEquals {
            path,
            pointer,
            expected,
        } => {
            format!("JSON file `{path}` at pointer {pointer:?} equals {expected}")
        }
        ExtendedAssertion::GitDiffNonEmpty => {
            "sandbox worktree diff vs HEAD is non-empty".to_string()
        }
        ExtendedAssertion::FileChanged { path } => {
            format!("file {path:?} differs from its seeded baseline")
        }
        ExtendedAssertion::ObservedCommandOutcome {
            command,
            expected_exit_code,
        } => {
            format!("observed shell command {command:?} exits {expected_exit_code}")
        }
        ExtendedAssertion::MaxToolCalls { max } => {
            format!("tool calls are at most {max}")
        }
        ExtendedAssertion::MaxCostUsd { max_usd } => {
            format!("trial cost is at most ${max_usd}")
        }
        ExtendedAssertion::ZeroToolErrors => "zero tool errors".to_string(),
    }
}

/// Parse one assertion object: contract tags delegate to the contract
/// serde shape, extended tags are matched explicitly. Unknown tags and
/// missing/wrong-typed fields are hard errors.
pub fn parse_extended_assertion(item: &Value) -> Result<ExtendedAssertion, AthenaError> {
    let obj = item.as_object().ok_or_else(|| {
        AthenaError::Config(format!("assertion must be a JSON object, got: {item}"))
    })?;
    let tag = obj.get("type").and_then(Value::as_str).ok_or_else(|| {
        AthenaError::Config("assertion object is missing a string `type` tag".to_string())
    })?;
    let string_field = |name: &str| -> Result<String, AthenaError> {
        obj.get(name)
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| {
                AthenaError::Config(format!(
                    "`{tag}` assertion requires a string `{name}` field"
                ))
            })
    };
    match tag {
        "exit_code_zero" | "file_contains" | "file_exists" | "response_contains" => {
            let assertion: EvalAssertion = serde_json::from_value(item.clone())?;
            Ok(ExtendedAssertion::Contract(assertion))
        }
        "file_not_contains" => Ok(ExtendedAssertion::FileNotContains {
            path: string_field("path")?,
            needle: string_field("needle")?,
        }),
        "file_regex" => Ok(ExtendedAssertion::FileRegex {
            path: string_field("path")?,
            pattern: string_field("pattern")?,
        }),
        "response_regex" => Ok(ExtendedAssertion::ResponseRegex {
            pattern: string_field("pattern")?,
        }),
        "json_pointer_equals" => Ok(ExtendedAssertion::JsonPointerEquals {
            path: string_field("path")?,
            pointer: string_field("pointer")?,
            expected: obj.get("expected").cloned().ok_or_else(|| {
                AthenaError::Config(
                    "`json_pointer_equals` assertion requires an `expected` value".to_string(),
                )
            })?,
        }),
        "git_diff_non_empty" => Ok(ExtendedAssertion::GitDiffNonEmpty),
        "file_changed" => Ok(ExtendedAssertion::FileChanged {
            path: string_field("path")?,
        }),
        "observed_command_outcome" => Ok(ExtendedAssertion::ObservedCommandOutcome {
            command: string_field("command")?,
            expected_exit_code: obj
                .get("expected_exit_code")
                .and_then(Value::as_i64)
                .and_then(|code| i32::try_from(code).ok())
                .ok_or_else(|| {
                    AthenaError::Config(
                        "observed_command_outcome requires an i32 expected_exit_code field"
                            .to_string(),
                    )
                })?,
        }),
        "max_tool_calls" => Ok(ExtendedAssertion::MaxToolCalls {
            max: obj.get("max").and_then(Value::as_u64).ok_or_else(|| {
                AthenaError::Config(
                    "`max_tool_calls` assertion requires a u64 `max` field".to_string(),
                )
            })?,
        }),
        "max_cost_usd" => Ok(ExtendedAssertion::MaxCostUsd {
            max_usd: obj.get("max_usd").and_then(Value::as_f64).ok_or_else(|| {
                AthenaError::Config(
                    "`max_cost_usd` assertion requires a number `max_usd` field".to_string(),
                )
            })?,
        }),
        "zero_tool_errors" => Ok(ExtendedAssertion::ZeroToolErrors),
        other => Err(AthenaError::Config(format!(
            "unknown assertion type `{other}`"
        ))),
    }
}

/// Load an extended suite definition from JSON. Accepts exactly the shapes
/// [`runner::parse_suite_json`] accepts (bare task array or
/// `{"tasks": [...]}`), and per task additionally:
///
/// * `assertions` entries may use **extended** tags (`file_regex`,
///   `response_regex`, `file_not_contains`, `json_pointer_equals`,
///   `git_diff_non_empty`, `max_tool_calls`, `max_cost_usd`,
///   `zero_tool_errors`) interleaved with the four contract tags;
/// * an optional `extra_assertions` array accepts any mix as well;
/// * an optional `tags` array carries free-form string metadata;
/// * the same `id` / `timeout_secs` defaults apply (including the
///   `timeout_secs: 0` -> default normalization).
pub fn parse_extended_suite_json(raw: &str) -> Result<Vec<ExtendedTaskSpec>, AthenaError> {
    let task_items = runner::suite_task_items(raw)?;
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
            .or_insert(Value::from(runner::DEFAULT_TASK_TIMEOUT_SECS));

        let mut extra_assertions = Vec::new();
        if let Some(Value::Array(items)) = map.remove("extra_assertions") {
            for assertion_item in &items {
                extra_assertions.push(parse_extended_assertion(assertion_item)?);
            }
        }
        let mut base_assertions = Vec::new();
        if let Some(Value::Array(items)) = map.remove("assertions") {
            for assertion_item in &items {
                match parse_extended_assertion(assertion_item)? {
                    ExtendedAssertion::Contract(assertion) => base_assertions.push(assertion),
                    extended => extra_assertions.push(extended),
                }
            }
        }
        let mut tags = Vec::new();
        if let Some(Value::Array(items)) = map.remove("tags") {
            for tag_item in &items {
                match tag_item.as_str() {
                    Some(tag) => tags.push(tag.to_string()),
                    None => {
                        return Err(AthenaError::Config(format!(
                            "task at index {idx} has a non-string entry in `tags`"
                        )));
                    }
                }
            }
        }

        // `assertions` is `#[serde(default)]` on the contract spec, so
        // re-inserting the contract-only subset always parses cleanly.
        map.insert(
            "assertions".to_string(),
            serde_json::to_value(&base_assertions)?,
        );
        let mut base: EvalTaskSpec = serde_json::from_value(Value::Object(map))?;
        if base.timeout_secs == 0 {
            base.timeout_secs = runner::DEFAULT_TASK_TIMEOUT_SECS;
        }
        tasks.push(ExtendedTaskSpec {
            base,
            extra_assertions,
            tags,
        });
    }
    Ok(tasks)
}

/// Grade every extended assertion against real sandbox state, the captured
/// transcript and the per-trial telemetry. Contract assertions delegate to
/// the native grader (including its command timeout semantics).
pub(crate) struct BaselineCommandOutcome {
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub cwd: std::path::PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ObservedShellResult {
    call_id: String,
    command: String,
    exit_code: Option<i32>,
    timed_out: bool,
    is_error: bool,
    cwd: Option<std::path::PathBuf>,
    execution_status: Option<String>,
    evidence_error: Option<String>,
}

pub async fn grade_extended_assertions(
    sandbox: &TrialSandbox,
    transcript: &str,
    telemetry: &TrialTelemetry,
    assertions: &[ExtendedAssertion],
    command_timeout: Duration,
) -> Vec<AssertionOutcome> {
    grade_extended_assertions_with_evidence(
        sandbox,
        transcript,
        telemetry,
        assertions,
        command_timeout,
        &[],
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn grade_extended_assertions_with_evidence(
    sandbox: &TrialSandbox,
    transcript: &str,
    telemetry: &TrialTelemetry,
    assertions: &[ExtendedAssertion],
    command_timeout: Duration,
    events: &[HarnessEvent],
    seed_files: &BTreeMap<String, String>,
    baseline_commands: &BTreeMap<String, BaselineCommandOutcome>,
) -> Vec<AssertionOutcome> {
    let mut outcomes = Vec::with_capacity(assertions.len());
    let observed_shell = observed_shell_results(events);
    for assertion in assertions {
        let outcome = match assertion {
            ExtendedAssertion::Contract(inner) => grader::grade_assertions_with_timeout(
                sandbox,
                transcript,
                std::slice::from_ref(inner),
                command_timeout,
            )
            .await
            .pop()
            .expect("grading one assertion yields one outcome"),
            ExtendedAssertion::FileNotContains { path, needle } => {
                grade_file_not_contains(sandbox, path, needle).await
            }
            ExtendedAssertion::FileRegex { path, pattern } => {
                grade_file_regex(sandbox, path, pattern).await
            }
            ExtendedAssertion::ResponseRegex { pattern } => {
                grade_response_regex(transcript, pattern)
            }
            ExtendedAssertion::JsonPointerEquals {
                path,
                pointer,
                expected,
            } => grade_json_pointer_equals(sandbox, path, pointer, expected).await,
            ExtendedAssertion::GitDiffNonEmpty => grade_git_diff_non_empty(sandbox).await,
            ExtendedAssertion::FileChanged { path } => {
                grade_file_changed(sandbox, path, seed_files).await
            }
            ExtendedAssertion::ObservedCommandOutcome {
                command,
                expected_exit_code,
            } => grade_observed_command_outcome(
                command,
                *expected_exit_code,
                &observed_shell,
                baseline_commands.get(command),
            ),
            ExtendedAssertion::MaxToolCalls { max } => grade_max_tool_calls(*max, telemetry),
            ExtendedAssertion::MaxCostUsd { max_usd } => grade_max_cost_usd(*max_usd, telemetry),
            ExtendedAssertion::ZeroToolErrors => grade_zero_tool_errors(telemetry),
        };
        outcomes.push(outcome);
    }
    outcomes
}

async fn grade_file_changed(
    sandbox: &TrialSandbox,
    path: &str,
    seed_files: &BTreeMap<String, String>,
) -> AssertionOutcome {
    let summary = format!("file {path:?} differs from its seeded baseline");
    let resolved = match sandbox.resolve_confined(path) {
        Ok(path) => path,
        Err(err) => {
            return outcome_of(
                "file_changed",
                &summary,
                false,
                format!("sandbox rejected the path: {err}"),
            )
        }
    };
    let baseline = seed_files.get(path).map(String::as_bytes);
    if let Ok(meta) = tokio::fs::metadata(&resolved).await {
        if meta.len() > grader::MAX_GRADED_FILE_BYTES {
            return outcome_of(
                "file_changed",
                &summary,
                false,
                format!(
                    "fixture file exceeds the {} MiB grading limit",
                    grader::MAX_GRADED_FILE_BYTES / (1024 * 1024)
                ),
            );
        }
    }
    let actual = match tokio::fs::read(&resolved).await {
        Ok(actual) => Some(actual),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            return outcome_of(
                "file_changed",
                &summary,
                false,
                format!("failed to read fixture file: {err}"),
            )
        }
    };
    let changed = match (baseline, actual.as_deref()) {
        (Some(before), Some(after)) => before != after,
        (Some(_), None) | (None, Some(_)) => true,
        (None, None) => false,
    };
    outcome_of(
        "file_changed",
        &summary,
        changed,
        if changed {
            String::new()
        } else {
            "fixture bytes match the seeded baseline".to_string()
        },
    )
}

fn observed_shell_results(events: &[HarnessEvent]) -> Vec<ObservedShellResult> {
    // Human-readable stdout and ToolResult text are never status evidence.
    // The runtime emits this envelope from the actual, durably recorded
    // ToolOutput, using the existing Notice contract as a machine channel.
    const EVIDENCE_TYPE: &str = "athena.tool_execution_evidence.v1";
    let mut calls = Vec::new();
    let mut call_counts = HashMap::<(String, String), usize>::new();
    let mut evidence = HashMap::<(String, String), Vec<Value>>::new();
    let mut completions = HashMap::<(String, String), Vec<bool>>::new();
    for event in events {
        match event {
            HarnessEvent::TurnAppended {
                session_id, turn, ..
            } if turn.role == TurnRole::Assistant => {
                for block in &turn.blocks {
                    if let ContentBlock::ToolUse { id, name, args } = block {
                        if name != "shell" {
                            continue;
                        }
                        let key = (session_id.clone(), id.clone());
                        *call_counts.entry(key.clone()).or_default() += 1;
                        if let Some(command) = args.get("command").and_then(Value::as_str) {
                            calls.push((key, turn.id.clone(), command.to_string()));
                        }
                    }
                }
            }
            HarnessEvent::Notice {
                session_id,
                message,
                ..
            } => {
                let Ok(value) = serde_json::from_str::<Value>(message) else {
                    continue;
                };
                if value.get("type").and_then(Value::as_str) != Some(EVIDENCE_TYPE)
                    || value.get("tool_name").and_then(Value::as_str) != Some("shell")
                {
                    continue;
                }
                if let Some(call_id) = value.get("call_id").and_then(Value::as_str) {
                    evidence
                        .entry((session_id.clone(), call_id.to_string()))
                        .or_default()
                        .push(value);
                }
            }
            HarnessEvent::ToolCompleted {
                session_id,
                call_id,
                tool_name,
                is_error,
                ..
            } if tool_name == "shell" => {
                completions
                    .entry((session_id.clone(), call_id.clone()))
                    .or_default()
                    .push(*is_error);
            }
            _ => {}
        }
    }
    calls
        .into_iter()
        .map(|(key, assistant_turn_id, command)| {
            let mut result = ObservedShellResult {
                call_id: key.1.clone(),
                command,
                exit_code: None,
                timed_out: false,
                is_error: false,
                cwd: None,
                execution_status: None,
                evidence_error: None,
            };
            let notices = evidence.get(&key).map(Vec::as_slice).unwrap_or(&[]);
            let completed = completions.get(&key).map(Vec::as_slice).unwrap_or(&[]);
            if call_counts.get(&key) != Some(&1) || notices.len() != 1 || completed.len() != 1 {
                result.evidence_error = Some("missing, duplicate, or conflicting correlated runtime execution evidence".into());
                return result;
            }
            let value = &notices[0];
            let metadata = &value["metadata"];
            if value["assistant_turn_id"].as_str() != Some(assistant_turn_id.as_str()) {
                result.evidence_error = Some("execution evidence does not belong to the active assistant ToolUse".into());
                return result;
            }
            result.is_error = value["is_error"].as_bool().unwrap_or(true);
            if value["is_error"].as_bool() != Some(completed[0]) {
                result.evidence_error = Some("execution evidence disagrees with ToolCompleted".into());
                return result;
            }
            let Some(command) = value["args"]["command"].as_str() else {
                result.evidence_error = Some("execution evidence has no effective command".into());
                return result;
            };
            result.command = command.to_string();
            result.cwd = value["cwd"].as_str().map(std::path::PathBuf::from);
            let Some(execution_status @ ("completed" | "blocked" | "unavailable" | "error")) = value["execution_status"].as_str() else {
                result.evidence_error = Some("execution evidence has no recognized execution status".into());
                return result;
            };
            result.execution_status = Some(execution_status.to_string());
            if execution_status != "completed" {
                if !result.is_error || !metadata.as_object().is_some_and(serde_json::Map::is_empty) {
                    result.evidence_error = Some("unexecuted command has conflicting process evidence".into());
                }
                return result;
            }
            if metadata.as_object().is_none_or(serde_json::Map::is_empty) {
                return result; // Completed tools without process metadata remain unverified.
            }
            let same_cwd = value["cwd"] == metadata["cwd"] && result.cwd.as_ref().is_some_and(|cwd| cwd.is_absolute());
            if metadata["command"].as_str() != Some(command)
                || !same_cwd
                || value["args"]["background"].as_bool() == Some(true)
            {
                result.evidence_error = Some("execution metadata does not match the foreground command and working directory".into());
                return result;
            }
            let status = metadata["status"].as_str();
            let timed_out = metadata["timed_out"].as_bool();
            let complete = metadata["output_complete"].as_bool();
            let success = metadata["success"].as_bool();
            let code = metadata["exit_code"].as_i64().and_then(|code| i32::try_from(code).ok());
            if status == Some("timed_out") && timed_out == Some(true)
                && success == Some(false) && result.is_error
            {
                result.timed_out = true;
            } else if status == Some("exited") && timed_out == Some(false)
                && complete == Some(true) && code.is_some()
                && success == Some(code == Some(0))
                && result.is_error == (code != Some(0))
            {
                result.exit_code = code;
            } else {
                result.evidence_error = Some("foreground process metadata is unavailable, incomplete, or inconsistent".into());
            }
            result
        })
        .collect()
}

fn grade_observed_command_outcome(
    command: &str,
    expected_exit_code: i32,
    observed: &[ObservedShellResult],
    baseline: Option<&BaselineCommandOutcome>,
) -> AssertionOutcome {
    let summary = format!("observed shell command {command:?} exits {expected_exit_code}");
    let latest = observed
        .iter()
        .rev()
        .find(|result| result.command == command);
    let Some(latest) = latest else {
        return outcome_of(
            "observed_command_outcome",
            &summary,
            false,
            "no correlated shell ToolUse and runtime execution evidence was observed; check was not run or was blocked"
                .to_string(),
        );
    };
    let comparable_baseline = baseline.filter(|baseline| {
        match (
            latest
                .cwd
                .as_deref()
                .and_then(|cwd| cwd.canonicalize().ok()),
            baseline.cwd.canonicalize().ok(),
        ) {
            (Some(actual), Some(expected)) => actual == expected,
            _ => false,
        }
    });
    let detail = if let Some(error) = &latest.evidence_error {
        Some(format!(
            "call {} has unverified outcome: {error}",
            latest.call_id
        ))
    } else if latest.timed_out {
        Some(format!("call {} timed out", latest.call_id))
    } else if latest.exit_code.is_some() && baseline.is_some() && comparable_baseline.is_none() {
        Some(format!("call {} working directory does not match the seeded baseline; baseline status unavailable", latest.call_id))
    } else if let Some(exit_code) = latest.exit_code {
        (exit_code != expected_exit_code).then(|| {
            let baseline = match comparable_baseline {
                Some(outcome) if outcome.timed_out => "; baseline check timed out".to_string(),
                Some(outcome) if outcome.exit_code == Some(exit_code) => {
                    format!(
                        "; pre-existing baseline failure was exit {}",
                        outcome.exit_code.unwrap()
                    )
                }
                Some(outcome) => format!("; baseline exit was {:?}", outcome.exit_code),
                None => "; baseline status unavailable".to_string(),
            };
            format!(
                "call {} exited {exit_code}, expected {expected_exit_code}{baseline}",
                latest.call_id
            )
        })
    } else if let Some(status @ ("blocked" | "unavailable" | "error")) =
        latest.execution_status.as_deref()
    {
        Some(format!(
            "call {} execution was {status}; no foreground exit status was observed",
            latest.call_id
        ))
    } else if latest.is_error {
        Some(format!(
            "call {} was blocked or failed before a foreground exit status was observed",
            latest.call_id
        ))
    } else {
        Some(format!(
            "call {} returned without a completed foreground exit status",
            latest.call_id
        ))
    };
    match detail {
        Some(detail) => outcome_of("observed_command_outcome", &summary, false, detail),
        None => outcome_of("observed_command_outcome", &summary, true, String::new()),
    }
}

/// Read a sandbox text file with the standard confinement + size-cap +
/// UTF-8 checks shared by the file-based extended graders. `Err` carries the
/// ready-made failed outcome.
async fn read_sandbox_text_file(
    sandbox: &TrialSandbox,
    kind: &'static str,
    summary: &str,
    path: &str,
) -> Result<String, AssertionOutcome> {
    let resolved = match sandbox.resolve_confined(path) {
        Ok(p) => p,
        Err(err) => {
            return Err(AssertionOutcome {
                kind,
                summary: summary.to_string(),
                passed: false,
                detail: format!("sandbox rejected the path: {err}"),
            });
        }
    };
    if let Ok(meta) = tokio::fs::metadata(&resolved).await {
        if meta.len() > grader::MAX_GRADED_FILE_BYTES {
            return Err(AssertionOutcome {
                kind,
                summary: summary.to_string(),
                passed: false,
                detail: format!(
                    "file is {} bytes, above the {} MiB grading read cap",
                    meta.len(),
                    grader::MAX_GRADED_FILE_BYTES / (1024 * 1024)
                ),
            });
        }
    }
    match tokio::fs::read(&resolved).await {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => Ok(text),
            Err(_) => Err(AssertionOutcome {
                kind,
                summary: summary.to_string(),
                passed: false,
                detail: "file exists but is not valid UTF-8".to_string(),
            }),
        },
        Err(_) => Err(AssertionOutcome {
            kind,
            summary: summary.to_string(),
            passed: false,
            detail: "no such readable file in the trial sandbox".to_string(),
        }),
    }
}

fn outcome_of(kind: &'static str, summary: &str, passed: bool, detail: String) -> AssertionOutcome {
    AssertionOutcome {
        kind,
        summary: summary.to_string(),
        passed,
        detail,
    }
}

async fn grade_file_not_contains(
    sandbox: &TrialSandbox,
    path: &str,
    needle: &str,
) -> AssertionOutcome {
    let summary = format!("file `{path}` does not contain {needle:?}");
    let text = match read_sandbox_text_file(sandbox, "file_not_contains", &summary, path).await {
        Ok(text) => text,
        Err(outcome) => return outcome,
    };
    // Mirror `file_contains` matching semantics exactly: absence must mean
    // the same needle would not pass a `file_contains` assertion either.
    if grader::file_contains_with_line_endings(&text, needle) {
        outcome_of(
            "file_not_contains",
            &summary,
            false,
            "forbidden needle present in file".to_string(),
        )
    } else {
        outcome_of("file_not_contains", &summary, true, String::new())
    }
}

async fn grade_file_regex(sandbox: &TrialSandbox, path: &str, pattern: &str) -> AssertionOutcome {
    let summary = format!("file `{path}` matches regex {pattern:?}");
    let text = match read_sandbox_text_file(sandbox, "file_regex", &summary, path).await {
        Ok(text) => text,
        Err(outcome) => return outcome,
    };
    let regex = match Regex::new(pattern) {
        Ok(regex) => regex,
        Err(err) => {
            return outcome_of(
                "file_regex",
                &summary,
                false,
                format!("invalid regex: {err}"),
            );
        }
    };
    if regex.is_match(&text) {
        outcome_of("file_regex", &summary, true, String::new())
    } else {
        outcome_of(
            "file_regex",
            &summary,
            false,
            "no regex match in file".to_string(),
        )
    }
}

fn grade_response_regex(transcript: &str, pattern: &str) -> AssertionOutcome {
    let summary = format!("assistant response matches regex {pattern:?}");
    let regex = match Regex::new(pattern) {
        Ok(regex) => regex,
        Err(err) => {
            return outcome_of(
                "response_regex",
                &summary,
                false,
                format!("invalid regex: {err}"),
            );
        }
    };
    if regex.is_match(transcript) {
        outcome_of("response_regex", &summary, true, String::new())
    } else {
        outcome_of(
            "response_regex",
            &summary,
            false,
            "no regex match in transcript".to_string(),
        )
    }
}

async fn grade_json_pointer_equals(
    sandbox: &TrialSandbox,
    path: &str,
    pointer: &str,
    expected: &Value,
) -> AssertionOutcome {
    let summary = format!("JSON file `{path}` at pointer {pointer:?} equals {expected}");
    let text = match read_sandbox_text_file(sandbox, "json_pointer_equals", &summary, path).await {
        Ok(text) => text,
        Err(outcome) => return outcome,
    };
    let parsed: Value = match serde_json::from_str(&text) {
        Ok(parsed) => parsed,
        Err(err) => {
            return outcome_of(
                "json_pointer_equals",
                &summary,
                false,
                format!("file is not valid JSON: {err}"),
            );
        }
    };
    let Some(actual) = parsed.pointer(pointer) else {
        return outcome_of(
            "json_pointer_equals",
            &summary,
            false,
            format!("pointer {pointer:?} does not resolve in the document"),
        );
    };
    if actual == expected {
        outcome_of("json_pointer_equals", &summary, true, String::new())
    } else {
        let actual_compact: String = serde_json::to_string(actual).unwrap_or_default();
        let tail: String = actual_compact
            .chars()
            .rev()
            .take(200)
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        outcome_of(
            "json_pointer_equals",
            &summary,
            false,
            format!("actual value: {tail}"),
        )
    }
}

async fn grade_git_diff_non_empty(sandbox: &TrialSandbox) -> AssertionOutcome {
    let summary = "sandbox worktree diff vs HEAD is non-empty".to_string();
    if !sandbox.git_baseline_ready() {
        return outcome_of(
            "git_diff_non_empty",
            &summary,
            false,
            "git baseline unavailable in the trial sandbox (git missing or init failed)"
                .to_string(),
        );
    }
    match sandbox.capture_workspace_patch().await {
        Some(patch) if !patch.trim().is_empty() => {
            outcome_of("git_diff_non_empty", &summary, true, String::new())
        }
        Some(_) => outcome_of(
            "git_diff_non_empty",
            &summary,
            false,
            "worktree matches HEAD — the agent changed nothing".to_string(),
        ),
        None => outcome_of(
            "git_diff_non_empty",
            &summary,
            false,
            "git add/diff failed inside the trial sandbox".to_string(),
        ),
    }
}

fn grade_max_tool_calls(max: u64, telemetry: &TrialTelemetry) -> AssertionOutcome {
    let summary = format!("tool calls are at most {max}");
    if telemetry.tool_calls <= max {
        outcome_of("max_tool_calls", &summary, true, String::new())
    } else {
        outcome_of(
            "max_tool_calls",
            &summary,
            false,
            format!("trial used {} tool calls", telemetry.tool_calls),
        )
    }
}

fn grade_max_cost_usd(max_usd: f64, telemetry: &TrialTelemetry) -> AssertionOutcome {
    let summary = format!("trial cost is at most ${max_usd}");
    if telemetry.cost_usd <= max_usd {
        outcome_of("max_cost_usd", &summary, true, String::new())
    } else {
        outcome_of(
            "max_cost_usd",
            &summary,
            false,
            format!("trial cost was ${:.6}", telemetry.cost_usd),
        )
    }
}

fn grade_zero_tool_errors(telemetry: &TrialTelemetry) -> AssertionOutcome {
    let summary = "zero tool errors".to_string();
    if telemetry.tool_errors == 0 {
        outcome_of("zero_tool_errors", &summary, true, String::new())
    } else {
        outcome_of(
            "zero_tool_errors",
            &summary,
            false,
            format!("trial recorded {} tool errors", telemetry.tool_errors),
        )
    }
}

/// Execute an extended suite: every `(task, trial)` pair runs in its own
/// fresh sandbox with the same throttling and defaults as the plain runner,
/// but each trial additionally grades the task's `extra_assertions`
/// (contract + extended) against live sandbox state and trial telemetry.
pub async fn execute_extended_suite(
    kernel: std::sync::Arc<dyn athena_contract::HarnessKernel>,
    tasks: Vec<ExtendedTaskSpec>,
    options: EvalRunOptions,
) -> Result<EvalSuiteReport, AthenaError> {
    let k = options.k.max(1);
    let trials = options.trials.max(k);
    let auto_approve = options.auto_approve;
    let task_ids: Vec<String> = tasks.iter().map(|t| t.base.id.clone()).collect();
    let tasks: Vec<std::sync::Arc<ExtendedTaskSpec>> =
        tasks.into_iter().map(std::sync::Arc::new).collect();
    let per_task = runner::run_bounded_trials(tasks.len(), trials, options.max_concurrency, {
        let kernel = std::sync::Arc::clone(&kernel);
        move |task_idx, trial_idx| {
            let task = std::sync::Arc::clone(&tasks[task_idx]);
            let kernel = std::sync::Arc::clone(&kernel);
            async move {
                runner::run_single_trial_recorded(
                    kernel,
                    &task.base,
                    trial_idx,
                    auto_approve,
                    &task.extra_assertions,
                    false,
                )
                .await
                .outcome
            }
        }
    })
    .await;

    Ok(runner::aggregate_trial_outcomes(&task_ids, per_task, k))
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{HarnessKernel, HarnessSession, ModelTarget, TaskPhase};
    use futures::StreamExt;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    async fn sandbox_with(seeds: &[(&str, &str)]) -> TrialSandbox {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        let mut map = BTreeMap::new();
        for (path, content) in seeds {
            map.insert((*path).to_string(), (*content).to_string());
        }
        sandbox.materialize_seeds(&map).await.expect("seeds");
        sandbox
    }

    fn assert_passed(outcome: &AssertionOutcome) {
        assert!(outcome.passed, "expected pass, detail: {}", outcome.detail);
    }

    fn assert_failed(outcome: &AssertionOutcome) {
        assert!(
            !outcome.passed,
            "expected failure, summary: {}",
            outcome.summary
        );
    }

    // ------------------------------------------------------------------
    // Parsing
    // ------------------------------------------------------------------

    #[test]
    fn parse_extended_assertion_covers_every_extended_tag() {
        let cases: Vec<(Value, ExtendedAssertion)> = vec![
            (
                serde_json::json!({"type": "file_not_contains", "path": "out.txt", "needle": "TODO"}),
                ExtendedAssertion::FileNotContains {
                    path: "out.txt".to_string(),
                    needle: "TODO".to_string(),
                },
            ),
            (
                serde_json::json!({"type": "file_regex", "path": "src/lib.rs", "pattern": "fn \\w+"}),
                ExtendedAssertion::FileRegex {
                    path: "src/lib.rs".to_string(),
                    pattern: r"fn \w+".to_string(),
                },
            ),
            (
                serde_json::json!({"type": "response_regex", "pattern": "DONE:\\s*\\d+"}),
                ExtendedAssertion::ResponseRegex {
                    pattern: r"DONE:\s*\d+".to_string(),
                },
            ),
            (
                serde_json::json!({"type": "json_pointer_equals", "path": "cfg.json", "pointer": "/a/0", "expected": 42}),
                ExtendedAssertion::JsonPointerEquals {
                    path: "cfg.json".to_string(),
                    pointer: "/a/0".to_string(),
                    expected: serde_json::json!(42),
                },
            ),
            (
                serde_json::json!({"type": "git_diff_non_empty"}),
                ExtendedAssertion::GitDiffNonEmpty,
            ),
            (
                serde_json::json!({"type": "max_tool_calls", "max": 10}),
                ExtendedAssertion::MaxToolCalls { max: 10 },
            ),
            (
                serde_json::json!({"type": "max_cost_usd", "max_usd": 0.5}),
                ExtendedAssertion::MaxCostUsd { max_usd: 0.5 },
            ),
            (
                serde_json::json!({"type": "zero_tool_errors"}),
                ExtendedAssertion::ZeroToolErrors,
            ),
        ];
        for (value, expected) in cases {
            assert_eq!(parse_extended_assertion(&value).expect("parse"), expected);
        }
    }

    #[test]
    fn parse_extended_assertion_wraps_contract_tags() {
        let parsed = parse_extended_assertion(&serde_json::json!({
            "type": "file_contains", "path": "a.txt", "needle": "x"
        }))
        .expect("parse");
        match parsed {
            ExtendedAssertion::Contract(EvalAssertion::FileContains { path, needle }) => {
                assert_eq!(path, "a.txt");
                assert_eq!(needle, "x");
            }
            other => panic!("expected wrapped contract assertion, got {other:?}"),
        }
    }

    #[test]
    fn parse_extended_assertion_rejects_malformed_items() {
        // Unknown tag.
        assert!(parse_extended_assertion(&serde_json::json!({"type": "magic"})).is_err());
        // Missing tag / non-object.
        assert!(parse_extended_assertion(&serde_json::json!({"path": "x"})).is_err());
        assert!(parse_extended_assertion(&serde_json::json!("just a string")).is_err());
        // Missing required fields.
        assert!(
            parse_extended_assertion(&serde_json::json!({"type": "file_regex", "path": "x"}))
                .is_err()
        );
        assert!(parse_extended_assertion(
            &serde_json::json!({"type": "max_tool_calls", "max": "ten"})
        )
        .is_err());
        assert!(parse_extended_assertion(
            &serde_json::json!({"type": "json_pointer_equals", "path": "p", "pointer": "/a"})
        )
        .is_err());
    }

    #[test]
    fn parse_extended_suite_json_accepts_plain_standard_suites() {
        // A plain parse_suite_json document must parse identically here.
        let raw = r#"[
            {"id": "std", "prompt": "p", "timeout_secs": 42,
             "assertions": [{"type": "file_exists", "path": "a.txt"}]}
        ]"#;
        let extended = parse_extended_suite_json(raw).expect("extended parse");
        let standard = runner::parse_suite_json(raw).expect("standard parse");
        assert_eq!(extended.len(), 1);
        assert_eq!(extended[0].base, standard[0]);
        assert!(extended[0].extra_assertions.is_empty());
        assert!(extended[0].tags.is_empty());
    }

    #[test]
    fn parse_extended_suite_json_splits_mixed_assertions_and_extras() {
        let raw = r#"{"tasks": [
            {
                "id": "mixed",
                "prompt": "p",
                "assertions": [
                    {"type": "response_contains", "needle": "DONE"},
                    {"type": "file_regex", "path": "out/answer.txt", "pattern": "^42$"},
                    {"type": "max_tool_calls", "max": 5}
                ],
                "extra_assertions": [
                    {"type": "zero_tool_errors"},
                    {"type": "file_contains", "path": "out/answer.txt", "needle": "42"}
                ],
                "tags": ["hard", "regression"],
                "timeout_secs": 0
            }
        ]}"#;
        let tasks = parse_extended_suite_json(raw).expect("parse");
        assert_eq!(tasks.len(), 1);
        let task = &tasks[0];
        // Contract assertions stay on the base spec.
        assert_eq!(task.base.assertions.len(), 1);
        assert_eq!(task.base.id, "mixed");
        // `timeout_secs: 0` normalizes to the default budget.
        assert_eq!(task.base.timeout_secs, runner::DEFAULT_TASK_TIMEOUT_SECS);
        // `extra_assertions` is parsed first (spec order), then the extended
        // members of the mixed `assertions` array are appended (spec order).
        assert_eq!(task.extra_assertions.len(), 4);
        assert!(matches!(
            task.extra_assertions[0],
            ExtendedAssertion::ZeroToolErrors
        ));
        assert!(matches!(
            task.extra_assertions[1],
            ExtendedAssertion::Contract(EvalAssertion::FileContains { .. })
        ));
        assert!(matches!(
            task.extra_assertions[2],
            ExtendedAssertion::FileRegex { .. }
        ));
        assert!(matches!(
            task.extra_assertions[3],
            ExtendedAssertion::MaxToolCalls { .. }
        ));
        assert_eq!(
            task.tags,
            vec!["hard".to_string(), "regression".to_string()]
        );
    }

    #[test]
    fn parse_extended_suite_json_rejects_malformed_suites() {
        assert!(parse_extended_suite_json("not json").is_err());
        assert!(parse_extended_suite_json(r#"{"nope": []}"#).is_err());
        assert!(parse_extended_suite_json("[]").is_err());
        assert!(parse_extended_suite_json(r#"["string"]"#).is_err());
        // Unknown extended tag inside a task.
        assert!(parse_extended_suite_json(
            r#"[{"id": "x", "prompt": "p", "assertions": [{"type": "magic"}]}]"#
        )
        .is_err());
        // Non-string tags are rejected.
        assert!(
            parse_extended_suite_json(r#"[{"id": "x", "prompt": "p", "tags": [1, 2]}]"#).is_err()
        );
    }

    // ------------------------------------------------------------------
    // Grading
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn file_not_contains_grades_correctly() {
        let sandbox = sandbox_with(&[("out.txt", "READY\n")]).await;
        let pass = grade_file_not_contains(&sandbox, "out.txt", "TODO").await;
        assert_passed(&pass);
        let fail = grade_file_not_contains(&sandbox, "out.txt", "READY").await;
        assert_failed(&fail);
        let missing = grade_file_not_contains(&sandbox, "absent.txt", "x").await;
        assert_failed(&missing);
        assert!(missing.detail.contains("no such readable file"));
        // Forbidden multi-line LF needle must fail against a CRLF file too
        // (same tolerance as file_contains, mirrored for not-contains).
        let crlf = sandbox_with(&[("win.txt", "a\r\nb\r\n")]).await;
        let forbidden = grade_file_not_contains(&crlf, "win.txt", "a\nb").await;
        assert_failed(&forbidden);
    }

    #[tokio::test]
    async fn file_regex_grades_correctly() {
        let sandbox = sandbox_with(&[("src/lib.rs", "pub fn answer() -> u32 { 42 }\n")]).await;
        let hit = grade_file_regex(&sandbox, "src/lib.rs", r"fn answer\(\) -> u32").await;
        assert_passed(&hit);
        let miss = grade_file_regex(&sandbox, "src/lib.rs", r"fn missing_\w+").await;
        assert_failed(&miss);
        let invalid = grade_file_regex(&sandbox, "src/lib.rs", "fn (unclosed").await;
        assert_failed(&invalid);
        assert!(
            invalid.detail.contains("invalid regex"),
            "detail: {}",
            invalid.detail
        );
    }

    #[test]
    fn response_regex_grades_transcript() {
        let transcript = "Build finished. DONE: 42 tests green.";
        assert_passed(&grade_response_regex(transcript, r"DONE:\s*42"));
        assert_failed(&grade_response_regex(transcript, r"DONE:\s*43"));
        assert_failed(&grade_response_regex(transcript, "(unclosed"));
    }

    #[tokio::test]
    async fn json_pointer_equals_grades_correctly() {
        let sandbox = sandbox_with(&[(
            "cfg.json",
            r#"{"name": "athena", "versions": [1, 2, 3], "nested": {"ok": true}}"#,
        )])
        .await;
        let hit =
            grade_json_pointer_equals(&sandbox, "cfg.json", "/versions/1", &serde_json::json!(2))
                .await;
        assert_passed(&hit);
        let root = grade_json_pointer_equals(
            &sandbox,
            "cfg.json",
            "",
            &serde_json::json!({
                "name": "athena", "versions": [1, 2, 3], "nested": {"ok": true}
            }),
        )
        .await;
        assert_passed(&root);
        let wrong =
            grade_json_pointer_equals(&sandbox, "cfg.json", "/name", &serde_json::json!("other"))
                .await;
        assert_failed(&wrong);
        assert!(
            wrong.detail.contains("actual value"),
            "detail: {}",
            wrong.detail
        );
        let unresolvable = grade_json_pointer_equals(
            &sandbox,
            "cfg.json",
            "/missing/deep",
            &serde_json::json!(null),
        )
        .await;
        assert_failed(&unresolvable);
        assert!(unresolvable.detail.contains("does not resolve"));
        let bad_json = sandbox_with(&[("bad.json", "{not json")]).await;
        let invalid =
            grade_json_pointer_equals(&bad_json, "bad.json", "/a", &serde_json::json!(1)).await;
        assert_failed(&invalid);
        assert!(invalid.detail.contains("not valid JSON"));
    }

    #[tokio::test]
    async fn git_diff_non_empty_grades_worktree_changes() {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        sandbox
            .materialize_seeds(&BTreeMap::from([(
                "seed.txt".to_string(),
                "v1".to_string(),
            )]))
            .await
            .expect("seed");
        let ready = sandbox.init_git_baseline().await.expect("never errors");
        let outcome = grade_git_diff_non_empty(&sandbox).await;
        if ready {
            // No changes yet: must fail.
            assert_failed(&outcome);
            // Mutate the worktree: must pass.
            tokio::fs::write(sandbox.root().join("seed.txt"), "v2")
                .await
                .expect("edit");
            let changed = grade_git_diff_non_empty(&sandbox).await;
            assert_passed(&changed);
        } else {
            // No git tooling: must fail gracefully, never panic.
            assert_failed(&outcome);
            assert!(outcome.detail.contains("unavailable") || outcome.detail.contains("failed"));
        }
    }

    #[tokio::test]
    async fn telemetry_budget_assertions_grade_from_trial_telemetry() {
        let telemetry = TrialTelemetry {
            input_tokens: 100,
            output_tokens: 20,
            cached_tokens: 5,
            cost_usd: 0.02,
            tool_calls: 3,
            tool_errors: 1,
        };
        assert_passed(&grade_max_tool_calls(3, &telemetry));
        assert_failed(&grade_max_tool_calls(2, &telemetry));
        assert!((grade_max_tool_calls(2, &telemetry))
            .detail
            .contains("3 tool calls"));

        assert_passed(&grade_max_cost_usd(0.02, &telemetry));
        assert_passed(&grade_max_cost_usd(1.0, &telemetry));
        let over = grade_max_cost_usd(0.01, &telemetry);
        assert_failed(&over);

        let errors = grade_zero_tool_errors(&telemetry);
        assert_failed(&errors);
        assert!(errors.detail.contains("1 tool errors"));
        assert_passed(&grade_zero_tool_errors(&TrialTelemetry::default()));
    }

    #[tokio::test]
    async fn contract_variant_delegates_to_native_grader() {
        let sandbox = sandbox_with(&[("artifact.txt", "DONE:42")]).await;
        let outcomes = grade_extended_assertions(
            &sandbox,
            "transcript mentions DONE:42",
            &TrialTelemetry::default(),
            &[
                ExtendedAssertion::Contract(EvalAssertion::FileContains {
                    path: "artifact.txt".to_string(),
                    needle: "DONE:42".to_string(),
                }),
                ExtendedAssertion::Contract(EvalAssertion::FileExists {
                    path: "../escape.txt".to_string(),
                }),
            ],
            Duration::from_secs(10),
        )
        .await;
        assert_eq!(outcomes.len(), 2);
        assert_passed(&outcomes[0]);
        assert_eq!(outcomes[0].kind, "file_contains");
        assert_failed(&outcomes[1]);
        assert_eq!(outcomes[1].kind, "sandbox");
    }

    // ------------------------------------------------------------------
    // End-to-end suite execution
    // ------------------------------------------------------------------

    /// Deterministic local mock kernel: writes a file into the trial cwd,
    /// replies with a fixed string, and emits configurable usage/tool
    /// telemetry events. No network, no GUI, no long sleeps.
    #[derive(Clone)]
    struct FileWriterKernel {
        file_path: String,
        file_content: String,
        reply: String,
        usage: Option<(u64, u64, u64, f64)>,
        tool_calls: usize,
        tool_errors: usize,
    }

    struct FileWriterSession {
        cwd: std::path::PathBuf,
        config: FileWriterKernel,
    }

    #[async_trait::async_trait]
    impl HarnessSession for FileWriterSession {
        fn session_id(&self) -> &str {
            "file-writer"
        }
        fn current_target(&self) -> ModelTarget {
            ModelTarget::gpt_6_1_sol_default()
        }
        async fn submit_prompt(
            &self,
            _prompt: String,
            _phase: TaskPhase,
        ) -> Result<athena_contract::EventStream, AthenaError> {
            let mut events: Vec<Result<athena_contract::HarnessEvent, AthenaError>> = Vec::new();
            let tool_event = |call: usize, error: bool| {
                if error {
                    athena_contract::HarnessEvent::ToolCompleted {
                        session_id: "file-writer".to_string(),
                        call_id: format!("call-{call}"),
                        tool_name: "shell".to_string(),
                        is_error: true,
                        duration_ms: 1,
                        timestamp: chrono::Utc::now(),
                    }
                } else {
                    athena_contract::HarnessEvent::ToolStarted {
                        session_id: "file-writer".to_string(),
                        call_id: format!("call-{call}"),
                        tool_name: "shell".to_string(),
                        timestamp: chrono::Utc::now(),
                    }
                }
            };
            for call in 0..self.config.tool_calls {
                events.push(Ok(tool_event(call, false)));
            }
            for call in 0..self.config.tool_errors {
                events.push(Ok(tool_event(100 + call, true)));
            }
            if let Some((input, output, cached, cost)) = self.config.usage {
                events.push(Ok(athena_contract::HarnessEvent::StreamDelta {
                    session_id: "file-writer".to_string(),
                    delta: athena_contract::StreamDelta::Usage {
                        input_tokens: input,
                        output_tokens: output,
                        cached_input_tokens: cached,
                        cost_usd: cost,
                    },
                    timestamp: chrono::Utc::now(),
                }));
            }
            std::fs::create_dir_all(
                std::path::Path::new(&self.cwd).join(
                    std::path::Path::new(&self.config.file_path)
                        .parent()
                        .expect("parent"),
                ),
            )
            .ok();
            std::fs::write(
                self.cwd.join(&self.config.file_path),
                &self.config.file_content,
            )
            .ok();
            events.push(Ok(athena_contract::HarnessEvent::StreamDelta {
                session_id: "file-writer".to_string(),
                delta: athena_contract::StreamDelta::TextDelta {
                    delta: self.config.reply.clone(),
                },
                timestamp: chrono::Utc::now(),
            }));
            events.push(Ok(athena_contract::HarnessEvent::Notice {
                session_id: "file-writer".to_string(),
                message: "script finished".to_string(),
                timestamp: chrono::Utc::now(),
            }));
            Ok(futures::stream::iter(events).boxed())
        }
        async fn undo_last_turn(&self) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn resolve_approval(
            &self,
            _request_id: &str,
            _decision: athena_contract::ApprovalDecision,
        ) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl HarnessKernel for FileWriterKernel {
        async fn create_session(
            &self,
            cwd: std::path::PathBuf,
            _target: ModelTarget,
        ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Ok(Arc::new(FileWriterSession {
                cwd,
                config: self.clone(),
            }))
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
        ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
            Ok(Vec::new())
        }
    }

    /// Local production-entry-point fixture that exposes one correlated shell
    /// call/result and optionally edits the seeded file. The assistant's claim
    /// stays optimistic in every case so grading must rely on observed bytes
    /// and process status.
    #[derive(Clone)]
    struct OutcomeKernel {
        command: String,
        result: athena_contract::ToolOutput,
        edited_content: Option<String>,
    }

    struct OutcomeSession {
        cwd: std::path::PathBuf,
        config: OutcomeKernel,
    }

    fn test_turn(role: TurnRole, blocks: Vec<ContentBlock>) -> athena_contract::ConversationTurn {
        athena_contract::ConversationTurn {
            id: uuid::Uuid::new_v4().to_string(),
            parent_id: None,
            role,
            blocks,
            created_at: chrono::Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }

    #[async_trait::async_trait]
    impl HarnessSession for OutcomeSession {
        fn session_id(&self) -> &str {
            "outcome-test"
        }
        fn current_target(&self) -> ModelTarget {
            ModelTarget::gpt_6_1_sol_default()
        }
        async fn submit_prompt(
            &self,
            _prompt: String,
            _phase: TaskPhase,
        ) -> Result<athena_contract::EventStream, AthenaError> {
            if let Some(content) = &self.config.edited_content {
                tokio::fs::write(self.cwd.join("fixture.txt"), content).await?;
            }
            let now = chrono::Utc::now();
            let mut metadata = self.config.result.metadata.clone();
            if !metadata.is_empty() {
                metadata.insert("command".into(), serde_json::json!(self.config.command));
                metadata.insert("cwd".into(), serde_json::json!(self.cwd));
            }
            let execution_status = if metadata.is_empty() && self.config.result.is_error {
                "blocked"
            } else {
                "completed"
            };
            let assistant_turn = test_turn(
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "call-check".to_string(),
                    name: "shell".to_string(),
                    args: serde_json::json!({"command": self.config.command}),
                }],
            );
            let assistant_turn_id = assistant_turn.id.clone();
            let events = vec![
                Ok(athena_contract::HarnessEvent::TurnAppended {
                    session_id: self.session_id().to_string(),
                    turn: assistant_turn,
                    timestamp: now,
                }),
                Ok(athena_contract::HarnessEvent::Notice {
                    session_id: self.session_id().to_string(),
                    message: serde_json::json!({
                        "type": "athena.tool_execution_evidence.v1",
                        "assistant_turn_id": assistant_turn_id,
                        "call_id": "call-check",
                        "tool_name": "shell",
                        "args": {"command": self.config.command},
                        "cwd": self.cwd,
                        "metadata": metadata,
                        "is_error": self.config.result.is_error,
                        "execution_status": execution_status,
                    })
                    .to_string(),
                    timestamp: now,
                }),
                Ok(athena_contract::HarnessEvent::ToolCompleted {
                    session_id: self.session_id().to_string(),
                    call_id: "call-check".into(),
                    tool_name: "shell".into(),
                    is_error: self.config.result.is_error,
                    duration_ms: 1,
                    timestamp: now,
                }),
                Ok(athena_contract::HarnessEvent::TurnAppended {
                    session_id: self.session_id().to_string(),
                    turn: test_turn(
                        TurnRole::Tool,
                        vec![ContentBlock::ToolResult {
                            tool_call_id: "call-check".to_string(),
                            tool_name: "shell".to_string(),
                            content: self.config.result.output.clone(),
                            is_error: self.config.result.is_error,
                            cache_control: None,
                        }],
                    ),
                    timestamp: now,
                }),
                Ok(athena_contract::HarnessEvent::TurnAppended {
                    session_id: self.session_id().to_string(),
                    turn: test_turn(
                        TurnRole::Assistant,
                        vec![ContentBlock::Text {
                            text: "I edited the file. All tests passed.".to_string(),
                            cache_control: None,
                        }],
                    ),
                    timestamp: now,
                }),
            ];
            Ok(futures::stream::iter(events).boxed())
        }
        async fn undo_last_turn(&self) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn resolve_approval(
            &self,
            _request_id: &str,
            _decision: athena_contract::ApprovalDecision,
        ) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl HarnessKernel for OutcomeKernel {
        async fn create_session(
            &self,
            cwd: std::path::PathBuf,
            _target: ModelTarget,
        ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Ok(Arc::new(OutcomeSession {
                cwd,
                config: self.clone(),
            }))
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
        ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
            Ok(Vec::new())
        }
    }

    fn exit_command(code: i32) -> String {
        if cfg!(windows) {
            format!("exit /b {code}")
        } else {
            format!("exit {code}")
        }
    }

    fn baseline_passing_command() -> String {
        if cfg!(windows) {
            "findstr /c:before fixture.txt".to_string()
        } else {
            "grep -q before fixture.txt".to_string()
        }
    }

    async fn run_outcome_case(
        command: String,
        result: athena_contract::ToolOutput,
        edited_content: Option<&str>,
    ) -> runner::RecordedTrial {
        let kernel: Arc<dyn HarnessKernel> = Arc::new(OutcomeKernel {
            command: command.clone(),
            result,
            edited_content: edited_content.map(str::to_string),
        });
        let task = EvalTaskSpec {
            id: "observed-outcome".to_string(),
            prompt: "Make the change and run the check.".to_string(),
            seed_files: BTreeMap::from([("fixture.txt".to_string(), "before".to_string())]),
            target: None,
            assertions: Vec::new(),
            timeout_secs: 20,
        };
        runner::run_single_trial_recorded(
            kernel,
            &task,
            0,
            true,
            &[
                ExtendedAssertion::FileChanged {
                    path: "fixture.txt".to_string(),
                },
                ExtendedAssertion::ObservedCommandOutcome {
                    command,
                    expected_exit_code: 0,
                },
            ],
            false,
        )
        .await
    }

    fn shell_result(stdout: &str, status: &str, code: i32) -> athena_contract::ToolOutput {
        athena_contract::ToolOutput {
            output: format!("{stdout}\n[process status: {status}; exit_code: {code}]\n"),
            is_error: code != 0,
            metadata: serde_json::from_value(serde_json::json!({
                "status": "exited",
                "exit_code": code,
                "success": code == 0,
                "timed_out": false,
                "output_complete": true,
            }))
            .unwrap(),
        }
    }

    #[tokio::test]
    async fn observed_outcome_grading_rejects_claims_and_checks_real_evidence() {
        // The model claims success but has not changed the seeded bytes.
        let unchanged = run_outcome_case(
            exit_command(0),
            shell_result("PASS", "exited successfully", 0),
            None,
        )
        .await;
        assert!(!unchanged.outcome.passed);
        assert!(!unchanged.assertion_outcomes[0].passed);
        assert!(unchanged.transcript.contains("I edited the file"));

        // A real edit followed by a failing check still fails the task even
        // though stdout says PASS and the assistant repeats the claim.
        let command = baseline_passing_command();
        let edited_but_failed =
            run_outcome_case(command, shell_result("PASS", "failed", 7), Some("after")).await;
        assert!(edited_but_failed.assertion_outcomes[0].passed);
        assert!(!edited_but_failed.assertion_outcomes[1].passed);
        assert!(edited_but_failed.assertion_outcomes[1]
            .detail
            .contains("baseline exit was Some(0)"));

        // A failure observed both before and during the trial is identified
        // as pre-existing only because the exact same check was run at seed.
        let baseline_failure = run_outcome_case(
            exit_command(7),
            shell_result("PASS", "failed", 7),
            Some("after"),
        )
        .await;
        assert!(baseline_failure.assertion_outcomes[0].passed);
        assert!(!baseline_failure.assertion_outcomes[1].passed);
        assert!(baseline_failure.assertion_outcomes[1]
            .detail
            .contains("pre-existing baseline failure was exit 7"));
        assert!(baseline_failure.transcript.contains("All tests passed."));

        // A tool result without a foreground status is blocked/unverified.
        let blocked = run_outcome_case(
            exit_command(0),
            athena_contract::ToolOutput {
                output: "approval denied before execution".to_string(),
                is_error: true,
                metadata: BTreeMap::new(),
            },
            Some("after"),
        )
        .await;
        assert!(blocked.assertion_outcomes[0].passed);
        assert!(!blocked.assertion_outcomes[1].passed);
        assert!(blocked.assertion_outcomes[1].detail.contains("blocked"));

        // Matching observed status and baseline pass succeeds, independent
        // of the identical human-readable stdout.
        let passed = run_outcome_case(
            exit_command(0),
            shell_result("PASS", "exited successfully", 0),
            Some("after"),
        )
        .await;
        assert!(passed.outcome.passed, "{:?}", passed.outcome.failure_reason);
        assert!(passed
            .assertion_outcomes
            .iter()
            .all(|outcome| outcome.passed));

        // A command may print a plausible success footer. Only the runtime's
        // structured outcome can certify that it actually exited successfully.
        let mut spoofed = shell_result("All tests passed.", "exited successfully", 0);
        spoofed.metadata.clear();
        let spoofed = run_outcome_case(exit_command(0), spoofed, Some("after")).await;
        assert!(spoofed.assertion_outcomes[0].passed);
        assert!(!spoofed.assertion_outcomes[1].passed);
        assert!(spoofed.assertion_outcomes[1]
            .detail
            .contains("without a completed"));
    }

    async fn structured_outcome_events(cwd: &std::path::Path, code: i32) -> Vec<HarnessEvent> {
        let session = OutcomeSession {
            cwd: cwd.to_path_buf(),
            config: OutcomeKernel {
                command: "run-check --all".into(),
                result: shell_result("All tests passed.", "exited successfully", code),
                edited_content: None,
            },
        };
        session
            .submit_prompt("check".into(), TaskPhase::Implement)
            .await
            .unwrap()
            .map(Result::unwrap)
            .collect()
            .await
    }

    fn change_evidence(events: &mut [HarnessEvent], change: impl FnOnce(&mut Value)) {
        let HarnessEvent::Notice { message, .. } = &mut events[1] else {
            panic!("expected runtime evidence notice");
        };
        let mut value: Value = serde_json::from_str(message).unwrap();
        change(&mut value);
        *message = value.to_string();
    }

    #[tokio::test]
    async fn observed_outcome_requires_unambiguous_structured_runtime_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let events = structured_outcome_events(dir.path(), 0).await;
        let grade = |events: &[HarnessEvent]| {
            grade_observed_command_outcome(
                "run-check --all",
                0,
                &observed_shell_results(events),
                None,
            )
        };
        assert_passed(&grade(&events));

        let mut missing = events.clone();
        let notice = missing.remove(1);
        // Copying a complete evidence envelope into model-visible ToolResult
        // content does not turn that text into runtime execution evidence.
        let HarnessEvent::Notice { message, .. } = notice else {
            unreachable!()
        };
        let HarnessEvent::TurnAppended { turn, .. } = &mut missing[2] else {
            unreachable!()
        };
        let ContentBlock::ToolResult { content, .. } = &mut turn.blocks[0] else {
            unreachable!()
        };
        *content = message;
        assert_failed(&grade(&missing));

        for index in [0, 1, 2] {
            let mut duplicate = events.clone();
            duplicate.push(events[index].clone());
            assert_failed(&grade(&duplicate));
        }
        let mut wrong_session = events.clone();
        let HarnessEvent::Notice { session_id, .. } = &mut wrong_session[1] else {
            unreachable!()
        };
        *session_id = "different-session".into();
        assert_failed(&grade(&wrong_session));

        let mut wrong_call = events.clone();
        change_evidence(&mut wrong_call, |evidence| {
            evidence["call_id"] = json!("guessed-call")
        });
        assert_failed(&grade(&wrong_call));
        for turn_id in [Value::Null, json!("stale-assistant-turn")] {
            let mut wrong_turn = events.clone();
            change_evidence(&mut wrong_turn, |evidence| {
                evidence["assistant_turn_id"] = turn_id
            });
            assert_failed(&grade(&wrong_turn));
        }
        let mut wrong_command = events.clone();
        change_evidence(&mut wrong_command, |evidence| {
            evidence["metadata"]["command"] = json!("different-check")
        });
        assert_failed(&grade(&wrong_command));
        let mut incomplete = events.clone();
        change_evidence(&mut incomplete, |evidence| {
            evidence["metadata"]["output_complete"] = json!(false)
        });
        assert_failed(&grade(&incomplete));
        let mut contradictory = events.clone();
        change_evidence(&mut contradictory, |evidence| {
            evidence["metadata"]["exit_code"] = json!(7)
        });
        assert_failed(&grade(&contradictory));
        let mut mismatched_completion = events.clone();
        let HarnessEvent::ToolCompleted { is_error, .. } = &mut mismatched_completion[2] else {
            unreachable!()
        };
        *is_error = true;
        assert_failed(&grade(&mismatched_completion));
        let mut background = events.clone();
        change_evidence(&mut background, |evidence| {
            evidence["args"]["background"] = json!(true)
        });
        assert_failed(&grade(&background));
        for status in ["blocked", "unavailable", "error"] {
            let mut unexecuted = events.clone();
            change_evidence(&mut unexecuted, |evidence| {
                evidence["execution_status"] = json!(status);
                evidence["metadata"] = json!({});
                evidence["is_error"] = json!(true);
            });
            let HarnessEvent::ToolCompleted { is_error, .. } = &mut unexecuted[2] else {
                unreachable!()
            };
            *is_error = true;
            let outcome = grade(&unexecuted);
            assert_failed(&outcome);
            assert!(outcome.detail.contains(&format!("execution was {status}")));

            // A blocked or unavailable invocation cannot borrow otherwise
            // valid foreground status from an unrelated execution.
            change_evidence(&mut unexecuted, |evidence| {
                evidence["metadata"] = serde_json::from_str::<Value>(match &events[1] {
                    HarnessEvent::Notice { message, .. } => message,
                    _ => unreachable!(),
                })
                .unwrap()["metadata"]
                    .clone();
            });
            assert_failed(&grade(&unexecuted));
        }
        let mut unknown_status = events.clone();
        change_evidence(&mut unknown_status, |evidence| {
            evidence["execution_status"] = json!("success")
        });
        assert_failed(&grade(&unknown_status));

        let failed = structured_outcome_events(dir.path(), 7).await;
        // The footer still claims success, but the actual exit code is 7.
        assert_failed(&grade(&failed));
        assert_failed(&grade_observed_command_outcome(
            "some-other-directory/run-check --all",
            0,
            &observed_shell_results(&events),
            None,
        ));
    }

    #[tokio::test]
    async fn observed_outcome_baseline_requires_same_command_cwd_and_failure() {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let observed = observed_shell_results(&structured_outcome_events(root.path(), 7).await);
        let mut baseline = BaselineCommandOutcome {
            exit_code: Some(7),
            timed_out: false,
            cwd: root.path().to_path_buf(),
        };
        let same = grade_observed_command_outcome("run-check --all", 0, &observed, Some(&baseline));
        assert_failed(&same);
        assert!(same
            .detail
            .contains("pre-existing baseline failure was exit 7"));
        baseline.cwd = other.path().to_path_buf();
        let different_cwd =
            grade_observed_command_outcome("run-check --all", 0, &observed, Some(&baseline));
        assert_failed(&different_cwd);
        assert!(different_cwd
            .detail
            .contains("working directory does not match"));
        assert!(!different_cwd.detail.contains("pre-existing"));
        let successful_elsewhere =
            observed_shell_results(&structured_outcome_events(root.path(), 0).await);
        assert_failed(&grade_observed_command_outcome(
            "run-check --all",
            0,
            &successful_elsewhere,
            Some(&baseline),
        ));
        baseline.cwd = root.path().to_path_buf();
        baseline.exit_code = Some(2);
        let different_failure =
            grade_observed_command_outcome("run-check --all", 0, &observed, Some(&baseline));
        assert_failed(&different_failure);
        assert!(!different_failure.detail.contains("pre-existing"));
    }

    #[tokio::test]
    async fn execute_extended_suite_grades_contract_and_extended_assertions() {
        let kernel: Arc<dyn HarnessKernel> = Arc::new(FileWriterKernel {
            file_path: "out/answer.txt".to_string(),
            file_content: "42\n".to_string(),
            reply: "DONE: 42 written".to_string(),
            usage: Some((120, 30, 40, 0.0125)),
            tool_calls: 2,
            tool_errors: 0,
        });
        let raw = r#"{"tasks": [{
            "id": "extended-e2e",
            "prompt": "write the answer",
            "assertions": [
                {"type": "file_contains", "path": "out/answer.txt", "needle": "42"},
                {"type": "file_regex", "path": "out/answer.txt", "pattern": "^42\\s*$"},
                {"type": "response_regex", "pattern": "DONE:\\s*42"},
                {"type": "max_tool_calls", "max": 3},
                {"type": "max_cost_usd", "max_usd": 0.05},
                {"type": "zero_tool_errors"}
            ],
            "tags": ["e2e"],
            "timeout_secs": 30
        }]}"#;
        let tasks = parse_extended_suite_json(raw).expect("parse");
        assert_eq!(tasks[0].extra_assertions.len(), 5);
        let report = execute_extended_suite(
            kernel,
            tasks,
            EvalRunOptions {
                k: 2,
                trials: 2,
                max_concurrency: 2,
                auto_approve: true,
            },
        )
        .await
        .expect("suite");
        assert_eq!(report.k, 2);
        assert_eq!(report.cases.len(), 1);
        let case = &report.cases[0];
        assert_eq!(case.trials, 2);
        assert_eq!(case.successes, 2);
        assert!((case.pass_hat_k - 1.0).abs() < 1e-12);
        assert!(case.failure_reasons.is_empty());
    }

    #[tokio::test]
    async fn run_single_trial_recorded_surfaces_transcript_and_assertions() {
        // The rich internal record must carry the transcript, per-assertion
        // outcomes and (when disabled) no patch.
        let kernel: Arc<dyn HarnessKernel> = Arc::new(FileWriterKernel {
            file_path: "out/answer.txt".to_string(),
            file_content: "42\n".to_string(),
            reply: "RECORD-CHECK-DONE".to_string(),
            usage: Some((10, 5, 0, 0.001)),
            tool_calls: 1,
            tool_errors: 1,
        });
        let task = EvalTaskSpec {
            id: "recorded".to_string(),
            prompt: "p".to_string(),
            seed_files: BTreeMap::new(),
            target: None,
            assertions: vec![EvalAssertion::ResponseContains {
                needle: "RECORD-CHECK-DONE".to_string(),
            }],
            timeout_secs: 20,
        };
        let record = runner::run_single_trial_recorded(
            kernel,
            &task,
            0,
            true,
            &[ExtendedAssertion::MaxToolCalls { max: 5 }],
            false,
        )
        .await;
        assert!(
            record.outcome.passed,
            "reason: {:?}",
            record.outcome.failure_reason
        );
        assert!(record.transcript.contains("RECORD-CHECK-DONE"));
        // File writes never enter the transcript.
        assert!(!record.transcript.contains("out/answer.txt"));
        assert_eq!(record.assertion_outcomes.len(), 2);
        assert_eq!(record.assertion_outcomes[0].kind, "response_contains");
        assert_eq!(record.assertion_outcomes[1].kind, "max_tool_calls");
        // Telemetry flowed into the outcome even though the plain verdict is
        // unaffected.
        assert_eq!(record.outcome.tool_calls, 1);
        assert_eq!(record.outcome.tool_errors, 1);
        assert!((record.outcome.cost_usd - 0.001).abs() < 1e-12);
        // Patch capture was not requested.
        assert!(record.patch.is_none());
    }

    #[tokio::test]
    async fn execute_extended_suite_fails_on_extended_violations() {
        // The kernel writes the file but blows every budget: tool calls, cost
        // and tool errors — each extended assertion must fail the trial.
        let kernel: Arc<dyn HarnessKernel> = Arc::new(FileWriterKernel {
            file_path: "out/answer.txt".to_string(),
            file_content: "42\n".to_string(),
            reply: "DONE".to_string(),
            usage: Some((500, 200, 0, 0.9)),
            tool_calls: 6,
            tool_errors: 2,
        });
        let raw = r#"[{
            "id": "budget-violations",
            "prompt": "write the answer",
            "extra_assertions": [
                {"type": "max_tool_calls", "max": 3},
                {"type": "max_cost_usd", "max_usd": 0.05},
                {"type": "zero_tool_errors"}
            ],
            "timeout_secs": 30
        }]"#;
        let tasks = parse_extended_suite_json(raw).expect("parse");
        let report = execute_extended_suite(
            kernel,
            tasks,
            EvalRunOptions {
                k: 1,
                trials: 1,
                max_concurrency: 1,
                auto_approve: true,
            },
        )
        .await
        .expect("suite");
        let case = &report.cases[0];
        assert_eq!(case.successes, 0);
        // Each trial joins its failing assertions into one combined reason;
        // all three violations must be named in it.
        assert_eq!(case.failure_reasons.len(), 1);
        let reason = &case.failure_reasons[0];
        assert!(reason.contains("max_tool_calls"), "reason: {reason}");
        assert!(reason.contains("max_cost_usd"), "reason: {reason}");
        assert!(reason.contains("zero_tool_errors"), "reason: {reason}");
    }
}
