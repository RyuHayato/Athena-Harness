//! Evidence-backed task verification, carried by existing `HarnessEvent::Notice`.
//! See `tests/fixtures/verification_reports.json` for the CLI/TUI handoff.
//! Shell stdout, assistant prose, and the legacy integrity notice never prove a
//! project check passed. A baseline is comparable only for the identical command
//! and effective cwd, with a completed failure recorded before the first edit.
use crate::store::{CallJournalEntry, EventStore};
use athena_contract::{AthenaError, ContentBlock, ConversationTurn, HarnessEvent, TurnRole};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;

pub const REPORT_TYPE: &str = "athena.verification_report.v1";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct VerificationReport {
    #[serde(rename = "type")]
    pub kind: String,
    pub turn_id: Option<String>,
    pub project_checks: Vec<ProjectCheck>,
    pub protected_files: IntegrityResult,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct IntegrityResult {
    pub status: String,
    pub reason: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProjectCheck {
    pub identity: String,
    pub source: String,
    pub command: Option<String>,
    pub cwd: String,
    pub assistant_turn_id: Option<String>,
    pub call_id: Option<String>,
    pub status: String,
    pub reason: String,
    pub exit_code: Option<i64>,
    pub timed_out: Option<bool>,
    pub pre_existing: bool,
    pub baseline_call_id: Option<String>,
}

/// Extract the latest report only when its head still belongs to the active
/// branch and no subsequent continuation has invalidated its claims.
pub fn current_report(
    turns: &[ConversationTurn],
    events: &[HarnessEvent],
) -> Option<VerificationReport> {
    let head = turns.last()?.id.as_str();
    let mut report = None;
    for event in events {
        match event {
            HarnessEvent::Notice { message, .. } => {
                if let Ok(parsed) = serde_json::from_str::<VerificationReport>(message) {
                    if parsed.kind == REPORT_TYPE && parsed.turn_id.as_deref() == Some(head) {
                        report = Some(parsed);
                    }
                }
            }
            HarnessEvent::TurnAppended { .. }
            | HarnessEvent::ToolStarted { .. }
            | HarnessEvent::SessionStarted { .. }
            | HarnessEvent::CheckpointCreated { .. }
            | HarnessEvent::StreamDelta { .. } => report = None,
            _ => {}
        }
    }
    report
}

pub(crate) fn integrity_result(
    turns: &[ConversationTurn],
    events: &[HarnessEvent],
) -> IntegrityResult {
    // A corrective developer turn after a failed gate is still evidence of
    // that integrity failure. Invalidate on the next tool/prompt, not merely
    // because the model is asked to explain or repair it.
    let mut active_head = None;
    let mut status = None;
    for event in events {
        match event {
            HarnessEvent::TurnAppended { turn, .. } => {
                if turns.iter().any(|active| active.id == turn.id) {
                    active_head = Some(turn);
                    if turn.role == TurnRole::User {
                        status = None;
                    }
                } else {
                    active_head = None;
                    status = None;
                }
            }
            HarnessEvent::VerificationFailed { .. } if active_head.is_some() => {
                status = Some(false)
            }
            HarnessEvent::Notice { message, .. } if message == "Verification passed." => {
                if active_head.is_some_and(|turn| {
                    turn.role == TurnRole::Assistant
                        && !turn
                            .blocks
                            .iter()
                            .any(|block| matches!(block, ContentBlock::ToolUse { .. }))
                }) {
                    status = Some(true);
                }
            }
            HarnessEvent::ToolStarted { .. }
            | HarnessEvent::SessionStarted { .. }
            | HarnessEvent::CheckpointCreated { .. } => status = None,
            _ => {}
        }
    }
    match status {
        Some(true) => IntegrityResult {
            status: "passed".into(),
            reason: "Protected-file integrity gate passed; this is not project-check evidence."
                .into(),
        },
        Some(false) => IntegrityResult {
            status: "failed".into(),
            reason: "Protected-file integrity gate recorded unapproved changes.".into(),
        },
        None => IntegrityResult {
            status: "not_run".into(),
            reason: "No protected-file integrity result recorded for the active head.".into(),
        },
    }
}

pub(crate) fn recorded_project_instructions(
    turns: &[ConversationTurn],
    events: &[HarnessEvent],
) -> String {
    let Some(user) = turns.iter().rev().find(|turn| turn.role == TurnRole::User) else {
        return String::new();
    };
    // New reports retain the original instructions at submission time, rather
    // than reconstructing them from check commands and losing Baseline: intent.
    // The snapshot belongs to the active user turn, never a later branch.
    if let Some(instructions) = events.iter().find_map(|event| {
        let HarnessEvent::Notice { message, .. } = event else { return None };
        let report: Value = serde_json::from_str(message).ok()?;
        (report["type"].as_str() == Some(REPORT_TYPE)
            && report["turn_id"].as_str() == Some(user.id.as_str()))
            .then(|| report["project_instructions"].as_str().map(str::to_owned))
            .flatten()
    }) {
        return instructions;
    }
    // Legacy reports did not persist the original text. Keep their obligations
    // readable without inventing an unrecorded baseline declaration.
    events
        .iter()
        .filter_map(|event| match event {
            HarnessEvent::Notice { message, .. } => {
                serde_json::from_str::<VerificationReport>(message).ok()
            }
            _ => None,
        })
        .find(|report| report.kind == REPORT_TYPE && report.turn_id.as_deref() == Some(&user.id))
        .map(|report| {
            report
                .project_checks
                .iter()
                .filter(|check| check.source == "project_instructions")
                .filter_map(|check| check.command.as_ref())
                .map(|command| format!("Verify `{command}`"))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

pub(crate) fn decorate_export(
    mut exported: String,
    format: athena_contract::TrajectoryFormat,
    session_id: &str,
    report: &VerificationReport,
) -> Result<String, AthenaError> {
    use athena_contract::TrajectoryFormat;
    match format {
        TrajectoryFormat::AtroposJsonl => {
            let mut rollout: Value = serde_json::from_str(exported.trim())?;
            rollout["project_verification"] = serde_json::to_value(report)?;
            rollout["protected_file_integrity"] = serde_json::to_value(&report.protected_files)?;
            Ok(format!("{}\n", serde_json::to_string(&rollout)?))
        }
        TrajectoryFormat::OpenhandsJsonl => {
            let id = exported.lines().count();
            exported.push_str(&serde_json::to_string(&serde_json::json!({
                "id": id, "session_id": session_id, "observation": "verification_report",
                "source": "environment", "content": "", "extras": report
            }))?);
            exported.push('\n');
            Ok(exported)
        }
        TrajectoryFormat::Markdown => {
            let mut section = format!(
                "## Project checks\n\nProtected-file integrity: {}. {}\n",
                report.protected_files.status, report.protected_files.reason
            );
            for check in &report.project_checks {
                section.push_str(&format!("\n- {}: **{}**; source: {}; command: `{}`; cwd: `{}`; call ID: `{}`; exit code: {}. {}{}\n",
                    check.identity, check.status, check.source, check.command.as_deref().unwrap_or("not identified"),
                    check.cwd, check.call_id.as_deref().unwrap_or("none"),
                    check.exit_code.map(|code| code.to_string()).unwrap_or_else(|| "not recorded".into()),
                    check.reason, if check.pre_existing { " Comparable pre-edit baseline recorded this same failure." } else { "" }));
            }
            section.push_str("\n## Turns\n");
            Ok(exported.replacen("## Turns\n", &section, 1))
        }
    }
}

pub(crate) async fn collect(
    store: &EventStore,
    session_id: &str,
    cwd: &Path,
    turns: &[ConversationTurn],
    instructions: &str,
    integrity: IntegrityResult,
) -> Result<VerificationReport, AthenaError> {
    // Each submission has its own required checks. Earlier commands cannot
    // silently satisfy a later request, even when their text happens to match.
    let start = turns
        .iter()
        .rposition(|turn| turn.role == TurnRole::User)
        .unwrap_or(0);
    let task = turns
        .get(start)
        .map(|turn| {
            turn.blocks
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let root = cwd.to_string_lossy().into_owned();
    let mut checks = Vec::new();
    for (source, content) in [
        ("task", task.as_str()),
        ("project_instructions", instructions),
    ] {
        for command in requested_commands(content) {
            if !checks
                .iter()
                .any(|check: &ProjectCheck| check.command.as_deref() == Some(&command))
            {
                checks.push(empty_check(command.clone(), source, Some(command), &root));
            }
        }
    }
    if checks.is_empty() {
        checks.push(empty_check(
            "Project verification (no command identified)".into(),
            "task",
            None,
            &root,
        ));
    }
    let required_commands = checks.iter().filter_map(|check|check.command.as_deref()).collect::<Vec<_>>();
    let mut first_edit = None;
    let mut observed = Vec::new();
    for (index, turn) in turns.iter().enumerate().skip(start) {
        if turn.role != TurnRole::Assistant {
            continue;
        }
        let entries = store.journal_for_turn(session_id, &turn.id).await?;
        for (block_index, block) in turn.blocks.iter().enumerate() {
            let ContentBlock::ToolUse { id, name, args } = block else {
                continue;
            };
            let entry = entries.iter().find(|entry| {
                entry.call_id == *id && entry.tool_name == *name && entry.requested_args == *args
            });
            let effective = entry
                .and_then(|entry| entry.effective_args.as_ref())
                .unwrap_or(args);
            // Non-read calls execute serially in the model's block order. A
            // check before an edit in one batch can be a baseline; a check
            // after that edit cannot. Unknown effects are a conservative fence.
            let position = (index, block_index);
            if may_edit_workspace(name, effective, entry, &required_commands) {
                first_edit.get_or_insert(position);
            }
            if !matches!(name.as_str(), "shell" | "exec_command" | "run_command") {
                continue;
            }
            let Some(command) = effective.get("command").and_then(Value::as_str) else {
                continue;
            };
            let output = entry.and_then(|entry| entry.output.as_ref());
            let effective_cwd = output
                .and_then(|out| out.metadata.get("cwd"))
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| effective_directory(cwd, effective));
            let mut check = empty_check(
                command.into(),
                "observed_command",
                Some(command.into()),
                &effective_cwd,
            );
            check.assistant_turn_id = Some(turn.id.clone());
            check.call_id = Some(id.clone());
            let (status, reason) = outcome(entry);
            check.status = status.into();
            check.reason = reason.into();
            check.exit_code = output
                .and_then(|out| out.metadata.get("exit_code"))
                .and_then(Value::as_i64);
            check.timed_out = output
                .and_then(|out| out.metadata.get("timed_out"))
                .and_then(Value::as_bool);
            let fingerprint = output.filter(|output| output_is_fully_retained(output))
                .map(|output| output.output.clone());
            observed.push((position, check, fingerprint));
        }
    }
    // Explicit baseline requests are the only basis for a pre-existing label.
    // Both command and cwd, completed failure, and a later edit must match.
    let baselines = task
        .lines()
        .chain(instructions.lines())
        .filter(|line| line.trim().to_ascii_lowercase().starts_with("baseline:"))
        .flat_map(requested_commands)
        .collect::<Vec<_>>();
    for (index, mut check, fingerprint) in observed.clone() {
        if check
            .command
            .as_ref()
            .is_some_and(|command| baselines.contains(command))
            && check.status == "failed"
            && fingerprint.is_some()
            && first_edit.is_some_and(|edit| index > edit)
        {
            if let Some((_, baseline, _)) =
                observed
                    .iter()
                    .find(|(before, candidate, previous_output)| {
                        first_edit.is_some_and(|edit| *before < edit)
                            && candidate.status == "failed"
                            && candidate.command == check.command
                            && candidate.cwd == check.cwd
                            && candidate.exit_code == check.exit_code
                            && candidate.timed_out == check.timed_out
                            && *previous_output == fingerprint
                    })
            {
                check.pre_existing = true;
                check.baseline_call_id = baseline.call_id.clone();
            }
        }
        if let Some(required) = checks
            .iter_mut()
            .find(|required| required.command == check.command && required.cwd == check.cwd)
        {
            check.source = required.source.clone();
            // Keep every attempt, including a failed baseline and later retry.
            if required.call_id.is_none() {
                *required = check;
            } else {
                checks.push(check);
            }
        } else {
            checks.push(check);
        }
    }
    if checks.is_empty() {
        checks.push(empty_check(
            "Project verification (no command identified)".into(),
            "task",
            None,
            &root,
        ));
    }
    Ok(VerificationReport {
        kind: REPORT_TYPE.into(),
        turn_id: turns.last().map(|turn| turn.id.clone()),
        project_checks: checks,
        protected_files: integrity,
    })
}

fn may_edit_workspace(
    name: &str,
    args: &Value,
    entry: Option<&CallJournalEntry>,
    required_commands: &[&str],
) -> bool {
    if entry.is_some_and(|entry| entry.state == "intent"
        || matches!(entry.execution_status.as_deref(), Some("blocked" | "unavailable"))) {
        return false;
    }
    if matches!(name, "shell" | "exec_command" | "run_command") {
        // An explicitly requested project check is the operation being
        // compared. Other shell invocations may have changed the workspace.
        return !args.get("command").and_then(Value::as_str)
            .is_some_and(|command| required_commands.contains(&command));
    }
    // The built-in editing, worktree, delegation, restore and custom tools all
    // fence a baseline. Only known inspection operations are exempt; a schema's
    // read_only label alone does not prove absence of workspace side effects.
    !matches!(name,
        "read_file" | "read_many_files" | "list_dir" | "grep_search"
        | "glob_search" | "outline_file" | "find_references" | "preview_diff"
        | "git_inspect" | "worktree_list" | "worktree_diff" | "shell_output"
        | "todo_read" | "todo_write" | "context_pin" | "context_fold"
        | "context_set_budget" | "memory_search" | "memory_read")
}

fn output_is_fully_retained(output: &athena_contract::ToolOutput) -> bool {
    let metadata = &output.metadata;
    if metadata.get("output_complete").and_then(Value::as_bool) == Some(false)
        || ["truncated", "output_truncated", "result_truncated"].iter()
            .any(|key|metadata.get(*key).and_then(Value::as_bool) == Some(true))
        || output.output.contains("[stream capture truncated]")
        || output.output.contains("[... omitted ") {
        return false;
    }
    for (original, retained) in [("stdout_bytes", "stdout_retained_bytes"), ("stderr_bytes", "stderr_retained_bytes")] {
        if let Some(original) = metadata.get(original).and_then(Value::as_u64) {
            if !metadata.get(retained).and_then(Value::as_u64).is_some_and(|retained|original <= retained) {
                return false;
            }
        }
    }
    true
}

fn effective_directory(root: &Path, args: &Value) -> String {
    let requested = args
        .get("cwd")
        .and_then(Value::as_str)
        .map(Path::new)
        .unwrap_or(root);
    let path = if requested.is_absolute() {
        requested.to_owned()
    } else {
        root.join(requested)
    };
    path.to_string_lossy().into_owned()
}
fn empty_check(identity: String, source: &str, command: Option<String>, cwd: &str) -> ProjectCheck {
    ProjectCheck {
        identity,
        source: source.into(),
        command,
        cwd: cwd.into(),
        assistant_turn_id: None,
        call_id: None,
        status: "not_run".into(),
        reason: "No matching recorded command execution.".into(),
        exit_code: None,
        timed_out: None,
        pre_existing: false,
        baseline_call_id: None,
    }
}
fn outcome(entry: Option<&CallJournalEntry>) -> (&'static str, &'static str) {
    let Some(entry) = entry else {
        return (
            "unavailable",
            "Legacy call has no durable execution receipt.",
        );
    };
    if entry.state == "intent" {
        return (
            "not_run",
            "Interrupted before dispatch; command was not replayed.",
        );
    }
    if entry.state == "dispatched" {
        return (
            "unavailable",
            "Ambiguous dispatch; reconcile external effects before retrying.",
        );
    }
    match entry.execution_status.as_deref() {
        Some("blocked") => return ("blocked", "Command execution was denied."),
        Some("unavailable") => return ("unavailable", "Requested tool was unavailable."),
        Some("error") => {
            return (
                "unavailable",
                "Execution returned an error without a process outcome.",
            )
        }
        _ => {}
    }
    let Some(output) = &entry.output else {
        return ("unavailable", "Completed receipt has no recorded output.");
    };
    if output.metadata.get("timed_out").and_then(Value::as_bool) == Some(true) {
        return ("failed", "Recorded process timed out.");
    }
    match output.metadata.get("exit_code").and_then(Value::as_i64) {
        Some(0)
            if !output.is_error
                && output
                    .metadata
                    .get("output_complete")
                    .and_then(Value::as_bool)
                    != Some(false)
                && output.metadata.get("success").and_then(Value::as_bool) != Some(false) =>
        {
            (
                "passed",
                "Recorded process exited successfully with exit code 0.",
            )
        }
        Some(_) => (
            "failed",
            "Recorded process exit or output capture indicates failure.",
        ),
        None => (
            "unavailable",
            "No recorded process exit status; stdout is not execution proof.",
        ),
    }
}

/// Recognize explicit quoted/fenced commands and conventional bare check lines.
/// Unknown prose stays unverified; this intentionally does not guess shell code.
fn requested_commands(content: &str) -> Vec<String> {
    let mut commands = Vec::new();
    let mut fenced = false;
    for line in content.lines() {
        let line = line.trim();
        if line.starts_with("```") {
            fenced = !fenced;
            continue;
        }
        let quoted: Vec<_> = line
            .split('`')
            .enumerate()
            .filter(|(i, _)| i % 2 == 1)
            .map(|(_, value)| value.trim())
            .filter(|value| !value.is_empty())
            .collect();
        let low = line.to_ascii_lowercase();
        let requested = [
            "test",
            "check",
            "verify",
            "validation",
            "lint",
            "baseline",
            "run ",
        ]
        .iter()
        .any(|word| low.contains(word));
        if requested {
            for command in quoted {
                if !commands.contains(&command.to_owned()) {
                    commands.push(command.to_owned());
                }
            }
        }
        let command = line
            .trim_start_matches(['-', '*', ' '])
            .trim()
            .strip_prefix("Run ")
            .or_else(|| line.strip_prefix("run "))
            .unwrap_or(line)
            .trim_end_matches('.');
        let conventional = [
            "cargo test",
            "cargo check",
            "cargo clippy",
            "pytest",
            "python -m pytest",
            "npm test",
            "npm run lint",
            "npm run test",
            "pnpm test",
            "pnpm lint",
            "yarn test",
            "bun test",
            "go test",
            "dotnet test",
            "ctest",
            "make test",
            "make check",
        ]
        .iter()
        .any(|prefix| command.starts_with(prefix));
        if (fenced || conventional) && conventional && !commands.contains(&command.to_owned()) {
            commands.push(command.to_owned());
        }
    }
    commands
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{CallJournalCompletion, CallJournalDispatch, CallJournalIntent};
    use athena_contract::ToolOutput;
    use chrono::Utc;
    use serde_json::json;

    fn turn(
        id: &str,
        parent: Option<&str>,
        role: TurnRole,
        blocks: Vec<ContentBlock>,
    ) -> ConversationTurn {
        ConversationTurn {
            id: id.into(),
            parent_id: parent.map(str::to_owned),
            role,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }
    fn user(prompt: &str) -> ConversationTurn {
        turn(
            "user",
            None,
            TurnRole::User,
            vec![ContentBlock::Text {
                text: prompt.into(),
                cache_control: None,
            }],
        )
    }
    #[allow(clippy::too_many_arguments)]
    async fn call(
        store: &EventStore,
        turns: &mut Vec<ConversationTurn>,
        id: &str,
        command: &str,
        cwd: &str,
        state: &str,
        status: Option<&str>,
        code: Option<i64>,
        output_text: &str,
    ) {
        let args = json!({"command":command,"cwd":cwd});
        let assistant = turn(
            id,
            turns.last().map(|turn| turn.id.as_str()),
            TurnRole::Assistant,
            vec![ContentBlock::ToolUse {
                id: id.into(),
                name: "shell".into(),
                args: args.clone(),
            }],
        );
        store.append_turn("s", assistant.clone()).await.unwrap();
        turns.push(assistant);
        if state == "legacy" {
            return;
        }
        store
            .journal_intent(CallJournalIntent {
                session_id: "s".into(),
                turn_id: id.into(),
                call_id: id.into(),
                tool_name: "shell".into(),
                requested_args: args.clone(),
            })
            .await
            .unwrap();
        if state == "intent" {
            return;
        }
        if !matches!(status, Some("blocked" | "unavailable")) {
            store
                .journal_dispatch(CallJournalDispatch {
                    session_id: "s".into(),
                    turn_id: id.into(),
                    call_id: id.into(),
                    effective_args: args,
                })
                .await
                .unwrap();
        }
        if state == "dispatched" {
            return;
        }
        store
            .journal_completion(CallJournalCompletion {
                session_id: "s".into(),
                turn_id: id.into(),
                call_id: id.into(),
                execution_status: status.map(str::to_owned),
                output: ToolOutput {
                    output: output_text.into(),
                    is_error: code != Some(0),
                    metadata: [
                        ("command".into(), json!(command)),
                        ("cwd".into(), json!(cwd)),
                        ("exit_code".into(), json!(code)),
                        ("timed_out".into(), json!(false)),
                        ("status".into(), json!("exited")),
                    ]
                    .into_iter()
                    .collect(),
                },
            })
            .await
            .unwrap();
    }
    async fn report(
        store: &EventStore,
        root: &Path,
        turns: &[ConversationTurn],
        rules: &str,
    ) -> VerificationReport {
        collect(
            store,
            "s",
            root,
            turns,
            rules,
            IntegrityResult {
                status: "passed".into(),
                reason: "integrity only".into(),
            },
        )
        .await
        .unwrap()
    }
    #[tokio::test]
    async fn durable_outcomes_cover_failure_success_denial_missing_tool_and_interruption() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().to_str().unwrap();
        let store = EventStore::open(root.path().join("events.sqlite")).unwrap();
        let mut turns = vec![user("Verify using `echo PASS; exit 7`.")];
        store.append_turn("s", turns[0].clone()).await.unwrap();
        for (id, state, status, code, expected) in [
            ("failure", "completed", Some("completed"), Some(7), "failed"),
            ("success", "completed", Some("completed"), Some(0), "passed"),
            ("denied", "completed", Some("blocked"), None, "blocked"),
            (
                "missing",
                "completed",
                Some("unavailable"),
                None,
                "unavailable",
            ),
            ("error", "completed", Some("error"), None, "unavailable"),
            ("legacy", "legacy", None, None, "unavailable"),
            ("intent", "intent", None, None, "not_run"),
            ("ambiguous", "dispatched", None, None, "unavailable"),
        ] {
            call(
                &store,
                &mut turns,
                id,
                "echo PASS; exit 7",
                cwd,
                state,
                status,
                code,
                "PASS\n[exit_code:0]",
            )
            .await;
            let actual = report(&store, root.path(), &turns, "").await;
            let check = actual
                .project_checks
                .iter()
                .find(|check| check.call_id.as_deref() == Some(id))
                .unwrap();
            assert_eq!(check.status, expected, "{id}");
            assert_eq!(check.command.as_deref(), Some("echo PASS; exit 7"));
            assert_eq!(check.cwd, cwd);
            assert!(!check.pre_existing);
            if id == "ambiguous" {
                assert!(check.reason.contains("reconcile"));
            }
            assert_eq!(actual.protected_files.status, "passed");
        }
    }
    #[tokio::test]
    async fn requested_check_is_not_satisfied_by_unrelated_success_or_wrong_working_directory() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().to_str().unwrap();
        let store = EventStore::open(root.path().join("events.sqlite")).unwrap();
        let mut turns = vec![user("Verify using `cargo test --locked --offline`.")];
        store.append_turn("s", turns[0].clone()).await.unwrap();
        call(
            &store,
            &mut turns,
            "unrelated",
            "echo PASS",
            cwd,
            "completed",
            Some("completed"),
            Some(0),
            "PASS",
        )
        .await;
        call(
            &store,
            &mut turns,
            "other-project",
            "cargo test --locked --offline",
            "elsewhere",
            "completed",
            Some("completed"),
            Some(0),
            "passed",
        )
        .await;
        let actual = report(&store, root.path(), &turns, "Run `npm test`.").await;
        assert!(actual
            .project_checks
            .iter()
            .filter(|check| check.source != "observed_command")
            .all(|check| check.status == "not_run"));
        assert_eq!(
            actual
                .project_checks
                .iter()
                .filter(|check| check.source == "observed_command")
                .count(),
            2
        );
        assert_eq!(actual.protected_files.status, "passed");
    }
    #[tokio::test]
    async fn no_requested_check_keeps_task_not_run_despite_successful_observed_command() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().to_str().unwrap();
        let store = EventStore::open(root.path().join("events.sqlite")).unwrap();
        let mut turns = vec![user("Explain this function.")];
        store.append_turn("s", turns[0].clone()).await.unwrap();
        call(
            &store,
            &mut turns,
            "read",
            "echo PASS",
            cwd,
            "completed",
            Some("completed"),
            Some(0),
            "PASS",
        )
        .await;
        let actual = report(&store, root.path(), &turns, "").await;
        assert!(actual
            .project_checks
            .iter()
            .any(|check| check.source == "task"
                && check.command.is_none()
                && check.status == "not_run"));
        assert!(actual
            .project_checks
            .iter()
            .any(|check| check.source == "observed_command" && check.status == "passed"));
    }
    #[tokio::test]
    async fn pre_existing_requires_explicit_matching_pre_edit_baseline_and_same_failure() {
        for (baseline, after_output, expected) in [
            (true, "same failure", true),
            (false, "same failure", false),
            (true, "different failure", false),
        ] {
            let root = tempfile::tempdir().unwrap();
            let cwd = root.path().to_str().unwrap();
            let store = EventStore::open(root.path().join("events.sqlite")).unwrap();
            let mut turns = vec![user(if baseline {
                "Baseline: `cargo test`\nVerify using `cargo test`."
            } else {
                "Verify using `cargo test`."
            })];
            store.append_turn("s", turns[0].clone()).await.unwrap();
            call(
                &store,
                &mut turns,
                "baseline",
                "cargo test",
                cwd,
                "completed",
                Some("completed"),
                Some(7),
                "same failure",
            )
            .await;
            let edit = turn(
                "edit",
                Some("baseline"),
                TurnRole::Assistant,
                vec![ContentBlock::ToolUse {
                    id: "edit".into(),
                    name: "write_file".into(),
                    args: json!({"path":"a.rs"}),
                }],
            );
            store.append_turn("s", edit.clone()).await.unwrap();
            turns.push(edit);
            call(
                &store,
                &mut turns,
                "after",
                "cargo test",
                cwd,
                "completed",
                Some("completed"),
                Some(7),
                after_output,
            )
            .await;
            let actual = report(&store, root.path(), &turns, "").await;
            let check = actual
                .project_checks
                .iter()
                .find(|check| check.call_id.as_deref() == Some("after"))
                .unwrap();
            assert_eq!(check.pre_existing, expected);
            assert_eq!(
                check.baseline_call_id.as_deref(),
                if expected { Some("baseline") } else { None }
            );
        }
    }
    #[test]
    fn published_surface_examples_roundtrip_existing_contract_and_keep_legacy_integrity_scoped() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/verification_reports.json"))
                .unwrap();
        for example in fixture["examples"].as_array().unwrap() {
            let turns: Vec<ConversationTurn> =
                serde_json::from_value(example["turns"].clone()).unwrap();
            let events: Vec<HarnessEvent> =
                serde_json::from_value(example["events"].clone()).unwrap();
            if example["name"] == "legacy_integrity_only" {
                assert!(current_report(&turns, &events).is_none());
                assert_eq!(integrity_result(&turns, &events).status, "passed");
            } else {
                let report = current_report(&turns, &events).unwrap();
                assert_eq!(report.project_checks[0].status, example["name"]);
                assert_eq!(serde_json::to_value(report).unwrap(), example["report"]);
            }
        }
    }
    #[tokio::test]
    async fn truncated_failure_output_never_proves_a_comparable_baseline() {
        for (metadata, output_text) in [
            (json!({"stdout_bytes":1_000_000,"stdout_retained_bytes":524_288,"output_complete":true}), "same retained head and tail"),
            (json!({"stderr_bytes":1_000_000,"stderr_retained_bytes":524_288,"output_complete":true}), "same retained head and tail"),
            (json!({"stdout_bytes":100,"stdout_retained_bytes":100,"output_complete":true}), "head\n[... omitted 80 bytes ...]\ntail"),
            (json!({"output_complete":true}), "head\n[stream capture truncated]\ntail"),
        ] {
            let root=tempfile::tempdir().unwrap();
            let cwd=root.path().to_str().unwrap();
            let store=EventStore::open(root.path().join("events.sqlite")).unwrap();
            let mut turns=vec![user("Baseline: `cargo test`\nRun `cargo test`.")];
            store.append_turn("s",turns[0].clone()).await.unwrap();
            call(&store,&mut turns,"baseline","cargo test",cwd,"completed",Some("completed"),Some(7),output_text).await;
            let edit=turn("edit",Some("baseline"),TurnRole::Assistant,vec![ContentBlock::ToolUse {id:"edit".into(),name:"write_file".into(),args:json!({"path":"a.rs"})}]);
            store.append_turn("s",edit.clone()).await.unwrap();turns.push(edit);
            call(&store,&mut turns,"after","cargo test",cwd,"completed",Some("completed"),Some(7),output_text).await;
            for id in ["baseline","after"] {
                let mut output=store.journal_for_turn("s",id).await.unwrap().pop().unwrap().output.unwrap();
                output.metadata.extend(metadata.as_object().unwrap().iter().map(|(key,value)|(key.clone(),value.clone())));
                store.journal_completion(CallJournalCompletion {session_id:"s".into(),turn_id:id.into(),call_id:id.into(),output,execution_status:Some("completed".into())}).await.unwrap();
            }
            let actual=report(&store,root.path(),&turns,"").await;
            let after=actual.project_checks.iter().find(|check|check.call_id.as_deref()==Some("after")).unwrap();
            assert_eq!(after.status,"failed");assert!(!after.pre_existing,"{metadata:?}: {after:?}");assert_eq!(after.baseline_call_id,None);
        }
    }
    #[test]
    fn instruction_snapshots_are_branch_scoped_and_legacy_reports_keep_only_known_obligations() {
        let turns=vec![user("Fix f.")];
        let report=VerificationReport {kind:REPORT_TYPE.into(),turn_id:Some("user".into()),
            project_checks:vec![empty_check("cargo test".into(),"project_instructions",Some("cargo test".into()),"fixture")],
            protected_files:IntegrityResult {status:"not_run".into(),reason:String::new()}};
        let notice=|value:&Value|HarnessEvent::Notice {session_id:"s".into(),message:serde_json::to_string(value).unwrap(),timestamp:Utc::now()};
        let mut value=serde_json::to_value(report).unwrap();
        assert_eq!(recorded_project_instructions(&turns,&[notice(&value)]),"Verify `cargo test`");
        value["project_instructions"]=json!("Baseline: `cargo test`\nRun `cargo test`.");
        assert_eq!(recorded_project_instructions(&turns,&[notice(&value)]),"Baseline: `cargo test`\nRun `cargo test`.");
        value["turn_id"]=json!("abandoned-user");
        assert!(recorded_project_instructions(&turns,&[notice(&value)]).is_empty());
    }
    #[tokio::test]
    async fn cold_export_uses_journal_without_execution_events_or_replaying_tools() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().to_str().unwrap();
        let path = root.path().join("events.sqlite");
        {
            let store = EventStore::open(&path).unwrap();
            store
                .create_session("s", root.path(), "checks")
                .await
                .unwrap();
            let mut turns = vec![user("Verify using `echo PASS; exit 7`.")];
            store.append_turn("s", turns[0].clone()).await.unwrap();
            call(
                &store,
                &mut turns,
                "failed",
                "echo PASS; exit 7",
                cwd,
                "completed",
                Some("completed"),
                Some(7),
                "PASS",
            )
            .await;
        }
        let reopened = EventStore::open(&path).unwrap();
        let json = crate::trajectory::export(
            &reopened,
            "s",
            athena_contract::TrajectoryFormat::AtroposJsonl,
        )
        .await
        .unwrap();
        let value: Value = serde_json::from_str(json.trim()).unwrap();
        assert_eq!(
            value["project_verification"]["project_checks"][0]["status"],
            "failed"
        );
        assert_eq!(
            value["project_verification"]["project_checks"][0]["call_id"],
            "failed"
        );
        assert_eq!(value["protected_file_integrity"]["status"], "not_run");
        let markdown =
            crate::trajectory::export(&reopened, "s", athena_contract::TrajectoryFormat::Markdown)
                .await
                .unwrap();
        assert!(markdown.contains("**failed**") && markdown.contains("exit code: 7"));
    }
}
