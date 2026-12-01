//! Shared CLI/TUI presentation of the runtime's versioned verification notice.
//! This wire reader intentionally avoids a CLI -> runtime dependency. The runtime
//! fixture is consumed directly by integration tests to catch contract drift.
use athena_contract::{ContentBlock, HarnessEvent, TurnRole};
use serde::Deserialize;
use std::fmt::Write;

pub const REPORT_TYPE: &str = "athena.verification_report.v1";

#[derive(Debug, Deserialize)]
struct Report {
    #[serde(rename = "type")]
    kind: String,
    turn_id: Option<String>,
    project_checks: Vec<Check>,
    protected_files: Integrity,
}
#[derive(Debug, Deserialize)]
struct Integrity { status: String, reason: String }
#[derive(Debug, Deserialize)]
struct Check {
    identity: String, source: String, command: Option<String>, cwd: String,
    assistant_turn_id: Option<String>, call_id: Option<String>, status: String,
    reason: String, exit_code: Option<i64>, timed_out: Option<bool>,
    pre_existing: bool, baseline_call_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerificationPresentation {
    pub summary: String,
    /// Plain text, with a trailing newline. Safe for stderr and a TUI notice.
    pub text: String,
}

/// Recognizes only the published report envelope and the historical integrity
/// notice; arbitrary assistant prose and tool stdout are never evidence.
pub fn is_verification_notice(message: &str) -> bool {
    message == "Verification passed." || serde_json::from_str::<serde_json::Value>(message)
        .ok().is_some_and(|v| v.get("type").and_then(|v| v.as_str()) == Some(REPORT_TYPE))
}

/// Stateful projection so old heads and other sessions cannot become the active
/// result. Previously printed transcript entries remain historical entries.
#[derive(Debug)]
pub struct VerificationView {
    session_id: String,
    head: Option<String>,
    final_assistant_head: bool,
    current: Option<VerificationPresentation>,
}
impl VerificationView {
    pub fn new(session_id: impl Into<String>) -> Self {
        Self { session_id: session_id.into(), head: None, final_assistant_head: false, current: None }
    }
    pub fn set_session(&mut self, session_id: &str) {
        if self.session_id != session_id { *self = Self::new(session_id); }
    }
    pub fn current(&self) -> Option<&VerificationPresentation> { self.current.as_ref() }

    /// Returns a new human-visible report, if this event supplies one.
    pub fn observe(&mut self, event: &HarnessEvent) -> Option<VerificationPresentation> {
        match event {
            HarnessEvent::SessionStarted { session_id, .. } if session_id == &self.session_id => {
                self.head = None; self.final_assistant_head = false; self.current = None;
            }
            HarnessEvent::TurnAppended { session_id, turn, .. } if session_id == &self.session_id => {
                self.head = Some(turn.id.clone());
                self.final_assistant_head = turn.role == TurnRole::Assistant
                    && !turn.blocks.iter().any(|b| matches!(b, ContentBlock::ToolUse { .. }));
                self.current = None;
            }
            HarnessEvent::ToolStarted { session_id, .. }
            | HarnessEvent::StreamDelta { session_id, .. }
            | HarnessEvent::CheckpointCreated { session_id, .. } if session_id == &self.session_id => {
                self.head = None; self.final_assistant_head = false; self.current = None;
            }
            HarnessEvent::Notice { session_id, message, .. } if session_id == &self.session_id => {
                let presentation = if message == "Verification passed." {
                    if !self.final_assistant_head { return None; }
                    integrity_only("passed", "Legacy integrity notice only; this is not project-check evidence.")
                } else {
                    if !is_verification_notice(message) { return None; }
                    match serde_json::from_str::<Report>(message) {
                        Ok(report) if report.kind == REPORT_TYPE && report.turn_id == self.head => render(&report),
                        Ok(_) => return None,
                        Err(_) => integrity_only("unavailable", "Malformed verification report; no usable recorded result."),
                    }
                };
                self.current = Some(presentation.clone());
                return Some(presentation);
            }
            HarnessEvent::VerificationFailed { session_id, reason, .. } if session_id == &self.session_id => {
                let presentation = integrity_only("failed", reason);
                self.current = Some(presentation.clone());
                return Some(presentation);
            }
            _ => {}
        }
        None
    }
}

fn plain(text: &str) -> String { crate::tui::strip_ansi_and_control(text) }
fn integrity_only(status: &str, reason: &str) -> VerificationPresentation {
    VerificationPresentation {
        summary: format!("checks not recorded; integrity {}", plain(status)),
        text: format!("Project checks: unrecorded; no recorded command evidence.\nProtected-file integrity: {}\n  Reason: {}\n", plain(status), plain(reason)),
    }
}
fn render(report: &Report) -> VerificationPresentation {
    let mut text = String::new();
    let mut statuses = Vec::new();
    if report.project_checks.is_empty() { text.push_str("Project checks: not run; no recorded command evidence.\n"); }
    for check in &report.project_checks {
        let status = plain(&check.status);
        if !statuses.contains(&status) { statuses.push(status.clone()); }
        let _ = writeln!(text, "Project check: {} [{}]", plain(&check.identity), plain(&check.source));
        let _ = writeln!(text, "  Command: {}", check.command.as_deref().map(plain).unwrap_or_else(|| "not recorded".into()));
        let _ = writeln!(text, "  Cwd: {}", plain(&check.cwd));
        let _ = writeln!(text, "  Observed outcome: {status}; exit code: {}; timed out: {}",
            check.exit_code.map(|v| v.to_string()).unwrap_or_else(|| "not recorded".into()),
            check.timed_out.map(|v| v.to_string()).unwrap_or_else(|| "not recorded".into()));
        if check.exit_code.is_none() && check.timed_out.is_none() {
            text.push_str("  No recorded command execution outcome.\n");
        }
        let _ = writeln!(text, "  Reason: {}", plain(&check.reason));
        let _ = writeln!(text, "  Evidence: call {}; assistant turn {}",
            check.call_id.as_deref().map(plain).unwrap_or_else(|| "not recorded".into()),
            check.assistant_turn_id.as_deref().map(plain).unwrap_or_else(|| "not recorded".into()));
        if check.pre_existing {
            let _ = writeln!(text, "  Pre-existing failure; comparable baseline call: {}",
                check.baseline_call_id.as_deref().map(plain).unwrap_or_else(|| "not recorded".into()));
        }
    }
    let integrity = plain(&report.protected_files.status);
    let _ = writeln!(text, "Protected-file integrity: {integrity}\n  Reason: {}", plain(&report.protected_files.reason));
    VerificationPresentation {
        summary: format!("checks {}; integrity {integrity}", if statuses.is_empty() { "not recorded".into() } else { statuses.join(", ") }),
        text,
    }
}
