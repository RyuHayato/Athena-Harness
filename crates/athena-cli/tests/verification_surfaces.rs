//! Published runtime examples, replayed through the real CLI event consumers.
//! Offline contract/rendering checks, not live model or process-execution claims.
use std::{path::PathBuf, sync::Arc};
use async_trait::async_trait;
use athena_cli::{run_headless_pretty_with_status, run_headless_with_status, OutputFormat,
    tui::{self, state::{SegmentKind, TuiState}}, verification::{VerificationView, REPORT_TYPE}};
use athena_contract::*;
use chrono::Utc;
use futures::stream;
use serde_json::{json, Value};

fn examples() -> Vec<Value> {
    serde_json::from_str::<Value>(include_str!("../../athena-runtime/tests/fixtures/verification_reports.json"))
        .unwrap()["examples"].as_array().unwrap().clone()
}
fn example(name: &str) -> Value { examples().into_iter().find(|v| v["name"] == name).unwrap() }
fn events(example: &Value) -> Vec<HarnessEvent> { serde_json::from_value(example["events"].clone()).unwrap() }
fn notice(message: String) -> HarnessEvent {
    HarnessEvent::Notice { session_id: "example".into(), message, timestamp: Utc::now() }
}
fn state() -> TuiState {
    TuiState::new(ModelTarget::gpt_6_1_sol_default(), PathBuf::from("project"), None, "example".into())
}
fn replay(example: &Value) -> TuiState {
    let mut state = state();
    for event in events(example) { state.reduce(event); }
    state
}
fn notices(state: &TuiState) -> String {
    state.transcript.iter().filter(|s| s.kind == SegmentKind::Notice).map(|s| s.text.as_str()).collect()
}
fn snapshot(state: &TuiState, width: u16, height: u16) -> String {
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
    terminal.draw(|frame| tui::render(frame, state)).unwrap();
    let buffer = terminal.backend().buffer();
    buffer.content.chunks(width as usize).map(|row| row.iter().map(|c| c.symbol()).collect::<String>())
        .collect::<Vec<_>>().join("\n")
}
struct FixtureSession { events: Vec<HarnessEvent> }
#[async_trait]
impl HarnessSession for FixtureSession {
    fn session_id(&self) -> &str { "example" }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _: String, _: TaskPhase) -> Result<EventStream, AthenaError> {
        Ok(Box::pin(stream::iter(self.events.clone().into_iter().map(Ok))))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { unreachable!() }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { unreachable!() }
    async fn resolve_approval(&self, _: &str, _: ApprovalDecision) -> Result<(), AthenaError> { unreachable!() }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> { unreachable!() }
}
fn session(events: Vec<HarnessEvent>) -> Arc<dyn HarnessSession> { Arc::new(FixtureSession { events }) }

#[tokio::test]
async fn all_published_turn_and_event_examples_match_on_tui_plain_and_pretty_headless() {
    let cases = examples();
    assert_eq!(cases.len(), 6);
    for case in cases {
        let turns: Vec<ConversationTurn> = serde_json::from_value(case["turns"].clone()).unwrap();
        let state = replay(&case);
        assert_eq!(state.last_turn_id.as_deref(), turns.last().map(|t| t.id.as_str()));
        let expected = notices(&state);
        assert!(!expected.contains(REPORT_TYPE), "raw report JSON must not reach the transcript");
        assert!(expected.contains("Protected-file integrity: passed"));
        for pretty in [false, true] {
            let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
            if pretty {
                run_headless_pretty_with_status(session(events(&case)), "verify".into(), &mut stdout, &mut stderr, false).await.unwrap();
            } else {
                run_headless_with_status(session(events(&case)), "verify".into(), OutputFormat::Text, &mut stdout, &mut stderr, false).await.unwrap();
            }
            assert!(stdout.is_empty());
            assert_eq!(String::from_utf8(stderr).unwrap(), expected, "case {} pretty={pretty}", case["name"]);
        }
        if let Some(report) = case.get("report") {
            let check = &report["project_checks"][0];
            for field in ["identity", "command", "cwd", "reason"] {
                assert!(expected.contains(check[field].as_str().unwrap()), "missing {field}");
            }
            assert!(expected.contains(&format!("Observed outcome: {}", check["status"].as_str().unwrap())));
            assert!(state.verification_status.contains(check["status"].as_str().unwrap()));
        } else {
            assert!(expected.contains("no recorded command evidence"));
            assert!(expected.contains("Legacy integrity notice only"));
            assert_eq!(state.verification_status, "checks not recorded; integrity passed");
        }
    }
}

#[test]
fn success_stdout_exit_seven_is_failed_and_blocked_has_no_execution_outcome() {
    let failed = example("failed");
    let turns: Vec<ConversationTurn> = serde_json::from_value(failed["turns"].clone()).unwrap();
    assert!(turns.iter().flat_map(|t| &t.blocks).any(|b| matches!(b, ContentBlock::ToolResult { content, .. } if content.starts_with("PASS\n"))));
    let state = replay(&failed);
    let text = notices(&state);
    assert!(text.contains("Command: echo PASS; exit 7"));
    assert!(text.contains("Observed outcome: failed; exit code: 7; timed out: false"));
    assert!(text.contains("Evidence: call check-failed; assistant turn assistant-1"));
    assert_eq!(state.verification_status, "checks failed; integrity passed");
    let blocked = notices(&replay(&example("blocked")));
    assert!(blocked.contains("Observed outcome: blocked; exit code: not recorded"));
    assert!(blocked.contains("Command execution was denied."));
    assert!(blocked.contains("No recorded command execution outcome."));
    let not_run = notices(&replay(&example("not_run")));
    assert!(not_run.contains("Command: cargo test --locked --offline"));
    assert!(not_run.contains("No matching recorded command execution."));
    assert!(not_run.contains("Evidence: call not recorded; assistant turn not recorded"));
}

#[test]
fn terminal_frames_show_command_outcome_and_integrity_at_normal_and_narrow_widths() {
    for name in ["failed", "blocked", "legacy_integrity_only"] {
        let state = replay(&example(name));
        for (width, height) in [(110, 40), (80, 30)] {
            let frame = snapshot(&state, width, height);
            if name == "failed" && width == 80 { println!("{frame}"); }
            assert!(frame.contains("Protected-file integrity: passed"), "{name}: {frame}");
            if name == "legacy_integrity_only" {
                assert!(frame.contains("no recorded command evidence"), "{frame}");
            } else {
                assert!(frame.contains("Command: echo PASS; exit"), "{frame}");
                assert!(frame.contains(&format!("Observed outcome: {name}")), "{frame}");
            }
        }
    }
}

#[tokio::test]
async fn machine_formats_preserve_every_raw_event_and_progress_never_enters_json() {
    for case in examples() {
        let mut input = vec![HarnessEvent::ToolStarted { session_id: "example".into(), call_id: "progress".into(), tool_name: "shell".into(), timestamp: Utc::now() },
            HarnessEvent::StreamDelta { session_id: "example".into(), delta: StreamDelta::TextDelta { delta: "All tests passed.\n".into() }, timestamp: Utc::now() }];
        input.extend(events(&case));
        let raw = serde_json::to_value(&input).unwrap();
        for format in [OutputFormat::Json, OutputFormat::StreamJson] {
            let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
            run_headless_with_status(session(input.clone()), "verify".into(), format, &mut stdout, &mut stderr, false).await.unwrap();
            assert!(stderr.is_empty());
            assert!(!stdout.contains(&0x1b));
            let actual = if format == OutputFormat::Json {
                let doc: Value = serde_json::from_slice(&stdout).unwrap();
                assert_eq!(doc["result"], "All tests passed.\n");
                doc["events"].clone()
            } else {
                Value::Array(String::from_utf8(stdout).unwrap().lines().map(|line| {
                    let event: HarnessEvent = serde_json::from_str(line).unwrap();
                    serde_json::to_value(event).unwrap()
                }).collect())
            };
            assert_eq!(actual, raw);
        }
    }
}

#[tokio::test]
async fn assistant_success_claim_does_not_override_recorded_failure_or_pollute_stdout() {
    let mut input = events(&example("failed"));
    input.insert(0, HarnessEvent::StreamDelta { session_id: "example".into(), delta: StreamDelta::TextDelta { delta: "All tests passed.\n".into() }, timestamp: Utc::now() });
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    run_headless_with_status(session(input), "verify".into(), OutputFormat::Text, &mut stdout, &mut stderr, false).await.unwrap();
    assert_eq!(stdout, b"All tests passed.\n");
    let text = String::from_utf8(stderr).unwrap();
    assert!(text.contains("Observed outcome: failed; exit code: 7"));
    assert!(!text.contains("Observed outcome: passed"));
    assert!(!text.contains('\x1b'));
}

#[test]
fn unrelated_session_stale_head_and_continuation_do_not_keep_active_pass() {
    let case = example("passed");
    let mut view = VerificationView::new("example");
    for event in events(&case) { view.observe(&event); }
    assert!(view.current().unwrap().summary.starts_with("checks passed"));
    let mut foreign = case["report"].clone();
    foreign["turn_id"] = json!("old-head");
    assert!(view.observe(&notice(foreign.to_string())).is_none());
    let mut event = notice(case["report"].to_string());
    if let HarnessEvent::Notice { session_id, .. } = &mut event { *session_id = "another-session".into(); }
    assert!(view.observe(&event).is_none());
    view.observe(&HarnessEvent::ToolStarted { session_id: "example".into(), call_id: "next".into(), tool_name: "shell".into(), timestamp: Utc::now() });
    assert!(view.current().is_none());
    assert!(view.observe(&notice(case["report"].to_string())).is_none());
    let mut state = replay(&case);
    state.reduce(HarnessEvent::StreamDelta { session_id: "example".into(), delta: StreamDelta::TextDelta { delta: "Continuing".into() }, timestamp: Utc::now() });
    assert_eq!(state.verification_status, "not recorded");
    view.set_session("new-session");
    assert!(view.current().is_none());
}

#[test]
fn checkpoint_and_new_session_cannot_reactivate_old_project_evidence() {
    let case = example("passed");
    let mut state = replay(&case);
    state.reduce(HarnessEvent::CheckpointCreated { session_id: "example".into(), shadow_commit_sha: "checkpoint".into(), turn_id: "final-1".into(), timestamp: Utc::now() });
    assert_eq!(state.verification_status, "checkpointed");
    state.reduce(notice(case["report"].to_string()));
    assert_eq!(state.verification_status, "checkpointed");
    state = replay(&case);
    state.reduce(HarnessEvent::SessionStarted { session_id: "new-session".into(), cwd: PathBuf::from("new-project"), timestamp: Utc::now() });
    assert_eq!(state.verification_status, "not recorded");
    state.reduce(notice(case["report"].to_string()));
    assert_eq!(state.verification_status, "not recorded");
}

#[test]
fn additive_fields_baseline_identity_and_malformed_reports_are_explicit() {
    let case = example("failed");
    let mut state = replay(&case);
    let mut report = case["report"].clone();
    report["project_instructions"] = json!({"unknown_additive_snapshot": true});
    report["project_checks"][0]["pre_existing"] = json!(true);
    report["project_checks"][0]["baseline_call_id"] = json!("baseline-exit-seven");
    report["project_checks"][0]["cwd"] = json!("project\u{1b}[31m\u{1b}[0m");
    state.reduce(notice(report.to_string()));
    let text = notices(&state);
    assert!(text.contains("Pre-existing failure; comparable baseline call: baseline-exit-seven"));
    assert!(!text.contains('\x1b'));
    state.reduce(notice(json!({"type": REPORT_TYPE, "turn_id": "final-1"}).to_string()));
    assert_eq!(state.verification_status, "checks not recorded; integrity unavailable");
    assert!(notices(&state).contains("Malformed verification report"));
}

#[test]
fn protected_file_failure_is_never_presented_as_a_project_command_failure() {
    let mut state = replay(&example("legacy_integrity_only"));
    state.reduce(HarnessEvent::VerificationFailed { session_id: "example".into(), reason: "protected config changed".into(), tampered_files: vec!["config".into()], timestamp: Utc::now() });
    assert_eq!(state.verification_status, "checks not recorded; integrity failed");
    let text = notices(&state);
    assert!(text.contains("Protected-file integrity: failed\n  Reason: protected config changed"));
    assert!(!text.contains("Observed outcome: failed"));
}
