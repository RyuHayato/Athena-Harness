use super::*;
use std::sync::{Mutex, atomic::{AtomicUsize, Ordering}};
use async_trait::async_trait;
use athena_contract::{ApprovalDecision, ApprovalRequest, AthenaError, ClarificationAnswer, ContentBlock, ConversationTurn, EventStream, ModelTarget, StreamDelta, TaskPhase};
use chrono::Utc;
use futures::stream;

pub(crate) fn question(session: &str) -> ClarificationQuestion {
    ClarificationQuestion { question_id: "q1".into(), session_id: session.into(), raising_turn_id: "turn1".into(), call_id: "ask1".into(), prompt: "Which source?".into(), choices: vec![athena_contract::ClarificationChoice { id: "a".into(), label: "Source A".into() }], allow_free_text: true, blocked_operation: "write report".into(), blocked_call_ids: vec!["write1".into()], status: ClarificationStatus::Pending, continuation_status: Continuation::Waiting, answer: None, reason: None }
}
pub(crate) fn notice(q: ClarificationQuestion) -> HarnessEvent { HarnessEvent::Notice { session_id: q.session_id.clone(), message: serde_json::to_string(&ClarificationNotice::new(q)).unwrap(), timestamp: Utc::now() } }
fn assistant(session: &str, id: &str, call: &str) -> HarnessEvent {
    HarnessEvent::TurnAppended { session_id: session.into(), turn: ConversationTurn { id: id.into(), parent_id: None, role: TurnRole::Assistant, blocks: vec![ContentBlock::ToolUse { id: call.into(), name: "request_clarification".into(), args: serde_json::json!({"prompt":"Which source?"}) }], created_at: Utc::now(), pinned: false, folded_into_turn_id: None }, timestamp: Utc::now() }
}
pub(crate) struct Session {
    pub(crate) id: String,
    pub(crate) current: Mutex<Option<ClarificationQuestion>>,
    pub(crate) answers: AtomicUsize,
    pub(crate) continuations: AtomicUsize,
    pub(crate) submissions: AtomicUsize,
    pub(crate) approvals: Mutex<Vec<ApprovalDecision>>,
}
impl Session {
    pub(crate) fn new(id: &str) -> Arc<Self> { Arc::new(Self { id: id.into(), current: Mutex::new(Some(question(id))), answers: AtomicUsize::new(0), continuations: AtomicUsize::new(0), submissions: AtomicUsize::new(0), approvals: Mutex::new(vec![]) }) }
    fn resolution(&self, id: &str, disposition: ClarificationDisposition, q: Option<ClarificationQuestion>) -> ClarificationResolution { ClarificationResolution { question_id: id.into(), disposition, question: q, reason: None } }
}
#[async_trait]
impl HarnessSession for Session {
    fn session_id(&self) -> &str { &self.id }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn current_clarification(&self) -> Result<Option<ClarificationQuestion>, AthenaError> { Ok(self.current.lock().unwrap().clone()) }
    async fn answer_clarification(&self, id: &str, answer: ClarificationAnswer) -> Result<ClarificationResolution, AthenaError> {
        self.answers.fetch_add(1, Ordering::SeqCst);
        let mut guard = self.current.lock().unwrap();
        let Some(q) = guard.as_mut().filter(|q| q.question_id == id) else { return Ok(self.resolution(id, ClarificationDisposition::Unknown, None)); };
        let disposition = if q.continuation_status == Continuation::Consumed { ClarificationDisposition::Continued } else if q.status == ClarificationStatus::Cancelled { ClarificationDisposition::Cancelled } else if q.status == ClarificationStatus::Answered { ClarificationDisposition::Duplicate } else { q.answer = Some(answer); q.status = ClarificationStatus::Answered; q.continuation_status = Continuation::Ready; ClarificationDisposition::Accepted };
        Ok(self.resolution(id, disposition, Some(q.clone())))
    }
    async fn continue_clarification(&self, id: &str) -> Result<EventStream, AthenaError> {
        let mut guard = self.current.lock().unwrap();
        let q = guard.as_mut().filter(|q| q.question_id == id).ok_or_else(|| AthenaError::Config("unknown question".into()))?;
        if q.continuation_status == Continuation::Consumed { return Ok(Box::pin(stream::iter(vec![Ok(notice(q.clone()))]))); }
        if q.continuation_status != Continuation::Ready { return Err(AthenaError::Config("question is not ready".into())); }
        self.continuations.fetch_add(1, Ordering::SeqCst);
        q.continuation_status = Continuation::Consumed;
        let events = vec![HarnessEvent::ApprovalQueued { request: ApprovalRequest { id: "approve1".into(), session_id: self.id.clone(), tool_name: "shell".into(), summary: "Write report?".into(), command_or_path: "write report".into(), prefix_rule_candidate: None, created_at: Utc::now() }, timestamp: Utc::now() }, HarnessEvent::StreamDelta { session_id: self.id.clone(), delta: StreamDelta::TextDelta { delta: "continued".into() }, timestamp: Utc::now() }, notice(q.clone())];
        Ok(Box::pin(stream::iter(events.into_iter().map(Ok))))
    }
    async fn cancel_clarification(&self, id: &str) -> Result<ClarificationResolution, AthenaError> {
        let mut guard = self.current.lock().unwrap();
        let Some(q) = guard.as_mut().filter(|q| q.question_id == id) else { return Ok(self.resolution(id, ClarificationDisposition::Unknown, None)); };
        q.status = ClarificationStatus::Cancelled; q.continuation_status = Continuation::Cancelled;
        Ok(self.resolution(id, ClarificationDisposition::Cancelled, Some(q.clone())))
    }
    async fn submit_prompt(&self, _: String, _: TaskPhase) -> Result<EventStream, AthenaError> {
        self.submissions.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(stream::iter(vec![Ok(assistant(&self.id, "turn1", "ask1")), Ok(notice(self.current.lock().unwrap().clone().unwrap()))])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok("checkpoint".into()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok("fork".into()) }
    async fn resolve_approval(&self, _: &str, decision: ApprovalDecision) -> Result<(), AthenaError> { self.approvals.lock().unwrap().push(decision); Ok(()) }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}
fn answer(no_continue: bool) -> QuestionCommand { QuestionCommand::Answer { question_id: "q1".into(), choice: Some("a".into()), text: None, no_continue } }

#[test]
fn parser_requires_explicit_question_answer_and_rejects_startup_conflicts() {
    for args in [vec!["athena", "questions", "--session", "s", "show"], vec!["athena", "questions", "--session", "s", "answer", "q1", "--text", "source A", "--no-continue", "--output-format", "json"], vec!["athena", "questions", "--session", "s", "continue", "q1"], vec!["athena", "questions", "--session", "s", "cancel", "q1"]] {
        let parsed = crate::try_parse_args_from(args).unwrap(); parsed.validate_question_command().unwrap(); assert_eq!(parsed.command.as_ref().unwrap().question_session_id(), Some("s"));
    }
    for suffix in [vec![], vec!["--choice", "a", "--text", "b"]] { let mut args = vec!["athena", "questions", "--session", "s", "answer", "q1"]; args.extend(suffix); assert!(crate::try_parse_args_from(args).is_err()); }
    for prefix in [vec!["--prompt", "new"], vec!["--resume", "other"], vec!["--worktree", "new"], vec!["--model", "other"]] { let mut args = vec!["athena"]; args.extend(prefix); args.extend(["questions", "--session", "s", "show"]); assert!(crate::try_parse_args_from(args).unwrap().validate_question_command().is_err()); }
}

#[tokio::test]
async fn headless_pending_is_actionable_in_plain_pretty_json_and_ndjson_without_answering() {
    for auto in [false, true] {
        for format in [OutputFormat::Text, OutputFormat::Json, OutputFormat::StreamJson] {
            let session = Session::new("s"); let mut out = vec![]; let mut status = vec![];
            crate::run_headless_with_status(session.clone(), "work".into(), format, &mut out, &mut status, auto).await.unwrap();
            if format == OutputFormat::Text { assert!(out.is_empty()); let text = String::from_utf8(status).unwrap(); assert!(text.contains("questions --session s answer q1") && text.contains("does not grant tool permission")); assert!(!text.contains('')); } else { assert!(status.is_empty()); let text = String::from_utf8(out).unwrap(); if format == OutputFormat::Json { let value: serde_json::Value = serde_json::from_str(&text).unwrap(); assert_eq!(value["clarification"]["question_id"], "q1"); } else { assert_eq!(text.lines().count(), 2); for line in text.lines() { serde_json::from_str::<HarnessEvent>(line).unwrap(); } } }
            assert_eq!(session.answers.load(Ordering::SeqCst), 0); assert!(session.approvals.lock().unwrap().is_empty());
        }
        let session = Session::new("s"); let (mut out, mut status) = (vec![], vec![]);
        crate::run_headless_pretty_with_status(session.clone(), "work".into(), &mut out, &mut status, auto).await.unwrap();
        assert!(out.is_empty()); assert!(String::from_utf8(status).unwrap().contains("Blocked operation: write report")); assert_eq!(session.answers.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn accept_only_survives_separate_continue_and_duplicates_do_not_resubmit() {
    let session = Session::new("s"); let (mut out, mut status) = (vec![], vec![]);
    run_command(session.clone(), answer(true), OutputFormat::Json, &mut out, &mut status, true).await.unwrap();
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&out).unwrap()["resolution"]["disposition"], "accepted");
    assert_eq!(session.continuations.load(Ordering::SeqCst), 0); assert!(session.approvals.lock().unwrap().is_empty());
    out.clear(); run_command(session.clone(), QuestionCommand::Continue { question_id: "q1".into() }, OutputFormat::Json, &mut out, &mut status, false).await.unwrap();
    let doc: serde_json::Value = serde_json::from_slice(&out).unwrap(); assert_eq!(doc["result"], "continued");
    assert!(matches!(session.approvals.lock().unwrap().as_slice(), [ApprovalDecision::Deny { .. }]));
    out.clear(); run_command(session.clone(), answer(false), OutputFormat::Json, &mut out, &mut status, true).await.unwrap();
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&out).unwrap()["resolution"]["disposition"], "continued");
    assert_eq!(session.continuations.load(Ordering::SeqCst), 1); assert_eq!(session.submissions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn answer_and_continue_machine_output_is_single_json_or_typed_ndjson_and_approval_is_separate() {
    for format in [OutputFormat::Json, OutputFormat::StreamJson] {
        let session = Session::new("s"); let (mut out, mut status) = (vec![], vec![]);
        run_command(session.clone(), answer(false), format, &mut out, &mut status, true).await.unwrap();
        assert!(status.is_empty()); let text = String::from_utf8(out).unwrap();
        if format == OutputFormat::Json { let doc: serde_json::Value = serde_json::from_str(&text).unwrap(); assert_eq!(doc["resolution"]["disposition"], "accepted"); assert_eq!(doc["result"], "continued"); assert_eq!(doc["events"].as_array().unwrap().len(), 3); } else { let lines: Vec<_> = text.lines().collect(); assert_eq!(lines.len(), 4); assert_eq!(serde_json::from_str::<serde_json::Value>(lines[0]).unwrap()["type"], "athena.clarification_resolution.v1"); for line in &lines[1..] { serde_json::from_str::<HarnessEvent>(line).unwrap(); } }
        assert_eq!(session.continuations.load(Ordering::SeqCst), 1); assert_eq!(session.submissions.load(Ordering::SeqCst), 0); assert_eq!(*session.approvals.lock().unwrap(), vec![ApprovalDecision::AllowOnce]);
    }
}

#[tokio::test]
async fn unknown_and_cancelled_answers_never_continue() {
    let session = Session::new("s"); let (mut out, mut status) = (vec![], vec![]);
    run_command(session.clone(), QuestionCommand::Answer { question_id: "stale".into(), choice: Some("a".into()), text: None, no_continue: false }, OutputFormat::Text, &mut out, &mut status, true).await.unwrap();
    assert_eq!(session.current.lock().unwrap().as_ref().unwrap().status, ClarificationStatus::Pending);
    run_command(session.clone(), QuestionCommand::Cancel { question_id: "q1".into() }, OutputFormat::Text, &mut out, &mut status, true).await.unwrap();
    run_command(session.clone(), answer(false), OutputFormat::Text, &mut out, &mut status, true).await.unwrap();
    assert_eq!(session.continuations.load(Ordering::SeqCst), 0); assert_eq!(session.submissions.load(Ordering::SeqCst), 0); assert!(session.approvals.lock().unwrap().is_empty());
}

#[test]
fn view_binds_session_raising_turn_call_and_monotonic_question_state() {
    let mut view = ClarificationView::new("s");
    assert!(view.observe(&notice(question("s"))).is_none()); assert!(view.current().is_none());
    view.observe(&assistant("s", "turn1", "ask1"));
    let q = question("s");
    let mut foreign = notice(q.clone()); if let HarnessEvent::Notice { session_id, .. } = &mut foreign { *session_id = "foreign".into(); } assert!(view.observe(&foreign).is_none());
    assert!(view.observe(&notice(question("foreign"))).is_none());
    for (turn, call) in [("stale", "ask1"), ("turn1", "other")] { let mut invalid = q.clone(); invalid.raising_turn_id = turn.into(); invalid.call_id = call.into(); assert!(view.observe(&notice(invalid)).is_none()); }
    assert!(view.observe(&notice(q.clone())).is_some());
    let mut running = q.clone(); running.status = ClarificationStatus::Answered; running.continuation_status = Continuation::Running; assert!(view.observe(&notice(running.clone())).is_some());
    assert!(view.observe(&notice(q.clone())).is_none());
    let mut ready = running.clone(); ready.continuation_status = Continuation::Ready; assert!(view.observe(&notice(ready)).is_none());
    view.observe(&assistant("s", "later", "ask2"));
    let mut consumed = running; consumed.continuation_status = Continuation::Consumed; assert!(view.observe(&notice(consumed)).is_some()); assert!(view.observe(&notice(q)).is_none());
    assert_eq!(view.current().unwrap().continuation_status, Continuation::Consumed);
    assert!(view.hydrate(Some(question("foreign"))).is_err());
}

#[test]
fn authoritative_cold_state_advances_without_replayed_turn_but_new_question_needs_its_call() {
    let mut q = question("s"); q.status = ClarificationStatus::Answered; q.continuation_status = Continuation::Ready;
    let mut view = ClarificationView::new("s"); view.hydrate(Some(q.clone())).unwrap();
    q.continuation_status = Continuation::Running; assert!(view.observe(&notice(q.clone())).is_some());
    let mut next = question("s"); next.question_id = "q2".into(); next.raising_turn_id = "next-turn".into(); next.call_id = "next-ask".into();
    assert!(view.observe(&notice(next.clone())).is_none());
    view.observe(&assistant("s", "next-turn", "next-ask")); assert!(view.observe(&notice(next.clone())).is_some());
    assert_eq!(view.current().unwrap().question_id, "q2");
    assert!(view.observe(&notice(q)).is_none(), "an earlier observed question cannot replace the current question");
    assert_eq!(view.current().unwrap().question_id, "q2");
}

#[test]
fn free_text_question_instructions_and_untrusted_terminal_controls_are_explicit() {
    let mut q = question("s"); q.choices.clear(); q.prompt = "Which source?\u{1b}[2J\u{7}".into();
    let text = render_question(&q); assert!(text.contains("answer q1 --text <TEXT>")); assert!(!text.contains("--choice")); assert!(!text.contains('\u{1b}') && !text.contains('\u{7}'));
}

#[tokio::test]
async fn headless_binds_new_question_notices_and_retains_next_question_after_answer_continuation() {
    let session = Session::new("s");
    *session.current.lock().unwrap() = None;
    let mut out = vec![]; let mut status = vec![];
    crate::consume_headless_stream(session.clone(), Box::pin(stream::iter(vec![Ok(notice(question("s")))])), OutputFormat::Json, &mut out, &mut status, true, None).await.unwrap();
    let doc: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert!(doc.get("clarification").is_none(), "an uncorrelated same-session Notice cannot create a question");

    let mut original = question("s"); original.status = ClarificationStatus::Answered; original.continuation_status = Continuation::Running;
    *session.current.lock().unwrap() = Some(original.clone());
    let mut next = question("s"); next.question_id = "q2".into(); next.raising_turn_id = "turn2".into(); next.call_id = "ask2".into();
    let resolution = ClarificationResolution { question_id: original.question_id.clone(), disposition: ClarificationDisposition::Accepted, question: Some(original), reason: None };
    let events = vec![Ok(assistant("s", "turn2", "ask2")), Ok(notice(next))];
    out.clear();
    crate::consume_headless_stream(session.clone(), Box::pin(stream::iter(events)), OutputFormat::Json, &mut out, &mut status, true, Some(resolution)).await.unwrap();
    let doc: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(doc["resolution"]["disposition"], "accepted"); assert_eq!(doc["clarification"]["question_id"], "q2");
    assert!(status.is_empty()); assert_eq!(session.answers.load(Ordering::SeqCst), 0); assert!(session.approvals.lock().unwrap().is_empty());
}
