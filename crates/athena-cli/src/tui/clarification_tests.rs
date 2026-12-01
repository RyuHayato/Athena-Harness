use super::*;
use crate::clarification::tests::{Session, question, notice};
use std::sync::atomic::Ordering;
use async_trait::async_trait;
use athena_contract::{AthenaError, ModelTarget, SessionSummary};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

struct Kernel;
#[async_trait]
impl HarnessKernel for Kernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Session::new("new")) }
    async fn resume_session(&self, id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Session::new(id)) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(vec![]) }
}
fn state() -> TuiState { TuiState::new(ModelTarget::gpt_6_1_sol_default(), PathBuf::from("."), None, "s".into()) }

#[test]
fn question_actions_require_explicit_answer_and_never_reuse_approval_keys() {
    assert_eq!(state::slash_command("/answer q1 --choice a").unwrap(), Action::AnswerQuestion("q1".into(), ClarificationAnswer::Choice { choice_id: "a".into() }));
    assert_eq!(state::slash_command("/answer q1 --text source A").unwrap(), Action::AnswerQuestion("q1".into(), ClarificationAnswer::Text { text: "source A".into() }));
    for invalid in ["/answer q1", "/answer q1 yes", "/answer q1 --choice a b", "/continue-question", "/cancel-question q1 q2"] { assert!(state::slash_command(invalid).is_err()); }
    let mut state = state(); state.hydrate_clarification(Some(question("s"))).unwrap();
    state.composer = "a".into(); assert!(state.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)).is_none()); assert_eq!(state.composer, "a");
    state.composer.clear(); assert!(state.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE)).is_none()); assert_eq!(state.composer, "y");
    state.composer = "/answer q1 --text chosen source".into(); assert!(matches!(state.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)), Some(Action::AnswerQuestion(_, _))));
}

#[tokio::test]
async fn startup_resume_fork_and_unknown_answer_hydrate_authoritative_state_before_events() {
    let original = Session::new("s"); let mut session: Arc<dyn HarnessSession> = original.clone(); let mut state = state();
    hydrate_question(&mut state, &session).await.unwrap(); assert_eq!(state.current_clarification().unwrap().session_id, "s");
    assert!(answer_question(&mut state, &session, "unknown", ClarificationAnswer::Text { text: "answer".into() }).await.unwrap().is_none());
    assert_eq!(state.current_clarification().unwrap().question_id, "q1"); assert_eq!(original.continuations.load(Ordering::SeqCst), 0);
    let kernel: Arc<dyn HarnessKernel> = Arc::new(Kernel); let protocols = Arc::new(AthenaProtocolHub::new());
    dispatch(Action::Resume("resumed".into()), &mut state, &mut session, &kernel, &protocols).await.unwrap();
    assert_eq!(state.current_clarification().unwrap().session_id, "resumed");
    state.reduce(notice(question("s"))); assert_eq!(state.current_clarification().unwrap().session_id, "resumed");
    dispatch(Action::Fork("turn".into()), &mut state, &mut session, &kernel, &protocols).await.unwrap(); assert_eq!(state.current_clarification().unwrap().session_id, "fork");
    dispatch(Action::CancelQuestion("q1".into()), &mut state, &mut session, &kernel, &protocols).await.unwrap();
    assert!(!crate::clarification::outstanding(state.current_clarification().unwrap()));
}

#[tokio::test]
async fn tui_answer_continues_existing_chain_and_waits_for_distinct_approval() {
    let concrete = Session::new("s"); let session: Arc<dyn HarnessSession> = concrete.clone(); let mut state = state();
    hydrate_question(&mut state, &session).await.unwrap();
    let mut stream = answer_question(&mut state, &session, "q1", ClarificationAnswer::Choice { choice_id: "a".into() }).await.unwrap().unwrap();
    while let Some(event) = stream.next().await { state.reduce(event.unwrap()); }
    assert_eq!(concrete.submissions.load(Ordering::SeqCst), 0); assert_eq!(concrete.continuations.load(Ordering::SeqCst), 1); assert!(concrete.approvals.lock().unwrap().is_empty());
    assert_eq!(state.pending_approvals.len(), 1);
    assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE)), Some(Action::Approve("approve1".into(), ApprovalDecision::AllowOnce)));
    assert!(answer_question(&mut state, &session, "q1", ClarificationAnswer::Text { text: "duplicate".into() }).await.unwrap().is_none()); assert_eq!(concrete.continuations.load(Ordering::SeqCst), 1);
}

#[test]
fn stale_event_pumps_cannot_change_question_or_finish_current_generation() {
    let mut state = state(); state.busy = true;
    assert!(!reduce_pump(&mut state, 2, 1, Pump::Event(notice(question("s"))))); assert!(state.current_clarification().is_none());
    assert!(!reduce_pump(&mut state, 2, 1, Pump::Done)); assert!(state.busy);
    assert!(!reduce_pump(&mut state, 2, 2, Pump::Event(notice(question("s"))))); assert!(state.current_clarification().is_none());
    state.hydrate_clarification(Some(question("s"))).unwrap();
    assert!(reduce_pump(&mut state, 2, 2, Pump::Done)); assert!(!state.busy);
}
