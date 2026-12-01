use super::*;
use async_trait::async_trait;
use athena_contract::{AthenaError, EventStream, ModelTarget, SessionSummary};
use serde_json::Value;

struct Session(String);
#[async_trait]
impl HarnessSession for Session {
    fn session_id(&self) -> &str { &self.0 }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _: String, _: TaskPhase) -> Result<EventStream, AthenaError> { unreachable!() }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok("restored".into()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok("forked".into()) }
    async fn resolve_approval(&self, _: &str, _: ApprovalDecision) -> Result<(), AthenaError> { unreachable!() }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> { unreachable!() }
}
struct Kernel;
#[async_trait]
impl HarnessKernel for Kernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Arc::new(Session("worktree".into()))) }
    async fn resume_session(&self, id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Arc::new(Session(id.into()))) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(vec![]) }
}
fn passed_state(cwd: PathBuf) -> TuiState {
    let fixture: Value = serde_json::from_str(include_str!("../../../athena-runtime/tests/fixtures/verification_reports.json")).unwrap();
    let events: Vec<HarnessEvent> = serde_json::from_value(fixture["examples"].as_array().unwrap().iter().find(|v| v["name"] == "passed").unwrap()["events"].clone()).unwrap();
    let mut state = TuiState::new(ModelTarget::gpt_6_1_sol_default(), cwd, None, "example".into());
    for event in events { state.reduce(event); }
    assert_eq!(state.verification_status, "checks passed; integrity passed");
    state
}

#[tokio::test]
async fn resume_fork_undo_and_worktree_clear_verification_before_any_new_event() {
    let fixture = tempfile::TempDir::new().unwrap();
    let repo = fixture.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    for args in [vec!["init"], vec!["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "--allow-empty", "-m", "fixture"]] {
        let output = std::process::Command::new("git").arg("-C").arg(&repo).args(args).output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    }
    let kernel: Arc<dyn HarnessKernel> = Arc::new(Kernel);
    let protocols = Arc::new(AthenaProtocolHub::new());
    for action in [Action::Resume("resumed".into()), Action::Fork(String::new()), Action::Undo, Action::Worktree("verification".into())] {
        let mut state = passed_state(repo.clone());
        let mut session: Arc<dyn HarnessSession> = Arc::new(Session("example".into()));
        dispatch(action, &mut state, &mut session, &kernel, &protocols).await.unwrap();
        assert_eq!(state.verification_status, "not recorded");
    }
}
