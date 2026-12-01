use super::*;
use async_trait::async_trait;
use athena_contract::{AthenaError, EventStream, ModelTarget, SessionSummary};

struct Session { id: String, cwd: PathBuf, research: bool }
#[async_trait]
impl HarnessSession for Session {
    fn session_id(&self) -> &str { &self.id }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    fn is_research(&self) -> bool { self.research }
    fn workspace(&self) -> Option<PathBuf> { Some(self.cwd.clone()) }
    fn execution_backend(&self) -> athena_contract::ExecutionBackendInfo {
        if self.id == "isolated" { athena_contract::ExecutionBackendInfo { kind: athena_contract::ExecutionBackendKind::Isolated, backend_id: Some("docker".into()), generation: Some(1) } } else { Default::default() }
    }
    async fn submit_prompt(&self, _:String, _:TaskPhase) -> Result<EventStream,AthenaError> { unreachable!() }
    async fn fork_session(&self, _: &str) -> Result<String,AthenaError> { Ok("fork".into()) }
    async fn undo_last_turn(&self) -> Result<String,AthenaError> { panic!("research undo reached session") }
    async fn resolve_approval(&self, _: &str, _:ApprovalDecision) -> Result<(),AthenaError> { unreachable!() }
    async fn switch_model(&self, _:ModelTarget) -> Result<(),AthenaError> { unreachable!() }
}
struct Kernel { cwd: PathBuf }
#[async_trait]
impl HarnessKernel for Kernel {
    async fn create_session(&self, _:PathBuf, _:ModelTarget) -> Result<Arc<dyn HarnessSession>,AthenaError> { panic!("research worktree reached kernel") }
    async fn resume_session(&self, id:&str) -> Result<Arc<dyn HarnessSession>,AthenaError> {
        Ok(Arc::new(Session { id:id.into(), cwd:self.cwd.join(id), research:id!="ordinary" }))
    }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>,AthenaError> { Ok(vec![]) }
}

#[tokio::test]
async fn research_actions_are_rejected_before_workspace_effects() {
    let dir = tempfile::tempdir().unwrap();
    let kernel:Arc<dyn HarnessKernel> = Arc::new(Kernel { cwd:dir.path().into() });
    let protocols=Arc::new(AthenaProtocolHub::new());
    let mut session:Arc<dyn HarnessSession> = Arc::new(Session { id:"r".into(),cwd:dir.path().into(),research:true });
    let mut state=TuiState::new(session.current_target(),dir.path().into(),None,"r".into());
    for action in [Action::Undo,Action::Export("markdown".into()),Action::Worktree("bad".into()),Action::Cron,Action::Memory("x".into()),Action::Skills,Action::Verify] {
        assert!(dispatch(action,&mut state,&mut session,&kernel,&protocols).await.unwrap_err().to_string().contains("research safety"));
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(),0);
}

#[tokio::test]
async fn session_switch_adopts_real_workspace_and_cannot_downgrade_research() {
    let dir=tempfile::tempdir().unwrap();
    let kernel:Arc<dyn HarnessKernel>=Arc::new(Kernel { cwd:dir.path().into() });
    let protocols=Arc::new(AthenaProtocolHub::new());
    let mut session:Arc<dyn HarnessSession>=Arc::new(Session { id:"ordinary".into(),cwd:dir.path().into(),research:false });
    let mut state=TuiState::new(session.current_target(),dir.path().into(),Some(dir.path().into()),"ordinary".into());
    state.workspace_files=Some(vec!["stale.txt".into()]);
    dispatch(Action::Resume("research".into()),&mut state,&mut session,&kernel,&protocols).await.unwrap();
    assert!(session.is_research()); assert_eq!(state.cwd,dir.path().join("research"));
    assert!(state.worktree.is_none() && state.workspace_files.is_none());
    assert!(dispatch(Action::Resume("ordinary".into()),&mut state,&mut session,&kernel,&protocols).await.is_err());
    assert_eq!(session.session_id(),"research"); assert_eq!(state.cwd,dir.path().join("research"));
    dispatch(Action::Fork("turn".into()),&mut state,&mut session,&kernel,&protocols).await.unwrap();
    assert!(session.is_research()); assert_eq!(state.cwd,dir.path().join("fork"));
}

#[tokio::test]
async fn isolated_tui_guards_precede_host_operations_and_session_adoption() {
    let dir = tempfile::tempdir().unwrap();
    let kernel: Arc<dyn HarnessKernel> = Arc::new(Kernel { cwd: dir.path().into() });
    let protocols = Arc::new(AthenaProtocolHub::new());
    let mut session: Arc<dyn HarnessSession> = Arc::new(Session { id: "isolated".into(), cwd: dir.path().into(), research: false });
    let mut state = TuiState::new(session.current_target(), dir.path().into(), None, "isolated".into());
    for action in [Action::Undo,Action::Export("markdown".into()),Action::Worktree("bad".into()),Action::Cron,Action::Memory("x".into()),Action::Skills,Action::Verify,Action::Resume("ordinary".into())] {
        assert!(dispatch(action, &mut state, &mut session, &kernel, &protocols).await.unwrap_err().to_string().contains("isolated backend unavailable"));
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    session = Arc::new(Session { id: "ordinary".into(), cwd: dir.path().into(), research: false });
    assert!(dispatch(Action::Resume("isolated".into()), &mut state, &mut session, &kernel, &protocols).await.is_err());
    assert_eq!(session.session_id(), "ordinary");
}
