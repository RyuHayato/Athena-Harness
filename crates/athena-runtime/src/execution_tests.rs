// Offline tests of the production runtime binding. This factory simulates a
// guest directory; it is not evidence of an actual container/process boundary.
use super::*;
use crate::execution::*;
use athena_contract::{ClarificationAnswer, ClarificationContinuationStatus as Continuation,
    ClarificationDisposition, ExecutionBackendKind, ExecutionFilesystemRecovery as Filesystem,
    ExecutionProcessRecovery as Process, ExecutionProcessReport, ExecutionRecoveryReport, HarnessEvent};
use std::{collections::VecDeque, sync::{Mutex, atomic::AtomicBool}, time::Duration};
use tokio::sync::Notify;

struct Script { batches: Mutex<VecDeque<Vec<StreamDelta>>>, requests: Mutex<Vec<ModelInvocationRequest>> }
impl Script { fn new(batches: Vec<Vec<StreamDelta>>) -> Arc<Self> { Arc::new(Self { batches: Mutex::new(batches.into()), requests: Mutex::new(Vec::new()) }) } }
#[async_trait]
impl ProviderAdapter for Script {
    fn wire_protocol(&self) -> WireProtocol { WireProtocol::OpenaiResponses }
    async fn stream(&self, request: ModelInvocationRequest) -> Result<DeltaStream,AthenaError> {
        self.requests.lock().unwrap().push(request);
        let batch=self.batches.lock().unwrap().pop_front().expect("unexpected provider invocation");
        Ok(Box::pin(stream::iter(batch.into_iter().map(Ok))))
    }
    async fn compact(&self,_:ModelInvocationRequest)->Result<CompactionResult,AthenaError>{panic!("unexpected compact")}
}
fn call(id:&str,name:&str,args:Value)->StreamDelta{StreamDelta::ToolCall{id:id.into(),name:name.into(),args}}
fn done()->Vec<StreamDelta>{vec![StreamDelta::TextDelta{delta:"done".into()}]}
fn ask()->StreamDelta{call("question",crate::clarification::TOOL,json!({"prompt":"Proceed?","choices":[{"id":"yes","label":"Yes"}],"allow_free_text":false}))}

struct GuestState { descriptor:SessionExecutionDescriptor, filesystem:Filesystem, active:bool, unknown:bool, snapshots:HashMap<String,Vec<u8>> }
struct Control { state:Mutex<GuestState>, guest:PathBuf, calls:Mutex<Vec<String>>, stops:AtomicUsize, snapshots:AtomicUsize, fail_stop:AtomicBool, fail_restore:AtomicBool, entered:Notify }
impl Control {
    fn state(&self)->SessionExecutionState {
        let s=self.state.lock().unwrap();
        SessionExecutionState{descriptor:s.descriptor.clone(),recovery:ExecutionRecoveryReport{backend:"docker".into(),evidence:"offline runtime factory mock; no real guest boundary proof".into(),generation:s.descriptor.generation,filesystem_recovery:s.filesystem.clone(),process_recovery:if s.active||s.unknown {vec![ExecutionProcessReport{task_id:"background".into(),generation:s.descriptor.generation,recovery:if s.unknown {Process::Unknown{reason:"interrupted process outcome not recovered by filesystem restore".into()}}else{Process::Running},timed_out:false,cancellation_requested:false}]}else{Vec::new()},retained_containers:Vec::new(),retained_volumes:Vec::new(),cleanup_requested:false,cleanup_failures:Vec::new()}}
    }
}
#[async_trait]
impl SessionExecutionControl for Control {
    async fn current(&self)->Result<SessionExecutionState,AthenaError>{Ok(self.state())}
    async fn stop(&self)->Result<SessionExecutionState,AthenaError>{
        self.stops.fetch_add(1,Ordering::SeqCst);
        if self.fail_stop.load(Ordering::SeqCst){return Err(unavailable("injected stop failure"));}
        self.state.lock().unwrap().active=false;Ok(self.state())
    }
    async fn snapshot(&self,label:&str)->Result<String,AthenaError>{
        self.snapshots.fetch_add(1,Ordering::SeqCst);
        let mut s=self.state.lock().unwrap();
        if s.active{return Err(unavailable("snapshot requires quiescent guest"));}
        let bytes=std::fs::read(self.guest.join("sentinel")).unwrap();
        s.snapshots.insert(label.into(),bytes);Ok(label.into())
    }
    async fn restore(&self,id:&str)->Result<SessionExecutionState,AthenaError>{
        let mut s=self.state.lock().unwrap();
        let bytes=s.snapshots.get(id).cloned().ok_or_else(||unavailable("unknown snapshot"))?;
        if self.fail_restore.swap(false,Ordering::SeqCst){s.filesystem=Filesystem::Restoring{snapshot_id:id.into(),candidate_volume:"candidate".into(),next_generation:s.descriptor.generation+1};return Err(unavailable("interrupted restore"));}
        std::fs::write(self.guest.join("sentinel"),bytes).unwrap();s.descriptor.generation+=1;
        s.filesystem=Filesystem::Restored{snapshot_id:id.into()};Ok(self.state_after_unlock(s))
    }
}
impl Control { fn state_after_unlock(&self,guard:std::sync::MutexGuard<'_,GuestState>)->SessionExecutionState{drop(guard);self.state()} }
struct GuestTool { control:Arc<Control>, name:&'static str }
#[async_trait]
impl Tool for GuestTool {
    fn schema(&self)->ToolSchema{ToolSchema{name:self.name.into(),description:"bound mock guest".into(),input_schema:json!({"type":"object"}),defer_loading:false,read_only:false}}
    async fn execute(&self,args:Value,_:&ToolExecutionContext)->Result<ToolOutput,AthenaError>{
        self.control.calls.lock().unwrap().push(self.name.into());
        match (self.name,args["command"].as_str().unwrap_or("")) {
            ("shell","block")=>{self.control.entered.notify_one();futures::future::pending::<()>().await;}
            ("shell","background")=>self.control.state.lock().unwrap().active=true,
            ("shell","edit")=>std::fs::write(self.control.guest.join("sentinel"),"guest edited").unwrap(),
            ("shell_kill",_)=>self.control.state.lock().unwrap().active=false,
            _=>{}
        }
        Ok(ToolOutput{output:"guest result".into(),is_error:false,metadata:[("status".into(),json!("completed")),("exit_code".into(),json!(0))].into_iter().collect()})
    }
}
struct GuestTools(Arc<Control>);
#[async_trait]
impl ToolsetProvider for GuestTools {
    fn tools_for_strategy(&self,_:EditStrategy)->Vec<Arc<dyn Tool>>{["shell","shell_output","shell_kill","spoof_host"].into_iter().map(|name|Arc::new(GuestTool{control:self.0.clone(),name}) as Arc<dyn Tool>).collect()}
    async fn snapshot_workspace(&self,_:&Path,_:&str)->Result<String,AthenaError>{panic!("only explicit control snapshots are allowed")}
    async fn restore_snapshot(&self,_:&Path,_:&str)->Result<(),AthenaError>{panic!("host restore must not be used")}
    async fn generate_repo_map(&self,_:&Path)->Result<String,AthenaError>{panic!("guest repo-map unsupported")}
    async fn collect_diagnostics(&self,_:&Path,_:&[PathBuf])->Result<Vec<athena_contract::DiagnosticEntry>,AthenaError>{panic!("host diagnostics must not be used")}
}
struct Factory { root:PathBuf, controls:Mutex<HashMap<String,Arc<Control>>>, creates:AtomicUsize,reconnects:AtomicUsize, fail:AtomicBool }
impl Factory {
    fn new(root:&Path)->Arc<Self>{Arc::new(Self{root:root.into(),controls:Mutex::new(HashMap::new()),creates:AtomicUsize::new(0),reconnects:AtomicUsize::new(0),fail:AtomicBool::new(false)})}
    fn control(&self,id:&str)->Arc<Control>{self.controls.lock().unwrap()[id].clone()}
    fn bound(&self,control:Arc<Control>)->ResolvedSessionExecution{ResolvedSessionExecution{toolset:Arc::new(GuestTools(control.clone())),control}}
}
#[async_trait]
impl SessionExecutionFactory for Factory {
    fn validate(&self,backend:&str,config:&Value,_:&Path)->Result<Value,AthenaError>{if backend!="docker"||config!=&json!({"seed":"selected"}){return Err(unavailable("strict test configuration rejected"));}Ok(config.clone())}
    async fn create(&self,d:&SessionExecutionDescriptor)->Result<ResolvedSessionExecution,AthenaError>{
        self.creates.fetch_add(1,Ordering::SeqCst);if self.fail.load(Ordering::SeqCst){return Err(unavailable("engine not installed"));}
        let guest=self.root.join(&d.owner_session_id);std::fs::create_dir(&guest).unwrap();std::fs::copy(d.source.join("sentinel"),guest.join("sentinel")).unwrap();
        let control=Arc::new(Control{state:Mutex::new(GuestState{descriptor:d.clone(),filesystem:Filesystem::Ready,active:false,unknown:false,snapshots:HashMap::new()}),guest,calls:Mutex::new(Vec::new()),stops:AtomicUsize::new(0),snapshots:AtomicUsize::new(0),fail_stop:AtomicBool::new(false),fail_restore:AtomicBool::new(false),entered:Notify::new()});
        self.controls.lock().unwrap().insert(d.owner_session_id.clone(),control.clone());Ok(self.bound(control))
    }
    async fn reconnect(&self,d:&SessionExecutionDescriptor)->Result<ResolvedSessionExecution,AthenaError>{self.reconnects.fetch_add(1,Ordering::SeqCst);Ok(self.bound(self.control(&d.owner_session_id)))}
}
static FORBIDDEN_HOST_CALLS: AtomicUsize = AtomicUsize::new(0);
fn forbidden_host<T>(message: &str) -> T {
    FORBIDDEN_HOST_CALLS.fetch_add(1, Ordering::SeqCst);
    panic!("{message}")
}
struct ForbiddenHost;
#[async_trait]
impl ToolsetProvider for ForbiddenHost {
    fn tools_for_strategy(&self,_:EditStrategy)->Vec<Arc<dyn Tool>>{forbidden_host("host toolset exposure")}
    async fn snapshot_workspace(&self,_:&Path,_:&str)->Result<String,AthenaError>{forbidden_host("host snapshot")}
    async fn restore_snapshot(&self,_:&Path,_:&str)->Result<(),AthenaError>{forbidden_host("host restore")}
    async fn generate_repo_map(&self,_:&Path)->Result<String,AthenaError>{forbidden_host("host repo-map")}
}
#[async_trait]
impl LifecycleHookBridge for ForbiddenHost {
    async fn on_session_start(&self,_:&HookInputCommon)->Result<Vec<String>,AthenaError>{forbidden_host("host startup")}
    async fn on_pre_tool_use(&self,_:&HookInputCommon,_:&str,_:&str,_:&Value,_:usize)->Result<PreToolHookOutcome,AthenaError>{forbidden_host("host prehook")}
    async fn on_post_tool_use(&self,_:&HookInputCommon,_:&str,_:&str,_:&Value,_:usize,_:Option<&str>)->Result<(),AthenaError>{forbidden_host("host posthook")}
    async fn on_stop(&self,_:&HookInputCommon,_:usize,_:&str,_:bool,_:bool)->Result<StopHookOutcome,AthenaError>{forbidden_host("host stophook")}
    async fn on_pre_invocation(&self,_:&HookInputCommon,_:Value,_:usize)->Result<Vec<String>,AthenaError>{forbidden_host("host invocationhook")}
}
#[async_trait]
impl CustomizationProvider for ForbiddenHost {
    async fn load_customizations(&self,_:&Path)->Result<CustomizationBundle,AthenaError>{forbidden_host("host customization/MCP setup")}
    fn skill_tools(&self,_:&CustomizationBundle)->Vec<Arc<dyn Tool>>{forbidden_host("host skills")}
}
#[async_trait]
impl MemoryEngine for ForbiddenHost {
    async fn remember(&self,_:athena_contract::MemoryEntry)->Result<String,AthenaError>{forbidden_host("host memory remember")}
    async fn recall(&self,_:&athena_contract::MemoryQuery)->Result<Vec<athena_contract::MemoryEntry>,AthenaError>{forbidden_host("host memory recall")}
    async fn forget(&self,_:&str)->Result<bool,AthenaError>{forbidden_host("host memory forget")}
    async fn render_prompt_digest(&self,_:&Path,_:usize)->Result<String,AthenaError>{forbidden_host("host memory digest")}
    fn memory_tools(&self)->Vec<Arc<dyn Tool>>{forbidden_host("host memory tools")}
    async fn import_markdown(&self,_:&Path)->Result<(),AthenaError>{forbidden_host("host memory import")}
    async fn curate_from_turns(&self,_:Option<&Path>,_:&str,_:&[ConversationTurn])->Result<Vec<String>,AthenaError>{forbidden_host("host memory curation")}
}
fn kernel(db:&Path,provider:Arc<Script>,factory:Arc<Factory>)->AthenaKernel { AthenaKernel::open(db,provider,Arc::new(Context),Arc::new(ForbiddenHost),Arc::new(ForbiddenHost),Arc::new(ForbiddenHost)).unwrap().with_memory(Arc::new(ForbiddenHost)).with_execution_factory(factory) }
fn isolated(kernel:AthenaKernel)->AthenaKernel {kernel.with_execution_backend(ExecutionBackendRequest::Isolated{backend_id:"docker".into(),config:Some(json!({"seed":"selected"}))})}
fn fixture()->(tempfile::TempDir,PathBuf,Arc<Factory>){let dir=tempfile::tempdir().unwrap();let source=dir.path().join("host");std::fs::create_dir(&source).unwrap();std::fs::write(source.join("sentinel"),"host intact").unwrap();let factory=Factory::new(dir.path());(dir,source,factory)}
async fn drain(session:&Arc<dyn HarnessSession>,prompt:&str)->Vec<HarnessEvent>{
    let events:Vec<_>=session.submit_prompt(prompt.into(),TaskPhase::Implement).await.unwrap().map(|r|r.unwrap()).collect().await;
    assert_eq!(FORBIDDEN_HOST_CALLS.load(Ordering::SeqCst),0,"no forbidden callback, including detached worker callbacks");
    let paused=session.current_clarification().await.unwrap().is_some_and(|q|q.continuation_status==Continuation::Waiting);
    let finished=events.iter().any(|e|matches!(e,HarnessEvent::TurnAppended{turn,..} if turn.role==athena_contract::TurnRole::Assistant && turn.blocks.iter().any(|b|matches!(b,athena_contract::ContentBlock::Text{text,..} if text=="done"))));
    assert!(paused||finished,"stream EOF must follow a durable pause or the final scripted assistant turn");events
}
fn assert_requests(provider:&Script){assert_eq!(FORBIDDEN_HOST_CALLS.load(Ordering::SeqCst),0);assert!(provider.batches.lock().unwrap().is_empty(),"all scripted provider steps must complete");for request in provider.requests.lock().unwrap().iter(){assert!(request.research_mode,"isolated always uses function-only transport fence");let names:Vec<_>=request.tools.iter().map(|s|s.name.as_str()).collect();assert_eq!(names,vec!["request_clarification","shell","shell_kill","shell_output"]);assert!(!request.tools.iter().find(|s|s.name=="shell").unwrap().read_only);assert!(request.static_system_blocks.is_empty());}}

#[tokio::test]
async fn isolated_bound_tools_reconnect_transport_fence_and_host_compatibility(){
    let(dir,source,factory)=fixture();let db=dir.path().join("state.db");
    let provider=Script::new(vec![vec![call("edit","shell",json!({"command":"edit"}))],done(),done()]);
    let k=isolated(kernel(&db,provider.clone(),factory.clone()));
    let mut target=ModelTarget::gpt_6_1_sol_default();target.max_context_tokens=1;
    let s=k.create_session(source.clone(),target).await.unwrap();let sid=s.session_id().to_owned();
    assert!(!s.is_research());assert_eq!(s.execution_backend().kind,ExecutionBackendKind::Isolated);
    drain(&s,"edit guest only").await;
    assert_eq!(std::fs::read_to_string(source.join("sentinel")).unwrap(),"host intact");
    assert_eq!(std::fs::read_to_string(factory.control(&sid).guest.join("sentinel")).unwrap(),"guest edited");
    k.resume_session(&sid).await.unwrap();assert_eq!(factory.reconnects.load(Ordering::SeqCst),0,"reuse live binding/OS owner lock");
    drop(s);drop(k);
    let cold=kernel(&db,provider.clone(),factory.clone());let resumed=cold.resume_session(&sid).await.unwrap();
    assert_eq!(factory.reconnects.load(Ordering::SeqCst),1);drain(&resumed,"observe after reconnect").await;assert_requests(&provider);
    let info=inspect_persisted_execution_readonly(&db,&sid).unwrap().unwrap();assert_eq!(info.descriptor.unwrap().owner_session_id,sid);
    let host=AthenaKernel::open(dir.path().join("host.db"),Arc::new(Provider(AtomicUsize::new(0))),Arc::new(Context),Arc::new(Toolset),Arc::new(Hooks),Arc::new(Customizations)).unwrap().with_execution_backend(ExecutionBackendRequest::Host);
    let h=host.create_session(source,ModelTarget::gpt_6_1_sol_default()).await.unwrap();assert_eq!(h.execution_backend().kind,ExecutionBackendKind::Host);assert!(h.execution_recovery().await.is_err());
}

#[tokio::test]
async fn isolated_background_output_and_repeated_kill_need_no_automatic_snapshot(){
    let(dir,source,factory)=fixture();let provider=Script::new(vec![vec![call("bg","shell",json!({"command":"background"}))],vec![call("out","shell_output",json!({}))],vec![call("stop","shell_kill",json!({}))],vec![call("again","shell_kill",json!({}))],done()]);
    let k=isolated(kernel(&dir.path().join("state.db"),provider.clone(),factory.clone()));let s=k.create_session(source,ModelTarget::gpt_6_1_sol_default()).await.unwrap();
    drain(&s,"background then inspect and stop twice").await;let c=factory.control(s.session_id());assert_eq!(*c.calls.lock().unwrap(),["shell","shell_output","shell_kill","shell_kill"]);assert_eq!(c.snapshots.load(Ordering::SeqCst),0);assert_requests(&provider);
}

#[tokio::test]
async fn isolated_forced_host_and_unregistered_tool_calls_cannot_escape_bound_map(){
    let(dir,source,factory)=fixture();let provider=Script::new(vec![vec![call("read","read_file",json!({"path":"sentinel"})),call("write","write_file",json!({"path":"sentinel","content":"forbidden"})),call("diag","diagnostics",json!({})),call("spoof","spoof_host",json!({})),call("child","delegate",json!({}))],done()]);
    let k=isolated(kernel(&dir.path().join("state.db"),provider.clone(),factory.clone()));let mut config=SessionConfig::new(source.clone(),ModelTarget::gpt_6_1_sol_default());config.sandbox_mode=SandboxMode::Bypass;config.extra_tools=vec![Arc::new(ApprovalTool)];let s=k.create_session_with_config(config).await.unwrap();let events=drain(&s,"forced host names stay unavailable").await;
    let results:Vec<_>=events.iter().filter_map(|e|if let HarnessEvent::ToolCompleted{is_error,..}=e{Some(*is_error)}else{None}).collect();assert_eq!(results,vec![true;5]);assert!(factory.control(s.session_id()).calls.lock().unwrap().is_empty());assert_eq!(std::fs::read_to_string(source.join("sentinel")).unwrap(),"host intact");assert_requests(&provider);
}

#[tokio::test]
async fn isolated_selection_unavailable_native_and_storage_guards_precede_callbacks(){
    let(dir,source,factory)=fixture();let provider=Script::new(Vec::new());let k=kernel(&dir.path().join("state.db"),provider.clone(),factory.clone());
    let mut native=ModelTarget::gpt_6_1_sol_default();native.wire_protocol=WireProtocol::CliBridge;assert!(isolated(k.clone()).create_session(source.clone(),native).await.is_err());assert_eq!(factory.creates.load(Ordering::SeqCst),0);
    let inside=source.join("state.db");let bad=isolated(kernel(&inside,provider.clone(),factory.clone()));let before=bad.store.search_sessions("",100).await.unwrap().len();assert!(bad.create_session(source.clone(),ModelTarget::gpt_6_1_sol_default()).await.is_err());assert_eq!(bad.store.search_sessions("",100).await.unwrap().len(),before);assert_eq!(factory.creates.load(Ordering::SeqCst),0);
    factory.fail.store(true,Ordering::SeqCst);assert!(isolated(k.clone()).create_session(source.clone(),ModelTarget::gpt_6_1_sol_default()).await.is_err());assert_eq!(factory.creates.load(Ordering::SeqCst),1);assert!(provider.requests.lock().unwrap().is_empty());
    let no_factory=AthenaKernel::open(dir.path().join("missing.db"),provider,Arc::new(Context),Arc::new(ForbiddenHost),Arc::new(ForbiddenHost),Arc::new(ForbiddenHost)).unwrap();assert!(isolated(no_factory).create_session(source,ModelTarget::gpt_6_1_sol_default()).await.is_err());
}

#[tokio::test]
async fn isolated_resume_explicit_mismatches_and_scoped_host_surfaces_fail_closed(){
    let(dir,source,factory)=fixture();let db=dir.path().join("state.db");let provider=Script::new(Vec::new());let base=kernel(&db,provider.clone(),factory.clone());let k=isolated(base.clone());let s=k.create_session(source.clone(),ModelTarget::gpt_6_1_sol_default()).await.unwrap();let sid=s.session_id();
    assert!(base.clone().with_execution_backend(ExecutionBackendRequest::Host).resume_session(sid).await.is_err());
    assert!(base.clone().with_execution_backend(ExecutionBackendRequest::Isolated{backend_id:"docker".into(),config:Some(json!({"seed":"different"}))}).resume_session(sid).await.is_err());
    let mut scoped=base.clone();scoped.execution_scope=true;scoped.delegation_parent=Some(sid.into());
    assert!(scoped.create_session(source.clone(),ModelTarget::gpt_6_1_sol_default()).await.is_err());assert!(scoped.run_swarm(source.clone(),Vec::new(),1).await.is_err());assert!(scoped.merge_swarm_worktrees(&source,&[],true,false).await.is_err());assert!(scoped.run_eval_suite(Vec::new(),1,1).await.is_err());assert!(scoped.create_swarm_session(source.clone(),ModelTarget::gpt_6_1_sol_default(),true,None,Some(sid)).await.is_err());assert!(s.fork_session("any").await.is_err());
    let mut research=SessionConfig::new(source,ModelTarget::gpt_6_1_sol_default());research.research_mode=true;assert!(k.create_session_with_config(research).await.is_err());
    let mut policy=base.store.session_policy(sid).await.unwrap();policy.execution.as_mut().unwrap().generation=0;let malformed=serde_json::to_string(policy.execution.as_ref().unwrap()).unwrap();let id=sid.to_owned();base.store.clarification_op(Box::new(move|c|{c.execute("UPDATE session_policies SET execution_json=?2 WHERE session_id=?1",rusqlite::params![id,malformed]).unwrap();Ok(Value::Null)})).await.unwrap();
    assert!(base.resume_session(sid).await.is_err());assert!(inspect_persisted_execution_readonly(&db,sid).is_err());assert_eq!(factory.reconnects.load(Ordering::SeqCst),0);
}

#[tokio::test]
async fn isolated_interrupted_restore_is_reportable_retryable_and_process_recovery_separate(){
    let(dir,source,factory)=fixture();let db=dir.path().join("state.db");let provider=Script::new(Vec::new());let k=isolated(kernel(&db,provider.clone(),factory.clone()));let s=k.create_session(source.clone(),ModelTarget::gpt_6_1_sol_default()).await.unwrap();let sid=s.session_id().to_owned();let c=factory.control(&sid);
    s.snapshot_execution("before").await.unwrap();std::fs::write(c.guest.join("sentinel"),"changed").unwrap();c.state.lock().unwrap().unknown=true;c.fail_restore.store(true,Ordering::SeqCst);assert!(s.restore_execution("before").await.is_err());drop(s);drop(k);
    let cold=kernel(&db,provider.clone(),factory.clone());let s=cold.resume_session(&sid).await.unwrap();let report=s.execution_recovery().await.unwrap();assert!(matches!(report.filesystem_recovery,Filesystem::Restoring{..}));assert!(matches!(report.process_recovery[0].recovery,Process::Unknown{..}));
    let failed:Vec<_>=s.submit_prompt("do not dispatch while restoring".into(),TaskPhase::Implement).await.unwrap().collect().await;assert!(failed.iter().any(Result::is_err));assert!(provider.requests.lock().unwrap().is_empty());
    s.stop_execution().await.unwrap();s.stop_execution().await.unwrap();let restored=s.restore_execution("before").await.unwrap();assert_eq!(restored.generation,2);assert!(matches!(restored.filesystem_recovery,Filesystem::Restored{..}));assert!(matches!(restored.process_recovery[0].recovery,Process::Unknown{..}));assert_eq!(s.execution_backend().generation,Some(2));assert_eq!(cold.store.session_policy(&sid).await.unwrap().execution.unwrap().generation,2);assert_eq!(std::fs::read_to_string(c.guest.join("sentinel")).unwrap(),"host intact");assert_eq!(std::fs::read_to_string(source.join("sentinel")).unwrap(),"host intact");
}

#[tokio::test]
async fn isolated_restore_invalidates_pending_clarification_and_stale_generation_cas(){
    let(dir,source,factory)=fixture();let provider=Script::new(vec![vec![ask(),call("edit","shell",json!({"command":"edit"}))]]);let k=isolated(kernel(&dir.path().join("state.db"),provider,factory.clone()));let s=k.create_session(source,ModelTarget::gpt_6_1_sol_default()).await.unwrap();s.snapshot_execution("original").await.unwrap();drain(&s,"ask before edit").await;let q=s.current_clarification().await.unwrap().unwrap();let old=k.store.session_policy(s.session_id()).await.unwrap().execution.unwrap();s.restore_execution("original").await.unwrap();let answer=s.answer_clarification(&q.question_id,ClarificationAnswer::Choice{choice_id:"yes".into()}).await.unwrap();assert_eq!(answer.disposition,ClarificationDisposition::Stale);assert!(s.continue_clarification(&q.question_id).await.is_err());assert!(persist_state(&k.store,&old,&old).await.is_err());assert!(factory.control(s.session_id()).calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn isolated_cancellation_stop_failure_still_releases_running_clarification(){
    let(dir,source,factory)=fixture();let provider=Script::new(vec![vec![ask(),call("blocked","shell",json!({"command":"block"}))]]);let k=isolated(kernel(&dir.path().join("state.db"),provider,factory.clone()));let s=k.create_session(source,ModelTarget::gpt_6_1_sol_default()).await.unwrap();drain(&s,"ask before blocking guest").await;let q=s.current_clarification().await.unwrap().unwrap();s.answer_clarification(&q.question_id,ClarificationAnswer::Choice{choice_id:"yes".into()}).await.unwrap();let c=factory.control(s.session_id());c.fail_stop.store(true,Ordering::SeqCst);let events=s.continue_clarification(&q.question_id).await.unwrap();let drain=tokio::spawn(events.collect::<Vec<_>>());tokio::time::timeout(Duration::from_secs(10),c.entered.notified()).await.unwrap();assert!(s.cancel().await.is_err());let result=tokio::time::timeout(Duration::from_secs(10),drain).await.unwrap().unwrap();assert!(result.iter().any(Result::is_err));let q=s.current_clarification().await.unwrap().unwrap();assert_eq!(q.continuation_status,Continuation::NeedsReconciliation);assert_ne!(q.continuation_status,Continuation::Running);assert!(s.continue_clarification(&q.question_id).await.is_err());assert_eq!(c.calls.lock().unwrap().len(),1);
}
