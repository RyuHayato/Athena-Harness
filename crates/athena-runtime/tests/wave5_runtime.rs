//! Wave-5 runtime integration suite: fork/undo/checkpoint recovery, swarm
//! worktree merging, protected-file deletion detection, and trajectory
//! analytics/redaction — exercised through the public kernel API only.
use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalRequest, AthenaError, CompactionResult, ContentBlock, ContextEngine,
    ConversationTurn, CustomizationBundle, CustomizationProvider, DeltaStream, EditStrategy,
    HarnessEvent, HarnessKernel, HarnessSession, HookInputCommon, LifecycleHookBridge,
    McpServerSpec, ModelInvocationRequest, ModelTarget, PreToolHookOutcome, ProviderAdapter,
    SandboxMode, SessionConfig, StopHookOutcome, StreamDelta, TaskPhase, Tool,
    ToolExecutionContext, ToolOutput, ToolSchema, ToolsetProvider, TrajectoryFormat,
    WireProtocol,
};
use athena_runtime::AthenaKernel;
use futures::{stream, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::{mpsc, Mutex as AsyncMutex};

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ScriptedProvider {
    scripts: Mutex<VecDeque<Vec<StreamDelta>>>,
    requests: Mutex<Vec<ModelInvocationRequest>>,
}

impl ScriptedProvider {
    fn scripted(scripts: Vec<Vec<StreamDelta>>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts.into()),
            ..Default::default()
        })
    }
}

#[async_trait]
impl ProviderAdapter for ScriptedProvider {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::OpenaiResponses
    }

    async fn stream(&self, request: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        self.requests.lock().unwrap().push(request);
        let script = self.scripts.lock().unwrap().pop_front().unwrap_or_default();
        Ok(Box::pin(stream::iter(script.into_iter().map(Ok))))
    }

    async fn compact(&self, _: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        Err(AthenaError::Protocol("unexpected compaction".into()))
    }
}

/// Provider that parks its stream on a channel after the first delta so a
/// test can keep the session submit lock open indefinitely.
struct GatedProvider {
    gate: Arc<AsyncMutex<mpsc::Receiver<()>>>,
}

#[async_trait]
impl ProviderAdapter for GatedProvider {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::OpenaiResponses
    }

    async fn stream(&self, _: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        let gate = self.gate.clone();
        let deltas = stream::once(async {
            Ok::<_, AthenaError>(StreamDelta::TextDelta {
                delta: "working".into(),
            })
        })
        .chain(stream::once(async move {
            gate.lock().await.recv().await;
            Ok(StreamDelta::TextDelta {
                delta: "done".into(),
            })
        }));
        Ok(Box::pin(deltas))
    }

    async fn compact(&self, _: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        Err(AthenaError::Protocol("unexpected compaction".into()))
    }
}

struct TestContext;

impl ContextEngine for TestContext {
    fn select_gear(&self, base: &ModelTarget, _: TaskPhase, _: f32, _: u32) -> ModelTarget {
        base.clone()
    }

    fn assemble_request(
        &self,
        session_id: &str,
        target: &ModelTarget,
        system: &str,
        repo: &str,
        tools: Vec<ToolSchema>,
        turns: Vec<ConversationTurn>,
        previous_response_id: Option<String>,
    ) -> ModelInvocationRequest {
        ModelInvocationRequest {
            research_mode: false,
            session_id: session_id.into(),
            target: target.clone(),
            static_system_blocks: vec![ContentBlock::Text {
                text: format!("{system}\n{repo}"),
                cache_control: None,
            }],
            tools,
            turns,
            previous_response_id,
            store: false,
        }
    }

    fn model_context_tools(&self) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }
}

enum Behavior {
    Write(PathBuf, String),
    Delete(PathBuf),
}

struct ScriptTool {
    name: &'static str,
    read_only: bool,
    behavior: Behavior,
}

#[async_trait]
impl Tool for ScriptTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: self.name.into(),
            description: "scripted test tool".into(),
            input_schema: json!({"type":"object"}),
            defer_loading: false,
            read_only: self.read_only,
        }
    }

    async fn execute(
        &self,
        _: Value,
        _: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        match &self.behavior {
            Behavior::Write(path, contents) => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(path, contents)?;
            }
            Behavior::Delete(path) => {
                std::fs::remove_file(path)?;
            }
        }
        Ok(ToolOutput {
            output: format!("{} ok", self.name),
            is_error: false,
            metadata: Default::default(),
        })
    }
}

#[derive(Default)]
struct RecordingToolset {
    tools: Vec<Arc<dyn Tool>>,
    snapshots: AtomicUsize,
    restored: Mutex<Vec<String>>,
}

#[async_trait]
impl ToolsetProvider for RecordingToolset {
    fn tools_for_strategy(&self, _: EditStrategy) -> Vec<Arc<dyn Tool>> {
        self.tools.clone()
    }

    async fn snapshot_workspace(&self, _: &Path, _: &str) -> Result<String, AthenaError> {
        Ok(format!(
            "snapshot-{}",
            self.snapshots.fetch_add(1, Ordering::SeqCst)
        ))
    }

    async fn restore_snapshot(&self, _: &Path, sha: &str) -> Result<(), AthenaError> {
        self.restored.lock().unwrap().push(sha.to_owned());
        Ok(())
    }

    async fn generate_repo_map(&self, _: &Path) -> Result<String, AthenaError> {
        Ok("test repo map".into())
    }
}

struct TestHooks;

#[async_trait]
impl LifecycleHookBridge for TestHooks {
    async fn on_session_start(&self, _: &HookInputCommon) -> Result<Vec<String>, AthenaError> {
        Ok(Vec::new())
    }

    async fn on_pre_tool_use(
        &self,
        _: &HookInputCommon,
        _: &str,
        _: &str,
        _: &Value,
        _: usize,
    ) -> Result<PreToolHookOutcome, AthenaError> {
        Ok(PreToolHookOutcome {
            decision: "allow".into(),
            reason: None,
            overwrite: None,
        })
    }

    async fn on_post_tool_use(
        &self,
        _: &HookInputCommon,
        _: &str,
        _: &str,
        _: &Value,
        _: usize,
        _: Option<&str>,
    ) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn on_stop(
        &self,
        _: &HookInputCommon,
        _: usize,
        _: &str,
        _: bool,
        _: bool,
    ) -> Result<StopHookOutcome, AthenaError> {
        Ok(StopHookOutcome {
            decision: "stop".into(),
            reason: None,
        })
    }
}

struct TestCustomizations;

#[async_trait]
impl CustomizationProvider for TestCustomizations {
    async fn load_customizations(&self, _: &Path) -> Result<CustomizationBundle, AthenaError> {
        Ok(CustomizationBundle::default())
    }

    fn skill_tools(&self, _: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }
}

/// Customization bundle carrying one MCP server so `discover_mcp_tools` only
/// fires when the session policy was resumed as `SandboxMode::Bypass`.
#[derive(Default)]
struct McpProbeCustomizations {
    discovered: AtomicBool,
}

#[async_trait]
impl CustomizationProvider for McpProbeCustomizations {
    async fn load_customizations(&self, _: &Path) -> Result<CustomizationBundle, AthenaError> {
        let mut bundle = CustomizationBundle::default();
        bundle.mcp_servers.insert(
            "probe".into(),
            McpServerSpec::Stdio {
                command: "athena-test-noop".into(),
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );
        Ok(bundle)
    }

    async fn discover_mcp_tools(
        &self,
        _: &CustomizationBundle,
        _: &Path,
    ) -> Result<Vec<Arc<dyn Tool>>, AthenaError> {
        self.discovered.store(true, Ordering::SeqCst);
        Ok(Vec::new())
    }

    fn skill_tools(&self, _: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }
}

fn kernel(
    root: &Path,
    provider: Arc<dyn ProviderAdapter>,
    toolset: Arc<RecordingToolset>,
    customizations: Arc<dyn CustomizationProvider>,
) -> AthenaKernel {
    AthenaKernel::open(
        root.join("events.sqlite"),
        provider,
        Arc::new(TestContext),
        toolset,
        Arc::new(TestHooks),
        customizations,
    )
    .unwrap()
}

fn call(id: &str, name: &str, args: Value) -> StreamDelta {
    StreamDelta::ToolCall {
        id: id.into(),
        name: name.into(),
        args,
    }
}

fn done() -> Vec<StreamDelta> {
    vec![StreamDelta::TextDelta {
        delta: "done".into(),
    }]
}

async fn drive<F>(
    session: &Arc<dyn HarnessSession>,
    prompt: &str,
    phase: TaskPhase,
    mut on_approval: F,
) -> Vec<HarnessEvent>
where
    F: FnMut(&ApprovalRequest) -> ApprovalDecision,
{
    let mut events = session
        .submit_prompt(prompt.to_string(), phase)
        .await
        .unwrap();
    let mut collected = Vec::new();
    while let Some(item) = events.next().await {
        let event = item.unwrap();
        if let HarnessEvent::ApprovalQueued { request, .. } = &event {
            session
                .resolve_approval(&request.id, on_approval(request))
                .await
                .unwrap();
        }
        collected.push(event);
    }
    collected
}

async fn drive_ok(
    session: &Arc<dyn HarnessSession>,
    prompt: &str,
    phase: TaskPhase,
) -> Vec<HarnessEvent> {
    drive(session, prompt, phase, |_| ApprovalDecision::AllowOnce).await
}

fn allow_all(_: &ApprovalRequest) -> ApprovalDecision {
    ApprovalDecision::AllowOnce
}

// Prompt 21: registered fixture tools survive a fresh-process kernel reopen.
// The app suite additionally exercises these boundaries with AthenaToolset.
struct ClarificationFixtureTool { root:PathBuf, write:bool }
#[async_trait]
impl Tool for ClarificationFixtureTool {
    fn schema(&self)->ToolSchema{ToolSchema{name:if self.write{"write_file"}else{"read_file"}.into(),description:"registered clarification fixture".into(),input_schema:json!({"type":"object"}),read_only:!self.write,defer_loading:false}}
    async fn execute(&self,args:Value,ctx:&ToolExecutionContext)->Result<ToolOutput,AthenaError>{
        let stage=args["stage"].as_str().unwrap_or("suffix");
        if self.write {
            let decision=ctx.approval_gate.request_approval(ApprovalRequest{id:uuid::Uuid::new_v4().to_string(),session_id:ctx.session_id.clone(),tool_name:"write_file".into(),summary:"dependent write".into(),command_or_path:"result.txt".into(),prefix_rule_candidate:None,created_at:chrono::Utc::now()}).await?;
            if matches!(decision,ApprovalDecision::Deny{..}) {return Ok(ToolOutput{output:"write denied".into(),is_error:true,metadata:Default::default()});}
            append_fixture(&self.root.join("effects.log"),"write");
            std::fs::write(ctx.cwd.join("result.txt"),"answered")?;
        } else {append_fixture(&self.root.join("reads.log"),stage);}
        Ok(ToolOutput{output:std::fs::read_to_string(ctx.cwd.join("result.txt")).unwrap_or_else(|_|"before".into()),is_error:false,metadata:Default::default()})
    }
}
fn append_fixture(path:&Path,text:&str){use std::io::Write;let mut f=std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();writeln!(f,"{text}").unwrap();}
fn fixture_lines(path:&Path)->Vec<String>{std::fs::read_to_string(path).unwrap_or_default().lines().map(str::to_owned).collect()}
struct ClarificationFixtureHooks(PathBuf);
#[async_trait]
impl LifecycleHookBridge for ClarificationFixtureHooks {
    async fn on_session_start(&self,_:&HookInputCommon)->Result<Vec<String>,AthenaError>{append_fixture(&self.0.join("start.log"),"start");Ok(vec![])}
    async fn on_pre_tool_use(&self,_:&HookInputCommon,id:&str,name:&str,_:&Value,_:usize)->Result<PreToolHookOutcome,AthenaError>{append_fixture(&self.0.join("pre.log"),&format!("{id}:{name}"));Ok(PreToolHookOutcome{decision:"allow".into(),reason:None,overwrite:None})}
    async fn on_post_tool_use(&self,_:&HookInputCommon,id:&str,_:&str,_:&Value,_:usize,_:Option<&str>)->Result<(),AthenaError>{append_fixture(&self.0.join("post.log"),id);Ok(())}
    async fn on_stop(&self,_:&HookInputCommon,_:usize,_:&str,_:bool,_:bool)->Result<StopHookOutcome,AthenaError>{Ok(StopHookOutcome{decision:"stop".into(),reason:None})}
}
fn clarification_kernel(root:&Path,scripts:Vec<Vec<StreamDelta>>)->(AthenaKernel,Arc<ScriptedProvider>,Arc<RecordingToolset>){
    let provider=ScriptedProvider::scripted(scripts);
    let tools=Arc::new(RecordingToolset{tools:vec![Arc::new(ClarificationFixtureTool{root:root.into(),write:false}),Arc::new(ClarificationFixtureTool{root:root.into(),write:true})],..Default::default()});
    let k=AthenaKernel::open(root.join("events.sqlite"),provider.clone(),Arc::new(TestContext),tools.clone(),Arc::new(ClarificationFixtureHooks(root.into())),Arc::new(TestCustomizations)).unwrap();(k,provider,tools)
}
fn clarification_batch()->Vec<StreamDelta>{vec![call("prefix","read_file",json!({"stage":"prefix"})),call("question","request_clarification",json!({"prompt":"Choose output","choices":[{"id":"yes","label":"Write it"}],"allow_free_text":false,"blocked_operation":"write result.txt"})),call("suffix","write_file",json!({})),call("after","read_file",json!({"stage":"after"}))]}
async fn paused_clarification(root:&Path,policy:athena_contract::ApprovalPolicy,max_steps:usize)->(AthenaKernel,Arc<dyn HarnessSession>,Arc<RecordingToolset>){
    std::fs::create_dir_all(root.join("work")).unwrap();let(k,_,tools)=clarification_kernel(root,vec![clarification_batch()]);
    let mut config=SessionConfig::new(root.join("work"),ModelTarget::gpt_6_1_sol_default());config.verification_enabled=false;config.approval_policy=policy;config.max_steps=Some(max_steps);
    let s=k.create_session_with_config(config).await.unwrap();let events=drive_ok(&s,"clarify before writing",TaskPhase::Implement).await;
    assert!(events.iter().any(|e|matches!(e,HarnessEvent::Notice{message,..}if athena_contract::ClarificationNotice::from_notice(message).is_some())));
    assert!(!events.iter().any(|e|matches!(e,HarnessEvent::ApprovalQueued{..}|HarnessEvent::CheckpointCreated{..})));
    assert_eq!(tools.snapshots.load(Ordering::SeqCst),0);
    assert_eq!(fixture_lines(&root.join("pre.log")),vec!["prefix:read_file"]);
    assert_eq!(fixture_lines(&root.join("start.log")).len(),1);
    (k,s,tools)
}
async fn drain_clarification(s:&Arc<dyn HarnessSession>,id:&str)->Vec<Result<HarnessEvent,AthenaError>>{let mut stream=s.continue_clarification(id).await.unwrap();let mut out=vec![];while let Some(e)=stream.next().await{out.push(e);}out}
#[tokio::test]
async fn clarification_cold_process_fixture(){
    use athena_contract::{ClarificationAnswer as A,ClarificationContinuationStatus as C,ClarificationDisposition as D};
    let Ok(root)=std::env::var("ATHENA_CLARIFICATION_ROOT")else{return;};let root=PathBuf::from(root);let stage=std::env::var("ATHENA_CLARIFICATION_STAGE").unwrap();
    if stage=="pause" {let(_k,s,_)=paused_clarification(&root,athena_contract::ApprovalPolicy::AutoAllow,2).await;let q=s.current_clarification().await.unwrap().unwrap();assert_eq!(q.blocked_call_ids,vec!["suffix","after"]);std::fs::write(root.join("question.json"),serde_json::to_vec(&q).unwrap()).unwrap();return;}
    let q:athena_contract::ClarificationQuestion=serde_json::from_slice(&std::fs::read(root.join("question.json")).unwrap()).unwrap();
    let(k,provider,tools)=clarification_kernel(&root,vec![done()]);let s=k.resume_session(&q.session_id).await.unwrap();let current=s.current_clarification().await.unwrap().unwrap();
    assert_eq!(current.question_id,q.question_id);assert_eq!(current.raising_turn_id,q.raising_turn_id);assert_eq!(current.call_id,q.call_id);
    assert_eq!(fixture_lines(&root.join("start.log")).len(),1,"cold query cannot replay startup");
    if stage=="answer" {
        assert_eq!(current.continuation_status,C::Waiting);assert_eq!(s.answer_clarification(&q.question_id,A::Choice{choice_id:"yes".into()}).await.unwrap().disposition,D::Accepted);
        assert_eq!(s.answer_clarification(&q.question_id,A::Choice{choice_id:"yes".into()}).await.unwrap().disposition,D::Duplicate);assert_eq!(s.current_clarification().await.unwrap().unwrap().continuation_status,C::Ready);assert_eq!(provider.requests.lock().unwrap().len(),0);assert!(!root.join("work/result.txt").exists());return;
    }
    assert_eq!(current.continuation_status,C::Ready);let out=drain_clarification(&s,&q.question_id).await;assert!(out.iter().all(Result::is_ok),"{out:?}");
    assert_eq!(s.current_clarification().await.unwrap().unwrap().continuation_status,C::Consumed);assert_eq!(fixture_lines(&root.join("effects.log")),vec!["write"]);assert_eq!(fixture_lines(&root.join("reads.log")),vec!["prefix","after"]);assert_eq!(fixture_lines(&root.join("start.log")).len(),1);assert_eq!(tools.snapshots.load(Ordering::SeqCst),1);
    assert_eq!(provider.requests.lock().unwrap().len(),1,"original model step must not replay");
    let events=out.into_iter().map(Result::unwrap).collect::<Vec<_>>();assert_eq!(tool_results(&events,"read_file"),vec![("before".into(),false),("answered".into(),false)]);
    let exported=k.export_trajectory(&q.session_id,TrajectoryFormat::AtroposJsonl).await.unwrap();
    let rollout:Value=serde_json::from_str(exported.lines().next().unwrap()).unwrap();
    let user_turns=rollout["messages"].as_array().unwrap().iter().filter(|message|message["role"]=="user").count();assert_eq!(user_turns,1);
    assert_eq!(s.answer_clarification(&q.question_id,A::Choice{choice_id:"yes".into()}).await.unwrap().disposition,D::Continued);assert!(drain_clarification(&s,&q.question_id).await.iter().all(Result::is_ok));assert_eq!(fixture_lines(&root.join("effects.log")),vec!["write"]);
}
#[test]
fn clarification_pending_answered_and_consumed_survive_three_processes(){
    let dir=tempfile::tempdir().unwrap();
    for stage in ["pause","answer","continue"] {let output=std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","clarification_cold_process_fixture","--nocapture"]).env("ATHENA_CLARIFICATION_ROOT",dir.path()).env("ATHENA_CLARIFICATION_STAGE",stage).output().unwrap();assert!(output.status.success(),"stage {stage}: {} {}",String::from_utf8_lossy(&output.stdout),String::from_utf8_lossy(&output.stderr));}
}
#[tokio::test]
async fn clarification_answer_never_grants_permission_and_retains_original_budget(){
    use athena_contract::{ClarificationAnswer as A,ClarificationContinuationStatus as C};
    let dir=tempfile::tempdir().unwrap();let(_k,s,_)=paused_clarification(dir.path(),athena_contract::ApprovalPolicy::DenyAll,1).await;let q=s.current_clarification().await.unwrap().unwrap();s.answer_clarification(&q.question_id,A::Choice{choice_id:"yes".into()}).await.unwrap();
    let out=drain_clarification(&s,&q.question_id).await;assert!(out.iter().any(|e|matches!(e,Err(AthenaError::Tool{message,..})if message.contains("1-step"))));assert!(!dir.path().join("work/result.txt").exists());assert!(fixture_lines(&dir.path().join("effects.log")).is_empty());
    let events=out.into_iter().filter_map(Result::ok).collect::<Vec<_>>();assert_eq!(tool_results(&events,"write_file"),vec![("write denied".into(),true)]);assert_eq!(s.current_clarification().await.unwrap().unwrap().continuation_status,C::NeedsReconciliation);
}
#[tokio::test]
async fn clarification_immediate_stream_drop_releases_claim_without_suffix_effects(){
    use athena_contract::{ClarificationAnswer as A,ClarificationContinuationStatus as C};
    let dir=tempfile::tempdir().unwrap();let(_k,s,_)=paused_clarification(dir.path(),athena_contract::ApprovalPolicy::AutoAllow,2).await;let q=s.current_clarification().await.unwrap().unwrap();s.answer_clarification(&q.question_id,A::Choice{choice_id:"yes".into()}).await.unwrap();drop(s.continue_clarification(&q.question_id).await.unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(5),async{loop{if s.current_clarification().await.unwrap().unwrap().continuation_status!=C::Running{break;}tokio::task::yield_now().await;}}).await.unwrap();
    assert_eq!(s.current_clarification().await.unwrap().unwrap().continuation_status,C::Ready);assert!(fixture_lines(&dir.path().join("effects.log")).is_empty());
    // A new explicit continuation is allowed after disconnect; it is not automatic.
    let out=drain_clarification(&s,&q.question_id).await;assert!(!out.is_empty());assert_eq!(fixture_lines(&dir.path().join("effects.log")),vec!["write"]);
}

fn tool_results(events: &[HarnessEvent], tool_name: &str) -> Vec<(String, bool)> {
    events
        .iter()
        .filter_map(|event| match event {
            HarnessEvent::TurnAppended { turn, .. } => Some(turn),
            _ => None,
        })
        .flat_map(|turn| &turn.blocks)
        .filter_map(|block| match block {
            ContentBlock::ToolResult {
                tool_name: name,
                content,
                is_error,
                ..
            } if name == tool_name => Some((content.clone(), *is_error)),
            _ => None,
        })
        .collect()
}

fn last_turn_id(events: &[HarnessEvent]) -> String {
    events
        .iter()
        .filter_map(|event| match event {
            HarnessEvent::TurnAppended { turn, .. } => Some(turn.id.clone()),
            _ => None,
        })
        .next_back()
        .expect("at least one turn was appended")
}

// ---------------------------------------------------------------------------
// Git helpers for swarm worktree tests
// ---------------------------------------------------------------------------

async fn git(repo: &Path, args: &[&str]) {
    let output = tokio::process::Command::new("git")
        .current_dir(repo)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .await
        .expect("git is available for swarm tests");
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn make_repo(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    tokio::fs::create_dir_all(&repo).await.unwrap();
    git(&repo, &["init"]).await;
    let seed = (1..=12)
        .map(|n| format!("l{n:02}"))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    tokio::fs::write(repo.join("tracked.txt"), &seed).await.unwrap();
    git(&repo, &["add", "tracked.txt"]).await;
    git(
        &repo,
        &[
            "-c",
            "user.name=Athena wave5",
            "-c",
            "user.email=athena@example.invalid",
            "commit",
            "-m",
            "seed",
        ],
    )
    .await;
    repo
}

async fn make_worktree(repo: &Path, name: &str) -> PathBuf {
    let parent = repo.parent().unwrap().join(".athena-swarm");
    tokio::fs::create_dir_all(&parent).await.unwrap();
    let path = parent.join(name);
    git(
        repo,
        &[
            "worktree",
            "add",
            "-b",
            &format!("athena-swarm/{name}"),
            &path.to_string_lossy(),
            "HEAD",
        ],
    )
    .await;
    path
}

async fn current_branch(repo: &Path) -> String {
    let output = tokio::process::Command::new("git")
        .current_dir(repo)
        .args(["branch", "--show-current"])
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

// ---------------------------------------------------------------------------
// M1 regressions through the public API
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fork_preserves_target_sandbox_and_pre_fork_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let provider = ScriptedProvider::scripted(vec![
        vec![call(
            "w1",
            "write_file",
            json!({"path":"forked.txt","content":"written before fork"}),
        )],
        done(),
        done(),
    ]);
    let toolset = Arc::new(RecordingToolset {
        tools: vec![Arc::new(ScriptTool {
            name: "write_file",
            read_only: false,
            behavior: Behavior::Write(dir.path().join("forked.txt"), "written before fork".into()),
        })],
        ..Default::default()
    });
    let probe = Arc::new(McpProbeCustomizations::default());
    let kernel = kernel(
        dir.path(),
        provider,
        toolset.clone(),
        probe.clone() as Arc<dyn CustomizationProvider>,
    );
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.model_id = "fork-me".into();
    let config = SessionConfig {
        cwd: dir.path().into(),
        target: target.clone(),
        sandbox_mode: SandboxMode::Bypass,
        approval_policy: athena_contract::ApprovalPolicy::AutoAllow,
        verification_enabled: false,
        read_only: false,
        research_mode: false,
        worktree_path: None,
        max_steps: None,
        extra_tools: Vec::new(),
    };
    let session: Arc<dyn HarnessSession> = kernel
        .create_session_with_config(config)
        .await
        .unwrap();
    let events = drive_ok(&session, "write before forking", TaskPhase::Implement).await;
    let fork_id = session.fork_session(&last_turn_id(&events)).await.unwrap();

    let forked = kernel.resume_session(&fork_id).await.unwrap();
    assert_eq!(forked.current_target().model_id, "fork-me");
    // The inherited pre-fork checkpoint lets the fork rewind to it.
    let sha = forked.undo_last_turn().await.unwrap();
    assert_eq!(sha, "snapshot-0");
    assert_eq!(*toolset.restored.lock().unwrap(), vec!["snapshot-0"]);
    // SandboxMode::Bypass survived the fork: the MCP discovery probe fires.
    drive_ok(&forked, "probe sandbox policy", TaskPhase::Plan).await;
    assert!(
        probe.discovered.load(Ordering::SeqCst),
        "forked session must resume with the parent's Bypass sandbox policy"
    );
}

#[tokio::test]
async fn fork_inherits_multiple_checkpoints_for_repeat_undo() {
    let dir = tempfile::tempdir().unwrap();
    let provider = ScriptedProvider::scripted(vec![
        vec![call(
            "w1",
            "write_file",
            json!({"path":"a.txt","content":"first"}),
        )],
        done(),
        vec![call(
            "w2",
            "write_file",
            json!({"path":"b.txt","content":"second"}),
        )],
        done(),
    ]);
    let toolset = Arc::new(RecordingToolset {
        tools: vec![Arc::new(ScriptTool {
            name: "write_file",
            read_only: false,
            behavior: Behavior::Write(dir.path().join("w.txt"), "x".into()),
        })],
        ..Default::default()
    });
    let kernel = kernel(
        dir.path(),
        provider,
        toolset.clone(),
        Arc::new(TestCustomizations),
    );
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&session, "first write", TaskPhase::Implement).await;
    let events = drive_ok(&session, "second write", TaskPhase::Implement).await;
    let fork_id = session.fork_session(&last_turn_id(&events)).await.unwrap();
    let forked = kernel.resume_session(&fork_id).await.unwrap();
    assert_eq!(forked.undo_last_turn().await.unwrap(), "snapshot-1");
    assert_eq!(forked.undo_last_turn().await.unwrap(), "snapshot-0");
    assert_eq!(
        *toolset.restored.lock().unwrap(),
        vec!["snapshot-1", "snapshot-0"]
    );
}

#[tokio::test]
async fn fork_rejects_unknown_turn_without_creating_a_branch() {
    let dir = tempfile::tempdir().unwrap();
    let kernel = kernel(
        dir.path(),
        ScriptedProvider::scripted(vec![done()]),
        Arc::new(RecordingToolset::default()),
        Arc::new(TestCustomizations),
    );
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&session, "seed turn", TaskPhase::Plan).await;
    let error = session
        .fork_session("missing-turn")
        .await
        .expect_err("unknown fork point must fail");
    assert!(error.to_string().contains("turn missing-turn not found"));
    let sessions = kernel.search_sessions("").await.unwrap();
    assert_eq!(sessions.len(), 1, "no partial branch may survive");
}

#[tokio::test]
async fn undo_last_turn_is_rejected_while_a_prompt_turn_is_active() {
    let dir = tempfile::tempdir().unwrap();
    let (gate_tx, gate_rx) = mpsc::channel(1);
    let kernel = kernel(
        dir.path(),
        Arc::new(GatedProvider {
            gate: Arc::new(AsyncMutex::new(gate_rx)),
        }),
        Arc::new(RecordingToolset::default()),
        Arc::new(TestCustomizations),
    );
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    let mut events = session
        .submit_prompt("gated prompt".into(), TaskPhase::Plan)
        .await
        .unwrap();
    // SessionStarted is emitted after the submit lock is taken, so seeing it
    // proves the drive currently owns the lock.
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), events.next())
            .await
            .expect("gated stream stays alive")
            .unwrap()
            .unwrap();
        if matches!(event, HarnessEvent::SessionStarted { .. }) {
            break;
        }
    }
    let error = session
        .undo_last_turn()
        .await
        .expect_err("undo must refuse while a prompt turn is active");
    assert!(
        error.to_string().contains("cannot undo while a prompt turn is active"),
        "unexpected error: {error}"
    );
    gate_tx.send(()).await.unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        async {
            while events.next().await.is_some() {}
        },
    )
    .await
    .expect("gated drive finishes after release");
    let sha = session.undo_last_turn().await.unwrap();
    assert!(sha.is_empty(), "no checkpoint exists for the gated turn");
}

#[tokio::test]
async fn switch_model_waits_for_the_active_prompt_to_settle() {
    let dir = tempfile::tempdir().unwrap();
    let (gate_tx, gate_rx) = mpsc::channel(1);
    let kernel = kernel(
        dir.path(),
        Arc::new(GatedProvider {
            gate: Arc::new(AsyncMutex::new(gate_rx)),
        }),
        Arc::new(RecordingToolset::default()),
        Arc::new(TestCustomizations),
    );
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    let mut events = session
        .submit_prompt("switch while running".into(), TaskPhase::Plan)
        .await
        .unwrap();
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), events.next())
            .await
            .expect("gated stream stays alive")
            .unwrap()
            .unwrap();
        if matches!(event, HarnessEvent::SessionStarted { .. }) {
            break;
        }
    }
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.model_id = "switched-model".into();
    let mut switch_task = {
        let session = session.clone();
        let target = target.clone();
        tokio::spawn(async move { session.switch_model(target).await })
    };
    tokio::time::timeout(std::time::Duration::from_millis(150), &mut switch_task)
        .await
        .expect_err("switch_model must stay pending while a prompt turn is active");
    gate_tx.send(()).await.unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        async {
            while events.next().await.is_some() {}
        },
    )
    .await
    .expect("gated drive finishes after release");
    tokio::time::timeout(std::time::Duration::from_secs(5), switch_task)
        .await
        .expect("switch_model completes after the prompt settles")
        .unwrap()
        .unwrap();
    assert_eq!(session.current_target().model_id, "switched-model");
}

#[tokio::test]
async fn verifier_flags_deleted_protected_test_files() {
    let dir = tempfile::tempdir().unwrap();
    let protected = dir.path().join("tests/regression_test.rs");
    std::fs::create_dir_all(protected.parent().unwrap()).unwrap();
    std::fs::write(&protected, "assert!(true);").unwrap();
    let provider = ScriptedProvider::scripted(vec![
        vec![call(
            "del",
            "delete_test",
            json!({"path": protected.to_string_lossy()}),
        )],
        done(),
        vec![call(
            "repair",
            "restore_test",
            json!({"path": protected.to_string_lossy()}),
        )],
        done(),
    ]);
    let toolset = Arc::new(RecordingToolset {
        tools: vec![
            Arc::new(ScriptTool {
                name: "delete_test",
                read_only: false,
                behavior: Behavior::Delete(protected.clone()),
            }),
            Arc::new(ScriptTool {
                name: "restore_test",
                read_only: false,
                behavior: Behavior::Write(protected.clone(), "assert!(true);".into()),
            }),
        ],
        ..Default::default()
    });
    let kernel = kernel(
        dir.path(),
        provider,
        toolset,
        Arc::new(TestCustomizations),
    );
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    let events = drive(
        &session,
        "delete then restore a protected test",
        TaskPhase::Implement,
        |_| ApprovalDecision::Deny { feedback: None },
    )
    .await;
    let failed = events
        .iter()
        .filter_map(|event| match event {
            HarnessEvent::VerificationFailed {
                tampered_files, ..
            } => Some(tampered_files.clone()),
            _ => None,
        })
        .find(|files| files.contains(&"tests/regression_test.rs".to_owned()))
        .expect("deleted protected file must fail verification");
    assert_eq!(failed, vec!["tests/regression_test.rs".to_owned()]);
    assert_eq!(std::fs::read_to_string(&protected).unwrap(), "assert!(true);");
}

#[tokio::test]
async fn fts_search_survives_punctuation_and_reserved_words() {
    let dir = tempfile::tempdir().unwrap();
    let kernel = kernel(
        dir.path(),
        ScriptedProvider::scripted(vec![done()]),
        Arc::new(RecordingToolset::default()),
        Arc::new(TestCustomizations),
    );
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&session, "the needle is hidden here", TaskPhase::Plan).await;
    for query in [
        "",
        "???",
        "\"\"",
        "\"",
        "AND",
        "OR NOT NEAR",
        "a AND b",
        "_",
        "title:",
        "^word OR (grouped) -negate",
        "%%//\\\\",
    ] {
        kernel
            .search_sessions(query)
            .await
            .unwrap_or_else(|error| panic!("query {query:?} returned {error}"));
    }
    let hits = kernel.search_sessions("needle").await.unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].session_id, session.session_id());
}

// ---------------------------------------------------------------------------
// M2: swarm worktree merge
// ---------------------------------------------------------------------------

async fn write_worktree_changes(path: &Path, top_note: &str, nested_note: Option<&str>) {
    let tracked = path.join("tracked.txt");
    let contents = tokio::fs::read_to_string(&tracked).await.unwrap();
    let edited = contents.replacen("l01", "l01-merged", 1);
    tokio::fs::write(&tracked, edited).await.unwrap();
    tokio::fs::write(path.join("alpha_top.txt"), top_note).await.unwrap();
    if let Some(note) = nested_note {
        tokio::fs::create_dir_all(path.join("notes")).await.unwrap();
        tokio::fs::write(path.join("notes/deep.md"), note).await.unwrap();
    }
}

async fn commit_worker(repo: &Path) {
    git(repo, &["add", "-A"]).await;
    git(
        repo,
        &[
            "-c",
            "user.name=Athena test",
            "-c",
            "user.email=athena@example.invalid",
            "commit",
            "-m",
            "worker changes",
        ],
    )
    .await;
}

#[tokio::test]
async fn swarm_merge_preserves_committed_only_and_mixed_changes_before_cleanup() {
    for mixed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let repo = make_repo(dir.path()).await;
        let wt = make_worktree(&repo, "committed").await;
        write_worktree_changes(&wt, "committed note", None).await;
        commit_worker(&wt).await;
        let head = tokio::process::Command::new("git")
            .current_dir(&wt)
            .args(["rev-parse", "HEAD"])
            .output()
            .await
            .unwrap()
            .stdout;
        if mixed {
            tokio::fs::write(wt.join("alpha_top.txt"), "committed plus unstaged")
                .await
                .unwrap();
            tokio::fs::write(wt.join("staged.txt"), "staged")
                .await
                .unwrap();
            git(&wt, &["add", "staged.txt"]).await;
            tokio::fs::write(wt.join("untracked.txt"), "untracked")
                .await
                .unwrap();
        }
        let kernel = kernel(
            dir.path(),
            Arc::new(ScriptedProvider::default()),
            Arc::new(RecordingToolset::default()),
            Arc::new(TestCustomizations),
        );
        let report = kernel
            .merge_swarm_worktrees(&repo, &[wt.to_string_lossy().into_owned()], false, true)
            .await
            .unwrap();
        assert!(report.applied, "{report:?}");
        assert_eq!(report.removed_worktrees.len(), 1, "{report:?}");
        assert!(std::fs::read_to_string(repo.join("tracked.txt"))
            .unwrap()
            .contains("l01-merged"));
        assert_eq!(
            std::fs::read_to_string(repo.join("alpha_top.txt")).unwrap(),
            if mixed {
                "committed plus unstaged"
            } else {
                "committed note"
            }
        );
        if mixed {
            assert_eq!(
                std::fs::read_to_string(repo.join("staged.txt")).unwrap(),
                "staged"
            );
            assert_eq!(
                std::fs::read_to_string(repo.join("untracked.txt")).unwrap(),
                "untracked"
            );
        }
        let refs = tokio::process::Command::new("git")
            .current_dir(&repo)
            .args([
                "for-each-ref",
                "--format=%(objectname)",
                "refs/athena/swarm-merged/",
            ])
            .output()
            .await
            .unwrap();
        assert!(String::from_utf8(refs.stdout)
            .unwrap()
            .lines()
            .any(|sha| sha == String::from_utf8_lossy(&head).trim()));
    }
}

#[tokio::test]
async fn swarm_merge_dirty_destination_refuses_overlap_and_retains_workers() {
    let dir = tempfile::tempdir().unwrap();
    let repo = make_repo(dir.path()).await;
    let wt = make_worktree(&repo, "dirty").await;
    write_worktree_changes(&wt, "worker note", None).await;
    commit_worker(&wt).await;
    tokio::fs::write(repo.join("tracked.txt"), "main edits")
        .await
        .unwrap();
    git(&repo, &["add", "tracked.txt"]).await;
    let index = std::fs::read(repo.join(".git/index")).unwrap();
    let toolset = Arc::new(RecordingToolset::default());
    let kernel = kernel(
        dir.path(),
        Arc::new(ScriptedProvider::default()),
        toolset.clone(),
        Arc::new(TestCustomizations),
    );
    let report = kernel
        .merge_swarm_worktrees(&repo, &[wt.to_string_lossy().into_owned()], false, true)
        .await
        .unwrap();
    assert!(!report.applied, "{report:?}");
    assert!(report.removed_worktrees.is_empty());
    assert!(wt.exists());
    assert_eq!(toolset.snapshots.load(Ordering::SeqCst), 0);
    assert_eq!(std::fs::read(repo.join(".git/index")).unwrap(), index);
    assert_eq!(
        std::fs::read_to_string(repo.join("tracked.txt")).unwrap(),
        "main edits"
    );
}

#[tokio::test]
async fn swarm_merge_cleanup_refuses_ignored_and_intermediate_staged_contents() {
    for ignored in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let repo = make_repo(dir.path()).await;
        let wt = make_worktree(&repo, "retain").await;
        write_worktree_changes(&wt, "note", None).await;
        if ignored {
            tokio::fs::write(wt.join(".gitignore"), "secret.txt\n")
                .await
                .unwrap();
            tokio::fs::write(wt.join("secret.txt"), "must retain")
                .await
                .unwrap();
        } else {
            git(&wt, &["add", "tracked.txt"]).await;
            tokio::fs::write(wt.join("tracked.txt"), "newer unstaged content\n")
                .await
                .unwrap();
        }
        let kernel = kernel(
            dir.path(),
            Arc::new(ScriptedProvider::default()),
            Arc::new(RecordingToolset::default()),
            Arc::new(TestCustomizations),
        );
        let report = kernel
            .merge_swarm_worktrees(&repo, &[wt.to_string_lossy().into_owned()], false, true)
            .await
            .unwrap();
        assert!(report.applied, "{report:?}");
        assert!(report.removed_worktrees.is_empty(), "{report:?}");
        assert!(report
            .warnings
            .iter()
            .any(|w| w.contains("cleanup refused")));
        assert!(wt.exists());
        git(
            &repo,
            &["rev-parse", "--verify", "refs/heads/athena-swarm/retain"],
        )
        .await;
    }
}

#[tokio::test]
async fn swarm_merge_disjoint_workers_apply_tracked_and_untracked_changes() {
    let dir = tempfile::tempdir().unwrap();
    let repo = make_repo(dir.path()).await;
    let wt1 = make_worktree(&repo, "alpha-wt").await;
    let wt2 = make_worktree(&repo, "beta-wt").await;
    write_worktree_changes(&wt1, "alpha notes", Some("deep alpha")).await;
    // Disjoint edit on the far end of the file for the second worker.
    let tracked = wt2.join("tracked.txt");
    let contents = tokio::fs::read_to_string(&tracked).await.unwrap();
    tokio::fs::write(&tracked, contents.replacen("l12", "l12-merged", 1))
        .await
        .unwrap();
    tokio::fs::write(wt2.join("beta_top.txt"), "beta notes")
        .await
        .unwrap();

    let toolset = Arc::new(RecordingToolset::default());
    let kernel = kernel(
        dir.path(),
        Arc::new(ScriptedProvider::default()),
        toolset.clone(),
        Arc::new(TestCustomizations),
    );
    let report = kernel
        .merge_swarm_worktrees(
            &repo,
            &[wt1.to_string_lossy().into_owned(), wt2.to_string_lossy().into_owned()],
            false,
            false,
        )
        .await
        .unwrap();
    assert!(report.applied, "disjoint merge must apply: {:?}", report);
    assert!(!report.dry_run);
    assert_eq!(report.conflicts, Vec::new());
    assert_eq!(report.merged_slugs, vec!["alpha-wt", "beta-wt"]);
    assert_eq!(report.checkpoint_sha, "snapshot-0");
    assert_eq!(
        report.touched_files,
        vec![
            "alpha_top.txt".to_owned(),
            "beta_top.txt".to_owned(),
            "notes/deep.md".to_owned(),
            "tracked.txt".to_owned(),
        ]
    );
    let merged = std::fs::read_to_string(repo.join("tracked.txt")).unwrap();
    assert!(merged.contains("l01-merged"));
    assert!(merged.contains("l12-merged"));
    assert_eq!(std::fs::read_to_string(repo.join("alpha_top.txt")).unwrap(), "alpha notes");
    assert_eq!(std::fs::read_to_string(repo.join("beta_top.txt")).unwrap(), "beta notes");
    assert_eq!(std::fs::read_to_string(repo.join("notes/deep.md")).unwrap(), "deep alpha");
    assert_eq!(toolset.snapshots.load(Ordering::SeqCst), 1);
    assert!(toolset.restored.lock().unwrap().is_empty());
}

#[tokio::test]
async fn swarm_merge_overlap_reports_conflicts_and_leaves_workspace_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let repo = make_repo(dir.path()).await;
    let wt1 = make_worktree(&repo, "clash-one").await;
    let wt2 = make_worktree(&repo, "clash-two").await;
    for (wt, note) in [(&wt1, "clash_one_top.txt"), (&wt2, "clash_two_top.txt")] {
        let tracked = wt.join("tracked.txt");
        let contents = tokio::fs::read_to_string(&tracked).await.unwrap();
        tokio::fs::write(&tracked, contents.replacen("l01", "l01-clash", 1))
            .await
            .unwrap();
        tokio::fs::write(wt.join(note), "clash notes").await.unwrap();
    }
    let seed = std::fs::read_to_string(repo.join("tracked.txt")).unwrap();

    let toolset = Arc::new(RecordingToolset::default());
    let kernel = kernel(
        dir.path(),
        Arc::new(ScriptedProvider::default()),
        toolset.clone(),
        Arc::new(TestCustomizations),
    );
    let report = kernel
        .merge_swarm_worktrees(
            &repo,
            &[wt1.to_string_lossy().into_owned(), wt2.to_string_lossy().into_owned()],
            false,
            false,
        )
        .await
        .unwrap();
    assert!(!report.applied);
    assert!(report.checkpoint_sha.is_empty(), "no snapshot may be taken");
    assert_eq!(toolset.snapshots.load(Ordering::SeqCst), 0);
    assert!(report.merged_slugs.is_empty());
    assert!(report.touched_files.is_empty());
    assert_eq!(report.conflicts.len(), 1);
    let conflict = &report.conflicts[0];
    assert_eq!(conflict.file, "tracked.txt");
    assert_eq!(conflict.workers, vec!["clash-one", "clash-two"]);
    assert!(conflict.detail.contains("overlapping line ranges"), "{:?}", conflict);
    // The main workspace is byte-identical and gained no new files.
    assert_eq!(std::fs::read_to_string(repo.join("tracked.txt")).unwrap(), seed);
    assert!(!repo.join("clash_one_top.txt").exists());
    assert!(!repo.join("clash_two_top.txt").exists());
}

#[tokio::test]
async fn swarm_merge_dry_run_reports_plan_without_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let repo = make_repo(dir.path()).await;
    let wt1 = make_worktree(&repo, "dry-alpha").await;
    let wt2 = make_worktree(&repo, "dry-beta").await;
    write_worktree_changes(&wt1, "alpha notes", None).await;
    let tracked = wt2.join("tracked.txt");
    let contents = tokio::fs::read_to_string(&tracked).await.unwrap();
    tokio::fs::write(&tracked, contents.replacen("l12", "l12-merged", 1))
        .await
        .unwrap();
    tokio::fs::write(wt2.join("beta_top.txt"), "beta notes").await.unwrap();
    let seed = std::fs::read_to_string(repo.join("tracked.txt")).unwrap();

    let toolset = Arc::new(RecordingToolset::default());
    let kernel = kernel(
        dir.path(),
        Arc::new(ScriptedProvider::default()),
        toolset.clone(),
        Arc::new(TestCustomizations),
    );
    let report = kernel
        .merge_swarm_worktrees(
            &repo,
            &[
                "athena-swarm/dry-alpha".to_owned(),
                "athena-swarm/dry-beta".to_owned(),
            ],
            true,
            false,
        )
        .await
        .unwrap();
    assert!(!report.applied);
    assert!(report.dry_run);
    assert_eq!(report.merged_slugs, vec!["dry-alpha", "dry-beta"]);
    assert_eq!(report.conflicts, Vec::new());
    assert_eq!(
        report.touched_files,
        vec![
            "alpha_top.txt".to_owned(),
            "beta_top.txt".to_owned(),
            "tracked.txt".to_owned(),
        ]
    );
    assert!(report.checkpoint_sha.is_empty());
    assert_eq!(toolset.snapshots.load(Ordering::SeqCst), 0);
    assert_eq!(std::fs::read_to_string(repo.join("tracked.txt")).unwrap(), seed);
    assert!(!repo.join("alpha_top.txt").exists());
    assert!(!repo.join("beta_top.txt").exists());
}

#[tokio::test]
async fn swarm_merge_cleanup_removes_merged_worktrees_and_branches() {
    let dir = tempfile::tempdir().unwrap();
    let repo = make_repo(dir.path()).await;
    let wt1 = make_worktree(&repo, "clean-one").await;
    let wt2 = make_worktree(&repo, "clean-two").await;
    write_worktree_changes(&wt1, "alpha notes", None).await;
    let tracked = wt2.join("tracked.txt");
    let contents = tokio::fs::read_to_string(&tracked).await.unwrap();
    tokio::fs::write(&tracked, contents.replacen("l12", "l12-merged", 1))
        .await
        .unwrap();
    tokio::fs::write(wt2.join("beta_top.txt"), "beta notes").await.unwrap();

    let kernel = kernel(
        dir.path(),
        Arc::new(ScriptedProvider::default()),
        Arc::new(RecordingToolset::default()),
        Arc::new(TestCustomizations),
    );
    let report = kernel
        .merge_swarm_worktrees(
            &repo,
            &[wt1.to_string_lossy().into_owned(), wt2.to_string_lossy().into_owned()],
            false,
            true,
        )
        .await
        .unwrap();
    assert!(report.applied, "{:?}", report);
    assert!(report.warnings.is_empty(), "{:?}", report.warnings);
    assert_eq!(report.removed_worktrees.len(), 2);
    for (name, path) in [("clean-one", &wt1), ("clean-two", &wt2)] {
        assert!(
            report
                .removed_worktrees
                .iter()
                .any(|p| Path::new(p).file_name().is_some_and(|n| n.to_string_lossy() == name)),
            "{name} missing from removed list: {:?}",
            report.removed_worktrees
        );
        assert!(!path.exists(), "{path:?} should have been removed");
        let verify = tokio::process::Command::new("git")
            .current_dir(&repo)
            .args(["rev-parse", "--verify", &format!("refs/heads/athena-swarm/{name}")])
            .output()
            .await
            .unwrap();
        assert!(
            !verify.status.success(),
            "branch athena-swarm/{name} should be deleted"
        );
    }
    let listing = tokio::process::Command::new("git")
        .current_dir(&repo)
        .args(["worktree", "list", "--porcelain"])
        .output()
        .await
        .unwrap();
    let listing = String::from_utf8_lossy(&listing.stdout);
    assert!(!listing.contains("athena-swarm"), "{listing}");
    assert!(std::fs::read_to_string(repo.join("tracked.txt"))
        .unwrap()
        .contains("l01-merged"));
}

#[tokio::test]
async fn swarm_merge_rejects_unmanaged_worktree_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let repo = make_repo(dir.path()).await;
    let kernel = kernel(
        dir.path(),
        Arc::new(ScriptedProvider::default()),
        Arc::new(RecordingToolset::default()),
        Arc::new(TestCustomizations),
    );
    let seed = std::fs::read_to_string(repo.join("tracked.txt")).unwrap();
    // The main worktree's branch is not a managed swarm branch.
    let main_branch = current_branch(&repo).await;
    let error = kernel
        .merge_swarm_worktrees(&repo, &[main_branch], false, false)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("not a managed athena-swarm worktree"));
    // Unknown inputs are rejected outright.
    let error = kernel
        .merge_swarm_worktrees(&repo, &["./does-not-exist".to_owned()], false, false)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("unknown or unmanaged worktree"));
    // Duplicate inputs are rejected too.
    let wt = make_worktree(&repo, "dup-wt").await;
    let input = wt.to_string_lossy().into_owned();
    let error = kernel
        .merge_swarm_worktrees(&repo, &[input.clone(), input], false, false)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("duplicate worktree input"));
    // Empty input list is rejected.
    let error = kernel
        .merge_swarm_worktrees(&repo, &[], false, false)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("at least one swarm worktree"));
    assert_eq!(std::fs::read_to_string(repo.join("tracked.txt")).unwrap(), seed);
}

// ---------------------------------------------------------------------------
// M3: named checkpoints & rewind-to-checkpoint
// ---------------------------------------------------------------------------

async fn checkpoint_harness(dir: &tempfile::TempDir) -> (AthenaKernel, Arc<RecordingToolset>) {
    let provider = ScriptedProvider::scripted(vec![
        vec![call(
            "w1",
            "write_file",
            json!({"path":"one.txt","content":"first"}),
        )],
        done(),
        vec![call(
            "w2",
            "write_file",
            json!({"path":"two.txt","content":"second"}),
        )],
        done(),
        vec![call("cl", "checkpoint_list", json!({}))],
        done(),
        vec![call(
            "cr",
            "checkpoint_restore",
            json!({"checkpoint":"snapshot-0"}),
        )],
        done(),
        done(),
        vec![call(
            "cr2",
            "checkpoint_restore",
            json!({"checkpoint":"snapshot-1"}),
        )],
        done(),
    ]);
    let toolset = Arc::new(RecordingToolset {
        tools: vec![Arc::new(ScriptTool {
            name: "write_file",
            read_only: false,
            behavior: Behavior::Write(dir.path().join("w.txt"), "x".into()),
        })],
        ..Default::default()
    });
    let kernel = kernel(dir.path(), provider, toolset.clone(), Arc::new(TestCustomizations));
    (kernel, toolset)
}

#[tokio::test]
async fn checkpoint_list_lists_the_active_chain_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let (kernel, _toolset) = checkpoint_harness(&dir).await;
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&session, "first write", TaskPhase::Implement).await;
    drive_ok(&session, "second write", TaskPhase::Implement).await;
    let events = drive_ok(&session, "list checkpoints", TaskPhase::Plan).await;
    let (content, is_error) = tool_results(&events, "checkpoint_list")
        .pop()
        .expect("checkpoint_list result recorded");
    assert!(!is_error, "{content}");
    let records: Vec<Value> = serde_json::from_str(&content).unwrap();
    assert_eq!(records.len(), 2);
    for (index, record) in records.iter().enumerate() {
        assert_eq!(record["index"], index);
        assert!(record["turn_id"].as_str().is_some());
        assert_eq!(
            record["shadow_commit_sha"],
            format!("snapshot-{index}")
        );
        assert!(!record["timestamp"].as_str().unwrap().is_empty());
    }
    assert_eq!(records[0]["turn_preview"], "first write");
    assert_eq!(records[1]["turn_preview"], "second write");
}

#[tokio::test]
async fn checkpoint_restore_rewinds_files_and_the_turn_pointer() {
    let dir = tempfile::tempdir().unwrap();
    let (kernel, toolset) = checkpoint_harness(&dir).await;
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&session, "first write", TaskPhase::Implement).await;
    drive_ok(&session, "second write", TaskPhase::Implement).await;
    drive_ok(&session, "list checkpoints", TaskPhase::Plan).await;
    // Restricted sandbox queues an approval for the restore; grant it.
    let events = drive(
        &session,
        "restore the first checkpoint",
        TaskPhase::Plan,
        allow_all,
    )
    .await;
    let (content, is_error) = tool_results(&events, "checkpoint_restore")
        .pop()
        .expect("checkpoint_restore result recorded");
    assert!(!is_error, "{content}");
    let restored: Value = serde_json::from_str(&content).unwrap();
    assert_eq!(restored["restored_shadow_commit_sha"], "snapshot-0");
    assert!(!restored["restored_turn_id"].as_str().unwrap().is_empty());
    assert_eq!(*toolset.restored.lock().unwrap(), vec!["snapshot-0"]);
    // The next prompt continues from the rewound chain, not the old head.
    drive_ok(&session, "after restore", TaskPhase::Plan).await;
    let markdown = kernel
        .export_trajectory(session.session_id(), TrajectoryFormat::Markdown)
        .await
        .unwrap();
    assert!(markdown.contains("first write"));
    assert!(markdown.contains("after restore"));
    assert!(
        !markdown.contains("second write"),
        "the rewound-away prompt must leave the active chain: {markdown}"
    );
}

#[tokio::test]
async fn checkpoint_restore_denial_leaves_session_state_intact() {
    let dir = tempfile::tempdir().unwrap();
    let (kernel, toolset) = checkpoint_harness(&dir).await;
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&session, "first write", TaskPhase::Implement).await;
    drive_ok(&session, "second write", TaskPhase::Implement).await;
    drive_ok(&session, "list checkpoints", TaskPhase::Plan).await;
    let events = drive(
        &session,
        "restore without approval",
        TaskPhase::Plan,
        |_| ApprovalDecision::Deny {
            feedback: Some("keep the current state".into()),
        },
    )
    .await;
    let (content, is_error) = tool_results(&events, "checkpoint_restore")
        .pop()
        .expect("checkpoint_restore result recorded");
    assert!(is_error);
    assert!(content.contains("checkpoint restore denied"), "{content}");
    assert!(content.contains("keep the current state"));
    assert!(toolset.restored.lock().unwrap().is_empty());
    let markdown = kernel
        .export_trajectory(session.session_id(), TrajectoryFormat::Markdown)
        .await
        .unwrap();
    assert!(
        markdown.contains("second write"),
        "a denied restore must not rewind the chain"
    );
}

// ---------------------------------------------------------------------------
// M4: trajectory analytics & redaction
// ---------------------------------------------------------------------------

#[tokio::test]
async fn markdown_analytics_report_scripted_tool_and_cache_counts() {
    let dir = tempfile::tempdir().unwrap();
    let provider = ScriptedProvider::scripted(vec![
        vec![
            StreamDelta::Usage {
                input_tokens: 200,
                output_tokens: 10,
                cached_input_tokens: 100,
                cost_usd: 0.01,
            },
            call("r1", "read_file", json!({"path":"src.rs"})),
        ],
        done(),
    ]);
    let toolset = Arc::new(RecordingToolset {
        tools: vec![Arc::new(ScriptTool {
            name: "read_file",
            read_only: true,
            behavior: Behavior::Write(dir.path().join("never.txt"), "".into()),
        })],
        ..Default::default()
    });
    let kernel = kernel(
        dir.path(),
        provider,
        toolset,
        Arc::new(TestCustomizations),
    );
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&session, "read only work", TaskPhase::Plan).await;
    let markdown = kernel
        .export_trajectory(session.session_id(), TrajectoryFormat::Markdown)
        .await
        .unwrap();
    assert!(markdown.contains("Tool calls: 1"), "{markdown}");
    assert!(markdown.contains("Failed-then-recovered tool chains: 0"), "{markdown}");
    assert!(markdown.contains("Cache hit percent: 50.0"), "{markdown}");
    assert!(markdown.contains("Checkpoint count: 0"), "{markdown}");
    assert!(markdown.contains("Total tool duration ms: "), "{markdown}");
}

#[tokio::test]
async fn export_trajectory_redacted_redacts_credentials_for_sharing() {
    let dir = tempfile::tempdir().unwrap();
    let secret = "sk-proj-abc123DEFghi_jkl-987 ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ12 AKIAIOSFODNN7EXAMPLE ant-api-1234567890abcdef";
    let provider = ScriptedProvider::scripted(vec![vec![StreamDelta::TextDelta {
        delta: secret.into(),
    }]]);
    let kernel = kernel(
        dir.path(),
        provider,
        Arc::new(RecordingToolset::default()),
        Arc::new(TestCustomizations),
    );
    let session: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&session, "share me", TaskPhase::Plan).await;
    let plain = kernel
        .export_trajectory(session.session_id(), TrajectoryFormat::Markdown)
        .await
        .unwrap();
    assert!(plain.contains("sk-proj-abc123DEFghi_jkl-987"));
    assert!(plain.contains("AKIAIOSFODNN7EXAMPLE"));
    let redacted = kernel
        .export_trajectory_redacted(session.session_id(), TrajectoryFormat::Markdown)
        .await
        .unwrap();
    for token in [
        "sk-proj-abc123DEFghi_jkl-987",
        "ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ12",
        "AKIAIOSFODNN7EXAMPLE",
        "ant-api-1234567890abcdef",
    ] {
        assert!(!redacted.contains(token), "{token} leaked into redacted export");
    }
    assert!(redacted.matches("[REDACTED]").count() >= 4);
    assert!(redacted.contains("# Engineering trajectory audit"));
    for format in [TrajectoryFormat::AtroposJsonl, TrajectoryFormat::OpenhandsJsonl] {
        let exported = HarnessKernel::export_trajectory_redacted(&kernel, session.session_id(), format)
            .await.unwrap();
        assert!(exported.contains("[REDACTED]"));
        for token in secret.split_whitespace() {
            assert!(!exported.contains(token));
        }
        for record in exported.lines() {
            serde_json::from_str::<serde_json::Value>(record).expect("redaction preserves JSONL");
        }
    }
}

// ---------------------------------------------------------------------------
// Tool registration policy
// ---------------------------------------------------------------------------

#[tokio::test]
async fn swarm_merge_and_checkpoint_tools_follow_depth_and_read_only_policy() {
    let dir = tempfile::tempdir().unwrap();
    let provider = ScriptedProvider::scripted(vec![done(), done()]);
    let kernel = kernel(
        dir.path(),
        provider.clone(),
        Arc::new(RecordingToolset::default()),
        Arc::new(TestCustomizations),
    );
    let writable: Arc<dyn HarnessSession> = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    drive_ok(&writable, "probe writable tools", TaskPhase::Plan).await;
    let read_only_config = SessionConfig {
        cwd: dir.path().into(),
        target: ModelTarget::gpt_6_1_sol_default(),
        sandbox_mode: SandboxMode::Restricted,
        approval_policy: athena_contract::ApprovalPolicy::AutoAllow,
        verification_enabled: false,
        read_only: true,
        research_mode: false,
        worktree_path: None,
        max_steps: None,
        extra_tools: Vec::new(),
    };
    let read_only = kernel
        .create_session_with_config(read_only_config)
        .await
        .unwrap();
    drive_ok(&read_only, "probe read-only tools", TaskPhase::Plan).await;
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let names = |request: &ModelInvocationRequest| -> Vec<String> {
        request.tools.iter().map(|tool| tool.name.clone()).collect()
    };
    let writable_tools = names(&requests[0]);
    for expected in ["swarm_merge", "checkpoint_list", "checkpoint_restore"] {
        assert!(
            writable_tools.iter().any(|name| name == expected),
            "writable session missing {expected}: {writable_tools:?}"
        );
    }
    let readonly_tools = names(&requests[1]);
    assert!(
        readonly_tools.iter().any(|name| name == "checkpoint_list"),
        "read-only sessions keep the read-only checkpoint inventory: {readonly_tools:?}"
    );
    for hidden in ["swarm_merge", "checkpoint_restore"] {
        assert!(
            !readonly_tools.iter().any(|name| name == hidden),
            "read-only sessions must not expose {hidden}: {readonly_tools:?}"
        );
    }
}
