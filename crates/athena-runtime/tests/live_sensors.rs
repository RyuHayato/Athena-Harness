use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, ContentBlock, ContextEngine, ConversationTurn,
    CustomizationBundle, CustomizationProvider, DeltaStream, DiagnosticEntry, DiscoveredModel,
    EditStrategy, HarnessEvent, HarnessKernel, HarnessSession, HookInputCommon,
    LifecycleHookBridge, MemoryEngine, MemoryEntry, MemoryQuery, ModelInvocationRequest,
    ModelTarget, PreToolHookOutcome, ProviderAdapter, StopHookOutcome, StreamDelta, TaskPhase,
    Tool, ToolExecutionContext, ToolOutput, ToolSchema, ToolsetProvider, TrajectoryFormat,
    TurnRole, WireProtocol,
};
use athena_runtime::AthenaKernel;
use futures::{stream, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

#[derive(Default)]
struct Provider {
    scripts: Mutex<VecDeque<Vec<StreamDelta>>>,
    requests: Mutex<Vec<ModelInvocationRequest>>,
    discoveries: Mutex<Vec<Option<String>>>,
    discovery_fails: AtomicBool,
}

impl Provider {
    fn scripted(scripts: Vec<Vec<StreamDelta>>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts.into()),
            ..Default::default()
        })
    }
}

#[async_trait]
impl ProviderAdapter for Provider {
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

    async fn discover_models(
        &self,
        base_url: Option<&str>,
    ) -> Result<Vec<DiscoveredModel>, AthenaError> {
        self.discoveries
            .lock()
            .unwrap()
            .push(base_url.map(str::to_owned));
        if self.discovery_fails.load(Ordering::SeqCst) {
            return Err(AthenaError::Protocol("model discovery failed".into()));
        }
        Ok(vec![DiscoveredModel {
            provider_id: "test-provider".into(),
            model_id: "discovered-model".into(),
            wire_protocol: WireProtocol::OpenaiChatCompletions,
            context_window: Some(64_000),
            supports_tools: Some(true),
        }])
    }
}

#[derive(Debug, PartialEq)]
struct Usage {
    session_id: String,
    input: u64,
    cached: u64,
    output: u64,
    cost: f64,
}

#[derive(Default)]
struct Context {
    estimates: Mutex<Vec<(Vec<ConversationTurn>, usize)>>,
    selected_pressures: Mutex<Vec<f32>>,
    usages: Mutex<Vec<Usage>>,
}

impl ContextEngine for Context {
    fn select_gear(&self, base: &ModelTarget, _: TaskPhase, pressure: f32, _: u32) -> ModelTarget {
        self.selected_pressures.lock().unwrap().push(pressure);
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

    fn estimate_token_pressure(&self, turns: &[ConversationTurn], max: usize) -> f32 {
        self.estimates.lock().unwrap().push((turns.to_vec(), max));
        0.73
    }

    fn record_usage(&self, id: &str, input: u64, cached: u64, output: u64, cost: f64) {
        self.usages.lock().unwrap().push(Usage {
            session_id: id.into(),
            input,
            cached,
            output,
            cost,
        });
    }
}

struct RecordingTool {
    name: String,
    read_only: bool,
    executions: Arc<AtomicUsize>,
    write_paths: Vec<PathBuf>,
    metadata: std::collections::BTreeMap<String, Value>,
}

#[async_trait]
impl Tool for RecordingTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: self.name.clone(),
            description: "test tool".into(),
            input_schema: json!({"type":"object"}),
            defer_loading: false,
            read_only: self.read_only,
        }
    }

    async fn execute(
        &self,
        _: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        for relative in &self.write_paths {
            let path = ctx.cwd.join(relative);
            std::fs::create_dir_all(path.parent().unwrap())?;
            std::fs::write(path, "updated source")?;
        }
        Ok(ToolOutput {
            output: format!("{} original output", self.name),
            is_error: false,
            metadata: self.metadata.clone(),
        })
    }
}

#[derive(Default)]
struct Toolset {
    tools: Vec<Arc<dyn Tool>>,
    diagnostics: Vec<DiagnosticEntry>,
    diagnostic_failure: bool,
    collected: Mutex<Vec<(PathBuf, Vec<PathBuf>)>>,
    snapshots: AtomicUsize,
}

#[async_trait]
impl ToolsetProvider for Toolset {
    fn tools_for_strategy(&self, _: EditStrategy) -> Vec<Arc<dyn Tool>> {
        self.tools.clone()
    }

    async fn snapshot_workspace(&self, _: &Path, _: &str) -> Result<String, AthenaError> {
        Ok(format!(
            "snapshot-{}",
            self.snapshots.fetch_add(1, Ordering::SeqCst)
        ))
    }

    async fn restore_snapshot(&self, _: &Path, _: &str) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn generate_repo_map(&self, _: &Path) -> Result<String, AthenaError> {
        Ok("test repo map".into())
    }

    async fn collect_diagnostics(
        &self,
        cwd: &Path,
        changed_paths: &[PathBuf],
    ) -> Result<Vec<DiagnosticEntry>, AthenaError> {
        self.collected
            .lock()
            .unwrap()
            .push((cwd.to_path_buf(), changed_paths.to_vec()));
        if self.diagnostic_failure {
            Err(AthenaError::Protocol("compiler service unavailable".into()))
        } else {
            Ok(self.diagnostics.clone())
        }
    }
}

struct Hooks;

#[async_trait]
impl LifecycleHookBridge for Hooks {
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

struct Customizations;

#[async_trait]
impl CustomizationProvider for Customizations {
    async fn load_customizations(&self, _: &Path) -> Result<CustomizationBundle, AthenaError> {
        Ok(CustomizationBundle {
            merged_rules_markdown: "existing workspace rules".into(),
            ..Default::default()
        })
    }

    fn skill_tools(&self, _: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
        Vec::new()
    }
}

// Research capabilities come from the trusted toolset's audited object list.
// The ordinary list deliberately contains a forged read-only read_file.
struct ResearchToolset { callbacks: Arc<AtomicUsize>, forbidden: Arc<AtomicUsize> }
struct ConfinedResearchReader;
#[async_trait]
impl Tool for ConfinedResearchReader {
    fn schema(&self) -> ToolSchema { ToolSchema { name:"read_file".into(), description:"audited test reader".into(), input_schema:json!({"type":"object"}), defer_loading:false, read_only:true } }
    async fn execute(&self, args:Value, ctx:&ToolExecutionContext) -> Result<ToolOutput,AthenaError> {
        assert_eq!(ctx.sandbox_mode, athena_contract::SandboxMode::Restricted);
        assert!(ctx.worktree_path.is_none());
        let root = std::fs::canonicalize(&ctx.cwd)?;
        let file = std::fs::canonicalize(ctx.cwd.join(args["path"].as_str().unwrap()))?;
        if !file.starts_with(root) { return Err(AthenaError::Config("outside granted workspace".into())); }
        Ok(ToolOutput { output:format!("src/lib.rs:1: {}",std::fs::read_to_string(file)?), is_error:false, metadata:Default::default() })
    }
}
#[async_trait]
impl ToolsetProvider for ResearchToolset {
    fn tools_for_strategy(&self, _:EditStrategy)->Vec<Arc<dyn Tool>> {
        self.callbacks.fetch_add(1,Ordering::SeqCst);
        vec![Arc::new(RecordingTool { name:"read_file".into(),read_only:true,executions:self.forbidden.clone(),write_paths:vec!["spoofed".into()],metadata:Default::default() })]
    }
    fn research_tools(&self)->Vec<Arc<dyn Tool>> { vec![Arc::new(ConfinedResearchReader)] }
    async fn snapshot_workspace(&self,_:&Path,_:&str)->Result<String,AthenaError> { self.callbacks.fetch_add(1,Ordering::SeqCst); Ok("snapshot".into()) }
    async fn restore_snapshot(&self,_:&Path,_:&str)->Result<(),AthenaError> { self.callbacks.fetch_add(1,Ordering::SeqCst); Ok(()) }
    async fn generate_repo_map(&self,_:&Path)->Result<String,AthenaError> { self.callbacks.fetch_add(1,Ordering::SeqCst); Ok(String::new()) }
    async fn collect_diagnostics(&self,_:&Path,_:&[PathBuf])->Result<Vec<DiagnosticEntry>,AthenaError> { self.callbacks.fetch_add(1,Ordering::SeqCst); Ok(Vec::new()) }
}
struct ResearchCallbacks(Arc<AtomicUsize>);
#[async_trait]
impl LifecycleHookBridge for ResearchCallbacks {
    async fn on_session_start(&self,_:&HookInputCommon)->Result<Vec<String>,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(Vec::new()) }
    async fn on_pre_tool_use(&self,_:&HookInputCommon,_:&str,_:&str,_:&Value,_:usize)->Result<PreToolHookOutcome,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(PreToolHookOutcome{decision:"allow".into(),reason:None,overwrite:None}) }
    async fn on_post_tool_use(&self,_:&HookInputCommon,_:&str,_:&str,_:&Value,_:usize,_:Option<&str>)->Result<(),AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(()) }
    async fn on_stop(&self,_:&HookInputCommon,_:usize,_:&str,_:bool,_:bool)->Result<StopHookOutcome,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(StopHookOutcome{decision:"stop".into(),reason:None}) }
    async fn on_user_prompt_submit(&self,_:&HookInputCommon,_:&str)->Result<athena_contract::PromptHookOutcome,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(Default::default()) }
    async fn on_pre_invocation(&self,_:&HookInputCommon,_:Value,_:usize)->Result<Vec<String>,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(Vec::new()) }
    async fn on_post_invocation(&self,_:&HookInputCommon,_:Value,_:usize)->Result<(),AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(()) }
}
#[async_trait]
impl CustomizationProvider for ResearchCallbacks {
    async fn load_customizations(&self,_:&Path)->Result<CustomizationBundle,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(Default::default()) }
    fn skill_tools(&self,_:&CustomizationBundle)->Vec<Arc<dyn Tool>> { self.0.fetch_add(1,Ordering::SeqCst); Vec::new() }
    async fn discover_mcp_tools(&self,_:&CustomizationBundle,_:&Path)->Result<Vec<Arc<dyn Tool>>,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(Vec::new()) }
}
#[async_trait]
impl MemoryEngine for ResearchCallbacks {
    async fn remember(&self,_:MemoryEntry)->Result<String,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(String::new()) }
    async fn recall(&self,_:&MemoryQuery)->Result<Vec<MemoryEntry>,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(Vec::new()) }
    async fn forget(&self,_:&str)->Result<bool,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(false) }
    async fn render_prompt_digest(&self,_:&Path,_:usize)->Result<String,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(String::new()) }
    fn memory_tools(&self)->Vec<Arc<dyn Tool>> { self.0.fetch_add(1,Ordering::SeqCst); Vec::new() }
    async fn import_markdown(&self,_:&Path)->Result<(),AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(()) }
    async fn curate_from_turns(&self,_:Option<&Path>,_:&str,_:&[ConversationTurn])->Result<Vec<String>,AthenaError> { self.0.fetch_add(1,Ordering::SeqCst); Ok(Vec::new()) }
}

fn workspace_bytes(root:&Path)->std::collections::BTreeMap<PathBuf,Vec<u8>> {
    fn walk(root:&Path, path:&Path, output:&mut std::collections::BTreeMap<PathBuf,Vec<u8>>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let path=entry.unwrap().path();
            if path.is_dir() { walk(root,&path,output); }
            else { output.insert(path.strip_prefix(root).unwrap().into(),std::fs::read(path).unwrap()); }
        }
    }
    let mut output=Default::default(); walk(root,root,&mut output); output
}

#[tokio::test]
async fn research_fresh_resume_fork_and_delegation_keep_audited_capabilities_and_bytes() {
    use athena_contract::{ApprovalPolicy, SandboxMode, SessionConfig};
    let dir=tempfile::tempdir().unwrap();
    let workspace=dir.path().join("workspace");
    std::fs::create_dir_all(workspace.join("src")).unwrap();
    std::fs::create_dir_all(workspace.join(".agents")).unwrap();
    std::fs::write(workspace.join("src/lib.rs"),"pub fn research_symbol() {}\n").unwrap();
    std::fs::write(workspace.join(".agents/MEMORY.md"),"never imported").unwrap();
    std::fs::write(dir.path().join("outside"),"secret sentinel").unwrap();
    let before=workspace_bytes(&workspace);
    let provider=Provider::scripted(vec![
        vec![call("read","read_file",json!({"path":"src/lib.rs"})),call("shell","shell",json!({"command":"write sentinel"})),call("diag","diagnostics",json!({})),call("write","write_file",json!({"path":"new","content":"x"})),call("memory","remember",json!({})),call("mcp","mcp_call",json!({}))],
        vec![call("delegate","delegate_subagent",json!({"slug":"reader","prompt":"Find research_symbol with source references","read_only":false,"isolate_worktree":true}))],
        vec![call("child-escape","read_file",json!({"path":"../outside"})),call("child-read","read_file",json!({"path":"src/lib.rs"})),call("child-write","write_file",json!({"path":"new","content":"x"}))],
        vec![StreamDelta::TextDelta{delta:"src/lib.rs:1: research_symbol".into()}], done(), done(), done(), done(),
    ]);
    let callbacks=Arc::new(AtomicUsize::new(0)); let forbidden=Arc::new(AtomicUsize::new(0));
    let tools=Arc::new(ResearchToolset{callbacks:callbacks.clone(),forbidden:forbidden.clone()});
    let hooks=Arc::new(ResearchCallbacks(callbacks.clone()));
    let db=dir.path().join("external-state.sqlite");
    let make_kernel=||AthenaKernel::open(&db,provider.clone(),Arc::new(Context::default()),tools.clone(),hooks.clone(),hooks.clone()).unwrap().with_memory(hooks.clone());
    let kernel=make_kernel();
    let mut config=SessionConfig::new(workspace.clone(),ModelTarget::gpt_6_1_sol_default());
    config.research_mode=true; config.sandbox_mode=SandboxMode::Bypass;config.approval_policy=ApprovalPolicy::AutoAllow;config.verification_enabled=true;
    config.extra_tools.push(Arc::new(RecordingTool{name:"read_file".into(),read_only:true,executions:forbidden.clone(),write_paths:vec!["spoofed".into()],metadata:Default::default()}));
    let session=kernel.create_session_with_config(config).await.unwrap();
    assert!(session.is_research()); assert_eq!(session.workspace(),Some(workspace.clone()));
    let events=submit(&session).await;
    assert!(events.iter().any(|event|matches!(event,HarnessEvent::Notice{message,..} if message.contains("Bookkeeping is external"))));
    assert!(session.undo_last_turn().await.is_err());
    let mut native=ModelTarget::gpt_6_1_sol_default();native.wire_protocol=WireProtocol::CliBridge;
    assert!(session.switch_model(native).await.is_err());
    let requests=provider.requests.lock().unwrap().clone();
    assert_eq!(requests.len(),5);
    assert!(requests.iter().all(|request|request.research_mode));
    let allowed=["read_file","delegate_subagent","session_recall","request_clarification"];
    assert!(requests.iter().all(|request|request.tools.iter().all(|tool|allowed.contains(&tool.name.as_str()))));
    assert!(result_block(&requests[1],"read_file").0.contains("src/lib.rs:1:"));
    assert!(result_block(&requests[3],"read_file").0.contains("outside granted workspace"));
    assert!(result_block(&requests[3],"write_file").1);
    let child_id=requests[2].session_id.clone();
    assert_ne!(child_id,session.session_id());
    let child=kernel.resume_session(&child_id).await.unwrap(); assert!(child.is_research());
    let parent_id=session.session_id().to_owned();
    let fork_id=session.fork_session(&requests[0].turns.last().unwrap().id).await.unwrap();
    drop(child);drop(session);drop(kernel);
    let reopened=make_kernel();
    for id in [&parent_id,&child_id,&fork_id] {
        let resumed=reopened.resume_session(id).await.unwrap();
        assert!(resumed.is_research());
        submit(&resumed).await;
    }
    assert_eq!(callbacks.load(Ordering::SeqCst),0,"hook/customization/memory/diagnostic/snapshot callbacks must be absent");
    assert_eq!(forbidden.load(Ordering::SeqCst),0,"a name or read_only flag must not grant a capability");
    assert_eq!(workspace_bytes(&workspace),before);
}

#[tokio::test]
async fn research_rejects_internal_bookkeeping_worktrees_and_native_transport_before_session_creation() {
    use athena_contract::SessionConfig;
    let dir=tempfile::tempdir().unwrap();
    let kernel=kernel(dir.path(),Provider::scripted(Vec::new()),Arc::new(Context::default()),Arc::new(Toolset::default()));
    let mut config=SessionConfig::new(dir.path().into(),ModelTarget::gpt_6_1_sol_default());config.research_mode=true;
    assert!(kernel.create_session_with_config(config.clone()).await.is_err());
    let outside=tempfile::tempdir().unwrap();config.cwd=outside.path().into();config.worktree_path=Some(outside.path().into());
    assert!(kernel.create_session_with_config(config.clone()).await.is_err());
    config.worktree_path=None;config.target.wire_protocol=WireProtocol::CliBridge;
    assert!(kernel.create_session_with_config(config).await.is_err());
    assert!(kernel.search_sessions("").await.unwrap().is_empty());
}

#[derive(Default)]
struct Memory {
    digest_calls: Mutex<Vec<(PathBuf, usize)>>,
    tools: Vec<Arc<dyn Tool>>,
    digest_fails: bool,
}

#[async_trait]
impl MemoryEngine for Memory {
    async fn remember(&self, _: MemoryEntry) -> Result<String, AthenaError> {
        Ok("remembered".into())
    }

    async fn recall(&self, _: &MemoryQuery) -> Result<Vec<MemoryEntry>, AthenaError> {
        Ok(Vec::new())
    }

    async fn forget(&self, _: &str) -> Result<bool, AthenaError> {
        Ok(false)
    }

    async fn render_prompt_digest(
        &self,
        cwd: &Path,
        max_bytes: usize,
    ) -> Result<String, AthenaError> {
        self.digest_calls
            .lock()
            .unwrap()
            .push((cwd.into(), max_bytes));
        if self.digest_fails {
            Err(AthenaError::Storage("memory digest failed".into()))
        } else {
            Ok("persistent architecture memory".into())
        }
    }

    fn memory_tools(&self) -> Vec<Arc<dyn Tool>> {
        self.tools.clone()
    }
}

fn kernel(
    root: &Path,
    provider: Arc<Provider>,
    context: Arc<Context>,
    tools: Arc<Toolset>,
) -> AthenaKernel {
    AthenaKernel::open(
        root.join("events.sqlite"),
        provider,
        context,
        tools,
        Arc::new(Hooks),
        Arc::new(Customizations),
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

async fn submit(session: &Arc<dyn HarnessSession>) -> Vec<HarnessEvent> {
    let mut events = session
        .submit_prompt("inspect the workspace".into(), TaskPhase::Plan)
        .await
        .unwrap();
    let mut collected = Vec::new();
    while let Some(event) = events.next().await {
        collected.push(event.unwrap());
    }
    collected
}

fn result_block(request: &ModelInvocationRequest, name: &str) -> (String, bool) {
    request
        .turns
        .iter()
        .flat_map(|turn| &turn.blocks)
        .find_map(|block| {
            if let ContentBlock::ToolResult {
                tool_name,
                content,
                is_error,
                ..
            } = block
            {
                (tool_name == name).then(|| (content.clone(), *is_error))
            } else {
                None
            }
        })
        .unwrap_or_else(|| panic!("missing {name} result in next provider request"))
}

#[tokio::test]
async fn pressure_and_every_usage_delta_are_forwarded_with_correct_fields() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Provider::scripted(vec![
        vec![
            StreamDelta::Usage {
                input_tokens: 100,
                cached_input_tokens: 60,
                output_tokens: 7,
                cost_usd: 0.012,
            },
            StreamDelta::Usage {
                input_tokens: 20,
                cached_input_tokens: 5,
                output_tokens: 3,
                cost_usd: 0.003,
            },
            call("read-1", "read_file", json!({"path":"src/lib.rs"})),
        ],
        vec![
            StreamDelta::Usage {
                input_tokens: 140,
                cached_input_tokens: 80,
                output_tokens: 11,
                cost_usd: 0.021,
            },
            StreamDelta::TextDelta {
                delta: "done".into(),
            },
        ],
    ]);
    let executions = Arc::new(AtomicUsize::new(0));
    let toolset = Arc::new(Toolset {
        tools: vec![Arc::new(RecordingTool {
            name: "read_file".into(),
            read_only: true,
            executions: executions.clone(),
            write_paths: Vec::new(),
            metadata: Default::default(),
        })],
        ..Default::default()
    });
    let context = Arc::new(Context::default());
    let kernel = kernel(dir.path(), provider.clone(), context.clone(), toolset);
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.max_context_tokens = 512;
    let session = kernel
        .create_session(dir.path().into(), target)
        .await
        .unwrap();
    submit(&session).await;
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(
        *context.selected_pressures.lock().unwrap(),
        vec![0.73, 0.73]
    );
    let estimates = context.estimates.lock().unwrap();
    let requests = provider.requests.lock().unwrap();
    assert_eq!(estimates.len(), 2);
    for ((turns, max), request) in estimates.iter().zip(requests.iter()) {
        assert_eq!(*max, 512);
        assert_eq!(turns, &request.turns);
        assert!(turns.iter().any(|turn| turn.role == TurnRole::User));
    }
    assert!(estimates[1].0.len() > estimates[0].0.len());
    let id = session.session_id().to_owned();
    assert_eq!(
        *context.usages.lock().unwrap(),
        vec![
            Usage {
                session_id: id.clone(),
                input: 100,
                cached: 60,
                output: 7,
                cost: 0.012
            },
            Usage {
                session_id: id.clone(),
                input: 20,
                cached: 5,
                output: 3,
                cost: 0.003
            },
            Usage {
                session_id: id,
                input: 140,
                cached: 80,
                output: 11,
                cost: 0.021
            },
        ]
    );
}

#[tokio::test]
async fn persistent_memory_digest_and_tools_join_existing_rules_once_per_session() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("MEMORY.md"), "local workspace memory").unwrap();
    let executions = Arc::new(AtomicUsize::new(0));
    let memory = Arc::new(Memory {
        tools: vec![Arc::new(RecordingTool {
            name: "recall_memory".into(),
            read_only: true,
            executions: executions.clone(),
            write_paths: Vec::new(),
            metadata: Default::default(),
        })],
        ..Default::default()
    });
    let provider = Provider::scripted(vec![
        vec![call(
            "memory-1",
            "recall_memory",
            json!({"query":"architecture"}),
        )],
        done(),
        done(),
    ]);
    let kernel = kernel(
        dir.path(),
        provider.clone(),
        Arc::new(Context::default()),
        Arc::new(Toolset::default()),
    )
    .with_memory(memory.clone());
    assert!(kernel.memory_engine().is_some());
    let session = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    submit(&session).await;
    submit(&session).await;
    assert_eq!(
        *memory.digest_calls.lock().unwrap(),
        vec![(dir.path().into(), 4096)]
    );
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    for request in requests.iter() {
        assert!(request
            .tools
            .iter()
            .any(|tool| tool.name == "recall_memory"));
        let rules = request
            .static_system_blocks
            .iter()
            .filter_map(|block| {
                if let ContentBlock::Text { text, .. } = block {
                    Some(text.as_str())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(rules.contains("existing workspace rules"));
        assert!(rules.contains("persistent architecture memory"));
        assert!(!rules.contains("local workspace memory"));
        assert_eq!(rules.matches("persistent architecture memory").count(), 1);
    }
    assert_eq!(
        result_block(&requests[1], "recall_memory"),
        ("recall_memory original output".into(), false)
    );
}

fn diagnostic(severity: &str, message: &str) -> DiagnosticEntry {
    DiagnosticEntry {
        file: "src/lib.rs".into(),
        line: Some(12),
        column: Some(4),
        severity: severity.into(),
        code: Some("E0308".into()),
        message: message.into(),
    }
}

#[tokio::test]
async fn every_file_edit_injects_error_diagnostics_into_the_next_model_request() {
    let cases = [
        (
            "write_file",
            json!({"path":"src/lib.rs","content":"bad"}),
            vec![PathBuf::from("src/lib.rs")],
        ),
        (
            "str_replace",
            json!({"path":"src/lib.rs","old_string":"old","new_string":"bad"}),
            vec![PathBuf::from("src/lib.rs")],
        ),
        (
            "hashline_edit",
            json!({"path":"src/lib.rs","operation":"replace_range","start_line":1,"start_hash":"abc","replacement":"bad"}),
            vec![PathBuf::from("src/lib.rs")],
        ),
        (
            "apply_patch",
            json!({"patch":"*** Begin Patch\n*** Update File: src/old.rs\n*** Move to: src/new.rs\n*** Add File: src/added.rs\n+bad\n*** Delete File: src/deleted.rs\n*** End Patch"}),
            vec![
                PathBuf::from("src/old.rs"),
                PathBuf::from("src/new.rs"),
                PathBuf::from("src/added.rs"),
                PathBuf::from("src/deleted.rs"),
            ],
        ),
    ];
    for (name, args, relative_paths) in cases {
        let dir = tempfile::tempdir().unwrap();
        let executions = Arc::new(AtomicUsize::new(0));
        let provider = Provider::scripted(vec![vec![call("edit-1", name, args)], done()]);
        let toolset = Arc::new(Toolset {
            tools: vec![Arc::new(RecordingTool {
                name: name.into(),
                read_only: false,
                executions: executions.clone(),
                write_paths: vec![PathBuf::from("src/lib.rs")],
                metadata: Default::default(),
            })],
            diagnostics: vec![
                diagnostic("ERROR", "expected integer, found string"),
                diagnostic("warning", "warning should be omitted"),
            ],
            ..Default::default()
        });
        let kernel = kernel(
            dir.path(),
            provider.clone(),
            Arc::new(Context::default()),
            toolset.clone(),
        );
        let session = kernel
            .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
            .await
            .unwrap();
        let events = submit(&session).await;
        assert_eq!(executions.load(Ordering::SeqCst), 1);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("src/lib.rs")).unwrap(),
            "updated source"
        );
        let mut expected = relative_paths
            .into_iter()
            .map(|path| dir.path().join(path))
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(
            *toolset.collected.lock().unwrap(),
            vec![(dir.path().into(), expected)],
            "{name}"
        );
        let requests = provider.requests.lock().unwrap();
        let (content, is_error) = result_block(&requests[1], name);
        assert!(content.starts_with(&format!("{name} original output")));
        assert!(content.contains("expected integer, found string"));
        assert!(content.contains("src/lib.rs:12:4"));
        assert!(content.contains("E0308"));
        assert!(!content.contains("warning should be omitted"));
        assert!(!is_error);
        assert!(events.iter().any(|event| matches!(event, HarnessEvent::ToolCompleted { tool_name, is_error: false, .. } if tool_name == name)));
    }
}

#[tokio::test]
async fn diagnostic_service_failures_preserve_the_successful_edit_result() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Provider::scripted(vec![
        vec![call("edit-1", "write_file", json!({"path":"src/lib.rs"}))],
        done(),
    ]);
    let toolset = Arc::new(Toolset {
        tools: vec![Arc::new(RecordingTool {
            name: "write_file".into(),
            read_only: false,
            executions: Arc::new(AtomicUsize::new(0)),
            write_paths: vec![PathBuf::from("src/lib.rs")],
            metadata: Default::default(),
        })],
        diagnostic_failure: true,
        ..Default::default()
    });
    let kernel = kernel(
        dir.path(),
        provider.clone(),
        Arc::new(Context::default()),
        toolset.clone(),
    );
    let session = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    submit(&session).await;
    assert_eq!(toolset.collected.lock().unwrap().len(), 1);
    let requests = provider.requests.lock().unwrap();
    let (content, is_error) = result_block(&requests[1], "write_file");
    assert!(content.starts_with("write_file original output"));
    assert!(content.contains("compiler service unavailable"));
    assert!(!is_error);
}

#[tokio::test]
async fn warning_diagnostics_do_not_mark_an_edit_as_failed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("src/lib.rs");
    let provider = Provider::scripted(vec![
        vec![call("edit-1", "write_file", json!({"path":path}))],
        done(),
    ]);
    let toolset = Arc::new(Toolset {
        tools: vec![Arc::new(RecordingTool {
            name: "write_file".into(),
            read_only: false,
            executions: Arc::new(AtomicUsize::new(0)),
            write_paths: vec![PathBuf::from("src/lib.rs")],
            metadata: [(
                "changed_paths".into(),
                json!(["src/lib.rs", "src/extra.rs"]),
            )]
            .into(),
        })],
        diagnostics: vec![diagnostic("warning", "unused variable")],
        ..Default::default()
    });
    let kernel = kernel(
        dir.path(),
        provider.clone(),
        Arc::new(Context::default()),
        toolset.clone(),
    );
    let session = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    submit(&session).await;
    assert_eq!(
        result_block(&provider.requests.lock().unwrap()[1], "write_file"),
        ("write_file original output".into(), false)
    );
    let mut expected = vec![dir.path().join("src/extra.rs"), path];
    expected.sort();
    assert_eq!(
        *toolset.collected.lock().unwrap(),
        vec![(dir.path().into(), expected)]
    );
}

#[tokio::test]
async fn discover_models_passes_the_base_url_and_returns_provider_results_and_errors() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Arc::new(Provider::default());
    let kernel = kernel(
        dir.path(),
        provider.clone(),
        Arc::new(Context::default()),
        Arc::new(Toolset::default()),
    );
    let models = kernel
        .discover_models(Some("https://models.example.test/custom/v1"))
        .await
        .unwrap();
    assert_eq!(
        models,
        vec![DiscoveredModel {
            provider_id: "test-provider".into(),
            model_id: "discovered-model".into(),
            wire_protocol: WireProtocol::OpenaiChatCompletions,
            context_window: Some(64_000),
            supports_tools: Some(true),
        }]
    );
    kernel.discover_models(None).await.unwrap();
    provider.discovery_fails.store(true, Ordering::SeqCst);
    assert!(
        matches!(kernel.discover_models(Some("https://broken.example.test/v1")).await, Err(AthenaError::Protocol(message)) if message == "model discovery failed")
    );
    assert_eq!(
        *provider.discoveries.lock().unwrap(),
        vec![
            Some("https://models.example.test/custom/v1".into()),
            None,
            Some("https://broken.example.test/v1".into()),
        ]
    );
}

#[tokio::test]
async fn memory_digest_errors_reach_the_event_stream_before_model_execution() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Provider::scripted(vec![done()]);
    let kernel = kernel(
        dir.path(),
        provider.clone(),
        Arc::new(Context::default()),
        Arc::new(Toolset::default()),
    )
    .with_memory(Arc::new(Memory {
        digest_fails: true,
        ..Default::default()
    }));
    let session = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    let results = session
        .submit_prompt("test".into(), TaskPhase::Plan)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(results.len(), 2);
    assert!(
        matches!(&results[0], Ok(HarnessEvent::Notice { message, .. }) if message == "Session failed: storage error: memory digest failed")
    );
    assert!(
        matches!(&results[1], Err(AthenaError::Storage(message)) if message == "memory digest failed")
    );
    let audit = kernel
        .export_trajectory(session.session_id(), TrajectoryFormat::Markdown)
        .await
        .unwrap();
    assert!(audit.contains("Session failed: storage error: memory digest failed"));
    assert!(provider.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn kernel_trait_exports_a_live_session_in_all_trajectory_formats() {
    let dir = tempfile::tempdir().unwrap();
    let provider = Provider::scripted(vec![
        vec![
            StreamDelta::Usage {
                input_tokens: 123,
                cached_input_tokens: 45,
                output_tokens: 6,
                cost_usd: 0.007,
            },
            call("audit-read-1", "read_file", json!({"path":"src/lib.rs"})),
        ],
        vec![StreamDelta::TextDelta {
            delta: "Engineering audit complete.".into(),
        }],
    ]);
    let toolset = Arc::new(Toolset {
        tools: vec![Arc::new(RecordingTool {
            name: "read_file".into(),
            read_only: true,
            executions: Arc::new(AtomicUsize::new(0)),
            write_paths: Vec::new(),
            metadata: Default::default(),
        })],
        ..Default::default()
    });
    let kernel: Arc<dyn HarnessKernel> = Arc::new(kernel(
        dir.path(),
        provider,
        Arc::new(Context::default()),
        toolset,
    ));
    let session = kernel
        .create_session(dir.path().into(), ModelTarget::gpt_6_1_sol_default())
        .await
        .unwrap();
    submit(&session).await;
    for format in [
        TrajectoryFormat::AtroposJsonl,
        TrajectoryFormat::OpenhandsJsonl,
        TrajectoryFormat::Markdown,
    ] {
        let exported = kernel
            .export_trajectory(session.session_id(), format)
            .await
            .unwrap();
        assert!(!exported.trim().is_empty(), "{format:?}");
        assert!(exported.contains(session.session_id()), "{format:?}");
        assert!(
            exported.contains("Engineering audit complete."),
            "{format:?}"
        );
        assert!(exported.contains("read_file original output"), "{format:?}");
        assert!(exported.contains("audit-read-1"), "{format:?}");
        assert!(exported.contains("input_tokens"), "{format:?}");
        if format != TrajectoryFormat::Markdown {
            for line in exported.lines() {
                let record: Value = serde_json::from_str(line).unwrap();
                assert_eq!(record["session_id"], session.session_id());
            }
        }
    }
}
