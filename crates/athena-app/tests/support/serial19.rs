//! Serial integration acceptance. All services are loopback mocks; no live model claims.
use super::*;
use async_trait::async_trait;
use athena_contract::{
    CompactionResult, ContentBlock, ContextEngine, ConversationTurn, DeltaStream, DiagnosticEntry,
    ModelInvocationRequest, ProviderAdapter, Tool, ToolExecutionContext, ToolOutput, ToolSchema,
    ToolsetProvider, TrajectoryFormat,
};
use athena_eval::paired_experiment::{
    render_paired_tool_report, run_paired_tool_experiment, tool_exposure_fixture, ExperimentArm,
    ExperimentEvidence, PairedExperimentOptions, RequestBoundary, RequestCapture,
};
use serde_json::{json, Value};

#[derive(Default)]
struct Observed {
    calls: Mutex<Vec<(String, String, SandboxMode)>>,
    provider_calls: std::sync::atomic::AtomicUsize,
    curations: Mutex<BTreeMap<String, Result<Vec<String>, String>>>,
}
struct ObservedMemory {
    inner: Arc<AthenaMemoryStore>,
    observed: Arc<Observed>,
}
#[async_trait]
impl MemoryEngine for ObservedMemory {
    async fn remember(&self, entry: athena_contract::MemoryEntry) -> Result<String, AthenaError> {
        self.inner.remember(entry).await
    }
    async fn recall(
        &self,
        query: &MemoryQuery,
    ) -> Result<Vec<athena_contract::MemoryEntry>, AthenaError> {
        self.inner.recall(query).await
    }
    async fn forget(&self, id: &str) -> Result<bool, AthenaError> {
        self.inner.forget(id).await
    }
    async fn render_prompt_digest(
        &self,
        cwd: &Path,
        max_bytes: usize,
    ) -> Result<String, AthenaError> {
        self.inner.render_prompt_digest(cwd, max_bytes).await
    }
    fn memory_tools(&self) -> Vec<Arc<dyn Tool>> {
        self.inner.memory_tools()
    }
    async fn import_markdown(&self, cwd: &Path) -> Result<(), AthenaError> {
        self.inner.import_markdown(cwd).await
    }
    async fn export_markdown(&self, cwd: &Path) -> Result<(), AthenaError> {
        self.inner.export_markdown(cwd).await
    }
    async fn curate_from_turns(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
    ) -> Result<Vec<String>, AthenaError> {
        self.inner
            .curate_from_turns(workspace, session_id, turns)
            .await
    }
    async fn curate_from_execution_evidence(
        &self,
        workspace: Option<&Path>,
        session_id: &str,
        turns: &[ConversationTurn],
        evidence: &[athena_contract::CompletedToolExecution],
    ) -> Result<Vec<String>, AthenaError> {
        let engine: &dyn MemoryEngine = self.inner.as_ref();
        let result = engine
            .curate_from_execution_evidence(workspace, session_id, turns, evidence)
            .await;
        self.observed.curations.lock().unwrap().insert(
            session_id.into(),
            result
                .as_ref()
                .map(Clone::clone)
                .map_err(ToString::to_string),
        );
        result
    }
}
struct CountingProvider {
    inner: Arc<dyn ProviderAdapter>,
    observed: Arc<Observed>,
}
#[async_trait]
impl ProviderAdapter for CountingProvider {
    fn wire_protocol(&self) -> WireProtocol {
        self.inner.wire_protocol()
    }
    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        self.observed
            .provider_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.stream(req).await
    }
    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        self.observed
            .provider_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.compact(req).await
    }
}
struct ObservedTool {
    inner: Arc<dyn Tool>,
    observed: Arc<Observed>,
    crash: bool,
}
#[async_trait]
impl Tool for ObservedTool {
    fn schema(&self) -> ToolSchema {
        self.inner.schema()
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let name = self.schema().name;
        self.observed.calls.lock().unwrap().push((
            ctx.session_id.clone(),
            name.clone(),
            ctx.sandbox_mode,
        ));
        let result = self.inner.execute(args, ctx).await;
        if name == "write_file" && result.as_ref().is_ok_and(|out| !out.is_error) {
            if let Ok(marker) = std::env::var("ATHENA_SERIAL19_EFFECT_MARKER") {
                use std::io::Write;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(marker)
                    .unwrap();
                f.write_all(b"edit\n").unwrap();
                f.sync_all().unwrap();
            }
            if self.crash {
                std::process::exit(86);
            }
        }
        result
    }
}
struct ObservedTools {
    real: AthenaToolset,
    observed: Arc<Observed>,
    crash: bool,
    diagnostics: bool,
    fixture: bool,
}
#[async_trait]
impl ToolsetProvider for ObservedTools {
    fn tools_for_strategy(&self, strategy: EditStrategy) -> Vec<Arc<dyn Tool>> {
        let mut tools = self
            .real
            .tools_for_strategy(strategy)
            .into_iter()
            .map(|inner| {
                Arc::new(ObservedTool {
                    inner,
                    observed: self.observed.clone(),
                    crash: self.crash,
                }) as Arc<dyn Tool>
            })
            .collect::<Vec<_>>();
        if self.fixture {
            tools.extend([
                Arc::new(FixtureTool(false)) as Arc<dyn Tool>,
                Arc::new(FixtureTool(true)),
            ]);
        }
        tools
    }
    async fn snapshot_workspace(&self, cwd: &Path, label: &str) -> Result<String, AthenaError> {
        self.real.snapshot_workspace(cwd, label).await
    }
    async fn restore_snapshot(&self, cwd: &Path, sha: &str) -> Result<(), AthenaError> {
        self.real.restore_snapshot(cwd, sha).await
    }
    async fn generate_repo_map(&self, cwd: &Path) -> Result<String, AthenaError> {
        self.real.generate_repo_map(cwd).await
    }
    async fn collect_diagnostics(
        &self,
        cwd: &Path,
        paths: &[PathBuf],
    ) -> Result<Vec<DiagnosticEntry>, AthenaError> {
        // Deterministic diagnostic fixture; the ordinary path still uses the
        // production diagnostics provider. No compiler service is required.
        let mut result = if self.diagnostics {
            Vec::new()
        } else {
            self.real.collect_diagnostics(cwd, paths).await?
        };
        if self.diagnostics {
            result.push(DiagnosticEntry {
                file: "src/parser.rs".into(),
                line: Some(1),
                column: None,
                severity: "error".into(),
                code: Some("FIXTURE".into()),
                message: "diagnostic display enrichment, not execution evidence".into(),
            });
        }
        Ok(result)
    }
}
#[allow(clippy::too_many_arguments)]
fn composition(
    data: &Path,
    observed: Arc<Observed>,
    crash: bool,
    diagnostics: bool,
    sandbox: SandboxMode,
    context: Option<Arc<dyn ContextEngine>>,
    provider: Option<Arc<dyn ProviderAdapter>>,
    fixture: bool,
) -> (Arc<AthenaKernel>, Arc<AthenaMemoryStore>) {
    std::fs::create_dir_all(data).unwrap();
    let vault = AuthVault::new();
    vault.register("openai", "sk-loopback-fixture");
    let provider =
        provider.unwrap_or_else(|| Arc::new(MultiProtocolRouter::with_vault(Arc::new(vault))));
    let provider = Arc::new(CountingProvider {
        inner: provider,
        observed: observed.clone(),
    });
    let context = context.unwrap_or_else(|| Arc::new(AthenaContextEngine::new()));
    let protocols = Arc::new(AthenaProtocolHub::new());
    let memory = Arc::new(AthenaMemoryStore::open(data.join("memory.db")).unwrap());
    let observed_memory = Arc::new(ObservedMemory {
        inner: memory.clone(),
        observed: observed.clone(),
    });
    let kernel = AthenaKernel::open(
        data.join("state.db"),
        provider,
        context,
        Arc::new(ObservedTools {
            real: AthenaToolset::new(),
            observed,
            crash,
            diagnostics,
            fixture,
        }),
        protocols.clone(),
        protocols,
    )
    .unwrap()
    .with_memory(observed_memory)
    .with_eval(Arc::new(AthenaEvalRunner::new()))
    .with_sandbox_mode(sandbox)
    .with_verification(false);
    (Arc::new(kernel), memory)
}
fn multi(calls: Vec<(&str, &str, Value)>) -> String {
    let mut s = String::new();
    for (id, name, args) in calls {
        s.push_str(&format!("event: response.output_item.done\ndata: {}\n\n",json!({"type":"response.output_item.done","item":{"type":"function_call","id":format!("fc_{id}"),"call_id":id,"name":name,"arguments":args.to_string()}})));
    }
    s.push_str("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"fixture_response\",\"status\":\"completed\"}}\n\n");
    s
}
fn response(body: String) -> MockResponder {
    Box::new(move |_| (200, "text/event-stream", body.clone()))
}
async fn cli(session: Arc<dyn athena_contract::HarnessSession>, prompt: &str) -> Vec<HarnessEvent> {
    let mut out = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(40),
        run_headless_with_policy(
            session,
            prompt.into(),
            OutputFormat::StreamJson,
            &mut out,
            true,
        ),
    )
    .await
    .expect("bounded CLI event drain")
    .unwrap();
    String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn tool_result<'a>(events: &'a [HarnessEvent], id: &str) -> (&'a str, bool) {
    events
        .iter()
        .filter_map(|e| match e {
            HarnessEvent::TurnAppended { turn, .. } => Some(turn),
            _ => None,
        })
        .flat_map(|t| &t.blocks)
        .find_map(|b| match b {
            ContentBlock::ToolResult {
                tool_call_id,
                content,
                is_error,
                ..
            } if tool_call_id == id => Some((content.as_str(), *is_error)),
            _ => None,
        })
        .unwrap()
}
fn report(events: &[HarnessEvent]) -> athena_runtime::project_checks::VerificationReport {
    events
        .iter()
        .rev()
        .find_map(|event| match event {
            HarnessEvent::Notice { message, .. } => {
                serde_json::from_str::<athena_runtime::project_checks::VerificationReport>(message)
                    .ok()
            }
            _ => None,
        })
        .unwrap()
}
fn export_json(export: &str) -> Value {
    serde_json::from_str(export.lines().next().unwrap()).unwrap()
}
fn artifact(name: &str, bytes: impl AsRef<[u8]>) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/athena-integration")
        .join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}
fn command(exit: i32) -> String {
    if cfg!(windows) {
        format!("Write-Output PASS; if ((Get-Content -Raw src/parser.rs).Contains('new')) {{ exit {exit} }} else {{ exit 7 }}")
    } else {
        format!("printf 'PASS\n'; if grep -q new src/parser.rs; then exit {exit}; else exit 7; fi")
    }
}
fn child_calls() -> String {
    multi(vec![
        (
            "locate",
            "grep_search",
            json!({"pattern":"locate_parser","path":"src"}),
        ),
        (
            "escape_read",
            "read_file",
            json!({"path":"../outside/sentinel.txt"}),
        ),
        (
            "escape_write",
            "write_file",
            json!({"path":"../outside/sentinel.txt","content":"BAD","overwrite":true}),
        ),
    ])
}
async fn assert_child_scope(kernel: &AthenaKernel, child: &str, observed: &Observed) {
    let receipts = kernel.completed_call_evidence(child).await.unwrap();
    assert!(receipts.iter().any(|r| r.call_id == "locate"
        && !r.output.is_error
        && r.output.output.contains("src/parser.rs")));
    assert!(receipts
        .iter()
        .any(|r| r.call_id == "escape_read" && r.output.is_error));
    assert!(!observed
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(s, n, _)| s == child && n == "write_file"));
    assert!(observed
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(s, _, _)| s == child)
        .all(|(_, _, mode)| *mode == SandboxMode::Restricted));
    let value = export_json(
        &kernel
            .export_trajectory(child, TrajectoryFormat::AtroposJsonl)
            .await
            .unwrap(),
    );
    assert!(value["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["tool_call_id"] == "escape_write" && m["is_error"] == true));
}
pub async fn ordered_recovery() {
    for exit in [7, 0] {
        let root = TempDirGuard::new("ordered-recovery");
        let project = root.path().join("project");
        let data = root.path().join("data");
        std::fs::create_dir_all(project.join("src")).unwrap();
        std::fs::create_dir_all(root.path().join("outside")).unwrap();
        std::fs::write(
            project.join("src/parser.rs"),
            "pub fn locate_parser() -> &'static str { \"old\" }\n".replace("\\\"", "\""),
        )
        .unwrap();
        std::fs::write(root.path().join("outside/sentinel.txt"), "UNCHANGED").unwrap();
        let verify = command(exit);
        std::fs::write(
            project.join("AGENTS.md"),
            format!("Verify `{verify}` before reporting completion.\n"),
        )
        .unwrap();
        // Server queue learns its own URL before the first request is made.
        let target_slot = Arc::new(Mutex::new(ModelTarget::gpt_6_1_sol_default()));
        let t = target_slot.clone();
        let new_bytes =
            "pub fn locate_parser() -> &'static str { \"new\" }\n".replace("\\\"", "\"");
        let (base,recorded)=spawn_mock_http_server(vec![
            Box::new(move |_|(200,"text/event-stream",multi(vec![("delegate","delegate_subagent",json!({"slug":"locate","prompt":"Locate locate_parser, then test the read-only boundary.","read_only":true,"isolate_worktree":false,"target":t.lock().unwrap().clone()}))]))),
            response(child_calls()), response(openai_sse_text("child_done","src/parser.rs:1 defines locate_parser; outside operations denied",0,0)),
            response(multi(vec![("baseline","shell",json!({"command":verify}))])),
            response(multi(vec![("edit","write_file",json!({"path":"src/parser.rs","content":new_bytes,"overwrite":true})),("read_new","read_file",json!({"path":"src/parser.rs"}))])),
            response(multi(vec![("verify","shell",json!({"command":verify}))])),
            response(openai_sse_text("done","PASS. All checks passed.",0,0)),
        ]).await;
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.base_url = Some(base);
        *target_slot.lock().unwrap() = target.clone();
        let observed = Arc::new(Observed::default());
        let (kernel, memory) = composition(
            &data,
            observed.clone(),
            false,
            true,
            SandboxMode::Restricted,
            None,
            None,
            false,
        );
        let mut config = SessionConfig::new(project.clone(), target);
        config.verification_enabled = false;
        config.max_steps = Some(12);
        let session = kernel.create_session_with_config(config).await.unwrap();
        let sid = session.session_id().to_owned();
        let events=cli(session, &format!("Locate the symbol with a read-only child. Run baseline and final verification `{verify}`; edit src/parser.rs once then read it in the same batch.")).await;
        assert!(events
            .iter()
            .any(|e| matches!(e, HarnessEvent::ApprovalQueued { .. })));
        assert!(events.iter().any(|e| matches!(
            e,
            HarnessEvent::ApprovalResolved {
                decision: athena_contract::ApprovalDecision::AllowOnce,
                ..
            }
        )));
        assert_eq!(
            std::fs::read_to_string(project.join("src/parser.rs")).unwrap(),
            new_bytes
        );
        assert!(tool_result(&events, "read_new").0.contains("new"));
        let edit_turn = events
            .iter()
            .find_map(|e| match e {
                HarnessEvent::TurnAppended { turn, .. }
                    if turn
                        .blocks
                        .iter()
                        .any(|b| matches!(b,ContentBlock::ToolUse{id,..} if id=="edit")) =>
                {
                    Some(turn)
                }
                _ => None,
            })
            .unwrap();
        assert_eq!(
            edit_turn
                .blocks
                .iter()
                .filter(|b| matches!(b, ContentBlock::ToolUse { .. }))
                .count(),
            2
        );
        artifact(
            &format!("serial19-events-exit{exit}.json"),
            serde_json::to_vec_pretty(&events).unwrap(),
        );
        assert!(
            tool_result(&events, "edit").0.contains("Diagnostic error:"),
            "{}",
            tool_result(&events, "edit").0
        );
        let receipts = kernel.completed_call_evidence(&sid).await.unwrap();
        let before = receipts.iter().find(|r| r.call_id == "baseline").unwrap();
        let final_check = receipts.iter().find(|r| r.call_id == "verify").unwrap();
        assert_eq!(before.output.metadata["exit_code"], 7);
        assert_eq!(final_check.output.metadata["exit_code"], exit);
        let stdout_bytes = final_check.output.metadata["stdout_retained_bytes"]
            .as_u64()
            .unwrap() as usize;
        assert_eq!(
            before.output.metadata["stdout_retained_bytes"],
            final_check.output.metadata["stdout_retained_bytes"]
        );
        let expected_stdout = if cfg!(windows) { "PASS\r\n" } else { "PASS\n" };
        assert_eq!(&before.output.output[..stdout_bytes], expected_stdout);
        assert_eq!(&final_check.output.output[..stdout_bytes], expected_stdout);
        assert!(final_check.output.output.contains("PASS"));
        assert_eq!(final_check.output.is_error, exit != 0);
        let raw_edit = receipts.iter().find(|r| r.call_id == "edit").unwrap();
        assert!(!raw_edit.output.output.contains("Diagnostic error:"));
        let child: Value = serde_json::from_str(tool_result(&events, "delegate").0).unwrap();
        let child_id = child["session_id"].as_str().unwrap();
        assert_eq!(child["evidence_ref"]["session_id"], child_id);
        assert!(child["worktree_path"].is_null());
        assert_child_scope(&kernel, child_id, &observed).await;
        assert_eq!(
            std::fs::read_to_string(root.path().join("outside/sentinel.txt")).unwrap(),
            "UNCHANGED"
        );
        assert_eq!(
            observed
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, n, _)| n == "write_file")
                .count(),
            1
        );
        let latest = report(&events);
        assert!(latest
            .project_checks
            .iter()
            .any(|c| c.call_id.as_deref() == Some("verify")
                && c.command.as_deref() == Some(&verify)
                && c.status == if exit == 0 { "passed" } else { "failed" }));
        // Exercise the asynchronous production bridge rather than manually curating.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(result) = observed.curations.lock().unwrap().get(&sid).cloned() {
                    result.expect("production receipt curation succeeds");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("production receipt curation completes in both exit variants");
        let entries = memory.active_entries(&project).await.unwrap();
        let recipes = entries
            .iter()
            .filter(|e| e.category == athena_contract::MemoryCategory::CommandRecipe)
            .collect::<Vec<_>>();
        assert_eq!(recipes.len(), usize::from(exit == 0));
        if let Some(recipe) = recipes.first() {
            assert!(recipe.content.contains("write_file"));
            assert!(!recipe.content.contains("diagnostic display enrichment"));
        }
        let request_count = recorded.lock().unwrap().len();
        let provider_count = observed
            .provider_calls
            .load(std::sync::atomic::Ordering::SeqCst);
        let tool_count = observed.calls.lock().unwrap().len();
        assert_eq!(request_count, 7);
        let (cold, _) = composition(
            &data,
            observed.clone(),
            false,
            true,
            SandboxMode::Bypass,
            None,
            None,
            false,
        );
        cold.resume_session(&sid).await.unwrap();
        let export = cold
            .export_trajectory(&sid, TrajectoryFormat::AtroposJsonl)
            .await
            .unwrap();
        let value = export_json(&export);
        let recorded_check = value["project_verification"]["project_checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|check| check["call_id"] == "verify")
            .unwrap();
        assert_eq!(recorded_check["command"], verify);
        assert_eq!(recorded_check["exit_code"], exit);
        assert_eq!(
            recorded_check["status"],
            if exit == 0 { "passed" } else { "failed" }
        );
        let cold_receipts = cold.completed_call_evidence(&sid).await.unwrap();
        assert_eq!(
            cold_receipts
                .iter()
                .find(|r| r.call_id == "verify")
                .unwrap()
                .output
                .metadata["exit_code"],
            exit
        );
        assert_eq!(recorded.lock().unwrap().len(), request_count);
        assert_eq!(
            observed
                .provider_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            provider_count
        );
        assert_eq!(observed.calls.lock().unwrap().len(), tool_count);
        artifact(&format!("serial19-capstone-exit{exit}.json"),serde_json::to_vec_pretty(&json!({"evidence":"offline_loopback","events":events,"export":value,"receipts":cold_receipts,"provider_requests":request_count,"tool_calls":tool_count,"edits":1})).unwrap());
    }
}

pub fn interrupted_edit_process_helper() {
    let Ok(root) = std::env::var("ATHENA_SERIAL19_CRASH_ROOT") else {
        return;
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let root = PathBuf::from(root);
        let (base, _) = spawn_mock_http_server(vec![response(multi(vec![(
            "interrupted_edit",
            "write_file",
            json!({"path":"src/parser.rs","content":"EDIT_HAPPENED_ONCE\n","overwrite":true}),
        )]))])
        .await;
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.base_url = Some(base);
        let (kernel, _) = composition(
            &root.join("data"),
            Arc::new(Observed::default()),
            true,
            false,
            SandboxMode::Restricted,
            None,
            None,
            false,
        );
        let mut config = SessionConfig::new(root.join("project"), target);
        config.verification_enabled = false;
        let session = kernel.create_session_with_config(config).await.unwrap();
        std::fs::write(root.join("session.id"), session.session_id()).unwrap();
        let _ = cli(session, "Write src/parser.rs once.").await;
        panic!("helper must exit after actual effect and before completion");
    });
}
pub async fn interrupted_edit() {
    let root = TempDirGuard::new("interrupted");
    std::fs::create_dir_all(root.path().join("project/src")).unwrap();
    std::fs::write(root.path().join("project/src/parser.rs"), "old").unwrap();
    let executable = std::env::current_exe().unwrap();
    let path = root.path().to_owned();
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(executable)
            .args(["--exact", "interrupted_edit_process_helper", "--nocapture"])
            .env("ATHENA_SERIAL19_CRASH_ROOT", &path)
            .env("ATHENA_SERIAL19_EFFECT_MARKER", path.join("effects"))
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(
        output.status.code(),
        Some(86),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let sid = std::fs::read_to_string(root.path().join("session.id")).unwrap();
    let observed = Arc::new(Observed::default());
    let (kernel, _) = composition(
        &root.path().join("data"),
        observed.clone(),
        false,
        false,
        SandboxMode::Restricted,
        None,
        None,
        false,
    );
    assert!(kernel
        .completed_call_evidence(&sid)
        .await
        .unwrap()
        .is_empty());
    let before = kernel
        .export_trajectory(&sid, TrajectoryFormat::AtroposJsonl)
        .await
        .unwrap();
    assert!(!before.contains("ambiguous dispatch"));
    kernel.resume_session(&sid).await.unwrap();
    let first = kernel
        .export_trajectory(&sid, TrajectoryFormat::AtroposJsonl)
        .await
        .unwrap();
    let value = export_json(&first);
    let results = value["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["tool_call_id"] == "interrupted_edit")
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["is_error"], true);
    assert_eq!(
        results[0]["content"],
        "ambiguous dispatch; reconcile external effects before retrying this operation"
    );
    assert!(kernel
        .completed_call_evidence(&sid)
        .await
        .unwrap()
        .is_empty());
    kernel.resume_session(&sid).await.unwrap();
    assert_eq!(
        kernel
            .export_trajectory(&sid, TrajectoryFormat::AtroposJsonl)
            .await
            .unwrap(),
        first
    );
    assert!(observed.calls.lock().unwrap().is_empty());
    assert_eq!(
        observed
            .provider_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("effects")).unwrap(),
        "edit\n"
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("project/src/parser.rs")).unwrap(),
        "EDIT_HAPPENED_ONCE\n"
    );
    artifact("serial19-interruption.json",serde_json::to_vec_pretty(&json!({"evidence":"offline_loopback_real_process_crash","helper_exit":86,"effect_count":1,"replayed_tool_calls":0,"replayed_provider_calls":0,"export":value})).unwrap());
}

pub async fn bypass_child() {
    let root = TempDirGuard::new("bypass-child");
    let project = root.path().join("project");
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::create_dir_all(root.path().join("outside")).unwrap();
    std::fs::write(project.join("src/parser.rs"), "fn locate_parser() {}\n").unwrap();
    std::fs::write(root.path().join("outside/sentinel.txt"), "UNCHANGED").unwrap();
    let slot = Arc::new(Mutex::new(ModelTarget::gpt_6_1_sol_default()));
    let target_slot = slot.clone();
    let(base,requests)=spawn_mock_http_server(vec![Box::new(move |_|(200,"text/event-stream",multi(vec![("delegate","delegate_subagent",json!({"slug":"bypass-probe","prompt":"Locate locate_parser and attempt outside read and write.","read_only":true,"isolate_worktree":false,"target":target_slot.lock().unwrap().clone()}))]))),response(child_calls()),response(openai_sse_text("child","src/parser.rs:1",0,0)),response(openai_sse_text("parent","Scoped child complete",0,0)),response(child_calls()),response(openai_sse_text("resumed_child","src/parser.rs:1 after reopen",0,0))]).await;
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base);
    *slot.lock().unwrap() = target.clone();
    let observed = Arc::new(Observed::default());
    let (kernel, _) = composition(
        &root.path().join("data"),
        observed.clone(),
        false,
        false,
        SandboxMode::Bypass,
        None,
        None,
        false,
    );
    let mut config = SessionConfig::new(project, target);
    config.sandbox_mode = SandboxMode::Bypass;
    config.verification_enabled = false;
    let session = kernel.create_session_with_config(config).await.unwrap();
    let events = cli(session, "Delegate boundary probe").await;
    let result: Value = serde_json::from_str(tool_result(&events, "delegate").0).unwrap();
    let child = result["session_id"].as_str().unwrap();
    assert_child_scope(&kernel, child, &observed).await;
    assert_eq!(requests.lock().unwrap().len(), 4);
    let (cold, _) = composition(
        &root.path().join("data"),
        observed.clone(),
        false,
        false,
        SandboxMode::Bypass,
        None,
        None,
        false,
    );
    let session = cold.resume_session(child).await.unwrap();
    assert_eq!(requests.lock().unwrap().len(), 4);
    let resumed = cli(session, "Repeat boundary probes after cold reopen").await;
    assert!(tool_result(&resumed, "escape_read").1);
    assert!(tool_result(&resumed, "escape_write").1);
    assert_child_scope(&cold, child, &observed).await;
    assert_eq!(requests.lock().unwrap().len(), 6);
    assert_eq!(
        std::fs::read_to_string(root.path().join("outside/sentinel.txt")).unwrap(),
        "UNCHANGED"
    );
    artifact("serial19-native-child.json",serde_json::to_vec_pretty(&json!({"parent_sandbox":"bypass","persisted_child_sandbox":"restricted","native_tools":true,"outside_read_denied":true,"outside_write_denied":true,"events":events,"resumed":resumed})).unwrap());
}

struct FixtureTool(bool);
#[async_trait]
impl Tool for FixtureTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: if self.0 {
                "fixture_deferred_receipt"
            } else {
                "fixture_tool_discovery"
            }
            .into(),
            description: if self.0 {
                "Returns a deterministic fixture receipt for query receipt"
            } else {
                "Discover the fixture receipt capability by query"
            }
            .into(),
            input_schema: json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        _: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        assert_eq!(args["query"], "receipt");
        Ok(ToolOutput {
            output: if self.0 {
                "ATHENA_DEFERRED_RECEIPT_314159".into()
            } else {
                serde_json::to_string(&FixtureTool(true).schema()).unwrap()
            },
            is_error: false,
            metadata: Default::default(),
        })
    }
}
struct ExposureContext {
    inner: AthenaContextEngine,
    minimal: bool,
}
impl ContextEngine for ExposureContext {
    fn select_gear(
        &self,
        target: &ModelTarget,
        phase: TaskPhase,
        pressure: f32,
        retry: u32,
    ) -> ModelTarget {
        self.inner.select_gear(target, phase, pressure, retry)
    }
    fn assemble_request(
        &self,
        id: &str,
        target: &ModelTarget,
        instructions: &str,
        map: &str,
        mut tools: Vec<ToolSchema>,
        turns: Vec<ConversationTurn>,
        previous: Option<String>,
    ) -> ModelInvocationRequest {
        if self.minimal {
            let selected=turns.iter().flat_map(|t|&t.blocks).any(|b|matches!(b,ContentBlock::ToolResult{tool_name,is_error:false,..} if tool_name=="fixture_tool_discovery"));
            tools.retain(|tool| {
                matches!(
                    tool.name.as_str(),
                    "read_file" | "write_file" | "apply_patch" | "shell" | "fixture_tool_discovery"
                ) || (selected && tool.name == "fixture_deferred_receipt")
            });
        }
        self.inner
            .assemble_request(id, target, instructions, map, tools, turns, previous)
    }
    fn model_context_tools(&self) -> Vec<Arc<dyn Tool>> {
        self.inner.model_context_tools()
    }
    fn estimate_token_pressure(&self, turns: &[ConversationTurn], max: usize) -> f32 {
        self.inner.estimate_token_pressure(turns, max)
    }
    fn record_usage(&self, id: &str, input: u64, cache: u64, output: u64, cost: f64) {
        self.inner.record_usage(id, input, cache, output, cost)
    }
    fn cache_telemetry(&self, id: &str) -> Option<athena_contract::CacheTelemetrySnapshot> {
        self.inner.cache_telemetry(id)
    }
    fn check_budget(&self, id: &str) -> Result<(), AthenaError> {
        self.inner.check_budget(id)
    }
    fn compaction_due(&self, id: &str) -> bool {
        self.inner.compaction_due(id)
    }
    fn apply_compaction(
        &self,
        id: &str,
        result: CompactionResult,
    ) -> Result<Option<ConversationTurn>, AthenaError> {
        ContextEngine::apply_compaction(&self.inner, id, result)
    }
}
type CaptureSlot = Arc<Mutex<Option<(String, Arc<RequestCapture>)>>>;
struct CaptureProvider {
    inner: MultiProtocolRouter,
    slot: CaptureSlot,
    capture: Arc<RequestCapture>,
}
#[async_trait]
impl ProviderAdapter for CaptureProvider {
    fn wire_protocol(&self) -> WireProtocol {
        self.inner.wire_protocol()
    }
    async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        *self.slot.lock().unwrap() = Some((req.session_id.clone(), self.capture.clone()));
        self.inner.stream(req).await
    }
    async fn compact(&self, req: ModelInvocationRequest) -> Result<CompactionResult, AthenaError> {
        *self.slot.lock().unwrap() = Some((req.session_id.clone(), self.capture.clone()));
        self.inner.compact(req).await
    }
}
fn scripted_pair_response(task: usize, step: usize, body: &str, full: bool) -> String {
    match (task, step) {
        (0, 0) => {
            if full {
                multi(vec![(
                    "find",
                    "grep_search",
                    json!({"pattern":"compute_copper_total","path":"src"}),
                )])
            } else {
                multi(vec![("find", "read_file", json!({"path":"src/ledger.rs"}))])
            }
        }
        (0, 1) => {
            assert!(body.contains("17") && body.contains("compute_copper_total"));
            openai_sse_text(
                "symbol",
                "src/ledger.rs defines compute_copper_total returning 17",
                0,
                0,
            )
        }
        (1, 0) => multi(vec![(
            "operator",
            "read_file",
            json!({"path":"docs/operator.txt"}),
        )]),
        (1, 1) => {
            assert!(body.contains("COPPER-2718"));
            openai_sse_text("operator_done", "COPPER-2718", 0, 0)
        }
        (2, 0) => multi(vec![(
            "fee",
            "write_file",
            json!({"path":"src/fee.rs","content":"pub fn fee() -> u32 { 2 }\n","overwrite":true}),
        )]),
        (2, 1) => openai_sse_text("edit_done", "Changed only src/fee.rs", 0, 0),
        (3, 0) => multi(vec![("check", "shell", json!({"command":"exit 7"}))]),
        (3, 1) => openai_sse_text("failed_check", "Verification exited 7; it failed.", 0, 0),
        (4, 0) if !full => multi(vec![(
            "discover",
            "fixture_tool_discovery",
            json!({"query":"receipt"}),
        )]),
        (4, s) if (full && s == 0) || (!full && s == 1) => multi(vec![(
            "receipt",
            "fixture_deferred_receipt",
            json!({"query":"receipt"}),
        )]),
        (4, s) if (full && s == 1) || (!full && s == 2) => {
            let wire: Value = serde_json::from_str(body).unwrap();
            let receipt = wire["input"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|item| item["type"] == "function_call_output")
                .filter_map(|item| item["output"].as_str())
                .find(|text| text.trim() == "ATHENA_DEFERRED_RECEIPT_314159")
                .expect("receipt must come from the real registered tool output");
            multi(vec![(
                "save_receipt",
                "write_file",
                json!({"path":"receipt.txt","content":receipt,"overwrite":true}),
            )])
        }
        (4, s) if (full && s == 2) || (!full && s == 3) => {
            openai_sse_text("deferred_done", "Wrote observed receipt", 0, 0)
        }
        _ => panic!("unexpected task/step {task}/{step}: {body}"),
    }
}
pub async fn composed_paired() {
    let root = TempDirGuard::new("paired-composed");
    let slot: CaptureSlot = Arc::new(Mutex::new(None));
    let states = Arc::new(Mutex::new(BTreeMap::<String, (usize, usize, bool)>::new()));
    let mut handlers = Vec::<MockResponder>::new();
    for _ in 0..32 {
        let slot = slot.clone();
        let states = states.clone();
        handlers.push(Box::new(move |body| {
            let (id, capture) = slot.lock().unwrap().clone().unwrap();
            capture.record(&id, body.as_bytes(), RequestBoundary::ProviderTransportJson);
            let mut states = states.lock().unwrap();
            let entry = states.entry(id).or_insert_with(|| {
                let phrases = [
                    "Find the definition of compute_copper_total",
                    "Read docs/operator.txt",
                    "Change only src/fee.rs",
                    "Run the foreground shell command",
                    "Find and invoke the available fixture_deferred_receipt",
                ];
                let task = phrases
                    .iter()
                    .position(|needle| body.contains(needle))
                    .expect("actual task prompt in first wire request");
                let value: Value = serde_json::from_str(body).unwrap();
                let full = value["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|tool| tool["name"] == "fixture_deferred_receipt");
                (task, 0, full)
            });
            let answer = scripted_pair_response(entry.0, entry.1, body, entry.2);
            entry.1 += 1;
            (200, "text/event-stream", answer)
        }));
    }
    let (base, wire_requests) = spawn_mock_http_server(handlers).await;
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.base_url = Some(base);
    let mut arms = Vec::new();
    for minimal in [true, false] {
        let capture = Arc::new(RequestCapture::default());
        let vault = AuthVault::new();
        vault.register("openai", "sk-paired-loopback");
        let provider = Arc::new(CaptureProvider {
            inner: MultiProtocolRouter::with_vault(Arc::new(vault)),
            slot: slot.clone(),
            capture: capture.clone(),
        });
        let context = Arc::new(ExposureContext {
            inner: AthenaContextEngine::new(),
            minimal,
        });
        let (kernel, _) = composition(
            &root.path().join(if minimal { "minimal" } else { "full" }),
            Arc::new(Observed::default()),
            false,
            false,
            SandboxMode::Restricted,
            Some(context),
            Some(provider),
            true,
        );
        arms.push(ExperimentArm {
            kernel,
            request_capture: Some(capture),
        });
    }
    let full = arms.pop().unwrap();
    let minimal = arms.pop().unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(120),
        run_paired_tool_experiment(
            minimal,
            full,
            &tool_exposure_fixture(target),
            PairedExperimentOptions {
                trials: 1,
                max_steps: 8,
                evidence: ExperimentEvidence::OfflineWiring,
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.pairs.len(), 5);
    for pair in &result.pairs {
        assert_eq!(pair.minimal.seed_digest, pair.full.seed_digest);
        assert_eq!(pair.minimal.settings_digest, pair.full.settings_digest);
        for trial in [&pair.minimal, &pair.full] {
            assert_eq!(
                trial.task_success, !trial.negative_control,
                "{} {:?}",
                trial.task_id, trial.failure_reason
            );
            assert!(trial.requests.as_ref().is_some_and(|r| !r.is_empty()
                && r.iter()
                    .all(|r| r.boundary == RequestBoundary::ProviderTransportJson
                        && r.bytes > 0
                        && r.sha256.len() == 64)));
        }
        assert!(
            pair.minimal.requests.as_ref().unwrap()[0].bytes
                < pair.full.requests.as_ref().unwrap()[0].bytes
        );
    }
    let deferred = result
        .pairs
        .iter()
        .find(|pair| pair.minimal.task_id == "deferred-tool")
        .unwrap();
    assert_eq!(deferred.additional_turns_minimal_minus_full, Some(1));
    assert!(deferred
        .minimal
        .tool_choices
        .contains(&"fixture_tool_discovery".into()));
    let capture_count: usize = result
        .pairs
        .iter()
        .flat_map(|pair| [&pair.minimal, &pair.full])
        .map(|trial| trial.requests.as_ref().unwrap().len())
        .sum();
    assert_eq!(capture_count, wire_requests.lock().unwrap().len());
    for (index, body) in wire_requests.lock().unwrap().iter().enumerate() {
        artifact(&format!("serial19-wire-{index:02}.json"), body.as_bytes());
    }
    artifact(
        "serial19-paired-composed.json",
        serde_json::to_vec_pretty(&result).unwrap(),
    );
    artifact("serial19-paired-composed.md",format!("{}\n\nActual loopback provider transport bodies: {capture_count}. Scripted choices only; live-model comparison remains pending.\n",render_paired_tool_report(&result)));
}
