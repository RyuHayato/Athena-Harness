use std::{path::PathBuf, sync::{Arc, Mutex}};
use async_trait::async_trait;
use athena_cli::{CliArgs, OutputFormat, commands, config::AthenaConfig, run_headless, tui::{self, state::{Action, SegmentKind, TuiState, slash_command}}};
use athena_contract::*;
use chrono::Utc;
use clap::Parser;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use futures::stream;
use serde_json::Value;
use tempfile::TempDir;

struct Session { target: Mutex<ModelTarget>, prompts: Mutex<Vec<String>>, approvals: Mutex<Vec<(String, ApprovalDecision)>> }
impl Session { fn new() -> Self { Self { target: Mutex::new(ModelTarget::gpt_6_1_sol_default()), prompts: Mutex::new(Vec::new()), approvals: Mutex::new(Vec::new()) } } }
fn delta(delta: StreamDelta) -> HarnessEvent { HarnessEvent::StreamDelta { session_id: "test-session".into(), delta, timestamp: Utc::now() } }
#[async_trait]
impl HarnessSession for Session {
    fn session_id(&self) -> &str { "test-session" }
    fn current_target(&self) -> ModelTarget { self.target.lock().unwrap().clone() }
    async fn submit_prompt(&self, prompt: String, _: TaskPhase) -> Result<EventStream, AthenaError> {
        self.prompts.lock().unwrap().push(prompt);
        Ok(Box::pin(stream::iter(vec![
            Ok(delta(StreamDelta::TextDelta { delta: "Hello".into() })),
            Ok(delta(StreamDelta::TextDelta { delta: " world\n".into() })),
            Ok(delta(StreamDelta::Usage { input_tokens: 100, output_tokens: 3, cached_input_tokens: 80, cost_usd: 0.001 })),
        ])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok("sha".into()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok("fork".into()) }
    async fn resolve_approval(&self, id: &str, decision: ApprovalDecision) -> Result<(), AthenaError> { self.approvals.lock().unwrap().push((id.into(), decision)); Ok(()) }
    async fn switch_model(&self, target: ModelTarget) -> Result<(), AthenaError> { *self.target.lock().unwrap() = target; Ok(()) }
}
struct Kernel { session: Arc<Session>, created: Mutex<Vec<(PathBuf, ModelTarget)>>, resumed: Mutex<Vec<String>> }
#[async_trait]
impl HarnessKernel for Kernel {
    async fn create_session(&self, cwd: PathBuf, target: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { self.created.lock().unwrap().push((cwd, target.clone())); self.session.switch_model(target).await?; Ok(self.session.clone()) }
    async fn resume_session(&self, id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { self.resumed.lock().unwrap().push(id.into()); Ok(self.session.clone()) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(vec![]) }
}
fn state() -> TuiState { TuiState::new(ModelTarget::gpt_6_1_sol_default(), PathBuf::from("project"), None, "s".into()) }
fn request(prefix: Option<&str>) -> ApprovalRequest { ApprovalRequest { id: "approval".into(), session_id: "s".into(), tool_name: "shell".into(), summary: "Run tests?".into(), command_or_path: "cargo test".into(), prefix_rule_candidate: prefix.map(str::to_owned), created_at: Utc::now() } }

#[test]
fn parses_agy_flags_and_subcommands() {
    let args = CliArgs::try_parse_from(["athena", "--print", "say hi", "--output-format", "stream-json", "--model", "gpt-6.1-sol", "--effort", "max", "--tier", "fast", "--resume", "session"]).unwrap();
    assert_eq!(args.prompt.as_deref(), Some("say hi")); assert_eq!(args.output_format, OutputFormat::StreamJson); assert_eq!(args.effort.as_deref(), Some("max"));
    for argv in [vec!["athena", "mcp", "serve"], vec!["athena", "acp", "serve"], vec!["athena", "sessions", "search", "rust"], vec!["athena", "doctor", "--output-format", "json"], vec!["athena", "plugin", "validate", "plugin"], vec!["athena", "plugin", "hook", "stop"], vec!["athena", "telemetry"], vec!["athena", "gateway", "serve", "--bind", "127.0.0.1:7878", "--token-env", "TOKEN"], vec!["athena", "cron", "add", "--name", "daily", "--schedule", "*/15 * * * *", "--prompt", "run checks"], vec!["athena", "models", "list"], vec!["athena", "models", "discover", "--base-url", "http://localhost:8000"], vec!["athena", "export", "s1", "--format", "markdown", "--output", "out.md"], vec!["athena", "export", "s1", "--format", "atropos"], vec!["athena", "export", "s1", "--format", "openhands"], vec!["athena", "swarm", "--spec-file", "tasks.json", "--max-concurrency", "5"]] { assert!(CliArgs::try_parse_from(argv).is_ok()); }
    assert_eq!(CliArgs::try_parse_from(["athena", "-w"]).unwrap().worktree.as_deref(), Some("auto"));
    assert!(CliArgs::try_parse_from(["athena", "--effort", "extreme"]).is_err());
    assert!(CliArgs::try_parse_from(["athena", "--tier", "priority"]).is_err());
    assert!(CliArgs::try_parse_from(["athena"]).unwrap().prompt.is_none());
}
#[tokio::test]
async fn prompt_stream_json_is_one_pure_event_per_line() {
    let args = CliArgs::try_parse_from(["athena", "-p", "say hi", "--output-format", "stream-json"]).unwrap();
    let session = Arc::new(Session::new()); let mut output = Vec::new();
    run_headless(session.clone(), args.prompt.unwrap(), args.output_format, &mut output).await.unwrap();
    let text = String::from_utf8(output).unwrap(); let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 3);
    for line in lines { assert!(serde_json::from_str::<HarnessEvent>(line).is_ok()); }
    assert_eq!(*session.prompts.lock().unwrap(), vec!["say hi".to_string()]);
}
#[tokio::test]
async fn json_is_single_document_and_text_is_only_assistant_text() {
    let session = Arc::new(Session::new()); let mut output = Vec::new();
    run_headless(session.clone(), "hello".into(), OutputFormat::Json, &mut output).await.unwrap();
    let value: Value = serde_json::from_slice(&output).unwrap(); assert_eq!(value["result"], "Hello world\n"); assert_eq!(value["events"].as_array().unwrap().len(), 3);
    output.clear(); run_headless(session, "hello".into(), OutputFormat::Text, &mut output).await.unwrap();
    assert_eq!(output, b"Hello world\n");
}
#[tokio::test]
async fn resume_gear_override_preserves_model_profile() {
    let temp = TempDir::new().unwrap();
    let session = Arc::new(Session::new()); let mut original = session.current_target(); original.model_id = "custom-resumed".into(); original.provider_id = "custom".into(); session.switch_model(original).await.unwrap();
    let kernel = Arc::new(Kernel { session: session.clone(), created: Mutex::new(Vec::new()), resumed: Mutex::new(Vec::new()) });
    let args = CliArgs::try_parse_from(["athena", "-C", temp.path().to_str().unwrap(), "--resume", "saved", "--effort", "max", "-p", "resume"]).unwrap();
    athena_cli::run(args, kernel.clone(), Arc::new(athena_protocols::AthenaProtocolHub::new())).await.unwrap();
    assert_eq!(session.current_target().model_id, "custom-resumed"); assert_eq!(session.current_target().reasoning_effort, Some(ReasoningEffort::Max));
    assert!(kernel.created.lock().unwrap().is_empty()); assert_eq!(*kernel.resumed.lock().unwrap(), vec!["saved".to_string()]);
}
#[test]
fn config_defaults_and_layering_do_not_drift() {
    let temp = TempDir::new().unwrap(); let root = temp.path().join("repo"); let child = root.join("src"); std::fs::create_dir_all(root.join(".git")).unwrap(); std::fs::create_dir_all(&child).unwrap();
    let user = temp.path().join("user.toml"); std::fs::write(&user, "effort = 'medium'\ntier = 'flex'\n").unwrap();
    std::fs::write(root.join("athena.toml"), "tier = 'fast'\nverification = false\n").unwrap();
    std::fs::write(child.join("athena.toml"), "effort = 'max'\n").unwrap();
    let config = AthenaConfig::load_paths(&child, Some(&user)).unwrap();
    assert_eq!(config.effort, ReasoningEffort::Max); assert_eq!(config.tier, ServiceTier::Fast); assert!(!config.verification);
    assert_eq!(config.target(None).unwrap().model_id, "gpt-6.1-sol");
    assert_eq!(config.target(Some("anthropic")).unwrap().wire_protocol, WireProtocol::AnthropicMessages);
    assert_eq!(config.target(Some("custom")).unwrap().wire_protocol, WireProtocol::OpenaiChatCompletions);
    std::fs::write(child.join("athena.toml"), "effrots = 'low'\n").unwrap(); assert!(AthenaConfig::load_paths(&child, Some(&user)).is_err());
}
#[test]
fn reducer_coalesces_thousands_of_deltas_without_rendering() {
    let mut state = state();
    for _ in 0..10_000 { state.reduce(delta(StreamDelta::TextDelta { delta: "x".into() })); }
    assert_eq!(state.events_reduced, 10_000); assert_eq!(state.frames_drawn, 0); assert_eq!(state.transcript.len(), 1); assert_eq!(state.transcript[0].text.len(), 10_000);
    state.frame_rendered(); assert!(!state.dirty); assert_eq!(state.frames_drawn, 1);
    state.reduce(delta(StreamDelta::Usage { input_tokens: 200, output_tokens: 10, cached_input_tokens: 150, cost_usd: 0.02 }));
    assert_eq!(state.cache_hit_percent(), 75.0); assert_eq!(state.output_tokens, 10); assert_eq!(state.cost_usd, 0.02); assert!(state.dirty);
    assert_eq!(tui::FRAME_INTERVAL.as_millis(), 16);
}
#[test]
fn slash_dispatch_and_multiline_composer() {
    assert_eq!(slash_command("/model custom").unwrap(), Action::Model("custom".into()));
    assert_eq!(slash_command("/gear max ultrafast").unwrap(), Action::Gear("max".into(), Some("ultrafast".into())));
    assert_eq!(slash_command("/worktree").unwrap(), Action::Worktree("auto".into()));
    for command in ["/undo", "/fork t", "/approvals", "/skills", "/search task", "/help", "/exit"] { assert!(slash_command(command).is_ok()); }
    for command in ["/model", "/gear awful", "/unknown"] { assert!(slash_command(command).is_err()); }
    let mut state = state(); state.composer = "first".into();
    state.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::ALT)); state.composer.push_str("second");
    assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)), Some(Action::Submit("first\nsecond".into())));
    assert!(state.composer.is_empty());
    state.handle_key(KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)); assert!(state.thinking_visible);
    assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)), Some(Action::Interrupt));
}
#[test]
fn approval_keybindings_require_a_real_prefix() {
    let mut state = state(); state.reduce(HarnessEvent::ApprovalQueued { request: request(Some("cargo test")), timestamp: Utc::now() });
    assert_eq!(state.pending_approvals.len(), 1);
    for (key, decision) in [('y', ApprovalDecision::AllowOnce), ('p', ApprovalDecision::AllowPrefix { prefix: "cargo test".into() }), ('n', ApprovalDecision::Deny { feedback: None })] {
        assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE)), Some(Action::Approve("approval".into(), decision)));
    }
    state.pending_approvals[0].prefix_rule_candidate = None; assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::NONE)), None);
    state.reduce(HarnessEvent::ApprovalResolved { request_id: "approval".into(), decision: ApprovalDecision::AllowOnce, timestamp: Utc::now() }); assert!(state.pending_approvals.is_empty());
}
#[test]
fn tui_renders_status_thinking_diff_and_approval() {
    let mut state = state(); state.push(SegmentKind::Thinking, "private reasoning summary"); state.push(SegmentKind::Diff, "+added\n-removed");
    state.pending_approvals.push_back(request(None));
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(110, 30)).unwrap();
    terminal.draw(|f| tui::render(f, &state)).unwrap();
    let snapshot: String = terminal.backend().buffer().content.iter().map(|cell| cell.symbol()).collect();
    assert!(snapshot.contains("gpt-6.1-sol")); assert!(snapshot.contains("collapsed")); assert!(!snapshot.contains("private reasoning summary")); assert!(snapshot.contains("Allow Once"));
}
#[test]
fn validates_native_plugin_bundle() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../antigravity-plugin");
    let report = commands::validate_plugin(&root).unwrap(); assert_eq!(report.name, "athena-harness"); assert_eq!(report.components.len(), 9);
    assert!(report.components.contains(&"eval skill".to_string()));
    assert_eq!(commands::hook_output("stop").unwrap()["decision"], "stop"); assert!(commands::hook_output("session-start").unwrap()["injectSteps"].is_array());
}

#[test]
fn wave2_doctor_marks_path_probes_as_optional_information() {
    let temp = TempDir::new().unwrap();
    let diagnostics = athena_cli::config::doctor(temp.path());
    assert!(diagnostics.iter().filter(|item| item.name.starts_with("optional:")).all(|item| !item.required && item.ok));
    assert!(diagnostics.iter().any(|item| item.name == "workspace" && item.required));
}

#[test]
fn tui_tracks_checkpoints_and_new_inspector_commands() {
    let mut state = state();
    state.reduce(HarnessEvent::CheckpointCreated { session_id: "s".into(), shadow_commit_sha: "0123456789abcdef".into(), turn_id: "turn-1".into(), timestamp: Utc::now() });
    state.reduce(HarnessEvent::CheckpointCreated { session_id: "s".into(), shadow_commit_sha: "fedcba9876543210".into(), turn_id: "turn-2".into(), timestamp: Utc::now() });
    assert_eq!(state.checkpoints.len(), 2);
    assert_eq!(slash_command("/swarm").unwrap(), Action::Swarm);
    assert_eq!(slash_command("/export markdown").unwrap(), Action::Export("markdown".into()));
    assert_eq!(slash_command("/models").unwrap(), Action::Models);
    assert_eq!(slash_command("/cron").unwrap(), Action::Cron);
    assert_eq!(slash_command("/gateway").unwrap(), Action::Gateway);
    assert_eq!(slash_command("/compact").unwrap(), Action::Compact);
    assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL)), Some(Action::Inspector));
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(110, 30)).unwrap();
    state.inspector_visible = true; terminal.draw(|f| tui::render(f, &state)).unwrap();
    let snapshot: String = terminal.backend().buffer().content.iter().map(|cell| cell.symbol()).collect();
    assert!(snapshot.contains("Checkpoints 2")); assert!(snapshot.contains("Swarm & Checkpoints")); assert!(snapshot.contains("01234567"));
}
#[tokio::test]
async fn telemetry_has_bounded_object_json_input() {
    commands::telemetry(&b"{\"event\":\"start\"}\n\n{\"event\":\"stop\"}\n"[..]).await.unwrap();
    assert!(commands::telemetry(&b"[]\n"[..]).await.is_err()); assert!(commands::telemetry(&b"not-json\n"[..]).await.is_err());
    assert!(commands::telemetry(vec![b'x'; 1024 * 1024 + 2].as_slice()).await.is_err());
}
#[tokio::test]
async fn worktree_rejects_traversal_and_uses_isolated_temp_repo() {
    let temp = TempDir::new().unwrap(); let repo = temp.path().join("repo"); std::fs::create_dir(&repo).unwrap();
    assert!(commands::create_worktree(&repo, "../escape").await.is_err());
    for args in [vec!["init"], vec!["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "--allow-empty", "-m", "initial"]] {
        let out = tokio::process::Command::new("git").args(args).current_dir(&repo).stdin(std::process::Stdio::null()).kill_on_drop(true).output().await.unwrap(); assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    }
    let worktree = commands::create_worktree(&repo, "test-task").await.unwrap(); assert!(worktree.join(".git").is_file()); assert!(worktree.starts_with(athena_protocols::paths::normalize_canonical_path(temp.path()).unwrap()));
}

struct Wave2Kernel {
    session: Arc<Session>,
    swarms: Mutex<Vec<(Vec<SubagentSpec>, usize)>>,
    exports: Mutex<Vec<(String, TrajectoryFormat)>>,
    discoveries: Mutex<Vec<Option<String>>>,
}
#[async_trait]
impl HarnessKernel for Wave2Kernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(self.session.clone()) }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(self.session.clone()) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
    async fn run_swarm(&self, _: PathBuf, specs: Vec<SubagentSpec>, max_concurrency: usize) -> Result<Vec<SubagentResult>, AthenaError> {
        self.swarms.lock().unwrap().push((specs.clone(), max_concurrency));
        Ok(specs.into_iter().map(|spec| SubagentResult { slug: spec.slug, session_id: "child".into(), worktree_path: None, branch: None, final_response: "done".into(), diff_summary: "clean".into(), succeeded: true, error: None }).collect())
    }
    async fn export_trajectory(&self, _: &str, _: TrajectoryFormat) -> Result<String, AthenaError> {
        Ok("raw audit data\n".into())
    }
    async fn export_trajectory_redacted(&self, session_id: &str, format: TrajectoryFormat) -> Result<String, AthenaError> {
        self.exports.lock().unwrap().push((session_id.into(), format)); Ok("trajectory body\n".into())
    }
    async fn discover_models(&self, base_url: Option<&str>) -> Result<Vec<DiscoveredModel>, AthenaError> {
        self.discoveries.lock().unwrap().push(base_url.map(str::to_owned));
        Ok(vec![DiscoveredModel { provider_id: "mock".into(), model_id: "mock-model".into(), wire_protocol: WireProtocol::OpenaiResponses, context_window: Some(1000), supports_tools: Some(true) }])
    }
}

#[tokio::test]
async fn wave2_commands_execute_swarm_export_discovery_and_cron_due_run() {
    let temp = TempDir::new().unwrap();
    let session = Arc::new(Session::new());
    let kernel = Arc::new(Wave2Kernel { session: session.clone(), swarms: Mutex::new(Vec::new()), exports: Mutex::new(Vec::new()), discoveries: Mutex::new(Vec::new()) });
    let kernel_dyn: Arc<dyn HarnessKernel> = kernel.clone();
    let cwd = temp.path();
    let spec = SubagentSpec { slug: "worker".into(), prompt: "implement task".into(), phase: TaskPhase::Implement, target: None, isolate_worktree: true, read_only: false };
    let spec_path = cwd.join("specs.json"); std::fs::write(&spec_path, serde_json::to_vec(&vec![spec]).unwrap()).unwrap();
    commands::run(commands::Command::Swarm { spec_file: spec_path.clone(), max_concurrency: 2 }, kernel_dyn.clone(), cwd, OutputFormat::Json).await.unwrap();
    assert_eq!(kernel.swarms.lock().unwrap()[0].0[0].slug, "worker"); assert_eq!(kernel.swarms.lock().unwrap()[0].1, 2);
    let trajectory_path = cwd.join("out.md");
    commands::run(commands::Command::Export { session_id: "session-9".into(), format: commands::ExportFormat::Markdown, output: Some(trajectory_path.clone()), raw: false }, kernel_dyn.clone(), cwd, OutputFormat::Text).await.unwrap();
    assert_eq!(std::fs::read_to_string(&trajectory_path).unwrap(), "trajectory body\n");
    commands::run(commands::Command::Export { session_id: "session-9".into(), format: commands::ExportFormat::Markdown, output: Some(trajectory_path.clone()), raw: true }, kernel_dyn.clone(), cwd, OutputFormat::Text).await.unwrap();
    assert_eq!(std::fs::read_to_string(trajectory_path).unwrap(), "raw audit data\n");
    commands::run(commands::Command::Models { command: commands::ModelsCommand::Discover { base_url: Some("http://mock.local".into()) } }, kernel_dyn.clone(), cwd, OutputFormat::Json).await.unwrap();
    assert_eq!(kernel.discoveries.lock().unwrap().as_slice(), &[Some("http://mock.local".into())]);

    commands::run(commands::Command::Cron { command: commands::CronCommand::Add { name: "daily checks".into(), schedule: "* * * * *".into(), prompt: "run checks".into(), cwd: PathBuf::from("."), model: None, notify_channel: None } }, kernel_dyn.clone(), cwd, OutputFormat::Json).await.unwrap();
    let jobs_path = cwd.join(".agents/cron_jobs.json");
    let mut jobs: serde_json::Value = serde_json::from_slice(&std::fs::read(&jobs_path).unwrap()).unwrap();
    jobs["jobs"][0]["created_at"] = serde_json::to_value(Utc::now() - chrono::Duration::minutes(2)).unwrap();
    std::fs::write(&jobs_path, serde_json::to_vec(&jobs).unwrap()).unwrap();
    commands::run(commands::Command::Cron { command: commands::CronCommand::RunDue }, kernel_dyn, cwd, OutputFormat::Json).await.unwrap();
    assert_eq!(session.prompts.lock().unwrap().last().unwrap(), "run checks");
}
