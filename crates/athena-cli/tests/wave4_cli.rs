//! Wave-4 CLI coverage: headless `-p` approval auto-deny & `--yolo`, profile
//! token limits & protocol inference, doctor checks, cron serve + gateway
//! loopback guard, and TUI safety/UX polish.
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use athena_cli::{
    commands,
    config::AthenaConfig,
    run_headless, run_headless_with_policy,
    tui::{
        self,
        state::{slash_command, Action, SegmentKind, TuiState, SLASH_COMMANDS},
    },
    ApprovalModeArg, CliArgs, OutputFormat,
};
use athena_contract::*;
use chrono::Utc;
use clap::Parser;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use futures::stream;
use tempfile::TempDir;

struct ApprovalSession {
    approvals: Arc<Mutex<Vec<(String, ApprovalDecision)>>>,
}

impl ApprovalSession {
    fn new() -> Self {
        Self {
            approvals: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl HarnessSession for ApprovalSession {
    fn session_id(&self) -> &str {
        "headless-session"
    }
    fn current_target(&self) -> ModelTarget {
        ModelTarget::gpt_6_1_sol_default()
    }
    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        let approvals = self.approvals.clone();
        Ok(Box::pin(stream::unfold(0u8, move |step| {
            let approvals = approvals.clone();
            async move {
                match step {
                    0 => Some((
                        Ok(HarnessEvent::ApprovalQueued {
                            request: ApprovalRequest {
                                id: "req-1".into(),
                                session_id: "headless-session".into(),
                                tool_name: "shell".into(),
                                summary: "Run cargo test".into(),
                                command_or_path: "cargo test".into(),
                                prefix_rule_candidate: Some("cargo test".into()),
                                created_at: Utc::now(),
                            },
                            timestamp: Utc::now(),
                        }),
                        1,
                    )),
                    1 => {
                        let decision = approvals
                            .lock()
                            .unwrap()
                            .last()
                            .map(|(_, d)| match d {
                                ApprovalDecision::AllowOnce => "approved",
                                ApprovalDecision::AllowPrefix { .. } => "prefix",
                                ApprovalDecision::Deny { .. } => "denied",
                            })
                            .unwrap_or("unresolved");
                        Some((
                            Ok(HarnessEvent::StreamDelta {
                                session_id: "headless-session".into(),
                                delta: StreamDelta::TextDelta {
                                    delta: format!("outcome:{decision}"),
                                },
                                timestamp: Utc::now(),
                            }),
                            2,
                        ))
                    }
                    _ => None,
                }
            }
        })))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Ok("sha".into())
    }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> {
        Ok("fork".into())
    }
    async fn resolve_approval(&self, id: &str, decision: ApprovalDecision) -> Result<(), AthenaError> {
        self.approvals.lock().unwrap().push((id.into(), decision));
        Ok(())
    }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> {
        Ok(())
    }
}

struct BareKernel;
#[async_trait]
impl HarnessKernel for BareKernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(ApprovalSession::new()))
    }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(ApprovalSession::new()))
    }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

#[test]
fn parses_yolo_approval_mode_and_cron_serve_flags() {
    let yolo = CliArgs::try_parse_from(["athena", "-p", "hi", "--yolo"]).unwrap();
    assert!(yolo.yolo);
    let alias = CliArgs::try_parse_from(["athena", "-p", "hi", "--dangerously-bypass-approvals"]).unwrap();
    assert!(alias.yolo);
    let mode = CliArgs::try_parse_from(["athena", "-p", "hi", "--approval-mode", "auto"]).unwrap();
    assert_eq!(mode.approval_mode, Some(ApprovalModeArg::Auto));
    let deny = CliArgs::try_parse_from(["athena", "-p", "hi", "--approval-mode", "deny"]).unwrap();
    assert_eq!(deny.approval_mode, Some(ApprovalModeArg::Deny));

    let cron = CliArgs::try_parse_from(["athena", "cron", "serve", "--poll-secs", "15"]).unwrap();
    match cron.command {
        Some(commands::Command::Cron {
            command: commands::CronCommand::Serve { poll_secs },
        }) => assert_eq!(poll_secs, 15),
        other => panic!("expected cron serve, got {other:?}"),
    }
}

#[tokio::test]
async fn headless_auto_denies_by_default_and_approves_with_yolo_policy() {
    let denied_session = Arc::new(ApprovalSession::new());
    let mut out = Vec::new();
    run_headless(denied_session.clone(), "run tests".into(), OutputFormat::Text, &mut out)
        .await
        .unwrap();
    assert_eq!(String::from_utf8(out).unwrap(), "outcome:denied");
    {
        let approvals = denied_session.approvals.lock().unwrap();
        assert_eq!(approvals.len(), 1);
        assert_eq!(approvals[0].0, "req-1");
        assert!(matches!(
            &approvals[0].1,
            ApprovalDecision::Deny { feedback: Some(msg) } if msg.contains("--yolo")
        ));
    }

    let yolo_session = Arc::new(ApprovalSession::new());
    let mut out = Vec::new();
    run_headless_with_policy(
        yolo_session.clone(),
        "run tests".into(),
        OutputFormat::Text,
        &mut out,
        true,
    )
    .await
    .unwrap();
    assert_eq!(String::from_utf8(out).unwrap(), "outcome:approved");
    {
        let approvals = yolo_session.approvals.lock().unwrap();
        assert_eq!(approvals.len(), 1);
        assert_eq!(approvals[0].1, ApprovalDecision::AllowOnce);
    }
}

#[test]
fn config_profile_limits_and_model_inference_apply_protocol_defaults() {
    let temp = TempDir::new().unwrap();
    std::fs::create_dir(temp.path().join(".git")).unwrap();
    std::fs::write(
        temp.path().join("athena.toml"),
        r#"
fallback_chain = ["anthropic", "custom"]
discovery_urls = ["http://127.0.0.1:11434/v1/models"]
max_session_cost_usd = 2.5
max_session_tokens = 250000

[phase_overrides]
verify = "anthropic"

[profiles.custom_tuned]
provider = "anthropic"
model = "claude-opus-4-6"
protocol = "anthropic-messages"
max_context_tokens = 180000
max_output_tokens = 32768
api_key_env = "MY_CLAUDE_KEY"

[profiles.custom_tuned.custom_headers]
x-team = "harness"
"#,
    )
    .unwrap();
    let cfg = AthenaConfig::load_paths(temp.path(), None).unwrap();
    assert_eq!(cfg.fallback_chain, vec!["anthropic", "custom"]);
    assert_eq!(cfg.model_for_phase("verify"), "anthropic");
    assert_eq!(cfg.max_session_cost_usd, Some(2.5));
    assert_eq!(cfg.max_session_tokens, Some(250_000));

    let tuned = cfg.target(Some("custom_tuned")).unwrap();
    assert_eq!(tuned.max_context_tokens, 180_000);
    assert_eq!(tuned.max_output_tokens, 32_768);
    assert_eq!(tuned.custom_headers.get("x-team").map(String::as_str), Some("harness"));

    let raw_claude = cfg.target(Some("claude-sonnet-4-6")).unwrap();
    assert_eq!(raw_claude.provider_id, "anthropic");
    assert_eq!(raw_claude.wire_protocol, WireProtocol::AnthropicMessages);
    assert_eq!(raw_claude.max_context_tokens, 200_000);
    assert_eq!(raw_claude.max_output_tokens, 16_384);

    let custom = cfg.target(Some("custom")).unwrap();
    assert_eq!(custom.max_context_tokens, 128_000);
    assert_eq!(custom.max_output_tokens, 8_192);

    let agy = cfg.target(Some("agy")).unwrap();
    assert_eq!(agy.wire_protocol, WireProtocol::CliBridge);
    assert_eq!(agy.max_context_tokens, 128_000);
    assert_eq!(agy.max_output_tokens, 8_192);
}

#[test]
fn doctor_checks_athena_on_path_localhost_custom_and_cli_bridge() {
    let temp = TempDir::new().unwrap();
    std::fs::create_dir(temp.path().join(".git")).unwrap();
    std::fs::write(temp.path().join("athena.toml"), "model = 'custom'\n").unwrap();
    let diagnostics = athena_cli::config::doctor(temp.path());
    assert!(diagnostics.iter().any(|d| d.name == "optional:athena" && !d.required && d.ok));
    let creds = diagnostics.iter().find(|d| d.name == "credentials").unwrap();
    assert!(creds.ok, "localhost custom endpoint should not require an API key: {creds:?}");

    std::fs::write(temp.path().join("athena.toml"), "model = 'agy'\n").unwrap();
    let bridge_diag = athena_cli::config::doctor(temp.path());
    let creds = bridge_diag.iter().find(|d| d.name == "credentials").unwrap();
    assert!(
        creds.detail.contains("agy"),
        "CliBridge doctor should check the bridge binary rather than OPENAI_API_KEY: {creds:?}"
    );
    assert!(!creds.detail.contains("OPENAI_API_KEY"));
}

#[tokio::test]
async fn gateway_command_refuses_non_loopback_bind_without_token() {
    let temp = TempDir::new().unwrap();
    let err = commands::run(
        commands::Command::Gateway {
            command: commands::GatewayCommand::Serve {
                bind: "0.0.0.0:7878".into(),
                token_env: "ATHENA_TEST_UNSET_NON_LOOPBACK_TOKEN".into(),
            },
        },
        Arc::new(BareKernel),
        temp.path(),
        OutputFormat::Text,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("non-loopback"));
}

#[tokio::test]
async fn tui_composer_safety_alt_approvals_interrupt_denial_and_new_commands() {
    let mut state = TuiState::new(
        ModelTarget::gpt_6_1_sol_default(),
        PathBuf::from("project"),
        None,
        "s1".into(),
    );
    state.reduce(HarnessEvent::ApprovalQueued {
        request: ApprovalRequest {
            id: "a1".into(),
            session_id: "s1".into(),
            tool_name: "shell".into(),
            summary: "Run cargo test?".into(),
            command_or_path: "cargo test".into(),
            prefix_rule_candidate: Some("cargo test".into()),
            created_at: Utc::now(),
        },
        timestamp: Utc::now(),
    });

    // Non-empty composer: bare y/p/n type characters instead of approving/denying!
    state.composer = "pl".into();
    assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE)), None);
    assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::NONE)), None);
    assert_eq!(state.handle_key(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::NONE)), None);
    assert_eq!(state.composer, "plypn");

    // Alt+y/p/n still trigger approval even while composer has text.
    assert_eq!(
        state.handle_key(KeyEvent::new(KeyCode::Char('y'), KeyModifiers::ALT)),
        Some(Action::Approve("a1".into(), ApprovalDecision::AllowOnce))
    );
    assert_eq!(
        state.handle_key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::ALT)),
        Some(Action::Approve(
            "a1".into(),
            ApprovalDecision::AllowPrefix {
                prefix: "cargo test".into()
            }
        ))
    );
    assert_eq!(
        state.handle_key(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::ALT)),
        Some(Action::Approve("a1".into(), ApprovalDecision::Deny { feedback: None }))
    );

    // Delete, Ctrl+W, Ctrl+U editing.
    state.composer = "hello world!".into();
    state.handle_key(KeyEvent::new(KeyCode::Delete, KeyModifiers::NONE));
    assert_eq!(state.composer, "hello world");
    state.handle_key(KeyEvent::new(KeyCode::Char('w'), KeyModifiers::CONTROL));
    assert_eq!(state.composer, "hello ");
    state.handle_key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL));
    assert!(state.composer.is_empty());

    // Ctrl+C interrupts while busy and exits when idle.
    state.busy = true;
    assert_eq!(
        state.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
        Some(Action::Interrupt)
    );
    state.busy = false;
    assert_eq!(
        state.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
        Some(Action::Exit)
    );

    // Interrupt helper denies pending approvals and clears the queue.
    let session = Arc::new(ApprovalSession::new());
    let session_dyn: Arc<dyn HarnessSession> = session.clone();
    tui::deny_pending_approvals(&session_dyn, &mut state).await;
    assert!(state.pending_approvals.is_empty());
    assert_eq!(session.approvals.lock().unwrap().len(), 1);
    assert!(matches!(session.approvals.lock().unwrap()[0].1, ApprovalDecision::Deny { .. }));

    // New slash commands: /clear, /cost, /resume <id>, /quit.
    assert_eq!(slash_command("/clear").unwrap(), Action::Clear);
    assert_eq!(slash_command("/cost").unwrap(), Action::Cost);
    assert_eq!(slash_command("/resume sess-42").unwrap(), Action::Resume("sess-42".into()));
    assert!(slash_command("/resume").is_err());
    assert_eq!(slash_command("/quit").unwrap(), Action::Exit);
    for cmd in ["/clear", "/cost", "/resume", "/quit"] {
        assert!(SLASH_COMMANDS.contains(&cmd), "missing {cmd} in SLASH_COMMANDS");
    }

    // PageUp scroll clamping to actual rendered max scroll offset.
    state.push(SegmentKind::Text, "line 1\nline 2\nline 3\n");
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
    terminal.draw(|f| tui::render(f, &state)).unwrap();
    state.handle_key(KeyEvent::new(KeyCode::PageUp, KeyModifiers::NONE));
    assert_eq!(state.scroll, 0, "short transcript has max_scroll=0 so PageUp must stay clamped");
}
