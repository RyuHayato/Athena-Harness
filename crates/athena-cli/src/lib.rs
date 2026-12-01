//! Headless CLI and frame-coalesced terminal interface for Athena.

pub mod commands;
pub mod config;
pub mod tui;
pub mod verification;
mod clarification;
pub mod execution;

use std::{io::IsTerminal, path::PathBuf, sync::Arc};
use athena_contract::{ApprovalDecision, HarnessEvent, HarnessKernel, HarnessSession, SessionConfig, StreamDelta, TaskPhase};
use athena_protocols::{AthenaProtocolHub, paths::normalize_canonical_path};
use clap::{Parser, ValueEnum};
use futures::StreamExt;
use tokio::io::{AsyncWrite, AsyncWriteExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat { Text, Json, StreamJson }

pub const RESEARCH_GUARANTEE: &str = "Research session: inspect authorized sources and cite file lines or source references. The inspected workspace is read-only; shell, project hooks, compiler diagnostics and provider-native bridges are unavailable. Session data is stored outside the workspace.\n";

/// Headless approval policy for `-p` runs: unattended sessions cannot prompt a
/// human, so queued tool calls are either auto-approved or denied immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ApprovalModeArg { Auto, Deny }

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ExecutionBackendArg { Host, Isolated }

#[derive(Debug, Parser)]
#[command(name = "athena", version, about = "Athena AI Agent Harness")]
pub struct CliArgs {
    #[arg(short = 'p', long = "prompt", visible_alias = "print")]
    pub prompt: Option<String>,
    #[arg(long, value_enum, default_value_t = OutputFormat::Text, global = true)]
    pub output_format: OutputFormat,
    #[arg(short = 'm', long)]
    pub model: Option<String>,
    #[arg(long, value_parser = ["low", "medium", "high", "xhigh", "max"])]
    pub effort: Option<String>,
    #[arg(long, value_parser = ["flex", "standard", "fast", "ultrafast"])]
    pub tier: Option<String>,
    #[arg(long)]
    pub resume: Option<String>,
    /// Create an isolated Git worktree, optionally with a branch suffix.
    #[arg(short = 'w', long, num_args = 0..=1, default_missing_value = "auto")]
    pub worktree: Option<String>,
    #[arg(short = 'C', long)]
    pub cwd: Option<PathBuf>,
    /// Inspect authorized sources without changing the inspected workspace.
    /// Findings should cite file lines or source references. Session data must
    /// be stored outside the workspace; shell, hooks and native bridges are unavailable.
    #[arg(long)]
    pub research: bool,
    /// Select Host or isolated execution. Omission inherits a resumed session.
    #[arg(long, value_enum)]
    pub execution_backend: Option<ExecutionBackendArg>,
    /// Absolute external trusted JSON configuration; never read from athena.toml.
    #[arg(long, requires = "execution_backend")]
    pub isolated_config: Option<PathBuf>,
    /// Approve every queued tool call in headless `-p` runs without prompting.
    #[arg(long, visible_alias = "dangerously-bypass-approvals")]
    pub yolo: bool,
    /// Headless approval policy: auto approves queued tool calls, deny rejects them.
    #[arg(long, value_enum)]
    pub approval_mode: Option<ApprovalModeArg>,
    #[command(subcommand)]
    pub command: Option<commands::Command>,
}

impl CliArgs {
    /// Validate question-operation combinations before opening application stores.
    pub fn validate_question_command(&self) -> anyhow::Result<()> {
        if self.command.as_ref().and_then(commands::Command::persisted_session_id).is_some() {
            let operation = if matches!(self.command, Some(commands::Command::Execution { .. })) { "execution" } else { "questions" };
            anyhow::ensure!(self.prompt.is_none() && self.resume.is_none(), "{operation} cannot be combined with --prompt or --resume");
            anyhow::ensure!(self.worktree.is_none(), "{operation} cannot create a worktree");
            anyhow::ensure!(self.model.is_none() && self.effort.is_none() && self.tier.is_none(), "{operation} uses the persisted model configuration; model overrides are unavailable");
        }
        anyhow::ensure!(self.isolated_config.is_none() || self.execution_backend == Some(ExecutionBackendArg::Isolated), "--isolated-config requires --execution-backend isolated");
        if self.execution_backend == Some(ExecutionBackendArg::Isolated) {
            self.validate_isolated_entry()?;
        }
        Ok(())
    }
    pub fn validate_isolated_entry(&self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.research && self.worktree.is_none(), "isolated backend unavailable: research and worktree paths are unsupported");
        anyhow::ensure!(self.command.as_ref().is_none_or(|c| c.persisted_session_id().is_some()), "isolated backend unavailable: this subcommand is unsupported");
        anyhow::ensure!(self.prompt.is_some() || self.command.as_ref().is_some_and(|c| c.persisted_session_id().is_some()), "isolated backend unavailable: TUI is unsupported; use --prompt or execution/questions");
        Ok(())
    }
}

/// All diagnostics go to stderr, including when stdout is an MCP/ACP transport.
pub async fn run_from_env(kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>) -> anyhow::Result<()> {
    let args = parse_args_from_env();
    init_tracing();
    run(args, kernel, protocols).await
}

/// Parse before opening writable application stores (including for --help).
pub fn parse_args_from_env() -> CliArgs { CliArgs::parse() }

pub fn try_parse_args_from<I, T>(args: I) -> anyhow::Result<CliArgs>
where I: IntoIterator<Item = T>, T: Into<std::ffi::OsString> + Clone {
    Ok(CliArgs::try_parse_from(args)?)
}

/// All diagnostics remain on stderr, including machine-readable transports.
pub fn init_tracing() {
    let _ = tracing_subscriber::fmt().with_writer(std::io::stderr).with_env_filter(
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into())
    ).try_init();
}

pub async fn run(args: CliArgs, kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>) -> anyhow::Result<()> {
    args.validate_question_command()?;
    let mut cwd = normalize_canonical_path(&args.cwd.clone().unwrap_or(std::env::current_dir()?))?;
    let questions = args.command.as_ref().and_then(commands::Command::question_session_id).is_some();
    anyhow::ensure!(!args.research || args.command.is_none() || questions, "research safety: subcommands are unavailable in a research session");
    anyhow::ensure!(!args.research || args.worktree.is_none(), "research safety: worktree creation is unavailable in a research session");
    if let Some(command) = args.command {
        anyhow::ensure!(args.prompt.is_none(), "a prompt cannot be combined with a subcommand");
        anyhow::ensure!(args.resume.is_none(), "--resume cannot be combined with a subcommand");
        if let commands::Command::Execution { session: id, command } = command {
            let session = kernel.resume_session(&id).await?;
            execution::check_backend(session.as_ref(), args.execution_backend)?;
            return execution::run_command(session, command, args.output_format, &mut tokio::io::stdout()).await;
        }
        if let commands::Command::Questions { session: id, command } = command {
            let session = kernel.resume_session(&id).await?;
            execution::check_backend(session.as_ref(), args.execution_backend)?;
            anyhow::ensure!(!args.research || session.is_research(), "research safety: an ordinary session cannot be converted by --research");
            if let Some(actual) = session.workspace() { cwd = actual; }
            let config = config::AthenaConfig::load(&cwd)?;
            let auto_approve = !session.is_research() && (args.yolo
                || args.approval_mode == Some(ApprovalModeArg::Auto)
                || (args.approval_mode.is_none() && config.sandbox == athena_contract::SandboxMode::Bypass));
            return clarification::run_command(session, command, args.output_format, &mut tokio::io::stdout(), &mut tokio::io::stderr(), auto_approve).await;
        }
        return commands::run(command, kernel, &cwd, args.output_format).await;
    }
    // Resume before loading workspace configuration: the persisted workspace,
    // rather than the launch directory, governs the session.
    let resumed = if let Some(id) = args.resume.as_deref() {
        let session = kernel.resume_session(id).await?;
        execution::check_backend(session.as_ref(), args.execution_backend)?;
        if session.execution_backend().kind == athena_contract::ExecutionBackendKind::Isolated { args.validate_isolated_entry()?; }
        anyhow::ensure!(!args.research || session.is_research(), "research safety: an ordinary session cannot be converted by --research; create a new research session");
        if let Some(actual) = session.workspace() { cwd = actual; }
        Some(session)
    } else { None };
    let config = config::AthenaConfig::load(&cwd)?;
    let mut target = config.target(args.model.as_deref())?;
    if let Some(effort) = args.effort.as_deref() { target.reasoning_effort = Some(config::parse_effort(effort)?); }
    if let Some(tier) = args.tier.as_deref() { target.service_tier = Some(config::parse_tier(tier)?); }
    anyhow::ensure!(args.resume.is_none() || args.worktree.is_none(), "--resume and --worktree cannot be combined");
    let worktree = if let Some(name) = args.worktree.as_deref() {
        cwd = commands::create_worktree(&cwd, name).await?; Some(cwd.clone())
    } else { None };
    let mut resume_notice: Option<String> = None;
    let session = if let Some(session) = resumed {
        if args.model.is_some() || args.effort.is_some() || args.tier.is_some() {
            let mut resumed = session.current_target();
            if args.model.is_some() { resumed = target.clone(); }
            if let Some(effort) = args.effort.as_deref() { resumed.reasoning_effort = Some(config::parse_effort(effort)?); }
            if let Some(tier) = args.tier.as_deref() { resumed.service_tier = Some(config::parse_tier(tier)?); }
            session.switch_model(resumed).await?;
        }
        resume_notice = Some(format!(
            "Resumed session {} · model {} · {} turns in transcript history.",
            session.session_id(),
            session.current_target().model_id,
            kernel.search_sessions("").await.ok().and_then(|list| list.iter().find(|s| s.session_id == session.session_id()).map(|s| s.turn_count)).unwrap_or(0),
        ));
        session
    } else if args.research {
        let mut config = SessionConfig::new(cwd.clone(), target);
        config.research_mode = true;
        kernel.create_session_with_config(config).await?
    } else { kernel.create_session(cwd.clone(), target).await? };
    execution::check_backend(session.as_ref(), args.execution_backend)?;
    if let Some(prompt) = args.prompt {
        if session.is_research() && args.output_format == OutputFormat::Text { eprint!("{RESEARCH_GUARANTEE}"); }
        // Headless default is deny unless --yolo/--approval-mode auto is set or the
        // config sandbox already bypasses approvals.
        let auto_approve = !session.is_research() && (args.yolo
            || args.approval_mode == Some(ApprovalModeArg::Auto)
            || (args.approval_mode.is_none() && config.sandbox == athena_contract::SandboxMode::Bypass));
        if args.output_format == OutputFormat::Text && std::io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none() {
            // Human terminal users get Claude-Code-style tool visibility on
            // stderr; stdout stays 100% pure assistant text for redirection.
            run_headless_pretty_tty(session, prompt, &mut tokio::io::stdout(), auto_approve).await
        } else {
            run_headless_with_policy(session, prompt, args.output_format, &mut tokio::io::stdout(), auto_approve).await
        }
    } else { tui::run_with_notice(session, kernel, protocols, cwd, worktree, resume_notice).await }
}

/// NDJSON is flushed per event; JSON emits one complete document after the turn.
/// Queued approvals are auto-denied so callers never hang forever.
pub async fn run_headless<W: AsyncWrite + Unpin>(session: Arc<dyn HarnessSession>, prompt: String, format: OutputFormat, writer: &mut W) -> anyhow::Result<()> {
    run_headless_with_policy(session, prompt, format, writer, false).await
}

/// Same event loop as [`run_headless`] with an explicit approval policy:
/// `auto_approve` resolves every `ApprovalQueued` with `AllowOnce`, otherwise the
/// request is denied with actionable feedback.
pub async fn run_headless_with_policy<W: AsyncWrite + Unpin>(session: Arc<dyn HarnessSession>, prompt: String, format: OutputFormat, writer: &mut W, auto_approve: bool) -> anyhow::Result<()> {
    run_headless_with_status(session, prompt, format, writer, &mut tokio::io::stderr(), auto_approve).await
}

/// Headless output with an injectable diagnostics channel. Human verification
/// evidence goes to `status` in text mode, even without a TTY or with NO_COLOR.
/// Machine formats retain the original events and never mix in status text.
pub async fn run_headless_with_status<W: AsyncWrite + Unpin, S: AsyncWrite + Unpin>(session: Arc<dyn HarnessSession>, prompt: String, format: OutputFormat, writer: &mut W, status: &mut S, auto_approve: bool) -> anyhow::Result<()> {
    let events = session.submit_prompt(prompt, TaskPhase::Implement).await?;
    consume_headless_stream(session, events, format, writer, status, auto_approve, None).await
}

async fn consume_headless_stream<W: AsyncWrite + Unpin, S: AsyncWrite + Unpin>(session: Arc<dyn HarnessSession>, mut events: athena_contract::EventStream, format: OutputFormat, writer: &mut W, status: &mut S, auto_approve: bool, resolution: Option<athena_contract::ClarificationResolution>) -> anyhow::Result<()> {
    let mut verification = verification::VerificationView::new(session.session_id());
    let mut clarification = clarification::ClarificationView::new(session.session_id());
    clarification.hydrate(session.current_clarification().await?)?;
    if format == OutputFormat::Text {
        if let Some(question) = clarification.current() { status.write_all(clarification::render_question(question).as_bytes()).await?; }
    }
    let mut transcript = String::new();
    let mut collected = Vec::new();
    if let Some(resolution) = &resolution {
        if format == OutputFormat::Text { status.write_all(clarification::resolution_text(resolution).as_bytes()).await?; }
        if format == OutputFormat::StreamJson {
            writer.write_all(&serde_json::to_vec(&serde_json::json!({"type":"athena.clarification_resolution.v1","session_id":session.session_id(),"resolution":resolution}))?).await?;
            writer.write_all(b"\n").await?; writer.flush().await?;
        }
    }
    while let Some(event) = events.next().await {
        let event = event?;
        if let Some(text) = clarification.observe(&event) {
            if format == OutputFormat::Text { status.write_all(text.as_bytes()).await?; status.flush().await?; }
        }
        if let Some(report) = verification.observe(&event) {
            if format == OutputFormat::Text { status.write_all(report.text.as_bytes()).await?; status.flush().await?; }
        }
        if let HarnessEvent::ApprovalQueued { request, .. } = &event {
            let decision = if auto_approve {
                ApprovalDecision::AllowOnce
            } else {
                ApprovalDecision::Deny { feedback: Some("headless non-interactive mode; pass --yolo to approve".into()) }
            };
            session.resolve_approval(&request.id, decision).await?;
        }
        if let HarnessEvent::StreamDelta { delta: StreamDelta::TextDelta { delta }, .. } = &event {
            transcript.push_str(delta);
            if format == OutputFormat::Text { writer.write_all(delta.as_bytes()).await?; writer.flush().await?; }
        }
        match format {
            OutputFormat::StreamJson => { writer.write_all(&serde_json::to_vec(&event)?).await?; writer.write_all(b"\n").await?; writer.flush().await?; }
            OutputFormat::Json => collected.push(event),
            OutputFormat::Text => {}
        }
    }
    if format == OutputFormat::Json {
        let mut document = serde_json::json!({"session_id": session.session_id(), "result": transcript, "events": collected});
        if let Some(question) = clarification.current() { document["clarification"] = serde_json::to_value(question)?; }
        if let Some(resolution) = resolution { document["resolution"] = serde_json::to_value(resolution)?; }
        writer.write_all(&serde_json::to_vec(&document)?).await?;
        writer.write_all(b"\n").await?;
    }
    writer.flush().await?;
    status.flush().await?;
    Ok(())
}

/// Pretty streaming for human terminal users on `-p` runs (text output format,
/// a TTY stderr, and no `NO_COLOR`): concise dim Claude-Code-style tool status
/// lines go to stderr while stdout stays 100% pure assistant text, so
/// `athena -p "..." > out.md` remains pipe-clean.
pub async fn run_headless_pretty_tty<W: AsyncWrite + Unpin>(session: Arc<dyn HarnessSession>, prompt: String, writer: &mut W, auto_approve: bool) -> anyhow::Result<()> {
    run_headless_pretty_with_status(session, prompt, writer, &mut tokio::io::stderr(), auto_approve).await
}

/// Same event loop as [`run_headless_with_policy`] in text mode with dim tool
/// status lines written to `status` instead of the pure assistant-text writer.
pub async fn run_headless_pretty_with_status<W: AsyncWrite + Unpin, S: AsyncWrite + Unpin>(session: Arc<dyn HarnessSession>, prompt: String, writer: &mut W, status: &mut S, auto_approve: bool) -> anyhow::Result<()> {
    let mut verification = verification::VerificationView::new(session.session_id());
    let mut clarification = clarification::ClarificationView::new(session.session_id());
    let mut events = session.submit_prompt(prompt, TaskPhase::Implement).await?;
    clarification.hydrate(session.current_clarification().await?)?;
    if let Some(question) = clarification.current() { status.write_all(clarification::render_question(question).as_bytes()).await?; }
    while let Some(event) = events.next().await {
        let event = event?;
        if let Some(text) = clarification.observe(&event) { status.write_all(text.as_bytes()).await?; status.flush().await?; }
        if let Some(report) = verification.observe(&event) {
            status.write_all(report.text.as_bytes()).await?;
            status.flush().await?;
        }
        match &event {
            HarnessEvent::ApprovalQueued { request, .. } => {
                status.write_all(format!("\x1b[2m● approval {} · {}\x1b[0m\n", request.tool_name, request.summary).as_bytes()).await?;
                let decision = if auto_approve {
                    ApprovalDecision::AllowOnce
                } else {
                    ApprovalDecision::Deny { feedback: Some("headless non-interactive mode; pass --yolo to approve".into()) }
                };
                session.resolve_approval(&request.id, decision).await?;
            }
            HarnessEvent::ToolStarted { tool_name, .. } => {
                status.write_all(format!("\x1b[2m● {tool_name} …\x1b[0m\n").as_bytes()).await?;
            }
            HarnessEvent::ToolCompleted { tool_name, is_error, duration_ms, .. } => {
                let mark = if *is_error { "✗" } else { "✓" };
                status.write_all(format!("\x1b[2m{mark} {tool_name} ({duration_ms}ms)\x1b[0m\n").as_bytes()).await?;
            }
            _ => {}
        }
        if let HarnessEvent::StreamDelta { delta: StreamDelta::TextDelta { delta }, .. } = &event {
            writer.write_all(delta.as_bytes()).await?;
            writer.flush().await?;
        }
    }
    writer.flush().await?;
    status.flush().await?;
    Ok(())
}
