//! Headless CLI and frame-coalesced terminal interface for Athena.

pub mod commands;
pub mod config;
pub mod tui;

use std::{path::PathBuf, sync::Arc};
use athena_contract::{ApprovalDecision, HarnessEvent, HarnessKernel, HarnessSession, StreamDelta, TaskPhase};
use athena_protocols::{AthenaProtocolHub, paths::normalize_canonical_path};
use clap::{Parser, ValueEnum};
use futures::StreamExt;
use tokio::io::{AsyncWrite, AsyncWriteExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat { Text, Json, StreamJson }

/// Headless approval policy for `-p` runs: unattended sessions cannot prompt a
/// human, so queued tool calls are either auto-approved or denied immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ApprovalModeArg { Auto, Deny }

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
    /// Approve every queued tool call in headless `-p` runs without prompting.
    #[arg(long, visible_alias = "dangerously-bypass-approvals")]
    pub yolo: bool,
    /// Headless approval policy: auto approves queued tool calls, deny rejects them.
    #[arg(long, value_enum)]
    pub approval_mode: Option<ApprovalModeArg>,
    #[command(subcommand)]
    pub command: Option<commands::Command>,
}

/// All diagnostics go to stderr, including when stdout is an MCP/ACP transport.
pub async fn run_from_env(kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>) -> anyhow::Result<()> {
    let args = CliArgs::parse();
    let _ = tracing_subscriber::fmt().with_writer(std::io::stderr).with_env_filter(
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into())
    ).try_init();
    run(args, kernel, protocols).await
}

pub async fn run(args: CliArgs, kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>) -> anyhow::Result<()> {
    let mut cwd = normalize_canonical_path(&args.cwd.clone().unwrap_or(std::env::current_dir()?))?;
    if let Some(command) = args.command {
        anyhow::ensure!(args.prompt.is_none(), "a prompt cannot be combined with a subcommand");
        return commands::run(command, kernel, &cwd, args.output_format).await;
    }
    let config = config::AthenaConfig::load(&cwd)?;
    let mut target = config.target(args.model.as_deref())?;
    if let Some(effort) = args.effort.as_deref() { target.reasoning_effort = Some(config::parse_effort(effort)?); }
    if let Some(tier) = args.tier.as_deref() { target.service_tier = Some(config::parse_tier(tier)?); }
    anyhow::ensure!(args.resume.is_none() || args.worktree.is_none(), "--resume and --worktree cannot be combined");
    let worktree = if let Some(name) = args.worktree.as_deref() {
        cwd = commands::create_worktree(&cwd, name).await?; Some(cwd.clone())
    } else { None };
    let mut resume_notice: Option<String> = None;
    let session = if let Some(id) = args.resume.as_deref() {
        let session = kernel.resume_session(id).await?;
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
    } else { kernel.create_session(cwd.clone(), target).await? };
    if let Some(prompt) = args.prompt {
        // Headless default is deny unless --yolo/--approval-mode auto is set or the
        // config sandbox already bypasses approvals.
        let auto_approve = args.yolo
            || args.approval_mode == Some(ApprovalModeArg::Auto)
            || (args.approval_mode.is_none() && config.sandbox == athena_contract::SandboxMode::Bypass);
        run_headless_with_policy(session, prompt, args.output_format, &mut tokio::io::stdout(), auto_approve).await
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
    let mut events = session.submit_prompt(prompt, TaskPhase::Implement).await?;
    let mut transcript = String::new();
    let mut collected = Vec::new();
    while let Some(event) = events.next().await {
        let event = event?;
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
        writer.write_all(&serde_json::to_vec(&serde_json::json!({"session_id": session.session_id(), "result": transcript, "events": collected}))?).await?;
        writer.write_all(b"\n").await?;
    }
    writer.flush().await?;
    Ok(())
}
