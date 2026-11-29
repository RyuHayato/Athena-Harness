//! Headless CLI and frame-coalesced terminal interface for Athena.

pub mod commands;
pub mod config;
pub mod tui;

use std::{path::PathBuf, sync::Arc};
use athena_contract::{HarnessEvent, HarnessKernel, HarnessSession, StreamDelta, TaskPhase};
use athena_protocols::AthenaProtocolHub;
use clap::{Parser, ValueEnum};
use futures::StreamExt;
use tokio::io::{AsyncWrite, AsyncWriteExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat { Text, Json, StreamJson }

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
    let mut cwd = std::fs::canonicalize(args.cwd.clone().unwrap_or(std::env::current_dir()?))?;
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
    let session = if let Some(id) = args.resume.as_deref() {
        let session = kernel.resume_session(id).await?;
        if args.model.is_some() || args.effort.is_some() || args.tier.is_some() {
            let mut resumed = session.current_target();
            if args.model.is_some() { resumed = target.clone(); }
            if let Some(effort) = args.effort.as_deref() { resumed.reasoning_effort = Some(config::parse_effort(effort)?); }
            if let Some(tier) = args.tier.as_deref() { resumed.service_tier = Some(config::parse_tier(tier)?); }
            session.switch_model(resumed).await?;
        }
        session
    } else { kernel.create_session(cwd.clone(), target).await? };
    if let Some(prompt) = args.prompt {
        run_headless(session, prompt, args.output_format, &mut tokio::io::stdout()).await
    } else { tui::run(session, kernel, protocols, cwd, worktree).await }
}

/// NDJSON is flushed per event; JSON emits one complete document after the turn.
pub async fn run_headless<W: AsyncWrite + Unpin>(session: Arc<dyn HarnessSession>, prompt: String, format: OutputFormat, writer: &mut W) -> anyhow::Result<()> {
    let mut events = session.submit_prompt(prompt, TaskPhase::Implement).await?;
    let mut transcript = String::new();
    let mut collected = Vec::new();
    while let Some(event) = events.next().await {
        let event = event?;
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
