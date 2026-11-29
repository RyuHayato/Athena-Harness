//! 60fps Ratatui TUI, single-file `athena.toml` config, and `agy`-compatible
//! `-p --output-format text|json|stream-json` headless CLI (`athena-cli`).
//!
//! Exclusive write lease: **Agent 3**.
//! Keep `run_from_env(kernel, protocols)` intact so `athena-app` links cleanly
//! after parallel execution.

use std::path::PathBuf;
use std::sync::Arc;

use athena_contract::{HarnessEvent, HarnessKernel, ModelTarget, TaskPhase};
use athena_protocols::AthenaProtocolHub;
use clap::{Parser, ValueEnum};
use futures::StreamExt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    Text,
    Json,
    StreamJson,
}

#[derive(Debug, Parser)]
#[command(name = "athena", version, about = "Athena AI Agent Harness")]
pub struct CliArgs {
    /// Headless prompt (`agy` / `claude` CLI compatible)
    #[arg(short = 'p', long = "prompt", visible_alias = "print")]
    pub prompt: Option<String>,

    /// Output format in headless mode
    #[arg(long = "output-format", value_enum, default_value_t = OutputFormat::Text)]
    pub output_format: OutputFormat,

    /// Override active model identifier
    #[arg(short = 'm', long = "model")]
    pub model: Option<String>,

    /// Working directory override
    #[arg(short = 'C', long = "cwd")]
    pub cwd: Option<PathBuf>,
}

pub async fn run_from_env(
    kernel: Arc<dyn HarnessKernel>,
    _protocols: Arc<AthenaProtocolHub>,
) -> anyhow::Result<()> {
    let args = CliArgs::parse();
    let cwd = match args.cwd {
        Some(dir) => dir,
        None => std::env::current_dir()?,
    };
    let mut target = ModelTarget::gpt_6_1_sol_default();
    if let Some(model) = args.model {
        target.model_id = model;
    }

    let session = kernel.create_session(cwd, target).await?;
    if let Some(prompt) = args.prompt {
        let mut events = session.submit_prompt(prompt, TaskPhase::Implement).await?;
        while let Some(item) = events.next().await {
            let event: HarnessEvent = item?;
            match args.output_format {
                OutputFormat::StreamJson | OutputFormat::Json => {
                    println!("{}", serde_json::to_string(&event)?);
                }
                OutputFormat::Text => {
                    if let HarnessEvent::StreamDelta { delta, .. } = event {
                        if let athena_contract::StreamDelta::TextDelta { delta } = delta {
                            print!("{delta}");
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
