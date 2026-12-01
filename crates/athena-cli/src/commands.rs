//! Command dispatch and native Antigravity bundle validation.
use std::{path::{Path, PathBuf}, sync::Arc};
use athena_contract::{HarnessKernel, MemoryCategory, MemoryEntry, MemoryQuery, SubagentSpec, TrajectoryFormat};
use athena_protocols::paths::normalize_canonical_path;
use clap::Subcommand;
use serde::Serialize;
use serde_json::{json, Value};
use crate::OutputFormat;

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Control a persisted isolated backend without submitting a model prompt.
    Execution {
        #[arg(long)] session: String,
        #[command(subcommand)] command: ExecutionCommand,
    },
    /// Inspect or resolve a durable clarification without submitting a new prompt.
    Questions {
        #[arg(long)] session: String,
        #[command(subcommand)] command: QuestionCommand,
    },
    Mcp { #[command(subcommand)] command: ServeCommand },
    Acp { #[command(subcommand)] command: ServeCommand },
    Sessions { #[command(subcommand)] command: SessionCommand },
    Models { #[command(subcommand)] command: ModelsCommand },
    /// Export a trajectory with recognized credentials redacted by default.
    Export {
        session_id: String,
        #[arg(long, value_enum, default_value = "atropos-jsonl")] format: ExportFormat,
        #[arg(long)] output: Option<PathBuf>,
        /// Include unredacted audit data, which may contain credentials.
        #[arg(long)] raw: bool,
    },
    Swarm { #[arg(long)] spec_file: PathBuf, #[arg(long, default_value_t = 3)] max_concurrency: usize },
    Gateway { #[command(subcommand)] command: GatewayCommand },
    Cron { #[command(subcommand)] command: CronCommand },
    /// Run a pass@k / pass^k benchmark suite from a JSON spec file.
    Bench {
        /// Path to a suite document: {"tasks":[EvalTaskSpec...]} or a bare task array.
        #[arg(long)] suite: PathBuf,
        #[arg(long, default_value_t = 1)] k: usize,
        #[arg(long, default_value_t = 4)] max_concurrency: usize,
        /// Write the full EvalSuiteReport JSON to this path.
        #[arg(long)] output: Option<PathBuf>,
    },
    /// Remember, recall, and forget durable workspace memories.
    Memory { #[command(subcommand)] command: MemoryCommand },
    Plugin { #[command(subcommand)] command: PluginCommand },
    Doctor,
    /// Consume sidecar events without persisting payloads or writing to stdout.
    Telemetry,
}
#[derive(Debug, Subcommand)]
pub enum ServeCommand { Serve }
#[derive(Debug, Subcommand)]
pub enum GatewayCommand { Serve { #[arg(long, default_value = "127.0.0.1:7878")] bind: String, #[arg(long, default_value = "ATHENA_GATEWAY_TOKEN")] token_env: String } }
#[derive(Debug, Subcommand)]
pub enum SessionCommand { Search { query: String } }
#[derive(Debug, Subcommand)]
pub enum QuestionCommand {
    Show,
    Answer {
        question_id: String,
        #[arg(long, required_unless_present = "text", conflicts_with = "text")]
        choice: Option<String>,
        #[arg(long, required_unless_present = "choice", conflicts_with = "choice")]
        text: Option<String>,
        /// Persist the answer without starting its continuation.
        #[arg(long)] no_continue: bool,
    },
    Continue { question_id: String },
    Cancel { question_id: String },
}
#[derive(Debug, Subcommand)]
pub enum ExecutionCommand {
    Status,
    Stop,
    Snapshot { #[arg(long)] label: String },
    Restore { #[arg(long)] snapshot: String },
}
impl Command {
    pub fn persisted_session_id(&self) -> Option<&str> {
        match self { Self::Questions { session, .. } | Self::Execution { session, .. } => Some(session), _ => None }
    }
    /// The persisted session whose policy must be adopted before startup effects.
    pub fn question_session_id(&self) -> Option<&str> {
        match self { Self::Questions { session, .. } => Some(session), _ => None }
    }
}
#[derive(Debug, Subcommand)]
pub enum ModelsCommand { List, Discover { #[arg(long)] base_url: Option<String> } }
#[derive(Debug, Subcommand)]
pub enum MemoryCommand {
    Remember {
        #[arg(long)] category: MemoryCategoryArg,
        #[arg(long)] key: String,
        #[arg(long)] content: String,
        /// Store without a workspace scope so every workspace recalls it.
        #[arg(long)] global: bool,
    },
    Recall {
        query: String,
        #[arg(long)] global: bool,
        #[arg(long, default_value_t = 10)] limit: usize,
    },
    Forget { id: String },
}
#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum MemoryCategoryArg { ArchitectureFact, UserPreference, BugPostmortem, CommandRecipe }

impl From<MemoryCategoryArg> for MemoryCategory {
    fn from(value: MemoryCategoryArg) -> Self {
        match value {
            MemoryCategoryArg::ArchitectureFact => Self::ArchitectureFact,
            MemoryCategoryArg::UserPreference => Self::UserPreference,
            MemoryCategoryArg::BugPostmortem => Self::BugPostmortem,
            MemoryCategoryArg::CommandRecipe => Self::CommandRecipe,
        }
    }
}

/// kebab-case category slug used by CLI/TUI output and the A2A/MCP surface.
pub fn category_slug(category: MemoryCategory) -> &'static str {
    match category {
        MemoryCategory::ArchitectureFact => "architecture-fact",
        MemoryCategory::UserPreference => "user-preference",
        MemoryCategory::BugPostmortem => "bug-postmortem",
        MemoryCategory::CommandRecipe => "command-recipe",
    }
}
#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum ExportFormat { #[value(name = "atropos", alias = "atropos-jsonl")] AtroposJsonl, #[value(name = "openhands", alias = "openhands-jsonl")] OpenhandsJsonl, Markdown }
impl From<ExportFormat> for TrajectoryFormat {
    fn from(value: ExportFormat) -> Self { match value { ExportFormat::AtroposJsonl => TrajectoryFormat::AtroposJsonl, ExportFormat::OpenhandsJsonl => TrajectoryFormat::OpenhandsJsonl, ExportFormat::Markdown => TrajectoryFormat::Markdown } }
}
#[derive(Debug, Subcommand)]
pub enum CronCommand {
    List,
    Add {
        #[arg(long)] name: String,
        #[arg(long)] schedule: String,
        #[arg(long)] prompt: String,
        #[arg(long, default_value = ".")] cwd: PathBuf,
        #[arg(long)] model: Option<String>,
        #[arg(long)] notify_channel: Option<String>,
    },
    Remove { id: String },
    RunDue,
    /// Run a continuous background cron scheduler polling every `poll_secs` seconds.
    Serve { #[arg(long, default_value_t = 30)] poll_secs: u64 },
}
#[derive(Debug, Subcommand)]
pub enum PluginCommand {
    Validate { path: PathBuf },
    /// Emit portable hook output without launching a model or touching the terminal.
    Hook { #[arg(value_parser = ["session-start", "stop"])] event: String },
}
pub async fn run(command: Command, kernel: Arc<dyn HarnessKernel>, cwd: &Path, format: OutputFormat) -> anyhow::Result<()> {
    match command {
        Command::Execution { session, command } => {
            let session = kernel.resume_session(&session).await?;
            crate::execution::run_command(session, command, format, &mut tokio::io::stdout()).await?;
        }
        Command::Questions { session, command } => {
            let session = kernel.resume_session(&session).await?;
            crate::clarification::run_command(session, command, format, &mut tokio::io::stdout(), &mut tokio::io::stderr(), false).await?;
        }
        Command::Mcp { command: ServeCommand::Serve } => athena_protocols::mcp::server::serve(tokio::io::stdin(), tokio::io::stdout(), kernel).await?,
        Command::Acp { command: ServeCommand::Serve } => athena_protocols::acp::serve(tokio::io::stdin(), tokio::io::stdout(), kernel).await?,
        Command::Sessions { command: SessionCommand::Search { query } } => {
            let sessions = kernel.search_sessions(&query).await?;
            if format == OutputFormat::Text {
                for s in sessions { println!("{}\t{}\t{}\t{}", s.session_id, s.title, s.cwd.display(), s.updated_at); }
            } else { println!("{}", serde_json::to_string(&sessions)?); }
        }
        Command::Models { command: ModelsCommand::List } => {
            let models = crate::config::AthenaConfig::load(cwd)?.profiles;
            if format == OutputFormat::Text {
                for (name, profile) in models { println!("{}\t{}\t{}\t{:?}", name, profile.provider, profile.model, profile.protocol); }
            } else { println!("{}", serde_json::to_string(&models)?); }
        }
        Command::Models { command: ModelsCommand::Discover { base_url } } => {
            let models = kernel.discover_models(base_url.as_deref()).await?;
            if format == OutputFormat::Text {
                for model in models { println!("{}\t{}\t{:?}", model.provider_id, model.model_id, model.wire_protocol); }
            } else { println!("{}", serde_json::to_string(&models)?); }
        }
        Command::Export { session_id, format: export_format, output, raw } => {
            let trajectory = if raw {
                kernel.export_trajectory(&session_id, export_format.into()).await?
            } else {
                kernel.export_trajectory_redacted(&session_id, export_format.into()).await?
            };
            if let Some(output) = output {
                let output = if output.is_absolute() { output } else { cwd.join(output) };
                std::fs::write(output, trajectory)?;
            }
            else { print!("{trajectory}"); if !trajectory.ends_with('\n') { println!(); } }
        }
        Command::Swarm { spec_file, max_concurrency } => {
            anyhow::ensure!((1..=64).contains(&max_concurrency), "max-concurrency must be between 1 and 64");
            let path = if spec_file.is_absolute() { spec_file } else { cwd.join(spec_file) };
            let specs: Vec<SubagentSpec> = serde_json::from_slice(&std::fs::read(path)?)?;
            anyhow::ensure!(!specs.is_empty() && specs.len() <= 128, "spec file must contain 1..=128 subagent specs");
            let result = kernel.run_swarm(cwd.to_path_buf(), specs, max_concurrency).await?;
            if format == OutputFormat::Text {
                for item in result { println!("{}\t{}\t{}", item.slug, if item.succeeded { "ok" } else { "failed" }, item.final_response); }
            } else { println!("{}", serde_json::to_string(&result)?); }
        }
        Command::Gateway { command: GatewayCommand::Serve { bind, token_env } } => {
            let address: std::net::SocketAddr = bind.parse()?;
            let token = std::env::var(&token_env).ok().filter(|value| !value.trim().is_empty());
            anyhow::ensure!(
                address.ip().is_loopback() || token.is_some(),
                "refusing to bind gateway on non-loopback address {address} without a nonempty bearer token in {token_env}"
            );
            let listener = tokio::net::TcpListener::bind(address).await?;
            athena_protocols::gateway::GatewayServer::new(kernel, token).serve(listener).await?;
        }
        Command::Cron { command } => run_cron(command, kernel, cwd, format).await?,
        Command::Bench { suite, k, max_concurrency, output } => run_bench(BenchOptions { suite, k, max_concurrency, output }, kernel, cwd, format).await?,
        Command::Memory { command } => run_memory(command, kernel, cwd, format).await?,
        Command::Plugin { command: PluginCommand::Validate { path } } => {
            let report = validate_plugin(&if path.is_absolute() { path } else { cwd.join(path) })?;
            if format == OutputFormat::Text { println!("Validated plugin {} ({} components)", report.name, report.components.len()); }
            else { println!("{}", serde_json::to_string(&report)?); }
        }
        Command::Plugin { command: PluginCommand::Hook { event } } => { println!("{}", hook_output(&event)?); }
        Command::Doctor => {
            let diagnostics = crate::config::doctor(cwd);
            if format == OutputFormat::Text {
                for d in &diagnostics {
                    if d.required { println!("required {} {}: {}", if d.ok { "ok" } else { "FAIL" }, d.name, d.detail); }
                    else { println!("info {}: {}", d.name, d.detail); }
                }
            } else { println!("{}", serde_json::to_string(&diagnostics)?); }
            anyhow::ensure!(diagnostics.iter().all(|d| d.ok), "doctor found a configuration or credential problem");
        }
        Command::Telemetry => telemetry(tokio::io::stdin()).await?,
    }
    Ok(())
}

fn build_cron_notifier() -> Option<Arc<dyn athena_protocols::cron::CronNotifier>> {
    let mut channels = athena_protocols::gateway::ChannelNotifier::new();
    let mut has_channels = false;
    if let (Ok(token), Ok(chat_id)) = (std::env::var("ATHENA_TELEGRAM_BOT_TOKEN"), std::env::var("ATHENA_TELEGRAM_CHAT_ID")) {
        channels = channels.with_adapter("telegram", Arc::new(athena_protocols::gateway::TelegramBotAdapter::new(token, chat_id)));
        has_channels = true;
    }
    if let Ok(url) = std::env::var("ATHENA_DISCORD_WEBHOOK") {
        channels = channels.with_adapter("discord", Arc::new(athena_protocols::gateway::DiscordWebhookAdapter::new(url)));
        has_channels = true;
    }
    if let Ok(url) = std::env::var("ATHENA_SLACK_WEBHOOK") {
        channels = channels.with_adapter("slack", Arc::new(athena_protocols::gateway::SlackWebhookAdapter::new(url)));
        has_channels = true;
    }
    has_channels.then(|| Arc::new(channels) as Arc<dyn athena_protocols::cron::CronNotifier>)
}

async fn run_cron(command: CronCommand, kernel: Arc<dyn HarnessKernel>, cwd: &Path, format: OutputFormat) -> anyhow::Result<()> {
    use athena_protocols::cron::{run_due_jobs_once, run_scheduler, CronJob, CronStore};
    let store = CronStore::at_workspace(cwd);
    match command {
        CronCommand::List => {
            let jobs = store.list().await?;
            if format == OutputFormat::Text {
                for job in jobs {
                    println!("{}\t{}\t{}\t{}\t{}", job.id, job.name, job.cron, if job.enabled { "enabled" } else { "disabled" }, job.cwd);
                }
            } else { println!("{}", serde_json::to_string(&jobs)?); }
        }
        CronCommand::Add { name, schedule, prompt, cwd: job_cwd, model, notify_channel } => {
            let resolved = if job_cwd.is_absolute() { job_cwd } else { cwd.join(job_cwd) };
            let mut job = CronJob::new(name, schedule, prompt, resolved.to_string_lossy().into_owned())?;
            job.model = model; job.notify_channel = notify_channel;
            store.add(job.clone()).await?;
            if format == OutputFormat::Text { println!("Added cron job {} ({})", job.id, job.cron); }
            else { println!("{}", serde_json::to_string(&job)?); }
        }
        CronCommand::Remove { id } => {
            let removed = store.remove(&id).await?;
            anyhow::ensure!(removed, "cron job not found: {id}");
            if format == OutputFormat::Text { println!("Removed cron job {id}"); }
            else { println!("{}", json!({"removed":true,"id":id})); }
        }
        CronCommand::RunDue => {
            let notifier = build_cron_notifier();
            let runs = run_due_jobs_once(&store, kernel, notifier, chrono::Utc::now()).await?;
            if format == OutputFormat::Text {
                for run in runs { println!("{}\t{}\t{}\t{}", run.job_id, if run.succeeded { "ok" } else { "failed" }, run.session_id.unwrap_or_default(), run.summary); }
            } else { println!("{}", serde_json::to_string(&runs)?); }
        }
        CronCommand::Serve { poll_secs } => {
            anyhow::ensure!(poll_secs > 0, "poll-secs must be at least 1");
            let notifier = build_cron_notifier();
            let (tx, rx) = tokio::sync::watch::channel(false);
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = tx.send(true);
            });
            run_scheduler(store, kernel, notifier, std::time::Duration::from_secs(poll_secs), rx).await?;
        }
    }
    Ok(())
}
struct BenchOptions { suite: PathBuf, k: usize, max_concurrency: usize, output: Option<PathBuf> }

async fn run_bench(options: BenchOptions, kernel: Arc<dyn HarnessKernel>, cwd: &Path, format: OutputFormat) -> anyhow::Result<()> {
    use athena_protocols::bench;
    anyhow::ensure!((1..=64).contains(&options.k), "k must be between 1 and 64");
    anyhow::ensure!((1..=64).contains(&options.max_concurrency), "max-concurrency must be between 1 and 64");
    let path = if options.suite.is_absolute() { options.suite } else { cwd.join(&options.suite) };
    let raw: Value = serde_json::from_slice(&std::fs::read(&path).map_err(|error| anyhow::anyhow!("cannot read suite {}: {error}", path.display()))?)
        .map_err(|error| anyhow::anyhow!("suite {} is not valid JSON: {error}", path.display()))?;
    let tasks = bench::parse_eval_tasks(&raw)?;
    let report = kernel.run_eval_suite(tasks, options.k, options.max_concurrency).await?;
    if let Some(output) = options.output {
        let output = if output.is_absolute() { output } else { cwd.join(output) };
        std::fs::write(&output, serde_json::to_vec_pretty(&report)?)?;
    }
    match format {
        OutputFormat::Text => print!("{}", bench::render_suite_table(&report)),
        _ => println!("{}", serde_json::to_string_pretty(&report)?),
    }
    Ok(())
}

fn require_memory_engine(kernel: &Arc<dyn HarnessKernel>) -> anyhow::Result<Arc<dyn athena_contract::MemoryEngine>> {
    kernel.memory_engine().ok_or_else(|| anyhow::anyhow!(
        "memory engine not configured; open the kernel with AthenaKernel::open(..).with_memory(..)"
    ))
}

async fn run_memory(command: MemoryCommand, kernel: Arc<dyn HarnessKernel>, cwd: &Path, format: OutputFormat) -> anyhow::Result<()> {
    let engine = require_memory_engine(&kernel)?;
    match command {
        MemoryCommand::Remember { category, key, content, global } => {
            let slug = category_slug(category.into());
            let key_display = key.clone();
            let entry = MemoryEntry {
                id: String::new(),
                workspace: (!global).then(|| cwd.to_path_buf()),
                category: category.into(),
                key,
                content,
                confidence: 1.0,
                provenance_session_id: None,
                updated_at: chrono::Utc::now(),
                superseded_by: None,
            };
            let id = engine.remember(entry).await?;
            if format == OutputFormat::Text { println!("Remembered {id} ({slug} · {key_display})"); }
            else { println!("{}", serde_json::to_string(&json!({"remembered":true,"id":id}))?); }
        }
        MemoryCommand::Recall { query, global, limit } => {
            anyhow::ensure!((1..=100).contains(&limit), "limit must be between 1 and 100");
            let query = MemoryQuery { query, workspace: (!global).then(|| cwd.to_path_buf()), category: None, limit };
            let entries = engine.recall(&query).await?;
            if format == OutputFormat::Text {
                if entries.is_empty() { println!("No memories matched."); }
                for entry in entries {
                    println!("{}\t{}\t{}\t{}", entry.id, category_slug(entry.category), entry.key, entry.content.replace(['\n', '\t'], " "));
                }
            } else { println!("{}", serde_json::to_string(&entries)?); }
        }
        MemoryCommand::Forget { id } => {
            let removed = engine.forget(&id).await?;
            anyhow::ensure!(removed, "memory entry not found: {id}");
            if format == OutputFormat::Text { println!("Forgot {id}"); }
            else { println!("{}", serde_json::to_string(&json!({"forgotten":true,"id":id}))?); }
        }
    }
    Ok(())
}

pub async fn telemetry<R: tokio::io::AsyncRead + Unpin>(reader: R) -> anyhow::Result<()> {
    use tokio::io::{AsyncBufReadExt, BufReader};
    // Bound allocation per line and avoid retaining the contents of any event.
    let mut reader = BufReader::new(reader);
    loop {
        let mut line = Vec::new();
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() { break; }
            let take = available.iter().position(|byte| *byte == b'\n').map_or(available.len(), |i| i + 1);
            anyhow::ensure!(line.len() + take <= 1024 * 1024, "telemetry event exceeded 1 MiB");
            let complete = available.get(take - 1) == Some(&b'\n');
            line.extend_from_slice(&available[..take]);
            reader.consume(take);
            if complete { break; }
        }
        if line.is_empty() { break; }
        if line.iter().all(u8::is_ascii_whitespace) { continue; }
        let event: Value = serde_json::from_slice(&line)?;
        anyhow::ensure!(event.is_object(), "telemetry events must be JSON objects");
        tracing::debug!("Athena sidecar event received");
    }
    Ok(())
}
pub fn hook_output(event: &str) -> anyhow::Result<Value> {
    Ok(match event {
        "session-start" => json!({"injectSteps":[{"systemMessage":{"systemMessage":"Athena is available through athena_delegate_task. Activate the athena-workhorse skill before delegating substantial implementation, debugging, verification, or multi-model work. Give a concrete objective, working directory, constraints, and expected verification."}}]}),
        "stop" => json!({"decision":"stop"}),
        _ => anyhow::bail!("unknown plugin hook event"),
    })
}
#[derive(Debug, Serialize)]
pub struct PluginValidation { pub name: String, pub components: Vec<String> }
fn read_json(path: &Path) -> anyhow::Result<Value> {
    use anyhow::Context; serde_json::from_str(&std::fs::read_to_string(path).with_context(|| format!("missing {}", path.display()))?).with_context(|| format!("invalid JSON in {}", path.display()))
}
fn nonempty<'a>(value: &'a Value, field: &str) -> anyhow::Result<&'a str> {
    value.get(field).and_then(Value::as_str).filter(|s| !s.trim().is_empty()).ok_or_else(|| anyhow::anyhow!("{field} must be a nonempty string"))
}
pub fn validate_plugin(path: &Path) -> anyhow::Result<PluginValidation> {
    let root = normalize_canonical_path(path)?;
    let manifest = read_json(&root.join("plugin.json"))?;
    let name = nonempty(&manifest, "name")?.to_string();
    for field in ["author", "homepage", "repository"] { nonempty(&manifest, field)?; }
    for field in ["homepage", "repository"] { anyhow::ensure!(manifest[field].as_str().is_some_and(|s| s.starts_with("https://")), "{field} must be an HTTPS URL"); }
    anyhow::ensure!(!root.join("hooks/hooks.json").exists(), "hooks.json belongs at the plugin root, not hooks/hooks.json");
    let hooks = read_json(&root.join("hooks.json"))?;
    athena_protocols::hooks::validate_config(&hooks)?;
    let groups = hooks.as_object().ok_or_else(|| anyhow::anyhow!("hooks.json must be an object"))?;
    anyhow::ensure!(!groups.is_empty(), "hooks.json must define an event or named hook definition");
    let mut count = 0;
    for (key, value) in groups {
        if is_event(key) { validate_event(key, value)?; count += 1; }
        else if key == "enabled" { anyhow::ensure!(value.is_boolean(), "enabled must be boolean"); }
        else if key == "hooks" || value.is_object() {
            for (event, handlers) in value.as_object().ok_or_else(|| anyhow::anyhow!("hook definition must be an object"))? {
                if event == "enabled" { anyhow::ensure!(handlers.is_boolean(), "enabled must be boolean"); continue; }
                anyhow::ensure!(is_event(event), "unknown hook event {event}"); validate_event(event, handlers)?; count += 1;
            }
        } else { anyhow::bail!("invalid hook definition {key}"); }
    }
    anyhow::ensure!(count > 0, "hooks.json contains no hook events");
    let mcp = read_json(&root.join("mcp_config.json"))?;
    let servers = mcp.get("mcpServers").and_then(Value::as_object).ok_or_else(|| anyhow::anyhow!("mcp_config.json requires mcpServers"))?;
    anyhow::ensure!(servers.values().any(|s| s["command"] == "athena" && s["args"] == json!(["mcp", "serve"])), "plugin must expose athena mcp serve over stdio");
    let rule = std::fs::read_to_string(root.join("rules/AGENTS.md"))?;
    anyhow::ensure!(!rule.trim().is_empty(), "routing rules cannot be empty");
    let skill = std::fs::read_to_string(root.join("skills/athena-workhorse/SKILL.md"))?;
    validate_skill_header(&skill)?;
    let swarm_skill = std::fs::read_to_string(root.join("skills/athena-swarm/SKILL.md"))?;
    validate_skill_header(&swarm_skill)?;
    let eval_skill = std::fs::read_to_string(root.join("skills/athena-eval/SKILL.md"))?;
    validate_skill_header(&eval_skill)?;
    let readme = std::fs::read_to_string(root.join("README.md"))?;
    anyhow::ensure!(!readme.trim().is_empty(), "plugin README cannot be empty");
    let sidecar = read_json(&root.join("sidecars/athena-telemetry/sidecar.json"))?;
    nonempty(&sidecar, "command")?;
    anyhow::ensure!(sidecar["args"].as_array().is_some_and(|args| args.iter().all(Value::is_string)), "sidecar args must be an array of strings");
    anyhow::ensure!(matches!(sidecar["restart_policy"].as_str(), Some("always" | "on-failure" | "never")), "invalid restart_policy");
    for relative in ["plugin.json", "hooks.json", "mcp_config.json", "README.md", "rules/AGENTS.md", "skills/athena-workhorse/SKILL.md", "skills/athena-swarm/SKILL.md", "skills/athena-eval/SKILL.md", "sidecars/athena-telemetry/sidecar.json"] {
        anyhow::ensure!(normalize_canonical_path(&root.join(relative))?.starts_with(&root), "plugin component escapes root: {relative}");
    }
    Ok(PluginValidation { name, components: ["manifest", "root hooks", "MCP", "rules", "workhorse skill", "swarm skill", "eval skill", "sidecar", "README"].map(str::to_string).to_vec() })
}
fn is_event(s: &str) -> bool { matches!(s, "SessionStart" | "PreToolUse" | "PostToolUse" | "PreInvocation" | "PostInvocation" | "Stop") }
fn validate_event(event: &str, value: &Value) -> anyhow::Result<()> {
    for handler in value.as_array().ok_or_else(|| anyhow::anyhow!("{event} must be an array"))? {
        if let Some(enabled) = handler.get("enabled") { anyhow::ensure!(enabled.is_boolean(), "enabled must be boolean"); }
        if let Some(nested) = handler.get("hooks") {
            anyhow::ensure!(matches!(event, "PreToolUse" | "PostToolUse"), "only tool events accept matcher groups");
            if let Some(matcher) = handler.get("matcher") { anyhow::ensure!(matcher.is_string(), "matcher must be a string"); }
            validate_event(event, nested)?;
        } else {
            if let Some(kind) = handler.get("type") { anyhow::ensure!(kind == "command", "hooks must have type command"); }
            nonempty(handler, "command")?;
            if let Some(timeout) = handler.get("timeout") { anyhow::ensure!(timeout.as_f64().is_some_and(|n| n.is_finite() && n > 0.0 && n <= 300.0), "hook timeout must be in (0,300] seconds"); }
        }
    }
    Ok(())
}
fn validate_skill_header(content: &str) -> anyhow::Result<()> {
    let mut lines = content.lines(); anyhow::ensure!(lines.next() == Some("---"), "SKILL.md requires YAML frontmatter");
    let mut name = false; let mut description = false; let mut closed = false;
    for line in lines {
        if line.trim() == "---" { closed = true; break; }
        if let Some(value) = line.strip_prefix("name:") { name = !value.trim().trim_matches(['\"', '\'']).is_empty(); }
        if let Some(value) = line.strip_prefix("description:") { description = !value.trim().trim_matches(['\"', '\'']).is_empty(); }
    }
    anyhow::ensure!(closed && name && description, "SKILL.md requires name and description frontmatter"); Ok(())
}
pub async fn create_worktree(cwd: &Path, suffix: &str) -> anyhow::Result<PathBuf> {
    let name = if suffix == "auto" { uuid::Uuid::new_v4().simple().to_string() } else { suffix.to_owned() };
    anyhow::ensure!(!name.is_empty() && name.len() <= 100 && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'), "worktree name must contain only ASCII letters, digits, '-' or '_'");
    let output = tokio::time::timeout(std::time::Duration::from_secs(30), tokio::process::Command::new("git").args(["rev-parse", "--show-toplevel"]).current_dir(cwd).stdin(std::process::Stdio::null()).kill_on_drop(true).output()).await??;
    anyhow::ensure!(output.status.success(), "--worktree requires a Git repository");
    let root = PathBuf::from(String::from_utf8(output.stdout)?.trim());
    let parent = root.parent().ok_or_else(|| anyhow::anyhow!("repository has no parent"))?.join(".athena-worktrees");
    std::fs::create_dir_all(&parent)?; let path = parent.join(&name);
    let output = tokio::time::timeout(std::time::Duration::from_secs(30), tokio::process::Command::new("git").args(["worktree", "add", "-b"]).arg(format!("athena/{name}")).arg(&path).arg("HEAD").current_dir(&root).stdin(std::process::Stdio::null()).kill_on_drop(true).output()).await??;
    anyhow::ensure!(output.status.success(), "worktree creation failed: {}", String::from_utf8_lossy(&output.stderr));
    Ok(normalize_canonical_path(&path)?)
}
