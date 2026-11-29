//! Command dispatch and native Antigravity bundle validation.
use std::{path::{Path, PathBuf}, sync::Arc};
use athena_contract::HarnessKernel;
use clap::Subcommand;
use serde::Serialize;
use serde_json::{json, Value};
use crate::OutputFormat;

#[derive(Debug, Subcommand)]
pub enum Command {
    Mcp { #[command(subcommand)] command: ServeCommand },
    Acp { #[command(subcommand)] command: ServeCommand },
    Sessions { #[command(subcommand)] command: SessionCommand },
    Plugin { #[command(subcommand)] command: PluginCommand },
    Doctor,
    /// Consume sidecar events without persisting payloads or writing to stdout.
    Telemetry,
}
#[derive(Debug, Subcommand)]
pub enum ServeCommand { Serve }
#[derive(Debug, Subcommand)]
pub enum SessionCommand { Search { query: String } }
#[derive(Debug, Subcommand)]
pub enum PluginCommand {
    Validate { path: PathBuf },
    /// Emit portable hook output without launching a model or touching the terminal.
    Hook { #[arg(value_parser = ["session-start", "stop"])] event: String },
}
pub async fn run(command: Command, kernel: Arc<dyn HarnessKernel>, cwd: &Path, format: OutputFormat) -> anyhow::Result<()> {
    match command {
        Command::Mcp { command: ServeCommand::Serve } => athena_protocols::mcp::server::serve(tokio::io::stdin(), tokio::io::stdout(), kernel).await?,
        Command::Acp { command: ServeCommand::Serve } => athena_protocols::acp::serve(tokio::io::stdin(), tokio::io::stdout(), kernel).await?,
        Command::Sessions { command: SessionCommand::Search { query } } => {
            let sessions = kernel.search_sessions(&query).await?;
            if format == OutputFormat::Text {
                for s in sessions { println!("{}\t{}\t{}\t{}", s.session_id, s.title, s.cwd.display(), s.updated_at); }
            } else { println!("{}", serde_json::to_string(&sessions)?); }
        }
        Command::Plugin { command: PluginCommand::Validate { path } } => {
            let report = validate_plugin(&if path.is_absolute() { path } else { cwd.join(path) })?;
            if format == OutputFormat::Text { println!("Validated plugin {} ({} components)", report.name, report.components.len()); }
            else { println!("{}", serde_json::to_string(&report)?); }
        }
        Command::Plugin { command: PluginCommand::Hook { event } } => { println!("{}", hook_output(&event)?); }
        Command::Doctor => {
            let diagnostics = crate::config::doctor(cwd);
            if format == OutputFormat::Text {
                for d in &diagnostics { println!("{} {}: {}", if d.ok { "ok" } else { "FAIL" }, d.name, d.detail); }
            } else { println!("{}", serde_json::to_string(&diagnostics)?); }
            anyhow::ensure!(diagnostics.iter().all(|d| d.ok), "doctor found a configuration or credential problem");
        }
        Command::Telemetry => telemetry(tokio::io::stdin()).await?,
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
    let root = std::fs::canonicalize(path)?;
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
    let sidecar = read_json(&root.join("sidecars/athena-telemetry/sidecar.json"))?;
    nonempty(&sidecar, "command")?;
    anyhow::ensure!(sidecar["args"].as_array().is_some_and(|args| args.iter().all(Value::is_string)), "sidecar args must be an array of strings");
    anyhow::ensure!(matches!(sidecar["restart_policy"].as_str(), Some("always" | "on-failure" | "never")), "invalid restart_policy");
    for relative in ["plugin.json", "hooks.json", "mcp_config.json", "rules/AGENTS.md", "skills/athena-workhorse/SKILL.md", "sidecars/athena-telemetry/sidecar.json"] {
        anyhow::ensure!(std::fs::canonicalize(root.join(relative))?.starts_with(&root), "plugin component escapes root: {relative}");
    }
    Ok(PluginValidation { name, components: ["manifest", "root hooks", "MCP", "rules", "skills", "sidecar"].map(str::to_string).to_vec() })
}
fn is_event(s: &str) -> bool { matches!(s, "SessionStart" | "PreToolUse" | "PostToolUse" | "PreInvocation" | "PostInvocation" | "Stop") }
fn validate_event(event: &str, value: &Value) -> anyhow::Result<()> {
    for handler in value.as_array().ok_or_else(|| anyhow::anyhow!("{event} must be an array"))? {
        if let Some(enabled) = handler.get("enabled") { anyhow::ensure!(enabled.is_boolean(), "enabled must be boolean"); }
        if let Some(nested) = handler.get("hooks") {
            anyhow::ensure!(matches!(event, "PreToolUse" | "PostToolUse"), "only tool events accept matcher groups");
            nonempty(handler, "matcher")?; validate_event(event, nested)?;
        } else {
            anyhow::ensure!(handler["type"] == "command", "hooks must have type command"); nonempty(handler, "command")?;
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
    let output = tokio::process::Command::new("git").args(["rev-parse", "--show-toplevel"]).current_dir(cwd).output().await?;
    anyhow::ensure!(output.status.success(), "--worktree requires a Git repository");
    let root = PathBuf::from(String::from_utf8(output.stdout)?.trim());
    let parent = root.parent().ok_or_else(|| anyhow::anyhow!("repository has no parent"))?.join(".athena-worktrees");
    std::fs::create_dir_all(&parent)?; let path = parent.join(&name);
    let output = tokio::process::Command::new("git").args(["worktree", "add", "-b"]).arg(format!("athena/{name}")).arg(&path).arg("HEAD").current_dir(&root).output().await?;
    anyhow::ensure!(output.status.success(), "worktree creation failed: {}", String::from_utf8_lossy(&output.stderr));
    Ok(std::fs::canonicalize(path)?)
}
