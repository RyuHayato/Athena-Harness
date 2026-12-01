//! Native Antigravity lifecycle hooks with bounded command execution.
use athena_contract::{AthenaError, HookInputCommon};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
};

use crate::paths::normalize_canonical_path;

const EVENTS: &[&str] = &[
    "SessionStart",
    "PreToolUse",
    "PostToolUse",
    "PreInvocation",
    "PostInvocation",
    "Stop",
];
const OUTPUT_LIMIT: u64 = 1024 * 1024;

#[derive(Debug, Clone)]
struct Hook {
    event: String,
    matcher: Option<Regex>,
    command: String,
    timeout: Duration,
    hook_dir: PathBuf,
    plugin_root: PathBuf,
    plugin_data: PathBuf,
}

/// Structured stdout emitted by a hook. Field names match the native wire schema.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HookOutput {
    pub decision: Option<String>,
    pub reason: Option<String>,
    pub overwrite: Option<std::collections::BTreeMap<String, Value>>,
    #[serde(default)]
    pub inject_steps: Vec<Value>,
    pub termination_behavior: Option<Value>,
    #[serde(default)]
    pub permission_overrides: Vec<Value>,
}

#[derive(Debug, Clone)]
pub struct HookRunner {
    hooks: Vec<Hook>,
    timeout_limit: Duration,
}

impl Default for HookRunner {
    fn default() -> Self {
        Self {
            hooks: Vec::new(),
            timeout_limit: Duration::from_secs(300),
        }
    }
}

fn config_error(message: impl Into<String>) -> AthenaError {
    AthenaError::Config(message.into())
}

fn plugin_data_path(
    root: &Path,
    explicit_data_dir: Option<PathBuf>,
    platform_data_dir: impl FnOnce() -> Option<PathBuf>,
) -> Result<PathBuf, AthenaError> {
    let data = match explicit_data_dir {
        Some(path) if path.as_os_str().is_empty() => {
            return Err(config_error("ATHENA_DATA_DIR must not be empty"));
        }
        Some(path) => path.join("plugins"),
        None => platform_data_dir()
            .unwrap_or_else(|| root.join(".data"))
            .join("athena-harness/plugins"),
    };
    Ok(data.join(root.file_name().unwrap_or_default()))
}

/// Validate a root hooks.json document without executing any handlers.
pub fn validate_config(value: &Value) -> Result<(), AthenaError> {
    let mut hooks = Vec::new();
    parse_document(value, Path::new("."), Path::new("."), Path::new("."), &mut hooks)
}

fn parse_document(
    value: &Value,
    hook_dir: &Path,
    root: &Path,
    data: &Path,
    hooks: &mut Vec<Hook>,
) -> Result<(), AthenaError> {
    let object = value
        .as_object()
        .ok_or_else(|| config_error("hooks.json must be an object"))?;
    if object.get("enabled").and_then(Value::as_bool) == Some(false) {
        return Ok(());
    }
    for (key, value) in object {
        if key == "enabled" || key == "description" {
            continue;
        }
        if EVENTS.contains(&key.as_str()) {
            parse_event(key, value, hook_dir, root, data, hooks)?;
        } else if value.is_object() {
            parse_document(value, hook_dir, root, data, hooks)?;
        } else {
            return Err(config_error(format!(
                "unknown hooks.json event or definition: {key}"
            )));
        }
    }
    Ok(())
}

fn parse_event(
    event: &str,
    entries: &Value,
    hook_dir: &Path,
    root: &Path,
    data: &Path,
    hooks: &mut Vec<Hook>,
) -> Result<(), AthenaError> {
    let entries = entries
        .as_array()
        .ok_or_else(|| config_error(format!("{event} must be an array")))?;
    for entry in entries {
        if entry.get("enabled").and_then(Value::as_bool) == Some(false) {
            continue;
        }
        let matcher = match entry.get("matcher").and_then(Value::as_str) {
            None | Some("") | Some("*") => None,
            Some(pattern) => Some(
                Regex::new(&format!("^(?:{pattern})$"))
                    .map_err(|e| config_error(format!("invalid {event} matcher: {e}")))?,
            ),
        };
        if let Some(nested) = entry.get("hooks") {
            for handler in nested
                .as_array()
                .ok_or_else(|| config_error("hooks must be an array"))?
            {
                parse_handler(event, handler, matcher.clone(), hook_dir, root, data, hooks)?;
            }
        } else {
            parse_handler(event, entry, matcher, hook_dir, root, data, hooks)?;
        }
    }
    Ok(())
}

fn parse_handler(
    event: &str,
    value: &Value,
    matcher: Option<Regex>,
    hook_dir: &Path,
    root: &Path,
    data: &Path,
    hooks: &mut Vec<Hook>,
) -> Result<(), AthenaError> {
    if value.get("enabled").and_then(Value::as_bool) == Some(false) {
        return Ok(());
    }
    // Antigravity hooks.md treats an omitted `type` as `"command"`.
    if let Some(kind) = value.get("type") {
        if kind.as_str() != Some("command") {
            return Err(config_error("hook type must be command"));
        }
    }
    let command = value
        .get("command")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| config_error("hook command must be a nonempty string"))?;
    let timeout = match value.get("timeout") {
        None => 30,
        Some(value) => value
            .as_u64()
            .filter(|v| *v > 0 && *v <= 300)
            .ok_or_else(|| config_error("hook timeout must be 1..=300 seconds"))?,
    };
    hooks.push(Hook {
        event: event.into(),
        matcher,
        command: command.into(),
        timeout: Duration::from_secs(timeout),
        hook_dir: hook_dir.into(),
        plugin_root: root.into(),
        plugin_data: data.into(),
    });
    Ok(())
}

impl HookRunner {
    /// Paths pair hooks.json with the owning plugin root. Canonical files execute once.
    pub fn from_paths(paths: &[(PathBuf, PathBuf)]) -> Result<Self, AthenaError> {
        let mut runner = Self::default();
        let mut seen = BTreeSet::new();
        for (path, plugin_root) in paths {
            if !path.exists() {
                continue;
            }
            let path = normalize_canonical_path(path)?;
            if !seen.insert(path.clone()) {
                continue;
            }
            let hook_dir = path
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from("."));
            let root = normalize_canonical_path(plugin_root)?;
            let data = plugin_data_path(
                &root,
                std::env::var_os("ATHENA_DATA_DIR").map(PathBuf::from),
                dirs::data_local_dir,
            )?;
            let document: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
            parse_document(&document, &hook_dir, &root, &data, &mut runner.hooks)?;
        }
        Ok(runner)
    }

    pub fn discover(cwd: &Path) -> Result<Self, AthenaError> {
        let cwd = normalize_canonical_path(cwd)?;
        let mut paths = Vec::new();
        for dir in cwd.ancestors() {
            paths.push((dir.join(".agents/hooks.json"), dir.to_owned()));
            if dir.join(".git").exists() {
                break;
            }
        }
        for root in crate::customizations::plugin_roots(&cwd)? {
            paths.push((root.join("hooks.json"), root));
        }
        Self::from_paths(&paths)
    }

    /// A caller may impose a tighter deadline, including on handlers with custom timeouts.
    pub fn with_timeout_limit(mut self, timeout: Duration) -> Self {
        self.timeout_limit = timeout;
        self
    }

    /// Override persistent plugin storage, for embedders and isolated tests.
    pub fn with_data_root(mut self, root: &Path) -> Self {
        for hook in &mut self.hooks {
            hook.plugin_data = root.join(hook.plugin_root.file_name().unwrap_or_default());
        }
        self
    }

    pub async fn run(
        &self,
        event: &str,
        common: &HookInputCommon,
        extra: Value,
    ) -> Result<Vec<HookOutput>, AthenaError> {
        if !EVENTS.contains(&event) {
            return Err(config_error(format!("unknown hook event: {event}")));
        }
        let mut payload = serde_json::to_value(common)?;
        let fields = payload
            .as_object_mut()
            .ok_or_else(|| config_error("invalid hook common payload"))?;
        if let Some(extra) = extra.as_object() {
            fields.extend(extra.clone());
        }
        fields.insert("hookEventName".into(), Value::String(event.into()));
        let tool_name = payload
            .pointer("/toolCall/toolName")
            .or_else(|| payload.pointer("/toolCall/name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let mut outputs = Vec::new();
        for hook in &self.hooks {
            if hook.event != event
                || hook
                    .matcher
                    .as_ref()
                    .is_some_and(|re| !re.is_match(tool_name))
            {
                continue;
            }
            let output = execute(hook, &payload, hook.timeout.min(self.timeout_limit)).await?;
            if let Some(decision) = &output.decision {
                // Antigravity allows any string on Stop (`!= "continue"` stops).
                let valid = match event {
                    "PreToolUse" => {
                        ["allow", "deny", "ask", "force_ask"].contains(&decision.as_str())
                    }
                    _ => true,
                };
                if !valid {
                    return Err(config_error(format!(
                        "invalid {event} decision: {decision}"
                    )));
                }
            }
            outputs.push(output);
        }
        Ok(outputs)
    }
}

pub fn tool_payload(call_id: &str, name: &str, args: &Value, step: usize) -> Value {
    json!({"toolCall":{"id":call_id,"toolName":name,"name":name,"args":args},"stepIdx":step})
}

fn expand_tilde(input: &str) -> String {
    if let Some(rest) = input.strip_prefix("~/").or_else(|| input.strip_prefix("~\\")) {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest).to_string_lossy().into_owned();
        }
    }
    input.to_owned()
}

/// Split trailing command-line tokens respecting single and double quotes.
#[cfg(any(windows, test))]
fn split_shell_args(input: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut in_token = false;
    for ch in input.chars() {
        match quote {
            Some(q) if ch == q => quote = None,
            Some(_) => {
                current.push(ch);
                in_token = true;
            }
            None if ch == '"' || ch == '\'' => {
                quote = Some(ch);
                in_token = true;
            }
            None if ch.is_whitespace() => {
                if in_token {
                    args.push(expand_tilde(&std::mem::take(&mut current)));
                    in_token = false;
                }
            }
            None => {
                current.push(ch);
                in_token = true;
            }
        }
    }
    if in_token {
        args.push(expand_tilde(&current));
    }
    args
}

/// Extract `(script_path, trailing_args)` after a PowerShell `-File ` marker.
#[cfg(any(windows, test))]
fn parse_powershell_file_rest(rest: &str) -> Option<(String, Vec<String>)> {
    let trimmed = rest.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (raw_script, trailing) = if let Some(after_quote) = trimmed.strip_prefix('"') {
        let end = after_quote.find('"')?;
        (&after_quote[..end], after_quote[end + 1..].trim())
    } else if let Some(after_quote) = trimmed.strip_prefix('\'') {
        let end = after_quote.find('\'')?;
        (&after_quote[..end], after_quote[end + 1..].trim())
    } else {
        match trimmed.find(char::is_whitespace) {
            Some(idx) => (&trimmed[..idx], trimmed[idx..].trim()),
            None => (trimmed, ""),
        }
    };
    if raw_script.is_empty() {
        return None;
    }
    Some((expand_tilde(raw_script), split_shell_args(trailing)))
}

async fn read_bounded(reader: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader
        .take(OUTPUT_LIMIT + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() as u64 > OUTPUT_LIMIT {
        return Err(std::io::Error::other("hook output exceeds 1 MiB"));
    }
    Ok(bytes)
}

async fn execute(
    hook: &Hook,
    payload: &Value,
    deadline: Duration,
) -> Result<HookOutput, AthenaError> {
    let expanded_command = expand_tilde(&hook.command);
    #[cfg(windows)]
    let mut command = {
        // Antigravity examples commonly quote the PowerShell `-File` path and
        // may append script arguments after it. Calling PowerShell directly
        // avoids cmd.exe passing literal quote characters to `-File`.
        if let Some(start) = expanded_command.find(" -File ") {
            let prefix = &expanded_command[..start];
            let rest = &expanded_command[start + 7..];
            if let Some((script, trailing)) = parse_powershell_file_rest(rest) {
                let mut c = Command::new(
                    prefix
                        .split_whitespace()
                        .next()
                        .unwrap_or("powershell"),
                );
                c.args([
                    "-NoLogo",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    &script,
                ]);
                c.args(trailing);
                c.creation_flags(0x08000000);
                c
            } else {
                let mut c = Command::new("cmd");
                c.raw_arg(format!("/d /s /c \"{expanded_command}\""));
                c.creation_flags(0x08000000);
                c
            }
        } else {
            let mut c = Command::new("cmd");
            c.raw_arg(format!("/d /s /c \"{expanded_command}\""));
            c.creation_flags(0x08000000);
            c
        }
    };
    #[cfg(not(windows))]
    let mut command = {
        let mut c = Command::new("sh");
        c.args(["-c", &expanded_command]);
        c
    };
    std::fs::create_dir_all(&hook.plugin_data)?;
    // Antigravity hooks.md specifies that hooks run with CWD set to the
    // directory containing hooks.json (not payload["cwd"]).
    let mut child = command
        .current_dir(&hook.hook_dir)
        .env("PLUGIN_ROOT", &hook.plugin_root)
        .env("PLUGIN_DATA", &hook.plugin_data)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| config_error("missing hook stdin"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| config_error("missing hook stdout"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| config_error("missing hook stderr"))?;
    let mut input = serde_json::to_vec(payload)?;
    input.push(b'\n');
    let execution = tokio::time::timeout(deadline, async {
        let write = async {
            stdin.write_all(&input).await?;
            stdin.shutdown().await?;
            drop(stdin);
            Ok::<_, std::io::Error>(())
        };
        let (_, stdout, stderr, status) = tokio::try_join!(
            write,
            read_bounded(stdout),
            read_bounded(stderr),
            child.wait()
        )?;
        Ok::<_, std::io::Error>((stdout, stderr, status))
    })
    .await;
    let (stdout, stderr, status) = match execution {
        Ok(Ok(output)) => output,
        error => {
            #[cfg(windows)]
            if let Some(id) = child.id() {
                let _ = tokio::time::timeout(
                    Duration::from_millis(500),
                    Command::new("taskkill")
                        .args(["/PID", &id.to_string(), "/T", "/F"])
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .creation_flags(0x08000000)
                        .status(),
                )
                .await;
            }
            let _ = tokio::time::timeout(Duration::from_millis(500), child.kill()).await;
            return Err(AthenaError::Protocol(match error {
                Err(_) => format!(
                    "{} hook timed out after {} ms",
                    hook.event,
                    deadline.as_millis()
                ),
                Ok(Err(e)) => format!("{} hook failed: {e}", hook.event),
                Ok(Ok(_)) => unreachable!(),
            }));
        }
    };
    if !status.success() {
        return Err(AthenaError::Protocol(format!(
            "{} hook exited {status}: {}",
            hook.event,
            String::from_utf8_lossy(&stderr)
        )));
    }
    if stdout.iter().all(u8::is_ascii_whitespace) {
        return Ok(HookOutput::default());
    }
    if !serde_json::from_slice::<Value>(&stdout)?.is_object() {
        return Err(config_error("hook stdout must be a JSON object"));
    }
    Ok(serde_json::from_slice(&stdout)?)
}

pub fn invocation_payload(request: Value, step_idx: usize) -> Value {
    json!({"invocation":request,"stepIdx":step_idx})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_plugin_data_directory_avoids_platform_data() {
        let root = Path::new("workspace/plugin");
        assert_eq!(
            plugin_data_path(root, Some(PathBuf::from("isolated-data")), || {
                panic!("platform data consulted despite explicit ATHENA_DATA_DIR")
            }).unwrap(),
            Path::new("isolated-data").join("plugins/plugin"),
        );
        assert_eq!(
            plugin_data_path(root, None, || Some(PathBuf::from("platform-data"))).unwrap(),
            Path::new("platform-data").join("athena-harness/plugins/plugin"),
        );
        assert_eq!(
            plugin_data_path(root, None, || None).unwrap(),
            root.join(".data/athena-harness/plugins/plugin"),
        );
        assert!(plugin_data_path(root, Some(PathBuf::new()), || {
            panic!("empty explicit ATHENA_DATA_DIR fell back to platform data")
        }).unwrap_err().to_string().contains("ATHENA_DATA_DIR must not be empty"));
    }

    #[test]
    fn parses_powershell_file_script_and_trailing_args() {
        let (script, args) = parse_powershell_file_rest(r#""C:\my scripts\hook.ps1" --flag "hello world" plain"#).unwrap();
        assert_eq!(script, r"C:\my scripts\hook.ps1");
        assert_eq!(args, vec!["--flag", "hello world", "plain"]);

        let (script, args) = parse_powershell_file_rest("hook.ps1 arg1 arg2").unwrap();
        assert_eq!(script, "hook.ps1");
        assert_eq!(args, vec!["arg1", "arg2"]);
    }
}
