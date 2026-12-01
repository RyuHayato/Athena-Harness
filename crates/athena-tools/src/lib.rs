//! Polymorphic editing and workspace tools.
pub mod diagnostics;
pub mod edit;
pub mod git_inspect;
pub mod isolated;
pub mod list_dir;
pub mod paths;
pub mod preview_diff;
pub mod repomap;
pub mod shadow_git;
pub mod symbols;
pub mod shell;
#[cfg(test)]
mod tests;
pub mod text;
pub mod truncator;
pub mod worktree;
use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, DiagnosticEntry, EditStrategy,
    SandboxMode, Tool, ToolExecutionContext, ToolOutput, ToolSchema, ToolsetProvider,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Mutex;

#[derive(Default)]
pub struct AthenaToolset {
    shadow: Arc<shadow_git::ShadowGit>,
    shell_tasks: Arc<shell::ShellRegistry>,
    todos: Arc<Mutex<HashMap<String, Vec<TodoItem>>>>,
}
impl AthenaToolset {
    pub fn new() -> Self {
        Self::default()
    }
}
struct NoopApproval;
#[async_trait]
impl ApprovalGate for NoopApproval {
    async fn request_approval(&self, _: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::Deny {
            feedback: Some("no approval handler configured".into()),
        })
    }
}
fn output(s: String) -> Result<ToolOutput, AthenaError> {
    Ok(ToolOutput {
        output: s,
        is_error: false,
        metadata: Default::default(),
    })
}
fn output_with_metadata(s: String, metadata: Value) -> Result<ToolOutput, AthenaError> {
    let mut result = output(s)?;
    if let Some(values) = metadata.as_object() {
        result
            .metadata
            .extend(values.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    Ok(result)
}
fn argstr<'a>(args: &'a Value, key: &str) -> Result<&'a str, AthenaError> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| AthenaError::Tool {
            tool: "arguments".into(),
            message: format!("missing string argument {key}"),
        })
}
fn path_in_ctx(
    raw: &str,
    ctx: &ToolExecutionContext,
    must_exist: bool,
) -> Result<PathBuf, AthenaError> {
    paths::resolve(
        &ctx.cwd,
        raw,
        ctx.sandbox_mode == SandboxMode::Restricted,
        must_exist,
        false,
    )
}
fn future_path_in_ctx(raw: &str, ctx: &ToolExecutionContext) -> Result<PathBuf, AthenaError> {
    let input = paths::strip_verbatim(Path::new(raw));
    if ctx.sandbox_mode == SandboxMode::Restricted
        && input
            .components()
            .any(|p| matches!(p, std::path::Component::ParentDir))
    {
        return Err(AthenaError::Tool {
            tool: "worktree".into(),
            message: "worktree path may not contain '..'".into(),
        });
    }
    paths::resolve(
        &ctx.cwd,
        raw,
        ctx.sandbox_mode == SandboxMode::Restricted,
        false,
        false,
    )
}
struct ReadTool;
struct WriteFileTool;
struct EditTool {
    strategy: EditStrategy,
}
struct ShellTool(Arc<shell::ShellRegistry>);
struct GrepTool;
struct DiagnosticsTool;
struct ListDirTool;
struct PreviewDiffTool;
struct WorktreeCreateTool;
struct WorktreeListTool;
struct WorktreeDiffTool;
struct WorktreePruneTool;
struct ShellOutputTool(Arc<shell::ShellRegistry>);
struct ShellKillTool(Arc<shell::ShellRegistry>);
struct GlobTool;
struct TodoWriteTool(Arc<Mutex<HashMap<String, Vec<TodoItem>>>>);
struct TodoReadTool(Arc<Mutex<HashMap<String, Vec<TodoItem>>>>);
struct WorktreeApplyTool;
struct WorktreeRemoveTool;
struct OutlineFileTool;
struct FindReferencesTool;
struct BatchEditTool;
struct ReadManyFilesTool;
struct GitInspectTool;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TodoItem {
    id: String,
    content: String,
    status: TodoStatus,
}
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum TodoStatus {
    Pending,
    InProgress,
    Completed,
}

fn parse_hash_edits(args: &Value) -> Result<Vec<edit::hashline::HashEdit>, AthenaError> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct EditArgs {
        operation: String,
        start_line: usize,
        start_hash: String,
        end_line: Option<usize>,
        end_hash: Option<String>,
        #[serde(default)]
        replacement: String,
    }
    let fail = |message: String| AthenaError::Tool {
        tool: "hashline_edit".into(),
        message,
    };
    let raw = if let Some(edits) = args.get("edits") {
        if [
            "operation",
            "start_line",
            "start_hash",
            "end_line",
            "end_hash",
            "replacement",
        ]
        .iter()
        .any(|key| args.get(*key).is_some())
        {
            return Err(fail(
                "provide either edits or a single edit, not both".into(),
            ));
        }
        let edits = edits
            .as_array()
            .ok_or_else(|| fail("edits must be an array".into()))?;
        if edits.is_empty() {
            return Err(fail("edits must not be empty".into()));
        }
        edits.clone()
    } else {
        let mut edit = args
            .as_object()
            .cloned()
            .ok_or_else(|| fail("expected object arguments".into()))?;
        edit.remove("path");
        vec![Value::Object(edit)]
    };
    raw.into_iter()
        .map(|item| {
            let item: EditArgs =
                serde_json::from_value(item).map_err(|error| fail(error.to_string()))?;
            let kind = match item.operation.as_str() {
                "replace_range" => edit::hashline::HashEditKind::ReplaceRange,
                "insert_after" => edit::hashline::HashEditKind::InsertAfter,
                "delete_range" => edit::hashline::HashEditKind::DeleteRange,
                _ => return Err(fail(format!("unknown operation: {}", item.operation))),
            };
            Ok(edit::hashline::HashEdit {
                kind,
                start_line: item.start_line,
                start_hash: item.start_hash,
                end_line: item.end_line,
                end_hash: item.end_hash,
                replacement: item.replacement,
            })
        })
        .collect()
}

#[async_trait]
impl Tool for DiagnosticsTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "diagnostics".into(),
            description: "Collect structured compiler diagnostics for changed files, or detect workspace languages when no paths are supplied".into(),
            input_schema: json!({"type":"object","properties":{"changed_paths":{"type":"array","items":{"type":"string"}}},"additionalProperties":false}),
            defer_loading: false, read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let mut paths = Vec::new();
        if let Some(raw_paths) = args.get("changed_paths") {
            let raw_paths = raw_paths.as_array().ok_or_else(|| AthenaError::Tool {
                tool: "diagnostics".into(),
                message: "changed_paths must be an array of paths".into(),
            })?;
            for path in raw_paths {
                let path = path.as_str().ok_or_else(|| AthenaError::Tool {
                    tool: "diagnostics".into(),
                    message: "changed_paths entries must be strings".into(),
                })?;
                // Deleted paths are useful language signals too.
                paths.push(future_path_in_ctx(path, ctx)?);
            }
        }
        let diagnostics = diagnostics::collect_diagnostics(&ctx.cwd, &paths).await?;
        output(serde_json::to_string(&diagnostics)?)
    }
}

#[async_trait]
impl Tool for ListDirTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "list_dir".into(),
            description: "List a bounded, gitignore-aware directory tree with file sizes".into(),
            input_schema: json!({"type":"object","properties":{"path":{"type":"string"},"max_depth":{"type":"integer","minimum":0},"max_entries":{"type":"integer","minimum":0},"max_bytes":{"type":"integer","minimum":0}},"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let raw_path = if args.get("path").is_some() {
            argstr(&args, "path")?
        } else {
            "."
        };
        let path = path_in_ctx(raw_path, ctx, true)?;
        output(list_dir::list_dir(
            &path,
            bounded_usize(&args, "max_depth", 4, 32)?,
            bounded_usize(&args, "max_entries", 500, 10_000)?,
            bounded_usize(&args, "max_bytes", 32_768, 131_072)?,
        )?)
    }
}

fn bounded_usize(
    args: &Value,
    key: &str,
    default: usize,
    maximum: usize,
) -> Result<usize, AthenaError> {
    match args.get(key) {
        None => Ok(default),
        Some(value) => value
            .as_u64()
            .map(|n| n.min(maximum as u64) as usize)
            .ok_or_else(|| AthenaError::Tool {
                tool: "arguments".into(),
                message: format!("{key} must be a nonnegative integer"),
            }),
    }
}

#[async_trait]
impl Tool for PreviewDiffTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "preview_diff".into(),
            description: "Preview a structured patch or unique string replacement as a unified diff without changing files".into(),
            input_schema: json!({"type":"object","properties":{"patch":{"type":"string"},"path":{"type":"string"},"old_string":{"type":"string"},"new_string":{"type":"string"},"max_bytes":{"type":"integer","minimum":0}},"oneOf":[{"required":["patch"],"not":{"anyOf":[{"required":["path"]},{"required":["old_string"]},{"required":["new_string"]}]}},{"required":["path","old_string","new_string"],"not":{"required":["patch"]}}],"additionalProperties":false}),
            defer_loading: false, read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let max_bytes = bounded_usize(&args, "max_bytes", 65_536, 262_144)?;
        let root = ctx.cwd.canonicalize()?;
        let changes = if args.get("patch").is_some() {
            if ["path", "old_string", "new_string"]
                .iter()
                .any(|key| args.get(*key).is_some())
            {
                return Err(AthenaError::Tool {
                    tool: "preview_diff".into(),
                    message: "provide a patch or a replacement, not both".into(),
                });
            }
            edit::apply_patch::preview_patch_with_mode(
                &root,
                argstr(&args, "patch")?,
                ctx.sandbox_mode == SandboxMode::Restricted,
            )?
        } else {
            let path = path_in_ctx(argstr(&args, "path")?, ctx, true)?;
            let original = std::fs::read_to_string(&path)?;
            let changed = edit::str_replace::preview_replace(
                &original,
                argstr(&args, "old_string")?,
                argstr(&args, "new_string")?,
            )?;
            std::collections::BTreeMap::from([(path, Some(changed))])
        };
        output(preview_diff::render_changes(&root, &changes, max_bytes)?)
    }
}
#[async_trait]
impl Tool for WriteFileTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "write_file".into(),
            description:
                "Create a new UTF-8 file or overwrite an existing file inside the workspace".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "File path relative to workspace or absolute inside workspace" },
                    "content": { "type": "string", "description": "Full UTF-8 file contents to write" },
                    "overwrite": { "type": "boolean", "description": "Allow replacing an existing file (defaults to true)" }
                },
                "required": ["path", "content"],
                "additionalProperties": false
            }),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(&self, a: Value, c: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        let raw_path = argstr(&a, "path")?;
        let content = argstr(&a, "content")?;
        let overwrite = a.get("overwrite").and_then(Value::as_bool).unwrap_or(true);
        let candidate = paths::resolve(
            &c.cwd,
            raw_path,
            c.sandbox_mode == SandboxMode::Restricted,
            false,
            true,
        )?;
        if candidate.exists() && !overwrite {
            return Err(AthenaError::Tool {
                tool: "write_file".into(),
                message: format!("file already exists: {}", candidate.display()),
            });
        }
        if let Some(parent) = candidate.parent() {
            std::fs::create_dir_all(parent)?;
        }
        paths::atomic_write(&candidate, content.as_bytes())?;
        output(format!(
            "wrote {} bytes to {}",
            content.len(),
            candidate.display()
        ))
    }
}
#[async_trait]
impl Tool for ReadTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "read_file".into(),
            description: "Read UTF-8 text with optional line range and hashline anchors".into(),
            input_schema: json!({"type":"object","properties":{"path":{"type":"string"},"start_line":{"type":"integer"},"end_line":{"type":"integer"},"include_hashes":{"type":"boolean"}},"required":["path"]}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(&self, a: Value, c: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        let p = argstr(&a, "path")?;
        let opts = edit::read_file::ReadFileOptions {
            start_line: a
                .get("start_line")
                .and_then(Value::as_u64)
                .map(|x| x as usize),
            end_line: a
                .get("end_line")
                .and_then(Value::as_u64)
                .map(|x| x as usize),
            include_hashes: a
                .get("include_hashes")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            ..Default::default()
        };
        output(edit::read_file::read_file(
            path_in_ctx(p, c, true)?,
            &opts,
            c,
        )?)
    }
}
#[async_trait]
impl Tool for EditTool {
    fn schema(&self) -> ToolSchema {
        let (name, description, input_schema) = match self.strategy {
            EditStrategy::ApplyPatch => (
                "apply_patch",
                "Apply an OpenAI V4A structured patch (*** Begin Patch ... *** End Patch)",
                json!({
                    "type": "object",
                    "properties": {
                        "patch": {
                            "type": "string",
                            "description": "Structured patch starting with '*** Begin Patch' and ending with '*** End Patch'"
                        }
                    },
                    "required": ["patch"],
                    "additionalProperties": false
                }),
            ),
            EditStrategy::StrReplace => (
                "str_replace",
                "Replace a unique string, tolerating line endings and a uniform indentation shift when exact matching fails",
                json!({
                    "type": "object",
                    "properties": {
                        "path": { "type": "string" },
                        "old_string": { "type": "string" },
                        "new_string": { "type": "string" }
                    },
                    "required": ["path", "old_string", "new_string"],
                    "additionalProperties": false
                }),
            ),
            EditStrategy::Hashline => (
                "hashline_edit",
                "Apply stale-read-safe content-hash anchored line edits from read_file line:hash| anchors",
                json!({
                    "type": "object",
                    "properties": {
                        "path": { "type": "string" },
                        "operation": { "type": "string", "enum": ["replace_range", "insert_after", "delete_range"] },
                        "start_line": { "type": "integer" },
                        "start_hash": { "type": "string" },
                        "end_line": { "type": "integer" },
                        "end_hash": { "type": "string" },
                        "replacement": { "type": "string" },
                        "edits": {
                            "type": "array", "minItems": 1,
                            "items": {
                                "type": "object",
                                "properties": {
                                    "operation": { "type": "string", "enum": ["replace_range", "insert_after", "delete_range"] },
                                    "start_line": { "type": "integer", "minimum": 1 },
                                    "start_hash": { "type": "string" },
                                    "end_line": { "type": "integer", "minimum": 1 },
                                    "end_hash": { "type": "string" },
                                    "replacement": { "type": "string" }
                                },
                                "required": ["operation", "start_line", "start_hash"],
                                "additionalProperties": false
                            }
                        }
                    },
                    "required": ["path"],
                    "oneOf": [
                        { "required": ["operation", "start_line", "start_hash"], "not": { "required": ["edits"] } },
                        { "required": ["edits"], "not": { "anyOf": [
                            {"required":["operation"]}, {"required":["start_line"]}, {"required":["start_hash"]},
                            {"required":["end_line"]}, {"required":["end_hash"]}, {"required":["replacement"]}
                        ] } }
                    ],
                    "additionalProperties": false
                }),
            ),
        };
        ToolSchema {
            name: name.into(),
            description: description.into(),
            input_schema,
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(&self, a: Value, c: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        let result = match self.strategy {
            EditStrategy::ApplyPatch => {
                let patch = argstr(&a, "patch")?;
                edit::apply_patch::apply_patch_with_mode(
                    &c.cwd,
                    patch,
                    c.sandbox_mode == SandboxMode::Restricted,
                )?;
                "patch applied".to_string()
            }
            EditStrategy::StrReplace => {
                let p = paths::resolve(
                    &c.cwd,
                    argstr(&a, "path")?,
                    c.sandbox_mode == SandboxMode::Restricted,
                    true,
                    true,
                )?;
                edit::str_replace::str_replace(
                    p,
                    argstr(&a, "old_string")?,
                    argstr(&a, "new_string")?,
                )?;
                "replacement applied".to_string()
            }
            EditStrategy::Hashline => {
                let p = paths::resolve(
                    &c.cwd,
                    argstr(&a, "path")?,
                    c.sandbox_mode == SandboxMode::Restricted,
                    true,
                    true,
                )?;
                let edits = parse_hash_edits(&a).map_err(|error| {
                    let text = std::fs::read_to_string(&p).unwrap_or_default();
                    edit::error_with_neighborhood(
                        "hashline_edit",
                        error,
                        &text,
                        "",
                        a.get("start_line")
                            .and_then(Value::as_u64)
                            .and_then(|n| usize::try_from(n).ok()),
                    )
                })?;
                edit::hashline::apply_hashline_edits(p, &edits).map_err(edit::render_error)?;
                "edit applied".to_string()
            }
        };
        output(result)
    }
}
#[async_trait]
impl Tool for ShellTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "shell".into(),
            description: "Run a shell command with timeout and approval checks".into(),
            input_schema: json!({"type":"object","properties":{"command":{"type":"string"},"timeout_ms":{"type":"integer"},"cwd":{"type":"string"},"background":{"type":"boolean"}},"required":["command"],"additionalProperties":false}),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(&self, a: Value, c: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        let cwd = if let Some(raw) = a.get("cwd").and_then(Value::as_str) {
            let resolved = path_in_ctx(raw, c, true)?;
            if !resolved.is_dir() {
                return Err(AthenaError::Tool {
                    tool: "shell".into(),
                    message: "cwd must be a directory".into(),
                });
            }
            resolved
        } else {
            c.cwd.clone()
        };
        let command = argstr(&a, "command")?;
        if a.get("background")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            let value = self.0.spawn_background(command, &cwd, c).await?;
            return output(value.to_string());
        }
        let outcome = shell::run_shell_outcome_at(
            command,
            a.get("timeout_ms")
                .and_then(Value::as_u64)
                .unwrap_or(30_000),
            c,
            &cwd,
        )
        .await?;
        let mut metadata = outcome.metadata();
        metadata["command"] = json!(command);
        metadata["cwd"] = json!(cwd.to_string_lossy());
        let mut result = output_with_metadata(outcome.output, metadata)?;
        result.is_error = !outcome.success;
        Ok(result)
    }
}

#[async_trait]
impl Tool for ShellOutputTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "shell_output".into(),
            description: "Read recent output and status for a background shell task".into(),
            input_schema: json!({"type":"object","properties":{"task_id":{"type":"string"}},"required":["task_id"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        output(
            self.0
                .task_output(&ctx.session_id, argstr(&args, "task_id")?)
                .await?
                .to_string(),
        )
    }
}

#[async_trait]
impl Tool for ShellKillTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "shell_kill".into(),
            description: "Terminate a background shell task and its process tree".into(),
            input_schema: json!({"type":"object","properties":{"task_id":{"type":"string"}},"required":["task_id"],"additionalProperties":false}),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        output(
            self.0
                .kill_task(&ctx.session_id, argstr(&args, "task_id")?)
                .await?
                .to_string(),
        )
    }
}
#[async_trait]
impl Tool for GrepTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "grep_search".into(),
            description: "Search non-ignored workspace text files in deterministic bounded pages; repeat with the returned continuation and unchanged search arguments/workspace".into(),
            input_schema: json!({"type":"object","properties":{"pattern":{"type":"string"},"path":{"type":"string"},"include":{"type":"string"},"case_insensitive":{"type":"boolean"},"context_lines":{"type":"integer","minimum":0},"max_results":{"type":"integer","minimum":0},"continuation":{"type":"string","maxLength":4096}},"required":["pattern"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(&self, a: Value, c: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        let search_path = a
            .get("path")
            .and_then(Value::as_str)
            .map(|p| path_in_ctx(p, c, true))
            .transpose()?;
        let root = c.cwd.clone();
        let pattern = argstr(&a, "pattern")?.to_owned();
        let include = a.get("include").and_then(Value::as_str).map(str::to_owned);
        let case_insensitive = a
            .get("case_insensitive")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let context_lines = bounded_usize(&a, "context_lines", 0, 20)?;
        let max_results = bounded_usize(&a, "max_results", 200, 5000)?;
        let continuation = a
            .get("continuation")
            .map(|_| argstr(&a, "continuation").map(str::to_owned))
            .transpose()?;
        let page = tokio::task::spawn_blocking(move || {
            repomap::grep_search_page(
                &root,
                &pattern,
                repomap::GrepOptions {
                    path: search_path.as_deref(),
                    include: include.as_deref(),
                    case_insensitive,
                    context_lines,
                    max_results,
                },
                continuation.as_deref(),
            )
        })
        .await
        .map_err(|error| AthenaError::Tool {
            tool: "grep_search".into(),
            message: error.to_string(),
        })?
        .map_err(|message| AthenaError::Tool {
            tool: "grep_search".into(),
            message,
        })?;
        let rendered = page.render("grep_search");
        output_with_metadata(rendered, serde_json::to_value(page)?)
    }
}

#[async_trait]
impl Tool for GlobTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "glob_search".into(),
            description: "Find gitignore-aware workspace paths in deterministic bounded pages; repeat with the returned continuation and unchanged search arguments/workspace".into(),
            input_schema: json!({"type":"object","properties":{"pattern":{"type":"string"},"path":{"type":"string"},"max_results":{"type":"integer","minimum":0},"continuation":{"type":"string","maxLength":4096}},"required":["pattern"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let path = args
            .get("path")
            .and_then(Value::as_str)
            .map(|p| path_in_ctx(p, ctx, true))
            .transpose()?;
        let root = ctx.cwd.clone();
        let pattern = argstr(&args, "pattern")?.to_owned();
        let max_results = bounded_usize(&args, "max_results", 200, 5000)?;
        let continuation = args
            .get("continuation")
            .map(|_| argstr(&args, "continuation").map(str::to_owned))
            .transpose()?;
        let page = tokio::task::spawn_blocking(move || {
            repomap::glob_search_page(
                &root,
                path.as_deref(),
                &pattern,
                max_results,
                continuation.as_deref(),
            )
        })
        .await
        .map_err(|error| AthenaError::Tool {
            tool: "glob_search".into(),
            message: error.to_string(),
        })?
        .map_err(|message| AthenaError::Tool {
            tool: "glob_search".into(),
            message,
        })?;
        let rendered = page.render("glob_search");
        output_with_metadata(rendered, serde_json::to_value(page)?)
    }
}

#[async_trait]
impl Tool for TodoWriteTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "todo_write".into(),
            description: "Replace the current session checklist".into(),
            input_schema: json!({"type":"object","properties":{"todos":{"type":"array","items":{"type":"object","properties":{"id":{"type":"string"},"content":{"type":"string"},"status":{"type":"string","enum":["pending","in_progress","completed"]}},"required":["id","content","status"],"additionalProperties":false}}},"required":["todos"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let todos: Vec<TodoItem> =
            serde_json::from_value(args.get("todos").cloned().ok_or_else(|| {
                AthenaError::Tool {
                    tool: "todo_write".into(),
                    message: "missing todos array".into(),
                }
            })?)?;
        let mut ids = std::collections::HashSet::new();
        let active = todos
            .iter()
            .filter(|t| matches!(t.status, TodoStatus::InProgress))
            .count();
        if active > 1
            || todos.iter().any(|t| {
                t.id.trim().is_empty() || t.content.trim().is_empty() || !ids.insert(t.id.clone())
            })
        {
            return Err(AthenaError::Tool { tool: "todo_write".into(), message: "todo IDs and content must be nonempty and unique, with at most one in_progress item".into() });
        }
        let mut store = self.0.lock().await;
        store.insert(ctx.session_id.clone(), todos.clone());
        let rendered = render_todos(&todos);
        output_with_metadata(rendered, json!({"todos":todos}))
    }
}

#[async_trait]
impl Tool for TodoReadTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "todo_read".into(),
            description: "Read the current session checklist".into(),
            input_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        _: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let todos = self
            .0
            .lock()
            .await
            .get(&ctx.session_id)
            .cloned()
            .unwrap_or_default();
        output_with_metadata(render_todos(&todos), json!({"todos":todos}))
    }
}

fn render_todos(todos: &[TodoItem]) -> String {
    todos
        .iter()
        .map(|todo| {
            let (mark, status) = match todo.status {
                TodoStatus::Pending => (" ", "pending"),
                TodoStatus::InProgress => ("~", "in_progress"),
                TodoStatus::Completed => ("x", "completed"),
            };
            format!("- [{mark}] {} ({status}): {}", todo.id, todo.content)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[async_trait]
impl Tool for WorktreeApplyTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "worktree_apply".into(),
            description: "Apply changes from a managed worktree to the workspace".into(),
            input_schema: json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"],"additionalProperties":false}),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let path = future_path_in_ctx(argstr(&args, "path")?, ctx)?;
        let root = ctx.cwd.clone();
        tokio::task::spawn_blocking(move || worktree::apply(&root, &path))
            .await
            .map_err(|e| AthenaError::Tool {
                tool: "worktree_apply".into(),
                message: e.to_string(),
            })??;
        output("Applied managed worktree changes".into())
    }
}

#[async_trait]
impl Tool for WorktreeRemoveTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "worktree_remove".into(),
            description: "Remove a managed worktree".into(),
            input_schema: json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"],"additionalProperties":false}),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let path = future_path_in_ctx(argstr(&args, "path")?, ctx)?;
        let root = ctx.cwd.clone();
        tokio::task::spawn_blocking(move || worktree::remove(&root, &path))
            .await
            .map_err(|e| AthenaError::Tool {
                tool: "worktree_remove".into(),
                message: e.to_string(),
            })??;
        output("Removed managed worktree".into())
    }
}

#[async_trait]
impl Tool for WorktreeCreateTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "worktree_create".into(),
            description: "Create an isolated Git worktree on a new branch under the workspace"
                .into(),
            input_schema: json!({"type":"object","properties":{"path":{"type":"string","description":"Worktree directory, relative to the workspace root or an absolute path within it"},"branch":{"type":"string"}},"required":["path","branch"],"additionalProperties":false}),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let path = future_path_in_ctx(argstr(&args, "path")?, ctx)?;
        let branch = argstr(&args, "branch")?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let root = ctx.cwd.clone();
        let branch = branch.to_string();
        let worktree_path = path.clone();
        let worktree_branch = branch.clone();
        tokio::task::spawn_blocking(move || {
            worktree::create(&root, &worktree_path, &worktree_branch)
        })
        .await
        .map_err(|e| AthenaError::Tool {
            tool: "worktree_create".into(),
            message: e.to_string(),
        })??;
        output(format!(
            "Created worktree {} on branch {branch}",
            path.display()
        ))
    }
}
#[async_trait]
impl Tool for WorktreeListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "worktree_list".into(),
            description: "List Git worktrees for the workspace repository".into(),
            input_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        _: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let root = ctx.cwd.clone();
        let paths = tokio::task::spawn_blocking(move || worktree::list(&root))
            .await
            .map_err(|e| AthenaError::Tool {
                tool: "worktree_list".into(),
                message: e.to_string(),
            })??;
        output(
            paths
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join("\n"),
        )
    }
}
#[async_trait]
impl Tool for WorktreeDiffTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "worktree_diff".into(),
            description: "Show a diff between two Git revisions".into(),
            input_schema: json!({"type":"object","properties":{"base":{"type":"string"},"head":{"type":"string"}},"required":["base","head"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let base = argstr(&args, "base")?;
        let head = argstr(&args, "head")?;
        if [base, head].iter().any(|reference| {
            reference.starts_with('-') || reference.chars().any(char::is_whitespace)
        }) {
            return Err(AthenaError::Tool {
                tool: "worktree_diff".into(),
                message: "revision names may not begin with '-' or contain whitespace".into(),
            });
        }
        let root = ctx.cwd.clone();
        let base = base.to_string();
        let head = head.to_string();
        output(
            tokio::task::spawn_blocking(move || worktree::diff(&root, &base, &head))
                .await
                .map_err(|e| AthenaError::Tool {
                    tool: "worktree_diff".into(),
                    message: e.to_string(),
                })??,
        )
    }
}
#[async_trait]
impl Tool for WorktreePruneTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "worktree_prune".into(),
            description: "Prune stale Git worktree metadata".into(),
            input_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(
        &self,
        _: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let root = ctx.cwd.clone();
        tokio::task::spawn_blocking(move || worktree::prune(&root))
            .await
            .map_err(|e| AthenaError::Tool {
                tool: "worktree_prune".into(),
                message: e.to_string(),
            })??;
        output("Pruned stale worktree metadata".into())
    }
}

#[async_trait]
impl Tool for OutlineFileTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "outline_file".into(),
            description: "Hierarchical symbol outline for a source file (Rust, TypeScript/JavaScript, Python, Go) with line:hash anchors for hashline edits".into(),
            input_schema: json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let path = path_in_ctx(argstr(&args, "path")?, ctx, true)?;
        let rendered = tokio::task::spawn_blocking(move || -> Result<String, AthenaError> {
            let bytes = std::fs::read(&path)?;
            if crate::text::is_binary(&bytes) {
                return Ok(format!(
                    "[binary file: {} ({} bytes) — skipped text rendering]",
                    path.display(),
                    bytes.len()
                ));
            }
            let text = String::from_utf8(bytes).map_err(|error| AthenaError::Tool {
                tool: "outline_file".into(),
                message: error.to_string(),
            })?;
            let Some(language) = crate::symbols::language_of(&path) else {
                return Ok("(no symbols: unsupported language)".into());
            };
            let rendered = crate::symbols::render_outline(language, &text);
            if rendered.is_empty() {
                return Ok("(no symbols found)".into());
            }
            Ok(rendered)
        })
        .await
        .map_err(|error| AthenaError::Tool {
            tool: "outline_file".into(),
            message: error.to_string(),
        })??;
        output(rendered)
    }
}

#[async_trait]
impl Tool for FindReferencesTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "find_references".into(),
            description: "Word-boundary identifier search across the workspace classifying hits into [definition], [import], and [reference] with file:line context".into(),
            input_schema: json!({"type":"object","properties":{"identifier":{"type":"string","description":"Bare identifier to search for"},"path":{"type":"string"},"max_results":{"type":"integer","minimum":0}},"required":["identifier"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let identifier = argstr(&args, "identifier")?.to_owned();
        let path = args
            .get("path")
            .and_then(Value::as_str)
            .map(|p| path_in_ctx(p, ctx, true))
            .transpose()?;
        let max_results = bounded_usize(&args, "max_results", 200, 2000)?;
        let root = ctx.cwd.clone();
        let hits = tokio::task::spawn_blocking(move || {
            repomap::find_references(&root, path.as_deref(), &identifier, max_results)
        })
        .await
        .map_err(|error| AthenaError::Tool {
            tool: "find_references".into(),
            message: error.to_string(),
        })?
        .map_err(|message| AthenaError::Tool {
            tool: "find_references".into(),
            message,
        })?;
        let rendered = hits
            .iter()
            .map(|hit| format!("{}:{}: [{}] {}", hit.path, hit.line, hit.kind, hit.text))
            .collect::<Vec<_>>()
            .join("\n");
        output(rendered)
    }
}

#[async_trait]
impl Tool for BatchEditTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "batch_edit".into(),
            description: "Multi-file atomic edit transaction: every operation is computed in memory first (chained operations on one file compose); if any operation fails nothing is written. Supports str_replace, hashline, and write operations plus dry_run previews".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "operations": {
                        "type": "array", "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "path": { "type": "string" },
                                "kind": { "type": "string", "enum": ["str_replace", "hashline", "write"] },
                                "old_string": { "type": "string" },
                                "new_string": { "type": "string" },
                                "content": { "type": "string" },
                                "overwrite": { "type": "boolean" },
                                "operation": { "type": "string", "enum": ["replace_range", "insert_after", "delete_range"] },
                                "start_line": { "type": "integer" },
                                "start_hash": { "type": "string" },
                                "end_line": { "type": "integer" },
                                "end_hash": { "type": "string" },
                                "replacement": { "type": "string" },
                                "edits": { "type": "array" }
                            },
                            "required": ["path", "kind"],
                            "additionalProperties": false
                        }
                    },
                    "dry_run": { "type": "boolean" }
                },
                "required": ["operations"],
                "additionalProperties": false
            }),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let operations = args
            .get("operations")
            .and_then(Value::as_array)
            .ok_or_else(|| AthenaError::Tool {
                tool: "batch_edit".into(),
                message: "operations must be an array".into(),
            })?
            .clone();
        if operations.is_empty() {
            return Err(AthenaError::Tool {
                tool: "batch_edit".into(),
                message: "operations must not be empty".into(),
            });
        }
        let dry_run = args
            .get("dry_run")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let root = ctx.cwd.clone();
        let restricted = ctx.sandbox_mode == SandboxMode::Restricted;
        let result = tokio::task::spawn_blocking(move || -> Result<String, AthenaError> {
            let plan = edit::batch::plan_batch(&root, &operations, restricted)?;
            if dry_run {
                let canonical = crate::paths::strip_verbatim(&root.canonicalize()?);
                return preview_diff::render_changes(&canonical, &plan.staged, 262_144);
            }
            let count = edit::batch::apply_plan(plan)?;
            Ok(format!("batch edit applied to {count} file(s)"))
        })
        .await
        .map_err(|error| AthenaError::Tool {
            tool: "batch_edit".into(),
            message: error.to_string(),
        })??;
        output(result)
    }
}

#[async_trait]
impl Tool for ReadManyFilesTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "read_many_files".into(),
            description: "Batch reader: read up to 20 workspace-confined files in one turn with optional per-file start_line/end_line, a shared max_total_bytes cap (default 128 KiB), and line:hash anchors".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "paths": {
                        "type": "array", "minItems": 1,
                        "items": {
                            "oneOf": [
                                {"type": "string"},
                                {"type": "object",
                                 "properties": {"path": {"type": "string"}, "start_line": {"type": "integer"}, "end_line": {"type": "integer"}},
                                 "required": ["path"], "additionalProperties": false}
                            ]
                        }
                    },
                    "max_total_bytes": { "type": "integer", "minimum": 0 },
                    "include_hashes": { "type": "boolean" }
                },
                "required": ["paths"],
                "additionalProperties": false
            }),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        const MAX_ENTRIES: usize = 20;
        let entries = args
            .get("paths")
            .and_then(Value::as_array)
            .ok_or_else(|| AthenaError::Tool {
                tool: "read_many_files".into(),
                message: "paths must be an array".into(),
            })?;
        if entries.is_empty() {
            return Err(AthenaError::Tool {
                tool: "read_many_files".into(),
                message: "paths must not be empty".into(),
            });
        }
        if entries.len() > MAX_ENTRIES {
            return Err(AthenaError::Tool {
                tool: "read_many_files".into(),
                message: format!("read_many_files accepts at most {MAX_ENTRIES} paths per call"),
            });
        }
        let max_total = bounded_usize(&args, "max_total_bytes", 131_072, 524_288)?;
        let include_hashes = args
            .get("include_hashes")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let mut parsed: Vec<(String, Option<usize>, Option<usize>)> = Vec::new();
        for entry in entries {
            match entry {
                Value::String(raw) => parsed.push((raw.clone(), None, None)),
                Value::Object(map) => {
                    let path = map
                        .get("path")
                        .and_then(Value::as_str)
                        .ok_or_else(|| AthenaError::Tool {
                            tool: "read_many_files".into(),
                            message: "each path entry requires a path".into(),
                        })?
                        .to_owned();
                    let start = map
                        .get("start_line")
                        .and_then(Value::as_u64)
                        .map(|n| n as usize);
                    let end = map.get("end_line").and_then(Value::as_u64).map(|n| n as usize);
                    parsed.push((path, start, end));
                }
                _ => {
                    return Err(AthenaError::Tool {
                        tool: "read_many_files".into(),
                        message: "path entries must be strings or objects".into(),
                    })
                }
            }
        }
        let cwd = crate::paths::strip_verbatim(&ctx.cwd);
        let mut out = String::new();
        for (index, (raw, start, end)) in parsed.iter().enumerate() {
            if out.len() >= max_total {
                out.push_str("[byte budget exhausted; remaining files skipped]\n");
                break;
            }
            let resolved = path_in_ctx(raw, ctx, false)?;
            let relative = crate::paths::strip_verbatim(&resolved)
                .strip_prefix(&cwd)
                .unwrap_or(resolved.as_path())
                .to_string_lossy()
                .replace('\\', "/");
            let range = match (start, end) {
                (Some(s), Some(e)) => format!(" [{s}..={e}]"),
                (Some(s), None) => format!(" [{s}..]"),
                _ => String::new(),
            };
            let header = format!("===== {relative}{range} =====\n");
            let remaining = max_total.saturating_sub(out.len());
            let options = edit::read_file::ReadFileOptions {
                start_line: *start,
                end_line: *end,
                max_bytes: remaining,
                include_hashes,
            };
            let rendered = match edit::read_file::read_file(&resolved, &options, ctx) {
                Ok(text) => text,
                Err(error) => format!("[error reading {relative}: {error}]"),
            };
            let mut block = format!("{header}{rendered}\n");
            if out.len() + block.len() > max_total {
                block = crate::truncator::smart_truncate(&block, max_total - out.len());
                out.push_str(&block);
                if index + 1 < parsed.len() {
                    out.push_str("[byte budget exhausted; remaining files skipped]\n");
                }
                break;
            }
            out.push_str(&block);
        }
        output(out)
    }
}

#[async_trait]
impl Tool for GitInspectTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "git_inspect".into(),
            description: "Read-only git inspection (status, diff, log, show, blame) executed as argument-array argv with no shell, --no-pager/--no-ext-diff, and no approval prompts in Restricted mode".into(),
            input_schema: json!({"type":"object","properties":{"action":{"type":"string","enum":["status","diff","log","show","blame"]},"path":{"type":"string"},"rev":{"type":"string"},"max_count":{"type":"integer","minimum":1,"maximum":50}},"required":["action"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let action = argstr(&args, "action")?;
        let path = args.get("path").and_then(Value::as_str);
        let rev = args.get("rev").and_then(Value::as_str);
        let max_count = args
            .get("max_count")
            .and_then(Value::as_u64)
            .map(|count| count.min(50) as usize);
        let root = ctx.cwd.clone();
        output(crate::git_inspect::git_inspect(&root, action, path, rev, max_count).await?)
    }
}

#[async_trait]
impl ToolsetProvider for AthenaToolset {
    fn research_tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(ReadTool), Arc::new(ReadManyFilesTool), Arc::new(ListDirTool),
            Arc::new(GrepTool), Arc::new(GlobTool), Arc::new(OutlineFileTool), Arc::new(FindReferencesTool)]
    }
    fn tools_for_strategy(&self, strategy: EditStrategy) -> Vec<Arc<dyn Tool>> {
        vec![
            Arc::new(ReadTool),
            Arc::new(WriteFileTool),
            Arc::new(EditTool { strategy }),
            Arc::new(ShellTool(self.shell_tasks.clone())),
            Arc::new(ShellOutputTool(self.shell_tasks.clone())),
            Arc::new(ShellKillTool(self.shell_tasks.clone())),
            Arc::new(GrepTool),
            Arc::new(GlobTool),
            Arc::new(TodoWriteTool(self.todos.clone())),
            Arc::new(TodoReadTool(self.todos.clone())),
            Arc::new(DiagnosticsTool),
            Arc::new(ListDirTool),
            Arc::new(PreviewDiffTool),
            Arc::new(WorktreeCreateTool),
            Arc::new(WorktreeListTool),
            Arc::new(WorktreeDiffTool),
            Arc::new(WorktreePruneTool),
            Arc::new(WorktreeApplyTool),
            Arc::new(WorktreeRemoveTool),
            Arc::new(OutlineFileTool),
            Arc::new(FindReferencesTool),
            Arc::new(BatchEditTool),
            Arc::new(ReadManyFilesTool),
            Arc::new(GitInspectTool),
        ]
    }
    async fn snapshot_workspace(&self, cwd: &Path, label: &str) -> Result<String, AthenaError> {
        self.shadow.snapshot_workspace(cwd, label).await
    }
    async fn restore_snapshot(&self, cwd: &Path, sha: &str) -> Result<(), AthenaError> {
        self.shadow.restore_snapshot(cwd, sha).await
    }
    async fn generate_repo_map(&self, root: &Path) -> Result<String, AthenaError> {
        let root = root.to_path_buf();
        tokio::task::spawn_blocking(move || repomap::generate_repo_map(&root, 12_000))
            .await
            .map_err(|e| AthenaError::Tool {
                tool: "repo_map".into(),
                message: e.to_string(),
            })
    }
    async fn collect_diagnostics(
        &self,
        cwd: &Path,
        changed_paths: &[PathBuf],
    ) -> Result<Vec<DiagnosticEntry>, AthenaError> {
        diagnostics::collect_diagnostics(cwd, changed_paths).await
    }
}
