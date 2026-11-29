//! Polymorphic editing and workspace tools.
pub mod diagnostics;
pub mod edit;
pub mod list_dir;
pub mod preview_diff;
pub mod repomap;
pub mod shadow_git;
pub mod shell;
#[cfg(test)]
mod tests;
pub mod truncator;
pub mod worktree;
use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, DiagnosticEntry, EditStrategy,
    SandboxMode, Tool, ToolExecutionContext, ToolOutput, ToolSchema, ToolsetProvider,
};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Default)]
pub struct AthenaToolset {
    shadow: Arc<shadow_git::ShadowGit>,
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
    let p = Path::new(raw);
    let p = if p.is_absolute() {
        p.to_path_buf()
    } else {
        ctx.cwd.join(p)
    };
    if ctx.sandbox_mode == SandboxMode::Restricted {
        let root = ctx.cwd.canonicalize()?;
        let resolved = if must_exist {
            p.canonicalize()?
        } else {
            let parent = p.parent().unwrap_or(&ctx.cwd).canonicalize()?;
            parent.join(p.file_name().unwrap_or_default())
        };
        if !resolved.starts_with(root) {
            return Err(AthenaError::Tool {
                tool: "path".into(),
                message: "path escapes workspace".into(),
            });
        }
        Ok(resolved)
    } else {
        Ok(p)
    }
}
fn future_path_in_ctx(raw: &str, ctx: &ToolExecutionContext) -> Result<PathBuf, AthenaError> {
    let root = strip_verbatim(&ctx.cwd.canonicalize()?);
    let input = strip_verbatim(Path::new(raw));
    let candidate = if input.is_absolute() {
        input.to_path_buf()
    } else {
        root.join(&input)
    };
    if ctx.sandbox_mode == SandboxMode::Restricted {
        if candidate
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
        {
            return Err(AthenaError::Tool {
                tool: "worktree".into(),
                message: "worktree path may not contain '..'".into(),
            });
        }
        if !candidate.starts_with(&root) {
            return Err(AthenaError::Tool {
                tool: "worktree".into(),
                message: "worktree path escapes workspace".into(),
            });
        }
        let mut existing = candidate.as_path();
        while !existing.exists() {
            existing = existing.parent().ok_or_else(|| AthenaError::Tool {
                tool: "worktree".into(),
                message: "invalid worktree path".into(),
            })?;
        }
        if !strip_verbatim(&existing.canonicalize()?).starts_with(&root) {
            return Err(AthenaError::Tool {
                tool: "worktree".into(),
                message: "worktree path escapes workspace through a symlink".into(),
            });
        }
    }
    Ok(candidate)
}

fn strip_verbatim(path: &Path) -> PathBuf {
    let raw = path.to_string_lossy();
    if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{unc}"))
    } else if let Some(plain) = raw.strip_prefix(r"\\?\") {
        PathBuf::from(plain)
    } else {
        path.to_path_buf()
    }
}
struct ReadTool;
struct WriteFileTool;
struct EditTool {
    strategy: EditStrategy,
}
struct ShellTool;
struct GrepTool;
struct DiagnosticsTool;
struct ListDirTool;
struct PreviewDiffTool;
struct WorktreeCreateTool;
struct WorktreeListTool;
struct WorktreeDiffTool;
struct WorktreePruneTool;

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
            edit::apply_patch::preview_patch(&root, argstr(&args, "patch")?)?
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
        let candidate = future_path_in_ctx(raw_path, c)?;
        if candidate.exists() && !overwrite {
            return Err(AthenaError::Tool {
                tool: "write_file".into(),
                message: format!("file already exists: {}", candidate.display()),
            });
        }
        if let Some(parent) = candidate.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&candidate, content)?;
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
                edit::apply_patch::apply_patch(&c.cwd, patch)?;
                "patch applied".to_string()
            }
            EditStrategy::StrReplace => {
                let p = path_in_ctx(argstr(&a, "path")?, c, true)?;
                edit::str_replace::str_replace(
                    p,
                    argstr(&a, "old_string")?,
                    argstr(&a, "new_string")?,
                )?;
                "replacement applied".to_string()
            }
            EditStrategy::Hashline => {
                let p = path_in_ctx(argstr(&a, "path")?, c, true)?;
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
            input_schema: json!({"type":"object","properties":{"command":{"type":"string"},"timeout_ms":{"type":"integer"}},"required":["command"]}),
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(&self, a: Value, c: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        output(
            shell::run_shell(
                argstr(&a, "command")?,
                a.get("timeout_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(30_000),
                c,
            )
            .await?,
        )
    }
}
#[async_trait]
impl Tool for GrepTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "grep_search".into(),
            description: "Search tracked and untracked non-ignored text files".into(),
            input_schema: json!({"type":"object","properties":{"pattern":{"type":"string"}},"required":["pattern"]}),
            defer_loading: false,
            read_only: true,
        }
    }
    async fn execute(&self, a: Value, c: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        output(
            repomap::grep_search(&c.cwd, argstr(&a, "pattern")?)
                .map_err(|e| AthenaError::Tool {
                    tool: "grep_search".into(),
                    message: e,
                })?
                .join("\n"),
        )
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
        worktree::create(&ctx.cwd, &path, branch)?;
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
        output(
            worktree::list(&ctx.cwd)?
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
        output(worktree::diff(&ctx.cwd, base, head)?)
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
        worktree::prune(&ctx.cwd)?;
        output("Pruned stale worktree metadata".into())
    }
}

#[async_trait]
impl ToolsetProvider for AthenaToolset {
    fn tools_for_strategy(&self, strategy: EditStrategy) -> Vec<Arc<dyn Tool>> {
        vec![
            Arc::new(ReadTool),
            Arc::new(WriteFileTool),
            Arc::new(EditTool { strategy }),
            Arc::new(ShellTool),
            Arc::new(GrepTool),
            Arc::new(DiagnosticsTool),
            Arc::new(ListDirTool),
            Arc::new(PreviewDiffTool),
            Arc::new(WorktreeCreateTool),
            Arc::new(WorktreeListTool),
            Arc::new(WorktreeDiffTool),
            Arc::new(WorktreePruneTool),
        ]
    }
    async fn snapshot_workspace(&self, cwd: &Path, label: &str) -> Result<String, AthenaError> {
        self.shadow.snapshot_workspace(cwd, label).await
    }
    async fn restore_snapshot(&self, cwd: &Path, sha: &str) -> Result<(), AthenaError> {
        self.shadow.restore_snapshot(cwd, sha).await
    }
    async fn generate_repo_map(&self, root: &Path) -> Result<String, AthenaError> {
        Ok(repomap::generate_repo_map(root, 12_000))
    }
    async fn collect_diagnostics(
        &self,
        cwd: &Path,
        changed_paths: &[PathBuf],
    ) -> Result<Vec<DiagnosticEntry>, AthenaError> {
        diagnostics::collect_diagnostics(cwd, changed_paths).await
    }
}
