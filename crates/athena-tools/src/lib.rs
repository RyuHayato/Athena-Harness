//! Polymorphic editing and workspace tools.
pub mod edit;
pub mod repomap;
pub mod shadow_git;
pub mod shell;
#[cfg(test)]
mod tests;
pub mod truncator;
pub mod worktree;
use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, EditStrategy, SandboxMode, Tool,
    ToolExecutionContext, ToolOutput, ToolSchema, ToolsetProvider,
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
    let root = ctx.cwd.canonicalize()?;
    let input = Path::new(raw);
    let candidate = if input.is_absolute() {
        input.to_path_buf()
    } else {
        root.join(input)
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
        if !existing.canonicalize()?.starts_with(&root) {
            return Err(AthenaError::Tool {
                tool: "worktree".into(),
                message: "worktree path escapes workspace through a symlink".into(),
            });
        }
    }
    Ok(candidate)
}
struct ReadTool;
struct WriteFileTool;
struct EditTool {
    strategy: EditStrategy,
}
struct ShellTool;
struct GrepTool;
struct WorktreeCreateTool;
struct WorktreeListTool;
struct WorktreeDiffTool;
struct WorktreePruneTool;
#[async_trait]
impl Tool for WriteFileTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "write_file".into(),
            description: "Create a new UTF-8 file or overwrite an existing file inside the workspace".into(),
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
        output(format!("wrote {} bytes to {}", content.len(), candidate.display()))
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
                "Replace an exact unique string occurrence in an existing file",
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
                        "replacement": { "type": "string" }
                    },
                    "required": ["path", "operation", "start_line", "start_hash"],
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
                let kind = match argstr(&a, "operation")? {
                    "replace_range" => edit::hashline::HashEditKind::ReplaceRange,
                    "insert_after" => edit::hashline::HashEditKind::InsertAfter,
                    "delete_range" => edit::hashline::HashEditKind::DeleteRange,
                    _ => {
                        return Err(AthenaError::Tool {
                            tool: "hashline_edit".into(),
                            message: "unknown operation".into(),
                        })
                    }
                };
                let e = edit::hashline::HashEdit {
                    kind,
                    start_line: a["start_line"].as_u64().unwrap_or(0) as usize,
                    start_hash: argstr(&a, "start_hash")?.into(),
                    end_line: a
                        .get("end_line")
                        .and_then(Value::as_u64)
                        .map(|x| x as usize),
                    end_hash: a.get("end_hash").and_then(Value::as_str).map(str::to_owned),
                    replacement: a
                        .get("replacement")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .into(),
                };
                edit::hashline::apply_hashline_edits(p, &[e])?;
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
}
