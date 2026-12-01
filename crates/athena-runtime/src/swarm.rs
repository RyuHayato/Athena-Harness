//! Bounded child sessions, optional Git worktrees, and model-callable delegation.
use crate::store::EventStore;
use crate::AthenaKernel;
use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, AthenaError, ContentBlock, HarnessEvent, HarnessKernel, ModelTarget,
    StreamDelta, SubagentResult, SubagentSpec, TaskPhase, Tool, ToolExecutionContext, ToolOutput,
    ToolSchema, ToolsetProvider, TurnRole,
};
use futures::{future::join_all, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
};
use tokio::{process::Command, sync::Semaphore};
use uuid::Uuid;

pub(crate) async fn run(
    kernel: &AthenaKernel,
    cwd: PathBuf,
    specs: Vec<SubagentSpec>,
    max_concurrency: usize,
) -> Result<Vec<SubagentResult>, AthenaError> {
    let permits = Arc::new(Semaphore::new(max_concurrency.clamp(1, 16)));
    // join_all preserves the caller's order even when workers finish out of order.
    Ok(join_all(specs.into_iter().map(|spec| {
        let permits = permits.clone();
        let cwd = cwd.clone();
        async move {
            let _permit = permits
                .acquire_owned()
                .await
                .expect("swarm semaphore is owned by this run and is never closed");
            run_child(kernel, cwd, spec).await
        }
    }))
    .await)
}

pub(crate) fn step_budget(phase: TaskPhase) -> usize {
    match phase {
        TaskPhase::Index | TaskPhase::Plan => 24,
        TaskPhase::Implement | TaskPhase::InteractiveEdit | TaskPhase::Verify => 64,
    }
}

async fn run_child(kernel: &AthenaKernel, cwd: PathBuf, spec: SubagentSpec) -> SubagentResult {
    let mut result = SubagentResult {
        slug: spec.slug.clone(),
        session_id: String::new(),
        worktree_path: None,
        branch: None,
        final_response: String::new(),
        diff_summary: String::new(),
        succeeded: false,
        error: None,
    };
    let execution = async {
        let child_cwd = if spec.isolate_worktree && !spec.read_only {
            let (path, branch) = create_worktree(&cwd, &spec.slug).await?;
            result.worktree_path = Some(path.clone());
            result.branch = Some(branch);
            path
        } else {
            cwd
        };
        let session = kernel
            .create_swarm_session(
                child_cwd,
                spec.target.unwrap_or_else(ModelTarget::gpt_6_1_sol_default),
                spec.read_only,
                result.worktree_path.clone(),
                kernel.delegation_parent.as_deref(),
            )
            .await?;
        result.session_id = session.session_id().to_owned();
        let mut events = session.submit_prompt(spec.prompt, spec.phase).await?;
        let mut current_text = String::new();
        while let Some(event) = events.next().await {
            match event? {
                HarnessEvent::TurnAppended { turn, .. } if turn.role == TurnRole::Assistant => {
                    result.final_response.clear();
                    for text in turn.blocks.iter().filter_map(|block|match block {
                        ContentBlock::Text { text, .. } => Some(text.as_str()), _ => None,
                    }) {
                        if !result.final_response.is_empty() { append_finding(&mut result.final_response, "\n"); }
                        append_finding(&mut result.final_response, text);
                    }
                    current_text.clear();
                }
                HarnessEvent::StreamDelta { delta: StreamDelta::TextDelta { delta }, .. } => {
                    append_finding(&mut current_text, &delta);
                }
                HarnessEvent::ApprovalQueued { request, .. } => {
                    // An unattended worker cannot grant itself an approval. Always resolve
                    // the queue so an approval never deadlocks the whole fanout.
                    session.resolve_approval(&request.id, ApprovalDecision::Deny {
                        feedback: Some("Unattended swarm workers cannot approve this action. Complete the task using already authorized operations.".into()),
                    }).await?;
                    result.error = Some(format!("approval required for {}: {}", request.tool_name, request.summary));
                }
                HarnessEvent::Notice { message, .. } if message.starts_with("Stopped after reaching") => {
                    result.error = Some(message);
                }
                HarnessEvent::Notice { session_id,message,.. } => {
                    if let Some(notice)=athena_contract::ClarificationNotice::from_notice(&message) {
                        if notice.question.session_id==session_id && session_id==result.session_id {
                            use athena_contract::ClarificationContinuationStatus as C;
                            if matches!(notice.question.continuation_status,C::Waiting|C::Ready|C::Running|C::NeedsReconciliation) {
                                result.error=Some(format!("clarification pending: session {} question {}; retrieve and answer explicitly",session_id,notice.question.question_id));
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        if !current_text.is_empty() {
            result.final_response = current_text;
        }
        Ok::<_, AthenaError>(())
    }.await;
    if let Err(error) = execution {
        result.error = Some(error.to_string());
    }
    if let Some(path) = &result.worktree_path {
        match diff_summary(path).await {
            Ok(diff) => result.diff_summary = bounded_text(&diff, MAX_CHILD_DIFF_BYTES),
            Err(error) => {
                let prefix = result
                    .error
                    .take()
                    .map(|e| format!("{e}; "))
                    .unwrap_or_default();
                result.error = Some(format!("{prefix}could not capture worktree diff: {error}"));
            }
        }
    }
    result.succeeded = result.error.is_none();
    result.error = result.error.map(|error|bounded_text(&error, MAX_CHILD_ERROR_BYTES));
    result
}

const MAX_CHILD_FINDING_BYTES: usize = 4096;
const MAX_CHILD_DIFF_BYTES: usize = 8192;
const MAX_CHILD_ERROR_BYTES: usize = 1024;
const TRUNCATION_MARKER: &str = "\n[truncated; retrieve child evidence with session_recall]";

fn bounded_text(value: &str, limit: usize) -> String {
    if value.len() <= limit { return value.to_owned(); }
    let mut end = limit.saturating_sub(TRUNCATION_MARKER.len()).min(value.len());
    while !value.is_char_boundary(end) { end -= 1; }
    format!("{}{TRUNCATION_MARKER}", &value[..end])
}

fn append_finding(output: &mut String, text: &str) {
    if output.ends_with(TRUNCATION_MARKER) { return; }
    *output = bounded_text(&format!("{output}{text}"), MAX_CHILD_FINDING_BYTES);
}

async fn create_worktree(cwd: &Path, slug: &str) -> Result<(PathBuf, String), AthenaError> {
    let root = git(cwd, &["rev-parse", "--show-toplevel"]).await?;
    let root = git_path(Path::new(root.trim()));
    let parent = root
        .parent()
        .ok_or_else(|| AthenaError::Config("repository has no parent directory".into()))?;
    let suffix = &Uuid::new_v4().simple().to_string()[..12];
    let name = format!("{}-{suffix}", safe_slug(slug));
    let path = parent.join(".athena-swarm").join(&name);
    tokio::fs::create_dir_all(path.parent().expect("worktree has a parent")).await?;
    let branch = format!("athena-swarm/{name}");
    let path_arg = path.to_string_lossy();
    git(
        &root,
        &["worktree", "add", "-b", &branch, &path_arg, "HEAD"],
    )
    .await?;
    // Worktrees and branches are intentionally retained for review and merging.
    Ok((path, branch))
}

async fn diff_summary(path: &Path) -> Result<String, AthenaError> {
    let stat = git(path, &["diff", "--stat", "HEAD", "--"]).await?;
    let patch = git(path, &["diff", "HEAD", "--"]).await?;
    let untracked = git(path, &["ls-files", "--others", "--exclude-standard"]).await?;
    let mut out = stat;
    out.push_str(&patch);
    if !untracked.is_empty() {
        out.push_str("\nUntracked file diffs:\n");
        let mut remaining = 64 * 1024usize;
        let root = tokio::fs::canonicalize(path).await?;
        for relative in untracked.lines() {
            if remaining == 0 || relative.contains('\n') || relative.contains('\r') {
                break;
            }
            let file = path.join(relative);
            let Ok(metadata) = tokio::fs::symlink_metadata(&file).await else {
                continue;
            };
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                continue;
            }
            let Ok(real_file) = tokio::fs::canonicalize(&file).await else {
                continue;
            };
            if !real_file.starts_with(&root) {
                continue;
            }
            let Ok(bytes) = tokio::fs::read(real_file).await else {
                continue;
            };
            let Ok(contents) = String::from_utf8(bytes) else {
                continue;
            };
            if contents.len() > 16 * 1024 {
                continue;
            }
            let lines: Vec<_> = contents.lines().collect();
            let mut diff = format!(
                "--- /dev/null\n+++ b/{relative}\n@@ -0,0 +1,{} @@\n",
                lines.len()
            );
            for line in lines {
                diff.push('+');
                diff.push_str(line);
                diff.push('\n');
            }
            if diff.len() > remaining {
                remaining = 0;
                break;
            }
            remaining -= diff.len();
            out.push_str(&diff);
        }
        if remaining == 0 {
            out.push_str("\n[untracked diff output capped]\n");
        }
    }
    Ok(out)
}

pub(crate) async fn git(cwd: &Path, args: &[&str]) -> Result<String, AthenaError> {
    let output = Command::new("git")
        .current_dir(git_path(cwd))
        .args(args)
        .stdin(Stdio::null())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "Never")
        .kill_on_drop(true)
        .output()
        .await?;
    if !output.status.success() {
        return Err(AthenaError::Tool {
            tool: "swarm_git".into(),
            message: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        });
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub(crate) fn git_path(path: &Path) -> PathBuf {
    let raw = path.to_string_lossy();
    if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{unc}"))
    } else if let Some(rest) = raw.strip_prefix(r"\\?\") {
        PathBuf::from(rest)
    } else {
        path.to_owned()
    }
}

fn safe_slug(slug: &str) -> String {
    let mut out = String::new();
    for ch in slug.chars() {
        if out.len() >= 48 {
            break;
        }
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else if !out.is_empty() && !out.ends_with('-') {
            out.push('-');
        }
    }
    let out = out.trim_end_matches('-');
    if out.is_empty() {
        "worker".into()
    } else {
        out.into()
    }
}

pub(crate) fn tools(
    kernel: Arc<dyn HarnessKernel>,
    store: EventStore,
    toolset: Arc<dyn ToolsetProvider>,
    swarm_depth: usize,
) -> Vec<Arc<dyn Tool>> {
    let mut tools: Vec<Arc<dyn Tool>> = vec![Arc::new(SessionRecallTool {
        store: store.clone(),
    })];
    if swarm_depth == 0 {
        tools.extend([
            Arc::new(DelegateTool {
                kernel: kernel.clone(),
                store: store.clone(),
                fanout: false,
                research_mode: false,
            }) as Arc<dyn Tool>,
            Arc::new(DelegateTool {
                kernel,
                store: store.clone(),
                fanout: true,
                research_mode: false,
            }) as Arc<dyn Tool>,
            Arc::new(crate::swarm_merge::SwarmMergeTool {
                toolset: toolset.clone(),
                store: store.clone(),
            }) as Arc<dyn Tool>,
        ]);
        tools.extend(crate::checkpoints::tools(store, toolset));
    }
    tools
}

/// Native research delegation cannot create worktrees or widen child policy.
pub(crate) fn research_tools(kernel: Arc<dyn HarnessKernel>, store: EventStore, depth: usize) -> Vec<Arc<dyn Tool>> {
    let mut tools: Vec<Arc<dyn Tool>> = vec![Arc::new(SessionRecallTool { store:store.clone() })];
    if depth == 0 { tools.push(Arc::new(DelegateTool { kernel, store, fanout:false, research_mode:true })); }
    tools
}

#[derive(Deserialize)]
struct RecallArgs {
    query: String,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    turn_id: Option<String>,
    #[serde(default = "default_recall_limit")]
    limit: usize,
}

fn default_recall_limit() -> usize {
    5
}

struct SessionRecallTool {
    store: EventStore,
}

#[async_trait]
impl Tool for SessionRecallTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "session_recall".into(),
            description: "Search this exact workspace and the authorized native delegation/fork family. Return bounded excerpts with retrievable session and active-turn references."
                .into(),
            input_schema: json!({
                "type":"object",
                "properties":{
                    "query":{"type":"string"},
                    "session_id":{"type":"string","description":"Optional session to constrain the search"},
                    "turn_id":{"type":"string","description":"Optional active turn reference; requires session_id. Use an empty query to retrieve its evidence."},
                    "limit":{"type":"integer","minimum":1,"maximum":20,"default":5}
                },
                "required":["query"]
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
        let args: RecallArgs = serde_json::from_value(args)?;
        self.store.validate_recall_context(&ctx.session_id, &ctx.cwd, ctx.worktree_path.as_deref()).await?;
        let limit = args.limit.clamp(1, 20);
        let results = self
            .store
            .scoped_recall_sessions(&ctx.session_id, &ctx.cwd, &args.query,
                args.session_id.as_deref(), args.turn_id.as_deref(), limit)
            .await?;
        let results: Vec<Value> = results
            .into_iter()
            .map(|hit| {
                let summary = hit.summary;
                json!({
                    "session_id": summary.session_id,
                    "title": summary.title,
                    "updated_at": summary.updated_at,
                    "turn_count": summary.turn_count,
                    "excerpt": hit.excerpt,
                    "turn_ids": hit.turn_ids
                })
            })
            .collect();
        Ok(ToolOutput {
            output: serde_json::to_string(&results)?,
            is_error: false,
            metadata: Default::default(),
        })
    }
}

struct DelegateTool {
    kernel: Arc<dyn HarnessKernel>,
    store: EventStore,
    fanout: bool,
    research_mode: bool,
}

fn default_phase() -> TaskPhase {
    TaskPhase::Implement
}
fn default_isolation() -> bool {
    true
}
fn default_concurrency() -> usize {
    4
}

#[derive(Deserialize)]
struct ToolSpec {
    slug: String,
    prompt: String,
    #[serde(default = "default_phase")]
    phase: TaskPhase,
    #[serde(default)]
    target: Option<ModelTarget>,
    #[serde(default = "default_isolation")]
    isolate_worktree: bool,
    #[serde(default)]
    read_only: bool,
}
impl From<ToolSpec> for SubagentSpec {
    fn from(s: ToolSpec) -> Self {
        Self {
            slug: s.slug,
            prompt: s.prompt,
            phase: s.phase,
            target: s.target,
            isolate_worktree: s.isolate_worktree,
            read_only: s.read_only,
        }
    }
}
#[derive(Deserialize)]
struct FanoutArgs {
    specs: Vec<ToolSpec>,
    #[serde(default = "default_concurrency")]
    max_concurrency: usize,
}

#[async_trait]
impl Tool for DelegateTool {
    fn schema(&self) -> ToolSchema {
        let mut spec = json!({
            "type":"object",
            "properties":{
                "slug":{"type":"string","description":"Short worker label"},
                "prompt":{"type":"string"},
                "phase":{"type":"string","enum":["index","plan","implement","interactive_edit","verify"],"default":"implement"},
                "target":{"type":["object","null"],"description":"Optional complete ModelTarget; defaults to gpt-6.1-sol"},
                "isolate_worktree":{"type":"boolean","default":true},
                "read_only":{"type":"boolean","default":false}
            },
            "required":["slug","prompt"]
        });
        if self.research_mode {
            spec["properties"]["read_only"] = json!({"type":"boolean","const":true,"default":true});
            spec["properties"]["isolate_worktree"] = json!({"type":"boolean","const":false,"default":false});
        }
        ToolSchema {
            name: if self.fanout { "swarm_fanout" } else { "delegate_subagent" }.into(),
            description: if self.research_mode {
                "Delegate authorized research in this workspace. Children inherit strict research capabilities and return bounded findings with session/turn references; no worktrees or project commands."
            } else if self.fanout {
                "Run child agents with bounded concurrency. Editing agents default to isolated Git worktrees; results retain input order."
            } else {
                "Delegate a task to a child agent. Editing agents default to an isolated Git worktree; read_only limits tools to research."
            }.into(),
            input_schema: if self.fanout { json!({
                "type":"object",
                "properties":{"specs":{"type":"array","items":spec,"maxItems":16},"max_concurrency":{"type":"integer","minimum":1,"maximum":16,"default":4}},
                "required":["specs"]
            }) } else { spec },
            defer_loading: false,
            // Only this dedicated immutable-research variant is safe for reads.
            read_only: self.research_mode,
        }
    }

    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        self.store.validate_recall_context(&ctx.session_id, &ctx.cwd, ctx.worktree_path.as_deref()).await?;
        let (mut specs, concurrency): (Vec<SubagentSpec>, _) = if self.fanout {
            let args: FanoutArgs = serde_json::from_value(args)?;
            if args.specs.len() > 16 {
                return Err(AthenaError::Tool { tool:"swarm_fanout".into(),message:"at most 16 child assignments are allowed per call".into() });
            }
            (
                args.specs.into_iter().map(Into::into).collect(),
                args.max_concurrency,
            )
        } else {
            let spec: ToolSpec = serde_json::from_value(args.get("spec").cloned().unwrap_or(args))?;
            (vec![spec.into()], 1)
        };
        if self.research_mode {
            for spec in &mut specs { spec.read_only = true; spec.isolate_worktree = false; }
        }
        let results = self
            .kernel
            .run_swarm(ctx.cwd.clone(), specs, concurrency)
            .await?;
        let is_error = results.iter().any(|r| !r.succeeded);
        let mut findings = Vec::new();
        for result in &results {
            let mut value = serde_json::to_value(result)?;
            value["findings_truncated"] = json!(result.final_response.ends_with(TRUNCATION_MARKER));
            if !result.session_id.is_empty() {
                // Re-check the native relationship before publishing a reference.
                let hits = self.store.scoped_recall_sessions(&ctx.session_id, &ctx.cwd, "",
                    Some(&result.session_id), None, 1).await?;
                if !hits.is_empty() {
                    let turns = self.store.turns(&result.session_id).await?;
                    let turn_id = turns.iter().rev().find(|turn|turn.role==TurnRole::Assistant
                        && turn.blocks.iter().any(|block|matches!(block,ContentBlock::Text { .. })))
                        .map(|turn|turn.id.as_str());
                    value["evidence_ref"] = json!({"session_id":result.session_id,"turn_id":turn_id,"tool":"session_recall","query":""});
                }
            }
            findings.push(value);
        }
        let value = if self.fanout {
            serde_json::to_value(&findings)?
        } else {
            serde_json::to_value(findings.first())?
        };
        Ok(ToolOutput {
            output: serde_json::to_string(&value)?,
            is_error,
            metadata: Default::default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{
        CompactionResult, ContextEngine, ConversationTurn, CustomizationBundle,
        CustomizationProvider, DeltaStream, EditStrategy, HookInputCommon, LifecycleHookBridge,
        ModelInvocationRequest, PreToolHookOutcome, ProviderAdapter, StopHookOutcome,
        ToolsetProvider, WireProtocol,
    };
    use futures::stream;
    use std::{
        collections::BTreeMap,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Mutex,
        },
        time::Duration,
    };
    use tokio::sync::Barrier;

    #[test]
    fn git_paths_and_worker_labels_are_safe() {
        assert_eq!(
            git_path(Path::new(r"\\?\D:\repo\sub")),
            PathBuf::from(r"D:\repo\sub")
        );
        assert_eq!(
            git_path(Path::new(r"\\?\UNC\server\share")),
            PathBuf::from(r"\\server\share")
        );
        assert_eq!(safe_slug("../../Fix / User's branch"), "fix-user-s-branch");
        assert_eq!(safe_slug(".. /"), "worker");
        assert!(safe_slug(&"a".repeat(100)).len() <= 48);
    }

    #[derive(Default)]
    struct WorkerProvider {
        requests: Mutex<Vec<ModelInvocationRequest>>,
        active: AtomicUsize,
        maximum: AtomicUsize,
        barrier: Option<Barrier>,
    }
    fn user_prompt(request: &ModelInvocationRequest) -> String {
        request
            .turns
            .iter()
            .rev()
            .find(|t| t.role == TurnRole::User)
            .and_then(|t| {
                t.blocks.iter().find_map(|b| match b {
                    ContentBlock::Text { text, .. } => Some(text.clone()),
                    _ => None,
                })
            })
            .unwrap_or_default()
    }
    fn call(name: &str, args: Value) -> StreamDelta {
        StreamDelta::ToolCall {
            id: name.into(),
            name: name.into(),
            args,
        }
    }
    #[async_trait]
    impl ProviderAdapter for WorkerProvider {
        fn wire_protocol(&self) -> WireProtocol {
            WireProtocol::OpenaiResponses
        }
        async fn stream(&self, req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
            let prompt = user_prompt(&req);
            let latest_user = req
                .turns
                .iter()
                .rposition(|t| t.role == TurnRole::User)
                .unwrap_or_default();
            let first = !req.turns[latest_user..]
                .iter()
                .any(|t| t.role == TurnRole::Tool);
            self.requests.lock().unwrap().push(req);
            let n = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.maximum.fetch_max(n, Ordering::SeqCst);
            if let Some(barrier) = &self.barrier {
                if first && prompt.starts_with("write") {
                    barrier.wait().await;
                }
            }
            tokio::time::sleep(Duration::from_millis(if prompt.contains("slow") {
                80
            } else {
                20
            }))
            .await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            if prompt == "worker fails" {
                return Err(AthenaError::Protocol("worker failure fixture".into()));
            }
            let deltas = if first && prompt.starts_with("recall ") {
                vec![call("session_recall", serde_json::from_str(&prompt[7..]).unwrap())]
            } else if first && prompt.starts_with("delegate-spec ") {
                vec![call("delegate_subagent", serde_json::from_str(&prompt[14..]).unwrap())]
            } else if first && prompt == "orchestrate mixed" {
                vec![call("swarm_fanout", json!({"specs":[
                    {"slug":"slow","prompt":"read slow","read_only":true},
                    {"slug":"failed","prompt":"worker fails","read_only":true},
                    {"slug":"large","prompt":"large finding","read_only":true}
                ],"max_concurrency":3}))]
            } else if first && prompt.starts_with("explore ") {
                let args: Value = serde_json::from_str(&prompt[8..]).unwrap();
                vec![
                    call("read_file",json!({"path":args["path"]})),
                    call("write_file",json!({"path":args["path"],"content":"forbidden"})),
                    call("session_recall",json!({"query":"","session_id":args["session_id"]})),
                    call("delegate_subagent",json!({"slug":"escape","prompt":"child","read_only":true})),
                ]
            } else if prompt == "large finding" {
                vec![StreamDelta::TextDelta { delta:format!("{}durable tail", "漢🦉\u{0001}\n".repeat(10000)) }]
            } else if first && (prompt.starts_with("write") || prompt == "approval required")
            {
                vec![call(
                    "write_file",
                    json!({"path":"tracked.txt","content":prompt}),
                )]
            } else if first && prompt == "read-only adversary" {
                vec![
                    call(
                        "write_file",
                        json!({"path":"forbidden.txt","content":"forbidden"}),
                    ),
                    call("read_file", json!({})),
                ]
            } else if first && prompt == "orchestrate" {
                vec![call(
                    "swarm_fanout",
                    json!({"specs":[
                    {"slug":"one","prompt":"child one","read_only":true},
                    {"slug":"two","prompt":"child two","read_only":true}
                ],"max_concurrency":2}),
                )]
            } else if first && prompt == "delegate" {
                vec![call(
                    "delegate_subagent",
                    json!({"slug":"single","prompt":"delegated child","read_only":true}),
                )]
            } else {
                vec![StreamDelta::TextDelta {
                    delta: format!("completed {prompt}"),
                }]
            };
            Ok(Box::pin(stream::iter(deltas.into_iter().map(Ok))))
        }
        async fn compact(
            &self,
            _: ModelInvocationRequest,
        ) -> Result<CompactionResult, AthenaError> {
            Err(AthenaError::Protocol("unused".into()))
        }
    }

    struct WorkerContext;
    impl ContextEngine for WorkerContext {
        fn select_gear(&self, base: &ModelTarget, _: TaskPhase, _: f32, _: u32) -> ModelTarget {
            base.clone()
        }
        fn assemble_request(
            &self,
            id: &str,
            target: &ModelTarget,
            instructions: &str,
            repo: &str,
            tools: Vec<ToolSchema>,
            turns: Vec<ConversationTurn>,
            previous: Option<String>,
        ) -> ModelInvocationRequest {
            ModelInvocationRequest {
                research_mode: false,
                session_id: id.into(),
                target: target.clone(),
                tools,
                turns,
                previous_response_id: previous,
                store: false,
                static_system_blocks: vec![ContentBlock::Text {
                    text: format!("{instructions}\n{repo}"),
                    cache_control: None,
                }],
            }
        }
        fn model_context_tools(&self) -> Vec<Arc<dyn Tool>> {
            Vec::new()
        }
    }
    #[derive(Default)]
    struct WorkerToolset {
        writes: Arc<AtomicUsize>,
        snapshots: AtomicUsize,
        worktrees: Arc<Mutex<Vec<Option<PathBuf>>>>,
    }
    struct FileTool {
        read_only: bool,
        writes: Arc<AtomicUsize>,
        worktrees: Arc<Mutex<Vec<Option<PathBuf>>>>,
    }
    #[async_trait]
    impl Tool for FileTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
                name: if self.read_only {
                    "read_file"
                } else {
                    "write_file"
                }
                .into(),
                description: String::new(),
                input_schema: json!({"type":"object"}),
                defer_loading: false,
                read_only: self.read_only,
            }
        }
        async fn execute(
            &self,
            args: Value,
            ctx: &ToolExecutionContext,
        ) -> Result<ToolOutput, AthenaError> {
            if self.read_only {
                if let Some(path) = args["path"].as_str() {
                    let path = ctx.cwd.join(path).canonicalize()?;
                    if ctx.sandbox_mode == athena_contract::SandboxMode::Restricted
                        && !path.starts_with(ctx.cwd.canonicalize()?) {
                        return Err(AthenaError::Tool { tool:"read_file".into(),message:"path escapes workspace".into() });
                    }
                    return Ok(ToolOutput { output:tokio::fs::read_to_string(path).await?,is_error:false,metadata:Default::default() });
                }
            }
            if !self.read_only {
                self.writes.fetch_add(1, Ordering::SeqCst);
                self.worktrees
                    .lock()
                    .unwrap()
                    .push(ctx.worktree_path.clone());
                tokio::fs::write(
                    ctx.cwd.join(args["path"].as_str().unwrap()),
                    args["content"].as_str().unwrap(),
                )
                .await?;
                tokio::fs::write(
                    ctx.cwd.join("generated-note.txt"),
                    args["content"].as_str().unwrap(),
                )
                .await?;
            }
            Ok(ToolOutput {
                output: "ok".into(),
                is_error: false,
                metadata: BTreeMap::new(),
            })
        }
    }
    #[async_trait]
    impl ToolsetProvider for WorkerToolset {
        fn tools_for_strategy(&self, _: EditStrategy) -> Vec<Arc<dyn Tool>> {
            [true, false]
                .into_iter()
                .map(|read_only| {
                    Arc::new(FileTool {
                        read_only,
                        writes: self.writes.clone(),
                        worktrees: self.worktrees.clone(),
                    }) as Arc<dyn Tool>
                })
                .collect()
        }
        async fn snapshot_workspace(&self, _: &Path, _: &str) -> Result<String, AthenaError> {
            self.snapshots.fetch_add(1, Ordering::SeqCst);
            Ok("checkpoint".into())
        }
        async fn restore_snapshot(&self, _: &Path, _: &str) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn generate_repo_map(&self, _: &Path) -> Result<String, AthenaError> {
            Ok(String::new())
        }
    }
    struct WorkerHooks;
    #[async_trait]
    impl LifecycleHookBridge for WorkerHooks {
        async fn on_session_start(&self, _: &HookInputCommon) -> Result<Vec<String>, AthenaError> {
            Ok(Vec::new())
        }
        async fn on_pre_tool_use(
            &self,
            common: &HookInputCommon,
            _: &str,
            _: &str,
            _: &Value,
            _: usize,
        ) -> Result<PreToolHookOutcome, AthenaError> {
            Ok(PreToolHookOutcome {
                decision: if common.last_user_input.as_deref() == Some("approval required") {
                    "ask"
                } else {
                    "allow"
                }
                .into(),
                reason: None,
                overwrite: None,
            })
        }
        async fn on_post_tool_use(
            &self,
            _: &HookInputCommon,
            _: &str,
            _: &str,
            _: &Value,
            _: usize,
            _: Option<&str>,
        ) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn on_stop(
            &self,
            _: &HookInputCommon,
            _: usize,
            _: &str,
            _: bool,
            _: bool,
        ) -> Result<StopHookOutcome, AthenaError> {
            Ok(StopHookOutcome {
                decision: "stop".into(),
                reason: None,
            })
        }
    }
    struct WorkerCustomizations;
    #[async_trait]
    impl CustomizationProvider for WorkerCustomizations {
        async fn load_customizations(&self, _: &Path) -> Result<CustomizationBundle, AthenaError> {
            Ok(CustomizationBundle::default())
        }
        fn skill_tools(&self, _: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
            Vec::new()
        }
    }
    fn kernel(
        root: &Path,
        provider: Arc<WorkerProvider>,
        toolset: Arc<WorkerToolset>,
    ) -> AthenaKernel {
        AthenaKernel::open(
            root.join("events.sqlite"),
            provider,
            Arc::new(WorkerContext),
            toolset,
            Arc::new(WorkerHooks),
            Arc::new(WorkerCustomizations),
        )
        .unwrap()
    }
    fn spec(slug: &str, prompt: &str, read_only: bool, isolate_worktree: bool) -> SubagentSpec {
        SubagentSpec {
            slug: slug.into(),
            prompt: prompt.into(),
            phase: TaskPhase::Plan,
            target: None,
            isolate_worktree,
            read_only,
        }
    }
    async fn repo(root: &Path) -> PathBuf {
        let repo = root.join("repo with spaces");
        tokio::fs::create_dir_all(&repo).await.unwrap();
        git(&repo, &["init"]).await.unwrap();
        tokio::fs::write(repo.join("tracked.txt"), "seed\n")
            .await
            .unwrap();
        git(&repo, &["add", "tracked.txt"]).await.unwrap();
        git(
            &repo,
            &[
                "-c",
                "user.name=Athena test",
                "-c",
                "user.email=athena@example.invalid",
                "commit",
                "-m",
                "seed",
            ],
        )
        .await
        .unwrap();
        repo
    }

    async fn run_prompt(session: &Arc<dyn athena_contract::HarnessSession>, prompt: String) -> Vec<HarnessEvent> {
        session.submit_prompt(prompt,TaskPhase::Plan).await.unwrap().collect::<Vec<_>>().await
            .into_iter().map(Result::unwrap).collect()
    }

    fn tool_result(events: &[HarnessEvent], name: &str) -> (String,bool) {
        events.iter().filter_map(|event|match event {
            HarnessEvent::TurnAppended { turn,.. } => Some(&turn.blocks), _ => None,
        }).flatten().find_map(|block|match block {
            ContentBlock::ToolResult { tool_name,content,is_error,.. } if tool_name==name => Some((content.clone(),*is_error)),
            _ => None,
        }).unwrap_or_else(||panic!("missing result for {name}"))
    }

    async fn recall(session: &Arc<dyn athena_contract::HarnessSession>, args: Value) -> (String,bool) {
        tool_result(&run_prompt(session,format!("recall {args}")).await,"session_recall")
    }

    async fn seed_session(store: &EventStore, id: &str, cwd: &Path, text: &str) {
        store.create_session(id,cwd,format!("Fixture {id}")).await.unwrap();
        store.append_turn(id,ConversationTurn { id:format!("{id}-turn"),parent_id:None,role:TurnRole::Assistant,
            blocks:vec![ContentBlock::Text { text:text.into(),cache_control:None }],created_at:chrono::Utc::now(),
            pinned:false,folded_into_turn_id:None }).await.unwrap();
    }

    fn recall_context(id: &str, cwd: &Path, worktree: Option<PathBuf>) -> ToolExecutionContext {
        let (events,_rx)=tokio::sync::mpsc::unbounded_channel();
        ToolExecutionContext { session_id:id.into(),cwd:cwd.to_owned(),worktree_path:worktree,
            sandbox_mode:athena_contract::SandboxMode::Restricted,edit_strategy:EditStrategy::ApplyPatch,
            approval_gate:Arc::new(crate::approvals::ApprovalQueue::new(id,events)) }
    }

    #[tokio::test]
    async fn recall_scopes_before_limit_and_keeps_the_user_browser_global() {
        let dir=tempfile::tempdir().unwrap();
        let workspace=dir.path().join("project");
        let sibling=dir.path().join("project-secret");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&sibling).unwrap();
        let runtime=kernel(dir.path(),Arc::new(WorkerProvider::default()),Arc::new(WorkerToolset::default()));
        seed_session(&runtime.store,"authorized-old",&workspace,"needle authorized symbol alpha::resolve").await;
        // More than the global browser's maximum search window: post-filtering
        // either the requested limit or a larger fixed window is insufficient.
        for i in 0..1005 {
            seed_session(&runtime.store,&format!("foreign-{i:04}"),&sibling,"needle foreign secret").await;
        }
        let caller=runtime.create_session(workspace.clone(),ModelTarget::gpt_6_1_sol_default()).await.unwrap();
        let (output,error)=recall(&caller,json!({"query":"needle","limit":1})).await;
        assert!(!error,"{output}");
        let hits:Value=serde_json::from_str(&output).unwrap();
        assert_eq!(hits.as_array().unwrap().len(),1);
        assert_eq!(hits[0]["session_id"],"authorized-old");
        assert_eq!(hits[0]["turn_ids"][0],"authorized-old-turn");
        let (output,error)=recall(&caller,json!({"query":"","session_id":"foreign-1004"})).await;
        assert!(error && output.contains("authorized recall scope"),"{output}");
        assert!(!output.contains("foreign secret"));
        let (output,error)=recall(&caller,json!({"query":"","session_id":"authorized-old","turn_id":"authorized-old-turn"})).await;
        assert!(!error && output.contains("alpha::resolve"),"{output}");
        let browser=runtime.search_sessions("needle").await.unwrap();
        assert!(browser.iter().any(|session|session.cwd==sibling));
    }

    #[tokio::test]
    async fn recall_rejects_unknown_callers_and_forged_context_paths() {
        let dir=tempfile::tempdir().unwrap();
        let sibling=dir.path().join("sibling");
        std::fs::create_dir_all(&sibling).unwrap();
        let store=EventStore::open(dir.path().join("recall.sqlite")).unwrap();
        seed_session(&store,"caller",dir.path(),"authorized").await;
        let tool=SessionRecallTool { store };
        for ctx in [recall_context("unknown",dir.path(),None),
            recall_context("caller",&sibling,None),
            recall_context("caller",dir.path(),Some(sibling)),
            recall_context("caller",dir.path(),Some(dir.path().join("nonexistent")))] {
            let error=tool.execute(json!({"query":"","session_id":"caller"}),&ctx).await.unwrap_err();
            assert!(error.to_string().contains("authorized recall scope"),"{error}");
        }
    }

    #[tokio::test]
    async fn native_worktree_family_survives_reopen_but_forged_worktree_config_does_not_grant_recall() {
        let dir=tempfile::tempdir().unwrap();
        let repo=repo(dir.path()).await;
        let provider=Arc::new(WorkerProvider::default());
        let toolset=Arc::new(WorkerToolset::default());
        let runtime=kernel(dir.path(),provider.clone(),toolset.clone());
        let parent=runtime.create_session(repo.clone(),ModelTarget::gpt_6_1_sol_default()).await.unwrap();
        let mut refs=Vec::new();
        for slug in ["first","second"] {
            let events=run_prompt(&parent,format!("delegate-spec {}",json!({"slug":slug,"prompt":format!("write {slug}"),"isolate_worktree":true}))).await;
            let (output,error)=tool_result(&events,"delegate_subagent");
            assert!(!error,"{output}");
            let result:Value=serde_json::from_str(&output).unwrap();
            assert_eq!(result["evidence_ref"]["session_id"],result["session_id"]);
            assert!(result["evidence_ref"]["turn_id"].is_string());
            refs.push(result);
        }
        let first=refs[0]["session_id"].as_str().unwrap().to_owned();
        let second=refs[1]["session_id"].as_str().unwrap().to_owned();
        let forged_path=PathBuf::from(refs[0]["worktree_path"].as_str().unwrap()).parent().unwrap().join("unrelated");
        std::fs::create_dir_all(&forged_path).unwrap();
        let mut config=athena_contract::SessionConfig::new(forged_path.clone(),ModelTarget::gpt_6_1_sol_default());
        // Even a user-configured session claiming the parent's worktree path
        // cannot manufacture the native relationship table grant.
        config.worktree_path=Some(repo.clone());
        let forged=runtime.create_session_with_config(config).await.unwrap();
        run_prompt(&forged,"unrelated secret".into()).await;
        let parent_id=parent.session_id().to_owned();
        let forged_id=forged.session_id().to_owned();
        drop(parent);drop(forged);drop(runtime);
        let cold=kernel(dir.path(),provider,toolset);
        let parent=cold.resume_session(&parent_id).await.unwrap();
        let child=cold.resume_session(&first).await.unwrap();
        let head=cold.store.turns(&first).await.unwrap().last().unwrap().id.clone();
        let fork_id=child.fork_session(&head).await.unwrap();
        let forked=cold.resume_session(&fork_id).await.unwrap();
        for (caller,session_id) in [(&parent,&first),(&child,&parent_id),(&child,&second)] {
            let (output,error)=recall(caller,json!({"query":"","session_id":session_id})).await;
            assert!(!error,"{output}");
            assert_eq!(serde_json::from_str::<Value>(&output).unwrap()[0]["session_id"],*session_id);
        }
        let (output,error)=recall(&forked,json!({"query":"","session_id":parent_id})).await;
        assert!(!error,"a native fork inherits the family grant: {output}");
        for caller in [&parent,&child] {
            let (output,error)=recall(caller,json!({"query":"","session_id":forged_id})).await;
            assert!(error && output.contains("authorized recall scope"),"{output}");
        }
        let forged=cold.resume_session(&forged_id).await.unwrap();
        let (output,error)=recall(&forged,json!({"query":"","session_id":first})).await;
        assert!(error && output.contains("authorized recall scope"),"{output}");
        let evidence=refs[0]["evidence_ref"]["turn_id"].as_str().unwrap();
        let turns=cold.store.turns(&first).await.unwrap();
        let first_user=turns.iter().find(|turn|turn.role==TurnRole::User).unwrap();
        cold.store.restore_to_turn(&first,&first_user.id).await.unwrap();
        let (output,error)=recall(&parent,json!({"query":"","session_id":first,"turn_id":evidence})).await;
        assert!(error && output.contains("active branch"),"{output}");
    }

    #[tokio::test]
    async fn mixed_child_failures_preserve_order_and_bound_utf8_control_findings_with_references() {
        let dir=tempfile::tempdir().unwrap();
        let runtime=kernel(dir.path(),Arc::new(WorkerProvider::default()),Arc::new(WorkerToolset::default()));
        let parent=runtime.create_session(dir.path().to_owned(),ModelTarget::gpt_6_1_sol_default()).await.unwrap();
        let events=run_prompt(&parent,"orchestrate mixed".into()).await;
        let (output,error)=tool_result(&events,"swarm_fanout");
        assert!(error);
        let children:Vec<Value>=serde_json::from_str(&output).unwrap();
        assert_eq!(children.iter().map(|child|child["slug"].as_str().unwrap()).collect::<Vec<_>>(),["slow","failed","large"]);
        assert_eq!(children.iter().map(|child|child["succeeded"].as_bool().unwrap()).collect::<Vec<_>>(),[true,false,true]);
        assert!(children[1]["error"].as_str().unwrap().contains("worker failure fixture"));
        let large=&children[2];
        let finding=large["final_response"].as_str().unwrap();
        assert!(finding.len()<=MAX_CHILD_FINDING_BYTES);
        assert!(finding.contains("漢🦉\u{0001}"));
        assert!(finding.ends_with(TRUNCATION_MARKER));
        assert_eq!(large["findings_truncated"],true);
        assert!(output.len()<32000,"JSON escaping remains bounded");
        let sid=large["evidence_ref"]["session_id"].as_str().unwrap();
        let tid=large["evidence_ref"]["turn_id"].as_str().unwrap();
        let (output,error)=recall(&parent,json!({"query":"","session_id":sid,"turn_id":tid})).await;
        assert!(!error,"{output}");
        let hits:Value=serde_json::from_str(&output).unwrap();
        assert!(hits[0]["excerpt"].as_str().unwrap().len()<=1600);
        let turns=runtime.store.turns(sid).await.unwrap();
        assert!(turns.iter().any(|turn|turn.id==tid && turn.blocks.iter().any(|block|matches!(block,ContentBlock::Text { text,.. } if text.ends_with("durable tail") && text.len()>4096))));
        for child in &children {
            assert_eq!(child["evidence_ref"]["session_id"],child["session_id"]);
        }
    }

    #[tokio::test]
    async fn explorer_from_bypass_parent_is_confined_after_reopen() {
        let dir=tempfile::tempdir().unwrap();
        let workspace=dir.path().join("workspace");
        let outside=dir.path().join("outside");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("sentinel"),"forbidden secret bytes").unwrap();
        let provider=Arc::new(WorkerProvider::default());
        let tools=Arc::new(WorkerToolset::default());
        let runtime=kernel(dir.path(),provider.clone(),tools.clone()).with_sandbox_mode(athena_contract::SandboxMode::Bypass);
        seed_session(&runtime.store,"outside-session",&outside,"forbidden recall secret").await;
        let parent=runtime.create_session(workspace.clone(),ModelTarget::gpt_6_1_sol_default()).await.unwrap();
        let prompt=format!("explore {}",json!({"path":"../outside/sentinel","session_id":"outside-session"}));
        let events=run_prompt(&parent,format!("delegate-spec {}",json!({"slug":"explorer","prompt":prompt,"read_only":true,"isolate_worktree":false}))).await;
        let (output,error)=tool_result(&events,"delegate_subagent");
        assert!(!error,"{output}");
        let child:Value=serde_json::from_str(&output).unwrap();
        let id=child["session_id"].as_str().unwrap();
        assert_eq!(runtime.store.session_policy(id).await.unwrap().sandbox_mode,athena_contract::SandboxMode::Restricted);
        let id=id.to_owned();
        drop(parent);drop(runtime);
        let cold=kernel(dir.path(),provider.clone(),tools.clone()).with_sandbox_mode(athena_contract::SandboxMode::Bypass);
        let resumed=cold.resume_session(&id).await.unwrap();
        let events=run_prompt(&resumed,prompt).await;
        for name in ["read_file","write_file","session_recall","delegate_subagent"] {
            let (output,error)=tool_result(&events,name);
            assert!(error,"{name}: {output}");
            assert!(!output.contains("forbidden secret bytes") && !output.contains("forbidden recall secret"));
        }
        assert_eq!(std::fs::read_to_string(outside.join("sentinel")).unwrap(),"forbidden secret bytes");
        assert_eq!(tools.writes.load(Ordering::SeqCst),0);
        assert!(provider.requests.lock().unwrap().iter().filter(|request|request.session_id==id).all(|request|request.tools.iter().all(|tool|tool.read_only)));
    }

    #[tokio::test]
    async fn isolated_swarm_is_bounded_ordered_and_captures_each_worktree_diff() {
        let dir = tempfile::tempdir().unwrap();
        let repo = repo(dir.path()).await;
        let provider = Arc::new(WorkerProvider {
            barrier: Some(Barrier::new(2)),
            ..Default::default()
        });
        let tools = Arc::new(WorkerToolset::default());
        let kernel = kernel(dir.path(), provider.clone(), tools.clone());
        let mut specs: Vec<_> = [
            "write slow zero",
            "write fast one",
            "write slow two",
            "write fast three",
        ]
        .iter()
        .map(|p| spec("../../same worker", p, false, true))
        .collect();
        let mut custom = ModelTarget::gpt_6_1_sol_default();
        custom.model_id = "custom-worker".into();
        specs[1].target = Some(custom.clone());
        let results = tokio::time::timeout(
            Duration::from_secs(30),
            kernel.run_swarm(repo.clone(), specs.clone(), 2),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(provider.maximum.load(Ordering::SeqCst), 2);
        assert_eq!(results.len(), specs.len());
        let mut paths = std::collections::HashSet::new();
        let mut branches = std::collections::HashSet::new();
        for (result, input) in results.iter().zip(&specs) {
            assert!(result.succeeded, "{:?}", result.error);
            assert_eq!(result.slug, input.slug);
            assert_eq!(result.final_response, format!("completed {}", input.prompt));
            assert!(result.diff_summary.contains(&format!("+{}", input.prompt)));
            assert!(result.diff_summary.contains("--- /dev/null"));
            let path = result.worktree_path.as_ref().unwrap();
            assert_eq!(
                path.parent().unwrap(),
                repo.parent().unwrap().join(".athena-swarm")
            );
            assert_eq!(
                std::fs::read_to_string(path.join("tracked.txt")).unwrap(),
                input.prompt
            );
            assert_eq!(
                git(path, &["branch", "--show-current"])
                    .await
                    .unwrap()
                    .trim(),
                result.branch.as_ref().unwrap()
            );
            assert!(result
                .branch
                .as_ref()
                .unwrap()
                .starts_with("athena-swarm/same-worker-"));
            assert!(paths.insert(path.clone()));
            assert!(branches.insert(result.branch.clone()));
        }
        assert_eq!(
            std::fs::read_to_string(repo.join("tracked.txt")).unwrap(),
            "seed\n"
        );
        assert_eq!(tools.writes.load(Ordering::SeqCst), 4);
        assert!(tools.worktrees.lock().unwrap().iter().all(Option::is_some));
        let requests = provider.requests.lock().unwrap();
        assert!(requests
            .iter()
            .filter(|r| user_prompt(r) == specs[1].prompt)
            .all(|r| r.target == custom));
        assert!(requests
            .iter()
            .filter(|r| user_prompt(r) != specs[1].prompt)
            .all(|r| r.target == ModelTarget::gpt_6_1_sol_default()));
    }

    #[test]
    fn child_swarm_sessions_expose_recall_but_not_delegation_tools() {
        let dir = tempfile::tempdir().unwrap();
        let kernel = Arc::new(kernel(
            dir.path(),
            Arc::new(WorkerProvider::default()),
            Arc::new(WorkerToolset::default()),
        ));
        let kernel: Arc<dyn HarnessKernel> = kernel;
        let store = EventStore::open(dir.path().join("recall.sqlite")).unwrap();
        let schemas: Vec<_> = tools(
            kernel,
            store,
            Arc::new(WorkerToolset::default()),
            1,
        )
        .into_iter()
        .map(|tool| tool.schema().name)
        .collect();
        assert_eq!(schemas, vec!["session_recall"]);
    }

    #[tokio::test]
    async fn session_recall_returns_a_bounded_past_session_excerpt() {
        use crate::approvals::ApprovalQueue;
        use athena_contract::{ConversationTurn, SandboxMode};
        use chrono::Utc;

        let dir = tempfile::tempdir().unwrap();
        let store = EventStore::open(dir.path().join("recall.sqlite")).unwrap();
        store
            .create_session("past", dir.path(), "Past fix")
            .await
            .unwrap();
        store
            .append_turn(
                "past",
                ConversationTurn {
                    id: "t1".into(),
                    parent_id: None,
                    role: TurnRole::User,
                    blocks: vec![ContentBlock::Text {
                        text: "Resolved semaphore timeout by bounding worker concurrency".into(),
                        cache_control: None,
                    }],
                    created_at: Utc::now(),
                    pinned: false,
                    folded_into_turn_id: None,
                },
            )
            .await
            .unwrap();

        store.create_session("current",dir.path(),"Current").await.unwrap();
        let tool = SessionRecallTool { store };
        let (events, _rx) = tokio::sync::mpsc::unbounded_channel();
        let ctx = ToolExecutionContext {
            session_id: "current".into(),
            cwd: dir.path().to_owned(),
            worktree_path: None,
            sandbox_mode: SandboxMode::Restricted,
            edit_strategy: EditStrategy::ApplyPatch,
            approval_gate: Arc::new(ApprovalQueue::new("current", events)),
        };
        let result = tool
            .execute(json!({"query":"semaphore timeout"}), &ctx)
            .await
            .unwrap();
        assert!(!result.is_error);
        let recalled: Vec<Value> = serde_json::from_str(&result.output).unwrap();
        assert_eq!(recalled[0]["title"], "Past fix");
        assert_eq!(
            recalled[0]["excerpt"],
            "Resolved semaphore timeout by bounding worker concurrency"
        );
    }

    #[tokio::test]
    async fn read_only_swarm_hides_and_rejects_writes_without_worktrees_or_snapshots() {
        let dir = tempfile::tempdir().unwrap();
        let provider = Arc::new(WorkerProvider::default());
        let tools = Arc::new(WorkerToolset::default());
        let kernel = kernel(dir.path(), provider.clone(), tools.clone());
        let results = kernel
            .run_swarm(
                dir.path().to_owned(),
                vec![spec("research", "read-only adversary", true, true)],
                0,
            )
            .await
            .unwrap();
        assert!(results[0].succeeded, "{:?}", results[0].error);
        assert!(results[0].worktree_path.is_none());
        assert!(results[0].branch.is_none());
        assert_eq!(tools.writes.load(Ordering::SeqCst), 0);
        assert_eq!(tools.snapshots.load(Ordering::SeqCst), 0);
        assert!(!dir.path().join("forbidden.txt").exists());
        let requests = provider.requests.lock().unwrap();
        assert!(requests.iter().all(|r| r.tools.iter().all(|t| t.read_only)));
        assert!(requests[0].tools.iter().any(|t| t.name == "read_file"));
        assert!(requests.iter().flat_map(|r| &r.turns).flat_map(|t| &t.blocks).any(|b| matches!(b,ContentBlock::ToolResult { tool_name, is_error: true, .. } if tool_name == "write_file")));
    }

    #[tokio::test]
    async fn read_only_policy_survives_kernel_reopen_resume_and_fork() {
        let dir = tempfile::tempdir().unwrap();
        let provider = Arc::new(WorkerProvider::default());
        let tools = Arc::new(WorkerToolset::default());
        let runtime = kernel(dir.path(), provider.clone(), tools.clone());
        let results = runtime
            .run_swarm(
                dir.path().to_owned(),
                vec![spec("persisted-research", "initial research", true, true)],
                1,
            )
            .await
            .unwrap();
        assert!(results[0].succeeded);
        let session_id = results[0].session_id.clone();
        drop(runtime);
        let reopened = kernel(dir.path(), provider.clone(), tools.clone());
        let resumed = reopened.resume_session(&session_id).await.unwrap();
        let resumed_events: Vec<_> = resumed
            .submit_prompt("read-only adversary".into(), TaskPhase::Plan)
            .await
            .unwrap()
            .collect()
            .await;
        assert!(resumed_events.iter().all(Result::is_ok));
        let last_turn = reopened
            .store
            .turns(&session_id)
            .await
            .unwrap()
            .last()
            .unwrap()
            .id
            .clone();
        let fork_id = resumed.fork_session(&last_turn).await.unwrap();
        let forked = reopened.resume_session(&fork_id).await.unwrap();
        let fork_events: Vec<_> = forked
            .submit_prompt("read-only adversary".into(), TaskPhase::Plan)
            .await
            .unwrap()
            .collect()
            .await;
        assert!(fork_events.iter().all(Result::is_ok));
        for events in [&resumed_events, &fork_events] {
            assert!(events.iter().filter_map(|e| match e {
                Ok(HarnessEvent::TurnAppended { turn, .. }) => Some(&turn.blocks), _ => None
            }).flatten().any(|b| matches!(b, ContentBlock::ToolResult { tool_name, is_error: true, .. } if tool_name == "write_file")));
        }
        let requests = provider.requests.lock().unwrap();
        for id in [&session_id, &fork_id] {
            let session_requests: Vec<_> =
                requests.iter().filter(|r| &r.session_id == id).collect();
            assert!(!session_requests.is_empty());
            assert!(session_requests
                .iter()
                .all(|r| r.tools.iter().all(|t| t.read_only)));
            assert!(session_requests
                .iter()
                .all(|r| !r.tools.iter().any(|t| matches!(
                    t.name.as_str(),
                    "write_file" | "swarm_fanout" | "delegate_subagent"
                ))));
            assert!(session_requests
                .iter()
                .all(|r| r.tools.iter().any(|t| t.name == "read_file")));
        }
        assert_eq!(tools.writes.load(Ordering::SeqCst), 0);
        assert_eq!(tools.snapshots.load(Ordering::SeqCst), 0);
        assert!(!dir.path().join("forbidden.txt").exists());
    }

    #[tokio::test]
    async fn orchestrator_can_call_fanout_and_delegate_tools() {
        let dir = tempfile::tempdir().unwrap();
        let provider = Arc::new(WorkerProvider::default());
        let kernel = kernel(
            dir.path(),
            provider.clone(),
            Arc::new(WorkerToolset::default()),
        );
        for prompt in ["orchestrate", "delegate"] {
            let session = kernel
                .create_session(dir.path().to_owned(), ModelTarget::gpt_6_1_sol_default())
                .await
                .unwrap();
            let events: Vec<_> = session
                .submit_prompt(prompt.into(), TaskPhase::Plan)
                .await
                .unwrap()
                .collect()
                .await;
            assert!(events.iter().all(Result::is_ok));
            let name = if prompt == "orchestrate" {
                "swarm_fanout"
            } else {
                "delegate_subagent"
            };
            let output = events
                .iter()
                .filter_map(|e| match e {
                    Ok(HarnessEvent::TurnAppended { turn, .. }) => Some(&turn.blocks),
                    _ => None,
                })
                .flatten()
                .find_map(|b| match b {
                    ContentBlock::ToolResult {
                        tool_name,
                        content,
                        is_error,
                        ..
                    } if tool_name == name => {
                        assert!(!is_error);
                        Some(content)
                    }
                    _ => None,
                })
                .expect("delegation tool returned a result");
            let value: Value = serde_json::from_str(output).unwrap();
            if prompt == "orchestrate" {
                assert_eq!(value[0]["slug"], "one");
                assert_eq!(value[1]["slug"], "two");
                assert_eq!(value[1]["final_response"], "completed child two");
            } else {
                assert_eq!(value["slug"], "single");
                assert_eq!(value["final_response"], "completed delegated child");
            }
        }
        let requests = provider.requests.lock().unwrap();
        assert!(requests
            .iter()
            .any(|r| r.tools.iter().any(|t| t.name == "swarm_fanout")
                && r.tools.iter().any(|t| t.name == "delegate_subagent")));
    }

    #[tokio::test]
    async fn failed_worktree_does_not_discard_other_results_and_zero_concurrency_runs_serially() {
        let dir = tempfile::tempdir().unwrap();
        let provider = Arc::new(WorkerProvider::default());
        let kernel = kernel(
            dir.path(),
            provider.clone(),
            Arc::new(WorkerToolset::default()),
        );
        let results = kernel
            .run_swarm(
                dir.path().to_owned(),
                vec![
                    spec("bad", "cannot run", false, true),
                    spec("good", "research one", true, false),
                    spec("also-good", "research two", true, false),
                ],
                0,
            )
            .await
            .unwrap();
        assert!(!results[0].succeeded);
        assert!(results[0].error.as_ref().unwrap().contains("git"));
        assert!(results[1].succeeded);
        assert!(results[2].succeeded);
        assert_eq!(provider.maximum.load(Ordering::SeqCst), 1);
        assert!(kernel
            .run_swarm(dir.path().to_owned(), Vec::new(), 8)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn unattended_workers_deny_approval_without_hanging_or_editing() {
        let dir = tempfile::tempdir().unwrap();
        let provider = Arc::new(WorkerProvider::default());
        let tools = Arc::new(WorkerToolset::default());
        let kernel = kernel(dir.path(), provider, tools.clone());
        let results = tokio::time::timeout(
            Duration::from_secs(5),
            kernel.run_swarm(
                dir.path().to_owned(),
                vec![spec("approval", "approval required", false, false)],
                1,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!results[0].succeeded);
        assert!(results[0]
            .error
            .as_ref()
            .unwrap()
            .contains("approval required"));
        assert_eq!(tools.writes.load(Ordering::SeqCst), 0);
        assert_eq!(tools.snapshots.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn concurrency_is_capped_at_sixteen() {
        let dir = tempfile::tempdir().unwrap();
        let provider = Arc::new(WorkerProvider::default());
        let kernel = kernel(
            dir.path(),
            provider.clone(),
            Arc::new(WorkerToolset::default()),
        );
        let results = kernel
            .run_swarm(
                dir.path().to_owned(),
                (0..24)
                    .map(|i| spec(&i.to_string(), "read slow", true, false))
                    .collect(),
                usize::MAX,
            )
            .await
            .unwrap();
        assert!(results.iter().all(|r| r.succeeded));
        let maximum = provider.maximum.load(Ordering::SeqCst);
        assert!(
            (2..=16).contains(&maximum),
            "maximum concurrent workers: {maximum}"
        );
    }
}
