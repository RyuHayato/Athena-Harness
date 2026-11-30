//! Deterministic three-way conflict detector and merger for managed
//! `.athena-swarm/*` Git worktrees.
//!
//! The merge is analysis-first: every worker's tracked diff and untracked
//! files are compared against every other worker *before* the main workspace
//! is touched. Any file-level or line-range overlap aborts the merge with a
//! structured report. When the plan is conflict-free the merger snapshots the
//! main workspace, applies each worker with `git apply --3way` (after a
//! `--check` pre-pass), copies untracked files under a confined-write policy,
//! and rolls back through the snapshot if any single step fails.
use crate::swarm::{git, git_path};
use athena_contract::{
    AthenaError, HarnessEvent, Tool, ToolExecutionContext, ToolOutput, ToolSchema,
    ToolsetProvider,
};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use tokio::{io::AsyncWriteExt, process::Command};
use uuid::Uuid;

/// Maximum byte size accepted for a copied untracked file.
const MAX_UNTRACKED_BYTES: usize = 16 * 1024 * 1024;
/// Branch prefix that identifies worktrees this harness created and manages.
const MANAGED_BRANCH_PREFIX: &str = "athena-swarm/";

/// One file-level collision between two or more swarm workers.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct SwarmMergeConflict {
    pub file: String,
    pub workers: Vec<String>,
    pub detail: String,
}

/// Structured outcome of a swarm worktree merge attempt.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct SwarmMergeReport {
    pub merged_slugs: Vec<String>,
    pub touched_files: Vec<String>,
    pub conflicts: Vec<SwarmMergeConflict>,
    pub checkpoint_sha: String,
    pub applied: bool,
    pub dry_run: bool,
    pub removed_worktrees: Vec<String>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
struct ManagedWorktree {
    path: PathBuf,
    branch: String,
    slug: String,
}

#[derive(Debug, Clone)]
struct FileTouch {
    path: String,
    status: char,
    /// Inclusive-start, exclusive-end changed ranges on the new diff side.
    ranges: Vec<(u64, u64)>,
}

#[derive(Debug, Clone)]
struct UntrackedFile {
    path: String,
    bytes: Vec<u8>,
}

#[derive(Debug, Clone)]
struct WorkerChanges {
    slug: String,
    path: PathBuf,
    branch: String,
    tracked_patch: String,
    files: Vec<FileTouch>,
    untracked: Vec<UntrackedFile>,
}

/// Merge managed swarm worktrees back into the main workspace.
pub(crate) async fn merge(
    toolset: &dyn ToolsetProvider,
    cwd: &Path,
    worktrees: &[String],
    dry_run: bool,
    cleanup_on_success: bool,
) -> Result<SwarmMergeReport, AthenaError> {
    if worktrees.is_empty() {
        return Err(AthenaError::Tool {
            tool: "swarm_merge".into(),
            message: "at least one swarm worktree path or branch is required".into(),
        });
    }
    let root = match git(cwd, &["rev-parse", "--show-toplevel"]).await {
        Ok(root) => PathBuf::from(root.trim()),
        Err(error) => {
            return Err(AthenaError::Config(format!(
                "swarm merge requires a git repository: {error}"
            )))
        }
    };
    let resolved = resolve_worktrees(&root, worktrees).await?;

    let mut workers = Vec::new();
    let mut conflicts = Vec::new();
    for worktree in &resolved {
        let (changes, mut unsupported) = analyze_worktree(worktree).await?;
        conflicts.append(&mut unsupported);
        workers.push(changes);
    }
    let merged_slugs: Vec<String> = resolved.iter().map(|w| w.slug.clone()).collect();
    let mut touched_files = Vec::new();
    let mut checkpoint_sha = String::new();
    let mut removed_worktrees = Vec::new();
    let mut warnings = Vec::new();

    conflicts.extend(overlap_conflicts(&workers));
    if !conflicts.is_empty() {
        // Analysis-only failure: nothing was merged and the main workspace was
        // never touched, so no snapshot, apply, or cleanup may run.
        return Ok(SwarmMergeReport {
            merged_slugs: Vec::new(),
            touched_files,
            conflicts: normalize_conflicts(conflicts),
            checkpoint_sha,
            applied: false,
            dry_run,
            removed_worktrees,
            warnings,
        });
    }
    touched_files = plan_files(&workers);
    if dry_run {
        return Ok(SwarmMergeReport {
            merged_slugs,
            touched_files,
            conflicts,
            checkpoint_sha,
            applied: false,
            dry_run,
            removed_worktrees,
            warnings,
        });
    }

    checkpoint_sha = toolset
        .snapshot_workspace(cwd, &format!("pre-swarm-merge-{}", Uuid::new_v4()))
        .await?;
    for worker in &workers {
        if !worker.tracked_patch.trim().is_empty() {
            if let Err(error) = apply_patch(&root, &worker.tracked_patch).await {
                rollback(toolset, cwd, &checkpoint_sha).await;
                conflicts.push(SwarmMergeConflict {
                    file: worker
                        .files
                        .first()
                        .map(|f| f.path.clone())
                        .unwrap_or_default(),
                    workers: vec![worker.slug.clone()],
                    detail: format!("git apply --3way failed: {error}"),
                });
                return Ok(SwarmMergeReport {
                    merged_slugs: Vec::new(),
                    touched_files: Vec::new(),
                    conflicts: normalize_conflicts(conflicts),
                    checkpoint_sha,
                    applied: false,
                    dry_run,
                    removed_worktrees,
                    warnings,
                });
            }
        }
        for file in &worker.untracked {
            if let Err(error) = copy_untracked(&root, file).await {
                rollback(toolset, cwd, &checkpoint_sha).await;
                conflicts.push(SwarmMergeConflict {
                    file: file.path.clone(),
                    workers: vec![worker.slug.clone()],
                    detail: format!("untracked copy failed: {error}"),
                });
                return Ok(SwarmMergeReport {
                    merged_slugs: Vec::new(),
                    touched_files: Vec::new(),
                    conflicts: normalize_conflicts(conflicts),
                    checkpoint_sha,
                    applied: false,
                    dry_run,
                    removed_worktrees,
                    warnings,
                });
            }
        }
    }

    if cleanup_on_success {
        for worker in &workers {
            let path = worker.path.to_string_lossy().into_owned();
            let short = worker
                .branch
                .strip_prefix("refs/heads/")
                .unwrap_or(&worker.branch)
                .to_owned();
            match git(&root, &["worktree", "remove", "--force", &path]).await {
                Ok(_) => removed_worktrees.push(path),
                Err(error) => {
                    warnings.push(format!("worktree remove failed for {path}: {error}"))
                }
            }
            match git(&root, &["branch", "-D", &short]).await {
                Ok(_) => {}
                Err(error) => warnings.push(format!("branch delete failed for {short}: {error}")),
            }
        }
    }

    Ok(SwarmMergeReport {
        merged_slugs,
        touched_files,
        conflicts,
        checkpoint_sha,
        applied: true,
        dry_run,
        removed_worktrees,
        warnings,
    })
}

async fn rollback(toolset: &dyn ToolsetProvider, cwd: &Path, checkpoint_sha: &str) {
    if checkpoint_sha.is_empty() {
        return;
    }
    if let Err(error) = toolset.restore_snapshot(cwd, checkpoint_sha).await {
        tracing::warn!(error = %error, "swarm merge rollback failed");
    }
}

fn normalize_conflicts(mut conflicts: Vec<SwarmMergeConflict>) -> Vec<SwarmMergeConflict> {
    conflicts.sort_by(|a, b| a.file.cmp(&b.file).then_with(|| a.workers.cmp(&b.workers)));
    conflicts.dedup();
    conflicts
}

fn plan_files(workers: &[WorkerChanges]) -> Vec<String> {
    let mut files: Vec<String> = workers
        .iter()
        .flat_map(|worker| {
            worker
                .files
                .iter()
                .map(|f| f.path.clone())
                .chain(worker.untracked.iter().map(|f| f.path.clone()))
        })
        .collect();
    files.sort();
    files.dedup();
    files
}

/// Resolve caller-supplied paths or branch names to managed worktrees.
async fn resolve_worktrees(
    root: &Path,
    inputs: &[String],
) -> Result<Vec<ManagedWorktree>, AthenaError> {
    let listing = git(root, &["worktree", "list", "--porcelain"]).await?;
    let mut listed: Vec<ManagedWorktree> = Vec::new();
    for record in listing.split("\n\n") {
        let mut path = None;
        let mut branch = None;
        for line in record.lines() {
            if let Some(rest) = line.strip_prefix("worktree ") {
                path = Some(PathBuf::from(rest));
            } else if let Some(rest) = line.strip_prefix("branch ") {
                branch = Some(rest.to_owned());
            }
        }
        let Some(path) = path else {
            continue;
        };
        let branch = branch.unwrap_or_default();
        let slug = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        listed.push(ManagedWorktree {
            path,
            branch,
            slug,
        });
    }
    let mut resolved = Vec::new();
    for input in inputs {
        let input = input.trim();
        let mut matched: Option<ManagedWorktree> = None;
        for candidate in &listed {
            let short = candidate
                .branch
                .strip_prefix("refs/heads/")
                .unwrap_or(&candidate.branch);
            if input == short || input == candidate.branch {
                matched = Some(candidate.clone());
                break;
            }
            if same_path(&candidate.path, input) {
                matched = Some(candidate.clone());
                break;
            }
        }
        if matched.is_none() && Path::new(input).exists() {
            if let Ok(actual) = tokio::fs::canonicalize(input).await {
                for candidate in &listed {
                    if let Ok(listed_actual) = tokio::fs::canonicalize(&candidate.path).await {
                        if same_path(&listed_actual, &actual.to_string_lossy()) {
                            matched = Some(candidate.clone());
                            break;
                        }
                    }
                }
            }
        }
        let candidate = matched.ok_or_else(|| AthenaError::Tool {
            tool: "swarm_merge".into(),
            message: format!("unknown or unmanaged worktree: {input}"),
        })?;
        let managed = format!("refs/heads/{MANAGED_BRANCH_PREFIX}");
        if !candidate.branch.starts_with(&managed) {
            return Err(AthenaError::Tool {
                tool: "swarm_merge".into(),
                message: format!(
                    "worktree {input} is not a managed athena-swarm worktree (branch {})",
                    candidate.branch
                ),
            });
        }
        if resolved
            .iter()
            .any(|r: &ManagedWorktree| same_path(&r.path, &candidate.path.to_string_lossy()))
        {
            return Err(AthenaError::Tool {
                tool: "swarm_merge".into(),
                message: format!("duplicate worktree input: {input}"),
            });
        }
        resolved.push(candidate);
    }
    Ok(resolved)
}

fn same_path(a: &Path, b: &str) -> bool {
    let normalize = |value: &str| value.replace('\\', "/");
    let left = normalize(&a.to_string_lossy());
    let right = normalize(b);
    if cfg!(windows) {
        left.eq_ignore_ascii_case(&right)
    } else {
        left == right
    }
}

/// Capture one worker's tracked diff and untracked files against its base.
async fn analyze_worktree(
    worktree: &ManagedWorktree,
) -> Result<(WorkerChanges, Vec<SwarmMergeConflict>), AthenaError> {
    let name_status = git(
        &worktree.path,
        &["diff", "--name-status", "-z", "HEAD", "--"],
    )
    .await?;
    let tracked_patch = git(&worktree.path, &["diff", "--binary", "HEAD", "--"]).await?;
    let untracked_raw = git(
        &worktree.path,
        &["ls-files", "--others", "--exclude-standard", "-z"],
    )
    .await?;

    let mut files = parse_name_status(&name_status);
    let ranges = hunk_ranges(&tracked_patch);
    for file in &mut files {
        if let Some(found) = ranges.get(&file.path) {
            file.ranges = found.clone();
        }
    }

    let mut untracked = Vec::new();
    let mut rejected = Vec::new();
    for relative in untracked_raw.split('\0').filter(|s| !s.is_empty()) {
        let absolute = worktree.path.join(relative);
        let entry = match tokio::fs::symlink_metadata(&absolute).await {
            Ok(metadata) => metadata,
            Err(_) => {
                rejected.push(SwarmMergeConflict {
                    file: relative.to_owned(),
                    workers: vec![worktree.slug.clone()],
                    detail: "untracked entry disappeared during analysis".into(),
                });
                continue;
            }
        };
        if entry.is_symlink() || !entry.is_file() {
            rejected.push(SwarmMergeConflict {
                file: relative.to_owned(),
                workers: vec![worktree.slug.clone()],
                detail: "untracked entry is a symlink or directory, refusing to copy".into(),
            });
            continue;
        }
        if entry.len() as usize > MAX_UNTRACKED_BYTES {
            rejected.push(SwarmMergeConflict {
                file: relative.to_owned(),
                workers: vec![worktree.slug.clone()],
                detail: format!(
                    "untracked file exceeds the {MAX_UNTRACKED_BYTES} byte copy limit"
                ),
            });
            continue;
        }
        let bytes = match tokio::fs::read(&absolute).await {
            Ok(bytes) => bytes,
            Err(_) => {
                rejected.push(SwarmMergeConflict {
                    file: relative.to_owned(),
                    workers: vec![worktree.slug.clone()],
                    detail: "untracked file could not be read".into(),
                });
                continue;
            }
        };
        untracked.push(UntrackedFile {
            path: relative.replace('\\', "/"),
            bytes,
        });
    }
    for file in &untracked {
        files.push(FileTouch {
            path: file.path.clone(),
            status: 'A',
            ranges: Vec::new(),
        });
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    files.dedup_by(|a, b| a.path == b.path);

    Ok((
        WorkerChanges {
            slug: worktree.slug.clone(),
            path: worktree.path.clone(),
            branch: worktree.branch.clone(),
            tracked_patch,
            files,
            untracked,
        },
        rejected,
    ))
}

/// Parse `git diff --name-status -z` records into touched files.
fn parse_name_status(raw: &str) -> Vec<FileTouch> {
    let fields: Vec<&str> = raw.split('\0').filter(|f| !f.is_empty()).collect();
    let mut files = Vec::new();
    let mut index = 0;
    while index < fields.len() {
        let status = fields[index].chars().next().unwrap_or('M');
        index += 1;
        let Some(path) = fields.get(index) else {
            break;
        };
        index += 1;
        // Rename/copy records carry the original path as an extra field.
        if matches!(status, 'R' | 'C') && fields.get(index).is_some() {
            index += 1;
        }
        files.push(FileTouch {
            path: path.replace('\\', "/"),
            status,
            ranges: Vec::new(),
        });
    }
    files
}

/// Extract new-side changed line ranges per file from a unified diff.
fn hunk_ranges(patch: &str) -> std::collections::HashMap<String, Vec<(u64, u64)>> {
    let mut out: std::collections::HashMap<String, Vec<(u64, u64)>> =
        std::collections::HashMap::new();
    let mut current: Option<String> = None;
    for line in patch.lines() {
        if let Some(rest) = line.strip_prefix("+++ b/") {
            current = Some(rest.replace('\\', "/"));
        } else if line.starts_with("+++ /dev/null") {
            current = None;
        } else if let Some((start, count)) = parse_hunk_header(line) {
            if let Some(file) = &current {
                out.entry(file.clone()).or_default().push((start, start + count));
            }
        }
    }
    out
}

/// Parse `@@ -a[,b] +c[,d] @@` into the new-side `(start, count)`.
fn parse_hunk_header(line: &str) -> Option<(u64, u64)> {
    let rest = line.strip_prefix("@@ ")?;
    for part in rest.split(' ') {
        let Some(spec) = part.strip_prefix('+') else {
            continue;
        };
        let (start, count) = match spec.split_once(',') {
            Some((s, c)) => (s.parse::<u64>().ok()?, c.parse::<u64>().ok()?),
            None => (spec.parse::<u64>().ok()?, 1),
        };
        return Some((start, count));
    }
    None
}

fn ranges_overlap(a: (u64, u64), b: (u64, u64)) -> bool {
    a.0 < b.1 && b.0 < a.1
}

/// Worker touch record for cross-worker overlap analysis: slug, diff status,
/// and changed line ranges on the new side.
type WorkerTouch = (String, char, Vec<(u64, u64)>);

/// Cross-worker file-level and line-range conflict detection.
fn overlap_conflicts(workers: &[WorkerChanges]) -> Vec<SwarmMergeConflict> {
    let mut by_file: std::collections::BTreeMap<String, Vec<WorkerTouch>> =
        std::collections::BTreeMap::new();
    for worker in workers {
        for file in &worker.files {
            by_file
                .entry(file.path.clone())
                .or_default()
                .push((worker.slug.clone(), file.status, file.ranges.clone()));
        }
    }
    let mut conflicts = Vec::new();
    for (file, touches) in by_file {
        let mut slugs: Vec<String> = touches.iter().map(|(slug, _, _)| slug.clone()).collect();
        slugs.sort();
        slugs.dedup();
        if slugs.len() < 2 {
            continue;
        }
        let deleters: Vec<String> = touches
            .iter()
            .filter(|(_, status, _)| *status == 'D')
            .map(|(slug, _, _)| slug.clone())
            .collect();
        let adders: Vec<String> = touches
            .iter()
            .filter(|(_, status, _)| *status == 'A')
            .map(|(slug, _, _)| slug.clone())
            .collect();
        let others: Vec<String> = touches
            .iter()
            .filter(|(_, status, _)| *status != 'D' && *status != 'A')
            .map(|(slug, _, _)| slug.clone())
            .collect();
        let detail = if !deleters.is_empty() {
            if others.is_empty() && adders.is_empty() {
                format!("deleted by multiple workers: {}", deleters.join(", "))
            } else {
                let mut touched = adders;
                touched.extend(others);
                format!(
                    "deleted by {} while touched by {}",
                    deleters.join(", "),
                    touched.join(", ")
                )
            }
        } else if !adders.is_empty() {
            if others.is_empty() {
                format!("added by multiple workers: {}", adders.join(", "))
            } else {
                format!(
                    "added by {} while modified by {}",
                    adders.join(", "),
                    others.join(", ")
                )
            }
        } else {
            let mut overlap_detail = None;
            'outer: for i in 0..touches.len() {
                for j in (i + 1)..touches.len() {
                    for a in &touches[i].2 {
                        for b in &touches[j].2 {
                            if ranges_overlap(*a, *b) {
                                overlap_detail = Some(format!(
                                    "overlapping line ranges: {}@{}-{}, {}@{}-{}",
                                    touches[i].0, a.0, a.1, touches[j].0, b.0, b.1
                                ));
                                break 'outer;
                            }
                        }
                    }
                }
            }
            match overlap_detail {
                Some(detail) => detail,
                None => continue,
            }
        };
        conflicts.push(SwarmMergeConflict {
            file,
            workers: slugs,
            detail,
        });
    }
    conflicts
}

/// Apply one worker's tracked patch with a `--check` pre-pass, then `--3way`.
async fn apply_patch(root: &Path, patch: &str) -> Result<(), AthenaError> {
    for args in [
        &["apply", "--check", "--3way", "-"][..],
        &["apply", "--3way", "-"][..],
    ] {
        let mut child = Command::new("git")
            .current_dir(git_path(root))
            .args(args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .env("GIT_TERMINAL_PROMPT", "0")
            .kill_on_drop(true)
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(patch.as_bytes()).await?;
        }
        let output = child.wait_with_output().await?;
        if !output.status.success() {
            return Err(AthenaError::Tool {
                tool: "swarm_git".into(),
                message: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }
    }
    Ok(())
}

/// Confined copy of one untracked file into the main workspace.
async fn copy_untracked(root: &Path, file: &UntrackedFile) -> Result<(), AthenaError> {
    validate_relative(&file.path)?;
    let destination = root.join(&file.path);
    if tokio::fs::try_exists(&destination).await? {
        return Err(AthenaError::Tool {
            tool: "swarm_merge".into(),
            message: format!("destination already exists: {}", file.path),
        });
    }
    if let Some(parent) = destination.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    tokio::fs::write(&destination, &file.bytes).await?;
    Ok(())
}

fn validate_relative(relative: &str) -> Result<(), AthenaError> {
    let path = Path::new(relative);
    if relative.is_empty() {
        return Err(AthenaError::Tool {
            tool: "swarm_merge".into(),
            message: "untracked path is empty".into(),
        });
    }
    if path.is_absolute() {
        return Err(AthenaError::Tool {
            tool: "swarm_merge".into(),
            message: format!("untracked path must be relative: {relative}"),
        });
    }
    for component in path.components() {
        if !matches!(component, Component::Normal(_)) {
            return Err(AthenaError::Tool {
                tool: "swarm_merge".into(),
                message: format!("untracked path escapes the workspace: {relative}"),
            });
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct SwarmMergeArgs {
    worktrees: Vec<String>,
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    cleanup_on_success: bool,
}

/// Model-callable `swarm_merge` tool backed by the kernel toolset.
pub struct SwarmMergeTool {
    pub(crate) toolset: Arc<dyn ToolsetProvider>,
    pub(crate) store: crate::store::EventStore,
}

#[async_trait::async_trait]
impl Tool for SwarmMergeTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "swarm_merge".into(),
            description: "Detect conflicts across managed .athena-swarm worktrees and atomically merge them into the main workspace. Run with dry_run=true first to preview conflicts.".into(),
            input_schema: json!({
                "type":"object",
                "properties":{
                    "worktrees":{"type":"array","items":{"type":"string"},"description":"Managed .athena-swarm worktree paths or athena-swarm/* branch names"},
                    "dry_run":{"type":"boolean","default":false,"description":"Analyze and report without touching the workspace"},
                    "cleanup_on_success":{"type":"boolean","default":false,"description":"Remove merged worktrees and their branches after a clean merge"}
                },
                "required":["worktrees"]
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
        let args: SwarmMergeArgs = serde_json::from_value(args)?;
        let report = merge(
            self.toolset.as_ref(),
            &ctx.cwd,
            &args.worktrees,
            args.dry_run,
            args.cleanup_on_success,
        )
        .await?;
        if report.applied {
            self.store
                .append_event(HarnessEvent::CheckpointCreated {
                    session_id: ctx.session_id.clone(),
                    shadow_commit_sha: report.checkpoint_sha.clone(),
                    turn_id: Uuid::new_v4().to_string(),
                    timestamp: Utc::now(),
                })
                .await?;
        }
        Ok(ToolOutput {
            output: serde_json::to_string(&report)?,
            is_error: !report.conflicts.is_empty(),
            metadata: Default::default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hunk_headers_parse_new_side_ranges() {
        assert_eq!(parse_hunk_header("@@ -1,3 +1,4 @@"), Some((1, 4)));
        assert_eq!(parse_hunk_header("@@ -5 +5,0 @@"), Some((5, 0)));
        assert_eq!(parse_hunk_header("@@ -0,0 +1,7 @@"), Some((1, 7)));
        assert_eq!(parse_hunk_header("+++ b/file.rs"), None);
    }

    #[test]
    fn touching_ranges_do_not_overlap_but_intersecting_ones_do() {
        assert!(ranges_overlap((4, 8), (7, 12)));
        assert!(!ranges_overlap((1, 4), (4, 9)));
        assert!(!ranges_overlap((4, 4), (4, 6)));
        assert!(ranges_overlap((4, 6), (5, 7)));
    }

    #[test]
    fn name_status_records_parse_statuses_and_renames() {
        let raw = "M\0src/a.rs\0D\0tests/old.rs\0R100\0src/new.rs\0src/old.rs\0";
        let files = parse_name_status(raw);
        assert_eq!(files.len(), 3);
        assert_eq!(files[0].path, "src/a.rs");
        assert_eq!(files[0].status, 'M');
        assert_eq!(files[1].path, "tests/old.rs");
        assert_eq!(files[1].status, 'D');
        assert_eq!(files[2].path, "src/new.rs");
        assert_eq!(files[2].status, 'R');
    }

    #[test]
    fn hunk_ranges_map_to_their_files() {
        let patch = "diff --git a/a.rs b/a.rs\n--- a/a.rs\n+++ b/a.rs\n@@ -1,2 +1,3 @@\n+x\ndiff --git a/b.rs b/b.rs\n--- a/b.rs\n+++ b/b.rs\n@@ -10 +10 @@\n-y\n+z\n";
        let ranges = hunk_ranges(patch);
        assert_eq!(ranges.get("a.rs"), Some(&vec![(1, 4)]));
        assert_eq!(ranges.get("b.rs"), Some(&vec![(10, 11)]));
    }

    #[test]
    fn overlapping_edits_conflict_while_disjoint_edits_merge() {
        let worker = |slug: &str, path: &str, status: char, ranges: Vec<(u64, u64)>| WorkerChanges {
            slug: slug.into(),
            path: PathBuf::from(slug),
            branch: format!("refs/heads/athena-swarm/{slug}"),
            tracked_patch: String::new(),
            files: vec![FileTouch {
                path: path.into(),
                status,
                ranges,
            }],
            untracked: Vec::new(),
        };
        let disjoint = vec![
            worker("w1", "shared.rs", 'M', vec![(1, 3)]),
            worker("w2", "shared.rs", 'M', vec![(40, 45)]),
        ];
        assert!(overlap_conflicts(&disjoint).is_empty());
        let overlapping = vec![
            worker("w1", "shared.rs", 'M', vec![(1, 10)]),
            worker("w2", "shared.rs", 'M', vec![(5, 12)]),
        ];
        let conflicts = overlap_conflicts(&overlapping);
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0].file, "shared.rs");
        assert_eq!(conflicts[0].workers, vec!["w1", "w2"]);
        assert!(conflicts[0].detail.contains("overlapping line ranges"));
        let add_add = vec![
            worker("w1", "new.rs", 'A', Vec::new()),
            worker("w2", "new.rs", 'A', Vec::new()),
        ];
        let conflicts = overlap_conflicts(&add_add);
        assert_eq!(conflicts[0].detail, "added by multiple workers: w1, w2");
        let delete_modify = vec![
            worker("w1", "gone.rs", 'D', Vec::new()),
            worker("w2", "gone.rs", 'M', vec![(1, 2)]),
        ];
        let conflicts = overlap_conflicts(&delete_modify);
        assert_eq!(conflicts[0].detail, "deleted by w1 while touched by w2");
    }

    #[test]
    fn relative_paths_must_stay_inside_the_workspace() {
        assert!(validate_relative("src/new.txt").is_ok());
        assert!(validate_relative("deep/nested/dir/file.bin").is_ok());
        assert!(validate_relative("../escape.txt").is_err());
        assert!(validate_relative("/absolute.txt").is_err());
        assert!(validate_relative("").is_err());
    }
}
