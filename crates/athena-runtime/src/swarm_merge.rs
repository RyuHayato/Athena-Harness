//! Deterministic three-way conflict detector and merger for managed
//! `.athena-swarm/*` Git worktrees.
//!
//! The merge is analysis-first: every worker's tracked diff and untracked
//! files are compared against every other worker *before* the main workspace
//! is touched. Any file-level or line-range overlap aborts the merge with a
//! structured report. When the plan is conflict-free the merger snapshots the
//! main workspace, applies each worker with `git apply --3way` through a private
//! index, and installs untracked files without clobbering destinations. A local
//! journal restores only attempted paths; incomplete rollback explicitly retains
//! the checkpoint and affected paths for recovery. Dropping the merge future
//! mid-apply (prompt cancellation or event-stream close) runs the same journal
//! rollback instead of silently keeping partial worker changes.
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
    /// A failed merge could not restore every affected path. Keep the checkpoint
    /// and workers available until the caller explicitly resolves recovery.
    pub recovery_required: bool,
    pub recovery_paths: Vec<String>,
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
    head: String,
    base: String,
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
    merge_inner(
        toolset,
        cwd,
        worktrees,
        dry_run,
        cleanup_on_success,
        MergeFaults::default(),
    )
    .await
}

#[derive(Default)]
struct MergeFaults {
    #[cfg(test)]
    fail_after_worker: Option<usize>,
    #[cfg(test)]
    fail_rollback: Option<&'static str>,
    /// Test-only deterministic cancellation point: once this worker index has
    /// been applied the merge signals the sender and parks until the caller
    /// drops the merge future.
    #[cfg(test)]
    park_after_worker: Option<(usize, tokio::sync::oneshot::Sender<()>)>,
}

async fn merge_inner(
    toolset: &dyn ToolsetProvider,
    cwd: &Path,
    worktrees: &[String],
    dry_run: bool,
    cleanup_on_success: bool,
    faults: MergeFaults,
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
    let main_head = git(&root, &["rev-parse", "--verify", "HEAD"]).await?;

    let mut workers = Vec::new();
    let mut conflicts = Vec::new();
    for worktree in &resolved {
        let head = git(&worktree.path, &["rev-parse", "--verify", "HEAD"]).await?;
        let bases = git(
            &root,
            &["merge-base", "--all", main_head.trim(), head.trim()],
        )
        .await?;
        let bases: Vec<_> = bases.lines().collect();
        if bases.len() != 1 {
            return Err(AthenaError::Tool {
                tool: "swarm_merge".into(),
                message: format!(
                    "worker {} requires exactly one verified common base",
                    worktree.slug
                ),
            });
        }
        let (changes, mut unsupported) = analyze_worktree(worktree, bases[0], head.trim()).await?;
        conflicts.append(&mut unsupported);
        workers.push(changes);
    }
    let merged_slugs: Vec<String> = resolved.iter().map(|w| w.slug.clone()).collect();
    let mut touched_files = Vec::new();
    let mut checkpoint_sha = String::new();
    let mut removed_worktrees = Vec::new();
    let mut warnings = Vec::new();

    conflicts.extend(overlap_conflicts(&workers));
    let dirty = git(
        &root,
        &["diff", "--no-renames", "--name-only", "-z", "HEAD", "--"],
    )
    .await?;
    for file in plan_files(&workers) {
        if dirty.split('\0').any(|path| path == file) {
            conflicts.push(SwarmMergeConflict {
                file,
                workers: Vec::new(),
                detail:
                    "destination has local tracked changes; preserve them before merging this path"
                        .into(),
            });
        }
    }
    if !conflicts.is_empty() {
        // Analysis-only failure: nothing was merged and the main workspace was
        // never touched, so no snapshot, apply, or cleanup may run.
        return Ok(SwarmMergeReport {
            merged_slugs: Vec::new(),
            touched_files,
            conflicts: normalize_conflicts(conflicts),
            checkpoint_sha,
            applied: false,
            recovery_required: false,
            recovery_paths: Vec::new(),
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
            recovery_required: false,
            recovery_paths: Vec::new(),
            dry_run,
            removed_worktrees,
            warnings,
        });
    }

    let scratch = MergeScratch::new()?;
    let index = scratch.path.join("index");
    indexed_git(&root, &index, &["read-tree", main_head.trim()]).await?;
    // Populate private stat data and include unrelated working changes without
    // staging anything in the caller's actual index.
    indexed_git(&root, &index, &["add", "-u", "--"]).await?;
    let journal = MergeJournal::capture(&root, &touched_files)?;
    checkpoint_sha = toolset
        .snapshot_workspace(&root, &format!("pre-swarm-merge-{}", Uuid::new_v4()))
        .await?;
    if checkpoint_sha.trim().is_empty() {
        return Err(AthenaError::Config(
            "swarm merge requires a nonempty recovery checkpoint".into(),
        ));
    }
    if git(&root, &["rev-parse", "--verify", "HEAD"]).await? != main_head {
        return Err(AthenaError::Config(
            "destination HEAD changed during merge analysis".into(),
        ));
    }
    let mut guard = MergeGuard {
        root: &root,
        journal: Some(journal),
        faults,
    };
    for (worker_index, worker) in workers.iter().enumerate() {
        let result = async {
            if !worker.tracked_patch.trim().is_empty() {
                let _guards = guard_worker_destinations(&root, worker)?;
                run_patch(
                    &root,
                    &worker.tracked_patch,
                    &["apply", "--check", "--3way", "-"],
                    Some(&index),
                )
                .await?;
                {
                    let journal = guard.journal_mut();
                    for file in &worker.files {
                        if !worker.untracked.iter().any(|f| f.path == file.path) {
                            journal.attempted.insert(file.path.clone());
                        }
                    }
                }
                run_patch(
                    &root,
                    &worker.tracked_patch,
                    &["apply", "--3way", "-"],
                    Some(&index),
                )
                .await?;
            }
            for file in &worker.untracked {
                copy_untracked(&root, file)
                    .await
                    .map_err(|error| AthenaError::Tool {
                        tool: "swarm_merge".into(),
                        message: format!("copy {} failed: {error}", file.path),
                    })?;
                guard.journal_mut().attempted.insert(file.path.clone());
            }
            guard.faults().after_worker(worker_index)?;
            #[cfg(test)]
            guard.park(worker_index).await;
            Ok::<_, AthenaError>(())
        }
        .await;
        if let Err(error) = result {
            let (recovery_paths, rollback_warnings, attempted) = guard.rollback_now();
            warnings.extend(rollback_warnings);
            let recovery_required = !recovery_paths.is_empty();
            if recovery_required {
                warnings.push(format!("recovery required; retain checkpoint {checkpoint_sha} and all worker worktrees"));
            }
            conflicts.push(SwarmMergeConflict {
                file: worker
                    .files
                    .first()
                    .map(|f| f.path.clone())
                    .unwrap_or_default(),
                workers: vec![worker.slug.clone()],
                detail: format!("merge failed: {error}"),
            });
            return Ok(SwarmMergeReport {
                merged_slugs: Vec::new(),
                touched_files: if recovery_required {
                    attempted
                } else {
                    Vec::new()
                },
                conflicts: normalize_conflicts(conflicts),
                checkpoint_sha,
                applied: false,
                recovery_required,
                recovery_paths,
                dry_run,
                removed_worktrees,
                warnings,
            });
        }
    }
    guard.finish();

    if cleanup_on_success {
        for worker in &workers {
            if let Err(error) = verify_preserved(&root, worker).await {
                warnings.push(format!("cleanup refused for {}: {error}", worker.slug));
                continue;
            }
            // Retain committed history even after the managed branch is removed.
            let archive = format!("refs/athena/swarm-merged/{}", Uuid::new_v4());
            if let Err(error) = git(&root, &["update-ref", &archive, &worker.head, ""]).await {
                warnings.push(format!("cleanup refused for {}: {error}", worker.slug));
                continue;
            }
            let path = worker.path.to_string_lossy().into_owned();
            match git(&root, &["worktree", "remove", "--force", &path]).await {
                Ok(_) => removed_worktrees.push(path),
                Err(error) => {
                    warnings.push(format!("worktree remove failed for {path}: {error}"));
                    continue;
                }
            }
            if let Err(error) =
                git(&root, &["update-ref", "-d", &worker.branch, &worker.head]).await
            {
                warnings.push(format!(
                    "branch delete failed for {}: {error}",
                    worker.branch
                ));
            }
        }
    }

    Ok(SwarmMergeReport {
        merged_slugs,
        touched_files,
        conflicts,
        checkpoint_sha,
        applied: true,
        recovery_required: false,
        recovery_paths: Vec::new(),
        dry_run,
        removed_worktrees,
        warnings,
    })
}

impl MergeFaults {
    fn after_worker(&self, _index: usize) -> Result<(), AthenaError> {
        #[cfg(test)]
        if self.fail_after_worker == Some(_index) {
            return Err(AthenaError::Config("injected apply failure".into()));
        }
        Ok(())
    }

    fn rollback_blocked(&self, _path: &str) -> bool {
        #[cfg(test)]
        {
            self.fail_rollback == Some(_path)
        }
        #[cfg(not(test))]
        {
            false
        }
    }
}

struct MergeScratch {
    path: PathBuf,
}
impl MergeScratch {
    fn new() -> Result<Self, AthenaError> {
        let path = std::env::temp_dir().join(format!("athena-merge-{}", Uuid::new_v4()));
        std::fs::create_dir(&path)?;
        Ok(Self { path })
    }
}
impl Drop for MergeScratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct SavedFile {
    bytes: Vec<u8>,
    permissions: std::fs::Permissions,
}
struct MergeJournal {
    before: std::collections::BTreeMap<String, Option<SavedFile>>,
    attempted: std::collections::BTreeSet<String>,
    missing_dirs: std::collections::BTreeSet<PathBuf>,
}
impl MergeJournal {
    fn capture(root: &Path, paths: &[String]) -> Result<Self, AthenaError> {
        let mut journal = Self {
            before: Default::default(),
            attempted: Default::default(),
            missing_dirs: Default::default(),
        };
        for path in paths {
            let _guards = guard_parents(root, path, false)?;
            let absolute = root.join(path);
            let before = match std::fs::symlink_metadata(&absolute) {
                Ok(metadata) => {
                    require_regular_file(&absolute, &metadata)?;
                    Some(read_regular_file(&absolute, None)?)
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            let mut parent = absolute.parent();
            while let Some(directory) = parent.filter(|p| *p != root && p.starts_with(root)) {
                if !directory.try_exists()? {
                    journal.missing_dirs.insert(directory.to_path_buf());
                }
                parent = directory.parent();
            }
            journal.before.insert(path.clone(), before);
        }
        Ok(journal)
    }

    // Restore only paths we attempted to change. A whole-workspace snapshot
    // restore could discard unrelated edits made while the merge was running.
    fn rollback(&self, root: &Path, faults: &MergeFaults) -> (Vec<String>, Vec<String>) {
        let mut failed = Vec::new();
        let mut warnings = Vec::new();
        for path in &self.attempted {
            let result = (|| -> Result<(), AthenaError> {
                if faults.rollback_blocked(path) {
                    return Err(AthenaError::Config("injected rollback failure".into()));
                }
                let before = &self.before[path];
                let _guards = guard_parents(root, path, before.is_some())?;
                let destination = root.join(path);
                match std::fs::symlink_metadata(&destination) {
                    Ok(metadata) => require_regular_file(&destination, &metadata)?,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
                if let Some(before) = before {
                    let temporary = TemporaryFile::write(
                        destination.parent().expect("relative file parent"),
                        &before.bytes,
                    )?;
                    std::fs::set_permissions(&temporary.path, before.permissions.clone())?;
                    std::fs::rename(&temporary.path, &destination)?;
                } else {
                    match std::fs::remove_file(&destination) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                Ok(())
            })();
            if let Err(error) = result {
                failed.push(path.clone());
                warnings.push(format!("rollback failed for {path}: {error}"));
            }
        }
        for directory in self.missing_dirs.iter().rev() {
            // Remove only empty directories which did not exist at capture.
            let _ = std::fs::remove_dir(directory);
        }
        (failed, warnings)
    }
}

/// Owns the journal for the whole apply phase so a dropped merge future
/// (prompt cancellation or event-stream close mid-`git apply`) still restores
/// every attempted path instead of silently keeping partial worker changes.
/// Drop-time rollback cannot produce a structured report, so unrestored paths
/// are surfaced through `tracing` warnings and the retained checkpoint.
struct MergeGuard<'a> {
    root: &'a Path,
    journal: Option<MergeJournal>,
    faults: MergeFaults,
}
impl MergeGuard<'_> {
    fn journal_mut(&mut self) -> &mut MergeJournal {
        self.journal
            .as_mut()
            .expect("merge journal retained until the apply phase finishes")
    }

    fn faults(&self) -> &MergeFaults {
        &self.faults
    }

    /// Explicit failure path: restore now and report exactly which paths
    /// survived. Returns `(recovery_paths, warnings, attempted_paths)`.
    fn rollback_now(&mut self) -> (Vec<String>, Vec<String>, Vec<String>) {
        let journal = self
            .journal
            .take()
            .expect("merge journal retained until the apply phase finishes");
        let attempted: Vec<String> = journal.attempted.iter().cloned().collect();
        let (failed, warnings) = journal.rollback(self.root, &self.faults);
        (failed, warnings, attempted)
    }

    /// Success path: the applied changes are final; disarm drop-time rollback.
    fn finish(&mut self) {
        self.journal = None;
    }

    /// Test-only deterministic cancellation point between worker applications.
    #[cfg(test)]
    async fn park(&mut self, index: usize) {
        let matches = matches!(&self.faults.park_after_worker, Some((at, _)) if *at == index);
        if matches {
            if let Some((_at, sender)) = self.faults.park_after_worker.take() {
                let _ = sender.send(());
                // Park until the caller drops the merge future.
                std::future::pending::<()>().await;
            }
        }
    }
}
impl Drop for MergeGuard<'_> {
    fn drop(&mut self) {
        let Some(journal) = self.journal.take() else {
            return;
        };
        let (failed, warnings) = journal.rollback(self.root, &self.faults);
        for warning in warnings {
            tracing::warn!(target: "swarm_merge", "{}", warning);
        }
        if !failed.is_empty() {
            tracing::warn!(
                target: "swarm_merge",
                ?failed,
                "cancelled swarm merge left attempted paths unrestored; recovery requires the pre-swarm-merge checkpoint"
            );
        }
    }
}

async fn indexed_git(root: &Path, index: &Path, args: &[&str]) -> Result<(), AthenaError> {
    let output = Command::new("git")
        .current_dir(git_path(root))
        .args(args)
        .env("GIT_INDEX_FILE", git_path(index))
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await?;
    if !output.status.success() {
        return Err(AthenaError::Config(
            String::from_utf8_lossy(&output.stderr).into_owned(),
        ));
    }
    Ok(())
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
        if same_path(&candidate.path, &root.to_string_lossy())
            && candidate
                .branch
                .starts_with(&format!("refs/heads/{MANAGED_BRANCH_PREFIX}"))
        {
            return Err(AthenaError::Tool {
                tool: "swarm_merge".into(),
                message: "destination worktree cannot also be a merge source".into(),
            });
        }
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
    base: &str,
    head: &str,
) -> Result<(WorkerChanges, Vec<SwarmMergeConflict>), AthenaError> {
    let name_status = git(
        &worktree.path,
        &["diff", "--no-renames", "--name-status", "-z", base, "--"],
    )
    .await?;
    let tracked_patch = git(
        &worktree.path,
        &[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--binary",
            "--full-index",
            base,
            "--",
        ],
    )
    .await?;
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
    if tracked_patch.lines().any(|line| {
        [
            "new file mode 120000",
            "old mode 120000",
            "new mode 120000",
            "deleted file mode 120000",
            "new file mode 160000",
            "old mode 160000",
            "new mode 160000",
            "deleted file mode 160000",
        ]
        .iter()
        .any(|mode| line.starts_with(mode))
            || (line.starts_with("index ")
                && (line.ends_with(" 120000") || line.ends_with(" 160000")))
    }) {
        rejected.push(SwarmMergeConflict {
            file: String::new(),
            workers: vec![worktree.slug.clone()],
            detail: "symlink and submodule patches require manual integration".into(),
        });
    }
    for file in &files {
        validate_relative(&file.path)?;
    }
    for relative in untracked_raw.split('\0').filter(|s| !s.is_empty()) {
        let _guards = guard_parents(&worktree.path, relative, false)?;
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
        if is_link(&entry) || !entry.is_file() {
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
        let bytes = match read_regular_file(&absolute, Some(MAX_UNTRACKED_BYTES)) {
            Ok(file) => file.bytes,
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
            head: head.to_owned(),
            base: base.to_owned(),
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

/// Cleanup requires both an unchanged source and proof of installed contents.
async fn verify_preserved(root: &Path, worker: &WorkerChanges) -> Result<(), AthenaError> {
    let head = git(&worker.path, &["rev-parse", "--verify", "HEAD"]).await?;
    let branch = git(&worker.path, &["symbolic-ref", "HEAD"]).await?;
    let worktree = ManagedWorktree {
        path: worker.path.clone(),
        branch: worker.branch.clone(),
        slug: worker.slug.clone(),
    };
    let (current, rejected) = analyze_worktree(&worktree, &worker.base, head.trim()).await?;
    let ignored = git(
        &worker.path,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "-z",
        ],
    )
    .await?;
    let staged = git(
        &worker.path,
        &["diff", "--cached", "--name-only", "-z", "HEAD", "--"],
    )
    .await?;
    let unstaged = git(&worker.path, &["diff", "--name-only", "-z", "--"]).await?;
    if head.trim() != worker.head
        || branch.trim() != worker.branch
        || !rejected.is_empty()
        || current.tracked_patch != worker.tracked_patch
        || current.untracked.len() != worker.untracked.len()
        || current
            .untracked
            .iter()
            .zip(&worker.untracked)
            .any(|(a, b)| a.path != b.path || a.bytes != b.bytes)
        || !ignored.is_empty()
        || staged.split('\0').filter(|p| !p.is_empty()).any(|p| {
            unstaged.split('\0').any(|q| p == q)
                || worker.untracked.iter().any(|file| file.path == p)
        })
    {
        return Err(AthenaError::Config("worker changed or contains ignored/intermediate staged contents; preservation is unproven".into()));
    }
    if !worker.tracked_patch.is_empty() {
        run_patch(
            root,
            &worker.tracked_patch,
            &["apply", "--check", "--reverse", "-"],
            None,
        )
        .await?;
    }
    for file in &worker.untracked {
        if tokio::fs::read(root.join(&file.path)).await? != file.bytes {
            return Err(AthenaError::Config(format!(
                "installed contents differ: {}",
                file.path
            )));
        }
    }
    Ok(())
}

async fn run_patch(
    root: &Path,
    patch: &str,
    args: &[&str],
    index: Option<&Path>,
) -> Result<(), AthenaError> {
    let mut command = Command::new("git");
    command
        .current_dir(git_path(root))
        .args(args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .env("GIT_TERMINAL_PROMPT", "0")
        .kill_on_drop(true);
    if let Some(index) = index {
        command.env("GIT_INDEX_FILE", git_path(index));
    }
    let mut child = command.spawn()?;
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
    Ok(())
}

fn read_regular_file(path: &Path, limit: Option<usize>) -> Result<SavedFile, AthenaError> {
    use std::io::Read;
    let entry = std::fs::symlink_metadata(path)?;
    require_regular_file(path, &entry)?;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(0x00200000).share_mode(1);
    }
    let mut file = options.open(path)?;
    let metadata = file.metadata()?;
    require_regular_file(path, &metadata)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if entry.dev() != metadata.dev() || entry.ino() != metadata.ino() {
            return Err(AthenaError::Config(
                "merge source changed during open".into(),
            ));
        }
    }
    let mut bytes = Vec::new();
    if let Some(limit) = limit {
        if metadata.len() > limit as u64 {
            return Err(AthenaError::Config(
                "untracked file exceeds copy limit".into(),
            ));
        }
        file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > limit {
            return Err(AthenaError::Config(
                "untracked file grew beyond copy limit".into(),
            ));
        }
    } else {
        file.read_to_end(&mut bytes)?;
    }
    Ok(SavedFile {
        bytes,
        permissions: metadata.permissions(),
    })
}

fn require_regular_file(path: &Path, metadata: &std::fs::Metadata) -> Result<(), AthenaError> {
    if !metadata.is_file() || is_link(metadata) {
        return Err(AthenaError::Config(format!(
            "refusing non-regular merge path: {}",
            path.display()
        )));
    }
    Ok(())
}

fn is_link(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // Junctions and other reparse points are not necessarily symlinks.
        metadata.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    {
        metadata.is_symlink()
    }
}

/// On Windows keep each directory open without FILE_SHARE_DELETE so a junction
/// or rename cannot replace an ancestor between validation and installation.
fn guard_parents(
    root: &Path,
    relative: &str,
    create: bool,
) -> Result<Vec<std::fs::File>, AthenaError> {
    validate_relative(relative)?;
    let mut guards = Vec::new();
    let mut current = root.to_path_buf();
    let parent = Path::new(relative)
        .parent()
        .expect("relative path has parent");
    for component in std::iter::once(None).chain(parent.components().map(Some)) {
        if let Some(component) = component {
            current.push(component);
        }
        let metadata = match std::fs::symlink_metadata(&current) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !create {
                    break;
                }
                match std::fs::create_dir(&current) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(error.into()),
                }
                std::fs::symlink_metadata(&current)?
            }
            Err(error) => return Err(error.into()),
        };
        if !metadata.is_dir() || is_link(&metadata) {
            return Err(AthenaError::Config(format!(
                "unsafe merge ancestor: {}",
                current.display()
            )));
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            let handle = std::fs::OpenOptions::new()
                .read(true)
                .share_mode(3)
                .custom_flags(0x02000000 | 0x00200000)
                .open(&current)?;
            let opened = handle.metadata()?;
            if !opened.is_dir() || is_link(&opened) {
                return Err(AthenaError::Config(format!(
                    "merge ancestor changed: {}",
                    current.display()
                )));
            }
            guards.push(handle);
        }
        #[cfg(not(windows))]
        let _ = &mut guards;
    }
    Ok(guards)
}

fn guard_worker_destinations(
    root: &Path,
    worker: &WorkerChanges,
) -> Result<Vec<std::fs::File>, AthenaError> {
    let mut guards = Vec::new();
    for file in &worker.files {
        guards.extend(guard_parents(root, &file.path, true)?);
        if let Ok(metadata) = std::fs::symlink_metadata(root.join(&file.path)) {
            require_regular_file(&root.join(&file.path), &metadata)?;
        }
    }
    Ok(guards)
}

struct TemporaryFile {
    path: PathBuf,
}
impl TemporaryFile {
    fn write(parent: &Path, bytes: &[u8]) -> Result<Self, AthenaError> {
        use std::io::Write;
        let path = parent.join(format!(".athena-merge-{}", Uuid::new_v4()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let temporary = Self { path };
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(temporary)
    }
}
impl Drop for TemporaryFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Install fully written bytes atomically without replacing an existing entry,
/// including a dangling destination symlink. No check-then-truncate window.
async fn copy_untracked(root: &Path, file: &UntrackedFile) -> Result<(), AthenaError> {
    if file.bytes.len() > MAX_UNTRACKED_BYTES {
        return Err(AthenaError::Config(
            "untracked copy exceeds byte limit".into(),
        ));
    }
    let _guards = guard_parents(root, &file.path, true)?;
    let destination = root.join(&file.path);
    let temporary = TemporaryFile::write(
        destination.parent().expect("relative file parent"),
        &file.bytes,
    )?;
    std::fs::hard_link(&temporary.path, &destination)?;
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
        let name = component.as_os_str().to_string_lossy();
        let reserved = name.eq_ignore_ascii_case(".git")
            || name.eq_ignore_ascii_case(".harness")
            || name.contains([':', '\\', '\0'])
            || name.ends_with([' ', '.']);
        if !matches!(component, Component::Normal(_)) || reserved {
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
            description: "Detect conflicts across managed .athena-swarm worktrees and merge them with rollback and explicit recovery reporting. Run with dry_run=true first to preview conflicts.".into(),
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
        if report.applied || report.recovery_required {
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
            is_error: report.recovery_required || !report.conflicts.is_empty(),
            metadata: Default::default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct SnapshotToolset;
    #[async_trait::async_trait]
    impl ToolsetProvider for SnapshotToolset {
        fn tools_for_strategy(&self, _: athena_contract::EditStrategy) -> Vec<Arc<dyn Tool>> {
            Vec::new()
        }
        async fn snapshot_workspace(&self, _: &Path, _: &str) -> Result<String, AthenaError> {
            Ok("retained-checkpoint".into())
        }
        async fn restore_snapshot(&self, _: &Path, _: &str) -> Result<(), AthenaError> {
            panic!("merge rollback must not restore unrelated workspace files")
        }
        async fn generate_repo_map(&self, _: &Path) -> Result<String, AthenaError> {
            Ok(String::new())
        }
    }

    async fn merge_fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("repo");
        std::fs::create_dir(&root).unwrap();
        git(&root, &["init"]).await.unwrap();
        git(&root, &["config", "core.autocrlf", "false"])
            .await
            .unwrap();
        std::fs::write(root.join("tracked.txt"), "before\n").unwrap();
        std::fs::write(root.join("unrelated.txt"), "original\n").unwrap();
        git(&root, &["add", "."]).await.unwrap();
        git(
            &root,
            &[
                "-c",
                "user.name=Athena test",
                "-c",
                "user.email=athena@example.invalid",
                "commit",
                "-m",
                "base",
            ],
        )
        .await
        .unwrap();
        let worker = directory.path().join("worker");
        git(
            &root,
            &[
                "worktree",
                "add",
                "-b",
                "athena-swarm/worker",
                &worker.to_string_lossy(),
            ],
        )
        .await
        .unwrap();
        std::fs::write(worker.join("tracked.txt"), "worker change\n").unwrap();
        std::fs::create_dir(worker.join("nested")).unwrap();
        std::fs::write(worker.join("nested/new.txt"), "worker file").unwrap();
        // Preserve both the staged version and a different working version.
        std::fs::write(root.join("unrelated.txt"), "staged\n").unwrap();
        git(&root, &["add", "unrelated.txt"]).await.unwrap();
        std::fs::write(root.join("unrelated.txt"), "unstaged\n").unwrap();
        (directory, root, worker)
    }

    #[tokio::test]
    async fn swarm_merge_injected_failure_restores_files_and_exact_main_index() {
        let (_directory, root, worker) = merge_fixture().await;
        let index = std::fs::read(root.join(".git/index")).unwrap();
        let report = merge_inner(
            &SnapshotToolset,
            &root,
            &[worker.to_string_lossy().into_owned()],
            false,
            true,
            MergeFaults {
                fail_after_worker: Some(0),
                fail_rollback: None,
                park_after_worker: None,
            },
        )
        .await
        .unwrap();
    assert!(!report.applied, "{report:?}");
    assert!(!report.recovery_required, "{report:?}");
    assert!(report
        .conflicts
        .iter()
        .any(|conflict| conflict.detail.contains("injected apply failure")));
        assert!(report.recovery_paths.is_empty());
        assert!(report.touched_files.is_empty());
        assert!(report.removed_worktrees.is_empty());
        assert_eq!(report.checkpoint_sha, "retained-checkpoint");
        assert_eq!(
            std::fs::read_to_string(root.join("tracked.txt")).unwrap(),
            "before\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("unrelated.txt")).unwrap(),
            "unstaged\n"
        );
        assert!(!root.join("nested").exists());
        assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index);
        assert!(worker.exists());
    }

    #[tokio::test]
    async fn swarm_merge_injected_rollback_failure_reports_checkpoint_and_partial_paths() {
        let (_directory, root, worker) = merge_fixture().await;
        let index = std::fs::read(root.join(".git/index")).unwrap();
        let report = merge_inner(
            &SnapshotToolset,
            &root,
            &[worker.to_string_lossy().into_owned()],
            false,
            true,
            MergeFaults {
                fail_after_worker: Some(0),
                fail_rollback: Some("tracked.txt"),
                park_after_worker: None,
            },
        )
        .await
        .unwrap();
        assert!(!report.applied);
        assert!(report.recovery_required, "{report:?}");
        assert_eq!(report.recovery_paths, vec!["tracked.txt"]);
        assert_eq!(report.touched_files, vec!["nested/new.txt", "tracked.txt"]);
        assert_eq!(report.checkpoint_sha, "retained-checkpoint");
        assert!(report
            .warnings
            .iter()
            .any(|warning| warning.contains("recovery required")));
        assert!(report.removed_worktrees.is_empty());
        assert_eq!(
            std::fs::read_to_string(root.join("tracked.txt")).unwrap(),
            "worker change\n"
        );
        assert!(
            !root.join("nested/new.txt").exists(),
            "other paths must still roll back"
        );
        assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index);
        assert!(worker.exists());
        let serialized = serde_json::to_value(&report).unwrap();
        assert_eq!(serialized["recovery_required"], true);
    }

    #[tokio::test]
    async fn swarm_merge_cancelled_mid_apply_rolls_back_attempted_paths() {
        use std::task::Poll;
        let (_directory, root, worker) = merge_fixture().await;
        let index = std::fs::read(root.join(".git/index")).unwrap();
        let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
        let worktrees = [worker.to_string_lossy().into_owned()];
        let mut fused = Box::pin(merge_inner(
            &SnapshotToolset,
            &root,
            &worktrees,
            false,
            true,
            MergeFaults {
                fail_after_worker: None,
                fail_rollback: None,
                park_after_worker: Some((0, parked_tx)),
            },
        ));
        tokio::pin!(parked_rx);
        // Drive the merge until worker 0 is fully applied and the loop parks —
        // the exact state a prompt cancel interrupts mid-apply.
        for _ in 0..30_000 {
            if let Poll::Ready(result) = futures::poll!(fused.as_mut()) {
                panic!("merge finished instead of parking: {result:?}");
            }
            if let Poll::Ready(Ok(())) = futures::poll!(parked_rx.as_mut()) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(
            std::fs::read_to_string(root.join("tracked.txt")).unwrap(),
            "worker change\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("nested/new.txt")).unwrap(),
            "worker file"
        );
        // Dropping the in-flight merge future must restore every attempted
        // path instead of silently keeping partial worker changes.
        drop(fused);
        assert_eq!(
            std::fs::read_to_string(root.join("tracked.txt")).unwrap(),
            "before\n"
        );
        assert!(
            !root.join("nested").exists(),
            "directories created by the merge must be removed again"
        );
        assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index);
        assert_eq!(
            std::fs::read_to_string(root.join("unrelated.txt")).unwrap(),
            "unstaged\n"
        );
        assert!(worker.exists());
    }

    #[tokio::test]
    async fn swarm_merge_copy_collision_rolls_back_tracked_changes_without_clobbering_main() {
        let (_directory, root, worker) = merge_fixture().await;
        std::fs::create_dir(root.join("nested")).unwrap();
        std::fs::write(root.join("nested/new.txt"), "main file").unwrap();
        let index = std::fs::read(root.join(".git/index")).unwrap();
        let report = merge(
            &SnapshotToolset,
            &root,
            &[worker.to_string_lossy().into_owned()],
            false,
            true,
        )
        .await
        .unwrap();
        assert!(!report.applied, "{report:?}");
        assert!(!report.recovery_required, "{report:?}");
        assert!(report
            .conflicts
            .iter()
            .any(|conflict| conflict.detail.contains("copy nested/new.txt failed")));
        assert!(report.removed_worktrees.is_empty());
        assert_eq!(
            std::fs::read_to_string(root.join("tracked.txt")).unwrap(),
            "before\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("nested/new.txt")).unwrap(),
            "main file"
        );
        assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index);
        assert!(worker.exists());
    }

    #[tokio::test]
    async fn swarm_merge_cleanup_requires_original_worker_branch() {
        let (_directory, root, worker) = merge_fixture().await;
        let head = git(&worker, &["rev-parse", "HEAD"]).await.unwrap();
        let worktree = ManagedWorktree {
            path: worker.clone(),
            branch: "refs/heads/athena-swarm/worker".into(),
            slug: "worker".into(),
        };
        let (changes, _) = analyze_worktree(&worktree, head.trim(), head.trim())
            .await
            .unwrap();
        git(&worker, &["switch", "-c", "different-owner"])
            .await
            .unwrap();
        let error = verify_preserved(&root, &changes).await.unwrap_err();
        assert!(error.to_string().contains("preservation is unproven"));
        assert!(worker.exists());
    }

    #[tokio::test]
    async fn swarm_merge_success_leaves_dirty_main_index_byte_identical() {
        let (_directory, root, worker) = merge_fixture().await;
        let index = std::fs::read(root.join(".git/index")).unwrap();
        let report = merge(
            &SnapshotToolset,
            &root,
            &[worker.to_string_lossy().into_owned()],
            false,
            false,
        )
        .await
        .unwrap();
        assert!(report.applied, "{report:?}");
        assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index);
        assert_eq!(
            std::fs::read_to_string(root.join("unrelated.txt")).unwrap(),
            "unstaged\n"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn swarm_merge_concurrent_file_installs_never_clobber() {
        let directory = tempfile::tempdir().unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let mut tasks = Vec::new();
        for bytes in [b"first".to_vec(), b"second".to_vec()] {
            let barrier = barrier.clone();
            let root = directory.path().to_path_buf();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                copy_untracked(
                    &root,
                    &UntrackedFile {
                        path: "shared.txt".into(),
                        bytes,
                    },
                )
                .await
            }));
        }
        barrier.wait().await;
        let first = tasks.remove(0).await.unwrap();
        let second = tasks.remove(0).await.unwrap();
        assert_ne!(first.is_ok(), second.is_ok());
        let bytes = std::fs::read(directory.path().join("shared.txt")).unwrap();
        assert!(bytes == b"first" || bytes == b"second");
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn swarm_merge_copy_rejects_destination_links_and_junctions() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("repo");
        let outside = directory.path().join("outside");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let link = root.join("linked");
        #[cfg(windows)]
        {
            let output = std::process::Command::new("cmd")
                .args(["/C", "mklink", "/J"])
                .arg(&link)
                .arg(&outside)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        let result = copy_untracked(
            &root,
            &UntrackedFile {
                path: "linked/escape.txt".into(),
                bytes: b"blocked".to_vec(),
            },
        )
        .await;
        assert!(result.is_err());
        assert!(!outside.join("escape.txt").exists());
        #[cfg(windows)]
        std::fs::remove_dir(&link).unwrap();
        #[cfg(unix)]
        std::fs::remove_file(&link).unwrap();
    }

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
        let worker =
            |slug: &str, path: &str, status: char, ranges: Vec<(u64, u64)>| WorkerChanges {
                slug: slug.into(),
                path: PathBuf::from(slug),
                branch: format!("refs/heads/athena-swarm/{slug}"),
                head: String::new(),
                base: String::new(),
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
