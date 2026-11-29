//! Isolated per-`(task, trial)` filesystem sandboxes with a clean git baseline.
//!
//! Every trial runs inside a fresh [`tempfile::TempDir`] so trials are
//! hermetic: an edit made by Trial 1 can never leak into Trial 2's sandbox.
//! Seed files are materialized only after their relative paths pass strict
//! validation (`..` traversal, absolute paths, colons and symlink escapes are
//! all rejected), and a best-effort local `git` baseline is initialized so
//! worktree/diff tooling works inside the trial.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use athena_contract::AthenaError;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use walkdir::WalkDir;

use crate::shell::run_shell_bounded;

/// Wall-clock bound for each git baseline step (`init`, `config`, `add`,
/// `commit`). The whole baseline is best-effort and must never dominate a
/// trial.
pub const GIT_STEP_TIMEOUT: Duration = Duration::from_secs(15);

const SANDBOX_TOOL: &str = "eval-sandbox";

/// A fresh, hermetic sandbox directory for exactly one `(task, trial_idx)` run.
///
/// The underlying [`TempDir`] is deleted when this value is dropped, so every
/// trial cleans up after itself even on failure.
pub struct TrialSandbox {
    root: PathBuf,
    /// Canonicalized, verbatim-prefix-stripped root used for containment checks.
    root_canonical: PathBuf,
    _guard: TempDir,
    git_baseline: AtomicBool,
}

/// Reject any seed/assertion relative path that is absolute, contains a `..`
/// component, or contains a colon (Windows drive letters and NTFS alternate
/// data streams). Empty and dot-only paths are rejected as well.
pub fn validate_rel_path(rel: &str) -> Result<(), AthenaError> {
    let deny = |why: String| {
        Err(AthenaError::Tool {
            tool: SANDBOX_TOOL.to_string(),
            message: format!("invalid sandbox-relative path `{rel}`: {why}"),
        })
    };
    if rel.is_empty() {
        return deny("path is empty".to_string());
    }
    if Path::new(rel).has_root() {
        // Covers absolute paths (`C:\...`, `\\server\share`) AND rooted
        // relative-drive paths (`/abs`, `\abs`) which `is_absolute` misses
        // on Windows.
        return deny("absolute/rooted paths are not allowed".to_string());
    }
    let mut any_component = false;
    for component in rel.split(['/', '\\']) {
        match component {
            "" | "." => continue,
            ".." => return deny("`..` traversal is not allowed".to_string()),
            c if c.contains(':') => {
                return deny("colons (drive letters / ADS) are not allowed".to_string())
            }
            _ => any_component = true,
        }
    }
    if !any_component {
        return deny("path resolves to nothing".to_string());
    }
    Ok(())
}

/// Normalize a canonicalized Windows path: strip `\\?\`, `\\?\UNC\` and
/// `\\.\` verbatim/device prefixes so that `Path::starts_with` containment
/// comparisons behave predictably. No-op on Unix.
pub fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    let s = path.as_os_str().to_string_lossy();
    let stripped = if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{rest}")
    } else if let Some(rest) = s.strip_prefix(r"\\?\") {
        rest.to_string()
    } else if let Some(rest) = s.strip_prefix(r"\\.\") {
        rest.to_string()
    } else {
        s.into_owned()
    };
    PathBuf::from(stripped)
}

/// Stable SHA-256 digest over the seed manifest (`key\0content` pairs sorted
/// by key) — useful for correlating trial reports with exact inputs.
pub fn seed_manifest_digest(seeds: &BTreeMap<String, String>) -> String {
    let mut hasher = Sha256::new();
    for (key, content) in seeds {
        hasher.update(key.as_bytes());
        hasher.update([0u8]);
        hasher.update(content.as_bytes());
    }
    hex::encode(hasher.finalize())
}

impl TrialSandbox {
    /// Create a fresh trial sandbox directory under the system temp dir.
    pub async fn create() -> Result<Self, AthenaError> {
        // tempfile is a blocking call; keep the async surface honest.
        let guard = tokio::task::spawn_blocking(|| {
            TempDir::with_prefix("athena-eval-trial-")
        })
        .await
        .map_err(|e| AthenaError::Tool {
            tool: SANDBOX_TOOL.to_string(),
            message: format!("sandbox tempdir task failed: {e}"),
        })?
        .map_err(|e| AthenaError::Tool {
            tool: SANDBOX_TOOL.to_string(),
            message: format!("failed to create trial sandbox tempdir: {e}"),
        })?;

        let root = guard.path().to_path_buf();
        let root_canonical = strip_verbatim_prefix(&root.canonicalize().map_err(|e| {
            AthenaError::Tool {
                tool: SANDBOX_TOOL.to_string(),
                message: format!("failed to canonicalize sandbox root: {e}"),
            }
        })?);

        Ok(Self {
            root,
            root_canonical,
            _guard: guard,
            git_baseline: AtomicBool::new(false),
        })
    }

    /// The sandbox root path (session cwd for the trial).
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Whether a local git baseline was successfully initialized.
    pub fn git_baseline_ready(&self) -> bool {
        self.git_baseline.load(Ordering::Relaxed)
    }

    /// Materialize validated seed files into the sandbox (creating parent
    /// directories). All relative paths are strictly validated first; nothing
    /// is written if any path fails validation.
    pub async fn materialize_seeds(
        &self,
        seeds: &BTreeMap<String, String>,
    ) -> Result<(), AthenaError> {
        for rel in seeds.keys() {
            validate_rel_path(rel)?;
        }
        // BTreeMap iteration is key-sorted => deterministic write order.
        for (rel, content) in seeds {
            let target = self.root.join(rel);
            if let Some(parent) = target.parent() {
                tokio::fs::create_dir_all(parent).await.map_err(|e| {
                    AthenaError::Tool {
                        tool: SANDBOX_TOOL.to_string(),
                        message: format!("failed to create seed parent dir for `{rel}`: {e}"),
                    }
                })?;
            }
            tokio::fs::write(&target, content.as_bytes()).await.map_err(|e| {
                AthenaError::Tool {
                    tool: SANDBOX_TOOL.to_string(),
                    message: format!("failed to materialize seed `{rel}`: {e}"),
                }
            })?;
        }
        Ok(())
    }

    /// Best-effort local git baseline (`init -q`, local user config, initial
    /// commit) so worktree/diff tools work inside the trial sandbox.
    ///
    /// Returns `Ok(false)` (never errors) when git is unavailable or any step
    /// fails — trials still proceed; only git-based tooling inside the sandbox
    /// is disabled. All git activity happens strictly inside the sandbox
    /// `TempDir`.
    pub async fn init_git_baseline(&self) -> Result<bool, AthenaError> {
        let steps = [
            "git init -q .",
            "git config user.email athena-eval@localhost",
            "git config user.name athena-eval",
            "git add -A",
            "git commit -q -m athena-eval-baseline",
        ];
        let mut ok = true;
        for step in steps {
            match run_shell_bounded(step, &self.root, GIT_STEP_TIMEOUT).await {
                Ok(outcome) if !outcome.timed_out && outcome.exit_code == Some(0) => {}
                Ok(outcome) => {
                    tracing::debug!(step, ?outcome, "git baseline step failed");
                    ok = false;
                    break;
                }
                // git not installed (or spawn otherwise impossible): degrade
                // gracefully, the trial continues without git tooling.
                Err(_) => {
                    ok = false;
                    break;
                }
            }
        }
        self.git_baseline.store(ok, Ordering::Relaxed);
        Ok(ok)
    }

    /// Resolve a strictly-validated sandbox-relative path to an absolute path
    /// confined to the sandbox. If the target exists, its canonicalized form
    /// must stay inside the canonical root — this rejects symlink escapes
    /// planted inside the sandbox.
    pub fn resolve_confined(&self, rel: &str) -> Result<PathBuf, AthenaError> {
        validate_rel_path(rel)?;
        let joined = self.root.join(rel);
        if joined.symlink_metadata().is_ok() {
            let canonical = strip_verbatim_prefix(&joined.canonicalize().map_err(|e| {
                AthenaError::Tool {
                    tool: SANDBOX_TOOL.to_string(),
                    message: format!("failed to canonicalize `{rel}`: {e}"),
                }
            })?);
            if !canonical.starts_with(&self.root_canonical) {
                return Err(AthenaError::Tool {
                    tool: SANDBOX_TOOL.to_string(),
                    message: format!("path `{rel}` escapes the trial sandbox"),
                });
            }
        }
        Ok(joined)
    }

    /// Sorted list of files present in the sandbox (relative, forward-slash
    /// form, `.git` excluded) — used for failure diagnostics.
    pub async fn snapshot_manifest(&self) -> Vec<String> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            let mut entries: Vec<String> = WalkDir::new(&root)
                .into_iter()
                .filter_entry(|e| e.file_name() != ".git")
                .filter_map(|e| e.ok())
                .filter(|e| e.file_type().is_file())
                .filter_map(|e| {
                    e.path()
                        .strip_prefix(&root)
                        .ok()
                        .map(|rel| rel.to_string_lossy().replace('\\', "/"))
                })
                .filter(|rel| !rel.is_empty())
                .collect();
            entries.sort();
            entries
        })
        .await
        .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err_message(err: &AthenaError) -> String {
        err.to_string()
    }

    #[test]
    fn traversal_is_rejected() {
        for bad in [
            "../escape.txt",
            "a/../../b",
            "..",
            "a/..",
            "sub/../x.txt",
            r"..\escape.txt",
            r"src\..\..\win.txt",
        ] {
            assert!(
                validate_rel_path(bad).is_err(),
                "expected rejection for {bad}"
            );
        }
    }

    #[test]
    fn absolute_paths_are_rejected() {
        for bad in [
            "/abs/path.txt",
            r"\abs\path.txt",
            "C:\\Users\\x.txt",
            "C:/Users/x.txt",
            r"\\server\share\x.txt",
        ] {
            assert!(
                validate_rel_path(bad).is_err(),
                "expected rejection for {bad}"
            );
        }
    }

    #[test]
    fn colons_are_rejected() {
        for bad in ["foo:bar.txt", "a/b:c", "file.txt:ads", "C:x"] {
            assert!(validate_rel_path(bad).is_err(), "expected rejection for {bad}");
        }
    }

    #[test]
    fn empty_and_dot_only_paths_are_rejected() {
        for bad in ["", ".", "./", "././."] {
            assert!(validate_rel_path(bad).is_err(), "expected rejection for {bad}");
        }
    }

    #[test]
    fn healthy_relative_paths_are_accepted() {
        for good in [
            "ok.txt",
            "src/lib.rs",
            "nested/dir/file.txt",
            "./local.txt",
            "a/./b.txt",
            "deep/a/b/c/d/e.txt",
            "file_name-with.dots_and-dashes.txt",
        ] {
            assert!(validate_rel_path(good).is_ok(), "expected acceptance for {good}");
        }
    }

    #[test]
    fn traversal_error_messages_name_the_path() {
        let err = validate_rel_path("../secret").expect_err("must reject");
        let message = err_message(&err);
        assert!(message.contains("../secret"), "message was: {message}");
    }

    #[tokio::test]
    async fn sandbox_creates_and_cleans_up() {
        let root_to_watch;
        {
            let sandbox = TrialSandbox::create().await.expect("sandbox");
            root_to_watch = sandbox.root().to_path_buf();
            assert!(root_to_watch.exists());
            assert!(root_to_watch.starts_with(std::env::temp_dir()));
        }
        // TempDir guard dropped => directory removed.
        assert!(!root_to_watch.exists(), "sandbox must be deleted on drop");
    }

    #[tokio::test]
    async fn seeds_materialize_with_parent_dirs() {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        let mut seeds = BTreeMap::new();
        seeds.insert("README.md".to_string(), "# hello".to_string());
        seeds.insert(
            "src/deep/nested/lib.rs".to_string(),
            "pub fn alive() -> bool { true }".to_string(),
        );
        sandbox.materialize_seeds(&seeds).await.expect("materialize");

        let readme = tokio::fs::read_to_string(sandbox.root().join("README.md"))
            .await
            .expect("readme");
        assert_eq!(readme, "# hello");
        let nested = tokio::fs::read_to_string(sandbox.root().join("src/deep/nested/lib.rs"))
            .await
            .expect("nested");
        assert_eq!(nested, "pub fn alive() -> bool { true }");
        assert_eq!(
            sandbox.snapshot_manifest().await,
            vec!["README.md".to_string(), "src/deep/nested/lib.rs".to_string()]
        );
    }

    #[tokio::test]
    async fn bad_seed_aborts_before_any_write() {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        let mut seeds = BTreeMap::new();
        seeds.insert("good.txt".to_string(), "fine".to_string());
        seeds.insert("../escape.txt".to_string(), "evil".to_string());
        let err = sandbox
            .materialize_seeds(&seeds)
            .await
            .expect_err("traversal seed must abort materialization");
        assert!(err_message(&err).contains("../escape.txt"));
        assert!(
            !sandbox.root().join("good.txt").exists(),
            "no seed may be written when validation fails"
        );
        // And nothing escaped outside the sandbox either.
        let escaped = std::env::temp_dir().join("escape.txt");
        assert!(!escaped.exists());
    }

    #[tokio::test]
    async fn resolve_confined_rejects_traversal_but_allows_normal_paths() {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        assert!(sandbox.resolve_confined("../outside.txt").is_err());
        assert!(sandbox.resolve_confined(r"C:\Windows\system32").is_err());
        assert!(sandbox.resolve_confined("").is_err());
        sandbox
            .materialize_seeds(&BTreeMap::from([(
                "data/file.txt".to_string(),
                "abc".to_string(),
            )]))
            .await
            .expect("seed");
        let resolved = sandbox
            .resolve_confined("data/file.txt")
            .expect("normal path must resolve");
        assert_eq!(resolved, sandbox.root().join("data/file.txt"));
        // Missing (but safe) paths still resolve; existence is the grader's call.
        assert!(sandbox.resolve_confined("missing/yet.txt").is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlink_escape_is_rejected() {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        std::os::unix::fs::symlink("/etc", sandbox.root().join("etc_link"))
            .expect("create symlink");
        assert!(
            sandbox.resolve_confined("etc_link/passwd").is_err(),
            "symlink escape must be rejected"
        );
    }

    #[tokio::test]
    async fn sandboxes_are_isolated_from_each_other() {
        let a = TrialSandbox::create().await.expect("sandbox a");
        let b = TrialSandbox::create().await.expect("sandbox b");
        assert_ne!(a.root(), b.root());
        tokio::fs::write(a.root().join("only_in_a.txt"), "A")
            .await
            .expect("write in a");
        assert!(a.root().join("only_in_a.txt").exists());
        assert!(
            !b.root().join("only_in_a.txt").exists(),
            "Trial A file must never leak into Trial B"
        );
        assert_eq!(b.snapshot_manifest().await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn git_baseline_is_best_effort() {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        sandbox
            .materialize_seeds(&BTreeMap::from([(
                "hello.txt".to_string(),
                "world".to_string(),
            )]))
            .await
            .expect("seed");
        let result = sandbox.init_git_baseline().await.expect("never errors");
        if result {
            assert!(sandbox.git_baseline_ready());
            assert!(sandbox.root().join(".git").exists(), "git init must create .git");
        }
        // Either way the snapshot must skip `.git`.
        assert_eq!(sandbox.snapshot_manifest().await, vec!["hello.txt".to_string()]);
    }

    #[test]
    fn verbatim_prefixes_are_stripped() {
        if cfg!(windows) {
            assert_eq!(
                strip_verbatim_prefix(Path::new(r"\\?\C:\Users\x")),
                PathBuf::from(r"C:\Users\x")
            );
            assert_eq!(
                strip_verbatim_prefix(Path::new(r"\\?\UNC\server\share")),
                PathBuf::from(r"\\server\share")
            );
        } else {
            assert_eq!(
                strip_verbatim_prefix(Path::new("/tmp/x")),
                PathBuf::from("/tmp/x")
            );
        }
    }

    #[test]
    fn seed_digest_is_key_order_stable_and_content_sensitive() {
        let mut a = BTreeMap::new();
        a.insert("b.txt".to_string(), "2".to_string());
        a.insert("a.txt".to_string(), "1".to_string());
        let mut b = BTreeMap::new();
        b.insert("a.txt".to_string(), "1".to_string());
        b.insert("b.txt".to_string(), "2".to_string());
        assert_eq!(seed_manifest_digest(&a), seed_manifest_digest(&b));
        b.insert("a.txt".to_string(), "changed".to_string());
        assert_ne!(seed_manifest_digest(&a), seed_manifest_digest(&b));
        assert_eq!(seed_manifest_digest(&a).len(), 64);
    }
}
