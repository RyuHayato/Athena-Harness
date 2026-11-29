use athena_contract::AthenaError;
use std::{
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use tokio::sync::Mutex;
#[derive(Default)]
pub struct ShadowGit {
    lock: Mutex<()>,
}
impl ShadowGit {
    pub async fn snapshot_workspace(&self, cwd: &Path, label: &str) -> Result<String, AthenaError> {
        let _g = self.lock.lock().await;
        let cwd = cwd.to_path_buf();
        let label = label.to_owned();
        tokio::task::spawn_blocking(move || snapshot(&cwd, &label))
            .await
            .map_err(|error| AthenaError::Tool {
                tool: "shadow_git".into(),
                message: format!("snapshot worker failed: {error}"),
            })?
    }
    pub async fn restore_snapshot(&self, cwd: &Path, sha: &str) -> Result<(), AthenaError> {
        let _g = self.lock.lock().await;
        let cwd = cwd.to_path_buf();
        let sha = sha.to_owned();
        tokio::task::spawn_blocking(move || restore(&cwd, &sha))
            .await
            .map_err(|error| AthenaError::Tool {
                tool: "shadow_git".into(),
                message: format!("restore worker failed: {error}"),
            })?
    }
}
fn strip_verbatim(path: &Path) -> PathBuf {
    crate::paths::strip_verbatim(path)
}
fn repo(cwd: &Path) -> PathBuf {
    strip_verbatim(cwd).join(".harness").join("shadow-git")
}
fn git(cwd: &Path, args: &[&str]) -> Result<String, AthenaError> {
    let clean_cwd = strip_verbatim(cwd);
    let dir = repo(&clean_cwd);
    let output = Command::new("git")
        .stdin(Stdio::null())
        .arg(format!("--git-dir={}", dir.display()))
        .arg(format!("--work-tree={}", clean_cwd.display()))
        .args(args)
        .env("GIT_AUTHOR_NAME", "Athena Harness")
        .env("GIT_AUTHOR_EMAIL", "athena@localhost")
        .env("GIT_COMMITTER_NAME", "Athena Harness")
        .env("GIT_COMMITTER_EMAIL", "athena@localhost")
        .output()?;
    if !output.status.success() {
        return Err(AthenaError::Tool {
            tool: "shadow_git".into(),
            message: String::from_utf8_lossy(&output.stderr).into_owned(),
        });
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().into())
}
fn initialize(cwd: &Path) -> Result<(), AthenaError> {
    let d = repo(cwd);
    std::fs::create_dir_all(&d)?;
    let lock = d.join("index.lock");
    if let Ok(metadata) = std::fs::metadata(&lock) {
        let stale = metadata
            .modified()
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age > std::time::Duration::from_secs(60));
        if stale {
            let _ = std::fs::remove_file(lock);
        }
    }
    if !d.join("HEAD").exists() {
        let o = Command::new("git")
            .stdin(Stdio::null())
            .args(["init", "--bare"])
            .arg(&d)
            .output()?;
        if !o.status.success() {
            return Err(AthenaError::Tool {
                tool: "shadow_git".into(),
                message: String::from_utf8_lossy(&o.stderr).into_owned(),
            });
        }
    }
    Ok(())
}
pub fn snapshot(cwd: &Path, label: &str) -> Result<String, AthenaError> {
    initialize(cwd)?;
    git(
        cwd,
        &[
            "add",
            "-A",
            "--",
            ".",
            ":!.git",
            ":!.harness",
            ":!target",
            ":!**/target",
            ":!node_modules",
            ":!**/node_modules",
        ],
    )?;
    let tree = git(cwd, &["write-tree"])?;
    let parent = git(cwd, &["rev-parse", "--verify", "HEAD"]).ok();
    let mut args = vec!["commit-tree", &tree, "-m", label];
    if let Some(ref p) = parent {
        args.push("-p");
        args.push(p);
    }
    let sha = git(cwd, &args)?;
    git(cwd, &["update-ref", "HEAD", &sha])?;
    Ok(sha)
}
pub fn restore(cwd: &Path, sha: &str) -> Result<(), AthenaError> {
    initialize(cwd)?;
    git(
        cwd,
        &[
            "add",
            "-A",
            "--",
            ".",
            ":!.git",
            ":!.harness",
            ":!target",
            ":!**/target",
            ":!node_modules",
            ":!**/node_modules",
        ],
    )?;
    git(cwd, &["read-tree", "--reset", "-u", sha])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_removes_files_created_after_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("kept.txt"), "kept").unwrap();
        let sha = snapshot(dir.path(), "before").unwrap();
        std::fs::write(dir.path().join("new.txt"), "new").unwrap();
        restore(dir.path(), &sha).unwrap();
        assert!(!dir.path().join("new.txt").exists());
        assert_eq!(
            std::fs::read_to_string(dir.path().join("kept.txt")).unwrap(),
            "kept"
        );
    }
}
