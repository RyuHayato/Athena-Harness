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
        snapshot(cwd, label)
    }
    pub async fn restore_snapshot(&self, cwd: &Path, sha: &str) -> Result<(), AthenaError> {
        let _g = self.lock.lock().await;
        restore(cwd, sha)
    }
}
fn strip_verbatim(path: &Path) -> PathBuf {
    let raw = path.to_string_lossy();
    if let Some(stripped) = raw.strip_prefix(r"\\?\") {
        PathBuf::from(stripped)
    } else {
        path.to_path_buf()
    }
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
    if lock.exists() {
        let _ = std::fs::remove_file(lock);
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
    git(cwd, &["read-tree", "--reset", "-u", sha])?;
    Ok(())
}
