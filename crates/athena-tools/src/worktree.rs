use athena_contract::AthenaError;
use std::{
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
fn strip_verbatim(path: &Path) -> PathBuf {
    let raw = path.to_string_lossy();
    if let Some(stripped) = raw.strip_prefix(r"\\?\") {
        PathBuf::from(stripped)
    } else {
        path.to_path_buf()
    }
}
fn run(root: &Path, args: &[&str]) -> Result<String, AthenaError> {
    let clean_root = strip_verbatim(root);
    let o = Command::new("git")
        .current_dir(clean_root)
        .stdin(Stdio::null())
        .args(args)
        .output()?;
    if !o.status.success() {
        return Err(AthenaError::Tool {
            tool: "worktree".into(),
            message: String::from_utf8_lossy(&o.stderr).into_owned(),
        });
    }
    Ok(String::from_utf8_lossy(&o.stdout).trim().into())
}
pub fn create(root: &Path, path: &Path, branch: &str) -> Result<(), AthenaError> {
    let clean_path = strip_verbatim(path);
    run(
        root,
        &[
            "worktree",
            "add",
            "-b",
            branch,
            clean_path.to_str().unwrap_or_default(),
        ],
    )?;
    Ok(())
}
pub fn list(root: &Path) -> Result<Vec<PathBuf>, AthenaError> {
    Ok(run(root, &["worktree", "list", "--porcelain"])?
        .lines()
        .filter_map(|l| l.strip_prefix("worktree ").map(PathBuf::from))
        .collect())
}
pub fn diff(root: &Path, base: &str, head: &str) -> Result<String, AthenaError> {
    run(root, &["diff", "--no-ext-diff", base, head])
}
pub fn prune(root: &Path) -> Result<(), AthenaError> {
    run(root, &["worktree", "prune"])?;
    Ok(())
}
