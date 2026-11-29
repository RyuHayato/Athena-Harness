use athena_contract::AthenaError;
use std::{
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
fn strip_verbatim(path: &Path) -> PathBuf {
    crate::paths::strip_verbatim(path)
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
    let clean_path = crate::paths::resolve(root, &path.to_string_lossy(), false, false, false)?;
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

fn managed_worktree(root: &Path, path: &Path) -> Result<PathBuf, AthenaError> {
    let root = crate::paths::strip_verbatim(&strip_verbatim(root).canonicalize()?);
    let candidate = crate::paths::resolve(&root, &path.to_string_lossy(), true, true, false)?;
    let swarm = root.join(".athena-swarm");
    let managed = root.join(".athena-worktrees");
    if !(candidate.starts_with(swarm) || candidate.starts_with(managed)) || candidate == root {
        return Err(AthenaError::Tool {
            tool: "worktree".into(),
            message: "only managed .athena-swarm or .athena-worktrees worktrees are allowed".into(),
        });
    }
    let registered = list(&root)?;
    if !registered.iter().any(|item| {
        item.canonicalize()
            .ok()
            .map(|path| crate::paths::strip_verbatim(&path))
            .as_deref()
            == Some(candidate.as_path())
    }) {
        return Err(AthenaError::Tool {
            tool: "worktree".into(),
            message: "path is not a registered Git worktree".into(),
        });
    }
    Ok(candidate)
}

fn git_output(root: &Path, args: &[&str]) -> Result<std::process::Output, AthenaError> {
    let output = Command::new("git")
        .current_dir(strip_verbatim(root))
        .stdin(Stdio::null())
        .args(args)
        .output()?;
    if !output.status.success() {
        return Err(AthenaError::Tool {
            tool: "worktree".into(),
            message: String::from_utf8_lossy(&output.stderr).into_owned(),
        });
    }
    Ok(output)
}

fn safe_destination(root: &Path, relative: &Path) -> Result<PathBuf, AthenaError> {
    if relative.is_absolute()
        || relative
            .components()
            .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        return Err(AthenaError::Tool {
            tool: "worktree".into(),
            message: "worktree contains an unsafe relative path".into(),
        });
    }
    let root = root.canonicalize()?;
    let mut parent = root.clone();
    let parent_components = relative.parent().ok_or_else(|| AthenaError::Tool {
        tool: "worktree".into(),
        message: "invalid destination path".into(),
    })?;
    for component in parent_components.components() {
        let std::path::Component::Normal(part) = component else {
            return Err(AthenaError::Tool {
                tool: "worktree".into(),
                message: "worktree contains an unsafe relative path".into(),
            });
        };
        parent.push(part);
        match std::fs::symlink_metadata(&parent) {
            Ok(metadata) => {
                if !metadata.is_dir() && !metadata.file_type().is_symlink() {
                    return Err(AthenaError::Tool {
                        tool: "worktree".into(),
                        message: "destination parent is not a directory".into(),
                    });
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&parent)?;
            }
            Err(error) => return Err(error.into()),
        }
        parent = parent.canonicalize()?;
        if !parent.starts_with(&root) {
            return Err(AthenaError::Tool {
                tool: "worktree".into(),
                message: "destination escapes workspace through a symlink".into(),
            });
        }
    }
    let name = relative.file_name().ok_or_else(|| AthenaError::Tool {
        tool: "worktree".into(),
        message: "invalid destination path".into(),
    })?;
    let destination = parent.join(name);
    if let Ok(metadata) = std::fs::symlink_metadata(&destination) {
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(AthenaError::Tool {
                tool: "worktree".into(),
                message: "refusing to overwrite a symlink or non-file destination".into(),
            });
        }
    }
    Ok(destination)
}

/// Apply a managed worktree's committed and tracked working-tree diff to the base workspace,
/// then copy its untracked, non-ignored regular files.
pub fn apply(root: &Path, worktree_path: &Path) -> Result<(), AthenaError> {
    let worktree_path = managed_worktree(root, worktree_path)?;
    let root = strip_verbatim(root).canonicalize()?;
    let base = git_output(&root, &["rev-parse", "HEAD"])?;
    let base = String::from_utf8_lossy(&base.stdout).trim().to_owned();
    let diff = git_output(&worktree_path, &["diff", "--binary", &base])?;
    if !diff.stdout.is_empty() {
        let mut child = Command::new("git")
            .current_dir(&root)
            .args(["apply", "--3way", "--binary", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        use std::io::Write;
        child
            .stdin
            .take()
            .ok_or_else(|| AthenaError::Tool {
                tool: "worktree".into(),
                message: "could not pass patch to git".into(),
            })?
            .write_all(&diff.stdout)?;
        let result = child.wait_with_output()?;
        if !result.status.success() {
            return Err(AthenaError::Tool {
                tool: "worktree".into(),
                message: String::from_utf8_lossy(&result.stderr).into_owned(),
            });
        }
    }
    let untracked = git_output(
        &worktree_path,
        &["ls-files", "--others", "--exclude-standard", "-z"],
    )?;
    for raw in untracked
        .stdout
        .split(|byte| *byte == 0)
        .filter(|item| !item.is_empty())
    {
        let relative = PathBuf::from(String::from_utf8_lossy(raw).as_ref());
        let source = worktree_path.join(&relative);
        let metadata = std::fs::symlink_metadata(&source)?;
        if !metadata.is_file() || metadata.file_type().is_symlink() {
            continue;
        }
        let destination = safe_destination(&root, &relative)?;
        std::fs::copy(source, destination)?;
    }
    Ok(())
}

/// Remove a registered managed worktree. Git refuses removal when it contains uncommitted data.
pub fn remove(root: &Path, worktree_path: &Path) -> Result<(), AthenaError> {
    let path = managed_worktree(root, worktree_path)?;
    let path_text = path.to_str().ok_or_else(|| AthenaError::Tool {
        tool: "worktree".into(),
        message: "worktree path is not valid Unicode".into(),
    })?;
    run(root, &["worktree", "remove", path_text])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git_ok(root: &Path, args: &[&str]) {
        assert!(Command::new("git")
            .current_dir(root)
            .args(args)
            .status()
            .unwrap()
            .success());
    }

    #[test]
    fn apply_copies_committed_and_untracked_files_from_managed_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        git_ok(root, &["init", "-q"]);
        git_ok(root, &["config", "user.name", "Test"]);
        git_ok(root, &["config", "user.email", "test@example.invalid"]);
        std::fs::write(root.join("seed.txt"), "seed\n").unwrap();
        git_ok(root, &["add", "seed.txt"]);
        git_ok(root, &["commit", "-m", "initial", "-q"]);
        let wt = root.join(".athena-worktrees/feature");
        std::fs::create_dir_all(wt.parent().unwrap()).unwrap();
        create(root, &wt, "feature").unwrap();
        std::fs::write(wt.join("branch.txt"), "from branch\n").unwrap();
        git_ok(&wt, &["add", "branch.txt"]);
        git_ok(&wt, &["commit", "-m", "branch", "-q"]);
        std::fs::write(wt.join("loose.txt"), "untracked\n").unwrap();

        apply(root, &wt).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("branch.txt"))
                .unwrap()
                .replace("\r\n", "\n"),
            "from branch\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("loose.txt")).unwrap(),
            "untracked\n"
        );
        assert!(
            remove(root, &wt).is_err(),
            "dirty worktrees must not be removed silently"
        );
        std::fs::remove_file(wt.join("loose.txt")).unwrap();
        remove(root, &wt).unwrap();
        assert!(!wt.exists());
    }
}
