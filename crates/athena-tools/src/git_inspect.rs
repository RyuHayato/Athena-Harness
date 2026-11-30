//! Strictly read-only, argument-array `git` inspection.
//!
//! Zero shell invocation: arguments are passed as an argv array to
//! `tokio::process::Command`, never interpolated into a command string, and
//! user-supplied `path`/`rev` values are rejected when they could be mistaken
//! for options. This keeps `git_inspect` approval-free in `Restricted` mode.

use athena_contract::AthenaError;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;

const GIT_TIMEOUT: Duration = Duration::from_secs(15);
const OUTPUT_LIMIT: usize = 512 * 1024;

fn err(message: impl Into<String>) -> AthenaError {
    AthenaError::Tool {
        tool: "git_inspect".into(),
        message: message.into(),
    }
}

/// Reject values that could mutate the argv into something unintended:
/// option-like prefixes, whitespace, and traversal components in paths.
fn validated(input: Option<&str>, field: &str) -> Result<Option<String>, AthenaError> {
    let Some(text) = input else {
        return Ok(None);
    };
    if text.starts_with('-') {
        return Err(err(format!("{field} may not begin with '-'")));
    }
    if text.chars().any(char::is_whitespace) {
        return Err(err(format!("{field} may not contain whitespace")));
    }
    if field == "path" && text.split(['/', '\\']).any(|part| part == "..") {
        return Err(err("path may not contain '..'"));
    }
    Ok(Some(text.to_owned()))
}

/// Run one read-only git subcommand (`status` | `diff` | `log` | `show` |
/// `blame`) inside `root` and return its trimmed stdout.
pub async fn git_inspect(
    root: &std::path::Path,
    action: &str,
    path: Option<&str>,
    rev: Option<&str>,
    max_count: Option<usize>,
) -> Result<String, AthenaError> {
    let path = validated(path, "path")?;
    let rev = validated(rev, "rev")?;
    let mut args: Vec<String> = vec!["--no-pager".into()];
    match action {
        "status" => {
            args.push("status".into());
            args.push("--porcelain".into());
            args.push("--branch".into());
            if let Some(path) = &path {
                args.push("--".into());
                args.push(path.clone());
            }
        }
        "diff" => {
            args.push("diff".into());
            args.push("--no-ext-diff".into());
            if let Some(rev) = &rev {
                args.push(rev.clone());
            }
            if let Some(path) = &path {
                args.push("--".into());
                args.push(path.clone());
            }
        }
        "log" => {
            let count = max_count.unwrap_or(10).clamp(1, 50);
            args.push("log".into());
            args.push(format!("-{count}"));
            args.push("--oneline".into());
            if let Some(path) = &path {
                args.push("--".into());
                args.push(path.clone());
            }
        }
        "show" => {
            let Some(rev) = &rev else {
                return Err(err("show requires rev"));
            };
            args.push("show".into());
            args.push("--no-ext-diff".into());
            args.push("--stat".into());
            args.push(rev.clone());
        }
        "blame" => {
            let Some(path) = &path else {
                return Err(err("blame requires path"));
            };
            args.push("blame".into());
            if let Some(rev) = &rev {
                args.push(rev.clone());
            }
            args.push("--".into());
            args.push(path.clone());
        }
        other => {
            return Err(err(format!(
                "unknown action: {other}; expected status, diff, log, show, or blame"
            )))
        }
    }
    let output = timeout(
        GIT_TIMEOUT,
        Command::new("git")
            .current_dir(crate::paths::strip_verbatim(root))
            .stdin(std::process::Stdio::null())
            .args(&args)
            .output(),
    )
    .await
    .map_err(|_| err("git timed out after 15 seconds"))?
    .map_err(AthenaError::Io)?;
    if !output.status.success() {
        return Err(err(format!(
            "git {action} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    if output.stdout.len() > OUTPUT_LIMIT {
        return Err(err(format!("git {action} output exceeded 512 KiB")));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .trim_end()
        .to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};

    fn git(root: &std::path::Path, args: &[&str]) {
        let status = Command::new("git")
            .current_dir(root)
            .stdin(Stdio::null())
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    fn seeded_repo() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-q"]);
        git(dir.path(), &["config", "user.name", "Inspector"]);
        git(dir.path(), &["config", "user.email", "inspect@example.invalid"]);
        std::fs::write(dir.path().join("code.rs"), "pub fn alpha() {}\n").unwrap();
        git(dir.path(), &["add", "code.rs"]);
        git(dir.path(), &["commit", "-m", "first", "-q"]);
        std::fs::write(dir.path().join("code.rs"), "pub fn alpha() {}\npub fn beta() {}\n").unwrap();
        dir
    }

    #[tokio::test]
    async fn status_log_diff_show_and_blame_are_read_only() {
        let dir = seeded_repo();
        let root = dir.path();
        let status = git_inspect(root, "status", None, None, None).await.unwrap();
        assert!(status.contains("M code.rs"), "{status}");
        assert!(status.contains("## "), "{status}");

        let log = git_inspect(root, "log", None, None, None).await.unwrap();
        assert!(log.contains("first"), "{log}");
        let bounded = git_inspect(root, "log", None, None, Some(50)).await.unwrap();
        assert_eq!(bounded, log);

        let diff = git_inspect(root, "diff", Some("code.rs"), None, None)
            .await
            .unwrap();
        assert!(diff.contains("+pub fn beta() {}"), "{diff}");
        let diff_rev = git_inspect(root, "diff", None, Some("HEAD"), None)
            .await
            .unwrap();
        assert!(diff_rev.contains("+pub fn beta() {}"), "{diff_rev}");

        let show = git_inspect(root, "show", None, Some("HEAD"), None)
            .await
            .unwrap();
        assert!(show.contains("first"), "{show}");

        let blame = git_inspect(root, "blame", Some("code.rs"), None, None)
            .await
            .unwrap();
        assert!(blame.contains("Inspector") && blame.contains("alpha"), "{blame}");
        let blame_rev = git_inspect(root, "blame", Some("code.rs"), Some("HEAD"), None)
            .await
            .unwrap();
        assert!(!blame_rev.contains("beta"), "{blame_rev}");
    }

    #[tokio::test]
    async fn option_injection_and_unknown_actions_are_rejected() {
        let dir = seeded_repo();
        let root = dir.path();
        assert!(git_inspect(root, "status", Some("--upload-pack"), None, None)
            .await
            .is_err());
        assert!(git_inspect(root, "log", Some("a b"), None, None).await.is_err());
        assert!(git_inspect(root, "diff", None, Some("-U999"), None)
            .await
            .is_err());
        assert!(git_inspect(root, "blame", Some("../escape.rs"), None, None)
            .await
            .is_err());
        assert!(git_inspect(root, "push", None, None, None).await.is_err());
        assert!(git_inspect(root, "show", None, None, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("show requires rev"));
        assert!(git_inspect(root, "blame", None, None, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("blame requires path"));
        assert!(git_inspect(root, "status", None, None, None)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn missing_repository_reports_a_clean_error() {
        let dir = tempfile::tempdir().unwrap();
        let error = git_inspect(dir.path(), "status", None, None, None)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("git status failed") || error.contains("not a git repository"));
    }
}
