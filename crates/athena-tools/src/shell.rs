use athena_contract::{ApprovalDecision, ApprovalRequest, AthenaError, ToolExecutionContext};
use chrono::Utc;
use std::{process::Stdio, time::Duration};
use tokio::{io::AsyncReadExt, process::Command, time::timeout};
use uuid::Uuid;
pub fn classify_command(command: &str) -> (bool, Option<String>) {
    let low = command.to_ascii_lowercase();
    let words: Vec<&str> = low
        .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '-')
        .filter(|word| !word.is_empty())
        .collect();
    let file_mutators = [
        "rm",
        "rmdir",
        "rd",
        "del",
        "erase",
        "unlink",
        "remove-item",
        "ri",
        "move-item",
        "rename-item",
        "copy-item",
        "clear-content",
        "set-content",
        "out-file",
        "shred",
        "mv",
        "ren",
    ];
    let git_mutators = ["checkout", "restore", "reset", "clean", "remove"];
    let block = words.iter().any(|word| file_mutators.contains(word))
        || (words.contains(&"git") && words.iter().any(|word| git_mutators.contains(word)))
        || words
            .first()
            .is_some_and(|word| matches!(*word, "format" | "truncate"))
        || low.contains("drop database")
        || low.contains("drop table");
    // Prefix grants must be safe tokens only. Keep a compact command prefix
    // (for example cargo test) and discard all shell syntax and arguments.
    let segment = command
        .split([';', '|', '&', '>', '<', '\n', '\r'])
        .next()
        .unwrap_or("");
    let candidate = segment
        .split_whitespace()
        .take(2)
        .take_while(|word| {
            word.chars()
                .all(|ch| ch.is_ascii_alphanumeric() || "_-.\\/:".contains(ch))
        })
        .collect::<Vec<_>>()
        .join(" ");
    (
        block,
        if candidate.is_empty() {
            None
        } else {
            Some(candidate)
        },
    )
}
async fn kill_tree(pid: Option<u32>) {
    if let Some(pid) = pid {
        #[cfg(windows)]
        {
            let _ = timeout(
                Duration::from_millis(200),
                Command::new("taskkill")
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .args(["/T", "/F", "/PID", &pid.to_string()])
                    .status(),
            )
            .await;
        }
        #[cfg(unix)]
        {
            let _ = timeout(
                Duration::from_millis(200),
                Command::new("kill")
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .args(["-KILL", "--", &format!("-{pid}")])
                    .status(),
            )
            .await;
        }
    }
}
pub async fn run_shell(
    command: &str,
    timeout_ms: u64,
    ctx: &ToolExecutionContext,
) -> Result<String, AthenaError> {
    let (block, prefix) = classify_command(command);
    let injected = command.contains("$(")
        || command.contains(char::from(96))
        || command.contains([';', '|', '&', '>', '<', '(', ')']);
    if block || injected {
        let req = ApprovalRequest {
            id: Uuid::new_v4().to_string(),
            session_id: ctx.session_id.clone(),
            tool_name: "shell".into(),
            summary: if block {
                "Destructive command".into()
            } else {
                "Execute shell command".into()
            },
            command_or_path: command.into(),
            prefix_rule_candidate: prefix,
            created_at: Utc::now(),
        };
        if !matches!(
            ctx.approval_gate.request_approval(req).await?,
            ApprovalDecision::AllowOnce | ApprovalDecision::AllowPrefix { .. }
        ) {
            return Err(AthenaError::Tool {
                tool: "shell".into(),
                message: "command denied".into(),
            });
        }
    }
    #[cfg(windows)]
    let mut c = {
        let mut x = Command::new("powershell.exe");
        x.args(["-NoProfile", "-NonInteractive", "-Command", command]);
        x
    };
    #[cfg(unix)]
    let mut c = {
        let mut x = Command::new("sh");
        x.args(["-c", command]);
        x
    };
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        c.as_std_mut().process_group(0);
    }
    let mut child = c
        .current_dir(crate::strip_verbatim(&ctx.cwd))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(AthenaError::Io)?;
    let pid = child.id();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let mut out_task = tokio::spawn(async move {
        let mut b = Vec::new();
        if let Some(mut r) = stdout {
            let _ = r.read_to_end(&mut b).await;
        }
        b
    });
    let mut err_task = tokio::spawn(async move {
        let mut b = Vec::new();
        if let Some(mut r) = stderr {
            let _ = r.read_to_end(&mut b).await;
        }
        b
    });
    let status = match timeout(Duration::from_millis(timeout_ms), child.wait()).await {
        Ok(x) => x?,
        Err(_) => {
            let _ = child.start_kill();
            kill_tree(pid).await;
            let _ = timeout(Duration::from_millis(200), child.wait()).await;
            out_task.abort();
            err_task.abort();
            return Err(AthenaError::Tool {
                tool: "shell".into(),
                message: "command timed out".into(),
            });
        }
    };
    let drained = timeout(Duration::from_millis(250), async {
        tokio::join!(&mut out_task, &mut err_task)
    })
    .await;
    let (a, b) = match drained {
        Ok(v) => v,
        Err(_) => {
            kill_tree(pid).await;
            out_task.abort();
            err_task.abort();
            return Err(AthenaError::Tool {
                tool: "shell".into(),
                message: "pipe drain timed out".into(),
            });
        }
    };
    let mut out = String::from_utf8_lossy(&a.unwrap_or_default()).into_owned();
    out.push_str(&String::from_utf8_lossy(&b.unwrap_or_default()));
    if !status.success() {
        out.push_str(&format!("\nprocess exited with {status}"));
    }
    Ok(crate::truncator::smart_truncate(&out, 128 * 1024))
}
