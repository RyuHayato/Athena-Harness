use athena_contract::{
    ApprovalDecision, ApprovalRequest, AthenaError, SandboxMode, ToolExecutionContext,
};
use chrono::Utc;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    process::{Child, Command},
    sync::{watch, Mutex as AsyncMutex},
    time::timeout,
};
use uuid::Uuid;
const STREAM_LIMIT: usize = 256 * 1024;
const ACTIVE_LIMIT: usize = 16;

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
        "mi",
        "rename-item",
        "rni",
        "copy-item",
        "cpi",
        "clear-content",
        "clc",
        "set-content",
        "sc",
        "add-content",
        "ac",
        "new-item",
        "ni",
        "invoke-expression",
        "iex",
        "start-process",
        "saps",
        "out-file",
        "shred",
        "mv",
        "ren",
        "dd",
        "tee",
        "chmod",
        "chown",
        "truncate",
    ];
    let git_mutators = [
        "push",
        "reset",
        "clean",
        "checkout",
        "restore",
        "merge",
        "rebase",
        "cherry-pick",
        "stash",
    ];
    let raw_words: Vec<String> = command
        .split_whitespace()
        .map(|word| {
            word.trim_matches(['\'', '"', ';', '|', '&', '(', ')'])
                .to_ascii_lowercase()
        })
        .collect();
    let mutating_git = raw_words
        .iter()
        .position(|word| matches!(word.as_str(), "git" | "git.exe"))
        .is_some_and(|git| {
            let mut command = git + 1;
            while command < raw_words.len() {
                let option = raw_words[command].as_str();
                if matches!(
                    option,
                    "-c" | "--git-dir"
                        | "--work-tree"
                        | "--namespace"
                        | "--exec-path"
                        | "--config-env"
                ) {
                    command += 2;
                } else if matches!(
                    option,
                    "--no-pager"
                        | "--paginate"
                        | "--bare"
                        | "--literal-pathspecs"
                        | "--no-optional-locks"
                        | "--no-replace-objects"
                ) || option.starts_with("--git-dir=")
                    || option.starts_with("--work-tree=")
                    || option.starts_with("--namespace=")
                    || option.starts_with("--exec-path=")
                    || option.starts_with("--config-env=")
                {
                    command += 1;
                } else {
                    break;
                }
            }
            let subcommand = raw_words.get(command).map(String::as_str).unwrap_or("");
            let mut args = raw_words.iter().skip(command + 1);
            let mut tail = raw_words.iter().skip(git + 1);
            git_mutators.contains(&subcommand)
                || (subcommand == "branch" && args.clone().any(|w| w == "-d"))
                || (subcommand == "tag" && args.clone().any(|w| w == "-d"))
                || (subcommand == "worktree" && args.any(|w| w == "remove"))
                // Keep global options with quoted values containing spaces conservative.
                || tail.clone().any(|word| git_mutators.contains(&word.as_str()))
                || (tail.clone().any(|word| word == "branch")
                    && tail.clone().any(|word| word == "-d"))
                || (tail.clone().any(|word| word == "tag")
                    && tail.clone().any(|word| word == "-d"))
                || (tail.clone().any(|word| word == "worktree")
                    && tail.any(|word| word == "remove"))
        });
    let powershell = words
        .iter()
        .any(|word| matches!(*word, "powershell" | "powershell.exe" | "pwsh" | "pwsh.exe"));
    let encoded_powershell = powershell
        && words
            .iter()
            .skip(1)
            .any(|word| matches!(*word, "-encodedcommand" | "-enc" | "-ec" | "-e"));
    let block = words.iter().any(|word| file_mutators.contains(word))
        || mutating_git
        || encoded_powershell
        || words.first().is_some_and(|word| *word == "format")
        || low.contains("drop database")
        || low.contains("drop table")
        || (words.contains(&"sed")
            && words
                .iter()
                .any(|word| matches!(*word, "-i" | "--in-place")));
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
        let mut command = {
            let mut command = Command::new("taskkill");
            command.creation_flags(0x0800_0000);
            command.args(["/T", "/F", "/PID", &pid.to_string()]);
            command
        };
        #[cfg(unix)]
        let mut command = {
            let mut command = Command::new("kill");
            command.args(["-KILL", "--", &format!("-{pid}")]);
            command
        };
        #[cfg(any(windows, unix))]
        {
            let _ = timeout(
                Duration::from_millis(300),
                command
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status(),
            )
            .await;
        }
    }
}
struct ProcessTreeGuard {
    pid: Option<u32>,
    armed: bool,
}
impl ProcessTreeGuard {
    fn new(pid: Option<u32>) -> Self {
        Self { pid, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for ProcessTreeGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(kill_tree(self.pid));
            }
        }
    }
}

fn command_for(command: &str, cwd: &Path) -> Command {
    #[cfg(windows)]
    let mut process = {
        let mut p = Command::new("powershell.exe");
        p.args(["-NoProfile", "-NonInteractive", "-Command", command]);
        p
    };
    #[cfg(unix)]
    let mut process = {
        let mut p = Command::new("sh");
        p.args(["-c", command]);
        p
    };
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        process.as_std_mut().process_group(0);
    }
    process
        .current_dir(crate::paths::strip_verbatim(cwd))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    process
}
async fn approve_if_needed(command: &str, ctx: &ToolExecutionContext) -> Result<(), AthenaError> {
    let (block, prefix) = classify_command(command);
    let injected = command.contains("$(")
        || command.contains(char::from(96))
        || command.contains([';', '|', '&', '>', '<', '(', ')'])
        || (ctx.sandbox_mode == SandboxMode::Restricted
            && (command.contains(['\n', '\r']) || command.contains(&format!("{}{}", '$', '{'))));
    if ctx.sandbox_mode != SandboxMode::Bypass && (block || injected) {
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
    Ok(())
}
pub async fn run_shell(
    command: &str,
    timeout_ms: u64,
    ctx: &ToolExecutionContext,
) -> Result<String, AthenaError> {
    run_shell_at(command, timeout_ms, ctx, &ctx.cwd).await
}
pub async fn run_shell_at(
    command: &str,
    timeout_ms: u64,
    ctx: &ToolExecutionContext,
    cwd: &Path,
) -> Result<String, AthenaError> {
    approve_if_needed(command, ctx).await?;
    let mut child = command_for(command, cwd).spawn().map_err(AthenaError::Io)?;
    let pid = child.id();
    let mut guard = ProcessTreeGuard::new(pid);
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
        Ok(Ok(status)) => {
            guard.disarm();
            status
        }
        Ok(Err(error)) => return Err(error.into()),
        Err(_) => {
            let _ = child.start_kill();
            kill_tree(pid).await;
            if timeout(Duration::from_millis(200), child.wait())
                .await
                .is_ok_and(|result| result.is_ok())
            {
                guard.disarm();
            }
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

#[derive(Default)]
struct ByteRing {
    bytes: VecDeque<u8>,
}
impl ByteRing {
    fn push(&mut self, data: &[u8]) {
        self.bytes.extend(data.iter().copied());
        while self.bytes.len() > STREAM_LIMIT {
            self.bytes.pop_front();
        }
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes.iter().copied().collect::<Vec<_>>()).into_owned()
    }
}
#[derive(Default)]
struct TaskState {
    status: String,
    exit_code: Option<i32>,
    stdout: ByteRing,
    stderr: ByteRing,
}
struct BackgroundTask {
    state: AsyncMutex<TaskState>,
    cancel: watch::Sender<bool>,
}
#[derive(Default)]
pub struct ShellRegistry {
    tasks: Mutex<HashMap<String, Arc<BackgroundTask>>>,
}
async fn drain_ring<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    task: Arc<BackgroundTask>,
    stdout: bool,
) {
    let mut buffer = [0u8; 8192];
    loop {
        match reader.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let mut state = task.state.lock().await;
                if stdout {
                    state.stdout.push(&buffer[..n]);
                } else {
                    state.stderr.push(&buffer[..n]);
                }
            }
        }
    }
}
async fn terminate_child(child: &mut Child, pid: Option<u32>) -> Option<std::process::ExitStatus> {
    kill_tree(pid).await;
    let _ = child.start_kill();
    timeout(Duration::from_millis(500), child.wait())
        .await
        .ok()
        .and_then(Result::ok)
}
impl ShellRegistry {
    pub async fn spawn_background(
        &self,
        command: &str,
        cwd: &Path,
        ctx: &ToolExecutionContext,
    ) -> Result<Value, AthenaError> {
        approve_if_needed(command, ctx).await?;
        let mut tasks = self.tasks.lock().map_err(|_| AthenaError::Tool {
            tool: "shell".into(),
            message: "task registry unavailable".into(),
        })?;
        let active = tasks
            .values()
            .filter(|task| {
                task.state
                    .try_lock()
                    .map(|state| state.status == "running")
                    .unwrap_or(true)
            })
            .count();
        if active >= ACTIVE_LIMIT {
            return Err(AthenaError::Tool {
                tool: "shell".into(),
                message: "maximum of 16 active background shell tasks reached".into(),
            });
        }
        while tasks.len() >= 64 {
            let completed = tasks.iter().find_map(|(id, task)| {
                task.state
                    .try_lock()
                    .ok()
                    .filter(|state| state.status != "running")
                    .map(|_| id.clone())
            });
            if let Some(id) = completed {
                tasks.remove(&id);
            } else {
                break;
            }
        }
        let mut child = command_for(command, cwd).spawn().map_err(AthenaError::Io)?;
        let pid = child.id();
        let task_id = Uuid::new_v4().to_string();
        let (cancel, mut cancel_rx) = watch::channel(false);
        let task = Arc::new(BackgroundTask {
            state: AsyncMutex::new(TaskState {
                status: "running".into(),
                ..Default::default()
            }),
            cancel,
        });
        if let Some(stdout) = child.stdout.take() {
            tokio::spawn(drain_ring(stdout, task.clone(), true));
        }
        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(drain_ring(stderr, task.clone(), false));
        }
        let monitor_task = task.clone();
        tokio::spawn(async move {
            let mut guard = ProcessTreeGuard::new(pid);
            let (status, killed) = tokio::select! {
                result = child.wait() => match result { Ok(status) => { guard.disarm(); (Some(status), false) }, Err(_) => (None, false) },
                changed = cancel_rx.changed() => if changed.is_ok() && *cancel_rx.borrow() { let status = terminate_child(&mut child, pid).await; if status.is_some() { guard.disarm(); } (status, true) } else { (None, false) }
            };
            let mut state = monitor_task.state.lock().await;
            state.status = if killed {
                "killed".into()
            } else if status.as_ref().is_some_and(|s| s.success()) {
                "completed".into()
            } else {
                "failed".into()
            };
            state.exit_code = status.and_then(|s| s.code());
        });
        tasks.insert(task_id.clone(), task);
        Ok(json!({"task_id":task_id,"pid":pid,"status":"running"}))
    }
    pub async fn task_output(&self, task_id: &str) -> Result<Value, AthenaError> {
        let task = self.get_task(task_id)?;
        // Give the reader tasks a scheduling turn so callers receive incremental output
        // immediately after spawning a background process.
        tokio::task::yield_now().await;
        let state = task.state.lock().await;
        Ok(
            json!({"task_id":task_id,"status":state.status,"exit_code":state.exit_code,"stdout":state.stdout.text(),"stderr":state.stderr.text()}),
        )
    }
    pub async fn kill_task(&self, task_id: &str) -> Result<Value, AthenaError> {
        let task = self.get_task(task_id)?;
        if task.state.lock().await.status == "running" {
            let _ = task.cancel.send(true);
        }
        for _ in 0..50 {
            let output = self.task_output(task_id).await?;
            if output["status"] != "running" {
                return Ok(output);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.task_output(task_id).await
    }
    fn get_task(&self, task_id: &str) -> Result<Arc<BackgroundTask>, AthenaError> {
        self.tasks
            .lock()
            .map_err(|_| AthenaError::Tool {
                tool: "shell".into(),
                message: "task registry unavailable".into(),
            })?
            .get(task_id)
            .cloned()
            .ok_or_else(|| AthenaError::Tool {
                tool: "shell".into(),
                message: format!("unknown task_id: {task_id}"),
            })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use athena_contract::{ApprovalGate, EditStrategy};
    use std::sync::Arc;
    struct DenyApproval;
    #[async_trait]
    impl ApprovalGate for DenyApproval {
        async fn request_approval(
            &self,
            _: ApprovalRequest,
        ) -> Result<ApprovalDecision, AthenaError> {
            Ok(ApprovalDecision::Deny { feedback: None })
        }
    }
    fn context(cwd: &Path) -> ToolExecutionContext {
        ToolExecutionContext {
            session_id: "shell-test".into(),
            cwd: cwd.into(),
            worktree_path: None,
            sandbox_mode: SandboxMode::Bypass,
            edit_strategy: EditStrategy::Hashline,
            approval_gate: Arc::new(DenyApproval),
        }
    }
    struct CountingApproval(std::sync::atomic::AtomicUsize);
    #[async_trait]
    impl ApprovalGate for CountingApproval {
        async fn request_approval(
            &self,
            _: ApprovalRequest,
        ) -> Result<ApprovalDecision, AthenaError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(ApprovalDecision::AllowOnce)
        }
    }
    #[test]
    fn classifier_covers_mutators() {
        for command in [
            "powershell -EncodedCommand abc",
            "pwsh -e abc",
            "Set-Content out x",
            "sc out x",
            "Add-Content out x",
            "New-Item x",
            "Move-Item x y",
            "Invoke-Expression x",
            "Start-Process x",
            "sed -i s/a/b/ x",
            "dd if=a of=b",
            "tee x",
            "chmod 600 x",
            "chown me x",
            "truncate -s 0 x",
            "git push",
            "git merge a",
            "git rebase a",
            "git cherry-pick a",
            "git stash",
            "git branch -D a",
            "git tag -d x",
            "git -C repo push",
            "git -C \"repo with spaces\" push",
            "git --no-pager reset --hard",
        ] {
            assert!(classify_command(command).0, "{command}");
        }
        assert!(!classify_command("echo safe").0);
    }
    #[test]
    fn stream_ring_is_bounded() {
        let mut ring = ByteRing::default();
        ring.push(&vec![b'a'; STREAM_LIMIT + 10]);
        assert_eq!(ring.bytes.len(), STREAM_LIMIT);
    }
    #[tokio::test]
    async fn restricted_shell_prompts_for_newline_carriage_return_and_interpolation() {
        let directory = tempfile::tempdir().unwrap();
        let approval = Arc::new(CountingApproval(std::sync::atomic::AtomicUsize::new(0)));
        let mut ctx = context(directory.path());
        ctx.sandbox_mode = SandboxMode::Restricted;
        ctx.approval_gate = approval.clone();
        let interpolation = format!("echo {}{}HOME{}", '$', '{', '}');
        for command in [
            "echo one\necho two",
            "echo one\recho two",
            interpolation.as_str(),
        ] {
            approve_if_needed(command, &ctx).await.unwrap();
        }
        assert_eq!(approval.0.load(std::sync::atomic::Ordering::SeqCst), 3);
    }
    #[tokio::test]
    async fn background_tasks_capture_output_and_can_be_killed_without_approval_in_bypass() {
        let directory = tempfile::tempdir().unwrap();
        let ctx = context(directory.path());
        let command = if cfg!(windows) {
            "Write-Output hello; Start-Sleep -Seconds 5"
        } else {
            "echo hello; sleep 5"
        };
        let registry = ShellRegistry::default();
        let task = registry
            .spawn_background(command, directory.path(), &ctx)
            .await
            .unwrap();
        let id = task["task_id"].as_str().unwrap();
        let mut output = registry.task_output(id).await.unwrap();
        for _ in 0..40 {
            if output["stdout"].as_str().unwrap().contains("hello") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            output = registry.task_output(id).await.unwrap();
        }
        assert!(
            output["stdout"].as_str().unwrap().contains("hello"),
            "background output: {output}"
        );
        registry.kill_task(id).await.unwrap();
        for _ in 0..50 {
            if registry.task_output(id).await.unwrap()["status"] == "killed" {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("background task was not marked killed");
    }
}
