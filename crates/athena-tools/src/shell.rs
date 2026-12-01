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
pub const SHELL_RESULT_LIMIT: usize = 128 * 1024;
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
    tree: ProcessTree,
    armed: bool,
}
impl ProcessTreeGuard {
    fn new(tree: ProcessTree) -> Self {
        Self { tree, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for ProcessTreeGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let tree = std::mem::replace(&mut self.tree, ProcessTree::empty());
                handle.spawn(async move { tree.kill().await });
            }
        }
    }
}

struct ProcessTree {
    pid: Option<u32>,
    #[cfg(windows)]
    job: Option<WindowsJob>,
}
impl ProcessTree {
    fn empty() -> Self {
        Self {
            pid: None,
            #[cfg(windows)]
            job: None,
        }
    }

    fn for_child(child: &Child, pid: Option<u32>) -> Self {
        Self {
            pid,
            #[cfg(windows)]
            job: WindowsJob::assign(child),
        }
    }

    async fn kill(&self) {
        #[cfg(windows)]
        if self.job.as_ref().is_some_and(WindowsJob::terminate) {
            return;
        }
        kill_tree(self.pid).await;
    }
}

#[cfg(windows)]
struct WindowsJob(isize);
#[cfg(windows)]
impl WindowsJob {
    fn assign(child: &Child) -> Option<Self> {
        use std::mem::size_of;

        #[repr(C)]
        struct BasicLimitInformation {
            per_process_user_time_limit: i64,
            per_job_user_time_limit: i64,
            limit_flags: u32,
            minimum_working_set_size: usize,
            maximum_working_set_size: usize,
            active_process_limit: u32,
            affinity: usize,
            priority_class: u32,
            scheduling_class: u32,
        }
        #[repr(C)]
        #[derive(Default)]
        struct IoCounters {
            read_operation_count: u64,
            write_operation_count: u64,
            other_operation_count: u64,
            read_transfer_count: u64,
            write_transfer_count: u64,
            other_transfer_count: u64,
        }
        #[repr(C)]
        struct ExtendedLimitInformation {
            basic_limit_information: BasicLimitInformation,
            io_info: IoCounters,
            process_memory_limit: usize,
            job_memory_limit: usize,
            peak_process_memory_used: usize,
            peak_job_memory_used: usize,
        }

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateJobObjectW(
                attributes: *mut std::ffi::c_void,
                name: *const u16,
            ) -> *mut std::ffi::c_void;
            fn SetInformationJobObject(
                job: *mut std::ffi::c_void,
                class: i32,
                info: *const std::ffi::c_void,
                length: u32,
            ) -> i32;
            fn AssignProcessToJobObject(
                job: *mut std::ffi::c_void,
                process: *mut std::ffi::c_void,
            ) -> i32;
            fn CloseHandle(handle: *mut std::ffi::c_void) -> i32;
        }

        const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: i32 = 9;
        const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x2000;
        // SAFETY: The calls use documented kernel32 signatures and the job
        // information buffer has the repr(C) layout required by class 9. The
        // kill-on-close flag requires ExtendedLimitInformation on Windows.
        unsafe {
            let raw = CreateJobObjectW(std::ptr::null_mut(), std::ptr::null());
            if raw.is_null() {
                return None;
            }
            let Some(process) = child.raw_handle() else {
                let _ = CloseHandle(raw);
                return None;
            };
            let info = ExtendedLimitInformation {
                basic_limit_information: BasicLimitInformation {
                    per_process_user_time_limit: 0,
                    per_job_user_time_limit: 0,
                    limit_flags: JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                    minimum_working_set_size: 0,
                    maximum_working_set_size: 0,
                    active_process_limit: 0,
                    affinity: 0,
                    priority_class: 0,
                    scheduling_class: 0,
                },
                io_info: IoCounters::default(),
                process_memory_limit: 0,
                job_memory_limit: 0,
                peak_process_memory_used: 0,
                peak_job_memory_used: 0,
            };
            let configured = SetInformationJobObject(
                raw,
                JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                &info as *const _ as *const std::ffi::c_void,
                size_of::<ExtendedLimitInformation>() as u32,
            ) != 0;
            let assigned = configured && AssignProcessToJobObject(raw, process) != 0;
            if assigned {
                Some(Self(raw as isize))
            } else {
                let _ = CloseHandle(raw);
                None
            }
        }
    }

    fn terminate(&self) -> bool {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn TerminateJobObject(job: *mut std::ffi::c_void, exit_code: u32) -> i32;
        }
        // SAFETY: This object owns a live job handle until Drop.
        unsafe { TerminateJobObject(self.0 as *mut std::ffi::c_void, 1) != 0 }
    }
}
#[cfg(windows)]
impl Drop for WindowsJob {
    fn drop(&mut self) {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CloseHandle(handle: *mut std::ffi::c_void) -> i32;
        }
        // SAFETY: This object uniquely owns the handle. Closing a configured
        // job also terminates descendants that retained inherited pipes.
        unsafe {
            let _ = CloseHandle(self.0 as *mut std::ffi::c_void);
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
pub(crate) async fn approve_if_needed(command: &str, ctx: &ToolExecutionContext) -> Result<(), AthenaError> {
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
    let outcome = run_shell_outcome_at(command, timeout_ms, ctx, cwd).await?;
    if outcome.timed_out || !outcome.output_complete {
        return Err(AthenaError::Tool {
            tool: "shell".into(),
            message: if outcome.timed_out {
                "command timed out"
            } else {
                "pipe drain timed out or failed"
            }
            .into(),
        });
    }
    Ok(outcome.output)
}

/// The process outcome, independent of anything the command prints.
pub struct ShellOutcome {
    pub output: String,
    pub exit_code: Option<i32>,
    pub success: bool,
    pub timed_out: bool,
    pub output_complete: bool,
    pub stdout_bytes: u64,
    pub stderr_bytes: u64,
    pub stdout_retained_bytes: usize,
    pub stderr_retained_bytes: usize,
}

impl ShellOutcome {
    pub fn metadata(&self) -> Value {
        json!({
            "status": if self.timed_out { "timed_out" } else if !self.output_complete { "pipe_drain_failed" } else { "exited" },
            "exit_code": self.exit_code,
            "success": self.success,
            "timed_out": self.timed_out,
            "output_complete": self.output_complete,
            "stdout_bytes": self.stdout_bytes,
            "stderr_bytes": self.stderr_bytes,
            "stdout_retained_bytes": self.stdout_retained_bytes,
            "stderr_retained_bytes": self.stderr_retained_bytes,
            "capture_limit_bytes_per_stream": STREAM_LIMIT,
            "result_limit_bytes": SHELL_RESULT_LIMIT,
        })
    }
}

/// Retain the beginning and end of each stream while continuing to drain it.
/// No read can temporarily grow the retained bytes past STREAM_LIMIT.
struct BoundedCapture {
    head: Vec<u8>,
    tail: VecDeque<u8>,
    total: u64,
}
impl Default for BoundedCapture {
    fn default() -> Self {
        Self {
            head: Vec::with_capacity(STREAM_LIMIT / 2),
            tail: VecDeque::with_capacity(STREAM_LIMIT / 2),
            total: 0,
        }
    }
}
impl BoundedCapture {
    fn push(&mut self, data: &[u8]) {
        self.total = self.total.saturating_add(data.len() as u64);
        let head_bytes = data.len().min(STREAM_LIMIT / 2 - self.head.len());
        self.head.extend_from_slice(&data[..head_bytes]);
        for byte in &data[head_bytes..] {
            if self.tail.len() == STREAM_LIMIT / 2 {
                self.tail.pop_front();
            }
            self.tail.push_back(*byte);
        }
    }
    fn retained_len(&self) -> usize {
        self.head.len() + self.tail.len()
    }
    fn text(&self) -> String {
        let mut bytes = self.head.clone();
        if self.total > self.retained_len() as u64 {
            bytes.extend_from_slice(b"\n[stream capture truncated]\n");
        }
        bytes.extend(self.tail.iter().copied());
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

async fn drain_capture<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    capture: Arc<Mutex<BoundedCapture>>,
) -> std::io::Result<()> {
    let mut buffer = [0u8; 8192];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return Ok(());
        }
        capture
            .lock()
            .expect("capture mutex poisoned")
            .push(&buffer[..count]);
    }
}

// Dropping JoinHandle detaches a task. Explicitly abort both pipe readers when
// the registered tool future is cancelled, including while child.wait parks.
struct CaptureTasks {
    stdout: tokio::task::JoinHandle<std::io::Result<()>>,
    stderr: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Drop for CaptureTasks {
    fn drop(&mut self) {
        self.stdout.abort();
        self.stderr.abort();
    }
}

// Keep the child alive until tree cleanup has started. kill_on_drop alone may
// remove the parent before Windows taskkill can discover its descendants.
struct ForegroundChild {
    child: Option<Child>,
    cleanup: bool,
    tree: Option<ProcessTree>,
}
impl Drop for ForegroundChild {
    fn drop(&mut self) {
        if self.cleanup {
            if let (Some(mut child), Some(tree), Ok(handle)) = (
                self.child.take(),
                self.tree.take(),
                tokio::runtime::Handle::try_current(),
            ) {
                handle.spawn(async move {
                    let _ = terminate_child(&mut child, &tree).await;
                });
            }
        }
    }
}

pub async fn run_shell_outcome_at(
    command: &str,
    timeout_ms: u64,
    ctx: &ToolExecutionContext,
    cwd: &Path,
) -> Result<ShellOutcome, AthenaError> {
    approve_if_needed(command, ctx).await?;
    let mut child = command_for(command, cwd).spawn().map_err(AthenaError::Io)?;
    let pid = child.id();
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let tree = ProcessTree::for_child(&child, pid);
    let mut guard = ForegroundChild {
        tree: Some(tree),
        child: Some(child),
        cleanup: true,
    };
    let stdout_capture = Arc::new(Mutex::new(BoundedCapture::default()));
    let stderr_capture = Arc::new(Mutex::new(BoundedCapture::default()));
    let mut tasks = CaptureTasks {
        stdout: tokio::spawn(drain_capture(stdout, stdout_capture.clone())),
        stderr: tokio::spawn(drain_capture(stderr, stderr_capture.clone())),
    };
    let child = guard.child.as_mut().expect("child present");
    let (status, timed_out) = match timeout(Duration::from_millis(timeout_ms), child.wait()).await {
        Ok(Ok(status)) => (Some(status), false),
        Ok(Err(error)) => return Err(error.into()),
        Err(_) => (
            terminate_child(child, guard.tree.as_ref().expect("tree present")).await,
            true,
        ),
    };
    let drained = timeout(Duration::from_millis(250), async {
        tokio::join!(&mut tasks.stdout, &mut tasks.stderr)
    })
    .await;
    let output_complete = matches!(drained, Ok((Ok(Ok(())), Ok(Ok(())))));
    if !output_complete {
        tasks.stdout.abort();
        tasks.stderr.abort();
        guard.tree.as_ref().expect("tree present").kill().await;
    }
    guard.cleanup = status.is_none();
    let stdout = stdout_capture.lock().expect("capture mutex poisoned");
    let stderr = stderr_capture.lock().expect("capture mutex poisoned");
    let exit_code = status.as_ref().and_then(|status| status.code());
    let process_status = if timed_out {
        "timed out"
    } else if status.as_ref().is_some_and(|status| status.success()) {
        "exited successfully"
    } else {
        "failed"
    };
    let footer = format!(
        "\n[process status: {process_status}; exit_code: {}{}]\n",
        exit_code.map_or_else(|| "unavailable".into(), |code| code.to_string()),
        if output_complete {
            ""
        } else {
            "; pipe drain timed out or failed"
        }
    );
    let combined = format!("{}{}", stdout.text(), stderr.text());
    let mut output = crate::truncator::smart_truncate(
        &combined,
        SHELL_RESULT_LIMIT.saturating_sub(footer.len()),
    );
    output.push_str(&footer);
    Ok(ShellOutcome {
        output,
        exit_code,
        timed_out,
        output_complete,
        success: !timed_out
            && output_complete
            && status.as_ref().is_some_and(|status| status.success()),
        stdout_bytes: stdout.total,
        stderr_bytes: stderr.total,
        stdout_retained_bytes: stdout.retained_len(),
        stderr_retained_bytes: stderr.retained_len(),
    })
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
    owner_session_id: String,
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
async fn terminate_child(
    child: &mut Child,
    tree: &ProcessTree,
) -> Option<std::process::ExitStatus> {
    tree.kill().await;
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
        let tree = ProcessTree::for_child(&child, pid);
        let task_id = Uuid::new_v4().to_string();
        let (cancel, mut cancel_rx) = watch::channel(false);
        let task = Arc::new(BackgroundTask {
            owner_session_id: ctx.session_id.clone(),
            state: AsyncMutex::new(TaskState {
                status: "running".into(),
                ..Default::default()
            }),
            cancel,
        });
        let mut stdout_reader = child
            .stdout
            .take()
            .map(|stdout| tokio::spawn(drain_ring(stdout, task.clone(), true)));
        let mut stderr_reader = child
            .stderr
            .take()
            .map(|stderr| tokio::spawn(drain_ring(stderr, task.clone(), false)));
        let monitor_task = task.clone();
        tokio::spawn(async move {
            let mut guard = ProcessTreeGuard::new(tree);
            let (status, killed) = tokio::select! {
                result = child.wait() => match result { Ok(status) => (Some(status), false), Err(_) => (None, false) },
                changed = cancel_rx.changed() => if changed.is_ok() && *cancel_rx.borrow() { let status = terminate_child(&mut child, &guard.tree).await; if status.is_some() { guard.disarm(); } (status, true) } else { (None, false) }
            };
            // A shell can exit while a descendant still holds its pipes open.
            // Drain normal output briefly, then terminate the retained process
            // tree before publishing a final status and output snapshot.
            let drained = timeout(Duration::from_millis(250), async {
                match (&mut stdout_reader, &mut stderr_reader) {
                    (Some(stdout), Some(stderr)) => {
                        let _ = tokio::join!(stdout, stderr);
                    }
                    (Some(stdout), None) => {
                        let _ = stdout.await;
                    }
                    (None, Some(stderr)) => {
                        let _ = stderr.await;
                    }
                    (None, None) => {}
                }
            })
            .await;
            if drained.is_err() {
                if let Some(reader) = stdout_reader.as_ref() {
                    reader.abort();
                }
                if let Some(reader) = stderr_reader.as_ref() {
                    reader.abort();
                }
                guard.tree.kill().await;
            }
            guard.disarm();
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
    pub async fn task_output(
        &self,
        owner_session_id: &str,
        task_id: &str,
    ) -> Result<Value, AthenaError> {
        let task = self.get_task(owner_session_id, task_id)?;
        // Give the reader tasks a scheduling turn so callers receive incremental output
        // immediately after spawning a background process.
        tokio::task::yield_now().await;
        let state = task.state.lock().await;
        Ok(
            json!({"task_id":task_id,"status":state.status,"exit_code":state.exit_code,"stdout":state.stdout.text(),"stderr":state.stderr.text()}),
        )
    }
    pub async fn kill_task(
        &self,
        owner_session_id: &str,
        task_id: &str,
    ) -> Result<Value, AthenaError> {
        let task = self.get_task(owner_session_id, task_id)?;
        if task.state.lock().await.status == "running" {
            let _ = task.cancel.send(true);
        }
        for _ in 0..200 {
            let output = self.task_output(owner_session_id, task_id).await?;
            if output["status"] != "running" {
                return Ok(output);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.task_output(owner_session_id, task_id).await
    }
    fn get_task(
        &self,
        owner_session_id: &str,
        task_id: &str,
    ) -> Result<Arc<BackgroundTask>, AthenaError> {
        let task = self
            .tasks
            .lock()
            .map_err(|_| AthenaError::Tool {
                tool: "shell".into(),
                message: "task registry unavailable".into(),
            })?
            .get(task_id)
            .cloned();
        task.filter(|task| task.owner_session_id == owner_session_id)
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
    async fn foreground_capture_is_bounded_before_every_read() {
        use std::{
            pin::Pin,
            task::{Context, Poll},
        };
        use tokio::io::{AsyncRead, ReadBuf};
        struct CheckedReader {
            capture: Arc<Mutex<BoundedCapture>>,
            remaining: usize,
            reads: usize,
        }
        impl AsyncRead for CheckedReader {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buffer: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                {
                    let capture = self.capture.lock().unwrap();
                    assert!(capture.retained_len() <= STREAM_LIMIT);
                    assert!(capture.head.capacity() + capture.tail.capacity() <= STREAM_LIMIT);
                    if self.reads > STREAM_LIMIT / 8192 {
                        assert_eq!(capture.retained_len(), STREAM_LIMIT);
                    }
                }
                let count = self.remaining.min(buffer.remaining()).min(8192);
                buffer.put_slice(&[b'x'; 8192][..count]);
                self.remaining -= count;
                self.reads += 1;
                Poll::Ready(Ok(()))
            }
        }
        let capture = Arc::new(Mutex::new(BoundedCapture::default()));
        drain_capture(
            CheckedReader {
                capture: capture.clone(),
                remaining: 8 * STREAM_LIMIT,
                reads: 0,
            },
            capture.clone(),
        )
        .await
        .unwrap();
        let capture = capture.lock().unwrap();
        assert_eq!(capture.total, (8 * STREAM_LIMIT) as u64);
        assert_eq!(capture.retained_len(), STREAM_LIMIT);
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
        let mut output = registry.task_output("shell-test", id).await.unwrap();
        for _ in 0..40 {
            if output["stdout"].as_str().unwrap().contains("hello") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            output = registry.task_output("shell-test", id).await.unwrap();
        }
        assert!(
            output["stdout"].as_str().unwrap().contains("hello"),
            "background output: {output}"
        );
        registry.kill_task("shell-test", id).await.unwrap();
        for _ in 0..50 {
            if registry.task_output("shell-test", id).await.unwrap()["status"] == "killed" {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("background task was not marked killed");
    }
}
