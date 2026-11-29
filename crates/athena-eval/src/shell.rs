//! Bounded, sandbox-friendly OS shell execution helpers.
//!
//! Every command spawned by the eval harness goes through [`run_shell_bounded`]:
//!
//! * stdin is `Stdio::null()` so prompts can never hang the child;
//! * the child owns its whole **process tree**: on Unix it runs in its own
//!   process group (`.process_group(0)`), on Windows timeouts are enforced
//!   with `taskkill /T /F`, so timed-out compilers/servers never survive as
//!   orphans holding open pipe handles or `TempDir` file locks;
//! * the process kill is bounded with `tokio::time::timeout`;
//! * post-EOF pipe drains are **bounded** (both in wall time via
//!   [`PIPE_DRAIN_TIMEOUT`] and in memory via [`MAX_CAPTURE_BYTES`]) and
//!   performed on detached OS threads, so an orphaned grandchild (e.g. a
//!   `ping` surviving its killed `cmd` parent) can neither stall a grader
//!   command nor OOM the host across many concurrent drains.
//!
//! Windows quoting: the command string is handed to `cmd /d /s /c` through
//! `CommandExt::raw_arg`, bypassing MSVCRT `\"` mangling — quotes, `&&` and
//! `|` inside grader assertions behave exactly as in an interactive shell.
//!
//! Why detached std threads for the drain? On Windows, abandoning a tokio
//! child-pipe read mid-flight (e.g. cancelling it with a timeout) leaves the
//! overlapped I/O in flight, and the handle cannot be released until the pipe
//! reaches EOF — which a surviving grandchild can defer for arbitrarily long.
//! Blocking reads on plain std handles are invisible to tokio's runtime
//! shutdown: if a grandchild lingers, the drain thread quietly finishes (or
//! dies with the process) without blocking anyone.

use std::io::Read;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use tokio::process::Command;

/// Wall-clock bound applied to collecting residual stdout/stderr after the
/// child exits (or is killed). If an orphaned grandchild holds the pipe past
/// this bound, output is truncated and the drain thread detaches quietly.
pub const PIPE_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Hard memory cap for one pipe's captured output. Output past the cap is
/// still **drained** (so children never block on a full pipe) but discarded,
/// bounding each drain at `MAX_CAPTURE_BYTES` however noisy the command
/// (`yes`) or however many drains run concurrently.
pub const MAX_CAPTURE_BYTES: usize = 4 * 1024 * 1024;

/// Wall-clock bound for the process-tree kill (`taskkill /T /F` on Windows,
/// negative-group `kill` on Unix) before the direct child kill takes over.
pub const KILL_TREE_TIMEOUT: Duration = Duration::from_secs(2);

/// Outcome of one bounded shell invocation.
#[derive(Debug, Clone)]
pub struct ShellOutcome {
    /// Raw stdout (lossy UTF-8). Truncated at [`MAX_CAPTURE_BYTES`] and/or if
    /// the drain hit [`PIPE_DRAIN_TIMEOUT`] (e.g. an orphaned grandchild
    /// holds the pipe).
    pub stdout: String,
    /// Raw stderr (lossy UTF-8), bounded like [`ShellOutcome::stdout`].
    pub stderr: String,
    /// Process exit code, `None` when the process was killed on timeout (or
    /// died by signal on Unix).
    pub exit_code: Option<i32>,
    /// `true` when the wall-clock timeout elapsed and the child was killed.
    pub timed_out: bool,
}

/// Decompose `command` into `(program, args)` for the platform shell:
/// `cmd /d /s /c` on Windows, `sh -c` elsewhere.
pub fn os_shell_argv(command: &str) -> (&'static str, Vec<String>) {
    if cfg!(windows) {
        (
            "cmd",
            vec![
                "/d".to_string(),
                "/s".to_string(),
                "/c".to_string(),
                command.to_string(),
            ],
        )
    } else {
        ("sh", vec!["-c".to_string(), command.to_string()])
    }
}

/// Build a [`Command`] running `command` under the platform shell in `cwd`
/// with stdin nulled, `kill_on_drop` armed, and the command in its own
/// process group (Unix). stdout/stderr are left unset so callers can wire
/// their own pipe pairs.
pub fn shell_command(command: &str, cwd: &Path) -> Command {
    #[cfg(windows)]
    let mut cmd = Command::new("cmd");
    #[cfg(not(windows))]
    let mut cmd = Command::new("sh");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // `raw_arg` hands the command to `cmd /d /s /c "..."` byte-for-byte:
        // MSVCRT `\"` mangling would corrupt assertions containing quotes,
        // `&&` or `|`. `/s` strips exactly the outer quotes we add.
        cmd.as_std_mut()
            .raw_arg(format!("/d /s /c \"{command}\""))
            .creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    }
    #[cfg(not(windows))]
    {
        cmd.args(["-c", command]);
    }
    cmd.current_dir(cwd).stdin(Stdio::null()).kill_on_drop(true);
    #[cfg(unix)]
    {
        // Own process group: the timeout kill can then signal the whole
        // `sh -c` tree (negative PID) instead of only the shell itself.
        cmd.as_std_mut().process_group(0);
    }
    cmd
}

/// Run `command` under the platform shell inside `cwd`, hard-bounded by
/// `timeout`. On timeout the whole process tree is killed (bounded
/// `taskkill /T /F` / negative-group `kill`, then the direct child kill) and
/// residual pipes are collected under [`PIPE_DRAIN_TIMEOUT`] with capture
/// capped at [`MAX_CAPTURE_BYTES`]; a grandchild that keeps a pipe open past
/// that bound only truncates captured output — never the caller.
pub async fn run_shell_bounded(
    command: &str,
    cwd: &Path,
    timeout: Duration,
) -> std::io::Result<ShellOutcome> {
    // Plain OS pipes (not tokio's piped stdio): the read ends are drained on
    // detached OS threads with blocking reads, so no tokio-registered I/O
    // handle can ever be pinned by a lingering grandchild.
    let (stdout_read, stdout_write) = std::io::pipe()?;
    let (stderr_read, stderr_write) = std::io::pipe()?;

    let mut child = {
        let mut cmd = shell_command(command, cwd);
        cmd.stdout(Stdio::from(stdout_write))
            .stderr(Stdio::from(stderr_write));
        cmd.spawn()?
    };
    // `cmd` (holding the parent's write-end duplicates) is dropped here so
    // EOF propagates once the child — and any handle-inheriting grandchild —
    // closes its copies.

    let stdout_rx = spawn_drain(stdout_read);
    let stderr_rx = spawn_drain(stderr_read);

    let mut timed_out = false;
    let exit_status = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(status) => Some(status?),
        Err(_elapsed) => {
            timed_out = true;
            kill_process_tree(&mut child).await;
            None
        }
    };

    // Bounded drain collection: if a lingering grandchild holds a pipe past
    // the bound we simply proceed with truncated output. The detached drain
    // thread finishes on its own (or dies with the process).
    let (out_bytes, err_bytes) = tokio::join!(
        tokio::time::timeout(PIPE_DRAIN_TIMEOUT, stdout_rx),
        tokio::time::timeout(PIPE_DRAIN_TIMEOUT, stderr_rx),
    );
    let stdout = out_bytes
        .ok()
        .and_then(Result::ok)
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default();
    let stderr = err_bytes
        .ok()
        .and_then(Result::ok)
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default();

    Ok(ShellOutcome {
        stdout,
        stderr,
        exit_code: exit_status.and_then(|s| s.code()),
        timed_out,
    })
}

/// Kill `child` and its **whole process tree**, bounded. Grandchildren of a
/// timed-out command (compilers, dev servers, `ping` under `cmd`) would
/// otherwise survive as orphans holding open pipe handles and `TempDir` file
/// locks. Falls back to the direct bounded child kill regardless.
async fn kill_process_tree(child: &mut tokio::process::Child) {
    if let Some(pid) = child.id() {
        #[cfg(windows)]
        {
            // `/T` takes down children and grandchildren, `/F` forces.
            use std::os::windows::process::CommandExt;
            let mut taskkill = Command::new("taskkill");
            taskkill.args(["/T", "/F", "/PID", &pid.to_string()]);
            taskkill.as_std_mut().creation_flags(0x0800_0000); // CREATE_NO_WINDOW
            let _ =
                tokio::time::timeout(KILL_TREE_TIMEOUT, taskkill.output()).await;
        }
        #[cfg(unix)]
        {
            // Negative PID targets the process group armed by
            // `process_group(0)` at spawn time.
            let _ = tokio::time::timeout(KILL_TREE_TIMEOUT, async {
                let _ = Command::new("kill")
                    .args(["-TERM", &format!("-{pid}")])
                    .output()
                    .await;
            })
            .await;
        }
        #[cfg(not(any(windows, unix)))]
        {
            let _ = pid;
        }
    }
    // Fallback (and final reap): the shell itself, bounded as always.
    let _ = tokio::time::timeout(KILL_TREE_TIMEOUT, child.kill()).await;
    let _ = tokio::time::timeout(KILL_TREE_TIMEOUT, child.wait()).await;
}

/// Detach an OS thread that drains `pipe` to EOF and delivers the bytes via
/// the returned one-shot. Blocking on a plain std handle never pins tokio
/// I/O resources; if EOF never comes (orphaned grandchild), the thread
/// finishes when the pipe closes or the process exits. Capture is capped at
/// [`MAX_CAPTURE_BYTES`]; anything beyond the cap keeps draining (so writers
/// never block on a full pipe) but is discarded.
fn spawn_drain<R: Read + Send + 'static>(mut pipe: R) -> tokio::sync::oneshot::Receiver<Vec<u8>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    // If thread spawning fails, the closure (holding `tx`) is dropped and the
    // receiver errors immediately => caller sees empty output.
    let _ = std::thread::Builder::new()
        .name("athena-eval-pipe-drain".to_string())
        .spawn(move || {
            let mut captured = Vec::with_capacity(MAX_CAPTURE_BYTES.min(64 * 1024));
            let mut chunk = [0u8; 8192];
            loop {
                match pipe.read(&mut chunk) {
                    Ok(0) => break, // EOF
                    Ok(n) => {
                        if captured.len() < MAX_CAPTURE_BYTES {
                            let take = n.min(MAX_CAPTURE_BYTES - captured.len());
                            captured.extend_from_slice(&chunk[..take]);
                        }
                        // Past the cap: keep reading, discard the bytes.
                    }
                    Err(_) => break,
                }
            }
            let _ = tx.send(captured);
        });
    rx
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_cwd() -> std::path::PathBuf {
        std::env::temp_dir()
    }

    #[tokio::test]
    async fn echo_command_succeeds() {
        let outcome = run_shell_bounded("echo hello-athena", &temp_cwd(), Duration::from_secs(15))
            .await
            .expect("spawn must succeed");
        assert!(!outcome.timed_out);
        assert_eq!(outcome.exit_code, Some(0));
        assert!(
            outcome.stdout.trim().contains("hello-athena"),
            "stdout was: {:?}",
            outcome.stdout
        );
    }

    #[tokio::test]
    async fn failing_exit_code_is_reported() {
        let command = if cfg!(windows) { "exit /b 3" } else { "exit 3" };
        let outcome = run_shell_bounded(command, &temp_cwd(), Duration::from_secs(15))
            .await
            .expect("spawn must succeed");
        assert!(!outcome.timed_out);
        assert_eq!(outcome.exit_code, Some(3));
    }

    #[tokio::test]
    async fn hung_command_is_killed_by_timeout() {
        // A command that would run far longer than the timeout bound. On
        // Windows the killed `cmd` leaves a surviving `ping` grandchild that
        // inherits the stderr pipe — exactly the drain-truncation path.
        let command = if cfg!(windows) {
            "ping -n 120 127.0.0.1 > nul"
        } else {
            "sleep 120"
        };
        let started = std::time::Instant::now();
        let outcome = run_shell_bounded(command, &temp_cwd(), Duration::from_millis(800))
            .await
            .expect("spawn must succeed");
        let elapsed = started.elapsed();
        assert!(outcome.timed_out, "hung command must be reported as timed out");
        assert_eq!(outcome.exit_code, None);
        // Must return promptly after the 800ms bound, not after 120s.
        assert!(
            elapsed < Duration::from_secs(15),
            "bounded kill took too long: {elapsed:?}"
        );
    }

    #[cfg(windows)]
    async fn wait_for_ping_marker(marker: &str, want_alive: bool) -> bool {
        // One PowerShell process polls WMI internally (no re-spawn per poll),
        // looking for a ping.exe whose command line carries the unique
        // TEST-NET-3 marker IP — invisible to other concurrent suites' pings.
        let (cmp, ok_tag, miss_tag) =
            if want_alive { ("-ge 1", "FOUND", "MISSING") } else { ("-eq 0", "GONE", "STILL-ALIVE") };
        let script = format!(
            r#"for ($i=0; $i -lt 40; $i++) {{ $c = (Get-CimInstance Win32_Process -Filter 'Name=''ping.exe''' | Where-Object {{ $PSItem.CommandLine -like '*{marker}*' }} | Measure-Object).Count; if ($c {cmp}) {{ Write-Output {ok_tag}; exit 0 }}; Start-Sleep -Milliseconds 300 }}; Write-Output {miss_tag}; exit 1"#
        );
        let command = format!("powershell -NoProfile -Command \"{script}\"");
        match run_shell_bounded(&command, &temp_cwd(), Duration::from_secs(45)).await {
            Ok(outcome) => outcome.stdout.contains(ok_tag),
            Err(_) => false,
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn timeout_kills_the_whole_process_tree() {
        // `ping` is a GRANDCHILD (cmd -> ping). The unique marker IP makes
        // only this test's process visible to the WMI query, however many
        // sibling suites spawn their own pings concurrently.
        let marker = format!("198.51.100.{}", (std::process::id() % 253) + 1);
        let command = format!("ping -n 120 -w 500 {marker} > nul");
        let cwd = temp_cwd();
        let command_for_task = command.clone();
        // 5s bound: the ping must stay alive long enough for the WMI
        // pre-check (whose polls start ~1s after spawn) to observe it, while
        // remaining far below the 120-attempt (~2min) ping runtime.
        let run = tokio::spawn(async move {
            run_shell_bounded(&command_for_task, &cwd, Duration::from_secs(5)).await
        });

        // Pre-check: the grandchild must actually be running — this
        // validates the marker query itself, so the post-kill zero cannot be
        // a false pass from a broken query.
        assert!(
            wait_for_ping_marker(&marker, true).await,
            "grandchild ping never showed up in the process list"
        );

        let outcome = run.await.expect("task").expect("spawn must succeed");
        assert!(outcome.timed_out);

        // The tree kill must take the grandchild down too.
        assert!(
            wait_for_ping_marker(&marker, false).await,
            "grandchild `{marker}` survived the process-tree kill"
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_shell_preserves_inner_quotes_and_operators() {
        // MSVCRT arg quoting would corrupt this into `\"A` + a bare `&&`
        // separator; `raw_arg` must deliver it to `cmd` byte-for-byte so the
        // whole quoted string is echoed and the exit code stays 0.
        let command = r#"echo "A && B | C""#;
        let outcome = run_shell_bounded(command, &temp_cwd(), Duration::from_secs(15))
            .await
            .expect("spawn must succeed");
        assert_eq!(
            outcome.exit_code,
            Some(0),
            "stdout: {:?} stderr: {:?}",
            outcome.stdout,
            outcome.stderr
        );
        let flat: String = outcome
            .stdout
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            flat.contains("A && B | C"),
            "quoted payload was mangled: {:?}",
            outcome.stdout
        );
    }

    #[tokio::test]
    async fn pipe_drain_capture_is_capped() {
        // Produce 8 MiB on stdout; capture must stop at MAX_CAPTURE_BYTES
        // while the drain keeps consuming to EOF (exit code stays clean).
        let total = 8 * 1024 * 1024usize;
        let command = if cfg!(windows) {
            format!(
                "powershell -NoProfile -Command \"[Console]::Out.Write(('x' * 8192) * {shards})\"",
                shards = total / 8192
            )
        } else {
            format!("yes x | head -c {total}")
        };
        let outcome = run_shell_bounded(&command, &temp_cwd(), Duration::from_secs(60))
            .await
            .expect("spawn must succeed");
        assert!(!outcome.timed_out, "bounded drain must not stall the caller");
        assert_eq!(
            outcome.exit_code,
            Some(0),
            "stderr: {:?}",
            outcome.stderr
        );
        assert_eq!(
            outcome.stdout.len(),
            MAX_CAPTURE_BYTES,
            "capture must be capped at MAX_CAPTURE_BYTES"
        );
    }

    #[tokio::test]
    async fn missing_cwd_is_an_io_error() {
        // Local (non-network) missing path: unreachable drive letters can
        // block on network I/O timeouts on Windows, so avoid them here.
        let bogus = if cfg!(windows) {
            std::path::PathBuf::from(r"C:\definitely\missing\athena-eval-cwd")
        } else {
            std::path::PathBuf::from("/definitely/missing/athena-eval-cwd")
        };
        let result = run_shell_bounded("echo hi", &bogus, Duration::from_secs(5)).await;
        assert!(result.is_err(), "spawning in a missing cwd must error");
    }

    #[tokio::test]
    async fn stdin_is_never_a_tty() {
        // `more` (Windows) / `cat` (Unix) would block forever reading stdin if
        // it were inherited; with stdin nulled they must exit immediately.
        let command = if cfg!(windows) { "more" } else { "cat" };
        let outcome = run_shell_bounded(command, &temp_cwd(), Duration::from_secs(10))
            .await
            .expect("spawn must succeed");
        assert!(!outcome.timed_out, "stdin must be nulled so readers hit EOF");
    }
}
