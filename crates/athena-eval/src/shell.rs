//! Bounded, sandbox-friendly OS shell execution helpers.
//!
//! Every command spawned by the eval harness goes through [`run_shell_bounded`]:
//!
//! * stdin is `Stdio::null()` so prompts can never hang the child;
//! * the process kill is bounded with `tokio::time::timeout`;
//! * post-EOF pipe drains are **bounded** and performed on detached OS
//!   threads, so an orphaned grandchild (e.g. a `ping` surviving its killed
//!   `cmd` parent on Windows) can neither stall a grader command nor pin a
//!   tokio IOCP handle past runtime shutdown.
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

/// Outcome of one bounded shell invocation.
#[derive(Debug, Clone)]
pub struct ShellOutcome {
    /// Raw stdout (lossy UTF-8). Truncated if the drain hit
    /// [`PIPE_DRAIN_TIMEOUT`] (e.g. an orphaned grandchild holds the pipe).
    pub stdout: String,
    /// Raw stderr (lossy UTF-8).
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
/// with stdin nulled and `kill_on_drop` armed. stdout/stderr are left unset
/// so callers can wire their own pipe pairs.
pub fn shell_command(command: &str, cwd: &Path) -> Command {
    let (program, args) = os_shell_argv(command);
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    // CREATE_NO_WINDOW: never flash a console on headless Windows hosts.
    cmd.creation_flags(0x0800_0000);
    cmd
}

/// Run `command` under the platform shell inside `cwd`, hard-bounded by
/// `timeout`. On timeout the child is killed (bounded) and residual pipes are
/// collected under [`PIPE_DRAIN_TIMEOUT`]; a grandchild that keeps a pipe
/// open past that bound only truncates captured output — never the caller.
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
            // Bounded kill: never assume kill()/reap() return instantly.
            let _ = tokio::time::timeout(Duration::from_secs(2), child.kill()).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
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

/// Detach an OS thread that drains `pipe` to EOF and delivers the bytes via
/// the returned one-shot. Blocking on a plain std handle never pins tokio
/// I/O resources; if EOF never comes (orphaned grandchild), the thread
/// finishes when the pipe closes or the process exits.
fn spawn_drain<R: Read + Send + 'static>(mut pipe: R) -> tokio::sync::oneshot::Receiver<Vec<u8>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    // If thread spawning fails, the closure (holding `tx`) is dropped and the
    // receiver errors immediately => caller sees empty output.
    let _ = std::thread::Builder::new()
        .name("athena-eval-pipe-drain".to_string())
        .spawn(move || {
            let mut buf = Vec::new();
            let _ = pipe.read_to_end(&mut buf);
            let _ = tx.send(buf);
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
