use std::{io::Write, path::Path, process::Command, sync::Arc, time::Duration};

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, EditStrategy, SandboxMode, Tool,
    ToolExecutionContext, ToolsetProvider,
};
use athena_tools::{shell::SHELL_RESULT_LIMIT, AthenaToolset};
use serde_json::json;

struct Deny;
#[async_trait]
impl ApprovalGate for Deny {
    async fn request_approval(&self, _: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::Deny { feedback: None })
    }
}
fn context(cwd: &Path) -> ToolExecutionContext {
    context_for(cwd, "foreground-test")
}
fn context_for(cwd: &Path, session_id: &str) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: session_id.into(),
        cwd: cwd.into(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Bypass,
        edit_strategy: EditStrategy::Hashline,
        approval_gate: Arc::new(Deny),
    }
}
async fn shell() -> Arc<dyn Tool> {
    AthenaToolset::new()
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|tool| tool.schema().name == "shell")
        .unwrap()
}
fn fixture_command(case: &str) -> String {
    let exe = std::env::current_exe().unwrap();
    let exe = exe.to_str().unwrap();
    if cfg!(windows) {
        format!("$env:ATHENA_FOREGROUND_FIXTURE='{case}'; & '{}' --exact foreground_shell_process_fixture --nocapture; exit $LASTEXITCODE", exe.replace('\'', "''"))
    } else {
        format!("ATHENA_FOREGROUND_FIXTURE='{case}' '{}' --exact foreground_shell_process_fixture --nocapture", exe.replace('\'', "'\"'\"'"))
    }
}

/// Child process fixture runs through the registered shell, without relying on
/// optional Python, shell-specific output encodings, or installed SDKs.
#[test]
fn foreground_shell_process_fixture() {
    match std::env::var("ATHENA_FOREGROUND_FIXTURE").as_deref() {
        Ok("flood") => {
            let writer = |mut stream: Box<dyn Write + Send>, byte| {
                let bytes = vec![byte; 8192];
                for _ in 0..512 {
                    stream.write_all(&bytes).unwrap();
                }
                stream.flush().unwrap();
            };
            let stdout = std::thread::spawn(move || writer(Box::new(std::io::stdout()), b'x'));
            let stderr = std::thread::spawn(move || writer(Box::new(std::io::stderr()), b'y'));
            stdout.join().unwrap();
            stderr.join().unwrap();
            std::process::exit(7);
        }
        Ok("tree_parent") => {
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "foreground_shell_process_fixture", "--nocapture"])
                .env("ATHENA_FOREGROUND_FIXTURE", "tree_child")
                .spawn()
                .unwrap();
            std::fs::write("child-pid", child.id().to_string()).unwrap();
            child.wait().unwrap();
        }
        Ok("tree_detach") => {
            // The fixture deliberately leaves its child running detached.
            #[allow(clippy::zombie_processes)]
            let _child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "foreground_shell_process_fixture", "--nocapture"])
                .env("ATHENA_FOREGROUND_FIXTURE", "tree_child")
                .spawn()
                .unwrap();
            std::fs::write("child-pid", _child.id().to_string()).unwrap();
        }
        Ok("background_flood") => {
            let mut stdout = std::io::stdout().lock();
            let bytes = vec![b'x'; 8192];
            for _ in 0..64 {
                stdout.write_all(&bytes).unwrap();
            }
            stdout.write_all(b"OWNER-FINAL-MARKER\n").unwrap();
            stdout.flush().unwrap();
            let mut stderr = std::io::stderr().lock();
            for _ in 0..64 {
                stderr.write_all(&bytes).unwrap();
            }
            stderr.write_all(b"OWNER-FINAL-STDERR-MARKER\n").unwrap();
            stderr.flush().unwrap();
        }
        Ok("tree_child") => {
            std::fs::write("child-ready", b"ready").unwrap();
            println!("started before timeout");
            std::io::stdout().flush().unwrap();
            std::thread::sleep(Duration::from_secs(60));
            std::fs::write("child-survived", b"bad").unwrap();
        }
        _ => {}
    }
}

#[tokio::test]
async fn registered_shell_reports_zero_and_misleading_exit_seven() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(dir.path());
    let tool = shell().await;
    for code in [0, 7] {
        let command = if cfg!(windows) {
            format!("Write-Output 'all tests passed'; exit {code}")
        } else {
            format!("printf 'all tests passed\n'; exit {code}")
        };
        let result = tool
            .execute(json!({"command":command}), &ctx)
            .await
            .unwrap();
        assert_eq!(result.is_error, code != 0);
        assert_eq!(result.metadata["exit_code"], code);
        assert_eq!(result.metadata["success"], code == 0);
        assert_eq!(result.metadata["status"], "exited");
        assert_eq!(result.metadata["command"], command);
        assert!(result.output.contains("all tests passed"));
        assert!(result.output.ends_with(&format!("exit_code: {code}]\n")));
    }
}

#[tokio::test]
async fn registered_shell_bounds_both_captures_and_keeps_exit_status() {
    let dir = tempfile::tempdir().unwrap();
    let result = shell()
        .await
        .execute(
            json!({"command":fixture_command("flood"),"timeout_ms":15000}),
            &context(dir.path()),
        )
        .await
        .unwrap();
    assert!(result.is_error);
    assert_eq!(result.metadata["exit_code"], 7);
    assert_eq!(result.metadata["output_complete"], true);
    assert!(result.output.len() <= SHELL_RESULT_LIMIT);
    assert!(result.output.ends_with("exit_code: 7]\n"));
    for stream in ["stdout", "stderr"] {
        assert!(
            result.metadata[&format!("{stream}_bytes")]
                .as_u64()
                .unwrap()
                >= 4 * 1024 * 1024
        );
        assert_eq!(
            result.metadata[&format!("{stream}_retained_bytes")],
            256 * 1024
        );
    }
}

async fn wait_ready(path: &Path) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !path.join("child-ready").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("child became ready");
}
async fn assert_child_stopped(path: &Path) {
    let pid = std::fs::read_to_string(path.join("child-pid")).unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let running = if cfg!(windows) {
                let output = Command::new("tasklist")
                    .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
                    .output()
                    .unwrap();
                String::from_utf8_lossy(&output.stdout).contains(&format!("\"{pid}\""))
            } else {
                Command::new("kill")
                    .args(["-0", &pid])
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status()
                    .unwrap()
                    .success()
            };
            if !running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("descendant process was killed");
    assert!(!path.join("child-survived").exists());
}

#[tokio::test]
async fn registered_shell_timeout_retains_output_and_kills_descendants() {
    let dir = tempfile::tempdir().unwrap();
    let result = shell()
        .await
        .execute(
            json!({"command":fixture_command("tree_parent"),"timeout_ms":3000}),
            &context(dir.path()),
        )
        .await
        .unwrap();
    assert!(result.is_error);
    assert_eq!(result.metadata["timed_out"], true);
    assert_eq!(result.metadata["status"], "timed_out");
    assert!(result.output.contains("started before timeout"));
    assert!(result
        .output
        .contains("process status: timed out; exit_code:"));
    assert_child_stopped(dir.path()).await;
}

#[tokio::test]
async fn registered_shell_kills_descendants_that_retain_pipes_after_parent_exit() {
    let dir = tempfile::tempdir().unwrap();
    let result = shell()
        .await
        .execute(
            json!({"command":fixture_command("tree_detach"),"timeout_ms":15000}),
            &context(dir.path()),
        )
        .await
        .unwrap();
    assert!(result.is_error);
    assert_eq!(result.metadata["timed_out"], false);
    assert_eq!(result.metadata["status"], "pipe_drain_failed");
    assert_eq!(result.metadata["output_complete"], false);
    assert_child_stopped(dir.path()).await;
}

#[tokio::test]
async fn dropping_registered_shell_execution_kills_descendants() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(dir.path());
    let tool = shell().await;
    let execution = tokio::spawn(async move {
        tool.execute(
            json!({"command":fixture_command("tree_parent"),"timeout_ms":60000}),
            &ctx,
        )
        .await
    });
    wait_ready(dir.path()).await;
    execution.abort();
    assert!(execution.await.unwrap_err().is_cancelled());
    assert_child_stopped(dir.path()).await;
}

#[tokio::test]
async fn registered_shell_still_requires_approval_before_execution() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = context(dir.path());
    ctx.sandbox_mode = SandboxMode::Restricted;
    let command = if cfg!(windows) {
        "Set-Content denied.txt bad"
    } else {
        "printf bad > denied.txt"
    };
    let error = shell()
        .await
        .execute(json!({"command":command}), &ctx)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("command denied"));
    assert!(!dir.path().join("denied.txt").exists());
}

#[tokio::test]
async fn background_registered_tools_are_owned_by_the_session_and_finalize_bounded_output() {
    let dir = tempfile::tempdir().unwrap();
    let toolset = AthenaToolset::new();
    let tool = |name: &str| {
        toolset
            .tools_for_strategy(EditStrategy::Hashline)
            .into_iter()
            .find(|tool| tool.schema().name == name)
            .unwrap()
    };
    let shell = tool("shell");
    let shell_output = tool("shell_output");
    let shell_kill = tool("shell_kill");
    let owner = context_for(dir.path(), "session-owner");
    let other = context_for(dir.path(), "session-other");
    let command = if cfg!(windows) {
        "Write-Output owner-ready; Start-Sleep -Seconds 30"
    } else {
        "printf 'owner-ready\\n'; sleep 30"
    };
    let started = shell
        .execute(json!({"command": command, "background": true}), &owner)
        .await
        .unwrap();
    let task: serde_json::Value = serde_json::from_str(&started.output).unwrap();
    let task_id = task["task_id"].as_str().unwrap().to_owned();
    let other_started = shell
        .execute(
            json!({"command": command.replace("owner-ready", "other-ready"), "background": true}),
            &other,
        )
        .await
        .unwrap();
    let other_task: serde_json::Value = serde_json::from_str(&other_started.output).unwrap();
    let other_id = other_task["task_id"].as_str().unwrap().to_owned();

    for (id, wrong_session) in [(&task_id, &other), (&other_id, &owner)] {
        let denied_output = shell_output
            .execute(json!({"task_id": id}), wrong_session)
            .await
            .unwrap_err();
        assert!(denied_output.to_string().contains("unknown task_id"));
        let denied_kill = shell_kill
            .execute(json!({"task_id": id}), wrong_session)
            .await
            .unwrap_err();
        assert!(denied_kill.to_string().contains("unknown task_id"));
    }
    for session in [&owner, &other] {
        for tool in [&shell_output, &shell_kill] {
            let guessed = tool
                .execute(json!({"task_id": "stale-or-guessed-id"}), session)
                .await
                .unwrap_err();
            assert!(guessed.to_string().contains("unknown task_id"));
        }
    }
    for (id, session) in [(&task_id, &owner), (&other_id, &other)] {
        let output = shell_output
            .execute(json!({"task_id": id}), session)
            .await
            .unwrap();
        let state: serde_json::Value = serde_json::from_str(&output.output).unwrap();
        assert_eq!(
            state["status"], "running",
            "unauthorized stop affected owner"
        );
    }
    let other_stopped = shell_kill
        .execute(json!({"task_id": other_id}), &other)
        .await
        .unwrap();
    let other_stopped: serde_json::Value = serde_json::from_str(&other_stopped.output).unwrap();
    assert_eq!(other_stopped["status"], "killed");

    let mut ready_output = shell_output
        .execute(json!({"task_id": task_id}), &owner)
        .await
        .unwrap();
    for _ in 0..50 {
        if ready_output.output.contains("owner-ready") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        ready_output = shell_output
            .execute(json!({"task_id": task_id}), &owner)
            .await
            .unwrap();
    }
    assert!(ready_output.output.contains("owner-ready"));

    let (read_result, stop_result) = tokio::join!(
        shell_output.execute(json!({"task_id": task_id}), &owner),
        shell_kill.execute(json!({"task_id": task_id}), &owner),
    );
    let read_result = read_result.unwrap();
    let stop_result = stop_result.unwrap();
    assert!(
        read_result.output.contains("owner-ready") || stop_result.output.contains("owner-ready")
    );
    assert!(stop_result.output.contains("killed") || stop_result.output.contains("failed"));

    let mut final_output = shell_output
        .execute(json!({"task_id": task_id}), &owner)
        .await
        .unwrap();
    for _ in 0..50 {
        if final_output.output.contains("\"status\":\"killed\"")
            || final_output.output.contains("\"status\":\"failed\"")
            || final_output.output.contains("\"status\":\"completed\"")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        final_output = shell_output
            .execute(json!({"task_id": task_id}), &owner)
            .await
            .unwrap();
    }
    let final_json: serde_json::Value = serde_json::from_str(&final_output.output).unwrap();
    assert_ne!(final_json["status"], "running");
    assert!(final_json["stdout"].as_str().unwrap().len() <= 256 * 1024);

    let repeated = shell_kill
        .execute(json!({"task_id": task_id}), &owner)
        .await
        .unwrap();
    let repeated_json: serde_json::Value = serde_json::from_str(&repeated.output).unwrap();
    assert_eq!(repeated_json, final_json);

    let flood_command = fixture_command("background_flood");
    let flood_started = shell
        .execute(
            json!({"command": flood_command, "background": true}),
            &owner,
        )
        .await
        .unwrap();
    let flood_task: serde_json::Value = serde_json::from_str(&flood_started.output).unwrap();
    let flood_id = flood_task["task_id"].as_str().unwrap();
    let mut bounded_final = shell_output
        .execute(json!({"task_id": flood_id}), &owner)
        .await
        .unwrap();
    for _ in 0..100 {
        let final_json: serde_json::Value = serde_json::from_str(&bounded_final.output).unwrap();
        if final_json["status"] != "running" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        bounded_final = shell_output
            .execute(json!({"task_id": flood_id}), &owner)
            .await
            .unwrap();
    }
    let bounded_json: serde_json::Value = serde_json::from_str(&bounded_final.output).unwrap();
    assert_eq!(bounded_json["status"], "completed");
    let bounded_stdout = bounded_json["stdout"].as_str().unwrap();
    assert!(bounded_stdout.len() <= 256 * 1024);
    assert!(bounded_stdout.contains("OWNER-FINAL-MARKER"));
    let bounded_stderr = bounded_json["stderr"].as_str().unwrap();
    assert!(bounded_stderr.len() <= 256 * 1024);
    assert!(bounded_stderr.contains("OWNER-FINAL-STDERR-MARKER"));
}

#[tokio::test]
async fn registered_background_tools_reject_evicted_stale_ids() {
    let dir = tempfile::tempdir().unwrap();
    let toolset = AthenaToolset::new();
    let shell = toolset
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|tool| tool.schema().name == "shell")
        .unwrap();
    let shell_output = toolset
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|tool| tool.schema().name == "shell_output")
        .unwrap();
    let shell_kill = toolset
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|tool| tool.schema().name == "shell_kill")
        .unwrap();
    let owner = context_for(dir.path(), "stale-owner");
    let other = context_for(dir.path(), "stale-other");
    let command = "exit 0";
    let mut ids = Vec::new();
    for _ in 0..65 {
        let started = shell
            .execute(json!({"command":command,"background":true}), &owner)
            .await
            .unwrap();
        let task: serde_json::Value = serde_json::from_str(&started.output).unwrap();
        let id = task["task_id"].as_str().unwrap().to_owned();
        let mut completed = false;
        for _ in 0..100 {
            let output = shell_output
                .execute(json!({"task_id":id}), &owner)
                .await
                .unwrap();
            let state: serde_json::Value = serde_json::from_str(&output.output).unwrap();
            if state["status"] != "running" {
                completed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(completed, "task did not finish: {id}");
        ids.push(id);
    }
    let mut stale_ids = Vec::new();
    for id in ids {
        if shell_output
            .execute(json!({"task_id":id}), &owner)
            .await
            .is_err()
        {
            stale_ids.push(id);
        }
    }
    assert!(!stale_ids.is_empty(), "no evicted task ID became stale");
    for id in stale_ids {
        for session in [&owner, &other] {
            for tool in [&shell_output, &shell_kill] {
                let error = tool
                    .execute(json!({"task_id": id}), session)
                    .await
                    .unwrap_err();
                assert!(error.to_string().contains("unknown task_id"));
            }
        }
    }
}
