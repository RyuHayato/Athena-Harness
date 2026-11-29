use super::*;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, EditStrategy, SandboxMode,
    ToolExecutionContext,
};
use std::{path::Path, sync::Arc};
struct Allow;
#[async_trait]
impl ApprovalGate for Allow {
    async fn request_approval(&self, _: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::AllowOnce)
    }
}
fn ctx(cwd: &Path) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: "test".into(),
        cwd: cwd.into(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::Hashline,
        approval_gate: Arc::new(Allow),
    }
}
#[test]
fn hashline_rejects_stale_anchor_with_neighborhood_and_preserves_crlf() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("x");
    std::fs::write(&p, "a\r\nb\r\nc\r\n").unwrap();
    let e = edit::hashline::HashEdit {
        kind: edit::hashline::HashEditKind::ReplaceRange,
        start_line: 2,
        start_hash: "00".into(),
        end_line: None,
        end_hash: None,
        replacement: "z".into(),
    };
    let error = edit::hashline::apply_hashline_edits(&p, &[e]).unwrap_err();
    assert!(
        matches!(error,AthenaError::StaleEditHash{line:2,neighborhood,..} if neighborhood.contains("1:")&&neighborhood.contains("3:"))
    );
    let e = edit::hashline::HashEdit {
        kind: edit::hashline::HashEditKind::ReplaceRange,
        start_line: 2,
        start_hash: edit::read_file::line_hash("b"),
        end_line: None,
        end_hash: None,
        replacement: "z".into(),
    };
    edit::hashline::apply_hashline_edits(&p, &[e]).unwrap();
    assert_eq!(std::fs::read(&p).unwrap(), b"a\r\nz\r\nc\r\n");
}
#[test]
fn patch_applies_multi_hunk_add_move_and_delete() {
    let d = tempfile::tempdir().unwrap();
    let r = d.path();
    std::fs::write(r.join("a.txt"), "one\ntwo\nthree\n").unwrap();
    std::fs::write(r.join("gone.txt"), "bye\n").unwrap();
    let p="*** Begin Patch\n*** Add File: new.txt\n+hello\n*** Update File: a.txt\n@@\n one\n-two\n+TWO\n@@\n three\n+four\n*** Move to: moved.txt\n*** Delete File: gone.txt\n*** End Patch";
    edit::apply_patch::apply_patch(r, p).unwrap();
    assert_eq!(
        std::fs::read_to_string(r.join("moved.txt")).unwrap(),
        "one\nTWO\nthree\nfour\n"
    );
    assert_eq!(
        std::fs::read_to_string(r.join("new.txt")).unwrap(),
        "hello\n"
    );
    assert!(!r.join("gone.txt").exists());
    assert!(!r.join("a.txt").exists());
}
#[test]
fn patch_failure_does_not_partially_write_earlier_directives() {
    let d = tempfile::tempdir().unwrap();
    let r = d.path();
    std::fs::write(r.join("existing.txt"), "original\n").unwrap();
    let patch = "*** Begin Patch\n*** Add File: new.txt\n+added\n*** Update File: existing.txt\n@@\n missing\n+changed\n*** End Patch";
    assert!(edit::apply_patch::apply_patch(r, patch).is_err());
    assert_eq!(
        std::fs::read_to_string(r.join("existing.txt")).unwrap(),
        "original\n"
    );
    assert!(!r.join("new.txt").exists());
}
#[test]
fn repo_map_includes_exported_types_and_go_functions() {
    let d = tempfile::tempdir().unwrap();
    std::fs::write(
        d.path().join("api.ts"),
        "export interface User { id: string }\n",
    )
    .unwrap();
    std::fs::write(d.path().join("main.go"), "func RunServer() {}\n").unwrap();
    let map = repomap::generate_repo_map(d.path(), 1000);
    assert!(map.contains("export interface User"));
    assert!(map.contains("func RunServer"));
}
#[test]
fn str_replace_rejects_ambiguity_with_exact_lines() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("f");
    std::fs::write(&p, "x\na\nx\n").unwrap();
    let e = edit::str_replace::str_replace(&p, "x", "y").unwrap_err();
    assert!(e.to_string().contains("[1, 3]"));
}
#[tokio::test]
async fn shell_timeout_and_bounded_inherited_pipe_drain() {
    let d = tempfile::tempdir().unwrap();
    let c = ctx(d.path());
    #[cfg(unix)]
    let command = "sleep 2";
    #[cfg(windows)]
    let command = "Start-Sleep -Seconds 2";
    assert!(shell::run_shell(command, 30, &c).await.is_err());
    #[cfg(unix)]
    {
        let start = std::time::Instant::now();
        assert!(shell::run_shell("sleep 2 & echo done", 1000, &c)
            .await
            .unwrap_err()
            .to_string()
            .contains("pipe drain timed out"));
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
    }
}
#[test]
fn shell_classifier_approves_destructive_mutations_and_sanitizes_prefixes() {
    for command in [
        "rm -f report.txt",
        "rmdir old-dir",
        "Remove-Item -Recurse cache",
        "Clear-Content output.log",
        "mv output.log archived.log",
        "git checkout -- src/lib.rs",
        "git restore src/lib.rs",
        "git reset --soft HEAD~1",
        "git clean -fd",
        "git worktree remove workers/agent1",
    ] {
        assert!(shell::classify_command(command).0, "{command}");
        if let Some(prefix) = shell::classify_command(command).1 {
            assert!(prefix
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || " _-.\\/:".contains(ch)));
        }
    }
    let (destructive, prefix) = shell::classify_command("cargo test --locked; rm -rf build");
    assert!(destructive);
    assert_eq!(prefix.as_deref(), Some("cargo test"));
    assert!(prefix
        .unwrap()
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || " _-.\\/:".contains(ch)));
    assert!(shell::classify_command("echo $(whoami)").0 == false);
}
#[tokio::test]
async fn shell_command_substitution_requires_approval_with_clean_prefix_candidate() {
    use std::sync::Arc;
    struct Capture(Arc<tokio::sync::Mutex<Vec<ApprovalRequest>>>);
    #[async_trait]
    impl ApprovalGate for Capture {
        async fn request_approval(
            &self,
            request: ApprovalRequest,
        ) -> Result<ApprovalDecision, AthenaError> {
            self.0.lock().await.push(request);
            Ok(ApprovalDecision::AllowOnce)
        }
    }
    let d = tempfile::tempdir().unwrap();
    let requests = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let mut context = ctx(d.path());
    context.approval_gate = Arc::new(Capture(requests.clone()));
    #[cfg(unix)]
    let command = "printf '%s' \"$(printf ok)\"";
    #[cfg(windows)]
    let command = "Write-Output $(1)";
    let _ = shell::run_shell(command, 2000, &context).await;
    let requests = requests.lock().await;
    assert_eq!(requests.len(), 1);
    let prefix = requests[0].prefix_rule_candidate.as_deref().unwrap();
    assert!(prefix
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || " _-.\\/:".contains(ch)));
}
#[tokio::test]
async fn shadow_restore_does_not_touch_users_git() {
    let d = tempfile::tempdir().unwrap();
    let r = d.path();
    let init = std::process::Command::new("git")
        .current_dir(r)
        .args(["init", "-q"])
        .status()
        .unwrap();
    assert!(init.success());
    std::fs::write(r.join("file"), "before").unwrap();
    let add = std::process::Command::new("git")
        .current_dir(r)
        .args(["add", "--", "file"])
        .status()
        .unwrap();
    assert!(add.success());
    let head = std::fs::read(r.join(".git/HEAD")).unwrap();
    let index = std::fs::read(r.join(".git/index")).unwrap();
    let sh = shadow_git::ShadowGit::default();
    let sha = sh.snapshot_workspace(r, "before").await.unwrap();
    std::fs::write(r.join("file"), "after").unwrap();
    sh.restore_snapshot(r, &sha).await.unwrap();
    assert_eq!(std::fs::read_to_string(r.join("file")).unwrap(), "before");
    assert_eq!(std::fs::read(r.join(".git/HEAD")).unwrap(), head);
    assert_eq!(std::fs::read(r.join(".git/index")).unwrap(), index);
}
#[tokio::test]
async fn worktree_tools_expose_valid_schemas_and_execute_operations() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.name", "Test User"],
        vec!["config", "user.email", "test@example.invalid"],
    ] {
        assert!(std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .status()
            .unwrap()
            .success());
    }
    std::fs::write(root.join("seed.txt"), "seed\n").unwrap();
    for args in [vec!["add", "seed.txt"], vec!["commit", "-m", "initial"]] {
        assert!(std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .status()
            .unwrap()
            .success());
    }
    let ctx = ctx(root);
    let tools = AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline);
    let get = |name: &str| {
        tools
            .iter()
            .find(|tool| tool.schema().name == name)
            .unwrap()
            .clone()
    };
    for name in [
        "worktree_create",
        "worktree_list",
        "worktree_diff",
        "worktree_prune",
    ] {
        let schema = get(name).schema();
        assert_eq!(schema.input_schema["type"], "object");
    }
    assert_eq!(
        get("worktree_create").schema().input_schema["required"],
        json!(["path", "branch"])
    );
    assert!(get("worktree_create")
        .execute(json!({"path":"workers/agent1","branch":"agent/one"}), &ctx)
        .await
        .unwrap()
        .output
        .contains("Created worktree"));
    assert!(get("worktree_list")
        .execute(json!({}), &ctx)
        .await
        .unwrap()
        .output
        .contains("agent1"));
    assert!(get("worktree_diff")
        .execute(json!({"base":"HEAD","head":"agent/one"}), &ctx)
        .await
        .unwrap()
        .output
        .is_empty());
    assert!(get("worktree_diff")
        .execute(json!({"base":"--output=bad","head":"HEAD"}), &ctx)
        .await
        .is_err());
    get("worktree_prune")
        .execute(json!({}), &ctx)
        .await
        .unwrap();
}
#[test]
fn restricted_read_rejects_path_traversal() {
    let d = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("secret"), "x").unwrap();
    let c = ctx(d.path());
    assert!(
        edit::read_file::read_file(outside.path().join("secret"), &Default::default(), &c).is_err()
    );
}
#[test]
fn ranged_read_streams_past_oversized_unselected_lines() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("large.txt");
    let mut bytes = vec![b'x'; 2_000_000];
    bytes.extend_from_slice(b"\nselected\n");
    std::fs::write(&p, bytes).unwrap();
    let c = ctx(d.path());
    let result = edit::read_file::read_file(
        &p,
        &edit::read_file::ReadFileOptions {
            start_line: Some(2),
            end_line: Some(2),
            max_bytes: 100,
            include_hashes: false,
        },
        &c,
    )
    .unwrap();
    assert!(result.ends_with("selected\n"));
}
#[test]
fn truncator_keeps_output_within_byte_budget_and_preserves_diagnostics() {
    let text = (0..80)
        .map(|i| {
            if i == 40 {
                format!("ERROR: important failure at row {i}\n")
            } else {
                format!("line {i}: ordinary output\n")
            }
        })
        .collect::<String>();
    let out = truncator::smart_truncate(&text, 180);
    assert!(out.len() <= 180);
    assert!(out.contains("omitted") && out.contains("ERROR: important failure"));
    assert!(out.contains("line 0:") && out.contains("line 79:"));
    let unicode = truncator::smart_truncate("🙂🙂🙂🙂🙂", 7);
    assert!(unicode.len() <= 7);
    assert!(truncator::smart_truncate("🙂🙂🙂", 1).len() <= 1);
    assert!(std::str::from_utf8(unicode.as_bytes()).is_ok());
}
