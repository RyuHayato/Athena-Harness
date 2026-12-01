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

#[tokio::test]
async fn research_audited_production_reader_objects_are_confined_and_do_not_write() {
    let dir=tempfile::tempdir().unwrap();let root=dir.path().join("workspace");
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/lib.rs"),"pub fn research_symbol() {}\n").unwrap();
    std::fs::write(dir.path().join("outside"),"forbidden sentinel").unwrap();
    let before=std::fs::read(root.join("src/lib.rs")).unwrap();
    let tools=AthenaToolset::new().research_tools();
    let names:std::collections::BTreeSet<_>=tools.iter().map(|tool|tool.schema().name).collect();
    assert_eq!(names, ["read_file","read_many_files","list_dir","grep_search","glob_search","outline_file","find_references"].into_iter().map(String::from).collect());
    let context=ctx(&root);
    for tool in tools {
        let name=tool.schema().name;
        let args=match name.as_str() {
            "read_file"|"outline_file"=>json!({"path":"src/lib.rs"}),
            "read_many_files"=>json!({"paths":["src/lib.rs"]}),
            "list_dir"=>json!({"path":"."}),
            "grep_search"=>json!({"pattern":"research_symbol"}),
            "glob_search"=>json!({"pattern":"**/*.rs"}),
            "find_references"=>json!({"identifier":"research_symbol"}),
            _=>unreachable!(),
        };
        let output=tool.execute(args.clone(),&context).await.unwrap();
        assert!(!output.is_error,"{name}");assert!(!output.output.contains("forbidden sentinel"));
        let mut escape=args;
        if name=="read_many_files" { escape["paths"]=json!(["../outside"]); }
        else { escape["path"]=json!("../outside"); }
        assert!(tool.execute(escape,&context).await.is_err(),"{name} accepted an out-of-scope path");
    }
    assert_eq!(std::fs::read(root.join("src/lib.rs")).unwrap(),before);
    assert_eq!(std::fs::read_to_string(dir.path().join("outside")).unwrap(),"forbidden sentinel");
    assert_eq!(std::fs::read_dir(&root).unwrap().count(),1);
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
    assert!(!shell::classify_command("echo $(whoami)").0);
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
        .stdin(std::process::Stdio::null())
        .args(["init", "-q"])
        .status()
        .unwrap();
    assert!(init.success());
    std::fs::write(r.join("file"), "before").unwrap();
    let add = std::process::Command::new("git")
        .current_dir(r)
        .stdin(std::process::Stdio::null())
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
            .stdin(std::process::Stdio::null())
            .args(args)
            .status()
            .unwrap()
            .success());
    }
    std::fs::write(root.join("seed.txt"), "seed\n").unwrap();
    for args in [vec!["add", "seed.txt"], vec!["commit", "-m", "initial"]] {
        assert!(std::process::Command::new("git")
            .current_dir(root)
            .stdin(std::process::Stdio::null())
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
        "worktree_apply",
        "worktree_remove",
    ] {
        let schema = get(name).schema();
        assert_eq!(schema.input_schema["type"], "object");
    }
    assert_eq!(
        get("worktree_create").schema().input_schema["required"],
        json!(["path", "branch"])
    );
    assert!(get("worktree_create")
        .execute(
            json!({"path":".athena-worktrees/agent1","branch":"agent/one"}),
            &ctx
        )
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
    let worktree = root.join(".athena-worktrees/agent1");
    std::fs::write(worktree.join("branch.txt"), "from branch\n").unwrap();
    for args in [vec!["add", "branch.txt"], vec!["commit", "-m", "branch"]] {
        assert!(std::process::Command::new("git")
            .current_dir(&worktree)
            .stdin(std::process::Stdio::null())
            .args(args)
            .status()
            .unwrap()
            .success());
    }
    std::fs::write(worktree.join("loose.txt"), "untracked\n").unwrap();
    get("worktree_apply")
        .execute(json!({"path":".athena-worktrees/agent1"}), &ctx)
        .await
        .unwrap();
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
    std::fs::remove_file(worktree.join("loose.txt")).unwrap();
    get("worktree_remove")
        .execute(json!({"path":".athena-worktrees/agent1"}), &ctx)
        .await
        .unwrap();
    assert!(!worktree.exists());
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

#[tokio::test]
async fn hashline_tool_batches_validate_every_anchor_before_atomic_install() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("batch.txt");
    let original = "one\r\ntwo\r\nthree\r\nfour\r\nfive\r\n";
    std::fs::write(&file, original).unwrap();
    let context = ctx(dir.path());
    let tool = AthenaToolset::new()
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|tool| tool.schema().name == "hashline_edit")
        .unwrap();
    let batch = json!({"path":"batch.txt","edits":[
        {"operation":"replace_range","start_line":2,"start_hash":edit::read_file::line_hash("two"),"replacement":"TWO\nextra"},
        {"operation":"delete_range","start_line":4,"start_hash":edit::read_file::line_hash("four")}
    ]});
    let mut stale = batch.clone();
    stale["edits"][1]["start_hash"] = json!("stale");
    let error = tool.execute(stale, &context).await.unwrap_err();
    assert!(error
        .to_string()
        .contains(&format!("4:{}|", edit::read_file::line_hash("four"))));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), original);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    tool.execute(batch, &context).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "one\r\nTWO\r\nextra\r\nthree\r\nfive\r\n"
    );
    // Legacy single-edit arguments remain accepted.
    tool.execute(json!({"path":"batch.txt","operation":"insert_after","start_line":1,"start_hash":edit::read_file::line_hash("one"),"replacement":"inserted"}), &context).await.unwrap();
    assert!(std::fs::read_to_string(&file)
        .unwrap()
        .starts_with("one\r\ninserted\r\n"));
    let error = tool
        .execute(json!({"path":"batch.txt","edits":[]}), &context)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("1:"));
}

#[tokio::test]
async fn preview_tools_are_read_only_and_never_modify_disk_on_success_or_failure() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("original.txt");
    let original = "before\nunchanged\n";
    std::fs::write(&file, original).unwrap();
    let context = ctx(dir.path());
    for strategy in [
        EditStrategy::ApplyPatch,
        EditStrategy::StrReplace,
        EditStrategy::Hashline,
    ] {
        let tools = AthenaToolset::new().tools_for_strategy(strategy);
        for name in ["diagnostics", "list_dir", "preview_diff"] {
            assert!(
                tools
                    .iter()
                    .find(|tool| tool.schema().name == name)
                    .unwrap()
                    .schema()
                    .read_only
            );
        }
    }
    let tools = AthenaToolset::new().tools_for_strategy(EditStrategy::ApplyPatch);
    let preview = tools
        .iter()
        .find(|tool| tool.schema().name == "preview_diff")
        .unwrap();
    let patch = "*** Begin Patch\n*** Update File: original.txt\n@@\n-before\n+after\n*** Move to: nested/moved.txt\n*** Add File: new.txt\n+added\n*** End Patch";
    let diff = preview
        .execute(json!({"patch":patch}), &context)
        .await
        .unwrap()
        .output;
    assert!(diff.contains("--- a/original.txt"));
    assert!(diff.contains("+++ b/nested/moved.txt"));
    assert!(diff.contains("+after"));
    assert!(!dir.path().join("nested").exists());
    assert!(!dir.path().join("new.txt").exists());
    let replacement = preview
        .execute(
            json!({"path":"original.txt","old_string":"before","new_string":"AFTER"}),
            &context,
        )
        .await
        .unwrap();
    assert!(replacement.output.contains("-before\n+AFTER\n"));
    assert!(preview
        .execute(
            json!({"path":"original.txt","old_string":"missing","new_string":"AFTER"}),
            &context
        )
        .await
        .is_err());
    assert_eq!(std::fs::read_to_string(&file).unwrap(), original);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    let list = tools
        .iter()
        .find(|tool| tool.schema().name == "list_dir")
        .unwrap();
    let tree = list.execute(json!({}), &context).await.unwrap().output;
    assert!(tree.contains("original.txt") && tree.contains("17 bytes"));
    assert!(preview
        .execute(json!({"patch":patch,"path":"original.txt"}), &context)
        .await
        .is_err());
    assert!(list
        .execute(json!({"max_depth":-1}), &context)
        .await
        .is_err());
}

#[tokio::test]
async fn diagnostics_provider_and_tool_handle_an_unrecognized_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let toolset = AthenaToolset::new();
    assert!(toolset
        .collect_diagnostics(dir.path(), &[PathBuf::from("notes.txt")])
        .await
        .unwrap()
        .is_empty());
    let tool = toolset
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|tool| tool.schema().name == "diagnostics")
        .unwrap();
    assert_eq!(
        tool.execute(json!({}), &ctx(dir.path()))
            .await
            .unwrap()
            .output,
        "[]"
    );
    let absolute_deleted_path = dir.path().join("deleted/note.txt");
    assert_eq!(
        tool.execute(
            json!({"changed_paths":[absolute_deleted_path]}),
            &ctx(dir.path())
        )
        .await
        .unwrap()
        .output,
        "[]"
    );
    assert!(tool
        .execute(json!({"changed_paths":["../escape.txt"]}), &ctx(dir.path()))
        .await
        .is_err());
    assert!(tool
        .execute(json!({"changed_paths":[42]}), &ctx(dir.path()))
        .await
        .is_err());
}

#[tokio::test]
async fn todo_tools_are_session_scoped_and_enforce_single_active_item() {
    let dir = tempfile::tempdir().unwrap();
    let toolset = AthenaToolset::new();
    let tools = toolset.tools_for_strategy(EditStrategy::Hashline);
    let get = |name: &str| {
        tools
            .iter()
            .find(|tool| tool.schema().name == name)
            .unwrap()
            .clone()
    };
    assert!(get("todo_write").schema().read_only);
    let write = get("todo_write");
    let read = get("todo_read");
    let context = ctx(dir.path());
    let checklist = json!({"todos":[
        {"id":"one","content":"Inspect the change","status":"completed"},
        {"id":"two","content":"Run checks","status":"in_progress"}
    ]});
    let written = write.execute(checklist, &context).await.unwrap();
    assert!(written.output.contains("Inspect the change"));
    assert_eq!(written.metadata["todos"].as_array().unwrap().len(), 2);
    assert!(read
        .execute(json!({}), &context)
        .await
        .unwrap()
        .output
        .contains("Run checks"));
    let mut another_session = context.clone();
    another_session.session_id = "other".into();
    assert_eq!(
        read.execute(json!({}), &another_session)
            .await
            .unwrap()
            .metadata["todos"],
        json!([])
    );
    let invalid = json!({"todos":[
        {"id":"a","content":"A","status":"in_progress"},
        {"id":"b","content":"B","status":"in_progress"}
    ]});
    assert!(write.execute(invalid, &context).await.is_err());
}

#[tokio::test]
async fn background_shell_tools_start_read_and_kill_a_task() {
    let dir = tempfile::tempdir().unwrap();
    let tools = AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline);
    let get = |name: &str| {
        tools
            .iter()
            .find(|tool| tool.schema().name == name)
            .unwrap()
            .clone()
    };
    let shell = get("shell");
    let shell_output = get("shell_output");
    let shell_kill = get("shell_kill");
    assert!(shell_output.schema().read_only);
    assert!(!shell_kill.schema().read_only);
    let command = if cfg!(windows) {
        "Write-Output tool-background; Start-Sleep -Seconds 5"
    } else {
        "echo tool-background; sleep 5"
    };
    let started = shell
        .execute(
            json!({"command":command,"background":true}),
            &ctx(dir.path()),
        )
        .await
        .unwrap();
    let task: serde_json::Value = serde_json::from_str(&started.output).unwrap();
    let task_id = task["task_id"].as_str().unwrap();
    assert_eq!(task["status"], "running");
    let mut observed = serde_json::Value::Null;
    for _ in 0..40 {
        observed = serde_json::from_str(
            &shell_output
                .execute(json!({"task_id":task_id}), &ctx(dir.path()))
                .await
                .unwrap()
                .output,
        )
        .unwrap();
        if observed["stdout"]
            .as_str()
            .is_some_and(|text| text.contains("tool-background"))
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(observed["stdout"]
        .as_str()
        .unwrap()
        .contains("tool-background"));
    let stopped = shell_kill
        .execute(json!({"task_id":task_id}), &ctx(dir.path()))
        .await
        .unwrap();
    let stopped: serde_json::Value = serde_json::from_str(&stopped.output).unwrap();
    assert_eq!(stopped["status"], "killed");
}

#[tokio::test]
async fn restricted_write_rejects_dangling_symlink_escape() {
    let workspace = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        outside.path().join("missing"),
        workspace.path().join("escape"),
    )
    .unwrap();
    #[cfg(windows)]
    if std::os::windows::fs::symlink_file(
        outside.path().join("missing"),
        workspace.path().join("escape"),
    )
    .is_err()
    {
        return; // Symlink creation can be disabled by host policy.
    }
    let tool = AthenaToolset::new()
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|tool| tool.schema().name == "write_file")
        .unwrap();
    assert!(tool
        .execute(
            json!({"path":"escape","content":"must not write"}),
            &ctx(workspace.path())
        )
        .await
        .is_err());
    assert!(!outside.path().join("missing").exists());
}

#[cfg(windows)]
#[test]
fn windows_verbatim_unc_and_drive_relative_paths_are_normalized_safely() {
    let unc = paths::strip_verbatim(Path::new(r"\\?\UNC\server\share\file.txt"));
    assert_eq!(unc.to_string_lossy(), r"\\server\share\file.txt");
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("inside.txt");
    std::fs::write(&target, "ok").unwrap();
    let absolute = target.to_string_lossy();
    let resolved = paths::resolve(dir.path(), &absolute, true, true, false).unwrap();
    assert_eq!(
        resolved,
        paths::strip_verbatim(&target.canonicalize().unwrap())
    );
    assert!(paths::resolve(dir.path(), r"C:relative.txt", false, false, false).is_err());
    assert!(paths::resolve(dir.path(), r"C:relative.txt", true, false, false).is_err());
}
