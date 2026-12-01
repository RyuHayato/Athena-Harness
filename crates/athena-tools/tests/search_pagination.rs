//! Prompt 13: use the registered production tools, external fixed fixtures,
//! and returned continuations rather than reconstructing search behavior.
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, EditStrategy, SandboxMode, Tool,
    ToolExecutionContext, ToolOutput, ToolsetProvider,
};
use athena_tools::{repomap, AthenaToolset};
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::Path, sync::Arc};

struct Allow;
#[async_trait::async_trait]
impl ApprovalGate for Allow {
    async fn request_approval(&self, _: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::AllowOnce)
    }
}
fn context(root: &Path) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: "search-pagination".into(),
        cwd: root.into(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::Hashline,
        approval_gate: Arc::new(Allow),
    }
}
fn tool(name: &str) -> Arc<dyn Tool> {
    AthenaToolset::new()
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|tool| tool.schema().name == name)
        .unwrap()
}
fn token(output: &ToolOutput) -> Option<String> {
    output.metadata["continuation"].as_str().map(str::to_owned)
}
fn hits(output: &ToolOutput) -> Vec<(String, Option<u64>)> {
    output.metadata["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            (
                item["path"].as_str().unwrap().to_owned(),
                item["line"].as_u64(),
            )
        })
        .collect()
}
async fn pages(name: &str, root: &Path, mut args: Value) -> Vec<ToolOutput> {
    let tool = tool(name);
    let mut result = Vec::new();
    let mut tokens = BTreeSet::new();
    for _ in 0..500 {
        let page = tool.execute(args.clone(), &context(root)).await.unwrap();
        assert!(page.output.len() < 128 * 1024);
        assert!(!page.is_error);
        assert!(hits(&page).len() <= args["max_results"].as_u64().unwrap() as usize);
        let next = token(&page);
        assert_eq!(page.metadata["scan_complete"], json!(next.is_none()));
        if let Some(next) = &next {
            assert!(page
                .output
                .contains(&format!("\"continuation\":\"{next}\"")));
            assert!(
                tokens.insert(next.clone()),
                "cursor made no forward progress"
            );
            args["continuation"] = json!(next);
        }
        result.push(page);
        if next.is_none() {
            return result;
        }
    }
    panic!("pagination did not terminate");
}
fn write(root: &Path, path: &str, content: impl AsRef<[u8]>) {
    let path = root.join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

#[tokio::test]
async fn grep_traverses_fixed_unicode_fixture_without_missing_or_duplicate_hits_or_context() {
    let dir = tempfile::tempdir().unwrap();
    assert!(std::process::Command::new("git")
        .args(["init", "--quiet"])
        .arg(dir.path())
        .status()
        .unwrap()
        .success());
    // Creation order differs from traversal order. Ignore files are production
    // ignore-crate fixtures, not a mocked file list.
    write(dir.path(), "z/β.txt", "hit γ\r\ncontext\r\n終\r\nhit δ\r\n");
    write(
        dir.path(),
        "a.txt",
        "intro\nHIT alpha\nbridge\nhit beta\nlast\n",
    );
    write(dir.path(), "blob.bin", b"hit\0binary");
    write(dir.path(), "bad.bin", b"hit\xff");
    write(dir.path(), "ignored.txt", "hit ignored\n");
    write(dir.path(), ".ignore", "ignored.txt\n");
    write(dir.path(), ".gitignore", "ignored_git.txt\n");
    write(dir.path(), "ignored_git.txt", "hit git ignored\n");
    let mut oversized = vec![b'a'; 2 * 1024 * 1024 + 1];
    oversized[..3].copy_from_slice(b"hit");
    write(dir.path(), "oversized.txt", oversized);
    write(dir.path(), ".git/private.txt", "hit private\n");
    write(dir.path(), ".harness/private.txt", "hit private\n");
    let expected = vec![
        ("a.txt".into(), Some(2)),
        ("a.txt".into(), Some(4)),
        ("z/β.txt".into(), Some(1)),
        ("z/β.txt".into(), Some(4)),
    ];
    for limit in [1, 2, 3, 4, 5] {
        let args = json!({"pattern":"hit", "case_insensitive":true, "context_lines":2, "max_results":limit});
        let all = pages("grep_search", dir.path(), args.clone()).await;
        let actual: Vec<_> = all.iter().flat_map(hits).collect();
        assert_eq!(actual, expected, "limit {limit}");
        let rows: Vec<_> = all
            .iter()
            .flat_map(|page| page.metadata["lines"].as_array().unwrap())
            .map(|row| {
                let row = row.as_str().unwrap();
                let separator = row.find([':', '-']).unwrap();
                let number: String = row[separator + 1..]
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                (row[..separator].to_owned(), number)
            })
            .collect();
        assert_eq!(
            rows.len(),
            rows.iter().collect::<BTreeSet<_>>().len(),
            "duplicate context rows"
        );
        assert_eq!(rows.len(), 9, "context coverage changed at page boundary");
        if limit >= 4 {
            assert_eq!(
                all.len(),
                1,
                "exact final boundary needs no empty trailing page"
            );
        }
        let again = tool("grep_search")
            .execute(args, &context(dir.path()))
            .await
            .unwrap();
        assert_eq!(
            all[0].output, again.output,
            "first-page order/cursor not deterministic"
        );
    }
}

#[tokio::test]
async fn glob_traversal_preserves_existing_patterns_ignores_and_exact_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    for path in [
        "z/末.rs",
        "b.rs",
        "a/one.rs",
        "a/two.rs",
        ".harness/no.rs",
        ".git/no.rs",
    ] {
        write(dir.path(), path, "hit\n");
    }
    write(dir.path(), "ignored.rs", "hit\n");
    write(dir.path(), ".ignore", "ignored.rs\n");
    // Explicit include patterns retain the existing override precedence.
    let mut legacy = repomap::glob_search(dir.path(), None, "*.rs", 100).unwrap();
    legacy.sort();
    for limit in [1, 2, 3, legacy.len(), legacy.len() + 1] {
        let all = pages(
            "glob_search",
            dir.path(),
            json!({"pattern":"*.rs","max_results":limit}),
        )
        .await;
        let actual: Vec<_> = all
            .iter()
            .flat_map(hits)
            .map(|(path, line)| {
                assert_eq!(line, None);
                path
            })
            .collect();
        assert_eq!(actual.iter().collect::<BTreeSet<_>>().len(), legacy.len());
        let mut sorted = actual;
        sorted.sort();
        assert_eq!(sorted, legacy);
        if limit >= legacy.len() {
            assert_eq!(all.len(), 1);
        }
        assert!(all
            .iter()
            .flat_map(hits)
            .all(|(path, _)| !path.starts_with(".git/") && !path.starts_with(".harness/")));
    }
    let selected = pages(
        "glob_search",
        dir.path(),
        json!({"pattern":"*.rs","path":"a","max_results":1}),
    )
    .await;
    assert_eq!(
        selected.iter().flat_map(hits).collect::<Vec<_>>(),
        vec![("a/one.rs".into(), None), ("a/two.rs".into(), None)]
    );
}

#[tokio::test]
async fn long_unicode_lines_and_output_budget_keep_every_matching_line() {
    let dir = tempfile::tempdir().unwrap();
    let mut text = String::new();
    for index in 0..130 {
        text.push_str(&format!("hit {index} {}\n", "界".repeat(1200)));
    }
    write(dir.path(), "長い.txt", &text);
    // A single line larger than the former whole-response limit is still one
    // actionable path+line hit, with an explicitly marked UTF-8-safe excerpt.
    write(
        dir.path(),
        "巨大.txt",
        format!("hit {} end\n", "λ".repeat(100_000)),
    );
    let all = pages(
        "grep_search",
        dir.path(),
        json!({"pattern":"hit","max_results":5000}),
    )
    .await;
    assert!(all.len() >= 3);
    assert!(all
        .iter()
        .any(|page| page.metadata["stop_reason"] == "output_limit"));
    let actual: Vec<_> = all.iter().flat_map(hits).collect();
    assert_eq!(actual.len(), 131);
    assert_eq!(actual.iter().collect::<BTreeSet<_>>().len(), 131);
    assert!(actual.contains(&("巨大.txt".into(), Some(1))));
    for page in &all {
        assert!(page
            .output
            .contains("line excerpt truncated; use read_file"));
        assert!(page.metadata["matches"]
            .as_array()
            .unwrap()
            .iter()
            .all(|hit| hit["excerpt_truncated"] == true));
    }
}

#[tokio::test]
async fn first_page_uses_one_hit_lookahead_instead_of_counting_the_repository() {
    let dir = tempfile::tempdir().unwrap();
    for index in (0..300).rev() {
        write(dir.path(), &format!("{index:04}.txt"), "hit\n");
    }
    for name in ["grep_search", "glob_search"] {
        let pattern = if name == "grep_search" {
            "hit"
        } else {
            "*.txt"
        };
        let first = tool(name)
            .execute(
                json!({"pattern":pattern,"max_results":1}),
                &context(dir.path()),
            )
            .await
            .unwrap();
        assert_eq!(
            hits(&first),
            vec![(
                "0000.txt".into(),
                if name == "grep_search" { Some(1) } else { None }
            )]
        );
        assert!(token(&first).is_some());
        assert_eq!(first.metadata["scanned_files"], 2);
        assert!(!first.metadata.contains_key("total"));
        assert!(!first.output.contains("300 matches"));
    }
}

#[tokio::test]
async fn sparse_scan_budget_produces_actionable_empty_pages_and_eventual_hit() {
    let dir = tempfile::tempdir().unwrap();
    for index in 0..150 {
        write(dir.path(), &format!("{index:04}.txt"), "no matching text\n");
    }
    write(dir.path(), "9999.txt", "needle\n");
    let all = pages(
        "grep_search",
        dir.path(),
        json!({"pattern":"needle","max_results":2}),
    )
    .await;
    assert_eq!(all.len(), 3);
    assert!(hits(&all[0]).is_empty());
    assert_eq!(all[0].metadata["stop_reason"], "scan_budget");
    assert!(all[0].output.contains("more matches may remain"));
    assert!(all
        .iter()
        .all(|page| page.metadata["scanned_files"].as_u64().unwrap() <= 64));
    assert_eq!(
        all.iter().flat_map(hits).collect::<Vec<_>>(),
        vec![("9999.txt".into(), Some(1))]
    );
}

#[tokio::test]
async fn continuation_is_bound_to_tool_workspace_path_pattern_and_search_options() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a/a.txt", "hit\nhit\nhit\n");
    write(dir.path(), "b.txt", "hit\n");
    let grep = tool("grep_search");
    let base = json!({"pattern":"hit","max_results":1});
    let first = grep
        .execute(base.clone(), &context(dir.path()))
        .await
        .unwrap();
    let continuation = token(&first).unwrap();
    for modification in [
        json!({"pattern":"HIT"}),
        json!({"include":"*.txt"}),
        json!({"case_insensitive":true}),
        json!({"context_lines":1}),
        json!({"path":"a"}),
    ] {
        let mut args = base.clone();
        args["continuation"] = json!(continuation);
        args.as_object_mut()
            .unwrap()
            .extend(modification.as_object().unwrap().clone());
        let error = grep.execute(args, &context(dir.path())).await.unwrap_err();
        assert!(error.to_string().contains("restart without continuation"));
    }
    let other = tempfile::tempdir().unwrap();
    write(other.path(), "a/a.txt", "hit\nhit\n");
    let args = json!({"pattern":"hit","max_results":1,"continuation":continuation});
    assert!(grep
        .execute(args.clone(), &context(other.path()))
        .await
        .is_err());
    assert!(tool("glob_search")
        .execute(args, &context(dir.path()))
        .await
        .is_err());
    // Page size is deliberately not a search semantic; callers can tune it.
    let resumed = grep
        .execute(
            json!({"pattern":"hit","max_results":10,"continuation":continuation}),
            &context(dir.path()),
        )
        .await
        .unwrap();
    assert_eq!(hits(&resumed).len(), 3);
}

#[tokio::test]
async fn invalid_continuations_are_rejected_without_panics_or_silent_restarts() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a.txt", "hit\nhit\n");
    for name in ["grep_search", "glob_search"] {
        let tool = tool(name);
        let pattern = if name == "grep_search" {
            "hit"
        } else {
            "*.txt"
        };
        for invalid in [
            json!(""),
            json!("garbage"),
            json!("v2.00.00"),
            json!("v1.00.00.extra"),
            json!("a".repeat(5000)),
            json!(42),
            json!(null),
        ] {
            assert!(
                tool.execute(
                    json!({"pattern":pattern,"max_results":1,"continuation":invalid}),
                    &context(dir.path())
                )
                .await
                .is_err(),
                "accepted {invalid}"
            );
        }
    }
    let grep = tool("grep_search");
    let first = grep
        .execute(
            json!({"pattern":"hit","max_results":1}),
            &context(dir.path()),
        )
        .await
        .unwrap();
    let mut corrupted = token(&first).unwrap().into_bytes();
    let last = corrupted.len() - 1;
    corrupted[last] = if corrupted[last] == b'0' { b'1' } else { b'0' };
    assert!(grep.execute(json!({"pattern":"hit","max_results":1,"continuation":String::from_utf8(corrupted).unwrap()}), &context(dir.path())).await.is_err());
    write(dir.path(), "a.txt", "hit changed\nhit\n");
    let error = grep
        .execute(
            json!({"pattern":"hit","max_results":1,"continuation":token(&first)}),
            &context(dir.path()),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("file changed"));
}

#[tokio::test]
async fn zero_limit_is_empty_and_can_resume_without_losing_the_first_hit() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a.txt", "hit\n");
    for name in ["grep_search", "glob_search"] {
        let tool = tool(name);
        let pattern = if name == "grep_search" {
            "hit"
        } else {
            "*.txt"
        };
        let zero = tool
            .execute(
                json!({"pattern":pattern,"max_results":0}),
                &context(dir.path()),
            )
            .await
            .unwrap();
        assert!(hits(&zero).is_empty());
        assert_eq!(zero.metadata["scanned_files"], 0);
        assert_eq!(zero.metadata["stop_reason"], "zero_limit");
        let resumed = tool
            .execute(
                json!({"pattern":pattern,"max_results":1,"continuation":token(&zero)}),
                &context(dir.path()),
            )
            .await
            .unwrap();
        assert_eq!(hits(&resumed).len(), 1);
        assert!(token(&resumed).is_none());
    }
    // Zero limits preserve existing validation of regex/include/glob input.
    assert!(tool("grep_search")
        .execute(json!({"pattern":"[","max_results":0}), &context(dir.path()))
        .await
        .is_err());
    assert!(tool("grep_search")
        .execute(
            json!({"pattern":"hit","include":"[","max_results":0}),
            &context(dir.path())
        )
        .await
        .is_err());
    assert!(tool("glob_search")
        .execute(json!({"pattern":"[","max_results":0}), &context(dir.path()))
        .await
        .is_err());
}

#[tokio::test]
async fn no_matches_need_no_cursor_and_deleted_cursor_entries_fail_actionably() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a.txt", "hit\n");
    write(dir.path(), "b.txt", "hit\n");
    for name in ["grep_search", "glob_search"] {
        let tool = tool(name);
        let absent = tool
            .execute(
                json!({"pattern":"absent","max_results":1}),
                &context(dir.path()),
            )
            .await
            .unwrap();
        assert!(hits(&absent).is_empty());
        assert!(token(&absent).is_none());
        assert_eq!(absent.metadata["scan_complete"], true);
        let pattern = if name == "grep_search" {
            "hit"
        } else {
            "*.txt"
        };
        let first = tool
            .execute(
                json!({"pattern":pattern,"max_results":1}),
                &context(dir.path()),
            )
            .await
            .unwrap();
        std::fs::remove_file(dir.path().join("a.txt")).unwrap();
        let error = tool
            .execute(
                json!({"pattern":pattern,"max_results":1,"continuation":token(&first)}),
                &context(dir.path()),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("restart without continuation"));
        write(dir.path(), "a.txt", "hit\n");
    }
}

#[tokio::test]
async fn scoped_include_case_rules_and_workspace_confinement_are_preserved() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a/a.rs", "HIT\nhit\n");
    write(dir.path(), "a/a.txt", "hit\n");
    write(dir.path(), "b.rs", "hit\n");
    let all = pages(
        "grep_search",
        dir.path(),
        json!({"pattern":"hit","path":"a","include":"*.rs","max_results":1}),
    )
    .await;
    assert_eq!(
        all.iter().flat_map(hits).collect::<Vec<_>>(),
        vec![("a/a.rs".into(), Some(2))]
    );
    let outside = tempfile::tempdir().unwrap();
    write(outside.path(), "secret.txt", "hit\n");
    for name in ["grep_search", "glob_search"] {
        assert!(tool(name)
            .execute(
                json!({"pattern":"hit","path":outside.path(),"max_results":1}),
                &context(dir.path())
            )
            .await
            .is_err());
        let schema = tool(name).schema();
        assert_eq!(
            schema.input_schema["properties"]["continuation"]["type"],
            "string"
        );
    }
}
