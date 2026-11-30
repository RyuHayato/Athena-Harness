//! Wave-5 integration suite: end-to-end coverage of the CRLF/binary safety
//! fixes, the polyglot code-intelligence tools, atomic `batch_edit`,
//! `read_many_files`, and read-only `git_inspect`.

use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, EditStrategy, SandboxMode,
    Tool, ToolExecutionContext, ToolsetProvider,
};
use athena_tools::{AthenaToolset, edit, repomap};
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
};

struct Allow;
#[async_trait::async_trait]
impl ApprovalGate for Allow {
    async fn request_approval(
        &self,
        _: ApprovalRequest,
    ) -> Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::AllowOnce)
    }
}

fn ctx(cwd: &Path) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: "wave5".into(),
        cwd: cwd.to_path_buf(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::Hashline,
        approval_gate: Arc::new(Allow),
    }
}

fn tool_for(tools: &[Arc<dyn Tool>], name: &str) -> Arc<dyn Tool> {
    tools
        .iter()
        .find(|tool| tool.schema().name == name)
        .unwrap_or_else(|| panic!("tool {name} not registered"))
        .clone()
}

async fn run(tool: &dyn Tool, args: Value, cwd: &Path) -> String {
    tool.execute(args, &ctx(cwd)).await.unwrap().output
}

fn git(root: &Path, args: &[&str]) {
    let status = Command::new("git")
        .current_dir(root)
        .stdin(Stdio::null())
        .args(args)
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?} failed");
}

// ---------------------------------------------------------------- M1 fixes

#[tokio::test]
async fn crlf_endings_survive_all_three_edit_engines() {
    let dir = tempfile::tempdir().unwrap();
    let apply_patch = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::ApplyPatch),
        "apply_patch",
    );
    let str_replace = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::StrReplace),
        "str_replace",
    );
    let hashline = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "hashline_edit",
    );

    // apply_patch: multi-line hunk in a CRLF file stays CRLF.
    let file = dir.path().join("engine.txt");
    std::fs::write(&file, "alpha\r\nbravo\r\ncharlie\r\n").unwrap();
    run(
        &*apply_patch,
        json!({"patch":"*** Begin Patch\n*** Update File: engine.txt\n@@\n-bravo\n+bravo\n+bravo2\n*** End Patch"}),
        dir.path(),
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "alpha\r\nbravo\r\nbravo2\r\ncharlie\r\n"
    );

    // str_replace: exact single-line anchor with a multi-line replacement.
    run(
        &*str_replace,
        json!({"path":"engine.txt","old_string":"charlie","new_string":"charlie\ncharlie2"}),
        dir.path(),
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "alpha\r\nbravo\r\nbravo2\r\ncharlie\r\ncharlie2\r\n"
    );

    // hashline_edit: anchored multi-line replacement joins with CRLF.
    let hash = edit::read_file::line_hash("alpha");
    run(
        &*hashline,
        json!({"path":"engine.txt","operation":"replace_range","start_line":1,"start_hash":hash,"replacement":"ALPHA\nALPHA2"}),
        dir.path(),
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "ALPHA\r\nALPHA2\r\nbravo\r\nbravo2\r\ncharlie\r\ncharlie2\r\n"
    );
}

#[tokio::test]
async fn mostly_lf_file_with_one_stray_crlf_stays_lf_dominant() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mixed.txt");
    std::fs::write(&file, "stray\r\nl1\nl2\nl3\nl4\n").unwrap();
    let batch = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "batch_edit",
    );
    let output = run(
        &*batch,
        json!({"operations":[{"path":"mixed.txt","kind":"str_replace","old_string":"l3","new_string":"L3\nL3b"}]}),
        dir.path(),
    )
    .await;
    assert!(output.contains("1 file"), "{output}");
    let content = std::fs::read_to_string(&file).unwrap();
    // Untouched bytes are preserved verbatim; only the replacement lines are
    // re-encoded to the file's dominant (LF) ending.
    assert_eq!(content, "stray\r\nl1\nl2\nL3\nL3b\nl4\n");
}

#[tokio::test]
async fn binary_read_file_returns_descriptive_header() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("blob.bin"), b"PK\x03\x04\x00archive").unwrap();
    let read_file = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "read_file",
    );
    let output = run(&*read_file, json!({"path":"blob.bin"}), dir.path()).await;
    assert!(output.starts_with("[binary file:"), "{output}");
    assert!(output.contains("blob.bin") && output.contains("bytes"));
    assert!(output.contains("skipped text rendering"));
}

#[tokio::test]
async fn binary_grep_skips_nul_files_and_dedups_overlapping_context() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("blob.bin"), b"needle\x00hidden").unwrap();
    std::fs::write(
        dir.path().join("notes.txt"),
        "needle\nmid\nneedle\nmid\nneedle\n",
    )
    .unwrap();
    let grep = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "grep_search",
    );
    let output = run(
        &*grep,
        json!({"pattern":"needle","context_lines":2}),
        dir.path(),
    )
    .await;
    assert!(output.contains("notes.txt"));
    assert!(!output.contains("blob.bin") && !output.contains("hidden"));
    let rows: Vec<&str> = output.lines().collect();
    let unique = rows.iter().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(rows.len(), unique.len(), "duplicate rows: {output}");
}

#[test]
fn binary_str_replace_refuses_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("blob.bin");
    std::fs::write(&file, b"abc\x00def").unwrap();
    let error = edit::str_replace::str_replace(&file, "abc", "xyz")
        .unwrap_err()
        .to_string();
    assert!(error.contains("binary file") && error.contains("blob.bin"));
    assert_eq!(std::fs::read(&file).unwrap(), b"abc\x00def");
}

// ------------------------------------------------------- M2 code intelligence

#[tokio::test]
async fn outline_file_rust_hides_comment_and_string_symbols() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("session.rs"),
        "// struct CommentFake\npub struct Session {\n    pub id: u64,\n}\n\npub trait HarnessKernel {\n    fn open(&self);\n}\n\nfn helper() {\n    let s = \"struct StringFake\";\n}\n",
    )
    .unwrap();
    let outline_tool = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "outline_file",
    );
    let outline = run(&*outline_tool, json!({"path":"session.rs"}), dir.path()).await;
    assert!(outline.contains("struct Session [2..=4] pub struct Session {"), "{outline}");
    assert!(outline.contains("trait HarnessKernel [6..=8]"));
    assert!(outline.contains("fn open [7..=7]"));
    assert!(outline.contains("fn helper [10..=12]"));
    assert!(!outline.contains("CommentFake"));
    assert!(!outline.contains("StringFake"));
    let first = outline.lines().next().unwrap().trim_start();
    let (anchor, _) = first.split_once(' ').unwrap();
    let (line, hash) = anchor.split_once(':').unwrap();
    assert_eq!(line, "2");
    assert_eq!(hash, edit::read_file::line_hash("pub struct Session {"));
}

#[tokio::test]
async fn outline_file_covers_typescript_python_and_go() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("app.ts"),
        "export interface User {\n  id: string;\n}\nexport function build(u: User) {\n  return u;\n}\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("widget.py"),
        "class Widget:\n    def render(self):\n        return 1\n\ndef public_api():\n    pass\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("main.go"),
        "package main\n\nfunc RunServer() {\n}\n\ntype Server struct {\n    Port int\n}\n",
    )
    .unwrap();
    let outline_tool = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "outline_file",
    );
    let ts = run(&*outline_tool, json!({"path":"app.ts"}), dir.path()).await;
    assert!(ts.contains("interface User [1..=3]"), "{ts}");
    assert!(ts.contains("function build [4..=6]"));
    let py = run(&*outline_tool, json!({"path":"widget.py"}), dir.path()).await;
    assert!(py.contains("class Widget [1..=3]"), "{py}");
    assert!(py.contains("function render [2..=3]"));
    assert!(py.contains("function public_api [5..=6]"));
    let go = run(&*outline_tool, json!({"path":"main.go"}), dir.path()).await;
    assert!(go.contains("func RunServer [3..=4]"), "{go}");
    assert!(go.contains("struct Server [6..=8]"));
}

#[tokio::test]
async fn find_references_classifies_definition_import_and_reference() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("widget.py"), "class Widget:\n    pass\n").unwrap();
    std::fs::write(
        dir.path().join("app.py"),
        "from widget import Widget\n\ndef make():\n    return Widget()\n",
    )
    .unwrap();
    let references = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "find_references",
    );
    let output = run(
        &*references,
        json!({"identifier":"Widget"}),
        dir.path(),
    )
    .await;
    assert!(output.contains("widget.py:1: [definition] class Widget:"), "{output}");
    assert!(output.contains("app.py:1: [import] from widget import Widget"));
    assert!(output.contains("app.py:4: [reference] return Widget()"));
    // Word boundaries: Widget1 is not Widget.
    std::fs::write(dir.path().join("near.py"), "Widget1 = 1\n").unwrap();
    let output = run(&*references, json!({"identifier":"Widget"}), dir.path()).await;
    assert!(!output.contains("near.py"));
    let error = references
        .execute(json!({"identifier":"--flag"}), &ctx(dir.path()))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("bare word"));
}

#[tokio::test]
async fn repo_map_is_symbol_ranked_with_signatures_and_degrades_to_paths() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("core.py"),
        "class Engine:\n    def start(self):\n        pass\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("app.py"),
        "from core import Engine\n\nengine = Engine()\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("util.py"), "def helper():\n    pass\n").unwrap();
    let toolset = AthenaToolset::new();
    let map = toolset.generate_repo_map(dir.path()).await.unwrap();
    assert!(map.contains("class Engine"), "signatures present: {map}");
    let core_pos = map.find("core.py").unwrap();
    let util_pos = map.find("util.py").unwrap();
    assert!(core_pos < util_pos, "referenced file ranks first: {map}");
    let tiny = repomap::generate_repo_map(dir.path(), 45);
    assert!(
        tiny.lines().all(|line| !line.starts_with(' ')),
        "tight budget degrades to bare paths: {tiny:?}"
    );
    assert!(tiny.contains("core.py") || tiny.contains("util.py"));
}

// ------------------------------------------------------------------ M3 batch

#[tokio::test]
async fn batch_edit_applies_chained_operations_atomically() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("code.txt"), "alpha\r\nbeta\r\n").unwrap();
    let batch = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::ApplyPatch),
        "batch_edit",
    );
    let hash = edit::read_file::line_hash("beta");
    let output = run(
        &*batch,
        json!({"operations":[
            {"path":"code.txt","kind":"str_replace","old_string":"alpha","new_string":"ALPHA"},
            {"path":"code.txt","kind":"hashline","operation":"replace_range","start_line":2,"start_hash":hash,"replacement":"beta\nbeta2"},
            {"path":"nested/created.txt","kind":"write","content":"made by batch\n"}
        ]}),
        dir.path(),
    )
    .await;
    assert!(output.contains("2 file(s)"), "{output}");
    assert_eq!(
        std::fs::read_to_string(dir.path().join("code.txt")).unwrap(),
        "ALPHA\r\nbeta\r\nbeta2\r\n"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("nested/created.txt")).unwrap(),
        "made by batch\n"
    );
}

#[tokio::test]
async fn batch_edit_rolls_back_everything_when_operation_three_of_three_fails() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("one.txt"), "one\n").unwrap();
    std::fs::write(dir.path().join("two.txt"), "two\n").unwrap();
    let batch = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "batch_edit",
    );
    let args = json!({"operations":[
        {"path":"new.txt","kind":"write","content":"created\n"},
        {"path":"one.txt","kind":"str_replace","old_string":"one","new_string":"ONE"},
        {"path":"two.txt","kind":"str_replace","old_string":"missing","new_string":"TWO"}
    ]});
    let error = batch.execute(args, &ctx(dir.path())).await.unwrap_err();
    let message = error.to_string();
    assert!(message.contains("batch operation 2 failed"), "{message}");
    assert!(message.contains("Live file neighborhood") && message.contains("1:"));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("one.txt")).unwrap(),
        "one\n"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("two.txt")).unwrap(),
        "two\n"
    );
    assert!(!dir.path().join("new.txt").exists());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
}

#[tokio::test]
async fn batch_edit_dry_run_renders_diffs_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("keep.txt"), "before\nunchanged\n").unwrap();
    let batch = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::StrReplace),
        "batch_edit",
    );
    let output = run(
        &*batch,
        json!({"dry_run":true,"operations":[
            {"path":"keep.txt","kind":"str_replace","old_string":"before","new_string":"after"},
            {"path":"fresh.txt","kind":"write","content":"first\nsecond\n"},
            {"path":"fresh.txt","kind":"str_replace","old_string":"first","new_string":"created"},
            {"path":"fresh.txt","kind":"hashline","operation":"replace_range","start_line":2,"start_hash":edit::read_file::line_hash("second"),"replacement":"finished"}
        ]}),
        dir.path(),
    )
    .await;
    assert!(output.contains("--- a/keep.txt"), "{output}");
    assert!(output.contains("+++ b/keep.txt"));
    assert!(output.contains("-before\n+after"));
    assert!(output.contains("+++ b/fresh.txt"));
    assert!(output.contains("+created\n+finished"));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("keep.txt")).unwrap(),
        "before\nunchanged\n"
    );
    assert!(!dir.path().join("fresh.txt").exists());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

// ----------------------------------------------------------------- M4 readers

#[tokio::test]
async fn read_many_files_emits_ranges_hash_anchors_and_respects_the_byte_cap() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.txt"), "alpha\nbeta\ngamma\n").unwrap();
    std::fs::write(dir.path().join("b.txt"), "one\ntwo\nthree\nfour\n").unwrap();
    std::fs::write(dir.path().join("big.txt"), "x".repeat(9000) + "\n").unwrap();
    let reader = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "read_many_files",
    );
    let output = run(
        &*reader,
        json!({"paths":[
            "a.txt",
            {"path":"b.txt","start_line":2,"end_line":3},
            {"path":"missing.txt"}
        ]}),
        dir.path(),
    )
    .await;
    assert!(output.contains("===== a.txt ====="), "{output}");
    assert!(output.contains(&format!("1:{}| alpha", edit::read_file::line_hash("alpha"))));
    assert!(output.contains("===== b.txt [2..=3] ====="));
    assert!(output.contains(&format!("2:{}| two", edit::read_file::line_hash("two"))));
    assert!(!output.contains("four"));
    assert!(output.contains("missing.txt") && output.contains("error"));
    // Shared cap: 400 bytes cannot fit the 9 KiB file plus the others.
    let capped = run(
        &*reader,
        json!({"max_total_bytes":400,"paths":["big.txt","a.txt"]}),
        dir.path(),
    )
    .await;
    assert!(capped.len() <= 400 + "[byte budget exhausted; remaining files skipped]\n".len(), "{capped:?}");
    assert!(capped.contains("big.txt"));
    assert!(capped.contains("budget exhausted") && !capped.contains("alpha"));
    // Entry limit and bad entries are rejected.
    let too_many = json!({"paths": (0..21).map(|i| format!("f{i}.txt")).collect::<Vec<_>>()});
    let error = reader
        .execute(too_many, &ctx(dir.path()))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("at most 20"), "{error}");
    let error = reader
        .execute(json!({"paths":[{"start_line":1}]}), &ctx(dir.path()))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("requires a path"), "{error}");
}

// ---------------------------------------------------------------- git inspect

fn seeded_repo() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q"]);
    git(dir.path(), &["config", "user.name", "Wave Five"]);
    git(dir.path(), &["config", "user.email", "wave5@example.invalid"]);
    std::fs::write(dir.path().join("lib.rs"), "pub fn alpha() {}\n").unwrap();
    git(dir.path(), &["add", "lib.rs"]);
    git(dir.path(), &["commit", "-m", "initial", "-q"]);
    std::fs::write(dir.path().join("lib.rs"), "pub fn alpha() {}\npub fn beta() {}\n").unwrap();
    dir
}

#[tokio::test]
async fn git_inspect_tool_runs_status_log_diff_show_and_blame() {
    let dir = seeded_repo();
    let inspect = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "git_inspect",
    );
    let status = run(&*inspect, json!({"action":"status"}), dir.path()).await;
    assert!(status.contains("M lib.rs") && status.contains("## "), "{status}");
    let log = run(&*inspect, json!({"action":"log","max_count":5}), dir.path()).await;
    assert!(log.contains("initial"), "{log}");
    let diff = run(
        &*inspect,
        json!({"action":"diff","path":"lib.rs"}),
        dir.path(),
    )
    .await;
    assert!(diff.contains("+pub fn beta() {}"), "{diff}");
    let show = run(&*inspect, json!({"action":"show","rev":"HEAD"}), dir.path()).await;
    assert!(show.contains("initial"), "{show}");
    let blame = run(
        &*inspect,
        json!({"action":"blame","path":"lib.rs"}),
        dir.path(),
    )
    .await;
    assert!(blame.contains("Wave Five") && blame.contains("alpha"), "{blame}");
    let blame_head = run(
        &*inspect,
        json!({"action":"blame","path":"lib.rs","rev":"HEAD"}),
        dir.path(),
    )
    .await;
    assert!(!blame_head.contains("beta"), "{blame_head}");
}

#[tokio::test]
async fn git_inspect_rejects_option_injection_and_unknown_actions() {
    let dir = seeded_repo();
    let inspect = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "git_inspect",
    );
    let ctx = ctx(dir.path());
    for bad in [
        json!({"action":"status","path":"--upload-pack=evil"}),
        json!({"action":"log","rev":"-U9999"}),
        json!({"action":"diff","path":"../outside"}),
        json!({"action":"push"}),
        json!({"action":"show"}),
        json!({"action":"blame"}),
    ] {
        let error = inspect.execute(bad, &ctx).await.unwrap_err().to_string();
        assert!(
            error.contains("may not") || error.contains("unknown action") || error.contains("requires"),
            "{error}"
        );
    }
    let clean = inspect
        .execute(json!({"action":"status"}), &ctx)
        .await
        .unwrap();
    assert!(clean.output.contains("lib.rs"));
}

// ------------------------------------------------------------ registration

#[tokio::test]
async fn wave5_tools_are_registered_with_the_right_read_only_flags() {
    for strategy in [
        EditStrategy::ApplyPatch,
        EditStrategy::StrReplace,
        EditStrategy::Hashline,
    ] {
        let tools = AthenaToolset::new().tools_for_strategy(strategy);
        for name in [
            "outline_file",
            "find_references",
            "read_many_files",
            "git_inspect",
        ] {
            let tool = tool_for(&tools, name);
            assert!(tool.schema().read_only, "{name} must be read-only");
        }
        let batch = tool_for(&tools, "batch_edit");
        assert!(!batch.schema().read_only, "batch_edit must be mutating");
        assert!(!batch.schema().input_schema["required"].is_null());
    }
}

#[tokio::test]
async fn outline_file_reports_binary_and_unsupported_files_gracefully() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("blob.bin"), b"hi\x00there").unwrap();
    std::fs::write(dir.path().join("notes.txt"), "plain text\n").unwrap();
    let outline = tool_for(
        &AthenaToolset::new().tools_for_strategy(EditStrategy::Hashline),
        "outline_file",
    );
    let binary = run(&*outline, json!({"path":"blob.bin"}), dir.path()).await;
    assert!(binary.starts_with("[binary file:"), "{binary}");
    let unsupported = run(&*outline, json!({"path":"notes.txt"}), dir.path()).await;
    assert_eq!(unsupported, "(no symbols: unsupported language)");
}
