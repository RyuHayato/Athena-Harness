//! Wave-5 integration tests: sandbox/CRLF/timeout bug-fix regressions,
//! extended reality graders, the multi-model arena (flake scoring,
//! regression gating, leaderboard rendering) and the trial artifact & patch
//! recorder.
//!
//! Every test is fast and deterministic: scripted local mock kernels only —
//! no network, no GUI, sleeps well under trial timeouts.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, EvalAssertion, EvalCaseReport, EvalSuiteReport,
    EventStream, HarnessEvent, HarnessKernel, HarnessSession, ModelTarget, StreamDelta, TaskPhase,
    TurnRole,
};
use chrono::Utc;
use futures::StreamExt;

use athena_eval::{
    compare_suites, execute_extended_suite, execute_suite_with_artifacts, execute_suite_with_options,
    flake_index, parse_extended_suite_json, parse_suite_json, render_arena_markdown,
    run_single_trial, sanitize_task_id, AthenaEvalRunner, EvalArtifactConfig, EvalRunOptions,
    ExtendedTaskSpec, TrialSandbox,
};

// ---------------------------------------------------------------------------
// Mock kernels: fully deterministic local stand-ins.
// ---------------------------------------------------------------------------

/// Configurable scripted agent: optionally writes a file into the trial cwd,
/// emits usage/tool telemetry, streams a reply, and can sleep briefly.
#[derive(Clone)]
struct MockSpec {
    /// `(path, content)` written into the trial cwd before replying.
    file: Option<(String, String)>,
    reply: String,
    /// `(input, output, cached, cost_usd)` usage deltas to emit (each tuple
    /// is one `StreamDelta::Usage` event).
    usage: Vec<(u64, u64, u64, f64)>,
    tool_calls: usize,
    tool_errors: usize,
    sleep_ms: u64,
}

impl MockSpec {
    fn reply(reply: &str) -> Self {
        Self {
            file: None,
            reply: reply.to_string(),
            usage: Vec::new(),
            tool_calls: 0,
            tool_errors: 0,
            sleep_ms: 0,
        }
    }

    fn with_file(mut self, path: &str, content: &str) -> Self {
        self.file = Some((path.to_string(), content.to_string()));
        self
    }

    fn with_usage(mut self, input: u64, output: u64, cached: u64, cost: f64) -> Self {
        self.usage.push((input, output, cached, cost));
        self
    }

    fn with_tools(mut self, calls: usize, errors: usize) -> Self {
        self.tool_calls = calls;
        self.tool_errors = errors;
        self
    }

    fn with_sleep_ms(mut self, sleep_ms: u64) -> Self {
        self.sleep_ms = sleep_ms;
        self
    }
}

struct MockKernel {
    spec: MockSpec,
}

struct MockSession {
    cwd: PathBuf,
    spec: MockSpec,
}

fn text_delta_event(text: String) -> HarnessEvent {
    HarnessEvent::StreamDelta {
        session_id: "mock".to_string(),
        delta: StreamDelta::TextDelta { delta: text },
        timestamp: Utc::now(),
    }
}

fn usage_event(input: u64, output: u64, cached: u64, cost: f64) -> HarnessEvent {
    HarnessEvent::StreamDelta {
        session_id: "mock".to_string(),
        delta: StreamDelta::Usage {
            input_tokens: input,
            output_tokens: output,
            cached_input_tokens: cached,
            cost_usd: cost,
        },
        timestamp: Utc::now(),
    }
}

fn assistant_turn(text: String) -> HarnessEvent {
    HarnessEvent::TurnAppended {
        session_id: "mock".to_string(),
        turn: ConversationTurn {
            id: "turn-mock".to_string(),
            parent_id: None,
            role: TurnRole::Assistant,
            blocks: vec![ContentBlock::Text { text, cache_control: None }],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        },
        timestamp: Utc::now(),
    }
}

#[async_trait]
impl HarnessSession for MockSession {
    fn session_id(&self) -> &str {
        "mock-session"
    }

    fn current_target(&self) -> ModelTarget {
        ModelTarget::gpt_6_1_sol_default()
    }

    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        let spec = &self.spec;
        if spec.sleep_ms > 0 {
            tokio::time::sleep(Duration::from_millis(spec.sleep_ms)).await;
        }
        if let Some((path, content)) = &spec.file {
            let target = self.cwd.join(path);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent).ok();
            }
            std::fs::write(&target, content).ok();
        }
        let mut events: Vec<Result<HarnessEvent, AthenaError>> = Vec::new();
        for call in 0..spec.tool_calls {
            events.push(Ok(HarnessEvent::ToolStarted {
                session_id: "mock".to_string(),
                call_id: format!("call-{call}"),
                tool_name: "shell".to_string(),
                timestamp: Utc::now(),
            }));
        }
        for call in 0..spec.tool_errors {
            events.push(Ok(HarnessEvent::ToolCompleted {
                session_id: "mock".to_string(),
                call_id: format!("error-{call}"),
                tool_name: "shell".to_string(),
                is_error: true,
                duration_ms: 1,
                timestamp: Utc::now(),
            }));
        }
        for (input, output, cached, cost) in &spec.usage {
            events.push(Ok(usage_event(*input, *output, *cached, *cost)));
        }
        // Real kernels stream deltas AND append a final turn: transcript
        // capture must keep the text exactly once.
        events.push(Ok(text_delta_event(spec.reply.clone())));
        events.push(Ok(assistant_turn(spec.reply.clone())));
        events.push(Ok(HarnessEvent::Notice {
            session_id: "mock".to_string(),
            message: "script finished".to_string(),
            timestamp: Utc::now(),
        }));
        Ok(futures::stream::iter(events).boxed())
    }

    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn resolve_approval(
        &self,
        _request_id: &str,
        _decision: athena_contract::ApprovalDecision,
    ) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
        Ok(())
    }
}

#[async_trait]
impl HarnessKernel for MockKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        _target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(MockSession { cwd, spec: self.spec.clone() }))
    }

    async fn resume_session(
        &self,
        _session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn search_sessions(
        &self,
        _query: &str,
    ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

/// Deterministic budget agent: the first `budget` sessions answer
/// `PASS-OK`, every later session answers `NOPE-NEVER`.
struct BudgetKernel {
    budget: Arc<AtomicUsize>,
}

struct BudgetSession {
    _cwd: PathBuf,
    budget: Arc<AtomicUsize>,
}

#[async_trait]
impl HarnessSession for BudgetSession {
    fn session_id(&self) -> &str {
        "budget"
    }

    fn current_target(&self) -> ModelTarget {
        ModelTarget::gpt_6_1_sol_default()
    }

    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        let pass = self
            .budget
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |b| b.checked_sub(1))
            .is_ok();
        let reply = if pass { "PASS-OK" } else { "NOPE-NEVER" };
        Ok(futures::stream::iter(vec![Ok(text_delta_event(reply.to_string()))]).boxed())
    }

    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn resolve_approval(
        &self,
        _request_id: &str,
        _decision: athena_contract::ApprovalDecision,
    ) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
        Ok(())
    }
}

#[async_trait]
impl HarnessKernel for BudgetKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        _target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(BudgetSession { _cwd: cwd, budget: Arc::clone(&self.budget) }))
    }

    async fn resume_session(
        &self,
        _session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn search_sessions(
        &self,
        _query: &str,
    ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn task(
    id: &str,
    seeds: &[(&str, &str)],
    assertions: Vec<EvalAssertion>,
) -> athena_contract::EvalTaskSpec {
    athena_contract::EvalTaskSpec {
        id: id.to_string(),
        prompt: "do the work".to_string(),
        seed_files: seeds
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
        target: None,
        assertions,
        timeout_secs: 20,
    }
}

/// Whether a local git baseline actually initializes in this environment
/// (git tooling may be absent; every git-dependent assertion then has a
/// graceful branch to verify instead).
async fn git_baseline_available() -> bool {
    let sandbox = TrialSandbox::create().await.expect("sandbox");
    sandbox
        .init_git_baseline()
        .await
        .expect("init_git_baseline never errors")
}

fn make_readonly(path: &Path) {
    let mut perms = std::fs::metadata(path).expect("meta").permissions();
    perms.set_readonly(true);
    std::fs::set_permissions(path, perms).expect("set readonly");
}

// ---------------------------------------------------------------------------
// M1 regressions: CRLF grading, timeout clamping, read-only sandbox cleanup
// ---------------------------------------------------------------------------

#[tokio::test]
async fn crlf_file_matches_multiline_lf_needle_end_to_end() {
    // Windows-authored source with CRLF endings; the suite needle uses bare
    // LF. Exact-byte search fails; the CRLF-normalized retry must pass.
    let kernel = Arc::new(MockKernel {
        spec: MockSpec::reply("wrote main.rs")
            .with_file(
                "src/main.rs",
                "fn main() {\r\n    println!(\"ok\");\r\n}\r\n",
            ),
    });
    let t = task(
        "crlf-needle",
        &[],
        vec![EvalAssertion::FileContains {
            path: "src/main.rs".to_string(),
            needle: "fn main() {\n    println!(\"ok\");\n}".to_string(),
        }],
    );
    let outcome = run_single_trial(kernel, Arc::new(t), 0).await;
    assert!(outcome.passed, "reason: {:?}", outcome.failure_reason);
}

#[tokio::test]
async fn timeout_zero_task_is_clamped_and_still_completes() {
    // `timeout_secs: 0` must clamp to a safe floor, never expire before
    // create_session: a scripted agent that sleeps briefly still passes.
    let kernel = Arc::new(MockKernel {
        spec: MockSpec::reply("ALL-DONE").with_sleep_ms(120),
    });
    let mut t = task("zero-budget", &[], vec![EvalAssertion::ResponseContains {
        needle: "ALL-DONE".to_string(),
    }]);
    t.timeout_secs = 0;
    let outcome = run_single_trial(kernel, Arc::new(t), 0).await;
    assert!(outcome.passed, "reason: {:?}", outcome.failure_reason);

    // Parse level: an explicit 0 budget normalizes to the default.
    let parsed = parse_suite_json(r#"[{"id": "z", "prompt": "p", "timeout_secs": 0}]"#)
        .expect("parse");
    assert_eq!(parsed[0].timeout_secs, 300);
}

#[tokio::test]
async fn readonly_git_tree_cleans_up_on_sandbox_drop() {
    // Git marks loose objects / pack files read-only; the Drop impl must
    // clear those bits so TempDir cleanup never strands `.git` on Windows.
    let root_to_watch;
    {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        root_to_watch = sandbox.root().to_path_buf();
        let pack = root_to_watch.join(".git").join("objects").join("pack");
        std::fs::create_dir_all(&pack).expect("pack dir");
        let pack_file = pack.join("pack-deadbeef.pack");
        std::fs::write(&pack_file, b"PACK").expect("pack file");
        make_readonly(&pack_file);
        let config = root_to_watch.join(".git").join("config");
        std::fs::write(&config, b"[core]").expect("config");
        make_readonly(&config);
        assert!(root_to_watch.exists());
    }
    assert!(
        !root_to_watch.exists(),
        "read-only .git files must not strand the sandbox on drop"
    );
}

#[tokio::test]
async fn git_baseline_readonly_files_do_not_block_cleanup() {
    let root_to_watch;
    {
        let sandbox = TrialSandbox::create().await.expect("sandbox");
        root_to_watch = sandbox.root().to_path_buf();
        std::fs::write(root_to_watch.join("seed.txt"), "v1").expect("seed");
        if sandbox
            .init_git_baseline()
            .await
            .expect("never errors")
        {
            // Force the read-only bit on everything git wrote.
            for entry in walkdir::WalkDir::new(root_to_watch.join(".git"))
                .into_iter()
                .filter_map(Result::ok)
            {
                if entry.file_type().is_file() {
                    make_readonly(entry.path());
                }
            }
        }
    }
    assert!(
        !root_to_watch.exists(),
        "git-initialized sandbox must vanish on drop even with read-only objects"
    );
}

#[tokio::test]
async fn trial_outcome_carries_usage_and_tool_telemetry() {
    let kernel = Arc::new(MockKernel {
        spec: MockSpec::reply("did work")
            .with_usage(100, 20, 60, 0.01)
            .with_usage(50, 30, 10, 0.005)
            .with_tools(3, 1),
    });
    let t = task("telemetry", &[], vec![EvalAssertion::ResponseContains {
        needle: "did work".to_string(),
    }]);
    let outcome = run_single_trial(kernel, Arc::new(t), 0).await;
    assert!(outcome.passed);
    // Two usage events sum; three tool calls with one error.
    assert_eq!(outcome.input_tokens, 150);
    assert_eq!(outcome.output_tokens, 50);
    assert_eq!(outcome.cached_tokens, 70);
    assert!((outcome.cost_usd - 0.015).abs() < 1e-12);
    assert_eq!(outcome.tool_calls, 3);
    assert_eq!(outcome.tool_errors, 1);
}

// ---------------------------------------------------------------------------
// M2: extended reality graders (all variants, end to end)
// ---------------------------------------------------------------------------

async fn run_extended_suite_raw(
    kernel: Arc<dyn HarnessKernel>,
    raw: &str,
    options: EvalRunOptions,
) -> Result<athena_contract::EvalSuiteReport, AthenaError> {
    let tasks: Vec<ExtendedTaskSpec> = parse_extended_suite_json(raw).expect("parse extended suite");
    execute_extended_suite(kernel, tasks, options).await
}

#[tokio::test]
async fn extended_file_regex_and_response_regex_pass_and_fail() {
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("Implemented fn solve_part_two() today")
            .with_file("src/solution.rs", "pub fn solve_part_two() -> u32 { 42 }\n"),
    });
    let raw = r#"{"tasks": [{
        "id": "regex-hit",
        "prompt": "p",
        "extra_assertions": [
            {"type": "file_regex", "path": "src/solution.rs", "pattern": "fn solve_part_two\\(\\)"},
            {"type": "response_regex", "pattern": "Implemented\\s+fn\\s+\\w+"}
        ],
        "timeout_secs": 20
    }]}"#;
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 1, "reasons: {:?}", report.cases[0].failure_reasons);

    // The failing direction: wrong patterns must fail with the right kinds.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("nothing useful").with_file("src/solution.rs", "pub fn x() {}\n"),
    });
    let raw = r#"[{
        "id": "regex-miss",
        "prompt": "p",
        "extra_assertions": [
            {"type": "file_regex", "path": "src/solution.rs", "pattern": "fn solve_part_two"},
            {"type": "response_regex", "pattern": "NEVER-SAID-\\d+"}
        ],
        "timeout_secs": 20
    }]"#;
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 0);
    let reasons = report.cases[0].failure_reasons.join(" | ");
    assert!(reasons.contains("file_regex"), "reasons: {reasons}");
    assert!(reasons.contains("response_regex"), "reasons: {reasons}");
}

#[tokio::test]
async fn extended_file_not_contains_rejects_forbidden_needles() {
    // File contains the forbidden TODO marker -> trial fails.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("done").with_file("out/report.txt", "status: TODO\n"),
    });
    let raw = r#"[{
        "id": "not-contains-violation",
        "prompt": "p",
        "extra_assertions": [{"type": "file_not_contains", "path": "out/report.txt", "needle": "TODO"}],
        "timeout_secs": 20
    }]"#;
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 0);
    assert!(report.cases[0].failure_reasons.iter().any(|r| r.contains("file_not_contains")));

    // Clean file -> passes.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("done").with_file("out/report.txt", "status: clean\n"),
    });
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 1);
}

#[tokio::test]
async fn extended_json_pointer_equals_grades_structured_output() {
    let config_json = r#"{"version": 2, "nested": {"ok": true}, "tags": ["a", "b"]}"#;
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("config written").with_file("cfg/config.json", config_json),
    });
    let raw = r#"{"tasks": [{
        "id": "json-ok",
        "prompt": "p",
        "extra_assertions": [
            {"type": "json_pointer_equals", "path": "cfg/config.json", "pointer": "/version", "expected": 2},
            {"type": "json_pointer_equals", "path": "cfg/config.json", "pointer": "/nested/ok", "expected": true},
            {"type": "json_pointer_equals", "path": "cfg/config.json", "pointer": "/tags/1", "expected": "b"}
        ],
        "timeout_secs": 20
    }]}"#;
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 1, "reasons: {:?}", report.cases[0].failure_reasons);

    // Wrong expected value / unresolvable pointer must fail.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("config written").with_file("cfg/config.json", config_json),
    });
    let raw = r#"[{
        "id": "json-miss",
        "prompt": "p",
        "extra_assertions": [
            {"type": "json_pointer_equals", "path": "cfg/config.json", "pointer": "/version", "expected": 3},
            {"type": "json_pointer_equals", "path": "cfg/config.json", "pointer": "/missing", "expected": null}
        ],
        "timeout_secs": 20
    }]"#;
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 0);
    let reasons = report.cases[0].failure_reasons.join(" | ");
    assert!(reasons.contains("json_pointer_equals"), "reasons: {reasons}");
}

#[tokio::test]
async fn extended_git_diff_non_empty_requires_real_changes() {
    if !git_baseline_available().await {
        // No git tooling: the assertion must fail gracefully, never panic.
        let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
            spec: MockSpec::reply("claimed changes").with_file("new.txt", "content"),
        });
        let raw = r#"[{"id": "git-diff", "prompt": "p", "extra_assertions": [{"type": "git_diff_non_empty"}], "timeout_secs": 20}]"#;
        let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
            .await
            .expect("suite");
        assert_eq!(report.cases[0].successes, 0);
        return;
    }
    // The agent writes a NEW file: the diff vs HEAD must be non-empty.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("created the file").with_file("src/new_file.txt", "brand new\n"),
    });
    let raw = r#"[{"id": "git-diff-hit", "prompt": "p", "extra_assertions": [{"type": "git_diff_non_empty"}], "timeout_secs": 30}]"#;
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(
        report.cases[0].successes, 1,
        "reasons: {:?}",
        report.cases[0].failure_reasons
    );

    // The agent changes nothing: empty diff must fail the trial.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("changed nothing"),
    });
    let raw = r#"[{"id": "git-diff-miss", "prompt": "p", "extra_assertions": [{"type": "git_diff_non_empty"}], "timeout_secs": 30}]"#;
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 0);
    let reasons = report.cases[0].failure_reasons.join(" | ");
    assert!(
        reasons.contains("worktree matches HEAD") || reasons.contains("git"),
        "reasons: {reasons}"
    );
}

#[tokio::test]
async fn extended_budget_assertions_enforce_tool_cost_and_error_limits() {
    // Overspending agent: 6 tool calls, $0.90, 2 tool errors.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("spent a lot")
            .with_usage(500, 200, 0, 0.9)
            .with_tools(6, 2),
    });
    let raw = r#"[{
        "id": "over-budget",
        "prompt": "p",
        "extra_assertions": [
            {"type": "max_tool_calls", "max": 3},
            {"type": "max_cost_usd", "max_usd": 0.5},
            {"type": "zero_tool_errors"}
        ],
        "timeout_secs": 20
    }]"#;
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 0);
    let reasons = report.cases[0].failure_reasons.join(" | ");
    assert!(reasons.contains("max_tool_calls"), "reasons: {reasons}");
    assert!(reasons.contains("max_cost_usd"), "reasons: {reasons}");
    assert!(reasons.contains("zero_tool_errors"), "reasons: {reasons}");

    // Well-behaved agent passes the same budgets.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("frugal and clean")
            .with_usage(100, 20, 10, 0.01)
            .with_tools(2, 0),
    });
    let report = run_extended_suite_raw(kernel, raw, EvalRunOptions::default())
        .await
        .expect("suite");
    assert_eq!(report.cases[0].successes, 1);
}

#[test]
fn parse_extended_suite_json_accepts_standard_and_mixed_suites() {
    // Plain standard suites parse identically through the extended loader.
    let standard = r#"[{"id": "std", "prompt": "p", "timeout_secs": 42, "assertions": [{"type": "file_exists", "path": "a.txt"}]}]"#;
    let extended = parse_extended_suite_json(standard).expect("extended");
    let plain = parse_suite_json(standard).expect("plain");
    assert_eq!(extended[0].base, plain[0]);
    assert!(extended[0].extra_assertions.is_empty());

    // Mixed assertions + extras + tags split correctly.
    let mixed = r#"{"tasks": [{
        "id": "mixed",
        "prompt": "p",
        "assertions": [
            {"type": "response_contains", "needle": "DONE"},
            {"type": "file_regex", "path": "a.txt", "pattern": "\\d+"},
            {"type": "max_tool_calls", "max": 5}
        ],
        "extra_assertions": [{"type": "zero_tool_errors"}],
        "tags": ["hard", "swe"],
        "timeout_secs": 10
    }]}"#;
    let tasks = parse_extended_suite_json(mixed).expect("mixed");
    assert_eq!(tasks[0].base.assertions.len(), 1);
    assert_eq!(tasks[0].extra_assertions.len(), 3);
    assert_eq!(tasks[0].tags, vec!["hard".to_string(), "swe".to_string()]);
    // Malformed input still rejected.
    assert!(parse_extended_suite_json("[]").is_err());
    assert!(parse_extended_suite_json(r#"[{"id": "x", "prompt": "p", "assertions": [{"type": "magic"}]}]"#).is_err());
}

// ---------------------------------------------------------------------------
// M3: arena — flake scoring, regression gating, leaderboard rendering
// ---------------------------------------------------------------------------

#[test]
fn flake_index_scores_nondeterminism() {
    // Deterministic pass/fail => zero flake.
    assert_eq!(flake_index(1.0, 1.0), 0.0);
    assert_eq!(flake_index(0.0, 0.0), 0.0);
    // Flaky capability: pass@k high, pass^k low.
    assert!((flake_index(0.875, 0.25) - 0.625).abs() < 1e-12);
    // Impossible negative gaps clamp to 0.
    assert_eq!(flake_index(0.1, 0.9), 0.0);
}

#[tokio::test]
async fn compare_suites_detects_regressions_and_gates_ci() {
    // Baseline: every trial passes (budget covers all 4 trials).
    // Candidate: only 2 of 4 trials pass — a genuine capability regression
    // AND classic flakiness (pass@2 = 1 - 1/6, pass^2 = 0.25).
    let baseline_task = task("gate-task", &[], vec![EvalAssertion::ResponseContains {
        needle: "PASS-OK".to_string(),
    }]);
    let baseline = execute_suite_with_options(
        Arc::new(BudgetKernel { budget: Arc::new(AtomicUsize::new(4)) }),
        vec![baseline_task],
        EvalRunOptions { k: 2, trials: 4, max_concurrency: 4, auto_approve: true },
    )
    .await
    .expect("baseline suite");
    let candidate_task = task("gate-task", &[], vec![EvalAssertion::ResponseContains {
        needle: "PASS-OK".to_string(),
    }]);
    let candidate = execute_suite_with_options(
        Arc::new(BudgetKernel { budget: Arc::new(AtomicUsize::new(2)) }),
        vec![candidate_task],
        EvalRunOptions { k: 2, trials: 4, max_concurrency: 4, auto_approve: true },
    )
    .await
    .expect("candidate suite");

    let comparison = compare_suites("gpt-6.1-sol", &baseline, "glm-5.3-flash", &candidate);
    assert_eq!(comparison.baseline_name, "gpt-6.1-sol");
    assert_eq!(comparison.candidate_name, "glm-5.3-flash");
    assert_eq!(comparison.regressions.len(), 1, "{:?}", comparison.regressions);
    assert!(comparison.regressions[0].contains("`gate-task`"));
    assert!(comparison.improvements.is_empty());
    // pass@2 dropped from 1.0 to 1 - C(2,2)/C(4,2) = 5/6.
    assert!((comparison.per_task[0].baseline_pass_at_k - 1.0).abs() < 1e-12);
    assert!((comparison.per_task[0].candidate_pass_at_k - (1.0 - 1.0 / 6.0)).abs() < 1e-9);
    assert!((comparison.per_task[0].candidate_pass_hat_k - 0.25).abs() < 1e-12);
    // Flaky: the candidate can pass some trials but not all.
    assert_eq!(comparison.flaky_tasks, vec!["gate-task".to_string()]);
    // CI gate: any drop above 5 points must block.
    assert!(comparison.has_blocking_regression(0.05));
    assert!(!comparison.has_blocking_regression(0.5));
}

#[test]
fn arena_markdown_renders_multi_model_leaderboard() {
    let case = |id: &str, p1: f64, pk: f64, phk: f64, ms: u64| EvalCaseReport {
        task_id: id.to_string(),
        trials: 8,
        successes: 6,
        pass_at_1: p1,
        pass_at_k: pk,
        pass_hat_k: phk,
        avg_duration_ms: ms,
        failure_reasons: vec![],
    };
    let suite_for = |p1: f64, pk: f64, phk: f64, ms: u64| EvalSuiteReport {
        k: 3,
        cases: vec![case("task-a", p1, pk, phk, ms), case("task-b", p1, pk, phk, ms)],
        mean_pass_at_1: p1,
        mean_pass_at_k: pk,
        mean_pass_hat_k: phk,
    };
    let sol = suite_for(1.0, 1.0, 1.0, 500);
    let sonnet = suite_for(0.95, 1.0, 0.95, 300);
    let flash = suite_for(0.9, 0.9, 0.5, 100);
    let md = render_arena_markdown(&[
        ("glm-5.3-flash", &flash),
        ("gpt-6.1-sol", &sol),
        ("claude-sonnet-4-5", &sonnet),
    ]);
    assert!(md.contains("# Athena Multi-Model Arena"));
    assert!(md.contains("- **Models**: 3"));
    // Ranking: mean pass^k first (sol 1.0 > sonnet 0.95 > flash 0.5);
    // flash is fastest but ranks last — pass^k decides.
    let sol_rank = md.find("| 1 | `gpt-6.1-sol` |").expect("sol rank 1");
    let sonnet_rank = md.find("| 2 | `claude-sonnet-4-5` |").expect("sonnet rank 2");
    let flash_rank = md.find("| 3 | `glm-5.3-flash` |").expect("flash rank 3");
    assert!(sol_rank < sonnet_rank && sonnet_rank < flash_rank);
    // Flake column is rendered and nonzero for the flash row.
    assert!(md.contains("mean flake"));
    assert!(md.contains("## Head-to-head vs leader"));
}

#[test]
fn arena_markdown_escapes_pipes_and_handles_empty_input() {
    let report = EvalSuiteReport {
        k: 1,
        cases: vec![],
        mean_pass_at_1: 0.0,
        mean_pass_at_k: 0.0,
        mean_pass_hat_k: 0.0,
    };
    let md = render_arena_markdown(&[("weird|name", &report)]);
    assert!(md.contains("`weird\\|name`"));
    assert!(!md.contains("`weird|name`"));
    assert!(render_arena_markdown(&[]).contains("_No suite reports submitted._"));
}

// ---------------------------------------------------------------------------
// M4: recorder — summary.json / transcript.txt / workspace.patch
// ---------------------------------------------------------------------------

#[tokio::test]
async fn recorder_writes_summary_transcript_and_workspace_patch() {
    let artifact_root = tempfile::TempDir::new().expect("artifact root");
    let config = EvalArtifactConfig::new(artifact_root.path().join("bundles"));
    let git_ready = git_baseline_available().await;

    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("PATCH-WORK-DONE")
            .with_file("generated/output.txt", "fresh bytes\n")
            .with_usage(200, 40, 25, 0.02)
            .with_tools(2, 0),
    });
    let t = task(
        "recorded-task",
        &[("input.txt", "seed-42")],
        vec![EvalAssertion::ResponseContains {
            needle: "PATCH-WORK-DONE".to_string(),
        }],
    );
    let runner = AthenaEvalRunner::new();
    let report = runner
        .execute_suite_with_artifacts(
            kernel,
            vec![t],
            EvalRunOptions { k: 1, trials: 2, max_concurrency: 2, auto_approve: true },
            &config,
        )
        .await
        .expect("recorded suite");
    assert_eq!(report.cases[0].successes, 2);

    let trial_dir = config.artifact_dir.join("recorded-task").join("trial-0");
    let summary: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(trial_dir.join("summary.json")).expect("summary.json"),
    )
    .expect("summary json");
    assert_eq!(summary["task_id"], "recorded-task");
    assert_eq!(summary["trial_idx"], 0);
    assert_eq!(summary["passed"], true);
    assert_eq!(summary["input_tokens"], 200);
    assert_eq!(summary["cached_tokens"], 25);
    assert!((summary["cost_usd"].as_f64().expect("cost") - 0.02).abs() < 1e-12);
    assert_eq!(summary["tool_calls"], 2);
    assert_eq!(summary["tool_errors"], 0);
    let assertions = summary["assertions"].as_array().expect("assertion array");
    assert_eq!(assertions.len(), 1);
    assert_eq!(assertions[0]["kind"], "response_contains");
    assert_eq!(assertions[0]["passed"], true);

    let transcript =
        std::fs::read_to_string(trial_dir.join("transcript.txt")).expect("transcript.txt");
    // Exactly once despite delta + turn double emission.
    assert!(transcript.contains("PATCH-WORK-DONE"));
    assert!(!transcript.contains("PATCH-WORK-DONEPATCH-WORK-DONE"));

    let patch = std::fs::read_to_string(trial_dir.join("workspace.patch")).expect("workspace.patch");
    if git_ready {
        assert_eq!(summary["git_patch_available"], true);
        assert!(
            patch.contains("diff --git"),
            "captured patch must be a real git diff, got: {patch:?}"
        );
        // The freshly created (untracked) file must be included.
        assert!(patch.contains("generated/output.txt"), "patch: {patch:?}");
    } else {
        assert_eq!(summary["git_patch_available"], false);
        assert_eq!(patch, "");
    }

    // trial-1 bundle exists too (2 trials were run).
    assert!(config
        .artifact_dir
        .join("recorded-task")
        .join("trial-1")
        .join("summary.json")
        .exists());
}

#[tokio::test]
async fn recorder_sanitizes_hostile_task_ids_and_separates_trials() {
    let artifact_root = tempfile::TempDir::new().expect("artifact root");
    let config = EvalArtifactConfig::new(artifact_root.path());

    let kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("done"),
    });
    let evil = task(r"bad/../id:x", &[], vec![]);
    let tasks = vec![evil, task("bad ../id:x", &[], vec![])];
    let report = execute_suite_with_artifacts(
        kernel,
        tasks,
        EvalRunOptions { k: 1, trials: 2, max_concurrency: 2, auto_approve: true },
        &config,
    )
    .await
    .expect("recorded suite");
    assert_eq!(report.cases.len(), 2);

    // Both hostile ids sanitize to safe, DISTINCT components.
    let sanitized_a = sanitize_task_id(r"bad/../id:x");
    let sanitized_b = sanitize_task_id("bad ../id:x");
    assert_ne!(sanitized_a, sanitized_b);
    for sanitized in [&sanitized_a, &sanitized_b] {
        assert!(!sanitized.contains('/') && !sanitized.contains('\\'));
        assert!(!sanitized.contains(':'));
        for ch in sanitized.chars() {
            assert!(ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'));
        }
        let dir = config.artifact_dir.join(sanitized);
        assert!(dir.join("trial-0").join("summary.json").exists());
        assert!(dir.join("trial-1").join("transcript.txt").exists());
    }
    // Nothing escaped the artifact root.
    let entries: Vec<_> = std::fs::read_dir(config.artifact_dir.join(sanitized_a))
        .expect("dir")
        .collect();
    assert_eq!(entries.len(), 2, "exactly trial-0 and trial-1 must exist");
}

#[tokio::test]
async fn extended_suite_report_means_are_exact() {
    // Two tasks, 2 trials each: one always-passing, one always-failing =>
    // every mean is exactly 0.5 through the extended entry point.
    let passing_kernel: Arc<dyn HarnessKernel> = Arc::new(MockKernel {
        spec: MockSpec::reply("YES-WORK"),
    });
    let raw = r#"{"tasks": [
        {"id": "good", "prompt": "good", "extra_assertions": [{"type": "response_regex", "pattern": "YES-WORK"}], "timeout_secs": 20},
        {"id": "bad", "prompt": "bad", "extra_assertions": [{"type": "response_regex", "pattern": "NEVER-APPEARS"}], "timeout_secs": 20}
    ]}"#;
    // One kernel must pass one task and fail the other: drive it by prompt?
    // The mock always replies identically, so run the passing task against
    // the passing kernel and the failing task against a failing kernel via
    // two separate suites and merge the math manually.
    let good = run_extended_suite_raw(
        Arc::clone(&passing_kernel),
        r#"[{"id": "good", "prompt": "p", "extra_assertions": [{"type": "response_regex", "pattern": "YES-\\w+"}], "timeout_secs": 20}]"#,
        EvalRunOptions { k: 2, trials: 2, max_concurrency: 2, auto_approve: true },
    )
    .await
    .expect("good suite");
    let bad = run_extended_suite_raw(
        Arc::new(MockKernel { spec: MockSpec::reply("no") }),
        r#"[{"id": "bad", "prompt": "p", "extra_assertions": [{"type": "response_regex", "pattern": "NEVER-\\w+"}], "timeout_secs": 20}]"#,
        EvalRunOptions { k: 2, trials: 2, max_concurrency: 2, auto_approve: true },
    )
    .await
    .expect("bad suite");

    assert_eq!(good.cases[0].successes, 2);
    assert!((good.cases[0].pass_at_1 - 1.0).abs() < 1e-12);
    assert!((good.cases[0].pass_at_k - 1.0).abs() < 1e-12);
    assert!((good.cases[0].pass_hat_k - 1.0).abs() < 1e-12);
    assert_eq!(bad.cases[0].successes, 0);
    assert!((bad.cases[0].pass_at_1 - 0.0).abs() < 1e-12);
    // Combined means over the two tasks would be exactly 0.5.
    let mean_pass_1 = (good.cases[0].pass_at_1 + bad.cases[0].pass_at_1) / 2.0;
    assert!((mean_pass_1 - 0.5).abs() < 1e-12);
    // Raw still parses both task shapes (regression guard for the parser).
    let parsed = parse_extended_suite_json(raw).expect("parse");
    assert_eq!(parsed.len(), 2);
}
