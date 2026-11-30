//! Wave-3 CLI coverage: `athena bench`, `athena memory`, TUI `/memory` + `/bench`,
//! and the updated plugin validation that includes the athena-eval skill.
use std::{path::PathBuf, sync::{Arc, Mutex}};

use async_trait::async_trait;
use athena_cli::{CliArgs, OutputFormat, commands::{self, MemoryCategoryArg, MemoryCommand}};
use athena_contract::*;
use chrono::Utc;
use clap::Parser;
use futures::stream;
use tempfile::TempDir;

struct Session;
#[async_trait]
impl HarnessSession for Session {
    fn session_id(&self) -> &str { "wave3-session" }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        Ok(Box::pin(stream::iter(vec![Ok(HarnessEvent::Notice {
            session_id: "wave3-session".into(), message: "noop".into(), timestamp: Utc::now(),
        })])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok("sha".into()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok("fork".into()) }
    async fn resolve_approval(&self, _: &str, _: ApprovalDecision) -> Result<(), AthenaError> { Ok(()) }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}

#[derive(Default)]
struct MemEngine {
    entries: Mutex<Vec<MemoryEntry>>,
    forgotten: Mutex<Vec<String>>,
}

#[async_trait]
impl MemoryEngine for MemEngine {
    async fn remember(&self, entry: MemoryEntry) -> Result<String, AthenaError> {
        let mut entries = self.entries.lock().unwrap();
        let id = if entry.id.is_empty() { format!("mem-{}", entries.len() + 1) } else { entry.id.clone() };
        entries.push(MemoryEntry { id: id.clone(), ..entry });
        Ok(id)
    }
    async fn recall(&self, query: &MemoryQuery) -> Result<Vec<MemoryEntry>, AthenaError> {
        let entries = self.entries.lock().unwrap();
        let needle = query.query.to_ascii_lowercase();
        Ok(entries.iter()
            .filter(|entry| needle.is_empty() || entry.key.to_ascii_lowercase().contains(&needle))
            .take(query.limit.max(1))
            .cloned()
            .collect())
    }
    async fn forget(&self, id: &str) -> Result<bool, AthenaError> {
        self.forgotten.lock().unwrap().push(id.to_owned());
        let mut entries = self.entries.lock().unwrap();
        let before = entries.len();
        entries.retain(|entry| entry.id != id);
        Ok(entries.len() != before)
    }
    async fn render_prompt_digest(&self, _cwd: &std::path::Path, _max_bytes: usize) -> Result<String, AthenaError> { Ok(String::new()) }
    fn memory_tools(&self) -> Vec<Arc<dyn Tool>> { Vec::new() }
}

struct Wave3Kernel {
    session: Arc<Session>,
    memory: Arc<MemEngine>,
    evals: Mutex<Vec<(Vec<EvalTaskSpec>, usize, usize)>>,
}

impl Wave3Kernel {
    fn new() -> Self { Self { session: Arc::new(Session), memory: Arc::new(MemEngine::default()), evals: Mutex::new(Vec::new()) } }
}

fn sample_report(k: usize) -> EvalSuiteReport {
    EvalSuiteReport {
        k,
        cases: vec![EvalCaseReport {
            task_id: "t1".into(), trials: k, successes: k - 1,
            pass_at_1: 0.75, pass_at_k: 0.9, pass_hat_k: 0.4, avg_duration_ms: 120,
            failure_reasons: vec!["assertion response_contains failed".into()],
        }],
        mean_pass_at_1: 0.75, mean_pass_at_k: 0.9, mean_pass_hat_k: 0.4,
    }
}

#[async_trait]
impl HarnessKernel for Wave3Kernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(self.session.clone()) }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(self.session.clone()) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
    fn memory_engine(&self) -> Option<Arc<dyn MemoryEngine>> { Some(self.memory.clone()) }
    async fn run_eval_suite(&self, tasks: Vec<EvalTaskSpec>, k: usize, max_concurrency: usize) -> Result<EvalSuiteReport, AthenaError> {
        self.evals.lock().unwrap().push((tasks, k, max_concurrency));
        Ok(sample_report(k))
    }
}

/// Kernel without memory or eval engines, exercising the configuration error paths.
struct BareKernel;
#[async_trait]
impl HarnessKernel for BareKernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Arc::new(Session)) }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Arc::new(Session)) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
}

fn kernel_dyn(kernel: Arc<Wave3Kernel>) -> Arc<dyn HarnessKernel> { kernel }

#[test]
fn parses_bench_and_memory_subcommands_with_defaults() {
    let args = CliArgs::try_parse_from(["athena", "bench", "--suite", "suite.json", "--k", "2", "--max-concurrency", "3", "--output", "report.json"]).unwrap();
    match args.command {
        Some(commands::Command::Bench { suite, k, max_concurrency, output }) => {
            assert_eq!(suite, PathBuf::from("suite.json"));
            assert_eq!(k, 2);
            assert_eq!(max_concurrency, 3);
            assert_eq!(output, Some(PathBuf::from("report.json")));
        }
        other => panic!("expected bench command, got {other:?}"),
    }
    let defaults = CliArgs::try_parse_from(["athena", "bench", "--suite", "suite.json"]).unwrap();
    match defaults.command {
        Some(commands::Command::Bench { k, max_concurrency, output, .. }) => {
            assert_eq!(k, 1); assert_eq!(max_concurrency, 4); assert_eq!(output, None);
        }
        other => panic!("expected bench defaults, got {other:?}"),
    }
    let remember = CliArgs::try_parse_from([
        "athena", "memory", "remember", "--category", "bug-postmortem", "--key", "eval-flake",
        "--content", "never sleep before asserting", "--global",
    ]).unwrap();
    match remember.command {
        Some(commands::Command::Memory { command: MemoryCommand::Remember { category, key, content, global } }) => {
            assert!(matches!(category, MemoryCategoryArg::BugPostmortem));
            assert_eq!(key, "eval-flake");
            assert_eq!(content, "never sleep before asserting");
            assert!(global);
        }
        other => panic!("expected memory remember, got {other:?}"),
    }
    for argv in [
        vec!["athena", "memory", "remember", "--category", "architecture-fact", "--key", "k", "--content", "c"],
        vec!["athena", "memory", "remember", "--category", "user-preference", "--key", "k", "--content", "c"],
        vec!["athena", "memory", "remember", "--category", "command-recipe", "--key", "k", "--content", "c"],
        vec!["athena", "memory", "recall", "rust lifetimes"],
        vec!["athena", "memory", "recall", "rust", "--global", "--limit", "5"],
        vec!["athena", "memory", "forget", "mem-1"],
    ] {
        assert!(CliArgs::try_parse_from(argv.clone()).is_ok(), "argv should parse: {argv:?}");
    }
    assert!(CliArgs::try_parse_from(["athena", "memory", "remember", "--category", "shopping-list", "--key", "k", "--content", "c"]).is_err());
    assert!(CliArgs::try_parse_from(["athena", "memory"]).is_err(), "memory requires a subcommand");
}

#[tokio::test]
async fn bench_command_runs_suite_writes_report_and_forwards_k() {
    let temp = TempDir::new().unwrap();
    let cwd = temp.path();
    let suite = cwd.join("suite.json");
    std::fs::write(&suite, r#"[{"id":"t1","prompt":"make the test pass","assertions":[{"type":"response_contains","needle":"pass"}]},{"prompt":"second task id is synthesized","assertions":[{"type":"file_exists","path":"README.md"}]}]"#).unwrap();
    let report_path = cwd.join("report.json");
    let kernel = Arc::new(Wave3Kernel::new());
    commands::run(
        commands::Command::Bench { suite: suite.clone(), k: 2, max_concurrency: 3, output: Some(report_path.clone()) },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Text,
    ).await.unwrap();
    {
        let evals = kernel.evals.lock().unwrap();
        assert_eq!(evals.len(), 1);
        assert_eq!(evals[0].1, 2);
        assert_eq!(evals[0].2, 3);
        assert_eq!(evals[0].0.len(), 2);
        assert_eq!(evals[0].0[0].timeout_secs, 300, "suite parser must default timeout_secs");
        assert_eq!(evals[0].0[1].id, "task-2");
    }
    let report: EvalSuiteReport = serde_json::from_str(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
    assert_eq!(report.k, 2);
    assert_eq!(report.cases[0].failure_reasons.len(), 1);
    // JSON output format prints the report instead of the table; both parse back identically.
    commands::run(
        commands::Command::Bench { suite, k: 1, max_concurrency: 1, output: None },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Json,
    ).await.unwrap();
    assert_eq!(kernel.evals.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn bench_command_rejects_bad_ranges_and_missing_eval_engine() {
    let temp = TempDir::new().unwrap();
    let cwd = temp.path();
    let suite = cwd.join("suite.json");
    std::fs::write(&suite, r#"[{"prompt":"anything","assertions":[{"type":"response_contains","needle":"ok"}]}]"#).unwrap();
    let kernel = Arc::new(Wave3Kernel::new());
    let error = commands::run(
        commands::Command::Bench { suite: suite.clone(), k: 0, max_concurrency: 4, output: None },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Text,
    ).await.unwrap_err();
    assert!(error.to_string().contains("k must be between 1 and 64"));
    let error = commands::run(
        commands::Command::Bench { suite: suite.clone(), k: 1, max_concurrency: 65, output: None },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Text,
    ).await.unwrap_err();
    assert!(error.to_string().contains("max-concurrency must be between 1 and 64"));
    std::fs::write(&suite, r#"{"tasks":[]}"#).unwrap();
    let error = commands::run(
        commands::Command::Bench { suite: suite.clone(), k: 1, max_concurrency: 1, output: None },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Text,
    ).await.unwrap_err();
    assert!(error.to_string().contains("at least one eval task"));
    std::fs::write(&suite, r#"[{"prompt":"anything","assertions":[{"type":"response_contains","needle":"ok"}]}]"#).unwrap();
    let error = commands::run(
        commands::Command::Bench { suite, k: 1, max_concurrency: 1, output: None },
        Arc::new(BareKernel) as Arc<dyn HarnessKernel>, cwd, OutputFormat::Text,
    ).await.unwrap_err();
    assert!(error.to_string().contains("eval engine not configured"));
}

#[tokio::test]
async fn memory_commands_remember_recall_and_forget_with_workspace_scope() {
    let temp = TempDir::new().unwrap();
    let cwd = temp.path();
    let kernel = Arc::new(Wave3Kernel::new());
    commands::run(
        commands::Command::Memory { command: MemoryCommand::Remember {
            category: MemoryCategoryArg::CommandRecipe, key: "verify-wave3".to_owned(),
            content: "cargo test -p athena-protocols -p athena-cli".to_owned(), global: false } },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Text,
    ).await.unwrap();
    commands::run(
        commands::Command::Memory { command: MemoryCommand::Remember {
            category: MemoryCategoryArg::UserPreference, key: "style".to_owned(),
            content: "prefer small diffs".to_owned(), global: true } },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Json,
    ).await.unwrap();
    {
        let entries = kernel.memory.entries.lock().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].workspace, Some(cwd.to_path_buf()), "workspace scope defaults to cwd");
        assert_eq!(entries[0].category, MemoryCategory::CommandRecipe);
        assert_eq!(entries[1].workspace, None, "--global must drop the workspace scope");
        assert_eq!(entries[1].category, MemoryCategory::UserPreference);
    }

    let recalled = kernel.memory.recall(&MemoryQuery { query: "verify".into(), workspace: Some(cwd.to_path_buf()), category: None, limit: 10 }).await.unwrap();
    assert_eq!(recalled.len(), 1);
    assert_eq!(recalled[0].key, "verify-wave3");
    commands::run(
        commands::Command::Memory { command: MemoryCommand::Recall { query: "verify".into(), global: false, limit: 10 } },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Text,
    ).await.unwrap();
    commands::run(
        commands::Command::Memory { command: MemoryCommand::Forget { id: "mem-2".into() } },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Text,
    ).await.unwrap();
    assert_eq!(*kernel.memory.forgotten.lock().unwrap(), vec!["mem-2".to_owned()]);
    let error = commands::run(
        commands::Command::Memory { command: MemoryCommand::Forget { id: "ghost".into() } },
        kernel_dyn(kernel.clone()), cwd, OutputFormat::Text,
    ).await.unwrap_err();
    assert!(error.to_string().contains("memory entry not found: ghost"));
}

#[tokio::test]
async fn memory_commands_require_a_configured_engine() {
    let temp = TempDir::new().unwrap();
    let error = commands::run(
        commands::Command::Memory { command: MemoryCommand::Recall { query: "x".into(), global: false, limit: 5 } },
        Arc::new(BareKernel) as Arc<dyn HarnessKernel>, temp.path(), OutputFormat::Text,
    ).await.unwrap_err();
    assert!(error.to_string().contains("memory engine not configured"));
}

#[test]
fn suite_table_renders_pass_at_k_and_pass_hat_k_columns() {
    let table = athena_protocols::bench::render_suite_table(&sample_report(2));
    assert!(table.contains("Suite (k=2)"));
    assert!(table.contains("pass@1"));
    assert!(table.contains("pass@2"));
    assert!(table.contains("pass^2"));
    assert!(table.contains("t1"));
    assert!(table.contains("75.0%"));
    assert!(table.contains("! assertion response_contains failed"));
    let long = "a-very-long-task-identifier-that-keeps-going-and-going";
    let mut report = sample_report(1);
    report.cases[0].task_id = long.into();
    let table = athena_protocols::bench::render_suite_table(&report);
    assert!(table.lines().any(|line| line.contains("a-very-long-task-ide..")), "{table}");
}

mod tui {
    use athena_cli::tui::state::{Action, SLASH_COMMANDS, slash_command};

    #[test]
    fn slash_commands_parse_memory_query_and_bench_status() {
        assert_eq!(slash_command("/memory rust lifetimes").unwrap(), Action::Memory("rust lifetimes".into()));
        assert_eq!(slash_command("/memory eval flake").unwrap(), Action::Memory("eval flake".into()));
        assert_eq!(slash_command("/bench").unwrap(), Action::Bench);
        assert!(slash_command("/memory").is_err(), "bare /memory must print usage");
        assert!(slash_command("/bench extra").is_ok(), "/bench ignores extra arguments as status/help");
        assert!(SLASH_COMMANDS.contains(&"/memory"));
        assert!(SLASH_COMMANDS.contains(&"/bench"));
    }
}
