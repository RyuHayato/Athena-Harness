//! Read-only startup policy, before any bookkeeping directory or database open.
use std::path::PathBuf;
use athena_cli::CliArgs;
use athena_runtime::research::{inspect_persisted_scopes_readonly, validate_storage_outside};
use athena_protocols::paths::normalize_canonical_path;
use athena_cli::ExecutionBackendArg;
use athena_runtime::execution::{ExecutionBackendRequest, inspect_persisted_execution_readonly, SessionExecutionFactory};

pub(crate) struct StartupPlan {
    pub cwd: PathBuf,
    pub data_dir: PathBuf,
    pub db_path: PathBuf,
    pub memory_db_path: PathBuf,
    pub research: bool,
    pub isolated: bool,
    pub execution_request: Option<ExecutionBackendRequest>,
}

pub(crate) fn prepare(args: &CliArgs, data_dir: PathBuf) -> anyhow::Result<StartupPlan> {
    args.validate_question_command()?;
    let mut cwd = normalize_canonical_path(&args.cwd.clone().unwrap_or(std::env::current_dir()?))?;
    let question_session = args.command.as_ref().and_then(athena_cli::commands::Command::question_session_id);
    let operation_session = args.command.as_ref().and_then(athena_cli::commands::Command::persisted_session_id);
    anyhow::ensure!(!args.research || args.command.is_none() || question_session.is_some(), "research safety: subcommands are unavailable in a research session");
    anyhow::ensure!(!args.research || args.worktree.is_none(), "research safety: worktree creation is unavailable in a research session");
    anyhow::ensure!(args.resume.is_none() || args.worktree.is_none(), "--resume and --worktree cannot be combined");
    let db_path = data_dir.join("state.db");
    let memory_db_path = data_dir.join("memory.db");
    let paths = [data_dir.clone(), db_path.clone(), memory_db_path.clone()];
    // Protect an explicit research workspace even if an existing database
    // cannot be inspected. Never retry policy inspection with a writable open.
    if args.research { validate_storage_outside(&paths, &[cwd.clone()])?; }
    let scopes = inspect_persisted_scopes_readonly(&db_path)?;
    if let Some(athena_cli::commands::Command::Export { session_id, .. }) = args.command.as_ref() {
        anyhow::ensure!(!scopes.iter().any(|s| s.session_id == *session_id && s.research_mode), "research safety: exporting a research session is unavailable");
        anyhow::ensure!(!inspect_persisted_execution_readonly(&db_path, session_id)?.is_some_and(|s| s.descriptor.is_some()), "isolated backend unavailable: export is unsupported");
    }
    let mut roots: Vec<_> = scopes.iter().filter(|s| s.research_mode).map(|s| s.cwd.clone()).collect();
    let mut research = args.research;
    if let Some(id) = args.resume.as_deref().or(operation_session) {
        let scope = scopes.iter().find(|s| s.session_id == id)
            .ok_or_else(|| anyhow::anyhow!("session not found: {id}"))?;
        anyhow::ensure!(!args.research || scope.research_mode, "research safety: an ordinary session cannot be converted by --research; create a new research session");
        cwd = normalize_canonical_path(&scope.cwd)?;
        research = scope.research_mode;
    }
    if research { roots.push(cwd.clone()); }
    anyhow::ensure!(!research || args.command.is_none() || question_session.is_some(), "research safety: subcommands are unavailable in a research session");
    // This includes persisted research roots on ordinary startup and when
    // --research is omitted while resuming an existing research session.
    validate_storage_outside(&paths, &roots)?;
    // Inspect the persisted backend before workspace config, directory creation,
    // SQLite writable opens, or any protocol/provider setup. Malformed never means Host.
    let persisted = if let Some(id) = args.resume.as_deref().or(operation_session) {
        Some(inspect_persisted_execution_readonly(&db_path, id)?
            .ok_or_else(|| anyhow::anyhow!("session not found: {id}"))?)
    } else { None };
    let stored = persisted.as_ref().and_then(|p| p.descriptor.as_ref());
    if persisted.is_some() {
        anyhow::ensure!(!matches!((args.execution_backend, stored.is_some()), (Some(ExecutionBackendArg::Host), true) | (Some(ExecutionBackendArg::Isolated), false)), "execution backend mismatch; a persisted session cannot change backend");
    }
    let isolated = stored.is_some() || args.execution_backend == Some(ExecutionBackendArg::Isolated);
    let mut execution_request = match args.execution_backend {
        Some(ExecutionBackendArg::Host) => Some(ExecutionBackendRequest::Host),
        Some(ExecutionBackendArg::Isolated) => Some(ExecutionBackendRequest::Isolated { backend_id: "docker".into(), config: None }),
        None => None,
    };
    if isolated {
        args.validate_isolated_entry()?;
        anyhow::ensure!(!research, "isolated backend unavailable: research is unsupported");
        validate_storage_outside(&paths, &[cwd.clone()])?;
        let supplied = args.isolated_config.as_deref().map(|path| crate::execution::load_external(path, &cwd)).transpose()?;
        if let Some(stored) = stored {
            let normalized = crate::execution::Factory.validate(&stored.backend_id, &stored.config, &cwd)?;
            anyhow::ensure!(normalized == stored.config, "persisted isolated configuration is not canonical");
            anyhow::ensure!(supplied.as_ref().is_none_or(|value| value == &stored.config), "isolated config mismatch; resume must use the persisted descriptor");
        } else { anyhow::ensure!(supplied.is_some(), "fresh isolated sessions require --isolated-config"); }
        if args.execution_backend == Some(ExecutionBackendArg::Isolated) {
            execution_request = Some(ExecutionBackendRequest::Isolated { backend_id: "docker".into(), config: supplied });
        }
    }
    Ok(StartupPlan { cwd, data_dir, db_path, memory_db_path, research, isolated, execution_request })
}
