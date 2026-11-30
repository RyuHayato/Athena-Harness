//! Shared benchmark-suite parsing and `pass@k` / `pass^k` report rendering for the
//! gateway (`POST /v1/bench`), the MCP server (`athena_run_benchmark`), and the CLI
//! (`athena bench`).

use athena_contract::{AthenaError, EvalSuiteReport, EvalTaskSpec};
use serde_json::{json, Value};

/// Applied when a suite task omits `timeout_secs`.
pub const DEFAULT_TASK_TIMEOUT_SECS: u64 = 300;

/// Parse either a bare `[EvalTaskSpec, ...]` array or a `{"tasks": [...]}` suite
/// document, defaulting `timeout_secs` and `id` when omitted.
pub fn parse_eval_tasks(value: &Value) -> Result<Vec<EvalTaskSpec>, AthenaError> {
    let items = if let Some(tasks) = value.get("tasks").filter(|tasks| tasks.is_array()) {
        tasks.as_array()
    } else if value.is_array() {
        value.as_array()
    } else {
        None
    }
    .ok_or_else(|| AthenaError::Config("suite requires a `tasks` array of eval task specs".into()))?;
    if items.is_empty() {
        return Err(AthenaError::Config("suite requires at least one eval task".into()));
    }
    let mut tasks = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let Some(fields) = item.as_object() else {
            return Err(AthenaError::Config(format!("invalid eval task {index}: expected an object")));
        };
        if fields.contains_key("extra_assertions") {
            return Err(AthenaError::Config(format!(
                "invalid eval task {index}: `extra_assertions` is unsupported by scored benchmark ingress"
            )));
        }
        if item.get("prompt").and_then(Value::as_str).is_none_or(|prompt| prompt.trim().is_empty()) {
            return Err(AthenaError::Config(format!("invalid eval task {index}: `prompt` must be a nonempty string")));
        }
        if item.get("assertions").and_then(Value::as_array).is_none_or(Vec::is_empty) {
            return Err(AthenaError::Config(format!("invalid eval task {index}: scored tasks require at least one `assertions` entry")));
        }
        if item.get("id").is_some_and(|id| !id.is_string()) {
            return Err(AthenaError::Config(format!("invalid eval task {index}: `id` must be a string")));
        }
        let mut item = item.clone();
        if item.get("timeout_secs").is_none() {
            item["timeout_secs"] = json!(DEFAULT_TASK_TIMEOUT_SECS);
        }
        if item.get("id").and_then(Value::as_str).is_none_or(str::is_empty) {
            item["id"] = json!(format!("task-{}", index + 1));
        }
        let spec: EvalTaskSpec = serde_json::from_value(item)
            .map_err(|error| AthenaError::Config(format!("invalid eval task {index}: {error}")))?;
        tasks.push(spec);
    }
    Ok(tasks)
}

/// `k` trials per task, clamped to a sane 1..=64 band.
pub fn parse_k(value: &Value) -> usize {
    value.get("k").and_then(Value::as_u64).unwrap_or(1).clamp(1, 64) as usize
}

/// Parallel task execution width, clamped to the swarm-verified 1..=64 band.
/// Accepts `max_concurrency` (gateway/CLI) and `maxConcurrency` (MCP) spellings.
pub fn parse_concurrency(value: &Value) -> usize {
    value.get("max_concurrency").or_else(|| value.get("maxConcurrency"))
        .and_then(Value::as_u64).unwrap_or(4).clamp(1, 64) as usize
}

/// Compute a wall-clock timeout budget for a benchmark suite from the individual
/// task `timeout_secs` budgets, trial count `k`, and concurrency limit.
pub fn benchmark_timeout(tasks: &[EvalTaskSpec], k: usize, max_concurrency: usize) -> std::time::Duration {
    let conc = max_concurrency.max(1) as u64;
    let total_trial_secs: u64 = tasks
        .iter()
        .map(|task| task.timeout_secs.max(1).saturating_mul(k.max(1) as u64))
        .fold(0u64, u64::saturating_add);
    let max_single = tasks.iter().map(|t| t.timeout_secs.max(1)).max().unwrap_or(DEFAULT_TASK_TIMEOUT_SECS);
    let parallel_secs = total_trial_secs.div_ceil(conc).max(max_single);
    std::time::Duration::from_secs(parallel_secs.saturating_add(60).max(DEFAULT_TASK_TIMEOUT_SECS))
}

fn truncate(value: &str, width: usize) -> String {
    if value.chars().count() <= width { value.to_owned() } else { value.chars().take(width - 2).collect::<String>() + ".." }
}

/// Render an ASCII table of `pass@1` / `pass@k` / `pass^k` per case plus suite means.
pub fn render_suite_table(report: &EvalSuiteReport) -> String {
    let mut out = format!(
        "Suite (k={k}) · pass@1 {:.1}% · pass@{k} {:.1}% · pass^{k} {:.1}%\n",
        report.mean_pass_at_1 * 100.0,
        report.mean_pass_at_k * 100.0,
        report.mean_pass_hat_k * 100.0,
        k = report.k,
    );
    out.push_str("task                   trials passes  pass@1  pass@k  pass^k   avg_ms\n");
    out.push_str("---------------------- ------ ------ ------- ------- ------- --------\n");
    for case in &report.cases {
        out.push_str(&format!(
            "{:<22} {:>6} {:>6} {:>6.1}% {:>6.1}% {:>6.1}% {:>8}\n",
            truncate(&case.task_id, 22),
            case.trials,
            case.successes,
            case.pass_at_1 * 100.0,
            case.pass_at_k * 100.0,
            case.pass_hat_k * 100.0,
            case.avg_duration_ms,
        ));
        for reason in &case.failure_reasons {
            out.push_str(&format!("  ! {reason}\n"));
        }
    }
    out
}
