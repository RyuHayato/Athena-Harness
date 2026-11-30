//! Composition root binary (`athena`) linking all Athena Harness crates.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use athena_cli::config::AthenaConfig;
use athena_context::{AthenaContextEngine, BudgetPolicy};
use athena_contract::{SandboxMode, TaskPhase};
use athena_eval::AthenaEvalRunner;
use athena_memory::AthenaMemoryStore;
use athena_protocols::{paths::normalize_canonical_path, AthenaProtocolHub};
use athena_providers::MultiProtocolRouter;
use athena_runtime::AthenaKernel;
use athena_tools::AthenaToolset;

#[derive(Debug, Default)]
struct StartupHints {
    cwd: Option<PathBuf>,
    yolo: bool,
}

/// Inspect `-C`/`--cwd` and `--yolo` before building providers and kernel so
/// `athena.toml` settings (fallback chain, phase overrides, budgets, sandbox,
/// verification) take effect on startup without interfering with Clap `--help`.
fn parse_startup_hints(args: impl IntoIterator<Item = OsString>) -> StartupHints {
    let mut hints = StartupHints::default();
    let mut iter = args.into_iter().skip(1).peekable();
    while let Some(arg) = iter.next() {
        let text = arg.to_string_lossy();
        if text == "--" {
            break;
        }
        if text == "-C" || text == "--cwd" {
            if let Some(next) = iter.next() {
                hints.cwd = Some(PathBuf::from(next));
            }
        } else if let Some(rest) = text.strip_prefix("--cwd=") {
            hints.cwd = Some(PathBuf::from(rest));
        } else if text == "--yolo" || text == "--dangerously-bypass-approvals" {
            hints.yolo = true;
        }
    }
    hints
}

fn parse_phase_key(key: &str) -> Option<TaskPhase> {
    match key.trim().to_ascii_lowercase().as_str() {
        "index" => Some(TaskPhase::Index),
        "plan" => Some(TaskPhase::Plan),
        "implement" => Some(TaskPhase::Implement),
        "interactive_edit" | "interactive-edit" => Some(TaskPhase::InteractiveEdit),
        "verify" => Some(TaskPhase::Verify),
        _ => None,
    }
}

fn build_router(config: &AthenaConfig, context: Arc<AthenaContextEngine>) -> MultiProtocolRouter {
    let mut router = MultiProtocolRouter::new_default();
    if router.fallback_chain().is_empty() && !config.fallback_chain.is_empty() {
        let mut chain = Vec::new();
        for entry in &config.fallback_chain {
            if let Ok(target) = config.target(Some(entry)) {
                chain.push(target);
            }
        }
        if !chain.is_empty() {
            router = router.with_fallback_chain(chain);
        }
    }
    for (phase_key, profile_or_model) in &config.phase_overrides {
        if let (Some(phase), Ok(target)) = (
            parse_phase_key(phase_key),
            config.target(Some(profile_or_model)),
        ) {
            router = router.with_phase_override(phase, target);
        }
    }
    if !config.discovery_urls.is_empty() {
        router = router.with_discovery_probe_urls(config.discovery_urls.clone());
    }
    router.with_request_preflight(move |request| {
        let input = athena_context::budget::estimate_request_tokens(request) as u64;
        let cost = athena_providers::vault::TokenPricing::model_cost_usd(
            &request.target.model_id,
            input,
            0,
            0,
            request.target.max_output_tokens as u64,
            request.target.service_tier,
        );
        context.check_request_budget(request, cost)
    })
}

fn build_context_engine(config: &AthenaConfig) -> AthenaContextEngine {
    let env_cost = std::env::var("ATHENA_MAX_COST_USD")
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0);
    let env_tokens = std::env::var("ATHENA_MAX_TOKENS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| *v > 0);
    let policy = BudgetPolicy {
        max_session_cost_usd: env_cost.or(config.max_session_cost_usd),
        max_session_tokens: env_tokens.or(config.max_session_tokens),
        ..BudgetPolicy::default()
    };
    AthenaContextEngine::new().with_budget_policy(policy)
}

fn load_startup_config(cwd_hint: Option<&Path>) -> AthenaConfig {
    let raw = cwd_hint
        .map(Path::to_path_buf)
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."));
    let normalized = normalize_canonical_path(&raw).unwrap_or(raw);
    AthenaConfig::load(&normalized).unwrap_or_default()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let hints = parse_startup_hints(std::env::args_os());
    let config = load_startup_config(hints.cwd.as_deref());

    let data_dir = std::env::var_os("ATHENA_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            dirs::data_local_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("athena-harness")
        });
    std::fs::create_dir_all(&data_dir)?;
    let db_path = data_dir.join("state.db");
    let memory_db_path = data_dir.join("memory.db");

    let context = Arc::new(build_context_engine(&config));
    let provider = Arc::new(build_router(&config, Arc::clone(&context)));
    let toolset = Arc::new(AthenaToolset::new());
    let protocols = Arc::new(AthenaProtocolHub::new());
    let memory = Arc::new(AthenaMemoryStore::open(memory_db_path)?);
    let eval = Arc::new(AthenaEvalRunner::new());
    let sandbox_mode = if hints.yolo {
        SandboxMode::Bypass
    } else {
        config.sandbox
    };
    let kernel = Arc::new(
        AthenaKernel::open(
            db_path,
            provider,
            context,
            toolset,
            protocols.clone(),
            protocols.clone(),
        )?
        .with_memory(memory)
        .with_eval(eval)
        .with_sandbox_mode(sandbox_mode)
        .with_verification(config.verification),
    );

    athena_cli::run_from_env(kernel, protocols).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_hints_extract_cwd_and_yolo_before_double_dash() {
        let args = [
            "athena",
            "-C",
            "D:/Harness",
            "--yolo",
            "--",
            "-C",
            "ignored",
        ]
        .into_iter()
        .map(OsString::from);
        let hints = parse_startup_hints(args);
        assert_eq!(hints.cwd, Some(PathBuf::from("D:/Harness")));
        assert!(hints.yolo);
    }

    #[tokio::test]
    async fn production_router_refuses_an_unpriced_request_under_a_usd_cap() {
        use athena_contract::{ModelInvocationRequest, ModelTarget, ProviderAdapter};
        let context = Arc::new(AthenaContextEngine::new().with_budget_policy(BudgetPolicy {
            max_session_cost_usd: Some(5.0),
            ..BudgetPolicy::default()
        }));
        let router = build_router(&AthenaConfig::default(), context).with_fallback_chain(Vec::new());
        let request = ModelInvocationRequest {
            session_id: "unpriced".into(),
            target: ModelTarget {
                model_id: "unpriced-fixture".into(),
                base_url: Some("http://127.0.0.1:0".into()),
                ..ModelTarget::gpt_6_1_sol_default()
            },
            static_system_blocks: vec![], tools: vec![], turns: vec![],
            previous_response_id: None, store: false,
        };
        assert!(matches!(router.stream(request).await,
            Err(athena_contract::AthenaError::Config(message)) if message.contains("unknown") && message.contains("USD")));
    }

    #[test]
    fn build_router_and_context_honor_athena_config() {
        let mut config = AthenaConfig {
            fallback_chain: vec!["anthropic".into()],
            max_session_cost_usd: Some(2.5),
            max_session_tokens: Some(100_000),
            ..AthenaConfig::default()
        };
        config
            .phase_overrides
            .insert("plan".into(), "anthropic".into());

        let context = Arc::new(build_context_engine(&config));
        let router = build_router(&config, Arc::clone(&context));
        assert_eq!(router.fallback_chain().len(), 1);
        assert_eq!(router.fallback_chain()[0].provider_id, "anthropic");

        assert_eq!(context.budget_policy().max_session_cost_usd, Some(2.5));
        assert_eq!(context.budget_policy().max_session_tokens, Some(100_000));
    }
}
