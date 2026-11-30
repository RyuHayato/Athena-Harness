//! One config schema shared by CLI defaults, model switching and doctor.
use std::{collections::BTreeMap, path::{Path, PathBuf}};
use athena_contract::{ModelTarget, ReasoningEffort, SandboxMode, ServiceTier, WireProtocol};
use athena_protocols::paths::{apply_protocol_defaults, resolve_model_target};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelProfile {
    pub provider: String,
    pub model: String,
    pub base_url: Option<String>,
    pub protocol: WireProtocol,
    /// Explicit context window override; protocol defaults apply when absent.
    pub max_context_tokens: Option<usize>,
    /// Explicit output cap override; protocol defaults apply when absent.
    pub max_output_tokens: Option<usize>,
    /// Environment variable holding the API key, overriding the provider default.
    pub api_key_env: Option<String>,
    /// Extra HTTP headers sent with every request to this profile.
    pub custom_headers: BTreeMap<String, String>,
}
impl Default for ModelProfile {
    fn default() -> Self {
        Self {
            provider: "openai".into(),
            model: "gpt-6.1-sol".into(),
            base_url: None,
            protocol: WireProtocol::OpenaiResponses,
            max_context_tokens: None,
            max_output_tokens: None,
            api_key_env: None,
            custom_headers: BTreeMap::new(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AthenaConfig {
    pub model: String,
    pub effort: ReasoningEffort,
    pub tier: ServiceTier,
    pub sandbox: SandboxMode,
    pub verification: bool,
    /// Terminal UI theme (`athena-mythic`, `parchment-light`, `claude-dark`, `kitty-mocha`).
    pub theme: String,
    pub profiles: BTreeMap<String, ModelProfile>,
    /// Ordered model fallbacks tried when the primary profile fails.
    pub fallback_chain: Vec<String>,
    /// Per-phase model overrides keyed by `index|plan|implement|interactive_edit|verify`.
    pub phase_overrides: BTreeMap<String, String>,
    /// Extra `POST /models` style endpoints probed by `models discover`.
    pub discovery_urls: Vec<String>,
    /// Session budget guardrails; unset means unlimited.
    pub max_session_cost_usd: Option<f64>,
    pub max_session_tokens: Option<u64>,
}
impl Default for AthenaConfig {
    fn default() -> Self {
        Self {
            model: "gpt-6.1-sol".into(),
            effort: ReasoningEffort::High,
            tier: ServiceTier::Standard,
            sandbox: SandboxMode::Restricted,
            verification: true,
            theme: "athena-mythic".into(),
            profiles: BTreeMap::from([
                ("gpt-6.1-sol".into(), ModelProfile::default()),
                ("anthropic".into(), ModelProfile { provider: "anthropic".into(), model: "claude-sonnet-4-5".into(), protocol: WireProtocol::AnthropicMessages, ..Default::default() }),
                ("glm-5.3-flash".into(), ModelProfile { provider: "zhipu".into(), model: "glm-5.3-flash".into(), protocol: WireProtocol::OpenaiChatCompletions, base_url: Some("https://open.bigmodel.cn/api/paas/v4".into()), max_context_tokens: Some(1_000_000), max_output_tokens: Some(32_768), ..Default::default() }),
                ("custom".into(), ModelProfile { provider: "custom".into(), model: "local-model".into(), protocol: WireProtocol::OpenaiChatCompletions, base_url: Some("http://localhost:8000/v1".into()), ..Default::default() }),
                ("agy".into(), ModelProfile { provider: "agy".into(), model: "agy".into(), protocol: WireProtocol::CliBridge, ..Default::default() }),
                ("claude-cli".into(), ModelProfile { provider: "claude".into(), model: "claude".into(), protocol: WireProtocol::CliBridge, ..Default::default() }),
                ("codex-cli".into(), ModelProfile { provider: "codex".into(), model: "codex".into(), protocol: WireProtocol::CliBridge, ..Default::default() }),
            ]),
            fallback_chain: Vec::new(),
            phase_overrides: BTreeMap::new(),
            discovery_urls: Vec::new(),
            max_session_cost_usd: None,
            max_session_tokens: None,
        }
    }
}
impl AthenaConfig {
    pub fn load(cwd: &Path) -> anyhow::Result<Self> {
        let user = dirs::config_dir().map(|p| p.join("athena/athena.toml"));
        Self::load_paths(cwd, user.as_deref())
    }
    pub fn load_paths(cwd: &Path, user: Option<&Path>) -> anyhow::Result<Self> {
        let mut value = toml::Value::try_from(Self::default())?;
        if let Some(path) = user.filter(|p| p.is_file()) { merge(&mut value, read(path)?); }
        let mut paths = Vec::new();
        for parent in cwd.ancestors() { paths.push(parent.join("athena.toml")); if parent.join(".git").exists() { break; } }
        paths.reverse();
        for path in paths.into_iter().filter(|p| p.is_file()) { merge(&mut value, read(&path)?); }
        let config: Self = value.try_into()?; config.target(None)?; Ok(config)
    }
    pub fn target(&self, model: Option<&str>) -> anyhow::Result<ModelTarget> {
        let model = model.unwrap_or(&self.model);
        anyhow::ensure!(!model.trim().is_empty(), "model cannot be empty");
        // Raw ids infer their wire protocol (`claude-*` speaks Anthropic
        // /v1/messages; `agy`/`claude-cli`/`codex-cli` are CLI bridges).
        let mut target = resolve_model_target(Some(model));
        let profile = self.profiles.get(model);
        if let Some(profile) = profile {
            target.provider_id.clone_from(&profile.provider); target.model_id.clone_from(&profile.model);
            target.base_url.clone_from(&profile.base_url); target.wire_protocol = profile.protocol;
            target.custom_headers = profile.custom_headers.clone();
        }
        anyhow::ensure!(!target.model_id.trim().is_empty(), "model cannot be empty");
        if let Some(url) = &target.base_url { anyhow::ensure!(url.starts_with("http://") || url.starts_with("https://"), "profile base_url must use HTTP or HTTPS"); }
        target.reasoning_effort = Some(self.effort); target.service_tier = Some(self.tier);
        let (context_override, output_override) = profile
            .map(|p| (p.max_context_tokens, p.max_output_tokens))
            .unwrap_or((None, None));
        apply_protocol_defaults(&mut target, context_override, output_override);
        Ok(target)
    }
    /// The model id configured for `phase` (`implement`, `verify`, ...), falling
    /// back to the default model when no phase override matches.
    pub fn model_for_phase(&self, phase: &str) -> String {
        self.phase_overrides.get(phase).cloned().unwrap_or_else(|| self.model.clone())
    }
}
fn read(path: &Path) -> anyhow::Result<toml::Value> {
    use anyhow::Context; toml::from_str(&std::fs::read_to_string(path)?).with_context(|| format!("invalid config {}", path.display()))
}
fn merge(base: &mut toml::Value, overlay: toml::Value) {
    match (base, overlay) {
        (toml::Value::Table(base), toml::Value::Table(overlay)) => for (key, value) in overlay { if let Some(old) = base.get_mut(&key) { merge(old, value); } else { base.insert(key, value); } },
        (base, overlay) => *base = overlay,
    }
}
pub fn parse_effort(s: &str) -> anyhow::Result<ReasoningEffort> { Ok(match s { "low" => ReasoningEffort::Low, "medium" => ReasoningEffort::Medium, "high" => ReasoningEffort::High, "xhigh" => ReasoningEffort::Xhigh, "max" => ReasoningEffort::Max, _ => anyhow::bail!("effort must be low|medium|high|xhigh|max") }) }
pub fn parse_tier(s: &str) -> anyhow::Result<ServiceTier> { Ok(match s { "flex" => ServiceTier::Flex, "standard" => ServiceTier::Standard, "fast" => ServiceTier::Fast, "ultrafast" => ServiceTier::Ultrafast, _ => anyhow::bail!("tier must be flex|standard|fast|ultrafast") }) }
#[derive(Debug, Clone, Serialize)]
pub struct Diagnostic { pub name: String, pub ok: bool, pub required: bool, pub detail: String }

/// All accepted credential environment variable names for HTTP wire protocols,
/// matching `athena_providers::vault::AuthVault` (including Z.ai <-> Zhipu aliasing).
fn credential_envs(provider: &str, api_key_env: Option<&str>) -> Vec<String> {
    if let Some(explicit) = api_key_env {
        return vec![explicit.to_owned(), format!("{explicit}S")];
    }
    match provider {
        "anthropic" => vec!["ANTHROPIC_API_KEY".into(), "ANTHROPIC_API_KEYS".into()],
        "custom" => vec!["CUSTOM_OPENAI_API_KEY".into(), "CUSTOM_OPENAI_API_KEYS".into()],
        "zhipu" => vec![
            "ZHIPU_API_KEY".into(),
            "ZHIPU_API_KEYS".into(),
            "ZAI_API_KEY".into(),
            "ZAI_API_KEYS".into(),
        ],
        "zai" => vec![
            "ZAI_API_KEY".into(),
            "ZAI_API_KEYS".into(),
            "ZHIPU_API_KEY".into(),
            "ZHIPU_API_KEYS".into(),
        ],
        _ => vec!["OPENAI_API_KEY".into(), "OPENAI_API_KEYS".into()],
    }
}

fn is_localhost_url(base_url: Option<&str>) -> bool {
    let Some(url) = base_url else { return false };
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or("");
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    let host = if let Some(after) = host_port.strip_prefix('[') {
        after.split(']').next().unwrap_or("")
    } else {
        host_port.split(':').next().unwrap_or("")
    };
    host.eq_ignore_ascii_case("localhost")
        || host.ends_with(".localhost")
        || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// The bridge binary a CliBridge profile shells out to.
fn bridge_binary(provider: &str, model: &str) -> String {
    match provider {
        "agy" => "agy".into(),
        "claude" => "claude".into(),
        "codex" => "codex".into(),
        _ => model.to_owned(),
    }
}

pub fn doctor(cwd: &Path) -> Vec<Diagnostic> {
    let mut out = vec![Diagnostic { name: "workspace".into(), ok: cwd.is_dir(), required: true, detail: cwd.display().to_string() }];
    match AthenaConfig::load(cwd) {
        Ok(config) => {
            out.push(Diagnostic { name: "config".into(), ok: true, required: true, detail: format!("model={} effort={} tier={} sandbox={:?} verification={} theme={}", config.model, config.effort.as_api_str(), config.tier.as_api_str(), config.sandbox, config.verification, config.theme) });
            if let Ok(target) = config.target(None) {
                let profile = config.profiles.get(&config.model);
                if target.wire_protocol == WireProtocol::CliBridge {
                    // CLI bridges authenticate through their own binary; check the
                    // bridge is installed instead of demanding an API key.
                    let binary = bridge_binary(&target.provider_id, &target.model_id);
                    let found = command_on_path(&binary);
                    out.push(Diagnostic {
                        name: "credentials".into(),
                        ok: found,
                        required: true,
                        detail: if found {
                            format!("{binary} is available on PATH (CLI bridge manages its own credentials)")
                        } else {
                            format!("{binary} is not on PATH; install the CLI bridge used by profile `{}`", config.model)
                        },
                    });
                } else {
                    let candidates = credential_envs(
                        profile.map(|p| p.provider.as_str()).unwrap_or(target.provider_id.as_str()),
                        profile.and_then(|p| p.api_key_env.as_deref()),
                    );
                    let primary = candidates.first().map(String::as_str).unwrap_or("OPENAI_API_KEY");
                    let localhost = is_localhost_url(target.base_url.as_deref());
                    let matched = candidates
                        .iter()
                        .find(|name| std::env::var(name).is_ok_and(|v| !v.trim().is_empty()));
                    out.push(Diagnostic {
                        name: "credentials".into(),
                        ok: matched.is_some() || localhost,
                        required: !localhost,
                        detail: if let Some(found) = matched {
                            format!("{found} is set")
                        } else if localhost {
                            format!("{primary} not set (optional for localhost endpoint {})", target.base_url.as_deref().unwrap_or(""))
                        } else {
                            format!("{primary} is not set")
                        },
                    });
                }
            }
        }
        Err(error) => out.push(Diagnostic { name: "config".into(), ok: false, required: true, detail: error.to_string() }),
    }
    let user_path: PathBuf = dirs::config_dir().unwrap_or_default().join("athena/athena.toml");
    out.push(Diagnostic { name: "user_config".into(), ok: true, required: false, detail: user_path.display().to_string() });
    for program in ["git", "agy", "claude", "codex", "athena"] {
        let found = command_on_path(program);
        let detail = if program == "athena" && !found {
            "athena itself is not on PATH (informational; invoke it via cargo or an absolute path)".into()
        } else if found {
            "available on PATH".into()
        } else {
            "not found on PATH (optional)".into()
        };
        out.push(Diagnostic { name: format!("optional:{program}"), ok: true, required: false, detail });
    }
    out
}
fn command_on_path(program: &str) -> bool {
    let Some(path) = std::env::var_os("PATH") else { return false; };
    std::env::split_paths(&path).any(|directory| {
        let base = directory.join(program);
        if base.is_file() { return true; }
        cfg!(windows) && [".exe", ".cmd", ".bat"].iter().any(|suffix| directory.join(format!("{program}{suffix}")).is_file())
    })
}
