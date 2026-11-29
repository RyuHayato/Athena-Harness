//! One config schema shared by CLI defaults, model switching and doctor.
use std::{collections::BTreeMap, path::{Path, PathBuf}};
use athena_contract::{EditStrategy, ModelTarget, ReasoningEffort, SandboxMode, ServiceTier, WireProtocol};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelProfile { pub provider: String, pub model: String, pub base_url: Option<String>, pub protocol: WireProtocol }
impl Default for ModelProfile {
    fn default() -> Self { Self { provider: "openai".into(), model: "gpt-6.1-sol".into(), base_url: None, protocol: WireProtocol::OpenaiResponses } }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AthenaConfig {
    pub model: String,
    pub effort: ReasoningEffort,
    pub tier: ServiceTier,
    pub sandbox: SandboxMode,
    pub verification: bool,
    pub profiles: BTreeMap<String, ModelProfile>,
}
impl Default for AthenaConfig {
    fn default() -> Self {
        Self { model: "gpt-6.1-sol".into(), effort: ReasoningEffort::High, tier: ServiceTier::Standard, sandbox: SandboxMode::Restricted, verification: true, profiles: BTreeMap::from([
            ("gpt-6.1-sol".into(), ModelProfile::default()),
            ("anthropic".into(), ModelProfile { provider: "anthropic".into(), model: "claude-sonnet-4-5".into(), protocol: WireProtocol::AnthropicMessages, base_url: None }),
            ("custom".into(), ModelProfile { provider: "custom".into(), model: "local-model".into(), protocol: WireProtocol::OpenaiChatCompletions, base_url: Some("http://localhost:8000/v1".into()) }),
            ("agy".into(), ModelProfile { provider: "agy".into(), model: "agy".into(), protocol: WireProtocol::CliBridge, base_url: None }),
            ("claude-cli".into(), ModelProfile { provider: "claude".into(), model: "claude".into(), protocol: WireProtocol::CliBridge, base_url: None }),
            ("codex-cli".into(), ModelProfile { provider: "codex".into(), model: "codex".into(), protocol: WireProtocol::CliBridge, base_url: None }),
        ]) }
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
        let mut target = ModelTarget::gpt_6_1_sol_default();
        if let Some(profile) = self.profiles.get(model) {
            target.provider_id.clone_from(&profile.provider); target.model_id.clone_from(&profile.model);
            target.base_url.clone_from(&profile.base_url); target.wire_protocol = profile.protocol;
        } else { target.model_id = model.into(); }
        anyhow::ensure!(!target.model_id.trim().is_empty(), "model cannot be empty");
        if let Some(url) = &target.base_url { anyhow::ensure!(url.starts_with("http://") || url.starts_with("https://"), "profile base_url must use HTTP or HTTPS"); }
        target.reasoning_effort = Some(self.effort); target.service_tier = Some(self.tier);
        target.preferred_edit_strategy = match target.wire_protocol {
            WireProtocol::OpenaiResponses => EditStrategy::ApplyPatch,
            WireProtocol::AnthropicMessages => EditStrategy::StrReplace,
            WireProtocol::OpenaiChatCompletions | WireProtocol::CliBridge => EditStrategy::Hashline,
        };
        target.supports_deferred_tools = target.wire_protocol == WireProtocol::AnthropicMessages;
        target.supports_model_context_api = target.wire_protocol == WireProtocol::OpenaiResponses; Ok(target)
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
pub fn doctor(cwd: &Path) -> Vec<Diagnostic> {
    let mut out = vec![Diagnostic { name: "workspace".into(), ok: cwd.is_dir(), required: true, detail: cwd.display().to_string() }];
    match AthenaConfig::load(cwd) {
        Ok(config) => {
            out.push(Diagnostic { name: "config".into(), ok: true, required: true, detail: format!("model={} effort={} tier={} sandbox={:?} verification={}", config.model, config.effort.as_api_str(), config.tier.as_api_str(), config.sandbox, config.verification) });
            if let Ok(target) = config.target(None) {
                let key = match target.provider_id.as_str() { "anthropic" => "ANTHROPIC_API_KEY", "custom" => "CUSTOM_OPENAI_API_KEY", _ => "OPENAI_API_KEY" };
                out.push(Diagnostic { name: "credentials".into(), ok: std::env::var_os(key).is_some(), required: true, detail: format!("{key} {}", if std::env::var_os(key).is_some() { "is set" } else { "is not set" }) });
            }
        }
        Err(error) => out.push(Diagnostic { name: "config".into(), ok: false, required: true, detail: error.to_string() }),
    }
    let user_path: PathBuf = dirs::config_dir().unwrap_or_default().join("athena/athena.toml");
    out.push(Diagnostic { name: "user_config".into(), ok: true, required: false, detail: user_path.display().to_string() });
    for program in ["git", "agy", "claude", "codex"] {
        let found = command_on_path(program);
        out.push(Diagnostic { name: format!("optional:{program}"), ok: true, required: false, detail: if found { "available on PATH".into() } else { "not found on PATH (optional)".into() } });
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
