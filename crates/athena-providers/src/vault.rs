//! In-memory credential rotation. Secrets never implement Debug or Serialize.
use athena_contract::{AthenaError, ServiceTier};
use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
    time::{Duration, Instant},
};

struct KeyState {
    secret: String,
    disabled: bool,
    cooldown: Option<Instant>,
}
#[derive(Default)]
struct Pool {
    keys: Vec<KeyState>,
    cursor: usize,
}
impl Pool {
    fn add(&mut self, key: String) {
        if !self.keys.iter().any(|item| item.secret == key) {
            self.keys.push(KeyState {
                secret: key,
                disabled: false,
                cooldown: None,
            });
        }
    }
}

#[derive(Default)]
pub struct AuthVault {
    pools: Mutex<HashMap<String, Pool>>,
    /// Pools whose keys come from an explicit environment variable (a
    /// profile's `api_key_env`) instead of the provider-wide names.
    bound_envs: Mutex<HashMap<String, Vec<String>>>,
}

pub struct KeyLease {
    pub(crate) index: usize,
    secret: String,
}
impl KeyLease {
    pub fn secret(&self) -> &str {
        &self.secret
    }
}

/// Split a comma-separated credential environment value.
fn split_keys(value: &str) -> impl Iterator<Item = &str> {
    value.split(',').map(str::trim).filter(|s| !s.is_empty())
}

/// Resolve the pool name for a `*_API_KEY(S)` environment variable. The
/// aggregate `CUSTOM_OPENAI_*` variables stay bound to the `custom` pool so
/// they can never leak into an unrelated named provider.
fn provider_for_env(prefix: &str) -> Option<String> {
    match prefix {
        "CUSTOM_OPENAI" => Some("custom".into()),
        other if !other.is_empty() => Some(other.to_ascii_lowercase()),
        _ => None,
    }
}

/// Environment variable names for a provider pool, most specific first.
/// Shared with diagnostics through `athena_contract::credential_env_names`,
/// including Z.ai <-> Zhipu aliasing and the `custom` isolation rule.
fn env_names(provider: &str) -> Vec<String> {
    athena_contract::credential_env_names(provider)
}

impl AuthVault {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn from_env() -> Self {
        let mut pools = HashMap::new();
        // Register every `<PROVIDER>_API_KEYS` / `<PROVIDER>_API_KEY` pair so
        // pools such as OPENROUTER, GROQ, DEEPSEEK, or GEMINI work without a
        // hard-coded list. CUSTOM_OPENAI_* maps only to the `custom` pool.
        for (name, _) in std::env::vars_os() {
            if let Some(provider) = name.to_str().and_then(env_provider) {
                Self::load_env_pool(&mut pools, &provider);
            }
        }
        Self {
            pools: Mutex::new(pools),
            bound_envs: Mutex::default(),
        }
    }
    /// Draw `pool`'s keys from `env_name` alone (one key or a comma-separated
    /// list), never from the provider-wide `<PROVIDER>_API_KEY(S)` names. The
    /// variable is read lazily on first use, like every other pool. Invalid
    /// names bind the pool to nothing, so it can never fall back to a default.
    pub fn bind_env_pool(&self, pool: impl Into<String>, env_name: &str) {
        let names = athena_contract::profile_credential_env_names("", Some(env_name));
        self.bound_envs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(pool.into(), names);
    }
    fn pool_env_names(&self, provider: &str) -> Vec<String> {
        match self.bound_envs.lock().unwrap_or_else(|p| p.into_inner()).get(provider) {
            Some(bound) => bound.clone(),
            None => env_names(provider),
        }
    }
    pub fn register(&self, provider: impl Into<String>, key: impl Into<String>) {
        let key = key.into();
        if key.trim().is_empty() {
            return;
        }
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        pools.entry(provider.into()).or_default().add(key);
    }
    pub fn key_count(&self, provider: &str) -> usize {
        self.pools
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(provider)
            .map_or(0, |p| p.keys.len())
    }
    /// True when at least one key in the pool is neither disabled, cooling
    /// down, nor in `excluded`. The router uses this to keep rotating keys on
    /// HTTP 429 without burning the target circuit prematurely.
    pub(crate) fn has_healthy_untried(&self, provider: &str, excluded: &HashSet<usize>) -> bool {
        let pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        pools.get(provider).is_some_and(|pool| {
            pool.keys.iter().enumerate().any(|(index, key)| {
                !key.disabled
                    && !excluded.contains(&index)
                    && key.cooldown.is_none_or(|until| until <= now)
            })
        })
    }
    fn load_env_pool(pools: &mut HashMap<String, Pool>, provider: &str) {
        Self::load_named_env_pool(pools, provider, env_names(provider));
    }
    fn load_named_env_pool(pools: &mut HashMap<String, Pool>, provider: &str, names: Vec<String>) {
        if pools.contains_key(provider) {
            return;
        }
        // Publish the whole pool at once. A concurrent 429 retry must not
        // mistake a partially registered list for an exhausted provider.
        let mut pool = Pool::default();
        for name in names {
            if let Ok(value) = std::env::var(name) {
                for key in split_keys(&value) {
                    pool.add(key.to_owned());
                }
            }
        }
        if !pool.keys.is_empty() {
            pools.insert(provider.to_owned(), pool);
        }
    }
    pub fn acquire(&self, provider: &str) -> Result<Option<KeyLease>, AthenaError> {
        self.acquire_excluding(provider, &HashSet::new())
    }
    pub(crate) fn acquire_excluding(
        &self,
        provider: &str,
        excluded: &HashSet<usize>,
    ) -> Result<Option<KeyLease>, AthenaError> {
        let names = self.pool_env_names(provider);
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        Self::load_named_env_pool(&mut pools, provider, names);
        let Some(pool) = pools.get_mut(provider) else {
            return Ok(None);
        };
        let now = Instant::now();
        for offset in 0..pool.keys.len() {
            let index = (pool.cursor + offset) % pool.keys.len();
            let key = &pool.keys[index];
            if !key.disabled
                && !excluded.contains(&index)
                && key.cooldown.is_none_or(|until| until <= now)
            {
                let lease = KeyLease {
                    index,
                    secret: key.secret.clone(),
                };
                pool.cursor = (index + 1) % pool.keys.len();
                return Ok(Some(lease));
            }
        }
        if pool.keys.iter().all(|k| k.disabled) {
            Err(AthenaError::Auth {
                provider: provider.into(),
                message: "all registered keys are disabled".into(),
            })
        } else {
            let retry_after_secs = pool
                .keys
                .iter()
                .filter(|k| !k.disabled)
                .filter_map(|k| k.cooldown)
                .map(|until| {
                    until
                        .saturating_duration_since(now)
                        .as_secs()
                        .saturating_add(1)
                })
                .min();
            Err(AthenaError::RateLimited {
                provider: provider.into(),
                retry_after_secs,
            })
        }
    }
    pub fn report_status(
        &self,
        provider: &str,
        lease: &KeyLease,
        status: u16,
        retry_after_secs: Option<u64>,
    ) {
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(key) = pools
            .get_mut(provider)
            .and_then(|p| p.keys.get_mut(lease.index))
        {
            match status {
                401 | 403 => key.disabled = true,
                429 => {
                    key.cooldown = Instant::now().checked_add(Duration::from_secs(
                        retry_after_secs.unwrap_or(30).min(31_536_000),
                    ))
                }
                _ => {}
            }
        }
    }
}

fn env_provider(name: &str) -> Option<String> {
    let prefix = name
        .strip_suffix("_API_KEYS")
        .or_else(|| name.strip_suffix("_API_KEY"))?;
    provider_for_env(prefix)
}

/// Prices are integer microdollars per million tokens; multiplication gives
/// exact picodollars before the tier multiplier, without floating-point drift.
/// Saturating arithmetic keeps hostile token counts from panicking or wrapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenPricing {
    pub input: u64,
    pub cached_input: u64,
    /// Cache write (creation) rate; zero for providers without the concept.
    pub cache_write: u64,
    pub output: u64,
}
impl TokenPricing {
    pub const GPT_6_1_SOL: Self = Self {
        input: 2_000_000,
        cached_input: 100_000,
        cache_write: 0,
        output: 10_000_000,
    };
    pub const GPT_5: Self = Self {
        input: 1_250_000,
        cached_input: 125_000,
        cache_write: 0,
        output: 10_000_000,
    };
    pub const O_SERIES: Self = Self {
        input: 2_000_000,
        cached_input: 500_000,
        cache_write: 0,
        output: 8_000_000,
    };
    pub const CLAUDE_OPUS: Self = Self {
        input: 15_000_000,
        cached_input: 1_500_000,
        cache_write: 18_750_000,
        output: 75_000_000,
    };
    pub const CLAUDE_SONNET: Self = Self {
        input: 3_000_000,
        cached_input: 300_000,
        cache_write: 3_750_000,
        output: 15_000_000,
    };
    pub const CLAUDE_HAIKU: Self = Self {
        input: 1_000_000,
        cached_input: 100_000,
        cache_write: 1_250_000,
        output: 5_000_000,
    };
    /// Z.ai / Zhipu GLM-5 family list pricing (per million tokens, in
    /// microdollars): $0.60 input, $0.11 cached input, $2.20 output.
    pub const GLM_FLASH: Self = Self {
        input: 600_000,
        cached_input: 110_000,
        cache_write: 0,
        output: 2_200_000,
    };
    /// DeepSeek list pricing: $0.27 input, $0.07 cache read, $1.10 output.
    pub const DEEPSEEK: Self = Self {
        input: 270_000,
        cached_input: 70_000,
        cache_write: 0,
        output: 1_100_000,
    };

    /// Published per-family list pricing for the sanctioned model catalog.
    pub fn for_model(model_id: &str) -> Option<Self> {
        let model = model_id.to_ascii_lowercase();
        let family = |prefix: &str| {
            model
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(['-', '.']))
        };
        if family("gpt-6.1-sol") {
            return Some(Self::GPT_6_1_SOL);
        }
        if family("gpt-5") {
            return Some(Self::GPT_5);
        }
        if family("o3") || family("o4") {
            return Some(Self::O_SERIES);
        }
        if family("claude-opus") {
            return Some(Self::CLAUDE_OPUS);
        }
        if family("claude-sonnet") {
            return Some(Self::CLAUDE_SONNET);
        }
        if family("claude-haiku") {
            return Some(Self::CLAUDE_HAIKU);
        }
        if family("glm-5") {
            return Some(Self::GLM_FLASH);
        }
        if model.starts_with("deepseek") {
            return Some(Self::DEEPSEEK);
        }
        None
    }

    /// Preserve missing model pricing as `None`, including zero-token records.
    /// The frozen `StreamDelta::Usage.cost_usd: f64` cannot carry this state;
    /// callers must retain it separately when recording session budget usage.
    pub fn model_cost_usd(
        model_id: &str,
        input: u64,
        cached: u64,
        cache_write: u64,
        output: u64,
        tier: Option<ServiceTier>,
    ) -> Option<f64> {
        Self::for_model(model_id)
            .map(|price| price.cost_full_usd(input, cached, cache_write, output, tier))
    }

    pub fn cost_picodollars(
        self,
        input: u64,
        cached: u64,
        output: u64,
        tier: Option<ServiceTier>,
    ) -> u128 {
        self.cost_picodollars_full(input, cached, 0, output, tier)
    }

    /// Full-cost variant separating cache-write tokens (Anthropic cache
    /// creation) from plain input. Every product saturates instead of wrapping.
    pub fn cost_picodollars_full(
        self,
        input: u64,
        cached: u64,
        cache_write: u64,
        output: u64,
        tier: Option<ServiceTier>,
    ) -> u128 {
        let cached = cached.min(input);
        let plain_input = input.saturating_sub(cached);
        let base = (u128::from(plain_input) * u128::from(self.input))
            .saturating_add(u128::from(cached) * u128::from(self.cached_input))
            .saturating_add(u128::from(cache_write) * u128::from(self.cache_write))
            .saturating_add(u128::from(output) * u128::from(self.output));
        match tier.unwrap_or(ServiceTier::Standard) {
            ServiceTier::Flex => base / 2,
            ServiceTier::Standard => base,
            ServiceTier::Fast => base.saturating_mul(2),
            ServiceTier::Ultrafast => base.saturating_mul(6),
        }
    }
    pub fn cost_usd(self, input: u64, cached: u64, output: u64, tier: Option<ServiceTier>) -> f64 {
        self.cost_picodollars(input, cached, output, tier) as f64 / 1_000_000_000_000.0
    }
    pub fn cost_full_usd(
        self,
        input: u64,
        cached: u64,
        cache_write: u64,
        output: u64,
        tier: Option<ServiceTier>,
    ) -> f64 {
        self.cost_picodollars_full(input, cached, cache_write, output, tier) as f64
            / 1_000_000_000_000.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quarantines_and_disables_without_leaking_secrets() {
        let vault = AuthVault::new();
        vault.register("x", "first");
        vault.register("x", "second");
        let first = vault.acquire("x").unwrap().unwrap();
        vault.report_status("x", &first, 429, Some(60));
        let second = vault.acquire("x").unwrap().unwrap();
        assert_eq!(second.secret(), "second");
        vault.report_status("x", &second, 401, None);
        assert!(matches!(
            vault.acquire("x"),
            Err(AthenaError::RateLimited { .. })
        ));
        vault.report_status("x", &first, 403, None);
        assert!(matches!(vault.acquire("x"), Err(AthenaError::Auth { .. })));
    }
    #[test]
    fn exact_cached_and_tier_cost() {
        let price = TokenPricing::GPT_6_1_SOL;
        assert_eq!(price.cost_usd(1_000_000, 1_000_000, 1_000_000, None), 10.1);
        assert_eq!(
            price.cost_usd(1_000_000, 0, 1_000_000, Some(ServiceTier::Flex)),
            6.0
        );
        assert_eq!(
            price.cost_usd(1_000_000, 0, 1_000_000, Some(ServiceTier::Fast)),
            24.0
        );
        assert_eq!(
            price.cost_usd(1_000_000, 0, 1_000_000, Some(ServiceTier::Ultrafast)),
            72.0
        );
    }

    #[test]
    fn unknown_model_cost_is_not_a_free_usage_record() {
        for model in ["unknown-model", "gpt-6.2", "gpt-6.2-sol", "gpt-6.2-2026-11-30"] {
            for count in [0, 1, u64::MAX] {
                assert_eq!(TokenPricing::for_model(model), None);
                assert_eq!(TokenPricing::model_cost_usd(model, count, 0, 0, count, None), None);
            }
        }
        assert_eq!(TokenPricing::model_cost_usd("gpt-6.1-sol", 0, 0, 0, 0, None), Some(0.0));
        assert_eq!(
            TokenPricing::model_cost_usd("gpt-6.1-sol", 1_000_000, 0, 0, 1_000_000, None),
            Some(12.0)
        );
        assert_eq!(
            TokenPricing::model_cost_usd("claude-sonnet-4-5", 0, 0, 1_000_000, 0, None),
            Some(3.75)
        );
    }

    #[test]
    fn model_family_pricing_and_saturation() {
        assert_eq!(
            TokenPricing::for_model("gpt-6.1-sol-mini"),
            Some(TokenPricing::GPT_6_1_SOL)
        );
        assert_eq!(
            TokenPricing::for_model("gpt-5-nano"),
            Some(TokenPricing::GPT_5)
        );
        assert_eq!(
            TokenPricing::for_model("o4-mini"),
            Some(TokenPricing::O_SERIES)
        );
        assert_eq!(
            TokenPricing::for_model("claude-opus-4-5"),
            Some(TokenPricing::CLAUDE_OPUS)
        );
        assert_eq!(
            TokenPricing::for_model("claude-sonnet-4-5"),
            Some(TokenPricing::CLAUDE_SONNET)
        );
        assert_eq!(
            TokenPricing::for_model("claude-haiku-4"),
            Some(TokenPricing::CLAUDE_HAIKU)
        );
        assert_eq!(TokenPricing::for_model("unknown-model"), None);
        assert_eq!(TokenPricing::for_model("gpt-50"), None);
        assert_eq!(TokenPricing::for_model("o30"), None);
        assert_eq!(TokenPricing::for_model("CLAUDE-SONNETISH"), None);
        assert_eq!(
            TokenPricing::for_model("glm-5.3-flash"),
            Some(TokenPricing::GLM_FLASH)
        );
        assert_eq!(
            TokenPricing::for_model("GLM-5.3-Flash-Preview"),
            Some(TokenPricing::GLM_FLASH)
        );
        assert_eq!(TokenPricing::for_model("glm-50"), None);
        assert_eq!(TokenPricing::for_model("glm-4.6"), None);
        assert_eq!(
            TokenPricing::for_model("deepseek-chat"),
            Some(TokenPricing::DEEPSEEK)
        );
        assert_eq!(
            TokenPricing::for_model("DeepSeek-R2"),
            Some(TokenPricing::DEEPSEEK)
        );
        assert_eq!(
            TokenPricing::for_model("GPT-5.1"),
            Some(TokenPricing::GPT_5)
        );
        let max = TokenPricing {
            input: u64::MAX,
            output: u64::MAX,
            cache_write: u64::MAX,
            cached_input: u64::MAX,
        };
        assert_eq!(
            max.cost_picodollars_full(
                u64::MAX,
                0,
                u64::MAX,
                u64::MAX,
                Some(ServiceTier::Ultrafast)
            ),
            u128::MAX
        );
        // Sonnet: 1M plain input + 1M cache write + 1M cache read + 1M output.
        let sonnet = TokenPricing::CLAUDE_SONNET;
        assert_eq!(
            sonnet.cost_full_usd(2_000_000, 1_000_000, 1_000_000, 1_000_000, None),
            3.0 + 3.75 + 0.3 + 15.0
        );
        // Saturating arithmetic: u64::MAX token counts never panic or wrap.
        let saturated = sonnet.cost_full_usd(u64::MAX, u64::MAX, u64::MAX, u64::MAX, None);
        assert!(saturated.is_finite() && saturated > 0.0);
    }

    #[test]
    fn lazy_and_eager_pools_use_named_credentials_and_never_alias_custom() {
        // Isolate synthetic credentials in a child instead of mutating a
        // multithreaded test process's environment.
        const CHILD: &str = "ATHENA_TEST_VAULT_ENV_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "vault::tests::lazy_and_eager_pools_use_named_credentials_and_never_alias_custom"])
                .env(CHILD, "1")
                .env("ATHENA_SYNTHETIC_API_KEYS", " many, second ,, ")
                .env("ATHENA_SYNTHETIC_API_KEY", "single")
                .env("CUSTOM_OPENAI_API_KEYS", "aggregate")
                .env_remove("CUSTOM_OPENAI_API_KEY")
                .output().unwrap();
            assert!(
                output.status.success(),
                "vault child failed: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        for vault in [AuthVault::new(), AuthVault::from_env()] {
            let lease = vault
                .acquire_excluding("athena_synthetic", &HashSet::from([0]))
                .unwrap()
                .unwrap();
            assert_eq!(lease.secret(), "second");
            assert_eq!(
                vault.acquire("athena_synthetic").unwrap().unwrap().secret(),
                "single"
            );
            assert_eq!(
                vault.acquire("custom").unwrap().unwrap().secret(),
                "aggregate"
            );
            assert!(vault.acquire("custom-openai").unwrap().is_none());
        }
    }

    #[test]
    fn dynamic_pool_names_are_isolated_and_normalized() {
        assert_eq!(env_provider("GROQ_API_KEYS").as_deref(), Some("groq"));
        assert_eq!(env_provider("GROQ_API_KEY").as_deref(), Some("groq"));
        assert_eq!(
            env_provider("CUSTOM_OPENAI_API_KEYS").as_deref(),
            Some("custom")
        );
        assert_eq!(
            env_names("some-endpoint"),
            ["SOME_ENDPOINT_API_KEYS", "SOME_ENDPOINT_API_KEY"]
        );
        assert!(env_names("custom-openai").is_empty());
        assert!(env_names("custom_openai").is_empty());
        assert_eq!(split_keys(" , a,, b,  ").collect::<Vec<_>>(), ["a", "b"]);
        // Z.ai and Zhipu pools share both credential namespaces.
        assert_eq!(
            env_names("zai"),
            [
                "ZAI_API_KEYS",
                "ZAI_API_KEY",
                "ZHIPU_API_KEYS",
                "ZHIPU_API_KEY"
            ]
        );
        assert_eq!(
            env_names("zhipu"),
            [
                "ZHIPU_API_KEYS",
                "ZHIPU_API_KEY",
                "ZAI_API_KEYS",
                "ZAI_API_KEY"
            ]
        );
    }

    #[test]
    fn zai_and_zhipu_credentials_alias_both_pools() {
        // Isolate synthetic credentials in a child instead of mutating a
        // multithreaded test process's environment.
        const CHILD: &str = "ATHENA_TEST_VAULT_ZAI_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "vault::tests::zai_and_zhipu_credentials_alias_both_pools"])
                .env(CHILD, "1")
                .env("ZAI_API_KEY", "zai-secret")
                .env("ZHIPU_API_KEYS", "zhipu-one, zhipu-two")
                .env_remove("ZAI_API_KEYS")
                .env_remove("ZHIPU_API_KEY")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "zai child failed: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }
        for vault in [AuthVault::new(), AuthVault::from_env()] {
            for provider in ["zai", "zhipu"] {
                let mut secrets = Vec::new();
                for _ in 0..3 {
                    secrets.push(
                        vault
                            .acquire(provider)
                            .unwrap()
                            .expect("aliased pool has keys")
                            .secret()
                            .to_owned(),
                    );
                }
                secrets.sort();
                assert_eq!(secrets, ["zai-secret", "zhipu-one", "zhipu-two"]);
            }
            // Both pools materialize with the full aliased key set.
            assert_eq!(vault.key_count("zai"), 3);
            assert_eq!(vault.key_count("zhipu"), 3);
        }
    }

    #[test]
    fn healthy_untried_tracks_disabled_and_cooldown_state() {
        let vault = AuthVault::new();
        vault.register("pool", "a");
        vault.register("pool", "b");
        assert!(vault.has_healthy_untried("pool", &HashSet::new()));
        assert!(vault.has_healthy_untried("pool", &HashSet::from([0usize])));
        assert!(!vault.has_healthy_untried("pool", &HashSet::from([0usize, 1usize])));
        let lease = vault.acquire("pool").unwrap().unwrap();
        vault.report_status("pool", &lease, 401, None);
        // Index 0 disabled, index 1 healthy.
        assert!(vault.has_healthy_untried("pool", &HashSet::new()));
        assert!(!vault.has_healthy_untried("pool", &HashSet::from([1usize])));
    }
}
