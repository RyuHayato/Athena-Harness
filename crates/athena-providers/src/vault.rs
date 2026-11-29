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
#[derive(Default)]
pub struct AuthVault {
    pools: Mutex<HashMap<String, Pool>>,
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

impl AuthVault {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn from_env() -> Self {
        let vault = Self::new();
        for (provider, prefix) in [
            ("openai", "OPENAI"),
            ("anthropic", "ANTHROPIC"),
            ("custom", "CUSTOM_OPENAI"),
        ] {
            for suffix in ["API_KEYS", "API_KEY"] {
                if let Ok(value) = std::env::var(format!("{prefix}_{suffix}")) {
                    for key in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        vault.register(provider, key);
                    }
                }
            }
        }
        vault
    }
    pub fn register(&self, provider: impl Into<String>, key: impl Into<String>) {
        let key = key.into();
        if key.trim().is_empty() {
            return;
        }
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        let pool = pools.entry(provider.into()).or_default();
        if !pool.keys.iter().any(|item| item.secret == key) {
            pool.keys.push(KeyState {
                secret: key,
                disabled: false,
                cooldown: None,
            });
        }
    }
    pub fn key_count(&self, provider: &str) -> usize {
        self.pools
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(provider)
            .map_or(0, |p| p.keys.len())
    }
    pub fn acquire(&self, provider: &str) -> Result<Option<KeyLease>, AthenaError> {
        self.acquire_excluding(provider, &HashSet::new())
    }
    pub(crate) fn acquire_excluding(
        &self,
        provider: &str,
        excluded: &HashSet<usize>,
    ) -> Result<Option<KeyLease>, AthenaError> {
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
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

/// Prices are integer microdollars per million tokens; multiplication gives
/// exact picodollars before the tier multiplier, without floating-point drift.
#[derive(Debug, Clone, Copy)]
pub struct TokenPricing {
    pub input: u64,
    pub cached_input: u64,
    pub output: u64,
}
impl TokenPricing {
    pub const GPT_6_1_SOL: Self = Self {
        input: 2_000_000,
        cached_input: 100_000,
        output: 10_000_000,
    };
    pub fn cost_picodollars(
        self,
        input: u64,
        cached: u64,
        output: u64,
        tier: Option<ServiceTier>,
    ) -> u128 {
        let cached = cached.min(input);
        let base = u128::from(input - cached) * u128::from(self.input)
            + u128::from(cached) * u128::from(self.cached_input)
            + u128::from(output) * u128::from(self.output);
        match tier.unwrap_or(ServiceTier::Standard) {
            ServiceTier::Flex => base / 2,
            ServiceTier::Standard => base,
            ServiceTier::Fast => base * 2,
            ServiceTier::Ultrafast => base * 6,
        }
    }
    pub fn cost_usd(self, input: u64, cached: u64, output: u64, tier: Option<ServiceTier>) -> f64 {
        self.cost_picodollars(input, cached, output, tier) as f64 / 1_000_000_000_000.0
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
}
