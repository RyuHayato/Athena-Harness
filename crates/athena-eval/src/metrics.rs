//! Unbiased `pass@k` and `pass^k` reliability estimators.
//!
//! Two complementary metrics are provided, following the Codex/HumanEval
//! statistical methodology:
//!
//! * [`unbiased_pass_at_k`] — the *unbiased* probability that at least one of
//!   `k` samples drawn **without replacement** from `n` total samples passes,
//!   given `c` passing samples:
//!
//!   `pass@k = 1 - C(n - c, k) / C(n, k)`
//!
//!   The binomial ratio is evaluated **multiplicatively** in floating point,
//!   which never overflows integers even for enormous `n` and telescopes to
//!   exact values in common cases (e.g. `c = 1` yields `k / n`).
//!
//! * [`pass_hat_k`] — the strict *production reliability* metric `pass^k`
//!   (also written pass^k / "pass-hat-k"): the probability that the agent
//!   succeeds on **every single one** of `k` consecutive independent trials,
//!   estimated by the plug-in `(c / n)^k`.

/// Unbiased estimator of `pass@k` (`1 - C(n - c, k) / C(n, k)`), computed
/// stably in multiplicative space so that no integer binomial ever overflows.
///
/// Conventions and edge cases:
/// * `n == 0` (no samples) or `k == 0` (draw nothing) => `0.0`: no evidence of
///   success can be established.
/// * `c > n` (malformed input) => `0.0`.
/// * `c == n` => `1.0` (every subset must contain a passing sample).
/// * `k > n` => `1.0` when `c > 0`, else `0.0` (the limit of the estimator as
///   the draw size reaches the population size).
/// * `n - c < k` => `1.0` (fewer failing samples than the draw size).
pub fn unbiased_pass_at_k(n: usize, c: usize, k: usize) -> f64 {
    if n == 0 || k == 0 {
        return 0.0;
    }
    if c > n {
        return 0.0;
    }
    if c == n {
        return 1.0;
    }
    if k > n {
        return if c > 0 { 1.0 } else { 0.0 };
    }
    if n - c < k {
        return 1.0;
    }
    // Product form: prod_{i=0}^{k-1} (n - c - i) / (n - i).
    // Because `n - c >= k` holds at this point, no factor underflows `usize`.
    let mut ratio = 1.0f64;
    for i in 0..k {
        ratio *= (n - c - i) as f64 / (n - i) as f64;
    }
    1.0 - ratio
}

/// Strict production-reliability estimator `pass^k`: `(c / n)^k`.
///
/// This is the estimated probability that the agent succeeds on **all** `k`
/// consecutive trials — the metric that actually matters for an agent you intend
/// to run unattended `k` times in a row.
///
/// Edge cases:
/// * `k == 0` => `1.0` (the empty product; demanding zero consecutive
///   successes is trivially satisfied).
/// * `n == 0` (no samples) or `c > n` (malformed input) => `0.0`.
/// * `c == 0` => `0.0` for any `k >= 1`.
/// * `c == n` => `1.0`.
pub fn pass_hat_k(n: usize, c: usize, k: usize) -> f64 {
    if k == 0 {
        return 1.0;
    }
    if n == 0 || c > n {
        return 0.0;
    }
    (c as f64 / n as f64).powi(k.clamp(0, i32::MAX as usize) as i32)
}

/// Arithmetic mean of a slice; `0.0` for an empty slice.
pub fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / values.len() as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exact integer binomial via u128, for cross-checking the estimator.
    fn binom_u128(n: u128, k: u128) -> u128 {
        if k > n {
            return 0;
        }
        let k = k.min(n - k);
        let mut acc: u128 = 1;
        for i in 0..k {
            acc = acc * (n - i) / (i + 1);
        }
        acc
    }

    /// Reference implementation with the same `k > n` convention as
    /// [`unbiased_pass_at_k`]: certainty when any pass exists, else 0.
    fn exact_pass_at_k(n: u128, c: u128, k: u128) -> f64 {
        if k == 0 || n == 0 {
            return 0.0;
        }
        if k > n {
            return if c > 0 { 1.0 } else { 0.0 };
        }
        if n - c < k {
            return 1.0;
        }
        1.0 - (binom_u128(n - c, k) as f64 / binom_u128(n, k) as f64)
    }

    #[test]
    fn pass_at_1_is_plain_rate() {
        assert!((unbiased_pass_at_k(4, 1, 1) - 0.25).abs() < 1e-12);
        assert!((unbiased_pass_at_k(10, 7, 1) - 0.7).abs() < 1e-12);
        assert!((unbiased_pass_at_k(1, 1, 1) - 1.0).abs() < 1e-12);
        assert!((unbiased_pass_at_k(1, 0, 1) - 0.0).abs() < 1e-12);
    }

    #[test]
    fn pass_at_k_matches_exact_binomial_ratio() {
        // Brute-force cross-check against exact rational binomials.
        for n in 1..=12usize {
            for c in 0..=n {
                for k in 1..=(n + 2) {
                    let exact = exact_pass_at_k(n as u128, c as u128, k as u128);
                    let est = unbiased_pass_at_k(n, c, k);
                    assert!(
                        (exact - est).abs() < 1e-9,
                        "n={n} c={c} k={k}: exact={exact} est={est}"
                    );
                }
            }
        }
    }

    #[test]
    fn pass_at_k_telescopes_exactly() {
        // With c == 1 the product telescopes to 1 - k/n.
        assert!((unbiased_pass_at_k(100, 1, 50) - 0.5).abs() < 1e-9);
        assert!((unbiased_pass_at_k(100_000, 1, 100) - 0.001).abs() < 1e-12);
        // HumanEval reference point: 1 sample, k=1, n=100.
        assert!((unbiased_pass_at_k(100, 1, 1) - 0.01).abs() < 1e-12);
        // Known value: 1 - C(4,2)/C(6,2) = 1 - 6/15 = 0.6.
        assert!((unbiased_pass_at_k(6, 2, 2) - 0.6).abs() < 1e-9);
    }

    #[test]
    fn pass_at_k_edge_cases() {
        // c == 0 => never observe a pass.
        assert_eq!(unbiased_pass_at_k(1000, 0, 500), 0.0);
        // c == n => always pass.
        assert_eq!(unbiased_pass_at_k(10, 10, 1), 1.0);
        assert_eq!(unbiased_pass_at_k(10, 10, 10), 1.0);
        // Fewer failures than the draw size => certainty.
        assert_eq!(unbiased_pass_at_k(4, 1, 4), 1.0);
        assert_eq!(unbiased_pass_at_k(5, 3, 3), 1.0);
        // k > n clamp behaviour.
        assert_eq!(unbiased_pass_at_k(3, 1, 5), 1.0);
        assert_eq!(unbiased_pass_at_k(3, 0, 5), 0.0);
        // Degenerate inputs.
        assert_eq!(unbiased_pass_at_k(0, 0, 1), 0.0);
        assert_eq!(unbiased_pass_at_k(10, 0, 0), 0.0);
        assert_eq!(unbiased_pass_at_k(5, 6, 1), 0.0);
        // Large n without overflow.
        let p = unbiased_pass_at_k(1_000_000_000, 1, 1_000_000_000);
        assert!((p - 1.0).abs() < 1e-9);
    }

    #[test]
    fn pass_hat_k_basic_values() {
        assert!((pass_hat_k(4, 2, 2) - 0.25).abs() < 1e-12);
        assert!((pass_hat_k(10, 9, 3) - 0.729).abs() < 1e-12);
        assert_eq!(pass_hat_k(10, 0, 3), 0.0);
        assert_eq!(pass_hat_k(5, 5, 4), 1.0);
        assert!((pass_hat_k(3, 1, 0) - 1.0).abs() < 1e-12); // empty product
        assert_eq!(pass_hat_k(0, 0, 1), 0.0);
        assert_eq!(pass_hat_k(4, 5, 1), 0.0); // malformed c > n
    }

    #[test]
    fn pass_hat_k_never_exceeds_pass_at_k() {
        // pass^k demands every trial succeed, so it can never beat pass@k.
        for n in 1..=8usize {
            for c in 0..=n {
                for k in 1..=4usize {
                    assert!(
                        pass_hat_k(n, c, k) <= unbiased_pass_at_k(n, c, k) + 1e-12,
                        "n={n} c={c} k={k}"
                    );
                }
            }
        }
    }

    #[test]
    fn mean_of_slice() {
        assert_eq!(mean(&[]), 0.0);
        assert!((mean(&[0.25, 0.75]) - 0.5).abs() < 1e-12);
        assert!((mean(&[0.1, 0.2, 0.3]) - 0.2).abs() < 1e-12);
    }
}
