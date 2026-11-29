//! Pure cache-health, pricing-estimate, and contract snapshot helpers.
//!
//! GPT-6.1-sol savings use the configured $2.00 versus $0.10 per million
//! input-token delta. Anthropic is explicitly an estimate: 90% cache-read
//! savings against a representative Claude Sonnet-style $3.00 / million
//! standard input-token baseline, rather than a claim about every model.

use athena_contract::{CacheTelemetrySnapshot, ServiceTier, WireProtocol};

use crate::context_tools::CacheTelemetry;

const GPT_61_CACHED_INPUT_DELTA_USD_PER_MILLION: f64 = 1.90;
const ANTHROPIC_ESTIMATED_INPUT_USD_PER_MILLION: f64 = 3.00;
const ANTHROPIC_CACHE_READ_DISCOUNT: f64 = 0.90;

/// Convert per-target cumulative metrics to the context contract's snapshot.
pub fn snapshot(session_id: &str, telemetry: &CacheTelemetry) -> CacheTelemetrySnapshot {
    CacheTelemetrySnapshot {
        session_id: session_id.to_owned(),
        total_input_tokens: telemetry.input_tokens,
        total_cached_tokens: telemetry.cached_input_tokens,
        total_output_tokens: telemetry.output_tokens,
        total_cost_usd: finite_nonnegative(telemetry.cost_usd),
        estimated_savings_usd: finite_nonnegative(telemetry.estimated_savings_usd),
        prefix_invalidations: telemetry.prefix_invalidations,
    }
}

/// Aggregate a session's target-isolated metrics without losing model switches.
/// Counters and monetary sums saturate rather than wrapping or becoming NaN.
pub fn session_snapshot<'a>(
    session_id: &str,
    targets: impl IntoIterator<Item = &'a CacheTelemetry>,
) -> CacheTelemetrySnapshot {
    targets.into_iter().fold(
        CacheTelemetrySnapshot {
            session_id: session_id.to_owned(),
            total_input_tokens: 0,
            total_cached_tokens: 0,
            total_output_tokens: 0,
            total_cost_usd: 0.0,
            estimated_savings_usd: 0.0,
            prefix_invalidations: 0,
        },
        |mut total, target| {
            total.total_input_tokens = total.total_input_tokens.saturating_add(target.input_tokens);
            total.total_cached_tokens = total
                .total_cached_tokens
                .saturating_add(target.cached_input_tokens);
            total.total_output_tokens = total
                .total_output_tokens
                .saturating_add(target.output_tokens);
            total.total_cost_usd =
                finite_saturating_add(total.total_cost_usd, finite_nonnegative(target.cost_usd));
            total.estimated_savings_usd = finite_saturating_add(
                total.estimated_savings_usd,
                finite_nonnegative(target.estimated_savings_usd),
            );
            total.prefix_invalidations = total
                .prefix_invalidations
                .saturating_add(target.prefix_invalidations);
            total
        },
    )
}

/// Cached-input share with zero-input and inconsistent-provider guards.
pub fn cached_input_fraction(input_tokens: u64, cached_tokens: u64) -> f64 {
    if input_tokens == 0 {
        0.0
    } else {
        cached_tokens.min(input_tokens) as f64 / input_tokens as f64
    }
}

/// Explain the explicit pricing assumption used by the estimate.
pub fn savings_basis(telemetry: &CacheTelemetry) -> &'static str {
    if is_gpt_61(telemetry) {
        "GPT-6.1-sol cached input delta: $1.90 per million tokens, adjusted by service tier"
    } else if is_anthropic(telemetry) {
        "Estimate: 90% cache-read savings against a $3.00 per million input-token baseline"
    } else {
        "No cached-input pricing estimate configured for this target"
    }
}

/// Estimate savings for this usage record using its model and service tier.
/// Accumulate the returned value per record so later tier changes never
/// reprice an earlier call's cached tokens.
pub fn estimated_cached_savings(telemetry: &CacheTelemetry, cached_tokens: u64) -> f64 {
    let rate = if is_gpt_61(telemetry) {
        let multiplier = match telemetry.service_tier {
            Some(ServiceTier::Flex) => 0.5,
            Some(ServiceTier::Standard) | None => 1.0,
            Some(ServiceTier::Fast) => 2.0,
            Some(ServiceTier::Ultrafast) => 6.0,
        };
        GPT_61_CACHED_INPUT_DELTA_USD_PER_MILLION * multiplier
    } else if is_anthropic(telemetry) {
        ANTHROPIC_ESTIMATED_INPUT_USD_PER_MILLION * ANTHROPIC_CACHE_READ_DISCOUNT
    } else {
        0.0
    };
    let savings = cached_tokens as f64 / 1_000_000.0 * rate;
    if savings.is_finite() {
        savings
    } else {
        f64::MAX
    }
}

pub(crate) fn finite_saturating_add(left: f64, right: f64) -> f64 {
    let total = left + right;
    if total.is_finite() {
        total
    } else {
        f64::MAX
    }
}

fn finite_nonnegative(value: f64) -> f64 {
    if value.is_nan() || value < 0.0 {
        0.0
    } else if value.is_infinite() {
        f64::MAX
    } else {
        value
    }
}

fn is_gpt_61(telemetry: &CacheTelemetry) -> bool {
    telemetry.model_id.eq_ignore_ascii_case("gpt-6.1-sol")
        && telemetry.provider_id.eq_ignore_ascii_case("openai")
}

fn is_anthropic(telemetry: &CacheTelemetry) -> bool {
    telemetry.wire_protocol == Some(WireProtocol::AnthropicMessages)
        || telemetry.provider_id.eq_ignore_ascii_case("anthropic")
}
