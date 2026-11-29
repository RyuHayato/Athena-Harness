//! Circuit-breaker health matrix with rolling latency and throughput telemetry.
//!
//! Every `(provider_id, model_id)` target carries independent breaker state
//! (`Closed -> Open -> HalfOpen -> Closed`) plus rolling time-to-first-delta,
//! streaming throughput, and error-rate samples. While a target is `Open` the
//! router skips straight to the next cascade entry with zero timeout delay;
//! after `reopen_at` exactly one HalfOpen probe request is admitted.

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use athena_contract::{AthenaError, DeltaStream, StreamDelta};
use chrono::{DateTime, Utc};
use futures::Stream;

/// Immutable breaker tuning; one policy governs every tracked target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthPolicy {
    /// Consecutive breaker-class failures that trip a target into `Open`.
    pub trip_threshold: u32,
    /// How long an `Open` target refuses requests before allowing one probe.
    pub open_duration_ms: u64,
    /// Rolling sample window for error rate, TTFT, and throughput averages.
    pub rolling_window: usize,
}

impl Default for HealthPolicy {
    fn default() -> Self {
        Self {
            trip_threshold: 3,
            open_duration_ms: 30_000,
            rolling_window: 32,
        }
    }
}

/// Outcome of an admission check against the breaker for one target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Admission {
    /// Whether the request may proceed to this target right now.
    pub allowed: bool,
    /// True when this request is the single HalfOpen recovery probe.
    pub probe: bool,
}

/// Breaker phase for one target.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CircuitState {
    /// Accepting all traffic.
    #[default]
    Closed,
    /// Tripped; refusing traffic until `reopen_at`, then one HalfOpen probe.
    Open { reopen_at: DateTime<Utc> },
    /// Probe admitted (or awaiting one); success closes, failure re-opens.
    HalfOpen,
}

impl CircuitState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Open { .. } => "open",
            Self::HalfOpen => "half_open",
        }
    }
}

/// Observability snapshot for one `(provider_id, model_id)` target.
#[derive(Clone, Debug, PartialEq)]
pub struct ProviderHealthSnapshot {
    pub provider_id: String,
    pub model_id: String,
    pub circuit: CircuitState,
    pub consecutive_failures: u32,
    /// Breaker-class failure share across the rolling outcome window.
    pub error_rate: f64,
    /// Mean time to the first streamed delta, in milliseconds.
    pub rolling_ttft_ms: Option<f64>,
    /// Mean streamed deltas per second across recent responses.
    pub streaming_deltas_per_sec: Option<f64>,
    pub total_requests: u64,
    pub successful_requests: u64,
    pub failed_requests: u64,
    pub last_error: Option<String>,
}

pub type HealthKey = (String, String);

#[derive(Default)]
struct TargetHealth {
    circuit: CircuitState,
    consecutive_failures: u32,
    probe_in_flight: bool,
    outcomes: VecDeque<bool>,
    ttft_samples: VecDeque<f64>,
    throughput_samples: VecDeque<f64>,
    total_requests: u64,
    successful_requests: u64,
    failed_requests: u64,
    last_error: Option<String>,
}

impl TargetHealth {
    fn admit(&mut self, now: DateTime<Utc>) -> Admission {
        match self.circuit {
            CircuitState::Closed => Admission {
                allowed: true,
                probe: false,
            },
            CircuitState::HalfOpen => {
                if self.probe_in_flight {
                    Admission {
                        allowed: false,
                        probe: false,
                    }
                } else {
                    self.probe_in_flight = true;
                    Admission {
                        allowed: true,
                        probe: true,
                    }
                }
            }
            CircuitState::Open { reopen_at } => {
                if now < reopen_at {
                    return Admission {
                        allowed: false,
                        probe: false,
                    };
                }
                self.circuit = CircuitState::HalfOpen;
                self.probe_in_flight = true;
                Admission {
                    allowed: true,
                    probe: true,
                }
            }
        }
    }

    fn record_success(&mut self, policy: &HealthPolicy) {
        self.circuit = CircuitState::Closed;
        self.consecutive_failures = 0;
        self.probe_in_flight = false;
        self.push_outcome(policy, true);
    }

    fn record_failure(&mut self, policy: &HealthPolicy, message: &str, now: DateTime<Utc>) {
        self.probe_in_flight = false;
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.last_error = Some(message.to_owned());
        if self.consecutive_failures >= policy.trip_threshold.max(1) {
            self.circuit = CircuitState::Open {
                reopen_at: now
                    .checked_add_signed(clamp_delta_ms(policy.open_duration_ms))
                    .unwrap_or(DateTime::<Utc>::MAX_UTC),
            };
        }
        self.push_outcome(policy, false);
    }

    fn push_outcome(&mut self, policy: &HealthPolicy, success: bool) {
        self.total_requests = self.total_requests.saturating_add(1);
        if success {
            self.successful_requests = self.successful_requests.saturating_add(1);
        } else {
            self.failed_requests = self.failed_requests.saturating_add(1);
        }
        self.outcomes.push_back(success);
        while self.outcomes.len() > policy.rolling_window.max(1) {
            self.outcomes.pop_front();
        }
    }

    fn record_ttft(&mut self, policy: &HealthPolicy, ttft_ms: f64) {
        push_sample(&mut self.ttft_samples, policy, ttft_ms);
    }

    fn record_throughput(&mut self, policy: &HealthPolicy, deltas_per_sec: f64) {
        push_sample(&mut self.throughput_samples, policy, deltas_per_sec);
    }

    fn snapshot(&self, provider_id: &str, model_id: &str) -> ProviderHealthSnapshot {
        let total_outcomes = self.outcomes.len();
        let failures = self.outcomes.iter().filter(|ok| !**ok).count();
        ProviderHealthSnapshot {
            provider_id: provider_id.to_owned(),
            model_id: model_id.to_owned(),
            circuit: self.circuit,
            consecutive_failures: self.consecutive_failures,
            error_rate: if total_outcomes == 0 {
                0.0
            } else {
                failures as f64 / total_outcomes as f64
            },
            rolling_ttft_ms: average(&self.ttft_samples),
            streaming_deltas_per_sec: average(&self.throughput_samples),
            total_requests: self.total_requests,
            successful_requests: self.successful_requests,
            failed_requests: self.failed_requests,
            last_error: self.last_error.clone(),
        }
    }
}

fn push_sample(samples: &mut VecDeque<f64>, policy: &HealthPolicy, value: f64) {
    if !value.is_finite() || value < 0.0 {
        return;
    }
    samples.push_back(value);
    while samples.len() > policy.rolling_window.max(1) {
        samples.pop_front();
    }
}

fn average(samples: &VecDeque<f64>) -> Option<f64> {
    if samples.is_empty() {
        None
    } else {
        Some(samples.iter().sum::<f64>() / samples.len() as f64)
    }
}

/// Panic-free millisecond delta: absurd policy values clamp to the chrono
/// bounds instead of arithmetic-overflowing on the `Open` transition.
fn clamp_delta_ms(milliseconds: u64) -> chrono::TimeDelta {
    let milliseconds = milliseconds.min(i64::MAX as u64) as i64;
    chrono::TimeDelta::try_milliseconds(milliseconds)
        .unwrap_or_else(|| chrono::TimeDelta::try_seconds(86_400 * 365 * 100).expect("century"))
}

/// RAII ownership of the single HalfOpen probe slot. Arming happens at
/// admission; every early abort (`prepare`, `vault.acquire`, `cli.stream`,
/// non-breaker HTTP failures, or cancellation of the caller future) drops the
/// guard and releases the slot. Exactly one successful adapter handoff calls
/// [`ProbeGuard::defuse`], after which [`InstrumentedStream`] owns completion.
pub struct ProbeGuard {
    matrix: Option<Arc<HealthMatrix>>,
    key: Option<HealthKey>,
}

impl ProbeGuard {
    /// A disarmed guard for non-probe dispatches.
    pub fn idle() -> Self {
        Self {
            matrix: None,
            key: None,
        }
    }

    /// Arm a guard when this dispatch consumed the HalfOpen probe slot.
    pub fn arm(matrix: &Arc<HealthMatrix>, key: &HealthKey, probe: bool) -> Self {
        if probe {
            Self {
                matrix: Some(matrix.clone()),
                key: Some(key.clone()),
            }
        } else {
            Self::idle()
        }
    }

    /// Transfer responsibility to a live `InstrumentedStream`.
    pub fn defuse(&mut self) {
        self.matrix = None;
        self.key = None;
    }
}

impl Drop for ProbeGuard {
    fn drop(&mut self) {
        if let (Some(matrix), Some(key)) = (self.matrix.take(), self.key.take()) {
            matrix.complete_probe(&key);
        }
    }
}

/// True when an error counts toward consecutive breaker failures: 5xx
/// responses, 429 rate limits, and connect/transport failures. Credential
/// (401/403) and content-shape (protocol) errors are configuration problems,
/// not target health signals.
pub(crate) fn breaker_failure(error: &AthenaError) -> bool {
    match error {
        AthenaError::Provider { status, .. } => match status {
            None => true,
            Some(status) => *status == 429 || (500..=599).contains(status),
        },
        AthenaError::RateLimited { .. } => true,
        _ => false,
    }
}

/// Per-target circuit breakers and rolling telemetry shared across cascade
/// dispatches. Clones share one matrix.
#[derive(Clone)]
pub struct HealthMatrix {
    policy: HealthPolicy,
    targets: Arc<Mutex<BTreeMap<HealthKey, TargetHealth>>>,
}

impl HealthMatrix {
    pub fn new() -> Self {
        Self::with_policy(HealthPolicy::default())
    }

    pub fn with_policy(policy: HealthPolicy) -> Self {
        Self {
            policy,
            targets: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn policy(&self) -> HealthPolicy {
        self.policy
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<HealthKey, TargetHealth>> {
        self.targets
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Decide whether a request to this target may proceed right now. An
    /// `Open` target past `reopen_at` transitions to `HalfOpen` and admits
    /// exactly one probe; concurrent callers are rejected until it resolves.
    pub fn admit(&self, key: &HealthKey) -> Admission {
        let mut targets = self.lock();
        targets.entry(key.clone()).or_default().admit(Utc::now())
    }

    /// Seconds until an open target reopens for its HalfOpen probe.
    pub fn retry_in_secs(&self, key: &HealthKey) -> Option<u64> {
        let targets = self.lock();
        match targets.get(key).map(|health| health.circuit) {
            Some(CircuitState::Open { reopen_at }) => {
                let remaining_ms = (reopen_at - Utc::now()).num_milliseconds().max(0) as u64;
                Some(remaining_ms.div_ceil(1000))
            }
            _ => None,
        }
    }

    /// Record a successful target contact (first streamed delta observed).
    pub fn record_success(&self, key: &HealthKey) {
        let mut targets = self.lock();
        targets
            .entry(key.clone())
            .or_default()
            .record_success(&self.policy);
    }

    /// Record a failed target contact; only breaker-class errors progress the
    /// circuit, while every class refreshes the observability error string.
    pub fn record_failure(&self, key: &HealthKey, error: &AthenaError) {
        let breaker_class = breaker_failure(error);
        let mut targets = self.lock();
        let health = targets.entry(key.clone()).or_default();
        if breaker_class {
            health.record_failure(&self.policy, &error.to_string(), Utc::now());
        } else {
            health.last_error = Some(error.to_string());
        }
    }

    /// Note an error on an already-successful request (mid-stream failure
    /// after delivered output). It refreshes the observability error string
    /// but neither adds an outcome nor progresses the circuit: each request
    /// contributes exactly one outcome.
    pub fn record_error_note(&self, key: &HealthKey, error: &AthenaError) {
        let mut targets = self.lock();
        if let Some(health) = targets.get_mut(key) {
            health.last_error = Some(error.to_string());
        }
    }

    pub fn record_ttft(&self, key: &HealthKey, ttft_ms: f64) {
        let mut targets = self.lock();
        targets
            .entry(key.clone())
            .or_default()
            .record_ttft(&self.policy, ttft_ms);
    }

    pub fn record_throughput(&self, key: &HealthKey, deltas_per_sec: f64) {
        let mut targets = self.lock();
        targets
            .entry(key.clone())
            .or_default()
            .record_throughput(&self.policy, deltas_per_sec);
    }

    /// Release a HalfOpen probe slot when its stream vanished without any
    /// outcome (dropped mid-flight). Idempotent.
    pub fn complete_probe(&self, key: &HealthKey) {
        let mut targets = self.lock();
        if let Some(health) = targets.get_mut(key) {
            health.probe_in_flight = false;
        }
    }

    /// Deterministic snapshots sorted by `(provider_id, model_id)`.
    pub fn snapshots(&self) -> Vec<ProviderHealthSnapshot> {
        let targets = self.lock();
        targets
            .iter()
            .map(|((provider, model), health)| health.snapshot(provider, model))
            .collect()
    }

    pub fn snapshot_for(&self, key: &HealthKey) -> Option<ProviderHealthSnapshot> {
        let targets = self.lock();
        targets
            .get(key)
            .map(|health| health.snapshot(&key.0, &key.1))
    }
}

impl Default for HealthMatrix {
    fn default() -> Self {
        Self::new()
    }
}

/// Wrap a provider stream so the health matrix observes time-to-first-delta,
/// streaming throughput, and stream-phase outcomes. The pre-stream (connect /
/// HTTP status) outcome is recorded by the caller; this wrapper owns
/// everything from the first polled item onward, including probe completion
/// when the stream is dropped without an outcome.
pub struct InstrumentedStream {
    inner: DeltaStream,
    matrix: Arc<HealthMatrix>,
    key: HealthKey,
    started: Instant,
    first_delta: Option<Instant>,
    deltas: u64,
    finished: bool,
    probe: bool,
}

impl InstrumentedStream {
    pub fn new(
        matrix: Arc<HealthMatrix>,
        key: HealthKey,
        started: Instant,
        inner: DeltaStream,
        probe: bool,
    ) -> Self {
        Self {
            inner,
            matrix,
            key,
            started,
            first_delta: None,
            deltas: 0,
            finished: false,
            probe,
        }
    }

    fn finalize(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        if self.deltas > 0 && self.first_delta.is_some() {
            let total_secs = self.started.elapsed().as_secs_f64().max(0.001);
            self.matrix
                .record_throughput(&self.key, self.deltas as f64 / total_secs);
        }
        if self.probe {
            self.matrix.complete_probe(&self.key);
        }
    }
}

impl Stream for InstrumentedStream {
    type Item = Result<StreamDelta, AthenaError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(delta))) => {
                let now = Instant::now();
                if self.first_delta.is_none() {
                    self.first_delta = Some(now);
                    let ttft_ms = now.duration_since(self.started).as_secs_f64() * 1000.0;
                    self.matrix.record_ttft(&self.key, ttft_ms);
                    self.matrix.record_success(&self.key);
                    // Success resolves this slot. Dropping this stream later
                    // must not release a probe admitted during another outage.
                    self.probe = false;
                }
                self.deltas = self.deltas.saturating_add(1);
                Poll::Ready(Some(Ok(delta)))
            }
            Poll::Ready(Some(Err(error))) => {
                if self.first_delta.is_none() {
                    // A breaker failure resolves the probe under the matrix
                    // lock; non-breaker errors merely note the error, and
                    // finalize must still release the unresolved slot.
                    if breaker_failure(&error) {
                        self.probe = false;
                    }
                    self.matrix.record_failure(&self.key, &error);
                } else {
                    // Output was already delivered; the request stays a
                    // success and the failure is observability-only.
                    self.matrix.record_error_note(&self.key, &error);
                }
                self.finalize();
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                self.finalize();
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for InstrumentedStream {
    fn drop(&mut self) {
        self.finalize();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{stream, StreamExt};

    fn key(name: &str) -> HealthKey {
        ("openai".into(), name.into())
    }

    fn matrix(threshold: u32, open_ms: u64) -> HealthMatrix {
        HealthMatrix::with_policy(HealthPolicy {
            trip_threshold: threshold,
            open_duration_ms: open_ms,
            rolling_window: 8,
        })
    }

    fn provider_error(status: Option<u16>) -> AthenaError {
        AthenaError::Provider {
            provider: "openai".into(),
            status,
            retry_after_secs: None,
            message: "test failure".into(),
        }
    }

    #[test]
    fn closed_trips_open_after_threshold_then_recovers_via_single_probe() {
        let health = matrix(3, 30);
        let k = key("flip");
        assert!(health.admit(&k).allowed);
        health.record_failure(&k, &provider_error(Some(503)));
        health.record_failure(&k, &provider_error(Some(503)));
        assert_eq!(
            health.snapshot_for(&k).unwrap().circuit,
            CircuitState::Closed
        );
        health.record_failure(&k, &provider_error(Some(500)));
        let open = health.snapshot_for(&k).unwrap();
        assert!(matches!(open.circuit, CircuitState::Open { .. }));
        assert_eq!(open.consecutive_failures, 3);
        assert_eq!(open.error_rate, 1.0);
        assert_eq!(health.retry_in_secs(&k), Some(1));
        // Refused while open.
        assert!(!health.admit(&k).allowed);
        std::thread::sleep(std::time::Duration::from_millis(45));
        // Exactly one probe is admitted at reopen.
        let first = health.admit(&k);
        assert!(first.allowed);
        assert!(first.probe);
        assert_eq!(
            health.snapshot_for(&k).unwrap().circuit,
            CircuitState::HalfOpen
        );
        assert!(
            !health.admit(&k).allowed,
            "second concurrent request must be rejected during probe"
        );
        health.record_success(&k);
        let closed = health.snapshot_for(&k).unwrap();
        assert_eq!(closed.circuit, CircuitState::Closed);
        assert_eq!(closed.consecutive_failures, 0);
        assert_eq!(closed.failed_requests, 3);
        assert_eq!(closed.successful_requests, 1);
        assert!(health.admit(&k).allowed);
    }

    #[test]
    fn failed_half_open_probe_reopens_and_transport_errors_count() {
        let health = matrix(1, 20);
        let k = key("probe-fail");
        assert!(health.admit(&k).allowed);
        // Connect-style transport failure (status None) is breaker-class.
        health.record_failure(&k, &provider_error(None));
        assert!(matches!(
            health.snapshot_for(&k).unwrap().circuit,
            CircuitState::Open { .. }
        ));
        assert!(!health.admit(&k).allowed);
        std::thread::sleep(std::time::Duration::from_millis(30));
        let probe = health.admit(&k);
        assert!(probe.allowed && probe.probe);
        // Probe fails: back to Open with a fresh deadline.
        health.record_failure(&k, &provider_error(Some(503)));
        assert!(matches!(
            health.snapshot_for(&k).unwrap().circuit,
            CircuitState::Open { .. }
        ));
        assert!(!health.admit(&k).allowed);
        // Credential errors never progress the breaker.
        health.record_failure(
            &k,
            &AthenaError::Auth {
                provider: "openai".into(),
                message: "bad key".into(),
            },
        );
        assert!(matches!(
            health.snapshot_for(&k).unwrap().circuit,
            CircuitState::Open { .. }
        ));
    }

    #[test]
    fn dropped_probe_stream_releases_half_open_slot_for_next_probe() {
        let health = matrix(1, 10);
        let k = key("dropped");
        health.record_failure(&k, &provider_error(Some(503)));
        assert!(!health.admit(&k).allowed);
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(health.admit(&k).allowed);
        assert!(!health.admit(&k).allowed);
        // Probe stream dropped with no outcome: slot must free up.
        let inner = stream::iter(Vec::<Result<StreamDelta, AthenaError>>::new()).boxed();
        drop(InstrumentedStream::new(
            Arc::new(health.clone()),
            k.clone(),
            Instant::now(),
            inner,
            true,
        ));
        assert!(health.admit(&k).allowed);
    }

    #[test]
    fn snapshots_are_sorted_and_metrics_windowed() {
        let health = matrix(4, 1_000);
        let alpha = ("anthropic".into(), "alpha".into());
        let beta = ("openai".into(), "beta".into());
        // One admitted-but-unresolved request is enough to list a target.
        assert!(health.admit(&alpha).allowed);
        health.record_failure(&beta, &provider_error(Some(503)));
        health.record_success(&beta);
        health.record_success(&beta);
        health.record_ttft(&beta, 100.0);
        health.record_ttft(&beta, 300.0);
        health.record_throughput(&beta, 10.0);
        health.record_throughput(&beta, f64::NAN);
        let snapshots = health.snapshots();
        let keys: Vec<_> = snapshots
            .iter()
            .map(|s| (s.provider_id.as_str(), s.model_id.as_str()))
            .collect();
        assert_eq!(keys, vec![("anthropic", "alpha"), ("openai", "beta")]);
        let beta_snapshot = health.snapshot_for(&beta).unwrap();
        assert_eq!(beta_snapshot.error_rate, 1.0 / 3.0);
        assert_eq!(beta_snapshot.rolling_ttft_ms, Some(200.0));
        assert_eq!(beta_snapshot.streaming_deltas_per_sec, Some(10.0));
        assert_eq!(beta_snapshot.successful_requests, 2);
        assert_eq!(beta_snapshot.failed_requests, 1);
        let alpha_snapshot = health.snapshot_for(&alpha).unwrap();
        assert_eq!(alpha_snapshot.circuit, CircuitState::Closed);
        assert_eq!(alpha_snapshot.total_requests, 0);
    }

    #[test]
    fn extreme_open_duration_saturates_without_panic() {
        let health = matrix(1, u64::MAX);
        let k = key("extreme");
        health.record_failure(&k, &provider_error(None));
        assert!(!health.admit(&k).allowed);
        assert!(health.retry_in_secs(&k).unwrap() > 0);
    }

    #[tokio::test]
    async fn dropping_resolved_probe_does_not_release_a_later_probe() {
        let health = Arc::new(matrix(1, 0));
        let k = key("overlap");
        health.record_failure(&k, &provider_error(None));
        assert!(health.admit(&k).probe);
        let inner = stream::iter([Ok(StreamDelta::TextDelta { delta: "ok".into() })]).boxed();
        let mut old =
            InstrumentedStream::new(health.clone(), k.clone(), Instant::now(), inner, true);
        assert!(old.next().await.unwrap().is_ok());
        health.record_failure(&k, &provider_error(None));
        assert!(health.admit(&k).probe);
        drop(old);
        assert!(!health.admit(&k).allowed);
    }

    #[tokio::test]
    async fn instrumented_stream_records_ttft_success_and_throughput() {
        let health = matrix(3, 1_000);
        let k = key("metrics");
        let inner = stream::iter(vec![
            Ok::<StreamDelta, AthenaError>(StreamDelta::TextDelta { delta: "a".into() }),
            Ok(StreamDelta::TextDelta { delta: "b".into() }),
            Ok(StreamDelta::TextDelta { delta: "c".into() }),
        ])
        .boxed();
        let mut stream = InstrumentedStream::new(
            Arc::new(health.clone()),
            k.clone(),
            Instant::now(),
            inner,
            false,
        );
        while let Some(delta) = stream.next().await {
            delta.unwrap();
        }
        let snapshot = health.snapshot_for(&k).unwrap();
        assert_eq!(snapshot.circuit, CircuitState::Closed);
        assert_eq!(snapshot.successful_requests, 1);
        assert_eq!(snapshot.total_requests, 1);
        let ttft = snapshot.rolling_ttft_ms.expect("ttft sample");
        assert!(ttft >= 0.0);
        let throughput = snapshot
            .streaming_deltas_per_sec
            .expect("throughput sample");
        assert!(
            throughput >= 3.0,
            "3 deltas should yield >= 3/sec, got {throughput}"
        );
    }

    #[tokio::test]
    async fn mid_stream_errors_after_first_delta_do_not_trip_breaker() {
        let health = matrix(1, 1_000);
        let k = key("stream-fail");
        let inner = stream::iter(vec![
            Ok::<StreamDelta, AthenaError>(StreamDelta::TextDelta { delta: "x".into() }),
            Err(provider_error(Some(502))),
        ])
        .boxed();
        // The first delta already reported success, so the later mid-stream
        // error must not re-trip the breaker; it only marks the error string.
        let mut stream = InstrumentedStream::new(
            Arc::new(health.clone()),
            k.clone(),
            Instant::now(),
            inner,
            false,
        );
        while let Some(delta) = stream.next().await {
            let _ = delta;
        }
        let snapshot = health.snapshot_for(&k).unwrap();
        assert_eq!(snapshot.circuit, CircuitState::Closed);
        assert_eq!(snapshot.successful_requests, 1);
        assert!(snapshot.last_error.is_some());
    }

    #[tokio::test]
    async fn pre_first_delta_stream_errors_trip_the_breaker() {
        let health = matrix(1, 1_000);
        let k = key("pre-first");
        let inner = stream::iter(vec![Err::<StreamDelta, AthenaError>(provider_error(Some(
            503,
        )))])
        .boxed();
        let mut stream = InstrumentedStream::new(
            Arc::new(health.clone()),
            k.clone(),
            Instant::now(),
            inner,
            true,
        );
        assert!(stream.next().await.unwrap().is_err());
        assert!(matches!(
            health.snapshot_for(&k).unwrap().circuit,
            CircuitState::Open { .. }
        ));
    }
}
