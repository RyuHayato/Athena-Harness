//! End-to-end integration tests for the `athena-eval` deterministic
//! benchmark harness: hermetic multi-trial isolation, bounded timeouts on
//! hung sessions and hung grader commands, concurrency capping, metric
//! aggregation, and report rendering.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalPolicy, ApprovalRequest, AthenaError, ContentBlock, ConversationTurn,
    EvalAssertion, EvalEngine, EvalTaskSpec, EventStream, HarnessEvent, HarnessKernel,
    HarnessSession, ModelTarget, SandboxMode, SessionConfig, StreamDelta, TaskPhase, TurnRole,
};
use chrono::Utc;
use futures::StreamExt;

use athena_eval::{
    execute_suite, execute_suite_with_options, parse_suite_json, pass_hat_k,
    render_markdown_report, run_single_trial, run_single_trial_with_options, unbiased_pass_at_k,
    AthenaEvalRunner, EvalRunOptions, TrialOutcome,
};

// ---------------------------------------------------------------------------
// Scripted kernel: a controllable stand-in for the real harness kernel.
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum Script {
    /// Writes `stamp.txt` into the trial cwd (if absent) and answers
    /// `sandbox-fresh`; if `stamp.txt` already exists answers
    /// `sandbox-contaminated` — turning cross-trial leakage into failures.
    Agent,
    /// Streams `text` as an assistant TextDelta and exits cleanly.
    Respond(String),
    /// Same as Respond but delivered as a `TurnAppended` assistant turn with
    /// a Text content block (exercises the transcript fallback capture).
    RespondViaTurn(String),
    /// Emits `text` BOTH as streamed `TextDelta` tokens AND as a final
    /// `TurnAppended` assistant turn — exactly what real `AthenaKernel`
    /// sessions do; transcript capture must record the text exactly once.
    RespondAndTurn(String),
    /// Never yields an event and never terminates (hangs forever).
    Hung,
    /// `submit_prompt` fails immediately with a provider error.
    ProviderError,
}

#[derive(Debug, PartialEq, Eq)]
struct RecordedSessionConfig {
    cwd: PathBuf,
    model_id: String,
    restricted: bool,
    approval_policy: &'static str,
    verification_enabled: bool,
}

struct KernelState {
    script: Script,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    work_ms: u64,
    session_configs: Mutex<Vec<RecordedSessionConfig>>,
}

struct ScriptedKernel {
    state: Arc<KernelState>,
}

struct ScriptedSession {
    cwd: PathBuf,
    state: Arc<KernelState>,
}

impl ScriptedKernel {
    fn new(script: Script) -> Self {
        Self {
            state: Arc::new(KernelState {
                script,
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                work_ms: 0,
                session_configs: Mutex::new(Vec::new()),
            }),
        }
    }

    fn with_work_ms(script: Script, work_ms: u64) -> Self {
        Self {
            state: Arc::new(KernelState {
                script,
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                work_ms,
                session_configs: Mutex::new(Vec::new()),
            }),
        }
    }

    fn max_in_flight(&self) -> usize {
        self.state.max_in_flight.load(Ordering::SeqCst)
    }
}

fn turn_event(session_id: &str, text: String) -> HarnessEvent {
    HarnessEvent::TurnAppended {
        session_id: session_id.to_string(),
        turn: ConversationTurn {
            id: "turn-1".to_string(),
            parent_id: None,
            role: TurnRole::Assistant,
            blocks: vec![ContentBlock::Text {
                text,
                cache_control: None,
            }],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        },
        timestamp: Utc::now(),
    }
}

fn text_delta_event(text: String) -> HarnessEvent {
    HarnessEvent::StreamDelta {
        session_id: "scripted".to_string(),
        delta: StreamDelta::TextDelta { delta: text },
        timestamp: Utc::now(),
    }
}

fn end_event() -> HarnessEvent {
    HarnessEvent::Notice {
        session_id: "scripted".to_string(),
        message: "script finished".to_string(),
        timestamp: Utc::now(),
    }
}

fn stream_from_events(
    events: Vec<Result<HarnessEvent, AthenaError>>,
) -> Result<EventStream, AthenaError> {
    Ok(futures::stream::iter(events).boxed())
}

#[async_trait]
impl HarnessSession for ScriptedSession {
    fn session_id(&self) -> &str {
        "scripted-session"
    }

    fn current_target(&self) -> ModelTarget {
        ModelTarget::gpt_6_1_sol_default()
    }

    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        let state = Arc::clone(&self.state);
        let cwd = self.cwd.clone();

        let now_in_flight = state.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        state.max_in_flight.fetch_max(now_in_flight, Ordering::SeqCst);

        match state.script.clone() {
            Script::Agent => {
                // Interact with THIS trial's sandbox for real: prove
                // freshness, then leave a stamp that would contaminate any
                // leaky sibling sandbox.
                if state.work_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(state.work_ms)).await;
                }
                let contaminated = cwd.join("stamp.txt").exists();
                if contaminated {
                    std::fs::write(cwd.join("leak-evidence.txt"), "leaked").ok();
                } else {
                    std::fs::write(cwd.join("stamp.txt"), "first-trial-visit").ok();
                }
                std::fs::create_dir_all(cwd.join("out")).ok();
                std::fs::write(cwd.join("out/answer.txt"), "42\n").ok();
                let reply = if contaminated {
                    "sandbox-contaminated"
                } else {
                    "sandbox-fresh"
                };
                state.in_flight.fetch_sub(1, Ordering::SeqCst);
                stream_from_events(vec![
                    Ok(text_delta_event(reply.to_string())),
                    Ok(end_event()),
                ])
            }
            Script::Respond(text) => {
                state.in_flight.fetch_sub(1, Ordering::SeqCst);
                stream_from_events(vec![Ok(text_delta_event(text)), Ok(end_event())])
            }
            Script::RespondViaTurn(text) => {
                state.in_flight.fetch_sub(1, Ordering::SeqCst);
                stream_from_events(vec![
                    Ok(turn_event("scripted-session", text)),
                    Ok(end_event()),
                ])
            }
            Script::RespondAndTurn(text) => {
                state.in_flight.fetch_sub(1, Ordering::SeqCst);
                stream_from_events(vec![
                    Ok(text_delta_event(text.clone())),
                    Ok(turn_event("scripted-session", text)),
                    Ok(end_event()),
                ])
            }
            Script::Hung => {
                // Never yields, never ends: only the harness timeout can
                // rescue the trial. The in-flight counter stays elevated,
                // which is fine — the trial is genuinely stuck.
                Ok(futures::stream::pending().boxed())
            }
            Script::ProviderError => {
                state.in_flight.fetch_sub(1, Ordering::SeqCst);
                Err(AthenaError::Provider {
                    provider: "scripted".to_string(),
                    status: Some(500),
                    retry_after_secs: None,
                    message: "simulated provider failure".to_string(),
                })
            }
        }
    }

    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn resolve_approval(
        &self,
        _request_id: &str,
        _decision: athena_contract::ApprovalDecision,
    ) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
        Ok(())
    }
}

#[async_trait]
impl HarnessKernel for ScriptedKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        _target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(ScriptedSession {
            cwd,
            state: Arc::clone(&self.state),
        }))
    }

    async fn create_session_with_config(
        &self,
        config: SessionConfig,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        let approval_policy = match config.approval_policy {
            ApprovalPolicy::AutoAllow => "auto_allow",
            ApprovalPolicy::Interactive => "interactive",
            ApprovalPolicy::DenyAll => "deny_all",
        };
        self.state
            .session_configs
            .lock()
            .expect("session config lock")
            .push(RecordedSessionConfig {
                cwd: config.cwd.clone(),
                model_id: config.target.model_id,
                restricted: matches!(config.sandbox_mode, SandboxMode::Restricted),
                approval_policy,
                verification_enabled: config.verification_enabled,
            });
        Ok(Arc::new(ScriptedSession {
            cwd: config.cwd,
            state: Arc::clone(&self.state),
        }))
    }

    async fn resume_session(
        &self,
        _session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn search_sessions(
        &self,
        _query: &str,
    ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

// ---------------------------------------------------------------------------
// Approval-gate kernel: a stand-in that parks on `ApprovalQueued` exactly
// like a real `AthenaKernel` session, and only continues once the harness
// resolves the request via `resolve_approval`.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ApprovalGateShared {
    resolved: Mutex<Vec<String>>,
    notify: tokio::sync::Notify,
}

struct ApprovalGateKernel {
    shared: Arc<ApprovalGateShared>,
}

struct ApprovalGateSession {
    shared: Arc<ApprovalGateShared>,
}

fn approval_queued_event(request_id: &str) -> HarnessEvent {
    HarnessEvent::ApprovalQueued {
        request: ApprovalRequest {
            id: request_id.to_string(),
            session_id: "approval-gate".to_string(),
            tool_name: "shell".to_string(),
            summary: "run compound command".to_string(),
            command_or_path: "cargo build && cargo test".to_string(),
            prefix_rule_candidate: None,
            created_at: Utc::now(),
        },
        timestamp: Utc::now(),
    }
}

#[async_trait]
impl HarnessSession for ApprovalGateSession {
    fn session_id(&self) -> &str {
        "approval-gate"
    }

    fn current_target(&self) -> ModelTarget {
        ModelTarget::gpt_6_1_sol_default()
    }

    async fn submit_prompt(
        &self,
        _prompt: String,
        _phase: TaskPhase,
    ) -> Result<EventStream, AthenaError> {
        let shared = Arc::clone(&self.shared);
        let stream = futures::stream::unfold(0u8, move |phase| {
            let shared = Arc::clone(&shared);
            async move {
                match phase {
                    // Queue an approval, then park like a real kernel until
                    // the harness resolves it.
                    0 => Some((Ok(approval_queued_event("approval-req-1")), 1u8)),
                    1 => loop {
                        let resolved = shared
                            .resolved
                            .lock()
                            .expect("resolved lock")
                            .iter()
                            .any(|id| id == "approval-req-1");
                        if resolved {
                            break Some((Ok(text_delta_event(
                                "approval-unblocked".to_string(),
                            )), 2u8));
                        }
                        // Bounded poll loop; only the resolution (or the
                        // trial timeout dropping this stream) ends it.
                        let _ = tokio::time::timeout(
                            Duration::from_millis(100),
                            shared.notify.notified(),
                        )
                        .await;
                    },
                    _ => None,
                }
            }
        })
        .boxed();
        Ok(stream)
    }

    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn resolve_approval(
        &self,
        request_id: &str,
        _decision: ApprovalDecision,
    ) -> Result<(), AthenaError> {
        self.shared
            .resolved
            .lock()
            .expect("resolved lock")
            .push(request_id.to_string());
        self.shared.notify.notify_one();
        Ok(())
    }

    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
        Ok(())
    }
}

#[async_trait]
impl HarnessKernel for ApprovalGateKernel {
    async fn create_session(
        &self,
        _cwd: PathBuf,
        _target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(ApprovalGateSession {
            shared: Arc::clone(&self.shared),
        }))
    }

    async fn resume_session(
        &self,
        _session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn search_sessions(
        &self,
        _query: &str,
    ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

// ---------------------------------------------------------------------------
// Counting kernel: the first `budget` sessions answer PASS, every later
// session answers with a never-matching needle. With `trials` sessions in
// total the success count is deterministic even under full concurrency.
// ---------------------------------------------------------------------------

struct CountingKernel {
    budget: Arc<AtomicUsize>,
}

struct CountingSession {
    _cwd: PathBuf,
    budget: Arc<AtomicUsize>,
}

#[async_trait]
impl HarnessSession for CountingSession {
    fn session_id(&self) -> &str {
        "counting"
    }

    fn current_target(&self) -> ModelTarget {
        ModelTarget::gpt_6_1_sol_default()
    }

    async fn submit_prompt(
        &self,
        _prompt: String,
        _phase: TaskPhase,
    ) -> Result<EventStream, AthenaError> {
        // CAS decrement: exactly `budget` sessions pass and the counter
        // never wraps (a plain fetch_sub would underflow past zero and let
        // every later session "pass" again).
        let pass = self
            .budget
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |b| b.checked_sub(1))
            .is_ok();
        let reply = if pass { "PASS-OK" } else { "NOPE-NEVER" };
        Ok(futures::stream::iter(vec![Ok(text_delta_event(reply.to_string()))]).boxed())
    }

    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn resolve_approval(
        &self,
        _request_id: &str,
        _decision: ApprovalDecision,
    ) -> Result<(), AthenaError> {
        Ok(())
    }

    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
        Ok(())
    }
}

#[async_trait]
impl HarnessKernel for CountingKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        _target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(CountingSession {
            _cwd: cwd,
            budget: Arc::clone(&self.budget),
        }))
    }

    async fn resume_session(
        &self,
        _session_id: &str,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Cancelled)
    }

    async fn search_sessions(
        &self,
        _query: &str,
    ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

// ---------------------------------------------------------------------------
// Task builders
// ---------------------------------------------------------------------------

fn seeds(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

fn agent_task(id: &str, timeout_secs: u64) -> EvalTaskSpec {
    EvalTaskSpec {
        id: id.to_string(),
        prompt: "create the stamp artifact in this sandbox".to_string(),
        seed_files: seeds(&[("input.txt", "seed-content-42")]),
        target: None,
        assertions: vec![
            EvalAssertion::FileExists {
                path: "out/answer.txt".to_string(),
            },
            EvalAssertion::FileContains {
                path: "out/answer.txt".to_string(),
                needle: "42".to_string(),
            },
            EvalAssertion::ResponseContains {
                needle: "sandbox-fresh".to_string(),
            },
        ],
        timeout_secs,
    }
}

fn ok_command() -> String {
    if cfg!(windows) {
        "exit /b 0".to_string()
    } else {
        "exit 0".to_string()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_trials_are_fully_isolated_and_all_metrics_peak() {
    // If ANY trial state leaked into a sibling sandbox, that trial would
    // answer `sandbox-contaminated`, fail its ResponseContains assertion,
    // and drag the metrics below 1.0.
    let kernel = Arc::new(ScriptedKernel::new(Script::Agent));
    let tasks = vec![
        agent_task("iso-alpha", 30),
        agent_task("iso-beta", 30),
    ];
    let report = execute_suite(kernel, tasks, 4, 4).await.expect("suite");
    assert_eq!(report.k, 4);
    assert_eq!(report.cases.len(), 2);
    for case in &report.cases {
        assert_eq!(case.trials, 4, "case {}", case.task_id);
        assert_eq!(case.successes, 4, "case {} must pass all trials", case.task_id);
        assert!((case.pass_at_1 - 1.0).abs() < 1e-12);
        assert!((case.pass_at_k - 1.0).abs() < 1e-12);
        assert!((case.pass_hat_k - 1.0).abs() < 1e-12);
        assert!(case.failure_reasons.is_empty());
    }
    assert!((report.mean_pass_at_1 - 1.0).abs() < 1e-12);
    assert!((report.mean_pass_at_k - 1.0).abs() < 1e-12);
    assert!((report.mean_pass_hat_k - 1.0).abs() < 1e-12);
}

#[tokio::test]
async fn deterministic_pass_fail_aggregation_matches_exact_math() {
    // Task `always` passes every trial (real ExitCodeZero + transcript hit);
    // task `never` fails every trial (its needle never appears).
    let always = EvalTaskSpec {
        id: "always".to_string(),
        prompt: "echo back".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![
            EvalAssertion::ResponseContains {
                needle: "ALL-GREEN".to_string(),
            },
            EvalAssertion::ExitCodeZero { command: ok_command() },
        ],
        timeout_secs: 30,
    };
    let never = EvalTaskSpec {
        id: "never".to_string(),
        prompt: "impossible".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "IMPOSSIBLE-NEVER-SAID".to_string(),
        }],
        timeout_secs: 30,
    };

    let pass_kernel = Arc::new(ScriptedKernel::new(Script::Respond(
        "ALL-GREEN done".to_string(),
    )));
    let fail_kernel = Arc::new(ScriptedKernel::new(Script::Respond(
        "cannot comply".to_string(),
    )));

    let report = execute_suite(pass_kernel, vec![always], 3, 3)
        .await
        .expect("always suite");
    let case = &report.cases[0];
    assert_eq!(case.successes, 3);
    assert!((case.pass_at_k - 1.0).abs() < 1e-12);
    assert!((case.pass_hat_k - 1.0).abs() < 1e-12);

    let report = execute_suite(fail_kernel, vec![never], 3, 3)
        .await
        .expect("never suite");
    let case = &report.cases[0];
    assert_eq!(case.successes, 0);
    assert!((case.pass_at_1 - 0.0).abs() < 1e-12);
    assert!((case.pass_at_k - 0.0).abs() < 1e-12);
    assert!((case.pass_hat_k - 0.0).abs() < 1e-12);
    assert!(
        case.failure_reasons.iter().any(|r| r.contains("IMPOSSIBLE-NEVER-SAID")),
        "failure reasons: {:?}",
        case.failure_reasons
    );
}

#[tokio::test]
async fn mixed_suite_means_are_exact() {
    // One fully passing task + one fully failing task, k=2 => means of 0.5.
    let passing = EvalTaskSpec {
        id: "good".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "YES".to_string(),
        }],
        timeout_secs: 20,
    };
    let failing = EvalTaskSpec {
        id: "bad".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "NO-NEVER".to_string(),
        }],
        timeout_secs: 20,
    };
    // A single kernel must respond differently per task: use the prompt echo
    // script — Respond passes a fixed string, so instead build a kernel whose
    // reply derives from the prompt: "good" -> YES, else NO.
    struct PromptChoiceKernel;
    struct ChoiceSession {
        cwd: PathBuf,
    }
    #[async_trait]
    impl HarnessSession for ChoiceSession {
        fn session_id(&self) -> &str {
            "choice"
        }
        fn current_target(&self) -> ModelTarget {
            ModelTarget::gpt_6_1_sol_default()
        }
        async fn submit_prompt(
            &self,
            prompt: String,
            _phase: TaskPhase,
        ) -> Result<EventStream, AthenaError> {
            let reply = if prompt.contains("good") { "YES" } else { "NOT-YES" };
            let cwd = self.cwd.clone();
            let events: Vec<Result<HarnessEvent, AthenaError>> = vec![
                Ok(text_delta_event(format!("{reply} (cwd={})", cwd.display()))),
                Ok(end_event()),
            ];
            stream_from_events(events)
        }
        async fn undo_last_turn(&self) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn resolve_approval(
            &self,
            _request_id: &str,
            _decision: athena_contract::ApprovalDecision,
        ) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
            Ok(())
        }
    }
    #[async_trait]
    impl HarnessKernel for PromptChoiceKernel {
        async fn create_session(
            &self,
            cwd: PathBuf,
            _target: ModelTarget,
        ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Ok(Arc::new(ChoiceSession { cwd }))
        }
        async fn resume_session(
            &self,
            _session_id: &str,
        ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn search_sessions(
            &self,
            _query: &str,
        ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
            Ok(Vec::new())
        }
    }

    let good_task = EvalTaskSpec { prompt: "good task".to_string(), ..passing };
    let report = execute_suite(Arc::new(PromptChoiceKernel), vec![good_task, failing], 2, 4)
        .await
        .expect("suite");
    assert_eq!(report.k, 2);
    assert_eq!(report.cases.len(), 2);
    assert!((report.mean_pass_at_1 - 0.5).abs() < 1e-12);
    assert!((report.mean_pass_at_k - 0.5).abs() < 1e-12);
    assert!((report.mean_pass_hat_k - 0.5).abs() < 1e-12);
    // pass@k is the unbiased estimator: c=k => 1, c=0 => 0.
    let good = report.cases.iter().find(|c| c.task_id == "good").unwrap();
    let bad = report.cases.iter().find(|c| c.task_id == "bad").unwrap();
    assert!((good.pass_at_k - 1.0).abs() < 1e-12);
    assert!((bad.pass_at_k - 0.0).abs() < 1e-12);
    assert!((good.pass_hat_k - 1.0).abs() < 1e-12);
    assert!((bad.pass_hat_k - 0.0).abs() < 1e-12);
}

#[tokio::test]
async fn hung_session_is_rescued_by_trial_timeout() {
    let kernel = Arc::new(ScriptedKernel::new(Script::Hung));
    let task = EvalTaskSpec {
        id: "hung".to_string(),
        prompt: "never finishes".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "anything".to_string(),
        }],
        timeout_secs: 2,
    };
    let started = std::time::Instant::now();
    let report = execute_suite(kernel, vec![task], 2, 2).await.expect("suite");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(20),
        "hung session must be bounded by the trial timeout, took {elapsed:?}"
    );
    let case = &report.cases[0];
    assert_eq!(case.trials, 2);
    assert_eq!(case.successes, 0);
    assert!(case.pass_at_1.abs() < 1e-12);
    assert!(case.pass_hat_k.abs() < 1e-12);
    assert!(
        case.failure_reasons.iter().any(|r| r.contains("timed out")),
        "reasons: {:?}",
        case.failure_reasons
    );
}

#[tokio::test]
async fn provider_error_is_a_recorded_failure() {
    let kernel = Arc::new(ScriptedKernel::new(Script::ProviderError));
    let task = EvalTaskSpec {
        id: "broken-provider".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![],
        timeout_secs: 10,
    };
    let outcome = run_single_trial(kernel, Arc::new(task), 0).await;
    assert!(!outcome.passed);
    let reason = outcome.failure_reason.expect("reason");
    assert!(reason.contains("session error"), "reason: {reason}");
    assert!(reason.contains("simulated provider failure"), "reason: {reason}");
}

#[tokio::test]
async fn trial_sessions_use_explicit_restricted_eval_config() {
    let kernel_impl = Arc::new(ScriptedKernel::new(Script::Respond("CONFIG-OK".to_string())));
    let kernel: Arc<dyn HarnessKernel> = kernel_impl.clone();
    for (trial_idx, (auto_approve, expected_policy)) in
        [(true, "auto_allow"), (false, "interactive")].into_iter().enumerate()
    {
        let task = EvalTaskSpec {
            id: format!("config-{trial_idx}"),
            prompt: "p".to_string(),
            seed_files: BTreeMap::new(),
            target: None,
            assertions: vec![EvalAssertion::ResponseContains {
                needle: "CONFIG-OK".to_string(),
            }],
            timeout_secs: 10,
        };
        let outcome = run_single_trial_with_options(
            Arc::clone(&kernel),
            Arc::new(task),
            trial_idx,
            auto_approve,
        )
        .await;
        assert!(outcome.passed, "reason: {:?}", outcome.failure_reason);
        let configs = kernel_impl
            .state
            .session_configs
            .lock()
            .expect("session config lock");
        let config = &configs[trial_idx];
        assert!(config.restricted, "trial must never inherit bypass mode");
        assert_eq!(config.approval_policy, expected_policy);
        assert!(!config.verification_enabled);
        assert_eq!(config.model_id, "gpt-6.1-sol");
        assert!(config.cwd.is_absolute(), "session cwd is the trial sandbox");
    }
}

#[tokio::test]
async fn assertion_free_trial_is_reported_as_ungraded_smoke() {
    let kernel: Arc<dyn HarnessKernel> =
        Arc::new(ScriptedKernel::new(Script::Respond("finished".to_string())));
    let task = EvalTaskSpec {
        id: "smoke-only".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: Vec::new(),
        timeout_secs: 10,
    };
    let report = execute_suite(kernel, vec![task], 1, 1).await.expect("suite");
    let case = &report.cases[0];
    assert_eq!(case.successes, 0, "an ungraded smoke must not count as a scored success");
    assert!(case.failure_reasons[0].contains("ungraded smoke"));
}

#[tokio::test]
async fn invalid_seed_path_fails_the_trial_before_any_session_run() {
    // Kernel would pass if it ever ran — the seed rejection must fail first.
    let kernel = Arc::new(ScriptedKernel::new(Script::Agent));
    let task = EvalTaskSpec {
        id: "evil-seeds".to_string(),
        prompt: "p".to_string(),
        seed_files: seeds(&[("../escape.txt", "evil")]),
        target: None,
        assertions: vec![],
        timeout_secs: 10,
    };
    let outcome = run_single_trial(kernel, Arc::new(task), 0).await;
    assert!(!outcome.passed);
    let reason = outcome.failure_reason.expect("reason");
    assert!(
        reason.contains("seed materialization failed") && reason.contains("../escape.txt"),
        "reason: {reason}"
    );
}

#[tokio::test]
async fn transcript_capture_works_via_turn_appended_blocks() {
    let kernel = Arc::new(ScriptedKernel::new(Script::RespondViaTurn(
        "delivered via TurnAppended: TURN-OK".to_string(),
    )));
    let task = EvalTaskSpec {
        id: "turn-capture".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "TURN-OK".to_string(),
        }],
        timeout_secs: 20,
    };
    let outcome = run_single_trial(kernel, Arc::new(task), 0).await;
    assert!(outcome.passed, "reason: {:?}", outcome.failure_reason);
}

#[tokio::test]
async fn concurrency_cap_is_enforced_and_parallelism_happens() {
    // Cap of 2: never more than 2 trials in flight simultaneously.
    let kernel = Arc::new(ScriptedKernel::with_work_ms(Script::Agent, 120));
    let suite_kernel: Arc<dyn HarnessKernel> = kernel.clone();
    let tasks = vec![agent_task("capped", 60)];
    let report = execute_suite(suite_kernel, tasks, 6, 2).await.expect("suite");
    assert_eq!(report.cases[0].successes, 6);
    assert!(
        kernel.max_in_flight() <= 2,
        "max in-flight was {}",
        kernel.max_in_flight()
    );

    // Generous cap: overlapping trials must actually happen. The work slice
    // (600ms) must dominate sandbox startup jitter (sequential `git init`
    // spawns can stagger trial entry by >150ms under heavy host CPU load),
    // otherwise the overlap phase degenerates to sequential execution and
    // `max_in_flight` stays 1 — a pure timing flake.
    let kernel = Arc::new(ScriptedKernel::with_work_ms(Script::Agent, 600));
    let suite_kernel: Arc<dyn HarnessKernel> = kernel.clone();
    let tasks = vec![agent_task("wide", 60)];
    let report = execute_suite(suite_kernel, tasks, 4, 32).await.expect("suite");
    assert_eq!(report.cases[0].successes, 4);
    assert!(
        kernel.max_in_flight() >= 2,
        "trials never overlapped (max in-flight {})",
        kernel.max_in_flight()
    );
}

#[tokio::test]
async fn hung_grader_command_is_bounded_inside_a_real_trial() {
    // A passing agent whose verification command hangs forever: the grader
    // must kill it at the bounded grader timeout and fail the trial —
    // quickly.
    let kernel = Arc::new(ScriptedKernel::new(Script::Respond(
        "work done: GRADER-HANG-CHECK".to_string(),
    )));
    let hang_command = if cfg!(windows) {
        "ping -n 120 127.0.0.1 > nul".to_string()
    } else {
        "sleep 120".to_string()
    };
    let task = EvalTaskSpec {
        id: "grader-hang".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![
            EvalAssertion::ResponseContains {
                needle: "GRADER-HANG-CHECK".to_string(),
            },
            EvalAssertion::ExitCodeZero { command: hang_command },
        ],
        // The grader command timeout is the tighter of the 30s default and
        // this task budget, so the hang must be killed within ~8s.
        timeout_secs: 8,
    };
    let started = std::time::Instant::now();
    let outcome = run_single_trial(kernel, Arc::new(task), 0).await;
    let elapsed = started.elapsed();
    assert!(!outcome.passed, "hung grader command must fail the trial");
    let reason = outcome.failure_reason.expect("reason");
    assert!(
        reason.contains("grader timeout"),
        "reason: {reason}"
    );
    assert!(
        elapsed < Duration::from_secs(30),
        "hung grader command was not bounded: {elapsed:?}"
    );
}

#[tokio::test]
async fn eval_engine_trait_entry_point_produces_report() {
    let runner = AthenaEvalRunner::new();
    let kernel = Arc::new(ScriptedKernel::new(Script::Agent));
    let tasks = vec![agent_task("engine-entry", 30)];
    let report = runner
        .run_suite(kernel, tasks, 2, 4)
        .await
        .expect("engine suite");
    assert_eq!(report.k, 2);
    assert_eq!(report.cases[0].successes, 2);
    assert!((report.mean_pass_hat_k - 1.0).abs() < 1e-12);

    // Default constructible too (used by athena-app wiring).
    #[allow(clippy::default_constructed_unit_structs)]
    let runner = AthenaEvalRunner::default();
    let kernel = Arc::new(ScriptedKernel::new(Script::Agent));
    let report = runner
        .run_suite(kernel, vec![agent_task("engine-default", 30)], 1, 1)
        .await
        .expect("engine suite");
    assert_eq!(report.cases[0].trials, 1);
    assert!((report.cases[0].pass_at_1 - 1.0).abs() < 1e-12);
}

#[tokio::test]
async fn markdown_report_renders_ranked_leaderboard_from_real_suite() {
    struct ChoiceSession {
        cwd: PathBuf,
    }
    #[async_trait]
    impl HarnessSession for ChoiceSession {
        fn session_id(&self) -> &str {
            "choice"
        }
        fn current_target(&self) -> ModelTarget {
            ModelTarget::gpt_6_1_sol_default()
        }
        async fn submit_prompt(
            &self,
            prompt: String,
            _phase: TaskPhase,
        ) -> Result<EventStream, AthenaError> {
            let reply = if prompt.contains("shiny") { "GOLD" } else { "LEAD" };
            let _ = &self.cwd;
            let events: Vec<Result<HarnessEvent, AthenaError>> = vec![
                Ok(text_delta_event(reply.to_string())),
                Ok(end_event()),
            ];
            stream_from_events(events)
        }
        async fn undo_last_turn(&self) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn resolve_approval(
            &self,
            _request_id: &str,
            _decision: athena_contract::ApprovalDecision,
        ) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
            Ok(())
        }
    }
    #[async_trait]
    impl HarnessKernel for ScriptedChoiceKernel {
        async fn create_session(
            &self,
            cwd: PathBuf,
            _target: ModelTarget,
        ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Ok(Arc::new(ChoiceSession { cwd }))
        }
        async fn resume_session(
            &self,
            _session_id: &str,
        ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn search_sessions(
            &self,
            _query: &str,
        ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
            Ok(Vec::new())
        }
    }
    struct ScriptedChoiceKernel;

    let kernel = Arc::new(ScriptedChoiceKernel);
    let gold = EvalTaskSpec {
        id: "shiny-gold".to_string(),
        prompt: "shiny task".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "GOLD".to_string(),
        }],
        timeout_secs: 20,
    };
    let lead = EvalTaskSpec {
        id: "dull-lead".to_string(),
        prompt: "dull task".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "GOLD".to_string(),
        }],
        timeout_secs: 20,
    };
    let report = execute_suite(kernel, vec![lead, gold], 2, 4).await.expect("suite");
    let md = render_markdown_report(&report);
    assert!(md.contains("# Athena Eval Suite Report"));
    assert!(md.contains("**Trials per task (k)**: 2"));
    // Ranking: the fully passing task must be Rank 1.
    let gold_rank = md.find("| 1 | `shiny-gold` |").expect("gold rank 1");
    let lead_rank = md.find("| 2 | `dull-lead` |").expect("lead rank 2");
    assert!(gold_rank < lead_rank);
    assert!(md.contains("100.00%"));
    assert!(md.contains("0.00%"));
    assert!(md.contains("## Failure reasons"));
}

#[test]
fn public_metric_surface_matches_reference_values() {
    assert!((unbiased_pass_at_k(6, 2, 2) - 0.6).abs() < 1e-9);
    assert!((pass_hat_k(4, 2, 2) - 0.25).abs() < 1e-12);
}

#[test]
fn suite_json_loader_end_to_end() {
    let raw = r#"{
        "tasks": [
            {
                "id": "swe-fix-parse",
                "prompt": "Make the parse test pass.",
                "seed_files": {"src/lib.rs": "// TODO fix\n"},
                "assertions": [
                    {"type": "exit_code_zero", "command": "cargo test"},
                    {"type": "file_exists", "path": "src/lib.rs"},
                    {"type": "file_contains", "path": "src/lib.rs", "needle": "fixed"},
                    {"type": "response_contains", "needle": "done"}
                ],
                "timeout_secs": 900
            },
            {"id": "minimal", "prompt": "p", "timeout_secs": 5}
        ]
    }"#;
    let tasks = parse_suite_json(raw).expect("parse");
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0].id, "swe-fix-parse");
    assert_eq!(tasks[0].timeout_secs, 900);
    assert_eq!(tasks[0].seed_files.get("src/lib.rs").map(String::as_str), Some("// TODO fix\n"));
    assert_eq!(tasks[0].assertions.len(), 4);
    assert_eq!(tasks[1].assertions.len(), 0);
}

#[tokio::test]
async fn sandbox_root_is_used_as_the_session_cwd() {
    // The agent must see the task's seed files: prove the session cwd is the
    // freshly materialized sandbox by having the scripted agent read the
    // seed and reflect it in the transcript.
    struct SeedEchoSession {
        cwd: PathBuf,
    }
    #[async_trait]
    impl HarnessSession for SeedEchoSession {
        fn session_id(&self) -> &str {
            "seed-echo"
        }
        fn current_target(&self) -> ModelTarget {
            ModelTarget::gpt_6_1_sol_default()
        }
        async fn submit_prompt(
            &self,
            _prompt: String,
            _phase: TaskPhase,
        ) -> Result<EventStream, AthenaError> {
            let seed = std::fs::read_to_string(self.cwd.join("input.txt"))
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|_| "SEED-MISSING".to_string());
            let events: Vec<Result<HarnessEvent, AthenaError>> = vec![
                Ok(text_delta_event(format!("seed says {seed}"))),
                Ok(end_event()),
            ];
            stream_from_events(events)
        }
        async fn undo_last_turn(&self) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn resolve_approval(
            &self,
            _request_id: &str,
            _decision: athena_contract::ApprovalDecision,
        ) -> Result<(), AthenaError> {
            Ok(())
        }
        async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
            Ok(())
        }
    }
    #[async_trait]
    impl HarnessKernel for SeedEchoKernel {
        async fn create_session(
            &self,
            cwd: PathBuf,
            _target: ModelTarget,
        ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Ok(Arc::new(SeedEchoSession { cwd }))
        }
        async fn resume_session(
            &self,
            _session_id: &str,
        ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
            Err(AthenaError::Cancelled)
        }
        async fn search_sessions(
            &self,
            _query: &str,
        ) -> Result<Vec<athena_contract::SessionSummary>, AthenaError> {
            Ok(Vec::new())
        }
    }
    struct SeedEchoKernel;

    let kernel = Arc::new(SeedEchoKernel);
    let task = EvalTaskSpec {
        id: "seed-echo".to_string(),
        prompt: "read the seed".to_string(),
        seed_files: seeds(&[("input.txt", "SEED-7734")]),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "seed says SEED-7734".to_string(),
        }],
        timeout_secs: 20,
    };
    let outcome: TrialOutcome = run_single_trial(kernel, Arc::new(task), 0).await;
    assert!(outcome.passed, "reason: {:?}", outcome.failure_reason);
}

#[tokio::test]
async fn approvals_are_auto_resolved_inside_the_trial_sandbox() {
    // A real kernel parks the session on `ApprovalQueued` until resolution.
    // The trial must auto-allow the request (default `AutoAllow` policy) so
    // compound shell commands / file edits never hang until `timeout_secs`.
    let shared = Arc::new(ApprovalGateShared::default());
    let kernel: Arc<dyn HarnessKernel> = Arc::new(ApprovalGateKernel {
        shared: Arc::clone(&shared),
    });
    let task = EvalTaskSpec {
        id: "approval-gate".to_string(),
        prompt: "compound shell work needs an approval".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "approval-unblocked".to_string(),
        }],
        // Without auto-resolution this budget expires and the trial fails.
        timeout_secs: 5,
    };
    let outcome = run_single_trial(kernel, Arc::new(task), 0).await;
    assert!(
        outcome.passed,
        "auto-approval must unblock the trial: {:?}",
        outcome.failure_reason
    );
    // The trial completing at all (well inside the 5s budget that a parked
    // approval would exhaust) is the timing signal; under a fully loaded
    // host the wall clock itself is not reliable enough to assert tighter.
    // The harness resolved the queued request through `resolve_approval`.
    let resolved = shared.resolved.lock().expect("resolved lock");
    assert_eq!(
        resolved.as_slice(),
        &["approval-req-1".to_string()][..],
        "the queued approval must be resolved exactly once"
    );
}

#[tokio::test]
async fn auto_approve_false_leaves_approvals_pending_until_timeout() {
    let shared = Arc::new(ApprovalGateShared::default());
    let kernel: Arc<dyn HarnessKernel> = Arc::new(ApprovalGateKernel {
        shared: Arc::clone(&shared),
    });
    let task = EvalTaskSpec {
        id: "approval-pending".to_string(),
        prompt: "needs an approval nobody will give".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "approval-unblocked".to_string(),
        }],
        timeout_secs: 2,
    };
    let outcome = run_single_trial_with_options(kernel, Arc::new(task), 0, false).await;
    assert!(!outcome.passed, "unresolved approval must fail the trial");
    let reason = outcome.failure_reason.expect("reason");
    assert!(
        reason.contains("timed out"),
        "the trial must be rescued by its timeout: {reason}"
    );
    assert!(
        shared.resolved.lock().expect("resolved lock").is_empty(),
        "auto_approve=false must not resolve any request"
    );
}

#[tokio::test]
async fn transcript_capture_dedupes_real_double_emitting_kernel() {
    // Script::RespondAndTurn mimics a real kernel: the same text arrives as
    // streamed deltas AND as the final `TurnAppended` turn. The captured
    // transcript must contain the text exactly once.
    let kernel = Arc::new(ScriptedKernel::new(Script::RespondAndTurn(
        "DONE".to_string(),
    )));

    // Positive: the single text is present.
    let suite_kernel: Arc<dyn HarnessKernel> = kernel.clone();
    let pass_task = EvalTaskSpec {
        id: "dedupe-positive".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "DONE".to_string(),
        }],
        timeout_secs: 20,
    };
    let outcome = run_single_trial(suite_kernel, Arc::new(pass_task), 0).await;
    assert!(outcome.passed, "reason: {:?}", outcome.failure_reason);

    // Negative tripwire: a doubled transcript would contain "DONEDONE".
    let tripwire_task = EvalTaskSpec {
        id: "dedupe-tripwire".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "DONEDONE".to_string(),
        }],
        timeout_secs: 20,
    };
    let outcome = run_single_trial(kernel, Arc::new(tripwire_task), 0).await;
    assert!(
        !outcome.passed,
        "double-appended transcript regression: DONEDONE appeared"
    );
}

#[tokio::test]
async fn execute_suite_with_options_runs_more_trials_than_k() {
    // `trials = 8, k = 3`: true low-variance unbiased pass@k with n > k.
    // Exactly 4 of the 8 trials pass (budget kernel), so every metric is
    // deterministic regardless of scheduling order.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(CountingKernel {
        budget: Arc::new(AtomicUsize::new(4)),
    });
    let task = EvalTaskSpec {
        id: "n-over-k".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "PASS-OK".to_string(),
        }],
        timeout_secs: 30,
    };
    let options = EvalRunOptions {
        k: 3,
        trials: 8,
        max_concurrency: 8,
        auto_approve: true,
    };
    let report = execute_suite_with_options(kernel, vec![task], options)
        .await
        .expect("suite");
    assert_eq!(report.k, 3);
    let case = &report.cases[0];
    assert_eq!(case.trials, 8);
    assert_eq!(case.successes, 4);
    assert!((case.pass_at_1 - 0.5).abs() < 1e-12);
    // 1 - C(4,3)/C(8,3) = 1 - 4/56.
    assert!((case.pass_at_k - (1.0 - 4.0 / 56.0)).abs() < 1e-9);
    // (4/8)^3.
    assert!((case.pass_hat_k - 0.125).abs() < 1e-12);

    // `trials < k` is clamped up to `k` so the estimator keeps full rank.
    let kernel: Arc<dyn HarnessKernel> = Arc::new(ScriptedKernel::new(Script::Respond(
        "ALL-GREEN".to_string(),
    )));
    let task = EvalTaskSpec {
        id: "clamped".to_string(),
        prompt: "p".to_string(),
        seed_files: BTreeMap::new(),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "ALL-GREEN".to_string(),
        }],
        timeout_secs: 20,
    };
    let options = EvalRunOptions {
        k: 5,
        trials: 2,
        max_concurrency: 4,
        auto_approve: true,
    };
    let report = execute_suite_with_options(kernel, vec![task], options)
        .await
        .expect("suite");
    assert_eq!(report.k, 5);
    assert_eq!(report.cases[0].trials, 5);
    assert!((report.cases[0].pass_at_k - 1.0).abs() < 1e-12);
}

#[tokio::test]
async fn runner_method_and_default_options_wire_through() {
    // `AthenaEvalRunner::execute_suite_with_options` mirrors the free
    // function, and `EvalRunOptions::default()` auto-approves.
    let runner = AthenaEvalRunner::new();
    let kernel: Arc<dyn HarnessKernel> = Arc::new(ScriptedKernel::new(Script::Agent));
    let report = runner
        .execute_suite_with_options(
            kernel,
            vec![agent_task("options-method", 30)],
            EvalRunOptions::default(),
        )
        .await
        .expect("suite");
    assert_eq!(report.k, 1);
    assert_eq!(report.cases[0].trials, 1);
    assert_eq!(report.cases[0].successes, 1);
    let options = EvalRunOptions::default();
    assert!(options.auto_approve);
    assert_eq!(options.k, 1);
    assert_eq!(options.trials, 1);
}
