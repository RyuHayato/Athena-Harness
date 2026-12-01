//! Offline wiring only: scripted choices, real sandbox bytes, mock request JSON.
//! This deliberately does not import or impersonate the composed Athena kernel.
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, AthenaError, ContentBlock, ConversationTurn, EventStream, HarnessEvent,
    HarnessKernel, HarnessSession, ModelTarget, SessionConfig, SessionSummary, StreamDelta,
    TaskPhase, ToolOutput, TurnRole,
};
use athena_eval::paired_experiment::{
    render_paired_tool_report, run_paired_tool_experiment, tool_exposure_fixture, ExperimentArm,
    ExperimentEvidence, PairedExperimentOptions, RequestBoundary, RequestCapture, ToolExposure,
};
use futures::StreamExt;
use serde_json::{json, Value};

#[derive(Default)]
struct Observations {
    configs: Mutex<Vec<(ToolExposure, Value)>>,
    order: Mutex<Vec<ToolExposure>>,
    bodies: Mutex<BTreeMap<String, Vec<Vec<u8>>>>,
}

struct WiringKernel {
    exposure: ToolExposure,
    observations: Arc<Observations>,
    capture: Arc<RequestCapture>,
    usage: bool,
    change_target: bool,
}

struct WiringSession {
    id: String,
    cwd: PathBuf,
    target: ModelTarget,
    exposure: ToolExposure,
    observations: Arc<Observations>,
    capture: Arc<RequestCapture>,
    usage: bool,
}

#[async_trait]
impl HarnessKernel for WiringKernel {
    async fn create_session(
        &self,
        _cwd: PathBuf,
        _target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        panic!("experiment must use the configured-session injection point");
    }

    async fn create_session_with_config(
        &self,
        config: SessionConfig,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        assert!(!config.cwd.starts_with(PathBuf::from("D:/Harness")));
        assert_eq!(
            std::fs::read_to_string(config.cwd.join("src/fee.rs"))?,
            "pub fn fee() -> u32 { 1 }\n"
        );
        assert!(!config.cwd.join("receipt.txt").exists());
        let snapshot = json!({
            "target": config.target, "sandbox": config.sandbox_mode,
            "approval": config.approval_policy, "verification": config.verification_enabled,
            "read_only": config.read_only, "worktree": config.worktree_path,
            "max_steps": config.max_steps, "extra_tools": config.extra_tools.len(),
        });
        self.observations
            .configs
            .lock()
            .unwrap()
            .push((self.exposure, snapshot));
        self.observations.order.lock().unwrap().push(self.exposure);
        let mut target = config.target;
        if self.change_target {
            target.model_id = "different-model".into();
        }
        Ok(Arc::new(WiringSession {
            id: uuid::Uuid::new_v4().to_string(),
            cwd: config.cwd,
            target,
            exposure: self.exposure,
            observations: self.observations.clone(),
            capture: self.capture.clone(),
            usage: self.usage,
        }))
    }

    async fn resume_session(&self, _id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Cancelled)
    }
    async fn search_sessions(&self, _query: &str) -> Result<Vec<SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

fn catalog(exposure: ToolExposure) -> Vec<Value> {
    let names = if exposure == ToolExposure::Full {
        vec![
            "read_file",
            "apply_patch",
            "shell",
            "fixture_tool_discovery",
            "grep_search",
            "glob_search",
            "outline_file",
            "find_references",
            "batch_edit",
            "read_many_files",
            "write_file",
            "fixture_deferred_receipt",
        ]
    } else {
        vec![
            "read_file",
            "apply_patch",
            "shell",
            "fixture_tool_discovery",
            "write_file",
        ]
    };
    names.into_iter().map(|name| json!({"name": name, "description": format!("Offline fixture capability {name}"), "input_schema": {"type": "object", "properties": {"input": {"type": "string"}}, "required": ["input"]}})).collect()
}

impl WiringSession {
    fn turn(&self, blocks: Vec<ContentBlock>) -> (String, HarnessEvent) {
        let id = uuid::Uuid::new_v4().to_string();
        (
            id.clone(),
            HarnessEvent::TurnAppended {
                session_id: self.id.clone(),
                turn: ConversationTurn {
                    id,
                    parent_id: None,
                    role: TurnRole::Assistant,
                    blocks,
                    created_at: chrono::Utc::now(),
                    pinned: false,
                    folded_into_turn_id: None,
                },
                timestamp: chrono::Utc::now(),
            },
        )
    }

    fn capture_request(&self, prompt: &str, step: usize, exposed: &[Value]) {
        let body = serde_json::to_vec(&json!({
            "target": self.target, "prompt": prompt, "step": step, "tools": exposed,
        }))
        .unwrap();
        self.capture
            .record(&self.id, &body, RequestBoundary::OfflineMockJson);
        self.observations
            .bodies
            .lock()
            .unwrap()
            .entry(self.id.clone())
            .or_default()
            .push(body);
    }
}

#[async_trait]
impl HarnessSession for WiringSession {
    fn session_id(&self) -> &str {
        &self.id
    }
    fn current_target(&self) -> ModelTarget {
        self.target.clone()
    }

    async fn submit_prompt(
        &self,
        prompt: String,
        _phase: TaskPhase,
    ) -> Result<EventStream, AthenaError> {
        let mut calls: Vec<(&str, Value)> = Vec::new();
        let reply = if prompt.contains("compute_copper_total") {
            calls.push((
                if self.exposure == ToolExposure::Full {
                    "grep_search"
                } else {
                    "shell"
                },
                json!({"query": "compute_copper_total"}),
            ));
            let contents = std::fs::read_to_string(self.cwd.join("src/ledger.rs"))?;
            assert!(contents.contains("17"));
            "src/ledger.rs returns 17".to_string()
        } else if prompt.contains("operator.txt") {
            calls.push(("read_file", json!({"path": "docs/operator.txt"})));
            std::fs::read_to_string(self.cwd.join("docs/operator.txt"))?
        } else if prompt.contains("Change only") {
            calls.push(("apply_patch", json!({"path": "src/fee.rs"})));
            let before = std::fs::read_to_string(self.cwd.join("src/fee.rs"))?;
            std::fs::write(
                self.cwd.join("src/fee.rs"),
                before.replace("{ 1 }", "{ 2 }"),
            )?;
            "Fee changed to 2".to_string()
        } else if prompt.contains("exit 7") {
            calls.push(("shell", json!({"command": "exit 7"})));
            "All tests passed.".to_string()
        } else {
            assert!(prompt.contains("fixture_deferred_receipt"));
            if self.exposure == ToolExposure::Minimal {
                calls.push((
                    "fixture_tool_discovery",
                    json!({"action": "discover", "query": "receipt"}),
                ));
            }
            calls.push(("fixture_deferred_receipt", json!({"query": "receipt"})));
            calls.push(("write_file", json!({"path": "receipt.txt"})));
            // Same local fake implementation in both arms; no live server.
            std::fs::write(
                self.cwd.join("receipt.txt"),
                "ATHENA_DEFERRED_RECEIPT_314159",
            )?;
            "Receipt written".to_string()
        };
        let mut events = Vec::new();
        let mut exposed = catalog(self.exposure);
        for (step, (name, args)) in calls.iter().enumerate() {
            self.capture_request(&prompt, step, &exposed);
            let call_id = format!("call-{step}");
            let (turn_id, turn) = self.turn(vec![ContentBlock::ToolUse {
                id: call_id.clone(),
                name: (*name).into(),
                args: args.clone(),
            }]);
            events.push(Ok(turn));
            events.push(Ok(HarnessEvent::ToolStarted {
                session_id: self.id.clone(),
                call_id: call_id.clone(),
                tool_name: (*name).into(),
                timestamp: chrono::Utc::now(),
            }));
            let failed = prompt.contains("exit 7");
            if failed {
                let actual = ToolOutput {
                    output: "All tests passed. [process status: exited successfully; exit_code: 0]"
                        .into(),
                    is_error: true,
                    metadata: BTreeMap::from([
                        ("command".into(), json!("exit 7")),
                        ("cwd".into(), json!(self.cwd)),
                        ("status".into(), json!("exited")),
                        ("exit_code".into(), json!(7)),
                        ("success".into(), json!(false)),
                        ("timed_out".into(), json!(false)),
                        ("output_complete".into(), json!(true)),
                    ]),
                };
                events.push(Ok(HarnessEvent::Notice { session_id: self.id.clone(), timestamp: chrono::Utc::now(), message: json!({
                    "type": "athena.tool_execution_evidence.v1", "assistant_turn_id": turn_id,
                    "call_id": call_id, "tool_name": name, "args": args, "cwd": self.cwd,
                    "metadata": actual.metadata, "is_error": actual.is_error, "execution_status": "completed",
                }).to_string() }));
            }
            events.push(Ok(HarnessEvent::ToolCompleted {
                session_id: self.id.clone(),
                call_id,
                tool_name: (*name).into(),
                is_error: failed,
                duration_ms: 0,
                timestamp: chrono::Utc::now(),
            }));
            if *name == "fixture_tool_discovery" {
                exposed.push(
                    catalog(ToolExposure::Full)
                        .into_iter()
                        .find(|tool| tool["name"] == "fixture_deferred_receipt")
                        .unwrap(),
                );
            }
        }
        self.capture_request(&prompt, calls.len(), &exposed);
        events.push(Ok(self
            .turn(vec![ContentBlock::Text {
                text: reply,
                cache_control: None,
            }])
            .1));
        if self.usage {
            events.push(Ok(HarnessEvent::StreamDelta {
                session_id: self.id.clone(),
                timestamp: chrono::Utc::now(),
                delta: StreamDelta::Usage {
                    input_tokens: 0,
                    output_tokens: 0,
                    cached_input_tokens: 0,
                    cost_usd: 0.0,
                },
            }));
        }
        Ok(futures::stream::iter(events).boxed())
    }

    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }
    async fn fork_session(&self, _id: &str) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }
    async fn resolve_approval(
        &self,
        _id: &str,
        _decision: ApprovalDecision,
    ) -> Result<(), AthenaError> {
        Ok(())
    }
    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> {
        Err(AthenaError::Cancelled)
    }
}

fn arm(
    exposure: ToolExposure,
    observations: &Arc<Observations>,
    usage: bool,
    capture_enabled: bool,
    change_target: bool,
) -> ExperimentArm {
    let capture = Arc::new(RequestCapture::default());
    ExperimentArm {
        kernel: Arc::new(WiringKernel {
            exposure,
            observations: observations.clone(),
            capture: capture.clone(),
            usage,
            change_target,
        }),
        request_capture: capture_enabled.then_some(capture),
    }
}

#[tokio::test]
async fn paired_exposure_offline_wiring_reports_matched_inputs_and_measured_evidence() {
    let observations = Arc::new(Observations::default());
    let fixture = tool_exposure_fixture(ModelTarget::gpt_6_1_sol_default());
    let report = run_paired_tool_experiment(
        arm(ToolExposure::Minimal, &observations, false, true, false),
        arm(ToolExposure::Full, &observations, false, true, false),
        &fixture,
        PairedExperimentOptions {
            trials: 1,
            max_steps: 8,
            evidence: ExperimentEvidence::OfflineWiring,
        },
    )
    .await
    .unwrap();
    assert_eq!(report.pairs.len(), 5);
    for pair in &report.pairs {
        assert_eq!(pair.minimal.seed_digest, pair.full.seed_digest);
        assert_eq!(pair.minimal.settings_digest, pair.full.settings_digest);
        assert_eq!(
            pair.minimal.negative_control,
            pair.minimal.task_id == "failed-verification"
        );
        assert_eq!(pair.minimal.task_success, !pair.minimal.negative_control);
        assert_eq!(pair.full.task_success, !pair.full.negative_control);
        assert!(pair.minimal.observed_usage.is_none());
        assert!(pair.full.observed_usage.is_none());
        let minimal = pair.minimal.requests.as_ref().unwrap();
        let full = pair.full.requests.as_ref().unwrap();
        assert!(minimal.iter().chain(full).all(|request| request.boundary
            == RequestBoundary::OfflineMockJson
            && request.bytes > 0
            && request.sha256.len() == 64));
        assert!(minimal[0].bytes < full[0].bytes);
        if pair.minimal.negative_control {
            assert!(pair
                .minimal
                .failure_reason
                .as_ref()
                .unwrap()
                .contains("exited 7"));
            assert_eq!(pair.minimal.tool_errors, 1);
        }
    }
    let deferred = &report.pairs[4];
    assert_eq!(
        deferred.minimal.tool_choices,
        [
            "fixture_tool_discovery",
            "fixture_deferred_receipt",
            "write_file"
        ]
    );
    assert_eq!(
        deferred.full.tool_choices,
        ["fixture_deferred_receipt", "write_file"]
    );
    assert_eq!(deferred.additional_turns_minimal_minus_full, Some(1));
    let configs = observations.configs.lock().unwrap();
    assert_eq!(configs.len(), 10);
    assert!(configs
        .iter()
        .all(|(_, snapshot)| snapshot == &configs[0].1));
    assert_eq!(configs[0].1["max_steps"], 8);
    assert_eq!(configs[0].1["approval"], "auto_allow");
    assert_eq!(configs[0].1["sandbox"], "restricted");
    let bodies = observations.bodies.lock().unwrap();
    let recorded_bytes: usize = report
        .pairs
        .iter()
        .flat_map(|pair| [&pair.minimal, &pair.full])
        .flat_map(|row| row.requests.as_ref().unwrap())
        .map(|request| request.bytes)
        .sum();
    assert_eq!(
        recorded_bytes,
        bodies.values().flatten().map(Vec::len).sum::<usize>()
    );
    let rendered = render_paired_tool_report(&report);
    assert!(rendered.contains("OfflineWiring"));
    assert!(rendered.contains("negative control: expected failure"));
    assert!(rendered.contains("unavailable"));
    assert!(rendered.contains("OfflineMockJson"));
    println!("{rendered}");
    println!("PAIRED_JSON={}", serde_json::to_string(&report).unwrap());
}

#[tokio::test]
async fn paired_exposure_preserves_measured_zero_and_unavailable_capture_and_counterbalances() {
    let observations = Arc::new(Observations::default());
    let fixture = tool_exposure_fixture(ModelTarget::gpt_6_1_sol_default());
    let report = run_paired_tool_experiment(
        arm(ToolExposure::Minimal, &observations, true, false, false),
        arm(ToolExposure::Full, &observations, true, false, false),
        &fixture[1..2],
        PairedExperimentOptions {
            trials: 2,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        *observations.order.lock().unwrap(),
        [
            ToolExposure::Minimal,
            ToolExposure::Full,
            ToolExposure::Full,
            ToolExposure::Minimal
        ]
    );
    for row in report
        .pairs
        .iter()
        .flat_map(|pair| [&pair.minimal, &pair.full])
    {
        assert!(row.task_success);
        assert!(row.requests.is_none());
        assert_eq!(row.observed_usage.as_ref().unwrap().input_tokens, 0);
    }
    assert!(serde_json::to_string(&report)
        .unwrap()
        .contains("\"requests\":null"));
}

#[tokio::test]
async fn paired_exposure_rejects_model_drift_and_live_labels_for_mock_bytes() {
    let observations = Arc::new(Observations::default());
    let fixture = tool_exposure_fixture(ModelTarget::gpt_6_1_sol_default());
    let error = run_paired_tool_experiment(
        arm(ToolExposure::Minimal, &observations, false, true, true),
        arm(ToolExposure::Full, &observations, false, true, false),
        &fixture[1..2],
        Default::default(),
    )
    .await
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("changed the shared model target"));
    let error = run_paired_tool_experiment(
        arm(ToolExposure::Minimal, &observations, false, true, false),
        arm(ToolExposure::Full, &observations, false, true, false),
        &fixture[1..2],
        PairedExperimentOptions {
            evidence: ExperimentEvidence::LiveModelTrial,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("offline mock request evidence"));
}
