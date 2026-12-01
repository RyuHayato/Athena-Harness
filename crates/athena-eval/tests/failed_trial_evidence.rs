use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, AthenaError, EvalAssertion, EvalTaskSpec, EventStream, HarnessEvent,
    HarnessKernel, HarnessSession, ModelTarget, SessionSummary, StreamDelta, TaskPhase,
};
use athena_eval::{execute_suite_with_artifacts, EvalArtifactConfig, EvalRunOptions};
use chrono::Utc;
use futures::StreamExt;

#[derive(Clone, Copy)]
enum Ending {
    Error,
    Cancel,
    Stall,
    Clean,
}

struct EvidenceKernel {
    ending: Ending,
    usage: Option<u64>,
}
struct EvidenceSession {
    cwd: PathBuf,
    ending: Ending,
    usage: Option<u64>,
}

#[async_trait]
impl HarnessKernel for EvidenceKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        _: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(Arc::new(EvidenceSession {
            cwd,
            ending: self.ending,
            usage: self.usage,
        }))
    }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Err(AthenaError::Cancelled)
    }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> {
        Ok(vec![])
    }
}

#[async_trait]
impl HarnessSession for EvidenceSession {
    fn session_id(&self) -> &str {
        "evidence"
    }
    fn current_target(&self) -> ModelTarget {
        ModelTarget::gpt_6_1_sol_default()
    }
    async fn submit_prompt(&self, _: String, _: TaskPhase) -> Result<EventStream, AthenaError> {
        std::fs::write(self.cwd.join("edit.txt"), "changed before interruption").unwrap();
        let mut events = vec![
            Ok(HarnessEvent::ToolStarted {
                session_id: "evidence".into(),
                call_id: "check-1".into(),
                tool_name: "shell".into(),
                timestamp: Utc::now(),
            }),
            Ok(HarnessEvent::ToolCompleted {
                session_id: "evidence".into(),
                call_id: "check-1".into(),
                tool_name: "shell".into(),
                is_error: true,
                duration_ms: 3,
                timestamp: Utc::now(),
            }),
            Ok(HarnessEvent::StreamDelta {
                session_id: "evidence".into(),
                delta: StreamDelta::TextDelta {
                    delta: "partial finding survives".into(),
                },
                timestamp: Utc::now(),
            }),
        ];
        if let Some(tokens) = self.usage {
            events.push(Ok(HarnessEvent::StreamDelta {
                session_id: "evidence".into(),
                delta: StreamDelta::Usage {
                    input_tokens: tokens,
                    output_tokens: tokens / 2,
                    cached_input_tokens: 0,
                    cost_usd: 0.0,
                },
                timestamp: Utc::now(),
            }));
        }
        let first = futures::stream::iter(events);
        Ok(match self.ending {
            Ending::Error => first
                .chain(futures::stream::once(async {
                    Err(AthenaError::Tool {
                        tool: "provider".into(),
                        message: "stream broke after evidence".into(),
                    })
                }))
                .boxed(),
            Ending::Cancel => first
                .chain(futures::stream::once(async { Err(AthenaError::Cancelled) }))
                .boxed(),
            Ending::Stall => first.chain(futures::stream::pending()).boxed(),
            Ending::Clean => first.boxed(),
        })
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> {
        Err(AthenaError::Cancelled)
    }
    async fn resolve_approval(&self, _: &str, _: ApprovalDecision) -> Result<(), AthenaError> {
        Ok(())
    }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> {
        Ok(())
    }
}

async fn artifacts(
    ending: Ending,
    usage: Option<u64>,
) -> (serde_json::Value, String, serde_json::Value) {
    let dir = tempfile::tempdir().unwrap();
    let task = EvalTaskSpec {
        id: "interrupted".into(),
        prompt: "inspect".into(),
        seed_files: BTreeMap::from([("edit.txt".into(), "before".into())]),
        target: None,
        assertions: vec![EvalAssertion::ResponseContains {
            needle: "partial finding".into(),
        }],
        timeout_secs: 1,
    };
    let report = execute_suite_with_artifacts(
        Arc::new(EvidenceKernel { ending, usage }),
        vec![task],
        EvalRunOptions::default(),
        &EvalArtifactConfig::new(dir.path()),
    )
    .await
    .unwrap();
    let trial = dir.path().join("interrupted/trial-0");
    let summary: serde_json::Value =
        serde_json::from_slice(&std::fs::read(trial.join("summary.json")).unwrap()).unwrap();
    assert_eq!(
        report.cases[0].successes,
        usize::from(matches!(ending, Ending::Clean))
    );
    assert_eq!(summary["tool_calls"], 1);
    assert_eq!(summary["tool_errors"], 1);
    let transcript = std::fs::read_to_string(trial.join("transcript.txt")).unwrap();
    let events =
        serde_json::from_slice(&std::fs::read(trial.join("events.json")).unwrap()).unwrap();
    if summary["git_patch_available"] == true {
        assert!(std::fs::read_to_string(trial.join("workspace.patch"))
            .unwrap()
            .contains("changed before interruption"));
    }
    (summary, transcript, events)
}

#[tokio::test]
async fn stream_errors_cancellation_and_timeout_preserve_observed_evidence() {
    for (ending, reason) in [
        (Ending::Error, "stream broke after evidence"),
        (Ending::Cancel, "cancel"),
        (Ending::Stall, "trial timed out after 1s"),
    ] {
        let (summary, transcript, events) = artifacts(ending, Some(20)).await;
        assert_eq!(summary["passed"], false);
        assert!(summary["failure_reason"]
            .as_str()
            .unwrap()
            .to_lowercase()
            .contains(reason));
        assert_eq!(summary["input_tokens"], 20);
        assert_eq!(summary["output_tokens"], 10);
        assert_eq!(summary["usage_available"], true);
        assert_eq!(summary["usage"]["input_tokens"], 20);
        assert_eq!(transcript, "partial finding survives");
        let events = events.as_array().unwrap();
        assert_eq!(events.len(), 4);
        assert_eq!(events[0]["call_id"], "check-1");
        assert_eq!(events[1]["is_error"], true);
    }
}

#[tokio::test]
async fn artifacts_distinguish_missing_usage_from_a_measured_zero() {
    let (missing, _, _) = artifacts(Ending::Error, None).await;
    assert_eq!(missing["usage_available"], false);
    assert!(missing["usage"].is_null());
    let (zero, _, _) = artifacts(Ending::Clean, Some(0)).await;
    assert_eq!(zero["usage_available"], true);
    assert_eq!(zero["usage"]["input_tokens"], 0);
}
