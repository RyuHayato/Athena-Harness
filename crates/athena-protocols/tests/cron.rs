use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use athena_contract::*;
use athena_protocols::cron::*;
use chrono::{Datelike, TimeZone, Timelike, Utc};
use futures::stream;
use serde_json::Value;
use tempfile::TempDir;

#[test]
fn parses_steps_ranges_lists_and_weekday_aliases() {
    let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 7, 30).unwrap();
    assert_eq!(
        CronExpression::parse("*/15 * * * *")
            .unwrap()
            .next_fire_after(base)
            .unwrap()
            .minute(),
        15
    );
    let range = CronExpression::parse("10-20/5 2 * * *").unwrap();
    assert_eq!(
        range
            .next_fire_after(Utc.with_ymd_and_hms(2026, 1, 1, 2, 10, 0).unwrap())
            .unwrap()
            .minute(),
        15
    );
    let list = CronExpression::parse("0 0 1,15 * *").unwrap();
    let next = list
        .next_fire_after(Utc.with_ymd_and_hms(2026, 1, 1, 0, 1, 0).unwrap())
        .unwrap();
    assert_eq!((next.month(), next.day()), (1, 15));
    let sunday = CronExpression::parse("0 0 * * 7").unwrap();
    let next = sunday
        .next_fire_after(Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0).unwrap())
        .unwrap();
    assert_eq!(next.weekday().num_days_from_sunday(), 0);
}

#[test]
fn invalid_cron_expressions_are_rejected() {
    for expression in [
        "* * * *",
        "*/0 * * * *",
        "0 0 32 * *",
        "0 0 * * 8",
        "0 0 10-1 * *",
        "0 0 */x * *",
        "0 0 1,,2 * *",
    ] {
        assert!(
            CronExpression::parse(expression).is_err(),
            "accepted {expression}"
        );
    }
}

#[derive(Clone)]
struct TestSession {
    id: String,
    prompts: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl HarnessSession for TestSession {
    fn session_id(&self) -> &str {
        &self.id
    }
    fn current_target(&self) -> ModelTarget {
        ModelTarget::gpt_6_1_sol_default()
    }
    async fn submit_prompt(
        &self,
        prompt: String,
        _: TaskPhase,
    ) -> Result<EventStream, AthenaError> {
        self.prompts.lock().unwrap().push(prompt);
        let event = HarnessEvent::StreamDelta {
            session_id: self.id.clone(),
            delta: StreamDelta::TextDelta {
                delta: "cron result".into(),
            },
            timestamp: Utc::now(),
        };
        Ok(Box::pin(stream::iter(vec![Ok(event)])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> {
        Ok(String::new())
    }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> {
        Ok(String::new())
    }
    async fn resolve_approval(&self, _: &str, _: ApprovalDecision) -> Result<(), AthenaError> {
        Ok(())
    }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> {
        Ok(())
    }
}

struct TestKernel {
    session: Arc<TestSession>,
    created: Arc<Mutex<Vec<(PathBuf, String)>>>,
}

#[async_trait]
impl HarnessKernel for TestKernel {
    async fn create_session(
        &self,
        cwd: PathBuf,
        target: ModelTarget,
    ) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        self.created.lock().unwrap().push((cwd, target.model_id));
        Ok(self.session.clone())
    }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        Ok(self.session.clone())
    }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> {
        Ok(Vec::new())
    }
}

struct TestNotifier {
    calls: Arc<Mutex<Vec<(String, String)>>>,
}

#[async_trait]
impl CronNotifier for TestNotifier {
    async fn notify(&self, channel: &str, message: &str) -> Result<(), AthenaError> {
        self.calls
            .lock()
            .unwrap()
            .push((channel.into(), message.into()));
        Ok(())
    }
}

#[tokio::test]
async fn persistent_store_runs_due_job_and_notifies_without_prompt_mutation() {
    let temp = TempDir::new().unwrap();
    let store = CronStore::at_workspace(temp.path());
    let mut job = CronJob::new(
        "nightly",
        "* * * * *",
        "run checks",
        temp.path().display().to_string(),
    )
    .unwrap();
    job.created_at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    job.notify_channel = Some("telegram:test".into());
    store.add(job.clone()).await.unwrap();
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let session = Arc::new(TestSession {
        id: "cron-session".into(),
        prompts: prompts.clone(),
    });
    let created = Arc::new(Mutex::new(Vec::new()));
    let kernel = Arc::new(TestKernel { session, created });
    let calls = Arc::new(Mutex::new(Vec::new()));
    let notifier = Arc::new(TestNotifier {
        calls: calls.clone(),
    });
    let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 1, 0).unwrap();
    let runs = run_due_jobs_once(&store, kernel, Some(notifier), now)
        .await
        .unwrap();
    assert_eq!(runs.len(), 1);
    assert!(runs[0].succeeded);
    assert_eq!(*prompts.lock().unwrap(), vec!["run checks"]);
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert!(calls.lock().unwrap()[0].1.contains("cron result"));
    assert!(store.list().await.unwrap()[0].last_run_at.is_some());
    // The same invocation time is idempotent because last_run_at was persisted.
    assert!(
        run_due_jobs_once(
            &store,
            Arc::new(TestKernel {
                session: Arc::new(TestSession {
                    id: "unused".into(),
                    prompts: Arc::new(Mutex::new(Vec::new()))
                }),
                created: Arc::new(Mutex::new(Vec::new()))
            }),
            None,
            now
        )
        .await
        .unwrap()
        .is_empty()
    );
}

#[tokio::test]
async fn store_remove_and_scheduler_shutdown_work() {
    let temp = TempDir::new().unwrap();
    let store = CronStore::open(temp.path().join("jobs.json"));
    let job = CronJob::new(
        "one",
        "0 * * * *",
        "prompt",
        temp.path().display().to_string(),
    )
    .unwrap();
    let id = job.id.clone();
    store.add(job).await.unwrap();
    assert_eq!(store.list().await.unwrap().len(), 1);
    assert!(store.remove(&id).await.unwrap());
    assert!(!store.remove(&id).await.unwrap());
    let (_tx, rx) = tokio::sync::watch::channel(true);
    let kernel = Arc::new(TestKernel {
        session: Arc::new(TestSession {
            id: "unused".into(),
            prompts: Arc::new(Mutex::new(Vec::new())),
        }),
        created: Arc::new(Mutex::new(Vec::new())),
    });
    run_scheduler(store, kernel, None, Duration::from_millis(1), rx)
        .await
        .unwrap();
}

#[test]
fn job_json_shape_is_stable() {
    let job = CronJob::new("x", "0 12 * * 1", "hello", "C:\\work").unwrap();
    let value: Value = serde_json::to_value(job).unwrap();
    assert_eq!(value["name"], "x");
    assert_eq!(value["cron"], "0 12 * * 1");
    assert_eq!(value["enabled"], true);
}
