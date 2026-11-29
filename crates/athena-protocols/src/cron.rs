//! Persistent five-field cron scheduling for unattended Athena sessions.
//! Job metadata and notifications stay outside conversation history.

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, AthenaError, HarnessEvent, HarnessKernel, StreamDelta, TaskPhase,
};
use crate::paths::resolve_model_target;
use chrono::{DateTime, Datelike, Duration as ChronoDuration, Timelike, Utc};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Mutex, watch};
use uuid::Uuid;

const MAX_RESPONSE: usize = 1024 * 1024;
const SEARCH_MINUTES: i64 = 60 * 24 * 366 * 8;
/// Wall-clock budget for one unattended job execution.
const JOB_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronExpression {
    minute: BTreeSet<u32>,
    hour: BTreeSet<u32>,
    dom: BTreeSet<u32>,
    month: BTreeSet<u32>,
    dow: BTreeSet<u32>,
    dom_star: bool,
    dow_star: bool,
}

impl CronExpression {
    pub fn parse(expression: &str) -> Result<Self, AthenaError> {
        let fields: Vec<_> = expression.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(config("cron schedule must contain five fields"));
        }
        let (minute, _) = parse_field(fields[0], 0, 59, false, "minute")?;
        let (hour, _) = parse_field(fields[1], 0, 23, false, "hour")?;
        let (dom, dom_star) = parse_field(fields[2], 1, 31, false, "day of month")?;
        let (month, _) = parse_field(fields[3], 1, 12, false, "month")?;
        let (dow, dow_star) = parse_field(fields[4], 0, 7, true, "day of week")?;
        Ok(Self {
            minute,
            hour,
            dom,
            month,
            dow,
            dom_star,
            dow_star,
        })
    }

    /// Returns the first matching UTC minute strictly after the given instant.
    pub fn next_fire_after(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let mut next = after
            .with_second(0)?
            .with_nanosecond(0)?
            .checked_add_signed(ChronoDuration::minutes(1))?;
        for _ in 0..SEARCH_MINUTES {
            if self.matches(next) {
                return Some(next);
            }
            next = next.checked_add_signed(ChronoDuration::minutes(1))?;
        }
        None
    }

    fn matches(&self, value: DateTime<Utc>) -> bool {
        if !self.minute.contains(&value.minute())
            || !self.hour.contains(&value.hour())
            || !self.month.contains(&value.month())
        {
            return false;
        }
        let dom = self.dom.contains(&value.day());
        let dow = self.dow.contains(&value.weekday().num_days_from_sunday());
        match (self.dom_star, self.dow_star) {
            (true, true) => true,
            (true, false) => dow,
            (false, true) => dom,
            (false, false) => dom || dow,
        }
    }
}

/// Compatibility alias for callers that use the scheduler terminology.
pub type CronSchedule = CronExpression;

/// Parse a five-field UTC cron schedule.
pub fn parse_cron(expression: &str) -> Result<CronExpression, AthenaError> {
    CronExpression::parse(expression)
}

fn parse_field(
    field: &str,
    min: u32,
    max: u32,
    sunday: bool,
    label: &str,
) -> Result<(BTreeSet<u32>, bool), AthenaError> {
    let star = field == "*";
    let mut values = BTreeSet::new();
    for item in field.split(',') {
        if item.is_empty() {
            return Err(config(format!("empty item in cron {label}")));
        }
        let (base, step) = match item.split_once('/') {
            Some((base, step)) if !base.is_empty() && !step.is_empty() && !step.contains('/') => {
                let step = step
                    .parse::<u32>()
                    .map_err(|_| config(format!("invalid step in cron {label}")))?;
                if step == 0 {
                    return Err(config(format!("cron {label} step must be positive")));
                }
                (base, step)
            }
            Some(_) => return Err(config(format!("invalid step in cron {label}"))),
            None => (item, 1),
        };
        let (start, end) = if base == "*" {
            (min, max)
        } else if let Some((a, b)) = base.split_once('-') {
            if a.is_empty() || b.is_empty() || b.contains('-') {
                return Err(config(format!("invalid range in cron {label}")));
            }
            let a = number(a, min, max, sunday, label)?;
            let b = number(b, min, max, sunday, label)?;
            if a > b {
                return Err(config(format!("descending range in cron {label}")));
            }
            (a, b)
        } else {
            let n = number(base, min, max, sunday, label)?;
            if step != 1 {
                return Err(config(format!(
                    "cron {label} step requires wildcard or range"
                )));
            }
            (n, n)
        };
        let mut n = start;
        loop {
            values.insert(if sunday && n == 7 { 0 } else { n });
            match n.checked_add(step) {
                Some(next) if next <= end => n = next,
                _ => break,
            }
        }
    }
    if values.is_empty() {
        return Err(config(format!("cron {label} selects no values")));
    }
    Ok((values, star))
}

fn number(value: &str, min: u32, max: u32, sunday: bool, label: &str) -> Result<u32, AthenaError> {
    let n = value
        .parse::<u32>()
        .map_err(|_| config(format!("invalid number in cron {label}")))?;
    if n < min || n > max {
        return Err(config(format!(
            "cron {label} value {n} outside {min}..={max}"
        )));
    }
    Ok(if sunday && n == 7 { 0 } else { n })
}
fn config(message: impl Into<String>) -> AthenaError {
    AthenaError::Config(message.into())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CronJob {
    pub id: String,
    pub name: String,
    pub cron: String,
    pub prompt: String,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_channel: Option<String>,
    #[serde(default)]
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<DateTime<Utc>>,
}
fn enabled() -> bool {
    true
}

impl CronJob {
    pub fn new(
        name: impl Into<String>,
        cron: impl Into<String>,
        prompt: impl Into<String>,
        cwd: impl Into<String>,
    ) -> Result<Self, AthenaError> {
        let (name, cron, prompt) = (name.into(), cron.into(), prompt.into());
        CronExpression::parse(&cron)?;
        if name.trim().is_empty() || prompt.trim().is_empty() {
            return Err(config("job name and prompt must be nonempty"));
        }
        Ok(Self {
            id: Uuid::new_v4().to_string(),
            name,
            cron,
            prompt,
            cwd: cwd.into(),
            model: None,
            enabled: true,
            notify_channel: None,
            created_at: Utc::now(),
            last_run_at: None,
        })
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct JobFile {
    #[serde(default)]
    version: u32,
    #[serde(default)]
    jobs: Vec<CronJob>,
}

/// JSON job store; clones serialize in-process updates through a shared mutex.
#[derive(Clone)]
pub struct CronStore {
    path: PathBuf,
    gate: Arc<Mutex<()>>,
}

/// Compatibility alias for callers that name the persistence layer a job store.
pub type CronJobStore = CronStore;
impl CronStore {
    pub fn open(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            gate: Arc::new(Mutex::new(())),
        }
    }
    pub fn at_workspace(root: &Path) -> Self {
        Self::open(default_store_path(root))
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub async fn list(&self) -> Result<Vec<CronJob>, AthenaError> {
        let _guard = self.gate.lock().await;
        self.read().await
    }
    pub async fn add(&self, job: CronJob) -> Result<(), AthenaError> {
        CronExpression::parse(&job.cron)?;
        let _guard = self.gate.lock().await;
        let mut jobs = self.read().await?;
        if jobs.iter().any(|old| old.id == job.id) {
            return Err(config("duplicate cron job id"));
        }
        jobs.push(job);
        self.write(&jobs).await
    }
    pub async fn remove(&self, id: &str) -> Result<bool, AthenaError> {
        let _guard = self.gate.lock().await;
        let mut jobs = self.read().await?;
        let old = jobs.len();
        jobs.retain(|job| job.id != id);
        if old == jobs.len() {
            return Ok(false);
        }
        self.write(&jobs).await?;
        Ok(true)
    }
    async fn read(&self) -> Result<Vec<CronJob>, AthenaError> {
        match tokio::fs::read(&self.path).await {
            Ok(bytes) => Ok(serde_json::from_slice::<JobFile>(&bytes)?.jobs),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(error.into()),
        }
    }
    async fn write(&self, jobs: &[CronJob]) -> Result<(), AthenaError> {
        if let Some(parent) = self.path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let bytes = serde_json::to_vec_pretty(&JobFile {
            version: 1,
            jobs: jobs.to_vec(),
        })?;
        let temp = self.path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        tokio::fs::write(&temp, bytes).await?;
        if let Err(error) = tokio::fs::rename(&temp, &self.path).await {
            if self.path.exists() {
                tokio::fs::remove_file(&self.path).await?;
                tokio::fs::rename(&temp, &self.path).await?;
            } else {
                let _ = tokio::fs::remove_file(&temp).await;
                return Err(error.into());
            }
        }
        Ok(())
    }
}

pub fn default_store_path(root: &Path) -> PathBuf {
    root.join(".agents").join("cron_jobs.json")
}

#[async_trait]
pub trait CronNotifier: Send + Sync {
    /// Sends a status outside the session transcript and prompt history.
    async fn notify(&self, channel: &str, message: &str) -> Result<(), AthenaError>;
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CronJobRun {
    pub job_id: String,
    pub session_id: Option<String>,
    pub succeeded: bool,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notification_error: Option<String>,
}

pub async fn run_due_jobs_once(
    store: &CronStore,
    kernel: Arc<dyn HarnessKernel>,
    notifier: Option<Arc<dyn CronNotifier>>,
    now: DateTime<Utc>,
) -> Result<Vec<CronJobRun>, AthenaError> {
    // Mark due jobs under the gate, persist their last_run_at immediately (so a
    // concurrent scheduler cannot double-run them), then release the gate while
    // the model sessions actually execute.
    let mut results = Vec::new();
    let due: Vec<CronJob> = {
        let _guard = store.gate.lock().await;
        let mut jobs = store.read().await?;
        let mut due = Vec::new();
        let mut changed = false;
        for job in jobs.iter_mut().filter(|job| job.enabled) {
            let cron = match CronExpression::parse(&job.cron) {
                Ok(cron) => cron,
                Err(error) => {
                    results.push(CronJobRun {
                        job_id: job.id.clone(),
                        session_id: None,
                        succeeded: false,
                        summary: error.to_string(),
                        notification_error: None,
                    });
                    continue;
                }
            };
            if !cron
                .next_fire_after(job.last_run_at.unwrap_or(job.created_at))
                .is_some_and(|fire| fire <= now)
            {
                continue;
            }
            job.last_run_at = Some(now);
            changed = true;
            due.push(job.clone());
        }
        if changed {
            store.write(&jobs).await?;
        }
        due
    };
    for job in due {
        let mut execution = match tokio::time::timeout(JOB_TIMEOUT, execute(&job, kernel.clone())).await {
            Ok(Ok((id, summary))) => CronJobRun {
                job_id: job.id.clone(),
                session_id: Some(id),
                succeeded: true,
                summary,
                notification_error: None,
            },
            Ok(Err(error)) => CronJobRun {
                job_id: job.id.clone(),
                session_id: None,
                succeeded: false,
                summary: error.to_string(),
                notification_error: None,
            },
            Err(_) => CronJobRun {
                job_id: job.id.clone(),
                session_id: None,
                succeeded: false,
                summary: format!("scheduled job timed out after {} seconds", JOB_TIMEOUT.as_secs()),
                notification_error: None,
            },
        };
        if let (Some(channel), Some(notifier)) = (&job.notify_channel, &notifier) {
            let status = if execution.succeeded {
                "completed"
            } else {
                "failed"
            };
            let message = format!(
                "Athena scheduled job '{}' {}: {}",
                job.name,
                status,
                truncate(&execution.summary, 1000)
            );
            if let Err(error) = notifier.notify(channel, &message).await {
                execution.notification_error = Some(error.to_string());
            }
        }
        results.push(execution);
    }
    Ok(results)
}

async fn execute(
    job: &CronJob,
    kernel: Arc<dyn HarnessKernel>,
) -> Result<(String, String), AthenaError> {
    let target = resolve_model_target(job.model.as_deref());
    let session = kernel
        .create_session(PathBuf::from(&job.cwd), target)
        .await?;
    let session_id = session.session_id().to_owned();
    let mut stream = session
        .submit_prompt(job.prompt.clone(), TaskPhase::Implement)
        .await?;
    let mut output = String::new();
    while let Some(event) = stream.next().await {
        match event? {
            HarnessEvent::StreamDelta {
                delta: StreamDelta::TextDelta { delta },
                ..
            } => {
                if output.len().saturating_add(delta.len()) > MAX_RESPONSE {
                    return Err(AthenaError::Protocol(
                        "scheduled response exceeds 1 MiB".into(),
                    ));
                }
                output.push_str(&delta);
            }
            HarnessEvent::ApprovalQueued { request, .. } => {
                // Unattended cron jobs cannot prompt a human; auto-deny so the turn never deadlocks.
                let _ = session
                    .resolve_approval(
                        &request.id,
                        ApprovalDecision::Deny {
                            feedback: Some("unattended cron job denied tool approval".into()),
                        },
                    )
                    .await;
            }
            _ => {}
        }
    }
    if output.trim().is_empty() {
        output = "Completed without text output".into();
    }
    Ok((session_id, output))
}
fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.into();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

/// Runs a periodic background scheduler until the watch channel is set to true.
pub async fn run_scheduler(
    store: CronStore,
    kernel: Arc<dyn HarnessKernel>,
    notifier: Option<Arc<dyn CronNotifier>>,
    tick: Duration,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), AthenaError> {
    if tick.is_zero() {
        return Err(config("scheduler tick must be positive"));
    }
    if *shutdown.borrow() {
        return Ok(());
    }
    let mut interval = tokio::time::interval(tick);
    loop {
        tokio::select! {
            changed = shutdown.changed() => { if changed.is_err() || *shutdown.borrow() { return Ok(()); } }
            _ = interval.tick() => if let Err(error) = run_due_jobs_once(&store, kernel.clone(), notifier.clone(), Utc::now()).await { tracing::error!(%error, "cron tick failed"); }
        }
    }
}
