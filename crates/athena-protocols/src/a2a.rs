//! Agent2Agent (A2A) protocol: capability discovery and JSON-RPC 2.0 task delegation.
//!
//! External agents discover Athena through `GET /.well-known/agent.json` and delegate
//! work over `POST /a2a` (`tasks/send`, `tasks/get`, `tasks/cancel`). Delegated tasks
//! are backed by [`HarnessKernel`] sessions, so a remote A2A agent observes the same
//! streaming lifecycle a local prompt would.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use athena_contract::{AthenaError, ApprovalDecision, HarnessEvent, HarnessKernel, StreamDelta, TaskPhase};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

use crate::paths::resolve_model_target;

const TASK_TIMEOUT: Duration = Duration::from_secs(300);
const CANCEL_SETTLE: Duration = Duration::from_secs(5);
const CANCEL_POLL: Duration = Duration::from_millis(20);
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
/// Upper bound on retained tasks; the oldest terminal records are evicted first.
const MAX_TASKS: usize = 1024;

pub const A2A_TASK_NOT_FOUND: i64 = -32001;
pub const A2A_TASK_NOT_CANCELABLE: i64 = -32002;
pub const A2A_TASK_NOT_RESUMABLE: i64 = -32003;
pub const INVALID_PARAMS: i64 = -32602;
pub const INTERNAL_ERROR: i64 = -32603;

/// A valid `AgentCard` advertising Athena's A2A surface at `base_url`.
pub fn default_agent_card(base_url: &str) -> AgentCard {
    AgentCard {
        name: "Athena Harness".into(),
        description: "10-crate Rust AI agent harness for code engineering, parallel \
            worktree swarms, multi-model routing, and benchmark evaluation."
            .into(),
        url: format!("{}/a2a", base_url.trim_end_matches('/')),
        version: env!("CARGO_PKG_VERSION").into(),
        capabilities: AgentCapabilities { streaming: true, push_notifications: true },
        default_input_modes: vec!["text".into()],
        default_output_modes: vec!["text".into()],
        skills: vec![
            AgentSkill {
                id: "code-engineering".into(),
                name: "Code Engineering".into(),
                description: "Delegate implementation, refactoring, and debugging tasks to \
                    Athena sessions with streaming progress, tool use, and approvals."
                    .into(),
                tags: vec!["coding".into(), "refactoring".into(), "debugging".into()],
                examples: vec!["Implement the parser module in crates/athena-tools".into()],
            },
            AgentSkill {
                id: "parallel-worktree-swarm".into(),
                name: "Parallel Worktree Swarm".into(),
                description: "Fan out independent subagent tasks into isolated Git worktrees \
                    with bounded concurrency and per-worker results.".into(),
                tags: vec!["parallelism".into(), "worktrees".into(), "swarm".into()],
                examples: vec!["Run three workers: implement, test, document".into()],
            },
            AgentSkill {
                id: "multi-model-routing".into(),
                name: "Multi-Model Routing".into(),
                description: "Route sessions across OpenAI Responses, Anthropic Messages, \
                    OpenAI-compatible endpoints, and sanctioned CLI bridges.".into(),
                tags: vec!["routing".into(), "openai".into(), "anthropic".into()],
                examples: vec!["Switch this session to an Anthropic profile".into()],
            },
            AgentSkill {
                id: "benchmark-eval".into(),
                name: "Benchmark Eval".into(),
                description: "Run pass@k / pass^k benchmark suites and report per-case and \
                    aggregate scores.".into(),
                tags: vec!["eval".into(), "pass-at-k".into(), "benchmarks".into()],
                examples: vec!["Evaluate the rust-fixtures suite with k=3".into()],
            },
        ],
    }
}

/// JSON-RPC `Parse error` envelope for `POST /a2a` bodies that are not valid JSON.
pub fn parse_error_response() -> Value {
    json!({"jsonrpc":"2.0","id":Value::Null,"error":{"code":-32700,"message":"Parse error"}})
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCard {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub url: String,
    pub version: String,
    pub capabilities: AgentCapabilities,
    #[serde(default)]
    pub default_input_modes: Vec<String>,
    #[serde(default)]
    pub default_output_modes: Vec<String>,
    pub skills: Vec<AgentSkill>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCapabilities {
    pub streaming: bool,
    pub push_notifications: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSkill {
    pub id: String,
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub examples: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum A2aTaskState {
    Submitted,
    Working,
    InputRequired,
    Completed,
    Canceled,
    Failed,
}

impl A2aTaskState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Canceled | Self::Failed)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct A2aMessage {
    #[serde(default = "default_role")]
    pub role: String,
    #[serde(default)]
    pub parts: Vec<A2aPart>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct A2aPart {
    #[serde(rename = "kind", alias = "type", default = "default_kind")]
    pub kind: String,
    #[serde(default)]
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aArtifact {
    pub name: String,
    pub parts: Vec<A2aPart>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct A2aTaskStatus {
    pub state: A2aTaskState,
    pub timestamp: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<A2aMessage>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct A2aTask {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub status: A2aTaskStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<A2aArtifact>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<A2aMessage>,
}

fn default_role() -> String { "user".into() }
fn default_kind() -> String { "text".into() }

impl A2aMessage {
    /// Concatenate every nonempty text part; non-text kinds are ignored.
    pub fn prompt_text(&self) -> String {
        self.parts
            .iter()
            .filter(|part| part.kind == "text")
            .map(|part| part.text.as_str())
            .filter(|text| !text.trim().is_empty())
            .collect::<Vec<_>>()
            .join("\n")
    }
}

fn agent_message(text: impl Into<String>) -> A2aMessage {
    A2aMessage { role: "agent".into(), parts: vec![A2aPart { kind: "text".into(), text: text.into() }] }
}

fn status(state: A2aTaskState, message: Option<A2aMessage>) -> A2aTaskStatus {
    A2aTaskStatus { state, timestamp: Utc::now(), message }
}

struct TaskRecord {
    task: Mutex<A2aTask>,
    interrupt: Notify,
    /// Set once the background driver has fully exited, so `tasks/cancel` never
    /// reports a settled state while the driver is still mutating the record.
    driver_done: AtomicBool,
}

impl TaskRecord {
    fn new(task: A2aTask) -> Arc<Self> {
        Arc::new(Self {
            task: Mutex::new(task),
            interrupt: Notify::new(),
            driver_done: AtomicBool::new(false),
        })
    }

    async fn snapshot(&self) -> A2aTask { self.task.lock().await.clone() }

    async fn fail(&self, message: String) {
        let mut task = self.task.lock().await;
        if !task.status.state.is_terminal() {
            task.status = status(A2aTaskState::Failed, Some(agent_message(message)));
        }
    }
}

#[derive(Clone)]
struct TaskEntry {
    record: Arc<TaskRecord>,
    created: Instant,
}

/// Coordinates A2A task delegation over shared [`HarnessKernel`] sessions.
#[derive(Clone)]
pub struct A2aHub {
    kernel: Arc<dyn HarnessKernel>,
    tasks: Arc<Mutex<HashMap<String, TaskEntry>>>,
}

impl A2aHub {
    pub fn new(kernel: Arc<dyn HarnessKernel>) -> Self {
        Self { kernel, tasks: Arc::new(Mutex::new(HashMap::new())) }
    }

    pub fn agent_card(&self, base_url: &str) -> AgentCard { default_agent_card(base_url) }

    /// Handle one JSON-RPC 2.0 envelope. Returns the HTTP status plus the response
    /// body; only envelopes that fail JSON-RPC validation yield a non-200 status.
    pub async fn handle_rpc(&self, body: &Value) -> (u16, Value) {
        let valid = body.is_object()
            && body.get("jsonrpc").and_then(Value::as_str) == Some("2.0")
            && body.get("method").is_some_and(Value::is_string);
        if !valid {
            return (400, json!({"jsonrpc":"2.0","id":Value::Null,"error":{"code":-32600,"message":"Invalid Request"}}));
        }
        let id = body.get("id").cloned().unwrap_or(Value::Null);
        let method = body["method"].as_str().unwrap_or_default().to_owned();
        let params = body.get("params").cloned().unwrap_or_else(|| json!({}));
        let outcome = match method.as_str() {
            "tasks/send" => self.send_task(params).await,
            "tasks/get" => self.get_task(params).await,
            "tasks/cancel" => self.cancel_task(params).await,
            other => Err((-32601, format!("method `{other}` is not supported; use tasks/send, tasks/get, or tasks/cancel"))),
        };
        match outcome {
            Ok(result) => (200, json!({"jsonrpc":"2.0","id":id,"result":result})),
            Err((code, message)) => (200, json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})),
        }
    }

    async fn task_record(&self, id: &str) -> Option<Arc<TaskRecord>> {
        self.tasks.lock().await.get(id).map(|entry| entry.record.clone())
    }

    async fn create_record(&self, id: String) -> Arc<TaskRecord> {
        let mut tasks = self.tasks.lock().await;
        evict_old_tasks(&mut tasks);
        let record = TaskRecord::new(A2aTask {
            id: id.clone(),
            session_id: None,
            status: status(A2aTaskState::Submitted, None),
            artifacts: Vec::new(),
            history: Vec::new(),
        });
        tasks.insert(id, TaskEntry { record: record.clone(), created: Instant::now() });
        record
    }

    async fn send_task(&self, params: Value) -> Result<Value, (i64, String)> {
        let message: A2aMessage = serde_json::from_value(params.get("message").cloned().unwrap_or(Value::Null))
            .map_err(|error| (INVALID_PARAMS, format!("invalid A2A message: {error}")))?;
        let prompt = message.prompt_text();
        if prompt.is_empty() {
            return Err((INVALID_PARAMS, "message must contain at least one nonempty text part".into()));
        }
        let explicit_id = params.get("id").and_then(Value::as_str).filter(|id| !id.trim().is_empty());
        let record = match explicit_id {
            Some(id) => match self.task_record(id).await {
                Some(record) => {
                    let done = record.driver_done.load(Ordering::SeqCst);
                    {
                        let mut task = record.task.lock().await;
                        if !done && !task.status.state.is_terminal() {
                            return Err((A2A_TASK_NOT_RESUMABLE, format!("task {id} is still in progress; cancel it or wait for a terminal state")));
                        }
                        task.status = status(A2aTaskState::Submitted, None);
                    }
                    record.driver_done.store(false, Ordering::SeqCst);
                    record
                }
                None => self.create_record(id.to_owned()).await,
            },
            None => {
                self.create_record(format!("task-{}", Uuid::new_v4().simple())).await
            }
        };
        record.task.lock().await.history.push(message);
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let model = params.get("model")
            .or_else(|| params.pointer("/metadata/model"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        self.spawn_driver(record.clone(), prompt, cwd, model);
        serde_json::to_value(record.snapshot().await).map_err(|error| (INTERNAL_ERROR, error.to_string()))
    }

    async fn get_task(&self, params: Value) -> Result<Value, (i64, String)> {
        let id = params.get("id").and_then(Value::as_str).filter(|id| !id.trim().is_empty())
            .ok_or((INVALID_PARAMS, "params.id must be a nonempty task id".to_string()))?;
        let record = self.task_record(id).await
            .ok_or((A2A_TASK_NOT_FOUND, format!("task {id} not found")))?;
        serde_json::to_value(record.snapshot().await).map_err(|error| (INTERNAL_ERROR, error.to_string()))
    }

    async fn cancel_task(&self, params: Value) -> Result<Value, (i64, String)> {
        let id = params.get("id").and_then(Value::as_str).filter(|id| !id.trim().is_empty())
            .ok_or((INVALID_PARAMS, "params.id must be a nonempty task id".to_string()))?;
        let record = self.task_record(id).await
            .ok_or((A2A_TASK_NOT_FOUND, format!("task {id} not found")))?;
        {
            let mut task = record.task.lock().await;
            if task.status.state.is_terminal() {
                return Err((A2A_TASK_NOT_CANCELABLE, format!("task {id} is already {}", serde_json::to_string(&task.status.state).unwrap_or_default())));
            }
            task.status = status(A2aTaskState::Canceled, Some(agent_message("task canceled via tasks/cancel")));
        }
        record.interrupt.notify_one();
        // Wait until the driver observed the cancellation (or its budget lapses)
        // so the returned snapshot can never race ahead of a still-running task.
        wait_driver_done(&record, CANCEL_SETTLE).await;
        serde_json::to_value(record.snapshot().await).map_err(|error| (INTERNAL_ERROR, error.to_string()))
    }

    fn spawn_driver(&self, record: Arc<TaskRecord>, prompt: String, cwd: PathBuf, model: Option<String>) {
        let kernel = self.kernel.clone();
        tokio::spawn(async move {
            let outcome = tokio::time::timeout(TASK_TIMEOUT, drive_task(kernel, &record, prompt, cwd, model)).await;
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(error)) => record.fail(error.to_string()).await,
                Err(_) => record.fail("task timed out after 300 seconds".into()).await,
            }
            record.driver_done.store(true, Ordering::SeqCst);
        });
    }
}

async fn wait_driver_done(record: &TaskRecord, budget: Duration) {
    let deadline = Instant::now() + budget;
    while !record.driver_done.load(Ordering::SeqCst) {
        if Instant::now() >= deadline { return; }
        tokio::time::sleep(CANCEL_POLL).await;
    }
}

/// Evict the oldest terminal task records once the map outgrows [`MAX_TASKS`].
fn evict_old_tasks(tasks: &mut HashMap<String, TaskEntry>) {
    if tasks.len() <= MAX_TASKS {
        return;
    }
    let mut terminal: Vec<(String, Instant)> = tasks
        .iter()
        .filter(|(_, entry)| {
            // A blocking read would deadlock under the map lock; approximate
            // terminality with the driver_done flag, which is set on exit.
            entry.record.driver_done.load(Ordering::SeqCst)
        })
        .map(|(id, entry)| (id.clone(), entry.created))
        .collect();
    terminal.sort_by_key(|(_, created)| *created);
    for (id, _) in terminal {
        if tasks.len() <= MAX_TASKS {
            break;
        }
        tasks.remove(&id);
    }
}

async fn drive_task(
    kernel: Arc<dyn HarnessKernel>,
    record: &TaskRecord,
    prompt: String,
    cwd: PathBuf,
    model: Option<String>,
) -> Result<(), AthenaError> {
    let session = {
        let existing = record.task.lock().await.session_id.clone();
        match existing {
            Some(id) => kernel.resume_session(&id).await?,
            None => kernel.create_session(cwd, resolve_model_target(model.as_deref())).await?,
        }
    };
    {
        let mut task = record.task.lock().await;
        if task.status.state.is_terminal() {
            // Canceled before the driver even started; do not submit a prompt.
            return Ok(());
        }
        task.session_id = Some(session.session_id().to_owned());
        task.status = status(A2aTaskState::Working, None);
    }
    let mut events = session.submit_prompt(prompt, TaskPhase::Implement).await?;
    let mut answer = String::new();
    loop {
        tokio::select! {
            _ = record.interrupt.notified() => break,
            event = events.next() => match event {
                Some(Ok(HarnessEvent::StreamDelta { delta: StreamDelta::TextDelta { delta }, .. })) => {
                    if answer.len() + delta.len() > MAX_RESPONSE_BYTES {
                        return Err(AthenaError::Protocol("A2A task response exceeds 1 MiB".into()));
                    }
                    answer.push_str(&delta);
                }
                Some(Ok(HarnessEvent::ApprovalQueued { request, .. })) => {
                    {
                        let mut task = record.task.lock().await;
                        if !task.status.state.is_terminal() {
                            task.status = status(A2aTaskState::InputRequired,
                                Some(agent_message(format!("approval required: {}", request.summary))));
                        }
                    }
                    // A2A tasks are unattended: deny queued tool approvals so the
                    // session stream always advances instead of hanging 300 seconds.
                    session.resolve_approval(&request.id, ApprovalDecision::Deny {
                        feedback: Some("A2A tasks are unattended; tool approval was denied".into()),
                    }).await?;
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(error),
                None => break,
            },
        }
    }
    let mut task = record.task.lock().await;
    if !task.status.state.is_terminal() {
        if !answer.is_empty() {
            task.artifacts.push(A2aArtifact {
                name: "response".into(),
                parts: vec![A2aPart { kind: "text".into(), text: answer }],
            });
        }
        task.status = status(A2aTaskState::Completed, None);
    }
    Ok(())
}
