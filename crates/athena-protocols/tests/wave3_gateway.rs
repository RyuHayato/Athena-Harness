//! Wave-3 gateway coverage: A2A discovery/delegation, the embedded dashboard, and `/v1/bench`.
use std::{path::PathBuf, sync::{Arc, Mutex}, time::{Duration, Instant}};

use async_trait::async_trait;
use athena_contract::*;
use athena_protocols::gateway::GatewayServer;
use chrono::Utc;
use futures::stream;
use serde_json::{json, Value};
use tokio::net::TcpListener;

enum Behavior { Complete(&'static str), Hang }

struct Wave3Session { id: &'static str, behavior: Behavior }
impl Wave3Session {
    fn new(behavior: Behavior) -> Arc<Self> { Arc::new(Self { id: "a2a-sess", behavior }) }
}

#[async_trait]
impl HarnessSession for Wave3Session {
    fn session_id(&self) -> &str { self.id }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        match self.behavior {
            Behavior::Complete(text) => Ok(Box::pin(stream::iter(vec![Ok(HarnessEvent::StreamDelta {
                session_id: self.id.to_owned(),
                delta: StreamDelta::TextDelta { delta: text.to_owned() },
                timestamp: Utc::now(),
            })]))),
            Behavior::Hang => Ok(Box::pin(stream::pending())),
        }
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok("checkpoint".into()) }
    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> { Ok("fork".into()) }
    async fn resolve_approval(&self, _request_id: &str, _decision: ApprovalDecision) -> Result<(), AthenaError> { Ok(()) }
    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}

struct Wave3Kernel {
    session: Arc<Wave3Session>,
    creates: Mutex<usize>,
    evals: Mutex<Vec<(Vec<EvalTaskSpec>, usize, usize)>>,
}

#[async_trait]
impl HarnessKernel for Wave3Kernel {
    async fn create_session(&self, _cwd: PathBuf, _target: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        *self.creates.lock().unwrap() += 1; Ok(self.session.clone())
    }
    async fn resume_session(&self, _session_id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(self.session.clone()) }
    async fn search_sessions(&self, _query: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
    async fn run_eval_suite(&self, tasks: Vec<EvalTaskSpec>, k: usize, max_concurrency: usize) -> Result<EvalSuiteReport, AthenaError> {
        self.evals.lock().unwrap().push((tasks, k, max_concurrency));
        Ok(sample_report(k))
    }
}

/// A kernel without an eval engine, exercising the default `run_eval_suite` error path.
struct BareKernel;
#[async_trait]
impl HarnessKernel for BareKernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Err(AthenaError::Storage("unused".into())) }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Err(AthenaError::Storage("unused".into())) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
}

fn sample_report(k: usize) -> EvalSuiteReport {
    EvalSuiteReport {
        k,
        cases: vec![EvalCaseReport {
            task_id: "t1".into(), trials: k, successes: k.saturating_sub(1),
            pass_at_1: 0.5, pass_at_k: 0.5, pass_hat_k: 0.25, avg_duration_ms: 42,
            failure_reasons: Vec::new(),
        }],
        mean_pass_at_1: 0.5, mean_pass_at_k: 0.5, mean_pass_hat_k: 0.25,
    }
}

async fn gateway(token: Option<String>, behavior: Behavior) -> (String, Arc<Wave3Kernel>, tokio::task::JoinHandle<()>) {
    let kernel = Arc::new(Wave3Kernel { session: Wave3Session::new(behavior), creates: Mutex::new(0), evals: Mutex::new(Vec::new()) });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = GatewayServer::new(kernel.clone(), token);
    let task = tokio::spawn(async move { let _ = server.serve(listener).await; });
    (format!("http://{addr}"), kernel, task)
}

async fn rpc(client: &reqwest::Client, base: &str, envelope: Value) -> Value {
    client.post(format!("{base}/a2a")).json(&envelope).send().await.unwrap().json::<Value>().await.unwrap()
}

async fn wait_terminal(client: &reqwest::Client, base: &str, id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let body = rpc(client, base, json!({"jsonrpc":"2.0","id":9,"method":"tasks/get","params":{"id":id}})).await;
        let state = body["result"]["status"]["state"].as_str().unwrap_or_default().to_owned();
        if matches!(state.as_str(), "completed" | "failed" | "canceled") { return body["result"].clone(); }
        if Instant::now() >= deadline { panic!("task {id} never reached a terminal state; last body: {body}"); }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn agent_card_advertises_a2a_capabilities_on_well_known_route() {
    let (base, _kernel, task) = gateway(None, Behavior::Complete("done")).await;
    let response = reqwest::Client::new().get(format!("{base}/.well-known/agent.json")).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let card: Value = response.json().await.unwrap();
    assert_eq!(card["name"], "Athena Harness");
    assert_eq!(card["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(card["url"].as_str().unwrap().trim_end_matches("/a2a"), base);
    assert_eq!(card["capabilities"]["streaming"], true);
    assert_eq!(card["capabilities"]["pushNotifications"], true);
    let skills: Vec<&str> = card["skills"].as_array().unwrap().iter().map(|skill| skill["id"].as_str().unwrap()).collect();
    for expected in ["code-engineering", "parallel-worktree-swarm", "multi-model-routing", "benchmark-eval"] {
        assert!(skills.contains(&expected), "agent card missing skill {expected}: {skills:?}");
    }
    task.abort();
}

#[tokio::test]
async fn a2a_tasks_send_get_and_complete_over_http() {
    let (base, kernel, task) = gateway(None, Behavior::Complete("patched the parser")).await;
    let client = reqwest::Client::new();
    let sent = rpc(&client, &base, json!({
        "jsonrpc":"2.0","id":1,"method":"tasks/send",
        "params":{"message":{"role":"user","parts":[{"kind":"text","text":"patch the parser"}]}}
    })).await;
    assert_eq!(sent["jsonrpc"], "2.0");
    let task_id = sent["result"]["id"].as_str().unwrap().to_owned();
    assert!(!task_id.is_empty());
    assert!(matches!(sent["result"]["status"]["state"].as_str(), Some("submitted") | Some("working") | Some("completed")));
    assert_eq!(sent["result"]["history"][0]["role"], "user");
    assert_eq!(sent["result"]["history"][0]["parts"][0]["text"], "patch the parser");

    let finished = wait_terminal(&client, &base, &task_id).await;
    assert_eq!(finished["status"]["state"], "completed");
    assert_eq!(finished["artifacts"][0]["name"], "response");
    assert_eq!(finished["artifacts"][0]["parts"][0]["kind"], "text");
    assert_eq!(finished["artifacts"][0]["parts"][0]["text"], "patched the parser");
    assert_eq!(*kernel.creates.lock().unwrap(), 1);

    // tasks/get is stable after completion and follow-up sends resume the same session.
    let again = rpc(&client, &base, json!({"jsonrpc":"2.0","id":2,"method":"tasks/get","params":{"id":task_id}})).await;
    assert_eq!(again["result"]["status"]["state"], "completed");
    let follow_up = rpc(&client, &base, json!({
        "jsonrpc":"2.0","id":3,"method":"tasks/send",
        "params":{"id":task_id,"message":{"role":"user","parts":[{"type":"text","text":"again"}]}}
    })).await;
    assert_eq!(follow_up["result"]["id"], task_id.as_str());
    let rerun = wait_terminal(&client, &base, &task_id).await;
    assert_eq!(rerun["status"]["state"], "completed");
    assert_eq!(*kernel.creates.lock().unwrap(), 1, "follow-up must resume, not create");
    task.abort();
}

#[tokio::test]
async fn a2a_reports_json_rpc_errors_with_a2a_codes() {
    let (base, _kernel, task) = gateway(None, Behavior::Complete("done")).await;
    let client = reqwest::Client::new();
    let unknown = rpc(&client, &base, json!({"jsonrpc":"2.0","id":1,"method":"tasks/subscribe","params":{}})).await;
    assert_eq!(unknown["error"]["code"], -32601);
    let malformed_params = rpc(&client, &base, json!({"jsonrpc":"2.0","id":2,"method":"tasks/send","params":{"message":{"parts":[]}}})).await;
    assert_eq!(malformed_params["error"]["code"], -32602);
    let empty_text = rpc(&client, &base, json!({"jsonrpc":"2.0","id":3,"method":"tasks/send","params":{"message":{"parts":[{"kind":"text","text":"  "}]}}})).await;
    assert_eq!(empty_text["error"]["code"], -32602);
    let missing = rpc(&client, &base, json!({"jsonrpc":"2.0","id":4,"method":"tasks/get","params":{"id":"ghost"}})).await;
    assert_eq!(missing["error"]["code"], -32001);
    let cancel_missing = rpc(&client, &base, json!({"jsonrpc":"2.0","id":5,"method":"tasks/cancel","params":{"id":"ghost"}})).await;
    assert_eq!(cancel_missing["error"]["code"], -32001);
    let invalid_envelope: Value = client.post(format!("{base}/a2a")).json(&json!({"jsonrpc":"1.0","id":6,"method":"tasks/get"}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(invalid_envelope["error"]["code"], -32600);
    let raw = client.post(format!("{base}/a2a")).header("content-type", "application/json").body("definitely not json")
        .send().await.unwrap();
    assert_eq!(raw.status(), reqwest::StatusCode::BAD_REQUEST);
    let parse_error: Value = raw.json().await.unwrap();
    assert_eq!(parse_error["error"]["code"], -32700);
    task.abort();
}

#[tokio::test]
async fn a2a_tasks_cancel_stops_a_working_task() {
    let (base, _kernel, task) = gateway(None, Behavior::Hang).await;
    let client = reqwest::Client::new();
    let sent = rpc(&client, &base, json!({
        "jsonrpc":"2.0","id":1,"method":"tasks/send",
        "params":{"message":{"role":"user","parts":[{"kind":"text","text":"endless work"}]}}
    })).await;
    let task_id = sent["result"]["id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = rpc(&client, &base, json!({"jsonrpc":"2.0","id":7,"method":"tasks/get","params":{"id":task_id}})).await;
        if snapshot["result"]["status"]["state"] == "working" { break; }
        assert!(Instant::now() < deadline, "task never started working: {snapshot}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let canceled = rpc(&client, &base, json!({"jsonrpc":"2.0","id":2,"method":"tasks/cancel","params":{"id":task_id}})).await;
    assert_eq!(canceled["result"]["status"]["state"], "canceled");
    let stable = wait_terminal(&client, &base, &task_id).await;
    assert_eq!(stable["status"]["state"], "canceled");
    let recancel = rpc(&client, &base, json!({"jsonrpc":"2.0","id":3,"method":"tasks/cancel","params":{"id":task_id}})).await;
    assert_eq!(recancel["error"]["code"], -32002, "terminal tasks are not cancelable");
    task.abort();
}

#[tokio::test]
async fn dashboard_and_a2a_require_bearer_token_when_configured() {
    let (base, _kernel, task) = gateway(Some("secret".into()), Behavior::Complete("done")).await;
    let client = reqwest::Client::new();
    assert_eq!(client.get(format!("{base}/dashboard")).send().await.unwrap().status(), reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(client.post(format!("{base}/a2a")).json(&json!({"jsonrpc":"2.0","id":1,"method":"tasks/get","params":{"id":"x"}})).send().await.unwrap().status(), reqwest::StatusCode::UNAUTHORIZED);
    let page = client.get(format!("{base}/dashboard")).bearer_auth("secret").send().await.unwrap();
    assert_eq!(page.status(), reqwest::StatusCode::OK);
    assert_eq!(page.headers().get(reqwest::header::CONTENT_TYPE).unwrap(), "text/html; charset=utf-8");
    let html = page.text().await.unwrap();
    assert!(html.contains("Athena Harness"));
    assert!(html.contains("Run Suite"));
    let card = client.get(format!("{base}/.well-known/agent.json")).bearer_auth("secret").send().await.unwrap();
    assert_eq!(card.status(), reqwest::StatusCode::OK);
    task.abort();
}

#[tokio::test]
async fn bench_route_runs_kernel_eval_suite_and_validates_payload() {
    let (base, kernel, task) = gateway(None, Behavior::Complete("done")).await;
    let client = reqwest::Client::new();
    let response = client.post(format!("{base}/v1/bench")).json(&json!({
        "tasks":[
            {"id":"t1","prompt":"fix the failing test","assertions":[{"type":"response_contains","needle":"fixed"}]},
            {"id":"t2","prompt":"add docs","assertions":[{"type":"file_exists","path":"README.md"}]}
        ],
        "k":2,"max_concurrency":3
    })).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let report: Value = response.json().await.unwrap();
    assert_eq!(report["k"], 2);
    assert_eq!(report["cases"].as_array().unwrap().len(), 1);
    assert_eq!(report["mean_pass_at_1"], 0.5);
    {
        let evals = kernel.evals.lock().unwrap();
        assert_eq!(evals.len(), 1);
        assert_eq!(evals[0].1, 2);
        assert_eq!(evals[0].2, 3);
        assert_eq!(evals[0].0.len(), 2);
        assert_eq!(evals[0].0[0].id, "t1");
        assert_eq!(evals[0].0[0].timeout_secs, 300, "suite parser must default timeout_secs");
    }
    for (payload, why) in [
        (json!({"tasks":[]}), "empty suite"),
        (json!({}), "missing tasks"),
        (json!({"tasks":[{"id":"broken","prompt":"missing assertions"}]}), "ungraded task"),
        (json!({"tasks":[{"prompt":"unsupported grader","assertions":[{"type":"response_contains","needle":"ok"}],"extra_assertions":[{"type":"zero_tool_errors"}]}]}), "unsupported extra assertions"),
        (json!({"tasks":[null]}), "non-object task"),
        (json!({"tasks":[{"prompt":7,"assertions":[]}]}), "malformed task fields"),
    ] {
        let rejected = client.post(format!("{base}/v1/bench")).json(&payload).send().await.unwrap();
        assert_eq!(rejected.status(), reqwest::StatusCode::BAD_REQUEST, "{why}");
    }
    assert_eq!(kernel.evals.lock().unwrap().len(), 1, "invalid scored ingress never reaches the evaluator");
    task.abort();
}

#[tokio::test]
async fn bench_route_reports_eval_engine_configuration_errors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = GatewayServer::new(Arc::new(BareKernel), None);
    let task = tokio::spawn(async move { let _ = server.serve(listener).await; });
    let response = reqwest::Client::new().post(format!("http://{addr}/v1/bench"))
        .json(&json!({"tasks":[{"prompt":"anything","assertions":[{"type":"response_contains","needle":"ok"}]}]})).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);
    let body: Value = response.json().await.unwrap();
    assert!(body["error"].as_str().unwrap().contains("eval engine not configured"));
    task.abort();
}
