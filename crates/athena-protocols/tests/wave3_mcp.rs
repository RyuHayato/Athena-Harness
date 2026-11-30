//! Wave-3 MCP coverage: `athena_memory_remember`, `athena_memory_recall`, and
//! `athena_run_benchmark` over the pure newline JSON-RPC stdio server.
use std::{path::{Path, PathBuf}, sync::{Arc, Mutex}};

use async_trait::async_trait;
use athena_contract::*;
use athena_protocols::mcp::server;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct DoubleMemory {
    entries: Mutex<Vec<MemoryEntry>>,
    forgotten: Mutex<Vec<String>>,
}

#[async_trait]
impl MemoryEngine for DoubleMemory {
    async fn remember(&self, entry: MemoryEntry) -> Result<String, AthenaError> {
        let mut entries = self.entries.lock().unwrap();
        let id = if entry.id.is_empty() { format!("mem-{}", entries.len() + 1) } else { entry.id.clone() };
        entries.push(MemoryEntry { id: id.clone(), ..entry });
        Ok(id)
    }
    async fn recall(&self, query: &MemoryQuery) -> Result<Vec<MemoryEntry>, AthenaError> {
        let entries = self.entries.lock().unwrap();
        let needle = query.query.to_ascii_lowercase();
        Ok(entries.iter()
            .filter(|entry| needle.is_empty()
                || entry.key.to_ascii_lowercase().contains(&needle)
                || entry.content.to_ascii_lowercase().contains(&needle))
            .take(query.limit.max(1))
            .cloned()
            .collect())
    }
    async fn forget(&self, id: &str) -> Result<bool, AthenaError> {
        let mut forgotten = self.forgotten.lock().unwrap();
        forgotten.push(id.to_owned());
        let mut entries = self.entries.lock().unwrap();
        let before = entries.len();
        entries.retain(|entry| entry.id != id);
        Ok(entries.len() != before)
    }
    async fn render_prompt_digest(&self, _cwd: &Path, _max_bytes: usize) -> Result<String, AthenaError> { Ok(String::new()) }
    fn memory_tools(&self) -> Vec<Arc<dyn Tool>> { Vec::new() }
}

struct MemoryKernel { memory: Arc<DoubleMemory>, evals: Mutex<Vec<(Vec<EvalTaskSpec>, usize, usize)>> }

impl Default for MemoryKernel {
    fn default() -> Self { Self { memory: Arc::new(DoubleMemory::default()), evals: Mutex::new(Vec::new()) } }
}

#[async_trait]
impl HarnessKernel for MemoryKernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Err(AthenaError::Storage("unused".into())) }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Err(AthenaError::Storage("unused".into())) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
    fn memory_engine(&self) -> Option<Arc<dyn MemoryEngine>> { Some(self.memory.clone()) }
    async fn run_eval_suite(&self, tasks: Vec<EvalTaskSpec>, k: usize, max_concurrency: usize) -> Result<EvalSuiteReport, AthenaError> {
        let first_id = tasks.first().map(|task| task.id.clone()).unwrap_or_else(|| "t1".into());
        self.evals.lock().unwrap().push((tasks, k, max_concurrency));
        Ok(EvalSuiteReport {
            k,
            cases: vec![EvalCaseReport {
                task_id: first_id,
                trials: k, successes: k, pass_at_1: 1.0, pass_at_k: 1.0, pass_hat_k: 1.0,
                avg_duration_ms: 7, failure_reasons: Vec::new(),
            }],
            mean_pass_at_1: 1.0, mean_pass_at_k: 1.0, mean_pass_hat_k: 1.0,
        })
    }
}

/// A kernel with no memory engine attached, for the tool-error path.
struct BareKernel;
#[async_trait]
impl HarnessKernel for BareKernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Err(AthenaError::Storage("unused".into())) }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Err(AthenaError::Storage("unused".into())) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
}

async fn exchange(kernel: Arc<dyn HarnessKernel>, requests: &[Value]) -> Vec<Value> {
    let mut input = Vec::new();
    for request in requests { input.extend(serde_json::to_vec(request).unwrap()); input.push(b'\n'); }
    let (mut client, endpoint) = tokio::io::duplex(64 * 1024);
    let (server_read, server_write) = tokio::io::split(endpoint);
    let server_task = tokio::spawn(server::serve(server_read, server_write, kernel));
    client.write_all(&input).await.unwrap();
    client.shutdown().await.unwrap();
    let mut output = Vec::new();
    client.read_to_end(&mut output).await.unwrap();
    server_task.await.unwrap().unwrap();
    String::from_utf8(output).unwrap().lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn result_for(responses: &[Value], id: u64) -> Value {
    responses.iter().find(|response| response["id"] == id).expect("missing json-rpc response")["result"].clone()
}

#[tokio::test]
async fn mcp_tools_list_advertises_memory_and_benchmark_tools() {
    let responses = exchange(Arc::new(MemoryKernel::default()), &[
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
    ]).await;
    let tools = result_for(&responses, 2)["tools"].as_array().unwrap().clone();
    assert_eq!(tools.len(), 9);
    let names: Vec<&str> = tools.iter().map(|tool| tool["name"].as_str().unwrap()).collect();
    for expected in ["athena_memory_remember", "athena_memory_recall", "athena_run_benchmark"] {
        assert!(names.contains(&expected), "missing {expected} in {names:?}");
    }
    for tool in &tools {
        assert!(tool["name"].as_str().unwrap().starts_with("athena_"));
        assert_eq!(tool["inputSchema"]["type"], "object");
    }
}

#[tokio::test]
async fn mcp_memory_remember_then_recall_round_trips_entries() {
    let kernel = Arc::new(MemoryKernel::default());
    let responses = exchange(kernel.clone(), &[
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"athena_memory_remember","arguments":{
            "category":"bug-postmortem","key":"eval-flake","content":"do not sleep before assertions","confidence":0.9,"global":true}}}),
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"athena_memory_recall","arguments":{
            "query":"flake","limit":5,"global":true}}}),
    ]).await;
    let remembered = result_for(&responses, 2);
    assert_eq!(remembered["isError"], false);
    assert_eq!(remembered["structuredContent"]["result"]["remembered"], true);
    assert_eq!(remembered["structuredContent"]["result"]["id"], "mem-1");
    let stored = kernel.memory.entries.lock().unwrap();
    assert_eq!(stored[0].category, MemoryCategory::BugPostmortem);
    assert_eq!(stored[0].confidence, 0.9);
    assert_eq!(stored[0].workspace, None, "global=true must drop the workspace scope");
    drop(stored);
    let recalled = result_for(&responses, 3);
    let entries = recalled["structuredContent"]["result"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["key"], "eval-flake");
    // The immutable contract serializes MemoryCategory as snake_case.
    assert_eq!(entries[0]["category"], "bug_postmortem");
}

#[tokio::test]
async fn mcp_memory_tools_fail_cleanly_without_an_engine() {
    let responses = exchange(Arc::new(BareKernel), &[
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"athena_memory_remember","arguments":{
            "category":"architecture-fact","key":"k","content":"c"}}}),
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"athena_memory_recall","arguments":{"query":"x"}}}),
    ]).await;
    for id in [2u64, 3] {
        let result = result_for(&responses, id);
        assert_eq!(result["isError"], true, "expected tool error for id {id}");
        let text = result["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("memory engine not configured"), "{text}");
    }
}

#[tokio::test]
async fn mcp_run_benchmark_passes_k_and_concurrency_through_to_kernel() {
    let kernel = Arc::new(MemoryKernel::default());
    let responses = exchange(kernel.clone(), &[
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"athena_run_benchmark","arguments":{
            "tasks":[{"id":"suite-case","prompt":"write the failing test","seed_files":{"src/lib.rs":"pub fn one() {}"},
                      "assertions":[{"type":"response_contains","needle":"pass"}]}],
            "k":3,"maxConcurrency":5}}}),
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"athena_run_benchmark","arguments":{
            "tasks":[{"prompt":"no id, no timeout","assertions":[{"type":"file_exists","path":"README.md"}]}]}}}),
        json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"athena_run_benchmark","arguments":{
            "tasks":[{"prompt":"unsupported grader","assertions":[{"type":"response_contains","needle":"ok"}],
                      "extra_assertions":[{"type":"zero_tool_errors"}]}]}}}),
    ]).await;
    let report = result_for(&responses, 2);
    assert_eq!(report["isError"], false);
    assert_eq!(report["structuredContent"]["result"]["k"], 3);
    assert_eq!(report["structuredContent"]["result"]["cases"][0]["task_id"], "suite-case");
    let evals = kernel.evals.lock().unwrap();
    assert_eq!(evals.len(), 2);
    assert_eq!(evals[0].1, 3);
    assert_eq!(evals[0].2, 5);
    assert_eq!(evals[0].0[0].timeout_secs, 300, "bench parser must default timeout_secs");
    assert_eq!(evals[0].0[0].assertions.len(), 1);
    assert_eq!(evals[1].0[0].id, "task-1", "missing ids are synthesized");
    drop(evals);
    let generated = result_for(&responses, 3);
    assert_eq!(generated["structuredContent"]["result"]["cases"][0]["task_id"], "task-1");
    let unsupported = result_for(&responses, 4);
    assert_eq!(unsupported["isError"], true);
    assert!(unsupported["content"][0]["text"].as_str().unwrap().contains("extra_assertions"));
    assert_eq!(kernel.evals.lock().unwrap().len(), 2, "unsupported scored input never reaches the evaluator");
}
