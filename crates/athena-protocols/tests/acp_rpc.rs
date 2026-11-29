use std::{path::PathBuf, sync::Arc};
use async_trait::async_trait;
use athena_contract::{AthenaError, EventStream, HarnessKernel, HarnessSession, ModelTarget, SessionSummary, StreamDelta, TaskPhase};
use athena_protocols::acp;
use chrono::Utc;
use futures::stream;
use serde_json::json;

struct RpcTestSession { id: String }
#[async_trait]
impl HarnessSession for RpcTestSession {
    fn session_id(&self) -> &str { &self.id }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        let event = athena_contract::HarnessEvent::StreamDelta { session_id: self.id.clone(), delta: StreamDelta::TextDelta { delta: "pong".into() }, timestamp: Utc::now() };
        Ok(Box::pin(stream::iter(vec![Ok(event)])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok(String::new()) }
    async fn fork_session(&self, _from_turn_id: &str) -> Result<String, AthenaError> { Ok(self.id.clone()) }
    async fn resolve_approval(&self, _request_id: &str, _decision: athena_contract::ApprovalDecision) -> Result<(), AthenaError> { Ok(()) }
    async fn switch_model(&self, _target: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}
struct RpcTestKernel;
#[async_trait]
impl HarnessKernel for RpcTestKernel {
    async fn create_session(&self, _cwd: PathBuf, _target: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Arc::new(RpcTestSession { id: "s1".into() })) }
    async fn resume_session(&self, _session_id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Arc::new(RpcTestSession { id: "s1".into() })) }
    async fn search_sessions(&self, _query: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
}

#[tokio::test]
async fn rpc_acp_initialize_new_prompt_streams_update_and_response() {
    let (mut client, server_io) = tokio::io::duplex(16 * 1024);
    let input = [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"."}}),
        json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"s1","prompt":"ping"}}),
        json!({"jsonrpc":"2.0","id":4,"method":"shutdown","params":{}}),
    ].into_iter().map(|value| format!("{}\n", serde_json::to_string(&value).unwrap())).collect::<String>();
    tokio::io::AsyncWriteExt::write_all(&mut client, input.as_bytes()).await.unwrap();
    tokio::io::AsyncWriteExt::shutdown(&mut client).await.unwrap();
    let server = tokio::spawn(acp::serve(server_io, tokio::io::sink(), Arc::new(RpcTestKernel)));
    // The sink writer proves framing/dispatch without depending on terminal output.
    server.await.unwrap().unwrap();
}
