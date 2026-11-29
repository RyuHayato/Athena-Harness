use std::{path::PathBuf, sync::Arc};
use async_trait::async_trait;
use athena_contract::*;
use athena_protocols::{acp, mcp::rpc::RpcReader};
use chrono::Utc;
use futures::stream;
use serde_json::Value;
use tokio::io::AsyncWriteExt;

struct Session;
#[async_trait]
impl HarnessSession for Session {
    fn session_id(&self) -> &str { "acp-session" }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _: String, _: TaskPhase) -> Result<EventStream, AthenaError> {
        Ok(Box::pin(stream::iter(vec![Ok(HarnessEvent::StreamDelta {
            session_id: "acp-session".into(),
            delta: StreamDelta::TextDelta { delta: "hello".into() },
            timestamp: Utc::now(),
        })])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok("checkpoint".into()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok("fork".into()) }
    async fn resolve_approval(&self, _: &str, _: ApprovalDecision) -> Result<(), AthenaError> { Ok(()) }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}

struct Kernel;
#[async_trait]
impl HarnessKernel for Kernel {
    async fn create_session(&self, _: PathBuf, _: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Arc::new(Session)) }
    async fn resume_session(&self, _: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { Ok(Arc::new(Session)) }
    async fn search_sessions(&self, _: &str) -> Result<Vec<SessionSummary>, AthenaError> { Ok(Vec::new()) }
}

#[tokio::test]
async fn acp_initialize_new_prompt_streams_updates() {
    let (client, server) = tokio::io::duplex(16 * 1024);
    let (mut client_reader, mut client_writer) = tokio::io::split(client);
    let (server_reader, server_writer) = tokio::io::split(server);
    let task = tokio::spawn(acp::serve(server_reader, server_writer, Arc::new(Kernel)));
    let requests = [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"."}}"#,
        r#"{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"acp-session","prompt":"hello"}}"#,
    ].join("\n") + "\n";
    client_writer.write_all(requests.as_bytes()).await.unwrap();
    client_writer.shutdown().await.unwrap();
    let mut reader = RpcReader::new(&mut client_reader);
    let mut frames = Vec::<Value>::new();
    while let Some(frame) = reader.next().await.unwrap() { frames.push(frame); }
    task.await.unwrap().unwrap();
    assert!(frames.iter().any(|f| f["id"] == 1 && f["result"]["capabilities"]["prompt"] == true));
    assert!(frames.iter().any(|f| f["id"] == 2 && f["result"]["sessionId"] == "acp-session"));
    assert!(frames.iter().any(|f| f["method"] == "session/update" && f["params"]["update"]["data"]["text"] == "hello"));
    assert!(frames.iter().any(|f| f["id"] == 3 && f["result"]["sessionId"] == "acp-session"));
}
