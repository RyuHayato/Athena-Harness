//! Headless lifecycle controls. These never submit a user/model turn.
use std::sync::Arc;
use athena_contract::{ExecutionBackendKind, HarnessSession};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use crate::{commands::ExecutionCommand, ExecutionBackendArg, OutputFormat};

pub fn check_backend(session: &dyn HarnessSession, requested: Option<ExecutionBackendArg>) -> anyhow::Result<()> {
    if let Some(requested) = requested {
        let actual = session.execution_backend().kind;
        anyhow::ensure!(matches!((requested, actual), (ExecutionBackendArg::Host, ExecutionBackendKind::Host) | (ExecutionBackendArg::Isolated, ExecutionBackendKind::Isolated)), "execution backend mismatch; no fallback is permitted");
    }
    Ok(())
}

pub async fn run_command<W: AsyncWrite + Unpin>(session: Arc<dyn HarnessSession>, command: ExecutionCommand, format: OutputFormat, writer: &mut W) -> anyhow::Result<()> {
    anyhow::ensure!(session.execution_backend().kind == ExecutionBackendKind::Isolated, "execution controls unavailable for the local Host backend");
    let (operation, value) = match command {
        ExecutionCommand::Status => ("status", serde_json::to_value(session.execution_recovery().await?)?),
        ExecutionCommand::Stop => ("stop", serde_json::to_value(session.stop_execution().await?)?),
        ExecutionCommand::Snapshot { label } => {
            anyhow::ensure!(!label.trim().is_empty() && label.len() <= 256, "snapshot label must contain 1..256 bytes");
            ("snapshot", serde_json::json!({"snapshot_id":session.snapshot_execution(&label).await?}))
        },
        ExecutionCommand::Restore { snapshot } => {
            anyhow::ensure!(!snapshot.is_empty() && snapshot.len() <= 256, "an explicit bounded snapshot ID is required");
            ("restore", serde_json::to_value(session.restore_execution(&snapshot).await?)?)
        },
    };
    let document = serde_json::json!({"type":"athena.execution_control.v1","session_id":session.session_id(),"operation":operation,"result":value});
    if format == OutputFormat::Text {
        writer.write_all(format!("Execution {operation} · session {}\n{}\n", session.session_id(), serde_json::to_string_pretty(&value)?).as_bytes()).await?;
    } else {
        writer.write_all(&serde_json::to_vec(&document)?).await?;
        writer.write_all(b"\n").await?;
    }
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use athena_contract::*;
    use std::sync::{Mutex, atomic::{AtomicUsize, Ordering}};
    struct Session { generation: AtomicUsize, calls: Mutex<Vec<String>> }
    impl Session {
        fn new() -> Arc<Self> { Arc::new(Self { generation: AtomicUsize::new(1), calls: Mutex::new(vec![]) }) }
        fn report(&self) -> ExecutionRecoveryReport { ExecutionRecoveryReport { backend: "docker".into(), evidence: "mock_engine".into(), generation: self.generation.load(Ordering::SeqCst) as u64, filesystem_recovery: ExecutionFilesystemRecovery::Ready, process_recovery: vec![ExecutionProcessReport { task_id: "task".into(), generation: 1, recovery: ExecutionProcessRecovery::Unknown { reason: "dispatched without receipt; never replay".into() }, timed_out: true, cancellation_requested: true }], retained_containers: vec!["retained".into()], retained_volumes: vec!["volume".into()], cleanup_requested: false, cleanup_failures: vec![] } }
    }
    #[async_trait]
    impl HarnessSession for Session {
        fn session_id(&self) -> &str { "sid" }
        fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
        fn execution_backend(&self) -> ExecutionBackendInfo { ExecutionBackendInfo { kind: ExecutionBackendKind::Isolated, backend_id: Some("docker".into()), generation: Some(self.generation.load(Ordering::SeqCst) as u64) } }
        async fn execution_recovery(&self) -> Result<ExecutionRecoveryReport,AthenaError> { self.calls.lock().unwrap().push("status".into()); Ok(self.report()) }
        async fn stop_execution(&self) -> Result<ExecutionRecoveryReport,AthenaError> { self.calls.lock().unwrap().push("stop".into()); Ok(self.report()) }
        async fn snapshot_execution(&self, label:&str) -> Result<String,AthenaError> { self.calls.lock().unwrap().push(format!("snapshot:{label}")); Ok("snapshot-exact".into()) }
        async fn restore_execution(&self, id:&str) -> Result<ExecutionRecoveryReport,AthenaError> { self.calls.lock().unwrap().push(format!("restore:{id}")); self.generation.fetch_add(1,Ordering::SeqCst); Ok(self.report()) }
        async fn submit_prompt(&self,_:String,_:TaskPhase)->Result<EventStream,AthenaError> { panic!("lifecycle must not submit") }
        async fn fork_session(&self,_:&str)->Result<String,AthenaError> { panic!("no fork") }
        async fn undo_last_turn(&self)->Result<String,AthenaError> { panic!("no host undo") }
        async fn resolve_approval(&self,_:&str,_:ApprovalDecision)->Result<(),AthenaError> { panic!("lifecycle is not tool approval") }
        async fn switch_model(&self,_:ModelTarget)->Result<(),AthenaError> { panic!("no model") }
    }
    #[test]
    fn isolated_parser_rejects_unbound_entrypoints_and_requires_explicit_ids() {
        for args in [vec!["athena","--execution-backend","isolated"],vec!["athena","--execution-backend","isolated","--research","-p","x"],vec!["athena","--execution-backend","isolated","--worktree","bad","-p","x"],vec!["athena","--execution-backend","isolated","mcp","serve"],vec!["athena","--execution-backend","host","--isolated-config","x","-p","x"]] {
            assert!(crate::try_parse_args_from(args).unwrap().validate_question_command().is_err());
        }
        for operation in [vec!["status"],vec!["stop"],vec!["snapshot","--label","before"],vec!["restore","--snapshot","exact-id"]] {
            let mut args = vec!["athena","execution","--session","sid"]; args.extend(operation);
            let args = crate::try_parse_args_from(args).unwrap(); args.validate_question_command().unwrap();
            assert_eq!(args.command.unwrap().persisted_session_id(), Some("sid"));
        }
        assert!(crate::try_parse_args_from(["athena","execution","--session","sid","restore"]).is_err());
    }
    #[tokio::test]
    async fn lifecycle_json_ndjson_preserve_evidence_generations_and_unknown_processes() {
        for format in [OutputFormat::Json,OutputFormat::StreamJson] {
            let session=Session::new();
            for command in [ExecutionCommand::Status,ExecutionCommand::Stop,ExecutionCommand::Stop,ExecutionCommand::Snapshot{label:"before".into()},ExecutionCommand::Restore{snapshot:"snapshot-exact".into()}] {
                let mut out=vec![]; run_command(session.clone(),command,format,&mut out).await.unwrap();
                let text=String::from_utf8(out).unwrap(); assert_eq!(text.lines().count(),1);
                let value:serde_json::Value=serde_json::from_str(&text).unwrap();
                assert_eq!(value["type"],"athena.execution_control.v1");
                if value["operation"]=="snapshot" { assert_eq!(value["result"]["snapshot_id"],"snapshot-exact"); }
                else { assert_eq!(value["result"]["evidence"],"mock_engine"); assert_eq!(value["result"]["filesystem_recovery"]["state"],"ready"); assert_eq!(value["result"]["process_recovery"][0]["recovery"]["state"],"unknown"); }
                if value["operation"]=="restore" { assert_eq!(value["result"]["generation"],2); }
            }
            assert_eq!(*session.calls.lock().unwrap(),["status","stop","stop","snapshot:before","restore:snapshot-exact"]);
            assert!(check_backend(session.as_ref(),Some(ExecutionBackendArg::Host)).is_err());
        }
    }
}
