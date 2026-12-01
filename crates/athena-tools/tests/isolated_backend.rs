//! Real Docker boundary proof. Never runs in the ordinary offline suite.
use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, EditStrategy, SandboxMode,
    ToolExecutionContext,
};
use athena_tools::isolated::{IsolatedBackend, IsolatedConfig, ProcessRecovery, SeedPolicy};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc};
struct Allow;
#[async_trait]
impl ApprovalGate for Allow {
    async fn request_approval(&self, _: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::AllowOnce)
    }
}

#[tokio::test]
#[ignore = "requires an explicitly authorized already-running local Docker engine and pinned prepared image; no pulls or installation"]
async fn real_guest_copy_preserves_host_and_reconnects_without_process_replay() {
    let engine = PathBuf::from(
        std::env::var_os("ATHENA_ISOLATED_ENGINE").expect("set absolute ATHENA_ISOLATED_ENGINE"),
    );
    let endpoint = std::env::var("ATHENA_ISOLATED_ENDPOINT")
        .expect("set explicit local ATHENA_ISOLATED_ENDPOINT");
    let image = std::env::var("ATHENA_ISOLATED_IMAGE").expect("set already-local sha256 image ID");
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let state = temp.path().join("bookkeeping");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&state).unwrap();
    std::fs::write(source.join("note.txt"), "original").unwrap();
    std::fs::write(source.join("host-sentinel"), "HOST").unwrap();
    let config = IsolatedConfig::new(engine, endpoint, image, state);
    let owner = "disposable-real-boundary-proof";
    let ctx = ToolExecutionContext {
        session_id: owner.into(),
        cwd: source.clone(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Bypass,
        edit_strategy: EditStrategy::Hashline,
        approval_gate: Arc::new(Allow),
    };
    let w = IsolatedBackend::open(
        config.clone(),
        owner,
        &source,
        SeedPolicy::Selected(vec!["note.txt".into()]),
    )
    .await
    .unwrap();
    let snapshot = w.snapshot("before").await.unwrap();
    async fn shell(
        w: &Arc<athena_tools::isolated::IsolatedWorkspace>,
        ctx: &ToolExecutionContext,
        args: Value,
    ) -> athena_contract::ToolOutput {
        w.toolset()
            .tools_for_strategy(EditStrategy::Hashline)
            .into_iter()
            .find(|t| t.schema().name == "shell")
            .unwrap()
            .execute(args, ctx)
            .await
            .unwrap()
    }
    let out = shell(
        &w,
        &ctx,
        json!({"command":"printf changed > note.txt; printf PASS; exit 7"}),
    )
    .await;
    assert_eq!(out.metadata["exit_code"], 7);
    assert_eq!(out.metadata["stdout"], "PASS");
    assert!(out.is_error);
    assert_eq!(out.metadata["evidence"], "local_engine");
    let out = shell(&w, &ctx, json!({"command":"cat note.txt"})).await;
    assert_eq!(out.metadata["stdout"], "changed");
    shell(
        &w,
        &ctx,
        json!({"command":"sleep 30","background":true,"timeout_ms":60000}),
    )
    .await;
    drop(w);
    let w = IsolatedBackend::reconnect(config, owner).await.unwrap();
    assert!(w
        .recovery_report()
        .await
        .process_recovery
        .iter()
        .any(|p| matches!(p.recovery, ProcessRecovery::Running)));
    for _ in 0..2 {
        assert!(w
            .stop_all()
            .await
            .process_recovery
            .iter()
            .all(|p| matches!(p.recovery, ProcessRecovery::Exited { .. })));
    }
    w.restore(&snapshot).await.unwrap();
    assert_eq!(
        shell(&w, &ctx, json!({"command":"cat note.txt"}))
            .await
            .metadata["stdout"],
        "original"
    );
    assert_eq!(std::fs::read(source.join("note.txt")).unwrap(), b"original");
    assert_eq!(
        std::fs::read(source.join("host-sentinel")).unwrap(),
        b"HOST"
    );
    let cleanup = w.cleanup().await.unwrap();
    assert!(cleanup.cleanup_failures.is_empty(), "{cleanup:?}");
    assert!(cleanup.retained_containers.is_empty());
    assert!(cleanup.retained_volumes.is_empty());
}
