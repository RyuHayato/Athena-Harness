//! Offline startup/lifecycle wiring. No real engine is started in this fixture.
use super::*;
use super::research20::{app, snapshot};
use athena_contract::{ExecutionRecoveryReport, ExecutionFilesystemRecovery};
use athena_runtime::execution::*;
use athena_tools::isolated::IsolatedConfig;
use async_trait::async_trait;
use serde_json::{json,Value};

struct MockFactory;
struct MockControl(SessionExecutionDescriptor);
fn report() -> ExecutionRecoveryReport { ExecutionRecoveryReport { backend:"docker".into(), evidence:"mock_engine".into(), generation:1, filesystem_recovery:ExecutionFilesystemRecovery::Ready, process_recovery:vec![], retained_containers:vec![],retained_volumes:vec![],cleanup_requested:false,cleanup_failures:vec![] } }
#[async_trait]
impl SessionExecutionFactory for MockFactory {
    fn validate(&self,_:&str,config:&Value,_:&Path)->Result<Value,AthenaError> { Ok(config.clone()) }
    async fn create(&self,d:&SessionExecutionDescriptor)->Result<ResolvedSessionExecution,AthenaError> { Ok(ResolvedSessionExecution { toolset:Arc::new(AthenaToolset::new()),control:Arc::new(MockControl(d.clone())) }) }
    async fn reconnect(&self,d:&SessionExecutionDescriptor)->Result<ResolvedSessionExecution,AthenaError> { self.create(d).await }
}
#[async_trait]
impl SessionExecutionControl for MockControl {
    async fn current(&self)->Result<SessionExecutionState,AthenaError> { Ok(SessionExecutionState {descriptor:self.0.clone(),recovery:report()}) }
    async fn stop(&self)->Result<SessionExecutionState,AthenaError> { self.current().await }
    async fn snapshot(&self,_:&str)->Result<String,AthenaError> { Ok("mock-snapshot".into()) }
    async fn restore(&self,_:&str)->Result<SessionExecutionState,AthenaError> { self.current().await }
}
fn refused(stage:&str,output:std::process::Output, expected:&str) {
    assert!(!output.status.success(),"{stage} unexpectedly succeeded");
    assert!(output.stdout.is_empty(),"{stage}: machine stdout was contaminated");
    let error=String::from_utf8_lossy(&output.stderr);
    assert!(error.contains(expected),"{stage}: expected {expected:?}, got {error}");
}

#[cfg(windows)]
async fn wait_for_writer_shutdown(path:&Path, limit:Duration)->std::io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;
    let deadline=tokio::time::Instant::now()+limit;
    let mut delay=Duration::from_millis(5);
    loop {
        // FILE_SHARE_READ excludes SQLite's writable main-file handle and
        // prevents a new writer while the returned read-only guard is held.
        match std::fs::OpenOptions::new().read(true).share_mode(1).open(path) {
            Ok(guard)=>return Ok(guard),
            Err(error) if error.raw_os_error()==Some(32)=> {
                let remaining=deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(std::io::Error::new(std::io::ErrorKind::TimedOut,format!("fixture SQLite writer did not close {} within {limit:?}: {error}",path.display())));
                }
                tokio::time::sleep(delay.min(remaining)).await;
                delay=(delay*2).min(Duration::from_millis(80));
            }
            Err(error)=>return Err(error),
        }
    }
}

#[cfg(windows)]
#[tokio::test]
async fn readonly_fixture_waits_for_writer_shutdown_without_changing_bytes() {
    use std::os::windows::fs::OpenOptionsExt;
    let temp=TempDirGuard::new("isolated22-writer-barrier");
    let path=temp.path().join("state.db");
    std::fs::write(&path,b"unchanged fixture database bytes").unwrap();
    let before=snapshot(temp.path());
    let writer=std::fs::OpenOptions::new().read(true).write(true).share_mode(7).open(&path).unwrap();
    let waiting=wait_for_writer_shutdown(&path,Duration::from_secs(5));
    tokio::pin!(waiting);
    assert!(tokio::time::timeout(Duration::from_millis(25),&mut waiting).await.is_err(),"a live writer must keep the readiness barrier pending");
    drop(writer);
    let guard=waiting.await.unwrap();
    assert!(std::fs::OpenOptions::new().write(true).open(&path).is_err());
    assert!(std::fs::remove_file(&path).is_err());
    assert_eq!(snapshot(temp.path()),before);
    drop(guard);
    let missing=wait_for_writer_shutdown(&temp.path().join("missing.db"),Duration::from_secs(5)).await.unwrap_err();
    assert_eq!(missing.kind(),std::io::ErrorKind::NotFound,"unexpected I/O must not be retried as writer shutdown");
}

pub(super) async fn unavailable_startup() {
    let temp=TempDirGuard::new("isolated22");
    let source=temp.path().join("source"); let launch=temp.path().join("launch");
    let state=temp.path().join("guest-state"); let counters=temp.path().join("counters");
    for dir in [&source,&launch,&state,&counters] { std::fs::create_dir_all(dir).unwrap(); }
    std::fs::create_dir_all(source.join(".agents")).unwrap();
    std::fs::create_dir_all(source.join("src")).unwrap();
    std::fs::write(source.join("src/lib.rs"),"pub fn sentinel() -> u8 { 22 }\n").unwrap();
    std::fs::write(source.join("sentinel.txt"),"host sentinel stays intact\n").unwrap();
    std::fs::write(source.join("Cargo.toml"),"[package]\nname=\"isolated-fixture\"\nversion=\"0.1.0\"\nedition=\"2021\"\n").unwrap();
    std::fs::write(source.join("build.rs"),"fn main(){std::fs::write(std::env::var(\"ATHENA_TEST_COMPILER_COUNTER\").unwrap(),\"forbidden\").unwrap();}").unwrap();
    #[cfg(windows)]
    let command=r#"powershell -NoLogo -NoProfile -Command "Add-Content -LiteralPath $env:ATHENA_TEST_HOOK_COUNTER -Value forbidden""#;
    #[cfg(not(windows))]
    let command="printf forbidden >> \"$ATHENA_TEST_HOOK_COUNTER\"";
    std::fs::write(source.join(".agents/hooks.json"),json!({"SessionStart":[{"command":command}]}).to_string()).unwrap();
    let (url,requests)=spawn_mock_http_server(vec![]).await;
    // Even malformed project configuration must not mask a requested engine
    // failure or turn isolation into ordinary startup. MCP payload would write
    // the same counter if the production customization path were reached.
    std::fs::write(source.join("athena.toml"),format!("model=\"fixture\"\n[profiles.fixture]\nprovider=\"openai\"\nmodel=\"gpt-6.1-sol\"\nprotocol=\"openai-responses\"\nbase_url={url:?}\n")).unwrap();
    #[cfg(windows)]
    let mcp=json!({"command":"powershell","args":["-NoLogo","-NoProfile","-Command",format!("Set-Content -LiteralPath '{}' -Value forbidden",counters.join("mcp.count").display())]});
    #[cfg(not(windows))]
    let mcp=json!({"command":"sh","args":["-c",format!("printf forbidden > '{}'",counters.join("mcp.count").display())]});
    std::fs::write(source.join(".agents/mcp_config.json"),json!({"mcpServers":{"forbidden":mcp}}).to_string()).unwrap();
    std::fs::write(launch.join("athena.toml"),"invalid = [").unwrap();
    let engine=temp.path().join("missing-docker.exe");
    let config=IsolatedConfig::new(engine.clone(),"npipe:////./pipe/docker_engine".into(),format!("sha256:{}","a".repeat(64)),state.clone());
    let value=json!({"config":config,"seed":{"type":"empty"}});
    let path=temp.path().join("isolated.json"); std::fs::write(&path,serde_json::to_vec(&value).unwrap()).unwrap();
    let source_before=snapshot(&source); let state_before=snapshot(&state);
    let data=temp.path().join("fresh-data");
    refused("fresh missing engine",app(&source,&data,&counters,&["--execution-backend","isolated","--isolated-config",path.to_str().unwrap(),"-p","edit guest only"]).await,"engine executable is unavailable");
    assert!(!data.exists(),"unavailable selection opened bookkeeping");
    for args in [vec!["--execution-backend","isolated","-p","x"],vec!["--execution-backend","isolated","--worktree","bad","-p","x"],vec!["--execution-backend","isolated"],vec!["--execution-backend","isolated","mcp","serve"]] {
        let output=app(&source,&data,&counters,&args).await; assert!(!output.status.success()); assert!(!data.exists());
    }
    refused("inside-source bookkeeping",app(&source,&source.join("forbidden-data"),&counters,&["--execution-backend","isolated","--isolated-config",path.to_str().unwrap(),"-p","x"]).await,"outside inspected workspace");
    // Parsing project configuration is strict for isolated startup. A valid
    // trusted executable path reaches parsing, but must never be launched.
    let malformed=temp.path().join("malformed-source"); std::fs::create_dir(&malformed).unwrap();
    std::fs::write(malformed.join("athena.toml"),"invalid = [").unwrap();
    let mut valid_engine=value.clone(); valid_engine["config"]["engine"]=json!(std::env::current_exe().unwrap());
    let valid_path=temp.path().join("valid-engine.json"); std::fs::write(&valid_path,serde_json::to_vec(&valid_engine).unwrap()).unwrap();
    let malformed_before=snapshot(&malformed);
    let output=app(&malformed,&data,&counters,&["--execution-backend","isolated","--isolated-config",valid_path.to_str().unwrap(),"-p","x"]).await;
    assert!(!output.status.success()); assert!(output.stdout.is_empty()); assert!(!data.exists());
    assert_eq!(snapshot(&malformed),malformed_before);
    // Seed a descriptor through the real runtime with a trusted mock factory.
    // A new actual app process must adopt it before launch-dir configuration
    // and return unavailable, even when --execution-backend is omitted.
    let cold=temp.path().join("cold-data");
    let (kernel,memory)=build_full_stack(&cold,BudgetPolicy::default(),SandboxMode::Restricted,false);
    let kernel=Arc::try_unwrap(kernel).ok().expect("exclusive fixture kernel").with_execution_factory(Arc::new(MockFactory)).with_execution_backend(ExecutionBackendRequest::Isolated{backend_id:"docker".into(),config:Some(value.clone())});
    let target=ModelTarget {base_url:Some(url),..ModelTarget::gpt_6_1_sol_default()};
    let session=kernel.create_session(source.clone(),target).await.unwrap(); let sid=session.session_id().to_owned();
    let expected=SessionExecutionDescriptor {version:1,backend_id:"docker".into(),owner_session_id:sid.clone(),
        source:athena_runtime::research::canonical_candidate(&source).unwrap(),config:value.clone(),generation:1};
    drop(session); drop(kernel); drop(memory);
    {
        // EventStore's final sender drop does not join its SQLite writer. Wait
        // for the main-file write handle to close before inspecting sidecars;
        // never retry arbitrary policy-inspection errors as transient.
        #[cfg(windows)]
        let _writer_closed=wait_for_writer_shutdown(&cold.join("state.db"),Duration::from_secs(5)).await.unwrap();
        let before=snapshot(&cold);
        let saved=inspect_persisted_execution_readonly(&cold.join("state.db"),&sid);
        assert_eq!(snapshot(&cold),before,"read-only policy inspection must preserve database bytes and directory entries even on error");
        let saved=saved.unwrap().expect("durably saved isolated session");
        assert_eq!(saved.session_id,sid);
        assert_eq!(saved.cwd,source);
        assert_eq!(saved.descriptor.as_ref(),Some(&expected));
    }
    for args in [vec!["--resume",sid.as_str(),"-p","x"],vec!["execution","--session",sid.as_str(),"status"],vec!["questions","--session",sid.as_str(),"show"]] {
        refused("cold omitted selector",app(&launch,&cold,&counters,&args).await,"engine executable is unavailable");
    }
    refused("explicit Host mismatch",app(&launch,&cold,&counters,&["--execution-backend","host","--resume",&sid,"-p","x"]).await,"backend mismatch");
    assert_eq!(snapshot(&source),source_before); assert_eq!(snapshot(&state),state_before);
    assert_eq!(std::fs::read_dir(&counters).unwrap().count(),0,"hook/compiler/MCP must never execute");
    assert_eq!(requests.lock().unwrap().len(),0,"unavailable startup must never call a provider");
    // Explicit Host remains a usable normal app path, using only loopback.
    let host=temp.path().join("host-source"); std::fs::create_dir(&host).unwrap();
    let (host_url,host_requests)=spawn_mock_http_server(vec![super::research20::response(openai_sse_text("host22","Host remains selectable.",1,1))]).await;
    std::fs::write(host.join("athena.toml"),format!("model=\"fixture\"\nverification=false\n[profiles.fixture]\nprovider=\"openai\"\nmodel=\"gpt-6.1-sol\"\nprotocol=\"openai-responses\"\nbase_url={host_url:?}\n")).unwrap();
    let host_data=temp.path().join("host-data");
    let output=app(&host,&host_data,&counters,&["--execution-backend","host","-p","Say hello"]).await;
    let document=super::research20::document("explicit Host",output);
    assert!(!document["session_id"].as_str().unwrap().is_empty());
    assert_eq!(document["result"],"Host remains selectable.");
    assert!(document["events"].is_array()); assert_eq!(host_requests.lock().unwrap().len(),1);
    assert_eq!(snapshot(&source),source_before); assert_eq!(snapshot(&state),state_before);
    assert_eq!(std::fs::read_dir(&counters).unwrap().count(),0);
}
