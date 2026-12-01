use super::*;
use athena_contract::{ApprovalDecision, ApprovalGate, ApprovalRequest, SandboxMode};
use std::{collections::HashMap, sync::Mutex as StdMutex};

#[derive(Default)]
struct MockState {
    calls: Vec<Vec<String>>,
    volumes: HashMap<String, Value>,
    archives: HashMap<String, Vec<u8>>,
    containers: HashMap<String, Value>,
    fail_start_after_effect: bool,
    fail_import: bool,
    fail_volume_after_effect: bool,
    refuse_kill: bool,
    oversized_logs: bool,
    refuse_remove: bool,
}
#[derive(Default)]
struct MockEngine(StdMutex<MockState>);
fn ok(stdout: Vec<u8>) -> Result<Reply> {
    Ok(Reply {
        code: Some(0),
        stdout,
        stderr: vec![],
        stdout_complete: true,
        stderr_complete: true,
    })
}
fn absent() -> Result<Reply> {
    Ok(Reply {
        code: Some(1),
        stdout: vec![],
        stderr: b"resource missing".to_vec(),
        stdout_complete: true,
        stderr_complete: true,
    })
}
fn arg<'a>(args: &'a [String], key: &str) -> &'a str {
    args.iter()
        .position(|a| a == key)
        .and_then(|i| args.get(i + 1))
        .unwrap()
}
fn labels(args: &[String]) -> Value {
    let mut out = serde_json::Map::new();
    for pair in args.windows(2) {
        if pair[0] == "--label" {
            let (k, v) = pair[1].split_once('=').unwrap();
            out.insert(k.into(), v.into());
        }
    }
    out.into()
}
fn test_archive(text: &str) -> Vec<u8> {
    archive::encode(&[archive::Entry {
        name: "note.txt".into(),
        bytes: text.as_bytes().to_vec(),
        directory: false,
        executable: false,
    }])
    .unwrap()
}
fn note(bytes: &[u8]) -> String {
    let mut offset = 0;
    while offset + 512 <= bytes.len() {
        let h = &bytes[offset..offset + 512];
        if h.iter().all(|b| *b == 0) {
            break;
        }
        let name = std::str::from_utf8(&h[..100])
            .unwrap()
            .trim_end_matches('\0');
        let size = usize::from_str_radix(
            std::str::from_utf8(&h[124..136])
                .unwrap()
                .trim_matches(['\0', ' ']),
            8,
        )
        .unwrap();
        offset += 512;
        if name == "note.txt" {
            return String::from_utf8(bytes[offset..offset + size].to_vec()).unwrap();
        }
        offset = (offset + size).div_ceil(512) * 512;
    }
    String::new()
}
#[async_trait]
impl Engine for MockEngine {
    fn evidence(&self) -> &'static str {
        "mock_engine"
    }
    async fn invoke(&self, args: Vec<String>, input: Option<Vec<u8>>, _: usize) -> Result<Reply> {
        let mut s = self.0.lock().unwrap();
        s.calls.push(args.clone());
        match args[0].as_str(){
            "info"=>ok(serde_json::to_vec(&json!({"OSType":"linux"})).unwrap()),
            "image"=>ok(serde_json::to_vec(&json!([{"Id":args[2],"Os":"linux","Config":{"User":"1000:1000","WorkingDir":"/workspace","Volumes":null}}])).unwrap()),
            "volume" if args[1]=="create"=>{let name=args.last().unwrap().clone();let value=json!({"Name":name,"Driver":"local","Labels":labels(&args)});s.volumes.insert(name.clone(),value);s.archives.insert(name.clone(),archive::encode(&[]).unwrap());if s.fail_volume_after_effect{s.fail_volume_after_effect=false;return Err(IsolatedError::ProcessUnknown("mock lost volume creation receipt".into()));}ok(name.into_bytes())},
            "volume" if args[1]=="rm"=>{if s.refuse_remove{return absent();}let name=&args[2];s.volumes.remove(name);s.archives.remove(name);ok(vec![])},
            "volume"=>match s.volumes.get(&args[2]){Some(v)=>ok(serde_json::to_vec(&json!([v])).unwrap()),None=>absent()},
            "create"=>{
                let name=arg(&args,"--name").to_owned();let mount=arg(&args,"--mount");let volume=mount.split(',').find_map(|s|s.strip_prefix("src=")).unwrap();
                let memory=arg(&args,"--memory").trim_end_matches('m').parse::<u64>().unwrap()*1024*1024;
                let cpus=(arg(&args,"--cpus").parse::<f64>().unwrap()*1_000_000_000.) as u64;
                let v=json!({"Name":name,"Config":{"Labels":labels(&args),"User":arg(&args,"--user"),"Image":args[args.len()-3],"WorkingDir":arg(&args,"--workdir"),"Cmd":["-c",args.last().unwrap()]},
                    "HostConfig":{"NetworkMode":arg(&args,"--network"),"ReadonlyRootfs":args.contains(&"--read-only".into()),"Privileged":false,"IpcMode":arg(&args,"--ipc"),
                    "PidsLimit":arg(&args,"--pids-limit").parse::<u64>().unwrap(),"Memory":memory,"MemorySwap":memory,"NanoCpus":cpus,"CapDrop":[arg(&args,"--cap-drop")],"SecurityOpt":[arg(&args,"--security-opt")],"Binds":null,"Devices":null,"DeviceRequests":null,"PidMode":"","UTSMode":"","Tmpfs":{"/tmp":arg(&args,"--tmpfs").strip_prefix("/tmp:").unwrap()}},
                    "Mounts":[{"Type":"volume","Name":volume,"Destination":"/workspace","RW":true}],"State":{"Status":"created","Running":false,"ExitCode":0},"mock_stdout":""});
                s.containers.insert(name.clone(),v);ok(name.into_bytes())
            }
            "inspect"=>match s.containers.get(args.last().unwrap()){Some(v)=>ok(serde_json::to_vec(&json!([v])).unwrap()),None=>absent()},
            "cp"=>{
                if args.contains(&"-a".into()){assert_eq!(args[2],"-");if s.fail_import{s.fail_import=false;return Err(IsolatedError::ProcessUnknown("mock interruption during import".into()));}
                    let name=args.last().unwrap().split(':').next().unwrap();let volume=s.containers[name]["Mounts"][0]["Name"].as_str().unwrap().to_owned();s.archives.insert(volume,input.unwrap());ok(vec![])
                }else{let name=args[1].split(':').next().unwrap();let volume=s.containers[name]["Mounts"][0]["Name"].as_str().unwrap();ok(s.archives[volume].clone())}
            }
            "start"=>{
                let name=&args[1];let command=s.containers[name]["Config"]["Cmd"][1].as_str().unwrap().to_owned();let volume=s.containers[name]["Mounts"][0]["Name"].as_str().unwrap().to_owned();
                let running=command=="sleep 30";
                let stdout=if command=="cat note.txt"{note(&s.archives[&volume])}else if command.contains("printf PASS"){"PASS".into()}else{String::new()};
                if command.starts_with("printf changed > note.txt"){s.archives.insert(volume,test_archive("changed"));}
                let code=if command.ends_with("exit 7"){7}else{0};
                let container=s.containers.get_mut(name).unwrap();container["State"]=json!({"Status":if running{"running"}else{"exited"},"Running":running,"ExitCode":code});container["mock_stdout"]=stdout.into();
                if s.fail_start_after_effect{s.fail_start_after_effect=false;return Err(IsolatedError::ProcessUnknown("mock lost start response after effect".into()));}ok(name.as_bytes().to_vec())
            }
            "kill"=>{if s.refuse_kill{return absent();}let name=args.last().unwrap();let Some(v)=s.containers.get_mut(name)else{return absent();};v["State"]=json!({"Status":"exited","Running":false,"ExitCode":137});ok(vec![])},
            "rm"=>{if s.refuse_remove{return absent();}s.containers.remove(&args[1]);ok(vec![])},
            "logs"=>if s.oversized_logs {Ok(Reply{code:Some(0),stdout:vec![b'x';128*1024],stderr:vec![b'e';64*1024],stdout_complete:false,stderr_complete:false})}else{match s.containers.get(&args[1]){Some(v)=>ok(v["mock_stdout"].as_str().unwrap().as_bytes().to_vec()),None=>absent()}},
            _=>panic!("unexpected mock engine operation: {args:?}"),
        }
    }
}
struct Allow;
#[async_trait]
impl ApprovalGate for Allow {
    async fn request_approval(
        &self,
        _: ApprovalRequest,
    ) -> std::result::Result<ApprovalDecision, AthenaError> {
        Ok(ApprovalDecision::AllowOnce)
    }
}
struct Fixture {
    _temp: tempfile::TempDir,
    source: PathBuf,
    config: IsolatedConfig,
    engine: Arc<MockEngine>,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let state = temp.path().join("state");
        std::fs::create_dir(&source).unwrap();
        std::fs::create_dir(&state).unwrap();
        std::fs::write(source.join("note.txt"), "original").unwrap();
        std::fs::write(source.join("host-sentinel"), "HOST").unwrap();
        let exe = temp.path().join("docker.exe");
        std::fs::write(&exe, []).unwrap();
        let config = IsolatedConfig::new(
            exe,
            "npipe:////./pipe/docker_engine".into(),
            format!("sha256:{}", "a".repeat(64)),
            state,
        );
        Self {
            _temp: temp,
            source,
            config,
            engine: Arc::new(MockEngine::default()),
        }
    }
    async fn open(&self, owner: &str) -> Arc<IsolatedWorkspace> {
        let source = self.source.canonicalize().unwrap();
        let dir = state_path(&self.config, owner, Some(&source)).unwrap();
        let lock = acquire(&dir, true).unwrap();
        IsolatedBackend::initialize(
            self.config.clone(),
            owner,
            source,
            SeedPolicy::Selected(vec!["note.txt".into()]),
            dir,
            lock,
            self.engine.clone(),
        )
        .await
        .unwrap()
    }
    async fn reopen(&self, owner: &str) -> Arc<IsolatedWorkspace> {
        let dir = state_path(&self.config, owner, None).unwrap();
        let lock = acquire(&dir, false).unwrap();
        IsolatedBackend::reconnect_with(self.config.clone(), owner, dir, lock, self.engine.clone())
            .await
            .unwrap()
    }
    fn ctx(&self, owner: &str) -> ToolExecutionContext {
        ToolExecutionContext {
            session_id: owner.into(),
            cwd: self.source.clone(),
            worktree_path: None,
            sandbox_mode: SandboxMode::Bypass,
            edit_strategy: EditStrategy::Hashline,
            approval_gate: Arc::new(Allow),
        }
    }
    fn count(&self, command: &str) -> usize {
        self.engine
            .0
            .lock()
            .unwrap()
            .calls
            .iter()
            .filter(|a| a[0] == command)
            .count()
    }
    fn unchanged(&self) {
        assert_eq!(
            std::fs::read_to_string(self.source.join("host-sentinel")).unwrap(),
            "HOST"
        );
        assert_eq!(
            std::fs::read_to_string(self.source.join("note.txt")).unwrap(),
            "original"
        );
    }
}
async fn call(
    w: &Arc<IsolatedWorkspace>,
    f: &Fixture,
    name: &str,
    args: Value,
    owner: &str,
) -> std::result::Result<ToolOutput, AthenaError> {
    w.toolset()
        .tools_for_strategy(EditStrategy::Hashline)
        .into_iter()
        .find(|t| t.schema().name == name)
        .unwrap()
        .execute(args, &f.ctx(owner))
        .await
}

#[tokio::test]
async fn mock_guest_receipt_distinguishes_actual_exit_and_preserves_host_source() {
    for exit in [7, 0] {
        let f = Fixture::new();
        let w = f.open("s").await;
        let result = call(
            &w,
            &f,
            "shell",
            json!({"command":format!("printf changed > note.txt; printf PASS; exit {exit}")}),
            "s",
        )
        .await
        .unwrap();
        assert_eq!(result.metadata["exit_code"], exit);
        assert_eq!(result.metadata["stdout"], "PASS");
        assert_eq!(result.is_error, exit != 0);
        assert_eq!(result.metadata["evidence"], "mock_engine");
        assert_eq!(
            call(&w, &f, "shell", json!({"command":"cat note.txt"}), "s")
                .await
                .unwrap()
                .metadata["stdout"],
            "changed"
        );
        f.unchanged();
        let tools = w.toolset();
        assert_eq!(
            tools
                .tools_for_strategy(EditStrategy::Hashline)
                .iter()
                .map(|t| t.schema().name)
                .collect::<Vec<_>>(),
            ["shell", "shell_output", "shell_kill"]
        );
        assert!(tools.research_tools().is_empty());
        assert!(tools.generate_repo_map(&f.source).await.is_err());
        assert!(tools.collect_diagnostics(&f.source, &[]).await.is_err());
        for args in &f.engine.0.lock().unwrap().calls {
            if args[0] == "create" {
                assert_eq!(arg(args, "--network"), "none");
                assert_eq!(arg(args, "--pull"), "never");
                assert_eq!(arg(args, "--entrypoint"), "/bin/sh");
                assert!(arg(args, "--mount").starts_with("type=volume,"));
                assert!(!args
                    .iter()
                    .any(|a| a.contains("type=bind") || a == "--privileged" || a == "--env"));
            }
        }
    }
}
#[tokio::test]
async fn ownership_lock_forged_ids_and_host_cwd_fail_before_engine_access() {
    let f = Fixture::new();
    let w = f.open("owner").await;
    let dir = state_path(&f.config, "owner", None).unwrap();
    assert!(matches!(acquire(&dir, false), Err(IsolatedError::Busy(_))));
    let n = f.engine.0.lock().unwrap().calls.len();
    assert!(
        call(&w, &f, "shell", json!({"command":"printf PASS"}), "other")
            .await
            .is_err()
    );
    assert!(call(
        &w,
        &f,
        "shell_output",
        json!({"task_id":"guessed"}),
        "owner"
    )
    .await
    .is_err());
    assert!(call(
        &w,
        &f,
        "shell",
        json!({"command":"printf PASS","cwd":"../outside"}),
        "owner"
    )
    .await
    .is_err());
    assert_eq!(f.engine.0.lock().unwrap().calls.len(), n);
    let other = f.open("other").await;
    assert_ne!(
        w.manifest.lock().await.active_volume,
        other.manifest.lock().await.active_volume
    );
    f.unchanged();
}
#[tokio::test]
async fn background_stop_is_idempotent_and_reconnect_never_replays() {
    let f = Fixture::new();
    let w = f.open("s").await;
    let result = call(
        &w,
        &f,
        "shell",
        json!({"command":"sleep 30","background":true}),
        "s",
    )
    .await
    .unwrap();
    let id = result.metadata["task_id"].as_str().unwrap().to_owned();
    let starts = f.count("start");
    drop(w);
    let w = f.reopen("s").await;
    assert_eq!(f.count("start"), starts);
    assert!(matches!(
        w.recovery_report().await.process_recovery[0].recovery,
        ProcessRecovery::Running
    ));
    for _ in 0..2 {
        assert_eq!(
            call(&w, &f, "shell_kill", json!({"task_id":id}), "s")
                .await
                .unwrap()
                .metadata["exit_code"],
            137
        );
    }
    assert_eq!(f.count("kill"), 1);
    assert_eq!(f.count("start"), starts);
    f.unchanged();
}
#[tokio::test]
async fn lost_start_receipt_is_inspected_not_reexecuted_after_reopen() {
    let f = Fixture::new();
    let w = f.open("s").await;
    f.engine.0.lock().unwrap().fail_start_after_effect = true;
    assert!(call(&w, &f, "shell", json!({"command":"sleep 30"}), "s")
        .await
        .is_err());
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let r = w.recovery_report().await;
            if r.process_recovery[0].cancellation_requested
                && matches!(
                    r.process_recovery[0].recovery,
                    ProcessRecovery::Exited { exit_code: 137 }
                )
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let starts = f.count("start");
    drop(w);
    let w = f.reopen("s").await;
    assert_eq!(f.count("start"), starts);
    assert!(matches!(
        w.recovery_report().await.process_recovery[0].recovery,
        ProcessRecovery::Exited { exit_code: 137 }
    ));
}
#[tokio::test]
async fn timeout_requires_guest_terminal_proof_and_failed_stop_stays_unknown() {
    let f = Fixture::new();
    let w = f.open("s").await;
    let out = call(
        &w,
        &f,
        "shell",
        json!({"command":"sleep 30","timeout_ms":1}),
        "s",
    )
    .await
    .unwrap();
    assert_eq!(out.metadata["timed_out"], true);
    assert!(out.is_error);
    assert_eq!(out.metadata["exit_code"], 137);
    f.engine.0.lock().unwrap().refuse_kill = true;
    assert!(call(
        &w,
        &f,
        "shell",
        json!({"command":"sleep 30","timeout_ms":1}),
        "s"
    )
    .await
    .is_err());
    let report = w.stop_all().await;
    assert!(matches!(
        report.process_recovery[1].recovery,
        ProcessRecovery::Unknown { .. }
    ));
    assert!(w.snapshot("unsafe").await.is_err());
    f.unchanged();
}
#[tokio::test]
async fn restore_uses_new_generation_stales_handles_and_recovers_after_interruption() {
    let f = Fixture::new();
    let w = f.open("s").await;
    let snapshot = w.snapshot("before").await.unwrap();
    let out = call(
        &w,
        &f,
        "shell",
        json!({"command":"printf changed > note.txt; printf PASS; exit 0"}),
        "s",
    )
    .await
    .unwrap();
    let old_id = out.metadata["task_id"].as_str().unwrap().to_owned();
    f.engine.0.lock().unwrap().fail_import = true;
    assert!(w.restore(&snapshot).await.is_err());
    assert!(matches!(
        w.recovery_report().await.filesystem_recovery,
        FilesystemRecovery::Restoring { .. }
    ));
    let copies = f.count("cp");
    let starts = f.count("start");
    drop(w);
    let w = f.reopen("s").await;
    assert_eq!(f.count("cp"), copies);
    assert_eq!(f.count("start"), starts);
    assert!(
        call(&w, &f, "shell", json!({"command":"cat note.txt"}), "s")
            .await
            .is_err()
    );
    let restored = w.restore(&snapshot).await.unwrap();
    assert_eq!(restored.generation, 2);
    assert!(matches!(
        restored.filesystem_recovery,
        FilesystemRecovery::Restored { .. }
    ));
    let n = f.engine.0.lock().unwrap().calls.len();
    assert!(call(&w, &f, "shell_output", json!({"task_id":old_id}), "s")
        .await
        .unwrap_err()
        .to_string()
        .contains("stale"));
    assert_eq!(f.engine.0.lock().unwrap().calls.len(), n);
    assert_eq!(
        call(&w, &f, "shell", json!({"command":"cat note.txt"}), "s")
            .await
            .unwrap()
            .metadata["stdout"],
        "original"
    );
    f.unchanged();
}
#[tokio::test]
async fn corrupt_snapshot_and_foreign_container_are_rejected_without_start() {
    let f = Fixture::new();
    let w = f.open("s").await;
    let id = w.snapshot("before").await.unwrap();
    std::fs::write(w.directory.join(format!("{id}.tar")), b"bad").unwrap();
    let n = f.engine.0.lock().unwrap().calls.len();
    assert!(w.restore(&id).await.is_err());
    assert_eq!(f.engine.0.lock().unwrap().calls.len(), n);
    let out = call(
        &w,
        &f,
        "shell",
        json!({"command":"sleep 30","background":true}),
        "s",
    )
    .await
    .unwrap();
    let resource = w
        .manifest
        .lock()
        .await
        .tasks
        .last()
        .unwrap()
        .resource
        .clone();
    f.engine
        .0
        .lock()
        .unwrap()
        .containers
        .get_mut(&resource)
        .unwrap()["Config"]["Labels"][LABEL_OWNER] = "foreign".into();
    let kills = f.count("kill");
    let logs = f.count("logs");
    assert!(call(
        &w,
        &f,
        "shell_kill",
        json!({"task_id":out.metadata["task_id"]}),
        "s"
    )
    .await
    .is_err());
    assert_eq!(f.count("kill"), kills);
    assert_eq!(f.count("logs"), logs);
}
#[tokio::test]
async fn requested_unavailable_backend_never_falls_back_to_host() {
    let f = Fixture::new();
    let mut config = f.config.clone();
    config.engine = f.source.join("missing-engine.exe");
    assert!(matches!(
        IsolatedBackend::open(config, "s", &f.source, SeedPolicy::Empty).await,
        Err(IsolatedError::Unavailable(_))
    ));
    f.unchanged();
    assert_eq!(f.count("start"), 0);
    let mut config = f.config.clone();
    config.state_dir = f.source.clone();
    assert!(
        IsolatedBackend::open(config, "t", &f.source, SeedPolicy::Empty)
            .await
            .is_err()
    );
    f.unchanged();
}

#[test]
fn seed_is_explicit_and_rejects_secret_control_hardlink_and_traversal_paths() {
    let f = Fixture::new();
    let empty = archive::seed(&f.source, &SeedPolicy::Empty).unwrap();
    assert_eq!(note(&empty), "");
    assert_eq!(
        note(&archive::seed(&f.source, &SeedPolicy::Selected(vec!["note.txt".into()])).unwrap()),
        "original"
    );
    for path in [
        ".env",
        ".env.local",
        ".git/config",
        "secrets/key.txt",
        "../note.txt",
        "/note.txt",
        "a/./b",
        "C:note.txt",
        "a\\b",
    ] {
        assert!(
            archive::seed(&f.source, &SeedPolicy::Selected(vec![path.into()])).is_err(),
            "{path}"
        );
    }
    std::fs::hard_link(f.source.join("note.txt"), f.source.join("alias.txt")).unwrap();
    assert!(archive::seed(&f.source, &SeedPolicy::Selected(vec!["note.txt".into()])).is_err());
    assert!(archive::seed(&f.source, &SeedPolicy::Selected(vec!["alias.txt".into()])).is_err());
}
fn checksum(bytes: &mut [u8]) {
    bytes[148..156].fill(b' ');
    let sum: usize = bytes[..512].iter().map(|b| *b as usize).sum();
    bytes[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
}
#[tokio::test]
async fn partial_output_preserves_both_actual_exit_statuses() {
    for exit in [0, 7] {
        let f = Fixture::new();
        let w = f.open("s").await;
        f.engine.0.lock().unwrap().oversized_logs = true;
        let out = call(
            &w,
            &f,
            "shell",
            json!({"command":format!("printf PASS; exit {exit}")}),
            "s",
        )
        .await
        .unwrap();
        assert_eq!(out.metadata["exit_code"], exit);
        assert_eq!(out.metadata["timed_out"], false);
        assert_eq!(out.metadata["stdout_complete"], false);
        assert_eq!(out.metadata["stderr_complete"], false);
        assert_eq!(out.metadata["output_complete"], false);
        assert_eq!(out.metadata["stdout"].as_str().unwrap().len(), 128 * 1024);
        assert_eq!(out.metadata["stderr"].as_str().unwrap().len(), 64 * 1024);
        assert_eq!(out.is_error, exit != 0);
        f.unchanged();
    }
}
#[tokio::test]
async fn dropping_foreground_future_requests_owned_stop_and_reports_failed_proof() {
    for refuse in [false, true] {
        let f = Fixture::new();
        let w = f.open("s").await;
        f.engine.0.lock().unwrap().refuse_kill = refuse;
        let ctx = f.ctx("s");
        let tool = w
            .toolset()
            .tools_for_strategy(EditStrategy::Hashline)
            .remove(0);
        let task =
            tokio::spawn(async move { tool.execute(json!({"command":"sleep 30"}), &ctx).await });
        tokio::time::timeout(Duration::from_secs(3), async {
            while f.count("start") == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let r = w.recovery_report().await;
                let settled = if refuse {
                    matches!(r.process_recovery[0].recovery, ProcessRecovery::Unknown { .. })
                } else {
                    matches!(
                        r.process_recovery[0].recovery,
                        ProcessRecovery::Exited { exit_code: 137 }
                    )
                };
                if r.process_recovery[0].cancellation_requested && f.count("kill") > 0 && settled {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(w.directory.read_dir().unwrap().any(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("cancel-")));
        let starts = f.count("start");
        drop(w);
        let w = f.reopen("s").await;
        assert_eq!(f.count("start"), starts);
        assert!(w.recovery_report().await.process_recovery[0].cancellation_requested);
        f.unchanged();
    }
}
#[tokio::test]
async fn background_deadline_and_durable_dispatch_ambiguity_do_not_replay() {
    let f = Fixture::new();
    let w = f.open("s").await;
    call(
        &w,
        &f,
        "shell",
        json!({"command":"sleep 30","background":true,"timeout_ms":10}),
        "s",
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let r = w.recovery_report().await;
            if r.process_recovery[0].timed_out
                && matches!(
                    r.process_recovery[0].recovery,
                    ProcessRecovery::Exited { exit_code: 137 }
                )
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Model a hard crash after durable start intent but before any start receipt.
    // It is not a normal future drop, which deliberately requests cancellation.
    {
        let mut m = w.manifest.lock().await;
        let v = m.active_volume.clone();
        let g = m.generation;
        let i = w
            .new_task(&mut m, &v, g, "sleep 30", "/workspace", false)
            .await
            .unwrap();
        m.tasks[i].launch_requested = true;
        m.tasks[i].deadline_ms = Some(chrono::Utc::now().timestamp_millis() + 60_000);
        m.tasks[i].state = ProcessRecovery::Intent;
        persist(&w.directory, &m).unwrap();
    }
    let starts = f.count("start");
    drop(w);
    let w = f.reopen("s").await;
    assert_eq!(f.count("start"), starts);
    assert!(matches!(
        w.recovery_report().await.process_recovery[1].recovery,
        ProcessRecovery::Unknown { .. }
    ));
    assert!(w.snapshot("uncertain").await.is_err());
}
#[tokio::test]
async fn corrupted_nested_manifest_is_rejected_before_any_engine_call() {
    let f = Fixture::new();
    let w = f.open("s").await;
    w.snapshot("s").await.unwrap();
    call(&w, &f, "shell", json!({"command":"printf PASS"}), "s")
        .await
        .unwrap();
    let dir = w.directory.clone();
    drop(w);
    let original: Value =
        serde_json::from_slice(&std::fs::read(dir.join("manifest.json")).unwrap()).unwrap();
    let changes = [
        ("/snapshots/0/id", json!("../../outside")),
        ("/snapshots/0/sha256", json!("bad")),
        ("/tasks/1/resource", json!("foreign-container")),
        ("/tasks/1/volume", json!("foreign-volume")),
        ("/tasks/1/generation", json!(99)),
        ("/tasks/1/deadline_ms", json!(-1)),
        ("/tasks/1/cwd", json!("/workspace/../host")),
        ("/generation", json!(0)),
        ("/filesystem", json!({"state":"ready","ignored":true})),
    ];
    for (path, value) in changes {
        let mut invalid = original.clone();
        *invalid.pointer_mut(path).unwrap() = value;
        std::fs::write(
            dir.join("manifest.json"),
            serde_json::to_vec(&invalid).unwrap(),
        )
        .unwrap();
        let before = f.engine.0.lock().unwrap().calls.len();
        let lock = acquire(&dir, false).unwrap();
        assert!(
            IsolatedBackend::reconnect_with(
                f.config.clone(),
                "s",
                dir.clone(),
                lock,
                f.engine.clone()
            )
            .await
            .is_err(),
            "{path}"
        );
        assert_eq!(f.engine.0.lock().unwrap().calls.len(), before, "{path}");
    }
}
#[tokio::test]
async fn restore_create_import_and_pre_swap_interruptions_preserve_truth_and_volume_identity() {
    for phase in ["create", "import", "before_swap"] {
        let f = Fixture::new();
        let w = f.open("s").await;
        let snapshot = w.snapshot("original").await.unwrap();
        call(
            &w,
            &f,
            "shell",
            json!({"command":"printf changed > note.txt; exit 0"}),
            "s",
        )
        .await
        .unwrap();
        if phase == "before_swap" {
            let bytes = std::fs::read(w.directory.join(format!("{snapshot}.tar"))).unwrap();
            let mut m = w.manifest.lock().await;
            w.require_quiescent(&mut m).await.unwrap();
            let volume = format!("athena-v-{}-{}", m.token, Uuid::new_v4().simple());
            m.volumes.push(VolumeRecord {
                name: volume.clone(),
                generation: 2,
            });
            m.filesystem = FilesystemRecovery::Restoring {
                snapshot_id: snapshot.clone(),
                candidate_volume: volume.clone(),
                next_generation: 2,
            };
            persist(&w.directory, &m).unwrap();
            w.create_volume(&m, &volume, 2).await.unwrap();
            w.import(&mut m, &volume, 2, bytes).await.unwrap();
        } else {
            {
                let mut s = f.engine.0.lock().unwrap();
                if phase == "create" {
                    s.fail_volume_after_effect = true;
                } else {
                    s.fail_import = true;
                }
            }
            assert!(w.restore(&snapshot).await.is_err());
        }
        assert_eq!(w.recovery_report().await.generation, 1);
        assert!(matches!(
            w.recovery_report().await.filesystem_recovery,
            FilesystemRecovery::Restoring { .. }
        ));
        let copies = f.count("cp");
        let creates = f.count("create");
        let starts = f.count("start");
        drop(w);
        let w = f.reopen("s").await;
        assert_eq!(f.count("cp"), copies);
        assert_eq!(f.count("create"), creates);
        assert_eq!(f.count("start"), starts);
        w.restore(&snapshot).await.unwrap();
        let m = w.manifest.lock().await;
        assert_eq!(m.generation, 2);
        assert!(m.volumes.iter().filter(|v| v.generation == 2).count() >= 2);
        let candidate = m.active_volume.clone();
        let imported = m.tasks.iter().rev().find(|t| t.maintenance).unwrap();
        assert_eq!(imported.volume, candidate);
        drop(m);
        assert_eq!(
            call(&w, &f, "shell", json!({"command":"cat note.txt"}), "s")
                .await
                .unwrap()
                .metadata["stdout"],
            "original"
        );
        f.unchanged();
    }
}
#[tokio::test]
async fn explicit_cleanup_reports_retained_failed_and_removed_resources() {
    let f = Fixture::new();
    let w = f.open("s").await;
    call(
        &w,
        &f,
        "shell",
        json!({"command":"sleep 30","background":true}),
        "s",
    )
    .await
    .unwrap();
    f.engine.0.lock().unwrap().refuse_remove = true;
    let failed = w.cleanup().await.unwrap();
    assert!(failed.cleanup_requested);
    assert!(!failed.cleanup_failures.is_empty());
    assert!(!failed.retained_containers.is_empty());
    assert!(!failed.retained_volumes.is_empty());
    assert!(matches!(
        failed.process_recovery[0].recovery,
        ProcessRecovery::Exited { exit_code: 137 }
    ));
    f.engine.0.lock().unwrap().refuse_remove = false;
    let clean = w.cleanup().await.unwrap();
    assert!(clean.retained_containers.is_empty());
    assert!(clean.retained_volumes.is_empty());
    assert!(clean.cleanup_failures.is_empty());
    let removes = f.count("rm");
    let clean = w.cleanup().await.unwrap();
    assert!(clean.retained_containers.is_empty());
    assert_eq!(f.count("rm"), removes);
    assert!(call(&w, &f, "shell", json!({"command":"printf PASS"}), "s")
        .await
        .is_err());
    f.unchanged();
}
#[test]
fn archive_rejects_guest_links_duplicate_paths_traversal_and_dangling_pax() {
    let original = test_archive("original");
    assert_eq!(archive::normalize(&original).unwrap(), original);
    for kind in *b"12346L" {
        let mut bytes = original.clone();
        bytes[156] = kind;
        checksum(&mut bytes);
        assert!(archive::normalize(&bytes).is_err());
    }
    let mut traversal = original.clone();
    traversal[..100].fill(0);
    traversal[..7].copy_from_slice(b"../oops");
    checksum(&mut traversal);
    assert!(archive::normalize(&traversal).is_err());
    let duplicate = archive::encode(&[
        archive::Entry {
            name: "a".into(),
            bytes: vec![],
            directory: false,
            executable: false,
        },
        archive::Entry {
            name: "A".into(),
            bytes: vec![],
            directory: false,
            executable: false,
        },
    ])
    .unwrap();
    assert!(archive::normalize(&duplicate).is_err());
    let mut pax = archive::encode(&[archive::Entry {
        name: "metadata".into(),
        bytes: b"17 path=note.txt\n".to_vec(),
        directory: false,
        executable: false,
    }])
    .unwrap();
    pax[156] = b'x';
    checksum(&mut pax);
    assert!(archive::normalize(&pax)
        .unwrap_err()
        .to_string()
        .contains("dangling pax"));
    let mut corrupt = original.clone();
    corrupt[0] ^= 1;
    assert!(archive::normalize(&corrupt).is_err());
    assert!(archive::normalize(&original[..original.len() - 1]).is_err());
}
