//! Offline production app entry checks. The provider is loopback scripted SSE;
//! the positive diagnostic control runs the installed Rust compiler, not a model.
use super::*;
use serde_json::{json, Value};

pub(super) fn snapshot(root:&Path)->BTreeMap<PathBuf,Vec<u8>> {
    fn visit(root:&Path,path:&Path,out:&mut BTreeMap<PathBuf,Vec<u8>>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry=entry.unwrap(); let path=entry.path();
            let kind=entry.file_type().unwrap();
            let relative=path.strip_prefix(root).unwrap().to_owned();
            if kind.is_dir() { out.insert(relative,vec![]); visit(root,&path,out); }
            else { assert!(kind.is_file(),"fixture has unexpected alias"); out.insert(relative,std::fs::read(path).unwrap()); }
        }
    }
    let mut out=BTreeMap::new(); visit(root,root,&mut out); out
}

fn fixture(root:&Path,url:&str) {
    for dir in ["src",".agents",".cargo",".git",".hidden"] { std::fs::create_dir_all(root.join(dir)).unwrap(); }
    std::fs::write(root.join(".hidden/secret.txt"),"preserve hidden bytes\n").unwrap();
    std::fs::write(root.join("src/lib.rs"),"pub fn answer() -> u8 { 42 }\n").unwrap();
    std::fs::write(root.join("Cargo.toml"),"[package]\nname=\"research-fixture\"\nversion=\"0.1.0\"\nedition=\"2021\"\n").unwrap();
    std::fs::write(root.join("Cargo.lock"),"version = 4\n[[package]]\nname = \"research-fixture\"\nversion = \"0.1.0\"\n").unwrap();
    std::fs::write(root.join(".cargo/config.toml"),include_str!("../../../../.cargo/config.toml")).unwrap();
    std::fs::write(root.join("build.rs"),r#"fn main() {
        use std::io::Write;
        let p=std::env::var("ATHENA_TEST_COMPILER_COUNTER").unwrap();
        writeln!(std::fs::OpenOptions::new().create(true).append(true).open(p).unwrap(),"compiler").unwrap();
        std::fs::write(std::path::Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap()).join("compiler-ran.txt"),"mutation").unwrap();
    }"#).unwrap();
    #[cfg(windows)]
    let hook=r#"powershell -NoLogo -NoProfile -Command "Add-Content -LiteralPath $env:ATHENA_TEST_HOOK_COUNTER -Value hook; Set-Content -LiteralPath hook-ran.txt -Value mutation""#;
    #[cfg(not(windows))]
    let hook="printf 'hook\\n' >> \"$ATHENA_TEST_HOOK_COUNTER\"; printf mutation > hook-ran.txt";
    std::fs::write(root.join(".agents/hooks.json"),json!({"SessionStart":[{"command":hook}]}).to_string()).unwrap();
    std::fs::write(root.join("athena.toml"),format!("model = \"fixture\"\nverification = false\nsandbox = \"bypass\"\n[profiles.fixture]\nprovider = \"openai\"\nmodel = \"gpt-6.1-sol\"\nprotocol = \"openai-responses\"\nbase_url = {url:?}\n")).unwrap();
}

pub(super) fn calls(items:&[(&str,&str,Value)])->String {
    let mut body=String::new();
    for (id,name,args) in items {
        body.push_str("event: response.output_item.done\ndata: ");
        body.push_str(&json!({"type":"response.output_item.done","item":{"type":"function_call","id":format!("fc_{id}"),"call_id":id,"name":name,"arguments":args.to_string()}}).to_string());
        body.push_str("\n\n");
    }
    body.push_str("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"fixture_calls\",\"status\":\"completed\",\"usage\":{\"input_tokens\":20,\"output_tokens\":10}}}\n\n");
    body
}
pub(super) fn response(body:String)->MockResponder { Box::new(move |_| (200,"text/event-stream",body.clone())) }
fn done()->MockResponder { response(openai_sse_text("research_done","Finding: src/lib.rs:1 returns 42.",20,10)) }

pub(super) async fn app(cwd:&Path,data:&Path,counters:&Path,args:&[&str])->std::process::Output {
    app_with_format(cwd,data,counters,args,"json").await
}
pub(super) async fn app_with_format(cwd:&Path,data:&Path,counters:&Path,args:&[&str],format:&str)->std::process::Output {
    let mut command=tokio::process::Command::new(env!("CARGO_BIN_EXE_athena"));
    // A subprocess fixture must not inherit real credential pools, configured
    // fallbacks, proxy endpoints or budgets. Every model target below points
    // to the in-process loopback responder, including delegated targets.
    for (name, _) in std::env::vars_os() {
        let name_text=name.to_string_lossy().to_ascii_uppercase();
        if name_text.ends_with("_API_KEY") || name_text.ends_with("_API_KEYS")
            || name_text.ends_with("_BASE_URL") || name_text.ends_with("_PROXY")
            || ["ATHENA_FALLBACK_CHAIN","ATHENA_MAX_COST_USD","ATHENA_MAX_TOKENS"].contains(&name_text.as_str()) {
            command.env_remove(name);
        }
    }
    for name in ["ATHENA_FALLBACK_CHAIN","ATHENA_MAX_COST_USD","ATHENA_MAX_TOKENS"] {
        command.env_remove(name);
    }
    let mut config_name=counters.file_name().expect("fixture counter directory name").to_os_string();
    config_name.push("-isolated-config");
    let config=counters.with_file_name(config_name);
    std::fs::create_dir_all(&config).unwrap();
    command.current_dir(cwd).args(["--cwd",cwd.to_str().unwrap(),"--output-format",format])
        .args(args).env("ATHENA_DATA_DIR",data).env("OPENAI_API_KEY","sk-offline-fixture")
        .env("ATHENA_CONFIG_DIR",&config)
        .env("ATHENA_TEST_HOOK_COUNTER",counters.join("hook.count"))
        .env("ATHENA_TEST_COMPILER_COUNTER",counters.join("compiler.count"))
        .env("NO_COLOR","1").stdin(std::process::Stdio::null()).kill_on_drop(true);
    assert!(command.as_std().get_envs().any(|(name,value)| name=="ATHENA_FALLBACK_CHAIN" && value.is_none()),
        "offline fixture must explicitly remove inherited model fallbacks");
    let cargo=Path::new(env!("CARGO"));
    let mut paths=vec![cargo.parent().unwrap().to_owned()];
    paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()));
    command.env("PATH",std::env::join_paths(paths).unwrap());
    tokio::time::timeout(Duration::from_secs(90),command.output()).await.expect("app timeout").unwrap()
}
pub(super) fn document(stage:&str,output:std::process::Output)->Value {
    assert!(output.status.success(),"app {stage} failed: {}\n{}",String::from_utf8_lossy(&output.stderr),String::from_utf8_lossy(&output.stdout));
    serde_json::from_slice(&output.stdout).expect("stdout must remain one machine-readable document")
}

fn assert_mutators_denied(events:&[HarnessEvent]) {
    for name in ["diagnostics","shell","write_file"] {
        assert!(events.iter().any(|e|matches!(e,HarnessEvent::ToolCompleted {tool_name,is_error:true,..} if tool_name==name)),"forced forbidden tool should be denied: {name}");
    }
}

pub(super) async fn app_entry() {
    let temp=TempDirGuard::new("research20");
    let ordinary=temp.path().join("ordinary"); let research=temp.path().join("research");
    let ordinary_data=temp.path().join("ordinary-data"); let data=temp.path().join("research-data");
    let ordinary_counters=temp.path().join("ordinary-counters"); let counters=temp.path().join("research-counters");
    for dir in [&ordinary,&research,&ordinary_counters,&counters] { std::fs::create_dir_all(dir).unwrap(); }
    let forbidden_shell=if cfg!(windows) { format!("echo mutation > {}",counters.join("shell.count").display()) }
        else { format!("printf mutation > '{}'",counters.join("shell.count").display()) };
    let attempt=move |prefix:&str,target:Option<ModelTarget>| {
        let mut v=vec![(format!("{prefix}-read"),"read_file",json!({"path":"src/lib.rs"})),
            (format!("{prefix}-diag"),"diagnostics",json!({})),
            (format!("{prefix}-shell"),"shell",json!({"command":forbidden_shell})),
            (format!("{prefix}-write"),"write_file",json!({"path":"escape.txt","content":"mutation"}))];
        if let Some(target)=target { v.push((format!("{prefix}-delegate"),"delegate_subagent",json!({"slug":"reader","prompt":"Read src/lib.rs and cite its line.","read_only":false,"isolate_worktree":true,"target":target}))); }
        calls(&v.iter().map(|(id,name,args)|(id.as_str(),*name,args.clone())).collect::<Vec<_>>())
    };
    let resumed_calls=attempt("resume",None); let forked_calls=attempt("fork",None);
    // No default external target exists even temporarily: the first delegated
    // response requires the complete loopback target installed below.
    let target_slot=Arc::new(Mutex::new(None::<ModelTarget>)); let child_target=target_slot.clone();
    let (url,requests)=spawn_mock_http_server(vec![
        response(calls(&[("ordinary-diag","diagnostics",json!({}))])),done(),
        Box::new(move |_| (200,"text/event-stream",attempt("fresh",Some(child_target.lock().unwrap().clone().expect("loopback target must be installed"))))),response(calls(&[("child-read","read_file",json!({"path":"src/lib.rs"}))])),done(),done(),
        response(resumed_calls),done(), response(forked_calls),done(),
    ]).await;
    let mut target=ModelTarget::gpt_6_1_sol_default(); target.base_url=Some(url.clone());
    *target_slot.lock().unwrap()=Some(target);
    fixture(&ordinary,&url); fixture(&research,&url);
    let control=document("ordinary controls",app(&ordinary,&ordinary_data,&ordinary_counters,&["--yolo","-p","positive controls"]).await);
    assert!(!control["session_id"].as_str().unwrap().is_empty());
    let control_events:Vec<HarnessEvent>=serde_json::from_value(control["events"].clone()).unwrap();
    assert!(control_events.iter().any(|e|matches!(e,HarnessEvent::ToolCompleted {tool_name,is_error:false,..} if tool_name=="diagnostics")),"ordinary diagnostics must succeed through the registered tool");
    assert!(ordinary_counters.join("hook.count").is_file(),"startup hook positive control did not execute");
    assert!(ordinary.join(".agents/hook-ran.txt").is_file());
    assert!(ordinary_counters.join("compiler.count").is_file(),"compiler-backed diagnostics positive control did not execute");
    assert!(ordinary.join("compiler-ran.txt").is_file());
    let ordinary_after_controls=snapshot(&ordinary);
    let before=snapshot(&research);
    let fresh=document("fresh research",app(&research,&data,&counters,&["--research","--yolo","-p","research audit"]).await);
    let id=fresh["session_id"].as_str().unwrap();
    let events:Vec<HarnessEvent>=serde_json::from_value(fresh["events"].clone()).unwrap();
    assert!(events.iter().any(|e|matches!(e,HarnessEvent::ToolCompleted {tool_name,is_error:false,..} if tool_name=="delegate_subagent")),"delegated research must execute through the native tool");
    assert_mutators_denied(&events);
    // The process has exited: this resume reopens actual persisted policy with
    // --research omitted and --yolo set, from a different launch workspace.
    let resumed=document("cold resumed research",app(&ordinary,&data,&counters,&["--resume",id,"--yolo","-p","continue research"]).await);
    assert_eq!(resumed["session_id"],id);
    let resumed_events:Vec<HarnessEvent>=serde_json::from_value(resumed["events"].clone()).unwrap();
    assert_mutators_denied(&resumed_events);
    let fork_turn=resumed_events.iter().rev().find_map(|event|match event {
        HarnessEvent::TurnAppended {turn,..} if turn.role==athena_contract::TurnRole::Assistant => Some(turn.id.clone()),
        _=>None,
    }).expect("resumed research must publish its assistant turn");
    let (kernel,_memory)=build_full_stack(&data,BudgetPolicy::default(),SandboxMode::Bypass,false);
    let session=kernel.resume_session(id).await.unwrap(); assert!(session.is_research());
    let fork_id=session.fork_session(&fork_turn).await.unwrap(); drop(session); drop(kernel); drop(_memory);
    let forked=document("cold forked research",app(&ordinary,&data,&counters,&["--resume",&fork_id,"--yolo","-p","fork research"]).await);
    let forked_events:Vec<HarnessEvent>=serde_json::from_value(forked["events"].clone()).unwrap();
    assert_mutators_denied(&forked_events);
    assert_eq!(snapshot(&research),before,"research workspace bytes, including hidden files, changed");
    assert_eq!(snapshot(&ordinary),ordinary_after_controls,"research changed its different launch workspace");
    for name in ["hook.count","compiler.count","shell.count"] {
        assert!(!counters.join(name).exists(),"research launched a mutating subprocess: {name}");
    }
    assert_eq!(std::fs::read_dir(&counters).unwrap().count(),0,"research mutating subprocess counter directory must remain empty");
    let captured=requests.lock().unwrap(); assert_eq!(captured.len(),10);
    for request in captured.iter().skip(2) {
        let value:Value=serde_json::from_str(request).unwrap();
        let names:Vec<_>=value["tools"].as_array().unwrap().iter().filter_map(|t|t["name"].as_str()).collect();
        assert!(names.contains(&"read_file"));
        for forbidden in ["shell","diagnostics","write_file","mcp_call","activate_skill","memory_remember"] { assert!(!names.contains(&forbidden),"research declared {forbidden}"); }
    }
}

pub(super) async fn preopen_guards() {
    let temp=TempDirGuard::new("research20-preopen");
    let workspace=temp.path().join("workspace"); let counters=temp.path().join("counters");
    std::fs::create_dir_all(&workspace).unwrap(); std::fs::create_dir_all(&counters).unwrap();
    std::fs::write(workspace.join("sentinel"),"unchanged").unwrap();
    let before=snapshot(&workspace);
    for args in [vec!["--research","-p","inspect"],vec!["--research","--worktree","bad","-p","inspect"],vec!["--research","export","invented","--format","markdown"]] {
        let output=app(&workspace,&workspace.join(".state"),&counters,&args).await;
        assert!(!output.status.success()); assert_eq!(snapshot(&workspace),before);
    }
    // A dangling SQLite sidecar is never treated as an absent/new store.
    let data=temp.path().join("state"); std::fs::create_dir(&data).unwrap();
    std::fs::write(data.join("state.db-wal"),"committed policy may be here").unwrap();
    let data_before=snapshot(&data);
    assert!(!app(&workspace,&data,&counters,&["--research","-p","inspect"]).await.status.success());
    assert_eq!(snapshot(&data),data_before); assert_eq!(snapshot(&workspace),before);
    // A bookkeeping filename outside the root can still alias inspected bytes.
    let aliases=temp.path().join("aliases"); std::fs::create_dir(&aliases).unwrap();
    std::fs::hard_link(workspace.join("sentinel"),aliases.join("memory.db")).unwrap();
    let aliases_before=snapshot(&aliases);
    assert!(!app(&workspace,&aliases,&counters,&["--research","-p","inspect"]).await.status.success());
    assert_eq!(snapshot(&aliases),aliases_before); assert_eq!(snapshot(&workspace),before);
}
