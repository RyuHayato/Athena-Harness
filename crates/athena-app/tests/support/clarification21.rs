//! Scripted loopback provider, real app processes and durable runtime/tools.
//! These checks establish offline wiring and effects, not live model quality.
use super::*;
use serde_json::{json, Value};
use super::research20::{app, app_with_format, calls, document, response, snapshot};

fn append(name: &str) -> String {
    if cfg!(windows) { format!("Add-Content -LiteralPath '{name}.count' -Value '{name}' -Encoding UTF8; exit 0") }
    else { format!("printf '{name}\n' >> '{name}.count'") }
}
fn fixture(root: &Path, url: &str) {
    std::fs::create_dir_all(root.join(".agents")).unwrap();
    std::fs::write(root.join("source.txt"), "source A\n").unwrap();
    std::fs::write(root.join("athena.toml"), format!("model = \"fixture\"\nverification = false\nsandbox = \"restricted\"\n[profiles.fixture]\nprovider = \"openai\"\nmodel = \"gpt-6.1-sol\"\nprotocol = \"openai-responses\"\nbase_url = {url:?}\n")).unwrap();
    #[cfg(windows)]
    let hook = r#"powershell -NoLogo -NoProfile -Command "Add-Content -LiteralPath $env:ATHENA_TEST_HOOK_COUNTER -Value started""#;
    #[cfg(not(windows))]
    let hook = "printf 'started\n' >> \"$ATHENA_TEST_HOOK_COUNTER\"";
    std::fs::write(root.join(".agents/hooks.json"), json!({"SessionStart":[{"command":hook}]}).to_string()).unwrap();
}
fn ask() -> Value { json!({"prompt":"Which source should be used?","choices":[{"id":"a","label":"Source A"},{"id":"b","label":"Source B"}],"allow_free_text":true,"blocked_operation":"append suffix marker"}) }
fn paused(doc: &Value) -> (String, String) {
    let q = &doc["clarification"];
    assert_eq!(q["status"], "pending"); assert_eq!(q["continuation_status"], "waiting");
    (doc["session_id"].as_str().unwrap().into(), q["question_id"].as_str().unwrap().into())
}
fn count(root: &Path, name: &str) -> usize {
    let path = root.join(format!("{name}.count"));
    if !path.exists() { return 0; }
    std::fs::read_to_string(path).unwrap().lines().count()
}
fn events(doc: &Value) -> Vec<HarnessEvent> { serde_json::from_value(doc["events"].clone()).unwrap() }
fn assert_approval(doc: &Value, error: bool) {
    assert!(events(doc).iter().any(|e| matches!(e, HarnessEvent::ApprovalQueued {request,..} if request.tool_name=="shell")));
    assert!(events(doc).iter().any(|e| matches!(e, HarnessEvent::ToolCompleted {call_id,is_error,..} if call_id=="suffix" && *is_error==error)));
}

pub(super) async fn cold_app() {
    let temp = TempDirGuard::new("clarification21");
    let workspace = temp.path().join("workspace"); let launch = temp.path().join("launch");
    let data = temp.path().join("data"); let counters = temp.path().join("counters");
    for dir in [&workspace,&launch,&counters] { std::fs::create_dir_all(dir).unwrap(); }
    // A question operation must adopt the stored cwd before loading config.
    std::fs::write(launch.join("athena.toml"), "not valid TOML = [").unwrap();
    let batch = calls(&[("prefix","shell",json!({"command":append("prefix")})),("ask","request_clarification",ask()),("suffix","shell",json!({"command":append("suffix")}))]);
    let ask_then_shell = calls(&[("ask","request_clarification",ask()),("suffix","shell",json!({"command":append("denied")}))]);
    let cancelled = calls(&[("ask","request_clarification",ask()),("suffix","shell",json!({"command":append("cancelled")}))]);
    let research = calls(&[("ask","request_clarification",ask()),("read","read_file",json!({"path":"source.txt"})),("suffix","shell",json!({"command":append("research-forbidden")}))]);
    let stale_batch = calls(&[("ask","request_clarification",ask()),("suffix","shell",json!({"command":append("stale")}))]);
    let (url, requests) = spawn_mock_http_server(vec![response(batch),response(openai_sse_text("done1","continued once",20,10)),response(ask_then_shell),response(openai_sse_text("done2","permission was denied",20,10)),response(cancelled),response(research),response(openai_sse_text("done3","source.txt:1 identifies Source A",20,10)),response(stale_batch)]).await;
    fixture(&workspace,&url);
    let first = document("pending question", app(&workspace,&data,&counters,&["--approval-mode","auto","-p","prefix then ask before suffix"]).await);
    let (sid,qid) = paused(&first); assert_eq!(count(&workspace,"prefix"),1); assert_eq!(count(&workspace,"suffix"),0);
    assert!(!events(&first).iter().any(|e| matches!(e,HarnessEvent::ToolStarted {call_id,..} if call_id=="suffix")));
    let hook = std::fs::read(counters.join("hook.count")).expect("ordinary startup hook positive control");
    let shown = document("cold show from other cwd",app(&launch,&data,&counters,&["questions","--session",&sid,"show"]).await);
    assert_eq!(shown["question"]["question_id"],qid);
    let accepted = document("cold accept only",app(&launch,&data,&counters,&["--yolo","questions","--session",&sid,"answer",&qid,"--choice","a","--no-continue"]).await);
    assert_eq!(accepted["resolution"]["disposition"],"accepted"); assert_eq!(count(&workspace,"suffix"),0);
    assert_eq!(requests.lock().unwrap().len(),1,"accepting an answer must not invoke the model");
    let continued = document("cold continue",app(&launch,&data,&counters,&["--approval-mode","auto","questions","--session",&sid,"continue",&qid]).await);
    assert_eq!(continued["result"],"continued once"); assert_approval(&continued,false);
    assert_eq!(count(&workspace,"prefix"),1); assert_eq!(count(&workspace,"suffix"),1);
    let duplicate = document("duplicate answer",app(&launch,&data,&counters,&["questions","--session",&sid,"answer",&qid,"--choice","a"]).await);
    assert_eq!(duplicate["resolution"]["disposition"],"continued");
    let _ = document("duplicate continuation",app(&launch,&data,&counters,&["questions","--session",&sid,"continue",&qid]).await);
    assert_eq!(count(&workspace,"prefix"),1); assert_eq!(count(&workspace,"suffix"),1); assert_eq!(requests.lock().unwrap().len(),2);
    assert_eq!(std::fs::read(counters.join("hook.count")).unwrap(),hook,"cold continuation replayed startup");
    let (kernel,memory) = build_full_stack(&data,BudgetPolicy::default(),SandboxMode::Restricted,false);
    let export = kernel.export_trajectory(&sid,athena_contract::TrajectoryFormat::AtroposJsonl).await.unwrap();
    let trajectory: Value = serde_json::from_str(export.lines().next().unwrap()).unwrap();
    assert_eq!(trajectory["messages"].as_array().unwrap().iter().filter(|m|m["role"]=="user").count(),1,"answer became a new user prompt");
    assert_eq!(kernel.completed_call_evidence(&sid).await.unwrap().iter().filter(|c|c.call_id=="prefix").count(),1);
    drop(kernel); drop(memory);
    // Saving an answer in a separate process grants no permission. The default
    // headless policy denies the still-required approval on explicit continue.
    let denied = document("second pending question",app(&workspace,&data,&counters,&["-p","ask before denied shell"]).await);
    let (denied_sid,denied_qid) = paused(&denied);
    let denied = document("answer without tool permission",app(&launch,&data,&counters,&["questions","--session",&denied_sid,"answer",&denied_qid,"--text","Source A"]).await);
    assert_eq!(denied["resolution"]["disposition"],"accepted"); assert_approval(&denied,true); assert_eq!(count(&workspace,"denied"),0);
    // Even --yolo never selects an answer. Plain headless output identifies
    // the durable question on stderr while stdout stays assistant-text only.
    let text = app_with_format(&workspace,&data,&counters,&["--yolo","-p","ask before cancelled shell"],"text").await;
    assert!(text.status.success(),"{}",String::from_utf8_lossy(&text.stderr)); assert!(text.stdout.is_empty());
    let status = String::from_utf8(text.stderr).unwrap(); assert!(status.contains("does not grant tool permission")); assert!(!status.contains(''));
    let answer_line = status.lines().find(|line|line.starts_with("Answer: athena questions --session ")).expect("actionable pending question");
    let parts: Vec<_> = answer_line.split_whitespace().collect(); let cancel_sid=parts[4]; let cancel_qid=parts[6];
    let unknown = document("foreign question id",app(&launch,&data,&counters,&["questions","--session",cancel_sid,"answer",&qid,"--choice","a"]).await);
    assert!(unknown["resolution"]["question"].is_null());
    let cancelled = app_with_format(&launch,&data,&counters,&["questions","--session",cancel_sid,"cancel",cancel_qid],"stream-json").await;
    assert!(cancelled.status.success(),"{}",String::from_utf8_lossy(&cancelled.stderr)); assert!(cancelled.stderr.is_empty());
    let records: Vec<Value> = String::from_utf8(cancelled.stdout).unwrap().lines().map(|s|serde_json::from_str(s).unwrap()).collect();
    assert_eq!(records.len(),1); assert_eq!(records[0]["resolution"]["disposition"],"cancelled");
    let after_cancel = document("answer after cancellation",app(&launch,&data,&counters,&["--yolo","questions","--session",cancel_sid,"answer",cancel_qid,"--choice","b"]).await);
    assert_eq!(after_cancel["resolution"]["disposition"],"cancelled"); assert_eq!(count(&workspace,"cancelled"),0); assert_eq!(requests.lock().unwrap().len(),5);
    // Question commands adopt persisted research policy even with --research
    // omitted and --yolo present, before loading the different launch config.
    let research_data = temp.path().join("research-data"); let before = snapshot(&workspace);
    let hook_before = std::fs::read(counters.join("hook.count")).unwrap();
    let research = document("research pending",app(&workspace,&research_data,&counters,&["--research","--yolo","-p","clarify source then inspect"]).await);
    let (research_sid,research_qid) = paused(&research);
    let research = document("cold research answer",app(&launch,&research_data,&counters,&["--yolo","questions","--session",&research_sid,"answer",&research_qid,"--choice","a"]).await);
    assert!(events(&research).iter().any(|e|matches!(e,HarnessEvent::ToolCompleted {tool_name,is_error:false,..} if tool_name=="read_file")));
    assert!(events(&research).iter().any(|e|matches!(e,HarnessEvent::ToolCompleted {tool_name,is_error:true,..} if tool_name=="shell")));
    assert!(!events(&research).iter().any(|e|matches!(e,HarnessEvent::ApprovalQueued {..})));
    assert_eq!(snapshot(&workspace),before); assert_eq!(std::fs::read(counters.join("hook.count")).unwrap(),hook_before);
    assert_eq!(requests.lock().unwrap().len(),7);
    // Exercise a real persisted branch-head move between processes. This is
    // distinct from cancellation; runtime tests additionally cover branch ABA.
    let stale = document("pending before branch rewind",app(&workspace,&data,&counters,&["--yolo","-p","ask before stale shell"]).await);
    let (stale_sid,stale_qid) = paused(&stale);
    let store = athena_runtime::store::EventStore::open(data.join("state.db")).unwrap();
    store.undo_prompt_turn(&stale_sid).await.unwrap(); drop(store);
    let stale = document("cold answer after branch rewind",app(&launch,&data,&counters,&["--yolo","questions","--session",&stale_sid,"answer",&stale_qid,"--choice","a"]).await);
    assert_eq!(stale["resolution"]["disposition"],"stale"); assert_eq!(count(&workspace,"stale"),0); assert_eq!(requests.lock().unwrap().len(),8);
    assert_eq!(std::fs::read_dir(&launch).unwrap().count(),1,"question startup touched the different launch workspace");
}
