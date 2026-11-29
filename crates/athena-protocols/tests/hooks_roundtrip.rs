use std::{path::Path, time::{Duration, Instant}};
use athena_contract::{HookInputCommon, LifecycleHookBridge};
use athena_protocols::{AthenaProtocolHub, hooks::{HookRunner, tool_payload, validate_config}};
use serde_json::{json, Value};
use tempfile::TempDir;

fn common(root: &Path) -> HookInputCommon {
    HookInputCommon { conversation_id:"session-1".into(), workspace_paths:vec![root.display().to_string()],
        transcript_path:"transcript.jsonl".into(), artifact_directory_path:"artifacts".into(), model_name:"gpt-6.1-sol".into(),
        last_user_input:Some("hello".into()), hook_event_name:"placeholder".into(), cwd:root.display().to_string() }
}

fn script(root: &Path, sleep: bool) -> String {
    #[cfg(windows)]
    {
        let file = root.join("hook.ps1");
        let body = if sleep { "Start-Sleep -Seconds 10" } else {
            "$payload = [Console]::In.ReadToEnd(); Set-Content -LiteralPath 'captured.json' -Value $payload; Set-Content -LiteralPath 'env.json' -Value (@{root=$env:PLUGIN_ROOT;data=$env:PLUGIN_DATA}|ConvertTo-Json -Compress); [Console]::Out.Write('{\"decision\":\"ask\",\"reason\":\"review\",\"overwrite\":{\"safe\":true},\"injectSteps\":[{\"message\":\"context\"}],\"terminationBehavior\":\"stop\"}')"
        };
        std::fs::write(&file, body).unwrap();
        // TempDir paths on the test runner contain no spaces; leaving the path
        // unquoted avoids cmd.exe passing literal quote characters to PowerShell.
        format!("powershell -NoLogo -NoProfile -ExecutionPolicy Bypass -File {}", file.display())
    }
    #[cfg(not(windows))]
    {
        let file = root.join("hook.sh");
        let body = if sleep { "sleep 10" } else {
            "cat > \"$PLUGIN_ROOT/captured.json\"\nprintf '{\"root\":\"%s\",\"data\":\"%s\"}' \"$PLUGIN_ROOT\" \"$PLUGIN_DATA\" > \"$PLUGIN_ROOT/env.json\"\nprintf '%s' '{\"decision\":\"ask\",\"reason\":\"review\",\"overwrite\":{\"safe\":true},\"injectSteps\":[{\"message\":\"context\"}],\"terminationBehavior\":\"stop\"}'"
        };
        std::fs::write(&file, body).unwrap();
        format!("sh '{}'", file.display())
    }
}

#[tokio::test]
async fn native_named_hooks_camel_case_roundtrip_and_env() {
    let temp = TempDir::new().unwrap();
    let command = script(temp.path(), false);
    let path = temp.path().join("hooks.json");
    std::fs::write(&path, json!({"native":{"PreToolUse":[{"matcher":"edit|shell", "hooks":[{"type":"command","command":command,"timeout":10}]}]}}).to_string()).unwrap();
    let runner = HookRunner::from_paths(&[(path.clone(),temp.path().into()),(path,temp.path().into())]).unwrap().with_data_root(temp.path());
    assert!(runner.run("PreToolUse",&common(temp.path()),tool_payload("c","read",&json!({}),2)).await.unwrap().is_empty());
    let result = runner.run("PreToolUse",&common(temp.path()),tool_payload("c","edit",&json!({"path":"x"}),2)).await.unwrap();
    assert_eq!(result.len(),1);
    assert_eq!(result[0].decision.as_deref(),Some("ask"));
    assert_eq!(result[0].overwrite.as_ref().unwrap()["safe"],true);
    assert_eq!(result[0].inject_steps[0]["message"],"context");
    assert_eq!(result[0].termination_behavior,Some(json!("stop")));
    let payload:Value = serde_json::from_slice(&std::fs::read(temp.path().join("captured.json")).unwrap()).unwrap();
    assert_eq!(payload["conversationId"],"session-1");
    assert_eq!(payload["hookEventName"],"PreToolUse");
    assert_eq!(payload["workspacePaths"][0],temp.path().display().to_string());
    assert_eq!(payload["modelName"],"gpt-6.1-sol");
    assert_eq!(payload["stepIdx"],2);
    assert_eq!(payload["toolCall"]["toolName"],"edit");
    assert!(payload.get("conversation_id").is_none());
    let env:Value = serde_json::from_slice(&std::fs::read(temp.path().join("env.json")).unwrap()).unwrap();
    assert_eq!(Path::new(env["root"].as_str().unwrap()),athena_protocols::paths::normalize_canonical_path(temp.path()).unwrap());
    assert!(env["data"].as_str().unwrap().contains(temp.path().file_name().unwrap().to_str().unwrap()));
}

#[tokio::test]
async fn timeout_is_bounded_and_disabled_entries_do_not_execute() {
    let temp=TempDir::new().unwrap();
    let path=temp.path().join("hooks.json");
    std::fs::write(&path,json!({"SessionStart":[{"type":"command","command":script(temp.path(),true)}],"disabled":{"enabled":false,"Stop":[{"type":"command","command":"invalid-command"}]}}).to_string()).unwrap();
    let runner=HookRunner::from_paths(&[(path,temp.path().into())]).unwrap().with_data_root(temp.path()).with_timeout_limit(Duration::from_millis(100));
    let start=Instant::now();
    let err=runner.run("SessionStart",&common(temp.path()),json!({})).await.unwrap_err();
    assert!(err.to_string().contains("timed out"));
    assert!(start.elapsed()<Duration::from_secs(3));
    assert!(runner.run("Stop",&common(temp.path()),json!({})).await.unwrap().is_empty());
}

#[test]
fn validates_events_matchers_commands_and_timeout() {
    assert!(validate_config(&json!({"x":{"PreInvocation":[{"type":"command","command":"echo {}"}],"PostInvocation":[]}})).is_ok());
    assert!(validate_config(&json!({"PreToolUse":[{"matcher":"[","hooks":[]}]})).is_err());
    assert!(validate_config(&json!({"Stop":[{"type":"command","command":"x","timeout":0}]})).is_err());
    assert!(validate_config(&json!({"SessionStart":[{"type":"prompt","command":"x"}]})).is_err());
    assert!(validate_config(&json!({"enabled":false,"invalid":true})).is_ok());
}

#[tokio::test]
async fn hub_hooks_preserve_blocking_decisions_and_stop_continuation() {
    let temp=TempDir::new().unwrap();
    std::fs::create_dir(temp.path().join(".git")).unwrap();
    std::fs::create_dir(temp.path().join(".agents")).unwrap();
    // No handlers is the safe default and never spawns a command.
    let hub=AthenaProtocolHub::new();
    assert_eq!(hub.on_pre_tool_use(&common(temp.path()),"x","shell",&json!({}),0).await.unwrap().decision,"allow");
    assert_eq!(hub.on_stop(&common(temp.path()),1,"complete",false,true).await.unwrap().decision,"stop");
    assert!(hub.on_pre_invocation(&common(temp.path()),json!({}),0).await.unwrap().is_empty());
}
