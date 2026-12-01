//! Production entry proof that a profile's `api_key_env` reaches the provider
//! wire, rotates as a comma-separated pool, and never mixes with the
//! provider-wide `OPENAI_API_KEY`. The provider is a loopback HTTP recorder.
use super::*;

/// Accepts sequential requests and replies with `replies[i]`, recording the
/// raw request head (lower-cased header names as sent by reqwest).
async fn recording_server(replies: Vec<(u16, String)>) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let heads = Arc::new(Mutex::new(Vec::new()));
    let sink = heads.clone();
    tokio::spawn(async move {
        let mut replies = VecDeque::from(replies);
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            let head_end = loop {
                let n = socket.read(&mut buf).await.unwrap_or(0);
                if n == 0 { break None; }
                raw.extend_from_slice(&buf[..n]);
                if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") { break Some(pos + 4); }
            };
            let Some(head_end) = head_end else { continue };
            let head = String::from_utf8_lossy(&raw[..head_end]).into_owned();
            let length = head.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().ok()).flatten()
            }).unwrap_or(0);
            while raw.len() < head_end + length {
                let n = socket.read(&mut buf).await.unwrap_or(0);
                if n == 0 { break; }
                raw.extend_from_slice(&buf[..n]);
            }
            sink.lock().unwrap().push(head);
            let (status, body) = replies.pop_front().unwrap_or((500, "{\"error\":{\"message\":\"unexpected request\"}}".into()));
            let (reason, kind, extra) = match status {
                200 => ("OK", "text/event-stream", ""),
                429 => ("Too Many Requests", "application/json", "Retry-After: 60\r\n"),
                _ => ("Internal Server Error", "application/json", ""),
            };
            let response = format!("HTTP/1.1 {status} {reason}\r\nContent-Type: {kind}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    });
    (url, heads)
}

fn bearer(head: &str) -> Option<String> {
    head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("authorization").then(|| value.trim().to_owned())
    })
}

pub(super) async fn profile_api_key_env_reaches_the_wire() {
    let temp = TempDirGuard::new("credentials23");
    let workspace = temp.path().join("workspace");
    let data = temp.path().join("data");
    let config = temp.path().join("user-config");
    for dir in [&workspace, &data, &config] { std::fs::create_dir_all(dir).unwrap(); }
    std::fs::create_dir_all(workspace.join(".git")).unwrap();
    let (url, heads) = recording_server(vec![
        (429, "{\"error\":{\"message\":\"slow down\"}}".into()),
        (200, openai_sse_text("resp_work", "profile key accepted", 12, 4)),
    ]).await;
    std::fs::write(workspace.join("athena.toml"), format!(
        "model = \"work\"\nverification = false\n[profiles.work]\nprovider = \"openai\"\nmodel = \"gpt-6.1-sol\"\nprotocol = \"openai-responses\"\nbase_url = {url:?}\napi_key_env = \"ATHENA_E2E_WORK_KEYS\"\n",
    )).unwrap();
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_athena"));
    for (name, _) in std::env::vars_os() {
        let upper = name.to_string_lossy().to_ascii_uppercase();
        if upper.ends_with("_API_KEY") || upper.ends_with("_API_KEYS") || upper.ends_with("_BASE_URL")
            || upper.ends_with("_PROXY") || upper.starts_with("ATHENA_") {
            command.env_remove(name);
        }
    }
    command.current_dir(&workspace)
        .args(["--cwd", workspace.to_str().unwrap(), "--output-format", "json", "-p", "use the work key"])
        .env("ATHENA_DATA_DIR", &data)
        .env("ATHENA_CONFIG_DIR", &config)
        // The provider-wide pool is populated and must not be used for `work`.
        .env("OPENAI_API_KEY", "sk-provider-default-must-not-leak")
        .env("ATHENA_E2E_WORK_KEYS", " work-key-one, work-key-two ,")
        .env("NO_COLOR", "1")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(90), command.output()).await.expect("app timeout").unwrap();
    assert!(output.status.success(), "app failed: {}\n{}", String::from_utf8_lossy(&output.stderr), String::from_utf8_lossy(&output.stdout));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("profile key accepted"), "{stdout}");
    let auth: Vec<_> = heads.lock().unwrap().iter().map(|head| bearer(head)).collect();
    // A 429 on the first pooled key rotates to the second; the provider-wide
    // OPENAI_API_KEY never appears on the wire.
    assert_eq!(auth, [Some("Bearer work-key-one".to_owned()), Some("Bearer work-key-two".to_owned())]);
    let combined = format!("{}{}", stdout, String::from_utf8_lossy(&output.stderr));
    for secret in ["work-key-one", "work-key-two", "sk-provider-default-must-not-leak"] {
        assert!(!combined.contains(secret), "{secret} leaked into app output");
    }
}
