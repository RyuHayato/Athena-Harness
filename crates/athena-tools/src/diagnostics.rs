//! Compiler diagnostics and a small, bounded stdio LSP client.
//!
//! Compiler commands never inherit stdin. LSP alone uses a pipe because stdin
//! is its JSON-RPC transport. Compiler caches are kept below `target/`.
use athena_contract::{AthenaError, DiagnosticEntry};
use futures::{stream, StreamExt};
use regex::Regex;
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    io,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    process::{Child, Command},
    time::{timeout, timeout_at, Instant},
};

const DEADLINE: Duration = Duration::from_secs(15);
const DRAIN_DEADLINE: Duration = Duration::from_millis(250);
const OUTPUT_LIMIT: usize = 4 * 1024 * 1024;

fn error(message: impl Into<String>) -> AthenaError {
    AthenaError::Tool {
        tool: "diagnostics".into(),
        message: message.into(),
    }
}

fn strip_verbatim(path: &Path) -> PathBuf {
    crate::paths::strip_verbatim(path)
}

/// Parse one Cargo JSON message, retaining only compiler diagnostics.
pub fn parse_rust_diagnostic_line(line: &str) -> Option<DiagnosticEntry> {
    let value: Value = serde_json::from_str(line).ok()?;
    if value["reason"] != "compiler-message" {
        return None;
    }
    let message = value.get("message")?;
    let span = message["spans"]
        .as_array()?
        .iter()
        .find(|span| span["is_primary"] == true);
    Some(DiagnosticEntry {
        file: span
            .and_then(|span| span["file_name"].as_str())
            .unwrap_or_default()
            .into(),
        line: span.and_then(|span| span["line_start"].as_u64().map(|n| n as usize)),
        column: span.and_then(|span| span["column_start"].as_u64().map(|n| n as usize)),
        severity: message["level"].as_str()?.into(),
        code: message["code"]["code"].as_str().map(str::to_owned),
        message: message["message"].as_str()?.into(),
    })
}

/// Parse `tsc --noEmit --pretty false`, including Windows drive-letter paths.
pub fn parse_typescript_diagnostic_line(line: &str) -> Option<DiagnosticEntry> {
    let re = Regex::new(r"^(.*)\((\d+),(\d+)\): (error|warning) (TS\d+): (.*)$").ok()?;
    let captures = re.captures(line.trim_end_matches('\r'))?;
    Some(DiagnosticEntry {
        file: captures[1].into(),
        line: captures[2].parse().ok(),
        column: captures[3].parse().ok(),
        severity: captures[4].into(),
        code: Some(captures[5].into()),
        message: captures[6].into(),
    })
}

/// Parse a Go vet diagnostic, including Windows drive-letter filenames.
pub fn parse_go_diagnostic_line(line: &str) -> Option<DiagnosticEntry> {
    let re = Regex::new(r"^(.*?):(\d+):(\d+):\s*(.*)$").ok()?;
    let captures = re.captures(line.trim_end_matches('\r'))?;
    Some(DiagnosticEntry {
        file: captures[1].into(),
        line: captures[2].parse().ok(),
        column: captures[3].parse().ok(),
        severity: "error".into(),
        code: None,
        message: captures[4].into(),
    })
}

/// Parse the file/line and final exception from Python's syntax-error output.
pub fn parse_python_diagnostics(output: &str) -> Vec<DiagnosticEntry> {
    let file_re = Regex::new(r#"^\s*File "(.*)", line (\d+)"#).expect("static regex");
    let mut entries = Vec::new();
    let mut pending: Option<DiagnosticEntry> = None;
    for line in output.lines() {
        if let Some(captures) = file_re.captures(line) {
            pending = Some(DiagnosticEntry {
                file: captures[1].into(),
                line: captures[2].parse().ok(),
                column: None,
                severity: "error".into(),
                code: None,
                message: String::new(),
            });
        } else if let Some(entry) = pending.as_mut() {
            let trimmed = line.trim();
            if let Some((kind, message)) = trimmed.split_once(':') {
                if kind.ends_with("Error") {
                    entry.code = Some(kind.into());
                    entry.message = message.trim().into();
                    entries.push(pending.take().expect("pending entry"));
                }
            }
        }
    }
    entries
}

struct CompilerOutput {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

async fn read_capped(mut stream: impl AsyncRead + Unpin) -> io::Result<(Vec<u8>, bool)> {
    let mut result = Vec::new();
    let mut buffer = [0; 8192];
    let mut truncated = false;
    loop {
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            return Ok((result, truncated));
        }
        let keep = count.min(OUTPUT_LIMIT.saturating_sub(result.len()));
        result.extend_from_slice(&buffer[..keep]);
        truncated |= keep != count;
    }
}

fn process_group(command: &mut Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.as_std_mut().process_group(0);
    }
    #[cfg(not(unix))]
    let _ = command;
}

struct ProcessTreeGuard {
    pid: Option<u32>,
    armed: bool,
}

impl ProcessTreeGuard {
    fn new(pid: Option<u32>) -> Self {
        Self { pid, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ProcessTreeGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let pid = self.pid;
                handle.spawn(async move {
                    if let Some(pid) = pid {
                        #[cfg(windows)]
                        let mut command = {
                            let mut command = Command::new("taskkill");
                            command.creation_flags(0x0800_0000);
                            command.args(["/T", "/F", "/PID", &pid.to_string()]);
                            command
                        };
                        #[cfg(unix)]
                        let mut command = {
                            let mut command = Command::new("kill");
                            command.args(["-KILL", "--", &format!("-{pid}")]);
                            command
                        };
                        #[cfg(any(windows, unix))]
                        {
                            let _ = timeout(
                                DRAIN_DEADLINE,
                                command
                                    .stdin(Stdio::null())
                                    .stdout(Stdio::null())
                                    .stderr(Stdio::null())
                                    .status(),
                            )
                            .await;
                        }
                    }
                });
            }
        }
    }
}

async fn terminate(child: &mut Child, pid: Option<u32>) -> bool {
    // Bound process-tree cleanup as well as the direct child wait. Descendants
    // occasionally inherit stdout and otherwise keep a finished command open.
    if let Some(pid) = pid {
        #[cfg(windows)]
        let mut command = {
            let mut command = Command::new("taskkill");
            command.creation_flags(0x0800_0000);
            command.args(["/T", "/F", "/PID", &pid.to_string()]);
            command
        };
        #[cfg(unix)]
        let mut command = {
            let mut command = Command::new("kill");
            command.args(["-KILL", "--", &format!("-{pid}")]);
            command
        };
        #[cfg(any(windows, unix))]
        {
            command
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true);
            let _ = timeout(DRAIN_DEADLINE, command.status()).await;
        }
        #[cfg(not(any(windows, unix)))]
        let _ = pid;
    }
    let _ = child.start_kill();
    timeout(DRAIN_DEADLINE, child.wait())
        .await
        .is_ok_and(|result| result.is_ok())
}

async fn run_compiler(
    program: &str,
    args: &[String],
    cwd: &Path,
    env: &[(&str, PathBuf)],
) -> Result<Option<CompilerOutput>, AthenaError> {
    run_compiler_with_deadline(program, args, cwd, env, DEADLINE).await
}

fn compiler_command(
    program: &str,
    args: &[String],
    cwd: &Path,
    env: &[(&str, PathBuf)],
) -> Command {
    let mut command = Command::new(strip_verbatim(Path::new(program)));
    command
        .args(args.iter().map(|arg| strip_verbatim(Path::new(arg))))
        .current_dir(strip_verbatim(cwd))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for (key, value) in env {
        command.env(key, strip_verbatim(value));
    }
    process_group(&mut command);
    command
}

async fn run_compiler_with_deadline(
    program: &str,
    args: &[String],
    cwd: &Path,
    env: &[(&str, PathBuf)],
    deadline: Duration,
) -> Result<Option<CompilerOutput>, AthenaError> {
    if deadline.is_zero() {
        return Err(error(format!("{program} timed out")));
    }
    let mut command = compiler_command(program, args, cwd, env);
    let spawned = command.spawn();
    // Windows Command searches for .exe by default, whereas npm installs tsc
    // as a .cmd shim. Let std::process perform its batch-file argument quoting;
    // never concatenate caller paths into a shell command string.
    #[cfg(windows)]
    let spawned = match spawned {
        Err(ref err) if err.kind() == io::ErrorKind::NotFound && program == "tsc" => {
            compiler_command("tsc.cmd", args, cwd, env).spawn()
        }
        result => result,
    };
    let mut child = match spawned {
        Ok(child) => child,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let pid = child.id();
    let mut process_guard = ProcessTreeGuard::new(pid);
    let stdout = child.stdout.take().ok_or_else(|| error("missing stdout"))?;
    let stderr = child.stderr.take().ok_or_else(|| error("missing stderr"))?;
    let mut out_task = tokio::spawn(read_capped(stdout));
    let mut err_task = tokio::spawn(read_capped(stderr));
    let status = match timeout(deadline, child.wait()).await {
        Ok(result) => {
            let status = result?;
            process_guard.disarm();
            status
        }
        Err(_) => {
            if terminate(&mut child, pid).await {
                process_guard.disarm();
            }
            out_task.abort();
            err_task.abort();
            return Err(error(format!(
                "{program} timed out after {} ms",
                deadline.as_millis()
            )));
        }
    };
    let drained = timeout(DRAIN_DEADLINE, async {
        tokio::join!(&mut out_task, &mut err_task)
    })
    .await;
    let (stdout, stderr) = match drained {
        Ok((stdout, stderr)) => (stdout, stderr),
        Err(_) => {
            out_task.abort();
            err_task.abort();
            return Err(error(format!("{program} output pipe drain timed out")));
        }
    };
    let (stdout, out_truncated) = stdout.map_err(|err| error(err.to_string()))??;
    let (stderr, err_truncated) = stderr.map_err(|err| error(err.to_string()))??;
    if out_truncated || err_truncated {
        return Err(error(format!("{program} diagnostic output exceeded 4 MiB")));
    }
    Ok(Some(CompilerOutput {
        status,
        stdout: String::from_utf8_lossy(&stdout).into_owned(),
        stderr: String::from_utf8_lossy(&stderr).into_owned(),
    }))
}

fn finish(
    program: &str,
    output: CompilerOutput,
    entries: Vec<DiagnosticEntry>,
) -> Result<Vec<DiagnosticEntry>, AthenaError> {
    if !output.status.success() && entries.is_empty() {
        let message = format!("{}{}", output.stdout, output.stderr);
        return Err(error(format!(
            "{program} exited with {}: {}",
            output.status,
            crate::truncator::smart_truncate(message.trim(), 4096)
        )));
    }
    Ok(entries)
}

async fn rust_diagnostics(cwd: &Path, enabled: bool) -> Result<Vec<DiagnosticEntry>, AthenaError> {
    if !enabled {
        return Ok(Vec::new());
    }
    // Never contend with the harness builders' Cargo target directories.
    let args = vec![
        "check".into(),
        "--message-format=json".into(),
        "--offline".into(),
        "--locked".into(),
        "--target-dir".into(),
        cwd.join("target/athena-diagnostics")
            .to_string_lossy()
            .into_owned(),
    ];
    let Some(output) = run_compiler("cargo", &args, cwd, &[]).await? else {
        return Ok(Vec::new());
    };
    let entries = output
        .stdout
        .lines()
        .filter_map(parse_rust_diagnostic_line)
        .collect();
    finish("cargo", output, entries)
}

async fn typescript_diagnostics(
    cwd: &Path,
    enabled: bool,
    files: &[PathBuf],
) -> Result<Vec<DiagnosticEntry>, AthenaError> {
    if !enabled {
        return Ok(Vec::new());
    }
    let mut args = vec![
        "--noEmit".into(),
        "--pretty".into(),
        "false".into(),
        "--incremental".into(),
        "true".into(),
        "--tsBuildInfoFile".into(),
        cwd.join("target/athena-diagnostics/typescript.tsbuildinfo")
            .to_string_lossy()
            .into_owned(),
    ];
    if !cwd.join("tsconfig.json").is_file() && cwd.join("jsconfig.json").is_file() {
        args.extend(["--project".into(), "jsconfig.json".into()]);
    } else if !cwd.join("tsconfig.json").is_file() {
        args.extend(files.iter().map(|file| file.to_string_lossy().into_owned()));
    }
    if files.iter().any(|file| {
        matches!(
            file.extension().and_then(|ext| ext.to_str()),
            Some("js" | "jsx" | "mjs" | "cjs")
        )
    }) {
        args.extend(["--allowJs".into(), "--checkJs".into()]);
    }
    let Some(output) = run_compiler("tsc", &args, cwd, &[]).await? else {
        return Ok(Vec::new());
    };
    let entries = output
        .stdout
        .lines()
        .chain(output.stderr.lines())
        .filter_map(parse_typescript_diagnostic_line)
        .collect();
    finish("tsc", output, entries)
}

async fn python_diagnostics(
    cwd: &Path,
    files: &[PathBuf],
) -> Result<Vec<DiagnosticEntry>, AthenaError> {
    if files.is_empty() {
        return Ok(Vec::new());
    }
    // The py_compile CLI exits on its first bad file. Check each path, keeping
    // concurrency bounded and sharing one wall-clock budget across the batch.
    let end = tokio::time::Instant::now() + DEADLINE;
    let results = stream::iter(files.iter().cloned().map(|file: PathBuf| async move {
        let args = vec![
            "-m".into(),
            "py_compile".into(),
            file.to_string_lossy().into_owned(),
        ];
        let env = [(
            "PYTHONPYCACHEPREFIX",
            cwd.join("target/athena-diagnostics/python"),
        )];
        let output = match run_compiler_with_deadline(
            "python",
            &args,
            cwd,
            &env,
            end.saturating_duration_since(tokio::time::Instant::now()),
        )
        .await?
        {
            Some(output) => Some(output),
            None => {
                run_compiler_with_deadline(
                    "python3",
                    &args,
                    cwd,
                    &env,
                    end.saturating_duration_since(tokio::time::Instant::now()),
                )
                .await?
            }
        };
        let Some(output) = output else {
            return Ok(Vec::new());
        };
        let entries = parse_python_diagnostics(&format!("{}\n{}", output.stdout, output.stderr));
        finish("python", output, entries)
    }))
    .buffer_unordered(8)
    .collect::<Vec<_>>()
    .await;
    let mut entries = Vec::new();
    for result in results {
        entries.extend(result?);
    }
    Ok(entries)
}

async fn go_diagnostics(cwd: &Path, enabled: bool) -> Result<Vec<DiagnosticEntry>, AthenaError> {
    if !enabled {
        return Ok(Vec::new());
    }
    let args = vec!["vet".into(), "./...".into()];
    let Some(output) = run_compiler("go", &args, cwd, &[]).await? else {
        return Ok(Vec::new());
    };
    let entries = output
        .stdout
        .lines()
        .chain(output.stderr.lines())
        .filter_map(parse_go_diagnostic_line)
        .collect();
    finish("go", output, entries)
}

/// Collect diagnostics for languages named by changed paths. With no changed
/// paths, root manifests select workspace-wide Rust, TypeScript, and Go checks.
/// Missing optional compiler executables produce no diagnostics.
pub async fn collect_diagnostics(
    cwd: &Path,
    changed_paths: &[PathBuf],
) -> Result<Vec<DiagnosticEntry>, AthenaError> {
    let cwd = strip_verbatim(&cwd.canonicalize()?);
    let files: BTreeSet<_> = changed_paths
        .iter()
        .map(|path| {
            strip_verbatim(&if path.is_absolute() {
                path.to_path_buf()
            } else {
                cwd.join(path)
            })
        })
        .collect();
    let mut rust = false;
    let mut typescript = false;
    let mut go = false;
    let mut ts_files = Vec::new();
    let mut py_files = Vec::new();
    for file in files {
        match file
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or_default()
        {
            "rs" => rust = true,
            "ts" | "tsx" | "mts" | "cts" | "js" | "jsx" | "mjs" | "cjs" => {
                typescript = true;
                if file.is_file() {
                    ts_files.push(file.clone());
                }
            }
            "py" if file.is_file() => py_files.push(file.clone()),
            "go" => go = true,
            _ => {}
        }
        match file
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
        {
            "Cargo.toml" | "Cargo.lock" => rust = true,
            "tsconfig.json" | "jsconfig.json" | "package.json" => typescript = true,
            "go.mod" | "go.sum" => go = true,
            _ => {}
        }
    }
    if changed_paths.is_empty() {
        rust = cwd.join("Cargo.toml").is_file();
        typescript = cwd.join("tsconfig.json").is_file() || cwd.join("jsconfig.json").is_file();
        go = cwd.join("go.mod").is_file();
    }
    // `join!` lets every launched process finish its bounded cleanup even when
    // another compiler fails, instead of dropping in-flight pipe-drain tasks.
    let (rust, typescript, python, go) = tokio::join!(
        rust_diagnostics(&cwd, rust),
        typescript_diagnostics(&cwd, typescript, &ts_files),
        python_diagnostics(&cwd, &py_files),
        go_diagnostics(&cwd, go),
    );
    let mut entries = Vec::new();
    for result in [rust, typescript, python, go] {
        entries.extend(result?);
    }
    Ok(entries)
}

fn file_uri(path: &Path) -> String {
    let path = strip_verbatim(path).to_string_lossy().replace('\\', "/");
    let mut encoded = String::new();
    for byte in path.bytes() {
        if byte.is_ascii_alphanumeric() || b"/-._~:".contains(&byte) {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    if encoded.starts_with("//") {
        format!("file:{encoded}")
    } else if encoded.starts_with('/') {
        format!("file://{encoded}")
    } else {
        format!("file:///{encoded}")
    }
}

async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    value: &Value,
) -> Result<(), AthenaError> {
    let body = serde_json::to_vec(value)?;
    writer
        .write_all(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes())
        .await?;
    writer.write_all(&body).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> Result<Value, AthenaError> {
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        if header.len() >= 8192 {
            return Err(error("LSP headers exceeded 8 KiB"));
        }
        header.push(reader.read_u8().await?);
    }
    let header = std::str::from_utf8(&header).map_err(|_| error("invalid LSP header encoding"))?;
    let length = header
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .ok_or_else(|| error("missing or invalid LSP Content-Length"))?;
    if length > OUTPUT_LIMIT {
        return Err(error("LSP message exceeded 4 MiB"));
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await?;
    Ok(serde_json::from_slice(&body)?)
}

async fn respond_to_server(
    writer: &mut (impl AsyncWrite + Unpin),
    message: &Value,
) -> Result<(), AthenaError> {
    if let (Some(id), Some(method)) = (message.get("id"), message["method"].as_str()) {
        let result = if method == "workspace/configuration" {
            Value::Array(
                message["params"]["items"]
                    .as_array()
                    .map(|items| vec![Value::Null; items.len()])
                    .unwrap_or_default(),
            )
        } else {
            Value::Null
        };
        write_frame(writer, &json!({"jsonrpc":"2.0","id":id,"result":result})).await?;
    }
    Ok(())
}

fn lsp_entries(message: &Value, file: &Path) -> Vec<DiagnosticEntry> {
    message["params"]["diagnostics"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| {
            Some(DiagnosticEntry {
                file: strip_verbatim(file).display().to_string(),
                line: item["range"]["start"]["line"]
                    .as_u64()
                    .map(|n| n as usize + 1),
                column: item["range"]["start"]["character"]
                    .as_u64()
                    .map(|n| n as usize + 1),
                severity: match item["severity"].as_u64().unwrap_or(1) {
                    2 => "warning",
                    3 => "information",
                    4 => "hint",
                    _ => "error",
                }
                .into(),
                code: item.get("code").filter(|code| !code.is_null()).map(|code| {
                    code.as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| code.to_string())
                }),
                message: item["message"].as_str()?.into(),
            })
        })
        .collect()
}

/// Start an optional stdio language server and wait for the first diagnostic
/// publication for this file. LSP positions are converted from zero to one
/// based. The complete handshake/publication is bounded to fifteen seconds.
pub async fn collect_lsp_diagnostics(
    command: &str,
    args: &[String],
    cwd: &Path,
    file_path: &Path,
) -> Result<Vec<DiagnosticEntry>, AthenaError> {
    let cwd = strip_verbatim(&cwd.canonicalize()?);
    let deadline = Instant::now() + DEADLINE;
    let file = strip_verbatim(&if file_path.is_absolute() {
        file_path.to_path_buf()
    } else {
        cwd.join(file_path)
    });
    let text = timeout_at(deadline, async {
        let metadata = tokio::fs::metadata(&file).await?;
        if !metadata.is_file() || metadata.len() > OUTPUT_LIMIT as u64 {
            return Err(error(
                "LSP input must be a regular UTF-8 file no larger than 4 MiB",
            ));
        }
        Ok::<_, AthenaError>(tokio::fs::read_to_string(&file).await?)
    })
    .await
    .map_err(|_| error("LSP file read timed out after 15 seconds"))??;
    let uri = file_uri(&file);
    let mut process = Command::new(strip_verbatim(Path::new(command)));
    process
        .args(args.iter().map(|arg| strip_verbatim(Path::new(arg))))
        .current_dir(&cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    process_group(&mut process);
    let mut child = match process.spawn() {
        Ok(child) => child,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let pid = child.id();
    let mut process_guard = ProcessTreeGuard::new(pid);
    let mut input = child
        .stdin
        .take()
        .ok_or_else(|| error("missing LSP stdin"))?;
    let mut output = child
        .stdout
        .take()
        .ok_or_else(|| error("missing LSP stdout"))?;
    let result = timeout_at(deadline, async {
        write_frame(&mut input, &json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"processId":null,"rootUri":file_uri(&cwd),"capabilities":{}}})).await?;
        loop {
            let message = read_frame(&mut output).await?;
            if message["id"] == 1 && message.get("method").is_none() {
                if let Some(failure) = message.get("error") { return Err(error(format!("LSP initialize failed: {failure}"))); }
                break;
            }
            respond_to_server(&mut input, &message).await?;
        }
        write_frame(&mut input, &json!({"jsonrpc":"2.0","method":"initialized","params":{}})).await?;
        let language = match file.extension().and_then(|ext| ext.to_str()).unwrap_or_default() {
            "rs" => "rust", "ts" | "mts" | "cts" => "typescript", "tsx" => "typescriptreact",
            "js" | "mjs" | "cjs" => "javascript", "jsx" => "javascriptreact", "py" => "python", "go" => "go", _ => "plaintext",
        };
        write_frame(&mut input, &json!({"jsonrpc":"2.0","method":"textDocument/didOpen","params":{"textDocument":{"uri":uri,"languageId":language,"version":1,"text":text}}})).await?;
        loop {
            let message = read_frame(&mut output).await?;
            if message["method"] == "textDocument/publishDiagnostics" && message["params"]["uri"] == uri {
                if message["params"]["version"].as_i64().is_some_and(|version| version < 1) { continue; }
                if !message["params"]["diagnostics"].is_array() { return Err(error("LSP publication has no diagnostics array")); }
                return Ok(lsp_entries(&message, &file));
            }
            respond_to_server(&mut input, &message).await?;
        }
    }).await;
    drop(input);
    drop(output);
    if terminate(&mut child, pid).await {
        process_guard.disarm();
    }
    result.map_err(|_| error("LSP diagnostics timed out after 15 seconds"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_json_uses_primary_span_and_ignores_build_artifacts() {
        let line = json!({"reason":"compiler-message","message":{"level":"error","code":{"code":"E0308"},"message":"mismatched types","spans":[{"is_primary":false,"file_name":"other.rs","line_start":1,"column_start":1},{"is_primary":true,"file_name":"src/lib.rs","line_start":7,"column_start":13}]}}).to_string();
        let entry = parse_rust_diagnostic_line(&line).unwrap();
        assert_eq!(entry.file, "src/lib.rs");
        assert_eq!((entry.line, entry.column), (Some(7), Some(13)));
        assert_eq!(entry.code.as_deref(), Some("E0308"));
        assert_eq!(entry.severity, "error");
        assert!(parse_rust_diagnostic_line(r#"{"reason":"compiler-artifact"}"#).is_none());
        assert!(parse_rust_diagnostic_line("not json").is_none());
    }

    #[test]
    fn typescript_and_go_parsers_preserve_windows_paths() {
        let entry = parse_typescript_diagnostic_line(
            r"C:\work dir\app.ts(12,3): error TS2322: Type 'number' is not assignable.",
        )
        .unwrap();
        assert_eq!(entry.file, r"C:\work dir\app.ts");
        assert_eq!((entry.line, entry.column), (Some(12), Some(3)));
        assert_eq!(entry.code.as_deref(), Some("TS2322"));
        let entry =
            parse_go_diagnostic_line(r"C:\work\main.go:4:8: printf format mismatch").unwrap();
        assert_eq!(entry.file, r"C:\work\main.go");
        assert_eq!((entry.line, entry.column), (Some(4), Some(8)));
        let nested = parse_go_diagnostic_line("app.go:2:3: see other.go:7:9: note").unwrap();
        assert_eq!(nested.file, "app.go");
        assert_eq!((nested.line, nested.column), (Some(2), Some(3)));
        assert_eq!(nested.message, "see other.go:7:9: note");
        assert!(parse_typescript_diagnostic_line("Found 1 error.").is_none());
    }

    #[test]
    fn python_syntax_error_and_uri_encoding() {
        let entries = parse_python_diagnostics(
            "  File \"app.py\", line 3\n    if True\n           ^\nSyntaxError: expected ':'\n",
        );
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].file, "app.py");
        assert_eq!(entries[0].line, Some(3));
        assert_eq!(entries[0].message, "expected ':'");
        assert_eq!(
            file_uri(Path::new(r"C:\a b\x#.rs")),
            "file:///C:/a%20b/x%23.rs"
        );
        assert_eq!(
            strip_verbatim(Path::new(r"\\?\C:\a")),
            PathBuf::from(r"C:\a")
        );
    }

    #[tokio::test]
    async fn optional_missing_compiler_and_lsp_are_empty() {
        let directory = tempfile::tempdir().unwrap();
        let missing = directory
            .path()
            .join("not-an-installed-compiler")
            .to_string_lossy()
            .into_owned();
        assert!(run_compiler(&missing, &[], directory.path(), &[])
            .await
            .unwrap()
            .is_none());
        std::fs::write(directory.path().join("app.rs"), "fn main() {}").unwrap();
        assert!(
            collect_lsp_diagnostics(&missing, &[], directory.path(), Path::new("app.rs"))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            collect_diagnostics(directory.path(), &[PathBuf::from("notes.txt")])
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn lsp_rejects_nonfiles_and_oversized_inputs_before_spawning() {
        let directory = tempfile::tempdir().unwrap();
        let result = collect_lsp_diagnostics(
            "not-an-installed-lsp",
            &[],
            directory.path(),
            Path::new("."),
        )
        .await;
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("regular UTF-8 file"));
        let path = directory.path().join("large.rs");
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(OUTPUT_LIMIT as u64 + 1).unwrap();
        assert!(
            collect_lsp_diagnostics("not-an-installed-lsp", &[], directory.path(), &path)
                .await
                .unwrap_err()
                .to_string()
                .contains("4 MiB")
        );
    }

    #[tokio::test]
    async fn typescript_composite_project_checks_with_isolated_cache_if_installed() {
        let directory = tempfile::tempdir().unwrap();
        if run_compiler("tsc", &["--version".into()], directory.path(), &[])
            .await
            .unwrap()
            .is_none()
        {
            return;
        }
        std::fs::write(
            directory.path().join("tsconfig.json"),
            r#"{"compilerOptions":{"composite":true},"files":["app.ts"]}"#,
        )
        .unwrap();
        std::fs::write(
            directory.path().join("app.ts"),
            "const value: string = 1;\n",
        )
        .unwrap();
        let entries = collect_diagnostics(directory.path(), &[PathBuf::from("app.ts")])
            .await
            .unwrap();
        assert!(entries
            .iter()
            .any(|entry| entry.code.as_deref() == Some("TS2322")));
        assert!(!directory.path().join("tsconfig.tsbuildinfo").exists());
        assert_eq!(
            std::fs::read_to_string(directory.path().join("app.ts")).unwrap(),
            "const value: string = 1;\n"
        );
    }

    #[tokio::test]
    async fn framing_uses_byte_lengths_and_rejects_oversized_messages() {
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        let expected = json!({"message":"Unicode: λ 🦀"});
        write_frame(&mut writer, &expected).await.unwrap();
        assert_eq!(read_frame(&mut reader).await.unwrap(), expected);
        writer
            .write_all(b"Content-Length: 99999999\r\n\r\n")
            .await
            .unwrap();
        assert!(read_frame(&mut reader)
            .await
            .unwrap_err()
            .to_string()
            .contains("exceeded"));
    }

    #[tokio::test]
    async fn framing_counts_bytes_not_chars_for_multibyte_chunked_bodies() {
        let body = serde_json::to_vec(&json!({"message":"λ🦀λ tail"})).unwrap();
        // Split inside a multi-byte UTF-8 sequence so a char-count frame would
        // truncate the body mid-character.
        let split = body
            .iter()
            .position(|byte| byte & 0xc0 == 0xc0)
            .expect("body contains multi-byte UTF-8")
            + 1;
        let (mut writer, mut reader) = tokio::io::duplex(8);
        let header = format!("Content-Length: {}\r\n\r\n", body.len());
        let producer = tokio::spawn(async move {
            writer.write_all(header.as_bytes()).await.unwrap();
            writer.write_all(&body[..split]).await.unwrap();
            writer.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            writer.write_all(&body[split..]).await.unwrap();
            writer.flush().await.unwrap();
        });
        let parsed = read_frame(&mut reader).await.unwrap();
        producer.await.unwrap();
        assert!(parsed["message"].as_str().unwrap().contains("λ🦀λ"));
        assert_eq!(parsed, json!({"message":"λ🦀λ tail"}));
    }

    #[test]
    fn compiler_process_fixture() {
        use std::io::{Read, Write};
        let marker = Path::new(".athena-compiler-test-server");
        let Ok(mode) = std::fs::read_to_string(marker) else {
            return;
        };
        if std::env::var_os("ATHENA_COMPILER_PIPE_HOLDER").is_some() {
            std::fs::write(".athena-compiler-holder-ready", "ready").unwrap();
            let started = std::time::Instant::now();
            while marker.exists()
                && !Path::new(".athena-compiler-holder-release").exists()
                && started.elapsed() < Duration::from_secs(2)
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            return;
        }
        let mut input = Vec::new();
        std::io::stdin().read_to_end(&mut input).unwrap();
        assert!(input.is_empty(), "compiler stdin must be null");
        if mode == "timeout" {
            std::thread::sleep(Duration::from_secs(2));
            return;
        }
        if mode == "pipes" {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--quiet",
                    "--exact",
                    "diagnostics::tests::compiler_process_fixture",
                    "--nocapture",
                ])
                .env("ATHENA_COMPILER_PIPE_HOLDER", "1")
                .stdin(Stdio::null())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
            let started = std::time::Instant::now();
            while !Path::new(".athena-compiler-holder-ready").exists()
                && started.elapsed() < Duration::from_secs(1)
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            if !Path::new(".athena-compiler-holder-ready").exists() {
                let _ = child.kill();
            }
            std::process::exit(0);
        }
        println!("src/app.ts(4,2): error TS2322: mock compiler diagnostic");
        eprintln!("mock compiler stderr");
        std::io::stdout().flush().unwrap();
        std::io::stderr().flush().unwrap();
        std::process::exit(1);
    }

    fn compiler_fixture_args() -> Vec<String> {
        [
            "--quiet",
            "--exact",
            "diagnostics::tests::compiler_process_fixture",
            "--nocapture",
        ]
        .map(str::to_owned)
        .into()
    }

    #[tokio::test]
    async fn compiler_process_null_stdin_and_nonzero_diagnostics() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join(".athena-compiler-test-server"),
            "nonzero",
        )
        .unwrap();
        let command = std::env::current_exe().unwrap();
        let output = run_compiler(
            command.to_str().unwrap(),
            &compiler_fixture_args(),
            directory.path(),
            &[],
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!output.status.success());
        assert!(output.stderr.contains("mock compiler stderr"));
        let entries: Vec<_> = output
            .stdout
            .lines()
            .filter_map(parse_typescript_diagnostic_line)
            .collect();
        assert_eq!(finish("mock", output, entries).unwrap()[0].line, Some(4));
    }

    #[tokio::test]
    async fn compiler_process_timeout_is_short_and_bounded() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join(".athena-compiler-test-server"),
            "timeout",
        )
        .unwrap();
        let command = std::env::current_exe().unwrap();
        let started = std::time::Instant::now();
        let result = run_compiler_with_deadline(
            command.to_str().unwrap(),
            &compiler_fixture_args(),
            directory.path(),
            &[],
            Duration::from_millis(50),
        )
        .await;
        assert!(result.err().unwrap().to_string().contains("timed out"));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn compiler_process_inherited_pipe_drain_is_bounded() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join(".athena-compiler-test-server"),
            "pipes",
        )
        .unwrap();
        let command = std::env::current_exe().unwrap();
        let started = std::time::Instant::now();
        let result = run_compiler_with_deadline(
            command.to_str().unwrap(),
            &compiler_fixture_args(),
            directory.path(),
            &[],
            Duration::from_secs(2),
        )
        .await;
        // Release any surviving descendant even on platforms where killing a
        // parent that has already exited cannot find its former descendants.
        std::fs::write(
            directory.path().join(".athena-compiler-holder-release"),
            "release",
        )
        .unwrap();
        assert!(result
            .err()
            .unwrap()
            .to_string()
            .contains("pipe drain timed out"));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    // The same test binary supplies a portable language-server fixture. The
    // marker exists only in the parent test's TempDir, so ordinary test runs
    // execute this test immediately without reading from stdin.
    #[test]
    fn stdio_lsp_fixture() {
        if !Path::new(".athena-lsp-test-server").is_file() {
            return;
        }
        use std::io::{Read, Write};
        fn read(input: &mut impl Read) -> Value {
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                input.read_exact(&mut byte).unwrap();
                header.push(byte[0]);
            }
            let header = String::from_utf8(header).unwrap();
            let length: usize = header
                .lines()
                .find_map(|line| line.strip_prefix("Content-Length: "))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let mut body = vec![0; length];
            input.read_exact(&mut body).unwrap();
            serde_json::from_slice(&body).unwrap()
        }
        fn send(output: &mut impl Write, message: Value) {
            let body = serde_json::to_vec(&message).unwrap();
            write!(output, "Content-Length: {}\r\n\r\n", body.len()).unwrap();
            output.write_all(&body).unwrap();
            output.flush().unwrap();
        }
        let mut input = std::io::stdin().lock();
        let mut output = std::io::stdout().lock();
        assert_eq!(read(&mut input)["method"], "initialize");
        send(
            &mut output,
            json!({"jsonrpc":"2.0","id":1,"result":{"capabilities":{"textDocumentSync":1}}}),
        );
        assert_eq!(read(&mut input)["method"], "initialized");
        let opened = read(&mut input);
        assert_eq!(opened["method"], "textDocument/didOpen");
        assert_eq!(opened["params"]["textDocument"]["text"], "let x = λ;\n");
        send(
            &mut output,
            json!({"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///unrelated.rs","diagnostics":[]}}),
        );
        send(
            &mut output,
            json!({"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":opened["params"]["textDocument"]["uri"],"version":1,"diagnostics":[{"range":{"start":{"line":2,"character":4},"end":{"line":2,"character":5}},"severity":2,"code":42,"message":"unused λ"}]}}),
        );
    }

    #[tokio::test]
    async fn stdio_lsp_content_length_round_trip() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join(".athena-lsp-test-server"), "fixture").unwrap();
        std::fs::write(directory.path().join("app.rs"), "let x = λ;\n").unwrap();
        let command = std::env::current_exe().unwrap();
        let args = [
            "--quiet",
            "--exact",
            "diagnostics::tests::stdio_lsp_fixture",
            "--nocapture",
        ]
        .map(str::to_owned);
        let entries = collect_lsp_diagnostics(
            command.to_str().unwrap(),
            &args,
            directory.path(),
            Path::new("app.rs"),
        )
        .await
        .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!((entries[0].line, entries[0].column), (Some(3), Some(5)));
        assert_eq!(entries[0].severity, "warning");
        assert_eq!(entries[0].code.as_deref(), Some("42"));
        assert_eq!(entries[0].message, "unused λ");
    }
}
