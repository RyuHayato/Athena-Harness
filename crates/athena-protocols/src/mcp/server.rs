//! MCP stdio endpoint. Only `rpc::write` writes to the supplied output stream.
use std::{path::PathBuf, sync::Arc, time::Duration};
use athena_contract::{ApprovalDecision, AthenaError, HarnessEvent, HarnessKernel, MemoryCategory, MemoryEngine, MemoryEntry, MemoryQuery, ModelTarget, StreamDelta, SubagentSpec, TaskPhase, TrajectoryFormat};
use chrono::Utc;
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::{io::{AsyncRead, AsyncWrite}, task::JoinSet, time::timeout};
use super::{client::PROTOCOL_VERSION, rpc::{self, RpcReader}};
use crate::bench;

pub async fn serve_stdio(kernel: Arc<dyn HarnessKernel>) -> Result<(), AthenaError> {
    serve(tokio::io::stdin(), tokio::io::stdout(), kernel).await
}

pub async fn serve<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(reader: R, mut writer: W, kernel: Arc<dyn HarnessKernel>) -> Result<(), AthenaError> {
    let mut reader = RpcReader::new(reader);
    let mut initialized = false;
    let mut eof = false;
    let mut requests = JoinSet::new();
    loop {
        tokio::select! {
            incoming = reader.next(), if !eof => {
                let message = match incoming {
                    Ok(Some(message)) => message,
                    Ok(None) => { eof = true; continue; },
                    Err(AthenaError::Serde(_)) => { rpc::write(&mut writer, &rpc::error(Value::Null, -32700, "Parse error")).await?; continue; },
                    Err(error) => return Err(error),
                };
                let id = message.get("id").cloned();
                if !rpc::validate_request(&message) {
                    rpc::write(&mut writer, &rpc::error(id.unwrap_or(Value::Null), -32600, "Invalid Request")).await?; continue;
                }
                let method = message["method"].as_str().unwrap_or_default();
                if method == "initialize" {
                    if let Some(id) = id {
                        initialized = true;
                        rpc::write(&mut writer, &rpc::success(id, json!({
                            "protocolVersion":PROTOCOL_VERSION, "capabilities":{"tools":{"listChanged":false}},
                            "serverInfo":{"name":"athena-harness","version":env!("CARGO_PKG_VERSION")}
                        }))).await?;
                    }
                    continue;
                }
                let Some(id) = id else { continue };
                if !initialized {
                    rpc::write(&mut writer, &rpc::error(id, -32002, "Initialize the MCP session first")).await?; continue;
                }
                match method {
                    "ping" => rpc::write(&mut writer, &rpc::success(id, json!({}))).await?,
                    "tools/list" => rpc::write(&mut writer, &rpc::success(id, json!({"tools":tool_definitions()}))).await?,
                    "tools/call" => {
                        if requests.len() >= 32 {
                            rpc::write(&mut writer, &rpc::error(id, -32000, "Too many concurrent requests")).await?; continue;
                        }
                        let kernel = kernel.clone();
                        let params = message.get("params").cloned().unwrap_or(Value::Null);
                        requests.spawn(async move {
                            let result = timeout(Duration::from_secs(300), call_tool(kernel, params)).await;
                            match result {
                                Ok(Ok(result)) => rpc::success(id, result),
                                Ok(Err(error)) => rpc::success(id, json!({"isError":true,"content":[{"type":"text","text":error.to_string()}]})),
                                Err(_) => rpc::error(id, -32000, "Task timed out after 300 seconds"),
                            }
                        });
                    }
                    _ => rpc::write(&mut writer, &rpc::error(id, -32601, "Method not found")).await?,
                }
            }
            completed = requests.join_next(), if !requests.is_empty() => {
                if let Some(completed) = completed {
                    let response = completed.map_err(|e| AthenaError::Protocol(format!("MCP request task failed: {e}")))?;
                    rpc::write(&mut writer, &response).await?;
                }
            }
            else => break,
        }
    }
    Ok(())
}

pub fn tool_definitions() -> Value {
    json!([
        {"name":"athena_delegate_task","description":"Delegate a task to an Athena model session. Resume using sessionId.",
         "inputSchema":{"type":"object","properties":{"prompt":{"type":"string"},"cwd":{"type":"string"},"sessionId":{"type":"string"},"model":{"type":"string"}},"required":["prompt"]}},
        {"name":"athena_search_sessions","description":"Search saved Athena sessions.","annotations":{"readOnlyHint":true},
         "inputSchema":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}},
        {"name":"athena_resolve_approval","description":"Resolve a queued Athena tool permission.",
         "inputSchema":{"type":"object","properties":{"sessionId":{"type":"string"},"requestId":{"type":"string"},"decision":{"type":"object","description":"ApprovalDecision: action allow_once, allow_prefix with prefix, or deny with optional feedback"}},"required":["sessionId","requestId","decision"]}},
        {"name":"athena_swarm_fanout","description":"Run parallel, isolated Athena subagents from structured task specs.",
         "inputSchema":{"type":"object","properties":{"cwd":{"type":"string"},"specs":{"type":"array","items":{"type":"object"}},"maxConcurrency":{"type":"integer","minimum":1}},"required":["cwd","specs"]}},
        {"name":"athena_export_trajectory","description":"Export a completed or active session trajectory.",
         "inputSchema":{"type":"object","properties":{"sessionId":{"type":"string"},"format":{"type":"string","enum":["atropos_jsonl","openhands_jsonl","markdown"]}},"required":["sessionId","format"]}},
        {"name":"athena_discover_models","description":"Discover models available from a configured provider endpoint.",
         "inputSchema":{"type":"object","properties":{"baseUrl":{"type":"string"}}}},
        {"name":"athena_memory_remember","description":"Persist a durable memory entry in Athena's workspace memory graph.",
         "inputSchema":{"type":"object","properties":{"category":{"type":"string","enum":["architecture-fact","user-preference","bug-postmortem","command-recipe"]},"key":{"type":"string"},"content":{"type":"string"},"confidence":{"type":"number","minimum":0,"maximum":1},"global":{"type":"boolean","description":"Store without a workspace scope"},"workspace":{"type":"string"},"sessionId":{"type":"string"}},"required":["category","key","content"]}},
        {"name":"athena_memory_recall","description":"Recall durable memory entries ranked for the query. Global entries are always considered; workspace scoping applies unless global=true.",
         "annotations":{"readOnlyHint":true},
         "inputSchema":{"type":"object","properties":{"query":{"type":"string"},"category":{"type":"string","enum":["architecture-fact","user-preference","bug-postmortem","command-recipe"]},"limit":{"type":"integer","minimum":1,"maximum":100},"global":{"type":"boolean"},"workspace":{"type":"string"}},"required":["query"]}},
        {"name":"athena_run_benchmark","description":"Run a pass@k / pass^k benchmark suite of EvalTaskSpec entries and return an EvalSuiteReport.",
         "inputSchema":{"type":"object","properties":{"tasks":{"type":"array","items":{"type":"object","properties":{"id":{"type":"string"},"prompt":{"type":"string"},"seed_files":{"type":"object","additionalProperties":{"type":"string"}},"assertions":{"type":"array","items":{"type":"object"}},"timeout_secs":{"type":"integer","minimum":1}},"required":["prompt"]}},"k":{"type":"integer","minimum":1,"maximum":64},"maxConcurrency":{"type":"integer","minimum":1,"maximum":64}},"required":["tasks"]}}
    ])
}

const MEMORY_CATEGORIES: &[(&str, MemoryCategory)] = &[
    ("architecture-fact", MemoryCategory::ArchitectureFact),
    ("user-preference", MemoryCategory::UserPreference),
    ("bug-postmortem", MemoryCategory::BugPostmortem),
    ("command-recipe", MemoryCategory::CommandRecipe),
];

fn parse_memory_category(value: Option<&str>) -> Result<MemoryCategory, AthenaError> {
    let raw = value.filter(|s| !s.trim().is_empty())
        .ok_or_else(|| AthenaError::Protocol("Missing memory category".into()))?;
    let normalized = raw.trim().to_ascii_lowercase().replace('_', "-");
    MEMORY_CATEGORIES.iter()
        .find(|(name, _)| *name == normalized)
        .map(|(_, category)| *category)
        .ok_or_else(|| AthenaError::Protocol(format!(
            "Unknown memory category `{raw}`; expected one of {}",
            MEMORY_CATEGORIES.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(", ")
        )))
}

fn memory_engine(kernel: &Arc<dyn HarnessKernel>) -> Result<Arc<dyn MemoryEngine>, AthenaError> {
    kernel.memory_engine().ok_or_else(|| AthenaError::Tool {
        tool: "memory".into(),
        message: "memory engine not configured; attach AthenaMemoryStore with AthenaKernel::open(..).with_memory(..)".into(),
    })
}

/// Resolve the effective workspace scope: explicit `workspace`, else the process cwd,
/// unless `global` opts the entry or query out of workspace scoping entirely.
fn memory_scope(args: &Value) -> Result<Option<PathBuf>, AthenaError> {
    if args.get("global").and_then(Value::as_bool).unwrap_or(false) { return Ok(None); }
    Ok(Some(match args.get("workspace").and_then(Value::as_str) {
        Some(path) if !path.trim().is_empty() => PathBuf::from(path),
        _ => std::env::current_dir()?,
    }))
}

fn required<'a>(args: &'a Value, name: &str) -> Result<&'a str, AthenaError> {
    args[name].as_str().filter(|s| !s.trim().is_empty()).ok_or_else(|| AthenaError::Protocol(format!("Missing nonempty {name}")))
}

async fn call_tool(kernel: Arc<dyn HarnessKernel>, params: Value) -> Result<Value, AthenaError> {
    let args = &params["arguments"];
    let result = match required(&params, "name")? {
        "athena_search_sessions" => serde_json::to_value(kernel.search_sessions(required(args, "query")?).await?)?,
        "athena_resolve_approval" => {
            let session = kernel.resume_session(required(args, "sessionId")?).await?;
            let decision: ApprovalDecision = serde_json::from_value(args["decision"].clone())?;
            session.resolve_approval(required(args, "requestId")?, decision).await?;
            json!({"resolved":true})
        }
        "athena_delegate_task" => {
            let prompt = required(args, "prompt")?.to_string();
            let session = if let Some(id) = args["sessionId"].as_str() { kernel.resume_session(id).await? } else {
                let mut target = ModelTarget::gpt_6_1_sol_default();
                if let Some(model) = args["model"].as_str() { target.model_id = model.into(); }
                let cwd = args["cwd"].as_str().map(PathBuf::from).unwrap_or(std::env::current_dir()?);
                kernel.create_session(cwd, target).await?
            };
            let mut stream = session.submit_prompt(prompt, TaskPhase::Implement).await?;
            let mut text = String::new();
            let mut approvals = Vec::new();
            while let Some(event) = stream.next().await {
                match event? {
                    HarnessEvent::StreamDelta { delta: StreamDelta::TextDelta { delta }, .. } => {
                        if text.len() + delta.len() > 1024 * 1024 { return Err(AthenaError::Protocol("Delegated task response exceeds 1 MiB".into())); }
                        text.push_str(&delta);
                    }
                    HarnessEvent::ApprovalQueued { request, .. } => approvals.push(request),
                    _ => {}
                }
            }
            json!({"sessionId":session.session_id(),"text":text,"pendingApprovals":approvals})
        }
        "athena_swarm_fanout" => {
            let cwd = PathBuf::from(required(args, "cwd")?);
            let specs: Vec<SubagentSpec> = serde_json::from_value(args["specs"].clone())?;
            if specs.is_empty() || specs.len() > 128 {
                return Err(AthenaError::Protocol("specs must contain between 1 and 128 subagents".into()));
            }
            let max_concurrency = args.get("maxConcurrency").and_then(Value::as_u64).unwrap_or(3).clamp(1, 64) as usize;
            serde_json::to_value(kernel.run_swarm(cwd, specs, max_concurrency).await?)?
        }
        "athena_export_trajectory" => {
            let session_id = required(args, "sessionId")?;
            let format = match required(args, "format")? {
                "atropos_jsonl" => TrajectoryFormat::AtroposJsonl,
                "openhands_jsonl" => TrajectoryFormat::OpenhandsJsonl,
                "markdown" => TrajectoryFormat::Markdown,
                other => return Err(AthenaError::Protocol(format!("Unsupported trajectory format `{other}`"))),
            };
            json!({"sessionId":session_id,"format":required(args, "format")?,"trajectory":kernel.export_trajectory(session_id, format).await?})
        }
        "athena_discover_models" => {
            let base_url = args.get("baseUrl").and_then(Value::as_str);
            serde_json::to_value(kernel.discover_models(base_url).await?)?
        }
        "athena_memory_remember" => {
            let engine = memory_engine(&kernel)?;
            let entry = MemoryEntry {
                id: String::new(),
                workspace: memory_scope(args)?,
                category: parse_memory_category(args.get("category").and_then(Value::as_str))?,
                key: required(args, "key")?.to_owned(),
                content: required(args, "content")?.to_owned(),
                confidence: args.get("confidence").and_then(Value::as_f64).map(|value| value as f32).unwrap_or(1.0).clamp(0.0, 1.0),
                provenance_session_id: args.get("sessionId").and_then(Value::as_str).map(str::to_owned),
                updated_at: Utc::now(),
                superseded_by: None,
            };
            let id = engine.remember(entry).await?;
            json!({"remembered":true,"id":id})
        }
        "athena_memory_recall" => {
            let engine = memory_engine(&kernel)?;
            let query = MemoryQuery {
                query: required(args, "query")?.to_owned(),
                workspace: memory_scope(args)?,
                category: match args.get("category").and_then(Value::as_str) {
                    Some(raw) => Some(parse_memory_category(Some(raw))?),
                    None => None,
                },
                limit: args.get("limit").and_then(Value::as_u64).unwrap_or(10).clamp(1, 100) as usize,
            };
            let entries = engine.recall(&query).await?;
            serde_json::to_value(entries)?
        }
        "athena_run_benchmark" => {
            let tasks = bench::parse_eval_tasks(args)?;
            let k = bench::parse_k(args);
            let max_concurrency = bench::parse_concurrency(args);
            serde_json::to_value(kernel.run_eval_suite(tasks, k, max_concurrency).await?)?
        }
        other => return Err(AthenaError::Protocol(format!("Unknown MCP tool {other}"))),
    };
    Ok(json!({"isError":false,"content":[{"type":"text","text":serde_json::to_string(&result)?}],"structuredContent":{"result":result}}))
}
