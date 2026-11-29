//! Best-effort model discovery and PATH lookup for sanctioned CLI bridges.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use athena_contract::{AthenaError, DiscoveredModel as ContractDiscoveredModel, WireProtocol};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, AUTHORIZATION};
use reqwest::Client;
use serde_json::Value;

const DEFAULT_OPENAI_BASE: &str = "https://api.openai.com";
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(3);
/// Model catalogs are small JSON documents; a 4 MiB bound defeats gzip bombs.
const DISCOVERY_MAX_BODY_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq)]
pub struct DiscoveredModel {
    pub id: String,
    pub context_length: Option<usize>,
    pub max_output_tokens: Option<usize>,
    pub supports_native_tools: Option<bool>,
    pub supports_reasoning_content: Option<bool>,
    /// Advertised API feature names, retained for provider-specific consumers.
    pub capabilities: Vec<String>,
}

/// Fetch an OpenAI-compatible model catalog. A three-second request bound keeps
/// optional discovery from stalling application startup on offline endpoints.
pub async fn discover_models(
    client: &Client,
    base_url: Option<&str>,
    api_key: Option<&str>,
    custom_headers: &BTreeMap<String, String>,
) -> Result<Vec<DiscoveredModel>, AthenaError> {
    let endpoint =
        crate::transport::endpoint(base_url.unwrap_or(DEFAULT_OPENAI_BASE), "/v1/models");
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    if let Some(key) = api_key {
        let mut value = HeaderValue::from_str(&format!("Bearer {key}"))
            .map_err(|_| AthenaError::Config("invalid discovery credential header".into()))?;
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
    }
    for (name, value) in custom_headers {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| AthenaError::Config("invalid custom discovery header name".into()))?;
        let mut value = HeaderValue::from_str(value)
            .map_err(|_| AthenaError::Config("invalid custom discovery header value".into()))?;
        let lowered = name.as_str().to_ascii_lowercase();
        if lowered == "authorization" || lowered == "x-api-key" || lowered == "api-key" {
            value.set_sensitive(true);
        }
        headers.insert(name, value);
    }
    let response = client
        .get(endpoint)
        .headers(headers)
        .timeout(DISCOVERY_TIMEOUT)
        .send()
        .await
        .map_err(|_| AthenaError::Provider {
            provider: "model-discovery".into(),
            status: None,
            retry_after_secs: None,
            message: "model discovery request failed or timed out".into(),
        })?;
    if !response.status().is_success() {
        return Err(AthenaError::Provider {
            provider: "model-discovery".into(),
            status: Some(response.status().as_u16()),
            retry_after_secs: response
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok())
                .and_then(crate::transport::retry_after),
            message: format!("model discovery returned HTTP {}", response.status()),
        });
    }
    let value = crate::transport::read_json_body(response, DISCOVERY_MAX_BODY_BYTES, "model discovery")
        .await?;
    parse_models(value)
}

pub fn into_contract_models(
    provider_id: &str,
    wire_protocol: WireProtocol,
    models: Vec<DiscoveredModel>,
) -> Vec<ContractDiscoveredModel> {
    models
        .into_iter()
        .map(|model| ContractDiscoveredModel {
            provider_id: provider_id.to_owned(),
            model_id: model.id,
            wire_protocol,
            context_window: model.context_length,
            supports_tools: model.supports_native_tools,
        })
        .collect()
}

/// Parse common OpenAI, vLLM, OpenRouter, and Ollama catalog envelopes.
pub fn parse_models(value: Value) -> Result<Vec<DiscoveredModel>, AthenaError> {
    let entries = value
        .as_array()
        .or_else(|| value["data"].as_array())
        .or_else(|| value["models"].as_array())
        .ok_or_else(|| AthenaError::Protocol("model catalog has no models/data array".into()))?;
    let mut models = Vec::with_capacity(entries.len());
    for entry in entries {
        let id = ["id", "name", "model"]
            .iter()
            .find_map(|key| entry[key].as_str().filter(|value| !value.is_empty()))
            .or_else(|| entry["model_name"].as_str())
            .map(str::to_owned);
        let Some(id) = id else {
            continue;
        };
        let context_length = find_number(
            entry,
            &[
                "context_length",
                "max_model_len",
                "input_token_limit",
                "context_window",
                "max_context_tokens",
                "num_ctx",
            ],
        );
        let max_output_tokens = find_number(
            entry,
            &[
                "max_output_tokens",
                "max_completion_tokens",
                "output_token_limit",
                "max_tokens",
            ],
        );
        let mut capabilities = Vec::new();
        collect_capabilities(entry, &mut capabilities);
        capabilities.sort();
        capabilities.dedup();
        let supports_native_tools = explicit_bool(
            entry,
            &[
                "supports_tools",
                "tool_calling",
                "function_calling",
                "tools",
            ],
        )
        .or_else(|| {
            capabilities
                .iter()
                .any(|feature| {
                    matches!(
                        feature.to_ascii_lowercase().as_str(),
                        "tools" | "tool_use" | "function_calling" | "tool_calls"
                    )
                })
                .then_some(true)
        });
        let supports_reasoning_content = explicit_bool(
            entry,
            &[
                "supports_reasoning_content",
                "reasoning_content",
                "reasoning",
            ],
        )
        .or_else(|| {
            capabilities
                .iter()
                .any(|feature| {
                    matches!(
                        feature.to_ascii_lowercase().as_str(),
                        "reasoning" | "reasoning_content" | "thinking"
                    )
                })
                .then_some(true)
        });
        models.push(DiscoveredModel {
            id,
            context_length,
            max_output_tokens,
            supports_native_tools,
            supports_reasoning_content,
            capabilities,
        });
    }
    Ok(models)
}

fn find_number(value: &Value, keys: &[&str]) -> Option<usize> {
    for key in keys {
        if let Some(number) = value.get(key).and_then(value_as_usize) {
            return Some(number);
        }
    }
    for container in [
        "metadata",
        "model_info",
        "limits",
        "top_provider",
        "details",
    ] {
        if let Some(nested) = value.get(container) {
            if let Some(number) = find_number(nested, keys) {
                return Some(number);
            }
        }
    }
    None
}

fn value_as_usize(value: &Value) -> Option<usize> {
    value
        .as_u64()
        .and_then(|number| usize::try_from(number).ok())
        .or_else(|| value.as_str()?.parse().ok())
}

fn explicit_bool(value: &Value, keys: &[&str]) -> Option<bool> {
    for key in keys {
        if let Some(flag) = value.get(key).and_then(Value::as_bool) {
            return Some(flag);
        }
        if let Some(flags) = value.get("capabilities") {
            if let Some(flag) = flags.get(key).and_then(Value::as_bool) {
                return Some(flag);
            }
        }
    }
    None
}

fn collect_capabilities(value: &Value, output: &mut Vec<String>) {
    for key in ["supported_parameters", "capabilities", "features"] {
        match value.get(key) {
            Some(Value::Array(items)) => {
                output.extend(items.iter().filter_map(Value::as_str).map(str::to_owned))
            }
            Some(Value::Object(items)) => {
                output.extend(items.iter().filter_map(|(name, enabled)| {
                    enabled
                        .as_bool()
                        .filter(|enabled| *enabled)
                        .map(|_| name.clone())
                }))
            }
            _ => {}
        }
    }
    for container in ["details", "metadata", "model_info", "top_provider"] {
        if let Some(nested) = value.get(container) {
            collect_capabilities(nested, output);
        }
    }
}

/// Resolve a bridge command or cli:// URI through PATH. When hint is absent,
/// provider aliases select the corresponding sanctioned executable.
pub fn detect_cli_executable(provider_id: &str, hint: Option<&str>) -> Option<PathBuf> {
    let command = hint
        .map(str::trim)
        .filter(|hint| !hint.is_empty())
        .map(|hint| hint.strip_prefix("cli://").unwrap_or(hint))
        .or_else(|| canonical_cli_name(provider_id))?;
    find_executable(command)
}

pub(crate) fn canonical_cli_name(provider: &str) -> Option<&'static str> {
    match provider
        .trim_start_matches("cli://")
        .to_ascii_lowercase()
        .as_str()
    {
        "agy" | "antigravity" | "google-antigravity" => Some("agy"),
        "claude" | "anthropic" | "claude-cli" => Some("claude"),
        "codex" | "openai" | "codex-cli" => Some("codex"),
        _ => None,
    }
}

/// Search PATH for a command without invoking a shell. Explicit path hints are
/// returned only when they identify an existing file.
pub fn find_executable(command: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    #[cfg(windows)]
    let extensions: Vec<String> = std::env::var("PATHEXT")
        .unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".to_owned())
        .split(';')
        .filter(|suffix| !suffix.is_empty())
        .map(str::to_owned)
        .collect();
    #[cfg(not(windows))]
    let extensions = vec![String::new()];
    find_executable_in(command, std::env::split_paths(&path), &extensions)
}

fn find_executable_in<I, P>(command: &str, directories: I, extensions: &[String]) -> Option<PathBuf>
where
    I: IntoIterator<Item = P>,
    P: AsRef<Path>,
{
    if command.is_empty() {
        return None;
    }
    let path = Path::new(command);
    if path.components().count() > 1 || path.is_absolute() {
        return executable_candidate(path);
    }
    for directory in directories {
        let directory = directory.as_ref();
        for suffix in extensions {
            let candidate = if suffix.is_empty()
                || command
                    .to_ascii_lowercase()
                    .ends_with(&suffix.to_ascii_lowercase())
            {
                directory.join(command)
            } else {
                directory.join(format!("{command}{suffix}"))
            };
            if let Some(found) = executable_candidate(&candidate) {
                return Some(found);
            }
        }
    }
    None
}

fn executable_candidate(path: &Path) -> Option<PathBuf> {
    let metadata = std::fs::metadata(path).ok()?;
    if !metadata.is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return None;
        }
    }
    Some(path.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_openai_vllm_openrouter_and_ollama_catalog_shapes() {
        let models = parse_models(json!({"data":[
            {"id":"openai-model","context_length":128000,"max_output_tokens":8192,"supported_parameters":["tools","reasoning"]},
            {"id":"vllm-model","max_model_len":65536,"capabilities":{"supports_tools":true}},
            {"id":"router/model","top_provider":{"context_length":200000,"max_completion_tokens":12000,"supported_parameters":["tools"]}},
            {"name":"ollama:latest","model":"ollama:latest","details":{"num_ctx":"32768","features":["tools"]}},
            {"object":"model-without-name"}
        ]})).unwrap();
        assert_eq!(models.len(), 4);
        assert_eq!(models[0].id, "openai-model");
        assert_eq!(models[0].context_length, Some(128000));
        assert_eq!(models[0].max_output_tokens, Some(8192));
        assert_eq!(models[0].supports_native_tools, Some(true));
        assert_eq!(models[0].supports_reasoning_content, Some(true));
        assert_eq!(models[1].context_length, Some(65536));
        assert_eq!(models[1].supports_native_tools, Some(true));
        assert_eq!(models[2].id, "router/model");
        assert_eq!(models[2].context_length, Some(200000));
        assert_eq!(models[2].max_output_tokens, Some(12000));
        assert_eq!(models[3].id, "ollama:latest");
        assert_eq!(models[3].context_length, Some(32768));
        assert_eq!(models[3].supports_native_tools, Some(true));
    }

    #[test]
    fn accepts_bare_and_models_envelopes_and_reports_invalid_shape() {
        assert_eq!(parse_models(json!([{"name":"one"}])).unwrap()[0].id, "one");
        assert_eq!(
            parse_models(json!({"models":[{"model":"two"}]})).unwrap()[0].id,
            "two"
        );
        assert!(parse_models(json!({"items":[]})).is_err());
    }

    #[test]
    fn cli_detection_maps_aliases_and_searches_path_extensions() {
        let directory = tempfile::tempdir().unwrap();
        let binary = directory
            .path()
            .join(if cfg!(windows) { "agy.EXE" } else { "agy" });
        std::fs::write(&binary, b"test binary").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let extensions = if cfg!(windows) {
            vec![".EXE".to_owned()]
        } else {
            vec![String::new()]
        };
        let found = find_executable_in("agy", [directory.path()], &extensions).unwrap();
        assert_eq!(found, binary);
        assert_eq!(canonical_cli_name("cli://Claude"), Some("claude"));
        assert_eq!(canonical_cli_name("unknown"), None);
        for alias in ["agy", "antigravity", "google-antigravity"] {
            assert_eq!(canonical_cli_name(alias), Some("agy"));
        }
        for alias in ["claude", "anthropic", "claude-cli"] {
            assert_eq!(canonical_cli_name(alias), Some("claude"));
        }
        for alias in ["codex", "openai", "codex-cli"] {
            assert_eq!(canonical_cli_name(alias), Some("codex"));
        }
        assert_eq!(
            detect_cli_executable("antigravity", binary.to_str()),
            Some(binary)
        );
        assert_eq!(
            find_executable_in("codex", [directory.path()], &extensions),
            None
        );
    }

    #[tokio::test]
    async fn local_discovery_uses_v1_models_and_provider_auth_headers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut chunk = [0; 512];
                let count = socket.read(&mut chunk).await.unwrap();
                assert!(count > 0);
                request.extend_from_slice(&chunk[..count]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("GET /v1/models "));
            assert!(request
                .to_ascii_lowercase()
                .contains("authorization: bearer discover-key"));
            assert!(request.to_ascii_lowercase().contains("x-model-hint: local"));
            let response_body =
                json!({"data":[{"id":"local-model","context_length":4096}]}).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let mut custom_headers = BTreeMap::new();
        custom_headers.insert("x-model-hint".into(), "local".into());
        let models = discover_models(
            &Client::new(),
            Some(&base),
            Some("discover-key"),
            &custom_headers,
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(models[0].id, "local-model");
        assert_eq!(models[0].context_length, Some(4096));
    }
}
