use athena_contract::{AthenaError, ModelInvocationRequest, WireProtocol};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use reqwest::{Client, Response};
use serde_json::Value;
use std::time::Duration;

pub fn endpoint(base: &str, path: &str) -> String {
    let base = base.trim_end_matches('/');
    if base.ends_with("/v1") && path.starts_with("/v1/") {
        format!("{base}{}", &path[3..])
    } else {
        format!("{base}{path}")
    }
}

/// Shared client defaults: bounded connect/read-idle latency and keepalive,
/// but no total request deadline for actively streaming responses.
pub fn default_client() -> Client {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(crate::sse::CHUNK_IDLE_TIMEOUT)
        .tcp_keepalive(Duration::from_secs(30))
        .build()
        .expect("standard reqwest client configuration")
}

/// Environment overrides (`OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`,
/// `CUSTOM_OPENAI_BASE_URL`) apply only when the target has no explicit base.
pub(crate) fn env_base_url(protocol: WireProtocol) -> Option<String> {
    let variable = match protocol {
        WireProtocol::OpenaiResponses => "OPENAI_BASE_URL",
        WireProtocol::AnthropicMessages => "ANTHROPIC_BASE_URL",
        WireProtocol::OpenaiChatCompletions => "CUSTOM_OPENAI_BASE_URL",
        WireProtocol::CliBridge => return None,
    };
    std::env::var(variable)
        .ok()
        .map(|base| base.trim().to_owned())
        .filter(|base| !base.is_empty())
}

/// Accept both RFC 9110 HTTP dates and integer delay seconds.
pub fn retry_after(value: &str) -> Option<u64> {
    value.trim().parse().ok().or_else(|| {
        // An HTTP date denotes the earliest retry instant. Truncating a
        // positive fractional second would authorize a retry too soon.
        DateTime::parse_from_rfc2822(value.trim()).ok().map(|date| {
            (date.with_timezone(&Utc) - Utc::now())
                .to_std()
                .map_or(0, |delay| {
                    delay.as_secs() + u64::from(delay.subsec_nanos() > 0)
                })
        })
    })
}

pub(crate) fn is_auth_header(name: &str) -> bool {
    let lowered = name.to_ascii_lowercase();
    lowered == "authorization"
        || lowered == "x-api-key"
        || lowered == "api-key"
        || lowered == "proxy-authorization"
}

/// Read a bounded JSON body through the byte stream so a hostile or broken
/// gzip payload can never balloon memory past `max_bytes`.
pub async fn read_json_body(
    response: Response,
    max_bytes: usize,
    what: &str,
) -> Result<Value, AthenaError> {
    let mut stream = response.bytes_stream();
    let mut bytes: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|_| AthenaError::Protocol(format!("invalid {what} response body")))?;
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(AthenaError::Protocol(format!(
                "{what} response exceeded the {max_bytes}-byte safety bound"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| AthenaError::Protocol(format!("invalid {what} JSON")))
}

pub async fn post(
    client: &Client,
    req: &ModelInvocationRequest,
    path: &str,
    default_base: &str,
    key: Option<&str>,
    payload: &Value,
    headers: &[(&str, &str)],
) -> Result<Response, AthenaError> {
    let mut header_map = reqwest::header::HeaderMap::new();
    header_map.insert(
        "accept",
        reqwest::header::HeaderValue::from_static("text/event-stream, application/json"),
    );
    if let Some(key) = key {
        let (name, value) =
            if req.target.wire_protocol == athena_contract::WireProtocol::AnthropicMessages {
                ("x-api-key", key.to_owned())
            } else {
                ("authorization", format!("Bearer {key}"))
            };
        let mut value = reqwest::header::HeaderValue::from_str(&value)
            .map_err(|_| AthenaError::Config("invalid credential header".into()))?;
        value.set_sensitive(true);
        header_map.insert(name, value);
    }
    for (name, value) in headers.iter().copied().chain(
        req.target
            .custom_headers
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str())),
    ) {
        let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| AthenaError::Config("invalid custom header name".into()))?;
        let mut value = reqwest::header::HeaderValue::from_str(value)
            .map_err(|_| AthenaError::Config("invalid custom header value".into()))?;
        // Credential-bearing custom headers are hidden from trace logs.
        if is_auth_header(name.as_str()) {
            value.set_sensitive(true);
        }
        header_map.insert(name, value);
    }
    let base = req
        .target
        .base_url
        .clone()
        .or_else(|| env_base_url(req.target.wire_protocol))
        .unwrap_or_else(|| default_base.to_owned());
    // No fixed wall clock: long-running reasoning streams are bounded by the
    // SSE per-chunk idle timeout instead of a total-request deadline.
    let builder = client
        .post(endpoint(&base, path))
        .headers(header_map)
        .json(payload);
    let response = builder.send().await.map_err(|_| AthenaError::Provider {
        provider: req.target.provider_id.clone(),
        status: None,
        retry_after_secs: None,
        message: "HTTP transport failed".into(),
    })?;
    let status = response.status().as_u16();
    if (200..300).contains(&status) {
        return Ok(response);
    }
    let retry_after_secs = response
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(retry_after);
    // Do not echo upstream bodies: proxies can include credentials in errors.
    Err(AthenaError::Provider {
        provider: req.target.provider_id.clone(),
        status: Some(status),
        retry_after_secs,
        message: format!("upstream HTTP {status}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn bounded_json_accepts_exact_limit_and_rejects_oversized_or_invalid_payload() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for body in ["{}", "[0]", "xx"] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut req = [0u8; 1024];
                assert!(socket.read(&mut req).await.unwrap() > 0);
                // No Content-Length: the bound must be enforced on actual bytes.
                socket
                    .write_all(
                        format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{body}").as_bytes(),
                    )
                    .await
                    .unwrap();
            }
        });
        let client = default_client();
        for (index, expected) in [None, Some("exceeded"), Some("invalid")]
            .into_iter()
            .enumerate()
        {
            let response = client.get(&base).send().await.unwrap();
            let result = read_json_body(response, 2, "test").await;
            if let Some(message) = expected {
                assert!(
                    matches!(result, Err(AthenaError::Protocol(error)) if error.contains(message)),
                    "body {index}"
                );
            } else {
                assert_eq!(result.unwrap(), serde_json::json!({}));
            }
        }
        server.await.unwrap();
    }

    #[test]
    fn endpoints_and_retry_delays() {
        assert_eq!(
            endpoint("http://localhost/v1/", "/v1/responses"),
            "http://localhost/v1/responses"
        );
        assert_eq!(retry_after("12"), Some(12));
        assert_eq!(retry_after("Sun, 06 Nov 1994 08:49:37 GMT"), Some(0));
        assert_eq!(retry_after("nonsense"), None);
        assert!(is_auth_header("X-Api-Key"));
        assert!(is_auth_header("AUTHORIZATION"));
        assert!(!is_auth_header("x-custom"));
    }
}
