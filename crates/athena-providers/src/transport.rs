use athena_contract::{AthenaError, ModelInvocationRequest};
use chrono::{DateTime, Utc};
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

/// Accept both RFC 9110 HTTP dates and integer delay seconds.
pub fn retry_after(value: &str) -> Option<u64> {
    value.trim().parse().ok().or_else(|| {
        DateTime::parse_from_rfc2822(value.trim())
            .ok()
            .map(|date| (date.with_timezone(&Utc) - Utc::now()).num_seconds().max(0) as u64)
    })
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
        let value = reqwest::header::HeaderValue::from_str(value)
            .map_err(|_| AthenaError::Config("invalid custom header value".into()))?;
        header_map.insert(name, value);
    }
    let builder = client
        .post(endpoint(
            req.target.base_url.as_deref().unwrap_or(default_base),
            path,
        ))
        .headers(header_map)
        .timeout(Duration::from_secs(600))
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
    #[test]
    fn endpoints_and_retry_delays() {
        assert_eq!(
            endpoint("http://localhost/v1/", "/v1/responses"),
            "http://localhost/v1/responses"
        );
        assert_eq!(retry_after("12"), Some(12));
        assert_eq!(retry_after("Sun, 06 Nov 1994 08:49:37 GMT"), Some(0));
        assert_eq!(retry_after("nonsense"), None);
    }
}
