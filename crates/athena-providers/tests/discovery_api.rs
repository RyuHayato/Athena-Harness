//! Public provider-trait discovery and configured router catalog integration tests.
use std::{sync::Arc, time::Duration};

use athena_contract::{DiscoveredModel, ModelTarget, ProviderAdapter, WireProtocol};
use athena_providers::{
    anthropic_messages::AnthropicMessagesAdapter, openai_compat::OpenaiCompatAdapter,
    openai_responses::OpenaiResponsesAdapter, vault::AuthVault, MultiProtocolRouter,
};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(5);

async fn local_catalog() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind model catalog");
    let root = format!("http://{}", listener.local_addr().expect("catalog address"));
    (listener, root)
}

async fn accept(listener: &TcpListener) -> TcpStream {
    timeout(WAIT, listener.accept())
        .await
        .expect("catalog accept timeout")
        .expect("accept catalog request")
        .0
}

async fn read_headers(socket: &mut TcpStream) -> String {
    timeout(WAIT, async {
        let mut request = Vec::new();
        loop {
            let mut chunk = [0_u8; 1024];
            let count = socket.read(&mut chunk).await.expect("read catalog request");
            assert_ne!(count, 0, "catalog request ended before headers");
            request.extend_from_slice(&chunk[..count]);
            assert!(
                request.len() <= 16 * 1024,
                "unexpectedly large catalog request"
            );
            if let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                return String::from_utf8(request[..end + 4].to_vec()).expect("UTF-8 headers");
            }
        }
    })
    .await
    .expect("catalog request read timeout")
}

fn header_values<'a>(headers: &'a str, name: &str) -> Vec<&'a str> {
    headers
        .lines()
        .filter_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
        .collect()
}

fn catalog_json() -> String {
    json!({"data":[
        {"id":"catalog-tools","context_length":65536,"supports_tools":true},
        {"id":"catalog-no-tools","metadata":{"max_model_len":"8192"},"supports_tools":false},
        {"id":"catalog-unknown"}
    ]})
    .to_string()
}

async fn respond_catalog(socket: &mut TcpStream) {
    timeout(WAIT, async {
        let body = catalog_json();
        let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        socket.write_all(response.as_bytes()).await.expect("write catalog response");
        socket.shutdown().await.expect("close catalog response");
    }).await.expect("catalog response write timeout");
}

fn expected_models(provider: &str, protocol: WireProtocol) -> Vec<DiscoveredModel> {
    [
        ("catalog-tools", Some(65_536), Some(true)),
        ("catalog-no-tools", Some(8_192), Some(false)),
        ("catalog-unknown", None, None),
    ]
    .into_iter()
    .map(|(id, context, tools)| DiscoveredModel {
        provider_id: provider.into(),
        model_id: id.into(),
        wire_protocol: protocol,
        context_window: context,
        supports_tools: tools,
    })
    .collect()
}

async fn assert_adapter_trait_discovery(
    adapter: &dyn ProviderAdapter,
    provider: &str,
    protocol: WireProtocol,
) {
    let (listener, root) = local_catalog().await;
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let mut socket = accept(&listener).await;
            let headers = read_headers(&mut socket).await;
            assert!(
                headers.starts_with("GET /v1/models HTTP/1.1\r\n"),
                "wrong model route: {headers}"
            );
            assert_eq!(header_values(&headers, "accept"), ["application/json"]);
            if protocol == WireProtocol::AnthropicMessages {
                assert_eq!(header_values(&headers, "anthropic-version"), ["2023-06-01"]);
                let betas = header_values(&headers, "anthropic-beta");
                assert_eq!(betas.len(), 1);
                assert!(betas[0].contains("context-management"));
            }
            respond_catalog(&mut socket).await;
        }
    });
    assert_eq!(adapter.wire_protocol(), protocol);
    // Call the exact object-safe contract method, rather than a helper with a
    // similar name. Both base forms must normalize to one /v1/models suffix.
    for base in [root.clone(), format!("{root}/v1/")] {
        let models = timeout(WAIT, ProviderAdapter::discover_models(adapter, Some(&base)))
            .await
            .expect("adapter discovery timeout")
            .expect("adapter model catalog");
        assert_eq!(models, expected_models(provider, protocol));
    }
    timeout(WAIT, server)
        .await
        .expect("catalog server timeout")
        .expect("catalog server task");
}

#[tokio::test]
async fn responses_provider_trait_discovery_preserves_contract_descriptors() {
    assert_adapter_trait_discovery(
        &OpenaiResponsesAdapter::default(),
        "openai",
        WireProtocol::OpenaiResponses,
    )
    .await;
}

#[tokio::test]
async fn anthropic_provider_trait_discovery_preserves_version_and_descriptors() {
    assert_adapter_trait_discovery(
        &AnthropicMessagesAdapter::default(),
        "anthropic",
        WireProtocol::AnthropicMessages,
    )
    .await;
}

#[tokio::test]
async fn compatible_provider_trait_discovery_preserves_contract_descriptors() {
    assert_adapter_trait_discovery(
        &OpenaiCompatAdapter::default(),
        "custom",
        WireProtocol::OpenaiChatCompletions,
    )
    .await;
}

#[tokio::test]
async fn configured_anthropic_discovery_keeps_identity_headers_and_auth_for_equivalent_urls() {
    let (listener, root) = local_catalog().await;
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let mut socket = accept(&listener).await;
            let headers = read_headers(&mut socket).await;
            assert!(headers.starts_with("GET /v1/models HTTP/1.1\r\n"));
            assert_eq!(header_values(&headers, "accept"), ["application/json"]);
            // Mixed-case configured headers replace the vault/default headers
            // instead of adding a second conflicting credential or version.
            assert_eq!(
                header_values(&headers, "x-api-key"),
                ["configured-discovery-key"]
            );
            assert_eq!(header_values(&headers, "anthropic-version"), ["2026-01-01"]);
            assert_eq!(
                header_values(&headers, "x-discovery-scope"),
                ["configured-team"]
            );
            assert!(header_values(&headers, "authorization").is_empty());
            assert!(!headers.contains("vault-discovery-key"));
            respond_catalog(&mut socket).await;
        }
    });
    let mut configured = ModelTarget::gpt_6_1_sol_default();
    configured.provider_id = "configured-anthropic".into();
    configured.model_id = "claude-catalog".into();
    configured.base_url = Some(format!("{root}/v1"));
    configured.wire_protocol = WireProtocol::AnthropicMessages;
    configured.reasoning_effort = None;
    configured.service_tier = None;
    configured
        .custom_headers
        .insert("X-Api-Key".into(), "configured-discovery-key".into());
    configured
        .custom_headers
        .insert("Anthropic-Version".into(), "2026-01-01".into());
    configured
        .custom_headers
        .insert("X-Discovery-Scope".into(), "configured-team".into());
    let vault = Arc::new(AuthVault::new());
    vault.register("configured-anthropic", "vault-discovery-key");
    let router = MultiProtocolRouter::with_vault(vault)
        .with_fallback_chain(vec![configured])
        .with_discovery_probe_urls(vec![]);

    // Empty probes disable optional local/environment HTTP probes. CLI discovery
    // may still contribute PATH descriptors, so compare this HTTP provider only.
    let implicit = timeout(WAIT, ProviderAdapter::discover_models(&router, None))
        .await
        .expect("configured discovery timeout")
        .expect("configured catalog");
    let mut implicit: Vec<_> = implicit
        .into_iter()
        .filter(|model| model.provider_id == "configured-anthropic")
        .collect();
    implicit.sort_by(|left, right| left.model_id.cmp(&right.model_id));
    let mut expected = expected_models("configured-anthropic", WireProtocol::AnthropicMessages);
    expected.sort_by(|left, right| left.model_id.cmp(&right.model_id));
    assert_eq!(implicit, expected);

    let mut explicit = timeout(WAIT, ProviderAdapter::discover_models(&router, Some(&root)))
        .await
        .expect("equivalent root discovery timeout")
        .expect("equivalent root catalog");
    explicit.sort_by(|left, right| left.model_id.cmp(&right.model_id));
    assert_eq!(
        explicit, expected,
        "equivalent root URL lost its configured provider descriptor"
    );
    timeout(WAIT, server)
        .await
        .expect("configured catalog server timeout")
        .expect("configured catalog server");
}
