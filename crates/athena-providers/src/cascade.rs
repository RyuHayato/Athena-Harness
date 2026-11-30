//! Fallback target parsing and portable request normalization.

use athena_contract::{
    AthenaError, ModelInvocationRequest, ModelTarget, ReasoningEffort, ServiceTier, WireProtocol,
};

/// Parse `provider:model -> provider:model` entries used by
/// `ATHENA_FALLBACK_CHAIN`. Whitespace around entries and arrows is ignored.
pub fn parse_fallback_chain(value: &str) -> Result<Vec<ModelTarget>, AthenaError> {
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }
    value.split("->").map(str::trim).map(parse_target).collect()
}

pub fn fallback_chain_from_env() -> Result<Vec<ModelTarget>, AthenaError> {
    match std::env::var("ATHENA_FALLBACK_CHAIN") {
        Ok(value) => parse_fallback_chain(&value),
        Err(std::env::VarError::NotPresent) => Ok(Vec::new()),
        Err(error) => Err(AthenaError::Config(format!(
            "ATHENA_FALLBACK_CHAIN is not valid Unicode: {error}"
        ))),
    }
}

fn parse_target(entry: &str) -> Result<ModelTarget, AthenaError> {
    let (provider, model) = entry.split_once(':').ok_or_else(|| {
        AthenaError::Config(format!(
            "fallback target `{entry}` must use provider:model syntax"
        ))
    })?;
    let provider = provider.trim();
    let model = model.trim();
    if provider.is_empty() || model.is_empty() {
        return Err(AthenaError::Config(format!(
            "fallback target `{entry}` has an empty provider or model"
        )));
    }
    let normalized = provider.to_ascii_lowercase();
    let protocol = match normalized.as_str() {
        "anthropic" | "claude" => WireProtocol::AnthropicMessages,
        "cli"
        | "agy"
        | "antigravity"
        | "google-antigravity"
        | "claude-cli"
        | "codex"
        | "codex-cli"
        | "agy-sdk"
        | "antigravity-sdk"
        | "google-antigravity-sdk" => WireProtocol::CliBridge,
        "openai" => WireProtocol::OpenaiResponses,
        _ => WireProtocol::OpenaiChatCompletions,
    };
    // Captured before `normalized` is consumed by the provider-id match.
    let glm_provider = matches!(normalized.as_str(), "zhipu" | "zai" | "glm");
    let provider_id = match normalized.as_str() {
        "claude" => "anthropic".to_owned(),
        "cli" => match model.to_ascii_lowercase().as_str() {
            "claude" | "anthropic" | "claude-cli" => "claude".to_owned(),
            "codex" | "openai" | "codex-cli" => "codex".to_owned(),
            "agy" | "antigravity" | "google-antigravity" => "agy".to_owned(),
            "agy-sdk" | "antigravity-sdk" | "google-antigravity-sdk" => "agy-sdk".to_owned(),
            _ => {
                return Err(AthenaError::Config(
                    "unknown sanctioned CLI fallback; configure agy, claude, codex, or agy-sdk"
                        .into(),
                ));
            }
        },
        _ => normalized,
    };
    let mut target = ModelTarget {
        provider_id,
        model_id: model.to_owned(),
        base_url: None,
        wire_protocol: protocol,
        reasoning_effort: None,
        service_tier: None,
        preferred_edit_strategy: athena_contract::EditStrategy::ApplyPatch,
        max_context_tokens: 128_000,
        max_output_tokens: 8_192,
        supports_deferred_tools: protocol == WireProtocol::AnthropicMessages,
        supports_model_context_api: false,
        custom_headers: Default::default(),
    };
    if protocol == WireProtocol::OpenaiResponses && model.starts_with("gpt-6") {
        target.reasoning_effort = Some(ReasoningEffort::High);
        target.service_tier = Some(ServiceTier::Standard);
        target.max_context_tokens = 1_050_000;
        target.max_output_tokens = 128_000;
        target.supports_model_context_api = true;
    }
    // Z.ai / Zhipu GLM models ride the native Chat Completions wire with the
    // published 1M-token context window and 32K output ceiling, so
    // `zai:glm-5.3-flash` and `zhipu:glm-5.3-flash` cascade entries work
    // without hand-tuning capabilities.
    if model.to_ascii_lowercase().starts_with("glm-") || glm_provider {
        target.max_context_tokens = 1_000_000;
        target.max_output_tokens = 32_768;
    }
    Ok(target)
}

/// Project a transcript onto a new target while invalidating provider-specific
/// response IDs. Turn content stays intact; adapters perform wire-specific
/// projection and the router restores archived turns around compaction
/// boundaries before calling this function.
pub fn normalize_request(
    req: &ModelInvocationRequest,
    target: &ModelTarget,
) -> ModelInvocationRequest {
    let mut normalized = req.clone();
    if normalized.target.provider_id != target.provider_id
        || normalized.target.model_id != target.model_id
        || normalized.target.wire_protocol != target.wire_protocol
        || normalized.target.base_url != target.base_url
    {
        normalized.previous_response_id = None;
    }
    normalized.target = target.clone();
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_phase_independent_provider_chain() {
        let chain =
            parse_fallback_chain(" openai:gpt-6.1-sol -> anthropic:claude-sonnet-4-5 -> cli:agy ")
                .unwrap();
        assert_eq!(chain.len(), 3);
        assert_eq!(chain[0].wire_protocol, WireProtocol::OpenaiResponses);
        assert_eq!(chain[1].provider_id, "anthropic");
        assert_eq!(chain[1].wire_protocol, WireProtocol::AnthropicMessages);
        assert_eq!(chain[2].provider_id, "agy");
        assert_eq!(chain[2].wire_protocol, WireProtocol::CliBridge);
    }

    #[test]
    fn rejects_malformed_chain_entries() {
        assert!(parse_fallback_chain("openai").is_err());
        assert!(parse_fallback_chain("openai:   -> anthropic:claude").is_err());
        assert!(parse_fallback_chain("openai:gpt-6.1-sol -> ").is_err());
        assert!(parse_fallback_chain(" -> cli:agy").is_err());
        assert!(parse_fallback_chain("cli:arbitrary-shell-command").is_err());
        assert!(parse_fallback_chain("  ").unwrap().is_empty());
        assert_eq!(
            parse_fallback_chain("cli:antigravity-sdk").unwrap()[0].provider_id,
            "agy-sdk"
        );
    }

    #[test]
    fn glm_fallback_targets_use_the_native_zai_context_limits() {
        for entry in [
            "zai:glm-5.3-flash",
            "zhipu:glm-5.3-flash",
            "glm:glm-5.3-flash",
            "custom:glm-4.6-air",
        ] {
            let chain = parse_fallback_chain(entry).unwrap();
            assert_eq!(chain.len(), 1, "{entry}");
            let target = &chain[0];
            assert_eq!(target.wire_protocol, WireProtocol::OpenaiChatCompletions);
            assert_eq!(target.max_context_tokens, 1_000_000, "{entry}");
            assert_eq!(target.max_output_tokens, 32_768, "{entry}");
        }
        // A GLM model id selects the protocol and limits even under an
        // unrelated provider alias; non-GLM entries keep their defaults.
        let target = &parse_fallback_chain("custom:qwen3-32b").unwrap()[0];
        assert_eq!(target.max_context_tokens, 128_000);
        assert_eq!(target.max_output_tokens, 8_192);
    }
}
