//! Path normalization and model-profile inference shared by the CLI, MCP, ACP,
//! Gateway, Cron, and A2A surfaces.
//!
//! `std::fs::canonicalize` returns Windows verbatim paths (`\\?\C:\...`,
//! `\\?\UNC\server\share`) that `cmd.exe` cannot resolve: an unqualified
//! `cmd /c` launched with such a working directory silently falls back to
//! `C:\Windows`. Every canonical path handed to a subprocess, environment
//! variable, or persisted config therefore flows through
//! [`normalize_canonical_path`].

use std::path::{Path, PathBuf};

use athena_contract::{EditStrategy, ModelTarget, WireProtocol};

/// Canonicalize `path` and strip Windows verbatim prefixes so the result is a
/// plain DOS/UNC path. `\\?\UNC\server\share` becomes `\\server\share`;
/// `\\?\C:\dir` becomes `C:\dir`. On other platforms this is a plain
/// canonicalize.
pub fn normalize_canonical_path(path: &Path) -> std::io::Result<PathBuf> {
    Ok(strip_verbatim_prefix(&std::fs::canonicalize(path)?))
}

/// Strip `\\?\UNC\` and `\\?\` verbatim prefixes from an already-canonical path.
pub fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    let text = path.as_os_str().to_string_lossy();
    if let Some(remainder) = text.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{remainder}"));
    }
    if let Some(remainder) = text.strip_prefix(r"\\?\") {
        return PathBuf::from(remainder);
    }
    path.to_path_buf()
}

/// Apply protocol-appropriate context/output token limits, preferred edit
/// strategy, and capability flags to `target`.
pub fn apply_protocol_defaults(
    target: &mut ModelTarget,
    max_context_tokens: Option<usize>,
    max_output_tokens: Option<usize>,
) {
    let (default_context, default_output) = match target.wire_protocol {
        WireProtocol::AnthropicMessages => (200_000, 16_384),
        WireProtocol::OpenaiChatCompletions | WireProtocol::CliBridge => (128_000, 8_192),
        WireProtocol::OpenaiResponses => (1_050_000, 128_000),
    };
    target.max_context_tokens = max_context_tokens.unwrap_or(default_context);
    target.max_output_tokens = max_output_tokens.unwrap_or(default_output);
    target.preferred_edit_strategy = match target.wire_protocol {
        WireProtocol::OpenaiResponses => EditStrategy::ApplyPatch,
        WireProtocol::AnthropicMessages => EditStrategy::StrReplace,
        WireProtocol::OpenaiChatCompletions | WireProtocol::CliBridge => EditStrategy::Hashline,
    };
    target.supports_deferred_tools = target.wire_protocol == WireProtocol::AnthropicMessages;
    target.supports_model_context_api = target.wire_protocol == WireProtocol::OpenaiResponses;
}

/// Resolve a raw model id or built-in alias (`claude-*`, `anthropic`, `agy`,
/// `claude-cli`, `codex-cli`, `custom`, or OpenAI models) into a fully
/// populated [`ModelTarget`] with protocol-appropriate defaults.
pub fn resolve_model_target(model: Option<&str>) -> ModelTarget {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    if let Some(raw) = model.map(str::trim).filter(|m| !m.is_empty()) {
        let lower = raw.to_ascii_lowercase();
        match lower.as_str() {
            "agy" => {
                target.provider_id = "agy".into();
                target.model_id = "agy".into();
                target.wire_protocol = WireProtocol::CliBridge;
            }
            "claude-cli" => {
                target.provider_id = "claude".into();
                target.model_id = "claude".into();
                target.wire_protocol = WireProtocol::CliBridge;
            }
            "codex-cli" => {
                target.provider_id = "codex".into();
                target.model_id = "codex".into();
                target.wire_protocol = WireProtocol::CliBridge;
            }
            "anthropic" => {
                target.provider_id = "anthropic".into();
                target.model_id = "claude-sonnet-4-5".into();
                target.wire_protocol = WireProtocol::AnthropicMessages;
            }
            "custom" => {
                target.provider_id = "custom".into();
                target.model_id = "local-model".into();
                target.base_url = Some("http://localhost:8000/v1".into());
                target.wire_protocol = WireProtocol::OpenaiChatCompletions;
            }
            _ if lower.starts_with("claude-") => {
                target.provider_id = "anthropic".into();
                target.model_id = raw.to_owned();
                target.wire_protocol = WireProtocol::AnthropicMessages;
            }
            _ => {
                target.model_id = raw.to_owned();
            }
        }
    }
    apply_protocol_defaults(&mut target, None, None);
    target
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_windows_verbatim_prefixes() {
        assert_eq!(strip_verbatim_prefix(Path::new(r"\\?\C:\work\dir")), PathBuf::from(r"C:\work\dir"));
        assert_eq!(strip_verbatim_prefix(Path::new(r"\\?\UNC\server\share")), PathBuf::from(r"\\server\share"));
        assert_eq!(strip_verbatim_prefix(Path::new(r"C:\plain\path")), PathBuf::from(r"C:\plain\path"));
        assert_eq!(strip_verbatim_prefix(Path::new("/unix/path")), PathBuf::from("/unix/path"));
    }

    #[test]
    fn resolves_claude_and_bridge_targets_with_protocol_defaults() {
        let claude = resolve_model_target(Some("claude-sonnet-4-5"));
        assert_eq!(claude.provider_id, "anthropic");
        assert_eq!(claude.model_id, "claude-sonnet-4-5");
        assert_eq!(claude.wire_protocol, WireProtocol::AnthropicMessages);
        assert_eq!(claude.max_context_tokens, 200_000);
        assert_eq!(claude.max_output_tokens, 16_384);
        assert_eq!(claude.preferred_edit_strategy, EditStrategy::StrReplace);

        let agy = resolve_model_target(Some("agy"));
        assert_eq!(agy.provider_id, "agy");
        assert_eq!(agy.wire_protocol, WireProtocol::CliBridge);
        assert_eq!(agy.max_context_tokens, 128_000);
        assert_eq!(agy.max_output_tokens, 8_192);

        let claude_cli = resolve_model_target(Some("claude-cli"));
        assert_eq!(claude_cli.provider_id, "claude");
        assert_eq!(claude_cli.model_id, "claude");
        assert_eq!(claude_cli.wire_protocol, WireProtocol::CliBridge);

        let codex_cli = resolve_model_target(Some("codex-cli"));
        assert_eq!(codex_cli.provider_id, "codex");
        assert_eq!(codex_cli.model_id, "codex");
        assert_eq!(codex_cli.wire_protocol, WireProtocol::CliBridge);

        let sol = resolve_model_target(Some("gpt-6.1-sol"));
        assert_eq!(sol.wire_protocol, WireProtocol::OpenaiResponses);
        assert_eq!(sol.max_context_tokens, 1_050_000);
        assert_eq!(sol.max_output_tokens, 128_000);
    }
}
