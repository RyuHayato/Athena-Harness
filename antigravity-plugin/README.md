# Athena Harness for Antigravity

Install athena in PATH, validate this directory with athena plugin validate ., and register it through your agy plugin configuration. The MCP process is athena mcp serve; ACP is available with athena acp serve. Hooks belong in this directory's root hooks.json.

The telemetry sidecar accepts newline-delimited JSON on stdin and emits diagnostics to stderr. It stores no payloads. Skills use metadata-only discovery until activated. The homepage and repository metadata identify the intended project namespace; replace them with your distribution's canonical URL when publishing.

For parallel implementation, verification, or research, activate `athena-swarm` and use `athena_swarm_fanout` with bounded concurrency and explicit worker scopes. Use `athena_discover_models` before selecting a provider profile when capabilities may differ. Export completed sessions with `athena_export_trajectory` as `atropos_jsonl`, `openhands_jsonl`, or `markdown` for replay and review.

For measurable verification, activate `athena-eval` and run pass@k / pass^k benchmark suites through `athena_run_benchmark` (MCP), `athena bench --suite <JSON>` (CLI), or `POST /v1/bench` on the gateway. Persist durable findings in the memory graph with `athena_memory_remember` and `athena_memory_recall` (categories: architecture-fact, user-preference, bug-postmortem, command-recipe); recall before delegating similar work so prior postmortems and command recipes are reused.

Supported CLI bridges include `agy`, `claude-cli`, and `codex-cli`, and built-in model profiles include `gpt-6.1-sol`, `anthropic`, and `glm-5.3-flash` (Z.ai / Zhipu). Keep bridge-specific requests scoped and review their results before integrating worker changes.

For visual craft and anti-slop UI engineering, activate `athena-mythic-design` (Mythic Engraved Atelier tokens, dual-backend copperplate engraving generator `scripts/engrave.py`, and self-contained HTML showcase) and `athena-taste-ui` (quantitative design dials, rendered-point anti-slop gate, and WCAG-verified Claude-Code + Kitty Console TUI craft standards).
