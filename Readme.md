# Athena Harness (`athena`)

Production-grade **10-crate Rust AI Agent Harness** engineered for **`gpt-6.1-sol`** (`/v1/responses`), **Anthropic Claude** (`/v1/messages`), **Custom OpenAI-Compatible Models** (`/v1/chat/completions`), sanctioned **CLI & SDK bridges** (`agy`, `google-antigravity` Python SDK, `claude`, `codex`), and **Google Antigravity CLI (`agy`)** native plugin / MCP / ACP / A2A integration.

---

## Crate Architecture (10 Crates)

| Crate | Responsibility |
| :--- | :--- |
| `athena-contract` | Shared traits (`CancellationToken`, `ApprovalPolicy`, `SessionConfig`, `EvalSuiteOptions`), event-stream types, wire descriptors, and protocol schemas |
| `athena-providers` | Native OpenAI `/v1/responses` (`gpt-6.1-sol`, `response.incomplete`, `reasoning.summary`), Anthropic `/v1/messages` (`cache_control`, `defer_loading` + `tool_search`, thinking-signature coalescing, `redacted_thinking`), Custom `/v1/chat/completions` (`image_url`, `reasoning_content`), piped-`stdin` `agy`/`agy-sdk`/`claude`/`codex` bridges, dynamic `<PROVIDER>_API_KEY(S)` vault, RAII `ProbeGuard` circuit-breaker health matrix, fallback cascades, model-family pricing, and `/v1/models` live discovery |
| `athena-context` | `gpt-6.1-sol` Gearbox, SHA-256 prefix-locked prompt assembler, `arXiv:2611.34147` model-driven context tools (`context_inspect`, `context_fold`, `context_pin`, `context_set_budget`), vision-aware BPE token estimator, enforced `BudgetPolicy` guardrails, smart stale `ToolResult` auto-pruner, adaptive 1h/5m cache TTLs, and cache USD savings telemetry |
| `athena-tools` | Polymorphic ACI (line-anchored `apply_patch`, BOM-preserving `str_replace`, atomic batch `hashline_edit`, `read_file`, atomic `write_file`, `list_dir`, `preview_diff`, `glob_search`, bounded `grep_search`), Rust/TS/Python/Go + LSP diagnostics, `SandboxMode`-enforced shell + background tasks (`shell_output`, `shell_kill`), `todo_write`/`todo_read`, Shadow-Git restore, and Git worktrees (`worktree_apply`/`worktree_remove`) |
| `athena-runtime` | Async Tokio event-sourced session kernel with cooperative cancellation, live session registry, persisted `ModelTarget`/`SandboxMode` policies, prompt-level `/undo`, `session_recall` FTS5 tool, recursion-guarded Git worktree subagent swarm (`run_swarm`, `delegate_subagent`, `swarm_fanout`), hardened approval queue, anti-"polite liar" test/CI/hooks tamper verifier, autonomous post-turn memory curation, and Atropos / OpenHands / Markdown trajectory exporter |
| `athena-memory` | Hybrid SQLite WAL + active-only FTS5 BM25 + 1024-bucket CJK/tech-token cosine memory graph, precision secret firewall, `<athena_memory>` prompt-injection-safe digests, idempotent `MEMORY.md`/`USER.md` sync, autonomous `curate_from_turns`, and 5 memory tools |
| `athena-eval` | Deterministic SWE-bench / Terminal-bench style `pass@1`, `pass@k` (`ln_1p`/`exp_m1` exact, `trials >= k`), and `pass^k` benchmark & reality-assertion grading engine (`AthenaEvalRunner`) with hermetic sandboxes and process-tree kill guards |
| `athena-protocols` | Hierarchical `AGENTS.md`/`GEMINI.md`/`SKILL.md`/`.agents/plugins/*` loader, frozen session `hooks.json` camelCase runner (`hooks.md` compliant), MCP client (`<server>__<tool>` discovery) & 9-tool live-session MCP stdio server, multiplexed IDE ACP server, Agent2Agent (`A2A`) `/.well-known/agent.json` + `agent-card.json`, CSRF/Origin-hardened HTTP/SSE Gateway + dark-mode Web Dashboard (`/dashboard`), lock-free 5-field Cron scheduler (`cron serve`), and rollback-ledger skill synthesizer |
| `athena-cli` | 60fps frame-coalesced Ratatui TUI (`/clear`, `/cost`, `/resume`, `/quit`, composer-safe approvals), layered `athena.toml` config (`fallback_chain`, `phase_overrides`, `discovery_urls`, budgets), `agy`-compatible `-p --output-format text\|json\|stream-json` with `--yolo`/`--approval-mode`, and full command suite |
| `athena-app` | Standalone compiled production binary (`athena` / `athena.exe`) with full `athena.toml` composition-root wiring and all-10-crates E2E test suite |

---

## Quickstart

### 1. Interactive 60fps Terminal TUI
```powershell
$env:OPENAI_API_KEY = "sk-..."
.\bin\athena.exe
```

### 2. Multi-Provider, Fallback Cascade & Official CLI/SDK Bridges
```powershell
# Workhorse GPT-6.1 Sol (/v1/responses + apply_patch + Gearbox; add --yolo for unattended shell approvals)
.\bin\athena.exe -p "Inspect the workspace and summarize the crate graph" --output-format stream-json --approval-mode deny
.\bin\athena.exe -p "Run diagnostics and fix failing tests" --yolo

# Cross-Provider Fallback Cascade (GPT-6.1 Sol -> Anthropic Claude -> Antigravity CLI)
$env:ATHENA_FALLBACK_CHAIN = "openai:gpt-6.1-sol -> anthropic:claude-sonnet-4-5 -> cli:agy"
.\bin\athena.exe -p "Run diagnostics and fix failing tests"

# Authenticated Official CLI / SDK Bridges
.\bin\athena.exe -m agy -p "Audit repository rules"
.\bin\athena.exe -m claude-cli -p "Explain recent commits"
.\bin\athena.exe -m codex-cli -p "Generate unit tests"

# Auto-discover local / custom OpenAI-compatible models (Ollama, vLLM, SGLang, OpenRouter)
.\bin\athena.exe models discover --base-url http://127.0.0.1:11434/v1
```

### 3. Parallel Worktrees, Swarms, Memory & `pass^k` Benchmarks
```powershell
# Isolated Git worktree run
.\bin\athena.exe -w feat-cache -p "Add cache telemetry assertions"

# Multi-worker parallel subagent swarm
.\bin\athena.exe swarm --spec-file .\swarm.json --max-concurrency 4

# Persistent Hybrid Memory Graph
.\bin\athena.exe memory remember --category architecture-fact --key "tls-backend" --content "Windows builds link native Schannel TLS via native-tls"
.\bin\athena.exe memory recall "Windows TLS"

# Deterministic pass@k and pass^k benchmark suite
.\bin\athena.exe bench --suite .\eval-suite.json --k 3 --max-concurrency 4

# Export RL / Audit Trajectories (atropos | openhands | markdown)
.\bin\athena.exe export <SESSION_ID> --format atropos --output rollout.jsonl
```

### 4. Live Web Dashboard, Gateway, Cron, MCP, ACP & A2A
```powershell
# Start HTTP/SSE Control Plane + Dark-Mode Web Dashboard (http://127.0.0.1:7878/dashboard) + A2A (/.well-known/agent.json)
$env:ATHENA_GATEWAY_TOKEN = "your-secret-token"
.\bin\athena.exe gateway serve --bind 127.0.0.1:7878

# Schedule recurring unattended cron jobs (zero prompt-token gateway notifications)
.\bin\athena.exe cron add --name "nightly-audit" --schedule "0 2 * * *" --prompt "Run cargo test and summarize health"
.\bin\athena.exe cron list
.\bin\athena.exe cron run-due
.\bin\athena.exe cron serve --poll-secs 30

# Validate & install the 9-component native Google Antigravity plugin
.\bin\athena.exe plugin validate .\antigravity-plugin
agy plugin install D:\Harness\antigravity-plugin

# Start MCP Stdio Server or IDE Agent Client Protocol (ACP) Server
.\bin\athena.exe mcp serve
.\bin\athena.exe acp serve
```

---

## Building & Testing From Source

```powershell
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --release -p athena-app --locked
```
