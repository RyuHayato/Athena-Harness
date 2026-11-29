# Athena Harness (`athena`)

Production-grade **10-crate Rust AI Agent Harness** engineered for **`gpt-6.1-sol`** (`/v1/responses`), **Anthropic Claude** (`/v1/messages`), **Custom OpenAI-Compatible Models** (`/v1/chat/completions`), sanctioned **CLI & SDK bridges** (`agy`, `google-antigravity` Python SDK, `claude`, `codex`), and **Google Antigravity CLI (`agy`)** native plugin / MCP / ACP / A2A integration.

---

## Crate Architecture (10 Crates)

| Crate | Responsibility |
| :--- | :--- |
| `athena-contract` | Immutable shared traits, event-stream types, wire descriptors, and protocol schemas |
| `athena-providers` | Native OpenAI `/v1/responses` (`gpt-6.1-sol`), Anthropic `/v1/messages` (`cache_control` + `defer_loading`), Custom `/v1/chat/completions`, `agy`/`agy-sdk`/`claude`/`codex` bridges, multi-key vault, circuit-breaker health matrix, fallback cascades, multimodal projection, and `/v1/models` live discovery |
| `athena-context` | `gpt-6.1-sol` Gearbox, SHA-256 prefix-locked prompt assembler, `arXiv:2611.34147` model-driven context tools (`context_inspect`, `context_fold`, `context_pin`, `context_set_budget`), BPE token estimator, stale `ToolResult` auto-pruner, adaptive 1h/5m cache TTLs, and cache USD savings telemetry |
| `athena-tools` | Polymorphic ACI (`apply_patch`, indentation-tolerant `str_replace`, atomic batch `hashline_edit` with stale-read guards & self-healing neighborhoods, `read_file`, `write_file`, `list_dir`, `preview_diff`), Rust/TS/Python/Go + LSP JSON diagnostics sensor, ConPTY/POSIX shell, Shadow-Git, and Git worktrees |
| `athena-runtime` | Async Tokio event-sourced session kernel, single-writer SQLite WAL + FTS5 store, parallel Git worktree subagent swarm (`run_swarm`, `delegate_subagent`, `swarm_fanout`), non-blocking approval queue, anti-"polite liar" test/CI tamper verifier, and Atropos / OpenHands / Markdown trajectory exporter |
| `athena-memory` | Hybrid SQLite WAL + FTS5 BM25 + cosine token/trigram memory graph (`ArchitectureFact`, `UserPreference`, `BugPostmortem`, `CommandRecipe`), supersession conflict resolution, secret scanning, bidirectional `MEMORY.md`/`USER.md` sync, and 4 memory tools |
| `athena-eval` | Deterministic SWE-bench / Terminal-bench style `pass@1`, `pass@k`, and `pass^k` benchmark & reality-assertion grading engine (`AthenaEvalRunner`) |
| `athena-protocols` | Hierarchical `AGENTS.md`/`GEMINI.md`/`SKILL.md` loader, root `hooks.json` camelCase runner, MCP client & 9-tool MCP stdio server, IDE ACP server, Agent2Agent (`A2A`) `/.well-known/agent.json` & `/a2a` server, zero-bloat HTTP/SSE Gateway + live dark-mode Web Dashboard (`/dashboard`) + Telegram/Discord/Slack notifiers, 5-field Cron scheduler, and verified skill synthesizer |
| `athena-cli` | 60fps frame-coalesced Ratatui TUI, `athena.toml` layered config, `agy`-compatible `-p --output-format text\|json\|stream-json` headless CLI, and full command suite (`mcp`, `acp`, `gateway`, `cron`, `swarm`, `bench`, `memory`, `models`, `export`, `sessions`, `plugin`, `doctor`) |
| `athena-app` | Standalone compiled production binary (`athena` / `athena.exe`) |

---

## Quickstart

### 1. Interactive 60fps Terminal TUI
```powershell
$env:OPENAI_API_KEY = "sk-..."
.\bin\athena.exe
```

### 2. Multi-Provider, Fallback Cascade & Official CLI/SDK Bridges
```powershell
# Workhorse GPT-6.1 Sol (/v1/responses + apply_patch + Gearbox)
.\bin\athena.exe -p "Inspect the workspace and summarize the crate graph" --output-format stream-json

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
cargo test --workspace --locked
cargo build --release -p athena-app --locked
```
