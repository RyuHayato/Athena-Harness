# Athena Harness (`athena`)

Production-grade **10-crate Rust AI Agent Harness** engineered for **`gpt-6.1-sol`** (`/v1/responses`), **Anthropic Claude** (`/v1/messages`), **`GLM-5.3-Flash`** (Z.ai / Zhipu `/api/paas/v4`) & **Custom OpenAI-Compatible Models** (`/v1/chat/completions`), sanctioned **CLI & SDK bridges** (`agy`, `google-antigravity` Python SDK, `claude`, `codex`), and **Google Antigravity CLI (`agy`)** native plugin / MCP / ACP / A2A integration — featuring a **Claude-Code + Kitty Console** TrueColor TUI and a **Mythic Engraved Atelier** web control center & design skill suite.

---

## Crate Architecture (10 Crates)

| Crate | Responsibility |
| :--- | :--- |
| `athena-contract` | Shared traits (`CancellationToken`, `ApprovalPolicy`, `SessionConfig`, `EvalSuiteOptions`), event-stream types, wire descriptors, and protocol schemas |
| `athena-providers` | Native OpenAI `/v1/responses` (`gpt-6.1-sol`, `response.incomplete`, `reasoning.summary`), Anthropic `/v1/messages` (`cache_control`, `defer_loading` + `tool_search`, thinking-signature coalescing, `redacted_thinking`), first-class **`glm-5.3-flash`** (`CompatDialect::GlmFlash`, `/api/paas/v4` versioned URL joining, `thinking` toggle, `reasoning_content` replay, `ZAI_API_KEY`↔`ZHIPU_API_KEY` vault aliasing), deterministic `json_repair` ladder for malformed tool calls, piped-`stdin` `agy`/`agy-sdk`/`claude`/`codex` bridges, RAII `ProbeGuard` circuit-breaker health matrix, fallback cascades, model-family pricing, and `/v1/models` live discovery |
| `athena-context` | `gpt-6.1-sol` Gearbox, SHA-256 prefix-locked prompt assembler, `arXiv:2611.34147` model-driven context tools (`context_inspect` with `estimated_turns_until_compaction`, `context_fold`, `context_pin`, `context_set_budget`), lossless tool-output `compressor` (repeated-line dedup & progress collapse with protected error spans), vision-aware BPE token estimator, fail-closed `BudgetPolicy` guardrails, smart stale `ToolResult` auto-pruner, and adaptive cache TTLs |
| `athena-tools` | Polymorphic ACI (dominant-ending CRLF-safe & binary-guarded `apply_patch`, `str_replace`, `hashline_edit`, atomic multi-file `batch_edit`, `read_file`, `read_many_files`, `write_file`, `list_dir`, `preview_diff`, `glob_search`, deduped `grep_search`), polyglot symbol extractor (`outline_file`, `find_references`, symbol-ranked `generate_repo_map`), read-only injection-safe `git_inspect`, Rust/TS/Python/Go + LSP diagnostics, `SandboxMode`-enforced shell + background tasks (`shell_output`, `shell_kill`), `todo_write`/`todo_read`, Shadow-Git restore, and Git worktrees |
| `athena-runtime` | Async Tokio event-sourced session kernel with cooperative cancellation, live session registry, persisted `ModelTarget`/`SandboxMode` policies, prompt-level `/undo`, named `checkpoints` (`checkpoint_list`, `checkpoint_restore`), `session_recall` FTS5 tool, recursion-guarded Git worktree subagent swarm + 3-way conflict-detecting atomic `swarm_merge`, hardened approval queue, anti-"polite liar" verifier, autonomous post-turn memory curation, and secret-redacted analytics Atropos / OpenHands / Markdown trajectory exporter |
| `athena-memory` | Hybrid SQLite WAL + active-only FTS5 BM25 + 1024-bucket CJK/tech-token cosine + 2-hop typed knowledge graph (`memory_edges`, `memory_link`, `memory_related`), read-only workspace staleness & near-duplicate `hygiene` compactor, precision secret firewall, `<athena_memory>` prompt-injection-safe digests, idempotent `MEMORY.md`/`USER.md` sync, autonomous architecture/postmortem `curate_from_turns`, and 7 memory tools |
| `athena-eval` | Deterministic SWE-bench / Terminal-bench style `pass@1`, `pass@k` (`ln_1p`/`exp_m1` exact, `trials >= k`), and `pass^k` benchmark & reality-assertion grading engine (`AthenaEvalRunner`), `ExtendedAssertion` (9 variants), multi-model `arena` leaderboard & `flake_index` CI regression gate, per-trial `recorder` (`summary.json`/`transcript.txt`/`workspace.patch`), hermetic sandboxes, and process-tree kill guards |
| `athena-protocols` | Hierarchical `AGENTS.md`/`GEMINI.md`/`SKILL.md`/`.agents/plugins/*` loader, frozen session `hooks.json` camelCase runner (`hooks.md` compliant), MCP client (`<server>__<tool>` discovery) & 9-tool live-session MCP stdio server, multiplexed IDE ACP server, Agent2Agent (`A2A`) `/.well-known/agent.json` + `agent-card.json`, CSRF/Origin-hardened HTTP/SSE Gateway + **Engraved Mythic** dual-theme Web Dashboard (`/dashboard`), lock-free 5-field Cron scheduler (`cron serve`), and rollback-ledger skill synthesizer |
| `athena-cli` | 60fps Claude-Code + Kitty Console Ratatui TUI (4 curated 24-bit themes: `athena-mythic`, `parchment-light`, `claude-dark`, `kitty-mocha`, `NO_COLOR`/ANSI-16 fallback, Kitty keyboard protocol, mutable `Ctrl+O` tool cards, diff gutter, 2-row `CTX` gauge, cursor-aware composer + prompt history + `/` & `@file` pickers, `/theme`, `/compact-tools`, `/terminal`), pretty-TTY `-p` stderr streaming with pure stdout, layered `athena.toml` config (`glm-5.3-flash` built-in profile), and full command suite |
| `athena-app` | Standalone compiled production binary (`athena` / `athena.exe`) with full `athena.toml` composition-root wiring and all-10-crates E2E test suite |

## Flagship Design Skills (`antigravity-plugin/skills/` & `.agents/skills/`)

- **`athena-mythic-design`**: Mythic Engraved Atelier design system (Warm Parchment `#f2efe6` ↔ Obsidian Vellum `#16140f`, Attic Terracotta `#b0501f` / Burnished Bronze `#c86d3b`, `3px double` printed-plate rules, dual-backend copperplate engraving CLI `scripts/engrave.py`, self-contained `examples/mythic-showcase.html`, and 15-check `scripts/verify_skills.py`).
- **`athena-taste-ui`**: Anti-slop UI engineering gate (Section-0 brief-inference, quantitative `DESIGN_VARIANCE`/`MOTION_INTENSITY`/`VISUAL_DENSITY` dials, 8 rendered-point audit, and WCAG-verified terminal craft guide).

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

# Export trajectories with recognized credentials redacted. Use --raw only for private audit work.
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
