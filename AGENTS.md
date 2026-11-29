# Athena Harness — Workspace Architecture & 6-Agent Parallel Fleet Rules

**Canonical Shared Workspace Root:** `D:\Harness`

Athena Harness (`athena`) is a 10-crate Rust AI agent harness engineered for **`gpt-6.1-sol`** (OpenAI `/v1/responses`), **Anthropic Claude** (`/v1/messages`), **Custom OpenAI-Compatible Endpoints** (`/v1/chat/completions`), sanctioned **CLI/SDK bridges** (`agy`, `google-antigravity` Python SDK, `claude`, `codex`), and **Google Antigravity CLI (`agy`)** native compatibility.

## Strict Multi-Agent Parallel Execution Rules (Same-Workspace Safety in `D:\Harness`)

When the **6 Wave-3 Builders** execute concurrently inside `D:\Harness`:

1. **Immutable Shared Files (READ-ONLY):**
   - Root `Cargo.toml`, `Cargo.lock`, `.cargo/config.toml`, `.gitignore`, `AGENTS.md`, `Readme.md`
   - `crates/athena-contract/**`
   - `crates/athena-app/**`
   - *(Note on Windows Toolchain Path: If `cargo` is not yet in your shell's `PATH`, invoke `C:\Users\Ryuzaki\.cargo\bin\cargo.exe` directly; `.cargo/config.toml` already points `rustc`, `dlltool`, and `cc` at the installed WinLibs MinGW-w64 toolchain.)*
2. **6 Disjoint Crate Leases (Zero File Overlap & Zero Cross-Agent Cargo DAG Coupling):**
   - **Agent 1 (`target/wave3-agent1`):** `crates/athena-tools/src/**` and `crates/athena-tools/tests/**`
   - **Agent 2 (`target/wave3-agent2`):** `crates/athena-runtime/src/**` and `crates/athena-runtime/tests/**`
   - **Agent 3 (`target/wave3-agent3`):** `crates/athena-memory/src/**` and `crates/athena-memory/tests/**`
   - **Agent 4 (`target/wave3-agent4`):** `crates/athena-eval/src/**` and `crates/athena-eval/tests/**`
   - **Agent 5 (`target/wave3-agent5`):** `crates/athena-providers/src/**`, `crates/athena-providers/tests/**`, `crates/athena-context/src/**`, and `crates/athena-context/tests/**`
   - **Agent 6 (`target/wave3-agent6`):** `crates/athena-protocols/src/**`, `crates/athena-protocols/tests/**`, `crates/athena-cli/src/**`, `crates/athena-cli/tests/**`, and `antigravity-plugin/**`
3. **Isolated Cargo Target Directories & Locked Offline Builds:**
   - Never run `cargo check` or `cargo test` against the default `target/` directory while sibling agents run.
   - Always pass your dedicated `--target-dir` (`target/wave3-agent1` .. `target/wave3-agent6`), `-p <your-crates>`, and `--locked --offline` so Cargo never mutates `Cargo.lock` or contends on `.cargo-lock` / Windows `.exe` locks.
4. **No Mutating Root Git Commands During Parallel Runs:**
   - Do **not** run `git add`, `git commit`, `git checkout`, `git reset`, `git stash`, or `git clean` on `D:\Harness` during parallel execution. All Git/Shadow-Git/Worktree tests MUST run inside `tempfile::TempDir` directories outside `D:\Harness`.
5. **Preserve Public Entry Signatures & Existing 173 Passing Tests:**
   - Keep `MultiProtocolRouter::new_default()`, `AthenaContextEngine::new()`, `AthenaToolset::new()`, `AthenaKernel::open(...)` + `.with_memory(...)` + `.with_eval(...)`, `AthenaMemoryStore::open(...)`, `AthenaEvalRunner::new()`, `AthenaProtocolHub::new()`, and `athena_cli::run_from_env(...)` intact so `crates/athena-app` links all 10 crates cleanly once all 6 agents finish.
