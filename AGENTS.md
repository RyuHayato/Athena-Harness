# Athena Harness — Workspace Architecture & Parallel Agent Rules

Athena Harness (`athena`) is a next-generation Rust AI agent harness engineered for **`gpt-6.1-sol`** (OpenAI `/v1/responses`), **Anthropic Claude** (`/v1/messages`), **Custom OpenAI-Compatible Endpoints** (`/v1/chat/completions`), sanctioned **CLI/SDK bridges** (`agy`, `claude`, `codex`), and **Google Antigravity CLI (`agy`)** native compatibility.

## Strict Multi-Agent Parallel Execution Rules (Same-Workspace Safety)

When multiple agents execute concurrently inside this repository:

1. **Immutable Shared Files (READ-ONLY):**
   - Root `Cargo.toml`, `Cargo.lock`, `.cargo/config.toml`, `.gitignore`, `AGENTS.md`
   - `crates/athena-contract/**`
   - `crates/athena-app/**`
   - *(Note on Windows Toolchain Path: If `cargo` is not yet in your shell's `PATH`, invoke `C:\Users\Ryuzaki\.cargo\bin\cargo.exe` directly; `.cargo/config.toml` already points `rustc` and `cc` at the installed WinLibs MinGW-w64 `gcc.exe` and `ar.exe`.)*
2. **Exclusive Crate Leases:**
   - **Agent 1:** `crates/athena-providers/**` and `crates/athena-context/**`
   - **Agent 2:** `crates/athena-tools/**` and `crates/athena-runtime/**`
   - **Agent 3:** `crates/athena-protocols/**`, `crates/athena-cli/**`, and `antigravity-plugin/**`
3. **Isolated Cargo Target Directories & Locked Builds:**
   - Never run `cargo check` or `cargo test` against the default `target/` directory while sibling agents run.
   - Always pass your dedicated `--target-dir` (`target/agent1`, `target/agent2`, or `target/agent3`), `-p <your-crates>`, and `--locked` so Cargo never mutates `Cargo.lock` or contends on `.cargo-lock` / Windows `.exe` locks.
4. **No Mutating Root Git Commands During Parallel Runs:**
   - Do **not** run `git add`, `git commit`, `git checkout`, `git reset`, `git stash`, or `git clean` on the workspace root during parallel execution. All Git/Shadow-Git/Worktree tests MUST run inside `tempfile::TempDir` directories outside the workspace.
5. **Preserve Public Entry Signatures:**
   - Keep the canonical public struct names and constructors in each crate's `src/lib.rs` intact so `crates/athena-app` links all crates cleanly once parallel execution finishes.
