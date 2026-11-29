# Athena Harness — Workspace Architecture & Parallel Agent Rules

**Canonical Shared Workspace Root:** `D:\Harness`

Athena Harness (`athena`) is a next-generation Rust AI agent harness engineered for **`gpt-6.1-sol`** (OpenAI `/v1/responses`), **Anthropic Claude** (`/v1/messages`), **Custom OpenAI-Compatible Endpoints** (`/v1/chat/completions`), sanctioned **CLI/SDK bridges** (`agy`, `google-antigravity` Python SDK, `claude`, `codex`), and **Google Antigravity CLI (`agy`)** native compatibility.

## Strict Multi-Agent Parallel Execution Rules (Same-Workspace Safety in `D:\Harness`)

When multiple builders execute concurrently inside `D:\Harness`:

1. **Immutable Shared Files (READ-ONLY):**
   - Root `Cargo.toml`, `Cargo.lock`, `.cargo/config.toml`, `.gitignore`, `AGENTS.md`, `Readme.md`
   - `crates/athena-contract/**`
   - `crates/athena-app/**`
   - *(Note on Windows Toolchain Path: If `cargo` is not yet in your shell's `PATH`, invoke `C:\Users\Ryuzaki\.cargo\bin\cargo.exe` directly; `.cargo/config.toml` already points `rustc`, `dlltool`, and `cc` at the installed WinLibs MinGW-w64 toolchain.)*
2. **Exclusive Crate Leases:**
   - **Builder 1:** `crates/athena-providers/src/**`, `crates/athena-providers/tests/**`, `crates/athena-context/src/**`, and `crates/athena-context/tests/**`
   - **Builder 2:** `crates/athena-tools/src/**`, `crates/athena-tools/tests/**`, `crates/athena-runtime/src/**`, and `crates/athena-runtime/tests/**`
   - **Builder 3:** `crates/athena-protocols/src/**`, `crates/athena-protocols/tests/**`, `crates/athena-cli/src/**`, `crates/athena-cli/tests/**`, and `antigravity-plugin/**`
3. **Isolated Cargo Target Directories & Locked Offline Builds:**
   - Never run `cargo check` or `cargo test` against the default `target/` directory while sibling builders run.
   - Always pass your dedicated `--target-dir` (`target/wave2-agent1`, `target/wave2-agent2`, or `target/wave2-agent3`), `-p <your-crates>`, and `--locked --offline` so Cargo never mutates `Cargo.lock` or contends on `.cargo-lock` / Windows `.exe` locks.
4. **No Mutating Root Git Commands During Parallel Runs:**
   - Do **not** run `git add`, `git commit`, `git checkout`, `git reset`, `git stash`, or `git clean` on `D:\Harness` during parallel execution. All Git/Shadow-Git/Worktree tests MUST run inside `tempfile::TempDir` directories outside `D:\Harness`.
5. **Preserve Public Entry Signatures & Existing Tests:**
   - Do not break any existing Wave-1 public exports or tests! Keep `MultiProtocolRouter::new_default()`, `AthenaContextEngine::new()`, `AthenaToolset::new()`, `AthenaKernel::open(...)`, `AthenaProtocolHub::new()`, and `athena_cli::run_from_env(...)` intact so `crates/athena-app` links all crates cleanly once all 3 builders finish.
