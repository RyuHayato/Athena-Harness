# Athena Harness (`athena`)

Next-generation Rust AI agent harness engineered for **`gpt-6.1-sol`** (`/v1/responses`), **Anthropic Claude** (`/v1/messages`), **Custom OpenAI-Compatible Models** (`/v1/chat/completions`), official **CLI bridges** (`agy`, `claude`, `codex`), and **Google Antigravity CLI (`agy`)** native plugin/MCP/ACP integration.

---

## Quickstart

### 1. Run Interactive 60fps Terminal TUI
```powershell
$env:OPENAI_API_KEY = "sk-..."
.\bin\athena.exe
```

### 2. Headless `agy`-Compatible Mode (`text` | `json` | `stream-json`)
```powershell
# Workhorse GPT-6.1 Sol (/v1/responses + apply_patch + Gearbox)
.\bin\athena.exe -p "Inspect the workspace and summarize the crate graph" --output-format stream-json

# Anthropic Claude (/v1/messages + explicit cache_control + defer_loading + str_replace)
$env:ANTHROPIC_API_KEY = "sk-ant-..."
.\bin\athena.exe -m anthropic --effort high -p "Refactor error handling"

# Custom OpenAI-Compatible Endpoint (vLLM / Ollama / SGLang / OpenRouter + hashline anchors)
$env:CUSTOM_OPENAI_API_KEY = "..."
.\bin\athena.exe -m custom -p "Update config parser"

# Official Authenticated CLI Bridges (no separate API key required if CLI is logged in)
.\bin\athena.exe -m agy -p "Run repository diagnostics"
.\bin\athena.exe -m claude-cli -p "Explain recent changes"
.\bin\athena.exe -m codex-cli -p "Write unit tests"
```

### 3. Isolated Parallel Worktree Execution
```powershell
.\bin\athena.exe -w feature-auth -p "Implement token rotation tests"
```

### 4. Antigravity (`agy`) Plugin, MCP & IDE ACP Servers
```powershell
# Validate the bundled native Antigravity plugin
.\bin\athena.exe plugin validate .\antigravity-plugin

# Install into Antigravity CLI (once bin\athena.exe is on PATH)
agy plugin install D:\Harness\antigravity-plugin

# Run as an MCP Stdio Server or IDE Agent Client Protocol (ACP) Server
.\bin\athena.exe mcp serve
.\bin\athena.exe acp serve

# Check workspace & credential health
.\bin\athena.exe doctor
```

---

## Configuration (`athena.toml`)

Place an optional `athena.toml` in your repository root or `%APPDATA%\athena\athena.toml`:

```toml
model = "gpt-6.1-sol"
effort = "high"      # low | medium | high | xhigh | max
tier = "standard"    # flex | standard | fast | ultrafast
sandbox = "restricted"
verification = true

[profiles.local-qwen]
provider = "custom"
model = "Qwen3-Coder-32B"
base_url = "http://localhost:8000/v1"
protocol = "openai-chat-completions"
```

## Building & Testing From Source

```powershell
cargo test --workspace --locked
cargo build --release -p athena-app --locked
```
