Prompt 05 request measurements, 2026-11-30

These are UTF-8 JSON bytes captured at a loopback HTTP server from the production
stream transports. They are not token estimates or live model-quality results.
The before request reconstructs the previous assembler's full `Core tool digest`
block and passes it through the same adapter; the after fixture is independently
checked against `AthenaContextEngine::assemble_request` by the context crate.
The catalogs (2 and 100 tools), instructions, history and model options are
identical across all three protocols.

| Transport | Tools | Total before/after | System before/after | Declarations before/after | History before/after |
| --- | ---: | ---: | ---: | ---: | ---: |
| Responses | 2 | 2478 / 1321 | 1281 / 124 | 943 / 943 | 101 / 101 |
| Responses | 100 | 103124 / 47479 | 55769 / 124 | 47101 / 47101 | 101 / 101 |
| Messages | 2 | 2587 / 1408 | 1446 / 267 | 959 / 959 | 95 / 95 |
| Messages | 100 | 101665 / 45998 | 55934 / 267 | 45549 / 45549 | 95 / 95 |
| Chat Completions | 2 | 2462 / 1307 | 1307 / 152 | 969 / 969 | 70 / 70 |
| Chat Completions | 100 | 104382 / 48739 | 55795 / 152 | 48401 / 48401 | 70 / 70 |

Component counts serialize the corresponding field values, including JSON
escaping. Chat system/history values are separately serialized message arrays.
Totals also include field names, separators and model/options framing.

Reproduce the capture and component counts:

```powershell
& 'C:\Users\Ryuzaki\.cargo\bin\cargo.exe' test --locked --offline -p athena-providers --target-dir target/wave3-agent5 --test schema_request_bytes -- --nocapture
```

`captured_requests_remove_duplicate_schemas_and_preserve_wire_meaning` asserts
required `target` and nested `options.required_scope_token` parameters, enums,
additionalProperties, stable tool order, history identity and Anthropic tool,
instruction and repo-map cache markers. The static marker moved from the removed
digest block to the instruction block. The text-only Chat fallback still emits
its complete schema catalog and `<tool_call>` syntax once.

Bridge audit: agy, Claude and Codex receive JSON with `system`, `tools` and
`conversation`; SDK receives the sanitized full invocation request. Small
requests travel in argv and large ones over stdin. A new unit test decodes both
paths for each dialect with 2/100 tools and compares complete tool declarations.
The embedded Python SDK mock verifies LocalAgentConfig retains project
instructions, complete required arguments and the SDK tool-call-stream guidance,
with exactly one schema copy in system instructions. The installed live SDK/CLI
services were not invoked.

Validation command:

```powershell
& 'C:\Users\Ryuzaki\.cargo\bin\cargo.exe' test --locked --offline -p athena-providers -p athena-context --target-dir target/wave3-agent5
```

246 passed, 0 failed, 0 ignored: context 65 (14 unit + 51 integration), providers
181 (142 unit + 39 integration). Doc tests: 0.
