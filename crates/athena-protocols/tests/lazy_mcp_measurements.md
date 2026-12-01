# Prompt 16: offline lazy MCP discovery evidence

This is an offline wiring and permission check against local synthetic MCP
servers, not evidence about a live model's tool selection or quality. No live
provider, external MCP service, or network endpoint outside loopback was used.

Reproduce the focused check from D:/Harness with:

    & 'C:/Users/Ryuzaki/.cargo/bin/cargo.exe' test --locked --offline -p athena-protocols --target-dir target/wave3-agent6 --test lazy_mcp -- --nocapture

The focused suite has four passing tests on Windows (three portable tests and
one real local PowerShell stdio transport test). The 100-tool HTTP fixture prints:

| Observation | Captured value |
| --- | ---: |
| Initial lazy declaration bytes | 940 |
| Eager declaration bytes for 100 tools | 46,601 |
| Initial declaration bytes saved | 45,661 |
| Selected schemas returned to the model-facing caller | 1 |
| Scripted lazy bridge tool calls (search, schema, invoke) | 3 |
| Scripted eager tool calls (invoke) | 1 |
| Additional model-facing tool round trips | 2 |
| Lazy upstream HTTP exchanges | 4 |
| Eager upstream HTTP exchanges | 4 |
| Additional upstream HTTP exchanges | 0 |
| Lazy upstream tools/list response JSON body bytes | 45,345 |
| Lazy upstream request JSON body bytes in total | 420 |

Declaration bytes are actual UTF-8 serde_json serializations of the initial
Vec<ToolSchema> for the bridge and the eager, namespaced Vec<ToolSchema>. They
exclude messages, provider-specific declaration wrappers, and HTTP headers;
they are not captured provider request-body measurements. The lazy initial
declaration does not contain any synthetic tool's payload schema and does not
connect to the server. The scripted call counts describe this tested sequence,
not measured live model turns or token usage.

Both upstream flows perform initialize, notifications/initialized, tools/list,
and tools/call. The notification is an HTTP exchange without a JSON-RPC result.
Standard MCP tools/list transfers all 100 schemas upstream. search_tools exposes
only bounded names/descriptions; get_tool_schema returns one selected schema
from that session's cached catalog and adds no upstream exchange. No unsupported
schema-by-name MCP wire request is used. The explicit legacy list_tools action
can still return the whole catalog, and discover_mcp_tools still eagerly returns
all 100 namespaced executable tools for existing callers.

The HTTP and stdio checks execute an authorized invocation once, then deny
invocations from both the existing session and a second session. Denied calls
execute zero times; HTTP denial adds zero upstream traffic. A denied second
stdio session also cannot use the first session's cached launch approval to
search the catalog. Invocation approval is checked on every restricted-session
call, including cached connections, rather than treating AllowOnce as permanent
authority. Connections/catalogs are keyed by session, canonical workspace, and
configured server. SandboxMode::Bypass retains the existing approval bypass.

Run the complete lease check with:

    & 'C:/Users/Ryuzaki/.cargo/bin/cargo.exe' test --locked --offline -p athena-protocols -p athena-cli --target-dir target/wave3-agent6

The Windows stdio check is conditional on cfg(windows); other platforms run the
portable HTTP and discovery tests. Model usage, elapsed model time, live model
success rates, and live-service compatibility are not measured here.
