# Opt-in isolated execution: operator contract

Host execution remains the default for new sessions and is explicitly selectable
with --execution-backend host. An existing session keeps its persisted backend
when the selector is omitted. A conflicting explicit selector or configuration
fails; requested isolation never falls back to Host execution.

The initial isolated interface is headless. Only guest shell, shell_output,
and shell_kill tools are executable. Project hooks, compiler diagnostics, host
file tools, memory imports, MCP, skills, provider-native bridges, worktrees,
research, delegation, and the TUI are unavailable in this mode. A denied path
fails before its project callbacks. The model transport remains a separately
authorized external service; the guest itself has no network.
An initial isolated TUI invocation is rejected before bookkeeping is opened.
Switching from an ordinary TUI to an isolated session may reconnect and inspect
the trusted backend to identify it, then refuses adoption. That inspection does
not execute a guest command, project hook or provider request.

Select an absolute, external operator-owned JSON file explicitly. Workspace
athena.toml cannot choose the engine. The JSON must contain exactly config
and seed, be at most 64 KiB, and use an existing engine executable, existing
external state directory, explicit local endpoint and already-local immutable
image ID. No engine installation, image pull or remote endpoint is attempted.
The engine, daemon/socket, image, state directory and copied seed files are
trusted operator inputs. A container is not a virtual machine.

    {
      "config": {
        "engine": "C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe",
        "endpoint": "npipe:////./pipe/docker_engine",
        "image": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "state_dir": "D:\\AthenaPrivate\\guest-state",
        "memory_mb": 256,
        "pids": 64,
        "cpu_millis": 1000,
        "tmpfs_mb": 16,
        "control_timeout_ms": 15000
      },
      "seed": {"type": "empty"}
    }

Replace the example image ID with a verified local image containing the required
shell and archive utilities. Empty seed copies no source bytes. An explicit
{"type":"selected","paths":["src/lib.rs"]} seed copies only authorized regular
files; links, special files and recognized credential/control paths are rejected.
The exclusion rules cannot detect secrets embedded in an otherwise allowed file.
The guest works in an engine-managed volume, with no host workspace bind, home
directory, credential mount or daemon socket inside the guest.

    athena --execution-backend isolated --isolated-config D:\AthenaPrivate\isolated.json -C D:\Project -p 'Inspect the guest copy'
    athena execution --session SESSION_ID status --output-format json
    athena execution --session SESSION_ID stop --output-format stream-json
    athena execution --session SESSION_ID snapshot --label before-edit
    athena execution --session SESSION_ID restore --snapshot SNAPSHOT_ID
    athena --resume SESSION_ID -p 'Continue using the persisted isolated backend'

Session bookkeeping and trusted config/state must be outside the inspected source,
including physical aliases. The descriptor records owner, source, normalized
configuration and filesystem generation. Cold resume reconnects to that binding
without reseeding. Unknown or malformed state returns unavailable. A non-ready
guest filesystem permits recovery inspection/stop/explicit restore retry, while
model/tool execution stays blocked.

Stop is repeatable and requests bounded stop/inspection of owned guest processes.
Killing a Docker client alone is not proof that a guest stopped. Timeout and
cancellation are recorded independently of observed process state. Reconnect
inspects durable handles and never replays a dispatched command with an ambiguous
receipt. Reports separate filesystem_recovery from each process_recovery;
an unknown process remains unknown even if filesystem restoration succeeds.
Explicit restore uses a retained snapshot ID, stops owned processes, restores into
a new generation, and invalidates old generation work. An interrupted restore can
be inspected and explicitly retried with that ID.
Automatic before-tool snapshots are Host-only. Guest snapshots and restores are
explicit execution controls; tool dispatch never creates an implicit snapshot.

Stop is not deletion. Manifests, snapshots, containers and volumes are retained;
reports expose retained resources and cleanup failures. The CLI does not currently
provide resource deletion. There are per-session caps of 128 commands and 16
snapshots. Resource limits do not impose a portable daemon disk quota. Operator
retention and cleanup remain necessary.

Machine lifecycle output is one athena.execution_control.v1 document for JSON,
or one document per operation for stream JSON. Snapshot returns its exact ID;
restore reports the resulting generation. Progress and errors use stderr.
The evidence field is preserved: mock_engine proves orchestration only and
local_engine describes actual engine observations.

This workspace's automated app fixture tests missing-engine refusal in fresh and
cold processes, startup fencing and mock report/lifecycle wiring. The disposable
real-guest edit/host-sentinel proof was not run: the user explicitly blocked real
engine execution, and no available engine was established. Mock tests do not
prove the operating-system boundary or live image behavior.
