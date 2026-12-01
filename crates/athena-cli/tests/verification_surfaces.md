# Verification surfaces, prompt 18

The CLI consumes the runtime-owned examples directly from
`crates/athena-runtime/tests/fixtures/verification_reports.json`. These are offline
event/turn replay checks. They are not evidence of a live model trial or a new
shell execution. The serial capstone should run its real composed session through
the same public event consumers.

Design note: terminal/CLI, developers reading observed process evidence; existing
Athena typography, palette, layout and keyboard behavior. DESIGN_VARIANCE=1,
MOTION_INTENSITY=1, VISUAL_DENSITY=7. Status words and command details carry the
meaning without color. Render checks use 110x40 and 80x30 terminal buffers.

Both human surfaces use `athena_cli::verification::VerificationView`. Its reducer
accepts the versioned Notice envelope for the current session/head, ignores
additive fields, and clears active results after continuation or a checkpoint.
TUI session switches and undo clear results before the first new event. A legacy
`Verification passed.` notice is protected-file integrity only, with project
checks explicitly unrecorded. No stdout keyword or assistant claim creates a
command receipt. A requested but blocked command shows no recorded execution
outcome, while a completed exit 7 displays the command, cwd, exit code and reason.

For serial integration, use the existing `run_headless_pretty_with_status` or the
new injectable plain/machine entry point:

```rust,ignore
athena_cli::run_headless_with_status(
    session, prompt, athena_cli::OutputFormat::Text,
    &mut assistant_stdout, &mut evidence_stderr, false,
).await?;
```

The generic parameters are `W: tokio::io::AsyncWrite + Unpin` and
`S: tokio::io::AsyncWrite + Unpin`; session is `Arc<dyn HarnessSession>`, prompt
is `String`, and the final bool is the existing auto-approval policy. Text mode
keeps assistant text on stdout and verification on plain stderr, including
non-TTY/NO_COLOR runs. JSON keeps the existing single-document envelope and
stream-json keeps one original HarnessEvent per line; neither writes human
status. The report remains the original JSON string inside Notice.message.

Focused surface checks:

```powershell
& 'C:/Users/Ryuzaki/.cargo/bin/cargo.exe' test --locked --offline -p athena-cli --test verification_surfaces --target-dir target/wave3-agent6
```

The direct slash-dispatch test also exercises resume, fork, undo and creation of
a real isolated Git worktree in an external TempDir, proving old verification
does not remain active while waiting for a new event. Full lease validation:

```powershell
& 'C:/Users/Ryuzaki/.cargo/bin/cargo.exe' test --locked --offline -p athena-protocols -p athena-cli --target-dir target/wave3-agent6
```
