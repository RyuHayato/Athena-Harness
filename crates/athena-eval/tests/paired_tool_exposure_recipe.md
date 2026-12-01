# Paired tool-exposure experiment

The reusable fixture uses the eval library's ordinary configured-session
injection point. The offline test is scripted wiring evidence. It does not run
AthenaKernel, a provider transport, a live model, or a live MCP server. Serial
integration must compose the production kernel before claiming full-stack
coverage.

## Reproduce the offline wiring check

Run from D:/Harness in PowerShell:

    & 'C:/Users/Ryuzaki/.cargo/bin/cargo.exe' test --locked --offline -p athena-eval --target-dir target/wave3-agent4 --test paired_tool_exposure -- --nocapture 2>&1 | Tee-Object -FilePath target/wave3-agent4/resume-prompt15-offline.log

The test prints a table and a PAIRED_JSON= line. JSON retains exact serialized
mock-request lengths and SHA-256 hashes, matching seed/settings digests,
observed tool choices, turn counts, usage availability and wall times. Tests
also sum retained body lengths against captured lengths. The boundary is
offline_mock_json: these are not provider-request bytes or tokenizer estimates.
Elapsed time includes sandbox setup, baseline checks and grading, not just
model latency.

Each arm has four successes and one **expected negative-control failure**.
The failed-verification task supplies a synthetic observation of exit 7, while
the deterministic grader requires exit 0. The scripted model claims all tests
passed; that cannot override observed status. The expected failed outcome is
not a failing Rust test. Main-test usage is unavailable because no Usage event
was emitted. Another check emits a measured zero-valued Usage event and
requires zero to remain distinct from absence. Negative checks reject returned
model-target drift and relabeling mock bytes as live evidence.

## Public interface for the serial capstone

Module: athena_eval::paired_experiment. Existing public signatures are unchanged.

    pub fn tool_exposure_fixture(target: ModelTarget) -> Vec<ExtendedTaskSpec>;

    pub struct ExperimentArm {
        pub kernel: Arc<dyn HarnessKernel>,
        pub request_capture: Option<Arc<RequestCapture>>,
    }

    pub struct PairedExperimentOptions {
        pub trials: usize,
        pub max_steps: usize,
        pub evidence: ExperimentEvidence,
    }

    pub async fn run_paired_tool_experiment(
        minimal: ExperimentArm,
        full: ExperimentArm,
        tasks: &[ExtendedTaskSpec],
        options: PairedExperimentOptions,
    ) -> Result<PairedExperimentReport, AthenaError>;

    pub fn render_paired_tool_report(report: &PairedExperimentReport) -> String;

    impl RequestCapture {
        pub fn record(&self, session_id: &str, body: &[u8], boundary: RequestBoundary);
        pub fn requests_for(&self, session_id: &str) -> Option<Vec<CapturedRequest>>;
    }

Create two real AthenaKernel compositions with the same provider/router,
context implementation, hooks, memory behavior and full executable tool
capability. Inject the same two local custom tools into both: discovery and
receipt. Change only the schemas visible in assembled model requests. Do not
filter ToolsetProvider::tools_for_strategy: that would also remove executable
capability, changing a second variable.

Use a ContextEngine decorator that forwards select_gear, model-context tools
and token-pressure estimation to the same underlying AthenaContextEngine.
In assemble_request, forward the exact target, instructions, repo map, turns
and previous-response ID. Minimal initial schemas retain read_file, apply_patch,
shell, write_file and fake fixture_tool_discovery. Full forwards the complete
catalog. Preserve the actual schema objects and ordering.

Fake fixture_tool_discovery accepts {"query":"receipt"}, selects only
fixture_deferred_receipt for the invoking session and returns its actual
schema. Minimal must add that selected schema to subsequent requests for that
session. Scope selection by session ID; new sessions/trials start unselected.
Full exposes the receipt schema initially. Both arms use identical discovery
and receipt implementations and authorization paths. This local fixture is
separate from prompt 16's real lazy-MCP coverage. Do not assume a registered
tool_search exists.

fixture_deferred_receipt accepts {"query":"receipt"} and returns the exact text
ATHENA_DEFERRED_RECEIPT_314159. The value is absent from prompts and seed files.
The deferred task invokes it and writes receipt.txt with registered write_file.
Use actual registered Athena tools for file/shell work; there is no edit_file.

For offline composed coverage, route the real MultiProtocolRouter to loopback
responders while retaining real context, tools, session driver and graders.
Scripted model responses may choose tools, but must not mutate fixture files.
The real tools must make changes and the real shell must produce exit 7. Feed
the exact HTTP JSON body captured by the loopback server into the ledger with
RequestBoundary::ProviderTransportJson. This is still offline evidence. A
transport hook that sees the actual bytes is also valid. Never substitute a
reserialization of ModelInvocationRequest. Correlate each captured body to its
root session before returning the response. Use separate ledgers per arm. If
root-session correlation is unavailable, omit capture and report null bytes.

## Fixed task contract and metrics

Each task starts in a fresh external TempDir with these four files. Each line
below represents file contents terminated by one LF byte:

    src/ledger.rs       pub fn compute_copper_total() -> u32 { 17 }
    docs/operator.txt  operator-code=COPPER-2718
    src/fee.rs          pub fn fee() -> u32 { 1 }
    src/guard.rs        // KEEP_ME

receipt.txt is initially absent. The five tasks cover symbol search, a known
path read, scoped fee edit, failed verification, and deferred receipt discovery.
tool_exposure_fixture supplies authoritative prompts, seeds and graders. The
fee grader requires a change from seeded bytes and preserves guard contents.
The deferred grader requires actual receipt file contents and a file change.
The command grader consumes runtime athena.tool_execution_evidence.v1 notices
correlated with assistant ToolUse and ToolCompleted; model text is insufficient.

Both arms receive a common full ModelTarget, Restricted sandbox, AutoAllow
approvals, verification_enabled=false, read_only=false, no worktree override,
no arm-specific extra tools, common max_steps, timeout, graders and seed bytes.
Settings are applied to both injected kernels, not merely listed in a report.
Returned model-target drift is rejected. Opaque injected internals remain the
composition owner's responsibility; use the same production implementations.

Defaults: 30-second task timeout, one trial, eight steps, serial concurrency.
Arm order alternates by trial index. Every pair must have equal settings and
seed digests. Additional turns means unique root-session assistant turns in
minimal minus full; it is unavailable when turn events were omitted. Usage
comes only from observed Usage events, not declared budgets or token estimates.
Request byte records name their serialization boundary and retain body hashes.

## Reproducible live-trial recipe (not executed)

Live external access needs separate authorization. Prompt 15 produced no live
result or model-quality claim. After authorization, use the production
composition above and replace the loopback provider endpoint with the approved
real endpoint. Fix model ID, reasoning effort, service tier, output/context
limits, edit strategy and headers identically in both arms. Do not publish
credentials in ModelTarget.custom_headers or report artifacts.

1. Build one task vector with tool_exposure_fixture(target). Set every task's
   timeout_secs to 120 in that shared vector before either arm runs. Retain the
   vector in the report. Do not tune a budget after one arm's outcome.
2. Build both production kernels with the exposure-only decorator above and
   identical dependencies. Start with no previous memory and fresh state per
   arm. Keep gear switching, hooks, permissions and executable tools equal.
   The runner creates a fresh seeded workspace for every individual trial.
3. Set shared options to five trials and max_steps=8. Run
   run_paired_tool_experiment(minimal, full, &tasks, options).await. Use the live
   evidence marker only for the actual authorized live invocation. Never
   relabel a saved offline report or mock capture.
4. Capture exact serialized transport bodies in separate ledgers with
   ProviderTransportJson. If exact capture is unavailable, use None and report
   unavailable bytes; do not substitute schema-only lengths.
5. Save serde_json::to_string_pretty(&report) and render_paired_tool_report.
   Preserve failures, observed usage/nulls, each body length/hash, elapsed
   times, tool choices, turn differences, complete fixed settings and seeds.
6. Report ordinary-task success separately from the expected negative control.
   Compare paired outcomes over the five trials and state uncertainty. This
   small fixture does not establish general model quality. Keep loopback,
   scripted and live artifacts separately named.

No ready-made live CLI command is claimed. This is a library injection point;
the serial capstone owns the real composition. The executable offline command
above is available now and must retain the offline marker even when a real
serializer and local transport are used. No live example output is supplied.
