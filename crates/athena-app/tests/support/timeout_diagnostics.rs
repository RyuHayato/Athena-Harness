//! Test-only transparent timing wrappers. They retain production operations,
//! stream order, approval policy, and the fixtures' original functional budgets.
use std::{future::Future, path::{Path, PathBuf}, sync::{Arc, Mutex}, time::{Duration, Instant, SystemTime, UNIX_EPOCH}};
use async_trait::async_trait;
use athena_contract::*;

type ApprovalRecord = (ApprovalRequest, Result<ApprovalDecision, String>);
#[derive(Clone)]
pub(super) struct Trace {
    name: &'static str,
    started: Instant,
    entries: Arc<Mutex<Vec<String>>>,
    receipts: Arc<Mutex<Vec<ToolReceipt>>>,
    approvals: Arc<Mutex<Vec<ApprovalRecord>>>,
    readiness: tokio::sync::watch::Sender<Vec<ReadinessInterval>>,
    sessions: Arc<Mutex<Vec<Arc<dyn HarnessSession>>>>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadinessKind { EvalBaseline, Checkpoint }
#[derive(Clone, Debug)]
struct ReadinessInterval { kind: ReadinessKind, started: Instant, ended: Option<Instant> }
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct ReadinessCounts { pub baseline: usize, pub checkpoints: usize }
#[derive(Debug)]
struct BudgetReading { functional: Duration, active_deadline: Option<Instant> }
fn read_budget(started: Instant, now: Instant, intervals: &[ReadinessInterval], functional_limit: Duration, readiness_limit: Duration, expected: ReadinessCounts) -> Result<BudgetReading, String> {
    let baseline = intervals.iter().filter(|interval| interval.kind == ReadinessKind::EvalBaseline).count();
    let checkpoints = intervals.iter().filter(|interval| interval.kind == ReadinessKind::Checkpoint).count();
    if baseline > expected.baseline || checkpoints > expected.checkpoints {
        return Err(format!("unexpected readiness phases: baseline={baseline}, checkpoints={checkpoints}; expected {expected:?}"));
    }
    let mut readiness_elapsed = Duration::ZERO;
    let mut active_deadline = None;
    for interval in intervals {
        let elapsed = interval.ended.unwrap_or(now).saturating_duration_since(interval.started);
        if elapsed >= readiness_limit {
            return Err(format!("{:?} readiness exceeded {readiness_limit:?}: elapsed={elapsed:?}", interval.kind));
        }
        readiness_elapsed += elapsed;
        if interval.ended.is_none() {
            assert!(active_deadline.is_none(), "readiness phases must not overlap");
            active_deadline = Some(interval.started + readiness_limit);
        }
    }
    let functional = now.saturating_duration_since(started).saturating_sub(readiness_elapsed);
    if functional >= functional_limit {
        return Err(format!("functional/approval budget exceeded {functional_limit:?}: functional={functional:?}, readiness={readiness_elapsed:?}"));
    }
    Ok(BudgetReading { functional, active_deadline })
}
#[derive(Clone)]
struct ToolReceipt { session_id: String, name: String, args: serde_json::Value, result: Result<ToolOutput, String> }
impl Trace {
    pub(super) fn new(name: &'static str) -> Self {
        Self { name, started: Instant::now(), entries: Arc::new(Mutex::new(Vec::new())), receipts: Arc::new(Mutex::new(Vec::new())), approvals: Arc::new(Mutex::new(Vec::new())), readiness: tokio::sync::watch::channel(Vec::new()).0, sessions: Arc::new(Mutex::new(Vec::new())) }
    }
    pub(super) fn mark(&self, phase: impl AsRef<str>) {
        let wall_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
        let line = format!("{wall_ms} +{:?} {}", self.started.elapsed(), phase.as_ref());
        self.entries.lock().unwrap().push(line.clone());
        eprintln!("timeout-diagnostic {}: {line}", self.name);
    }
    pub(super) fn summary(&self) -> Vec<String> { self.entries.lock().unwrap().clone() }
    fn readiness_begin(&self, kind: ReadinessKind) {
        self.readiness.send_modify(|intervals| {
            assert!(intervals.iter().all(|interval| interval.ended.is_some()), "readiness phases must not overlap");
            intervals.push(ReadinessInterval { kind, started: Instant::now(), ended: None });
        });
    }
    fn readiness_end(&self, kind: ReadinessKind) {
        self.readiness.send_modify(|intervals| {
            let interval = intervals.last_mut().expect("readiness began");
            assert_eq!(interval.kind, kind);
            assert!(interval.ended.is_none(), "readiness ends once");
            interval.ended = Some(Instant::now());
        });
    }
    /// Keep the original cumulative functional budget. Only the measured real
    /// eval baseline and Git snapshots pause it, each with its own hard bound.
    /// Exact phase counts also make bypassing readiness a test failure.
    pub(super) async fn within_readiness<F: Future>(&self, functional_limit: Duration, expected: ReadinessCounts, operation: F) -> Result<F::Output, String> {
        self.within_readiness_limit(functional_limit, Duration::from_secs(30), expected, operation).await
    }
    async fn within_readiness_limit<F: Future>(&self, functional_limit: Duration, readiness_limit: Duration, expected: ReadinessCounts, operation: F) -> Result<F::Output, String> {
        let started = Instant::now();
        let mut changes = self.readiness.subscribe();
        let offset = {
            let intervals = changes.borrow();
            assert!(intervals.iter().all(|interval| interval.ended.is_some()), "budget must start before readiness");
            intervals.len()
        };
        let mut operation = Box::pin(operation);
        let mut completed = false;
        let failure = loop {
            let snapshot = changes.borrow_and_update().clone();
            let intervals = &snapshot[offset..];
            let reading = match read_budget(started, Instant::now(), intervals, functional_limit, readiness_limit, expected) {
                Ok(reading) => reading,
                Err(error) => break error,
            };
            let deadline = reading.active_deadline.unwrap_or_else(|| Instant::now() + functional_limit.saturating_sub(reading.functional));
            tokio::select! {
                result = &mut operation => {
                    completed = true;
                    let snapshot = changes.borrow().clone();
                    let intervals = &snapshot[offset..];
                    let reading = match read_budget(started, Instant::now(), intervals, functional_limit, readiness_limit, expected) {
                        Ok(reading) => reading,
                        Err(error) => break error,
                    };
                    let baseline = intervals.iter().filter(|interval| interval.kind == ReadinessKind::EvalBaseline).count();
                    let checkpoints = intervals.iter().filter(|interval| interval.kind == ReadinessKind::Checkpoint).count();
                    if baseline != expected.baseline || checkpoints != expected.checkpoints || intervals.iter().any(|interval| interval.ended.is_none()) {
                        break format!("incomplete readiness: baseline={baseline}, checkpoints={checkpoints}; expected {expected:?}; intervals={intervals:?}");
                    }
                    self.mark(format!("budget.complete functional_elapsed={:?} functional_limit={functional_limit:?} readiness_limit={readiness_limit:?} phases={intervals:?}", reading.functional));
                    return Ok(result);
                },
                _ = changes.changed() => {},
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {},
            }
        };
        self.mark(format!("budget.failed {failure}"));
        // Preserve the original error even if cancellation/drain also fails.
        // A real session cancel prevents a dropped consumer leaving approval
        // work parked; cleanup itself is independently bounded.
        let sessions = self.sessions.lock().unwrap().clone();
        if !sessions.is_empty() {
            let cancelled = tokio::time::timeout(Duration::from_secs(5), async {
                for session in sessions {
                    self.mark(format!("cleanup.cancel sid={} result={:?}", session.session_id(), session.cancel().await));
                }
            }).await;
            self.mark(format!("cleanup.cancel_complete bounded={:?}", cancelled.is_ok()));
            if !completed {
                let drained = tokio::time::timeout(Duration::from_secs(5), &mut operation).await;
                self.mark(format!("cleanup.drain_complete bounded={:?}", drained.is_ok()));
            }
        }
        Err(failure)
    }
    fn shell_receipt(&self, command: &str) -> ToolReceipt {
        let receipts = self.receipts.lock().unwrap();
        let matching: Vec<_> = receipts.iter().filter(|receipt| receipt.name == "shell" && receipt.args["command"] == command).collect();
        assert_eq!(matching.len(), 1, "expected exactly one actual shell invocation for {command:?}");
        (*matching[0]).clone()
    }
    fn assert_shell_approval(&self, receipt: &ToolReceipt, command: &str, allowed: bool) {
        let approvals = self.approvals.lock().unwrap();
        let matching: Vec<_> = approvals.iter().filter(|(request, _)| request.tool_name == "shell" && request.command_or_path == command && request.session_id == receipt.session_id).collect();
        assert_eq!(matching.len(), 1, "compound command must use the real approval route exactly once");
        let decision = matching[0].1.as_ref().expect("approval decision");
        assert_eq!(matches!(decision, ApprovalDecision::AllowOnce | ApprovalDecision::AllowPrefix { .. }), allowed, "actual approval decision: {decision:?}");
    }
    pub(super) fn assert_shell_success(&self, body: &str, call_id: &str, command: &str, stdout_lines: &[&str]) {
        let receipt = self.shell_receipt(command);
        self.assert_shell_approval(&receipt, command, true);
        let actual = receipt.result.expect("actual shell must return an execution receipt");
        assert!(!actual.is_error, "actual shell failed: {actual:?}");
        assert_eq!(actual.metadata.get("command").and_then(|v| v.as_str()), Some(command));
        assert_eq!(actual.metadata.get("status").and_then(|v| v.as_str()), Some("exited"));
        assert_eq!(actual.metadata.get("exit_code").and_then(|v| v.as_i64()), Some(0));
        for key in ["success", "output_complete"] {
            assert_eq!(actual.metadata.get(key).and_then(|v| v.as_bool()), Some(true), "actual shell {key}: {actual:?}");
        }
        assert_eq!(actual.metadata.get("timed_out").and_then(|v| v.as_bool()), Some(false));
        assert_eq!(actual.metadata.get("stderr_bytes").and_then(|v| v.as_u64()), Some(0), "stdout assertion must not match stderr");
        assert!(actual.metadata.get("stdout_bytes").and_then(|v| v.as_u64()).unwrap_or(0) > 0);
        let stdout = actual.output.split_once("\n[process status: ").expect("structured shell output footer").0;
        assert_eq!(stdout.trim_end_matches(['\r', '\n']).lines().collect::<Vec<_>>(), stdout_lines, "actual stdout");
        assert_eq!(function_call_output(body, call_id, command), actual.output, "model must receive the exact actual receipt for {call_id}");
    }
    pub(super) fn assert_shell_denied(&self, body: &str, call_id: &str, command: &str) {
        let receipt = self.shell_receipt(command);
        self.assert_shell_approval(&receipt, command, false);
        let error = receipt.result.expect_err("denied shell must not return a process execution receipt");
        assert!(error.contains("denied"), "actual denial: {error}");
        let output = function_call_output(body, call_id, command);
        assert!(output.contains("denied"), "model must receive correlated denial: {output}");
        assert!(!output.contains("[process status:"), "denied call must have no process receipt: {output}");
    }
}
fn function_call_output(body: &str, call_id: &str, command: &str) -> String {
    let request: serde_json::Value = serde_json::from_str(body).expect("Responses request JSON");
    let input = request["input"].as_array().expect("Responses input array");
    let calls: Vec<_> = input.iter().filter(|item| item["type"] == "function_call" && item["call_id"] == call_id).collect();
    assert_eq!(calls.len(), 1, "one correlated function call {call_id}");
    assert_eq!(calls[0]["name"], "shell");
    let args: serde_json::Value = serde_json::from_str(calls[0]["arguments"].as_str().expect("function arguments")).expect("function argument JSON");
    assert_eq!(args["command"], command, "correlated command for {call_id}");
    let outputs: Vec<_> = input.iter().filter(|item| item["type"] == "function_call_output" && item["call_id"] == call_id).collect();
    assert_eq!(outputs.len(), 1, "one correlated function output {call_id}");
    outputs[0]["output"].as_str().expect("function output string").to_owned()
}

pub(super) fn toolset(inner: Arc<dyn ToolsetProvider>, trace: Trace) -> Arc<dyn ToolsetProvider> {
    Arc::new(TracedToolset { inner, trace })
}
struct TracedToolset { inner: Arc<dyn ToolsetProvider>, trace: Trace }
#[async_trait]
impl ToolsetProvider for TracedToolset {
    fn tools_for_strategy(&self, strategy: EditStrategy) -> Vec<Arc<dyn Tool>> {
        self.inner.tools_for_strategy(strategy).into_iter().map(|inner| {
            Arc::new(TracedTool { inner, trace: self.trace.clone() }) as Arc<dyn Tool>
        }).collect()
    }
    fn research_tools(&self) -> Vec<Arc<dyn Tool>> { self.inner.research_tools() }
    async fn snapshot_workspace(&self, cwd: &Path, label: &str) -> Result<String, AthenaError> {
        self.trace.mark(format!("checkpoint.begin cwd={} label={label}", cwd.display()));
        self.trace.readiness_begin(ReadinessKind::Checkpoint);
        let result = self.inner.snapshot_workspace(cwd, label).await;
        self.trace.readiness_end(ReadinessKind::Checkpoint);
        self.trace.mark(format!("checkpoint.end ok={}", result.is_ok()));
        result
    }
    async fn restore_snapshot(&self, cwd: &Path, sha: &str) -> Result<(), AthenaError> { self.inner.restore_snapshot(cwd, sha).await }
    async fn generate_repo_map(&self, root: &Path) -> Result<String, AthenaError> {
        self.trace.mark("repo_map.begin");
        let result = self.inner.generate_repo_map(root).await;
        self.trace.mark(format!("repo_map.end ok={}", result.is_ok()));
        result
    }
    async fn collect_diagnostics(&self, cwd: &Path, paths: &[PathBuf]) -> Result<Vec<DiagnosticEntry>, AthenaError> {
        self.trace.mark("diagnostics.begin");
        let result = self.inner.collect_diagnostics(cwd, paths).await;
        self.trace.mark(format!("diagnostics.end ok={}", result.is_ok()));
        result
    }
}
struct TracedTool { inner: Arc<dyn Tool>, trace: Trace }
#[async_trait]
impl Tool for TracedTool {
    fn schema(&self) -> ToolSchema { self.inner.schema() }
    async fn execute(&self, args: serde_json::Value, ctx: &ToolExecutionContext) -> Result<ToolOutput, AthenaError> {
        let name = self.schema().name;
        self.trace.mark(format!("tool.begin name={name} sid={} args={args}", ctx.session_id));
        let mut context = ctx.clone();
        context.approval_gate = Arc::new(TracedApproval { inner: ctx.approval_gate.clone(), trace: self.trace.clone() });
        let receipt_args = args.clone();
        let result = self.inner.execute(args, &context).await;
        self.trace.receipts.lock().unwrap().push(ToolReceipt { session_id: ctx.session_id.clone(), name: name.clone(), args: receipt_args, result: result.as_ref().cloned().map_err(ToString::to_string) });
        self.trace.mark(format!("tool.end name={name} ok={} metadata={:?}", result.is_ok(), result.as_ref().ok().map(|output| &output.metadata)));
        if let Ok(output) = &result {
            let content: String = output.output.chars().take(4096).collect();
            self.trace.mark(format!("tool.content name={name} is_error={} content={content:?}", output.is_error));
        }
        result
    }
}
struct TracedApproval { inner: Arc<dyn ApprovalGate>, trace: Trace }
#[async_trait]
impl ApprovalGate for TracedApproval {
    async fn request_approval(&self, req: ApprovalRequest) -> Result<ApprovalDecision, AthenaError> {
        self.trace.mark(format!("approval.request.begin {req:?}"));
        let request = req.clone();
        let result = self.inner.request_approval(req).await;
        self.trace.approvals.lock().unwrap().push((request, result.as_ref().cloned().map_err(ToString::to_string)));
        self.trace.mark(format!("approval.request.end {result:?}"));
        result
    }
}

pub(super) fn hooks(inner: Arc<dyn LifecycleHookBridge>, trace: Trace) -> Arc<dyn LifecycleHookBridge> {
    Arc::new(TracedHooks { inner, trace })
}
struct TracedHooks { inner: Arc<dyn LifecycleHookBridge>, trace: Trace }
#[async_trait]
impl LifecycleHookBridge for TracedHooks {
    async fn on_session_start(&self, common: &HookInputCommon) -> Result<Vec<String>, AthenaError> {
        self.trace.mark("hook.session_start.begin");
        let result = self.inner.on_session_start(common).await;
        self.trace.mark(format!("hook.session_start.end ok={}", result.is_ok()));
        result
    }
    async fn on_pre_tool_use(&self, common: &HookInputCommon, call_id: &str, name: &str, args: &serde_json::Value, step: usize) -> Result<PreToolHookOutcome, AthenaError> {
        self.trace.mark(format!("hook.pre_tool.begin call={call_id} name={name}"));
        let result = self.inner.on_pre_tool_use(common, call_id, name, args, step).await;
        self.trace.mark(format!("hook.pre_tool.end call={call_id} ok={}", result.is_ok()));
        result
    }
    async fn on_post_tool_use(&self, common: &HookInputCommon, call_id: &str, name: &str, args: &serde_json::Value, step: usize, error: Option<&str>) -> Result<(), AthenaError> {
        self.trace.mark(format!("hook.post_tool.begin call={call_id} name={name}"));
        let result = self.inner.on_post_tool_use(common, call_id, name, args, step, error).await;
        self.trace.mark(format!("hook.post_tool.end call={call_id} ok={}", result.is_ok()));
        result
    }
    async fn on_stop(&self, common: &HookInputCommon, execution: usize, reason: &str, continuation: bool, idle: bool) -> Result<StopHookOutcome, AthenaError> {
        self.trace.mark(format!("hook.stop.begin reason={reason}; model/tool phase complete"));
        let result = self.inner.on_stop(common, execution, reason, continuation, idle).await;
        self.trace.mark(format!("hook.stop.end ok={}", result.is_ok()));
        result
    }
    async fn on_user_prompt_submit(&self, common: &HookInputCommon, prompt: &str) -> Result<PromptHookOutcome, AthenaError> {
        self.inner.on_user_prompt_submit(common, prompt).await
    }
    async fn on_pre_invocation(&self, common: &HookInputCommon, invocation: serde_json::Value, step: usize) -> Result<Vec<String>, AthenaError> {
        self.inner.on_pre_invocation(common, invocation, step).await
    }
    async fn on_post_invocation(&self, common: &HookInputCommon, invocation: serde_json::Value, step: usize) -> Result<(), AthenaError> {
        self.inner.on_post_invocation(common, invocation, step).await
    }
}

pub(super) fn session(inner: Arc<dyn HarnessSession>, trace: Trace) -> Arc<dyn HarnessSession> {
    {
        let mut sessions = trace.sessions.lock().unwrap();
        if !sessions.iter().any(|session| session.session_id() == inner.session_id()) { sessions.push(inner.clone()); }
    }
    Arc::new(TracedSession { inner, trace })
}
struct TracedSession { inner: Arc<dyn HarnessSession>, trace: Trace }
#[async_trait]
impl HarnessSession for TracedSession {
    fn session_id(&self) -> &str { self.inner.session_id() }
    fn current_target(&self) -> ModelTarget { self.inner.current_target() }
    fn is_research(&self) -> bool { self.inner.is_research() }
    fn workspace(&self) -> Option<PathBuf> { self.inner.workspace() }
    fn execution_backend(&self) -> ExecutionBackendInfo { self.inner.execution_backend() }
    async fn current_clarification(&self) -> Result<Option<ClarificationQuestion>, AthenaError> { self.inner.current_clarification().await }
    async fn submit_prompt(&self, prompt: String, phase: TaskPhase) -> Result<EventStream, AthenaError> {
        self.trace.mark(format!("submit.begin sid={}", self.session_id()));
        let stream = self.inner.submit_prompt(prompt, phase).await?;
        self.trace.mark("submit.stream_ready");
        Ok(stream)
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { self.inner.undo_last_turn().await }
    async fn fork_session(&self, id: &str) -> Result<String, AthenaError> { self.inner.fork_session(id).await }
    async fn resolve_approval(&self, id: &str, decision: ApprovalDecision) -> Result<(), AthenaError> {
        self.trace.mark(format!("approval.resolve.begin id={id} decision={decision:?}"));
        let result = self.inner.resolve_approval(id, decision).await;
        self.trace.mark(format!("approval.resolve.end id={id} ok={}", result.is_ok()));
        result
    }
    async fn switch_model(&self, target: ModelTarget) -> Result<(), AthenaError> { self.inner.switch_model(target).await }
    async fn cancel(&self) -> Result<(), AthenaError> { self.inner.cancel().await }
}

pub(super) fn evaluator(inner: Arc<dyn EvalEngine>, trace: Trace) -> Arc<dyn EvalEngine> {
    Arc::new(TracedEvaluator { inner, trace })
}
struct TracedEvaluator { inner: Arc<dyn EvalEngine>, trace: Trace }
#[async_trait]
impl EvalEngine for TracedEvaluator {
    async fn run_suite(&self, kernel: Arc<dyn HarnessKernel>, tasks: Vec<EvalTaskSpec>, k: usize, max_concurrency: usize) -> Result<EvalSuiteReport, AthenaError> {
        self.trace.mark("eval.begin; sandbox/baseline precedes create_session");
        self.trace.readiness_begin(ReadinessKind::EvalBaseline);
        let kernel = Arc::new(TracedKernel { inner: kernel, trace: self.trace.clone() });
        let result = self.inner.run_suite(kernel, tasks, k, max_concurrency).await;
        self.trace.mark(format!("eval.end ok={}", result.is_ok()));
        result
    }
}
struct TracedKernel { inner: Arc<dyn HarnessKernel>, trace: Trace }
#[async_trait]
impl HarnessKernel for TracedKernel {
    async fn create_session(&self, cwd: PathBuf, target: ModelTarget) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        self.trace.readiness_end(ReadinessKind::EvalBaseline);
        self.trace.mark("create_session.begin; eval sandbox/baseline finished");
        let result = self.inner.create_session(cwd, target).await;
        self.trace.mark(format!("create_session.end ok={}", result.is_ok()));
        result.map(|inner| session(inner, self.trace.clone()))
    }
    async fn create_session_with_config(&self, config: SessionConfig) -> Result<Arc<dyn HarnessSession>, AthenaError> {
        self.trace.readiness_end(ReadinessKind::EvalBaseline);
        self.trace.mark("create_session.begin; eval sandbox/baseline finished");
        let result = self.inner.create_session_with_config(config).await;
        self.trace.mark(format!("create_session.end ok={}", result.is_ok()));
        result.map(|inner| session(inner, self.trace.clone()))
    }
    async fn resume_session(&self, id: &str) -> Result<Arc<dyn HarnessSession>, AthenaError> { self.inner.resume_session(id).await }
    async fn search_sessions(&self, query: &str) -> Result<Vec<SessionSummary>, AthenaError> { self.inner.search_sessions(query).await }
    async fn run_swarm(&self, cwd: PathBuf, specs: Vec<SubagentSpec>, n: usize) -> Result<Vec<SubagentResult>, AthenaError> { self.inner.run_swarm(cwd, specs, n).await }
    async fn export_trajectory(&self, id: &str, format: TrajectoryFormat) -> Result<String, AthenaError> { self.inner.export_trajectory(id, format).await }
    async fn export_trajectory_redacted(&self, id: &str, format: TrajectoryFormat) -> Result<String, AthenaError> { self.inner.export_trajectory_redacted(id, format).await }
    async fn discover_models(&self, base: Option<&str>) -> Result<Vec<DiscoveredModel>, AthenaError> { self.inner.discover_models(base).await }
    fn memory_engine(&self) -> Option<Arc<dyn MemoryEngine>> { self.inner.memory_engine() }
    async fn run_eval_suite(&self, tasks: Vec<EvalTaskSpec>, k: usize, n: usize) -> Result<EvalSuiteReport, AthenaError> { self.inner.run_eval_suite(tasks, k, n).await }
}

#[cfg(test)]
mod budget_tests {
    use super::*;
    #[tokio::test]
    async fn readiness_budget_rejects_stuck_checkpoint() {
        let trace = Trace::new("budget_stuck_readiness");
        let result = trace.within_readiness_limit(Duration::from_secs(1), Duration::from_millis(10), ReadinessCounts { baseline: 0, checkpoints: 1 }, async {
            trace.readiness_begin(ReadinessKind::Checkpoint);
            std::future::pending::<()>().await;
        }).await;
        assert!(result.unwrap_err().contains("Checkpoint readiness exceeded"));
    }
    #[tokio::test]
    async fn readiness_budget_rejects_stuck_functional_approval() {
        let trace = Trace::new("budget_stuck_approval");
        let result = trace.within_readiness_limit(Duration::from_millis(10), Duration::from_secs(1), ReadinessCounts::default(), std::future::pending::<()>()).await;
        assert!(result.unwrap_err().contains("functional/approval budget exceeded"));
    }
    #[test]
    fn readiness_budget_preserves_cumulative_functional_time() {
        // Deterministic clock arithmetic: 40ms functional + 100ms real
        // readiness + 40ms functional must exceed 70ms, even though neither
        // functional segment alone reaches the limit. No scheduler timing
        // assumption can make this regression pass or become flaky.
        let started = Instant::now();
        let intervals = [ReadinessInterval { kind: ReadinessKind::Checkpoint, started: started + Duration::from_millis(40), ended: Some(started + Duration::from_millis(140)) }];
        let expected = ReadinessCounts { baseline: 0, checkpoints: 1 };
        assert_eq!(read_budget(started, started + Duration::from_millis(150), &intervals, Duration::from_millis(70), Duration::from_secs(1), expected).unwrap().functional, Duration::from_millis(50));
        assert!(read_budget(started, started + Duration::from_millis(180), &intervals, Duration::from_millis(70), Duration::from_secs(1), expected).unwrap_err().contains("functional/approval budget exceeded"));
    }
}
