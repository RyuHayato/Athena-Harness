//! Deterministic `pass@k` and `pass^k` harness benchmark & assertion grading engine (`athena-eval`).
//!
//! Exclusive write lease: **Wave-3 Agent 4**.
//! Keep `AthenaEvalRunner` and `AthenaEvalRunner::new()` intact so `athena-app` links cleanly.

use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{AthenaError, EvalEngine, EvalSuiteReport, EvalTaskSpec, HarnessKernel};

#[derive(Default)]
pub struct AthenaEvalRunner;

impl AthenaEvalRunner {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl EvalEngine for AthenaEvalRunner {
    async fn run_suite(
        &self,
        _kernel: Arc<dyn HarnessKernel>,
        _tasks: Vec<EvalTaskSpec>,
        k: usize,
        _max_concurrency: usize,
    ) -> Result<EvalSuiteReport, AthenaError> {
        Ok(EvalSuiteReport {
            k: k.max(1),
            cases: Vec::new(),
            mean_pass_at_1: 0.0,
            mean_pass_at_k: 0.0,
            mean_pass_hat_k: 0.0,
        })
    }
}
