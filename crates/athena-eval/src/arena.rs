//! Multi-model head-to-head arena: statistical confidence, flake scoring,
//! regression gating and leaderboard rendering.
//!
//! The arena compares [`EvalSuiteReport`]s produced for different model
//! targets (e.g. `gpt-6.1-sol` vs `glm-5.3-flash` vs `claude-sonnet-4-5`) on
//! identical task suites:
//!
//! * [`flake_index`] quantifies **non-determinism**: `pass@k - pass^k`.
//!   `0.0` means perfectly consistent (always passes or always fails); a
//!   large gap means flaky capability — the model *can* solve the task
//!   (pass@k) yet fails strict production reliability (pass^k).
//! * [`compare_suites`] computes per-task and suite-wide deltas and flags
//!   `regressions`, `improvements` and `flaky_tasks`; the
//!   [`SuiteComparisonReport::has_blocking_regression`] gate drives CI.
//! * [`render_arena_markdown`] renders a multi-model leaderboard ranked by
//!   mean `pass^k`, then mean `pass@k`, then mean latency.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use athena_contract::{EvalCaseReport, EvalSuiteReport};

/// Gaps below this epsilon are float-noise (e.g. `pass@1` and `pass^1`
/// differing by one ulp), never genuine flakiness.
pub const DEFAULT_FLAKY_THRESHOLD: f64 = 1e-9;

/// Quantifies non-determinism of a `(pass@k, pass^k)` pair:
/// `(pass@k - pass^k).clamp(0.0, 1.0)`.
///
/// * `0.0` — 100% consistent behaviour (all trials pass, or all fail);
/// * large gap — flaky capability: at least one of `k` samples passes
///   (`pass@k` high) but *every* consecutive trial succeeding (`pass^k`) is
///   far less likely.
///
/// A negative raw gap (mathematically impossible for the estimators, but
/// possible from independent report inputs) clamps to `0.0`.
pub fn flake_index(pass_at_k: f64, pass_hat_k: f64) -> f64 {
    (pass_at_k - pass_hat_k).clamp(0.0, 1.0)
}

/// Per-task side-by-side comparison of a candidate against a baseline.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskComparison {
    pub task_id: String,
    pub baseline_pass_at_1: f64,
    pub candidate_pass_at_1: f64,
    pub baseline_pass_at_k: f64,
    pub candidate_pass_at_k: f64,
    pub baseline_pass_hat_k: f64,
    pub candidate_pass_hat_k: f64,
    /// `candidate - baseline` for each metric.
    pub delta_pass_at_1: f64,
    pub delta_pass_at_k: f64,
    pub delta_pass_hat_k: f64,
    /// `baseline.avg_duration_ms / candidate.avg_duration_ms` — `> 1.0`
    /// means the candidate is faster. `1.0` when either duration is `0`
    /// (no signal).
    pub speedup_ratio: f64,
    /// Candidate non-determinism (`pass@k - pass^k`, clamped).
    pub flake_index_candidate: f64,
}

/// Suite-wide comparison of a candidate report against a baseline report,
/// ready for CI gating.
#[derive(Debug, Clone, PartialEq)]
pub struct SuiteComparisonReport {
    pub baseline_name: String,
    pub candidate_name: String,
    /// `candidate.mean - baseline.mean` for each suite-wide metric.
    pub delta_pass_at_1: f64,
    pub delta_pass_at_k: f64,
    pub delta_pass_hat_k: f64,
    /// Suite-wide speed ratio (mean baseline latency / mean candidate
    /// latency); `1.0` when either mean is `0`.
    pub speedup_ratio: f64,
    /// Human-readable one-line descriptions of every per-task regression.
    pub regressions: Vec<String>,
    /// Human-readable one-line descriptions of every per-task improvement.
    pub improvements: Vec<String>,
    /// Task ids whose candidate `flake_index` exceeds
    /// [`DEFAULT_FLAKY_THRESHOLD`] — nondeterministic under the candidate.
    pub flaky_tasks: Vec<String>,
    /// Per-task comparisons for tasks present in both reports, sorted by
    /// task id.
    pub per_task: Vec<TaskComparison>,
}

fn pct(value: f64) -> String {
    format!("{:.2}", value * 100.0)
}

fn speedup(baseline_ms: u64, candidate_ms: u64) -> f64 {
    if baseline_ms == 0 || candidate_ms == 0 {
        return 1.0;
    }
    baseline_ms as f64 / candidate_ms as f64
}

/// Compare a candidate [`EvalSuiteReport`] against a baseline report of the
/// same suite, matching cases by `task_id`.
///
/// * A per-task **regression** is any candidate `pass@k` drop (any amount).
///   Tasks present in the baseline but missing from the candidate are
///   reported as regressions too — a CI gate must not silently ignore
///   vanished tasks.
/// * A per-task **improvement** is any candidate `pass@k` gain; tasks that
///   only exist in the candidate are improvements (new capability).
/// * `flaky_tasks` uses the *candidate* report's `flake_index`.
/// * Only the intersecting task ids produce [`TaskComparison`] entries
///   (sorted by task id); suite-wide deltas always compare the report means.
pub fn compare_suites(
    baseline_name: &str,
    baseline: &EvalSuiteReport,
    candidate_name: &str,
    candidate: &EvalSuiteReport,
) -> SuiteComparisonReport {
    let baseline_cases: BTreeMap<&str, &EvalCaseReport> =
        baseline.cases.iter().map(|c| (c.task_id.as_str(), c)).collect();
    let candidate_cases: BTreeMap<&str, &EvalCaseReport> =
        candidate.cases.iter().map(|c| (c.task_id.as_str(), c)).collect();

    let mut regressions = Vec::new();
    let mut improvements = Vec::new();
    let mut flaky_tasks = Vec::new();
    let mut per_task = Vec::new();

    for (task_id, base) in &baseline_cases {
        match candidate_cases.get(*task_id) {
            Some(cand) => {
                let comparison = TaskComparison {
                    task_id: (*task_id).to_string(),
                    baseline_pass_at_1: base.pass_at_1,
                    candidate_pass_at_1: cand.pass_at_1,
                    baseline_pass_at_k: base.pass_at_k,
                    candidate_pass_at_k: cand.pass_at_k,
                    baseline_pass_hat_k: base.pass_hat_k,
                    candidate_pass_hat_k: cand.pass_hat_k,
                    delta_pass_at_1: cand.pass_at_1 - base.pass_at_1,
                    delta_pass_at_k: cand.pass_at_k - base.pass_at_k,
                    delta_pass_hat_k: cand.pass_hat_k - base.pass_hat_k,
                    speedup_ratio: speedup(base.avg_duration_ms, cand.avg_duration_ms),
                    flake_index_candidate: flake_index(cand.pass_at_k, cand.pass_hat_k),
                };
                if comparison.delta_pass_at_k < -DEFAULT_FLAKY_THRESHOLD {
                    regressions.push(format!(
                        "`{}` pass@k {}% -> {}% ({:+.4})",
                        task_id,
                        pct(base.pass_at_k),
                        pct(cand.pass_at_k),
                        comparison.delta_pass_at_k
                    ));
                } else if comparison.delta_pass_at_k > DEFAULT_FLAKY_THRESHOLD {
                    improvements.push(format!(
                        "`{}` pass@k {}% -> {}% ({:+.4})",
                        task_id,
                        pct(base.pass_at_k),
                        pct(cand.pass_at_k),
                        comparison.delta_pass_at_k
                    ));
                }
                if comparison.flake_index_candidate > DEFAULT_FLAKY_THRESHOLD {
                    flaky_tasks.push((*task_id).to_string());
                }
                per_task.push(comparison);
            }
            None => {
                regressions.push(format!(
                    "`{}` missing from candidate report (baseline pass@k {}%)",
                    task_id,
                    pct(base.pass_at_k)
                ));
            }
        }
    }
    for task_id in candidate_cases.keys() {
        if !baseline_cases.contains_key(task_id) {
            improvements.push(format!(
                "`{}` new in candidate report (pass@k {}%)",
                task_id,
                pct(candidate_cases[task_id].pass_at_k)
            ));
        }
    }

    let baseline_latency = mean_duration_ms(baseline);
    let candidate_latency = mean_duration_ms(candidate);

    SuiteComparisonReport {
        baseline_name: baseline_name.to_string(),
        candidate_name: candidate_name.to_string(),
        delta_pass_at_1: candidate.mean_pass_at_1 - baseline.mean_pass_at_1,
        delta_pass_at_k: candidate.mean_pass_at_k - baseline.mean_pass_at_k,
        delta_pass_hat_k: candidate.mean_pass_hat_k - baseline.mean_pass_hat_k,
        speedup_ratio: if baseline_latency == 0.0 || candidate_latency == 0.0 {
            1.0
        } else {
            baseline_latency / candidate_latency
        },
        regressions,
        improvements,
        flaky_tasks,
        per_task,
    }
}

/// Mean of the per-case average durations; `0.0` for an empty suite.
fn mean_duration_ms(report: &EvalSuiteReport) -> f64 {
    if report.cases.is_empty() {
        return 0.0;
    }
    let total: u128 = report.cases.iter().map(|c| c.avg_duration_ms as u128).sum();
    total as f64 / report.cases.len() as f64
}

impl SuiteComparisonReport {
    /// CI gate: `true` when the suite-wide `pass@k` drop **or any single
    /// task's** `pass@k` drop exceeds `max_drop` (an absolute fraction, e.g.
    /// `0.05` for a 5-point drop). Only genuine drops gate; improvements
    /// never block.
    pub fn has_blocking_regression(&self, max_drop: f64) -> bool {
        let max_drop = max_drop.abs();
        if self.delta_pass_at_k < -max_drop {
            return true;
        }
        self.per_task
            .iter()
            .any(|task| task.delta_pass_at_k < -max_drop)
    }
}

fn fmt_pct(value: f64) -> String {
    format!("{:.2}%", value * 100.0)
}

fn escape_md(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

/// Render a multi-model leaderboard. `entries` are `(model_name, report)`
/// pairs; ranking is mean `pass^k` (descending), then mean `pass@k`
/// (descending), then mean latency (ascending), then name — so the strictest
/// production-reliability metric decides, with capability and speed as
/// tiebreakers.
pub fn render_arena_markdown(entries: &[(&str, &EvalSuiteReport)]) -> String {
    let mut out = String::new();
    out.push_str("# Athena Multi-Model Arena\n\n");
    if entries.is_empty() {
        out.push_str("_No suite reports submitted._\n");
        return out;
    }

    let ranked: Vec<(&str, &EvalSuiteReport)> = {
        let mut ranked = entries.to_vec();
        ranked.sort_by(|(name_a, report_a), (name_b, report_b)| {
            report_b
                .mean_pass_hat_k
                .partial_cmp(&report_a.mean_pass_hat_k)
                .unwrap_or(Ordering::Equal)
                .then_with(|| {
                    report_b
                        .mean_pass_at_k
                        .partial_cmp(&report_a.mean_pass_at_k)
                        .unwrap_or(Ordering::Equal)
                })
                .then_with(|| {
                    mean_duration_ms(report_a)
                        .partial_cmp(&mean_duration_ms(report_b))
                        .unwrap_or(Ordering::Equal)
                })
                .then_with(|| (*name_a).cmp(name_b))
        });
        ranked
    };

    out.push_str(&format!("- **Models**: {}\n", ranked.len()));
    out.push_str(
        "- **Ranking**: mean pass^k, then mean pass@k, then mean latency\n\n",
    );
    out.push_str("## Leaderboard\n\n");
    out.push_str(
        "| Rank | Model | Tasks | mean pass@1 | mean pass@k | mean pass^k | mean flake | Avg ms |\n",
    );
    out.push_str("|---:|---|---:|---:|---:|---:|---:|---:|\n");
    for (rank, (name, report)) in ranked.iter().enumerate() {
        let mean_flake = crate::metrics::mean(
            &report
                .cases
                .iter()
                .map(|c| flake_index(c.pass_at_k, c.pass_hat_k))
                .collect::<Vec<_>>(),
        );
        out.push_str(&format!(
            "| {} | `{}` | {} | {} | {} | {} | {} | {:.0} |\n",
            rank + 1,
            escape_md(name),
            report.cases.len(),
            fmt_pct(report.mean_pass_at_1),
            fmt_pct(report.mean_pass_at_k),
            fmt_pct(report.mean_pass_hat_k),
            fmt_pct(mean_flake),
            mean_duration_ms(report),
        ));
    }

    out.push_str(
        "\n> `mean flake` is the mean per-task `pass@k - pass^k` gap: 0.00% is fully\n\
         > deterministic; a large gap marks flaky capability (can solve sometimes,\n\
         > rarely reliable).\n",
    );

    // Head-to-head section: every report vs the top-ranked one.
    if ranked.len() > 1 {
        let (leader_name, leader) = ranked[0];
        out.push_str("\n## Head-to-head vs leader\n\n");
        for (name, report) in ranked.iter().skip(1) {
            let comparison = compare_suites(leader_name, leader, name, report);
            out.push_str(&format!(
                "- `{}` vs `{}`: pass@k {:+.4}, pass^k {:+.4}, regressions {}, improvements {}\n",
                escape_md(name),
                escape_md(leader_name),
                comparison.delta_pass_at_k,
                comparison.delta_pass_hat_k,
                comparison.regressions.len(),
                comparison.improvements.len(),
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn case(task_id: &str, pass_at_1: f64, pass_at_k: f64, pass_hat_k: f64, ms: u64) -> EvalCaseReport {
        EvalCaseReport {
            task_id: task_id.to_string(),
            trials: 8,
            successes: (pass_at_1 * 8.0).round() as usize,
            pass_at_1,
            pass_at_k,
            pass_hat_k,
            avg_duration_ms: ms,
            failure_reasons: vec![],
        }
    }

    fn suite(cases: Vec<EvalCaseReport>) -> EvalSuiteReport {
        EvalSuiteReport {
            k: 3,
            mean_pass_at_1: crate::metrics::mean(&cases.iter().map(|c| c.pass_at_1).collect::<Vec<_>>()),
            mean_pass_at_k: crate::metrics::mean(&cases.iter().map(|c| c.pass_at_k).collect::<Vec<_>>()),
            mean_pass_hat_k: crate::metrics::mean(&cases.iter().map(|c| c.pass_hat_k).collect::<Vec<_>>()),
            cases,
        }
    }

    #[test]
    fn flake_index_scores_determinism_and_clamps() {
        // Perfectly consistent (always pass or always fail) => 0.0.
        assert_eq!(flake_index(1.0, 1.0), 0.0);
        assert_eq!(flake_index(0.0, 0.0), 0.0);
        // Flaky capability: can pass sometimes, rarely always.
        assert!((flake_index(0.875, 0.25) - 0.625).abs() < 1e-12);
        // Mathematically impossible negative gap clamps to 0.0.
        assert_eq!(flake_index(0.2, 0.5), 0.0);
    }

    #[test]
    fn compare_suites_detects_regressions_improvements_and_flake() {
        let baseline = suite(vec![
            case("solid", 1.0, 1.0, 1.0, 100),
            case("regressed", 0.9, 1.0, 0.9, 200),
            case("still-flaky", 0.4, 0.875, 0.25, 300),
        ]);
        let candidate = suite(vec![
            case("solid", 1.0, 1.0, 1.0, 90),
            case("regressed", 0.5, 0.625, 0.125, 210),
            case("still-flaky", 0.4, 0.875, 0.25, 290),
        ]);
        let report = compare_suites("baseline", &baseline, "candidate", &candidate);

        assert_eq!(report.baseline_name, "baseline");
        assert_eq!(report.candidate_name, "candidate");
        assert_eq!(report.regressions.len(), 1);
        assert!(report.regressions[0].contains("`regressed`"));
        assert!(report.improvements.is_empty());
        // Both nondeterministic candidates: `regressed` (0.625 vs 0.125) and
        // `still-flaky` (0.875 vs 0.25), in task-id order.
        assert_eq!(
            report.flaky_tasks,
            vec!["regressed".to_string(), "still-flaky".to_string()]
        );
        assert_eq!(report.per_task.len(), 3);
        let regressed = report
            .per_task
            .iter()
            .find(|t| t.task_id == "regressed")
            .expect("regressed task");
        assert!((regressed.delta_pass_at_k - (0.625 - 1.0)).abs() < 1e-12);
        // 200ms -> 210ms: candidate got slower, speedup < 1.
        assert!((regressed.speedup_ratio - 200.0 / 210.0).abs() < 1e-12);
        // Suite-wide deltas.
        assert!(report.delta_pass_at_k < 0.0);
        assert!(report.has_blocking_regression(0.05));
        assert!(!report.has_blocking_regression(0.5));
    }

    #[test]
    fn compare_suites_flags_missing_and_new_tasks() {
        let baseline = suite(vec![case("gone", 1.0, 1.0, 1.0, 100)]);
        let candidate = suite(vec![case("fresh", 1.0, 1.0, 1.0, 100)]);
        let report = compare_suites("base", &baseline, "cand", &candidate);
        // A vanished task is a regression (never silently ignored).
        assert_eq!(report.regressions.len(), 1);
        assert!(report.regressions[0].contains("`gone`"));
        assert!(report.regressions[0].contains("missing from candidate"));
        // A brand-new passing task is an improvement.
        assert_eq!(report.improvements.len(), 1);
        assert!(report.improvements[0].contains("`fresh`"));
        // No intersecting tasks => no per-task rows.
        assert!(report.per_task.is_empty());
        // Suite-wide means still compare.
        assert!((report.delta_pass_at_k - 0.0).abs() < 1e-12);
    }

    #[test]
    fn blocking_gate_only_fires_on_real_drops() {
        let baseline = suite(vec![case("t", 0.8, 0.9, 0.8, 100)]);
        let improved = compare_suites("b", &baseline, "c", &suite(vec![case("t", 0.9, 1.0, 1.0, 100)]));
        assert!(!improved.has_blocking_regression(0.0));
        assert!(!improved.has_blocking_regression(0.05));

        let baseline_pair = suite(vec![
            case("a", 1.0, 1.0, 1.0, 100),
            case("b", 1.0, 1.0, 1.0, 100),
        ]);
        let candidate_pair = suite(vec![
            case("a", 1.0, 1.0, 1.0, 100),
            case("b", 0.9, 0.9, 0.9, 100),
        ]);
        let mixed = compare_suites("b", &baseline_pair, "c", &candidate_pair);
        // Suite-wide drop is only 0.05, but task `b` dropped 0.10: a gate of
        // 0.05 must catch the per-task regression.
        assert!((mixed.delta_pass_at_k - (-0.05)).abs() < 1e-12);
        assert!(mixed.has_blocking_regression(0.05));
        assert!(!mixed.has_blocking_regression(0.11));
    }

    #[test]
    fn zero_durations_degrade_speedup_to_neutral() {
        let baseline = suite(vec![case("t", 1.0, 1.0, 1.0, 0)]);
        let candidate = suite(vec![case("t", 1.0, 1.0, 1.0, 50)]);
        let report = compare_suites("b", &baseline, "c", &candidate);
        assert!((report.speedup_ratio - 1.0).abs() < 1e-12);
        assert!((report.per_task[0].speedup_ratio - 1.0).abs() < 1e-12);

        let baseline_fast = suite(vec![case("t", 1.0, 1.0, 1.0, 100)]);
        let report2 = compare_suites("b", &baseline_fast, "c", &candidate);
        assert!((report2.speedup_ratio - 2.0).abs() < 1e-12);
    }

    #[test]
    fn arena_markdown_ranks_by_pass_hat_k_then_pass_at_k() {
        let sol_report = suite(vec![case("t", 1.0, 1.0, 1.0, 500)]);
        let flash_report = suite(vec![case("t", 0.9, 1.0, 0.9, 100)]);
        let sonnet_report = suite(vec![case("t", 0.95, 1.0, 0.95, 300)]);
        let md = render_arena_markdown(&[
            ("glm-5.3-flash", &flash_report),
            ("gpt-6.1-sol", &sol_report),
            ("claude-sonnet-4-5", &sonnet_report),
        ]);
        assert!(md.contains("# Athena Multi-Model Arena"));
        // Ranked by mean pass^k: sol (1.0) first, then sonnet (0.95), then
        // flash (0.9) despite flash being fastest.
        let sol_rank = md.find("| 1 | `gpt-6.1-sol` |").expect("sol rank 1");
        let sonnet_rank = md.find("| 2 | `claude-sonnet-4-5` |").expect("sonnet rank 2");
        let flash_rank = md.find("| 3 | `glm-5.3-flash` |").expect("flash rank 3");
        assert!(sol_rank < sonnet_rank && sonnet_rank < flash_rank);
        assert!(md.contains("100.00%"));
        assert!(md.contains("90.00%"));
        // Head-to-head section vs the leader.
        assert!(md.contains("## Head-to-head vs leader"));
        assert!(md.contains("`glm-5.3-flash` vs `gpt-6.1-sol`"));
    }

    #[test]
    fn arena_markdown_tiebreaks_by_latency_then_name_and_escapes_pipes() {
        // Identical metrics: faster model wins.
        let slow_report = suite(vec![case("t", 1.0, 1.0, 1.0, 200)]);
        let fast_report = suite(vec![case("t", 1.0, 1.0, 1.0, 100)]);
        let md = render_arena_markdown(&[("slow|model", &slow_report), ("fast-model", &fast_report)]);
        let fast_rank = md.find("| 1 | `fast-model` |").expect("fast rank 1");
        assert!(fast_rank < md.find("| 2 | `slow\\|model` |").expect("escaped slow rank 2"));
        assert!(!md.contains("`slow|model`"));

        // Identical metrics AND latency: name ascending.
        let zeta_report = suite(vec![case("t", 1.0, 1.0, 1.0, 100)]);
        let alpha_report = suite(vec![case("t", 1.0, 1.0, 1.0, 100)]);
        let md = render_arena_markdown(&[("zeta", &zeta_report), ("alpha", &alpha_report)]);
        assert!(md.find("| 1 | `alpha` |").expect("alpha rank 1")
            < md.find("| 2 | `zeta` |").expect("zeta rank 2"));
    }

    #[test]
    fn arena_markdown_handles_empty_and_single_entries() {
        let md = render_arena_markdown(&[]);
        assert!(md.contains("_No suite reports submitted._"));
        let single_report = suite(vec![]);
        let md = render_arena_markdown(&[("only", &single_report)]);
        assert!(md.contains("| 1 | `only` |"));
        assert!(md.contains("| 0 |"));
    }
}
