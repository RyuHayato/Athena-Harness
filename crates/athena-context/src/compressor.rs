//! Lossless semantic compression for verbose older observations.
//!
//! Before heavy full-history compaction becomes necessary, build/test tool
//! output from earlier turns carries enormous redundancy: hundreds of Cargo
//! progress lines, repeated identical compiler diagnostics, and endless
//! pytest progress dots. [`compress_verbose_observations`] deterministically
//! rewrites verbose `ToolResult` payloads in the assembled projection:
//!
//! * identical consecutive log lines deduplicate into `… [repeated N times]`;
//! * Cargo/npm/pytest progress runs longer than ten lines collapse into a
//!   summary count while `error[…]:`, `warning:`, `FAILED`, panic backtrace
//!   and final summary lines stay 100% verbatim.
//!
//! The store always keeps the original payloads: like
//! [`crate::pruner::prune_stale_tool_outputs`], only the request projection is
//! rewritten, pinned turns and the newest protected turns are never touched,
//! and a payload is replaced only when the rewrite actually shrinks it.

use athena_contract::{ContentBlock, ConversationTurn};
use serde::{Deserialize, Serialize};

/// Token pressure at/above which observation compression activates during
/// assembly — before the 0.65 stale-output pruning threshold.
pub const COMPRESS_PRESSURE_THRESHOLD: f32 = 0.45;

/// The newest N turns of a projection are never compressed.
pub const COMPRESS_RECENT_PROTECTED_TURNS: usize = 8;

/// A progress run must strictly exceed this many lines to collapse.
pub const COMPRESS_MIN_RUN_LINES: usize = 10;

/// Identical consecutive lines collapse into a repetition marker only from
/// this run length up; shorter runs stay verbatim.
const MIN_DEDUP_RUN_LINES: usize = 3;

/// Cargo build-progress line prefixes considered collapsible noise.
const CARGO_PROGRESS_PREFIXES: [&str; 11] = [
    "Compiling ",
    "Checking ",
    "Downloading ",
    "Downloaded ",
    "Packaging ",
    "Verifying ",
    "Preparing ",
    "Installing ",
    "Building ",
    "Linking ",
    "Fetching ",
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompressionStats {
    /// Turns whose projection was rewritten.
    pub turns_compressed: usize,
    /// `ToolResult` payloads replaced with a smaller deterministic summary.
    pub blocks_compressed: usize,
    /// Source log lines removed by deduplication and progress collapse.
    pub lines_removed: usize,
    /// Content characters saved in the projection.
    pub bytes_saved: usize,
}

/// Compress verbose `ToolResult` observations outside the newest
/// `recent_protected_turns`, never touching pinned turns. Purely
/// deterministic: the same transcript always produces the same projection.
pub fn compress_verbose_observations(
    turns: &mut [ConversationTurn],
    recent_protected_turns: usize,
) -> CompressionStats {
    let mut stats = CompressionStats::default();
    let eligible_end = turns.len().saturating_sub(recent_protected_turns);
    for turn in turns.iter_mut().take(eligible_end) {
        if turn.pinned {
            continue;
        }
        let mut turn_compressed = false;
        for block in turn.blocks.iter_mut() {
            let ContentBlock::ToolResult { content, .. } = block else {
                continue;
            };
            let compressed = compress_log_text(content);
            if compressed.len() < content.len() {
                stats.lines_removed = stats.lines_removed.saturating_add(
                    content.lines().count().saturating_sub(compressed.lines().count()),
                );
                stats.bytes_saved += content.len() - compressed.len();
                stats.blocks_compressed += 1;
                turn_compressed = true;
                *content = compressed;
            }
        }
        if turn_compressed {
            stats.turns_compressed += 1;
        }
    }
    stats
}

/// Full deterministic pipeline for one payload: deduplicate identical
/// consecutive lines, then collapse long progress runs. A trailing newline
/// is preserved so payloads without compressible runs round-trip verbatim.
fn compress_log_text(content: &str) -> String {
    let deduped = dedup_repeated_lines(content);
    let collapsed = collapse_progress_runs(&deduped);
    if content.ends_with('\n') && !collapsed.is_empty() && !collapsed.ends_with('\n') {
        return collapsed + "\n";
    }
    collapsed
}

/// Collapse runs of at least [`MIN_DEDUP_RUN_LINES`] identical consecutive
/// lines into the first line plus an explicit repetition count.
fn dedup_repeated_lines(content: &str) -> String {
    let lines: Vec<&str> = content.lines().collect();
    let mut out: Vec<String> = Vec::with_capacity(lines.len());
    let mut index = 0;
    while index < lines.len() {
        let line = lines[index];
        let mut run = 1;
        while index + run < lines.len() && lines[index + run] == line {
            run += 1;
        }
        if run >= MIN_DEDUP_RUN_LINES {
            out.push(format!("{line} [repeated {} times]", run - 1));
        } else {
            for repeated in &lines[index..index + run] {
                out.push((*repeated).to_owned());
            }
        }
        index += run;
    }
    out.join("\n")
}

/// Collapse maximal progress runs longer than [`COMPRESS_MIN_RUN_LINES`] into
/// the run's first line plus a summary count. Protected lines (compiler
/// errors/warnings, FAILED, panic backtraces, final summaries) break runs and
/// stay verbatim.
fn collapse_progress_runs(content: &str) -> String {
    let lines: Vec<&str> = content.lines().collect();
    let mut out: Vec<String> = Vec::with_capacity(lines.len());
    let mut index = 0;
    while index < lines.len() {
        if !is_progress_line(lines[index]) || is_protected_line(lines[index]) {
            out.push(lines[index].to_owned());
            index += 1;
            continue;
        }
        let start = index;
        while index < lines.len() && is_progress_line(lines[index]) && !is_protected_line(lines[index]) {
            index += 1;
        }
        let run_len = index - start;
        if run_len > COMPRESS_MIN_RUN_LINES {
            out.push(lines[start].to_owned());
            out.push(format!(
                "[collapsed {} {} progress lines]",
                run_len - 1,
                progress_source(lines[start])
            ));
        } else {
            for line in &lines[start..index] {
                out.push((*line).to_owned());
            }
        }
    }
    out.join("\n")
}

/// True for collapsible Cargo/npm/pytest progress noise. Failure-carrying
/// pytest lines (an `F`/`E` in the dots run) stay out so failure locations
/// are never hidden.
fn is_progress_line(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return false;
    }
    if CARGO_PROGRESS_PREFIXES.iter().any(|prefix| trimmed.starts_with(prefix)) {
        return true;
    }
    let lowered = trimmed.to_ascii_lowercase();
    if lowered.starts_with("npm warn") || lowered.starts_with("npm notice") {
        return true;
    }
    if trimmed.ends_with("%]") {
        if let Some(bracket) = trimmed.rfind('[') {
            let head = trimmed[..bracket].trim_end();
            return !head.contains('F') && !head.contains('E');
        }
        return true;
    }
    // Bare pytest progress-dot lines.
    trimmed.len() >= 6 && trimmed.chars().all(|c| matches!(c, '.' | 's' | 'x'))
}

/// A pytest/cargo/npm progress family label for the collapse marker.
fn progress_source(first_line: &str) -> &'static str {
    let trimmed = first_line.trim();
    let lowered = trimmed.to_ascii_lowercase();
    if lowered.starts_with("npm") {
        "npm"
    } else if trimmed.ends_with("%]") || trimmed.chars().all(|c| matches!(c, '.' | 's' | 'x')) {
        "pytest"
    } else {
        "cargo"
    }
}

/// Lines that must survive compression byte-for-byte. Note: individual
/// repetition markers still deduplicate identical copies (an explicit
/// `[repeated N times]` count preserves the information losslessly), but no
/// protected line ever joins a progress run.
fn is_protected_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    let lowered = trimmed.to_ascii_lowercase();
    lowered.starts_with("error")
        || lowered.starts_with("warning")
        || trimmed.starts_with("FAILED")
        || trimmed.starts_with("test result:")
        || trimmed.starts_with("Finished")
        || trimmed.starts_with("running ")
        || trimmed.starts_with("failures:")
        || trimmed.starts_with("____")
        || trimmed.starts_with("thread '")
        || trimmed.contains("panicked at")
        || lowered.starts_with("stack backtrace")
        || trimmed.starts_with("at ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context_tools::expand_tool_pairs;
    use chrono::Utc;
    use std::collections::BTreeSet;
    use athena_contract::TurnRole;

    fn turn(id: &str, role: TurnRole, blocks: Vec<ContentBlock>) -> ConversationTurn {
        ConversationTurn {
            id: id.into(),
            parent_id: None,
            role,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }

    fn tool_result(id: &str, content: String) -> ContentBlock {
        ContentBlock::ToolResult {
            tool_call_id: id.into(),
            tool_name: "cargo_test".into(),
            content,
            is_error: false,
            cache_control: None,
        }
    }

    fn cargo_log(repeats: usize) -> String {
        let mut log = String::new();
        for index in 0..repeats {
            log.push_str(&format!("   Compiling crate{index} v0.1.{index}\n"));
        }
        log.push_str("error[E0432]: unresolved import `foo`\n");
        log.push_str("warning: unused variable `x`\n");
        log.push_str("error: could not compile `demo` (bin \"demo\") due to 1 previous error\n");
        log.push_str("warning: `demo` (bin \"demo\") generated 1 warning\n");
        log
    }

    #[test]
    fn identical_consecutive_lines_deduplicate_with_an_explicit_count() {
        let content = "error[E0432]: unresolved import `foo`\nerror[E0432]: unresolved import `foo`\nerror[E0432]: unresolved import `foo`\ntail\n";
        let compressed = compress_log_text(content);
        assert_eq!(
            compressed,
            "error[E0432]: unresolved import `foo` [repeated 2 times]\ntail\n"
        );
        // Runs below the dedup threshold stay verbatim.
        let short = "same\nsame\ntail";
        assert_eq!(compress_log_text(short), "same\nsame\ntail");
    }

    #[test]
    fn cargo_progress_runs_collapse_but_error_spans_stay_verbatim() {
        let log = cargo_log(30);
        let compressed = compress_log_text(&log);
        assert_eq!(compressed.lines().count(), 6, "{compressed}");
        assert!(compressed.starts_with("   Compiling crate0 v0.1.0\n[collapsed 29 cargo progress lines]\n"));
        for span in [
            "error[E0432]: unresolved import `foo`",
            "warning: unused variable `x`",
            "error: could not compile `demo` (bin \"demo\") due to 1 previous error",
            "warning: `demo` (bin \"demo\") generated 1 warning",
        ] {
            assert!(compressed.lines().any(|line| line == span), "missing: {span}");
        }
        // Exactly ten progress lines stay verbatim (collapse needs > 10).
        let log = cargo_log(10);
        assert_eq!(compress_log_text(&log).lines().count(), 14);
    }

    #[test]
    fn panic_backtraces_and_failures_survive_compression() {
        let mut log = String::new();
        for index in 0..20 {
            log.push_str(&format!("   Downloading crate{index} v0.1.0\n"));
        }
        log.push_str("thread 'main' panicked at src/main.rs:2:5:\n");
        log.push_str("explicit panic\n");
        log.push_str("stack backtrace:\n");
        log.push_str("   at src/main.rs:2:5\n");
        log.push_str("   at core::ops::function::FnOnce::call_once\n");
        log.push_str("test result: FAILED. 0 passed; 1 failed; 0 ignored\n");
        log.push_str("failures:\n    tests::boom\n");
        log.push_str("FAILED tests::boom\n");
        let compressed = compress_log_text(&log);
        for span in [
            "thread 'main' panicked at src/main.rs:2:5:",
            "explicit panic",
            "stack backtrace:",
            "   at src/main.rs:2:5",
            "test result: FAILED. 0 passed; 1 failed; 0 ignored",
            "failures:",
            "FAILED tests::boom",
        ] {
            assert!(compressed.contains(span), "missing: {span}");
        }
        assert!(compressed.contains("[collapsed 19 cargo progress lines]"));
    }

    #[test]
    fn npm_and_pytest_noise_collapse_with_their_own_labels() {
        let mut npm = String::new();
        for index in 0..15 {
            npm.push_str(&format!("npm WARN deprecated pkg{index}@1.0.0\n"));
        }
        npm.push_str("npm notice created a lockfile as package-lock.json\n");
        let compressed = compress_log_text(&npm);
        assert!(compressed.contains("[collapsed 15 npm progress lines]"), "{compressed}");

        let mut pytest = String::new();
        pytest.push_str("test_foo.py ....\n");
        pytest.push_str("test_bar.py ....\n");
        pytest.push_str("test_baz.py ....\n");
        pytest.push_str("....................\n");
        for index in 0..12 {
            pytest.push_str(&format!("test_{index}.py .... [ {}%]\n", 40 + index));
        }
        pytest.push_str("tests/test_fail.py F                  [ 58%]\n");
        pytest.push_str("=========== 1 failed, 20 passed in 0.12s ===========\n");
        let compressed = compress_log_text(&pytest);
        // The bare dots line joins the percentage run: 13 lines collapse to
        // the first line plus a count of the remaining 12.
        assert!(compressed.contains("[collapsed 12 pytest progress lines]"), "{compressed}");
        assert!(compressed.contains("tests/test_fail.py F"));
        assert!(compressed.contains("1 failed, 20 passed"));
    }

    #[test]
    fn pinned_and_recent_turns_are_never_touched_and_small_results_stay() {
        let mut pinned = turn(
            "pinned",
            TurnRole::User,
            vec![tool_result("p1", cargo_log(30))],
        );
        pinned.pinned = true;
        let mut turns = vec![
            turn("old", TurnRole::User, vec![tool_result("t1", cargo_log(30))]),
            pinned,
            turn(
                "tiny",
                TurnRole::User,
                vec![tool_result("t2", "Compiling a\nCompiling b\nCompiling c\n".to_owned())],
            ),
        ];
        for index in 0..COMPRESS_RECENT_PROTECTED_TURNS {
            turns.push(turn(
                &format!("recent-{index}"),
                TurnRole::User,
                vec![tool_result(&format!("r{index}"), cargo_log(30))],
            ));
        }
        let stats = compress_verbose_observations(&mut turns, COMPRESS_RECENT_PROTECTED_TURNS);
        assert_eq!(stats.turns_compressed, 1);
        assert_eq!(stats.blocks_compressed, 1);
        // The pinned turn keeps its full log.
        let ContentBlock::ToolResult { content, .. } = &turns[1].blocks[0] else {
            panic!("expected tool result");
        };
        assert_eq!(content.lines().count(), 34);
        // Recent turns keep theirs too.
        let ContentBlock::ToolResult { content, .. } = &turns[3].blocks[0] else {
            panic!("expected tool result");
        };
        assert!(content.contains("Compiling crate29"));
        // The compressed old turn shrank drastically.
        let ContentBlock::ToolResult { content, .. } = &turns[0].blocks[0] else {
            panic!("expected tool result");
        };
        assert!(content.contains("[collapsed 29 cargo progress lines]"));
        assert!(stats.bytes_saved > 0);
    }

    #[test]
    fn compression_shrinks_build_spam_by_more_than_seventy_percent_losslessly() {
        let mut log = cargo_log(40);
        for _ in 0..40 {
            log.push_str("test result: ok. 1 passed\n");
        }
        let compressed = compress_log_text(&log);
        let original_lines = log.lines().count();
        let compressed_lines = compressed.lines().count();
        let shrink = 1.0 - (compressed.len() as f64 / log.len() as f64);
        assert!(shrink > 0.70, "shrink {shrink:.2}");
        assert!(compressed_lines < original_lines / 4);
        // Every error/warning/summary span survives verbatim.
        for span in [
            "error[E0432]: unresolved import `foo`",
            "warning: unused variable `x`",
            "error: could not compile `demo` (bin \"demo\") due to 1 previous error",
        ] {
            assert!(compressed.contains(span), "missing: {span}");
        }
        assert!(compressed.contains("test result: ok. 1 passed [repeated 39 times]"));
    }

    #[test]
    fn compression_is_deterministic_and_tool_pairs_stay_projectable() {
        let log = cargo_log(30);
        let mut first = vec![turn("t", TurnRole::User, vec![tool_result("c1", log.clone())])];
        let mut second = first.clone();
        let a = compress_verbose_observations(&mut first, 0);
        let b = compress_verbose_observations(&mut second, 0);
        assert_eq!(a, b);
        assert_eq!(first, second);
        // The ToolUse/ToolResult pairing ids are untouched, so providers can
        // still pair the transaction.
        let seeds = BTreeSet::from(["t".to_owned()]);
        let paired = expand_tool_pairs(&first, &seeds);
        assert_eq!(paired.len(), 1);
    }
}
