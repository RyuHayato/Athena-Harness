//! Deterministic stale tool-output pruning for high-pressure assemblies.
//!
//! When token pressure reaches `PRUNE_PRESSURE_THRESHOLD`, heavy `read_file`
//! and `grep_search` results in older unpinned turns (outside the most
//! recent `PRUNE_RECENT_TURN_WINDOW` turns) that were later superseded by a
//! fresher read or mutating edit on the same path are projected as compact
//! markers. The raw stored turns are never mutated: pruning happens on the
//! assembled projection only, so the store always retains original payloads.

use std::collections::{BTreeMap, BTreeSet};

use athena_contract::{ContentBlock, ConversationTurn};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Minimum token pressure during assembly that activates pruning.
pub const PRUNE_PRESSURE_THRESHOLD: f32 = 0.65;

/// Tool results larger than this many characters are prune candidates.
pub const PRUNE_MIN_PAYLOAD_CHARS: usize = 2_000;

/// The most recent N turns of a transcript are never pruned.
pub const PRUNE_RECENT_TURN_WINDOW: usize = 8;

/// Tools whose heavy outputs this pruner considers stale once superseded.
/// Fresh `read_file` results and mutating edits supersede them; a newer
/// `grep_search` alone never does.
const PRUNABLE_TOOLS: [&str; 2] = ["read_file", "grep_search"];

/// Substrings that identify a mutating tool in a `ToolUse` name.
const MUTATING_TOOL_MARKERS: [&str; 5] = ["edit", "write", "patch", "replace", "move"];

/// A partial observation only supersedes an earlier range it fully covers,
/// in the same coordinate system. Unknown or mixed ranges never qualify.
#[derive(Clone, Copy, Debug)]
enum ReadScope {
    Full,
    Lines(u64, u64),
    Offsets(u64, u64),
    Unknown,
}

impl ReadScope {
    fn from_args(args: &Value) -> Self {
        let has = |key: &str| args.get(key).is_some();
        let bound = |key: &str, default: u64| args.get(key).map_or(Some(default), Value::as_u64);
        match (
            has("start_line") || has("end_line"),
            has("offset") || has("limit"),
        ) {
            (false, false) => Self::Full,
            (true, false) => match (bound("start_line", 1), bound("end_line", u64::MAX)) {
                (Some(start), Some(end)) if start >= 1 && end >= start => Self::Lines(start, end),
                _ => Self::Unknown,
            },
            (false, true) => match (bound("offset", 0), bound("limit", u64::MAX)) {
                (Some(start), Some(count)) => Self::Offsets(start, start.saturating_add(count)),
                _ => Self::Unknown,
            },
            _ => Self::Unknown,
        }
    }

    fn covers(self, earlier: Self) -> bool {
        match (self, earlier) {
            (Self::Full, _) => true,
            (Self::Lines(a, b), Self::Lines(c, d)) | (Self::Offsets(a, b), Self::Offsets(c, d)) => {
                a <= c && b >= d
            }
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PruneStats {
    /// Number of `ToolResult` payloads replaced with markers.
    pub pruned_results: usize,
    /// Net content characters removed from the assembled projection.
    pub bytes_saved: usize,
}

#[derive(Clone, Debug)]
struct ToolCall {
    /// Every path the call touches (an `apply_patch` may touch many).
    paths: Vec<String>,
    scope: ReadScope,
}

/// Compare paths by meaning, not by spelling: strip a leading `./` and
/// normalize Windows separators.
fn normalize_path(path: &str) -> String {
    path.trim()
        .replace('\\', "/")
        .trim_start_matches("./")
        .to_owned()
}

fn tool_paths(name: &str, args: &Value) -> Vec<String> {
    let direct = args
        .get("path")
        .and_then(Value::as_str)
        .or_else(|| args.get("file_path").and_then(Value::as_str))
        .filter(|path| !path.is_empty());
    if let Some(path) = direct {
        return vec![normalize_path(path)];
    }
    // `apply_patch` carries its targets inside args["patch"] headers.
    let lowered = name.to_ascii_lowercase();
    if lowered.contains("patch") {
        if let Some(patch) = args.get("patch").and_then(Value::as_str) {
            return patch_paths(patch);
        }
    }
    Vec::new()
}

/// Extract actual file directives, not indented context lines from a hunk.
fn patch_paths(patch: &str) -> Vec<String> {
    const MARKERS: [&str; 4] = [
        "*** Update File: ",
        "*** Add File: ",
        "*** Delete File: ",
        "*** Move to: ",
    ];
    let mut paths = Vec::new();
    for line in patch.lines().take_while(|line| *line != "*** End Patch") {
        for marker in MARKERS {
            if let Some(path) = line.strip_prefix(marker) {
                let path = path.trim();
                if !path.is_empty() {
                    paths.push(normalize_path(path));
                }
            }
        }
    }
    paths
}

/// Read-only preview tools are never mutations even though their names may
/// contain mutation markers (`preview_patch`, `preview_diff`).
fn is_mutating_tool(name: &str) -> bool {
    let lowered = name.to_ascii_lowercase();
    if lowered.contains("preview") {
        return false;
    }
    MUTATING_TOOL_MARKERS
        .iter()
        .any(|marker| lowered.contains(marker))
}

/// Replace superseded heavy tool outputs in the assembled projection with
/// compact markers, returning statistics. Purely deterministic: the same
/// transcript always prunes the same results.
pub fn prune_stale_tool_outputs(turns: &mut [ConversationTurn]) -> PruneStats {
    let mut stats = PruneStats::default();
    let eligible_end = turns.len().saturating_sub(PRUNE_RECENT_TURN_WINDOW);
    if eligible_end == 0 {
        return stats;
    }
    // One pass to index every ToolUse by call id for path resolution, and
    // every paired ToolResult for failure detection.
    let mut calls = BTreeMap::new();
    let mut failed = BTreeSet::new();
    // Keep chronological order per path so the marker identifies the first
    // usable successor, without repeatedly parsing multi-file patches.
    let mut successors: BTreeMap<String, Vec<(usize, String, ReadScope)>> = BTreeMap::new();
    for (index, turn) in turns.iter().enumerate() {
        for block in &turn.blocks {
            match block {
                ContentBlock::ToolUse { id, name, args } => {
                    let paths = tool_paths(name, args);
                    let scope = if name == "read_file" {
                        ReadScope::from_args(args)
                    } else {
                        ReadScope::Full
                    };
                    if name == "read_file" || is_mutating_tool(name) {
                        for path in &paths {
                            successors.entry(path.clone()).or_default().push((
                                index,
                                id.clone(),
                                scope,
                            ));
                        }
                    }
                    calls.insert(id.clone(), ToolCall { paths, scope });
                }
                ContentBlock::ToolResult {
                    tool_call_id,
                    is_error: true,
                    ..
                } => {
                    failed.insert(tool_call_id.clone());
                }
                _ => {}
            }
        }
    }
    for index in 0..eligible_end {
        if turns[index].pinned {
            continue;
        }
        for block_index in 0..turns[index].blocks.len() {
            let ContentBlock::ToolResult {
                tool_call_id,
                tool_name,
                content,
                is_error,
                ..
            } = &turns[index].blocks[block_index]
            else {
                continue;
            };
            if *is_error
                || content.len() <= PRUNE_MIN_PAYLOAD_CHARS
                || !PRUNABLE_TOOLS.contains(&tool_name.as_str())
            {
                continue;
            }
            let Some(call) = calls.get(tool_call_id) else {
                continue;
            };
            let superseding = call
                .paths
                .iter()
                .filter_map(|path| {
                    let candidates = successors.get(path)?;
                    let later = candidates.partition_point(|(turn, _, _)| *turn <= index);
                    candidates[later..]
                        .iter()
                        .find(|(_, id, scope)| !failed.contains(id) && scope.covers(call.scope))
                        .map(|(turn, _, _)| *turn)
                })
                .min();
            let Some(superseding) = superseding else {
                continue;
            };
            let marker = format!(
                "[pruned stale tool output: {} bytes superseded by newer turn {}; original retained in store]",
                content.len(),
                turns[superseding].id
            );
            stats.bytes_saved += content.len().saturating_sub(marker.len());
            stats.pruned_results += 1;
            if let ContentBlock::ToolResult { content, .. } =
                &mut turns[index].blocks[block_index]
            {
                *content = marker;
            }
        }
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{TurnRole};
    use chrono::Utc;
    use serde_json::json;

    fn turn(id: &str, blocks: Vec<ContentBlock>) -> ConversationTurn {
        ConversationTurn {
            id: id.into(),
            parent_id: None,
            role: TurnRole::User,
            blocks,
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }

    fn heavy_payload() -> String {
        "x".repeat(PRUNE_MIN_PAYLOAD_CHARS + 500)
    }

    fn read_use(id: &str, path: &str) -> ContentBlock {
        ContentBlock::ToolUse {
            id: id.into(),
            name: "read_file".into(),
            args: json!({"path": path}),
        }
    }

    fn read_result(id: &str, payload: String) -> ContentBlock {
        ContentBlock::ToolResult {
            tool_call_id: id.into(),
            tool_name: "read_file".into(),
            content: payload,
            is_error: false,
            cache_control: None,
        }
    }

    #[test]
    fn superseded_heavy_reads_are_projected_as_markers() {
        let payload = heavy_payload();
        let mut turns = vec![
            turn("early", vec![ContentBlock::Text {
                text: "kickoff".into(),
                cache_control: None,
            }]),
            turn("call-1", vec![read_use("c1", "src/main.rs")]),
            turn("result-1", vec![read_result("c1", payload.clone())]),
            turn("call-2", vec![read_use("c2", "src/main.rs")]),
        ];
        // Pad to push the first four turns outside the recent window.
        for index in 0..PRUNE_RECENT_TURN_WINDOW {
            turns.push(turn(&format!("recent-{index}"), vec![ContentBlock::Text {
                text: "filler".into(),
                cache_control: None,
            }]));
        }
        let stats = prune_stale_tool_outputs(&mut turns);
        assert_eq!(stats.pruned_results, 1);
        let ContentBlock::ToolResult { content, .. } = &turns[2].blocks[0] else {
            panic!("expected tool result");
        };
        assert_eq!(
            content,
            &format!(
                "[pruned stale tool output: {} bytes superseded by newer turn call-2; original retained in store]",
                payload.len()
            )
        );
        // Tool transactions stay paired for provider-native grammars.
        let ContentBlock::ToolUse { id, .. } = &turns[1].blocks[0] else {
            panic!("expected tool use");
        };
        let ContentBlock::ToolResult { tool_call_id, .. } = &turns[2].blocks[0] else {
            panic!("expected tool result");
        };
        assert_eq!(id, tool_call_id);
        // Net savings equal the payload delta.
        let marker_len = content.len();
        assert_eq!(stats.bytes_saved, payload.len() - marker_len);
    }

    #[test]
    fn pins_recent_window_and_missing_superseders_are_protected() {
        let payload = heavy_payload();
        // Case 1: pinned candidate is never pruned.
        let mut pinned = turn("pinned", vec![read_result("p1", payload.clone())]);
        pinned.pinned = true;
        let mut turns = vec![
            turn("use-p", vec![read_use("p1", "src/a.rs")]),
            pinned,
            turn("use-q", vec![read_use("p2", "src/a.rs")]),
        ];
        for index in 0..PRUNE_RECENT_TURN_WINDOW {
            turns.push(turn(&format!("tail-{index}"), vec![ContentBlock::Text {
                text: "filler".into(),
                cache_control: None,
            }]));
        }
        assert_eq!(prune_stale_tool_outputs(&mut turns).pruned_results, 0);
        let ContentBlock::ToolResult { content, .. } = &turns[1].blocks[0] else {
            panic!("expected tool result");
        };
        assert_eq!(content, &payload);

        // Case 2: heavy result inside the recent window is never pruned even
        // though a newer read of the same path exists.
        let mut turns = vec![turn("use-r", vec![read_use("r1", "src/b.rs")])];
        for index in 0..PRUNE_RECENT_TURN_WINDOW - 1 {
            turns.push(turn(&format!("mid-{index}"), vec![ContentBlock::Text {
                text: "filler".into(),
                cache_control: None,
            }]));
        }
        turns.push(turn("use-heavy", vec![read_result("r1", payload.clone())]));
        turns.push(turn("use-r2", vec![read_use("r2", "src/b.rs")]));
        assert_eq!(prune_stale_tool_outputs(&mut turns).pruned_results, 0);
    }

    #[test]
    fn mutating_edits_supersede_but_other_paths_and_greps_do_not() {
        let payload = heavy_payload();
        let grep_result = |id: &str, payload: String| ContentBlock::ToolResult {
            tool_call_id: id.into(),
            tool_name: "grep_search".into(),
            content: payload,
            is_error: false,
            cache_control: None,
        };
        // Case 1: a later grep_search alone does not supersede.
        let mut turns = vec![
            turn("u1", vec![read_use("g1", "src/keep.rs")]),
            turn("r1", vec![grep_result("g1", payload.clone())]),
            turn("u2", vec![ContentBlock::ToolUse {
                id: "g2".into(),
                name: "grep_search".into(),
                args: json!({"path": "src/keep.rs"}),
            }]),
        ];
        for index in 0..PRUNE_RECENT_TURN_WINDOW {
            turns.push(turn(&format!("t-{index}"), vec![ContentBlock::Text {
                text: "filler".into(),
                cache_control: None,
            }]));
        }
        assert_eq!(prune_stale_tool_outputs(&mut turns).pruned_results, 0);

        // Case 2: a later edit on the same path supersedes.
        let mut turns = vec![
            turn("e1", vec![read_use("e1", "src/edited.rs")]),
            turn("er", vec![grep_result("e1", payload.clone())]),
            turn("e2", vec![ContentBlock::ToolUse {
                id: "edit-call".into(),
                name: "edit_file".into(),
                args: json!({"path": "src/edited.rs"}),
            }]),
        ];
        for index in 0..PRUNE_RECENT_TURN_WINDOW {
            turns.push(turn(&format!("te-{index}"), vec![ContentBlock::Text {
                text: "filler".into(),
                cache_control: None,
            }]));
        }
        let stats = prune_stale_tool_outputs(&mut turns);
        assert_eq!(stats.pruned_results, 1);
        let ContentBlock::ToolResult { content, .. } = &turns[1].blocks[0] else {
            panic!("expected tool result");
        };
        assert!(content.contains("superseded by newer turn e2"));

        // Case 3: an edit on a different path never supersedes.
        let mut turns = vec![
            turn("f1", vec![read_use("f1", "src/one.rs")]),
            turn("fr", vec![grep_result("f1", payload)]),
            turn("f2", vec![ContentBlock::ToolUse {
                id: "edit-other".into(),
                name: "edit_file".into(),
                args: json!({"path": "src/two.rs"}),
            }]),
        ];
        for index in 0..PRUNE_RECENT_TURN_WINDOW {
            turns.push(turn(&format!("tf-{index}"), vec![ContentBlock::Text {
                text: "filler".into(),
                cache_control: None,
            }]));
        }
        assert_eq!(prune_stale_tool_outputs(&mut turns).pruned_results, 0);
    }

    #[test]
    fn small_and_error_results_are_never_pruned() {
        let mut turns = vec![
            turn("s1", vec![read_use("s1", "src/small.rs")]),
            turn("sr", vec![read_result("s1", "tiny output".into())]),
            turn("x1", vec![read_use("x1", "src/err.rs")]),
            turn("xr", vec![ContentBlock::ToolResult {
                tool_call_id: "x1".into(),
                tool_name: "read_file".into(),
                content: heavy_payload(),
                is_error: true,
                cache_control: None,
            }]),
        ];
        for index in 0..PRUNE_RECENT_TURN_WINDOW {
            turns.push(turn(&format!("w-{index}"), vec![ContentBlock::Text {
                text: "filler".into(),
                cache_control: None,
            }]));
        }
        turns.push(turn("s2", vec![read_use("s2", "src/small.rs")]));
        turns.push(turn("x2", vec![read_use("x2", "src/err.rs")]));
        assert_eq!(prune_stale_tool_outputs(&mut turns), PruneStats::default());
    }
}
