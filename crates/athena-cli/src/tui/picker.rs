//! Interactive `/` slash-command palette and the `@file` fuzzy mention picker.
//!
//! While the composer's first token starts with `/` (single line), the palette
//! lists matching commands with one-line descriptions; while the token before
//! the cursor starts with `@`, it lists workspace-relative paths fuzzily
//! matched from a lazily cached file index. `Tab` completes the selected row
//! and `Up`/`Down` move the highlight.

use super::state::{SLASH_COMMANDS, TuiState};

/// Visible palette rows; selection indices clamp to this window.
pub const PALETTE_MAX_ROWS: usize = 8;
/// Rows offered for `@file` mentions.
pub const MAX_MENTION_ROWS: usize = 6;

/// One palette row: the command or path label plus a one-line description.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaletteRow {
    pub label: String,
    pub description: String,
    pub selected: bool,
}

/// One-line descriptions for every slash command.
pub const COMMAND_DESCRIPTIONS: &[(&str, &str)] = &[
    ("/model", "switch the model or profile"),
    ("/models", "list configured model profiles"),
    ("/gear", "set reasoning effort and service tier"),
    ("/undo", "restore the last checkpoint"),
    ("/fork", "fork the session at a turn"),
    ("/worktree", "start a session in an isolated worktree"),
    ("/approvals", "list pending tool approvals"),
    ("/question", "show the durable clarification"),
    ("/answer", "answer a question without granting permission"),
    ("/continue-question", "resume a saved answer"),
    ("/cancel-question", "cancel dependent work"),
    ("/skills", "list discovered skills"),
    ("/search", "search past sessions"),
    ("/swarm", "open the swarm inspector"),
    ("/inspect", "toggle the inspector"),
    ("/checkpoint", "show the latest checkpoint"),
    ("/verify", "request a verification gate"),
    ("/tools", "show the active tool call"),
    ("/cache", "cache hit rate and savings"),
    ("/export", "export the session trajectory"),
    ("/memory", "recall workspace memories"),
    ("/bench", "benchmark suite help"),
    ("/cron", "list scheduled cron jobs"),
    ("/gateway", "gateway control plane help"),
    ("/compact", "compaction hint"),
    ("/compact-tools", "fold or expand tool cards"),
    ("/terminal", "terminal size, colors, and protocol"),
    ("/clear", "clear the transcript"),
    ("/cost", "session usage and cost"),
    ("/resume", "resume a saved session"),
    ("/theme", "switch the terminal theme"),
    ("/help", "show this help"),
    ("/quit", "leave the session"),
    ("/exit", "leave the session"),
];

pub fn command_description(command: &str) -> &'static str {
    COMMAND_DESCRIPTIONS
        .iter()
        .find(|(name, _)| *name == command)
        .map(|(_, description)| *description)
        .unwrap_or("")
}

/// `true` while the interactive slash palette should be visible.
pub fn slash_active(composer: &str) -> bool {
    composer.starts_with('/') && !composer.contains('\n')
}

/// Slash commands matching the composer's first token.
pub fn command_matches(composer: &str) -> Vec<&'static str> {
    let prefix = composer.split_whitespace().next().unwrap_or("/");
    SLASH_COMMANDS
        .iter()
        .copied()
        .filter(|command| command.starts_with(prefix))
        .collect()
}

/// The `@`-mention token before the cursor, without the leading `@`, when the
/// current word starts with one. The token never crosses a newline or space.
pub fn mention_token(composer: &str, cursor_from_end: usize) -> Option<String> {
    let chars: Vec<char> = composer.chars().collect();
    let count = chars.len();
    let cursor = count.saturating_sub(cursor_from_end.min(count));
    let before: String = chars[..cursor].iter().collect();
    let line_start = before.rfind('\n').map_or(0, |i| i + 1);
    let line = &before[line_start..];
    let token_start = line.rfind(char::is_whitespace).map_or(0, |i| i + 1);
    let token = &line[token_start..];
    let path = token.strip_prefix('@')?;
    if path.contains(char::is_whitespace) {
        return None;
    }
    Some(path.to_owned())
}

/// Ordered-subsequence fuzzy match. Lower scores are better (fewer gaps);
/// `None` when `needle` is not a subsequence of `haystack`.
pub fn fuzzy_score(needle: &str, haystack: &str) -> Option<usize> {
    let needle: Vec<char> = needle.to_lowercase().chars().collect();
    let haystack: Vec<char> = haystack.to_lowercase().chars().collect();
    if needle.is_empty() {
        return Some(0);
    }
    let mut gaps = 0usize;
    let mut cursor = 0usize;
    for &n in &needle {
        let position = haystack[cursor..].iter().position(|&h| h == n)?;
        gaps += position;
        cursor += position + 1;
    }
    Some(gaps + haystack.len() - cursor)
}

/// Fuzzily match `token` against workspace file paths, best matches first.
pub fn fuzzy_files(token: &str, files: &[String], limit: usize) -> Vec<String> {
    let mut scored: Vec<(usize, &String)> = files
        .iter()
        .filter_map(|file| fuzzy_score(token, file).map(|score| (score, file)))
        .collect();
    scored.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));
    scored.into_iter().take(limit).map(|(_, file)| file.clone()).collect()
}

/// The palette rows for `state`, or `None` when no palette is active.
pub fn palette_rows(state: &TuiState) -> Option<Vec<PaletteRow>> {
    if slash_active(&state.composer) {
        let mut matches = command_matches(&state.composer);
        if matches.is_empty() {
            return None;
        }
        matches.truncate(PALETTE_MAX_ROWS);
        let selected = state.palette_index.min(matches.len() - 1);
        return Some(
            matches
                .iter()
                .enumerate()
                .map(|(index, command)| PaletteRow {
                    label: (*command).to_owned(),
                    description: command_description(command).to_owned(),
                    selected: index == selected,
                })
                .collect(),
        );
    }
    let token = mention_token(&state.composer, state.cursor_from_end)?;
    let files = state.workspace_files.as_ref()?;
    let matches = fuzzy_files(&token, files, MAX_MENTION_ROWS);
    if matches.is_empty() {
        return None;
    }
    let selected = state.palette_index.min(matches.len() - 1);
    Some(
        matches
            .into_iter()
            .enumerate()
            .map(|(index, path)| PaletteRow {
                label: format!("@{path}"),
                description: "insert path".to_owned(),
                selected: index == selected,
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slash_palette_filters_by_prefix_with_descriptions() {
        assert!(slash_active("/mo"));
        assert!(!slash_active("/mo\nsecond line"));
        assert!(!slash_active("hello /world"));
        let matches = command_matches("/mo");
        assert_eq!(matches, vec!["/model", "/models"]);
        assert_eq!(command_description("/model"), "switch the model or profile");
        assert_eq!(command_description("/nope"), "");
    }

    #[test]
    fn mention_token_requires_an_at_prefix_before_the_cursor() {
        assert_eq!(mention_token("@src/ses", 0).as_deref(), Some("src/ses"));
        assert_eq!(mention_token("look at @re", 0).as_deref(), Some("re"));
        assert_eq!(mention_token("plain text", 0), None);
        assert_eq!(mention_token("email hi@there", 0), None, "only tokens starting with @ trigger");
        assert_eq!(mention_token("@first\n@second", 0).as_deref(), Some("second"));
        assert_eq!(mention_token("@ab", 1).as_deref(), Some("a"), "cursor mid-token limits the scan");
        assert_eq!(mention_token("@ab", 3), None, "no @ before the cursor at position 0");
    }

    #[test]
    fn fuzzy_score_ranks_dense_matches_first() {
        assert_eq!(fuzzy_score("", "anything"), Some(0));
        assert!(fuzzy_score("srlb", "src/lib.rs").is_some());
        assert!(fuzzy_score("zzz", "src/lib.rs").is_none());
        assert!(fuzzy_score("main", "src/main.rs").unwrap() < fuzzy_score("main", "materialize_domain.go").unwrap());
    }

    #[test]
    fn fuzzy_files_returns_best_matches_sorted() {
        let files = vec![
            "target/junk.rs".to_owned(),
            "src/main.rs".to_owned(),
            "docs/main.md".to_owned(),
            "src/lib.rs".to_owned(),
        ];
        let matches = fuzzy_files("main", &files, 6);
        assert_eq!(matches, vec!["src/main.rs", "docs/main.md"]);
        let limited = fuzzy_files("", &files, 2);
        assert_eq!(limited.len(), 2);
    }

    #[test]
    fn palette_rows_cover_slash_and_mention_modes() {
        let mut state = TuiState::new(
            athena_contract::ModelTarget::gpt_6_1_sol_default(),
            std::path::PathBuf::from("project"),
            None,
            "s".into(),
        );
        state.composer = "/ge".into();
        let rows = palette_rows(&state).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].selected);
        assert_eq!(rows[0].label, "/gear");

        state.composer = "@li".into();
        assert!(palette_rows(&state).is_none(), "no palette before the file cache exists");
        state.workspace_files = Some(vec!["src/lib.rs".to_owned(), "src/main.rs".to_owned()]);
        let rows = palette_rows(&state).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].label, "@src/lib.rs");

        state.composer = "/".into();
        let rows = palette_rows(&state).unwrap();
        assert_eq!(rows.len(), PALETTE_MAX_ROWS, "bare / shows the first window of commands");
    }
}
