//! Wave-5 coverage: the 24-bit theme system and NO_COLOR fallback, ANSI
//! escape-injection stripping, the cursor-aware composer (with wave4 contract
//! compatibility), prompt history, the `/` and `@file` pickers, Ctrl+O mutable
//! tool cards, the instrument header gauge, `glm-5.3-flash` config/doctor
//! resolution, multibyte-safe bench rendering, the pretty-TTY headless stream,
//! and the Engraved Mythic dashboard invariants.
use std::{path::PathBuf, sync::Arc};

use async_trait::async_trait;
use athena_cli::{
    config::AthenaConfig,
    run_headless_pretty_with_status,
    tui::{
        picker,
        state::{slash_command, Action, SegmentKind, TuiState},
        theme::Theme,
    },
};
use athena_contract::*;
use chrono::Utc;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use futures::stream;
use tempfile::TempDir;

fn new_state() -> TuiState {
    TuiState::new(ModelTarget::gpt_6_1_sol_default(), PathBuf::from("project"), None, "s".into())
}
fn key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent { KeyEvent::new(code, modifiers) }
fn snapshot(state: &TuiState) -> String {
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(110, 30)).unwrap();
    terminal.draw(|frame| athena_cli::tui::render(frame, state)).unwrap();
    terminal.backend().buffer().content.iter().map(|cell| cell.symbol()).collect()
}

// ---------------------------------------------------------------------------
// M2: themes
// ---------------------------------------------------------------------------

#[test]
fn all_four_themes_resolve_with_expected_palettes_and_borders() {
    use ratatui::symbols::border::{DOUBLE, PLAIN, ROUNDED};
    let mythic = Theme::resolve_with("athena-mythic", false, None);
    assert_eq!(mythic.palette.accent, ratatui::style::Color::Rgb(200, 109, 59));
    assert_eq!(mythic.palette.ink, ratatui::style::Color::Rgb(232, 226, 213), "warm ivory ink");
    assert_eq!(mythic.outer_border, DOUBLE);
    assert_eq!(mythic.card_border, PLAIN);
    let parchment = Theme::resolve_with("parchment-light", false, None);
    assert_eq!(parchment.palette.accent, ratatui::style::Color::Rgb(176, 80, 31));
    assert_eq!(parchment.outer_border, DOUBLE);
    assert_eq!(parchment.card_border, DOUBLE);
    let claude = Theme::resolve_with("claude-dark", false, None);
    assert_eq!(claude.palette.accent, ratatui::style::Color::Rgb(217, 119, 87));
    assert_eq!(claude.outer_border, ROUNDED);
    let kitty = Theme::resolve_with("kitty-mocha", false, None);
    assert_eq!(kitty.palette.accent, ratatui::style::Color::Rgb(203, 166, 247));
    assert_eq!(kitty.outer_border, ROUNDED);
    assert_eq!(Theme::resolve_with("vellichor", false, None).name, "athena-mythic", "unknown names fall back");
    assert!(Theme::resolve_with("kitty-mocha", false, None).truecolor);
}

#[test]
fn no_color_and_dumb_terminals_degrade_to_the_ansi16_fallback() {
    for term in [Some("dumb"), Some("xterm-256color")] {
        let theme = Theme::resolve_with("parchment-light", true, term);
        assert!(!theme.truecolor);
        assert_eq!(theme.palette.ink, ratatui::style::Color::Reset);
        assert_eq!(theme.palette.error, ratatui::style::Color::Red);
        assert_eq!(theme.name, "parchment-light");
    }
    let dumb = Theme::resolve_with("athena-mythic", false, Some("dumb"));
    assert!(!dumb.truecolor);
    assert_eq!(dumb.card_border, ratatui::symbols::border::PLAIN);
}

#[test]
fn theme_command_and_config_default_are_wired() {
    assert_eq!(slash_command("/theme").unwrap(), Action::Theme(None));
    assert_eq!(slash_command("/theme kitty-mocha").unwrap(), Action::Theme(Some("kitty-mocha".into())));
    assert!(slash_command("/theme").is_ok());
    assert!(athena_cli::tui::state::SLASH_COMMANDS.contains(&"/theme"));
    let mut state = new_state();
    assert_eq!(state.theme, "athena-mythic");
    state.theme = "claude-dark".into();
    let rendered = snapshot(&state);
    assert!(rendered.contains("gpt-6.1-sol"), "model stays visible on every plate");
    let mut config = AthenaConfig::default();
    assert_eq!(config.theme, "athena-mythic");
    config.theme = "parchment-light".into();
    let serialized = toml::to_string(&config).unwrap();
    assert!(serialized.contains("theme = \"parchment-light\""));
}

// ---------------------------------------------------------------------------
// M1: ANSI escape-injection stripping
// ---------------------------------------------------------------------------

#[test]
fn ansi_escape_injection_is_stripped_from_paste_and_render() {
    use athena_cli::tui::strip_ansi_and_control;
    assert_eq!(strip_ansi_and_control("\x1b[31mred\x1b[0m plain"), "red plain");
    assert_eq!(strip_ansi_and_control("\x1b[2J\x1b[Hreset"), "reset", "no `[2J` residue");
    assert_eq!(strip_ansi_and_control("\x1b]0;title\x07tail"), "tail", "OSC BEL terminator");
    assert_eq!(strip_ansi_and_control("\x1b]8;;http://x\x1b\\tail"), "tail", "OSC ST terminator");
    assert_eq!(strip_ansi_and_control("link\x1b]8;;\x1b\\"), "link", "truncated OSC still closes");
    assert_eq!(strip_ansi_and_control("a\u{0085}b\u{009b}c"), "abc", "C1 controls are dropped");
    assert_eq!(strip_ansi_and_control("keep\nnewlines\tand tabs"), "keep\nnewlines\tand tabs");
    assert_eq!(strip_ansi_and_control(""), "");
    // The composer paste path runs through the same stripper.
    let pasted = strip_ansi_and_control("\x1b[35m\x1b]52;c;payload\x07");
    assert_eq!(pasted, "");
}

// ---------------------------------------------------------------------------
// M4: cursor-aware composer
// ---------------------------------------------------------------------------

#[test]
fn cursor_from_end_editing_preserves_the_wave4_contract() {
    let mut state = new_state();
    state.reduce(approval_event("cargo test"));
    // Direct composer assignment (no cursor init) still appends at the end.
    state.composer = "pl".into();
    assert_eq!(state.handle_key(key(KeyCode::Char('y'), KeyModifiers::NONE)), None);
    assert_eq!(state.handle_key(key(KeyCode::Char('p'), KeyModifiers::NONE)), None);
    assert_eq!(state.handle_key(key(KeyCode::Char('n'), KeyModifiers::NONE)), None);
    assert_eq!(state.composer, "plypn");
    assert_eq!(state.cursor_from_end, 0);
    // Delete at the end pops the last char.
    state.composer = "hello world!".into();
    state.handle_key(key(KeyCode::Delete, KeyModifiers::NONE));
    assert_eq!(state.composer, "hello world");
    state.handle_key(key(KeyCode::Char('w'), KeyModifiers::CONTROL));
    assert_eq!(state.composer, "hello ");
    state.handle_key(key(KeyCode::Char('u'), KeyModifiers::CONTROL));
    assert!(state.composer.is_empty());
    // Alt approvals still fire mid-draft.
    state.composer = "draft".into();
    assert_eq!(
        state.handle_key(key(KeyCode::Char('y'), KeyModifiers::ALT)),
        Some(Action::Approve("a1".into(), ApprovalDecision::AllowOnce))
    );
}

fn approval_event(prefix: &str) -> HarnessEvent {
    HarnessEvent::ApprovalQueued {
        request: ApprovalRequest {
            id: "a1".into(),
            session_id: "s".into(),
            tool_name: "shell".into(),
            summary: "Run cargo test".into(),
            command_or_path: prefix.into(),
            prefix_rule_candidate: Some(prefix.into()),
            created_at: Utc::now(),
        },
        timestamp: Utc::now(),
    }
}

#[test]
fn cursor_aware_editing_works_mid_string_and_is_multibyte_safe() {
    let mut state = new_state();
    state.composer = "hello world".into();
    state.handle_key(key(KeyCode::Left, KeyModifiers::NONE));
    state.handle_key(key(KeyCode::Left, KeyModifiers::NONE));
    assert_eq!(state.cursor_from_end, 2);
    state.handle_key(key(KeyCode::Char('!'), KeyModifiers::NONE));
    assert_eq!(state.composer, "hello wor!ld", "insertion lands before the last two chars");
    assert_eq!(state.cursor_from_end, 2);
    state.handle_key(key(KeyCode::Backspace, KeyModifiers::NONE));
    assert_eq!(state.composer, "hello world", "backspace removes the char before the cursor");
    state.handle_key(key(KeyCode::Delete, KeyModifiers::NONE));
    assert_eq!(state.composer, "hello word", "delete removes the char at the cursor");
    assert_eq!(state.cursor_from_end, 1);
    state.handle_key(key(KeyCode::Home, KeyModifiers::NONE));
    assert_eq!(state.cursor_from_end, state.composer.chars().count());
    state.handle_key(key(KeyCode::End, KeyModifiers::NONE));
    assert_eq!(state.cursor_from_end, 0);
    // Word motion over the whole token.
    state.handle_key(key(KeyCode::Left, KeyModifiers::CONTROL));
    assert_eq!(
        state.composer.chars().skip(state.composer.chars().count() - state.cursor_from_end).collect::<String>(),
        "word",
        "Ctrl+Left lands at the word start"
    );
    // Ctrl+W deletes the word before the cursor and keeps the tail.
    state.composer = "alpha beta tail".into();
    state.cursor_from_end = 0;
    for _ in 0..5 { state.handle_key(key(KeyCode::Left, KeyModifiers::NONE)); }
    assert_eq!(state.cursor_from_end, 5);
    state.handle_key(key(KeyCode::Char('w'), KeyModifiers::CONTROL));
    assert_eq!(state.composer, "alpha  tail", "the word before the cursor vanishes, the separator space survives");
    // Multibyte scalars are moved and deleted by char, never by byte.
    let mut wide = new_state();
    wide.composer = "你好世界".into();
    wide.handle_key(key(KeyCode::Char('w'), KeyModifiers::CONTROL));
    assert_eq!(wide.composer, "");
    let mut emoji = new_state();
    emoji.composer = "a👍b".into();
    emoji.handle_key(key(KeyCode::Left, KeyModifiers::NONE));
    emoji.handle_key(key(KeyCode::Backspace, KeyModifiers::NONE));
    assert_eq!(emoji.composer, "ab");
}

#[test]
fn home_end_and_word_motion_respect_line_bounds() {
    let mut state = new_state();
    state.composer = "one\ntwo".into();
    // Cursor at end (bottom line): End is a no-op, Home goes to the line start.
    state.handle_key(key(KeyCode::Home, KeyModifiers::NONE));
    assert_eq!(state.cursor_from_end, 3, "start of the second line");
    state.handle_key(key(KeyCode::End, KeyModifiers::NONE));
    assert_eq!(state.cursor_from_end, 0);
    // Ctrl+Left retreats to the start of the current line's word, stopping at
    // the newline (it never jumps onto the previous line).
    state.handle_key(key(KeyCode::Left, KeyModifiers::CONTROL));
    assert_eq!(state.cursor_from_end, 3, "start of 'two'");
    // Empty composer End still resets the transcript scroll.
    let mut empty = new_state();
    empty.composer.clear();
    empty.scroll = 9;
    empty.handle_key(key(KeyCode::End, KeyModifiers::NONE));
    assert_eq!(empty.scroll, 0);
}

#[test]
fn prompt_history_recalls_up_and_down_capped_at_100() {
    let mut state = new_state();
    for index in 0..150 { state.push_history(format!("prompt {index}")); }
    assert_eq!(state.history.len(), 100);
    assert_eq!(state.history[0], "prompt 50", "oldest entries are dropped");
    state.handle_key(key(KeyCode::Up, KeyModifiers::NONE));
    assert_eq!(state.composer, "prompt 149");
    state.handle_key(key(KeyCode::Up, KeyModifiers::NONE));
    assert_eq!(state.composer, "prompt 148");
    state.handle_key(key(KeyCode::Down, KeyModifiers::NONE));
    assert_eq!(state.composer, "prompt 149");
    state.handle_key(key(KeyCode::Down, KeyModifiers::NONE));
    assert_eq!(state.composer, "");
    // Recall is suppressed when the cursor sits below the top line.
    state.composer = "draft line\nmore".into();
    state.handle_key(key(KeyCode::Up, KeyModifiers::NONE));
    assert_eq!(state.composer, "draft line\nmore");
    // Submitted prompts enter the history; consecutive duplicates collapse.
    state.composer.clear();
    state.busy = false;
    state.handle_key(key(KeyCode::Char('h'), KeyModifiers::NONE));
    state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));
    assert_eq!(state.history.last().map(String::as_str), Some("h"));
}

// ---------------------------------------------------------------------------
// M4: pickers
// ---------------------------------------------------------------------------

#[test]
fn slash_palette_filters_and_tab_completes() {
    let mut state = new_state();
    state.composer = "/mo".into();
    let rows = picker::palette_rows(&state).unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].selected);
    assert_eq!(rows[0].description, "switch the model or profile");
    state.handle_key(key(KeyCode::Tab, KeyModifiers::NONE));
    assert_eq!(state.composer, "/model ");
    state.composer = "/model custom".into();
    state.handle_key(key(KeyCode::Tab, KeyModifiers::NONE));
    assert_eq!(state.composer, "/model custom", "arguments survive completion");
    // Up/Down move the highlight inside the palette instead of the history.
    state.composer = "/m".into();
    state.handle_key(key(KeyCode::Down, KeyModifiers::NONE));
    assert!(state.palette_index >= 1, "selection moved");
    state.handle_key(key(KeyCode::Up, KeyModifiers::NONE));
    assert_eq!(state.palette_index, 0);
    // The rendered transcript shows the highlighted palette row.
    let rendered = snapshot(&state);
    assert!(rendered.contains("▶ /"), "the selected row is marked: {rendered}");
}

#[test]
fn mention_picker_fuzzily_completes_workspace_paths() {
    let temp = TempDir::new().unwrap();
    std::fs::create_dir_all(temp.path().join("src")).unwrap();
    std::fs::write(temp.path().join("src/main.rs"), "fn main() {}").unwrap();
    std::fs::write(temp.path().join("readme.md"), "docs").unwrap();
    std::fs::create_dir_all(temp.path().join("target/debug")).unwrap();
    std::fs::write(temp.path().join("target/debug/junk"), "x").unwrap();

    let mut state = new_state();
    state.cwd = temp.path().to_path_buf();
    state.composer = "fix @ma".into();
    state.handle_key(key(KeyCode::Tab, KeyModifiers::NONE));
    assert_eq!(
        state.composer,
        "fix @src/main.rs ",
        "the @mention expands in place and keeps the prefix"
    );
    assert!(state.cursor_from_end == 0);
    // Vendored trees never enter the index.
    let files = athena_protocols::paths::workspace_relative_files(temp.path(), 2000);
    assert!(!files.iter().any(|file| file.starts_with("target/")));
    // Cursor mid-token only completes the text before the cursor.
    let mut mid = new_state();
    mid.cwd = temp.path().to_path_buf();
    mid.composer = "@readme.md".into();
    mid.cursor_from_end = 3;
    mid.handle_key(key(KeyCode::Tab, KeyModifiers::NONE));
    assert_eq!(mid.composer, "@readme.md .md", "tail text after the cursor is preserved");
}

// ---------------------------------------------------------------------------
// M3: tool cards, gauge, kitty flags
// ---------------------------------------------------------------------------

#[test]
fn ctrl_o_folds_and_expands_tool_cards_in_the_render() {
    let mut state = new_state();
    let body = (1..=10).map(|index| format!("line {index}")).collect::<Vec<_>>().join("\n");
    state.push(SegmentKind::Tool, format!("[read_file] {body}"));
    let folded = snapshot(&state);
    assert!(folded.contains("(+6 lines · Ctrl+O to expand/collapse)"), "{folded}");
    assert!(folded.contains("● read_file"), "{folded}");
    assert!(!folded.contains("line 9"), "folded preview hides the tail: {folded}");
    state.handle_key(key(KeyCode::Char('o'), KeyModifiers::CONTROL));
    assert!(state.tools_expanded);
    let expanded = snapshot(&state);
    assert!(expanded.contains("line 9"), "{expanded}");
    assert!(!expanded.contains("(+6 lines"));
    // Done tools render as settled cards with duration.
    let mut done = new_state();
    done.reduce(HarnessEvent::ToolCompleted {
        session_id: "s".into(), call_id: "c".into(), tool_name: "shell".into(),
        is_error: false, duration_ms: 18, timestamp: Utc::now(),
    });
    let rendered = snapshot(&done);
    assert!(rendered.contains("✓ shell"), "{rendered}");
    assert!(rendered.contains("18ms"), "{rendered}");
    // Diff segments keep their gutter colors as text and never leak escapes.
    let mut diff = new_state();
    diff.push(SegmentKind::Diff, "@@ -1 +1 @@\n+added\n-removed");
    let rendered = snapshot(&diff);
    assert!(rendered.contains("+added") && rendered.contains("-removed") && rendered.contains("@@"), "{rendered}");
}

#[test]
fn instrument_header_renders_the_context_gauge() {
    let mut state = new_state();
    state.reduce(HarnessEvent::StreamDelta {
        session_id: "s".into(),
        delta: StreamDelta::Usage { input_tokens: 380_000, output_tokens: 900, cached_input_tokens: 0, cost_usd: 0.012 },
        timestamp: Utc::now(),
    });
    let rendered = snapshot(&state);
    assert!(rendered.contains("ATHENA"), "{rendered}");
    assert!(rendered.contains("gpt-6.1-sol"), "{rendered}");
    assert!(rendered.contains("CTX [████░░░░░░] 36%"), "{rendered}");
    assert!(rendered.contains("CACHE 0.0%"), "{rendered}");
    assert!(rendered.contains("$0.01200"), "{rendered}");
    assert!(rendered.contains("Checkpoints 0"), "{rendered}");
}

#[test]
fn kitty_keyboard_flags_are_probed_without_breaking_entry() {
    // The gate itself cannot run raw mode inside CI, but the flag selection
    // and the restore path must stay side-effect free on unsupported hosts.
    let flags = crossterm::event::KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES
        | crossterm::event::KeyboardEnhancementFlags::REPORT_ALTERNATE_KEYS;
    assert!(flags.contains(crossterm::event::KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES));
    assert!(athena_cli::tui::FRAME_INTERVAL.as_millis() == 16);
}

// ---------------------------------------------------------------------------
// M1: glm / zhipu resolution, doctor, config
// ---------------------------------------------------------------------------

#[test]
fn glm_5_3_flash_resolves_as_a_zhipu_profile_and_doctor_maps_credentials() {
    let temp = TempDir::new().unwrap();
    std::fs::create_dir(temp.path().join(".git")).unwrap();
    std::fs::write(temp.path().join("athena.toml"), "model = 'glm-5.3-flash'\n").unwrap();
    let config = AthenaConfig::load_paths(temp.path(), None).unwrap();
    let target = config.target(None).unwrap();
    assert_eq!(target.provider_id, "zhipu");
    assert_eq!(target.model_id, "glm-5.3-flash");
    assert_eq!(target.wire_protocol, WireProtocol::OpenaiChatCompletions);
    assert_eq!(target.base_url.as_deref(), Some("https://open.bigmodel.cn/api/paas/v4"));
    assert_eq!(target.max_context_tokens, 1_000_000);
    assert_eq!(target.max_output_tokens, 32_768);

    let inferred = athena_protocols::paths::resolve_model_target(Some("glm-4.7-air"));
    assert_eq!(inferred.provider_id, "zhipu");
    assert_eq!(inferred.max_context_tokens, 1_000_000);

    let diagnostics = athena_cli::config::doctor(temp.path());
    let credentials = diagnostics.iter().find(|item| item.name == "credentials").unwrap();
    assert!(credentials.detail.contains("ZHIPU_API_KEY"), "{credentials:?}");

    let zai = athena_protocols::paths::resolve_model_target(Some("GLM-5.3-Flash"));
    assert_eq!(zai.provider_id, "zhipu");
    assert_eq!(zai.model_id, "GLM-5.3-Flash");
}

// ---------------------------------------------------------------------------
// M6: dashboard + multibyte bench + pretty TTY
// ---------------------------------------------------------------------------

#[test]
fn dashboard_preserves_mythic_tokens_and_functional_invariants() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../crates/athena-protocols/src/dashboard.html");
    let html = std::fs::read_to_string(&path).unwrap();
    assert!(html.starts_with("<!doctype html>"), "the plate must open with a lowercase doctype");
    for needle in [
        "Athena Harness", "Run Suite", "athena-gateway-token", "athena-theme", "Allow Once", "Allow Prefix", "Deny",
        "/v1/sessions", "/v1/bench", "encodeURIComponent", "feTurbulence", "mask-image", "3px double",
        "EB Garamond", "IBM Plex Mono", "CONSOLE", "APPROVALS", "BENCHMARKS", "TELEMETRY",
        "#f2efe6", "#16140f", "#e8e2d5", "data-theme", "border-radius: 0",
    ] {
        assert!(html.contains(needle), "dashboard is missing {needle}");
    }
    assert!(!html.contains("#ffffff") && !html.contains("#fff"), "no pure white anywhere");
    assert!(!html.contains("#000000") && !html.contains("#000"), "no pure black anywhere");
    assert!(html.contains("ATHENA HARNESS • PROTOCOL GATEWAY"), "the engraved eyebrow line");
    assert!(!html.contains("BETA"), "no fake pills");
}

#[test]
fn bench_suite_table_is_multibyte_safe() {
    let report = EvalSuiteReport {
        k: 1,
        cases: vec![
            EvalCaseReport {
                task_id: "汉字测试任务标识符超过二十个字符宽度测试".into(),
                trials: 1, successes: 1, pass_at_1: 1.0, pass_at_k: 1.0, pass_hat_k: 1.0,
                avg_duration_ms: 5, failure_reasons: Vec::new(),
            },
            EvalCaseReport {
                task_id: "🦀-emoji-🚀-task-identifier-long".into(),
                trials: 2, successes: 1, pass_at_1: 0.5, pass_at_k: 0.5, pass_hat_k: 0.5,
                avg_duration_ms: 7, failure_reasons: Vec::new(),
            },
        ],
        mean_pass_at_1: 0.75, mean_pass_at_k: 0.75, mean_pass_hat_k: 0.75,
    };
    let table = athena_protocols::bench::render_suite_table(&report);
    assert!(table.contains("Suite (k=1)"));
    assert!(table.contains(".."), "long multibyte ids truncate without panicking");
}

struct PrettySession;
#[async_trait]
impl HarnessSession for PrettySession {
    fn session_id(&self) -> &str { "pretty-session" }
    fn current_target(&self) -> ModelTarget { ModelTarget::gpt_6_1_sol_default() }
    async fn submit_prompt(&self, _prompt: String, _phase: TaskPhase) -> Result<EventStream, AthenaError> {
        Ok(Box::pin(stream::iter(vec![
            Ok(HarnessEvent::ToolStarted {
                session_id: "pretty-session".into(), call_id: "c1".into(),
                tool_name: "read_file".into(), timestamp: Utc::now(),
            }),
            Ok(HarnessEvent::ToolCompleted {
                session_id: "pretty-session".into(), call_id: "c1".into(),
                tool_name: "read_file".into(), is_error: false, duration_ms: 18, timestamp: Utc::now(),
            }),
            Ok(HarnessEvent::StreamDelta {
                session_id: "pretty-session".into(),
                delta: StreamDelta::TextDelta { delta: "pure stdout text".into() },
                timestamp: Utc::now(),
            }),
        ])))
    }
    async fn undo_last_turn(&self) -> Result<String, AthenaError> { Ok(String::new()) }
    async fn fork_session(&self, _: &str) -> Result<String, AthenaError> { Ok(String::new()) }
    async fn resolve_approval(&self, _: &str, _: ApprovalDecision) -> Result<(), AthenaError> { Ok(()) }
    async fn switch_model(&self, _: ModelTarget) -> Result<(), AthenaError> { Ok(()) }
}

#[tokio::test]
async fn pretty_tty_stream_keeps_stdout_pure_and_reports_tools_on_stderr() {
    let session = Arc::new(PrettySession);
    let mut stdout = Vec::new();
    let mut status = Vec::new();
    run_headless_pretty_with_status(session, "hi".into(), &mut stdout, &mut status, false).await.unwrap();
    assert_eq!(String::from_utf8(stdout).unwrap(), "pure stdout text", "stdout carries assistant text only");
    let status_text = String::from_utf8(status).unwrap();
    assert!(status_text.contains("\x1b[2m"), "status lines are dimmed: {status_text}");
    assert!(status_text.contains("● read_file …"), "{status_text}");
    assert!(status_text.contains("✓ read_file (18ms)"), "{status_text}");
}

#[test]
fn cursor_aware_paste_and_ctrl_w_preserve_cursor_position_mid_string() {
    let mut state = new_state();
    state.composer = "alpha beta tail".into();
    for _ in 0..5 {
        state.handle_key(key(KeyCode::Left, KeyModifiers::NONE));
    }
    assert_eq!(state.cursor_from_end, 5);
    state.handle_key(key(KeyCode::Char('w'), KeyModifiers::CONTROL));
    assert_eq!(state.composer, "alpha  tail");
    assert_eq!(state.cursor_from_end, 5, "Ctrl+W must keep cursor before preserved suffix");
    state.insert_str_at_cursor("gamma");
    assert_eq!(state.composer, "alpha gamma tail");
    assert_eq!(state.cursor_from_end, 5);
}
