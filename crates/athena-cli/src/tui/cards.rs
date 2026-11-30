//! Claude-Code-style mutable tool cards, the unified diff gutter, and the
//! context-pressure gauge used by the Athena instrument header.
//!
//! Tool transcripts are lifted out of the raw text stream into bordered cards
//! (`┌─ ● read_file · call ─────┐` with the active theme's card border set;
//! running/done/failed entries get their own state glyphs and colors). Long
//! tool outputs fold to a short preview until `Ctrl+O` or `/compact-tools`
//! expands them. Diff segments render with a left gutter: `│ +` in the success
//! tint, `│ -` in the error tint, and `@@ … @@` hunk headers in the accent.

use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};

use crate::tui::state::Segment;
use crate::tui::strip_ansi_and_control;
use crate::tui::theme::Theme;

/// Tool outputs longer than this many lines fold while `tools_expanded` is false.
pub const FOLD_THRESHOLD: usize = 6;
/// Body lines kept visible in a folded card before the `(+N lines …)` hint.
pub const FOLD_PREVIEW_LINES: usize = 4;

/// Render one `SegmentKind::Tool` segment as a mutable tool card. Returns
/// `None` for tool text that does not match a recognized card shape, letting
/// the caller fall back to plain rendering.
pub fn tool_card_lines(segment: &Segment, theme: &Theme, width: usize, expanded: bool) -> Option<Vec<Line<'static>>> {
    let text = strip_ansi_and_control(&segment.text);
    let text = text.trim_end_matches('\n');
    let palette = theme.palette;
    let border = theme.card_border;
    let (glyph, meta, name, body, state_color): (&'static str, String, String, Vec<String>, Color) =
        if let Some(rest) = text.strip_prefix("[running ") {
            ("◐", "running…".into(), rest.strip_suffix(']')?.trim().to_owned(), Vec::new(), palette.warning)
        } else if let Some(rest) = text.strip_prefix("[done ").and_then(|r| r.strip_suffix(']')) {
            let mut fields = rest.split_whitespace();
            let name = fields.next()?.to_owned();
            ("✓", fields.next().unwrap_or("done").to_owned(), name, Vec::new(), palette.success)
        } else if let Some(rest) = text.strip_prefix("[failed ").and_then(|r| r.strip_suffix(']')) {
            let mut fields = rest.split_whitespace();
            let name = fields.next()?.to_owned();
            ("✗", fields.next().unwrap_or("failed").to_owned(), name, Vec::new(), palette.error)
        } else if let Some((name, payload)) = text.strip_prefix('[').and_then(|rest| rest.split_once("] ")) {
            let body: Vec<String> = payload.lines().map(str::to_owned).collect();
            let meta = if body.len() > 1 { format!("{} lines", body.len()) } else { "call".to_owned() };
            ("●", meta, name.trim().to_owned(), body, palette.accent)
        } else {
            return None;
        };
    if name.is_empty() { return None; }
    let mut out = Vec::new();
    let inner = width.saturating_sub(2);
    let label = format!("{glyph} {name} · {meta}");
    let mut header = String::new();
    header.push_str(border.top_left);
    header.push_str("─ ");
    header.push_str(&label);
    header.push(' ');
    for _ in 0..inner.saturating_sub(label.chars().count() + 2) { header.push_str(border.horizontal_top); }
    header.push_str(border.top_right);
    out.push(Line::from(Span::styled(header, Style::default().fg(state_color))));
    let shown = if body.len() > FOLD_THRESHOLD && !expanded { FOLD_PREVIEW_LINES } else { body.len() };
    for line in body.iter().take(shown) {
        out.push(Line::from(Span::styled(format!("{} {line}", border.vertical_left), Style::default().fg(palette.tool))));
    }
    if shown < body.len() {
        out.push(Line::from(Span::styled(
            format!("{} … (+{} lines · Ctrl+O to expand/collapse)", border.vertical_left, body.len() - shown),
            Style::default().fg(palette.muted),
        )));
    }
    let mut footer = String::new();
    footer.push_str(border.bottom_left);
    for _ in 0..inner { footer.push_str(border.horizontal_top); }
    footer.push_str(border.bottom_right);
    out.push(Line::from(Span::styled(footer, Style::default().fg(palette.muted))));
    Some(out)
}

/// Render one `SegmentKind::Diff` segment with the unified diff gutter:
/// `│ +` additions in the success tint, `│ -` removals in the error tint,
/// `@@ … @@` hunk headers in the accent, context lines muted.
pub fn diff_lines(segment: &Segment, theme: &Theme) -> Vec<Line<'static>> {
    let palette = theme.palette;
    let vertical = theme.card_border.vertical_left;
    strip_ansi_and_control(&segment.text)
        .lines()
        .map(|line| {
            let color = if line.starts_with('+') {
                palette.success
            } else if line.starts_with('-') {
                palette.error
            } else if line.starts_with("@@") {
                palette.accent
            } else {
                palette.muted
            };
            Line::from(Span::styled(format!("{vertical} {line}"), Style::default().fg(color)))
        })
        .collect()
}

/// A `█░` pressure bar for the live context gauge, e.g. `[████░░░░░░]`.
pub fn gauge_bar(pressure: f32, cells: usize) -> String {
    let filled = (pressure.clamp(0.0, 1.0) * cells as f32).round() as usize;
    format!("[{}{}]", "█".repeat(filled.min(cells)), "░".repeat(cells.saturating_sub(filled)))
}

/// The color for the context gauge at the given pressure: calm laurel below
/// 60%, amber lamp toward the ceiling, carmine seal once compaction is due.
pub fn gauge_color(pressure: f32, theme: &Theme) -> Color {
    let palette = theme.palette;
    if pressure > 0.85 { palette.error } else if pressure > 0.6 { palette.warning } else { palette.success }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::theme::Theme;

    fn card(text: &str, expanded: bool) -> Vec<Line<'static>> {
        let segment = Segment { kind: crate::tui::state::SegmentKind::Tool, text: text.to_owned() };
        tool_card_lines(&segment, &Theme::resolve("athena-mythic"), 60, expanded)
            .unwrap_or_else(|| panic!("expected a card for {text:?}"))
    }

    #[test]
    fn done_running_and_call_segments_render_as_bordered_cards() {
        let done = card("[done shell 18ms]", false);
        assert_eq!(done.len(), 2, "done cards have a header and footer only");
        let header: String = done[0].spans.iter().map(|span| span.content.as_ref()).collect();
        assert!(header.starts_with('╔') || header.starts_with('╭') || header.starts_with('┌'), "{header}");
        assert!(header.contains("✓") && header.contains("shell") && header.contains("18ms"), "{header}");
        let running = card("[running shell]", false);
        let header: String = running[0].spans.iter().map(|span| span.content.as_ref()).collect();
        assert!(header.contains("◐") && header.contains("running…"), "{header}");
        let call = card("[read_file] {\"path\":\"src/lib.rs\"}", false);
        let header: String = call[0].spans.iter().map(|span| span.content.as_ref()).collect();
        assert!(header.contains("read_file") && header.contains("call"), "{header}");
        let footer: String = call[2].spans.iter().map(|span| span.content.as_ref()).collect();
        assert!(footer.ends_with('┐') || footer.ends_with('╯') || footer.ends_with('┘'), "{footer}");
    }

    #[test]
    fn long_outputs_fold_to_a_preview_and_expand_with_ctrl_o() {
        let long_body = (1..=10).map(|i| format!("line {i}")).collect::<Vec<_>>().join("\n");
        let folded = card(&format!("[read_file] {long_body}"), false);
        assert!(folded.len() < 10);
        let hint: String = folded[5].spans.iter().map(|span| span.content.as_ref()).collect();
        assert!(hint.contains("(+6 lines"), "{hint}");
        assert!(hint.contains("Ctrl+O to expand/collapse"), "{hint}");
        let expanded = card(&format!("[read_file] {long_body}"), true);
        assert_eq!(expanded.len(), 12, "header + 10 body lines + footer");
    }

    #[test]
    fn ansi_escapes_inside_tool_output_never_reach_the_card() {
        let card = card("[shell] \x1b[31mred\x1b[0m plain", false);
        let body: String = card[1].spans.iter().map(|span| span.content.as_ref()).collect();
        assert!(body.contains("red plain"), "{body}");
        assert!(!body.contains('\x1b') && !body.contains("[31m"), "{body}");
    }

    #[test]
    fn unrecognized_tool_text_returns_none_for_plain_fallback() {
        let segment = Segment { kind: crate::tui::state::SegmentKind::Tool, text: "not a card".to_owned() };
        let theme = Theme::resolve("athena-mythic");
        assert!(tool_card_lines(&segment, &theme, 60, false).is_none());
    }

    #[test]
    fn diff_gutter_colors_additions_removals_and_hunks() {
        let segment = Segment {
            kind: crate::tui::state::SegmentKind::Diff,
            text: "@@ -1,2 +1,3 @@\n+added\n-removed\n context".to_owned(),
        };
        let lines = diff_lines(&segment, &Theme::resolve("athena-mythic"));
        assert_eq!(lines.len(), 4);
        for (line, needle) in lines.iter().zip(["@@", "+added", "-removed", " context"]) {
            let content: String = line.spans.iter().map(|span| span.content.as_ref()).collect();
            assert!(content.contains(needle), "{content}");
        }
        assert_eq!(lines[0].spans[0].style.fg, Some(crate::tui::theme::Theme::resolve("athena-mythic").palette.accent));
        assert_eq!(lines[1].spans[0].style.fg, Some(Theme::resolve("athena-mythic").palette.success));
        assert_eq!(lines[2].spans[0].style.fg, Some(Theme::resolve("athena-mythic").palette.error));
    }

    #[test]
    fn gauge_bar_fills_cells_with_pressure() {
        assert_eq!(gauge_bar(0.0, 10), "[░░░░░░░░░░]");
        assert_eq!(gauge_bar(1.0, 10), "[██████████]");
        assert_eq!(gauge_bar(0.38, 10), "[████░░░░░░]");
        assert_eq!(gauge_bar(5.0, 4), "[████]", "pressure above 1.0 saturates");
    }
}
