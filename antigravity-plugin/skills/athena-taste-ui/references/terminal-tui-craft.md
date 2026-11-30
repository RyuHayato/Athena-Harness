# Terminal & TUI Craft: cockpit-grade interfaces

How Claude Code, Kitty, and the best modern TUIs feel calm at 200mph: mutating cards instead of scrolling logs, TrueColor with measured contrast, a keyboard protocol that can actually tell Ctrl+I from Tab, clickable files, honest diff gutters, and pickers that never touch the mouse. The terminal is an instrument panel; every card answers three questions at a glance: what ran, how long, what happened.

## 1. Mutable tool cards

A tool invocation renders as one card that mutates in place, never as appended log lines.

```text
╭─ ● bash: cargo test -p athena-app ────────────────── 14.2s ✓ ─╮
│   516 passing                                                │
╰────────────────────────────────────────────────── ctrl+o ────╯
```

State machine, one row per transition, always rewriting the same region:

| State | Card head | Body |
| --- | --- | --- |
| pending | `● tool: args…` braille spinner `⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏` | dimmed `queued` |
| running | spinner + elapsed live ms/s | last meaningful output line, dimmed |
| done | `✓` + total duration | tail of output, truncated with `…`, muted |
| failed | `✗` + exit code, accent danger | first error lines, then hint |

Craft rules:

1. The card collapses to its head line when done; `Ctrl+O` toggles the full transcript of the focused card. The transcript view is a mode, not a scrollback dump.
2. Duration is honest: wall time for the tool call, rendered `14.2s` or `412ms`; never fake precision like `14.2381s`.
3. Only the focused card shows inverse-video or a strong border; everything else stays quiet so the eye has one anchor.
4. Redraw by addressing the cursor to the card's origin row and repainting its exact height; never clear the whole screen per update.
5. Keep a gutter character column (space, `⎿`, `│`) for nested sub-results so nesting is visible without indentation drift:

```text
⎿  ─ ● read: src/main.rs ─────────────────────── 3ms ✓
   ⎿  ─ ● grep: AthenaKernel ─────────────────── 11ms ✓ (14 hits)
```

## 2. TrueColor palette with measured WCAG pairs

Declare a 24-bit palette; degrade to 256/16 only after `COLORTERM` detection. Every pair below is measured (WCAG 2.1 relative luminance) and passes AA for body text at 4.5:1 or better on both cockpit grounds `#16140f` and `#1e1b15`.

| Role | Hex | on `#16140f` | on `#1e1b15` |
| --- | --- | --- | --- |
| ink (primary text) | `#e8e2d5` | 14.26 : 1 | 13.31 : 1 |
| ink-muted (secondary) | `#9a9180` | 5.90 : 1 | 5.44 : 1 |
| accent (attention) | `#c86d3b` | 5.00 : 1 | 4.53 : 1 |
| success | `#8fae6e` | 7.40 : 1 | 6.91 : 1 |
| danger | `#cf6a58` | 5.13 : 1 | 4.79 : 1 |
| warning | `#d0a35c` | 7.95 : 1 | 7.42 : 1 |
| info (slate) | `#8b9ab0` | 6.44 : 1 | 6.01 : 1 |
| cyan (paths, links) | `#82a3a8` | 6.79 : 1 | 6.34 : 1 |

Rules:

1. Muted text is a palette entry, not `SGR 2` faint alone; faint is a hint, never the only signal.
2. Never signal with color alone: pair `✓`/`✗` glyphs, words, or position with hue.
3. Bold is emphasis, not decoration; avoid bold bodies of text longer than a line.
4. Emit `SGR 0` resets at every boundary; a leaked attribute is a rendering bug.

## 3. Kitty keyboard protocol: modifier disambiguation

Legacy terminal input cannot distinguish `Ctrl+I` from `Tab`, `Shift+Enter` from `Enter`, or report release events. The Kitty protocol fixes this with progressive enhancement; enable flags by summing them and push/pop state:

```text
ESC [ > 1 u        enable flag 1 (disambiguate), push
ESC [ < u          pop
```

| Flag | Value | Grants |
| --- | --- | --- |
| disambiguate | 1 | `Ctrl+I` arrives as `CSI 105;5u`, `Shift+Enter` as `CSI 13;2u`; plain keys stay legacy-compatible |
| report event types | 2 | press / repeat / release events |
| report alternate keys | 4 | shifted + base layout key alongside |
| report all keys as escape codes | 8 | every key, including plain letters, as `CSI u` |
| report associated text | 16 | text payload attached to key events |

Practical rules:

1. Probe support (query `CSI ? u` followed by `CSI c`), always wrap with push/pop on exit, and keep a full legacy fallback map so `Esc`-adjacent keys still work.
2. Only request the flags you use. A palette needs flag 1; nothing else, usually. Flag 8 is for key-spy tooling.
3. With flag 1, bind the previously impossible chord set honestly: `Ctrl+O` collapse, `Ctrl+Enter` submit, `Shift+Tab` reverse-cycle, `Alt+数字` workspace jump.
4. Decode `CSI u` as `CSI unicode-key-code;modifiers u` where modifiers are bitfields: shift=1, alt=2, ctrl=4, super=8, hyper=16, meta=32, caps_lock=64, num_lock=128; sum them.

## 4. OSC 8 file links

Make every path clickable without losing plain-text semantics:

```text
ESC ] 8 ; params ; URI ST  visible text ESC ] 8 ; ; ST
```

Concretely, for a file reference (ST is `ESC \` or BEL):

```python
LINK = "\x1b]8;;file://{path}\x1b\\{text}\x1b]8;;\x1b\\"
```

1. Emit links for file paths, line numbers (`file:///repo/src/main.rs#L42`), and `http(s)` URLs; the visible text stays the short relative path.
2. Detect terminal support (`TERM_PROGRAM`, `WEZTERM_*`, kitty, foot, iTerm2) and fall back to plain text plus `line:col` suffix silently.
3. Never linkify inside diff content or user data; linkify your own annotations only.
4. Truncate long paths in the middle (`…/athena-runtime/src/sched.rs`), keeping the anchor intact.

## 5. Diff gutters

1. One character gutter column: `+` and `-` rows carry a full-width background wash of success/danger at 12 to 18 percent alpha with the glyph in the strong semantic color; context rows stay clean.
2. Word-level deltas: within a changed line, underline or bold the changed token span; never rainbow the whole line.
3. Hunk headers (`@@ … @@`) render dimmed with the enclosing function name when available; sticky-render them at the pane top while the hunk is in view.
4. Line numbers right-aligned, dimmed; the changed side's number gets the semantic hue.
5. Whitespace-only changes get an explicit marker (`·` in the gutter) so "invisible" edits are visible.
6. Trailing newline differences (`\ No newline at end of file`) are rendered, never swallowed.

## 6. Keyboard-first pickers

1. `/` opens the command palette anywhere (except inside text inputs and the transcript mode); `Esc` closes, `↑/↓` move, `Enter` runs, `Tab` completes.
2. `@` in any prompt enters file-reference mode: fuzzy file picker inline, ranked by (a) recency in this session, (b) path distance from the current working file, (c) fuzzy score. Selection inserts `@relative/path` into the prompt, not the file contents.
3. The picker previews the highlighted entry in a fixed-height side pane: for code, the region around the current symbol; for dirs, an entry listing; never a blank spinner pane.
4. Every picker is reachable, operable, and dismissable without a mouse; if a pointer device clicks an item, that is a convenience, not a requirement.
5. Show keybindings where they act, in muted mono, right-aligned: `ctrl+o expand · enter select`. One dot cluster per line.

## 7. Rendering discipline

1. Damage-based redraws: track the screen region each card occupies; repaint only dirty rows. A full clear is a user-visible flicker and a bug.
2. Alternate screen for full-app TUIs; inline rendering for assistant-style flowing output. Pick one per view, never mix mid-stream.
3. Wrap by measuring display width (`wcwidth`), not byte length; CJK and emoji are 2 cells; test with `宽字符` and `🛠️` before shipping.
4. Bracketed paste on (`CSI ?2004h`): pasted text arrives as one event, is inserted verbatim, and never triggers keybindings.
5. Cursor: hide during repaint (`CSI ?25l`), show after (`CSI ?25h`), save/restore with `DECSC`/`DECRC` around any excursion; a lost cursor is a lost user.
6. Honor `NO_COLOR` and `TERM=dumb` with a plain-text mode that keeps the same content hierarchy in indentation and glyphs alone.

## Pre-ship checklist

1. Tool calls render as mutating cards with honest durations; `Ctrl+O` expands; failed cards show exit code plus a hint.
2. Every text/background pair in the palette is measured at 4.5:1 or better on both grounds; color is never the only signal.
3. Kitty protocol flags push/pop correctly; legacy fallback keeps `Tab`, `Enter`, `Ctrl+C` semantics intact.
4. File links are OSC 8 with silent plain-text fallback; paths truncate mid-string.
5. Diffs have gutter washes, word-level deltas, sticky hunk headers, visible whitespace edits.
6. `/` and `@` pickers are fully keyboard-operable with live preview.
7. Redraws are damage-scoped; wrapping is display-width correct; `NO_COLOR` mode works.
