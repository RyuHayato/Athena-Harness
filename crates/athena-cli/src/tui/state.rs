//! Pure state transitions; event ingestion never draws a terminal frame.
use std::{cell::Cell, collections::VecDeque, path::PathBuf};
use athena_contract::{ApprovalDecision, ApprovalRequest, ClarificationAnswer, ClarificationQuestion, ContentBlock, HarnessEvent, ModelTarget, StreamDelta, TurnRole};
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use super::picker;

pub const SLASH_COMMANDS: &[&str] = &[
    "/model", "/models", "/gear", "/undo", "/fork", "/worktree", "/approvals", "/skills",
    "/search", "/swarm", "/inspect", "/checkpoint", "/verify", "/tools", "/cache", "/export",
    "/memory", "/bench", "/cron", "/gateway", "/compact", "/compact-tools", "/terminal", "/clear", "/cost", "/resume",
    "/theme", "/help", "/quit", "/exit",
    "/question", "/answer", "/continue-question", "/cancel-question",
];
/// Upper bound on recalled prompt history entries (oldest dropped first).
pub const HISTORY_LIMIT: usize = 100;
/// Workspace file cap for the lazily cached `@file` mention index.
pub const MENTION_FILE_CAP: usize = 2_000;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentKind { Text, Thinking, User, Tool, Notice, Diff }
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment { pub kind: SegmentKind, pub text: String }
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Submit(String), Model(String), Gear(String, Option<String>), Undo, Fork(String), Worktree(String),
    Approvals, Skills, Search(String), Inspector, Swarm, Models, Export(String), Memory(String),
    Bench, Cron, Gateway, Compact, Checkpoint, Verify, Tools, Cache, Clear, Cost, Resume(String), Theme(Option<String>), CompactTools, Terminal,
    Help, Exit, Interrupt, Approve(String, ApprovalDecision),
    Question, AnswerQuestion(String, ClarificationAnswer), ContinueQuestion(String), CancelQuestion(String),
}
pub fn slash_command(input: &str) -> anyhow::Result<Action> {
    let mut fields = input.split_whitespace();
    let command = fields.next().unwrap_or_default();
    let argument = fields.collect::<Vec<_>>().join(" ");
    let argument = argument.trim();
    Ok(match command {
        "/model" if !argument.is_empty() => Action::Model(argument.into()),
        "/gear" if !argument.is_empty() => {
            let mut fields = argument.split_whitespace();
            let effort = fields.next().unwrap_or("high"); crate::config::parse_effort(effort)?;
            let tier = fields.next().map(str::to_string); if let Some(tier) = &tier { crate::config::parse_tier(tier)?; }
            anyhow::ensure!(fields.next().is_none(), "usage: /gear <effort> [tier]"); Action::Gear(effort.into(), tier)
        }
        "/undo" => Action::Undo,
        "/fork" => Action::Fork(argument.into()),
        "/worktree" => Action::Worktree(if argument.is_empty() { "auto".into() } else { argument.into() }),
        "/approvals" => Action::Approvals,
        "/question" => Action::Question,
        "/answer" => {
            let (id, answer) = argument.split_once(' ').ok_or_else(|| anyhow::anyhow!("usage: /answer <QUESTION_ID> --choice <ID> | --text <TEXT>"))?;
            let answer = if let Some(text) = answer.strip_prefix("--text ") {
                anyhow::ensure!(!text.trim().is_empty(), "answer text cannot be empty");
                ClarificationAnswer::Text { text: text.into() }
            } else if let Some(choice) = answer.strip_prefix("--choice ") {
                anyhow::ensure!(!choice.is_empty() && !choice.contains(char::is_whitespace), "usage: /answer <QUESTION_ID> --choice <ID>");
                ClarificationAnswer::Choice { choice_id: choice.into() }
            } else { anyhow::bail!("usage: /answer <QUESTION_ID> --choice <ID> | --text <TEXT>"); };
            Action::AnswerQuestion(id.into(), answer)
        }
        "/continue-question" if !argument.is_empty() && !argument.contains(char::is_whitespace) => Action::ContinueQuestion(argument.into()),
        "/cancel-question" if !argument.is_empty() && !argument.contains(char::is_whitespace) => Action::CancelQuestion(argument.into()),
        "/skills" => Action::Skills,
        "/search" => Action::Search(argument.into()),
        "/inspect" => Action::Inspector,
        "/swarm" => Action::Swarm,
        "/models" => Action::Models,
        "/export" if !argument.is_empty() => Action::Export(argument.into()),
        "/memory" if !argument.is_empty() => Action::Memory(argument.into()),
        "/bench" => Action::Bench,
        "/cron" => Action::Cron,
        "/gateway" => Action::Gateway,
        "/compact" => Action::Compact,
        "/compact-tools" => Action::CompactTools,
        "/terminal" => Action::Terminal,
        "/checkpoint" => Action::Checkpoint,
        "/verify" => Action::Verify,
        "/tools" => Action::Tools,
        "/cache" => Action::Cache,
        "/clear" => Action::Clear,
        "/cost" => Action::Cost,
        "/resume" if !argument.is_empty() => Action::Resume(argument.into()),
        "/theme" => Action::Theme(argument.split_whitespace().next().map(str::to_owned)),
        "/help" => Action::Help,
        "/exit" | "/quit" => Action::Exit,
        "/model" => anyhow::bail!("usage: /model <profile-or-model>"),
        "/export" => anyhow::bail!("usage: /export <atropos|openhands|markdown>"),
        "/memory" => anyhow::bail!("usage: /memory <query>"),
        "/resume" => anyhow::bail!("usage: /resume <session_id>"),
        "/continue-question" => anyhow::bail!("usage: /continue-question <QUESTION_ID>"),
        "/cancel-question" => anyhow::bail!("usage: /cancel-question <QUESTION_ID>"),
        "/gear" => anyhow::bail!("usage: /gear <low|medium|high|xhigh|max> [flex|standard|fast|ultrafast]"),
        _ => anyhow::bail!("unknown command; use /help"),
    })
}
pub struct TuiState {
    pub target: ModelTarget, pub cwd: PathBuf, pub worktree: Option<PathBuf>,
    pub session_id: String, pub transcript: Vec<Segment>, pub composer: String,
    pub pending_approvals: VecDeque<ApprovalRequest>, pub input_tokens: u64, pub output_tokens: u64,
    pub cached_tokens: u64, pub cost_usd: f64, pub thinking_visible: bool, pub scroll: u16,
    /// Last rendered maximum transcript scroll offset so PageUp never overshoots.
    pub max_scroll: Cell<Option<u16>>,
    pub dirty: bool, pub busy: bool, pub last_turn_id: Option<String>,
    pub checkpoint: Option<String>, pub verification_status: String, pub active_tool: Option<String>,
    verification: crate::verification::VerificationView,
    clarification: crate::clarification::ClarificationView,
    pub checkpoints: Vec<String>,
    pub estimated_savings_usd: f64, pub inspector_visible: bool, pub theme: String, pub tools_expanded: bool,
    pub events_reduced: usize, pub frames_drawn: usize,
    /// Char distance from the END of `composer` to the edit cursor (0 = end of string).
    pub cursor_from_end: usize,
    /// Recalled prompt history, oldest first, capped at HISTORY_LIMIT.
    pub history: Vec<String>,
    /// Position inside `history` while recalling; None = live composer.
    pub history_index: Option<usize>,
    /// Selected row of the active `/` or `@file` palette.
    pub palette_index: usize,
    /// Lazily cached workspace-relative file paths for `@file` mentions.
    pub workspace_files: Option<Vec<String>>,
}
impl TuiState {
    pub fn new(target: ModelTarget, cwd: PathBuf, worktree: Option<PathBuf>, session_id: String) -> Self {
        Self {
            verification: crate::verification::VerificationView::new(&session_id),
            clarification: crate::clarification::ClarificationView::new(&session_id),
            target, cwd, worktree, session_id, transcript: Vec::new(), composer: String::new(),
            pending_approvals: VecDeque::new(), input_tokens: 0, output_tokens: 0, cached_tokens: 0,
            cost_usd: 0.0, thinking_visible: false, scroll: 0, max_scroll: Cell::new(None),
            dirty: true, busy: false, last_turn_id: None, checkpoint: None, checkpoints: Vec::new(),
            verification_status: "ready".into(), active_tool: None, estimated_savings_usd: 0.0,
            inspector_visible: false, events_reduced: 0, frames_drawn: 0, theme: crate::tui::theme::DEFAULT_THEME.to_string(), tools_expanded: false,
            cursor_from_end: 0, history: Vec::new(), history_index: None, palette_index: 0,
            workspace_files: None,
        }
    }
    pub fn cache_hit_percent(&self) -> f64 { if self.input_tokens == 0 { 0.0 } else { (self.cached_tokens as f64 / self.input_tokens as f64 * 100.0).clamp(0.0, 100.0) } }
    /// Session switches and undo must clear the old result before new events arrive.
    pub fn clear_verification(&mut self) {
        self.verification = crate::verification::VerificationView::new(&self.session_id);
        self.verification_status = "not recorded".into();
        self.dirty = true;
    }
    pub fn current_clarification(&self) -> Option<&ClarificationQuestion> { self.clarification.current() }
    pub(crate) fn hydrate_clarification(&mut self, question: Option<ClarificationQuestion>) -> anyhow::Result<()> {
        self.clarification = crate::clarification::ClarificationView::new(&self.session_id);
        self.clarification.hydrate(question)?;
        if let Some(question) = self.clarification.current() { self.push(SegmentKind::Notice, crate::clarification::render_question(question)); }
        self.dirty = true;
        Ok(())
    }
    pub fn push(&mut self, kind: SegmentKind, text: impl AsRef<str>) {
        let text = text.as_ref();
        if let Some(last) = self.transcript.last_mut().filter(|last| last.kind == kind && matches!(kind, SegmentKind::Text | SegmentKind::Thinking)) { last.text.push_str(text); }
        else { self.transcript.push(Segment { kind, text: text.to_owned() }); }
        self.dirty = true;
    }
    pub fn reduce(&mut self, event: HarnessEvent) {
        self.events_reduced += 1;
        if let Some(text) = self.clarification.observe(&event) { self.push(SegmentKind::Notice, text); }
        let had_result = self.verification.current().is_some();
        self.verification.set_session(&self.session_id);
        if let Some(report) = self.verification.observe(&event) {
            self.verification_status = report.summary;
            self.push(SegmentKind::Notice, report.text);
        } else if had_result && self.verification.current().is_none() {
            self.verification_status = "not recorded".into();
        }
        match event {
            HarnessEvent::SessionStarted { session_id, cwd, .. } => {
                if session_id != self.session_id { self.session_id = session_id; let _ = self.hydrate_clarification(None); }
                self.cwd = cwd; self.clear_verification();
            }
            HarnessEvent::StreamDelta { delta, .. } => match delta {
                StreamDelta::TextDelta { delta } => self.push(SegmentKind::Text, delta),
                StreamDelta::ThinkingDelta { delta, .. } => self.push(SegmentKind::Thinking, delta),
                StreamDelta::Usage { input_tokens, output_tokens, cached_input_tokens, cost_usd } => {
                    self.input_tokens += input_tokens; self.output_tokens += output_tokens; self.cached_tokens += cached_input_tokens; self.cost_usd += cost_usd;
                    self.estimated_savings_usd += cached_input_tokens as f64 * 0.000001;
                }
                StreamDelta::ToolCall { name, args, .. } => {
                    let kind = if name.contains("patch") || name.contains("edit") { SegmentKind::Diff } else { SegmentKind::Tool };
                    self.push(kind, format!("[{name}] {args}\n"));
                }
                _ => {}
            },
            HarnessEvent::TurnAppended { turn, .. } => {
                self.last_turn_id = Some(turn.id);
                // Assistant text already arrived as deltas; retain user/tool turns only.
                if turn.role == TurnRole::User {
                    for block in turn.blocks { if let ContentBlock::Text { text, .. } = block { self.push(SegmentKind::User, format!("> {text}\n")); } }
                } else if turn.role == TurnRole::Tool {
                    for block in turn.blocks { if let ContentBlock::ToolResult { content, tool_name, .. } = block {
                        self.push(if content.starts_with("diff ") || content.contains("@@") { SegmentKind::Diff } else { SegmentKind::Tool }, format!("[{tool_name}] {content}\n"));
                    } }
                }
            }
            HarnessEvent::ToolStarted { tool_name, .. } => { self.active_tool = Some(tool_name.clone()); self.push(SegmentKind::Tool, format!("[running {tool_name}]\n")); },
            HarnessEvent::ToolCompleted { tool_name, is_error, duration_ms, .. } => { self.active_tool = None; self.push(SegmentKind::Tool, format!("[{} {tool_name} {duration_ms}ms]\n", if is_error { "failed" } else { "done" })); },
            HarnessEvent::ApprovalQueued { request, .. } => { if !self.pending_approvals.iter().any(|r| r.id == request.id) { self.pending_approvals.push_back(request); } }
            HarnessEvent::ApprovalResolved { request_id, .. } => self.pending_approvals.retain(|r| r.id != request_id),
            HarnessEvent::Notice { message, .. } => {
                if !crate::verification::is_verification_notice(&message) && !crate::clarification::is_notice(&message) { self.push(SegmentKind::Notice, format!("{message}\n")); }
            }
            HarnessEvent::VerificationFailed { .. } => {}
            HarnessEvent::CheckpointCreated { turn_id, shadow_commit_sha, .. } => { self.last_turn_id = Some(turn_id); self.checkpoint = Some(shadow_commit_sha.clone()); if self.checkpoints.last() != Some(&shadow_commit_sha) { self.checkpoints.push(shadow_commit_sha); } self.verification_status = "checkpointed".into(); },
        }
        self.dirty = true;
    }
    pub fn frame_rendered(&mut self) { self.dirty = false; self.frames_drawn += 1; }

    // -- cursor-aware composer editing --------------------------------------

    fn composer_chars(&self) -> Vec<char> { self.composer.chars().collect() }
    /// Char index of the edit cursor measured from the START of `composer`,
    /// clamped so a stale `cursor_from_end` can never slice mid-char.
    fn cursor_index(&self) -> usize {
        let count = self.composer.chars().count();
        count.saturating_sub(self.cursor_from_end.min(count))
    }
    fn insert_at_cursor(&mut self, c: char) {
        let mut chars = self.composer_chars();
        let cursor = self.cursor_index();
        chars.insert(cursor, c);
        self.composer = chars.into_iter().collect();
        self.palette_index = 0;
    }
    /// Insert a pasted string at the current edit cursor, preserving any suffix.
    pub fn insert_str_at_cursor(&mut self, text: &str) {
        if text.is_empty() { return; }
        let chars = self.composer_chars();
        let cursor = self.cursor_index();
        let mut out: Vec<char> = chars[..cursor].to_vec();
        out.extend(text.chars());
        out.extend_from_slice(&chars[cursor..]);
        self.composer = out.into_iter().collect();
        self.palette_index = 0;
        self.dirty = true;
    }
    fn delete_before_cursor(&mut self) {
        let mut chars = self.composer_chars();
        let cursor = self.cursor_index();
        if cursor == 0 { return; }
        chars.remove(cursor - 1);
        self.composer = chars.into_iter().collect();
        self.palette_index = 0;
    }
    fn delete_at_cursor(&mut self) {
        let count = self.composer.chars().count();
        let from_end = self.cursor_from_end.min(count);
        if from_end == 0 {
            // Cursor at the end: no char sits at the cursor, so fall back to
            // popping the last char (preserves the wave4 Delete contract).
            self.composer.pop();
        } else {
            let mut chars = self.composer_chars();
            chars.remove(count - from_end);
            self.composer = chars.into_iter().collect();
            self.cursor_from_end = from_end - 1;
        }
        self.palette_index = 0;
    }
    fn cursor_left(&mut self) {
        let count = self.composer.chars().count();
        self.cursor_from_end = (self.cursor_from_end + 1).min(count);
    }
    fn cursor_right(&mut self) {
        self.cursor_from_end = self.cursor_from_end.saturating_sub(1);
    }
    fn cursor_line_start(&mut self) {
        let chars = self.composer_chars();
        let cursor = self.cursor_index();
        let line_start = chars[..cursor].iter().rposition(|&c| c == '\n').map_or(0, |i| i + 1);
        self.cursor_from_end = chars.len() - line_start;
    }
    fn cursor_line_end(&mut self) {
        if self.composer.is_empty() { self.scroll = 0; return; }
        let chars = self.composer_chars();
        let cursor = self.cursor_index();
        let line_end = chars[cursor..].iter().position(|&c| c == '\n').map_or(chars.len(), |i| cursor + i);
        self.cursor_from_end = chars.len() - line_end;
    }
    fn cursor_word_back(&mut self) {
        let chars = self.composer_chars();
        let mut cursor = self.cursor_index();
        while cursor > 0 && chars[cursor - 1].is_whitespace() { cursor -= 1; }
        while cursor > 0 && !chars[cursor - 1].is_whitespace() { cursor -= 1; }
        self.cursor_from_end = chars.len() - cursor;
    }
    fn cursor_word_forward(&mut self) {
        let chars = self.composer_chars();
        let mut cursor = self.cursor_index();
        while cursor < chars.len() && !chars[cursor].is_whitespace() { cursor += 1; }
        while cursor < chars.len() && chars[cursor].is_whitespace() { cursor += 1; }
        self.cursor_from_end = chars.len() - cursor;
    }
    /// Delete the word before the cursor without touching text after it.
    fn delete_word_before_cursor(&mut self) {
        let all = self.composer_chars();
        let end = self.cursor_index();
        let mut cut = end;
        while cut > 0 && all[cut - 1].is_whitespace() && all[cut - 1] != '\n' { cut -= 1; }
        if cut > 0 && all[cut - 1] == '\n' {
            cut -= 1;
        } else {
            while cut > 0 && !all[cut - 1].is_whitespace() { cut -= 1; }
        }
        let mut kept: Vec<char> = all[..cut].to_vec();
        kept.extend_from_slice(&all[end..]);
        self.cursor_from_end = kept.len() - cut;
        self.composer = kept.into_iter().collect();
        self.palette_index = 0;
    }
    /// Clear the current line before the cursor, preserving following lines.
    fn clear_current_line(&mut self) {
        let all = self.composer_chars();
        let end = self.cursor_index();
        let line_start = all[..end].iter().rposition(|&c| c == '\n').map_or(0, |i| i + 1);
        let mut kept: Vec<char> = all[..line_start].to_vec();
        kept.extend_from_slice(&all[end..]);
        self.cursor_from_end = kept.len() - line_start;
        self.composer = kept.into_iter().collect();
        self.palette_index = 0;
    }

    // -- prompt history ------------------------------------------------------

    pub fn push_history(&mut self, entry: String) {
        if entry.trim().is_empty() { return; }
        if self.history.last().is_some_and(|last| last == &entry) { return; }
        self.history.push(entry);
        if self.history.len() > HISTORY_LIMIT { self.history.remove(0); }
        self.history_index = None;
    }
    fn history_up(&mut self) {
        if self.history.is_empty() { return; }
        // Recall only when the composer is empty or the cursor is on the top line.
        if !self.composer.is_empty() && self.composer_chars()[..self.cursor_index()].contains(&'\n') { return; }
        let index = match self.history_index {
            Some(0) => return,
            Some(index) => index - 1,
            None => self.history.len() - 1,
        };
        self.history_index = Some(index);
        self.composer = self.history[index].clone();
        self.cursor_from_end = 0;
        self.palette_index = 0;
    }
    fn history_down(&mut self) {
        let Some(index) = self.history_index else { return };
        if index + 1 < self.history.len() {
            self.history_index = Some(index + 1);
            self.composer = self.history[index + 1].clone();
        } else {
            self.history_index = None;
            self.composer.clear();
        }
        self.cursor_from_end = 0;
        self.palette_index = 0;
    }

    // -- palette -------------------------------------------------------------

    /// Lazily populate the workspace file index when a mention is live.
    fn refresh_mention_cache(&mut self) {
        if self.workspace_files.is_none()
            && picker::mention_token(&self.composer, self.cursor_from_end).is_some()
        {
            self.workspace_files = Some(athena_protocols::paths::workspace_relative_files(&self.cwd, MENTION_FILE_CAP));
        }
    }
    /// Visible palette row count (0 = no palette active).
    fn palette_row_count(&mut self) -> usize {
        if picker::slash_active(&self.composer) {
            return picker::command_matches(&self.composer).len().min(picker::PALETTE_MAX_ROWS);
        }
        self.refresh_mention_cache();
        if let Some(token) = picker::mention_token(&self.composer, self.cursor_from_end) {
            if let Some(files) = &self.workspace_files {
                return picker::fuzzy_files(&token, files, picker::MAX_MENTION_ROWS).len();
            }
        }
        0
    }
    fn complete_slash(&mut self) {
        let matches = picker::command_matches(&self.composer);
        if matches.is_empty() { return; }
        let choice = matches[self.palette_index.min(matches.len() - 1)];
        // Preserve any arguments typed after the completed command token.
        let arguments = self.composer.split_once(' ').map(|(_, rest)| rest).unwrap_or_default();
        self.composer = if arguments.is_empty() { format!("{choice} ") } else { format!("{choice} {arguments}") };
        self.cursor_from_end = 0;
        self.palette_index = 0;
    }
    fn complete_mention(&mut self) {
        let Some(token) = picker::mention_token(&self.composer, self.cursor_from_end) else { return };
        let Some(files) = self.workspace_files.clone() else { return };
        let matches = picker::fuzzy_files(&token, &files, picker::MAX_MENTION_ROWS);
        if matches.is_empty() { return; }
        let choice = &matches[self.palette_index.min(matches.len() - 1)];
        let all = self.composer_chars();
        let count = all.len();
        let end = count.saturating_sub(self.cursor_from_end.min(count));
        let mut start = end;
        while start > 0 && !all[start - 1].is_whitespace() { start -= 1; }
        if start >= end || all[start] != '@' { return; }
        let after_len = count - end;
        let mut kept: Vec<char> = all[..start].to_vec();
        kept.extend(format!("@{choice} ").chars());
        kept.extend_from_slice(&all[end..]);
        self.composer = kept.into_iter().collect();
        self.cursor_from_end = after_len;
        self.palette_index = 0;
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> Option<Action> {
        if key.kind == KeyEventKind::Release { return None; }
        self.dirty = true;
        if key.code == KeyCode::Esc { return Some(Action::Interrupt); }
        if key.code == KeyCode::Char('s') && key.modifiers.contains(KeyModifiers::CONTROL) { return Some(Action::Inspector); }
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return Some(if self.busy { Action::Interrupt } else { Action::Exit });
        }
        // Bare y/p/n only fire when the composer is empty so normal typing
        // never silently approves or denies a pending tool call; Alt+y/p/n
        // always work even mid-draft.
        let bare_approval = key.modifiers.is_empty() && self.composer.is_empty();
        let alt_approval = key.modifiers == KeyModifiers::ALT;
        if bare_approval || alt_approval {
            if let Some(request) = self.pending_approvals.front() {
                let decision = match key.code {
                    KeyCode::Char('y') => Some(ApprovalDecision::AllowOnce),
                    KeyCode::Char('p') => request.prefix_rule_candidate.clone().map(|prefix| ApprovalDecision::AllowPrefix { prefix }),
                    KeyCode::Char('n') => Some(ApprovalDecision::Deny { feedback: None }),
                    _ => None,
                };
                if let Some(decision) = decision { return Some(Action::Approve(request.id.clone(), decision)); }
                if key.code == KeyCode::Char('p') { self.push(SegmentKind::Notice, "This approval has no reusable prefix. Use y or n.\n"); return None; }
            }
        }
        match key.code {
            KeyCode::Enter if key.modifiers.intersects(KeyModifiers::SHIFT | KeyModifiers::ALT) => self.insert_at_cursor('\n'),
            KeyCode::Char('j') if key.modifiers.contains(KeyModifiers::CONTROL) => self.insert_at_cursor('\n'),
            KeyCode::Char('o') if key.modifiers.contains(KeyModifiers::CONTROL) => self.tools_expanded = !self.tools_expanded,
            KeyCode::Char('u') if key.modifiers.contains(KeyModifiers::CONTROL) => self.clear_current_line(),
            KeyCode::Char('w') if key.modifiers.contains(KeyModifiers::CONTROL) => self.delete_word_before_cursor(),
            KeyCode::Enter => {
                let input = self.composer.trim().to_owned();
                if input.is_empty() { return None; }
                if input.starts_with('/') {
                    match slash_command(&input) { Ok(action) => { self.composer.clear(); self.cursor_from_end = 0; return Some(action); }, Err(error) => self.push(SegmentKind::Notice, format!("{error}\n")) }
                } else if !self.busy {
                    if self.current_clarification().is_some_and(crate::clarification::outstanding) {
                        self.push(SegmentKind::Notice, "A durable question is outstanding. Use /question, /answer, /continue-question or /cancel-question.\n");
                        return None;
                    }
                    self.push_history(input.clone());
                    self.composer.clear();
                    self.cursor_from_end = 0;
                    self.history_index = None;
                    return Some(Action::Submit(input));
                }
                else { self.push(SegmentKind::Notice, "A turn is running. Esc interrupts it.\n"); }
            }
            KeyCode::Backspace => self.delete_before_cursor(),
            KeyCode::Delete => self.delete_at_cursor(),
            KeyCode::Left if key.modifiers.contains(KeyModifiers::ALT) || key.modifiers.contains(KeyModifiers::CONTROL) => self.cursor_word_back(),
            KeyCode::Right if key.modifiers.contains(KeyModifiers::ALT) || key.modifiers.contains(KeyModifiers::CONTROL) => self.cursor_word_forward(),
            KeyCode::Left => self.cursor_left(),
            KeyCode::Right => self.cursor_right(),
            KeyCode::Home => self.cursor_line_start(),
            KeyCode::End => self.cursor_line_end(),
            KeyCode::Up => {
                let rows = self.palette_row_count();
                if rows > 0 {
                    self.palette_index = self.palette_index.saturating_sub(1).min(rows - 1);
                } else {
                    self.history_up();
                }
            }
            KeyCode::Down => {
                let rows = self.palette_row_count();
                if rows > 0 {
                    self.palette_index = (self.palette_index + 1).min(rows - 1);
                } else {
                    self.history_down();
                }
            }
            KeyCode::Tab => {
                if picker::slash_active(&self.composer) {
                    self.complete_slash();
                } else if picker::mention_token(&self.composer, self.cursor_from_end).is_some() {
                    self.refresh_mention_cache();
                    self.complete_mention();
                } else {
                    self.thinking_visible = !self.thinking_visible;
                }
            }
            KeyCode::Char(c) if !key.modifiers.intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) => {
                self.insert_at_cursor(c);
                self.refresh_mention_cache();
            }
            KeyCode::PageUp => {
                let next = self.scroll.saturating_add(10);
                self.scroll = match self.max_scroll.get() {
                    Some(max) => next.min(max),
                    None => next,
                };
            }
            KeyCode::PageDown => self.scroll = self.scroll.saturating_sub(10),
            _ => {}
        }
        None
    }
}
