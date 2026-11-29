//! Pure state transitions; event ingestion never draws a terminal frame.
use std::{collections::VecDeque, path::PathBuf};
use athena_contract::{ApprovalDecision, ApprovalRequest, ContentBlock, HarnessEvent, ModelTarget, StreamDelta, TurnRole};
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

pub const SLASH_COMMANDS: &[&str] = &["/model", "/models", "/gear", "/undo", "/fork", "/worktree", "/approvals", "/skills", "/search", "/swarm", "/inspect", "/checkpoint", "/verify", "/tools", "/cache", "/export", "/memory", "/bench", "/cron", "/gateway", "/compact", "/help", "/exit"];
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentKind { Text, Thinking, User, Tool, Notice, Diff }
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment { pub kind: SegmentKind, pub text: String }
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Submit(String), Model(String), Gear(String, Option<String>), Undo, Fork(String), Worktree(String),
    Approvals, Skills, Search(String), Inspector, Swarm, Models, Export(String), Memory(String), Bench, Cron, Gateway, Compact, Checkpoint, Verify, Tools, Cache, Help, Exit, Interrupt, Approve(String, ApprovalDecision),
}
pub fn slash_command(input: &str) -> anyhow::Result<Action> {
    let mut fields = input.trim().split_whitespace();
    let command = fields.next().unwrap_or_default();
    let argument = fields.collect::<Vec<_>>().join(" " );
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
        "/checkpoint" => Action::Checkpoint,
        "/verify" => Action::Verify,
        "/tools" => Action::Tools,
        "/cache" => Action::Cache,
        "/help" => Action::Help,
        "/exit" => Action::Exit,
        "/model" => anyhow::bail!("usage: /model <profile-or-model>"),
        "/export" => anyhow::bail!("usage: /export <atropos|openhands|markdown>"),
        "/memory" => anyhow::bail!("usage: /memory <query>"),
        "/gear" => anyhow::bail!("usage: /gear <low|medium|high|xhigh|max> [flex|standard|fast|ultrafast]"),
        _ => anyhow::bail!("unknown command; use /help"),
    })
}
pub struct TuiState {
    pub target: ModelTarget, pub cwd: PathBuf, pub worktree: Option<PathBuf>,
    pub session_id: String, pub transcript: Vec<Segment>, pub composer: String,
    pub pending_approvals: VecDeque<ApprovalRequest>, pub input_tokens: u64, pub output_tokens: u64,
    pub cached_tokens: u64, pub cost_usd: f64, pub thinking_visible: bool, pub scroll: u16,
    pub dirty: bool, pub busy: bool, pub last_turn_id: Option<String>,
    pub checkpoint: Option<String>, pub verification_status: String, pub active_tool: Option<String>,
    pub checkpoints: Vec<String>,
    pub estimated_savings_usd: f64, pub inspector_visible: bool,
    pub events_reduced: usize, pub frames_drawn: usize,
}
impl TuiState {
    pub fn new(target: ModelTarget, cwd: PathBuf, worktree: Option<PathBuf>, session_id: String) -> Self {
        Self { target, cwd, worktree, session_id, transcript: Vec::new(), composer: String::new(), pending_approvals: VecDeque::new(), input_tokens: 0, output_tokens: 0, cached_tokens: 0, cost_usd: 0.0, thinking_visible: false, scroll: 0, dirty: true, busy: false, last_turn_id: None, checkpoint: None, checkpoints: Vec::new(), verification_status: "ready".into(), active_tool: None, estimated_savings_usd: 0.0, inspector_visible: false, events_reduced: 0, frames_drawn: 0 }
    }
    pub fn cache_hit_percent(&self) -> f64 { if self.input_tokens == 0 { 0.0 } else { (self.cached_tokens as f64 / self.input_tokens as f64 * 100.0).clamp(0.0, 100.0) } }
    pub fn push(&mut self, kind: SegmentKind, text: impl AsRef<str>) {
        let text = text.as_ref();
        if let Some(last) = self.transcript.last_mut().filter(|last| last.kind == kind && matches!(kind, SegmentKind::Text | SegmentKind::Thinking)) { last.text.push_str(text); }
        else { self.transcript.push(Segment { kind, text: text.to_owned() }); }
        self.dirty = true;
    }
    pub fn reduce(&mut self, event: HarnessEvent) {
        self.events_reduced += 1;
        match event {
            HarnessEvent::SessionStarted { session_id, cwd, .. } => { self.session_id = session_id; self.cwd = cwd; }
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
            HarnessEvent::Notice { message, .. } => self.push(SegmentKind::Notice, format!("{message}\n")),
            HarnessEvent::VerificationFailed { reason, .. } => { self.verification_status = "failed".into(); self.push(SegmentKind::Notice, format!("Verification blocked: {reason}\n")); },
            HarnessEvent::CheckpointCreated { turn_id, shadow_commit_sha, .. } => { self.last_turn_id = Some(turn_id); self.checkpoint = Some(shadow_commit_sha.clone()); if self.checkpoints.last() != Some(&shadow_commit_sha) { self.checkpoints.push(shadow_commit_sha); } self.verification_status = "checkpointed".into(); },
        }
        self.dirty = true;
    }
    pub fn frame_rendered(&mut self) { self.dirty = false; self.frames_drawn += 1; }
    pub fn handle_key(&mut self, key: KeyEvent) -> Option<Action> {
        if key.kind == KeyEventKind::Release { return None; }
        self.dirty = true;
        if key.code == KeyCode::Esc { return Some(Action::Interrupt); }
        if key.code == KeyCode::Char('s') && key.modifiers.contains(KeyModifiers::CONTROL) { return Some(Action::Inspector); }
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') { return Some(Action::Exit); }
        if key.modifiers.is_empty() {
            if let Some(request) = self.pending_approvals.front() {
                let decision = match key.code {
                    KeyCode::Char('y') => Some(ApprovalDecision::AllowOnce),
                    KeyCode::Char('p') => request.prefix_rule_candidate.clone().map(|prefix| ApprovalDecision::AllowPrefix { prefix }),
                    KeyCode::Char('n') => Some(ApprovalDecision::Deny { feedback: None }), _ => None,
                };
                if let Some(decision) = decision { return Some(Action::Approve(request.id.clone(), decision)); }
                if key.code == KeyCode::Char('p') { self.push(SegmentKind::Notice, "This approval has no reusable prefix. Use y or n.\n"); return None; }
            }
        }
        match key.code {
            KeyCode::Enter if key.modifiers.intersects(KeyModifiers::SHIFT | KeyModifiers::ALT) => self.composer.push('\n'),
            KeyCode::Char('j') if key.modifiers.contains(KeyModifiers::CONTROL) => self.composer.push('\n'),
            KeyCode::Enter => {
                let input = self.composer.trim().to_owned();
                if input.is_empty() { return None; }
                if input.starts_with('/') {
                    match slash_command(&input) { Ok(action) => { self.composer.clear(); return Some(action); }, Err(error) => self.push(SegmentKind::Notice, format!("{error}\n")) }
                } else if !self.busy { self.composer.clear(); return Some(Action::Submit(input)); }
                else { self.push(SegmentKind::Notice, "A turn is running. Esc interrupts it.\n"); }
            }
            KeyCode::Backspace => { self.composer.pop(); }
            KeyCode::Char(c) if !key.modifiers.intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) => self.composer.push(c),
            KeyCode::Tab => self.thinking_visible = !self.thinking_visible,
            KeyCode::PageUp => self.scroll = self.scroll.saturating_add(10),
            KeyCode::PageDown => self.scroll = self.scroll.saturating_sub(10),
            KeyCode::End => self.scroll = 0,
            _ => {}
        }
        None
    }
}
