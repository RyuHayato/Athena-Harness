//! A 16ms render clock coalesces any number of independently received events.
pub mod state;

use std::{io::{self, IsTerminal}, path::PathBuf, sync::{Arc, Once}, time::Duration};
use athena_contract::{CustomizationProvider, HarnessEvent, HarnessKernel, HarnessSession, TaskPhase};
use athena_protocols::AthenaProtocolHub;
use crossterm::{event::{DisableBracketedPaste, EnableBracketedPaste, Event, EventStream}, execute, terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen}};
use futures::StreamExt;
use ratatui::{backend::CrosstermBackend, layout::{Constraint, Layout}, style::{Color, Style}, text::{Line, Span}, widgets::{Block, Borders, Paragraph, Wrap}, Frame, Terminal};
use state::{Action, SegmentKind, TuiState, SLASH_COMMANDS};
use tokio::{sync::mpsc, task::JoinHandle};

pub const FRAME_INTERVAL: Duration = Duration::from_millis(16);
struct TerminalGuard;
impl TerminalGuard {
    fn enter() -> anyhow::Result<Self> {
        static PANIC_HOOK: Once = Once::new();
        PANIC_HOOK.call_once(|| {
            let previous = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| { restore_terminal(); previous(info); }));
        });
        enable_raw_mode()?;
        if let Err(error) = execute!(io::stdout(), EnterAlternateScreen, EnableBracketedPaste) { restore_terminal(); return Err(error.into()); }
        Ok(Self)
    }
}
fn restore_terminal() { let _ = disable_raw_mode(); let _ = execute!(io::stdout(), DisableBracketedPaste, LeaveAlternateScreen, crossterm::cursor::Show); }
impl Drop for TerminalGuard { fn drop(&mut self) { restore_terminal(); } }
enum Pump { Event(HarnessEvent), Done, Error(String) }
struct ActiveTurn(Option<JoinHandle<()>>);
impl ActiveTurn { fn cancel(&mut self) { if let Some(task) = self.0.take() { task.abort(); } } }
impl Drop for ActiveTurn { fn drop(&mut self) { self.cancel(); } }

pub async fn run(mut session: Arc<dyn HarnessSession>, kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>, cwd: PathBuf, worktree: Option<PathBuf>) -> anyhow::Result<()> {
    anyhow::ensure!(io::stdin().is_terminal() && io::stdout().is_terminal(), "interactive mode requires a terminal; use -p <PROMPT> for headless mode");
    let _guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    let mut state = TuiState::new(session.current_target(), cwd, worktree, session.session_id().into());
    state.push(SegmentKind::Notice, "Athena · Enter sends · Alt+Enter/Ctrl+J newline · Tab thinking · PgUp/PgDn scroll · /help\n");
    let (tx, mut rx) = mpsc::channel::<(u64, Pump)>(1024);
    let mut input = EventStream::new();
    let mut ticks = tokio::time::interval(FRAME_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut active = ActiveTurn(None);
    let mut generation = 0u64;
    loop {
        tokio::select! {
            _ = ticks.tick() => {
                if state.dirty { terminal.draw(|frame| render(frame, &state))?; state.frame_rendered(); }
            }
            Some((id, message)) = rx.recv() => {
                if id == generation { match message {
                    Pump::Event(event) => state.reduce(event),
                    Pump::Done => { state.busy = false; state.dirty = true; active.0 = None; },
                    Pump::Error(error) => { state.push(SegmentKind::Notice, format!("{error}\n")); state.busy = false; active.0 = None; },
                } }
            }
            event = input.next() => {
                let action = match event {
                    Some(Ok(Event::Key(key))) => state.handle_key(key),
                    Some(Ok(Event::Paste(text))) => { state.composer.push_str(&clean(&text)); state.dirty = true; None },
                    Some(Ok(Event::Resize(_, _))) => { state.dirty = true; None },
                    Some(Ok(_)) => None,
                    Some(Err(error)) => return Err(error.into()),
                    None => break,
                };
                if let Some(action) = action {
                    match action {
                        Action::Exit => break,
                        Action::Interrupt => {
                            active.cancel(); generation += 1; state.busy = false;
                            state.push(SegmentKind::Notice, "Turn interrupted.\n");
                        }
                        Action::Submit(prompt) => {
                            generation += 1; state.busy = true;
                            let (session, tx, id) = (session.clone(), tx.clone(), generation);
                            active.0 = Some(tokio::spawn(async move {
                                let result = async {
                                    let mut stream = session.submit_prompt(prompt, TaskPhase::Implement).await?;
                                    while let Some(event) = stream.next().await {
                                        if tx.send((id, Pump::Event(event?))).await.is_err() { return Ok::<_, athena_contract::AthenaError>(()); }
                                    }
                                    Ok(())
                                }.await;
                                let message = match result { Ok(()) => Pump::Done, Err(error) => Pump::Error(error.to_string()) };
                                let _ = tx.send((id, message)).await;
                            }));
                        }
                        action => {
                            if let Err(error) = dispatch(action, &mut state, &mut session, &kernel, &protocols).await { state.push(SegmentKind::Notice, format!("{error}\n")); }
                        }
                    }
                }
            }
        }
    }
    active.cancel(); terminal.show_cursor()?; Ok(())
}
async fn dispatch(action: Action, state: &mut TuiState, session: &mut Arc<dyn HarnessSession>, kernel: &Arc<dyn HarnessKernel>, protocols: &Arc<AthenaProtocolHub>) -> anyhow::Result<()> {
    match action {
        Action::Approve(id, decision) => { session.resolve_approval(&id, decision).await?; state.pending_approvals.retain(|request| request.id != id); }
        Action::Model(model) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before changing models");
            let mut target = crate::config::AthenaConfig::load(&state.cwd)?.target(Some(&model))?;
            target.reasoning_effort = state.target.reasoning_effort; target.service_tier = state.target.service_tier;
            session.switch_model(target.clone()).await?; state.target = target;
        }
        Action::Gear(effort, tier) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before changing gear");
            let mut target = state.target.clone(); target.reasoning_effort = Some(crate::config::parse_effort(&effort)?);
            if let Some(tier) = tier { target.service_tier = Some(crate::config::parse_tier(&tier)?); }
            session.switch_model(target.clone()).await?; state.target = target;
        }
        Action::Undo => { anyhow::ensure!(!state.busy, "interrupt the current turn before undo"); let checkpoint = session.undo_last_turn().await?; state.push(SegmentKind::Notice, format!("Restored checkpoint {checkpoint}\n")); }
        Action::Fork(turn) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before fork");
            let turn = if turn.is_empty() { state.last_turn_id.clone().ok_or_else(|| anyhow::anyhow!("no turn to fork; provide /fork <TURN_ID>"))? } else { turn };
            let id = session.fork_session(&turn).await?; *session = kernel.resume_session(&id).await?;
            state.session_id = id; state.target = session.current_target(); state.pending_approvals.clear(); state.push(SegmentKind::Notice, "Switched to fork.\n");
        }
        Action::Worktree(name) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before creating a worktree");
            let path = crate::commands::create_worktree(&state.cwd, &name).await?;
            *session = kernel.create_session(path.clone(), state.target.clone()).await?;
            state.cwd = path.clone(); state.worktree = Some(path); state.session_id = session.session_id().into();
            state.pending_approvals.clear(); state.push(SegmentKind::Notice, "Started a session in an isolated worktree.\n");
        }
        Action::Approvals => {
            let approvals = state.pending_approvals.iter().map(|a| format!("{}: {}\n", a.id, a.summary)).collect::<String>();
            state.push(SegmentKind::Notice, if approvals.is_empty() { "No pending approvals.\n".into() } else { approvals });
        }
        Action::Skills => {
            let bundle = protocols.load_customizations(&state.cwd).await?;
            let skills = bundle.discovered_skills.into_iter().map(|skill| format!("{} — {}\n", skill.name, skill.description)).collect::<String>();
            state.push(SegmentKind::Notice, if skills.is_empty() { "No skills discovered.\n".into() } else { skills });
        }
        Action::Search(query) => {
            let results = kernel.search_sessions(&query).await?;
            let text = results.into_iter().map(|s| format!("{} {} ({})\n", s.session_id, s.title, s.cwd.display())).collect::<String>();
            state.push(SegmentKind::Notice, if text.is_empty() { "No matching sessions.\n".into() } else { text });
        }
        Action::Help => state.push(SegmentKind::Notice, "/model <profile|model> · /gear <effort> [tier] · /undo · /fork [turn] · /worktree [name] · /approvals · /skills · /search <query> · /help · /exit\nEsc interrupt · y allow once · p allow prefix · n deny · Alt+Enter/Ctrl+J newline · Tab toggle thinking\n"),
        _ => {}
    }
    state.dirty = true; Ok(())
}
fn clean(text: &str) -> String { text.chars().filter(|c| !c.is_control() || matches!(c, '\n' | '\t')).collect() }
pub fn render(frame: &mut Frame<'_>, state: &TuiState) {
    let composer_height = (state.composer.lines().count() as u16).clamp(1, 7) + 2;
    let areas = Layout::vertical([Constraint::Length(4), Constraint::Min(1), Constraint::Length(if state.pending_approvals.is_empty() { 1 } else { 4 }), Constraint::Length(composer_height)]).split(frame.area());
    let effort = state.target.reasoning_effort.map(|v| v.as_api_str()).unwrap_or("default");
    let tier = state.target.service_tier.map(|v| v.as_api_str()).unwrap_or("default");
    let status = format!("{} | effort {effort} | tier {tier} | {}\nIn {} · Out {} · Cached {} ({:.1}%) · ${:.5} · Approvals {}\n{}{}",
        state.target.model_id, if state.busy { "running" } else { "ready" }, state.input_tokens, state.output_tokens, state.cached_tokens, state.cache_hit_percent(), state.cost_usd, state.pending_approvals.len(),
        clean(&state.cwd.display().to_string()), if state.worktree.is_some() { " [worktree]" } else { "" });
    frame.render_widget(Paragraph::new(status).style(Style::default().fg(Color::Cyan)), areas[0]);
    let mut lines = Vec::new();
    for segment in &state.transcript {
        if segment.kind == SegmentKind::Thinking && !state.thinking_visible { lines.push(Line::styled("[thinking summary collapsed · Tab to expand]", Style::default().fg(Color::DarkGray))); continue; }
        for line in clean(&segment.text).lines() {
            let color = match segment.kind {
                SegmentKind::Thinking => Color::DarkGray, SegmentKind::User => Color::Cyan, SegmentKind::Tool => Color::Yellow, SegmentKind::Notice => Color::Magenta,
                SegmentKind::Diff if line.starts_with('+') => Color::Green, SegmentKind::Diff if line.starts_with('-') => Color::Red, SegmentKind::Diff => Color::Yellow, SegmentKind::Text => Color::White,
            };
            lines.push(Line::from(Span::styled(line.to_owned(), Style::default().fg(color))));
        }
    }
    let width = areas[1].width.saturating_sub(2).max(1) as usize;
    let visible_height = areas[1].height.saturating_sub(2) as usize;
    let wrapped_height: usize = lines.iter().map(|line| (line.width().max(1) - 1) / width + 1).sum();
    let offset = wrapped_height.saturating_sub(visible_height).saturating_sub(state.scroll as usize).min(u16::MAX as usize) as u16;
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }).scroll((offset, 0)).block(Block::default().borders(Borders::ALL).title("Transcript")), areas[1]);
    if let Some(approval) = state.pending_approvals.front() {
        frame.render_widget(Paragraph::new(format!("{}\n[y] Allow Once | [p] Allow Prefix | [n] Deny", clean(&approval.summary))).style(Style::default().fg(Color::Yellow)).block(Block::default().borders(Borders::ALL).title("Permission")), areas[2]);
    } else {
        let palette = if state.composer.starts_with('/') {
            let prefix = state.composer.split_whitespace().next().unwrap_or("/"); SLASH_COMMANDS.iter().copied().filter(|c| c.starts_with(prefix)).collect::<Vec<_>>().join("  ")
        } else { "Enter send · Ctrl+J newline · / commands · Esc interrupt".into() };
        frame.render_widget(Paragraph::new(palette).style(Style::default().fg(Color::DarkGray)), areas[2]);
    }
    frame.render_widget(Paragraph::new(clean(&state.composer)).wrap(Wrap { trim: false }).block(Block::default().borders(Borders::ALL).title("Message")), areas[3]);
}
