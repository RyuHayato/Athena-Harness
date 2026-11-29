//! A 16ms render clock coalesces any number of independently received events.
pub mod state;

use std::{io::{self, IsTerminal}, path::PathBuf, sync::{Arc, Once}, time::Duration};
use athena_contract::{ApprovalDecision, CustomizationProvider, HarnessEvent, HarnessKernel, HarnessSession, MemoryQuery, TaskPhase};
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

pub async fn run(session: Arc<dyn HarnessSession>, kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>, cwd: PathBuf, worktree: Option<PathBuf>) -> anyhow::Result<()> {
    run_with_notice(session, kernel, protocols, cwd, worktree, None).await
}

pub async fn run_with_notice(mut session: Arc<dyn HarnessSession>, kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>, cwd: PathBuf, worktree: Option<PathBuf>, initial_notice: Option<String>) -> anyhow::Result<()> {
    anyhow::ensure!(io::stdin().is_terminal() && io::stdout().is_terminal(), "interactive mode requires a terminal; use -p <PROMPT> for headless mode");
    let _guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    let mut state = TuiState::new(session.current_target(), cwd, worktree, session.session_id().into());
    state.push(SegmentKind::Notice, "Athena · Enter sends · Alt+Enter/Ctrl+J newline · Tab thinking · PgUp/PgDn scroll · /help\n");
    if let Some(notice) = initial_notice {
        state.push(SegmentKind::Notice, format!("{notice}\n"));
    }
    let (tx, mut rx) = mpsc::channel::<(u64, Pump)>(1024);
    let mut input = EventStream::new();
    let mut ticks = tokio::time::interval(FRAME_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut active = ActiveTurn(None);
    let mut generation = 0u64;
    loop {
        tokio::select! {
            _ = ticks.tick() => {
                if state.dirty || state.active_tool.is_some() { terminal.draw(|frame| render(frame, &state))?; state.frame_rendered(); }
            }
            Some((id, message)) = rx.recv() => {
                if id == generation { match message {
                    Pump::Event(event) => state.reduce(event),
                    Pump::Done => { state.busy = false; state.active_tool = None; state.dirty = true; active.0 = None; },
                    Pump::Error(error) => { state.push(SegmentKind::Notice, format!("{error}\n")); state.busy = false; state.active_tool = None; active.0 = None; },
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
                            active.cancel();
                            generation += 1;
                            state.busy = false;
                            state.active_tool = None;
                            // Auto-deny every pending approval so background tool futures never hang.
                            deny_pending_approvals(&session, &mut state).await;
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

/// Deny every queued approval on the live session and clear the queue, so an
/// interrupted turn never leaves a tool future blocked on a decision forever.
pub async fn deny_pending_approvals(session: &Arc<dyn HarnessSession>, state: &mut TuiState) {
    let pending: Vec<_> = state.pending_approvals.drain(..).collect();
    for request in pending {
        let _ = session.resolve_approval(&request.id, ApprovalDecision::Deny {
            feedback: Some("turn interrupted by user".into()),
        }).await;
    }
}
async fn dispatch(action: Action, state: &mut TuiState, session: &mut Arc<dyn HarnessSession>, kernel: &Arc<dyn HarnessKernel>, protocols: &Arc<AthenaProtocolHub>) -> anyhow::Result<()> {
    let wave2_help = matches!(&action, Action::Help);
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
        Action::Resume(id) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before resuming another session");
            let resumed = kernel.resume_session(&id).await?;
            let turns = kernel.search_sessions("").await.ok()
                .and_then(|list| list.into_iter().find(|s| s.session_id == resumed.session_id()).map(|s| s.turn_count))
                .unwrap_or(0);
            *session = resumed;
            state.session_id = session.session_id().into();
            state.target = session.current_target();
            state.pending_approvals.clear();
            state.active_tool = None;
            state.push(SegmentKind::Notice, format!("Resumed session {} · model {} · {turns} turns in transcript history.\n", state.session_id, state.target.model_id));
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
        Action::Inspector => {
            state.inspector_visible = !state.inspector_visible;
            state.push(SegmentKind::Notice, if state.inspector_visible { "Inspector opened.\n" } else { "Inspector closed.\n" });
        }
        Action::Swarm => {
            state.inspector_visible = true;
            state.push(SegmentKind::Notice, "Swarm inspector opened. Use `athena swarm --spec-file <JSON>` for structured fan-out.\n");
        }
        Action::Models => {
            let config = crate::config::AthenaConfig::load(&state.cwd)?;
            let details = config.profiles.iter().map(|(name, profile)| format!("{name}: {} / {} ({:?})\n", profile.provider, profile.model, profile.protocol)).collect::<String>();
            state.push(SegmentKind::Notice, if details.is_empty() { "No configured profiles.\n".into() } else { details });
        }
        Action::Export(format) => {
            let (format, extension) = match format.as_str() {
                "atropos" | "atropos_jsonl" => (athena_contract::TrajectoryFormat::AtroposJsonl, "jsonl"),
                "openhands" | "openhands_jsonl" => (athena_contract::TrajectoryFormat::OpenhandsJsonl, "jsonl"),
                "markdown" => (athena_contract::TrajectoryFormat::Markdown, "md"),
                _ => anyhow::bail!("format must be atropos, openhands, or markdown"),
            };
            let trajectory = kernel.export_trajectory(&state.session_id, format).await?;
            let directory = state.cwd.join(".agents/exports");
            std::fs::create_dir_all(&directory)?;
            let file_id: String = state.session_id.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') { c } else { '_' }).collect();
            let path = directory.join(format!("{}.{}", file_id, extension));
            std::fs::write(&path, trajectory.as_bytes())?;
            state.push(SegmentKind::Notice, format!("Exported {} bytes to {}.\n", trajectory.len(), path.display()));
        }
        Action::Cron => {
            let store = athena_protocols::cron::CronStore::at_workspace(&state.cwd);
            let jobs = store.list().await?;
            let listing = jobs.iter().map(|job| format!("{} {} [{}] {}\n", job.id, job.name, job.cron, if job.enabled { "enabled" } else { "disabled" })).collect::<String>();
            state.push(SegmentKind::Notice, if listing.is_empty() { "No scheduled jobs. Use `athena cron add` to create one.\n".into() } else { listing });
        }
        Action::Gateway => state.push(SegmentKind::Notice, "Gateway control plane: `athena gateway serve --bind 127.0.0.1:7878`; set ATHENA_GATEWAY_TOKEN for bearer authentication.\n"),
        Action::Memory(query) => {
            let engine = kernel.memory_engine().ok_or_else(|| anyhow::anyhow!("memory engine not configured; open the kernel with .with_memory(..)"))?;
            let query = MemoryQuery { query, workspace: Some(state.cwd.clone()), category: None, limit: 8 };
            let results = engine.recall(&query).await?;
            let listing = results.iter()
                .map(|entry| format!("[{}] {} — {}\n", crate::commands::category_slug(entry.category), entry.key, entry.content.lines().next().unwrap_or_default()))
                .collect::<String>();
            state.push(SegmentKind::Notice, if listing.is_empty() { "No memories matched.\n".into() } else { listing });
        }
        Action::Bench => state.push(SegmentKind::Notice, "Benchmarks: `athena bench --suite <JSON> --k 1 --max-concurrency 4` renders pass@1 / pass@k / pass^k (JSON via --output-format json). The gateway serves POST /v1/bench + GET /dashboard, and MCP exposes athena_run_benchmark.\n"),
        Action::Compact => state.push(SegmentKind::Notice, "Compaction is managed by the active model context engine when context pressure requires it.\n"),
        Action::Checkpoint => {
            state.push(SegmentKind::Notice, state.checkpoint.as_deref().map_or("No checkpoint has been created yet.\n".into(), |sha| format!("Checkpoint {sha}\n")));
        }
        Action::Verify => {
            state.verification_status = "requested".into();
            state.push(SegmentKind::Notice, "Verification requested; the active session will report its gate result.\n");
        }
        Action::Tools => {
            state.push(SegmentKind::Notice, state.active_tool.as_deref().map_or("No active tool call.\n".into(), |tool| format!("Active tool: {tool}\n")));
        }
        Action::Cache => {
            state.push(SegmentKind::Notice, format!("Cache hit {:.1}% · estimated savings ${:.5}\n", state.cache_hit_percent(), state.estimated_savings_usd));
        }
        Action::Clear => {
            state.transcript.clear();
            state.scroll = 0;
            state.push(SegmentKind::Notice, "Transcript cleared.\n");
        }
        Action::Cost => {
            state.push(SegmentKind::Notice, format!(
                "Session usage · In {} · Out {} · Cached {} ({:.1}%) · Cost ${:.5} · Saved ${:.5}\n",
                state.input_tokens, state.output_tokens, state.cached_tokens,
                state.cache_hit_percent(), state.cost_usd, state.estimated_savings_usd,
            ));
        }
        Action::Help => state.push(SegmentKind::Notice, "/model <profile|model> · /gear <effort> [tier] · /undo · /fork [turn] · /resume <id> · /worktree [name] · /approvals · /skills · /search <query> · /inspect · /checkpoint · /verify · /tools · /cache · /cost · /clear · /memory <query> · /bench · /help · /quit · /exit\nEsc interrupt · y/Alt+y allow once · p/Alt+p allow prefix · n/Alt+n deny · Alt+Enter/Ctrl+J newline · Ctrl+U clear line · Ctrl+W delete word · Tab toggle thinking\n"),
        _ => {}
    }
    if wave2_help { state.push(SegmentKind::Notice, "/models · /swarm · /export <atropos|openhands|markdown> · /memory <query> · /bench · /cron · /gateway · /compact hint\n"); }
    state.dirty = true; Ok(())
}
fn clean(text: &str) -> String { text.chars().filter(|c| !c.is_control() || matches!(c, '\n' | '\t')).collect() }
pub fn render(frame: &mut Frame<'_>, state: &TuiState) {
    let composer_height = (state.composer.lines().count() as u16).clamp(1, 7) + 2;
    let areas = Layout::vertical([Constraint::Length(4), Constraint::Min(1), Constraint::Length(if state.pending_approvals.is_empty() { 1 } else { 4 }), Constraint::Length(composer_height)]).split(frame.area());
    let effort = state.target.reasoning_effort.map(|v| v.as_api_str()).unwrap_or("default");
    let tier = state.target.service_tier.map(|v| v.as_api_str()).unwrap_or("default");
    let status = format!("{} | effort {effort} | tier {tier} | {} | verify {}\nIn {} · Out {} · Cached {} ({:.1}%) · ${:.5} saved ${:.5} · Approvals {}\n{}{}{}",
        state.target.model_id, if state.busy { "running" } else { "ready" }, state.verification_status,
        state.input_tokens, state.output_tokens, state.cached_tokens, state.cache_hit_percent(), state.cost_usd, state.estimated_savings_usd, state.pending_approvals.len(),
        clean(&state.cwd.display().to_string()), if state.worktree.is_some() { " [worktree]" } else { "" }, if state.inspector_visible { " [inspector]" } else { "" });
    let active_tool = state.active_tool.as_deref().unwrap_or("idle");
    let spinner = ["◐", "◓", "◑", "◒"][state.frames_drawn % 4];
    let checkpoint = state.checkpoints.last().map(|sha| sha.chars().take(8).collect::<String>()).unwrap_or_else(|| "none".into());
    let status = format!("{status} | tool {}{active_tool} | Checkpoints {} | latest {checkpoint}", if state.active_tool.is_some() { spinner } else { "" }, state.checkpoints.len());
    let status_color = if state.verification_status == "failed" { Color::Red } else { Color::Cyan };
    frame.render_widget(Paragraph::new(status).style(Style::default().fg(status_color)), areas[0]);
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
    let max_scroll = wrapped_height.saturating_sub(visible_height).min(u16::MAX as usize) as u16;
    state.max_scroll.set(Some(max_scroll));
    let offset = max_scroll.saturating_sub(state.scroll.min(max_scroll));
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }).scroll((offset, 0)).block(Block::default().borders(Borders::ALL).title("Transcript")), areas[1]);
    if let Some(approval) = state.pending_approvals.front() {
        frame.render_widget(Paragraph::new(format!("{}\n[y/Alt+y] Allow Once | [p/Alt+p] Allow Prefix | [n/Alt+n] Deny", clean(&approval.summary))).style(Style::default().fg(Color::Yellow)).block(Block::default().borders(Borders::ALL).title("Permission")), areas[2]);
    } else {
        let palette = if state.composer.starts_with('/') {
            let prefix = state.composer.split_whitespace().next().unwrap_or("/"); SLASH_COMMANDS.iter().copied().filter(|c| c.starts_with(prefix)).collect::<Vec<_>>().join("  ")
        } else { "Enter send · Ctrl+J newline · / commands · Esc interrupt".into() };
        frame.render_widget(Paragraph::new(palette).style(Style::default().fg(Color::DarkGray)), areas[2]);
    }
    frame.render_widget(Paragraph::new(clean(&state.composer)).wrap(Wrap { trim: false }).block(Block::default().borders(Borders::ALL).title("Message")), areas[3]);
    if state.inspector_visible {
        use ratatui::widgets::Clear;
        let area = frame.area();
        let popup = ratatui::layout::Rect { x: area.x + area.width / 6, y: area.y + area.height / 6, width: area.width * 2 / 3, height: area.height * 2 / 3 };
        let checkpoints = state.checkpoints.iter().rev().take(8).map(|sha| format!("- {sha}\n")).collect::<String>();
        let checkpoints = if checkpoints.is_empty() { "(none)\n" } else { &checkpoints };
        let text = format!("Swarm & Checkpoints\nSession: {}\nModel: {}\nVerification: {}\nPending approvals: {}\nRecent checkpoints:\n{}", state.session_id, state.target.model_id, state.verification_status, state.pending_approvals.len(), checkpoints);
        frame.render_widget(Clear, popup);
        frame.render_widget(Paragraph::new(text).block(Block::default().borders(Borders::ALL).title("Inspector · Ctrl+S / /swarm")).wrap(Wrap { trim: false }), popup);
    }
}
