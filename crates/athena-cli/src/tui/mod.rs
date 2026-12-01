//! A 16ms render clock coalesces any number of independently received events.
pub mod cards;
pub mod picker;
pub mod state;
pub mod theme;
#[cfg(test)]
mod verification_tests;
#[cfg(test)]
mod research_tests;
#[cfg(test)]
mod clarification_tests;

use std::{io::{self, IsTerminal}, path::PathBuf, sync::{Arc, Once}, time::Duration};
use athena_contract::{ApprovalDecision, ClarificationAnswer, ClarificationContinuationStatus, ClarificationDisposition, CustomizationProvider, EventStream as HarnessEventStream, HarnessEvent, HarnessKernel, HarnessSession, MemoryQuery, TaskPhase};
use athena_protocols::AthenaProtocolHub;
use crossterm::{event::{DisableBracketedPaste, EnableBracketedPaste, Event, EventStream, KeyboardEnhancementFlags, PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags}, execute, terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen, supports_keyboard_enhancement}};
use futures::StreamExt;
use ratatui::{backend::CrosstermBackend, layout::{Constraint, Layout}, style::Style, text::{Line, Span}, widgets::{Block, Borders, Paragraph, Wrap}, Frame, Terminal};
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
        // Kitty keyboard protocol: probe support while raw mode is active and
        // push enhancement flags on capable terminals (Kitty, WezTerm,
        // Ghostty). Legacy terminals (Windows Console, tmux without
        // passthrough) reject the probe or the push, which must never fail
        // TUI entry — every error here is ignored on purpose.
        if supports_keyboard_enhancement().unwrap_or(false) {
            let _ = execute!(io::stdout(), PushKeyboardEnhancementFlags(
                KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES | KeyboardEnhancementFlags::REPORT_ALTERNATE_KEYS,
            ));
        }
        if let Err(error) = execute!(io::stdout(), EnterAlternateScreen, EnableBracketedPaste) { restore_terminal(); return Err(error.into()); }
        Ok(Self)
    }
}
fn restore_terminal() {
    let _ = disable_raw_mode();
    // Popped in its own execute! so a rejected pop cannot swallow the
    // alternate-screen teardown that must still run on legacy terminals.
    let _ = execute!(io::stdout(), DisableBracketedPaste, PopKeyboardEnhancementFlags);
    let _ = execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
}
impl Drop for TerminalGuard { fn drop(&mut self) { restore_terminal(); } }
enum Pump { Event(HarnessEvent), Done, Error(String) }
fn reduce_pump(state: &mut TuiState, current_generation: u64, generation: u64, message: Pump) -> bool {
    if generation != current_generation { return false; }
    match message {
        Pump::Event(event) => { state.reduce(event); false }
        Pump::Done => { state.busy = false; state.active_tool = None; state.dirty = true; true }
        Pump::Error(error) => { state.push(SegmentKind::Notice, format!("{error}\n")); state.busy = false; state.active_tool = None; true }
    }
}
struct ActiveTurn(Option<JoinHandle<()>>);
impl ActiveTurn { fn cancel(&mut self) { if let Some(task) = self.0.take() { task.abort(); } } }
impl Drop for ActiveTurn { fn drop(&mut self) { self.cancel(); } }
fn pump_stream(mut stream: HarnessEventStream, tx: mpsc::Sender<(u64, Pump)>, generation: u64) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(event) = stream.next().await {
            let message = match event { Ok(event) => Pump::Event(event), Err(error) => { let _ = tx.send((generation, Pump::Error(error.to_string()))).await; return; } };
            if tx.send((generation, message)).await.is_err() { return; }
        }
        let _ = tx.send((generation, Pump::Done)).await;
    })
}
async fn hydrate_question(state: &mut TuiState, session: &Arc<dyn HarnessSession>) -> anyhow::Result<()> {
    state.hydrate_clarification(None)?;
    state.hydrate_clarification(session.current_clarification().await?)
}
async fn answer_question(state: &mut TuiState, session: &Arc<dyn HarnessSession>, id: &str, answer: ClarificationAnswer) -> anyhow::Result<Option<HarnessEventStream>> {
    anyhow::ensure!(!state.busy, "wait for the current turn before answering a question");
    let resolution = session.answer_clarification(id, answer).await?;
    anyhow::ensure!(resolution.question_id == id && resolution.question.as_ref().is_none_or(|q| q.session_id == session.session_id() && q.question_id == id), "clarification response identity mismatch");
    let ready = matches!(resolution.disposition, ClarificationDisposition::Accepted | ClarificationDisposition::Duplicate)
        && resolution.question.as_ref().is_some_and(|q| q.status == athena_contract::ClarificationStatus::Answered && q.continuation_status == ClarificationContinuationStatus::Ready);
    state.push(SegmentKind::Notice, crate::clarification::resolution_text(&resolution));
    hydrate_question(state, session).await?;
    if ready { Ok(Some(session.continue_clarification(id).await?)) } else { Ok(None) }
}

pub async fn run(session: Arc<dyn HarnessSession>, kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>, cwd: PathBuf, worktree: Option<PathBuf>) -> anyhow::Result<()> {
    run_with_notice(session, kernel, protocols, cwd, worktree, None).await
}

pub async fn run_with_notice(mut session: Arc<dyn HarnessSession>, kernel: Arc<dyn HarnessKernel>, protocols: Arc<AthenaProtocolHub>, cwd: PathBuf, worktree: Option<PathBuf>, initial_notice: Option<String>) -> anyhow::Result<()> {
    anyhow::ensure!(session.execution_backend().kind != athena_contract::ExecutionBackendKind::Isolated, "isolated backend unavailable: TUI is unsupported; use headless mode");
    anyhow::ensure!(io::stdin().is_terminal() && io::stdout().is_terminal(), "interactive mode requires a terminal; use -p <PROMPT> for headless mode");
    let _guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    let cwd = session.workspace().unwrap_or(cwd);
    let mut state = TuiState::new(session.current_target(), cwd.clone(), worktree, session.session_id().into());
    state.theme = crate::config::AthenaConfig::load(&cwd).map(|config| config.theme).unwrap_or_else(|_| theme::DEFAULT_THEME.to_string());
    state.push(SegmentKind::Notice, "Athena · Enter sends · Alt+Enter/Ctrl+J newline · Tab thinking · PgUp/PgDn scroll · /help\n");
    if session.is_research() { state.push(SegmentKind::Notice, crate::RESEARCH_GUARANTEE); }
    if let Some(notice) = initial_notice {
        state.push(SegmentKind::Notice, format!("{notice}\n"));
    }
    hydrate_question(&mut state, &session).await?;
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
                if reduce_pump(&mut state, generation, id, message) { active.0 = None; }
            }
            event = input.next() => {
                let action = match event {
                    Some(Ok(Event::Key(key))) => state.handle_key(key),
                    Some(Ok(Event::Paste(text))) => { state.insert_str_at_cursor(&clean(&text)); None },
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
                            // Signal cooperative cancellation so any in-flight provider HTTP stream or tool call stops promptly.
                            let _ = session.cancel().await;
                            // Auto-deny every pending approval so background tool futures never hang.
                            deny_pending_approvals(&session, &mut state).await;
                            state.push(SegmentKind::Notice, "Turn interrupted.\n");
                        }
                        Action::Submit(prompt) => {
                            if state.current_clarification().is_some_and(crate::clarification::outstanding) {
                                state.push(SegmentKind::Notice, "Answer or cancel the outstanding question before submitting a new prompt.\n");
                                continue;
                            }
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
                        Action::AnswerQuestion(id, answer) => {
                            match answer_question(&mut state, &session, &id, answer).await {
                                Ok(Some(stream)) => { generation += 1; state.busy = true; active.0 = Some(pump_stream(stream, tx.clone(), generation)); }
                                Ok(None) => {}
                                Err(error) => state.push(SegmentKind::Notice, format!("{error}\n")),
                            }
                        }
                        Action::ContinueQuestion(id) => {
                            if state.busy { state.push(SegmentKind::Notice, "A turn is already running.\n"); continue; }
                            match session.continue_clarification(&id).await {
                                Ok(stream) => { generation += 1; state.busy = true; active.0 = Some(pump_stream(stream, tx.clone(), generation)); }
                                Err(error) => state.push(SegmentKind::Notice, format!("{error}\n")),
                            }
                        }
                        action => {
                            let previous = state.session_id.clone();
                            if let Err(error) = dispatch(action, &mut state, &mut session, &kernel, &protocols).await { state.push(SegmentKind::Notice, format!("{error}\n")); }
                            if state.session_id != previous { active.cancel(); generation += 1; state.busy = false; state.active_tool = None; }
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
fn adopt_workspace(state: &mut TuiState, session: &Arc<dyn HarnessSession>) {
    if let Some(cwd) = session.workspace() { state.cwd = cwd; }
    state.worktree = None;
    state.last_turn_id = None;
    state.checkpoint = None;
    state.checkpoints.clear();
    state.workspace_files = None;
    if session.is_research() { state.push(SegmentKind::Notice, crate::RESEARCH_GUARANTEE); }
}

async fn dispatch(action: Action, state: &mut TuiState, session: &mut Arc<dyn HarnessSession>, kernel: &Arc<dyn HarnessKernel>, protocols: &Arc<AthenaProtocolHub>) -> anyhow::Result<()> {
    anyhow::ensure!(session.execution_backend().kind != athena_contract::ExecutionBackendKind::Isolated, "isolated backend unavailable: TUI operations are unsupported; use headless execution commands");
    if session.is_research() && matches!(&action,
        Action::Undo | Action::Worktree(_) | Action::Export(_) | Action::Cron
        | Action::Memory(_) | Action::Verify | Action::Skills)
    {
        anyhow::bail!("research safety: this operation is unavailable; the inspected workspace is read-only");
    }
    let wave2_help = matches!(&action, Action::Help);
    match action {
        Action::Approve(id, decision) => { session.resolve_approval(&id, decision).await?; state.pending_approvals.retain(|request| request.id != id); }
        Action::Question => { hydrate_question(state, session).await?; if state.current_clarification().is_none() { state.push(SegmentKind::Notice, "No clarification recorded for this session.\n"); } }
        Action::CancelQuestion(id) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before cancelling a question");
            let resolution = session.cancel_clarification(&id).await?;
            anyhow::ensure!(resolution.question_id == id && resolution.question.as_ref().is_none_or(|q| q.session_id == session.session_id() && q.question_id == id), "clarification response identity mismatch");
            state.push(SegmentKind::Notice, crate::clarification::resolution_text(&resolution));
            hydrate_question(state, session).await?;
        }
        Action::Model(model) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before changing models");
            anyhow::ensure!(!state.current_clarification().is_some_and(crate::clarification::outstanding), "resolve the outstanding question before changing models");
            let mut target = crate::config::AthenaConfig::load(&state.cwd)?.target(Some(&model))?;
            target.reasoning_effort = state.target.reasoning_effort; target.service_tier = state.target.service_tier;
            session.switch_model(target.clone()).await?; state.target = target;
        }
        Action::Gear(effort, tier) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before changing gear");
            anyhow::ensure!(!state.current_clarification().is_some_and(crate::clarification::outstanding), "resolve the outstanding question before changing gear");
            let mut target = state.target.clone(); target.reasoning_effort = Some(crate::config::parse_effort(&effort)?);
            if let Some(tier) = tier { target.service_tier = Some(crate::config::parse_tier(&tier)?); }
            session.switch_model(target.clone()).await?; state.target = target;
        }
        Action::Undo => { anyhow::ensure!(!state.busy, "interrupt the current turn before undo"); let checkpoint = session.undo_last_turn().await?; state.clear_verification(); hydrate_question(state, session).await?; state.push(SegmentKind::Notice, format!("Restored checkpoint {checkpoint}\n")); }
        Action::Fork(turn) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before fork");
            let turn = if turn.is_empty() { state.last_turn_id.clone().ok_or_else(|| anyhow::anyhow!("no turn to fork; provide /fork <TURN_ID>"))? } else { turn };
            let id = session.fork_session(&turn).await?;
            let forked = kernel.resume_session(&id).await?;
            anyhow::ensure!(!session.is_research() || forked.is_research(), "research safety: fork did not preserve research policy");
            *session = forked;
            adopt_workspace(state, session);
            state.session_id = id; state.target = session.current_target(); state.pending_approvals.clear(); state.push(SegmentKind::Notice, "Switched to fork.\n");
            state.clear_verification();
            hydrate_question(state, session).await?;
        }
        Action::Resume(id) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before resuming another session");
            let resumed = kernel.resume_session(&id).await?;
            anyhow::ensure!(resumed.execution_backend().kind != athena_contract::ExecutionBackendKind::Isolated, "isolated backend unavailable: open this session in headless mode");
            anyhow::ensure!(!session.is_research() || resumed.is_research(), "research safety: cannot switch from research to an ordinary session; start a separate invocation");
            let turns = kernel.search_sessions("").await.ok()
                .and_then(|list| list.into_iter().find(|s| s.session_id == resumed.session_id()).map(|s| s.turn_count))
                .unwrap_or(0);
            *session = resumed;
            adopt_workspace(state, session);
            state.session_id = session.session_id().into();
            state.clear_verification();
            state.target = session.current_target();
            state.pending_approvals.clear();
            state.active_tool = None;
            state.push(SegmentKind::Notice, format!("Resumed session {} · model {} · {turns} turns in transcript history.\n", state.session_id, state.target.model_id));
            hydrate_question(state, session).await?;
        }
        Action::Worktree(name) => {
            anyhow::ensure!(!state.busy, "interrupt the current turn before creating a worktree");
            let path = crate::commands::create_worktree(&state.cwd, &name).await?;
            *session = kernel.create_session(path.clone(), state.target.clone()).await?;
            state.cwd = path.clone(); state.worktree = Some(path); state.session_id = session.session_id().into();
            state.clear_verification();
            state.pending_approvals.clear(); state.push(SegmentKind::Notice, "Started a session in an isolated worktree.\n");
            hydrate_question(state, session).await?;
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
            let trajectory = kernel.export_trajectory_redacted(&state.session_id, format).await?;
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
        Action::CompactTools => {
            state.tools_expanded = !state.tools_expanded;
            state.push(SegmentKind::Notice, if state.tools_expanded { "Tool cards expanded.\n" } else { "Tool cards folded to previews.\n" });
        }
        Action::Terminal => {
            let (width, height) = crossterm::terminal::size().unwrap_or((0, 0));
            let kitty = supports_keyboard_enhancement().unwrap_or(false);
            let truecolor = theme::color_supported() && theme::Theme::resolve(&state.theme).truecolor;
            state.push(SegmentKind::Notice, format!(
                "Terminal {}x{} · TrueColor {} · Kitty keyboard protocol {} · theme {} · card border {}\n",
                width, height,
                if truecolor { "on" } else { "off" },
                if kitty { "supported" } else { "unsupported" },
                state.theme,
                if theme::Theme::resolve(&state.theme).card_border == ratatui::symbols::border::ROUNDED { "rounded" } else { "sharp" },
            ));
        }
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
        Action::Theme(name) => {
            match name {
                Some(name) if theme::THEME_NAMES.contains(&name.as_str()) => {
                    state.theme = name.clone();
                    state.push(SegmentKind::Notice, format!("Theme set to {name}.\n"));
                }
                Some(name) => state.push(SegmentKind::Notice, format!(
                    "Unknown theme `{name}`. Available: {}\n",
                    theme::THEME_NAMES.join(", ")
                )),
                None => state.push(SegmentKind::Notice, format!(
                    "Themes: {} · current {} (usage: /theme <name>)\n",
                    theme::THEME_NAMES.join(", "), state.theme
                )),
            }
        }
        Action::Help => state.push(SegmentKind::Notice, "/model <profile|model> · /gear <effort> [tier] · /undo · /fork [turn] · /resume <id> · /worktree [name] · /approvals · /skills · /search <query> · /inspect · /checkpoint · /verify · /tools · /cache · /cost · /clear · /memory <query> · /bench · /theme [name] · /compact-tools · /terminal · /help · /quit · /exit\nEsc interrupt · y/Alt+y allow once · p/Alt+p allow prefix · n/Alt+n deny · Alt+Enter/Ctrl+J newline · Ctrl+U clear line · Ctrl+W delete word · Ctrl+O fold tool cards · Tab toggle thinking\n"),
        _ => {}
    }
    if wave2_help { state.push(SegmentKind::Notice, "/models · /swarm · /export <atropos|openhands|markdown> · /memory <query> · /bench · /cron · /gateway · /compact hint\n"); }
    if wave2_help { state.push(SegmentKind::Notice, "/question · /answer <QUESTION_ID> --choice <ID> | --text <TEXT> · /continue-question <QUESTION_ID> · /cancel-question <QUESTION_ID>\nAnswers select information; y/p/n remain tool permission decisions.\n"); }
    state.dirty = true; Ok(())
}
/// Strip complete ANSI escape sequences before dropping the remaining control
/// characters. `is_control()` alone would eat a bare `\x1b` and leave the rest
/// of a CSI/OSC sequence (`[31m`, `[2J`) as visible garbage — or worse, let a
/// crafted tool output repaint the terminal — so complete sequences are
/// consumed here: CSI `\x1b[ <params 0x30-0x3F> <intermediates 0x20-0x2F>
/// <final 0x40-0x7E>` and OSC `\x1b] ... (\x07 | \x1b\\)`. Newlines and tabs
/// survive; every other C0/C1 control character is dropped.
pub fn strip_ansi_and_control(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            match chars.peek() {
                Some('[') => {
                    chars.next();
                    // Consume parameter and intermediate bytes, then the final byte.
                    while let Some(&next) = chars.peek() {
                        let byte = next as u32;
                        chars.next();
                        if (0x40..=0x7e).contains(&byte) { break; }
                    }
                }
                Some(']') => {
                    chars.next();
                    // Consume until BEL or the two-byte string terminator ESC \.
                    while let Some(next) = chars.next() {
                        if next == '\x07' { break; }
                        if next == '\x1b' && chars.peek() == Some(&'\\') { chars.next(); break; }
                    }
                }
                _ => {}
            }
            continue;
        }
        if !c.is_control() || matches!(c, '\n' | '\t') { out.push(c); }
    }
    out
}
fn clean(text: &str) -> String { strip_ansi_and_control(text) }
pub fn render(frame: &mut Frame<'_>, state: &TuiState) {
    let active = theme::Theme::resolve(&state.theme);
    let palette = active.palette;
    let composer_height = (state.composer.lines().count() as u16).clamp(1, 7) + 2;
    let palette_rows = picker::palette_rows(state);
    let mut constraints = vec![
        Constraint::Length(4),
        Constraint::Min(1),
        Constraint::Length(if state.pending_approvals.is_empty() { 1 } else { 4 }),
    ];
    if let Some(rows) = &palette_rows {
        constraints.push(Constraint::Length(rows.len() as u16));
    }
    constraints.push(Constraint::Length(composer_height));
    let areas = Layout::vertical(constraints).split(frame.area());
    let composer_area = areas[areas.len() - 1];
    let effort = state.target.reasoning_effort.map(|v| v.as_api_str()).unwrap_or("default");
    let tier = state.target.service_tier.map(|v| v.as_api_str()).unwrap_or("default");
    // Structured 2-row instrument header: the engraved name plate on the left
    // with the live context-pressure gauge, cache hit rate, and cost on the
    // right; checkpoint/worktree status underneath.
    let busy_state = if state.busy { "running" } else { "ready" };
    let left = format!("ATHENA • {} • {effort}/{tier} • {busy_state}", state.target.model_id);
    let pressure = if state.target.max_context_tokens > 0 {
        state.input_tokens as f32 / state.target.max_context_tokens as f32
    } else {
        0.0
    };
    let pressure_pct = (pressure * 100.0).clamp(0.0, 100.0);
    let gauge = cards::gauge_bar(pressure, 10);
    let gauge_color = cards::gauge_color(pressure, &active);
    let right = format!("{:.0}% · CACHE {:.1}% · ${:.5}", pressure_pct, state.cache_hit_percent(), state.cost_usd);
    let full_right = format!("CTX {gauge} {right}");
    let header_pad = (areas[0].width as usize).saturating_sub(left.chars().count() + full_right.chars().count());
    let mut header_line = vec![
        Span::styled("ATHENA", Style::default().fg(palette.accent)),
        Span::styled(format!(" • {} • {effort}/{tier} • {busy_state}", state.target.model_id), Style::default().fg(palette.ink)),
    ];
    header_line.push(Span::styled(" ".repeat(header_pad), Style::default()));
    header_line.push(Span::styled("CTX ", Style::default().fg(palette.muted)));
    header_line.push(Span::styled(gauge, Style::default().fg(gauge_color)));
    header_line.push(Span::styled(format!(" {right}"), Style::default().fg(palette.muted)));
    let instruments = format!(
        "In {} · Out {} · Cached {} ({:.1}%) · ${:.5} saved ${:.5} · Approvals {} · verify {}",
        state.input_tokens, state.output_tokens, state.cached_tokens, state.cache_hit_percent(),
        state.cost_usd, state.estimated_savings_usd, state.pending_approvals.len(), state.verification_status,
    );
    let active_tool = state.active_tool.as_deref().unwrap_or("idle");
    let spinner = ["◐", "◓", "◑", "◒"][state.frames_drawn % 4];
    let checkpoint = state.checkpoints.last().map(|sha| sha.chars().take(8).collect::<String>()).unwrap_or_else(|| "none".into());
    let plate_footer = format!(
        "{}{}{} · tool {}{} · Checkpoints {} · latest {checkpoint}",
        clean(&state.cwd.display().to_string()),
        if state.worktree.is_some() { " [worktree]" } else { "" },
        if state.inspector_visible { " [inspector]" } else { "" },
        if state.active_tool.is_some() { spinner } else { "" },
        active_tool, state.checkpoints.len(),
    );
    let status_lines = vec![
        Line::from(header_line),
        Line::styled(instruments, Style::default().fg(palette.muted)),
        Line::styled(plate_footer, Style::default().fg(if state.verification_status.contains("failed") || state.verification_status.contains("blocked") { palette.error } else { palette.accent })),
    ];
    frame.render_widget(Paragraph::new(status_lines).wrap(Wrap { trim: false }), areas[0]);
    let width = areas[1].width.saturating_sub(2).max(1) as usize;
    let mut lines = Vec::new();
    for segment in &state.transcript {
        if segment.kind == SegmentKind::Thinking && !state.thinking_visible { lines.push(Line::styled("[thinking summary collapsed · Tab to expand]", Style::default().fg(palette.muted))); continue; }
        match segment.kind {
            SegmentKind::Tool => {
                if let Some(card) = cards::tool_card_lines(segment, &active, width, state.tools_expanded) { lines.extend(card); continue; }
            }
            SegmentKind::Diff => { lines.extend(cards::diff_lines(segment, &active)); continue; }
            _ => {}
        }
        for line in clean(&segment.text).lines() {
            let color = match segment.kind {
                SegmentKind::Thinking => palette.thinking, SegmentKind::User => palette.user, SegmentKind::Tool => palette.tool, SegmentKind::Notice => palette.accent,
                SegmentKind::Diff if line.starts_with('+') => palette.success, SegmentKind::Diff if line.starts_with('-') => palette.error, SegmentKind::Diff => palette.warning, SegmentKind::Text => palette.ink,
            };
            lines.push(Line::from(Span::styled(line.to_owned(), Style::default().fg(color))));
        }
    }
    let visible_height = areas[1].height.saturating_sub(2) as usize;
    let wrapped_height: usize = lines.iter().map(|line| (line.width().max(1) - 1) / width + 1).sum();
    let max_scroll = wrapped_height.saturating_sub(visible_height).min(u16::MAX as usize) as u16;
    state.max_scroll.set(Some(max_scroll));
    let offset = max_scroll.saturating_sub(state.scroll.min(max_scroll));
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }).scroll((offset, 0)).block(Block::default().borders(Borders::ALL).border_set(active.outer_border).border_style(Style::default().fg(palette.muted)).title("Transcript")), areas[1]);
    if let Some(approval) = state.pending_approvals.front() {
        frame.render_widget(Paragraph::new(format!("{}\n[y/Alt+y] Allow Once | [p/Alt+p] Allow Prefix | [n/Alt+n] Deny", clean(&approval.summary))).style(Style::default().fg(palette.warning)).block(Block::default().borders(Borders::ALL).border_set(active.card_border).border_style(Style::default().fg(palette.warning)).title("Permission")), areas[2]);
    } else {
        let hints = if picker::palette_rows(state).is_none() && state.composer.starts_with('/') {
            let prefix = state.composer.split_whitespace().next().unwrap_or("/"); SLASH_COMMANDS.iter().copied().filter(|c| c.starts_with(prefix)).collect::<Vec<_>>().join("  ")
        } else { "Enter send · Ctrl+J newline · / commands · Esc interrupt".into() };
        frame.render_widget(Paragraph::new(hints).style(Style::default().fg(palette.muted)), areas[2]);
    }
    if let Some(rows) = &palette_rows {
        let entries = rows.iter().map(|row| {
            if row.selected {
                Line::from(Span::styled(format!("▶ {}  {}", row.label, row.description), Style::default().fg(palette.accent)))
            } else {
                Line::from(Span::styled(format!("  {}  {}", row.label, row.description), Style::default().fg(palette.muted)))
            }
        }).collect::<Vec<_>>();
        frame.render_widget(Paragraph::new(entries), areas[areas.len() - 2]);
    }
    frame.render_widget(Paragraph::new(clean(&state.composer)).style(Style::default().fg(palette.ink)).wrap(Wrap { trim: false }).block(Block::default().borders(Borders::ALL).border_set(active.card_border).border_style(Style::default().fg(palette.muted)).title("Message")), composer_area);
    if let Some(position) = composer_cursor(state, composer_area) {
        frame.set_cursor_position(position);
    }
    if state.inspector_visible {
        use ratatui::widgets::Clear;
        let area = frame.area();
        let popup = ratatui::layout::Rect { x: area.x + area.width / 6, y: area.y + area.height / 6, width: area.width * 2 / 3, height: area.height * 2 / 3 };
        let checkpoints = state.checkpoints.iter().rev().take(8).map(|sha| format!("- {sha}\n")).collect::<String>();
        let checkpoints = if checkpoints.is_empty() { "(none)\n" } else { &checkpoints };
        let text = format!("Swarm & Checkpoints\nSession: {}\nModel: {}\nVerification: {}\nPending approvals: {}\nRecent checkpoints:\n{}", state.session_id, state.target.model_id, state.verification_status, state.pending_approvals.len(), checkpoints);
        frame.render_widget(Clear, popup);
        frame.render_widget(Paragraph::new(text).block(Block::default().borders(Borders::ALL).border_set(active.card_border).border_style(Style::default().fg(palette.muted)).title("Inspector · Ctrl+S / /swarm")).wrap(Wrap { trim: false }), popup);
    }
}

/// Visible terminal cursor cell inside the composer box, derived from
/// `cursor_from_end` and the display width of the text before the cursor
/// (so wide CJK/emoji scalars push the caret by the right number of cells).
fn composer_cursor(state: &TuiState, area: ratatui::layout::Rect) -> Option<ratatui::layout::Position> {
    let inner = ratatui::layout::Rect {
        x: area.x + 1,
        y: area.y + 1,
        width: area.width.saturating_sub(2),
        height: area.height.saturating_sub(2),
    };
    if inner.width == 0 || inner.height == 0 { return None; }
    let chars: Vec<char> = state.composer.chars().collect();
    let cursor = chars.len().saturating_sub(state.cursor_from_end.min(chars.len()));
    let before: String = chars[..cursor].iter().collect();
    let row = before.matches('\n').count();
    let line_start = before.rfind('\n').map_or(0, |i| i + 1);
    let column = ratatui::text::Line::raw(&before[line_start..]).width();
    Some(ratatui::layout::Position {
        x: inner.x + (column as u16).min(inner.width.saturating_sub(1)),
        y: inner.y + (row as u16).min(inner.height.saturating_sub(1)),
    })
}
