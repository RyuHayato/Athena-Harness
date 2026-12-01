//! Durable questions share rendering across headless and terminal frontends.
use std::{collections::BTreeMap, sync::Arc};
use athena_contract::{ClarificationContinuationStatus as Continuation, ClarificationDisposition, ClarificationNotice, ClarificationQuestion, ClarificationResolution, ClarificationStatus, HarnessEvent, HarnessSession, TurnRole};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use crate::{commands::QuestionCommand, OutputFormat};

pub(crate) fn outstanding(question: &ClarificationQuestion) -> bool {
    !matches!(question.continuation_status, Continuation::Consumed | Continuation::Cancelled)
        && question.status != ClarificationStatus::Cancelled
}

pub(crate) fn render_question(question: &ClarificationQuestion) -> String {
    let state = serde_json::to_value(question.continuation_status).unwrap_or_default();
    let mut text = format!("Question {} [{}]\n{}\nBlocked operation: {}\nRaised by turn {} (call {}).\n", question.question_id, state.as_str().unwrap_or("unknown"), question.prompt, question.blocked_operation, question.raising_turn_id, question.call_id);
    for choice in &question.choices { text.push_str(&format!("  {}: {}\n", choice.id, choice.label)); }
    match question.continuation_status {
        Continuation::Waiting => {
            let argument = if question.choices.is_empty() { "--text <TEXT>" } else { "--choice <ID>" };
            text.push_str(&format!("Answer: athena questions --session {} answer {} {argument}", question.session_id, question.question_id));
            if question.allow_free_text && !question.choices.is_empty() { text.push_str(" (or --text <TEXT>)"); }
            text.push_str(". An answer does not grant tool permission.\n");
        }
        Continuation::Ready => text.push_str(&format!("Answer saved. Continue: athena questions --session {} continue {}\n", question.session_id, question.question_id)),
        Continuation::Running => text.push_str("Continuation is already running; do not start a replacement prompt.\n"),
        Continuation::NeedsReconciliation => text.push_str("Continuation needs reconciliation. An uncertain tool effect will not be retried automatically.\n"),
        Continuation::Consumed => text.push_str("Continuation already completed.\n"),
        Continuation::Cancelled => text.push_str("Question cancelled; dependent work will not continue.\n"),
    }
    if outstanding(question) { text.push_str(&format!("Cancel: athena questions --session {} cancel {}\n", question.session_id, question.question_id)); }
    if let Some(reason) = &question.reason { text.push_str(&format!("Reason: {reason}\n")); }
    crate::tui::strip_ansi_and_control(&text)
}

pub(crate) fn is_notice(message: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(message).ok().is_some_and(|v| v["type"] == ClarificationNotice::TYPE)
}

pub(crate) struct ClarificationView {
    session_id: String,
    raising_turns: BTreeMap<String, Vec<String>>,
    latest_assistant_turn: Option<String>,
    current: Option<ClarificationQuestion>,
}
impl ClarificationView {
    pub(crate) fn new(session_id: &str) -> Self { Self { session_id: session_id.into(), raising_turns: BTreeMap::new(), latest_assistant_turn: None, current: None } }
    pub(crate) fn current(&self) -> Option<&ClarificationQuestion> { self.current.as_ref() }
    pub(crate) fn hydrate(&mut self, question: Option<ClarificationQuestion>) -> anyhow::Result<()> {
        anyhow::ensure!(question.as_ref().is_none_or(|q| q.session_id == self.session_id), "clarification belongs to another session");
        self.current = question;
        self.raising_turns.clear();
        self.latest_assistant_turn = None;
        Ok(())
    }
    pub(crate) fn observe(&mut self, event: &HarnessEvent) -> Option<String> {
        if let HarnessEvent::TurnAppended { session_id, turn, .. } = event {
            if session_id == &self.session_id && turn.role == TurnRole::Assistant {
                self.latest_assistant_turn = Some(turn.id.clone());
                self.raising_turns.insert(turn.id.clone(), turn.blocks.iter().filter_map(|block| match block { athena_contract::ContentBlock::ToolUse { id, name, .. } if name == "request_clarification" => Some(id.clone()), _ => None }).collect());
            }
        }
        let HarnessEvent::Notice { session_id, message, .. } = event else { return None };
        if session_id != &self.session_id { return None; }
        let question = ClarificationNotice::from_notice(message)?.question;
        if question.session_id != self.session_id { return None; }
        let same_question = self.current.as_ref().is_some_and(|previous| previous.question_id == question.question_id && previous.raising_turn_id == question.raising_turn_id && previous.call_id == question.call_id);
        if !same_question && self.latest_assistant_turn.as_deref() != Some(question.raising_turn_id.as_str()) { return None; }
        if let Some(calls) = self.raising_turns.get(&question.raising_turn_id) {
            if !calls.contains(&question.call_id) { return None; }
        } else if !same_question { return None; }
        if let Some(previous) = &self.current {
            if previous.question_id == question.question_id {
                if previous == &question { return None; }
                if !outstanding(previous) && outstanding(&question) { return None; }
                if previous.status == ClarificationStatus::Answered && question.status == ClarificationStatus::Pending { return None; }
                if previous.continuation_status == Continuation::Running && matches!(question.continuation_status, Continuation::Ready | Continuation::Waiting) { return None; }
                if !same_question { return None; }
            } else if !self.raising_turns.contains_key(&question.raising_turn_id) { return None; }
        }
        let text = render_question(&question);
        self.current = Some(question);
        Some(text)
    }
}

pub(crate) fn resolution_text(resolution: &ClarificationResolution) -> String {
    let disposition = serde_json::to_value(resolution.disposition).unwrap_or_default();
    let mut text = format!("Question {}: {}.\n", resolution.question_id, disposition.as_str().unwrap_or("unknown"));
    if let Some(reason) = &resolution.reason { text.push_str(&format!("Reason: {reason}\n")); }
    if let Some(question) = &resolution.question { text.push_str(&render_question(question)); }
    crate::tui::strip_ansi_and_control(&text)
}

pub(crate) async fn run_command<W: AsyncWrite + Unpin, S: AsyncWrite + Unpin>(
    session: Arc<dyn HarnessSession>, command: QuestionCommand, format: OutputFormat, writer: &mut W, status: &mut S, auto_approve: bool,
) -> anyhow::Result<()> {
    let resolution = match command {
        QuestionCommand::Show => {
            let question = session.current_clarification().await?;
            anyhow::ensure!(question.as_ref().is_none_or(|q| q.session_id == session.session_id()), "clarification belongs to another session");
            if format == OutputFormat::Text {
                status.write_all(question.as_ref().map(render_question).unwrap_or_else(|| "No clarification recorded for this session.\n".into()).as_bytes()).await?;
            } else {
                writer.write_all(&serde_json::to_vec(&serde_json::json!({"type":"athena.clarification_state.v1","session_id":session.session_id(),"question":question}))?).await?;
                writer.write_all(b"\n").await?;
            }
            writer.flush().await?; status.flush().await?; return Ok(());
        }
        QuestionCommand::Answer { question_id, choice, text, no_continue } => {
            let answer = match (choice, text) {
                (Some(choice_id), None) => athena_contract::ClarificationAnswer::Choice { choice_id },
                (None, Some(text)) => athena_contract::ClarificationAnswer::Text { text },
                _ => anyhow::bail!("exactly one of --choice or --text is required"),
            };
            let resolution = session.answer_clarification(&question_id, answer).await?;
            validate_resolution(&session, &question_id, &resolution)?;
            let ready = matches!(resolution.disposition, ClarificationDisposition::Accepted | ClarificationDisposition::Duplicate)
                && resolution.question.as_ref().is_some_and(|q| q.status == ClarificationStatus::Answered && q.continuation_status == Continuation::Ready);
            if !no_continue && ready {
                let events = session.continue_clarification(&question_id).await?;
                return crate::consume_headless_stream(session, events, format, writer, status, auto_approve, Some(resolution)).await;
            }
            resolution
        }
        QuestionCommand::Continue { question_id } => {
            let events = session.continue_clarification(&question_id).await?;
            return crate::consume_headless_stream(session, events, format, writer, status, auto_approve, None).await;
        }
        QuestionCommand::Cancel { question_id } => {
            let resolution = session.cancel_clarification(&question_id).await?;
            validate_resolution(&session, &question_id, &resolution)?;
            resolution
        }
    };
    if format == OutputFormat::Text { status.write_all(resolution_text(&resolution).as_bytes()).await?; }
    else { writer.write_all(&serde_json::to_vec(&serde_json::json!({"type":"athena.clarification_resolution.v1","session_id":session.session_id(),"resolution":resolution}))?).await?; writer.write_all(b"\n").await?; }
    writer.flush().await?; status.flush().await?; Ok(())
}
fn validate_resolution(session: &Arc<dyn HarnessSession>, id: &str, resolution: &ClarificationResolution) -> anyhow::Result<()> {
    anyhow::ensure!(resolution.question_id == id && resolution.question.as_ref().is_none_or(|q| q.session_id == session.session_id() && q.question_id == id), "clarification response identity mismatch");
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
