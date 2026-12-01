//! Durable-clarification helpers shared by the Gateway, MCP, A2A, ACP and Cron
//! surfaces. A clarification answer is user data for the paused model call; it
//! is never an `ApprovalDecision` and never grants tool permission.
use athena_contract::{
    AthenaError, ClarificationAnswer, ClarificationContinuationStatus, ClarificationDisposition,
    ClarificationNotice, ClarificationQuestion, ClarificationResolution, ClarificationStatus,
    HarnessEvent, HarnessSession,
};
use serde_json::{json, Value};

/// The question a turn is blocked on: pending and waiting for an answer.
pub fn awaiting_answer(question: &ClarificationQuestion) -> bool {
    question.status == ClarificationStatus::Pending
        && question.continuation_status == ClarificationContinuationStatus::Waiting
}

/// The session's durable question when the session is blocked on it.
pub async fn pending_question(session: &dyn HarnessSession) -> Result<Option<ClarificationQuestion>, AthenaError> {
    let question = session.current_clarification().await?;
    Ok(question.filter(|q| q.session_id == session.session_id() && awaiting_answer(q)))
}

/// A clarification carried by a `Notice` event for `session_id`, if any.
pub fn notice_question(event: &HarnessEvent, session_id: &str) -> Option<ClarificationQuestion> {
    let HarnessEvent::Notice { session_id: event_session, message, .. } = event else { return None };
    if event_session != session_id { return None; }
    ClarificationNotice::from_notice(message).map(|notice| notice.question).filter(|q| q.session_id == session_id)
}

/// True when an accepted (or duplicate) answer left the question ready to continue.
pub fn ready_to_continue(resolution: &ClarificationResolution) -> bool {
    matches!(resolution.disposition, ClarificationDisposition::Accepted | ClarificationDisposition::Duplicate)
        && resolution.question.as_ref().is_some_and(|q| {
            q.status == ClarificationStatus::Answered && q.continuation_status == ClarificationContinuationStatus::Ready
        })
}

/// Reject a resolution that names another question or session.
pub fn check_identity(session_id: &str, question_id: &str, resolution: &ClarificationResolution) -> Result<(), AthenaError> {
    let matches = resolution.question_id == question_id
        && resolution.question.as_ref().is_none_or(|q| q.session_id == session_id && q.question_id == question_id);
    if matches { Ok(()) } else { Err(AthenaError::Protocol("clarification response identity mismatch".into())) }
}

/// Parse an answer from the structured contract form
/// (`{"type":"choice","choice_id":..}` / `{"type":"text","text":..}`) or the
/// shorthand `{"choiceId":..}`, `{"choice":..}`, `{"text":..}` objects.
pub fn parse_answer(value: &Value) -> Result<ClarificationAnswer, AthenaError> {
    if value.get("type").is_some() {
        return serde_json::from_value(value.clone())
            .map_err(|error| AthenaError::Protocol(format!("invalid clarification answer: {error}")));
    }
    let choice = ["choiceId", "choice_id", "choice"].iter().find_map(|key| value.get(*key).and_then(Value::as_str));
    let text = value.get("text").and_then(Value::as_str);
    match (choice, text) {
        (Some(choice), None) if !choice.trim().is_empty() => Ok(ClarificationAnswer::Choice { choice_id: choice.to_owned() }),
        (None, Some(text)) if !text.trim().is_empty() => Ok(ClarificationAnswer::Text { text: text.to_owned() }),
        _ => Err(AthenaError::Protocol("a clarification answer needs exactly one nonempty choice id or text".into())),
    }
}

/// Interpret a free-form reply (an A2A follow-up message): an exact choice id
/// or label selects that choice; anything else is free text.
pub fn answer_from_reply(question: &ClarificationQuestion, reply: &str) -> ClarificationAnswer {
    let reply = reply.trim();
    question
        .choices
        .iter()
        .find(|choice| choice.id.eq_ignore_ascii_case(reply) || choice.label.trim().eq_ignore_ascii_case(reply))
        .map(|choice| ClarificationAnswer::Choice { choice_id: choice.id.clone() })
        .unwrap_or_else(|| ClarificationAnswer::Text { text: reply.to_owned() })
}

/// Human-readable question text for channels without structured fields.
pub fn question_text(question: &ClarificationQuestion) -> String {
    let mut text = format!("Clarification required: {}", question.prompt);
    if !question.choices.is_empty() {
        text.push_str("\nChoices:");
        for choice in &question.choices {
            text.push_str(&format!("\n  {}: {}", choice.id, choice.label));
        }
    }
    if question.allow_free_text || question.choices.is_empty() {
        text.push_str("\nA free-text answer is accepted.");
    }
    text.push_str("\nAn answer does not grant tool permission.");
    text
}

/// Structured, camelCase view of a question for JSON protocol payloads.
pub fn question_json(question: &ClarificationQuestion) -> Value {
    json!({
        "questionId": question.question_id,
        "sessionId": question.session_id,
        "prompt": question.prompt,
        "choices": question.choices,
        "allowFreeText": question.allow_free_text,
        "blockedOperation": question.blocked_operation,
        "status": question.status,
        "continuationStatus": question.continuation_status,
        "answer": question.answer,
        "reason": question.reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::ClarificationChoice;

    fn question() -> ClarificationQuestion {
        ClarificationQuestion {
            question_id: "q1".into(),
            session_id: "s1".into(),
            raising_turn_id: "t1".into(),
            call_id: "c1".into(),
            prompt: "Which source?".into(),
            choices: vec![ClarificationChoice { id: "a".into(), label: "Source A".into() }],
            allow_free_text: true,
            blocked_operation: "read".into(),
            blocked_call_ids: vec![],
            status: ClarificationStatus::Pending,
            continuation_status: ClarificationContinuationStatus::Waiting,
            answer: None,
            reason: None,
        }
    }

    #[test]
    fn answers_parse_from_structured_and_shorthand_forms_and_replies() {
        assert_eq!(parse_answer(&json!({"type":"choice","choice_id":"a"})).unwrap(), ClarificationAnswer::Choice { choice_id: "a".into() });
        assert_eq!(parse_answer(&json!({"choiceId":"a"})).unwrap(), ClarificationAnswer::Choice { choice_id: "a".into() });
        assert_eq!(parse_answer(&json!({"text":"other"})).unwrap(), ClarificationAnswer::Text { text: "other".into() });
        assert!(parse_answer(&json!({"choiceId":"a","text":"both"})).is_err());
        assert!(parse_answer(&json!({"action":"allow_once"})).is_err(), "an approval decision is not an answer");
        let q = question();
        assert_eq!(answer_from_reply(&q, " source a "), ClarificationAnswer::Choice { choice_id: "a".into() });
        assert_eq!(answer_from_reply(&q, "A"), ClarificationAnswer::Choice { choice_id: "a".into() });
        assert_eq!(answer_from_reply(&q, "neither"), ClarificationAnswer::Text { text: "neither".into() });
        assert!(awaiting_answer(&q));
        assert!(question_text(&q).contains("a: Source A"));
    }
}
