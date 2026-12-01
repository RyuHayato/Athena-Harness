use athena_contract::{ContentBlock, ConversationTurn, ToolOutput, TurnRole};
use athena_memory::CompletedToolExecution;
use serde_json::json;

/// Synthetic completed journal records for the observed-execution fixtures.
/// These are supplied separately from the conversation, as production runtime
/// evidence must be. The curator still checks role, chronology, task boundaries,
/// unique call IDs, result identity, and effective target arguments.
pub fn completed_executions(
    session_id: &str,
    turns: &[ConversationTurn],
) -> Vec<CompletedToolExecution> {
    let mut evidence = Vec::new();
    for turn in turns.iter().filter(|turn| turn.role == TurnRole::Assistant) {
        for block in &turn.blocks {
            let ContentBlock::ToolUse { id, name, args } = block else {
                continue;
            };
            let result = turns
                .iter()
                .filter(|turn| turn.role == TurnRole::Tool)
                .flat_map(|turn| &turn.blocks)
                .find_map(|block| match block {
                    ContentBlock::ToolResult {
                        tool_call_id,
                        tool_name,
                        content,
                        is_error,
                        ..
                    } if tool_call_id == id && tool_name == name => Some((content, *is_error)),
                    _ => None,
                });
            let Some((content, is_error)) = result else {
                continue;
            };
            evidence.push(CompletedToolExecution::new(
                session_id,
                &turn.id,
                id,
                name,
                args.clone(),
                ToolOutput {
                    output: content.clone(),
                    is_error,
                    metadata: if name == "shell" {
                        serde_json::from_value(json!({
                            "status": "exited",
                            "exit_code": if is_error { 7 } else { 0 },
                            "success": !is_error,
                            "timed_out": false,
                            "output_complete": true
                        }))
                        .unwrap()
                    } else {
                        Default::default()
                    },
                },
            ));
        }
    }
    evidence
}
