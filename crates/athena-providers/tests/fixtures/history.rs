#![allow(dead_code)]

use athena_contract::{
    ContentBlock, ConversationTurn, ModelInvocationRequest, ModelTarget, ToolSchema, TurnRole,
    WireProtocol,
};
use chrono::{TimeZone, Utc};
use serde_json::json;

pub const PROJECT: &str = "Project instructions: keep UTF-8 output and run the requested checks.";
pub const PINNED: &str = "Pinned decision: preserve the original public entry points.";
pub const SIGNATURE: &str = "signature+/=fixture";
pub const THINKING: &str = "Compare both tool outcomes before continuing.";
pub const ENCRYPTED: &str = "encrypted+/=fixture";
pub const SEAL: &str = "compaction+/=fixture";
pub const SUMMARY: &str = "Compacted summary: preserve the pinned decision and the failed check.";
pub const RESUME: &str = "Resume after restoration and rerun the failed check.";

pub fn text(text: impl Into<String>) -> ContentBlock {
    ContentBlock::Text {
        text: text.into(),
        cache_control: None,
    }
}

pub fn turn(id: impl Into<String>, role: TurnRole, blocks: Vec<ContentBlock>) -> ConversationTurn {
    ConversationTurn {
        id: id.into(),
        parent_id: None,
        role,
        blocks,
        created_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

fn transaction(prefix: &str) -> Vec<ConversationTurn> {
    vec![
        turn(
            format!("{prefix}-assistant"),
            TurnRole::Assistant,
            vec![
                // Streaming may deliver the signature after the thinking text.
                ContentBlock::Thinking {
                    text: THINKING.into(),
                    signature: None,
                },
                ContentBlock::Thinking {
                    text: String::new(),
                    signature: Some(SIGNATURE.into()),
                },
                ContentBlock::EncryptedReasoning {
                    encrypted_content: ENCRYPTED.into(),
                },
                text(format!("{prefix}: inspect source and failing check")),
                ContentBlock::ToolUse {
                    id: format!("{prefix}-success"),
                    name: "lookup".into(),
                    args: json!({"path":"src/lib.rs"}),
                },
                ContentBlock::ToolUse {
                    id: format!("{prefix}-error"),
                    name: "lookup".into(),
                    args: json!({"path":"missing.rs"}),
                },
            ],
        ),
        turn(
            format!("{prefix}-results"),
            TurnRole::Tool,
            vec![
                ContentBlock::ToolResult {
                    tool_call_id: format!("{prefix}-success"),
                    tool_name: "lookup".into(),
                    content: format!("{prefix} successful source bytes"),
                    is_error: false,
                    cache_control: None,
                },
                ContentBlock::ToolResult {
                    tool_call_id: format!("{prefix}-error"),
                    tool_name: "lookup".into(),
                    content: format!("{prefix} failed check: missing file"),
                    is_error: true,
                    cache_control: None,
                },
            ],
        ),
        turn(
            format!("{prefix}-answer"),
            TurnRole::Assistant,
            vec![text(format!("{prefix}: check is still failing"))],
        ),
    ]
}

/// One fixture shared by production context and provider regression tests.
pub fn history() -> Vec<ConversationTurn> {
    let mut pinned = turn("project-pin", TurnRole::Developer, vec![text(PINNED)]);
    pinned.pinned = true;
    let mut turns = vec![
        pinned,
        turn(
            "task",
            TurnRole::User,
            vec![text("Inspect the implementation and check it.")],
        ),
    ];
    turns.extend(transaction("early"));
    turns.extend((0..54).map(|i| {
        turn(
            format!("history-{i}"),
            TurnRole::User,
            vec![text(format!("historical-detail-{i}-end"))],
        )
    }));
    turns.extend(transaction("recent"));
    turns.push(turn(
        "continue",
        TurnRole::User,
        vec![text("Continue with both results available.")],
    ));
    turns
}

pub fn target(wire: WireProtocol) -> ModelTarget {
    let mut target = ModelTarget::gpt_6_1_sol_default();
    target.wire_protocol = wire;
    target.max_context_tokens = 1_000_000;
    match wire {
        WireProtocol::OpenaiResponses => {}
        WireProtocol::AnthropicMessages => {
            target.provider_id = "anthropic".into();
            target.model_id = "claude-sonnet-fixture".into();
        }
        WireProtocol::OpenaiChatCompletions => {
            target.provider_id = "custom".into();
            target.model_id = "fixture-model".into();
        }
        WireProtocol::CliBridge => {
            target.provider_id = "codex".into();
            target.model_id = "fixture-model".into();
        }
    }
    target
}

pub fn tools() -> Vec<ToolSchema> {
    vec![ToolSchema {
        name: "lookup".into(),
        description: "Read one file".into(),
        input_schema: json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}),
        defer_loading: false,
        read_only: true,
    }]
}

pub fn request(wire: WireProtocol) -> ModelInvocationRequest {
    ModelInvocationRequest {
        research_mode: false,
        session_id: format!("history-{wire:?}"),
        target: target(wire),
        static_system_blocks: vec![text(PROJECT)],
        tools: tools(),
        turns: history(),
        previous_response_id: None,
        store: false,
    }
}

pub fn resumed(mut request: ModelInvocationRequest) -> ModelInvocationRequest {
    // Exercise the contract serialization used by persisted conversations.
    request = serde_json::from_slice(&serde_json::to_vec(&request).unwrap()).unwrap();
    request
        .turns
        .push(turn("resumed-user", TurnRole::User, vec![text(RESUME)]));
    request
}
