#[path = "../../athena-providers/tests/fixtures/history.rs"]
mod fixture;

use athena_context::{prefix_fingerprint, AthenaContextEngine};
use athena_contract::{CompactionResult, ContentBlock, ContextEngine, WireProtocol};
use serde_json::json;

#[test]
fn shared_long_history_compacts_restores_and_resumes_without_hiding_foreign_state() {
    for origin in [
        WireProtocol::OpenaiResponses,
        WireProtocol::AnthropicMessages,
    ] {
        let engine = AthenaContextEngine::new();
        let history = fixture::history();
        let first = engine.assemble_request(
            "shared-history",
            &fixture::target(origin),
            fixture::PROJECT,
            "",
            fixture::tools(),
            history.clone(),
            None,
        );
        assert!(
            matches!(&first.static_system_blocks[0], ContentBlock::Text {text, ..} if text == fixture::PROJECT)
        );
        assert_eq!(first.turns, history);
        assert!(engine.compaction_due("shared-history"));
        // Selecting only one result must archive its entire multi-call transaction.
        let opaque = match origin {
            WireProtocol::OpenaiResponses => ContentBlock::Compaction {
                payload: json!([{"type":"compaction","encrypted_content":fixture::SEAL}])
                    .to_string(),
                signature: None,
            },
            _ => ContentBlock::Compaction {
                payload: fixture::SUMMARY.into(),
                signature: Some(fixture::SIGNATURE.into()),
            },
        };
        let boundary = engine
            .apply_compaction(
                "shared-history",
                CompactionResult {
                    compacted_block: opaque.clone(),
                    replaced_turn_ids: vec!["early-results".into(), "history-0".into()],
                    tokens_saved: 100,
                },
            )
            .unwrap();
        let restored_engine = AthenaContextEngine::with_store(engine.context_store());
        let resumed = fixture::resumed(fixture::request(origin));
        for wire in [
            WireProtocol::OpenaiResponses,
            WireProtocol::AnthropicMessages,
            WireProtocol::OpenaiChatCompletions,
            WireProtocol::CliBridge,
        ] {
            let request = restored_engine.assemble_request(
                "shared-history",
                &fixture::target(wire),
                fixture::PROJECT,
                "",
                fixture::tools(),
                resumed.turns.clone(),
                Some("stale-anchor".into()),
            );
            let native = wire == origin;
            for id in ["early-assistant", "early-results", "history-0"] {
                assert_eq!(
                    request.turns.iter().any(|turn| turn.id == id),
                    !native,
                    "origin={origin:?}, target={wire:?}, id={id}"
                );
            }
            for id in [
                "project-pin",
                "recent-assistant",
                "recent-results",
                "resumed-user",
            ] {
                let original = resumed.turns.iter().find(|turn| turn.id == id).unwrap();
                let projected = request.turns.iter().find(|turn| turn.id == id).unwrap();
                assert_eq!(projected.blocks, original.blocks);
                assert_eq!(projected.pinned, original.pinned);
            }
            assert_eq!(
                request
                    .turns
                    .iter()
                    .find(|turn| turn.id == boundary.id)
                    .unwrap()
                    .blocks,
                vec![opaque.clone()]
            );
            let expected_prefix = athena_context::assembler::assemble_request(
                "shared-history",
                &fixture::target(wire),
                fixture::PROJECT,
                "",
                fixture::tools(),
                vec![],
                None,
            );
            assert_eq!(
                prefix_fingerprint(&expected_prefix),
                prefix_fingerprint(&request)
            );
            eprintln!(
                "PROMPT11_CONTEXT {}",
                json!({"origin":origin,"projected_wire":wire,"original_turns":history.len(),"resumed_turns":resumed.turns.len(),"projected_turns":request.turns.len(),"native_compaction":native,"prefix_unchanged":true,"paired_results_preserved":true})
            );
            let snapshot = restored_engine.session_snapshot("shared-history").unwrap();
            for original in &history {
                assert_eq!(
                    snapshot
                        .turns
                        .iter()
                        .find(|turn| turn.id == original.id)
                        .unwrap()
                        .blocks,
                    original.blocks
                );
            }
        }
    }
}

#[test]
fn readable_summaries_and_foreign_seals_never_hide_responses_history() {
    for block in [
        ContentBlock::Compaction {
            payload: fixture::SUMMARY.into(),
            signature: None,
        },
        ContentBlock::Compaction {
            payload: fixture::SUMMARY.into(),
            signature: Some(fixture::SIGNATURE.into()),
        },
        ContentBlock::EncryptedReasoning {
            encrypted_content: "anthropic_redacted:foreign-seal".into(),
        },
    ] {
        let engine = AthenaContextEngine::new();
        let target = fixture::target(WireProtocol::OpenaiResponses);
        let history = fixture::history();
        engine.assemble_request(
            "portable",
            &target,
            fixture::PROJECT,
            "",
            fixture::tools(),
            history.clone(),
            None,
        );
        let boundary = engine
            .apply_compaction(
                "portable",
                CompactionResult {
                    compacted_block: block.clone(),
                    replaced_turn_ids: vec!["early-results".into()],
                    tokens_saved: 100,
                },
            )
            .unwrap();
        let request = engine.assemble_request(
            "portable",
            &target,
            fixture::PROJECT,
            "",
            fixture::tools(),
            history,
            None,
        );
        for id in ["early-assistant", "early-results"] {
            assert!(
                request.turns.iter().any(|turn| turn.id == id),
                "portable state hid {id}: {block:?}"
            );
        }
        assert_eq!(
            request
                .turns
                .iter()
                .find(|turn| turn.id == boundary.id)
                .unwrap()
                .blocks,
            vec![block]
        );
    }
}
