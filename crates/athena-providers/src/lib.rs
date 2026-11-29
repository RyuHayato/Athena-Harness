//! Multi-protocol LLM & CLI provider router (`athena-providers`).
//!
//! Exclusive write lease: **Agent 1**.
//! Keep `MultiProtocolRouter` and `MultiProtocolRouter::new_default()` intact
//! so `athena-app` links cleanly after parallel execution.

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CompactionResult, ContentBlock, DeltaStream, ModelInvocationRequest,
    ProviderAdapter, StreamDelta, WireProtocol,
};
use futures::stream;

pub struct MultiProtocolRouter;

impl MultiProtocolRouter {
    pub fn new_default() -> Self {
        Self
    }
}

#[async_trait]
impl ProviderAdapter for MultiProtocolRouter {
    fn wire_protocol(&self) -> WireProtocol {
        WireProtocol::OpenaiResponses
    }

    async fn stream(&self, _req: ModelInvocationRequest) -> Result<DeltaStream, AthenaError> {
        let items = vec![
            Ok(StreamDelta::TextDelta {
                delta: "Athena provider router stub ready.".to_string(),
            }),
            Ok(StreamDelta::ResponseMeta {
                response_id: Some("resp_stub".to_string()),
                stop_reason: "end_turn".to_string(),
            }),
        ];
        Ok(Box::pin(stream::iter(items)))
    }

    async fn compact(
        &self,
        _req: ModelInvocationRequest,
    ) -> Result<CompactionResult, AthenaError> {
        Ok(CompactionResult {
            compacted_block: ContentBlock::Compaction {
                payload: String::new(),
                signature: None,
            },
            replaced_turn_ids: Vec::new(),
            tokens_saved: 0,
        })
    }
}
