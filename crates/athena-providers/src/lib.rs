//! Streaming provider adapters, authenticated CLI bridges and pooled routing.
pub mod anthropic_messages;
pub mod cascade;
pub mod cli_bridge;
pub mod discovery;
pub mod health;
pub mod json_repair;
pub mod multimodal;
pub mod openai_compat;
pub mod openai_responses;
pub mod router;
pub mod sse;
pub mod transport;
pub mod vault;
pub use health::{CircuitState, HealthMatrix, HealthPolicy, ProviderHealthSnapshot};
pub use multimodal::{split_at_images, InlineImage, TextSegment};
pub use router::MultiProtocolRouter;
