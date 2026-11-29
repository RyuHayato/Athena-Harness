//! Streaming provider adapters, authenticated CLI bridges and pooled routing.
pub mod anthropic_messages;
pub mod cli_bridge;
pub mod openai_compat;
pub mod openai_responses;
pub mod router;
pub mod sse;
pub mod transport;
pub mod vault;
pub use router::MultiProtocolRouter;
