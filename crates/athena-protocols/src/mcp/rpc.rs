//! Bounded, cancellation-safe newline JSON-RPC framing shared by MCP and ACP.
use athena_contract::AthenaError;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

pub struct RpcReader<R> {
    reader: BufReader<R>,
    pending: Vec<u8>,
}

impl<R: AsyncRead + Unpin> RpcReader<R> {
    pub fn new(reader: R) -> Self {
        Self { reader: BufReader::new(reader), pending: Vec::new() }
    }

    /// Partial input belongs to the reader, so cancelling this future loses no bytes.
    pub async fn next(&mut self) -> Result<Option<Value>, AthenaError> {
        loop {
            let bytes = self.reader.fill_buf().await?;
            if bytes.is_empty() {
                if self.pending.is_empty() { return Ok(None); }
                return Err(AthenaError::Protocol("EOF inside JSON-RPC frame; newline required".into()));
            }
            let end = bytes.iter().position(|b| *b == b'\n');
            let count = end.map_or(bytes.len(), |i| i + 1);
            if self.pending.len() + count > MAX_FRAME_BYTES {
                return Err(AthenaError::Protocol("JSON-RPC frame exceeds 4 MiB".into()));
            }
            self.pending.extend_from_slice(&bytes[..count]);
            self.reader.consume(count);
            if end.is_some() {
                let frame = std::mem::take(&mut self.pending);
                if frame.iter().all(u8::is_ascii_whitespace) { continue; }
                return Ok(Some(serde_json::from_slice(&frame)?));
            }
        }
    }
}

pub async fn write<W: AsyncWrite + Unpin>(writer: &mut W, value: &Value) -> Result<(), AthenaError> {
    let mut bytes = serde_json::to_vec(value)?;
    if bytes.len() + 1 > MAX_FRAME_BYTES {
        return Err(AthenaError::Protocol("outgoing JSON-RPC frame exceeds 4 MiB".into()));
    }
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

pub fn success(id: Value, result: Value) -> Value { json!({"jsonrpc":"2.0","id":id,"result":result}) }
pub fn error(id: Value, code: i64, message: impl ToString) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message.to_string()}})
}
pub fn notification(method: &str, params: Value) -> Value {
    json!({"jsonrpc":"2.0","method":method,"params":params})
}

pub fn validate_request(message: &Value) -> bool {
    message.is_object() && message["jsonrpc"] == "2.0" && message["method"].is_string()
        && message.get("id").is_none_or(|id| id.is_null() || id.is_string() || id.is_number())
}
