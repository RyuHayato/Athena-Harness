//! Byte-oriented SSE framing: no UTF-8 conversion until a complete event exists.
use athena_contract::{AthenaError, DeltaStream, StreamDelta};
use bytes::Bytes;
use futures::{stream, StreamExt};
use serde_json::Value;
use std::collections::VecDeque;
use std::time::Duration;

const MAX_EVENT_BYTES: usize = 16 * 1024 * 1024;

/// Per-chunk idle bound. Active long-running reasoning streams keep flowing;
/// only a provider that stops sending data for this long aborts the stream.
const CHUNK_IDLE_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Default)]
pub struct SseDecoder {
    pending: Vec<u8>,
    data: Vec<u8>,
    skip_lf: bool,
    saw_line: bool,
}
impl SseDecoder {
    pub fn push(&mut self, chunk: Bytes) -> Result<Vec<String>, AthenaError> {
        self.pending.extend_from_slice(&chunk);
        let mut events = Vec::new();
        let mut consumed = 0;
        loop {
            if consumed == self.pending.len() {
                break;
            }
            if self.skip_lf {
                if self.pending[consumed] == b'\n' {
                    consumed += 1;
                }
                self.skip_lf = false;
            }
            let Some(end) = self.pending[consumed..]
                .iter()
                .position(|b| matches!(b, b'\n' | b'\r'))
            else {
                break;
            };
            let end = consumed + end;
            let line = self.pending[consumed..end].to_vec();
            self.skip_lf = self.pending[end] == b'\r';
            self.line(&line, &mut events)?;
            consumed = end + 1;
        }
        self.pending.drain(..consumed);
        if self.pending.len() + self.data.len() > MAX_EVENT_BYTES {
            return Err(AthenaError::Protocol("SSE event exceeded 16 MiB".into()));
        }
        Ok(events)
    }
    fn line(&mut self, line: &[u8], events: &mut Vec<String>) -> Result<(), AthenaError> {
        let line = if !self.saw_line {
            self.saw_line = true;
            line.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(line)
        } else {
            line
        };
        if line.is_empty() {
            if !self.data.is_empty() {
                self.data.pop();
                events.push(
                    String::from_utf8(std::mem::take(&mut self.data))
                        .map_err(|_| AthenaError::Protocol("invalid UTF-8 in SSE event".into()))?,
                );
            }
        } else if let Some(data) = line.strip_prefix(b"data:") {
            let data = data.strip_prefix(b" ").unwrap_or(data);
            self.data.extend_from_slice(data);
            self.data.push(b'\n');
            if self.data.len() > MAX_EVENT_BYTES {
                return Err(AthenaError::Protocol("SSE event exceeded 16 MiB".into()));
            }
        }
        Ok(())
    }
    pub fn finish(&mut self) -> Result<Vec<String>, AthenaError> {
        let mut events = Vec::new();
        let mut pending = std::mem::take(&mut self.pending);
        if pending.last() == Some(&b'\r') {
            pending.pop();
        }
        if !pending.is_empty() {
            self.line(&pending, &mut events)?;
        }
        self.line(b"", &mut events)?;
        Ok(events)
    }
}

pub fn json_stream<F>(response: reqwest::Response, parser: F) -> DeltaStream
where
    F: FnMut(Value) -> Result<Vec<StreamDelta>, AthenaError> + Send + 'static,
{
    let state = (
        response.bytes_stream().boxed(),
        SseDecoder::default(),
        parser,
        VecDeque::new(),
        false,
        false,
    );
    Box::pin(stream::unfold(
        state,
        |(mut source, mut decoder, mut parser, mut queue, mut done, mut terminal)| async move {
            loop {
                if let Some(item) = queue.pop_front() {
                    return Some((item, (source, decoder, parser, queue, done, terminal)));
                }
                if done {
                    return None;
                }
                let next = tokio::time::timeout(CHUNK_IDLE_TIMEOUT, source.next()).await;
                let frames = match next {
                    Err(_elapsed) => {
                        done = true;
                        Err(AthenaError::Provider {
                            provider: "sse-transport".into(),
                            status: None,
                            retry_after_secs: None,
                            message: "SSE stream idle timeout: no chunk arrived within 120s".into(),
                        })
                    }
                    Ok(Some(Ok(chunk))) => decoder.push(chunk),
                    Ok(Some(Err(_))) => {
                        done = true;
                        Err(AthenaError::Provider {
                            provider: "sse-transport".into(),
                            status: None,
                            retry_after_secs: None,
                            message: "SSE body transport interrupted".into(),
                        })
                    }
                    Ok(None) => {
                        done = true;
                        decoder.finish()
                    }
                };
                match frames {
                    Err(error) => {
                        done = true;
                        terminal = true;
                        queue.push_back(Err(error));
                    }
                    Ok(frames) => {
                        for frame in frames {
                            if frame == "[DONE]" {
                                done = true;
                                terminal = true;
                                continue;
                            }
                            let parsed =
                                serde_json::from_str::<Value>(&frame).map_err(AthenaError::from);
                            match parsed.and_then(&mut parser) {
                                Ok(events) => {
                                    terminal |= events.iter().any(|event| {
                                        matches!(event, StreamDelta::ResponseMeta { .. })
                                    });
                                    queue.extend(events.into_iter().map(Ok));
                                }
                                Err(error) => {
                                    queue.push_back(Err(error));
                                    done = true;
                                    terminal = true;
                                    break;
                                }
                            }
                        }
                    }
                }
                if done && !terminal {
                    queue.push_back(Err(AthenaError::Protocol(
                        "SSE ended before provider completion".into(),
                    )));
                    terminal = true;
                }
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_packet_split_preserves_unicode_and_multiline() {
        let raw = "event: ignored\r\n: heartbeat\r\ndata: {\"text\":\r\ndata: \"☃\"}\r\n\r\ndata: [DONE]\n\n";
        for split in 0..=raw.len() {
            let mut decoder = SseDecoder::default();
            let mut frames = decoder
                .push(Bytes::copy_from_slice(&raw.as_bytes()[..split]))
                .unwrap();
            frames.extend(
                decoder
                    .push(Bytes::copy_from_slice(&raw.as_bytes()[split..]))
                    .unwrap(),
            );
            frames.extend(decoder.finish().unwrap());
            assert_eq!(frames, vec!["{\"text\":\n\"☃\"}", "[DONE]"]);
        }
    }

    #[test]
    fn bom_and_bare_cr_lines_work_at_every_packet_split() {
        let raw = "\u{feff}data: one\r\rdata: two\r\n\r\n";
        for split in 0..=raw.len() {
            let mut decoder = SseDecoder::default();
            let mut frames = decoder
                .push(Bytes::copy_from_slice(&raw.as_bytes()[..split]))
                .unwrap();
            frames.extend(
                decoder
                    .push(Bytes::copy_from_slice(&raw.as_bytes()[split..]))
                    .unwrap(),
            );
            frames.extend(decoder.finish().unwrap());
            assert_eq!(frames, vec!["one", "two"], "split {split}");
        }
    }
}
