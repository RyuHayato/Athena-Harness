//! Inline multimodal asset extraction from ordinary text blocks.
//!
//! Recognizes two explicit, unambiguous spellings inside
//! `ContentBlock::Text` payloads and never rewrites anything else:
//!
//! 1. Inline data URIs: `data:image/<media_type>;base64,<data>`
//! 2. Structured attachment tags: `<attachment media_type="image/png"
//!    data="BASE64"/>` (self-closing or paired with `</attachment>`)
//!
//! Ordinary text is preserved byte-for-byte; only the exact recognized
//! markers are lifted into native provider image blocks.

/// A base64-encoded inline image recognized inside a text block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineImage {
    /// Normalized (lowercase) MIME type, always starting with `image/`.
    pub media_type: String,
    /// Raw base64 payload without the `data:` URI prefix.
    pub data_base64: String,
}

/// One projection segment of an original text payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextSegment {
    /// Verbatim span of the original text.
    Text(String),
    Image(InlineImage),
}

const DATA_URI_PREFIX: &str = "data:image/";
const ATTACHMENT_TAG: &str = "<attachment";
const BASE64_SEPARATOR: &str = ";base64,";
const CLOSE_TAG: &str = "</attachment>";

fn is_base64_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'+' || byte == b'/' || byte == b'='
}

fn is_subtype_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'+' || byte == b'-'
}

/// Split a text payload into verbatim text spans and recognized inline
/// images. Adjacent text spans are merged, empty spans dropped, and
/// malformed or non-image markers stay inside ordinary text untouched.
pub fn split_at_images(text: &str) -> Vec<TextSegment> {
    let mut segments: Vec<TextSegment> = Vec::new();
    let mut pending = String::new();
    let mut cursor = 0usize;
    while let Some((start, end, image)) = next_image(text, cursor) {
        pending.push_str(&text[cursor..start]);
        if !pending.is_empty() {
            segments.push(TextSegment::Text(std::mem::take(&mut pending)));
        }
        segments.push(TextSegment::Image(image));
        cursor = end;
    }
    pending.push_str(&text[cursor..]);
    if !pending.is_empty() {
        segments.push(TextSegment::Text(pending));
    }
    segments
}

/// True when a projection carries no image at all, meaning callers must
/// emit the original text unchanged (byte-identical single block).
pub fn is_plain_text(segments: &[TextSegment]) -> bool {
    segments
        .iter()
        .all(|segment| matches!(segment, TextSegment::Text(_)))
}

/// Find the earliest valid image marker at or after `from`, returning its
/// inclusive start, exclusive end, and parsed image. Malformed candidates
/// are skipped past, never shadowing later valid markers.
fn next_image(text: &str, from: usize) -> Option<(usize, usize, InlineImage)> {
    let mut cursor = from;
    while cursor < text.len() {
        let data_at = text[cursor..]
            .find(DATA_URI_PREFIX)
            .map(|at| cursor + at);
        let attach_at = text[cursor..].find(ATTACHMENT_TAG).map(|at| cursor + at);
        let start = match (data_at, attach_at) {
            (Some(data), Some(attach)) => data.min(attach),
            (Some(data), None) => data,
            (None, Some(attach)) => attach,
            (None, None) => return None,
        };
        if text[start..].starts_with(DATA_URI_PREFIX) {
            if let Some((end, image)) = parse_data_uri(text, start) {
                return Some((start, end, image));
            }
            cursor = start + DATA_URI_PREFIX.len();
        } else {
            if let Some((end, image)) = parse_attachment_tag(text, start) {
                return Some((start, end, image));
            }
            cursor = start + ATTACHMENT_TAG.len();
        }
    }
    None
}

fn parse_data_uri(text: &str, start: usize) -> Option<(usize, InlineImage)> {
    let rest = &text[start + DATA_URI_PREFIX.len()..];
    let bytes = rest.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() && is_subtype_char(bytes[index]) {
        index += 1;
    }
    if index == 0 {
        return None;
    }
    let subtype = &rest[..index];
    let separator = rest[index..].strip_prefix(BASE64_SEPARATOR)?;
    let mut data_end = 0usize;
    for (offset, byte) in separator.as_bytes().iter().enumerate() {
        if is_base64_char(*byte) {
            data_end = offset + 1;
        } else {
            break;
        }
    }
    if data_end == 0 {
        return None;
    }
    let end = start + DATA_URI_PREFIX.len() + index + BASE64_SEPARATOR.len() + data_end;
    Some((
        end,
        InlineImage {
            media_type: format!("image/{}", subtype.to_ascii_lowercase()),
            data_base64: separator[..data_end].to_owned(),
        },
    ))
}

fn parse_attachment_tag(text: &str, start: usize) -> Option<(usize, InlineImage)> {
    let rest = &text[start + ATTACHMENT_TAG.len()..];
    let close_rel = rest.find('>')?;
    let attributes = &rest[..close_rel];
    let media_type = attribute_value(attributes, "media_type")?
        .to_ascii_lowercase();
    let data_base64 = attribute_value(attributes, "data")?;
    if !media_type.starts_with("image/") || data_base64.is_empty() {
        return None;
    }
    let tag_start = start + ATTACHMENT_TAG.len();
    if close_rel > 0 && rest.as_bytes()[close_rel - 1] == b'/' {
        return Some((
            tag_start + close_rel + 1,
            InlineImage {
                media_type,
                data_base64,
            },
        ));
    }
    // Paired form: require the matching close tag, without nested opens.
    let body_start = tag_start + close_rel + 1;
    let end_rel = text[body_start..].find(CLOSE_TAG)?;
    let body = &text[body_start..body_start + end_rel];
    if body.contains(ATTACHMENT_TAG) {
        return None;
    }
    Some((
        body_start + end_rel + CLOSE_TAG.len(),
        InlineImage {
            media_type,
            data_base64,
        },
    ))
}

fn attribute_value(attributes: &str, name: &str) -> Option<String> {
    let pattern = format!("{name}=\"");
    let mut search_from = 0usize;
    while let Some(rel) = attributes[search_from..].find(&pattern) {
        let at = search_from + rel;
        // Attribute names must open at a boundary, not inside another value.
        let boundary = attributes[..at]
            .chars()
            .next_back()
            .is_none_or(|ch| ch.is_whitespace());
        let value_start = at + pattern.len();
        if boundary {
            if let Some(end) = attributes[value_start..].find('"') {
                return Some(attributes[value_start..value_start + end].to_owned());
            }
        }
        search_from = value_start;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

    #[test]
    fn data_uri_is_extracted_and_ordinary_text_is_untouched() {
        let text = format!("Look at this: data:image/png;base64,{PNG} end of message");
        let segments = split_at_images(&text);
        assert_eq!(segments.len(), 3);
        assert_eq!(segments[0], TextSegment::Text("Look at this: ".into()));
        assert_eq!(
            segments[1],
            TextSegment::Image(InlineImage {
                media_type: "image/png".into(),
                data_base64: PNG.into(),
            })
        );
        assert_eq!(segments[2], TextSegment::Text(" end of message".into()));
        // Plain text splits into a single untouched span.
        assert!(is_plain_text(&split_at_images("just words")));
        assert!(split_at_images("").is_empty());
        assert!(is_plain_text(&split_at_images(
            "data:image/jpeg is mentioned in prose without base64 payload"
        )));
    }

    #[test]
    fn attachment_tags_project_in_both_self_closing_and_paired_forms() {
        let self_closing = format!("<attachment media_type=\"image/jpeg\" data=\"{PNG}\"/>");
        let segments = split_at_images(&self_closing);
        assert_eq!(
            segments,
            vec![TextSegment::Image(InlineImage {
                media_type: "image/jpeg".into(),
                data_base64: PNG.into(),
            })]
        );
        let paired = format!(
            "<attachment data=\"{PNG}\" media_type=\"image/webp\"></attachment>tail"
        );
        let segments = split_at_images(&paired);
        assert_eq!(segments.len(), 2);
        assert_eq!(
            segments[0],
            TextSegment::Image(InlineImage {
                media_type: "image/webp".into(),
                data_base64: PNG.into(),
            })
        );
        assert_eq!(segments[1], TextSegment::Text("tail".into()));
    }

    #[test]
    fn malformed_markers_and_non_images_stay_as_plain_text() {
        for text in [
            "data:image/;base64,AAAA".to_owned(),
            "data:image/png;base64,".to_owned(),
            format!("<attachment media_type=\"application/pdf\" data=\"{PNG}\"/>"),
            "<attachment media_type=\"image/png\" data=\"\"></attachment>".to_owned(),
            "<attachment media_type=\"image/png\">no data attr</attachment>".to_owned(),
            format!("<attachment media_type=\"image/png\" data=\"{PNG}\" unclosed"),
        ] {
            assert!(
                is_plain_text(&split_at_images(&text)),
                "expected plain text for {text}"
            );
        }
    }

    #[test]
    fn multiple_images_and_mixed_media_types_round_trip_in_order() {
        let text = format!(
            "a data:image/gif;base64,R0lGOD b <attachment media_type=\"image/png\" data=\"{PNG}\"/> c"
        );
        let segments = split_at_images(&text);
        assert_eq!(segments.len(), 5);
        assert_eq!(segments[0], TextSegment::Text("a ".into()));
        assert_eq!(
            segments[1],
            TextSegment::Image(InlineImage {
                media_type: "image/gif".into(),
                data_base64: "R0lGOD".into(),
            })
        );
        assert_eq!(segments[2], TextSegment::Text(" b ".into()));
        assert_eq!(segments[4], TextSegment::Text(" c".into()));
        // Uppercase media types normalize to lowercase.
        let upper = format!("<attachment media_type=\"IMAGE/PNG\" data=\"{PNG}\"/>");
        assert_eq!(
            split_at_images(&upper)[0],
            TextSegment::Image(InlineImage {
                media_type: "image/png".into(),
                data_base64: PNG.into(),
            })
        );
    }
}
