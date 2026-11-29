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
    // A single pass also avoids repeatedly searching the entire suffix for
    // the absent marker style in long same-format image batches.
    for (at, _) in text[from..].match_indices(['d', '<']) {
        let start = from + at;
        let rest = &text[start..];
        let parsed = if rest.starts_with(DATA_URI_PREFIX) {
            parse_data_uri(text, start)
        } else if rest.starts_with(ATTACHMENT_TAG) {
            parse_attachment_tag(text, start)
        } else {
            None
        };
        if let Some((end, image)) = parsed {
            return Some((start, end, image));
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
    if !valid_base64(&separator[..data_end]) {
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
    if !rest.starts_with(char::is_whitespace) {
        return None; // e.g. <attachments> or <attachment-preview>
    }
    let close_rel = rest.find(['<', '>'])?;
    if rest.as_bytes()[close_rel] != b'>' {
        return None; // An unclosed tag cannot consume the next valid one.
    }
    let attributes = &rest[..close_rel];
    let mut attrs = attributes.strip_suffix('/').unwrap_or(attributes);
    let (mut media_type, mut data_base64) = (None, None);
    // Parse attributes in sequence: a name embedded in another value is
    // not an attribute, and duplicate required fields are ambiguous.
    while !attrs.trim().is_empty() {
        let trimmed = attrs.trim_start();
        if trimmed.len() == attrs.len() {
            return None;
        }
        let (key, value) = trimmed.split_once('=')?;
        if key.is_empty() || key.contains(char::is_whitespace) {
            return None;
        }
        let (value, next) = value.strip_prefix('"')?.split_once('"')?;
        match key {
            "media_type" if media_type.is_none() => media_type = Some(value.to_ascii_lowercase()),
            "data" if data_base64.is_none() => data_base64 = Some(value),
            "media_type" | "data" => return None,
            _ => {}
        }
        attrs = next;
    }
    let media_type = media_type?;
    let subtype = media_type.strip_prefix("image/")?;
    let data_base64 = data_base64?;
    if subtype.is_empty() || !subtype.bytes().all(is_subtype_char) || !valid_base64(data_base64) {
        return None;
    }
    let data_base64 = data_base64.to_owned();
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

fn valid_base64(data: &str) -> bool {
    let unpadded = data.trim_end_matches('=');
    let padding = data.len() - unpadded.len();
    !unpadded.is_empty()
        && unpadded.len() % 4 != 1
        && padding <= 2
        && (padding == 0 || data.len().is_multiple_of(4))
        && unpadded
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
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
    fn lookalike_or_malformed_tags_do_not_shadow_valid_images() {
        for invalid in [
            r#"<attachments media_type="image/png" data="AAAA"/>"#,
            r#"<attachment media_type="image/" data="AAAA"/>"#,
            r#"<attachment media_type="image/png" data="not base64"/>"#,
            r#"<attachment media_type="image/png" data="AAAA" data="BBBB"/>"#,
            r#"<attachment note="foo media_type="image/png"" data="AAAA"/>"#,
            "data:image/png;base64,AA=A",
            "<attachment broken",
        ] {
            let prefix = format!("{invalid} Ω ");
            let text = format!("{prefix}<attachment media_type=\"image/png\" data=\"eA==\"/>");
            assert_eq!(
                split_at_images(&text),
                vec![
                    TextSegment::Text(prefix),
                    TextSegment::Image(InlineImage {
                        media_type: "image/png".into(),
                        data_base64: "eA==".into(),
                    })
                ]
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
