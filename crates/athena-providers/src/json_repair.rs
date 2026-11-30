//! Deterministic, bounded tool-call JSON repair.
//!
//! Flash-class and locally hosted models routinely emit tool arguments that
//! are *near*-JSON: wrapped in markdown code fences, carrying raw control
//! newlines inside string literals (multi-line `write_file` / `apply_patch`
//! payloads), ending in a stray trailing comma, or truncated by one or two
//! closing delimiters on `response.incomplete`. `parse_or_repair_tool_json`
//! parses valid JSON unchanged and otherwise applies a pure, deterministic
//! UTF-8 state-machine repair ladder — never panicking, never guessing beyond
//! the documented transforms, and bounded so a hostile payload cannot balloon
//! memory.

use serde::de::Error as _;
use serde_json::{Value, json};

/// Repair inputs above this bound are rejected outright, matching the 16 MiB
/// tool-argument accumulation caps elsewhere in the providers crate.
pub const MAX_REPAIR_INPUT_BYTES: usize = 16 * 1024 * 1024;

/// Parse tool-call arguments, repairing the documented near-JSON malformations
/// deterministically. An empty or whitespace-only payload is a zero-argument
/// call, not an error. Unrepairable input surfaces the original
/// [`serde_json::Error`] so callers keep their existing failure semantics.
pub fn parse_or_repair_tool_json(raw: &str) -> Result<Value, serde_json::Error> {
    if raw.len() > MAX_REPAIR_INPUT_BYTES {
        return Err(serde_json::Error::custom(
            "tool JSON exceeds the 16 MiB repair bound",
        ));
    }
    if raw.trim().is_empty() {
        return Ok(json!({}));
    }
    // Fast path: valid JSON is parsed byte-for-byte, never rewritten.
    if let Ok(value) = serde_json::from_str(raw) {
        return Ok(value);
    }

    // Repair ladder. Each rung is a pure transform; the first candidate that
    // parses wins, so repairs stay minimal and the same input always yields
    // the same result.
    let stripped = strip_markdown_fence(raw);
    let escaped = escape_raw_control_bytes(stripped);
    let decommad = remove_trailing_commas(&escaped);
    for candidate in [stripped, escaped.as_str(), decommad.as_str()] {
        if let Ok(value) = serde_json::from_str(candidate) {
            return Ok(value);
        }
    }
    // Final rung: balance one or two missing trailing `}` / `]` delimiters,
    // but only when the balanced result is a JSON object.
    if let Some(balanced) = balance_trailing_closers(&decommad) {
        if let Ok(value) = serde_json::from_str::<Value>(&balanced) {
            if value.is_object() {
                return Ok(value);
            }
        }
    }
    serde_json::from_str(raw)
}

/// Strip a surrounding markdown code fence (``` / ```json / ```jsonc …) from
/// a compatible model's arguments payload.
fn strip_markdown_fence(raw: &str) -> &str {
    let trimmed = raw.trim();
    if trimmed.len() < 6
        || !trimmed.starts_with("```")
        || !trimmed.ends_with("```")
    {
        return trimmed;
    }
    let mut body = &trimmed[3..trimmed.len() - 3];
    // Drop an opening language tag line such as `json`.
    if let Some(line_end) = body.find('\n') {
        let tag = body[..line_end].trim();
        if !tag.is_empty()
            && tag
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
        {
            body = &body[line_end + 1..];
        }
    }
    body.trim()
}

/// Escape raw control bytes occurring inside double-quoted JSON string
/// literals. Bytes outside strings pass through untouched, and escape
/// sequences (`\"`, `\\`) are tracked so an already-escaped quote never
/// terminates the literal early.
fn escape_raw_control_bytes(raw: &str) -> String {
    if !raw.bytes().any(|byte| byte < 0x20) {
        return raw.to_owned();
    }
    let mut out = String::with_capacity(raw.len() + 8);
    let mut in_string = false;
    let mut escaped = false;
    for character in raw.chars() {
        if in_string {
            match character {
                '\\' => {
                    escaped = !escaped;
                    out.push(character);
                }
                '"' if escaped => {
                    escaped = false;
                    out.push(character);
                }
                '"' => {
                    in_string = false;
                    out.push(character);
                }
                control if control.is_control() => {
                    escaped = false;
                    match control {
                        '\n' => out.push_str("\\n"),
                        '\r' => out.push_str("\\r"),
                        '\t' => out.push_str("\\t"),
                        other => out.push_str(&format!("\\u{:04x}", other as u32)),
                    }
                }
                other => {
                    escaped = false;
                    out.push(other);
                }
            }
            continue;
        }
        if character == '"' {
            in_string = true;
        }
        out.push(character);
    }
    out
}

/// Remove trailing commas before `}` or `]` outside string literals
/// (`{"a":1,}` -> `{"a":1}`), holding the decision across whitespace.
fn remove_trailing_commas(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut pending_comma = false;
    for character in raw.chars() {
        if in_string {
            out.push(character);
            match character {
                '\\' => escaped = !escaped,
                '"' if escaped => escaped = false,
                '"' => in_string = false,
                _ => escaped = false,
            }
            continue;
        }
        match character {
            '"' => {
                if pending_comma {
                    out.push(',');
                    pending_comma = false;
                }
                in_string = true;
                out.push(character);
            }
            ',' => {
                // Consecutive commas keep the held one verbatim; the newest
                // stays pending until its successor decides.
                if pending_comma {
                    out.push(',');
                }
                pending_comma = true;
            }
            '}' | ']' => {
                pending_comma = false;
                out.push(character);
            }
            whitespace if whitespace.is_ascii_whitespace() => out.push(character),
            other => {
                if pending_comma {
                    out.push(',');
                    pending_comma = false;
                }
                out.push(other);
            }
        }
    }
    out
}

/// Compute the missing trailing `}` / `]` closers for a JSON prefix truncated
/// by at most two delimiters. Unbalanced strings, stray closers, or deeper
/// truncation are reported as unbalanceable rather than guessed.
fn balance_trailing_closers(raw: &str) -> Option<String> {
    let mut stack: Vec<u8> = Vec::new();
    let mut in_string = false;
    let mut escaped = false;
    for character in raw.chars() {
        if in_string {
            match character {
                '\\' => escaped = !escaped,
                '"' if escaped => escaped = false,
                '"' => in_string = false,
                _ => escaped = false,
            }
            continue;
        }
        match character {
            '"' => in_string = true,
            '{' => stack.push(b'}'),
            '[' => stack.push(b']'),
            '}' | ']' => {
                let expected = if character == '}' { b'}' } else { b']' };
                if stack.pop() != Some(expected) {
                    return None;
                }
            }
            _ => {}
        }
    }
    if in_string || stack.is_empty() || stack.len() > 2 {
        return None;
    }
    let mut out = raw.to_owned();
    while let Some(closer) = stack.pop() {
        out.push(closer as char);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_json_and_empty_payloads_take_the_fast_path() {
        assert_eq!(
            parse_or_repair_tool_json(r#"{"a":1,"b":[true,null]}"#).unwrap(),
            json!({"a":1,"b":[true,null]})
        );
        assert_eq!(parse_or_repair_tool_json("").unwrap(), json!({}));
        assert_eq!(parse_or_repair_tool_json("   \n\t ").unwrap(), json!({}));
        // Empty string payload parses verbatim instead of collapsing to {}.
        assert_eq!(
            parse_or_repair_tool_json(r#"{"text":""}"#).unwrap(),
            json!({"text": ""})
        );
    }

    #[test]
    fn markdown_fences_are_stripped_with_and_without_language_tags() {
        assert_eq!(
            parse_or_repair_tool_json("```json\n{\"q\":\"rust\"}\n```").unwrap(),
            json!({"q":"rust"})
        );
        assert_eq!(
            parse_or_repair_tool_json("```\n{\"q\":\"rust\"}\n```").unwrap(),
            json!({"q":"rust"})
        );
        assert_eq!(
            parse_or_repair_tool_json("```jsonc\r\n{\"q\":1}\n```").unwrap(),
            json!({"q":1})
        );
        // A fence inside a string must not terminate the payload early, and
        // the closing tag stays literal when there is no outer fence.
        assert_eq!(
            parse_or_repair_tool_json("{\"s\":\"```json\"}").unwrap(),
            json!({"s":"```json"})
        );
        assert!(parse_or_repair_tool_json("{\"s\":\"```json\"}xx").is_err());
    }

    #[test]
    fn raw_control_newlines_and_tabs_inside_strings_are_escaped() {
        // Multi-line code passed to write_file/apply_patch with raw newlines
        // inside the string literal — the classic Flash-model malformation.
        let raw = "{\n  \"path\": \"src/main.rs\",\n  \"content\": \"fn main() {\n    let x = 1;\n}\"\n}";
        let value = parse_or_repair_tool_json(raw).unwrap();
        assert_eq!(
            value["content"].as_str().unwrap(),
            "fn main() {\n    let x = 1;\n}"
        );
        // Tabs survive byte-for-byte once escaped.
        let tabbed = "{\"a\":\"x\ty\"}";
        assert_eq!(parse_or_repair_tool_json(tabbed).unwrap(), json!({"a":"x\ty"}));
        // Already-escaped sequences are tracked, not double-escaped.
        let pre_escaped = "{\"a\":\"line1\\nline2\",\"b\":\"quote \\\" here\"}";
        assert_eq!(
            parse_or_repair_tool_json(pre_escaped).unwrap(),
            json!({"a":"line1\nline2","b":"quote \" here"})
        );
        // A raw newline *between* JSON tokens (pretty-printing) is untouched.
        assert_eq!(
            parse_or_repair_tool_json("{\n\"a\": 1\n}").unwrap(),
            json!({"a":1})
        );
    }

    #[test]
    fn trailing_commas_are_removed_outside_strings() {
        for raw in [
            "{\"a\":1,}",
            "{\"a\":1, }",
            "{\"a\":1,\n}",
            "{\"a\":[1,2,],\"b\":{\"c\":3,}}",
            "{\"s\":\"ends with comma,\",\"t\":2,}",
        ] {
            let repaired = parse_or_repair_tool_json(raw).unwrap();
            assert!(repaired.is_object(), "{raw} -> {repaired}");
        }
        // Array payloads repair equally well (comma removal is not the
        // object-gated balance rung).
        assert_eq!(parse_or_repair_tool_json("[1,2,]").unwrap(), json!([1,2]));
        // A literal comma inside a string survives.
        assert_eq!(
            parse_or_repair_tool_json("{\"a\":\"1,2\",}").unwrap(),
            json!({"a":"1,2"})
        );
    }

    #[test]
    fn truncated_prefixes_balance_one_or_two_closers_only_when_an_object() {
        assert_eq!(
            parse_or_repair_tool_json("{\"path\":\"x\",\"content\":\"y\"").unwrap(),
            json!({"path":"x","content":"y"})
        );
        // Two missing closers: the list and the outer object.
        assert_eq!(
            parse_or_repair_tool_json("{\"list\":[1,2").unwrap(),
            json!({"list":[1,2]})
        );
        // Truncation plus a trailing comma compose deterministically.
        assert_eq!(
            parse_or_repair_tool_json("{\"a\":1,").unwrap(),
            json!({"a":1})
        );
        // An unterminated string or a 3-deep truncation is not guessable.
        assert!(parse_or_repair_tool_json("{\"a\":\"unterminated").is_err());
        assert!(parse_or_repair_tool_json("{\"a\":{\"b\":{\"c\":[1").is_err());
        // Balanced results that are not objects are rejected.
        assert!(parse_or_repair_tool_json("[1,2").is_err());
    }

    #[test]
    fn unrepairable_input_surfaces_the_original_error() {
        let error = parse_or_repair_tool_json("{\"a\": @@@ }").unwrap_err();
        assert!(error.to_string().contains("expected"), "{error}");
        assert!(parse_or_repair_tool_json("not json at all").is_err());
        assert!(parse_or_repair_tool_json("[}]").is_err());
    }

    #[test]
    fn oversized_payloads_are_rejected_without_allocating_repairs() {
        let oversized = format!("\"{}\"", "x".repeat(MAX_REPAIR_INPUT_BYTES + 1));
        let error = parse_or_repair_tool_json(&oversized).unwrap_err();
        assert!(error.to_string().contains("16 MiB"), "{error}");
    }

    #[test]
    fn repair_is_deterministic_across_repeated_calls() {
        let raw = "```json\n{\"patch\":\"*** Update File: a.rs\\n+ok\",}\n```";
        let first = parse_or_repair_tool_json(raw).unwrap();
        let second = parse_or_repair_tool_json(raw).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            first,
            json!({"patch":"*** Update File: a.rs\n+ok"})
        );
    }
}
