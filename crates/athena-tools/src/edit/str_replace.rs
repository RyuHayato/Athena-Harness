use super::neighborhood;
use athena_contract::AthenaError;
use std::{fs, path::Path};

fn error(message: impl Into<String>) -> AthenaError {
    AthenaError::Tool {
        tool: "str_replace".into(),
        message: message.into(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum IndentDelta {
    Add(String),
    Remove(String),
}

impl IndentDelta {
    fn between(before: &str, after: &str) -> Option<Self> {
        if let Some(prefix) = after.strip_suffix(before) {
            Some(Self::Add(prefix.into()))
        } else {
            before
                .strip_suffix(after)
                .map(|prefix| Self::Remove(prefix.into()))
        }
    }

    fn apply(&self, text: &str) -> Result<String, AthenaError> {
        let mut adjusted = String::new();
        for part in text.split_inclusive('\n') {
            let body = part.strip_suffix('\n').unwrap_or(part);
            if !body.trim().is_empty() {
                match self {
                    Self::Add(prefix) => { adjusted.push_str(prefix); adjusted.push_str(body); }
                    Self::Remove(prefix) => adjusted.push_str(body.strip_prefix(prefix).ok_or_else(|| error("replacement indentation cannot be shifted without removing content"))?),
                }
            } else {
                adjusted.push_str(body);
            }
            if part.ends_with('\n') {
                adjusted.push('\n');
            }
        }
        Ok(adjusted)
    }
}

fn leading(text: &str) -> &str {
    &text[..text.len() - text.trim_start_matches([' ', '\t']).len()]
}

// Unlike str::match_indices, include overlapping matches when checking uniqueness.
fn occurrences(text: &str, needle: &str) -> Vec<usize> {
    text.char_indices()
        .filter_map(|(index, _)| text[index..].starts_with(needle).then_some(index))
        .collect()
}

fn normalize(text: &str) -> (String, Vec<usize>) {
    let bytes = text.as_bytes();
    let mut normalized = Vec::with_capacity(bytes.len());
    let mut offsets = vec![0];
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\r' && bytes.get(index + 1) == Some(&b'\n') {
            normalized.push(b'\n');
            index += 2;
        } else {
            normalized.push(bytes[index]);
            index += 1;
        }
        offsets.push(index);
    }
    // Only ASCII CRLF bytes were changed, so UTF-8 validity is preserved.
    (
        String::from_utf8(normalized).expect("normalizing CRLF preserves UTF-8"),
        offsets,
    )
}

#[derive(Debug)]
struct Candidate {
    start: usize,
    end: usize,
    delta: Option<IndentDelta>,
}

/// Compute the same replacement used by str_replace without accessing the disk.
/// Exact matches retain their original semantics; fallback matching only changes
/// CRLF/LF and a single, uniform indentation prefix on complete lines.
pub fn preview_replace(text: &str, old: &str, new: &str) -> Result<String, AthenaError> {
    let (bom, text) = text
        .strip_prefix('\u{feff}')
        .map_or(("", text), |body| ("\u{feff}", body));
    if old.is_empty() {
        return Err(error("old_string must not be empty"));
    }
    let exact = occurrences(text, old);
    if exact.len() == 1 {
        // A multi-line replacement inserted verbatim would corrupt the file's
        // dominant line ending, so re-encode its line feeds first.
        let newline = crate::text::detect_dominant_newline(text);
        let replacement = new.replace("\r\n", "\n").replace('\n', newline);
        let mut result = text.to_owned();
        result.replace_range(exact[0]..exact[0] + old.len(), &replacement);
        return Ok(format!("{bom}{result}"));
    }
    if exact.len() > 1 {
        return Err(match_error(text, &exact));
    }

    let (normalized, offsets) = normalize(text);
    let old = old.replace("\r\n", "\n");
    let mut candidates: Vec<_> = occurrences(&normalized, &old)
        .into_iter()
        .map(|start| Candidate {
            start,
            end: start + old.len(),
            delta: None,
        })
        .collect();
    let mut old_lines: Vec<_> = old.split('\n').collect();
    let has_final_newline = old.ends_with('\n');
    if has_final_newline {
        old_lines.pop();
    }
    let mut position = 0;
    let lines: Vec<_> = normalized
        .split_inclusive('\n')
        .map(|line| {
            let start = position;
            position += line.len();
            (
                start,
                line.strip_suffix('\n').unwrap_or(line),
                line.ends_with('\n'),
            )
        })
        .collect();
    for start_line in 0..lines.len() {
        if start_line + old_lines.len() > lines.len() {
            break;
        }
        let mut delta = None;
        let mut matches = true;
        for (offset, old_line) in old_lines.iter().enumerate() {
            let (_, actual, _) = lines[start_line + offset];
            let old_indent = leading(old_line);
            let actual_indent = leading(actual);
            if old_line[old_indent.len()..] != actual[actual_indent.len()..] {
                matches = false;
                break;
            }
            if !old_line.trim().is_empty() {
                let Some(this_delta) = IndentDelta::between(old_indent, actual_indent) else {
                    matches = false;
                    break;
                };
                if delta
                    .as_ref()
                    .is_some_and(|previous| previous != &this_delta)
                {
                    matches = false;
                    break;
                }
                delta = Some(this_delta);
            }
        }
        if !matches {
            continue;
        }
        let last = start_line + old_lines.len() - 1;
        if has_final_newline && !lines[last].2 {
            continue;
        }
        let start = lines[start_line].0;
        let end = lines[last].0 + lines[last].1.len() + usize::from(has_final_newline);
        // A CRLF-normalized substring can begin after the indentation of
        // this same physical occurrence. Prefer the full-line candidate so
        // every replacement line receives the uniform indentation shift.
        candidates.retain(|candidate| {
            !(candidate.end == end
                && candidate.start >= start
                && normalized[start..candidate.start]
                    .bytes()
                    .all(|byte| byte == b' ' || byte == b'\t'))
        });
        candidates.push(Candidate { start, end, delta });
    }
    if candidates.len() != 1 {
        let starts: Vec<_> = candidates.iter().map(|candidate| candidate.start).collect();
        return Err(match_error(&normalized, &starts));
    }
    let candidate = &candidates[0];
    let replacement = new.replace("\r\n", "\n");
    let replacement = if let Some(delta) = &candidate.delta {
        delta.apply(&replacement)?
    } else {
        replacement
    };
    let start = offsets[candidate.start];
    let end = offsets[candidate.end];
    let newline = crate::text::detect_dominant_newline(text);
    let replacement = replacement.replace('\n', newline);
    let mut result = text.to_owned();
    result.replace_range(start..end, &replacement);
    Ok(format!("{bom}{result}"))
}

fn match_error(text: &str, positions: &[usize]) -> AthenaError {
    let lines: Vec<_> = positions
        .iter()
        .map(|index| text[..*index].bytes().filter(|byte| *byte == b'\n').count() + 1)
        .collect();
    error(format!(
        "expected one match, found {} at lines {lines:?}",
        positions.len()
    ))
}

pub fn str_replace(path: impl AsRef<Path>, old: &str, new: &str) -> Result<(), AthenaError> {
    let path = path.as_ref();
    let bytes = fs::read(path)?;
    if crate::text::is_binary(&bytes) {
        return Err(error(format!(
            "refusing to edit binary file: {} ({} bytes)",
            path.display(),
            bytes.len()
        )));
    }
    let text = String::from_utf8(bytes).map_err(|error| {
        neighborhood::attach(
            self::error(error.to_string()),
            "str_replace",
            path,
            &String::from_utf8_lossy(error.as_bytes()),
            old,
            None,
        )
    })?;
    let result = preview_replace(&text, old, new)
        .map_err(|error| neighborhood::attach(error, "str_replace", path, &text, old, None))?;
    crate::paths::atomic_write(path, result.as_bytes())
        .map_err(|error| neighborhood::attach(error, "str_replace", path, &text, old, None))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalized_indentation_preserves_crlf_and_surroundings() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("code.py");
        let original = "header\r\n    if ready:\r\n        old()\r\nfooter\n";
        fs::write(&path, original).unwrap();
        str_replace(
            &path,
            "if ready:\n    old()",
            "if ready:\n    new()\n    extra()",
        )
        .unwrap();
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            "header\r\n    if ready:\r\n        new()\r\n        extra()\r\nfooter\n"
        );
    }

    #[test]
    fn normalization_rejects_ambiguous_indentation_and_overlaps() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("code");
        let original = "    a()\n        b()\n\n        a()\n            b()\n";
        fs::write(&path, original).unwrap();
        let error = str_replace(&path, "a()\n    b()", "done()")
            .unwrap_err()
            .to_string();
        assert!(error.contains("[1, 4]"));
        assert!(error.contains("1:") && error.contains('|'));
        assert_eq!(fs::read_to_string(path).unwrap(), original);
        assert!(preview_replace("aaa", "aa", "z").is_err());
    }

    #[test]
    fn normalized_endings_and_negative_indentation_are_unique() {
        assert_eq!(
            preview_replace("a\r\nb\r\n", "a\nb", "c\nd").unwrap(),
            "c\r\nd\r\n"
        );
        assert_eq!(
            preview_replace("    old\r\n", "old\n", "new\nextra\n").unwrap(),
            "    new\r\n    extra\r\n"
        );
        assert_eq!(
            preview_replace("  a\n    b\n", "    a\n      b", "    c\n      d").unwrap(),
            "  c\n    d\n"
        );
        assert!(preview_replace("  a\n     b\n", "a\n  b", "c").is_err());
    }

    #[test]
    fn failures_show_the_closest_context_neighborhood() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("code");
        let original = format!(
            "{}fn important_anchor() {{\n    changed();\n}}\n",
            "unrelated\n".repeat(20)
        );
        fs::write(&path, &original).unwrap();
        let error = str_replace(&path, "fn important_anchor() {\n    stale();\n}", "updated")
            .unwrap_err()
            .to_string();
        assert!(error.contains("21:") && error.contains("changed();"));
        assert!(!error.contains("\n1:"));
        assert_eq!(fs::read_to_string(path).unwrap(), original);
    }

    #[test]
    fn replacement_ignores_and_preserves_a_leading_bom() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bom.txt");
        fs::write(&path, "\u{feff}old\n").unwrap();
        str_replace(&path, "old", "new").unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "\u{feff}new\n");
    }

    #[test]
    fn exact_match_replacement_reencodes_to_the_dominant_ending() {
        // A single-line anchor in a CRLF file previously inserted raw `\n`
        // lines, producing mixed line endings.
        assert_eq!(
            preview_replace("a\r\nb\r\n", "a", "x\ny").unwrap(),
            "x\r\ny\r\nb\r\n"
        );
        // And the reverse: CRLF replacements in LF files are normalized down.
        assert_eq!(
            preview_replace("a\nb\n", "a", "x\r\ny").unwrap(),
            "x\ny\nb\n"
        );
        // A CRLF-dominant mixed file keeps CRLF for the inserted lines.
        assert_eq!(
            preview_replace("p\r\nq\r\nr\n", "q", "q1\nq2").unwrap(),
            "p\r\nq1\r\nq2\r\nr\n"
        );
    }

    #[test]
    fn binary_files_are_refused_with_a_clear_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("blob.bin");
        fs::write(&path, b"abc\x00def").unwrap();
        let error = str_replace(&path, "abc", "xyz").unwrap_err().to_string();
        assert!(error.contains("binary file") && error.contains("blob.bin"));
        assert_eq!(fs::read(path).unwrap(), b"abc\x00def");
    }
}
