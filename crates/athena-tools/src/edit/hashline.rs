use super::{neighborhood, read_file::line_hash};
use athena_contract::AthenaError;
use std::{fs, path::Path};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashEditKind {
    ReplaceRange,
    InsertAfter,
    DeleteRange,
}
#[derive(Debug, Clone)]
pub struct HashEdit {
    pub kind: HashEditKind,
    pub start_line: usize,
    pub start_hash: String,
    pub end_line: Option<usize>,
    pub end_hash: Option<String>,
    pub replacement: String,
}

fn error(message: impl Into<String>) -> AthenaError {
    AthenaError::Tool {
        tool: "hashline_edit".into(),
        message: message.into(),
    }
}

fn stale(path: &Path, text: &str, line: usize, expected: &str, actual: &str) -> AthenaError {
    let closest = text
        .lines()
        .enumerate()
        .filter(|(_, content)| line_hash(content) == expected)
        .min_by_key(|(index, _)| (index + 1).abs_diff(line))
        .map(|(index, _)| index + 1)
        .unwrap_or(line);
    AthenaError::StaleEditHash {
        path: path.display().to_string(),
        line,
        expected: expected.into(),
        actual: actual.into(),
        neighborhood: neighborhood::window(text, "", Some(closest)),
    }
}

/// Validate every anchor against one live-file read, then commit one replacement.
/// No in-memory or on-disk edit occurs until the complete batch is validated.
pub fn apply_hashline_edits(path: impl AsRef<Path>, edits: &[HashEdit]) -> Result<(), AthenaError> {
    let path = path.as_ref();
    let bytes = fs::read(path)?;
    if crate::text::is_binary(&bytes) {
        return Err(self::error(format!(
            "refusing to edit binary file: {} ({} bytes)",
            path.display(),
            bytes.len()
        )));
    }
    let text = String::from_utf8(bytes).map_err(|error| {
        neighborhood::attach(
            self::error(error.to_string()),
            "hashline_edit",
            path,
            &String::from_utf8_lossy(error.as_bytes()),
            "",
            edits.first().map(|edit| edit.start_line),
        )
    })?;
    let output = apply_hashline_edits_in_memory(path, &text, edits).map_err(|error| {
        neighborhood::attach(
            error,
            "hashline_edit",
            path,
            &text,
            "",
            edits.first().map(|edit| edit.start_line),
        )
    })?;
    if output != text {
        crate::paths::atomic_write(path, output.as_bytes())?;
    }
    Ok(())
}

/// Apply hashline edits to one in-memory document, returning the new text.
/// Every anchor is validated before any splice, so failures never produce a
/// partial result; stale anchors carry the live neighborhood of `original`.
pub fn apply_hashline_edits_in_memory(
    path: &Path,
    original: &str,
    edits: &[HashEdit],
) -> Result<String, AthenaError> {
    let (bom, source) = original
        .strip_prefix('\u{feff}')
        .map_or(("", original), |body| ("\u{feff}", body));
    if edits.is_empty() {
        return Ok(original.to_owned());
    }
    let newline = crate::text::detect_dominant_newline(source);
    let mut lines: Vec<String> = source.lines().map(str::to_owned).collect();
    let mut spans: Vec<(usize, usize)> = Vec::with_capacity(edits.len());
    for edit in edits {
        let start = edit
            .start_line
            .checked_sub(1)
            .filter(|index| *index < lines.len())
            .ok_or_else(|| error(format!("line {} is out of range", edit.start_line)))?;
        let actual = line_hash(&lines[start]);
        if actual != edit.start_hash {
            return Err(stale(path, original, edit.start_line, &edit.start_hash, &actual));
        }
        if edit.kind == HashEditKind::InsertAfter
            && (edit.end_line.is_some() || edit.end_hash.is_some())
        {
            return Err(error("insert_after takes only a start anchor"));
        }
        if edit.end_line.is_some() != edit.end_hash.is_some() {
            return Err(error("end_line and end_hash must be provided together"));
        }
        let end = edit.end_line.unwrap_or(edit.start_line);
        if end < edit.start_line {
            return Err(error("end_line precedes start_line"));
        }
        if end > lines.len() {
            return Err(error(format!("end line {end} is out of range")));
        }
        if let Some(hash) = &edit.end_hash {
            let actual = line_hash(&lines[end - 1]);
            if actual != *hash {
                return Err(stale(path, original, end, hash, &actual));
            }
        }
        spans.push((edit.start_line, end));
    }
    spans.sort_unstable();
    if spans.windows(2).any(|pair| pair[1].0 <= pair[0].1) {
        return Err(error(
            "edits overlap; submit non-overlapping anchored ranges",
        ));
    }
    let mut ordered: Vec<_> = edits.iter().collect();
    ordered.sort_by_key(|edit| std::cmp::Reverse(edit.start_line));
    for edit in ordered {
        let start = edit.start_line - 1;
        let end = edit.end_line.unwrap_or(edit.start_line);
        let replacement = edit.replacement.replace("\r\n", "\n").replace('\r', "\n");
        let replacement = replacement.strip_suffix('\n').unwrap_or(&replacement);
        let replacement: Vec<_> = replacement.split('\n').map(str::to_owned).collect();
        match edit.kind {
            HashEditKind::InsertAfter => {
                lines.splice(start + 1..start + 1, replacement);
            }
            HashEditKind::ReplaceRange => {
                lines.splice(start..end, replacement);
            }
            HashEditKind::DeleteRange => {
                lines.drain(start..end);
            }
        }
    }
    let mut output = lines.join(newline);
    if !lines.is_empty() && source.ends_with('\n') {
        output.push_str(newline);
    }
    output.insert_str(0, bom);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit(line: usize, source: &str, replacement: &str) -> HashEdit {
        HashEdit {
            kind: HashEditKind::ReplaceRange,
            start_line: line,
            start_hash: line_hash(source),
            end_line: None,
            end_hash: None,
            replacement: replacement.into(),
        }
    }

    #[test]
    fn batch_uses_original_anchors_and_commits_bottom_to_top() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("file");
        fs::write(&path, "a\r\nb\r\nc\r\nd\r\n").unwrap();
        apply_hashline_edits(&path, &[edit(2, "b", "B\nextra"), edit(4, "d", "D")]).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "a\r\nB\r\nextra\r\nc\r\nD\r\n"
        );
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[test]
    fn failed_later_anchor_and_overlap_never_partially_mutate() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("file");
        let original = "a\nb\nc\n";
        fs::write(&path, original).unwrap();
        let mut stale = edit(3, "c", "C");
        stale.start_hash = "not-current".into();
        let error = apply_hashline_edits(&path, &[edit(1, "a", "A"), stale]).unwrap_err();
        assert!(matches!(error, AthenaError::StaleEditHash { .. }));
        assert!(super::super::render_error(error).to_string().contains("3:"));
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
        let error = apply_hashline_edits(&path, &[edit(2, "b", "B"), edit(2, "b", "other")])
            .unwrap_err()
            .to_string();
        assert!(error.contains("overlap") && error.contains("2:") && error.contains('|'));
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
    }

    #[test]
    fn out_of_bounds_anchor_has_clamped_neighborhood_and_delete_all_is_empty() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("file");
        fs::write(&path, "a\n").unwrap();
        let error = apply_hashline_edits(&path, &[edit(999, "a", "changed")])
            .unwrap_err()
            .to_string();
        assert!(error.contains("1:") && error.contains('|'));
        let mut deletion = edit(1, "a", "");
        deletion.kind = HashEditKind::DeleteRange;
        apply_hashline_edits(&path, &[deletion]).unwrap();
        assert_eq!(fs::read(path).unwrap(), b"");
    }

    #[test]
    fn dominant_ending_join_and_binary_files_are_refused() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mixed");
        // Mostly LF with one stray CRLF: the join separator used to become
        // CRLF for every line.
        fs::write(&path, "a\r\nb\nc\nd\ne\n").unwrap();
        apply_hashline_edits(&path, &[edit(3, "c", "C\nC2")]).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "a\nb\nC\nC2\nd\ne\n");
        let blob = directory.path().join("blob.bin");
        fs::write(&blob, b"hi\x00there").unwrap();
        let error = apply_hashline_edits(&blob, &[edit(1, "hi", "bye")])
            .unwrap_err()
            .to_string();
        assert!(error.contains("binary file") && error.contains("blob.bin"));
        assert_eq!(fs::read(&blob).unwrap(), b"hi\x00there");
    }

    #[test]
    fn empty_replacements_insert_or_replace_with_one_blank_line_and_keep_bom() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("file");
        fs::write(&path, "\u{feff}a\nb\n").unwrap();
        let first_hash = line_hash("a");
        let mut insert = edit(1, "a", "");
        insert.kind = HashEditKind::InsertAfter;
        apply_hashline_edits(&path, &[insert]).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "\u{feff}a\n\nb\n");

        let mut replace = edit(1, "a", "");
        replace.start_hash = first_hash;
        apply_hashline_edits(&path, &[replace]).unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "\u{feff}\n\nb\n");
    }
}
