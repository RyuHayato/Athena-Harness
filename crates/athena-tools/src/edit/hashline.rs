use super::{neighborhood, read_file::line_hash};
use athena_contract::AthenaError;
use std::{fs, io::Write, path::Path};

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
    if edits.is_empty() {
        return Ok(());
    }
    let apply = || -> Result<(), AthenaError> {
        let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
        let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
        let mut spans: Vec<(usize, usize)> = Vec::with_capacity(edits.len());
        for edit in edits {
            let start = edit
                .start_line
                .checked_sub(1)
                .filter(|index| *index < lines.len())
                .ok_or_else(|| error(format!("line {} is out of range", edit.start_line)))?;
            let actual = line_hash(&lines[start]);
            if actual != edit.start_hash {
                return Err(stale(
                    path,
                    &text,
                    edit.start_line,
                    &edit.start_hash,
                    &actual,
                ));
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
                    return Err(stale(path, &text, end, hash, &actual));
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
            let replacement: Vec<_> = replacement
                .split_terminator('\n')
                .map(str::to_owned)
                .collect();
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
        if !lines.is_empty() && text.ends_with('\n') {
            output.push_str(newline);
        }
        if output != text {
            atomic_write(path, output.as_bytes())?;
        }
        Ok(())
    };
    apply().map_err(|error| {
        neighborhood::attach(
            error,
            "hashline_edit",
            path,
            &text,
            "",
            edits.first().map(|edit| edit.start_line),
        )
    })
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), AthenaError> {
    let id = uuid::Uuid::new_v4();
    let tmp = path.with_file_name(format!(".athena-hashline-{id}.tmp"));
    let backup = path.with_file_name(format!(".athena-hashline-{id}.bak"));
    let prepare = || -> Result<(), std::io::Error> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        file.write_all(bytes)?;
        file.set_permissions(fs::metadata(path)?.permissions())?;
        file.sync_all()?;
        Ok(())
    };
    if let Err(error) = prepare() {
        let _ = fs::remove_file(&tmp);
        return Err(error.into());
    }
    if let Err(error) = fs::rename(path, &backup) {
        let _ = fs::remove_file(&tmp);
        return Err(error.into());
    }
    if let Err(error) = fs::rename(&tmp, path) {
        let _ = fs::rename(&backup, path);
        let _ = fs::remove_file(&tmp);
        return Err(error.into());
    }
    // A failed backup cleanup must not report an edit failure after committing.
    let _ = fs::remove_file(backup);
    Ok(())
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
}
