use super::read_file::line_hash;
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

fn stale(path: &Path, lines: &[String], line: usize, expected: &str, actual: &str) -> AthenaError {
    let lo = line.saturating_sub(6);
    let hi = (line + 5).min(lines.len());
    let neighborhood = (lo..hi)
        .map(|i| format!("{}:{}| {}", i + 1, line_hash(&lines[i]), lines[i]))
        .collect::<Vec<_>>()
        .join("\n");
    AthenaError::StaleEditHash {
        path: path.display().to_string(),
        line,
        expected: expected.into(),
        actual: actual.into(),
        neighborhood,
    }
}

pub fn apply_hashline_edits(path: impl AsRef<Path>, edits: &[HashEdit]) -> Result<(), AthenaError> {
    let path = path.as_ref();
    let bytes = fs::read(path)?;
    let text = String::from_utf8(bytes).map_err(|e| AthenaError::Tool {
        tool: "hashline_edit".into(),
        message: e.to_string(),
    })?;
    let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
    let mut spans: Vec<(usize, usize)> = Vec::with_capacity(edits.len());
    for e in edits {
        let i = e
            .start_line
            .checked_sub(1)
            .filter(|i| *i < lines.len())
            .ok_or_else(|| AthenaError::Tool {
                tool: "hashline_edit".into(),
                message: format!("line {} is out of range", e.start_line),
            })?;
        let actual = line_hash(&lines[i]);
        if actual != e.start_hash {
            return Err(stale(path, &lines, e.start_line, &e.start_hash, &actual));
        }
        if e.kind == HashEditKind::InsertAfter && e.end_line.is_some() {
            return Err(AthenaError::Tool {
                tool: "hashline_edit".into(),
                message: "insert_after takes only a start anchor".into(),
            });
        }
        if e.end_line.is_some() != e.end_hash.is_some() {
            return Err(AthenaError::Tool {
                tool: "hashline_edit".into(),
                message: "end_line and end_hash must be provided together".into(),
            });
        }
        let end_line = match e.kind {
            HashEditKind::InsertAfter => e.start_line,
            _ => e.end_line.unwrap_or(e.start_line),
        };
        if end_line < e.start_line {
            return Err(AthenaError::Tool {
                tool: "hashline_edit".into(),
                message: "end_line precedes start_line".into(),
            });
        }
        if end_line > lines.len() {
            return Err(AthenaError::Tool {
                tool: "hashline_edit".into(),
                message: "end line out of range".into(),
            });
        }
        if end_line > e.start_line && e.end_hash.is_none() {
            return Err(AthenaError::Tool {
                tool: "hashline_edit".into(),
                message: "multi-line edits require an end hash anchor".into(),
            });
        }
        spans.push((e.start_line, end_line));
        if let (Some(end), Some(hash)) = (e.end_line, e.end_hash.as_deref()) {
            let j = end
                .checked_sub(1)
                .filter(|j| *j < lines.len())
                .ok_or_else(|| AthenaError::Tool {
                    tool: "hashline_edit".into(),
                    message: "end line out of range".into(),
                })?;
            let actual = line_hash(&lines[j]);
            if actual != hash {
                return Err(stale(path, &lines, end, hash, &actual));
            }
        }
    }
    spans.sort_unstable();
    if spans.windows(2).any(|pair| pair[1].0 <= pair[0].1) {
        return Err(AthenaError::Tool {
            tool: "hashline_edit".into(),
            message: "edits overlap; submit non-overlapping anchored ranges".into(),
        });
    }
    let mut ordered = edits.to_vec();
    ordered.sort_by_key(|e| std::cmp::Reverse(e.start_line));
    for e in ordered {
        let i = e.start_line - 1;
        match e.kind {
            HashEditKind::InsertAfter => {
                if !e.replacement.is_empty() {
                    let replacement = e.replacement.replace("\r\n", "\n").replace('\r', "\n");
                    let replacement: Vec<_> = replacement.split('\n').map(str::to_owned).collect();
                    lines.splice(i + 1..i + 1, replacement);
                }
            }
            HashEditKind::ReplaceRange => {
                let end = e.end_line.unwrap_or(e.start_line);
                let replacement: Vec<_> = if e.replacement.is_empty() {
                    Vec::new()
                } else {
                    e.replacement
                        .replace("\r\n", "\n")
                        .replace('\r', "\n")
                        .split('\n')
                        .map(str::to_owned)
                        .collect()
                };
                lines.splice(i..end, replacement);
            }
            HashEditKind::DeleteRange => {
                let end = e.end_line.unwrap_or(e.start_line);
                lines.drain(i..end);
            }
        }
    }
    let mut output = lines.join(newline);
    if text.ends_with('\n') {
        output.push_str(newline);
    }
    atomic_write(path, output.as_bytes())?;
    Ok(())
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), AthenaError> {
    let id = uuid::Uuid::new_v4();
    let tmp = path.with_file_name(format!(".athena-hashline-{id}.tmp"));
    let backup = path.with_file_name(format!(".athena-hashline-{id}.bak"));
    fs::write(&tmp, bytes)?;
    fs::rename(path, &backup)?;
    if let Err(error) = fs::rename(&tmp, path) {
        let _ = fs::rename(&backup, path);
        let _ = fs::remove_file(&tmp);
        return Err(error.into());
    }
    fs::remove_file(backup)?;
    Ok(())
}
