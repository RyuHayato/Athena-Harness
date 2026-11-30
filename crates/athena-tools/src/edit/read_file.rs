use athena_contract::{AthenaError, EditStrategy, SandboxMode, ToolExecutionContext};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use xxhash_rust::xxh3::xxh3_64;

#[derive(Debug, Clone)]
pub struct ReadFileOptions {
    pub start_line: Option<usize>,
    pub end_line: Option<usize>,
    pub max_bytes: usize,
    pub include_hashes: bool,
}

impl Default for ReadFileOptions {
    fn default() -> Self {
        Self {
            start_line: None,
            end_line: None,
            max_bytes: 256 * 1024,
            include_hashes: false,
        }
    }
}

fn safe_path(path: &Path, ctx: &ToolExecutionContext) -> Result<PathBuf, AthenaError> {
    crate::paths::resolve(
        &ctx.cwd,
        &path.to_string_lossy(),
        ctx.sandbox_mode == SandboxMode::Restricted,
        true,
        false,
    )
}

pub fn line_hash(line: &str) -> String {
    let line = line.strip_prefix('\u{feff}').unwrap_or(line);
    format!("{:02x}", (xxh3_64(line.trim().as_bytes()) & 0xff) as u8)
}

pub fn read_file(
    path: impl AsRef<Path>,
    options: &ReadFileOptions,
    ctx: &ToolExecutionContext,
) -> Result<String, AthenaError> {
    let path = safe_path(path.as_ref(), ctx)?;
    let start = options.start_line.unwrap_or(1).max(1);
    let end = options.end_line.unwrap_or(usize::MAX);
    let mut out = String::new();
    if options.max_bytes == 0 || end < start {
        return Ok(out);
    }
    let mut file = File::open(&path)?;
    let total_bytes = file.metadata().map(|meta| meta.len()).unwrap_or(0);
    let mut header = Vec::new();
    let mut chunk = [0u8; 8192];
    while header.len() < 8192 {
        let count = file.read(&mut chunk)?;
        if count == 0 {
            break;
        }
        let take = count.min(8192 - header.len());
        header.extend_from_slice(&chunk[..take]);
    }
    if crate::text::is_binary(&header) {
        return Ok(format!(
            "[binary file: {} ({} bytes) — skipped text rendering]",
            path.display(),
            total_bytes
        ));
    }
    let mut reader = BufReader::new(std::io::Cursor::new(header).chain(file));
    let mut n = 0usize;
    loop {
        let selected = n.saturating_add(1) >= start && n.saturating_add(1) <= end;
        let remaining = options.max_bytes.saturating_sub(out.len());
        let Some((mut bytes, line_truncated)) =
            read_bounded_line(&mut reader, selected, remaining)?
        else {
            break;
        };
        if line_truncated {
            if let Err(error) = std::str::from_utf8(&bytes) {
                if error.error_len().is_none() {
                    bytes.truncate(error.valid_up_to());
                }
            }
        }
        n += 1;
        if n < start {
            continue;
        }
        if n > end {
            break;
        }
        let line = std::str::from_utf8(&bytes).map_err(|e| AthenaError::Tool {
            tool: "read_file".into(),
            message: format!("invalid UTF-8 on line {n}: {e}"),
        })?;
        let line = if n == 1 {
            line.strip_prefix('\u{feff}').unwrap_or(line)
        } else {
            line
        };
        let mut rendered = if options.include_hashes || ctx.edit_strategy == EditStrategy::Hashline
        {
            format!("{}:{}| {}", n, line_hash(line), line)
        } else {
            line.to_string()
        };
        if line_truncated {
            let remaining = options.max_bytes.saturating_sub(out.len());
            let marker = "... [truncated at max_bytes]";
            let prefix_budget = remaining.saturating_sub(marker.len() + 1);
            rendered = utf8_prefix(&rendered, prefix_budget).to_owned();
            rendered.push_str(marker);
        }
        if out.len() + rendered.len() + 1 > options.max_bytes {
            let remaining = options.max_bytes.saturating_sub(out.len());
            let marker = "... [truncated at max_bytes]";
            if remaining > marker.len() {
                let prefix_budget = remaining - marker.len();
                let prefix = utf8_prefix(&rendered, prefix_budget);
                out.push_str(prefix);
                out.push_str(marker);
            } else {
                out.push_str(utf8_prefix(marker, remaining));
            }
            break;
        }
        out.push_str(&rendered);
        out.push('\n');
    }
    Ok(out)
}

fn utf8_prefix(text: &str, max_bytes: usize) -> &str {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Reads and optionally stores one line while bounding allocation by the
/// remaining output budget. Skipped lines are consumed without buffering.
fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    collect: bool,
    limit: usize,
) -> Result<Option<(Vec<u8>, bool)>, AthenaError> {
    let mut line = Vec::new();
    let mut saw_bytes = false;
    let truncated = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if saw_bytes {
                Some((line, truncated))
            } else {
                None
            });
        }
        let len = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |position| position + 1);
        if collect {
            if line.len().saturating_add(len) > limit {
                let take = limit.saturating_sub(line.len());
                line.extend_from_slice(&available[..take]);
                let has_newline = available[len - 1] == b'\n';
                reader.consume(len);
                if has_newline {
                    return Ok(Some((line, true)));
                }
                loop {
                    let available = reader.fill_buf()?;
                    if available.is_empty() {
                        return Ok(Some((line, true)));
                    }
                    let len = available
                        .iter()
                        .position(|byte| *byte == b'\n')
                        .map_or(available.len(), |position| position + 1);
                    let has_newline = available[len - 1] == b'\n';
                    reader.consume(len);
                    if has_newline {
                        return Ok(Some((line, true)));
                    }
                }
            }
            line.extend_from_slice(&available[..len]);
        }
        saw_bytes = true;
        let has_newline = available[len - 1] == b'\n';
        reader.consume(len);
        if has_newline {
            if collect {
                line.pop();
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
            }
            return Ok(Some((line, truncated)));
        }
    }
}

pub fn read_file_unchecked(
    path: impl AsRef<Path>,
    options: &ReadFileOptions,
) -> Result<String, AthenaError> {
    let ctx = ToolExecutionContext {
        session_id: String::new(),
        cwd: std::env::current_dir()?,
        worktree_path: None,
        sandbox_mode: SandboxMode::Bypass,
        edit_strategy: EditStrategy::ApplyPatch,
        approval_gate: std::sync::Arc::new(crate::NoopApproval),
    };
    read_file(path, options, &ctx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_single_line_emits_utf8_prefix_and_marker() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("minified.json");
        std::fs::write(&path, "🙂".repeat(100)).unwrap();
        let rendered = read_file_unchecked(
            &path,
            &ReadFileOptions {
                max_bytes: 48,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(rendered.len() <= 48);
        assert!(rendered.is_char_boundary(rendered.len()));
        assert!(rendered.contains("truncated at max_bytes"));
        assert!(rendered.starts_with("🙂"));
    }

    #[test]
    fn leading_bom_is_ignored_for_first_line_hashes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bom.txt");
        std::fs::write(&path, "\u{feff}hello\n").unwrap();
        let rendered = read_file_unchecked(
            &path,
            &ReadFileOptions {
                include_hashes: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(rendered.starts_with(&format!("1:{}| hello", line_hash("hello"))));
        assert!(!rendered.contains('\u{feff}'));
    }

    #[test]
    fn binary_files_render_a_descriptive_header_instead_of_utf8_errors() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("blob.bin");
        let mut bytes = b"PK\x03\x04 archive".to_vec();
        bytes.extend_from_slice(&[0u8; 64]);
        std::fs::write(&path, &bytes).unwrap();
        let rendered = read_file_unchecked(&path, &ReadFileOptions::default()).unwrap();
        assert!(rendered.starts_with("[binary file:"));
        assert!(rendered.contains(&path.display().to_string()));
        assert!(rendered.contains(&format!("({} bytes)", bytes.len())));
        assert!(rendered.contains("skipped text rendering"));
        // NUL bytes only after the first 8 KiB are not treated as binary.
        let mut late_nul = vec![b'a'; 9000];
        late_nul.push(0);
        std::fs::write(&path, &late_nul).unwrap();
        let rendered = read_file_unchecked(
            &path,
            &ReadFileOptions {
                max_bytes: 256,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!rendered.contains("binary file"));
        assert!(rendered.contains("truncated at max_bytes"));
    }
}
