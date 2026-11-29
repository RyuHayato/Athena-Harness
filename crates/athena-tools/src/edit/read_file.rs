use athena_contract::{AthenaError, EditStrategy, SandboxMode, ToolExecutionContext};
use std::fs::File;
use std::io::{BufRead, BufReader};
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
    let p = if path.is_absolute() {
        path.to_path_buf()
    } else {
        ctx.cwd.join(path)
    };
    if ctx.sandbox_mode == SandboxMode::Restricted {
        let root = ctx.cwd.canonicalize()?;
        let resolved = p.canonicalize()?;
        if !resolved.starts_with(&root) {
            return Err(AthenaError::Tool {
                tool: "read_file".into(),
                message: "path escapes workspace".into(),
            });
        }
        Ok(resolved)
    } else {
        Ok(p)
    }
}

pub fn line_hash(line: &str) -> String {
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
    let mut reader = BufReader::new(File::open(&path)?);
    let mut n = 0usize;
    loop {
        let selected = n.saturating_add(1) >= start && n.saturating_add(1) <= end;
        let remaining = options.max_bytes.saturating_sub(out.len());
        let Some(bytes) = read_bounded_line(&mut reader, selected, remaining)? else {
            break;
        };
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
        let rendered = if options.include_hashes || ctx.edit_strategy == EditStrategy::Hashline {
            format!("{}:{}| {}", n, line_hash(line), line)
        } else {
            line.to_string()
        };
        if out.len() + rendered.len() + 1 > options.max_bytes {
            break;
        }
        out.push_str(&rendered);
        out.push('\n');
    }
    Ok(out)
}

/// Reads and optionally stores one line while bounding allocation by the
/// remaining output budget. Skipped lines are consumed without buffering.
fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    collect: bool,
    limit: usize,
) -> Result<Option<Vec<u8>>, AthenaError> {
    let mut line = Vec::new();
    let mut saw_bytes = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if saw_bytes { Some(line) } else { None });
        }
        let len = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |position| position + 1);
        if collect {
            if line.len().saturating_add(len) > limit {
                return Ok(None);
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
            return Ok(Some(line));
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
