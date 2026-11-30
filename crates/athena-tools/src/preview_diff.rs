//! Unified diffs generated entirely in memory; previewing never installs edits.
use athena_contract::AthenaError;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

/// Render staged patch changes against the live files without writing anything.
pub fn render_changes(
    root: &Path,
    changes: &BTreeMap<PathBuf, Option<String>>,
    max_bytes: usize,
) -> Result<String, AthenaError> {
    if max_bytes == 0 {
        return Ok(String::new());
    }
    let root = crate::paths::strip_verbatim(root);
    let mut output = String::new();
    for (path, after) in changes {
        let label = path
            .strip_prefix(&root)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        let before = match std::fs::read(path) {
            Ok(bytes) if crate::text::is_binary(&bytes) => {
                output.push_str(&format!(
                    "[binary file: {label} ({} bytes) — skipped text diff]\n",
                    bytes.len()
                ));
                if output.len() > max_bytes {
                    return Ok(truncate_diff(&output, max_bytes));
                }
                continue;
            }
            Ok(bytes) => Some(String::from_utf8_lossy(&bytes).into_owned()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        output.push_str(&unified_diff(&label, before.as_deref(), after.as_deref()));
        if output.len() > max_bytes {
            return Ok(truncate_diff(&output, max_bytes));
        }
    }
    Ok(output)
}

fn truncate_diff(diff: &str, max_bytes: usize) -> String {
    const NOTICE: &str = "\n... (diff truncated)\n";
    let notice = &NOTICE[..NOTICE.len().min(max_bytes)];
    let budget = max_bytes - notice.len();
    let end = diff
        .char_indices()
        .map(|(index, _)| index)
        .take_while(|index| *index <= budget)
        .last()
        .unwrap_or(0);
    let end = diff[..end].rfind('\n').map_or(0, |index| index + 1);
    format!("{}{notice}", &diff[..end])
}

fn diff_label(prefix: &str, path: &str) -> String {
    let label = format!("{prefix}/{path}");
    if label
        .chars()
        .any(|ch| ch.is_control() || matches!(ch, '"' | '\\'))
    {
        format!(
            "\"{}\"",
            label
                .chars()
                .flat_map(char::escape_default)
                .collect::<String>()
        )
    } else {
        label
    }
}

#[derive(Clone, Copy)]
struct Op<'a> {
    kind: char,
    line: &'a str,
}

/// Produce a standard unified diff with three lines of context per hunk.
pub fn unified_diff(path: &str, before: Option<&str>, after: Option<&str>) -> String {
    if before == after {
        return String::new();
    }
    let old: Vec<_> = before.unwrap_or_default().split_inclusive('\n').collect();
    let new: Vec<_> = after.unwrap_or_default().split_inclusive('\n').collect();
    let mut prefix = 0;
    while prefix < old.len().min(new.len()) && old[prefix] == new[prefix] {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < old.len().min(new.len()) - prefix
        && old[old.len() - 1 - suffix] == new[new.len() - 1 - suffix]
    {
        suffix += 1;
    }
    let a = &old[prefix..old.len() - suffix];
    let b = &new[prefix..new.len() - suffix];
    let mut ops = Vec::with_capacity(old.len().saturating_add(new.len()));
    ops.extend(old[..prefix].iter().map(|line| Op { kind: ' ', line }));
    // Bound quadratic work on unrelated large files. The fallback remains a
    // valid unified diff, replacing the changed middle as one contiguous hunk.
    if a.len()
        .saturating_add(1)
        .saturating_mul(b.len().saturating_add(1))
        <= 1_000_000
    {
        let width = b.len() + 1;
        let mut lcs = vec![0u32; (a.len() + 1) * width];
        for i in (0..a.len()).rev() {
            for j in (0..b.len()).rev() {
                lcs[i * width + j] = if a[i] == b[j] {
                    1 + lcs[(i + 1) * width + j + 1]
                } else {
                    lcs[(i + 1) * width + j].max(lcs[i * width + j + 1])
                };
            }
        }
        let (mut i, mut j) = (0, 0);
        while i < a.len() || j < b.len() {
            if i < a.len() && j < b.len() && a[i] == b[j] {
                ops.push(Op {
                    kind: ' ',
                    line: a[i],
                });
                i += 1;
                j += 1;
            } else if i < a.len()
                && (j == b.len() || lcs[(i + 1) * width + j] >= lcs[i * width + j + 1])
            {
                ops.push(Op {
                    kind: '-',
                    line: a[i],
                });
                i += 1;
            } else {
                ops.push(Op {
                    kind: '+',
                    line: b[j],
                });
                j += 1;
            }
        }
    } else {
        ops.extend(a.iter().map(|line| Op { kind: '-', line }));
        ops.extend(b.iter().map(|line| Op { kind: '+', line }));
    }
    ops.extend(
        old[old.len() - suffix..]
            .iter()
            .map(|line| Op { kind: ' ', line }),
    );
    let old_label = if before.is_some() {
        diff_label("a", path)
    } else {
        "/dev/null".into()
    };
    let new_label = if after.is_some() {
        diff_label("b", path)
    } else {
        "/dev/null".into()
    };
    let mut out = format!("--- {old_label}\n+++ {new_label}\n");
    let mut positions = Vec::with_capacity(ops.len() + 1);
    let (mut old_pos, mut new_pos) = (1usize, 1usize);
    for op in &ops {
        positions.push((old_pos, new_pos));
        old_pos += usize::from(op.kind != '+');
        new_pos += usize::from(op.kind != '-');
    }
    positions.push((old_pos, new_pos));
    let changes: Vec<_> = ops
        .iter()
        .enumerate()
        .filter_map(|(i, op)| (op.kind != ' ').then_some(i))
        .collect();
    let mut next = 0;
    while next < changes.len() {
        let start = changes[next].saturating_sub(3);
        let mut end = (changes[next] + 4).min(ops.len());
        next += 1;
        while next < changes.len() && changes[next].saturating_sub(3) <= end {
            end = (changes[next] + 4).min(ops.len());
            next += 1;
        }
        let old_count = positions[end].0 - positions[start].0;
        let new_count = positions[end].1 - positions[start].1;
        let old_start = positions[start].0 - usize::from(old_count == 0);
        let new_start = positions[start].1 - usize::from(new_count == 0);
        out.push_str(&format!(
            "@@ -{old_start},{old_count} +{new_start},{new_count} @@\n"
        ));
        for op in &ops[start..end] {
            out.push(op.kind);
            out.push_str(op.line);
            if !op.line.ends_with('\n') {
                out.push_str("\n\\ No newline at end of file\n");
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unified_diff_has_correct_ranges_context_and_eof_markers() {
        assert_eq!(
            unified_diff("x", None, Some("hello\n")),
            "--- /dev/null\n+++ b/x\n@@ -0,0 +1,1 @@\n+hello\n"
        );
        let old = (1..=20).map(|i| format!("line {i}\n")).collect::<String>();
        let new = old
            .replace("line 2\n", "changed 2\n")
            .replace("line 19\n", "changed 19\n");
        let diff = unified_diff("x", Some(&old), Some(&new));
        assert_eq!(diff.matches("@@ -").count(), 2);
        assert!(diff.contains("-line 2\n+changed 2\n"));
        assert!(diff.contains("@@ -16,5 +16,5 @@"));
        assert!(unified_diff("x", Some("a"), Some("b")).contains("\\ No newline at end of file"));
    }
    #[test]
    fn labels_and_truncated_previews_cannot_forge_or_reorder_rows() {
        let diff = unified_diff("x\nforged", Some("old\n"), Some("new\n"));
        assert!(diff.starts_with("--- \"a/x\\nforged\"\n+++ \"b/x\\nforged\"\n"));
        for budget in 0..diff.len() {
            let bounded = truncate_diff(&diff, budget);
            assert!(bounded.len() <= budget);
            if let Some(prefix) = bounded.strip_suffix("\n... (diff truncated)\n") {
                assert!(diff.starts_with(prefix));
            }
        }
    }

    #[test]
    fn binary_live_files_render_a_skip_notice_instead_of_failing() {
        let directory = tempfile::tempdir().unwrap();
        let root = crate::paths::strip_verbatim(&directory.path().canonicalize().unwrap());
        let path = root.join("blob.bin");
        std::fs::write(&path, b"abc\x00def").unwrap();
        let changes = std::collections::BTreeMap::from([(path, Some("new\n".to_owned()))]);
        let rendered = render_changes(&root, &changes, 4096).unwrap();
        assert!(rendered.contains("binary file") && rendered.contains("blob.bin"));
        assert!(rendered.contains("skipped text diff"));
    }
}
