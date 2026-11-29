//! A bounded, read-only workspace tree. Local `.gitignore` and `.ignore` files
//! are honored even outside a Git repository. Repository/agent metadata is
//! omitted, global ignore configuration is not consulted, and symlinks are
//! displayed without being followed.

use athena_contract::AthenaError;
use ignore::WalkBuilder;
use std::{ffi::OsStr, fs, path::Path};

const TRUNCATED: &str = "... (truncated)\n";

/// Render a stable tree rooted at `root`, with file sizes in bytes.
///
/// `max_entries` counts descendants, not the root label. `max_depth` counts
/// levels below the root; directories at that depth are shown but not entered.
/// The byte bound includes the truncation marker, and no partial file names are
/// emitted. A zero byte budget returns an empty string.
pub fn list_dir(
    root: &Path,
    max_depth: usize,
    max_entries: usize,
    max_bytes: usize,
) -> Result<String, AthenaError> {
    let metadata = fs::symlink_metadata(root)?;
    if !metadata.is_dir() {
        return Err(AthenaError::Tool {
            tool: "list_dir".into(),
            message: format!("not a directory: {}", root.display()),
        });
    }
    if max_bytes == 0 {
        return Ok(String::new());
    }

    let mut builder = WalkBuilder::new(root);
    builder
        .hidden(false)
        .parents(false)
        .git_global(false)
        .git_exclude(false)
        .require_git(false)
        .follow_links(false)
        .max_depth(Some(max_depth))
        .sort_by_file_path(|left, right| left.cmp(right))
        .filter_entry(|entry| {
            entry.depth() == 0
                || ![OsStr::new(".git"), OsStr::new(".harness")].contains(&entry.file_name())
        });

    let mut out = String::new();
    let mut line_starts = Vec::new();
    let mut descendants = 0;
    let mut truncated = false;
    for entry in builder.build() {
        let entry = entry.map_err(|error| AthenaError::Tool {
            tool: "list_dir".into(),
            message: error.to_string(),
        })?;
        let depth = entry.depth();
        if depth > 0 && descendants >= max_entries {
            truncated = true;
            break;
        }
        let line = if depth == 0 {
            "./\n".to_owned()
        } else {
            let metadata = fs::symlink_metadata(entry.path())?;
            // Control characters in names must not forge tree rows. Keep
            // printable Unicode intact while escaping line breaks and tabs.
            let name = entry
                .file_name()
                .to_string_lossy()
                .chars()
                .flat_map(|ch| {
                    if ch.is_control() {
                        ch.escape_default().collect::<Vec<_>>()
                    } else {
                        vec![ch]
                    }
                })
                .collect::<String>();
            let indent = "  ".repeat(depth);
            if metadata.file_type().is_symlink() {
                format!("{indent}{name} [symlink]\n")
            } else if metadata.is_dir() {
                format!("{indent}{name}/\n")
            } else {
                format!("{indent}{name} ({} bytes)\n", metadata.len())
            }
        };
        if out.len().saturating_add(line.len()) > max_bytes {
            truncated = true;
            break;
        }
        line_starts.push(out.len());
        out.push_str(&line);
        if depth > 0 {
            descendants += 1;
        }
    }
    if truncated {
        // Reclaim whole rows for the notice instead of cutting a UTF-8 path
        // or exceeding the caller's budget. For very small budgets the marker
        // itself is shortened; it contains ASCII only.
        let marker = &TRUNCATED[..TRUNCATED.len().min(max_bytes)];
        while out.len().saturating_add(marker.len()) > max_bytes {
            let Some(start) = line_starts.pop() else {
                break;
            };
            out.truncate(start);
        }
        out.push_str(marker);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tree_honors_local_ignores_without_git_and_reports_sizes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        fs::create_dir(root.join("src")).unwrap();
        fs::create_dir(root.join(".harness")).unwrap();
        fs::write(root.join(".gitignore"), "*.log\nignored/\n").unwrap();
        fs::write(root.join(".ignore"), "*.tmp\n").unwrap();
        fs::write(root.join("trace.log"), "ignored").unwrap();
        fs::write(root.join("scratch.tmp"), "ignored").unwrap();
        fs::create_dir(root.join("ignored")).unwrap();
        fs::write(root.join("ignored/file.txt"), "ignored").unwrap();
        fs::write(root.join(".harness/secret"), "metadata").unwrap();
        fs::write(root.join(".visible"), "abc").unwrap();
        fs::write(root.join("src/main.rs"), "fn main() {}\n").unwrap();

        let tree = list_dir(root, 4, 50, 4096).unwrap();
        assert!(tree.starts_with("./\n"));
        assert!(tree.contains("  .visible (3 bytes)\n"));
        assert!(tree.contains("  src/\n    main.rs (13 bytes)\n"));
        assert!(!tree.contains("trace.log"));
        assert!(!tree.contains("scratch.tmp"));
        assert!(!tree.contains("ignored/"));
        assert!(!tree.contains("secret"));
        assert!(!tree.contains("  .git/"));
        assert!(!tree.contains(".harness/"));
        fs::create_dir(root.join(".git")).unwrap();
        fs::write(root.join(".git/secret"), "metadata").unwrap();
        assert_eq!(tree, list_dir(root, 4, 50, 4096).unwrap());
    }

    #[test]
    fn tree_bounds_depth_entries_and_bytes_without_mutation() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        fs::create_dir_all(root.join("nested/deeper")).unwrap();
        fs::write(root.join("a.txt"), "one").unwrap();
        fs::write(root.join("z.txt"), "two").unwrap();
        fs::write(root.join("nested/deeper/file.txt"), "unchanged").unwrap();

        let shallow = list_dir(root, 1, 100, 4096).unwrap();
        assert!(shallow.contains("nested/"));
        assert!(!shallow.contains("deeper"));
        assert_eq!(list_dir(root, 0, 100, 4096).unwrap(), "./\n");
        let limited = list_dir(root, 10, 1, 4096).unwrap();
        assert!(limited.contains("a.txt"));
        assert!(!limited.contains("z.txt"));
        assert!(limited.ends_with(TRUNCATED));
        for budget in 0..100 {
            let tree = list_dir(root, 10, 100, budget).unwrap();
            assert!(tree.len() <= budget, "{budget}: {tree:?}");
            assert!(std::str::from_utf8(tree.as_bytes()).is_ok());
        }
        assert_eq!(
            fs::read_to_string(root.join("nested/deeper/file.txt")).unwrap(),
            "unchanged"
        );
        assert_eq!(fs::read_dir(root).unwrap().count(), 3);
    }

    #[test]
    fn tree_keeps_order_and_unicode_names_intact_under_byte_bound() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        fs::write(root.join("z.txt"), "z").unwrap();
        fs::write(root.join("a.txt"), "a").unwrap();
        fs::write(root.join("unicode-\u{1f642}.txt"), "smile").unwrap();
        let tree = list_dir(root, 2, 10, 4096).unwrap();
        assert!(tree.find("a.txt").unwrap() < tree.find("z.txt").unwrap());
        assert!(tree.contains("unicode-\u{1f642}.txt (5 bytes)"));
        for budget in 0..tree.len() {
            let bounded = list_dir(root, 2, 10, budget).unwrap();
            assert!(bounded.len() <= budget);
            assert!(!bounded.contains('\u{fffd}'));
        }
    }

    #[cfg(unix)]
    #[test]
    fn tree_displays_but_does_not_follow_symlinks() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("secret.txt"), "secret").unwrap();
        symlink(outside.path(), temp.path().join("link")).unwrap();
        let tree = list_dir(temp.path(), 10, 100, 4096).unwrap();
        assert!(tree.contains("link [symlink]"));
        assert!(!tree.contains("secret.txt"));
    }
}
