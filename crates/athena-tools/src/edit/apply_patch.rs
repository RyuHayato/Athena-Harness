use super::neighborhood;
use athena_contract::AthenaError;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

fn err(s: impl Into<String>) -> AthenaError {
    AthenaError::Tool {
        tool: "apply_patch".into(),
        message: s.into(),
    }
}
fn checked_path(root: &Path, name: &str) -> Result<PathBuf, AthenaError> {
    checked_path_mode(root, name, true)
}

fn checked_path_mode(root: &Path, name: &str, restricted: bool) -> Result<PathBuf, AthenaError> {
    crate::paths::resolve(root, name, restricted, false, restricted)
}
fn read_current(
    p: &Path,
    staged: &BTreeMap<PathBuf, Option<String>>,
) -> Result<String, AthenaError> {
    if let Some(v) = staged.get(p) {
        return v
            .clone()
            .ok_or_else(|| err(format!("file {} was deleted earlier in patch", p.display())));
    }
    let bytes = fs::read(p)?;
    if crate::text::is_binary(&bytes) {
        return Err(err(format!(
            "refusing to patch binary file: {} ({} bytes)",
            p.display(),
            bytes.len()
        )));
    }
    String::from_utf8(bytes).map_err(|error| err(error.to_string()))
}

/// Apply the OpenAI structured patch format. Changes are staged in memory, then
/// installed through sibling temp files; any installation failure rolls back
/// every already-installed path.
pub fn apply_patch(root: impl AsRef<Path>, patch: &str) -> Result<(), AthenaError> {
    apply_patch_with_mode(root, patch, true)
}

/// Apply a patch with the caller's sandbox policy. Restricted mode rejects
/// escaping symlinks and leaf symlinks; bypass mode permits absolute paths.
pub fn apply_patch_with_mode(
    root: impl AsRef<Path>,
    patch: &str,
    restricted: bool,
) -> Result<(), AthenaError> {
    let root = root.as_ref();
    let staged = preview_patch_with_mode(root, patch, restricted)?;
    install_transaction(staged).map_err(|error| patch_neighborhood(error, root, patch))
}

/// Stage and validate a complete patch without creating files or directories.
/// The returned map contains the proposed complete contents, or None for deletes.
pub fn preview_patch(
    root: impl AsRef<Path>,
    patch: &str,
) -> Result<BTreeMap<PathBuf, Option<String>>, AthenaError> {
    preview_patch_with_mode(root, patch, true)
}

pub fn preview_patch_with_mode(
    root: impl AsRef<Path>,
    patch: &str,
    restricted: bool,
) -> Result<BTreeMap<PathBuf, Option<String>>, AthenaError> {
    let root = crate::paths::strip_verbatim(&root.as_ref().canonicalize()?);
    stage_patch(&root, patch, restricted).map_err(|error| patch_neighborhood(error, &root, patch))
}

fn stage_patch(
    root: &Path,
    patch: &str,
    restricted: bool,
) -> Result<BTreeMap<PathBuf, Option<String>>, AthenaError> {
    let mut lines = patch.lines().peekable();
    if lines.next() != Some("*** Begin Patch") {
        return Err(err("missing *** Begin Patch"));
    }
    let mut staged: BTreeMap<PathBuf, Option<String>> = BTreeMap::new();
    let mut ended = false;
    while let Some(line) = lines.next() {
        if line == "*** End Patch" {
            ended = true;
            break;
        }
        if let Some(name) = line.strip_prefix("*** Add File: ") {
            let p = checked_path_mode(root, name, restricted)?;
            let mut body = String::new();
            while lines.peek().is_some_and(|l| !l.starts_with("*** ")) {
                let l = lines.next().unwrap();
                body.push_str(l.strip_prefix('+').unwrap_or(l));
                body.push('\n');
            }
            staged.insert(p, Some(body));
            continue;
        }
        if let Some(name) = line.strip_prefix("*** Delete File: ") {
            let p = checked_path_mode(root, name, restricted)?;
            if !p.exists() {
                return Err(err(format!("file not found: {}", p.display())));
            }
            staged.insert(p, None);
            continue;
        }
        if let Some(name) = line.strip_prefix("*** Update File: ") {
            let p = checked_path_mode(root, name, restricted)?;
            let original = read_current(&p, &staged)?;
            let newline = crate::text::detect_dominant_newline(&original);
            let (bom, original_body) = original
                .strip_prefix('\u{feff}')
                .map_or(("", original.as_str()), |body| ("\u{feff}", body));
            let mut content = original_body.replace("\r\n", "\n");
            let mut move_to = None;
            while let Some(h) = lines.peek() {
                if let Some(to) = h.strip_prefix("*** Move to: ") {
                    let to = to.to_owned();
                    lines.next();
                    move_to = Some(checked_path_mode(root, &to, restricted)?);
                    continue;
                }
                if h.starts_with("*** ") {
                    break;
                }
                let h = lines.next().unwrap();
                if !h.starts_with("@@") {
                    return Err(err(format!(
                        "expected @@ hunk header in {}, got {h}",
                        p.display()
                    )));
                }
                let mut old = Vec::new();
                let mut new = Vec::new();
                while lines
                    .peek()
                    .is_some_and(|l| !l.starts_with("@@") && !l.starts_with("*** "))
                {
                    let l = lines.next().unwrap();
                    if let Some(v) = l.strip_prefix(' ') {
                        old.push(v.to_string());
                        new.push(v.to_string());
                    } else if let Some(v) = l.strip_prefix('-') {
                        old.push(v.to_string());
                    } else if let Some(v) = l.strip_prefix('+') {
                        new.push(v.to_string());
                    } else if l == "\\ No newline at end of file" {
                        continue;
                    } else {
                        return Err(err(format!("invalid hunk line in {}: {l}", p.display())));
                    }
                }
                let needle = old.join("\n");
                let replacement = new.join("\n");
                if old.is_empty() {
                    let had_final_newline = content.ends_with('\n');
                    if !content.is_empty() && !had_final_newline {
                        content.push('\n');
                    }
                    content.push_str(&replacement);
                    if had_final_newline {
                        content.push('\n');
                    }
                } else {
                    let matches = line_boundary_matches(&content, &needle);
                    let n = matches.len();
                    if n != 1 {
                        return Err(err(format!(
                            "hunk context matched {n} times in {}",
                            p.display()
                        )));
                    }
                    let start = matches[0];
                    let end = start + needle.len();
                    if new.is_empty() {
                        if end < content.len() && content.as_bytes()[end] == b'\n' {
                            content.replace_range(start..end + 1, "");
                        } else if start > 0 && content.as_bytes()[start - 1] == b'\n' {
                            content.replace_range(start - 1..end, "");
                        } else {
                            content.replace_range(start..end, "");
                        }
                    } else {
                        content.replace_range(start..end, &replacement);
                    }
                }
            }
            let content = format!("{}{}", bom, content.replace('\n', newline));
            if let Some(to) = move_to {
                staged.insert(p, None);
                staged.insert(to, Some(content));
            } else {
                staged.insert(p, Some(content));
            }
            continue;
        }
        return Err(err(format!("unknown patch directive: {line}")));
    }
    if !ended {
        return Err(err("missing *** End Patch"));
    }
    Ok(staged)
}

fn line_boundary_matches(content: &str, needle: &str) -> Vec<usize> {
    content
        .match_indices(needle)
        .filter_map(|(start, _)| {
            let end = start + needle.len();
            let begins_line = start == 0 || content.as_bytes().get(start - 1) == Some(&b'\n');
            let ends_line = end == content.len() || content.as_bytes().get(end) == Some(&b'\n');
            (begins_line && ends_line).then_some(start)
        })
        .collect()
}

fn patch_neighborhood(error: AthenaError, root: &Path, patch: &str) -> AthenaError {
    if error.to_string().contains("Live file neighborhood") {
        return error;
    }
    let message = error.to_string();
    let mut candidates: Vec<(PathBuf, String)> = Vec::new();
    let mut selected = None;
    for line in patch.lines() {
        if let Some(name) = line
            .strip_prefix("*** Update File: ")
            .or_else(|| line.strip_prefix("*** Delete File: "))
            .or_else(|| line.strip_prefix("*** Add File: "))
        {
            selected = checked_path(root, name)
                .ok()
                .filter(|path| path.is_file())
                .map(|path| {
                    candidates.push((path, String::new()));
                    candidates.len() - 1
                });
        } else if let Some(index) = selected {
            if let Some(context) = line.strip_prefix(' ').or_else(|| line.strip_prefix('-')) {
                candidates[index].1.push_str(context);
                candidates[index].1.push('\n');
            }
        }
    }
    let selected = candidates
        .iter()
        .position(|(path, _)| message.contains(&path.display().to_string()))
        .or_else(|| (!candidates.is_empty()).then_some(candidates.len().saturating_sub(1)));
    if let Some(index) = selected {
        let (path, context) = &candidates[index];
        if let Ok(bytes) = fs::read(path) {
            return neighborhood::attach(
                error,
                "apply_patch",
                path,
                &String::from_utf8_lossy(&bytes),
                context,
                None,
            );
        }
    }
    error
}

/// Install staged file contents atomically: temp files are prepared for every
/// path first, then swapped in with rollback of already-installed paths.
pub(crate) fn install_transaction(staged: BTreeMap<PathBuf, Option<String>>) -> Result<(), AthenaError> {
    let mut operations = Vec::new();
    for (p, content) in staged {
        if let Some(parent) = p.parent() {
            if let Err(error) = fs::create_dir_all(parent) {
                remove_temporary_operations(&operations);
                return Err(error.into());
            }
        }
        let id = uuid::Uuid::new_v4();
        let tmp = p.with_file_name(format!(".athena-patch-{id}.tmp"));
        let backup = p.with_file_name(format!(".athena-patch-{id}.bak"));
        if let Some(body) = content {
            if let Err(error) = fs::write(&tmp, body) {
                let _ = fs::remove_file(&tmp);
                remove_temporary_operations(&operations);
                return Err(error.into());
            }
        }
        operations.push((p, tmp, backup));
    }
    // Reconstruct whether each operation writes based on prepared temp existence.
    let mut completed = Vec::<(PathBuf, Option<PathBuf>)>::new();
    for (p, tmp, backup) in &operations {
        let exists = p.exists();
        let backup_path = if exists {
            if let Err(e) = fs::rename(p, backup) {
                rollback(&completed);
                remove_temporary_operations(&operations);
                return Err(e.into());
            }
            Some(backup.clone())
        } else {
            None
        };
        if tmp.exists() {
            if let Err(e) = fs::rename(tmp, p) {
                if let Some(b) = &backup_path {
                    let _ = fs::rename(b, p);
                }
                rollback(&completed);
                remove_temporary_operations(&operations);
                return Err(e.into());
            }
        }
        completed.push((p.clone(), backup_path));
    }
    remove_temporary_operations(&operations);
    for (_, b) in completed {
        if let Some(b) = b {
            let _ = fs::remove_file(b);
        }
    }
    Ok(())
}
fn remove_temporary_operations(operations: &[(PathBuf, PathBuf, PathBuf)]) {
    for (_, temporary, _) in operations {
        let _ = fs::remove_file(temporary);
    }
}
fn rollback(done: &[(PathBuf, Option<PathBuf>)]) {
    for (p, b) in done.iter().rev() {
        if p.exists() {
            let _ = fs::remove_file(p);
        }
        if let Some(b) = b {
            let _ = fs::rename(b, p);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_patch_stages_update_add_and_delete_without_mutation() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("existing"), "before\r\n").unwrap();
        fs::write(directory.path().join("gone"), "delete me\n").unwrap();
        let patch = "*** Begin Patch\n*** Update File: existing\n@@\n-before\n+after\n*** Add File: nested/new\n+created\n*** Delete File: gone\n*** End Patch";
        let staged = preview_patch(directory.path(), patch).unwrap();
        let root = crate::paths::strip_verbatim(&directory.path().canonicalize().unwrap());
        assert_eq!(staged[&root.join("existing")].as_deref(), Some("after\r\n"));
        assert_eq!(
            staged[&root.join("nested/new")].as_deref(),
            Some("created\n")
        );
        assert_eq!(staged[&root.join("gone")], None);
        assert_eq!(
            fs::read_to_string(root.join("existing")).unwrap(),
            "before\r\n"
        );
        assert_eq!(
            fs::read_to_string(root.join("gone")).unwrap(),
            "delete me\n"
        );
        assert!(!root.join("nested").exists());
        assert_eq!(fs::read_dir(root).unwrap().count(), 2);
    }

    #[test]
    fn patch_failure_locates_live_context_without_partial_writes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("existing");
        let original = format!(
            "{}fn important_anchor() {{\n    changed();\n}}\n",
            "unrelated\n".repeat(20)
        );
        fs::write(&path, &original).unwrap();
        let patch = "*** Begin Patch\n*** Add File: new\n+created\n*** Update File: existing\n@@\n fn important_anchor() {\n-    stale();\n+    new();\n }\n*** End Patch";
        let error = apply_patch(directory.path(), patch)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("Live file neighborhood")
                && error.contains("21:")
                && error.contains("changed();")
        );
        assert_eq!(fs::read_to_string(path).unwrap(), original);
        assert!(!directory.path().join("new").exists());
    }

    #[test]
    fn hunks_match_whole_lines_and_preserve_bom_and_final_newline() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.rs");
        fs::write(&path, "\u{feff}my_foo()\nfoo()\n").unwrap();
        let patch =
            "*** Begin Patch\n*** Update File: source.rs\n@@\n-foo()\n+bar()\n*** End Patch";
        apply_patch(directory.path(), patch).unwrap();
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            "\u{feff}my_foo()\nbar()\n"
        );
    }

    #[test]
    fn deletion_hunks_remove_one_line_separator_and_preserve_eof_state() {
        let directory = tempfile::tempdir().unwrap();
        for (name, source, patch, expected) in [
            (
                "middle",
                "a\nb\nc\n",
                "*** Begin Patch\n*** Update File: middle\n@@\n-b\n*** End Patch",
                "a\nc\n",
            ),
            (
                "last",
                "a\nb",
                "*** Begin Patch\n*** Update File: last\n@@\n-b\n*** End Patch",
                "a",
            ),
            (
                "only",
                "a\n",
                "*** Begin Patch\n*** Update File: only\n@@\n-a\n*** End Patch",
                "",
            ),
        ] {
            fs::write(directory.path().join(name), source).unwrap();
            apply_patch(directory.path(), patch).unwrap();
            assert_eq!(
                fs::read_to_string(directory.path().join(name)).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn pure_addition_inserts_newline_separated_lines_and_keeps_trailing_state() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.txt");
        fs::write(&path, "first").unwrap();
        let patch =
            "*** Begin Patch\n*** Update File: source.txt\n@@\n+second\n+third\n*** End Patch";
        apply_patch(directory.path(), patch).unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "first\nsecond\nthird");
    }

    #[test]
    fn dominant_ending_wins_over_a_single_stray_ending() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mixed.txt");
        // Mostly LF with one stray CRLF: the whole file used to be rewritten
        // to CRLF because detection only checked for the presence of "\r\n".
        fs::write(&path, "alpha\r\nline1\nline2\nline3\nline4\n").unwrap();
        let patch =
            "*** Begin Patch\n*** Update File: mixed.txt\n@@\n-line3\n+LINE3\n*** End Patch";
        apply_patch(directory.path(), patch).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "alpha\nline1\nline2\nLINE3\nline4\n"
        );
        // Mostly CRLF with one stray LF keeps the file CRLF-dominant.
        fs::write(&path, "a\r\nb\r\nc\r\nd\r\ne\n").unwrap();
        let patch = "*** Begin Patch\n*** Update File: mixed.txt\n@@\n-e\n+E\n*** End Patch";
        apply_patch(directory.path(), patch).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "a\r\nb\r\nc\r\nd\r\nE\r\n"
        );
    }

    #[test]
    fn binary_files_are_refused_with_a_clear_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("blob.bin");
        fs::write(&path, b"abc\x00def").unwrap();
        let patch = "*** Begin Patch\n*** Update File: blob.bin\n@@\n-abc\n+xyz\n*** End Patch";
        let error = apply_patch(directory.path(), patch).unwrap_err().to_string();
        assert!(error.contains("binary file") && error.contains("blob.bin"));
        assert_eq!(fs::read(path).unwrap(), b"abc\x00def");
    }
}
