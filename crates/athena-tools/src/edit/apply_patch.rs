use super::neighborhood;
use athena_contract::AthenaError;
use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

fn err(s: impl Into<String>) -> AthenaError {
    AthenaError::Tool {
        tool: "apply_patch".into(),
        message: s.into(),
    }
}
fn checked_path(root: &Path, name: &str) -> Result<PathBuf, AthenaError> {
    let root = root.canonicalize()?;
    let given = Path::new(name);
    let p = if given.is_absolute() {
        given.to_path_buf()
    } else {
        root.join(given)
    };
    let relative = p
        .strip_prefix(&root)
        .map_err(|_| err("patch path escapes workspace"))?;
    if relative
        .components()
        .any(|c| matches!(c, Component::ParentDir | Component::Prefix(_)))
    {
        return Err(err("patch path escapes workspace"));
    }
    let mut ancestor = p.as_path();
    while !ancestor.exists() {
        ancestor = ancestor.parent().ok_or_else(|| err("invalid patch path"))?;
    }
    let canonical = ancestor.canonicalize()?;
    if !canonical.starts_with(&root) {
        return Err(err("patch path escapes workspace through a symlink"));
    }
    Ok(p)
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
    Ok(fs::read_to_string(p)?)
}

/// Apply the OpenAI structured patch format. Changes are staged in memory, then
/// installed through sibling temp files; any installation failure rolls back
/// every already-installed path.
pub fn apply_patch(root: impl AsRef<Path>, patch: &str) -> Result<(), AthenaError> {
    let root = root.as_ref();
    let staged = preview_patch(root, patch)?;
    install_transaction(staged).map_err(|error| patch_neighborhood(error, root, patch))
}

/// Stage and validate a complete patch without creating files or directories.
/// The returned map contains the proposed complete contents, or None for deletes.
pub fn preview_patch(
    root: impl AsRef<Path>,
    patch: &str,
) -> Result<BTreeMap<PathBuf, Option<String>>, AthenaError> {
    let root = root.as_ref().canonicalize()?;
    stage_patch(&root, patch).map_err(|error| patch_neighborhood(error, &root, patch))
}

fn stage_patch(root: &Path, patch: &str) -> Result<BTreeMap<PathBuf, Option<String>>, AthenaError> {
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
            let p = checked_path(&root, name)?;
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
            let p = checked_path(&root, name)?;
            if !p.exists() {
                return Err(err(format!("file not found: {}", p.display())));
            }
            staged.insert(p, None);
            continue;
        }
        if let Some(name) = line.strip_prefix("*** Update File: ") {
            let p = checked_path(&root, name)?;
            let original = read_current(&p, &staged)?;
            let newline = if original.contains("\r\n") {
                "\r\n"
            } else {
                "\n"
            };
            let mut content = original.replace("\r\n", "\n");
            let mut move_to = None;
            while let Some(h) = lines.peek() {
                if let Some(to) = h.strip_prefix("*** Move to: ") {
                    let to = to.to_owned();
                    lines.next();
                    move_to = Some(checked_path(&root, &to)?);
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
                    content.push_str(&replacement);
                } else {
                    let n = content.matches(&needle).count();
                    if n != 1 {
                        return Err(err(format!(
                            "hunk context matched {n} times in {}",
                            p.display()
                        )));
                    }
                    content = content.replacen(&needle, &replacement, 1);
                }
            }
            let content = content.replace('\n', newline);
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

fn install_transaction(staged: BTreeMap<PathBuf, Option<String>>) -> Result<(), AthenaError> {
    let mut operations = Vec::new();
    for (p, content) in staged {
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        let id = uuid::Uuid::new_v4();
        let tmp = p.with_file_name(format!(".athena-patch-{id}.tmp"));
        let backup = p.with_file_name(format!(".athena-patch-{id}.bak"));
        if let Some(body) = content {
            fs::write(&tmp, body)?;
        }
        operations.push((p, tmp, backup));
    }
    // Reconstruct whether each operation writes based on prepared temp existence.
    let mut completed = Vec::<(PathBuf, Option<PathBuf>)>::new();
    for (p, tmp, backup) in operations {
        let exists = p.exists();
        let backup_path = if exists {
            if let Err(e) = fs::rename(&p, &backup) {
                rollback(&completed);
                return Err(e.into());
            }
            Some(backup.clone())
        } else {
            None
        };
        if tmp.exists() {
            if let Err(e) = fs::rename(&tmp, &p) {
                if let Some(b) = &backup_path {
                    let _ = fs::rename(b, &p);
                }
                rollback(&completed);
                return Err(e.into());
            }
        }
        completed.push((p, backup_path));
    }
    for (_, b) in completed {
        if let Some(b) = b {
            let _ = fs::remove_file(b);
        }
    }
    Ok(())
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
        let root = directory.path().canonicalize().unwrap();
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
}
