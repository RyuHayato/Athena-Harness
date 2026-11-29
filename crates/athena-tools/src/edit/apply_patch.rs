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
    let root = root.as_ref().canonicalize()?;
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
                    return Err(err(format!("expected @@ hunk header, got {h}")));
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
                        return Err(err(format!("invalid hunk line: {l}")));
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
    install_transaction(staged)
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
