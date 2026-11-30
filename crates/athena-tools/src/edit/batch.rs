//! Multi-file atomic transaction editing.
//!
//! Every operation is computed in memory first (chained operations on the same
//! file see the result of earlier operations). If any operation fails, the
//! error carries the failing index plus a live `line:hash|` neighborhood and
//! zero bytes reach the disk; installation reuses the patch transaction with
//! rollback.

use super::{apply_patch, hashline, neighborhood, str_replace};
use athena_contract::AthenaError;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn err(message: impl Into<String>) -> AthenaError {
    AthenaError::Tool {
        tool: "batch_edit".into(),
        message: message.into(),
    }
}

/// A fully validated transaction: complete new contents per path, or `None`
/// for deletions (reserved for future kinds).
#[derive(Debug)]
pub struct BatchPlan {
    pub staged: BTreeMap<PathBuf, Option<String>>,
}

/// Compute the complete result of every operation in memory without touching
/// the disk. Any failure aborts the whole batch.
pub fn plan_batch(
    root: &Path,
    operations: &[Value],
    restricted: bool,
) -> Result<BatchPlan, AthenaError> {
    let root = crate::paths::strip_verbatim(&root.canonicalize().map_err(|error| err(error.to_string()))?);
    let mut staged: BTreeMap<PathBuf, Option<String>> = BTreeMap::new();
    for (index, operation) in operations.iter().enumerate() {
        plan_operation(&root, operation, restricted, &mut staged).map_err(|error| {
            let message = error.to_string();
            let body = if message.contains("Live file neighborhood") {
                format!("batch operation {index} failed:\n{message}")
            } else {
                format!("batch operation {index} failed: {message}")
            };
            err(body)
        })?;
    }
    Ok(BatchPlan { staged })
}

fn stage_path(root: &Path, path: &Path, restricted: bool) -> Result<PathBuf, AthenaError> {
    if !restricted {
        return Ok(path.to_path_buf());
    }
    let mut ancestor = path;
    let mut suffix = Vec::new();
    loop {
        match std::fs::symlink_metadata(ancestor) {
            Ok(_) => {
                let mut resolved = match ancestor.canonicalize() {
                    Ok(resolved) => crate::paths::strip_verbatim(&resolved),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(path.to_path_buf());
                    }
                    Err(error) => return Err(error.into()),
                };
                for component in suffix.iter().rev() {
                    resolved.push(component);
                }
                if !resolved.starts_with(root) {
                    return Err(AthenaError::Tool {
                        tool: "path".into(),
                        message: "path escapes workspace through a symlink".into(),
                    });
                }
                return Ok(resolved);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = ancestor.file_name() else {
                    return Ok(path.to_path_buf());
                };
                suffix.push(name.to_os_string());
                let Some(parent) = ancestor.parent() else {
                    return Ok(path.to_path_buf());
                };
                ancestor = parent;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn plan_operation(
    root: &Path,
    operation: &Value,
    restricted: bool,
    staged: &mut BTreeMap<PathBuf, Option<String>>,
) -> Result<(), AthenaError> {
    let object = operation
        .as_object()
        .ok_or_else(|| err("each operation must be an object"))?;
    let kind = object
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(|| err("each operation requires a kind"))?;
    let raw_path = object
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| err("each operation requires a path"))?;
    if !matches!(kind, "write" | "str_replace" | "hashline") {
        return Err(err(format!("unknown operation kind: {kind}")));
    }
    let normalized = crate::paths::resolve(root, raw_path, restricted, false, true)?;
    let mut path = stage_path(root, &normalized, restricted)?;
    let current = match staged.get(&path) {
        Some(existing) => {
            let current = existing.clone();
            if let Some(text) = &current {
                if crate::text::is_binary(text.as_bytes()) {
                    return Err(err(format!(
                        "refusing to edit binary file: {} ({} bytes)",
                        path.display(),
                        text.len()
                    )));
                }
            }
            current
        }
        None => {
            let disk_path = if kind == "write" {
                path.clone()
            } else {
                crate::paths::resolve(root, raw_path, restricted, true, true)?
            };
            path = stage_path(root, &disk_path, restricted)?;
            if let Some(existing) = staged.get(&path) {
                let current = existing.clone();
                if let Some(text) = &current {
                    if crate::text::is_binary(text.as_bytes()) {
                        return Err(err(format!(
                            "refusing to edit binary file: {} ({} bytes)",
                            path.display(),
                            text.len()
                        )));
                    }
                }
                current
            } else {
                match std::fs::read(&disk_path) {
                    Ok(bytes) => {
                        if crate::text::is_binary(&bytes) {
                            return Err(err(format!(
                                "refusing to edit binary file: {} ({} bytes)",
                                disk_path.display(),
                                bytes.len()
                            )));
                        }
                        Some(String::from_utf8(bytes).map_err(|error| err(error.to_string()))?)
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => return Err(error.into()),
                }
            }
        }
    };
    let next = match kind {
        "write" => {
            let overwrite = object
                .get("overwrite")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            if current.is_some() && !overwrite {
                return Err(err(format!(
                    "file already exists and overwrite is false: {}",
                    path.display()
                )));
            }
            let content = object
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| err("write requires content"))?;
            Some(content.to_owned())
        }
        "str_replace" => {
            let current =
                current.ok_or_else(|| err(format!("file not found: {}", path.display())))?;
            let old = object
                .get("old_string")
                .and_then(Value::as_str)
                .ok_or_else(|| err("str_replace requires old_string"))?;
            let new = object
                .get("new_string")
                .and_then(Value::as_str)
                .ok_or_else(|| err("str_replace requires new_string"))?;
            let result = str_replace::preview_replace(&current, old, new)
                .map_err(|error| attach(error, &path, &current, old))?;
            Some(result)
        }
        "hashline" => {
            let current =
                current.ok_or_else(|| err(format!("file not found: {}", path.display())))?;
            let edits = parse_hash_operation(object)?;
            let result = hashline::apply_hashline_edits_in_memory(&path, &current, &edits)
                .map_err(|error| attach(error, &path, &current, ""))?;
            Some(result)
        }
        other => return Err(err(format!("unknown operation kind: {other}"))),
    };
    staged.insert(path, next);
    Ok(())
}

fn attach(error: AthenaError, path: &Path, current: &str, needle: &str) -> AthenaError {
    neighborhood::attach(error, "batch_edit", path, current, needle, None)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchHashEditArgs {
    operation: String,
    start_line: usize,
    start_hash: String,
    end_line: Option<usize>,
    end_hash: Option<String>,
    #[serde(default)]
    replacement: String,
}

const HASH_EDIT_KEYS: [&str; 6] = [
    "operation",
    "start_line",
    "start_hash",
    "end_line",
    "end_hash",
    "replacement",
];

fn parse_hash_operation(
    object: &Map<String, Value>,
) -> Result<Vec<hashline::HashEdit>, AthenaError> {
    let items: Vec<Value> = if let Some(edits) = object.get("edits") {
        if HASH_EDIT_KEYS.iter().any(|key| object.get(*key).is_some()) {
            return Err(err("provide either edits or a single edit, not both"));
        }
        let edits = edits
            .as_array()
            .ok_or_else(|| err("edits must be an array"))?;
        if edits.is_empty() {
            return Err(err("edits must not be empty"));
        }
        edits.clone()
    } else {
        // Single-edit form: only copy the recognized fields so unrelated
        // operation keys (kind, path) do not trip deny_unknown_fields.
        let mut single = Map::new();
        for key in HASH_EDIT_KEYS {
            if let Some(value) = object.get(key) {
                single.insert(key.to_owned(), value.clone());
            }
        }
        vec![Value::Object(single)]
    };
    items
        .into_iter()
        .map(|item| {
            let parsed: BatchHashEditArgs =
                serde_json::from_value(item).map_err(|error| err(error.to_string()))?;
            let kind = match parsed.operation.as_str() {
                "replace_range" => hashline::HashEditKind::ReplaceRange,
                "insert_after" => hashline::HashEditKind::InsertAfter,
                "delete_range" => hashline::HashEditKind::DeleteRange,
                _ => {
                    return Err(err(format!(
                        "unknown hashline operation: {}",
                        parsed.operation
                    )))
                }
            };
            Ok(hashline::HashEdit {
                kind,
                start_line: parsed.start_line,
                start_hash: parsed.start_hash,
                end_line: parsed.end_line,
                end_hash: parsed.end_hash,
                replacement: parsed.replacement,
            })
        })
        .collect()
}

/// Install a validated plan atomically; any install failure rolls back every
/// already-installed path. Returns the number of touched paths.
pub fn apply_plan(plan: BatchPlan) -> Result<usize, AthenaError> {
    let count = plan.staged.len();
    apply_patch::install_transaction(plan.staged)?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edit::read_file::line_hash;
    use serde_json::json;

    fn op(kind: &str, path: &str, extra: Value) -> Value {
        let mut object = json!({"kind": kind, "path": path});
        let extra = extra.as_object().expect("object").clone();
        if let Some(map) = object.as_object_mut() {
            for (key, value) in extra {
                map.insert(key, value);
            }
        }
        object
    }

    #[test]
    fn chained_operations_on_one_file_compose_in_memory() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("code.txt");
        std::fs::write(&file, "alpha\r\nbeta\r\ngamma\r\n").unwrap();
        let root = directory.path().to_path_buf();
        let operations = vec![
            op(
                "str_replace",
                "code.txt",
                json!({"old_string":"alpha","new_string":"ALPHA"}),
            ),
            op(
                "hashline",
                "code.txt",
                json!({"operation":"replace_range","start_line":2,"start_hash":line_hash("beta"),"replacement":"beta\nbeta2"}),
            ),
            op(
                "str_replace",
                "code.txt",
                json!({"old_string":"gamma","new_string":"GAMMA"}),
            ),
        ];
        let plan = plan_batch(&root, &operations, true).unwrap();
        let canonical = crate::paths::strip_verbatim(&root.canonicalize().unwrap());
        assert_eq!(
            plan.staged[&canonical.join("code.txt")].as_deref(),
            Some("ALPHA\r\nbeta\r\nbeta2\r\nGAMMA\r\n")
        );
        // Nothing reached the disk during planning.
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            "alpha\r\nbeta\r\ngamma\r\n"
        );
        assert_eq!(apply_plan(plan).unwrap(), 1);
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            "ALPHA\r\nbeta\r\nbeta2\r\nGAMMA\r\n"
        );
    }

    #[test]
    fn any_failure_reports_the_index_with_neighborhood_and_writes_nothing() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("a.txt"), "one\n").unwrap();
        std::fs::write(directory.path().join("c.txt"), "three\n").unwrap();
        let root = directory.path().to_path_buf();
        let operations = vec![
            op("write", "b.txt", json!({"content":"two\n"})),
            op(
                "str_replace",
                "b.txt",
                json!({"old_string":"two","new_string":"TWO"}),
            ),
            op(
                "str_replace",
                "a.txt",
                json!({"old_string":"one","new_string":"ONE"}),
            ),
            op(
                "str_replace",
                "c.txt",
                json!({"old_string":"missing","new_string":"X"}),
            ),
        ];
        let error = plan_batch(&root, &operations, true)
            .unwrap_err()
            .to_string();
        assert!(error.contains("batch operation 3 failed"), "{error}");
        assert!(error.contains("Live file neighborhood") && error.contains("1:"), "{error}");
        assert!(!directory.path().join("b.txt").exists());
        assert_eq!(
            std::fs::read_to_string(directory.path().join("a.txt")).unwrap(),
            "one\n"
        );
        assert_eq!(
            std::fs::read_to_string(directory.path().join("c.txt")).unwrap(),
            "three\n"
        );
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 2);
    }

    #[test]
    fn stale_hashline_anchor_names_the_failing_operation() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("f.txt"), "a\nb\n").unwrap();
        let root = directory.path().to_path_buf();
        let operations = vec![
            op(
                "hashline",
                "f.txt",
                json!({"operation":"replace_range","start_line":1,"start_hash":line_hash("a"),"replacement":"A"}),
            ),
            op(
                "hashline",
                "f.txt",
                json!({"operation":"replace_range","start_line":2,"start_hash":"00","replacement":"B"}),
            ),
        ];
        let error = plan_batch(&root, &operations, true)
            .unwrap_err()
            .to_string();
        assert!(error.contains("batch operation 1 failed"), "{error}");
        assert!(error.contains("Stale") || error.contains("stale"), "{error}");
        assert!(error.contains("2:"));
        assert_eq!(
            std::fs::read_to_string(directory.path().join("f.txt")).unwrap(),
            "a\nb\n"
        );
    }

    #[test]
    fn write_operations_create_nested_paths_and_honor_confinement() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_path_buf();
        let operations = vec![op(
            "write",
            "nested/deep/new.txt",
            json!({"content":"created\n"}),
        )];
        let plan = plan_batch(&root, &operations, true).unwrap();
        let canonical = crate::paths::strip_verbatim(&root.canonicalize().unwrap());
        assert_eq!(
            plan.staged[&canonical.join("nested/deep/new.txt")].as_deref(),
            Some("created\n")
        );
        assert!(!directory.path().join("nested").exists());
        let escape = vec![op("write", "../outside.txt", json!({"content":"x"}))];
        assert!(plan_batch(&root, &escape, true).is_err());
        let missing_edit = vec![op("hashline", "new.txt", json!({}))];
        assert!(plan_batch(&root, &missing_edit, true)
            .unwrap_err()
            .to_string()
            .contains("batch operation 0 failed"));
    }

    #[test]
    fn staged_create_can_be_edited_by_str_replace_and_hashline() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_path_buf();
        let operations = vec![
            op("write", "unused/../new.txt", json!({"content":"alpha\nbeta\n"})),
            op(
                "str_replace",
                "new.txt",
                json!({"old_string":"alpha","new_string":"ALPHA"}),
            ),
            op(
                "hashline",
                "./new.txt",
                json!({"operation":"replace_range","start_line":2,"start_hash":line_hash("beta"),"replacement":"BETA"}),
            ),
        ];
        let plan = plan_batch(&root, &operations, true).unwrap();
        let canonical = crate::paths::strip_verbatim(&root.canonicalize().unwrap());
        assert_eq!(
            plan.staged[&canonical.join("new.txt")].as_deref(),
            Some("ALPHA\nBETA\n")
        );
        assert!(!directory.path().join("new.txt").exists());
        assert_eq!(apply_plan(plan).unwrap(), 1);
        assert_eq!(
            std::fs::read_to_string(directory.path().join("new.txt")).unwrap(),
            "ALPHA\nBETA\n"
        );
    }

    #[test]
    fn staged_create_aliases_resolve_to_one_confined_target() {
        let directory = tempfile::tempdir().unwrap();
        let real = directory.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let alias = directory.path().join("alias");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        #[cfg(windows)]
        if std::os::windows::fs::symlink_dir(&real, &alias).is_err() {
            return;
        }

        let root = directory.path().to_path_buf();
        let operations = vec![
            op("write", "alias/new.txt", json!({"content":"before\n"})),
            op(
                "str_replace",
                "real/new.txt",
                json!({"old_string":"before","new_string":"after"}),
            ),
        ];
        let plan = plan_batch(&root, &operations, true).unwrap();
        let canonical = crate::paths::strip_verbatim(&root.canonicalize().unwrap());
        assert_eq!(plan.staged.len(), 1);
        assert_eq!(
            plan.staged[&canonical.join("real/new.txt")].as_deref(),
            Some("after\n")
        );
        assert!(!real.join("new.txt").exists());
    }

    #[test]
    fn staged_binary_content_is_still_refused_by_edit_operations() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_path_buf();
        let operations = vec![
            op("write", "binary.txt", json!({"content":"abc\0def"})),
            op(
                "str_replace",
                "binary.txt",
                json!({"old_string":"abc","new_string":"xyz"}),
            ),
        ];
        let error = plan_batch(&root, &operations, true).unwrap_err().to_string();
        assert!(error.contains("binary file") && error.contains("binary.txt"));
        assert!(!directory.path().join("binary.txt").exists());
    }

    #[test]
    fn unknown_kind_missing_fields_and_edits_shapes_are_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_path_buf();
        let unknown = vec![op("rm_rf", "x.txt", json!({}))];
        assert!(plan_batch(&root, &unknown, true)
            .unwrap_err()
            .to_string()
            .contains("unknown operation kind"));
        let no_content = vec![op("write", "x.txt", json!({}))];
        assert!(plan_batch(&root, &no_content, true)
            .unwrap_err()
            .to_string()
            .contains("write requires content"));
        std::fs::write(directory.path().join("h.txt"), "one\n").unwrap();
        let ambiguous = vec![op(
            "hashline",
            "h.txt",
            json!({"operation":"replace_range","start_line":1,"start_hash":line_hash("one"),"edits":[]}),
        )];
        assert!(plan_batch(&root, &ambiguous, true)
            .unwrap_err()
            .to_string()
            .contains("not both"));
        let batched = vec![op(
            "hashline",
            "h.txt",
            json!({"edits":[{"operation":"delete_range","start_line":1,"start_hash":line_hash("one")}]}),
        )];
        let plan = plan_batch(&root, &batched, true).unwrap();
        let canonical = crate::paths::strip_verbatim(&root.canonicalize().unwrap());
        assert_eq!(plan.staged[&canonical.join("h.txt")].as_deref(), Some(""));
    }
}
