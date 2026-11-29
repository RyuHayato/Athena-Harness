use athena_contract::AthenaError;
use std::path::{Component, Path, PathBuf};

/// Remove Windows' verbatim prefix without changing UNC paths into relative paths.
pub fn strip_verbatim(path: &Path) -> PathBuf {
    let raw = path.to_string_lossy();
    if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{unc}"))
    } else if let Some(plain) = raw.strip_prefix(r"\\?\") {
        PathBuf::from(plain)
    } else {
        path.to_path_buf()
    }
}

fn reject_drive_relative(path: &Path) -> Result<(), AthenaError> {
    if matches!(path.components().next(), Some(Component::Prefix(_))) && !path.has_root() {
        return Err(AthenaError::Tool {
            tool: "path".into(),
            message: "drive-relative paths are not allowed".into(),
        });
    }
    Ok(())
}

fn inside_root(root: &Path, candidate: &Path, writing: bool) -> Result<(), AthenaError> {
    let fail = || AthenaError::Tool {
        tool: "path".into(),
        message: "path escapes workspace through a symlink".into(),
    };
    let rel = candidate.strip_prefix(root).map_err(|_| fail())?;
    let mut prefix = root.to_path_buf();
    for component in rel.components() {
        prefix.push(component);
        match std::fs::symlink_metadata(&prefix) {
            Ok(meta) if meta.file_type().is_symlink() => {
                if writing && prefix == candidate {
                    return Err(AthenaError::Tool {
                        tool: "path".into(),
                        message: "writing through a symlink is not allowed".into(),
                    });
                }
                let target = match std::fs::canonicalize(&prefix) {
                    Ok(target) => strip_verbatim(&target),
                    Err(_) => {
                        let link =
                            strip_verbatim(&std::fs::read_link(&prefix).map_err(|_| fail())?);
                        let raw_target = if link.is_absolute() {
                            link
                        } else {
                            prefix.parent().unwrap_or(root).join(link)
                        };
                        let normalized = strip_verbatim(&lexical_normalize(&raw_target));
                        let mut existing = normalized.as_path();
                        while !existing.exists() {
                            existing = existing.parent().ok_or_else(fail)?;
                        }
                        strip_verbatim(&existing.canonicalize()?)
                            .join(normalized.strip_prefix(existing).unwrap_or(Path::new("")))
                    }
                };
                if !target.starts_with(root) {
                    return Err(fail());
                }
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                result.pop();
            }
            other => result.push(other.as_os_str()),
        }
    }
    result
}

/// Resolve a caller path against a workspace and optionally confine it there.
pub fn resolve(
    root: &Path,
    raw: &str,
    restricted: bool,
    must_exist: bool,
    writing: bool,
) -> Result<PathBuf, AthenaError> {
    let input = strip_verbatim(Path::new(raw));
    reject_drive_relative(&input)?;
    let root = strip_verbatim(&strip_verbatim(root).canonicalize()?);
    let candidate = if input.is_absolute() {
        strip_verbatim(&lexical_normalize(&input))
    } else {
        strip_verbatim(&lexical_normalize(&root.join(input)))
    };
    reject_drive_relative(&candidate)?;
    if restricted {
        if !candidate.starts_with(&root) {
            return Err(AthenaError::Tool {
                tool: "path".into(),
                message: "path escapes workspace".into(),
            });
        }
        inside_root(&root, &candidate, writing)?;
    }
    if must_exist {
        Ok(strip_verbatim(&candidate.canonicalize()?))
    } else {
        Ok(candidate)
    }
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), AthenaError> {
    let parent = path.parent().unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let name = format!(".athena-tmp-{}", uuid::Uuid::new_v4());
    let temporary = parent.join(name);
    let result = (|| -> Result<(), AthenaError> {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        replace_atomic(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

#[cfg(not(windows))]
fn replace_atomic(from: &Path, to: &Path) -> Result<(), AthenaError> {
    std::fs::rename(from, to)?;
    Ok(())
}

#[cfg(windows)]
fn replace_atomic(from: &Path, to: &Path) -> Result<(), AthenaError> {
    use std::os::windows::ffi::OsStrExt;
    let from: Vec<u16> = from.as_os_str().encode_wide().chain(Some(0)).collect();
    let to: Vec<u16> = to.as_os_str().encode_wide().chain(Some(0)).collect();
    const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x8;
    #[link(name = "Kernel32")]
    extern "system" {
        fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
    }
    // Both paths are generated from valid OS strings and the buffers are nul-terminated.
    let ok = unsafe {
        MoveFileExW(
            from.as_ptr(),
            to.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
