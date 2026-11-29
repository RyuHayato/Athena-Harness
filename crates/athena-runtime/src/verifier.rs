//! SHA-256 guard for protected test and CI files.
use athena_contract::AthenaError;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use walkdir::{DirEntry, WalkDir};

#[derive(Clone, Debug, Default)]
pub struct ProtectedFileVerifier {
    root: PathBuf,
    baseline: BTreeMap<String, String>,
}
impl ProtectedFileVerifier {
    /// Capture the protected-file baseline before implementation begins.
    pub fn snapshot(root: impl AsRef<Path>) -> Result<Self, AthenaError> {
        let root = root.as_ref().canonicalize()?;
        let baseline = digests(&root)?;
        Ok(Self { root, baseline })
    }
    pub fn baseline(&self) -> &BTreeMap<String, String> {
        &self.baseline
    }
    /// Return deleted, added, or changed protected paths, except explicitly approved paths.
    pub fn differences(
        &self,
        root: impl AsRef<Path>,
        approved_paths: &[PathBuf],
    ) -> Result<Vec<String>, AthenaError> {
        let root = root.as_ref().canonicalize()?;
        if root != self.root {
            return Err(AthenaError::Config(
                "protected-file baseline belongs to a different workspace".into(),
            ));
        }
        let current = digests(&root)?;
        let approved: Vec<String> = approved_paths
            .iter()
            .map(|p| {
                p.strip_prefix(&root)
                    .map(normalize_approved)
                    .unwrap_or_else(|_| normalize_approved(p))
            })
            .collect();
        let mut changed = Vec::new();
        for (path, old) in &self.baseline {
            let is_approved = approved
                .iter()
                .any(|a| path == a || path.starts_with(&format!("{}/", a)));
            if !is_approved && current.get(path) != Some(old) {
                changed.push(path.clone());
            }
        }
        for path in current.keys() {
            let is_approved = approved
                .iter()
                .any(|a| path == a || path.starts_with(&format!("{}/", a)));
            if !is_approved && !self.baseline.contains_key(path) {
                changed.push(path.clone());
            }
        }
        changed.sort();
        changed.dedup();
        Ok(changed)
    }
    pub fn verify(
        &self,
        root: impl AsRef<Path>,
        approved_paths: &[PathBuf],
    ) -> Result<(), AthenaError> {
        let changed = self.differences(root, approved_paths)?;
        if changed.is_empty() {
            Ok(())
        } else {
            Err(AthenaError::VerificationBlocked {
                reason: "protected tests or CI files changed during implementation".into(),
                tampered_files: changed,
            })
        }
    }
}
fn normalize_approved(path: &Path) -> String {
    path.to_string_lossy()
        .replace('\\', "/")
        .trim_start_matches("./")
        .to_owned()
}
fn ignored(entry: &DirEntry) -> bool {
    if !entry.file_type().is_dir() {
        return false;
    }
    matches!(
        entry.file_name().to_str(),
        Some(".git" | "target" | "node_modules" | ".harness")
    )
}
fn protected(path: &Path) -> bool {
    let s = path.to_string_lossy().replace('\\', "/");
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    (name.contains("test") && name.ends_with(".rs"))
        || name.contains(".test.")
        || name.contains(".spec.")
        || s.starts_with(".github/workflows/")
}
fn digests(root: &Path) -> Result<BTreeMap<String, String>, AthenaError> {
    let mut out = BTreeMap::new();
    for entry in WalkDir::new(root)
        .follow_links(false)
        .into_iter()
        .filter_entry(|e| !ignored(e))
    {
        let entry = entry.map_err(|e| AthenaError::Io(std::io::Error::other(e.to_string())))?;
        if !entry.file_type().is_file() {
            continue;
        }
        let relative = entry
            .path()
            .strip_prefix(root)
            .map_err(|e| AthenaError::Config(e.to_string()))?;
        if !protected(relative) {
            continue;
        }
        let bytes = std::fs::read(entry.path())?;
        let digest = Sha256::digest(bytes);
        out.insert(
            relative.to_string_lossy().replace('\\', "/"),
            hex::encode(digest),
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn detects_test_and_workflow_tampering_and_approval() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path();
        std::fs::create_dir_all(root.join("tests")).unwrap();
        std::fs::create_dir_all(root.join(".github/workflows")).unwrap();
        std::fs::write(root.join("tests/sample_test.rs"), "assert!(true);").unwrap();
        std::fs::write(root.join(".github/workflows/ci.yml"), "on: push\n").unwrap();
        let v = ProtectedFileVerifier::snapshot(root).unwrap();
        std::fs::write(root.join("tests/sample_test.rs"), "// removed assertion\n").unwrap();
        let err = v.verify(root, &[]).unwrap_err();
        assert!(matches!(err, AthenaError::VerificationBlocked { .. }));
        v.verify(root, &[PathBuf::from("tests/sample_test.rs")])
            .unwrap();
        std::fs::remove_file(root.join(".github/workflows/ci.yml")).unwrap();
        assert_eq!(
            v.differences(root, &[PathBuf::from("tests/sample_test.rs")])
                .unwrap(),
            vec![".github/workflows/ci.yml"]
        );
    }
}
