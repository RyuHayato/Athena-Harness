use ignore::WalkBuilder;
use regex::Regex;
use std::path::Path;
pub fn grep_search(root: impl AsRef<Path>, pattern: &str) -> Result<Vec<String>, String> {
    let re = Regex::new(pattern).map_err(|e| e.to_string())?;
    let mut hits = Vec::new();
    for entry in WalkBuilder::new(root).hidden(false).build() {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.file_type().is_some_and(|t| t.is_file()) {
            continue;
        }
        if let Ok(text) = std::fs::read_to_string(entry.path()) {
            for (i, line) in text.lines().enumerate() {
                if re.is_match(line) {
                    hits.push(format!("{}:{}:{}", entry.path().display(), i + 1, line));
                }
            }
        }
    }
    Ok(hits)
}
pub fn generate_repo_map(root: impl AsRef<Path>, budget: usize) -> String {
    let re = Regex::new(
        r"^\s*(?:(?:pub(?:\([^)]*\))?|export)\s+)*(?:async\s+)?(?:struct|enum|trait|fn|func|interface|class|def)\s+[A-Za-z_][A-Za-z0-9_]*.*",
    ).unwrap();
    let mut found = Vec::new();
    for entry in WalkBuilder::new(root).hidden(false).build().flatten() {
        let p = entry.path();
        if !entry.file_type().is_some_and(|t| t.is_file()) {
            continue;
        }
        let ext = p.extension().and_then(|x| x.to_str()).unwrap_or("");
        if !["rs", "ts", "tsx", "py", "go"].contains(&ext) {
            continue;
        }
        if let Ok(text) = std::fs::read_to_string(p) {
            for l in text.lines() {
                if re.is_match(l) {
                    found.push(format!("{}: {}", p.display(), l.trim()));
                }
            }
        }
    }
    found.sort();
    let mut out = String::new();
    for l in found {
        if out.len() + l.len() + 1 > budget {
            break;
        }
        out.push_str(&l);
        out.push('\n');
    }
    out
}
