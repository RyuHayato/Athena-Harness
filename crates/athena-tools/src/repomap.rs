use crate::truncator::smart_truncate;
use ignore::{overrides::OverrideBuilder, WalkBuilder};
use regex::{Regex, RegexBuilder};
use std::path::Path;

const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
const MAX_GREP_BYTES: usize = 128 * 1024;

#[derive(Clone, Debug)]
pub struct GrepOptions<'a> {
    pub path: Option<&'a Path>,
    pub include: Option<&'a str>,
    pub case_insensitive: bool,
    pub context_lines: usize,
    pub max_results: usize,
}
impl Default for GrepOptions<'_> {
    fn default() -> Self {
        Self {
            path: None,
            include: None,
            case_insensitive: false,
            context_lines: 0,
            max_results: 200,
        }
    }
}

fn walker(root: &Path) -> WalkBuilder {
    let mut builder = WalkBuilder::new(root);
    builder
        .hidden(false)
        .follow_links(false)
        .max_filesize(Some(MAX_FILE_BYTES));
    builder.filter_entry(|entry| {
        let name = entry.file_name().to_string_lossy();
        name != ".git" && name != ".harness"
    });
    builder
}
fn forward_relative(root: &Path, path: &Path) -> String {
    let root = crate::paths::strip_verbatim(root);
    let path = crate::paths::strip_verbatim(path);
    let relative = path.strip_prefix(&root).unwrap_or(&path);
    relative.to_string_lossy().replace('\\', "/")
}
fn selected_root(root: &Path, path: Option<&Path>) -> Result<std::path::PathBuf, String> {
    let selected = path
        .map_or_else(
            || crate::paths::resolve(root, ".", true, true, false),
            |path| crate::paths::resolve(root, &path.to_string_lossy(), true, true, false),
        )
        .map_err(|error| error.to_string())?;
    Ok(selected)
}

pub fn grep_search(root: impl AsRef<Path>, pattern: &str) -> Result<Vec<String>, String> {
    grep_search_with_options(root.as_ref(), pattern, GrepOptions::default())
}

pub fn grep_search_with_options(
    root: &Path,
    pattern: &str,
    options: GrepOptions<'_>,
) -> Result<Vec<String>, String> {
    let regex = RegexBuilder::new(pattern)
        .case_insensitive(options.case_insensitive)
        .build()
        .map_err(|error| error.to_string())?;
    let selected = selected_root(root, options.path)?;
    let root_abs =
        crate::paths::strip_verbatim(&root.canonicalize().unwrap_or_else(|_| root.to_path_buf()));
    let selected_abs = selected.clone();
    let mut walk = walker(&selected);
    if let Some(include) = options.include {
        let mut overrides = OverrideBuilder::new(&selected);
        overrides.add(include).map_err(|error| error.to_string())?;
        walk.overrides(overrides.build().map_err(|error| error.to_string())?);
    }
    let context = options.context_lines.min(20);
    let limit = options.max_results.min(10_000);
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut rendered = String::new();
    let mut result_count = 0;
    'entries: for entry in walk.build() {
        let entry = entry.map_err(|error| error.to_string())?;
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(entry.path()) else {
            continue;
        };
        let lines: Vec<&str> = text.lines().collect();
        for (index, line) in lines.iter().enumerate() {
            if !regex.is_match(line) {
                continue;
            }
            let relative = entry.path().strip_prefix(&root_abs).unwrap_or_else(|_| {
                entry
                    .path()
                    .strip_prefix(&selected_abs)
                    .unwrap_or(entry.path())
            });
            let display = relative.to_string_lossy().replace('\\', "/");
            let begin = index.saturating_sub(context);
            let end = (index + context + 1).min(lines.len());
            for (row, line) in lines.iter().enumerate().take(end).skip(begin) {
                let marker = if row == index { ':' } else { '-' };
                let item = format!("{display}{marker}{}{marker}{}", row + 1, line);
                if rendered.len().saturating_add(item.len() + 1) > MAX_GREP_BYTES {
                    if rendered.is_empty() {
                        rendered = smart_truncate(&item, MAX_GREP_BYTES);
                        rendered.push('\n');
                    }
                    break 'entries;
                }
                rendered.push_str(&item);
                rendered.push('\n');
            }
            result_count += 1;
            if result_count >= limit {
                break 'entries;
            }
        }
    }
    if rendered.len() > MAX_GREP_BYTES {
        rendered = smart_truncate(&rendered, MAX_GREP_BYTES);
    }
    Ok(rendered.lines().map(str::to_owned).collect())
}

pub fn glob_search(
    root: &Path,
    path: Option<&Path>,
    pattern: &str,
    max_results: usize,
) -> Result<Vec<String>, String> {
    let selected = selected_root(root, path)?;
    let mut overrides = OverrideBuilder::new(&selected);
    overrides.add(pattern).map_err(|error| error.to_string())?;
    let mut walk = walker(&selected);
    walk.overrides(overrides.build().map_err(|error| error.to_string())?);
    let root_abs =
        crate::paths::strip_verbatim(&root.canonicalize().unwrap_or_else(|_| root.to_path_buf()));
    let limit = max_results.min(10_000);
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut paths = Vec::new();
    for entry in walk.build() {
        let entry = entry.map_err(|error| error.to_string())?;
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        paths.push(forward_relative(&root_abs, entry.path()));
        if paths.len() >= limit {
            break;
        }
    }
    paths.sort();
    Ok(paths)
}

pub fn generate_repo_map(root: impl AsRef<Path>, budget: usize) -> String {
    let re = Regex::new(
        r"^\s*(?:(?:pub(?:\([^)]*\))?|export)\s+)*(?:async\s+)?(?:struct|enum|trait|fn|func|interface|class|def)\s+[A-Za-z_][A-Za-z0-9_]*.*",
    ).unwrap();
    let root = root.as_ref();
    let mut found = Vec::new();
    for entry in walker(root).build().flatten() {
        let p = entry.path();
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        let ext = p.extension().and_then(|x| x.to_str()).unwrap_or("");
        if !["rs", "ts", "tsx", "py", "go"].contains(&ext) {
            continue;
        }
        if let Ok(text) = std::fs::read_to_string(p) {
            let display = forward_relative(root, p);
            for line in text.lines() {
                if re.is_match(line) {
                    found.push(format!("{display}: {}", line.trim()));
                }
            }
        }
    }
    found.sort();
    let mut out = String::new();
    for line in found {
        if out.len() + line.len() + 1 > budget {
            break;
        }
        out.push_str(&line);
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grep_and_glob_are_bounded_relative_and_ignore_internal_dirs() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("src")).unwrap();
        std::fs::create_dir_all(dir.path().join(".harness")).unwrap();
        std::fs::write(dir.path().join("src/main.rs"), "Needle here\nother\n").unwrap();
        std::fs::write(dir.path().join(".harness/hidden.rs"), "needle secret\n").unwrap();
        let options = GrepOptions {
            include: Some("*.rs"),
            case_insensitive: true,
            context_lines: 1,
            max_results: 5,
            ..Default::default()
        };
        let results = grep_search_with_options(dir.path(), "needle", options).unwrap();
        assert!(results.iter().any(|line| line.starts_with("src/main.rs:")));
        assert!(!results.iter().any(|line| line.contains("secret")));
        assert_eq!(
            glob_search(dir.path(), None, "*.rs", 20).unwrap(),
            vec!["src/main.rs"]
        );
    }
}
