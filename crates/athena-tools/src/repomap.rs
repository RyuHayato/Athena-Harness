use crate::truncator::smart_truncate;
use ignore::{overrides::OverrideBuilder, WalkBuilder};
use regex::{Regex, RegexBuilder};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::OnceLock;

mod pagination;
pub use pagination::{glob_search_page, grep_search_page, SearchPage};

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
        let Ok(bytes) = std::fs::read(entry.path()) else {
            continue;
        };
        // NUL-containing files often decode as UTF-8; never match inside them.
        if crate::text::is_binary(&bytes) {
            continue;
        }
        let Ok(text) = String::from_utf8(bytes) else {
            continue;
        };
        let lines: Vec<&str> = text.lines().collect();
        let mut last_emitted: Option<usize> = None;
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
                // Overlapping context windows of nearby matches must not
                // duplicate the same file row.
                if last_emitted.is_some_and(|last| row <= last) {
                    continue;
                }
                let marker = if row == index { ':' } else { '-' };
                let item = format!("{display}{marker}{}{marker}{}", row + 1, line);
                last_emitted = Some(row);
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

/// Render a compact, deterministic, token-bounded ranked architectural repo
/// map: source files are scored by cross-file identifier references plus
/// exported symbol density, and top files show their key exported signatures.
/// When the budget tightens, files degrade to bare paths, then truncation.
pub fn generate_repo_map(root: impl AsRef<Path>, budget: usize) -> String {
    let root = root.as_ref();
    if budget == 0 {
        return String::new();
    }
    const MAX_FILES: usize = 3000;
    const MAX_NAMES_PER_FILE: usize = 64;
    let mut paths: Vec<std::path::PathBuf> = walker(root)
        .build()
        .flatten()
        .filter(|entry| entry.file_type().is_some_and(|kind| kind.is_file()))
        .filter(|entry| crate::symbols::language_of(entry.path()).is_some())
        .map(|entry| entry.path().to_path_buf())
        .collect();
    paths.sort();
    paths.truncate(MAX_FILES);
    struct Model {
        display: String,
        score: usize,
        external_refs: usize,
        exported_count: usize,
        signatures: Vec<String>,
        symbol_names: Vec<String>,
    }
    let mut models: Vec<Option<Model>> = (0..paths.len()).map(|_| None).collect();
    let mut name_files: HashMap<String, HashSet<usize>> = HashMap::new();
    for (index, path) in paths.iter().enumerate() {
        let Ok(bytes) = std::fs::read(path) else {
            continue;
        };
        if crate::text::is_binary(&bytes) {
            continue;
        }
        let Ok(text) = String::from_utf8(bytes) else {
            continue;
        };
        let Some(language) = crate::symbols::language_of(path) else {
            continue;
        };
        let masked = crate::symbols::mask_code(language, &text);
        for token in identifier_tokens(&masked) {
            name_files.entry(token).or_default().insert(index);
        }
        let symbols = crate::symbols::analyze_masked(language, &masked, &text);
        let mut exported_count = 0usize;
        let mut signatures = Vec::new();
        let mut symbol_names = Vec::new();
        for symbol in &symbols {
            symbol_names.push(symbol.name.clone());
            if symbol.exported {
                exported_count += 1;
                if signatures.len() < 8 && !signatures.contains(&symbol.signature) {
                    signatures.push(symbol.signature.clone());
                }
            }
        }
        symbol_names.sort();
        symbol_names.dedup();
        symbol_names.truncate(MAX_NAMES_PER_FILE);
        models[index] = Some(Model {
            display: forward_relative(root, path),
            score: 0,
            external_refs: 0,
            exported_count,
            signatures,
            symbol_names,
        });
    }
    for model in models.iter_mut().flatten() {
        let external = model
            .symbol_names
            .iter()
            .map(|name| {
                name_files
                    .get(name)
                    .map(|files| files.len().saturating_sub(1))
                    .unwrap_or(0)
            })
            .sum();
        model.external_refs = external;
        model.score = 3 * external + model.exported_count;
    }
    let mut ranked: Vec<&Model> = models.iter().flatten().filter(|m| m.score > 0).collect();
    ranked.sort_by(|a, b| b.score.cmp(&a.score).then(a.display.cmp(&b.display)));
    let mut rest: Vec<&Model> = models.iter().flatten().filter(|m| m.score == 0).collect();
    rest.sort_by(|a, b| a.display.cmp(&b.display));
    let mut out = String::new();
    let mut rendered_ranked = 0usize;
    for (index, model) in ranked.iter().enumerate() {
        let mut entry = format!(
            "{} (refs={}, symbols={})\n",
            model.display, model.external_refs, model.exported_count
        );
        for signature in model.signatures.iter().take(4) {
            entry.push_str("    ");
            entry.push_str(signature);
            entry.push('\n');
        }
        if out.len() + entry.len() > budget {
            break;
        }
        out.push_str(&entry);
        rendered_ranked = index + 1;
    }
    // Budget fallback: files whose ranked entry no longer fit, then every
    // remaining file, degrade to bare paths until the budget is exhausted.
    let mut path_list: Vec<&str> = ranked[rendered_ranked..]
        .iter()
        .map(|model| model.display.as_str())
        .collect();
    path_list.extend(rest.iter().map(|model| model.display.as_str()));
    for path in path_list {
        let line = format!("{path}\n");
        if out.len() + line.len() > budget {
            break;
        }
        out.push_str(&line);
    }
    out
}

fn identifier_tokens(masked: &str) -> HashSet<String> {
    static WORD: OnceLock<Regex> = OnceLock::new();
    let word = WORD.get_or_init(|| Regex::new(r"[A-Za-z_$][A-Za-z0-9_$]*").expect("static regex"));
    word.find_iter(masked)
        .map(|matched| matched.as_str().to_owned())
        .collect()
}

/// One classified word-boundary identifier hit.
#[derive(Debug, Clone)]
pub struct RefHit {
    pub path: String,
    pub line: usize,
    pub kind: &'static str,
    pub text: String,
}

const REF_IMPORT_PATTERN: &str =
    r#"\b(?:use|mod|import|require|include|using)\b|extern\s+crate|#include|from\s+\S+\s+import|}\s*from\s*['"]"#;

/// Word-boundary identifier search across the workspace, classifying each hit
/// as a symbol `[definition]`, an `[import]`, or a plain `[reference]`.
pub fn find_references(
    root: &Path,
    path: Option<&Path>,
    identifier: &str,
    max_results: usize,
) -> Result<Vec<RefHit>, String> {
    let first = identifier.chars().next();
    let valid_shape = first.is_some_and(|c| c.is_alphabetic() || c == '_' || c == '$')
        && identifier
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '$');
    if !valid_shape {
        return Err("identifier must be a bare word (letters, digits, '_', '$')".into());
    }
    let limit = max_results.min(2000);
    if limit == 0 {
        return Ok(Vec::new());
    }
    let pattern =
        Regex::new(&format!(r"\b{}\b", regex::escape(identifier))).map_err(|error| error.to_string())?;
    let import = Regex::new(REF_IMPORT_PATTERN).expect("static regex");
    let selected = selected_root(root, path)?;
    let root_abs =
        crate::paths::strip_verbatim(&root.canonicalize().unwrap_or_else(|_| root.to_path_buf()));
    let mut hits = Vec::new();
    'entries: for entry in walker(&selected).build() {
        let entry = entry.map_err(|error| error.to_string())?;
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        let Ok(bytes) = std::fs::read(entry.path()) else {
            continue;
        };
        if crate::text::is_binary(&bytes) {
            continue;
        }
        let Ok(text) = String::from_utf8(bytes) else {
            continue;
        };
        if !text.contains(identifier) {
            continue;
        }
        let relative = entry.path().strip_prefix(&root_abs).unwrap_or(entry.path());
        let display = relative.to_string_lossy().replace('\\', "/");
        let definition_lines: HashSet<usize> = crate::symbols::language_of(entry.path())
            .map(|language| {
                crate::symbols::analyze(language, &text)
                    .into_iter()
                    .filter(|symbol| symbol.name == identifier)
                    .map(|symbol| symbol.start_line)
                    .collect()
            })
            .unwrap_or_default();
        for (index, line) in text.lines().enumerate() {
            if !pattern.is_match(line) {
                continue;
            }
            let kind = if definition_lines.contains(&(index + 1)) {
                "definition"
            } else if import.is_match(line) {
                "import"
            } else {
                "reference"
            };
            hits.push(RefHit {
                path: display.clone(),
                line: index + 1,
                kind,
                text: line.trim().to_owned(),
            });
            if hits.len() >= limit {
                break 'entries;
            }
        }
    }
    hits.sort_by(|a, b| a.path.cmp(&b.path).then(a.line.cmp(&b.line)));
    Ok(hits)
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

    #[test]
    fn grep_skips_binary_files_and_dedups_overlapping_context() {
        let dir = tempfile::tempdir().unwrap();
        // Valid UTF-8 that contains NUL bytes: previously matched like text.
        std::fs::write(dir.path().join("blob.bin"), b"needle\x00hidden\x00").unwrap();
        std::fs::write(
            dir.path().join("text.txt"),
            "needle\ncontext\nneedle\ncontext\nneedle\n",
        )
        .unwrap();
        let options = GrepOptions {
            context_lines: 2,
            ..Default::default()
        };
        let results = grep_search_with_options(dir.path(), "needle", options).unwrap();
        assert!(results.iter().any(|line| line.starts_with("text.txt:")));
        assert!(!results.iter().any(|line| line.starts_with("blob.bin")));
        let mut rows: Vec<usize> = results
            .iter()
            .filter_map(|line| {
                let rest = line
                    .strip_prefix("text.txt:")
                    .or_else(|| line.strip_prefix("text.txt-"))?;
                rest.chars()
                    .take_while(char::is_ascii_digit)
                    .collect::<String>()
                    .parse()
                    .ok()
            })
            .collect();
        assert!(rows.len() >= 5, "missing deduped context rows: {results:?}");
        rows.sort_unstable();
        let unique_count = rows.len();
        rows.dedup();
        assert_eq!(rows.len(), unique_count, "rows duplicated: {results:?}");
    }

    #[test]
    fn repo_map_ranks_cross_referenced_files_first_and_degrades_to_paths() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("core.py"),
            "class Engine:\n    def start(self):\n        pass\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("app.py"),
            "from core import Engine\n\nengine = Engine()\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("util.py"), "def helper():\n    pass\n").unwrap();
        let map = generate_repo_map(dir.path(), 4000);
        let core_pos = map.find("core.py").expect("core.py present");
        let util_pos = map.find("util.py").expect("util.py present");
        assert!(core_pos < util_pos, "ranked before unranked: {map}");
        assert!(map.contains("class Engine"), "signature rendered: {map}");
        let tight = generate_repo_map(dir.path(), 40);
        assert!(
            tight.lines().all(|line| !line.starts_with(' ')),
            "no signature rows under a tight budget: {tight:?}"
        );
        assert!(tight.contains("core.py") || tight.contains("util.py"));
        assert!(generate_repo_map(dir.path(), 0).is_empty());
    }

    #[test]
    fn find_references_classifies_definitions_imports_and_references() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("widget.py"), "class Widget:\n    pass\n").unwrap();
        std::fs::write(
            dir.path().join("app.py"),
            "from widget import Widget\n\ndef make():\n    return Widget()\n",
        )
        .unwrap();
        let hits = find_references(dir.path(), None, "Widget", 100).unwrap();
        assert!(hits
            .iter()
            .any(|hit| hit.path == "widget.py" && hit.line == 1 && hit.kind == "definition"));
        assert!(hits
            .iter()
            .any(|hit| hit.path == "app.py" && hit.line == 1 && hit.kind == "import"));
        assert!(hits
            .iter()
            .any(|hit| hit.path == "app.py" && hit.line == 4 && hit.kind == "reference"));
        assert!(find_references(dir.path(), None, "notinworkspace", 100)
            .unwrap()
            .is_empty());
        assert!(find_references(dir.path(), None, "9bad", 100).is_err());
        assert!(find_references(dir.path(), None, "Widget", 0)
            .unwrap()
            .is_empty());
    }
}
