//! Ordered, canonical-path customization discovery and lazy skill activation.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

use athena_contract::{AthenaError, CustomizationBundle, McpServerSpec, SkillSummary};
use serde_json::Value;

use crate::paths::normalize_canonical_path;
pub use crate::skill_catalog::{
    skill_tools, ActivateSkill, SearchSkills, MAX_SKILL_PAGE_BYTES, MAX_SKILL_RESULT_BYTES,
};

const MAX_FRONTMATTER: usize = 65_536;

/// Return the closest directory first, ending at the Git repository boundary.
pub fn workspace_hierarchy(cwd: &Path) -> Result<Vec<PathBuf>, AthenaError> {
    let cwd = normalize_canonical_path(cwd)?;
    if !cwd.is_dir() {
        return Err(AthenaError::Config(
            "customization working directory must be a directory".into(),
        ));
    }
    let mut paths = Vec::new();
    for path in cwd.ancestors() {
        paths.push(path.to_path_buf());
        // .git may be a file in a linked worktree.
        if path.join(".git").exists() {
            break;
        }
    }
    Ok(paths)
}

#[derive(Debug, Default, Clone)]
struct FilterSpec {
    include_only: Option<HashSet<String>>,
    exclude: HashSet<String>,
}

impl FilterSpec {
    fn from_object(map: &serde_json::Map<String, Value>) -> Self {
        let include_only = map
            .get("include_only")
            .or_else(|| map.get("includeOnly"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect::<HashSet<_>>()
            });
        let exclude = map
            .get("exclude")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect::<HashSet<_>>()
            })
            .unwrap_or_default();
        Self {
            include_only,
            exclude,
        }
    }

    fn allows(&self, name: &str, dir_name: Option<&str>) -> bool {
        let excluded = self.exclude.contains(name)
            || dir_name.is_some_and(|d| self.exclude.contains(d));
        if excluded {
            return false;
        }
        if let Some(include) = &self.include_only {
            return include.contains(name)
                || dir_name.is_some_and(|d| include.contains(d));
        }
        true
    }
}

#[derive(Debug, Clone)]
struct DeclaredEntry {
    path: PathBuf,
    filter: FilterSpec,
}

/// An explicit Athena config root replaces platform-global customization
/// discovery. It contains `athena.toml` and an `antigravity` directory; it also
/// serves as the home for declared `~/` paths so isolation never falls back to
/// the real user's home directory.
pub(crate) fn global_config_root() -> Option<PathBuf> {
    global_config_root_with(
        std::env::var_os("ATHENA_CONFIG_DIR").map(PathBuf::from),
        dirs::home_dir,
    )
}

fn global_config_root_with(
    explicit: Option<PathBuf>,
    platform_home: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    match explicit {
        Some(root) => Some(root.join("antigravity")),
        None => platform_home().map(|home| home.join(".gemini/config")),
    }
}

fn customization_home_with(
    explicit: Option<PathBuf>,
    platform_home: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    explicit.or_else(platform_home)
}

fn expand_tilde_path(raw: &str) -> PathBuf {
    let home = || customization_home_with(
        std::env::var_os("ATHENA_CONFIG_DIR").map(PathBuf::from),
        dirs::home_dir,
    );
    expand_tilde_path_with_home(raw, home)
}

fn expand_tilde_path_with_home(
    raw: &str,
    home: impl FnOnce() -> Option<PathBuf>,
) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\")) {
        if let Some(home) = home() {
            return home.join(rest);
        }
    } else if raw == "~" {
        if let Some(home) = home() {
            return home;
        }
    }
    PathBuf::from(raw)
}

fn resolve_declared_path(raw: &str, base: &Path, repo_root: Option<&Path>) -> PathBuf {
    let expanded = expand_tilde_path(raw);
    if expanded.is_absolute() {
        return expanded;
    }
    let primary = base.join(&expanded);
    if primary.exists() {
        return primary;
    }
    if let Some(root) = repo_root {
        let fallback = root.join(&expanded);
        if fallback.exists() {
            return fallback;
        }
    }
    primary
}

fn read_plugin_config_overrides(directories: &[PathBuf], global: Option<&Path>) -> BTreeMap<String, bool> {
    let mut overrides = BTreeMap::new();
    // Global first, then outer-to-inner workspace so closer configs win.
    let mut candidates = Vec::new();
    if let Some(global) = global {
        candidates.push(global.join("config.json"));
    }
    for dir in directories.iter().rev() {
        candidates.push(dir.join("config.json"));
        candidates.push(dir.join(".agents/config.json"));
    }
    for path in candidates {
        if !path.is_file() {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else { continue };
        let Ok(value) = serde_json::from_slice::<Value>(&bytes) else { continue };
        let Some(plugins) = value.get("plugins").and_then(Value::as_object) else { continue };
        for (name, entry) in plugins {
            if let Some(enabled) = entry.as_bool() {
                overrides.insert(name.clone(), enabled);
            } else if let Some(enabled) = entry.get("enabled").and_then(Value::as_bool) {
                overrides.insert(name.clone(), enabled);
            }
        }
    }
    overrides
}

fn plugin_is_enabled(plugin_dir: &Path, config_overrides: &BTreeMap<String, bool>) -> bool {
    let dir_name = plugin_dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned());
    let mut manifest_name: Option<String> = None;
    let mut manifest_disabled = false;
    let manifest_path = plugin_dir.join("plugin.json");
    if manifest_path.is_file() {
        if let Ok(bytes) = fs::read(&manifest_path) {
            if let Ok(manifest) = serde_json::from_slice::<Value>(&bytes) {
                manifest_name = manifest
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                if manifest.get("disabled").and_then(Value::as_bool) == Some(true)
                    || manifest.get("enabled").and_then(Value::as_bool) == Some(false)
                {
                    manifest_disabled = true;
                }
            }
        }
    }
    if let Some(name) = manifest_name.as_deref() {
        if let Some(&enabled) = config_overrides.get(name) {
            return enabled;
        }
    }
    if let Some(name) = dir_name.as_deref() {
        if let Some(&enabled) = config_overrides.get(name) {
            return enabled;
        }
    }
    !manifest_disabled
}

/// The global argument is the config directory itself; None disables global discovery.
/// Earlier discoveries win when a skill or MCP server has the same name.
pub fn load(cwd: &Path, global: Option<&Path>) -> Result<CustomizationBundle, AthenaError> {
    let hierarchy = workspace_hierarchy(cwd)?;
    let repo_root = hierarchy.last().cloned();
    let plugin_overrides = read_plugin_config_overrides(&hierarchy, global);
    let mut discovery = Discovery {
        repo_root,
        plugin_overrides,
        ..Default::default()
    };
    for directory in &hierarchy {
        discovery.scan_workspace(directory)?;
    }
    for directory in &hierarchy {
        discovery.scan_declarations(directory)?;
        discovery.scan_plugins_directory(&directory.join(".agents/plugins"))?;
        discovery.mcp(&directory.join("mcp_config.json"))?;
        discovery.mcp(&directory.join(".agents/mcp_config.json"))?;
    }
    if let Some(global) = global {
        if global.is_dir() {
            discovery.scan_workspace(global)?;
            discovery.scan_plugin(global, &FilterSpec::default(), false)?;
            discovery.scan_declarations(global)?;
            discovery.scan_plugins_directory(&global.join("plugins"))?;
        }
    }
    Ok(discovery.bundle)
}

#[derive(Default)]
struct Discovery {
    bundle: CustomizationBundle,
    rules: HashSet<PathBuf>,
    skills: HashSet<PathBuf>,
    skill_names: HashSet<String>,
    plugins: HashSet<PathBuf>,
    repo_root: Option<PathBuf>,
    plugin_overrides: BTreeMap<String, bool>,
}

impl Discovery {
    fn rule(&mut self, path: &Path) -> Result<(), AthenaError> {
        if !path.is_file() {
            return Ok(());
        }
        let path = normalize_canonical_path(path)?;
        if self.rules.insert(path.clone()) {
            let markdown = fs::read_to_string(&path)?;
            self.bundle.merged_rules_markdown.push_str(&format!(
                "\n<!-- {} -->\n{}\n",
                path.display(),
                markdown
            ));
        }
        Ok(())
    }

    fn skill_filtered(&mut self, path: &Path, filter: &FilterSpec) -> Result<(), AthenaError> {
        let dir_name = if path.is_dir() {
            path.file_name().map(|n| n.to_string_lossy().into_owned())
        } else {
            path.parent()
                .and_then(Path::file_name)
                .map(|n| n.to_string_lossy().into_owned())
        };
        let path = if path.is_dir() {
            path.join("SKILL.md")
        } else {
            path.to_path_buf()
        };
        if !path.is_file() {
            return Ok(());
        }
        let path = normalize_canonical_path(&path)?;
        let (name, description) = read_skill_metadata(&path)?;
        if !filter.allows(&name, dir_name.as_deref()) {
            return Ok(());
        }
        if self.skills.insert(path.clone()) && self.skill_names.insert(name.clone()) {
            self.bundle.discovered_skills.push(SkillSummary {
                name,
                description,
                skill_md_path: path,
            });
        }
        Ok(())
    }

    fn rules_directory(&mut self, path: &Path) -> Result<(), AthenaError> {
        for entry in sorted_entries(path)? {
            if entry.extension().is_some_and(|extension| extension == "md") {
                self.rule(&entry)?;
            }
        }
        Ok(())
    }

    fn skills_directory(&mut self, path: &Path, filter: &FilterSpec) -> Result<(), AthenaError> {
        for entry in sorted_entries(path)? {
            if entry.is_dir()
                && !entry
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with('.'))
            {
                self.skill_filtered(&entry, filter)?;
            }
        }
        Ok(())
    }

    fn scan_workspace(&mut self, directory: &Path) -> Result<(), AthenaError> {
        self.rule(&directory.join("GEMINI.md"))?;
        self.rule(&directory.join("AGENTS.md"))?;
        self.rules_directory(&directory.join(".agents/rules"))?;
        self.skills_directory(&directory.join(".agents/skills"), &FilterSpec::default())
    }

    fn scan_plugins_directory(&mut self, path: &Path) -> Result<(), AthenaError> {
        for entry in sorted_entries(path)? {
            if entry.is_dir()
                && !entry
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with('.'))
            {
                self.scan_plugin(&entry, &FilterSpec::default(), true)?;
            }
        }
        Ok(())
    }

    fn scan_plugin(
        &mut self,
        directory: &Path,
        filter: &FilterSpec,
        check_enabled: bool,
    ) -> Result<(), AthenaError> {
        if !directory.is_dir() {
            return Ok(());
        }
        if check_enabled && !plugin_is_enabled(directory, &self.plugin_overrides) {
            return Ok(());
        }
        let dir_name = directory
            .file_name()
            .map(|n| n.to_string_lossy().into_owned());
        let manifest_name = fs::read(directory.join("plugin.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .and_then(|v| v.get("name").and_then(Value::as_str).map(str::to_owned));
        let effective_name = manifest_name
            .as_deref()
            .or(dir_name.as_deref())
            .unwrap_or_default();
        if !filter.allows(effective_name, dir_name.as_deref()) {
            return Ok(());
        }
        let canonical = normalize_canonical_path(directory)?;
        if !self.plugins.insert(canonical) {
            return Ok(());
        }
        self.scan_workspace(directory)?;
        self.rules_directory(&directory.join("rules"))?;
        self.skills_directory(&directory.join("skills"), &FilterSpec::default())?;
        self.mcp(&directory.join("mcp_config.json"))
    }

    fn scan_declarations(&mut self, directory: &Path) -> Result<(), AthenaError> {
        let repo_root = self.repo_root.clone();
        for filename in ["skills.json", ".agents/skills.json"] {
            for entry in declared_entries(&directory.join(filename), "skills", repo_root.as_deref())?
            {
                self.skill_filtered(&entry.path, &entry.filter)?;
                if entry.path.is_dir() && !entry.path.join("SKILL.md").is_file() {
                    self.skills_directory(&entry.path, &entry.filter)?;
                }
            }
        }
        for filename in ["plugins.json", ".agents/plugins.json"] {
            for entry in
                declared_entries(&directory.join(filename), "plugins", repo_root.as_deref())?
            {
                self.scan_plugin(&entry.path, &entry.filter, true)?;
            }
        }
        Ok(())
    }

    fn mcp(&mut self, path: &Path) -> Result<(), AthenaError> {
        if !path.is_file() {
            return Ok(());
        }
        let value: Value = serde_json::from_slice(&fs::read(path)?)?;
        let value = value.get("mcpServers").unwrap_or(&value);
        let servers: BTreeMap<String, McpServerSpec> = serde_json::from_value(value.clone())?;
        for (name, server) in servers {
            if let McpServerSpec::StreamableHttp { url } = &server {
                let parsed = reqwest::Url::parse(url)
                    .map_err(|error| AthenaError::Config(error.to_string()))?;
                if parsed.path().trim_end_matches('/').ends_with("/sse") {
                    return Err(AthenaError::Config(format!(
                        "legacy MCP /sse endpoint for {name}; point at Streamable HTTP /mcp or wrap it with mcp-remote"
                    )));
                }
            }
            self.bundle.mcp_servers.entry(name).or_insert(server);
        }
        Ok(())
    }
}

fn sorted_entries(path: &Path) -> Result<Vec<PathBuf>, AthenaError> {
    if !path.is_dir() {
        return Ok(Vec::new());
    }
    let mut paths = fs::read_dir(path)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    Ok(paths)
}

fn declared_entries(
    manifest: &Path,
    key: &str,
    repo_root: Option<&Path>,
) -> Result<Vec<DeclaredEntry>, AthenaError> {
    let mut visited = HashSet::new();
    let mut out = Vec::new();
    collect_manifest(manifest, key, repo_root, &mut visited, &mut out)?;
    Ok(out)
}

fn collect_manifest(
    manifest: &Path,
    key: &str,
    repo_root: Option<&Path>,
    visited: &mut HashSet<PathBuf>,
    out: &mut Vec<DeclaredEntry>,
) -> Result<(), AthenaError> {
    if !manifest.is_file() {
        return Ok(());
    }
    let canonical = normalize_canonical_path(manifest)?;
    if !visited.insert(canonical) {
        return Ok(());
    }
    let root_value: Value = serde_json::from_slice(&fs::read(manifest)?)?;
    let base = manifest.parent().unwrap_or(Path::new("."));
    let root_filter = root_value
        .as_object()
        .map(FilterSpec::from_object)
        .unwrap_or_default();

    // Process `inherits` first so child entries take precedence (or merge cleanly).
    if let Some(inherits) = root_value.get("inherits") {
        let targets: Vec<&str> = match inherits {
            Value::String(s) => vec![s.as_str()],
            Value::Array(arr) => arr.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        for target in targets {
            let mut inherited_path = resolve_declared_path(target, base, repo_root);
            if inherited_path.is_dir() {
                let candidate = inherited_path.join(format!("{key}.json"));
                if candidate.is_file() {
                    inherited_path = candidate;
                }
            }
            collect_manifest(&inherited_path, key, repo_root, visited, out)?;
        }
    }

    let value = root_value.get(key).unwrap_or(&root_value);
    fn collect(
        value: &Value,
        base: &Path,
        repo_root: Option<&Path>,
        inherited_filter: &FilterSpec,
        out: &mut Vec<DeclaredEntry>,
    ) {
        match value {
            Value::String(path) => out.push(DeclaredEntry {
                path: resolve_declared_path(path, base, repo_root),
                filter: inherited_filter.clone(),
            }),
            Value::Array(items) => {
                for item in items {
                    collect(item, base, repo_root, inherited_filter, out);
                }
            }
            Value::Object(map) => {
                if map.get("enabled") == Some(&Value::Bool(false))
                    || map.get("disabled") == Some(&Value::Bool(true))
                {
                    return;
                }
                let local_filter = merge_filter(inherited_filter, &FilterSpec::from_object(map));
                if let Some(path) = ["path", "root", "localPath", "installPath"]
                    .iter()
                    .find_map(|field| map.get(*field).and_then(Value::as_str))
                {
                    out.push(DeclaredEntry {
                        path: resolve_declared_path(path, base, repo_root),
                        filter: local_filter,
                    });
                } else {
                    for (field, child) in map {
                        if !matches!(
                            field.as_str(),
                            "enabled"
                                | "disabled"
                                | "inherits"
                                | "include_only"
                                | "includeOnly"
                                | "exclude"
                        ) {
                            collect(child, base, repo_root, &local_filter, out);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    collect(value, base, repo_root, &root_filter, out);
    Ok(())
}

fn merge_filter(parent: &FilterSpec, child: &FilterSpec) -> FilterSpec {
    let include_only = match (&parent.include_only, &child.include_only) {
        (Some(p), Some(c)) => Some(p.intersection(c).cloned().collect()),
        (Some(p), None) => Some(p.clone()),
        (None, Some(c)) => Some(c.clone()),
        (None, None) => None,
    };
    let mut exclude = parent.exclude.clone();
    exclude.extend(child.exclude.iter().cloned());
    FilterSpec {
        include_only,
        exclude,
    }
}

/// Local manifests accept arrays, wrapped arrays, or name-keyed path objects.
/// Disabled entries are skipped. Remote sources must be installed first.
pub fn declared_paths(manifest: &Path, key: &str) -> Result<Vec<PathBuf>, AthenaError> {
    Ok(declared_entries(manifest, key, None)?
        .into_iter()
        .map(|entry| entry.path)
        .collect())
}

pub fn plugin_roots(cwd: &Path) -> Result<Vec<PathBuf>, AthenaError> {
    let global = global_config_root();
    plugin_roots_with_global(cwd, global.as_deref())
}

pub fn plugin_roots_with_global(
    cwd: &Path,
    global: Option<&Path>,
) -> Result<Vec<PathBuf>, AthenaError> {
    let hierarchy = workspace_hierarchy(cwd)?;
    let repo_root = hierarchy.last().cloned();
    let overrides = read_plugin_config_overrides(&hierarchy, global);
    let mut seen = HashSet::new();
    let mut roots = Vec::new();
    let mut push_plugin = |path: PathBuf| -> Result<(), AthenaError> {
        if path.is_dir() && plugin_is_enabled(&path, &overrides) {
            let canonical = normalize_canonical_path(&path)?;
            if seen.insert(canonical.clone()) {
                roots.push(canonical);
            }
        }
        Ok(())
    };
    for directory in &hierarchy {
        for filename in ["plugins.json", ".agents/plugins.json"] {
            for entry in
                declared_entries(&directory.join(filename), "plugins", repo_root.as_deref())?
            {
                push_plugin(entry.path)?;
            }
        }
        for entry in sorted_entries(&directory.join(".agents/plugins"))? {
            if entry.is_dir()
                && !entry
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with('.'))
            {
                push_plugin(entry)?;
            }
        }
    }
    if let Some(global) = global {
        for filename in ["plugins.json", ".agents/plugins.json"] {
            for entry in declared_entries(&global.join(filename), "plugins", None)? {
                push_plugin(entry.path)?;
            }
        }
        for entry in sorted_entries(&global.join("plugins"))? {
            if entry.is_dir()
                && !entry
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with('.'))
            {
                push_plugin(entry)?;
            }
        }
    }
    Ok(roots)
}

/// Read only YAML frontmatter, leaving even very large markdown bodies unread.
pub fn read_skill_metadata(path: &Path) -> Result<(String, String), AthenaError> {
    let mut reader = BufReader::new(File::open(path)?).take((MAX_FRONTMATTER + 1) as u64);
    let mut header = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        if header.len() + line.len() > MAX_FRONTMATTER {
            return Err(AthenaError::Config(
                "skill frontmatter exceeds 64 KiB".into(),
            ));
        }
        let delimiter = line.trim_end_matches(['\r', '\n']) == "---";
        header.push_str(&line);
        if delimiter && header.lines().count() > 1 {
            break;
        }
        if header.lines().count() == 1 && !delimiter {
            break;
        }
    }
    parse_skill_frontmatter(&header)
}

/// Authoring schema: a YAML string mapping, including quoted, plain, literal
/// and folded scalars. Collections/tags are rejected instead of guessed.
pub fn parse_skill_frontmatter(markdown: &str) -> Result<(String, String), AthenaError> {
    fn invalid(reason: &str) -> AthenaError {
        AthenaError::Config(format!("invalid skill YAML frontmatter: {reason}"))
    }
    let mut lines = markdown.lines().peekable();
    if lines.next() != Some("---") {
        return Err(invalid("expected opening ---"));
    }
    let mut fields = BTreeMap::<String, String>::new();
    let mut closed = false;
    while let Some(line) = lines.next() {
        if line == "---" {
            closed = true;
            break;
        }
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        if line.starts_with(char::is_whitespace) {
            // Unknown metadata blocks are valid YAML and are intentionally
            // ignored. The required fields remain strict below.
            continue;
        }
        let (key, value) = line
            .split_once(':')
            .ok_or_else(|| invalid("expected key: value"))?;
        if key.is_empty()
            || !key
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
        {
            return Err(invalid("invalid mapping key"));
        }
        let value = value.trim();
        let scalar = if matches!(value, "|" | "|-" | "|+" | ">" | ">-" | ">+") {
            let mut chunks = Vec::new();
            while let Some(next) = lines.peek() {
                if next.trim().is_empty() || next.starts_with(' ') {
                    let next = lines.next().unwrap_or_default();
                    chunks.push(next.trim().to_string());
                } else {
                    break;
                }
            }
            chunks.join(if value.starts_with('>') { " " } else { "\n" })
        } else {
            match yaml_scalar(value) {
                Ok(value) => value,
                Err(_reason) if key != "name" && key != "description" => String::new(),
                Err(reason) => return Err(invalid(&reason)),
            }
        };
        if fields.insert(key.to_string(), scalar).is_some() {
            return Err(invalid("duplicate field"));
        }
    }
    if !closed {
        return Err(invalid("expected closing ---"));
    }
    let name = fields
        .remove("name")
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| invalid("missing name"))?;
    let description = fields
        .remove("description")
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| invalid("missing description"))?;
    if name.contains(['\n', '\r']) {
        return Err(invalid("name must be a single line"));
    }
    Ok((name, description))
}

fn yaml_scalar(value: &str) -> Result<String, String> {
    if value.starts_with('"') {
        return serde_json::from_str::<String>(value)
            .map_err(|_| "invalid double-quoted scalar".into());
    }
    if value.starts_with('\'') {
        if !value.ends_with('\'') || value.len() < 2 {
            return Err("unterminated quoted scalar".into());
        }
        let inner = &value[1..value.len() - 1];
        let mut chars = inner.chars().peekable();
        let mut out = String::new();
        while let Some(ch) = chars.next() {
            if ch == '\'' && chars.next() != Some('\'') {
                return Err("invalid single-quoted scalar".into());
            }
            out.push(ch);
        }
        return Ok(out);
    }
    if value.starts_with(['[', '{', '&', '*', '!', '|', '>', '@', '\u{0060}'])
        || value.contains(": ")
        || value.contains('\t')
    {
        return Err("expected a YAML string scalar".into());
    }
    let value = value.split(" #").next().unwrap_or_default().trim();
    if matches!(
        value,
        "null" | "Null" | "NULL" | "~" | "true" | "false" | "True" | "False"
    ) {
        return Err("metadata fields must be strings".into());
    }
    if value.parse::<f64>().is_ok() {
        return Err("metadata fields must be strings".into());
    }
    Ok(value.to_string())
}

#[cfg(test)]
mod config_root_tests {
    use super::*;

    #[test]
    fn explicit_config_root_does_not_consult_platform_home() {
        let root = PathBuf::from("isolated-config");
        assert_eq!(
            global_config_root_with(Some(root.clone()), || panic!("platform home consulted")),
            Some(root.join("antigravity")),
        );
        assert_eq!(
            global_config_root_with(None, || Some(PathBuf::from("real-home"))),
            Some(PathBuf::from("real-home").join(".gemini/config")),
        );
        assert_eq!(global_config_root_with(None, || None), None);
    }

    #[test]
    fn explicit_config_root_is_the_home_for_declared_tilde_paths() {
        let root = PathBuf::from("isolated-config");
        let home = || customization_home_with(
            Some(root.clone()),
            || panic!("platform home consulted"),
        );
        assert_eq!(expand_tilde_path_with_home("~", home), root);
        assert_eq!(
            expand_tilde_path_with_home("~/.agents/skills", home),
            root.join(".agents/skills"),
        );
        assert_eq!(
            expand_tilde_path_with_home("~\\plugins", home),
            root.join("plugins"),
        );
        assert_eq!(
            expand_tilde_path_with_home("relative-skill", || panic!("home consulted")),
            PathBuf::from("relative-skill"),
        );
        assert_eq!(
            expand_tilde_path_with_home("~/skills", || Some(PathBuf::from("real-home"))),
            PathBuf::from("real-home").join("skills"),
        );
    }

    #[test]
    fn isolated_root_drives_global_rules_skills_and_plugin_discovery() {
        let temp = tempfile::TempDir::new().unwrap();
        let cwd = temp.path().join("repo");
        fs::create_dir_all(cwd.join(".git")).unwrap();
        let config = temp.path().join("isolated-config");
        let global = global_config_root_with(Some(config), || panic!("platform home consulted"))
            .unwrap();
        let plugin = global.join("plugins/isolated-plugin");
        fs::create_dir_all(plugin.join("skills/isolated")).unwrap();
        fs::write(global.join("GEMINI.md"), "isolated-global-rule").unwrap();
        fs::write(
            plugin.join("skills/isolated/SKILL.md"),
            "---\nname: isolated-skill\ndescription: isolated description\n---\nisolated body",
        ).unwrap();
        let real_home = temp.path().join("real-home/.gemini/config");
        fs::create_dir_all(&real_home).unwrap();
        fs::write(real_home.join("GEMINI.md"), "real-user-rule").unwrap();

        let bundle = load(&cwd, Some(&global)).unwrap();
        assert!(bundle.merged_rules_markdown.contains("isolated-global-rule"));
        assert!(!bundle.merged_rules_markdown.contains("real-user-rule"));
        assert_eq!(bundle.discovered_skills.len(), 1);
        assert_eq!(bundle.discovered_skills[0].name, "isolated-skill");
        assert_eq!(
            plugin_roots_with_global(&cwd, Some(&global)).unwrap(),
            vec![normalize_canonical_path(&plugin).unwrap()],
        );
    }
}
