//! Ordered, canonical-path customization discovery and lazy skill activation.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CustomizationBundle, McpServerSpec, SkillSummary, Tool, ToolExecutionContext,
    ToolOutput, ToolSchema,
};
use serde_json::{json, Value};

const MAX_FRONTMATTER: usize = 65_536;

/// Return the closest directory first, ending at the Git repository boundary.
pub fn workspace_hierarchy(cwd: &Path) -> Result<Vec<PathBuf>, AthenaError> {
    let cwd = fs::canonicalize(cwd)?;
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

/// The global argument is the config directory itself; None disables global discovery.
/// Earlier discoveries win when a skill or MCP server has the same name.
pub fn load(cwd: &Path, global: Option<&Path>) -> Result<CustomizationBundle, AthenaError> {
    let hierarchy = workspace_hierarchy(cwd)?;
    let mut discovery = Discovery::default();
    for directory in &hierarchy {
        discovery.scan_workspace(directory)?;
    }
    for directory in &hierarchy {
        discovery.scan_declarations(directory)?;
        discovery.mcp(&directory.join("mcp_config.json"))?;
        discovery.mcp(&directory.join(".agents/mcp_config.json"))?;
    }
    if let Some(global) = global {
        if global.is_dir() {
            discovery.scan_workspace(global)?;
            discovery.scan_plugin(global)?;
            discovery.scan_declarations(global)?;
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
}

impl Discovery {
    fn rule(&mut self, path: &Path) -> Result<(), AthenaError> {
        if !path.is_file() {
            return Ok(());
        }
        let path = fs::canonicalize(path)?;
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

    fn skill(&mut self, path: &Path) -> Result<(), AthenaError> {
        let path = if path.is_dir() {
            path.join("SKILL.md")
        } else {
            path.to_path_buf()
        };
        if !path.is_file() {
            return Ok(());
        }
        let path = fs::canonicalize(path)?;
        if self.skills.insert(path.clone()) {
            let (name, description) = read_skill_metadata(&path)?;
            if self.skill_names.insert(name.clone()) {
                self.bundle.discovered_skills.push(SkillSummary {
                    name,
                    description,
                    skill_md_path: path,
                });
            }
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

    fn skills_directory(&mut self, path: &Path) -> Result<(), AthenaError> {
        for entry in sorted_entries(path)? {
            if entry.is_dir()
                && !entry
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with('.'))
            {
                self.skill(&entry)?;
            }
        }
        Ok(())
    }

    fn scan_workspace(&mut self, directory: &Path) -> Result<(), AthenaError> {
        self.rule(&directory.join("GEMINI.md"))?;
        self.rule(&directory.join("AGENTS.md"))?;
        self.rules_directory(&directory.join(".agents/rules"))?;
        self.skills_directory(&directory.join(".agents/skills"))
    }

    fn scan_plugin(&mut self, directory: &Path) -> Result<(), AthenaError> {
        if !directory.is_dir() {
            return Ok(());
        }
        let canonical = fs::canonicalize(directory)?;
        if !self.plugins.insert(canonical) {
            return Ok(());
        }
        self.scan_workspace(directory)?;
        self.rules_directory(&directory.join("rules"))?;
        self.skills_directory(&directory.join("skills"))?;
        self.mcp(&directory.join("mcp_config.json"))
    }

    fn scan_declarations(&mut self, directory: &Path) -> Result<(), AthenaError> {
        for filename in ["skills.json", ".agents/skills.json"] {
            for path in declared_paths(&directory.join(filename), "skills")? {
                self.skill(&path)?;
                if path.is_dir() && !path.join("SKILL.md").is_file() {
                    self.skills_directory(&path)?;
                }
            }
        }
        for filename in ["plugins.json", ".agents/plugins.json"] {
            for path in declared_paths(&directory.join(filename), "plugins")? {
                self.scan_plugin(&path)?;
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

/// Local manifests accept arrays, wrapped arrays, or name-keyed path objects.
/// Disabled entries are skipped. Remote sources must be installed first.
pub fn declared_paths(manifest: &Path, key: &str) -> Result<Vec<PathBuf>, AthenaError> {
    if !manifest.is_file() {
        return Ok(Vec::new());
    }
    let value: Value = serde_json::from_slice(&fs::read(manifest)?)?;
    let value = value.get(key).unwrap_or(&value);
    let base = manifest.parent().unwrap_or(Path::new("."));
    let mut paths = Vec::new();
    fn collect(value: &Value, base: &Path, paths: &mut Vec<PathBuf>) {
        match value {
            Value::String(path) => paths.push(base.join(path)),
            Value::Array(items) => {
                for item in items {
                    collect(item, base, paths);
                }
            }
            Value::Object(map) => {
                if map.get("enabled") == Some(&Value::Bool(false)) {
                    return;
                }
                if let Some(path) = ["path", "root", "localPath", "installPath"]
                    .iter()
                    .find_map(|key| map.get(*key).and_then(Value::as_str))
                {
                    paths.push(base.join(path));
                } else {
                    for (key, value) in map {
                        if key != "enabled" {
                            collect(value, base, paths);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    collect(value, base, &mut paths);
    Ok(paths)
}

pub fn plugin_roots(cwd: &Path) -> Result<Vec<PathBuf>, AthenaError> {
    let global = dirs::home_dir().map(|home| home.join(".gemini/config"));
    plugin_roots_with_global(cwd, global.as_deref())
}

pub fn plugin_roots_with_global(
    cwd: &Path,
    global: Option<&Path>,
) -> Result<Vec<PathBuf>, AthenaError> {
    let mut directories = workspace_hierarchy(cwd)?;
    if let Some(global) = global {
        directories.push(global.to_path_buf());
    }
    let mut seen = HashSet::new();
    let mut roots = Vec::new();
    for directory in directories {
        for filename in ["plugins.json", ".agents/plugins.json"] {
            for path in declared_paths(&directory.join(filename), "plugins")? {
                if path.is_dir() {
                    let canonical = fs::canonicalize(path)?;
                    if seen.insert(canonical.clone()) {
                        roots.push(canonical);
                    }
                }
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

pub fn skill_tools(bundle: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
    vec![Arc::new(ActivateSkill {
        skills: bundle.discovered_skills.clone(),
    })]
}

#[derive(Clone)]
pub struct ActivateSkill {
    pub skills: Vec<SkillSummary>,
}

#[async_trait]
impl Tool for ActivateSkill {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "activate_skill".into(),
            description: format!(
                "Load a discovered skill's full instructions on demand. Available skills: {}",
                self.skills
                    .iter()
                    .map(|skill| format!("{}: {}", skill.name, skill.description))
                    .collect::<Vec<_>>()
                    .join("; ")
            ),
            input_schema: json!({"type":"object","properties":{"name":{"type":"string","enum":self.skills.iter().map(|skill| &skill.name).collect::<Vec<_>>() }},"required":["name"],"additionalProperties":false}),
            defer_loading: false,
            read_only: true,
        }
    }

    async fn execute(
        &self,
        args: Value,
        _ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let name = args
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| AthenaError::Config("activate_skill requires name".into()))?;
        let skill = self
            .skills
            .iter()
            .find(|skill| skill.name == name)
            .ok_or_else(|| {
                AthenaError::Config(format!("unknown skill {name}; rediscover workspace skills"))
            })?;
        if tokio::fs::canonicalize(&skill.skill_md_path).await? != skill.skill_md_path {
            return Err(AthenaError::Config(
                "skill path changed after discovery; rediscover workspace skills".into(),
            ));
        }
        let output = tokio::fs::read_to_string(&skill.skill_md_path).await?;
        Ok(ToolOutput {
            output,
            is_error: false,
            metadata: BTreeMap::from([("skill_path".into(), json!(skill.skill_md_path))]),
        })
    }
}
