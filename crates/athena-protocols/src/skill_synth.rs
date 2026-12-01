//! Validate a skill bundle in staging before making it discoverable.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalRequest, AthenaError, SandboxMode, Tool, ToolExecutionContext,
    ToolOutput, ToolSchema,
};
use chrono::Utc;
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::Digest;
use tokio::process::{Child, Command};
use uuid::Uuid;

use crate::customizations::parse_skill_frontmatter;
use crate::paths::normalize_canonical_path;

const MAX_BUNDLE_BYTES: usize = 2 * 1024 * 1024;
const STRUCTURAL_CHECKS: &[&str] = &[
    "portable slug",
    "required SKILL.md frontmatter",
    "relative supporting-file paths",
    "workspace containment",
    "UTF-8 text",
    "2 MiB bundle size limit",
    "credential scan",
    "no symbolic links",
    "staged bundle revalidation",
];

#[derive(Default)]
pub struct SynthesizeSkill;

impl SynthesizeSkill {
    pub fn new() -> Self {
        Self
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SkillDraft {
    slug: String,
    #[serde(alias = "content", alias = "markdown")]
    skill_md: String,
    #[serde(default)]
    files: BTreeMap<String, String>,
    validation_command: Option<String>,
    #[serde(default = "default_timeout")]
    timeout_secs: u64,
    /// Replace an existing skill, recording the prior bundle in the rollback
    /// ledger (`.agents/skills/.ledger.jsonl`) for safe skill evolution.
    #[serde(default)]
    overwrite: bool,
}

fn default_timeout() -> u64 {
    30
}

fn blocked(reason: impl Into<String>) -> AthenaError {
    AthenaError::VerificationBlocked {
        reason: reason.into(),
        tampered_files: Vec::new(),
    }
}

/// Only portable slugs are accepted, so Windows prefixes and Unix traversal have
/// the same result on every host.
pub fn validate_slug(slug: &str) -> Result<(), AthenaError> {
    if slug.is_empty()
        || slug.len() > 64
        || slug.starts_with('-')
        || slug.ends_with('-')
        || !slug
            .bytes()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'-')
        || matches!(
            slug,
            "con"
                | "prn"
                | "aux"
                | "nul"
                | "com1"
                | "com2"
                | "com3"
                | "com4"
                | "com5"
                | "com6"
                | "com7"
                | "com8"
                | "com9"
                | "lpt1"
                | "lpt2"
                | "lpt3"
                | "lpt4"
                | "lpt5"
                | "lpt6"
                | "lpt7"
                | "lpt8"
                | "lpt9"
        )
    {
        return Err(blocked("skill slug must be a portable lowercase name containing only letters, digits and hyphens"));
    }
    Ok(())
}

pub fn validate_secrets(content: &str) -> Result<(), AthenaError> {
    // Matches realistic credential shapes only: `sk-`/`ant-api` keys need a
    // substantial random tail, and a Bearer token must contain at least one
    // digit — so prose like "Bearer authentication" is never a false positive
    // while `sk-live-abcdefghijk`, `ant-api-abcdefghijk`, and
    // `Authorization: Bearer token123456` are all still blocked.
    let secrets =
        Regex::new(r"(?i)(\bsk-[a-z0-9_-]{8,}|ant-api[a-z0-9_-]{8,}|\bbearer\s+[a-z0-9._~+/=-]*[0-9][a-z0-9._~+/=-]*)")
            .map_err(|error| AthenaError::Config(error.to_string()))?;
    if secrets.is_match(content) {
        return Err(blocked(
            "potential credential found; remove secrets before registering a skill",
        ));
    }
    Ok(())
}

fn safe_relative(path: &str) -> Result<PathBuf, AthenaError> {
    let relative = Path::new(path);
    if path.is_empty()
        || path.contains(['\\', ':'])
        || !relative
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(blocked("bundle files must stay within the skill directory"));
    }
    if relative
        .file_name()
        .is_some_and(|name| name.to_string_lossy().eq_ignore_ascii_case("SKILL.md"))
    {
        return Err(blocked("supporting files cannot replace SKILL.md"));
    }
    Ok(relative.to_path_buf())
}

fn skill_root(cwd: &Path) -> Result<PathBuf, AthenaError> {
    let cwd = normalize_canonical_path(cwd)?;
    let mut root = cwd.clone();
    for component in [".agents", "skills"] {
        let expected = root.join(component);
        match fs::create_dir(&expected) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let canonical = normalize_canonical_path(&expected)?;
        if canonical != expected || !canonical.starts_with(&cwd) || !canonical.is_dir() {
            return Err(blocked("skill root must be a real directory inside this workspace; symlink redirects are rejected"));
        }
        root = canonical;
    }
    Ok(root)
}

/// Rollback ledger file recording replaced skills: one JSON line per overwrite
/// with the prior SHA-256 and the full prior SKILL.md content.
fn ledger_path(root: &Path) -> PathBuf {
    root.join(".ledger.jsonl")
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = sha2::Sha256::digest(bytes);
    hex::encode(digest)
}

/// Record the prior SKILL.md (and supporting files) of `destination` in the
/// rollback ledger before replacement.
fn record_overwrite(root: &Path, destination: &Path, slug: &str) -> Result<(), AthenaError> {
    let previous = fs::read_to_string(destination.join("SKILL.md"))?;
    let mut prior_files = BTreeMap::new();
    for entry in walkdir::WalkDir::new(destination).follow_links(false) {
        let entry = entry.map_err(|error| blocked(error.to_string()))?;
        if entry.file_type().is_file() {
            if let Ok(rel) = entry.path().strip_prefix(destination) {
                if rel != Path::new("SKILL.md") {
                    if let Ok(content) = fs::read_to_string(entry.path()) {
                        prior_files.insert(rel.to_string_lossy().replace('\\', "/"), content);
                    }
                }
            }
        }
    }
    let entry = json!({
        "slug": slug,
        "replaced_at": Utc::now().to_rfc3339(),
        "previous_sha256": sha256_hex(previous.as_bytes()),
        "previous_skill_md": previous,
        "previous_files": prior_files,
    });
    use std::io::Write;
    let mut ledger = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(ledger_path(root))?;
    writeln!(ledger, "{entry}")?;
    Ok(())
}

async fn kill_validation_tree(child: &mut Child) {
    #[cfg(windows)]
    if let Some(id) = child.id() {
        let _ = tokio::time::timeout(
            Duration::from_millis(500),
            Command::new("taskkill")
                .args(["/PID", &id.to_string(), "/T", "/F"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(0x08000000)
                .status(),
        )
        .await;
    }
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_millis(500), child.wait()).await;
}

struct Staging {
    path: PathBuf,
    root: PathBuf,
}

impl Drop for Staging {
    fn drop(&mut self) {
        // Recheck containment before recursive cleanup. A validation command may
        // have replaced this directory with a link, which must never be followed.
        if let Ok(canonical) = normalize_canonical_path(&self.path) {
            if canonical == self.path && canonical.parent() == Some(self.root.as_path()) {
                let _ = fs::remove_dir_all(&canonical);
            }
        }
    }
}

fn validate_staged(path: &Path) -> Result<(String, String), AthenaError> {
    if fs::symlink_metadata(path)?.file_type().is_symlink() || normalize_canonical_path(path)? != path {
        return Err(blocked("validation replaced the staging directory"));
    }
    let mut total = 0usize;
    for entry in walkdir::WalkDir::new(path).follow_links(false) {
        let entry = entry.map_err(|error| blocked(error.to_string()))?;
        if entry.file_type().is_symlink() {
            return Err(blocked("skill bundles cannot contain symbolic links"));
        }
        if entry.file_type().is_file() {
            total = total.saturating_add(
                entry
                    .metadata()
                    .map_err(|error| blocked(error.to_string()))?
                    .len() as usize,
            );
            if total > MAX_BUNDLE_BYTES {
                return Err(blocked("skill bundle exceeds 2 MiB"));
            }
            let content = fs::read_to_string(entry.path())
                .map_err(|_| blocked("skill bundles must contain UTF-8 text files"))?;
            validate_secrets(&content)?;
        }
    }
    let markdown = fs::read_to_string(path.join("SKILL.md"))?;
    parse_skill_frontmatter(&markdown).map_err(|error| blocked(error.to_string()))
}

#[async_trait]
impl Tool for SynthesizeSkill {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "synthesize_skill".into(),
            description: "Create a reusable workspace skill after structural checks. Reports those checks separately from the optional validation_command's actual status; an omitted command is not run. Commands run in staging before revalidation and registration; restricted sessions require approval.".into(),
            input_schema: json!({
                "type":"object", "properties":{
                    "slug":{"type":"string"},
                    "skill_md":{"type":"string","description":"Full SKILL.md with YAML name and description frontmatter"},
                    "files":{"type":"object","additionalProperties":{"type":"string"}},
                    "validation_command":{"type":"string"},
                    "timeout_secs":{"type":"integer","minimum":1,"maximum":30},
                    "overwrite":{"type":"boolean","description":"Replace an existing skill after backing up the prior version to .agents/skills/.ledger.jsonl"}
                }, "required":["slug","skill_md"], "additionalProperties":false
            }),
            defer_loading: false,
            read_only: false,
        }
    }

    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let draft: SkillDraft = serde_json::from_value(args)?;
        validate_slug(&draft.slug)?;
        parse_skill_frontmatter(&draft.skill_md).map_err(|error| blocked(error.to_string()))?;
        validate_secrets(&draft.skill_md)?;
        let mut size = draft.skill_md.len();
        for (name, content) in &draft.files {
            safe_relative(name)?;
            validate_secrets(content)?;
            size = size.saturating_add(content.len());
        }
        if size > MAX_BUNDLE_BYTES {
            return Err(blocked("skill bundle exceeds 2 MiB"));
        }
        if draft.timeout_secs == 0 || draft.timeout_secs > 30 {
            return Err(blocked(
                "validation timeout must be between 1 and 30 seconds",
            ));
        }
        if let Some(command) = &draft.validation_command {
            if command.trim().is_empty() {
                return Err(blocked("validation command must not be empty; omit it for structural checks only"));
            }
            validate_secrets(command)?;
            if ctx.sandbox_mode == SandboxMode::Restricted {
                let decision = ctx
                    .approval_gate
                    .request_approval(ApprovalRequest {
                        id: Uuid::new_v4().to_string(),
                        session_id: ctx.session_id.clone(),
                        tool_name: "synthesize_skill".into(),
                        summary: format!("Run validation for skill {}", draft.slug),
                        command_or_path: command.clone(),
                        prefix_rule_candidate: None,
                        created_at: Utc::now(),
                    })
                    .await?;
                if matches!(decision, ApprovalDecision::Deny { .. }) {
                    return Err(blocked("skill validation command not run: approval denied"));
                }
            }
        }
        let cwd = ctx.worktree_path.as_deref().unwrap_or(&ctx.cwd);
        let root = skill_root(cwd)?;
        let destination = root.join(&draft.slug);
        if let Ok(meta) = fs::symlink_metadata(&destination) {
            if meta.file_type().is_symlink() {
                return Err(blocked("existing skill destination is a symbolic link"));
            }
            if !draft.overwrite {
                return Err(blocked(
                    "a skill with this slug already exists; choose a new slug or set overwrite=true",
                ));
            }
        }
        let stage = Staging {
            path: root.join(format!(".pending-{}", Uuid::new_v4())),
            root: root.clone(),
        };
        fs::create_dir(&stage.path)?;
        fs::write(stage.path.join("SKILL.md"), &draft.skill_md)?;
        for (path, content) in &draft.files {
            let path = stage.path.join(safe_relative(path)?);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(path, content)?;
        }
        let mut validation = json!({
            "status": "not_run", "reason": "omitted",
            "command": null, "exit_code": null, "timed_out": false
        });
        let mut validation_summary = "not run (omitted)".to_owned();
        if let Some(command) = &draft.validation_command {
            #[cfg(windows)]
            let mut process = {
                let mut process = Command::new("cmd");
                process.args(["/d", "/s", "/c", command]);
                process.creation_flags(0x08000000);
                process
            };
            #[cfg(not(windows))]
            let mut process = {
                let mut process = Command::new("sh");
                process.args(["-c", command]);
                process
            };
            let mut child = process
                .current_dir(&stage.path)
                .env("ATHENA_SKILL_ROOT", &stage.path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()?;
            let status = match tokio::time::timeout(
                Duration::from_secs(draft.timeout_secs),
                child.wait(),
            )
            .await
            {
                Ok(result) => result?,
                Err(_) => {
                    kill_validation_tree(&mut child).await;
                    return Err(blocked("skill validation command timed out"));
                }
            };
            if !status.success() {
                return Err(blocked(format!(
                    "skill validation command failed with {status}"
                )));
            }
            validation = json!({
                "status": "passed", "command": command,
                "exit_code": status.code(), "timed_out": false
            });
            validation_summary = match status.code() {
                Some(code) => format!("passed (exit code {code})"),
                None => "passed (exit code unavailable)".into(),
            };
        }
        // Validate again because a validation command can modify bundle contents.
        let (name, description) = validate_staged(&stage.path)?;
        if normalize_canonical_path(&root)? != root || !root.is_dir() {
            return Err(blocked("skill root changed during validation"));
        }
        let mut overwritten = false;
        if let Ok(meta) = fs::symlink_metadata(&destination) {
            if meta.file_type().is_symlink() {
                return Err(blocked("skill destination became a symbolic link"));
            }
            if !draft.overwrite {
                return Err(blocked(
                    "another skill was registered with this slug during validation",
                ));
            }
            record_overwrite(&root, &destination, &draft.slug)?;
            let backup = root.join(format!(".replaced-{}", Uuid::new_v4()));
            fs::rename(&destination, &backup)?;
            if let Err(error) = fs::rename(&stage.path, &destination) {
                let _ = fs::rename(&backup, &destination);
                return Err(error.into());
            }
            let _ = fs::remove_dir_all(&backup);
            overwritten = true;
        } else {
            fs::rename(&stage.path, &destination)?;
        }
        Ok(ToolOutput {
            output: format!("Registered skill {name}: {description}\nStructural checks passed: {}.\nValidation command: {validation_summary}.", STRUCTURAL_CHECKS.join("; ")),
            is_error: false,
            metadata: BTreeMap::from([
                ("skill_md_path".into(), json!(destination.join("SKILL.md"))),
                ("verified".into(), json!(draft.validation_command.is_some())),
                ("structurally_valid".into(), json!(true)),
                ("structural_checks".into(), json!({"status":"passed","checks":STRUCTURAL_CHECKS})),
                ("validation".into(), validation),
                ("overwritten".into(), json!(overwritten)),
            ]),
        })
    }
}
