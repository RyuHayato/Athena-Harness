//! Bounded model-facing discovery and activation over an ordered skill snapshot.

use std::collections::{BTreeMap, HashSet};
use std::io::SeekFrom;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, CustomizationBundle, SkillSummary, Tool, ToolExecutionContext, ToolOutput,
    ToolSchema,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::paths::strip_verbatim_prefix;

/// Maximum raw instruction bytes read for one activation page.
pub const MAX_SKILL_PAGE_BYTES: usize = 16 * 1024;
/// Maximum serialized model-visible result, including JSON escaping.
pub const MAX_SKILL_RESULT_BYTES: usize = 256 * 1024;
const MAX_CATALOG_ITEMS: usize = 50;
const DEFAULT_CATALOG_ITEMS: usize = 20;
const DESCRIPTION_BYTES: usize = 512;

pub fn skill_tools(bundle: &CustomizationBundle) -> Vec<Arc<dyn Tool>> {
    vec![
        Arc::new(ActivateSkill {
            skills: bundle.discovered_skills.clone(),
        }),
        Arc::new(SearchSkills {
            skills: bundle.discovered_skills.clone(),
        }),
    ]
}

#[derive(Clone)]
pub struct ActivateSkill {
    pub skills: Vec<SkillSummary>,
}

#[derive(Clone)]
pub struct SearchSkills {
    pub skills: Vec<SkillSummary>,
}

fn unsigned_arg(args: &Value, name: &str, default: u64) -> Result<u64, AthenaError> {
    match args.get(name) {
        None => Ok(default),
        Some(value) => value
            .as_u64()
            .ok_or_else(|| AthenaError::Config(format!("{name} must be a non-negative integer"))),
    }
}

fn bounded_result(
    value: Value,
    metadata: BTreeMap<String, Value>,
) -> Result<ToolOutput, AthenaError> {
    let output = serde_json::to_string(&value)?;
    if output.len() > MAX_SKILL_RESULT_BYTES {
        return Err(AthenaError::Config(
            "skill result exceeds the output bound; use a smaller page".into(),
        ));
    }
    Ok(ToolOutput {
        output,
        is_error: false,
        metadata,
    })
}

fn prefix(text: &str, bytes: usize) -> &str {
    let mut end = bytes.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[async_trait]
impl Tool for SearchSkills {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "search_skills".into(),
            description: "Find discovered skills by case-insensitive name or description substring. Use an empty query to browse. Returns bounded pages in discovery precedence order, exact names for activate_skill, and a next_call when more matches exist.".into(),
            input_schema: json!({
                "type":"object",
                "properties":{
                    "query":{"type":"string","maxLength":1024},
                    "offset":{"type":"integer","minimum":0},
                    "limit":{"type":"integer","minimum":1,"maximum":MAX_CATALOG_ITEMS}
                },
                "additionalProperties":false
            }),
            defer_loading: false,
            read_only: true,
        }
    }

    async fn execute(
        &self,
        args: Value,
        _ctx: &ToolExecutionContext,
    ) -> Result<ToolOutput, AthenaError> {
        let query = match args.get("query") {
            None => "",
            Some(value) => value
                .as_str()
                .ok_or_else(|| AthenaError::Config("query must be a string".into()))?,
        };
        if query.len() > 1024 {
            return Err(AthenaError::Config("query exceeds 1024 bytes".into()));
        }
        let offset = usize::try_from(unsigned_arg(&args, "offset", 0)?)
            .map_err(|_| AthenaError::Config("offset is too large".into()))?;
        let limit = unsigned_arg(&args, "limit", DEFAULT_CATALOG_ITEMS as u64)?;
        if !(1..=MAX_CATALOG_ITEMS as u64).contains(&limit) {
            return Err(AthenaError::Config("limit must be between 1 and 50".into()));
        }
        let query_lower = query.to_lowercase();
        let mut seen = HashSet::new();
        // First discovery wins even for callers constructing a bundle directly.
        let mut matches = self
            .skills
            .iter()
            .filter(|skill| seen.insert(skill.name.as_str()))
            .filter(|skill| {
                query.is_empty()
                    || skill.name.to_lowercase().contains(&query_lower)
                    || skill.description.to_lowercase().contains(&query_lower)
            })
            .peekable();
        if matches.by_ref().take(offset).count() != offset {
            return Err(AthenaError::Config(
                "catalog offset is past the last matching skill".into(),
            ));
        }
        let mut entries = Vec::new();
        let mut bytes = 0;
        while entries.len() < limit as usize {
            let Some(skill) = matches.peek() else { break };
            let description = prefix(&skill.description, DESCRIPTION_BYTES);
            let entry = json!({
                "name":skill.name,
                "description":description,
                "description_truncated":description.len() != skill.description.len()
            });
            let entry_bytes = serde_json::to_vec(&entry)?.len() + 1;
            // Reserve room for the envelope and a query-bearing continuation.
            if bytes + entry_bytes > MAX_SKILL_RESULT_BYTES - 8192 {
                if entries.is_empty() {
                    return Err(AthenaError::Config("skill name exceeds the bounded catalog result; activate it by its exact known name".into()));
                }
                break;
            }
            entries.push(entry);
            bytes += entry_bytes;
            matches.next();
        }
        let has_more = matches.peek().is_some();
        let next_offset = has_more.then_some(offset + entries.len());
        let next_call = next_offset.map(|offset| json!({"name":"search_skills","arguments":{"query":query,"offset":offset,"limit":limit}}));
        bounded_result(
            json!({
                "skills":entries,"offset":offset,"has_more":has_more,"next_offset":next_offset,"next_call":next_call
            }),
            BTreeMap::new(),
        )
    }
}

#[async_trait]
impl Tool for ActivateSkill {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: "activate_skill".into(),
            description: "Load discovered skill instructions by exact name. Find names with search_skills. Returns JSON containing a bounded UTF-8 content page; follow next_call until it is null to read all instructions. Byte offsets must come from prior page results.".into(),
            input_schema: json!({
                "type":"object",
                "properties":{
                    "name":{"type":"string"},
                    "offset":{"type":"integer","minimum":0},
                    "max_bytes":{"type":"integer","minimum":4,"maximum":MAX_SKILL_PAGE_BYTES}
                },
                "required":["name"],
                "additionalProperties":false
            }),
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
                AthenaError::Config(format!(
                    "unknown skill {name}; use search_skills to find an exact name"
                ))
            })?;
        let offset = unsigned_arg(&args, "offset", 0)?;
        let max_bytes = unsigned_arg(&args, "max_bytes", MAX_SKILL_PAGE_BYTES as u64)?;
        if !(4..=MAX_SKILL_PAGE_BYTES as u64).contains(&max_bytes) {
            return Err(AthenaError::Config(
                "max_bytes must be between 4 and 16384".into(),
            ));
        }
        validate_path(skill).await?;
        let mut file = tokio::fs::File::open(&skill.skill_md_path).await?;
        let metadata = file.metadata().await?;
        if !metadata.is_file() || offset > metadata.len() {
            return Err(AthenaError::Config(
                "skill offset is past the end of a regular skill file".into(),
            ));
        }
        file.seek(SeekFrom::Start(offset)).await?;
        // The extra four bytes let us find a UTF-8 boundary without ever
        // reading or allocating proportional to the skill's complete body.
        let mut bytes = Vec::with_capacity(max_bytes as usize + 4);
        file.take(max_bytes + 4).read_to_end(&mut bytes).await?;
        if bytes.first().is_some_and(|byte| byte & 0xc0 == 0x80) {
            return Err(AthenaError::Config(
                "skill offset is not a UTF-8 boundary; use the returned next_call".into(),
            ));
        }
        let mut end = bytes.len().min(max_bytes as usize);
        while end > 0 && bytes.get(end).is_some_and(|byte| byte & 0xc0 == 0x80) {
            end -= 1;
        }
        let content = std::str::from_utf8(&bytes[..end])
            .map_err(|_| AthenaError::Config("skill instructions are not valid UTF-8".into()))?;
        if end == 0 && offset < metadata.len() {
            return Err(AthenaError::Config(
                "skill file changed while reading; restart activation".into(),
            ));
        }
        validate_path(skill).await?;
        let next_offset = offset + end as u64;
        let has_more = next_offset < metadata.len();
        let next_call = has_more.then(|| json!({"name":"activate_skill","arguments":{"name":name,"offset":next_offset,"max_bytes":max_bytes}}));
        bounded_result(
            json!({
                "name":name,"content":content,"offset":offset,"page_bytes":end,
                "total_bytes":metadata.len(),"has_more":has_more,
                "next_offset":has_more.then_some(next_offset),"next_call":next_call
            }),
            BTreeMap::from([("skill_path".into(), json!(skill.skill_md_path))]),
        )
    }
}

async fn validate_path(skill: &SkillSummary) -> Result<(), AthenaError> {
    let current = strip_verbatim_prefix(&tokio::fs::canonicalize(&skill.skill_md_path).await?);
    if current != skill.skill_md_path {
        return Err(AthenaError::Config(
            "skill path changed after discovery; rediscover workspace skills".into(),
        ));
    }
    Ok(())
}
