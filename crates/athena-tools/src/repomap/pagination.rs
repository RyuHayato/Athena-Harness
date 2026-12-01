//! Stateless, query-bound pagination for the registered search tools. A cursor
//! names the last consumed entry/line, never the one-hit lookahead. Traversal
//! assumes an unchanged workspace; a partially consumed file is fingerprinted.

use super::{forward_relative, selected_root, walker, GrepOptions, MAX_FILE_BYTES};
use ignore::overrides::OverrideBuilder;
use regex::RegexBuilder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path, sync::OnceLock};

const PAGE_BYTES: usize = 96 * 1024;
const EXCERPT_BYTES: usize = 2048;
const SCAN_ENTRIES: usize = 4096;
const SCAN_FILES: usize = 64;
const SCAN_BYTES: usize = 8 * 1024 * 1024;
const TOKEN_BYTES: usize = 4096;
const INVALID_CURSOR: &str =
    "invalid, expired, or mismatched continuation; restart without continuation";

#[derive(Debug, Serialize)]
pub struct SearchHit {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    pub excerpt_truncated: bool,
}

/// Counts describe new candidates inspected/read after seeking this cursor,
/// not repository totals or the directory entries revisited while seeking.
#[derive(Debug, Serialize)]
pub struct SearchPage {
    pub lines: Vec<String>,
    pub matches: Vec<SearchHit>,
    pub continuation: Option<String>,
    pub scan_complete: bool,
    pub stop_reason: &'static str,
    pub scanned_entries: usize,
    pub scanned_files: usize,
    pub scanned_bytes: usize,
}

impl SearchPage {
    fn new() -> Self {
        Self {
            lines: Vec::new(),
            matches: Vec::new(),
            continuation: None,
            scan_complete: true,
            stop_reason: "complete",
            scanned_entries: 0,
            scanned_files: 0,
            scanned_bytes: 0,
        }
    }

    fn pause(&mut self, query: &str, position: Option<Position>, reason: &'static str) {
        self.continuation = Some(encode_cursor(query, position));
        self.scan_complete = false;
        self.stop_reason = reason;
    }

    pub fn render(&self, tool: &str) -> String {
        let mut output = self.lines.join("\n");
        if let Some(token) = &self.continuation {
            if !output.is_empty() {
                output.push('\n');
            }
            let status = match self.stop_reason {
                "zero_limit" => "No results requested; set max_results above 0",
                "scan_budget" => "Scan budget reached; more matches may remain",
                _ => "More results remain",
            };
            output.push_str(&format!(
                "[{status}. Repeat {tool} with the same search arguments and \"continuation\":\"{token}\". Keep the workspace unchanged while paging.]"
            ));
        }
        output
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    // Hashes keep tokens bounded even for long paths. Never used as a path.
    entry: String,
    next_line: Option<usize>,
    emitted_through: usize,
    digest: Option<String>,
}

impl Position {
    fn after(entry: String) -> Self {
        Self {
            entry,
            next_line: None,
            emitted_through: 0,
            digest: None,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    version: u8,
    query: String,
    position: Option<Position>,
}

fn hash(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn token_mac(payload: &[u8]) -> String {
    static SECRET: OnceLock<[u8; 32]> = OnceLock::new();
    let secret = SECRET.get_or_init(|| {
        let mut secret = [0; 32];
        secret[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        secret[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        secret
    });
    let mut mac = Sha256::new();
    mac.update(secret);
    mac.update(Sha256::digest(payload));
    hex::encode(mac.finalize())
}

fn encode_cursor(query: &str, position: Option<Position>) -> String {
    let payload = serde_json::to_vec(&Cursor {
        version: 1,
        query: query.into(),
        position,
    })
    .expect("serializable cursor");
    format!("v1.{}.{}", hex::encode(&payload), token_mac(&payload))
}

fn is_hash(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn decode_cursor(token: Option<&str>, query: &str) -> Result<Option<Position>, String> {
    let Some(token) = token else { return Ok(None) };
    if token.len() > TOKEN_BYTES {
        return Err(INVALID_CURSOR.into());
    }
    let mut parts = token.split('.');
    if parts.next() != Some("v1") {
        return Err(INVALID_CURSOR.into());
    }
    let payload =
        hex::decode(parts.next().ok_or(INVALID_CURSOR)?).map_err(|_| INVALID_CURSOR.to_owned())?;
    let signature = parts.next().ok_or(INVALID_CURSOR)?;
    if parts.next().is_some() || signature != token_mac(&payload) {
        return Err(INVALID_CURSOR.into());
    }
    let cursor: Cursor = serde_json::from_slice(&payload).map_err(|_| INVALID_CURSOR.to_owned())?;
    if cursor.version != 1 || cursor.query != query {
        return Err(INVALID_CURSOR.into());
    }
    if let Some(position) = &cursor.position {
        let valid = is_hash(&position.entry)
            && match position.next_line {
                Some(line) => {
                    line > 0
                        && line <= MAX_FILE_BYTES as usize + 1
                        && position.emitted_through >= line
                        && position.emitted_through <= MAX_FILE_BYTES as usize + 1
                        && position.digest.as_deref().is_some_and(is_hash)
                }
                None => position.emitted_through == 0 && position.digest.is_none(),
            };
        if !valid {
            return Err(INVALID_CURSOR.into());
        }
    }
    Ok(cursor.position)
}

fn query_key(root: &Path, selected: &Path, args: serde_json::Value) -> String {
    hash(
        &serde_json::to_vec(&serde_json::json!({
            "root": root.to_string_lossy(),
            "selected": selected.to_string_lossy(),
            "arguments": args,
        }))
        .expect("serializable query"),
    )
}

fn excerpt(line: &str) -> (String, bool) {
    if line.len() <= EXCERPT_BYTES {
        return (line.into(), false);
    }
    let marker = " … [line excerpt truncated; use read_file] … ";
    let budget = (EXCERPT_BYTES - marker.len()) / 2;
    let mut head = budget;
    while !line.is_char_boundary(head) {
        head -= 1;
    }
    let mut tail = line.len() - budget;
    while !line.is_char_boundary(tail) {
        tail += 1;
    }
    (format!("{}{marker}{}", &line[..head], &line[tail..]), true)
}

/// A sorted ignore-aware walk reads at most a bounded number of new files per
/// page. It seeks the cursor by walking the prior prefix without rereading it.
/// Page limits can change between requests; all search semantics are bound.
pub fn grep_search_page(
    root: &Path,
    pattern: &str,
    options: GrepOptions<'_>,
    continuation: Option<&str>,
) -> Result<SearchPage, String> {
    let regex = RegexBuilder::new(pattern)
        .case_insensitive(options.case_insensitive)
        .build()
        .map_err(|error| error.to_string())?;
    let selected = selected_root(root, options.path)?;
    let root = root.canonicalize().map_err(|error| error.to_string())?;
    let context = options.context_lines.min(20);
    let query = query_key(
        &root,
        &selected,
        serde_json::json!({
            "tool":"grep_search", "pattern":pattern, "include":options.include,
            "case_insensitive":options.case_insensitive, "context_lines":context,
        }),
    );
    let resume = decode_cursor(continuation, &query)?;
    let mut page = SearchPage::new();
    let limit = options.max_results.min(10_000);
    let mut walk = walker(&selected);
    walk.sort_by_file_name(|a, b| a.cmp(b));
    if let Some(include) = options.include {
        let mut overrides = OverrideBuilder::new(&selected);
        overrides.add(include).map_err(|error| error.to_string())?;
        walk.overrides(overrides.build().map_err(|error| error.to_string())?);
    }
    if limit == 0 {
        page.pause(&query, resume, "zero_limit");
        return Ok(page);
    }
    let mut found = resume.is_none();
    let mut progress = resume.clone();
    let mut last_hit = resume.clone();
    let mut output_bytes = 0;
    for entry in walk.build() {
        let entry = entry.map_err(|error| error.to_string())?;
        let display = forward_relative(&root, entry.path());
        let key = hash(display.as_bytes());
        let mut start_line = 0;
        let mut emitted_through = 0;
        let mut expected_digest = None;
        if !found {
            let position = resume.as_ref().expect("cursor position");
            if position.entry != key {
                continue;
            }
            found = true;
            match position.next_line {
                Some(line) => {
                    start_line = line;
                    emitted_through = position.emitted_through;
                    expected_digest = position.digest.as_deref();
                }
                None => continue,
            }
        }
        if page.scanned_entries >= SCAN_ENTRIES
            || page.scanned_files >= SCAN_FILES
            || page.scanned_bytes >= SCAN_BYTES
        {
            page.pause(&query, progress, "scan_budget");
            return Ok(page);
        }
        page.scanned_entries += 1;
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            progress = Some(Position::after(key));
            continue;
        }
        // Recheck confinement before opening each candidate, including symlinks
        // which may have changed since the walker inspected the entry.
        let file = crate::paths::resolve(&root, &entry.path().to_string_lossy(), true, true, false)
            .map_err(|error| error.to_string())?;
        let mut bytes = Vec::new();
        let read = std::fs::File::open(file)
            .and_then(|file| file.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes));
        page.scanned_files += 1;
        page.scanned_bytes += bytes.len();
        if read.is_err() {
            if expected_digest.is_some() {
                return Err("continuation file is unreadable; restart without continuation".into());
            }
            progress = Some(Position::after(key));
            continue;
        }
        let digest = hash(&bytes);
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err("continuation file changed; restart without continuation".into());
        }
        if bytes.len() > MAX_FILE_BYTES as usize || crate::text::is_binary(&bytes) {
            progress = Some(Position::after(key));
            continue;
        }
        let Ok(text) = std::str::from_utf8(&bytes) else {
            progress = Some(Position::after(key));
            continue;
        };
        let lines: Vec<&str> = text.lines().collect();
        for index in start_line..lines.len() {
            if !regex.is_match(lines[index]) {
                continue;
            }
            // This is only lookahead: leave the continuation at the last hit.
            if page.matches.len() >= limit {
                page.pause(&query, last_hit, "result_limit");
                return Ok(page);
            }
            let begin = index.saturating_sub(context).max(emitted_through);
            let mut end = (index + context + 1).min(lines.len());
            // Do not render a future match as context before its own page.
            if let Some(next) = (index + 1..end).find(|&row| regex.is_match(lines[row])) {
                end = next;
            }
            let mut rows: Vec<String> = (begin..end)
                .map(|row| {
                    let marker = if row == index { ':' } else { '-' };
                    format!(
                        "{display}{marker}{}{marker}{}",
                        row + 1,
                        excerpt(lines[row]).0
                    )
                })
                .collect();
            let mut cost: usize = rows.iter().map(|row| row.len() + 1).sum();
            if cost > PAGE_BYTES {
                rows = vec![format!(
                    "{display}:{}:{}",
                    index + 1,
                    excerpt(lines[index]).0
                )];
                end = index + 1;
                cost = rows[0].len() + 1;
            }
            if cost > PAGE_BYTES {
                return Err(
                    "matching path exceeds search page size; search a narrower path".into(),
                );
            }
            if output_bytes + cost > PAGE_BYTES {
                page.pause(&query, last_hit, "output_limit");
                return Ok(page);
            }
            page.lines.extend(rows);
            page.matches.push(SearchHit {
                path: display.clone(),
                line: Some(index + 1),
                excerpt_truncated: lines[index].len() > EXCERPT_BYTES,
            });
            output_bytes += cost;
            emitted_through = end;
            last_hit = Some(Position {
                entry: key.clone(),
                next_line: Some(index + 1),
                emitted_through,
                digest: Some(digest.clone()),
            });
        }
        progress = Some(Position::after(key));
    }
    if !found {
        return Err("continuation entry disappeared; restart without continuation".into());
    }
    Ok(page)
}

pub fn glob_search_page(
    root: &Path,
    path: Option<&Path>,
    pattern: &str,
    max_results: usize,
    continuation: Option<&str>,
) -> Result<SearchPage, String> {
    let selected = selected_root(root, path)?;
    let root = root.canonicalize().map_err(|error| error.to_string())?;
    let query = query_key(
        &root,
        &selected,
        serde_json::json!({
            "tool":"glob_search", "pattern":pattern,
        }),
    );
    let resume = decode_cursor(continuation, &query)?;
    let mut overrides = OverrideBuilder::new(&selected);
    overrides.add(pattern).map_err(|error| error.to_string())?;
    let overrides = overrides.build().map_err(|error| error.to_string())?;
    let mut page = SearchPage::new();
    let limit = max_results.min(10_000);
    if limit == 0 {
        page.pause(&query, resume, "zero_limit");
        return Ok(page);
    }
    let mut walk = walker(&selected);
    walk.overrides(overrides);
    walk.sort_by_file_name(|a, b| a.cmp(b));
    let mut found = resume.is_none();
    let mut progress = resume.clone();
    let mut last_hit = resume.clone();
    let mut output_bytes = 0;
    for entry in walk.build() {
        let entry = entry.map_err(|error| error.to_string())?;
        let display = forward_relative(&root, entry.path());
        let key = hash(display.as_bytes());
        if !found {
            if resume
                .as_ref()
                .is_some_and(|position| position.entry == key)
            {
                found = true;
            }
            continue;
        }
        if page.scanned_entries >= SCAN_ENTRIES {
            page.pause(&query, progress, "scan_budget");
            return Ok(page);
        }
        page.scanned_entries += 1;
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            progress = Some(Position::after(key));
            continue;
        }
        page.scanned_files += 1;
        crate::paths::resolve(&root, &entry.path().to_string_lossy(), true, true, false)
            .map_err(|error| error.to_string())?;
        if page.matches.len() >= limit {
            page.pause(&query, last_hit, "result_limit");
            return Ok(page);
        }
        if display.len() + 1 > PAGE_BYTES {
            return Err("matching path exceeds search page size; search a narrower path".into());
        }
        if output_bytes + display.len() + 1 > PAGE_BYTES {
            page.pause(&query, last_hit, "output_limit");
            return Ok(page);
        }
        output_bytes += display.len() + 1;
        page.lines.push(display.clone());
        page.matches.push(SearchHit {
            path: display,
            line: None,
            excerpt_truncated: false,
        });
        last_hit = Some(Position::after(key));
        progress = last_hit.clone();
    }
    if !found {
        return Err("continuation entry disappeared; restart without continuation".into());
    }
    Ok(page)
}
