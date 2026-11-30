//! Fast, zero-C-dependency lexical symbol extraction for Rust, TypeScript/
//! JavaScript, Python, and Go.
//!
//! A masking pass blanks comments and string literals while preserving byte
//! offsets and newlines, so declaration regexes never match inside `//`, `/* */
//! `, or `#` comments or inside string literals, and brace/indent extent scans
//! only follow real code.

use crate::edit::read_file::line_hash;
use regex::Regex;
use std::path::Path;
use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Language {
    Rust,
    TypeScript,
    Python,
    Go,
}

/// Map a source-file extension to its analyzer language.
pub fn language_of(path: impl AsRef<Path>) -> Option<Language> {
    let ext = path.as_ref().extension().and_then(|ext| ext.to_str())?;
    match ext {
        "rs" => Some(Language::Rust),
        "ts" | "tsx" | "mts" | "cts" | "js" | "jsx" | "mjs" | "cjs" => Some(Language::TypeScript),
        "py" => Some(Language::Python),
        "go" => Some(Language::Go),
        _ => None,
    }
}

/// One extracted declaration with its lexical extent.
#[derive(Debug, Clone)]
pub struct SymbolEntry {
    pub name: String,
    pub kind: &'static str,
    pub signature: String,
    pub start_line: usize,
    pub end_line: usize,
    pub exported: bool,
}

fn newline_or_len(bytes: &[u8], from: usize) -> usize {
    bytes[from..]
        .iter()
        .position(|&byte| byte == b'\n')
        .map_or(bytes.len(), |position| from + position)
}

fn mask_span(out: &mut [u8], start: usize, end: usize) {
    let end = end.min(out.len());
    for byte in &mut out[start..end] {
        if *byte != b'\n' {
            *byte = b' ';
        }
    }
}

fn quoted_end(bytes: &[u8], start: usize, quote: u8, allow_newline: bool) -> usize {
    let mut j = start + 1;
    while j < bytes.len() {
        match bytes[j] {
            b'\\' => j += 1,
            byte if byte == quote => return j + 1,
            b'\n' if !allow_newline => return j,
            _ => {}
        }
        j += 1;
    }
    bytes.len()
}

fn mask_quote(bytes: &[u8], out: &mut [u8], start: usize, quote: u8, allow_newline: bool) -> usize {
    let end = quoted_end(bytes, start, quote, allow_newline);
    mask_span(out, start, end);
    end
}

/// Distinguish Rust char literals (`'x'`, `'\n'`) from lifetimes (`'a`).
fn is_char_literal(bytes: &[u8], quote_at: usize) -> bool {
    match bytes.get(quote_at + 1) {
        None => false,
        Some(&b'\\') => (quote_at + 2..bytes.len().min(quote_at + 12))
            .any(|j| bytes[j] == b'\''),
        Some(&second) => bytes.get(quote_at + 2) == Some(&b'\'') && second != b'\'',
    }
}

fn block_comment_end(bytes: &[u8], start: usize, nesting: bool) -> usize {
    let mut depth = 1i32;
    let mut j = start + 2;
    while j < bytes.len() {
        if nesting && bytes[j..].starts_with(b"/*") {
            depth += 1;
            j += 2;
            continue;
        }
        if bytes[j..].starts_with(b"*/") {
            depth -= 1;
            j += 2;
            if depth == 0 {
                return j;
            }
            continue;
        }
        j += 1;
    }
    bytes.len()
}

/// End of a Rust raw string opened at `open_quote` with `hashes` leading `#`.
fn raw_string_end(bytes: &[u8], open_quote: usize, hashes: usize) -> usize {
    let mut j = open_quote + 1;
    while j < bytes.len() {
        if bytes[j] == b'"' {
            let mut k = j + 1;
            let mut seen = 0usize;
            while k < bytes.len() && bytes[k] == b'#' && seen < hashes {
                seen += 1;
                k += 1;
            }
            if seen == hashes {
                return k;
            }
        }
        j += 1;
    }
    bytes.len()
}

fn python_triple_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut j = start + 3;
    while j < bytes.len() {
        if bytes[j] == b'\\' {
            j += 2;
            continue;
        }
        if bytes[j] == quote
            && bytes.get(j + 1) == Some(&quote)
            && bytes.get(j + 2) == Some(&quote)
        {
            return j + 3;
        }
        j += 1;
    }
    bytes.len()
}

fn rust_jump(bytes: &[u8], out: &mut [u8], i: usize, c: u8) -> Option<usize> {
    if c == b'/' && bytes.get(i + 1) == Some(&b'/') {
        let end = newline_or_len(bytes, i);
        mask_span(out, i, end);
        return Some(end);
    }
    if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
        let end = block_comment_end(bytes, i, true);
        mask_span(out, i, end);
        return Some(end);
    }
    if c == b'"' {
        return Some(mask_quote(bytes, out, i, b'"', false));
    }
    if c == b'\'' && is_char_literal(bytes, i) {
        return Some(mask_quote(bytes, out, i, b'\'', false));
    }
    if c == b'b' || c == b'r' {
        let mut j = i + 1;
        let raw = bytes.get(j) == Some(&b'r');
        if raw {
            j += 1;
        }
        match bytes.get(j) {
            Some(b'"') => return Some(mask_quote(bytes, out, j, b'"', false)),
            Some(b'\'') if is_char_literal(bytes, j) => {
                return Some(mask_quote(bytes, out, j, b'\'', false));
            }
            Some(b'#') if raw => {
                let hashes = bytes[j..].iter().take_while(|&&byte| byte == b'#').count();
                if bytes.get(j + hashes) == Some(&b'"') {
                    let end = raw_string_end(bytes, j + hashes, hashes);
                    mask_span(out, i, end);
                    return Some(end);
                }
            }
            _ => {}
        }
    }
    None
}

fn ts_jump(bytes: &[u8], out: &mut [u8], i: usize, c: u8) -> Option<usize> {
    if c == b'/' && bytes.get(i + 1) == Some(&b'/') {
        let end = newline_or_len(bytes, i);
        mask_span(out, i, end);
        return Some(end);
    }
    if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
        let end = block_comment_end(bytes, i, false);
        mask_span(out, i, end);
        return Some(end);
    }
    if c == b'\'' || c == b'"' {
        return Some(mask_quote(bytes, out, i, c, false));
    }
    if c == b'`' {
        return Some(mask_quote(bytes, out, i, c, true));
    }
    None
}

fn python_jump(bytes: &[u8], out: &mut [u8], i: usize, c: u8) -> Option<usize> {
    if c == b'#' {
        let end = newline_or_len(bytes, i);
        mask_span(out, i, end);
        return Some(end);
    }
    if c == b'\'' || c == b'"' {
        if bytes.get(i + 1) == Some(&c) && bytes.get(i + 2) == Some(&c) {
            let end = python_triple_end(bytes, i, c);
            mask_span(out, i, end);
            return Some(end);
        }
        return Some(mask_quote(bytes, out, i, c, false));
    }
    None
}

fn go_jump(bytes: &[u8], out: &mut [u8], i: usize, c: u8) -> Option<usize> {
    if c == b'/' && bytes.get(i + 1) == Some(&b'/') {
        let end = newline_or_len(bytes, i);
        mask_span(out, i, end);
        return Some(end);
    }
    if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
        let end = block_comment_end(bytes, i, false);
        mask_span(out, i, end);
        return Some(end);
    }
    if c == b'"' || c == b'\'' {
        return Some(mask_quote(bytes, out, i, c, false));
    }
    if c == b'`' {
        return Some(mask_quote(bytes, out, i, c, true));
    }
    None
}

/// Blank comments and string literals with spaces while preserving newlines
/// and byte offsets, so downstream regexes and extent scans only see code.
pub fn mask_code(lang: Language, text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = bytes.to_vec();
    let len = bytes.len();
    let mut i = 0usize;
    while i < len {
        let jump = match lang {
            Language::Rust => rust_jump(bytes, &mut out, i, bytes[i]),
            Language::TypeScript => ts_jump(bytes, &mut out, i, bytes[i]),
            Language::Python => python_jump(bytes, &mut out, i, bytes[i]),
            Language::Go => go_jump(bytes, &mut out, i, bytes[i]),
        };
        i = jump.map_or(i + 1, |next| next.max(i + 1));
    }
    String::from_utf8(out).expect("masking replaces whole spans with spaces, preserving UTF-8")
}

struct RawDecl {
    start: usize,
    name: String,
    kind: &'static str,
    exported: bool,
}

fn rust_main_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?m)^[ \t]*(?:(pub(?:\s*\([^)]*\))?|async|unsafe|const)\s+)*(?P<kw>fn|struct|enum|trait|type|mod|impl)\b",
        )
        .expect("static regex")
    })
}

fn rust_const_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?m)^[ \t]*(?P<pub>pub(?:\s*\([^)]*\))?\s+)?(?P<kw>static|const)\s+(?:mut\s+)?(?P<name>[A-Za-z_][A-Za-z0-9_]*)",
        )
        .expect("static regex")
    })
}

fn ident_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"[A-Za-z_][A-Za-z0-9_]*").expect("static regex"))
}

fn next_ident(after_keyword: &str) -> Option<String> {
    let text = after_keyword.trim_start();
    let mut chars = text.char_indices();
    let (_, first) = chars.next()?;
    if first.is_ascii_alphabetic() || first == '_' {
        let end = text
            .char_indices()
            .find(|(index, ch)| *index > 0 && !ch.is_ascii_alphanumeric() && *ch != '_')
            .map_or(text.len(), |(index, _)| index);
        return Some(text[..end.max(1)].to_owned());
    }
    None
}

/// Name of the type an `impl` block targets, best-effort on real-world code.
fn impl_name(after_keyword: &str) -> Option<String> {
    let segment = after_keyword.split(['{', ';', '\n']).next()?;
    if let Some((_, self_type)) = segment.split_once(" for ") {
        return ident_regex()
            .find_iter(self_type)
            .last()
            .map(|m| m.as_str().to_owned());
    }
    // First identifier at angle-bracket depth 0 that is not a lifetime.
    let mut depth = 0i32;
    for m in ident_regex().find_iter(segment) {
        let start = m.start();
        let preceding = if start == 0 { ' ' } else { segment[..start].chars().last().unwrap_or(' ') };
        if preceding == '\'' {
            continue;
        }
        depth += segment[..start].bytes().filter(|&b| b == b'<').count() as i32;
        depth -= segment[..start].bytes().filter(|&b| b == b'>').count() as i32;
        if depth == 0 {
            return Some(m.as_str().to_owned());
        }
    }
    None
}

fn rust_decls(masked: &str) -> Vec<RawDecl> {
    let mut out = Vec::new();
    for caps in rust_main_regex().captures_iter(masked) {
        let whole = caps.get(0).expect("whole match");
        let keyword = caps.name("kw").expect("keyword group").as_str();
        let exported = whole.as_str().contains("pub");
        let after = &masked[whole.end()..];
        if keyword == "impl" {
            if let Some(name) = impl_name(after) {
                out.push(RawDecl {
                    start: whole.start(),
                    name,
                    kind: "impl",
                    exported: false,
                });
            }
            continue;
        }
        let kind = match keyword {
            "fn" => "fn",
            "struct" => "struct",
            "enum" => "enum",
            "trait" => "trait",
            "type" => "type",
            _ => "mod",
        };
        if let Some(name) = next_ident(after) {
            out.push(RawDecl {
                start: whole.start(),
                name,
                kind,
                exported,
            });
        }
    }
    for caps in rust_const_regex().captures_iter(masked) {
        let name = caps["name"].to_owned();
        // `const fn foo()` is a function; the main regex already captured it.
        if matches!(name.as_str(), "fn" | "async" | "unsafe" | "extern") {
            continue;
        }
        out.push(RawDecl {
            start: caps.get(0).expect("whole match").start(),
            name,
            kind: if caps.name("kw").is_some_and(|m| m.as_str() == "static") {
                "static"
            } else {
                "const"
            },
            exported: caps.name("pub").is_some(),
        });
    }
    out
}

fn ts_statics() -> impl IntoIterator<Item = &'static Regex> {
    static FUNCTION: OnceLock<Regex> = OnceLock::new();
    static CLASS: OnceLock<Regex> = OnceLock::new();
    static INTERFACE: OnceLock<Regex> = OnceLock::new();
    static TYPE: OnceLock<Regex> = OnceLock::new();
    static ENUM: OnceLock<Regex> = OnceLock::new();
    static VAR: OnceLock<Regex> = OnceLock::new();
    static METHOD: OnceLock<Regex> = OnceLock::new();
    [
        FUNCTION.get_or_init(|| {
            Regex::new(
                r"(?m)^[ \t]*(?P<exp>export\s+)?(?:default\s+)?(?:async\s+)?function\s*\*?\s*(?P<name>[A-Za-z_$][\w$]*)",
            )
            .expect("static regex")
        }),
        CLASS.get_or_init(|| {
            Regex::new(
                r"(?m)^[ \t]*(?P<exp>export\s+)?(?:default\s+)?(?:abstract\s+)?class\s+(?P<name>[A-Za-z_$][\w$]*)",
            )
            .expect("static regex")
        }),
        INTERFACE.get_or_init(|| {
            Regex::new(r"(?m)^[ \t]*(?P<exp>export\s+)?interface\s+(?P<name>[A-Za-z_$][\w$]*)")
                .expect("static regex")
        }),
        TYPE.get_or_init(|| {
            Regex::new(r"(?m)^[ \t]*(?P<exp>export\s+)?type\s+(?P<name>[A-Za-z_$][\w$]*)")
                .expect("static regex")
        }),
        ENUM.get_or_init(|| {
            Regex::new(
                r"(?m)^[ \t]*(?P<exp>export\s+)?(?:const\s+)?enum\s+(?P<name>[A-Za-z_$][\w$]*)",
            )
            .expect("static regex")
        }),
        VAR.get_or_init(|| {
            Regex::new(
                r"(?m)^[ \t]*(?P<exp>export\s+)?(?:const|let|var)\s+(?P<name>[A-Za-z_$][\w$]*)\s*=\s*",
            )
            .expect("static regex")
        }),
        METHOD.get_or_init(|| {
            Regex::new(r"(?m)^[ \t]+(?P<name>[A-Za-z_$][\w$]*)\s*\([^;{}]*\)\s*\{")
                .expect("static regex")
        }),
    ]
}

const TS_CONTROL_KEYWORDS: [&str; 14] = [
    "if", "else", "for", "while", "do", "switch", "case", "catch", "try", "finally", "return",
    "await", "yield", "new",
];

fn ts_decls(masked: &str) -> Vec<RawDecl> {
    let kinds = ["function", "class", "interface", "type", "enum", "const", "method"];
    let mut out = Vec::new();
    for (regex, kind) in ts_statics().into_iter().zip(kinds) {
        for caps in regex.captures_iter(masked) {
            let name = caps["name"].to_owned();
            if kind == "method"
                && (TS_CONTROL_KEYWORDS.contains(&name.as_str()) || name == "function")
            {
                continue;
            }
            out.push(RawDecl {
                start: caps.get(0).expect("whole match").start(),
                name,
                kind,
                exported: caps.name("exp").is_some(),
            });
        }
    }
    out
}

fn python_regexes() -> &'static (Regex, Regex) {
    static RE: OnceLock<(Regex, Regex)> = OnceLock::new();
    RE.get_or_init(|| {
        (
            Regex::new(r"(?m)^[ \t]*(?:async\s+)?def\s+(?P<name>[A-Za-z_]\w*)").expect("static regex"),
            Regex::new(r"(?m)^[ \t]*class\s+(?P<name>[A-Za-z_]\w*)").expect("static regex"),
        )
    })
}

fn python_decls(masked: &str) -> Vec<RawDecl> {
    let (def, class) = python_regexes();
    let mut out = Vec::new();
    for caps in def.captures_iter(masked) {
        let name = caps["name"].to_owned();
        out.push(RawDecl {
            start: caps.get(0).expect("whole match").start(),
            kind: "function",
            exported: !name.starts_with('_'),
            name,
        });
    }
    for caps in class.captures_iter(masked) {
        let name = caps["name"].to_owned();
        out.push(RawDecl {
            start: caps.get(0).expect("whole match").start(),
            kind: "class",
            exported: !name.starts_with('_'),
            name,
        });
    }
    out
}

fn go_regexes() -> &'static (Regex, Regex, Regex, Regex) {
    static RE: OnceLock<(Regex, Regex, Regex, Regex)> = OnceLock::new();
    RE.get_or_init(|| {
        (
            Regex::new(r"(?m)^[ \t]*func\s+(?:\([^)]*\)\s*)?(?P<name>[A-Za-z_]\w*)\s*\(")
                .expect("static regex"),
            Regex::new(r"(?m)^[ \t]*type\s+(?P<name>[A-Za-z_]\w*)\s+(?P<base>struct|interface)\b")
                .expect("static regex"),
            Regex::new(r"(?m)^[ \t]*type\s+(?P<name>[A-Za-z_]\w*)\s+(?P<rest>[=\w.\[\]*&]+)")
                .expect("static regex"),
            Regex::new(r"(?m)^[ \t]*(?:var|const)\s+(?P<name>[A-Za-z_]\w*)").expect("static regex"),
        )
    })
}

fn go_exported(name: &str) -> bool {
    name.chars().next().is_some_and(|c| c.is_ascii_uppercase())
}

fn go_decls(masked: &str) -> Vec<RawDecl> {
    let (func, type_decl, type_alias, var) = go_regexes();
    let mut out = Vec::new();
    for caps in func.captures_iter(masked) {
        let name = caps["name"].to_owned();
        out.push(RawDecl {
            start: caps.get(0).expect("whole match").start(),
            kind: "func",
            exported: go_exported(&name),
            name,
        });
    }
    for caps in type_decl.captures_iter(masked) {
        let name = caps["name"].to_owned();
        let kind = if caps.name("base").is_some_and(|m| m.as_str() == "interface") {
            "interface"
        } else {
            "struct"
        };
        out.push(RawDecl {
            start: caps.get(0).expect("whole match").start(),
            kind,
            exported: go_exported(&name),
            name,
        });
    }
    for caps in type_alias.captures_iter(masked) {
        // struct/interface bodies are handled by the typed regex above.
        if matches!(
            caps.name("rest").map(|m| m.as_str()),
            Some("struct" | "interface")
        ) {
            continue;
        }
        let name = caps["name"].to_owned();
        out.push(RawDecl {
            start: caps.get(0).expect("whole match").start(),
            kind: "type",
            exported: go_exported(&name),
            name,
        });
    }
    for caps in var.captures_iter(masked) {
        let name = caps["name"].to_owned();
        out.push(RawDecl {
            start: caps.get(0).expect("whole match").start(),
            kind: "var",
            exported: go_exported(&name),
            name,
        });
    }
    out
}

fn brace_or_semicolon_extent(bytes: &[u8], from: usize, max_open_newlines: usize) -> usize {
    let mut depth = 0i32;
    let mut opened = false;
    let mut newlines = 0usize;
    let mut i = from;
    while i < bytes.len() {
        match bytes[i] {
            b'{' => {
                depth += 1;
                opened = true;
            }
            b'}' => {
                depth -= 1;
                if opened && depth <= 0 {
                    return i;
                }
            }
            b';' if !opened => return i,
            b'\n' if !opened => {
                newlines += 1;
                if newlines > max_open_newlines {
                    return i;
                }
            }
            _ => {}
        }
        i += 1;
    }
    bytes.len().saturating_sub(1)
}

fn indent_of(line: &str) -> usize {
    line.chars()
        .take_while(|ch| *ch == ' ' || *ch == '\t')
        .count()
}

fn python_extent(masked: &str, decl_start: usize) -> usize {
    let lines: Vec<&str> = masked.split('\n').collect();
    let decl_line = bytes_before_newlines(masked.as_bytes(), decl_start);
    let decl_line = decl_line.min(lines.len().saturating_sub(1));
    let decl_indent = indent_of(lines[decl_line]);
    let mut last_body = decl_line;
    for (index, line) in lines.iter().enumerate().skip(decl_line + 1) {
        let trimmed = line.trim_end_matches('\r').trim();
        if trimmed.is_empty() {
            continue;
        }
        if indent_of(line) > decl_indent {
            last_body = index;
        } else {
            break;
        }
    }
    let start_of_last: usize = lines[..last_body].iter().map(|l| l.len() + 1).sum();
    (start_of_last + lines[last_body].len())
        .saturating_sub(1)
        .max(decl_start)
}

fn bytes_before_newlines(bytes: &[u8], offset: usize) -> usize {
    bytes[..offset].iter().filter(|&&byte| byte == b'\n').count()
}

fn decl_extent(lang: Language, masked: &str, decl: &RawDecl) -> usize {
    let bytes = masked.as_bytes();
    match lang {
        Language::Rust => brace_or_semicolon_extent(bytes, decl.start, 40),
        Language::TypeScript => brace_or_semicolon_extent(bytes, decl.start, 4),
        Language::Python => python_extent(masked, decl.start),
        Language::Go => {
            let line_end = newline_or_len(bytes, decl.start);
            match bytes[decl.start..line_end].iter().position(|&b| b == b'{') {
                Some(position) => brace_or_semicolon_extent(bytes, decl.start + position, 1),
                None => line_end.saturating_sub(1).max(decl.start),
            }
        }
    }
}

fn clamp_signature(line: &str) -> String {
    const MAX: usize = 120;
    if line.len() <= MAX {
        return line.to_owned();
    }
    let mut end = MAX;
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &line[..end])
}

fn line_starts(masked: &str) -> Vec<usize> {
    let mut starts = vec![0usize];
    for (index, byte) in masked.bytes().enumerate() {
        if byte == b'\n' {
            starts.push(index + 1);
        }
    }
    starts
}

fn line_number(starts: &[usize], offset: usize) -> usize {
    match starts.binary_search(&offset) {
        Ok(index) => index + 1,
        Err(index) => index.max(1),
    }
}

/// Extract symbols from raw source text (masking is performed internally).
pub fn analyze(lang: Language, text: &str) -> Vec<SymbolEntry> {
    let masked = mask_code(lang, text);
    analyze_masked(lang, &masked, text)
}

/// Extract symbols when the masked form was already computed (repo-map hot path).
pub fn analyze_masked(lang: Language, masked: &str, raw: &str) -> Vec<SymbolEntry> {
    let decls = match lang {
        Language::Rust => rust_decls(masked),
        Language::TypeScript => ts_decls(masked),
        Language::Python => python_decls(masked),
        Language::Go => go_decls(masked),
    };
    let starts = line_starts(masked);
    let raw_lines: Vec<&str> = raw.lines().collect();
    let mut entries = Vec::with_capacity(decls.len());
    for decl in decls {
        let end_offset = decl_extent(lang, masked, &decl);
        let start_line = line_number(&starts, decl.start);
        let end_line = line_number(&starts, end_offset).max(start_line);
        let signature = raw_lines
            .get(start_line.saturating_sub(1))
            .map(|line| clamp_signature(line.trim()))
            .unwrap_or_default();
        entries.push(SymbolEntry {
            name: decl.name,
            kind: decl.kind,
            signature,
            start_line,
            end_line,
            exported: decl.exported,
        });
    }
    entries.sort_by_key(|entry| entry.start_line);
    entries
}

/// Render a hierarchical (indentation-nested) symbol table with `line:hash`
/// anchors compatible with `read_file` / `hashline_edit`.
pub fn render_outline(lang: Language, text: &str) -> String {
    let symbols = analyze(lang, text);
    if symbols.is_empty() {
        return String::new();
    }
    let lines: Vec<&str> = text.lines().collect();
    let mut stack: Vec<(usize, usize)> = Vec::new();
    let mut out = String::new();
    for symbol in &symbols {
        while stack
            .last()
            .is_some_and(|&(_, parent_end)| parent_end < symbol.end_line)
        {
            stack.pop();
        }
        let depth = stack.len();
        stack.push((symbol.start_line, symbol.end_line));
        let line = lines
            .get(symbol.start_line.saturating_sub(1))
            .copied()
            .unwrap_or("");
        out.push_str(&format!(
            "{}{}:{} {} {} [{}..={}] {}\n",
            "  ".repeat(depth),
            symbol.start_line,
            line_hash(line),
            symbol.kind,
            symbol.name,
            symbol.start_line,
            symbol.end_line,
            symbol.signature
        ));
    }
    out.trim_end_matches('\n').to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_outline_extracts_nested_decls_and_ignores_comments_and_strings() {
        let src = "pub struct Session {\n    pub id: u64,\n}\n\n// struct Fake\n/// trait AlsoFake\npub trait HarnessKernel {\n    fn open(&self);\n}\n\nfn helper() {\n    let s = \"struct Inside\";\n}\n";
        let symbols = analyze(Language::Rust, src);
        let names: Vec<_> = symbols.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["Session", "HarnessKernel", "open", "helper"]);
        let session = &symbols[0];
        assert_eq!((session.kind, session.exported), ("struct", true));
        assert_eq!((session.start_line, session.end_line), (1, 3));
        let kernel = &symbols[1];
        assert_eq!((kernel.kind, kernel.exported), ("trait", true));
        assert_eq!((kernel.start_line, kernel.end_line), (7, 9));
        let open = &symbols[2];
        assert_eq!((open.kind, open.exported), ("fn", false));
        assert_eq!((open.start_line, open.end_line), (8, 8));
        let helper = &symbols[3];
        assert_eq!((helper.start_line, helper.end_line), (11, 13));
        assert!(symbols.iter().all(|s| !s.name.contains("Fake")));
        let outline = render_outline(Language::Rust, src);
        assert!(outline.contains("1:"));
        assert!(outline.contains("struct Session [1..=3] pub struct Session {"));
        assert!(outline.contains("fn open [8..=8]"));
    }

    #[test]
    fn rust_extents_survive_where_clauses_impl_blocks_and_raw_strings() {
        let src = "pub fn big<T>(x: T) -> T\nwhere\n    T: Clone,\n{\n    x\n}\n\nimpl<'a> Session<'a> {\n    pub fn reload(&mut self) {}\n}\n\npub const R: &str = r#\"fn fake() {}\"#;\nstatic LIMIT: u64 = 7;\n";
        let symbols = analyze(Language::Rust, src);
        let big = &symbols[0];
        assert_eq!(big.name, "big");
        assert_eq!((big.start_line, big.end_line), (1, 6));
        let impl_block = symbols.iter().find(|s| s.name == "Session").unwrap();
        assert_eq!(impl_block.kind, "impl");
        assert_eq!((impl_block.start_line, impl_block.end_line), (8, 10));
        let reload = symbols.iter().find(|s| s.name == "reload").unwrap();
        assert_eq!((reload.start_line, reload.end_line), (9, 9));
        assert!(reload.exported);
        let constant = symbols.iter().find(|s| s.name == "R").unwrap();
        assert_eq!((constant.kind, constant.exported), ("const", true));
        let limit = symbols.iter().find(|s| s.name == "LIMIT").unwrap();
        assert_eq!(limit.kind, "static");
        assert!(!symbols.iter().any(|s| s.name == "fake"));
    }

    #[test]
    fn typescript_outline_exports_and_masks_strings_and_templates() {
        let src = "export interface User {\n  id: string;\n}\nconst text = \"function fake() {}\";\nexport function build(u: User): User {\n  return u;\n}\nclass Impl {\n  method() { return `interface Ghost {}`; }\n}\nexport const handler = () => {\n  return 1;\n};\n";
        let symbols = analyze(Language::TypeScript, src);
        let names: Vec<_> = symbols.iter().map(|s| s.name.as_str()).collect();
        assert!(names.contains(&"User"));
        assert!(names.contains(&"build"));
        assert!(names.contains(&"Impl"));
        assert!(names.contains(&"handler"));
        assert!(names.contains(&"text"));
        assert!(names.contains(&"method"));
        assert!(!names.contains(&"fake"));
        assert!(!names.contains(&"Ghost"));
        let user = symbols.iter().find(|s| s.name == "User").unwrap();
        assert_eq!((user.kind, user.exported), ("interface", true));
        assert_eq!((user.start_line, user.end_line), (1, 3));
        let handler = symbols.iter().find(|s| s.name == "handler").unwrap();
        assert!(handler.exported);
        assert_eq!((handler.start_line, handler.end_line), (11, 13));
        let build = symbols.iter().find(|s| s.name == "build").unwrap();
        assert!(build.exported);
        assert_eq!((build.start_line, build.end_line), (5, 7));
    }

    #[test]
    fn python_outline_uses_indentation_and_masks_strings_and_comments() {
        let src = "class Widget:\n    def render(self):\n        return \"<div>def fake(): pass</div>\"\n\nasync def fetch(url):\n    return url\n\ndef _private():\n    pass\n";
        let symbols = analyze(Language::Python, src);
        let widget = &symbols[0];
        assert_eq!((widget.kind, widget.name.as_str()), ("class", "Widget"));
        assert_eq!((widget.start_line, widget.end_line), (1, 3));
        let render = &symbols[1];
        assert_eq!((render.name.as_str(), render.exported), ("render", true));
        assert_eq!((render.start_line, render.end_line), (2, 3));
        let fetch = &symbols[2];
        assert_eq!((fetch.name.as_str(), fetch.exported), ("fetch", true));
        assert_eq!((fetch.start_line, fetch.end_line), (5, 6));
        let private = &symbols[3];
        assert_eq!(
            (private.name.as_str(), private.exported),
            ("_private", false)
        );
        assert_eq!((private.start_line, private.end_line), (8, 9));
        assert!(!symbols.iter().any(|s| s.name == "fake"));
    }

    #[test]
    fn go_outline_separates_funcs_structs_and_methods() {
        let src = "package main\n\nfunc RunServer() {\n    listen()\n}\n\ntype Server struct {\n    Port int\n}\n\ntype Handler func(int) error\n\nfunc (s *Server) Start() error {\n    return nil\n}\n\nvar Port = 1\n";
        let symbols = analyze(Language::Go, src);
        let run = symbols.iter().find(|s| s.name == "RunServer").unwrap();
        assert_eq!((run.kind, run.exported), ("func", true));
        assert_eq!((run.start_line, run.end_line), (3, 5));
        let server = symbols.iter().find(|s| s.name == "Server").unwrap();
        assert_eq!((server.kind, server.exported), ("struct", true));
        assert_eq!((server.start_line, server.end_line), (7, 9));
        let handler = symbols.iter().find(|s| s.name == "Handler").unwrap();
        assert_eq!((handler.kind, handler.exported), ("type", true));
        let start = symbols.iter().find(|s| s.name == "Start").unwrap();
        assert_eq!((start.start_line, start.end_line), (13, 15));
        let port = symbols.iter().find(|s| s.name == "Port").unwrap();
        assert_eq!((port.kind, port.exported), ("var", true));
    }

    #[test]
    fn masking_ignores_block_comments_line_comments_and_char_literals() {
        let src = "/* fn nested() {} /* fn inner() {} */ */\n// fn lined() {}\nlet c = '\"';\nlet d = '\\'';\npub fn real() {}\n";
        let symbols = analyze(Language::Rust, src);
        assert_eq!(symbols.len(), 1);
        assert_eq!(symbols[0].name, "real");
        assert_eq!((symbols[0].start_line, symbols[0].end_line), (5, 5));
        let py = "# def fake() -> None:\ndef real():\n    pass\n";
        let symbols = analyze(Language::Python, py);
        assert_eq!(symbols.len(), 1);
        assert_eq!(symbols[0].name, "real");
    }

    #[test]
    fn outline_hierarchy_nests_methods_under_their_types() {
        let src = "pub struct S {\n    a: u8,\n}\n\nimpl S {\n    fn one(&self) {}\n    fn two(&self) {}\n}\n";
        let outline = render_outline(Language::Rust, src);
        let rows: Vec<&str> = outline.lines().collect();
        assert!(rows[0].contains("struct S [1..=3]"));
        assert!(!rows[1].starts_with(' '), "impl blocks are top-level: {outline}");
        assert!(rows[1].contains("impl S [5..=8]"));
        assert!(rows[2].starts_with("  "));
        assert!(rows[2].contains("fn one [6..=6]"));
        assert!(rows[3].starts_with("  "));
        assert!(rows[3].contains("fn two [7..=7]"));
        for row in &rows {
            let anchor = row.trim_start().split_once(' ').unwrap().0;
            let (line, hash) = anchor.split_once(':').unwrap();
            assert!(line.parse::<usize>().is_ok());
            assert_eq!(hash.len(), 2);
        }
    }

    #[test]
    fn unknown_language_and_empty_sources_yield_no_symbols() {
        assert!(analyze(Language::Rust, "").is_empty());
        assert!(analyze(Language::Rust, "plain text\n").is_empty());
        assert!(render_outline(Language::Go, "").is_empty());
        assert_eq!(language_of("x.txt"), None);
        assert_eq!(language_of("x.PY"), None);
        assert_eq!(language_of("a.rs"), Some(Language::Rust));
        assert_eq!(language_of("a.tsx"), Some(Language::TypeScript));
        assert_eq!(language_of("a.go"), Some(Language::Go));
        assert_eq!(language_of("a.py"), Some(Language::Python));
    }
}
