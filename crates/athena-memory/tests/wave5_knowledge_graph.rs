//! Wave-5 coverage: knowledge-graph edges, graph-boosted recall, workspace
//! hygiene, and the multi-signal curator. Every database and workspace here is
//! temporary; nothing touches the harness checkout itself.

mod common;

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, ContentBlock, ConversationTurn,
    EditStrategy, MemoryCategory, MemoryEngine, MemoryEntry, MemoryQuery, SandboxMode, Tool,
    ToolExecutionContext, TurnRole,
};
use athena_memory::{AthenaMemoryStore, hygiene};
use chrono::{Duration, Utc};
use serde_json::json;
use tempfile::TempDir;

fn fact(id: &str, cwd: Option<&Path>, category: MemoryCategory, key: &str, content: &str) -> MemoryEntry {
    MemoryEntry {
        id: id.to_owned(),
        workspace: cwd.map(Path::to_path_buf),
        category,
        key: key.to_owned(),
        content: content.to_owned(),
        confidence: 0.9,
        provenance_session_id: Some("wave5".to_owned()),
        updated_at: Utc::now(),
        superseded_by: None,
    }
}

fn query(cwd: Option<&Path>, text: &str) -> MemoryQuery {
    MemoryQuery {
        workspace: cwd.map(Path::to_path_buf),
        query: text.to_owned(),
        category: None,
        limit: 1000,
    }
}

fn turn(role: TurnRole, blocks: Vec<ContentBlock>) -> ConversationTurn {
    ConversationTurn {
        id: format!("wave5-{}", uuid::Uuid::new_v4()),
        parent_id: None,
        role,
        blocks,
        created_at: Utc::now(),
        pinned: false,
        folded_into_turn_id: None,
    }
}

fn text_block(text: &str) -> ContentBlock {
    ContentBlock::Text {
        text: text.to_owned(),
        cache_control: None,
    }
}

fn tool_result(call: &str, tool: &str, content: &str, is_error: bool) -> ContentBlock {
    ContentBlock::ToolResult {
        tool_call_id: call.to_owned(),
        tool_name: tool.to_owned(),
        content: content.to_owned(),
        is_error,
        cache_control: None,
    }
}

fn tool_use(id: &str, name: &str, args: serde_json::Value) -> ContentBlock {
    ContentBlock::ToolUse {
        id: id.to_owned(),
        name: name.to_owned(),
        args,
    }
}

struct NoApproval;

#[async_trait]
impl ApprovalGate for NoApproval {
    async fn request_approval(
        &self,
        _request: ApprovalRequest,
    ) -> Result<ApprovalDecision, AthenaError> {
        Err(AthenaError::Config("wave5 tools never approve".to_owned()))
    }
}

fn context(cwd: &Path) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: "wave5-session".to_owned(),
        cwd: cwd.to_path_buf(),
        worktree_path: None,
        sandbox_mode: SandboxMode::Restricted,
        edit_strategy: EditStrategy::ApplyPatch,
        approval_gate: Arc::new(NoApproval),
    }
}

fn tool(store: &AthenaMemoryStore, name: &str) -> Arc<dyn Tool> {
    store
        .memory_tools()
        .into_iter()
        .find(|candidate| candidate.schema().name == name)
        .unwrap()
}

// ---------------------------------------------------------------------------
// M1 regression pins
// ---------------------------------------------------------------------------

#[tokio::test]
async fn future_timestamped_entries_clamp_decay_confidence() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("skew.sqlite")).unwrap();
    let now = Utc::now();
    // Half-life scale for BugPostmortem is 90 days: without the clamp, the
    // 100-day-future entry would multiply its confidence by exp(100/90) and
    // outrank the higher-confidence entry. With the clamp both ages are 0 and
    // plain confidence decides.
    let mut skewed = fact(
        "skewed",
        Some(dir.path()),
        MemoryCategory::BugPostmortem,
        "deadlock",
        "shared identical skew content",
    );
    skewed.confidence = 0.9;
    skewed.updated_at = now + Duration::days(100);
    let mut mildly_future = skewed.clone();
    mildly_future.id = "mild".to_owned();
    mildly_future.key = "mild".to_owned();
    mildly_future.confidence = 1.0;
    mildly_future.updated_at = now + Duration::days(10);
    for entry in [skewed, mildly_future] {
        store.remember(entry).await.unwrap();
    }
    let entries = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(
        entries.iter().map(|entry| entry.id.as_str()).collect::<Vec<_>>(),
        ["mild", "skewed"],
        "clamped decay must rank by confidence, not by clock skew"
    );
}

#[tokio::test]
async fn entry_payload_bounds_are_enforced_at_the_store_boundary() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("bounds.sqlite")).unwrap();
    let oversized_key = fact(
        "big-key",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        &"k".repeat(513),
        "fine",
    );
    let key_error = store.remember(oversized_key).await.unwrap_err().to_string();
    assert!(key_error.contains("key") && key_error.contains("512"), "{key_error}");
    let oversized_content = fact(
        "big-content",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "fine",
        &"x".repeat(64 * 1024 + 1),
    );
    let content_error = store
        .remember(oversized_content)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        content_error.contains("content") && content_error.contains("65536"),
        "{content_error}"
    );
    assert!(!content_error.contains("xxxx"), "payloads must not be echoed");
    let nulled = fact(
        "nulled",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "fine\0key",
        "value",
    );
    assert!(store.remember(nulled).await.is_err());
    // Boundary payloads are accepted and stored faithfully.
    let boundary = fact(
        "boundary",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        &"k".repeat(512),
        &"c".repeat(64 * 1024),
    );
    store.remember(boundary).await.unwrap();
    assert_eq!(store.active_entries(dir.path()).await.unwrap().len(), 1);
}

#[tokio::test]
async fn identical_reimports_never_self_supersede_or_resurrect() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("selfsup.sqlite")).unwrap();
    let entry = fact(
        "stable",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "engine",
        "single writer owns SQLite",
    );
    store.remember(entry.clone()).await.unwrap();
    // A `remember` with the same immutable id is rejected, never self-linked.
    assert!(store.remember(entry.clone()).await.is_err());
    // Idempotent Markdown imports of the identical record are accepted twice.
    store.import_entries(vec![entry.clone()]).await.unwrap();
    store.import_entries(vec![entry.clone()]).await.unwrap();
    let history = store.history("stable").await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id, "stable");
    assert_eq!(history[0].superseded_by, None);
    // A superseded revision re-imported verbatim must not resurrect itself or
    // point at its own id.
    let successor = fact(
        "successor",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "engine",
        "two writers are forbidden",
    );
    store.remember(successor).await.unwrap();
    store.import_entries(vec![entry]).await.unwrap();
    let history = store.history("stable").await.unwrap();
    assert_eq!(
        history.iter().map(|entry| entry.id.as_str()).collect::<Vec<_>>(),
        ["stable", "successor"]
    );
    assert!(history.iter().all(|entry| entry.superseded_by != Some(entry.id.clone())));
    let active = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].id, "successor");
}

// ---------------------------------------------------------------------------
// Markdown hygiene: CRLF, BOM, URI colons
// ---------------------------------------------------------------------------

#[tokio::test]
async fn crlf_markdown_files_roundtrip_without_drift() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("crlf.sqlite")).unwrap();
    let cwd = athena_memory::normalize_workspace(dir.path()).unwrap();
    let mut fenced = fact(
        "windows-record",
        Some(&cwd),
        MemoryCategory::ArchitectureFact,
        "storage",
        "line one\r\nline two with \"quotes\" and code:\r\n```rust\r\nlet x = 1;\r\n```",
    );
    fenced.confidence = 0.8;
    let record_json = serde_json::to_string_pretty(&fenced).unwrap();
    let user_record = fact(
        "global-user",
        None,
        MemoryCategory::UserPreference,
        "editor",
        "Neovim with\r\ncrlf config",
    );
    let user_json = serde_json::to_string_pretty(&user_record).unwrap();
    let memory_md = format!(
        "# Workspace memory\r\n\r\n<!-- athena-memory-v1 -->\r\n\r\n## Architecture facts\r\n\r\n\x60\x60\x60athena-memory\r\n{record_json}\r\n\x60\x60\x60\r\n\r\n- plain bullet: CRLF plain fact\r\n"
    );
    let user_md = format!(
        "# User memory\r\n\r\n<!-- athena-memory-v1 -->\r\n\r\n## User preferences\r\n\r\n\x60\x60\x60athena-memory\r\n{user_json}\r\n\x60\x60\x60\r\n"
    );
    std::fs::write(dir.path().join("MEMORY.md"), memory_md).unwrap();
    std::fs::write(dir.path().join("USER.md"), user_md).unwrap();
    store.import_markdown_files(dir.path()).await.unwrap();
    let first = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(first.len(), 3);
    assert!(first.iter().any(|entry| entry.id == "windows-record"
        && entry.content.contains("line two")
        && entry.content.contains("let x = 1;")));
    assert!(first.iter().any(|entry| entry.id == "global-user"));
    assert!(first
        .iter()
        .any(|entry| entry.key == "plain bullet" && entry.content == "CRLF plain fact"));
    // Export rewrites the files with the same records; re-import must be a
    // fixed point even though the staged bytes are LF-normalized.
    store.export_markdown_files(dir.path()).await.unwrap();
    let memory_bytes = std::fs::read(dir.path().join("MEMORY.md")).unwrap();
    assert!(
        !memory_bytes.contains(&b'\r'),
        "exports normalize fenced records and bullets to LF"
    );
    store.import_markdown_files(dir.path()).await.unwrap();
    let second = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    let normalize = |mut entries: Vec<MemoryEntry>| {
        entries.sort_by(|a, b| a.id.cmp(&b.id));
        entries
    };
    assert_eq!(normalize(first), normalize(second));
    // The plain bullet keeps one stable identity across CRLF re-imports.
    assert_eq!(store.history("windows-record").await.unwrap().len(), 1);
}

#[tokio::test]
async fn bom_prefixed_markdown_files_still_parse_headings() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("bom.sqlite")).unwrap();
    let memory = "\u{feff}# Architecture\r\n- db: SQLite WAL owns local state.\r\n";
    std::fs::write(dir.path().join("MEMORY.md"), memory).unwrap();
    store.import_markdown_files(dir.path()).await.unwrap();
    let entries = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].category, MemoryCategory::ArchitectureFact);
    assert_eq!(entries[0].key, "db");
    assert_eq!(entries[0].content, "SQLite WAL owns local state.");
}

#[tokio::test]
async fn uri_colons_never_split_plain_markdown_facts() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("uri.sqlite")).unwrap();
    let memory = "# Architecture\n\nDocs live at https://example.com/guide for details.\n";
    std::fs::write(dir.path().join("MEMORY.md"), memory).unwrap();
    store.import_markdown_files(dir.path()).await.unwrap();
    let entries = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].key.starts_with("markdown/"), "{}", entries[0].key);
    assert!(entries[0].content.contains("https://example.com/guide"));
    assert!(!entries.iter().any(|entry| entry.key == "Docs live at https"));
    assert!(!entries.iter().any(|entry| entry.content == "//example.com/guide for details."));
}

// ---------------------------------------------------------------------------
// Knowledge graph: link, related, migration, boost, auto-link
// ---------------------------------------------------------------------------

#[tokio::test]
async fn memory_link_then_one_hop_memory_related() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("link.sqlite")).unwrap();
    for entry in [
        fact("module", Some(dir.path()), MemoryCategory::ArchitectureFact, "module", "parser module design"),
        fact(
            "postmortem",
            Some(dir.path()),
            MemoryCategory::BugPostmortem,
            "crash",
            "fixed the startup crash",
        ),
    ] {
        store.remember(entry).await.unwrap();
    }
    store
        .link_entries("module", "postmortem", "fixes", 1.0)
        .await
        .unwrap();
    let related = store.related("module", 1, 10).await.unwrap();
    assert_eq!(related.len(), 1);
    assert_eq!(related[0].entry.id, "postmortem");
    assert_eq!(related[0].hops, 1);
    assert_eq!(related[0].relations, ["fixes"]);
    assert!((related[0].weight - 1.0).abs() < 1e-12);
    // The traversal is symmetric and the origin never lists itself.
    let reverse = store.related("postmortem", 1, 10).await.unwrap();
    assert_eq!(reverse[0].entry.id, "module");
    assert!(store.related("module", 1, 0).await.unwrap().is_empty());
    // Re-linking with a new weight refreshes the edge instead of duplicating.
    store
        .link_entries("module", "postmortem", "fixes", 0.7)
        .await
        .unwrap();
    let related = store.related("module", 1, 10).await.unwrap();
    assert_eq!(related.len(), 1);
    assert!((related[0].weight - 0.7).abs() < 1e-12);
}

#[tokio::test]
async fn memory_related_walks_two_hops_but_respects_max_hops() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("twohop.sqlite")).unwrap();
    for entry in [
        fact("a", Some(dir.path()), MemoryCategory::ArchitectureFact, "a", "alpha design"),
        fact("b", Some(dir.path()), MemoryCategory::BugPostmortem, "b", "beta fix"),
        fact("c", Some(dir.path()), MemoryCategory::CommandRecipe, "c", "gamma recipe"),
    ] {
        store.remember(entry).await.unwrap();
    }
    store.link_entries("a", "b", "fixes", 1.0).await.unwrap();
    store.link_entries("b", "c", "evidenced_by", 0.8).await.unwrap();
    let one_hop = store.related("a", 1, 10).await.unwrap();
    assert_eq!(one_hop.iter().map(|r| r.entry.id.as_str()).collect::<Vec<_>>(), ["b"]);
    let two_hops = store.related("a", 2, 10).await.unwrap();
    assert_eq!(
        two_hops.iter().map(|r| r.entry.id.as_str()).collect::<Vec<_>>(),
        ["b", "c"]
    );
    assert_eq!(two_hops[0].hops, 1);
    assert_eq!(two_hops[1].hops, 2);
    assert_eq!(two_hops[1].relations, ["fixes", "evidenced_by"]);
    assert!((two_hops[1].weight - 0.8).abs() < 1e-12);
    // The limit caps the result after deterministic ordering.
    let limited = store.related("a", 2, 1).await.unwrap();
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].entry.id, "b");
}

#[tokio::test]
async fn memory_link_rejects_unknown_relations_missing_endpoints_self_loops_and_bad_weights() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("invalid.sqlite")).unwrap();
    store
        .remember(fact("a", Some(dir.path()), MemoryCategory::ArchitectureFact, "a", "alpha"))
        .await
        .unwrap();
    assert!(store.link_entries("a", "b", "fixes", 1.0).await.is_err());
    store
        .remember(fact("b", Some(dir.path()), MemoryCategory::ArchitectureFact, "b", "beta"))
        .await
        .unwrap();
    assert!(store
        .link_entries("a", "b", "depends", 1.0)
        .await
        .is_err());
    assert!(store.link_entries("a", "a", "fixes", 1.0).await.is_err());
    assert!(store.link_entries("a", "b", "fixes", 1.5).await.is_err());
    assert!(store.link_entries("a", "b", "fixes", f64::NAN).await.is_err());
    assert!(store.related("a", 1, 10).await.unwrap().is_empty());
    assert!(store.related("a", 3, 10).await.is_err());
    assert!(store.related("missing", 1, 10).await.unwrap().is_empty());
    // Every supported relation is accepted.
    for relation in ["depends_on", "fixes", "relates_to", "contradicts", "evidenced_by"] {
        store.link_entries("a", "b", relation, 1.0).await.unwrap();
    }
}

#[tokio::test]
async fn supersession_migrates_graph_edges_onto_the_successor() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("migrate.sqlite");
    let store = AthenaMemoryStore::open(&db).unwrap();
    for entry in [
        fact("old", Some(dir.path()), MemoryCategory::ArchitectureFact, "engine", "old engine"),
        fact(
            "victim",
            Some(dir.path()),
            MemoryCategory::BugPostmortem,
            "crash",
            "the crash postmortem",
        ),
    ] {
        store.remember(entry).await.unwrap();
    }
    store.link_entries("old", "victim", "fixes", 1.0).await.unwrap();
    // Superseding `old` must migrate its edges inside the same transaction.
    let successor = fact(
        "new",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "engine",
        "new engine",
    );
    store.remember(successor).await.unwrap();
    let related = store.related("victim", 1, 10).await.unwrap();
    assert_eq!(related.len(), 1);
    assert_eq!(related[0].entry.id, "new");
    assert_eq!(related[0].relations, ["fixes"]);
    let connection = rusqlite::Connection::open(&db).unwrap();
    let stale: i64 = connection
        .query_row("SELECT count(*) FROM memory_edges WHERE source_id='old' OR target_id='old'", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stale, 0, "no edge may still reference the superseded id");
    let edges: i64 = connection.query_row("SELECT count(*) FROM memory_edges", [], |row| row.get(0)).unwrap();
    assert_eq!(edges, 1);
    // Soft-retiring the neighbor removes it from traversals without breaking
    // the surviving edge.
    assert!(store.forget("victim").await.unwrap());
    assert!(store.related("new", 1, 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn edge_migration_writes_exactly_one_canonical_edge() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("canonical.sqlite");
    let store = AthenaMemoryStore::open(&db).unwrap();
    for entry in [
        fact("old", Some(dir.path()), MemoryCategory::ArchitectureFact, "engine", "old engine"),
        fact("x", Some(dir.path()), MemoryCategory::BugPostmortem, "crash", "postmortem target"),
    ] {
        store.remember(entry).await.unwrap();
    }
    store.link_entries("old", "x", "fixes", 1.0).await.unwrap();
    // A chain of supersessions retargets the edge at every hop, keeps exactly
    // one canonical edge per relation, and never duplicates the PK.
    let successor = fact(
        "new",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "engine",
        "new engine",
    );
    store.remember(successor).await.unwrap();
    let newest = fact(
        "newest",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "engine",
        "newest engine",
    );
    store.remember(newest).await.unwrap();
    let connection = rusqlite::Connection::open(&db).unwrap();
    let count: i64 = connection
        .query_row(
            "SELECT count(*) FROM memory_edges
             WHERE source_id='newest' AND target_id='x' AND relation='fixes'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    let total: i64 = connection
        .query_row("SELECT count(*) FROM memory_edges", [], |row| row.get(0))
        .unwrap();
    assert_eq!(total, 1);
    let stale: i64 = connection
        .query_row(
            "SELECT count(*) FROM memory_edges WHERE source_id IN ('old','new') OR target_id IN ('old','new')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stale, 0);
}

#[tokio::test]
async fn graph_boost_surfaces_a_linked_bug_postmortem() {
    let dir = TempDir::new().unwrap();
    let make = |db: &str, linked: bool| {
        let dir = dir.path().to_path_buf();
        let db = dir.join(db);
        async move {
            let store = AthenaMemoryStore::open(db).unwrap();
            for entry in [
                fact(
                    "module",
                    Some(&dir),
                    MemoryCategory::ArchitectureFact,
                    "parser",
                    "the parser module owns syntax trees",
                ),
                fact(
                    "postmortem",
                    Some(&dir),
                    MemoryCategory::BugPostmortem,
                    "shutdown",
                    "startup raced shutdown and panicked; keep release ordering",
                ),
            ] {
                store.remember(entry).await.unwrap();
            }
            if linked {
                store.link_entries("module", "postmortem", "fixes", 1.0).await.unwrap();
            }
            store
        }
    };
    let plain = make("plain.sqlite", false).await;
    let boosted = make("boosted.sqlite", true).await;
    let query = query(Some(dir.path()), "parser module");
    // Control: without the edge the postmortem is below the relevance cutoff.
    assert!(!plain
        .recall(&query)
        .await
        .unwrap()
        .iter()
        .any(|entry| entry.id == "postmortem"));
    let entries = boosted.recall(&query).await.unwrap();
    let ids: Vec<&str> = entries.iter().map(|entry| entry.id.as_str()).collect();
    assert!(ids.contains(&"postmortem"), "graph boost must surface the fix: {ids:?}");
    assert_eq!(ids[0], "module", "the seed itself still leads");
}

#[tokio::test]
async fn shared_file_paths_auto_link_with_relates_to() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("autolink.sqlite")).unwrap();
    store
        .remember(fact(
            "first",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "layout",
            "the router lives in crates/foo/src/bar.rs",
        ))
        .await
        .unwrap();
    store
        .remember(fact(
            "second",
            Some(dir.path()),
            MemoryCategory::BugPostmortem,
            "routing",
            "routing bug fixed inside `crates/foo/src/bar.rs`",
        ))
        .await
        .unwrap();
    store
        .remember(fact(
            "unrelated",
            Some(dir.path()),
            MemoryCategory::CommandRecipe,
            "tests",
            "cargo test must stay offline",
        ))
        .await
        .unwrap();
    let related = store.related("second", 1, 10).await.unwrap();
    assert_eq!(related.len(), 1);
    assert_eq!(related[0].entry.id, "first");
    assert_eq!(related[0].relations, ["relates_to"]);
    assert!((related[0].weight - 0.6).abs() < 1e-12);
    assert!(store.related("unrelated", 1, 10).await.unwrap().is_empty());
    // URLs and bare names are never treated as file references.
    store
        .remember(fact(
            "url-only",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "docs",
            "read https://example.com/a.rs and README.md before editing",
        ))
        .await
        .unwrap();
    assert!(store.related("url-only", 1, 10).await.unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// Hygiene: staleness audit, digest deprioritization, compaction
// ---------------------------------------------------------------------------

#[tokio::test]
async fn staleness_audit_reports_missing_files_without_touching_data() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("docs")).unwrap();
    std::fs::write(dir.path().join("docs/real.md"), "# real\n").unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("stale.sqlite")).unwrap();
    for entry in [
        fact(
            "verified",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "docs",
            "the guide lives in docs/real.md",
        ),
        fact(
            "gone",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "old",
            "the old design was described in src/old_file.rs",
        ),
        fact(
            "no-refs",
            Some(dir.path()),
            MemoryCategory::UserPreference,
            "style",
            "prefer concise prose",
        ),
    ] {
        store.remember(entry).await.unwrap();
    }
    let report = store.audit_workspace_staleness(dir.path()).await.unwrap();
    assert_eq!(report.scanned, 3);
    assert_eq!(
        report.stale_file_refs,
        vec![hygiene::StaleFileRef {
            entry_id: "gone".to_owned(),
            path: "src/old_file.rs".to_owned()
        }]
    );
    // Auditing is read-only: all three entries stay active and recallable.
    assert_eq!(store.recall(&query(Some(dir.path()), "")).await.unwrap().len(), 3);
    let again = store.audit_workspace_staleness(dir.path()).await.unwrap();
    assert_eq!(report, again);
}

#[tokio::test]
async fn digest_deprioritizes_and_annotates_stale_entries() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("docs"), "# placeholder").unwrap();
    std::fs::create_dir_all(dir.path().join("keep")).unwrap();
    std::fs::write(dir.path().join("keep/real.rs"), "fn main() {}\n").unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("digest.sqlite")).unwrap();
    for entry in [
        fact(
            "stale",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "old-design",
            "the old parser lived in src/vanished.rs",
        ),
        fact(
            "verified",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "current-design",
            "the current parser lives in keep/real.rs",
        ),
    ] {
        store.remember(entry).await.unwrap();
    }
    let digest = store.render_prompt_digest(dir.path(), usize::MAX).await.unwrap();
    let verified = digest.find("keep/real.rs").unwrap();
    let stale = digest.find("src/vanished.rs").unwrap();
    assert!(
        verified < stale,
        "verified entries must lead their category ahead of stale ones"
    );
    assert!(digest.contains("[stale ref: src/vanished.rs]"));
    // Near the byte cap the verified entry wins the budget over the stale one:
    // the budget ends exactly where the stale block would begin.
    let tight = digest.find("- old-design [origin: not recorded (legacy)]:").unwrap() + "</athena_memory>".len();
    let capped = store.render_prompt_digest(dir.path(), tight).await.unwrap();
    assert!(capped.contains("keep/real.rs"));
    assert!(!capped.contains("src/vanished.rs"));
}

#[tokio::test]
async fn near_duplicate_compaction_supersedes_the_weaker_copy() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("compact.sqlite");
    let store = AthenaMemoryStore::open(&db).unwrap();
    let mut canonical = fact(
        "canonical",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "vector-store",
        "the memory graph stores hashed feature vectors for ranking",
    );
    canonical.confidence = 1.0;
    let mut duplicate = fact(
        "duplicate",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "vector-store-copy",
        "the memory graph stores hashed feature vectors for ranking",
    );
    duplicate.confidence = 0.4;
    let unrelated = fact(
        "unrelated",
        Some(dir.path()),
        MemoryCategory::CommandRecipe,
        "tests",
        "cargo test must run offline",
    );
    for entry in [duplicate, canonical, unrelated] {
        store.remember(entry).await.unwrap();
    }
    let superseded = store
        .compact_near_duplicates(Some(dir.path()), hygiene::DEFAULT_SIMILARITY_THRESHOLD)
        .await
        .unwrap();
    assert_eq!(superseded, 1);
    let active = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(active.len(), 2);
    assert!(active.iter().all(|entry| entry.id != "duplicate"));
    // Full audit provenance: supersession chain plus a hygiene log row.
    let history = store.history("duplicate").await.unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].id, "duplicate");
    assert_eq!(history[0].superseded_by.as_deref(), Some("canonical"));
    let connection = rusqlite::Connection::open(&db).unwrap();
    let (subject, canon): (String, String) = connection
        .query_row(
            "SELECT subject_id, canonical_id FROM memory_hygiene_log",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(subject, "duplicate");
    assert_eq!(canon, "canonical");
    let similarity: f64 = connection
        .query_row("SELECT similarity FROM memory_hygiene_log", [], |row| row.get(0))
        .unwrap();
    assert!(similarity >= 0.94, "identical bodies must reach the threshold: {similarity}");
    // Idempotent: a second compaction finds nothing new.
    assert_eq!(
        store
            .compact_near_duplicates(Some(dir.path()), hygiene::DEFAULT_SIMILARITY_THRESHOLD)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn compaction_validates_thresholds_and_respects_scope() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("scope.sqlite")).unwrap();
    let mut strong = fact("g-strong", None, MemoryCategory::UserPreference, "style", "prefer terse prose with concrete examples");
    strong.confidence = 1.0;
    let mut weak = fact("g-weak", None, MemoryCategory::UserPreference, "style-weak", "prefer terse prose with concrete examples");
    weak.confidence = 0.3;
    let workspace_only = fact(
        "w-alone",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "layout",
        "the actor owns SQLite in this workspace",
    );
    for entry in [weak, strong, workspace_only] {
        store.remember(entry).await.unwrap();
    }
    for bad in [0.3_f32, 1.2, f32::NAN] {
        assert!(store.compact_near_duplicates(Some(dir.path()), bad).await.is_err());
    }
    // Global scope only: the workspace entry is untouched.
    assert_eq!(store.compact_near_duplicates(None, 0.94).await.unwrap(), 1);
    assert_eq!(store.compact_near_duplicates(Some(dir.path()), 0.94).await.unwrap(), 0);
    let active = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(active.len(), 2);
    assert!(active.iter().all(|entry| entry.id != "g-weak"));
}

// ---------------------------------------------------------------------------
// Curator: architecture rules and diagnostic postmortems
// ---------------------------------------------------------------------------

#[tokio::test]
async fn curation_extracts_architecture_rules() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("arch.sqlite")).unwrap();
    let turns = vec![turn(
        TurnRole::User,
        vec![text_block(
            "In this repo, tests must run offline. Architecture rule: a single writer owns the store.\nNever modify crates/athena-contract without review. Protected path: crates/athena-app/src/main.rs",
        )],
    )];
    let ids = store
        .curate_from_turns(Some(dir.path()), "session-arch", &turns)
        .await
        .unwrap();
    assert_eq!(ids.len(), 4);
    let active = store.active_entries(dir.path()).await.unwrap();
    assert!(active.iter().all(|entry| entry.category == MemoryCategory::ArchitectureFact));
    for key in [
        "architecture/tests must run offline",
        "architecture/a single writer owns the store",
        "architecture/never modify crates/athena-contract without review",
        "protected/crates/athena-app/src/main.rs",
    ] {
        assert!(active.iter().any(|entry| entry.key == key), "missing {key}");
    }
    assert_eq!(
        ids,
        store
            .curate_from_turns(Some(dir.path()), "session-arch", &turns)
            .await
            .unwrap(),
        "architecture curation must be idempotent"
    );
}

#[tokio::test]
async fn curation_builds_postmortems_with_fixes_and_relates_edges() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("postmortem.sqlite")).unwrap();
    let turns = vec![
        turn(
            TurnRole::User,
            vec![text_block(
                "Architecture rule: the parser owns crates/foo/src/main.rs",
            )],
        ),
        // Diagnostic chain: error, then an edit, then the verified command
        // whose clean completion closes the recovery.
        turn(
            TurnRole::Assistant,
            vec![tool_use(
                "call-1",
                "shell",
                json!({"command": "cargo check crates/foo/src/main.rs"}),
            )],
        ),
        turn(
            TurnRole::Tool,
            vec![tool_result(
                "call-1",
                "shell",
                "Diagnostic error: mismatched types in crates/foo/src/main.rs at line 40",
                true,
            )],
        ),
        turn(
            TurnRole::Assistant,
            vec![tool_use(
                "call-2",
                "apply_patch",
                json!({"path": "crates/foo/src/main.rs"}),
            )],
        ),
        turn(
            TurnRole::Tool,
            vec![tool_result(
                "call-2",
                "apply_patch",
                "updated crates/foo/src/main.rs",
                false,
            )],
        ),
        turn(
            TurnRole::Assistant,
            vec![tool_use(
                "call-3",
                "shell",
                json!({"command": "cargo check crates/foo/src/main.rs"}),
            )],
        ),
        turn(
            TurnRole::Tool,
            vec![tool_result(
                "call-3",
                "shell",
                "0 errors, clean build",
                false,
            )],
        ),
        // A separate, non-diagnostic recovery chain in the same session: this
        // becomes the CommandRecipe the postmortem points its `fixes` edge at.
        turn(
            TurnRole::Assistant,
            vec![tool_use(
                "call-5",
                "shell",
                json!({"command": "cargo check crates/foo/src/main.rs"}),
            )],
        ),
        turn(
            TurnRole::Tool,
            vec![tool_result(
                "call-5",
                "shell",
                "could not find manifest",
                true,
            )],
        ),
        turn(
            TurnRole::Assistant,
            vec![tool_use(
                "call-6",
                "shell",
                json!({"command": "cargo check crates/foo/src/main.rs"}),
            )],
        ),
        turn(
            TurnRole::Tool,
            vec![tool_result(
                "call-6",
                "shell",
                "finished in 2.1s, 0 errors",
                false,
            )],
        ),
    ];
    let ids = store
        .curate_from_execution_evidence(
            Some(dir.path()),
            "session-fix",
            &turns,
            &common::completed_executions("session-fix", &turns),
        )
        .await
        .unwrap();
    // One architecture rule, one postmortem, one recovery recipe.
    assert_eq!(ids.len(), 3);
    let active = store.active_entries(dir.path()).await.unwrap();
    let postmortem = active
        .iter()
        .find(|entry| entry.category == MemoryCategory::BugPostmortem)
        .unwrap();
    assert_eq!(postmortem.key, "postmortem/crates/foo/src/main.rs");
    assert!(postmortem.content.contains("apply_patch"));
    assert!(postmortem
        .content
        .contains("cargo check crates/foo/src/main.rs"));
    let related = store.related(&postmortem.id, 1, 10).await.unwrap();
    let relations: Vec<&str> = related
        .iter()
        .flat_map(|r| r.relations.iter().map(String::as_str))
        .collect();
    assert!(
        relations.contains(&"fixes"),
        "postmortem must fix the recipe: {related:?}"
    );
    assert!(
        relations.contains(&"relates_to"),
        "postmortem must relate to the rule: {related:?}"
    );
    let connection = rusqlite::Connection::open(dir.path().join("postmortem.sqlite")).unwrap();
    // Give every existing link a known creation time so rewriting it on a
    // repeated observation is observable even on a coarse system clock.
    connection
        .execute(
            "UPDATE memory_edges SET created_at='2020-01-01T00:00:00Z'",
            [],
        )
        .unwrap();
    let edge_rows = || {
        connection
            .prepare(
                "SELECT source_id,target_id,relation,weight,created_at FROM memory_edges
                 ORDER BY source_id,target_id,relation",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, f64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let edges = edge_rows();
    // Idempotent re-curation keeps the same ids and a single edge set.
    let again = store
        .curate_from_execution_evidence(
            Some(dir.path()),
            "session-fix",
            &turns,
            &common::completed_executions("session-fix", &turns),
        )
        .await
        .unwrap();
    assert_eq!(ids, again);
    assert_eq!(active, store.active_entries(dir.path()).await.unwrap());
    assert_eq!(edges, edge_rows());
    let related_again = store.related(&postmortem.id, 1, 10).await.unwrap();
    assert_eq!(related.len(), related_again.len());
}

#[tokio::test]
async fn memory_tools_validate_link_and_related_arguments() {
    let dir = TempDir::new().unwrap();
    let other = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("tools.sqlite")).unwrap();
    let ctx = context(dir.path());
    store
        .remember(fact("a", Some(dir.path()), MemoryCategory::ArchitectureFact, "a", "alpha"))
        .await
        .unwrap();
    store
        .remember(fact("b", Some(dir.path()), MemoryCategory::BugPostmortem, "b", "beta"))
        .await
        .unwrap();
    let link = tool(&store, "memory_link");
    let result = link
        .execute(
            json!({"source_id": "a", "target_id": "b", "relation": "fixes", "weight": 1.0}),
            &ctx,
        )
        .await
        .unwrap();
    assert!(!result.is_error);
    let related = tool(&store, "memory_related");
    let result = related
        .execute(json!({"id": "a", "max_hops": 2, "limit": 5}), &ctx)
        .await
        .unwrap();
    assert!(result.output.contains("beta"));
    for invalid in [
        json!({"source_id": "a", "target_id": "b", "relation": "owns"}),
        json!({"source_id": "a", "target_id": "a", "relation": "fixes"}),
        json!({"source_id": " ", "target_id": "b", "relation": "fixes"}),
        json!({"source_id": "a", "target_id": "b", "relation": "fixes", "weight": 2.0}),
        json!({"target_id": "b", "relation": "fixes"}),
    ] {
        let result = link.execute(invalid, &ctx).await;
        assert!(result.is_err(), "invalid link must fail: {result:?}");
    }
    for invalid in [
        json!({"id": "a", "max_hops": 3}),
        json!({"id": "a", "max_hops": 0}),
        json!({"id": "a", "limit": 0}),
        json!({"id": "a", "limit": 101}),
        json!({"id": " "}),
        json!({"max_hops": 1}),
    ] {
        let result = related.execute(invalid, &ctx).await;
        assert!(result.is_err(), "invalid related must fail: {result:?}");
    }
    // Tool execution cannot escape workspace scope checks it does not own.
    let foreign = context(other.path());
    assert!(related.execute(json!({"id": "a"}), &foreign).await.is_err());
}
