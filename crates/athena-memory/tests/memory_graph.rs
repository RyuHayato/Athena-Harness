//! Behavioral coverage for the offline graph; every database and workspace is temporary.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, EditStrategy, MemoryCategory,
    MemoryEngine, MemoryEntry, MemoryQuery, SandboxMode, Tool, ToolExecutionContext, ToolOutput,
};
use athena_memory::AthenaMemoryStore;
use chrono::{Duration, Utc};
use serde_json::json;
use tempfile::TempDir;

fn fact(
    id: &str,
    cwd: Option<&Path>,
    category: MemoryCategory,
    key: &str,
    content: &str,
) -> MemoryEntry {
    MemoryEntry {
        id: id.to_owned(),
        workspace: cwd.map(Path::to_path_buf),
        category,
        key: key.to_owned(),
        content: content.to_owned(),
        confidence: 0.9,
        provenance_session_id: Some("session-test".to_owned()),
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

fn sorted(mut entries: Vec<MemoryEntry>) -> Vec<MemoryEntry> {
    entries.sort_by(|a, b| a.id.cmp(&b.id));
    entries
}

#[test]
fn synchronous_open_needs_no_runtime_and_enables_wal_fts5() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("memory.sqlite");
    drop(AthenaMemoryStore::open(&db).unwrap());
    let connection = rusqlite::Connection::open(&db).unwrap();
    let mode: String = connection
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode.to_lowercase(), "wal");
    let fts_tables: i64 = connection.query_row(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND lower(sql) LIKE '%using fts5%'",
        [], |row| row.get(0),
    ).unwrap();
    assert!(
        fts_tables > 0,
        "lexical retrieval requires a real FTS5 index"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn thirty_two_concurrent_tasks_remember_and_recall_without_busy_errors() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(AthenaMemoryStore::open(dir.path().join("stress.sqlite")).unwrap());
    let barrier = Arc::new(tokio::sync::Barrier::new(32));
    let mut tasks = Vec::new();
    for worker in 0..32 {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        let cwd = dir.path().to_path_buf();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            for generation in 0..8 {
                let id = format!("worker-{worker}-generation-{generation}");
                let key = format!("worker-{worker}");
                let entry = fact(
                    &id,
                    Some(&cwd),
                    MemoryCategory::ArchitectureFact,
                    &key,
                    &format!("database WAL worker {worker} generation {generation}"),
                );
                assert_eq!(store.remember(entry).await.unwrap(), id);
                let recalled = store.recall(&query(Some(&cwd), "")).await.unwrap();
                assert!(recalled.iter().any(|entry| entry.id == id));
                assert!(recalled.iter().all(|entry| entry.superseded_by.is_none()));
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let recalled = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(recalled.len(), 32);
    assert!(recalled
        .iter()
        .all(|entry| entry.id.ends_with("generation-7")));
    for worker in 0..32 {
        assert_eq!(
            store
                .history(&format!("worker-{worker}-generation-7"))
                .await
                .unwrap()
                .len(),
            8
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_same_key_writers_leave_one_active_fact_and_complete_lineage() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(AthenaMemoryStore::open(dir.path().join("conflict.sqlite")).unwrap());
    let barrier = Arc::new(tokio::sync::Barrier::new(32));
    let mut tasks = Vec::new();
    for writer in 0..32 {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        let cwd = dir.path().to_path_buf();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            store
                .remember(fact(
                    &format!("conflict-{writer}"),
                    Some(&cwd),
                    MemoryCategory::ArchitectureFact,
                    "database-engine",
                    &format!("chosen engine revision {writer}"),
                ))
                .await
                .unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let active = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(active.len(), 1);
    let history = store.history(&active[0].id).await.unwrap();
    assert_eq!(history.len(), 32);
    for pair in history.windows(2) {
        assert_eq!(pair[0].superseded_by.as_deref(), Some(pair[1].id.as_str()));
    }
    assert!(history.last().unwrap().superseded_by.is_none());
}

#[tokio::test]
async fn supersession_and_soft_forget_retain_immutable_audit_history() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("audit.sqlite")).unwrap();
    for (id, text) in [
        ("first", "SQLite"),
        ("second", "PostgreSQL"),
        ("third", "embedded WAL"),
    ] {
        store
            .remember(fact(
                id,
                Some(dir.path()),
                MemoryCategory::ArchitectureFact,
                "database",
                text,
            ))
            .await
            .unwrap();
    }
    for id in ["first", "second", "third"] {
        let history = store.history(id).await.unwrap();
        assert_eq!(
            history.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            ["first", "second", "third"]
        );
        assert_eq!(history[0].superseded_by.as_deref(), Some("second"));
        assert_eq!(history[1].superseded_by.as_deref(), Some("third"));
    }
    let recalled = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(recalled.len(), 1);
    assert_eq!(recalled[0].content, "embedded WAL");
    let digest = store
        .render_prompt_digest(dir.path(), usize::MAX)
        .await
        .unwrap();
    assert!(digest.contains("embedded WAL"));
    assert!(!digest.contains("PostgreSQL"));
    assert!(store.forget("third").await.unwrap());
    assert!(!store.forget("third").await.unwrap());
    assert!(!store.forget("does-not-exist").await.unwrap());
    assert!(store
        .recall(&query(Some(dir.path()), ""))
        .await
        .unwrap()
        .is_empty());
    assert_eq!(store.history("first").await.unwrap().len(), 3);
}

#[tokio::test]
async fn normalized_workspace_globals_and_categories_do_not_leak_between_scopes() {
    let dir = TempDir::new().unwrap();
    let alpha = dir.path().join("alpha");
    let beta = dir.path().join("beta");
    std::fs::create_dir_all(&alpha).unwrap();
    std::fs::create_dir_all(&beta).unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("scope.sqlite")).unwrap();
    for entry in [
        fact(
            "alpha-old",
            Some(&alpha),
            MemoryCategory::ArchitectureFact,
            "database",
            "old alpha fact",
        ),
        fact(
            "alpha-new",
            Some(&alpha.join(".")),
            MemoryCategory::ArchitectureFact,
            "database",
            "current alpha fact",
        ),
        fact(
            "beta",
            Some(&beta),
            MemoryCategory::ArchitectureFact,
            "database",
            "beta fact",
        ),
        fact(
            "global",
            None,
            MemoryCategory::UserPreference,
            "database",
            "prefer terse explanations",
        ),
        fact(
            "alpha-recipe",
            Some(&alpha),
            MemoryCategory::CommandRecipe,
            "database",
            "cargo test",
        ),
    ] {
        store.remember(entry).await.unwrap();
    }
    let alpha_entries = sorted(store.recall(&query(Some(&alpha), "")).await.unwrap());
    assert_eq!(
        alpha_entries
            .iter()
            .map(|e| e.id.as_str())
            .collect::<Vec<_>>(),
        ["alpha-new", "alpha-recipe", "global"]
    );
    let beta_entries = sorted(store.recall(&query(Some(&beta), "")).await.unwrap());
    assert_eq!(
        beta_entries
            .iter()
            .map(|e| e.id.as_str())
            .collect::<Vec<_>>(),
        ["beta", "global"]
    );
    let globals = store.recall(&query(None, "")).await.unwrap();
    assert_eq!(globals.len(), 1);
    assert_eq!(globals[0].id, "global");
    let mut recipes = query(Some(&alpha), "");
    recipes.category = Some(MemoryCategory::CommandRecipe);
    assert_eq!(store.recall(&recipes).await.unwrap()[0].id, "alpha-recipe");
}

#[tokio::test]
async fn hybrid_search_finds_typos_and_persists_compact_feature_vectors() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("ranking.sqlite");
    let store = AthenaMemoryStore::open(&db).unwrap();
    for entry in [
        fact(
            "pool",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "postgresql",
            "PostgreSQL connection pooling reuses database connections for reduced latency",
        ),
        fact(
            "css",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "styling",
            "CSS grid places menu widgets in responsive columns",
        ),
        fact(
            "git",
            Some(dir.path()),
            MemoryCategory::CommandRecipe,
            "branch",
            "Git merge resolves divergent feature branches",
        ),
    ] {
        store.remember(entry).await.unwrap();
    }
    let lexical = store
        .recall(&query(Some(dir.path()), "PostgreSQL connection pooling"))
        .await
        .unwrap();
    assert_eq!(lexical[0].id, "pool");
    let misspelled = store
        .recall(&query(Some(dir.path()), "postgressql conecton poolng"))
        .await
        .unwrap();
    assert!(
        !misspelled.is_empty(),
        "trigrams must work without exact query tokens"
    );
    assert_eq!(misspelled[0].id, "pool");
    let paraphrase = store
        .recall(&query(
            Some(dir.path()),
            "reuse pooled connections to lower database latency",
        ))
        .await
        .unwrap();
    assert_eq!(paraphrase[0].id, "pool");
    drop(store);
    let connection = rusqlite::Connection::open(db).unwrap();
    let size: i64 = connection
        .query_row(
            "SELECT length(feature_vector) FROM memories WHERE id='pool'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        size > 0 && size <= 4102,
        "sparse 1024-bucket vectors must stay compact: {size}"
    );
}

#[tokio::test]
async fn confidence_and_category_decay_break_equal_relevance_ties() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("decay.sqlite")).unwrap();
    let mut fresh = fact(
        "fresh",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "fresh",
        "shared identical architecture content",
    );
    fresh.confidence = 0.9;
    let mut stale = fresh.clone();
    stale.id = "stale".to_owned();
    stale.key = "stale".to_owned();
    stale.updated_at -= Duration::days(730);
    let mut uncertain = fresh.clone();
    uncertain.id = "uncertain".to_owned();
    uncertain.key = "uncertain".to_owned();
    uncertain.confidence = 0.1;
    for entry in [stale, uncertain, fresh] {
        store.remember(entry).await.unwrap();
    }
    let entries = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(
        entries.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        ["fresh", "uncertain", "stale"]
    );
    let mut limited = query(Some(dir.path()), "");
    limited.limit = 1;
    assert_eq!(store.recall(&limited).await.unwrap().len(), 1);
    limited.limit = 0;
    assert!(store.recall(&limited).await.unwrap().is_empty());
}

#[tokio::test]
async fn secrets_are_rejected_in_content_keys_and_markdown_before_any_write() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("secrets.sqlite")).unwrap();
    for (index, secret) in [
        "sk-proj-0123456789abcdefghijklmnopqrstuvwxyz",
        "ant-api03-0123456789abcdefghijklmnopqrstuvwxyz",
        "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.0123456789abcdef.signature",
    ]
    .iter()
    .enumerate()
    {
        let entry = fact(
            &format!("secret-{index}"),
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "credential",
            secret,
        );
        let error = store.remember(entry).await.unwrap_err().to_string();
        assert!(!error.contains(*secret), "errors must not echo credentials");
    }
    let key_secret = fact(
        "secret-key",
        Some(dir.path()),
        MemoryCategory::UserPreference,
        "sk-proj-0123456789abcdefghijklmnopqrstuvwxyz",
        "benign content",
    );
    assert!(store.remember(key_secret).await.is_err());
    std::fs::write(
        dir.path().join("MEMORY.md"),
        "# Architecture\n- Safe fact: SQLite stores facts.\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("USER.md"),
        "# User\n- token: sk-proj-0123456789abcdefghijklmnopqrstuvwxyz\n",
    )
    .unwrap();
    assert!(store.import_markdown_files(dir.path()).await.is_err());
    assert!(
        store
            .recall(&query(Some(dir.path()), ""))
            .await
            .unwrap()
            .is_empty(),
        "reject the entire import when either file has a secret"
    );
}

#[tokio::test]
async fn duplicate_ids_and_invalid_confidence_cannot_partially_supersede_existing_facts() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("validation.sqlite")).unwrap();
    let original = fact(
        "fixed-id",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "engine",
        "original engine",
    );
    store.remember(original.clone()).await.unwrap();
    let mut conflicting = original.clone();
    conflicting.content = "contradiction with reused immutable id".to_owned();
    assert!(store.remember(conflicting).await.is_err());
    for (index, confidence) in [f32::NAN, f32::INFINITY, -0.01, 1.01]
        .into_iter()
        .enumerate()
    {
        let mut invalid = original.clone();
        invalid.id = format!("invalid-{index}");
        invalid.confidence = confidence;
        assert!(store.remember(invalid).await.is_err());
    }
    let active = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].content, original.content);
    assert_eq!(store.history("fixed-id").await.unwrap().len(), 1);
}

#[tokio::test]
async fn digest_is_deterministic_grouped_and_utf8_safe_for_every_budget() {
    let dir = TempDir::new().unwrap();
    let first = AthenaMemoryStore::open(dir.path().join("digest-first.sqlite")).unwrap();
    let second = AthenaMemoryStore::open(dir.path().join("digest-second.sqlite")).unwrap();
    let entries = vec![
        fact(
            "postmortem",
            Some(dir.path()),
            MemoryCategory::BugPostmortem,
            "zz-bug",
            "BUG_MARKER escaped a deadlock",
        ),
        fact(
            "recipe",
            Some(dir.path()),
            MemoryCategory::CommandRecipe,
            "zz-command",
            "RECIPE_MARKER cargo test",
        ),
        fact(
            "architecture",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "zz-design",
            "ARCH_MARKER SQLite stores caf\u{e9} and \u{1f980}",
        ),
        fact(
            "preference-z",
            None,
            MemoryCategory::UserPreference,
            "z-format",
            "USER_Z_MARKER prefer concise prose",
        ),
        fact(
            "preference-a",
            None,
            MemoryCategory::UserPreference,
            "a-language",
            "USER_A_MARKER use \u{65e5}\u{672c}\u{8a9e}",
        ),
    ];
    for entry in &entries {
        first.remember(entry.clone()).await.unwrap();
    }
    for entry in entries.iter().rev() {
        second.remember(entry.clone()).await.unwrap();
    }
    let full = first
        .render_prompt_digest(dir.path(), usize::MAX)
        .await
        .unwrap();
    assert!(!full.is_empty());
    assert_eq!(
        full,
        second
            .render_prompt_digest(dir.path(), usize::MAX)
            .await
            .unwrap()
    );
    assert!(full.find("USER_A_MARKER").unwrap() < full.find("USER_Z_MARKER").unwrap());
    assert!(full.find("USER_Z_MARKER").unwrap() < full.find("ARCH_MARKER").unwrap());
    assert!(full.find("ARCH_MARKER").unwrap() < full.find("RECIPE_MARKER").unwrap());
    assert!(full.find("RECIPE_MARKER").unwrap() < full.find("BUG_MARKER").unwrap());
    for budget in 0..=full.len() + 3 {
        let digest = first
            .render_prompt_digest(dir.path(), budget)
            .await
            .unwrap();
        assert!(digest.len() <= budget);
        if !digest.is_empty() {
            assert!(digest.starts_with("<athena_memory trust=\"reference-data\">\n"));
            assert!(digest.ends_with("</athena_memory>"));
        }
        assert!(
            !digest.contains("RECIPE_MARKER") || digest.contains("RECIPE_MARKER cargo test"),
            "command recipe was truncated mid-entry at budget={budget}"
        );
    }
}

#[tokio::test]
async fn cjk_bigrams_and_technical_tokens_are_recalled() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("token-recall.sqlite")).unwrap();
    store
        .remember(fact(
            "cjk-entry",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "配置说明",
            "长句回答配置示例",
        ))
        .await
        .unwrap();
    store
        .remember(fact(
            "cpp-entry",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "language support",
            "The parser supports C++ and C# projects",
        ))
        .await
        .unwrap();
    assert!(store
        .recall(&query(Some(dir.path()), "回答"))
        .await
        .unwrap()
        .iter()
        .any(|entry| entry.id == "cjk-entry"));
    assert!(store
        .recall(&query(Some(dir.path()), "配置"))
        .await
        .unwrap()
        .iter()
        .any(|entry| entry.id == "cjk-entry"));
    assert!(store
        .recall(&query(Some(dir.path()), "C++"))
        .await
        .unwrap()
        .iter()
        .any(|entry| entry.id == "cpp-entry"));
    assert!(store
        .recall(&query(Some(dir.path()), "C#"))
        .await
        .unwrap()
        .iter()
        .any(|entry| entry.id == "cpp-entry"));
}

#[tokio::test]
async fn markdown_roundtrip_preserves_metadata_and_repeat_import_is_idempotent() {
    let dir = TempDir::new().unwrap();
    let source = AthenaMemoryStore::open(dir.path().join("source.sqlite")).unwrap();
    let target = AthenaMemoryStore::open(dir.path().join("target.sqlite")).unwrap();
    let mut preference = fact(
        "global-user",
        None,
        MemoryCategory::UserPreference,
        "response-format",
        "Prefer concise prose with caf\u{e9} examples",
    );
    preference.confidence = 0.72;
    let mut architecture = fact(
        "local-design",
        Some(dir.path()),
        MemoryCategory::ArchitectureFact,
        "layout",
        "Memory actor owns SQLite.\nA second paragraph includes code and a | pipe.",
    );
    architecture.confidence = 0.83;
    let recipe = fact(
        "recipe",
        Some(dir.path()),
        MemoryCategory::CommandRecipe,
        "tests",
        "cargo test -p athena-memory",
    );
    let bug = fact(
        "bug",
        Some(dir.path()),
        MemoryCategory::BugPostmortem,
        "locking",
        "Serialize writers to avoid stale updates",
    );
    for entry in [preference, architecture, recipe, bug] {
        source.remember(entry).await.unwrap();
    }
    source.export_markdown_files(dir.path()).await.unwrap();
    let user = std::fs::read_to_string(dir.path().join("USER.md")).unwrap();
    let memory = std::fs::read_to_string(dir.path().join("MEMORY.md")).unwrap();
    assert!(user.contains("Prefer concise prose"));
    assert!(memory.contains("Memory actor owns SQLite"));
    target.import_markdown_files(dir.path()).await.unwrap();
    let expected = sorted(source.recall(&query(Some(dir.path()), "")).await.unwrap());
    assert_eq!(
        sorted(target.recall(&query(Some(dir.path()), "")).await.unwrap()),
        expected
    );
    target.import_markdown_files(dir.path()).await.unwrap();
    assert_eq!(
        sorted(target.recall(&query(Some(dir.path()), "")).await.unwrap()),
        expected
    );
    assert_eq!(target.history("local-design").await.unwrap().len(), 1);
    assert!(target.forget("local-design").await.unwrap());
    target.import_markdown_files(dir.path()).await.unwrap();
    assert!(
        !target
            .recall(&query(Some(dir.path()), ""))
            .await
            .unwrap()
            .iter()
            .any(|entry| entry.id == "local-design"),
        "reimport must not resurrect forgotten IDs"
    );
}

#[tokio::test]
async fn plain_markdown_imports_user_and_workspace_facts_and_detects_human_edits() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("plain.sqlite")).unwrap();
    std::fs::write(
        dir.path().join("MEMORY.md"),
        "# Architecture\n- database: SQLite WAL owns local state.\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("USER.md"),
        "# User preferences\n- prose: Prefer short explanations.\n",
    )
    .unwrap();
    store.import_markdown_files(dir.path()).await.unwrap();
    let all = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert!(all
        .iter()
        .any(|entry| entry.category == MemoryCategory::ArchitectureFact
            && entry.content.contains("SQLite WAL")));
    assert!(all
        .iter()
        .any(|entry| entry.category == MemoryCategory::UserPreference
            && entry.workspace.is_none()
            && entry.content.contains("Prefer short")));
    store.import_markdown_files(dir.path()).await.unwrap();
    assert_eq!(
        store
            .recall(&query(Some(dir.path()), ""))
            .await
            .unwrap()
            .len(),
        all.len()
    );
    std::fs::write(
        dir.path().join("MEMORY.md"),
        "# Architecture\n- database: PostgreSQL owns shared state.\n",
    )
    .unwrap();
    store.import_markdown_files(dir.path()).await.unwrap();
    let updated = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert!(updated
        .iter()
        .any(|entry| entry.content.contains("PostgreSQL")));
    assert!(
        !updated
            .iter()
            .any(|entry| entry.content.contains("SQLite WAL")),
        "editing an existing Markdown key must supersede old content"
    );
}

struct NoApproval;

#[async_trait]
impl ApprovalGate for NoApproval {
    async fn request_approval(
        &self,
        _request: ApprovalRequest,
    ) -> Result<ApprovalDecision, AthenaError> {
        Err(AthenaError::Config(
            "memory tools should not request approval".to_owned(),
        ))
    }
}

fn context(cwd: &Path) -> ToolExecutionContext {
    ToolExecutionContext {
        session_id: "tool-session".to_owned(),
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

fn assert_tool_error(result: Result<ToolOutput, AthenaError>) {
    match result {
        Err(_) => {}
        Ok(output) => assert!(output.is_error, "invalid call succeeded: {}", output.output),
    }
}

#[tokio::test]
async fn all_memory_tools_execute_with_provenance_scope_read_only_schemas_and_validation() {
    let dir = TempDir::new().unwrap();
    let other = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("tools.sqlite")).unwrap();
    let ctx = context(dir.path());
    let tools = store.memory_tools();
    assert_eq!(tools.len(), 7);
    for entry in &tools {
        let schema = entry.schema();
        assert_eq!(
            schema.read_only,
            matches!(
                schema.name.as_str(),
                "memory_recall" | "memory_profile" | "memory_related"
            )
        );
    }
    let remember = tool(&store, "memory_remember");
    let result = remember.execute(json!({"category":"architecture_fact","key":"writer","content":"Single writer actor owns SQLite","global":false,"confidence":0.95}), &ctx).await.unwrap();
    assert!(!result.is_error);
    let result = remember.execute(json!({"category":"user_preference","key":"verbosity","content":"Prefer brief answers","global":true,"confidence":0.8}), &ctx).await.unwrap();
    assert!(!result.is_error);
    let active = store.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(active.len(), 2);
    assert!(active
        .iter()
        .all(|entry| entry.provenance_session_id.as_deref() == Some("tool-session")));
    let architecture_id = active
        .iter()
        .find(|entry| entry.category == MemoryCategory::ArchitectureFact)
        .unwrap()
        .id
        .clone();
    let result = tool(&store, "memory_recall")
        .execute(
            json!({"query":"SQLite writer","category":"architecture_fact","limit":5}),
            &ctx,
        )
        .await
        .unwrap();
    assert!(!result.is_error);
    assert!(result.output.contains("Single writer actor"));
    let profile = tool(&store, "memory_profile")
        .execute(json!({}), &ctx)
        .await
        .unwrap();
    assert!(!profile.is_error);
    assert!(profile.output.contains("Single writer actor"));
    assert!(profile.output.contains("Prefer brief answers"));
    let forget = tool(&store, "memory_forget");
    let _ = forget
        .execute(json!({"id":architecture_id}), &context(other.path()))
        .await;
    assert!(
        store
            .recall(&query(Some(dir.path()), ""))
            .await
            .unwrap()
            .iter()
            .any(|entry| entry.id == architecture_id),
        "tools may not forget another workspace's facts"
    );
    let forgotten = forget
        .execute(json!({"id":architecture_id}), &ctx)
        .await
        .unwrap();
    assert!(!forgotten.is_error);
    assert!(!store
        .recall(&query(Some(dir.path()), ""))
        .await
        .unwrap()
        .iter()
        .any(|entry| entry.id == architecture_id));
    assert_tool_error(
        remember
            .execute(json!({"category":"unknown","key":"x","content":"y"}), &ctx)
            .await,
    );
    assert_tool_error(remember.execute(json!({"category":"user_preference","key":"secret","content":"sk-proj-0123456789abcdefghijklmnopqrstuvwxyz"}), &ctx).await);
    assert_tool_error(
        remember
            .execute(
                json!({"category":"user_preference","key":"x","content":"y","confidence":1.5}),
                &ctx,
            )
            .await,
    );
    assert_tool_error(
        tool(&store, "memory_recall")
            .execute(json!({"query":"x","limit":-1}), &ctx)
            .await,
    );
    assert_tool_error(forget.execute(json!({}), &ctx).await);
}

#[tokio::test]
async fn committed_memory_survives_reopen_without_resurrecting_history() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("reopen.sqlite");
    {
        let store = AthenaMemoryStore::open(&db).unwrap();
        store
            .remember(fact(
                "old",
                Some(dir.path()),
                MemoryCategory::ArchitectureFact,
                "engine",
                "old design",
            ))
            .await
            .unwrap();
        store
            .remember(fact(
                "new",
                Some(dir.path()),
                MemoryCategory::ArchitectureFact,
                "engine",
                "new design",
            ))
            .await
            .unwrap();
    }
    let reopened = AthenaMemoryStore::open(&db).unwrap();
    let active = reopened.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].id, "new");
    assert_eq!(reopened.history("old").await.unwrap().len(), 2);
    assert!(reopened.forget("new").await.unwrap());
    drop(reopened);
    let reopened = AthenaMemoryStore::open(&db).unwrap();
    assert!(reopened
        .recall(&query(Some(dir.path()), ""))
        .await
        .unwrap()
        .is_empty());
    assert_eq!(reopened.history("old").await.unwrap().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independently_opened_path_alias_handles_share_durable_writer_lifetime() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("aliases.sqlite");
    std::fs::create_dir(dir.path().join("nested")).unwrap();
    let initial = AthenaMemoryStore::open(&db).unwrap();
    let survivor = AthenaMemoryStore::open(dir.path().join(".").join("aliases.sqlite")).unwrap();
    let mut aliases = vec![
        db.clone(),
        dir.path().join(".").join("aliases.sqlite"),
        dir.path().join("nested").join("..").join("aliases.sqlite"),
        std::fs::canonicalize(&db).unwrap(),
    ];
    if cfg!(windows) {
        aliases.push(dir.path().join("ALIASES.SQLITE"));
    }
    let opened = Arc::new(tokio::sync::Barrier::new(33));
    let release = Arc::new(tokio::sync::Barrier::new(33));
    let mut tasks = Vec::new();
    for worker in 0..32 {
        let alias = aliases[worker % aliases.len()].clone();
        let cwd = dir.path().to_path_buf();
        let opened = Arc::clone(&opened);
        let release = Arc::clone(&release);
        tasks.push(tokio::spawn(async move {
            let independent = AthenaMemoryStore::open(alias).unwrap();
            opened.wait().await;
            release.wait().await;
            for revision in 0..2 {
                independent
                    .remember(fact(
                        &format!("alias-worker-{worker}-revision-{revision}"),
                        Some(&cwd),
                        MemoryCategory::ArchitectureFact,
                        &format!("alias-worker-{worker}"),
                        "Independent database handles retain the same serialized writer",
                    ))
                    .await
                    .unwrap();
            }
            independent
                .recall(&query(Some(&cwd), "database handles"))
                .await
                .unwrap();
        }));
    }
    // Every task owns an independently opened handle before writers start.
    // Releasing the original owner must leave their worker usable.
    opened.wait().await;
    drop(initial);
    release.wait().await;
    for task in tasks {
        task.await.unwrap();
    }
    let active = survivor.recall(&query(Some(dir.path()), "")).await.unwrap();
    assert_eq!(active.len(), 32);
    assert!(active.iter().all(|entry| entry.id.ends_with("revision-1")));
    assert_eq!(
        survivor
            .history("alias-worker-0-revision-0")
            .await
            .unwrap()
            .len(),
        2
    );
    survivor
        .remember(fact(
            "last-survivor",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "survivor",
            "The last live handle still commits",
        ))
        .await
        .unwrap();
    drop(survivor);
    let reopened = AthenaMemoryStore::open(db).unwrap();
    assert_eq!(
        reopened
            .recall(&query(Some(dir.path()), ""))
            .await
            .unwrap()
            .len(),
        33
    );
}

fn markdown_fenced_record(entry: &MemoryEntry) -> String {
    format!(
        "\x60\x60\x60athena-memory\n{}\n\x60\x60\x60\n",
        serde_json::to_string_pretty(entry).unwrap()
    )
}

#[tokio::test]
async fn markdown_late_duplicate_or_secret_rolls_back_valid_updates_and_audit_links() {
    let dir = TempDir::new().unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("rollback.sqlite")).unwrap();
    for entry in [
        fact(
            "engine-ancestor",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "engine",
            "Original historical engine",
        ),
        fact(
            "engine-current",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "engine",
            "Current committed engine",
        ),
        fact(
            "immutable-other",
            Some(dir.path()),
            MemoryCategory::ArchitectureFact,
            "other-key",
            "Independent immutable fact",
        ),
    ] {
        store.remember(entry).await.unwrap();
    }
    let baseline = sorted(store.recall(&query(Some(dir.path()), "")).await.unwrap());
    let baseline_history = store.history("engine-current").await.unwrap();
    // Start from canonical paths returned by the store. The Markdown importer
    // legitimately assigns a new identity when a workspace record is moved.
    let mut valid_update = baseline
        .iter()
        .find(|entry| entry.id == "engine-current")
        .unwrap()
        .clone();
    valid_update.id = "prospective-update".to_owned();
    valid_update.content =
        "This valid revision must roll back when a later record fails".to_owned();
    let mut conflicting = baseline
        .iter()
        .find(|entry| entry.id == "immutable-other")
        .unwrap()
        .clone();
    conflicting.content = "A changed immutable identity must reject the complete batch".to_owned();
    let markdown = format!(
        "# Architecture facts\n{}\n{}",
        markdown_fenced_record(&valid_update),
        markdown_fenced_record(&conflicting)
    );
    std::fs::write(dir.path().join("MEMORY.md"), markdown).unwrap();
    assert!(store.import_markdown_files(dir.path()).await.is_err());
    assert_eq!(
        sorted(store.recall(&query(Some(dir.path()), "")).await.unwrap()),
        baseline
    );
    assert_eq!(
        store.history("engine-current").await.unwrap(),
        baseline_history
    );
    assert!(store
        .history("prospective-update")
        .await
        .unwrap()
        .is_empty());

    conflicting.id = "late-secret".to_owned();
    conflicting.content = "Authorization: Bearer abcdef0123456789abcdef0123456789".to_owned();
    let markdown = format!(
        "# Architecture facts\n{}\n{}",
        markdown_fenced_record(&valid_update),
        markdown_fenced_record(&conflicting)
    );
    std::fs::write(dir.path().join("MEMORY.md"), markdown).unwrap();
    assert!(store.import_markdown_files(dir.path()).await.is_err());
    assert_eq!(
        sorted(store.recall(&query(Some(dir.path()), "")).await.unwrap()),
        baseline
    );
    assert_eq!(
        store.history("engine-ancestor").await.unwrap(),
        baseline_history
    );
    assert!(store
        .history("prospective-update")
        .await
        .unwrap()
        .is_empty());
    assert!(store.history("late-secret").await.unwrap().is_empty());
}

#[tokio::test]
async fn fts_operators_quotes_and_malformed_queries_never_escape_active_workspace_scope() {
    let dir = TempDir::new().unwrap();
    let alpha = dir.path().join("alpha");
    let beta = dir.path().join("beta");
    std::fs::create_dir_all(&alpha).unwrap();
    std::fs::create_dir_all(&beta).unwrap();
    let store = AthenaMemoryStore::open(dir.path().join("literal-search.sqlite")).unwrap();
    for entry in [
        fact(
            "allowed",
            Some(&alpha),
            MemoryCategory::ArchitectureFact,
            "writer",
            "Database architecture writer uses local storage",
        ),
        fact(
            "stale",
            Some(&alpha),
            MemoryCategory::ArchitectureFact,
            "current-state",
            "Database writer stale storage design",
        ),
        fact(
            "replacement",
            Some(&alpha),
            MemoryCategory::ArchitectureFact,
            "current-state",
            "Database writer current storage design",
        ),
        fact(
            "retired",
            Some(&alpha),
            MemoryCategory::ArchitectureFact,
            "retired-key",
            "Database architecture writer retired storage",
        ),
        fact(
            "foreign",
            Some(&beta),
            MemoryCategory::ArchitectureFact,
            "writer",
            "Database architecture writer private foreign storage",
        ),
        fact(
            "global",
            None,
            MemoryCategory::UserPreference,
            "storage",
            "Prefer database writer architecture explanations",
        ),
    ] {
        store.remember(entry).await.unwrap();
    }
    assert!(store.forget("retired").await.unwrap());
    for text in [
        "database",
        "",
        "\"",
        "\"unterminated",
        "NEAR(database,",
        "database OR architecture",
        "database NOT storage",
        "workspace:beta",
        "*",
        "{ [ ( ) ] }",
        "database AND (\"writer)",
        "' OR 1=1 --",
        "\0",
        "\u{1f980} \" \n\t",
    ] {
        let result = store.recall(&query(Some(&alpha), text)).await;
        assert!(
            result.is_ok(),
            "literal user query {text:?} must be safe: {result:?}"
        );
        for entry in result.unwrap() {
            assert!(
                matches!(entry.id.as_str(), "allowed" | "replacement" | "global"),
                "query {text:?} leaked {}",
                entry.id
            );
            assert!(entry.superseded_by.is_none());
        }
    }
    let expected = store
        .recall(&query(Some(&alpha), "database writer"))
        .await
        .unwrap();
    assert!(expected.iter().any(|entry| entry.id == "allowed"));
    assert!(expected.iter().any(|entry| entry.id == "replacement"));
    assert!(expected.iter().any(|entry| entry.id == "global"));
}
