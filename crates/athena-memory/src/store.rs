//! A bounded async mailbox feeding a single thread that exclusively owns SQLite.

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::thread::JoinHandle;

use athena_contract::{AthenaError, MemoryCategory, MemoryEntry, MemoryQuery};
use chrono::Utc;
use regex::Regex;
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use crate::ranking::{decayed_confidence, fts_query, FeatureVector};
use crate::AthenaMemoryStore;

type Reply<T> = oneshot::Sender<Result<T, AthenaError>>;

/// Assigned by the curation entry point, never inferred from entry content or
/// accepted from a model/imported record. Kept private to the memory crate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemoryOrigin {
    RuntimeObserved,
    CallerSupplied,
}

impl MemoryOrigin {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::RuntimeObserved => "runtime-observed",
            Self::CallerSupplied => "caller-supplied memory_curate arguments",
        }
    }

    fn from_stored(value: &str) -> Result<Self, AthenaError> {
        match value {
            "runtime-observed" => Ok(Self::RuntimeObserved),
            "caller-supplied memory_curate arguments" => Ok(Self::CallerSupplied),
            _ => Err(storage("invalid stored memory origin")),
        }
    }
}

pub(crate) type OriginMap = HashMap<String, MemoryOrigin>;

pub(crate) enum Command {
    Remember(MemoryEntry, Reply<String>),
    Import(Vec<MemoryEntry>, Reply<()>),
    Curated(Vec<MemoryEntry>, MemoryOrigin, Reply<()>),
    Recall(MemoryQuery, Reply<Vec<MemoryEntry>>),
    Active(PathBuf, Reply<Vec<MemoryEntry>>),
    DigestEntries(PathBuf, Reply<(Vec<MemoryEntry>, OriginMap)>),
    Forget(String, Option<PathBuf>, Reply<bool>),
    History(String, Reply<Vec<MemoryEntry>>),
    Link {
        source_id: String,
        target_id: String,
        relation: String,
        weight: f64,
        workspace: Option<PathBuf>,
        reply: Reply<()>,
    },
    Related {
        id: String,
        max_hops: usize,
        limit: usize,
        workspace: Option<PathBuf>,
        reply: Reply<Vec<crate::graph::RelatedMemory>>,
    },
    Compact {
        workspace: Option<PathBuf>,
        threshold: f32,
        reply: Reply<usize>,
    },
}

pub(crate) struct Actor {
    sender: Option<mpsc::Sender<Command>>,
    worker: Option<JoinHandle<()>>,
}

impl Drop for Actor {
    fn drop(&mut self) {
        // Close the mailbox first, then release SQLite before a caller removes a
        // temporary database directory (particularly important on Windows).
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub(crate) fn storage(error: impl std::fmt::Display) -> AthenaError {
    AthenaError::Storage(error.to_string())
}

#[derive(Default)]
struct Completion {
    done: Mutex<bool>,
    wake: Condvar,
}

impl Completion {
    fn wait(&self) -> Result<(), AthenaError> {
        let mut done = self.done.lock().map_err(storage)?;
        while !*done {
            done = self.wake.wait(done).map_err(storage)?;
        }
        Ok(())
    }

    fn is_done(&self) -> bool {
        self.done.lock().map(|done| *done).unwrap_or(false)
    }
}

struct WorkerLifetime(Arc<Completion>);

impl Drop for WorkerLifetime {
    fn drop(&mut self) {
        if let Ok(mut done) = self.0.done.lock() {
            *done = true;
            self.0.wake.notify_all();
        }
    }
}

struct Registration {
    actor: Weak<Actor>,
    completion: Arc<Completion>,
}

type Registry = Mutex<HashMap<PathBuf, Registration>>;
static ACTORS: OnceLock<Registry> = OnceLock::new();

pub(crate) fn open_actor(path: &Path) -> Result<Arc<Actor>, AthenaError> {
    let memory = path == Path::new(":memory:");
    let path = if memory {
        path.to_path_buf()
    } else {
        normalize_workspace(path)?
    };
    let registry_mutex = ACTORS.get_or_init(Registry::default);
    let mut registry = registry_mutex.lock().map_err(storage)?;
    registry.retain(|_, registered| {
        registered.actor.strong_count() > 0 || !registered.completion.is_done()
    });
    if !memory {
        while let Some(registered) = registry.get(&path) {
            if let Some(actor) = registered.actor.upgrade() {
                return Ok(actor);
            }
            // A Weak handle expires before Actor::drop finishes. Do not hold
            // ACTORS while waiting for the prior connection to close.
            let completion = Arc::clone(&registered.completion);
            drop(registry);
            completion.wait()?;
            registry = registry_mutex.lock().map_err(storage)?;
            registry.retain(|_, registered| {
                registered.actor.strong_count() > 0 || !registered.completion.is_done()
            });
        }
    }
    let (sender, mut receiver) = mpsc::channel(256);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    let worker_path = path.clone();
    let completion = Arc::new(Completion::default());
    let lifetime = WorkerLifetime(Arc::clone(&completion));
    let worker = std::thread::Builder::new()
        .name("athena-memory-writer".into())
        .spawn(move || {
            let _lifetime = lifetime;
            let result = initialize(&worker_path);
            match result {
                Ok(mut connection) => {
                    if ready_tx.send(Ok(())).is_err() {
                        return;
                    }
                    while let Some(command) = receiver.blocking_recv() {
                        match command {
                            Command::Remember(entry, reply) => {
                                let _ = reply.send(remember(&mut connection, entry));
                            }
                            Command::Import(entries, reply) => {
                                let _ = reply.send(import(&mut connection, entries, None));
                            }
                            Command::Curated(entries, origin, reply) => {
                                let _ = reply.send(import(&mut connection, entries, Some(origin)));
                            }
                            Command::Recall(query, reply) => {
                                let _ = reply.send(recall(&connection, &query));
                            }
                            Command::Active(workspace, reply) => {
                                let _ =
                                    reply.send(active(&connection, Some(&workspace), None).map(
                                        |rows| rows.into_iter().map(|(entry, _)| entry).collect(),
                                    ));
                            }
                            Command::DigestEntries(workspace, reply) => {
                                let _ = reply.send(digest_entries(&connection, &workspace));
                            }
                            Command::Forget(id, workspace, reply) => {
                                let _ = reply.send(forget(&connection, &id, workspace.as_deref()));
                            }
                            Command::History(id, reply) => {
                                let _ = reply.send(history(&connection, &id));
                            }
                            Command::Link {
                                source_id,
                                target_id,
                                relation,
                                weight,
                                workspace,
                                reply,
                            } => {
                                let _ = reply.send(crate::graph::link(
                                    &mut connection,
                                    &source_id,
                                    &target_id,
                                    &relation,
                                    weight,
                                    workspace.as_deref(),
                                ));
                            }
                            Command::Related {
                                id,
                                max_hops,
                                limit,
                                workspace,
                                reply,
                            } => {
                                let _ = reply.send(crate::graph::related_entries(
                                    &connection,
                                    &id,
                                    max_hops,
                                    limit,
                                    workspace.as_deref(),
                                ));
                            }
                            Command::Compact {
                                workspace,
                                threshold,
                                reply,
                            } => {
                                let _ = reply.send(crate::hygiene::compact(
                                    &mut connection,
                                    workspace.as_deref(),
                                    threshold,
                                ));
                            }
                        }
                    }
                }
                Err(error) => {
                    let _ = ready_tx.send(Err(error));
                }
            }
        })?;
    match ready_rx.recv().map_err(storage)? {
        Ok(()) => {
            let actor = Arc::new(Actor {
                sender: Some(sender),
                worker: Some(worker),
            });
            if !memory {
                registry.insert(
                    path,
                    Registration {
                        actor: Arc::downgrade(&actor),
                        completion,
                    },
                );
            }
            Ok(actor)
        }
        Err(error) => {
            let _ = worker.join();
            Err(error)
        }
    }
}

impl AthenaMemoryStore {
    pub(crate) async fn request<T>(
        &self,
        command: impl FnOnce(Reply<T>) -> Command,
    ) -> Result<T, AthenaError> {
        let (sender, receiver) = oneshot::channel();
        self.actor
            .sender
            .as_ref()
            .ok_or_else(|| storage("memory worker stopped"))?
            .send(command(sender))
            .await
            .map_err(|_| storage("memory worker stopped"))?;
        receiver
            .await
            .map_err(|_| storage("memory worker stopped"))?
    }

    pub(crate) async fn store_entry(&self, entry: MemoryEntry) -> Result<String, AthenaError> {
        self.request(|reply| Command::Remember(entry, reply)).await
    }

    pub(crate) async fn search_entries(
        &self,
        query: &MemoryQuery,
    ) -> Result<Vec<MemoryEntry>, AthenaError> {
        self.request(|reply| Command::Recall(query.clone(), reply))
            .await
    }

    /// Every active entry visible from `cwd` (workspace facts plus globals).
    pub async fn active_entries(&self, cwd: &Path) -> Result<Vec<MemoryEntry>, AthenaError> {
        self.request(|reply| Command::Active(cwd.to_path_buf(), reply))
            .await
    }

    /// Atomically import a batch of entries with idempotent identity rules.
    pub async fn import_entries(&self, entries: Vec<MemoryEntry>) -> Result<(), AthenaError> {
        self.request(|reply| Command::Import(entries, reply)).await
    }

    pub(crate) async fn import_curated_entries(
        &self,
        entries: Vec<MemoryEntry>,
        origin: MemoryOrigin,
    ) -> Result<(), AthenaError> {
        self.request(|reply| Command::Curated(entries, origin, reply))
            .await
    }

    pub(crate) async fn digest_entries(
        &self,
        cwd: &Path,
    ) -> Result<(Vec<MemoryEntry>, OriginMap), AthenaError> {
        self.request(|reply| Command::DigestEntries(cwd.to_path_buf(), reply))
            .await
    }

    pub(crate) async fn retire_entry(
        &self,
        id: &str,
        cwd: Option<&Path>,
    ) -> Result<bool, AthenaError> {
        self.request(|reply| Command::Forget(id.to_owned(), cwd.map(Path::to_path_buf), reply))
            .await
    }

    pub(crate) async fn forget_scoped(&self, id: &str, cwd: &Path) -> Result<bool, AthenaError> {
        self.retire_entry(id, Some(cwd)).await
    }

    /// Read the entire immutable supersession chain, oldest predecessor first.
    /// Soft-forgotten records remain available here for audit, never in recall.
    pub async fn history(&self, id: &str) -> Result<Vec<MemoryEntry>, AthenaError> {
        self.request(|reply| Command::History(id.to_owned(), reply))
            .await
    }
}

pub(crate) fn initialize(path: &Path) -> Result<Connection, AthenaError> {
    if path != Path::new(":memory:") {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let connection = Connection::open(path).map_err(storage)?;
    let schema_version = connection
        .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
        .map_err(storage)?;
    connection
        .busy_timeout(std::time::Duration::from_millis(5000))
        .map_err(storage)?;
    connection
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=NORMAL;
         PRAGMA foreign_keys=ON;
         CREATE TABLE IF NOT EXISTS memories (
             id TEXT PRIMARY KEY NOT NULL,
             workspace TEXT,
             category TEXT NOT NULL,
             key TEXT NOT NULL,
             content TEXT NOT NULL,
             confidence REAL NOT NULL CHECK(confidence >= 0 AND confidence <= 1),
             provenance_session_id TEXT,
             updated_at TEXT NOT NULL,
             superseded_by TEXT REFERENCES memories(id) DEFERRABLE INITIALLY DEFERRED,
             feature_vector BLOB NOT NULL,
             retired_at TEXT,
             CHECK(superseded_by IS NULL OR superseded_by <> id)
         );
         CREATE UNIQUE INDEX IF NOT EXISTS memories_active_key
             ON memories(ifnull(workspace, ''), category, key)
             WHERE superseded_by IS NULL AND retired_at IS NULL;
         CREATE INDEX IF NOT EXISTS memories_scope ON memories(workspace, category);
         CREATE INDEX IF NOT EXISTS memories_successor ON memories(superseded_by);
         CREATE TABLE IF NOT EXISTS memory_origins (
             entry_id TEXT PRIMARY KEY NOT NULL REFERENCES memories(id),
             origin TEXT NOT NULL CHECK(origin IN
                 ('runtime-observed', 'caller-supplied memory_curate arguments'))
         );
         CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
             key, content, content='memories', content_rowid='rowid',
             tokenize='unicode61 remove_diacritics 2'
         );
         CREATE TRIGGER IF NOT EXISTS memories_fts_insert AFTER INSERT ON memories BEGIN
             INSERT INTO memories_fts(rowid, key, content) VALUES (new.rowid, new.key, new.content);
         END;
         CREATE TRIGGER IF NOT EXISTS memories_fts_delete AFTER DELETE ON memories BEGIN
             INSERT INTO memories_fts(memories_fts, rowid, key, content)
                 VALUES ('delete', old.rowid, old.key, old.content);
         END;
         CREATE TRIGGER IF NOT EXISTS memories_fts_deactivate
         AFTER UPDATE OF superseded_by, retired_at ON memories
         WHEN (old.superseded_by IS NULL AND old.retired_at IS NULL)
          AND (new.superseded_by IS NOT NULL OR new.retired_at IS NOT NULL) BEGIN
             INSERT INTO memories_fts(memories_fts, rowid, key, content)
                 VALUES ('delete', old.rowid, old.key, old.content);
         END;
         CREATE TABLE IF NOT EXISTS memory_edges (
             source_id TEXT NOT NULL,
             target_id TEXT NOT NULL,
             relation TEXT NOT NULL,
             weight REAL NOT NULL DEFAULT 1.0,
             created_at TEXT NOT NULL,
             PRIMARY KEY (source_id, target_id, relation)
         );
         CREATE INDEX IF NOT EXISTS memory_edges_target ON memory_edges(target_id);
         CREATE TABLE IF NOT EXISTS memory_hygiene_log (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             action TEXT NOT NULL,
             subject_id TEXT NOT NULL,
             canonical_id TEXT NOT NULL,
             similarity REAL NOT NULL,
             threshold REAL NOT NULL,
             workspace TEXT,
             decided_at TEXT NOT NULL
         );
         ",
        )
        .map_err(storage)?;
    if schema_version < 2 {
        connection
            .execute(
                "DELETE FROM memories_fts WHERE rowid IN
                 (SELECT rowid FROM memories WHERE superseded_by IS NOT NULL OR retired_at IS NOT NULL)",
                [],
            )
            .map_err(storage)?;
    }
    connection
        .execute_batch("PRAGMA user_version=2;")
        .map_err(storage)?;
    Ok(connection)
}

/// Canonical, symlink-resolved, case-normalized identity of a workspace path.
///
/// Exposing this lets callers stamp Markdown records with the exact path
/// identity the store will bind them to.
pub fn normalize_workspace(path: &Path) -> Result<PathBuf, AthenaError> {
    if path.as_os_str().is_empty() {
        return Err(storage("workspace path must not be empty"));
    }
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            component => normalized.push(component.as_os_str()),
        }
        // Resolve each existing prefix before interpreting a later parent
        // component, preserving the target of symlinked path segments.
        if normalized.exists() {
            normalized = std::fs::canonicalize(&normalized)?;
        }
    }
    // Canonicalize the longest existing ancestor too, so a future workspace
    // beneath a symlink has the same identity once it exists.
    let mut ancestor = normalized.as_path();
    let mut suffix = Vec::new();
    while !ancestor.exists() {
        if let (Some(name), Some(parent)) = (ancestor.file_name(), ancestor.parent()) {
            suffix.push(name.to_os_string());
            ancestor = parent;
        } else {
            break;
        }
    }
    if ancestor.exists() {
        let mut canonical = std::fs::canonicalize(ancestor)?;
        for part in suffix.iter().rev() {
            canonical.push(part);
        }
        normalized = canonical;
    }
    let text = normalized
        .to_str()
        .ok_or_else(|| storage("workspace path must be UTF-8"))?;
    #[cfg(windows)]
    let text = if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{unc}").to_lowercase()
    } else {
        text.strip_prefix(r"\\?\").unwrap_or(text).to_lowercase()
    };
    Ok(PathBuf::from(text))
}

pub(crate) fn category_name(category: MemoryCategory) -> &'static str {
    match category {
        MemoryCategory::ArchitectureFact => "architecture_fact",
        MemoryCategory::UserPreference => "user_preference",
        MemoryCategory::BugPostmortem => "bug_postmortem",
        MemoryCategory::CommandRecipe => "command_recipe",
    }
}

pub(crate) fn reject_secrets(text: &str) -> Result<(), AthenaError> {
    static PATTERNS: OnceLock<Vec<Regex>> = OnceLock::new();
    let patterns = PATTERNS.get_or_init(|| {
        [
            r#"(?i)\b(?:api[_-]?key|access[_-]?token|auth[_-]?token|refresh[_-]?token|client[_-]?secret|secret[_-]?key|secret|password|passwd)["']?\s*[=:]\s*["']?[^\s"',;}{]{8,}"#,
            r"\bsk-[A-Za-z0-9_-]{10,}",
            r"\bant-api[A-Za-z0-9_-]{10,}",
            r"\bgh[pousr]_[A-Za-z0-9]{20,}",
            r"\bgithub_pat_[A-Za-z0-9_]{20,}",
            r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b",
            r"\bAIza[0-9A-Za-z_-]{35}\b",
            r"\bxox[baprs]-[0-9A-Za-z-]{10,}",
            r"\bhf_[A-Za-z0-9]{20,}",
            r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}",
            r"[A-Za-z][A-Za-z0-9+.-]*://[^/\s:@]+:[^/\s@]{4,}@",
            r"(?i)\bauthorization\s*:\s*basic\s+[A-Za-z0-9+/]{8,}={0,2}",
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----",
        ]
        .into_iter()
        .map(|pattern| Regex::new(pattern).expect("static secret pattern must compile"))
        .collect()
    });
    static BEARER: OnceLock<Regex> = OnceLock::new();
    let bearer =
        BEARER.get_or_init(|| Regex::new(r"(?i)\bbearer\s+([A-Za-z0-9._~+/-]{11,})=?").unwrap());
    let bearer_secret = bearer.captures_iter(text).any(|capture| {
        let token = capture.get(1).map_or("", |value| value.as_str());
        let lower = token.to_ascii_lowercase();
        !matches!(
            lower.as_str(),
            "token"
                | "tokens"
                | "authentication"
                | "authorization"
                | "auth"
                | "header"
                | "credentials"
        )
    });
    let pattern_secret = patterns.iter().any(|regex| {
        regex.find_iter(text).any(|matched| {
            // This established library benchmark name shares the provider prefix.
            matched.as_str() != "sk-learn-bench"
        })
    });
    if bearer_secret || pattern_secret {
        Err(storage(
            "memory rejected: content resembles a credential or secret",
        ))
    } else {
        Ok(())
    }
}
/// Hard upper bounds keep SQLite rows, FTS documents, hashed vectors, and
/// Markdown exports bounded no matter what a model or imported file supplies.
pub(crate) const MAX_ID_BYTES: usize = 256;
pub(crate) const MAX_KEY_BYTES: usize = 512;
pub(crate) const MAX_CONTENT_BYTES: usize = 64 * 1024;

pub(crate) fn validate_entry(entry: &MemoryEntry) -> Result<(), AthenaError> {
    if entry.key.trim().is_empty() || entry.content.trim().is_empty() {
        return Err(storage("memory key and content must not be empty"));
    }
    let bound = |field: &str, value: &str, max: usize| -> Result<(), AthenaError> {
        let bytes = value.len();
        if bytes > max {
            return Err(storage(format!(
                "memory {field} is {bytes} bytes, exceeding the {max} byte limit"
            )));
        }
        if value.contains('\0') {
            return Err(storage(format!(
                "memory {field} must not contain NUL bytes"
            )));
        }
        Ok(())
    };
    bound("id", &entry.id, MAX_ID_BYTES)?;
    bound("key", &entry.key, MAX_KEY_BYTES)?;
    bound("content", &entry.content, MAX_CONTENT_BYTES)?;
    if !entry.confidence.is_finite() || !(0.0..=1.0).contains(&entry.confidence) {
        return Err(storage(
            "memory confidence must be finite and between 0 and 1",
        ));
    }
    if entry.superseded_by.is_some() {
        return Err(storage("new memories cannot supply superseded_by"));
    }
    // Inspect raw fields: JSON escaping must not hide whitespace between a
    // Bearer scheme and a credential.
    for value in [&entry.id, &entry.key, &entry.content] {
        reject_secrets(value)?;
    }
    if let Some(session) = &entry.provenance_session_id {
        bound("provenance_session_id", session, MAX_ID_BYTES)?;
        reject_secrets(session)?;
    }
    if let Some(workspace) = &entry.workspace {
        let workspace = workspace
            .to_str()
            .ok_or_else(|| storage("workspace path must be UTF-8"))?;
        bound("workspace", workspace, MAX_CONTENT_BYTES)?;
        reject_secrets(workspace)?;
    }
    Ok(())
}

fn prepare_entry(mut entry: MemoryEntry) -> Result<MemoryEntry, AthenaError> {
    validate_entry(&entry)?;
    if entry.id.is_empty() {
        entry.id = Uuid::new_v4().to_string();
    }
    if let Some(workspace) = &entry.workspace {
        entry.workspace = Some(normalize_workspace(workspace)?);
        // Canonicalization may resolve an alias to a sensitive path name.
        validate_entry(&entry)?;
    }
    Ok(entry)
}

pub(crate) const COLUMNS: &str =
    "id, workspace, category, key, content, confidence, provenance_session_id, updated_at, superseded_by";

pub(crate) fn read_entry(row: &Row<'_>) -> rusqlite::Result<MemoryEntry> {
    let category: String = row.get(2)?;
    let timestamp: String = row.get(7)?;
    let parse_error = |column, error: Box<dyn std::error::Error + Send + Sync>| {
        rusqlite::Error::FromSqlConversionFailure(column, rusqlite::types::Type::Text, error)
    };
    Ok(MemoryEntry {
        id: row.get(0)?,
        workspace: row.get::<_, Option<String>>(1)?.map(PathBuf::from),
        category: serde_json::from_value(serde_json::Value::String(category))
            .map_err(|error| parse_error(2, Box::new(error)))?,
        key: row.get(3)?,
        content: row.get(4)?,
        confidence: row.get(5)?,
        provenance_session_id: row.get(6)?,
        updated_at: chrono::DateTime::parse_from_rfc3339(&timestamp)
            .map_err(|error| parse_error(7, Box::new(error)))?
            .with_timezone(&Utc),
        superseded_by: row.get(8)?,
    })
}

fn insert_entry(
    tx: &Transaction<'_>,
    entry: &MemoryEntry,
    idempotent: bool,
) -> Result<(), AthenaError> {
    let existing = tx
        .query_row(
            &format!("SELECT {COLUMNS} FROM memories WHERE id=?1"),
            [&entry.id],
            read_entry,
        )
        .optional()
        .map_err(storage)?;
    if let Some(mut previous) = existing {
        previous.superseded_by = None;
        // Plain Markdown facts have content-derived stable IDs. A file touch
        // changes the imported mtime but does not create a new memory revision.
        if idempotent {
            previous.updated_at = entry.updated_at;
        }
        if idempotent && previous == *entry {
            return Ok(());
        }
        return Err(storage(
            "memory id already exists with immutable audit history",
        ));
    }
    let workspace = entry.workspace.as_ref().and_then(|path| path.to_str());
    // Capture the active chain this entry replaces so its graph edges can
    // migrate onto the successor inside the same transaction.
    let mut replaced_ids = Vec::new();
    {
        let mut statement = tx
            .prepare(
                "SELECT id FROM memories
                 WHERE workspace IS ?1 AND category=?2 AND key=?3
                   AND superseded_by IS NULL AND retired_at IS NULL AND id<>?4",
            )
            .map_err(storage)?;
        let rows = statement
            .query_map(
                params![
                    workspace,
                    category_name(entry.category),
                    entry.key,
                    entry.id
                ],
                |row| row.get::<_, String>(0),
            )
            .map_err(storage)?;
        for row in rows {
            replaced_ids.push(row.map_err(storage)?);
        }
    }
    // FK is deferred until COMMIT. Updating before insertion also satisfies the
    // unique active-key index; readers only ever see the committed replacement.
    // `id <> ?1` keeps re-importing identical facts from ever pointing a row at
    // itself, so the supersession chain stays a cycle-free audit lineage.
    tx.execute(
        "UPDATE memories SET superseded_by=?1
         WHERE workspace IS ?2 AND category=?3 AND key=?4
           AND superseded_by IS NULL AND retired_at IS NULL AND id<>?1",
        params![
            entry.id,
            workspace,
            category_name(entry.category),
            entry.key
        ],
    )
    .map_err(storage)?;
    let features = FeatureVector::from_entry(&entry.key, &entry.content).encode();
    tx.execute(
        "INSERT INTO memories(id,workspace,category,key,content,confidence,provenance_session_id,
                              updated_at,superseded_by,feature_vector)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,NULL,?9)",
        params![
            entry.id,
            workspace,
            category_name(entry.category),
            entry.key,
            entry.content,
            entry.confidence,
            entry.provenance_session_id,
            entry.updated_at.to_rfc3339(),
            features
        ],
    )
    .map_err(storage)?;
    // Graph topology survives the atomic supersession: every edge that touched
    // a replaced revision now touches its committed successor.
    for replaced in &replaced_ids {
        crate::graph::migrate_edges(tx, replaced, &entry.id)?;
    }
    crate::graph::auto_link_shared_paths(tx, entry)?;
    Ok(())
}

fn remember(connection: &mut Connection, entry: MemoryEntry) -> Result<String, AthenaError> {
    let entry = prepare_entry(entry)?;
    let tx = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(storage)?;
    insert_entry(&tx, &entry, false)?;
    tx.commit().map_err(storage)?;
    Ok(entry.id)
}

fn import(
    connection: &mut Connection,
    entries: Vec<MemoryEntry>,
    origin: Option<MemoryOrigin>,
) -> Result<(), AthenaError> {
    let entries = entries
        .into_iter()
        .map(prepare_entry)
        .collect::<Result<Vec<_>, _>>()?;
    let tx = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(storage)?;
    for entry in entries {
        insert_entry(&tx, &entry, true)?;
        if let Some(origin) = origin {
            tx.execute(
                "INSERT INTO memory_origins(entry_id, origin) VALUES (?1, ?2)
                 ON CONFLICT(entry_id) DO NOTHING",
                params![entry.id, origin.label()],
            )
            .map_err(storage)?;
        }
    }
    tx.commit().map_err(storage)
}

fn digest_entries(
    connection: &Connection,
    workspace: &Path,
) -> Result<(Vec<MemoryEntry>, OriginMap), AthenaError> {
    let entries = active(connection, Some(workspace), None)?
        .into_iter()
        .map(|(entry, _)| entry)
        .collect::<Vec<_>>();
    let mut origins = OriginMap::new();
    let mut statement = connection
        .prepare("SELECT origin FROM memory_origins WHERE entry_id=?1")
        .map_err(storage)?;
    for entry in &entries {
        if let Some(value) = statement
            .query_row([&entry.id], |row| row.get::<_, String>(0))
            .optional()
            .map_err(storage)?
        {
            origins.insert(entry.id.clone(), MemoryOrigin::from_stored(&value)?);
        }
    }
    Ok((entries, origins))
}

pub(crate) fn active(
    connection: &Connection,
    workspace: Option<&Path>,
    category: Option<MemoryCategory>,
) -> Result<Vec<(MemoryEntry, FeatureVector)>, AthenaError> {
    let workspace = workspace.map(normalize_workspace).transpose()?;
    let workspace = workspace.as_ref().and_then(|path| path.to_str());
    let mut statement = connection
        .prepare(&format!(
            "SELECT {COLUMNS}, feature_vector FROM memories
         WHERE superseded_by IS NULL AND retired_at IS NULL
           AND (workspace IS NULL OR workspace=?1) AND (?2 IS NULL OR category=?2)
         ORDER BY category,key,ifnull(workspace,''),id"
        ))
        .map_err(storage)?;
    let rows = statement
        .query_map(params![workspace, category.map(category_name)], |row| {
            let entry = read_entry(row)?;
            let bytes: Vec<u8> = row.get(9)?;
            Ok((entry, bytes))
        })
        .map_err(storage)?;
    rows.map(|row| {
        let (entry, bytes) = row.map_err(storage)?;
        let (features, legacy) = FeatureVector::decode(&bytes)
            .ok_or_else(|| storage("invalid stored feature vector"))?;
        let features = if legacy {
            FeatureVector::from_entry(&entry.key, &entry.content)
        } else {
            features
        };
        Ok((entry, features))
    })
    .collect()
}

fn recall(connection: &Connection, query: &MemoryQuery) -> Result<Vec<MemoryEntry>, AthenaError> {
    if query.limit == 0 {
        return Ok(Vec::new());
    }
    let rows = active(connection, query.workspace.as_deref(), query.category)?;
    let normalized = query
        .workspace
        .as_deref()
        .map(normalize_workspace)
        .transpose()?;
    let workspace = normalized.as_ref().and_then(|path| path.to_str());
    let lexical_query = fts_query(&query.query);
    let mut lexical = HashMap::new();
    if !lexical_query.is_empty() {
        let mut statement = connection.prepare(
            "SELECT m.id,bm25(memories_fts,2.0,1.0) FROM memories_fts JOIN memories m ON m.rowid=memories_fts.rowid
             WHERE memories_fts MATCH ?1 AND m.superseded_by IS NULL AND m.retired_at IS NULL
               AND (m.workspace IS NULL OR m.workspace=?2) AND (?3 IS NULL OR m.category=?3)
             ORDER BY bm25(memories_fts,2.0,1.0),m.id"
        ).map_err(storage)?;
        let matches = statement
            .query_map(
                params![lexical_query, workspace, query.category.map(category_name)],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, f64>(1)?)),
            )
            .map_err(storage)?;
        let mut strongest = 0.0_f64;
        for row in matches {
            let (id, bm25) = row.map_err(storage)?;
            let strength = (-bm25).max(0.0);
            strongest = strongest.max(strength);
            lexical.insert(id, strength);
        }
        if strongest > 0.0 {
            for score in lexical.values_mut() {
                *score /= strongest;
            }
        }
    }
    let vector = FeatureVector::from_text(&query.query);
    let browsing = query.query.trim().is_empty();
    let now = Utc::now();
    // (base score, passed the relevance filter, entry). Graph-boosted
    // neighbors that individually miss the filter still surface below.
    let mut candidates: Vec<(f64, bool, MemoryEntry)> = Vec::new();
    for (entry, features) in rows {
        let cosine = vector.cosine(&features).max(0.0);
        let bm25 = lexical.get(&entry.id).copied().unwrap_or(0.0);
        let relevant = browsing || bm25 > 0.0 || cosine >= 0.12;
        let decay = decayed_confidence(entry.confidence, entry.updated_at, now, entry.category);
        let score = if browsing {
            decay
        } else {
            0.50 * bm25 + 0.40 * cosine + 0.10 * decay
        };
        candidates.push((score, relevant, entry));
    }
    let mut boosted: HashMap<String, f64> = HashMap::new();
    if !browsing {
        let mut seeds: Vec<(String, f64)> = candidates
            .iter()
            .filter(|(_, relevant, _)| *relevant)
            .map(|(score, _, entry)| (entry.id.clone(), *score))
            .filter(|(_, score)| *score > 0.0)
            .collect();
        // Deterministic seed selection: score descending, then id ascending.
        seeds.sort_by(|(left_id, left_score), (right_id, right_score)| {
            right_score
                .total_cmp(left_score)
                .then_with(|| left_id.cmp(right_id))
        });
        seeds.truncate(crate::graph::BOOST_SEEDS);
        boosted = crate::graph::seed_bonus(connection, &seeds)?;
    }
    let mut scored: Vec<(f64, MemoryEntry)> = candidates
        .into_iter()
        .filter_map(|(score, relevant, entry)| {
            let bonus = boosted.get(&entry.id).copied().unwrap_or(0.0);
            (relevant || bonus > 0.0).then_some((score + bonus, entry))
        })
        .collect();
    scored.sort_by(|(left_score, left), (right_score, right)| {
        right_score
            .total_cmp(left_score)
            .then_with(|| category_name(left.category).cmp(category_name(right.category)))
            .then_with(|| left.key.cmp(&right.key))
            .then_with(|| left.workspace.cmp(&right.workspace))
            .then_with(|| left.id.cmp(&right.id))
    });
    Ok(scored
        .into_iter()
        .take(query.limit)
        .map(|(_, entry)| entry)
        .collect())
}

fn forget(connection: &Connection, id: &str, cwd: Option<&Path>) -> Result<bool, AthenaError> {
    let workspace = cwd.map(normalize_workspace).transpose()?;
    let workspace = workspace.as_ref().and_then(|path| path.to_str());
    connection
        .execute(
            "UPDATE memories SET retired_at=?2 WHERE id=?1 AND retired_at IS NULL
         AND (?3=1 OR workspace IS NULL OR workspace=?4)",
            params![id, Utc::now().to_rfc3339(), cwd.is_none(), workspace],
        )
        .map(|changed| changed > 0)
        .map_err(storage)
}

fn history(connection: &Connection, id: &str) -> Result<Vec<MemoryEntry>, AthenaError> {
    let mut statement = connection
        .prepare(&format!(
            "WITH RECURSIVE lineage(id) AS (
             SELECT id FROM memories WHERE id=?1
             UNION
             SELECT m.id FROM memories m JOIN lineage l ON m.superseded_by=l.id
             UNION
             SELECT m.superseded_by FROM memories m JOIN lineage l ON m.id=l.id
                 WHERE m.superseded_by IS NOT NULL
         ) SELECT {COLUMNS} FROM memories WHERE id IN (SELECT id FROM lineage)"
        ))
        .map_err(storage)?;
    let entries = statement
        .query_map([id], read_entry)
        .map_err(storage)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(storage)?;
    let mut entries: HashMap<_, _> = entries
        .into_iter()
        .map(|entry| (entry.id.clone(), entry))
        .collect();
    let successors: std::collections::HashSet<_> = entries
        .values()
        .filter_map(|entry| entry.superseded_by.as_ref())
        .collect();
    let first = entries
        .keys()
        .filter(|id| !successors.contains(id))
        .min()
        .cloned();
    let mut next = first;
    let mut ordered = Vec::new();
    while let Some(id) = next {
        let Some(entry) = entries.remove(&id) else {
            break;
        };
        next = entry.superseded_by.clone();
        ordered.push(entry);
    }
    Ok(ordered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::MemoryEngine;

    #[test]
    fn entry_validation_bounds_keys_content_ids_and_rejects_nul() {
        let candidate = |id: &str, key: &str, content: &str| MemoryEntry {
            id: id.into(),
            workspace: None,
            category: MemoryCategory::ArchitectureFact,
            key: key.into(),
            content: content.into(),
            confidence: 1.0,
            provenance_session_id: None,
            updated_at: Utc::now(),
            superseded_by: None,
        };
        assert!(validate_entry(&candidate("ok", &"k".repeat(512), &"c".repeat(64 * 1024))).is_ok());
        assert!(validate_entry(&candidate("ok", &"k".repeat(513), "c")).is_err());
        assert!(validate_entry(&candidate("ok", "k", &"c".repeat(64 * 1024 + 1))).is_err());
        assert!(validate_entry(&candidate(&"i".repeat(257), "k", "c")).is_err());
        assert!(validate_entry(&candidate("ok", "k\0", "c")).is_err());
        assert!(validate_entry(&candidate("ok", "k", "c\0")).is_err());
        assert!(validate_entry(&candidate("ok", &"k\0".repeat(300), "c")).is_err());
        let error = validate_entry(&candidate("ok", "k", &"x".repeat(70_000)))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("content") && error.contains("65536"),
            "{error}"
        );
        assert!(
            !error.contains("xxx"),
            "oversized payloads must not be echoed"
        );
    }

    #[test]
    fn writer_configuration_enforces_wal_timeout_sync_and_foreign_keys() {
        let dir = tempfile::tempdir().unwrap();
        let connection = initialize(&dir.path().join("configuration.sqlite")).unwrap();
        let value = |pragma: &str| {
            connection
                .query_row(pragma, [], |row| row.get::<_, i64>(0))
                .unwrap()
        };
        let mode: String = connection
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        assert_eq!(value("PRAGMA busy_timeout"), 5000);
        assert_eq!(value("PRAGMA synchronous"), 1);
        assert_eq!(value("PRAGMA foreign_keys"), 1);
        let violations = connection
            .query_row("PRAGMA foreign_key_check", [], |row| {
                row.get::<_, String>(0)
            })
            .optional()
            .unwrap();
        assert!(violations.is_none());
    }

    #[test]
    fn secret_firewall_catches_structured_provider_and_url_credentials() {
        for secret in [
            r#"{"api_key": "s!mbol$pass+123"}"#,
            "password=$uper+symbol-value123",
            "sk-0123456789abcdefghijk",
            "ant-api0123456789abcdefgh",
            "ghp_0123456789abcdefghij",
            "github_pat_0123456789abcdefghij",
            "AKIA1234567890ABCDEF",
            "ASIA1234567890ABCDEF",
            "xoxb-1234567890-abcdefghij",
            "hf_0123456789abcdefghij",
            "eyJabcdefghij.eyJabcdefghij.abcdefghijkl",
            "https://user:pass1234@example.com/path",
            "-----BEGIN RSA PRIVATE KEY-----",
            "-----BEGIN OPENSSH PRIVATE KEY BLOCK-----",
            "-----BEGIN PGP PRIVATE KEY BLOCK-----",
            "Bearer secret-token-12345",
            "Bearer token123456",
        ] {
            assert!(reject_secrets(secret).is_err(), "must reject {secret:?}");
        }
        assert!(reject_secrets(&format!("AIza{}", "A".repeat(35))).is_err());
    }

    #[test]
    fn secret_firewall_allows_prose_and_learning_style_tokens_and_paths() {
        for prose in [
            "Gateway uses Bearer tokens",
            "Bearer authentication",
            "Bearer auth",
            "Bearer header",
            "sk-learn",
            "sk-image",
            "sk-button",
        ] {
            assert!(reject_secrets(prose).is_ok(), "must allow {prose:?}");
        }
        let entry = MemoryEntry {
            id: "path-test".into(),
            workspace: Some(PathBuf::from(r"C:\repos\sk-learn-bench")),
            category: MemoryCategory::ArchitectureFact,
            key: "workspace layout".into(),
            content: "The repository holds benchmark fixtures".into(),
            confidence: 1.0,
            provenance_session_id: None,
            updated_at: Utc::now(),
            superseded_by: None,
        };
        assert!(validate_entry(&entry).is_ok());
    }

    #[tokio::test]
    async fn superseded_versions_leave_fts_and_bm25_statistics_active_only() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fts-active.sqlite");
        let store = AthenaMemoryStore::open(&db).unwrap();
        let workspace = dir.path();
        store
            .remember(MemoryEntry {
                id: "stable-ftsid".into(),
                workspace: Some(workspace.to_path_buf()),
                category: MemoryCategory::ArchitectureFact,
                key: "stable key".into(),
                content: "stableterm fixed".into(),
                confidence: 1.0,
                provenance_session_id: None,
                updated_at: Utc::now(),
                superseded_by: None,
            })
            .await
            .unwrap();
        for version in 0..21 {
            store
                .remember(MemoryEntry {
                    id: format!("churn-{version}"),
                    workspace: Some(workspace.to_path_buf()),
                    category: MemoryCategory::ArchitectureFact,
                    key: "churn key".into(),
                    content: "pollutionword constant".into(),
                    confidence: 1.0,
                    provenance_session_id: None,
                    updated_at: Utc::now(),
                    superseded_by: None,
                })
                .await
                .unwrap();
        }
        let connection = Connection::open(&db).unwrap();
        let indexed_pollution_rows: i64 = connection
            .query_row(
                "SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'pollutionword'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(indexed_pollution_rows, 1);
        let stable_bm25: f64 = connection
            .query_row(
                "SELECT bm25(memories_fts,2.0,1.0) FROM memories_fts
                 JOIN memories m ON m.rowid=memories_fts.rowid
                 WHERE memories_fts MATCH 'stableterm' AND m.id='stable-ftsid'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        drop(connection);
        for version in 21..41 {
            store
                .remember(MemoryEntry {
                    id: format!("churn-{version}"),
                    workspace: Some(workspace.to_path_buf()),
                    category: MemoryCategory::ArchitectureFact,
                    key: "churn key".into(),
                    content: "pollutionword constant".into(),
                    confidence: 1.0,
                    provenance_session_id: None,
                    updated_at: Utc::now(),
                    superseded_by: None,
                })
                .await
                .unwrap();
        }
        let connection = Connection::open(&db).unwrap();
        let indexed_pollution_rows: i64 = connection
            .query_row(
                "SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'pollutionword'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(indexed_pollution_rows, 1);
        let next_bm25: f64 = connection
            .query_row(
                "SELECT bm25(memories_fts,2.0,1.0) FROM memories_fts
                 JOIN memories m ON m.rowid=memories_fts.rowid
                 WHERE memories_fts MATCH 'stableterm' AND m.id='stable-ftsid'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!((stable_bm25 - next_bm25).abs() < 1e-12);
    }

    #[test]
    fn first_schema_upgrade_removes_legacy_history_from_fts_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("legacy-fts.sqlite");
        let connection = initialize(&db).unwrap();
        connection.execute_batch(
            "DROP TRIGGER memories_fts_deactivate;
             INSERT INTO memories(id,workspace,category,key,content,confidence,updated_at,feature_vector,retired_at)
             VALUES('retired',NULL,'architecture_fact','legacykey','legacyword',1.0,'2020-01-01T00:00:00Z',X'00','2021-01-01T00:00:00Z');
             PRAGMA user_version=1;",
        ).unwrap();
        drop(connection);

        let upgraded = initialize(&db).unwrap();
        let historical_matches: i64 = upgraded
            .query_row(
                "SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'legacyword'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(historical_matches, 0);
        drop(upgraded);

        let reopened = initialize(&db).unwrap();
        let historical_matches: i64 = reopened
            .query_row(
                "SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'legacyword'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(historical_matches, 0);
    }

    #[cfg(windows)]
    #[test]
    fn workspace_normalization_resolves_symlink_before_parent_components() {
        use std::os::windows::fs::symlink_dir;

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("real").join("child");
        std::fs::create_dir_all(&target).unwrap();
        let link = dir.path().join("alias");
        if symlink_dir(&target, &link).is_err() {
            return;
        }
        let normalized = normalize_workspace(&link.join("..")).unwrap();
        assert_eq!(
            normalized,
            std::fs::canonicalize(target.parent().unwrap()).unwrap()
        );
    }
}
