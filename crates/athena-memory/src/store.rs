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

enum Command {
    Remember(MemoryEntry, Reply<String>),
    Import(Vec<MemoryEntry>, Reply<()>),
    Recall(MemoryQuery, Reply<Vec<MemoryEntry>>),
    Active(PathBuf, Reply<Vec<MemoryEntry>>),
    Forget(String, Option<PathBuf>, Reply<bool>),
    History(String, Reply<Vec<MemoryEntry>>),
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

fn storage(error: impl std::fmt::Display) -> AthenaError {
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
    let mut registry = ACTORS
        .get_or_init(Registry::default)
        .lock()
        .map_err(storage)?;
    registry.retain(|_, registered| {
        registered.actor.strong_count() > 0 || !registered.completion.is_done()
    });
    if !memory {
        if let Some(registered) = registry.get(&path) {
            if let Some(actor) = registered.actor.upgrade() {
                return Ok(actor);
            }
            // A Weak handle expires before Actor::drop finishes. Wait for the
            // prior connection to close before opening a replacement worker.
            registered.completion.wait()?;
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
                                let _ = reply.send(import(&mut connection, entries));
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
                            Command::Forget(id, workspace, reply) => {
                                let _ = reply.send(forget(&connection, &id, workspace.as_deref()));
                            }
                            Command::History(id, reply) => {
                                let _ = reply.send(history(&connection, &id));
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
    async fn request<T>(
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

    pub(crate) async fn active_entries(&self, cwd: &Path) -> Result<Vec<MemoryEntry>, AthenaError> {
        self.request(|reply| Command::Active(cwd.to_path_buf(), reply))
            .await
    }

    pub(crate) async fn import_entries(
        &self,
        entries: Vec<MemoryEntry>,
    ) -> Result<(), AthenaError> {
        self.request(|reply| Command::Import(entries, reply)).await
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

fn initialize(path: &Path) -> Result<Connection, AthenaError> {
    if path != Path::new(":memory:") {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let connection = Connection::open(path).map_err(storage)?;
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
         PRAGMA user_version=1;",
        )
        .map_err(storage)?;
    Ok(connection)
}

pub(crate) fn normalize_workspace(path: &Path) -> Result<PathBuf, AthenaError> {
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
    }
    // Canonicalize the longest existing ancestor too, so a not-yet-created
    // workspace/db beneath a symlink has the same identity once it exists.
    let mut ancestor = normalized.as_path();
    let mut suffix = Vec::new();
    loop {
        match std::fs::canonicalize(ancestor) {
            Ok(mut canonical) => {
                for part in suffix.iter().rev() {
                    canonical.push(part);
                }
                normalized = canonical;
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if let (Some(name), Some(parent)) = (ancestor.file_name(), ancestor.parent()) {
                    suffix.push(name.to_os_string());
                    ancestor = parent;
                } else {
                    break;
                }
            }
            Err(error) => return Err(error.into()),
        }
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
    static SECRETS: OnceLock<Regex> = OnceLock::new();
    let regex = SECRETS.get_or_init(|| Regex::new(
        r#"(?ix)(?:\bsk-[a-z0-9_-]+|\bant-api[a-z0-9_-]*|\bbearer\s+[a-z0-9._~+/-]+=*|\b(?:api[_-]?key|access[_-]?token|secret|password)\s*[=:]\s*["']?[a-z0-9_./+~-]{8,}|-----BEGIN\s+(?:RSA\s+|EC\s+|OPENSSH\s+)?PRIVATE\s+KEY-----)"#
    ).expect("static secret pattern must compile"));
    if regex.is_match(text) {
        // Never include the rejected value in an error or tracing event.
        Err(storage(
            "memory rejected: content resembles a credential or secret",
        ))
    } else {
        Ok(())
    }
}

pub(crate) fn validate_entry(entry: &MemoryEntry) -> Result<(), AthenaError> {
    if entry.key.trim().is_empty() || entry.content.trim().is_empty() {
        return Err(storage("memory key and content must not be empty"));
    }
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
        reject_secrets(session)?;
    }
    if let Some(workspace) = &entry.workspace {
        reject_secrets(&workspace.to_string_lossy())?;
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

const COLUMNS: &str = "id, workspace, category, key, content, confidence, provenance_session_id, updated_at, superseded_by";

fn read_entry(row: &Row<'_>) -> rusqlite::Result<MemoryEntry> {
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
        if idempotent && previous == *entry {
            return Ok(());
        }
        return Err(storage(
            "memory id already exists with immutable audit history",
        ));
    }
    let workspace = entry.workspace.as_ref().and_then(|path| path.to_str());
    // FK is deferred until COMMIT. Updating before insertion also satisfies the
    // unique active-key index; readers only ever see the committed replacement.
    tx.execute(
        "UPDATE memories SET superseded_by=?1
         WHERE workspace IS ?2 AND category=?3 AND key=?4
           AND superseded_by IS NULL AND retired_at IS NULL",
        params![
            entry.id,
            workspace,
            category_name(entry.category),
            entry.key
        ],
    )
    .map_err(storage)?;
    let features = FeatureVector::from_text(&format!("{} {}", entry.key, entry.content)).encode();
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

fn import(connection: &mut Connection, entries: Vec<MemoryEntry>) -> Result<(), AthenaError> {
    let entries = entries
        .into_iter()
        .map(prepare_entry)
        .collect::<Result<Vec<_>, _>>()?;
    let tx = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(storage)?;
    for entry in entries {
        insert_entry(&tx, &entry, true)?;
    }
    tx.commit().map_err(storage)
}

fn active(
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
        let features = FeatureVector::decode(&bytes)
            .ok_or_else(|| storage("invalid stored feature vector"))?;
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
    let mut scored = Vec::new();
    for (entry, features) in rows {
        let cosine = vector.cosine(&features).max(0.0);
        let bm25 = lexical.get(&entry.id).copied().unwrap_or(0.0);
        if !browsing && bm25 == 0.0 && cosine < 0.12 {
            continue;
        }
        let decay = decayed_confidence(entry.confidence, entry.updated_at, now);
        let score = if browsing {
            decay
        } else {
            0.50 * bm25 + 0.40 * cosine + 0.10 * decay
        };
        scored.push((score, entry));
    }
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
}
