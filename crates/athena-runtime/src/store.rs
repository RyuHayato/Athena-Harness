//! Single-writer SQLite event store.
use athena_contract::{
    AthenaError, ContentBlock, ConversationTurn, HarnessEvent, ModelTarget, SandboxMode,
    SessionSummary, TurnRole,
};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::{
    path::{Path, PathBuf},
    sync::mpsc as std_mpsc,
    thread,
};
use tokio::sync::oneshot;
use uuid::Uuid;

pub(crate) type ClarificationOp = Box<dyn FnOnce(&Connection) -> Result<serde_json::Value, AthenaError> + Send>;
type Reply<T> = oneshot::Sender<Result<T, AthenaError>>;
enum Command {
    Clarification(ClarificationOp, Reply<serde_json::Value>),
    TurnFenced(String, ConversationTurn, String, Reply<()>),
    DispatchFenced(CallJournalDispatch, String, Reply<()>),
    CompletionFenced(CallJournalCompletion, String, Reply<()>),
    Create(String, PathBuf, String, Reply<()>),
    Turn(String, ConversationTurn, Reply<()>),
    Event(HarnessEvent, Reply<()>),
    Turns(String, Reply<Vec<ConversationTurn>>),
    Undo(String, Reply<Option<String>>),
    UndoPrompt(String, Reply<Option<String>>),
    Fork(String, String, Reply<String>),
    Search(String, usize, Reply<Vec<SessionSummary>>),
    Export(String, Reply<String>),
    Details(String, Reply<Option<(PathBuf, String)>>),
    Policy(String, Reply<SessionPolicy>),
    SetPolicy(String, SessionPolicy, Reply<()>),
    Checkpoints(String, Reply<Vec<(String, String)>>),
    CheckpointRecords(String, Reply<Vec<CheckpointEvent>>),
    RestoreToTurn(String, String, Reply<()>),
    #[cfg(test)]
    Recall(
        String,
        Option<String>,
        usize,
        Reply<Vec<(SessionSummary, String)>>,
    ),
    ScopedRecall(String, PathBuf, String, Option<String>, Option<String>, usize, Reply<Vec<RecallHit>>),
    ValidateRecallCaller(String, PathBuf, Reply<()>),
    ValidateRecallContext(String, PathBuf, Option<PathBuf>, Reply<()>),
    AuthorizeChild(String, String, Reply<()>),
    JournalIntent(CallJournalIntent, Reply<()>),
    JournalDispatch(CallJournalDispatch, Reply<()>),
    JournalCompletion(CallJournalCompletion, Reply<()>),
    JournalForTurn(String, String, Reply<Vec<CallJournalEntry>>),
    RecoverTurn(String, String, ConversationTurn, Reply<Vec<ConversationTurn>>),
    CompletedEvidence(String, Reply<Vec<CompletedCallEvidence>>),
}

pub(crate) struct RecallHit {
    pub summary: SessionSummary,
    pub excerpt: String,
    pub turn_ids: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct CallJournalIntent {
    pub session_id: String,
    pub turn_id: String,
    pub call_id: String,
    pub tool_name: String,
    pub requested_args: serde_json::Value,
}

#[derive(Clone, Debug)]
pub(crate) struct CallJournalDispatch {
    pub session_id: String,
    pub turn_id: String,
    pub call_id: String,
    pub effective_args: serde_json::Value,
}

#[derive(Clone, Debug)]
pub(crate) struct CallJournalCompletion {
    pub session_id: String,
    pub turn_id: String,
    pub call_id: String,
    pub output: athena_contract::ToolOutput,
    pub execution_status: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct CallJournalEntry {
    pub call_id: String,
    pub tool_name: String,
    pub requested_args: serde_json::Value,
    pub effective_args: Option<serde_json::Value>,
    pub state: String,
    pub output: Option<athena_contract::ToolOutput>,
    pub execution_status: Option<String>,
}

/// Durable execution receipts correlated with actual calls on the active branch.
/// Supplied conversation text alone cannot create these records.
#[derive(Clone, Debug, Serialize)]
pub struct CompletedCallEvidence {
    pub session_id: String,
    pub assistant_turn_id: String,
    pub call_id: String,
    pub tool_name: String,
    pub requested_args: serde_json::Value,
    pub effective_args: serde_json::Value,
    pub output: athena_contract::ToolOutput,
}

/// A persisted `CheckpointCreated` event with its original event timestamp.
#[derive(Clone, Debug)]
pub(crate) struct CheckpointEvent {
    pub turn_id: String,
    pub shadow_commit_sha: String,
    pub timestamp: DateTime<Utc>,
}

#[derive(Clone)]
pub(crate) struct SessionPolicy {
    pub execution: Option<crate::execution::SessionExecutionDescriptor>,
    pub research_mode: bool,
    pub read_only: bool,
    pub worktree_path: Option<PathBuf>,
    pub target: Option<ModelTarget>,
    pub sandbox_mode: SandboxMode,
    pub verification_enabled: bool,
    pub swarm_depth: usize,
    pub approval_policy: athena_contract::ApprovalPolicy,
    pub max_steps: Option<usize>,
}
impl Default for SessionPolicy {
    fn default() -> Self {
        Self {
            execution: None,
            research_mode: false,
            read_only: false,
            worktree_path: None,
            target: None,
            sandbox_mode: SandboxMode::Restricted,
            verification_enabled: true,
            swarm_depth: 0,
            approval_policy: athena_contract::ApprovalPolicy::Interactive,
            max_steps: None,
        }
    }
}

/// Clones share one writer. The last clone closes the mailbox and joins the
/// writer thread, so its SQLite connection (and the WAL/SHM handles Windows
/// keeps locked) is released before `drop` returns. Ordinary clones never block.
#[derive(Clone)]
pub struct EventStore {
    writer: std::sync::Arc<WriterHandle>,
    pub(crate) db_path: std::sync::Arc<PathBuf>,
}
struct WriterHandle {
    tx: Option<std_mpsc::Sender<Command>>,
    worker: Option<thread::JoinHandle<()>>,
}
impl Drop for WriterHandle {
    fn drop(&mut self) {
        // Closing the channel ends `rx.recv()` after already-queued commands.
        self.tx.take();
        if let Some(worker) = self.worker.take() {
            // A writer-thread-owned clone must not join itself (that would
            // deadlock); its connection closes when the thread returns.
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}
impl EventStore {
    /// Open/configure SQLite synchronously, then hand ownership to one writer thread.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, AthenaError> {
        let path = if path.as_ref().is_absolute() { path.as_ref().to_path_buf() } else { std::env::current_dir()?.join(path) };
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(&path).map_err(storage)?;
        configure(&conn)?;
        let (tx, rx) = std_mpsc::channel::<Command>();
        let worker = thread::Builder::new()
            .name("athena-sqlite-writer".into())
            .spawn(move || {
                // `conn` is owned by this closure and closed when the mailbox
                // closes, before the joined thread finishes.
                while let Ok(cmd) = rx.recv() {
                    match cmd {
                        Command::Clarification(f,r) => respond(r,f(&conn)),
                        Command::TurnFenced(id,t,token,r) => respond(r,append_turn_checked(&conn,&id,&t,None,Some(&token)).map(|_|())),
                        Command::DispatchFenced(record,token,r) => respond(r,journal_dispatch_fenced(&conn,&record,Some(&token))),
                        Command::Create(id, cwd, title, r) => {
                            respond(r, create(&conn, &id, &cwd, &title))
                        }
                        Command::Turn(id, t, r) => respond(r, append_turn(&conn, &id, &t)),
                        Command::Event(e, r) => respond(r, append_event(&conn, &e)),
                        Command::Turns(id, r) => respond(r, load_turns(&conn, &id)),
                        Command::Undo(id, r) => respond(r, undo(&conn, &id)),
                        Command::UndoPrompt(id, r) => respond(r, undo_prompt(&conn, &id)),
                        Command::Fork(id, turn, r) => respond(r, fork(&conn, &id, &turn)),
                        Command::Search(q, n, r) => respond(r, search(&conn, &q, n)),
                        Command::Export(id, r) => respond(r, export(&conn, &id)),
                        Command::Details(id, r) => respond(r, session_details(&conn, &id)),
                        Command::Policy(id, r) => respond(r, session_policy(&conn, &id)),
                        Command::SetPolicy(id, policy, r) => {
                            respond(r, set_session_policy(&conn, &id, &policy))
                        }
                        Command::Checkpoints(id, r) => respond(r, checkpoints(&conn, &id)),
                        Command::CheckpointRecords(id, r) => {
                            respond(r, checkpoint_records(&conn, &id))
                        }
                        Command::RestoreToTurn(id, turn, r) => {
                            respond(r, restore_to_turn(&conn, &id, &turn))
                        }
                        #[cfg(test)]
                        Command::Recall(q, sid, n, r) => {
                            respond(r, recall(&conn, &q, sid.as_deref(), n))
                        }
                        Command::ScopedRecall(caller, cwd, q, sid, turn_id, n, r) => {
                            respond(r, scoped_recall(&conn, &caller, &cwd, &q, sid.as_deref(), turn_id.as_deref(), n))
                        }
                        Command::ValidateRecallCaller(id, cwd, r) => {
                            respond(r, validate_recall_caller(&conn, &id, &cwd))
                        }
                        Command::ValidateRecallContext(id, cwd, worktree, r) => {
                            respond(r, validate_recall_context(&conn, &id, &cwd, worktree.as_deref()))
                        }
                        Command::AuthorizeChild(parent, child, r) => {
                            respond(r, authorize_child(&conn, &parent, &child))
                        }
                        Command::JournalIntent(record, r) => {
                            respond(r, journal_intent(&conn, &record))
                        }
                        Command::JournalDispatch(record, r) => {
                            respond(r, journal_dispatch(&conn, &record))
                        }
                        Command::JournalCompletion(record, r) => {
                            respond(r, journal_completion(&conn, &record))
                        }
                        Command::CompletionFenced(record, token, r) => {
                            respond(r, journal_completion_fenced(&conn, &record, &token))
                        }
                        Command::JournalForTurn(session_id, turn_id, r) => {
                            respond(r, journal_for_turn(&conn, &session_id, &turn_id))
                        }
                        Command::RecoverTurn(session_id, head, turn, r) => {
                            respond(r, append_turn_if_current(&conn, &session_id, &turn, Some(&head))
                                .and_then(|_| active_turns(&conn, &session_id)))
                        }
                        Command::CompletedEvidence(session_id, r) => {
                            respond(r, completed_evidence(&conn, &session_id))
                        }
                    }
                }
            })
            .map_err(|e| AthenaError::Storage(e.to_string()))?;
        Ok(Self {
            writer: std::sync::Arc::new(WriterHandle { tx: Some(tx), worker: Some(worker) }),
            db_path: std::sync::Arc::new(path),
        })
    }
    async fn request<T>(&self, f: impl FnOnce(Reply<T>) -> Command) -> Result<T, AthenaError> {
        let (tx, rx) = oneshot::channel();
        self.writer
            .tx
            .as_ref()
            .ok_or_else(|| AthenaError::Storage("database writer stopped".into()))?
            .send(f(tx))
            .map_err(|_| AthenaError::Storage("database writer stopped".into()))?;
        rx.await
            .map_err(|_| AthenaError::Storage("database writer dropped response".into()))?
    }
    pub async fn create_session(
        &self,
        id: impl Into<String>,
        cwd: impl Into<PathBuf>,
        title: impl Into<String>,
    ) -> Result<(), AthenaError> {
        self.request(|r| Command::Create(id.into(), cwd.into(), title.into(), r))
            .await
    }
    pub async fn append_turn(
        &self,
        id: impl Into<String>,
        turn: ConversationTurn,
    ) -> Result<(), AthenaError> {
        self.request(|r| Command::Turn(id.into(), turn, r)).await
    }
    pub(crate) async fn clarification_op(&self,f:ClarificationOp)->Result<serde_json::Value,AthenaError>{
        self.request(|r|Command::Clarification(f,r)).await
    }
    pub(crate) async fn append_turn_fenced(&self,id:String,t:ConversationTurn,token:String)->Result<(),AthenaError>{
        self.request(|r|Command::TurnFenced(id,t,token,r)).await
    }
    pub(crate) async fn dispatch_fenced(&self,record:CallJournalDispatch,token:String)->Result<(),AthenaError>{
        self.request(|r|Command::DispatchFenced(record,token,r)).await
    }
    pub async fn append_event(&self, event: HarnessEvent) -> Result<(), AthenaError> {
        self.request(|r| Command::Event(event, r)).await
    }
    pub async fn turns(&self, id: impl Into<String>) -> Result<Vec<ConversationTurn>, AthenaError> {
        self.request(|r| Command::Turns(id.into(), r)).await
    }
    /// Repoint active head to its parent while preserving historical turns.
    pub async fn undo_last_turn(
        &self,
        id: impl Into<String>,
    ) -> Result<Option<String>, AthenaError> {
        self.request(|r| Command::Undo(id.into(), r)).await
    }
    /// Rewind the active chain to the parent of its most recent user prompt.
    pub async fn undo_prompt_turn(
        &self,
        id: impl Into<String>,
    ) -> Result<Option<String>, AthenaError> {
        self.request(|r| Command::UndoPrompt(id.into(), r)).await
    }
    /// Create a branch containing the ancestry up through the requested turn.
    pub async fn fork_session(
        &self,
        id: impl Into<String>,
        turn: impl Into<String>,
    ) -> Result<String, AthenaError> {
        self.request(|r| Command::Fork(id.into(), turn.into(), r))
            .await
    }
    pub async fn search_sessions(
        &self,
        q: impl Into<String>,
        limit: usize,
    ) -> Result<Vec<SessionSummary>, AthenaError> {
        self.request(|r| Command::Search(q.into(), limit, r)).await
    }
    /// JSONL event envelope export for trajectory consumers.
    pub async fn export_jsonl(&self, id: impl Into<String>) -> Result<String, AthenaError> {
        self.request(|r| Command::Export(id.into(), r)).await
    }
    pub async fn session_details(
        &self,
        id: impl Into<String>,
    ) -> Result<Option<(PathBuf, String)>, AthenaError> {
        self.request(|r| Command::Details(id.into(), r)).await
    }
    pub(crate) async fn session_policy(&self, id: &str) -> Result<SessionPolicy, AthenaError> {
        self.request(|r| Command::Policy(id.into(), r)).await
    }
    pub(crate) async fn set_session_policy(
        &self,
        id: &str,
        policy: SessionPolicy,
    ) -> Result<(), AthenaError> {
        self.request(|r| Command::SetPolicy(id.into(), policy, r))
            .await
    }
    pub(crate) async fn checkpoint_events(
        &self,
        id: &str,
    ) -> Result<Vec<(String, String)>, AthenaError> {
        self.request(|r| Command::Checkpoints(id.to_owned(), r))
            .await
    }
    /// Full checkpoint events including their original creation timestamps.
    pub(crate) async fn checkpoint_records(
        &self,
        id: &str,
    ) -> Result<Vec<CheckpointEvent>, AthenaError> {
        self.request(|r| Command::CheckpointRecords(id.to_owned(), r))
            .await
    }
    /// Rewind the active chain pointer back to an existing turn of this session.
    pub(crate) async fn restore_to_turn(
        &self,
        id: &str,
        turn_id: &str,
    ) -> Result<(), AthenaError> {
        self.request(|r| Command::RestoreToTurn(id.to_owned(), turn_id.to_owned(), r))
            .await
    }
    #[cfg(test)]
    pub(crate) async fn recall_sessions(
        &self,
        query: &str,
        session_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(SessionSummary, String)>, AthenaError> {
        self.request(|r| Command::Recall(query.to_owned(), session_id.map(str::to_owned), limit, r))
            .await
    }
    pub(crate) async fn scoped_recall_sessions(
        &self, caller: &str, cwd: &Path, query: &str, session_id: Option<&str>,
        turn_id: Option<&str>, limit: usize,
    ) -> Result<Vec<RecallHit>, AthenaError> {
        self.request(|r| Command::ScopedRecall(caller.into(), cwd.into(), query.into(),
            session_id.map(str::to_owned), turn_id.map(str::to_owned), limit, r)).await
    }
    pub(crate) async fn validate_recall_caller(&self, id: &str, cwd: &Path) -> Result<(), AthenaError> {
        self.request(|r| Command::ValidateRecallCaller(id.into(), cwd.into(), r)).await
    }
    pub(crate) async fn validate_recall_context(&self, id: &str, cwd: &Path, worktree: Option<&Path>) -> Result<(), AthenaError> {
        self.request(|r|Command::ValidateRecallContext(id.to_owned(),cwd.to_owned(),worktree.map(Path::to_owned),r)).await
    }
    pub(crate) async fn authorize_child(&self, parent: &str, child: &str) -> Result<(), AthenaError> {
        self.request(|r| Command::AuthorizeChild(parent.into(), child.into(), r)).await
    }
    pub(crate) async fn journal_intent(&self, record: CallJournalIntent) -> Result<(), AthenaError> {
        self.request(|r| Command::JournalIntent(record, r)).await
    }
    pub(crate) async fn journal_dispatch(&self, record: CallJournalDispatch) -> Result<(), AthenaError> {
        self.request(|r| Command::JournalDispatch(record, r)).await
    }
    pub(crate) async fn journal_completion(&self, record: CallJournalCompletion) -> Result<(), AthenaError> {
        self.request(|r| Command::JournalCompletion(record, r)).await
    }
    pub(crate) async fn completion_fenced(&self, record: CallJournalCompletion, token:String) -> Result<(), AthenaError> {
        self.request(|r| Command::CompletionFenced(record, token, r)).await
    }
    pub(crate) async fn journal_for_turn(&self, session_id: &str, turn_id: &str) -> Result<Vec<CallJournalEntry>, AthenaError> {
        self.request(|r| Command::JournalForTurn(session_id.to_owned(), turn_id.to_owned(), r)).await
    }
    /// Append a recovery receipt only while the inspected branch remains active.
    /// The returned chain is authoritative even if another client won the race.
    pub(crate) async fn recover_turn(&self, session_id: &str, head: &str, turn: ConversationTurn) -> Result<Vec<ConversationTurn>, AthenaError> {
        self.request(|r| Command::RecoverTurn(session_id.to_owned(), head.to_owned(), turn, r)).await
    }
    pub async fn completed_call_evidence(&self, session_id: &str) -> Result<Vec<CompletedCallEvidence>, AthenaError> {
        self.request(|r| Command::CompletedEvidence(session_id.to_owned(), r)).await
    }
}
fn respond<T>(r: Reply<T>, v: Result<T, AthenaError>) {
    let _ = r.send(v);
}
fn storage(e: rusqlite::Error) -> AthenaError {
    AthenaError::Storage(e.to_string())
}
fn configure(c: &Connection) -> Result<(), AthenaError> {
    crate::clarification::configure(c)?;
    c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY,cwd TEXT NOT NULL,title TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,active_turn_id TEXT);
CREATE TABLE IF NOT EXISTS turns(session_id TEXT NOT NULL,id TEXT NOT NULL,parent_id TEXT,data TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(session_id,id),FOREIGN KEY(session_id) REFERENCES sessions(id));
CREATE INDEX IF NOT EXISTS turns_parent_idx ON turns(session_id,parent_id);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,kind TEXT NOT NULL,data TEXT NOT NULL,created_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS events_session_idx ON events(session_id,seq);
CREATE INDEX IF NOT EXISTS events_kind_seq_idx ON events(kind,seq DESC);
CREATE TABLE IF NOT EXISTS session_policies(session_id TEXT PRIMARY KEY,read_only INTEGER NOT NULL,worktree_path TEXT,target_json TEXT,sandbox_mode TEXT NOT NULL DEFAULT 'restricted',verification_enabled INTEGER NOT NULL DEFAULT 1,swarm_depth INTEGER NOT NULL DEFAULT 0,approval_policy TEXT NOT NULL DEFAULT 'interactive',max_steps INTEGER,FOREIGN KEY(session_id) REFERENCES sessions(id));
CREATE TABLE IF NOT EXISTS session_recall_scopes(session_id TEXT PRIMARY KEY,workspace TEXT NOT NULL,FOREIGN KEY(session_id) REFERENCES sessions(id));
CREATE TABLE IF NOT EXISTS session_relationships(parent_id TEXT NOT NULL,child_id TEXT NOT NULL,PRIMARY KEY(parent_id,child_id),FOREIGN KEY(parent_id) REFERENCES sessions(id),FOREIGN KEY(child_id) REFERENCES sessions(id));
CREATE INDEX IF NOT EXISTS session_relationships_child_idx ON session_relationships(child_id);
CREATE TABLE IF NOT EXISTS call_journal(session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,tool_name TEXT NOT NULL,requested_args TEXT NOT NULL,effective_args TEXT,state TEXT NOT NULL,output_json TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,PRIMARY KEY(session_id,turn_id,call_id),FOREIGN KEY(session_id) REFERENCES sessions(id));
CREATE INDEX IF NOT EXISTS call_journal_turn_idx ON call_journal(session_id,turn_id);
CREATE VIRTUAL TABLE IF NOT EXISTS sessions_fts USING fts5(session_id UNINDEXED,title,cwd,content);").map_err(storage)?;
    // Existing databases predate the policy columns. SQLite reports duplicate
    // column errors for already-upgraded installations, which are harmless.
    for (column, definition) in [
        ("target_json", "TEXT"),
        ("sandbox_mode", "TEXT NOT NULL DEFAULT 'restricted'"),
        ("verification_enabled", "INTEGER NOT NULL DEFAULT 1"),
        ("swarm_depth", "INTEGER NOT NULL DEFAULT 0"),
        ("approval_policy", "TEXT NOT NULL DEFAULT 'interactive'"),
        ("max_steps", "INTEGER"),
        ("research_mode", "INTEGER NOT NULL DEFAULT 0"),
        ("execution_json", "TEXT"),
    ] {
        let sql = format!("ALTER TABLE session_policies ADD COLUMN {column} {definition}");
        if let Err(error) = c.execute(&sql, []) {
            if !error
                .to_string()
                .to_ascii_lowercase()
                .contains("duplicate column")
            {
                return Err(storage(error));
            }
        }
    }
    if let Err(error) = c.execute(
        "ALTER TABLE call_journal ADD COLUMN execution_status TEXT", [],
    ) {
        if !error.to_string().to_ascii_lowercase().contains("duplicate column") {
            return Err(storage(error));
        }
    }
    let mut st = c.prepare("SELECT id FROM sessions").map_err(storage)?;
    let ids = st
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(storage)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(storage)?;
    drop(st);
    for id in ids {
        if let Some((cwd, _)) = session_details(c, &id)? {
            record_recall_workspace(c, &id, &cwd)?;
        }
        reindex_active(c, &id)?;
    }
    Ok(())
}
fn now() -> String {
    Utc::now().to_rfc3339()
}
fn create(c: &Connection, id: &str, cwd: &Path, title: &str) -> Result<(), AthenaError> {
    let ts = now();
    c.execute("INSERT INTO sessions(id,cwd,title,created_at,updated_at) VALUES(?1,?2,?3,?4,?4) ON CONFLICT(id) DO UPDATE SET cwd=excluded.cwd,title=excluded.title,updated_at=excluded.updated_at",params![id,cwd.to_string_lossy(),title,ts]).map_err(storage)?;
    record_recall_workspace(c, id, cwd)?;
    index_session(c, id, title, &cwd.to_string_lossy(), "")
}
fn ensure(c: &Connection, id: &str) -> Result<(), AthenaError> {
    let inserted=c.execute("INSERT OR IGNORE INTO sessions(id,cwd,title,created_at,updated_at) VALUES(?1,'','Untitled',?2,?2)",params![id,now()]).map_err(storage)?;
    if inserted > 0 {
        index_session(c, id, "Untitled", "", "")?;
    }
    Ok(())
}
fn index_session(
    c: &Connection,
    id: &str,
    title: &str,
    cwd: &str,
    content: &str,
) -> Result<(), AthenaError> {
    c.execute("DELETE FROM sessions_fts WHERE session_id=?1", [id])
        .map_err(storage)?;
    c.execute(
        "INSERT INTO sessions_fts(session_id,title,cwd,content) VALUES(?1,?2,?3,?4)",
        params![id, title, cwd, content],
    )
    .map_err(storage)?;
    Ok(())
}
fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let out: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        let keep = max_chars.saturating_sub(1);
        format!("{}.", text.chars().take(keep).collect::<String>())
    } else {
        out
    }
}
fn active_turns(c: &Connection, sid: &str) -> Result<Vec<ConversationTurn>, AthenaError> {
    let mut s = c.prepare("WITH RECURSIVE ancestry(id,parent_id,depth) AS (SELECT id,parent_id,0 FROM turns WHERE session_id=?1 AND id=(SELECT active_turn_id FROM sessions WHERE id=?1) UNION ALL SELECT t.id,t.parent_id,a.depth+1 FROM turns t JOIN ancestry a ON t.id=a.parent_id WHERE t.session_id=?1) SELECT t.data FROM turns t JOIN ancestry a ON t.id=a.id WHERE t.session_id=?1 ORDER BY a.depth DESC").map_err(storage)?;
    let rows = s
        .query_map([sid], |r| r.get::<_, String>(0))
        .map_err(storage)?;
    rows.map(|r| serde_json::from_str(&r.map_err(storage)?).map_err(AthenaError::from))
        .collect()
}
fn reindex_active(c: &Connection, sid: &str) -> Result<(), AthenaError> {
    let (title, cwd): (String, String) = c
        .query_row("SELECT title,cwd FROM sessions WHERE id=?1", [sid], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map_err(storage)?;
    let turns = active_turns(c, sid)?;
    let content = turns
        .iter()
        .flat_map(|t| &t.blocks)
        .filter_map(|block| {
            if let ContentBlock::Text { text, .. } = block {
                Some(text.as_str())
            } else {
                None
            }
        })
        .collect::<Vec<_>>()
        .join(" ");
    index_session(c, sid, &title, &cwd, &content)
}
fn append_turn(c: &Connection, sid: &str, t: &ConversationTurn) -> Result<(), AthenaError> {
    append_turn_if_current(c, sid, t, None).map(|_| ())
}
fn append_turn_if_current(c: &Connection, sid: &str, t: &ConversationTurn, expected_head: Option<&str>) -> Result<bool, AthenaError> {
    append_turn_checked(c,sid,t,expected_head,None)
}
fn append_turn_checked(c: &Connection, sid: &str, t: &ConversationTurn, expected_head: Option<&str>, token:Option<&str>) -> Result<bool, AthenaError> {
    ensure(c, sid)?;
    let tx = c.unchecked_transaction().map_err(storage)?;
    tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1",[sid]).map_err(storage)?;
    if t.role==TurnRole::User { crate::clarification::check_user_admission(&tx,sid)?; }
    if let Some(token)=token { crate::clarification::validate_claim(&tx,sid,token)?; }
    if let Some(head) = expected_head {
        // Start with a conditional write rather than a read: independent cold
        // resumes serialize here without a deferred-transaction snapshot race.
        let changed = tx.execute(
            "UPDATE sessions SET active_turn_id=?3,updated_at=?4 WHERE id=?1 AND active_turn_id=?2",
            params![sid, head, t.id, now()],
        ).map_err(storage)?;
        if changed == 0 {
            return Ok(false);
        }
    }
    let data = serde_json::to_string(t)?;
    tx.execute("INSERT OR REPLACE INTO turns(session_id,id,parent_id,data,created_at) VALUES(?1,?2,?3,?4,?5)",params![sid,t.id,t.parent_id,data,t.created_at.to_rfc3339()]).map_err(storage)?;
    tx.execute(
        "UPDATE sessions SET active_turn_id=?2,updated_at=?3 WHERE id=?1",
        params![sid, t.id, now()],
    )
    .map_err(storage)?;
    let (mut title, cwd): (String, String) = tx
        .query_row("SELECT title,cwd FROM sessions WHERE id=?1", [sid], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map_err(storage)?;
    let active = active_turns(&tx, sid)?;
    if title == "New session" {
        if let Some(prompt) = active.iter().find_map(|t| {
            if t.role == TurnRole::User {
                t.blocks.iter().find_map(|block| match block {
                    ContentBlock::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
            } else {
                None
            }
        }) {
            title = truncate_chars(prompt.trim(), 80);
            tx.execute(
                "UPDATE sessions SET title=?2 WHERE id=?1",
                params![sid, title],
            )
            .map_err(storage)?;
        }
    }
    let content = active
        .iter()
        .flat_map(|t| &t.blocks)
        .filter_map(|block| {
            if let ContentBlock::Text { text, .. } = block {
                Some(text.as_str())
            } else {
                None
            }
        })
        .collect::<Vec<_>>()
        .join(" ");
    index_session(&tx, sid, &title, &cwd, &content)?;
    if let Some(token)=token {crate::clarification::advance_claim(&tx,sid,token,&t.id)?;}
    tx.commit().map_err(storage)?;
    Ok(true)
}
fn append_event(c: &Connection, e: &HarnessEvent) -> Result<(), AthenaError> {
    let (sid, kind) = match e {
        HarnessEvent::SessionStarted { session_id, .. } => (session_id.clone(), "session_started"),
        HarnessEvent::TurnAppended { session_id, .. } => (session_id.clone(), "turn_appended"),
        HarnessEvent::StreamDelta { session_id, .. } => (session_id.clone(), "stream_delta"),
        HarnessEvent::ToolStarted { session_id, .. } => (session_id.clone(), "tool_started"),
        HarnessEvent::ToolCompleted { session_id, .. } => (session_id.clone(), "tool_completed"),
        HarnessEvent::ApprovalQueued { request, .. } => {
            (request.session_id.clone(), "approval_queued")
        }
        HarnessEvent::ApprovalResolved { request_id, .. } => (
            approval_session_id(c, request_id)?.unwrap_or_default(),
            "approval_resolved",
        ),
        HarnessEvent::CheckpointCreated { session_id, .. } => {
            (session_id.clone(), "checkpoint_created")
        }
        HarnessEvent::VerificationFailed { session_id, .. } => {
            (session_id.clone(), "verification_failed")
        }
        HarnessEvent::Notice { session_id, .. } => (session_id.clone(), "notice"),
    };
    let ts = event_time(e);
    let data = serde_json::to_string(e)?;
    c.execute(
        "INSERT INTO events(session_id,kind,data,created_at) VALUES(?1,?2,?3,?4)",
        params![sid, kind, data, ts.to_rfc3339()],
    )
    .map_err(storage)?;
    if !sid.is_empty() {
        ensure(c, &sid)?;
        c.execute(
            "UPDATE sessions SET updated_at=?2 WHERE id=?1",
            params![sid, ts.to_rfc3339()],
        )
        .map_err(storage)?;
    }
    Ok(())
}
fn approval_session_id(c: &Connection, request_id: &str) -> Result<Option<String>, AthenaError> {
    let mut statement = c
        .prepare(
            "SELECT session_id,data FROM events WHERE kind='approval_queued' ORDER BY seq DESC",
        )
        .map_err(storage)?;
    let mut rows = statement.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let session_id: String = row.get(0).map_err(storage)?;
        let data: String = row.get(1).map_err(storage)?;
        if let HarnessEvent::ApprovalQueued { request, .. } = serde_json::from_str(&data)? {
            if request.id == request_id {
                return Ok(Some(session_id));
            }
        }
    }
    Ok(None)
}
fn event_time(e: &HarnessEvent) -> DateTime<Utc> {
    match e {
        HarnessEvent::SessionStarted { timestamp, .. }
        | HarnessEvent::TurnAppended { timestamp, .. }
        | HarnessEvent::StreamDelta { timestamp, .. }
        | HarnessEvent::ToolStarted { timestamp, .. }
        | HarnessEvent::ToolCompleted { timestamp, .. }
        | HarnessEvent::ApprovalQueued { timestamp, .. }
        | HarnessEvent::ApprovalResolved { timestamp, .. }
        | HarnessEvent::CheckpointCreated { timestamp, .. }
        | HarnessEvent::VerificationFailed { timestamp, .. }
        | HarnessEvent::Notice { timestamp, .. } => *timestamp,
    }
}
fn load_turns(c: &Connection, sid: &str) -> Result<Vec<ConversationTurn>, AthenaError> {
    active_turns(c, sid)
}
fn session_details(c: &Connection, id: &str) -> Result<Option<(PathBuf, String)>, AthenaError> {
    let row = c
        .query_row("SELECT cwd,title FROM sessions WHERE id=?1", [id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .optional()
        .map_err(storage)?;
    Ok(row.map(|(cwd, title)| (PathBuf::from(cwd), title)))
}
fn session_policy(c: &Connection, id: &str) -> Result<SessionPolicy, AthenaError> {
    let row = c.query_row(
        "SELECT read_only,worktree_path,target_json,sandbox_mode,verification_enabled,swarm_depth,approval_policy,max_steps,research_mode,execution_json FROM session_policies WHERE session_id=?1",
        [id],
        |r| {
            let target_json: Option<String> = r.get(2)?;
            let target = target_json.and_then(|s| serde_json::from_str(&s).ok());
            let sandbox = match r.get::<_, String>(3)?.as_str() {
                "bypass" => SandboxMode::Bypass,
                _ => SandboxMode::Restricted,
            };
            Ok((SessionPolicy {
                execution: None,
                research_mode: r.get(8)?,
                read_only: r.get(0)?,
                worktree_path: r.get::<_, Option<String>>(1)?.map(PathBuf::from),
                target,
                sandbox_mode: sandbox,
                verification_enabled: r.get::<_, bool>(4)?,
                swarm_depth: r.get::<_, usize>(5)?,
                approval_policy: match r.get::<_, String>(6)?.as_str() {
                    "auto_allow" => athena_contract::ApprovalPolicy::AutoAllow,
                    "deny_all" => athena_contract::ApprovalPolicy::DenyAll,
                    _ => athena_contract::ApprovalPolicy::Interactive,
                },
                max_steps: r.get::<_, Option<usize>>(7)?,
            }, r.get::<_, Option<String>>(9)?))
        },
    )
    .optional()
    .map_err(storage)?;
    match row {
        Some((mut policy, raw)) => { policy.execution = crate::execution::parse_descriptor(raw.as_deref())?; Ok(policy) }
        None => Ok(SessionPolicy::default()),
    }
}
fn set_session_policy(c: &Connection, id: &str, policy: &SessionPolicy) -> Result<(), AthenaError> {
    let target_json = policy
        .target
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let sandbox = match policy.sandbox_mode {
        SandboxMode::Restricted => "restricted",
        SandboxMode::Bypass => "bypass",
    };
    let approval = match policy.approval_policy {
        athena_contract::ApprovalPolicy::AutoAllow => "auto_allow",
        athena_contract::ApprovalPolicy::DenyAll => "deny_all",
        athena_contract::ApprovalPolicy::Interactive => "interactive",
    };
    let execution_json = policy.execution.as_ref().map(serde_json::to_string).transpose()?;
    c.execute("INSERT INTO session_policies(session_id,read_only,worktree_path,target_json,sandbox_mode,verification_enabled,swarm_depth,approval_policy,max_steps,research_mode,execution_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11) ON CONFLICT(session_id) DO UPDATE SET read_only=excluded.read_only,worktree_path=excluded.worktree_path,target_json=excluded.target_json,sandbox_mode=excluded.sandbox_mode,verification_enabled=excluded.verification_enabled,swarm_depth=excluded.swarm_depth,approval_policy=excluded.approval_policy,max_steps=excluded.max_steps,research_mode=excluded.research_mode,execution_json=excluded.execution_json",
        params![id, policy.read_only, policy.worktree_path.as_ref().map(|p| p.to_string_lossy().into_owned()), target_json, sandbox, policy.verification_enabled, policy.swarm_depth, approval, policy.max_steps, policy.research_mode, execution_json]).map_err(storage)?;
    Ok(())
}

fn journal_intent(c: &Connection, record: &CallJournalIntent) -> Result<(), AthenaError> {
    ensure(c, &record.session_id)?;
    let requested = serde_json::to_string(&record.requested_args)?;
    let ts = now();
    c.execute(
        "INSERT INTO call_journal(session_id,turn_id,call_id,tool_name,requested_args,effective_args,state,output_json,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,NULL,'intent',NULL,?6,?6) ON CONFLICT(session_id,turn_id,call_id) DO UPDATE SET tool_name=excluded.tool_name,requested_args=excluded.requested_args,updated_at=excluded.updated_at",
        params![record.session_id, record.turn_id, record.call_id, record.tool_name, requested, ts],
    ).map_err(storage)?;
    Ok(())
}

fn journal_dispatch(c: &Connection, record: &CallJournalDispatch) -> Result<(), AthenaError> {
    journal_dispatch_fenced(c,record,None)
}
fn journal_dispatch_fenced(c:&Connection,record:&CallJournalDispatch,token:Option<&str>)->Result<(),AthenaError>{
    let tx=c.unchecked_transaction().map_err(storage)?;
    tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1",[&record.session_id]).map_err(storage)?;
    if let Some(token)=token {crate::clarification::validate_claim(&tx,&record.session_id,token)?;}
    let c=&tx;
    let effective = serde_json::to_string(&record.effective_args)?;
    let ts = now();
    let changed = c.execute(
        "UPDATE call_journal SET effective_args=?4,state='dispatched',updated_at=?5 WHERE session_id=?1 AND turn_id=?2 AND call_id=?3 AND state='intent'",
        params![record.session_id, record.turn_id, record.call_id, effective, ts],
    ).map_err(storage)?;
    if changed != 1 {
        return Err(AthenaError::Storage("call dispatch has no recorded intent".into()));
    }
    tx.commit().map_err(storage)?;
    Ok(())
}

fn journal_completion(c: &Connection, record: &CallJournalCompletion) -> Result<(), AthenaError> {
    let output = serde_json::to_string(&record.output)?;
    let ts = now();
    let changed = c.execute(
        "UPDATE call_journal SET state='completed',output_json=?4,updated_at=?5,execution_status=?6 WHERE session_id=?1 AND turn_id=?2 AND call_id=?3",
        params![record.session_id, record.turn_id, record.call_id, output, ts, record.execution_status],
    ).map_err(storage)?;
    if changed != 1 {
        return Err(AthenaError::Storage("call completion has no recorded intent".into()));
    }
    Ok(())
}
fn journal_completion_fenced(c:&Connection,record:&CallJournalCompletion,token:&str)->Result<(),AthenaError>{
    let tx=c.unchecked_transaction().map_err(storage)?;
    tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1",[&record.session_id]).map_err(storage)?;
    crate::clarification::validate_claim(&tx,&record.session_id,token)?;
    journal_completion(&tx,record)?;
    tx.commit().map_err(storage)
}

fn journal_for_turn(c: &Connection, session_id: &str, turn_id: &str) -> Result<Vec<CallJournalEntry>, AthenaError> {
    let mut statement = c.prepare("SELECT call_id,tool_name,requested_args,effective_args,state,output_json,execution_status FROM call_journal WHERE session_id=?1 AND turn_id=?2 ORDER BY rowid").map_err(storage)?;
    let rows = statement.query_map(params![session_id, turn_id], |row| {
        let requested: String = row.get(2)?;
        let effective: Option<String> = row.get(3)?;
        let output: Option<String> = row.get(5)?;
        Ok(CallJournalEntry {
            call_id: row.get(0)?,
            tool_name: row.get(1)?,
            requested_args: serde_json::from_str(&requested).unwrap_or(serde_json::Value::Null),
            effective_args: effective.and_then(|value| serde_json::from_str(&value).ok()),
            state: row.get(4)?,
            output: output.and_then(|value| serde_json::from_str(&value).ok()),
            execution_status: row.get(6)?,
        })
    }).map_err(storage)?;
    rows.map(|row| row.map_err(storage)).collect()
}

fn completed_evidence(c: &Connection, session_id: &str) -> Result<Vec<CompletedCallEvidence>, AthenaError> {
    let tx = c.unchecked_transaction().map_err(storage)?;
    let mut evidence = Vec::new();
    for turn in active_turns(&tx, session_id)? {
        if turn.role != TurnRole::Assistant { continue; }
        for entry in journal_for_turn(&tx, session_id, &turn.id)? {
            if entry.state != "completed" || !turn.blocks.iter().any(|block| matches!(block,
                ContentBlock::ToolUse { id, name, args } if *id == entry.call_id && *name == entry.tool_name && *args == entry.requested_args
            )) { continue; }
            // Hook-denied/unavailable calls can complete without dispatch. They
            // are transcript results, never observed execution evidence.
            let (Some(effective_args), Some(output)) = (entry.effective_args, entry.output) else { continue };
            evidence.push(CompletedCallEvidence {
                session_id: session_id.to_owned(), assistant_turn_id: turn.id.clone(),
                call_id: entry.call_id, tool_name: entry.tool_name,
                requested_args: entry.requested_args, effective_args, output,
            });
        }
    }
    tx.commit().map_err(storage)?;
    Ok(evidence)
}
fn undo(c: &Connection, sid: &str) -> Result<Option<String>, AthenaError> {
    let tx=c.unchecked_transaction().map_err(storage)?;
    tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1",[sid]).map_err(storage)?;
    let c=&tx;
    let active: Option<String> = c
        .query_row(
            "SELECT active_turn_id FROM sessions WHERE id=?1",
            [sid],
            |r| r.get(0),
        )
        .optional()
        .map_err(storage)?
        .flatten();
    let Some(active) = active else {
        return Ok(None);
    };
    let parent: Option<String> = c
        .query_row(
            "SELECT parent_id FROM turns WHERE session_id=?1 AND id=?2",
            params![sid, active],
            |r| r.get(0),
        )
        .optional()
        .map_err(storage)?
        .flatten();
    crate::clarification::invalidate(c,sid)?;
    c.execute(
        "UPDATE sessions SET active_turn_id=?2,updated_at=?3 WHERE id=?1",
        params![sid, parent, now()],
    )
    .map_err(storage)?;
    reindex_active(c, sid)?;
    tx.commit().map_err(storage)?;
    Ok(parent)
}
fn undo_prompt(c: &Connection, sid: &str) -> Result<Option<String>, AthenaError> {
    let tx=c.unchecked_transaction().map_err(storage)?;
    tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1",[sid]).map_err(storage)?;
    let c=&tx;
    let active: Option<String> = c
        .query_row(
            "SELECT active_turn_id FROM sessions WHERE id=?1",
            [sid],
            |r| r.get(0),
        )
        .optional()
        .map_err(storage)?
        .flatten();
    if active.is_none() {
        return Err(AthenaError::Storage("no active turns to undo".into()));
    }
    let turns = active_turns(c, sid)?;
    if turns.is_empty() {
        return Err(AthenaError::Storage("no active turns to undo".into()));
    }
    let target_parent = turns
        .iter()
        .rev()
        .find(|t| t.role == TurnRole::User)
        .and_then(|t| t.parent_id.clone());
    // A non-empty active chain with no user turn is still rewindable; clear it.
    crate::clarification::invalidate(c,sid)?;
    c.execute(
        "UPDATE sessions SET active_turn_id=?2,updated_at=?3 WHERE id=?1",
        params![sid, target_parent, now()],
    )
    .map_err(storage)?;
    reindex_active(c, sid)?;
    tx.commit().map_err(storage)?;
    Ok(target_parent)
}
fn checkpoints(c: &Connection, sid: &str) -> Result<Vec<(String, String)>, AthenaError> {
    let mut st = c.prepare("SELECT data FROM events WHERE session_id=?1 AND kind='checkpoint_created' ORDER BY seq").map_err(storage)?;
    let rows = st
        .query_map([sid], |r| r.get::<_, String>(0))
        .map_err(storage)?;
    let mut out = Vec::new();
    for row in rows {
        let value: serde_json::Value = serde_json::from_str(&row.map_err(storage)?)?;
        if value.get("type").and_then(serde_json::Value::as_str) == Some("checkpoint_created") {
            let turn_id = value
                .get("turn_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let shadow_commit_sha = value
                .get("shadow_commit_sha")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            out.push((turn_id.to_owned(), shadow_commit_sha.to_owned()));
        }
    }
    Ok(out)
}
fn checkpoint_records(c: &Connection, sid: &str) -> Result<Vec<CheckpointEvent>, AthenaError> {
    let mut st = c.prepare("SELECT data,created_at FROM events WHERE session_id=?1 AND kind='checkpoint_created' ORDER BY seq").map_err(storage)?;
    let rows = st
        .query_map([sid], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .map_err(storage)?;
    let mut out = Vec::new();
    for row in rows {
        let (data, created_at) = row.map_err(storage)?;
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&data) else {
            continue;
        };
        if value.get("type").and_then(serde_json::Value::as_str) != Some("checkpoint_created") {
            continue;
        }
        let turn_id = value
            .get("turn_id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let shadow_commit_sha = value
            .get("shadow_commit_sha")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let timestamp = DateTime::parse_from_rfc3339(&created_at)
            .map_err(|e| AthenaError::Storage(e.to_string()))?
            .with_timezone(&Utc);
        out.push(CheckpointEvent {
            turn_id: turn_id.to_owned(),
            shadow_commit_sha: shadow_commit_sha.to_owned(),
            timestamp,
        });
    }
    Ok(out)
}

fn restore_to_turn(c: &Connection, sid: &str, turn_id: &str) -> Result<(), AthenaError> {
    let tx=c.unchecked_transaction().map_err(storage)?;
    tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1",[sid]).map_err(storage)?;
    let c=&tx;
    let exists: Option<String> = c
        .query_row(
            "SELECT id FROM turns WHERE session_id=?1 AND id=?2",
            params![sid, turn_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(storage)?;
    if exists.is_none() {
        return Err(AthenaError::Storage(format!(
            "unknown turn {turn_id} for session {sid}"
        )));
    }
    crate::clarification::invalidate(c,sid)?;
    c.execute(
        "UPDATE sessions SET active_turn_id=?2,updated_at=?3 WHERE id=?1",
        params![sid, turn_id, now()],
    )
    .map_err(storage)?;
    reindex_active(c, sid)?;
    tx.commit().map_err(storage)?;
    Ok(())
}
fn fork(c: &Connection, sid: &str, from: &str) -> Result<String, AthenaError> {
    let (cwd, title): (String, String) = c
        .query_row("SELECT cwd,title FROM sessions WHERE id=?1", [sid], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map_err(storage)?;
    let mut chain = Vec::new();
    let mut next = Some(from.to_owned());
    while let Some(id) = next {
        let data: Option<String> = c
            .query_row(
                "SELECT data FROM turns WHERE session_id=?1 AND id=?2",
                params![sid, id],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage)?;
        let t: ConversationTurn = serde_json::from_str(
            &data.ok_or_else(|| AthenaError::Storage(format!("turn {id} not found")))?,
        )?;
        next = t.parent_id.clone();
        chain.push(t);
    }
    chain.reverse();
    let ancestors: std::collections::HashSet<String> =
        chain.iter().map(|t| t.id.clone()).collect();
    // The whole branch — session row, policy copy, turn chain, and inherited
    // checkpoints — must land atomically so a failure never leaves a partial
    // fork behind. Turn inserts are inlined because `append_turn` opens its own
    // transaction, which cannot nest inside this one.
    let tx = c.unchecked_transaction().map_err(storage)?;
    tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1",[sid]).map_err(storage)?;
    crate::clarification::check_fork(&tx,sid,from)?;
    let branch = Uuid::new_v4().to_string();
    create(&tx, &branch, Path::new(&cwd), &title)?;
    set_session_policy(&tx, &branch, &session_policy(&tx, sid)?)?;
    authorize_child(&tx, sid, &branch)?;
    let mut parent = None;
    for mut t in chain {
        t.parent_id = parent.clone();
        parent = Some(t.id.clone());
        let data = serde_json::to_string(&t)?;
        tx.execute("INSERT OR REPLACE INTO turns(session_id,id,parent_id,data,created_at) VALUES(?1,?2,?3,?4,?5)",params![branch,t.id,t.parent_id,data,t.created_at.to_rfc3339()]).map_err(storage)?;
        tx.execute(
            "UPDATE sessions SET active_turn_id=?2,updated_at=?3 WHERE id=?1",
            params![branch, t.id, now()],
        )
        .map_err(storage)?;
    }
    copy_inherited_checkpoints(&tx, sid, &branch, &ancestors)?;
    reindex_active(&tx, &branch)?;
    tx.commit().map_err(storage)?;
    Ok(branch)
}

/// Re-attach the parent's `CheckpointCreated` events that belong to the forked
/// ancestry so a branch can still restore and undo pre-fork turns.
fn copy_inherited_checkpoints(
    c: &Connection,
    sid: &str,
    branch: &str,
    ancestors: &std::collections::HashSet<String>,
) -> Result<(), AthenaError> {
    let mut st = c
        .prepare("SELECT data,created_at FROM events WHERE session_id=?1 AND kind='checkpoint_created' ORDER BY seq")
        .map_err(storage)?;
    let rows = st
        .query_map([sid], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .map_err(storage)?;
    let mut copies = Vec::new();
    for row in rows {
        let (data, created_at) = row.map_err(storage)?;
        let Ok(mut value) = serde_json::from_str::<serde_json::Value>(&data) else {
            continue;
        };
        if value.get("type").and_then(serde_json::Value::as_str) != Some("checkpoint_created") {
            continue;
        }
        let turn_id = value
            .get("turn_id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        if !ancestors.contains(turn_id) {
            continue;
        }
        if let Some(object) = value.as_object_mut() {
            object.insert("session_id".into(), serde_json::Value::from(branch));
        }
        copies.push((serde_json::to_string(&value)?, created_at));
    }
    drop(st);
    for (data, created_at) in copies {
        c.execute(
            "INSERT INTO events(session_id,kind,data,created_at) VALUES(?1,'checkpoint_created',?2,?3)",
            params![branch, data, created_at],
        )
        .map_err(storage)?;
    }
    Ok(())
}
fn workspace_identity(path: &Path) -> Option<String> {
    if path.as_os_str().is_empty() { return None; }
    let path = std::fs::canonicalize(path).ok()?;
    let value = crate::swarm::git_path(&path).to_string_lossy().into_owned();
    #[cfg(windows)]
    let value = value.to_lowercase();
    Some(value)
}

fn record_recall_workspace(c: &Connection, id: &str, cwd: &Path) -> Result<(), AthenaError> {
    if let Some(workspace) = workspace_identity(cwd) {
        c.execute("INSERT OR IGNORE INTO session_recall_scopes(session_id,workspace) VALUES(?1,?2)",
            params![id, workspace]).map_err(storage)?;
    }
    Ok(())
}

fn recall_denied() -> AthenaError {
    AthenaError::Tool { tool: "session_recall".into(),
        message: "requested session or workspace is outside the caller's authorized recall scope".into() }
}

fn validate_recall_caller(c: &Connection, id: &str, cwd: &Path) -> Result<(), AthenaError> {
    let recorded: Option<String> = c.query_row(
        "SELECT workspace FROM session_recall_scopes WHERE session_id=?1", [id], |row|row.get(0)
    ).optional().map_err(storage)?;
    if recorded.is_none() || recorded != workspace_identity(cwd) { return Err(recall_denied()); }
    Ok(())
}

fn validate_recall_context(c: &Connection, id: &str, cwd: &Path, worktree: Option<&Path>) -> Result<(), AthenaError> {
    validate_recall_caller(c, id, cwd)?;
    match (session_policy(c, id)?.worktree_path.as_deref(), worktree) {
        (None, None) => Ok(()),
        (Some(recorded), Some(supplied)) if workspace_identity(recorded).is_some()
            && workspace_identity(recorded)==workspace_identity(supplied) => Ok(()),
        _ => Err(recall_denied()),
    }
}

fn authorize_child(c: &Connection, parent: &str, child: &str) -> Result<(), AthenaError> {
    // Called only by native session creation/fork, never from model arguments.
    c.execute("INSERT OR IGNORE INTO session_relationships(parent_id,child_id) VALUES(?1,?2)",
        params![parent, child]).map_err(storage)?;
    Ok(())
}

// Exact canonical workspace membership and explicitly recorded native family
// relationships are the entire scope. Native delegation and forks explicitly
// grant the connected family (including native siblings) reciprocal recall.
// A sibling filesystem path, caller-supplied worktree config, or guessed ID
// grants nothing. This predicate precedes search ordering and LIMIT; the user
// session browser deliberately continues to use the unrestricted search API.
const RECALL_SCOPE: &str = "WITH RECURSIVE edges(a,b) AS (
 SELECT parent_id,child_id FROM session_relationships UNION ALL SELECT child_id,parent_id FROM session_relationships
), related(id) AS (SELECT ?1 UNION SELECT edges.b FROM edges JOIN related ON edges.a=related.id)";
const RECALL_ALLOWED: &str = "(s.id IN (SELECT id FROM related) OR s.id IN (
 SELECT other.session_id FROM session_recall_scopes mine JOIN session_recall_scopes other ON other.workspace=mine.workspace WHERE mine.session_id=?1))";

fn scoped_recall(
    c: &Connection, caller: &str, cwd: &Path, q: &str, sid: Option<&str>,
    turn_id: Option<&str>, n: usize,
) -> Result<Vec<RecallHit>, AthenaError> {
    validate_recall_caller(c, caller, cwd)?;
    // Research grants only this inspected workspace, not ordinary family history
    // from different worktrees/workspaces. This predicate is applied before LIMIT.
    let allowed = if session_policy(c, caller)?.research_mode {
        "(s.id IN (SELECT other.session_id FROM session_recall_scopes mine JOIN session_recall_scopes other ON other.workspace=mine.workspace WHERE mine.session_id=?1))"
    } else { RECALL_ALLOWED };
    if turn_id.is_some() && sid.is_none() { return Err(recall_denied()); }
    if let Some(sid) = sid {
        let sql = format!("{RECALL_SCOPE} SELECT EXISTS(SELECT 1 FROM sessions s WHERE s.id=?2 AND {allowed})");
        let allowed: bool = c.query_row(&sql, params![caller, sid], |row|row.get(0)).map_err(storage)?;
        if !allowed { return Err(recall_denied()); }
    }
    let sql = format!("{RECALL_SCOPE} SELECT s.id,s.cwd,s.title,s.updated_at,
        (SELECT count(*) FROM turns t WHERE t.session_id=s.id) FROM sessions s
        WHERE {allowed} AND (?2 IS NULL OR s.id=?2)
        AND (?2 IS NOT NULL OR s.id<>?1)
        AND (?2 IS NOT NULL OR ?3='' OR s.id IN (SELECT session_id FROM sessions_fts WHERE sessions_fts MATCH ?3))
        ORDER BY s.updated_at DESC,s.id ASC LIMIT ?4");
    let fts = fts_query(q);
    let mut statement = c.prepare(&sql).map_err(storage)?;
    let mut rows = statement.query(params![caller, sid, fts, n.clamp(1,20) as i64]).map_err(storage)?;
    let terms = q.split_whitespace().map(str::to_lowercase).collect::<Vec<_>>();
    let mut hits = Vec::new();
    while let Some(row) = rows.next().map_err(storage)? {
        let id: String = row.get(0).map_err(storage)?;
        let date: String = row.get(3).map_err(storage)?;
        let summary = SessionSummary { session_id:id.clone(), cwd:PathBuf::from(row.get::<_,String>(1).map_err(storage)?),
            title:row.get(2).map_err(storage)?,
            updated_at:DateTime::parse_from_rfc3339(&date).map_err(|error|AthenaError::Storage(error.to_string()))?.with_timezone(&Utc),
            turn_count:row.get::<_,i64>(4).map_err(storage)?.max(0) as usize };
        let turns = active_turns(c, &id)?;
        if turn_id.is_some_and(|wanted|!turns.iter().any(|turn|turn.id==wanted)) {
            return Err(AthenaError::Tool { tool:"session_recall".into(),message:"referenced turn is not on the authorized session's active branch".into() });
        }
        let mut excerpts = Vec::new();
        let mut turn_ids = Vec::new();
        let mut remaining = 1600usize;
        for turn in turns.iter().rev().filter(|turn|turn_id.is_none_or(|wanted|turn.id==wanted)) {
            for block in &turn.blocks {
                let ContentBlock::Text { text, .. } = block else { continue };
                if text.is_empty() || (turn_id.is_none() && !terms.is_empty() && !terms.iter().any(|term|text.to_lowercase().contains(term))) { continue; }
                if remaining == 0 || turn_ids.len() >= 16 { break; }
                let excerpt = truncate_bytes(text, remaining);
                remaining = remaining.saturating_sub(excerpt.len()+1);
                excerpts.push(excerpt);
                if turn_ids.last()!=Some(&turn.id) { turn_ids.push(turn.id.clone()); }
            }
            if remaining == 0 || turn_ids.len() >= 16 { break; }
        }
        excerpts.reverse();
        turn_ids.reverse();
        hits.push(RecallHit { summary,excerpt:excerpts.join("\n"),turn_ids });
    }
    Ok(hits)
}

fn search(c: &Connection, q: &str, n: usize) -> Result<Vec<SessionSummary>, AthenaError> {
    let n = n.clamp(1, 1000) as i64;
    let fts = fts_query(q);
    let sql = if fts.is_empty() {
        "SELECT s.id,s.cwd,s.title,s.updated_at,(SELECT count(*) FROM turns t WHERE t.session_id=s.id) FROM sessions s ORDER BY s.updated_at DESC LIMIT ?1"
    } else {
        "SELECT s.id,s.cwd,s.title,s.updated_at,(SELECT count(*) FROM turns t WHERE t.session_id=s.id) FROM sessions s JOIN sessions_fts f ON f.session_id=s.id WHERE sessions_fts MATCH ?1 ORDER BY s.updated_at DESC LIMIT ?2"
    };
    let mut st = c.prepare(sql).map_err(storage)?;
    let mut rows = if fts.is_empty() {
        st.query([n]).map_err(storage)?
    } else {
        st.query(params![fts, n]).map_err(storage)?
    };
    let mut out = Vec::new();
    while let Some(r) = rows.next().map_err(storage)? {
        let date: String = r.get(3).map_err(storage)?;
        let updated = DateTime::parse_from_rfc3339(&date)
            .map_err(|e| AthenaError::Storage(e.to_string()))?
            .with_timezone(&Utc);
        out.push(SessionSummary {
            session_id: r.get(0).map_err(storage)?,
            cwd: PathBuf::from(r.get::<_, String>(1).map_err(storage)?),
            title: r.get(2).map_err(storage)?,
            updated_at: updated,
            turn_count: r.get::<_, i64>(4).map_err(storage)?.max(0) as usize,
        });
    }
    Ok(out)
}
fn fts_query(q: &str) -> String {
    let mut tokens = Vec::new();
    let mut token = String::new();
    for ch in q.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            token.push(ch);
        } else if !token.is_empty() {
            tokens.push(std::mem::take(&mut token));
        }
    }
    if !token.is_empty() {
        tokens.push(token);
    }
    tokens
        .into_iter()
        .map(|t| format!("\"{}\"", t.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" ")
}
#[cfg(test)]
fn recall(
    c: &Connection,
    q: &str,
    sid: Option<&str>,
    n: usize,
) -> Result<Vec<(SessionSummary, String)>, AthenaError> {
    let mut matches = search(c, q, n.clamp(1, 100))?;
    if let Some(id) = sid {
        matches.retain(|summary| summary.session_id == id);
        if matches.is_empty() {
            if let Some((cwd, title)) = session_details(c, id)? {
                let updated: String = c
                    .query_row("SELECT updated_at FROM sessions WHERE id=?1", [id], |r| {
                        r.get(0)
                    })
                    .map_err(storage)?;
                let updated_at = DateTime::parse_from_rfc3339(&updated)
                    .map_err(|e| AthenaError::Storage(e.to_string()))?
                    .with_timezone(&Utc);
                let turn_count = active_turns(c, id)?.len();
                matches.push(SessionSummary {
                    session_id: id.to_owned(),
                    cwd,
                    title,
                    updated_at,
                    turn_count,
                });
            }
        }
    }
    let terms: Vec<String> = fts_query(q)
        .split(' ')
        .map(|s| s.trim_matches('"').to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let mut out = Vec::new();
    for summary in matches {
        let turns = active_turns(c, &summary.session_id)?;
        let mut excerpts = Vec::new();
        let mut bytes = 0;
        for turn in turns.iter().rev() {
            for block in &turn.blocks {
                if let ContentBlock::Text { text, .. } = block {
                    if terms.is_empty()
                        || terms.iter().any(|term| text.to_lowercase().contains(term))
                    {
                        let remaining = 1600usize.saturating_sub(bytes);
                        if remaining == 0 {
                            break;
                        }
                        let excerpt = truncate_bytes(text, remaining);
                        bytes += excerpt.len();
                        excerpts.push(excerpt);
                    }
                }
            }
            if bytes >= 1600 {
                break;
            }
        }
        excerpts.reverse();
        out.push((summary, excerpts.join("\n")));
    }
    Ok(out)
}
fn truncate_bytes(text: &str, limit: usize) -> String {
    let mut end = text.len().min(limit);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}
#[derive(Serialize)]
struct ExportLine<'a> {
    session_id: &'a str,
    event: serde_json::Value,
}
fn export(c: &Connection, sid: &str) -> Result<String, AthenaError> {
    let mut st = c
        .prepare("SELECT data FROM events WHERE session_id=?1 ORDER BY seq")
        .map_err(storage)?;
    let rows = st
        .query_map([sid], |r| r.get::<_, String>(0))
        .map_err(storage)?;
    let mut out = String::new();
    for r in rows {
        let value = serde_json::from_str(&r.map_err(storage)?)?;
        out.push_str(&serde_json::to_string(&ExportLine {
            session_id: sid,
            event: value,
        })?);
        out.push('\n');
    }
    Ok(out)
}

/// Bounded load of conventional working memory files.
pub fn load_memory_files(cwd: &Path, max_bytes: usize) -> Result<String, AthenaError> {
    let mut out = String::new();
    for name in ["MEMORY.md", "USER.md"] {
        let path = cwd.join(name);
        if !path.is_file() || out.len() >= max_bytes {
            continue;
        }
        let bytes = std::fs::read(path)?;
        let header = format!("\n{name}\n");
        if out.len() + header.len() > max_bytes {
            break;
        }
        out.push_str(&header);
        let raw = String::from_utf8_lossy(&bytes);
        let sanitized = redact_memory_secrets(&raw);
        let budget = max_bytes - out.len();
        let safe = truncate_bytes(&sanitized, budget);
        out.push_str(&safe);
        if safe.len() < sanitized.len() {
            let notice = "\n[truncated]";
            let left = max_bytes - out.len();
            if left >= notice.len() {
                out.push_str(notice);
            } else {
                let mut n = left.min(notice.len());
                while n > 0 && std::str::from_utf8(&notice.as_bytes()[..n]).is_err() {
                    n -= 1;
                }
                out.push_str(&notice[..n]);
            }
            break;
        }
    }
    Ok(out)
}

fn redact_memory_secrets(text: &str) -> String {
    fn token_end(s: &str, start: usize) -> usize {
        s[start..]
            .char_indices()
            .find_map(|(offset, ch)| {
                (ch.is_whitespace()
                    || ch == 96 as char
                    || matches!(ch, '\'' | '"' | '<' | '>' | ')' | ']' | '}' | ',' | ';'))
                .then_some(start + offset)
            })
            .unwrap_or(s.len())
    }
    let lower = text.to_ascii_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        let rest = &lower[i..];
        let is_bearer = rest.starts_with("bearer ");
        let key_len = if is_bearer {
            7
        } else if rest.starts_with("sk-") {
            3
        } else if rest.starts_with("ant-api") {
            7
        } else {
            0
        };
        if key_len == 0 {
            let ch = text[i..].chars().next().expect("valid string index");
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if is_bearer {
            out.push_str("Bearer ");
            i += key_len;
            while i < text.len() && text.as_bytes()[i].is_ascii_whitespace() {
                out.push(text.as_bytes()[i] as char);
                i += 1;
            }
            let end = token_end(text, i);
            if end > i {
                out.push_str("[REDACTED]");
                i = end;
            }
        } else {
            let end = token_end(text, i);
            out.push_str("[REDACTED]");
            i = end.max(i + key_len);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{ContentBlock, TurnRole};
    fn turn(id: &str, parent: Option<&str>, text: &str) -> ConversationTurn {
        ConversationTurn {
            id: id.into(),
            parent_id: parent.map(str::to_owned),
            role: TurnRole::User,
            blocks: vec![ContentBlock::Text {
                text: text.into(),
                cache_control: None,
            }],
            created_at: Utc::now(),
            pinned: false,
            folded_into_turn_id: None,
        }
    }
    #[tokio::test]
    async fn concurrent_wal_writes_fts_and_fork() {
        let d = tempfile::tempdir().unwrap();
        let db = EventStore::open(d.path().join("a.sqlite")).unwrap();
        db.create_session("s", d.path(), "Alpha").await.unwrap();
        let mut jobs = Vec::new();
        for i in 0..16 {
            let db = db.clone();
            jobs.push(tokio::spawn(async move {
                db.append_turn("s", turn(&format!("t{i}"), None, &format!("needle {i}")))
                    .await
                    .unwrap()
            }));
        }
        for j in jobs {
            j.await.unwrap()
        }
        assert_eq!(db.session_details("s").await.unwrap().unwrap().1, "Alpha");
        assert_eq!(db.search_sessions("needle", 10).await.unwrap().len(), 1);
        db.append_turn("s", turn("root", None, "root turn"))
            .await
            .unwrap();
        db.append_turn("s", turn("child", Some("root"), "child turn"))
            .await
            .unwrap();
        assert_eq!(db.turns("s").await.unwrap().len(), 2);
        let branch = db.fork_session("s", "child").await.unwrap();
        assert_eq!(db.turns(&branch).await.unwrap().len(), 2);
        assert_eq!(
            db.undo_last_turn("s").await.unwrap().as_deref(),
            Some("root")
        );
        assert_eq!(db.turns("s").await.unwrap().len(), 1);
        let c = Connection::open(d.path().join("a.sqlite")).unwrap();
        let mode: String = c
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode.to_lowercase(), "wal");
    }
    #[test]
    fn memory_files_respect_one_combined_byte_budget() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("MEMORY.md"), "12345678901234567890").unwrap();
        std::fs::write(d.path().join("USER.md"), "another long memory file").unwrap();
        let loaded = load_memory_files(d.path(), 24).unwrap();
        assert!(loaded.len() <= 24);
        assert!(loaded.contains("MEMORY.md"));
        assert!(!loaded.contains("USER.md"));
    }

    #[tokio::test]
    async fn approval_resolution_is_attributed_in_session_trajectory() {
        use athena_contract::{ApprovalDecision, ApprovalRequest};
        let d = tempfile::tempdir().unwrap();
        let db = EventStore::open(d.path().join("events.sqlite")).unwrap();
        db.create_session("session-a", d.path(), "Approval test")
            .await
            .unwrap();
        let request = ApprovalRequest {
            id: "approval-1".into(),
            session_id: "session-a".into(),
            tool_name: "shell".into(),
            summary: "run command".into(),
            command_or_path: "cargo test".into(),
            prefix_rule_candidate: Some("cargo test".into()),
            created_at: Utc::now(),
        };
        db.append_event(HarnessEvent::ApprovalQueued {
            request,
            timestamp: Utc::now(),
        })
        .await
        .unwrap();
        db.append_event(HarnessEvent::ApprovalResolved {
            request_id: "approval-1".into(),
            decision: ApprovalDecision::AllowOnce,
            timestamp: Utc::now(),
        })
        .await
        .unwrap();
        let jsonl = db.export_jsonl("session-a").await.unwrap();
        assert!(jsonl.contains("approval_resolved"));
        assert!(jsonl.contains("session-a"));
    }

    #[tokio::test]
    async fn prompt_undo_rewinds_to_parent_of_latest_user_and_reindexes() {
        let d = tempfile::tempdir().unwrap();
        let db = EventStore::open(d.path().join("events.sqlite")).unwrap();
        db.create_session("s", d.path(), "New session")
            .await
            .unwrap();
        let mut u1 = turn("u1", None, "first prompt");
        let mut a1 = turn("a1", Some("u1"), "first answer");
        let u2 = turn("u2", Some("a1"), "second prompt with alpha and beta");
        let mut a2 = turn("a2", Some("u2"), "second answer");
        a1.role = TurnRole::Assistant;
        a2.role = TurnRole::Assistant;
        u1.role = TurnRole::User;
        for t in [u1, a1, u2, a2] {
            db.append_turn("s", t).await.unwrap();
        }
        assert_eq!(
            db.session_details("s").await.unwrap().unwrap().1,
            "first prompt"
        );
        assert_eq!(db.search_sessions("alpha beta", 5).await.unwrap().len(), 1);
        assert_eq!(
            db.undo_prompt_turn("s").await.unwrap().as_deref(),
            Some("a1")
        );
        assert_eq!(db.turns("s").await.unwrap().len(), 2);
        assert!(db
            .search_sessions("alpha beta", 5)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(db.undo_prompt_turn("s").await.unwrap(), None);
        assert!(db.turns("s").await.unwrap().is_empty());
        assert!(db.undo_prompt_turn("s").await.is_err());
    }

    #[tokio::test]
    async fn policy_target_sandbox_and_verification_round_trip() {
        let d = tempfile::tempdir().unwrap();
        let db = EventStore::open(d.path().join("events.sqlite")).unwrap();
        db.create_session("s", d.path(), "policy").await.unwrap();
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.model_id = "custom-model".into();
        db.set_session_policy(
            "s",
            SessionPolicy {
                target: Some(target.clone()),
                sandbox_mode: SandboxMode::Bypass,
                verification_enabled: false,
                swarm_depth: 2,
                approval_policy: athena_contract::ApprovalPolicy::DenyAll,
                max_steps: Some(7),
                ..SessionPolicy::default()
            },
        )
        .await
        .unwrap();
        let policy = db.session_policy("s").await.unwrap();
        assert_eq!(policy.target, Some(target));
        assert_eq!(policy.sandbox_mode, SandboxMode::Bypass);
        assert!(!policy.verification_enabled);
        assert_eq!(policy.swarm_depth, 2);
        assert_eq!(policy.approval_policy, athena_contract::ApprovalPolicy::DenyAll);
        assert_eq!(policy.max_steps, Some(7));
    }

    #[tokio::test]
    async fn dropping_the_last_clone_joins_the_writer_and_releases_sqlite_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let store = EventStore::open(&path).unwrap();
        store.create_session("s", dir.path(), "lifecycle").await.unwrap();
        store
            .append_event(HarnessEvent::Notice { session_id: "s".into(), message: "wal write".into(), timestamp: Utc::now() })
            .await
            .unwrap();
        let clone = store.clone();
        drop(store);
        // A surviving clone keeps the writer usable after another clone drops.
        assert_eq!(clone.session_details("s").await.unwrap().unwrap().1, "lifecycle");
        #[cfg(windows)]
        assert!(
            std::fs::remove_file(&path).is_err(),
            "negative control: Windows must refuse to delete a database whose writer is still open"
        );
        drop(clone);
        // No sleep or retry: the final drop returned only after the writer
        // thread closed its connection, so every handle is already released.
        std::fs::remove_file(&path).expect("state.db released by the final drop");
        for suffix in ["-wal", "-shm"] {
            let sidecar = dir.path().join(format!("state.db{suffix}"));
            if sidecar.exists() {
                std::fs::remove_file(&sidecar).expect("WAL sidecar released by the final drop");
            }
        }
        dir.close().expect("temporary database directory removable immediately");
    }

    #[tokio::test]
    async fn requests_queued_before_the_final_drop_still_complete() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queued.db");
        let store = EventStore::open(&path).unwrap();
        store.create_session("s", dir.path(), "queued").await.unwrap();
        let writes = (0..32).map(|index| {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .append_event(HarnessEvent::Notice { session_id: "s".into(), message: format!("n{index}"), timestamp: Utc::now() })
                    .await
            })
        }).collect::<Vec<_>>();
        drop(store);
        for write in writes { write.await.unwrap().unwrap(); }
        let reopened = EventStore::open(&path).unwrap();
        assert_eq!(reopened.export_jsonl("s").await.unwrap().lines().count(), 32);
        drop(reopened);
        dir.close().unwrap();
    }

    #[tokio::test]
    async fn opening_legacy_policy_schema_adds_resume_configuration_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite");
        {
            let connection = Connection::open(&path).unwrap();
            connection.execute_batch("CREATE TABLE sessions(id TEXT PRIMARY KEY,cwd TEXT NOT NULL,title TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,active_turn_id TEXT); CREATE TABLE turns(session_id TEXT NOT NULL,id TEXT NOT NULL,parent_id TEXT,data TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(session_id,id)); CREATE TABLE events(seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,kind TEXT NOT NULL,data TEXT NOT NULL,created_at TEXT NOT NULL); CREATE TABLE session_policies(session_id TEXT PRIMARY KEY,read_only INTEGER NOT NULL,worktree_path TEXT,target_json TEXT,sandbox_mode TEXT NOT NULL DEFAULT 'restricted',verification_enabled INTEGER NOT NULL DEFAULT 1,swarm_depth INTEGER NOT NULL DEFAULT 0); INSERT INTO sessions(id,cwd,title,created_at,updated_at) VALUES('legacy','','legacy','2020-01-01','2020-01-01'); INSERT INTO session_policies(session_id,read_only) VALUES('legacy',0);").unwrap();
        }
        let db = EventStore::open(&path).unwrap();
        let policy = db.session_policy("legacy").await.unwrap();
        assert_eq!(policy.approval_policy, athena_contract::ApprovalPolicy::Interactive);
        assert_eq!(policy.max_steps, None);
    }

    #[tokio::test]
    async fn call_journal_reopens_with_effective_args_and_completion_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.sqlite");
        let db = EventStore::open(&path).unwrap();
        db.create_session("s", dir.path(), "journal").await.unwrap();
        let requested_args = serde_json::json!({"requested":true});
        let effective_args = serde_json::json!({"effective":true});
        db.journal_intent(CallJournalIntent {
            session_id: "s".into(),
            turn_id: "assistant-1".into(),
            call_id: "call-1".into(),
            tool_name: "shell".into(),
            requested_args: requested_args.clone(),
        }).await.unwrap();
        db.journal_dispatch(CallJournalDispatch {
            session_id: "s".into(),
            turn_id: "assistant-1".into(),
            call_id: "call-1".into(),
            effective_args: effective_args.clone(),
        }).await.unwrap();
        let output = athena_contract::ToolOutput {
            output: "exit 7".into(),
            is_error: true,
            metadata: [(
                "exit_code".into(),
                serde_json::json!(7),
            )].into_iter().collect(),
        };
        db.journal_completion(CallJournalCompletion {
            session_id: "s".into(),
            turn_id: "assistant-1".into(),
            call_id: "call-1".into(),
            output: output.clone(),
            execution_status: Some("completed".into()),
        }).await.unwrap();
        drop(db);
        let reopened = EventStore::open(&path).unwrap();
        let entry = reopened.journal_for_turn("s", "assistant-1").await.unwrap().pop().unwrap();
        assert_eq!(entry.state, "completed");
        assert_eq!(entry.tool_name, "shell");
        assert_eq!(entry.requested_args, requested_args);
        assert_eq!(entry.effective_args, Some(effective_args));
        assert_eq!(entry.output, Some(output));
    }

    #[tokio::test]
    async fn research_recall_does_not_inherit_other_workspace_family_sources() {
        let d=tempfile::tempdir().unwrap();let root=d.path().join("root");let child=d.path().join("worktree");
        std::fs::create_dir(&root).unwrap();std::fs::create_dir(&child).unwrap();
        let path=d.path().join("events.sqlite");let db=EventStore::open(&path).unwrap();
        for (id,cwd) in [("caller",root.as_path()),("same",root.as_path()),("other",child.as_path())] {
            db.create_session(id,cwd,"research needle").await.unwrap();
            db.append_turn(id,turn(&format!("{id}-turn"),None,"research needle source")).await.unwrap();
        }
        db.authorize_child("caller","other").await.unwrap();
        assert_eq!(db.scoped_recall_sessions("caller",&root,"",Some("other"),None,1).await.unwrap().len(),1);
        db.set_session_policy("caller",SessionPolicy{research_mode:true,..Default::default()}).await.unwrap();
        drop(db);let db=EventStore::open(path).unwrap();
        assert!(db.scoped_recall_sessions("caller",&root,"",Some("other"),None,1).await.is_err());
        assert_eq!(db.scoped_recall_sessions("caller",&root,"",Some("same"),None,1).await.unwrap().len(),1);
        assert_eq!(db.search_sessions("needle",100).await.unwrap().len(),3,"the user's browser stays unscoped");
    }

    #[tokio::test]
    async fn recall_returns_bounded_active_branch_excerpts_for_multiword_queries() {
        let d = tempfile::tempdir().unwrap();
        let db = EventStore::open(d.path().join("events.sqlite")).unwrap();
        db.create_session("closed", d.path(), "New session")
            .await
            .unwrap();
        db.append_turn(
            "closed",
            turn("u", None, "A durable alpha note has beta details."),
        )
        .await
        .unwrap();
        let results = db.recall_sessions("alpha beta", None, 5).await.unwrap();
        assert_eq!(results.len(), 1);
        assert!(results[0].1.contains("alpha note"));
        assert_eq!(results[0].0.title, "A durable alpha note has beta details.");
        let selected = db
            .recall_sessions("unmatched", Some("closed"), 5)
            .await
            .unwrap();
        assert_eq!(selected.len(), 1);
    }

    #[test]
    fn fallback_memory_redacts_common_api_credentials() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(
            d.path().join("MEMORY.md"),
            "openai=sk-secret anth=ant-api-secret auth=Bearer secret-token",
        )
        .unwrap();
        let contents = load_memory_files(d.path(), 200).unwrap();
        assert!(!contents.contains("sk-secret"));
        assert!(!contents.contains("ant-api-secret"));
        assert!(!contents.contains("secret-token"));
        assert!(contents.matches("[REDACTED]").count() >= 3);
    }

    #[tokio::test]
    async fn fork_copies_policy_and_ancestor_checkpoints_in_one_transaction() {
        let d = tempfile::tempdir().unwrap();
        let db = EventStore::open(d.path().join("events.sqlite")).unwrap();
        db.create_session("s", d.path(), "Fork policy").await.unwrap();
        let mut target = ModelTarget::gpt_6_1_sol_default();
        target.model_id = "forked-model".into();
        db.set_session_policy(
            "s",
            SessionPolicy {
                read_only: true,
                target: Some(target.clone()),
                sandbox_mode: SandboxMode::Bypass,
                verification_enabled: false,
                swarm_depth: 3,
                ..SessionPolicy::default()
            },
        )
        .await
        .unwrap();
        db.append_turn("s", turn("u1", None, "pre-fork prompt"))
            .await
            .unwrap();
        db.append_turn("s", turn("a1", Some("u1"), "pre-fork answer"))
            .await
            .unwrap();
        db.append_turn("s", turn("u2", Some("a1"), "second prompt"))
            .await
            .unwrap();
        db.append_turn("s", turn("a2", Some("u2"), "second answer"))
            .await
            .unwrap();
        // Checkpoints: one on the forked ancestry, one on an abandoned side branch.
        for (turn_id, sha) in [("u1", "cp-u1"), ("a2", "cp-a2")] {
            db.append_event(HarnessEvent::CheckpointCreated {
                session_id: "s".into(),
                shadow_commit_sha: sha.into(),
                turn_id: turn_id.into(),
                timestamp: Utc::now(),
            })
            .await
            .unwrap();
        }
        db.append_turn("s", turn("side", Some("a2"), "abandoned branch"))
            .await
            .unwrap();
        db.append_event(HarnessEvent::CheckpointCreated {
            session_id: "s".into(),
            shadow_commit_sha: "cp-side".into(),
            turn_id: "side".into(),
            timestamp: Utc::now(),
        })
        .await
        .unwrap();

        let branch = db.fork_session("s", "a2").await.unwrap();
        assert_ne!(branch, "s");
        let policy = db.session_policy(&branch).await.unwrap();
        assert!(policy.read_only);
        assert_eq!(policy.target.as_ref().map(|t| t.model_id.as_str()), Some("forked-model"));
        assert_eq!(policy.sandbox_mode, SandboxMode::Bypass);
        assert!(!policy.verification_enabled);
        assert_eq!(policy.swarm_depth, 3);
        assert_eq!(db.turns(&branch).await.unwrap().len(), 4);
        // Only ancestry checkpoints are inherited; side-branch ones stay behind.
        let mut inherited = db.checkpoint_events(&branch).await.unwrap();
        inherited.sort();
        assert_eq!(inherited, vec![("a2".into(), "cp-a2".into()), ("u1".into(), "cp-u1".into())]);
        let branch_events = db.export_jsonl(&branch).await.unwrap();
        assert!(branch_events.contains("cp-u1"));
        assert!(branch_events.contains("cp-a2"));
        assert!(!branch_events.contains("cp-side"));
        // The parent keeps its own full checkpoint set.
        assert_eq!(db.checkpoint_events("s").await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn fork_from_unknown_turn_fails_without_leaving_a_branch() {
        let d = tempfile::tempdir().unwrap();
        let db = EventStore::open(d.path().join("events.sqlite")).unwrap();
        db.create_session("s", d.path(), "Atomic fork").await.unwrap();
        db.append_turn("s", turn("u1", None, "only turn")).await.unwrap();
        let error = db
            .fork_session("s", "missing-turn")
            .await
            .expect_err("unknown fork point must fail");
        assert!(error.to_string().contains("turn missing-turn not found"));
        // No partial branch row may survive the failed fork.
        assert_eq!(db.search_sessions("", 100).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn fts_search_never_errors_on_punctuation_or_reserved_words() {
        let d = tempfile::tempdir().unwrap();
        let db = EventStore::open(d.path().join("events.sqlite")).unwrap();
        db.create_session("s", d.path(), "Alpha beta session").await.unwrap();
        db.append_turn("s", turn("u1", None, "the needle is hidden here"))
            .await
            .unwrap();
        for q in [
            "",
            "???",
            "\"\"",
            "\"",
            "AND",
            "OR NOT NEAR",
            "a AND b",
            "needle AND ???",
            "_",
            "title:",
            "^word OR (grouped) -negate",
            "内容 検索",
            "%%//\\\\",
        ] {
            // Reserved words, bare quotes, punctuation runs, and non-ASCII
            // queries must never surface a SQLite syntax error.
            db.search_sessions(q, 10)
                .await
                .unwrap_or_else(|e| panic!("query {q:?} returned {e}"));
        }
        let hits = db.search_sessions("needle", 10).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].session_id, "s");
        // Punctuation-only queries fall back to recency rather than erroring.
        assert!(!db.search_sessions("???", 10).await.unwrap().is_empty());
    }
}
