//! Single-writer SQLite event store.
use athena_contract::{AthenaError, ConversationTurn, HarnessEvent, SessionSummary};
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

type Reply<T> = oneshot::Sender<Result<T, AthenaError>>;
enum Command {
    Create(String, PathBuf, String, Reply<()>),
    Turn(String, ConversationTurn, Reply<()>),
    Event(HarnessEvent, Reply<()>),
    Turns(String, Reply<Vec<ConversationTurn>>),
    Undo(String, Reply<Option<String>>),
    Fork(String, String, Reply<String>),
    Search(String, usize, Reply<Vec<SessionSummary>>),
    Export(String, Reply<String>),
    Details(String, Reply<Option<(PathBuf, String)>>),
    Policy(String, Reply<SessionPolicy>),
    SetPolicy(String, SessionPolicy, Reply<()>),
}

#[derive(Clone, Default)]
pub(crate) struct SessionPolicy {
    pub read_only: bool,
    pub worktree_path: Option<PathBuf>,
}

#[derive(Clone)]
pub struct EventStore {
    tx: std_mpsc::Sender<Command>,
}
impl EventStore {
    /// Open/configure SQLite synchronously, then hand ownership to one writer thread.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, AthenaError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path).map_err(storage)?;
        configure(&conn)?;
        let (tx, rx) = std_mpsc::channel::<Command>();
        thread::Builder::new()
            .name("athena-sqlite-writer".into())
            .spawn(move || {
                while let Ok(cmd) = rx.recv() {
                    match cmd {
                        Command::Create(id, cwd, title, r) => {
                            respond(r, create(&conn, &id, &cwd, &title))
                        }
                        Command::Turn(id, t, r) => respond(r, append_turn(&conn, &id, &t)),
                        Command::Event(e, r) => respond(r, append_event(&conn, &e)),
                        Command::Turns(id, r) => respond(r, load_turns(&conn, &id)),
                        Command::Undo(id, r) => respond(r, undo(&conn, &id)),
                        Command::Fork(id, turn, r) => respond(r, fork(&conn, &id, &turn)),
                        Command::Search(q, n, r) => respond(r, search(&conn, &q, n)),
                        Command::Export(id, r) => respond(r, export(&conn, &id)),
                        Command::Details(id, r) => respond(r, session_details(&conn, &id)),
                        Command::Policy(id, r) => respond(r, session_policy(&conn, &id)),
                        Command::SetPolicy(id, policy, r) => {
                            respond(r, set_session_policy(&conn, &id, &policy))
                        }
                    }
                }
            })
            .map_err(|e| AthenaError::Storage(e.to_string()))?;
        Ok(Self { tx })
    }
    async fn request<T>(&self, f: impl FnOnce(Reply<T>) -> Command) -> Result<T, AthenaError> {
        let (tx, rx) = oneshot::channel();
        self.tx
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
}
fn respond<T>(r: Reply<T>, v: Result<T, AthenaError>) {
    let _ = r.send(v);
}
fn storage(e: rusqlite::Error) -> AthenaError {
    AthenaError::Storage(e.to_string())
}
fn configure(c: &Connection) -> Result<(), AthenaError> {
    c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY,cwd TEXT NOT NULL,title TEXT NOT NULL,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,active_turn_id TEXT);
CREATE TABLE IF NOT EXISTS turns(session_id TEXT NOT NULL,id TEXT NOT NULL,parent_id TEXT,data TEXT NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(session_id,id),FOREIGN KEY(session_id) REFERENCES sessions(id));
CREATE INDEX IF NOT EXISTS turns_parent_idx ON turns(session_id,parent_id);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,kind TEXT NOT NULL,data TEXT NOT NULL,created_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS events_session_idx ON events(session_id,seq);
CREATE TABLE IF NOT EXISTS session_policies(session_id TEXT PRIMARY KEY,read_only INTEGER NOT NULL,worktree_path TEXT,FOREIGN KEY(session_id) REFERENCES sessions(id));
CREATE VIRTUAL TABLE IF NOT EXISTS sessions_fts USING fts5(session_id UNINDEXED,title,cwd,content);").map_err(storage)
}
fn now() -> String {
    Utc::now().to_rfc3339()
}
fn create(c: &Connection, id: &str, cwd: &Path, title: &str) -> Result<(), AthenaError> {
    let ts = now();
    c.execute("INSERT INTO sessions(id,cwd,title,created_at,updated_at) VALUES(?1,?2,?3,?4,?4) ON CONFLICT(id) DO UPDATE SET cwd=excluded.cwd,title=excluded.title,updated_at=excluded.updated_at",params![id,cwd.to_string_lossy(),title,ts]).map_err(storage)?;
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
fn append_turn(c: &Connection, sid: &str, t: &ConversationTurn) -> Result<(), AthenaError> {
    ensure(c, sid)?;
    let tx = c.unchecked_transaction().map_err(storage)?;
    let data = serde_json::to_string(t)?;
    tx.execute("INSERT OR REPLACE INTO turns(session_id,id,parent_id,data,created_at) VALUES(?1,?2,?3,?4,?5)",params![sid,t.id,t.parent_id,data,t.created_at.to_rfc3339()]).map_err(storage)?;
    tx.execute(
        "UPDATE sessions SET active_turn_id=?2,updated_at=?3 WHERE id=?1",
        params![sid, t.id, now()],
    )
    .map_err(storage)?;
    let (title, cwd): (String, String) = tx
        .query_row("SELECT title,cwd FROM sessions WHERE id=?1", [sid], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map_err(storage)?;
    let mut stmt = tx
        .prepare("SELECT data FROM turns WHERE session_id=?1")
        .map_err(storage)?;
    let rows = stmt
        .query_map([sid], |r| r.get::<_, String>(0))
        .map_err(storage)?;
    let mut content = String::new();
    for row in rows {
        if let Ok(t) = serde_json::from_str::<ConversationTurn>(&row.map_err(storage)?) {
            for block in t.blocks {
                if let athena_contract::ContentBlock::Text { text, .. } = block {
                    content.push(' ');
                    content.push_str(&text);
                }
            }
        }
    }
    drop(stmt);
    index_session(&tx, sid, &title, &cwd, &content)?;
    tx.commit().map_err(storage)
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
    let mut s = c
        .prepare("WITH RECURSIVE ancestry(id,parent_id,depth) AS (SELECT id,parent_id,0 FROM turns WHERE session_id=?1 AND id=(SELECT active_turn_id FROM sessions WHERE id=?1) UNION ALL SELECT t.id,t.parent_id,a.depth+1 FROM turns t JOIN ancestry a ON t.id=a.parent_id WHERE t.session_id=?1) SELECT t.data FROM turns t JOIN ancestry a ON t.id=a.id WHERE t.session_id=?1 ORDER BY a.depth DESC")
        .map_err(storage)?;
    let rows = s
        .query_map([sid], |r| r.get::<_, String>(0))
        .map_err(storage)?;
    rows.map(|r| serde_json::from_str(&r.map_err(storage)?).map_err(AthenaError::from))
        .collect()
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
    c.query_row(
        "SELECT read_only,worktree_path FROM session_policies WHERE session_id=?1",
        [id],
        |r| {
            Ok(SessionPolicy {
                read_only: r.get(0)?,
                worktree_path: r.get::<_, Option<String>>(1)?.map(PathBuf::from),
            })
        },
    )
    .optional()
    .map(|p| p.unwrap_or_default())
    .map_err(storage)
}
fn set_session_policy(c: &Connection, id: &str, policy: &SessionPolicy) -> Result<(), AthenaError> {
    c.execute("INSERT INTO session_policies(session_id,read_only,worktree_path) VALUES(?1,?2,?3) ON CONFLICT(session_id) DO UPDATE SET read_only=excluded.read_only,worktree_path=excluded.worktree_path",
        params![id, policy.read_only, policy.worktree_path.as_ref().map(|p| p.to_string_lossy().into_owned())]).map_err(storage)?;
    Ok(())
}
fn undo(c: &Connection, sid: &str) -> Result<Option<String>, AthenaError> {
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
    c.execute(
        "UPDATE sessions SET active_turn_id=?2,updated_at=?3 WHERE id=?1",
        params![sid, parent, now()],
    )
    .map_err(storage)?;
    Ok(parent)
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
    let branch = Uuid::new_v4().to_string();
    create(c, &branch, Path::new(&cwd), &title)?;
    set_session_policy(c, &branch, &session_policy(c, sid)?)?;
    let mut parent = None;
    for mut t in chain {
        t.parent_id = parent;
        parent = Some(t.id.clone());
        append_turn(c, &branch, &t)?;
    }
    Ok(branch)
}
fn search(c: &Connection, q: &str, n: usize) -> Result<Vec<SessionSummary>, AthenaError> {
    let n = n.clamp(1, 1000) as i64;
    let sql = if q.trim().is_empty() {
        "SELECT s.id,s.cwd,s.title,s.updated_at,(SELECT count(*) FROM turns t WHERE t.session_id=s.id) FROM sessions s ORDER BY s.updated_at DESC LIMIT ?1"
    } else {
        "SELECT s.id,s.cwd,s.title,s.updated_at,(SELECT count(*) FROM turns t WHERE t.session_id=s.id) FROM sessions s JOIN sessions_fts f ON f.session_id=s.id WHERE sessions_fts MATCH ?1 ORDER BY s.updated_at DESC LIMIT ?2"
    };
    let mut st = c.prepare(sql).map_err(storage)?;
    let mut rows = if q.trim().is_empty() {
        st.query([n]).map_err(storage)?
    } else {
        let query = format!("\"{}\"", q.trim().replace('"', "\"\""));
        st.query(params![query, n]).map_err(storage)?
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
        let budget = max_bytes - out.len();
        let mut end = bytes.len().min(budget);
        while end > 0 && std::str::from_utf8(&bytes[..end]).is_err() {
            end -= 1;
        }
        out.push_str(std::str::from_utf8(&bytes[..end]).unwrap_or(""));
        if end < bytes.len() {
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
}
