//! Session-bound execution policy. A configured factory is trusted integration
//! code; model arguments and workspace configuration cannot supply a factory.
//!
//! Host is the legacy default. An isolated selection is durable before resource
//! creation; reconnect uses that exact descriptor and never falls back to Host
//! or reseeds an existing guest. Only the bound shell/output/kill objects and
//! runtime clarification are model-facing. Host hooks, discovery, diagnostics,
//! memory, verification, worktrees and automatic checkpoints are unavailable.
//! Guest snapshots/restores are explicit controls; restoring advances a durable
//! generation and invalidates paused batches. Recovery/stop/restore remain
//! available for non-ready filesystems, but provider/tool work requires readiness.
//! Filesystem recovery never implies that an interrupted process was recovered;
//! the control reports these outcomes separately. Timeout/stop operate through
//! the bound backend's process boundary, not a host shell substitute.
use std::{path::{Path, PathBuf}, sync::Arc};
use async_trait::async_trait;
use athena_contract::{AthenaError, ExecutionRecoveryReport, ToolsetProvider};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const MAX_CONFIG_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionExecutionDescriptor {
    pub version: u32,
    pub backend_id: String,
    pub owner_session_id: String,
    pub source: PathBuf,
    /// Strict factory-specific configuration, including creation seed policy.
    pub config: Value,
    pub generation: u64,
}
impl SessionExecutionDescriptor {
    pub fn validate(&self) -> Result<(), AthenaError> {
        if self.version != 1 || self.backend_id != "docker" || self.generation == 0
            || uuid::Uuid::parse_str(&self.owner_session_id).is_err() || !self.source.is_absolute()
            || !self.config.is_object() || serde_json::to_vec(&self.config)?.len() > MAX_CONFIG_BYTES {
            return Err(unavailable("malformed or unsupported persisted execution descriptor"));
        }
        Ok(())
    }
    pub(crate) fn same_identity(&self, other: &Self) -> bool {
        self.version == other.version && self.backend_id == other.backend_id
            && self.owner_session_id == other.owner_session_id && self.source == other.source
            && self.config == other.config
    }
}

#[derive(Clone, Debug)]
pub enum ExecutionBackendRequest {
    Host,
    /// No config is allowed only when reconnecting an existing isolated session.
    Isolated { backend_id: String, config: Option<Value> },
}
pub struct ResolvedSessionExecution {
    pub toolset: Arc<dyn ToolsetProvider>,
    pub control: Arc<dyn SessionExecutionControl>,
}
#[derive(Clone, Debug)]
pub struct SessionExecutionState {
    pub descriptor: SessionExecutionDescriptor,
    pub recovery: ExecutionRecoveryReport,
}
#[async_trait]
pub trait SessionExecutionFactory: Send + Sync {
    /// Pure validation/normalization. Do not allocate resources or run commands.
    fn validate(&self, backend_id: &str, config: &Value, source: &Path) -> Result<Value, AthenaError>;
    async fn create(&self, descriptor: &SessionExecutionDescriptor) -> Result<ResolvedSessionExecution, AthenaError>;
    async fn reconnect(&self, descriptor: &SessionExecutionDescriptor) -> Result<ResolvedSessionExecution, AthenaError>;
}
#[async_trait]
pub trait SessionExecutionControl: Send + Sync {
    async fn current(&self) -> Result<SessionExecutionState, AthenaError>;
    async fn stop(&self) -> Result<SessionExecutionState, AthenaError>;
    async fn snapshot(&self, label: &str) -> Result<String, AthenaError>;
    async fn restore(&self, snapshot_id: &str) -> Result<SessionExecutionState, AthenaError>;
}
#[derive(Clone, Debug)]
pub struct PersistedExecutionScope {
    pub session_id: String, pub cwd: PathBuf,
    /// None means a legacy/local Host session; malformed JSON never means Host.
    pub descriptor: Option<SessionExecutionDescriptor>,
}
pub fn inspect_persisted_execution_readonly(path: &Path, session_id: &str) -> Result<Option<PersistedExecutionScope>, AthenaError> {
    crate::research::inspect_readonly(path, |connection| {
        use rusqlite::OptionalExtension;
        let columns = connection.prepare("PRAGMA table_info(session_policies)")
            .and_then(|mut statement| statement.query_map([], |row| row.get::<_, String>(1))?.collect::<Result<Vec<_>, _>>())
            .map_err(|error| unavailable(error.to_string()))?;
        let sql = if columns.iter().any(|column| column == "execution_json") {
            "SELECT s.cwd,p.execution_json FROM sessions s LEFT JOIN session_policies p ON p.session_id=s.id WHERE s.id=?1"
        } else { "SELECT cwd,NULL FROM sessions WHERE id=?1" };
        let row: Option<(String, Option<String>)> = connection.query_row(sql, [session_id], |row| Ok((row.get(0)?,row.get(1)?)))
            .optional().map_err(|error| unavailable(error.to_string()))?;
        row.map(|(cwd, json)| {
            let descriptor = parse_descriptor(json.as_deref())?;
            if let Some(descriptor) = &descriptor {
                if descriptor.owner_session_id != session_id || crate::research::canonical_candidate(Path::new(&cwd))? != crate::research::canonical_candidate(&descriptor.source)? {
                    return Err(unavailable("persisted execution owner/source mismatch"));
                }
            }
            Ok(PersistedExecutionScope { session_id: session_id.into(), cwd: cwd.into(), descriptor })
        }).transpose()
    }).map(Option::flatten)
}
pub(crate) fn parse_descriptor(json: Option<&str>) -> Result<Option<SessionExecutionDescriptor>, AthenaError> {
    json.map(|json| {
        if json.len() > MAX_CONFIG_BYTES + 8192 { return Err(unavailable("execution descriptor is oversized")); }
        let descriptor: SessionExecutionDescriptor = serde_json::from_str(json).map_err(|error| unavailable(format!("invalid execution descriptor: {error}")))?;
        descriptor.validate()?; Ok(descriptor)
    }).transpose()
}
pub(crate) fn unavailable(message: impl Into<String>) -> AthenaError {
    AthenaError::Config(format!("isolated backend unavailable: {}", message.into()))
}

/// Advance a bound filesystem generation and invalidate paused work in one
/// SQLite transaction. A stale control handle can never rewrite a newer bind.
pub(crate) async fn persist_state(store: &crate::store::EventStore, expected: &SessionExecutionDescriptor, next: &SessionExecutionDescriptor) -> Result<(), AthenaError> {
    next.validate()?;
    if !expected.same_identity(next) || next.generation < expected.generation {
        return Err(unavailable("backend identity changed or generation moved backwards"));
    }
    let (expected, next) = (expected.clone(), next.clone());
    store.clarification_op(Box::new(move |connection| {
        use rusqlite::OptionalExtension;
        let tx = connection.unchecked_transaction().map_err(|e| unavailable(e.to_string()))?;
        tx.execute("UPDATE sessions SET updated_at=updated_at WHERE id=?1", [&expected.owner_session_id]).map_err(|e| unavailable(e.to_string()))?;
        let raw: Option<String> = tx.query_row("SELECT execution_json FROM session_policies WHERE session_id=?1", [&expected.owner_session_id], |r|r.get(0)).optional().map_err(|e|unavailable(e.to_string()))?.flatten();
        if parse_descriptor(raw.as_deref())?.as_ref() != Some(&expected) { return Err(unavailable("stale backend generation")); }
        if next.generation != expected.generation { crate::clarification::invalidate(&tx, &expected.owner_session_id)?; }
        tx.execute("UPDATE session_policies SET execution_json=?2 WHERE session_id=?1", rusqlite::params![expected.owner_session_id, serde_json::to_string(&next)?]).map_err(|e|unavailable(e.to_string()))?;
        tx.commit().map_err(|e|unavailable(e.to_string()))?;
        Ok(Value::Null)
    })).await?;
    Ok(())
}

pub(crate) fn validate_state(expected: &SessionExecutionDescriptor, state: &SessionExecutionState) -> Result<(), AthenaError> {
    state.descriptor.validate()?;
    if !expected.same_identity(&state.descriptor) || state.descriptor.generation < expected.generation
        || state.recovery.generation != state.descriptor.generation || state.recovery.backend != expected.backend_id {
        return Err(unavailable("backend returned an inconsistent identity or recovery generation"));
    }
    Ok(())
}
pub(crate) fn require_ready(state: &SessionExecutionState) -> Result<(), AthenaError> {
    if matches!(state.recovery.filesystem_recovery, athena_contract::ExecutionFilesystemRecovery::Ready | athena_contract::ExecutionFilesystemRecovery::Restored { .. }) {Ok(())}
    else {Err(unavailable("guest filesystem is not ready; inspect backend recovery or explicitly retry restore"))}
}
