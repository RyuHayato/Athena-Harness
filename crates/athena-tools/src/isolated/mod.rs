//! Opt-in, session-bound Linux Docker execution. This is a container boundary,
//! not a virtual machine. Host execution is never a fallback in this module.
//!
//! Only guest shell tools are exposed. Runtime callers must install the bound
//! toolset before setup and fence hooks, MCP, native model tools, diagnostics,
//! worktrees and other host callbacks separately. Selecting these tools alone
//! does not make those independent runtime paths isolated.
mod archive;
mod engine;

use async_trait::async_trait;
use athena_contract::{
    AthenaError, DiagnosticEntry, EditStrategy, Tool, ToolExecutionContext, ToolOutput, ToolSchema,
    ToolsetProvider,
};
use engine::{Docker, Engine, Reply};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;
use uuid::Uuid;

type Result<T> = std::result::Result<T, IsolatedError>;
const MANIFEST_LIMIT: u64 = 1024 * 1024;
const TASK_LIMIT: usize = 128;
const SNAPSHOT_LIMIT: usize = 16;
const LABEL_OWNER: &str = "athena.owner";
const LABEL_SESSION: &str = "athena.session";
const LABEL_GENERATION: &str = "athena.generation";

#[derive(Debug, thiserror::Error)]
pub enum IsolatedError {
    #[error("isolated backend unavailable: {0}")]
    Unavailable(String),
    #[error("isolated resource ownership mismatch")]
    OwnershipMismatch,
    #[error("isolated resource belongs to a stale filesystem generation")]
    StaleGeneration,
    #[error("isolated process recovery is unknown: {0}")]
    ProcessUnknown(String),
    #[error("isolated workspace is busy: {0}")]
    Busy(String),
    #[error("invalid isolated state: {0}")]
    InvalidState(String),
    #[error("isolated state I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("isolated state JSON: {0}")]
    Json(#[from] serde_json::Error),
}
fn tool_error(e: IsolatedError) -> AthenaError {
    AthenaError::Tool {
        tool: "isolated_backend".into(),
        message: e.to_string(),
    }
}
fn hash(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// The engine, daemon, image and external bookkeeping directory are trusted.
/// No discovery, PATH lookup, context, remote endpoint or image pull is used.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IsolatedConfig {
    pub engine: PathBuf,
    pub endpoint: String,
    /// An already-local immutable image ID: sha256 followed by 64 hex digits.
    pub image: String,
    /// Must already exist, and must be outside the inspected source directory.
    pub state_dir: PathBuf,
    pub memory_mb: u32,
    pub pids: u32,
    pub cpu_millis: u32,
    pub tmpfs_mb: u32,
    pub control_timeout_ms: u64,
}
impl IsolatedConfig {
    pub fn new(engine: PathBuf, endpoint: String, image: String, state_dir: PathBuf) -> Self {
        Self {
            engine,
            endpoint,
            image,
            state_dir,
            memory_mb: 256,
            pids: 64,
            cpu_millis: 1000,
            tmpfs_mb: 16,
            control_timeout_ms: 15_000,
        }
    }
    fn validate(&self) -> Result<()> {
        if !self.image.strip_prefix("sha256:").is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        }) {
            return Err(IsolatedError::Unavailable(
                "image must be an already-local lowercase sha256 image ID".into(),
            ));
        }
        if !(64..=4096).contains(&self.memory_mb)
            || !(8..=512).contains(&self.pids)
            || !(100..=4000).contains(&self.cpu_millis)
            || !(1..=128).contains(&self.tmpfs_mb)
            || !(100..=60_000).contains(&self.control_timeout_ms)
        {
            return Err(IsolatedError::Unavailable(
                "execution limits are outside supported bounds".into(),
            ));
        }
        Ok(())
    }
}

/// Empty is the safe default. Selected paths must be explicit regular files;
/// links, hard links, credential/control names and special files are rejected.
/// The exclusion list cannot detect secrets embedded in an allowed source file.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(tag = "type", content = "paths", rename_all = "snake_case")]
pub enum SeedPolicy {
    #[default]
    Empty,
    Selected(Vec<String>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProcessRecovery {
    Intent,
    Created,
    Running,
    Exited { exit_code: i32 },
    Unknown { reason: String },
}
impl ProcessRecovery {
    fn quiescent(&self) -> bool {
        matches!(self, Self::Created | Self::Exited { .. })
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum FilesystemRecovery {
    Creating,
    Ready,
    Restoring {
        snapshot_id: String,
        candidate_volume: String,
        next_generation: u64,
    },
    Restored {
        snapshot_id: String,
    },
    Unavailable {
        reason: String,
    },
}
impl FilesystemRecovery {
    fn ready(&self) -> bool {
        matches!(self, Self::Ready | Self::Restored { .. })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessReport {
    pub task_id: String,
    pub generation: u64,
    pub recovery: ProcessRecovery,
    pub timed_out: bool,
    pub cancellation_requested: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub backend: String,
    /// mock_engine is wiring evidence, never proof of an OS boundary.
    pub evidence: String,
    pub generation: u64,
    pub filesystem_recovery: FilesystemRecovery,
    pub process_recovery: Vec<ProcessReport>,
    /// Retained resources are bounded but consume daemon storage until cleanup.
    pub retained_containers: Vec<String>,
    pub retained_volumes: Vec<String>,
    pub cleanup_requested: bool,
    pub cleanup_failures: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskRecord {
    id: String,
    resource: String,
    volume: String,
    generation: u64,
    command: String,
    cwd: String,
    state: ProcessRecovery,
    timed_out: bool,
    maintenance: bool,
    launch_requested: bool,
    launch_confirmed: bool,
    cancellation_requested: bool,
    deadline_ms: Option<i64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VolumeRecord {
    name: String,
    generation: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotRecord {
    id: String,
    sha256: String,
    label: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    owner: String,
    token: String,
    session_label: String,
    source: PathBuf,
    config_hash: String,
    generation: u64,
    active_volume: String,
    filesystem: FilesystemRecovery,
    volumes: Vec<VolumeRecord>,
    tasks: Vec<TaskRecord>,
    snapshots: Vec<SnapshotRecord>,
    cleanup_requested: bool,
    removed_containers: Vec<String>,
    removed_volumes: Vec<String>,
    cleanup_failures: Vec<String>,
}

pub struct IsolatedBackend;
/// One held lock and one serial control lane for exactly one session. Dropping
/// this handle does not claim to stop guest jobs; reconnect inspects, never replays.
pub struct IsolatedWorkspace {
    config: IsolatedConfig,
    engine: Arc<dyn Engine>,
    directory: PathBuf,
    _lock: File,
    manifest: Mutex<Manifest>,
}

fn private_file(path: &Path, create: bool) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    if create {
        options.create_new(true);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(0x00200000).share_mode(1 | 2);
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(0x20000 | 0x800);
    }
    let file = options.open(path)?;
    archive::validate_regular(&file)?;
    Ok(file)
}
fn state_path(config: &IsolatedConfig, owner: &str, source: Option<&Path>) -> Result<PathBuf> {
    config.validate()?;
    if owner.is_empty() || owner.len() > 256 {
        return Err(IsolatedError::OwnershipMismatch);
    }
    archive::validate_directory(&config.state_dir)?;
    let state = config.state_dir.canonicalize()?;
    if let Some(source) = source {
        if state.starts_with(source) {
            return Err(IsolatedError::Unavailable(
                "bookkeeping must be outside the inspected source".into(),
            ));
        }
    }
    Ok(state.join(format!("session-{}", hash(owner.as_bytes()))))
}
fn acquire(directory: &Path, create: bool) -> Result<File> {
    if create {
        std::fs::create_dir(directory)?;
    }
    archive::validate_directory(directory)?;
    let path = directory.join("owner.lock");
    let file = match private_file(&path, true) {
        Ok(f) => f,
        Err(IsolatedError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            private_file(&path, false)?
        }
        Err(e) => return Err(e),
    };
    file.try_lock()
        .map_err(|e| IsolatedError::Busy(format!("session manifest lock is held: {e}")))?;
    Ok(file)
}
fn persist(directory: &Path, manifest: &Manifest) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(manifest)?;
    if bytes.len() as u64 > MANIFEST_LIMIT {
        return Err(IsolatedError::InvalidState("manifest exceeds bound".into()));
    }
    let temp = directory.join(format!("{}.tmp", Uuid::new_v4()));
    let mut file = private_file(&temp, true)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temp, directory.join("manifest.json"))?;
    #[cfg(unix)]
    {
        File::open(directory)?.sync_all()?;
    }
    Ok(())
}
fn load(directory: &Path) -> Result<Manifest> {
    let mut bytes = Vec::new();
    archive::regular_file(&directory.join("manifest.json"))?
        .take(MANIFEST_LIMIT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MANIFEST_LIMIT {
        return Err(IsolatedError::InvalidState("manifest exceeds bound".into()));
    }
    let value: Value = serde_json::from_slice(&bytes)?;
    // Serde internally tagged unit variants otherwise ignore extra fields even
    // with deny_unknown_fields. Validate every enum's exact persisted shape.
    let enum_shape = |v: &Value, filesystem: bool| -> Result<()> {
        let object = v
            .as_object()
            .ok_or_else(|| IsolatedError::InvalidState("invalid lifecycle shape".into()))?;
        let keys: &[&str] = match (v["state"].as_str(), filesystem) {
            (Some("creating" | "ready"), true)
            | (Some("intent" | "created" | "running"), false) => &["state"],
            (Some("restored"), true) => &["state", "snapshot_id"],
            (Some("restoring"), true) => &[
                "state",
                "snapshot_id",
                "candidate_volume",
                "next_generation",
            ],
            (Some("unavailable"), true) | (Some("unknown"), false) => &["state", "reason"],
            (Some("exited"), false) => &["state", "exit_code"],
            _ => {
                return Err(IsolatedError::InvalidState(
                    "unsupported lifecycle variant".into(),
                ))
            }
        };
        if object.len() != keys.len() || object.keys().any(|k| !keys.contains(&k.as_str())) {
            return Err(IsolatedError::InvalidState(
                "unknown lifecycle field".into(),
            ));
        }
        Ok(())
    };
    enum_shape(&value["filesystem"], true)?;
    if let Some(tasks) = value["tasks"].as_array() {
        for task in tasks {
            enum_shape(&task["state"], false)?;
        }
    }
    let manifest: Manifest = serde_json::from_value(value)?;
    if manifest.version != 1
        || manifest.tasks.len() > TASK_LIMIT
        || manifest.snapshots.len() > SNAPSHOT_LIMIT
        || manifest.volumes.len() > SNAPSHOT_LIMIT + 2
    {
        return Err(IsolatedError::InvalidState(
            "unsupported or oversized manifest".into(),
        ));
    }
    validate_manifest(&manifest)?;
    Ok(manifest)
}
fn lower_hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn validate_manifest(m: &Manifest) -> Result<()> {
    let bad = || {
        IsolatedError::InvalidState(
            "invalid manifest ownership, resource, path or generation relationship".into(),
        )
    };
    if m.version != 1
        || m.owner.is_empty()
        || m.owner.len() > 256
        || !lower_hex(&m.token, 32)
        || m.session_label != hash(m.owner.as_bytes())
        || !lower_hex(&m.config_hash, 64)
        || !m.source.is_absolute()
        || m.generation == 0
        || m.volumes.is_empty()
    {
        return Err(bad());
    }
    archive::validate_directory(&m.source)?;
    if m.source.canonicalize()? != m.source {
        return Err(bad());
    }
    let mut names = std::collections::BTreeSet::new();
    for v in &m.volumes {
        let prefix = format!("athena-v-{}-", m.token);
        let tail = v.name.strip_prefix(&prefix).ok_or_else(bad)?;
        if !(tail == "1" || lower_hex(tail, 32))
            || !names.insert(&v.name)
            || v.generation == 0
            || v.generation > m.generation.checked_add(1).ok_or_else(bad)?
        {
            return Err(bad());
        }
    }
    if !m
        .volumes
        .iter()
        .any(|v| v.name == m.active_volume && v.generation == m.generation)
    {
        return Err(bad());
    }
    if let FilesystemRecovery::Restoring {
        snapshot_id,
        candidate_volume,
        next_generation,
    } = &m.filesystem
    {
        if !m.snapshots.iter().any(|s| &s.id == snapshot_id)
            || *next_generation != m.generation.checked_add(1).ok_or_else(bad)?
            || !m
                .volumes
                .iter()
                .any(|v| &v.name == candidate_volume && v.generation == *next_generation)
        {
            return Err(bad());
        }
    }
    if let FilesystemRecovery::Restored { snapshot_id } = &m.filesystem {
        if !m.snapshots.iter().any(|s| &s.id == snapshot_id) {
            return Err(bad());
        }
    }
    if let FilesystemRecovery::Unavailable { reason } = &m.filesystem {
        if reason.len() > 64 * 1024 {
            return Err(bad());
        }
    }
    if m.cleanup_requested && !matches!(m.filesystem, FilesystemRecovery::Unavailable { .. }) {
        return Err(bad());
    }
    let mut ids = std::collections::BTreeSet::new();
    for t in &m.tasks {
        let guest = t
            .cwd
            .strip_prefix("/workspace")
            .filter(|s| s.is_empty() || s.starts_with('/'))
            .ok_or_else(bad)?;
        if !lower_hex(&t.id, 32)
            || !ids.insert(&t.id)
            || t.resource != format!("athena-c-{}-{}", m.token, t.id)
            || !m
                .volumes
                .iter()
                .any(|v| v.name == t.volume && v.generation == t.generation)
            || t.command.is_empty()
            || t.command.len() > 64 * 1024
            || (!guest.is_empty() && archive::relative(&guest[1..]).is_err())
            || (t.maintenance
                && (t.command != "true"
                    || t.cwd != "/workspace"
                    || t.launch_requested
                    || t.launch_confirmed
                    || t.deadline_ms.is_some()))
            || (t.launch_confirmed && !t.launch_requested)
            || t.deadline_ms.is_some_and(|n| n <= 0)
            || (!t.maintenance && t.launch_requested != t.deadline_ms.is_some())
            || (t.timed_out && !t.launch_requested)
            || (t.cancellation_requested && !t.launch_requested)
            || (matches!(
                t.state,
                ProcessRecovery::Running | ProcessRecovery::Exited { .. }
            ) && !t.launch_requested)
        {
            return Err(bad());
        }
        if let ProcessRecovery::Unknown { reason } = &t.state {
            if reason.len() > 64 * 1024 {
                return Err(bad());
            }
        }
    }
    let mut ids = std::collections::BTreeSet::new();
    for s in &m.snapshots {
        if !lower_hex(&s.id, 32)
            || !lower_hex(&s.sha256, 64)
            || s.label.len() > 256
            || !ids.insert(&s.id)
        {
            return Err(bad());
        }
    }
    let mut removed = std::collections::BTreeSet::new();
    if m.removed_containers.len() > m.tasks.len()
        || m.removed_volumes.len() > m.volumes.len()
        || m.cleanup_failures.len() > TASK_LIMIT + SNAPSHOT_LIMIT + 2
        || m.cleanup_failures.iter().any(|s| s.len() > 4096)
        || (!m.cleanup_requested
            && (!m.removed_containers.is_empty()
                || !m.removed_volumes.is_empty()
                || !m.cleanup_failures.is_empty()))
    {
        return Err(bad());
    }
    for name in &m.removed_containers {
        if !removed.insert(name)
            || !m
                .tasks
                .iter()
                .any(|t| &t.resource == name && t.state.quiescent())
        {
            return Err(bad());
        }
    }
    removed.clear();
    for name in &m.removed_volumes {
        if !removed.insert(name) || !m.volumes.iter().any(|v| &v.name == name) {
            return Err(bad());
        }
    }
    Ok(())
}

impl IsolatedBackend {
    pub async fn open(
        config: IsolatedConfig,
        owner: &str,
        source: &Path,
        seed: SeedPolicy,
    ) -> Result<Arc<IsolatedWorkspace>> {
        let source = source.canonicalize()?;
        archive::validate_directory(&source)?;
        let directory = state_path(&config, owner, Some(&source))?;
        let lock = acquire(&directory, true)?;
        let engine: Arc<dyn Engine> =
            Arc::new(Docker::new(&config, directory.join("engine-config"))?);
        Self::initialize(config, owner, source, seed, directory, lock, engine).await
    }
    pub async fn reconnect(config: IsolatedConfig, owner: &str) -> Result<Arc<IsolatedWorkspace>> {
        let directory = state_path(&config, owner, None)?;
        let lock = acquire(&directory, false)?;
        let engine: Arc<dyn Engine> =
            Arc::new(Docker::new(&config, directory.join("engine-config"))?);
        Self::reconnect_with(config, owner, directory, lock, engine).await
    }
    async fn initialize(
        config: IsolatedConfig,
        owner: &str,
        source: PathBuf,
        seed: SeedPolicy,
        directory: PathBuf,
        lock: File,
        engine: Arc<dyn Engine>,
    ) -> Result<Arc<IsolatedWorkspace>> {
        // Safe handles read only explicitly allowed files, before any guest work.
        let archive = archive::seed(&source, &seed)?;
        let token = Uuid::new_v4().simple().to_string();
        let volume = format!("athena-v-{token}-1");
        let manifest = Manifest {
            version: 1,
            owner: owner.into(),
            token,
            session_label: hash(owner.as_bytes()),
            source,
            config_hash: hash(&serde_json::to_vec(&config)?),
            generation: 1,
            active_volume: volume.clone(),
            filesystem: FilesystemRecovery::Creating,
            volumes: vec![VolumeRecord {
                name: volume.clone(),
                generation: 1,
            }],
            tasks: vec![],
            snapshots: vec![],
            cleanup_requested: false,
            removed_containers: vec![],
            removed_volumes: vec![],
            cleanup_failures: vec![],
        };
        persist(&directory, &manifest)?;
        let workspace = Arc::new(IsolatedWorkspace {
            config,
            engine,
            directory,
            _lock: lock,
            manifest: Mutex::new(manifest),
        });
        let result = async {
            let mut m = workspace.manifest.lock().await;
            workspace.probe().await?;
            workspace.create_volume(&m, &volume, 1).await?;
            workspace.import(&mut m, &volume, 1, archive).await?;
            m.filesystem = FilesystemRecovery::Ready;
            persist(&workspace.directory, &m)?;
            Ok::<_, IsolatedError>(())
        }
        .await;
        if let Err(e) = result {
            let mut m = workspace.manifest.lock().await;
            m.filesystem = FilesystemRecovery::Unavailable {
                reason: e.to_string(),
            };
            let _ = persist(&workspace.directory, &m);
            return Err(e);
        }
        Ok(workspace)
    }
    async fn reconnect_with(
        config: IsolatedConfig,
        owner: &str,
        directory: PathBuf,
        lock: File,
        engine: Arc<dyn Engine>,
    ) -> Result<Arc<IsolatedWorkspace>> {
        let manifest = load(&directory)?;
        if manifest.owner != owner || manifest.config_hash != hash(&serde_json::to_vec(&config)?) {
            return Err(IsolatedError::OwnershipMismatch);
        }
        if directory.starts_with(&manifest.source) {
            return Err(IsolatedError::Unavailable(
                "bookkeeping is inside inspected source".into(),
            ));
        }
        let workspace = Arc::new(IsolatedWorkspace {
            config,
            engine,
            directory,
            _lock: lock,
            manifest: Mutex::new(manifest),
        });
        workspace.probe().await?;
        let mut m = workspace.manifest.lock().await;
        for i in 0..m.tasks.len() {
            if m.removed_containers.contains(&m.tasks[i].resource) {
                continue;
            }
            if workspace
                .directory
                .join(format!("cancel-{}", m.tasks[i].id))
                .try_exists()?
            {
                m.tasks[i].cancellation_requested = true;
            }
            if !matches!(m.tasks[i].state, ProcessRecovery::Exited { .. }) {
                m.tasks[i].state = match workspace.inspect_task(&m, &m.tasks[i]).await {
                    Ok(state) => state,
                    Err(e) => ProcessRecovery::Unknown {
                        reason: e.to_string(),
                    },
                };
            }
            if m.tasks[i].cancellation_requested {
                let _ = workspace.stop_index(&mut m, i).await;
            }
        }
        if m.filesystem.ready() {
            if let Err(e) = workspace
                .check_volume(&m, &m.active_volume, m.generation)
                .await
            {
                m.filesystem = FilesystemRecovery::Unavailable {
                    reason: e.to_string(),
                };
            }
        }
        persist(&workspace.directory, &m)?;
        let deadlines = m
            .tasks
            .iter()
            .filter(|t| {
                !t.maintenance
                    && !t.state.quiescent()
                    && !m.removed_containers.contains(&t.resource)
            })
            .filter_map(|t| t.deadline_ms.map(|d| (t.id.clone(), d)))
            .collect::<Vec<_>>();
        drop(m);
        for (id, deadline) in deadlines {
            workspace.monitor_deadline(id, deadline);
        }
        Ok(workspace)
    }
}

impl IsolatedWorkspace {
    fn check_context(&self, m: &Manifest, ctx: &ToolExecutionContext) -> Result<()> {
        if ctx.session_id != m.owner
            || ctx.worktree_path.is_some()
            || ctx.cwd.canonicalize().ok().as_ref() != Some(&m.source)
        {
            return Err(IsolatedError::OwnershipMismatch);
        }
        Ok(())
    }
    fn ready(m: &Manifest) -> Result<()> {
        if m.filesystem.ready() {
            Ok(())
        } else {
            Err(IsolatedError::Unavailable(format!(
                "filesystem is {:?}; explicit recovery required",
                m.filesystem
            )))
        }
    }
    async fn invoke(
        &self,
        args: Vec<String>,
        input: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Reply> {
        let r = self.engine.invoke(args, input, limit).await?;
        if r.code != Some(0) {
            return Err(IsolatedError::Unavailable(format!(
                "engine command failed ({:?}): {}",
                r.code,
                String::from_utf8_lossy(&r.stderr)
            )));
        }
        if !r.stdout_complete || !r.stderr_complete {
            return Err(IsolatedError::ProcessUnknown(
                "engine control response exceeded capture bound".into(),
            ));
        }
        Ok(r)
    }
    async fn probe(&self) -> Result<()> {
        let info: Value = serde_json::from_slice(
            &self
                .invoke(
                    vec!["info".into(), "--format".into(), "{{json .}}".into()],
                    None,
                    256 * 1024,
                )
                .await?
                .stdout,
        )?;
        if info.get("OSType").and_then(Value::as_str) != Some("linux") {
            return Err(IsolatedError::Unavailable(
                "only a local Linux Docker daemon is supported".into(),
            ));
        }
        let image: Value = serde_json::from_slice(
            &self
                .invoke(
                    vec!["image".into(), "inspect".into(), self.config.image.clone()],
                    None,
                    256 * 1024,
                )
                .await?
                .stdout,
        )?;
        let image = image
            .as_array()
            .and_then(|a| if a.len() == 1 { a.first() } else { None })
            .ok_or_else(|| IsolatedError::Unavailable("image inspection shape".into()))?;
        let volumes = image.pointer("/Config/Volumes");
        if image.get("Id").and_then(Value::as_str) != Some(self.config.image.as_str())
            || image.get("Os").and_then(Value::as_str) != Some("linux")
            || image.pointer("/Config/User").and_then(Value::as_str) != Some("1000:1000")
            || image.pointer("/Config/WorkingDir").and_then(Value::as_str) != Some("/workspace")
            || volumes.is_some_and(|v| !v.is_null() && v.as_object().is_none_or(|o| !o.is_empty()))
        {
            return Err(IsolatedError::Unavailable("local pinned image must be Linux, USER 1000:1000, WORKDIR /workspace, without declared volumes".into()));
        }
        Ok(())
    }
    fn labels(m: &Manifest, generation: u64) -> Vec<String> {
        vec![
            "--label".into(),
            format!("{LABEL_OWNER}={}", m.token),
            "--label".into(),
            format!("{LABEL_SESSION}={}", m.session_label),
            "--label".into(),
            format!("{LABEL_GENERATION}={generation}"),
        ]
    }
    fn check_labels(m: &Manifest, generation: u64, labels: &Value) -> Result<()> {
        if labels.get(LABEL_OWNER).and_then(Value::as_str) != Some(m.token.as_str())
            || labels.get(LABEL_SESSION).and_then(Value::as_str) != Some(m.session_label.as_str())
            || labels.get(LABEL_GENERATION).and_then(Value::as_str)
                != Some(generation.to_string().as_str())
        {
            return Err(IsolatedError::OwnershipMismatch);
        }
        Ok(())
    }
    async fn check_volume(&self, m: &Manifest, name: &str, generation: u64) -> Result<()> {
        if !m
            .volumes
            .iter()
            .any(|v| v.name == name && v.generation == generation)
        {
            return Err(IsolatedError::OwnershipMismatch);
        }
        let v: Value = serde_json::from_slice(
            &self
                .invoke(
                    vec!["volume".into(), "inspect".into(), name.into()],
                    None,
                    64 * 1024,
                )
                .await?
                .stdout,
        )?;
        let v = v
            .as_array()
            .and_then(|a| if a.len() == 1 { a.first() } else { None })
            .ok_or(IsolatedError::OwnershipMismatch)?;
        if v.get("Name").and_then(Value::as_str) != Some(name)
            || v.get("Driver").and_then(Value::as_str) != Some("local")
        {
            return Err(IsolatedError::OwnershipMismatch);
        }
        Self::check_labels(m, generation, &v["Labels"])
    }
    async fn create_volume(&self, m: &Manifest, name: &str, generation: u64) -> Result<()> {
        let mut args = vec![
            "volume".into(),
            "create".into(),
            "--driver".into(),
            "local".into(),
        ];
        args.extend(Self::labels(m, generation));
        args.push(name.into());
        self.invoke(args, None, 64 * 1024).await?;
        self.check_volume(m, name, generation).await
    }
    fn create_args(&self, m: &Manifest, task: &TaskRecord, volume: &str) -> Vec<String> {
        let c = &self.config;
        let mut args = vec!["create".into(), "--name".into(), task.resource.clone()];
        args.extend(Self::labels(m, task.generation));
        args.extend([
            "--network".into(),
            "none".into(),
            "--read-only".into(),
            "--cap-drop".into(),
            "ALL".into(),
            "--security-opt".into(),
            "no-new-privileges".into(),
            "--ipc".into(),
            "none".into(),
            "--pids-limit".into(),
            c.pids.to_string(),
            "--memory".into(),
            format!("{}m", c.memory_mb),
            "--memory-swap".into(),
            format!("{}m", c.memory_mb),
            "--cpus".into(),
            format!("{}.{:03}", c.cpu_millis / 1000, c.cpu_millis % 1000),
            "--user".into(),
            "1000:1000".into(),
            "--tmpfs".into(),
            format!("/tmp:rw,noexec,nosuid,size={}m", c.tmpfs_mb),
            "--mount".into(),
            format!("type=volume,src={volume},dst=/workspace"),
            "--workdir".into(),
            task.cwd.clone(),
            "--entrypoint".into(),
            "/bin/sh".into(),
            "--pull".into(),
            "never".into(),
            c.image.clone(),
            "-c".into(),
            task.command.clone(),
        ]);
        args
    }
    async fn new_task(
        &self,
        m: &mut Manifest,
        volume: &str,
        generation: u64,
        command: &str,
        cwd: &str,
        maintenance: bool,
    ) -> Result<usize> {
        if m.tasks.len() >= TASK_LIMIT {
            return Err(IsolatedError::Busy(
                "session command-record limit reached".into(),
            ));
        }
        self.check_volume(m, volume, generation).await?;
        let id = Uuid::new_v4().simple().to_string();
        m.tasks.push(TaskRecord {
            id: id.clone(),
            resource: format!("athena-c-{}-{id}", m.token),
            volume: volume.into(),
            generation,
            command: command.into(),
            cwd: cwd.into(),
            state: ProcessRecovery::Intent,
            timed_out: false,
            maintenance,
            launch_requested: false,
            launch_confirmed: false,
            cancellation_requested: false,
            deadline_ms: None,
        });
        let i = m.tasks.len() - 1;
        persist(&self.directory, m)?;
        let args = self.create_args(m, &m.tasks[i], volume);
        if let Err(e) = self.invoke(args, None, 64 * 1024).await {
            m.tasks[i].state = ProcessRecovery::Unknown {
                reason: e.to_string(),
            };
            let _ = persist(&self.directory, m);
            return Err(e);
        }
        let state = self.inspect_task(m, &m.tasks[i]).await?;
        if state != ProcessRecovery::Created {
            return Err(IsolatedError::ProcessUnknown(
                "new container is not in created state".into(),
            ));
        }
        m.tasks[i].state = state;
        persist(&self.directory, m)?;
        Ok(i)
    }
    async fn inspect_task(&self, m: &Manifest, task: &TaskRecord) -> Result<ProcessRecovery> {
        let raw: Value = serde_json::from_slice(
            &self
                .invoke(
                    vec![
                        "inspect".into(),
                        "--type".into(),
                        "container".into(),
                        task.resource.clone(),
                    ],
                    None,
                    256 * 1024,
                )
                .await?
                .stdout,
        )?;
        let v = raw
            .as_array()
            .and_then(|a| if a.len() == 1 { a.first() } else { None })
            .ok_or(IsolatedError::OwnershipMismatch)?;
        Self::check_labels(m, task.generation, &v["Config"]["Labels"])?;
        self.validate_restrictions(m, task, v)?;
        let state = &v["State"];
        match state["Status"].as_str() {
            Some("created") if state["Running"] == false && !task.launch_requested => {
                Ok(ProcessRecovery::Created)
            }
            Some("running" | "restarting" | "paused") => Ok(ProcessRecovery::Running),
            Some("exited" | "dead") if state["Running"] == false => {
                let code = state["ExitCode"]
                    .as_i64()
                    .and_then(|n| i32::try_from(n).ok())
                    .ok_or_else(|| {
                        IsolatedError::ProcessUnknown("missing actual guest exit status".into())
                    })?;
                Ok(ProcessRecovery::Exited { exit_code: code })
            }
            _ => Err(IsolatedError::ProcessUnknown(
                "unrecognized container lifecycle".into(),
            )),
        }
    }
    fn validate_restrictions(&self, m: &Manifest, task: &TaskRecord, v: &Value) -> Result<()> {
        let h = &v["HostConfig"];
        let c = &self.config;
        let volume = m
            .volumes
            .iter()
            .find(|v| v.generation == task.generation && v.name == task.volume)
            .ok_or(IsolatedError::OwnershipMismatch)?;
        let mounts = v["Mounts"]
            .as_array()
            .ok_or(IsolatedError::OwnershipMismatch)?;
        let no_items = |v: &Value| v.is_null() || v.as_array().is_some_and(Vec::is_empty);
        if h["NetworkMode"] != "none"
            || h["ReadonlyRootfs"] != true
            || h["Privileged"] != false
            || h["IpcMode"] != "none"
            || h["PidsLimit"].as_u64() != Some(c.pids as u64)
            || h["Memory"].as_u64() != Some(c.memory_mb as u64 * 1024 * 1024)
            || h["MemorySwap"].as_u64() != Some(c.memory_mb as u64 * 1024 * 1024)
            || h["NanoCpus"].as_u64() != Some(c.cpu_millis as u64 * 1_000_000)
            || h["CapDrop"] != json!(["ALL"])
            || h["SecurityOpt"] != json!(["no-new-privileges"])
            || !no_items(&h["Binds"])
            || !no_items(&h["Devices"])
            || !no_items(&h["DeviceRequests"])
            || h["PidMode"].as_str().is_some_and(|s| !s.is_empty())
            || h["UTSMode"].as_str().is_some_and(|s| !s.is_empty())
            || v["Config"]["User"] != "1000:1000"
            || v["Config"]["Image"] != c.image
            || v["Config"]["WorkingDir"] != task.cwd
            || h["Tmpfs"]["/tmp"] != format!("rw,noexec,nosuid,size={}m", c.tmpfs_mb)
            || mounts.len() != 1
            || mounts[0]["Type"] != "volume"
            || mounts[0]["Name"] != volume.name
            || mounts[0]["Destination"] != "/workspace"
            || mounts[0]["RW"] != true
        {
            return Err(IsolatedError::Unavailable(
                "engine did not confirm all requested container restrictions".into(),
            ));
        }
        Ok(())
    }
    async fn import(
        &self,
        m: &mut Manifest,
        volume: &str,
        generation: u64,
        bytes: Vec<u8>,
    ) -> Result<()> {
        let bytes = archive::normalize(&bytes)?;
        let i = self
            .new_task(m, volume, generation, "true", "/workspace", true)
            .await?;
        // Preserve the normalized archive's fixed unprivileged UID/GID. Docker
        // otherwise defaults copied files to root ownership.
        self.invoke(
            vec![
                "cp".into(),
                "-a".into(),
                "-".into(),
                format!("{}:/workspace", m.tasks[i].resource),
            ],
            Some(bytes),
            64 * 1024,
        )
        .await?;
        Ok(())
    }

    /// Reconnection never restarts a command. Current and older-generation
    /// processes are reported separately from the filesystem's recovery state.
    pub async fn recovery_report(&self) -> RecoveryReport {
        let m = self.manifest.lock().await;
        Self::report(&m, self.engine.evidence())
    }
    fn report(m: &Manifest, evidence: &str) -> RecoveryReport {
        RecoveryReport {
            backend: "isolated_docker".into(),
            evidence: evidence.into(),
            generation: m.generation,
            filesystem_recovery: m.filesystem.clone(),
            process_recovery: m
                .tasks
                .iter()
                .filter(|t| !t.maintenance)
                .map(|t| ProcessReport {
                    task_id: t.id.clone(),
                    generation: t.generation,
                    recovery: t.state.clone(),
                    timed_out: t.timed_out,
                    cancellation_requested: t.cancellation_requested,
                })
                .collect(),
            retained_containers: m
                .tasks
                .iter()
                .filter(|t| !m.removed_containers.contains(&t.resource))
                .map(|t| t.resource.clone())
                .collect(),
            retained_volumes: m
                .volumes
                .iter()
                .filter(|v| !m.removed_volumes.contains(&v.name))
                .map(|v| v.name.clone())
                .collect(),
            cleanup_requested: m.cleanup_requested,
            cleanup_failures: m.cleanup_failures.clone(),
        }
    }
    fn index(m: &Manifest, id: &str) -> Result<usize> {
        let i = m
            .tasks
            .iter()
            .position(|t| t.id == id && !t.maintenance)
            .ok_or(IsolatedError::OwnershipMismatch)?;
        if m.tasks[i].generation != m.generation {
            return Err(IsolatedError::StaleGeneration);
        }
        Ok(i)
    }
    async fn stop_index(&self, m: &mut Manifest, i: usize) -> Result<()> {
        let state = match self.inspect_task(m, &m.tasks[i]).await {
            Ok(v) => v,
            Err(e) => {
                m.tasks[i].state = ProcessRecovery::Unknown {
                    reason: e.to_string(),
                };
                persist(&self.directory, m)?;
                return Err(e);
            }
        };
        m.tasks[i].state = state;
        if !m.tasks[i].state.quiescent() {
            let result = self
                .invoke(
                    vec![
                        "kill".into(),
                        "--signal".into(),
                        "KILL".into(),
                        m.tasks[i].resource.clone(),
                    ],
                    None,
                    64 * 1024,
                )
                .await;
            // A racing natural exit is acceptable only after independent inspection.
            let mut terminal = false;
            for _ in 0..8 {
                match self.inspect_task(m, &m.tasks[i]).await {
                    Ok(state) if state.quiescent() => {
                        m.tasks[i].state = state;
                        terminal = true;
                        break;
                    }
                    _ => {}
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            if !terminal {
                let reason = format!(
                    "guest terminal state unproven after stop: {:?}",
                    result.err()
                );
                m.tasks[i].state = ProcessRecovery::Unknown {
                    reason: reason.clone(),
                };
                persist(&self.directory, m)?;
                return Err(IsolatedError::ProcessUnknown(reason));
            }
        }
        persist(&self.directory, m)?;
        Ok(())
    }
    pub async fn stop_all(&self) -> RecoveryReport {
        let mut m = self.manifest.lock().await;
        for i in 0..m.tasks.len() {
            if !m.tasks[i].maintenance && !m.removed_containers.contains(&m.tasks[i].resource) {
                let _ = self.stop_index(&mut m, i).await;
            }
        }
        Self::report(&m, self.engine.evidence())
    }
    /// Explicit disposal only after every guest is independently proven stopped.
    /// No force removal, unowned names, image removal or host-source deletion.
    /// Failure retains its resources and is reported; Drop never claims cleanup.
    pub async fn cleanup(&self) -> Result<RecoveryReport> {
        let mut m = self.manifest.lock().await;
        m.cleanup_requested = true;
        m.cleanup_failures.clear();
        m.filesystem = FilesystemRecovery::Unavailable {
            reason: "explicit resource cleanup requested".into(),
        };
        persist(&self.directory, &m)?;
        for i in 0..m.tasks.len() {
            if !m.removed_containers.contains(&m.tasks[i].resource) {
                if let Err(e) = self.stop_index(&mut m, i).await {
                    m.cleanup_failures
                        .push(e.to_string().chars().take(4096).collect());
                }
            }
        }
        if !m.cleanup_failures.is_empty() {
            persist(&self.directory, &m)?;
            return Ok(Self::report(&m, self.engine.evidence()));
        }
        for i in 0..m.tasks.len() {
            let name = m.tasks[i].resource.clone();
            if m.removed_containers.contains(&name) {
                continue;
            }
            let result = async {
                self.inspect_task(&m, &m.tasks[i]).await?;
                self.invoke(vec!["rm".into(), name.clone()], None, 64 * 1024)
                    .await?;
                Ok::<_, IsolatedError>(())
            }
            .await;
            match result {
                Ok(()) => m.removed_containers.push(name),
                Err(e) => m
                    .cleanup_failures
                    .push(e.to_string().chars().take(4096).collect()),
            }
            persist(&self.directory, &m)?;
        }
        for i in 0..m.volumes.len() {
            let v = m.volumes[i].clone();
            if m.removed_volumes.contains(&v.name) {
                continue;
            }
            let result = async {
                self.check_volume(&m, &v.name, v.generation).await?;
                self.invoke(
                    vec!["volume".into(), "rm".into(), v.name.clone()],
                    None,
                    64 * 1024,
                )
                .await?;
                Ok::<_, IsolatedError>(())
            }
            .await;
            match result {
                Ok(()) => m.removed_volumes.push(v.name),
                Err(e) => m
                    .cleanup_failures
                    .push(e.to_string().chars().take(4096).collect()),
            }
            persist(&self.directory, &m)?;
        }
        Ok(Self::report(&m, self.engine.evidence()))
    }
    /// A snapshot is a validated bounded archive outside the guest; it does not
    /// capture process memory or roll back effects outside the guest volume.
    pub async fn snapshot(&self, label: &str) -> Result<String> {
        let mut m = self.manifest.lock().await;
        Self::ready(&m)?;
        if label.len() > 256 {
            return Err(IsolatedError::InvalidState(
                "snapshot label too long".into(),
            ));
        }
        if m.snapshots.len() >= SNAPSHOT_LIMIT {
            return Err(IsolatedError::Busy("snapshot limit reached".into()));
        }
        self.require_quiescent(&mut m).await?;
        let volume = m.active_volume.clone();
        let generation = m.generation;
        let i = self
            .new_task(&mut m, &volume, generation, "true", "/workspace", true)
            .await?;
        let bytes = self
            .invoke(
                vec![
                    "cp".into(),
                    format!("{}:/workspace/.", m.tasks[i].resource),
                    "-".into(),
                ],
                None,
                archive::ARCHIVE_LIMIT,
            )
            .await?
            .stdout;
        let bytes = archive::normalize(&bytes)?;
        let id = Uuid::new_v4().simple().to_string();
        let mut f = private_file(&self.directory.join(format!("{id}.tar")), true)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        m.snapshots.push(SnapshotRecord {
            id: id.clone(),
            sha256: hash(&bytes),
            label: label.into(),
        });
        persist(&self.directory, &m)?;
        Ok(id)
    }
    async fn require_quiescent(&self, m: &mut Manifest) -> Result<()> {
        for i in 0..m.tasks.len() {
            m.tasks[i].state = match self.inspect_task(m, &m.tasks[i]).await {
                Ok(v) => v,
                Err(e) => ProcessRecovery::Unknown {
                    reason: e.to_string(),
                },
            };
        }
        persist(&self.directory, m)?;
        if m.tasks.iter().any(|t| !t.state.quiescent()) {
            return Err(IsolatedError::Busy(
                "stop all owned processes and prove terminal state before filesystem operations"
                    .into(),
            ));
        }
        Ok(())
    }
    /// Restore always allocates a new volume/generation. An interrupted import
    /// remains visibly Restoring; reconnect does not repeat it or any command.
    pub async fn restore(&self, snapshot_id: &str) -> Result<RecoveryReport> {
        let mut m = self.manifest.lock().await;
        if m.cleanup_requested {
            return Err(IsolatedError::Unavailable(
                "resource cleanup was requested".into(),
            ));
        }
        let snapshot = m
            .snapshots
            .iter()
            .find(|s| s.id == snapshot_id)
            .cloned()
            .ok_or_else(|| IsolatedError::InvalidState("unknown snapshot".into()))?;
        let mut bytes = Vec::new();
        archive::regular_file(&self.directory.join(format!("{}.tar", snapshot.id)))?
            .take(archive::ARCHIVE_LIMIT as u64 + 1)
            .read_to_end(&mut bytes)?;
        if hash(&bytes) != snapshot.sha256 {
            return Err(IsolatedError::InvalidState(
                "snapshot digest mismatch".into(),
            ));
        }
        let bytes = archive::normalize(&bytes)?;
        self.require_quiescent(&mut m).await?;
        if m.volumes.len() >= SNAPSHOT_LIMIT + 2 {
            return Err(IsolatedError::Busy("retained volume limit reached".into()));
        }
        let generation = m
            .generation
            .checked_add(1)
            .ok_or_else(|| IsolatedError::InvalidState("generation overflow".into()))?;
        let volume = format!("athena-v-{}-{}", m.token, Uuid::new_v4().simple());
        m.volumes.push(VolumeRecord {
            name: volume.clone(),
            generation,
        });
        m.filesystem = FilesystemRecovery::Restoring {
            snapshot_id: snapshot_id.into(),
            candidate_volume: volume.clone(),
            next_generation: generation,
        };
        persist(&self.directory, &m)?;
        self.create_volume(&m, &volume, generation).await?;
        self.import(&mut m, &volume, generation, bytes).await?;
        let old_volume = m.active_volume.clone();
        let old_generation = m.generation;
        m.active_volume = volume.clone();
        m.generation = generation;
        m.filesystem = FilesystemRecovery::Restored {
            snapshot_id: snapshot_id.into(),
        };
        if let Err(e) = persist(&self.directory, &m) {
            m.active_volume = old_volume;
            m.generation = old_generation;
            m.filesystem = FilesystemRecovery::Restoring {
                snapshot_id: snapshot_id.into(),
                candidate_volume: volume,
                next_generation: generation,
            };
            return Err(e);
        }
        Ok(Self::report(&m, self.engine.evidence()))
    }
    pub fn toolset(self: &Arc<Self>) -> Arc<dyn ToolsetProvider> {
        Arc::new(BoundToolset(self.clone()))
    }
}

struct BoundToolset(Arc<IsolatedWorkspace>);
#[async_trait]
impl ToolsetProvider for BoundToolset {
    fn tools_for_strategy(&self, _: EditStrategy) -> Vec<Arc<dyn Tool>> {
        [Kind::Shell, Kind::Output, Kind::Kill]
            .into_iter()
            .map(|kind| {
                Arc::new(GuestTool {
                    workspace: self.0.clone(),
                    kind,
                }) as Arc<dyn Tool>
            })
            .collect()
    }
    async fn snapshot_workspace(
        &self,
        cwd: &Path,
        label: &str,
    ) -> std::result::Result<String, AthenaError> {
        self.check_cwd(cwd).await?;
        self.0.snapshot(label).await.map_err(tool_error)
    }
    async fn restore_snapshot(&self, cwd: &Path, id: &str) -> std::result::Result<(), AthenaError> {
        self.check_cwd(cwd).await?;
        self.0.restore(id).await.map(|_| ()).map_err(tool_error)
    }
    async fn generate_repo_map(&self, _: &Path) -> std::result::Result<String, AthenaError> {
        Err(tool_error(IsolatedError::Unavailable(
            "native repository map is unsupported_in_backend".into(),
        )))
    }
    async fn collect_diagnostics(
        &self,
        _: &Path,
        _: &[PathBuf],
    ) -> std::result::Result<Vec<DiagnosticEntry>, AthenaError> {
        Err(tool_error(IsolatedError::Unavailable(
            "native diagnostics are unsupported_in_backend".into(),
        )))
    }
}
impl BoundToolset {
    async fn check_cwd(&self, cwd: &Path) -> std::result::Result<(), AthenaError> {
        if cwd.canonicalize().ok().as_ref() != Some(&self.0.manifest.lock().await.source) {
            return Err(tool_error(IsolatedError::OwnershipMismatch));
        }
        Ok(())
    }
}
#[derive(Clone, Copy)]
enum Kind {
    Shell,
    Output,
    Kill,
}
struct GuestTool {
    workspace: Arc<IsolatedWorkspace>,
    kind: Kind,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ShellArgs {
    command: String,
    cwd: Option<String>,
    timeout_ms: Option<u64>,
    #[serde(default)]
    background: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskArgs {
    task_id: String,
}
#[async_trait]
impl Tool for GuestTool {
    fn schema(&self) -> ToolSchema {
        let (name,description,input_schema)=match self.kind {
            Kind::Shell=>("shell","Execute only inside this session's isolated guest workspace. cwd is guest-relative. No host execution fallback.",json!({"type":"object","properties":{"command":{"type":"string"},"cwd":{"type":"string"},"timeout_ms":{"type":"integer"},"background":{"type":"boolean"}},"required":["command"],"additionalProperties":false})),
            Kind::Output=>("shell_output","Inspect a durable task owned by this isolated session and generation.",json!({"type":"object","properties":{"task_id":{"type":"string"}},"required":["task_id"],"additionalProperties":false})),
            Kind::Kill=>("shell_kill","Stop and independently inspect an owned isolated guest task. Repeated stop is safe.",json!({"type":"object","properties":{"task_id":{"type":"string"}},"required":["task_id"],"additionalProperties":false})),
        };
        ToolSchema {
            name: name.into(),
            description: description.into(),
            input_schema,
            defer_loading: false,
            read_only: false,
        }
    }
    async fn execute(
        &self,
        args: Value,
        ctx: &ToolExecutionContext,
    ) -> std::result::Result<ToolOutput, AthenaError> {
        {
            let m = self.workspace.manifest.lock().await;
            self.workspace.check_context(&m, ctx).map_err(tool_error)?;
        }
        match self.kind {
            Kind::Shell => {
                let args: ShellArgs = serde_json::from_value(args)
                    .map_err(|e| tool_error(IsolatedError::InvalidState(e.to_string())))?;
                if args.command.is_empty() || args.command.len() > 64 * 1024 {
                    return Err(tool_error(IsolatedError::InvalidState(
                        "command length outside supported bound".into(),
                    )));
                }
                let cwd =
                    archive::relative(args.cwd.as_deref().unwrap_or(".")).map_err(tool_error)?;
                let cwd = if cwd.is_empty() {
                    "/workspace".into()
                } else {
                    format!("/workspace/{cwd}")
                };
                super::shell::approve_if_needed(&args.command, ctx).await?;
                self.workspace
                    .run(
                        &args.command,
                        &cwd,
                        args.timeout_ms.unwrap_or(30_000).clamp(1, 60_000),
                        args.background,
                    )
                    .await
                    .map_err(tool_error)
            }
            Kind::Output | Kind::Kill => {
                let args: TaskArgs = serde_json::from_value(args)
                    .map_err(|e| tool_error(IsolatedError::InvalidState(e.to_string())))?;
                let mut m = self.workspace.manifest.lock().await;
                let i = IsolatedWorkspace::index(&m, &args.task_id).map_err(tool_error)?;
                if matches!(self.kind, Kind::Kill) {
                    self.workspace
                        .stop_index(&mut m, i)
                        .await
                        .map_err(tool_error)?;
                } else {
                    m.tasks[i].state = match self.workspace.inspect_task(&m, &m.tasks[i]).await {
                        Ok(v) => v,
                        Err(e) => {
                            m.tasks[i].state = ProcessRecovery::Unknown {
                                reason: e.to_string(),
                            };
                            persist(&self.workspace.directory, &m).map_err(tool_error)?;
                            return Err(tool_error(e));
                        }
                    };
                    persist(&self.workspace.directory, &m).map_err(tool_error)?;
                }
                self.workspace.task_output(&m, i).await.map_err(tool_error)
            }
        }
    }
}
impl IsolatedWorkspace {
    async fn run(
        self: &Arc<Self>,
        command: &str,
        cwd: &str,
        timeout_ms: u64,
        background: bool,
    ) -> Result<ToolOutput> {
        let mut m = self.manifest.lock().await;
        Self::ready(&m)?;
        let volume = m.active_volume.clone();
        let generation = m.generation;
        let i = self
            .new_task(&mut m, &volume, generation, command, cwd, false)
            .await?;
        let id = m.tasks[i].id.clone();
        let deadline = chrono::Utc::now()
            .timestamp_millis()
            .checked_add(timeout_ms as i64)
            .ok_or_else(|| IsolatedError::InvalidState("deadline overflow".into()))?;
        m.tasks[i].launch_requested = true;
        m.tasks[i].deadline_ms = Some(deadline);
        m.tasks[i].state = ProcessRecovery::Intent;
        persist(&self.directory, &m)?;
        // Cancellation owns cleanup of this specific durable task. It never
        // guesses a host PID or treats a killed Docker client as a stopped job.
        let mut cancel = CancelOnDrop {
            workspace: self.clone(),
            id: id.clone(),
            armed: true,
        };
        if let Err(e) = self
            .invoke(
                vec!["start".into(), m.tasks[i].resource.clone()],
                None,
                64 * 1024,
            )
            .await
        {
            m.tasks[i].state = ProcessRecovery::Unknown {
                reason: e.to_string(),
            };
            persist(&self.directory, &m)?;
            return Err(e);
        }
        m.tasks[i].launch_confirmed = true;
        m.tasks[i].state = ProcessRecovery::Running;
        persist(&self.directory, &m)?;
        if background {
            let out = self.task_output(&m, i).await?;
            cancel.armed = false;
            drop(m);
            self.monitor_deadline(id, deadline);
            return Ok(out);
        }
        drop(m);
        loop {
            let mut m = self.manifest.lock().await;
            let i = Self::index(&m, &id)?;
            match self.inspect_task(&m, &m.tasks[i]).await {
                Ok(v) => m.tasks[i].state = v,
                Err(e) => {
                    m.tasks[i].state = ProcessRecovery::Unknown {
                        reason: e.to_string(),
                    };
                    persist(&self.directory, &m)?;
                    return Err(e);
                }
            }
            if !m.tasks[i].state.quiescent() && chrono::Utc::now().timestamp_millis() >= deadline {
                m.tasks[i].timed_out = true;
                persist(&self.directory, &m)?;
                self.stop_index(&mut m, i).await?;
            }
            if m.tasks[i].state.quiescent() {
                persist(&self.directory, &m)?;
                let out = self.task_output(&m, i).await?;
                cancel.armed = false;
                return Ok(out);
            }
            persist(&self.directory, &m)?;
            drop(m);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    fn monitor_deadline(self: &Arc<Self>, id: String, deadline: i64) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let wait = deadline
                .saturating_sub(chrono::Utc::now().timestamp_millis())
                .max(0) as u64;
            tokio::time::sleep(Duration::from_millis(wait.min(60_000))).await;
            let Some(w) = weak.upgrade() else {
                return;
            };
            let mut m = w.manifest.lock().await;
            let Some(i) = m.tasks.iter().position(|t| t.id == id && !t.maintenance) else {
                return;
            };
            let state = w.inspect_task(&m, &m.tasks[i]).await;
            match state {
                Ok(state) if state.quiescent() => {
                    m.tasks[i].state = state;
                }
                _ => {
                    m.tasks[i].timed_out = true;
                    let _ = w.stop_index(&mut m, i).await;
                }
            }
            let _ = persist(&w.directory, &m);
        });
    }
    async fn task_output(&self, m: &Manifest, i: usize) -> Result<ToolOutput> {
        let task = &m.tasks[i];
        // Inspect proves identity before logs. Neither task ID nor a user supplied
        // resource name is ever passed directly to an engine operation.
        let observed = self.inspect_task(m, task).await?;
        let logs = self
            .engine
            .invoke(vec!["logs".into(), task.resource.clone()], None, 128 * 1024)
            .await;
        let code = match observed {
            ProcessRecovery::Exited { exit_code } => Some(exit_code),
            _ => None,
        };
        let (stdout, stderr, stdout_complete, stderr_complete, capture_error) = match logs {
            Ok(logs) if logs.code == Some(0) => (
                String::from_utf8_lossy(&logs.stdout).into_owned(),
                String::from_utf8_lossy(&logs.stderr).into_owned(),
                logs.stdout_complete,
                logs.stderr_complete,
                None,
            ),
            Ok(logs) => (
                String::new(),
                String::from_utf8_lossy(&logs.stderr).into_owned(),
                false,
                false,
                Some(format!("log transport exit {:?}", logs.code)),
            ),
            Err(e) => (
                String::new(),
                String::new(),
                false,
                false,
                Some(e.to_string()),
            ),
        };
        let metadata = json!({"backend":"isolated_docker","evidence":self.engine.evidence(),"task_id":task.id,"generation":task.generation,"command":task.command,"cwd":task.cwd,
            "exit_code":code,"success":code.map(|c|c==0&&!task.timed_out&&capture_error.is_none()),"timed_out":task.timed_out,"cancellation_requested":task.cancellation_requested,"running":matches!(observed,ProcessRecovery::Running),"process_recovery":observed,"stdout":stdout,"stderr":stderr,
            "stdout_complete":stdout_complete,"stderr_complete":stderr_complete,"capture_error":capture_error,"output_complete":code.is_some()&&stdout_complete&&stderr_complete&&capture_error.is_none()});
        Ok(ToolOutput{output:format!("{stdout}{stderr}\n[isolated task {}: exit={code:?}, timed_out={}, output_complete={}]",task.id,task.timed_out,metadata["output_complete"]),is_error:task.timed_out||code.is_some_and(|c|c!=0)||capture_error.is_some(),metadata:metadata.as_object().unwrap().iter().map(|(k,v)|(k.clone(),v.clone())).collect()})
    }
}

struct CancelOnDrop {
    workspace: Arc<IsolatedWorkspace>,
    id: String,
    armed: bool,
}
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Synchronous, bounded intent survives runtime shutdown before the
        // asynchronous cleanup gets polled. The trusted directory is external.
        let marker = self.workspace.directory.join(format!("cancel-{}", self.id));
        match private_file(&marker, true).and_then(|mut f| {
            f.write_all(b"cancel requested\n")?;
            f.sync_all()?;
            Ok(())
        }) {
            Ok(()) => {}
            Err(IsolatedError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => tracing::error!("could not persist isolated cancellation intent: {e}"),
        }
        let w = self.workspace.clone();
        let id = self.id.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let mut m = w.manifest.lock().await;
                let Some(i) = m.tasks.iter().position(|t| t.id == id && !t.maintenance) else {
                    return;
                };
                m.tasks[i].cancellation_requested = true;
                m.tasks[i].state = ProcessRecovery::Unknown {
                    reason: "foreground future interrupted; terminal state not yet proven".into(),
                };
                let _ = persist(&w.directory, &m);
                let _ = w.stop_index(&mut m, i).await;
            });
        }
    }
}

#[cfg(test)]
mod tests;
