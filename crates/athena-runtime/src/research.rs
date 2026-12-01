//! Research policy and pre-open storage checks. No migrations or writable opens.
use std::{io::Read, path::{Component, Path, PathBuf}};
use athena_contract::{AthenaError, ModelTarget, WireProtocol};
use rusqlite::{Connection, OpenFlags};

#[derive(Clone, Debug)]
pub struct PersistedSessionScope {
    pub session_id: String,
    pub cwd: PathBuf,
    pub research_mode: bool,
}

fn unavailable(message: impl Into<String>) -> AthenaError {
    AthenaError::Config(format!("research safety: {}", message.into()))
}

pub fn validate_target(target: &ModelTarget) -> Result<(), AthenaError> {
    if target.wire_protocol == WireProtocol::CliBridge {
        return Err(unavailable("provider-native CLI/SDK tools cannot be constrained; this transport is unavailable"));
    }
    Ok(())
}

/// Resolve existing aliases before processing subsequent '..', without creating
/// the missing suffix. Case folding is for Windows path comparison only.
pub fn canonical_candidate(path: &Path) -> Result<PathBuf, AthenaError> {
    let absolute = if path.is_absolute() { path.to_owned() } else { std::env::current_dir()?.join(path) };
    #[cfg(windows)]
    if matches!(path.components().next(), Some(Component::Prefix(_))) && !path.is_absolute() {
        return Err(unavailable("drive-relative storage paths are not supported"));
    }
    let mut result = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {},
            Component::ParentDir => { result.pop(); },
            _ => result.push(component.as_os_str()),
        }
        match std::fs::symlink_metadata(&result) {
            Ok(_) => result = std::fs::canonicalize(&result)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {},
            Err(e) => return Err(e.into()),
        }
    }
    #[cfg(windows)]
    {
        let text = result.to_string_lossy().replace('/', "\\");
        let text = if let Some(unc) = text.strip_prefix("\\\\?\\UNC\\") { format!("\\\\{unc}") }
            else { text.strip_prefix("\\\\?\\").unwrap_or(&text).to_owned() };
        Ok(PathBuf::from(text.to_lowercase()))
    }
    #[cfg(not(windows))]
    Ok(result)
}

fn reject_hard_link(path: &Path) -> Result<(), AthenaError> {
    if !path.is_file() { return Ok(()); }
    #[cfg(unix)]
    { use std::os::unix::fs::MetadataExt;
      if std::fs::metadata(path)?.nlink() > 1 { return Err(unavailable("bookkeeping file has multiple hard links")); }
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        #[repr(C)] struct Info { attributes:u32, created:[u32;2], accessed:[u32;2], written:[u32;2], volume:u32, size_high:u32, size_low:u32, links:u32, index_high:u32, index_low:u32 }
        #[link(name="kernel32")]
        unsafe extern "system" { fn GetFileInformationByHandle(handle:*mut std::ffi::c_void, info:*mut Info)->i32; }
        let file = std::fs::File::open(path)?;
        let mut info: Info = unsafe { std::mem::zeroed() };
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 { return Err(std::io::Error::last_os_error().into()); }
        if info.links > 1 { return Err(unavailable("bookkeeping file has multiple hard links")); }
    }
    Ok(())
}

/// Protect main files and all SQLite sidecars, including existing aliases.
pub fn validate_storage_outside(paths: &[PathBuf], roots: &[PathBuf]) -> Result<(), AthenaError> {
    let roots = roots.iter().map(|p| canonical_candidate(p)).collect::<Result<Vec<_>,_>>()?;
    for path in paths {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut raw = path.as_os_str().to_os_string(); raw.push(suffix);
            let candidate = PathBuf::from(raw);
            let resolved = canonical_candidate(&candidate)?;
            if roots.iter().any(|root| resolved.starts_with(root)) {
                return Err(unavailable(format!("bookkeeping must be outside inspected workspace: {}", candidate.display())));
            }
            if !roots.is_empty() { reject_hard_link(&candidate)?; }
        }
    }
    Ok(())
}

fn nonempty_file(path: &Path) -> Result<bool, AthenaError> {
    match path.metadata() {
        Ok(metadata) => Ok(metadata.len() > 0),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(unavailable(format!("cannot inspect sidecar {}: {error}", path.display()))),
    }
}

fn local_database_uri(path: &Path, parameters: &str) -> Result<String, AthenaError> {
    let absolute = std::fs::canonicalize(path)?;
    let raw = absolute.to_string_lossy().replace('\\', "/");
    if raw.starts_with("//?/UNC/") || raw.starts_with("//") && !raw.starts_with("//?/") {
        return Err(unavailable("UNC state databases are unavailable for no-write policy inspection; use a local external data directory"));
    }
    let raw = raw.strip_prefix("//?/").unwrap_or(&raw);
    let mut uri = String::from("file:");
    for byte in raw.as_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-_.:".contains(byte) { uri.push(*byte as char); }
        else { uri.push_str(&format!("%{byte:02X}")); }
    }
    uri.push('?');
    uri.push_str(parameters);
    Ok(uri)
}

#[cfg(windows)]
fn clean_database_read_guard(path: &Path) -> Result<std::fs::File, AthenaError> {
    use std::os::windows::fs::OpenOptionsExt;
    // FILE_SHARE_READ excludes existing and future write/delete handles,
    // including SQLite's main-file handle, until this guard is dropped.
    std::fs::OpenOptions::new().read(true).share_mode(1).open(path)
        .map_err(|error| unavailable(format!("cannot exclude concurrent state writers for no-write WAL inspection: {error}")))
}

#[cfg(windows)]
fn pin_live_wal_sidecars(path: &Path) -> Result<(std::fs::File, std::fs::File), AthenaError> {
    use std::os::windows::fs::OpenOptionsExt;
    let pin = |suffix: &str| {
        let sidecar = PathBuf::from(format!("{}{suffix}", path.display()));
        // FILE_SHARE_READ | FILE_SHARE_WRITE permits normal SQLite locking and
        // writers, while withholding FILE_SHARE_DELETE pins the existing file.
        std::fs::OpenOptions::new().read(true).share_mode(3).open(&sidecar)
            .map_err(|error| unavailable(format!("cannot pin existing state sidecar {}: {error}", sidecar.display())))
    };
    let wal = pin("-wal")?;
    let shm = pin("-shm")?;
    // Check after both opens: no CREATE/recovery attempt is allowed if a last
    // writer closed between the initial observation and these read-only pins.
    if wal.metadata()?.len() < 32 || shm.metadata()?.len() < 32768 {
        return Err(unavailable("live WAL sidecars changed or require recovery; retry after other processes close"));
    }
    Ok((wal, shm))
}

#[cfg(windows)]
fn inspect_clean_wal_copy<T>(path: &Path, read: &impl Fn(&Connection) -> Result<T, AthenaError>) -> Result<T, AthenaError> {
    const MAX_DATABASE_BYTES: u64 = 128 * 1024 * 1024;
    let mut guard = clean_database_read_guard(path)?;
    // Recheck after writer exclusion. An earlier absent/empty WAL observation
    // alone is not a safe snapshot: a writer could have committed meanwhile.
    if nonempty_file(&PathBuf::from(format!("{}-wal", path.display())))?
        || PathBuf::from(format!("{}-journal", path.display())).try_exists()? {
        return Err(unavailable("state changed before clean WAL inspection; retry after other processes close"));
    }
    let length = guard.metadata()?.len();
    if !(100..=MAX_DATABASE_BYTES).contains(&length) {
        return Err(unavailable("clean WAL state must be a valid database no larger than 128 MiB for no-write inspection"));
    }
    let mut contents = vec![0_u8; length as usize];
    guard.read_exact(&mut contents)?;
    let mut extra = [0_u8; 1];
    if guard.read(&mut extra)? != 0 || !contents.starts_with(b"SQLite format 3\0")
        || contents[18..20] != [2, 2] {
        return Err(unavailable("invalid or changing clean WAL state database"));
    }
    // SQLite documents this copy-only conversion for sqlite3_deserialize.
    // Original main/WAL/SHM files are never opened by SQLite in this branch.
    contents[18] = 1;
    contents[19] = 1;
    let conn = Connection::open_in_memory().map_err(|error| unavailable(error.to_string()))?;
    // At most two 128 MiB buffers coexist briefly; release the Rust copy before
    // querying. FREEONCLOSE transfers allocation ownership on success AND error.
    let code = unsafe {
        let allocation = rusqlite::ffi::sqlite3_malloc64(length);
        if allocation.is_null() { return Err(unavailable("cannot allocate clean WAL inspection snapshot")); }
        std::ptr::copy_nonoverlapping(contents.as_ptr(), allocation.cast::<u8>(), length as usize);
        drop(contents);
        rusqlite::ffi::sqlite3_deserialize(conn.handle(), c"main".as_ptr(), allocation.cast(), length as i64, length as i64,
            rusqlite::ffi::SQLITE_DESERIALIZE_READONLY | rusqlite::ffi::SQLITE_DESERIALIZE_FREEONCLOSE)
    };
    if code != rusqlite::ffi::SQLITE_OK {
        return Err(unavailable(format!("cannot inspect clean WAL snapshot: {}", rusqlite::ffi::Error::new(code))));
    }
    let result = read(&conn);
    // Keep writer exclusion through all copy queries, not merely the read.
    drop(conn);
    drop(guard);
    result
}

#[cfg(not(windows))]
fn inspect_clean_wal_copy<T>(_: &Path, _: &impl Fn(&Connection) -> Result<T, AthenaError>) -> Result<T, AthenaError> {
    Err(unavailable("clean WAL policy inspection without writable sidecars is unavailable on this platform; a proven writer-excluding snapshot is required"))
}

#[cfg(windows)]
fn inspect_detached_wal_readonly<T>(path: &Path, read: &impl Fn(&Connection) -> Result<T, AthenaError>) -> Result<T, AthenaError> {
    use std::os::windows::fs::OpenOptionsExt;
    const MAX_PRIVATE_WAL_BYTES: u64 = 128 * 1024 * 1024;
    // Exclude already-open and future writable handles, and pin the main file
    // before observing its WAL. These handles remain alive until SQLite closes.
    let main_guard = clean_database_read_guard(path)?;
    let wal_path = PathBuf::from(format!("{}-wal", path.display()));
    let wal_guard = clean_database_read_guard(&wal_path)?;
    let shm_path = PathBuf::from(format!("{}-shm", path.display()));
    let shm_guard = match std::fs::OpenOptions::new().read(true).share_mode(1).open(&shm_path) {
        Ok(file) => Some(file),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(unavailable(format!("cannot pin detached WAL index: {error}"))),
    };
    if !(512..=MAX_PRIVATE_WAL_BYTES).contains(&main_guard.metadata()?.len())
        || !(32..=MAX_PRIVATE_WAL_BYTES).contains(&wal_guard.metadata()?.len())
        || PathBuf::from(format!("{}-journal", path.display())).try_exists()? {
        return Err(unavailable("detached WAL inspection requires valid main/WAL files no larger than 128 MiB each and no rollback journal"));
    }
    // The normal Windows VFS cannot take an exclusive lock through a readonly
    // handle. win32-none is SQLite's VFS for externally excluded access: only
    // the held OS sharing guards supply exclusion here. URI nolock=1 is NOT
    // equivalent (it disables WAL support), and is deliberately not used.
    let uri = local_database_uri(path, "mode=ro&vfs=win32-none")?;
    let conn = Connection::open_with_flags(uri, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI | OpenFlags::SQLITE_OPEN_NO_MUTEX)
        .map_err(|error| unavailable(format!("cannot open detached WAL read-only: {error}")))?;
    // This must precede every schema read. In the bundled SQLite pagerOpenWal,
    // exclusive locking takes the database lock and passes bNoShm=1 to
    // sqlite3WalOpen, selecting WAL_HEAPMEMORY_MODE. SQLite validates the real
    // WAL's salts, checksums, commits and truncation in its private heap index;
    // neither a missing nor an incomplete SHM file is created or repaired.
    // The WAL guard also denies the VFS's initial writable WAL open, forcing
    // its read-only fallback against the already-pinned existing file.
    let mode: String = conn.query_row("PRAGMA locking_mode=EXCLUSIVE", [], |row| row.get(0))
        .map_err(|error| unavailable(format!("detached WAL private recovery is unavailable: {error}")))?;
    if mode != "exclusive" { return Err(unavailable("detached WAL private recovery requires exclusive locking")); }
    conn.execute_batch("PRAGMA query_only=ON; PRAGMA temp_store=MEMORY")
        .map_err(|error| unavailable(format!("cannot constrain detached WAL query: {error}")))?;
    let result = read(&conn);
    drop(conn);
    drop(shm_guard);
    drop(wal_guard);
    drop(main_guard);
    result
}

#[cfg(not(windows))]
fn inspect_detached_wal_readonly<T>(_: &Path, _: &impl Fn(&Connection) -> Result<T, AthenaError>) -> Result<T, AthenaError> {
    Err(unavailable("detached WAL inspection requires proven writer exclusion, which is unavailable on this platform"))
}

/// Live WAL inspection uses the bundled VFS's readonly_shm=1, reading committed
/// WAL records without an immutable/stale-main fallback. Windows also pins both
/// existing sidecars against deletion through the query. Clean WAL databases
/// use a writer-excluded, bounded in-memory copy on Windows; other platforms
/// fail closed for that lifecycle until equivalent writer exclusion is supplied.
/// A missing/truncated SHM uses writer-excluded, read-only exclusive locking
/// and SQLite's private heap WAL index on Windows; other platforms fail closed.
/// The bundled VFS may reconstruct a detached/uninitialized wal-index in private
/// heap memory (SQLITE_READONLY_CANTINIT); this never retries a writable open.
pub fn inspect_persisted_scopes_readonly(path: &Path) -> Result<Vec<PersistedSessionScope>, AthenaError> {
    inspect_readonly(path, read_persisted_scopes).map(Option::unwrap_or_default)
}

pub(crate) fn inspect_readonly<T>(path: &Path, read: impl Fn(&Connection) -> Result<T, AthenaError>) -> Result<Option<T>, AthenaError> {
    if !path.exists() {
        for suffix in ["-wal", "-shm", "-journal"] {
            if PathBuf::from(format!("{}{suffix}", path.display())).exists() { return Err(unavailable("state sidecars exist without a main database")); }
        }
        return Ok(None);
    }
    if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
        return Err(unavailable("state database leaf aliases are unavailable; use its physical external path"));
    }
    let wal = PathBuf::from(format!("{}-wal", path.display()));
    let shm = PathBuf::from(format!("{}-shm", path.display()));
    let has_wal = nonempty_file(&wal)?;
    if has_wal && path.metadata()?.len() < 512 {
        return Err(unavailable("current WAL has no valid main database"));
    }
    let uri = local_database_uri(path, "mode=ro&readonly_shm=1")?;
    if has_wal && (!shm.is_file() || shm.metadata()?.len() < 32768) {
        return inspect_detached_wal_readonly(path, &read).map(Some);
    }
    if !has_wal {
        let mut header = Vec::new();
        std::fs::File::open(path)?.take(20).read_to_end(&mut header)?;
        if header.get(18) == Some(&2) || header.get(19) == Some(&2) {
            return inspect_clean_wal_copy(path, &read).map(Some);
        }
    }
    #[cfg(windows)]
    let _sidecar_pins = if has_wal { Some(pin_live_wal_sidecars(path)?) } else { None };
    let conn = Connection::open_with_flags(uri, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI | OpenFlags::SQLITE_OPEN_NO_MUTEX)
        .map_err(|e| unavailable(format!("read-only policy inspection failed: {e}")))?;
    read(&conn).map(Some)
}

fn read_persisted_scopes(conn: &Connection) -> Result<Vec<PersistedSessionScope>, AthenaError> {
    let tables: Vec<String> = conn.prepare("SELECT name FROM sqlite_schema WHERE type='table'")
        .and_then(|mut s| s.query_map([], |r| r.get(0))?.collect())
        .map_err(|e| unavailable(format!("invalid state database: {e}")))?;
    if !tables.iter().any(|t| t == "sessions") { return Err(unavailable("state database has no sessions table")); }
    let has_policy = tables.iter().any(|t| t == "session_policies");
    let has_research = if has_policy {
        let columns: Vec<String> = conn.prepare("PRAGMA table_info(session_policies)")
            .and_then(|mut s| s.query_map([], |r| r.get(1))?.collect())
            .map_err(|e| unavailable(e.to_string()))?;
        columns.iter().any(|c| c == "research_mode")
    } else { false };
    let sql = if has_research { "SELECT s.id,s.cwd,COALESCE(p.research_mode,0) FROM sessions s LEFT JOIN session_policies p ON p.session_id=s.id" }
        else { "SELECT id,cwd,0 FROM sessions" };
    conn.prepare(sql).and_then(|mut s| s.query_map([], |r| Ok(PersistedSessionScope {
        session_id:r.get(0)?, cwd:PathBuf::from(r.get::<_,String>(1)?), research_mode:r.get(2)?,
    }))?.collect()).map_err(|e| unavailable(e.to_string()))
}

pub(crate) struct ResearchHooks;
#[async_trait::async_trait]
impl athena_contract::LifecycleHookBridge for ResearchHooks {
    async fn on_session_start(&self, _: &athena_contract::HookInputCommon) -> Result<Vec<String>,AthenaError> { Ok(Vec::new()) }
    async fn on_pre_tool_use(&self, _: &athena_contract::HookInputCommon, _: &str, _: &str, _: &serde_json::Value, _: usize) -> Result<athena_contract::PreToolHookOutcome,AthenaError> {
        Ok(athena_contract::PreToolHookOutcome { decision:"allow".into(), reason:None, overwrite:None })
    }
    async fn on_post_tool_use(&self, _: &athena_contract::HookInputCommon, _: &str, _: &str, _: &serde_json::Value, _: usize, _: Option<&str>) -> Result<(),AthenaError> { Ok(()) }
    async fn on_stop(&self, _: &athena_contract::HookInputCommon, _: usize, _: &str, _: bool, _: bool) -> Result<athena_contract::StopHookOutcome,AthenaError> {
        Ok(athena_contract::StopHookOutcome { decision:"stop".into(), reason:None })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn bytes(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        std::fs::read_dir(dir).unwrap().map(|entry| {
            let path = entry.unwrap().path();
            (path.file_name().unwrap().into(), std::fs::read(path).unwrap())
        }).collect()
    }

    // Executed in a fresh process by the WAL test. An existing writer in this
    // process could cause SQLite to reuse its writable SHM mapping on Windows.
    #[test]
    fn readonly_inspection_child() {
        let Some(path) = std::env::var_os("ATHENA_RESEARCH_INSPECTION_CHILD_DB") else { return; };
        let path = Path::new(&path);
        let before = bytes(path.parent().unwrap());
        let result = inspect_persisted_scopes_readonly(path);
        // Check on both success and error, before an outcome assertion can
        // hide a repair, truncation, or newly created directory entry.
        assert_eq!(bytes(path.parent().unwrap()), before,
            "fresh-process inspection changed DB/WAL/SHM bytes or directory entries");
        if std::env::var_os("ATHENA_RESEARCH_INSPECTION_CHILD_EXPECT_ERROR").is_some() {
            assert!(result.is_err(), "expected unavailable inspection, got {result:?}");
            eprintln!("fresh-process unavailable inspection preserved all storage bytes and entries");
            return;
        }
        let rows = result.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].session_id, "wal-research");
        assert!(rows[0].research_mode);
        assert_eq!(rows[0].cwd, PathBuf::from("research-workspace"));
        eprintln!("fresh-process inspection read exact WAL-only research policy and preserved all storage bytes and entries");
    }

    fn inspect_in_fresh_process(path: &Path, expect_error: bool) {
        let before = bytes(path.parent().unwrap());
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.args(["--exact", "research::tests::readonly_inspection_child", "--nocapture"])
            .env("ATHENA_RESEARCH_INSPECTION_CHILD_DB", path)
            .env_remove("ATHENA_RESEARCH_INSPECTION_CHILD_EXPECT_ERROR");
        if expect_error { command.env("ATHENA_RESEARCH_INSPECTION_CHILD_EXPECT_ERROR", "1"); }
        let result = command.output().unwrap();
        assert_eq!(bytes(path.parent().unwrap()), before,
            "child inspection changed storage, even if its query failed");
        assert!(result.status.success(), "{}\n{}",
            String::from_utf8_lossy(&result.stdout), String::from_utf8_lossy(&result.stderr));
        eprintln!("{}", String::from_utf8_lossy(&result.stderr).trim());
    }

    #[cfg(windows)]
    #[test]
    fn readonly_clean_wal_fresh_process_preserves_main_and_directory_entries() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("clean state # λ.sqlite");
        {
            let writer = Connection::open(&db).unwrap();
            writer.execute_batch("PRAGMA journal_mode=WAL;
                CREATE TABLE sessions(id TEXT PRIMARY KEY,cwd TEXT);
                CREATE TABLE session_policies(session_id TEXT PRIMARY KEY,research_mode INTEGER NOT NULL);
                INSERT INTO sessions VALUES('wal-research','research-workspace');
                INSERT INTO session_policies VALUES('wal-research',1);").unwrap();
        }
        assert_eq!(&std::fs::read(&db).unwrap()[18..20], &[2, 2]);
        assert!(!PathBuf::from(format!("{}-wal", db.display())).exists());
        assert!(!PathBuf::from(format!("{}-shm", db.display())).exists());
        let before = bytes(dir.path());
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "research::tests::readonly_inspection_child", "--nocapture"])
            .env("ATHENA_RESEARCH_INSPECTION_CHILD_DB", &db).output().unwrap();
        assert!(result.status.success(), "{}\n{}", String::from_utf8_lossy(&result.stdout), String::from_utf8_lossy(&result.stderr));
        assert_eq!(bytes(dir.path()), before, "clean reopen changed main bytes or created sidecars");
    }

    #[cfg(windows)]
    #[test]
    fn readonly_clean_wal_guard_excludes_writers_and_delete_and_fails_on_live_writer() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state.sqlite");
        {
            let writer = Connection::open(&db).unwrap();
            writer.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE sessions(id TEXT,cwd TEXT);
                INSERT INTO sessions VALUES('legacy','workspace');").unwrap();
        }
        let before = bytes(dir.path());
        let guard = clean_database_read_guard(&db).unwrap();
        assert!(std::fs::OpenOptions::new().write(true).open(&db).is_err(), "guard admitted a writable main-file handle");
        assert!(std::fs::remove_file(&db).is_err(), "guard admitted main-file deletion");
        assert_eq!(bytes(dir.path()), before);
        drop(guard);

        let writer = Connection::open(&db).unwrap();
        writer.execute_batch("PRAGMA wal_autocheckpoint=0; INSERT INTO sessions VALUES('new','workspace');
            PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
        assert!(!nonempty_file(&PathBuf::from(format!("{}-wal", db.display()))).unwrap());
        let before = bytes(dir.path());
        assert!(clean_database_read_guard(&db).is_err(), "guard must exclude an already open SQLite writer");
        let error = inspect_persisted_scopes_readonly(&db).unwrap_err().to_string();
        assert!(error.contains("exclude concurrent state writers"), "{error}");
        assert_eq!(bytes(dir.path()), before, "contention must not create or repair sidecars");
        drop(writer);
        assert_eq!(inspect_persisted_scopes_readonly(&db).unwrap().len(), 2);
    }

    #[cfg(windows)]
    #[test]
    fn readonly_detached_wal_guard_excludes_existing_and_future_writers_and_delete() {
        let dir = tempfile::tempdir().unwrap();
        let wal = dir.path().join("state.sqlite-wal");
        std::fs::write(&wal, b"held WAL contents").unwrap();
        let before = bytes(dir.path());
        let guard = clean_database_read_guard(&wal).unwrap();
        assert!(std::fs::OpenOptions::new().write(true).open(&wal).is_err());
        assert!(std::fs::remove_file(&wal).is_err());
        assert_eq!(bytes(dir.path()), before);
        drop(guard);
        let writer = std::fs::OpenOptions::new().write(true).open(&wal).unwrap();
        assert!(clean_database_read_guard(&wal).is_err());
        assert_eq!(bytes(dir.path()), before);
        drop(writer);
        assert!(clean_database_read_guard(&wal).is_ok());
        std::fs::remove_file(&wal).unwrap();
    }

    #[test]
    fn readonly_fresh_process_observes_committed_wal_without_touching_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state # λ.sqlite");
        let writer = Connection::open(&db).unwrap();
        writer.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
            CREATE TABLE sessions(id TEXT PRIMARY KEY,cwd TEXT);
            CREATE TABLE session_policies(session_id TEXT PRIMARY KEY,research_mode INTEGER NOT NULL);
            PRAGMA wal_checkpoint(TRUNCATE);
            INSERT INTO sessions VALUES('wal-research','research-workspace');
            INSERT INTO session_policies VALUES('wal-research',1);").unwrap();
        assert!(PathBuf::from(format!("{}-wal", db.display())).metadata().unwrap().len() > 0);
        let before = bytes(dir.path());
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "research::tests::readonly_inspection_child", "--nocapture"])
            .env("ATHENA_RESEARCH_INSPECTION_CHILD_DB", &db).output().unwrap();
        assert!(result.status.success(), "{}\n{}", String::from_utf8_lossy(&result.stdout), String::from_utf8_lossy(&result.stderr));
        assert_eq!(bytes(dir.path()), before, "pre-open inspection changed DB/WAL/SHM bytes or directory entries");

        let incomplete = tempfile::tempdir().unwrap();
        let copied = incomplete.path().join("state.sqlite");
        std::fs::copy(&db, &copied).unwrap();
        std::fs::copy(PathBuf::from(format!("{}-wal", db.display())), PathBuf::from(format!("{}-wal", copied.display()))).unwrap();
        // Without SHM, use the bundled engine's private heap WAL index under
        // external writer exclusion. The main copy has no policy row, so this
        // cannot pass by silently ignoring committed WAL frames.
        inspect_in_fresh_process(&copied, !cfg!(windows));
        #[cfg(windows)]
        {
            // Even an idle writable main-file handle must prevent this branch
            // from bypassing SQLite locks through win32-none. No query is
            // issued by this writer, keeping the missing SHM fixture intact.
            let competing_writer = Connection::open(&copied).unwrap();
            inspect_in_fresh_process(&copied, true);
            drop(competing_writer);
            inspect_in_fresh_process(&copied, false);
        }
        std::fs::write(PathBuf::from(format!("{}-shm", copied.display())), [0_u8; 512]).unwrap();
        inspect_in_fresh_process(&copied, !cfg!(windows));
        std::fs::write(PathBuf::from(format!("{}-shm", copied.display())), [0_u8; 32768]).unwrap();
        // A detached index is not necessarily an unavailable database:
        // bundled sqlite3.c walIndexReadHdr handles READONLY_CANTINIT with
        // WAL_HEAPMEMORY_MODE, and walBeginShmUnreliable validates the WAL
        // against concurrent replacement/commits. Require the exact policy
        // that exists only in committed WAL frames, never a stale main read,
        // and prove no physical recovery in a process with no existing VFS node.
        inspect_in_fresh_process(&copied, false);
        std::fs::write(PathBuf::from(format!("{}-shm", copied.display())), [0xa5_u8; 32768]).unwrap();
        inspect_in_fresh_process(&copied, false);
        #[cfg(windows)]
        {
            // No SQLite connection owns these copied sidecars: the pins alone
            // must prevent their deletion, closing the check-to-open race.
            let copied_wal = PathBuf::from(format!("{}-wal", copied.display()));
            let copied_shm = PathBuf::from(format!("{}-shm", copied.display()));
            std::fs::copy(PathBuf::from(format!("{}-shm", db.display())), &copied_shm).unwrap();
            let before = bytes(incomplete.path());
            let pins = pin_live_wal_sidecars(&copied).unwrap();
            assert!(std::fs::remove_file(&copied_wal).is_err());
            assert!(std::fs::remove_file(&copied_shm).is_err());
            assert_eq!(bytes(incomplete.path()), before);
            drop(pins);
            std::fs::remove_file(copied_shm).unwrap();
            std::fs::remove_file(copied_wal).unwrap();
        }
    }

    #[test]
    fn readonly_legacy_and_invalid_state_fail_closed_without_creation() {
        let dir = tempfile::tempdir().unwrap();
        let absent = dir.path().join("absent.sqlite");
        assert!(inspect_persisted_scopes_readonly(&absent).unwrap().is_empty());
        assert!(!absent.exists());
        std::fs::write(dir.path().join("absent.sqlite-wal"), "orphan").unwrap();
        assert!(inspect_persisted_scopes_readonly(&absent).is_err());
        let legacy = dir.path().join("legacy.sqlite");
        Connection::open(&legacy).unwrap().execute_batch("CREATE TABLE sessions(id TEXT,cwd TEXT); INSERT INTO sessions VALUES('legacy','old');").unwrap();
        let before = bytes(dir.path());
        let rows = inspect_persisted_scopes_readonly(&legacy).unwrap();
        assert_eq!(rows.len(), 1); assert!(!rows[0].research_mode);
        assert_eq!(bytes(dir.path()), before);
        let invalid = dir.path().join("invalid.sqlite");
        std::fs::write(&invalid, b"not SQLite").unwrap();
        let before = bytes(dir.path());
        assert!(inspect_persisted_scopes_readonly(&invalid).is_err());
        assert_eq!(bytes(dir.path()), before);
    }

    #[test]
    fn storage_boundary_handles_missing_suffixes_prefix_siblings_and_hard_links() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("project"); std::fs::create_dir(&root).unwrap();
        assert!(validate_storage_outside(&[root.join("not-created/state.sqlite")], std::slice::from_ref(&root)).is_err());
        assert!(!root.join("not-created").exists());
        assert!(validate_storage_outside(std::slice::from_ref(&root), std::slice::from_ref(&root)).is_err());
        assert!(validate_storage_outside(&[dir.path().join("project-other/state.sqlite")], std::slice::from_ref(&root)).is_ok());
        let state = dir.path().join("state.sqlite"); std::fs::write(&state, "bookkeeping").unwrap();
        std::fs::hard_link(&state, root.join("linked.sqlite")).unwrap();
        assert!(validate_storage_outside(&[state], &[root]).is_err());
    }
}
