//! Trusted composition adapter. Workspace configuration cannot select an engine.
use std::{path::Path, sync::Arc, io::Read};
use async_trait::async_trait;
use athena_contract::{AthenaError, ExecutionRecoveryReport};
use athena_runtime::execution::{ResolvedSessionExecution, SessionExecutionControl, SessionExecutionDescriptor, SessionExecutionFactory, SessionExecutionState, MAX_CONFIG_BYTES};
use athena_tools::isolated::{IsolatedBackend, IsolatedConfig, IsolatedWorkspace, SeedPolicy};
use serde_json::Value;

fn unavailable(error: impl std::fmt::Display) -> AthenaError { AthenaError::Config(format!("isolated backend unavailable: {error}")) }

fn exact_keys(value: &Value, keys: &[&str]) -> anyhow::Result<()> {
    let object = value.as_object().ok_or_else(|| anyhow::anyhow!("expected an object"))?;
    anyhow::ensure!(object.len() == keys.len() && keys.iter().all(|key| object.contains_key(*key)), "unexpected or missing isolated configuration fields");
    Ok(())
}

pub(crate) fn decode(value: &Value, source: &Path) -> anyhow::Result<(IsolatedConfig, SeedPolicy)> {
    anyhow::ensure!(serde_json::to_vec(value)?.len() <= MAX_CONFIG_BYTES, "isolated configuration exceeds 64 KiB");
    exact_keys(value, &["config", "seed"])?;
    match value["seed"]["type"].as_str() {
        Some("empty") => exact_keys(&value["seed"], &["type"])? ,
        Some("selected") => exact_keys(&value["seed"], &["type", "paths"])? ,
        _ => anyhow::bail!("seed must explicitly select empty or selected"),
    }
    let mut config: IsolatedConfig = serde_json::from_value(value["config"].clone())?;
    let seed: SeedPolicy = serde_json::from_value(value["seed"].clone())?;
    anyhow::ensure!(config.engine.is_absolute() && config.state_dir.is_absolute(), "engine and state_dir must be absolute trusted paths");
    athena_runtime::research::validate_storage_outside(&[config.engine.clone(), config.state_dir.clone()], &[source.to_path_buf()])?;
    anyhow::ensure!(config.engine.is_file(), "requested engine executable is unavailable: {}", config.engine.display());
    anyhow::ensure!(config.state_dir.is_dir(), "external state_dir must already exist");
    config.engine = athena_protocols::paths::normalize_canonical_path(&config.engine)?;
    config.state_dir = athena_protocols::paths::normalize_canonical_path(&config.state_dir)?;
    // Repeat boundary-affecting checks in the pure factory validator, before any
    // runtime store or backend allocation. The tools adapter validates again.
    anyhow::ensure!(config.image.strip_prefix("sha256:").is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())), "image must be an existing lowercase sha256 image ID");
    anyhow::ensure!(config.endpoint == "npipe:////./pipe/docker_engine" || config.endpoint.strip_prefix("unix://").is_some_and(|p| p.starts_with('/') && !p.contains('\0')), "only an explicit local engine endpoint is supported");
    anyhow::ensure!((64..=4096).contains(&config.memory_mb) && (8..=512).contains(&config.pids) && (100..=4000).contains(&config.cpu_millis) && (1..=128).contains(&config.tmpfs_mb) && (100..=60_000).contains(&config.control_timeout_ms), "execution limits are outside supported bounds");
    Ok((config, seed))
}

pub(crate) fn load_external(path: &Path, source: &Path) -> anyhow::Result<Value> {
    anyhow::ensure!(path.is_absolute(), "--isolated-config must be an absolute external path");
    athena_runtime::research::validate_storage_outside(&[path.to_path_buf()], &[source.to_path_buf()])?;
    let file = std::fs::File::open(path)?;
    anyhow::ensure!(file.metadata()?.is_file() && file.metadata()?.len() <= MAX_CONFIG_BYTES as u64, "isolated config must be a regular file of at most 64 KiB");
    let mut bytes = Vec::new();
    file.take(MAX_CONFIG_BYTES as u64 + 1).read_to_end(&mut bytes)?;
    anyhow::ensure!(bytes.len() <= MAX_CONFIG_BYTES, "isolated configuration exceeds 64 KiB");
    let value: Value = serde_json::from_slice(&bytes)?;
    let (config, seed) = decode(&value, source)?;
    Ok(serde_json::json!({"config":config,"seed":seed}))
}

pub(crate) struct Factory;
#[async_trait]
impl SessionExecutionFactory for Factory {
    fn validate(&self, backend_id: &str, config: &Value, source: &Path) -> Result<Value, AthenaError> {
        if backend_id != "docker" { return Err(unavailable("unsupported backend")); }
        let (config, seed) = decode(config, source).map_err(unavailable)?;
        Ok(serde_json::json!({"config":config,"seed":seed}))
    }
    async fn create(&self, descriptor: &SessionExecutionDescriptor) -> Result<ResolvedSessionExecution, AthenaError> {
        let (config, seed) = decode(&descriptor.config, &descriptor.source).map_err(unavailable)?;
        let workspace = IsolatedBackend::open(config, &descriptor.owner_session_id, &descriptor.source, seed).await.map_err(unavailable)?;
        Ok(resolve(workspace, descriptor))
    }
    async fn reconnect(&self, descriptor: &SessionExecutionDescriptor) -> Result<ResolvedSessionExecution, AthenaError> {
        let (config, _) = decode(&descriptor.config, &descriptor.source).map_err(unavailable)?;
        let workspace = IsolatedBackend::reconnect(config, &descriptor.owner_session_id).await.map_err(unavailable)?;
        Ok(resolve(workspace, descriptor))
    }
}
fn resolve(workspace: Arc<IsolatedWorkspace>, descriptor: &SessionExecutionDescriptor) -> ResolvedSessionExecution {
    ResolvedSessionExecution { toolset: workspace.toolset(), control: Arc::new(Control { workspace, descriptor: descriptor.clone() }) }
}
struct Control { workspace: Arc<IsolatedWorkspace>, descriptor: SessionExecutionDescriptor }
impl Control {
    fn state(&self, report: athena_tools::isolated::RecoveryReport) -> Result<SessionExecutionState, AthenaError> {
        map_state(&self.descriptor, report)
    }
}
fn map_state(descriptor: &SessionExecutionDescriptor, report: athena_tools::isolated::RecoveryReport) -> Result<SessionExecutionState, AthenaError> {
    if descriptor.backend_id != "docker" || report.backend != "isolated_docker" {
        return Err(unavailable("unsupported backend report identity"));
    }
    let mut recovery: ExecutionRecoveryReport = serde_json::from_value(serde_json::to_value(report)?)?;
    // The tools implementation name and persisted runtime driver ID identify
    // the same supported backend. Preserve the measured evidence and states.
    recovery.backend = descriptor.backend_id.clone();
    let mut descriptor = descriptor.clone(); descriptor.generation = recovery.generation;
    Ok(SessionExecutionState { descriptor, recovery })
}
#[async_trait]
impl SessionExecutionControl for Control {
    async fn current(&self) -> Result<SessionExecutionState, AthenaError> { self.state(self.workspace.recovery_report().await) }
    async fn stop(&self) -> Result<SessionExecutionState, AthenaError> { self.state(self.workspace.stop_all().await) }
    async fn snapshot(&self, label: &str) -> Result<String, AthenaError> { self.workspace.snapshot(label).await.map_err(unavailable) }
    async fn restore(&self, id: &str) -> Result<SessionExecutionState, AthenaError> { self.state(self.workspace.restore(id).await.map_err(unavailable)?) }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tools_report_maps_only_the_supported_identity_and_preserves_evidence() {
        use athena_tools::isolated::{FilesystemRecovery, ProcessRecovery, ProcessReport, RecoveryReport};
        let descriptor=SessionExecutionDescriptor { version:1,backend_id:"docker".into(),owner_session_id:"owner".into(),source:std::env::temp_dir(),config:serde_json::json!({}),generation:1 };
        let report=RecoveryReport { backend:"isolated_docker".into(),evidence:"mock_engine".into(),generation:2,filesystem_recovery:FilesystemRecovery::Restoring {snapshot_id:"snapshot".into(),candidate_volume:"candidate".into(),next_generation:3},process_recovery:vec![ProcessReport {task_id:"task".into(),generation:1,recovery:ProcessRecovery::Unknown {reason:"receipt missing; never replay".into()},timed_out:true,cancellation_requested:true}],retained_containers:vec!["container".into()],retained_volumes:vec!["volume".into()],cleanup_requested:false,cleanup_failures:vec!["not deleted".into()] };
        let state=map_state(&descriptor,report.clone()).unwrap();
        assert_eq!(state.descriptor.generation,2); assert_eq!(state.recovery.backend,"docker");
        let mut expected=serde_json::to_value(&report).unwrap(); expected["backend"]=serde_json::json!("docker");
        assert_eq!(serde_json::to_value(&state.recovery).unwrap(),expected);
        let mut bad=report; bad.backend="unrecognized".into(); assert!(map_state(&descriptor,bad).is_err());
    }
    #[test]
    fn trusted_config_has_exact_seed_shape_and_external_paths() {
        let root = std::env::temp_dir().join(format!("athena-app-config22-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let source=root.join("source"); let state=root.join("state");
        std::fs::create_dir_all(&source).unwrap(); std::fs::create_dir_all(&state).unwrap();
        let config=IsolatedConfig::new(std::env::current_exe().unwrap(),"npipe:////./pipe/docker_engine".into(),format!("sha256:{}","a".repeat(64)),state);
        let valid=serde_json::json!({"config":config,"seed":{"type":"empty"}});
        decode(&valid,&source).unwrap();
        for seed in [serde_json::json!({"type":"empty","paths":[]}),serde_json::json!({"type":"empty","ignored":true}),serde_json::json!({"type":"selected","paths":[],"ignored":true}),serde_json::json!({"type":"selected","paths":[1]})] {
            let mut bad=valid.clone(); bad["seed"]=seed; assert!(decode(&bad,&source).is_err());
        }
        let mut bad=valid.clone(); bad["extra"]=Value::Bool(true); assert!(decode(&bad,&source).is_err());
        let mut bad=valid.clone(); bad["config"]["extra"]=Value::Bool(true); assert!(decode(&bad,&source).is_err());
        let mut bad=valid.clone(); bad["config"]["state_dir"]=serde_json::to_value(&source).unwrap(); assert!(decode(&bad,&source).is_err());
        std::fs::write(source.join("config.json"),serde_json::to_vec(&valid).unwrap()).unwrap();
        assert!(load_external(&source.join("config.json"),&source).is_err());
        assert!(load_external(Path::new("relative.json"),&source).is_err());
        std::fs::write(root.join("config.json"),vec![b' ';MAX_CONFIG_BYTES+1]).unwrap();
        assert!(load_external(&root.join("config.json"),&source).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}
