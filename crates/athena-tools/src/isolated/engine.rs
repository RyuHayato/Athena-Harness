//! Deliberately narrow local Docker CLI control plane. No host shell is used.
use super::{IsolatedConfig, IsolatedError, Result};
use async_trait::async_trait;
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
    time::timeout,
};

pub(super) struct Reply {
    pub code: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub stdout_complete: bool,
    pub stderr_complete: bool,
}
#[async_trait]
pub(super) trait Engine: Send + Sync {
    async fn invoke(
        &self,
        args: Vec<String>,
        input: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Reply>;
    fn evidence(&self) -> &'static str {
        "local_engine"
    }
}

pub(super) struct Docker {
    executable: PathBuf,
    prefix: Vec<String>,
    timeout_ms: u64,
}
impl Docker {
    pub fn new(config: &IsolatedConfig, control: PathBuf) -> Result<Self> {
        if !config.engine.is_absolute() || !config.engine.is_file() {
            return Err(IsolatedError::Unavailable(
                "absolute local Docker executable is unavailable".into(),
            ));
        }
        let endpoint = &config.endpoint;
        let local = endpoint == "npipe:////./pipe/docker_engine"
            || endpoint
                .strip_prefix("unix://")
                .is_some_and(|p| p.starts_with('/') && !p.contains('\0'));
        if !local {
            return Err(IsolatedError::Unavailable(
                "only an explicit local Docker named pipe or Unix socket is supported".into(),
            ));
        }
        std::fs::create_dir(&control).or_else(|e| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                Ok(())
            } else {
                Err(e)
            }
        })?;
        super::archive::validate_directory(&control)?;
        // A private, empty config bypasses user contexts, credential helpers and plugins.
        if std::fs::read_dir(&control)?.next().is_some() {
            return Err(IsolatedError::Unavailable(
                "Docker control config must be empty".into(),
            ));
        }
        Ok(Self {
            executable: config.engine.clone(),
            prefix: vec![
                "--host".into(),
                endpoint.clone(),
                "--config".into(),
                control.to_string_lossy().into(),
            ],
            timeout_ms: config.control_timeout_ms,
        })
    }
    pub(super) fn argv(&self, args: &[String]) -> Vec<String> {
        self.prefix.iter().chain(args).cloned().collect()
    }
}

async fn drain<R: AsyncRead + Unpin>(
    mut reader: R,
    limit: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    let mut retained = Vec::new();
    let mut overflow = false;
    let mut buf = [0_u8; 8192];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        let take = n.min(limit.saturating_sub(retained.len()));
        retained.extend_from_slice(&buf[..take]);
        overflow |= take != n;
    }
    Ok((retained, overflow))
}

#[async_trait]
impl Engine for Docker {
    async fn invoke(
        &self,
        args: Vec<String>,
        input: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Reply> {
        let mut command = Command::new(&self.executable);
        command
            .args(self.argv(&args))
            .env_clear()
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // Windows loader essentials only; never inherit DOCKER_*, proxy, API or shell variables.
        for key in ["SystemRoot", "WINDIR", "TEMP", "TMP"] {
            if let Some(v) = std::env::var_os(key) {
                command.env(key, v);
            }
        }
        let mut child = command
            .spawn()
            .map_err(|e| IsolatedError::Unavailable(format!("Docker could not start: {e}")))?;
        let out = child
            .stdout
            .take()
            .ok_or_else(|| IsolatedError::ProcessUnknown("Docker stdout unavailable".into()))?;
        let err = child
            .stderr
            .take()
            .ok_or_else(|| IsolatedError::ProcessUnknown("Docker stderr unavailable".into()))?;
        let mut out_task = tokio::spawn(drain(out, limit));
        let mut err_task = tokio::spawn(drain(err, 64 * 1024));
        let mut input_task = input.and_then(|bytes| {
            child.stdin.take().map(|mut pipe| {
                tokio::spawn(async move {
                    pipe.write_all(&bytes).await?;
                    pipe.shutdown().await
                })
            })
        });
        let status = match timeout(Duration::from_millis(self.timeout_ms), child.wait()).await {
            Ok(Ok(status)) => status,
            other => {
                let _ = child.kill().await;
                out_task.abort();
                err_task.abort();
                if let Some(t) = input_task.take() {
                    t.abort();
                }
                return Err(IsolatedError::ProcessUnknown(format!(
                    "Docker transport did not complete; guest state requires inspection: {other:?}"
                )));
            }
        };
        let collected = timeout(Duration::from_secs(2), async {
            let out = (&mut out_task)
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))??;
            let err = (&mut err_task)
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))??;
            if let Some(t) = input_task.as_mut() {
                t.await
                    .map_err(|e| std::io::Error::other(e.to_string()))??;
            }
            Ok::<_, std::io::Error>((out, err))
        })
        .await;
        match collected {
            Ok(Ok(((stdout, out_overflow), (stderr, err_overflow)))) => Ok(Reply {
                code: status.code(),
                stdout,
                stderr,
                stdout_complete: !out_overflow,
                stderr_complete: !err_overflow,
            }),
            other => {
                out_task.abort();
                err_task.abort();
                if let Some(t) = input_task {
                    t.abort();
                }
                Err(IsolatedError::ProcessUnknown(format!(
                    "bounded Docker transport capture failed: {other:?}"
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn capture_is_bounded_but_drains_and_flags_overflow() {
        let bytes = vec![b'x'; 1024 * 1024];
        let (retained, overflow) = drain(bytes.as_slice(), 1024).await.unwrap();
        assert_eq!(retained.len(), 1024);
        assert!(overflow);
        let (retained, overflow) = drain(&b"exact"[..], 5).await.unwrap();
        assert_eq!(retained, b"exact");
        assert!(!overflow);
    }
    #[test]
    fn explicit_local_prefix_and_remote_rejection() {
        let temp = tempfile::tempdir().unwrap();
        let exe = temp.path().join("docker.exe");
        std::fs::write(&exe, []).unwrap();
        let mut c = IsolatedConfig::new(
            exe,
            "npipe:////./pipe/docker_engine".into(),
            format!("sha256:{}", "a".repeat(64)),
            temp.path().into(),
        );
        let d = Docker::new(&c, temp.path().join("config")).unwrap();
        let args = vec!["create".into(), "; host payload".into()];
        let argv = d.argv(&args);
        assert_eq!(
            &argv[..4],
            &[
                "--host",
                "npipe:////./pipe/docker_engine",
                "--config",
                temp.path().join("config").to_str().unwrap()
            ]
        );
        assert_eq!(&argv[4..], args);
        c.endpoint = "tcp://example.invalid:2375".into();
        assert!(Docker::new(&c, temp.path().join("other")).is_err());
    }
}
