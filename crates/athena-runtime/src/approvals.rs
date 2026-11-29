//! Per-session asynchronous approval queue with remembered prefix grants.
use async_trait::async_trait;
use athena_contract::{ApprovalDecision, ApprovalGate, ApprovalRequest, AthenaError, HarnessEvent};
use chrono::Utc;
use std::collections::{HashMap, HashSet};
use tokio::sync::{mpsc, oneshot, Mutex};

pub struct ApprovalQueue {
    session_id: String,
    events: mpsc::UnboundedSender<HarnessEvent>,
    pending: Mutex<HashMap<String, oneshot::Sender<ApprovalDecision>>>,
    allowed_prefixes: Mutex<HashSet<String>>,
}
impl ApprovalQueue {
    pub fn new(session_id: impl Into<String>, events: mpsc::UnboundedSender<HarnessEvent>) -> Self {
        Self {
            session_id: session_id.into(),
            events,
            pending: Mutex::new(HashMap::new()),
            allowed_prefixes: Mutex::new(HashSet::new()),
        }
    }
    pub async fn resolve(&self, id: &str, decision: ApprovalDecision) -> Result<(), AthenaError> {
        let sender = self
            .pending
            .lock()
            .await
            .remove(id)
            .ok_or_else(|| AthenaError::Config(format!("no pending approval: {id}")))?;
        if let ApprovalDecision::AllowPrefix { prefix } = &decision {
            if !prefix.trim().is_empty() {
                self.allowed_prefixes.lock().await.insert(prefix.clone());
            }
        }
        let _ = self.events.send(HarnessEvent::ApprovalResolved {
            request_id: id.to_owned(),
            decision: decision.clone(),
            timestamp: Utc::now(),
        });
        sender.send(decision).map_err(|_| AthenaError::Cancelled)
    }
    pub async fn pending_count(&self) -> usize {
        self.pending.lock().await.len()
    }
    pub async fn allowed_prefixes(&self) -> Vec<String> {
        let mut v: Vec<_> = self.allowed_prefixes.lock().await.iter().cloned().collect();
        v.sort();
        v
    }
    fn prefix_matches(req: &ApprovalRequest, allowed: &HashSet<String>) -> bool {
        let Some(candidate) = req.prefix_rule_candidate.as_deref() else {
            return false;
        };
        allowed
            .iter()
            .any(|p| candidate.starts_with(p) && req.command_or_path.starts_with(p))
    }
}
#[async_trait]
impl ApprovalGate for ApprovalQueue {
    async fn request_approval(
        &self,
        req: ApprovalRequest,
    ) -> Result<ApprovalDecision, AthenaError> {
        if req.session_id != self.session_id {
            return Err(AthenaError::Config(
                "approval request belongs to a different session".into(),
            ));
        }
        let allowed = self.allowed_prefixes.lock().await;
        if Self::prefix_matches(&req, &allowed) {
            return Ok(ApprovalDecision::AllowOnce);
        }
        drop(allowed);
        let id = req.id.clone();
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().await;
            if pending.contains_key(&id) {
                return Err(AthenaError::Config("duplicate pending approval id".into()));
            }
            pending.insert(id.clone(), tx);
        }
        if self
            .events
            .send(HarnessEvent::ApprovalQueued {
                request: req,
                timestamp: Utc::now(),
            })
            .is_err()
        {
            self.pending.lock().await.remove(&id);
            return Err(AthenaError::Storage(
                "approval event receiver closed".into(),
            ));
        }
        rx.await.map_err(|_| AthenaError::Cancelled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    fn request(id: &str) -> ApprovalRequest {
        ApprovalRequest {
            id: id.into(),
            session_id: "s".into(),
            tool_name: "shell".into(),
            summary: "run".into(),
            command_or_path: "cargo test -p x".into(),
            prefix_rule_candidate: Some("cargo test".into()),
            created_at: Utc::now(),
        }
    }
    #[tokio::test]
    async fn approval_wait_is_nonblocking_and_prefix_is_cached() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let q = std::sync::Arc::new(ApprovalQueue::new("s", tx));
        let task = {
            let q = q.clone();
            tokio::spawn(async move { q.request_approval(request("a")).await.unwrap() })
        };
        let queued = rx.recv().await.unwrap();
        assert!(matches!(queued, HarnessEvent::ApprovalQueued { .. }));
        assert_eq!(q.pending_count().await, 1);
        q.resolve(
            "a",
            ApprovalDecision::AllowPrefix {
                prefix: "cargo test".into(),
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            task.await.unwrap(),
            ApprovalDecision::AllowPrefix { .. }
        ));
        assert_eq!(
            q.request_approval(request("b")).await.unwrap(),
            ApprovalDecision::AllowOnce
        );
        assert_eq!(q.allowed_prefixes().await, vec!["cargo test"]);
    }
}
