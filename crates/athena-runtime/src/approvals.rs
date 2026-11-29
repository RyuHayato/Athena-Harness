//! Per-session asynchronous approval queue with remembered prefix grants.
use async_trait::async_trait;
use athena_contract::{
    ApprovalDecision, ApprovalGate, ApprovalPolicy, ApprovalRequest, AthenaError, HarnessEvent,
};
use chrono::Utc;
use std::collections::{HashMap, HashSet};
use tokio::sync::{mpsc, oneshot, Mutex};

pub struct ApprovalQueue {
    session_id: String,
    events: mpsc::UnboundedSender<HarnessEvent>,
    pending: Mutex<HashMap<String, oneshot::Sender<ApprovalDecision>>>,
    allowed_prefixes: Mutex<HashSet<String>>,
    policy: ApprovalPolicy,
}
impl ApprovalQueue {
    pub fn new(session_id: impl Into<String>, events: mpsc::UnboundedSender<HarnessEvent>) -> Self {
        Self {
            session_id: session_id.into(),
            events,
            pending: Mutex::new(HashMap::new()),
            allowed_prefixes: Mutex::new(HashSet::new()),
            policy: ApprovalPolicy::Interactive,
        }
    }
    pub fn with_policy(mut self, policy: ApprovalPolicy) -> Self {
        self.policy = policy;
        self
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
    /// Deny every outstanding request and notify event consumers so waiters wake.
    pub async fn cancel_pending(&self) {
        let pending = std::mem::take(&mut *self.pending.lock().await);
        for (request_id, sender) in pending {
            let decision = ApprovalDecision::Deny {
                feedback: Some("cancelled".into()),
            };
            let _ = self.events.send(HarnessEvent::ApprovalResolved {
                request_id,
                decision: decision.clone(),
                timestamp: Utc::now(),
            });
            let _ = sender.send(decision);
        }
    }
    pub async fn allowed_prefixes(&self) -> Vec<String> {
        let mut v: Vec<_> = self.allowed_prefixes.lock().await.iter().cloned().collect();
        v.sort();
        v
    }
    fn prefix_matches(req: &ApprovalRequest, allowed: &HashSet<String>) -> bool {
        const SHELL_META: [char; 11] = [';', '|', '&', '>', '<', '\n', '\r', '\x60', '$', '(', ')'];
        if req
            .command_or_path
            .chars()
            .any(|ch| SHELL_META.contains(&ch))
        {
            return false;
        }
        let Some(candidate) = req.prefix_rule_candidate.as_deref() else {
            return false;
        };
        let candidate = candidate.trim_start();
        let command = req.command_or_path.trim_start();
        allowed.iter().any(|prefix| {
            token_prefix_matches(candidate, prefix) && token_prefix_matches(command, prefix)
        })
    }
}

fn token_prefix_matches(value: &str, prefix: &str) -> bool {
    value == prefix
        || value
            .strip_prefix(prefix)
            .and_then(|rest| rest.chars().next())
            .is_some_and(char::is_whitespace)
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
        match self.policy {
            ApprovalPolicy::AutoAllow => {
                let id = req.id.clone();
                let _ = self.events.send(HarnessEvent::ApprovalQueued {
                    request: req,
                    timestamp: Utc::now(),
                });
                let decision = ApprovalDecision::AllowOnce;
                let _ = self.events.send(HarnessEvent::ApprovalResolved {
                    request_id: id,
                    decision: decision.clone(),
                    timestamp: Utc::now(),
                });
                return Ok(decision);
            }
            ApprovalPolicy::DenyAll => {
                let id = req.id.clone();
                let _ = self.events.send(HarnessEvent::ApprovalQueued {
                    request: req,
                    timestamp: Utc::now(),
                });
                let decision = ApprovalDecision::Deny {
                    feedback: Some("session approval policy denies tool approvals".into()),
                };
                let _ = self.events.send(HarnessEvent::ApprovalResolved {
                    request_id: id,
                    decision: decision.clone(),
                    timestamp: Utc::now(),
                });
                return Ok(decision);
            }
            ApprovalPolicy::Interactive => {}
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

    #[tokio::test]
    async fn cached_prefix_rejects_shell_chaining_and_token_extensions() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let q = ApprovalQueue::new("s", tx);
        q.allowed_prefixes.lock().await.insert("cargo".into());
        let mut chained = request("chain");
        chained.command_or_path = "cargo test; rm -rf .".into();
        chained.prefix_rule_candidate = Some("cargo test".into());
        assert!(!ApprovalQueue::prefix_matches(
            &chained,
            &*q.allowed_prefixes.lock().await
        ));
        let mut evil = request("evil");
        evil.command_or_path = "cargo-evil test".into();
        evil.prefix_rule_candidate = Some("cargo-evil test".into());
        assert!(!ApprovalQueue::prefix_matches(
            &evil,
            &*q.allowed_prefixes.lock().await
        ));
        let mut whitespace = request("ok");
        whitespace.command_or_path = "cargo test -p x".into();
        whitespace.prefix_rule_candidate = Some("cargo test".into());
        assert!(ApprovalQueue::prefix_matches(
            &whitespace,
            &*q.allowed_prefixes.lock().await
        ));
    }

    #[tokio::test]
    async fn cancel_pending_denies_waiters_and_emits_resolution() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let q = std::sync::Arc::new(ApprovalQueue::new("s", tx));
        let task = {
            let q = q.clone();
            tokio::spawn(async move { q.request_approval(request("cancel")).await.unwrap() })
        };
        assert!(matches!(
            rx.recv().await,
            Some(HarnessEvent::ApprovalQueued { .. })
        ));
        q.cancel_pending().await;
        assert!(
            matches!(task.await.unwrap(), ApprovalDecision::Deny { feedback: Some(ref s) } if s == "cancelled")
        );
        assert!(
            matches!(rx.recv().await, Some(HarnessEvent::ApprovalResolved { request_id, .. }) if request_id == "cancel")
        );
        assert_eq!(q.pending_count().await, 0);
    }
}
