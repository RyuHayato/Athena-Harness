//! Workspace-aware staleness detection and near-duplicate compaction.
//!
//! Both operations are read-only towards user data: staleness auditing never
//! deletes or rewrites memories, and compaction only supersedes duplicates so
//! the full audit history stays intact.

use std::collections::HashMap;
use std::path::Path;

use athena_contract::{AthenaError, MemoryEntry};
use chrono::Utc;
use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::graph::migrate_edges;
use crate::store::{active, category_name, normalize_workspace, storage, Command};
use crate::AthenaMemoryStore;

/// Default cosine similarity at which two entries count as duplicates.
pub const DEFAULT_SIMILARITY_THRESHOLD: f32 = 0.94;

/// One referenced file that no longer exists inside the audited workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaleFileRef {
    pub entry_id: String,
    /// The missing path exactly as it was referenced in the memory text.
    pub path: String,
}

/// Result of a workspace staleness audit. Data is reported, never deleted.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct HygieneReport {
    /// Number of active entries that were inspected.
    pub scanned: usize,
    /// Entries whose referenced files vanished from the workspace, ordered by
    /// entry id and then referenced path.
    pub stale_file_refs: Vec<StaleFileRef>,
}

/// Map entry id -> the sorted list of referenced paths missing from `cwd`.
///
/// Only explicit relative file references in the entry body are considered
/// (see [`crate::graph::extract_file_paths`]); keys are labels such as
/// `postmortem/<path>` and must not masquerade as references. Filesystem
/// probing runs off the async thread.
pub(crate) async fn stale_ref_map(
    entries: &[MemoryEntry],
    cwd: &Path,
) -> Result<HashMap<String, Vec<String>>, AthenaError> {
    let mut references: Vec<(String, Vec<String>)> = entries
        .iter()
        .map(|entry| (entry.id.clone(), crate::graph::extract_file_paths(&entry.content)))
        .filter(|(_, paths)| !paths.is_empty())
        .collect();
    if references.is_empty() {
        return Ok(HashMap::new());
    }
    let cwd = cwd.to_path_buf();
    let stale = tokio::task::spawn_blocking(move || {
        references
            .drain(..)
            .map(|(id, paths)| {
                let missing: Vec<String> = paths
                    .into_iter()
                    .filter(|path| !cwd.join(path).exists())
                    .collect();
                (id, missing)
            })
            .filter(|(_, missing)| !missing.is_empty())
            .collect::<Vec<_>>()
    })
    .await
    .map_err(|error| storage(format!("staleness audit worker failed: {error}")))?;
    Ok(stale.into_iter().collect())
}

impl AthenaMemoryStore {
    /// Audit the active memories visible from `cwd` for references to files
    /// that no longer exist on disk. User data is never modified.
    pub async fn audit_workspace_staleness(&self, cwd: &Path) -> Result<HygieneReport, AthenaError> {
        let entries = self.active_entries(cwd).await?;
        let stale = stale_ref_map(&entries, cwd).await?;
        let mut stale_file_refs: Vec<StaleFileRef> = stale
            .into_iter()
            .flat_map(|(entry_id, paths)| {
                paths
                    .into_iter()
                    .map(move |path| StaleFileRef { entry_id: entry_id.clone(), path })
            })
            .collect();
        stale_file_refs.sort_by(|left, right| {
            left.entry_id
                .cmp(&right.entry_id)
                .then_with(|| left.path.cmp(&right.path))
        });
        Ok(HygieneReport {
            scanned: entries.len(),
            stale_file_refs,
        })
    }

    /// Supersede near-duplicate active entries into one canonical survivor.
    ///
    /// Candidates are grouped by `(workspace, category)` and ranked by highest
    /// confidence, newest timestamp, then ascending id. Each unmatched entry
    /// becomes a canonical survivor for later entries directly similar to it
    /// at or above `similarity_threshold`. Independent clusters are compacted
    /// in the same pass; similarity is never inferred transitively. Graph
    /// edges migrate with each supersession and a full provenance row lands in
    /// `memory_hygiene_log`. Returns the number of entries superseded.
    pub async fn compact_near_duplicates(
        &self,
        workspace: Option<&Path>,
        similarity_threshold: f32,
    ) -> Result<usize, AthenaError> {
        if !similarity_threshold.is_finite()
            || !(0.5..=1.0).contains(&similarity_threshold)
        {
            return Err(AthenaError::Config(
                "similarity_threshold must be finite and between 0.5 and 1".into(),
            ));
        }
        self.request(move |reply| Command::Compact {
            workspace: workspace.map(Path::to_path_buf),
            threshold: similarity_threshold,
            reply,
        })
        .await
    }
}

/// Selection order for the canonical survivor: confidence descending, then
/// newest, then ascending id — fully deterministic.
fn canonical_order(
    left: &(MemoryEntry, crate::ranking::FeatureVector),
    right: &(MemoryEntry, crate::ranking::FeatureVector),
) -> std::cmp::Ordering {
    right
        .0
        .confidence
        .total_cmp(&left.0.confidence)
        .then_with(|| right.0.updated_at.cmp(&left.0.updated_at))
        .then_with(|| left.0.id.cmp(&right.0.id))
}

pub(crate) fn compact(
    connection: &mut rusqlite::Connection,
    workspace: Option<&Path>,
    threshold: f32,
) -> Result<usize, AthenaError> {
    let normalized = workspace.map(normalize_workspace).transpose()?;
    let rows = active(connection, normalized.as_deref(), None)?;
    // Similarity compares body text, not the key-weighted recall vectors:
    // keys are labels, so a renamed duplicate must still be recognized.
    let rows: Vec<_> = rows
        .into_iter()
        .map(|(entry, _)| {
            let vector = crate::ranking::FeatureVector::from_text(&entry.content);
            (entry, vector)
        })
        .collect();
    let mut groups: Vec<((String, &'static str), Vec<_>)> = Vec::new();
    for (entry, features) in rows {
        let scope = (
            entry
                .workspace
                .as_ref()
                .map_or_else(String::new, |path| path.to_string_lossy().into_owned()),
            category_name(entry.category),
        );
        let group = match groups.iter_mut().find(|(key, _)| *key == scope) {
            Some((_, members)) => members,
            None => {
                groups.push((scope, Vec::new()));
                let Some((_, members)) = groups.last_mut() else {
                    unreachable!("group was just inserted");
                };
                members
            }
        };
        group.push((entry, features));
    }
    groups.sort_by(|left, right| left.0.cmp(&right.0));

    struct Compaction {
        subject_id: String,
        canonical_id: String,
        similarity: f64,
        workspace: Option<String>,
    }
    let mut plan = Vec::new();
    for ((scope_workspace, _), members) in &groups {
        if members.len() < 2 {
            continue;
        }
        let mut members = members.clone();
        members.sort_by(canonical_order);
        let mut assigned = vec![false; members.len()];
        for (index, (canonical, canonical_features)) in members.iter().enumerate() {
            if assigned[index] {
                continue;
            }
            for (other_index, (other, other_features)) in members.iter().enumerate().skip(index + 1) {
                if assigned[other_index] {
                    continue;
                }
                let similarity = canonical_features.cosine(other_features);
                if similarity >= f64::from(threshold) {
                    assigned[other_index] = true;
                    plan.push(Compaction {
                        subject_id: other.id.clone(),
                        canonical_id: canonical.id.clone(),
                        similarity,
                        workspace: if scope_workspace.is_empty() {
                            None
                        } else {
                            Some(scope_workspace.clone())
                        },
                    });
                }
            }
        }
    }
    let tx = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(storage)?;
    let mut superseded = 0;
    for compaction in &plan {
        let changed = tx
            .execute(
                "UPDATE memories SET superseded_by=?1
                 WHERE id=?2 AND superseded_by IS NULL AND retired_at IS NULL",
                params![compaction.canonical_id, compaction.subject_id],
            )
            .map_err(storage)?;
        if changed == 0 {
            continue;
        }
        // Graph topology follows the superseded duplicate onto its canon.
        migrate_edges(&tx, &compaction.subject_id, &compaction.canonical_id)?;
        tx.execute(
            "INSERT INTO memory_hygiene_log(action,subject_id,canonical_id,similarity,
                                           threshold,workspace,decided_at)
             VALUES('compact_near_duplicate',?1,?2,?3,?4,?5,?6)",
            params![
                compaction.subject_id,
                compaction.canonical_id,
                compaction.similarity,
                f64::from(threshold),
                compaction.workspace,
                Utc::now().to_rfc3339()
            ],
        )
        .map_err(storage)?;
        superseded += 1;
    }
    tx.commit().map_err(storage)?;
    Ok(superseded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_contract::{MemoryCategory, MemoryEngine};
    use crate::ranking::FeatureVector;

    #[tokio::test]
    async fn similarity_chains_do_not_merge_entries_below_the_survivor_threshold() {
        let bodies = [
            "alpha beta gamma delta",
            "alpha beta gamma delta epsilon",
            "beta gamma delta epsilon",
        ];
        let vectors = bodies.map(FeatureVector::from_text);
        let adjacent = vectors[0].cosine(&vectors[1]).min(vectors[1].cosine(&vectors[2]));
        let distant = vectors[0].cosine(&vectors[2]);
        let threshold = ((adjacent + distant) / 2.0) as f32;
        assert!((0.5..=1.0).contains(&threshold));
        assert!(distant < f64::from(threshold));
        assert!(adjacent > f64::from(threshold));
        let store = AthenaMemoryStore::open(":memory:").unwrap();
        let stamp = Utc::now();
        for (index, content) in bodies.into_iter().enumerate() {
            store.remember(MemoryEntry {
                id: format!("chain-{index}"),
                workspace: None,
                category: MemoryCategory::ArchitectureFact,
                key: format!("chain-{index}"),
                content: content.into(),
                confidence: 1.0 - index as f32 * 0.1,
                provenance_session_id: None,
                updated_at: stamp,
                superseded_by: None,
            }).await.unwrap();
        }
        assert_eq!(store.compact_near_duplicates(None, threshold).await.unwrap(), 1);
        assert_eq!(store.history("chain-1").await.unwrap()[0].superseded_by.as_deref(), Some("chain-0"));
        assert_eq!(store.history("chain-2").await.unwrap().len(), 1);
        assert_eq!(store.compact_near_duplicates(None, threshold).await.unwrap(), 0);
    }
}
