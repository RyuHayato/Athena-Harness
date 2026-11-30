//! Typed knowledge-graph edges with supersession-safe topology migration,
//! shared-path auto-linking, and bounded recall activation boosting.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use athena_contract::{AthenaError, MemoryEntry};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::store::{normalize_workspace, reject_secrets, storage, Command};
use crate::AthenaMemoryStore;

/// The only relation kinds a memory edge may use.
pub const RELATIONS: [&str; 5] = [
    "depends_on",
    "fixes",
    "relates_to",
    "contradicts",
    "evidenced_by",
];

const AUTO_LINK_RELATION: &str = "relates_to";
const AUTO_LINK_WEIGHT: f64 = 0.6;
const MAX_AUTO_LINKS: usize = 8;
const MAX_PATHS_PER_ENTRY: usize = 16;
const MAX_PATH_BYTES: usize = 256;

/// Recall activation: strong one-hop edges to top seeds propagate a bounded
/// slice of the seed score onto their neighbor, so causal chains (a module
/// fact recalling the `BugPostmortem` that fixed it) surface automatically.
pub(crate) const BOOST_SEEDS: usize = 8;
pub(crate) const BOOST_MIN_WEIGHT: f64 = 0.6;
pub(crate) const BOOST_FACTOR: f64 = 0.15;

/// An active memory reached from an origin entry through graph edges.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RelatedMemory {
    pub entry: MemoryEntry,
    /// Edge hops between the origin and this entry (1 for direct neighbors).
    pub hops: usize,
    /// Relation names along the traversal path, origin first.
    pub relations: Vec<String>,
    /// The weakest edge weight along the traversal path.
    pub weight: f64,
}

pub(crate) fn valid_relation(relation: &str) -> bool {
    RELATIONS.contains(&relation)
}

fn edge_error(message: impl std::fmt::Display) -> AthenaError {
    storage(format!("memory graph edge rejected: {message}"))
}

fn validate_endpoint(id: &str) -> Result<(), AthenaError> {
    if id.trim().is_empty() || id.len() > crate::store::MAX_ID_BYTES || id.contains('\0') {
        return Err(edge_error("invalid endpoint id"));
    }
    reject_secrets(id)
}

fn ensure_visible(connection: &Connection, id: &str, workspace: &Path) -> Result<(), AthenaError> {
    let visible = connection
        .query_row(
            "SELECT 1 FROM memories WHERE id=?1 AND (workspace IS NULL OR workspace=?2)
             AND superseded_by IS NULL AND retired_at IS NULL",
            params![id, workspace.to_str()],
            |_| Ok(()),
        )
        .optional()
        .map_err(storage)?;
    if visible.is_none() {
        return Err(edge_error("endpoint is not active in the current workspace"));
    }
    Ok(())
}

pub(crate) fn upsert_edge(
    tx: &Transaction<'_>,
    source_id: &str,
    target_id: &str,
    relation: &str,
    weight: f64,
) -> Result<(), AthenaError> {
    for endpoint in [source_id, target_id] {
        validate_endpoint(endpoint)?;
    }
    if source_id == target_id {
        return Err(edge_error("an entry cannot point at itself"));
    }
    if !valid_relation(relation) {
        return Err(edge_error(format!(
            "relation must be one of {}",
            RELATIONS.join(", ")
        )));
    }
    if !weight.is_finite() || !(0.0..=1.0).contains(&weight) {
        return Err(edge_error("weight must be finite and between 0 and 1"));
    }
    tx.execute(
        "INSERT INTO memory_edges(source_id,target_id,relation,weight,created_at)
         VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(source_id,target_id,relation)
         DO UPDATE SET weight=excluded.weight, created_at=excluded.created_at",
        params![source_id, target_id, relation, weight, Utc::now().to_rfc3339()],
    )
    .map_err(storage)?;
    Ok(())
}

/// Retarget every edge touching `old_id` onto its successor `new_id`.
///
/// Runs inside the caller's supersession transaction so graph topology
/// survives every atomic update. Edges that would collide with an edge the
/// successor already owns (same endpoint pair and relation) are dropped in
/// favor of the successor's own edge, and self-loops are never created.
pub(crate) fn migrate_edges(
    tx: &Transaction<'_>,
    old_id: &str,
    new_id: &str,
) -> Result<(), AthenaError> {
    tx.execute(
        "DELETE FROM memory_edges WHERE source_id=?1
         AND (target_id=?2 OR EXISTS(SELECT 1 FROM memory_edges owned
              WHERE owned.source_id=?2 AND owned.target_id=memory_edges.target_id
                AND owned.relation=memory_edges.relation))",
        params![old_id, new_id],
    )
    .map_err(storage)?;
    tx.execute(
        "DELETE FROM memory_edges WHERE target_id=?1
         AND (source_id=?2 OR EXISTS(SELECT 1 FROM memory_edges owned
              WHERE owned.target_id=?2 AND owned.source_id=memory_edges.source_id
                AND owned.relation=memory_edges.relation))",
        params![old_id, new_id],
    )
    .map_err(storage)?;
    tx.execute(
        "UPDATE memory_edges SET source_id=?2 WHERE source_id=?1",
        params![old_id, new_id],
    )
    .map_err(storage)?;
    tx.execute(
        "UPDATE memory_edges SET target_id=?2 WHERE target_id=?1",
        params![old_id, new_id],
    )
    .map_err(storage)?;
    tx.execute("DELETE FROM memory_edges WHERE source_id=target_id", [])
        .map_err(storage)?;
    Ok(())
}

/// Extract explicit relative file paths (`` `src/old_file.rs` ``,
/// `crates/foo/src/bar.rs`, `src\session.rs`) from free text.
///
/// Returns a sorted, de-duplicated list. URLs (`https://…`), absolute paths,
/// parent directories, and extension-less tokens are never matched.
pub(crate) fn extract_file_paths(text: &str) -> Vec<String> {
    let mut paths: Vec<String> = Vec::new();
    for token in text.split(|ch: char| {
        !(ch.is_alphanumeric() || matches!(ch, '-' | '_' | '.' | '/' | '\\'))
    }) {
        if token.len() > MAX_PATH_BYTES || token.contains(':') {
            continue;
        }
        let normalized = token.replace('\\', "/");
        if !normalized.contains('/') || normalized.starts_with('/') {
            continue;
        }
        let mut segments = normalized.split('/');
        if segments.clone().any(|part| part.is_empty() || part == "..") {
            continue;
        }
        let file = match segments.next_back() {
            Some(file) => file,
            None => continue,
        };
        let Some((stem, extension)) = file.rsplit_once('.') else {
            continue;
        };
        if stem.is_empty()
            || !(1..=8).contains(&extension.len())
            || !extension.chars().all(|ch| ch.is_ascii_alphanumeric())
        {
            continue;
        }
        if paths.contains(&normalized) {
            continue;
        }
        paths.push(normalized);
        if paths.len() == MAX_PATHS_PER_ENTRY {
            break;
        }
    }
    paths.sort();
    paths
}

/// Link `entry` to every active same-scope entry that references one of the
/// same explicit file paths (`relates_to`, weight 0.6). Deterministic:
/// candidates are visited in ascending id order and the link count is capped.
pub(crate) fn auto_link_shared_paths(
    tx: &Transaction<'_>,
    entry: &MemoryEntry,
) -> Result<(), AthenaError> {
    let paths = extract_file_paths(&format!("{} {}", entry.key, entry.content));
    if paths.is_empty() {
        return Ok(());
    }
    let workspace = entry.workspace.as_ref().and_then(|path| path.to_str());
    let mut statement = tx
        .prepare(
            "SELECT id, key, content FROM memories
             WHERE workspace IS ?1 AND superseded_by IS NULL AND retired_at IS NULL
               AND id<>?2 ORDER BY id",
        )
        .map_err(storage)?;
    let candidates = statement
        .query_map(params![workspace, entry.id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(storage)?;
    let mut linked = 0;
    for candidate in candidates {
        if linked == MAX_AUTO_LINKS {
            break;
        }
        let (id, key, content) = candidate.map_err(storage)?;
        let shared = extract_file_paths(&format!("{key} {content}"))
            .into_iter()
            .any(|path| paths.contains(&path));
        if shared {
            upsert_edge(tx, &entry.id, &id, AUTO_LINK_RELATION, AUTO_LINK_WEIGHT)?;
            linked += 1;
        }
    }
    Ok(())
}

/// Propagate a bounded activation bonus from the strongest recall seeds onto
/// their one-hop neighbors through edges of at least [`BOOST_MIN_WEIGHT`].
///
/// The bonus for a neighbor is `BOOST_FACTOR * weight * seed_score`, taking
/// the maximum across seeds, so it can never inflate an entry by more than
/// `BOOST_FACTOR` and the ranking stays deterministic.
pub(crate) fn seed_bonus(
    connection: &Connection,
    seeds: &[(String, f64)],
) -> Result<HashMap<String, f64>, AthenaError> {
    let mut bonus: HashMap<String, f64> = HashMap::new();
    if seeds.is_empty() {
        return Ok(bonus);
    }
    let mut statement = connection
        .prepare("SELECT source_id, target_id, weight FROM memory_edges WHERE weight>=?1")
        .map_err(storage)?;
    let seed_scores: HashMap<&str, f64> = seeds
        .iter()
        .map(|(id, score)| (id.as_str(), *score))
        .collect();
    let edges = statement
        .query_map(params![BOOST_MIN_WEIGHT], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, f64>(2)?,
            ))
        })
        .map_err(storage)?;
    for edge in edges {
        let (source, target, weight) = edge.map_err(storage)?;
        let activation = |seed_id: &str| {
            seed_scores
                .get(seed_id)
                .map(|seed_score| BOOST_FACTOR * weight * seed_score)
        };
        if let Some(strength) = activation(&source) {
            apply_bonus(&mut bonus, &target, strength);
        }
        if let Some(strength) = activation(&target) {
            apply_bonus(&mut bonus, &source, strength);
        }
    }
    Ok(bonus)
}

fn apply_bonus(bonus: &mut HashMap<String, f64>, entry_id: &str, strength: f64) {
    let slot = bonus.entry(entry_id.to_owned()).or_insert(0.0);
    if strength > *slot {
        *slot = strength;
    }
}

/// Breadth-first traversal over graph edges in both directions, returning
/// active entries sorted by (hops asc, weakest-edge weight desc, id).
pub(crate) fn related_entries(
    connection: &Connection,
    id: &str,
    max_hops: usize,
    limit: usize,
    workspace: Option<&Path>,
) -> Result<Vec<RelatedMemory>, AthenaError> {
    validate_endpoint(id)?;
    let workspace = workspace.map(normalize_workspace).transpose()?;
    if let Some(workspace) = &workspace {
        ensure_visible(connection, id, workspace)?;
    }
    let mut adjacency: HashMap<String, Vec<(String, String, f64)>> = HashMap::new();
    {
        let mut statement = connection
            .prepare(
                "SELECT e.source_id, e.target_id, e.relation, e.weight FROM memory_edges e
                 JOIN memories s ON s.id=e.source_id JOIN memories t ON t.id=e.target_id
                 WHERE (?1 IS NULL OR (
                   (s.workspace IS NULL OR s.workspace=?1) AND
                   (t.workspace IS NULL OR t.workspace=?1) AND
                   s.superseded_by IS NULL AND s.retired_at IS NULL AND
                   t.superseded_by IS NULL AND t.retired_at IS NULL))
                 ORDER BY e.source_id,e.target_id,e.relation",
            )
            .map_err(storage)?;
        let edges = statement
            .query_map(
                params![workspace.as_ref().and_then(|path| path.to_str())],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, f64>(3)?,
                    ))
                },
            )
            .map_err(storage)?;
        for edge in edges {
            let (source, target, relation, weight) = edge.map_err(storage)?;
            adjacency
                .entry(source.clone())
                .or_default()
                .push((target.clone(), relation.clone(), weight));
            adjacency
                .entry(target)
                .or_default()
                .push((source, relation, weight));
        }
    }
    // best[node] = (hops, weakest weight along the path, relations from origin).
    let mut best: HashMap<String, (usize, f64, Vec<String>)> =
        HashMap::from([(id.to_owned(), (0, 1.0, Vec::new()))]);
    let mut frontier = vec![id.to_owned()];
    for _hop in 0..max_hops {
        let mut next: Vec<String> = Vec::new();
        for node in &frontier {
            let Some((hops, weight, relations)) = best.get(node).map(|state| {
                (state.0, state.1, state.2.clone())
            }) else {
                continue;
            };
            for (neighbor, relation, edge_weight) in adjacency.get(node).into_iter().flatten() {
                let candidate = (
                    hops + 1,
                    weight.min(*edge_weight),
                    {
                        let mut path = relations.clone();
                        path.push(relation.clone());
                        path
                    },
                );
                let superseded_by = match best.get(neighbor) {
                    Some((seen_hops, seen_weight, _)) => {
                        *seen_hops < candidate.0
                            || (*seen_hops == candidate.0 && *seen_weight >= candidate.1)
                    }
                    None => false,
                };
                if !superseded_by {
                    best.insert(neighbor.clone(), candidate);
                    next.push(neighbor.clone());
                }
            }
        }
        if next.is_empty() {
            break;
        }
        frontier = next;
    }
    best.remove(id);
    let mut ordered: Vec<(usize, f64, String, Vec<String>)> = best
        .into_iter()
        .map(|(node, (hops, weight, relations))| (hops, weight, node, relations))
        .collect();
    // hops ascending, then weakest-edge weight descending, then id ascending.
    ordered.sort_by(|left, right| {
        left.0.cmp(&right.0)
            .then_with(|| right.1.total_cmp(&left.1))
            .then_with(|| left.2.cmp(&right.2))
    });
    let mut statement = connection
        .prepare(&format!(
            "SELECT {} FROM memories
             WHERE id=?1 AND superseded_by IS NULL AND retired_at IS NULL",
            crate::store::COLUMNS
        ))
        .map_err(storage)?;
    let mut related = Vec::with_capacity(ordered.len());
    for (hops, weight, node, relations) in ordered {
        if related.len() == limit {
            break;
        }
        let entry = statement
            .query_row(params![node], crate::store::read_entry)
            .optional()
            .map_err(storage)?;
        if let Some(entry) = entry {
            related.push(RelatedMemory {
                entry,
                hops,
                relations,
                weight,
            });
        }
    }
    Ok(related)
}

impl AthenaMemoryStore {
    /// Create or refresh a typed edge between two existing memories.
    pub async fn link_entries(
        &self,
        source_id: &str,
        target_id: &str,
        relation: &str,
        weight: f64,
    ) -> Result<(), AthenaError> {
        self.link_with_scope(source_id, target_id, relation, weight, None).await
    }

    pub(crate) async fn link_with_scope(
        &self,
        source_id: &str,
        target_id: &str,
        relation: &str,
        weight: f64,
        workspace: Option<&Path>,
    ) -> Result<(), AthenaError> {
        let relation = relation.to_owned();
        self.request(move |reply| Command::Link {
            source_id: source_id.to_owned(),
            target_id: target_id.to_owned(),
            relation,
            weight,
            workspace: workspace.map(Path::to_path_buf),
            reply,
        })
        .await
    }

    /// Traverse graph edges from `id` up to `max_hops` (1 or 2) hops deep.
    pub async fn related(
        &self,
        id: &str,
        max_hops: usize,
        limit: usize,
    ) -> Result<Vec<RelatedMemory>, AthenaError> {
        self.related_with_scope(id, max_hops, limit, None).await
    }

    pub(crate) async fn related_with_scope(
        &self,
        id: &str,
        max_hops: usize,
        limit: usize,
        workspace: Option<&Path>,
    ) -> Result<Vec<RelatedMemory>, AthenaError> {
        if !matches!(max_hops, 1..=2) {
            return Err(AthenaError::Config("max_hops must be 1 or 2".into()));
        }
        let limit = limit.clamp(0, 100);
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.request(move |reply| Command::Related {
            id: id.to_owned(),
            max_hops,
            limit,
            workspace: workspace.map(PathBuf::from),
            reply,
        })
        .await
    }
}

/// Validate both endpoints and upsert one edge inside a single transaction.
pub(crate) fn link(
    connection: &mut Connection,
    source_id: &str,
    target_id: &str,
    relation: &str,
    weight: f64,
    workspace: Option<&Path>,
) -> Result<(), AthenaError> {
    for endpoint in [source_id, target_id] {
        validate_endpoint(endpoint)?;
    }
    let workspace = workspace.map(normalize_workspace).transpose()?;
    let tx = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(storage)?;
    for endpoint in [source_id, target_id] {
        if let Some(workspace) = &workspace {
            ensure_visible(&tx, endpoint, workspace)?;
        }
        let exists = tx
            .query_row(
                "SELECT 1 FROM memories WHERE id=?1",
                params![endpoint],
                |_| Ok(()),
            )
            .optional()
            .map_err(storage)?;
        if exists.is_none() {
            return Err(edge_error("endpoint does not exist"));
        }
    }
    upsert_edge(&tx, source_id, target_id, relation, weight)?;
    tx.commit().map_err(storage)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seed(connection: &Connection, id: &str) {
        connection
            .execute(
                "INSERT INTO memories(id,workspace,category,key,content,confidence,updated_at,feature_vector)
                 VALUES(?1,NULL,'architecture_fact',?1,'v',1.0,'2020-01-01T00:00:00Z',X'00')",
                params![id],
            )
            .unwrap();
    }

    fn seed_edge(connection: &Connection, source: &str, target: &str) {
        connection
            .execute(
                "INSERT INTO memory_edges(source_id,target_id,relation,weight,created_at)
                 VALUES(?1,?2,'fixes',1.0,'2020-01-01T00:00:00Z')",
                params![source, target],
            )
            .unwrap();
    }

    fn edge_count(connection: &Connection) -> i64 {
        connection
            .query_row("SELECT count(*) FROM memory_edges", [], |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn migrate_edges_resolves_conflicts_and_never_creates_self_loops() {
        let dir = tempfile::tempdir().unwrap();
        let mut connection = crate::store::initialize(&dir.path().join("migration.sqlite")).unwrap();
        for id in ["old", "new", "x"] {
            seed(&connection, id);
        }
        seed_edge(&connection, "old", "x");
        seed_edge(&connection, "old", "new");
        // A successor-owned duplicate: migrating `old -> x` onto `new` would
        // collide with this edge, so the migration must keep exactly one.
        seed_edge(&connection, "new", "x");
        let tx = connection
            .transaction()
            .unwrap();
        migrate_edges(&tx, "old", "new").unwrap();
        tx.commit().unwrap();
        let connection = connection;
        assert_eq!(edge_count(&connection), 1, "conflicts collapse into one edge");
        let canonical: i64 = connection
            .query_row(
                "SELECT count(*) FROM memory_edges WHERE source_id='new' AND target_id='x'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(canonical, 1);
        let stale: i64 = connection
            .query_row(
                "SELECT count(*) FROM memory_edges WHERE source_id='old' OR target_id='old'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stale, 0);
        let self_loops: i64 = connection
            .query_row(
                "SELECT count(*) FROM memory_edges WHERE source_id=target_id",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(self_loops, 0);
    }

    #[test]
    fn file_path_extraction_rejects_urls_and_accepts_relative_paths() {
        let paths = extract_file_paths(
            "see crates/foo/src/bar.rs and `src\\session.rs`; docs at https://example.com/a.rs; README.md; ../evil.rs; a//b.rs; notes/v1.2.md",
        );
        assert_eq!(paths, ["crates/foo/src/bar.rs", "notes/v1.2.md", "src/session.rs"]);
        assert!(extract_file_paths("no file references here").is_empty());
        assert!(extract_file_paths(r"C:\Users\abs\path.rs").is_empty());
    }
}
