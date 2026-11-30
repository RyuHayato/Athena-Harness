//! Independent duplicate clusters retain deterministic survivors and topology.

use std::path::Path;

use athena_contract::{MemoryCategory, MemoryEngine, MemoryEntry};
use athena_memory::AthenaMemoryStore;
use chrono::{DateTime, Duration, Utc};
use rusqlite::Connection;

fn fact(id: &str, workspace: Option<&Path>, body: &str, stamp: DateTime<Utc>) -> MemoryEntry {
    MemoryEntry {
        id: id.into(),
        workspace: workspace.map(Path::to_path_buf),
        category: MemoryCategory::ArchitectureFact,
        key: format!("label/{id}"),
        content: body.into(),
        confidence: 0.9,
        provenance_session_id: Some("wave6-hygiene".into()),
        updated_at: stamp,
        superseded_by: None,
    }
}

fn decisions(connection: &Connection) -> Vec<(String, String)> {
    connection
        .prepare("SELECT subject_id,canonical_id FROM memory_hygiene_log ORDER BY id")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[tokio::test]
async fn all_independent_clusters_compact_deterministically_and_migrate_edges() {
    let dir = tempfile::tempdir().unwrap();
    let stamp = Utc::now();
    let mut snapshots = Vec::new();
    for reverse in [false, true] {
        let db = dir.path().join(format!("clusters-{reverse}.sqlite"));
        let store = AthenaMemoryStore::open(&db).unwrap();
        let mut entries = Vec::new();
        for (id, body, confidence, days) in [
            (
                "singleton",
                "tropical butterflies migrate across distant islands",
                1.0,
                0,
            ),
            (
                "a-high",
                "the actor serializes database transactions with a mailbox",
                0.95,
                -1,
            ),
            (
                "a-low",
                "the actor serializes database transactions with a mailbox",
                0.6,
                1,
            ),
            (
                "b-new",
                "syntax trees preserve comments during parser recovery",
                0.9,
                1,
            ),
            (
                "b-old",
                "syntax trees preserve comments during parser recovery",
                0.9,
                -1,
            ),
            (
                "c-a",
                "offline compiler diagnostics identify mismatched integer types",
                0.8,
                0,
            ),
            (
                "c-z",
                "offline compiler diagnostics identify mismatched integer types",
                0.8,
                0,
            ),
        ] {
            let mut entry = fact(id, Some(dir.path()), body, stamp + Duration::days(days));
            entry.confidence = confidence;
            entries.push(entry);
        }
        if reverse {
            entries.reverse();
        }
        store.import_entries(entries).await.unwrap();
        for (source, target, relation, weight) in [
            ("a-low", "b-old", "fixes", 0.7),
            ("a-high", "b-new", "fixes", 0.9),
            ("b-old", "c-z", "depends_on", 0.8),
            ("a-low", "a-high", "contradicts", 0.6),
        ] {
            store
                .link_entries(source, target, relation, weight)
                .await
                .unwrap();
        }
        assert_eq!(
            store
                .compact_near_duplicates(Some(dir.path()), 0.94)
                .await
                .unwrap(),
            3
        );
        let mut active: Vec<_> = store
            .active_entries(dir.path())
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.id)
            .collect();
        active.sort();
        assert_eq!(active, ["a-high", "b-new", "c-a", "singleton"]);
        let connection = Connection::open(&db).unwrap();
        let log = decisions(&connection);
        assert_eq!(
            log,
            [
                ("a-low".into(), "a-high".into()),
                ("b-old".into(), "b-new".into()),
                ("c-z".into(), "c-a".into()),
            ]
        );
        for (subject, canonical) in &log {
            let history = store.history(subject).await.unwrap();
            assert_eq!(history.len(), 2);
            assert_eq!(history[0].superseded_by.as_ref(), Some(canonical));
        }
        let edges: Vec<(String, String, String, f64)> = connection.prepare(
            "SELECT source_id,target_id,relation,weight FROM memory_edges ORDER BY source_id,target_id,relation",
        ).unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
            .unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(
            edges,
            [
                ("a-high".into(), "b-new".into(), "fixes".into(), 0.9),
                ("b-new".into(), "c-a".into(), "depends_on".into(), 0.8),
            ]
        );
        let indexed: i64 = connection
            .query_row(
                "SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'syntax'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(indexed, 1);
        assert_eq!(
            store
                .compact_near_duplicates(Some(dir.path()), 0.94)
                .await
                .unwrap(),
            0
        );
        assert_eq!(decisions(&connection), log);
        snapshots.push((active, log, edges));
    }
    assert_eq!(
        snapshots[0], snapshots[1],
        "insertion order cannot affect clustering"
    );
}

#[tokio::test]
async fn compaction_keeps_workspaces_categories_globals_and_retired_entries_separate() {
    let dir = tempfile::tempdir().unwrap();
    let local = dir.path().join("local");
    let foreign = dir.path().join("foreign");
    let db = dir.path().join("scope.sqlite");
    let store = AthenaMemoryStore::open(&db).unwrap();
    let stamp = Utc::now();
    let body = "database ownership belongs to the mailbox actor";
    for (id, workspace, category) in [
        (
            "local-a",
            Some(local.as_path()),
            MemoryCategory::ArchitectureFact,
        ),
        (
            "local-b",
            Some(local.as_path()),
            MemoryCategory::ArchitectureFact,
        ),
        (
            "foreign-a",
            Some(foreign.as_path()),
            MemoryCategory::ArchitectureFact,
        ),
        (
            "foreign-b",
            Some(foreign.as_path()),
            MemoryCategory::ArchitectureFact,
        ),
        ("global-a", None, MemoryCategory::ArchitectureFact),
        ("global-b", None, MemoryCategory::ArchitectureFact),
        (
            "local-preference",
            Some(local.as_path()),
            MemoryCategory::UserPreference,
        ),
        (
            "retired",
            Some(local.as_path()),
            MemoryCategory::ArchitectureFact,
        ),
    ] {
        let mut entry = fact(id, workspace, body, stamp);
        entry.category = category;
        if id == "retired" {
            entry.confidence = 1.0;
        }
        store.remember(entry).await.unwrap();
    }
    store.forget("retired").await.unwrap();
    assert_eq!(store.compact_near_duplicates(None, 0.94).await.unwrap(), 1);
    assert_eq!(
        store
            .compact_near_duplicates(Some(&local.join(".")), 0.94)
            .await
            .unwrap(),
        1
    );
    assert_eq!(store.history("foreign-b").await.unwrap().len(), 1);
    assert_eq!(store.history("local-preference").await.unwrap().len(), 1);
    assert_eq!(store.history("retired").await.unwrap().len(), 1);
    assert_eq!(
        store
            .compact_near_duplicates(Some(&foreign), 0.94)
            .await
            .unwrap(),
        1
    );
    let connection = Connection::open(&db).unwrap();
    assert_eq!(
        decisions(&connection),
        [
            ("global-b".into(), "global-a".into()),
            ("local-b".into(), "local-a".into()),
            ("foreign-b".into(), "foreign-a".into()),
        ]
    );
}

#[tokio::test]
async fn late_compaction_failure_rolls_back_every_cluster_edge_and_log() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("atomic.sqlite");
    let store = AthenaMemoryStore::open(&db).unwrap();
    let stamp = Utc::now();
    for (id, body) in [
        ("a1", "mailbox transactions serialize database writes"),
        ("a2", "mailbox transactions serialize database writes"),
        ("b1", "syntax trees preserve original whitespace comments"),
        ("b2", "syntax trees preserve original whitespace comments"),
    ] {
        store.remember(fact(id, None, body, stamp)).await.unwrap();
    }
    store.link_entries("a2", "b2", "fixes", 0.8).await.unwrap();
    let connection = Connection::open(&db).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER reject_second_cluster BEFORE INSERT ON memory_hygiene_log
         WHEN new.subject_id='b2' BEGIN SELECT RAISE(ABORT,'synthetic failure'); END;",
        )
        .unwrap();
    assert!(store.compact_near_duplicates(None, 0.94).await.is_err());
    assert!(decisions(&connection).is_empty());
    for id in ["a1", "a2", "b1", "b2"] {
        assert_eq!(store.history(id).await.unwrap().len(), 1);
    }
    let related = store.related("a2", 1, 10).await.unwrap();
    assert_eq!(related[0].entry.id, "b2");
    let indexed: i64 = connection
        .query_row(
            "SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'mailbox'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(indexed, 2);
    connection
        .execute_batch("DROP TRIGGER reject_second_cluster;")
        .unwrap();
    assert_eq!(store.compact_near_duplicates(None, 0.94).await.unwrap(), 2);
}
