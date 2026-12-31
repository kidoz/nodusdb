//! Errors before a flush's manifest publication must preserve acknowledged rows.

use super::*;
use tempfile::TempDir;

fn put(engine: &LsmKvEngine, key: &'static [u8], value: &'static [u8], ts: Timestamp) {
    let txn = TxnId::new();
    engine
        .write_intent(txn, Bytes::from_static(key), Bytes::from_static(value))
        .unwrap();
    engine.commit(txn, ts).unwrap();
}

fn assert_rows(engine: &LsmKvEngine, retried: bool) {
    assert_eq!(engine.get(b"kept", 10).unwrap(), Some(Bytes::from("v1")));
    assert_eq!(engine.get(b"kept", 20).unwrap(), Some(Bytes::from("v2")));
    assert_eq!(
        engine.get(b"deleted", 10).unwrap(),
        Some(Bytes::from("old"))
    );
    assert_eq!(engine.get(b"deleted", 100).unwrap(), None);
    assert_eq!(engine.get(b"aborted", 100).unwrap(), None);

    let mut expected = vec![(Bytes::from("kept"), Bytes::from("v2"))];
    if retried {
        expected.push((Bytes::from("later"), Bytes::from("new")));
        expected.push((Bytes::from("pending"), Bytes::from("p")));
    }
    let range = || KeyRange {
        start: Bytes::new(),
        end: Bytes::from_static(b"\xff"),
    };
    let rows = engine
        .scan(range(), 100)
        .unwrap()
        .map(|row| row.map(|row| (row.key, row.value)))
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(rows, expected);
    let versions = engine
        .scan_versions(range(), 0, 100)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(versions.len(), if retried { 6 } else { 4 });
}

fn failed_flush_preserves_rows(blocker_name: &str) {
    for restart_before_retry in [false, true] {
        let dir = TempDir::new().unwrap();
        let mut engine = LsmKvEngine::with_wal(dir.path(), None).unwrap();
        put(&engine, b"kept", b"v1", 10);
        put(&engine, b"kept", b"v2", 20);
        put(&engine, b"deleted", b"old", 10);
        let delete = TxnId::new();
        engine
            .delete_intent(delete, Bytes::from("deleted"))
            .unwrap();
        engine.commit(delete, 20).unwrap();
        let aborted = TxnId::new();
        engine
            .write_intent(aborted, Bytes::from("aborted"), Bytes::from("hidden"))
            .unwrap();
        engine.abort(aborted).unwrap();
        let pending = TxnId::new();
        engine
            .write_intent(pending, Bytes::from("pending"), Bytes::from("p"))
            .unwrap();
        assert_rows(&engine, false);

        let manifest_path = dir.path().join(MANIFEST_FILE);
        let before = std::fs::read(&manifest_path).unwrap();
        // A fresh engine uses WAL 1, then SSTable 2 and WAL 3 on its first
        // flush. A directory at the selected file path forces a real I/O error
        // without a test-only production fault hook or permission assumptions.
        let blocker = dir.path().join(blocker_name);
        std::fs::create_dir(&blocker).unwrap();
        let error = engine.flush().expect_err("blocked publication must fail");
        assert!(
            error.chain().any(|cause| cause.is::<std::io::Error>()),
            "expected an I/O failure, got {error:#}"
        );
        assert_eq!(std::fs::read(&manifest_path).unwrap(), before);
        assert_rows(&engine, false);
        std::fs::remove_dir(&blocker).unwrap();

        // No SSTable was named by the original manifest. Any completed output
        // from this failed flush is an orphan, not a required live read source.
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|extension| extension == "sst") {
                std::fs::remove_file(path).unwrap();
            }
        }
        assert_rows(&engine, false);

        if restart_before_retry {
            drop(engine);
            engine = LsmKvEngine::with_wal(dir.path(), None).unwrap();
            assert_rows(&engine, false);
        }
        // Resolve the retained intent before retrying so a successful flush can
        // advance the WAL replay floor. Replaying the old WAL must not be what
        // saves rows discarded by the failed attempt.
        engine.commit(pending, 30).unwrap();
        put(&engine, b"later", b"new", 40);
        engine.flush().unwrap();
        assert_rows(&engine, true);
        assert!(engine.reclaim_archived_wal_segment(1).unwrap());
        drop(engine);

        let recovered = LsmKvEngine::with_wal(dir.path(), None).unwrap();
        assert_rows(&recovered, true);
    }
}

#[test]
fn failed_sstable_flush_preserves_rows_through_retry_and_restart() {
    failed_flush_preserves_rows("2.sst.tmp");
}

#[test]
fn failed_wal_rotation_preserves_rows_through_retry_and_restart() {
    failed_flush_preserves_rows("3.log");
}

#[test]
fn failed_manifest_flush_preserves_rows_through_retry_and_restart() {
    failed_flush_preserves_rows("MANIFEST.tmp");
}

#[test]
fn point_and_scan_choose_latest_timestamp_across_layers() {
    let dir = TempDir::new().unwrap();
    let db = LsmKvEngine::with_wal(dir.path(), None).unwrap();
    put(&db, b"a", b"new", 20);
    let txn = TxnId::new();
    db.delete_intent(txn, "b".into()).unwrap();
    db.commit(txn, 20).unwrap();
    db.flush().unwrap();
    put(&db, b"a", b"old", 10);
    put(&db, b"b", b"old", 10);
    let check = |db: &LsmKvEngine| {
        for (ts, expected) in [(15, vec!["old", "old"]), (20, vec!["new"])] {
            let range = KeyRange {
                start: "a".into(),
                end: "c".into(),
            };
            let scan: Vec<_> = db
                .scan(range, ts)
                .unwrap()
                .map(|r| r.unwrap().value)
                .collect();
            let points: Vec<_> = [b"a", b"b"]
                .iter()
                .filter_map(|k| db.get(*k, ts).unwrap())
                .collect();
            assert_eq!(scan, expected);
            assert_eq!(points, scan);
        }
    };
    check(&db);
    db.flush().unwrap();
    check(&db);
    db.compact().unwrap();
    check(&db);
    drop(db);
    check(&LsmKvEngine::with_wal(dir.path(), None).unwrap());
}

#[test]
fn uncertain_manifest_sync_fences_writes_until_reopen() {
    let dir = TempDir::new().unwrap();
    let db = LsmKvEngine::with_wal(dir.path(), None).unwrap();
    put(&db, b"k", b"v", 1);
    db.fail_manifest_sync.store(true, Ordering::Relaxed);
    assert!(db.flush().is_err());
    let published: Manifest =
        serde_json::from_slice(&std::fs::read(dir.path().join(MANIFEST_FILE)).unwrap()).unwrap();
    assert_ne!(published.active_wal.id(), 1);
    assert!(dir.path().join("1.log").exists());
    assert!(db.commit(TxnId::new(), 2).is_err());
    assert!(db.flush().is_err());
    assert!(db.get(b"k", 2).is_err());
    drop(db);
    let db = LsmKvEngine::with_wal(dir.path(), None).unwrap();
    assert_eq!(db.get(b"k", 2).unwrap(), Some("v".into()));
}

#[test]
fn compaction_retains_delete_over_older_memtable_row() {
    let dir = TempDir::new().unwrap();
    let db = LsmKvEngine::with_wal(dir.path(), None).unwrap();
    put(&db, b"other", b"value", 1);
    db.flush().unwrap();
    let txn = TxnId::new();
    db.delete_intent(txn, "row".into()).unwrap();
    db.commit(txn, 20).unwrap();
    db.flush().unwrap();
    put(&db, b"row", b"old", 10);
    db.garbage_collect(30).unwrap();
    db.compact().unwrap();
    assert_eq!(db.get(b"row", 30).unwrap(), None);
    assert_eq!(db.latest_version(b"row").unwrap(), Some(20));
}

#[test]
fn uncertain_compaction_sync_preserves_both_manifest_generations() {
    let dir = TempDir::new().unwrap();
    let db = LsmKvEngine::with_wal(dir.path(), None).unwrap();
    for ts in [1, 2] {
        put(&db, b"row", b"v", ts);
        db.flush().unwrap();
    }
    let path = dir.path().join(MANIFEST_FILE);
    let previous = std::fs::read(&path).unwrap();
    db.fail_manifest_sync.store(true, Ordering::Relaxed);
    assert!(db.compact().is_err());
    assert!(db.flush().is_err());
    drop(db);
    let current = std::fs::read(&path).unwrap();
    assert_ne!(current, previous);
    for image in [current, previous] {
        std::fs::write(&path, image).unwrap();
        let db = LsmKvEngine::with_wal(dir.path(), None).unwrap();
        for ts in [1, 2] {
            assert_eq!(db.get(b"row", ts).unwrap(), Some("v".into()));
        }
    }
}
