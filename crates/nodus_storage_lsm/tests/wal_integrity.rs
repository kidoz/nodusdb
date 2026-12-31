//! Physical copy and crash images. Rejection must preserve every input file.
use nodus_storage_api::{IntentReplacement, KvEngine, SnapshotScope, TxnId};
use nodus_storage_lsm::LsmKvEngine as Db;
use nodus_storage_wal::{FileWalEngine, VerifiedCommit, WalEngine, WalRecord, WalRecordV1};
use std::{collections::BTreeMap, fs, io::Write, path::Path};
use tempfile::tempdir;

fn image(dir: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let path = e.unwrap().path();
            let b = fs::read(&path).unwrap();
            (path, b)
        })
        .collect()
}
fn reject(dir: &Path, key: Option<[u8; 32]>) {
    let before = image(dir);
    assert!(Db::with_wal(dir, key).is_err());
    assert_eq!(before, image(dir));
}
fn put(db: &Db, k: &'static str, v: &'static str, t: u64) {
    let tx = TxnId::new();
    db.write_intent(tx, k.into(), v.into()).unwrap();
    db.commit(tx, t).unwrap();
}

#[test]
fn same_size_foreign_wal_and_paired_marker_are_both_rejected() {
    for key in [None, Some([12; 32])] {
        let a = tempdir().unwrap();
        let b = tempdir().unwrap();
        // JSON byte arrays have variable width. Select two distinct rows
        // whose encoded commit proofs have the same size.
        let (red, sun) = (1..=1024)
            .find_map(|i| {
                let red = TxnId(uuid::Uuid::from_u128(2 * i));
                let sun = TxnId(uuid::Uuid::from_u128(2 * i + 1));
                let size = |tx, v: &[u8]| {
                    serde_json::to_vec(&VerifiedCommit::from_ordered(
                        tx,
                        10,
                        [(&b"row"[..], Some(v))],
                    ))
                    .unwrap()
                    .len()
                };
                (size(red, b"red") == size(sun, b"sun")).then_some((red, sun))
            })
            .unwrap();
        for (dir, value, tx) in [(&a, "red", red), (&b, "sun", sun)] {
            let db = Db::with_wal(dir.path(), key).unwrap();
            db.write_intent(tx, "row".into(), value.into()).unwrap();
            db.commit(tx, 10).unwrap();
        }
        let path = a.path().join("1.log");
        let size = fs::metadata(&path).unwrap().len();
        assert_eq!(fs::copy(b.path().join("1.log"), &path).unwrap(), size);
        reject(a.path(), key);
        fs::copy(b.path().join("1.log.sync"), a.path().join("1.log.sync")).unwrap();
        reject(a.path(), key);
    }
}

#[test]
fn incomplete_predecessor_cannot_split_a_commit_or_enter_archive() {
    for key in [None, Some([42; 32])] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let db = Db::with_wal(path, key).unwrap();
        put(&db, "anchor", "ok", 1);
        let wal = path.join("1.log");
        let saved = fs::read(&wal).unwrap();
        let tx = TxnId::new();
        db.write_intent(tx, "a".into(), "first".into()).unwrap();
        db.flush().unwrap();
        db.write_intent(tx, "b".into(), "second".into()).unwrap();
        db.commit(tx, 2).unwrap();
        let full = fs::read(&wal).unwrap();
        let marker = path.join("1.log.sync");
        let proof = fs::read(&marker).unwrap();
        db.verify_archive_segment(1, &full).unwrap();
        assert!(db.verify_archive_segment(1, &saved).is_err());
        let mut extra = full.clone();
        extra.extend_from_slice(&saved);
        assert!(db.verify_archive_segment(1, &extra).is_err());
        fs::remove_file(&marker).unwrap();
        assert!(db.verify_archive_segment(1, &full).is_err());
        drop(db);
        reject(path, key);
        fs::write(&wal, &saved).unwrap();
        reject(path, key);
        fs::write(&marker, proof).unwrap();
        reject(path, key);
        fs::write(&wal, extra).unwrap();
        reject(path, key);
        fs::write(&wal, full).unwrap();
        let db = Db::with_wal(path, key).unwrap();
        assert_eq!(db.get(b"a", 2).unwrap(), Some("first".into()));
        assert_eq!(db.get(b"b", 2).unwrap(), Some("second".into()));
    }
}

#[test]
fn suffix_evidence_is_private_and_idempotent() {
    let dir = tempdir().unwrap();
    let path = dir.path();
    let db = Db::with_wal(path, None).unwrap();
    put(&db, "a", "v", 1);
    drop(db);
    let tail = b"torn";
    for _ in 0..2 {
        fs::OpenOptions::new()
            .append(true)
            .open(path.join("1.log"))
            .unwrap()
            .write_all(tail)
            .unwrap();
        let db = Db::with_wal(path, None).unwrap();
        assert_eq!(db.get(b"a", 1).unwrap(), Some("v".into()));
    }
    let evidence: Vec<_> = fs::read_dir(path)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("WAL_TAIL_V1-"))
        .collect();
    assert_eq!(evidence.len(), 1);
    assert_eq!(fs::read(evidence[0].path()).unwrap(), tail);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            evidence[0].metadata().unwrap().permissions().mode() & 0o077,
            0
        );
    }
}

#[test]
fn verified_batch_folds_overwrites_deletes_and_clears_across_snapshot() {
    let dir = tempdir().unwrap();
    let path = dir.path();
    let key = Some([3; 32]);
    let db = Db::with_wal(path, key).unwrap();
    put(&db, "deleted", "v", 1);
    assert!(
        FileWalEngine::scan(path.join("1.log"), key)
            .unwrap()
            .has_v2()
    );
    let a = TxnId::new();
    let b = TxnId::new();
    db.write_intent(a, "a".into(), "one".into()).unwrap();
    db.write_intent(a, "a".into(), "two".into()).unwrap();
    db.write_intent(a, "forgotten".into(), "x".into()).unwrap();
    db.replace_intent(a, "forgotten".into(), IntentReplacement::Clear)
        .unwrap();
    db.delete_intent(b, "deleted".into()).unwrap();
    db.write_intent(b, "cleared".into(), "y".into()).unwrap();
    db.clear_intent_v6(b, "cleared".into()).unwrap();
    let scope = SnapshotScope::default();
    let rows = db.snapshot_rows(&scope).unwrap();
    db.replace_snapshot(&scope, rows, vec![]).unwrap();
    db.commit_batch(vec![(a, 2), (b, 3)]).unwrap();
    drop(db);
    let db = Db::with_wal(path, key).unwrap();
    assert_eq!(db.get(b"a", 3).unwrap(), Some("two".into()));
    assert_eq!(db.get(b"deleted", 2).unwrap(), Some("v".into()));
    for k in ["deleted", "forgotten", "cleared"] {
        assert_eq!(db.get(k.as_bytes(), 3).unwrap(), None);
    }
}

#[test]
fn incomplete_verified_batch_stops_replay_before_any_repair() {
    let d = tempdir().unwrap();
    let p = d.path().join("1.log");
    drop(Db::with_wal(d.path(), None).unwrap());
    let meta: serde_json::Value =
        serde_json::from_slice(&fs::read(d.path().join("MANIFEST")).unwrap()).unwrap();
    let generation = serde_json::from_value(meta["integrity"]["V2"]["generation"].clone()).unwrap();
    let wal = FileWalEngine::open_existing(&p, None)
        .unwrap()
        .track_generation(1, generation)
        .unwrap();
    let a = TxnId::new();
    let b = TxnId::new();
    wal.append(WalRecord::V1(WalRecordV1::WriteIntent {
        txn_id: a,
        key: b"a".to_vec(),
        value: b"x".to_vec(),
        started_at: None,
    }))
    .unwrap();
    let commits = vec![
        VerifiedCommit::from_ordered(a, 1, [(&b"a"[..], Some(&b"x"[..]))]),
        VerifiedCommit::from_ordered(b, 2, [(&b"b"[..], None)]),
    ];
    wal.append(WalRecord::V1(WalRecordV1::VerifiedCommitV2 { commits }))
        .unwrap();
    wal.sync().unwrap();
    drop(wal);
    fs::OpenOptions::new()
        .append(true)
        .open(p)
        .unwrap()
        .write_all(b"end")
        .unwrap();
    let err = Db::with_wal(d.path(), None).err().unwrap();
    assert!(err.to_string().contains("intent proof"), "{err}");
    reject(d.path(), None);
}

#[test]
fn protected_writes_are_automatic_from_the_first_commit_and_after_reopen() {
    let dir = tempdir().unwrap();
    let path = dir.path();
    for (ts, key) in [(1, "one"), (2, "two")] {
        let db = Db::with_wal(path, None).unwrap();
        put(&db, key, "ok", ts);
        drop(db);
        let scan = FileWalEngine::scan(path.join("1.log"), None).unwrap();
        assert!(scan.has_v2());
        assert_eq!(
            scan.records()
                .iter()
                .filter(|r| matches!(r, WalRecord::V1(WalRecordV1::VerifiedCommitV2 { .. })))
                .count(),
            ts as usize
        );
    }
}

#[test]
fn conflicting_evidence_and_complete_v2_damage_leave_source_intact() {
    let dir = tempdir().unwrap();
    let path = dir.path();
    let db = Db::with_wal(path, None).unwrap();
    put(&db, "anchor", "ok", 1);
    let wal = path.join("1.log");
    let prefix = fs::read(&wal).unwrap();
    db.write_intent(TxnId::new(), "key".into(), "unsynced".into())
        .unwrap();
    drop(db);
    let mut damaged = fs::read(&wal).unwrap();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(&wal, damaged).unwrap();
    reject(path, None);
    let mut torn = prefix;
    torn.extend_from_slice(b"end");
    fs::write(&wal, &torn).unwrap();
    drop(Db::with_wal(path, None).unwrap());
    let evidence = fs::read_dir(path)
        .unwrap()
        .flatten()
        .find(|f| f.file_name().to_string_lossy().starts_with("WAL_TAIL_V1-"))
        .unwrap();
    fs::write(evidence.path(), b"bad").unwrap();
    fs::write(wal, torn).unwrap();
    reject(path, None);
}

#[test]
fn altered_floor_or_missing_manifest_evidence_cannot_hide_a_predecessor() {
    let dir = tempdir().unwrap();
    let path = dir.path();
    let db = Db::with_wal(path, None).unwrap();
    let tx = TxnId::new();
    db.write_intent(tx, "a".into(), "first".into()).unwrap();
    db.flush().unwrap();
    db.write_intent(tx, "b".into(), "second".into()).unwrap();
    db.commit(tx, 2).unwrap();
    let file = path.join("MANIFEST");
    let original: serde_json::Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    let mut changed = original.clone();
    changed["min_replay_wal"] = original["active_wal"]["wal_v2"].clone();
    assert_ne!(original, changed);
    fs::write(&file, serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(db.sealed_wal_segments().is_err());
    assert!(db.reclaim_archived_wal_segment(1).is_err());
    drop(db);
    reject(path, None);
    for field in ["integrity", "authority_digest"] {
        let mut changed = original.clone();
        changed.as_object_mut().unwrap().remove(field).unwrap();
        fs::write(&file, serde_json::to_vec(&changed).unwrap()).unwrap();
        reject(path, None);
    }
}
