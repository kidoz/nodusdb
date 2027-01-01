use super::*;
use nodus_storage_mem::MemKvEngine;

fn put(kv: &dyn KvEngine, key: &'static [u8], value: &'static [u8], ts: u64) {
    let txn = TxnId::new();
    kv.write_intent(txn, Bytes::from_static(key), Bytes::from_static(value))
        .unwrap();
    kv.commit(txn, ts).unwrap();
}

async fn wire(records: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut bytes = Vec::new();
    write_snapshot_header(&mut bytes, None).await.unwrap();
    for (key, value) in records {
        write_kv_record(&mut bytes, key, value, 20).await.unwrap();
    }
    bytes
}

#[tokio::test]
async fn malformed_payloads_preserve_rows_applied_and_current_snapshot() {
    let mut partial = wire(&[(b"incoming", b"new")]).await;
    partial.push(0); // A partial next key length used to be accepted as EOF.
    let mut excessive_length = wire(&[]).await;
    excessive_length.extend_from_slice(&u64::MAX.to_be_bytes());
    let mut invalid_flag = wire(&[]).await;
    invalid_flag[6] = 2;
    let mut future_version = wire(&[]).await;
    future_version[5] = 2;
    let mut truncated_value = wire(&[(b"incoming", b"new")]).await;
    truncated_value.truncate(truncated_value.len() - 9);
    for bytes in [
        partial,
        excessive_length,
        invalid_flag,
        future_version,
        truncated_value,
        wire(&[(b"same", b"one"), (b"same", b"two")]).await,
        wire(&[(b"z", b"one"), (b"a", b"two")]).await,
        wire(&[(b"\0raft\0vote", b"foreign-vote")]).await,
        wire(&[(b"\0hlc\0clock", b"foreign-clock")]).await,
        wire(&[(b"shard-b\0row", b"foreign-group")]).await,
    ] {
        let kv = Arc::new(MemKvEngine::new());
        put(kv.as_ref(), b"old", b"keep", 10);
        let mut store = NodusRaftStore::with_kv(kv.clone()).unwrap();
        store.state_machine.write().await.meta_store =
            Some(Arc::new(nodus_meta::MemMetaStore::new()));
        let original = store.build_snapshot().await.unwrap();
        let old_applied = store.state_machine.read().await.last_applied_log;
        let meta = SnapshotMeta {
            last_log_id: Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 20)),
            snapshot_id: "invalid".into(),
            ..original.meta.clone()
        };
        let mut file = store.begin_receiving_snapshot().await.unwrap();
        file.write_all(&bytes).await.unwrap();
        file.flush().await.unwrap();
        assert!(store.install_snapshot(&meta, file).await.is_err());
        assert_eq!(kv.get(b"old", u64::MAX).unwrap().unwrap().as_ref(), b"keep");
        assert!(kv.get(b"incoming", u64::MAX).unwrap().is_none());
        assert_eq!(
            store.state_machine.read().await.last_applied_log,
            old_applied
        );
        assert_eq!(
            store
                .get_current_snapshot()
                .await
                .unwrap()
                .unwrap()
                .meta
                .snapshot_id,
            original.meta.snapshot_id
        );
        assert!(
            !std::fs::read_dir(&store.snapshot_dir)
                .unwrap()
                .any(|entry| entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("install-")),
            "rejected files are cleaned up"
        );
    }
}

#[tokio::test]
async fn a_deferred_build_waits_out_the_retry_interval() {
    let kv = Arc::new(MemKvEngine::new());
    put(kv.as_ref(), b"row", b"first", 10);
    let mut store = NodusRaftStore::with_kv(kv.clone()).unwrap();
    let original = store.build_snapshot().await.unwrap();
    let txn = TxnId::new();
    kv.write_intent(txn, Bytes::from_static(b"other"), Bytes::from_static(b"x"))
        .unwrap();
    // The pending intent defers the build.
    let deferred = store.build_snapshot().await.unwrap();
    assert_eq!(deferred.meta.snapshot_id, original.meta.snapshot_id);
    // The deferral is tracked for log-growth visibility.
    let streak = store.deferral().current().expect("deferral tracked");
    assert_eq!(streak.count, 1);
    // Once it commits, a build right away still reports no progress
    // without scanning; after the interval it snapshots.
    kv.commit(txn, 20).unwrap();
    let throttled = store.build_snapshot().await.unwrap();
    assert_eq!(throttled.meta.snapshot_id, original.meta.snapshot_id);
    store.deferral().clear();
    let fresh = store.build_snapshot().await.unwrap();
    assert_ne!(fresh.meta.snapshot_id, original.meta.snapshot_id);
    // A successful build ends the streak.
    assert!(store.deferral().current().is_none());
}

#[tokio::test]
async fn snapshot_telemetry_counts_only_new_successful_builds() {
    let kv = Arc::new(MemKvEngine::new());
    put(kv.as_ref(), b"row", b"first", 10);
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observer = events.clone();
    let mut store = NodusRaftStore::with_kv(kv.clone())
        .unwrap()
        .with_snapshot_group("shard-test")
        .with_telemetry_observer(Arc::new(move |event| {
            observer.lock().unwrap().push(event);
        }));

    let original = store.build_snapshot().await.unwrap();
    assert_eq!(events.lock().unwrap().len(), 1);

    let txn = TxnId::new();
    kv.write_intent(txn, Bytes::from_static(b"other"), Bytes::from_static(b"x"))
        .unwrap();
    let deferred = store.build_snapshot().await.unwrap();
    assert_eq!(deferred.meta.snapshot_id, original.meta.snapshot_id);
    kv.commit(txn, 20).unwrap();
    let throttled = store.build_snapshot().await.unwrap();
    assert_eq!(throttled.meta.snapshot_id, original.meta.snapshot_id);
    assert_eq!(events.lock().unwrap().len(), 1);

    store.deferral().clear();
    // A snapshot-artifact write error (injected here) reports no progress
    // instead of failing: openraft treats a returned error as fatal to the
    // group, while a missing snapshot only delays log compaction. The failure
    // is tracked as a deferral streak for log-growth visibility, and the
    // retry rides the same throttle. (Errors reading or validating durable
    // source state still fail closed — covered by the migration fault tests.)
    store.set_fail_builds_for_test(true);
    let failed = store.build_snapshot().await.unwrap();
    assert_eq!(failed.meta.snapshot_id, original.meta.snapshot_id);
    let streak = store.deferral().current().expect("failure tracked");
    assert_eq!(streak.count, 1);
    assert_eq!(
        streak.reason,
        "snapshot artifact write failed (see error log)"
    );
    assert_eq!(events.lock().unwrap().len(), 1);
    store.set_fail_builds_for_test(false);
    let throttled = store.build_snapshot().await.unwrap();
    assert_eq!(throttled.meta.snapshot_id, original.meta.snapshot_id);
    assert_eq!(events.lock().unwrap().len(), 1);

    // Once the cause is fixed and the retry interval has passed, the build
    // recovers without a restart.
    store.deferral().clear();
    let retried = store.build_snapshot().await.unwrap();
    assert_ne!(retried.meta.snapshot_id, original.meta.snapshot_id);
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    for event in events.iter() {
        let RaftTelemetryEvent::SnapshotBuilt { group, .. } = event;
        assert_eq!(group, "shard-test");
    }
}

#[tokio::test]
async fn legacy_build_refuses_intents_history_and_tombstones_without_replacing_snapshot() {
    for state in ["intent", "history", "tombstone"] {
        let kv = Arc::new(MemKvEngine::new());
        put(kv.as_ref(), b"row", b"first", 10);
        let mut store = NodusRaftStore::with_kv(kv.clone()).unwrap();
        let original = store.build_snapshot().await.unwrap();
        let txn = TxnId::new();
        if state == "tombstone" {
            kv.delete_intent(txn, Bytes::from_static(b"row")).unwrap();
        } else {
            kv.write_intent(
                txn,
                Bytes::from_static(b"row"),
                Bytes::from_static(b"second"),
            )
            .unwrap();
        }
        if state != "intent" {
            kv.commit(txn, 20).unwrap();
        }
        // The legacy wire cannot represent it, so the build is deferred: Raft
        // gets the current snapshot back and keeps its log.
        let deferred = store.build_snapshot().await.unwrap();
        assert_eq!(
            deferred.meta.snapshot_id, original.meta.snapshot_id,
            "legacy wire cannot represent {state}"
        );
        assert_eq!(
            store
                .get_current_snapshot()
                .await
                .unwrap()
                .unwrap()
                .meta
                .snapshot_id,
            original.meta.snapshot_id
        );
        assert_eq!(kv.get(b"row", 10).unwrap().unwrap().as_ref(), b"first");
        if state == "intent" {
            kv.commit(txn, 20).unwrap();
        }
    }
}

#[tokio::test]
async fn catalog_kind_mismatch_is_rejected_before_replacing_data() {
    let kv = Arc::new(MemKvEngine::new());
    put(kv.as_ref(), b"old", b"keep", 10);
    let mut store = NodusRaftStore::with_kv(kv.clone()).unwrap();
    let mut bytes = Vec::new();
    write_snapshot_header(
        &mut bytes,
        Some(&serde_json::to_vec(&nodus_catalog::CatalogSnapshot::default()).unwrap()),
    )
    .await
    .unwrap();
    let mut file = store.begin_receiving_snapshot().await.unwrap();
    file.write_all(&bytes).await.unwrap();
    file.flush().await.unwrap();
    let meta = SnapshotMeta {
        last_log_id: None,
        last_membership: Default::default(),
        snapshot_id: "meta-in-data-group".into(),
    };
    assert!(store.install_snapshot(&meta, file).await.is_err());
    assert_eq!(kv.get(b"old", u64::MAX).unwrap().unwrap().as_ref(), b"keep");
}

#[tokio::test]
async fn higher_term_snapshot_cannot_move_applied_index_backwards() {
    let kv = Arc::new(MemKvEngine::new());
    put(kv.as_ref(), b"old", b"keep", 10);
    let mut store = NodusRaftStore::with_kv(kv.clone()).unwrap();
    let applied = LogId::new(openraft::CommittedLeaderId::new(1, 1), 10);
    store.state_machine.write().await.last_applied_log = Some(applied);
    let meta = SnapshotMeta {
        last_log_id: Some(LogId::new(openraft::CommittedLeaderId::new(2, 1), 5)),
        last_membership: Default::default(),
        snapshot_id: "regression".into(),
    };
    let mut file = store.begin_receiving_snapshot().await.unwrap();
    file.write_all(&wire(&[]).await).await.unwrap();
    file.flush().await.unwrap();
    assert!(store.install_snapshot(&meta, file).await.is_err());
    assert_eq!(
        store.state_machine.read().await.last_applied_log,
        Some(applied)
    );
    assert_eq!(kv.get(b"old", 10).unwrap().unwrap().as_ref(), b"keep");
}

#[test]
fn recovery_purges_conflicting_log_term_covered_by_checkpoint() {
    let old = LogId::new(openraft::CommittedLeaderId::new(1, 1), 1);
    let new = LogId::new(openraft::CommittedLeaderId::new(2, 1), 1);
    let mut log = LogCache::default();
    log.insert(
        Entry {
            log_id: old,
            payload: openraft::EntryPayload::Blank,
        },
        1,
        true,
    );
    let mut applied = AppliedState {
        last_applied: Some(new),
        ..Default::default()
    };
    assert!(reconcile_torn_recovery(&mut log, &mut applied));
    assert_eq!(applied.last_applied, Some(new));
    assert_eq!(applied.last_purged, Some(new));
    assert!(log.slots.is_empty());
}

struct Compatibility {
    finalized: std::sync::atomic::AtomicU64,
    formats: std::sync::Mutex<BTreeMap<u64, u16>>,
}
impl SnapshotCompatibility for Compatibility {
    fn finalized_cluster_version(&self) -> anyhow::Result<u64> {
        Ok(self.finalized.load(Ordering::SeqCst))
    }
    fn member_snapshot_versions(&self) -> anyhow::Result<BTreeMap<u64, u16>> {
        Ok(self.formats.lock().unwrap().clone())
    }
}

async fn mvcc_source() -> (NodusRaftStore, Arc<MemKvEngine>, Arc<Compatibility>, TxnId) {
    let kv = Arc::new(MemKvEngine::new());
    put(kv.as_ref(), b"row", b"old", 10);
    put(kv.as_ref(), b"row", b"new", 20);
    let pending = TxnId::new();
    kv.delete_intent(pending, Bytes::from_static(b"row"))
        .unwrap();
    put(kv.as_ref(), b"deleted", b"old", 10);
    let deleted = TxnId::new();
    kv.delete_intent(deleted, Bytes::from_static(b"deleted"))
        .unwrap();
    kv.commit(deleted, 20).unwrap();
    let compatibility = Arc::new(Compatibility {
        finalized: std::sync::atomic::AtomicU64::new(1),
        formats: std::sync::Mutex::new(BTreeMap::from([(1, 2), (2, 1)])),
    });
    let store = NodusRaftStore::with_kv(kv.clone())
        .unwrap()
        .with_snapshot_group("shard-a")
        .with_snapshot_compatibility(compatibility.clone());
    store.state_machine.write().await.last_membership = StoredMembership::new(
        None,
        openraft::Membership::new(
            vec![std::collections::BTreeSet::from([1])],
            BTreeMap::from([
                (1, openraft::BasicNode::new("one")),
                (2, openraft::BasicNode::new("learner")),
            ]),
        ),
    );
    (store, kv, compatibility, pending)
}

#[tokio::test]
async fn mvcc_snapshots_require_finalization_and_every_voter_and_learner() {
    let (mut source, _, compatibility, pending) = mvcc_source().await;
    // Deferred builds hand back a placeholder at no log position.
    let deferred = |snapshot: &Snapshot<NodusTypeConfig>| {
        snapshot.meta.last_log_id.is_none() && snapshot.meta.snapshot_id == "deferred"
    };
    let retry_now = |store: &NodusRaftStore| {
        store.deferral().clear();
    };
    assert!(deferred(&source.build_snapshot().await.unwrap()));
    compatibility.finalized.store(2, Ordering::SeqCst);
    retry_now(&source);
    assert!(
        deferred(&source.build_snapshot().await.unwrap()),
        "old learner blocks v2"
    );
    compatibility.formats.lock().unwrap().insert(2, 2);
    retry_now(&source);
    let snapshot = source.build_snapshot().await.unwrap();
    let built = snapshot.meta.snapshot_id.clone();
    let target = Arc::new(MemKvEngine::new());
    let mut receiver = NodusRaftStore::with_kv(target.clone())
        .unwrap()
        .with_snapshot_group("shard-a");
    receiver
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    assert_eq!(target.get(b"row", 10).unwrap().unwrap().as_ref(), b"old");
    assert_eq!(target.get(b"row", 20).unwrap().unwrap().as_ref(), b"new");
    assert!(target.get(b"deleted", 20).unwrap().is_none());
    assert_eq!(
        target.get(b"deleted", 10).unwrap().unwrap().as_ref(),
        b"old"
    );
    assert_eq!(
        target.pending_intent_keys(pending),
        vec![Bytes::from_static(b"row")]
    );
    target.commit(pending, 30).unwrap();
    assert!(target.get(b"row", 30).unwrap().is_none());
    compatibility.formats.lock().unwrap().remove(&2);
    // Without v2 the pending intent defers the build: the v2 snapshot stays.
    assert_eq!(
        source.build_snapshot().await.unwrap().meta.snapshot_id,
        built,
        "missing report must not count as support"
    );
}

#[tokio::test]
async fn mvcc_payload_checksum_group_and_metadata_mismatch_leave_old_state() {
    let (mut source, _, compatibility, _) = mvcc_source().await;
    compatibility.finalized.store(2, Ordering::SeqCst);
    compatibility.formats.lock().unwrap().insert(2, 2);
    let snapshot = source.build_snapshot().await.unwrap();
    let mut bytes = Vec::new();
    snapshot
        .snapshot
        .take(SNAPSHOT_MEMORY_LIMIT as u64)
        .read_to_end(&mut bytes)
        .await
        .unwrap();
    assert_eq!(&bytes[..6], b"NSNP\0\x02");
    for case in ["checksum", "metadata", "group", "truncated"] {
        let kv = Arc::new(MemKvEngine::new());
        put(kv.as_ref(), b"old", b"keep", 10);
        let mut store = NodusRaftStore::with_kv(kv.clone())
            .unwrap()
            .with_snapshot_group(if case == "group" {
                "shard-b"
            } else {
                "shard-a"
            });
        let mut meta = snapshot.meta.clone();
        let mut payload = bytes.clone();
        if case == "checksum" {
            payload[20] ^= 1;
        }
        if case == "metadata" {
            meta.snapshot_id = "tampered".into();
        }
        if case == "truncated" {
            payload.pop();
        }
        let mut file = store.begin_receiving_snapshot().await.unwrap();
        file.write_all(&payload).await.unwrap();
        file.flush().await.unwrap();
        assert!(store.install_snapshot(&meta, file).await.is_err());
        assert_eq!(kv.get(b"old", 10).unwrap().unwrap().as_ref(), b"keep");
        assert!(kv.get(b"row", 20).unwrap().is_none());
        assert!(kv.recovery_generation().unwrap().is_none());
    }
}

#[test]
fn mvcc_codec_deduplicates_equivalent_committed_versions() {
    let mut row =
        SnapshotRow::committed(Bytes::from_static(b"row"), Bytes::from_static(b"same"), 10);
    row.versions[0].txn_id = Some(TxnId::new());
    row.versions.push(row.versions[0].clone());
    row.versions[1].txn_id = Some(TxnId::new());
    v2::canonicalize(std::slice::from_mut(&mut row)).unwrap();
    assert_eq!(row.versions.len(), 1);
    assert_eq!(row.versions[0].value.as_deref(), Some(b"same".as_slice()));
    assert!(!row.versions[0].is_intent);
}

#[test]
fn mvcc_codec_rejects_conflicting_intents_and_duplicate_timestamps() {
    use nodus_storage_api::SnapshotValue;
    let mut row =
        SnapshotRow::committed(Bytes::from_static(b"row"), Bytes::from_static(b"one"), 10);
    row.versions.push(row.versions[0].clone());
    row.versions[1].value = Some(b"conflicting".to_vec());
    assert!(v2::canonicalize(std::slice::from_mut(&mut row)).is_err());
    row.versions = vec![SnapshotValue {
        value: None,
        version: 12,
        txn_id: Some(TxnId::new()),
        is_intent: true,
    }];
    assert!(v2::canonicalize(std::slice::from_mut(&mut row)).is_err());
}

#[tokio::test]
async fn catalog_snapshot_keeps_sql_history_and_legacy_clock_domains_separate() {
    use nodus_catalog::{
        CatalogReader, CatalogWriter, CreateDatabaseRequest, DatabaseId, MemoryCatalog,
    };
    use nodus_storage_api::catalog::{SQL_STATE_KEY, STATE_KEY, read_at};
    let kv = Arc::new(MemKvEngine::new());
    let cat = Arc::new(MemoryCatalog::new());
    for (name, key, version) in [
        ("legacy", STATE_KEY, 20_000),
        ("first_sql", SQL_STATE_KEY, 100),
        ("second_sql", SQL_STATE_KEY, 110),
    ] {
        cat.create_database(CreateDatabaseRequest {
            id: DatabaseId::new(),
            name: name.into(),
            owner_role_id: None,
        })
        .unwrap();
        let txn = TxnId::new();
        kv.write_intent(
            txn,
            Bytes::from_static(key),
            cat.export_raft_catalog().unwrap().into(),
        )
        .unwrap();
        kv.commit(txn, version).unwrap();
    }
    let mut source = NodusRaftStore::with_kv_and_catalog(kv, cat.clone(), cat)
        .unwrap()
        .with_snapshot_group("shard-meta")
        .with_snapshot_compatibility(Arc::new(Compatibility {
            finalized: std::sync::atomic::AtomicU64::new(6),
            formats: std::sync::Mutex::new(BTreeMap::from([(1, 2)])),
        }));
    source.state_machine.write().await.last_membership = StoredMembership::new(
        None,
        openraft::Membership::new(
            vec![[1].into()],
            BTreeMap::from([(1, openraft::BasicNode::new("meta"))]),
        ),
    );
    let snapshot = source.build_snapshot().await.unwrap();
    let target = Arc::new(MemKvEngine::new());
    let live = Arc::new(MemoryCatalog::new());
    let mut receiver =
        NodusRaftStore::with_kv_and_catalog(target.clone(), live.clone(), live.clone())
            .unwrap()
            .with_snapshot_group("shard-meta");
    receiver
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    assert!(live.get_database("second_sql").is_ok());
    let before_sql =
        MemoryCatalog::from_raft_catalog(&read_at(target.as_ref(), 99).unwrap().unwrap()).unwrap();
    assert!(before_sql.get_database("legacy").is_ok());
    assert!(before_sql.get_database("first_sql").is_err());
    let at_first_sql =
        MemoryCatalog::from_raft_catalog(&read_at(target.as_ref(), 100).unwrap().unwrap()).unwrap();
    assert!(at_first_sql.get_database("first_sql").is_ok());
    assert!(at_first_sql.get_database("second_sql").is_err());
    let legacy =
        MemoryCatalog::from_raft_catalog(&target.get(STATE_KEY, u64::MAX).unwrap().unwrap())
            .unwrap();
    assert!(legacy.get_database("first_sql").is_err());
}

#[tokio::test]
async fn oversized_checkpoint_defers_without_advancing_or_stopping_apply() {
    let kv = Arc::new(nodus_storage_lsm::LsmKvEngine::new());
    let mut store = NodusRaftStore::with_kv(kv.clone()).unwrap();
    // Bytes clones share their backing allocation.
    let value = Bytes::from(vec![1; 1024 * 1024]);
    for i in 1..=128u64 {
        let txn = TxnId::new();
        kv.write_intent(txn, Bytes::from(format!("row-{i}")), value.clone())
            .unwrap();
        kv.commit(txn, i).unwrap();
    }
    let snapshot = store.build_snapshot().await.unwrap();
    assert!(snapshot.meta.last_log_id.is_none());
    assert!(
        store
            .deferral()
            .current()
            .unwrap()
            .reason
            .contains("capacity")
    );
    let txn = TxnId::new();
    let entry = Entry {
        log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), 1),
        payload: EntryPayload::Normal(ShardCommand::PutIntent {
            txn_id: txn.0.to_string(),
            key: b"later".to_vec(),
            value: b"value".to_vec(),
            shard_id: None,
        }),
    };
    assert!(store.apply_to_state_machine(&[entry]).await.unwrap()[0].success);
    assert_eq!(
        kv.pending_intent_keys(txn),
        vec![Bytes::from_static(b"later")]
    );
}

#[tokio::test]
async fn read_fence_survives_streamed_install_and_cannot_regress() {
    use nodus_storage_api::catalog::{READ_FENCE_KEY, read_fence};
    let (source, kv, compatibility, _) = mvcc_source().await;
    let mut source = source.with_snapshot_group("shard-meta");
    compatibility.finalized.store(8, Ordering::SeqCst);
    compatibility.formats.lock().unwrap().insert(2, 2);
    let absent = source.build_snapshot().await.unwrap();
    const FIRST: [u8; 8] = 100u64.to_be_bytes();
    put(kv.as_ref(), READ_FENCE_KEY, &FIRST, 100);
    let earlier = source.build_snapshot().await.unwrap();
    const LAST: [u8; 8] = 200u64.to_be_bytes();
    put(kv.as_ref(), READ_FENCE_KEY, &LAST, 200);
    let current = source.build_snapshot().await.unwrap();
    let target = Arc::new(MemKvEngine::new());
    let mut receiver = NodusRaftStore::with_kv(target.clone())
        .unwrap()
        .with_snapshot_group("shard-meta");
    receiver
        .install_snapshot(&current.meta, current.snapshot)
        .await
        .unwrap();
    assert_eq!(read_fence(target.as_ref()).unwrap(), 200);
    for old in [absent, earlier] {
        assert!(
            receiver
                .install_snapshot(&old.meta, old.snapshot)
                .await
                .is_err()
        );
        assert_eq!(read_fence(target.as_ref()).unwrap(), 200);
    }
}

#[tokio::test]
async fn streamed_decoder_handles_fragmented_reads_and_rejects_trailing_data() {
    struct Fragmented<'a>(&'a [u8]);
    impl std::io::Read for Fragmented<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let count = buf.len().min(3);
            std::io::Read::read(&mut self.0, &mut buf[..count])
        }
    }
    let (mut source, _, compatibility, _) = mvcc_source().await;
    compatibility.finalized.store(2, Ordering::SeqCst);
    compatibility.formats.lock().unwrap().insert(2, 2);
    let mut snapshot = source.build_snapshot().await.unwrap();
    let mut bytes = Vec::new();
    snapshot.snapshot.read_to_end(&mut bytes).await.unwrap();
    let length = bytes.len() as u64;
    let decode = |bytes: &[u8]| v2::decode(Fragmented(bytes), length, "shard-a", &snapshot.meta);
    assert_eq!(decode(&bytes).unwrap().1.len(), 2);
    bytes.push(0);
    assert!(decode(&bytes).is_err());
    bytes.truncate(length as usize - 1);
    assert!(decode(&bytes).is_err());
}

#[tokio::test]
async fn publishing_a_frozen_snapshot_allows_apply_and_keeps_the_original_cut() {
    let (mut source, _, compatibility, _) = mvcc_source().await;
    compatibility.finalized.store(2, Ordering::SeqCst);
    compatibility.formats.lock().unwrap().insert(2, 2);
    let entry = |index| Entry {
        log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Blank,
    };
    source.apply_to_state_machine(&[entry(1)]).await.unwrap();
    let mut builder = source.clone();
    let descriptor = source.current_snapshot_meta.clone();
    let pause = descriptor.write().await;
    let build = tokio::spawn(async move { builder.build_snapshot().await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if std::fs::read_dir(&source.snapshot_dir).unwrap().any(|e| {
                e.unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("build-")
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(source.snapshot_publication.try_lock().is_err());
        source.apply_to_state_machine(&[entry(2)]).await.unwrap();
    })
    .await
    .expect("snapshot publication held the apply lock");
    drop(pause);
    let snapshot = build.await.unwrap();
    assert_eq!(snapshot.meta.last_log_id, Some(entry(1).log_id));
    assert_eq!(
        source.state_machine.read().await.last_applied_log,
        Some(entry(2).log_id)
    );
}
