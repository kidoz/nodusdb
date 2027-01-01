//! Exit a child process on the real path, without unwinding the LSM or Raft.
use super::*;
use nodus_storage_lsm::LsmKvEngine;

pub(super) fn cut(operation: &str, index: u64) {
    if let Ok(point) = std::env::var("NODUS_TEST_RAFT_CUT")
        && point == format!("{operation}-{index}")
    {
        std::process::exit(42);
    }
}

fn entry(index: u64, cmd: ShardCommand) -> Entry<NodusTypeConfig> {
    Entry {
        log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(cmd),
    }
}

#[tokio::test]
async fn crash_preserves_conditional_apply_and_log_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = std::env::var_os("NODUS_TEST_RAFT_DIR").map(PathBuf::from);
    let [a, b, c] = [1, 2, 3].map(|n| TxnId(uuid::Uuid::from_u128(n)));
    let put = |i, id: TxnId, value: &str| {
        entry(
            i,
            ShardCommand::PutIntent {
                txn_id: id.0.to_string(),
                key: b"k".to_vec(),
                value: value.as_bytes().to_vec(),
                shard_id: None,
            },
        )
    };
    let commit = |i, id: TxnId| {
        entry(
            i,
            ShardCommand::CommitTxn {
                txn_id: id.0.to_string(),
                commit_ts: 100 + i,
                shard_id: None,
            },
        )
    };
    let log = [
        put(1, a, "one"),
        put(2, b, "two"),
        commit(3, a),
        put(4, c, "three"),
        commit(5, c),
    ];
    if let Some(path) = path {
        let kv = Arc::new(LsmKvEngine::with_wal(&path, None).unwrap());
        let mut store = NodusRaftStore::with_kv_at(kv, path.join("snap")).unwrap();
        store.append_to_log(log.to_vec()).await.unwrap();
        store.apply_to_state_machine(&log[..1]).await.unwrap();
        if std::env::var("NODUS_TEST_RAFT_CUT")
            .unwrap()
            .starts_with("truncate")
        {
            store
                .delete_conflict_logs_since(log[1].log_id)
                .await
                .unwrap();
        } else {
            store.apply_to_state_machine(&log[1..3]).await.unwrap();
        }
        panic!("exit point was not reached");
    }
    for (point, applied, end) in [
        ("apply-2", 1, 5),
        ("staged-3", 2, 5),
        ("published-3", 3, 5),
        ("truncate-5", 1, 4),
        ("truncate-3", 1, 2),
    ] {
        let path = dir.path().join(point);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "crash_tests::crash_preserves_conditional_apply_and_log_prefix",
            ])
            .env("NODUS_TEST_RAFT_CUT", point)
            .env("NODUS_TEST_RAFT_DIR", &path)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(42), "{point}");
        let kv = Arc::new(LsmKvEngine::with_wal(&path, None).unwrap());
        let mut store = NodusRaftStore::with_kv_at(kv.clone(), path.join("snap")).unwrap();
        assert_eq!(
            store.last_applied_state().await.unwrap().0.unwrap().index,
            applied
        );
        let recovered = store.try_get_log_entries(..).await.unwrap();
        assert_eq!(
            recovered.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
            (1..=end).collect::<Vec<_>>()
        );
        if !point.starts_with("truncate") {
            assert_eq!(
                kv.get(b"k", u64::MAX).unwrap().as_deref(),
                (applied >= 3).then_some(b"one".as_slice())
            );
            assert_eq!(kv.pending_intent_keys(a).is_empty(), applied >= 3);
            assert!(!kv.has_pending_intents(b"\0raft\0").unwrap());
            let results = store
                .apply_to_state_machine(&recovered[applied as usize..])
                .await
                .unwrap();
            assert!(results.iter().rev().take(3).all(|r| r.success));
            assert!(kv.pending_intent_keys(b).is_empty());
            assert_eq!(
                kv.get(b"k", u64::MAX).unwrap().as_deref(),
                Some(b"three".as_slice())
            );
        }
    }
}

#[test]
fn broken_unapplied_suffix_is_refused() {
    let kv = Arc::new(nodus_storage_mem::MemKvEngine::new());
    let meta = RaftMetaStore::new(kv.clone()).unwrap();
    let blank = |index| Entry {
        log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Blank,
    };
    meta.append_entries(&[blank(1), blank(3)]).unwrap();
    let err = NodusRaftStore::with_kv(kv).err().unwrap();
    assert!(err.to_string().contains("Raft log gap"));
    assert_eq!(meta.load_log().unwrap().slots.len(), 2);
}

#[tokio::test]
async fn closing_waits_for_the_last_storage_worker() {
    let store = NodusRaftStore::new();
    let builder = store.clone();
    let closed = store.closed();
    tokio::pin!(closed);
    drop(store);
    tokio::select! {
        biased;
        () = &mut closed => panic!("a snapshot builder still owns the store"),
        () = tokio::task::yield_now() => {}
    }
    drop(builder);
    tokio::time::timeout(std::time::Duration::from_secs(2), closed)
        .await
        .unwrap();
}

#[tokio::test]
async fn read_fence_and_applied_pointer_recover_together() {
    use nodus_storage_api::catalog::{READ_FENCE_KEY, read_fence};
    let cmd = entry(1, ShardCommand::ReadFenceV8 { read_ts: 500 });
    if let Some(path) = std::env::var_os("NODUS_TEST_FENCE_DIR").map(PathBuf::from) {
        let kv = Arc::new(LsmKvEngine::with_wal(&path, None).unwrap());
        let session = uuid::Uuid::new_v4();
        let mut report = upgrade::CapabilityV1::local(1, session);
        report.ready_for_finalize = true;
        let gate = upgrade::RecordV1 {
            version: 1,
            revision: 1,
            phase: upgrade::Phase::Finalized,
            cluster_version: upgrade::READ_FENCE_LEVEL,
            session,
            membership: StoredMembership::new(
                None,
                openraft::Membership::new(
                    vec![[1].into()],
                    BTreeMap::from([(1, openraft::BasicNode::new("one"))]),
                ),
            ),
            reports: BTreeMap::from([(1, report)]),
        };
        let id = TxnId::new();
        kv.write_intent(
            id,
            Bytes::from_static(upgrade::KEY),
            serde_json::to_vec(&gate).unwrap().into(),
        )
        .unwrap();
        kv.commit(id, 1).unwrap();
        let mut store = NodusRaftStore::with_kv_at(kv, path.join("snap"))
            .unwrap()
            .with_snapshot_group("shard-meta");
        store.append_to_log([cmd.clone()]).await.unwrap();
        store.apply_to_state_machine(&[cmd]).await.unwrap();
        panic!("exit point was not reached");
    }
    let dir = tempfile::tempdir().unwrap();
    for (point, published) in [("staged-1", false), ("published-1", true)] {
        let path = dir.path().join(point);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "crash_tests::read_fence_and_applied_pointer_recover_together",
            ])
            .env("NODUS_TEST_RAFT_CUT", point)
            .env("NODUS_TEST_FENCE_DIR", &path)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(42));
        let kv = Arc::new(LsmKvEngine::with_wal(&path, None).unwrap());
        let mut store = NodusRaftStore::with_kv_at(kv.clone(), path.join("snap"))
            .unwrap()
            .with_snapshot_group("shard-meta");
        assert_eq!(
            store.last_applied_state().await.unwrap().0,
            published.then_some(cmd.log_id)
        );
        assert_eq!(
            read_fence(kv.as_ref()).unwrap(),
            if published { 500 } else { 0 }
        );
        if !published {
            let entries = store.try_get_log_entries(..).await.unwrap();
            assert!(store.apply_to_state_machine(&entries).await.unwrap()[0].success);
        }
        assert_eq!(read_fence(kv.as_ref()).unwrap(), 500);
        assert!(!kv.key_has_intent(READ_FENCE_KEY).unwrap());
        assert_eq!(
            store.last_applied_state().await.unwrap().0,
            Some(cmd.log_id)
        );
    }
}
