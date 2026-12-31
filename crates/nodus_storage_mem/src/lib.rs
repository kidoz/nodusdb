use anyhow::Result;
use bytes::Bytes;
use nodus_mvcc::{GcMode, VersionChain};
use nodus_storage_api::{
    IntentOperation, IntentReplacement, KeyRange, KvEngine, KvPair, KvResult, KvVersion,
    PendingIntents, Timestamp, TxnId,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;

pub struct MemKvEngine {
    snapshot_gate: RwLock<()>,
    // simplified: key -> version chain
    store: RwLock<BTreeMap<Bytes, VersionChain>>,
    /// Transaction id → its outstanding intent keys, each stamped with its
    /// write time (HLC-scale wall-clock µs) so intent age survives restart.
    intents: RwLock<HashMap<TxnId, Vec<(Bytes, Timestamp)>>>,
}

impl MemKvEngine {
    pub fn new() -> Self {
        Self {
            snapshot_gate: RwLock::new(()),
            store: RwLock::new(BTreeMap::new()),
            intents: RwLock::new(HashMap::new()),
        }
    }
}

impl Default for MemKvEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl KvEngine for MemKvEngine {
    fn atomic_commit_batch(&self) -> bool {
        true
    }

    fn scan_limited(
        &self,
        range: KeyRange,
        read_ts: Timestamp,
        limit: usize,
    ) -> Result<Box<dyn Iterator<Item = Result<KvPair>> + Send>> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let guard = self.store.read().unwrap();
        let rows: Vec<_> = guard
            .range(range.start..range.end)
            .filter_map(|(key, chain)| {
                chain.read(read_ts).map(|value| {
                    Ok(KvPair {
                        key: key.clone(),
                        value: Bytes::copy_from_slice(value),
                        version: chain
                            .versions
                            .iter()
                            .filter(|v| v.is_visible(read_ts))
                            .map(|v| v.version)
                            .max()
                            .unwrap_or(0),
                    })
                })
            })
            .take(limit)
            .collect();
        Ok(Box::new(rows.into_iter()))
    }
    fn snapshot_rows(
        &self,
        scope: &nodus_storage_api::SnapshotScope,
    ) -> Result<Vec<nodus_storage_api::SnapshotRow>> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let store = self.store.read().unwrap();
        let mut rows = Vec::new();
        let mut size = 0usize;
        for (key, chain) in store.iter().filter(|(k, _)| scope.owns(k)) {
            size += key.len()
                + chain
                    .versions
                    .iter()
                    .map(|v| v.value.as_ref().map_or(0, Vec::len) + 64)
                    .sum::<usize>();
            anyhow::ensure!(
                size <= nodus_storage_api::snapshot::SNAPSHOT_MEMORY_LIMIT,
                "snapshot exceeds checkpoint memory limit"
            );
            rows.push(nodus_storage_api::SnapshotRow {
                key: key.clone(),
                versions: chain.versions.clone().into_iter().map(Into::into).collect(),
            });
        }
        Ok(rows)
    }

    fn replace_snapshot(
        &self,
        scope: &nodus_storage_api::SnapshotScope,
        rows: Vec<nodus_storage_api::SnapshotRow>,
        pointers: Vec<nodus_storage_api::SnapshotRow>,
    ) -> Result<()> {
        nodus_storage_api::snapshot::check_snapshot_size(&rows)?;
        nodus_storage_api::snapshot::check_snapshot_size(&pointers)?;
        anyhow::ensure!(
            rows.iter()
                .chain(&pointers)
                .flat_map(|r| &r.versions)
                .all(|v| !v.is_intent || v.txn_id.is_some()),
            "snapshot intent has no transaction"
        );
        anyhow::ensure!(
            rows.iter().all(|r| scope.owns(&r.key)),
            "snapshot escaped scope"
        );
        let _snapshot = self.snapshot_gate.write().unwrap();
        let mut store = self.store.write().unwrap();
        let mut intents = self.intents.write().unwrap();
        store.retain(|key, _| !scope.owns(key));
        for row in rows.into_iter().chain(pointers) {
            store.insert(
                row.key,
                VersionChain {
                    versions: row.versions.into_iter().map(Into::into).collect(),
                },
            );
        }
        let generation = nodus_storage_api::recovery::RecoveryGeneration::checkpoint_row(0);
        store.insert(
            generation.key,
            VersionChain {
                versions: generation.versions.into_iter().map(Into::into).collect(),
            },
        );
        intents.clear();
        // Snapshot rows carry no intent timestamps, so restored intents are
        // stamped now: they read as young, deferring janitor action (the safe
        // direction) until they genuinely age out here.
        let installed_at = nodus_storage_api::wallclock_micros();
        for (key, chain) in store.iter() {
            for v in &chain.versions {
                if v.is_intent
                    && let Some(txn) = v.txn_id
                {
                    intents
                        .entry(txn)
                        .or_default()
                        .push((key.clone(), installed_at));
                }
            }
        }
        Ok(())
    }

    fn pending_intents(&self, prefix: &[u8]) -> Result<Vec<PendingIntents>> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let intents = self.intents.read().unwrap();
        Ok(intents
            .iter()
            .filter_map(|(txn_id, keys)| {
                let matched: Vec<&(Bytes, Timestamp)> =
                    keys.iter().filter(|(k, _)| k.starts_with(prefix)).collect();
                if matched.is_empty() {
                    return None;
                }
                let oldest_ts = matched.iter().map(|(_, ts)| *ts).min().unwrap_or(0);
                Some(PendingIntents {
                    txn_id: *txn_id,
                    keys: matched.iter().map(|(k, _)| k.clone()).collect(),
                    oldest_ts,
                })
            })
            .collect())
    }

    fn own_intent_value(&self, txn: TxnId, key: &[u8]) -> Result<Option<Bytes>> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        Ok(self
            .store
            .read()
            .unwrap()
            .get(key)
            .and_then(|chain| chain.active_intent())
            .filter(|intent| intent.txn_id == Some(txn))
            .and_then(|intent| intent.value.as_deref())
            .map(Bytes::copy_from_slice))
    }

    fn key_has_intent(&self, key: &[u8]) -> Result<bool> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        Ok(self
            .store
            .read()
            .unwrap()
            .get(key)
            .is_some_and(|chain| chain.active_intent().is_some()))
    }

    fn has_pending_intents(&self, prefix: &[u8]) -> Result<bool> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        Ok(self
            .intents
            .read()
            .unwrap()
            .values()
            .flatten()
            .any(|(key, _)| key.starts_with(prefix)))
    }

    fn latest_version(&self, key: &[u8]) -> Result<Option<Timestamp>> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let guard = self.store.read().unwrap();
        Ok(guard
            .get(key)
            .and_then(|chain| chain.visible_at(u64::MAX))
            .map(|v| v.version))
    }

    fn get(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<Bytes>> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let guard = self.store.read().unwrap();
        if let Some(chain) = guard.get(key)
            && let Some(val) = chain.read(read_ts)
        {
            return Ok(Some(Bytes::from(val.to_vec())));
        }
        Ok(None)
    }

    fn scan(
        &self,
        range: KeyRange,
        read_ts: Timestamp,
    ) -> Result<Box<dyn Iterator<Item = Result<KvPair>> + Send>> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let guard = self.store.read().unwrap();
        let mut results = Vec::new();

        for (k, chain) in guard.range(range.start..range.end) {
            if let Some(val) = chain.read(read_ts) {
                // Find the version of this read - for the scanner we need the actual version.
                // We'll peek into the versions since `read` just gives us the value.
                let version = chain
                    .versions
                    .iter()
                    .filter(|v| v.is_visible(read_ts))
                    .map(|v| v.version)
                    .max()
                    .unwrap_or(0);

                results.push(Ok(KvPair {
                    key: k.clone(),
                    value: Bytes::from(val.to_vec()),
                    version,
                }));
            }
        }

        Ok(Box::new(results.into_iter()))
    }

    fn scan_versions(
        &self,
        range: KeyRange,
        since_ts: Timestamp,
        read_ts: Timestamp,
    ) -> Result<Box<dyn Iterator<Item = Result<KvVersion>> + Send>> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let guard = self.store.read().unwrap();
        let mut results = Vec::new();

        for (key, chain) in guard.range(range.start..range.end) {
            for version in chain
                .versions
                .iter()
                .filter(|v| !v.is_intent && v.version > since_ts && v.version <= read_ts)
            {
                results.push(Ok(KvVersion {
                    key: key.clone(),
                    value: version
                        .value
                        .as_ref()
                        .map(|value| Bytes::from(value.clone())),
                    version: version.version,
                }));
            }
        }
        results.sort_by(|a, b| match (a, b) {
            (Ok(left), Ok(right)) => left
                .key
                .cmp(&right.key)
                .then_with(|| left.version.cmp(&right.version)),
            _ => std::cmp::Ordering::Equal,
        });

        Ok(Box::new(results.into_iter()))
    }

    fn write_intent(&self, txn_id: TxnId, key: Bytes, value: Bytes) -> KvResult<()> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let mut store_guard = self.store.write().unwrap();
        let mut intents_guard = self.intents.write().unwrap();

        let chain = store_guard.entry(key.clone()).or_default();
        chain.write_intent(txn_id, value.to_vec())?;

        intents_guard
            .entry(txn_id)
            .or_default()
            .push((key, nodus_storage_api::wallclock_micros()));
        Ok(())
    }

    fn delete_intent(&self, txn_id: TxnId, key: Bytes) -> KvResult<()> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let mut store_guard = self.store.write().unwrap();
        let mut intents_guard = self.intents.write().unwrap();

        let chain = store_guard.entry(key.clone()).or_default();
        chain.delete_intent(txn_id)?;

        intents_guard
            .entry(txn_id)
            .or_default()
            .push((key, nodus_storage_api::wallclock_micros()));
        Ok(())
    }

    fn write_intent_batch(&self, txn_id: TxnId, ops: Vec<IntentOperation>) -> KvResult<()> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let mut store_guard = self.store.write().unwrap();
        let mut intents_guard = self.intents.write().unwrap();

        for op in &ops {
            if let Some(intent) = store_guard
                .get(op.key())
                .and_then(|chain| chain.active_intent())
                && intent.txn_id != Some(txn_id)
            {
                return Err(nodus_storage_api::KvError::WriteConflict(txn_id));
            }
        }

        for op in ops {
            let key = match &op {
                IntentOperation::Put { key, .. } | IntentOperation::Delete { key } => key.clone(),
            };
            let chain = store_guard.entry(key.clone()).or_default();
            match op {
                IntentOperation::Put { value, .. } => chain.write_intent(txn_id, value.to_vec())?,
                IntentOperation::Delete { .. } => chain.delete_intent(txn_id)?,
            }
            intents_guard
                .entry(txn_id)
                .or_default()
                .push((key, nodus_storage_api::wallclock_micros()));
        }
        Ok(())
    }

    fn replace_intent(
        &self,
        txn_id: TxnId,
        key: Bytes,
        replacement: IntentReplacement,
    ) -> KvResult<()> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let mut store_guard = self.store.write().unwrap();
        let mut intents_guard = self.intents.write().unwrap();
        let chain = store_guard.entry(key.clone()).or_default();
        chain
            .versions
            .retain(|v| !(v.is_intent && v.txn_id == Some(txn_id)));
        match replacement {
            IntentReplacement::Put(value) => {
                chain.write_intent(txn_id, value.to_vec())?;
                intents_guard
                    .entry(txn_id)
                    .or_default()
                    .push((key, nodus_storage_api::wallclock_micros()));
            }
            IntentReplacement::Delete => {
                chain.delete_intent(txn_id)?;
                intents_guard
                    .entry(txn_id)
                    .or_default()
                    .push((key, nodus_storage_api::wallclock_micros()));
            }
            IntentReplacement::Clear => {
                if let Some(keys) = intents_guard.get_mut(&txn_id) {
                    keys.retain(|(k, _)| k != &key);
                    if keys.is_empty() {
                        intents_guard.remove(&txn_id);
                    }
                }
            }
        }
        Ok(())
    }

    fn pending_intent_keys(&self, txn_id: TxnId) -> Vec<Bytes> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        self.intents
            .read()
            .unwrap()
            .get(&txn_id)
            .map(|keys| keys.iter().map(|(k, _)| k.clone()).collect())
            .unwrap_or_default()
    }

    fn commit(&self, txn_id: TxnId, commit_ts: Timestamp) -> KvResult<()> {
        self.commit_batch(vec![(txn_id, commit_ts)])
    }

    fn commit_batch(&self, commits: Vec<(TxnId, Timestamp)>) -> KvResult<()> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let mut store_guard = self.store.write().unwrap();
        let mut intents_guard = self.intents.write().unwrap();

        for (txn_id, commit_ts) in commits {
            if let Some(keys) = intents_guard.remove(&txn_id) {
                for (key, _) in keys {
                    if let Some(chain) = store_guard.get_mut(&key) {
                        let _ = chain.commit(txn_id, commit_ts);
                    }
                }
            }
        }
        Ok(())
    }

    fn abort(&self, txn_id: TxnId) -> KvResult<()> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let mut store_guard = self.store.write().unwrap();
        let mut intents_guard = self.intents.write().unwrap();

        if let Some(keys) = intents_guard.remove(&txn_id) {
            for (key, _) in keys {
                if let Some(chain) = store_guard.get_mut(&key) {
                    let _ = chain.abort(txn_id);
                }
            }
        }
        Ok(())
    }

    fn garbage_collect(&self, watermark: Timestamp) -> Result<usize> {
        let _snapshot = self.snapshot_gate.read().unwrap();
        let mut store = self.store.write().unwrap();
        let mut removed = 0usize;
        let mut dead_keys = Vec::new();

        for (key, chain) in store.iter_mut() {
            // Single-source store: there is no older source a reader could
            // fall through to, so a newest-visible tombstone is fully
            // reclaimable here.
            removed += chain.garbage_collect(watermark, GcMode::Complete);
            if chain.versions.is_empty() {
                dead_keys.push(key.clone());
            }
        }

        for k in dead_keys {
            store.remove(&k);
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limited_scans_bound_visible_rows_and_preserve_nested_namespace_keys() {
        let raw = std::sync::Arc::new(MemKvEngine::new());
        let outer = std::sync::Arc::new(nodus_storage_api::NamespacedKvEngine::new(
            raw.clone(),
            "outer",
        ));
        let inner = nodus_storage_api::NamespacedKvEngine::new(outer, "inner");
        for i in 0..20u8 {
            let txn = TxnId::new();
            inner
                .write_intent(txn, Bytes::from(vec![i]), Bytes::from(vec![i]))
                .unwrap();
            inner.commit(txn, 10).unwrap();
        }
        let deleted = TxnId::new();
        inner.delete_intent(deleted, Bytes::from(vec![0])).unwrap();
        inner.commit(deleted, 20).unwrap();
        let range = || KeyRange {
            start: Bytes::new(),
            end: Bytes::from(vec![255]),
        };
        let keys = |ts, limit| {
            inner
                .scan_limited(range(), ts, limit)
                .unwrap()
                .map(|r| r.unwrap().key[0])
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(10, 3), [0, 1, 2]);
        assert_eq!(keys(20, 3), [1, 2, 3]);
        assert!(keys(20, 0).is_empty());
        assert_eq!(keys(20, 100).len(), 19);
    }
    #[test]
    fn namespace_reclamation_is_idempotent_and_preserves_other_namespaces() {
        let raw = std::sync::Arc::new(MemKvEngine::new());
        let retired = nodus_storage_api::NamespacedKvEngine::new(raw.clone(), "shard-retired");
        let survivor = nodus_storage_api::NamespacedKvEngine::new(raw.clone(), "shard-survivor");
        for (engine, key, value) in [
            (&retired, b"row".as_slice(), b"retired".as_slice()),
            (&survivor, b"row".as_slice(), b"survivor".as_slice()),
        ] {
            let txn = TxnId::new();
            engine
                .write_intent(txn, Bytes::from_static(key), Bytes::from_static(value))
                .unwrap();
            engine.commit(txn, 10).unwrap();
        }

        raw.reclaim_namespace(b"shard-retired\0").unwrap();
        assert!(retired.get(b"row", 10).unwrap().is_none());
        assert!(
            retired
                .snapshot_rows(&nodus_storage_api::SnapshotScope::default())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            survivor.get(b"row", 10).unwrap(),
            Some(Bytes::from_static(b"survivor"))
        );
        let generation = raw.recovery_generation().unwrap();
        raw.reclaim_namespace(b"shard-retired\0").unwrap();
        assert_eq!(raw.recovery_generation().unwrap(), generation);
        assert!(raw.reclaim_namespace(b"").is_err());
    }

    use nodus_storage_api::KvError;

    #[test]
    fn test_mvcc_visibility() {
        let engine = MemKvEngine::new();
        let k1 = Bytes::from("k1");
        let v1 = Bytes::from("v1");

        let txn = TxnId::new();
        engine.write_intent(txn, k1.clone(), v1.clone()).unwrap();

        // Cannot read intent before commit
        let res = engine.get(k1.as_ref(), 10).unwrap();
        assert!(res.is_none());

        engine.commit(txn, 10).unwrap();

        // Visible after commit at correct timestamp
        let res = engine.get(k1.as_ref(), 10).unwrap();
        assert_eq!(res.unwrap(), v1);

        // Not visible at older timestamp
        let res = engine.get(k1.as_ref(), 9).unwrap();
        assert!(res.is_none());
    }

    #[test]
    fn test_scan_versions_includes_tombstones() {
        let engine = MemKvEngine::new();
        let key = Bytes::from("k1");

        let put = TxnId::new();
        engine
            .write_intent(put, key.clone(), Bytes::from("v1"))
            .unwrap();
        engine.commit(put, 10).unwrap();

        let delete = TxnId::new();
        engine.delete_intent(delete, key.clone()).unwrap();
        engine.commit(delete, 20).unwrap();

        let versions: Vec<_> = engine
            .scan_versions(
                KeyRange {
                    start: Bytes::from("k"),
                    end: Bytes::from("l"),
                },
                10,
                30,
            )
            .unwrap()
            .map(|item| item.unwrap())
            .collect();

        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].key, key);
        assert_eq!(versions[0].version, 20);
        assert!(versions[0].value.is_none());
    }

    #[test]
    fn get_reads_a_committed_delete_as_absent() {
        // The `KvEngine::get` contract: after a delete commits, the key reads
        // as absent at timestamps at or after the commit (a tombstone is not
        // "no version"), while older snapshots still see the value.
        let engine = MemKvEngine::new();
        let k = Bytes::from("k");

        let t1 = TxnId::new();
        engine
            .write_intent(t1, k.clone(), Bytes::from("v1"))
            .unwrap();
        engine.commit(t1, 10).unwrap();

        let t2 = TxnId::new();
        engine.delete_intent(t2, k.clone()).unwrap();
        engine.commit(t2, 20).unwrap();

        assert_eq!(engine.get(k.as_ref(), 20).unwrap(), None);
        assert_eq!(engine.get(k.as_ref(), u64::MAX).unwrap(), None);
        assert_eq!(engine.get(k.as_ref(), 15).unwrap(), Some(Bytes::from("v1")));
    }

    #[test]
    fn pending_intents_lists_keys_with_write_age() {
        let engine = MemKvEngine::new();
        let before = nodus_storage_api::wallclock_micros();
        let txn = TxnId::new();
        engine
            .write_intent(txn, Bytes::from("a"), Bytes::from("1"))
            .unwrap();
        engine
            .write_intent(txn, Bytes::from("b"), Bytes::from("2"))
            .unwrap();
        let other = TxnId::new();
        engine
            .write_intent(other, Bytes::from("z"), Bytes::from("9"))
            .unwrap();

        let all = engine.pending_intents(b"").unwrap();
        assert_eq!(all.len(), 2);
        let listed = all.iter().find(|p| p.txn_id == txn).unwrap();
        assert_eq!(listed.keys.len(), 2);
        assert!(listed.oldest_ts >= before);
        assert!(listed.oldest_ts <= nodus_storage_api::wallclock_micros());

        // Prefix filtering matches keys, and abort removes the listing.
        let filtered = engine.pending_intents(b"a").unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].keys, vec![Bytes::from("a")]);
        engine.abort(txn).unwrap();
        assert_eq!(engine.pending_intents(b"a").unwrap().len(), 0);
        assert!(!engine.has_pending_intents(b"a").unwrap());
        assert!(engine.has_pending_intents(b"z").unwrap());
    }

    #[test]
    fn aborting_an_intent_unblocks_a_blocked_writer() {
        // The janitor's core guarantee: once the abandoned intent is aborted,
        // a transaction blocked on WriteConflict can write and commit.
        let engine = MemKvEngine::new();
        let key = Bytes::from("k");

        let abandoned = TxnId::new();
        engine
            .write_intent(abandoned, key.clone(), Bytes::from("stale"))
            .unwrap();

        let writer = TxnId::new();
        let blocked = engine.write_intent(writer, key.clone(), Bytes::from("new"));
        assert!(
            matches!(blocked, Err(KvError::WriteConflict(_))),
            "the pending intent must block the writer"
        );

        engine.abort(abandoned).unwrap();
        engine
            .write_intent(writer, key.clone(), Bytes::from("new"))
            .unwrap();
        engine.commit(writer, 10).unwrap();
        assert_eq!(
            engine.get(key.as_ref(), 10).unwrap(),
            Some(Bytes::from("new"))
        );
    }

    #[test]
    fn test_garbage_collect_prunes_old_versions() {
        let engine = MemKvEngine::new();
        let k = Bytes::from("k");

        let t1 = TxnId::new();
        engine
            .write_intent(t1, k.clone(), Bytes::from("v1"))
            .unwrap();
        engine.commit(t1, 5).unwrap();

        let t2 = TxnId::new();
        engine
            .write_intent(t2, k.clone(), Bytes::from("v2"))
            .unwrap();
        engine.commit(t2, 10).unwrap();

        // With no reader below 10, the version at ts=5 is reclaimable.
        let removed = engine.garbage_collect(10).unwrap();
        assert_eq!(removed, 1);
        // Latest value still readable.
        assert_eq!(
            engine.get(k.as_ref(), 10).unwrap().unwrap(),
            Bytes::from("v2")
        );

        // Idempotent: a second pass reclaims nothing.
        assert_eq!(engine.garbage_collect(10).unwrap(), 0);
    }

    #[test]
    fn intent_batch_conflict_publishes_none_of_the_batch() {
        let engine = MemKvEngine::new();
        let blocker = TxnId::new();
        let writer = TxnId::new();
        engine
            .write_intent(blocker, Bytes::from("blocked"), Bytes::from("old"))
            .unwrap();

        let result = engine.write_intent_batch(
            writer,
            vec![
                IntentOperation::Put {
                    key: Bytes::from("fresh"),
                    value: Bytes::from("new"),
                },
                IntentOperation::Put {
                    key: Bytes::from("blocked"),
                    value: Bytes::from("new"),
                },
            ],
        );

        assert!(matches!(result, Err(KvError::WriteConflict(id)) if id == writer));
        assert!(engine.pending_intent_keys(writer).is_empty());
        assert!(
            !engine
                .store
                .read()
                .unwrap()
                .contains_key(b"fresh".as_slice())
        );
        assert_eq!(
            engine.pending_intent_keys(blocker),
            vec![Bytes::from("blocked")]
        );
    }

    #[test]
    fn intent_batch_same_txn_duplicate_keys_keep_last_operation() {
        let engine = MemKvEngine::new();
        let txn = TxnId::new();
        engine
            .write_intent_batch(
                txn,
                vec![
                    IntentOperation::Put {
                        key: Bytes::from("key"),
                        value: Bytes::from("first"),
                    },
                    IntentOperation::Delete {
                        key: Bytes::from("key"),
                    },
                    IntentOperation::Put {
                        key: Bytes::from("key"),
                        value: Bytes::from("last"),
                    },
                    IntentOperation::Delete {
                        key: Bytes::from("deleted"),
                    },
                ],
            )
            .unwrap();
        engine.commit(txn, 10).unwrap();

        assert_eq!(engine.get(b"key", 10).unwrap(), Some(Bytes::from("last")));
        assert_eq!(engine.get(b"deleted", 10).unwrap(), None);
    }

    #[test]
    fn commit_batch_publishes_every_transaction() {
        let engine = MemKvEngine::new();
        let first = TxnId::new();
        let second = TxnId::new();
        for (txn, key) in [(first, "a"), (second, "b")] {
            engine
                .write_intent(txn, Bytes::from(key), Bytes::from(key))
                .unwrap();
        }
        engine
            .commit_batch(vec![(first, 10), (second, 20)])
            .unwrap();
        engine.commit_batch(Vec::new()).unwrap();

        assert_eq!(engine.get(b"a", 10).unwrap(), Some(Bytes::from("a")));
        assert_eq!(engine.get(b"b", 20).unwrap(), Some(Bytes::from("b")));
        assert!(engine.pending_intent_keys(first).is_empty());
        assert!(engine.pending_intent_keys(second).is_empty());
    }

    #[test]
    fn namespaced_batches_isolate_keys_and_transaction_ids() {
        let inner = std::sync::Arc::new(MemKvEngine::new());
        let left = nodus_storage_api::NamespacedKvEngine::new(inner.clone(), "left");
        let right = nodus_storage_api::NamespacedKvEngine::new(inner, "right");
        let txn = TxnId::new();
        for engine in [&left, &right] {
            engine
                .write_intent_batch(
                    txn,
                    vec![IntentOperation::Put {
                        key: Bytes::from("key"),
                        value: Bytes::from("value"),
                    }],
                )
                .unwrap();
            assert_eq!(engine.pending_intent_keys(txn), vec![Bytes::from("key")]);
        }

        left.commit_batch(vec![(txn, 10)]).unwrap();
        assert_eq!(left.get(b"key", 10).unwrap(), Some(Bytes::from("value")));
        assert_eq!(right.get(b"key", 10).unwrap(), None);
        right.commit_batch(vec![(txn, 20)]).unwrap();
        assert_eq!(right.get(b"key", 20).unwrap(), Some(Bytes::from("value")));
    }

    #[test]
    fn nested_namespace_pending_keys_stay_logical_and_isolated() {
        let raw = std::sync::Arc::new(MemKvEngine::new());
        let outer = std::sync::Arc::new(nodus_storage_api::NamespacedKvEngine::new(
            raw.clone(),
            "outer",
        ));
        let inner = nodus_storage_api::NamespacedKvEngine::new(outer, "inner");
        let txn = TxnId::new();
        raw.write_intent(
            txn,
            Bytes::from_static(b"unrelated"),
            Bytes::from_static(b"raw"),
        )
        .unwrap();
        inner
            .write_intent(
                txn,
                Bytes::from_static(b"key"),
                Bytes::from_static(b"nested"),
            )
            .unwrap();
        assert_eq!(
            inner.pending_intent_keys(txn),
            vec![Bytes::from_static(b"key")]
        );
        inner.commit(txn, 10).unwrap();
        assert!(inner.pending_intent_keys(txn).is_empty());
        assert_eq!(
            raw.pending_intent_keys(txn),
            vec![Bytes::from_static(b"unrelated")]
        );
    }
}
