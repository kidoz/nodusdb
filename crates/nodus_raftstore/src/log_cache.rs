//! Keep log ids and accounting for the retained range, but only a bounded
//! tail of decoded entries. An ephemeral store has no backing copy to evict to.
use super::*;

const HOT_ENTRIES: usize = 256;
const HOT_BYTES: u64 = 4 * 1024 * 1024;

pub(super) struct Slot {
    pub log_id: LogId<u64>,
    pub bytes: u64,
}

#[derive(Default)]
pub(super) struct LogCache {
    pub slots: BTreeMap<u64, Slot>,
    hot: BTreeMap<u64, Entry<NodusTypeConfig>>,
    hot_bytes: u64,
}

impl LogCache {
    pub fn insert(&mut self, entry: Entry<NodusTypeConfig>, bytes: u64, durable: bool) -> u64 {
        let log_id = entry.log_id;
        let old = self.remove(log_id.index);
        self.slots.insert(log_id.index, Slot { log_id, bytes });
        if !durable || bytes <= HOT_BYTES {
            self.hot.insert(log_id.index, entry);
            self.hot_bytes += bytes;
        }
        if durable {
            while self.hot.len() > HOT_ENTRIES || self.hot_bytes > HOT_BYTES {
                let (index, _) = self.hot.pop_first().expect("nonempty Raft cache");
                self.hot_bytes -= self.slots[&index].bytes;
            }
        }
        old
    }

    /// After an uncertain disk write the old payloads may no longer exist.
    /// Keep the last acknowledged ids and require disk validation on reads.
    pub fn invalidate(&mut self) {
        self.hot.clear();
        self.hot_bytes = 0;
    }

    pub fn remove(&mut self, index: u64) -> u64 {
        let Some(slot) = self.slots.remove(&index) else {
            return 0;
        };
        if self.hot.remove(&index).is_some() {
            self.hot_bytes -= slot.bytes;
        }
        slot.bytes
    }

    pub fn discard_through(&mut self, index: u64) {
        while let Some((&first, _)) = self.slots.first_key_value() {
            if first > index {
                break;
            }
            self.remove(first);
        }
    }

    fn load(&self, meta: &RaftMetaStore, slot: &Slot) -> anyhow::Result<Entry<NodusTypeConfig>> {
        let index = slot.log_id.index;
        if let Some(entry) = self.hot.get(&index) {
            return Ok(entry.clone());
        }
        let bytes = meta
            .kv
            .get(&log_key(index), u64::MAX)?
            .ok_or_else(|| anyhow::anyhow!("missing durable Raft entry at index {index}"))?;
        let entry: Entry<NodusTypeConfig> = decode_raft_json(&bytes, "log entry")?;
        anyhow::ensure!(
            entry.log_id == slot.log_id,
            "durable Raft log id mismatch at index {index}"
        );
        Ok(entry)
    }
}

impl RaftLogReader<NodusTypeConfig> for NodusRaftStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<NodusTypeConfig>>, StorageError<u64>> {
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        let log = self.log.clone().read_owned().await;
        if let Some(entries) = log
            .slots
            .range(bounds)
            .map(|(index, _)| log.hot.get(index).cloned())
            .collect::<Option<Vec<_>>>()
        {
            return Ok(entries);
        }

        // Retain the read lock across storage I/O so an overwrite, purge or
        // truncation cannot splice entries from two generations into one read.
        let meta = self.meta.clone().expect("ephemeral logs never evict");
        tokio::task::spawn_blocking(move || {
            log.slots
                .range(bounds)
                .map(|(_, slot)| log.load(&meta, slot))
                .collect::<anyhow::Result<Vec<_>>>()
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|r| r)
        .map_err(|e| StorageIOError::read_logs(AnyError::error(format!("{e:#}"))).into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(term: u64, index: u64) -> Entry<NodusTypeConfig> {
        Entry {
            log_id: LogId::new(openraft::CommittedLeaderId::new(term, 1), index),
            payload: EntryPayload::Normal(ShardCommand::InstallSnapshot {
                snapshot_id: format!("snapshot-{index}"),
            }),
        }
    }

    #[tokio::test]
    async fn evicted_entries_survive_reopen_and_conflict_replacement() {
        let kv = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let mut store = NodusRaftStore::with_kv(kv.clone()).unwrap();
        let count = HOT_ENTRIES as u64 + 4;
        store
            .append_to_log((1..=count).map(|i| entry(1, i)))
            .await
            .unwrap();
        assert_eq!(store.log.read().await.hot.len(), HOT_ENTRIES);
        drop(store);
        let mut store = NodusRaftStore::with_kv(kv).unwrap();
        assert_eq!(store.log.read().await.hot.len(), HOT_ENTRIES);
        let entries = store.try_get_log_entries(2..=6).await.unwrap();
        assert_eq!(entries.len(), 5);
        for (i, actual) in entries.iter().enumerate() {
            assert_eq!(
                serde_json::to_value(actual).unwrap(),
                serde_json::to_value(entry(1, i as u64 + 2)).unwrap()
            );
        }
        store
            .delete_conflict_logs_since(entry(1, 3).log_id)
            .await
            .unwrap();
        store.append_to_log([entry(2, 3)]).await.unwrap();
        let entries = store.try_get_log_entries(..).await.unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[2].log_id, entry(2, 3).log_id);
        assert_eq!(
            store.log_byte_retention().get(),
            entries
                .iter()
                .map(|e| serialized_entry_bytes(e).unwrap())
                .sum::<u64>()
        );
    }

    #[tokio::test]
    async fn missing_or_replaced_cold_entries_fail_closed() {
        let kv = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let mut store = NodusRaftStore::with_kv(kv.clone()).unwrap();
        store
            .append_to_log((1..=HOT_ENTRIES as u64 + 2).map(|i| entry(1, i)))
            .await
            .unwrap();
        let meta = store.meta.as_ref().unwrap();
        meta.delete_entry(1).unwrap();
        meta.append_entries(&[entry(2, 2)]).unwrap();
        assert!(store.try_get_log_entries(1..=3).await.is_err());
        assert!(store.try_get_log_entries(2..=3).await.is_err());
        let metadata = store.meta.as_ref().unwrap();
        metadata
            .put_checked(
                &log_key(1),
                encode_raft(serde_json::to_vec(&entry(1, 2)).unwrap()),
            )
            .unwrap();
        assert!(NodusRaftStore::with_kv(kv).is_err());
    }

    #[test]
    fn byte_limit_is_independent_of_entry_count_and_ephemeral_logs_never_evict() {
        let mut log = LogCache::default();
        for index in 1..=3 {
            log.insert(entry(1, index), HOT_BYTES / 2, true);
        }
        assert_eq!(log.hot.len(), 2);
        log.insert(entry(2, 2), HOT_BYTES + 1, true);
        assert_eq!(log.hot_bytes, HOT_BYTES / 2);
        assert_eq!(log.hot.keys().copied().collect::<Vec<_>>(), vec![3]);
        let mut ephemeral = LogCache::default();
        ephemeral.insert(entry(1, 1), HOT_BYTES + 1, false);
        assert!(ephemeral.hot.contains_key(&1));
    }
}
