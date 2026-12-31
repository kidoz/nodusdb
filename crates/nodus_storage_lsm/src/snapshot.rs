#[cfg(test)]
mod tests;

#[cfg(test)]
pub(super) fn crash_checkpoint(dir: &std::path::Path, boundary: &str) {
    if std::env::var_os("NODUS_TEST_CHECKPOINT_DIR").as_deref() == Some(dir.as_os_str())
        && std::env::var("NODUS_TEST_CHECKPOINT_BOUNDARY").as_deref() == Ok(boundary)
    {
        std::process::exit(86);
    }
}

use super::*;
use nodus_storage_api::{SnapshotRow, SnapshotScope, snapshot::SNAPSHOT_MEMORY_LIMIT};

impl LsmKvEngine {
    pub(super) fn snapshot_available(&self) -> Result<()> {
        anyhow::ensure!(
            !self.publication_failed.load(Ordering::Acquire),
            "storage publication outcome uncertain; reopen storage before serving reads or writes"
        );
        Ok(())
    }

    fn collect_snapshot(&self, scope: &SnapshotScope) -> Result<BTreeMap<Bytes, VersionChain>> {
        let mut merged: BTreeMap<Bytes, VersionChain> = BTreeMap::new();
        let mut size = 0usize;
        let mut add = |key: Bytes, chain: VersionChain| -> Result<()> {
            if scope.owns(&key) {
                size = size
                    .checked_add(chain_bytes(&key, &chain) + 64 * chain.versions.len())
                    .ok_or_else(|| anyhow::anyhow!("snapshot size overflow"))?;
                anyhow::ensure!(
                    size <= SNAPSHOT_MEMORY_LIMIT,
                    nodus_storage_api::snapshot::SnapshotTooLarge
                );
                merged
                    .entry(key)
                    .or_default()
                    .versions
                    .extend(chain.versions);
            }
            Ok(())
        };
        for sst in self.sstables.read().unwrap().iter() {
            for pair in sst.iter()? {
                let (key, chain) = pair?;
                add(key, chain)?;
            }
        }
        for (key, chain) in self.memtable.read().unwrap().iter() {
            add(key.clone(), chain.clone())?;
        }
        for chain in merged.values_mut() {
            chain.versions.sort_by_key(|v| (v.version, v.is_intent));
            chain.versions.dedup();
        }
        Ok(merged)
    }

    // Called under the snapshot gate. Pin immutable file descriptors and
    // copy only this scope's mutable rows before letting writers resume.
    fn snapshot_sources(&self, scope: &SnapshotScope) -> Result<ChainMerge> {
        let mut sources = Vec::new();
        for table in self.sstables.read().unwrap().iter() {
            sources.push(ScanSource::new(Box::new(table.iter()?)));
        }
        let mut memory = Vec::new();
        let mut size = 0usize;
        for (key, chain) in self
            .memtable
            .read()
            .unwrap()
            .iter()
            .filter(|(k, _)| scope.owns(k))
        {
            size = size
                .saturating_add(chain_bytes(key, chain))
                .saturating_add(64usize.saturating_mul(chain.versions.len()));
            anyhow::ensure!(
                size <= SNAPSHOT_MEMORY_LIMIT,
                nodus_storage_api::snapshot::SnapshotTooLarge
            );
            memory.push((key.clone(), chain.clone()));
        }
        sources.push(ScanSource::new(Box::new(memory.into_iter().map(Ok))));
        Ok(ChainMerge { sources })
    }

    pub(super) fn export_snapshot_rows(&self, scope: &SnapshotScope) -> Result<Vec<SnapshotRow>> {
        let sources = {
            let _gate = self.snapshot_gate.write().unwrap();
            self.snapshot_available()?;
            self.snapshot_sources(scope)?
        };
        let mut rows = Vec::new();
        let mut size = 0usize;
        for item in sources {
            let (key, mut chain) = item?;
            if !scope.owns(&key) {
                continue;
            }
            size = size
                .saturating_add(chain_bytes(&key, &chain))
                .saturating_add(64usize.saturating_mul(chain.versions.len()));
            anyhow::ensure!(
                size <= SNAPSHOT_MEMORY_LIMIT,
                nodus_storage_api::snapshot::SnapshotTooLarge
            );
            chain.versions.sort_by_key(|v| (v.version, v.is_intent));
            chain.versions.dedup();
            rows.push(SnapshotRow {
                key,
                versions: chain.versions.into_iter().map(Into::into).collect(),
            });
        }
        Ok(rows)
    }

    fn delete_non_live_sstables(&self, dir: &Path) -> Result<()> {
        let live: HashSet<std::ffi::OsString> = self
            .sstables
            .read()
            .unwrap()
            .iter()
            .filter_map(|sst| sst.path.file_name().map(std::ffi::OsString::from))
            .collect();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_file()
                || entry.path().extension().and_then(|value| value.to_str()) != Some("sst")
                || live.contains(&entry.file_name())
            {
                continue;
            }
            match std::fs::remove_file(entry.path()) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        std::fs::File::open(dir)?.sync_all()?;
        Ok(())
    }

    pub(super) fn replace_snapshot_rows(
        &self,
        scope: &SnapshotScope,
        rows: Vec<SnapshotRow>,
        pointers: Vec<SnapshotRow>,
    ) -> Result<()> {
        self.replace_rows(scope, rows, pointers, false)
    }

    pub(super) fn reclaim_namespace_rows(&self, prefix: &[u8]) -> Result<()> {
        anyhow::ensure!(!prefix.is_empty(), "namespace prefix must not be empty");
        self.replace_rows(
            &SnapshotScope {
                prefix: prefix.to_vec(),
                ..Default::default()
            },
            Vec::new(),
            Vec::new(),
            true,
        )
    }

    fn replace_rows(
        &self,
        scope: &SnapshotScope,
        rows: Vec<SnapshotRow>,
        pointers: Vec<SnapshotRow>,
        reclaim_files: bool,
    ) -> Result<()> {
        nodus_storage_api::snapshot::check_snapshot_size(&rows)?;
        nodus_storage_api::snapshot::check_snapshot_size(&pointers)?;
        anyhow::ensure!(
            rows.iter().all(|r| scope.owns(&r.key)),
            "snapshot escaped scope"
        );
        let _gate = self.snapshot_gate.write().unwrap();
        self.snapshot_available()?;
        let _maintenance = self.flush_compact_lock.lock().unwrap();
        let mut merged = self.collect_snapshot(&SnapshotScope::default())?;
        let has_namespace_rows = merged.keys().any(|key| scope.owns(key));
        merged.retain(|key, _| !scope.owns(key));
        if reclaim_files && !has_namespace_rows {
            if let Some(dir) = &self.data_dir {
                self.delete_non_live_sstables(dir)?;
            }
            return Ok(());
        }
        for row in rows.into_iter().chain(pointers) {
            merged.insert(
                row.key,
                VersionChain {
                    versions: row.versions.into_iter().map(Into::into).collect(),
                },
            );
        }
        let generation = nodus_storage_api::recovery::RecoveryGeneration::checkpoint_row(0);
        merged.insert(
            generation.key,
            VersionChain {
                versions: generation.versions.into_iter().map(Into::into).collect(),
            },
        );
        let size: usize = merged
            .iter()
            .map(|(key, chain)| chain_bytes(key, chain) + 64 * chain.versions.len())
            .sum();
        anyhow::ensure!(
            size <= SNAPSHOT_MEMORY_LIMIT,
            "replacement exceeds 128 MiB checkpoint memory limit"
        );
        // Snapshot rows carry no intent timestamps, so restored intents are
        // stamped at install time: they read as young to the janitor (the safe
        // direction) until they genuinely age out on this node.
        let installed_at = wallclock_micros();
        let mut live = HashMap::<TxnId, Vec<(Bytes, Timestamp)>>::new();
        let mut pending = BTreeMap::new();
        for (key, chain) in &merged {
            if chain.versions.iter().any(|v| v.is_intent) {
                pending.insert(key.clone(), chain.clone());
                for v in chain.versions.iter().filter(|v| v.is_intent) {
                    let txn = v
                        .txn_id
                        .ok_or_else(|| anyhow::anyhow!("snapshot intent has no transaction"))?;
                    live.entry(txn)
                        .or_default()
                        .push((key.clone(), installed_at));
                }
            }
        }
        let Some(dir) = &self.data_dir else {
            *self.memtable.write().unwrap() = merged;
            *self.intents.write().unwrap() = live;
            self.memtable_bytes.store(size, Ordering::Relaxed);
            return Ok(());
        };
        let allocate = || -> Result<u64> {
            loop {
                let id = self.allocate_file_id()?;
                if !dir.join(format!("{id}.sst")).exists()
                    && !dir.join(format!("{id}.log")).exists()
                {
                    break Ok(id);
                }
            }
        };
        let sst_id = allocate()?;
        let wal_id = allocate()?;
        // Keep the active reader requirement across replacement.
        // Intents are checkpointed into a fresh WAL, never
        // stranded in immutable SSTables.
        let generation = nodus_storage_api::recovery::RecoveryGeneration::checkpoint_row(wal_id);
        merged.insert(
            generation.key,
            VersionChain {
                versions: generation.versions.into_iter().map(Into::into).collect(),
            },
        );
        let mut committed = merged;
        committed.retain(|_, chain| {
            chain.versions.retain(|v| !v.is_intent);
            !chain.versions.is_empty()
        });
        let sst = Sstable::build(dir.join(format!("{sst_id}.sst")), &committed)?;
        let integrity = Integrity::new(wal_id);
        let wal = Arc::new(
            FileWalEngine::create_new(dir.join(format!("{wal_id}.log")), self._wal_key)?
                .track_generation(wal_id, integrity.generation())?,
        );
        // A replacement starts a new lineage: old WAL must not resurrect
        // replaced keys. PITR cannot silently bridge this checkpoint boundary.
        wal.append(WalRecord::V1(WalRecordV1::SegmentHeader {
            predecessor: None,
        }))?;
        for (key, chain) in &pending {
            for v in chain.versions.iter().filter(|v| v.is_intent) {
                let txn_id = v
                    .txn_id
                    .ok_or_else(|| anyhow::anyhow!("intent without transaction"))?;
                let record = match &v.value {
                    Some(value) => WalRecordV1::WriteIntent {
                        txn_id,
                        key: key.to_vec(),
                        value: value.clone(),
                        started_at: Some(installed_at),
                    },
                    None => WalRecordV1::DeleteIntent {
                        txn_id,
                        key: key.to_vec(),
                        started_at: Some(installed_at),
                    },
                };
                wal.append(WalRecord::V1(record))?;
            }
        }
        wal.sync()?;
        std::fs::File::open(dir)?.sync_all()?;
        let manifest = Manifest {
            authority_digest: None,
            integrity: Some(integrity.clone()),
            sync_marker: true,
            active_wal: super::ActiveWal::V2 { wal_v2: wal_id },
            sstables: vec![sst_id],
            min_replay_wal: wal_id,
        };
        let tmp = dir.join("SNAPSHOT_MANIFEST.tmp");
        std::fs::write(&tmp, manifest.encode()?)?;
        std::fs::File::open(&tmp)?.sync_all()?;
        // If rename/fsync has an uncertain result, no old in-memory view may be
        // served. Reopening consults the authoritative manifest.
        #[cfg(test)]
        crash_checkpoint(dir, "before-manifest");
        self.publication_failed.store(true, Ordering::Release);
        std::fs::rename(tmp, dir.join(MANIFEST_FILE))?;
        std::fs::File::open(dir)?.sync_all()?;
        #[cfg(test)]
        crash_checkpoint(dir, "after-manifest");
        *self.sstables.write().unwrap() = vec![sst];
        *self.integrity.lock().unwrap() = integrity;
        *self.wal.write().unwrap() = Some(wal);
        *self.memtable.write().unwrap() = pending;
        *self.intents.write().unwrap() = live;
        self.active_wal_id.store(wal_id, Ordering::Relaxed);
        self.min_replay_wal.store(wal_id, Ordering::Relaxed);
        self.memtable_bytes.store(size, Ordering::Relaxed);
        self.publication_failed.store(false, Ordering::Release);
        if reclaim_files {
            self.delete_non_live_sstables(dir)?;
        }
        // Ordinary snapshot installation retains old files for existing scan
        // iterators and crash recovery. Namespace reclamation removes only
        // non-live SSTables; archived WAL remains subject to backup retention.
        Ok(())
    }
}
