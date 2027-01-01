//! Legacy and gated MVCC snapshots with strict validation and atomic install.
#[cfg(test)]
mod tests;
pub(crate) mod v2;

use super::*;
use nodus_storage_api::{SnapshotRow, SnapshotScope, snapshot::SNAPSHOT_MEMORY_LIMIT};

use nodus_storage_api::catalog::SQL_STATE_KEY;
pub(super) use nodus_storage_api::catalog::STATE_KEY as CATALOG_KEY;

// Remove abandoned private files on every return path. Durable publication
// renames the file, so cleanup after success is a harmless missing-file removal.
struct StagedSnapshot(PathBuf);
impl Drop for StagedSnapshot {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// A snapshot that cannot be taken yet: the legacy format cannot hold the
/// state machine's in-flight transactions (pending intents) or retained MVCC
/// history. The builder reports no progress instead of failing, since a build
/// error stops the Raft group; the log is compacted by a later build.
#[derive(Debug)]
pub(crate) struct SnapshotDeferred(pub(crate) &'static str);

impl std::fmt::Display for SnapshotDeferred {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for SnapshotDeferred {}

/// The new snapshot's file or its durable descriptor could not be written
/// (create/write/sync/rename/publication). Environmental and possibly
/// transient — a full disk the operator then frees — so `build_snapshot`
/// defers and retries these instead of failing the group. Failures to read or
/// validate the durable source state are never marked: they fail closed.
#[derive(Debug)]
pub(crate) struct SnapshotArtifactError;

impl std::fmt::Display for SnapshotArtifactError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("snapshot artifact write failed")
    }
}

impl std::error::Error for SnapshotArtifactError {}

/// Marks a snapshot-artifact operation's error with [`SnapshotArtifactError`]
/// so `build_snapshot` classifies it as deferrable; `op` labels the failing
/// operation in the error chain.
fn artifact<T, E: Into<anyhow::Error>>(
    result: Result<T, E>,
    op: &'static str,
) -> anyhow::Result<T> {
    result.map_err(|e| {
        Into::<anyhow::Error>::into(e)
            .context(SnapshotArtifactError)
            .context(op)
    })
}

fn scope(sm: &StateMachine) -> SnapshotScope {
    SnapshotScope {
        exclude_raft: true,
        exclude_data_groups: sm.meta_store.is_some() || sm.catalog_reader.is_some(),
        ..Default::default()
    }
}

fn internal(key: &[u8]) -> bool {
    key.starts_with(b"\0")
        || key.starts_with(b"meta:")
        || migration::is_control_key(key)
        || key.starts_with(b"\x01upgrade/")
}

fn sync_dir(path: &std::path::Path) -> anyhow::Result<()> {
    std::fs::File::open(path)?.sync_all()?;
    Ok(())
}

fn validate_control(kv: &dyn KvEngine, row: &SnapshotRow) -> anyhow::Result<()> {
    if row.key.as_ref() == catalog_apply::LAST_WRITE_KEY
        || row.key.as_ref() == catalog_apply::READ_FENCE_KEY
    {
        for version in &row.versions {
            anyhow::ensure!(
                !version.is_intent
                    && version.value.as_deref() == Some(version.version.to_be_bytes().as_slice()),
                "invalid catalog writer watermark"
            );
        }
        let latest = row
            .versions
            .iter()
            .map(|v| v.version)
            .max()
            .ok_or_else(|| anyhow::anyhow!("empty catalog writer watermark"))?;
        if let Some(current) = kv.get(&row.key, u64::MAX)? {
            anyhow::ensure!(
                current.len() == 8 && current.as_ref() <= latest.to_be_bytes().as_slice(),
                "snapshot would roll back catalog writer watermark"
            );
        }
        return Ok(());
    }
    let guard_owner = if let Some(suffix) = row.key.strip_prefix(catalog_apply::WRITER_PREFIX) {
        Some(uuid::Uuid::from_slice(suffix)?)
    } else if row.key.starts_with(catalog_apply::READ_AT_PREFIX) {
        Some(
            nodus_storage_api::catalog::read_at_owner(&row.key)
                .ok_or_else(|| anyhow::anyhow!("invalid catalog read marker"))?
                .1,
        )
    } else {
        None
    };
    if let Some(owner) = guard_owner {
        anyhow::ensure!(
            row.versions
                .iter()
                .all(|v| v.value.is_none() && (!v.is_intent || v.txn_id == Some(TxnId(owner)))),
            "invalid catalog transaction guard"
        );
        return Ok(());
    }
    if row.key.starts_with(txn_resolution::PREFIX) {
        anyhow::ensure!(
            !row.versions.iter().any(|v| v.is_intent),
            "snapshot contains unfinished resolution state"
        );
        return Ok(());
    }
    if migration::is_control_key(&row.key)
        || row.key.as_ref() == SQL_STATE_KEY
        || row.key.as_ref() == CATALOG_KEY
        || row.key.starts_with(b"\x01upgrade/")
    {
        anyhow::ensure!(
            !row.versions.iter().any(|v| v.is_intent),
            "snapshot contains unfinished control/catalog state"
        );
        let latest = row
            .versions
            .iter()
            .max_by_key(|v| v.version)
            .ok_or_else(|| anyhow::anyhow!("empty control snapshot row"))?;
        let bytes = latest
            .value
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("deleted control/catalog snapshot state"))?;
        if row.key.as_ref() == CATALOG_KEY || row.key.as_ref() == SQL_STATE_KEY {
            if row.key.as_ref() == SQL_STATE_KEY {
                anyhow::ensure!(
                    nodus_storage_api::catalog::latest_version(kv)? <= latest.version,
                    "snapshot would regress SQL catalog state"
                );
            }
            for version in &row.versions {
                let bytes = version
                    .value
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("deleted catalog snapshot version"))?;
                nodus_catalog::MemoryCatalog::from_raft_catalog(bytes)?;
            }
            return Ok(());
        }
        if row.key.as_ref() == upgrade::KEY {
            upgrade::validate_snapshot(kv, bytes, None)?;
        } else if row.key.as_ref() == upgrade::admission::KEY {
            upgrade::admission::validate_snapshot(kv, bytes)?;
        } else {
            anyhow::ensure!(
                !row.key.starts_with(b"\x01upgrade/"),
                "unknown upgrade snapshot record"
            );
            migration::validate_snapshot_record(kv, &row.key, bytes, latest.version)?;
        }
    }
    Ok(())
}

/// Invalidate the descriptor before touching `current.snap`. A crash in the
/// publication gap leaves no servable snapshot, never a mismatched file and
/// descriptor. The complete KV state can rebuild it, including old binaries.
pub(crate) fn remove_snapshot_publication(
    meta: Option<&RaftMetaStore>,
    snapshot_dir: &std::path::Path,
) -> anyhow::Result<()> {
    if let Some(meta) = meta {
        meta.delete_checked(RAFT_SNAPSHOT_META_KEY)?;
    }
    match std::fs::remove_file(snapshot_dir.join(CURRENT_SNAPSHOT_FILE)) {
        Ok(()) => sync_dir(snapshot_dir)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

impl NodusRaftStore {
    fn invalidate_snapshot_file(&self) -> anyhow::Result<()> {
        remove_snapshot_publication(self.meta.as_deref(), &self.snapshot_dir)
    }

    pub(super) async fn build_atomic_snapshot(&self) -> anyhow::Result<Snapshot<NodusTypeConfig>> {
        // Fault injection for the build-error path (must defer, never fail
        // the group — see `build_snapshot`).
        #[cfg(test)]
        if self
            .fail_builds_for_test
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(
                anyhow::anyhow!("snapshot artifact write failed by test hook")
                    .context(SnapshotArtifactError),
            );
        }
        let _publication = self.snapshot_publication.lock().await;
        let sm = self.state_machine.read().await;
        let scope = scope(&sm);
        let mut rows = if let Some(kv) = &sm.kv {
            let kv = kv.clone();
            tokio::task::spawn_blocking(move || kv.snapshot_rows(&scope)).await??
        } else {
            Vec::new()
        };
        // An aborted intent can leave an empty in-memory chain. It carries no
        // state and is omitted, while wire readers still reject empty chains.
        rows.retain(|row| !row.versions.is_empty());
        let use_v2 = v2::permitted(self, &sm)?;
        if !use_v2 && rows.iter().flat_map(|r| &r.versions).any(|v| v.is_intent) {
            return Err(SnapshotDeferred(
                "legacy snapshot cannot represent pending intents; finalized MVCC snapshot support is required",
            )
            .into());
        }
        if rows
            .iter()
            .filter(|r| {
                r.key.as_ref() == CATALOG_KEY
                    || r.key.as_ref() == SQL_STATE_KEY
                    || r.key.as_ref() == catalog_apply::READ_FENCE_KEY
                    || r.key.as_ref() == catalog_apply::LAST_WRITE_KEY
                    || migration::is_control_key(&r.key)
                    || r.key.starts_with(b"\x01upgrade/")
            })
            .flat_map(|r| &r.versions)
            .any(|v| v.is_intent)
        {
            return Err(SnapshotDeferred(
                "snapshot contains an unfinished catalog/control mutation",
            )
            .into());
        }
        let catalog = sm.catalog_reader.as_ref().map(|c| c.export_snapshot());
        if let Some(catalog) = &sm.catalog_reader {
            let has_sql_catalog = rows.iter().any(|r| r.key.as_ref() == SQL_STATE_KEY);
            if has_sql_catalog && !use_v2 {
                return Err(
                    SnapshotDeferred("SQL catalog history requires an MVCC snapshot").into(),
                );
            }
            let current_key = if has_sql_catalog {
                SQL_STATE_KEY
            } else {
                CATALOG_KEY
            };
            let durable = catalog.export_raft_catalog()?;
            if let Some(row) = rows.iter_mut().find(|r| r.key.as_ref() == current_key) {
                // Level-six SQL snapshots read older catalog descriptors by
                // MVCC timestamp. A v2 transfer must preserve those versions.
                let latest = row
                    .versions
                    .iter_mut()
                    .max_by_key(|v| v.version)
                    .ok_or_else(|| anyhow::anyhow!("missing committed catalog version"))?;
                anyhow::ensure!(
                    !latest.is_intent && latest.value.is_some(),
                    "invalid catalog projection"
                );
                latest.value = Some(durable);
                if !use_v2 {
                    row.versions = vec![latest.clone()];
                }
            } else {
                rows.push(SnapshotRow::committed(
                    Bytes::from_static(CATALOG_KEY),
                    Bytes::from(durable),
                    sm.last_applied_log.map_or(0, |l| l.index),
                ));
            }
        }
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        nodus_storage_api::snapshot::check_snapshot_size(&rows)?;
        // V1 cannot encode intents, tombstones, or retained user history. Refuse
        // before publishing/purging a log whose effects it cannot represent.
        for row in &rows {
            if use_v2 {
                continue;
            }
            if row.versions.iter().any(|v| v.is_intent) {
                return Err(SnapshotDeferred(
                    "legacy snapshot cannot represent pending intents; drain transactions first",
                )
                .into());
            }
            if !internal(&row.key)
                && !(row.versions.len() <= 1 && row.versions.iter().all(|v| v.value.is_some()))
            {
                return Err(SnapshotDeferred(
                    "legacy snapshot cannot represent retained MVCC history; a negotiated snapshot format is required",
                )
                .into());
            }
        }
        let meta = SnapshotMeta {
            last_log_id: sm.last_applied_log,
            last_membership: sm.last_membership.clone(),
            snapshot_id: format!("snapshot-{}", uuid::Uuid::new_v4()),
        };
        if rows
            .iter()
            .any(|r| r.key.starts_with(txn_resolution::PREFIX))
        {
            let indexed: BTreeMap<Bytes, SnapshotRow> =
                rows.into_iter().map(|r| (r.key.clone(), r)).collect();
            if let Some(kv) = &sm.kv {
                txn_resolution::validate_snapshot(
                    kv.as_ref(),
                    &indexed,
                    meta.last_log_id.map_or(0, |l| l.index),
                )?;
            }
            rows = indexed.into_values().collect();
        }
        for row in &rows {
            if let Some(kv) = &sm.kv {
                validate_control(kv.as_ref(), row)?;
            }
        }
        // The metadata, catalog and all MVCC rows are now owned. A newer
        // apply may proceed, but an install or another build cannot overtake
        // publication and replace the current descriptor out of order.
        drop(sm);
        let tmp = self
            .snapshot_dir
            .join(format!("build-{}.tmp", uuid::Uuid::new_v4()));
        let _cleanup = StagedSnapshot(tmp.clone());
        let file = artifact(tokio::fs::File::create(&tmp).await, "create snapshot file")?;
        let mut writer = BufWriter::new(file);
        if use_v2 {
            v2::canonicalize(&mut rows)?;
            v2::encode(
                &mut writer,
                &self.snapshot_group,
                &meta,
                catalog.is_some(),
                &rows,
            )
            .await?;
        } else {
            let catalog_bytes = catalog.map(|c| serde_json::to_vec(&c)).transpose()?;
            artifact(
                write_snapshot_header(&mut writer, catalog_bytes.as_deref()).await,
                "write snapshot header",
            )?;
            for row in rows {
                if let Some(v) = row.versions.iter().max_by_key(|v| v.version)
                    && let Some(value) = &v.value
                {
                    artifact(
                        write_kv_record(&mut writer, &row.key, value, v.version).await,
                        "write snapshot record",
                    )?;
                }
            }
        }
        artifact(writer.flush().await, "flush snapshot")?;
        artifact(writer.into_inner().sync_all().await, "sync snapshot file")?;
        let mut current = self.current_snapshot_meta.write().await;
        *current = None;
        artifact(
            self.invalidate_snapshot_file(),
            "invalidate previous snapshot",
        )?;
        artifact(
            std::fs::rename(&tmp, self.snapshot_dir.join(CURRENT_SNAPSHOT_FILE)),
            "publish snapshot file",
        )?;
        artifact(sync_dir(&self.snapshot_dir), "sync snapshot dir")?;
        if let Some(store) = &self.meta {
            let descriptor = encode_raft(serde_json::to_vec(&meta)?);
            artifact(
                store.put_checked(RAFT_SNAPSHOT_META_KEY, descriptor),
                "persist snapshot descriptor",
            )?;
        }
        *current = Some(meta.clone());
        tracing::info!(snapshot = %meta.snapshot_id, format_version = if use_v2 { 2 } else { 1 }, "validated snapshot published");
        let file = artifact(
            self.open_current_snapshot().await,
            "open published snapshot",
        )?
        .ok_or_else(|| {
            anyhow::anyhow!("published snapshot disappeared").context(SnapshotArtifactError)
        })?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(file),
        })
    }

    pub(super) async fn install_atomic_snapshot(
        &self,
        meta: &NodusSnapshotMeta,
        mut file: tokio::fs::File,
    ) -> anyhow::Result<()> {
        // Copy to a private file first; the received stream may be reused by a
        // later transfer. No row/catalog mutation occurs during parsing.
        file.seek(SeekFrom::Start(0)).await?;
        let tmp = self
            .snapshot_dir
            .join(format!("install-{}.tmp", uuid::Uuid::new_v4()));
        let _cleanup = StagedSnapshot(tmp.clone());
        let mut staged = tokio::fs::File::create(&tmp).await?;
        let length = tokio::io::copy(
            &mut file.take(SNAPSHOT_MEMORY_LIMIT as u64 + 1),
            &mut staged,
        )
        .await?;
        anyhow::ensure!(
            length <= SNAPSHOT_MEMORY_LIMIT as u64,
            "snapshot exceeds 128 MiB input limit"
        );
        staged.sync_all().await?;
        let mut reader = BufReader::new(tokio::fs::File::open(&tmp).await?);
        let mut prefix = [0; 6];
        reader.read_exact(&mut prefix).await?;
        reader.seek(SeekFrom::Start(0)).await?;
        let use_v2 = &prefix == b"NSNP\0\x02";
        let (catalog_header, incoming) = if use_v2 {
            // Decode from the private file without retaining a second,
            // wire-sized buffer. Validate before taking the state machine
            // lock. The atomic checkpoint still owns the decoded rows.
            let group = self.snapshot_group.clone();
            let expected = meta.clone();
            let file = reader.into_inner().into_std().await;
            let (catalog, rows) = tokio::task::spawn_blocking(move || {
                v2::decode(std::io::BufReader::new(file), length, &group, &expected)
            })
            .await??;
            (catalog.then(nodus_catalog::CatalogSnapshot::default), rows)
        } else {
            let catalog_bytes = read_snapshot_catalog(&mut reader).await?;
            let catalog = catalog_bytes
                .as_deref()
                .map(serde_json::from_slice)
                .transpose()?;
            let mut rows = Vec::new();
            let mut size = 0usize;
            while let Some((key, value, version)) = read_kv_record(&mut reader).await? {
                let row = SnapshotRow::committed(Bytes::from(key), Bytes::from(value), version);
                size = size.saturating_add(row.memory_size());
                anyhow::ensure!(
                    size <= SNAPSHOT_MEMORY_LIMIT,
                    "snapshot exceeds checkpoint memory limit"
                );
                rows.push(row);
            }
            (catalog, rows)
        };
        let _publication = self.snapshot_publication.lock().await;
        let mut sm = self.state_machine.write().await;
        anyhow::ensure!(
            meta.last_log_id >= sm.last_applied_log
                && meta.last_log_id.map(|l| l.index) >= sm.last_applied_log.map(|l| l.index),
            "snapshot is older than applied state"
        );
        anyhow::ensure!(
            catalog_header.is_some() == sm.catalog_writer.is_some(),
            "snapshot catalog/group kind mismatch"
        );
        let scope = scope(&sm);
        let mut rows = BTreeMap::<Bytes, SnapshotRow>::new();
        let mut last: Option<Bytes> = None;
        for row in incoming {
            anyhow::ensure!(
                scope.owns(&row.key),
                "snapshot contains another group's or node-local state"
            );
            anyhow::ensure!(
                last.as_ref().is_none_or(|last| last < &row.key),
                "snapshot keys are duplicated or out of order"
            );
            last = Some(row.key.clone());
            if row.key.starts_with(txn_participant::PREFIX) {
                // Publish conservatively before replacing storage. Snapshots
                // cannot omit an existing fence, so this flag never clears.
                self.tracked_participants.store(true, Ordering::Release);
            }
            if let Some(kv) = &sm.kv {
                validate_control(kv.as_ref(), &row)?;
            }
            rows.insert(row.key.clone(), row);
        }
        if use_v2 && catalog_header.is_some() {
            anyhow::ensure!(
                rows.contains_key(CATALOG_KEY) || rows.contains_key(SQL_STATE_KEY),
                "MVCC snapshot is missing durable catalog"
            );
        }
        let kv = sm
            .kv
            .clone()
            .ok_or_else(|| anyhow::anyhow!("snapshot requires storage"))?;
        if rows.contains_key(SQL_STATE_KEY) && kv.get(CATALOG_KEY, u64::MAX)?.is_some() {
            anyhow::ensure!(
                rows.contains_key(CATALOG_KEY),
                "snapshot omits the frozen legacy catalog baseline"
            );
        }
        txn_resolution::validate_snapshot(
            kv.as_ref(),
            &rows,
            meta.last_log_id.map_or(0, |l| l.index),
        )?;
        for row in kv.snapshot_rows(&scope)? {
            anyhow::ensure!(
                !(migration::is_control_key(&row.key)
                    || row.key.as_ref() == catalog_apply::READ_FENCE_KEY
                    || row.key.as_ref() == catalog_apply::LAST_WRITE_KEY
                    || row.key.as_ref() == SQL_STATE_KEY
                    || row.key.starts_with(b"\x01upgrade/"))
                    || rows.contains_key(&row.key)
                    || txn_resolution::can_omit(&row.key, &rows)?,
                "snapshot missing migration or upgrade state"
            );
        }
        if let Some(row) = rows.get(upgrade::KEY)
            && let Some(bytes) = row
                .versions
                .iter()
                .max_by_key(|v| v.version)
                .and_then(|v| v.value.as_ref())
        {
            upgrade::validate_snapshot(kv.as_ref(), bytes, Some(meta))?;
        }
        if let Some(row) = rows.get(upgrade::admission::KEY) {
            let latest = row
                .versions
                .iter()
                .max_by_key(|v| v.version)
                .and_then(|v| v.value.as_ref())
                .ok_or_else(|| anyhow::anyhow!("missing admission state"))?;
            let ledger = upgrade::admission::decode(latest)?;
            let base = rows
                .get(upgrade::KEY)
                .and_then(|r| r.versions.iter().max_by_key(|v| v.version))
                .and_then(|v| v.value.as_ref())
                .ok_or_else(|| anyhow::anyhow!("admission snapshot lacks upgrade authority"))?;
            let authority = upgrade::decode(base)?;
            upgrade::admission::approved(&authority, Some(&ledger))?;
            anyhow::ensure!(
                meta.last_log_id.is_some_and(|l| l.index >= ledger.revision),
                "admission revision exceeds snapshot applied pointer"
            );
            if ledger.pending.is_some() {
                upgrade::admission::validate_progress(&ledger, &meta.last_membership)?;
            } else {
                upgrade::admission::validate_stable(
                    &authority,
                    Some(&ledger),
                    &meta.last_membership,
                )?;
            }
        }
        let durable_catalog =
            if let (Some(cat), Some(header)) = (&sm.catalog_writer, catalog_header) {
                match rows
                    .get(SQL_STATE_KEY)
                    .or_else(|| rows.get(CATALOG_KEY))
                    .and_then(|r| {
                        r.versions
                            .iter()
                            .filter(|v| !v.is_intent)
                            .max_by_key(|v| v.version)
                    })
                    .and_then(|v| v.value.clone())
                {
                    Some(bytes) => Some(bytes),
                    None => {
                        let bytes = cat.prepare_legacy_raft_catalog(header)?;
                        rows.insert(
                            Bytes::from_static(CATALOG_KEY),
                            SnapshotRow::committed(
                                Bytes::from_static(CATALOG_KEY),
                                Bytes::from(bytes.clone()),
                                meta.last_log_id.map_or(0, |l| l.index),
                            ),
                        );
                        Some(bytes)
                    }
                }
            } else {
                None
            };
        let applied = AppliedState {
            last_applied: meta.last_log_id,
            last_membership: meta.last_membership.clone(),
            last_purged: sm.last_purged,
        };
        let ts = self.meta.as_ref().map_or(Ok(0), |store| store.next_ts())?;
        let pointers = vec![
            SnapshotRow::committed(
                Bytes::from_static(RAFT_APPLIED_KEY),
                Bytes::from(encode_raft(serde_json::to_vec(&applied)?)),
                ts,
            ),
            SnapshotRow::committed(
                Bytes::from_static(RAFT_SNAPSHOT_META_KEY),
                Bytes::from(encode_raft(serde_json::to_vec(meta)?)),
                ts,
            ),
        ];
        let mut batch = Some((rows.into_values().collect(), pointers));
        let mut current = self.current_snapshot_meta.write().await;
        let mut publish = || -> anyhow::Result<()> {
            *current = None;
            self.invalidate_snapshot_file()?;
            let (rows, pointers) = batch
                .take()
                .ok_or_else(|| anyhow::anyhow!("snapshot callback invoked twice"))?;
            kv.replace_snapshot(&scope, rows, pointers)
        };
        if let (Some(cat), Some(bytes)) = (&sm.catalog_writer, durable_catalog) {
            cat.install_raft_catalog(&bytes, &mut publish)?;
        } else {
            publish()?;
        }
        sm.last_applied_log = meta.last_log_id;
        sm.last_membership = meta.last_membership.clone();
        std::fs::rename(&tmp, self.snapshot_dir.join(CURRENT_SNAPSHOT_FILE))?;
        sync_dir(&self.snapshot_dir)?;
        *current = Some(meta.clone());
        tracing::info!(snapshot = %meta.snapshot_id, format_version = if use_v2 { 2 } else { 1 }, "atomic snapshot installed");
        Ok(())
    }
}
