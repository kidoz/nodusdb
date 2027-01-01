mod epochs;
mod janitor;
#[cfg(test)]
mod janitor_tests;
mod routing;
#[cfg(test)]
mod routing_tests;
mod tracked;

use anyhow::Result;
use bytes::Bytes;
use nodus_catalog::TableId;
use nodus_raftstore::ShardCommand;
use nodus_raftstore::server::NodusRaft;
use nodus_sharding::ShardRouter;
use nodus_storage_api::{
    IntentReplacement, KeyRange, KvEngine, KvPair, KvResult, NamespacedKvEngine, Timestamp, TxnId,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

use crate::multi_raft::{META_SHARD, MultiRaftManager};
use crate::raft_router::{RaftRouter, is_single_commit_fallback};

/// Reserved key prefix under which the meta group stores 2PC coordinator records.
/// The leading NUL keeps these out of any `{table_id}:{pk}` row key space.
const TXN2PC_PREFIX: &[u8] = b"\x00txn2pc\x00";

/// A durable coordinator record for an in-flight cross-shard commit. Its mere
/// existence means the transaction was *decided to commit*; recovery re-drives
/// the commit to every participant and then clears the record.
#[derive(Serialize, Deserialize)]
struct PendingTxn {
    participants: Vec<String>,
    commit_ts: Timestamp,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    epochs: BTreeMap<String, u64>,
}

fn record_key(txn_id: &str) -> Vec<u8> {
    let mut k = TXN2PC_PREFIX.to_vec();
    k.extend_from_slice(txn_id.as_bytes());
    k
}

/// Context marker on a `meta_put_committed` error proving the decision record's
/// `Commit` command was never submitted to meta Raft (epoch read or `Put` intent
/// submit failed on a fresh, never-reused synthetic txn). A failure of the
/// decision `Commit` submit itself carries no such marker: its outcome is
/// uncertain and a durable commit decision may still land.
#[derive(Debug)]
struct MetaDecisionUnpublishedError;

impl std::fmt::Display for MetaDecisionUnpublishedError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("2PC commit decision was not published")
    }
}

impl std::error::Error for MetaDecisionUnpublishedError {}

/// Test-only pause gate for 2PC recovery passes; mirrors the router's
/// `AuthorityHook` pattern.
#[cfg(test)]
pub(crate) type RecoveryGate = Arc<dyn Fn() -> Result<()> + Send + Sync>;

/// `KvEngine` that replicates mutations through Raft and routes each key to the
/// group that owns its shard. A key `"{table_id}:{pk}"` is mapped via the
/// [`ShardRouter`] to a `ShardId`; reads and writes use a namespaced view of the
/// local store for that group.
/// Missing assigned replicas and metadata errors fail explicitly. Only tables
/// with no shard map and non-row keys (e.g. `i:` index keys) use the meta group.
///
/// `commit`/`abort` carry only a `txn_id`, so the engine remembers which groups
/// each transaction wrote to and finalizes on exactly those groups.
///
/// Write methods route through the async [`RaftRouter`] (`blocking_recv`), so
/// they MUST be invoked from a blocking context, never a reactor worker thread.
pub struct RaftKvEngine {
    pub local: Arc<dyn KvEngine>,
    pub router: RaftRouter,
    pub shard_router: Arc<dyn ShardRouter>,
    pub manager: Arc<MultiRaftManager>,
    /// Groups each in-flight transaction has written to, so `commit`/`abort`
    /// target exactly those groups.
    pub txn_groups: Mutex<HashMap<TxnId, BTreeMap<String, TxnParticipant>>>,
    /// Observability for the cross-shard commit/recovery paths.
    pub metrics: nodus_monitoring::Metrics,
    /// Test-only pause gate consulted at the top of `recover_pending_txns`;
    /// an installed gate's error aborts the pass, and the recovery loop logs
    /// it and retries on its next tick (see `pending_txn_recovery_loop`).
    #[cfg(test)]
    pub recovery_gate: Arc<Mutex<Option<RecoveryGate>>>,
}

/// In-memory write set: only acknowledged mutations change `intents`. A
/// successfully replicated Clear can make a participant empty without losing
/// the epoch that the still-live transaction must present at prepare/commit.
#[derive(Clone, Default)]
pub struct TxnParticipant {
    epoch: u64,
    intents: HashSet<Vec<u8>>,
    /// Pin the protocol at this transaction's first write. A future activation
    /// must not silently convert an existing legacy transaction mid-session.
    tracked: bool,
}

/// Parses the leading `{table_id}` of a row key. Returns `None` for non-row keys
/// (index keys, scalars) or malformed input — those stay on the meta group.
pub(crate) fn parse_table_id(key: &[u8]) -> Option<TableId> {
    if key.get(36) != Some(&b':') {
        return None;
    }
    let prefix = std::str::from_utf8(key.get(..36)?).ok()?;
    Uuid::parse_str(prefix).ok().map(TableId)
}

impl RaftKvEngine {
    /// The local engine view for a group: the raw store for the meta group, a
    /// namespaced view for a data group (matching that group's own engine).
    fn engine_for(&self, group_id: &str) -> Arc<dyn KvEngine> {
        if group_id == META_SHARD {
            self.local.clone()
        } else {
            Arc::new(NamespacedKvEngine::new(self.local.clone(), group_id))
        }
    }

    /// The `shard_id` recorded on a replicated command (`None` for the meta group).
    fn shard_field(group_id: &str) -> Option<String> {
        (group_id != META_SHARD).then(|| group_id.to_string())
    }

    /// Capture once, even if a savepoint later clears every intent. A stale
    /// transaction must fail instead of adopting a newly opened epoch.
    fn record_txn_group(&self, txn_id: TxnId, group_id: &str) -> Result<u64> {
        self.router.attach_metrics(&self.metrics);
        let mut txns = self.txn_groups.lock().unwrap();
        let groups = txns.entry(txn_id).or_default();
        if let Some(participant) = groups.get(group_id) {
            return Ok(participant.epoch);
        }
        let epoch = self.current_epoch(group_id)?;
        let tracked = groups
            .values()
            .next()
            .map_or_else(|| self.router.txn_authority_enabled(), |p| p.tracked);
        groups.insert(
            group_id.to_string(),
            TxnParticipant {
                epoch,
                intents: HashSet::new(),
                tracked,
            },
        );
        Ok(epoch)
    }

    fn tracks_authority(&self, txn: TxnId) -> bool {
        self.txn_groups
            .lock()
            .unwrap()
            .get(&txn)
            .and_then(|g| g.values().next())
            .map_or_else(|| self.router.txn_authority_enabled(), |p| p.tracked)
    }

    pub(crate) fn pre_ddl_coordinators_drained(&self) -> bool {
        let coordinators = self.txn_groups.lock().unwrap();
        self.router.txn_authority_enabled()
            && coordinators.values().all(|groups| {
                !groups.is_empty() && groups.values().all(|participant| participant.tracked)
            })
    }

    fn record_intent(&self, txn: TxnId, group: &str, key: &[u8], live: bool) {
        if let Some(participant) = self
            .txn_groups
            .lock()
            .unwrap()
            .get_mut(&txn)
            .and_then(|groups| groups.get_mut(group))
        {
            if live {
                participant.intents.insert(key.to_vec());
            } else {
                participant.intents.remove(key);
            }
        }
    }

    /// The transaction's groups, without deregistering it: the entry must
    /// stay in `txn_groups` until the commit/abort has fully run, so the
    /// intent janitor still sees the transaction as live while its 2PC is in
    /// flight. Remote participants may not see this entry and must retain
    /// uncertain intents instead of inferring death from age. Callers remove
    /// the entry with [`Self::finalize_targets`] once finalization completes.
    fn finalize_targets_peek(&self, txn_id: TxnId) -> BTreeMap<String, TxnParticipant> {
        self.txn_groups
            .lock()
            .unwrap()
            .get(&txn_id)
            .cloned()
            .unwrap_or_default()
    }

    fn finalize_targets(&self, txn_id: TxnId) -> BTreeMap<String, TxnParticipant> {
        self.txn_groups
            .lock()
            .unwrap()
            .remove(&txn_id)
            .unwrap_or_default()
    }

    /// Prepare participants, persist the meta decision, then drive commits.
    /// Recovery retains the decision's recorded epochs. An uncertain window —
    /// prepares acknowledged but no decision record, coordinator dead — is
    /// retained until authoritative owner/decision resolution is available.
    /// Local absence and expiry do not prove that a coordinator cannot commit;
    /// migration quiescence keeps these participants' epochs from advancing.
    fn commit_cross_shard(
        &self,
        txn_id: TxnId,
        targets: &BTreeMap<String, TxnParticipant>,
        commit_ts: Timestamp,
    ) -> Result<()> {
        let epochs: BTreeMap<String, u64> = targets
            .iter()
            .map(|(group, target)| (group.clone(), target.epoch))
            .collect();
        let participants: Vec<String> = epochs.keys().cloned().collect();
        let txn = txn_id.0.to_string();
        let _span = tracing::info_span!("txn.cross_shard_commit", txn = %txn, participants = participants.len()).entered();

        // Phase 1 — prepare. Participants verify expected live intents or an
        // acknowledged savepoint clear. Any NO vote — or a participant we
        // can't reach to ask — aborts the whole transaction before any commit
        // decision is recorded, so a lost intent can never produce a torn commit.
        let mut prepared = true;
        for group_id in &participants {
            let target = &targets[group_id];
            let cmd = if self.router.migration_enabled() || target.epoch != 0 {
                ShardCommand::EpochPrepareV2 {
                    epoch: target.epoch,
                    txn_id: txn_id.0,
                    expect_intents: !target.intents.is_empty(),
                }
            } else {
                // Legacy Clear is local; its completed write set is known here.
                if target.intents.is_empty() {
                    continue;
                }
                self.epoch_command(
                    group_id,
                    target.epoch,
                    nodus_raftstore::migration::EpochMutationV1::Prepare { txn_id: txn_id.0 },
                )
            };
            match self.router.submit_voting(group_id, cmd) {
                Ok(resp) if resp.success => {}
                Ok(_) => {
                    tracing::warn!("cross-shard prepare: {group_id} voted NO for txn {txn}");
                    prepared = false;
                    break;
                }
                Err(e) => {
                    tracing::warn!(
                        "cross-shard prepare: {group_id} unreachable for txn {txn}: {e}"
                    );
                    prepared = false;
                    break;
                }
            }
        }
        if !prepared {
            // No decision was recorded, so the intents are simply discarded: the
            // transaction commits nowhere. Abort every participant to release them.
            self.abort_participants(&txn, &participants);
            self.metrics.cross_shard_aborts_total.inc();
            anyhow::bail!("cross-shard transaction aborted: a participant could not prepare");
        }

        // Decision point — durably record COMMIT before any participant commits.
        let record = PendingTxn {
            participants: participants.to_vec(),
            commit_ts,
            epochs: if self.router.migration_enabled() || epochs.values().any(|e| *e != 0) {
                epochs.clone()
            } else {
                BTreeMap::new()
            },
        }
        .encode();
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                self.abort_participants(&txn, &participants);
                self.metrics.cross_shard_aborts_total.inc();
                return Err(error);
            }
        };
        if let Err(error) = self.meta_put_committed(&record_key(&txn), &record, commit_ts) {
            if error
                .downcast_ref::<MetaDecisionUnpublishedError>()
                .is_some()
            {
                // The decision `Commit` command was never sent to meta Raft, so
                // no durable commit decision exists and none can appear later.
                // Safe to abort every participant, mirroring prepare-NO.
                self.abort_participants(&txn, &participants);
                self.metrics.cross_shard_aborts_total.inc();
            } else {
                // The decision `Commit` submit failed with an uncertain outcome:
                // a replica may have appended it and recovery could drive the
                // commit. Never abort participants here; leave their intents
                // for authoritative recovery/resolution.
                tracing::warn!(
                    %error,
                    "2PC decision write outcome uncertain for txn {txn}; retaining participant intents"
                );
            }
            return Err(error);
        }

        // Phase 2 — commit every participant, then clear the record. If the
        // clear is lost to a crash, recovery re-commits idempotently and clears.
        self.drive_commit(&txn, &participants, commit_ts, &epochs)?;
        self.meta_delete_committed(&record_key(&txn), commit_ts + 1)?;
        self.metrics.cross_shard_commits_total.inc();
        Ok(())
    }

    /// Aborts a transaction on every participant (best-effort): releases their
    /// intents when a prepare vote fails. Errors are ignored — an unreachable
    /// participant's intents are uncommitted, hence invisible, so the outcome is
    /// still "committed nowhere".
    fn abort_participants(&self, txn: &str, participants: &[String]) {
        for group_id in participants {
            let _ = self.router.submit(
                group_id,
                ShardCommand::AbortTxn {
                    txn_id: txn.to_string(),
                    shard_id: Self::shard_field(group_id),
                    recorded: false,
                },
            );
        }
    }

    fn drive_commit(
        &self,
        txn: &str,
        participants: &[String],
        commit_ts: Timestamp,
        epochs: &BTreeMap<String, u64>,
    ) -> Result<()> {
        let txn_id = Uuid::parse_str(txn)?;
        for group_id in participants {
            self.router.submit(
                group_id,
                self.epoch_command(
                    group_id,
                    epochs.get(group_id).copied().unwrap_or(0),
                    nodus_raftstore::migration::EpochMutationV1::Commit { txn_id, commit_ts },
                ),
            )?;
        }
        Ok(())
    }

    /// Writes a committed key/value into the meta group via a synthetic
    /// transaction (used for coordinator records). Pre-publish failures (epoch
    /// read or `Put` intent) carry `MetaDecisionUnpublishedError`; a `Commit`
    /// submit failure is returned unmarked because publication is uncertain.
    fn meta_put_committed(&self, key: &[u8], value: &[u8], version: Timestamp) -> Result<()> {
        let coord = TxnId::new().0;
        let epoch = self
            .current_epoch(META_SHARD)
            .map_err(|e| e.context(MetaDecisionUnpublishedError))?;
        self.router
            .submit(
                META_SHARD,
                self.epoch_command(
                    META_SHARD,
                    epoch,
                    nodus_raftstore::migration::EpochMutationV1::Put {
                        txn_id: coord,
                        key: key.to_vec(),
                        value: value.to_vec(),
                    },
                ),
            )
            .map_err(|e| e.context(MetaDecisionUnpublishedError))?;
        self.router.submit(
            META_SHARD,
            self.epoch_command(
                META_SHARD,
                epoch,
                nodus_raftstore::migration::EpochMutationV1::Commit {
                    txn_id: coord,
                    commit_ts: version,
                },
            ),
        )
    }

    fn meta_delete_committed(&self, key: &[u8], version: Timestamp) -> Result<()> {
        let coord = TxnId::new().0;
        let epoch = self.current_epoch(META_SHARD)?;
        self.router.submit(
            META_SHARD,
            self.epoch_command(
                META_SHARD,
                epoch,
                nodus_raftstore::migration::EpochMutationV1::Delete {
                    txn_id: coord,
                    key: key.to_vec(),
                },
            ),
        )?;
        self.router.submit(
            META_SHARD,
            self.epoch_command(
                META_SHARD,
                epoch,
                nodus_raftstore::migration::EpochMutationV1::Commit {
                    txn_id: coord,
                    commit_ts: version,
                },
            ),
        )
    }

    /// Re-drives any cross-shard commit that was decided but not fully applied
    /// before a crash/restart, then clears its record. Idempotent: committing an
    /// already-committed transaction is a no-op. MUST run on a blocking thread
    /// (it submits through the Raft router). Returns the number repaired.
    pub fn recover_pending_txns(&self) -> Result<usize> {
        let _span = tracing::info_span!("txn.recover_pending").entered();
        #[cfg(test)]
        {
            let gate = self.recovery_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate()?;
            }
        }
        // A failed legacy decision must not starve the independently durable
        // tracked queue. Count its completed work even if legacy replay fails.
        let tracked = self.replay_terminal_decisions()?;
        self.metrics.txn_recoveries_total.inc_by(tracked as u64);
        let mut end = TXN2PC_PREFIX.to_vec();
        *end.last_mut().unwrap() += 1; // prefix successor bounds the scan
        let range = KeyRange {
            start: Bytes::from(TXN2PC_PREFIX.to_vec()),
            end: Bytes::from(end),
        };

        let mut repaired = 0;
        for pair in self.local.scan(range, u64::MAX)? {
            let pair = pair?;
            let rec = PendingTxn::decode(&pair.value)?;
            let txn = std::str::from_utf8(&pair.key[TXN2PC_PREFIX.len()..])?;
            self.drive_commit(txn, &rec.participants, rec.commit_ts, &rec.epochs)?;
            self.meta_delete_committed(
                &pair.key,
                rec.commit_ts
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("2PC timestamp exhausted"))?,
            )?;
            repaired += 1;
        }
        self.metrics.txn_recoveries_total.inc_by(repaired as u64);
        Ok(repaired + tracked)
    }

    #[cfg(test)]
    pub(crate) fn set_recovery_gate_for_test(&self, gate: Option<RecoveryGate>) {
        *self.recovery_gate.lock().unwrap() = gate;
    }
}

/// Re-drives decided-but-incomplete cross-shard commits whenever THIS node
/// leads the meta group — both on leadership gain and periodically while
/// leader. Recovery previously ran only in the bootstrap branch
/// (`join_peers.is_empty()`), so a cluster whose decision-recording node died
/// permanently — survivors having joined via `join_peers` — never re-drove the
/// commit: participant intents stayed pending (invisible, but blocking
/// writers, GC, and snapshot builds) and the client had seen an error for a
/// transaction that could later surface.
///
/// Re-driving is idempotent (committing an already-committed transaction is a
/// benign no-op, and clearing the record twice is harmless), so overlapping
/// runs — a leadership-gain trigger racing the periodic tick, or two nodes
/// both believing they lead meta while a partition heals — are safe: a stale
/// node's `drive_commit` submissions are rejected by the real leader's Raft
/// group (`ForwardToLeader`), and double-driving a decided commit converges.
pub(crate) async fn pending_txn_recovery_loop(
    meta_raft: NodusRaft,
    kv: Arc<RaftKvEngine>,
    node_id: u64,
    interval: std::time::Duration,
    mut shutdown: tokio::sync::watch::Receiver<()>,
) {
    let mut metrics = meta_raft.metrics();
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut was_leader = false;
    loop {
        tokio::select! {
            res = metrics.changed() => {
                if res.is_err() {
                    break;
                }
                let leader = metrics.borrow().current_leader == Some(node_id);
                let gained = leader && !was_leader;
                was_leader = leader;
                if !gained {
                    continue;
                }
            }
            _ = ticker.tick() => {
                was_leader = metrics.borrow().current_leader == Some(node_id);
                if !was_leader {
                    continue;
                }
            }
            _ = shutdown.changed() => break,
        }
        let kv = kv.clone();
        // Submits through the Raft router, so it must run on a blocking thread.
        match tokio::task::spawn_blocking(move || kv.recover_pending_txns()).await {
            Ok(Ok(n)) if n > 0 => {
                tracing::info!("Recovered {n} pending cross-shard commit(s) as meta leader")
            }
            Ok(Ok(_)) => {}
            Ok(Err(e)) => tracing::warn!("2PC recovery failed: {e}"),
            Err(e) => tracing::warn!("2PC recovery task panicked: {e}"),
        }
    }
}

impl RaftKvEngine {
    fn pending_catalog_snapshot(&self) -> Result<Timestamp> {
        use nodus_storage_api::catalog::{READ_AT_PREFIX, read_at_owner};
        if !self
            .local
            .key_has_intent(nodus_storage_api::catalog::SQL_STATE_KEY)?
        {
            return Ok(u64::MAX);
        }
        let mut bound = u64::MAX;
        for intent in self.local.pending_intents(READ_AT_PREFIX)? {
            for key in intent.keys {
                let (snapshot, owner) = read_at_owner(&key)
                    .ok_or_else(|| anyhow::anyhow!("invalid transactional DDL read marker"))?;
                anyhow::ensure!(
                    owner == intent.txn_id.0,
                    "invalid transactional DDL marker owner"
                );
                bound = bound.min(snapshot);
            }
        }
        Ok(bound)
    }
}

fn legacy_savepoint_error() -> nodus_storage_api::KvError {
    anyhow::Error::from(
        nodus_error::DbError::new("replicated savepoint rollback requires migration-v3")
            .code("0A000")
            .hint("Finalize migration-v3 before rolling back writes to a savepoint."),
    )
    .into()
}

impl KvEngine for RaftKvEngine {
    fn register_legacy_catalog_write(&self, txn: TxnId) -> KvResult<()> {
        // Select and record the pre-level-5 protocol under txn_groups' lock;
        // level-6 preflight waits for every such coordinator to finish.
        {
            let mut coordinators = self.txn_groups.lock().unwrap();
            if !self.router.txn_authority_enabled() {
                coordinators.entry(txn).or_default();
                return Ok(());
            }
        }
        self.register_pre_ddl_writer(txn)?;
        Ok(())
    }

    fn stage_sql_catalog(&self, txn: TxnId, image: Bytes, read_at: Option<u64>) -> KvResult<()> {
        use nodus_raftstore::txn_participant::{
            OperationV1,
            catalog::{CHUNK_BYTES, Transfer, digest},
        };
        use nodus_storage_api::{
            IntentOperation,
            catalog::{SQL_STATE_KEY, read_at_key},
        };
        let key = Bytes::from_static(SQL_STATE_KEY);
        let marker = read_at.map(|ts| Bytes::from(read_at_key(txn.0, ts)));
        if image.len() <= CHUNK_BYTES {
            return match marker {
                Some(marker) => self.write_intent_batch(
                    txn,
                    vec![
                        IntentOperation::Delete { key: marker },
                        IntentOperation::Put { key, value: image },
                    ],
                ),
                None => self.write_intent(txn, key, image),
            };
        }
        if image.len() > nodus_storage_api::snapshot::SNAPSHOT_MEMORY_LIMIT {
            return Err(anyhow::anyhow!("catalog image exceeds the snapshot memory limit").into());
        }
        let epoch = self.record_txn_group(txn, META_SHARD)?;
        self.tracked_enroll(txn, META_SHARD, epoch)?;
        let submit = |transfer| {
            self.router.submit(
                META_SHARD,
                self.tracked_command(txn, epoch, OperationV1::CatalogTransfer(transfer)),
            )
        };
        for (ordinal, part) in image.chunks(CHUNK_BYTES).enumerate() {
            submit(Transfer::Part {
                ordinal: ordinal as u32,
                bytes: part.to_vec(),
            })?;
        }
        submit(Transfer::Install {
            len: image.len() as u32,
            digest: digest(&image),
            read_at,
        })?;
        self.record_intent(txn, META_SHARD, &key, true);
        if let Some(marker) = marker {
            self.record_intent(txn, META_SHARD, &marker, true);
        }
        Ok(())
    }

    fn discard_catalog_transfer(&self, txn: TxnId) -> KvResult<()> {
        use nodus_raftstore::txn_participant::{OperationV1, catalog::Transfer};
        let epoch = self.record_txn_group(txn, META_SHARD)?;
        self.tracked_enroll(txn, META_SHARD, epoch)?;
        self.router.submit(
            META_SHARD,
            self.tracked_command(txn, epoch, OperationV1::CatalogTransfer(Transfer::Discard)),
        )?;
        Ok(())
    }

    fn get(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<Bytes>> {
        let group_id = self.route(key)?;
        self.engine_for(&group_id).get(key, read_ts)
    }

    fn scan(
        &self,
        range: KeyRange,
        read_ts: Timestamp,
    ) -> Result<Box<dyn Iterator<Item = Result<KvPair>> + Send>> {
        self.routed_scan(range, move |engine, range| engine.scan(range, read_ts))
    }

    fn scan_versions(
        &self,
        range: KeyRange,
        since_ts: Timestamp,
        read_ts: Timestamp,
    ) -> Result<Box<dyn Iterator<Item = Result<nodus_storage_api::KvVersion>> + Send>> {
        self.routed_scan(range, move |engine, range| {
            engine.scan_versions(range, since_ts, read_ts)
        })
    }

    fn validate_write_snapshots(
        &self,
        txn: TxnId,
        snapshots: &HashMap<Vec<u8>, Timestamp>,
    ) -> KvResult<()> {
        // Read the same participant namespaces that accepted these writes.
        // A live intent excludes subsequent writers until we decide. A quorum
        // barrier per group brings earlier commits (including deletes) into
        // the local view even when the intent was forwarded to another node.
        for (group, participant) in self.finalize_targets_peek(txn) {
            if participant.intents.is_empty() {
                continue;
            }
            self.router.read_barrier(&group)?;
            let engine = self.engine_for(&group);
            for key in participant.intents {
                // SQL tracks row, index, sequence and catalog writes. Internal
                // participant guard keys have no statement snapshot.
                if let Some(&read_ts) = snapshots.get(&key)
                    && engine.latest_version(&key)?.is_some_and(|ts| ts > read_ts)
                {
                    return Err(nodus_storage_api::KvError::WriteConflict(txn));
                }
            }
        }
        Ok(())
    }

    fn write_intent(&self, txn_id: TxnId, key: Bytes, value: Bytes) -> KvResult<()> {
        let group_id = self.route(&key)?;
        let epoch = self.record_txn_group(txn_id, &group_id)?;
        if self.tracks_authority(txn_id) {
            self.tracked_write(
                txn_id,
                &group_id,
                epoch,
                vec![nodus_raftstore::migration::EpochIntentOperationV1::Put {
                    key: key.to_vec(),
                    value: value.to_vec(),
                }],
            )?;
            self.record_intent(txn_id, &group_id, &key, true);
            return Ok(());
        }
        let cmd = self.epoch_command(
            &group_id,
            epoch,
            nodus_raftstore::migration::EpochMutationV1::Put {
                txn_id: txn_id.0,
                key: key.to_vec(),
                value: value.to_vec(),
            },
        );
        self.router.submit(&group_id, cmd)?;
        self.record_intent(txn_id, &group_id, &key, true);
        Ok(())
    }

    fn delete_intent(&self, txn_id: TxnId, key: Bytes) -> KvResult<()> {
        let group_id = self.route(&key)?;
        let epoch = self.record_txn_group(txn_id, &group_id)?;
        if self.tracks_authority(txn_id) {
            self.tracked_write(
                txn_id,
                &group_id,
                epoch,
                vec![nodus_raftstore::migration::EpochIntentOperationV1::Delete {
                    key: key.to_vec(),
                }],
            )?;
            self.record_intent(txn_id, &group_id, &key, true);
            return Ok(());
        }
        let cmd = self.epoch_command(
            &group_id,
            epoch,
            nodus_raftstore::migration::EpochMutationV1::Delete {
                txn_id: txn_id.0,
                key: key.to_vec(),
            },
        );
        self.router.submit(&group_id, cmd)?;
        self.record_intent(txn_id, &group_id, &key, true);
        Ok(())
    }

    fn write_intent_batch(
        &self,
        txn_id: TxnId,
        ops: Vec<nodus_storage_api::IntentOperation>,
    ) -> KvResult<()> {
        use nodus_storage_api::IntentOperation;

        if !self.router.write_batch_enabled() && !self.tracks_authority(txn_id) {
            for op in ops {
                match op {
                    IntentOperation::Put { key, value } => self.write_intent(txn_id, key, value)?,
                    IntentOperation::Delete { key } => self.delete_intent(txn_id, key)?,
                }
            }
            return Ok(());
        }

        const MAX_OPS: usize = 256;
        const MAX_BYTES: usize = nodus_raftstore::proposal::WRITE_BATCH_TARGET;
        let mut grouped: BTreeMap<String, (u64, Vec<IntentOperation>)> = BTreeMap::new();
        for op in ops {
            let group = self.route(op.key())?;
            let epoch = self.record_txn_group(txn_id, &group)?;
            grouped
                .entry(group)
                .or_insert_with(|| (epoch, Vec::new()))
                .1
                .push(op);
        }
        for (group, (epoch, ops)) in grouped {
            let flush = |batch: &mut Vec<IntentOperation>| -> Result<()> {
                if batch.is_empty() {
                    return Ok(());
                }
                let operations = batch
                    .iter()
                    .map(|op| match op {
                        IntentOperation::Put { key, value } => {
                            nodus_raftstore::migration::EpochIntentOperationV1::Put {
                                key: key.to_vec(),
                                value: value.to_vec(),
                            }
                        }
                        IntentOperation::Delete { key } => {
                            nodus_raftstore::migration::EpochIntentOperationV1::Delete {
                                key: key.to_vec(),
                            }
                        }
                    })
                    .collect();
                let cmd = if self.tracks_authority(txn_id) {
                    self.tracked_enroll(txn_id, &group, epoch)?;
                    self.tracked_command(
                        txn_id,
                        epoch,
                        nodus_raftstore::txn_participant::OperationV1::Write { operations },
                    )
                } else {
                    ShardCommand::EpochWriteBatchV1 {
                        epoch,
                        txn_id: txn_id.0,
                        operations,
                    }
                };
                self.router.submit(&group, cmd)?;
                for op in batch.iter() {
                    self.record_intent(txn_id, &group, op.key(), true);
                }
                batch.clear();
                Ok(())
            };
            let mut batch = Vec::new();
            let mut bytes = 0usize;
            for op in ops {
                let op_bytes = op.key().len()
                    + match &op {
                        IntentOperation::Put { value, .. } => value.len(),
                        IntentOperation::Delete { .. } => 0,
                    };
                if op_bytes > MAX_BYTES {
                    flush(&mut batch)?;
                    bytes = 0;
                    match op {
                        IntentOperation::Put { key, value } => {
                            self.write_intent(txn_id, key, value)?
                        }
                        IntentOperation::Delete { key } => self.delete_intent(txn_id, key)?,
                    }
                    continue;
                }
                if !batch.is_empty()
                    && (batch.len() >= MAX_OPS || bytes.saturating_add(op_bytes) > MAX_BYTES)
                {
                    flush(&mut batch)?;
                    bytes = 0;
                }
                bytes += op_bytes;
                batch.push(op);
            }
            flush(&mut batch)?;
        }
        Ok(())
    }

    fn check_savepoint_repair(&self) -> KvResult<()> {
        if self.router.migration_enabled() || self.router.txn_authority_enabled() {
            return Ok(());
        }
        Err(legacy_savepoint_error())
    }

    fn clear_intent_v6(&self, txn_id: TxnId, key: Bytes) -> KvResult<()> {
        use nodus_raftstore::{txn_participant::OperationV1, upgrade};
        if upgrade::read(self.local.as_ref())?.cluster_version < upgrade::TRANSACTIONAL_DDL_LEVEL
            || !self.tracks_authority(txn_id)
        {
            return self.replace_intent(txn_id, key, IntentReplacement::Clear);
        }
        let group = self.route(&key)?;
        let epoch = self.record_txn_group(txn_id, &group)?;
        self.tracked_enroll(txn_id, &group, epoch)?;
        self.router.submit(
            &group,
            self.tracked_command(
                txn_id,
                epoch,
                OperationV1::ClearIntentV6 { key: key.to_vec() },
            ),
        )?;
        self.record_intent(txn_id, &group, &key, false);
        Ok(())
    }

    fn replace_intent(
        &self,
        txn_id: TxnId,
        key: Bytes,
        replacement: IntentReplacement,
    ) -> KvResult<()> {
        let group_id = self.route(&key)?;
        let epoch = self.record_txn_group(txn_id, &group_id)?;
        let live = !matches!(replacement, IntentReplacement::Clear);
        if self.tracks_authority(txn_id) {
            self.tracked_enroll(txn_id, &group_id, epoch)?;
            self.router.submit(
                &group_id,
                self.tracked_command(
                    txn_id,
                    epoch,
                    nodus_raftstore::txn_participant::OperationV1::Repair {
                        key: key.to_vec(),
                        replacement: replacement.into(),
                    },
                ),
            )?;
        } else if self.router.migration_enabled() || epoch != 0 {
            self.router.submit(
                &group_id,
                ShardCommand::EpochRepairV2 {
                    epoch,
                    txn_id: txn_id.0,
                    key: key.to_vec(),
                    replacement: replacement.into(),
                },
            )?;
        } else {
            // A local repair can reappear even on a singleton when a future
            // learner replays the retained log. No pre-v3 command encodes it.
            return Err(legacy_savepoint_error());
        }
        self.record_intent(txn_id, &group_id, &key, live);
        Ok(())
    }

    fn commit(&self, txn_id: TxnId, commit_ts: Timestamp) -> KvResult<()> {
        self.router.attach_metrics(&self.metrics);
        let started = std::time::Instant::now();
        // Peek, don't remove: the janitor must keep seeing this transaction as
        // live for the whole finalize window (see `finalize_targets_peek`).
        let targets = self.finalize_targets_peek(txn_id);
        let write_batch = targets.len() == 1
            && self.router.write_batch_enabled()
            && !self.tracks_authority(txn_id);
        let mut mode = if targets.len() > 1 {
            "cross_shard"
        } else if write_batch {
            "batch"
        } else {
            "single"
        };
        let result = (|| -> KvResult<()> {
            if self.tracks_authority(txn_id) {
                self.tracked_commit(txn_id, &targets, commit_ts)?;
                return Ok(());
            }
            if targets.len() <= 1 {
                for (group, target) in &targets {
                    if write_batch {
                        if !self
                            .router
                            .submit_commit(group, target.epoch, txn_id, commit_ts)?
                        {
                            mode = "single";
                        }
                    } else {
                        self.router.submit(
                            group,
                            self.epoch_command(
                                group,
                                target.epoch,
                                nodus_raftstore::migration::EpochMutationV1::Commit {
                                    txn_id: txn_id.0,
                                    commit_ts,
                                },
                            ),
                        )?;
                    }
                }
            } else {
                self.commit_cross_shard(txn_id, &targets, commit_ts)?;
            }
            Ok(())
        })();
        if result.as_ref().is_err_and(|error| {
            matches!(
                error,
                nodus_storage_api::KvError::Other(error) if is_single_commit_fallback(error)
            )
        }) {
            mode = "single";
        }
        // Retain known participant groups on pre-decision failure so `abort`
        // (e.g. `commit_released_txn`'s failure cleanup) can still reach them.
        // A single-group legacy commit has no meta 2PC decision record and no
        // recovery re-drive, and per-group Raft FIFO orders a later `AbortTxn`
        // after any landed `Commit` (where applying abort is an idempotent
        // no-op). Tracked failures defer to authority-gated `tracked_abort`,
        // which refuses once the authority decision is Committed.
        // Cross-shard 2PC failures finalize here: `commit_cross_shard` aborts
        // pre-decision failures itself, and post-decision or uncertain-decision
        // participant intents belong to recovery, never `abort`.
        let retain_for_abort =
            result.is_err() && (targets.len() <= 1 || self.tracks_authority(txn_id));
        if !retain_for_abort {
            self.finalize_targets(txn_id);
        }
        self.metrics.observe_commit(
            mode,
            if result.is_ok() { "success" } else { "error" },
            started.elapsed(),
        );
        result
    }

    fn abort(&self, txn_id: TxnId) -> KvResult<()> {
        self.router.attach_metrics(&self.metrics);
        let targets = self.finalize_targets_peek(txn_id);
        let result = (|| {
            if self.tracks_authority(txn_id) {
                self.tracked_abort(txn_id)?;
                return Ok(());
            }
            for group_id in targets.keys() {
                self.router.submit(
                    group_id,
                    ShardCommand::AbortTxn {
                        txn_id: txn_id.0.to_string(),
                        shard_id: Self::shard_field(group_id),
                        recorded: false,
                    },
                )?;
            }
            Ok(())
        })();
        if result.is_ok() {
            self.finalize_targets(txn_id);
        }
        result
    }

    fn read_barrier(&self, key: &[u8]) -> KvResult<()> {
        // Barrier the group that owns the key, exactly where its reads route.
        let group_id = self.route(key)?;
        self.router.read_barrier(&group_id)?;
        self.metrics.linearizable_reads_total.inc();
        Ok(())
    }

    fn protect_snapshot(&self, read_ts: Timestamp) -> Result<()> {
        self.router.read_barrier(META_SHARD)?;
        if nodus_raftstore::upgrade::read(self.local.as_ref())?.cluster_version
            < nodus_raftstore::upgrade::READ_FENCE_LEVEL
        {
            return Ok(());
        }
        self.router
            .submit(META_SHARD, ShardCommand::ReadFenceV8 { read_ts })?;
        // A decision just before the fence may have been fully acknowledged
        // while this replica was behind. Catch up every local participant.
        let bound = self.catalog_snapshot_bound()?;
        if bound < read_ts {
            return Err(
                nodus_error::DbError::new(nodus_raftstore::txn_authority::FENCE_CONFLICT)
                    .code("40001")
                    .into(),
            );
        }
        Ok(())
    }

    fn catalog_snapshot_bound(&self) -> Result<Timestamp> {
        self.router.read_barrier(META_SHARD)?;
        let bound = self.pending_catalog_snapshot()?;
        for group in self.manager.hosted_group_ids() {
            if group != META_SHARD {
                self.router.read_barrier(&group)?;
            }
        }
        Ok(bound)
    }

    fn read_range_barrier(&self, range: KeyRange) -> KvResult<()> {
        self.range_barrier(range)?;
        Ok(())
    }

    fn garbage_collect(&self, watermark: Timestamp) -> Result<usize> {
        self.local
            .garbage_collect(watermark.min(self.pending_catalog_snapshot()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodus_raftstore::server::{NodusRaft, RaftState};
    use std::collections::BTreeMap;

    async fn elect(raft: &NodusRaft) {
        let mut members = BTreeMap::new();
        members.insert(1u64, openraft::BasicNode::new("127.0.0.1:0"));
        let _ = raft.initialize(members).await;
        for _ in 0..30 {
            if raft.metrics().borrow().current_leader == Some(1) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        panic!("group did not elect a leader");
    }

    fn namespaced_key(group_id: &str, logical: &str) -> Vec<u8> {
        let mut k = group_id.as_bytes().to_vec();
        k.push(0u8);
        k.extend_from_slice(logical.as_bytes());
        k
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn writes_route_to_the_owning_shard_namespace_with_meta_fallback() {
        // A single-shard table T, plus an unsharded table U.
        let meta = Arc::new(nodus_meta::MemMetaStore::new());
        let orchestrator = nodus_sharding::ShardOrchestrator::new(meta.clone());
        let table_t = TableId(Uuid::new_v4());
        let shard = orchestrator.init_single_shard(table_t).unwrap();
        let group_id = MultiRaftManager::data_group_id(shard);

        // Manager over a shared base store; meta group + the data group, both led.
        let base: Arc<dyn KvEngine> = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let config = Arc::new(openraft::Config::default().validate().unwrap());
        let manager = Arc::new(MultiRaftManager::new(
            1,
            "127.0.0.1:0".into(),
            config,
            RaftState::new(),
            base.clone(),
            None,
            Arc::new(nodus_txn::MemTxnManager::new()),
            None,
            nodus_raftstore::network::RaftTransport::default(),
        ));

        let catalog = Arc::new(nodus_catalog::MemoryCatalog::new());
        // The meta group shares the base store, exactly as `run_server` wires it
        // (the meta group's engine == `RaftKvEngine.local`).
        let meta_raft = manager
            .create_meta(
                base.clone(),
                catalog.clone(),
                catalog.clone(),
                Arc::new(nodus_meta::MemMetaStore::new()),
            )
            .await
            .unwrap();
        elect(&meta_raft).await;
        let data_raft = manager.get_or_create_data(&group_id).await.unwrap();
        elect(&data_raft).await;

        let shard_router: Arc<dyn ShardRouter> =
            Arc::new(nodus_sharding::CatalogShardRouter::new(meta.clone()));
        let engine = Arc::new(RaftKvEngine {
            local: base.clone(),
            router: RaftRouter::spawn(manager.clone()),
            shard_router,
            manager: manager.clone(),
            txn_groups: Mutex::new(HashMap::new()),
            metrics: nodus_monitoring::Metrics::default(),
            recovery_gate: Default::default(),
        });

        let row_t = format!("{table_t}:pk1");
        let row_u = format!("{}:pk1", Uuid::new_v4()); // unsharded table

        // Writes go through the (blocking) Raft submit path -> spawn_blocking.
        let e = engine.clone();
        let (rt, ru) = (row_t.clone(), row_u.clone());
        tokio::task::spawn_blocking(move || {
            let t1 = TxnId::new();
            e.write_intent(t1, Bytes::from(rt.into_bytes()), Bytes::from_static(b"vt"))
                .unwrap();
            e.commit(t1, 10).unwrap();
            let t2 = TxnId::new();
            e.write_intent(t2, Bytes::from(ru.into_bytes()), Bytes::from_static(b"vu"))
                .unwrap();
            e.commit(t2, 10).unwrap();
        })
        .await
        .unwrap();

        // Reads route to the same place and observe the values.
        assert_eq!(
            engine.get(row_t.as_bytes(), 100).unwrap(),
            Some(Bytes::from_static(b"vt"))
        );
        assert_eq!(
            engine.get(row_u.as_bytes(), 100).unwrap(),
            Some(Bytes::from_static(b"vu"))
        );

        // The sharded row physically lives in the data namespace, never as a raw
        // key in the base store; the unsharded row lives raw (meta fallback).
        assert_eq!(base.get(row_t.as_bytes(), 100).unwrap(), None);
        assert_eq!(
            base.get(&namespaced_key(&group_id, &row_t), 100).unwrap(),
            Some(Bytes::from_static(b"vt"))
        );
        assert_eq!(
            base.get(row_u.as_bytes(), 100).unwrap(),
            Some(Bytes::from_static(b"vu"))
        );
    }

    /// A two-data-shard cluster (tables T and U on distinct, hosted, led groups),
    /// returning the engine plus each table id and its group id.
    struct TwoShard {
        engine: Arc<RaftKvEngine>,
        table_t: TableId,
        group_t: String,
        table_u: TableId,
        group_u: String,
    }

    async fn setup_two_shards() -> TwoShard {
        let meta = Arc::new(nodus_meta::MemMetaStore::new());
        let orchestrator = nodus_sharding::ShardOrchestrator::new(meta.clone());
        let table_t = TableId(Uuid::new_v4());
        let table_u = TableId(Uuid::new_v4());
        let group_t =
            MultiRaftManager::data_group_id(orchestrator.init_single_shard(table_t).unwrap());
        let group_u =
            MultiRaftManager::data_group_id(orchestrator.init_single_shard(table_u).unwrap());

        let base: Arc<dyn KvEngine> = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let config = Arc::new(openraft::Config::default().validate().unwrap());
        let manager = Arc::new(MultiRaftManager::new(
            1,
            "127.0.0.1:0".into(),
            config,
            RaftState::new(),
            base.clone(),
            None,
            Arc::new(nodus_txn::MemTxnManager::new()),
            None,
            nodus_raftstore::network::RaftTransport::default(),
        ));

        let catalog = Arc::new(nodus_catalog::MemoryCatalog::new());
        elect(
            &manager
                .create_meta(
                    base.clone(),
                    catalog.clone(),
                    catalog,
                    Arc::new(nodus_meta::MemMetaStore::new()),
                )
                .await
                .unwrap(),
        )
        .await;
        elect(&manager.get_or_create_data(&group_t).await.unwrap()).await;
        elect(&manager.get_or_create_data(&group_u).await.unwrap()).await;

        let engine = Arc::new(RaftKvEngine {
            local: base.clone(),
            router: RaftRouter::spawn(manager.clone()),
            shard_router: Arc::new(nodus_sharding::CatalogShardRouter::new(meta)),
            manager,
            txn_groups: Mutex::new(HashMap::new()),
            metrics: nodus_monitoring::Metrics::default(),
            recovery_gate: Default::default(),
        });
        TwoShard {
            engine,
            table_t,
            group_t,
            table_u,
            group_u,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cross_shard_commit_is_atomic_and_leaves_no_record() {
        let fx = setup_two_shards().await;
        let engine = fx.engine.clone();
        let row_t = format!("{}:pk", fx.table_t);
        let row_u = format!("{}:pk", fx.table_u);

        // One transaction writes to two distinct shard groups, then commits.
        let (e, rt, ru) = (engine.clone(), row_t.clone(), row_u.clone());
        let recovered = tokio::task::spawn_blocking(move || {
            let txn = TxnId::new();
            e.write_intent(txn, Bytes::from(rt.into_bytes()), Bytes::from_static(b"vt"))
                .unwrap();
            e.write_intent(txn, Bytes::from(ru.into_bytes()), Bytes::from_static(b"vu"))
                .unwrap();
            e.commit(txn, 10).unwrap();
            // A clean 2PC commit clears its coordinator record.
            e.recover_pending_txns().unwrap()
        })
        .await
        .unwrap();

        assert_eq!(
            recovered, 0,
            "a completed commit must leave no pending record"
        );
        assert_eq!(
            engine.metrics.cross_shard_commits_total.get(),
            1,
            "the cross-shard commit should be counted"
        );
        assert_eq!(
            engine.get(row_t.as_bytes(), 100).unwrap(),
            Some(Bytes::from_static(b"vt"))
        );
        assert_eq!(
            engine.get(row_u.as_bytes(), 100).unwrap(),
            Some(Bytes::from_static(b"vu"))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cross_shard_commit_aborts_when_a_participant_cannot_prepare() {
        let fx = setup_two_shards().await;
        let engine = fx.engine.clone();
        let row_t = format!("{}:pk", fx.table_t);
        let row_u = format!("{}:pk", fx.table_u);
        let group_u = fx.group_u.clone();

        let (e, rt, ru, gu) = (
            engine.clone(),
            row_t.clone(),
            row_u.clone(),
            group_u.clone(),
        );
        let result = tokio::task::spawn_blocking(move || {
            let txn = TxnId::new();
            e.write_intent(txn, Bytes::from(rt.into_bytes()), Bytes::from_static(b"vt"))
                .unwrap();
            e.write_intent(txn, Bytes::from(ru.into_bytes()), Bytes::from_static(b"vu"))
                .unwrap();
            // Simulate group U losing this transaction's intent (GC'd, aborted, or
            // never replicated there) by aborting it on U alone, before commit.
            e.router
                .submit(
                    &gu,
                    ShardCommand::AbortTxn {
                        txn_id: txn.0.to_string(),
                        shard_id: Some(gu.clone()),
                        recorded: false,
                    },
                )
                .unwrap();
            // The cross-shard commit must now FAIL (U can't prepare) rather than
            // committing T and silently dropping U — a torn write.
            e.commit(txn, 10)
        })
        .await
        .unwrap();

        assert!(
            result.is_err(),
            "commit must fail when a participant cannot prepare"
        );
        assert_eq!(engine.metrics.cross_shard_aborts_total.get(), 1);
        assert_eq!(
            engine.metrics.cross_shard_commits_total.get(),
            0,
            "an aborted transaction must not be counted as committed"
        );
        // All-or-nothing: neither participant committed.
        assert_eq!(
            engine.get(row_t.as_bytes(), 100).unwrap(),
            None,
            "T must not commit when U aborts"
        );
        assert_eq!(engine.get(row_u.as_bytes(), 100).unwrap(), None);
        // No commit decision was recorded, so recovery has nothing to re-drive.
        let e = engine.clone();
        let pending = tokio::task::spawn_blocking(move || e.recover_pending_txns().unwrap())
            .await
            .unwrap();
        assert_eq!(pending, 0, "no commit decision should have been recorded");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_single_participant_commit_then_abort_releases_intents() {
        let mut fx = setup_two_shards().await;
        Arc::get_mut(&mut fx.engine)
            .unwrap()
            .router
            .enable_migration_for_test();
        let engine = fx.engine.clone();
        let group_t = fx.group_t.clone();
        let row_t = Bytes::from(format!("{}:pk", fx.table_t));

        let (e, gt, rt) = (engine.clone(), group_t.clone(), row_t.clone());
        tokio::task::spawn_blocking(move || {
            let txn = TxnId::new();
            e.write_intent(txn, rt.clone(), Bytes::from_static(b"v1"))
                .unwrap();
            assert_eq!(e.engine_for(&gt).pending_intent_keys(txn).len(), 1);

            // Model a pinned target epoch left behind the participant's current
            // epoch: `commit` submits an epoch-1 commit that Raft rejects
            // pre-decision while the group leader stays up to apply aborts.
            e.txn_groups
                .lock()
                .unwrap()
                .get_mut(&txn)
                .and_then(|map| map.get_mut(&gt))
                .expect("recorded single group")
                .epoch = 1;

            assert!(e.commit(txn, 10).is_err());
            assert!(
                e.txn_groups.lock().unwrap().contains_key(&txn),
                "failed pre-decision commit must retain participant targets for abort"
            );
            assert_eq!(e.engine_for(&gt).pending_intent_keys(txn).len(), 1);
            assert_eq!(e.get(&rt, 100).unwrap(), None);

            e.abort(txn).unwrap();
            assert!(e.engine_for(&gt).pending_intent_keys(txn).is_empty());
            assert!(!e.txn_groups.lock().unwrap().contains_key(&txn));

            let fresh = TxnId::new();
            e.write_intent(fresh, rt, Bytes::from_static(b"v2"))
                .unwrap();
            e.commit(fresh, 20).unwrap();
        })
        .await
        .unwrap();
        assert_eq!(
            engine.get(&row_t, 100).unwrap(),
            Some(Bytes::from_static(b"v2"))
        );
        fx.engine.manager.shutdown_all().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cross_shard_unpublished_decision_failure_aborts_participants() {
        let fx = setup_two_shards().await;
        // Fence the meta group closed before writing data intents. Data groups
        // stay unfenced and reach prepare, while `meta_put_committed` fails at
        // `current_epoch` before ever submitting the decision `Commit`.
        let meta_raft = fx.engine.manager.get(META_SHARD).await.unwrap();
        let acquired = meta_raft
            .client_write(ShardCommand::MigrationV1(
                nodus_raftstore::migration::MigrationCommandV1::Acquire {
                    operation_id: Uuid::new_v4(),
                    expected_epoch: 0,
                },
            ))
            .await
            .unwrap()
            .data;
        assert!(acquired.success, "meta acquire failed: {acquired:?}");

        let engine = fx.engine.clone();
        let row_t = format!("{}:pk", fx.table_t);
        let row_u = format!("{}:pk", fx.table_u);
        let (gt, gu) = (fx.group_t.clone(), fx.group_u.clone());
        let (e, rt, ru) = (engine.clone(), row_t.clone(), row_u.clone());
        tokio::task::spawn_blocking(move || {
            let txn = TxnId::new();
            e.write_intent(txn, Bytes::from(rt.clone()), Bytes::from_static(b"vt"))
                .unwrap();
            e.write_intent(txn, Bytes::from(ru.clone()), Bytes::from_static(b"vu"))
                .unwrap();
            let key = record_key(&txn.0.to_string());
            let direct = e.meta_put_committed(&key, b"value", 10).unwrap_err();
            assert!(
                direct
                    .downcast_ref::<MetaDecisionUnpublishedError>()
                    .is_some()
            );

            assert!(e.commit(txn, 10).is_err());
            assert!(e.txn_groups.lock().unwrap().get(&txn).is_none());
            assert!(e.engine_for(&gt).pending_intent_keys(txn).is_empty());
            assert!(e.engine_for(&gu).pending_intent_keys(txn).is_empty());
            assert_eq!(e.get(rt.as_bytes(), 100).unwrap(), None);
            assert_eq!(e.get(ru.as_bytes(), 100).unwrap(), None);
            assert_eq!(e.recover_pending_txns().unwrap(), 0);
        })
        .await
        .unwrap();

        assert_eq!(
            engine.metrics.cross_shard_aborts_total.get(),
            1,
            "pre-decision decision failure must count as an abort"
        );
        assert_eq!(engine.metrics.cross_shard_commits_total.get(), 0);
        assert_eq!(engine.get(row_t.as_bytes(), 100).unwrap(), None);
        assert_eq!(engine.get(row_u.as_bytes(), 100).unwrap(), None);
        fx.engine.manager.shutdown_all().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_barrier_succeeds_on_the_leader() {
        // On a single-node group this node is the leader, so the linearizable
        // barrier resolves via `ensure_linearizable` (a self-quorum heartbeat)
        // without needing a follower read-index round-trip.
        let fx = setup_two_shards().await;
        let engine = fx.engine.clone();
        let row_t = format!("{}:pk", fx.table_t);

        let e = engine.clone();
        let key = row_t.clone();
        tokio::task::spawn_blocking(move || e.read_barrier(key.as_bytes()).unwrap())
            .await
            .unwrap();

        assert_eq!(
            engine.metrics.linearizable_reads_total.get(),
            1,
            "a completed barrier should be counted"
        );
        // The barrier is a pure precondition: a read after it still works.
        assert_eq!(engine.get(row_t.as_bytes(), 100).unwrap(), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recovery_redrives_a_decided_but_incomplete_cross_shard_commit() {
        let fx = setup_two_shards().await;
        let engine = fx.engine.clone();
        let row_t = format!("{}:pk", fx.table_t);
        let row_u = format!("{}:pk", fx.table_u);
        let (group_t, group_u) = (fx.group_t.clone(), fx.group_u.clone());

        // Simulate a crash after the COMMIT decision was recorded but before the
        // second participant (group U) committed: intents on both, decision
        // recorded, only group T committed.
        let (e, rt, ru) = (engine.clone(), row_t.clone(), row_u.clone());
        let txn_str = tokio::task::spawn_blocking(move || {
            let txn = TxnId::new();
            e.write_intent(txn, Bytes::from(rt.into_bytes()), Bytes::from_static(b"vt"))
                .unwrap();
            e.write_intent(txn, Bytes::from(ru.into_bytes()), Bytes::from_static(b"vu"))
                .unwrap();
            let txn_str = txn.0.to_string();
            let record = serde_json::to_vec(&PendingTxn {
                participants: vec![group_t.clone(), group_u.clone()],
                commit_ts: 10,
                epochs: BTreeMap::new(),
            })
            .unwrap();
            e.meta_put_committed(&record_key(&txn_str), &record, 10)
                .unwrap();
            e.drive_commit(
                &txn_str,
                std::slice::from_ref(&group_t),
                10,
                &BTreeMap::new(),
            )
            .unwrap(); // only T commits
            txn_str
        })
        .await
        .unwrap();

        // Group T is visible; group U is still an uncommitted (invisible) intent.
        assert_eq!(
            engine.get(row_t.as_bytes(), 100).unwrap(),
            Some(Bytes::from_static(b"vt"))
        );
        assert_eq!(engine.get(row_u.as_bytes(), 100).unwrap(), None);

        // Recovery re-drives the decided commit to every participant.
        let e = engine.clone();
        let repaired = tokio::task::spawn_blocking(move || e.recover_pending_txns().unwrap())
            .await
            .unwrap();
        assert_eq!(repaired, 1);
        assert_eq!(
            engine.get(row_u.as_bytes(), 100).unwrap(),
            Some(Bytes::from_static(b"vu"))
        );

        // Idempotent: once cleared, a second recovery finds nothing.
        let e = engine.clone();
        let again = tokio::task::spawn_blocking(move || e.recover_pending_txns().unwrap())
            .await
            .unwrap();
        assert_eq!(again, 0, "txn {txn_str} record should be cleared");
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn epoch_decisions_recover_without_restamping_participants() {
        let mut fx = setup_two_shards().await;
        Arc::get_mut(&mut fx.engine)
            .unwrap()
            .router
            .enable_migration_for_test();
        for group in [&fx.group_t, &fx.group_u] {
            let raft = fx.engine.manager.get(group).await.unwrap();
            let operation_id = Uuid::new_v4();
            for command in [
                nodus_raftstore::migration::MigrationCommandV1::Acquire {
                    operation_id,
                    expected_epoch: 0,
                },
                nodus_raftstore::migration::MigrationCommandV1::Release {
                    operation_id,
                    epoch: 1,
                },
            ] {
                assert!(
                    raft.client_write(ShardCommand::MigrationV1(command))
                        .await
                        .unwrap()
                        .data
                        .success
                );
            }
        }
        let row_t = Bytes::from(format!("{}:pk", fx.table_t));
        let row_u = Bytes::from(format!("{}:pk", fx.table_u));
        let e = fx.engine.clone();
        let groups = vec![fx.group_t, fx.group_u];
        tokio::task::spawn_blocking(move || {
            let txn = TxnId::new();
            e.write_intent(txn, row_t.clone(), Bytes::from_static(b"t"))
                .unwrap();
            e.write_intent(txn, row_u.clone(), Bytes::from_static(b"u"))
                .unwrap();
            let epochs = groups.iter().map(|group| (group.clone(), 1)).collect();
            let record = PendingTxn {
                participants: groups.clone(),
                commit_ts: 100,
                epochs,
            };
            let bytes = record.encode().unwrap();
            assert!(matches!(
                nodus_common::versioned::decode(&bytes),
                nodus_common::versioned::Envelope::Versioned { version: 2, .. }
            ));
            e.meta_put_committed(&record_key(&txn.0.to_string()), &bytes, 100)
                .unwrap();
            e.drive_commit(&txn.0.to_string(), &groups[..1], 100, &record.epochs)
                .unwrap();
            let recovered = RaftKvEngine {
                local: e.local.clone(),
                router: e.router.clone(),
                shard_router: e.shard_router.clone(),
                manager: e.manager.clone(),
                txn_groups: Mutex::new(HashMap::new()),
                metrics: Default::default(),
                recovery_gate: Default::default(),
            };
            assert_eq!(recovered.recover_pending_txns().unwrap(), 1);
            assert_eq!(
                recovered.get(&row_t, 100).unwrap(),
                Some(Bytes::from_static(b"t"))
            );
            assert_eq!(
                recovered.get(&row_u, 100).unwrap(),
                Some(Bytes::from_static(b"u"))
            );
            assert_eq!(recovered.recover_pending_txns().unwrap(), 0);
            // An old decision must fail, not be silently restamped to epoch 1.
            let stale = TxnId::new();
            e.write_intent(stale, row_t.clone(), Bytes::from_static(b"bad"))
                .unwrap();
            let record = PendingTxn {
                participants: groups[..1].to_vec(),
                commit_ts: 200,
                epochs: BTreeMap::from([(groups[0].clone(), 0)]),
            };
            e.meta_put_committed(
                &record_key(&stale.0.to_string()),
                &record.encode().unwrap(),
                200,
            )
            .unwrap();
            assert!(recovered.recover_pending_txns().is_err());
            assert_eq!(
                recovered.get(&row_t, 200).unwrap(),
                Some(Bytes::from_static(b"t"))
            );
            e.abort(stale).unwrap();
        })
        .await
        .unwrap();
        fx.engine.manager.shutdown_all().await;
    }

    #[test]
    fn decision_formats_preserve_legacy_bytes_and_reject_unknown_epochs() {
        let legacy = br#"{"participants":["a"],"commit_ts":7}"#;
        let record = PendingTxn::decode(legacy).unwrap();
        assert_eq!(record.encode().unwrap(), legacy);
        assert!(PendingTxn::decode(&nodus_common::versioned::encode(99, legacy)).is_err());
        assert!(PendingTxn::decode(&nodus_common::versioned::encode(2, legacy)).is_err());
        assert!(
            PendingTxn::decode(br#"{"participants":["a"],"commit_ts":7,"epochs":{"a":1}}"#)
                .is_err()
        );
    }

    /// Replayed-looking intents with no local owner remain uncertain past the
    /// age threshold. Conflicting writes stay blocked until owner resolution.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn janitor_retains_uncertain_intents_and_conflicting_writes_remain_blocked() {
        let fx = setup_two_shards().await;
        let engine = fx.engine.clone();
        let base = engine.local.clone();
        let group_t = fx.group_t.clone();
        let row_t = format!("{}:pk", fx.table_t);

        let orphan = TxnId::new();
        let recorded = NamespacedKvEngine::new(base.clone(), &group_t).map_txn_id(orphan);
        NamespacedKvEngine::new(base.clone(), &group_t)
            .write_intent(
                orphan,
                Bytes::from(row_t.clone().into_bytes()),
                Bytes::from_static(b"stale"),
            )
            .unwrap();
        // The raw store records the namespaced id, not the session id.
        assert!(
            base.pending_intents(b"")
                .unwrap()
                .iter()
                .any(|p| p.txn_id == recorded),
            "the recorded (namespaced) id is what a raw scan sees"
        );
        // A concurrent writer is blocked by the abandoned intent (the write is
        // rejected, not lost; the typed WriteConflict is covered at the engine
        // level in the storage crates).
        let e = engine.clone();
        let rt = row_t.clone();
        let blocked = tokio::task::spawn_blocking(move || {
            e.write_intent(
                TxnId::new(),
                Bytes::from(rt.into_bytes()),
                Bytes::from_static(b"x"),
            )
        })
        .await
        .unwrap();
        assert!(blocked.is_err(), "the pending intent must block the writer");

        // Sweep as of 600s in the future: the orphan is past the 300s TTL.
        let future = nodus_storage_api::wallclock_micros() + 600_000_000;
        let report = engine
            .sweep_abandoned_intents(std::time::Duration::from_secs(300), future)
            .await
            .unwrap();
        assert_eq!(
            report.aborted, 0,
            "uncertain ownership must never authorize abort: {report:?}"
        );
        assert_eq!(report.uncertain, 1);
        assert_eq!(report.failed, 0);
        assert!(base.has_pending_intents(b"").unwrap());

        // Expiry did not unlock the row for a competing Raft write.
        let e = engine.clone();
        let rt = row_t.clone();
        let still_blocked = tokio::task::spawn_blocking(move || {
            e.write_intent(
                TxnId::new(),
                Bytes::from(rt.into_bytes()),
                Bytes::from_static(b"new"),
            )
        })
        .await
        .unwrap();
        assert!(still_blocked.is_err());
        assert_eq!(engine.get(row_t.as_bytes(), 100).unwrap(), None);
        fx.engine.manager.shutdown_all().await;
    }

    /// The janitor never aborts a live session's transaction (however old) nor
    /// a young orphan, however dead it looks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn janitor_skips_live_sessions_and_young_orphans() {
        let fx = setup_two_shards().await;
        let engine = fx.engine.clone();

        // A live transaction: a real raft write, still open (in `txn_groups`).
        let live = TxnId::new();
        let row_t = format!("{}:live", fx.table_t);
        let e = engine.clone();
        let rt = row_t.clone();
        tokio::task::spawn_blocking(move || {
            e.write_intent(live, Bytes::from(rt.into_bytes()), Bytes::from_static(b"v"))
                .unwrap();
        })
        .await
        .unwrap();

        // A young orphan on the meta group (raw key space).
        let orphan = TxnId::new();
        engine
            .local
            .write_intent(
                orphan,
                Bytes::from_static(b"\x00orphan"),
                Bytes::from_static(b"v"),
            )
            .unwrap();

        let ttl = std::time::Duration::from_secs(300);
        // As of now: the live txn is live, the orphan is young; nothing aborts.
        let report = engine
            .sweep_abandoned_intents(ttl, nodus_storage_api::wallclock_micros())
            .await
            .unwrap();
        assert_eq!(report.aborted, 0, "nothing may abort: {report:?}");
        assert_eq!(report.live, 1, "the live txn is skipped: {report:?}");
        assert_eq!(report.young, 1, "the young orphan is skipped: {report:?}");

        // Far in the future: the local owner stays live; the unknown owner is
        // uncertain, never inferred dead from an expired age threshold.
        let future = nodus_storage_api::wallclock_micros() + 600_000_000;
        let report = engine.sweep_abandoned_intents(ttl, future).await.unwrap();
        assert_eq!(report.aborted, 0, "no expiry-only aborts: {report:?}");
        assert_eq!(report.uncertain, 1);
        assert_eq!(report.live, 1);
        assert!(
            engine
                .local
                .pending_intents(b"")
                .unwrap()
                .iter()
                .any(|p| p.txn_id == orphan),
            "uncertain intents remain protected"
        );

        // Cleanup: the live transaction still aborts cleanly.
        let e = engine.clone();
        tokio::task::spawn_blocking(move || e.abort(live).unwrap())
            .await
            .unwrap();
        fx.engine.manager.shutdown_all().await;
    }

    /// A participant intent of a decided cross-shard commit belongs to the 2PC
    /// recovery machinery; the janitor must never abort it, even past the TTL.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn janitor_never_aborts_decided_2pc_participants() {
        let fx = setup_two_shards().await;
        let engine = fx.engine.clone();
        let row_t = format!("{}:pk", fx.table_t);

        // An orphaned intent on group T plus a durable commit decision naming
        // the transaction (as in a crash between decision and drive).
        let orphan = TxnId::new();
        NamespacedKvEngine::new(engine.local.clone(), &fx.group_t)
            .write_intent(
                orphan,
                Bytes::from(row_t.clone().into_bytes()),
                Bytes::from_static(b"vt"),
            )
            .unwrap();
        let e = engine.clone();
        let (gt, gu) = (fx.group_t.clone(), fx.group_u.clone());
        tokio::task::spawn_blocking(move || {
            let record = PendingTxn {
                participants: vec![gt, gu],
                commit_ts: 10,
                epochs: BTreeMap::new(),
            };
            e.meta_put_committed(
                &record_key(&orphan.0.to_string()),
                &serde_json::to_vec(&record).unwrap(),
                10,
            )
            .unwrap();
        })
        .await
        .unwrap();

        let future = nodus_storage_api::wallclock_micros() + 600_000_000;
        let report = engine
            .sweep_abandoned_intents(std::time::Duration::from_secs(300), future)
            .await
            .unwrap();
        assert_eq!(report.aborted, 0, "a decided 2PC intent is never aborted");
        assert_eq!(report.coordinated, 1);
        assert!(engine.local.has_pending_intents(b"").unwrap());

        // The recovery machinery, not the janitor, resolves it: re-driving the
        // decision commits the intent and clears the record.
        let e = engine.clone();
        let repaired = tokio::task::spawn_blocking(move || e.recover_pending_txns().unwrap())
            .await
            .unwrap();
        assert_eq!(repaired, 1);
        assert!(!engine.local.has_pending_intents(b"").unwrap());
        assert_eq!(
            engine.get(row_t.as_bytes(), 100).unwrap(),
            Some(Bytes::from_static(b"vt"))
        );
        fx.engine.manager.shutdown_all().await;
    }

    /// A decided-but-incomplete 2PC commit is re-driven by the meta-leader
    /// recovery LOOP — the path any meta leader runs, not the bootstrap branch
    /// (this engine never ran bootstrap recovery).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn meta_leadership_loop_redrives_decided_but_incomplete_commit() {
        let fx = setup_two_shards().await;
        let engine = fx.engine.clone();
        let row_t = format!("{}:pk", fx.table_t);
        let row_u = format!("{}:pk", fx.table_u);
        let (group_t, group_u) = (fx.group_t.clone(), fx.group_u.clone());

        // Crash-after-decision state: intents on both groups, decision
        // recorded, only group T committed.
        let e = engine.clone();
        let (rt, ru) = (row_t.clone(), row_u.clone());
        tokio::task::spawn_blocking(move || {
            let txn = TxnId::new();
            e.write_intent(txn, Bytes::from(rt.into_bytes()), Bytes::from_static(b"vt"))
                .unwrap();
            e.write_intent(txn, Bytes::from(ru.into_bytes()), Bytes::from_static(b"vu"))
                .unwrap();
            let txn_str = txn.0.to_string();
            let record = serde_json::to_vec(&PendingTxn {
                participants: vec![group_t.clone(), group_u.clone()],
                commit_ts: 10,
                epochs: BTreeMap::new(),
            })
            .unwrap();
            e.meta_put_committed(&record_key(&txn_str), &record, 10)
                .unwrap();
            e.drive_commit(
                &txn_str,
                std::slice::from_ref(&group_t),
                10,
                &BTreeMap::new(),
            )
            .unwrap();
        })
        .await
        .unwrap();
        assert_eq!(engine.get(row_u.as_bytes(), 100).unwrap(), None);

        // The recovery loop, as wired by the server for the meta leader.
        let meta_raft = engine.manager.get(META_SHARD).await.unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(());
        let loop_handle = tokio::spawn(pending_txn_recovery_loop(
            meta_raft,
            engine.clone(),
            1,
            std::time::Duration::from_millis(50),
            shutdown_rx,
        ));

        // The loop — not any bootstrap call — re-drives the commit to group U.
        let mut visible = false;
        for _ in 0..100 {
            if engine.get(row_u.as_bytes(), 100).unwrap() == Some(Bytes::from_static(b"vu")) {
                visible = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(visible, "the meta-leader loop must re-drive the commit");
        assert!(engine.metrics.txn_recoveries_total.get() >= 1);

        shutdown_tx.send(()).unwrap();
        loop_handle.await.unwrap();

        // The decision record is cleared: an explicit recovery finds nothing.
        let e = engine.clone();
        let again = tokio::task::spawn_blocking(move || e.recover_pending_txns().unwrap())
            .await
            .unwrap();
        assert_eq!(again, 0);
        fx.engine.manager.shutdown_all().await;
    }
}
