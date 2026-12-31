//! R3 protocol foundation. All transitions run under the owning group's Raft
//! apply lock. Network activation is deliberately disabled until cluster-wide
//! format negotiation and the remaining copy/cutover protocol are implemented.

pub mod coordinator;
pub mod writes;

use anyhow::{Result, bail};
use bytes::Bytes;
use nodus_catalog::TableId;
use nodus_storage_api::{KvEngine, TxnId};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::{ShardCommand, ShardResponse};

// Included in the existing snapshot user range, unlike the \0raft prefix.
const PREFIX: &[u8] = b"\x01migration/v1/";
const FENCE_KEY: &[u8] = b"\x01migration/v1/fence";
const RECORD_VERSION: u16 = 1;

/// Only pre-copy phases are available. CancelRequested is not an assertion that
/// participant fences have been released. No command can publish a new map.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MigrationPhase {
    Planned,
    Fencing,
    CancelRequested,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationPlan {
    pub operation_id: Uuid,
    pub table_id: TableId,
    pub source_epochs: std::collections::BTreeMap<String, u64>,
    pub sources: Vec<String>,
    pub destinations: Vec<String>,
}

/// One active journal per table. A future coordinator must verify participant
/// acknowledgements before advancing beyond these pre-copy phases.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationRecord {
    pub plan: MigrationPlan,
    pub phase: MigrationPhase,
}

/// Epochs are group-local and never decrease, including when a migration is
/// cancelled. The latest operation ID makes lost-response retries idempotent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParticipantFence {
    pub operation_id: Uuid,
    pub epoch: u64,
    pub closed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum MigrationCommandV1 {
    Plan(MigrationPlan),
    StartFencing {
        table_id: TableId,
        operation_id: Uuid,
    },
    RequestCancel {
        table_id: TableId,
        operation_id: Uuid,
    },
    /// Refuses while *any* intents remain on this participant, including those
    /// of prepared transactions. This slice never invalidates live intents.
    Acquire {
        operation_id: Uuid,
        expected_epoch: u64,
    },
    /// Cancellation only: reopen the same owner at its advanced epoch. This is
    /// not a cutover or permission to remove the source group.
    Release {
        operation_id: Uuid,
        epoch: u64,
    },
}

/// Versioned mutations for an epoch-aware writer. Existing producers continue
/// using legacy commands until activation is proven safe for every replica.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum EpochMutationV1 {
    Put {
        txn_id: Uuid,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        txn_id: Uuid,
        key: Vec<u8>,
    },
    Prepare {
        txn_id: Uuid,
    },
    Commit {
        txn_id: Uuid,
        commit_ts: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EpochIntentOperationV1 {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochCommitV1 {
    pub txn_id: Uuid,
    pub commit_ts: u64,
}

fn read<T: DeserializeOwned>(kv: &dyn KvEngine, key: &[u8]) -> Result<Option<T>> {
    let Some(bytes) = kv.get(key, u64::MAX)? else {
        return Ok(None);
    };
    decode_record(&bytes).map(Some)
}

fn decode_record<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    match nodus_common::versioned::decode(bytes) {
        nodus_common::versioned::Envelope::Versioned {
            version: RECORD_VERSION,
            payload,
        } => Ok(serde_json::from_slice(payload)?),
        _ => bail!("unsupported or corrupt migration record envelope"),
    }
}

pub(crate) fn is_control_key(key: &[u8]) -> bool {
    key.starts_with(PREFIX)
        || key.starts_with(coordinator::JOURNAL_PREFIX)
        || key.starts_with(coordinator::v3::JOURNAL_PREFIX)
        || key.starts_with(crate::txn_authority::PREFIX)
        || key.starts_with(crate::txn_participant::PREFIX)
        || key.starts_with(crate::txn_resolution::PREFIX)
}

/// The table id of any migration journal that could still drive routing
/// changes: any V1 record (legacy, needs explicit reconciliation), a V2 record
/// before `Fenced`, or a V3 record before `Done`/`Cancelled`. A V3 `Done`
/// journal's residual work is source decommission only — routing is final.
/// Used by the backup journal's Plan (mutual exclusion) and the rebalance
/// guard; reads whatever replica the caller's kv reflects.
pub fn active_journal_table(kv: &dyn KvEngine) -> Result<Option<TableId>> {
    let scan = |prefix: &'static [u8], end: &'static [u8]| -> Result<Vec<(Bytes, Bytes)>> {
        kv.scan(
            nodus_storage_api::KeyRange {
                start: prefix.into(),
                end: end.into(),
            },
            u64::MAX,
        )?
        .map(|r| r.map(|p| (p.key, p.value)))
        .collect()
    };
    // V1: any journal blocks until explicitly reconciled.
    let v1_prefix: &[u8] = b"\x01migration/v1/table/";
    if let Some((key, _)) = scan(v1_prefix, b"\x01migration/v1/table0")?.first() {
        let suffix = std::str::from_utf8(&key[v1_prefix.len()..])?;
        return Ok(Some(TableId(uuid::Uuid::parse_str(suffix)?)));
    }
    for (_, value) in scan(coordinator::JOURNAL_PREFIX, b"\x01migration/v2/table0")? {
        let record = coordinator::decode(&value)?;
        if !matches!(
            record.phase,
            coordinator::PhaseV2::Fenced | coordinator::PhaseV2::Cancelled
        ) {
            return Ok(Some(record.plan.migration.table_id));
        }
    }
    for (_, value) in scan(coordinator::v3::JOURNAL_PREFIX, b"\x01migration/v3/table0")? {
        let record = coordinator::v3::decode(&value)?;
        if !matches!(
            record.phase,
            coordinator::v3::PhaseV3::Done | coordinator::v3::PhaseV3::Cancelled
        ) {
            return Ok(Some(record.plan.migration.table_id));
        }
    }
    Ok(None)
}

/// Snapshots cannot delete or roll back durable migration state.
pub(crate) fn validate_snapshot_record(
    kv: &dyn KvEngine,
    key: &[u8],
    value: &[u8],
    version: u64,
) -> Result<()> {
    if !is_control_key(key) {
        return Ok(());
    }
    if key.starts_with(crate::txn_resolution::PREFIX) {
        // Cross-record progress and deletion proofs are validated together by
        // the atomic snapshot installer, after every row has been read.
        return Ok(());
    } else if key.starts_with(crate::txn_participant::PREFIX) {
        crate::txn_participant::validate_snapshot(kv, key, value)?;
    } else if key.starts_with(crate::txn_authority::PREFIX) {
        crate::txn_authority::validate_snapshot_record(kv, key, value)?;
    } else if key == FENCE_KEY {
        let incoming: ParticipantFence = decode_record(value)?;
        if let Some(current) = read_fence(kv)? {
            anyhow::ensure!(
                incoming.epoch >= current.epoch,
                "snapshot would roll back a participant epoch"
            );
            anyhow::ensure!(
                incoming.epoch != current.epoch || incoming.operation_id == current.operation_id,
                "snapshot fence owner conflicts at the same epoch"
            );
        }
    } else if key.starts_with(coordinator::JOURNAL_PREFIX) {
        let record = coordinator::decode(value)?;
        anyhow::ensure!(
            coordinator::key(record.plan.migration.table_id) == key,
            "snapshot coordinator key does not match table"
        );
    } else if key.starts_with(coordinator::v3::JOURNAL_PREFIX) {
        let record = coordinator::v3::decode(value)?;
        anyhow::ensure!(
            coordinator::v3::key(record.plan.migration.table_id) == key,
            "snapshot coordinator key does not match table"
        );
    } else {
        let _: MigrationRecord = decode_record(value)?;
    }
    let mut end = key.to_vec();
    end.push(0);
    if let Some(current) = kv
        .scan(
            nodus_storage_api::KeyRange {
                start: Bytes::copy_from_slice(key),
                end: Bytes::from(end),
            },
            u64::MAX,
        )?
        .next()
    {
        anyhow::ensure!(
            current?.version <= version,
            "snapshot would roll back migration state"
        );
    }
    Ok(())
}

fn write(kv: &dyn KvEngine, key: &[u8], record: &impl Serialize, index: u64) -> Result<()> {
    write_version(kv, key, record, index, RECORD_VERSION)
}

fn write_version(
    kv: &dyn KvEngine,
    key: &[u8],
    record: &impl Serialize,
    index: u64,
    version: u16,
) -> Result<()> {
    let value = Bytes::from(nodus_common::versioned::encode(
        version,
        &serde_json::to_vec(record)?,
    ));
    // Raft replay above the applied watermark uses the same intent identity.
    let mut identity = key.to_vec();
    identity.extend_from_slice(&index.to_be_bytes());
    let txn = TxnId(Uuid::new_v5(&Uuid::NAMESPACE_OID, &identity));
    kv.write_intent(txn, Bytes::copy_from_slice(key), value)?;
    kv.commit(txn, index)?;
    Ok(())
}

fn journal_key(table_id: TableId) -> Vec<u8> {
    [PREFIX, format!("table/{table_id}").as_bytes()].concat()
}

pub fn read_record(kv: &dyn KvEngine, table_id: TableId) -> Result<Option<MigrationRecord>> {
    read(kv, &journal_key(table_id))
}

pub fn read_fence(kv: &dyn KvEngine) -> Result<Option<ParticipantFence>> {
    read(kv, FENCE_KEY)
}

fn reject(reason: &str) -> ShardResponse {
    ShardResponse {
        success: false,
        error: Some(format!("shard routing changed: {reason}")),
    }
}

fn accepted() -> ShardResponse {
    ShardResponse {
        success: true,
        error: None,
    }
}

fn clean_control_intent(kv: &dyn KvEngine, key: &[u8], index: u64) -> Result<()> {
    let mut identity = key.to_vec();
    identity.extend_from_slice(&index.to_be_bytes());
    let txn = TxnId(Uuid::new_v5(&Uuid::NAMESPACE_OID, &identity));
    if !kv.pending_intent_keys(txn).is_empty() {
        kv.abort(txn)?;
    }
    Ok(())
}

fn valid_plan(plan: &MigrationPlan) -> bool {
    let valid_groups = |groups: &[String]| {
        !groups.is_empty()
            && groups.len() <= 128
            && groups.iter().all(|s| !s.is_empty() && s.len() <= 128)
            && groups
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
                == groups.len()
    };
    !(!valid_groups(&plan.sources)
        || !valid_groups(&plan.destinations)
        || plan.sources.iter().any(|s| plan.destinations.contains(s))
        || plan.source_epochs.len() != plan.sources.len()
        || plan
            .sources
            .iter()
            .any(|source| !plan.source_epochs.contains_key(source))
        || plan.source_epochs.values().any(|epoch| *epoch == u64::MAX))
}

/// The meta group is fenced first. A durable 2PC decision must be recovered
/// before fencing: a participant with no remaining intents may still need an
/// idempotent commit acknowledgement at its original epoch.
fn quiescent(kv: &dyn KvEngine, is_meta: bool) -> Result<bool> {
    if kv.has_pending_intents(b"")? || crate::txn_participant::has_unresolved(kv)? {
        return Ok(false);
    }
    if is_meta {
        let range = nodus_storage_api::KeyRange {
            start: Bytes::from_static(b"\x00txn2pc\x00"),
            end: Bytes::from_static(b"\x00txn2pc\x01"),
        };
        if let Some(pair) = kv.scan(range, u64::MAX)?.next() {
            pair?;
            return Ok(false);
        }
    }
    Ok(true)
}

fn apply_control(
    kv: &dyn KvEngine,
    cmd: &MigrationCommandV1,
    index: u64,
    is_meta: bool,
) -> Result<ShardResponse> {
    // A crash after the journal's intent WAL write but before its commit may
    // leave this entry's own control intent. Remove it before quiescence checks;
    // user intents are never removed here.
    let key = match cmd {
        MigrationCommandV1::Plan(plan) => journal_key(plan.table_id),
        MigrationCommandV1::StartFencing { table_id, .. }
        | MigrationCommandV1::RequestCancel { table_id, .. } => journal_key(*table_id),
        _ => FENCE_KEY.to_vec(),
    };
    clean_control_intent(kv, &key, index)?;
    match cmd {
        MigrationCommandV1::Plan(plan) => {
            if !is_meta {
                return Ok(reject("migration journal belongs to the meta group"));
            }
            if !valid_plan(plan) {
                return Ok(reject("invalid migration plan"));
            }
            if coordinator::read_record_v2(kv, plan.table_id)?.is_some() {
                return Ok(reject("V2 journal prevents legacy coordinator planning"));
            }
            if let Some(record) = coordinator::v3::read_record_v3(kv, plan.table_id)?
                && !matches!(
                    record.phase,
                    coordinator::v3::PhaseV3::Done | coordinator::v3::PhaseV3::Cancelled
                )
            {
                return Ok(reject("V3 journal prevents legacy coordinator planning"));
            }
            if let Some(current) = read_record(kv, plan.table_id)? {
                return Ok(if current.plan == *plan {
                    accepted()
                } else {
                    reject("another migration owns this table")
                });
            }
            write(
                kv,
                &journal_key(plan.table_id),
                &MigrationRecord {
                    plan: plan.clone(),
                    phase: MigrationPhase::Planned,
                },
                index,
            )?;
        }
        MigrationCommandV1::StartFencing {
            table_id,
            operation_id,
        }
        | MigrationCommandV1::RequestCancel {
            table_id,
            operation_id,
        } => {
            if !is_meta {
                return Ok(reject("migration journal belongs to the meta group"));
            }
            let Some(mut record) = read_record(kv, *table_id)? else {
                return Ok(reject("migration is not planned"));
            };
            if record.plan.operation_id != *operation_id {
                return Ok(reject("migration operation ID mismatch"));
            }
            let next = if matches!(cmd, MigrationCommandV1::StartFencing { .. }) {
                MigrationPhase::Fencing
            } else {
                MigrationPhase::CancelRequested
            };
            if record.phase == next {
                return Ok(accepted());
            }
            if record.phase == MigrationPhase::CancelRequested {
                return Ok(reject("cancelled migration cannot resume fencing"));
            }
            record.phase = next;
            write(kv, &journal_key(*table_id), &record, index)?;
        }
        MigrationCommandV1::Acquire {
            operation_id,
            expected_epoch,
        } => {
            let Some(next_epoch) = expected_epoch.checked_add(1) else {
                return Ok(reject("routing epoch exhausted"));
            };
            let current = read_fence(kv)?;
            if let Some(fence) = &current {
                if fence.operation_id == *operation_id && fence.epoch == next_epoch {
                    return Ok(if fence.closed {
                        accepted()
                    } else {
                        reject("operation already released this participant")
                    });
                }
                if fence.closed || fence.operation_id == *operation_id {
                    return Ok(reject("participant already belongs to a migration"));
                }
            }
            if current.as_ref().map_or(0, |f| f.epoch) != *expected_epoch {
                return Ok(reject("stale participant epoch"));
            }
            if !quiescent(kv, is_meta)? {
                return Ok(reject(
                    "participant has pending intents or decisions; recover/drain transactions before fencing",
                ));
            }
            write(
                kv,
                FENCE_KEY,
                &ParticipantFence {
                    operation_id: *operation_id,
                    epoch: next_epoch,
                    closed: true,
                },
                index,
            )?;
        }
        MigrationCommandV1::Release {
            operation_id,
            epoch,
        } => {
            let Some(mut fence) = read_fence(kv)? else {
                return Ok(reject("participant has no fence"));
            };
            if fence.operation_id != *operation_id || fence.epoch != *epoch {
                return Ok(reject("stale fence release"));
            }
            if !fence.closed {
                return Ok(accepted());
            }
            fence.closed = false;
            write(kv, FENCE_KEY, &fence, index)?;
        }
    }
    tracing::info!(?cmd, "migration transition applied");
    Ok(accepted())
}

const MAX_BATCH_ITEMS: usize = 256;
const MAX_BATCH_PAYLOAD_BYTES: usize = 1024 * 1024;
const COMMIT_PAYLOAD_BYTES: usize = 16 + 8;

fn epoch_is_open(kv: &dyn KvEngine, epoch: u64) -> Result<bool> {
    let fence = read_fence(kv)?;
    Ok(fence.as_ref().map_or(0, |f| f.epoch) == epoch && !fence.is_some_and(|f| f.closed))
}

pub(crate) fn invalid_write_batch(operations: &[EpochIntentOperationV1]) -> Option<&'static str> {
    if operations.is_empty() {
        return Some("write batch must not be empty");
    }
    if operations.len() > MAX_BATCH_ITEMS {
        return Some("write batch exceeds 256 operations");
    }
    let payload_bytes = operations.iter().try_fold(0usize, |total, operation| {
        let operation_bytes = match operation {
            EpochIntentOperationV1::Put { key, value } => key.len().checked_add(value.len())?,
            EpochIntentOperationV1::Delete { key } => key.len(),
        };
        total.checked_add(operation_bytes)
    });
    if payload_bytes.is_none_or(|bytes| bytes > MAX_BATCH_PAYLOAD_BYTES) {
        return Some("write batch exceeds 1 MiB payload");
    }
    None
}

fn invalid_commit_batch(commits: &[EpochCommitV1]) -> Option<&'static str> {
    if commits.is_empty() {
        return Some("commit batch must not be empty");
    }
    if commits.len() > MAX_BATCH_ITEMS {
        return Some("commit batch exceeds 256 commits");
    }
    if commits
        .len()
        .checked_mul(COMMIT_PAYLOAD_BYTES)
        .is_none_or(|bytes| bytes > MAX_BATCH_PAYLOAD_BYTES)
    {
        return Some("commit batch exceeds 1 MiB payload");
    }
    None
}

fn apply_write_batch(
    kv: &dyn KvEngine,
    epoch: u64,
    txn_id: Uuid,
    operations: &[EpochIntentOperationV1],
) -> Result<ShardResponse> {
    if !epoch_is_open(kv, epoch)? {
        return Ok(reject(
            "stale epoch or fenced participant; retry transaction",
        ));
    }
    if let Some(reason) = invalid_write_batch(operations) {
        return Ok(reject(reason));
    }
    if operations.iter().any(|operation| {
        let key = match operation {
            EpochIntentOperationV1::Put { key, .. } | EpochIntentOperationV1::Delete { key } => key,
        };
        is_control_key(key)
    }) {
        return Ok(reject("reserved migration key"));
    }
    let operations = operations
        .iter()
        .map(|operation| match operation {
            EpochIntentOperationV1::Put { key, value } => nodus_storage_api::IntentOperation::Put {
                key: Bytes::copy_from_slice(key),
                value: Bytes::copy_from_slice(value),
            },
            EpochIntentOperationV1::Delete { key } => nodus_storage_api::IntentOperation::Delete {
                key: Bytes::copy_from_slice(key),
            },
        })
        .collect();
    match kv.write_intent_batch(TxnId(txn_id), operations) {
        Ok(()) => Ok(accepted()),
        Err(nodus_storage_api::KvError::WriteConflict(_)) => {
            Ok(reject("write conflict; retry transaction"))
        }
        Err(e) => Err(e.into()),
    }
}

fn apply_commit_batch(
    kv: &dyn KvEngine,
    epoch: u64,
    commits: &[EpochCommitV1],
    progress: &mut crate::ApplyProgress<'_>,
) -> Result<ShardResponse> {
    if !epoch_is_open(kv, epoch)? {
        return Ok(reject(
            "stale epoch or fenced participant; retry transaction",
        ));
    }
    if let Some(reason) = invalid_commit_batch(commits) {
        return Ok(reject(reason));
    }
    let commits = commits
        .iter()
        .map(|commit| (TxnId(commit.txn_id), commit.commit_ts))
        .collect();
    match progress.commit_batch(kv, commits) {
        Ok(()) | Err(nodus_storage_api::KvError::IntentNotFound(_)) => Ok(accepted()),
        Err(e) => Err(e.into()),
    }
}

/// Handles protocol commands and rejects legacy mutations after a fence epoch
/// exists. Returns None only when the ordinary apply path may handle a command.
#[cfg(test)]
pub(crate) fn apply(
    kv: &dyn KvEngine,
    cmd: &ShardCommand,
    index: u64,
    meta: Option<&std::sync::Arc<dyn nodus_meta::MetaStore>>,
) -> Result<Option<ShardResponse>> {
    apply_entry(kv, cmd, index, meta, &mut Default::default())
}

pub(crate) fn apply_entry(
    kv: &dyn KvEngine,
    cmd: &ShardCommand,
    index: u64,
    meta: Option<&std::sync::Arc<dyn nodus_meta::MetaStore>>,
    progress: &mut crate::ApplyProgress<'_>,
) -> Result<Option<ShardResponse>> {
    match cmd {
        ShardCommand::MigrationV1(command) => {
            return apply_control(kv, command, index, meta.is_some()).map(Some);
        }
        ShardCommand::EpochPrepareV2 {
            epoch,
            txn_id,
            expect_intents,
        } => {
            let fence = read_fence(kv)?;
            let valid =
                fence.as_ref().map_or(0, |f| f.epoch) == *epoch && !fence.is_some_and(|f| f.closed);
            let live = !kv.pending_intent_keys(TxnId(*txn_id)).is_empty();
            return Ok(Some(if valid && live == *expect_intents {
                accepted()
            } else {
                reject("stale epoch or unexpected participant intents")
            }));
        }
        ShardCommand::MigrationV2(command) => {
            return coordinator::apply_v2(kv, command, index, meta).map(Some);
        }
        ShardCommand::MigrationV3(command) => {
            return coordinator::v3::apply_v3(kv, command, index, meta).map(Some);
        }
        ShardCommand::BackupJobV1(command) => {
            return crate::backup::apply_entry(kv, command, index, progress).map(Some);
        }
        ShardCommand::UpdateShardMapConditional {
            table,
            operation,
            phase,
            expected,
            map,
        } => {
            return coordinator::v3::apply_conditional_map(
                kv, *table, *operation, *phase, expected, map, meta,
            )
            .map(Some);
        }
        ShardCommand::UpdateShardPlacementsConditional {
            table,
            operation,
            phase,
            expected,
            placements,
        } => {
            return coordinator::v3::apply_conditional_placements(
                kv, *table, *operation, *phase, expected, placements, meta,
            )
            .map(Some);
        }
        ShardCommand::EpochRepairV2 {
            epoch,
            txn_id,
            key,
            replacement,
        } => return writes::apply_repair(kv, *epoch, *txn_id, key, replacement).map(Some),
        ShardCommand::EpochWriteBatchV1 {
            epoch,
            txn_id,
            operations,
        } => {
            return apply_write_batch(kv, *epoch, *txn_id, operations).map(Some);
        }
        ShardCommand::EpochCommitBatchV1 { epoch, commits } => {
            return apply_commit_batch(kv, *epoch, commits, progress).map(Some);
        }
        ShardCommand::EpochWriteV1 { epoch, mutation } => {
            if !epoch_is_open(kv, *epoch)? {
                return Ok(Some(reject(
                    "stale epoch or fenced participant; retry transaction",
                )));
            }
            let result = match mutation {
                EpochMutationV1::Put { txn_id, key, value } => {
                    if is_control_key(key) {
                        return Ok(Some(reject("reserved migration key")));
                    }
                    kv.write_intent(
                        TxnId(*txn_id),
                        Bytes::copy_from_slice(key),
                        Bytes::copy_from_slice(value),
                    )
                }
                EpochMutationV1::Delete { txn_id, key } => {
                    if is_control_key(key) {
                        return Ok(Some(reject("reserved migration key")));
                    }
                    kv.delete_intent(TxnId(*txn_id), Bytes::copy_from_slice(key))
                }
                EpochMutationV1::Prepare { txn_id } => {
                    if kv.pending_intent_keys(TxnId(*txn_id)).is_empty() {
                        return Ok(Some(reject("no live participant intents")));
                    }
                    Ok(())
                }
                EpochMutationV1::Commit { txn_id, commit_ts } => {
                    match progress.commit(kv, TxnId(*txn_id), *commit_ts) {
                        Err(nodus_storage_api::KvError::IntentNotFound(_)) => Ok(()), // idempotent replay
                        result => result,
                    }
                }
            };
            match result {
                Ok(()) => {}
                Err(nodus_storage_api::KvError::WriteConflict(_)) => {
                    return Ok(Some(reject("write conflict; retry transaction")));
                }
                Err(e) => return Err(e.into()),
            }
            return Ok(Some(accepted()));
        }
        ShardCommand::PutIntent { key, .. }
        | ShardCommand::DeleteIntent { key, .. }
        | ShardCommand::IndexPutIntent { key, .. }
        | ShardCommand::IndexDeleteIntent { key, .. } => {
            if is_control_key(key) {
                return Ok(Some(reject("reserved migration key")));
            }
        }
        ShardCommand::PrepareTxn { .. } | ShardCommand::CommitTxn { .. } => {}
        ShardCommand::CreateDatabase(_)
        | ShardCommand::CreateSchema(_)
        | ShardCommand::CreateTable(_)
        | ShardCommand::DropTable(_)
        | ShardCommand::DropSchema(_)
        | ShardCommand::UpdateTableDescriptor(_)
        | ShardCommand::UpdateIndexState { .. }
        | ShardCommand::ImportCatalogSnapshot(_)
        | ShardCommand::UpdateShardMap(_)
        | ShardCommand::UpdateShardPlacements(_) => {
            return Ok(read_fence(kv)?
                .filter(|f| f.closed)
                .map(|_| reject("schema/routing changes are fenced")));
        }
        _ => return Ok(None), // Abort remains available to drain old transactions.
    }
    Ok(read_fence(kv)?.map(|_| reject("epoch is required on this participant; retry transaction")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodus_storage_mem::MemKvEngine;

    fn fenced_engine(epoch: u64, closed: bool) -> MemKvEngine {
        let kv = MemKvEngine::new();
        write(
            &kv,
            FENCE_KEY,
            &ParticipantFence {
                operation_id: Uuid::new_v4(),
                epoch,
                closed,
            },
            1,
        )
        .unwrap();
        kv
    }

    fn apply_command(kv: &dyn KvEngine, command: ShardCommand) -> ShardResponse {
        apply(kv, &command, 2, None).unwrap().unwrap()
    }

    fn write_batch(
        epoch: u64,
        txn_id: Uuid,
        operations: Vec<EpochIntentOperationV1>,
    ) -> ShardCommand {
        ShardCommand::EpochWriteBatchV1 {
            epoch,
            txn_id,
            operations,
        }
    }

    fn put(key: &[u8], value: &[u8]) -> EpochIntentOperationV1 {
        EpochIntentOperationV1::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        }
    }

    #[test]
    fn batch_commands_require_migration_and_write_batch_protocols() {
        let write = write_batch(0, Uuid::new_v4(), vec![put(b"key", b"value")]);
        let commit = ShardCommand::EpochCommitBatchV1 {
            epoch: 0,
            commits: vec![EpochCommitV1 {
                txn_id: Uuid::new_v4(),
                commit_ts: 1,
            }],
        };
        for command in [&write, &commit] {
            assert!(command.requires_migration_protocol());
            assert!(command.requires_write_batch_protocol());
        }
        assert!(!ShardCommand::UpgradeFinalize.requires_write_batch_protocol());
    }

    #[test]
    fn write_batch_requires_the_exact_open_epoch() {
        let kv = fenced_engine(7, false);
        let txn_id = Uuid::new_v4();
        let stale = apply_command(&kv, write_batch(6, txn_id, vec![put(b"stale", b"value")]));
        assert!(!stale.success);
        assert!(kv.pending_intent_keys(TxnId(txn_id)).is_empty());

        let closed = fenced_engine(7, true);
        let fenced = apply_command(
            &closed,
            write_batch(7, txn_id, vec![put(b"closed", b"value")]),
        );
        assert!(!fenced.success);
        assert!(closed.pending_intent_keys(TxnId(txn_id)).is_empty());
    }

    #[test]
    fn write_batch_rejects_any_reserved_key_before_writing() {
        let kv = fenced_engine(7, false);
        let txn_id = Uuid::new_v4();
        let response = apply_command(
            &kv,
            write_batch(
                7,
                txn_id,
                vec![put(b"user-key", b"value"), put(FENCE_KEY, b"invalid")],
            ),
        );
        assert!(!response.success);
        assert!(response.error.unwrap().contains("reserved migration key"));
        assert!(kv.pending_intent_keys(TxnId(txn_id)).is_empty());
        assert!(kv.get(b"user-key", u64::MAX).unwrap().is_none());
    }

    #[test]
    fn write_batch_conflict_is_rejected_without_partial_intents() {
        let kv = fenced_engine(7, false);
        let blocker = TxnId::new();
        kv.write_intent(
            blocker,
            Bytes::from_static(b"blocked"),
            Bytes::from_static(b"old"),
        )
        .unwrap();
        let txn_id = Uuid::new_v4();
        let response = apply_command(
            &kv,
            write_batch(
                7,
                txn_id,
                vec![put(b"fresh", b"value"), put(b"blocked", b"new")],
            ),
        );
        assert!(!response.success);
        assert!(response.error.unwrap().contains("write conflict"));
        assert!(kv.pending_intent_keys(TxnId(txn_id)).is_empty());
        assert!(kv.pending_intent_keys(blocker).len() == 1);
    }

    #[test]
    fn commit_batch_publishes_all_transactions_and_replays_idempotently() {
        let kv = fenced_engine(7, false);
        let first = TxnId::new();
        let second = TxnId::new();
        for (txn, key) in [(first, b"first".as_slice()), (second, b"second".as_slice())] {
            kv.write_intent(
                txn,
                Bytes::copy_from_slice(key),
                Bytes::copy_from_slice(key),
            )
            .unwrap();
        }
        let command = ShardCommand::EpochCommitBatchV1 {
            epoch: 7,
            commits: vec![
                EpochCommitV1 {
                    txn_id: first.0,
                    commit_ts: 10,
                },
                EpochCommitV1 {
                    txn_id: second.0,
                    commit_ts: 11,
                },
            ],
        };
        assert!(apply_command(&kv, command.clone()).success);
        assert_eq!(
            kv.get(b"first", 10).unwrap().as_deref(),
            Some(b"first".as_slice())
        );
        assert_eq!(
            kv.get(b"second", 11).unwrap().as_deref(),
            Some(b"second".as_slice())
        );
        assert!(apply_command(&kv, command).success);
    }

    #[test]
    fn invalid_batch_sizes_are_rejected_at_apply() {
        let kv = fenced_engine(7, false);
        let txn_id = Uuid::new_v4();
        for operations in [
            vec![],
            vec![put(b"", b""); MAX_BATCH_ITEMS + 1],
            vec![put(b"key", &vec![0; MAX_BATCH_PAYLOAD_BYTES + 1])],
        ] {
            let response = apply_command(&kv, write_batch(7, txn_id, operations));
            assert!(!response.success);
            assert!(kv.pending_intent_keys(TxnId(txn_id)).is_empty());
        }

        let response = apply_command(
            &kv,
            ShardCommand::EpochCommitBatchV1 {
                epoch: 7,
                commits: vec![],
            },
        );
        assert!(!response.success);
    }
}
