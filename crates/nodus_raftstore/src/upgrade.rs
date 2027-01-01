//! Replicated snapshot compatibility authority. Only the authenticated leader
//! service may submit these commands; generic client-write ingress rejects them.
use crate::{NodusSnapshotMeta, ShardResponse, SnapshotCompatibility, StateMachine};
use anyhow::{Result, ensure};
use bytes::Bytes;
use nodus_storage_api::{KvEngine, TxnId};
use openraft::{BasicNode, StoredMembership};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

pub mod admission;

pub const KEY: &[u8] = b"\x01upgrade/v1/state";
pub const MAX_MEMBERS: usize = 256;
pub const TARGET: &str = "snapshot-v2";
pub const MIGRATION_TARGET: &str = "migration-v3";
pub const WRITE_BATCH_TARGET: &str = "write-batching-v4";
/// Cluster-compatibility level activated by finalizing `MIGRATION_TARGET`.
/// Level 3 is inert scaffolding: every migration fence stays in effect.
pub const MIGRATION_LEVEL: u64 = 3;
/// Minimum migration capability for the original V3 journal.
pub const MIGRATION_VERSION: u64 = 4;
pub const WRITE_BATCH_LEVEL: u64 = 4;
pub const WRITE_BATCH_VERSION: u64 = 4;
pub const TXN_AUTHORITY_TARGET: &str = "transaction-authority-v5";
pub const TXN_AUTHORITY_LEVEL: u64 = 5;
pub const TXN_AUTHORITY_VERSION: u64 = 1;
pub const TRANSACTIONAL_DDL_TARGET: &str = "transactional-ddl-v6";
pub const TRANSACTIONAL_DDL_LEVEL: u64 = 6;
/// Transaction reader v2 publishes a committed SQL catalog image on apply.
pub const CATALOG_TXN_READER: u64 = 2;
pub const PLACEMENT_TARGET: &str = "placement-cas-v7";
pub const PLACEMENT_LEVEL: u64 = 7;
pub const PLACEMENT_READER: u64 = 5;
pub const READ_FENCE_TARGET: &str = "read-fence-v8";
pub const READ_FENCE_LEVEL: u64 = 8;
pub const READ_FENCE_READER: u64 = 3;
pub const MAX_CLUSTER_VERSION: u64 = READ_FENCE_LEVEL;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProbeV1 {
    pub challenge: Uuid,
    pub preflight: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapabilityV1 {
    pub version: u16,
    pub node_id: u64,
    pub challenge: Uuid,
    pub binary_version: String,
    pub authority_version: u16,
    pub snapshot_version: u16,
    pub ready_for_finalize: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub admission_version: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_batch_version: Option<u64>,
    /// Reader and authenticated-peer support; omitted by older binaries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub txn_authority_version: Option<u64>,
    /// This voter/learner has durably applied the in-progress level-6 upgrade.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub catalog_transition_applied: bool,
}
fn is_zero(value: &u16) -> bool {
    *value == 0
}

/// Every peer at level 5 must enforce the authority, participants and recovery
/// journal. Production reports suppress this claim without peer mTLS.
pub fn require_txn_reader(report: &CapabilityV1) -> Result<()> {
    ensure!(
        report.txn_authority_version >= Some(TXN_AUTHORITY_VERSION),
        "transaction-authority-v5 requires an authenticated transaction protocol version 1 reader on every voter and learner"
    );
    Ok(())
}

pub fn require_reader_for_level(report: &CapabilityV1, level: u64) -> Result<()> {
    if level >= READ_FENCE_LEVEL {
        ensure!(
            report.txn_authority_version >= Some(READ_FENCE_READER),
            "read-fence-v8 requires authenticated transaction protocol version 3 on every voter and learner"
        );
    }
    if level >= PLACEMENT_LEVEL {
        ensure!(
            report.migration_version >= Some(PLACEMENT_READER),
            "placement-cas-v7 requires migration reader 5 on every voter and learner"
        );
    }
    if level >= TRANSACTIONAL_DDL_LEVEL {
        ensure!(
            report.txn_authority_version >= Some(CATALOG_TXN_READER),
            "transactional-ddl-v6 requires an authenticated transaction protocol version 2 reader on every voter and learner"
        );
    } else if level >= TXN_AUTHORITY_LEVEL {
        require_txn_reader(report)?;
    }
    Ok(())
}

pub fn catalog_upgrade_in_flight(record: &RecordV1) -> bool {
    record.cluster_version == TXN_AUTHORITY_LEVEL
        && matches!(record.phase, Phase::RollingNodes | Phase::ReadyToFinalize)
}

/// The first command of a new upgrade and all subsequent consensus traffic
/// require readers for the target, even before new writers are enabled.
pub fn consensus_level(record: &RecordV1) -> u64 {
    record.cluster_version
        + u64::from(matches!(
            record.phase,
            Phase::RollingNodes | Phase::ReadyToFinalize
        ))
}

/// An in-flight level-5 upgrade already requires its verified readers for
/// consensus traffic, without enabling new transaction writers before finalize.
pub fn requires_txn_reader(record: &RecordV1) -> bool {
    consensus_level(record) >= TXN_AUTHORITY_LEVEL
}

impl CapabilityV1 {
    pub fn local(node_id: u64, challenge: Uuid) -> Self {
        Self {
            version: 1,
            node_id,
            challenge,
            binary_version: env!("CARGO_PKG_VERSION").into(),
            authority_version: 1,
            snapshot_version: 2,
            ready_for_finalize: false,
            admission_version: 1,
            migration_version: Some(PLACEMENT_READER),
            write_batch_version: Some(WRITE_BATCH_VERSION),
            txn_authority_version: Some(READ_FENCE_READER),
            catalog_transition_applied: false,
        }
    }
    pub fn validate(&self, node: u64, challenge: Uuid) -> Result<()> {
        ensure!(
            self.version == 1 && self.node_id == node && self.challenge == challenge,
            "capability identity or challenge mismatch"
        );
        ensure!(
            self.authority_version == 1 && self.snapshot_version >= 2,
            "node does not support upgrade authority and snapshot v2"
        );
        ensure!(
            !self.binary_version.is_empty() && self.binary_version.len() <= 128,
            "invalid binary version report"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Phase {
    Idle,
    RollingNodes,
    ReadyToFinalize,
    Finalized,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecordV1 {
    pub version: u16,
    pub revision: u64,
    pub phase: Phase,
    pub cluster_version: u64,
    pub session: Uuid,
    pub membership: StoredMembership<u64, BasicNode>,
    pub reports: BTreeMap<u64, CapabilityV1>,
}
impl Default for RecordV1 {
    fn default() -> Self {
        Self {
            version: 1,
            revision: 0,
            phase: Phase::Idle,
            cluster_version: 1,
            session: Uuid::nil(),
            membership: StoredMembership::default(),
            reports: BTreeMap::new(),
        }
    }
}
impl RecordV1 {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.version == 1 && (1..=MAX_CLUSTER_VERSION).contains(&self.cluster_version),
            "unsupported upgrade authority version"
        );
        let members = members(&self.membership)?;
        ensure!(
            self.reports.len() <= members.len(),
            "unknown upgrade reports"
        );
        for (id, report) in &self.reports {
            ensure!(members.contains_key(id), "unknown upgrade member");
            report.validate(*id, self.session)?;
        }
        if self.phase == Phase::Idle {
            ensure!(
                self.cluster_version == 1
                    && members.is_empty()
                    && self.reports.is_empty()
                    && self.session.is_nil(),
                "invalid idle authority"
            );
        } else {
            ensure!(
                !members.is_empty() && !self.session.is_nil(),
                "active authority has no membership/session"
            );
        }
        if self.phase == Phase::Finalized {
            ensure!(
                self.reports.values().all(|r| r.ready_for_finalize),
                "finalized authority lacks preflight evidence"
            );
        }
        if matches!(self.phase, Phase::ReadyToFinalize | Phase::Finalized) {
            ensure!(
                !members.is_empty() && self.reports.len() == members.len(),
                "incomplete upgrade reports"
            );
        }
        // An in-flight upgrade keeps the previously finalized level, so only
        // Finalized implies a level above 1; Idle is pinned to level 1 above.
        ensure!(
            self.phase != Phase::Finalized || self.cluster_version >= 2,
            "inconsistent finalized version"
        );
        Ok(())
    }
}

pub fn members(membership: &StoredMembership<u64, BasicNode>) -> Result<BTreeMap<u64, String>> {
    let result: BTreeMap<_, _> = membership
        .membership()
        .nodes()
        .map(|(id, node)| (*id, node.addr.clone()))
        .collect();
    ensure!(
        result.len() <= MAX_MEMBERS && result.values().all(|a| !a.is_empty() && a.len() <= 512),
        "invalid or excessive upgrade membership"
    );
    Ok(result)
}
pub fn decode(bytes: &[u8]) -> Result<RecordV1> {
    ensure!(
        bytes.len() <= 256 * 1024,
        "upgrade authority record too large"
    );
    let record: RecordV1 = serde_json::from_slice(bytes)?;
    record.validate()?;
    Ok(record)
}
pub fn read(kv: &dyn KvEngine) -> Result<RecordV1> {
    kv.get(KEY, u64::MAX)?
        .map(|b| decode(&b))
        .transpose()
        .map(|r| r.unwrap_or_default())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OperationV1 {
    Start,
    Refresh,
    Finalize,
    Rollback,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommandV1 {
    pub expected_revision: u64,
    pub membership: StoredMembership<u64, BasicNode>,
    pub session: Uuid,
    pub operation: OperationV1,
    /// Reports are collected directly by the leader over authenticated transport.
    /// Every fresh operation challenges all nodes using a new session nonce.
    pub reports: Vec<CapabilityV1>,
    /// Explicit new target for pre-finalization peer fencing. Levels 2–4 keep
    /// emitting the historical command representation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_level: Option<u64>,
}

fn transition(
    old: &RecordV1,
    cmd: &CommandV1,
    current: &StoredMembership<u64, BasicNode>,
    index: u64,
) -> Result<RecordV1> {
    ensure!(
        old.revision == cmd.expected_revision,
        "stale upgrade revision; refresh status"
    );
    ensure!(
        &cmd.membership == current,
        "membership changed during upgrade probe"
    );
    ensure!(
        current.membership().get_joint_config().len() == 1,
        "upgrade requires stable membership"
    );
    let roster = members(current)?;
    ensure!(!roster.is_empty(), "upgrade requires membership");
    if matches!(cmd.operation, OperationV1::Rollback) {
        ensure!(
            // Keep historical level-2/3 apply semantics byte-identical while
            // old readers may still lead. The current service refuses these
            // unsafe later rollbacks before they enter consensus. Rolling
            // from level 4 means target 5, whose all-reader fence authorizes
            // the stronger apply rule on every replica.
            old.cluster_version < WRITE_BATCH_LEVEL && old.phase != Phase::Finalized,
            "upgrade finalized; rollback is closed and membership is frozen"
        );
        return Ok(RecordV1 {
            revision: index,
            ..RecordV1::default()
        });
    }
    // A finalized authority may begin the next sequential upgrade: only Start
    // reopens it, under a fresh session/revision, and only while a higher
    // cluster-compatibility level exists. Refresh/Finalize/Rollback stay closed.
    if old.phase == Phase::Finalized {
        ensure!(
            matches!(cmd.operation, OperationV1::Start),
            "upgrade finalized; rollback is closed and membership is frozen"
        );
        ensure!(
            old.cluster_version < MAX_CLUSTER_VERSION,
            "cluster is already at the highest compatibility level"
        );
    }
    // Levels activate sequentially: an in-flight upgrade keeps its base level,
    // so the level a Start/Finalize targets is always the next one.
    let target_level = old.cluster_version + 1;
    ensure!(
        target_level <= MAX_CLUSTER_VERSION,
        "unsupported upgrade target"
    );
    ensure!(
        cmd.target_level == (target_level >= TXN_AUTHORITY_LEVEL).then_some(target_level),
        "upgrade command target does not match the next compatibility level"
    );
    ensure!(
        !cmd.session.is_nil() && cmd.session != old.session,
        "stale capability challenge"
    );
    ensure!(
        cmd.reports.len() == roster.len(),
        "every voter and learner must report"
    );
    let mut reports = BTreeMap::new();
    for report in &cmd.reports {
        ensure!(
            roster.contains_key(&report.node_id),
            "unknown capability node"
        );
        report.validate(report.node_id, cmd.session)?;
        // Mirror the snapshot-v2 reader gate: at every step toward level 3,
        // every voter and learner must already run a binary that reports the
        // migration capability, so no member fails closed on the new record.
        if target_level >= MIGRATION_LEVEL {
            ensure!(
                report.migration_version.unwrap_or(0) >= MIGRATION_VERSION,
                "migration-v3 requires a migration version 4 report from every voter and learner"
            );
        }
        if target_level >= WRITE_BATCH_LEVEL {
            ensure!(
                report.write_batch_version.unwrap_or(0) >= WRITE_BATCH_VERSION,
                "write-batching-v4 requires a write batch version 4 report from every voter and learner"
            );
        }
        require_reader_for_level(report, target_level)?;
        if target_level == TRANSACTIONAL_DDL_LEVEL && matches!(cmd.operation, OperationV1::Finalize)
        {
            ensure!(
                report.catalog_transition_applied,
                "transactional DDL finalization requires the durable transition on every voter and learner"
            );
        }
        // R6a readers discard these optional fields. Keep the immutable base
        // authority identical across both readers; admission has its own ledger.
        let mut report = report.clone();
        report.catalog_transition_applied = false;
        report.admission_version = 0;
        report.migration_version = None;
        report.write_batch_version = None;
        report.txn_authority_version = None;
        ensure!(
            reports.insert(report.node_id, report).is_none(),
            "duplicate capability report"
        );
    }
    if matches!(cmd.operation, OperationV1::Start | OperationV1::Finalize) {
        ensure!(
            reports.values().all(|r| r.ready_for_finalize),
            "upgrade preflight requires drained intents/2PC decisions and reconciled migration records on every node"
        );
    }
    let phase = match cmd.operation {
        OperationV1::Start => {
            ensure!(
                matches!(old.phase, Phase::Idle | Phase::Finalized),
                "upgrade already active"
            );
            Phase::RollingNodes
        }
        OperationV1::Refresh => {
            ensure!(
                matches!(old.phase, Phase::RollingNodes | Phase::ReadyToFinalize),
                "no active upgrade"
            );
            ensure!(
                &old.membership == current,
                "upgrade membership changed; roll back and restart"
            );
            Phase::ReadyToFinalize
        }
        OperationV1::Finalize => {
            ensure!(
                old.phase == Phase::ReadyToFinalize,
                "upgrade is not ready to finalize"
            );
            ensure!(
                &old.membership == current,
                "upgrade membership changed; roll back and restart"
            );
            Phase::Finalized
        }
        OperationV1::Rollback => unreachable!(),
    };
    Ok(RecordV1 {
        version: 1,
        revision: index,
        cluster_version: if phase == Phase::Finalized {
            target_level
        } else {
            old.cluster_version
        },
        phase,
        membership: current.clone(),
        reports,
        session: cmd.session,
    })
}

#[cfg(test)]
pub(crate) fn apply(
    kv: &dyn KvEngine,
    sm: &StateMachine,
    cmd: &CommandV1,
    index: u64,
) -> Result<ShardResponse> {
    apply_entry(kv, sm, cmd, index, &mut Default::default())
}

pub(crate) fn apply_entry(
    kv: &dyn KvEngine,
    sm: &StateMachine,
    cmd: &CommandV1,
    index: u64,
    progress: &mut crate::ApplyProgress<'_>,
) -> Result<ShardResponse> {
    ensure!(
        sm.meta_store.is_some(),
        "upgrade authority belongs to the meta group"
    );
    let mut identity = KEY.to_vec();
    identity.extend_from_slice(&index.to_be_bytes());
    let txn = TxnId(Uuid::new_v5(&Uuid::NAMESPACE_OID, &identity));
    kv.abort(txn)?;
    let old = read(kv)?;
    // Storage may have committed before the separate applied pointer persisted.
    if old.revision >= index {
        return Ok(ShardResponse {
            success: true,
            error: None,
        });
    }
    if cmd.target_level == Some(TRANSACTIONAL_DDL_LEVEL)
        && matches!(cmd.operation, OperationV1::Finalize)
        && !crate::txn_authority::catalog_writers_drained(kv)?
    {
        return Ok(ShardResponse {
            success: false,
            error: Some(
                "transactional DDL finalization requires all earlier writers to finish and resolve"
                    .into(),
            ),
        });
    }
    if matches!(cmd.operation, OperationV1::Start | OperationV1::Rollback) {
        let ledger = admission::read(kv)?;
        let rejection = match &cmd.operation {
            OperationV1::Start if ledger.as_ref().is_some_and(|r| r.pending.is_some()) => {
                Some("cannot start upgrade while member admission is pending")
            }
            OperationV1::Rollback if ledger.is_some() => {
                Some("cannot rollback upgrade while an admission ledger exists")
            }
            _ => None,
        };
        if let Some(error) = rejection {
            return Ok(ShardResponse {
                success: false,
                error: Some(error.into()),
            });
        }
    }
    let next = match transition(&old, cmd, &sm.last_membership, index) {
        Ok(next) => next,
        Err(error) => {
            return Ok(ShardResponse {
                success: false,
                error: Some(error.to_string()),
            });
        }
    };
    kv.write_intent(
        txn,
        Bytes::from_static(KEY),
        Bytes::from(serde_json::to_vec(&next)?),
    )?;
    progress.commit(kv, txn, index)?;
    tracing::info!(revision=index, phase=?next.phase, cluster_version=next.cluster_version, "upgrade authority committed");
    Ok(ShardResponse {
        success: true,
        error: None,
    })
}

/// Reads the replicated authority directly; no stale in-memory projection.
pub struct DurableSnapshotCompatibility(pub Arc<dyn KvEngine>);
impl SnapshotCompatibility for DurableSnapshotCompatibility {
    fn finalized_cluster_version(&self) -> Result<u64> {
        Ok(read(self.0.as_ref())?.cluster_version)
    }
    fn member_snapshot_versions(&self) -> Result<BTreeMap<u64, u16>> {
        let authority = read(self.0.as_ref())?;
        let ledger = admission::read(self.0.as_ref())?;
        admission::approved(&authority, ledger.as_ref())?;
        let mut versions: BTreeMap<_, _> = authority
            .reports
            .into_iter()
            .map(|(id, r)| (id, r.snapshot_version))
            .collect();
        if let Some(ledger) = ledger {
            versions.extend(
                ledger
                    .admitted
                    .into_iter()
                    .map(|(id, m)| (id, m.report.snapshot_version)),
            );
        }
        Ok(versions)
    }
}

pub(crate) fn validate_snapshot(
    kv: &dyn KvEngine,
    bytes: &[u8],
    meta: Option<&NodusSnapshotMeta>,
) -> Result<()> {
    let next = decode(bytes)?;
    let old = read(kv)?;
    ensure!(
        next.revision >= old.revision && next.cluster_version >= old.cluster_version,
        "snapshot rolls back upgrade authority"
    );
    if old.phase == Phase::Finalized || next.revision == old.revision {
        ensure!(next == old, "snapshot changes immutable upgrade authority");
    }
    if let Some(meta) = meta {
        ensure!(
            meta.last_log_id.is_some_and(|l| l.index >= next.revision),
            "upgrade revision exceeds snapshot applied pointer"
        );
    }
    Ok(())
}

/// A preflight observation, collected at each source and carried in the replicated
/// command. Never inspect node-local shard state to decide Raft apply outcomes.
pub fn preflight(kv: &dyn KvEngine) -> Result<bool> {
    let migration = kv
        .scan(
            nodus_storage_api::KeyRange {
                start: Bytes::from_static(b"\x01migration/"),
                end: Bytes::from_static(b"\x01migration0"),
            },
            u64::MAX,
        )?
        .next()
        .transpose()?;
    let scope = nodus_storage_api::SnapshotScope {
        exclude_raft: true,
        ..Default::default()
    };
    let pending = kv.snapshot_rows(&scope)?.iter().any(|row| {
        let key = if row.key.starts_with(b"shard-") {
            row.key
                .iter()
                .position(|b| *b == 0)
                .map_or(row.key.as_ref(), |i| &row.key[i + 1..])
        } else {
            row.key.as_ref()
        };
        scope.owns(key) && row.versions.iter().any(|v| v.is_intent)
    });
    let decision = kv
        .scan(
            nodus_storage_api::KeyRange {
                start: Bytes::from_static(b"\0txn2pc\0"),
                end: Bytes::from_static(b"\0txn2pc\x01"),
            },
            u64::MAX,
        )?
        .next()
        .transpose()?;
    Ok(!pending && migration.is_none() && decision.is_none())
}

#[cfg(test)]
mod tests;
