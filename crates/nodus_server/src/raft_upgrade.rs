//! Leader-only upgrade service; status uses ReadIndex and every mutation reads
//! durable authority. Client-supplied names never count as capability evidence.
mod admission;

use crate::multi_raft::{META_SHARD, MultiRaftManager};
use anyhow::{Result, ensure};
use nodus_raftstore::{
    ShardCommand,
    network::RaftTransport,
    upgrade::{self, CommandV1, OperationV1, Phase},
};
use nodus_storage_api::KvEngine;
use std::sync::Arc;

pub struct RaftUpgradeCoordinator {
    pub kv: Arc<dyn KvEngine>,
    pub manager: Arc<MultiRaftManager>,
    pub transport: RaftTransport,
    /// Shared with meta membership admission, across the probe/commit interval.
    pub membership_lock: Arc<tokio::sync::Mutex<()>>,
}
impl RaftUpgradeCoordinator {
    async fn leader(&self) -> Result<nodus_raftstore::server::NodusRaft> {
        let raft = self
            .manager
            .get(META_SHARD)
            .await
            .ok_or_else(|| anyhow::anyhow!("meta group unavailable"))?;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            raft.ensure_linearizable(),
        )
        .await??;
        Ok(raft)
    }
    pub async fn get_state(&self) -> Result<serde_json::Value> {
        self.leader().await?;
        let record = upgrade::read(self.kv.as_ref())?;
        let mut value = serde_json::to_value(&record)?;
        value["target_version"] = if record.phase == Phase::Idle
            || record.cluster_version >= upgrade::MAX_CLUSTER_VERSION
        {
            serde_json::Value::Null
        } else if record.cluster_version >= upgrade::PLACEMENT_LEVEL {
            upgrade::READ_FENCE_TARGET.into()
        } else if record.cluster_version >= upgrade::TRANSACTIONAL_DDL_LEVEL {
            upgrade::PLACEMENT_TARGET.into()
        } else if record.cluster_version >= upgrade::TXN_AUTHORITY_LEVEL {
            upgrade::TRANSACTIONAL_DDL_TARGET.into()
        } else if record.cluster_version >= 4 {
            upgrade::TXN_AUTHORITY_TARGET.into()
        } else if record.cluster_version >= 3 {
            upgrade::WRITE_BATCH_TARGET.into()
        } else if record.cluster_version >= 2 {
            upgrade::MIGRATION_TARGET.into()
        } else {
            upgrade::TARGET.into()
        };
        value["feature_gates"] = serde_json::json!({
            "read_fence": record.cluster_version >= upgrade::READ_FENCE_LEVEL,
            "placement_cas": record.cluster_version >= upgrade::PLACEMENT_LEVEL,
            "mvcc_snapshots": record.cluster_version >= 2,
            "migration_v3": record.cluster_version >= 3,
            "write_batching": record.cluster_version >= 4,
            "transactional_ddl": record.cluster_version >= upgrade::TRANSACTIONAL_DDL_LEVEL,
            "transaction_authority": record.cluster_version >= upgrade::TXN_AUTHORITY_LEVEL,
        });
        value["member_admission"] =
            serde_json::to_value(upgrade::admission::read(self.kv.as_ref())?)?;
        Ok(value)
    }
    pub fn check_membership_change(&self) -> Result<()> {
        ensure!(
            upgrade::read(self.kv.as_ref())?.phase == Phase::Idle,
            "unverified membership changes require Idle; use verified admission after finalization"
        );
        Ok(())
    }
    pub async fn start_upgrade(&self, target: String) -> Result<()> {
        let record = upgrade::read(self.kv.as_ref())?;
        let expected = match record.cluster_version {
            1 => upgrade::TARGET,
            2 => upgrade::MIGRATION_TARGET,
            3 => upgrade::WRITE_BATCH_TARGET,
            4 => upgrade::TXN_AUTHORITY_TARGET,
            5 => upgrade::TRANSACTIONAL_DDL_TARGET,
            6 => upgrade::PLACEMENT_TARGET,
            7 => upgrade::READ_FENCE_TARGET,
            _ => "",
        };
        ensure!(
            !expected.is_empty(),
            "cluster is already at the highest compatibility level"
        );
        ensure!(
            target == expected,
            "supported target is {expected}; binary versions are reported by nodes"
        );
        self.execute(OperationV1::Start, None).await
    }
    pub async fn report_node_upgraded(&self, node: &str) -> Result<()> {
        let node = node
            .parse::<u64>()
            .map_err(|_| anyhow::anyhow!("node must be a numeric Raft member ID"))?;
        self.execute(OperationV1::Refresh, Some(node)).await
    }
    pub async fn finalize_upgrade(&self) -> Result<()> {
        self.execute(OperationV1::Finalize, None).await
    }
    pub async fn rollback(&self) -> Result<()> {
        self.execute(OperationV1::Rollback, None).await
    }

    async fn execute(&self, operation: OperationV1, requested: Option<u64>) -> Result<()> {
        // Bound lock acquisition, probes and consensus waits as one operation.
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            self.execute_inner(operation, requested),
        )
        .await?
    }
    async fn execute_inner(&self, operation: OperationV1, requested: Option<u64>) -> Result<()> {
        let _guard = self.membership_lock.lock().await;
        let raft = self.leader().await?;
        let machine = self.manager.machine(META_SHARD).await?;
        let membership = machine.read().await.last_membership.clone();
        let roster = upgrade::members(&membership)?;
        ensure!(
            requested.is_none_or(|id| roster.contains_key(&id)),
            "unknown upgrade node"
        );
        let old = upgrade::read(self.kv.as_ref())?;
        ensure!(
            !matches!(operation, OperationV1::Rollback) || old.cluster_version == 1,
            "upgrade finalized; rollback across a finalized compatibility level is closed"
        );
        let session = uuid::Uuid::new_v4();
        let mut reports = Vec::new();
        if !matches!(operation, OperationV1::Rollback) {
            for (id, addr) in &roster {
                let report = if *id == self.manager.node_id() {
                    let mut report = upgrade::CapabilityV1::local(*id, session);
                    if self.transport.scheme() != "https" {
                        report.txn_authority_version = None;
                    }
                    self.manager.check_ddl_preflight(&mut report);
                    let kv = self.kv.clone();
                    report.ready_for_finalize =
                        tokio::task::spawn_blocking(move || upgrade::preflight(kv.as_ref()))
                            .await??;
                    report
                } else {
                    self.transport
                        .probe_with_catalog_barrier(
                            *id,
                            addr,
                            session,
                            true,
                            old.cluster_version == upgrade::TXN_AUTHORITY_LEVEL,
                        )
                        .await?
                };
                // Fail before proposing. A target-level log entry cannot be
                // replicated to an older reader, even if apply would reject it.
                if old.cluster_version >= upgrade::TRANSACTIONAL_DDL_LEVEL {
                    upgrade::require_reader_for_level(&report, old.cluster_version + 1)?;
                }
                // Preserve the established authority command representation.
                let mut report = report;
                report.admission_version = 0;
                reports.push(report);
            }
        }
        let cmd = CommandV1 {
            expected_revision: old.revision,
            membership,
            session,
            operation,
            reports,
            target_level: (old.cluster_version + 1 >= upgrade::TXN_AUTHORITY_LEVEL)
                .then_some(old.cluster_version + 1),
        };
        let result = raft
            .client_write(ShardCommand::UpgradeControlV1(cmd))
            .await?
            .data;
        ensure!(
            result.success,
            "{}",
            result.error.unwrap_or_else(|| "upgrade rejected".into())
        );
        Ok(())
    }
}
