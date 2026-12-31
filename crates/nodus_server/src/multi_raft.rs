//! Manages this node's Raft groups: one `shard-meta` group for catalog/RBAC and
//! cluster metadata, plus zero or more data-shard groups that each replicate a
//! disjoint slice of the key space.
//!
//! Phase 1 establishes the *capability* — a node can host the meta group plus
//! independent per-shard groups, each with an isolated KV namespace (so a
//! group's snapshot only contains its own keys). Routing user writes to data
//! groups (deciding which group owns a key) is Phase 2; placement-driven group
//! lifecycle ([`MultiRaftManager::reconcile`]) is Phase 5.

use anyhow::Result;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock, Weak};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use nodus_catalog::{ShardId, TableId};
use nodus_raftstore::NodusRaftStore;
use nodus_raftstore::ShardCommand;
use nodus_raftstore::network::{NodusNetworkFactory, RaftTransport};
use nodus_raftstore::server::{NodusRaft, RaftState};
use nodus_sharding::ShardOrchestrator;
use nodus_storage_api::{
    IntentReplacement, KeyRange, KvEngine, KvPair, KvResult, KvVersion, NamespacedKvEngine,
    Timestamp, TxnId,
};

/// Wraps a group's KV engine so that applying a committed transaction also
/// advances (and durably reserves) this node's transaction clock past the
/// commit timestamp. This keeps commit timestamps monotonic across a leadership
/// change: a follower that applied `commit_ts` will never, once promoted, issue
/// a commit at or below it — even after a restart. All other operations
/// delegate unchanged.
struct ClockAdvancingKvEngine {
    inner: Arc<dyn KvEngine>,
    clock: Arc<dyn nodus_txn::TxnManager>,
}

impl ClockAdvancingKvEngine {
    fn wrap(inner: Arc<dyn KvEngine>, clock: Arc<dyn nodus_txn::TxnManager>) -> Arc<dyn KvEngine> {
        Arc::new(Self { inner, clock })
    }
}

impl KvEngine for ClockAdvancingKvEngine {
    fn atomic_commit_batch(&self) -> bool {
        self.inner.atomic_commit_batch()
    }

    fn own_intent_value(&self, txn: TxnId, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.own_intent_value(txn, key)
    }

    fn scan_limited(
        &self,
        range: KeyRange,
        ts: Timestamp,
        limit: usize,
    ) -> Result<Box<dyn Iterator<Item = Result<KvPair>> + Send>> {
        self.inner.scan_limited(range, ts, limit)
    }
    fn recovery_generation(
        &self,
    ) -> Result<Option<nodus_storage_api::recovery::RecoveryGeneration>> {
        self.inner.recovery_generation()
    }

    fn snapshot_rows(
        &self,
        scope: &nodus_storage_api::SnapshotScope,
    ) -> Result<Vec<nodus_storage_api::SnapshotRow>> {
        self.inner.snapshot_rows(scope)
    }
    fn replace_snapshot(
        &self,
        scope: &nodus_storage_api::SnapshotScope,
        rows: Vec<nodus_storage_api::SnapshotRow>,
        pointers: Vec<nodus_storage_api::SnapshotRow>,
    ) -> Result<()> {
        let max_ts = rows
            .iter()
            .flat_map(|r| {
                r.versions
                    .iter()
                    .filter(|v| !v.is_intent)
                    .map(|v| v.version)
            })
            .max()
            .unwrap_or(0);
        // Reserve the clock before replacement, so a crash cannot restore data
        // above the durable clock. Advancing it on a failed install is harmless.
        self.clock.observe_durable(max_ts)?;
        self.inner.replace_snapshot(scope, rows, pointers)
    }
    fn key_has_intent(&self, key: &[u8]) -> Result<bool> {
        self.inner.key_has_intent(key)
    }

    fn has_pending_intents(&self, prefix: &[u8]) -> Result<bool> {
        self.inner.has_pending_intents(prefix)
    }
    fn pending_intents(&self, prefix: &[u8]) -> Result<Vec<nodus_storage_api::PendingIntents>> {
        self.inner.pending_intents(prefix)
    }
    fn abort_physical(&self, txn_id: TxnId) -> KvResult<()> {
        self.inner.abort_physical(txn_id)
    }

    fn get(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<Bytes>> {
        self.inner.get(key, read_ts)
    }
    fn scan(
        &self,
        range: KeyRange,
        read_ts: Timestamp,
    ) -> Result<Box<dyn Iterator<Item = Result<KvPair>> + Send>> {
        self.inner.scan(range, read_ts)
    }
    fn scan_versions(
        &self,
        range: KeyRange,
        since_ts: Timestamp,
        read_ts: Timestamp,
    ) -> Result<Box<dyn Iterator<Item = Result<KvVersion>> + Send>> {
        self.inner.scan_versions(range, since_ts, read_ts)
    }
    fn write_intent(&self, txn_id: TxnId, key: Bytes, value: Bytes) -> KvResult<()> {
        self.inner.write_intent(txn_id, key, value)
    }
    fn delete_intent(&self, txn_id: TxnId, key: Bytes) -> KvResult<()> {
        self.inner.delete_intent(txn_id, key)
    }
    fn write_intent_batch(
        &self,
        txn_id: TxnId,
        ops: Vec<nodus_storage_api::IntentOperation>,
    ) -> KvResult<()> {
        self.inner.write_intent_batch(txn_id, ops)
    }
    fn check_savepoint_repair(&self) -> KvResult<()> {
        self.inner.check_savepoint_repair()
    }

    fn clear_intent_v6(&self, txn: TxnId, key: Bytes) -> KvResult<()> {
        self.inner.clear_intent_v6(txn, key)
    }

    fn replace_intent(
        &self,
        txn_id: TxnId,
        key: Bytes,
        replacement: IntentReplacement,
    ) -> KvResult<()> {
        self.inner.replace_intent(txn_id, key, replacement)
    }
    fn commit(&self, txn_id: TxnId, commit_ts: Timestamp) -> KvResult<()> {
        self.inner.commit(txn_id, commit_ts)?;
        // The data commit is already durable, so a watermark-persist failure must
        // not fail it — but it is a real durability hazard (a restart/leadership
        // change could then issue a commit_ts at or below this applied version),
        // so surface it at ERROR rather than swallowing it. The next issued
        // timestamp re-reserves on this node, recovering the watermark.
        if let Err(e) = self.clock.observe_durable(commit_ts) {
            tracing::error!(
                "clock watermark persist failed for applied commit {commit_ts}: {e}; \
                 commit_ts could regress after a restart until the next reservation"
            );
        }
        Ok(())
    }
    fn commit_batch(&self, commits: Vec<(TxnId, Timestamp)>) -> KvResult<()> {
        self.inner.commit_batch(commits.clone())?;
        for (_, commit_ts) in commits {
            if let Err(e) = self.clock.observe_durable(commit_ts) {
                tracing::error!(
                    "clock watermark persist failed for applied commit {commit_ts}: {e}; \
                     commit_ts could regress after a restart until the next reservation"
                );
            }
        }
        Ok(())
    }
    fn abort(&self, txn_id: TxnId) -> KvResult<()> {
        self.inner.abort(txn_id)
    }
    fn pending_intent_keys(&self, txn_id: TxnId) -> Vec<bytes::Bytes> {
        self.inner.pending_intent_keys(txn_id)
    }
    fn garbage_collect(&self, watermark: Timestamp) -> Result<usize> {
        self.inner.garbage_collect(watermark)
    }
    fn flush(&self) -> Result<()> {
        self.inner.flush()
    }
}

/// Identifier of the metadata group that owns catalog, RBAC, and cluster state.
pub const META_SHARD: &str = "shard-meta";

struct GroupMachine {
    state: Arc<tokio::sync::RwLock<nodus_raftstore::StateMachine>>,
    closed: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + Sync>>,
}

type GroupMachines = HashMap<String, GroupMachine>;

/// Owns the shared `RaftState` group map and the machinery to spin up new Raft
/// groups on demand. Cheap to clone is not required; it is held behind an `Arc`.
pub struct MultiRaftManager {
    node_id: u64,
    /// This node's Raft advertise address, used when single-node-initializing a
    /// freshly created data group.
    advertise_addr: String,
    config: Arc<openraft::Config>,
    state: RaftState,
    /// One owner may open or reclaim a given durable namespace at a time.
    lifecycle: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
    /// Shared by independent group operations. Shutdown drains them before
    /// stopping every registered core and disallowing subsequent opens.
    stopped: Arc<tokio::sync::RwLock<bool>>,
    /// The node's local KV store; data groups receive namespaced views of it.
    base_kv: Arc<dyn KvEngine>,
    /// Synchronous mirror of the group ids in `state`, so the (synchronous)
    /// KV write/read path can check group membership without awaiting the
    /// async `RaftState` lock. Always updated alongside `state`.
    hosted: Arc<RwLock<HashMap<String, NodusRaft>>>,
    /// Per-group snapshot-deferral tracker handles, captured at group creation
    /// so the metrics loop can report deferral streaks without reaching into
    /// openraft's storage adaptor.
    deferrals: Arc<RwLock<HashMap<String, nodus_raftstore::SnapshotDeferral>>>,
    /// Per-group logical retained-log payload byte gauges.
    log_byte_retention: Arc<RwLock<HashMap<String, nodus_raftstore::RaftLogByteRetention>>>,
    telemetry_observer: nodus_raftstore::RaftTelemetryObserver,
    machines: Arc<tokio::sync::RwLock<GroupMachines>>,
    /// This node's transaction clock; advanced as groups apply committed writes
    /// so timestamps stay monotonic across leadership changes.
    clock: Arc<dyn nodus_txn::TxnManager>,
    /// Outbound Raft RPC transport (plain HTTP, or an mTLS `https` client when
    /// inter-node TLS is enabled). Cloned into each group's network factory.
    transport: RaftTransport,
    /// Data directory; each group's snapshots stream to/from durable files under
    /// `{data_dir}/snapshots/{shard_id}`. `None` (no data dir) falls back to a
    /// temp directory, matching the ephemeral in-memory store.
    data_dir: Option<std::path::PathBuf>,
}

impl MultiRaftManager {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: u64,
        advertise_addr: String,
        config: Arc<openraft::Config>,
        state: RaftState,
        base_kv: Arc<dyn KvEngine>,
        _admin_token: Option<String>,
        clock: Arc<dyn nodus_txn::TxnManager>,
        data_dir: Option<std::path::PathBuf>,
        transport: RaftTransport,
    ) -> Self {
        state.set_node_id(node_id);
        state.set_capability_storage(base_kv.clone());
        state.set_peer_transport(transport.clone());
        // Serve this node's HLC now on every raft-route response, so peers
        // converge their clocks on each RPC instead of only on applied
        // commits/snapshots. (The outbound half — observing peers' headers —
        // rides on the transport's clock observer, installed where the
        // production transport is built.)
        state.set_clock_probe({
            let clock = clock.clone();
            Arc::new(move || clock.clock_now())
        });
        Self {
            node_id,
            advertise_addr,
            config,
            state,
            lifecycle: Mutex::new(HashMap::new()),
            stopped: Arc::new(tokio::sync::RwLock::new(false)),
            base_kv,
            hosted: Default::default(),
            deferrals: Arc::new(RwLock::new(HashMap::new())),
            log_byte_retention: Arc::new(RwLock::new(HashMap::new())),
            telemetry_observer: Arc::new(|_| {}),
            machines: Arc::default(),
            clock,
            data_dir,
            transport,
        }
    }

    pub fn with_telemetry_observer(
        mut self,
        observer: nodus_raftstore::RaftTelemetryObserver,
    ) -> Self {
        self.telemetry_observer = observer;
        self
    }

    pub(crate) async fn machine(
        &self,
        group: &str,
    ) -> Result<Arc<tokio::sync::RwLock<nodus_raftstore::StateMachine>>> {
        self.machines
            .read()
            .await
            .get(group)
            .map(|machine| machine.state.clone())
            .ok_or_else(|| anyhow::anyhow!("raft group '{group}' not found"))
    }

    /// This node's cluster id. It is the value shard placements are keyed by:
    /// `reconcile`, `split_shard`, and `merge_shards` all decide locality by
    /// comparing a placement string against `node_id().to_string()`.
    pub(crate) fn check_ddl_preflight(&self, report: &mut nodus_raftstore::upgrade::CapabilityV1) {
        self.state.check_ddl_preflight(report);
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    /// The outbound peer transport (plain HTTP, or mTLS when `cluster.tls` is
    /// configured). The router uses it for capability-checked forwarding of
    /// migration-protocol commands.
    pub(crate) fn transport(&self) -> nodus_raftstore::network::RaftTransport {
        self.transport.clone()
    }

    /// Wires the raft listener's replica-instantiation route to this manager.
    /// Call once after the manager is shared.
    pub fn install_instantiate_hook(self: &Arc<Self>) {
        let manager = Arc::downgrade(self);
        self.state.set_instantiate_hook(Arc::new(move |group| {
            let manager = manager.clone();
            Box::pin(async move {
                let manager = manager
                    .upgrade()
                    .ok_or_else(|| anyhow::anyhow!("group manager is gone"))?;
                manager.get_or_create_data(&group).await?;
                Ok(())
            })
        }));
    }

    /// The node's local KV store backing every group's state machine. The
    /// migration backend scans source namespaces from it after a read barrier.
    pub(crate) fn base_kv(&self) -> Arc<dyn KvEngine> {
        self.base_kv.clone()
    }

    /// This node's transaction clock.
    pub(crate) fn clock(&self) -> Arc<dyn nodus_txn::TxnManager> {
        self.clock.clone()
    }

    /// Durable directory for `shard_id`'s snapshots, or a unique temp dir when no
    /// data dir is configured (ephemeral / in-memory mode).
    fn group_snapshot_dir(&self, shard_id: &str) -> std::path::PathBuf {
        match &self.data_dir {
            Some(dir) => dir.join("snapshots").join(shard_id),
            None => {
                std::env::temp_dir().join(format!("nodus-snap-{shard_id}-{}", uuid::Uuid::new_v4()))
            }
        }
    }

    /// Returns an existing group's handle, if this node hosts it.
    pub async fn get(&self, shard_id: &str) -> Option<NodusRaft> {
        self.state.rafts.read().await.get(shard_id).cloned()
    }

    /// Synchronously reports whether this node hosts a group for `shard_id`.
    /// Used by the KV write/read path to decide routing without awaiting.
    pub fn hosts(&self, shard_id: &str) -> bool {
        self.hosted.read().unwrap().contains_key(shard_id)
    }

    pub(crate) fn all_cores_running(&self) -> bool {
        let hosted = self.hosted.read().unwrap();
        hosted.contains_key(META_SHARD)
            && hosted
                .values()
                .all(nodus_raftstore::read_barrier::core_running)
    }

    pub(crate) fn group_running(&self, group: &str) -> Option<bool> {
        self.hosted
            .read()
            .unwrap()
            .get(group)
            .map(nodus_raftstore::read_barrier::core_running)
    }

    /// Every group currently hosted on this node (meta + data), for the intent
    /// janitor's per-group ownership attribution.
    pub fn hosted_group_ids(&self) -> Vec<String> {
        self.hosted.read().unwrap().keys().cloned().collect()
    }

    /// Current snapshot-deferral streak per hosted group, for metrics and the
    /// log-growth warning. Groups whose builds succeed report no streak.
    pub fn snapshot_deferrals(&self) -> Vec<(String, nodus_raftstore::DeferralSnapshot)> {
        self.deferrals
            .read()
            .unwrap()
            .iter()
            .filter_map(|(group, tracker)| tracker.current().map(|snap| (group.clone(), snap)))
            .collect()
    }

    /// Retained Raft log entries and serialized JSON payload bytes per hosted
    /// group. Entry count is `last_log_index` minus the purge watermark; bytes
    /// are logical payload sizes, not physical LSM or filesystem usage.
    pub async fn log_retention(&self) -> Vec<(String, u64, u64)> {
        let byte_retention = self.log_byte_retention.read().unwrap().clone();
        let rafts = self.state.rafts.read().await;
        rafts
            .iter()
            .map(|(id, raft)| {
                let watch = raft.metrics();
                let metrics = watch.borrow();
                let last = metrics.last_log_index.unwrap_or(0);
                let purged = metrics.purged.map(|id| id.index).unwrap_or(0);
                let bytes = byte_retention.get(id).map_or(0, |tracker| tracker.get());
                (id.clone(), last.saturating_sub(purged), bytes)
            })
            .collect()
    }

    /// Health of the data-shard groups hosted here: `(total, without_leader)`.
    /// A group with no current leader is unavailable for reads/writes. The meta
    /// group is excluded. Feeds the cluster-overview shard health.
    pub async fn shard_health(&self) -> (u32, u32) {
        let rafts = self.state.rafts.read().await;
        let mut total = 0;
        let mut without_leader = 0;
        for (id, raft) in rafts.iter() {
            if id == META_SHARD {
                continue;
            }
            total += 1;
            if raft.metrics().borrow().current_leader.is_none() {
                without_leader += 1;
            }
        }
        (total, without_leader)
    }

    async fn group_lifecycle(&self, id: &str) -> OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.lifecycle.lock().unwrap();
            if let Some(lock) = locks.get(id).and_then(Weak::upgrade) {
                lock
            } else {
                locks.retain(|_, lock| lock.strong_count() > 0);
                let lock = Arc::new(AsyncMutex::new(()));
                locks.insert(id.to_owned(), Arc::downgrade(&lock));
                lock
            }
        };
        lock.lock_owned().await
    }

    /// Creates the metadata group with full catalog/RBAC/upgrade components.
    /// Membership initialization (single-node bootstrap or join) is driven by
    /// the caller, as today.
    pub async fn create_meta(
        &self,
        kv: Arc<dyn KvEngine>,
        catalog_writer: Arc<dyn nodus_catalog::CatalogWriter>,
        catalog_reader: Arc<dyn nodus_catalog::CatalogReader>,
        meta_store: Arc<dyn nodus_meta::MetaStore>,
    ) -> Result<NodusRaft> {
        let stopped = self.stopped.clone().read_owned().await;
        anyhow::ensure!(!*stopped, "Raft group manager stopped");
        let group = self.group_lifecycle(META_SHARD).await;
        if let Some(raft) = self.get(META_SHARD).await {
            return Ok(raft);
        }
        let kv = ClockAdvancingKvEngine::wrap(kv, self.clock.clone());
        let store = NodusRaftStore::with_components(
            kv,
            catalog_writer,
            catalog_reader,
            meta_store,
            self.group_snapshot_dir(META_SHARD),
        )
        .map_err(|e| anyhow::anyhow!("recover meta group store: {e:#}"))?;
        self.spawn_group(META_SHARD, store, group, stopped).await
    }

    /// Returns the data group for `shard_id`, creating it (backed by a
    /// namespaced view of the node's store) if absent. The new group is inert
    /// until its membership is initialized by the caller.
    pub async fn get_or_create_data(&self, shard_id: &str) -> Result<NodusRaft> {
        anyhow::ensure!(
            shard_id != META_SHARD,
            "meta group requires catalog components"
        );
        let stopped = self.stopped.clone().read_owned().await;
        anyhow::ensure!(!*stopped, "Raft group manager stopped");
        let group = self.group_lifecycle(shard_id).await;
        if let Some(existing) = self.get(shard_id).await {
            return Ok(existing);
        }
        let kv: Arc<dyn KvEngine> =
            Arc::new(NamespacedKvEngine::new(self.base_kv.clone(), shard_id));
        let kv = ClockAdvancingKvEngine::wrap(kv, self.clock.clone());
        let store =
            NodusRaftStore::with_kv_at(kv, self.group_snapshot_dir(shard_id)).map_err(|e| {
                anyhow::anyhow!("recover data group store for shard '{shard_id}': {e:#}")
            })?;
        self.spawn_group(shard_id, store, group, stopped).await
    }

    /// Builds a Raft instance for `store`, registers it under `shard_id`, and
    /// returns the handle. The network factory carries `shard_id` so RPCs are
    /// routed to `/raft/{shard_id}/...` on peers.
    async fn spawn_group(
        &self,
        shard_id: &str,
        store: NodusRaftStore,
        group: OwnedMutexGuard<()>,
        stopped: tokio::sync::OwnedRwLockReadGuard<bool>,
    ) -> Result<NodusRaft> {
        let deferral = store.deferral();
        let log_bytes = store.log_byte_retention();
        let store = store
            .with_snapshot_group(shard_id)
            .with_telemetry_observer(self.telemetry_observer.clone())
            .with_snapshot_compatibility(Arc::new(
                nodus_raftstore::upgrade::DurableSnapshotCompatibility(self.base_kv.clone()),
            ));
        let machine = GroupMachine {
            state: store.state_machine.clone(),
            closed: Box::pin(store.closed()),
        };
        let (log_store, state_machine) = openraft::storage::Adaptor::new(store);
        let network = NodusNetworkFactory::new(shard_id.to_string(), self.transport.clone());
        let id = shard_id.to_owned();
        let node_id = self.node_id;
        let config = self.config.clone();
        let state = self.state.clone();
        let machines = self.machines.clone();
        let hosted = self.hosted.clone();
        let deferrals = self.deferrals.clone();
        let log_byte_retention = self.log_byte_retention.clone();
        // Finish Raft startup and publish its handles together if the
        // requesting RPC disappears while storage recovery is running.
        tokio::spawn(async move {
            let _group = group;
            let _stopped = stopped;
            let raft = NodusRaft::new(node_id, config, network, log_store, state_machine)
                .await
                .map_err(|e| anyhow::anyhow!("raft init for shard '{id}': {e}"))?;
            let mut rafts = state.rafts.write().await;
            let mut machines = machines.write().await;
            deferrals.write().unwrap().insert(id.clone(), deferral);
            log_byte_retention
                .write()
                .unwrap()
                .insert(id.clone(), log_bytes);
            machines.insert(id.clone(), machine);
            hosted.write().unwrap().insert(id.clone(), raft.clone());
            rafts.insert(id, raft.clone());
            Ok(raft)
        })
        .await?
    }

    /// Group id convention for the data shard identified by `shard_id`. Also the
    /// KV namespace prefix, so the routing read/write path and the group's own
    /// state-machine engine agree on where a key lives.
    pub fn data_group_id(shard_id: ShardId) -> String {
        format!("shard-{shard_id}")
    }

    pub(crate) fn completed_migration_sources(&self) -> Result<HashSet<String>> {
        let mut retired = HashSet::new();
        for row in self.base_kv.scan(
            KeyRange {
                start: nodus_raftstore::migration::coordinator::v3::JOURNAL_PREFIX.into(),
                end: b"\x01migration/v3/table0".to_vec().into(),
            },
            u64::MAX,
        )? {
            let record = nodus_raftstore::migration::coordinator::v3::decode(&row?.value)?;
            if record.phase == nodus_raftstore::migration::coordinator::v3::PhaseV3::Done {
                retired.extend(
                    record
                        .plan
                        .migration
                        .sources
                        .into_iter()
                        .filter(|source| source != META_SHARD),
                );
            }
        }
        Ok(retired)
    }

    /// Brings this node's hosted groups into line with `placements`
    /// (`ShardId -> node id`): every shard placed on this node is formed as a
    /// data group replicated across all current cluster members, with this node
    /// as the primary (see [`Self::form_replicated`]). Idempotent and
    /// convergent — re-running folds in nodes that joined after a group formed
    /// and re-instantiates replicas on restarted peers. Returns the number of
    /// groups newly created on this node.
    ///
    /// Called at startup (to re-host assigned shards after a restart), after
    /// placement-changing admin operations, and periodically by the reconcile
    /// loop. Sources from completed migration journals are removed on every
    /// member; sources still needed by an active migration remain hosted.
    pub async fn reconcile(&self, placements: &HashMap<ShardId, String>) -> Result<usize> {
        for group in self.completed_migration_sources()? {
            self.remove_group(&group).await?;
        }
        let mine = self.node_id.to_string();
        let mut created = 0;
        let mut owned: HashSet<String> = HashSet::new();
        for (shard_id, node) in placements {
            if *node != mine {
                continue;
            }
            let group_id = Self::data_group_id(*shard_id);
            owned.insert(group_id.clone());
            let newly = !self.hosts(&group_id);
            if let Err(e) = self.form_replicated(&group_id).await {
                tracing::warn!("forming data group {group_id} failed: {e}");
                continue;
            }
            if newly {
                created += 1;
            }
        }

        // Leadership-aware pass: for any data group this node currently *leads*
        // but does not own (it failed over here from its original primary), keep
        // its replica set in sync with the cluster. Without this, a group whose
        // owner is gone would never fold in a node that joined or restarted
        // afterwards. A no-op in steady state, where a node only leads groups it
        // owns.
        let led: Vec<(String, NodusRaft)> = {
            let rafts = self.state.rafts.read().await;
            rafts
                .iter()
                .filter(|(id, _)| id.as_str() != META_SHARD && !owned.contains(id.as_str()))
                .filter(|(_, raft)| raft.metrics().borrow().current_leader == Some(self.node_id))
                .map(|(id, raft)| (id.clone(), raft.clone()))
                .collect()
        };
        for (group_id, raft) in led {
            if let Err(e) = self.ensure_group_membership(&group_id, &raft).await {
                tracing::warn!("ensuring membership for led group {group_id} failed: {e}");
            }
        }
        Ok(created)
    }

    /// Single-node bootstrap so a freshly created group can immediately accept
    /// writes and lead, mirroring how the meta group is initialized. Cross-node
    /// voters are then folded in by [`Self::form_replicated`].
    async fn init_single(&self, raft: &NodusRaft) {
        let mut members = BTreeMap::new();
        members.insert(self.node_id, openraft::BasicNode::new(&self.advertise_addr));
        let _ = raft.initialize(members).await;
    }

    /// The current cluster membership (`node id -> raft advertise/HTTP address`),
    /// read from the meta group's Raft membership — the authoritative roster of
    /// nodes and where to reach them. Empty if the meta group isn't hosted here.
    pub async fn cluster_members(&self) -> BTreeMap<u64, String> {
        let Some(meta) = self.get(META_SHARD).await else {
            return BTreeMap::new();
        };
        let metrics = meta.metrics().borrow().clone();
        metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, node)| (*id, node.addr.clone()))
            .collect()
    }

    /// Polls until this node is the leader of `raft` (so membership changes are
    /// accepted) or a short deadline passes. Returns whether leadership settled.
    async fn await_leadership(&self, raft: &NodusRaft) -> bool {
        for _ in 0..30 {
            if raft.metrics().borrow().current_leader == Some(self.node_id) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        false
    }

    /// Asks the peer at `addr` to instantiate a local replica of `group_id` so it
    /// can receive the group's log. Idempotent on the peer side (re-instantiating
    /// reloads durable Raft state). Goes over the peer transport — plain HTTP to
    /// the shared listener, or mTLS to the dedicated raft listener.
    async fn instantiate_remote(&self, addr: &str, group_id: &str) -> Result<()> {
        self.transport.instantiate_replica(addr, group_id).await
    }

    /// Forms `group_id` as a Raft group replicated across all current cluster
    /// members, with this node as the primary. Bootstraps the group single-node
    /// (so this node leads), then — for every other member — instantiates a
    /// replica there and folds it in as a voter. Idempotent and convergent:
    /// re-running re-instantiates restarted replicas and adds members that
    /// joined the cluster after the group first formed.
    ///
    /// Membership changes require leadership, so if this node isn't (yet) the
    /// group's leader the call returns without changing membership and a later
    /// reconcile pass retries.
    pub async fn form_replicated(&self, group_id: &str) -> Result<()> {
        let raft = self.get_or_create_data(group_id).await?;

        // Bootstrap as a single-node leader the first time we host the group; a
        // group that already carries voters (this node restarted, or a prior
        // pass formed it) is left as-is.
        let initialized = raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .next()
            .is_some();
        if !initialized {
            self.init_single(&raft).await;
        }

        // Only the leader may drive membership; back off if leadership hasn't
        // settled and let a later pass converge.
        if !self.await_leadership(&raft).await {
            return Ok(());
        }
        self.ensure_group_membership(group_id, &raft).await
    }

    /// Leader-only: brings `group_id`'s voter set up to the full cluster
    /// membership — instantiating a replica on every other member and folding it
    /// in. A no-op unless this node currently leads the group, so it is safe to
    /// call on any hosted group. Idempotent and convergent: re-instantiates
    /// restarted replicas and adds members that joined after the group formed.
    /// This is what makes membership self-healing regardless of *which* node
    /// leads the group (see the leadership-aware pass in [`Self::reconcile`]).
    ///
    /// Convergence runs in both directions: voters that are no longer in the
    /// cluster roster (removed through `POST /api/v1/cluster/remove`, which
    /// shrinks the meta group first) are dropped from the voter set, so a dead
    /// node's slots are reclaimed cluster-wide instead of only on the node that
    /// served the removal request. Removed voters are not retained as learners,
    /// so nothing here can fold them back in.
    async fn ensure_group_membership(&self, group_id: &str, raft: &NodusRaft) -> Result<()> {
        let metrics = raft.metrics();
        let (is_leader, current): (bool, BTreeSet<u64>) = {
            let m = metrics.borrow();
            (
                m.current_leader == Some(self.node_id),
                m.membership_config.membership().voter_ids().collect(),
            )
        };
        if !is_leader {
            return Ok(());
        }

        // A data-only/bootstrap manager has no peers to reconcile. Durable
        // upgrade policy must never use that bootstrap fallback.
        if self.get(META_SHARD).await.is_none() {
            anyhow::ensure!(
                nodus_raftstore::upgrade::read(self.base_kv.as_ref())?.phase
                    == nodus_raftstore::upgrade::Phase::Idle
                    && nodus_raftstore::upgrade::admission::read(self.base_kv.as_ref())?.is_none(),
                "upgrade-controlled reconciliation requires the meta group"
            );
            return Ok(());
        }
        // Hold the apply read lock while reading membership and its durable
        // authority, so reconciliation never mixes observations across apply.
        let machine = self.machine(META_SHARD).await?;
        let meta = machine.read().await;
        let members = nodus_raftstore::upgrade::members(&meta.last_membership)?;
        let authority = nodus_raftstore::upgrade::read(self.base_kv.as_ref())?;
        if authority.phase == nodus_raftstore::upgrade::Phase::Finalized {
            let ledger = nodus_raftstore::upgrade::admission::read(self.base_kv.as_ref())?;
            nodus_raftstore::upgrade::admission::approved(&authority, ledger.as_ref())?;
            if let Some(record) = ledger.as_ref().filter(|r| r.pending.is_some()) {
                nodus_raftstore::upgrade::admission::validate_progress(
                    record,
                    &meta.last_membership,
                )?;
            } else {
                nodus_raftstore::upgrade::admission::validate_stable(
                    &authority,
                    ledger.as_ref(),
                    &meta.last_membership,
                )?;
            }
        } else if authority.phase != nodus_raftstore::upgrade::Phase::Idle {
            anyhow::ensure!(
                members == nodus_raftstore::upgrade::members(&authority.membership)?,
                "cluster membership differs from frozen upgrade roster"
            );
        }
        drop(meta);
        let roster_ids: BTreeSet<u64> = members.keys().copied().collect();
        // Start from the voters that are still legitimate roster members; a
        // voter outside the roster was expelled from the cluster and loses its
        // slot here (this is the convergent half of node removal).
        let mut target: BTreeSet<u64> = current.intersection(&roster_ids).copied().collect();
        for (id, addr) in &members {
            if *id == self.node_id {
                continue;
            }
            // Ensure the peer hosts a (possibly freshly recreated) replica so it
            // can receive the log; idempotent on the peer side.
            if let Err(e) = self.instantiate_remote(addr, group_id).await {
                tracing::warn!("replica of {group_id} on node {id} unavailable: {e}");
                continue;
            }
            if !current.contains(id) {
                let node = openraft::BasicNode::new(addr);
                if let Err(e) = raft.add_learner(*id, node, true).await {
                    tracing::warn!("add_learner {id} for {group_id} failed: {e}");
                    continue;
                }
            }
            target.insert(*id);
        }
        if target != current {
            // `retain = false`: expelled voters must not linger as learners, or
            // the roster (which includes learners) would still list them and
            // this pass would fold them straight back in.
            raft.change_membership(target, false)
                .await
                .map_err(|e| anyhow::anyhow!("change_membership for {group_id}: {e}"))?;
        }
        // Purge learners that are no longer in the roster: `retain = false`
        // above only drops removed *voters*, and a learner slot pointing at a
        // dead node means pointless replication attempts forever.
        let stale_learners: BTreeSet<u64> = {
            let m = raft.metrics().borrow().clone();
            m.membership_config
                .membership()
                .nodes()
                .map(|(id, _)| *id)
                .filter(|id| !roster_ids.contains(id))
                .collect::<BTreeSet<_>>()
                .difference(&m.membership_config.membership().voter_ids().collect())
                .copied()
                .collect()
        };
        if !stale_learners.is_empty() {
            raft.change_membership(openraft::ChangeMembers::RemoveNodes(stale_learners), false)
                .await
                .map_err(|e| anyhow::anyhow!("removing stale learners for {group_id}: {e}"))?;
        }
        Ok(())
    }

    /// Shuts down every Raft group on this node and clears the group map. Called
    /// on server shutdown so a stopped node stops participating in consensus
    /// (otherwise it keeps heartbeating to peers and they never re-elect).
    pub async fn shutdown_all(&self) {
        let mut stopped = self.stopped.write().await;
        *stopped = true;
        let groups: Vec<NodusRaft> = self
            .state
            .rafts
            .write()
            .await
            .drain()
            .map(|(_, r)| r)
            .collect();
        self.hosted.write().unwrap().clear();
        self.deferrals.write().unwrap().clear();
        self.log_byte_retention.write().unwrap().clear();
        let machines = std::mem::take(&mut *self.machines.write().await);
        for raft in groups {
            let _ = raft.shutdown().await;
        }
        // OpenRaft joins its core, but the apply queue can outlive it.
        // Never allow a restart to open a second writer on the same WAL.
        for machine in machines.into_values() {
            machine.closed.await;
        }
    }

    /// Decommissions `group_id`: stops routing and Raft, then atomically removes
    /// its namespace and snapshot files. Physical cleanup runs even when the
    /// group is already absent, so a failure or process exit can be retried.
    pub async fn remove_group(&self, group_id: &str) -> Result<()> {
        anyhow::ensure!(group_id != META_SHARD, "meta group cannot be reclaimed");
        let stopped = self.stopped.clone().read_owned().await;
        anyhow::ensure!(!*stopped, "Raft group manager stopped");
        let group = self.group_lifecycle(group_id).await;
        let (raft, machine) = {
            let mut rafts = self.state.rafts.write().await;
            let mut machines = self.machines.write().await;
            self.hosted.write().unwrap().remove(group_id);
            self.deferrals.write().unwrap().remove(group_id);
            self.log_byte_retention.write().unwrap().remove(group_id);
            (rafts.remove(group_id), machines.remove(group_id))
        };
        let storage = self.base_kv.clone();
        let prefix = format!("{group_id}\0").into_bytes();
        let snapshot_dir = self.group_snapshot_dir(group_id);
        // Once unregistered, finish stopping the core and reclaiming its files
        // even if the admin request or migration driver is cancelled.
        tokio::spawn(async move {
            let _stopped = stopped;
            let _group = group;
            if let Some(raft) = raft {
                raft.shutdown().await?;
            }
            if let Some(machine) = machine {
                machine.closed.await;
            }
            tokio::task::spawn_blocking(move || -> Result<()> {
                storage.reclaim_namespace(&prefix)?;
                match std::fs::remove_dir_all(&snapshot_dir) {
                    Ok(()) => {
                        if let Some(parent) = snapshot_dir.parent() {
                            std::fs::File::open(parent)?.sync_all()?;
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
                Ok(())
            })
            .await?
        })
        .await??;
        tracing::info!(group_id, "retired Raft group and namespace reclaimed");
        Ok(())
    }

    /// Physically splits a shard. Plans the split, forms the child groups
    /// **replicated across the cluster** (this node as primary), **relocates the
    /// source's data into them through Raft before flipping routing** (so the
    /// data lands on every child replica — not just locally — and no read hits an
    /// empty child or loses a committed key), commits the flip, then
    /// decommissions the source group on this node.
    pub async fn split_shard(
        &self,
        orchestrator: &Arc<ShardOrchestrator>,
        table_id: TableId,
        shard_id: ShardId,
        split_key: Vec<u8>,
    ) -> Result<(ShardId, ShardId)> {
        let plan = orchestrator.plan_split(table_id, shard_id, split_key)?;
        let (left_id, right_id) = (plan.left.id, plan.right.id);
        let local = plan.source_node.as_deref() == Some(self.node_id.to_string().as_str());

        // Refuse to flip routing on a node that does not host the source shard.
        // Relocation only runs for a local source; committing the split here when
        // the data lives elsewhere would repoint reads at empty children and
        // silently lose every key in the shard. The split must be issued on the
        // shard's placement host. (Invariant: shard split must not lose keys.)
        if !local {
            anyhow::bail!(
                "shard {shard_id} is not placed on this node {}; its placement is {:?}. \
                 Issue the split on its owning node so the data is relocated before \
                 routing flips — flipping routing here would lose the shard's keys",
                self.node_id,
                plan.source_node,
            );
        }

        {
            let left_group = Self::data_group_id(left_id);
            let right_group = Self::data_group_id(right_id);
            // Read the source's committed data before forming the children, then
            // form each child as a replicated group led here.
            let entries = self.scan_user_data(&Self::data_group_id(shard_id))?;
            self.form_replicated(&left_group).await?;
            self.form_replicated(&right_group).await?;
            let left = self
                .get(&left_group)
                .await
                .ok_or_else(|| anyhow::anyhow!("left child group {left_group} missing"))?;
            let right = self
                .get(&right_group)
                .await
                .ok_or_else(|| anyhow::anyhow!("right child group {right_group} missing"))?;

            // Relocate each key into the child whose range it falls in, through
            // that child's Raft so every replica applies it. Commit version is
            // preserved.
            for (key, value, version) in entries {
                let (dest, dest_group) = if key.as_ref() < plan.split_key.as_slice() {
                    (&left, &left_group)
                } else {
                    (&right, &right_group)
                };
                self.raft_relocate(dest, dest_group, key, value, version)
                    .await?;
            }
        }

        // The routing flip replicates through the meta Raft group (blocking
        // submit), so commit off the reactor.
        let orch = orchestrator.clone();
        tokio::task::spawn_blocking(move || orch.commit_split(&plan))
            .await
            .map_err(|e| anyhow::anyhow!("commit_split task panicked: {e}"))??;

        self.remove_group(&Self::data_group_id(shard_id)).await?;
        Ok((left_id, right_id))
    }

    /// Physically merges two adjacent shards. Plans the merge, forms the merged
    /// group **replicated across the cluster** (this node as primary),
    /// **relocates both sources' data into it through Raft before flipping
    /// routing** (so the union lands on every merged replica with no key lost),
    /// commits the flip, then decommissions both source groups on this node.
    pub async fn merge_shards(
        &self,
        orchestrator: &Arc<ShardOrchestrator>,
        table_id: TableId,
        left_id: ShardId,
        right_id: ShardId,
    ) -> Result<ShardId> {
        let plan = orchestrator.plan_merge(table_id, left_id, right_id)?;
        let merged_id = plan.merged.id;
        let local = plan.source_node.as_deref() == Some(self.node_id.to_string().as_str());

        // See `split_shard`: never flip routing on a node that does not host the
        // sources, or the merged shard's reads would observe an empty group and
        // both sources' keys would be lost. (Invariant: shard merge must not lose
        // keys.)
        if !local {
            anyhow::bail!(
                "shards {left_id}/{right_id} are not placed on this node {}; placement is {:?}. \
                 Issue the merge on their owning node so the data is relocated before routing flips",
                self.node_id,
                plan.source_node,
            );
        }

        {
            let merged_group = Self::data_group_id(merged_id);
            // Read both sources' committed data before forming the merged group.
            let mut entries = self.scan_user_data(&Self::data_group_id(left_id))?;
            entries.extend(self.scan_user_data(&Self::data_group_id(right_id))?);
            self.form_replicated(&merged_group).await?;
            let merged = self
                .get(&merged_group)
                .await
                .ok_or_else(|| anyhow::anyhow!("merged group {merged_group} missing"))?;

            // The two sources cover disjoint ranges, so their keys never collide;
            // relocate the union into the merged group through Raft.
            for (key, value, version) in entries {
                self.raft_relocate(&merged, &merged_group, key, value, version)
                    .await?;
            }
        }

        // The routing flip replicates through the meta Raft group (blocking
        // submit), so commit off the reactor.
        let orch = orchestrator.clone();
        tokio::task::spawn_blocking(move || orch.commit_merge(&plan))
            .await
            .map_err(|e| anyhow::anyhow!("commit_merge task panicked: {e}"))??;

        self.remove_group(&Self::data_group_id(left_id)).await?;
        self.remove_group(&Self::data_group_id(right_id)).await?;
        Ok(merged_id)
    }

    /// Snapshots a group's committed user data (`key, value, commit version`).
    /// Starts at `0x01` so the group's own `\0`-prefixed Raft state (log/vote/
    /// applied) is never read — that is private to the group and would collide
    /// with a destination group's Raft keys.
    fn scan_user_data(&self, group_id: &str) -> Result<Vec<(Bytes, Bytes, u64)>> {
        let source = NamespacedKvEngine::new(self.base_kv.clone(), group_id);
        let full = KeyRange {
            start: Bytes::from_static(&[1]),
            end: Bytes::from(vec![255u8; 1024]),
        };
        Ok(source
            .scan(full, u64::MAX)?
            .filter_map(|r| r.ok())
            .map(|p| (p.key, p.value, p.version))
            .collect())
    }

    /// Relocates one committed entry into `dest_group` through its Raft, so every
    /// replica of the destination applies it. The commit version is preserved by
    /// committing at the source entry's version. `dest` must be led by this node.
    async fn raft_relocate(
        &self,
        dest: &NodusRaft,
        dest_group: &str,
        key: Bytes,
        value: Bytes,
        version: u64,
    ) -> Result<()> {
        let txn_id = uuid::Uuid::new_v4().to_string();
        let shard_id = Some(dest_group.to_string());
        let put = ShardCommand::PutIntent {
            txn_id: txn_id.clone(),
            key: key.to_vec(),
            value: value.to_vec(),
            shard_id: shard_id.clone(),
        };
        put.check_proposal_size()?;
        dest.client_write(put)
            .await
            .map_err(|e| anyhow::anyhow!("relocate put into {dest_group}: {e}"))?;
        dest.client_write(ShardCommand::CommitTxn {
            txn_id,
            commit_ts: version,
            shard_id,
        })
        .await
        .map_err(|e| anyhow::anyhow!("relocate commit into {dest_group}: {e}"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use nodus_storage_api::{KeyRange, TxnId};
    use std::collections::BTreeMap;

    #[test]
    fn snapshot_reserves_clock_above_incoming_versions_across_restart() {
        use nodus_storage_api::{SnapshotRow, SnapshotScope};
        use nodus_txn::TxnManager;
        let dir = tempfile::tempdir().unwrap();
        let observed = u64::MAX / 2;
        {
            let kv = Arc::new(nodus_storage_lsm::LsmKvEngine::with_wal(dir.path(), None).unwrap());
            let clock = Arc::new(
                nodus_txn::MemTxnManager::with_timestamp_store(Arc::new(
                    crate::KvTimestampStore::new(kv.clone()),
                ))
                .unwrap(),
            );
            let engine = ClockAdvancingKvEngine::wrap(kv, clock.clone());
            engine
                .replace_snapshot(
                    &SnapshotScope {
                        exclude_raft: true,
                        ..Default::default()
                    },
                    vec![SnapshotRow::committed(
                        Bytes::from_static(b"row"),
                        Bytes::from_static(b"new"),
                        observed,
                    )],
                    vec![],
                )
                .unwrap();
            assert!(clock.begin_txn().unwrap().read_ts > observed);
        }
        let kv = Arc::new(nodus_storage_lsm::LsmKvEngine::with_wal(dir.path(), None).unwrap());
        assert_eq!(kv.get(b"row", observed).unwrap().unwrap().as_ref(), b"new");
        let clock = nodus_txn::MemTxnManager::with_timestamp_store(Arc::new(
            crate::KvTimestampStore::new(kv),
        ))
        .unwrap();
        assert!(clock.begin_txn().unwrap().read_ts > observed);
    }

    fn manager() -> MultiRaftManager {
        let config = Arc::new(openraft::Config::default().validate().unwrap());
        let base_kv: Arc<dyn KvEngine> = Arc::new(nodus_storage_mem::MemKvEngine::new());
        MultiRaftManager::new(
            1,
            "127.0.0.1:0".into(),
            config,
            RaftState::new(),
            base_kv,
            None,
            Arc::new(nodus_txn::MemTxnManager::new()),
            None,
            nodus_raftstore::network::RaftTransport::default(),
        )
    }

    async fn elect_single_node(raft: &NodusRaft) -> bool {
        let mut members = BTreeMap::new();
        members.insert(1u64, openraft::BasicNode::new("127.0.0.1:0"));
        let _ = raft.initialize(members).await;
        for _ in 0..30 {
            if raft.metrics().borrow().current_leader == Some(1) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        false
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_group_opens_share_one_raft_core() {
        let mgr = Arc::new(manager());
        let barrier = Arc::new(tokio::sync::Barrier::new(16));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let mgr = mgr.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                mgr.get_or_create_data("shard-race")
                    .await
                    .unwrap()
                    .metrics()
            });
        }
        let mut receivers = Vec::new();
        while let Some(result) = tasks.join_next().await {
            receivers.push(result.unwrap());
        }
        let registered = mgr.get("shard-race").await.unwrap().metrics();
        assert!(
            receivers.iter().all(|rx| rx.same_channel(&registered)),
            "concurrent opens started distinct Raft cores"
        );
        mgr.shutdown_all().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_opener_finishes_registering_the_started_core() {
        let mgr = Arc::new(manager());
        let registration = mgr.machines.read().await;
        let caller = {
            let mgr = mgr.clone();
            tokio::spawn(async move { mgr.get_or_create_data("shard-cancel").await })
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while mgr.state.rafts.try_read().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        caller.abort();
        assert!(matches!(caller.await, Err(join) if join.is_cancelled()));
        drop(registration);
        let registered = mgr
            .get("shard-cancel")
            .await
            .expect("started core registered");
        let reopened = mgr.get_or_create_data("shard-cancel").await.unwrap();
        assert!(registered.metrics().same_channel(&reopened.metrics()));
        mgr.shutdown_all().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reopening_a_retiring_group_waits_for_cleanup_without_blocking_other_groups() {
        let mgr = manager();
        let group = "shard-retiring";
        let original = mgr.get_or_create_data(group).await.unwrap().metrics();
        let txn = TxnId::new();
        let old_key = Bytes::from_static(b"shard-retiring\0previous");
        mgr.base_kv
            .write_intent(txn, old_key.clone(), Bytes::from_static(b"value"))
            .unwrap();
        mgr.base_kv.commit(txn, 1).unwrap();

        let held = mgr.group_lifecycle(group).await;
        let mut removing = Box::pin(mgr.remove_group(group));
        let mut reopening = Box::pin(mgr.get_or_create_data(group));
        // Enqueue in FIFO order while the group is held. A lookup that skips
        // the lock here would expose the retiring core to its new caller.
        tokio::select! { biased;
            result = &mut removing => panic!("remove ignored in-flight lifecycle: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! { biased;
            _ = &mut reopening => panic!("open returned the retiring core"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            mgr.get_or_create_data("shard-independent"),
        )
        .await
        .unwrap()
        .unwrap();
        drop(held);
        let (removed, reopened) = tokio::join!(removing, reopening);
        removed.unwrap();
        let current = mgr.get(group).await.unwrap().metrics();
        assert!(reopened.unwrap().metrics().same_channel(&current));
        assert!(!current.same_channel(&original));
        assert!(mgr.base_kv.get(&old_key, u64::MAX).unwrap().is_none());
        mgr.shutdown_all().await;
        assert!(mgr.get_or_create_data(group).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn meta_and_data_groups_are_independent_and_idempotent() {
        let mgr = manager();
        let catalog = Arc::new(nodus_catalog::MemoryCatalog::new());

        let meta = mgr
            .create_meta(
                Arc::new(nodus_storage_mem::MemKvEngine::new()),
                catalog.clone(),
                catalog.clone(),
                Arc::new(nodus_meta::MemMetaStore::new()),
            )
            .await
            .unwrap();
        let data = mgr.get_or_create_data("shard-1").await.unwrap();

        // Both groups are registered and reachable.
        assert!(mgr.get(META_SHARD).await.is_some());
        assert!(mgr.get("shard-1").await.is_some());

        // get_or_create_data is idempotent — the same handle, no duplicate group.
        let data_again = mgr.get_or_create_data("shard-1").await.unwrap();
        assert_eq!(data.metrics().borrow().id, data_again.metrics().borrow().id);

        // Each group elects a leader independently of the other.
        assert!(elect_single_node(&meta).await, "meta group should elect");
        assert!(elect_single_node(&data).await, "data group should elect");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconcile_hosts_shards_placed_on_this_node() {
        let mgr = manager(); // node_id = 1
        let mine = ShardId::new();
        let other = ShardId::new();
        let mut placements = HashMap::new();
        placements.insert(mine, "1".to_string()); // placed on this node
        placements.insert(other, "2".to_string()); // placed elsewhere

        let created = mgr.reconcile(&placements).await.unwrap();
        assert_eq!(created, 1, "only the shard placed here is created");
        assert!(mgr.hosts(&MultiRaftManager::data_group_id(mine)));
        assert!(!mgr.hosts(&MultiRaftManager::data_group_id(other)));

        // Idempotent: a second reconcile creates nothing new.
        assert_eq!(mgr.reconcile(&placements).await.unwrap(), 0);

        // The hosted group is led and ready to accept writes.
        let raft = mgr
            .get(&MultiRaftManager::data_group_id(mine))
            .await
            .unwrap();
        let mut led = false;
        for _ in 0..30 {
            if raft.metrics().borrow().current_leader == Some(1) {
                led = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(led, "reconciled shard group should elect a leader");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconcile_maintains_membership_of_groups_it_leads_but_does_not_own() {
        let mgr = manager(); // node_id = 1
        // Host and lead a data group with NO placement for it — i.e. one this
        // node leads but does not own (as if it failed over here).
        let group = mgr.get_or_create_data("shard-led-unowned").await.unwrap();
        mgr.init_single(&group).await;
        for _ in 0..30 {
            if group.metrics().borrow().current_leader == Some(1) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }

        // Reconcile owns nothing, but the leadership-aware pass must still visit
        // the led group (without error) and leave it hosted. With no meta group
        // there are no cluster members to fold in, so membership is unchanged.
        let created = mgr.reconcile(&HashMap::new()).await.unwrap();
        assert_eq!(created, 0, "nothing owned is newly created");
        assert!(
            mgr.hosts("shard-led-unowned"),
            "the led-but-unowned group stays hosted across reconcile"
        );
        let voters = group
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .count();
        assert_eq!(
            voters, 1,
            "no cluster members to add, so still single-voter"
        );
    }

    /// A node expelled from the meta roster (the admin removal path shrinks the
    /// meta group with `retain = false`) must disappear from the roster
    /// reconcile reads, and reconcile must not fold it back into a led group.
    /// Voter-shrink against a *dead* voter needs a majority of the old config,
    /// so it is exercised by the 3-node integration test; here the expelled
    /// node is a learner, which needs no quorum of the departed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconcile_does_not_readd_a_node_expelled_from_the_meta_roster() {
        let mgr = manager(); // node_id = 1
        let catalog = Arc::new(nodus_catalog::MemoryCatalog::new());
        let meta = mgr
            .create_meta(
                Arc::new(nodus_storage_mem::MemKvEngine::new()),
                catalog.clone(),
                catalog.clone(),
                Arc::new(nodus_meta::MemMetaStore::new()),
            )
            .await
            .unwrap();
        assert!(elect_single_node(&meta).await, "meta group should elect");

        // A led-but-unowned data group, as after a failover onto this node.
        let group = mgr.get_or_create_data("shard-expel").await.unwrap();
        mgr.init_single(&group).await;
        for _ in 0..30 {
            if group.metrics().borrow().current_leader == Some(1) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }

        // Node 2 appears in the roster as a learner (as mid-join), and a stale
        // learner slot for it exists on the data group too...
        meta.add_learner(2, openraft::BasicNode::new("127.0.0.1:2"), false)
            .await
            .unwrap();
        group
            .add_learner(2, openraft::BasicNode::new("127.0.0.1:2"), false)
            .await
            .unwrap();
        let mut listed = false;
        for _ in 0..30 {
            if mgr.cluster_members().await.contains_key(&2) {
                listed = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(listed, "the learner should appear in the roster");

        // ...and is then expelled from the meta roster, exactly as the removal
        // endpoint does for a learner-only member.
        meta.change_membership(
            openraft::ChangeMembers::RemoveNodes(std::collections::BTreeSet::from([2])),
            false,
        )
        .await
        .unwrap();
        let mut expelled = false;
        for _ in 0..30 {
            if !mgr.cluster_members().await.contains_key(&2) {
                expelled = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(expelled, "the roster should reflect the expulsion");

        // Reconcile visits the led group: with the roster back to node 1 alone,
        // the expelled node is neither re-instantiated nor folded back in, and
        // its stale learner slot on the data group is purged.
        mgr.reconcile(&HashMap::new()).await.unwrap();
        let membership = group
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .clone();
        let voters: BTreeSet<u64> = membership.voter_ids().collect();
        assert_eq!(
            voters,
            BTreeSet::from([1]),
            "the expelled node must not be re-added to the group"
        );
        assert_eq!(
            membership.nodes().count(),
            1,
            "the expelled node's learner slot must be purged"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shard_health_reports_groups_without_a_leader() {
        let mgr = manager(); // node_id = 1
        // A led group and an uninitialized (leaderless) group.
        let led = mgr.get_or_create_data("shard-led").await.unwrap();
        mgr.init_single(&led).await;
        for _ in 0..30 {
            if led.metrics().borrow().current_leader == Some(1) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let _idle = mgr.get_or_create_data("shard-idle").await.unwrap();

        let (total, without_leader) = mgr.shard_health().await;
        assert_eq!(total, 2, "both data groups counted");
        assert_eq!(
            without_leader, 1,
            "only the uninitialized group lacks a leader"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn split_relocates_data_into_children_and_decommissions_the_source() {
        let base: Arc<dyn KvEngine> = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let config = Arc::new(openraft::Config::default().validate().unwrap());
        let mgr = MultiRaftManager::new(
            1,
            "127.0.0.1:0".into(),
            config,
            RaftState::new(),
            base.clone(),
            None,
            Arc::new(nodus_txn::MemTxnManager::new()),
            None,
            nodus_raftstore::network::RaftTransport::default(),
        );

        let meta = Arc::new(nodus_meta::PersistentMetaStore::new(base.clone()));
        let orch = Arc::new(nodus_sharding::ShardOrchestrator::new(meta));
        let table = TableId(uuid::Uuid::new_v4());
        let source = orch.init_single_shard(table).unwrap();
        orch.move_shard(source, "1").unwrap();

        // Host the source group and seed it with one key on each side of 'm'.
        mgr.reconcile(&orch.placements()).await.unwrap();
        let src_ns =
            NamespacedKvEngine::new(base.clone(), &MultiRaftManager::data_group_id(source));
        for (k, v) in [(b"a".as_slice(), b"va".as_slice()), (b"z", b"vz")] {
            let t = TxnId::new();
            src_ns
                .write_intent(t, Bytes::copy_from_slice(k), Bytes::copy_from_slice(v))
                .unwrap();
            src_ns.commit(t, 5).unwrap();
        }

        // Split at 'm' (0x6d): "a" → left, "z" → right.
        let (left, right) = mgr
            .split_shard(&orch, table, source, vec![0x6d])
            .await
            .unwrap();

        // Routing flipped: children hosted, source decommissioned.
        assert!(mgr.hosts(&MultiRaftManager::data_group_id(left)));
        assert!(mgr.hosts(&MultiRaftManager::data_group_id(right)));
        assert!(!mgr.hosts(&MultiRaftManager::data_group_id(source)));
        assert_eq!(orch.shard_map(table).unwrap().shards.len(), 2);

        // Each committed key lands in exactly one child, version preserved.
        let lhs = NamespacedKvEngine::new(base.clone(), &MultiRaftManager::data_group_id(left));
        let rhs = NamespacedKvEngine::new(base.clone(), &MultiRaftManager::data_group_id(right));
        assert_eq!(lhs.get(b"a", 100).unwrap(), Some(Bytes::from_static(b"va")));
        assert_eq!(lhs.get(b"z", 100).unwrap(), None);
        assert_eq!(rhs.get(b"z", 100).unwrap(), Some(Bytes::from_static(b"vz")));
        assert_eq!(rhs.get(b"a", 100).unwrap(), None);
        mgr.remove_group(&MultiRaftManager::data_group_id(source))
            .await
            .unwrap();
        assert!(
            src_ns
                .snapshot_rows(&nodus_storage_api::SnapshotScope::default())
                .unwrap()
                .is_empty(),
            "retired source namespace was not physically reclaimed"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn split_on_a_non_owning_node_is_refused_without_flipping_routing() {
        // A split issued on a node that does not host the shard must be rejected
        // before the routing flip — otherwise reads would repoint at empty
        // children and every key in the shard would be silently lost.
        let base: Arc<dyn KvEngine> = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let config = Arc::new(openraft::Config::default().validate().unwrap());
        let mgr = MultiRaftManager::new(
            1, // this node is node 1
            "127.0.0.1:0".into(),
            config,
            RaftState::new(),
            base.clone(),
            None,
            Arc::new(nodus_txn::MemTxnManager::new()),
            None,
            nodus_raftstore::network::RaftTransport::default(),
        );

        let meta = Arc::new(nodus_meta::PersistentMetaStore::new(base.clone()));
        let orch = Arc::new(nodus_sharding::ShardOrchestrator::new(meta));
        let table = TableId(uuid::Uuid::new_v4());
        let source = orch.init_single_shard(table).unwrap();
        // Placed on node "2", NOT this node.
        orch.move_shard(source, "2").unwrap();

        let err = mgr
            .split_shard(&orch, table, source, vec![0x6d])
            .await
            .expect_err("split on a non-owning node must be refused");
        assert!(
            err.to_string().contains("not placed on this node"),
            "unexpected error: {err}"
        );
        // Routing must be untouched: still a single shard.
        assert_eq!(
            orch.shard_map(table).unwrap().shards.len(),
            1,
            "routing must not flip when the split is refused"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn merge_relocates_both_sources_into_the_merged_group_and_decommissions_them() {
        let base: Arc<dyn KvEngine> = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let config = Arc::new(openraft::Config::default().validate().unwrap());
        let mgr = MultiRaftManager::new(
            1,
            "127.0.0.1:0".into(),
            config,
            RaftState::new(),
            base.clone(),
            None,
            Arc::new(nodus_txn::MemTxnManager::new()),
            None,
            nodus_raftstore::network::RaftTransport::default(),
        );

        let meta = Arc::new(nodus_meta::PersistentMetaStore::new(base.clone()));
        let orch = Arc::new(nodus_sharding::ShardOrchestrator::new(meta));
        let table = TableId(uuid::Uuid::new_v4());
        let source = orch.init_single_shard(table).unwrap();
        orch.move_shard(source, "1").unwrap();
        mgr.reconcile(&orch.placements()).await.unwrap();

        // Seed one key on each side of 'm', then split so we have two adjacent,
        // populated, hosted children to merge back.
        let src_ns =
            NamespacedKvEngine::new(base.clone(), &MultiRaftManager::data_group_id(source));
        for (k, v) in [(b"a".as_slice(), b"va".as_slice()), (b"z", b"vz")] {
            let t = TxnId::new();
            src_ns
                .write_intent(t, Bytes::copy_from_slice(k), Bytes::copy_from_slice(v))
                .unwrap();
            src_ns.commit(t, 5).unwrap();
        }
        let (left, right) = mgr
            .split_shard(&orch, table, source, vec![0x6d])
            .await
            .unwrap();

        // Merge the two children back into one shard.
        let merged = mgr.merge_shards(&orch, table, left, right).await.unwrap();

        // Routing flipped: merged hosted, both sources decommissioned, one shard.
        assert!(mgr.hosts(&MultiRaftManager::data_group_id(merged)));
        assert!(!mgr.hosts(&MultiRaftManager::data_group_id(left)));
        assert!(!mgr.hosts(&MultiRaftManager::data_group_id(right)));
        let map = orch.shard_map(table).unwrap();
        assert_eq!(map.shards.len(), 1);
        assert_eq!(map.shards[0].id, merged);

        // Both committed keys now live in the merged namespace, versions intact.
        let merged_ns =
            NamespacedKvEngine::new(base.clone(), &MultiRaftManager::data_group_id(merged));
        assert_eq!(
            merged_ns.get(b"a", 100).unwrap(),
            Some(Bytes::from_static(b"va"))
        );
        assert_eq!(
            merged_ns.get(b"z", 100).unwrap(),
            Some(Bytes::from_static(b"vz"))
        );
    }

    #[test]
    fn placements_and_shard_maps_survive_reopening_a_persistent_store() {
        let kv: Arc<dyn KvEngine> = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let table = nodus_catalog::TableId(uuid::Uuid::new_v4());

        // Write shard map + placement through one store/orchestrator.
        let shard_id = {
            let meta = Arc::new(nodus_meta::PersistentMetaStore::new(kv.clone()));
            let orch = Arc::new(nodus_sharding::ShardOrchestrator::new(meta));
            let sid = orch.init_single_shard(table).unwrap();
            orch.move_shard(sid, "1").unwrap();
            sid
        };

        // Reopen against the same backing KV (a restart on a persistent store):
        // the orchestrator reloads placements, and the shard map is still there.
        let meta = Arc::new(nodus_meta::PersistentMetaStore::new(kv));
        let orch = Arc::new(nodus_sharding::ShardOrchestrator::new(meta));
        assert_eq!(orch.placement(shard_id), Some("1".to_string()));
        assert!(orch.shard_map(table).is_ok());
    }

    #[test]
    fn namespaced_engine_isolates_keys_per_shard() {
        let inner: Arc<dyn KvEngine> = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let a = NamespacedKvEngine::new(inner.clone(), "shard-1");
        let b = NamespacedKvEngine::new(inner.clone(), "shard-10");

        // Same logical key in two namespaces holds independent values.
        let t1 = TxnId::new();
        a.write_intent(t1, Bytes::from_static(b"k"), Bytes::from_static(b"va"))
            .unwrap();
        a.commit(t1, 10).unwrap();
        let t2 = TxnId::new();
        b.write_intent(t2, Bytes::from_static(b"k"), Bytes::from_static(b"vb"))
            .unwrap();
        b.commit(t2, 10).unwrap();

        assert_eq!(a.get(b"k", 100).unwrap(), Some(Bytes::from_static(b"va")));
        assert_eq!(b.get(b"k", 100).unwrap(), Some(Bytes::from_static(b"vb")));

        // A full scan of one namespace returns only its own keys, prefix stripped.
        let full = KeyRange {
            start: Bytes::new(),
            end: Bytes::from(vec![255u8; 16]),
        };
        let a_pairs: Vec<(Bytes, Bytes)> = a
            .scan(full, 100)
            .unwrap()
            .filter_map(|r| r.ok())
            .map(|p| (p.key, p.value))
            .collect();
        assert_eq!(
            a_pairs,
            vec![(Bytes::from_static(b"k"), Bytes::from_static(b"va"))]
        );
    }
}
