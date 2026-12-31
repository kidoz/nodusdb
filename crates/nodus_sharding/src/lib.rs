use anyhow::Result;
use nodus_catalog::{DescriptorState, ShardDescriptor, ShardId, TableId};
use nodus_meta::{MetaStore, ShardMap};
#[cfg(test)]
use nodus_storage_api::KeyRange;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

mod routing;
pub use routing::{CatalogShardRouter, RoutingSnapshot, ShardRouter};

/// A planned-but-uncommitted shard split. A data migrator creates the children,
/// relocates `source_id`'s bytes into them (partitioned at `split_key`), then
/// calls [`ShardOrchestrator::commit_split`] to flip routing.
#[derive(Clone)]
pub struct SplitPlan {
    pub source_id: ShardId,
    pub split_key: Vec<u8>,
    /// Node currently hosting the source shard, if placed; the children inherit it.
    pub source_node: Option<String>,
    pub left: ShardDescriptor,
    pub right: ShardDescriptor,
    /// The table's shard map after the split (source removed, children added).
    pub new_map: ShardMap,
}

/// A planned-but-uncommitted merge of two adjacent shards. A data migrator
/// creates the merged group, relocates both sources' bytes into it, then calls
/// [`ShardOrchestrator::commit_merge`] to flip routing — copy-before-flip, so no
/// read lands on an empty merged shard and no committed key is lost.
#[derive(Clone)]
pub struct MergePlan {
    pub left_id: ShardId,
    pub right_id: ShardId,
    /// Node hosting the sources (taken from the left shard); the merged shard
    /// inherits it. Physical relocation only runs when this is the local node.
    pub source_node: Option<String>,
    pub merged: ShardDescriptor,
    /// The table's shard map after the merge (sources removed, merged added).
    pub new_map: ShardMap,
}

// Shard administration: split, merge, move, and rebalance. These operations
// preserve the invariant that, for a table, shard ranges form a contiguous,
// non-overlapping cover of the key space — no key is ever lost or duplicated.
fn new_shard(
    table_id: TableId,
    name: String,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
) -> ShardDescriptor {
    let now = nodus_temporal::UtcTimestamp::now();
    ShardDescriptor {
        id: ShardId::new(),
        name,
        version: 1,
        created_at: now,
        updated_at: now,
        state: DescriptorState::Public,
        table_id,
        start_key,
        end_key,
    }
}

pub struct ShardOrchestrator {
    meta: Arc<dyn MetaStore>,
    // Serializes local writers only. Other coordinators still need a Raft CAS.
    mutation: Mutex<()>,
    // Last good result for the infallible display helpers only.
    placements: RwLock<HashMap<ShardId, String>>,
}

impl ShardOrchestrator {
    pub fn new(meta: Arc<dyn MetaStore>) -> Self {
        let loaded_placements = meta.get_shard_placements().unwrap_or_default();
        Self {
            meta,
            mutation: Mutex::new(()),
            placements: RwLock::new(loaded_placements),
        }
    }

    fn save_placements(&self, placements: HashMap<ShardId, String>) -> Result<()> {
        self.meta.update_shard_placements(&placements)?;
        *self.placements.write().unwrap_or_else(|e| e.into_inner()) = placements;
        Ok(())
    }

    fn begin_change(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.mutation
            .lock()
            .map_err(|_| anyhow::anyhow!("shard change interrupted"))
    }

    /// Creates an initial single shard covering the whole key space for a table.
    pub fn init_single_shard(&self, table_id: TableId) -> Result<ShardId> {
        let shard = new_shard(table_id, "shard-0".into(), vec![], vec![]);
        let id = shard.id;
        self.meta.update_shard_map(ShardMap {
            table_id,
            shards: vec![shard],
        })?;
        Ok(id)
    }

    /// Computes (but does not commit) the initial single-shard map for a
    /// table. Fails when a map already exists: init is valid exactly once, and
    /// a repeated call must never overwrite routing. The V3 migration journal
    /// commits the map conditionally at the expected current content.
    pub fn plan_init(&self, table_id: TableId) -> Result<ShardMap> {
        anyhow::ensure!(
            self.meta.get_shard_map(table_id).is_err(),
            "table {table_id} already has a shard map"
        );
        Ok(ShardMap {
            table_id,
            shards: vec![new_shard(table_id, "shard-0".into(), vec![], vec![])],
        })
    }

    /// Returns the current shard map for a table.
    pub fn shard_map(&self, table_id: TableId) -> Result<ShardMap> {
        self.meta.get_shard_map(table_id)
    }

    /// Computes (but does not commit) a split of `shard_id` at `split_key` into
    /// `[start, split_key)` and `[split_key, end)`. The split key must lie
    /// strictly inside the shard. Separating planning from commit lets a data
    /// migrator relocate the shard's bytes into the children *before* the
    /// routing flip, so no read ever lands on an empty child.
    pub fn plan_split(
        &self,
        table_id: TableId,
        shard_id: ShardId,
        split_key: Vec<u8>,
    ) -> Result<SplitPlan> {
        let mut map = self.meta.get_shard_map(table_id)?;
        let idx = map
            .shards
            .iter()
            .position(|s| s.id == shard_id)
            .ok_or_else(|| anyhow::anyhow!("shard {shard_id} not found"))?;
        let shard = &map.shards[idx];

        let after_start =
            shard.start_key.is_empty() || split_key.as_slice() > shard.start_key.as_slice();
        let before_end =
            shard.end_key.is_empty() || split_key.as_slice() < shard.end_key.as_slice();
        if split_key.is_empty() || !after_start || !before_end {
            anyhow::bail!("split key is not strictly within shard {shard_id}");
        }

        let left = new_shard(
            table_id,
            format!("{}-l", shard.name),
            shard.start_key.clone(),
            split_key.clone(),
        );
        let right = new_shard(
            table_id,
            format!("{}-r", shard.name),
            split_key.clone(),
            shard.end_key.clone(),
        );

        map.shards.remove(idx);
        map.shards.push(left.clone());
        map.shards.push(right.clone());

        Ok(SplitPlan {
            source_id: shard_id,
            split_key,
            source_node: self.meta.get_shard_placements()?.get(&shard_id).cloned(),
            left,
            right,
            new_map: map,
        })
    }

    /// Commits a planned split: atomically replaces the table's shard map (the
    /// routing flip) and updates placements so the children inherit the source's
    /// node and the source is dropped.
    pub fn commit_split(&self, plan: &SplitPlan) -> Result<()> {
        let _guard = self.begin_change()?;
        let mut p = self.meta.get_shard_placements()?;
        anyhow::ensure!(
            p.get(&plan.source_id) == plan.source_node.as_ref(),
            "source placement changed during split"
        );
        self.meta.update_shard_map(plan.new_map.clone())?;
        if let Some(node) = p.remove(&plan.source_id) {
            p.insert(plan.left.id, node.clone());
            p.insert(plan.right.id, node);
        }
        self.save_placements(p)
    }

    /// Splits `shard_id` at `split_key` (metadata only — see [`Self::plan_split`]
    /// and a data migrator for physical relocation).
    pub fn split(
        &self,
        table_id: TableId,
        shard_id: ShardId,
        split_key: Vec<u8>,
    ) -> Result<(ShardId, ShardId)> {
        let plan = self.plan_split(table_id, shard_id, split_key)?;
        let ids = (plan.left.id, plan.right.id);
        self.commit_split(&plan)?;
        Ok(ids)
    }

    /// Computes (but does not commit) a merge of two adjacent shards
    /// (`left.end_key == right.start_key`) into one spanning
    /// `[left.start, right.end)`. Separating planning from commit lets a data
    /// migrator relocate both shards' bytes into the merged group *before* the
    /// routing flip.
    pub fn plan_merge(
        &self,
        table_id: TableId,
        left_id: ShardId,
        right_id: ShardId,
    ) -> Result<MergePlan> {
        let mut map = self.meta.get_shard_map(table_id)?;
        let left = map
            .shards
            .iter()
            .find(|s| s.id == left_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("shard {left_id} not found"))?;
        let right = map
            .shards
            .iter()
            .find(|s| s.id == right_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("shard {right_id} not found"))?;
        if left.end_key.is_empty() || left.end_key != right.start_key {
            anyhow::bail!("shards {left_id} and {right_id} are not adjacent");
        }

        let merged = new_shard(
            table_id,
            format!("{}+{}", left.name, right.name),
            left.start_key.clone(),
            right.end_key.clone(),
        );
        map.shards.retain(|s| s.id != left_id && s.id != right_id);
        map.shards.push(merged.clone());

        Ok(MergePlan {
            left_id,
            right_id,
            source_node: self.meta.get_shard_placements()?.get(&left_id).cloned(),
            merged,
            new_map: map,
        })
    }

    /// Commits a planned merge: atomically replaces the table's shard map (the
    /// routing flip) and updates placements so the merged shard inherits the
    /// sources' node and both sources are dropped.
    pub fn commit_merge(&self, plan: &MergePlan) -> Result<()> {
        let _guard = self.begin_change()?;
        let mut p = self.meta.get_shard_placements()?;
        anyhow::ensure!(
            p.get(&plan.left_id) == plan.source_node.as_ref(),
            "source placement changed during merge"
        );
        self.meta.update_shard_map(plan.new_map.clone())?;
        if let Some(node) = p.remove(&plan.left_id) {
            p.insert(plan.merged.id, node);
        }
        p.remove(&plan.right_id);
        self.save_placements(p)
    }

    /// Merges two adjacent shards (metadata only — see [`Self::plan_merge`] and a
    /// data migrator for physical relocation).
    pub fn merge(&self, table_id: TableId, left_id: ShardId, right_id: ShardId) -> Result<ShardId> {
        let plan = self.plan_merge(table_id, left_id, right_id)?;
        let merged_id = plan.merged.id;
        self.commit_merge(&plan)?;
        Ok(merged_id)
    }

    /// Assigns a shard's replica/leader placement to `node`.
    pub fn move_shard(&self, shard_id: ShardId, node: &str) -> Result<()> {
        let _guard = self.begin_change()?;
        let mut p = self.meta.get_shard_placements()?;
        p.insert(shard_id, node.to_string());
        self.save_placements(p)
    }

    pub fn placement(&self, shard_id: ShardId) -> Option<String> {
        self.placements().remove(&shard_id)
    }

    /// Read the replicated projection. Reconciliation must propagate failures.
    pub fn try_placements(&self) -> Result<HashMap<ShardId, String>> {
        let p = self.meta.get_shard_placements()?;
        *self.placements.write().unwrap_or_else(|e| e.into_inner()) = p.clone();
        Ok(p)
    }

    /// Best effort display only. May return a stale result on a read error.
    pub fn placements(&self) -> HashMap<ShardId, String> {
        self.try_placements().unwrap_or_else(|_| {
            self.placements
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        })
    }

    /// Evenly distributes a table's shards across `nodes` (round-robin by start
    /// key) and records the resulting placements, returning the table's new
    /// assignments. Reads and writes the authoritative replicated store.
    pub fn rebalance(&self, table_id: TableId, nodes: &[String]) -> Result<Vec<(ShardId, String)>> {
        if nodes.is_empty() {
            anyhow::bail!("cannot rebalance onto zero nodes");
        }
        let _guard = self.begin_change()?;
        let map = self.meta.get_shard_map(table_id)?;
        let mut shards = map.shards;
        shards.sort_by_key(|s| sort_key(&s.start_key));
        let mut p = self.meta.get_shard_placements()?;
        let mut assigned = Vec::with_capacity(shards.len());
        for (i, shard) in shards.iter().enumerate() {
            let node = nodes[i % nodes.len()].clone();
            p.insert(shard.id, node.clone());
            assigned.push((shard.id, node));
        }
        self.save_placements(p)?;
        Ok(assigned)
    }
}

/// Orders start keys with empty (-infinity) sorting first.
fn sort_key(start_key: &[u8]) -> (u8, Vec<u8>) {
    if start_key.is_empty() {
        (0, Vec::new())
    } else {
        (1, start_key.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use nodus_meta::MemMetaStore;
    use nodus_temporal::UtcTimestamp;

    /// Asserts the shards form a contiguous, non-overlapping cover from
    /// -infinity to +infinity — i.e. no key lost or duplicated.
    fn assert_contiguous_cover(map: &ShardMap) {
        let mut shards = map.shards.clone();
        shards.sort_by_key(|s| sort_key(&s.start_key));
        assert!(
            shards.first().unwrap().start_key.is_empty(),
            "missing -inf start"
        );
        assert!(
            shards.last().unwrap().end_key.is_empty(),
            "missing +inf end"
        );
        for w in shards.windows(2) {
            assert_eq!(
                w[0].end_key, w[1].start_key,
                "gap or overlap between shards"
            );
        }
    }

    #[test]
    fn test_shard_routing() {
        let meta = Arc::new(MemMetaStore::new());
        let table_id = TableId::new();

        let shard1 = ShardDescriptor {
            id: ShardId::new(),
            name: "shard1".into(),
            version: 1,
            created_at: UtcTimestamp::now(),
            updated_at: UtcTimestamp::now(),
            state: DescriptorState::Public,
            table_id,
            start_key: vec![], // -inf
            end_key: vec![10],
        };

        let shard2 = ShardDescriptor {
            id: ShardId::new(),
            name: "shard2".into(),
            version: 1,
            created_at: UtcTimestamp::now(),
            updated_at: UtcTimestamp::now(),
            state: DescriptorState::Public,
            table_id,
            start_key: vec![10],
            end_key: vec![], // +inf
        };

        let map = nodus_meta::ShardMap {
            table_id,
            shards: vec![shard1.clone(), shard2.clone()],
        };

        meta.update_shard_map(map).unwrap();

        let router = CatalogShardRouter::new(meta);

        let s_id1 = router.locate_key(table_id, &[5]).unwrap();
        assert_eq!(s_id1, shard1.id);

        let s_id2 = router.locate_key(table_id, &[15]).unwrap();
        assert_eq!(s_id2, shard2.id);

        let s_ids = router
            .locate_range(
                table_id,
                KeyRange {
                    start: Bytes::from(vec![5]),
                    end: Bytes::from(vec![15]),
                },
            )
            .unwrap();
        assert_eq!(s_ids.len(), 2);
    }

    fn single_shard_table() -> (Arc<MemMetaStore>, TableId, ShardId) {
        let meta = Arc::new(MemMetaStore::new());
        let table_id = TableId::new();
        let shard = new_shard(table_id, "s0".into(), vec![], vec![]);
        let shard_id = shard.id;
        meta.update_shard_map(ShardMap {
            table_id,
            shards: vec![shard],
        })
        .unwrap();
        (meta, table_id, shard_id)
    }

    #[test]
    fn split_then_merge_preserves_cover() {
        let (meta, table_id, shard_id) = single_shard_table();
        let orch = ShardOrchestrator::new(meta.clone());

        let (left, right) = orch.split(table_id, shard_id, vec![50]).unwrap();
        let map = meta.get_shard_map(table_id).unwrap();
        assert_eq!(map.shards.len(), 2);
        assert_contiguous_cover(&map);

        // A key routes to exactly one of the new shards.
        let router = CatalogShardRouter::new(meta.clone());
        assert_eq!(router.locate_key(table_id, &[10]).unwrap(), left);
        assert_eq!(router.locate_key(table_id, &[90]).unwrap(), right);

        // Splitting on an out-of-range key is rejected.
        assert!(orch.split(table_id, left, vec![200]).is_err());

        let merged = orch.merge(table_id, left, right).unwrap();
        let map = meta.get_shard_map(table_id).unwrap();
        assert_eq!(map.shards.len(), 1);
        assert_eq!(map.shards[0].id, merged);
        assert_contiguous_cover(&map);
    }

    #[test]
    fn rebalance_and_move_assign_placements() {
        let (meta, table_id, shard_id) = single_shard_table();
        let orch = ShardOrchestrator::new(meta.clone());
        orch.move_shard(shard_id, "node-a").unwrap();
        assert_eq!(orch.placement(shard_id).as_deref(), Some("node-a"));

        let (left, right) = orch.split(table_id, shard_id, vec![50]).unwrap();
        // Split children inherit placement.
        assert_eq!(orch.placement(left).as_deref(), Some("node-a"));

        let nodes = vec!["n1".to_string(), "n2".to_string()];
        orch.rebalance(table_id, &nodes).unwrap();
        let pl = orch.placement(left);
        let pr = orch.placement(right);
        assert!(pl.is_some() && pr.is_some());
        assert_ne!(pl, pr, "two shards should spread across two nodes");
    }

    #[test]
    fn concurrent_orchestrators_preserve_remote_placements_and_reject_stale_plans() {
        let (meta, table, shard) = single_shard_table();
        let a = ShardOrchestrator::new(meta.clone());
        let b = ShardOrchestrator::new(meta.clone());
        a.move_shard(shard, "n1").unwrap();
        let split = b.plan_split(table, shard, vec![50]).unwrap();
        assert_eq!(split.source_node.as_deref(), Some("n1"));
        a.move_shard(shard, "n2").unwrap();
        assert!(b.commit_split(&split).is_err());
        assert_eq!(meta.get_shard_map(table).unwrap().shards[0].id, shard);
        let other = ShardId::new();
        b.move_shard(other, "n3").unwrap();
        assert_eq!(a.placement(other).as_deref(), Some("n3"));
        assert_eq!(b.placement(shard).as_deref(), Some("n2"));
    }

    #[test]
    fn test_shard_placement_persistence() {
        let (meta, _table_id, shard_id) = single_shard_table();
        let orch1 = ShardOrchestrator::new(meta.clone());
        orch1.move_shard(shard_id, "node-b").unwrap();
        assert_eq!(orch1.placement(shard_id).as_deref(), Some("node-b"));

        // Simulate restart by creating a new orchestrator with the same meta store
        let orch2 = ShardOrchestrator::new(meta.clone());
        assert_eq!(orch2.placement(shard_id).as_deref(), Some("node-b"));
    }
}
