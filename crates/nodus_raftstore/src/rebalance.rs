//! Level-seven placement publication. Revalidate under the meta state
//! machine's exclusive apply lock, including checks done before proposal.
use super::*;
use nodus_catalog::ShardId;
use std::collections::HashMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanV7 {
    pub map: nodus_meta::ShardMap,
    pub expected: HashMap<ShardId, String>,
    pub nodes: Vec<String>,
}

impl PlanV7 {
    /// Deterministic round-robin in key order. Preserve unrelated tables.
    pub fn assignments(&self) -> anyhow::Result<Vec<(ShardId, String)>> {
        anyhow::ensure!(!self.nodes.is_empty(), "rebalance requires nodes");
        let mut shards: Vec<_> = self.map.shards.iter().collect();
        shards.sort_by_key(|s| &s.start_key);
        Ok(shards
            .into_iter()
            .zip(self.nodes.iter().cycle())
            .map(|(s, n)| (s.id, n.clone()))
            .collect())
    }

    fn publish(&self, meta: &dyn nodus_meta::MetaStore) -> anyhow::Result<ShardResponse> {
        if !migration::coordinator::v3::map_matches(
            &Some(self.map.clone()),
            meta,
            self.map.table_id,
        )? {
            return Ok(reject("stale shard map, retry rebalance"));
        }
        let current = meta.get_shard_placements()?;
        let mut desired = self.expected.clone();
        desired.extend(self.assignments()?);
        if current == desired {
            return Ok(ShardResponse {
                success: true,
                error: None,
            });
        }
        if current != self.expected {
            return Ok(reject("stale placements, retry rebalance"));
        }
        meta.update_shard_placements(&desired)?;
        tracing::info!(table=%self.map.table_id, shards=self.map.shards.len(), "published conditional rebalance");
        Ok(ShardResponse {
            success: true,
            error: None,
        })
    }
}

fn reject(reason: &str) -> ShardResponse {
    ShardResponse {
        success: false,
        error: Some(reason.into()),
    }
}

pub(super) fn apply(
    sm: &StateMachine,
    cmd: &ShardCommand,
) -> anyhow::Result<Option<ShardResponse>> {
    let Some(kv) = sm.kv.as_deref() else {
        return Ok(
            matches!(cmd, ShardCommand::RebalanceV7(_)).then(|| reject("missing meta storage"))
        );
    };
    let finalized = upgrade::read(kv)?.cluster_version >= upgrade::PLACEMENT_LEVEL;
    let ShardCommand::RebalanceV7(plan) = cmd else {
        return Ok(finalized.then(|| reject("unconditional placement replacement disabled")));
    };
    let Some(meta) = sm.meta_store.as_deref().filter(|_| finalized) else {
        return Ok(Some(reject(
            "rebalance requires finalized placement-cas-v7 on meta",
        )));
    };
    let roster = upgrade::members(&sm.last_membership)?;
    if plan.nodes.is_empty()
        || plan
            .nodes
            .iter()
            .any(|n| !n.parse::<u64>().is_ok_and(|id| roster.contains_key(&id)))
    {
        return Ok(Some(reject("invalid or stale rebalance roster")));
    }
    if migration::read_fence(kv)?.is_some_and(|f| f.closed)
        || migration::active_journal_table(kv)?.is_some()
    {
        return Ok(Some(reject("migration in progress, retry rebalance")));
    }
    plan.publish(meta).map(Some)
}

#[test]
fn retry_is_idempotent_but_concurrent_reassignment_and_split_win() {
    use nodus_meta::MetaStore;
    let meta = Arc::new(nodus_meta::MemMetaStore::new());
    let shards = nodus_sharding::ShardOrchestrator::new(meta.clone());
    let table = nodus_catalog::TableId::new();
    let id = shards.init_single_shard(table).unwrap();
    let other = ShardId::new();
    shards.move_shard(other, "3").unwrap();
    let mut plan = PlanV7 {
        map: shards.shard_map(table).unwrap(),
        expected: shards.try_placements().unwrap(),
        nodes: vec!["1".into()],
    };
    assert!(plan.publish(meta.as_ref()).unwrap().success);
    assert!(plan.publish(meta.as_ref()).unwrap().success);
    assert_eq!(shards.placement(other).as_deref(), Some("3"));
    shards.move_shard(other, "2").unwrap();
    assert!(!plan.publish(meta.as_ref()).unwrap().success);
    assert_eq!(shards.placement(other).as_deref(), Some("2"));
    plan.expected = shards.try_placements().unwrap();
    plan.nodes = vec!["2".into()];
    let mut changed = plan.map.clone();
    changed.shards[0].id = ShardId::new();
    meta.update_shard_map(changed).unwrap();
    assert!(!plan.publish(meta.as_ref()).unwrap().success);
    assert_eq!(shards.placement(id).as_deref(), Some("1"));
}
