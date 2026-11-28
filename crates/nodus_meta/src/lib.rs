use anyhow::Result;
use bytes::Bytes;
use nodus_catalog::{ShardDescriptor, TableId};
use nodus_storage_api::{KvEngine, TxnId};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardMap {
    pub table_id: TableId,
    pub shards: Vec<ShardDescriptor>,
}

/// A table without a shard map uses the unsharded storage path. This must be
/// distinguishable from corrupt metadata or an I/O failure.
#[derive(Debug, thiserror::Error)]
#[error("Shard map not found for table {0}")]
pub struct ShardMapNotFound(pub TableId);

/// On-disk format version of persisted meta-store records (shard maps,
/// placements).
const META_RECORD_VERSION: u16 = 1;

/// Wraps a JSON payload in a versioned envelope for durable storage.
fn encode_meta(payload: Vec<u8>) -> Bytes {
    Bytes::from(nodus_common::versioned::encode(
        META_RECORD_VERSION,
        &payload,
    ))
}

/// Returns the JSON payload of a persisted meta record, dispatching on its
/// envelope version and accepting legacy (pre-envelope) JSON. An unknown future
/// version is a hard error rather than a misparse.
fn decode_meta(bytes: &[u8]) -> Result<&[u8]> {
    use nodus_common::versioned::{Envelope, decode};
    match decode(bytes) {
        Envelope::Versioned { version, payload } if version == META_RECORD_VERSION => Ok(payload),
        Envelope::Versioned { version, .. } => anyhow::bail!(
            "unsupported meta record version {version}; this binary supports {META_RECORD_VERSION}"
        ),
        Envelope::Legacy(legacy) => Ok(legacy),
    }
}

pub trait MetaStore: Send + Sync {
    fn get_shard_map(&self, table_id: TableId) -> Result<ShardMap>;
    fn update_shard_map(&self, shard_map: ShardMap) -> Result<()>;
    fn get_shard_placements(&self) -> Result<HashMap<nodus_catalog::ShardId, String>>;
    fn update_shard_placements(
        &self,
        placements: &HashMap<nodus_catalog::ShardId, String>,
    ) -> Result<()>;
}

pub struct MemMetaStore {
    maps: RwLock<HashMap<TableId, ShardMap>>,
    placements: RwLock<HashMap<nodus_catalog::ShardId, String>>,
}

impl Default for MemMetaStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemMetaStore {
    pub fn new() -> Self {
        Self {
            maps: RwLock::new(HashMap::new()),
            placements: RwLock::new(HashMap::new()),
        }
    }
}

impl MetaStore for MemMetaStore {
    fn get_shard_map(&self, table_id: TableId) -> Result<ShardMap> {
        let guard = self.maps.read().unwrap();
        guard
            .get(&table_id)
            .cloned()
            .ok_or_else(|| ShardMapNotFound(table_id).into())
    }

    fn update_shard_map(&self, shard_map: ShardMap) -> Result<()> {
        let mut guard = self.maps.write().unwrap();
        guard.insert(shard_map.table_id, shard_map);
        Ok(())
    }

    fn get_shard_placements(&self) -> Result<HashMap<nodus_catalog::ShardId, String>> {
        Ok(self.placements.read().unwrap().clone())
    }

    fn update_shard_placements(
        &self,
        placements: &HashMap<nodus_catalog::ShardId, String>,
    ) -> Result<()> {
        *self.placements.write().unwrap() = placements.clone();
        Ok(())
    }
}

pub struct PersistentMetaStore {
    kv: Arc<dyn KvEngine>,
    projection: std::sync::Mutex<()>,
}

impl PersistentMetaStore {
    pub fn new(kv: Arc<dyn KvEngine>) -> Self {
        Self {
            kv,
            projection: Default::default(),
        }
    }

    fn key_for(table_id: TableId) -> Bytes {
        Bytes::from(format!("meta:shard_map:{}", table_id))
    }

    fn placements_key() -> Bytes {
        Bytes::from("meta:shard_placements")
    }

    fn persist(&self, key: Bytes, value: Bytes) -> Result<()> {
        let _guard = self
            .projection
            .lock()
            .expect("metadata projection lock poisoned");
        // The prior committed version reconstructs this write's identity on
        // replay, while later mutations receive new transaction IDs.
        let mut end = key.to_vec();
        end.push(0);
        let latest = self
            .kv
            .scan_limited(
                nodus_storage_api::KeyRange {
                    start: key.clone(),
                    end: end.into(),
                },
                u64::MAX,
                1,
            )?
            .next()
            .transpose()?
            .map_or(0, |row| row.version);
        let next = latest
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("metadata timestamp exhausted"))?;
        let txn = TxnId(uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            &[key.as_ref(), &latest.to_be_bytes()].concat(),
        ));
        let result = (|| {
            self.kv.write_intent_batch(
                txn,
                vec![nodus_storage_api::IntentOperation::Put { key, value }],
            )?;
            self.kv
                .commit(txn, next.max(nodus_storage_api::wallclock_micros()))?;
            Ok(())
        })();
        if result.is_err() {
            let _ = self.kv.abort(txn);
        }
        result
    }
}

impl MetaStore for PersistentMetaStore {
    fn get_shard_map(&self, table_id: TableId) -> Result<ShardMap> {
        let key = Self::key_for(table_id);
        let val = self.kv.get(&key, u64::MAX)?;
        if let Some(bytes) = val {
            let map: ShardMap = serde_json::from_slice(decode_meta(&bytes)?)?;
            Ok(map)
        } else {
            Err(ShardMapNotFound(table_id).into())
        }
    }

    fn update_shard_map(&self, shard_map: ShardMap) -> Result<()> {
        let key = Self::key_for(shard_map.table_id);
        let val = encode_meta(serde_json::to_vec(&shard_map)?);

        self.persist(key, val)
    }

    fn get_shard_placements(&self) -> Result<HashMap<nodus_catalog::ShardId, String>> {
        let key = Self::placements_key();
        let val = self.kv.get(&key, u64::MAX)?;
        if let Some(bytes) = val {
            let map: HashMap<nodus_catalog::ShardId, String> =
                serde_json::from_slice(decode_meta(&bytes)?)?;
            Ok(map)
        } else {
            Ok(HashMap::new())
        }
    }

    fn update_shard_placements(
        &self,
        placements: &HashMap<nodus_catalog::ShardId, String>,
    ) -> Result<()> {
        let key = Self::placements_key();
        let val = encode_meta(serde_json::to_vec(placements)?);

        self.persist(key, val)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_records_round_trip_through_the_envelope() {
        let encoded = encode_meta(serde_json::to_vec(&"payload").unwrap());
        // The stored bytes carry the versioned envelope...
        assert!(matches!(
            nodus_common::versioned::decode(&encoded),
            nodus_common::versioned::Envelope::Versioned {
                version: META_RECORD_VERSION,
                ..
            }
        ));
        // ...and decode recovers the original JSON payload.
        let value: String = serde_json::from_slice(decode_meta(&encoded).unwrap()).unwrap();
        assert_eq!(value, "payload");
    }

    #[test]
    fn legacy_unversioned_meta_records_still_decode() {
        let legacy = serde_json::to_vec(&"payload").unwrap();
        let value: String = serde_json::from_slice(decode_meta(&legacy).unwrap()).unwrap();
        assert_eq!(value, "payload");
    }

    #[test]
    fn unknown_meta_record_version_fails_loudly() {
        let future = nodus_common::versioned::encode(META_RECORD_VERSION + 1, b"{}");
        assert!(decode_meta(&future).is_err());
    }
}
