//! Shared on-disk keys for the catalog and its SQL transaction guards.
use uuid::Uuid;

pub const STATE_KEY: &[u8] = b"\0catalog\0state";
/// Separate timestamp domain from legacy replica-local catalog saves. A
/// follower replaying an old log months later must not hide a SQL commit.
pub const SQL_STATE_KEY: &[u8] = b"\0catalog\0sql_state";
pub const PART_PREFIX: &[u8] = b"\0catalog\0part/";
pub const WRITER_PREFIX: &[u8] = b"\0catalog\0writer/";
pub const READ_AT_PREFIX: &[u8] = b"\0catalog\0read_at/";
/// Highest SQL snapshot protected against future meta commit decisions.
pub const READ_FENCE_KEY: &[u8] = b"\0catalog\0read_fence";
pub const LAST_WRITE_KEY: &[u8] = b"\0catalog\0last_write";

pub fn read_fence(kv: &dyn crate::KvEngine) -> anyhow::Result<u64> {
    let Some(value) = kv.get(READ_FENCE_KEY, u64::MAX)? else {
        return Ok(0);
    };
    Ok(u64::from_be_bytes(value.as_ref().try_into()?))
}

pub fn writer_key(txn: Uuid) -> Vec<u8> {
    [WRITER_PREFIX, txn.as_bytes()].concat()
}

pub fn read_at_key(txn: Uuid, snapshot: u64) -> Vec<u8> {
    [READ_AT_PREFIX, &snapshot.to_be_bytes(), txn.as_bytes()].concat()
}

pub fn read_at_owner(key: &[u8]) -> Option<(u64, Uuid)> {
    let suffix = key.strip_prefix(READ_AT_PREFIX)?;
    if suffix.len() != 24 {
        return None;
    }
    let snapshot = u64::from_be_bytes(suffix[..8].try_into().ok()?);
    let owner = Uuid::from_slice(&suffix[8..]).ok()?;
    Some((snapshot, owner))
}

/// Read the SQL image at the requested snapshot, falling back to the original
/// image before the first level-six publication. That baseline froze at
/// finalization and carries a replica-local timestamp unrelated to SQL time.
pub fn read_at(kv: &dyn crate::KvEngine, ts: u64) -> anyhow::Result<Option<bytes::Bytes>> {
    match kv.get(SQL_STATE_KEY, ts)? {
        Some(bytes) => Ok(Some(bytes)),
        None => kv.get(STATE_KEY, u64::MAX),
    }
}

pub fn latest_version(kv: &dyn crate::KvEngine) -> anyhow::Result<u64> {
    key_version(kv, SQL_STATE_KEY)
}

/// Read one key's MVCC timestamp without traversing neighboring records.
pub fn key_version(kv: &dyn crate::KvEngine, key: &[u8]) -> anyhow::Result<u64> {
    let mut end = key.to_vec();
    end.push(0);
    Ok(kv
        .scan_limited(
            crate::KeyRange {
                start: bytes::Bytes::copy_from_slice(key),
                end: end.into(),
            },
            u64::MAX,
            1,
        )?
        .next()
        .transpose()?
        .map_or(0, |row| row.version))
}
