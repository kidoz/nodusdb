//! The fixed header is checked before trusting the payload size.
//! Its first four bytes are outside the lengths emitted by our v1 writers.
use super::*;
use anyhow::ensure;
use sha2::{Digest, Sha256};

pub(super) const MAGIC: u32 = u32::MAX;
pub(super) const HEADER: usize = 32;
pub(super) const MAX_BYTES: u32 = 512 * 1024 * 1024;

pub(super) fn header(
    length: u32,
    checksum: u32,
    segment: u64,
    offset: u64,
) -> anyhow::Result<[u8; HEADER]> {
    ensure!(
        length > 0 && length <= MAX_BYTES,
        "invalid WAL v2 frame size {length}"
    );
    let mut h = [0; HEADER];
    h[..4].copy_from_slice(&MAGIC.to_le_bytes());
    h[8..12].copy_from_slice(&length.to_le_bytes());
    h[12..16].copy_from_slice(&checksum.to_le_bytes());
    h[16..24].copy_from_slice(&segment.to_le_bytes());
    h[24..].copy_from_slice(&offset.to_le_bytes());
    let crc = crc32(&h[8..]);
    h[4..8].copy_from_slice(&crc.to_le_bytes());
    Ok(h)
}

pub(super) fn parse(
    h: &[u8; HEADER],
    expected: Option<u64>,
    offset: u64,
) -> anyhow::Result<(u32, u32, u64)> {
    ensure!(
        h[..4] == MAGIC.to_le_bytes() && h[4..8] == crc32(&h[8..]).to_le_bytes(),
        "WAL v2 header checksum mismatch"
    );
    let len = u32::from_le_bytes(h[8..12].try_into()?);
    let id = u64::from_le_bytes(h[16..24].try_into()?);
    ensure!(
        len > 0
            && len <= MAX_BYTES
            && id > 0
            && expected.is_none_or(|n| n == id)
            && h[24..] == offset.to_le_bytes(),
        "WAL v2 invalid length, segment or position"
    );
    Ok((len, u32::from_le_bytes(h[12..16].try_into()?), id))
}

/// Canonical final writes in bytewise key order. Put of an empty value is
/// distinct from deletion. Repeated writes and savepoints must be folded first.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct VerifiedCommit {
    pub txn_id: TxnId,
    pub commit_ts: Timestamp,
    pub count: u64,
    pub digest: [u8; 32],
}
impl VerifiedCommit {
    pub fn from_ordered<'a>(
        txn_id: TxnId,
        commit_ts: Timestamp,
        writes: impl IntoIterator<Item = (&'a [u8], Option<&'a [u8]>)>,
    ) -> Self {
        let mut hash = Sha256::new()
            .chain_update(b"NodusDB/commit/v2")
            .chain_update(txn_id.0.as_bytes())
            .chain_update(commit_ts.to_le_bytes());
        let mut count = 0;
        for (key, value) in writes {
            count += 1;
            hash.update((key.len() as u64).to_le_bytes());
            hash.update(key);
            hash.update([u8::from(value.is_some())]);
            if let Some(value) = value {
                hash.update((value.len() as u64).to_le_bytes());
                hash.update(value);
            }
        }
        Self {
            txn_id,
            commit_ts,
            count,
            digest: hash.finalize().into(),
        }
    }
}
