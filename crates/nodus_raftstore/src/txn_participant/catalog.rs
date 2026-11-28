//! Transfer complete catalog images through bounded Raft log entries.
//! Fragments are private intents. Prepare refuses an unfinished transfer.
use super::*;
use nodus_storage_api::{IntentOperation, catalog::*};

pub const CHUNK_BYTES: usize = 128 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Transfer {
    Part {
        ordinal: u32,
        bytes: Vec<u8>,
    },
    Install {
        len: u32,
        digest: [u8; 32],
        read_at: Option<u64>,
    },
    Discard,
}

pub fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn part_key(owner: Uuid, ordinal: u32) -> Bytes {
    [PART_PREFIX, owner.as_bytes(), &ordinal.to_be_bytes()]
        .concat()
        .into()
}

fn discard(kv: &dyn KvEngine, txn: TxnId) -> Result<()> {
    for key in kv.pending_intent_keys(txn) {
        if key.starts_with(PART_PREFIX) {
            kv.clear_intent_v6(txn, key)?;
        }
    }
    Ok(())
}

pub(super) fn apply(
    kv: &dyn KvEngine,
    cmd: &CommandV1,
    transfer: &Transfer,
) -> Result<ShardResponse> {
    let txn = TxnId(cmd.txn_id);
    match transfer {
        Transfer::Part { ordinal, bytes } => {
            if bytes.is_empty()
                || bytes.len() > CHUNK_BYTES
                || *ordinal as usize
                    >= nodus_storage_api::snapshot::SNAPSHOT_MEMORY_LIMIT.div_ceil(CHUNK_BYTES)
            {
                return Ok(reject("invalid catalog fragment size or ordinal"));
            }
            kv.write_intent(
                txn,
                part_key(cmd.txn_id, *ordinal),
                Bytes::copy_from_slice(bytes),
            )?;
        }
        Transfer::Install {
            len,
            digest: expected,
            read_at,
        } => {
            let len = *len as usize;
            if len == 0 || len > nodus_storage_api::snapshot::SNAPSHOT_MEMORY_LIMIT {
                return Ok(reject("invalid catalog image length"));
            }
            // A replay can follow publication of the two intents and a
            // partial cleanup. The full image identifies that exact replay.
            let installed = kv.own_intent_value(txn, SQL_STATE_KEY)?;
            if !installed.is_some_and(|v| v.len() == len && digest(&v) == *expected) {
                let mut image = Vec::with_capacity(len);
                for ordinal in 0..len.div_ceil(CHUNK_BYTES) {
                    let Some(part) =
                        kv.own_intent_value(txn, &part_key(cmd.txn_id, ordinal as u32))?
                    else {
                        return Ok(reject("catalog transfer is missing a fragment"));
                    };
                    if part.len() != CHUNK_BYTES.min(len - image.len()) {
                        return Ok(reject("catalog fragment length mismatch"));
                    }
                    image.extend_from_slice(&part);
                }
                if digest(&image) != *expected {
                    return Ok(reject("catalog fragment checksum mismatch"));
                }
                if let Some(error) = crate::catalog_apply::check_intent(
                    kv,
                    "shard-meta",
                    cmd.txn_id,
                    SQL_STATE_KEY,
                    Some(&image),
                    false,
                )? {
                    return Ok(reject(error));
                }
                // Recovery can encounter a prefix of a WAL batch. Log the
                // watermark first so a matching image proves it was installed.
                let mut ops = Vec::with_capacity(2);
                if let Some(ts) = read_at {
                    ops.push(IntentOperation::Delete {
                        key: read_at_key(cmd.txn_id, *ts).into(),
                    });
                }
                ops.push(IntentOperation::Put {
                    key: Bytes::from_static(SQL_STATE_KEY),
                    value: image.into(),
                });
                match kv.write_intent_batch(txn, ops) {
                    Ok(()) => {}
                    Err(nodus_storage_api::KvError::WriteConflict(_)) => {
                        return Ok(reject("catalog write conflict; retry transaction"));
                    }
                    Err(e) => return Err(e.into()),
                }
            } else if let Some(ts) = read_at {
                let marker: Bytes = read_at_key(cmd.txn_id, *ts).into();
                if !kv.pending_intent_keys(txn).contains(&marker) {
                    kv.delete_intent(txn, marker)?;
                }
            }
            discard(kv, txn)?;
        }
        Transfer::Discard => discard(kv, txn)?,
    }
    Ok(accepted())
}
