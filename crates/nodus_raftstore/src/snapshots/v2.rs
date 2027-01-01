//! Bounded NSNP v2 codec: complete MVCC chains, identity, metadata and checksum.
use super::*;
use nodus_storage_api::SnapshotValue;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{Read, Take};

/// Supplied by a trusted, durable cluster-version/capability authority. The
/// server uses the replicated meta authority; v1 remains the default until
/// explicit verified finalization.
/// Reports must cover every current voter and learner, including joint membership.
pub trait SnapshotCompatibility: Send + Sync {
    fn finalized_cluster_version(&self) -> anyhow::Result<u64>;
    fn member_snapshot_versions(&self) -> anyhow::Result<BTreeMap<u64, u16>>;
}

#[derive(Serialize, Deserialize)]
struct Header {
    group: String,
    meta: NodusSnapshotMeta,
    catalog: bool,
}

pub(super) fn permitted(store: &NodusRaftStore, sm: &StateMachine) -> anyhow::Result<bool> {
    let Some(provider) = &store.snapshot_compatibility else {
        return Ok(false);
    };
    if provider.finalized_cluster_version()? < 2 {
        return Ok(false);
    }
    let formats = provider.member_snapshot_versions()?;
    let members: Vec<_> = sm
        .last_membership
        .membership()
        .nodes()
        .map(|(id, _)| *id)
        .collect();
    Ok(!members.is_empty()
        && members
            .iter()
            .all(|id| formats.get(id).is_some_and(|v| *v >= 2)))
}

pub(super) fn canonicalize(rows: &mut [SnapshotRow]) -> anyhow::Result<()> {
    for row in rows {
        row.versions.sort_by_key(|v| std::cmp::Reverse(v.version));
        row.versions.dedup();
        row.versions.dedup_by(|next, previous| {
            !next.is_intent
                && !previous.is_intent
                && next.version == previous.version
                && next.value == previous.value
        });
        validate_chain(row)?;
    }
    Ok(())
}

fn validate_chain(row: &SnapshotRow) -> anyhow::Result<()> {
    anyhow::ensure!(!row.versions.is_empty(), "empty snapshot version chain");
    let mut previous = None;
    let mut intents = 0;
    for value in &row.versions {
        anyhow::ensure!(
            previous.is_none_or(|p| p > value.version),
            "duplicate or unordered MVCC timestamp on key {:?}: previous={previous:?}, current={}, txn={:?}, intent={}",
            row.key,
            value.version,
            value.txn_id,
            value.is_intent,
        );
        previous = Some(value.version);
        if value.is_intent {
            intents += 1;
            anyhow::ensure!(
                value.txn_id.is_some() && value.version == u64::MAX,
                "invalid snapshot intent identity/timestamp"
            );
        } else {
            anyhow::ensure!(
                value.version != u64::MAX,
                "committed snapshot timestamp is reserved"
            );
        }
    }
    anyhow::ensure!(intents <= 1, "conflicting snapshot intents");
    Ok(())
}

/// Stream the frozen NSNP v2 framing into the staged artifact. The
/// checksum covers every byte except its own trailer, exactly as on read.
struct Encoder<'a> {
    writer: &'a mut BufWriter<tokio::fs::File>,
    digest: Sha256,
    remaining: usize,
}

impl Encoder<'_> {
    async fn raw(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or(nodus_storage_api::snapshot::SnapshotTooLarge)?;
        self.digest.update(bytes);
        artifact(self.writer.write_all(bytes).await, "write snapshot")?;
        Ok(())
    }

    async fn integer(&mut self, n: u64) -> anyhow::Result<()> {
        self.raw(&n.to_be_bytes()).await
    }

    async fn blob(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        self.integer(bytes.len() as u64).await?;
        self.raw(bytes).await
    }
}

pub(super) async fn encode(
    writer: &mut BufWriter<tokio::fs::File>,
    group: &str,
    meta: &NodusSnapshotMeta,
    catalog: bool,
    rows: &[SnapshotRow],
) -> anyhow::Result<()> {
    let mut out = Encoder {
        writer,
        digest: Sha256::new(),
        remaining: SNAPSHOT_MEMORY_LIMIT - 32,
    };
    out.raw(b"NSNP\0\x02").await?;
    out.blob(&serde_json::to_vec(&Header {
        group: group.into(),
        meta: meta.clone(),
        catalog,
    })?)
    .await?;
    out.integer(rows.len() as u64).await?;
    for row in rows {
        validate_chain(row)?;
        out.blob(&row.key).await?;
        out.integer(row.versions.len() as u64).await?;
        for v in &row.versions {
            out.integer(v.version).await?;
            let flags = u8::from(v.value.is_some())
                | (u8::from(v.txn_id.is_some()) << 1)
                | (u8::from(v.is_intent) << 2);
            out.raw(&[flags]).await?;
            if let Some(txn) = v.txn_id {
                out.raw(txn.0.as_bytes()).await?;
            }
            if let Some(value) = &v.value {
                out.blob(value).await?;
            }
        }
    }
    artifact(
        out.writer.write_all(&out.digest.finalize()).await,
        "write snapshot checksum",
    )?;
    Ok(())
}

// Hash exactly the bytes consumed by the parser. The Take boundary keeps
// lengths inside the payload and excludes the checksum from the digest.
struct Payload<R> {
    source: R,
    hash: Sha256,
}

impl<R: Read> Read for Payload<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.source.read(buf)?;
        self.hash.update(&buf[..n]);
        Ok(n)
    }
}

fn integer(input: &mut impl Read) -> anyhow::Result<u64> {
    let mut bytes = [0; 8];
    input.read_exact(&mut bytes)?;
    Ok(u64::from_be_bytes(bytes))
}

fn blob(input: &mut Take<impl Read>) -> anyhow::Result<Vec<u8>> {
    let size = integer(input)?;
    anyhow::ensure!(size <= input.limit(), "truncated snapshot field");
    let mut bytes = vec![0; usize::try_from(size)?];
    input.read_exact(&mut bytes)?;
    Ok(bytes)
}

pub(super) fn decode(
    source: impl Read,
    length: u64,
    group: &str,
    meta: &NodusSnapshotMeta,
) -> anyhow::Result<(bool, Vec<SnapshotRow>)> {
    anyhow::ensure!(
        (6 + 8 + 8 + 32..=SNAPSHOT_MEMORY_LIMIT as u64).contains(&length),
        "invalid snapshot size"
    );
    let mut input = Payload {
        source,
        hash: Sha256::new(),
    }
    .take(length - 32);
    let mut prefix = [0; 6];
    input.read_exact(&mut prefix)?;
    anyhow::ensure!(&prefix == b"NSNP\0\x02", "unsupported snapshot format");
    let header: Header = serde_json::from_slice(&blob(&mut input)?)?;
    anyhow::ensure!(header.group == group, "snapshot group identity mismatch");
    anyhow::ensure!(
        &header.meta == meta,
        "snapshot metadata does not match payload"
    );
    let count = integer(&mut input)?;
    anyhow::ensure!(count <= input.limit() / 16, "invalid snapshot row count");
    let mut rows = Vec::new();
    let mut size = 0usize;
    for _ in 0..count {
        let key = Bytes::from(blob(&mut input)?);
        let count = integer(&mut input)?;
        anyhow::ensure!(
            count > 0 && count <= input.limit() / 9,
            "invalid snapshot version count"
        );
        let mut versions = Vec::new();
        size = size.saturating_add(key.len());
        for _ in 0..count {
            let version = integer(&mut input)?;
            let mut flags = [0];
            Read::read_exact(&mut input, &mut flags)?;
            anyhow::ensure!(flags[0] & !7 == 0, "invalid snapshot version flags");
            let txn_id = if flags[0] & 2 != 0 {
                let mut bytes = [0; 16];
                Read::read_exact(&mut input, &mut bytes)?;
                Some(TxnId(uuid::Uuid::from_bytes(bytes)))
            } else {
                None
            };
            let value = if flags[0] & 1 != 0 {
                Some(blob(&mut input)?)
            } else {
                None
            };
            size = size.saturating_add(64 + value.as_ref().map_or(0, Vec::len));
            anyhow::ensure!(
                size <= SNAPSHOT_MEMORY_LIMIT,
                "snapshot exceeds checkpoint memory limit"
            );
            versions.push(SnapshotValue {
                value,
                version,
                txn_id,
                is_intent: flags[0] & 4 != 0,
            });
        }
        let row = SnapshotRow { key, versions };
        validate_chain(&row)?;
        rows.push(row);
    }
    anyhow::ensure!(input.limit() == 0, "trailing snapshot records");
    let Payload { mut source, hash } = input.into_inner();
    let mut expected = [0; 32];
    source.read_exact(&mut expected)?;
    anyhow::ensure!(
        hash.finalize().as_slice() == expected,
        "snapshot checksum mismatch"
    );
    anyhow::ensure!(source.read(&mut [0])? == 0, "trailing snapshot bytes");
    Ok((header.catalog, rows))
}
