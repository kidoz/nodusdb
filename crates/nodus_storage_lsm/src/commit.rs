//! Concurrent callers share a WAL sync. Each waiter retains
//! its snapshot guard, so replacement cannot cross the enqueue/ack interval.
use super::*;
use nodus_storage_wal::VerifiedCommit;
use std::collections::BTreeSet;
use std::sync::mpsc::{self, SyncSender};

const MAX_GROUP: usize = 32;
pub(super) struct PendingCommit {
    txn: TxnId,
    ts: Timestamp,
    reply: SyncSender<Result<(), String>>,
}

pub(super) fn proof(
    rows: &BTreeMap<Bytes, VersionChain>,
    intents: &HashMap<TxnId, Vec<(Bytes, Timestamp)>>,
    txn: TxnId,
    ts: Timestamp,
) -> Result<VerifiedCommit> {
    let keys: BTreeSet<_> = intents
        .get(&txn)
        .into_iter()
        .flatten()
        .map(|(key, _)| key)
        .collect();
    let mut writes = Vec::with_capacity(keys.len());
    for key in keys {
        let v = rows
            .get(key)
            .and_then(VersionChain::active_intent)
            .filter(|v| v.txn_id == Some(txn))
            .context("missing WAL commit intent")?;
        writes.push((key.as_ref(), v.value.as_deref()));
    }
    Ok(VerifiedCommit::from_ordered(txn, ts, writes))
}

impl LsmKvEngine {
    pub(super) fn commit_one(&self, txn: TxnId, ts: Timestamp) -> KvResult<()> {
        if self.data_dir.is_none() {
            let _mutation = self.intent_mutation_lock.lock().unwrap();
            return self.publish_commits(&[(txn, ts)]);
        }
        let (reply, rx) = mpsc::sync_channel(1);
        {
            let mut queue = self.commit_queue.lock().unwrap();
            if queue.len() >= MAX_GROUP || queue.iter().any(|q| q.txn == txn) {
                drop(queue);
                let _mutation = self.intent_mutation_lock.lock().unwrap();
                return self.publish_commits(&[(txn, ts)]);
            }
            queue.push(PendingCommit { txn, ts, reply });
        }
        // No batching timer. The first caller to acquire the mutation lock
        // leads all requests queued during the preceding sync.
        let _mutation = self.intent_mutation_lock.lock().unwrap();
        if let Ok(result) = rx.try_recv() {
            return result.map_err(|msg| anyhow::anyhow!(msg).into());
        }
        let group = std::mem::take(&mut *self.commit_queue.lock().unwrap());
        let commits: Vec<_> = group.iter().map(|q| (q.txn, q.ts)).collect();
        let result = self.publish_commits(&commits);
        let reply = result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"));
        for q in group {
            let _ = q.reply.send(reply.clone());
        }
        result
    }

    /// The caller holds the mutation lock. Release all row locks before
    /// acquiring the WAL so rotation cannot deadlock with commit.
    pub(super) fn publish_commits(&self, commits: &[(TxnId, Timestamp)]) -> KvResult<()> {
        self.snapshot_available()?;
        if self.data_dir.is_some() {
            let record = {
                let rows = self.memtable.read().unwrap();
                let intents = self.intents.read().unwrap();
                let proofs = commits
                    .iter()
                    .map(|&(txn, ts)| proof(&rows, &intents, txn, ts))
                    .collect::<Result<Vec<_>>>()?;
                WalRecordV1::VerifiedCommitV2 { commits: proofs }
            };
            self.mutate_wal(|wal| {
                wal.append(WalRecord::V1(record))?;
                wal.sync()
            })?;
        }
        let mut rows = self.memtable.write().unwrap();
        let mut intents = self.intents.write().unwrap();
        for &(txn, ts) in commits {
            if let Some(keys) = intents.remove(&txn) {
                for (key, _) in keys {
                    if let Some(chain) = rows.get_mut(&key) {
                        let _ = chain.commit(txn, ts);
                    }
                }
            }
        }
        Ok(())
    }
}
