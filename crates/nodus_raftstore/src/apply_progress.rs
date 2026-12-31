//! Couple the last commit of an entry to the applied pointer. A separate
//! internal transaction keeps the two timestamp domains independent and lets
//! startup remove a staged pointer without touching a user's prepared writes.
use super::*;

#[derive(Default)]
pub(crate) struct ApplyProgress<'a> {
    target: Option<(&'a RaftMetaStore, &'a StateMachine, LogId<u64>)>,
    pub(super) published: bool,
}

impl<'a> ApplyProgress<'a> {
    pub(super) fn new(
        meta: Option<&'a RaftMetaStore>,
        sm: &'a StateMachine,
        id: LogId<u64>,
    ) -> Self {
        Self {
            target: meta.map(|m| (m, sm, id)),
            published: false,
        }
    }

    /// Only call at the final durable publication of an accepted command.
    pub(crate) fn commit(&mut self, kv: &dyn KvEngine, txn: TxnId, ts: u64) -> KvResult<()> {
        if self.target.is_none() || !kv.atomic_commit_batch() {
            return kv.commit(txn, ts);
        }
        self.commit_batch(kv, vec![(txn, ts)])
    }

    pub(crate) fn commit_batch(
        &mut self,
        kv: &dyn KvEngine,
        mut commits: Vec<(TxnId, u64)>,
    ) -> KvResult<()> {
        let Some((meta, sm, id)) = self.target else {
            return kv.commit_batch(commits);
        };
        if !kv.atomic_commit_batch() {
            return kv.commit_batch(commits);
        }
        if self.published || !std::ptr::addr_eq(kv, meta.kv.as_ref()) {
            return Err(anyhow::anyhow!("invalid Raft apply publication target").into());
        }
        let bytes = serde_json::to_vec(&AppliedState {
            last_applied: Some(id),
            last_membership: sm.last_membership.clone(),
            last_purged: sm.last_purged,
        })
        .map_err(anyhow::Error::from)?;
        let marker = TxnId::new();
        let ts = meta.next_ts()?;
        // A conflict or missing intent on a control write is a storage error,
        // never the user's retryable conflict or a benign replay.
        kv.write_intent(
            marker,
            Bytes::from_static(RAFT_APPLIED_KEY),
            Bytes::from(encode_raft(bytes)),
        )
        .map_err(|e| anyhow::anyhow!("stage Raft applied pointer: {e}"))?;
        commits.push((marker, ts));
        #[cfg(test)]
        crash_tests::cut("staged", id.index);
        kv.commit_batch(commits)
            .map_err(|e| anyhow::anyhow!("publish Raft commit and applied pointer: {e}"))?;
        self.published = true;
        #[cfg(test)]
        crash_tests::cut("published", id.index);
        Ok(())
    }
}
