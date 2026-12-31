//! Admission for the existing JSON transport, including older peers.
use crate::ShardCommand;
use std::io::{self, Write};

pub(crate) const BODY_LIMIT: usize = 2 * 1024 * 1024;
// Single-entry AppendEntries has fixed fields (node IDs, term and indices).
// Reserve more than their maximum JSON representation even at u64::MAX.
const MAX_COMMAND: usize = BODY_LIMIT - 4096;

/// Target raw payload for the batch builder. Allow four JSON bytes per octet
/// and extra room for 256 operation wrappers. Admission still checks the wire size.
pub const WRITE_BATCH_TARGET: usize = 480 * 1024;

struct Budget(usize);
impl Write for Budget {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0 = self.0.checked_sub(data.len()).ok_or_else(|| {
            io::Error::other(
                "Raft proposal exceeds the 2 MiB append request budget; reduce row or command size",
            )
        })?;
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl ShardCommand {
    /// Reject unreplicable commands before the leader appends an entry. A
    /// follower's 413 response can split batches, never an individual entry.
    pub fn check_proposal_size(&self) -> anyhow::Result<()> {
        serde_json::to_writer(Budget(MAX_COMMAND), self)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NodusTypeConfig, migration::EpochIntentOperationV1};
    use openraft::{
        CommittedLeaderId, Entry, EntryPayload, LogId, Vote, raft::AppendEntriesRequest,
    };
    #[test]
    fn wire_budget_includes_envelope_and_operation_overhead() {
        let id = LogId::new(CommittedLeaderId::new(u64::MAX, u64::MAX), u64::MAX);
        let command = ShardCommand::EpochWriteBatchV1 {
            txn_id: uuid::Uuid::new_v4(),
            epoch: u64::MAX,
            operations: (0..256)
                .map(|_| EpochIntentOperationV1::Put {
                    key: vec![255; 16],
                    value: vec![255; WRITE_BATCH_TARGET / 256 - 16],
                })
                .collect(),
        };
        command.check_proposal_size().unwrap();
        let request = AppendEntriesRequest::<NodusTypeConfig> {
            vote: Vote::new_committed(u64::MAX, u64::MAX),
            prev_log_id: Some(id),
            leader_commit: Some(id),
            entries: vec![Entry {
                log_id: id,
                payload: EntryPayload::Normal(command),
            }],
        };
        assert!(serde_json::to_vec(&request).unwrap().len() < BODY_LIMIT);
        let large = ShardCommand::PutIntent {
            txn_id: uuid::Uuid::new_v4().to_string(),
            key: b"k".to_vec(),
            value: vec![b'a'; 768 * 1024],
            shard_id: None,
        };
        assert!(
            large
                .check_proposal_size()
                .unwrap_err()
                .to_string()
                .contains("2 MiB")
        );
    }
}
