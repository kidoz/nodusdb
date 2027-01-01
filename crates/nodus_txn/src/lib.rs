use anyhow::Result;
use nodus_storage_api::{Timestamp, TxnId};
use serde::{Deserialize, Serialize};

/// Concurrency primitives for the transaction manager.
///
/// Under `--cfg loom` these resolve to loom's model-checked shims, letting the
/// concurrency-control locking in [`MemTxnManager`] be exhaustively verified by
/// the loom tests at the bottom of this file. In every normal build they are the
/// `std` primitives used in production, so the loom proof covers the real code
/// path rather than a separate model.
pub(crate) mod sync {
    #[cfg(loom)]
    pub(crate) use loom::sync::{Arc, RwLock};
    #[cfg(not(loom))]
    #[allow(unused_imports)] // `Arc` is only used by the loom tests.
    pub(crate) use std::sync::{Arc, RwLock};
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TxnState {
    Pending,
    Writing,
    Prepared,
    Committed,
    Aborted,
    Resolving,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TxnRecord {
    pub txn_id: TxnId,
    pub state: TxnState,
    pub read_ts: Timestamp,
    pub commit_ts: Option<Timestamp>,
    /// Keys written by this transaction.
    pub write_set: Vec<Vec<u8>>,
}

/// A hybrid logical clock: wall-clock-driven but strictly monotonic, and
/// mergeable with timestamps observed from other nodes so that timestamps stay
/// comparable cluster-wide (bounded by clock skew).
///
/// Timestamps are microseconds since the Unix epoch, with the HLC's logical
/// component expressed as extra microseconds: each event advances the clock by
/// at least one µs, so two events in the same wall-clock microsecond still get
/// distinct, increasing timestamps. Keeping the µs scale preserves the meaning
/// of `commit_ts` for PITR/WAL replay while guaranteeing monotonicity.
#[derive(Debug, Clone, Copy)]
pub struct HybridLogicalClock {
    /// The most recently issued timestamp.
    last: Timestamp,
}

impl Default for HybridLogicalClock {
    fn default() -> Self {
        Self::new()
    }
}

impl HybridLogicalClock {
    pub fn new() -> Self {
        Self { last: 0 }
    }

    fn wall_now() -> Timestamp {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64
    }

    /// Reads the current clock without advancing it: the larger of wall-clock
    /// now and the last issued timestamp. Used as the GC watermark when no
    /// transactions are in flight.
    pub fn now(&self) -> Timestamp {
        Self::wall_now().max(self.last)
    }

    /// Issues the next timestamp for a local event. Strictly greater than every
    /// timestamp this clock has issued, and ≥ wall-clock now.
    pub fn tick(&mut self) -> Timestamp {
        let next = Self::wall_now().max(self.last + 1);
        self.last = next;
        next
    }

    /// Merges a timestamp observed from another node (an HLC "receive" event):
    /// issues a fresh timestamp strictly greater than both the local last and
    /// the remote timestamp. Afterwards, locally issued timestamps order after
    /// the observed remote event.
    pub fn update(&mut self, remote: Timestamp) -> Timestamp {
        let next = Self::wall_now().max(self.last + 1).max(remote + 1);
        self.last = next;
        next
    }
}

/// Durably persists the clock's high-water mark so issued commit timestamps
/// never regress across a restart. Without this, the in-memory clock restarts
/// from `0`/wall-clock, and a clock that is behind the newest persisted
/// `commit_ts` (skew, fast restart, or a peer-advanced timestamp) would issue
/// new commits *below* existing committed MVCC versions — silently shadowing
/// them. Implemented by the server over its durable local engine.
pub trait TimestampStore: Send + Sync {
    /// Loads the last persisted reservation high-water mark, if any.
    fn load(&self) -> Result<Option<Timestamp>>;
    /// Durably stores a new reservation high-water mark.
    fn store(&self, watermark: Timestamp) -> Result<()>;
}

/// How far ahead of the latest issued timestamp each durable reservation
/// reaches (microseconds). This bounds persistence to roughly one durable write
/// per second of clock advancement (or per `RESERVATION_WINDOW` timestamps),
/// instead of an fsync per commit; on restart the clock resumes at least this
/// far past the last *issued* timestamp, never below it.
const RESERVATION_WINDOW: Timestamp = 1_000_000;

/// How far ahead of the local wall clock an observed remote timestamp may be
/// before it signals a misconfigured peer clock (microseconds — timestamps are
/// µs since epoch, so 500_000 is 500ms, matching CockroachDB's default max
/// clock offset). Exceeding the bound never refuses adoption (see the pinned
/// `update` semantics: a node that applied a far-ahead replicated commit must
/// keep issuing past it); it only raises an error-level log once per alarm.
pub const MAX_OBSERVED_CLOCK_SKEW_US: Timestamp = 500_000;

pub trait TxnManager: Send + Sync {
    fn begin_txn(&self) -> Result<TxnRecord> {
        self.begin_txn_at(u64::MAX)
    }
    /// Issue the initial snapshot and register its GC and conflict-check pin
    /// before releasing the records lock. A storage publication may bound it.
    fn begin_txn_at(&self, upper_bound: Timestamp) -> Result<TxnRecord>;
    /// Move the snapshot, GC pin and conflict-check boundary together.
    fn refresh_snapshot(&self, txn_id: TxnId, upper_bound: Timestamp) -> Result<Timestamp>;
    /// Tracks a write intent to enable OCC (Optimistic Concurrency Control) conflict detection.
    fn track_write(&self, txn_id: TxnId, key: Vec<u8>) -> Result<()>;
    /// Commits the transaction if no concurrent writes conflict.
    /// NodusDB uses Snapshot Isolation (OCC). Concurrent writes to the same key
    /// by a transaction that committed after our read_ts will abort this transaction.
    fn commit_txn(&self, txn_id: TxnId) -> Result<Timestamp>;
    /// SQL writes hold their intents during storage validation. This also
    /// detects commits made through a different transaction manager.
    fn commit_with_storage(
        &self,
        txn_id: TxnId,
        kv: &dyn nodus_storage_api::KvEngine,
    ) -> Result<Timestamp>;
    fn abort_txn(&self, txn_id: TxnId) -> Result<()>;

    /// The highest timestamp at or below which MVCC versions can be safely
    /// reclaimed: the oldest in-flight read timestamp, or the current clock when
    /// no transactions are active. Default is `0` (reclaim nothing).
    fn gc_watermark(&self) -> Timestamp {
        0
    }

    /// Reads the current clock without advancing it (the larger of wall-clock
    /// now and the last issued timestamp). Served to peers so they can converge
    /// their clocks on every exchange. Default `0` documents "no clock shared";
    /// observing `0` is a harmless no-op since the clock never regresses.
    fn clock_now(&self) -> Timestamp {
        0
    }

    /// Merges a timestamp observed from another node into the local clock so
    /// future timestamps order strictly after it (HLC receive). This is what
    /// keeps `read_ts`/`commit_ts` comparable across nodes once they exchange
    /// timestamps; cross-shard transactions (2PC) rely on it. Default: no-op.
    fn observe_timestamp(&self, _ts: Timestamp) {}

    /// Like [`Self::observe_timestamp`], but also extends the durable reservation
    /// so the observed timestamp survives a restart. Applied when a node ingests
    /// a replicated commit (e.g. a follower applying `CommitTxn`): once a node
    /// has durably stored a version at `ts`, it must never — even after a restart
    /// and leadership change — issue a commit timestamp at or below `ts`.
    /// Default: in-memory only (no persistence).
    fn observe_durable(&self, ts: Timestamp) -> Result<()> {
        self.observe_timestamp(ts);
        Ok(())
    }
}

// In-Memory MVP Implementation
use crate::sync::RwLock;
use std::collections::{BTreeSet, HashMap, VecDeque};

/// The clock plus the highest timestamp it has durably reserved. Issued
/// timestamps never exceed `reserved` without a preceding [`TimestampStore::store`].
struct ClockState {
    hlc: HybridLogicalClock,
    reserved: Timestamp,
    /// Whether an observed peer timestamp was last seen beyond
    /// [`MAX_OBSERVED_CLOCK_SKEW_US`]; bounds the skew alarm to one log per
    /// transition into (and out of) the alarmed state.
    skew_alarm: bool,
}

impl ClockState {
    /// Logs once when an observed peer timestamp crosses beyond the skew bound
    /// (suspected misconfigured peer clock), and once when observations return
    /// within bound. Adoption is unaffected — callers always adopt for safety.
    fn alarm_on_excessive_skew(&mut self, ts: Timestamp) {
        let bound = HybridLogicalClock::wall_now().saturating_add(MAX_OBSERVED_CLOCK_SKEW_US);
        if ts > bound {
            if !self.skew_alarm {
                self.skew_alarm = true;
                tracing::error!(
                    "observed peer timestamp {ts} exceeds local wall clock by more than \
                     {MAX_OBSERVED_CLOCK_SKEW_US}us — suspected misconfigured peer clock; \
                     adoption continues for safety"
                );
            }
        } else if self.skew_alarm {
            self.skew_alarm = false;
            tracing::info!("observed peer timestamps are within the clock-skew bound again");
        }
    }
}

struct ManagedTxn {
    record: TxnRecord,
    /// Each distinct write key needs only the earliest snapshot it used.
    write_snapshots: HashMap<Vec<u8>, Timestamp>,
    oldest_write: Option<Timestamp>,
}

#[derive(Default)]
struct Transactions {
    records: HashMap<TxnId, ManagedTxn>,
    // Co-located under the same lock as publication. Overwriting a key
    // supersedes all earlier conflict sources for that key.
    latest: HashMap<Vec<u8>, Timestamp>,
    readers: BTreeSet<(Timestamp, TxnId)>,
    writers: BTreeSet<(Timestamp, TxnId)>,
    finished: VecDeque<(Timestamp, TxnId)>,
}

impl Transactions {
    fn unpin(&mut self, id: TxnId) {
        let txn = &self.records[&id];
        self.readers.remove(&(txn.record.read_ts, id));
        if let Some(ts) = txn.oldest_write {
            self.writers.remove(&(ts, id));
        }
    }

    /// The commit clock advances under the table lock. Pop each obsolete
    /// conflict source once, without scanning open or still-pinned records.
    fn reap_finished(&mut self) {
        let floor = self
            .readers
            .first()
            .into_iter()
            .chain(self.writers.first())
            .map(|&(ts, _)| ts)
            .min();
        while let Some(&(ts, id)) = self.finished.front() {
            if floor.is_some_and(|pin| ts >= pin) {
                break;
            }
            self.finished.pop_front();
            if let Some(txn) = self.records.remove(&id) {
                for key in txn.write_snapshots.keys() {
                    if self.latest.get(key) == Some(&ts) {
                        self.latest.remove(key);
                    }
                }
            }
        }
    }
}

pub struct MemTxnManager {
    records: RwLock<Transactions>,
    clock: RwLock<ClockState>,
    persistence: Option<std::sync::Arc<dyn TimestampStore>>,
}

impl MemTxnManager {
    pub fn new() -> Self {
        Self {
            records: RwLock::new(Transactions::default()),
            clock: RwLock::new(ClockState {
                hlc: HybridLogicalClock::new(),
                reserved: 0,
                skew_alarm: false,
            }),
            persistence: None,
        }
    }

    /// Builds a manager whose clock is seeded from `store` and that durably
    /// reserves timestamp space ahead of issuance. The clock resumes at the
    /// larger of the persisted reservation and wall-clock now, so commit
    /// timestamps issued after a restart strictly exceed every commit timestamp
    /// issued before it.
    pub fn with_timestamp_store(store: std::sync::Arc<dyn TimestampStore>) -> Result<Self> {
        let persisted = store.load()?.unwrap_or(0);
        let last = persisted.max(HybridLogicalClock::wall_now());
        Ok(Self {
            records: RwLock::new(Transactions::default()),
            clock: RwLock::new(ClockState {
                hlc: HybridLogicalClock { last },
                reserved: persisted,
                skew_alarm: false,
            }),
            persistence: Some(store),
        })
    }

    /// Guarantees `ts` is covered by a durable reservation before it is handed
    /// out as a commit timestamp. Persists a new window only when crossing the
    /// current reservation, so the durable write is amortized.
    fn reserve_through(&self, clock: &mut ClockState, ts: Timestamp) -> Result<()> {
        if ts > clock.reserved {
            let new_reserved = ts.saturating_add(RESERVATION_WINDOW);
            if let Some(store) = &self.persistence {
                store.store(new_reserved)?;
            }
            clock.reserved = new_reserved;
        }
        Ok(())
    }
}

impl Default for MemTxnManager {
    fn default() -> Self {
        Self::new()
    }
}

impl TxnManager for MemTxnManager {
    fn begin_txn_at(&self, upper_bound: Timestamp) -> Result<TxnRecord> {
        // A read timestamp is a snapshot, never written as a durable version, so
        // it needs no reservation — only commit timestamps must survive restart.
        let mut guard = self
            .records
            .write()
            .map_err(|_| anyhow::anyhow!("transaction records lock poisoned, restart required"))?;
        let read_ts = {
            let mut clock = self.clock.write().map_err(|_| {
                anyhow::anyhow!("transaction clock lock poisoned, restart required")
            })?;
            clock.hlc.tick().min(upper_bound)
        };

        let txn_id = TxnId::new();
        let record = TxnRecord {
            txn_id,
            state: TxnState::Pending,
            read_ts,
            commit_ts: None,
            write_set: Vec::new(),
        };
        guard.readers.insert((read_ts, txn_id));
        guard.records.insert(
            txn_id,
            ManagedTxn {
                record: record.clone(),
                write_snapshots: HashMap::new(),
                oldest_write: None,
            },
        );
        Ok(record)
    }

    fn refresh_snapshot(&self, txn_id: TxnId, upper_bound: Timestamp) -> Result<Timestamp> {
        let mut records = self
            .records
            .write()
            .map_err(|_| anyhow::anyhow!("transaction records lock poisoned, restart required"))?;
        let record = records
            .records
            .get_mut(&txn_id)
            .filter(|r| matches!(r.record.state, TxnState::Pending | TxnState::Writing))
            .ok_or_else(|| anyhow::anyhow!("Transaction {} is not active", txn_id.0))?;
        let previous = record.record.read_ts;
        let next = self
            .clock
            .write()
            .map_err(|_| anyhow::anyhow!("transaction clock lock poisoned, restart required"))?
            .hlc
            .tick()
            .min(upper_bound);
        record.record.read_ts = next;
        records.readers.remove(&(previous, txn_id));
        records.readers.insert((next, txn_id));
        records.reap_finished();
        Ok(next)
    }

    fn track_write(&self, txn_id: TxnId, key: Vec<u8>) -> Result<()> {
        let mut guard = self
            .records
            .write()
            .map_err(|_| anyhow::anyhow!("transaction records lock poisoned, restart required"))?;
        let txn = guard
            .records
            .get_mut(&txn_id)
            .filter(|t| matches!(t.record.state, TxnState::Pending | TxnState::Writing))
            .ok_or_else(|| anyhow::anyhow!("Transaction {} is not active", txn_id.0))?;
        let ts = txn.record.read_ts;
        txn.write_snapshots
            .entry(key)
            .and_modify(|first| *first = (*first).min(ts))
            .or_insert(ts);
        if txn.oldest_write.is_none_or(|old| ts < old) {
            let previous = txn.oldest_write.replace(ts);
            if let Some(old) = previous {
                guard.writers.remove(&(old, txn_id));
            }
            guard.writers.insert((ts, txn_id));
        }
        Ok(())
    }

    fn commit_with_storage(
        &self,
        txn_id: TxnId,
        kv: &dyn nodus_storage_api::KvEngine,
    ) -> Result<Timestamp> {
        // Never hold the transaction table over ReadIndex or storage I/O.
        // Each session serializes its own writes with commit.
        let snapshots = {
            let guard = self.records.read().map_err(|_| {
                anyhow::anyhow!("transaction records lock poisoned, restart required")
            })?;
            let txn = guard
                .records
                .get(&txn_id)
                .ok_or_else(|| anyhow::anyhow!("unknown transaction {}", txn_id.0))?;
            txn.write_snapshots.clone()
        };
        if !snapshots.is_empty()
            && let Err(error) = kv.validate_write_snapshots(txn_id, &snapshots)
        {
            self.abort_txn(txn_id)?;
            return Err(error.into());
        }
        self.commit_txn(txn_id)
    }

    fn commit_txn(&self, txn_id: TxnId) -> Result<Timestamp> {
        let mut guard = self
            .records
            .write()
            .map_err(|_| anyhow::anyhow!("transaction records lock poisoned, restart required"))?;

        let record = guard
            .records
            .get(&txn_id)
            .ok_or_else(|| anyhow::anyhow!("Transaction {} not found", txn_id.0))?;
        if record.record.state != TxnState::Pending && record.record.state != TxnState::Writing {
            anyhow::bail!(
                "Cannot commit transaction in state {:?}",
                record.record.state
            );
        }
        // Each write must still be based on the version its statement saw.
        // Later READ COMMITTED statements may advance the reader's GC pin, but
        // cannot erase an earlier write's conflict with a concurrent commit.
        let conflict = record
            .write_snapshots
            .iter()
            .any(|(key, snapshot)| guard.latest.get(key).is_some_and(|ts| ts > snapshot));
        if conflict {
            guard.unpin(txn_id);
            guard.records.remove(&txn_id);
            guard.reap_finished();
            anyhow::bail!("Write-write conflict detected on key. Transaction aborted.");
        }

        // Issue the commit timestamp and ensure it is durably reserved before it
        // is returned (and thus before any version is written at it). If the
        // reservation cannot be persisted, the commit fails rather than risk a
        // timestamp that could regress after a crash.
        let commit_ts = {
            let mut clock = self.clock.write().map_err(|_| {
                anyhow::anyhow!("transaction clock lock poisoned, restart required")
            })?;
            let ts = clock.hlc.tick();
            self.reserve_through(&mut clock, ts)?;
            ts
        };

        guard.unpin(txn_id);
        guard.finished.push_back((commit_ts, txn_id));
        let Transactions {
            records, latest, ..
        } = &mut *guard;
        let record_mut = records
            .get_mut(&txn_id)
            .ok_or_else(|| anyhow::anyhow!("transaction {} disappeared", txn_id.0))?;
        for key in record_mut.write_snapshots.keys() {
            latest.insert(key.clone(), commit_ts);
        }
        record_mut.record.state = TxnState::Committed;
        record_mut.record.commit_ts = Some(commit_ts);
        // Bound the records map: reclaim finished transactions that can no longer
        // be a conflict source now that this commit advanced the timeline.
        guard.reap_finished();
        Ok(commit_ts)
    }

    fn abort_txn(&self, txn_id: TxnId) -> Result<()> {
        let mut guard = self
            .records
            .write()
            .map_err(|_| anyhow::anyhow!("transaction records lock poisoned, restart required"))?;
        match guard.records.get(&txn_id) {
            Some(record) if record.record.state == TxnState::Committed => {
                anyhow::bail!("Cannot abort already committed transaction");
            }
            Some(_) => {
                // An aborted transaction never participates in a conflict check,
                // so drop its record immediately rather than retaining it.
                guard.unpin(txn_id);
                guard.records.remove(&txn_id);
                guard.reap_finished();
                Ok(())
            }
            None => anyhow::bail!("Transaction {} not found", txn_id.0),
        }
    }

    fn gc_watermark(&self) -> Timestamp {
        // An interrupted writer may have left untracked readers. Pin all
        // history until restart and fail closed on every new transaction.
        let Ok(records) = self.records.read() else {
            return 0;
        };
        let oldest_active = records.readers.first().map(|&(ts, _)| ts);
        // Keep everything an active reader could still see; with no active txns,
        // the current clock lets GC reclaim all superseded versions.
        oldest_active.unwrap_or_else(|| self.clock.read().map_or(0, |clock| clock.hlc.now()))
    }

    fn clock_now(&self) -> Timestamp {
        self.clock.read().map_or(0, |clock| clock.hlc.now())
    }

    fn observe_timestamp(&self, ts: Timestamp) {
        // Advancing the clock here needs no reservation: nothing durable is
        // written at this timestamp, and the next commit that issues a value
        // past it will reserve before returning.
        let Ok(mut clock) = self.clock.write() else {
            return;
        };
        clock.alarm_on_excessive_skew(ts);
        clock.hlc.update(ts);
    }

    fn observe_durable(&self, ts: Timestamp) -> Result<()> {
        // A version was durably applied at `ts`, so the clock must resume past it
        // after a restart: advance and extend the reservation to cover `ts`.
        let mut clock = self
            .clock
            .write()
            .map_err(|_| anyhow::anyhow!("transaction clock lock poisoned, restart required"))?;
        clock.alarm_on_excessive_skew(ts);
        clock.hlc.update(ts);
        self.reserve_through(&mut clock, ts)
    }
}

// Regular unit tests use std locks and must not run under loom, where lock
// operations are only valid inside a `loom::model` closure.
#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn poisoned_manager_fails_closed_without_reclaiming_history() {
        for poison_clock in [false, true] {
            let manager = MemTxnManager::new();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if poison_clock {
                    let _clock = manager.clock.write().unwrap();
                    panic!("interrupted clock update");
                }
                let _records = manager.records.write().unwrap();
                panic!("interrupted table update");
            }));
            assert!(result.is_err());
            assert!(manager.begin_txn().is_err());
            assert_eq!(manager.gc_watermark(), 0);
            manager.observe_timestamp(10);
        }
    }

    #[test]
    fn test_txn_lifecycle() {
        let manager = MemTxnManager::new();
        let txn = manager.begin_txn().unwrap();
        assert_eq!(txn.state, TxnState::Pending);

        let commit_ts = manager.commit_txn(txn.txn_id).unwrap();
        assert!(commit_ts > txn.read_ts);

        // Aborting already committed should fail
        assert!(manager.abort_txn(txn.txn_id).is_err());
    }

    #[test]
    fn refresh_moves_gc_pin_and_preserves_earlier_write_conflicts() {
        let manager = MemTxnManager::new();
        let tx = manager.begin_txn().unwrap();
        let rival = manager.begin_txn().unwrap();
        manager.track_write(rival.txn_id, vec![1]).unwrap();
        let rival_commit = manager.commit_txn(rival.txn_id).unwrap();
        manager.track_write(tx.txn_id, vec![1]).unwrap();
        assert_eq!(manager.gc_watermark(), tx.read_ts);
        let refreshed = manager.refresh_snapshot(tx.txn_id, u64::MAX).unwrap();
        assert!(refreshed > rival_commit);
        assert_eq!(manager.gc_watermark(), refreshed);
        // A further commit runs record reclamation after the reader advanced.
        let other = manager.begin_txn().unwrap();
        manager.commit_txn(other.txn_id).unwrap();
        assert!(manager.commit_txn(tx.txn_id).is_err());
    }

    #[test]
    fn coincident_pins_and_repeated_writes_are_tracked_independently() {
        let manager = MemTxnManager::new();
        let a = manager.begin_txn_at(10).unwrap().txn_id;
        let b = manager.begin_txn_at(10).unwrap().txn_id;
        manager.abort_txn(a).unwrap();
        assert_eq!(manager.gc_watermark(), 10);
        let writer = manager.begin_txn().unwrap().txn_id;
        manager.track_write(writer, vec![1]).unwrap();
        let committed = manager.commit_txn(writer).unwrap();
        assert!(manager.track_write(writer, vec![2]).is_err());
        for _ in 0..1000 {
            manager.track_write(b, vec![1]).unwrap();
        }
        assert!(manager.refresh_snapshot(b, u64::MAX).unwrap() > committed);
        manager.track_write(b, vec![1]).unwrap();
        {
            let state = manager.records.read().unwrap();
            assert_eq!(state.records[&b].write_snapshots.len(), 1);
            assert!(state.writers.contains(&(10, b)));
            assert_eq!(state.finished.len(), 1);
        }
        assert!(manager.commit_txn(b).is_err());
        let state = manager.records.read().unwrap();
        assert!(state.readers.is_empty() && state.writers.is_empty());
        assert!(state.latest.is_empty() && state.finished.is_empty());
        assert!(state.records.is_empty());
    }

    #[test]
    fn reaping_an_older_writer_preserves_the_newest_conflict() {
        let manager = MemTxnManager::new();
        let oldest = manager.begin_txn().unwrap();
        let write = || {
            let txn = manager.begin_txn().unwrap();
            manager.track_write(txn.txn_id, b"k".to_vec()).unwrap();
            manager.commit_txn(txn.txn_id).unwrap();
        };
        write();
        let stale = manager.begin_txn().unwrap();
        write();
        manager.abort_txn(oldest.txn_id).unwrap();
        manager.track_write(stale.txn_id, b"k".to_vec()).unwrap();
        assert!(manager.commit_txn(stale.txn_id).is_err());
        write();
        assert!(manager.records.read().unwrap().latest.is_empty());
    }

    #[test]
    fn finished_transactions_are_reaped() {
        let manager = MemTxnManager::new();
        for _ in 0..50 {
            let t = manager.begin_txn().unwrap();
            manager.commit_txn(t.txn_id).unwrap();
        }
        for _ in 0..50 {
            let t = manager.begin_txn().unwrap();
            manager.abort_txn(t.txn_id).unwrap();
        }
        // Nothing is still open, so no record is retained.
        assert_eq!(manager.records.read().unwrap().records.len(), 0);

        // A committed record must be retained while an older reader is still
        // open — it could be a conflict source when that reader commits.
        let _reader = manager.begin_txn().unwrap(); // low read_ts, stays open
        let writer = manager.begin_txn().unwrap();
        manager.commit_txn(writer.txn_id).unwrap();
        assert_eq!(manager.records.read().unwrap().records.len(), 2);
    }

    #[test]
    fn clock_ticks_are_strictly_monotonic_within_a_microsecond() {
        // A tight burst issues many timestamps within the same wall-clock µs;
        // each must still be strictly greater than the last.
        let mut hlc = HybridLogicalClock::new();
        let mut prev = hlc.tick();
        for _ in 0..100_000 {
            let next = hlc.tick();
            assert!(
                next > prev,
                "clock went backwards or stalled: {next} <= {prev}"
            );
            prev = next;
        }
    }

    #[test]
    fn update_advances_strictly_past_a_remote_timestamp() {
        let mut hlc = HybridLogicalClock::new();
        let local = hlc.tick();
        let remote = local + 5_000_000_000; // far ahead of local wall clock
        let merged = hlc.update(remote);
        assert!(merged > remote, "merge must order after the remote event");
        assert!(
            hlc.tick() > merged,
            "subsequent ticks stay ahead of the merge"
        );
    }

    /// An in-memory [`TimestampStore`] standing in for the durable engine.
    #[derive(Clone, Default)]
    struct MockStore(std::sync::Arc<std::sync::Mutex<Option<Timestamp>>>);

    impl TimestampStore for MockStore {
        fn load(&self) -> Result<Option<Timestamp>> {
            Ok(*self.0.lock().unwrap())
        }
        fn store(&self, watermark: Timestamp) -> Result<()> {
            *self.0.lock().unwrap() = Some(watermark);
            Ok(())
        }
    }

    #[test]
    fn commit_timestamps_do_not_regress_across_restart() {
        let store = MockStore::default();

        // First "process": advance the clock far past wall time (as a peer HLC
        // would), commit, and capture the issued timestamp.
        let big_commit_ts = {
            let mgr =
                MemTxnManager::with_timestamp_store(std::sync::Arc::new(store.clone())).unwrap();
            let t = mgr.begin_txn().unwrap();
            let remote = t.read_ts + 10_000_000_000; // ~2.7 hours ahead of wall
            mgr.observe_timestamp(remote);
            let t2 = mgr.begin_txn().unwrap();
            let ts = mgr.commit_txn(t2.txn_id).unwrap();
            assert!(
                ts > remote,
                "commit must order after the observed remote ts"
            );
            // The issued commit ts must be durably covered by a reservation.
            assert!(store.0.lock().unwrap().unwrap() >= ts);
            ts
        };

        // "Restart": a fresh manager seeded from the same durable store. Without
        // persistence it would restart near wall-clock now — far below the
        // peer-advanced timestamp — and issue a regressing commit ts.
        let mgr = MemTxnManager::with_timestamp_store(std::sync::Arc::new(store.clone())).unwrap();
        let t = mgr.begin_txn().unwrap();
        let resumed = mgr.commit_txn(t.txn_id).unwrap();
        assert!(
            resumed > big_commit_ts,
            "commit timestamp regressed after restart: {resumed} <= {big_commit_ts}"
        );
    }

    #[test]
    fn durably_observed_timestamps_survive_restart() {
        let store = MockStore::default();

        // A follower applies a replicated commit far ahead of its wall clock.
        let applied_ts = {
            let mgr =
                MemTxnManager::with_timestamp_store(std::sync::Arc::new(store.clone())).unwrap();
            let base = mgr.begin_txn().unwrap().read_ts;
            let applied = base + 10_000_000_000; // ~2.7 hours ahead
            mgr.observe_durable(applied).unwrap();
            applied
        };
        // The reservation must cover the durably-applied timestamp.
        assert!(store.0.lock().unwrap().unwrap() >= applied_ts);

        // After "restart" and promotion to coordinator, the first issued commit
        // must order strictly after the timestamp it already applied.
        let mgr = MemTxnManager::with_timestamp_store(std::sync::Arc::new(store.clone())).unwrap();
        let t = mgr.begin_txn().unwrap();
        let commit = mgr.commit_txn(t.txn_id).unwrap();
        assert!(
            commit > applied_ts,
            "issued {commit} <= durably applied {applied_ts}"
        );
    }

    #[test]
    fn observed_timestamps_order_future_transactions_after_them() {
        let manager = MemTxnManager::new();
        let first = manager.begin_txn().unwrap();
        let remote = first.read_ts + 5_000_000_000;
        manager.observe_timestamp(remote);

        let next = manager.begin_txn().unwrap();
        assert!(
            next.read_ts > remote,
            "a read_ts issued after observing a remote ts must order after it"
        );
        let commit_ts = manager.commit_txn(next.txn_id).unwrap();
        assert!(commit_ts > next.read_ts);
    }

    /// A remote timestamp beyond the skew bound (a misconfigured peer clock)
    /// raises the error-level alarm but is still adopted: refusing it would let
    /// this node issue timestamps at or below versions a peer already durably
    /// committed at that timestamp. This pins "never refuse" for the
    /// beyond-bound case; the alarm itself is log-only (no assertion).
    #[test]
    fn observing_beyond_the_skew_bound_still_adopts() {
        let manager = MemTxnManager::new();
        let remote = manager.clock_now() + 10 * MAX_OBSERVED_CLOCK_SKEW_US;
        manager.observe_timestamp(remote);

        let next = manager.begin_txn().unwrap();
        assert!(
            next.read_ts > remote,
            "a beyond-bound observation must still advance the clock"
        );
        // `clock_now` reports the merged clock (≥ the adopted remote).
        assert!(manager.clock_now() > remote);

        // The same holds on the durable path.
        let durable = remote + 1_000_000;
        manager.observe_durable(durable).unwrap();
        assert!(
            manager.clock_now() > durable,
            "a beyond-bound durable observation must still advance the clock"
        );
    }
}

// Loom model-checked concurrency tests.
//
// These run under `--cfg loom` (see `just test-loom`) and exhaustively explore
// thread interleavings of `MemTxnManager`'s commit path to prove its
// snapshot-isolation / OCC invariants hold for the real production locking, not
// a hand-written model. The transactions are created sequentially on the main
// thread; only the conflicting work — `commit_txn` — runs concurrently, keeping
// the state space tractable.
#[cfg(all(test, loom))]
mod loom_tests {
    use super::*;
    use crate::sync::Arc;
    use loom::thread;

    /// Two transactions whose read snapshots overlap and that write the same
    /// key must not both commit: at most one may win, or a lost update would
    /// silently occur. Because the first committer's timestamp is always issued
    /// after both read timestamps, the loser is guaranteed to observe the
    /// conflict, so in fact *exactly* one wins under every interleaving.
    #[test]
    fn loom_conflicting_commits_exactly_one_wins() {
        loom::model(|| {
            let mgr = Arc::new(MemTxnManager::new());

            let t1 = mgr.begin_txn().unwrap();
            let t2 = mgr.begin_txn().unwrap();
            mgr.track_write(t1.txn_id, b"k".to_vec()).unwrap();
            mgr.track_write(t2.txn_id, b"k".to_vec()).unwrap();

            let (id1, id2) = (t1.txn_id, t2.txn_id);
            let m1 = Arc::clone(&mgr);
            let h = thread::spawn(move || m1.commit_txn(id1).is_ok());
            let ok2 = mgr.commit_txn(id2).is_ok();
            let ok1 = h.join().unwrap();

            assert!(
                ok1 ^ ok2,
                "write-write conflict invariant violated: ok1={ok1}, ok2={ok2}"
            );
        });
    }

    /// Transactions that touch disjoint keys never conflict, so both must commit
    /// regardless of how their commit critical sections interleave.
    #[test]
    fn loom_disjoint_commits_both_win() {
        loom::model(|| {
            let mgr = Arc::new(MemTxnManager::new());

            let t1 = mgr.begin_txn().unwrap();
            let t2 = mgr.begin_txn().unwrap();
            mgr.track_write(t1.txn_id, b"k1".to_vec()).unwrap();
            mgr.track_write(t2.txn_id, b"k2".to_vec()).unwrap();

            let (id1, id2) = (t1.txn_id, t2.txn_id);
            let m1 = Arc::clone(&mgr);
            let h = thread::spawn(move || m1.commit_txn(id1).is_ok());
            let ok2 = mgr.commit_txn(id2).is_ok();
            let ok1 = h.join().unwrap();

            assert!(ok1 && ok2, "disjoint commits must both succeed");
        });
    }

    /// The hybrid logical clock is ticked while holding the records write lock,
    /// so two commits that race must still be assigned distinct, monotonic
    /// commit timestamps — no two committed transactions may share a version.
    #[test]
    fn loom_concurrent_commits_get_distinct_timestamps() {
        loom::model(|| {
            let mgr = Arc::new(MemTxnManager::new());

            let t1 = mgr.begin_txn().unwrap();
            let t2 = mgr.begin_txn().unwrap();
            mgr.track_write(t1.txn_id, b"k1".to_vec()).unwrap();
            mgr.track_write(t2.txn_id, b"k2".to_vec()).unwrap();

            let (id1, id2) = (t1.txn_id, t2.txn_id);
            let m1 = Arc::clone(&mgr);
            let h = thread::spawn(move || m1.commit_txn(id1).unwrap());
            let ts2 = mgr.commit_txn(id2).unwrap();
            let ts1 = h.join().unwrap();

            assert_ne!(ts1, ts2, "concurrent commits shared a commit timestamp");
        });
    }
}
