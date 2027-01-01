# Correctness invariants

Properties every change must preserve. They are listed here so a review can cite
them by name; the reasoning behind several of them lives in the
[explanation](../explanation/) pages.

## Transactions and storage

| Invariant | Meaning |
| --- | --- |
| Committed transactions survive | A transaction acknowledged as committed survives crash and restart. |
| Aborted transactions stay invisible | An aborted transaction never becomes visible, at any timestamp, before or after a crash. |
| Versions outlive their readers | MVCC versions are reclaimed only below the garbage-collection watermark. |
| Reads fail rather than lie | An unreadable source — a missing SSTable, an unavailable shard replica — fails the read instead of silently returning a shorter result. |

SQL transactions default to `READ COMMITTED`. Each statement reads one MVCC snapshot and sees its own transaction’s pending writes. `READ UNCOMMITTED` uses the same snapshots. `REPEATABLE READ` keeps the snapshot taken by the first query or data-changing statement through the end of the transaction. A write conflict can return SQLSTATE `40001` at the write or at commit. Through compatibility level 7, different coordinators can assign timestamps out of order. Unresolved foreign intents and clock skew can violate repeatability. Route transactions needing fixed snapshot ordering through a single coordinator at those levels.

After [read-fence-v8 finalization](../explanation/upgrade-authority.md#fixed-sql-snapshots-read-fence-v8), a new fixed snapshot is ordered against the meta group's tracked commit decisions. A pending decision blocks acquisition until all participants have acknowledged it. A writer whose timestamp falls at or below an established fence must retry. Either conflict can return SQLSTATE `40001`. Retry the whole transaction.

Before a SQL write commits, the coordinator checks the latest committed version of each tracked key against its earliest write snapshot. A newer put or delete causes a serialization failure. The writer holds its intents during this check. On Raft, a quorum read barrier brings the participant view up to date for each affected group. This adds a round trip per participant group and depends on comparable transaction timestamps. It does not provide serializable predicate reads.

SQL writers record conflicting UNIQUE and foreign key checks as deletes of
reserved `constraint:v1:` keys in the same transaction. Each key identifies the
constraint and a digest of its equality values. A child insert and the removal
of its parent contend on the same key. Two child inserts referencing the same
parent can also conflict. Retry the whole transaction on `40001`. Ordinary
unique indexes still permit distinct NULLs. Existing rows need no backfill
and the index layout stays unchanged. All coordinators must run the new code
for this protection to apply. The timestamp and retention requirements above
also apply to these records.

Point reads and scans choose the greatest visible committed timestamp across the memtable and SSTables. A visible deletion at that timestamp hides older values even when those values reached a newer layer.

Requesting `SERIALIZABLE` isolation or issuing `LOCK TABLE` inside a transaction returns SQLSTATE `0A000`. Applications can use that code to detect these unsupported operations.

After finalizing `transactional-ddl-v6`, a SQL transaction can create, alter or drop catalog objects, modify rows and build indexes. The issuing session sees its own changes. Other sessions read the committed catalog and rows at their statement snapshot. Rollback, disconnect and rollback to a savepoint discard the corresponding changes. Sequence creation and restart participate in the transaction. Ordinary `nextval` calls on an existing sequence still consume values across rollback.

The catalog image is a single shared resource. DDL that overlaps another transaction’s row writes, including writes to a different table, can return `40001`. Retry the transaction with a fresh snapshot. Publication on sharded tables resolves data participants before publishing the catalog and index entries. During publication readers use the pre-DDL snapshot. Raft transfers large catalog images in 128 KiB fragments. The encoded image must fit the 128 MiB snapshot limit. Before level 6, catalog mutations in explicit transactions and multi-statement batches return `0A000`. [Upgrade authority](../explanation/upgrade-authority.md)

## Backup and recovery

| Invariant | Meaning |
| --- | --- |
| A `COMPLETE` backup is restorable | Completion is only signalled once every object exists and verifies. |
| A failed backup is never advertised as restorable | Partial uploads and pending manifests are excluded from listings. |

## Replication and sharding

| Invariant | Meaning |
| --- | --- |
| Leaders do not acknowledge unreplicated writes | A Raft leader acknowledges a committed write only after replication requirements are met. |
| Shard operations neither lose nor duplicate keys | Split, merge, and move preserve a contiguous, non-overlapping cover of the key space. |

## Catalog, formats, and upgrades

| Invariant | Meaning |
| --- | --- |
| Catalog changes are transactional and versioned | A DDL change is atomic and carries a version. |
| New binaries read old persistent formats | Format changes add versioned fields and a documented migration path. |
| Mixed-version clusters do not enable irreversible formats early | An irreversible format becomes active only after cluster finalization. |

## Security

| Invariant | Meaning |
| --- | --- |
| Admin and web actions are authorized and audited | Every privileged action passes the authorization path and emits an audit event. |

## Compatibility surfaces

A change touching any of the following is a compatibility surface, and must add
or update version fields and document migration behaviour:

- storage engine on-disk layout;
- write-ahead log records;
- SSTable format;
- catalog records;
- Raft messages and commands;
- backup metadata and manifests;
- network protocol records.
