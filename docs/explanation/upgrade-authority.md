# Cluster upgrade authority

The production server starts at compatibility level 1 and enables NSNP v2,
shard migration, write batching, tracked transactions, transactional DDL,
conditional rebalance and fixed snapshot fences only after their explicit, verified
finalizations. The sequential targets are **`snapshot-v2`**, **`migration-v3`**,
**`write-batching-v4`**, **`transaction-authority-v5`**, **`transactional-ddl-v6`**,
**`placement-cas-v7`** and **`read-fence-v8`**. Meta membership is frozen while an upgrade is in
flight; after finalization, verified additive admission can introduce new
voters. Feature finalization does not establish general rolling-binary or
executable-downgrade compatibility.

## Authority and evidence

The meta group replicates `UpgradeControlV1` operations with an expected state
revision, exact applied membership (including its log ID), a fresh UUID challenge,
and capability reports. Start, refresh, finalize and rollback commit a version 1
JSON record at `\x01upgrade/v1/state`. Its revision is the applying log index.
On LSM the authority record commits with the applied pointer before
acknowledgement. Replay of older separate writes recognizes an already
committed revision. Storage errors stop apply;
validation errors return a failed command result. Startup and snapshots reject
corrupt/unknown authority records, and snapshot installation cannot lower the
revision or finalized level or omit an existing authority record.

Status uses a leader ReadIndex barrier and reads durable state directly. Followers
return an actionable error; send upgrade operations to the meta leader. The old
in-memory coordinator is no longer part of server or state-machine wiring.
Legacy `UpgradeStart`/node-name/finalize commands cannot activate features, and
all upgrade commands are rejected by generic `/raft/{group}/write` ingress —
which itself requires the admin bearer token on the public listener, or a
cluster-CA client certificate on the dedicated peer listener.
The authorized admin service submits directly to its verified local leader.

The leader probes every voter and learner at its applied membership address.
Remote probes require the configured peer mTLS transport: only the cluster CA
is trusted, server hostname verification remains enabled, redirects are disabled,
and HTTP downgrade is prohibited. Reports must echo the fresh challenge and
match the requested numeric node ID, supported authority version and snapshot
version. Activation also requires `migration_version >= 4` for level 3 and
`write_batch_version >= 4` for level 4, and authenticated
`txn_authority_version >= 1` for level 5 and version 2 for level 6.
Level 7 additionally requires `migration_version >= 5`.
Missing, duplicate, unknown, stale or
incompatible reports cannot enable the requested target. Start also probes every
member, because every recipient must already read the new authority command
before it enters the Raft log.

This assumes trusted, non-Byzantine cluster peers and correct CA/certificate
issuance. The protocol binds a certificate-validated endpoint to its reported ID;
it does not add a node-ID certificate extension or remote binary attestation.
Tests use a shared test certificate across loopback nodes. Actual deployments
must protect peer identities and their issuance process.

Preflight reports observe pending user intents, unresolved meta 2PC decisions and
migration records on each node. Start/finalize require all reports ready. Physical
node-local Raft/clock records, including those inside shard namespaces, are excluded
from the intent check. These observations are replicated in the command: apply
never makes a consensus decision from each replica's unrelated local shard state.
Preflight is a readiness observation, not a distributed transaction fence. Snapshot
v2 itself can retain intents accepted after the observation. Migration activation
continues to require its separate recovery and retention prerequisites.

## Operator flow

Use the existing authenticated `/api/v1/upgrade` API on the meta leader:

1. `GET /api/v1/upgrade` to inspect phase, revision, cluster level, membership,
   reports, the next target, and the `mvcc_snapshots`, `migration_v3`,
   `write_batching`, `transaction_authority`, `transactional_ddl`, `placement_cas` and `read_fence` feature gates.
2. `POST /api/v1/upgrade/start?target=snapshot-v2` to verify readers and persist
   `RollingNodes`. After level 2 is finalized, use `target=migration-v3`; after
   level 3 is finalized, use `target=write-batching-v4`; after level 4, use
   `target=transaction-authority-v5`, then `target=transactional-ddl-v6`,
   `target=placement-cas-v7` and finally `target=read-fence-v8`. Skipping a target or
   supplying any other target string is rejected.
3. `POST /api/v1/upgrade/node-upgraded?node=<numeric-member-id>` to refresh reports
   from **all** members and persist `ReadyToFinalize`. The name supplied by the
   caller is not evidence that a binary was upgraded.
4. `POST /api/v1/upgrade/finalize` to run fresh verification and commit the next
   cluster-compatibility level. Existing authorized admin middleware continues
   to enforce permission and audit.

Rollback before the first finalization clears the session/reports, keeps a newer revision
and returns to level 1. It is rejected once an admission ledger exists, because
returning to the initial idle state would strand that ledger. Start is likewise
rejected while member admission is pending. A completed admission ledger remains
unchanged and valid as an ancestor of later finalized authority revisions.
Finalization closes rollback permanently, including while a later upgrade is
in flight. Repeated/stale commands cannot reset the phase or
reuse an old challenge. The current admin service refuses rollback across any
finalized level before proposing a command. Version-1 apply keeps the historical
level-2/3 rollback result so mixed readers cannot diverge; older leaders still
have that unsafe admin path. Do not request later-upgrade rollback through an
older coordinator. The level-5 reader fence permits replicated refusal while
upgrading from level 4, when every member must already support the new target. A timed-out operation has an uncertain outcome; inspect
status before retrying. Membership changes during probing invalidate the
operation at apply. Joint membership cannot start/finalize.

## Shard migration (`migration-v3`)

The authority accepts **`migration-v3`** only after level 2 is finalized, and
finalizing it commits cluster-compatibility level 3. Every level-2 rule applies
unchanged — stale-revision CAS, frozen membership, fresh session challenge,
drained-intent/2PC/migration preflight, and a report from every voter and
learner. Every step toward level 3 additionally requires each member to report
`migration_version >= 4` (this binary reports 4). The field is an optional
serde-defaulted capability like `admission_version`: old readers ignore it, and
base-authority transitions clear it before persisting, so old and new readers
persist byte-identical records. A `Finalized` authority accepts only a fresh
`Start` toward the next level while one exists; rollback and repeated
finalize/refresh stay closed. Snapshot installation still rejects any revision
or level rollback and any post-finalization mutation.

Level 3 unlocks the migration protocol spine: the router submission gate and
the mTLS peer-listener ingress open for migration-protocol commands, the
meta-leader journal-discovery worker resumes interrupted operations, and shard
**init** (`POST /api/v1/shards/{table}/init`), **split**
(`POST /api/v1/shards/{table}/split`), **merge**
(`POST /api/v1/shards/{table}/merge`), and **rebalance**
(`POST /api/v1/shards/{table}/rebalance`, a guarded atomic placements write —
groups replicate roster-wide, so no bytes move) are enabled. Status reports a
`migration_v3` feature gate (`cluster_version >= 3`). See the activation design
in the [shard migration protocol](shard-migration-protocol.md).

## Write batching (`write-batching-v4`)

The authority accepts **`write-batching-v4`** only after level 3 is finalized.
Start, refresh, and finalize toward level 4 all require a fresh report with
`write_batch_version >= 4` from every voter and learner; this binary reports 4.
The optional capability is cleared from persisted base-authority reports in the
same way as `migration_version`. Finalization sets `cluster_version` to 4 and
opens the `write_batching` gate. Before that point, the router continues to emit
legacy single-write and single-commit commands, and LSM continues to emit legacy
single-transaction WAL commit records. Finalization closes rollback.

`EpochWriteBatchV1` groups one transaction's put and delete intents by Raft group
and epoch. Apply rejects an empty batch, more than 256 operations, or more than
1 MiB of key/value payload, and rejects reserved keys and write conflicts without
publishing a partial intent batch. Batching does not make intents visible before
commit.

`EpochCommitBatchV1` groups independent single-participant commits for the same
group and epoch. The router closes a group/epoch batch at 32 commits or after a
one-millisecond wait, with a 1,024-request commit queue. If that queue is full,
the request falls back to the legacy single-commit command. Cross-shard 2PC is
not grouped. Forwarding a batch requires the receiving leader to report both the
migration and write-batching reader capabilities.

The storage and recovery consequences, including `CommitTxnBatchV1`, PITR replay,
and COPY atomicity, are specified in the
[durability contract](../reference/durability-contract.md#batched-writes-and-copy).

## Tracked transactions (`transaction-authority-v5`)

The sequential target after level 4 requires fresh `txn_authority_version >= 1`
from every voter and learner on start, refresh and finalize. This capability is
omitted unless peer mTLS is configured, including for a single-node cluster.
Finalized level 5 opens the `transaction_authority` gate: new transactions use
ownership/enrollment, exact participant prepare, terminal decisions and durable
resolution acknowledgements. Previously selected legacy transactions can finish.

The sender checks reader support before sending the first explicit level-5
upgrade command. During the upgrade and after finalization, both sides of
consensus traffic re-probe the declared peer at its approved address before
append/vote/snapshot traffic. Every snapshot chunk is checked, including resumed
streams. Admission approval and continuation require the same reader capability
before learner catch-up or promotion. A restart at this boundary requires mTLS.
Forwarded tracked commands also require finalized level 5, authenticated peer
transport and canonical meta ReadIndex verification.

The meta leader automatically replays terminal decisions with a bounded durable
cursor and per-group acknowledgements. It never chooses abort for an undecided
owner. See [transaction ownership and decisions](transaction-authority.md) for
limits, snapshot proof requirements and backup exclusions. Finalization closes
executable rollback to binaries without these readers; peer checks do not turn
arbitrary executable replacement into a supported downgrade procedure.

## Transactional SQL DDL (`transactional-ddl-v6`)

Start this target after finalizing level 5. Start, refresh, and finalize require an authenticated `txn_authority_version >= 2` report from every voter and learner. A version 2 transaction reader installs the committed SQL catalog image into its local projection when it applies the transaction. From the first level 6 upgrade command onward, both ends of consensus traffic check reader version 2 for append, vote, and each snapshot chunk. Admission and learner promotion require the same reader after finalization.

At level 6 preflight the meta leader obtains fresh challenge responses after each member reaches a meta ReadIndex. Finalization also requires each report to confirm the local durable transition marker. A member that has seen this marker checks the meta group's applied state before choosing a statement snapshot until it observes finalization. Earlier levels continue serving according to their configured read consistency.

Before the upgrade can start, every coordinator must reach level 5 and finish its older, untracked transactions. Between start and finalization the meta group rejects new writer enrollment. Existing tracked writers may finish. Finalization checks the transaction authority and its resolution journal in the same meta log as enrollment, and proceeds only when every earlier writer has finished applying its outcome. A delayed pre-upgrade SQL writer must retry if its old enrollment arrives after this boundary.

Finalization enables the `transactional_ddl` feature gate for SQL catalog writes. Before finalization, Raft clusters use the legacy standalone DDL path. The same rule covers single-member Raft groups so a later join or restart cannot expose committed catalog intents to an earlier reader. After finalization, starting a level 5 binary on the upgraded data directory fails validation of the durable level 6 record.

SQL role and privilege statements plan all catalog edits before writing. From
level 6 they stage a single catalog image, including changes to grant options,
implicit creation of PUBLIC and role memberships. Earlier Raft levels return
SQLSTATE `0A000` before the first write if a statement requires more than one
edit. This also applies to a single named privilege when replacing its grant
option requires removing and recreating the grant. No-op and single-edit
statements remain available outside transaction blocks.

Savepoint rollback across WAL rotation and recovery preserves the intents that
existed at the savepoint. A level 6 writer records a single-key clear as
`ClearIntentV6`. Before finalization, a clear uses the older abort and intent
records. The storage engine atomically replaces the active WAL segment with a
byte-identical prefix followed by the full repair, preserving archive cursor
offsets and preventing recovery of a partial repair. Raft groups require
finalized `migration-v3` for a `ROLLBACK TO SAVEPOINT` that changes stored
rows or indexes. Earlier groups return SQLSTATE `0A000` before modifying the
savepoint. A single-member Raft group observes the same rule because a future
learner can replay its retained log. Read-only savepoints and full transaction
rollback work at every level.

Level 6 freezes the legacy image at `\x00catalog\x00state`. Each new SQL or admin catalog commit writes a version at `\x00catalog\x00sql_state`. A reader uses the SQL version visible at its snapshot timestamp, or the last legacy image if its snapshot predates the first SQL version. This keeps replica-local timestamps assigned during replay of older Raft entries from obscuring later SQL commits. A v2 Raft snapshot carries both histories. Point-in-time restore first filters WAL commits at the requested target, then selects the catalog from the resulting state. See [backup contracts](../reference/backup-contracts.md).

## Conditional rebalance (`placement-cas-v7`)

After level 6, upgrade every voter and learner to a binary reporting migration
reader 5 or later. Use the same authenticated upgrade flow to finalize level 7.
Until finalization the rebalance API still uses the earlier placement command.
After finalization the meta leader proposes the observed shard map, expected
placements and requested nodes. Apply checks the current membership and
migration state before comparing and publishing placements. A stale plan fails
without overwriting another operator's changes. Retry the request on the meta
leader to obtain a fresh plan. An already applied plan with the same map and
desired placements succeeds on retry. Unconditional placement writes are
disabled at this level.

## Fixed SQL snapshots (`read-fence-v8`)

After level 7, deploy a binary reporting authenticated transaction protocol
version 3 or later to every voter and learner. Use the same upgrade flow to
finalize level 8. Existing transactions that already took a snapshot keep
their previous semantics. Start a new transaction to use this feature.

The first statement of a `REPEATABLE READ` transaction orders its snapshot
timestamp with transaction decisions on the meta group. If an earlier
decision still awaits a participant acknowledgement, the statement fails
with SQLSTATE `40001`. Otherwise the group records the highest protected
timestamp at `\x00catalog\x00read_fence` and the coordinator catches up
its data replicas before reading. A later decision at or below this timestamp
must retry. Replaying a decision that already committed remains valid.

This adds a meta Raft write and quorum reads to a fixed snapshot. Even
unrelated unresolved transactions can force retries. Retry the whole
transaction and investigate persistent resolution backlog or clock skew.
Raft snapshots retain the fence. Logical restore starts a fresh transaction
lineage without carrying over the source cluster's active readers.

## Adding members after finalization

Deploy the admission-v1 reader to **every existing voter and learner** before
joining a new node. Send the existing authenticated `POST /api/v1/cluster/join`
request to the meta leader, with `node_id` and `raft_advertise_addr` (`host:port`).
The candidate must already serve its configured ID over peer mTLS. The endpoint
returns success only after stable voter membership and durable completion.
`GET /api/v1/upgrade` includes `member_admission`, which is null before the first
admission and otherwise contains the revision, admitted members and pending plan.

The finalized base authority stays immutable. A separate version 1 ledger at
`\x01upgrade/admission/v1/state`, anchored to its revision, records this sequence:

1. **Approved:** probe every current voter, learner and candidate with a fresh
   challenge; require snapshot v2 and admission v1 support, plus every reader
   required by the finalized cluster level. At level 4 this includes
   `write_batch_version >= 4` on every existing member and the candidate.
   Level 5 additionally requires authenticated `txn_authority_version >= 1`. Level 6 requires version 2.
   Level 7 also requires `migration_version >= 5`. Level 8 requires `txn_authority_version >= 3`.
   Replicate the reserved ID/address, candidate report, operation UUID and
   original membership.
2. Add the candidate as a learner and wait for catch-up. Re-probe all members with
   another challenge, enforce the same level-specific capabilities, and replicate
   **Promoting** before changing voter membership.
3. Complete joint consensus, verify the resulting stable voter membership and
   required capabilities, and replicate completion. The admitted identity remains
   in the ledger permanently.

Each command compares the exact applied membership and expected ledger revision.
One pending operation serializes admissions across retries and leader changes.
A timeout has an uncertain outcome: inspect `member_admission` and retry the same
ID/address on the current leader. Retries resume approval, learner catch-up,
promotion or completion; they do not allocate another identity. An already joined
voter succeeds only if its approved address matches and fresh capability checks
pass. Conflicting IDs/addresses, concurrent different candidates, missing readers,
and unexpected membership changes are rejected before continuing.

The shared leader lock covers join/upgrade operations; consensus checks guard
against leadership changes beyond that process-local lock. Admission has a
30-second execution bound after acquiring the admin membership lock, in addition
to the per-probe and ReadIndex bounds. Large or slow clusters may need retries.
There is no automatic coordinator recovery worker; the joining node's existing
join loop or an operator retry drives the recorded operation forward.

Removal through `POST /api/v1/cluster/remove` is supported only in the `Idle`
phase — while an upgrade is in flight the roster is frozen, and after
finalization membership admission is verified-additive only, so the endpoint
rejects removal with `409` in both. Address replacement, promotion of a
pre-existing base learner, and cancellation of an approved candidate remain
unsupported. Cancellation needs a
fence against a late learner RPC; editing the ledger is unsafe. Restore the
candidate at the reserved address to resume. Data groups reconcile against the
base roster plus approved additions, including the pending candidate once it
appears in applied meta membership. Reconciliation reads membership and authority
under the same apply lock and validates voter sets as well as addresses. The writer
gate includes its verified reader before
learner creation, so catch-up can use v2 snapshots with history and intents.

## Reader compatibility

| Binary capability | Existing authority / NSNP v1 and v2 | Admission commands and ledger | Can participate in admission |
| --- | --- | --- | --- |
| Authority reader without `admission_version` (R6a) | Reads | Unsupported | No |
| Admission-v1 reader before first admission | Reads; existing base stays unchanged | Reads | Yes, after all-member verification |
| Admission-v1 reader after admission | Reads | Reads and writes anchored ledger | Yes |

A missing capability field decodes as admission version 0; it does not authorize
admission. The table describes admission-ledger compatibility only: migration and
write-batching capabilities remain mandatory when their cluster levels are
finalized. Base-authority commands and transitions clear optional capability
fields, so old and new authority readers persist identical base records; the
immutable base does not acquire admission-only evidence. Admission reports omit `txn_authority_version` below
level 5 as well, so adding the capability cannot change earlier readers’
persisted admission bytes. Before the first new
admission command, the service probes all current members.
The sender also probes before transmitting an admission command. Once a ledger
exists, it requires admission-v1 support before every append RPC and every v2
snapshot chunk, including cached/resumed transfers. This adds one capability RPC
to append traffic after admission; failure blocks replication to that peer.
This is a fail-closed reader guard, not a supported executable downgrade procedure.

After level-4 finalization, do not replace any voter or learner with a binary
that lacks write-batching support. It cannot safely interpret the new Raft
commands or `CommitTxnBatchV1` WAL records. Feature rollback is closed, and a
pre-finalization executable rollback does not qualify a downgrade after new
records may have been emitted.

## Snapshot serving and recovery

Every production group reads the durable meta authority for writer eligibility.
The existing per-group membership gate must also pass. The sender re-probes the
recipient before **each v2 chunk**, including a cached snapshot and resumed stream;
an unknown resumed stream is treated conservatively as v2. An old/missing endpoint,
identity mismatch, insecure transport or incompatible response prevents that chunk
from being sent. Readers retain v1 support. Existing v1 files remain readable and
servable; a new build after finalization emits v2.

The authority and admission ledger are included in meta Raft snapshots and survive
persistent reopen. Installation rejects omitted, regressed, unanchored or replaced
admission identities and checks the snapshot membership and applied pointer.
Both records are excluded from logical backup data and skipped during logical/PITR replay:
a restore must use the destination cluster's membership and independently verified
upgrade policy. Backup manifests report the durable compatibility level. The old
catalog `get_cluster_version` descriptor remains a legacy placeholder and is not
used as writer or backup authority.

## Limits and evidence

- At most 256 members; addresses at most 512 bytes, binary strings at most 128,
  capability responses at most 8 KiB, authority records at most 256 KiB and
  admission ledgers at most 512 KiB.
  Probe requests have a three-second timeout; admin mutations have a fifteen-second
  overall timeout including lock/probe/consensus waits. Status has a five-second
  ReadIndex timeout. Sequential probes may require retries in a slow large cluster.
- Preflight uses the bounded storage snapshot export (128 MiB accounting) on the
  blocking pool. This may refuse a larger physical store and allocate temporary
  copies. Snapshot chunk probes only check capabilities, without exporting storage.
  Streaming preflight/installation and retained-file cleanup remain future work.
- Before finalization, v1 still refuses user history/tombstones/intents; OpenRaft
  treats a build error as fatal. This availability limit ends for eligible v2 groups
  after finalization, subject to the existing snapshot size and installation limits.
- Binary `c138079` and earlier do not read `UpgradeControlV1`. Deploy this authority
  reader to every member before starting the protocol. The pinned maintenance
  [two-binary gate](../how-to/test-mixed-binary-upgrades.md) exercises same-directory
  executable rollback before admission. Both pinned readers include bootstrap
  authentication and local WAL-retention fixes; the older maintenance reader still
  rejects admission commands. The original historical binaries retain those
  defects and are not covered by maintenance-pair acceptance. The September 14
  maintenance-pair run and the October 25 run at commit
  `c3f31f942b32afe22143d52e3e796728ba738df3` passed all thirteen checkpoints
  without diagnostic restarts. A separate batching-candidate run stopped after
  four checkpoints because the older receiver's restart reported a purge
  watermark beyond its saved snapshot. These observations qualify only their
  recorded sources. The pinned executables retain long synchronous log-purge
  pauses; current source
  [batches and offloads purge](../reference/durability-contract.md#raft-log-purge),
  but passing the matrix is not a latency guarantee.
  The thirteen-checkpoint workload does not activate migration-v3 or
  write-batching-v4. The candidate gate now adds level-5 checks; exact-run
  results and blockers are recorded by that harness. Feature rollback does
  **not** establish arbitrary executable compatibility.
- Tests cover full voter/learner reports, duplicate/unknown/stale reports, premature
  finalization, rollback, malformed records, actual mTLS/Raft leader loss and reopen,
  an unavailable member blocking finalization, abrupt subprocess exit after an
  acknowledged finalization, subsequent v2 snapshot transfer, incompatible recipient
  rejection before first/resumed chunks, admin admission/ingress, and destination
  policy preservation during backup/PITR replay. They do not establish Byzantine
  safety, power-loss behavior or S3 recovery. Mixed-binary observations and their
  blockers are recorded separately by the process gate.
- Admission tests use real LSM and mTLS Raft nodes: leader changes after approval
  and after learner/promotion intent, purged-log v2 catch-up, historical reads,
  transferred intent resolution, persistent reopen, and abrupt subprocess exit
  after acknowledged approval followed by retry. Rejection tests cover older
  readers before append/snapshot bytes, stale reports, competing IDs/addresses,
  premature voter completion, missing/misanchored snapshot metadata, and source
  admission records in logical backup/PITR replay. Joint-state validation is tested
  directly; a forced process failure between the two joint-consensus commits
  remains follow-up evidence. Completing diagnostic two-binary checkpoints with
  recipient restarts does not establish uninterrupted compatibility for the
  historical binaries.

See [MVCC snapshots](mvcc-snapshots.md) and the
[durability contract](../reference/durability-contract.md).
