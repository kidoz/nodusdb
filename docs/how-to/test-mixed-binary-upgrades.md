# Test a rolling upgrade with two binaries

## Current release candidate

Run `just test-forward-upgrade` on a Unix host with Cargo, Git history for the
pinned revisions, Python 3, OpenSSL and tar. To reuse verified baseline builds,
run `python3 -B tools/testing/mixed_binary.py --forward --reuse-builds --output DIR`
with the original build directory. Each attempt creates a separate
`forward-*` directory. Check `candidate.json`, `test.log` and `results.json`.
Acceptance requires eight checks, no blockers and a completed matrix.

The test uses disposable storage. A level-5 voter joins three current voters.
Before the first finalization, it checks that a feature rollback to level 1
retains a row. It checks refusal of premature level 6, replaces the older
voter in place, verifies replicated DDL, exercises a known strict level-5
reader's refusal on disposable data, and checks savepoint recovery. At level
7 it checks that rollback is closed, restarts all four voters in turn,
checks all three rows on each and verifies the persisted level on the
replacement leader while the former leader is down. Finally
it activates level 8 and checks that a reader sees the same two rows across
a concurrent insert through another coordinator, then three after commit.

## Operational rollback

1. Before opening any production directory with a new release, retain the
   original executable, configuration and a verified pre-upgrade backup.
   Restore the backup to a separate directory and check representative rows.
2. Keep the current `nodus-check-reader` outside the directory being upgraded.
   Run `/usr/local/bin/nodus-check-reader /absolute/path/to/nodus_server`
   before swapping a binary or attaching a volume. The check requires a
   trusted executable. It runs an isolated capability probe without opening
   the live store. A refusal stops the rollout. A pass establishes reader
   capability only. The normal manifest, WAL and membership checks still apply.
3. Replace one voter at a time. Verify readiness, catch-up and SQL results
   before advancing. Use feature rollback only while the base level is 1
   and the first upgrade remains unfinalized. Keep the compatible executable.
4. To return to an older executable, isolate the upgraded cluster, preserve
   its data and restore the verified copy with its matching release into
   separate storage. Reconcile writes since that copy before redirecting
   clients. Never point a historical reader at an upgraded volume.

The current systemd unit, Helm chart and default container entrypoint run the check.
An old image, an old unit or a direct invocation can bypass it. Keep the
check in the deployment pipeline when replacing an entire image or unit.

## Historical compatibility matrix

The gate compares an authority-only maintenance reader with an admission-capable
newer reader. Both contain the bootstrap-authentication and local WAL-retention
fixes. The older reader still lacks admission commands; patching these defects
must not erase the protocol boundary being tested.

The historical October 25 clean candidate run at commit
`c3f31f942b32afe22143d52e3e796728ba738df3` with an empty source patch **passed
all thirteen checkpoints**, with `passed: true`, `matrix_completed: true`, no
blockers, and no diagnostic restarts. Its binary SHA-256 is
`80fcdd79a46fe1889a36452a824ef37d5da706bbb26254ed8cdf3c9410b6fbf9`. Both
snapshot directions, executable rollback before admission, admission refusals,
four-node admission, and crash/restart recovery passed. All five committed rows
survived; the aborted row remained absent. See the
[release qualification manifest](../../benchmarks/reports/release-qualification-2026-10-25.md).

The October 19 pinned-pair run also passed all thirteen checkpoints in 277.55
seconds. The October 24 working-tree candidate at commit `45106f9f` plus patch
`58ef1210f32520ca6533ef66900cdc8e008cecf92f186b82da6734c3267a4925` passed in
278.416 seconds. Every pass qualifies only its recorded sources and binary. In
particular, the October 25 result is not evidence for the current write-batching
source or for any new candidate built from it.

The maintenance baseline now includes the bounded atomic purge/recovery fix and a
torn-recovery repair that drops a snapshot descriptor older than the reconciled
purge watermark, so a killed node rebuilds its snapshot from the durable state
machine instead of panicking on `purge_upto > snapshot_last_log_id` at startup.
That defect was caught by an October 19 candidate rerun (a SIGKILLed follower
crash-looped on restart) and reproduced against the preserved data directory
before the fix. These successful runs supersede the earlier runs, but they
qualify only this maintenance/candidate pair, not arbitrary older binaries or
future format changes.

Run the compatibility gate with:

```bash
just test-mixed-binary
```

It first runs the source-pin tests, then builds and runs both servers. Cargo/Rust,
Python 3, Git, tar and OpenSSL are required on a Unix host. The default run uses
neither a working-tree candidate nor diagnostic restart workarounds. Acceptance
requires `matrix_completed: true`, `passed: true`, fourteen historical level-2
checks and no blockers. The pinned admission reader supports level 2; it cannot
qualify levels 3–5.
The historical `--candidate` matrix includes reopening a candidate's
data directory with earlier development binaries. The current persistent
WAL format takes effect automatically, so that downgrade is unsupported.
The pinned historical pair uses its own binaries and is unaffected.
Run the candidate matrix only on its disposable test directories. In a
candidate run based on `efef3de` the new replica received the v1 snapshot
and read the expected row. The older reader restarted after feature rollback,
won election and reported `Idle`, but returned no row for the same key.
Successful startup and election alone are insufficient evidence of recovery.
See the [durability contract](../reference/durability-contract.md) for the
on-disk rollback constraint.

The historical candidate matrix requires twenty-seven checks. It includes
transaction-authority-v5 qualification with a separately pinned level-4 reader,
`1f458b41ee130f2c7a8df85cd4ab8ac9119d3d2e`, as the incompatible executable.
Its binary, lock and compiler hashes are retained in `transaction-baseline.json`. The level 6 gate uses level 5 revision `64cdf06a4448ccefa6102b1e5603815305c7304d` and records its hashes in `ddl-baseline.json`. The final three checks cover refusal with a level 5 reader present, replicated schema and row publication after level 6 finalization, and refusal to restart an upgraded data directory using the previous reader.

## Pinned sources

| Reader | Revision | Admission reader |
| --- | --- | --- |
| R6a maintenance | `65313a236ce54adb510dde1835e4a652ece3a0e8` | Absent; unknown commands are rejected |
| Historical newer reader (level 2) | `d1989d3c0d21d22f60507b681d1eb288a8f42dce` | Admission v1 |
| Candidate transaction baseline (level 4) | `1f458b41ee130f2c7a8df85cd4ab8ac9119d3d2e` | Admission v1; no transaction-authority reader |

R6a maintenance backports commits `225a5dc` (bootstrap authentication),
`f82094c` (local WAL retention), and `16442b1` (bounded atomic purge and recovery)
onto `31897cd7d7bbbf7b51cc3d522a2a77f4e7ec908a`, plus a tree-only recovery fix that
drops a snapshot descriptor older than the reconciled purge watermark so a torn
restart rebuilds the snapshot instead of panicking. The reviewed
[backport patch](../../tools/testing/fixtures/r6a-maintenance.patch) reconstructs
Git tree `879a5fd893f41dd59d735cb086ba4600076e92ef`. The runner verifies both the
patch SHA-256 and this tree before building. It uses a temporary Git index, so
staged changes and working files stay intact. This works in a fresh main-branch
checkout without the local maintenance branch or its commit object. See
[source provenance](../../tools/testing/fixtures/README.md) for regeneration.
The newer reader is archived directly from its reachable Git revision.

These are production server sources with explicit maintenance fixes, not a claim
that the original historical binaries contain those fixes or that a maintenance
release has been published. No command decoder, capability response, feature gate
or production configuration default is rewritten by the runner.

Both report package version `0.1.0`; that string alone cannot identify a reader.
`builds.json` schema 2 records the revisions, old base/tree/patch identity, lockfile
SHA-256, toolchain and binary hashes. Runtime capability responses and the
admission-command rejection test establish the actual reader boundary. Identical
binary hashes are rejected. Each revision has a separate Cargo target directory
to prevent accidental reuse between archived source roots.

The builds use Cargo's dev profile with debug information disabled. Their timings
are not release-build performance measurements. The output directory contains
binaries, source archives, build/test logs, per-process logs and `results.json`.
Keep that directory with the result when reviewing an upgrade. Its certificates
and databases are disposable test fixtures. The wrapper owns the process group and kills it on
failure, timeout or interruption; the Rust fixture kills/reaps child servers on
return or panic. A hard kill of the wrapper itself cannot execute cleanup.
The ordinary workspace test suite deliberately ignores this slow process test.

## Reuse and candidate evaluation

```bash
python3 -B tools/testing/mixed_binary.py --output /tmp/nodus-mixed-maintenance
python3 -B tools/testing/mixed_binary.py --output /tmp/nodus-mixed-maintenance --reuse-builds
```

A fresh build requires a new output directory. Directories from the original
historical pins cannot be reused for this pair: their identities differ.
`--build-only` prepares binaries without running the matrix. Target artifacts
live under `target/mixed-binary-build`. Reuse verifies the recorded identities.

To evaluate future changes, add `--candidate` to build the current working tree
as the newer reader, while retaining the pinned R6a maintenance reader:

```bash
python3 -B tools/testing/mixed_binary.py --output /tmp/nodus-mixed-maintenance --reuse-builds --candidate
```

Candidate HEAD, source patch, untracked crate sources, lockfile/toolchain and
binary hashes are recorded separately in `candidate.json`, `candidate.patch` and
`candidate-untracked/`. The pinned binaries and `builds.json` remain intact.
`--diagnose` is an investigation-only option: it records snapshot-login failures
and restarts recipients to continue. Any recorded blocker still fails the gate.
It is not part of the acceptance command above.

## Historical baseline

The original pair (`31897cd` / `3b4cca4`) exposed stale bootstrap identity after
snapshot installation and premature deletion of WAL still needed for recovery.
The September 13 candidate run completed thirteen checkpoints in 339.09 seconds,
but required one old-recipient login restart and therefore failed acceptance.
Those original executables remain unfixed. The maintenance backport addresses
both defects without changing durable formats or admission capabilities. It does
not automatically repair already-missing local WAL. See
[authentication rules](../reference/admin-api-authorization.md#authentication-schemes)
and [local WAL cleanup](../reference/durability-contract.md#local-wal-archive-cleanup).

The fixture also corrected two independent issues: one-second forced elections
preempted an up-to-date peer while a stale candidate could not win, and the seed
list omitted the newly admitted node when it became leader. Election retries now
allow ten seconds to settle, and every known admin seed is configured.

## Workload and failure boundaries

The fixture runs three, then four, independent server processes over real TCP and
peer mTLS. Every process has a persistent LSM directory and fixed loopback ports.
SQL uses `tokio-postgres`; upgrade/join operations use authenticated admin APIs.
Certificates are issued by a disposable test CA, with one shared leaf for this
loopback test. This does not exercise production PKI issuance or node attestation.
Every process is configured with all other known admin seed addresses, including
the fourth member. Startup join currently needs to reach the leader directly;
follower seed responses do not discover or forward to a newly elected leader.
A seed list containing only the original members can therefore leave a restarted
node not-ready after the newly admitted member becomes leader.

The snapshot checks advance the real meta log beyond the production 5,000-entry
threshold using bounded concurrent abort commands. Synchronous deletion of thousands
of retained Raft entries can pause these binaries for tens of seconds. The gate
allows uncertain responses only for filler aborts after the expected snapshot file
is published, then waits up to four minutes for Raft RPCs to respond. SQL commit
acknowledgements and row assertions are never relaxed. This pause is a known
availability limitation of the pinned pair, not a latency guarantee. The gate
uses the same deadlines when testing a candidate. The current source
implementation [batches purge transactions](../reference/durability-contract.md#raft-log-purge)
and runs their disk work on a blocking thread; the pinned executables retain
the older per-entry purge implementation.

Filler aborts avoid pending user intents during v1 snapshot creation. The fixture stops one
replica before compaction and restarts it against the same persistent directory,
forcing snapshot catch-up from beyond its retained log position. It checks the
installed `NSNP` wire header and reads the catalog and rows through SQL. Every
executable replacement reuses the existing directory to exercise WAL, snapshot
and authority reopen. Erasing an existing voter's history is deliberately excluded:
OpenRaft forbids follower log reversion. Only a newly admitted identity starts empty.

The workload covers acknowledged inserts and updates, an explicitly aborted row,
reader changes, feature rollback, old/new leader elections, v1 transfer from old
to new, v2 transfer from new to old, candidate refusal with two and then one old
voter, refusal of an old candidate, and successful admission once every reader is
new. It also sends a valid admission-command envelope to both readers: R6a
rejects its unknown variant (HTTP 422), while the newer reader recognizes it and
rejects generic ingress (HTTP 403). Finally, it kills the current leader after an
acknowledged write, writes on the elected replacement, restarts the killed
process and checks all rows on all four members. It is an ordered regression
scenario, not a concurrent-workload linearizability proof or a performance
benchmark.

While old readers remain, the workload also requires write-batching activation
and preflight to fail without changing the durable authority, then verifies that
legacy SQL writes still succeed. Once every voter runs the candidate, it
finalizes migration-v3 and write-batching-v4, loads rows through indexed COPY and
multirow INSERT, and runs 32 concurrent independent inserts. It then kills the
leader, writes through the replacement, restarts the killed candidate, and checks
all 41 rows and representative index lookups on every member. This exercises the
batched Raft commands and atomic WAL commit records through real reopen.

With `--candidate`, the eighteen-checkpoint level-4 matrix runs first, then
six additional checkpoints require the separately pinned level-4 reader to
reopen and coordinate legacy SQL before activation, reject level-5 preflight
while it remains, then finalize level 5 with every candidate voter. They check follower
forwarding, savepoints, abort visibility, unique indexes, forged decision refusal,
SIGKILL and replacement leadership, snapshot catch-up carrying the transaction
records, incompatible admission refusal, and the pinned reader's failed startup
against finalized level-5 data followed by successful candidate restart. The
intermediate level-4 executable acts as a SQL coordinator; its leadership
eligibility is outside this checkpoint. The historical pinned-only run uses
fourteen level-2 checkpoints. Missing candidate capability cannot silently skip
these additional checks.

The matrix does not exercise late-failure COPY atomicity or prove that
cross-shard 2PC is not grouped; separate integration and command-path tests cover
those boundaries.

The October 27 working-tree candidate at base `8918a869` with patch SHA-256
`64e80fa19ce74a948aa9c61b478038231a579f6a7a2c18d04d6a4975c18ee9e4`
passed all eighteen checkpoints with `passed: true`, `matrix_completed: true`,
and no blockers. Its binary SHA-256 is
`ae17701cd703a521d68adda20adfc8661f34b82578803ec938b289c2dbd591d6`.
Indexed COPY, multirow INSERT, 32 concurrent inserts, SIGKILL, leader change,
restart, and index checks on all four members passed. This qualifies that exact
working-tree candidate, not a clean commit or later source. Raw evidence is in
`target/write-batch-qualification/mixed-binary/results.json` and
`candidate.json`.

The October 27 clean commit `1f458b41ee130f2c7a8df85cd4ab8ac9119d3d2e`
with an empty source patch also passed all eighteen checkpoints with no
blockers. Its binary SHA-256 is
`fde16f278ca5758ba1a6d42223195483b8ccf2b7e901a33c6353ab2ecb4ed61b`.
Raw evidence is in `target/write-batch-qualification/mixed-binary-final/`.
This is local clean-commit compatibility evidence, not hosted-CI or release
qualification.

The November 5 working-tree candidate at base `fa7bc6e66a2db6fe0a795efca58b70fb7273a968` passed
all twenty-four checkpoints with `passed: true`, `matrix_completed: true`, and
no blockers. Its source patch SHA-256 is `69f69d92fb627c58f51953f626644c4972e705dbdae246b7d5d10c9416318196`
and binary SHA-256 is `b58acb650e238f8dc82bc8a48bdc5814e847ede3a2ea24853ad79e63c136b15e`. The candidate
includes level-5 activation, terminal recovery, compatible admission bytes,
forwarded SQL, SIGKILL/failover/restart and transaction snapshot proofs. Evidence
is in `target/verification/txn-activation/final/`. This qualifies that exact local
candidate, with retained metadata and throughput limits documented in
[transaction ownership and decisions](../explanation/transaction-authority.md);
it is not hosted-CI or release qualification.

The same verification also passed the pinned-only fourteen-checkpoint profile
with `passed: true`, `matrix_completed: true`, and no blockers. Its evidence is
in `target/verification/txn-activation/historical/`.

## Rollback boundaries for this pair

| Cluster state | Feature rollback to level 1 | New executable replaced by R6a maintenance |
| --- | --- | --- |
| Before snapshot-v2 finalization | Permitted by the upgrade API | Exercised against the same persistent directory after feature rollback |
| Finalized v2, before any admission | Rejected; finalization is irreversible | Exercised against the same persistent directory |
| An admission approval has entered the log | Rejected | Unsupported; R6a cannot interpret admission commands or enforce the ledger |
| Finalized write-batching-v4 | Rejected; finalization is irreversible | Unsupported; R6a cannot interpret the batched Raft commands or WAL commit records |
| Finalized transaction-authority-v5 (candidate) | Rejected, including during a later upgrade | Readerless executables are unsupported; candidate peers fence their consensus traffic, and the pinned level-4 reader refuses startup |

Before adding a member, replace every existing voter and learner with an
admission-capable binary. The join coordinator rejects admission while any probed
member or candidate lacks the reader. At level 4, every existing member and the
candidate must also report `write_batch_version >= 4`. Once approval is recorded,
do not roll a member back to R6a, including while the admission is still pending.
A restarted historical executable has no new-ledger startup fence. Outbound
reader probes in R6b do not turn an arbitrary old executable downgrade into a
safe operation. The same restriction applies after write-batching finalization:
feature rollback is closed and an older executable is not a supported recovery
path for batched records.

The tests do not certify older revisions, member removal/address replacement,
original learner promotion, cancellation, power loss, live-reader continuity,
S3 recovery, or a crash between the two joint-consensus commits. Its peers
authenticate over the dedicated mTLS listener;
it does not exercise the shared-listener bearer-token path, where old binaries
send no token and upgraded nodes refuse their Raft RPCs — see the
rolling-upgrade caveat in
[authentication rules](../reference/admin-api-authorization.md#internal-raft-routes-raft)
before upgrading a token-configured cluster that has no dedicated listener.
See [upgrade authority](../explanation/upgrade-authority.md) for the
protocol and [durability contract](../reference/durability-contract.md) for the
storage guarantees.
