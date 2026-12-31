# Test suites

Where tests live and what each place is for. For the commands, see
[run the test suites](../how-to/run-the-test-suites.md).

## Layout

| Location | Contains | Runner |
| --- | --- | --- |
| `crates/<crate>/src` | Unit tests next to the code they verify. | `just test` |
| `tests/integration` | Starts NodusDB and checks server and admin behaviour end to end. | `just test-integration` |
| `tests/integration/tests/restore_drill.rs` | Persistent full, incremental, and PITR restores with SQL, role, index, and restart assertions; JSON and Prometheus recovery evidence. | Filesystem by default; live S3 when configured |
| `tests/integration/tests/mixed_activity_soak.rs` | Bounded three-node load with backup, compaction, migration, snapshot catch-up, graceful restart, and schema-versioned resource evidence. | Opt-in ignored drill; run explicitly in release mode |
| `tests/compatibility` | PostgreSQL wire and client behaviour, including the JDBC and Npgsql driver suites. | `just test-compat` |
| `tests/sqllogictest` | SQL golden cases and the runner that executes them. | `just test-sql` |
| `tests/fault` | Crash, recovery, and fault-injection tests. | `just test-fault` |
| `tests/distributed` | Real-TCP partition and distributed behaviour tests. | `just test-partition` |
| `tests/fuzz` | Fuzz targets. A separate workspace, deliberately outside the main test flow. | `just fuzz-check` |
| `frontend` | Vitest/jsdom component tests, formatting, lint, production builds, Storybook, and npm audits. | `cd frontend && npm test` |
| `tools/testing/container_smoke.py` | Production-container readiness, authentication, UID, SQL, and console assets. | `just docker-smoke` |
| `deploy/docker/minio.Dockerfile` | Pinned MinIO source build, health endpoint, and non-root runtime used by Compose. | Live infrastructure CI job |
| `crates/nodus_txn` (loom cfg) | Model-checked concurrency proofs for the transaction manager. | `just test-loom` |
| `crates/nodus_storage_lsm/benches` | Criterion benchmarks for the storage engine. | `just bench` |

## Notes on individual suites

**`tests/distributed`.** The partition regression in `sim_test.rs` uses Tokio
and real TCP. It isolates one voter, records call and return times and observed
values for reads and writes on the majority, then checks the history against
a single-register model with Porcupine. A separate case verifies that the
checker rejects a stale read. The test also checks that the isolated replica
catches up after healing. Each run covers only the schedule it observed.

`mixed_binary.rs` is a separate opt-in process test driven by
`just test-mixed-binary`. It builds two full Git revisions and retains binary hashes,
process logs and machine-readable results. See the
[mixed-binary guide](../how-to/test-mixed-binary-upgrades.md). A diagnostic run can
complete its checkpoints with explicit restarts while still failing the gate for
snapshot authorization blockers; this is not an uninterrupted-upgrade certificate.

**`tests/fuzz`.** A separate Cargo workspace with its own lockfile, so
`cargo test --workspace` does not build it. Corpora and crash artefacts are not
checked in. The scheduled workflow runs only 10-second AFL smoke tests; startup
failures and crash artefacts fail the job, so these runs are not evidence of
long-running fuzz coverage.

CI also checks the main and fuzz Rust workspaces with `cargo deny`, and checks
frontend production and development dependencies with `npm audit`. A dedicated
infrastructure job runs live MinIO repository and restore-drill tests plus real
OpenTelemetry Collector export. In-memory object-store tests and the in-process
OTLP collector remain useful unit coverage, but do not substitute for those
backend gates.

**Loom tests.** Only run under `RUSTFLAGS="--cfg loom"`; they are compiled out of
ordinary builds.

**Live Iceberg interoperability.** `just test-iceberg-live` drives the pinned
Lakekeeper/PostgreSQL/MinIO stack through `tools/testing/iceberg/`. PyIceberg
creates real tables and checks the CLI's Arrow results, schema/partition
evolution, temporary storage credentials, and failure behavior. This is a
separate CI job; ordinary `cargo test` runs only the fast protocol fixtures.
See [the gate guide](../how-to/test-lakekeeper-interoperability.md) for scope.

**Fault injection.** `nodus_testkit::FaultInjector` covers component-level fault
injection. The storage engines do not consume it — the low-level crates cannot
depend on the testkit — so storage crash residue is reproduced directly on disk
instead. See the [durability contract](durability-contract.md) for the resulting
matrix.
