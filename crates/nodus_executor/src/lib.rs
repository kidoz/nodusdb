#![allow(warnings)]
#![allow(clippy::collapsible_if, clippy::collapsible_match)]

use anyhow::Result;
use bytes::Bytes;
use nodus_audit::{AuditEvent, AuditSink};
use nodus_authz::{Action, AuthzContext, AuthzDecision, AuthzEngine, AuthzRequest};
use nodus_catalog::{
    AuditEventId, CatalogReader, CatalogWriter, ColumnDescriptor, CreateTableRequest,
    DescriptorState, IndexId, MemoryCatalog, PrincipalId, ResourceRef, RoleId, TableId,
};
use nodus_storage_api::{IntentOperation, IntentReplacement, KeyRange, KvEngine, Timestamp, TxnId};
use nodus_temporal::UtcTimestamp;
use nodus_txn::TxnManager;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

mod advisory;
mod aggregates;
mod alter_table;
mod bits;
pub mod bytea;
mod column_stats;
mod constraint_claims;
mod constraints;
mod cte_scope;
mod cursors;
mod datetime;
mod datetime_format;
mod ddl;
mod dml;
mod english_stem;
mod error_fields;
mod eval_error;
mod execute;
mod explain;
pub(crate) mod filter_eval;
mod functions;
mod geometric;
mod iceberg;
pub use iceberg::IcebergRuntime;
mod index_keys;
mod information_schema;
mod inheritance;
mod joins;
mod json_text;
mod jsonpath;
mod largeobjects;
mod maintenance;
mod merge;
mod multiranges;
mod net;
pub mod numeric;
mod parameters;
mod partitioning;
mod pg_catalog;
mod pg_regex;
mod plan_types;
mod planner;
mod random;
mod ranges;
mod referential;
mod result_types;
mod roles;
mod runtime_limits;
mod schemas;
mod search_path;
mod select;
mod selectivity;
mod sequences;
mod session_env;
mod session_functions;
mod session_vars;
pub use session_vars::validate_transaction_isolation;
mod set_ops;
mod sqljson;
mod stat_views;
mod statistics;
mod stats;
mod streaming;
mod subqueries;
mod system_views;
mod table_functions;
mod tablesample;
mod temp_tables;
mod textsearch;
mod timezone;
mod transaction_catalog;
mod transactions;
mod ts_dict;
mod ts_headline;
mod ts_parse;
mod tsrank;
mod updatable_views;
mod user_types;
mod value;
mod view_helpers;
mod windows;
mod xml;
mod xmlmap;
mod xmltable;
mod xpath;
pub use cursors::FetchDirection;
pub use error_fields::{error_fields, error_message};
pub use explain::ExplainOptions;
pub use json_text::{json_text, jsonb_text};
pub use plan_types::{
    AggregateOp, AlterTableOp, CompareOp, ConflictTarget, DeferredItem, FilterExpr, Join, JoinType,
    LogicalPlan, MergeAction, MergeClause, MergeKind, NewConstraint, OnConflictClause, Operand,
    PatternKind, Predicate, ProjectionItem, ReturningExpr, SampleSpec, ScalarBinaryOp, ScalarExpr,
    ScalarUnaryOp, SetOpKind, SortKey, SortTarget, SubPlan, SubqueryKind, TableFnSpec,
};
pub use planner::{
    CopyOutputFormat, expr_to_value, parse_object_name, plan_copy_out, plan_statement,
};
pub(crate) use planner::{eval_scalar_expr, parse_filter_expr, scalar_has_aggregate};
pub use sequences::{SequenceChange, SequenceSpec};
pub use session_vars::canonical_setting_value;
pub use session_vars::set_server_setting;
pub use user_types::{DomainCheck, DomainDefinition, EnumLabel, TypeChange, TypeDefinition};
pub use value::{ColumnDef, Value, float_text, float4_text, render};
pub(crate) use value::{
    coerce, column_type, compare, eval_scalar_function, literal_arg, resolve_scalar_arg,
    values_equal,
};

/// Result of executing a statement: a tag for non-row commands, and column
/// names + rows for queries.
#[derive(Debug, Default, Clone)]
pub struct QueryOutput {
    pub columns: Vec<String>,
    pub types: Vec<String>,
    pub rows: Vec<Row>,
    pub tag: String,
}

impl QueryOutput {
    fn tag(tag: &str) -> Self {
        Self {
            columns: vec![],
            types: vec![],
            rows: vec![],
            tag: tag.to_string(),
        }
    }
}

/// Receives a streamed query result: the schema exactly once (before any row),
/// then each row in turn. [`RowSink::row`] returns `Err` to abort streaming early
/// — e.g. when the downstream consumer (the client socket) has gone away — so the
/// producer stops promptly instead of scanning the rest of the table.
pub trait RowSink {
    /// Sets a deadline for interrupting a blocked downstream consumer.
    fn set_deadline(&mut self, _deadline: std::time::Instant) {}
    fn schema(&mut self, columns: Vec<String>, types: Vec<String>);
    fn row(&mut self, row: Row) -> Result<()>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PhysicalPlan {
    LocalInsert {
        table_id: TableId,
        id: String,
        name_val: String,
    },
    LocalPointGet {
        table_id: TableId,
        id: String,
    },
    LocalIndexScan {
        table_id: TableId,
        index_id: IndexId,
    },
    LocalUpdate {
        table_id: TableId,
    },
    LocalDelete {
        table_id: TableId,
    },
    DistributedRoute {
        plan: Box<PhysicalPlan>,
    },
}

#[derive(Clone, Default)]
pub struct ExecutionContext {
    /// Cooperative cancellation, checked throughout isolated external scans.
    pub cancellation: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    pub session_id: String,
    /// Authenticated principal making the request; used for authorization.
    pub principal_id: PrincipalId,
    pub active_roles: Vec<RoleId>,
    pub authz_catalog_version: u64,
    /// Database selected by the session. Database-scoped principals are valid
    /// only in this database; global principals are valid everywhere.
    pub database_id: Option<nodus_catalog::DatabaseId>,
}

#[derive(Debug, Clone)]
pub(crate) struct SavepointState {
    temp: Option<temp_tables::TempRelations>,
    catalog: Option<Vec<u8>>,
    pub(crate) name: String,
    pub(crate) write_log_len: usize,
    pub(crate) overlay: std::collections::BTreeMap<String, Option<String>>,
}

#[derive(Clone)]
pub(crate) struct ActiveTxn {
    temp_before: Option<temp_tables::TempRelations>,
    catalog: transaction_catalog::CatalogView,
    pub(crate) txn_id: TxnId,
    pub(crate) read_ts: Timestamp,
    pub(crate) started_micros: i64,
    pub(crate) write_log: Vec<String>,
    /// The transaction's own writes by key (`None`: deleted), ordered so a
    /// table's or an index value's range reads without visiting the rest.
    pub(crate) overlay: std::collections::BTreeMap<String, Option<String>>,
    pub(crate) savepoints: Vec<SavepointState>,
    pub(crate) pending_insert_intents: Vec<IntentOperation>,
    pub(crate) pending_insert_bytes: usize,
    pub(crate) insert_buffering_depth: usize,
    /// `true` for a user-issued `BEGIN`, `false` for the single-statement
    /// implicit transaction that wraps each autocommit statement. Only explicit
    /// transactions are surfaced in `pg_locks`, so a bare `SELECT FROM pg_locks`
    /// (itself implicitly wrapped) does not report its own throwaway xid.
    pub(crate) explicit: bool,
    /// `true` for the implicit transaction block a multi-statement simple
    /// query runs in (`BatchBegin`/`BatchEnd`), which may span statements but
    /// is nobody's `BEGIN`: a `BEGIN` inside it adopts the block (and is told
    /// a transaction is already in progress).
    pub(crate) batch: bool,
    /// `READ ONLY`: statements that write are refused.
    pub(crate) read_only: bool,
    /// The isolation level it reports (`read committed`).
    pub(crate) isolation: String,
    /// Whether a query has run in it, after which its isolation level and
    /// read-write mode can no longer change.
    pub(crate) queried: bool,
    /// Settings changed in it, with their values before (`None`: not set),
    /// restored when it rolls back.
    pub(crate) settings_before: HashMap<String, Option<String>>,
    /// Settings a `SET LOCAL` changed, with the values restored when it
    /// commits.
    pub(crate) local_settings: HashMap<String, Option<String>>,
    /// Notifications (`NOTIFY`) sent in it, delivered when it commits:
    /// channel and payload.
    pub(crate) pending_notifications: Vec<(String, String)>,
    /// `SET CONSTRAINTS` overrides of constraint names for this transaction
    /// (`true`: deferred), on top of each constraint's own `INITIALLY`.
    pub(crate) constraint_modes: HashMap<String, bool>,
    /// The tables written under a deferred constraint; the commit checks
    /// their deferred constraints before it can go through.
    pub(crate) deferred_tables: std::collections::HashSet<nodus_catalog::TableId>,
}

impl ActiveTxn {
    /// Whether the session is in a transaction block, which PostgreSQL's
    /// statements that need a transaction of their own (`VACUUM`,
    /// `CREATE INDEX CONCURRENTLY`, ...) refuse: a user's `BEGIN`, or the
    /// implicit block of a multi-statement simple query — but not the
    /// throwaway transaction a single statement wraps itself in.
    pub(crate) fn in_block(&self) -> bool {
        self.explicit || self.batch
    }

    pub(crate) fn new(txn_id: TxnId, read_ts: Timestamp, explicit: bool) -> Self {
        Self {
            txn_id,
            read_ts,
            started_micros: chrono::Utc::now().timestamp_micros(),
            temp_before: None,
            catalog: Default::default(),
            write_log: Vec::new(),
            overlay: std::collections::BTreeMap::new(),
            savepoints: Vec::new(),
            pending_insert_intents: Vec::new(),
            pending_insert_bytes: 0,
            insert_buffering_depth: 0,
            explicit,
            batch: false,
            read_only: false,
            isolation: "read committed".to_string(),
            queried: false,
            settings_before: HashMap::new(),
            local_settings: HashMap::new(),
            pending_notifications: Vec::new(),
            constraint_modes: HashMap::new(),
            deferred_tables: std::collections::HashSet::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Row {
    pub values: Vec<Value>,
}

pub trait Executor: Send + Sync {
    /// Infers parameter SQL types without executing the statement. Unknown
    /// contexts remain `None`; caller-specified types take precedence.
    fn infer_parameter_types(
        &self,
        _ctx: &ExecutionContext,
        _sql: &str,
    ) -> Result<Vec<Option<String>>> {
        Ok(vec![])
    }

    /// Execute a metadata-only probe prepared by the protocol handler.
    /// Even a zero-row projection can invoke volatile scalar expressions.
    fn describe_logical(&self, ctx: &ExecutionContext, probe: LogicalPlan) -> Result<QueryOutput> {
        session_env::describe(|| self.execute_logical(ctx, probe))
    }

    fn execute_logical(&self, ctx: &ExecutionContext, plan: LogicalPlan) -> Result<QueryOutput>;
    fn execute_physical(&self, ctx: &ExecutionContext, plan: PhysicalPlan) -> Result<Vec<Row>>;

    /// Releases any per-session state (GUC overlay, dangling transaction) when a
    /// connection closes. Default is a no-op for executors that hold none.
    fn end_session(&self, _session_id: &str) {}

    /// Takes the notices the session's statements raised since the last
    /// call (`table "t" does not exist, skipping`), oldest first, each a
    /// message with fields (see [`error_fields`]).
    fn take_notices(&self, _session_id: &str) -> Vec<String> {
        Vec::new()
    }

    /// Starts a session with the settings its client asked for when it
    /// connected (`application_name`, `TimeZone`), which `RESET` returns to.
    fn start_session(&self, _session_id: &str, _settings: &[(String, String)]) -> Result<()> {
        Ok(())
    }

    /// Takes the reported settings (`TimeZone`, `application_name`) the
    /// session's statements changed since the last call, with their new
    /// values, for the client's `ParameterStatus` messages.
    fn take_parameter_changes(&self, _session_id: &str) -> Vec<(String, String)> {
        Vec::new()
    }

    /// Takes the notifications (`NOTIFY`) for the session's channels since
    /// the last call: the sender's process id, the channel, and the payload.
    fn take_notifications(&self, _session_id: &str) -> Vec<(i32, String, String)> {
        Vec::new()
    }

    /// Executes `plan`, streaming its result to `sink`: the schema first, then
    /// each row. A plain single-table scan streams row-by-row with bounded
    /// memory; every other shape is fully executed and its rows then pushed.
    /// Returns the command tag. The default materializes via
    /// [`Executor::execute_logical`]; implementations override it to stream.
    fn execute_streaming(
        &self,
        ctx: &ExecutionContext,
        plan: LogicalPlan,
        sink: &mut dyn RowSink,
    ) -> Result<String> {
        let out = self.execute_logical(ctx, plan)?;
        sink.schema(out.columns, out.types);
        for row in out.rows {
            sink.row(row)?;
        }
        Ok(out.tag)
    }
}

/// Reserved KV key under which the catalog's serialized state is stored. The
/// leading NUL keeps it out of any `{table_id}:{pk}` row key space.
pub use nodus_storage_api::catalog::STATE_KEY as CATALOG_STATE_KEY;

/// Session GUC requesting linearizable reads (read-your-writes across nodes).
/// See [`MemExecutor::linearizable_reads`].
const LINEARIZABLE_READS_VAR: &str = "nodus.linearizable_reads";

/// A [`nodus_catalog::CatalogStore`] backed by a [`KvEngine`], so the catalog
/// persists into the same (crash-safe) store as user data — one durable
/// mechanism, one recovery path. Should wrap the node's *local* engine (a direct
/// materialization, like the meta store), not the routing engine.
pub struct KvCatalogStore {
    kv: Arc<dyn KvEngine>,
}

impl KvCatalogStore {
    pub fn new(kv: Arc<dyn KvEngine>) -> Self {
        Self { kv }
    }

    // Reconstruct a crashed single-key projection's identity from the last
    // committed physical version. A later projection gets a different WAL ID.
    fn projection_txn(key: &[u8], version: u64) -> TxnId {
        const NAMESPACE: uuid::Uuid = uuid::Uuid::from_u128(0xac2665b866235a6db651f42837e875bc);
        TxnId(uuid::Uuid::new_v5(
            &NAMESPACE,
            &[key, &version.to_be_bytes()].concat(),
        ))
    }

    fn persist(&self, key: &'static [u8], bytes: &[u8], timestamp: u64) -> Result<()> {
        let version = nodus_storage_api::catalog::key_version(self.kv.as_ref(), key)?;
        let txn = Self::projection_txn(key, version);
        let next = version
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("catalog timestamp exhausted"))?;
        let result = (|| {
            self.kv.write_intent_batch(
                txn,
                vec![nodus_storage_api::IntentOperation::Put {
                    key: Bytes::from_static(key),
                    value: Bytes::copy_from_slice(bytes),
                }],
            )?;
            self.kv.commit(txn, timestamp.max(next))?;
            Ok(())
        })();
        if result.is_err()
            && let Err(error) = self.kv.abort(txn)
        {
            tracing::warn!(%error, "failed to release catalog projection intent");
        }
        result
    }
}

impl nodus_catalog::CatalogStore for KvCatalogStore {
    fn load(&self) -> Result<Option<Vec<u8>>> {
        use nodus_storage_api::catalog::{SQL_STATE_KEY, STATE_KEY, key_version, read_at};
        let bytes = read_at(self.kv.as_ref(), u64::MAX)?;
        for key in [STATE_KEY, SQL_STATE_KEY] {
            let txn = Self::projection_txn(key, key_version(self.kv.as_ref(), key)?);
            let pending = self.kv.pending_intent_keys(txn);
            if !pending.is_empty() {
                anyhow::ensure!(
                    pending.iter().all(|k| k.as_ref() == key),
                    "catalog projection transaction contains unrelated keys"
                );
                self.kv.abort(txn)?;
            }
        }
        Ok(bytes.map(|b| b.to_vec()))
    }

    fn save(&self, bytes: &[u8]) -> Result<()> {
        use nodus_storage_api::catalog::SQL_STATE_KEY;
        let key = if self.kv.get(SQL_STATE_KEY, u64::MAX)?.is_some() {
            SQL_STATE_KEY
        } else {
            CATALOG_STATE_KEY
        };
        self.persist(key, bytes, nodus_storage_api::wallclock_micros())
    }

    fn save_at(&self, bytes: &[u8], timestamp: u64) -> Result<()> {
        self.persist(nodus_storage_api::catalog::SQL_STATE_KEY, bytes, timestamp)
    }
}

// MVP implementation mapping to required interfaces
#[allow(dead_code)]
pub struct MemExecutor {
    session_catalog: Arc<transaction_catalog::SessionCatalog>,
    iceberg: parking_lot::RwLock<Option<Arc<iceberg::Provider>>>,
    /// The catalog without the relations that hold user types.
    pub(crate) catalog_reader: Arc<dyn CatalogReader>,
    /// The whole catalog, for user types. See [`crate::user_types`].
    pub(crate) types_catalog: Arc<dyn CatalogReader>,
    pub(crate) catalog_writer: Arc<dyn CatalogWriter>,
    pub(crate) authz: Arc<dyn AuthzEngine>,
    pub(crate) audit: Arc<dyn AuditSink>,
    pub(crate) kv: Arc<dyn KvEngine>,
    pub(crate) txn: Arc<dyn TxnManager>,
    /// Active explicit transaction per session id (`BEGIN`..`COMMIT`/`ROLLBACK`).
    /// Keyed by session so one connection's transaction can't affect another's.
    pub(crate) active_txns: Arc<parking_lot::RwLock<HashMap<String, ActiveTxn>>>,
    /// Per-session GUC overlay (`SET`/`SHOW`). Keyed by session id; each value is
    /// a map of lowercased variable name to its set value. Cleared on session
    /// end so it cannot grow unbounded. See [`crate::session_vars`].
    pub(crate) session_vars: parking_lot::RwLock<HashMap<String, HashMap<String, String>>>,
    /// Per-session `SET ROLE` / `SET SESSION AUTHORIZATION` overrides, keyed
    /// by session id. Cleared on session end.
    pub(crate) session_roles: parking_lot::RwLock<HashMap<String, crate::roles::SessionRole>>,
    /// Set while a restore is replacing the engine's data: new statements are
    /// rejected so no query observes a partially restored state.
    pub(crate) restoring: Arc<std::sync::atomic::AtomicBool>,
    /// Writers hold this fence until KV commit acknowledgement. A statement
    /// takes its snapshot between completed publications.
    snapshot_publication: parking_lot::RwLock<()>,
    /// Drain/exclusion gate for restores. Each statement holds a read guard for
    /// its duration; a restore takes the write guard, which blocks until every
    /// in-flight statement has drained and then runs with exclusive access.
    pub(crate) restore_gate: Arc<parking_lot::RwLock<()>>,
    /// Sequence state access for `nextval` and friends.
    pub(crate) sequences: Arc<sequences::SequenceStore>,
    /// Notices raised per session and not yet taken by the wire layer.
    pub(crate) notices: parking_lot::Mutex<HashMap<String, Vec<String>>>,
    /// Per session, the settings its client asked for when it connected:
    /// what `RESET` returns to.
    pub(crate) session_resets: parking_lot::RwLock<HashMap<String, HashMap<String, String>>>,
    /// Per session, reported settings changed and not yet taken by the wire
    /// layer.
    pub(crate) parameter_changes: parking_lot::Mutex<HashMap<String, Vec<(String, String)>>>,
    /// Per session, its temporary relations. See [`crate::temp_tables`].
    pub(crate) temp_relations: parking_lot::Mutex<HashMap<String, temp_tables::TempRelations>>,
    /// Per session, the statements SQL `PREPARE` named.
    pub(crate) prepared:
        parking_lot::Mutex<HashMap<String, std::collections::BTreeMap<String, PreparedStatement>>>,
    /// Per session, its open cursors. See [`crate::cursors`].
    pub(crate) cursors: parking_lot::Mutex<HashMap<String, cursors::Cursors>>,
    /// Per session, its open large-object descriptors. See
    /// [`crate::largeobjects`].
    pub(crate) large_objects: parking_lot::Mutex<HashMap<String, largeobjects::Descriptors>>,
    /// The node's advisory locks.
    pub(crate) advisory: Arc<advisory::AdvisoryLocks>,
    /// The relations' statistics, as the `pg_stat_*` views report them.
    pub(crate) stats: Arc<stats::Stats>,
    /// Per session, the channels it listens on (`LISTEN`).
    pub(crate) listeners: parking_lot::RwLock<HashMap<String, std::collections::BTreeSet<String>>>,
    /// Per session, notifications for it not yet taken by the wire layer:
    /// the sender's process id, the channel, and the payload.
    pub(crate) notifications: parking_lot::Mutex<HashMap<String, Vec<(i32, String, String)>>>,
    /// Per session, what it is doing, for `pg_stat_activity`.
    pub(crate) activity: parking_lot::RwLock<HashMap<String, SessionActivity>>,
    /// Per session, the results of uncorrelated subqueries, by the
    /// subquery plan's JSON: PostgreSQL evaluates such a subquery once
    /// (`InitPlan`) or hashes its values, and the entry lives for one
    /// statement — [`Self::execute_logical`] clears the session's map when
    /// a statement starts.
    pub(crate) subplan_cache: parking_lot::Mutex<HashMap<String, HashMap<String, QueryOutput>>>,
}

/// What a session is doing, as `pg_stat_activity` shows it.
pub(crate) struct SessionActivity {
    pub(crate) principal: PrincipalId,
    /// When it connected, its current (or last) statement started, and its
    /// state last changed, microseconds since the epoch.
    pub(crate) backend_start: i64,
    pub(crate) query_start: i64,
    pub(crate) state_change: i64,
    /// Whether a statement is running.
    pub(crate) active: bool,
}

/// A statement SQL `PREPARE` keeps for its session.
pub(crate) struct PreparedStatement {
    pub(crate) statement: String,
    /// The parameters' types, as declared or else as their use shows them,
    /// and as declared (for the statement's text).
    pub(crate) param_types: Vec<String>,
    pub(crate) declared_types: Vec<String>,
    /// When it was prepared, microseconds since the epoch.
    pub(crate) prepared_at: i64,
    pub(crate) executions: i64,
}

impl MemExecutor {
    pub fn new(
        catalog_reader: Arc<dyn CatalogReader>,
        catalog_writer: Arc<dyn CatalogWriter>,
        authz: Arc<dyn AuthzEngine>,
        audit: Arc<dyn AuditSink>,
        kv: Arc<dyn KvEngine>,
        txn: Arc<dyn TxnManager>,
    ) -> Self {
        session_functions::server_started();
        let session_catalog = Arc::new(transaction_catalog::SessionCatalog {
            reader: catalog_reader,
            writer: catalog_writer,
            durable_cache: Default::default(),
            access: Default::default(),
            cache: Default::default(),
            initial: Default::default(),
            last_ddl: Default::default(),
            kv: kv.clone(),
            txn: txn.clone(),
        });
        let catalog_reader: Arc<dyn CatalogReader> = session_catalog.clone();
        let catalog_writer: Arc<dyn CatalogWriter> = session_catalog.clone();
        let authz = authz.with_catalog(catalog_reader.clone()).unwrap_or(authz);
        let active_txns = Arc::new(parking_lot::RwLock::new(HashMap::new()));
        let sequences = Arc::new(sequences::SequenceStore::new(
            session_catalog.clone(),
            active_txns.clone(),
            kv.clone(),
            txn.clone(),
        ));
        let types_catalog = catalog_reader;
        let catalog_reader: Arc<dyn CatalogReader> =
            Arc::new(user_types::RelationCatalog(types_catalog.clone()));
        Self {
            session_catalog,
            iceberg: Default::default(),
            catalog_reader,
            types_catalog,
            catalog_writer,
            authz,
            audit,
            kv,
            txn,
            sequences,
            active_txns,
            session_vars: parking_lot::RwLock::new(HashMap::new()),
            session_roles: parking_lot::RwLock::new(HashMap::new()),
            restoring: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            snapshot_publication: parking_lot::RwLock::new(()),
            restore_gate: Arc::new(parking_lot::RwLock::new(())),
            notices: parking_lot::Mutex::new(HashMap::new()),
            session_resets: parking_lot::RwLock::new(HashMap::new()),
            parameter_changes: parking_lot::Mutex::new(HashMap::new()),
            temp_relations: parking_lot::Mutex::new(HashMap::new()),
            prepared: parking_lot::Mutex::new(HashMap::new()),
            cursors: parking_lot::Mutex::new(HashMap::new()),
            large_objects: parking_lot::Mutex::new(HashMap::new()),
            advisory: Arc::new(advisory::AdvisoryLocks::default()),
            stats: stats::Stats::new(),
            listeners: parking_lot::RwLock::new(HashMap::new()),
            notifications: parking_lot::Mutex::new(HashMap::new()),
            subplan_cache: parking_lot::Mutex::new(HashMap::new()),
            activity: parking_lot::RwLock::new(HashMap::new()),
        }
    }

    /// Notes that the session's statement starts (`active`) or ends.
    fn note_activity(&self, ctx: &ExecutionContext, active: bool) {
        let now = session_env::wall_micros();
        let mut activity = self.activity.write();
        let entry = activity.entry(ctx.session_id.clone()).or_insert_with(|| {
            // A session's first statement is its connection.
            self.stats.session_started();
            SessionActivity {
                principal: ctx.principal_id,
                backend_start: now,
                query_start: now,
                state_change: now,
                active,
            }
        });
        entry.principal = ctx.principal_id;
        if active {
            entry.query_start = now;
        }
        entry.active = active;
        entry.state_change = now;
    }

    /// Forgets the session state `DISCARD ALL` clears besides settings,
    /// temporary relations, and sequence values: its prepared statements,
    /// channels, and advisory locks.
    pub(crate) fn discard_session_state(&self, session_id: &str) {
        self.prepared.lock().remove(session_id);
        self.cursors.lock().remove(session_id);
        self.listeners.write().remove(session_id);
        self.advisory.unlock_all(session_id);
    }

    /// Sends notifications from the session: when its transaction commits,
    /// or at once outside one.
    pub(crate) fn queue_notifications(&self, ctx: &ExecutionContext, notes: Vec<(String, String)>) {
        if notes.is_empty() {
            return;
        }
        // A batch's block is a transaction for `NOTIFY` too: the
        // notifications go out when it commits, or not at all.
        if let Some(txn) = self
            .active_txns
            .write()
            .get_mut(&ctx.session_id)
            .filter(|t| t.in_block())
        {
            txn.pending_notifications.extend(notes);
            return;
        }
        self.deliver_notifications(&ctx.session_id, notes);
    }

    /// Hands notifications to the sessions listening on their channels.
    pub(crate) fn deliver_notifications(&self, sender: &str, notes: Vec<(String, String)>) {
        let pid = temp_tables::backend_pid(sender) as i32;
        let listeners = self.listeners.read();
        let mut inbox = self.notifications.lock();
        for (channel, payload) in notes {
            for (session, channels) in listeners.iter() {
                if channels.contains(&channel) {
                    inbox.entry(session.clone()).or_default().push((
                        pid,
                        channel.clone(),
                        payload.clone(),
                    ));
                }
            }
        }
    }

    /// Raises a notice to the session running `ctx`'s statement.
    pub(crate) fn notice(&self, ctx: &ExecutionContext, notice: error_fields::DbError) {
        self.notices
            .lock()
            .entry(ctx.session_id.clone())
            .or_default()
            .push(notice.into_text());
    }

    /// Shared handle to the restore-in-progress flag, so the admin restore path
    /// can fence query execution while it replaces engine data.
    pub fn restoring_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.restoring.clone()
    }

    /// Shared handle to the restore drain/exclusion gate (take the write guard to
    /// drain in-flight statements and run a restore with exclusive access).
    pub fn restore_gate(&self) -> Arc<parking_lot::RwLock<()>> {
        self.restore_gate.clone()
    }

    /// Builds an executor over durable components (custom LSM + catalog snapshot)
    pub fn persistent(
        audit: Arc<dyn AuditSink>,
        data_dir: &str,
        encryption_key: Option<[u8; 32]>,
    ) -> Result<(Arc<MemExecutor>, Arc<MemoryCatalog>)> {
        let path = std::path::Path::new(data_dir);
        std::fs::create_dir_all(path)?;
        // Build the KV engine first, then back the catalog with it so both share
        // one durable store and recovery path.
        let kv = Arc::new(nodus_storage_lsm::LsmKvEngine::with_wal(
            path,
            encryption_key,
        )?);
        let cat = Arc::new(MemoryCatalog::with_store(Arc::new(KvCatalogStore::new(
            kv.clone(),
        )))?);

        if cat.get_database("default").is_err() {
            let db = cat.create_database(nodus_catalog::CreateDatabaseRequest {
                id: nodus_catalog::DatabaseId::new(),
                name: "default".into(),
                owner_role_id: None,
            })?;
            let schema = cat.create_schema(nodus_catalog::CreateSchemaRequest {
                id: nodus_catalog::SchemaId::new(),
                database_id: db.id,
                name: "public".into(),
                owner_role_id: None,
                managed_access: false,
            })?;
            let (role, grants) = nodus_catalog::initial_public_access(db.id, schema.id);
            cat.create_role(role)?;
            for grant in grants {
                cat.grant_privilege(grant)?;
            }
        }

        let txn = Arc::new(nodus_txn::MemTxnManager::new());
        let authz = Arc::new(nodus_authz::DefaultAuthzEngine::new(cat.clone()));

        let exec = Arc::new(MemExecutor::new(
            cat.clone(),
            cat.clone(),
            authz,
            audit,
            kv,
            txn,
        ));
        Ok((exec, cat))
    }
    /// Builds an executor over fresh in-memory components and returns it
    /// together with the shared catalog, so callers (e.g. the server) can seed
    /// principals/grants and an authenticator against the same catalog. Audit
    /// events are written to `audit`.
    pub fn shared(audit: Arc<dyn AuditSink>) -> (Arc<MemExecutor>, Arc<MemoryCatalog>) {
        let cat = Arc::new(MemoryCatalog::new());

        let db = cat
            .create_database(nodus_catalog::CreateDatabaseRequest {
                id: nodus_catalog::DatabaseId::new(),
                name: "default".into(),
                owner_role_id: None,
            })
            .unwrap();
        let schema = cat
            .create_schema(nodus_catalog::CreateSchemaRequest {
                id: nodus_catalog::SchemaId::new(),
                database_id: db.id,
                name: "public".into(),
                owner_role_id: None,
                managed_access: false,
            })
            .unwrap();
        let (role, grants) = nodus_catalog::initial_public_access(db.id, schema.id);
        cat.create_role(role).unwrap();
        for grant in grants {
            cat.grant_privilege(grant).unwrap();
        }

        let kv = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let txn = Arc::new(nodus_txn::MemTxnManager::new());
        let authz = Arc::new(nodus_authz::DefaultAuthzEngine::new(cat.clone()));
        let exec = Arc::new(MemExecutor::new(
            cat.clone(),
            cat.clone(),
            authz,
            audit,
            kv,
            txn,
        ));
        (exec, cat)
    }

    /// Runs one MVCC garbage-collection pass at the transaction manager's safe
    /// watermark. Returns the number of versions reclaimed.
    pub fn run_gc(&self) -> Result<usize> {
        self.run_gc_with_protected_watermark(None)
    }

    /// Runs MVCC garbage collection while honoring an external protected
    /// timestamp, such as the oldest retained backup snapshot. The effective
    /// watermark is the lower of the transaction-safe watermark and the
    /// protected timestamp.
    pub fn run_gc_with_protected_watermark(&self, protected: Option<Timestamp>) -> Result<usize> {
        // Pinning an older, pre-DDL snapshot and reclaiming versions must
        // exclude one another until the chosen timestamp is registered.
        let _publication = self.snapshot_publication.write();
        let txn_watermark = self.txn.gc_watermark();
        let watermark = protected.map_or(txn_watermark, |ts| txn_watermark.min(ts));
        self.kv.garbage_collect(watermark)
    }

    /// Exposes the underlying key-value engine, e.g., for backup payload extraction.
    pub fn kv(&self) -> Arc<dyn KvEngine> {
        self.kv.clone()
    }

    /// Read timestamp for a session: its active transaction's snapshot, or the
    /// latest committed state when the session has no open transaction.
    /// The session context scalar functions see while a statement runs.
    pub(crate) fn session_env(&self, ctx: &ExecutionContext) -> session_env::SessionEnv {
        let statement_micros = session_env::wall_micros();
        let transaction_micros = self
            .active_txns
            .read()
            .get(&ctx.session_id)
            .map_or(statement_micros, |txn| txn.started_micros);
        let backend_pid = temp_tables::backend_pid(&ctx.session_id);
        let authenticated = self
            .catalog_reader
            .get_principal_by_id(ctx.principal_id)
            .map(|p| p.name)
            .unwrap_or_else(|_| "unknown".to_string());
        let session_role = self.session_role(&ctx.session_id);
        let session_user = match &session_role {
            Some(role) if role.session_authorization => role.name.clone(),
            _ => authenticated.clone(),
        };
        let in_explicit_txn = self
            .active_txns
            .read()
            .get(&ctx.session_id)
            .is_some_and(|t| t.explicit);
        let read_ts = self.read_ts(&ctx.session_id);
        session_env::SessionEnv {
            user: session_role.map_or(authenticated, |role| role.name),
            session_user,
            settings: {
                let mut settings = self
                    .session_vars
                    .read()
                    .get(&ctx.session_id)
                    .cloned()
                    .unwrap_or_default();
                if let Some(txn) = self.active_txns.read().get(&ctx.session_id) {
                    let read_only = if txn.read_only { "on" } else { "off" };
                    settings.insert("transaction_read_only".into(), read_only.into());
                    settings.insert("transaction_isolation".into(), txn.isolation.clone());
                }
                settings
            },
            staged_settings: Vec::new(),
            staged_notices: Vec::new(),
            staged_notifications: Vec::new(),
            advisory: Some(self.advisory.clone()),
            stats: Some(self.stats.clone()),
            authz: Some((self.authz.clone(), self.effective_principal(ctx))),
            actor: ctx.principal_id,
            audit: self.audit.clone(),
            in_explicit_txn,
            transaction_micros,
            statement_micros,
            backend_pid,
            session_id: ctx.session_id.clone(),
            database_id: ctx.database_id,
            sequences: Some(self.sequences.clone()),
            catalog: Some(self.catalog_reader.clone()),
            types: Some(self.types_catalog.clone()),
            storage: Some((self.kv.clone(), read_ts)),
            cancellation: ctx.cancellation.clone(),
        }
    }

    pub(crate) fn read_ts(&self, session: &str) -> Timestamp {
        match self.active_txns.read().get(session) {
            Some(txn) => txn.read_ts,
            None => u64::MAX,
        }
    }

    /// Whether the session opted into linearizable reads via the
    /// `nodus.linearizable_reads` GUC (`SET nodus.linearizable_reads = on`).
    /// Default off — reads serve from the local replica's snapshot, which is fast
    /// but can lag the leader; turning it on trades a Raft ReadIndex round-trip
    /// for read-your-writes guarantees across nodes.
    fn linearizable_reads(&self, session: &str) -> bool {
        self.session_vars
            .read()
            .get(session)
            .and_then(|vars| vars.get(LINEARIZABLE_READS_VAR))
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "on" | "true" | "1" | "yes"))
            .unwrap_or(false)
    }

    /// When the session requested linearizable reads, force the engine to reflect
    /// every write committed before this read for the group that owns `key`. A
    /// no-op under the default snapshot consistency and for non-replicated
    /// engines. MUST run on a blocking thread (the Raft barrier blocks).
    pub(crate) fn maybe_read_barrier(&self, session: &str, key: &[u8]) -> Result<()> {
        if self.linearizable_reads(session) {
            self.kv.read_barrier(key)?;
        }
        Ok(())
    }

    pub(crate) fn maybe_read_range_barrier(&self, session: &str, range: KeyRange) -> Result<()> {
        if self.linearizable_reads(session) {
            self.kv.read_range_barrier(range)?;
        }
        Ok(())
    }

    /// Returns the session's active txn id. Expects a transaction to be active.
    fn txn_for(&self, session: &str) -> Result<TxnId> {
        match self.active_txns.read().get(session) {
            Some(txn) => Ok(txn.txn_id),
            None => anyhow::bail!("No active transaction for session"),
        }
    }

    /// A table's columns, for restoring decoded rows' types; empty for a
    /// relation the catalog does not know.
    fn table_columns(&self, table_id: TableId) -> Vec<ColumnDescriptor> {
        self.catalog_reader
            .get_table_by_id(table_id)
            .map(|t| t.columns)
            .unwrap_or_default()
    }

    /// Decodes a stored row into typed values (see [`crate::value::restore_row`]),
    /// computing its virtual generated columns from the rest.
    fn decode_row(bytes: &[u8], columns: &[ColumnDescriptor]) -> Result<Vec<Value>> {
        let mut row: Vec<Value> = serde_json::from_slice(bytes)?;
        // A row written before a column was added need not have its slot
        // yet: the added column reads NULL until the row is rewritten.
        if row.len() < columns.len() {
            row.resize(columns.len(), Value::Null);
        }
        crate::value::restore_row(&mut row, columns);
        crate::dml::compute_virtual_columns(&mut row, columns);
        Ok(row)
    }

    /// Scans all visible rows of a table, decoding each into typed values.
    pub(crate) fn scan_rows(&self, table_id: TableId, session: &str) -> Result<Vec<Vec<Value>>> {
        Ok(self
            .scan_rows_keyed(table_id, session)?
            .into_iter()
            .map(|(_, row)| row)
            .collect())
    }

    /// Like [`Self::scan_rows`] but returns each row paired with its storage key.
    /// Mutations (UPDATE/DELETE) use the actual stored key rather than
    /// re-deriving it from row content, so rows written under any key scheme
    /// (including data from an older binary) stay addressable.
    pub(crate) fn scan_rows_keyed(
        &self,
        table_id: TableId,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        let start = Bytes::from(format!("{}:", table_id));
        let end = Bytes::from(format!("{};", table_id));
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: start.clone(),
                end: end.clone(),
            },
        )?;
        let columns = self.table_columns(table_id);
        let mut keyed_rows = std::collections::BTreeMap::new();
        for pair in self.kv.scan(KeyRange { start, end }, read_ts)? {
            let pair = pair?;
            keyed_rows.insert(
                String::from_utf8_lossy(&pair.key).to_string(),
                Self::decode_row(&pair.value, &columns)?,
            );
        }
        if let Some(txn) = self.active_txns.read().get(session) {
            let start = format!("{}:", table_id);
            let end = format!("{};", table_id);
            for (key, value) in txn.overlay.range(start..end) {
                match value {
                    Some(encoded) => {
                        keyed_rows
                            .insert(key.clone(), Self::decode_row(encoded.as_bytes(), &columns)?);
                    }
                    None => {
                        keyed_rows.remove(key);
                    }
                }
            }
        }
        Ok(keyed_rows.into_iter().collect())
    }

    /// Like [`Self::scan_rows`] but stops after `cap` rows, for `LIMIT`/`OFFSET`
    /// push-down: the underlying KV scan yields keys in order, so consuming only
    /// the first `cap` of them avoids reading (and deserializing) the whole table
    /// for a query that only needs a bounded prefix.
    ///
    /// Returns `None` — signalling the caller to fall back to a full
    /// [`Self::scan_rows`] — when the session has uncommitted overlay rows in this
    /// table's range, since a capped committed scan could otherwise skip a pending
    /// row that sorts within the cap. A read-only/autocommit statement has no such
    /// overlay, which is the case this optimization targets.
    pub(crate) fn scan_rows_capped(
        &self,
        table_id: TableId,
        session: &str,
        cap: usize,
    ) -> Result<Option<Vec<Vec<Value>>>> {
        if let Some(txn) = self.active_txns.read().get(session) {
            let start = format!("{}:", table_id);
            let end = format!("{};", table_id);
            if txn.overlay.range(start..end).next().is_some() {
                return Ok(None);
            }
        }
        let read_ts = self.read_ts(session);
        let start = Bytes::from(format!("{}:", table_id));
        let end = Bytes::from(format!("{};", table_id));
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: start.clone(),
                end: end.clone(),
            },
        )?;
        let columns = self.table_columns(table_id);
        let mut rows = Vec::with_capacity(cap.min(1024));
        for pair in self.kv.scan(KeyRange { start, end }, read_ts)?.take(cap) {
            let pair = pair?;
            rows.push(Self::decode_row(&pair.value, &columns)?);
        }
        Ok(Some(rows))
    }

    /// Scans a secondary index to quickly look up primary keys, then fetches those rows.
    pub(crate) fn index_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        table_id: TableId,
        types: &[String],
        ordered: bool,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        if ordered
            && let Some(hex) = types
                .first()
                .and_then(|ty| crate::index_keys::key_component(index_val, ty))
        {
            return self.index_prefix_scan(index_id, &hex, None, table_id, session);
        }
        let read_ts = self.read_ts(session);
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{table_id}:")),
                end: Bytes::from(format!("{table_id};")),
            },
        )?;
        let columns = self.table_columns(table_id);
        let mut rows = Vec::new();
        for (pk, _) in self.index_entries(index_id, index_val, types, ordered, read_ts)? {
            let row_key = Bytes::from(format!("{table_id}:{pk}"));
            if let Some(row_val) = self.kv.get(&row_key, read_ts)? {
                rows.push((pk, Self::decode_row(&row_val, &columns)?));
            }
        }
        Ok(rows)
    }

    /// The entry keys' tails (`{components}-{pk}`) under an encoded key
    /// prefix, optionally bounded on the component that follows the
    /// equalities, each with the entry's payload.
    fn prefix_entry_tails(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<(&str, Option<&(Value, bool)>, Option<&(Value, bool)>)>,
        read_ts: u64,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let Some((_, start, end)) = Self::index_prefix_region(index_id, prefix_hex, bounds) else {
            return Ok(Vec::new());
        };
        let whole = format!("i:{index_id}:");
        let mut entries = Vec::new();
        for pair in self.kv.scan(
            KeyRange {
                start: Bytes::from(start),
                end: Bytes::from(end),
            },
            read_ts,
        )? {
            let pair = pair?;
            let key_str = String::from_utf8_lossy(&pair.key);
            if let Some(tail) = key_str.strip_prefix(&whole) {
                entries.push((tail.to_string(), pair.value.to_vec()));
            }
        }
        Ok(entries)
    }

    /// How many entries an index holds under an encoded key prefix, within
    /// optional bounds — what a bitmap scan's choice is made on.
    pub(crate) fn index_prefix_count(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<(&str, Option<&(Value, bool)>, Option<&(Value, bool)>)>,
        session: &str,
    ) -> usize {
        let read_ts = self.read_ts(session);
        self.prefix_entry_tails(index_id, prefix_hex, bounds, read_ts)
            .map(|entries| entries.len())
            .unwrap_or(0)
    }

    /// The rows a bitmap of an index's entries point at: every matching row
    /// key gathered first, then the table read in its own order, as
    /// PostgreSQL's `Bitmap Heap Scan` does.
    pub(crate) fn bitmap_heap_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<(&str, Option<&(Value, bool)>, Option<&(Value, bool)>)>,
        table_id: TableId,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        let mut wanted = std::collections::HashSet::new();
        for (tail, _) in self.prefix_entry_tails(index_id, prefix_hex, bounds, read_ts)? {
            if let Some((_, pk)) = tail.split_once('-') {
                wanted.insert(pk.to_string());
            }
        }
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{table_id}:")),
                end: Bytes::from(format!("{table_id};")),
            },
        )?;
        let columns = self.table_columns(table_id);
        let start = Bytes::from(format!("{table_id}:"));
        let end = Bytes::from(format!("{table_id};"));
        let mut rows = Vec::new();
        for pair in self.kv.scan(KeyRange { start, end }, read_ts)? {
            let pair = pair?;
            let key_str = String::from_utf8_lossy(&pair.key);
            let Some(pk) = key_str.strip_prefix(&format!("{table_id}:")) else {
                continue;
            };
            if wanted.contains(pk) {
                rows.push((pk.to_string(), Self::decode_row(&pair.value, &columns)?));
            }
        }
        Ok(rows)
    }

    /// The rows an index's entries under an encoded key prefix point at:
    /// the stored rows, fetched by their keys.
    pub(crate) fn index_prefix_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<(&str, Option<&(Value, bool)>, Option<&(Value, bool)>)>,
        table_id: TableId,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        // Barrier the table group whose rows this index lookup will fetch.
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{table_id}:")),
                end: Bytes::from(format!("{table_id};")),
            },
        )?;
        let columns = self.table_columns(table_id);
        let mut rows = Vec::new();
        for (tail, _) in self.prefix_entry_tails(index_id, prefix_hex, bounds, read_ts)? {
            let Some((_, pk)) = tail.split_once('-') else {
                continue;
            };
            let row_key = Bytes::from(format!("{table_id}:{pk}"));
            if let Some(row_val) = self.kv.get(&row_key, read_ts)? {
                rows.push((pk.to_string(), Self::decode_row(&row_val, &columns)?));
            }
        }
        Ok(rows)
    }

    /// The row at an index's end, for `min`/`max`: the first entry's row
    /// (or, when `first` is false, the last's) — the one-entry index read
    /// PostgreSQL plans for them.
    pub(crate) fn index_end_rows(
        &self,
        index_id: nodus_catalog::IndexId,
        table_id: TableId,
        data_type: &str,
        first: bool,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        // Barrier the table group whose row this index lookup will fetch.
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{table_id}:")),
                end: Bytes::from(format!("{table_id};")),
            },
        )?;
        let columns = self.table_columns(table_id);
        let Some((_, start, end)) = Self::index_prefix_region(index_id, "", None) else {
            return Ok(Vec::new());
        };
        let whole = format!("i:{index_id}:");
        let mut chosen: Option<String> = None;
        for pair in self.kv.scan(
            KeyRange {
                start: Bytes::from(start),
                end: Bytes::from(end),
            },
            read_ts,
        )? {
            let pair = pair?;
            let key = String::from_utf8_lossy(&pair.key);
            let Some(tail) = key.strip_prefix(&whole) else {
                continue;
            };
            let Some((components, pk)) = tail.split_once('-') else {
                continue;
            };
            if first {
                chosen = Some(pk.to_string());
                break;
            }
            // Nulls sort after values, so the greatest is the last entry
            // that is not one.
            let component = components.split('!').next().unwrap_or(components);
            if Self::decode_key_component(component, data_type, true)
                .is_some_and(|value| value != Value::Null)
            {
                chosen = Some(pk.to_string());
            }
        }
        let Some(pk) = chosen else {
            return Ok(Vec::new());
        };
        let row_key = Bytes::from(format!("{table_id}:{pk}"));
        if let Some(row_val) = self.kv.get(&row_key, read_ts)? {
            return Ok(vec![(pk, Self::decode_row(&row_val, &columns)?)]);
        }
        Ok(Vec::new())
    }

    /// The rows an index's entries under an encoded key prefix hold
    /// themselves: every key column's value decoded from the entry key, the
    /// `INCLUDE` columns' from the payload.
    pub(crate) fn index_only_prefix_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<(&str, Option<&(Value, bool)>, Option<&(Value, bool)>)>,
        table: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        let (types, ordered) = Self::index_entry_encoding(table, index);
        let key_positions: Vec<Option<usize>> = index
            .key_columns
            .iter()
            .map(|key| table.columns.iter().position(|c| c.id == key.column_id))
            .collect();
        let mut rows = Vec::new();
        for (tail, payload) in self.prefix_entry_tails(index_id, prefix_hex, bounds, read_ts)? {
            let Some((components, pk)) = tail.split_once('-') else {
                continue;
            };
            // An index with no `INCLUDE` columns carries a key value and an
            // empty payload.
            if payload.is_empty() && !index.include_columns.is_empty() {
                continue;
            }
            let included = Self::decode_row(
                &payload,
                &index
                    .include_columns
                    .iter()
                    .filter_map(|id| table.columns.iter().find(|c| c.id == *id))
                    .cloned()
                    .collect::<Vec<_>>(),
            )?;
            let mut row = vec![Value::Null; table.columns.len()];
            for (at, component) in components.split('!').enumerate() {
                let Some(position) = key_positions.get(at).copied().flatten() else {
                    continue;
                };
                let Some(data_type) = types.get(at) else {
                    continue;
                };
                if let Some(value) = Self::decode_key_component(component, data_type, ordered) {
                    row[position] = value;
                }
            }
            for (id, value) in index.include_columns.iter().zip(included) {
                if let Some(at) = table.columns.iter().position(|c| c.id == *id) {
                    row[at] = value;
                }
            }
            rows.push((pk.to_string(), row));
        }
        Ok(rows)
    }

    /// The entries under one leading value of an index: each row's key and
    /// the entry's payload (an index's `INCLUDE` columns).
    pub(crate) fn index_entries(
        &self,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        types: &[String],
        ordered: bool,
        read_ts: u64,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let (prefix, start, end) = match ordered.then(|| {
            crate::index_keys::key_component(index_val, types.first()?)
                .and_then(|hex| Self::index_prefix_region(index_id, &hex, None))
        }) {
            Some(Some(region)) => region,
            _ => {
                // The legacy text encoding: one escaped value, `:`-separated.
                let escaped = Self::escape_index_value(&render(&crate::value::key_form(index_val)));
                let prefix = format!("i:{}:{}:", index_id, escaped);
                (
                    prefix.clone(),
                    prefix,
                    format!("i:{}:{};", index_id, escaped),
                )
            }
        };
        self.entries_between(&prefix, &start, &end, read_ts)
    }

    /// The entries between two keys, each with its row key (the key's tail
    /// after `prefix`).
    fn entries_between(
        &self,
        prefix: &str,
        start: &str,
        end: &str,
        read_ts: u64,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let start = Bytes::from(start.to_string());
        let end = Bytes::from(end.to_string());
        let mut entries = Vec::new();
        for pair in self.kv.scan(KeyRange { start, end }, read_ts)? {
            let pair = pair?;
            let key_str = String::from_utf8_lossy(&pair.key);
            if let Some(pk) = key_str.strip_prefix(prefix) {
                entries.push((pk.to_string(), pair.value.to_vec()));
            }
        }
        Ok(entries)
    }

    /// The entries of an index's leading column between two bounds, with the
    /// rows they point at: `<`, `<=`, `>`, `>=` and their conjunctions, read
    /// from the index's key order.
    pub(crate) fn index_range_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        table_id: TableId,
        data_type: &str,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        self.index_prefix_scan(
            index_id,
            "",
            Some((data_type, lower, upper)),
            table_id,
            session,
        )
    }

    /// An index-only range scan: like [`Self::index_only_scan`], over the
    /// entries between two bounds, each row's leading value decoded from its
    /// entry key.
    pub(crate) fn index_only_range_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        table: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let (types, _) = Self::index_entry_encoding(table, index);
        let Some(data_type) = types.first().cloned() else {
            return Ok(Vec::new());
        };
        self.index_only_prefix_scan(
            index_id,
            "",
            Some((&data_type, lower, upper)),
            table,
            index,
            session,
        )
    }

    fn decode_key_component(encoded: &str, data_type: &str, ordered: bool) -> Option<Value> {
        if !ordered {
            // The legacy encoding is the escaped rendering of the value.
            let unescaped = encoded.replace("\\:", ":").replace("\\\\", "\\");
            return Some(Value::Text(unescaped));
        }
        let bytes: Vec<u8> = encoded
            .as_bytes()
            .chunks(2)
            .filter_map(|pair| {
                std::str::from_utf8(pair)
                    .ok()
                    .and_then(|text| u8::from_str_radix(text, 16).ok())
            })
            .collect();
        match bytes.first()? {
            0x02 => Some(Value::Null),
            0x01 => {
                let payload = &bytes[1..bytes.len().saturating_sub(1)];
                // A temporal column's bytes are the instant's count.
                if let Some(kind) = crate::datetime::Kind::of_type(data_type)
                    && payload.len() == 8
                {
                    use crate::datetime::Kind;
                    let raw = (u64::from_be_bytes(payload.try_into().ok()?) ^ (1 << 63)) as i64;
                    return Some(match kind {
                        Kind::Date => Value::Text(crate::datetime::format_date(
                            chrono::NaiveDate::default()
                                .checked_add_days(chrono::Days::new(raw.max(0) as u64))?,
                        )),
                        Kind::Timestamp | Kind::TimestampTz => {
                            let instant = chrono::DateTime::from_timestamp_micros(raw)?;
                            Value::Text(crate::value::format_timestamp(
                                instant.naive_utc(),
                                matches!(kind, Kind::TimestampTz),
                            ))
                        }
                        _ => return None,
                    });
                }
                match crate::value::column_type(data_type) {
                    crate::value::ColumnType::Int if payload.len() == 8 => {
                        let raw = u64::from_be_bytes(payload.try_into().ok()?) ^ (1 << 63);
                        Some(Value::Int(raw as i64))
                    }
                    crate::value::ColumnType::Float if payload.len() == 8 => {
                        let bits = u64::from_be_bytes(payload.try_into().ok()?);
                        let unflipped = if bits & (1 << 63) != 0 {
                            bits ^ (1 << 63)
                        } else {
                            !bits
                        };
                        Some(Value::Float(f64::from_bits(unflipped)))
                    }
                    crate::value::ColumnType::Bool if payload.len() == 1 => {
                        Some(Value::Bool(payload[0] != 0))
                    }
                    _ => {
                        // Text, or a temporal instant: the bytes were the
                        // UTF-8 text of the value.
                        let text = std::str::from_utf8(payload).ok()?;
                        Some(Value::Text(text.to_string()))
                    }
                }
            }
            _ => None,
        }
    }

    /// An index-only scan: the row's columns synthesized from the entry key
    /// (its leading value) and the `INCLUDE` payload.
    pub(crate) fn index_only_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        table: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let (types, ordered) = Self::index_entry_encoding(table, index);
        if ordered
            && let Some(hex) = types
                .first()
                .and_then(|ty| crate::index_keys::key_component(index_val, ty))
        {
            return self.index_only_prefix_scan(index_id, &hex, None, table, index, session);
        }
        let read_ts = self.read_ts(session);
        let mut rows = Vec::new();
        for (pk, payload) in self.index_entries(index_id, index_val, &types, ordered, read_ts)? {
            if payload.is_empty() && !index.include_columns.is_empty() {
                continue;
            }
            let included = Self::decode_row(
                &payload,
                &index
                    .include_columns
                    .iter()
                    .filter_map(|id| table.columns.iter().find(|c| c.id == *id))
                    .cloned()
                    .collect::<Vec<_>>(),
            )?;
            let mut row = vec![Value::Null; table.columns.len()];
            for key in &index.key_columns {
                if crate::index_keys::is_expression_key(key) {
                    continue;
                }
                if let Some(at) = table.columns.iter().position(|c| c.id == key.column_id) {
                    row[at] = index_val.clone();
                }
            }
            for (id, value) in index.include_columns.iter().zip(included) {
                if let Some(at) = table.columns.iter().position(|c| c.id == *id) {
                    row[at] = value;
                }
            }
            rows.push((pk, row));
        }
        Ok(rows)
    }

    /// Merges the session's uncommitted overlay into committed range
    /// index-scan results, as `merge_overlay_eq` does for one value.
    pub(crate) fn merge_overlay_range(
        &self,
        committed: Vec<(String, Vec<Value>)>,
        table_id: TableId,
        col_pos: Option<usize>,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        session: &str,
    ) -> Vec<Vec<Value>> {
        let mut map: std::collections::BTreeMap<String, Vec<Value>> =
            committed.into_iter().collect();
        let columns = self.table_columns(table_id);
        if let Some(txn) = self.active_txns.read().get(session) {
            let start = format!("{}:", table_id);
            let end = format!("{};", table_id);
            for (key, value) in txn.overlay.range(start.clone()..end) {
                let pk = key.strip_prefix(&start).unwrap_or(key).to_string();
                match value {
                    None => {
                        map.remove(&pk);
                    }
                    Some(encoded) => {
                        if let Ok(row) = Self::decode_row(encoded.as_bytes(), &columns) {
                            let within = col_pos.and_then(|p| row.get(p)).is_some_and(|value| {
                                lower.as_ref().is_none_or(|(bound, inclusive)| {
                                    match compare(value, bound) {
                                        std::cmp::Ordering::Greater => true,
                                        std::cmp::Ordering::Equal => *inclusive,
                                        std::cmp::Ordering::Less => false,
                                    }
                                }) && upper
                                    .as_ref()
                                    .is_none_or(|(bound, inclusive)| match compare(value, bound) {
                                        std::cmp::Ordering::Less => true,
                                        std::cmp::Ordering::Equal => *inclusive,
                                        std::cmp::Ordering::Greater => false,
                                    })
                            });
                            if within {
                                map.insert(pk, row);
                            } else {
                                map.remove(&pk);
                            }
                        }
                    }
                }
            }
        }
        map.into_values().collect()
    }

    /// Merges the session's uncommitted overlay into committed equality
    /// index-scan results, each keyed by the row's stored key. This lets an
    /// equality lookup use the index *inside* a transaction instead of falling
    /// back to a full table scan, while staying consistent with the txn's own
    /// pending writes, which the overlay keys by the same `{table_id}:{key}`.
    pub(crate) fn merge_overlay_eq(
        &self,
        committed: Vec<(String, Vec<Value>)>,
        table_id: TableId,
        col_pos: Option<usize>,
        val: &Value,
        session: &str,
    ) -> Vec<Vec<Value>> {
        self.merge_overlay_by(committed, table_id, session, |row| {
            col_pos
                .and_then(|p| row.get(p))
                .map(|cv| compare(cv, val) == std::cmp::Ordering::Equal)
                .unwrap_or(false)
        })
    }

    /// As [`Self::merge_overlay_eq`], with the caller's test deciding which
    /// of the session's own rows the scan's condition matches.
    pub(crate) fn merge_overlay_by(
        &self,
        committed: Vec<(String, Vec<Value>)>,
        table_id: TableId,
        session: &str,
        matches: impl Fn(&[Value]) -> bool,
    ) -> Vec<Vec<Value>> {
        let mut map: std::collections::BTreeMap<String, Vec<Value>> =
            committed.into_iter().collect();
        let columns = self.table_columns(table_id);
        if let Some(txn) = self.active_txns.read().get(session) {
            let start = format!("{}:", table_id);
            let end = format!("{};", table_id);
            for (key, value) in txn.overlay.range(start.clone()..end) {
                let pk = key.strip_prefix(&start).unwrap_or(key).to_string();
                match value {
                    None => {
                        map.remove(&pk);
                    }
                    Some(encoded) => {
                        if let Ok(row) = Self::decode_row(encoded.as_bytes(), &columns) {
                            if matches(&row) {
                                map.insert(pk, row);
                            } else {
                                map.remove(&pk);
                            }
                        }
                    }
                }
            }
        }
        map.into_values().collect()
    }

    /// The row stored under `pk` in a table, as the session sees it (its own
    /// pending write first).
    pub(crate) fn get_row(
        &self,
        table_id: TableId,
        pk: &str,
        session: &str,
    ) -> Result<Option<Vec<Value>>> {
        let key = format!("{table_id}:{pk}");
        let columns = self.table_columns(table_id);
        if let Some(txn) = self.active_txns.read().get(session)
            && let Some(pending) = txn.overlay.get(&key)
        {
            return pending
                .as_ref()
                .map(|encoded| Self::decode_row(encoded.as_bytes(), &columns))
                .transpose();
        }
        let read_ts = self.read_ts(session);
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{}:", table_id)),
                end: Bytes::from(format!("{};", table_id)),
            },
        )?;
        self.kv
            .get(&Bytes::from(key), read_ts)?
            .map(|bytes| Self::decode_row(&bytes, &columns))
            .transpose()
    }

    /// The rows an index lists under `index_val`, as the session sees them
    /// (its own pending index entries and rows included), keyed by primary key.
    pub(crate) fn index_rows(
        &self,
        tbl: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        key: &[Value],
        table_id: TableId,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let (types, ordered) = Self::index_entry_encoding(tbl, index);
        let region = key
            .first()
            .and_then(|_| {
                ordered
                    .then(|| Self::index_key_components(&types, key))
                    .flatten()
            })
            .and_then(|hex| Self::index_prefix_region(index.id, &hex, None));
        let (prefix, start, end) = match region {
            Some(region) => region,
            None => {
                let leading = key.first().unwrap_or(&Value::Null);
                let escaped = Self::escape_index_value(&render(&crate::value::key_form(leading)));
                let prefix = format!("i:{}:{}:", index.id, escaped);
                (
                    prefix.clone(),
                    prefix,
                    format!("i:{}:{};", index.id, escaped),
                )
            }
        };
        let read_ts = self.read_ts(session);
        let mut pks = std::collections::BTreeSet::new();
        for pair in self.kv.scan(
            KeyRange {
                start: Bytes::from(start),
                end: Bytes::from(end.clone()),
            },
            read_ts,
        )? {
            let pair = pair?;
            if let Some(pk) = String::from_utf8_lossy(&pair.key).strip_prefix(&prefix) {
                pks.insert(pk.to_string());
            }
        }
        if let Some(txn) = self.active_txns.read().get(session) {
            for (key, entry) in txn.overlay.range(prefix.clone()..end) {
                if let Some(pk) = key.strip_prefix(&prefix) {
                    if entry.is_some() {
                        pks.insert(pk.to_string());
                    } else {
                        pks.remove(pk);
                    }
                }
            }
        }
        let mut rows = Vec::new();
        for pk in pks {
            if let Some(row) = self.get_row(table_id, &pk, session)? {
                rows.push((pk, row));
            }
        }
        Ok(rows)
    }

    const INSERT_INTENT_BATCH_OPS: usize = 128;
    const INSERT_INTENT_BATCH_BYTES: usize = 1024 * 1024;

    pub(crate) fn begin_insert_buffering(&self, session: &str) {
        if let Some(txn) = self.active_txns.write().get_mut(session) {
            txn.insert_buffering_depth += 1;
        }
    }

    pub(crate) fn finish_insert_buffering(&self, session: &str) -> Result<()> {
        let flush = self
            .active_txns
            .write()
            .get_mut(session)
            .is_some_and(|txn| {
                if txn.insert_buffering_depth > 0 {
                    txn.insert_buffering_depth -= 1;
                }
                txn.insert_buffering_depth == 0 && !txn.pending_insert_intents.is_empty()
            });
        if flush {
            self.flush_insert_intents(session)?;
        }
        Ok(())
    }

    fn flush_insert_intents(&self, session: &str) -> Result<()> {
        let Some((txn_id, operations)) = self.active_txns.write().get_mut(session).map(|txn| {
            let operations = std::mem::take(&mut txn.pending_insert_intents);
            txn.pending_insert_bytes = 0;
            (txn.txn_id, operations)
        }) else {
            return Ok(());
        };
        if operations.is_empty() {
            return Ok(());
        }
        self.kv.write_intent_batch(txn_id, operations)?;
        Ok(())
    }

    /// Writes a row value at `key`, using the session's txn.
    pub(crate) fn write_row(&self, session: &str, key: String, value: String) -> Result<()> {
        let txn_id = self.txn_for(session)?;
        self.session_catalog.register_write()?;
        self.txn.track_write(txn_id, key.as_bytes().to_vec())?;
        let buffering = self
            .active_txns
            .read()
            .get(session)
            .is_some_and(|txn| txn.insert_buffering_depth > 0);
        if !buffering {
            self.kv
                .write_intent(txn_id, Bytes::from(key.clone()), Bytes::from(value.clone()))?;
            if let Some(txn) = self.active_txns.write().get_mut(session) {
                txn.write_log.push(key.clone());
                txn.overlay.insert(key, Some(value));
            }
            return Ok(());
        }

        let key_bytes = Bytes::from(key.clone());
        let value_bytes = Bytes::from(value.clone());
        let flush = if let Some(txn) = self.active_txns.write().get_mut(session) {
            txn.write_log.push(key.clone());
            txn.overlay.insert(key, Some(value));
            txn.pending_insert_bytes = txn
                .pending_insert_bytes
                .saturating_add(key_bytes.len())
                .saturating_add(value_bytes.len());
            txn.pending_insert_intents.push(IntentOperation::Put {
                key: key_bytes,
                value: value_bytes,
            });
            txn.pending_insert_intents.len() >= Self::INSERT_INTENT_BATCH_OPS
                || txn.pending_insert_bytes >= Self::INSERT_INTENT_BATCH_BYTES
        } else {
            false
        };
        if flush {
            self.flush_insert_intents(session)?;
        }
        Ok(())
    }

    /// Tombstones `key`, using the session's txn.
    pub(crate) fn delete_row(&self, session: &str, key: String) -> Result<()> {
        let txn_id = self.txn_for(session)?;
        self.session_catalog.register_write()?;
        self.txn.track_write(txn_id, key.as_bytes().to_vec())?;
        let buffering = self
            .active_txns
            .read()
            .get(session)
            .is_some_and(|txn| txn.insert_buffering_depth > 0);
        if !buffering {
            self.kv.delete_intent(txn_id, Bytes::from(key.clone()))?;
            if let Some(txn) = self.active_txns.write().get_mut(session) {
                txn.write_log.push(key.clone());
                txn.overlay.insert(key, None);
            }
            return Ok(());
        }

        let key_bytes = Bytes::from(key.clone());
        let flush = if let Some(txn) = self.active_txns.write().get_mut(session) {
            txn.write_log.push(key.clone());
            txn.overlay.insert(key, None);
            txn.pending_insert_bytes = txn.pending_insert_bytes.saturating_add(key_bytes.len());
            txn.pending_insert_intents
                .push(IntentOperation::Delete { key: key_bytes });
            txn.pending_insert_intents.len() >= Self::INSERT_INTENT_BATCH_OPS
                || txn.pending_insert_bytes >= Self::INSERT_INTENT_BATCH_BYTES
        } else {
            false
        };
        if flush {
            self.flush_insert_intents(session)?;
        }
        Ok(())
    }

    /// Escapes an index *value* component so a value containing the `:`
    /// separator (text, UUIDs, timestamps, …) cannot be confused with the
    /// value/PK boundary in the `i:{id}:{value}:{pk}` key layout. The PK is the
    /// open-ended tail and needs no escaping.
    fn escape_index_value(value: &str) -> String {
        value.replace('\\', "\\\\").replace(':', "\\:")
    }

    fn index_key(index_id: nodus_catalog::IndexId, index_val: &Value, pk: &str) -> String {
        format!(
            "i:{}:{}:{}",
            index_id,
            Self::escape_index_value(&render(&crate::value::key_form(index_val))),
            pk
        )
    }

    /// How an index's entry keys encode their key columns: each column's
    /// type, and whether the order-preserving encoding applies. A version-3
    /// index encodes every key column (`{hex}[!{hex}]*-{pk}`), a version-2
    /// one just the leading value (`{hex}-{pk}`); an expression key or a
    /// type outside the encoding uses the legacy text form (equality
    /// lookups only).
    pub(crate) fn index_entry_encoding(
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
    ) -> (Vec<String>, bool) {
        let column_type = |key: &nodus_catalog::IndexColumn| {
            tbl.columns
                .iter()
                .find(|c| c.id == key.column_id)
                .map(|c| c.data_type.clone())
        };
        let all = idx
            .key_columns
            .iter()
            .all(|key| {
                !crate::index_keys::is_expression_key(key)
                    && column_type(key).is_some_and(|ty| crate::index_keys::order_encoded_type(&ty))
            })
            .then(|| {
                idx.key_columns
                    .iter()
                    .filter_map(column_type)
                    .collect::<Vec<String>>()
            });
        match all {
            Some(types) if idx.key_version >= 3 => (types, true),
            _ => match idx.key_columns.first().and_then(column_type) {
                Some(ty) if idx.key_version >= 2 && crate::index_keys::order_encoded_type(&ty) => {
                    (vec![ty], true)
                }
                _ => (Vec::new(), false),
            },
        }
    }

    /// The entry key of a leading value: the order-preserving encoding when
    /// `ordered`, the legacy text form otherwise.
    fn index_key_for(
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        pk: &str,
        types: &[String],
        ordered: bool,
        key: &[Value],
    ) -> String {
        if ordered && let Some(hex) = Self::index_key_components(types, key) {
            return format!("i:{index_id}:{hex}-{pk}");
        }
        Self::index_key(index_id, index_val, pk)
    }

    /// The entry key's encoded components — every key column's value
    /// (`types` holds their types), `!`-separated so a shorter value sorts
    /// before a longer one that starts with it.
    fn index_key_components(types: &[String], key: &[Value]) -> Option<String> {
        let mut out = String::new();
        for (at, data_type) in types.iter().enumerate() {
            if at > 0 {
                out.push('!');
            }
            out.push_str(&crate::index_keys::key_component(key.get(at)?, data_type)?);
        }
        Some(out)
    }

    /// The key columns' values in a stored row.
    fn row_key_values(
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
        row: &[Value],
    ) -> Vec<Value> {
        let parts = crate::index_keys::index_parts(tbl, idx);
        crate::index_keys::key_values(tbl, &parts, row)
    }

    /// Where an index's entries under an encoded key prefix live — the
    /// equalities' components, `!`-joined — optionally bounded on the
    /// component that follows: the prefix their keys share (tail and pk are
    /// `-`-separated), and the range their scan reads.
    fn index_prefix_region(
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        range: Option<(&str, Option<&(Value, bool)>, Option<&(Value, bool)>)>,
    ) -> Option<(String, String, String)> {
        let base = format!("i:{index_id}:{prefix_hex}");
        let (start, end) = match range {
            // The equalities alone: every entry under the prefix. `G` is
            // above every hex digit, so it bounds them all.
            None => (base.clone(), format!("{base}G")),
            Some((data_type, lower, upper)) => {
                // `>= v` reads from the value's own encoding (its entries
                // extend it); `> v` skips them, staying below any longer
                // value's.
                let start = match lower {
                    Some((value, inclusive)) => {
                        let hex = crate::index_keys::key_component(value, data_type)?;
                        if *inclusive {
                            format!("{base}{hex}")
                        } else {
                            format!("{base}{hex}01")
                        }
                    }
                    None => base.clone(),
                };
                // `<= v` includes the value's own entries; `< v` excludes
                // them.
                let end = match upper {
                    Some((value, inclusive)) => {
                        let hex = crate::index_keys::key_component(value, data_type)?;
                        if *inclusive {
                            format!("{base}{hex}01")
                        } else {
                            format!("{base}{hex}")
                        }
                    }
                    None => format!("{base}G"),
                };
                (start, end)
            }
        };
        Some((format!("{base}-"), start, end))
    }

    /// The entries of an index between two bounds of one leading value: the
    /// keys the order-preserving encoding lies between, either end open or
    /// closed to a value.
    fn index_range_region(
        index_id: nodus_catalog::IndexId,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        data_type: &str,
    ) -> Option<(String, String)> {
        let start = match lower {
            // `>= v` reads from the value's own encoding (its entries extend
            // it); `> v` skips them, staying below any longer value's.
            Some((value, inclusive)) => {
                let hex = crate::index_keys::key_component(value, data_type)?;
                if *inclusive {
                    format!("i:{index_id}:{hex}")
                } else {
                    format!("i:{index_id}:{hex}01")
                }
            }
            None => format!("i:{index_id}:"),
        };
        let end = match upper {
            // `<= v` includes the value's own entries; `< v` excludes them.
            Some((value, inclusive)) => {
                let hex = crate::index_keys::key_component(value, data_type)?;
                if *inclusive {
                    format!("i:{index_id}:{hex}01")
                } else {
                    format!("i:{index_id}:{hex}")
                }
            }
            None => format!("i:{index_id};"),
        };
        Some((start, end))
    }

    pub(crate) fn write_index_entry(
        &self,
        session: &str,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        pk: &str,
    ) -> Result<()> {
        self.write_index_entry_payload(session, index_id, index_val, pk, "")
    }

    /// Writes an entry whose payload holds the index's `INCLUDE` columns.
    pub(crate) fn write_index_entry_payload(
        &self,
        session: &str,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        pk: &str,
        payload: &str,
    ) -> Result<()> {
        let key = Self::index_key(index_id, index_val, pk);
        self.write_row(session, key, payload.to_string())
    }

    /// Whether an index reads and writes the order-preserving entry keys.
    fn index_ordered(
        &self,
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
    ) -> bool {
        Self::index_entry_encoding(tbl, idx).1
    }

    /// Writes `tbl`'s entry of `idx` for `row`, payload included — the one
    /// call every index-maintaining path makes.
    pub(crate) fn write_row_index_entry(
        &self,
        session: &str,
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
        index_val: &Value,
        pk: &str,
        row: &[Value],
    ) -> Result<()> {
        let payload = Self::index_entry_payload(tbl, idx, row);
        let (types, ordered) = Self::index_entry_encoding(tbl, idx);
        let key_values = Self::row_key_values(tbl, idx, row);
        let key = Self::index_key_for(idx.id, index_val, pk, &types, ordered, &key_values);
        self.write_row(session, key, payload)
    }

    /// Removes `tbl`'s entry of `idx` for `row` (the row as stored, whose
    /// key columns the entry encoded), keyed as it was written.
    pub(crate) fn delete_row_index_entry(
        &self,
        session: &str,
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
        index_val: &Value,
        pk: &str,
        row: &[Value],
    ) -> Result<()> {
        let (types, ordered) = Self::index_entry_encoding(tbl, idx);
        let key_values = Self::row_key_values(tbl, idx, row);
        let key = Self::index_key_for(idx.id, index_val, pk, &types, ordered, &key_values);
        self.delete_row(session, key)
    }

    pub(crate) fn delete_index_entry(
        &self,
        session: &str,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        pk: &str,
    ) -> Result<()> {
        let key = Self::index_key(index_id, index_val, pk);
        self.delete_row(session, key)
    }

    fn authorization_request(
        &self,
        ctx: &ExecutionContext,
        action: Action,
        resource: ResourceRef,
    ) -> AuthzRequest {
        // A session's `SET ROLE` replaces the principal privileges are
        // checked as; its memberships come from the catalog.
        let session_role = self.session_role(&ctx.session_id);
        let principal_id = session_role
            .as_ref()
            .map_or(ctx.principal_id, |role| role.id);
        let active_roles = if session_role.is_some() {
            Vec::new()
        } else {
            ctx.active_roles.clone()
        };
        AuthzRequest {
            principal_id,
            active_roles,
            action,
            resource,
            context: AuthzContext {
                database_id: ctx.database_id,
            },
        }
    }

    /// Deny-by-default authorization gate for a single action on a resource.
    pub(crate) fn authorize(
        &self,
        ctx: &ExecutionContext,
        action: Action,
        resource: ResourceRef,
    ) -> Result<()> {
        if let ResourceRef::Table(id) = &resource {
            let table = self.types_catalog.get_table_by_id(*id)?;
            let schema = self.types_catalog.get_schema_by_id(table.schema_id)?;
            if !crate::search_path::is_temp_schema(&schema.name) {
                let container = ResourceRef::Schema(schema.id);
                let check = self.authorization_request(ctx, Action::Usage, container.clone());
                let decision = self.authz.authorize(check)?;
                if !decision.allowed {
                    return self.enforce_authorization(ctx, Action::Usage, container, decision);
                }
            }
        }
        let request = self.authorization_request(ctx, action.clone(), resource.clone());
        let decision = self.authz.authorize(request)?;
        self.enforce_authorization(ctx, action, resource, decision)
    }

    pub(crate) fn authorize_grant(
        &self,
        ctx: &ExecutionContext,
        resource: ResourceRef,
        privileges: &[String],
    ) -> Result<()> {
        let request = self.authorization_request(ctx, Action::ManageGrants, resource.clone());
        let decision = self.authz.authorize_grant(request, privileges)?;
        self.enforce_authorization(ctx, Action::ManageGrants, resource, decision)
    }

    fn enforce_authorization(
        &self,
        ctx: &ExecutionContext,
        action: Action,
        resource: ResourceRef,
        decision: AuthzDecision,
    ) -> Result<()> {
        Self::audit_and_enforce(
            self.audit.as_ref(),
            ctx.principal_id,
            &ctx.session_id,
            action,
            resource,
            decision,
        )
    }

    fn audit_and_enforce(
        audit: &dyn AuditSink,
        actor: nodus_catalog::PrincipalId,
        session: &str,
        action: Action,
        resource: ResourceRef,
        decision: AuthzDecision,
    ) -> Result<()> {
        // Successful plain reads are not audited; denials and other decisions are.
        if !decision.allowed || !matches!(action, Action::Select) {
            audit.record_or_log(AuditEvent {
                id: AuditEventId::new(),
                time: UtcTimestamp::now(),
                actor,
                action: action.to_privilege().to_string(),
                resource: Some(resource),
                source_ip: None,
                request_id: None,
                session_id: Some(session.to_owned()),
                query_id: None,
                reason: Some(format!("{:?}", decision.reason)),
                result: if decision.allowed {
                    "Success".to_string()
                } else {
                    "Denied".to_string()
                },
                error: if decision.allowed {
                    None
                } else {
                    Some("permission denied".to_string())
                },
                authz_catalog_version: Some(decision.catalog_version),
                target_ts: None,
            });
        }

        if !decision.allowed {
            return Err(crate::error_fields::DbError::new("permission denied")
                .code("42501")
                .into());
        }
        Ok(())
    }
}

// Temporary default constructor so we don't break existing setups
impl Default for MemExecutor {
    fn default() -> Self {
        let cat = Arc::new(nodus_catalog::MemoryCatalog::new());
        let kv = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let txn = Arc::new(nodus_txn::MemTxnManager::new());
        let authz = Arc::new(nodus_authz::DefaultAuthzEngine::new(cat.clone()));
        let audit = Arc::new(nodus_audit::LogAuditSink);

        Self::new(cat.clone(), cat, authz, audit, kv, txn)
    }
}

impl MemExecutor {
    /// [`Executor::execute_logical`] once a statement may run: its implicit
    /// transaction, session environment, and checks.
    fn execute_logical_tracked(
        &self,
        ctx: &ExecutionContext,
        plan: LogicalPlan,
    ) -> Result<QueryOutput> {
        let is_txn_control = matches!(
            plan,
            LogicalPlan::Begin { .. }
                | LogicalPlan::BatchBegin
                | LogicalPlan::BatchEnd { .. }
                | LogicalPlan::Chain { .. }
                | LogicalPlan::Commit
                | LogicalPlan::Rollback
                | LogicalPlan::Savepoint { .. }
                | LogicalPlan::RollbackToSavepoint { .. }
                | LogicalPlan::ReleaseSavepoint { .. }
        );
        // A query whose WITH holds a data-modifying statement writes.
        let is_read_only = matches!(
            plan,
            LogicalPlan::Select { .. }
                | LogicalPlan::SelectLiteral { .. }
                | LogicalPlan::SetOp { .. }
                | LogicalPlan::Values { .. }
        ) && data_modifying_cte(&plan).is_none();
        let mut implicit_txn = None;

        if !is_txn_control && self.active_txns.read().get(&ctx.session_id).is_none() {
            let txn_record = self.begin_sql_txn()?;
            let txn = self.new_active_txn(
                &ctx.session_id,
                txn_record.txn_id,
                txn_record.read_ts,
                false,
            );
            self.active_txns.write().insert(ctx.session_id.clone(), txn);
            implicit_txn = Some(txn_record.txn_id);
        }

        if implicit_txn.is_none() && !is_txn_control && !is_session_statement(&plan) {
            self.begin_statement_snapshot(&ctx.session_id)?;
        }
        // A runtime evaluation error anywhere in the statement fails it before
        // the implicit transaction can commit.
        let _catalog = self.bind_catalog(&ctx.session_id);
        let _env = session_env::install(self.session_env(ctx));
        eval_error::reset();

        // A read-only transaction refuses statements that write (but for
        // temporary relations); any other statement fixes the transaction's
        // isolation level and access mode.
        let read_only_error = {
            let write = write_command(&plan).filter(|_| !Self::writes_temp_relation(&plan));
            let mut guard = self.active_txns.write();
            match guard.get_mut(&ctx.session_id) {
                Some(txn) if txn.read_only && write.is_some() => write,
                Some(txn) if !is_txn_control && !is_session_statement(&plan) => {
                    txn.queried = true;
                    None
                }
                _ => None,
            }
        };
        let _limits = runtime_limits::begin();
        let result = match read_only_error {
            Some(command) => Err(anyhow::anyhow!(
                "cannot execute {command} in a read-only transaction"
            )),
            None => self.execute_logical_inner(ctx, plan),
        };
        let result = result
            .and_then(|out| eval_error::check().map(|()| out))
            .and_then(|out| {
                if !is_txn_control {
                    runtime_limits::check()?;
                }
                Ok(out)
            })
            .map(|out| {
                // Settings `set_config` changed take effect with the statement,
                // and notifications `pg_notify` sent are sent.
                for (name, value, local) in session_env::take_staged_settings() {
                    self.change_setting(ctx, &name, value, local);
                }
                self.queue_notifications(ctx, session_env::take_staged_notifications());
                out
            })
            .map(|out| self.name_object_identifiers(out))
            .map(|mut out| {
                // A domain's values go to the client as its base type's.
                for ty in &mut out.types {
                    if crate::user_types::may_be_user_type(ty) {
                        *ty = crate::user_types::base_type(ty);
                    }
                }
                out
            })
            .map(|mut out| {
                // Zoned timestamps are shown in the session's zone, and
                // `char(n)` values padded.
                if let Some(forms) = timezone::output_forms(&out.types) {
                    for row in &mut out.rows {
                        timezone::show_row(&mut row.values, &forms);
                    }
                }
                out
            });

        // Warnings functions raised go to the client even when the statement
        // fails.
        for notice in session_env::take_staged_notices() {
            self.notices
                .lock()
                .entry(ctx.session_id.clone())
                .or_default()
                .push(notice);
        }
        let mut result = result;
        if let Some(txn_id) = implicit_txn {
            // Deferred constraints are enforced when this statement's
            // implicit transaction commits, while its own writes are still
            // visible to the checks: the violation fails the statement, as
            // PostgreSQL reports it then.
            let deferred = self
                .active_txns
                .read()
                .get(&ctx.session_id)
                .map(|txn| (txn.constraint_modes.clone(), txn.deferred_tables.clone()));
            if result.is_ok()
                && let Some((modes, tables)) = deferred
                && let Err(error) = self.check_deferred_constraints(ctx, &modes, &tables)
            {
                result = Err(error);
            }
            if result.is_ok()
                && let Err(error) = self.apply_on_commit(ctx)
            {
                result = Err(error);
            }
            let active = self
                .active_txns
                .write()
                .remove(&ctx.session_id)
                .expect("implicit transaction");
            let wrote = !active.write_log.is_empty() || active.catalog.has_intents();
            self.advisory.end_transaction(&ctx.session_id);
            self.end_transaction_large_objects(&ctx.session_id);
            match &result {
                Ok(_) => {
                    self.commit_sql_transaction(txn_id, !is_read_only || wrote)
                        .inspect_err(|_| {
                            self.restore_temp(&ctx.session_id, active.temp_before.clone())
                        })?;
                }
                Err(_) => {
                    self.restore_temp(&ctx.session_id, active.temp_before);
                    let _ = self.txn.abort_txn(txn_id);
                    if !is_read_only || wrote {
                        let _ = self.kv.abort(txn_id);
                    }
                }
            }
        }
        result
    }
}

impl Executor for MemExecutor {
    fn infer_parameter_types(
        &self,
        ctx: &ExecutionContext,
        sql: &str,
    ) -> Result<Vec<Option<String>>> {
        let _catalog = self.bind_catalog(&ctx.session_id);
        self.infer_sql_parameters(ctx, sql)
    }

    fn execute_logical(&self, ctx: &ExecutionContext, plan: LogicalPlan) -> Result<QueryOutput> {
        // Fence query execution during a restore: reject new statements, and
        // hold a drain guard for the rest of this call so a concurrently
        // starting restore waits for us to finish before mutating the engine.
        // Together this guarantees no statement ever observes a partially
        // restored state.
        if self.restoring.load(std::sync::atomic::Ordering::Acquire) {
            anyhow::bail!("restore in progress; retry shortly");
        }
        let _drain_guard = self.restore_gate.read();
        // A statement's uncorrelated subqueries are evaluated afresh.
        self.subplan_cache.lock().remove(&ctx.session_id);
        self.note_activity(ctx, true);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.execute_logical_tracked(ctx, plan)
        }));
        self.note_activity(ctx, false);
        match result {
            Ok(outcome) => outcome,
            Err(panic) => {
                // A panic skips the statement epilogue. Leave explicit and
                // simple-query blocks to their owners. Commit removes the
                // active record before publication: never abort an uncertain
                // outcome once that handoff has happened.
                let implicit = self
                    .active_txns
                    .read()
                    .get(&ctx.session_id)
                    .is_some_and(|txn| !txn.in_block());
                if implicit && let Err(error) = self.exec_rollback(ctx) {
                    tracing::error!(%error, "implicit rollback after statement panic failed");
                }
                std::panic::resume_unwind(panic)
            }
        }
    }

    fn execute_physical(&self, ctx: &ExecutionContext, plan: PhysicalPlan) -> Result<Vec<Row>> {
        let _catalog = self.bind_catalog(&ctx.session_id);
        self.execute_physical_inner(ctx, plan)
    }

    fn execute_streaming(
        &self,
        ctx: &ExecutionContext,
        plan: LogicalPlan,
        sink: &mut dyn RowSink,
    ) -> Result<String> {
        let _catalog = self.bind_catalog(&ctx.session_id);
        self.stream_or_fallback(ctx, plan, sink)
    }

    fn take_notices(&self, session_id: &str) -> Vec<String> {
        self.notices.lock().remove(session_id).unwrap_or_default()
    }

    fn start_session(&self, session_id: &str, settings: &[(String, String)]) -> Result<()> {
        let mut resets = HashMap::new();
        for (name, value) in settings {
            if name.eq_ignore_ascii_case("default_transaction_isolation")
                || name.eq_ignore_ascii_case("transaction_isolation")
            {
                session_vars::check_isolation(value).map_err(|e| anyhow::anyhow!(e))?;
                resets.insert(
                    "default_transaction_isolation".into(),
                    value.to_ascii_lowercase(),
                );
                continue;
            }
            if let Ok(session_vars::SetAction::Set(value)) = session_vars::set_action(name, value) {
                resets.insert(name.to_ascii_lowercase(), value);
            }
        }
        self.session_vars
            .write()
            .entry(session_id.to_string())
            .or_default()
            .extend(resets.clone());
        self.session_resets
            .write()
            .insert(session_id.to_string(), resets);
        Ok(())
    }

    fn take_parameter_changes(&self, session_id: &str) -> Vec<(String, String)> {
        self.parameter_changes
            .lock()
            .remove(session_id)
            .unwrap_or_default()
    }

    fn take_notifications(&self, session_id: &str) -> Vec<(i32, String, String)> {
        self.notifications
            .lock()
            .remove(session_id)
            .unwrap_or_default()
    }

    fn end_session(&self, session_id: &str) {
        if let Some(txn) = self.active_txns.write().remove(session_id) {
            // A client that drops mid-transaction must not leave the write intent
            // dangling; abort so the row locks/intents are released.
            let _ = self.txn.abort_txn(txn.txn_id);
            let _ = self.kv.abort(txn.txn_id);
        }
        // Its temporary relations go with it.
        self.drop_temp_relations(session_id);
        self.session_vars.write().remove(session_id);
        self.session_roles.write().remove(session_id);
        self.session_resets.write().remove(session_id);
        self.parameter_changes.lock().remove(session_id);
        self.discard_session_state(session_id);
        crate::random::forget(session_id);
        self.notifications.lock().remove(session_id);
        if self.activity.write().remove(session_id).is_some() {
            self.stats.session_ended();
        }
        self.notices.lock().remove(session_id);
        self.sequences.end_session(session_id);
        self.end_transaction_large_objects(session_id);
    }
}

/// The command a statement that writes names in PostgreSQL's
/// `cannot execute ... in a read-only transaction`.
fn write_command(plan: &LogicalPlan) -> Option<&'static str> {
    if let Some(command) = data_modifying_cte(plan) {
        return Some(command);
    }
    Some(match plan {
        LogicalPlan::Insert { .. } => "INSERT",
        LogicalPlan::Update { .. } => "UPDATE",
        LogicalPlan::Delete { .. } => "DELETE",
        LogicalPlan::Merge { .. } => "MERGE",
        LogicalPlan::Truncate { .. } => "TRUNCATE TABLE",
        LogicalPlan::CreateTable { .. } => "CREATE TABLE",
        LogicalPlan::CreateTableAs { .. } => "CREATE TABLE AS",
        LogicalPlan::DropTable { .. } => "DROP TABLE",
        LogicalPlan::AlterTable { .. } => "ALTER TABLE",
        LogicalPlan::CreateIndex { .. } => "CREATE INDEX",
        LogicalPlan::DropIndex { .. } => "DROP INDEX",
        LogicalPlan::RenameIndex { .. } => "ALTER INDEX",
        LogicalPlan::CreateType {
            definition: user_types::TypeDefinition::Domain(_),
            ..
        } => "CREATE DOMAIN",
        LogicalPlan::CreateType { .. } => "CREATE TYPE",
        LogicalPlan::AlterType { domain: true, .. } => "ALTER DOMAIN",
        LogicalPlan::AlterType { .. } => "ALTER TYPE",
        LogicalPlan::DropType { domain: true, .. } => "DROP DOMAIN",
        LogicalPlan::DropType { .. } => "DROP TYPE",
        LogicalPlan::CreateView { .. } => "CREATE VIEW",
        LogicalPlan::DropView { .. } => "DROP VIEW",
        LogicalPlan::CreateSchema { .. } => "CREATE SCHEMA",
        LogicalPlan::DropSchema { .. } => "DROP SCHEMA",
        LogicalPlan::AlterSchema { .. } => "ALTER SCHEMA",
        LogicalPlan::SetSchema { kind, .. } => match kind.as_str() {
            "VIEW" => "ALTER VIEW",
            "MATERIALIZED VIEW" => "ALTER MATERIALIZED VIEW",
            "SEQUENCE" => "ALTER SEQUENCE",
            "TYPE" => "ALTER TYPE",
            "DOMAIN" => "ALTER DOMAIN",
            _ => "ALTER TABLE",
        },
        LogicalPlan::CreateSequence { .. } => "CREATE SEQUENCE",
        LogicalPlan::AlterSequence { .. } => "ALTER SEQUENCE",
        LogicalPlan::DropSequence { .. } => "DROP SEQUENCE",
        LogicalPlan::CreateRole { .. } => "CREATE ROLE",
        LogicalPlan::Grant { .. } => "GRANT",
        LogicalPlan::Revoke { .. } => "REVOKE",
        LogicalPlan::Comment { .. } => "COMMENT",
        LogicalPlan::RefreshMaterializedView { .. } => "REFRESH MATERIALIZED VIEW",
        LogicalPlan::With { body, .. } => return write_command(body),
        _ => return None,
    })
}

/// The command of a data-modifying statement in a query's WITH clause
/// (`WITH d AS (DELETE ... RETURNING *) SELECT ...`), if it has one.
fn data_modifying_cte(plan: &LogicalPlan) -> Option<&'static str> {
    let ctes = match plan {
        LogicalPlan::Select { ctes, .. } | LogicalPlan::With { ctes, .. } => ctes,
        _ => return None,
    };
    ctes.iter().find_map(|(_, cte)| write_command(cte))
}

/// Statements about the session rather than its data, which leave a
/// transaction's characteristics open.
fn is_session_statement(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::SetVariable { .. }
            | LogicalPlan::ShowVariable { .. }
            | LogicalPlan::ResetVariable { .. }
            | LogicalPlan::SetTransaction { .. }
            | LogicalPlan::Noop { .. }
            | LogicalPlan::Prepare { .. }
            | LogicalPlan::Deallocate { .. }
            | LogicalPlan::Discard { .. }
    )
}

#[cfg(test)]
mod constraint_tests;
#[cfg(test)]
mod dml_join_tests;
#[cfg(test)]
mod phase1_tests;
#[cfg(test)]
mod phase2_tests;
#[cfg(test)]
mod phase3_tests;
#[cfg(test)]
mod role_tests;
#[cfg(test)]
mod session_tests;
#[cfg(test)]
mod sql_feature_tests;
#[cfg(test)]
mod streaming_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod user_object_tests;
#[cfg(test)]
mod utility_tests;
