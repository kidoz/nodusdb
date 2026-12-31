//! Schema descriptors and the typed-id newtypes shared across the catalog.
use nodus_temporal::UtcTimestamp;
use serde::{Deserialize, Serialize};
use std::fmt::Display;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum DescriptorState {
    Public,
    Adding,
    Dropping,
    Dropped,
}

macro_rules! typed_id {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub struct $name(pub Uuid);

        impl $name {
            pub fn new() -> Self {
                Self(Uuid::new_v4())
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}", self.0)
            }
        }
    };
}

typed_id!(DatabaseId);
typed_id!(SchemaId);
typed_id!(TableId);
typed_id!(ColumnId);
typed_id!(IndexId);
typed_id!(ShardId);
typed_id!(PrincipalId);
typed_id!(RoleId);
typed_id!(GrantId);
typed_id!(DefaultGrantId);
typed_id!(PolicyId);
typed_id!(MaskId);
typed_id!(RoleMembershipId);
typed_id!(AuditEventId);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseDescriptor {
    pub id: DatabaseId,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    pub owner_role_id: Option<RoleId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaDescriptor {
    pub id: SchemaId,
    pub database_id: DatabaseId,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    pub owner_role_id: Option<RoleId>,
    pub managed_access: bool,
    pub system_schema: bool,
}

/// The plan is stored as a JSON string so old readers can still parse V1.
/// A future writer must gate a different encoding on reader support.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum ViewPlanFormat {
    #[serde(rename = "logical-plan-v1")]
    LogicalPlanV1,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableDescriptor {
    pub id: TableId,
    pub database_id: DatabaseId,
    pub schema_id: SchemaId,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    /// The relation's owner (`OWNER TO`); defaulted so descriptors
    /// persisted before ownership decode (to the bootstrap superuser).
    #[serde(default)]
    pub owner_role_id: Option<RoleId>,
    pub columns: Vec<ColumnDescriptor>,
    pub indexes: Vec<IndexDescriptor>,
    #[serde(default)]
    pub constraints: Vec<TableConstraint>,
    /// Applies to both ordinary and materialized views. A missing tag on a
    /// legacy view means the original LogicalPlan JSON representation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_plan_format: Option<ViewPlanFormat>,
    #[serde(default)]
    pub view_query: Option<String>,
    /// For a materialized view, the query that `REFRESH` recomputes its
    /// stored rows from.
    #[serde(default)]
    pub materialized_query: Option<String>,
    /// The table's `COMMENT ON` text.
    #[serde(default)]
    pub comment: Option<String>,
    /// The rows `ANALYZE` last counted (`pg_class.reltuples`) — `None` never
    /// analyzed, which PostgreSQL reports as `-1`.
    #[serde(default)]
    pub reltuples: Option<f64>,
    /// The pages those rows occupied (`pg_class.relpages`), if analyzed.
    #[serde(default)]
    pub relpages: Option<i64>,
    /// What the last `ANALYZE` found per column — the `pg_statistic` rows
    /// this table would have, in column order.
    #[serde(default)]
    pub statistics: Vec<ColumnStatistics>,
    /// The tables this one inherits from (`INHERITS`), in that order.
    /// Defaulted so older descriptors decode.
    #[serde(default)]
    pub parents: Vec<TableId>,
    /// A partitioned table's `PARTITION BY`, as canonical text
    /// (`RANGE (id)`). Defaulted so older descriptors decode.
    #[serde(default)]
    pub partition_by: Option<String>,
    /// A partition's bound, as canonical text (`FOR VALUES FROM (1) TO
    /// (10)`, or `DEFAULT`). Defaulted so older descriptors decode.
    #[serde(default)]
    pub partition_bound: Option<String>,
}

/// One column's `ANALYZE` findings — a `pg_statistic` row's content beyond
/// the relation and attribute (PostgreSQL's `stanullfrac`, `stawidth`,
/// `stadistinct`, and the five statistic slots).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ColumnStatistics {
    /// The column's attribute number (`pg_attribute.attnum`): 1-based.
    pub attnum: i32,
    /// The column's declared type, so a reader of the statistics knows how
    /// its values compare.
    #[serde(default)]
    pub data_type: String,
    /// `stainherit`: these are a parent's statistics over its whole
    /// inheritance tree's rows, not the table's own.
    #[serde(default)]
    pub inherited: bool,
    /// The fraction of sampled rows that were NULL (`stanullfrac`).
    pub null_frac: f32,
    /// The average width in bytes of the non-NULL values (`stawidth`).
    pub avg_width: i32,
    /// The estimated number of distinct non-NULL values (`stadistinct`); a
    /// negative value is a fraction of the row count.
    pub n_distinct: f32,
    /// The statistic slots (`stakindN`/`staopN`/...), in PostgreSQL's slot
    /// order: MCV list, histogram, correlation, then the array or range
    /// kinds.
    #[serde(default)]
    pub slots: Vec<StatSlot>,
}

/// One `pg_statistic` statistic slot: what kind of statistic it is
/// (`stakindN`), the operator it is meaningful for (`staopN`), the collation
/// it was computed with (`stacollN`), and its numbers (`stanumbersN`, float4)
/// and values (`stavaluesN`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StatSlot {
    pub kind: i16,
    pub op: i64,
    pub coll: i64,
    /// `stanumbersN`; `None` is SQL NULL.
    #[serde(default)]
    pub numbers: Option<Vec<f32>>,
    /// `stavaluesN`, each the executor's serialized `Value` (opaque to the
    /// catalog, like [`ColumnDescriptor::default_expr`]); `None` is SQL NULL,
    /// and an empty list is an empty array.
    #[serde(default)]
    pub values: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TableConstraint {
    Check {
        name: Option<String>,
        expr: String, // AST expr as string for evaluation
        /// `ENFORCED` (the default) or `NOT ENFORCED`: a PostgreSQL 18
        /// constraint may be declared without being checked.
        #[serde(default = "enforced_by_default")]
        enforced: bool,
    },
    ForeignKey {
        name: Option<String>,
        columns: Vec<String>,
        foreign_table: String,
        referred_columns: Vec<String>,
        /// `ENFORCED` (the default) or `NOT ENFORCED`.
        #[serde(default = "enforced_by_default")]
        enforced: bool,
        /// `PERIOD`: a temporal foreign key — the last column of each list
        /// is a period, and a row is referenced when its period holds the
        /// child's. Defaulted so older descriptors decode.
        #[serde(default)]
        period: bool,
        /// What deleting a referenced row does to the rows referencing it.
        /// Defaulted so descriptors persisted before it decode.
        #[serde(default)]
        on_delete: ReferentialAction,
        /// What changing a referenced key does to the rows referencing it.
        #[serde(default)]
        on_update: ReferentialAction,
        /// `DEFERRABLE`: the check may be deferred to `COMMIT` (by the
        /// constraint's own `INITIALLY DEFERRED` or `SET CONSTRAINTS`).
        #[serde(default)]
        deferrable: bool,
        /// `INITIALLY DEFERRED`: checked at `COMMIT` unless `SET
        /// CONSTRAINTS` makes it immediate.
        #[serde(default)]
        initially_deferred: bool,
    },
}

/// A constraint without `NOT ENFORCED` is enforced.
fn enforced_by_default() -> bool {
    true
}

impl TableConstraint {
    /// The constraint's name on `table`: its own, or for one created
    /// without (by an older binary) the name PostgreSQL would give it.
    pub fn effective_name(&self, table: &str) -> String {
        match self {
            TableConstraint::Check { name, .. } => {
                name.clone().unwrap_or_else(|| format!("{table}_check"))
            }
            TableConstraint::ForeignKey { name, columns, .. } => name
                .clone()
                .unwrap_or_else(|| format!("{table}_{}_fkey", columns.join("_"))),
        }
    }

    /// The constraint's name, when it has one.
    pub fn name(&self) -> Option<&str> {
        match self {
            TableConstraint::Check { name, .. } | TableConstraint::ForeignKey { name, .. } => {
                name.as_deref()
            }
        }
    }
}

/// A foreign key's `ON DELETE` / `ON UPDATE` action.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReferentialAction {
    /// Reject the change if a reference remains at the end of the statement.
    #[default]
    NoAction,
    /// Reject the change as soon as it would leave a reference.
    Restrict,
    /// Delete the referencing rows, or change their keys along.
    Cascade,
    /// Set the referencing columns to NULL.
    SetNull,
    /// Set the referencing columns to their defaults.
    SetDefault,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDescriptor {
    pub id: ColumnId,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    pub data_type: String, // Simplified for MVP
    pub nullable: bool,
    /// Column `DEFAULT` expression, serialized by the executor (opaque to the
    /// catalog). `None` means no default. Defaulted so descriptors persisted
    /// before this field decode.
    #[serde(default)]
    pub default_expr: Option<String>,
    /// The column's `COMMENT ON` text.
    #[serde(default)]
    pub comment: Option<String>,
    /// The column's statistics target (`ALTER COLUMN ... SET STATISTICS`);
    /// -1, the default, means the session's
    /// `default_statistics_target` applies. Defaulted so descriptors
    /// persisted before it decode.
    #[serde(default = "default_statistics_target")]
    pub statistics_target: i32,
}

/// An unset statistics target, as a column without `SET STATISTICS` has.
fn default_statistics_target() -> i32 {
    -1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum IndexType {
    Primary,
    LocalSecondary,
    Composite,
    Unique,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum IndexState {
    Creating,
    Backfilling,
    Validating,
    Ready,
    Dropping,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexColumn {
    pub column_id: ColumnId,
    pub descending: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Expression {
    pub sql: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexDescriptor {
    pub id: IndexId,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    pub index_type: IndexType,
    pub index_state: IndexState,
    pub key_columns: Vec<IndexColumn>,
    pub include_columns: Vec<ColumnId>,
    pub unique: bool,
    /// Whether the index backs a PRIMARY KEY / UNIQUE *constraint* rather
    /// than a `CREATE [UNIQUE] INDEX` (a partition's copy of a constraint's
    /// index is named for the constraint, not for its columns).
    #[serde(default)]
    pub constraint: bool,
    /// The encoding of the index's entry keys: 0 is the legacy text form
    /// (equality lookups only), 2 the order-preserving one (range scans
    /// too). Defaulted so descriptors persisted before it decode as legacy.
    #[serde(default)]
    pub key_version: u64,
    /// `DEFERRABLE`: the uniqueness check may be deferred to `COMMIT`.
    #[serde(default)]
    pub deferrable: bool,
    /// `INITIALLY DEFERRED`: checked at `COMMIT` unless `SET CONSTRAINTS`
    /// makes it immediate.
    #[serde(default)]
    pub initially_deferred: bool,
    /// `NULLS NOT DISTINCT`: a unique key treats NULLs as equal.
    #[serde(default)]
    pub nulls_not_distinct: bool,
    /// `WITHOUT OVERLAPS`: the key's period column. Two rows equal on the
    /// key's other columns conflict when their periods overlap — PostgreSQL
    /// 18's temporal keys. Defaulted so older descriptors decode.
    #[serde(default)]
    pub period: Option<ColumnId>,
    pub global: bool,
    pub predicate: Option<Expression>,
    pub expressions: Vec<Expression>,
    /// The index's `COMMENT ON INDEX` text.
    #[serde(default)]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexBackfillDescriptor {
    pub id: Uuid,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    pub index_id: IndexId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardDescriptor {
    pub id: ShardId,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    pub table_id: TableId,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZoneConfig {
    pub id: Uuid,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterDescriptor {
    pub id: Uuid,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterVersion {
    pub id: Uuid,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    pub active_version: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeatureGate {
    pub id: Uuid,
    pub name: String,
    pub version: u64,
    pub created_at: UtcTimestamp,
    pub updated_at: UtcTimestamp,
    pub state: DescriptorState,
    pub enabled: bool,
}
