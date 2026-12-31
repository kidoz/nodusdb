//! Data manipulation statements: INSERT / UPDATE / DELETE — row encoding,
//! unique/table constraint checks, index maintenance, and RETURNING output.

type ChangedRows = std::collections::HashMap<nodus_catalog::TableId, Vec<(Vec<Value>, Vec<Value>)>>;

use crate::*;
use anyhow::Result;
use nodus_catalog::{ColumnDescriptor, DescriptorState};
use nodus_temporal::UtcTimestamp;

/// A synthetic rowid for index-less tables: a nanosecond timestamp plus a
/// process-monotonic counter, zero-padded so lexical order equals insertion
/// order (scans stay in insertion order). Unique within a run via the counter,
/// and collision-free across restarts because the timestamp advances. Generated
/// on the leader, whose resulting KV write raft_kv replicates, so it's
/// deterministic across replicas.
pub(crate) fn synthetic_rowid() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{nanos:039}-{seq:020}")
}

/// A `RETURNING` list: its items (column names, `*`, `t.*`, `old.c`, or an
/// expression's output name) and, parallel to them, any expressions.
#[derive(Default, Clone)]
pub(crate) struct Returning {
    pub(crate) items: Vec<String>,
    pub(crate) exprs: Vec<Option<crate::ReturningExpr>>,
}

impl Returning {
    pub(crate) fn new(items: Vec<String>, exprs: Vec<Option<crate::ReturningExpr>>) -> Self {
        Returning { items, exprs }
    }

    /// A list of column items only.
    pub(crate) fn columns(items: Vec<String>) -> Self {
        Returning {
            items,
            exprs: Vec::new(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

/// One `RETURNING` output column: a value of the returned row, or an
/// expression over it.
pub(crate) enum Returned {
    Column(usize),
    Expr { expr: ScalarExpr, name: String },
}

/// What a data-modifying statement's conditions and expressions read: a
/// target row followed by a row of the relations the statement reads.
pub(crate) struct TargetScope {
    /// The target's columns then the relations' columns, qualified.
    pub(crate) names: Vec<String>,
    pub(crate) columns: Vec<ColumnDescriptor>,
    /// The relations' joined rows; a single empty row when the statement
    /// reads none, so each target row joins exactly once.
    pub(crate) source_rows: Vec<Vec<Value>>,
    /// How many of the columns are the target's.
    pub(crate) width: usize,
    /// The target table's own name when an alias hides it.
    pub(crate) hidden: Option<String>,
    /// Whether the scope carries the hidden `tableoid` pseudo-column (a
    /// target with descendants does): each returned row then appends the
    /// OID of the table it really lives in.
    pub(crate) tableoid: bool,
    /// The `[NOT] EXISTS` / `IN` subqueries the condition was split into:
    /// each runs once and is probed per matched row, as PostgreSQL's
    /// semi/anti joins do.
    pub(crate) semi_joins: Vec<SemiJoinSide>,
}

/// A semi/anti join beside a data-modifying statement's target: the
/// subquery's rows, and the keys (when the condition has equalities) or the
/// condition itself to decide a match.
pub(crate) struct SemiJoinSide {
    anti: bool,
    rows: Vec<Vec<Value>>,
    names: Vec<String>,
    columns: Vec<ColumnDescriptor>,
    condition: Option<FilterExpr>,
    /// The condition's equalities, when they hash: the statement-side keys,
    /// the subquery-side keys, and the equalities themselves to re-check.
    keys: Option<(
        Vec<crate::joins::HashKey>,
        Vec<crate::joins::HashKey>,
        Vec<FilterExpr>,
    )>,
}

impl TargetScope {
    /// The declared type of a column the statement names.
    fn column_type(&self, name: &str) -> Option<String> {
        crate::filter_eval::col_pos(&self.names, name)
            .and_then(|i| self.columns.get(i))
            .map(|c| c.data_type.clone())
    }

    /// An expression with its integer arithmetic range-checked in the
    /// operands' types.
    pub(crate) fn check_ranges(&self, expr: &ScalarExpr) -> ScalarExpr {
        crate::result_types::check_integer_ranges(expr, &|name| self.column_type(name))
    }

    /// A condition with its integer arithmetic range-checked.
    pub(crate) fn check_filter_ranges(&self, filter: &FilterExpr) -> FilterExpr {
        crate::result_types::check_filter_integer_ranges(filter, &|name| self.column_type(name))
    }

    /// The column names with the target's columns (`target`) or the
    /// relations' columns made unnameable, for the parts of a `MERGE` that
    /// see only the other side.
    pub(crate) fn names_without(&self, target: bool) -> Vec<String> {
        self.names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                if (i < self.width) == target {
                    "\u{0}".to_string()
                } else {
                    name.clone()
                }
            })
            .collect()
    }

    /// The names a returned row's values go by: the target row (as written,
    /// or as it was when deleted), the relations' row, the target row as it
    /// was (`old.`), the action a MERGE took, and the target row as written
    /// (`new.`).
    fn returned_names(&self) -> Vec<String> {
        let unqualified = |name: &str| name.rsplit('.').next().unwrap_or(name).to_string();
        let target = &self.names[..self.width];
        self.names
            .iter()
            .cloned()
            .chain(target.iter().map(|n| format!("old.{}", unqualified(n))))
            .chain(std::iter::once(
                crate::planner::MERGE_ACTION_COLUMN.to_string(),
            ))
            .chain(target.iter().map(|n| format!("new.{}", unqualified(n))))
            .collect()
    }

    /// Where the `new.` values of a returned row start.
    fn new_base(&self) -> usize {
        self.names.len() + self.width + 1
    }

    /// The declared type of a value of a returned row.
    fn returned_type(&self, name: &str) -> Option<String> {
        let names = self.returned_names();
        let i = crate::filter_eval::col_pos(&names, name)?;
        if i < self.names.len() {
            Some(self.columns[i].data_type.clone())
        } else if i < self.names.len() + self.width {
            Some(self.columns[i - self.names.len()].data_type.clone())
        } else if i >= self.new_base() {
            Some(self.columns[i - self.new_base()].data_type.clone())
        } else {
            Some("TEXT".to_string())
        }
    }

    /// The `RETURNING` list resolved against a returned row: the target row
    /// as written, the relations' row, then the target row as it was
    /// (`old.`). `*` is every column, the target's first unless
    /// `source_first` (as `MERGE` orders them), and `x.*` every column of
    /// relation `x`; an expression reads any of them.
    pub(crate) fn returning_positions(
        &self,
        returning: &Returning,
        source_first: bool,
    ) -> Result<Vec<Returned>> {
        let old = self.names.len();
        let mut positions = Vec::new();
        for (index, item) in returning.items.iter().enumerate() {
            if let Some(Some(returned)) = returning.exprs.get(index) {
                let mut refs = Vec::new();
                crate::filter_eval::scalar_column_refs(&returned.expr, &mut refs);
                // `old.` and `new.` values and the MERGE action are named
                // apart from the row's columns, so they make no reference
                // ambiguous.
                let (special, plain): (Vec<String>, Vec<String>) =
                    refs.into_iter().partition(|r| {
                        r.starts_with("old.")
                            || r.starts_with("new.")
                            || r == crate::planner::MERGE_ACTION_COLUMN
                    });
                crate::filter_eval::check_column_refs(special, &self.returned_names())?;
                self.check_refs(plain, &self.names)?;
                positions.push(Returned::Expr {
                    expr: returned.expr.clone(),
                    name: item.clone(),
                });
            } else if item == "*" {
                // The relations' columns as `*` shows them: a USING join's
                // merged columns (named without a qualifier) once, first.
                let merged: Vec<usize> = (self.width..old)
                    .filter(|&i| !self.names[i].contains('.'))
                    .collect();
                let unqualified = |i: usize| self.names[i].rsplit('.').next().unwrap_or_default();
                let source: Vec<usize> = merged
                    .iter()
                    .copied()
                    .chain((self.width..old).filter(|&i| {
                        self.names[i].contains('.')
                            && !merged.iter().any(|&m| self.names[m] == unqualified(i))
                    }))
                    .collect();
                let target = 0..self.width;
                let order: Vec<usize> = if source_first {
                    source.into_iter().chain(target).collect()
                } else {
                    target.chain(source).collect()
                };
                positions.extend(order.into_iter().map(Returned::Column));
            } else if let Some((base, column)) = item
                .strip_prefix("old.")
                .map(|column| (old, column))
                .or_else(|| item.strip_prefix("new.").map(|c| (self.new_base(), c)))
            {
                if column == "*" {
                    positions.extend((base..base + self.width).map(Returned::Column));
                } else {
                    let suffix = format!(".{column}");
                    let i = (0..self.width)
                        .find(|&i| self.names[i].ends_with(&suffix))
                        .ok_or_else(|| anyhow::anyhow!("column {item} does not exist"))?;
                    positions.push(Returned::Column(base + i));
                }
            } else if let Some(relation) = item.strip_suffix(".*") {
                let inner = format!(".{relation}");
                let before = positions.len();
                positions.extend(
                    (0..old)
                        .filter(|&i| {
                            self.names[i]
                                .rsplit_once('.')
                                .is_some_and(|(q, _)| q == relation || q.ends_with(&inner))
                        })
                        .map(Returned::Column),
                );
                if positions.len() == before {
                    anyhow::bail!("missing FROM-clause entry for table \"{relation}\"");
                }
            } else {
                self.check_refs(vec![item.clone()], &self.names)?;
                positions
                    .extend(crate::filter_eval::col_pos(&self.names, item).map(Returned::Column));
            }
        }
        Ok(positions)
    }

    /// The `RETURNING` rows: each returned row's values, or expressions over
    /// it, under their column names.
    pub(crate) fn returning_output(
        &self,
        executor: &MemExecutor,
        ctx: &ExecutionContext,
        returned: &[Returned],
        rows: Vec<Vec<Value>>,
        tag: String,
    ) -> QueryOutput {
        if returned.is_empty() {
            return QueryOutput::tag(&tag);
        }
        // An `old.` or `new.` position reads the target's column.
        let column = |i: usize| {
            if i < self.names.len() {
                i
            } else if i < self.new_base() {
                i - self.names.len()
            } else {
                i - self.new_base()
            }
        };
        let names = self.returned_names();
        // A row that stops short leaves out what it has no values for, and
        // its first values are the row as written.
        let full = |mut row: Vec<Value>| {
            if row.len() < self.new_base() + self.width {
                let new: Vec<Value> = row.iter().take(self.width).cloned().collect();
                row.resize(self.new_base(), Value::Null);
                row.extend(new);
            }
            row
        };
        let rows: Vec<Row> = rows
            .into_iter()
            .map(full)
            .map(|row| Row {
                values: returned
                    .iter()
                    .map(|item| match item {
                        Returned::Column(i) => row.get(*i).cloned().unwrap_or(Value::Null),
                        Returned::Expr { expr, .. } => executor.eval_expr(ctx, expr, &row, &names),
                    })
                    .collect(),
            })
            .collect();
        QueryOutput {
            columns: returned
                .iter()
                .map(|item| match item {
                    Returned::Column(i) => {
                        let name = &self.names[column(*i)];
                        name.rsplit('.').next().unwrap_or(name).to_string()
                    }
                    Returned::Expr { name, .. } => name.clone(),
                })
                .collect(),
            types: returned
                .iter()
                .enumerate()
                .map(|(index, item)| match item {
                    Returned::Column(i) => self.columns[column(*i)].data_type.clone(),
                    Returned::Expr { expr, .. } => {
                        crate::result_types::expr_type(expr, &|n| self.returned_type(n))
                            .or_else(|| {
                                rows.first()
                                    .and_then(|r| r.values.get(index))
                                    .map(crate::result_types::value_type)
                            })
                            .unwrap_or_else(|| "TEXT".to_string())
                    }
                })
                .collect(),
            rows,
            tag,
        }
    }

    /// Checks that every column reference resolves against `visible` (the
    /// scope's names, some perhaps made unnameable), and that an unqualified
    /// one does not name both a target column and a column of the relations.
    pub(crate) fn check_refs(&self, refs: Vec<String>, visible: &[String]) -> Result<()> {
        let refs: Vec<String> = refs
            .into_iter()
            .map(|name| match crate::filter_eval::parse_json_ref(&name) {
                Some((base, _, _)) => base,
                None => name,
            })
            .collect();
        for name in &refs {
            let Some((qualifier, _)) = name.rsplit_once('.') else {
                continue;
            };
            if crate::filter_eval::col_pos(visible, name).is_some() {
                continue;
            }
            // A relation the statement has, but that this part cannot see: the
            // target hidden by its alias, or a side of a MERGE join.
            let inner = format!(".{qualifier}.");
            let prefix = format!("{qualifier}.");
            let in_scope = |names: &[String]| {
                names
                    .iter()
                    .any(|c| c.starts_with(&prefix) || c.contains(&inner))
            };
            if self.hidden.as_deref() == Some(qualifier)
                || (in_scope(&self.names) && !in_scope(visible))
            {
                anyhow::bail!("invalid reference to FROM-clause entry for table \"{qualifier}\"");
            }
        }
        crate::filter_eval::check_column_refs(refs.iter().cloned(), visible)?;
        let (target, source) = visible.split_at(self.width);
        for name in refs.iter().filter(|name| !name.contains('.')) {
            let suffix = format!(".{name}");
            let names = |columns: &[String]| columns.iter().any(|c| c.ends_with(&suffix));
            if names(target) && names(source) {
                anyhow::bail!("column reference \"{name}\" is ambiguous");
            }
        }
        Ok(())
    }
}

impl MemExecutor {
    /// Positions (in table-column order) of the columns that form the table's
    /// declared `PRIMARY KEY`. Falls back to the first column when no primary
    /// index is present (e.g. a PK-less table), preserving the legacy rowid so
    /// existing data stays addressable.
    pub(crate) fn pk_positions(tbl: &nodus_catalog::TableDescriptor) -> Vec<usize> {
        let positions = Self::pk_positions_declared(tbl);
        if positions.is_empty() {
            // PK-less table: key by the whole row so rows sharing a first-column
            // value don't collide (PostgreSQL allows duplicate rows). The key is
            // content-derived, so it stays deterministic across Raft replicas.
            // Caveat: exact-duplicate rows still collide (the KV layer has no
            // physical tuple identity), and pre-existing PK-less data written by
            // an older binary (first-column keys) must be re-imported.
            (0..tbl.columns.len()).collect()
        } else {
            positions
        }
    }

    /// The positions of the declared PRIMARY KEY's columns; empty when the
    /// table has none.
    pub(crate) fn pk_positions_declared(tbl: &nodus_catalog::TableDescriptor) -> Vec<usize> {
        // A composite PRIMARY KEY is modeled as one Primary index per column, so
        // gather key columns from every primary index, then order them by their
        // table-column position for a deterministic composite key.
        let mut positions: Vec<usize> = tbl
            .indexes
            .iter()
            .filter(|i| i.index_type == nodus_catalog::IndexType::Primary)
            .flat_map(|i| i.key_columns.iter())
            .filter_map(|kc| tbl.columns.iter().position(|c| c.id == kc.column_id))
            .collect();
        positions.sort_unstable();
        positions.dedup();
        positions
    }

    /// A table without a PRIMARY KEY has no natural row identity, so each row
    /// gets a synthetic rowid key — letting it hold exact-duplicate rows
    /// (PostgreSQL heap semantics) whatever other indexes it has. Everything
    /// that finds a row again goes by its stored key.
    pub(crate) fn uses_synthetic_rowid(tbl: &nodus_catalog::TableDescriptor) -> bool {
        // A DEFERRABLE primary key cannot key the rows: two rows may hold the
        // same key until the constraint is checked, so they need identities
        // of their own.
        Self::pk_positions_declared(tbl).is_empty()
            || tbl
                .indexes
                .iter()
                .any(|i| i.index_type == nodus_catalog::IndexType::Primary && i.deferrable)
    }

    /// Renders a row's primary-key string from the given column positions. A
    /// single-column key renders to exactly that column's value — identical to
    /// the legacy `render(first column)` encoding — while a composite key joins
    /// its parts with a `\u{1}` separator that cannot occur at a column
    /// boundary, so distinct keys never collide.
    pub(crate) fn row_pk(positions: &[usize], row: &[Value]) -> String {
        if let [pos] = positions {
            return row.get(*pos).map(render).unwrap_or_default();
        }
        positions
            .iter()
            .map(|&p| row.get(p).map(render).unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\u{1}")
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the existing SQL execution interface"
    )]
    pub(crate) fn exec_insert(
        &self,
        ctx: &ExecutionContext,
        table_name: String,
        columns: Vec<String>,
        values_list: Vec<Vec<Value>>,
        returning: Returning,
        on_conflict: Option<crate::plan_types::OnConflictClause>,
        (default_cells, overriding, alias): (Vec<Vec<bool>>, Option<&str>, Option<&str>),
    ) -> Result<QueryOutput> {
        self.exec_insert_buffered(
            ctx,
            table_name,
            columns,
            values_list,
            returning,
            on_conflict,
            (default_cells, overriding, alias),
            true,
        )
    }

    /// View `INSERT` fetches written base rows internally even without a user
    /// `RETURNING`; the view path checks `SELECT` on the view itself instead.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn exec_view_insert_into_base(
        &self,
        ctx: &ExecutionContext,
        table_name: String,
        columns: Vec<String>,
        values_list: Vec<Vec<Value>>,
        returning: Returning,
        on_conflict: Option<crate::plan_types::OnConflictClause>,
        (default_cells, overriding): (Vec<Vec<bool>>, Option<&str>),
    ) -> Result<QueryOutput> {
        self.exec_insert_buffered(
            ctx,
            table_name,
            columns,
            values_list,
            returning,
            on_conflict,
            (default_cells, overriding, None),
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_insert_buffered(
        &self,
        ctx: &ExecutionContext,
        table_name: String,
        columns: Vec<String>,
        values_list: Vec<Vec<Value>>,
        returning: Returning,
        on_conflict: Option<crate::plan_types::OnConflictClause>,
        (default_cells, overriding, alias): (Vec<Vec<bool>>, Option<&str>, Option<&str>),
        check_returning_select: bool,
    ) -> Result<QueryOutput> {
        self.begin_insert_buffering(&ctx.session_id);
        let result = self.exec_insert_inner(
            ctx,
            table_name,
            columns,
            values_list,
            returning,
            on_conflict,
            (default_cells, overriding, alias),
            check_returning_select,
        );
        let flushed = self.finish_insert_buffering(&ctx.session_id);
        match result {
            Ok(output) => {
                flushed?;
                Ok(output)
            }
            Err(error) => {
                let _ = flushed;
                Err(error)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_insert_inner(
        &self,
        ctx: &ExecutionContext,
        table_name: String,
        columns: Vec<String>,
        values_list: Vec<Vec<Value>>,
        returning: Returning,
        on_conflict: Option<crate::plan_types::OnConflictClause>,
        (default_cells, overriding, alias): (Vec<Vec<bool>>, Option<&str>, Option<&str>),
        check_returning_select: bool,
    ) -> Result<QueryOutput> {
        use crate::plan_types::OnConflictClause;
        let (db_name, schema_name, table_only) = parse_object_name(&table_name)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        if tbl.view_query.is_some() {
            let view = self.writable_view(&tbl, crate::updatable_views::ViewCommand::Insert)?;
            return self.exec_view_insert(
                ctx,
                view,
                (table_name, alias.map(str::to_string)),
                columns,
                values_list,
                returning,
                on_conflict,
                (default_cells, overriding),
            );
        }
        self.authorize(ctx, Action::Insert, ResourceRef::Table(tbl.id))?;
        if matches!(on_conflict, Some(OnConflictClause::DoUpdate { .. })) {
            self.authorize(ctx, Action::Update, ResourceRef::Table(tbl.id))?;
        }
        if check_returning_select && !returning.is_empty() {
            self.authorize(ctx, Action::Select, ResourceRef::Table(tbl.id))?;
        }
        let scope = self.target_scope(ctx, &tbl, (&table_name, alias), None, &[], false)?;
        let returning = scope.returning_positions(&returning, false)?;

        // Target column positions, in the order values are supplied.
        let targets: Vec<usize> = if columns.is_empty() {
            (0..tbl.columns.len()).collect()
        } else {
            let mut targets = Vec::with_capacity(columns.len());
            for name in &columns {
                let pos = Self::column_position(&tbl, name)?;
                if targets.contains(&pos) {
                    anyhow::bail!("column \"{name}\" specified more than once");
                }
                targets.push(pos);
            }
            targets
        };
        let col_names: Vec<String> = tbl.columns.iter().map(|c| c.name.clone()).collect();
        let pk_positions = Self::pk_positions(&tbl);
        let mut inserted_count = 0;
        let mut returning_rows = Vec::new();
        // Keys this statement inserted or updated: ON CONFLICT DO UPDATE may not
        // affect the same row twice.
        let mut touched = std::collections::HashSet::new();
        // Rows ON CONFLICT DO UPDATE changed, for the foreign keys that
        // reference the table.
        let referenced = on_conflict.is_some() && self.is_referenced(&tbl)?;
        let mut changed = Vec::new();
        // The tables rows were written into (a partitioned target's rows
        // live in its partitions).
        let mut insert_tables: Vec<nodus_catalog::TableDescriptor> = Vec::new();

        for (row_idx, values) in values_list.iter().enumerate() {
            crate::runtime_limits::step()?;
            if values.len() > targets.len() {
                anyhow::bail!("INSERT has more expressions than target columns");
            }
            if !columns.is_empty() && values.len() < targets.len() {
                anyhow::bail!("INSERT has more target columns than expressions");
            }
            // Build the row in table-column order, tracking which columns
            // received a value (an explicit `DEFAULT` cell counts as omitted).
            let defaults_mask = default_cells.get(row_idx);
            let is_default_cell =
                |j: usize| defaults_mask.is_some_and(|m| m.get(j).copied().unwrap_or(false));
            let mut raw = vec![Value::Null; tbl.columns.len()];
            let mut provided = vec![false; tbl.columns.len()];
            for (j, (&pos, val)) in targets.iter().zip(values).enumerate() {
                if !is_default_cell(j) {
                    raw[pos] = val.clone();
                    provided[pos] = true;
                }
            }
            // Unprovided columns take their declared DEFAULT, if any; a
            // generated column or a `GENERATED ALWAYS` identity takes no value.
            // Every column is checked before any default runs, so a refused
            // row draws no identity value.
            // A column of a domain without a default of its own takes the
            // domain's.
            let defaults: Vec<Option<ScalarExpr>> = tbl
                .columns
                .iter()
                .map(|c| {
                    Self::column_default(c)
                        .or_else(|| crate::user_types::domain_default(&c.data_type))
                })
                .collect();
            for (i, c) in tbl.columns.iter().enumerate() {
                let default = defaults[i].clone();
                let identity = default.as_ref().and_then(crate::sequences::identity_kind);
                // OVERRIDING USER VALUE: an identity generates its own value.
                if identity.is_some() && overriding == Some("USER") {
                    provided[i] = false;
                }
                let overridden = identity == Some(true) && overriding == Some("SYSTEM");
                if provided[i]
                    && !overridden
                    && let Some(kind) = default.as_ref().and_then(Self::write_protection)
                {
                    let (detail, hint) = if identity.is_some() {
                        (
                            format!(
                                "Column \"{}\" is an identity column defined as GENERATED ALWAYS.",
                                c.name
                            ),
                            Some("Use OVERRIDING SYSTEM VALUE to override."),
                        )
                    } else {
                        (
                            format!("Column \"{}\" is a generated column.", c.name),
                            None,
                        )
                    };
                    let _ = kind;
                    let mut error = crate::error_fields::DbError::new(format!(
                        "cannot insert a non-DEFAULT value into column \"{}\"",
                        c.name
                    ))
                    .detail(detail);
                    if let Some(hint) = hint {
                        error = error.hint(hint);
                    }
                    return Err(error.into());
                }
            }
            // A column left NULL that its type refuses fails before any
            // default is drawn (as PostgreSQL finds it when planning).
            for (i, c) in tbl.columns.iter().enumerate() {
                if !provided[i] && defaults[i].is_none() {
                    crate::value::coerce_for_column(&Value::Null, &c.data_type);
                }
            }
            crate::eval_error::check()?;
            for (i, default) in defaults.into_iter().enumerate() {
                if !provided[i]
                    && let Some(expr) = default
                    && Self::generation_expr(&expr).is_none()
                    && Self::virtual_expr(&expr).is_none()
                {
                    raw[i] = eval_scalar_expr(&expr, &[], &[]);
                }
            }
            let mut row: Vec<Value> = tbl
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| crate::value::coerce_for_column(&raw[i], &c.data_type))
                .collect();
            // A value its column's type refuses fails before any constraint.
            crate::eval_error::check()?;
            Self::compute_generated(&tbl, &mut row, &col_names);
            self.check_not_null(&tbl, &row)?;
            // A partitioned target routes the row to the partition holding
            // its key; a partition refuses a row outside its bound.
            let tbl = self.route_row("default", &tbl, &row)?;
            self.check_partition_constraint("default", &tbl, &row)?;
            if !insert_tables.iter().any(|t| t.id == tbl.id) {
                insert_tables.push(tbl.clone());
            }

            if let Some(clause) = &on_conflict
                && let Some((existing_key, existing_row)) =
                    self.find_conflict(&ctx.session_id, &tbl, &row, clause.target())?
            {
                match clause {
                    OnConflictClause::DoNothing { .. } => continue,
                    OnConflictClause::DoUpdate {
                        assignments,
                        condition,
                        ..
                    } => {
                        if touched.contains(&existing_key) {
                            return Err(crate::error_fields::DbError::new(
                                "ON CONFLICT DO UPDATE command cannot affect row a second time",
                            )
                            .code("21000")
                            .hint(
                                "Ensure that no rows proposed for insertion within the same \
                                 command have duplicate constrained values.",
                            )
                            .into());
                        }
                        // Expressions see the existing row, plus the proposed
                        // row as `excluded.<col>`.
                        let mut scope_row = existing_row.clone();
                        scope_row.extend(row.iter().cloned());
                        // The target's columns by its alias (or name), then
                        // the proposed row's as `excluded`.
                        let prefix = alias.unwrap_or(table_only);
                        let mut scope_cols: Vec<String> =
                            col_names.iter().map(|c| format!("{prefix}.{c}")).collect();
                        scope_cols.extend(col_names.iter().map(|c| format!("excluded.{c}")));
                        let column_type = |name: &str| {
                            crate::filter_eval::col_pos(&scope_cols, name)
                                .map(|i| tbl.columns[i % tbl.columns.len()].data_type.clone())
                        };
                        let check = |e: &ScalarExpr| {
                            crate::result_types::check_integer_ranges(e, &column_type)
                        };
                        if let Some(cond) = condition
                            && self.eval_expr(ctx, &check(cond), &scope_row, &scope_cols)
                                != Value::Bool(true)
                        {
                            continue;
                        }
                        let assignments: Vec<(String, ScalarExpr)> = assignments
                            .iter()
                            .map(|(column, expr)| (column.clone(), check(expr)))
                            .collect();
                        let updated = self.apply_assignments(
                            ctx,
                            &tbl,
                            &assignments,
                            &existing_row,
                            (&scope_row, &scope_cols),
                        )?;
                        let key =
                            self.replace_row(ctx, &tbl, &existing_key, &existing_row, &updated)?;
                        touched.insert(key);
                        inserted_count += 1;
                        if referenced {
                            changed.push((existing_row.clone(), updated.clone()));
                        }
                        if !returning.is_empty() {
                            let at = updated.len();
                            let mut row = [updated, existing_row].concat();
                            if scope.tableoid {
                                row.insert(at, Value::Int(self.tableoid_of(&tbl)));
                            }
                            returning_rows.push(row);
                        }
                        continue;
                    }
                }
            }

            self.check_unique_constraints(ctx, &tbl, &row, None)?;
            self.check_table_constraints(ctx, &tbl, &row, None, &col_names)?;

            // Key: declared PRIMARY KEY / full-row content, or a synthetic rowid
            // for an index-less table (so exact-duplicate rows don't collide).
            // Exec-time uuid is replication-safe: raft_kv replicates the
            // resulting KV write, so the leader's key is what every replica sees.
            let pk = if Self::uses_synthetic_rowid(&tbl) {
                synthetic_rowid()
            } else {
                Self::row_pk(&pk_positions, &row)
            };
            let key = format!("{}:{}", tbl.id, pk);
            self.write_row(
                &ctx.session_id,
                key.clone(),
                crate::value::encode_row(&row)?,
            )?;
            touched.insert(key);

            // Maintain secondary indexes.
            for idx in &tbl.indexes {
                if let Some(index_val) = Self::index_leading_value(&tbl, idx, &row) {
                    self.write_row_index_entry(&ctx.session_id, &tbl, idx, &index_val, &pk, &row)?;
                }
            }

            inserted_count += 1;
            if !returning.is_empty() {
                let mut returned = row;
                if scope.tableoid {
                    returned.push(Value::Int(self.tableoid_of(&tbl)));
                }
                returning_rows.push(returned);
            }
        }
        if insert_tables.is_empty() {
            insert_tables.push(tbl.clone());
        }
        for table in &insert_tables {
            self.enforce_references(ctx, table, &[], &changed)?;
        }
        self.stats
            .wrote(tbl.id, crate::stats::Write::Inserted(inserted_count as i64));
        Ok(scope.returning_output(
            self,
            ctx,
            &returning,
            returning_rows,
            format!("INSERT 0 {inserted_count}"),
        ))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the existing SQL execution interface"
    )]
    pub(crate) fn exec_update(
        &self,
        ctx: &ExecutionContext,
        (table_name, table_alias): (String, Option<String>),
        assignments: Vec<(String, ScalarExpr)>,
        from: Option<LogicalPlan>,
        joins: Vec<crate::Join>,
        filter: Option<FilterExpr>,
        returning: Returning,
        only: bool,
    ) -> Result<QueryOutput> {
        let (db_name, schema_name, table_only) = parse_object_name(&table_name)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        if tbl.view_query.is_some() {
            let view = self.writable_view(&tbl, crate::updatable_views::ViewCommand::Update)?;
            return self.exec_view_update(
                ctx,
                view,
                (table_name, table_alias),
                assignments,
                from,
                joins,
                filter,
                returning,
            );
        }
        self.authorize(ctx, Action::Update, ResourceRef::Table(tbl.id))?;
        if !returning.is_empty() {
            self.authorize(ctx, Action::Select, ResourceRef::Table(tbl.id))?;
        }
        Self::reject_materialized_view(&tbl)?;
        for (col, _) in &assignments {
            Self::assignment_target(&tbl, col)?;
        }
        let scope = self.target_scope(
            ctx,
            &tbl,
            (&table_name, table_alias.as_deref()),
            from,
            &joins,
            false,
        )?;
        let returning = scope.returning_positions(&returning, false)?;
        let mut refs = Vec::new();
        for (_, expr) in &assignments {
            crate::filter_eval::scalar_column_refs(expr, &mut refs);
        }
        if let Some(filter) = &filter {
            crate::filter_eval::filter_column_refs(filter, &mut refs);
        }
        scope.check_refs(refs, &scope.names)?;
        let assignments: Vec<(String, ScalarExpr)> = assignments
            .iter()
            .map(|(column, expr)| (column.clone(), scope.check_ranges(expr)))
            .collect();
        let filter = filter.as_ref().map(|f| scope.check_filter_ranges(f));

        let mut updated = 0;
        let mut returning_rows = Vec::new();
        // The changed rows, per table, for the foreign keys that reference
        // one: an inherited statement may change several tables' rows.
        let mut referenced: Vec<nodus_catalog::TableDescriptor> = Vec::new();
        for table in std::iter::once(tbl.clone()).chain(if only {
            Vec::new()
        } else {
            self.descendants("default", tbl.id)?
        }) {
            if self.is_referenced(&table)? {
                referenced.push(table);
            }
        }
        let mut changed: ChangedRows = std::collections::HashMap::new();
        // The rows each table had rewritten, for its statistics.
        let mut rewritten: std::collections::HashMap<nodus_catalog::TableId, i64> =
            std::collections::HashMap::new();
        // Two-phase: pick the matching rows before mutating, so a subquery in
        // the filter evaluates against the pre-statement state.
        for target in self.matching_targets(ctx, &tbl, &scope, filter.as_ref(), only)? {
            crate::runtime_limits::step()?;
            let old_row = target.projected.clone();
            let joined = target.joined.clone();
            // Assignments evaluate against the row's OLD values, joined to
            // the first FROM row that matches it.
            let row =
                self.apply_assignments(ctx, &tbl, &assignments, &old_row, (&joined, &scope.names))?;
            // The statement's columns map back onto the row's own table.
            let new_row = table_row(&target.table, &tbl, &target.row, &row);
            // A partition key change may move the row to another partition;
            // `RETURNING tableoid` shows where it ended up.
            let destination = self.relocate_partition_row(
                ctx,
                &tbl,
                &target.table,
                &target.key,
                &target.row,
                &new_row,
            )?;
            updated += 1;
            *rewritten.entry(target.table.id).or_default() += 1;
            if referenced.iter().any(|t| t.id == target.table.id) {
                changed
                    .entry(target.table.id)
                    .or_default()
                    .push((target.row.clone(), new_row.clone()));
            }
            if !returning.is_empty() {
                let mut returned = joined;
                returned.splice(..row.len(), row);
                if scope.tableoid {
                    returned.push(Value::Int(self.tableoid_of(&destination)));
                }
                returned.extend(old_row);
                returning_rows.push(returned);
            }
        }
        for table in &referenced {
            let rows = changed.get(&table.id).cloned().unwrap_or_default();
            self.enforce_references(ctx, table, &[], &rows)?;
        }
        for (table, rows) in rewritten {
            self.stats.wrote(table, crate::stats::Write::Updated(rows));
        }
        Ok(scope.returning_output(
            self,
            ctx,
            &returning,
            returning_rows,
            format!("UPDATE {updated}"),
        ))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the existing SQL execution interface"
    )]
    pub(crate) fn exec_delete(
        &self,
        ctx: &ExecutionContext,
        (table_name, table_alias): (String, Option<String>),
        using: Option<LogicalPlan>,
        joins: Vec<crate::Join>,
        filter: Option<FilterExpr>,
        returning: Returning,
        only: bool,
    ) -> Result<QueryOutput> {
        let (db_name, schema_name, table_only) = parse_object_name(&table_name)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        if tbl.view_query.is_some() {
            let view = self.writable_view(&tbl, crate::updatable_views::ViewCommand::Delete)?;
            return self.exec_view_delete(
                ctx,
                view,
                (table_name, table_alias),
                using,
                joins,
                filter,
                returning,
            );
        }
        self.authorize(ctx, Action::Delete, ResourceRef::Table(tbl.id))?;
        if !returning.is_empty() {
            self.authorize(ctx, Action::Select, ResourceRef::Table(tbl.id))?;
        }
        Self::reject_materialized_view(&tbl)?;
        let scope = self.target_scope(
            ctx,
            &tbl,
            (&table_name, table_alias.as_deref()),
            using,
            &joins,
            false,
        )?;
        let returning = scope.returning_positions(&returning, false)?;
        if let Some(filter) = &filter {
            let mut refs = Vec::new();
            crate::filter_eval::filter_column_refs(filter, &mut refs);
            scope.check_refs(refs, &scope.names)?;
        }
        let filter = filter.as_ref().map(|f| scope.check_filter_ranges(f));

        let mut deleted = 0;
        let mut returning_rows = Vec::new();
        // The removed rows, per table, for the foreign keys that reference
        // one: an inherited statement may remove several tables' rows.
        let mut referenced: Vec<nodus_catalog::TableDescriptor> = Vec::new();
        for table in std::iter::once(tbl.clone()).chain(if only {
            Vec::new()
        } else {
            self.descendants("default", tbl.id)?
        }) {
            if self.is_referenced(&table)? {
                referenced.push(table);
            }
        }
        let mut removed: std::collections::HashMap<nodus_catalog::TableId, Vec<Vec<Value>>> =
            std::collections::HashMap::new();
        // The rows each table lost, for its statistics.
        let mut lost: std::collections::HashMap<nodus_catalog::TableId, i64> =
            std::collections::HashMap::new();
        // Two-phase: decide WHICH rows match before mutating anything, so a
        // subquery in the filter (e.g. `WHERE a = (SELECT max(a) ...)`) sees
        // the pre-statement state rather than partially-deleted data.
        for target in self.matching_targets(ctx, &tbl, &scope, filter.as_ref(), only)? {
            crate::runtime_limits::step()?;
            self.remove_row(ctx, &target.table, &target.key, &target.row)?;
            deleted += 1;
            *lost.entry(target.table.id).or_default() += 1;
            if referenced.iter().any(|t| t.id == target.table.id) {
                removed
                    .entry(target.table.id)
                    .or_default()
                    .push(target.row.clone());
            }
            if !returning.is_empty() {
                // A deleted row has no values as written.
                let written = vec![Value::Null; target.projected.len() + 1];
                let at = target.joined.len();
                let mut row = [target.joined, target.projected, written].concat();
                if scope.tableoid {
                    row.insert(at, Value::Int(self.tableoid_of(&target.table)));
                }
                returning_rows.push(row);
            }
        }
        for table in &referenced {
            let rows = removed.get(&table.id).cloned().unwrap_or_default();
            self.enforce_references(ctx, table, &rows, &[])?;
        }
        for (table, rows) in lost {
            self.stats.wrote(table, crate::stats::Write::Deleted(rows));
        }
        Ok(scope.returning_output(
            self,
            ctx,
            &returning,
            returning_rows,
            format!("DELETE {deleted}"),
        ))
    }

    /// `TRUNCATE`: deletes every row of each table, then restarts the
    /// sequences their columns draw from if asked.
    pub(crate) fn exec_truncate(
        &self,
        ctx: &ExecutionContext,
        tables: Vec<String>,
        restart_identity: bool,
        cascade: bool,
    ) -> Result<QueryOutput> {
        let mut targets: Vec<nodus_catalog::TableDescriptor> = Vec::new();
        for table_name in &tables {
            let (only, table_name) = match table_name.strip_prefix(nodus_sql::ONLY_MARK) {
                Some(rest) => (true, rest.to_string()),
                None => (false, table_name.clone()),
            };
            let (db_name, schema_name, table_only) = parse_object_name(&table_name)?;
            let tbl = self
                .catalog_reader
                .get_table(db_name, schema_name, table_only)?;
            if tbl.view_query.is_some()
                || tbl.materialized_query.is_some()
                || crate::sequences::is_sequence(&tbl)
            {
                anyhow::bail!("\"{table_only}\" is not a table");
            }
            if !targets.iter().any(|t| t.id == tbl.id) {
                targets.push(tbl.clone());
            }
            // Truncating a table empties its descendants too, unless ONLY.
            if !only {
                for descendant in self.descendants(db_name, tbl.id)? {
                    if !targets.iter().any(|t| t.id == descendant.id) {
                        targets.push(descendant);
                    }
                }
            }
        }
        // A table a foreign key references is emptied only with the tables
        // referencing it.
        let mut next = 0;
        while next < targets.len() {
            for reference in self.references_to(&targets[next])? {
                if targets.iter().any(|t| t.id == reference.child.id) {
                    continue;
                }
                if !cascade {
                    return Err(crate::error_fields::DbError::new(
                        "cannot truncate a table referenced in a foreign key constraint",
                    )
                    .detail(format!(
                        "Table \"{}\" references \"{}\".",
                        reference.child.name, targets[next].name
                    ))
                    .hint(format!(
                        "Truncate table \"{}\" at the same time, or use TRUNCATE ... CASCADE.",
                        reference.child.name
                    ))
                    .into());
                }
                self.notice(
                    ctx,
                    crate::error_fields::DbError::new(format!(
                        "truncate cascades to table \"{}\"",
                        reference.child.name
                    )),
                );
                targets.push(reference.child);
            }
            next += 1;
        }
        let mut sequences = Vec::new();
        for tbl in &targets {
            self.authorize(ctx, Action::Truncate, ResourceRef::Table(tbl.id))?;
            sequences.extend(
                tbl.columns
                    .iter()
                    .filter_map(Self::column_default)
                    .filter_map(|d| crate::sequences::default_sequence(&d)),
            );
        }
        for tbl in &targets {
            let references = self.references_to(tbl)?;
            for (key, row) in self.scan_rows_keyed(tbl.id, &ctx.session_id)? {
                crate::runtime_limits::step()?;
                for reference in &references {
                    if let Some(tuple) =
                        crate::constraints::key_tuple(&row, &reference.parent_positions)
                    {
                        self.claim_reference(&ctx.session_id, reference, &tuple)?;
                    }
                }
                self.remove_row(ctx, tbl, &key, &row)?;
            }
        }
        if restart_identity {
            for sequence in sequences {
                self.sequences.restart(&ctx.session_id, &sequence)?;
            }
        }
        // PostgreSQL's live and dead counts go with the rows.
        for tbl in &targets {
            self.stats.wrote(tbl.id, crate::stats::Write::Truncated);
        }
        Ok(QueryOutput::tag("TRUNCATE TABLE"))
    }

    /// The columns and rows a data-modifying statement's conditions and
    /// expressions see: each row of the target table (named by its alias, if
    /// any) joined to the rows of the relations it reads, if any.
    pub(crate) fn target_scope(
        &self,
        ctx: &ExecutionContext,
        tbl: &nodus_catalog::TableDescriptor,
        (table_name, table_alias): (&str, Option<&str>),
        source: Option<LogicalPlan>,
        joins: &[crate::Join],
        merge: bool,
    ) -> Result<TargetScope> {
        let refname = |qualified: &str| {
            qualified
                .rsplit('.')
                .next()
                .unwrap_or(qualified)
                .to_string()
        };
        let prefix = table_alias.unwrap_or(table_name);
        let mut names: Vec<String> = tbl
            .columns
            .iter()
            .map(|c| format!("{prefix}.{}", c.name))
            .collect();
        let mut columns = tbl.columns.clone();
        let hidden = table_alias.map(|_| refname(table_name));
        // A target with descendants has rows in several tables: `tableoid`
        // names the one each row really lives in, as it does in a scan.
        let has_descendants = !self.descendants("default", tbl.id)?.is_empty();
        let tableoid = has_descendants.then(|| format!("{prefix}.tableoid"));
        let Some(source) = source else {
            if let Some(name) = &tableoid {
                names.push(name.clone());
                columns.push(Self::virtual_column("tableoid", "OID"));
            }
            let semi_joins = self.semi_join_sides(ctx, joins, &names, &columns)?;
            return Ok(TargetScope {
                names,
                columns,
                source_rows: vec![Vec::new()],
                width: tbl.columns.len(),
                hidden,
                tableoid: tableoid.is_some(),
                semi_joins,
            });
        };
        let out = self.relation_rows(ctx, source)?;
        // The target's name may not name one of the relations too.
        let target = refname(prefix);
        if out
            .columns
            .iter()
            .filter_map(|c| c.rsplit_once('.'))
            .any(|(qualifier, _)| refname(qualifier) == target)
        {
            if merge {
                anyhow::bail!("name \"{target}\" specified more than once");
            }
            anyhow::bail!("table name \"{target}\" specified more than once");
        }
        let now = UtcTimestamp::now();
        columns.extend(
            out.columns
                .iter()
                .zip(&out.types)
                .map(|(name, ty)| ColumnDescriptor {
                    id: nodus_catalog::ColumnId::new(),
                    name: name.clone(),
                    version: 1,
                    created_at: now,
                    updated_at: now,
                    state: DescriptorState::Public,
                    data_type: ty.clone(),
                    nullable: true,
                    default_expr: None,
                    comment: None,
                    statistics_target: -1,
                }),
        );
        names.extend(out.columns);
        if let Some(name) = &tableoid {
            names.push(name.clone());
            columns.push(Self::virtual_column("tableoid", "OID"));
        }
        let semi_joins = self.semi_join_sides(ctx, joins, &names, &columns)?;
        Ok(TargetScope {
            names,
            columns,
            source_rows: out.rows.into_iter().map(|r| r.values).collect(),
            width: tbl.columns.len(),
            hidden,
            tableoid: tableoid.is_some(),
            semi_joins,
        })
    }

    /// The semi/anti joins a `UPDATE`/`DELETE` condition was split into:
    /// each subquery runs once, and its condition's equalities become probe
    /// keys against the statement's rows.
    fn semi_join_sides(
        &self,
        ctx: &ExecutionContext,
        joins: &[crate::Join],
        names: &[String],
        _columns: &[ColumnDescriptor],
    ) -> Result<Vec<SemiJoinSide>> {
        let mut sides = Vec::new();
        for join in joins {
            let Some(plan) = &join.semi_subquery else {
                continue;
            };
            // Uncorrelated by construction: one execution, cached per
            // statement.
            let out = self.run_subplan(ctx, plan, &[], names).unwrap_or_default();
            let inner_names: Vec<String> = out.columns.clone();
            let now = UtcTimestamp::now();
            let inner_columns: Vec<ColumnDescriptor> = inner_names
                .iter()
                .zip(
                    out.types
                        .iter()
                        .chain(std::iter::repeat(&"VARCHAR".to_string())),
                )
                .map(|(name, ty)| ColumnDescriptor {
                    id: nodus_catalog::ColumnId::new(),
                    name: name.clone(),
                    version: 1,
                    created_at: now,
                    updated_at: now,
                    state: DescriptorState::Public,
                    data_type: ty.clone(),
                    nullable: true,
                    default_expr: None,
                    comment: None,
                    statistics_target: -1,
                })
                .collect();
            let outer_quals = crate::joins::qualifiers(names);
            let inner_quals = crate::joins::qualifiers(&inner_names);
            let outer_refs: Vec<&str> = outer_quals.iter().map(String::as_str).collect();
            let inner_refs: Vec<&str> = inner_quals.iter().map(String::as_str).collect();
            let keys = crate::joins::hash_plan(join.condition.as_ref(), &outer_refs, &inner_refs)
                .map(|plan| {
                    (
                        plan.hash_pairs.iter().map(|(l, _)| l.clone()).collect(),
                        plan.hash_pairs.iter().map(|(_, r)| r.clone()).collect(),
                        plan.pair_tests,
                    )
                });
            sides.push(SemiJoinSide {
                anti: matches!(join.join_type, crate::JoinType::Anti),
                rows: out.rows.into_iter().map(|r| r.values).collect(),
                names: inner_names,
                columns: inner_columns,
                condition: join.condition.clone(),
                keys,
            });
        }
        Ok(sides)
    }

    /// Each target row `filter` matches, as `(key, row, joined row)`: the
    /// joined row is the target row followed by the first source row with
    /// which it matches.
    fn matching_targets(
        &self,
        ctx: &ExecutionContext,
        tbl: &nodus_catalog::TableDescriptor,
        scope: &TargetScope,
        filter: Option<&FilterExpr>,
        only: bool,
    ) -> Result<Vec<TargetMatch>> {
        // A condition that is plainly false (a describe probe's) reads nothing.
        if let Some(FilterExpr::Scalar(ScalarExpr::Literal(Value::Bool(false)))) = filter {
            return Ok(Vec::new());
        }
        // An inherited statement's rows come from the table and, unless it
        // reads `ONLY`, every descendant, as the statement's own columns see
        // them.
        let mut tables = vec![tbl.clone()];
        if !only {
            tables.extend(self.descendants("default", tbl.id)?);
        }
        // The target's rows join the relations' rows: an equality between
        // the sides hashes (with each side's own conditions applied to it),
        // anything else reads them in turn. The subqueries the condition
        // was split into probe each matched row.
        let width = scope.width;
        let source_names: Vec<String> = scope.names[width..].to_vec();
        let source_columns: Vec<ColumnDescriptor> = scope.columns[width..].to_vec();
        let target_quals = crate::joins::qualifiers(&scope.names[..width]);
        let source_quals = crate::joins::qualifiers(&source_names);
        let target_refs: Vec<&str> = target_quals.iter().map(String::as_str).collect();
        let source_refs: Vec<&str> = source_quals.iter().map(String::as_str).collect();
        let hash = crate::joins::hash_plan(filter, &target_refs, &source_refs);
        // The relations' rows by their key, in their own order.
        let buckets: Option<std::collections::HashMap<String, Vec<Vec<Value>>>> = hash
            .as_ref()
            .map(|plan| -> Result<_> {
                let right_keys: Vec<crate::joins::HashKey> =
                    plan.hash_pairs.iter().map(|(_, r)| r.clone()).collect();
                let mut table: std::collections::HashMap<String, Vec<Vec<Value>>> =
                    std::collections::HashMap::new();
                for source in &scope.source_rows {
                    crate::runtime_limits::step()?;
                    if let Some(f) = plan.right_filter()
                        && !self
                            .eval_filter(ctx, source, &source_names, &source_columns, Some(&f))
                            .unwrap_or(false)
                    {
                        continue;
                    }
                    if let Some(key) = self.hash_key(ctx, source, &source_names, &right_keys) {
                        table.entry(key).or_default().push(source.clone());
                    }
                }
                Ok(table)
            })
            .transpose()?;
        let mut matches = Vec::new();
        for table in &tables {
            let projection: Vec<Option<usize>> = tbl
                .columns
                .iter()
                .map(|c| table.columns.iter().position(|t| t.name == c.name))
                .collect();
            for (key, row) in self.scan_rows_keyed(table.id, &ctx.session_id)? {
                crate::runtime_limits::step()?;
                let projected: Vec<Value> = projection
                    .iter()
                    .map(|at| at.and_then(|i| row.get(i)).cloned().unwrap_or(Value::Null))
                    .collect();
                // The target's own conditions, before the join.
                if let Some(plan) = &hash
                    && let Some(f) = plan.left_filter()
                    && !self
                        .eval_filter(ctx, &projected, &scope.names, &scope.columns, Some(&f))
                        .unwrap_or(false)
                {
                    continue;
                }
                let joined = match &hash {
                    Some(plan) => {
                        let left_keys: Vec<crate::joins::HashKey> =
                            plan.hash_pairs.iter().map(|(l, _)| l.clone()).collect();
                        self.hash_key(ctx, &projected, &scope.names, &left_keys)
                            .and_then(|key| {
                                buckets.as_ref()?.get(&key).and_then(|rows| {
                                    rows.iter().find_map(|source| {
                                        let mut joined = projected.clone();
                                        joined.extend(source.iter().cloned());
                                        // The hash may collide: the equalities
                                        // must hold.
                                        if !self.pair_tests_hold(
                                            ctx,
                                            &joined,
                                            &scope.names,
                                            &scope.columns,
                                            &plan.pair_tests,
                                        ) {
                                            return None;
                                        }
                                        self.eval_filter(
                                            ctx,
                                            &joined,
                                            &scope.names,
                                            &scope.columns,
                                            filter,
                                        )
                                        .unwrap_or(false)
                                        .then_some(joined)
                                    })
                                })
                            })
                    }
                    None => scope.source_rows.iter().find_map(|source| {
                        let mut joined = projected.clone();
                        joined.extend(source.iter().cloned());
                        self.eval_filter(ctx, &joined, &scope.names, &scope.columns, filter)
                            .unwrap_or(false)
                            .then_some(joined)
                    }),
                };
                // The statement's semi/anti joins decide the row: a key
                // narrows the subquery's rows, its equalities settle it.
                let joined = joined.filter(|joined| {
                    scope.semi_joins.iter().all(|side| {
                        let mut names = scope.names.clone();
                        names.extend(side.names.iter().cloned());
                        let mut columns = scope.columns.clone();
                        columns.extend(side.columns.iter().cloned());
                        let probe = |inner: &Vec<Value>| {
                            let mut combined = joined.clone();
                            combined.extend(inner.iter().cloned());
                            self.eval_filter(
                                ctx,
                                &combined,
                                &names,
                                &columns,
                                side.condition.as_ref(),
                            )
                            .unwrap_or(false)
                        };
                        let hit = match &side.keys {
                            Some((outer_keys, inner_keys, tests)) => {
                                match self.hash_key(ctx, joined, &scope.names, outer_keys) {
                                    Some(key) => side.rows.iter().any(|inner| {
                                        self.hash_key(ctx, inner, &side.names, inner_keys)
                                            == Some(key.clone())
                                            && self.pair_tests_hold(
                                                ctx,
                                                &{
                                                    let mut combined = joined.clone();
                                                    combined.extend(inner.iter().cloned());
                                                    combined
                                                },
                                                &names,
                                                &columns,
                                                tests,
                                            )
                                    }),
                                    None => false,
                                }
                            }
                            None => side.rows.iter().any(probe),
                        };
                        let _ = &probe;
                        hit != side.anti
                    })
                });
                if let Some(joined) = joined {
                    matches.push(TargetMatch {
                        table: table.clone(),
                        key,
                        row,
                        projected,
                        joined,
                    });
                }
            }
        }
        Ok(matches)
    }

    /// Deletes the stored row at `key` and its secondary index entries.
    pub(crate) fn remove_row(
        &self,
        ctx: &ExecutionContext,
        tbl: &nodus_catalog::TableDescriptor,
        key: &str,
        row: &[Value],
    ) -> Result<()> {
        // Use the row's actual stored key (works for any key scheme), and
        // derive the index-entry suffix from it.
        let key_prefix = format!("{}:", tbl.id);
        let pk_str = key.strip_prefix(&key_prefix).unwrap_or(key).to_string();
        self.delete_row(&ctx.session_id, key.to_string())?;
        // Every key column's entry: older binaries kept one for each.
        for idx in &tbl.indexes {
            for (at, kcol) in idx.key_columns.iter().enumerate() {
                if let Some(pos) = tbl.columns.iter().position(|c| c.id == kcol.column_id) {
                    let index_val = row.get(pos).unwrap_or(&Value::Null);
                    if at == 0 {
                        self.delete_row_index_entry(
                            &ctx.session_id,
                            tbl,
                            idx,
                            index_val,
                            &pk_str,
                            row,
                        )?;
                    } else {
                        // Older binaries kept one entry per key column.
                        self.delete_index_entry(&ctx.session_id, idx.id, index_val, &pk_str)?;
                    }
                }
            }
            if crate::index_keys::has_expressions(idx)
                && let Some(value) = Self::index_leading_value(tbl, idx, row)
            {
                self.delete_row_index_entry(&ctx.session_id, tbl, idx, &value, &pk_str, row)?;
            }
        }
        Ok(())
    }

    /// A column's position in `tbl`, or the PostgreSQL error for an unknown one.
    pub(crate) fn column_position(
        tbl: &nodus_catalog::TableDescriptor,
        name: &str,
    ) -> Result<usize> {
        tbl.columns
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "column \"{name}\" of relation \"{}\" does not exist",
                    tbl.name
                )
            })
    }

    /// The column a `SET` target assigns — and its field, for a column of a
    /// composite type (`p.a`). A dotted target naming no such field is the
    /// column qualified by its table.
    pub(crate) fn assignment_target(
        tbl: &nodus_catalog::TableDescriptor,
        target: &str,
    ) -> Result<(usize, Option<String>)> {
        if let Some(position) = tbl.columns.iter().position(|c| c.name == target) {
            return Ok((position, None));
        }
        if let Some((column, field)) = target.split_once('.')
            && let Some(position) = tbl.columns.iter().position(|c| c.name == column)
            && crate::user_types::lookup(&tbl.columns[position].data_type)
                .is_some_and(|t| t.is_composite())
        {
            return Ok((position, Some(field.to_string())));
        }
        let last = target.rsplit('.').next().unwrap_or(target);
        Self::column_position(tbl, last).map(|position| (position, None))
    }

    /// A composite column's record with one field set to `value`.
    fn with_field(
        column: &ColumnDescriptor,
        current: &Value,
        field: &str,
        value: &Value,
    ) -> Result<Value> {
        let Some(t) = crate::user_types::lookup(&column.data_type) else {
            return Ok(value.clone());
        };
        let mut fields: Vec<(String, Value)> = match current {
            Value::Record(fields) => fields.clone(),
            Value::Text(text) => match crate::user_types::stored_record(&column.data_type, text) {
                Some(Value::Record(fields)) => fields,
                _ => Vec::new(),
            },
            _ => t
                .attributes()
                .iter()
                .map(|a| (a.name.clone(), Value::Null))
                .collect(),
        };
        let Some(at) = t.attributes().iter().position(|a| a.name == field) else {
            return Err(crate::error_fields::DbError::new(format!(
                "cannot assign to field \"{field}\" of column \"{}\" because there is no such column in data type {}",
                column.name, t.name
            ))
            .code("42703")
            .into());
        };
        fields.resize(t.attributes().len(), (String::new(), Value::Null));
        fields[at] = (
            field.to_string(),
            crate::value::coerce_for_column(value, &t.attributes()[at].data_type),
        );
        Ok(Value::Record(fields))
    }

    /// A column's declared DEFAULT expression, if any.
    pub(crate) fn column_default(column: &ColumnDescriptor) -> Option<ScalarExpr> {
        column
            .default_expr
            .as_ref()
            .and_then(|json| serde_json::from_str::<ScalarExpr>(json).ok())
    }

    /// A *stored* generated column's expression: its default is
    /// `__GENERATED__(expr)`.
    pub(crate) fn generation_expr(default: &ScalarExpr) -> Option<&ScalarExpr> {
        match default {
            ScalarExpr::Function { name, args } if name == "__GENERATED__" && args.len() == 1 => {
                args.first()
            }
            _ => None,
        }
    }

    /// A *virtual* generated column's expression: its default is
    /// `__VIRTUAL__(expr)`, computed on read.
    pub(crate) fn virtual_expr(default: &ScalarExpr) -> Option<&ScalarExpr> {
        match default {
            ScalarExpr::Function { name, args } if name == "__VIRTUAL__" && args.len() == 1 => {
                args.first()
            }
            _ => None,
        }
    }

    /// Whether the column is generated — stored or virtual — and which.
    pub(crate) fn generated_kind(column: &ColumnDescriptor) -> Option<(ScalarExpr, bool)> {
        // Only a column whose default names a marker is parsed: most are not.
        let json = column.default_expr.as_ref()?;
        if !json.contains("__GENERATED__") && !json.contains("__VIRTUAL__") {
            return None;
        }
        let default: ScalarExpr = serde_json::from_str(json).ok()?;
        Self::generation_expr(&default)
            .map(|expr| (expr.clone(), false))
            .or_else(|| Self::virtual_expr(&default).map(|expr| (expr.clone(), true)))
    }

    /// Why a column rejects explicit values, if it does: it is generated, or
    /// a `GENERATED ALWAYS` identity.
    fn write_protection(default: &ScalarExpr) -> Option<&'static str> {
        if Self::generation_expr(default).is_some() || Self::virtual_expr(default).is_some() {
            Some("it is a generated column")
        } else if crate::sequences::identity_kind(default) == Some(true) {
            Some("it is an identity column defined as GENERATED ALWAYS")
        } else {
            None
        }
    }

    /// Computes every generated column of `row` from its other columns. A
    /// virtual column's value is stored too, so constraints see it; scans
    /// compute it again, which is what makes it virtual.
    fn compute_generated(
        tbl: &nodus_catalog::TableDescriptor,
        row: &mut [Value],
        col_names: &[String],
    ) {
        for (i, c) in tbl.columns.iter().enumerate() {
            if let Some((expr, _)) = Self::generated_kind(c) {
                let value = eval_scalar_expr(&expr, row, col_names);
                row[i] = crate::value::coerce_for_column(&value, &c.data_type);
            }
        }
    }

    /// Applies `SET` assignments to a copy of `old_row`. Each expression is
    /// evaluated against `scope` (the old row, plus `excluded.*` for ON
    /// CONFLICT), and the result is coerced to the column type.
    pub(crate) fn apply_assignments(
        &self,
        ctx: &ExecutionContext,
        tbl: &nodus_catalog::TableDescriptor,
        assignments: &[(String, ScalarExpr)],
        old_row: &[Value],
        (scope_row, scope_cols): (&[Value], &[String]),
    ) -> Result<Vec<Value>> {
        let mut row = old_row.to_vec();
        for (col, expr) in assignments {
            let (idx, field) = Self::assignment_target(tbl, col)?;
            let default = Self::column_default(&tbl.columns[idx]);
            let is_default = matches!(expr,
                ScalarExpr::Function { name, args } if name == "__COLUMN_DEFAULT__" && args.is_empty());
            if !is_default && default.as_ref().and_then(Self::write_protection).is_some() {
                // The DETAIL names the reason, as PostgreSQL's does.
                let identity =
                    default.as_ref().and_then(crate::sequences::identity_kind) == Some(true);
                return Err(crate::error_fields::DbError::new(format!(
                    "column \"{col}\" can only be updated to DEFAULT"
                ))
                .detail(if identity {
                    format!("Column \"{col}\" is an identity column defined as GENERATED ALWAYS.")
                } else {
                    format!("Column \"{col}\" is a generated column.")
                })
                .into());
            }
            // `SET col = DEFAULT` sentinel: the declared default, else NULL. A
            // generated column is recomputed below.
            let val = if is_default {
                default
                    .or_else(|| crate::user_types::domain_default(&tbl.columns[idx].data_type))
                    .filter(|d| {
                        Self::generation_expr(d).is_none() && Self::virtual_expr(d).is_none()
                    })
                    .map(|e| eval_scalar_expr(&e, &[], &[]))
                    .unwrap_or(Value::Null)
            } else {
                self.eval_expr(ctx, expr, scope_row, scope_cols)
            };
            row[idx] = match &field {
                Some(field) => Self::with_field(&tbl.columns[idx], &row[idx], field, &val)?,
                None => crate::value::coerce_for_column(&val, &tbl.columns[idx].data_type),
            };
        }
        // A value its column's type refuses fails before any constraint.
        crate::eval_error::check()?;
        let col_names: Vec<String> = tbl.columns.iter().map(|c| c.name.clone()).collect();
        Self::compute_generated(tbl, &mut row, &col_names);
        self.check_not_null(tbl, &row)?;
        Ok(row)
    }

    /// Replaces the stored row at `old_key` with `row`: re-checks uniqueness
    /// (excluding the row itself) and table constraints, moves the row when its
    /// key changes, and maintains every index. Returns the row's new key.
    /// Writes a row into `table` as an INSERT would: NOT NULL, uniqueness,
    /// and CHECK constraints, then the row and its index entries.
    pub(crate) fn insert_row_checked(
        &self,
        ctx: &ExecutionContext,
        table: &nodus_catalog::TableDescriptor,
        row: &[Value],
    ) -> Result<()> {
        self.check_not_null(table, row)?;
        self.check_unique_constraints(ctx, table, row, None)?;
        let col_names: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();
        self.check_table_constraints(ctx, table, row, None, &col_names)?;
        let pk = if Self::uses_synthetic_rowid(table) {
            synthetic_rowid()
        } else {
            Self::row_pk(&Self::pk_positions(table), row)
        };
        let key = format!("{}:{}", table.id, pk);
        self.write_row(&ctx.session_id, key, crate::value::encode_row(row)?)?;
        for idx in &table.indexes {
            if let Some(index_val) = Self::index_leading_value(table, idx, row) {
                self.write_row_index_entry(&ctx.session_id, table, idx, &index_val, &pk, row)?;
            }
        }
        Ok(())
    }

    /// Replaces a row whose table belongs to a partition hierarchy, as the
    /// statement's own relation decides: an update through a partitioned
    /// relation routes the new row (which may move it to another partition,
    /// or fail when no partition claims it), while one through a partition
    /// enforces that partition's constraint where the row stays.
    pub(crate) fn relocate_partition_row(
        &self,
        ctx: &ExecutionContext,
        statement_target: &nodus_catalog::TableDescriptor,
        table: &nodus_catalog::TableDescriptor,
        old_key: &str,
        old_row: &[Value],
        new_row: &[Value],
    ) -> Result<nodus_catalog::TableDescriptor> {
        if statement_target.partition_by.is_none() {
            self.check_partition_constraint("default", table, new_row)?;
            self.replace_row(ctx, table, old_key, old_row, new_row)?;
            return Ok(table.clone());
        }
        let destination = self.route_row("default", statement_target, new_row)?;
        self.check_partition_constraint("default", &destination, new_row)?;
        if destination.id == table.id {
            self.replace_row(ctx, table, old_key, old_row, new_row)?;
            return Ok(destination);
        }
        self.remove_row(ctx, table, old_key, old_row)?;
        self.insert_row_checked(ctx, &destination, new_row)?;
        Ok(destination)
    }

    pub(crate) fn replace_row(
        &self,
        ctx: &ExecutionContext,
        tbl: &nodus_catalog::TableDescriptor,
        old_key: &str,
        old_row: &[Value],
        row: &[Value],
    ) -> Result<String> {
        let key_prefix = format!("{}:", tbl.id);
        let old_pk = old_key
            .strip_prefix(&key_prefix)
            .unwrap_or(old_key)
            .to_string();
        // A synthetic rowid is the row's stable identity — keep it across the
        // update rather than re-deriving a key from the (changed) content.
        let pk = if Self::uses_synthetic_rowid(tbl) {
            old_pk.clone()
        } else {
            Self::row_pk(&Self::pk_positions(tbl), row)
        };
        // Skip only the row being replaced: a new key that lands on another
        // existing row is a violation, not an overwrite.
        self.check_unique_constraints(ctx, tbl, row, Some(&old_pk))?;
        let col_names: Vec<String> = tbl.columns.iter().map(|c| c.name.clone()).collect();
        self.check_table_constraints(ctx, tbl, row, Some(old_row), &col_names)?;

        let new_key = format!("{}:{}", tbl.id, pk);
        self.write_row(
            &ctx.session_id,
            new_key.clone(),
            crate::value::encode_row(row)?,
        )?;
        if new_key != old_key {
            self.delete_row(&ctx.session_id, old_key.to_string())?;
        }
        for idx in &tbl.indexes {
            if let (Some(old_val), Some(new_val)) = (
                Self::index_leading_value(tbl, idx, old_row),
                Self::index_leading_value(tbl, idx, row),
            ) && (old_val != new_val
                || old_pk != pk
                || Self::row_key_values(tbl, idx, old_row) != Self::row_key_values(tbl, idx, row)
                // An entry carries the `INCLUDE` columns' values.
                || Self::index_entry_payload(tbl, idx, old_row)
                    != Self::index_entry_payload(tbl, idx, row))
            {
                self.delete_row_index_entry(&ctx.session_id, tbl, idx, &old_val, &old_pk, old_row)?;
                self.write_row_index_entry(&ctx.session_id, tbl, idx, &new_val, &pk, row)?;
            }
        }
        Ok(new_key)
    }

    /// The position in `tbl` of index `idx`'s leading column, the one its
    /// entries are kept for: the entries of a column after it could share
    /// a key with the leading column's, and changing one would lose both.
    pub(crate) fn index_leading_position(
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
    ) -> Option<usize> {
        let leading = idx.key_columns.first()?;
        tbl.columns.iter().position(|c| c.id == leading.column_id)
    }

    /// Finds the existing row an `ON CONFLICT` insert collides with: one equal
    /// on the primary key or on any unique index, or only on the key `target`
    /// names. A key containing NULL never conflicts.
    fn find_conflict(
        &self,
        session: &str,
        tbl: &nodus_catalog::TableDescriptor,
        row: &[Value],
        target: Option<&crate::plan_types::ConflictTarget>,
    ) -> Result<Option<(String, Vec<Value>)>> {
        use crate::plan_types::ConflictTarget;
        // PostgreSQL refuses deferrable constraints as arbiters — but a
        // temporal key is no arbiter either way, so it is not considered.
        if tbl
            .indexes
            .iter()
            .any(|i| i.unique && i.deferrable && i.period.is_none())
        {
            anyhow::bail!(crate::error_fields::DbError::new(
                "ON CONFLICT does not support deferrable unique constraints/exclusion constraints as arbiters"
            )
            .code("0A000")
            .into_text());
        }
        let primary = tbl
            .indexes
            .iter()
            .find(|i| i.index_type == nodus_catalog::IndexType::Primary);
        // Each key with whether its index treats NULLs as equal. A
        // `WITHOUT OVERLAPS` constraint is an exclusion constraint, which
        // PostgreSQL refuses as an arbiter.
        let mut keys: Vec<(&str, Vec<usize>, bool)> = Vec::new();
        if let Some(primary) = primary
            && primary.period.is_none()
        {
            keys.push((primary.name.as_str(), Self::pk_positions(tbl), false));
        }
        let mut expression_keys: Vec<&nodus_catalog::IndexDescriptor> = tbl
            .indexes
            .iter()
            .filter(|i| i.unique && crate::index_keys::has_expressions(i))
            .collect();
        for idx in &tbl.indexes {
            if idx.unique
                && idx.index_type != nodus_catalog::IndexType::Primary
                && idx.period.is_none()
                && !crate::index_keys::has_expressions(idx)
            {
                let positions = idx
                    .key_columns
                    .iter()
                    .filter_map(|kc| tbl.columns.iter().position(|c| c.id == kc.column_id))
                    .collect();
                keys.push((idx.name.as_str(), positions, idx.nulls_not_distinct));
            }
        }
        match target {
            None => {}
            Some(ConflictTarget::Constraint(name))
                if name.starts_with(nodus_sql::CONFLICT_EXPRESSIONS) =>
            {
                let wanted =
                    crate::index_keys::key_list(&name[nodus_sql::CONFLICT_EXPRESSIONS.len()..]);
                keys.clear();
                expression_keys.retain(|i| crate::index_keys::index_key_list(tbl, i) == wanted);
            }
            Some(_) => expression_keys.clear(),
        }
        match target {
            None => {}
            Some(ConflictTarget::Constraint(name))
                if name.starts_with(nodus_sql::CONFLICT_EXPRESSIONS) => {}
            Some(ConflictTarget::Columns(cols)) => {
                let mut wanted = cols
                    .iter()
                    .map(|c| Self::column_position(tbl, c))
                    .collect::<Result<Vec<_>>>()?;
                wanted.sort_unstable();
                keys.retain(|(_, positions, _)| {
                    let mut p = positions.clone();
                    p.sort_unstable();
                    p == wanted
                });
            }
            Some(ConflictTarget::Constraint(name)) => keys.retain(|(n, _, _)| n == name),
        }
        if target.is_some() && keys.is_empty() && expression_keys.is_empty() {
            anyhow::bail!(
                "there is no unique or exclusion constraint matching the ON CONFLICT specification"
            );
        }
        for idx in expression_keys {
            if let Some((pk, existing)) = self
                .expression_key_matches(session, tbl, idx, row)?
                .into_iter()
                .next()
            {
                return Ok(Some((format!("{}:{pk}", tbl.id), existing)));
            }
        }
        let proposed: Vec<Option<Vec<Value>>> = keys
            .iter()
            .map(|(_, positions, nulls_equal)| {
                if *nulls_equal {
                    crate::constraints::key_tuple_including_nulls(row, positions)
                } else {
                    crate::constraints::key_tuple(row, positions)
                }
            })
            .collect();
        let key_of = |existing: &[Value], positions: &[usize], nulls_equal: bool| {
            if nulls_equal {
                crate::constraints::key_tuple_including_nulls(existing, positions)
            } else {
                crate::constraints::key_tuple(existing, positions)
            }
        };
        // Look each key up where that is exact; scan the table otherwise.
        let mut looked_up = true;
        for ((name, positions, nulls_equal), wanted) in keys.iter().zip(&proposed) {
            let index = tbl.indexes.iter().find(|i| i.name == *name);
            let index = index.filter(|i| i.index_type != nodus_catalog::IndexType::Primary);
            match self.key_candidates(session, tbl, positions, index, row)? {
                Some(found) => {
                    for (pk, existing) in found {
                        if let (Some(wanted), Some(have)) =
                            (wanted, key_of(&existing, positions, *nulls_equal))
                            && wanted.iter().zip(&have).all(|(a, b)| values_equal(a, b))
                        {
                            return Ok(Some((format!("{}:{pk}", tbl.id), existing)));
                        }
                    }
                }
                None => looked_up = false,
            }
        }
        if looked_up {
            // `ON CONFLICT DO NOTHING` without a target also skips a row
            // that clashes with a temporal key.
            if target.is_none()
                && let Some(found) = self.temporal_conflict_row(tbl, row, session)?
            {
                return Ok(Some(found));
            }
            return Ok(None);
        }
        for (key, existing) in self.scan_rows_keyed(tbl.id, session)? {
            for ((_, positions, nulls_equal), wanted) in keys.iter().zip(&proposed) {
                if let (Some(wanted), Some(have)) =
                    (wanted, key_of(&existing, positions, *nulls_equal))
                    && wanted.iter().zip(&have).all(|(a, b)| values_equal(a, b))
                {
                    return Ok(Some((key, existing)));
                }
            }
        }
        // `ON CONFLICT DO NOTHING` without a target also skips a row that
        // clashes with a temporal key, as PostgreSQL's does.
        if target.is_none()
            && let Some(found) = self.temporal_conflict_row(tbl, row, session)?
        {
            return Ok(Some(found));
        }
        Ok(None)
    }

    /// The stored row an `ON CONFLICT DO NOTHING` clashes with on a temporal
    /// key, if any.
    fn temporal_conflict_row(
        &self,
        tbl: &nodus_catalog::TableDescriptor,
        row: &[Value],
        session: &str,
    ) -> Result<Option<(String, Vec<Value>)>> {
        let mut keys: Vec<(Vec<usize>, usize, bool)> = Vec::new();
        if let Some(period) = tbl
            .indexes
            .iter()
            .find(|i| i.index_type == nodus_catalog::IndexType::Primary)
            .and_then(|i| Self::period_position(tbl, i))
        {
            keys.push((Self::pk_positions(tbl), period, false));
        }
        for index in tbl
            .indexes
            .iter()
            .filter(|i| i.unique && i.index_type != nodus_catalog::IndexType::Primary)
        {
            let Some(period) = Self::period_position(tbl, index) else {
                continue;
            };
            let positions: Vec<usize> = index
                .key_columns
                .iter()
                .filter_map(|key| {
                    tbl.columns
                        .iter()
                        .position(|column| column.id == key.column_id)
                })
                .collect();
            keys.push((positions, period, index.nulls_not_distinct));
        }
        if keys.is_empty() {
            return Ok(None);
        }
        for (key, existing) in self.scan_rows_keyed(tbl.id, session)? {
            for (positions, period, nulls_equal) in &keys {
                if crate::constraints::temporal_conflict(
                    tbl,
                    &existing,
                    row,
                    positions,
                    *period,
                    *nulls_equal,
                ) {
                    return Ok(Some((key, existing)));
                }
            }
        }
        Ok(None)
    }
}

/// The bare column names a generation expression reads.
pub(crate) fn generation_refs(expr: &ScalarExpr) -> Vec<String> {
    let mut names = Vec::new();
    crate::filter_eval::scalar_column_refs(expr, &mut names);
    names
        .into_iter()
        .map(|name| name.rsplit('.').next().unwrap_or(&name).to_string())
        .collect()
}

/// PostgreSQL's checks of a generation expression against the table's
/// columns, as `(name, is generated)` pairs: every column it reads must
/// exist, and must not itself be generated — a generated column cannot
/// reference another.
pub(crate) fn check_generation_refs(expr: &ScalarExpr, columns: &[(String, bool)]) -> Result<()> {
    for name in generation_refs(expr) {
        let Some((found, generated)) = columns
            .iter()
            .find(|(column, _)| column.eq_ignore_ascii_case(&name))
        else {
            anyhow::bail!("column \"{name}\" does not exist");
        };
        if *generated {
            anyhow::bail!(
                "{}",
                crate::error_fields::DbError::new(format!(
                    "cannot use generated column \"{found}\" in column generation expression"
                ))
                .detail("A generated column cannot reference another generated column.")
                .into_text()
            );
        }
    }
    Ok(())
}

/// Computes a row's virtual generated columns from its other columns. Every
/// read of a stored row runs this, which is what makes such a column
/// virtual: the stored value is only a cache (and what constraints saw).
pub(crate) fn compute_virtual_columns(
    row: &mut [Value],
    columns: &[nodus_catalog::ColumnDescriptor],
) {
    let names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    for (i, c) in columns.iter().enumerate() {
        if i < row.len()
            && let Some((expr, true)) = MemExecutor::generated_kind(c)
        {
            let value = eval_scalar_expr(&expr, row, &names);
            row[i] = crate::value::coerce_for_column(&value, &c.data_type);
        }
    }
}

/// The statement's row values mapped back onto the row's own table: columns
/// the statement's table does not have (after `ALTER TABLE ONLY parent DROP
/// COLUMN`) keep their stored values.
pub(crate) fn table_row(
    source: &nodus_catalog::TableDescriptor,
    statement: &nodus_catalog::TableDescriptor,
    stored: &[Value],
    updated: &[Value],
) -> Vec<Value> {
    source
        .columns
        .iter()
        .enumerate()
        .map(
            |(i, c)| match statement.columns.iter().position(|s| s.name == c.name) {
                Some(at) => updated.get(at).cloned().unwrap_or(Value::Null),
                None => stored.get(i).cloned().unwrap_or(Value::Null),
            },
        )
        .collect()
}

/// A row an inherited `UPDATE`/`DELETE` targets: the table that holds it,
/// its stored key and row, the row as the statement's columns see it, and it
/// joined with the statement's FROM rows.
struct TargetMatch {
    table: nodus_catalog::TableDescriptor,
    key: String,
    row: Vec<Value>,
    projected: Vec<Value>,
    joined: Vec<Value>,
}

#[cfg(test)]
mod rbac_security_fix_tests {
    use crate::{ExecutionContext, Executor, MemExecutor, Value};
    use nodus_catalog::{
        CatalogReader, CatalogWriter, CreateRoleRequest, GrantPrivilegeRequest, PrincipalId,
        PrincipalType, ResourceRef, RoleAttributes,
    };
    use std::sync::Arc;

    struct Env {
        exec: Arc<MemExecutor>,
        catalog: Arc<nodus_catalog::MemoryCatalog>,
        admin: ExecutionContext,
    }

    fn ctx_for(principal: PrincipalId) -> ExecutionContext {
        ExecutionContext {
            session_id: "test".to_string(),
            principal_id: principal,
            active_roles: Vec::new(),
            authz_catalog_version: 1,
            ..Default::default()
        }
    }

    impl Env {
        fn new() -> Self {
            let audit = Arc::new(nodus_audit::MemoryAuditSink::new());
            let (exec, catalog) = MemExecutor::shared(audit);
            let admin = catalog
                .create_role(CreateRoleRequest {
                    id: PrincipalId::new(),
                    name: "nodus".into(),
                    principal_type: PrincipalType::User,
                    database_id: None,
                    attributes: RoleAttributes {
                        superuser: true,
                        can_login: true,
                        ..Default::default()
                    },
                })
                .unwrap();
            catalog
                .grant_privilege(GrantPrivilegeRequest {
                    id: nodus_catalog::GrantId::new(),
                    principal_id: admin.id,
                    resource: ResourceRef::System,
                    privilege: "ALL".into(),
                    grantable: false,
                    grantor: None,
                })
                .unwrap();
            Self {
                exec,
                catalog,
                admin: ctx_for(admin.id),
            }
        }

        fn run(&self, ctx: &ExecutionContext, sql: &str) -> anyhow::Result<crate::QueryOutput> {
            let mut stmts = nodus_sql::parse_sql(sql)?;
            let plan = crate::plan_statement(&stmts.remove(0), &[])?;
            self.exec.execute_logical(ctx, plan)
        }

        fn user(&self, name: &str) -> ExecutionContext {
            let p = self
                .catalog
                .create_role(CreateRoleRequest {
                    id: PrincipalId::new(),
                    name: name.to_string(),
                    principal_type: PrincipalType::User,
                    database_id: None,
                    attributes: RoleAttributes {
                        can_login: true,
                        ..Default::default()
                    },
                })
                .unwrap();
            ctx_for(p.id)
        }

        fn grant(&self, ctx: &ExecutionContext, table: &str, privs: &str) {
            let desc = self.catalog.get_table("default", "public", table).unwrap();
            for priv_name in privs.split(',').map(str::trim) {
                self.catalog
                    .grant_privilege(GrantPrivilegeRequest {
                        id: nodus_catalog::GrantId::new(),
                        principal_id: ctx.principal_id,
                        resource: ResourceRef::Table(desc.id),
                        privilege: priv_name.to_string(),
                        grantable: false,
                        grantor: None,
                    })
                    .unwrap();
            }
        }

        fn assert_denied(&self, ctx: &ExecutionContext, sql: &str) {
            let err = self.run(ctx, sql).unwrap_err();
            let text = err.to_string();
            let code_42501 = crate::error_fields::error_fields(&text)
                .into_iter()
                .any(|(k, v)| k == "code" && v == "42501");
            assert!(
                code_42501
                    || crate::error_fields::error_message(&text).contains("permission denied"),
                "expected permission denied for `{sql}`, got: {text}"
            );
        }

        fn ints(&self, sql: &str) -> Vec<i64> {
            self.run(&self.admin, sql)
                .unwrap()
                .rows
                .into_iter()
                .map(|r| match r.values[0] {
                    Value::Int(v) => v,
                    ref other => panic!("expected int, got {other:?}"),
                })
                .collect()
        }
    }

    #[test]
    fn on_conflict_do_update_requires_update_privilege() {
        let env = Env::new();
        env.run(&env.admin, "CREATE TABLE ct (id int PRIMARY KEY, v int)")
            .unwrap();
        env.run(&env.admin, "INSERT INTO ct VALUES (1, 10)")
            .unwrap();

        let u = env.user("inserter_only");
        env.grant(&u, "ct", "INSERT");

        env.run(
            &u,
            "INSERT INTO ct (id, v) VALUES (1, 88) ON CONFLICT (id) DO NOTHING",
        )
        .unwrap();
        assert_eq!(env.ints("SELECT v FROM ct WHERE id = 1"), vec![10]);

        env.assert_denied(
            &u,
            "INSERT INTO ct (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        );
        assert_eq!(env.ints("SELECT v FROM ct WHERE id = 1"), vec![10]);

        env.grant(&u, "ct", "UPDATE");
        env.run(
            &u,
            "INSERT INTO ct (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        )
        .unwrap();
        assert_eq!(env.ints("SELECT v FROM ct WHERE id = 1"), vec![99]);
    }

    #[test]
    fn returning_requires_select_privilege_on_base_table() {
        let env = Env::new();
        env.run(&env.admin, "CREATE TABLE rt (id int PRIMARY KEY, v int)")
            .unwrap();
        env.run(&env.admin, "INSERT INTO rt VALUES (1, 10)")
            .unwrap();

        let u = env.user("writer_no_select");
        env.grant(&u, "rt", "INSERT, UPDATE, DELETE");

        env.run(&u, "INSERT INTO rt VALUES (2, 20)").unwrap();
        env.assert_denied(&u, "INSERT INTO rt VALUES (3, 30) RETURNING *");
        assert_eq!(env.ints("SELECT id FROM rt ORDER BY id"), vec![1, 2]);

        env.run(&u, "UPDATE rt SET v = 21 WHERE id = 2").unwrap();
        env.assert_denied(&u, "UPDATE rt SET v = 22 WHERE id = 2 RETURNING *");
        assert_eq!(env.ints("SELECT v FROM rt WHERE id = 2"), vec![21]);

        env.run(&u, "DELETE FROM rt WHERE id = 2").unwrap();
        env.assert_denied(&u, "DELETE FROM rt WHERE id = 1 RETURNING *");
        assert_eq!(env.ints("SELECT id FROM rt ORDER BY id"), vec![1]);

        env.grant(&u, "rt", "SELECT");
        assert_eq!(
            env.run(&u, "INSERT INTO rt VALUES (4, 40) RETURNING v")
                .unwrap()
                .rows
                .len(),
            1
        );
        assert_eq!(
            env.run(&u, "UPDATE rt SET v = 41 WHERE id = 4 RETURNING v")
                .unwrap()
                .rows
                .len(),
            1
        );
        assert_eq!(
            env.run(&u, "DELETE FROM rt WHERE id = 4 RETURNING v")
                .unwrap()
                .rows
                .len(),
            1
        );
    }

    #[test]
    fn merge_returning_requires_select_on_target() {
        let env = Env::new();
        env.run(&env.admin, "CREATE TABLE mt (id int PRIMARY KEY, v int)")
            .unwrap();
        env.run(&env.admin, "INSERT INTO mt VALUES (1, 10)")
            .unwrap();
        env.run(&env.admin, "CREATE TABLE ms (id int, v int)")
            .unwrap();
        env.run(&env.admin, "INSERT INTO ms VALUES (1, 50)")
            .unwrap();

        let u = env.user("merger");
        env.grant(&u, "ms", "SELECT");
        env.grant(&u, "mt", "UPDATE");

        env.run(
            &u,
            "MERGE INTO mt USING ms ON mt.id = ms.id WHEN MATCHED THEN UPDATE SET v = ms.v",
        )
        .unwrap();
        assert_eq!(env.ints("SELECT v FROM mt WHERE id = 1"), vec![50]);

        env.assert_denied(
            &u,
            "MERGE INTO mt USING ms ON mt.id = ms.id WHEN MATCHED THEN UPDATE SET v = ms.v RETURNING *",
        );

        env.grant(&u, "mt", "SELECT");
        let out = env
            .run(
                &u,
                "MERGE INTO mt USING ms ON mt.id = ms.id WHEN MATCHED THEN UPDATE SET v = ms.v RETURNING *",
            )
            .unwrap();
        assert_eq!(out.rows.len(), 1);
    }
}
