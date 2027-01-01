//! The SELECT executor: CTE materialization, base/virtual-table scan, joins,
//! WHERE filtering, GROUP BY aggregation, HAVING, projection, ORDER BY,
//! DISTINCT, and LIMIT/OFFSET.

use crate::aggregates::*;
use crate::*;
use anyhow::Result;
use nodus_catalog::{ColumnDescriptor, DescriptorState};
use nodus_temporal::UtcTimestamp;

/// The keys a hash join hashes: each side's key over its own row (a bare
/// column or a value computed per row), the conditions one side applies
/// alone, and the ones checked per matched pair.
struct HashJoinKeys {
    left_keys: Vec<crate::joins::HashKey>,
    right_keys: Vec<crate::joins::HashKey>,
    /// The condition's equalities, re-checked on each candidate pair so a
    /// hashed match means exactly what the condition says.
    pair_tests: Vec<FilterExpr>,
    left_filter: Option<FilterExpr>,
    right_filter: Option<FilterExpr>,
    join_filter: Option<FilterExpr>,
}

impl MemExecutor {
    /// A row's hash key over `keys`: the values' canonical text, joined;
    /// `None` when any is NULL (which never matches, as `=` never does).
    pub(crate) fn hash_key(
        &self,
        ctx: &ExecutionContext,
        row: &[Value],
        col_names: &[String],
        keys: &[crate::joins::HashKey],
    ) -> Option<String> {
        let mut key = String::new();
        for part in keys {
            let value = match part {
                crate::joins::HashKey::Column(name) => {
                    let position = crate::filter_eval::col_pos(col_names, name)?;
                    row.get(position)?.clone()
                }
                crate::joins::HashKey::Expr(expr) => self.eval_expr(ctx, expr, row, col_names),
            };
            if value == Value::Null {
                return None;
            }
            key.push_str(&render(&crate::value::key_form(&value)));
            key.push('\u{1}');
        }
        Some(key)
    }

    /// Whether every equality the hash matched on holds for a candidate
    /// pair, as the condition's own comparison does.
    pub(crate) fn pair_tests_hold(
        &self,
        ctx: &ExecutionContext,
        combined: &[Value],
        combined_cols: &[String],
        combined_desc: &[nodus_catalog::ColumnDescriptor],
        tests: &[FilterExpr],
    ) -> bool {
        tests.iter().all(|test| {
            self.eval_filter(ctx, combined, combined_cols, combined_desc, Some(test))
                .unwrap_or(false)
        })
    }
}

impl MemExecutor {
    /// Runs a `WITH RECURSIVE` CTE to a fixpoint: execute the seed once, then
    /// repeatedly run the recursive term against the previous step's rows (the
    /// working table, injected under the CTE name) until it yields nothing new.
    /// UNION dedups against everything accumulated; UNION ALL keeps all rows and
    /// relies on the term's own predicate to terminate.
    fn exec_recursive_cte(
        &self,
        ctx: &ExecutionContext,
        name: &str,
        all: bool,
        column_aliases: Vec<String>,
        seed: LogicalPlan,
        recursive_term: LogicalPlan,
    ) -> Result<QueryOutput> {
        let seed_out = self.execute_logical_inner(ctx, seed)?;
        // Output column names: explicit CTE aliases if given, else the seed's.
        let columns = if column_aliases.is_empty() {
            seed_out.columns.clone()
        } else {
            column_aliases
        };
        let types = seed_out.types.clone();

        const MAX_RECURSIVE_ROWS: usize = 10_000_000;
        let cancel_err = || {
            anyhow::Error::msg(
                crate::error_fields::DbError::new("canceling statement due to user request")
                    .code("57014")
                    .into_text(),
            )
        };
        let timeout_limit_us = session_env::setting("statement_timeout")
            .and_then(|t| crate::session_vars::duration_millis(&t))
            .filter(|ms| *ms > 0)
            .and_then(|ms| i64::try_from(ms).ok())
            .and_then(|ms| ms.checked_mul(1_000));
        let timeout_started = session_env::with(|e| e.map(|env| env.statement_micros))
            .unwrap_or_else(session_env::wall_micros);
        let check_runtime_limits = |check_timeout: bool| -> Result<()> {
            if ctx.cancellation.as_ref().is_some_and(|f| f()) {
                return Err(cancel_err());
            }
            if check_timeout
                && let Some(limit_us) = timeout_limit_us
                && session_env::wall_micros().saturating_sub(timeout_started) >= limit_us
            {
                return Err(anyhow::Error::msg(
                    crate::error_fields::DbError::new(
                        "canceling statement due to statement timeout",
                    )
                    .code("57014")
                    .into_text(),
                ));
            }
            Ok(())
        };

        let mut result: Vec<Vec<Value>> = seed_out.rows.into_iter().map(|r| r.values).collect();
        let mut working = result.clone();
        if result.len() > MAX_RECURSIVE_ROWS {
            return Err(anyhow::Error::msg(
                crate::error_fields::DbError::new("WITH RECURSIVE produced too many rows")
                    .code("54000")
                    .into_text(),
            ));
        }
        let mut guard = 0u32;
        while !working.is_empty() {
            check_runtime_limits(true)?;
            guard += 1;
            if guard > 10_000 {
                anyhow::bail!("WITH RECURSIVE did not terminate within 10000 iterations");
            }
            // The recursive term reads the working table under the CTE name,
            // wherever in the term it refers to it.
            let _working = crate::cte_scope::bind(
                name,
                QueryOutput {
                    columns: columns.clone(),
                    types: types.clone(),
                    rows: working
                        .iter()
                        .cloned()
                        .map(|values| Row { values })
                        .collect(),
                    tag: String::new(),
                },
            );
            let iter = self.execute_logical_inner(ctx, recursive_term.clone())?;

            let mut new_rows: Vec<Vec<Value>> = Vec::new();
            for (idx, r) in iter.rows.into_iter().enumerate() {
                if idx % 256 == 0 {
                    check_runtime_limits(true)?;
                }
                let vals = r.values;
                if all || (!result.contains(&vals) && !new_rows.contains(&vals)) {
                    new_rows.push(vals);
                }
            }
            if result.len().saturating_add(new_rows.len()) > MAX_RECURSIVE_ROWS {
                return Err(anyhow::Error::msg(
                    crate::error_fields::DbError::new("WITH RECURSIVE produced too many rows")
                        .code("54000")
                        .into_text(),
                ));
            }
            result.extend(new_rows.iter().cloned());
            working = new_rows;
        }

        Ok(QueryOutput {
            columns,
            types,
            rows: result.into_iter().map(|values| Row { values }).collect(),
            tag: String::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    /// Computes each CTE and makes it visible to the rest of the statement,
    /// including later CTEs and nested subqueries, until the guards drop.
    pub(crate) fn bind_ctes(
        &self,
        ctx: &ExecutionContext,
        ctes: Vec<(String, Box<LogicalPlan>)>,
    ) -> Result<Vec<crate::cte_scope::ScopeGuard>> {
        let mut bindings = Vec::with_capacity(ctes.len());
        for (name, cte_plan) in ctes {
            let out = match *cte_plan {
                LogicalPlan::RecursiveCte {
                    all,
                    column_aliases,
                    seed,
                    recursive_term,
                } => self.exec_recursive_cte(
                    ctx,
                    &name,
                    all,
                    column_aliases,
                    *seed,
                    *recursive_term,
                )?,
                other => self.execute_logical_inner(ctx, other)?,
            };
            bindings.push(crate::cte_scope::bind(&name, out));
        }
        Ok(bindings)
    }

    /// The keys a hash join hashes, when the join's condition has
    /// equalities between its sides and the session allows one. `None`
    /// falls back to the nested loop.
    fn hash_join_keys(
        &self,
        join: &Join,
        named_eq_pairs: &Option<Vec<(String, usize, usize)>>,
        left_names: &[String],
        right_names: &[String],
    ) -> Result<Option<HashJoinKeys>> {
        self.join_keys(
            join,
            named_eq_pairs,
            left_names,
            right_names,
            "enable_hashjoin",
        )
    }

    /// The keys a merge join sorts by: the same equalities a hash join
    /// hashes, when the session allows a merge. `None` falls back to the
    /// nested loop.
    fn merge_join_keys(
        &self,
        join: &Join,
        named_eq_pairs: &Option<Vec<(String, usize, usize)>>,
        left_names: &[String],
        right_names: &[String],
    ) -> Result<Option<HashJoinKeys>> {
        self.join_keys(
            join,
            named_eq_pairs,
            left_names,
            right_names,
            "enable_mergejoin",
        )
    }

    /// The equalities between the sides, as the keys of a hash or merge
    /// join, when the session's setting allows that method.
    fn join_keys(
        &self,
        join: &Join,
        named_eq_pairs: &Option<Vec<(String, usize, usize)>>,
        left_names: &[String],
        right_names: &[String],
        setting: &str,
    ) -> Result<Option<HashJoinKeys>> {
        if crate::session_env::setting(setting).as_deref() == Some("off") {
            return Ok(None);
        }
        // A `USING` / `NATURAL` join hashes its named columns.
        if let Some(pairs) = named_eq_pairs
            && !pairs.is_empty()
        {
            return Ok(Some(HashJoinKeys {
                left_keys: pairs
                    .iter()
                    .map(|(_, l, _)| crate::joins::HashKey::Column(left_names[*l].clone()))
                    .collect(),
                right_keys: pairs
                    .iter()
                    .map(|(_, _, r)| {
                        crate::joins::HashKey::Column(
                            right_names[r.saturating_sub(left_names.len())].clone(),
                        )
                    })
                    .collect(),
                pair_tests: pairs
                    .iter()
                    .map(|(_, l, r)| {
                        FilterExpr::Predicate(crate::plan_types::Predicate {
                            left: left_names[*l].clone(),
                            op: crate::plan_types::CompareOp::Eq,
                            right: crate::plan_types::Operand::Ident(
                                right_names[r.saturating_sub(left_names.len())].clone(),
                            ),
                        })
                    })
                    .collect(),
                left_filter: None,
                right_filter: None,
                join_filter: None,
            }));
        }
        let qualifiers = |names: &[String]| -> Vec<String> {
            let mut out: Vec<String> = Vec::new();
            for name in names {
                if let Some((qualifier, _)) = name.rsplit_once('.')
                    && !out.iter().any(|q| q == qualifier)
                {
                    out.push(qualifier.to_string());
                }
            }
            out
        };
        let left_prefixes = qualifiers(left_names);
        let right_prefixes = qualifiers(right_names);
        let left_refs: Vec<&str> = left_prefixes.iter().map(String::as_str).collect();
        let right_refs: Vec<&str> = right_prefixes.iter().map(String::as_str).collect();
        let Some(plan) = crate::joins::hash_plan(join.condition.as_ref(), &left_refs, &right_refs)
        else {
            return Ok(None);
        };
        Ok(Some(HashJoinKeys {
            left_keys: plan.hash_pairs.iter().map(|(l, _)| l.clone()).collect(),
            right_keys: plan.hash_pairs.iter().map(|(_, r)| r.clone()).collect(),
            pair_tests: plan.pair_tests.clone(),
            left_filter: plan.left_filter(),
            right_filter: plan.right_filter(),
            join_filter: plan.join_filter(),
        }))
    }

    /// The leading column a filter bounds, with its bounds: the first
    /// indexed column a `<`, `<=`, `>` or `>=` predicate (a `BETWEEN` is
    /// their conjunction) reaches.
    pub(crate) fn leading_range(
        filter: &FilterExpr,
        tbl: &nodus_catalog::TableDescriptor,
    ) -> Option<(String, crate::index_keys::RangeBounds)> {
        for idx in &tbl.indexes {
            let Some(key) = idx.key_columns.first() else {
                continue;
            };
            if crate::index_keys::is_expression_key(key) {
                continue;
            }
            let Some(column) = tbl.columns.iter().find(|c| c.id == key.column_id) else {
                continue;
            };
            if let Some(bounds) = crate::index_keys::range_bounds(filter, &column.name) {
                return Some((column.name.clone(), bounds));
            }
        }
        None
    }

    /// The joined rows of the relations a data-modifying statement reads
    /// (planned as a `SELECT *` over them), under their qualified names.
    pub(crate) fn relation_rows(
        &self,
        ctx: &ExecutionContext,
        plan: LogicalPlan,
    ) -> Result<QueryOutput> {
        let LogicalPlan::Select {
            ctes,
            table_name,
            table_alias,
            joins,
            filter,
            sample,
            only,
            ..
        } = plan
        else {
            anyhow::bail!("unsupported relation");
        };
        self.exec_select(
            ctx,
            ctes,
            table_name,
            table_alias,
            joins,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            filter,
            None,
            None,
            Vec::new(),
            None,
            None,
            false,
            Vec::new(),
            true,
            sample,
            only,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keep the existing SQL execution interface"
    )]
    pub(crate) fn exec_select(
        &self,
        ctx: &ExecutionContext,
        ctes: Vec<(String, Box<LogicalPlan>)>,
        table_name: String,
        table_alias: Option<String>,
        joins: Vec<Join>,
        projection: Vec<ProjectionItem>,
        group_by: Vec<String>,
        group_exprs: Vec<(String, ScalarExpr)>,
        filter: Option<FilterExpr>,
        having: Option<FilterExpr>,
        grouping_sets: Option<Vec<Vec<String>>>,
        sort: Vec<SortKey>,
        limit: Option<usize>,
        offset: Option<usize>,
        distinct: bool,
        distinct_on: Vec<SortTarget>,
        raw: bool,
        sample: Option<crate::SampleSpec>,
        only: bool,
    ) -> Result<QueryOutput> {
        // The keys each output row is sorted by, then deduplicated on.
        let key_targets: Vec<SortTarget> = sort
            .iter()
            .map(|k| k.target.clone())
            .chain(distinct_on.iter().cloned())
            .collect();
        if table_name.eq_ignore_ascii_case("pg_stat_ssl") {
            return Ok(QueryOutput {
                columns: vec!["ssl".to_string()],
                types: vec!["BOOL".to_string()],
                rows: vec![Row {
                    values: vec![Value::Bool(false)],
                }],
                tag: "SELECT 1".into(),
            });
        }

        // Relations that are a function returning a single value a row: a
        // reference to such a relation's row is that value.
        let scalar_relations: Vec<String> = ctes
            .iter()
            .filter_map(|(name, plan)| match &**plan {
                LogicalPlan::TableFunction(spec) if spec.returns_scalar() => Some(name.clone()),
                _ => None,
            })
            .chain(joins.iter().filter_map(|join| {
                let spec = join
                    .table_fn
                    .as_ref()
                    .filter(|spec| spec.returns_scalar())?;
                Some(spec.alias.clone().unwrap_or_else(|| spec.name.clone()))
            }))
            .collect();
        let _cte_bindings = self.bind_ctes(ctx, ctes)?;

        // LIMIT/OFFSET push-down: when the pipeline is a plain row-by-row scan of
        // a single base table — no join, grouping, ordering, DISTINCT, HAVING,
        // WHERE, or aggregate/window projection — the result is just the first
        // `offset + limit` rows in scan order, so we can stop scanning there
        // instead of materializing the whole table. Any of those operators needs
        // the full input, so they disable the push-down.
        let scan_cap: Option<usize> = match limit {
            Some(lim)
                if joins.is_empty()
                    && group_by.is_empty()
                    && key_targets.is_empty()
                    && having.is_none()
                    && filter.is_none()
                    && !distinct
                    && projection.iter().all(|p| match p {
                        ProjectionItem::Aggregate(..) | ProjectionItem::WindowFunction { .. } => {
                            false
                        }
                        ProjectionItem::Expr { expr, .. } => !scalar_has_aggregate(expr),
                        _ => true,
                    }) =>
            {
                Some(offset.unwrap_or(0).saturating_add(lim))
            }
            _ => None,
        };

        // Whether any FROM/join table is a virtual/catalog table. Column-name
        // validation is skipped for those, since driver introspection relies on
        // leniently selecting catalog columns that may not all be materialized.
        let mut query_has_virtual = false;
        // The hidden `tableoid` columns' positions, which `*` does not show.
        let mut hidden: Vec<usize> = Vec::new();
        // The relation this statement scans, for `EXPLAIN ANALYZE`'s counts.
        let mut scanned_table: Option<nodus_catalog::TableId> = None;
        let (tbl_cols, mut col_names, stored_rows) = if let Some(cte_out) =
            crate::cte_scope::lookup(&table_name)
        {
            if sample.is_some() {
                anyhow::bail!(crate::tablesample::relation_error());
            }
            let mut cols = Vec::new();
            for (i, c) in cte_out.columns.iter().enumerate() {
                let ty = cte_out
                    .types
                    .get(i)
                    .unwrap_or(&"VARCHAR".to_string())
                    .clone();
                cols.push(ColumnDescriptor {
                    id: nodus_catalog::ColumnId::new(),
                    name: c.clone(),
                    version: 1,
                    created_at: UtcTimestamp::now(),
                    updated_at: UtcTimestamp::now(),
                    state: nodus_catalog::DescriptorState::Public,
                    data_type: ty,
                    nullable: true,
                    default_expr: None,
                    comment: None,
                    statistics_target: -1,
                });
            }
            let prefix = table_alias.as_deref().unwrap_or(&table_name);
            let col_names = cols
                .iter()
                .map(|c| format!("{}.{}", prefix, c.name))
                .collect();
            (
                cols,
                col_names,
                Some(cte_out.rows.iter().map(|r| r.values.clone()).collect()),
            )
        } else {
            let (db_name, schema_name, table_only) = parse_object_name(&table_name)?;
            let schema_name = if schema_name.eq_ignore_ascii_case("public")
                && Self::is_pg_catalog_virtual_table_name(table_only)
            {
                "pg_catalog"
            } else {
                schema_name
            };
            let (tbl_cols, col_names, rows) = if Self::is_virtual_schema(schema_name) {
                query_has_virtual = true;
                let (cols, rows) =
                    self.get_virtual_table(db_name, schema_name, table_only, &ctx.session_id)?;
                let rows = match &sample {
                    Some(spec) => self.sampled_rows(ctx, spec, rows)?,
                    None => rows,
                };
                let prefix = table_alias.as_deref().unwrap_or(&table_name);
                let mut cols = cols;
                let mut col_names: Vec<String> = cols
                    .iter()
                    .map(|c| format!("{}.{}", prefix, c.name))
                    .collect();
                let tableoid = Self::table_oid(db_name, schema_name, table_only);
                hidden.push(col_names.len());
                cols.push(tableoid_column());
                col_names.push(format!("{prefix}.tableoid"));
                let mut rows = rows;
                for row in &mut rows {
                    row.push(Value::Int(tableoid));
                }
                (cols, col_names, rows)
            } else {
                let tbl = self
                    .catalog_reader
                    .get_table(db_name, schema_name, table_only)?;
                self.authorize(ctx, Action::Select, ResourceRef::Table(tbl.id))?;
                scanned_table = Some(tbl.id);
                // A table's scan reads its descendants too, unless `ONLY`.
                let descendants = if only {
                    Vec::new()
                } else {
                    self.descendants(db_name, tbl.id)?
                };

                let prefix = table_alias.as_deref().unwrap_or(&table_name);
                let col_names: Vec<String> = tbl
                    .columns
                    .iter()
                    .map(|c| format!("{}.{}", prefix, c.name))
                    .collect();

                // LIMIT 0 never pulls from the base relation. Describe probes
                // use it to obtain the result schema without a storage scan.
                let mut rows = (limit == Some(0)).then_some(Vec::new());
                // The index that supplied the rows, for the scan's
                // statistics (`pg_stat_user_tables`/`_indexes`).
                let mut scanned_index: Option<nodus_catalog::IndexId> = None;
                // The columns the statement reads: a covering index is
                // preferred when one serves them all.
                let needed_columns = crate::index_keys::index_only_needed(
                    &projection,
                    filter.as_ref(),
                )
                .map(|needed| {
                    // Grouped output reads its grouping columns — an
                    // expression grouping reads the columns it names — and
                    // `HAVING` names too.
                    let mut extra: Vec<String> = Vec::new();
                    for name in &group_by {
                        match group_exprs.iter().find(|(n, _)| n == name) {
                            Some((_, expr)) => {
                                let mut refs = Vec::new();
                                crate::filter_eval::scalar_column_refs(expr, &mut refs);
                                extra.extend(refs.into_iter().map(|name| {
                                    name.rsplit('.').next().unwrap_or(&name).to_string()
                                }));
                            }
                            None => extra.push(name.rsplit('.').next().unwrap_or(name).to_string()),
                        }
                    }
                    if let Some(having) = having.as_ref() {
                        let mut refs = Vec::new();
                        crate::filter_eval::filter_column_refs(having, &mut refs);
                        extra.extend(
                            refs.into_iter()
                                .map(|name| name.rsplit('.').next().unwrap_or(&name).to_string()),
                        );
                    }
                    extra.extend(
                        crate::index_keys::sort_columns(&sort, &projection).unwrap_or_default(),
                    );
                    crate::index_keys::add_needed(needed, &extra)
                });
                // A query whose columns the index covers reads them from the
                // index alone; a simple shape keeps that safe (nothing later
                // reads an uncovered column — `DISTINCT` and `GROUP BY` read
                // exactly what they are given above).
                let index_only =
                    if joins.is_empty() && distinct_on.is_empty() && grouping_sets.is_none() {
                        needed_columns.clone()
                    } else {
                        None
                    };
                // Equality on an indexed column uses the index. The session's
                // uncommitted overlay is merged into the result, so the index is
                // usable inside a transaction rather than forcing a full scan.
                if rows.is_none()
                    && sample.is_none()
                    && descendants.is_empty()
                    && let Some((col, right)) = tbl.indexes.iter().find_map(|idx| {
                        let key = idx.key_columns.first()?;
                        if crate::index_keys::is_expression_key(key) {
                            return None;
                        }
                        let column = tbl.columns.iter().find(|c| c.id == key.column_id)?;
                        let operand =
                            crate::index_keys::equality_operand(filter.as_ref()?, &column.name)?;
                        Some((column.clone(), operand.clone()))
                    })
                {
                    let col_pos = tbl.columns.iter().position(|c| c.id == col.id);
                    for idx in crate::index_keys::equality_index(
                        &tbl,
                        &tbl.indexes,
                        col.id,
                        needed_columns.as_ref(),
                    )
                    .into_iter()
                    {
                        let val = self.eval_operand(&[], &[], &[], &right, &col.data_type);
                        if idx.index_type == nodus_catalog::IndexType::Primary
                            && col_pos.is_some_and(|position| {
                                Self::pk_positions_declared(&tbl) == vec![position]
                            })
                            && !Self::uses_synthetic_rowid(&tbl)
                            && matches!(val, Value::Int(_) | Value::Text(_) | Value::Bool(_))
                        {
                            let pk = Self::row_pk(&[0], std::slice::from_ref(&val));
                            let indexed_rows = self
                                .get_row(tbl.id, &pk, &ctx.session_id)?
                                .map(|row| vec![(pk, row)])
                                .unwrap_or_default();
                            scanned_index = Some(idx.id);
                            rows = Some(self.merge_overlay_eq(
                                indexed_rows,
                                tbl.id,
                                col_pos,
                                &val,
                                &ctx.session_id,
                            ));
                            break;
                        }
                        let only = index_only
                            .as_ref()
                            .is_some_and(|needed| {
                                crate::index_keys::needed_covered(&tbl, idx, needed)
                            })
                            .then(|| {
                                self.index_only_scan(idx.id, &val, &tbl, idx, &ctx.session_id)
                                    .ok()
                            })
                            .flatten();
                        // An equality whose key prefix holds much of the
                        // table reads the heap through a bitmap, as
                        // PostgreSQL plans it. A single-column unique key has
                        // at most one match, so costing a bitmap must not
                        // scan the whole table before the point lookup.
                        let hex = crate::index_keys::key_component(&val, &col.data_type);
                        let bitmap = hex.as_deref().is_some_and(|hex| {
                            if idx.unique && idx.key_columns.len() == 1 {
                                return false;
                            }
                            let table_rows = self
                                .scan_rows(tbl.id, &ctx.session_id)
                                .map(|rows| rows.len() as f64)
                                .unwrap_or(0.0);
                            let entries =
                                self.index_prefix_count(idx.id, hex, None, &ctx.session_id);
                            crate::index_keys::bitmap_scan_is_wider(table_rows, entries)
                        });
                        let indexed = match hex.as_deref().filter(|_| bitmap) {
                            Some(hex) => self
                                .bitmap_heap_scan(idx.id, hex, None, tbl.id, &ctx.session_id)
                                .ok(),
                            None => only.or_else(|| {
                                let (data_type, ordered) = Self::index_entry_encoding(&tbl, idx);
                                self.index_scan(
                                    idx.id,
                                    &val,
                                    tbl.id,
                                    &data_type,
                                    ordered,
                                    &ctx.session_id,
                                )
                                .ok()
                            }),
                        };
                        if let Some(indexed_rows) = indexed {
                            scanned_index = Some(idx.id);
                            rows = Some(self.merge_overlay_eq(
                                indexed_rows,
                                tbl.id,
                                col_pos,
                                &val,
                                &ctx.session_id,
                            ));
                            break;
                        }
                    }
                }
                // A version-3 index folds conjuncts on trailing key
                // columns into the scan too: the leading equalities bound
                // the key prefix, then a range on the next column.
                let composite = if rows.is_none()
                    && sample.is_none()
                    && joins.is_empty()
                    && descendants.is_empty()
                {
                    crate::index_keys::composite_index(
                        &tbl,
                        &tbl.indexes,
                        filter.as_ref(),
                        index_only.as_ref(),
                    )
                    .and_then(|(idx, conds)| {
                        let mut values = Vec::new();
                        let mut prefix = String::new();
                        for (name, operand) in &conds.equalities {
                            let data_type = tbl
                                .columns
                                .iter()
                                .find(|c| c.name == *name)?
                                .data_type
                                .clone();
                            let value = self.eval_operand(&[], &[], &[], operand, &data_type);
                            if !prefix.is_empty() {
                                prefix.push('!');
                            }
                            prefix.push_str(&crate::index_keys::key_component(&value, &data_type)?);
                            values.push(value);
                        }
                        let bounds = conds.range.as_ref().and_then(|(name, lower, upper)| {
                            let data_type = tbl
                                .columns
                                .iter()
                                .find(|c| c.name == *name)?
                                .data_type
                                .clone();
                            Some((data_type, lower.clone(), upper.clone()))
                        });
                        Some((idx, conds, values, prefix, bounds))
                    })
                } else {
                    None
                };
                if let Some((idx, conds, values, prefix, bounds)) = composite {
                    let bounds = bounds
                        .as_ref()
                        .map(|(ty, lower, upper)| (ty.as_str(), lower.as_ref(), upper.as_ref()));
                    let only = index_only
                        .as_ref()
                        .is_some_and(|needed| crate::index_keys::needed_covered(&tbl, idx, needed))
                        .then(|| {
                            self.index_only_prefix_scan(
                                idx.id,
                                &prefix,
                                bounds,
                                &tbl,
                                idx,
                                &ctx.session_id,
                            )
                            .ok()
                        })
                        .flatten();
                    // A range across much of the table reads through a
                    // bitmap, as PostgreSQL plans it.
                    let table_rows = self
                        .scan_rows(tbl.id, &ctx.session_id)
                        .map(|rows| rows.len() as f64)
                        .unwrap_or(0.0);
                    let entries = self.index_prefix_count(idx.id, &prefix, bounds, &ctx.session_id);
                    let bitmap = crate::index_keys::bitmap_scan_is_wider(table_rows, entries);
                    let indexed_rows = if bitmap {
                        self.bitmap_heap_scan(idx.id, &prefix, bounds, tbl.id, &ctx.session_id)
                    } else {
                        match only {
                            Some(rows) => Ok(rows),
                            None => self.index_prefix_scan(
                                idx.id,
                                &prefix,
                                bounds,
                                tbl.id,
                                &ctx.session_id,
                            ),
                        }
                    };
                    if let Ok(indexed_rows) = indexed_rows {
                        scanned_index = Some(idx.id);
                        rows = Some(self.merge_overlay_by(
                            indexed_rows,
                            tbl.id,
                            &ctx.session_id,
                            |row| crate::index_keys::index_conds_match(&tbl, &conds, &values, row),
                        ));
                    }
                }
                // An inequality on an indexed leading column reads the
                // index's key order. PostgreSQL's planner costs this; ours
                // has no statistics, so it takes the index when the session
                // asks for index scans (`SET enable_seqscan = off`).
                if rows.is_none()
                    && sample.is_none()
                    && joins.is_empty()
                    && descendants.is_empty()
                    && crate::session_env::setting("enable_seqscan").as_deref() == Some("off")
                    && let Some(filter) = filter.as_ref()
                    && let Some((col_name, (lower, upper))) = Self::leading_range(filter, &tbl)
                    && let Some(col) = tbl.columns.iter().find(|c| c.name == col_name)
                    && let Some(idx) = crate::index_keys::equality_index(
                        &tbl,
                        &tbl.indexes,
                        col.id,
                        needed_columns.as_ref(),
                    )
                    .filter(|i| Self::index_entry_encoding(&tbl, i).1)
                {
                    let col_pos = tbl.columns.iter().position(|c| c.id == col.id);
                    // The rows come from the index alone when it covers
                    // every column the statement reads.
                    let only = index_only
                        .as_ref()
                        .is_some_and(|needed| crate::index_keys::needed_covered(&tbl, idx, needed))
                        .then(|| {
                            self.index_only_range_scan(
                                idx.id,
                                lower.as_ref(),
                                upper.as_ref(),
                                &tbl,
                                idx,
                                &ctx.session_id,
                            )
                            .ok()
                        })
                        .flatten();
                    let bounds = Some((col.data_type.as_str(), lower.as_ref(), upper.as_ref()));
                    let table_rows = self
                        .scan_rows(tbl.id, &ctx.session_id)
                        .map(|rows| rows.len() as f64)
                        .unwrap_or(0.0);
                    let entries = self.index_prefix_count(idx.id, "", bounds, &ctx.session_id);
                    let bitmap = crate::index_keys::bitmap_scan_is_wider(table_rows, entries);
                    let indexed_rows = if bitmap {
                        self.bitmap_heap_scan(idx.id, "", bounds, tbl.id, &ctx.session_id)
                    } else {
                        match only {
                            Some(rows) => Ok(rows),
                            None => self.index_range_scan(
                                idx.id,
                                lower.as_ref(),
                                upper.as_ref(),
                                tbl.id,
                                &col.data_type,
                                &ctx.session_id,
                            ),
                        }
                    };
                    if let Ok(indexed_rows) = indexed_rows {
                        scanned_index = Some(idx.id);
                        rows = Some(self.merge_overlay_range(
                            indexed_rows,
                            tbl.id,
                            col_pos,
                            lower.as_ref(),
                            upper.as_ref(),
                            &ctx.session_id,
                        ));
                    }
                }
                // With index scans asked for, an `ORDER BY` — or the
                // innermost window's ordering — on an index's leading
                // column reads the index in its own order — forward for
                // ascending, backward for descending — as PostgreSQL plans
                // it, with no `WHERE` needed.
                if rows.is_none()
                    && sample.is_none()
                    && joins.is_empty()
                    && descendants.is_empty()
                    && crate::session_env::setting("enable_seqscan").as_deref() == Some("off")
                    && let Some((name, _backwards)) = crate::explain::ordering_index_column(
                        &sort,
                        &projection,
                        &group_by,
                        &group_exprs,
                    )
                    && let Some(col) = tbl.columns.iter().find(|c| {
                        c.name
                            .eq_ignore_ascii_case(name.rsplit('.').next().unwrap_or(&name))
                    })
                    && let Some(idx) = tbl.indexes.iter().find(|idx| {
                        let Some(key) = idx.key_columns.first() else {
                            return false;
                        };
                        !crate::index_keys::is_expression_key(key)
                            && key.column_id == col.id
                            && Self::index_entry_encoding(&tbl, idx).1
                    })
                {
                    // The rows come from the index alone when it covers
                    // every column the statement reads.
                    let only = index_only
                        .as_ref()
                        .is_some_and(|needed| crate::index_keys::needed_covered(&tbl, idx, needed))
                        .then(|| {
                            self.index_only_range_scan(
                                idx.id,
                                None,
                                None,
                                &tbl,
                                idx,
                                &ctx.session_id,
                            )
                            .ok()
                        })
                        .flatten();
                    let indexed = only.or_else(|| {
                        self.index_range_scan(
                            idx.id,
                            None,
                            None,
                            tbl.id,
                            &col.data_type,
                            &ctx.session_id,
                        )
                        .ok()
                    });
                    if let Some(indexed) = indexed {
                        rows =
                            Some(self.merge_overlay_by(indexed, tbl.id, &ctx.session_id, |_| true));
                    }
                }
                // With index scans asked for, a covering index serves the
                // whole scan when nothing orders or filters it, as
                // PostgreSQL plans a bare count.
                if rows.is_none()
                    && sample.is_none()
                    && joins.is_empty()
                    && descendants.is_empty()
                    && crate::session_env::setting("enable_seqscan").as_deref() == Some("off")
                    && let Some(idx) = tbl.indexes.iter().find(|idx| {
                        let Some(key) = idx.key_columns.first() else {
                            return false;
                        };
                        !crate::index_keys::is_expression_key(key)
                            && Self::index_entry_encoding(&tbl, idx).1
                            && index_only.as_ref().is_some_and(|needed| {
                                crate::index_keys::needed_covered(&tbl, idx, needed)
                            })
                    })
                {
                    if let Ok(indexed) =
                        self.index_only_range_scan(idx.id, None, None, &tbl, idx, &ctx.session_id)
                    {
                        rows =
                            Some(self.merge_overlay_by(indexed, tbl.id, &ctx.session_id, |_| true));
                    }
                }
                // A query of nothing but `min`/`max` over indexed columns
                // reads the ends of their indexes and aggregates over what
                // it finds, as PostgreSQL plans it.
                if rows.is_none()
                    && sample.is_none()
                    && joins.is_empty()
                    && descendants.is_empty()
                    && filter.is_none()
                    && group_by.is_empty()
                    && let Some(minmax) = crate::index_keys::minmax_indexes(&tbl, &projection)
                {
                    let mut candidates: Vec<(String, Vec<Value>)> = Vec::new();
                    for (backwards, column, index_id, _) in &minmax {
                        scanned_index = Some(*index_id);
                        let data_type = tbl
                            .columns
                            .iter()
                            .find(|c| c.name == *column)
                            .map(|c| c.data_type.clone())
                            .unwrap_or_default();
                        if let Ok(end) = self.index_end_rows(
                            *index_id,
                            tbl.id,
                            &data_type,
                            !backwards,
                            &ctx.session_id,
                        ) {
                            candidates.extend(end);
                        }
                    }
                    candidates.sort_by(|a, b| a.0.cmp(&b.0));
                    candidates.dedup_by(|a, b| a.0 == b.0);
                    rows =
                        Some(self.merge_overlay_by(candidates, tbl.id, &ctx.session_id, |_| true));
                }
                let rows = match rows {
                    Some(r) => r,
                    None => {
                        if let Some(vq) = &tbl.view_query {
                            let plan: LogicalPlan = serde_json::from_str(vq)?;
                            let out = crate::cte_scope::isolated(|| {
                                self.execute_logical_inner(ctx, plan)
                            })?;
                            out.rows.iter().map(|r| r.values.clone()).collect()
                        } else if let Some(cap) = scan_cap {
                            // Bounded prefix scan; falls back to a full scan if the
                            // session has pending overlay rows for this table.
                            match self.scan_rows_capped(tbl.id, &ctx.session_id, cap)? {
                                Some(rows) => rows,
                                None => self.scan_rows(tbl.id, &ctx.session_id)?,
                            }
                        } else {
                            self.scan_rows(tbl.id, &ctx.session_id)?
                        }
                    }
                };
                // The descendants' rows join the table's, and the sample
                // applies to the whole scan.
                let rows = if descendants.is_empty() || limit == Some(0) {
                    rows
                } else {
                    self.inherited_rows(ctx, &tbl)?
                };
                let mut rows = match &sample {
                    Some(spec) => {
                        if tbl.view_query.is_some() {
                            anyhow::bail!(crate::tablesample::relation_error());
                        }
                        self.sampled_rows(ctx, spec, rows)?
                    }
                    None => rows,
                };
                // The rows this scan reads, for `EXPLAIN ANALYZE`.
                crate::explain::record_scan(tbl.id, rows.len());
                // And the scan's statistics: an index scan's counters when an
                // index supplied the rows, a sequential scan's otherwise.
                self.stats.scanned(tbl.id, scanned_index, rows.len());
                let mut cols = tbl.columns.clone();
                let mut col_names = col_names;
                if tbl.view_query.is_none() {
                    // Every row carries the table it came from as `tableoid`;
                    // a descendant's rows were tagged by `inherited_rows`.
                    if descendants.is_empty() {
                        let tableoid = Self::table_oid(db_name, schema_name, &tbl.name);
                        for row in &mut rows {
                            row.push(Value::Int(tableoid));
                        }
                    }
                    hidden.push(col_names.len());
                    cols.push(tableoid_column());
                    col_names.push(format!("{prefix}.tableoid"));
                }
                (cols, col_names, rows)
            };
            (tbl_cols, col_names, Some(rows))
        };

        let mut joined_columns = tbl_cols;
        let mut stored_rows = stored_rows.unwrap();

        // A `WHERE` conjunct one relation alone decides is applied at that
        // relation's scan, as PostgreSQL plans it; a null-rejecting conjunct
        // on the null side of an outer join first turns it into an inner
        // join. The join types are the reduced ones from here on.
        let inputs: Vec<Vec<String>> = std::iter::once(crate::joins::qualifiers(&col_names))
            .chain(joins.iter().map(|join| {
                vec![
                    join.table_alias
                        .clone()
                        .unwrap_or_else(|| join.table_name.clone()),
                ]
            }))
            .collect();
        let pushable: Vec<bool> = std::iter::once(true)
            .chain(joins.iter().map(|join| {
                join.semi_subquery.is_none() && join.lateral.is_none() && join.table_fn.is_none()
            }))
            .collect();
        let pushed = crate::joins::pushed_filter(
            filter.as_ref(),
            &inputs,
            &pushable,
            &joins
                .iter()
                .map(|join| join.join_type.clone())
                .collect::<Vec<_>>(),
        );
        let reduced: Option<Vec<Join>> = pushed
            .join_types
            .iter()
            .zip(joins.iter())
            .any(|(join_type, join)| *join_type != join.join_type)
            .then(|| {
                joins
                    .iter()
                    .cloned()
                    .zip(pushed.join_types.iter())
                    .map(|(mut join, join_type)| {
                        join.join_type = join_type.clone();
                        join
                    })
                    .collect()
            });
        let joins: &[Join] = reduced.as_deref().unwrap_or(&joins);
        if let Some(head_filter) = &pushed.inputs[0] {
            // The conjuncts are typed by the relations they read, so each
            // part is lowered where its columns are known.
            let column_type = |name: &str| {
                crate::filter_eval::col_pos(&col_names, name)
                    .and_then(|i| joined_columns.get(i))
                    .map(|c| c.data_type.clone())
            };
            let head_filter =
                crate::result_types::check_filter_integer_ranges(head_filter, &column_type);
            stored_rows.retain(|row| {
                self.eval_filter(ctx, row, &col_names, &joined_columns, Some(&head_filter))
                    .unwrap_or(false)
            });
        }

        // The columns `*` stands for, as positions in the row: each relation's
        // in turn, except that a join's USING (or NATURAL) columns come first,
        // once, in place of the columns they merge.
        let mut star: Vec<usize> = (0..col_names.len()).collect();
        star.retain(|i| !hidden.contains(i));
        for (join_index, join) in joins.iter().enumerate() {
            let left_width = col_names.len();
            // The `WHERE` conjuncts this member's scan alone decides.
            let member_filter = pushed.inputs.get(join_index + 1).and_then(Option::as_ref);
            // A semi/anti join (from `[NOT] EXISTS` / `IN`) runs its
            // subquery once, hashed or scanned per left row, and adds no
            // columns: the left row is kept (semi) or kept only when
            // nothing matched (anti).
            if let Some(plan) = &join.semi_subquery {
                let out = self.execute_logical_inner(ctx, (**plan).clone())?;
                let inner_names: Vec<String> = out.columns.clone();
                let now = UtcTimestamp::now();
                let inner_desc: Vec<ColumnDescriptor> = inner_names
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
                let mut combined_cols = col_names.clone();
                combined_cols.extend(inner_names.iter().cloned());
                let mut combined_desc = joined_columns.clone();
                combined_desc.extend(inner_desc);
                if !query_has_virtual && let Some(condition) = join.condition.as_ref() {
                    let mut refs = Vec::new();
                    crate::filter_eval::filter_column_refs(condition, &mut refs);
                    crate::filter_eval::check_column_refs(refs, &combined_cols)?;
                }
                let anti = matches!(join.join_type, JoinType::Anti);
                let hashed = self.hash_join_keys(join, &None, &col_names, &inner_names)?;
                // With hash joins turned off, the subquery's rows are
                // ordered by the join keys and its equal keys line up with
                // the left row's, as a merge join reads them.
                let merged = if hashed.is_none() {
                    self.merge_join_keys(join, &None, &col_names, &inner_names)?
                } else {
                    None
                };
                let matches_inner = |r1: &Vec<Value>, r2: &crate::Row| -> Result<bool> {
                    let mut combined = r1.clone();
                    combined.extend(r2.values.clone());
                    Ok(self
                        .eval_filter(
                            ctx,
                            &combined,
                            &combined_cols,
                            &combined_desc,
                            join.condition.as_ref(),
                        )
                        .unwrap_or(false))
                };
                let mut next_rows = Vec::new();
                match (&hashed, &merged) {
                    (Some(hash), _) => {
                        let mut table: std::collections::HashMap<String, Vec<Vec<Value>>> =
                            std::collections::HashMap::new();
                        for r2 in &out.rows {
                            crate::runtime_limits::step()?;
                            if let Some(filter) = &hash.right_filter
                                && !self
                                    .eval_filter(
                                        ctx,
                                        &r2.values,
                                        &inner_names,
                                        &combined_desc[left_width..],
                                        Some(filter),
                                    )
                                    .unwrap_or(false)
                            {
                                continue;
                            }
                            let Some(key) =
                                self.hash_key(ctx, &r2.values, &inner_names, &hash.right_keys)
                            else {
                                continue;
                            };
                            table.entry(key).or_default().push(r2.values.clone());
                        }
                        for r1 in &stored_rows {
                            crate::runtime_limits::step()?;
                            if let Some(filter) = &hash.left_filter
                                && !self
                                    .eval_filter(ctx, r1, &col_names, &joined_columns, Some(filter))
                                    .unwrap_or(false)
                            {
                                continue;
                            }
                            let mut matched = false;
                            if let Some(key) = self.hash_key(ctx, r1, &col_names, &hash.left_keys) {
                                for r2 in table.get(&key).into_iter().flatten() {
                                    crate::runtime_limits::step()?;
                                    let mut combined = r1.clone();
                                    combined.extend(r2.iter().cloned());
                                    if !self.pair_tests_hold(
                                        ctx,
                                        &combined,
                                        &combined_cols,
                                        &combined_desc,
                                        &hash.pair_tests,
                                    ) {
                                        continue;
                                    }
                                    if let Some(filter) = &hash.join_filter
                                        && !self
                                            .eval_filter(
                                                ctx,
                                                &combined,
                                                &combined_cols,
                                                &combined_desc,
                                                Some(filter),
                                            )
                                            .unwrap_or(false)
                                    {
                                        continue;
                                    }
                                    matched = true;
                                }
                            }
                            if matched != anti {
                                next_rows.push(r1.clone());
                            }
                        }
                    }
                    (None, Some(merge)) => {
                        let mut right_keyed: Vec<(String, Vec<Value>)> = Vec::new();
                        for r2 in &out.rows {
                            crate::runtime_limits::step()?;
                            if let Some(filter) = &merge.right_filter
                                && !self
                                    .eval_filter(
                                        ctx,
                                        &r2.values,
                                        &inner_names,
                                        &combined_desc[left_width..],
                                        Some(filter),
                                    )
                                    .unwrap_or(false)
                            {
                                continue;
                            }
                            if let Some(key) =
                                self.hash_key(ctx, &r2.values, &inner_names, &merge.right_keys)
                            {
                                right_keyed.push((key, r2.values.clone()));
                            }
                        }
                        right_keyed.sort_by(|a, b| a.0.cmp(&b.0));
                        for r1 in &stored_rows {
                            crate::runtime_limits::step()?;
                            if let Some(filter) = &merge.left_filter
                                && !self
                                    .eval_filter(ctx, r1, &col_names, &joined_columns, Some(filter))
                                    .unwrap_or(false)
                            {
                                continue;
                            }
                            let mut matched = false;
                            if let Some(key) = self.hash_key(ctx, r1, &col_names, &merge.left_keys)
                            {
                                let start = right_keyed.partition_point(|(other, _)| other < &key);
                                let mut at = start;
                                while at < right_keyed.len() && right_keyed[at].0 == key {
                                    let mut combined = r1.clone();
                                    combined.extend(right_keyed[at].1.clone());
                                    at += 1;
                                    if !self.pair_tests_hold(
                                        ctx,
                                        &combined,
                                        &combined_cols,
                                        &combined_desc,
                                        &merge.pair_tests,
                                    ) {
                                        continue;
                                    }
                                    if let Some(filter) = &merge.join_filter
                                        && !self
                                            .eval_filter(
                                                ctx,
                                                &combined,
                                                &combined_cols,
                                                &combined_desc,
                                                Some(filter),
                                            )
                                            .unwrap_or(false)
                                    {
                                        continue;
                                    }
                                    matched = true;
                                }
                            }
                            if matched != anti {
                                next_rows.push(r1.clone());
                            }
                        }
                    }
                    (None, None) => {
                        for r1 in &stored_rows {
                            crate::runtime_limits::step()?;
                            let mut matched = false;
                            for r2 in &out.rows {
                                crate::runtime_limits::step()?;
                                if matches_inner(r1, r2)? {
                                    matched = true;
                                    break;
                                }
                            }
                            if matched != anti {
                                next_rows.push(r1.clone());
                            }
                        }
                    }
                }
                stored_rows = next_rows;
                continue;
            }
            // A LATERAL subquery runs for each left row, with that row's values
            // for its outer references; its rows join that row.
            if let Some(plan) = &join.lateral {
                let prefix = join
                    .table_alias
                    .clone()
                    .unwrap_or_else(|| join.table_name.clone());
                let per_row: Vec<QueryOutput> = stored_rows
                    .iter()
                    .map(|r1| {
                        self.execute_logical_inner(
                            ctx,
                            self.correlate_subplan(plan, r1, &col_names),
                        )
                    })
                    .collect::<Result<_>>()?;
                // The subquery's columns, even when there is no left row.
                let header = match per_row.first() {
                    Some(out) => (out.columns.clone(), out.types.clone()),
                    None => {
                        let nulls = vec![Value::Null; col_names.len()];
                        let out = self.execute_logical_inner(
                            ctx,
                            self.correlate_subplan(plan, &nulls, &col_names),
                        )?;
                        (out.columns, out.types)
                    }
                };
                let now = UtcTimestamp::now();
                let lateral_cols: Vec<ColumnDescriptor> = header
                    .0
                    .iter()
                    .zip(
                        header
                            .1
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
                let mut combined_cols = col_names.clone();
                combined_cols.extend(header.0.iter().map(|n| format!("{prefix}.{n}")));
                let mut combined_desc = joined_columns.clone();
                combined_desc.extend(lateral_cols);
                let width = header.0.len();
                if !query_has_virtual && let Some(condition) = join.condition.as_ref() {
                    let mut refs = Vec::new();
                    crate::filter_eval::filter_column_refs(condition, &mut refs);
                    crate::filter_eval::check_column_refs(refs, &combined_cols)?;
                }
                let keep_unmatched = matches!(join.join_type, JoinType::LeftOuter);
                let mut next_rows = Vec::new();
                for (r1, out) in stored_rows.iter().zip(per_row) {
                    let mut matched = false;
                    for r2 in out.rows {
                        crate::runtime_limits::step()?;
                        let mut combined = r1.clone();
                        combined.extend(r2.values);
                        let is_match = self
                            .eval_filter(
                                ctx,
                                &combined,
                                &combined_cols,
                                &combined_desc,
                                join.condition.as_ref(),
                            )
                            .unwrap_or(false);
                        if is_match {
                            next_rows.push(combined);
                            matched = true;
                        }
                    }
                    if !matched && keep_unmatched {
                        let mut combined = r1.clone();
                        combined.extend(std::iter::repeat_n(Value::Null, width));
                        next_rows.push(combined);
                    }
                }
                stored_rows = next_rows;
                col_names = combined_cols;
                joined_columns = combined_desc;
                star.extend(left_width..col_names.len());
                continue;
            }
            // Lateral (or standalone) table function: its rows are produced per
            // driving row, so they can't be materialized once. Evaluate against
            // each left row and append the function's columns. A driving row whose
            // function yields nothing is dropped (cross-join-lateral / comma-join
            // semantics).
            if let Some(spec) = &join.table_fn {
                let prefix = join
                    .table_alias
                    .clone()
                    .or_else(|| spec.alias.clone())
                    .unwrap_or_else(|| spec.name.clone());
                // Headers are row-independent; derive them once.
                let (hdr_names, hdr_types, _) =
                    self.eval_table_function(ctx, spec, &[], &col_names)?;
                let now = UtcTimestamp::now();
                let fn_cols: Vec<ColumnDescriptor> = hdr_names
                    .iter()
                    .zip(&hdr_types)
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
                let mut combined_cols = col_names.clone();
                combined_cols.extend(hdr_names.iter().map(|n| format!("{prefix}.{n}")));
                let mut combined_desc = joined_columns.clone();
                combined_desc.extend(fn_cols);

                let keep_empty = matches!(join.join_type, JoinType::LeftOuter);
                let width = hdr_names.len();
                let mut next_rows = Vec::new();
                for r1 in &stored_rows {
                    let (_, _, fn_rows) = self.eval_table_function(ctx, spec, r1, &col_names)?;
                    if fn_rows.is_empty() && keep_empty {
                        // LEFT JOIN LATERAL: keep the driving row, NULL-filling the
                        // function's columns when it produces nothing.
                        let mut combined = r1.clone();
                        combined.extend(std::iter::repeat_n(Value::Null, width));
                        next_rows.push(combined);
                    }
                    for fr in fn_rows {
                        crate::runtime_limits::step()?;
                        let mut combined = r1.clone();
                        combined.extend(fr);
                        next_rows.push(combined);
                    }
                }
                stored_rows = next_rows;
                col_names = combined_cols;
                joined_columns = combined_desc;
                // A select list's set-returning functions are not part of `*`.
                if join.table_alias.as_deref() != Some(crate::planner::SRF_RELATION) {
                    star.extend(left_width..col_names.len());
                }
                continue;
            }

            let (j_cols, j_rows) = if let Some(cte_out) = crate::cte_scope::lookup(&join.table_name)
            {
                if join.sample.is_some() {
                    anyhow::bail!(crate::tablesample::relation_error());
                }
                let mut cols = Vec::new();
                for (i, c) in cte_out.columns.iter().enumerate() {
                    let ty = cte_out
                        .types
                        .get(i)
                        .unwrap_or(&"VARCHAR".to_string())
                        .clone();
                    cols.push(ColumnDescriptor {
                        id: nodus_catalog::ColumnId::new(),
                        name: c.clone(),
                        version: 1,
                        created_at: UtcTimestamp::now(),
                        updated_at: UtcTimestamp::now(),
                        state: nodus_catalog::DescriptorState::Public,
                        data_type: ty,
                        nullable: true,
                        default_expr: None,
                        comment: None,
                        statistics_target: -1,
                    });
                }
                (
                    cols,
                    cte_out.rows.iter().map(|r| r.values.clone()).collect(),
                )
            } else {
                let (j_db, j_sch, j_tbl_name) = parse_object_name(&join.table_name)?;
                let j_sch = if j_sch.eq_ignore_ascii_case("public")
                    && Self::is_pg_catalog_virtual_table_name(j_tbl_name)
                {
                    "pg_catalog"
                } else {
                    j_sch
                };
                if Self::is_virtual_schema(j_sch) {
                    query_has_virtual = true;
                    let (cols, rows) =
                        self.get_virtual_table(j_db, j_sch, j_tbl_name, &ctx.session_id)?;
                    let rows = match &join.sample {
                        Some(spec) => self.sampled_rows(ctx, spec, rows)?,
                        None => rows,
                    };
                    let mut cols = cols;
                    let mut rows = rows;
                    let tableoid = Self::table_oid(j_db, j_sch, j_tbl_name);
                    cols.push(tableoid_column());
                    for row in &mut rows {
                        row.push(Value::Int(tableoid));
                    }
                    (cols, rows)
                } else {
                    let j_tbl = self.catalog_reader.get_table(j_db, j_sch, j_tbl_name)?;
                    self.authorize(ctx, Action::Select, ResourceRef::Table(j_tbl.id))?;
                    let j_descendants = if join.only || j_tbl.view_query.is_some() {
                        Vec::new()
                    } else {
                        self.descendants(j_db, j_tbl.id)?
                    };
                    let j_rows = if let Some(vq) = &j_tbl.view_query {
                        let plan: LogicalPlan = serde_json::from_str(vq)?;
                        let out =
                            crate::cte_scope::isolated(|| self.execute_logical_inner(ctx, plan))?;
                        out.rows.iter().map(|r| r.values.clone()).collect()
                    } else {
                        let rows = if j_descendants.is_empty() {
                            self.scan_rows(j_tbl.id, &ctx.session_id)?
                        } else {
                            self.inherited_rows(ctx, &j_tbl)?
                        };
                        // The rows this side of a join reads, for
                        // `EXPLAIN ANALYZE`.
                        crate::explain::record_scan(j_tbl.id, rows.len());
                        crate::explain::record_kept(j_tbl.id, rows.len());
                        rows
                    };
                    let mut j_rows = match &join.sample {
                        Some(spec) => {
                            if j_tbl.view_query.is_some() {
                                anyhow::bail!(crate::tablesample::relation_error());
                            }
                            self.sampled_rows(ctx, spec, j_rows)?
                        }
                        None => j_rows,
                    };
                    let mut cols = j_tbl.columns.clone();
                    if j_tbl.view_query.is_none() {
                        if j_descendants.is_empty() {
                            let tableoid = Self::table_oid(j_db, j_sch, &j_tbl.name);
                            for row in &mut j_rows {
                                row.push(Value::Int(tableoid));
                            }
                        }
                        cols.push(tableoid_column());
                    }
                    (cols, j_rows)
                }
            };

            // The inner relation when it is a plain base table: a CTE,
            // view, virtual table, table function, lateral, sample, or a
            // target with descendants has no single index a nested loop
            // could read per outer row.
            let inner_table: Option<(nodus_catalog::TableDescriptor, TableId, bool)> =
                if crate::cte_scope::lookup(&join.table_name).is_none()
                    && join.table_fn.is_none()
                    && join.lateral.is_none()
                    && join.sample.is_none()
                    && let Ok((j_db, j_sch, j_tbl_name)) = parse_object_name(&join.table_name)
                    && !Self::is_virtual_schema(j_sch)
                    && let Ok(tbl) = self.catalog_reader.get_table(j_db, j_sch, j_tbl_name)
                {
                    let plain = tbl.view_query.is_none()
                        && (join.only || self.descendants(j_db, tbl.id)?.is_empty());
                    Some((tbl.clone(), tbl.id, plain))
                } else {
                    None
                };
            let j_prefix = join.table_alias.as_deref().unwrap_or(&join.table_name);
            let j_col_names: Vec<String> = j_cols
                .iter()
                .map(|c| format!("{}.{}", j_prefix, c.name))
                .collect();
            // The right side's own hidden tableoid column, when it has one.
            if j_col_names
                .last()
                .is_some_and(|name| name.ends_with(".tableoid"))
            {
                hidden.push(col_names.len() + j_col_names.len() - 1);
            }

            let mut combined_cols = col_names.clone();
            combined_cols.extend(j_col_names.clone());

            let mut combined_desc = joined_columns.clone();
            combined_desc.extend(j_cols.clone());

            let mut j_rows = j_rows;
            let member_filter = member_filter.map(|filter| {
                let column_type = |name: &str| {
                    crate::filter_eval::col_pos(&j_col_names, name)
                        .and_then(|i| j_cols.get(i))
                        .map(|c| c.data_type.clone())
                };
                crate::result_types::check_filter_integer_ranges(filter, &column_type)
            });
            if let Some(filter) = &member_filter {
                j_rows.retain(|row| {
                    self.eval_filter(ctx, row, &j_col_names, &j_cols, Some(filter))
                        .unwrap_or(false)
                });
            }

            // `USING (cols)` / `NATURAL` are equi-joins over named columns common
            // to both inputs. Resolve them here, against the actual (prefixed) row
            // schemas, into pairs of combined-row indices to compare for equality
            // — so they compose with chained joins where the left input already
            // spans several tables. `None` means use the `ON` condition instead.
            // The left side's columns are those `*` shows of it, so a column
            // an earlier USING merged is matched as the merged one.
            let named_eq_pairs: Option<Vec<(String, usize, usize)>> = if join.natural
                || !join.using_columns.is_empty()
            {
                let left_len = col_names.len();
                let unqual = |s: &str| s.rsplit('.').next().unwrap_or(s).to_ascii_lowercase();
                let names: Vec<String> = if join.natural {
                    let mut names: Vec<String> = Vec::new();
                    for n in star.iter().map(|&i| unqual(&col_names[i])) {
                        if j_col_names.iter().any(|jc| unqual(jc) == n) && !names.contains(&n) {
                            names.push(n);
                        }
                    }
                    names
                } else {
                    join.using_columns
                        .iter()
                        .map(|c| c.to_ascii_lowercase())
                        .collect()
                };
                let mut pairs = Vec::with_capacity(names.len());
                for n in names {
                    let Some(li) = star.iter().copied().find(|&i| unqual(&col_names[i]) == n)
                    else {
                        anyhow::bail!(
                            "column \"{n}\" specified in USING clause does not exist in left table"
                        );
                    };
                    let Some(ri) = j_col_names.iter().position(|c| unqual(c) == n) else {
                        anyhow::bail!(
                            "column \"{n}\" specified in USING clause does not exist in right table"
                        );
                    };
                    pairs.push((n, li, left_len + ri));
                }
                Some(pairs)
            } else {
                None
            };

            if !query_has_virtual && let Some(condition) = join.condition.as_ref() {
                let mut refs = Vec::new();
                crate::filter_eval::filter_column_refs(condition, &mut refs);
                crate::filter_eval::check_column_refs(refs, &combined_cols)?;
            }
            let mut next_rows = Vec::new();
            let mut right_matched = vec![false; j_rows.len()];
            // The condition's equalities between the sides are hashed: each
            // left row probes the right side's table. The rows keep the
            // nested loop's order (the right rows in their own order).
            let hashed = self.hash_join_keys(join, &named_eq_pairs, &col_names, &j_col_names)?;
            // With hash joins turned off, the equalities merge instead:
            // both sides are ordered by the join keys and read together,
            // each key's equal rows lining up as one group.
            let merged = if hashed.is_none() {
                self.merge_join_keys(join, &named_eq_pairs, &col_names, &j_col_names)?
            } else {
                None
            };
            match (&hashed, &merged) {
                (Some(hash), _) => {
                    let mut table: std::collections::HashMap<String, Vec<(usize, Vec<Value>)>> =
                        std::collections::HashMap::new();
                    for (j_idx, r2) in j_rows.iter().enumerate() {
                        crate::runtime_limits::step()?;
                        if let Some(filter) = &hash.right_filter
                            && !self
                                .eval_filter(ctx, r2, &j_col_names, &j_cols, Some(filter))
                                .unwrap_or(false)
                        {
                            continue;
                        }
                        let Some(key) = self.hash_key(ctx, r2, &j_col_names, &hash.right_keys)
                        else {
                            continue;
                        };
                        table.entry(key).or_default().push((j_idx, r2.clone()));
                    }
                    for r1 in &stored_rows {
                        crate::runtime_limits::step()?;
                        if let Some(filter) = &hash.left_filter
                            && !self
                                .eval_filter(ctx, r1, &col_names, &joined_columns, Some(filter))
                                .unwrap_or(false)
                        {
                            continue;
                        }
                        let mut matched = false;
                        if let Some(key) = self.hash_key(ctx, r1, &col_names, &hash.left_keys) {
                            for (j_idx, r2) in table.get(&key).into_iter().flatten() {
                                crate::runtime_limits::step()?;
                                let mut combined_row = r1.clone();
                                combined_row.extend(r2.clone());
                                // The hash may collide: the equalities must hold.
                                if !self.pair_tests_hold(
                                    ctx,
                                    &combined_row,
                                    &combined_cols,
                                    &combined_desc,
                                    &hash.pair_tests,
                                ) {
                                    continue;
                                }
                                if let Some(filter) = &hash.join_filter
                                    && !self
                                        .eval_filter(
                                            ctx,
                                            &combined_row,
                                            &combined_cols,
                                            &combined_desc,
                                            Some(filter),
                                        )
                                        .unwrap_or(false)
                                {
                                    continue;
                                }
                                next_rows.push(combined_row);
                                matched = true;
                                right_matched[*j_idx] = true;
                            }
                        }
                        if !matched
                            && matches!(join.join_type, JoinType::LeftOuter | JoinType::FullOuter)
                        {
                            let mut combined_row = r1.clone();
                            // Left or Full join requires filling the right side with NULLs
                            let num_nulls = j_cols.len();
                            combined_row.extend(vec![Value::Null; num_nulls]);
                            next_rows.push(combined_row);
                        }
                    }
                }
                (None, Some(merge)) => {
                    // The merge join: the right side's rows under the
                    // merge's own filter, keyed by their join values and
                    // ordered; the left side's likewise — rows whose keys
                    // are NULL are held back, matching nothing.
                    let mut right_keyed: Vec<(String, usize, Vec<Value>)> = Vec::new();
                    for (j_idx, r2) in j_rows.iter().enumerate() {
                        crate::runtime_limits::step()?;
                        if let Some(filter) = &merge.right_filter
                            && !self
                                .eval_filter(ctx, r2, &j_col_names, &j_cols, Some(filter))
                                .unwrap_or(false)
                        {
                            continue;
                        }
                        if let Some(key) = self.hash_key(ctx, r2, &j_col_names, &merge.right_keys) {
                            right_keyed.push((key, j_idx, r2.clone()));
                        }
                    }
                    right_keyed.sort_by(|a, b| a.0.cmp(&b.0));
                    let mut left_keyed: Vec<(String, Vec<Value>)> = Vec::new();
                    let mut left_unkeyed: Vec<Vec<Value>> = Vec::new();
                    for r1 in &stored_rows {
                        crate::runtime_limits::step()?;
                        if let Some(filter) = &merge.left_filter
                            && !self
                                .eval_filter(ctx, r1, &col_names, &joined_columns, Some(filter))
                                .unwrap_or(false)
                        {
                            continue;
                        }
                        match self.hash_key(ctx, r1, &col_names, &merge.left_keys) {
                            Some(key) => left_keyed.push((key, r1.clone())),
                            None => left_unkeyed.push(r1.clone()),
                        }
                    }
                    left_keyed.sort_by(|a, b| a.0.cmp(&b.0));
                    // Read together: the left row's key group in the right
                    // side's order is what a hash probe would find.
                    for (key, r1) in &left_keyed {
                        crate::runtime_limits::step()?;
                        let start = right_keyed.partition_point(|(other, _, _)| other < key);
                        let mut matched = false;
                        let mut at = start;
                        while at < right_keyed.len() && right_keyed[at].0 == *key {
                            let (j_idx, r2) = (&right_keyed[at].1, &right_keyed[at].2);
                            let mut combined_row = r1.clone();
                            combined_row.extend(r2.clone());
                            // The keys are equal; the condition's other
                            // conjuncts still decide the pair.
                            at += 1;
                            if !self.pair_tests_hold(
                                ctx,
                                &combined_row,
                                &combined_cols,
                                &combined_desc,
                                &merge.pair_tests,
                            ) {
                                continue;
                            }
                            if let Some(filter) = &merge.join_filter
                                && !self
                                    .eval_filter(
                                        ctx,
                                        &combined_row,
                                        &combined_cols,
                                        &combined_desc,
                                        Some(filter),
                                    )
                                    .unwrap_or(false)
                            {
                                continue;
                            }
                            next_rows.push(combined_row);
                            matched = true;
                            right_matched[*j_idx] = true;
                        }
                        if !matched
                            && matches!(join.join_type, JoinType::LeftOuter | JoinType::FullOuter)
                        {
                            let mut combined_row = r1.clone();
                            combined_row.extend(vec![Value::Null; j_cols.len()]);
                            next_rows.push(combined_row);
                        }
                    }
                    // A row whose keys are NULL matches nothing, and is
                    // kept alone by an outer join.
                    if matches!(join.join_type, JoinType::LeftOuter | JoinType::FullOuter) {
                        for r1 in left_unkeyed {
                            let mut combined_row = r1;
                            combined_row.extend(vec![Value::Null; j_cols.len()]);
                            next_rows.push(combined_row);
                        }
                    }
                }
                (None, None) => {
                    // For an inner join, each side's own conditions sit on
                    // its scan, and an equality between an outer column and
                    // an indexed inner column reads that index per outer
                    // row — as PostgreSQL plans a nested loop.
                    let inner_join = matches!(join.join_type, JoinType::Inner | JoinType::Cross);
                    let left_quals = crate::joins::qualifiers(&col_names);
                    let right_quals = crate::joins::qualifiers(&j_col_names);
                    let left_refs: Vec<&str> = left_quals.iter().map(String::as_str).collect();
                    let right_refs: Vec<&str> = right_quals.iter().map(String::as_str).collect();
                    let split =
                        crate::joins::classify(join.condition.as_ref(), &left_refs, &right_refs);
                    let (left_only, right_only, pair_tests, join_filter) = match &split {
                        Some(plan) if inner_join => (
                            plan.left_filter(),
                            plan.right_filter(),
                            plan.pair_tests.clone(),
                            plan.join_filter(),
                        ),
                        _ => (None, None, Vec::new(), None),
                    };
                    // The filtered inner rows, shared by every outer row
                    // (the index lookup replaces them when it applies).
                    let stated_rows: Vec<Vec<Value>> = match &right_only {
                        Some(filter) => j_rows
                            .iter()
                            .filter(|row| {
                                self.eval_filter(ctx, row, &j_col_names, &j_cols, Some(filter))
                                    .unwrap_or(false)
                            })
                            .cloned()
                            .collect(),
                        None => j_rows.clone(),
                    };
                    // The inner side's conditions — its own `ON`
                    // conjuncts and the member's `WHERE` ones — for
                    // looked-up rows, which skip the scan above.
                    let lookup_filter = crate::joins::conjunction(
                        &right_only
                            .iter()
                            .chain(member_filter.as_ref())
                            .cloned()
                            .collect::<Vec<_>>(),
                    );
                    let inner_index = inner_table
                        .as_ref()
                        .and_then(|(tbl, tbl_id, plain)| {
                            plain.then(|| {
                                tbl.indexes.iter().find_map(|idx| {
                                    crate::joins::inner_index_equality(
                                        join.condition.as_ref(),
                                        idx,
                                        tbl,
                                        &left_refs,
                                        &right_refs,
                                    )
                                    .map(|(column, outer)| (idx, column, outer, *tbl_id))
                                })
                            })?
                        })
                        // A right or full join marks matched right rows by
                        // their position in `j_rows`, so only joins that
                        // emit per outer row read the inner by index.
                        .filter(|_| {
                            !matches!(join.join_type, JoinType::RightOuter | JoinType::FullOuter)
                        });
                    for r1 in &stored_rows {
                        crate::runtime_limits::step()?;
                        if let Some(filter) = &left_only
                            && !self
                                .eval_filter(ctx, r1, &col_names, &joined_columns, Some(filter))
                                .unwrap_or(false)
                        {
                            continue;
                        }
                        let looked_up: Vec<Vec<Value>>;
                        let rows: &[Vec<Value>] = match &inner_index {
                            Some((idx, _, outer, tbl_id)) => {
                                let value = self.eval_expr(ctx, outer, r1, &col_names);
                                let (types, ordered) = Self::index_entry_encoding(
                                    inner_table
                                        .as_ref()
                                        .map(|(tbl, _, _)| tbl)
                                        .expect("the inner table"),
                                    idx,
                                );
                                // The scan's rows carry the hidden tableoid
                                // column the join layout declares, as the
                                // materialized path's rows do.
                                let tableoid = parse_object_name(&join.table_name)
                                    .map(|(db, sch, name)| {
                                        Value::Int(Self::table_oid(db, sch, name))
                                    })
                                    .unwrap_or(Value::Null);
                                looked_up = self
                                    .index_scan(
                                        idx.id,
                                        &value,
                                        *tbl_id,
                                        &types,
                                        ordered,
                                        &ctx.session_id,
                                    )?
                                    .into_iter()
                                    .map(|(_, mut row)| {
                                        row.push(tableoid.clone());
                                        row
                                    })
                                    .filter(|row| match &lookup_filter {
                                        // The index settled the equality;
                                        // the inner side's own conditions
                                        // still decide which rows match.
                                        Some(filter) => self
                                            .eval_filter(
                                                ctx,
                                                row,
                                                &j_col_names,
                                                &j_cols,
                                                Some(filter),
                                            )
                                            .unwrap_or(false),
                                        None => true,
                                    })
                                    .collect();
                                &looked_up
                            }
                            None => &stated_rows,
                        };
                        let mut matched = false;
                        for (j_idx, r2) in rows.iter().enumerate() {
                            crate::runtime_limits::step()?;
                            let mut combined_row = r1.clone();
                            combined_row.extend(r2.clone());
                            // The index lookup settled the equality; the
                            // rest of the condition still holds.
                            let is_match = if inner_index.is_some() && inner_join {
                                self.pair_tests_hold(
                                    ctx,
                                    &combined_row,
                                    &combined_cols,
                                    &combined_desc,
                                    &pair_tests,
                                ) && join_filter.as_ref().is_none_or(|filter| {
                                    self.eval_filter(
                                        ctx,
                                        &combined_row,
                                        &combined_cols,
                                        &combined_desc,
                                        Some(filter),
                                    )
                                    .unwrap_or(false)
                                })
                            } else {
                                match &named_eq_pairs {
                                    Some(pairs) => pairs.iter().all(|(_, l, r)| {
                                        crate::value::values_equal(
                                            &combined_row[*l],
                                            &combined_row[*r],
                                        )
                                    }),
                                    None => self
                                        .eval_filter(
                                            ctx,
                                            &combined_row,
                                            &combined_cols,
                                            &combined_desc,
                                            join.condition.as_ref(),
                                        )
                                        .unwrap_or(false),
                                }
                            };
                            if is_match {
                                next_rows.push(combined_row);
                                matched = true;
                                right_matched[j_idx] = true;
                            }
                        }
                        if !matched
                            && matches!(join.join_type, JoinType::LeftOuter | JoinType::FullOuter)
                        {
                            let mut combined_row = r1.clone();
                            // Left or Full join requires filling the right side with NULLs
                            let num_nulls = j_cols.len();
                            combined_row.extend(vec![Value::Null; num_nulls]);
                            next_rows.push(combined_row);
                        }
                    }
                }
            }
            if matches!(join.join_type, JoinType::RightOuter | JoinType::FullOuter) {
                let left_len = col_names.len();
                for (j_idx, matched) in right_matched.into_iter().enumerate() {
                    crate::runtime_limits::step()?;
                    if !matched {
                        let mut combined_row = vec![Value::Null; left_len];
                        combined_row.extend(j_rows[j_idx].clone());
                        next_rows.push(combined_row);
                    }
                }
            }
            let right_width = combined_cols.len() - left_width;
            match &named_eq_pairs {
                // Each USING column becomes one column, named by itself: the
                // left side's value, the right side's for a RIGHT join, and
                // whichever is not NULL for a FULL join.
                Some(pairs) => {
                    let merged_from = combined_cols.len();
                    for row in next_rows.iter_mut() {
                        for (_, l, r) in pairs {
                            let value = match (&join.join_type, &row[*l]) {
                                (JoinType::RightOuter, _) | (JoinType::FullOuter, Value::Null) => {
                                    row[*r].clone()
                                }
                                (_, left) => left.clone(),
                            };
                            row.push(value);
                        }
                    }
                    for (name, l, _) in pairs {
                        // An outer join's merged column is the one its name
                        // reaches; an inner one's is no longer nameable.
                        for existing in combined_cols.iter_mut().filter(|c| *c == name) {
                            *existing = format!("\u{0}{existing}");
                        }
                        combined_cols.push(name.clone());
                        combined_desc.push(combined_desc[*l].clone());
                    }
                    let merged_left: Vec<usize> = pairs.iter().map(|(_, l, _)| *l).collect();
                    let merged_right: Vec<usize> = pairs.iter().map(|(_, _, r)| *r).collect();
                    star = (merged_from..merged_from + pairs.len())
                        .chain(star.into_iter().filter(|i| !merged_left.contains(i)))
                        .chain(
                            (left_width..left_width + right_width)
                                .filter(|i| !merged_right.contains(i)),
                        )
                        .collect();
                }
                None => star.extend(left_width..left_width + right_width),
            }
            stored_rows = next_rows;
            col_names = combined_cols;
            joined_columns = combined_desc;
        }
        star.retain(|i| !hidden.contains(i));

        // `*` and `t.*` in the select list stand for columns by position; a
        // plain `*` without merged columns keeps the whole row.
        let merged = star.len() != col_names.len() || star.iter().enumerate().any(|(i, &c)| i != c);
        let projection: Vec<ProjectionItem> = if projection.is_empty() && merged {
            star.iter()
                .map(|&i| ProjectionItem::Column(col_names[i].clone()))
                .collect()
        } else {
            let mut expanded = Vec::with_capacity(projection.len());
            for item in projection {
                match item {
                    // `(value).*`: the record's fields, by name, as columns.
                    ProjectionItem::Expr {
                        expr: ScalarExpr::Function { name, args },
                        ..
                    } if name == "NODUS_EXPAND_RECORD" => {
                        let fields = expand_record_fields(&args, &col_names, &joined_columns);
                        match fields {
                            Some(fields) => expanded.extend(fields.into_iter().map(|field| {
                                ProjectionItem::Expr {
                                    expr: ScalarExpr::Function {
                                        name: crate::user_types::FIELD.to_string(),
                                        args: vec![
                                            args[0].clone(),
                                            ScalarExpr::Literal(Value::Text(field.clone())),
                                        ],
                                    },
                                    alias: Some(field),
                                }
                            })),
                            None => anyhow::bail!(
                                "column notation .* applied to an expression that is not a composite value"
                            ),
                        }
                    }
                    ProjectionItem::Column(c) if c == "*" => expanded.extend(
                        star.iter()
                            .map(|&i| ProjectionItem::Column(col_names[i].clone())),
                    ),
                    ProjectionItem::Column(c) if c.ends_with(".*") => {
                        let relation = &c[..c.len() - 2];
                        let inner = format!(".{relation}");
                        let before = expanded.len();
                        expanded.extend(
                            col_names
                                .iter()
                                .filter(|name| {
                                    !hidden_scan_column(name)
                                        && name.rsplit_once('.').is_some_and(|(q, _)| {
                                            q == relation || q.ends_with(&inner)
                                        })
                                })
                                .map(|name| ProjectionItem::Column(name.clone())),
                        );
                        if expanded.len() == before {
                            anyhow::bail!("missing FROM-clause entry for table \"{relation}\"");
                        }
                    }
                    other => expanded.push(other),
                }
            }
            expanded
        };

        // A name that is no column but one of the relations stands for the
        // relation's row (`row_to_json(t)`, `json_agg(t)`).
        let projection = expand_whole_rows(projection, &col_names, &scalar_relations);

        // Integer arithmetic is computed in its operands' type, so overflowing
        // `integer` or `smallint` is an error, as in PostgreSQL.
        let column_type = |name: &str| {
            crate::filter_eval::col_pos(&col_names, name)
                .and_then(|i| joined_columns.get(i))
                .map(|c| c.data_type.clone())
        };
        let check = |e: &ScalarExpr| crate::result_types::check_integer_ranges(e, &column_type);
        let check_filter =
            |f: &FilterExpr| crate::result_types::check_filter_integer_ranges(f, &column_type);
        let projection: Vec<ProjectionItem> = projection
            .into_iter()
            .map(|item| match item {
                ProjectionItem::Expr { expr, alias } => ProjectionItem::Expr {
                    expr: check(&expr),
                    alias,
                },
                // `min`/`max` of an address or money compare by value;
                // macaddr has no such aggregate, as in PostgreSQL.
                ProjectionItem::Aggregate(op @ (AggregateOp::Min | AggregateOp::Max), arg)
                    if column_type(&arg).is_some_and(|t| {
                        crate::net::Kind::of(&t).is_some_and(|kind| {
                            !matches!(kind, crate::net::Kind::MacAddr | crate::net::Kind::MacAddr8)
                        })
                    }) =>
                {
                    let kind = column_type(&arg)
                        .and_then(|t| crate::net::Kind::of(&t))
                        .expect("guarded by the match arm");
                    ProjectionItem::Expr {
                        expr: crate::ScalarExpr::Aggregate {
                            op: op.clone(),
                            arg,
                            arg_expr: None,
                            distinct: false,
                            extra_args: vec![crate::ScalarExpr::Literal(crate::Value::Text(
                                kind.name().to_string(),
                            ))],
                            filter: None,
                            order_by: Vec::new(),
                        },
                        alias: Some(format!("{op:?}").to_ascii_lowercase()),
                    }
                }
                ProjectionItem::Aggregate(op, arg)
                    if matches!(op, AggregateOp::Min | AggregateOp::Max)
                        && column_type(&arg).is_some_and(|t| {
                            matches!(
                                crate::net::Kind::of(&t),
                                Some(crate::net::Kind::MacAddr | crate::net::Kind::MacAddr8)
                            )
                        }) =>
                {
                    let kind = column_type(&arg)
                        .and_then(|t| crate::net::Kind::of(&t))
                        .expect("guarded by the match arm");
                    ProjectionItem::Expr {
                        expr: crate::result_types::bad_function(
                            &op.sql_name().to_ascii_lowercase(),
                            kind.name(),
                        ),
                        alias: Some(format!("{op:?}").to_ascii_lowercase()),
                    }
                }
                // PostgreSQL defines no `min`/`max` for a tsvector or
                // tsquery, though both have a full ordering for themselves.
                ProjectionItem::Aggregate(op @ (AggregateOp::Min | AggregateOp::Max), arg)
                    if column_type(&arg).is_some_and(|t| {
                        crate::textsearch::is_tsvector_type(&t)
                            || crate::textsearch::is_tsquery_type(&t)
                    }) =>
                {
                    let ty = column_type(&arg).expect("guarded by the match arm");
                    let kind = if crate::textsearch::is_tsvector_type(&ty) {
                        "tsvector"
                    } else {
                        "tsquery"
                    };
                    ProjectionItem::Expr {
                        expr: crate::result_types::bad_function(
                            &op.sql_name().to_ascii_lowercase(),
                            kind,
                        ),
                        alias: Some(format!("{op:?}").to_ascii_lowercase()),
                    }
                }
                // `sum` of money adds cents; the type rides along as an
                // extra argument, as it does for address `min`/`max`.
                ProjectionItem::Aggregate(AggregateOp::Sum, arg)
                    if column_type(&arg).is_some_and(|t| {
                        crate::net::Kind::of(&t) == Some(crate::net::Kind::Money)
                    }) =>
                {
                    ProjectionItem::Expr {
                        expr: crate::ScalarExpr::Aggregate {
                            op: AggregateOp::Sum,
                            arg,
                            arg_expr: None,
                            distinct: false,
                            extra_args: vec![crate::ScalarExpr::Literal(crate::Value::Text(
                                "money".to_string(),
                            ))],
                            filter: None,
                            order_by: Vec::new(),
                        },
                        alias: Some("sum".to_string()),
                    }
                }
                // `range_agg` and `range_intersect_agg` carry their subtype
                // and whether the input is a multirange, which the collector
                // needs to merge or intersect the ranges.
                ProjectionItem::Aggregate(
                    op @ (AggregateOp::RangeAgg | AggregateOp::RangeIntersectAgg),
                    arg,
                ) if column_type(&arg).is_some_and(|t| {
                    crate::ranges::Kind::of(&t).is_some()
                        || crate::multiranges::is_multirange_type(&t)
                }) =>
                {
                    let ty = column_type(&arg).expect("guarded by the match arm");
                    let kind = crate::ranges::Kind::of(&ty)
                        .or_else(|| crate::multiranges::kind_of(&ty))
                        .expect("guarded by the match arm");
                    let multirange = crate::multiranges::is_multirange_type(&ty);
                    ProjectionItem::Expr {
                        expr: crate::ScalarExpr::Aggregate {
                            op: op.clone(),
                            arg,
                            arg_expr: None,
                            distinct: false,
                            extra_args: vec![
                                crate::ScalarExpr::Literal(crate::Value::Text(
                                    kind.name().to_string(),
                                )),
                                crate::ScalarExpr::Literal(crate::Value::Bool(multirange)),
                            ],
                            filter: None,
                            order_by: Vec::new(),
                        },
                        alias: Some(op.sql_name().to_string()),
                    }
                }
                // Only `count` and the collectors take a geometric value.
                ProjectionItem::Aggregate(op, arg)
                    if !matches!(
                        op,
                        AggregateOp::Count
                            | AggregateOp::ArrayAgg
                            | AggregateOp::JsonAgg
                            | AggregateOp::JsonbAgg
                            | AggregateOp::JsonObjectAgg
                            | AggregateOp::JsonbObjectAgg
                    ) && column_type(&arg)
                        .is_some_and(|t| crate::geometric::Kind::of(&t).is_some()) =>
                {
                    let kind = column_type(&arg)
                        .and_then(|t| crate::geometric::Kind::of(&t))
                        .expect("guarded by the match arm");
                    ProjectionItem::Expr {
                        expr: crate::result_types::bad_function(
                            &op.sql_name().to_ascii_lowercase(),
                            kind.name(),
                        ),
                        alias: Some(format!("{op:?}").to_ascii_lowercase()),
                    }
                }
                // Only `count` and the collectors take a jsonpath.
                ProjectionItem::Aggregate(op, arg)
                    if !matches!(
                        op,
                        AggregateOp::Count
                            | AggregateOp::ArrayAgg
                            | AggregateOp::JsonAgg
                            | AggregateOp::JsonbAgg
                            | AggregateOp::JsonObjectAgg
                            | AggregateOp::JsonbObjectAgg
                    ) && column_type(&arg).is_some_and(|t| crate::jsonpath::is_type(&t)) =>
                {
                    ProjectionItem::Expr {
                        expr: crate::result_types::bad_function(
                            &op.sql_name().to_ascii_lowercase(),
                            "jsonpath",
                        ),
                        alias: Some(format!("{op:?}").to_ascii_lowercase()),
                    }
                }
                // Money has no `avg` (nor any variance aggregate); the
                // collectors take it, and `sum` above.
                ProjectionItem::Aggregate(op, arg)
                    if !matches!(
                        op,
                        AggregateOp::Count
                            | AggregateOp::Min
                            | AggregateOp::Max
                            | AggregateOp::Sum
                            | AggregateOp::ArrayAgg
                            | AggregateOp::JsonAgg
                            | AggregateOp::JsonbAgg
                            | AggregateOp::JsonObjectAgg
                            | AggregateOp::JsonbObjectAgg
                    ) && column_type(&arg).is_some_and(|t| {
                        crate::net::Kind::of(&t) == Some(crate::net::Kind::Money)
                    }) =>
                {
                    ProjectionItem::Expr {
                        expr: crate::result_types::bad_function(
                            &op.sql_name().to_ascii_lowercase(),
                            "money",
                        ),
                        alias: Some(format!("{op:?}").to_ascii_lowercase()),
                    }
                }
                // No aggregate over a range or multirange takes one but
                // `count`, the collectors, and the range builders
                // (`min(int4range)` does not exist).
                ProjectionItem::Aggregate(op, arg)
                    if !matches!(
                        op,
                        AggregateOp::Count
                            | AggregateOp::ArrayAgg
                            | AggregateOp::JsonAgg
                            | AggregateOp::JsonbAgg
                            | AggregateOp::JsonObjectAgg
                            | AggregateOp::JsonbObjectAgg
                            | AggregateOp::RangeAgg
                            | AggregateOp::RangeIntersectAgg
                    ) && column_type(&arg).is_some_and(|t| {
                        crate::ranges::is_range_type(&t)
                            || crate::multiranges::is_multirange_type(&t)
                    }) =>
                {
                    let ty = column_type(&arg).expect("guarded by the match arm");
                    let name = crate::ranges::Kind::of(&ty)
                        .map(|kind| kind.name().to_string())
                        .or_else(|| {
                            crate::multiranges::kind_of(&ty)
                                .map(|kind| kind.multirange_name().to_string())
                        })
                        .expect("guarded by the match arm");
                    ProjectionItem::Expr {
                        expr: crate::result_types::bad_function(
                            &op.sql_name().to_ascii_lowercase(),
                            &name,
                        ),
                        alias: Some(format!("{op:?}").to_ascii_lowercase()),
                    }
                }
                // `min` and `max` of an enum pick by its order.
                ProjectionItem::Aggregate(op @ (AggregateOp::Min | AggregateOp::Max), arg)
                    if column_type(&arg)
                        .is_some_and(|t| crate::user_types::enum_type(&t).is_some()) =>
                {
                    let alias = format!("{op:?}").to_ascii_lowercase();
                    ProjectionItem::Expr {
                        expr: check(&ScalarExpr::Aggregate {
                            op,
                            arg,
                            arg_expr: None,
                            distinct: false,
                            extra_args: Vec::new(),
                            filter: None,
                            order_by: Vec::new(),
                        }),
                        alias: Some(alias),
                    }
                }
                other => other,
            })
            .collect();
        let filter = filter.as_ref().map(check_filter);
        let having = having.as_ref().map(check_filter);
        let group_exprs: Vec<(String, ScalarExpr)> = group_exprs
            .into_iter()
            .map(|(name, e)| (name, check(&e)))
            .collect();
        // A geometric value has neither default ordering nor equality.
        if let Some(kind) = group_by
            .iter()
            .filter_map(|name| column_type(name))
            .find_map(|t| crate::geometric::Kind::of(&t))
            .or_else(|| {
                group_exprs.iter().find_map(|(name, expr)| {
                    crate::result_types::expr_type(expr, &column_type)
                        .or_else(|| column_type(name))
                        .and_then(|t| crate::geometric::Kind::of(&t))
                })
            })
        {
            anyhow::bail!(
                "{}",
                crate::error_fields::DbError::new(format!(
                    "could not identify an equality operator for type {}",
                    kind.name()
                ))
                .code("42883")
                .into_text()
            );
        }
        // A jsonpath has neither equality nor ordering.
        let jsonpath_grouped = group_by
            .iter()
            .filter_map(|name| column_type(name))
            .any(|t| crate::jsonpath::is_type(&t))
            || group_exprs.iter().any(|(name, expr)| {
                crate::result_types::expr_type(expr, &column_type)
                    .or_else(|| column_type(name))
                    .is_some_and(|t| crate::jsonpath::is_type(&t))
            });
        if jsonpath_grouped {
            anyhow::bail!(
                "{}",
                crate::error_fields::DbError::new(
                    "could not identify an equality operator for type jsonpath"
                )
                .code("42883")
                .into_text()
            );
        }
        // An enum column sorts in the enum's order.
        let plain_column = |name: &str| {
            !projection.iter().any(|item| match item {
                ProjectionItem::Column(c) => c != name && c.rsplit('.').next() == Some(name),
                ProjectionItem::AliasedColumn(c, alias) => alias == name && c != name,
                ProjectionItem::Expr { alias, .. } => alias.as_deref() == Some(name),
                _ => false,
            })
        };
        let key_targets: Vec<SortTarget> = key_targets
            .into_iter()
            .map(|target| match target {
                SortTarget::Expr(e) => {
                    let e = check(&e);
                    SortTarget::Expr(
                        crate::result_types::enum_sort_expr(&e, &column_type).unwrap_or(e),
                    )
                }
                SortTarget::Name(name) if plain_column(&name) => {
                    match crate::result_types::enum_sort_key(&name, &column_type) {
                        Some(key) => SortTarget::Expr(key),
                        None => SortTarget::Name(name),
                    }
                }
                SortTarget::Output(at) => match projection.get(at) {
                    Some(ProjectionItem::Column(c) | ProjectionItem::AliasedColumn(c, _)) => {
                        match crate::result_types::enum_sort_key(c, &column_type) {
                            Some(key) => SortTarget::Expr(key),
                            None => SortTarget::Output(at),
                        }
                    }
                    _ => SortTarget::Output(at),
                },
                other => other,
            })
            .collect();

        // Reject a bare reference to a non-existent column (rather than silently
        // projecting NULL), validated against the full base+join column set.
        // Only bare column refs are checked, so computed expressions stay
        // lenient.
        if true {
            for item in &projection {
                // A function the library lacks is planned as a legacy item; it
                // would otherwise evaluate to NULL.
                if let ProjectionItem::ScalarFunction { func_name, .. } = item {
                    let name = func_name.strip_prefix("PG_CATALOG.").unwrap_or(func_name);
                    if !crate::functions::is_known(name) {
                        anyhow::bail!("function {}() does not exist", name.to_ascii_lowercase());
                    }
                }
            }
            // Every column the query names must be one of its relations'
            // columns; a qualified name must name one of its relations.
            let mut refs = Vec::new();
            for item in &projection {
                match item {
                    ProjectionItem::Column(c) | ProjectionItem::AliasedColumn(c, _) => {
                        refs.push(c.clone())
                    }
                    ProjectionItem::Expr { expr, .. }
                    | ProjectionItem::WindowFunction {
                        filter: Some(expr), ..
                    } => crate::filter_eval::scalar_column_refs(expr, &mut refs),
                    _ => {}
                }
            }
            if let Some(f) = filter.as_ref() {
                crate::filter_eval::filter_column_refs(f, &mut refs);
            }
            for (_, expr) in &group_exprs {
                crate::filter_eval::scalar_column_refs(expr, &mut refs);
            }
            for target in &key_targets {
                match target {
                    SortTarget::Expr(e) => crate::filter_eval::scalar_column_refs(e, &mut refs),
                    // A bare name may name an output column instead.
                    SortTarget::Name(n) if n.contains('.') => refs.push(n.clone()),
                    _ => {}
                }
            }
            crate::filter_eval::check_unambiguous(&refs, &col_names)?;
            crate::filter_eval::check_column_refs(refs, &col_names)?;
        }

        // Window calls come out of the select list and sort keys: computed
        // over the rows (or groups) below, their values are read back as
        // hidden columns, typed as the calls are.
        let (projection, key_targets, windows) = crate::windows::extract(projection, key_targets);
        let window_types: std::collections::HashMap<String, String> = windows
            .iter()
            .enumerate()
            .filter_map(|(k, call)| {
                let call = ScalarExpr::Window(Box::new(call.clone()));
                crate::result_types::expr_type(&call, &column_type)
                    .map(|t| (crate::windows::hidden_column(k), t))
            })
            .collect();

        // `LIMIT 0` returns no rows, so no row is evaluated (as in
        // PostgreSQL, where the limit never pulls from its input). Describe
        // probes rely on this to learn the result shape without running the
        // statement's expressions.
        if limit == Some(0) {
            stored_rows.clear();
        }

        // WHERE: conjunction of typed predicates — what the scans above
        // did not already decide.
        let residual = pushed.residual.as_ref().map(check_filter);
        stored_rows.retain(|r| {
            self.eval_filter(ctx, r, &col_names, &joined_columns, residual.as_ref())
                .unwrap_or(false)
        });
        // The rows this scan's own conditions kept, for `EXPLAIN ANALYZE`.
        if let Some(table) = scanned_table {
            crate::explain::record_kept(table, stored_rows.len());
        }

        // Read as the relations of a data-modifying statement: the joined
        // rows, under their qualified column names.
        if raw {
            // The hidden scan columns are not part of the relation.
            let types: Vec<String> = star
                .iter()
                .map(|&i| joined_columns[i].data_type.clone())
                .collect();
            let columns: Vec<String> = star.iter().map(|&i| col_names[i].clone()).collect();
            let rows = stored_rows
                .into_iter()
                .map(|values| Row {
                    values: star.iter().map(|&i| values[i].clone()).collect(),
                })
                .collect();
            return Ok(QueryOutput {
                types,
                columns,
                rows,
                tag: String::new(),
            });
        }

        // Grouping expressions become columns of each input row. A name that
        // is already an input column keeps that column.
        for (name, expr) in &group_exprs {
            if crate::filter_eval::col_pos(&col_names, name).is_some() {
                continue;
            }
            for row in stored_rows.iter_mut() {
                crate::runtime_limits::step()?;
                let value = self.eval_expr(ctx, expr, row, &col_names);
                row.push(value);
            }
            col_names.push(name.clone());
        }
        if !query_has_virtual
            && let Some(missing) = group_by
                .iter()
                .find(|g| crate::filter_eval::col_pos(&col_names, g).is_none())
        {
            anyhow::bail!("column \"{missing}\" does not exist");
        }

        // GROUP BY & Aggregation. A HAVING clause forces the grouping path even
        // without GROUP BY or aggregates: per SQL it treats the whole input as
        // one group (`SELECT 1 FROM t HAVING true` yields at most one row).
        let is_agg = !group_by.is_empty()
            || having.is_some()
            || projection.iter().any(|p| match p {
                ProjectionItem::Aggregate(_, _) => true,
                // An expression like `sum(a) + 1` also forces the grouping path.
                ProjectionItem::Expr { expr, .. } => scalar_has_aggregate(expr),
                _ => false,
            })
            || key_targets
                .iter()
                .any(|t| matches!(t, SortTarget::Expr(e) if scalar_has_aggregate(e)))
            // `sum(sum(a)) OVER ()` windows over groups.
            || windows
                .iter()
                .any(|w| w.children().into_iter().any(scalar_has_aggregate));

        let mut out_rows = Vec::new();
        let out_cols: Vec<String>;
        // Each output row's source row (for a group, its first row), so ORDER
        // BY can sort by a column that isn't in the projection (e.g. `SELECT
        // count(*) .. GROUP BY b ORDER BY b DESC`).
        let mut out_reps: Vec<Vec<Value>> = Vec::new();
        // Each output row's values of the expression sort keys (NULL for the
        // other keys), computed over its source row or group.
        let mut out_sort_values: Vec<Vec<Value>> = Vec::new();

        if is_agg {
            // The grouping sets to bucket by. Without ROLLUP/CUBE/GROUPING SETS
            // this is a single set equal to the GROUP BY columns.
            let sets: Vec<Vec<String>> = match &grouping_sets {
                Some(s) if !s.is_empty() => s.clone(),
                _ => vec![group_by.clone()],
            };

            // The groups HAVING keeps, each with its grouping set.
            let mut kept: Vec<(usize, Vec<Vec<Value>>)> = Vec::new();
            // An expression as a grouping set's rows see it: `GROUPING(...)`
            // as its bits, and with grouping sets a grouping column the set
            // leaves out as NULL (outside aggregates).
            let rollup = grouping_sets.as_ref().is_some_and(|s| !s.is_empty());
            let grouping_view = |e: &ScalarExpr, set: &[String]| {
                let position = |c: &str| crate::filter_eval::col_pos(&col_names, c);
                let active = |c: &str| {
                    position(c).is_some_and(|i| set.iter().any(|s| position(s) == Some(i)))
                };
                let grouping = |c: &str| {
                    position(c).is_some_and(|i| group_by.iter().any(|g| position(g) == Some(i)))
                };
                // Grouping expressions the set leaves out, wherever they appear.
                let inactive: Vec<&ScalarExpr> = group_exprs
                    .iter()
                    .filter(|(name, _)| rollup && grouping(name) && !active(name))
                    .map(|(_, e)| e)
                    .collect();
                for_grouping_set(e, &active, &grouping, rollup, &inactive)
            };
            for (set_index, set) in sets.iter().enumerate() {
                // col_pos also resolves qualified refs (`t.col`) against bare
                // column names.
                let set_indices: Vec<Option<usize>> = set
                    .iter()
                    .map(|c| crate::filter_eval::col_pos(&col_names, c))
                    .collect();

                let mut groups: std::collections::BTreeMap<Vec<Vec<u8>>, Vec<Vec<Value>>> =
                    std::collections::BTreeMap::new();

                if stored_rows.is_empty() && set.is_empty() {
                    // Empty set but scalar agg like COUNT(*), yields one row.
                    groups.insert(vec![], vec![]);
                } else {
                    for r in &stored_rows {
                        crate::runtime_limits::step()?;
                        let key = set_indices
                            .iter()
                            .map(|i| {
                                let val = i.and_then(|idx| r.get(idx)).unwrap_or(&Value::Null);
                                // Equal intervals (`1 day`, `24 hours`) group together.
                                let interval = i
                                    .and_then(|idx| joined_columns.get(idx))
                                    .is_some_and(|c| is_interval_type(&c.data_type));
                                if interval
                                    && let Value::Text(text) = val
                                    && let Some(iv) = crate::datetime::Interval::parse(text)
                                {
                                    return format!("interval {}", iv.span()).into_bytes();
                                }
                                serde_json::to_vec(&crate::value::key_form(val)).unwrap_or_default()
                            })
                            .collect::<Vec<_>>();
                        groups.entry(key).or_default().push(r.clone());
                    }
                }

                for (_k, group_rows) in groups {
                    crate::runtime_limits::step()?;
                    // HAVING filters whole groups after aggregation.
                    if let Some(h) = having.as_ref() {
                        let h = filter_for_grouping_set(h, &|e| grouping_view(e, set));
                        // A subquery in HAVING reads the group's first row.
                        let rep = group_rows.first().map(Vec::as_slice).unwrap_or(&[]);
                        let resolved = match &h {
                            FilterExpr::Scalar(e) if crate::subqueries::contains_subquery(e) => {
                                FilterExpr::Scalar(self.resolve_subqueries(ctx, e, rep, &col_names))
                            }
                            other => other.clone(),
                        };
                        if !eval_having(&resolved, &group_rows, &col_names) {
                            continue;
                        }
                    }
                    kept.push((set_index, group_rows));
                }
            }

            // Window calls, over the groups.
            let window_values = if windows.is_empty() {
                Vec::new()
            } else {
                crate::windows::compute(&windows, kept.len(), &|e, g| {
                    let (set_index, rows) = &kept[g];
                    let e = grouping_view(e, &sets[*set_index]);
                    self.eval_grouped(ctx, &e, rows, &col_names)
                })?
            };
            for (g, (set_index, group_rows)) in kept.iter().enumerate() {
                crate::runtime_limits::step()?;
                let set = &sets[*set_index];
                // The group's view of an expression: its grouping set's, with
                // its window values in place of their hidden columns.
                let view =
                    |e: &ScalarExpr| substitute_windows(&grouping_view(e, set), &window_values, g);
                let mut out_row = Vec::new();
                for proj_item in &projection {
                    match proj_item {
                        ProjectionItem::Literal(v) | ProjectionItem::AliasedLiteral(v, _) => {
                            out_row.push(v.clone());
                        }
                        ProjectionItem::Column(c) | ProjectionItem::AliasedColumn(c, _) => {
                            // A grouping column not present in this set is
                            // rolled up to NULL (subtotal / grand-total row).
                            let is_grouping = group_by.iter().any(|g| g == c);
                            let is_active = set.iter().any(|s| s == c);
                            if is_grouping && !is_active {
                                out_row.push(crate::Value::Null);
                            } else {
                                let idx = crate::filter_eval::col_pos(&col_names, c);
                                out_row.push(
                                    group_rows
                                        .first()
                                        .and_then(|r| idx.and_then(|i| r.get(i)))
                                        .cloned()
                                        .unwrap_or(crate::Value::Null),
                                );
                            }
                        }
                        ProjectionItem::WindowFunction { .. }
                        | ProjectionItem::ScalarFunction { .. }
                        | ProjectionItem::JsonAccess { .. }
                        | ProjectionItem::CaseWhenEq { .. }
                        | ProjectionItem::Case { .. } => {
                            out_row.push(Value::Null); // MVP fallback
                        }
                        ProjectionItem::Aggregate(op, inner) => {
                            out_row.push(compute_aggregate(op, inner, group_rows, &col_names));
                        }
                        ProjectionItem::Subquery { plan, .. } => {
                            // Outer references read the group's first row.
                            let rep = group_rows.first().map(Vec::as_slice).unwrap_or(&[]);
                            out_row
                                .push(self.correlated_scalar_subquery(ctx, plan, rep, &col_names));
                        }
                        ProjectionItem::Expr { expr, .. } => {
                            // Group-aware eval: aggregates compute over the group,
                            // plain columns read the group's first row.
                            out_row.push(self.eval_grouped(
                                ctx,
                                &view(expr),
                                group_rows,
                                &col_names,
                            ));
                        }
                    }
                }
                out_rows.push(out_row);
                out_sort_values.push(
                    key_targets
                        .iter()
                        .map(|target| match target {
                            SortTarget::Expr(e) => {
                                self.eval_grouped(ctx, &view(e), group_rows, &col_names)
                            }
                            _ => Value::Null,
                        })
                        .collect(),
                );
                out_reps.push(group_rows.first().cloned().unwrap_or_default());
            }

            out_cols = if projection.is_empty() {
                col_names.clone()
            } else {
                projection
                    .iter()
                    .map(|p| match p {
                        ProjectionItem::Column(c) => {
                            c.split('.').next_back().unwrap_or(c).to_string()
                        }
                        ProjectionItem::AliasedColumn(_, a) => a.clone(),
                        ProjectionItem::Literal(_) => "?column?".to_string(),
                        ProjectionItem::AliasedLiteral(_, a) => a.clone(),
                        ProjectionItem::WindowFunction {
                            func_name, alias, ..
                        } => alias.clone().unwrap_or_else(|| func_name.clone()),
                        ProjectionItem::ScalarFunction {
                            func_name, alias, ..
                        } => alias.clone().unwrap_or_else(|| func_name.clone()),
                        ProjectionItem::JsonAccess {
                            left,
                            operator,
                            right,
                            alias,
                        } => alias
                            .clone()
                            .unwrap_or_else(|| format!("{}{}{}", left, operator, right)),
                        ProjectionItem::CaseWhenEq {
                            else_column, alias, ..
                        } => alias.clone().unwrap_or_else(|| {
                            else_column
                                .split('.')
                                .next_back()
                                .unwrap_or(else_column)
                                .to_string()
                        }),
                        ProjectionItem::Case { alias, .. } => {
                            alias.clone().unwrap_or_else(|| "case".to_string())
                        }
                        ProjectionItem::Aggregate(op, _) => op.sql_name().to_string(),
                        ProjectionItem::Expr { alias, .. }
                        | ProjectionItem::Subquery { alias, .. } => {
                            alias.clone().unwrap_or_else(|| "?column?".to_string())
                        }
                    })
                    .collect()
            };
        } else {
            out_cols = if projection.is_empty() {
                col_names
                    .iter()
                    .map(|c| c.split('.').next_back().unwrap_or(c).to_string())
                    .collect()
            } else {
                projection
                    .iter()
                    .filter_map(|p| match p {
                        ProjectionItem::Column(c) => {
                            Some(c.split('.').next_back().unwrap_or(c).to_string())
                        }
                        ProjectionItem::AliasedColumn(_, a) => Some(a.clone()),
                        ProjectionItem::Literal(_) => Some("?column?".to_string()),
                        ProjectionItem::AliasedLiteral(_, a) => Some(a.clone()),
                        ProjectionItem::WindowFunction {
                            alias, func_name, ..
                        } => Some(alias.clone().unwrap_or_else(|| func_name.clone())),
                        ProjectionItem::ScalarFunction {
                            alias, func_name, ..
                        } => Some(alias.clone().unwrap_or_else(|| func_name.clone())),
                        ProjectionItem::JsonAccess {
                            left,
                            operator,
                            right,
                            alias,
                        } => Some(
                            alias
                                .clone()
                                .unwrap_or_else(|| format!("{}{}{}", left, operator, right)),
                        ),
                        ProjectionItem::CaseWhenEq {
                            else_column, alias, ..
                        } => Some(alias.clone().unwrap_or_else(|| {
                            else_column
                                .split('.')
                                .next_back()
                                .unwrap_or(else_column)
                                .to_string()
                        })),
                        // Searched CASE must yield an out-column, or the row
                        // description and data rows disagree on field count and
                        // the client fails to parse the response.
                        ProjectionItem::Case { alias, .. } => {
                            Some(alias.clone().unwrap_or_else(|| "case".to_string()))
                        }
                        ProjectionItem::Expr { alias, .. }
                        | ProjectionItem::Subquery { alias, .. } => {
                            Some(alias.clone().unwrap_or_else(|| "?column?".to_string()))
                        }
                        _ => None,
                    })
                    .collect()
            };

            // Window calls, over the rows, as hidden columns.
            if !windows.is_empty() {
                let values = crate::windows::compute(&windows, stored_rows.len(), &|e, i| {
                    self.eval_expr(ctx, e, &stored_rows[i], &col_names)
                })?;
                for (i, row) in stored_rows.iter_mut().enumerate() {
                    row.extend(values.iter().map(|column| column[i].clone()));
                }
                col_names.extend((0..windows.len()).map(crate::windows::hidden_column));
            }

            // Evaluate Window Functions and Scalar Expressions before projecting
            for (proj_idx, proj_item) in projection.iter().enumerate() {
                match proj_item {
                    ProjectionItem::WindowFunction {
                        func_name,
                        args,
                        partition_by,
                        order_by: w_order_by,
                        alias: _,
                        frame,
                        filter,
                    } => {
                        let p_indices: Vec<usize> = partition_by
                            .iter()
                            .filter_map(|c| crate::filter_eval::col_pos(&col_names, c))
                            .collect();

                        let o_indices: Vec<(usize, bool)> = w_order_by
                            .iter()
                            .filter_map(|(c, asc)| {
                                crate::filter_eval::col_pos(&col_names, c).map(|idx| (idx, *asc))
                            })
                            .collect();

                        let mut row_indices: Vec<usize> = (0..stored_rows.len()).collect();
                        crate::runtime_limits::sort_indices(&mut row_indices, |&a_idx, &b_idx| {
                            let a = &stored_rows[a_idx];
                            let b = &stored_rows[b_idx];
                            for &p_idx in &p_indices {
                                let cmp = compare(
                                    a.get(p_idx).unwrap_or(&Value::Null),
                                    b.get(p_idx).unwrap_or(&Value::Null),
                                );
                                if cmp != std::cmp::Ordering::Equal {
                                    return cmp;
                                }
                            }
                            for &(o_idx, asc) in &o_indices {
                                let cmp = order_cmp(
                                    a.get(o_idx).unwrap_or(&Value::Null),
                                    b.get(o_idx).unwrap_or(&Value::Null),
                                    asc,
                                    None,
                                );
                                if cmp != std::cmp::Ordering::Equal {
                                    return cmp;
                                }
                            }
                            std::cmp::Ordering::Equal
                        })?;

                        let mut results = vec![Value::Null; stored_rows.len()];
                        let partition_key_of = |row: &[Value]| -> Vec<Value> {
                            p_indices
                                .iter()
                                .map(|&idx| row.get(idx).unwrap_or(&Value::Null).clone())
                                .collect()
                        };
                        let order_key_of = |row: &[Value]| -> Vec<Value> {
                            o_indices
                                .iter()
                                .map(|&(idx, _)| row.get(idx).unwrap_or(&Value::Null).clone())
                                .collect()
                        };
                        // Without a frame clause, an ordered window ends at the
                        // current row's last peer (PostgreSQL's default `RANGE
                        // UNBOUNDED PRECEDING`); an unordered one is the whole
                        // partition.
                        let default_frame = crate::plan_types::WindowFrame {
                            units: crate::plan_types::WindowFrameUnits::Range,
                            start: crate::plan_types::WindowBound::UnboundedPreceding,
                            end: crate::plan_types::WindowBound::CurrentRow,
                        };
                        let frame = frame
                            .as_ref()
                            .or((!w_order_by.is_empty()).then_some(&default_frame));
                        // RANGE frames only support unbounded/current-row bounds;
                        // a numeric offset needs value arithmetic on the order key.
                        if let Some(f) = frame {
                            use crate::plan_types::{WindowBound as B, WindowFrameUnits as U};
                            if f.units == U::Range
                                && (matches!(f.start, B::Preceding(_) | B::Following(_))
                                    || matches!(f.end, B::Preceding(_) | B::Following(_)))
                            {
                                anyhow::bail!(
                                    "RANGE frame with a numeric offset is not supported; use ROWS"
                                );
                            }
                        }
                        if func_name == "ROW_NUMBER" {
                            let mut current_partition: Vec<Value> = Vec::new();
                            let mut row_num = 1i64;
                            let mut first = true;
                            for &row_idx in &row_indices {
                                let partition_key = partition_key_of(&stored_rows[row_idx]);
                                if first || partition_key != current_partition {
                                    current_partition = partition_key;
                                    row_num = 1;
                                    first = false;
                                }
                                results[row_idx] = Value::Int(row_num);
                                row_num += 1;
                            }
                        } else if func_name == "RANK" || func_name == "DENSE_RANK" {
                            // RANK leaves gaps after ties (1,1,3); DENSE_RANK does not (1,1,2).
                            let dense = func_name == "DENSE_RANK";
                            let mut current_partition: Vec<Value> = Vec::new();
                            let mut rank = 0i64;
                            let mut seen = 0i64;
                            let mut prev_order: Option<Vec<Value>> = None;
                            let mut first = true;
                            for &row_idx in &row_indices {
                                let row = &stored_rows[row_idx];
                                let partition_key = partition_key_of(row);
                                let order_key = order_key_of(row);
                                if first || partition_key != current_partition {
                                    current_partition = partition_key;
                                    rank = 1;
                                    seen = 1;
                                    prev_order = Some(order_key);
                                    first = false;
                                } else {
                                    seen += 1;
                                    if Some(&order_key) != prev_order.as_ref() {
                                        rank = if dense { rank + 1 } else { seen };
                                        prev_order = Some(order_key);
                                    }
                                }
                                results[row_idx] = Value::Int(rank);
                            }
                        } else if func_name == "LAG" || func_name == "LEAD" {
                            // Group the partition-then-order-sorted rows by partition.
                            let groups =
                                partition_groups(&row_indices, partition_key_of, &stored_rows);
                            let arg_idx = args
                                .first()
                                .and_then(|c| crate::filter_eval::col_pos(&col_names, c));
                            let offset: usize =
                                args.get(1).and_then(|s| s.parse().ok()).unwrap_or(1);
                            let lead = func_name == "LEAD";
                            for group in &groups {
                                for (pos, &row_idx) in group.iter().enumerate() {
                                    let target = if lead {
                                        pos.checked_add(offset)
                                    } else {
                                        pos.checked_sub(offset)
                                    };
                                    results[row_idx] = target
                                        .and_then(|t| group.get(t))
                                        .and_then(|&ti| {
                                            arg_idx.and_then(|ai| stored_rows[ti].get(ai))
                                        })
                                        .cloned()
                                        .unwrap_or(Value::Null);
                                }
                            }
                        } else if func_name == "NTILE" {
                            // Distribute each ordered partition into `n` buckets
                            // as evenly as possible; the first `len % n` buckets
                            // get one extra row (standard NTILE semantics).
                            let groups =
                                partition_groups(&row_indices, partition_key_of, &stored_rows);
                            let n: usize = args
                                .first()
                                .and_then(|s| s.parse().ok())
                                .filter(|&n| n > 0)
                                .unwrap_or(1);
                            for group in &groups {
                                let len = group.len();
                                let base = len / n;
                                let rem = len % n;
                                let mut pos = 0usize;
                                for bucket in 1..=n {
                                    let take = base + if bucket <= rem { 1 } else { 0 };
                                    for _ in 0..take {
                                        if let Some(&row_idx) = group.get(pos) {
                                            results[row_idx] = Value::Int(bucket as i64);
                                        }
                                        pos += 1;
                                    }
                                }
                            }
                        } else if func_name == "FIRST_VALUE" || func_name == "LAST_VALUE" {
                            // The argument's value from the first/last row of the
                            // frame (or the whole ordered partition when there is
                            // no explicit frame).
                            let last = func_name == "LAST_VALUE";
                            let groups =
                                partition_groups(&row_indices, partition_key_of, &stored_rows);
                            let arg_idx = args
                                .first()
                                .and_then(|c| crate::filter_eval::col_pos(&col_names, c));
                            for group in &groups {
                                let okeys: Vec<Vec<Value>> = group
                                    .iter()
                                    .map(|&i| order_key_of(&stored_rows[i]))
                                    .collect();
                                for (pos, &row_idx) in group.iter().enumerate() {
                                    // Frame slice for this row (whole group if none).
                                    let (s, e) = match frame {
                                        Some(f) => {
                                            match frame_bounds(f, group.len(), pos, &okeys) {
                                                Some(b) => b,
                                                None => {
                                                    results[row_idx] = Value::Null;
                                                    continue;
                                                }
                                            }
                                        }
                                        None => (0, group.len() - 1),
                                    };
                                    let pick = if last { e } else { s };
                                    results[row_idx] = group
                                        .get(pick)
                                        .and_then(|&gi| {
                                            arg_idx.and_then(|ai| stored_rows[gi].get(ai))
                                        })
                                        .cloned()
                                        .unwrap_or(Value::Null);
                                }
                            }
                        } else if crate::planner::aggregate_op(func_name).is_some() {
                            let groups =
                                partition_groups(&row_indices, partition_key_of, &stored_rows);
                            let arg = args.first().cloned().unwrap_or_else(|| "*".to_string());
                            // FILTER leaves out the frame's other rows.
                            let kept = |rows: &[Vec<Value>]| -> Vec<Vec<Value>> {
                                rows.iter()
                                    .filter(|row| {
                                        filter.as_ref().is_none_or(|f| {
                                            self.eval_expr(ctx, f, row, &col_names)
                                                == Value::Bool(true)
                                        })
                                    })
                                    .cloned()
                                    .collect()
                            };
                            for group in &groups {
                                let grows: Vec<Vec<Value>> =
                                    group.iter().map(|&i| stored_rows[i].clone()).collect();
                                if let Some(f) = frame {
                                    // Per-row aggregate over the row's frame slice.
                                    let okeys: Vec<Vec<Value>> = group
                                        .iter()
                                        .map(|&i| order_key_of(&stored_rows[i]))
                                        .collect();
                                    for (pos, &row_idx) in group.iter().enumerate() {
                                        let slice = match frame_bounds(f, group.len(), pos, &okeys)
                                        {
                                            Some((s, e)) => &grows[s..=e],
                                            None => &[],
                                        };
                                        results[row_idx] = window_aggregate(
                                            func_name,
                                            &arg,
                                            args.get(1..).unwrap_or(&[]),
                                            &kept(slice),
                                            &col_names,
                                        );
                                    }
                                } else {
                                    // No frame and no ORDER BY: the whole partition.
                                    let agg = window_aggregate(
                                        func_name,
                                        &arg,
                                        args.get(1..).unwrap_or(&[]),
                                        &kept(&grows),
                                        &col_names,
                                    );
                                    for &row_idx in group {
                                        results[row_idx] = agg.clone();
                                    }
                                }
                            }
                        } else {
                            anyhow::bail!("Unsupported window function: {}", func_name);
                        }

                        // Append the result to `stored_rows`
                        for (row_idx, row) in stored_rows.iter_mut().enumerate() {
                            row.push(results[row_idx].clone());
                        }
                        col_names.push(format!("__expr_{proj_idx}"));
                    }
                    ProjectionItem::ScalarFunction {
                        func_name,
                        args,
                        alias: _,
                    } => {
                        let mut results = vec![Value::Null; stored_rows.len()];
                        for (row_idx, row) in stored_rows.iter().enumerate() {
                            let resolved: Vec<Value> = args
                                .iter()
                                .map(|a| resolve_scalar_arg(a, row, &col_names))
                                .collect();
                            results[row_idx] = eval_scalar_function(func_name, &resolved);
                        }
                        for (row_idx, row) in stored_rows.iter_mut().enumerate() {
                            row.push(results[row_idx].clone());
                        }
                        col_names.push(format!("__expr_{proj_idx}"));
                    }
                    ProjectionItem::JsonAccess {
                        left,
                        operator,
                        right,
                        alias: _,
                    } => {
                        let mut results = vec![Value::Null; stored_rows.len()];
                        for (row_idx, row) in stored_rows.iter().enumerate() {
                            let c_idx = crate::filter_eval::col_pos(&col_names, left);
                            if let Some(i) = c_idx {
                                if let Some(v) = row.get(i) {
                                    if operator == "->>" {
                                        let json_str = match v {
                                            Value::Jsonb(j) => crate::json_text::jsonb_text(j),
                                            Value::Text(s) => s.clone(),
                                            _ => "".to_string(),
                                        };
                                        if let Ok(json) =
                                            serde_json::from_str::<serde_json::Value>(&json_str)
                                        {
                                            if let Some(obj) = json.as_object() {
                                                if let Some(val) = obj.get(right) {
                                                    results[row_idx] = match val {
                                                        serde_json::Value::String(s) => {
                                                            Value::Text(s.clone())
                                                        }
                                                        _ => Value::Text(
                                                            crate::json_text::jsonb_text(val),
                                                        ),
                                                    };
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        for (row_idx, row) in stored_rows.iter_mut().enumerate() {
                            row.push(results[row_idx].clone());
                        }
                        col_names.push(format!("__expr_{proj_idx}"));
                    }
                    ProjectionItem::Expr { expr, .. } => {
                        // Compute the expression per row and append it as a
                        // virtual column keyed by projection position, which the
                        // `indices` step resolves back by name below.
                        let vals: Vec<Value> = stored_rows
                            .iter()
                            .map(|row| self.eval_expr(ctx, expr, row, &col_names))
                            .collect();
                        for (row, v) in stored_rows.iter_mut().zip(vals) {
                            row.push(v);
                        }
                        col_names.push(format!("__expr_{proj_idx}"));
                    }
                    ProjectionItem::Subquery { plan, .. } => {
                        let vals: Vec<Value> = stored_rows
                            .iter()
                            .map(|row| self.correlated_scalar_subquery(ctx, plan, row, &col_names))
                            .collect();
                        for (row, v) in stored_rows.iter_mut().zip(vals) {
                            row.push(v);
                        }
                        col_names.push(format!("__expr_{proj_idx}"));
                    }
                    _ => {}
                }
            }

            let indices: Vec<Option<usize>> = out_cols
                .iter()
                .enumerate()
                .map(|(pi, c)| {
                    if projection.is_empty() {
                        // `out_cols` mirrors `col_names` positionally (just unqualified);
                        // resolving by name would collapse duplicate column names across joined tables.
                        Some(pi)
                    } else {
                        let actual_col = match &projection[pi] {
                            ProjectionItem::Column(c) => c.clone(),
                            ProjectionItem::AliasedColumn(c, _) => c.clone(),
                            ProjectionItem::Literal(_) | ProjectionItem::AliasedLiteral(_, _) => {
                                "".to_string()
                            }
                            // Computed items are stored under their position, so
                            // two items with the same output name (or one named
                            // like an input column) stay distinct.
                            ProjectionItem::WindowFunction { .. }
                            | ProjectionItem::ScalarFunction { .. }
                            | ProjectionItem::JsonAccess { .. } => format!("__expr_{pi}"),
                            ProjectionItem::CaseWhenEq {
                                else_column, alias, ..
                            } => alias.clone().unwrap_or_else(|| else_column.clone()),
                            ProjectionItem::Expr { .. } | ProjectionItem::Subquery { .. } => {
                                format!("__expr_{}", pi)
                            }
                            _ => c.clone(),
                        };
                        crate::filter_eval::col_pos(&col_names, &actual_col)
                    }
                })
                .collect();

            if !key_targets.is_empty() {
                out_sort_values = stored_rows
                    .iter()
                    .map(|row| {
                        key_targets
                            .iter()
                            .map(|target| match target {
                                SortTarget::Expr(e) => self.eval_expr(ctx, e, row, &col_names),
                                _ => Value::Null,
                            })
                            .collect()
                    })
                    .collect();
            }
            out_rows = stored_rows
                .iter()
                .map(|r| {
                    if projection.is_empty() {
                        indices
                            .iter()
                            .map(|i| {
                                i.and_then(|idx| r.get(idx))
                                    .cloned()
                                    .unwrap_or(crate::Value::Null)
                            })
                            .collect()
                    } else {
                        projection
                            .iter()
                            .enumerate()
                            .map(|(pi, proj)| match proj {
                                ProjectionItem::Literal(v)
                                | ProjectionItem::AliasedLiteral(v, _) => v.clone(),
                                ProjectionItem::CaseWhenEq {
                                    left,
                                    equals,
                                    then_value,
                                    then_column,
                                    else_column,
                                    ..
                                } => {
                                    let left_idx = crate::filter_eval::col_pos(&col_names, left);
                                    let else_idx = col_names.iter().position(|tc| {
                                        tc == else_column
                                            || tc.ends_with(&format!(".{}", else_column))
                                    });
                                    let left_value =
                                        left_idx.and_then(|idx| r.get(idx)).unwrap_or(&Value::Null);
                                    if compare(left_value, equals) == std::cmp::Ordering::Equal {
                                        if let Some(then_column) = then_column {
                                            col_names
                                                .iter()
                                                .position(|tc| {
                                                    tc == then_column
                                                        || tc
                                                            .ends_with(&format!(".{}", then_column))
                                                })
                                                .and_then(|idx| r.get(idx))
                                                .cloned()
                                                .unwrap_or(Value::Null)
                                        } else {
                                            then_value.clone()
                                        }
                                    } else {
                                        else_idx
                                            .and_then(|idx| r.get(idx))
                                            .cloned()
                                            .unwrap_or(Value::Null)
                                    }
                                }
                                ProjectionItem::Case {
                                    branches,
                                    else_result,
                                    ..
                                } => {
                                    let matched = branches.iter().find_map(|(pred, then)| {
                                        let hit = self.eval_filter(
                                            ctx,
                                            r,
                                            &col_names,
                                            &joined_columns,
                                            Some(&FilterExpr::Predicate(pred.clone())),
                                        ) == Some(true);
                                        hit.then(|| {
                                            self.eval_operand(
                                                r,
                                                &col_names,
                                                &joined_columns,
                                                then,
                                                "VARCHAR",
                                            )
                                        })
                                    });
                                    matched
                                        .or_else(|| {
                                            else_result.as_ref().map(|o| {
                                                self.eval_operand(
                                                    r,
                                                    &col_names,
                                                    &joined_columns,
                                                    o,
                                                    "VARCHAR",
                                                )
                                            })
                                        })
                                        .unwrap_or(Value::Null)
                                }
                                _ => indices[pi]
                                    .and_then(|idx| r.get(idx))
                                    .cloned()
                                    .unwrap_or(crate::Value::Null),
                            })
                            .collect()
                    }
                })
                .collect::<Vec<_>>();
            if !key_targets.is_empty() {
                out_reps = stored_rows;
            }
        }

        // Each sorted output row's sort keys, for `FETCH ... WITH TIES`.
        let mut tie_keys: Option<Vec<Vec<Value>>> = None;

        // ORDER BY and DISTINCT ON, over the output rows. A name means an
        // output column before an input column (a qualified name only an input
        // column); an input column reads the row's source row, or its group's
        // first row.
        if !key_targets.is_empty() {
            enum KeySource {
                Output(usize),
                Source(usize),
                /// The key's own computed value, by key position.
                Computed(usize),
                /// An unresolved key of a catalog query: NULL for every row.
                Missing,
            }
            let mut sources = Vec::with_capacity(key_targets.len());
            for (key_index, target) in key_targets.iter().enumerate() {
                let source = match target {
                    SortTarget::Output(i) if *i < out_cols.len() => KeySource::Output(*i),
                    SortTarget::Output(i) => {
                        anyhow::bail!("ORDER BY position {} is not in select list", i + 1)
                    }
                    SortTarget::Name(name) => {
                        let output = if name.contains('.') {
                            None
                        } else {
                            out_cols.iter().position(|c| c == name)
                        };
                        match output {
                            Some(i) => KeySource::Output(i),
                            None => match crate::filter_eval::col_pos(&col_names, name) {
                                Some(i) => KeySource::Source(i),
                                // Catalog queries resolve columns leniently.
                                None if query_has_virtual => KeySource::Missing,
                                None => anyhow::bail!("column \"{name}\" does not exist"),
                            },
                        }
                    }
                    SortTarget::Expr(_) => KeySource::Computed(key_index),
                };
                sources.push(source);
            }
            // Interval keys order by their length of time and range keys by
            // their bounds, not their text.
            let declared = |name: &str| {
                crate::filter_eval::col_pos(&col_names, name)
                    .and_then(|i| joined_columns.get(i))
                    .map(|c| c.data_type.clone())
            };
            let key_types: Vec<Option<String>> = sources
                .iter()
                .zip(&key_targets)
                .map(|(source, target)| match (source, target) {
                    (KeySource::Output(i), _) if projection.is_empty() => {
                        joined_columns.get(*i).map(|c| c.data_type.clone())
                    }
                    (KeySource::Output(i), _) => projection
                        .get(*i)
                        .and_then(|item| crate::result_types::projection_type(item, declared)),
                    (KeySource::Source(i), _) => {
                        joined_columns.get(*i).map(|c| c.data_type.clone())
                    }
                    (KeySource::Computed(_), SortTarget::Expr(expr)) => {
                        crate::result_types::expr_type(expr, &declared)
                    }
                    _ => None,
                })
                .collect();
            let interval_keys: Vec<bool> = key_types
                .iter()
                .map(|t| t.as_deref().is_some_and(is_interval_type))
                .collect();
            let range_keys: Vec<Option<crate::ranges::Kind>> = key_types
                .iter()
                .map(|t| t.as_deref().and_then(crate::ranges::Kind::of))
                .collect();
            // No geometric type has a default ordering operator class.
            if let Some(kind) = key_types
                .iter()
                .filter_map(|t| t.as_deref().and_then(crate::geometric::Kind::of))
                .next()
            {
                anyhow::bail!(
                    "{}",
                    crate::error_fields::DbError::new(format!(
                        "could not identify an ordering operator for type {}",
                        kind.name()
                    ))
                    .code("42883")
                    .hint("Use an explicit ordering operator or modify the query.")
                    .into_text()
                );
            }
            // A jsonpath has no default ordering operator class.
            if key_types
                .iter()
                .any(|t| t.as_deref().is_some_and(crate::jsonpath::is_type))
            {
                anyhow::bail!(
                    "{}",
                    crate::error_fields::DbError::new(
                        "could not identify an ordering operator for type jsonpath"
                    )
                    .code("42883")
                    .hint("Use an explicit ordering operator or modify the query.")
                    .into_text()
                );
            }
            let multirange_keys: Vec<Option<crate::ranges::Kind>> = key_types
                .iter()
                .map(|t| t.as_deref().and_then(crate::multiranges::kind_of))
                .collect();
            let net_keys: Vec<Option<crate::net::Kind>> = key_types
                .iter()
                .map(|t| t.as_deref().and_then(crate::net::Kind::of))
                .collect();
            let ts_keys: Vec<Option<&'static str>> = key_types
                .iter()
                .map(|t| match t.as_deref() {
                    Some(t) if crate::textsearch::is_tsvector_type(t) => Some("tsvector"),
                    Some(t) if crate::textsearch::is_tsquery_type(t) => Some("tsquery"),
                    _ => None,
                })
                .collect();
            let key_cmp = |i: usize, a: &Value, b: &Value, asc: bool, nulls_first: Option<bool>| {
                if interval_keys[i]
                    && let (Value::Text(l), Value::Text(r)) = (a, b)
                    && let (Some(l), Some(r)) = (
                        crate::datetime::Interval::parse(l),
                        crate::datetime::Interval::parse(r),
                    )
                {
                    let ord = l.span().cmp(&r.span());
                    return if asc { ord } else { ord.reverse() };
                }
                if let Some(kind) = range_keys[i]
                    && let (Value::Text(l), Value::Text(r)) = (a, b)
                    && let (Ok(l), Ok(r)) = (crate::ranges::parse(l), crate::ranges::parse(r))
                {
                    let ord = crate::ranges::cmp_ranges(kind, &l, &r);
                    return if asc { ord } else { ord.reverse() };
                }
                if let Some(kind) = multirange_keys[i]
                    && let (Value::Text(l), Value::Text(r)) = (a, b)
                    && let (Ok(l), Ok(r)) =
                        (crate::multiranges::parse(l), crate::multiranges::parse(r))
                {
                    let ord = crate::multiranges::cmp(kind, &l, &r);
                    return if asc { ord } else { ord.reverse() };
                }
                if let Some(kind) = net_keys[i]
                    && let (Value::Text(l), Value::Text(r)) = (a, b)
                {
                    let ord = crate::net::cmp(kind, l, r);
                    return if asc { ord } else { ord.reverse() };
                }
                if let Some(kind) = ts_keys[i]
                    && let (Value::Text(l), Value::Text(r)) = (a, b)
                {
                    let ord = if kind == "tsvector" {
                        match (
                            crate::textsearch::parse_tsvector(l),
                            crate::textsearch::parse_tsvector(r),
                        ) {
                            (Ok(l), Ok(r)) => crate::textsearch::tsvector_cmp(&l, &r),
                            _ => std::cmp::Ordering::Equal,
                        }
                    } else {
                        match (
                            crate::textsearch::parse_tsquery(l),
                            crate::textsearch::parse_tsquery(r),
                        ) {
                            (Ok(l), Ok(r)) => crate::textsearch::tsquery_cmp(&l, &r),
                            _ => std::cmp::Ordering::Equal,
                        }
                    };
                    return if asc { ord } else { ord.reverse() };
                }
                order_cmp(a, b, asc, nulls_first)
            };
            let keys: Vec<Vec<Value>> = (0..out_rows.len())
                .map(|row| {
                    sources
                        .iter()
                        .map(|source| {
                            let cell = match source {
                                KeySource::Output(i) => out_rows[row].get(*i),
                                KeySource::Source(i) => out_reps.get(row).and_then(|r| r.get(*i)),
                                KeySource::Computed(k) => {
                                    out_sort_values.get(row).and_then(|values| values.get(*k))
                                }
                                KeySource::Missing => None,
                            };
                            cell.cloned().unwrap_or(Value::Null)
                        })
                        .collect()
                })
                .collect();
            let mut perm: Vec<usize> = (0..out_rows.len()).collect();
            crate::runtime_limits::sort_indices(&mut perm, |&x, &y| {
                for (i, key) in sort.iter().enumerate() {
                    let ord = key_cmp(i, &keys[x][i], &keys[y][i], key.ascending, key.nulls_first);
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            })?;
            // DISTINCT ON keeps the first row (in sort order) of each key.
            if !distinct_on.is_empty() {
                let mut seen = std::collections::HashSet::new();
                perm.retain(|&row| {
                    let key: Vec<Vec<u8>> = keys[row][sort.len()..]
                        .iter()
                        .map(|v| serde_json::to_vec(&crate::value::key_form(v)).unwrap_or_default())
                        .collect();
                    seen.insert(key)
                });
            }
            // `FETCH ... WITH TIES` compares the rows' sort keys past the limit.
            if sort.first().is_some_and(|k| k.with_ties) {
                tie_keys = Some(
                    perm.iter()
                        .map(|&i| keys[i][..sort.len()].to_vec())
                        .collect(),
                );
            }
            let mut rows: Vec<Option<Vec<Value>>> = out_rows.into_iter().map(Some).collect();
            out_rows = perm.iter().filter_map(|&i| rows[i].take()).collect();
        }

        // DISTINCT: equal intervals (`1 day`, `24 hours`) are one value.
        if distinct {
            let declared = |name: &str| {
                crate::filter_eval::col_pos(&col_names, name)
                    .and_then(|i| joined_columns.get(i))
                    .map(|c| c.data_type.clone())
            };
            if let Some(kind) = out_cols
                .iter()
                .find_map(|name| declared(name).and_then(|t| crate::geometric::Kind::of(&t)))
            {
                anyhow::bail!(
                    "{}",
                    crate::error_fields::DbError::new(format!(
                        "could not identify an equality operator for type {}",
                        kind.name()
                    ))
                    .code("42883")
                    .into_text()
                );
            }
            if out_cols
                .iter()
                .any(|name| declared(name).is_some_and(|t| crate::jsonpath::is_type(&t)))
            {
                anyhow::bail!(
                    "{}",
                    crate::error_fields::DbError::new(
                        "could not identify an equality operator for type jsonpath"
                    )
                    .code("42883")
                    .into_text()
                );
            }
            let declared = |name: &str| {
                crate::filter_eval::col_pos(&col_names, name)
                    .and_then(|i| joined_columns.get(i))
                    .map(|c| c.data_type.clone())
            };
            let interval_columns: Vec<bool> = (0..out_cols.len())
                .map(|i| {
                    let data_type = if projection.is_empty() {
                        joined_columns.get(i).map(|c| c.data_type.clone())
                    } else {
                        projection
                            .get(i)
                            .and_then(|item| crate::result_types::projection_type(item, declared))
                    };
                    data_type.is_some_and(|t| is_interval_type(&t))
                })
                .collect();
            let same = |i: usize, a: &Value, b: &Value| {
                if interval_columns.get(i) == Some(&true)
                    && let (Value::Text(l), Value::Text(r)) = (a, b)
                    && let (Some(l), Some(r)) = (
                        crate::datetime::Interval::parse(l),
                        crate::datetime::Interval::parse(r),
                    )
                {
                    return l.span() == r.span();
                }
                compare(a, b) == std::cmp::Ordering::Equal
            };
            let mut seen = Vec::new();
            let keep: Vec<bool> = out_rows
                .iter()
                .map(|r| {
                    let is_seen = seen.iter().any(|s: &Vec<Value>| {
                        s.iter()
                            .zip(r.iter())
                            .enumerate()
                            .all(|(i, (va, vb))| same(i, va, vb))
                    });
                    if !is_seen {
                        seen.push(r.clone());
                    }
                    !is_seen
                })
                .collect();
            let mut kept = keep.iter();
            out_rows.retain(|_| *kept.next().unwrap_or(&true));
            if let Some(keys) = tie_keys.as_mut() {
                let mut kept = keep.iter();
                keys.retain(|_| *kept.next().unwrap_or(&true));
            }
        }

        // OFFSET
        if let Some(o) = offset {
            if o < out_rows.len() {
                out_rows.drain(0..o);
                if let Some(keys) = tie_keys.as_mut() {
                    keys.drain(0..o);
                }
            } else {
                out_rows.clear();
            }
        }

        // LIMIT, or with ties also the rows tied with the last one kept.
        if let Some(n) = limit {
            let end = match &tie_keys {
                Some(keys) if n > 0 && n < out_rows.len() => {
                    let same = |a: &[Value], b: &[Value]| {
                        a.iter()
                            .zip(b)
                            .all(|(x, y)| compare(x, y) == std::cmp::Ordering::Equal)
                    };
                    (n..out_rows.len())
                        .find(|&i| !same(&keys[i], &keys[n - 1]))
                        .unwrap_or(out_rows.len())
                }
                _ => n,
            };
            out_rows.truncate(end);
        }

        let rows = out_rows
            .into_iter()
            .map(|r| Row { values: r })
            .collect::<Vec<_>>();

        let tag = format!("SELECT {}", rows.len());
        let mut types = Vec::new();
        for (i, _c) in out_cols.iter().enumerate() {
            // Quick lookup for type. Default to VARCHAR.
            let mut ty = "VARCHAR".to_string();

            if projection.is_empty() {
                if let Some(col_desc) = joined_columns.get(i) {
                    ty = col_desc.data_type.clone();
                }
            } else if let Some(source_col) = projection.get(i).and_then(|item| match item {
                ProjectionItem::Column(col) | ProjectionItem::AliasedColumn(col, _) => Some(col),
                _ => None,
            }) {
                if let Some(source_idx) = crate::filter_eval::col_pos(&col_names, source_col) {
                    if let Some(col_desc) = joined_columns.get(source_idx) {
                        ty = col_desc.data_type.clone();
                    }
                }
            }

            if let Some(inferred) = projection.get(i).and_then(|item| {
                crate::result_types::projection_type(item, |source| {
                    window_types.get(source).cloned().or_else(|| {
                        crate::filter_eval::col_pos(&col_names, source)
                            .and_then(|index| joined_columns.get(index))
                            .map(|column| column.data_type.clone())
                    })
                })
            }) {
                types.push(inferred);
                continue;
            }
            if ty == "VARCHAR" && !rows.is_empty() {
                if let Some(val) = rows[0].values.get(i) {
                    match val {
                        Value::Int(_) => ty = "INTEGER".to_string(),
                        Value::Float(_) => ty = "DOUBLE".to_string(),
                        Value::Numeric(_) => ty = "NUMERIC".to_string(),
                        Value::Bool(_) => ty = "BOOLEAN".to_string(),
                        Value::Text(_) => ty = "VARCHAR".to_string(),
                        Value::Null => ty = "VARCHAR".to_string(),
                        Value::Array(_) => ty = "VARCHAR".to_string(),
                        Value::Jsonb(_) => ty = "VARCHAR".to_string(),
                        Value::Json(_) => ty = "JSON".to_string(),
                        Value::Record(_) => ty = "VARCHAR".to_string(),
                        Value::Bytea(_) => ty = "BYTEA".to_string(),
                    }
                }
            } else if ty == "VARCHAR" {
                // Also try to deduce from projection items if available
                if i < projection.len() {
                    match &projection[i] {
                        ProjectionItem::Literal(Value::Int(_))
                        | ProjectionItem::AliasedLiteral(Value::Int(_), _) => {
                            ty = "INTEGER".to_string()
                        }
                        ProjectionItem::Literal(Value::Float(_))
                        | ProjectionItem::AliasedLiteral(Value::Float(_), _) => {
                            ty = "DOUBLE".to_string()
                        }
                        ProjectionItem::Literal(Value::Bool(_))
                        | ProjectionItem::AliasedLiteral(Value::Bool(_), _) => {
                            ty = "BOOLEAN".to_string()
                        }
                        _ => {}
                    }
                }
            }
            types.push(ty);
        }
        Ok(QueryOutput {
            columns: out_cols,
            types,
            rows,
            tag,
        })
    }
}

/// An expression as one grouping set's rows see it: `GROUPING(args)` as its
/// bits (1 for each argument the set leaves out), and with `rollup` a
/// grouping column the set leaves out as NULL, except inside aggregates,
/// which read every row's real values.
/// Whether a scanned column is one of the hidden `tableoid`s a scan
/// carries: PostgreSQL forbids a column of that name, so it is never the
/// query's own.
fn hidden_scan_column(name: &str) -> bool {
    name.rsplit_once('.')
        .is_some_and(|(_, column)| column.eq_ignore_ascii_case("tableoid"))
}

/// The `tableoid` columns a scan carries: the table each row came from.
fn tableoid_column() -> ColumnDescriptor {
    ColumnDescriptor {
        id: nodus_catalog::ColumnId::new(),
        name: "tableoid".to_string(),
        version: 1,
        created_at: UtcTimestamp::now(),
        updated_at: UtcTimestamp::now(),
        state: nodus_catalog::DescriptorState::Public,
        data_type: "OID".to_string(),
        nullable: false,
        default_expr: None,
        comment: None,
        statistics_target: -1,
    }
}

fn for_grouping_set(
    expr: &ScalarExpr,
    active: &dyn Fn(&str) -> bool,
    grouping: &dyn Fn(&str) -> bool,
    rollup: bool,
    inactive: &[&ScalarExpr],
) -> ScalarExpr {
    if inactive.contains(&expr) {
        return ScalarExpr::Literal(Value::Null);
    }
    match expr {
        ScalarExpr::Function { name, args } if name == "GROUPING" => {
            let mut bits = 0i64;
            for arg in args {
                bits <<= 1;
                match arg {
                    ScalarExpr::Column(c) if grouping(c) => {
                        if !active(c) {
                            bits |= 1;
                        }
                    }
                    _ => {
                        return ScalarExpr::Literal(crate::eval_error::raise(
                            "arguments to GROUPING must be grouping expressions of the associated query level",
                        ));
                    }
                }
            }
            ScalarExpr::Literal(Value::Int(bits))
        }
        ScalarExpr::Column(c) if rollup && grouping(c) && !active(c) => {
            ScalarExpr::Literal(Value::Null)
        }
        ScalarExpr::Aggregate { .. } => expr.clone(),
        other => {
            other.map_children(&mut |e| for_grouping_set(e, active, grouping, rollup, inactive))
        }
    }
}

/// A HAVING condition with its expressions as `view` shows them.
fn filter_for_grouping_set(
    filter: &FilterExpr,
    view: &dyn Fn(&ScalarExpr) -> ScalarExpr,
) -> FilterExpr {
    match filter {
        FilterExpr::Scalar(e) => FilterExpr::Scalar(view(e)),
        FilterExpr::ExprCmp { left, op, right } => FilterExpr::ExprCmp {
            left: view(left),
            op: *op,
            right: view(right),
        },
        FilterExpr::And(a, b) => FilterExpr::And(
            Box::new(filter_for_grouping_set(a, view)),
            Box::new(filter_for_grouping_set(b, view)),
        ),
        FilterExpr::Or(a, b) => FilterExpr::Or(
            Box::new(filter_for_grouping_set(a, view)),
            Box::new(filter_for_grouping_set(b, view)),
        ),
        FilterExpr::Not(a) => FilterExpr::Not(Box::new(filter_for_grouping_set(a, view))),
        other => other.clone(),
    }
}

/// `expr` with each window call's hidden column replaced by its value for
/// input `row` (a group).
fn substitute_windows(expr: &ScalarExpr, values: &[Vec<Value>], row: usize) -> ScalarExpr {
    if values.is_empty() {
        return expr.clone();
    }
    if let ScalarExpr::Column(name) = expr
        && let Some(k) = crate::windows::hidden_index(name)
    {
        return ScalarExpr::Literal(values[k][row].clone());
    }
    expr.map_children(&mut |e| substitute_windows(e, values, row))
}

/// Whether a declared type is `interval`.
fn is_interval_type(data_type: &str) -> bool {
    crate::datetime::Kind::of_type(data_type) == Some(crate::datetime::Kind::Interval)
}

/// Compares two cells for an ORDER BY key, honouring the ascending flag and an
/// optional explicit `NULLS FIRST`/`NULLS LAST` override. With no override the
/// default matches PostgreSQL: NULLs sort last on ASC and first on DESC.
pub(crate) fn order_cmp(
    a: &Value,
    b: &Value,
    asc: bool,
    nulls_first: Option<bool>,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let a_null = a == &Value::Null;
    let b_null = b == &Value::Null;
    match (a_null, b_null) {
        (true, true) => Ordering::Equal,
        (true, false) | (false, true) => {
            // PostgreSQL's default treats NULL as larger than every value:
            // last when ascending, first when descending.
            let nf = nulls_first.unwrap_or(!asc);
            // "Nulls first" means the NULL side is the lesser (earlier) one.
            if a_null == nf {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, false) => {
            let ord = compare(a, b);
            if asc { ord } else { ord.reverse() }
        }
    }
}

/// Computes the inclusive `[start, end]` index range within an ordered
/// partition group that a window frame covers for the row at `pos`. Returns
/// `None` when the frame is empty for that row. `order_keys` holds each group
/// position's ORDER BY key (used for peer detection in `RANGE` frames).
fn frame_bounds(
    frame: &crate::plan_types::WindowFrame,
    group_len: usize,
    pos: usize,
    order_keys: &[Vec<Value>],
) -> Option<(usize, usize)> {
    use crate::plan_types::{WindowBound as B, WindowFrameUnits as U};
    if group_len == 0 {
        return None;
    }
    let last = (group_len - 1) as i64;
    let p = pos as i64;
    let (start, end): (i64, i64) = match frame.units {
        U::Rows => {
            let start = match &frame.start {
                B::UnboundedPreceding => 0,
                B::Preceding(k) => p - *k,
                B::CurrentRow => p,
                B::Following(k) => p + *k,
                B::UnboundedFollowing => group_len as i64, // empty
            };
            let end = match &frame.end {
                B::UnboundedPreceding => -1, // empty
                B::Preceding(k) => p - *k,
                B::CurrentRow => p,
                B::Following(k) => p + *k,
                B::UnboundedFollowing => last,
            };
            (start, end)
        }
        U::Range | U::Groups => {
            // Only unbounded / current-row bounds reach here (numeric offsets
            // are rejected earlier). CURRENT ROW spans the row's ORDER BY peers.
            let peer_start = (0..=pos)
                .find(|&i| order_keys[i] == order_keys[pos])
                .unwrap_or(pos) as i64;
            let peer_end = (pos..group_len)
                .rev()
                .find(|&i| order_keys[i] == order_keys[pos])
                .unwrap_or(pos) as i64;
            let start = match &frame.start {
                B::UnboundedPreceding => 0,
                B::CurrentRow => peer_start,
                B::UnboundedFollowing => group_len as i64,
                _ => 0,
            };
            let end = match &frame.end {
                B::UnboundedPreceding => -1,
                B::CurrentRow => peer_end,
                B::UnboundedFollowing => last,
                _ => last,
            };
            (start, end)
        }
    };
    let start = start.max(0);
    let end = end.min(last);
    if start > end || start > last || end < 0 {
        None
    } else {
        Some((start as usize, end as usize))
    }
}

/// Computes a single windowed aggregate (`SUM`/`COUNT`/`AVG`/`MIN`/`MAX`) over
/// the given rows, matching the grouped-aggregate semantics.
fn window_aggregate(
    func_name: &str,
    arg: &str,
    extra: &[String],
    rows: &[Vec<Value>],
    col_names: &[String],
) -> Value {
    let Some(op) = crate::planner::aggregate_op(func_name) else {
        return Value::Null;
    };
    if arg == "*" {
        return Value::Int(rows.len() as i64);
    }
    // A further argument is a column of the row, or else a constant
    // (`string_agg(s, ',')`).
    let resolve = |name: &str, row: &[Value]| match crate::filter_eval::col_pos(col_names, name) {
        Some(i) => row.get(i).cloned().unwrap_or(Value::Null),
        None => Value::Text(name.to_string()),
    };
    let inputs: Vec<(Value, Vec<Value>)> = rows
        .iter()
        .map(|row| {
            let value = crate::filter_eval::col_pos(col_names, arg)
                .and_then(|i| row.get(i))
                .cloned()
                .unwrap_or(Value::Null);
            (value, extra.iter().map(|e| resolve(e, row)).collect())
        })
        .collect();
    crate::aggregates::aggregate_inputs(&op, &inputs)
}

fn partition_groups<F: Fn(&[Value]) -> Vec<Value>>(
    row_indices: &[usize],
    partition_key_of: F,
    stored_rows: &[Vec<Value>],
) -> Vec<Vec<usize>> {
    let mut groups: Vec<Vec<usize>> = Vec::new();
    let mut current: Vec<Value> = Vec::new();
    let mut first = true;
    for &row_idx in row_indices {
        let pk = partition_key_of(&stored_rows[row_idx]);
        if first || pk != current {
            groups.push(Vec::new());
            current = pk;
            first = false;
        }
        groups.last_mut().unwrap().push(row_idx);
    }
    groups
}

/// The row of relation `name` among `col_names`, as a `__RECORD__` call over
/// its columns, when `name` is a relation rather than a column (or the
/// value itself, for a relation in `scalars`).
fn whole_row(name: &str, col_names: &[String], scalars: &[String]) -> Option<ScalarExpr> {
    if name.contains('.') || crate::filter_eval::col_pos(col_names, name).is_some() {
        return None;
    }
    let inner = format!(".{name}");
    if scalars.iter().any(|s| s == name) {
        return col_names
            .iter()
            .find(|c| {
                c.rsplit_once('.')
                    .is_some_and(|(relation, _)| relation == name)
            })
            .map(|c| ScalarExpr::Column(c.clone()));
    }
    let args: Vec<ScalarExpr> = col_names
        .iter()
        .filter(|c| !hidden_scan_column(c))
        .filter_map(|c| {
            let (relation, column) = c.rsplit_once('.')?;
            (relation == name || relation.ends_with(&inner)).then(|| {
                [
                    ScalarExpr::Literal(Value::Text(column.to_string())),
                    ScalarExpr::Column(c.clone()),
                ]
            })
        })
        .flatten()
        .collect();
    (!args.is_empty()).then(|| ScalarExpr::Function {
        name: "__RECORD__".to_string(),
        args,
    })
}

/// The fields `(value).*` stands for: the attributes of the value's
/// composite type, or a relation's columns for a whole-row reference.
/// `None` when the value is neither.
fn expand_record_fields(
    args: &[ScalarExpr],
    col_names: &[String],
    columns: &[nodus_catalog::ColumnDescriptor],
) -> Option<Vec<String>> {
    let [value] = args else {
        return None;
    };
    let composite = |data_type: &str| {
        crate::user_types::lookup(data_type)
            .filter(|t| t.is_composite())
            .map(|t| {
                t.attributes()
                    .iter()
                    .map(|a| a.name.clone())
                    .collect::<Vec<_>>()
            })
    };
    match value {
        ScalarExpr::Column(name) => {
            let declared = crate::filter_eval::col_pos(col_names, name)
                .and_then(|at| columns.get(at))
                .map(|c| c.data_type.clone());
            if let Some(fields) = declared.as_deref().and_then(composite) {
                return Some(fields);
            }
            // A relation's row stands for its columns.
            let inner = format!(".{name}");
            let fields: Vec<String> = col_names
                .iter()
                .filter(|c| !hidden_scan_column(c))
                .filter_map(|c| c.rsplit_once('.'))
                .filter(|(relation, _)| *relation == name || relation.ends_with(&inner))
                .map(|(_, column)| column.to_string())
                .collect();
            (!fields.is_empty()).then_some(fields)
        }
        ScalarExpr::Cast { target, .. } => composite(target),
        _ => None,
    }
}

/// `expr` with each reference to a relation's row made the row.
fn expand_whole_row_refs(
    expr: &ScalarExpr,
    col_names: &[String],
    scalars: &[String],
) -> ScalarExpr {
    let expand = |e: &ScalarExpr| expand_whole_row_refs(e, col_names, scalars);
    match expr {
        ScalarExpr::Column(name) => {
            whole_row(name, col_names, scalars).unwrap_or_else(|| expr.clone())
        }
        // The row type of a relation is named after the relation.
        ScalarExpr::Function { name, args }
            if name == "PG_TYPEOF"
                && matches!(args.as_slice(), [ScalarExpr::Column(column)]
                    if !scalars.contains(column) && whole_row(column, col_names, scalars).is_some()) =>
        {
            let [ScalarExpr::Column(column)] = args.as_slice() else {
                unreachable!("guarded by the match arm");
            };
            ScalarExpr::Literal(Value::Text(column.clone()))
        }
        ScalarExpr::Aggregate {
            op,
            arg,
            arg_expr: None,
            distinct,
            extra_args,
            filter,
            order_by,
        } if let Some(row) = whole_row(arg, col_names, scalars) => ScalarExpr::Aggregate {
            op: op.clone(),
            arg: String::new(),
            arg_expr: Some(Box::new(row)),
            distinct: *distinct,
            extra_args: extra_args.iter().map(expand).collect(),
            filter: filter.as_ref().map(|f| Box::new(expand(f))),
            order_by: order_by
                .iter()
                .map(|(e, asc, nulls)| (expand(e), *asc, *nulls))
                .collect(),
        },
        _ => expr.map_children(&mut |e| expand(e)),
    }
}

/// A select list with each reference to a relation's row made the row.
fn expand_whole_rows(
    projection: Vec<ProjectionItem>,
    col_names: &[String],
    scalars: &[String],
) -> Vec<ProjectionItem> {
    let whole_row = |name: &str| whole_row(name, col_names, scalars);
    projection
        .into_iter()
        .map(|item| match item {
            ProjectionItem::Column(name) => match whole_row(&name) {
                Some(expr) => ProjectionItem::Expr {
                    expr,
                    alias: Some(name),
                },
                None => ProjectionItem::Column(name),
            },
            ProjectionItem::AliasedColumn(name, alias) => match whole_row(&name) {
                Some(expr) => ProjectionItem::Expr {
                    expr,
                    alias: Some(alias),
                },
                None => ProjectionItem::AliasedColumn(name, alias),
            },
            ProjectionItem::Aggregate(op, name) => match whole_row(&name) {
                Some(row) => ProjectionItem::Expr {
                    alias: Some(op.sql_name().to_string()),
                    expr: ScalarExpr::Aggregate {
                        op,
                        arg: String::new(),
                        arg_expr: Some(Box::new(row)),
                        distinct: false,
                        extra_args: Vec::new(),
                        filter: None,
                        order_by: Vec::new(),
                    },
                },
                None => ProjectionItem::Aggregate(op, name),
            },
            ProjectionItem::Expr { expr, alias } => ProjectionItem::Expr {
                expr: expand_whole_row_refs(&expr, col_names, scalars),
                alias,
            },
            other => other,
        })
        .collect()
}

#[cfg(test)]
mod availability_fix_tests {
    use super::*;
    use nodus_audit::MemoryAuditSink;
    use std::sync::Arc;

    #[test]
    fn recursive_cte_honors_cancellation_flag() {
        let (exec, cat) = MemExecutor::shared(Arc::new(MemoryAuditSink::new()));
        let admin = cat
            .create_role(nodus_catalog::CreateRoleRequest {
                id: nodus_catalog::PrincipalId::new(),
                name: "admin".into(),
                principal_type: nodus_catalog::PrincipalType::User,
                database_id: None,
                attributes: Default::default(),
            })
            .unwrap();
        cat.grant_privilege(nodus_catalog::GrantPrivilegeRequest {
            id: nodus_catalog::GrantId::new(),
            principal_id: admin.id,
            resource: nodus_catalog::ResourceRef::System,
            privilege: "ALL".into(),
            grantable: false,
            grantor: None,
        })
        .unwrap();
        let base_ctx = ExecutionContext {
            session_id: "avail_cte".into(),
            principal_id: admin.id,
            active_roles: vec![],
            authz_catalog_version: 1,
            ..Default::default()
        };
        let run_sql = |ctx: &ExecutionContext, sql: &str| {
            let mut stmts = nodus_sql::parse_sql(sql).unwrap();
            let plan = plan_statement(&stmts.remove(0), &[]).unwrap();
            Executor::execute_logical(&*exec, ctx, plan)
        };
        run_sql(
            &base_ctx,
            "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 5) SELECT * FROM r",
        )
        .unwrap();

        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let cancel_ctx = ExecutionContext {
            cancellation: Some(Arc::new(move || {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 5
            })),
            ..base_ctx.clone()
        };
        let err = run_sql(
            &cancel_ctx,
            "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r) SELECT * FROM r",
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("canceling statement due to user request"),
            "{err}"
        );
        assert!(
            crate::error_fields(&err)
                .iter()
                .any(|(k, v)| *k == "code" && *v == "57014"),
            "{err}"
        );
    }

    #[test]
    fn recursive_cte_normal_fixpoint_still_works() {
        let run = crate::dml_join_tests::session();
        let out = run("WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 5) SELECT sum(i) FROM r").unwrap();
        assert_eq!(out.rows.len(), 1);
    }

    #[test]
    fn recursive_cte_respects_statement_timeout_during_run() {
        let run = crate::dml_join_tests::session();
        // The release build can exhaust 10,000 iterations in under 50 ms.
        // Set the deadline well before the independent iteration limit.
        run("SET statement_timeout = '5ms'").unwrap();
        let start = std::time::Instant::now();
        let err =
            run("WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r) SELECT * FROM r")
                .unwrap_err()
                .to_string();
        assert!(
            err.contains("canceling statement due to statement timeout"),
            "got error: {err} after {:?}",
            start.elapsed()
        );
        assert!(start.elapsed().as_secs() < 5);
    }
}
