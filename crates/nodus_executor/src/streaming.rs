//! Streaming execution: produce a query's rows one at a time into a [`RowSink`]
//! instead of materializing them all up front.
//!
//! Only a *plain single-table scan* streams — `SELECT [*|cols] FROM t [WHERE ...]
//! [LIMIT/OFFSET]` with column-only projection and no join, grouping, ordering,
//! DISTINCT, HAVING, CTE, view, or virtual table — because every other operator
//! needs the full input buffered anyway. For those, and for any case the
//! fast-path can't handle, we fall back to [`MemExecutor::execute_logical`] and
//! push the materialized rows, so behavior is unchanged.

use crate::*;
use anyhow::Result;
use bytes::Bytes;
use nodus_storage_api::{KeyRange, TxnId};
use nodus_txn::TxnManager;

/// Aborts an implicit read transaction when the streaming scan ends (including on
/// an early `?` return), releasing its GC-watermark hold.
struct ImplicitReadTxn<'a> {
    txn: &'a std::sync::Arc<dyn TxnManager>,
    id: Option<TxnId>,
}

impl Drop for ImplicitReadTxn<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            let _ = self.txn.abort_txn(id);
        }
    }
}

impl MemExecutor {
    /// Streams `plan` to `sink` if it is a plain single-table scan; otherwise
    /// executes it fully and pushes the resulting rows. Returns the command tag.
    pub(crate) fn stream_or_fallback(
        &self,
        ctx: &ExecutionContext,
        plan: LogicalPlan,
        sink: &mut dyn RowSink,
    ) -> Result<String> {
        let _env = crate::session_env::install(self.session_env(ctx));
        crate::eval_error::reset();
        {
            let _restore = self.restore_gate.read();
            if self.restoring.load(std::sync::atomic::Ordering::Acquire) {
                anyhow::bail!("restore in progress");
            }
            if let Some(tag) = self.stream_iceberg(ctx, &plan, sink)? {
                return Ok(tag);
            }
        }
        if let LogicalPlan::Select {
            ctes,
            table_name,
            table_alias,
            joins,
            projection,
            group_by,
            filter,
            having,
            grouping_sets,
            order_by,
            limit,
            offset,
            distinct,
            sort,
            group_exprs,
            distinct_on,
            sample,
            only,
            ..
        } = &plan
            && sample.is_none()
            && ctes.is_empty()
            && joins.is_empty()
            && group_by.is_empty()
            && group_exprs.is_empty()
            && grouping_sets.is_none()
            && having.is_none()
            && order_by.is_empty()
            && sort.is_empty()
            && !*distinct
            && distinct_on.is_empty()
            && projection.iter().all(|p| {
                matches!(
                    p,
                    ProjectionItem::Column(_) | ProjectionItem::AliasedColumn(_, _)
                )
            })
            && let Some(tag) = self.try_scan_streaming(
                ctx,
                table_name,
                table_alias.as_deref(),
                *only,
                projection,
                filter.as_ref(),
                *limit,
                *offset,
                &mut crate::timezone::LocalizingSink {
                    inner: &mut *sink,
                    forms: None,
                },
            )?
        {
            // A filter that failed to evaluate on a streamed row fails the query.
            crate::eval_error::check()?;
            return Ok(tag);
        }

        // Fallback: full execution (which fences restores and manages the implicit
        // transaction itself), then push the materialized rows.
        let out = self.execute_logical(ctx, plan)?;
        sink.schema(out.columns, out.types);
        for row in out.rows {
            sink.row(row)?;
        }
        Ok(out.tag)
    }

    /// Attempts to stream a plain single-table scan. Returns `Ok(None)` — without
    /// emitting anything — when the table isn't a streamable base table (a view,
    /// a virtual/system table, an unresolved column, or a session with pending
    /// writes to it), so the caller can fall back. On success it emits the schema,
    /// then one row per matching tuple, and returns the command tag.
    #[allow(clippy::too_many_arguments)]
    fn try_scan_streaming(
        &self,
        ctx: &ExecutionContext,
        table_name: &str,
        table_alias: Option<&str>,
        only: bool,
        projection: &[ProjectionItem],
        filter: Option<&FilterExpr>,
        limit: Option<usize>,
        offset: Option<usize>,
        sink: &mut dyn RowSink,
    ) -> Result<Option<String>> {
        // Fence query execution during a restore and hold a drain guard for this
        // call, exactly as `execute_logical` does, so no scan observes a partially
        // restored engine.
        if self.restoring.load(std::sync::atomic::Ordering::Acquire) {
            anyhow::bail!("restore in progress; retry shortly");
        }
        let _drain_guard = self.restore_gate.read();

        let (db_name, schema_name, table_only) = parse_object_name(table_name)?;
        let schema_name = if schema_name.eq_ignore_ascii_case("public")
            && Self::is_pg_catalog_virtual_table_name(table_only)
        {
            "pg_catalog"
        } else {
            schema_name
        };
        // Virtual/system tables are computed and small; let the full path build them.
        if Self::is_virtual_schema(schema_name) {
            return Ok(None);
        }

        // Establish a consistent read snapshot. An autocommit scan has no active
        // transaction, so `read_ts` would be `u64::MAX` ("read the latest version
        // of each key as the scan progresses") — not a snapshot. Open a short
        // implicit read transaction for the scan's duration so it sees one fixed
        // snapshot, exactly as `execute_logical` does for the buffered path. (It
        // also registers the read with the GC watermark for its lifetime.)
        let has_active_txn = self.active_txns.read().contains_key(&ctx.session_id);
        let implicit = if has_active_txn {
            self.begin_statement_snapshot(&ctx.session_id)?;
            None
        } else {
            Some(self.begin_sql_txn()?)
        };
        let _read_txn = ImplicitReadTxn {
            txn: &self.txn,
            id: implicit.as_ref().map(|rec| rec.txn_id),
        };
        let read_ts = match &implicit {
            Some(rec) => rec.read_ts,
            None => self.read_ts(&ctx.session_id),
        };

        let _catalog = match &implicit {
            Some(record) => self.bind_read_catalog(record.txn_id, read_ts),
            None => self.bind_catalog(&ctx.session_id),
        };
        let mut env = self.session_env(ctx);
        env.storage = Some((self.kv.clone(), read_ts));
        let _env = crate::session_env::install(env);

        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        self.authorize(ctx, Action::Select, ResourceRef::Table(tbl.id))?;

        // Views recurse into a subquery; let the full path handle them.
        if tbl.view_query.is_some() {
            return Ok(None);
        }

        // A table with descendants scans them too, with a tableoid column;
        // let the full path handle that. `ONLY` reads just the table.
        if !only && !self.descendants(db_name, tbl.id)?.is_empty() {
            return Ok(None);
        }

        // A condition on a column an index leads with is an index scan: the
        // buffered path reads it through the index — faster than streaming
        // the whole table — and its scan counters say so, as PostgreSQL's do.
        // Let that path take it.
        if let Some(condition) = filter {
            let mut refs = Vec::new();
            crate::filter_eval::filter_column_refs(condition, &mut refs);
            let indexed = tbl.indexes.iter().any(|index| {
                index
                    .key_columns
                    .first()
                    .filter(|key| !crate::index_keys::is_expression_key(key))
                    .and_then(|key| tbl.columns.iter().find(|c| c.id == key.column_id))
                    .is_some_and(|column| {
                        refs.iter()
                            .any(|name| name.rsplit('.').next().unwrap_or(name) == column.name)
                    })
            });
            if indexed {
                return Ok(None);
            }
        }

        // A capped/streamed committed scan could skip a pending row that sorts
        // within the result, so fall back when the session has uncommitted writes
        // to this table. A read-only/autocommit statement has none.
        {
            let guard = self.active_txns.read();
            if let Some(txn) = guard.get(&ctx.session_id) {
                let start = format!("{}:", tbl.id);
                let end = format!("{};", tbl.id);
                if txn.overlay.range(start..end).next().is_some() {
                    return Ok(None);
                }
            }
        }

        let prefix = table_alias.unwrap_or(table_name);
        let col_names: Vec<String> = tbl
            .columns
            .iter()
            .map(|c| format!("{}.{}", prefix, c.name))
            .collect();
        let joined_columns = tbl.columns.clone();
        // Every column the condition names must be one of the table's.
        if let Some(condition) = filter {
            let mut refs = Vec::new();
            crate::filter_eval::filter_column_refs(condition, &mut refs);
            crate::filter_eval::check_column_refs(refs, &col_names)?;
        }
        // Integer arithmetic is computed in its operands' types.
        let filter = filter.map(|f| {
            crate::result_types::check_filter_integer_ranges(f, &|name: &str| {
                crate::filter_eval::col_pos(&col_names, name)
                    .map(|i| joined_columns[i].data_type.clone())
            })
        });
        let filter = filter.as_ref();

        // Resolve output columns, types, and source indices up front. Types come
        // straight from the catalog descriptors, so the schema is known before any
        // row is read. An unresolvable column triggers the fallback.
        let (out_cols, out_types, indices): (Vec<String>, Vec<String>, Vec<usize>) =
            if projection.is_empty() {
                (
                    tbl.columns.iter().map(|c| c.name.clone()).collect(),
                    tbl.columns.iter().map(|c| c.data_type.clone()).collect(),
                    (0..tbl.columns.len()).collect(),
                )
            } else {
                let mut cols = Vec::with_capacity(projection.len());
                let mut types = Vec::with_capacity(projection.len());
                let mut idx = Vec::with_capacity(projection.len());
                for item in projection {
                    let (source, out_name) = match item {
                        ProjectionItem::Column(c) => {
                            (c, c.split('.').next_back().unwrap_or(c).to_string())
                        }
                        ProjectionItem::AliasedColumn(c, a) => (c, a.clone()),
                        _ => return Ok(None),
                    };
                    let Some(i) = col_names
                        .iter()
                        .position(|tc| tc == source || tc.ends_with(&format!(".{}", source)))
                    else {
                        return Ok(None);
                    };
                    cols.push(out_name);
                    types.push(tbl.columns[i].data_type.clone());
                    idx.push(i);
                }
                (cols, types, idx)
            };

        // Barrier before committing to the stream, so a failed linearizable read
        // surfaces as an error rather than a half-emitted result set.
        let start = Bytes::from(format!("{}:", tbl.id));
        let end = Bytes::from(format!("{};", tbl.id));
        self.maybe_read_range_barrier(
            &ctx.session_id,
            KeyRange {
                start: start.clone(),
                end: end.clone(),
            },
        )?;
        let scan = self.kv.scan(KeyRange { start, end }, read_ts)?;

        // Routing and group availability are checked before emitting the schema.
        sink.schema(out_cols, out_types);

        let mut produced = 0usize;
        let mut to_skip = offset.unwrap_or(0);

        for pair in scan {
            if let Some(lim) = limit
                && produced >= lim
            {
                break;
            }
            let pair = pair?;
            let mut values: Vec<Value> = serde_json::from_slice(&pair.value)?;
            if values.len() < tbl.columns.len() {
                values.resize(tbl.columns.len(), Value::Null);
            }
            crate::value::restore_row(&mut values, &tbl.columns);
            crate::dml::compute_virtual_columns(&mut values, &tbl.columns);

            let keep = self
                .eval_filter(ctx, &values, &col_names, &joined_columns, filter)
                .unwrap_or(false);
            if !keep {
                continue;
            }
            if to_skip > 0 {
                to_skip -= 1;
                continue;
            }

            let out_row: Vec<Value> = indices
                .iter()
                .map(|&i| values.get(i).cloned().unwrap_or(Value::Null))
                .collect();
            sink.row(Row { values: out_row })?;
            produced += 1;
        }

        Ok(Some(format!("SELECT {produced}")))
    }
}
