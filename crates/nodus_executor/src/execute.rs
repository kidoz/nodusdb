//! Plan execution: the logical-plan dispatch (`execute_logical_inner` — DDL,
//! DML, SELECT with joins/aggregates/set-ops, transactions, RBAC, and virtual
//! catalog reads) and the physical row pipeline (`execute_physical_inner`).

use crate::aggregates::*;
use crate::ddl::RelationKind;
use crate::*;
use anyhow::Result;
use bytes::Bytes;
use chrono::Utc;
use nodus_audit::{AuditEvent, AuditSink};
use nodus_authz::{Action, AuthzContext, AuthzEngine, AuthzRequest};
use nodus_catalog::{
    AuditEventId, CatalogReader, CatalogWriter, ColumnDescriptor, CreateTableRequest,
    DescriptorState, IndexId, MemoryCatalog, PrincipalId, ResourceRef, RoleId, TableId,
};
use nodus_storage_api::{IntentReplacement, KeyRange, KvEngine, Timestamp, TxnId};
use nodus_txn::TxnManager;
use std::collections::HashMap;
use std::sync::Arc;

impl MemExecutor {
    pub(crate) fn execute_logical_inner(
        &self,
        ctx: &ExecutionContext,
        plan: LogicalPlan,
    ) -> Result<QueryOutput> {
        if let Some(output) = self.collect_iceberg(ctx, &plan)? {
            return Ok(output);
        }
        match plan {
            LogicalPlan::CreateSchema {
                schema_name,
                if_not_exists,
                authorization,
                elements,
            } => self.exec_create_schema(ctx, schema_name, if_not_exists, authorization, elements),
            LogicalPlan::DropSchema {
                names,
                if_exists,
                cascade,
            } => self.exec_drop_schemas(ctx, names, if_exists, cascade),
            LogicalPlan::AlterSchema {
                name,
                new_name,
                owner,
            } => self.exec_alter_schema(ctx, name, new_name, owner),
            LogicalPlan::SetSchema {
                kind,
                name,
                schema,
                if_exists,
            } => self.exec_set_schema(ctx, &kind, name, schema, if_exists),
            LogicalPlan::CreateTable {
                name,
                columns,
                constraints,
                if_not_exists,
                unique_constraints,
                key_names,
                key_flags,
                key_includes,
                key_temporal,
                on_commit,
                like,
                inherits,
                partition_by,
                partition_of,
                for_values,
            } => {
                let mut copied = Vec::new();
                for (source, defaults) in &like {
                    copied.extend(self.like_columns(source, *defaults)?);
                }
                let columns = copied.into_iter().chain(columns).collect();
                let out = self.exec_create_table(
                    ctx,
                    name.clone(),
                    columns,
                    constraints,
                    if_not_exists,
                    (
                        unique_constraints,
                        key_names,
                        key_flags,
                        key_includes,
                        key_temporal,
                    ),
                    None,
                    inherits.clone(),
                    (
                        partition_by.clone(),
                        partition_of.clone(),
                        for_values.clone(),
                    ),
                )?;
                if let Some(action) = on_commit {
                    self.note_on_commit(ctx, name, action)?;
                }
                Ok(out)
            }
            LogicalPlan::SetConstraints {
                all,
                names,
                deferred,
            } => self.exec_set_constraints(ctx, all, names.clone(), deferred),
            LogicalPlan::Discard { what } => self.exec_discard(ctx, what),
            LogicalPlan::Prepare {
                name,
                param_types,
                statement,
            } => self.exec_prepare(ctx, name, param_types, statement),
            LogicalPlan::Execute { name, params } => self.exec_execute(ctx, name, params),
            LogicalPlan::Deallocate { name } => self.exec_deallocate(ctx, name),
            LogicalPlan::LockTable { tables } => self.exec_lock_table(ctx, tables),
            LogicalPlan::Listen { channel } => self.exec_listen(ctx, channel),
            LogicalPlan::Unlisten { channel } => self.exec_unlisten(ctx, channel),
            LogicalPlan::Notify { channel, payload } => self.exec_notify(ctx, channel, payload),
            LogicalPlan::CreateView {
                name,
                query,
                or_replace,
                check_option,
            } => {
                let query = match check_option {
                    Some(option) => Box::new(LogicalPlan::ViewCheckOption { query, option }),
                    None => query,
                };
                self.exec_create_view(ctx, name, query, or_replace)
            }
            LogicalPlan::ViewCheckOption { query, .. } => self.execute_logical_inner(ctx, *query),
            LogicalPlan::DropView {
                names,
                if_exists,
                cascade,
            } => self.exec_drop_relations(ctx, RelationKind::View, names, if_exists, cascade),
            LogicalPlan::DropTable {
                names,
                if_exists,
                materialized,
                cascade,
            } => {
                let kind = if materialized {
                    RelationKind::MaterializedView
                } else {
                    RelationKind::Table
                };
                self.exec_drop_relations(ctx, kind, names, if_exists, cascade)
            }
            LogicalPlan::CreateSequence {
                name,
                if_not_exists,
                spec,
            } => self.exec_create_sequence(ctx, name, if_not_exists, spec),
            LogicalPlan::AlterSequence {
                name,
                if_exists,
                change,
            } => self.exec_alter_sequence(ctx, name, if_exists, change),
            LogicalPlan::DropSequence { names, if_exists } => {
                self.exec_drop_sequence(ctx, names, if_exists)
            }
            LogicalPlan::Insert {
                table_name,
                columns,
                values_list,
                returning,
                returning_exprs,
                on_conflict,
                default_cells,
                source,
                overriding,
                alias,
            } => {
                // A materialized view's rows change only by REFRESH.
                let (db_name, schema_name, table_only) = parse_object_name(&table_name)?;
                if let Ok(tbl) = self
                    .catalog_reader
                    .get_table(db_name, schema_name, table_only)
                {
                    Self::reject_materialized_view(&tbl)?;
                }
                // `INSERT ... SELECT`: the source query's rows are the values.
                let (values_list, default_cells) = match source {
                    Some(query) => (
                        self.execute_logical_inner(ctx, *query)?
                            .rows
                            .into_iter()
                            .map(|r| r.values)
                            .collect(),
                        Vec::new(),
                    ),
                    None => (values_list, default_cells),
                };
                self.exec_insert(
                    ctx,
                    table_name,
                    columns,
                    values_list,
                    crate::dml::Returning::new(returning, returning_exprs),
                    on_conflict,
                    (default_cells, overriding.as_deref(), alias.as_deref()),
                )
            }
            LogicalPlan::CreateTableAs {
                name,
                query,
                if_not_exists,
                no_data,
                materialized,
            } => self.exec_create_table_as(
                ctx,
                name,
                *query,
                if_not_exists,
                (!no_data, materialized),
            ),
            LogicalPlan::RefreshMaterializedView { name, with_data } => {
                self.exec_refresh_materialized_view(ctx, name, with_data)
            }
            LogicalPlan::Comment {
                kind,
                relation,
                column,
                comment,
            } => self.exec_comment(ctx, &kind, &relation, column, comment),
            LogicalPlan::Select {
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
            } => {
                // Older plans carry their keys in `order_by`.
                let sort = if sort.is_empty() {
                    order_by.into_iter().map(SortKey::from_legacy).collect()
                } else {
                    sort
                };
                self.exec_select(
                    ctx,
                    ctes,
                    table_name,
                    table_alias,
                    joins,
                    projection,
                    group_by,
                    group_exprs,
                    filter,
                    having,
                    grouping_sets,
                    sort,
                    limit,
                    offset,
                    distinct,
                    distinct_on,
                    false,
                    sample,
                    only,
                )
            }
            LogicalPlan::Update {
                table_name,
                assignments,
                filter,
                returning,
                returning_exprs,
                table_alias,
                from,
                only,
                joins,
            } => self.exec_update(
                ctx,
                (table_name, table_alias),
                assignments,
                from.map(|from| *from),
                joins,
                filter,
                crate::dml::Returning::new(returning, returning_exprs),
                only,
            ),
            LogicalPlan::Delete {
                table_name,
                filter,
                returning,
                returning_exprs,
                table_alias,
                using,
                only,
                joins,
            } => self.exec_delete(
                ctx,
                (table_name, table_alias),
                using.map(|using| *using),
                joins,
                filter,
                crate::dml::Returning::new(returning, returning_exprs),
                only,
            ),
            LogicalPlan::Merge {
                table_name,
                table_alias,
                source,
                on,
                clauses,
                returning,
                returning_exprs,
                only,
            } => self.exec_merge(
                ctx,
                (table_name, table_alias),
                *source,
                on,
                clauses,
                crate::dml::Returning::new(returning, returning_exprs),
                only,
            ),
            LogicalPlan::Truncate {
                tables,
                restart_identity,
                cascade,
            } => self.exec_truncate(ctx, tables, restart_identity, cascade),
            LogicalPlan::Explain { plan, options } => self.exec_explain(ctx, *plan, options),
            LogicalPlan::With { ctes, body, .. } => {
                let _bindings = self.bind_ctes(ctx, ctes)?;
                self.execute_logical_inner(ctx, *body)
            }
            LogicalPlan::AlterTable {
                table_name,
                operations,
                if_exists,
                only,
            } => self.exec_alter_table(ctx, table_name, operations, if_exists, only),
            LogicalPlan::CreateIndex {
                name,
                table_name,
                columns,
                unique,
                nulls_not_distinct,
                if_not_exists,
                predicate,
                include,
                expressions,
                descending,
                concurrently,
            } => self.exec_create_index(
                ctx,
                name,
                table_name,
                (columns, expressions, descending),
                (unique, nulls_not_distinct, predicate),
                if_not_exists,
                include,
                concurrently,
            ),
            LogicalPlan::DropIndex {
                name,
                if_exists,
                concurrently,
            } => self.exec_drop_index(ctx, name, if_exists, concurrently),
            LogicalPlan::RenameIndex { name, new_name } => {
                self.exec_rename_index(ctx, &name, &new_name)
            }
            LogicalPlan::Reindex { target } => self.exec_reindex(ctx, &target),
            LogicalPlan::CreateStatistics { target } => self.exec_create_statistics(ctx, &target),
            LogicalPlan::DropStatistics { target } => self.exec_drop_statistics(ctx, &target),
            LogicalPlan::AlterStatistics { target } => self.exec_alter_statistics(ctx, &target),
            LogicalPlan::CommentStatistics { target } => self.exec_comment_statistics(&target),
            LogicalPlan::CommentFunction {
                kind,
                name,
                arg_types,
                comment,
            } => {
                self.exec_comment_function(ctx, &kind, &name, arg_types.as_deref(), comment.clone())
            }
            LogicalPlan::CreateRole { name, attributes } => {
                self.exec_create_role(ctx, name, attributes.clone())
            }
            LogicalPlan::Grant {
                privileges,
                objects,
                grantees,
                with_grant_option,
            } => self.exec_grant(
                ctx,
                privileges.clone(),
                objects.clone(),
                grantees.clone(),
                with_grant_option,
            ),
            LogicalPlan::Revoke {
                grant_option_for,
                privileges,
                objects,
                grantees,
            } => self.exec_revoke(
                ctx,
                privileges.clone(),
                objects.clone(),
                grantees.clone(),
                grant_option_for,
            ),
            LogicalPlan::GrantRole {
                roles,
                members,
                admin_option,
                admin_only,
                grant,
            } => self.exec_grant_role(
                ctx,
                roles.clone(),
                members.clone(),
                admin_option,
                admin_only,
                grant,
            ),
            LogicalPlan::DropRole { names, if_exists } => {
                self.exec_drop_role(ctx, names.clone(), if_exists)
            }
            LogicalPlan::AlterRole { name, action } => {
                self.exec_alter_role(ctx, name.clone(), action.clone())
            }
            LogicalPlan::SetRole {
                role,
                session_authorization,
            } => self.exec_set_role(ctx, role.clone(), session_authorization),
            LogicalPlan::Begin {
                read_only,
                isolation,
                start,
            } => {
                let out = self.exec_begin(ctx, read_only, isolation)?;
                Ok(if start {
                    QueryOutput::tag("START TRANSACTION")
                } else {
                    out
                })
            }
            LogicalPlan::BatchBegin => self.exec_batch_begin(ctx),
            LogicalPlan::BatchEnd { commit } => self.exec_batch_end(ctx, commit),
            LogicalPlan::Chain { rollback } => self.exec_chain(ctx, rollback),
            LogicalPlan::SetTransaction {
                read_only,
                isolation,
                session,
            } => self.exec_set_transaction(ctx, read_only, isolation, session),
            LogicalPlan::ResetVariable { variable } => self.exec_reset_variable(ctx, variable),
            LogicalPlan::Commit => self.exec_commit(ctx),
            LogicalPlan::Rollback => self.exec_rollback(ctx),
            LogicalPlan::Savepoint { name } => self.exec_savepoint(ctx, name),
            LogicalPlan::RollbackToSavepoint { name } => self.exec_rollback_to_savepoint(ctx, name),
            LogicalPlan::ReleaseSavepoint { name } => self.exec_release_savepoint(ctx, name),
            LogicalPlan::ShowVariable { variable } => self.exec_show_variable(ctx, variable),
            LogicalPlan::SetVariable {
                variable,
                value,
                local,
            } => self.exec_set_variable(ctx, variable, value, local),
            LogicalPlan::Vacuum {
                tables,
                analyze,
                verbose,
            } => {
                // `VACUUM` needs a transaction of its own, as PostgreSQL
                // says (`ANALYZE` may run in one).
                if self.in_transaction_block(ctx) {
                    return Err(crate::error_fields::DbError::new(
                        "VACUUM cannot run inside a transaction block",
                    )
                    .code("25001")
                    .into());
                }
                self.exec_vacuum(ctx, tables, analyze, verbose)
            }
            LogicalPlan::Analyze { tables, verbose } => self.exec_analyze(ctx, tables, verbose),
            LogicalPlan::AlterColumnStatistics { target } => {
                self.exec_alter_column_statistics(ctx, &target)
            }
            LogicalPlan::Noop { tag } => Ok(QueryOutput::tag(&tag)),
            LogicalPlan::DeclareCursor {
                name,
                query,
                scroll,
                hold,
                binary,
                statement,
            } => self.exec_declare_cursor(ctx, name, *query, scroll, hold, binary, statement),
            LogicalPlan::FetchCursor {
                name,
                direction,
                move_only,
            } => self.exec_fetch_cursor(ctx, &name, direction, move_only),
            LogicalPlan::CloseCursor { name } => self.exec_close_cursor(ctx, name),
            LogicalPlan::CreateType { name, definition } => {
                self.exec_create_type(ctx, name, definition)
            }
            LogicalPlan::AlterType {
                name,
                change,
                domain,
            } => self.exec_alter_type(ctx, name, change, domain),
            LogicalPlan::DropType {
                names,
                if_exists,
                cascade,
                domain,
            } => self.exec_drop_type(ctx, names, if_exists, cascade, domain),
            LogicalPlan::SelectLiteral {
                values,
                filter,
                deferred,
            } => self.exec_select_literal(ctx, values, filter, deferred),
            LogicalPlan::SetOp {
                op,
                all,
                left,
                right,
            } => self.exec_set_op(ctx, op, all, left, right),
            LogicalPlan::TableFunction(spec) => self.exec_table_function(ctx, spec),
            LogicalPlan::Values { rows } => self.exec_values(ctx, rows),
            LogicalPlan::Renamed { input, columns } => {
                let mut out = self.execute_logical_inner(ctx, *input)?;
                if columns.len() > out.columns.len() {
                    anyhow::bail!(
                        "table has {} columns available but {} columns specified",
                        out.columns.len(),
                        columns.len()
                    );
                }
                for (slot, name) in out.columns.iter_mut().zip(columns) {
                    *slot = name;
                }
                Ok(out)
            }
            LogicalPlan::InlineRows {
                columns,
                types,
                rows,
            } => Ok(QueryOutput {
                columns,
                types,
                rows: rows
                    .into_iter()
                    .map(|values| crate::Row { values })
                    .collect(),
                tag: String::new(),
            }),
            // A recursive CTE is only ever materialized by the CTE loop in
            // exec_select; it should never be dispatched on its own.
            LogicalPlan::RecursiveCte { .. } => {
                anyhow::bail!("WITH RECURSIVE CTE cannot be executed outside a query")
            }
        }
    }

    pub(crate) fn execute_physical_inner(
        &self,
        ctx: &ExecutionContext,
        plan: PhysicalPlan,
    ) -> Result<Vec<Row>> {
        // Retained for the point-get path used by lower layers/tests.
        match plan {
            PhysicalPlan::LocalPointGet { table_id, id } => {
                let read_ts = self.read_ts(&ctx.session_id);
                let key = format!("{}:{}", table_id, id);
                self.maybe_read_barrier(&ctx.session_id, key.as_bytes())?;
                match self.kv.get(key.as_bytes(), read_ts)? {
                    Some(val) => {
                        let row: Vec<Value> = serde_json::from_slice(&val).unwrap_or_default();
                        Ok(vec![Row {
                            values: row.into_iter().collect(),
                        }])
                    }
                    None => Ok(vec![]),
                }
            }
            _ => Ok(vec![]),
        }
    }
}
