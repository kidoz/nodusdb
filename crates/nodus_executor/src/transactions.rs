//! Transaction control and session statements: BEGIN/COMMIT/ROLLBACK,
//! savepoints, and SHOW/SET variable acknowledgements.

use crate::*;
use anyhow::Result;
use bytes::Bytes;
use nodus_storage_api::IntentReplacement;

/// A warning a transaction statement raises in the wrong place.
pub(crate) fn warning(message: impl Into<String>, code: &str) -> crate::error_fields::DbError {
    crate::error_fields::DbError::new(message)
        .code(code)
        .severity("WARNING")
}

/// Catch up remote clocks before choosing the timestamp. The second barrier
/// orders publication against that fixed cut and catches up data participants.
fn published_snapshot_cut(
    txn: &dyn TxnManager,
    mut barrier: impl FnMut() -> Result<Timestamp>,
    applied: impl FnOnce() -> Result<Timestamp>,
) -> Result<Timestamp> {
    let first_bound = barrier()?;
    // The coordinator that published the catalog can have a clock ahead of
    // both this node and the current Raft leader. Honor the applied MVCC time.
    let applied = applied()?;
    if applied > txn.clock_now() {
        txn.observe_timestamp(applied);
    }
    let cut = txn.clock_now();
    let second_bound = barrier()?;
    Ok(cut.min(first_bound).min(second_bound))
}

impl MemExecutor {
    /// A transaction for the session, with its default access mode and
    /// isolation level (`default_transaction_read_only`, ...).
    pub(crate) fn new_active_txn(
        &self,
        session_id: &str,
        txn_id: TxnId,
        read_ts: Timestamp,
        explicit: bool,
    ) -> ActiveTxn {
        let mut txn = ActiveTxn::new(txn_id, read_ts, explicit);
        txn.temp_before = self.temp_relations.lock().get(session_id).cloned();
        let vars = self.session_vars.read();
        let var = |name: &str| vars.get(session_id).and_then(|v| v.get(name)).cloned();
        txn.read_only = var("default_transaction_read_only").as_deref() == Some("on");
        if let Some(isolation) = var("default_transaction_isolation") {
            txn.isolation = isolation;
        }
        txn
    }

    pub(crate) fn begin_sql_txn(&self) -> Result<nodus_txn::TxnRecord> {
        let _publication = self.snapshot_publication.write();
        self.txn.begin_txn_at(self.catalog_snapshot_bound()?)
    }

    fn catalog_snapshot_bound(&self) -> Result<u64> {
        let writer = &self.session_catalog.writer;
        if writer.catalog_applied_by_storage() && writer.transactional_ddl_for_snapshot()? {
            return published_snapshot_cut(
                self.txn.as_ref(),
                || self.kv.catalog_snapshot_bound(),
                || {
                    let catalog = nodus_storage_api::catalog::latest_version(self.kv.as_ref())?;
                    let writes = nodus_storage_api::catalog::key_version(
                        self.kv.as_ref(),
                        nodus_storage_api::catalog::LAST_WRITE_KEY,
                    )?;
                    let fence = nodus_storage_api::catalog::read_fence(self.kv.as_ref())?;
                    Ok(catalog.max(writes).max(fence))
                },
            );
        }
        Ok(u64::MAX)
    }

    /// A block takes its first snapshot at its first query. READ COMMITTED
    /// (and its READ UNCOMMITTED alias) then advances it at each statement.
    pub(crate) fn begin_statement_snapshot(&self, session_id: &str) -> Result<()> {
        let _publication = self.snapshot_publication.write();
        let refresh = self
            .active_txns
            .read()
            .get(session_id)
            .filter(|txn| !txn.queried || txn.isolation != "repeatable read")
            .map(|txn| {
                (
                    txn.txn_id,
                    txn.queried.then_some(txn.read_ts),
                    txn.isolation == "repeatable read",
                )
            });
        if let Some((txn_id, previous, fixed)) = refresh {
            let bound = self.catalog_snapshot_bound()?;
            if previous.is_some_and(|ts| ts > bound) {
                return Err(crate::error_fields::DbError::new(
                    "concurrent schema change requires retrying the transaction",
                )
                .code("40001")
                .into());
            }
            let ts = self.txn.refresh_snapshot(txn_id, bound)?;
            if fixed {
                self.kv.protect_snapshot(ts)?;
            }
            if let Some(txn) = self.active_txns.write().get_mut(session_id) {
                txn.read_ts = ts;
                txn.queried = true;
            }
        }
        Ok(())
    }

    pub(crate) fn exec_begin(
        &self,
        ctx: &ExecutionContext,
        read_only: Option<bool>,
        isolation: Option<String>,
    ) -> Result<QueryOutput> {
        if let Some(level) = &isolation {
            crate::session_vars::check_isolation(level).map_err(|e| anyhow::anyhow!(e))?;
        }
        if self
            .active_txns
            .read()
            .get(&ctx.session_id)
            .is_some_and(|t| t.explicit)
        {
            self.notice(
                ctx,
                warning("there is already a transaction in progress", "25001"),
            );
            return Ok(QueryOutput::tag("BEGIN"));
        }
        // A batch's implicit block becomes the user's transaction: `BEGIN;`
        // inside one is silent (PostgreSQL counts the block as implicit) and
        // leaves the transaction open past the batch's end.
        if let Some(txn) = self.active_txns.write().get_mut(&ctx.session_id)
            && txn.batch
        {
            txn.batch = false;
            txn.explicit = true;
            txn.read_only = read_only.unwrap_or(txn.read_only);
            if let Some(isolation) = isolation {
                txn.isolation = isolation;
            }
            return Ok(QueryOutput::tag("BEGIN"));
        }
        let txn_record = self.begin_sql_txn()?;
        let mut txn =
            self.new_active_txn(&ctx.session_id, txn_record.txn_id, txn_record.read_ts, true);
        txn.read_only = read_only.unwrap_or(txn.read_only);
        if let Some(isolation) = isolation {
            txn.isolation = isolation;
        }
        self.active_txns.write().insert(ctx.session_id.clone(), txn);
        Ok(QueryOutput::tag("BEGIN"))
    }

    /// Whether the session is in a transaction block: a user's `BEGIN`, or
    /// the implicit block of a multi-statement simple query.
    pub(crate) fn in_transaction_block(&self, ctx: &ExecutionContext) -> bool {
        self.active_txns
            .read()
            .get(&ctx.session_id)
            .is_some_and(|txn| txn.in_block())
    }

    /// Opens the implicit transaction block a multi-statement simple query
    /// runs in. Statements then join it instead of wrapping themselves in
    /// their own transaction, and the batch's writes go through together when
    /// it ends. A session already in a transaction (a user's `BEGIN`, or one
    /// this batch opened) keeps it.
    pub(crate) fn exec_batch_begin(&self, ctx: &ExecutionContext) -> Result<QueryOutput> {
        if self.active_txns.read().contains_key(&ctx.session_id) {
            return Ok(QueryOutput::tag("BEGIN"));
        }
        let txn_record = self.begin_sql_txn()?;
        let mut txn = self.new_active_txn(
            &ctx.session_id,
            txn_record.txn_id,
            txn_record.read_ts,
            false,
        );
        txn.batch = true;
        self.active_txns.write().insert(ctx.session_id.clone(), txn);
        Ok(QueryOutput::tag("BEGIN"))
    }

    /// Ends a batch's implicit block: `commit` sends its writes through,
    /// otherwise they are rolled back. A transaction the batch's own `BEGIN`
    /// adopted (or one a client already had open) is left alone.
    pub(crate) fn exec_batch_end(
        &self,
        ctx: &ExecutionContext,
        commit: bool,
    ) -> Result<QueryOutput> {
        let is_batch = self
            .active_txns
            .read()
            .get(&ctx.session_id)
            .is_some_and(|txn| txn.batch);
        if !is_batch {
            return Ok(QueryOutput::tag(if commit { "COMMIT" } else { "ROLLBACK" }));
        }
        if commit {
            self.exec_commit(ctx)
        } else {
            self.exec_rollback(ctx)
        }
    }

    /// Whether a constraint is currently deferred in a transaction:
    /// PostgreSQL's `SET CONSTRAINTS` override, else the constraint's own
    /// `INITIALLY DEFERRED` (and only a `DEFERRABLE` constraint can defer).
    pub(crate) fn deferred_in(
        modes: &HashMap<String, bool>,
        name: &str,
        deferrable: bool,
        initially_deferred: bool,
    ) -> bool {
        deferrable && modes.get(name).copied().unwrap_or(initially_deferred)
    }

    /// Whether the constraint `name` is deferred in the session's current
    /// transaction (a write's check is skipped when it is).
    pub(crate) fn constraint_deferred(
        &self,
        session_id: &str,
        name: &str,
        deferrable: bool,
        initially_deferred: bool,
    ) -> bool {
        self.active_txns.read().get(session_id).is_some_and(|txn| {
            Self::deferred_in(&txn.constraint_modes, name, deferrable, initially_deferred)
        })
    }

    /// Notes a write under a deferred constraint, so the commit re-checks
    /// `table` before it goes through.
    pub(crate) fn note_deferred_write(&self, session_id: &str, table: nodus_catalog::TableId) {
        if let Some(txn) = self.active_txns.write().get_mut(session_id) {
            txn.deferred_tables.insert(table);
        }
    }

    /// Enforces every deferred constraint of the tables a transaction wrote,
    /// as PostgreSQL does when it commits: the violation surfaces then, and
    /// the whole transaction is lost.
    pub(crate) fn check_deferred_constraints(
        &self,
        ctx: &ExecutionContext,
        modes: &HashMap<String, bool>,
        tables: &std::collections::HashSet<nodus_catalog::TableId>,
    ) -> Result<()> {
        for table_id in tables {
            let Ok(table) = self.catalog_reader.get_table_by_id(*table_id) else {
                continue;
            };
            self.check_table_deferred(ctx, &table, modes)?;
        }
        Ok(())
    }

    /// The deferred constraints of one table, each checked against its rows.
    fn check_table_deferred(
        &self,
        ctx: &ExecutionContext,
        table: &nodus_catalog::TableDescriptor,
        modes: &HashMap<String, bool>,
    ) -> Result<()> {
        // Foreign keys first, as PostgreSQL's triggers fire in the order of
        // the columns that declared them (a transaction with several
        // pending violations may report another one than PostgreSQL does).
        for constraint in &table.constraints {
            let nodus_catalog::TableConstraint::ForeignKey {
                name,
                columns,
                foreign_table,
                deferrable,
                initially_deferred,
                ..
            } = constraint
            else {
                continue;
            };
            let name = name
                .clone()
                .unwrap_or_else(|| crate::referential::foreign_key_name(&table.name, columns));
            if !Self::deferred_in(modes, &name, *deferrable, *initially_deferred) {
                continue;
            }
            if let Some(reference) = self.resolve_reference(table, constraint)? {
                self.check_reference_holds(ctx, &reference)?;
            }
            let _ = foreign_table;
        }
        // A composite primary key is stored as one primary index per column;
        // the check covers the whole column tuple.
        let primary: Vec<nodus_catalog::IndexDescriptor> = table
            .indexes
            .iter()
            .filter(|i| i.index_type == nodus_catalog::IndexType::Primary)
            .cloned()
            .collect();
        if let Some(first) = primary.first()
            && Self::deferred_in(
                modes,
                &first.name,
                first.deferrable,
                first.initially_deferred,
            )
        {
            self.check_unique_holds(ctx, table, &first.name, &Self::pk_positions_declared(table))?;
        }
        for index in table.indexes.iter().filter(|i| {
            i.unique
                && i.index_type != nodus_catalog::IndexType::Primary
                && !crate::index_keys::has_expressions(i)
        }) {
            if !Self::deferred_in(
                modes,
                &index.name,
                index.deferrable,
                index.initially_deferred,
            ) {
                continue;
            }
            let positions: Vec<usize> = index
                .key_columns
                .iter()
                .filter_map(|key| table.columns.iter().position(|c| c.id == key.column_id))
                .collect();
            self.check_unique_holds(ctx, table, &index.name, &positions)?;
        }
        Ok(())
    }

    /// `SET CONSTRAINTS {ALL | names} {DEFERRED | IMMEDIATE}`: changes the
    /// timing of deferrable constraints for the rest of the transaction.
    /// `IMMEDIATE` also enforces them at once.
    pub(crate) fn exec_set_constraints(
        &self,
        ctx: &ExecutionContext,
        all: bool,
        names: Vec<String>,
        deferred: bool,
    ) -> Result<QueryOutput> {
        if !self.in_explicit_txn(&ctx.session_id) {
            self.notice(
                ctx,
                warning(
                    "SET CONSTRAINTS can only be used in transaction blocks",
                    "25P01",
                ),
            );
            return Ok(QueryOutput::tag("SET CONSTRAINTS"));
        }
        // Every deferrable constraint, by name: unique / primary keys and
        // foreign keys.
        let mut all_constraints: Vec<(String, bool, bool)> = Vec::new();
        for table in self.catalog_reader.list_all_tables("default")? {
            for index in table.indexes.iter().filter(|i| i.deferrable) {
                all_constraints.push((
                    index.name.clone(),
                    index.deferrable,
                    index.initially_deferred,
                ));
            }
            for constraint in &table.constraints {
                if let nodus_catalog::TableConstraint::ForeignKey {
                    name,
                    columns,
                    deferrable,
                    initially_deferred,
                    ..
                } = constraint
                    && *deferrable
                {
                    let name = name.clone().unwrap_or_else(|| {
                        crate::referential::foreign_key_name(&table.name, columns)
                    });
                    all_constraints.push((name, *deferrable, *initially_deferred));
                }
            }
        }
        let targets: Vec<(String, bool, bool)> = if all {
            all_constraints
        } else {
            let mut targets = Vec::new();
            for name in &names {
                let short = name.rsplit('.').next().unwrap_or(name).to_string();
                match all_constraints.iter().find(|(n, _, _)| *n == short) {
                    Some(found) => targets.push(found.clone()),
                    None => {
                        // A constraint that exists but cannot defer has its
                        // own refusal.
                        let exists = self.constraint_exists(&short)?;
                        if exists {
                            anyhow::bail!("constraint \"{short}\" is not deferrable");
                        }
                        anyhow::bail!("constraint \"{short}\" does not exist");
                    }
                }
            }
            targets
        };
        // `IMMEDIATE` enforces the constraints at once.
        if !deferred {
            for (name, deferrable, initially_deferred) in &targets {
                let _ = deferrable;
                let _ = initially_deferred;
                self.check_constraint_named(ctx, name)?;
            }
        }
        if let Some(txn) = self.active_txns.write().get_mut(&ctx.session_id) {
            for (name, _, _) in &targets {
                txn.constraint_modes.insert(name.clone(), deferred);
            }
        }
        Ok(QueryOutput::tag("SET CONSTRAINTS"))
    }

    /// Whether any constraint of the catalog is named `name` (a unique /
    /// primary key index or a foreign key).
    fn constraint_exists(&self, name: &str) -> Result<bool> {
        Ok(self
            .catalog_reader
            .list_all_tables("default")?
            .iter()
            .any(|table| {
                table.indexes.iter().any(|i| i.name == name)
                    || table.constraints.iter().any(|c| {
                        matches!(c, nodus_catalog::TableConstraint::ForeignKey { .. })
                            && c.effective_name(&table.name) == name
                    })
            }))
    }

    /// Enforces the constraint `name` over its table's rows at once
    /// (`SET CONSTRAINTS ... IMMEDIATE`).
    fn check_constraint_named(&self, ctx: &ExecutionContext, name: &str) -> Result<()> {
        for table in self.catalog_reader.list_all_tables("default")? {
            let named = table.indexes.iter().any(|i| i.unique && i.name == name)
                || table.constraints.iter().any(|c| {
                    matches!(c, nodus_catalog::TableConstraint::ForeignKey { .. })
                        && c.effective_name(&table.name) == name
                });
            if named {
                return self.check_table_named(ctx, &table, name);
            }
        }
        Ok(())
    }

    /// One table's rows against the constraint `name` of it.
    fn check_table_named(
        &self,
        ctx: &ExecutionContext,
        table: &nodus_catalog::TableDescriptor,
        name: &str,
    ) -> Result<()> {
        if table
            .indexes
            .iter()
            .any(|i| i.index_type == nodus_catalog::IndexType::Primary && i.name == name)
        {
            return self.check_unique_holds(ctx, table, name, &Self::pk_positions_declared(table));
        }
        if let Some(index) = table
            .indexes
            .iter()
            .find(|i| i.unique && i.name == name && !crate::index_keys::has_expressions(i))
        {
            let positions: Vec<usize> = index
                .key_columns
                .iter()
                .filter_map(|key| table.columns.iter().position(|c| c.id == key.column_id))
                .collect();
            return self.check_unique_holds(ctx, table, &index.name, &positions);
        }
        for constraint in &table.constraints {
            if matches!(
                constraint,
                nodus_catalog::TableConstraint::ForeignKey { .. }
            ) && constraint.effective_name(&table.name) == name
                && let Some(reference) = self.resolve_reference(table, constraint)?
            {
                return self.check_reference_holds(ctx, &reference);
            }
        }
        Ok(())
    }

    pub(crate) fn exec_commit(&self, ctx: &ExecutionContext) -> Result<QueryOutput> {
        if self.active_txns.read().get(&ctx.session_id).is_none() {
            self.notice(ctx, warning("there is no transaction in progress", "25P01"));
            return Ok(QueryOutput::tag("COMMIT"));
        }
        // Deferred constraints are enforced here, while the transaction's
        // own writes are still visible to the checks: a violation fails the
        // commit, and the transaction is lost, as in PostgreSQL.
        let (modes, tables) = {
            let guard = self.active_txns.read();
            let txn = guard.get(&ctx.session_id).expect("checked above");
            (txn.constraint_modes.clone(), txn.deferred_tables.clone())
        };
        let check = self
            .check_deferred_constraints(ctx, &modes, &tables)
            .and_then(|()| self.apply_on_commit(ctx));
        let txn = self
            .active_txns
            .write()
            .remove(&ctx.session_id)
            .expect("checked above");
        if let Err(error) = check {
            self.restore_temp(&ctx.session_id, txn.temp_before);
            self.restore_settings(ctx, txn.settings_before.clone());
            self.advisory.end_transaction(&ctx.session_id);
            self.end_transaction_cursors(&ctx.session_id, txn.txn_id, false);
            self.end_transaction_large_objects(&ctx.session_id);
            let _ = self.txn.abort_txn(txn.txn_id);
            let _ = self.kv.abort(txn.txn_id);
            return Err(error);
        }
        // A `SET LOCAL` and transaction-level advisory locks end with the
        // transaction.
        self.restore_settings(ctx, txn.local_settings.clone());
        self.advisory.end_transaction(&ctx.session_id);
        self.commit_sql_transaction(txn.txn_id, true)
            .inspect_err(|_| self.restore_temp(&ctx.session_id, txn.temp_before.clone()))?;
        self.end_transaction_cursors(&ctx.session_id, txn.txn_id, true);
        self.end_transaction_large_objects(&ctx.session_id);
        self.deliver_notifications(&ctx.session_id, txn.pending_notifications.clone());
        Ok(QueryOutput::tag("COMMIT"))
    }

    /// Puts settings back to the values a transaction saved. A custom
    /// setting (`myapp.x`) once set stays defined, as empty.
    fn restore_settings(&self, ctx: &ExecutionContext, saved: HashMap<String, Option<String>>) {
        for (key, value) in saved {
            let value = match value {
                None if key.contains('.') => Some(String::new()),
                other => other,
            };
            self.store_setting(&ctx.session_id, &key, value);
        }
    }

    /// Stores a session's setting (`None` returns it to the built-in
    /// default) and notes a change the client is told of.
    fn store_setting(&self, session_id: &str, key: &str, value: Option<String>) {
        {
            let mut guard = self.session_vars.write();
            let vars = guard.entry(session_id.to_string()).or_default();
            match value {
                Some(value) => vars.insert(key.to_string(), value),
                None => vars.remove(key),
            };
        }
        if let Some(name) = crate::session_vars::reported_name(key) {
            let value = self.setting_value(session_id, key).unwrap_or_default();
            let mut changes = self.parameter_changes.lock();
            let changes = changes.entry(session_id.to_string()).or_default();
            changes.retain(|(n, _)| n != name);
            changes.push((name.to_string(), value));
        }
    }

    /// A setting's value in the session: set, or its default.
    pub(crate) fn setting_value(&self, session_id: &str, key: &str) -> Option<String> {
        self.session_vars
            .read()
            .get(session_id)
            .and_then(|vars| vars.get(key))
            .cloned()
            .or_else(|| crate::session_vars::default_session_var(key).map(str::to_owned))
    }

    /// Changes a setting, noting in an explicit transaction what to put back
    /// when it rolls back (and, for `SET LOCAL`, when it commits).
    pub(crate) fn change_setting(
        &self,
        ctx: &ExecutionContext,
        key: &str,
        value: Option<String>,
        local: bool,
    ) {
        let before = self
            .session_vars
            .read()
            .get(&ctx.session_id)
            .and_then(|vars| vars.get(key))
            .cloned();
        if let Some(txn) = self
            .active_txns
            .write()
            .get_mut(&ctx.session_id)
            .filter(|t| t.in_block())
        {
            txn.settings_before
                .entry(key.to_string())
                .or_insert_with(|| before.clone());
            if local {
                txn.local_settings.entry(key.to_string()).or_insert(before);
            } else {
                txn.local_settings.remove(key);
            }
        }
        self.store_setting(&ctx.session_id, key, value);
    }

    /// The value `RESET` returns a setting to: the session's at connection,
    /// else the built-in default (a custom setting's is empty).
    fn reset_value(&self, session_id: &str, key: &str) -> Option<String> {
        self.session_resets
            .read()
            .get(session_id)
            .and_then(|resets| resets.get(key))
            .cloned()
            .or_else(|| key.contains('.').then(String::new))
    }

    fn in_explicit_txn(&self, session_id: &str) -> bool {
        self.active_txns
            .read()
            .get(session_id)
            .is_some_and(|t| t.explicit)
    }

    /// A snapshot taken after a writer receives its commit timestamp must see
    /// the published writes. Writers share the fence so storage can group them.
    pub(crate) fn commit_sql_transaction(&self, txn_id: TxnId, writes: bool) -> Result<()> {
        let _publication = self.snapshot_publication.read();
        let commit_ts = self.commit_or_release(txn_id)?;
        if writes {
            self.session_catalog.publish(txn_id, commit_ts, || {
                self.commit_released_txn(txn_id, commit_ts)
            })?;
        }
        Ok(())
    }

    /// Runs the commit-time conflict check. A losing transaction is dropped by
    /// the manager, so its storage intents must be released here: left behind,
    /// they would block every later write to those keys.
    pub(crate) fn commit_or_release(&self, txn_id: TxnId) -> Result<Timestamp> {
        self.txn.commit_with_storage(txn_id, self.kv.as_ref()).inspect_err(|_| {
            if let Err(error) = self.kv.abort(txn_id) {
                tracing::warn!(?txn_id, %error, "failed to release intents of a txn that lost the commit check");
            }
        })
    }

    /// Commits the storage intents of a transaction `commit_or_release` has
    /// already marked committed. If the storage commit fails (e.g. a Raft
    /// submit that never landed), a best-effort abort releases the intents
    /// instead of leaking them: left pending, they would block every later
    /// write to those keys and stall snapshot builds. The abort can itself
    /// fail under the same outage; that is logged. The client-facing error is
    /// returned unchanged.
    pub(crate) fn commit_released_txn(&self, txn_id: TxnId, commit_ts: Timestamp) -> Result<()> {
        self.kv.commit(txn_id, commit_ts).inspect_err(|_| {
            if let Err(error) = self.kv.abort(txn_id) {
                tracing::warn!(?txn_id, %error, "failed to release intents after a storage commit failure");
            }
        })?;
        self.stats.committed();
        Ok(())
    }

    pub(crate) fn exec_rollback(&self, ctx: &ExecutionContext) -> Result<QueryOutput> {
        let Some(txn) = self.active_txns.write().remove(&ctx.session_id) else {
            self.notice(ctx, warning("there is no transaction in progress", "25P01"));
            return Ok(QueryOutput::tag("ROLLBACK"));
        };
        self.stats.rolled_back();
        self.restore_temp(&ctx.session_id, txn.temp_before);
        // Settings changed in the transaction go back.
        self.restore_settings(ctx, txn.settings_before.clone());
        self.advisory.end_transaction(&ctx.session_id);
        self.end_transaction_cursors(&ctx.session_id, txn.txn_id, false);
        self.end_transaction_large_objects(&ctx.session_id);
        let manager_abort = self.txn.abort_txn(txn.txn_id);
        let storage_abort = self.kv.abort(txn.txn_id);
        manager_abort?;
        storage_abort?;
        Ok(QueryOutput::tag("ROLLBACK"))
    }

    /// `COMMIT AND CHAIN` / `ROLLBACK AND CHAIN`: ends the transaction and
    /// starts another with its access mode and isolation level.
    pub(crate) fn exec_chain(&self, ctx: &ExecutionContext, rollback: bool) -> Result<QueryOutput> {
        let command = if rollback { "ROLLBACK" } else { "COMMIT" };
        let Some((read_only, isolation)) = self
            .active_txns
            .read()
            .get(&ctx.session_id)
            .filter(|t| t.explicit)
            .map(|t| (t.read_only, t.isolation.clone()))
        else {
            anyhow::bail!("{command} AND CHAIN can only be used in transaction blocks");
        };
        if rollback {
            self.exec_rollback(ctx)?;
        } else {
            self.exec_commit(ctx)?;
        }
        self.exec_begin(ctx, Some(read_only), Some(isolation))?;
        Ok(QueryOutput::tag(command))
    }

    /// `SET TRANSACTION` (of the current transaction, before its first
    /// query) and `SET SESSION CHARACTERISTICS AS TRANSACTION` (of later ones).
    pub(crate) fn exec_set_transaction(
        &self,
        ctx: &ExecutionContext,
        read_only: Option<bool>,
        isolation: Option<String>,
        session: bool,
    ) -> Result<QueryOutput> {
        if let Some(level) = &isolation {
            crate::session_vars::check_isolation(level).map_err(|e| anyhow::anyhow!(e))?;
        }
        if session {
            if let Some(read_only) = read_only {
                let value = if read_only { "on" } else { "off" };
                self.change_setting(
                    ctx,
                    "default_transaction_read_only",
                    Some(value.into()),
                    false,
                );
            }
            if let Some(isolation) = isolation {
                self.change_setting(ctx, "default_transaction_isolation", Some(isolation), false);
            }
            return Ok(QueryOutput::tag("SET"));
        }
        let mut guard = self.active_txns.write();
        let Some(txn) = guard.get_mut(&ctx.session_id).filter(|t| t.in_block()) else {
            drop(guard);
            self.notice(
                ctx,
                warning(
                    "SET TRANSACTION can only be used in transaction blocks",
                    "25P01",
                ),
            );
            return Ok(QueryOutput::tag("SET"));
        };
        if txn.queried && isolation.as_ref().is_some_and(|i| *i != txn.isolation) {
            return Err(crate::error_fields::DbError::new(
                "SET TRANSACTION ISOLATION LEVEL must be called before any query",
            )
            .code("25001")
            .into());
        }
        if txn.queried && read_only == Some(false) && txn.read_only {
            anyhow::bail!("transaction read-write mode must be set before any query");
        }
        if let Some(read_only) = read_only {
            txn.read_only = read_only;
        }
        if let Some(isolation) = isolation {
            txn.isolation = isolation;
        }
        Ok(QueryOutput::tag("SET"))
    }

    /// `RESET name` / `RESET ALL`: back to the session's values at connection.
    pub(crate) fn exec_reset_variable(
        &self,
        ctx: &ExecutionContext,
        variable: Option<String>,
    ) -> Result<QueryOutput> {
        let keys: Vec<String> = match variable {
            Some(name) => {
                let key = name.trim().to_ascii_lowercase();
                crate::session_vars::set_action(&key, "DEFAULT").map_err(|e| anyhow::anyhow!(e))?;
                vec![key]
            }
            None => {
                let mut keys: Vec<String> = self
                    .session_vars
                    .read()
                    .get(&ctx.session_id)
                    .map(|vars| vars.keys().cloned().collect())
                    .unwrap_or_default();
                keys.sort();
                keys
            }
        };
        for key in keys {
            let value = self.reset_value(&ctx.session_id, &key);
            self.change_setting(ctx, &key, value, false);
        }
        Ok(QueryOutput::tag("RESET"))
    }

    pub(crate) fn exec_savepoint(
        &self,
        ctx: &ExecutionContext,
        name: String,
    ) -> Result<QueryOutput> {
        let mut guard = self.active_txns.write();
        let txn = guard
            .get_mut(&ctx.session_id)
            .filter(|txn| txn.explicit)
            .ok_or_else(|| -> anyhow::Error {
                crate::error_fields::DbError::new(
                    "SAVEPOINT can only be used in transaction blocks",
                )
                .code("25P01")
                .into()
            })?;
        txn.savepoints.push(SavepointState {
            catalog: txn.catalog.snapshot()?,
            temp: self.temp_relations.lock().get(&ctx.session_id).cloned(),
            name,
            write_log_len: txn.write_log.len(),
            overlay: txn.overlay.clone(),
        });
        Ok(QueryOutput::tag("SAVEPOINT"))
    }

    pub(crate) fn exec_rollback_to_savepoint(
        &self,
        ctx: &ExecutionContext,
        name: String,
    ) -> Result<QueryOutput> {
        let (txn_id, affected, snapshot, keep_len, keep_savepoints, view, catalog, temp) = {
            let guard = self.active_txns.read();
            let txn = guard
                .get(&ctx.session_id)
                .filter(|txn| txn.explicit)
                .ok_or_else(|| -> anyhow::Error {
                    crate::error_fields::DbError::new(
                        "ROLLBACK TO SAVEPOINT can only be used in transaction blocks",
                    )
                    .code("25P01")
                    .into()
                })?;
            let savepoint_idx = txn
                .savepoints
                .iter()
                .rposition(|savepoint| savepoint.name.eq_ignore_ascii_case(&name))
                .ok_or_else(|| anyhow::anyhow!("savepoint \"{}\" does not exist", name))?;
            let savepoint = txn.savepoints[savepoint_idx].clone();
            let affected = txn.write_log[savepoint.write_log_len..].to_vec();
            (
                txn.txn_id,
                affected,
                savepoint.overlay,
                savepoint.write_log_len,
                savepoint_idx + 1,
                txn.catalog.clone(),
                savepoint.catalog,
                savepoint.temp,
            )
        };

        if !affected.is_empty() {
            self.kv.check_savepoint_repair()?;
        }
        self.restore_temp(&ctx.session_id, temp);
        self.session_catalog
            .restore_savepoint(txn_id, &view, catalog)?;
        let mut unique_keys = affected;
        unique_keys.sort();
        unique_keys.dedup();
        let use_v6_clear =
            !unique_keys.is_empty() && self.session_catalog.writer.transactional_ddl()?;
        for key in unique_keys {
            let replacement = match snapshot.get(&key) {
                Some(Some(value)) => IntentReplacement::Put(Bytes::from(value.clone())),
                Some(None) => IntentReplacement::Delete,
                None if use_v6_clear => {
                    self.kv.clear_intent_v6(txn_id, Bytes::from(key))?;
                    continue;
                }
                None => IntentReplacement::Clear,
            };
            self.kv
                .replace_intent(txn_id, Bytes::from(key), replacement)?;
        }

        let mut guard = self.active_txns.write();
        if let Some(txn) = guard.get_mut(&ctx.session_id) {
            txn.overlay = snapshot;
            txn.write_log.truncate(keep_len);
            txn.savepoints.truncate(keep_savepoints);
        }
        Ok(QueryOutput::tag("ROLLBACK"))
    }

    pub(crate) fn exec_release_savepoint(
        &self,
        ctx: &ExecutionContext,
        name: String,
    ) -> Result<QueryOutput> {
        let mut guard = self.active_txns.write();
        let txn = guard
            .get_mut(&ctx.session_id)
            .filter(|txn| txn.explicit)
            .ok_or_else(|| -> anyhow::Error {
                crate::error_fields::DbError::new(
                    "RELEASE SAVEPOINT can only be used in transaction blocks",
                )
                .code("25P01")
                .into()
            })?;
        let savepoint_idx = txn
            .savepoints
            .iter()
            .rposition(|savepoint| savepoint.name.eq_ignore_ascii_case(&name))
            .ok_or_else(|| anyhow::anyhow!("savepoint \"{}\" does not exist", name))?;
        txn.savepoints.truncate(savepoint_idx);
        Ok(QueryOutput::tag("RELEASE"))
    }

    pub(crate) fn exec_lock_table(
        &self,
        ctx: &ExecutionContext,
        _tables: Vec<String>,
    ) -> Result<QueryOutput> {
        if !self.in_transaction_block(ctx) {
            anyhow::bail!("LOCK TABLE can only be used in transaction blocks");
        }
        Err(
            crate::error_fields::DbError::new("LOCK TABLE is not supported")
                .code("0A000")
                .into(),
        )
    }

    /// `LISTEN channel`.
    pub(crate) fn exec_listen(
        &self,
        ctx: &ExecutionContext,
        channel: String,
    ) -> Result<QueryOutput> {
        self.listeners
            .write()
            .entry(ctx.session_id.clone())
            .or_default()
            .insert(channel);
        Ok(QueryOutput::tag("LISTEN"))
    }

    /// `UNLISTEN channel` / `UNLISTEN *`.
    pub(crate) fn exec_unlisten(
        &self,
        ctx: &ExecutionContext,
        channel: Option<String>,
    ) -> Result<QueryOutput> {
        let mut listeners = self.listeners.write();
        match channel {
            Some(channel) => {
                if let Some(channels) = listeners.get_mut(&ctx.session_id) {
                    channels.remove(&channel);
                }
            }
            None => {
                listeners.remove(&ctx.session_id);
            }
        }
        Ok(QueryOutput::tag("UNLISTEN"))
    }

    /// `NOTIFY channel, payload`.
    pub(crate) fn exec_notify(
        &self,
        ctx: &ExecutionContext,
        channel: String,
        payload: String,
    ) -> Result<QueryOutput> {
        if payload.len() >= 8000 {
            anyhow::bail!("payload string too long");
        }
        self.queue_notifications(ctx, vec![(channel, payload)]);
        Ok(QueryOutput::tag("NOTIFY"))
    }

    /// `PREPARE`: keeps the statement for the session, by name.
    pub(crate) fn exec_prepare(
        &self,
        ctx: &ExecutionContext,
        name: String,
        param_types: Vec<String>,
        statement: String,
    ) -> Result<QueryOutput> {
        // Parameters without a declared type take the type their use shows.
        let inferred = self
            .infer_sql_parameters(ctx, &statement)
            .unwrap_or_default();
        let declared_types = param_types.clone();
        let param_types: Vec<String> = (0..param_types.len().max(inferred.len()))
            .map(|i| {
                param_types
                    .get(i)
                    .cloned()
                    .or_else(|| inferred.get(i).cloned().flatten())
                    .unwrap_or_else(|| "text".to_string())
            })
            .collect();
        let mut prepared = self.prepared.lock();
        let session = prepared.entry(ctx.session_id.clone()).or_default();
        if session.contains_key(&name) {
            anyhow::bail!("prepared statement \"{name}\" already exists");
        }
        session.insert(
            name,
            crate::PreparedStatement {
                statement,
                param_types,
                declared_types,
                prepared_at: session_env::wall_micros(),
                executions: 0,
            },
        );
        Ok(QueryOutput::tag("PREPARE"))
    }

    /// `EXECUTE`: plans a prepared statement with the parameters (of its
    /// declared types) and runs it.
    pub(crate) fn exec_execute(
        &self,
        ctx: &ExecutionContext,
        name: String,
        params: Vec<ScalarExpr>,
    ) -> Result<QueryOutput> {
        let (statement, param_types) = {
            let mut prepared = self.prepared.lock();
            let found = prepared
                .get_mut(&ctx.session_id)
                .and_then(|session| session.get_mut(&name))
                .ok_or_else(|| anyhow::anyhow!("prepared statement \"{name}\" does not exist"))?;
            found.executions += 1;
            (found.statement.clone(), found.param_types.clone())
        };
        if !param_types.is_empty() && params.len() != param_types.len() {
            anyhow::bail!("wrong number of parameters for prepared statement \"{name}\"");
        }
        let mut values = Vec::with_capacity(params.len());
        for (i, param) in params.iter().enumerate() {
            let value = self.eval_expr(ctx, param, &[], &[]);
            crate::eval_error::check()?;
            values.push(match param_types.get(i) {
                Some(ty) => crate::planner::try_cast(value, ty).map_err(|e| anyhow::anyhow!(e))?,
                None => value,
            });
        }
        let statements = nodus_sql::parse_sql(&statement)?;
        let stmt = statements
            .first()
            .ok_or_else(|| anyhow::anyhow!("prepared statement \"{name}\" is empty"))?;
        let plan = crate::planner::plan_statement(stmt, &values)?;
        self.execute_logical_inner(ctx, plan)
    }

    /// `DEALLOCATE name` / `DEALLOCATE ALL`.
    pub(crate) fn exec_deallocate(
        &self,
        ctx: &ExecutionContext,
        name: Option<String>,
    ) -> Result<QueryOutput> {
        let mut prepared = self.prepared.lock();
        match name {
            Some(name) => {
                let removed = prepared
                    .get_mut(&ctx.session_id)
                    .and_then(|session| session.remove(&name));
                if removed.is_none() {
                    anyhow::bail!("prepared statement \"{name}\" does not exist");
                }
                Ok(QueryOutput::tag("DEALLOCATE"))
            }
            None => {
                prepared.remove(&ctx.session_id);
                Ok(QueryOutput::tag("DEALLOCATE ALL"))
            }
        }
    }

    /// `SHOW name` (and `SHOW ALL`): the session's value, else the default;
    /// the transaction's access mode and isolation level from it.
    pub(crate) fn exec_show_variable(
        &self,
        ctx: &ExecutionContext,
        variable: String,
    ) -> Result<QueryOutput> {
        let key = variable.trim().to_ascii_lowercase();
        if key == "all" {
            let rows = crate::session_vars::settings_table()
                .iter()
                .map(|info| Row {
                    values: vec![
                        Value::Text(info.name.to_string()),
                        Value::Text(
                            self.setting_value(&ctx.session_id, &info.name.to_ascii_lowercase())
                                .unwrap_or_default(),
                        ),
                        Value::Text(info.short_desc.to_string()),
                    ],
                })
                .collect();
            return Ok(QueryOutput {
                columns: vec!["name".into(), "setting".into(), "description".into()],
                types: vec!["TEXT".into(), "TEXT".into(), "TEXT".into()],
                rows,
                tag: "SHOW".into(),
            });
        }
        let txn_value = self
            .active_txns
            .read()
            .get(&ctx.session_id)
            .and_then(|txn| match key.as_str() {
                "transaction_read_only" => {
                    Some(if txn.read_only { "on" } else { "off" }.to_string())
                }
                "transaction_isolation" => Some(txn.isolation.clone()),
                _ => None,
            });
        let value = txn_value
            .or_else(|| self.setting_value(&ctx.session_id, &key))
            .ok_or_else(|| anyhow::anyhow!("unrecognized configuration parameter \"{key}\""))?;
        let column = crate::session_vars::setting_info(&key).map_or_else(
            || crate::session_vars::setting_display_name(&variable),
            |info| info.name.to_string(),
        );
        Ok(QueryOutput {
            columns: vec![column],
            types: vec!["TEXT".to_string()],
            rows: vec![Row {
                values: vec![Value::Text(value)],
            }],
            tag: "SHOW".into(),
        })
    }

    /// `SET name = value` / `SET LOCAL ...`: checked as PostgreSQL checks it,
    /// and undone when a transaction it ran in rolls back (a `SET LOCAL`
    /// also when it commits).
    pub(crate) fn exec_set_variable(
        &self,
        ctx: &ExecutionContext,
        variable: String,
        value: String,
        local: bool,
    ) -> Result<QueryOutput> {
        let key = variable.trim().to_ascii_lowercase();
        // The transaction's own characteristics.
        match key.as_str() {
            "transaction_isolation" => {
                let level = match crate::session_vars::set_action(&key, &value)
                    .map_err(|e| anyhow::anyhow!(e))?
                {
                    crate::session_vars::SetAction::Set(level) => level,
                    crate::session_vars::SetAction::Reset => self
                        .session_vars
                        .read()
                        .get(&ctx.session_id)
                        .and_then(|v| v.get("default_transaction_isolation"))
                        .cloned()
                        .unwrap_or_else(|| "read committed".into()),
                };
                return self.exec_set_transaction(ctx, None, Some(level), false);
            }
            "transaction_read_only" => {
                let value = crate::session_vars::normalize_var_value(&value).to_ascii_lowercase();
                let read_only = matches!(value.as_str(), "on" | "true" | "yes" | "1");
                return self.exec_set_transaction(ctx, Some(read_only), None, false);
            }
            _ => {}
        }
        let action =
            crate::session_vars::set_action(&key, &value).map_err(|e| anyhow::anyhow!(e))?;
        if local && !self.in_explicit_txn(&ctx.session_id) {
            self.notice(
                ctx,
                warning("SET LOCAL can only be used in transaction blocks", "25P01"),
            );
            return Ok(QueryOutput::tag("SET"));
        }
        let value = match action {
            crate::session_vars::SetAction::Set(value) => Some(value),
            crate::session_vars::SetAction::Reset => self.reset_value(&ctx.session_id, &key),
        };
        self.change_setting(ctx, &key, value, local);
        Ok(QueryOutput::tag("SET"))
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;

    #[test]
    fn remote_clock_is_observed_before_cut_and_later_publication_cannot_advance_it() {
        let txn = nodus_txn::MemTxnManager::new();
        let remote = txn.clock_now() + 5_000_000_000;
        let later = remote + 5_000_000_000;
        let mut calls = 0;
        let cut = published_snapshot_cut(
            &txn,
            || {
                calls += 1;
                txn.observe_timestamp(if calls == 1 { remote } else { later });
                Ok(u64::MAX)
            },
            || Ok(remote + 1024),
        )
        .unwrap();
        assert_eq!(calls, 2);
        assert!(cut >= remote + 1024 && cut < later);
        assert!(txn.clock_now() >= later);

        for bounds in [[100, u64::MAX], [u64::MAX, 100]] {
            let mut bounds = bounds.into_iter();
            assert_eq!(
                published_snapshot_cut(&txn, || Ok(bounds.next().unwrap()), || Ok(0)).unwrap(),
                100
            );
        }
    }
}
