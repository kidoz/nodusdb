//! Turn constraint dependencies into concrete MVCC write conflicts. A claim
//! is always a deletion of a reserved key, never a row or a lookup index.
//! No backfill is required: the existing index/row checks handle committed
//! data and the deletion's version detects stale snapshots. This uses the
//! ordinary intent, savepoint, rollback and transaction-participant paths.
use crate::referential::Reference;
use crate::{ExecutionContext, MemExecutor, Value, render};
use anyhow::Result;
use nodus_catalog::{IndexType, TableDescriptor};
use sha2::{Digest, Sha256};

impl MemExecutor {
    fn claim_constraint(&self, session: &str, domain: &str, key: &[Value]) -> Result<()> {
        // Length delimiting avoids collisions across composite boundaries.
        // Equal numbers must contend even when their stored scale differs.
        let mut digest = Sha256::new();
        for part in key {
            let text = match part {
                Value::Null => {
                    digest.update(u64::MAX.to_be_bytes());
                    continue;
                }
                Value::Float(x) if *x == 0.0 => "0".to_owned(),
                _ => render(&crate::value::key_form(part)),
            };
            digest.update((text.len() as u64).to_be_bytes());
            digest.update(text.as_bytes());
        }
        let guard = format!(
            "constraint:v1:{domain}:{:x}",
            bytes::Bytes::copy_from_slice(&digest.finalize())
        );
        self.delete_row(session, guard)
    }

    pub(super) fn claim_unique_keys(
        &self,
        ctx: &ExecutionContext,
        tbl: &TableDescriptor,
        row: &[Value],
        names: &[String],
    ) -> Result<()> {
        for idx in tbl
            .indexes
            .iter()
            .filter(|i| i.unique && i.index_type != IndexType::Primary)
        {
            if let Some(predicate) = &idx.predicate {
                let filter = self.index_predicate(&predicate.sql)?;
                if self.eval_filter(ctx, row, names, &tbl.columns, Some(&filter)) != Some(true) {
                    continue;
                }
            }
            let mut key = Self::row_key_values(tbl, idx, row);
            if !idx.nulls_not_distinct && key.iter().any(|v| matches!(v, Value::Null)) {
                continue;
            }
            // Overlapping periods have different endpoints. Serialize the
            // equality partition, never just the exact range.
            if let Some(period) = idx.period
                && let Some(i) = idx.key_columns.iter().position(|k| k.column_id == period)
            {
                key.remove(i);
            }
            self.claim_constraint(&ctx.session_id, &format!("unique:{}", idx.id), &key)?;
        }
        let pk = Self::pk_positions_declared(tbl);
        if let Some(mut key) = crate::constraints::key_tuple(row, &pk) {
            let period = tbl
                .indexes
                .iter()
                .filter(|i| i.index_type == IndexType::Primary)
                .find_map(|i| Self::period_position(tbl, i));
            // Ordinary primary keys already share the row key.
            if period.is_some()
                || key
                    .iter()
                    .any(|v| matches!(v, Value::Numeric(_) | Value::Float(_) | Value::Array(_)))
            {
                if let Some(i) = period.and_then(|p| pk.iter().position(|&x| x == p)) {
                    key.remove(i);
                }
                self.claim_constraint(&ctx.session_id, &format!("primary:{}", tbl.id), &key)?;
            }
        }
        Ok(())
    }

    pub(super) fn claim_reference(
        &self,
        session: &str,
        reference: &Reference,
        key: &[Value],
    ) -> Result<()> {
        let domain = format!(
            "fk:{}:{}:{}",
            reference.parent.id, reference.child.id, reference.name
        );
        let parts = if reference.period {
            &key[..key.len().saturating_sub(1)]
        } else {
            key
        };
        self.claim_constraint(session, &domain, parts)
    }
}
