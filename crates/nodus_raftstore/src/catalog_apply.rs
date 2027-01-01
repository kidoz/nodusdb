//! Catalog state-machine outcomes and transaction publication.
use super::*;
use nodus_catalog::CatalogWriter;

pub(super) fn apply_classic(
    sm: &StateMachine,
    cmd: &ShardCommand,
    log: LogId<u64>,
) -> anyhow::Result<Option<ShardResponse>> {
    let (cmd, timestamp) = match cmd {
        ShardCommand::CatalogMutationV6 {
            timestamp,
            mutation,
        } => (mutation.as_ref(), Some(*timestamp)),
        _ => (cmd, None),
    };
    let reader = sm.catalog_reader.as_ref();
    let run = |mutation: &mut dyn FnMut(&dyn CatalogWriter) -> anyhow::Result<()>| {
        let writer = sm
            .catalog_writer
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("catalog mutation requires a catalog"))?;
        if let Some(kv) = &sm.kv {
            let level = upgrade::read(kv.as_ref())?.cluster_version;
            let transactional = level >= upgrade::TRANSACTIONAL_DDL_LEVEL;
            if level >= upgrade::READ_FENCE_LEVEL
                && let Some(ts) = timestamp
                && ts <= nodus_storage_api::catalog::read_fence(kv.as_ref())?
            {
                return Ok(Some(ShardResponse {
                    success: false,
                    error: Some(txn_authority::FENCE_CONFLICT.into()),
                }));
            }
            if transactional != timestamp.is_some() {
                return Ok(Some(ShardResponse {
                    success: false,
                    error: Some(
                        "catalog command does not match finalized cluster version; retry".into(),
                    ),
                }));
            }
        }
        if let Some(kv) = &sm.kv
            && (kv.key_has_intent(SQL_STATE_KEY)? || kv.has_pending_intents(WRITER_PREFIX)?)
        {
            return Ok(Some(ShardResponse {
                success: false,
                error: Some("catalog write conflict; retry transaction".into()),
            }));
        }
        let result = writer.apply_raft_mutation(
            (log.leader_id.term, log.leader_id.node_id, log.index),
            timestamp,
            mutation,
        )?;
        Ok(Some(ShardResponse {
            success: result.is_ok(),
            error: result.err(),
        }))
    };
    use ShardCommand::*;
    match cmd {
        CreateDatabase(req) => run(&mut |w| {
            if database_create_already_applied(reader, req) {
                return Ok(());
            }
            w.create_database(req.clone()).map(|_| ())
        }),
        CreateSchema(req) => run(&mut |w| {
            if schema_create_already_applied(reader, req) {
                return Ok(());
            }
            w.create_schema(req.clone()).map(|_| ())
        }),
        CreateTable(req) => run(&mut |w| {
            if table_create_already_applied(reader, req) {
                return Ok(());
            }
            w.create_table(req.clone()).map(|_| ())
        }),
        DropTable(id) => run(&mut |w| w.drop_table(*id)),
        DropSchema(id) => run(&mut |w| w.drop_schema(*id)),
        SetSchemaOwner { id, owner_role_id } => {
            run(&mut |w| w.set_schema_owner(*id, *owner_role_id))
        }
        GrantPrivileges(req) => run(&mut |w| w.grant_privileges(req.clone()).map(|_| ())),
        RevokePrivileges(req) => run(&mut |w| w.revoke_privileges(req.clone())),
        UpdateTableDescriptor(req) => {
            run(&mut |w| w.update_table_descriptor(req.clone()).map(|_| ()))
        }
        CreateRole(req) => run(&mut |w| w.create_role(req.clone()).map(|_| ())),
        GrantPrivilege(req) => run(&mut |w| w.grant_privilege(req.clone()).map(|_| ())),
        RevokePrivilege(req) => run(&mut |w| w.revoke_privilege(req.clone())),
        AddRoleMember(req) => run(&mut |w| w.add_role_member(req.clone())),
        RemoveRoleMember(req) => run(&mut |w| w.remove_role_member(req.clone())),
        UpdatePrincipal(req) => run(&mut |w| w.update_principal(req.clone()).map(|_| ())),
        DropPrincipal(id) => run(&mut |w| w.drop_principal(*id)),
        UpdateIndexState {
            table_id,
            index_id,
            state,
        } => run(&mut |w| w.update_index_state(*table_id, *index_id, state.clone())),
        ImportCatalogSnapshot(snapshot) => run(&mut |w| w.import_snapshot(snapshot.clone())),
        _ if timestamp.is_some() => Ok(Some(ShardResponse {
            success: false,
            error: Some("expected a catalog mutation".into()),
        })),
        _ => Ok(None),
    }
}

pub(super) use nodus_storage_api::catalog::{
    LAST_WRITE_KEY, READ_AT_PREFIX, READ_FENCE_KEY, SQL_STATE_KEY, WRITER_PREFIX, writer_key,
};

fn reserved(key: &[u8]) -> bool {
    key == snapshots::CATALOG_KEY
        || key == SQL_STATE_KEY
        || key == READ_FENCE_KEY
        || key == LAST_WRITE_KEY
        || key.starts_with(nodus_storage_api::catalog::PART_PREFIX)
        || key.starts_with(WRITER_PREFIX)
        || key.starts_with(READ_AT_PREFIX)
}

/// The owning state-machine lock covers this check and the subsequent intent
/// batch. Merely comparing the catalog revision would allow a concurrent index
/// build to miss row writes already in progress on another shard.
pub(super) fn check_intent(
    kv: &dyn KvEngine,
    group: &str,
    txn: uuid::Uuid,
    key: &[u8],
    value: Option<&[u8]>,
    clear: bool,
) -> anyhow::Result<Option<&'static str>> {
    if !reserved(key) {
        return Ok(None);
    }
    if group != "shard-meta"
        || key == READ_FENCE_KEY
        || key == LAST_WRITE_KEY
        || key == snapshots::CATALOG_KEY
    {
        return Ok(Some("reserved catalog key"));
    }
    if upgrade::read(kv)?.cluster_version < upgrade::TRANSACTIONAL_DDL_LEVEL {
        return Ok(Some("transactional catalog requires finalized level six"));
    }
    if key.starts_with(READ_AT_PREFIX) {
        if value.is_some()
            || nodus_storage_api::catalog::read_at_owner(key).is_none_or(|(_, owner)| owner != txn)
        {
            return Ok(Some("invalid catalog read marker"));
        }
        return Ok(None);
    }
    let own_guard = writer_key(txn);
    if key == SQL_STATE_KEY {
        if clear {
            return Ok(None);
        }
        let Some(bytes) = value else {
            return Ok(Some("cannot delete the catalog"));
        };
        if nodus_catalog::MemoryCatalog::from_raft_catalog(bytes).is_err() {
            return Ok(Some("invalid transactional catalog"));
        }
        if kv.has_pending_intents(WRITER_PREFIX)?
            && kv
                .pending_intents(WRITER_PREFIX)?
                .iter()
                .flat_map(|p| &p.keys)
                .any(|k| k.as_ref() != own_guard)
        {
            return Ok(Some("catalog write conflict; retry transaction"));
        }
    } else {
        if key != own_guard || value.is_some() {
            return Ok(Some("invalid SQL writer guard"));
        }
        if !clear
            && kv.key_has_intent(SQL_STATE_KEY)?
            && !kv
                .pending_intent_keys(TxnId(txn))
                .iter()
                .any(|k| k.as_ref() == SQL_STATE_KEY)
        {
            return Ok(Some("catalog write conflict; retry transaction"));
        }
    }
    Ok(None)
}

/// Legacy restores replay the original catalog key before level six. New
/// catalog keys have no untracked writer at any compatibility level.
pub(super) fn reject_untracked(sm: &StateMachine, cmd: &ShardCommand) -> anyhow::Result<bool> {
    use migration::{EpochIntentOperationV1 as Op, EpochMutationV1 as M};
    let check = |key: &[u8]| -> anyhow::Result<bool> {
        if !reserved(key) {
            return Ok(false);
        }
        let Some(kv) = sm.kv.as_ref() else {
            return Ok(true);
        };
        if key != snapshots::CATALOG_KEY || sm.catalog_writer.is_none() {
            return Ok(true);
        }
        Ok(upgrade::read(kv.as_ref())?.cluster_version >= upgrade::TRANSACTIONAL_DDL_LEVEL)
    };
    match cmd {
        ShardCommand::PutIntent { key, .. }
        | ShardCommand::DeleteIntent { key, .. }
        | ShardCommand::IndexPutIntent { key, .. }
        | ShardCommand::IndexDeleteIntent { key, .. }
        | ShardCommand::EpochRepairV2 { key, .. }
        | ShardCommand::EpochWriteV1 {
            mutation: M::Put { key, .. } | M::Delete { key, .. },
            ..
        } => check(key),
        ShardCommand::EpochWriteBatchV1 { operations, .. } => {
            for op in operations {
                let key = match op {
                    Op::Put { key, .. } | Op::Delete { key } => key,
                };
                if check(key)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        _ => Ok(false),
    }
}
