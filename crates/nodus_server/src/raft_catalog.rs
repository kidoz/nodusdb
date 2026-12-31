use anyhow::Result;
use nodus_catalog::*;
use nodus_raftstore::ShardCommand;
use std::sync::Arc;

use crate::raft_router::RaftRouter;

/// `CatalogWriter` that replicates catalog DDL/RBAC mutations through Raft (the
/// `shard-meta` group) before reading the applied descriptor back locally.
///
/// Write methods route through the async [`RaftRouter`], whose `submit` waits via
/// `blocking_recv` — so they MUST be invoked from a blocking context (e.g. inside
/// `tokio::task::spawn_blocking`), never directly on a runtime worker thread.
pub struct RaftCatalogWriter {
    pub reader: Arc<dyn CatalogReader>,
    pub router: RaftRouter,
    pub authority_kv: Arc<dyn nodus_storage_api::KvEngine>,
    pub shard_id: String,
}

impl RaftCatalogWriter {
    /// Replicate a catalog command and surface a labelled error on failure.
    ///
    /// `RaftRouter::submit` applies locally on the leader or forwards to a
    /// remote leader over HTTP; a forwarded write returns before this node has
    /// applied the entry. After `submit` succeeds, `read_barrier` waits until
    /// this node's own state machine has applied at least the quorum-confirmed
    /// read index, so a subsequent local `self.reader` read observes the write.
    /// Both steps block via `blocking_recv`, so callers must be on a blocking
    /// thread (`spawn_blocking`).
    fn replicate(&self, op: &str, cmd: ShardCommand) -> Result<()> {
        let cmd = if self.transactional_ddl()? {
            ShardCommand::CatalogMutationV6 {
                timestamp: nodus_storage_api::wallclock_micros(),
                mutation: Box::new(cmd),
            }
        } else {
            cmd
        };
        self.router.submit(&self.shard_id, cmd).map_err(|e| {
            tracing::error!("{op} client_write failed: {e}");
            anyhow::anyhow!("{op} raft error: {e}")
        })?;
        self.router.read_barrier(&self.shard_id).map_err(|e| {
            tracing::error!("{op} local read barrier failed: {e}");
            anyhow::anyhow!("{op} local read barrier error: {e}")
        })
    }
}

impl CatalogWriter for RaftCatalogWriter {
    fn transactional_ddl(&self) -> Result<bool> {
        let record = nodus_raftstore::upgrade::read(self.authority_kv.as_ref())?;
        Ok(record.cluster_version >= nodus_raftstore::upgrade::TRANSACTIONAL_DDL_LEVEL)
    }

    fn transactional_ddl_for_snapshot(&self) -> Result<bool> {
        let gate = nodus_raftstore::upgrade::read(self.authority_kv.as_ref())?;
        if nodus_raftstore::upgrade::catalog_upgrade_in_flight(&gate) {
            // Finalization required every member to persist this marker. A
            // follower carrying it may be behind a leader already serving DDL.
            self.router.read_barrier(&self.shard_id)?;
            return self.transactional_ddl();
        }
        Ok(gate.cluster_version >= nodus_raftstore::upgrade::TRANSACTIONAL_DDL_LEVEL)
    }

    fn catalog_applied_by_storage(&self) -> bool {
        true
    }

    fn create_database(&self, request: CreateDatabaseRequest) -> Result<DatabaseDescriptor> {
        let id = request.id;
        self.replicate("create_database", ShardCommand::CreateDatabase(request))?;
        self.reader.get_database_by_id(id)
    }

    fn create_schema(&self, request: CreateSchemaRequest) -> Result<SchemaDescriptor> {
        let id = request.id;
        self.replicate("create_schema", ShardCommand::CreateSchema(request))?;
        self.reader.get_schema_by_id(id)
    }

    fn create_table(&self, request: CreateTableRequest) -> Result<TableDescriptor> {
        let id = request.id;
        self.replicate("create_table", ShardCommand::CreateTable(request))?;
        // `replicate` ran a local read barrier after leader commit (including
        // remote-leader forwards), so this local projection is up to date.
        self.reader.get_table_by_id(id)
    }

    fn drop_table(&self, id: TableId) -> Result<()> {
        self.replicate("drop_table", ShardCommand::DropTable(id))
    }

    fn drop_schema(&self, id: SchemaId) -> Result<()> {
        self.replicate("drop_schema", ShardCommand::DropSchema(id))
    }

    fn set_schema_owner(&self, id: SchemaId, owner_role_id: Option<RoleId>) -> Result<()> {
        self.replicate(
            "set_schema_owner",
            ShardCommand::SetSchemaOwner { id, owner_role_id },
        )
    }

    fn grant_privileges(&self, request: GrantPrivilegesRequest) -> Result<GrantDescriptor> {
        let id = request.id;
        self.replicate("grant_privileges", ShardCommand::GrantPrivileges(request))?;
        self.reader.get_grant_by_id(id)
    }

    fn revoke_privileges(&self, request: RevokePrivilegesRequest) -> Result<()> {
        self.replicate("revoke_privileges", ShardCommand::RevokePrivileges(request))
    }

    fn update_table_descriptor(&self, change: TableDescriptorChange) -> Result<TableDescriptor> {
        let table_id = match &change {
            TableDescriptorChange::AddColumn { table_id, .. } => *table_id,
            TableDescriptorChange::RenameTable { table_id, .. } => *table_id,
            TableDescriptorChange::RenameColumn { table_id, .. } => *table_id,
            TableDescriptorChange::AlterColumnType { table_id, .. } => *table_id,
            TableDescriptorChange::DropColumn { table_id, .. } => *table_id,
            TableDescriptorChange::AddIndex { table_id, .. } => *table_id,
            TableDescriptorChange::DropIndex { table_id, .. } => *table_id,
            TableDescriptorChange::SetComment { table_id, .. }
            | TableDescriptorChange::SetColumnStatisticsTarget { table_id, .. }
            | TableDescriptorChange::SetStatistics { table_id, .. }
            | TableDescriptorChange::SetIndexComment { table_id, .. }
            | TableDescriptorChange::ReplaceColumn { table_id, .. }
            | TableDescriptorChange::AddConstraint { table_id, .. }
            | TableDescriptorChange::DropConstraint { table_id, .. }
            | TableDescriptorChange::SetSchema { table_id, .. }
            | TableDescriptorChange::SetViewQuery { table_id, .. }
            | TableDescriptorChange::SetParents { table_id, .. }
            | TableDescriptorChange::SetPartitionBound { table_id, .. }
            | TableDescriptorChange::SetOwner { table_id, .. } => *table_id,
        };
        self.replicate(
            "update_table_descriptor",
            ShardCommand::UpdateTableDescriptor(change),
        )?;
        self.reader.get_table_by_id(table_id)
    }

    fn create_role(&self, request: CreateRoleRequest) -> Result<PrincipalDescriptor> {
        let id = request.id;
        self.replicate("create_role", ShardCommand::CreateRole(request))?;
        self.reader.get_principal_by_id(id)
    }

    fn grant_privilege(&self, request: GrantPrivilegeRequest) -> Result<GrantDescriptor> {
        let id = request.id;
        self.replicate("grant_privilege", ShardCommand::GrantPrivilege(request))?;
        self.reader.get_grant_by_id(id)
    }

    fn revoke_privilege(&self, request: RevokePrivilegeRequest) -> Result<()> {
        self.replicate("revoke_privilege", ShardCommand::RevokePrivilege(request))
    }

    fn add_role_member(&self, request: AddRoleMemberRequest) -> Result<()> {
        self.replicate("add_role_member", ShardCommand::AddRoleMember(request))
    }

    fn remove_role_member(&self, request: RemoveRoleMemberRequest) -> Result<()> {
        self.replicate(
            "remove_role_member",
            ShardCommand::RemoveRoleMember(request),
        )
    }

    fn update_principal(&self, request: UpdatePrincipalRequest) -> Result<PrincipalDescriptor> {
        let id = request.principal_id;
        self.replicate("update_principal", ShardCommand::UpdatePrincipal(request))?;
        self.reader.get_principal_by_id(id)
    }

    fn drop_principal(&self, id: PrincipalId) -> Result<()> {
        self.replicate("drop_principal", ShardCommand::DropPrincipal(id))
    }

    fn update_index_state(
        &self,
        table_id: TableId,
        index_id: IndexId,
        state: IndexState,
    ) -> Result<()> {
        self.replicate(
            "update_index_state",
            ShardCommand::UpdateIndexState {
                table_id,
                index_id,
                state,
            },
        )
    }

    fn import_snapshot(&self, snapshot: CatalogSnapshot) -> Result<()> {
        // Replicate the restore through Raft so it is applied to every node's
        // catalog. Writing only the local catalog (as before) restored it on the
        // node that served the request while leaving peers — and the replicated
        // catalog log — divergent, i.e. a silent split-brain after a cluster
        // restore. The state machine applies this to the local catalog.
        self.replicate(
            "import_snapshot",
            ShardCommand::ImportCatalogSnapshot(snapshot),
        )
    }
}
