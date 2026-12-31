//! Catalog reader / writer / store trait interfaces.
use crate::*;
use anyhow::Result;

pub trait CatalogReader: Send + Sync {
    /// Monotonic revision changed by every catalog mutation.
    fn catalog_revision(&self) -> Result<u64> {
        anyhow::bail!("catalog revision unavailable")
    }

    /// Full existing durable catalog representation, including authorization.
    fn export_raft_catalog(&self) -> Result<Vec<u8>> {
        anyhow::bail!("Raft catalog export unsupported")
    }

    fn get_database(&self, name: &str) -> Result<DatabaseDescriptor>;
    fn get_database_by_id(&self, id: DatabaseId) -> Result<DatabaseDescriptor>;
    fn get_schema(&self, database: &str, schema: &str) -> Result<SchemaDescriptor>;
    fn get_schema_by_id(&self, id: SchemaId) -> Result<SchemaDescriptor>;
    fn list_schemas(&self, database: &str) -> Result<Vec<SchemaDescriptor>>;
    fn resolve_object(&self, request: ResolveObjectRequest) -> Result<ObjectDescriptor>;
    fn get_table(&self, database: &str, schema: &str, table: &str) -> Result<TableDescriptor>;
    fn get_table_by_id(&self, id: TableId) -> Result<TableDescriptor>;
    fn list_tables(&self, database: &str, schema: &str) -> Result<Vec<TableDescriptor>>;
    fn list_all_tables(&self, database: &str) -> Result<Vec<TableDescriptor>>;
    fn get_principal_by_name(&self, name: &str) -> Result<PrincipalDescriptor>;
    fn get_principal_by_id(&self, id: PrincipalId) -> Result<PrincipalDescriptor>;
    fn get_cluster_version(&self) -> Result<ClusterVersion>;
    fn get_grants_for_resource(&self, resource: ResourceRef) -> Result<Vec<GrantDescriptor>>;
    /// Every grant a principal holds directly.
    fn get_grants_for_principal(&self, principal: PrincipalId) -> Result<Vec<GrantDescriptor>> {
        let _ = principal;
        Ok(Vec::new())
    }
    /// The role-membership edges: `(role, member, admin option, grantor)`.
    fn list_role_memberships(&self) -> Result<Vec<RoleMembershipEdge>> {
        Ok(Vec::new())
    }
    fn get_grant_by_id(&self, id: GrantId) -> Result<GrantDescriptor>;
    fn get_effective_roles(&self, principal: PrincipalId) -> Result<Vec<RoleId>>;
    /// Complete membership, including NOINHERIT edges, for SET ROLE and cycle checks.
    fn get_member_principals(&self, principal: PrincipalId) -> Result<Vec<PrincipalId>> {
        let edges = self.list_role_memberships()?;
        let mut members = vec![principal];
        let mut next = 0;
        while next < members.len() {
            for &(role, member, ..) in &edges {
                if member == members[next] && !members.contains(&role) {
                    members.push(role);
                }
            }
            next += 1;
        }
        Ok(members)
    }

    /// Privileges usable without SET ROLE. NOINHERIT stops traversal at each member.
    fn get_effective_principals(&self, principal: PrincipalId) -> Result<Vec<PrincipalId>>;

    /// Lists every principal (users and roles) for admin inspection. Default is
    /// empty for readers that don't model principals.
    fn list_principals(&self) -> Result<Vec<PrincipalDescriptor>> {
        Ok(Vec::new())
    }

    /// Lists every privilege grant for admin inspection. Default is empty.
    fn list_grants(&self) -> Result<Vec<GrantDescriptor>> {
        Ok(Vec::new())
    }

    /// Exports a serializable snapshot of catalog state for backups. Default is
    /// an empty snapshot.
    fn export_snapshot(&self) -> CatalogSnapshot {
        CatalogSnapshot::default()
    }
}

pub trait CatalogWriter: Send + Sync {
    /// Whether all storage readers support catalog publication by a SQL commit.
    fn transactional_ddl(&self) -> Result<bool> {
        Ok(true)
    }
    /// Resolve the writer-mode transition once when taking a SQL snapshot.
    fn transactional_ddl_for_snapshot(&self) -> Result<bool> {
        self.transactional_ddl()
    }
    /// Replicated state machines install their own projection during apply.
    fn catalog_applied_by_storage(&self) -> bool {
        false
    }

    /// Execute a replicated mutation privately. The nested error represents a
    /// deterministic rejection. An outer error stops replica application.
    fn apply_raft_mutation(
        &self,
        _log: (u64, u64, u64),
        _timestamp: Option<u64>,
        _mutate: &mut dyn FnMut(&dyn CatalogWriter) -> Result<()>,
    ) -> Result<Result<(), String>> {
        anyhow::bail!("Raft catalog mutation unsupported")
    }

    /// Hold catalog readers and writers out of a storage commit, installing the
    /// committed value when the callback reports a catalog change.
    fn publish_catalog_commit(
        &self,
        _commit: &mut dyn FnMut() -> Result<Option<Vec<u8>>>,
    ) -> Result<()> {
        anyhow::bail!("Raft catalog commit unsupported")
    }

    /// Validate before publishing storage, then replace the local projection
    /// under the catalog operation lock. The callback must atomically persist
    /// the catalog bytes alongside the rest of the checkpoint.
    fn install_raft_catalog(
        &self,
        _bytes: &[u8],
        _publish: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        anyhow::bail!("atomic Raft catalog install unsupported")
    }
    fn prepare_legacy_raft_catalog(&self, _snapshot: CatalogSnapshot) -> Result<Vec<u8>> {
        anyhow::bail!("legacy Raft catalog conversion unsupported")
    }

    fn create_database(&self, request: CreateDatabaseRequest) -> Result<DatabaseDescriptor>;
    fn create_schema(&self, request: CreateSchemaRequest) -> Result<SchemaDescriptor>;
    fn create_table(&self, request: CreateTableRequest) -> Result<TableDescriptor>;
    fn drop_table(&self, id: TableId) -> Result<()>;
    fn drop_schema(&self, id: SchemaId) -> Result<()>;
    /// `ALTER SCHEMA ... OWNER TO`.
    fn set_schema_owner(&self, id: SchemaId, owner_role_id: Option<RoleId>) -> Result<()>;
    fn grant_privileges(&self, request: GrantPrivilegesRequest) -> Result<GrantDescriptor>;
    fn revoke_privileges(&self, request: RevokePrivilegesRequest) -> Result<()>;
    fn update_table_descriptor(&self, change: TableDescriptorChange) -> Result<TableDescriptor>;
    fn create_role(&self, request: CreateRoleRequest) -> Result<PrincipalDescriptor>;
    fn grant_privilege(&self, request: GrantPrivilegeRequest) -> Result<GrantDescriptor>;
    fn revoke_privilege(&self, request: RevokePrivilegeRequest) -> Result<()>;
    fn add_role_member(&self, request: AddRoleMemberRequest) -> Result<()>;
    /// `REVOKE role FROM member`.
    fn remove_role_member(&self, request: RemoveRoleMemberRequest) -> Result<()>;
    /// `ALTER ROLE`: replaces a principal's attributes (and name).
    fn update_principal(&self, request: UpdatePrincipalRequest) -> Result<PrincipalDescriptor>;
    /// `DROP ROLE`: removes a principal (its grants are gone by then).
    fn drop_principal(&self, id: PrincipalId) -> Result<()>;
    fn update_index_state(
        &self,
        table_id: TableId,
        index_id: IndexId,
        state: IndexState,
    ) -> Result<()>;
    fn import_snapshot(&self, snapshot: CatalogSnapshot) -> Result<()>;
}

// In-Memory MVP implementation

/// Durable backing for the catalog's serialized state. Defined here (rather than
/// using a `KvEngine` directly) so `nodus_catalog` stays free of a storage
/// dependency — `nodus_storage_api` already depends on this crate. The server
/// implements it over the same LSM store the KV data lives in, so the catalog
/// and user data share one durable mechanism and one recovery path.
pub trait CatalogStore: Send + Sync {
    /// Returns the most recently saved catalog state, if any.
    fn load(&self) -> Result<Option<Vec<u8>>>;
    /// Durably persists the catalog state.
    fn save(&self, bytes: &[u8]) -> Result<()>;
    /// Store a replicated mutation using its proposed time as the MVCC floor.
    fn save_at(&self, bytes: &[u8], _timestamp: u64) -> Result<()> {
        self.save(bytes)
    }
}
