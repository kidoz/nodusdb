//! Session-local catalog views. The catalog image is a regular write intent of
//! the SQL transaction, including when the statement also builds an index or
//! changes rows. Synchronous executor entry points bind the same view for name
//! lookup, authorization, planning and execution.
use crate::MemExecutor;
use anyhow::Result;
use bytes::Bytes;
use nodus_catalog::*;
use nodus_storage_api::catalog::{self, SQL_STATE_KEY};
use nodus_storage_api::{KvEngine, TxnId};
use nodus_txn::TxnManager;
use parking_lot::Mutex;
use std::{cell::RefCell, sync::Arc};

#[derive(Default)]
pub(crate) struct Access {
    writers: std::collections::HashSet<TxnId>,
    exclusive: Option<TxnId>,
    last_write: u64,
}

struct Lease {
    owner: TxnId,
    access: Arc<Mutex<Access>>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut access = self.access.lock();
        access.writers.remove(&self.owner);
        if access.exclusive == Some(self.owner) {
            access.exclusive = None;
        }
    }
}

#[derive(Default)]
struct View {
    staged: Option<Arc<MemoryCatalog>>,
    pinned: Option<(u64, Arc<dyn CatalogReader>)>,
    marker: Option<Bytes>,
    lease: Option<Lease>,
    registered: bool,
    upload_failed: bool,
}

#[derive(Clone, Default)]
pub(crate) struct CatalogView(Arc<Mutex<View>>);

impl CatalogView {
    pub(crate) fn has_intents(&self) -> bool {
        let state = self.0.lock();
        state.registered || state.staged.is_some() || state.marker.is_some()
    }

    fn reader(&self) -> Option<Arc<MemoryCatalog>> {
        self.0.lock().staged.clone()
    }

    pub(crate) fn snapshot(&self) -> Result<Option<Vec<u8>>> {
        self.reader().map(|c| c.export_raft_catalog()).transpose()
    }
}

#[derive(Clone)]
struct Binding {
    catalog: Arc<SessionCatalog>,
    txn: TxnId,
    in_block: bool,
    read_ts: u64,
    view: CatalogView,
}

thread_local! {
    static CURRENT: RefCell<Option<Binding>> = const { RefCell::new(None) };
}

pub(crate) struct Guard(Option<Binding>);
impl Drop for Guard {
    fn drop(&mut self) {
        CURRENT.replace(self.0.take());
    }
}

impl MemExecutor {
    pub(crate) fn bind_read_catalog(&self, txn: TxnId, read_ts: u64) -> Guard {
        Guard(CURRENT.replace(Some(Binding {
            catalog: self.session_catalog.clone(),
            txn,
            read_ts,
            in_block: false,
            view: Default::default(),
        })))
    }

    pub(crate) fn bind_catalog(&self, session: &str) -> Guard {
        let binding = self.active_txns.read().get(session).map(|txn| Binding {
            catalog: self.session_catalog.clone(),
            txn: txn.txn_id,
            in_block: txn.in_block(),
            read_ts: txn.read_ts,
            view: txn.catalog.clone(),
        });
        Guard(CURRENT.replace(binding))
    }
}

pub(crate) struct SessionCatalog {
    pub reader: Arc<dyn CatalogReader>,
    pub writer: Arc<dyn CatalogWriter>,
    pub kv: Arc<dyn KvEngine>,
    pub txn: Arc<dyn TxnManager>,
    pub access: Arc<Mutex<Access>>,
    pub cache: Mutex<Option<(u64, Arc<MemoryCatalog>)>>,
    pub durable_cache: Mutex<Option<(Bytes, Arc<MemoryCatalog>)>>,
    pub initial: Mutex<Option<Arc<dyn CatalogReader>>>,
    pub last_ddl: Mutex<u64>,
}

impl SessionCatalog {
    fn binding(&self) -> Option<Binding> {
        CURRENT.with_borrow(|b| {
            b.as_ref()
                .filter(|b| std::ptr::eq(self, b.catalog.as_ref()))
                .cloned()
        })
    }

    fn current_snapshot(&self) -> Result<Arc<MemoryCatalog>> {
        let revision = self.reader.catalog_revision()?;
        let mut cache = self.cache.lock();
        if let Some((cached, snapshot)) = cache.as_ref()
            && *cached == revision
        {
            return Ok(snapshot.clone());
        }
        let snapshot = Arc::new(MemoryCatalog::from_raft_catalog(
            &self.reader.export_raft_catalog()?,
        )?);
        *cache = Some((snapshot.catalog_revision()?, snapshot.clone()));
        Ok(snapshot)
    }

    fn read(&self) -> Result<Arc<dyn CatalogReader>> {
        let Some(binding) = self.binding() else {
            return Ok(self.reader.clone());
        };
        if let Some(stage) = binding.view.reader() {
            return Ok(stage);
        }
        let mut view = binding.view.0.lock();
        if let Some((ts, reader)) = &view.pinned
            && *ts == binding.read_ts
        {
            return Ok(reader.clone());
        }
        let last_ddl = self.last_ddl.lock();
        let reader: Arc<dyn CatalogReader> = if !self.writer.transactional_ddl()? {
            self.reader.clone()
        } else if self.writer.catalog_applied_by_storage() || *last_ddl > binding.read_ts {
            match catalog::read_at(self.kv.as_ref(), binding.read_ts)? {
                Some(bytes) => {
                    let mut cache = self.durable_cache.lock();
                    match &*cache {
                        Some((cached, snapshot)) if cached == &bytes => snapshot.clone(),
                        _ => {
                            let snapshot = Arc::new(MemoryCatalog::from_raft_catalog(&bytes)?);
                            *cache = Some((bytes, snapshot.clone()));
                            snapshot
                        }
                    }
                }
                None => match self.initial.lock().as_ref() {
                    Some(initial) => initial.clone(),
                    None => self.current_snapshot()?,
                },
            }
        } else {
            self.current_snapshot()?
        };
        view.pinned = Some((binding.read_ts, reader.clone()));
        Ok(reader)
    }

    fn acquire(&self, binding: &Binding, exclusive: bool) -> Result<()> {
        let mut view = binding.view.0.lock();
        let mut access = self.access.lock();
        if access.exclusive.is_some_and(|id| id != binding.txn)
            || exclusive
                && (access.writers.iter().any(|id| *id != binding.txn)
                    || access.last_write > binding.read_ts)
        {
            return Err(conflict());
        }
        if exclusive {
            access.exclusive = Some(binding.txn);
        }
        access.writers.insert(binding.txn);
        view.lease.get_or_insert_with(|| Lease {
            owner: binding.txn,
            access: self.access.clone(),
        });
        Ok(())
    }

    /// Shared writers use separate guard keys, allowing independent row writes
    /// to proceed while excluding an index build or row layout change.
    pub(crate) fn register_write(&self) -> Result<()> {
        let Some(binding) = self.binding() else {
            return Ok(());
        };
        if binding.view.0.lock().registered {
            return Ok(());
        }
        if self.writer.transactional_ddl()? {
            self.acquire(&binding, false)?;
            if self.writer.catalog_applied_by_storage() {
                let key = nodus_storage_api::catalog::writer_key(binding.txn.0);
                self.kv.delete_intent(binding.txn, key.into())?;
                self.kv.read_barrier(SQL_STATE_KEY)?;
            }
            if binding.view.reader().is_none()
                && self.read()?.catalog_revision()? != self.reader.catalog_revision()?
            {
                return Err(conflict());
            }
        } else {
            self.kv.register_legacy_catalog_write(binding.txn)?;
        }
        binding.view.0.lock().registered = true;
        Ok(())
    }

    fn stage_image(&self, binding: &Binding, image: Vec<u8>, read_at: Option<u64>) -> Result<()> {
        binding.view.0.lock().upload_failed = true;
        self.kv
            .stage_sql_catalog(binding.txn, image.into(), read_at)?;
        binding.view.0.lock().upload_failed = false;
        Ok(())
    }

    /// Legacy Raft catalog commands publish independently. Reject a
    /// multi-edit statement before dispatching even its first command.
    pub(crate) fn mutate_statement(
        &self,
        edits: usize,
        op: impl FnOnce(&dyn CatalogWriter) -> Result<()>,
    ) -> Result<()> {
        if edits == 0 {
            return Ok(());
        }
        if edits > 1 {
            anyhow::ensure!(
                self.binding().is_some() && self.writer.transactional_ddl()?,
                crate::error_fields::DbError::new(
                    "multiple role or privilege changes require transactional-ddl-v6"
                )
                .code("0A000")
            );
        }
        self.mutate(op)
    }

    fn mutate<T>(&self, op: impl FnOnce(&dyn CatalogWriter) -> Result<T>) -> Result<T> {
        let Some(binding) = self.binding() else {
            return op(self.writer.as_ref());
        };
        if !self.writer.transactional_ddl()? {
            anyhow::ensure!(
                !binding.in_block,
                crate::error_fields::DbError::new(
                    "transactional DDL requires cluster upgrade transactional-ddl-v6"
                )
                .code("0A000")
            );
            return op(self.writer.as_ref());
        }

        let key = Bytes::from_static(SQL_STATE_KEY);
        let stage = match binding.view.reader() {
            Some(stage) => stage,
            None => {
                let base = self.read()?;
                self.acquire(&binding, true)?;
                let bytes = base.export_raft_catalog()?;
                let stage = Arc::new(MemoryCatalog::from_raft_catalog(&bytes)?);
                let replicated = self.writer.catalog_applied_by_storage();
                if !replicated {
                    self.initial.lock().get_or_insert(base);
                }
                let read_at = replicated.then_some(binding.read_ts);
                {
                    let mut view = binding.view.0.lock();
                    view.staged = Some(stage.clone());
                    view.marker = read_at.map(|ts| catalog::read_at_key(binding.txn.0, ts).into());
                }
                self.stage_image(&binding, bytes, read_at)?;
                if replicated {
                    self.kv.catalog_snapshot_bound()?;
                }
                self.txn.track_write(binding.txn, key.to_vec())?;
                if stage.catalog_revision()? != self.reader.catalog_revision()? {
                    return Err(conflict());
                }
                if self.writer.catalog_applied_by_storage() {
                    let watermark = self
                        .kv
                        .get(nodus_storage_api::catalog::LAST_WRITE_KEY, u64::MAX)?;
                    if let Some(watermark) = watermark {
                        let ts = u64::from_be_bytes(watermark.as_ref().try_into()?);
                        if ts > binding.read_ts {
                            return Err(conflict());
                        }
                    }
                    self.txn
                        .observe_timestamp(nodus_storage_api::catalog::latest_version(
                            self.kv.as_ref(),
                        )?);
                }
                stage
            }
        };
        let result = op(stage.as_ref())?;
        self.stage_image(&binding, stage.export_raft_catalog()?, None)?;
        Ok(result)
    }

    pub(crate) fn restore_savepoint(
        &self,
        txn: TxnId,
        view: &CatalogView,
        bytes: Option<Vec<u8>>,
    ) -> Result<()> {
        if view.reader().is_none() && bytes.is_none() {
            return Ok(());
        }
        let mut state = view.0.lock();
        if state.upload_failed {
            self.kv.discard_catalog_transfer(txn)?;
        }
        let stage = match bytes {
            Some(bytes) => {
                let stage = Arc::new(MemoryCatalog::from_raft_catalog(&bytes)?);
                state.upload_failed = true;
                self.kv.stage_sql_catalog(txn, bytes.into(), None)?;
                Some(stage)
            }
            None => {
                self.kv
                    .clear_intent_v6(txn, Bytes::from_static(SQL_STATE_KEY))?;
                None
            }
        };
        state.upload_failed = false;
        if stage.is_none()
            && let Some(marker) = state.marker.as_ref()
        {
            self.kv.clear_intent_v6(txn, marker.clone())?;
            state.marker = None;
        }
        if stage.is_none() {
            if let Some(lease) = &state.lease {
                let mut access = lease.access.lock();
                if access.exclusive == Some(txn) {
                    access.exclusive = None;
                }
            }
            if !state.registered {
                state.lease.take();
            }
        }
        state.staged = stage;
        Ok(())
    }

    pub(crate) fn publish(
        &self,
        txn: TxnId,
        ts: u64,
        commit: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let Some(binding) = self.binding().filter(|b| b.txn == txn) else {
            return commit();
        };
        if binding.view.0.lock().upload_failed {
            self.kv.abort(txn)?;
            anyhow::bail!("transaction cannot commit an incomplete catalog write");
        }
        let stage = binding.view.reader();
        if let Some(stage) = stage
            && !self.writer.catalog_applied_by_storage()
        {
            let bytes = stage.export_raft_catalog()?;
            let mut commit = Some(commit);
            let mut last_ddl = self.last_ddl.lock();
            self.writer
                .install_raft_catalog(&bytes, &mut || commit.take().expect("called once")())?;
            *last_ddl = ts;
        } else {
            commit()?;
        }
        let mut view = binding.view.0.lock();
        if view.registered {
            let mut access = self.access.lock();
            access.last_write = access.last_write.max(ts);
        }
        view.lease.take();
        Ok(())
    }
}

fn conflict() -> anyhow::Error {
    crate::error_fields::DbError::new("concurrent schema or data change, retry the transaction")
        .code("40001")
        .into()
}

macro_rules! read_methods {
    ($(fn $name:ident(&self $(, $arg:ident: $ty:ty)*) -> $ret:ty;)*) => {
        $(fn $name(&self, $($arg: $ty),*) -> $ret {
            self.read()?.$name($($arg),*)
        })*
    };
}
macro_rules! write_methods {
    ($(fn $name:ident(&self $(, $arg:ident: $ty:ty)*) -> $ret:ty;)*) => {
        $(fn $name(&self, $($arg: $ty),*) -> $ret {
            self.mutate(|writer| writer.$name($($arg),*))
        })*
    };
}

impl CatalogReader for SessionCatalog {
    fn export_snapshot(&self) -> CatalogSnapshot {
        self.binding()
            .and_then(|b| b.view.reader())
            .map_or_else(|| self.reader.export_snapshot(), |s| s.export_snapshot())
    }

    read_methods! {
        fn catalog_revision(&self) -> Result<u64>;
        fn export_raft_catalog(&self) -> Result<Vec<u8>>;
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
        fn get_grants_for_principal(&self, principal: PrincipalId) -> Result<Vec<GrantDescriptor>>;
        fn list_role_memberships(&self) -> Result<Vec<RoleMembershipEdge>>;
        fn get_grant_by_id(&self, id: GrantId) -> Result<GrantDescriptor>;
        fn get_effective_roles(&self, principal: PrincipalId) -> Result<Vec<RoleId>>;
        fn get_effective_principals(&self, principal: PrincipalId) -> Result<Vec<PrincipalId>>;
        fn list_principals(&self) -> Result<Vec<PrincipalDescriptor>>;
        fn list_grants(&self) -> Result<Vec<GrantDescriptor>>;

    }
}

impl CatalogWriter for SessionCatalog {
    write_methods! {
        fn create_database(&self, request: CreateDatabaseRequest) -> Result<DatabaseDescriptor>;
        fn create_schema(&self, request: CreateSchemaRequest) -> Result<SchemaDescriptor>;
        fn create_table(&self, request: CreateTableRequest) -> Result<TableDescriptor>;
        fn drop_table(&self, id: TableId) -> Result<()>;
        fn drop_schema(&self, id: SchemaId) -> Result<()>;
        fn set_schema_owner(&self, id: SchemaId, owner_role_id: Option<RoleId>) -> Result<()>;
        fn grant_privileges(&self, request: GrantPrivilegesRequest) -> Result<GrantDescriptor>;
        fn revoke_privileges(&self, request: RevokePrivilegesRequest) -> Result<()>;
        fn update_table_descriptor(&self, change: TableDescriptorChange) -> Result<TableDescriptor>;
        fn create_role(&self, request: CreateRoleRequest) -> Result<PrincipalDescriptor>;
        fn grant_privilege(&self, request: GrantPrivilegeRequest) -> Result<GrantDescriptor>;
        fn revoke_privilege(&self, request: RevokePrivilegeRequest) -> Result<()>;
        fn add_role_member(&self, request: AddRoleMemberRequest) -> Result<()>;
        fn remove_role_member(&self, request: RemoveRoleMemberRequest) -> Result<()>;
        fn update_principal(&self, request: UpdatePrincipalRequest) -> Result<PrincipalDescriptor>;
        fn drop_principal(&self, id: PrincipalId) -> Result<()>;
        fn update_index_state( &self, table_id: TableId, index_id: IndexId, state: IndexState) -> Result<()>;
        fn import_snapshot(&self, snapshot: CatalogSnapshot) -> Result<()>;
    }
}
