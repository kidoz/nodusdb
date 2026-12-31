//! Catalog: schema/RBAC descriptors, operation requests, the reader/writer/store
//! trait interfaces, and the in-memory implementation. Split into focused
//! modules and re-exported flat so `nodus_catalog::TableDescriptor` etc. resolve.

mod descriptors;
mod memory_catalog;
mod rbac_descriptors;
mod requests;
mod traits;

pub use descriptors::*;
pub use memory_catalog::MemoryCatalog;
pub use rbac_descriptors::*;
pub use requests::*;
pub use traits::*;

/// The role behind `PUBLIC`: what is granted to it is granted to every
/// principal. Bootstrap creates this role alongside the default database.
pub const PUBLIC_ROLE: &str = "public";

/// Initial ACLs for a fresh database. Never replay these as repairs for
/// missing grants in an existing database, where PUBLIC may have been revoked.
pub fn initial_public_access(
    db: DatabaseId,
    schema: SchemaId,
) -> (CreateRoleRequest, [GrantPrivilegeRequest; 3]) {
    let role = CreateRoleRequest {
        id: PrincipalId(uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            b"nodus/bootstrap/public",
        )),
        name: PUBLIC_ROLE.into(),
        principal_type: PrincipalType::Public,
        database_id: None,
        attributes: Default::default(),
    };
    let grants = [
        (ResourceRef::Database(db), "CONNECT"),
        (ResourceRef::Database(db), "TEMP"),
        (ResourceRef::Schema(schema), "USAGE"),
    ]
    .map(|(resource, privilege)| GrantPrivilegeRequest {
        id: GrantId::new(),
        principal_id: role.id,
        resource,
        privilege: privilege.into(),
        grantable: false,
        grantor: None,
    });
    (role, grants)
}
