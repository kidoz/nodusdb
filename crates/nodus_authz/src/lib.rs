use anyhow::Result;
use nodus_catalog::{
    CatalogReader, DatabaseId, GrantDescriptor, GrantId, PolicyId, PrincipalId, ResourceRef, RoleId,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum Action {
    Connect,
    Usage,
    Select,
    Insert,
    Update,
    Delete,
    CreateDatabase,
    CreateSchema,
    CreateTable,
    ManageGrants,
    // Admin Actions
    ViewSessions,
    ManageSessions,
    ReadAudit,
    ManageBackups,
    ManageUpgrades,
    ManageShards,
    ManageNode,
    ManageCluster,
    Truncate,
    References,
    Ownership,
    Temporary,
}

impl Action {
    /// Maps an action to the privilege string stored on grants.
    pub fn to_privilege(&self) -> &'static str {
        match self {
            Action::Connect => "CONNECT",
            Action::Usage => "USAGE",
            Action::Select => "SELECT",
            Action::Insert => "INSERT",
            Action::Update => "UPDATE",
            Action::Delete => "DELETE",
            Action::Truncate => "TRUNCATE",
            Action::References => "REFERENCES",
            Action::Ownership => "OWNERSHIP",
            Action::Temporary => "TEMP",
            Action::CreateDatabase | Action::CreateSchema | Action::CreateTable => "CREATE",
            Action::ManageGrants => "GRANT",
            Action::ViewSessions => "VIEW_SESSIONS",
            Action::ManageSessions => "MANAGE_SESSIONS",
            Action::ReadAudit => "READ_AUDIT",
            Action::ManageBackups => "MANAGE_BACKUPS",
            Action::ManageUpgrades => "MANAGE_UPGRADES",
            Action::ManageShards => "MANAGE_SHARDS",
            Action::ManageNode => "MANAGE_NODE",
            Action::ManageCluster => "MANAGE_CLUSTER",
        }
    }

    /// Parses a privilege string (case-insensitive) back into an `Action`.
    pub fn from_privilege(s: &str) -> Option<Action> {
        match s.to_uppercase().as_str() {
            "CONNECT" => Some(Action::Connect),
            "TEMP" | "TEMPORARY" => Some(Action::Temporary),
            "USAGE" => Some(Action::Usage),
            "SELECT" => Some(Action::Select),
            "INSERT" => Some(Action::Insert),
            "UPDATE" => Some(Action::Update),
            "DELETE" => Some(Action::Delete),
            "TRUNCATE" => Some(Action::Truncate),
            "REFERENCES" => Some(Action::References),
            "CREATE_DATABASE" => Some(Action::CreateDatabase),
            "CREATE_SCHEMA" => Some(Action::CreateSchema),
            "CREATE_TABLE" => Some(Action::CreateTable),
            "MANAGE_GRANTS" => Some(Action::ManageGrants),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct AuthzContext {
    pub database_id: Option<DatabaseId>,
}

#[derive(Clone)]
pub struct AuthzRequest {
    pub principal_id: PrincipalId,
    pub active_roles: Vec<RoleId>,
    pub action: Action,
    pub resource: ResourceRef,
    pub context: AuthzContext,
}

#[derive(Debug, Clone)]
pub enum AuthzReason {
    ExplicitDeny,
    ImplicitDeny,
    GrantedByRole(RoleId, GrantId),
    GrantedToPrincipal(GrantId),
    Superuser,
    Owner,
    GrantedWithGrantOption,
}

pub struct AuthzDecision {
    pub allowed: bool,
    pub reason: AuthzReason,
    pub matched_grants: Vec<GrantId>,
    pub matched_policies: Vec<PolicyId>,
    pub catalog_version: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthzExplanation {
    pub is_allowed: bool,
    pub steps: Vec<String>,
}

pub trait AuthzEngine: Send + Sync {
    fn with_catalog(&self, _catalog: Arc<dyn CatalogReader>) -> Option<Arc<dyn AuthzEngine>> {
        None
    }

    fn authorize(&self, request: AuthzRequest) -> Result<AuthzDecision>;
    /// Authorizes delegation of every validated, expanded privilege on one
    /// resource. Engines without grant-option support require grant management.
    fn authorize_grant(
        &self,
        request: AuthzRequest,
        _privileges: &[String],
    ) -> Result<AuthzDecision> {
        self.authorize(request)
    }
    fn explain(&self, request: AuthzRequest) -> Result<AuthzExplanation>;
}

#[allow(dead_code)]
pub struct DefaultAuthzEngine {
    catalog: Arc<dyn CatalogReader>,
}

impl DefaultAuthzEngine {
    pub fn new(catalog: Arc<dyn CatalogReader>) -> Self {
        Self { catalog }
    }
}

impl DefaultAuthzEngine {
    /// Returns the matching grant (if any) that authorizes the request, along
    /// with the set of principal ids that were considered (self + roles).
    fn find_matching_grant(
        &self,
        request: &AuthzRequest,
    ) -> Result<(Option<GrantDescriptor>, Vec<PrincipalId>, u64)> {
        let catalog_version = self.catalog.get_cluster_version()?.active_version;
        let mut effective = self
            .catalog
            .get_effective_principals(request.principal_id)?;
        // Every principal holds what is granted to PUBLIC.
        if let Ok(public) = self
            .catalog
            .get_principal_by_name(nodus_catalog::PUBLIC_ROLE)
            && !effective.contains(&public.id)
        {
            effective.push(public.id);
        }
        let effective = self.principals_in_scope(request, effective)?;
        let wanted = request.action.to_privilege();
        let grants = self
            .catalog
            .get_grants_for_resource(request.resource.clone())?;

        // Object ALL is ordinary access; System ALL is handled by the separate
        // superuser check. Delegation requires explicit authority or options.
        let matched = grants.into_iter().find(|g| {
            request.action != Action::Ownership
                && effective.contains(&g.principal_id)
                && (g.privilege.eq_ignore_ascii_case(wanted)
                    || (g.privilege.eq_ignore_ascii_case("ALL")
                        && request.action != Action::ManageGrants))
        });
        Ok((matched, effective, catalog_version))
    }

    fn principals_in_scope(
        &self,
        request: &AuthzRequest,
        effective: Vec<PrincipalId>,
    ) -> Result<Vec<PrincipalId>> {
        let mut scoped = Vec::with_capacity(effective.len());
        for id in effective {
            let Ok(principal) = self.catalog.get_principal_by_id(id) else {
                continue;
            };
            if principal.database_id.is_none()
                || principal.database_id == request.context.database_id
            {
                scoped.push(id);
            }
        }
        Ok(scoped)
    }

    /// True when an effective principal holds an `ALL` grant on the `System`
    /// resource, i.e. a superuser who bypasses per-resource grant checks.
    fn is_superuser(&self, effective: &[PrincipalId]) -> Result<bool> {
        let sys_grants = self.catalog.get_grants_for_resource(ResourceRef::System)?;
        Ok(sys_grants.iter().any(|g| {
            effective.contains(&g.principal_id) && g.privilege.eq_ignore_ascii_case("ALL")
        }))
    }
}

impl DefaultAuthzEngine {
    /// Whether the principal — itself or through a role it holds — owns the
    /// request's resource, which PostgreSQL lets do anything with it.
    fn owns(&self, request: &AuthzRequest, effective: &[PrincipalId]) -> Result<bool> {
        use nodus_catalog::ResourceRef;
        // A resource the catalog does not know has no owner.
        let owner = match &request.resource {
            ResourceRef::Table(id) => self
                .catalog
                .get_table_by_id(*id)
                .ok()
                .and_then(|table| table.owner_role_id),
            ResourceRef::Schema(id) => self
                .catalog
                .get_schema_by_id(*id)
                .ok()
                .and_then(|schema| schema.owner_role_id),
            ResourceRef::Database(id) => self
                .catalog
                .get_database_by_id(*id)
                .ok()
                .and_then(|database| database.owner_role_id),
            _ => None,
        };
        Ok(owner.is_some_and(|owner| effective.contains(&PrincipalId(owner.0))))
    }
}

impl AuthzEngine for DefaultAuthzEngine {
    fn with_catalog(&self, catalog: Arc<dyn CatalogReader>) -> Option<Arc<dyn AuthzEngine>> {
        Some(Arc::new(Self::new(catalog)))
    }

    fn authorize(&self, request: AuthzRequest) -> Result<AuthzDecision> {
        // Deny-by-default: a request is allowed only when a grant on the
        // resource matches the principal (directly or via one of its roles).
        let (matched, effective, catalog_version) = self.find_matching_grant(&request)?;

        if self.is_superuser(&effective)? {
            return Ok(AuthzDecision {
                allowed: true,
                reason: AuthzReason::Superuser,
                matched_grants: vec![],
                matched_policies: vec![],
                catalog_version,
            });
        }

        if self.owns(&request, &effective)? {
            return Ok(AuthzDecision {
                allowed: true,
                reason: AuthzReason::Owner,
                matched_grants: vec![],
                matched_policies: vec![],
                catalog_version,
            });
        }

        match matched {
            Some(grant) => {
                let reason = if grant.principal_id == request.principal_id {
                    AuthzReason::GrantedToPrincipal(grant.id)
                } else {
                    // Granted via a role the principal is a member of. We do not
                    // have the originating RoleId here, so report the first
                    // active role when present.
                    match request.active_roles.first() {
                        Some(role_id) => AuthzReason::GrantedByRole(*role_id, grant.id),
                        None => AuthzReason::GrantedToPrincipal(grant.id),
                    }
                };
                Ok(AuthzDecision {
                    allowed: true,
                    reason,
                    matched_grants: vec![grant.id],
                    matched_policies: vec![],
                    catalog_version,
                })
            }
            None => Ok(AuthzDecision {
                allowed: false,
                reason: AuthzReason::ImplicitDeny,
                matched_grants: vec![],
                matched_policies: vec![],
                catalog_version,
            }),
        }
    }

    fn authorize_grant(
        &self,
        request: AuthzRequest,
        privileges: &[String],
    ) -> Result<AuthzDecision> {
        anyhow::ensure!(
            request.action == Action::ManageGrants,
            "grant authorization requires the ManageGrants action"
        );
        let mut decision = self.authorize(request.clone())?;
        if decision.allowed {
            return Ok(decision);
        }
        // A global grant administrator may delegate on any object without
        // becoming its owner or holding the underlying data privileges.
        let global_management = self.authorize(AuthzRequest {
            resource: ResourceRef::System,
            context: AuthzContext { database_id: None },
            ..request.clone()
        })?;
        if global_management.allowed {
            return Ok(global_management);
        }
        let (_, mut effective, catalog_version) = self.find_matching_grant(&request)?;
        // SQL SUPERUSER is an explicit grant administrator too. Apply the same
        // database scope as grants; role attributes are not inherited.
        if effective.contains(&request.principal_id)
            && self
                .catalog
                .get_principal_by_id(request.principal_id)?
                .attributes
                .superuser
        {
            decision.allowed = true;
            decision.reason = AuthzReason::Superuser;
            return Ok(decision);
        }
        // PUBLIC grants confer ordinary access, never delegation authority.
        effective.retain(|id| {
            self.catalog
                .get_principal_by_id(*id)
                .is_ok_and(|principal| {
                    principal.principal_type != nodus_catalog::PrincipalType::Public
                        && !principal
                            .name
                            .eq_ignore_ascii_case(nodus_catalog::PUBLIC_ROLE)
                })
        });
        let grants = self.catalog.get_grants_for_resource(request.resource)?;
        let mut matched = Vec::new();
        let temporary = |privilege: &str| {
            privilege.eq_ignore_ascii_case("TEMP") || privilege.eq_ignore_ascii_case("TEMPORARY")
        };
        for privilege in privileges {
            let grant = grants.iter().find(|grant| {
                effective.contains(&grant.principal_id)
                    && grant.grantable
                    && (grant.privilege.eq_ignore_ascii_case(privilege)
                        || grant.privilege.eq_ignore_ascii_case("ALL")
                        || (temporary(privilege) && temporary(&grant.privilege)))
            });
            let Some(grant) = grant else {
                return Ok(decision);
            };
            if !matched.contains(&grant.id) {
                matched.push(grant.id);
            }
        }
        if !privileges.is_empty() {
            decision.allowed = true;
            decision.reason = AuthzReason::GrantedWithGrantOption;
            decision.matched_grants = matched;
            decision.catalog_version = catalog_version;
        }
        Ok(decision)
    }

    fn explain(&self, request: AuthzRequest) -> Result<AuthzExplanation> {
        let wanted = request.action.to_privilege().to_string();
        let (matched, effective, _version) = self.find_matching_grant(&request)?;

        let mut steps = vec![
            format!("Requested privilege: {}", wanted),
            format!(
                "Effective principals considered: {} (self + {} role(s))",
                effective.len(),
                effective.len().saturating_sub(1)
            ),
        ];

        if self.is_superuser(&effective)? {
            steps.push("Principal holds ALL on System (superuser).".to_string());
            steps.push("Decision: ALLOW.".to_string());
            return Ok(AuthzExplanation {
                is_allowed: true,
                steps,
            });
        }

        if self.owns(&request, &effective)? {
            steps.push("Principal owns the resource.".into());
            return Ok(AuthzExplanation {
                is_allowed: true,
                steps,
            });
        }
        match matched {
            Some(grant) => {
                steps.push(format!(
                    "Matched grant {} ({}) on the resource.",
                    grant.id, grant.privilege
                ));
                steps.push("Decision: ALLOW.".to_string());
                Ok(AuthzExplanation {
                    is_allowed: true,
                    steps,
                })
            }
            None => {
                steps.push("No matching grant found for any effective principal.".to_string());
                steps.push("Decision: implicit DENY (deny-by-default).".to_string());
                Ok(AuthzExplanation {
                    is_allowed: false,
                    steps,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodus_catalog::{
        AddRoleMemberRequest, CatalogWriter, CreateRoleRequest, GrantPrivilegeRequest,
        MemoryCatalog, PrincipalType, ResourceRef, TableId,
    };

    fn request(
        principal: PrincipalId,
        roles: Vec<RoleId>,
        action: Action,
        resource: ResourceRef,
    ) -> AuthzRequest {
        AuthzRequest {
            principal_id: principal,
            active_roles: roles,
            action,
            resource,
            context: AuthzContext { database_id: None },
        }
    }

    fn request_in_db(
        principal: PrincipalId,
        action: Action,
        resource: ResourceRef,
        database_id: Option<DatabaseId>,
    ) -> AuthzRequest {
        AuthzRequest {
            principal_id: principal,
            active_roles: vec![],
            action,
            resource,
            context: AuthzContext { database_id },
        }
    }

    fn database(catalog: &Arc<MemoryCatalog>, name: &str) -> DatabaseId {
        catalog
            .create_database(nodus_catalog::CreateDatabaseRequest {
                id: DatabaseId::new(),
                name: name.into(),
                owner_role_id: None,
            })
            .unwrap()
            .id
    }

    fn principal(
        catalog: &Arc<MemoryCatalog>,
        name: &str,
        principal_type: PrincipalType,
        database_id: Option<DatabaseId>,
    ) -> nodus_catalog::PrincipalDescriptor {
        catalog
            .create_role(CreateRoleRequest {
                id: PrincipalId::new(),
                name: name.into(),
                principal_type,
                database_id,
                attributes: Default::default(),
            })
            .unwrap()
    }

    fn grant(
        catalog: &Arc<MemoryCatalog>,
        principal_id: PrincipalId,
        resource: ResourceRef,
        privilege: &str,
    ) {
        catalog
            .grant_privilege(GrantPrivilegeRequest {
                id: nodus_catalog::GrantId::new(),
                principal_id,
                resource,
                privilege: privilege.into(),
                grantable: false,
                grantor: None,
            })
            .unwrap();
    }

    #[test]
    fn deny_by_default_without_grant() {
        let catalog = Arc::new(MemoryCatalog::new());
        let engine = DefaultAuthzEngine::new(catalog);
        let table = ResourceRef::Table(TableId::new());
        let decision = engine
            .authorize(request(PrincipalId::new(), vec![], Action::Select, table))
            .unwrap();
        assert!(!decision.allowed);
        assert!(
            !engine
                .authorize_grant(
                    request(
                        PrincipalId::new(),
                        vec![],
                        Action::ManageGrants,
                        ResourceRef::Table(TableId::new())
                    ),
                    &["SELECT".into()],
                )
                .unwrap()
                .allowed
        );
    }

    #[test]
    fn object_all_is_access_not_grant_management() {
        let catalog = Arc::new(MemoryCatalog::new());
        let user = principal(&catalog, "alice", PrincipalType::User, None);
        let public = principal(&catalog, "public", PrincipalType::Public, None);
        let table = ResourceRef::Table(TableId::new());
        grant(&catalog, user.id, table.clone(), "ALL");
        let engine = DefaultAuthzEngine::new(catalog.clone());
        assert!(
            engine
                .authorize(request(user.id, vec![], Action::Select, table.clone()))
                .unwrap()
                .allowed
        );
        assert!(
            !engine
                .authorize(request(
                    user.id,
                    vec![],
                    Action::ManageGrants,
                    table.clone()
                ))
                .unwrap()
                .allowed
        );
        let delegation = || request(user.id, vec![], Action::ManageGrants, table.clone());
        assert!(
            !engine
                .authorize_grant(delegation(), &["SELECT".into()])
                .unwrap()
                .allowed
        );

        catalog
            .grant_privilege(GrantPrivilegeRequest {
                id: GrantId::new(),
                principal_id: public.id,
                resource: table.clone(),
                privilege: "SELECT".into(),
                grantable: true,
                grantor: None,
            })
            .unwrap();
        assert!(
            !engine
                .authorize_grant(delegation(), &["SELECT".into()])
                .unwrap()
                .allowed
        );

        // Explicit grant administration remains distinct from ordinary ALL.
        grant(&catalog, user.id, table.clone(), "GRANT");
        assert!(
            engine
                .authorize_grant(delegation(), &["SELECT".into(), "UPDATE".into()])
                .unwrap()
                .allowed
        );
        grant(&catalog, user.id, ResourceRef::System, "GRANT");
        assert!(
            engine
                .authorize_grant(
                    request(
                        user.id,
                        vec![],
                        Action::ManageGrants,
                        ResourceRef::Table(TableId::new())
                    ),
                    &["SELECT".into(), "UPDATE".into()],
                )
                .unwrap()
                .allowed
        );
    }

    #[test]
    fn grant_options_respect_database_scope_and_require_every_privilege() {
        let catalog = Arc::new(MemoryCatalog::new());
        let first = database(&catalog, "first");
        let second = database(&catalog, "second");
        let user = principal(&catalog, "alice", PrincipalType::User, None);
        let role = principal(&catalog, "first_reader", PrincipalType::Role, Some(first));
        catalog
            .add_role_member(AddRoleMemberRequest {
                role_principal_id: role.id,
                member_id: user.id,
                admin_option: false,
                grantor: None,
            })
            .unwrap();
        let table = ResourceRef::Table(TableId::new());
        let id = GrantId::new();
        catalog
            .grant_privilege(GrantPrivilegeRequest {
                id,
                principal_id: role.id,
                resource: table.clone(),
                privilege: "SELECT".into(),
                grantable: true,
                grantor: None,
            })
            .unwrap();
        let engine = DefaultAuthzEngine::new(catalog.clone());
        let allowed = engine
            .authorize_grant(
                request_in_db(user.id, Action::ManageGrants, table.clone(), Some(first)),
                &["SELECT".into()],
            )
            .unwrap();
        assert!(allowed.allowed);
        assert_eq!(allowed.matched_grants, vec![id]);
        assert!(matches!(
            allowed.reason,
            AuthzReason::GrantedWithGrantOption
        ));
        for (db, privileges) in [
            (second, vec!["SELECT".into()]),
            (first, vec!["SELECT".into(), "UPDATE".into()]),
        ] {
            let denied = engine
                .authorize_grant(
                    request_in_db(user.id, Action::ManageGrants, table.clone(), Some(db)),
                    &privileges,
                )
                .unwrap();
            assert!(!denied.allowed);
            assert!(denied.matched_grants.is_empty());
        }
        // A database-scoped management grant is not global authority to
        // delegate privileges on another database.
        grant(&catalog, role.id, ResourceRef::System, "GRANT");
        assert!(
            !engine
                .authorize_grant(
                    request_in_db(
                        user.id,
                        Action::ManageGrants,
                        ResourceRef::Database(second),
                        Some(first)
                    ),
                    &["CONNECT".into()],
                )
                .unwrap()
                .allowed
        );
        catalog
            .grant_privilege(GrantPrivilegeRequest {
                id: GrantId::new(),
                principal_id: role.id,
                resource: ResourceRef::Database(first),
                privilege: "TEMP".into(),
                grantable: true,
                grantor: None,
            })
            .unwrap();
        assert!(
            engine
                .authorize_grant(
                    request_in_db(
                        user.id,
                        Action::ManageGrants,
                        ResourceRef::Database(first),
                        Some(first)
                    ),
                    &["TEMPORARY".into()],
                )
                .unwrap()
                .allowed
        );
    }

    #[test]
    fn direct_grant_allows() {
        let catalog = Arc::new(MemoryCatalog::new());
        let user = catalog
            .create_role(CreateRoleRequest {
                id: nodus_catalog::PrincipalId::new(),
                name: "alice".into(),
                principal_type: PrincipalType::User,
                database_id: None,

                attributes: Default::default(),
            })
            .unwrap();
        let table = ResourceRef::Table(TableId::new());
        catalog
            .grant_privilege(GrantPrivilegeRequest {
                id: nodus_catalog::GrantId::new(),
                principal_id: user.id,
                resource: table.clone(),
                privilege: "SELECT".into(),

                grantable: false,
                grantor: None,
            })
            .unwrap();
        let engine = DefaultAuthzEngine::new(catalog);
        let decision = engine
            .authorize(request(user.id, vec![], Action::Select, table))
            .unwrap();
        assert!(decision.allowed);
    }

    #[test]
    fn role_grant_allows_member() {
        let catalog = Arc::new(MemoryCatalog::new());
        let role = catalog
            .create_role(CreateRoleRequest {
                id: nodus_catalog::PrincipalId::new(),
                name: "readers".into(),
                principal_type: PrincipalType::Role,
                database_id: None,

                attributes: Default::default(),
            })
            .unwrap();
        let user = catalog
            .create_role(CreateRoleRequest {
                id: nodus_catalog::PrincipalId::new(),
                name: "bob".into(),
                principal_type: PrincipalType::User,
                database_id: None,

                attributes: Default::default(),
            })
            .unwrap();
        catalog
            .add_role_member(AddRoleMemberRequest {
                role_principal_id: role.id,
                member_id: user.id,

                admin_option: false,
                grantor: None,
            })
            .unwrap();
        let table = ResourceRef::Table(TableId::new());
        catalog
            .grant_privilege(GrantPrivilegeRequest {
                id: nodus_catalog::GrantId::new(),
                principal_id: role.id,
                resource: table.clone(),
                privilege: "SELECT".into(),

                grantable: false,
                grantor: None,
            })
            .unwrap();
        let engine = DefaultAuthzEngine::new(catalog);
        // Member inherits the role's privilege; a non-member would be denied.
        let decision = engine
            .authorize(request(user.id, vec![], Action::Select, table.clone()))
            .unwrap();
        assert!(decision.allowed);
        let stranger = engine
            .authorize(request(PrincipalId::new(), vec![], Action::Select, table))
            .unwrap();
        assert!(!stranger.allowed);
    }

    #[test]
    fn database_scoped_grants_and_superuser_are_limited_to_their_database() {
        let catalog = Arc::new(MemoryCatalog::new());
        let db1 = database(&catalog, "db1");
        let db2 = database(&catalog, "db2");
        let user = principal(&catalog, "scoped", PrincipalType::User, Some(db1));
        let table = ResourceRef::Table(TableId::new());
        grant(&catalog, user.id, table.clone(), "SELECT");
        grant(&catalog, user.id, ResourceRef::System, "ALL");
        let engine = DefaultAuthzEngine::new(catalog);

        assert!(
            engine
                .authorize(request_in_db(
                    user.id,
                    Action::Select,
                    table.clone(),
                    Some(db1)
                ))
                .unwrap()
                .allowed
        );
        assert!(
            !engine
                .authorize(request_in_db(
                    user.id,
                    Action::Select,
                    table.clone(),
                    Some(db2)
                ))
                .unwrap()
                .allowed
        );
        assert!(
            !engine
                .authorize(request_in_db(user.id, Action::Select, table, None))
                .unwrap()
                .allowed
        );
        assert!(
            engine
                .authorize(request_in_db(
                    user.id,
                    Action::ManageGrants,
                    ResourceRef::System,
                    Some(db1),
                ))
                .unwrap()
                .allowed
        );
        assert!(
            !engine
                .authorize(request_in_db(
                    user.id,
                    Action::ManageGrants,
                    ResourceRef::System,
                    Some(db2),
                ))
                .unwrap()
                .allowed
        );
    }

    #[test]
    fn database_scoped_role_inheritance_is_limited_to_their_database() {
        let catalog = Arc::new(MemoryCatalog::new());
        let db1 = database(&catalog, "db1");
        let db2 = database(&catalog, "db2");
        let role = principal(&catalog, "readers", PrincipalType::Role, Some(db1));
        let member = principal(&catalog, "member", PrincipalType::User, None);
        catalog
            .add_role_member(AddRoleMemberRequest {
                role_principal_id: role.id,
                member_id: member.id,
                admin_option: false,
                grantor: None,
            })
            .unwrap();
        let table = ResourceRef::Table(TableId::new());
        grant(&catalog, role.id, table.clone(), "SELECT");
        let engine = DefaultAuthzEngine::new(catalog);

        assert!(
            engine
                .authorize(request_in_db(
                    member.id,
                    Action::Select,
                    table.clone(),
                    Some(db1)
                ))
                .unwrap()
                .allowed
        );
        assert!(
            !engine
                .authorize(request_in_db(member.id, Action::Select, table, Some(db2)))
                .unwrap()
                .allowed
        );
    }

    #[test]
    fn database_scoped_ownership_is_limited_to_their_database() {
        let catalog = Arc::new(MemoryCatalog::new());
        let db1 = database(&catalog, "db1");
        let db2 = database(&catalog, "db2");
        let owner = principal(&catalog, "owner", PrincipalType::User, Some(db1));
        let schema = catalog
            .create_schema(nodus_catalog::CreateSchemaRequest {
                id: nodus_catalog::SchemaId::new(),
                database_id: db1,
                name: "public".into(),
                owner_role_id: None,
                managed_access: false,
            })
            .unwrap();
        let table = catalog
            .create_table(nodus_catalog::CreateTableRequest {
                id: TableId::new(),
                database_id: db1,
                schema_id: schema.id,
                name: "t".into(),
                columns: vec![],
                constraints: vec![],
                view_query: None,
                materialized_query: None,
                parents: vec![],
                partition_by: None,
                partition_bound: None,
            })
            .unwrap();
        catalog
            .update_table_descriptor(nodus_catalog::TableDescriptorChange::SetOwner {
                table_id: table.id,
                owner_role_id: Some(nodus_catalog::RoleId(owner.id.0)),
            })
            .unwrap();
        let engine = DefaultAuthzEngine::new(catalog);
        let resource = ResourceRef::Table(table.id);

        assert!(
            engine
                .authorize(request_in_db(
                    owner.id,
                    Action::Select,
                    resource.clone(),
                    Some(db1)
                ))
                .unwrap()
                .allowed
        );
        assert!(
            !engine
                .authorize(request_in_db(owner.id, Action::Select, resource, Some(db2)))
                .unwrap()
                .allowed
        );
    }
}
