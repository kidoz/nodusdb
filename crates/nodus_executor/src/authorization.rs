//! SQL object checks and the audit decision shared with sequence evaluation.
use super::*;

impl MemExecutor {
    fn authorization_request(
        &self,
        ctx: &ExecutionContext,
        action: Action,
        resource: ResourceRef,
    ) -> AuthzRequest {
        // A session's `SET ROLE` replaces the principal privileges are
        // checked as; its memberships come from the catalog.
        let session_role = self.session_role(&ctx.session_id);
        let principal_id = session_role
            .as_ref()
            .map_or(ctx.principal_id, |role| role.id);
        let active_roles = if session_role.is_some() {
            Vec::new()
        } else {
            ctx.active_roles.clone()
        };
        AuthzRequest {
            principal_id,
            active_roles,
            action,
            resource,
            context: AuthzContext {
                database_id: ctx.database_id,
            },
        }
    }

    /// Deny-by-default authorization gate for a single action on a resource.
    pub(crate) fn authorize(
        &self,
        ctx: &ExecutionContext,
        action: Action,
        resource: ResourceRef,
    ) -> Result<()> {
        if let ResourceRef::Table(id) = &resource {
            let table = self.types_catalog.get_table_by_id(*id)?;
            let schema = self.types_catalog.get_schema_by_id(table.schema_id)?;
            if !crate::search_path::is_temp_schema(&schema.name) {
                let container = ResourceRef::Schema(schema.id);
                let check = self.authorization_request(ctx, Action::Usage, container.clone());
                let decision = self.authz.authorize(check)?;
                if !decision.allowed {
                    return self.enforce_authorization(ctx, Action::Usage, container, decision);
                }
            }
        }
        let request = self.authorization_request(ctx, action.clone(), resource.clone());
        let decision = self.authz.authorize(request)?;
        self.enforce_authorization(ctx, action, resource, decision)
    }

    pub(crate) fn authorize_grant(
        &self,
        ctx: &ExecutionContext,
        resource: ResourceRef,
        privileges: &[String],
    ) -> Result<()> {
        let request = self.authorization_request(ctx, Action::ManageGrants, resource.clone());
        let decision = self.authz.authorize_grant(request, privileges)?;
        self.enforce_authorization(ctx, Action::ManageGrants, resource, decision)
    }

    fn enforce_authorization(
        &self,
        ctx: &ExecutionContext,
        action: Action,
        resource: ResourceRef,
        decision: AuthzDecision,
    ) -> Result<()> {
        Self::audit_and_enforce(
            self.audit.as_ref(),
            ctx.principal_id,
            &ctx.session_id,
            action,
            resource,
            decision,
        )
    }

    pub(super) fn audit_and_enforce(
        audit: &dyn AuditSink,
        actor: nodus_catalog::PrincipalId,
        session: &str,
        action: Action,
        resource: ResourceRef,
        decision: AuthzDecision,
    ) -> Result<()> {
        // Successful plain reads are not audited; denials and other decisions are.
        if !decision.allowed || !matches!(action, Action::Select) {
            audit.record_or_log(AuditEvent {
                id: AuditEventId::new(),
                time: UtcTimestamp::now(),
                actor,
                action: action.to_privilege().to_string(),
                resource: Some(resource),
                source_ip: None,
                request_id: None,
                session_id: Some(session.to_owned()),
                query_id: None,
                reason: Some(format!("{:?}", decision.reason)),
                result: if decision.allowed {
                    "Success".to_string()
                } else {
                    "Denied".to_string()
                },
                error: if decision.allowed {
                    None
                } else {
                    Some("permission denied".to_string())
                },
                authz_catalog_version: Some(decision.catalog_version),
                target_ts: None,
            });
        }

        if !decision.allowed {
            return Err(crate::error_fields::DbError::new("permission denied")
                .code("42501")
                .into());
        }
        Ok(())
    }
}
