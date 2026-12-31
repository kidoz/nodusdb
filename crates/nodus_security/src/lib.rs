use hmac::{Hmac, KeyInit, Mac};
use nodus_catalog::{
    CatalogReader, DatabaseId, DescriptorState, PrincipalId, PrincipalType, ResourceRef, RoleId,
};
use nodus_temporal::UtcTimestamp;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use subtle::ConstantTimeEq;
use uuid::Uuid;

pub mod scram;
pub use scram::{ClientFirst, ScramError, ScramKeys, ScramVerifier};

/// Compares two byte strings in constant time (independent of where they first
/// differ), so secret comparisons — passwords, bearer tokens — don't leak their
/// contents through timing. Returns `false` for differing lengths.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.ct_eq(b).into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Session {
    pub session_id: String,
    pub principal_id: PrincipalId,
    pub active_roles: Vec<RoleId>,
    pub database_id: Option<DatabaseId>,
}

/// A point-in-time snapshot of an active session for the admin inspector.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionInfo {
    pub session_id: String,
    pub principal_id: PrincipalId,
    pub current_query: Option<String>,
    pub started_at: UtcTimestamp,
    pub cancelled: bool,
}

struct SessionEntry {
    principal_id: PrincipalId,
    database_id: Option<DatabaseId>,
    current_query: Option<String>,
    active_query: bool,
    started_at: UtcTimestamp,
    terminate: Arc<AtomicBool>,
    query_cancel: Arc<AtomicBool>,
    backend_key: Option<(i32, i32)>,
}

/// Tracks live client sessions so operators can inspect and cancel them.
///
/// `register` hands back a termination token the session's work loop should
/// poll between statements; `kill` flips that token. This is the mechanism
/// behind the admin "active queries" view and `KILL`/`pg_terminate_backend`.
#[derive(Default)]
pub struct SessionRegistry {
    sessions: RwLock<HashMap<String, SessionEntry>>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a session and returns its termination token.
    pub fn register(&self, session: &Session) -> Arc<AtomicBool> {
        let terminate = Arc::new(AtomicBool::new(false));
        self.sessions.write().unwrap().insert(
            session.session_id.clone(),
            SessionEntry {
                principal_id: session.principal_id,
                database_id: session.database_id,
                current_query: None,
                active_query: false,
                started_at: UtcTimestamp::now(),
                terminate: terminate.clone(),
                query_cancel: Arc::new(AtomicBool::new(false)),
                backend_key: None,
            },
        );
        terminate
    }

    pub fn deregister(&self, session_id: &str) {
        self.sessions.write().unwrap().remove(session_id);
    }

    pub fn set_current_query(&self, session_id: &str, sql: impl Into<String>) {
        if let Some(e) = self.sessions.write().unwrap().get_mut(session_id) {
            e.current_query = Some(sql.into());
            e.active_query = true;
        }
    }

    pub fn finish_current_query(&self, session_id: &str) {
        if let Some(e) = self.sessions.write().unwrap().get_mut(session_id) {
            e.active_query = false;
            e.query_cancel.store(false, Ordering::SeqCst);
        }
    }

    pub fn clear_current_query(&self, session_id: &str) {
        if let Some(e) = self.sessions.write().unwrap().get_mut(session_id) {
            e.current_query = None;
            e.active_query = false;
            e.query_cancel.store(false, Ordering::SeqCst);
        }
    }

    /// Admit a login and claim its slot under the same lock. Startup has
    /// already registered the connection with an anonymous principal.
    pub fn admit_login(
        &self,
        session_id: &str,
        principal_id: PrincipalId,
        database_id: DatabaseId,
        limit: i32,
    ) -> bool {
        let Ok(mut sessions) = self.sessions.write() else {
            return false;
        };
        if limit >= 0
            && sessions
                .values()
                .filter(|s| s.principal_id == principal_id)
                .count()
                >= limit as usize
        {
            return false;
        }
        let Some(entry) = sessions.get_mut(session_id) else {
            return false;
        };
        entry.principal_id = principal_id;
        entry.database_id = Some(database_id);
        true
    }

    pub fn update_principal(&self, session_id: &str, principal_id: PrincipalId) {
        if let Some(e) = self.sessions.write().unwrap().get_mut(session_id) {
            e.principal_id = principal_id;
        }
    }

    pub fn update_database(&self, session_id: &str, database_id: DatabaseId) {
        if let Some(e) = self.sessions.write().unwrap().get_mut(session_id) {
            e.database_id = Some(database_id);
        }
    }

    pub fn register_backend_key(&self, session_id: &str, pid: i32, secret_key: i32) {
        if let Some(e) = self.sessions.write().unwrap().get_mut(session_id) {
            e.backend_key = Some((pid, secret_key));
        }
    }

    /// Requests cancellation of a session. Returns false if it is not known.
    pub fn kill(&self, session_id: &str) -> bool {
        match self.sessions.read().unwrap().get(session_id) {
            Some(e) => {
                e.terminate.store(true, Ordering::SeqCst);
                true
            }
            None => false,
        }
    }

    pub fn is_cancelled(&self, session_id: &str) -> bool {
        self.sessions
            .read()
            .unwrap()
            .get(session_id)
            .map(|e| e.terminate.load(Ordering::SeqCst))
            .unwrap_or(false)
    }

    /// Requests cancellation of the currently running query for a backend key.
    ///
    /// PostgreSQL cancel requests are one-shot and should not kill the session.
    /// If the session is idle, the request is accepted but has no later effect.
    pub fn cancel_backend_query(&self, pid: i32, secret_key: i32) -> bool {
        let guard = self.sessions.read().unwrap();
        if let Some(entry) = guard
            .values()
            .find(|e| e.backend_key == Some((pid, secret_key)))
        {
            if entry.active_query {
                entry.query_cancel.store(true, Ordering::SeqCst);
            }
            true
        } else {
            false
        }
    }

    pub fn is_query_cancelled(&self, session_id: &str) -> bool {
        self.sessions
            .read()
            .unwrap()
            .get(session_id)
            .map(|e| e.query_cancel.load(Ordering::SeqCst))
            .unwrap_or(false)
    }

    /// Lists active sessions for the inspector.
    pub fn list(&self) -> Vec<SessionInfo> {
        self.sessions
            .read()
            .unwrap()
            .iter()
            .map(|(id, e)| SessionInfo {
                session_id: id.clone(),
                principal_id: e.principal_id,
                current_query: e.current_query.clone(),
                started_at: e.started_at,
                cancelled: e.terminate.load(Ordering::SeqCst)
                    || e.query_cancel.load(Ordering::SeqCst),
            })
            .collect()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("authentication failed for user '{0}'")]
    InvalidCredentials(String),
    #[error("unknown user '{0}'")]
    UnknownUser(String),
}

/// A stored credential: the principal it authenticates plus the SCRAM-SHA-256
/// verifier material (a random per-user salt, the iteration count, and the
/// derived `StoredKey`/`ServerKey`). The same material backs both the SASL/SCRAM
/// wire flow and direct password checks (admin Basic auth); the iteration count
/// is stored alongside so the work factor can be raised later without
/// invalidating existing credentials. Plaintext passwords are never retained.
#[derive(Debug, Clone)]
struct StoredCredential {
    identity: CredentialIdentity,
    keys: ScramKeys,
}

#[derive(Debug, Clone, Copy)]
enum CredentialIdentity {
    Principal(PrincipalId),
    /// An operator-configured credential, not a password belonging to a catalog
    /// user. Only the active global `nodus` user with direct System ALL qualifies.
    BootstrapAdministrator,
}

/// PBKDF2-HMAC-SHA256 work factor. A deliberate cost (vs. a single SHA-256) so an
/// attacker who exfiltrates the credential store can't brute-force at hash speed.
///
/// Capped at 100_000 because this same count is advertised on the wire as the
/// SCRAM `i=` parameter, and conforming PostgreSQL clients refuse to authenticate
/// against a server that asks for more: pgjdbc and libpq (via `postgres-protocol`)
/// both reject any server iteration count above 100_000 to bound the PBKDF2 work a
/// malicious server can force on them (CVE-2026-42198). A higher value (e.g. the
/// OWASP storage recommendation of 600_000) is therefore *not* interoperable —
/// every real driver would fail login with an "authentication error". 100_000 is
/// 24x the PostgreSQL default of 4096 and exactly the maximum modern clients accept.
///
/// The count each credential was derived with is stored alongside it
/// (`ScramKeys::iterations`) and used for verification, so this can be lowered
/// without invalidating existing credentials.
pub const PBKDF2_ITERATIONS: u32 = 100_000;

type HmacSha256 = Hmac<Sha256>;

/// PBKDF2-HMAC-SHA256 with a single 32-byte output block (`dkLen == hLen`), which
/// is exactly the SCRAM `SaltedPassword` for SHA-256. Implemented over `hmac`
/// directly since no `pbkdf2` crate is vendored.
pub(crate) fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let base = HmacSha256::new_from_slice(password).expect("HMAC accepts any key length");
    let prf = |parts: &[&[u8]]| -> [u8; 32] {
        let mut mac = base.clone();
        for part in parts {
            mac.update(part);
        }
        let mut out = [0u8; 32];
        out.copy_from_slice(&mac.finalize().into_bytes());
        out
    };
    // U1 = PRF(password, salt || INT_32_BE(1)); DK = U1 ^ U2 ^ … ^ Uc.
    let mut u = prf(&[salt, &1u32.to_be_bytes()]);
    let mut dk = u;
    for _ in 1..iterations.max(1) {
        u = prf(&[&u]);
        for (acc, x) in dk.iter_mut().zip(u.iter()) {
            *acc ^= *x;
        }
    }
    dk
}

/// Authenticates a `(username, password)` pair and issues a [`Session`].
pub trait Authenticator: Send + Sync {
    fn authenticate(&self, username: &str, password: &str) -> Result<Session, AuthError>;
}

/// In-memory credential store. Each password is kept as SCRAM-SHA-256 verifier
/// material, which serves both the SASL/SCRAM wire handshake (passwords never
/// cross the wire) and direct password checks for the admin HTTP API. Role
/// membership for an issued session is resolved from the catalog so the session
/// reflects current grants.
pub struct PasswordAuthenticator {
    credentials: RwLock<HashMap<String, StoredCredential>>,
    catalog: Arc<dyn CatalogReader>,
}

/// None means an invalid stored date. Login fails closed for these records.
pub fn password_valid_at(until: &str, now: UtcTimestamp) -> Option<bool> {
    match until.trim().to_ascii_lowercase().as_str() {
        "infinity" | "+infinity" => Some(true),
        "-infinity" => Some(false),
        _ => Some(now < UtcTimestamp::parse_utc(until)?),
    }
}

impl PasswordAuthenticator {
    pub fn new(catalog: Arc<dyn CatalogReader>) -> Self {
        Self {
            credentials: RwLock::new(HashMap::new()),
            catalog,
        }
    }

    /// Registers (or replaces) a user's password. A fresh 128-bit salt is
    /// generated here and the SCRAM keys are derived, so callers never deal with
    /// hashing or the password beyond this call.
    pub fn set_password(&self, username: &str, principal_id: PrincipalId, password: &str) {
        self.register_password(
            username,
            CredentialIdentity::Principal(principal_id),
            password,
        );
    }

    /// Registers the explicitly configured bootstrap operator password. Snapshot
    /// installation can replace node-local bootstrap IDs with the cluster's ID.
    /// Each new session resolves the already-privileged global administrator;
    /// this never creates principals or restores revoked grants. Ordinary user
    /// credentials registered with `set_password` never follow a name replacement.
    pub fn set_bootstrap_password(&self, password: &str) {
        self.register_password(
            "nodus",
            CredentialIdentity::BootstrapAdministrator,
            password,
        );
    }

    fn register_password(&self, username: &str, identity: CredentialIdentity, password: &str) {
        let salt = Uuid::new_v4().as_bytes().to_vec();
        let keys = ScramKeys::derive(password, salt, PBKDF2_ITERATIONS);
        self.credentials
            .write()
            .unwrap()
            .insert(username.to_string(), StoredCredential { identity, keys });
    }

    /// Returns the stored SCRAM verifier material for `username`, if known. Used
    /// by the SASL/SCRAM startup handler to run a challenge/response without ever
    /// seeing the plaintext password.
    pub fn scram_keys(&self, username: &str) -> Option<ScramKeys> {
        if let Some(credential) = self.credentials.read().unwrap().get(username) {
            return Some(credential.keys.clone());
        }
        // A role's verifier is the catalog's (`CREATE ROLE ... LOGIN
        // PASSWORD '...'`), as PostgreSQL keeps it in `pg_authid`.
        let principal = self.catalog.get_principal_by_name(username).ok()?;
        if !principal.attributes.can_login {
            return None;
        }
        ScramKeys::from_verifier_string(principal.attributes.password.as_deref()?)
    }

    /// Whether the catalog knows no principal named `username` — PostgreSQL
    /// reports that differently from a failed password.
    pub fn unknown_role(&self, username: &str) -> bool {
        self.catalog.get_principal_by_name(username).is_err()
    }

    /// Whether the catalog knows `username` as a principal that may not log
    /// in — PostgreSQL reports that differently from a failed password.
    pub fn may_not_log_in(&self, username: &str) -> bool {
        self.catalog
            .get_principal_by_name(username)
            .is_ok_and(|principal| !principal.attributes.can_login)
    }

    pub fn connection_limit(&self, id: PrincipalId) -> Result<i32, AuthError> {
        let role = self
            .catalog
            .get_principal_by_id(id)
            .map_err(|_| AuthError::InvalidCredentials(id.to_string()))?;
        Ok(if role.attributes.superuser {
            -1
        } else {
            role.attributes.connection_limit
        })
    }

    /// Resolves a startup database and verifies that a database-scoped
    /// principal is used only in that database. All logins require CONNECT.
    pub fn database_access(
        &self,
        principal_id: PrincipalId,
        database: &str,
    ) -> Result<DatabaseId, AuthError> {
        let database = self
            .catalog
            .get_database(database)
            .map_err(|_| AuthError::InvalidCredentials(database.to_string()))?;
        let principal = self
            .catalog
            .get_principal_by_id(principal_id)
            .map_err(|_| AuthError::InvalidCredentials(database.name.clone()))?;
        if principal.database_id.is_some_and(|id| id != database.id) {
            return Err(AuthError::InvalidCredentials(database.name));
        }
        use nodus_authz::{Action, AuthzContext, AuthzEngine, AuthzRequest, DefaultAuthzEngine};
        let decision = DefaultAuthzEngine::new(self.catalog.clone()).authorize(AuthzRequest {
            principal_id,
            active_roles: vec![],
            action: Action::Connect,
            resource: ResourceRef::Database(database.id),
            context: AuthzContext {
                database_id: Some(database.id),
            },
        });
        if !decision.is_ok_and(|d| d.allowed) {
            return Err(AuthError::InvalidCredentials(database.name));
        }
        Ok(database.id)
    }

    /// Issues a session for an already-authenticated user (e.g. after a SCRAM
    /// exchange has verified the client's proof). Rechecks identity and current
    /// bootstrap eligibility after the exchange, including snapshot replacement.
    pub fn issue_session(&self, username: &str) -> Result<Session, AuthError> {
        if let Some(identity) = self
            .credentials
            .read()
            .unwrap()
            .get(username)
            .map(|c| c.identity)
        {
            return self.build_session(username, identity);
        }
        // A role the catalog holds a password for, and that may log in.
        let principal = self
            .catalog
            .get_principal_by_name(username)
            .map_err(|_| AuthError::UnknownUser(username.to_string()))?;
        if !principal.attributes.can_login || principal.attributes.password.is_none() {
            return Err(AuthError::InvalidCredentials(username.to_string()));
        }
        self.build_session(username, CredentialIdentity::Principal(principal.id))
    }

    fn build_session(
        &self,
        username: &str,
        identity: CredentialIdentity,
    ) -> Result<Session, AuthError> {
        let denied = || AuthError::InvalidCredentials(username.to_owned());
        let principal = match identity {
            CredentialIdentity::Principal(id) => self.catalog.get_principal_by_id(id),
            CredentialIdentity::BootstrapAdministrator => {
                self.catalog.get_principal_by_name("nodus")
            }
        }
        .map_err(|_| denied())?;
        if principal.name != username
            || principal
                .attributes
                .valid_until
                .as_deref()
                .is_some_and(|until| password_valid_at(until, UtcTimestamp::now()) != Some(true))
            || principal.state != DescriptorState::Public
            || !(matches!(
                principal.principal_type,
                PrincipalType::User | PrincipalType::ServiceAccount
            ) || principal.attributes.can_login)
        {
            return Err(denied());
        }
        if matches!(identity, CredentialIdentity::BootstrapAdministrator) {
            let grants = self
                .catalog
                .get_grants_for_resource(ResourceRef::System)
                .map_err(|_| denied())?;
            if principal.principal_type != PrincipalType::User
                || principal.database_id.is_some()
                || !grants.iter().any(|g| {
                    g.principal_id == principal.id
                        && g.state == DescriptorState::Public
                        && g.privilege.eq_ignore_ascii_case("ALL")
                })
            {
                return Err(denied());
            }
        }
        let principal_id = principal.id;
        let active_roles = self
            .catalog
            .get_effective_roles(principal_id)
            .map_err(|_| denied())?;
        Ok(Session {
            session_id: Uuid::new_v4().to_string(),
            principal_id,
            active_roles,
            database_id: None,
        })
    }
}

impl Authenticator for PasswordAuthenticator {
    fn authenticate(&self, username: &str, password: &str) -> Result<Session, AuthError> {
        let (identity, keys) = {
            let guard = self.credentials.read().unwrap();
            match guard.get(username) {
                Some(credential) => (credential.identity, credential.keys.clone()),
                None => {
                    // A role of the catalog, as `scram_keys` reads it.
                    let principal = self
                        .catalog
                        .get_principal_by_name(username)
                        .map_err(|_| AuthError::UnknownUser(username.to_string()))?;
                    if !principal.attributes.can_login {
                        return Err(AuthError::InvalidCredentials(username.to_string()));
                    }
                    let keys = principal
                        .attributes
                        .password
                        .as_deref()
                        .and_then(ScramKeys::from_verifier_string)
                        .ok_or_else(|| AuthError::InvalidCredentials(username.to_string()))?;
                    (CredentialIdentity::Principal(principal.id), keys)
                }
            }
        };

        // Re-derive the SCRAM StoredKey from the supplied password and compare it
        // to the stored one in constant time. This keeps the admin Basic-auth
        // path working off the same material the SCRAM handshake uses.
        let candidate = ScramKeys::derive(password, keys.salt.clone(), keys.iterations);
        if !constant_time_eq(&candidate.stored_key, &keys.stored_key) {
            return Err(AuthError::InvalidCredentials(username.to_string()));
        }

        self.build_session(username, identity)
    }
}

/// Connection-level TLS configuration. This is the scaffold consumed by the
/// config and deployment layers; terminating TLS on the pgwire/admin listeners
/// is wired up separately.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TlsConfig {
    pub enabled: bool,
    pub cert_path: Option<String>,
    pub key_path: Option<String>,
}

impl TlsConfig {
    /// Validates that, when TLS is enabled, both a certificate and key path are
    /// present and exist on disk. Returns an error describing the first problem.
    pub fn validate(&self) -> anyhow::Result<()> {
        if !self.enabled {
            return Ok(());
        }
        let cert = self
            .cert_path
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("tls.enabled but cert_path is not set"))?;
        let key = self
            .key_path
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("tls.enabled but key_path is not set"))?;
        if !std::path::Path::new(cert).exists() {
            anyhow::bail!("tls cert_path does not exist: {cert}");
        }
        if !std::path::Path::new(key).exists() {
            anyhow::bail!("tls key_path does not exist: {key}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodus_catalog::{
        CatalogWriter, CreateRoleRequest, MemoryCatalog, PrincipalType, RoleAttributes,
    };

    fn user(catalog: &MemoryCatalog, name: &str) -> PrincipalId {
        catalog
            .create_role(CreateRoleRequest {
                id: PrincipalId::new(),
                name: name.into(),
                principal_type: PrincipalType::User,
                database_id: None,

                attributes: Default::default(),
            })
            .unwrap()
            .id
    }

    #[test]
    fn a_roles_catalog_verifier_logs_it_in() {
        let local = Arc::new(MemoryCatalog::new());
        let verifier = ScramKeys::derive(
            "role-secret",
            Uuid::new_v4().as_bytes().to_vec(),
            PBKDF2_ITERATIONS,
        )
        .to_verifier_string();
        let role = local
            .create_role(CreateRoleRequest {
                id: PrincipalId::new(),
                name: "librarian".into(),
                principal_type: PrincipalType::Role,
                database_id: None,
                attributes: RoleAttributes {
                    can_login: true,
                    password: Some(verifier),
                    ..Default::default()
                },
            })
            .unwrap();
        let auth = PasswordAuthenticator::new(local.clone());
        // The SASL handshake reads the verifier from the catalog.
        assert!(auth.scram_keys("librarian").is_some());
        assert_eq!(
            auth.issue_session("librarian").unwrap().principal_id,
            role.id
        );
        assert!(auth.authenticate("librarian", "role-secret").is_ok());
        assert!(auth.authenticate("librarian", "wrong").is_err());
        // A role that may not log in is named as such.
        let nologin = local
            .create_role(CreateRoleRequest {
                id: PrincipalId::new(),
                name: "auditor".into(),
                principal_type: PrincipalType::Role,
                database_id: None,
                attributes: RoleAttributes {
                    password: Some(
                        ScramKeys::derive("pw", vec![1, 2, 3], PBKDF2_ITERATIONS)
                            .to_verifier_string(),
                    ),
                    ..Default::default()
                },
            })
            .unwrap();
        assert!(!nologin.attributes.can_login);
        assert!(auth.scram_keys("auditor").is_none());
        assert!(auth.may_not_log_in("auditor"));
        assert!(!auth.may_not_log_in("librarian"));
        assert!(auth.unknown_role("nobody"));
        assert!(!auth.unknown_role("librarian"));
    }

    #[test]
    fn ordinary_credentials_never_follow_replaced_principals() {
        let local = Arc::new(MemoryCatalog::new());
        let old_id = user(&local, "alice");
        let auth = PasswordAuthenticator::new(local.clone());
        auth.set_password("alice", old_id, "alice-secret");
        assert_eq!(auth.issue_session("alice").unwrap().principal_id, old_id);
        let incoming = MemoryCatalog::new();
        let new_id = user(&incoming, "alice");
        assert_ne!(old_id, new_id);
        local
            .install_raft_catalog(&incoming.export_raft_catalog().unwrap(), &mut || Ok(()))
            .unwrap();
        assert!(auth.authenticate("alice", "alice-secret").is_err());
        assert!(auth.issue_session("alice").is_err());
    }

    #[test]
    fn bootstrap_password_rejects_roles_service_accounts_and_database_scoped_users() {
        use nodus_catalog::{GrantId, GrantPrivilegeRequest};
        for (principal_type, database_id) in [
            (PrincipalType::Role, None),
            (PrincipalType::ServiceAccount, None),
            (PrincipalType::User, Some(DatabaseId::new())),
        ] {
            let catalog = Arc::new(MemoryCatalog::new());
            let id = PrincipalId::new();
            catalog
                .create_role(CreateRoleRequest {
                    id,
                    name: "nodus".into(),
                    principal_type,
                    database_id,

                    attributes: Default::default(),
                })
                .unwrap();
            catalog
                .grant_privilege(GrantPrivilegeRequest {
                    id: GrantId::new(),
                    principal_id: id,
                    resource: ResourceRef::System,
                    privilege: "ALL".into(),

                    grantable: false,
                    grantor: None,
                })
                .unwrap();
            let auth = PasswordAuthenticator::new(catalog);
            auth.set_bootstrap_password("operator-secret");
            assert!(auth.authenticate("nodus", "operator-secret").is_err());
            assert!(auth.issue_session("nodus").is_err());
        }
    }

    #[test]
    fn bootstrap_operator_credential_requires_an_existing_global_administrator() {
        use nodus_catalog::{GrantId, GrantPrivilegeRequest, RevokePrivilegeRequest};
        let local = Arc::new(MemoryCatalog::new());
        user(&local, "nodus");
        let auth = PasswordAuthenticator::new(local.clone());
        auth.set_bootstrap_password("operator-secret");
        // A same-name user without explicit administrator authority cannot log in.
        assert!(auth.authenticate("nodus", "operator-secret").is_err());
        assert!(auth.issue_session("nodus").is_err());
        let incoming = MemoryCatalog::new();
        let id = user(&incoming, "nodus");
        incoming
            .grant_privilege(GrantPrivilegeRequest {
                id: GrantId::new(),
                principal_id: id,
                resource: ResourceRef::System,
                privilege: "ALL".into(),

                grantable: false,
                grantor: None,
            })
            .unwrap();
        local
            .install_raft_catalog(&incoming.export_raft_catalog().unwrap(), &mut || Ok(()))
            .unwrap();
        assert_eq!(
            auth.authenticate("nodus", "operator-secret")
                .unwrap()
                .principal_id,
            id
        );
        assert_eq!(auth.issue_session("nodus").unwrap().principal_id, id);
        assert!(auth.authenticate("nodus", "wrong").is_err());
        local
            .revoke_privilege(RevokePrivilegeRequest {
                principal_id: id,
                resource: ResourceRef::System,
                privilege: "ALL".into(),
            })
            .unwrap();
        assert!(auth.issue_session("nodus").is_err());
        assert!(auth.authenticate("nodus", "operator-secret").is_err());
        local
            .install_raft_catalog(
                &MemoryCatalog::new().export_raft_catalog().unwrap(),
                &mut || Ok(()),
            )
            .unwrap();
        assert!(auth.issue_session("nodus").is_err());
    }

    #[test]
    fn authenticate_success_and_failure() {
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
        let auth = PasswordAuthenticator::new(catalog);
        auth.set_password("alice", user.id, "s3cret");

        let session = auth.authenticate("alice", "s3cret").unwrap();
        assert_eq!(session.principal_id, user.id);

        assert!(matches!(
            auth.authenticate("alice", "wrong"),
            Err(AuthError::InvalidCredentials(_))
        ));
        assert!(matches!(
            auth.authenticate("nobody", "x"),
            Err(AuthError::UnknownUser(_))
        ));
    }

    #[test]
    fn pbkdf2_is_deterministic_salted_and_not_plain_sha256() {
        // Deterministic for the same salt+password+iterations.
        let a = pbkdf2_sha256(b"pw", b"salt", 1000);
        let b = pbkdf2_sha256(b"pw", b"salt", 1000);
        assert_eq!(a, b);
        // Salt and iteration count both change the output.
        assert_ne!(a, pbkdf2_sha256(b"pw", b"other-salt", 1000));
        assert_ne!(a, pbkdf2_sha256(b"pw", b"salt", 1001));
        // Not a single SHA-256 of salt||password (that would be the old scheme).
        let single = {
            use sha2::Digest;
            let mut h = sha2::Sha256::new();
            h.update(b"salt");
            h.update(b"pw");
            let mut out = [0u8; 32];
            out.copy_from_slice(&h.finalize());
            out
        };
        assert_ne!(pbkdf2_sha256(b"pw", b"salt", PBKDF2_ITERATIONS), single);
    }

    #[test]
    fn pbkdf2_matches_standard_vectors() {
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        for (count, expected) in [
            (
                1u32,
                "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b",
            ),
            (
                2,
                "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43",
            ),
            (
                4096,
                "c5e478d59288c841aa530db6845c4c8d962893a001ce4e11a4963873aa98134a",
            ),
            (
                1000,
                "0a38253555ce37f5c72a6b703f996814ebf241f203af146e93dcdeb031c5567e",
            ),
        ] {
            let password: &[u8] = if count == 1000 { b"pw" } else { b"password" };
            let actual = hex(&pbkdf2_sha256(password, b"salt", count));
            assert_eq!(actual, expected, "iterations={count}");
        }
    }

    #[test]
    fn constant_time_eq_matches_equality() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd")); // length mismatch
    }

    #[test]
    fn session_registry_inspect_and_kill() {
        let reg = SessionRegistry::new();
        let session = Session {
            session_id: "s1".into(),
            principal_id: PrincipalId::new(),
            active_roles: vec![],
            database_id: None,
        };
        let token = reg.register(&session);
        reg.set_current_query("s1", "SELECT 1");
        reg.register_backend_key("s1", 123, 456);

        let listed = reg.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].current_query.as_deref(), Some("SELECT 1"));
        assert!(!token.load(Ordering::SeqCst));

        assert!(reg.cancel_backend_query(123, 456));
        assert!(reg.is_query_cancelled("s1"));
        reg.clear_current_query("s1");
        assert!(!reg.is_query_cancelled("s1"));

        assert!(reg.kill("s1"));
        assert!(reg.is_cancelled("s1"));
        assert!(token.load(Ordering::SeqCst)); // the running session observes it
        assert!(!reg.kill("missing"));

        reg.deregister("s1");
        assert!(reg.list().is_empty());
    }

    #[test]
    fn tls_validation() {
        let off = TlsConfig::default();
        assert!(off.validate().is_ok());
        let on = TlsConfig {
            enabled: true,
            cert_path: None,
            key_path: None,
        };
        assert!(on.validate().is_err());
    }
}
