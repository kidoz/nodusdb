#![allow(clippy::collapsible_if)]
//! Admin HTTP API (`/api/v1/...`) backed by shared runtime handles.

use anyhow::Context;
use axum::{
    Extension, Json, Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::Engine;
use bytes::Bytes;
use nodus_audit::{AuditEvent, AuditQuery, AuditQueryable, AuditSink};
use nodus_authz::{Action, AuthzContext, AuthzEngine, AuthzExplanation, AuthzRequest};
use nodus_backup::{BackupObject, BackupOrchestrator};
use nodus_catalog::AuditEventId;
use nodus_catalog::{
    CatalogReader, CatalogSnapshot, CatalogWriter, PrincipalId, ResourceRef, ShardId, TableId,
};
use nodus_monitoring::{SlowQuery, SlowQueryLog};
use nodus_security::{SessionInfo, SessionRegistry};
use nodus_sharding::ShardOrchestrator;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use uuid::Uuid;

/// Shared handles the admin endpoints operate on. Grows as more control-plane
/// surfaces are wired in.
use nodus_security::{Authenticator, PasswordAuthenticator};

#[derive(Clone)]
pub struct AdminState {
    pub registry: Arc<SessionRegistry>,
    pub audit: Arc<dyn AuditQueryable>,
    /// Writer side of the audit trail. Every mutating control-plane action is
    /// recorded here by the `require_token` middleware, satisfying the invariant
    /// that web/admin actions must be both authorized AND audited.
    pub audit_sink: Arc<dyn AuditSink>,
    pub authz: Arc<dyn AuthzEngine>,
    pub catalog: Arc<dyn CatalogReader>,
    pub catalog_writer: Arc<dyn CatalogWriter>,
    pub backup: Arc<BackupOrchestrator>,
    pub upgrade: Arc<crate::raft_upgrade::RaftUpgradeCoordinator>,
    pub shards: Arc<ShardOrchestrator>,
    /// Hosts this node's Raft groups; reconciled after placement changes so a
    /// newly placed shard is activated without waiting for a restart.
    pub manager: Arc<crate::multi_raft::MultiRaftManager>,
    /// Shard-command submission bridge; migration-protocol commands are gated
    /// on the durable upgrade authority (see `shard_init_enabled`).
    pub router: crate::raft_router::RaftRouter,
    pub slow_log: Arc<SlowQueryLog>,
    pub kv: Arc<dyn nodus_storage_api::KvEngine>,
    /// In-process query executor, used by the dump-import endpoint to replay
    /// translated statements without a network round-trip.
    pub executor: Arc<dyn nodus_executor::Executor>,
    pub wal_key: Option<[u8; 32]>,
    /// Shared with `AppState`; flipping it makes `/readyz` report not-ready.
    pub draining: Arc<AtomicBool>,
    pub authenticator: Arc<PasswordAuthenticator>,
    pub admin_token: Option<String>,
    /// Explicit opt-in to an unauthenticated admin API: only when this is set does
    /// an anonymous (no-credential) request fall back to the `nodus` superuser.
    /// Off by default, so a misconfigured node never silently exposes superuser.
    pub allow_insecure: bool,
    pub raft_state: nodus_raftstore::server::RaftState,
    pub membership_lock: Arc<tokio::sync::Mutex<()>>,
    /// Serializes backup restores so two never interleave their catalog/KV
    /// mutations into a corrupt result.
    pub restore_lock: Arc<tokio::sync::Mutex<()>>,
    /// Set while a restore mutates the engine; the executor rejects statements
    /// while it is set, so no query observes a partially restored state.
    pub restoring: Arc<AtomicBool>,
    /// Drain/exclusion gate shared with the executor: a restore takes the write
    /// guard to drain in-flight statements and run with exclusive access.
    pub restore_gate: Arc<parking_lot::RwLock<()>>,
    /// Identity of the restore that is mutating the engine ("backup:{id}" or
    /// "pitr:{base}:{target_ts}"). Set while fenced; cleared on success. A
    /// retry after a mid-mutation failure must name the same restore —
    /// overlaying a different backup onto the partial state would silently
    /// merge the two.
    pub restore_in_flight: Arc<parking_lot::Mutex<Option<String>>>,
}

/// Whether the durable upgrade authority has finalized the migration cluster
/// level on this node. Fails closed on any read error. Gates shard mutations
/// and the backup job journal.
fn migration_level_finalized(state: &AdminState) -> bool {
    nodus_raftstore::upgrade::read(state.manager.base_kv().as_ref()).is_ok_and(|authority| {
        authority.cluster_version >= nodus_raftstore::upgrade::MIGRATION_LEVEL
    })
}

/// The 501 payload for shard mutations still behind containment.
fn shard_migration_unavailable() -> Response {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(json!({
            "code": "shard_migration_unavailable",
            "error": "Shard initialization, split, merge, and rebalance are disabled until durable migration and cluster-wide fencing are implemented. Existing shard maps are unchanged; inspect them with GET /api/v1/shards/{table}."
        })),
    )
        .into_response()
}

/// The authenticated principal for a request, made available to handlers via a
/// request extension set by [`require_token`]. Handlers that act on behalf of
/// the caller (e.g. dump import) use this instead of assuming the superuser, so
/// privileges are enforced against the real actor and the audit trail attributes
/// the action correctly.
#[derive(Clone, Copy)]
pub struct AuthPrincipal(pub PrincipalId);

/// The point-in-time recovery target carried by restore requests, lifted from
/// the query string into the audit record. A malformed value audits as `None`:
/// auditing must never fail the request it records.
fn query_target_ts(query: Option<&str>) -> Option<u64> {
    query?
        .split('&')
        .find_map(|pair| pair.strip_prefix("target_ts="))?
        .parse()
        .ok()
}

/// Rejects requests lacking a valid `Authorization: Bearer <token>` header when
/// an admin token is configured. A no-op when no token is set.
async fn require_token(
    State(state): State<AdminState>,
    mut req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let path = req.uri().path();
    let action = match path {
        p if p.starts_with("/api/v1/sessions") => nodus_authz::Action::ManageSessions,
        p if p.starts_with("/api/v1/audit") => nodus_authz::Action::ReadAudit,
        p if p.starts_with("/api/v1/authz/explain") => nodus_authz::Action::ReadAudit,
        p if p.starts_with("/api/v1/roles") => nodus_authz::Action::ManageGrants,
        p if p.starts_with("/api/v1/grants") => nodus_authz::Action::ManageGrants,
        p if p.starts_with("/api/v1/backups") => nodus_authz::Action::ManageBackups,
        p if p.starts_with("/api/v1/import") => nodus_authz::Action::ManageBackups,
        p if p.starts_with("/api/v1/upgrade") => nodus_authz::Action::ManageUpgrades,
        p if p.starts_with("/api/v1/shards") => nodus_authz::Action::ManageShards,
        p if p.starts_with("/api/v1/catalog") => nodus_authz::Action::ManageShards,
        p if p.starts_with("/api/v1/node") => nodus_authz::Action::ManageNode,
        p if p.starts_with("/api/v1/cluster") => nodus_authz::Action::ManageCluster,
        p if p.starts_with("/api/v1/queries") => nodus_authz::Action::ReadAudit,
        _ => return Err(StatusCode::FORBIDDEN),
    };

    let principal_id = if let Some(auth) = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
    {
        if let Some(basic) = auth.strip_prefix("Basic ") {
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(basic)
                .map_err(|_| StatusCode::UNAUTHORIZED)?;
            let s = String::from_utf8(decoded).map_err(|_| StatusCode::UNAUTHORIZED)?;
            let mut parts = s.splitn(2, ':');
            let user = parts.next().unwrap_or("");
            let pass = parts.next().unwrap_or("");
            let authenticator = state.authenticator.clone();
            let user_owned = user.to_owned();
            let pass_owned = pass.to_owned();
            match tokio::task::spawn_blocking(move || {
                authenticator.authenticate(&user_owned, &pass_owned)
            })
            .await
            {
                Ok(Ok(session)) => session.principal_id,
                _ => return Err(StatusCode::UNAUTHORIZED),
            }
        } else if let Some(bearer) = auth.strip_prefix("Bearer ") {
            if let Some(expected) = &state.admin_token {
                if nodus_security::constant_time_eq(bearer.as_bytes(), expected.as_bytes()) {
                    let Ok(p) = state.catalog.get_principal_by_name("nodus") else {
                        return Err(StatusCode::UNAUTHORIZED);
                    };
                    p.id
                } else {
                    return Err(StatusCode::UNAUTHORIZED);
                }
            } else {
                return Err(StatusCode::UNAUTHORIZED);
            }
        } else {
            return Err(StatusCode::UNAUTHORIZED);
        }
    } else {
        // No credentials presented. Fall back to the `nodus` superuser only when
        // an unauthenticated admin API was explicitly opted into; otherwise deny,
        // so an anonymous request can never be silently elevated to superuser
        // (e.g. via SSRF or a co-located low-privilege process on loopback).
        if state.admin_token.is_none() && state.allow_insecure {
            if let Ok(p) = state.catalog.get_principal_by_name("nodus") {
                p.id
            } else {
                return Err(StatusCode::UNAUTHORIZED);
            }
        } else {
            return Err(StatusCode::UNAUTHORIZED);
        }
    };

    // The administrative endpoint itself is cluster-wide. A database named in
    // request parameters must never widen the caller's system privileges.
    let authz_req = nodus_authz::AuthzRequest {
        principal_id,
        active_roles: vec![],
        action: action.clone(),
        resource: nodus_catalog::ResourceRef::System,
        context: nodus_authz::AuthzContext { database_id: None },
    };

    let decision = state
        .authz
        .authorize(authz_req)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Audit every mutation and every authorization denial, including reads. Capture
    // the method/path now because `next.run` consumes `req`. The PITR target is
    // lifted out of the query string so restore audits record it structurally.
    let method = req.method().clone();
    let path = path.to_string();
    let target_ts = query_target_ts(req.uri().query());
    let is_mutation = !matches!(
        method,
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    );
    let record_audit = |result: &str, error: Option<String>| {
        if !is_mutation && decision.allowed {
            return;
        }
        state.audit_sink.record_or_log(AuditEvent {
            id: AuditEventId::new(),
            time: nodus_temporal::UtcTimestamp::now(),
            actor: principal_id,
            action: format!("{action:?}"),
            resource: Some(nodus_catalog::ResourceRef::System),
            source_ip: None,
            request_id: None,
            session_id: None,
            query_id: None,
            reason: Some(format!("{method} {path}")),
            result: result.to_string(),
            error,
            authz_catalog_version: None,
            target_ts,
        });
    };

    if !decision.allowed {
        tracing::debug!(
            "Authorization failed for principal {} on action {:?}",
            principal_id,
            action
        );
        record_audit("Denied", Some("permission denied".to_string()));
        return Err(StatusCode::FORBIDDEN);
    }

    // Make the authenticated principal available to handlers that act on the
    // caller's behalf.
    req.extensions_mut().insert(AuthPrincipal(principal_id));

    // Containment until shard transitions have a durable, cluster-wide fence.
    // Even initializing an empty table races concurrent INSERTs; never change
    // routing based on a process-local lock or an emptiness check. Keep this
    // after authentication/authorization and inside the normal audit path.
    // Replica hosting stays available so existing placements can recover.
    // Shard operations past the fence plan through the V3 journal (init,
    // split, merge) or a guarded atomic placements write (rebalance); all are
    // admitted only once this node's durable upgrade authority has finalized
    // the migration cluster level.
    let shard_op = path.rsplit('/').next();
    let unsafe_shard_mutation = method == axum::http::Method::POST
        && path.starts_with("/api/v1/shards/")
        && matches!(shard_op, Some("init" | "split" | "merge" | "rebalance"))
        && !migration_level_finalized(&state);
    let response = if unsafe_shard_mutation {
        shard_migration_unavailable()
    } else {
        next.run(req).await
    };
    let status = response.status();
    if status.is_success() {
        record_audit("Success", None);
    } else {
        record_audit("Failure", Some(format!("status {}", status.as_u16())));
    }
    Ok(response)
}

pub fn admin_routes(state: AdminState) -> Router {
    Router::new()
        .route("/api/v1/sessions", get(list_sessions))
        .route("/api/v1/sessions/{id}/kill", post(kill_session))
        .route("/api/v1/audit", get(query_audit))
        .route("/api/v1/authz/explain", get(explain_authz))
        .route("/api/v1/roles", get(list_roles).post(create_role))
        .route(
            "/api/v1/grants",
            get(list_grants).post(create_grant).delete(revoke_grant),
        )
        .route("/api/v1/backups", get(list_backups).post(create_backup))
        .route("/api/v1/import", post(import_dump))
        .route("/api/v1/backups/{id}/verify", post(verify_backup))
        .route("/api/v1/backups/{id}", axum::routing::delete(delete_backup))
        .route("/api/v1/backups/{id}/restore", post(restore_backup))
        .route("/api/v1/upgrade", get(upgrade_state))
        .route("/api/v1/upgrade/start", post(upgrade_start))
        .route("/api/v1/upgrade/node-upgraded", post(upgrade_node_upgraded))
        .route("/api/v1/upgrade/finalize", post(upgrade_finalize))
        .route("/api/v1/upgrade/rollback", post(upgrade_rollback))
        .route("/api/v1/shards/{table}/init", post(shards_init))
        .route("/api/v1/shards/{table}", get(shards_map))
        .route("/api/v1/shards/{table}/split", post(shards_split))
        .route("/api/v1/shards/{table}/merge", post(shards_merge))
        .route("/api/v1/shards/{table}/rebalance", post(shards_rebalance))
        .route("/api/v1/shards/{table}/replica", post(shards_replica))
        .route("/api/v1/catalog/table", get(catalog_table))
        .route("/api/v1/cluster/groups", get(cluster_groups))
        .route("/api/v1/queries", get(slow_queries))
        .route("/api/v1/node/drain", post(node_drain))
        .route(
            "/api/v1/node/take-leadership/{shard_id}",
            post(take_leadership),
        )
        .route("/api/v1/cluster/join", post(cluster_join))
        .route("/api/v1/cluster/remove", post(cluster_remove))
        .route_layer(from_fn_with_state(state.clone(), require_token))
        .with_state(state)
}

#[derive(serde::Deserialize)]
pub struct JoinRequest {
    pub node_id: u64,
    pub raft_advertise_addr: String,
}

/// Adds a node to the `shard-meta` Raft group. Designed to be safe under the
/// client's retry loop:
///   - returns `503` (retryable) — never panics — when the meta group hasn't
///     been created yet or this node isn't the leader, so the joining node
///     simply tries another peer / backs off and retries;
///   - is idempotent: a node that is already a voter gets `200 joined` without
///     re-running a membership change.
async fn cluster_join(
    State(state): State<AdminState>,
    Json(req): Json<JoinRequest>,
) -> impl axum::response::IntoResponse {
    let _guard = state.membership_lock.lock().await;
    let Some(raft) = state
        .raft_state
        .rafts
        .read()
        .await
        .get("shard-meta")
        .cloned()
    else {
        // Still bootstrapping — no meta group yet. Retryable.
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "meta group not initialized yet" })),
        );
    };

    let metrics = raft.metrics().borrow().clone();
    let voters: std::collections::BTreeSet<u64> =
        metrics.membership_config.membership().voter_ids().collect();

    // Membership changes must run on the leader. If we're not it, tell the
    // caller to retry (it will cycle to another peer / back off).
    if metrics.current_leader != Some(metrics.id) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "not leader", "leader": metrics.current_leader })),
        );
    }

    if nodus_raftstore::upgrade::read(state.upgrade.kv.as_ref())
        .is_ok_and(|r| r.phase == nodus_raftstore::upgrade::Phase::Finalized)
    {
        return match state
            .upgrade
            .admit_member_locked(req.node_id, &req.raft_advertise_addr)
            .await
        {
            Ok(()) => (
                StatusCode::OK,
                Json(json!({"joined": true, "node_id": req.node_id})),
            ),
            Err(error) => (
                StatusCode::CONFLICT,
                Json(json!({"error": error.to_string()})),
            ),
        };
    }
    if let Err(error) = state.upgrade.check_membership_change() {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error": error.to_string()})),
        );
    }
    if let Err(error) =
        nodus_raftstore::upgrade::admission::validate_address(&req.raft_advertise_addr)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": error.to_string()})),
        );
    }
    let roster = metrics.membership_config.membership();
    if roster.nodes().any(|(id, node)| {
        (*id == req.node_id && node.addr != req.raft_advertise_addr)
            || (*id != req.node_id && node.addr == req.raft_advertise_addr)
    }) {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error": "node ID/address conflict"})),
        );
    }
    if voters.contains(&req.node_id) {
        return (
            StatusCode::OK,
            Json(json!({"joined": true, "node_id": req.node_id, "already_member": true})),
        );
    }
    let node = openraft::BasicNode::new(&req.raft_advertise_addr);
    if let Err(e) = raft.add_learner(req.node_id, node, true).await {
        // Transient (e.g. leadership changed mid-call) — retryable.
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("add_learner failed: {}", e) })),
        );
    }

    let mut members = voters;
    members.insert(req.node_id);
    match raft.change_membership(members, true).await {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({ "joined": true, "node_id": req.node_id })),
        ),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("change_membership failed: {}", e) })),
        ),
    }
}

#[derive(serde::Deserialize)]
pub struct RemoveRequest {
    pub node_id: u64,
}

/// Expels a node from cluster membership — the operator recourse for a
/// permanently dead node that still holds voter slots. The meta group's voter
/// set is the authoritative roster every reconcile pass converges on, so
/// shrinking it here (with `retain = false`, so the node does not linger as a
/// learner) is what stops [`MultiRaftManager::ensure_group_membership`] from
/// ever folding the node back in. Data groups hosted and led by this node are
/// shrunk in the same call; groups led elsewhere converge on their leaders'
/// next reconcile pass.
///
/// Semantics vs. drain: drain keeps membership and only moves leadership off a
/// *live* node; removal is for a node that is gone for good — it never contacts
/// the target, so a dead node does not block its own expulsion.
///
/// Guards and retry behavior mirror `cluster_join`:
///   - `503` (retryable) when there is no meta group yet or this node is not
///     the meta leader — the caller retries against the current leader;
///   - `404` when the node is not a cluster member (nothing to remove; a retry
///     of a completed removal lands here and changes nothing further);
///   - `409` when removal is unsafe: the target is this node itself (issue the
///     removal against a surviving peer so the cluster always has a leader
///     path), it would leave the meta group without voters, or an upgrade has
///     frozen the roster.
async fn cluster_remove(
    State(state): State<AdminState>,
    Json(req): Json<RemoveRequest>,
) -> impl axum::response::IntoResponse {
    let _guard = state.membership_lock.lock().await;
    let Some(raft) = state
        .raft_state
        .rafts
        .read()
        .await
        .get("shard-meta")
        .cloned()
    else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "meta group not initialized yet" })),
        );
    };

    let metrics = raft.metrics().borrow().clone();
    if metrics.current_leader != Some(metrics.id) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "not leader", "leader": metrics.current_leader })),
        );
    }
    // Membership is frozen while an upgrade is in flight, and post-finalization
    // admission is verified-additive only: removal requires the Idle phase.
    if let Err(error) = state.upgrade.check_membership_change() {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error": error.to_string()})),
        );
    }

    let voters: std::collections::BTreeSet<u64> =
        metrics.membership_config.membership().voter_ids().collect();
    let known: std::collections::BTreeSet<u64> = metrics
        .membership_config
        .membership()
        .nodes()
        .map(|(id, _)| *id)
        .collect();
    if !known.contains(&req.node_id) {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("node {} is not a cluster member", req.node_id) })),
        );
    }
    if req.node_id == metrics.id {
        return (
            StatusCode::CONFLICT,
            Json(
                json!({ "error": "refusing to remove the node serving this request; issue the removal against a surviving peer so the cluster keeps a leader path" }),
            ),
        );
    }
    if voters.contains(&req.node_id) && voters.len() <= 1 {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "refusing to remove the last meta-group voter" })),
        );
    }

    let mut target = voters.clone();
    target.remove(&req.node_id);
    if voters.contains(&req.node_id) {
        // `retain = false` fully expels the voter — it must not linger as a
        // learner, or the roster would still list it and reconcile would fold
        // it back into every data group.
        if let Err(e) = raft.change_membership(target, false).await {
            // Transient (e.g. leadership changed mid-call, or the surviving
            // voters cannot currently commit) — retryable.
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": format!("change_membership failed: {}", e) })),
            );
        }
    } else {
        // A learner-only member (an interrupted join): shrinking the voter set
        // would leave it behind, so remove the node record directly.
        if let Err(e) = raft
            .change_membership(
                openraft::ChangeMembers::RemoveNodes(std::collections::BTreeSet::from([
                    req.node_id
                ])),
                false,
            )
            .await
        {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": format!("change_membership failed: {}", e) })),
            );
        }
    }

    // Best-effort: drop the voter from every data group this node leads. The
    // target is never contacted — removal exists precisely for nodes that
    // cannot answer. Groups led by other live nodes keep the dead voter only
    // until their next reconcile pass, which removes non-roster voters.
    let mut groups_updated: Vec<String> = Vec::new();
    let mut groups_pending: Vec<String> = Vec::new();
    let rafts: Vec<(String, nodus_raftstore::server::NodusRaft)> = state
        .raft_state
        .rafts
        .read()
        .await
        .iter()
        .map(|(id, raft)| (id.clone(), raft.clone()))
        .collect();
    for (group_id, raft) in rafts {
        if group_id == crate::multi_raft::META_SHARD {
            continue;
        }
        let metrics = raft.metrics().borrow().clone();
        let membership = metrics.membership_config.membership();
        let group_voters: std::collections::BTreeSet<u64> = membership.voter_ids().collect();
        let is_member = membership.nodes().any(|(id, _)| *id == req.node_id);
        if !is_member {
            continue;
        }
        if metrics.current_leader != Some(metrics.id) {
            groups_pending.push(group_id);
            continue;
        }
        let result = if group_voters.contains(&req.node_id) {
            let mut target = group_voters;
            target.remove(&req.node_id);
            if target.is_empty() {
                groups_pending.push(group_id);
                continue;
            }
            raft.change_membership(target, false).await.map(|_| ())
        } else {
            // Learner-only slot: drop the node record outright.
            raft.change_membership(
                openraft::ChangeMembers::RemoveNodes(std::collections::BTreeSet::from([
                    req.node_id
                ])),
                false,
            )
            .await
            .map(|_| ())
        };
        match result {
            Ok(()) => groups_updated.push(group_id),
            Err(e) => {
                tracing::warn!(
                    "removing node {} from {} failed: {}",
                    req.node_id,
                    group_id,
                    e
                );
                groups_pending.push(group_id);
            }
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "removed": true,
            "node_id": req.node_id,
            "data_groups_updated": groups_updated,
            "data_groups_pending": groups_pending,
        })),
    )
}

async fn slow_queries(State(state): State<AdminState>) -> Json<Vec<SlowQuery>> {
    Json(state.slow_log.list())
}

/// Marks the node as draining: `/readyz` starts failing (so load balancers stop
/// new traffic) and all active sessions are cancelled.
async fn node_drain(State(state): State<AdminState>) -> Json<Value> {
    state.draining.store(true, Ordering::Release);
    let sessions = state.registry.list();
    for s in &sessions {
        state.registry.kill(&s.session_id);
    }

    let mut transfers = 0;
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .connect_timeout(std::time::Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build();
    let rafts = state.raft_state.rafts.read().await;
    let scheme = state.upgrade.transport.scheme();

    for (shard_id, raft) in rafts.iter() {
        let Ok(client) = &client else { break };
        let metrics = raft.metrics().borrow().clone();
        if metrics.state == openraft::ServerState::Leader {
            let voters: Vec<u64> = metrics.membership_config.membership().voter_ids().collect();
            for node in voters {
                if node != metrics.id {
                    if let Some(n) = metrics
                        .membership_config
                        .membership()
                        .nodes()
                        .find(|(k, _)| k == &&node)
                    {
                        if scheme != "https" && state.admin_token.is_none() {
                            continue;
                        }
                        let url = format!(
                            "{}://{}/api/v1/node/take-leadership/{}",
                            scheme, n.1.addr, shard_id
                        );

                        let mut req = client.post(&url);
                        if let Some(token) = &state.admin_token {
                            req = req.bearer_auth(token);
                        }

                        if let Ok(resp) = req.send().await {
                            if resp.status().is_success() {
                                transfers += 1;
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    Json(
        json!({ "draining": true, "sessions_cancelled": sessions.len(), "leadership_transfers": transfers }),
    )
}

async fn take_leadership(
    Path(shard_id): Path<String>,
    State(state): State<AdminState>,
) -> impl axum::response::IntoResponse {
    let rafts = state.raft_state.rafts.read().await;
    if let Some(raft) = rafts.get(&shard_id) {
        if let Err(e) = raft.trigger().elect().await {
            return (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            );
        }
        (
            axum::http::StatusCode::OK,
            Json(json!({ "status": "election_triggered" })),
        )
    } else {
        (
            axum::http::StatusCode::NOT_FOUND,
            Json(json!({ "error": "shard not found" })),
        )
    }
}

/// A session enriched with the authenticated user's name. The registry only
/// tracks the opaque `principal_id`; operators want the human-readable user, so
/// we resolve it against the catalog here (the registry has no catalog handle).
#[derive(serde::Serialize)]
struct SessionView {
    #[serde(flatten)]
    info: SessionInfo,
    /// Resolved name for `principal_id`, or `None` if the principal is anonymous
    /// (pre-authentication) or no longer in the catalog.
    user_name: Option<String>,
}

async fn list_sessions(State(state): State<AdminState>) -> Json<Vec<SessionView>> {
    let views = state
        .registry
        .list()
        .into_iter()
        .map(|info| {
            let user_name = state
                .catalog
                .get_principal_by_id(info.principal_id)
                .ok()
                .map(|p| p.name);
            SessionView { info, user_name }
        })
        .collect();
    Json(views)
}

// ---------------------------------------------------------------------------
// Role / grant management
//
// Mirrors the SQL `CREATE ROLE` / `GRANT` / `REVOKE` path through the same
// catalog writer, so operators can manage RBAC from the CLI/admin API without a
// SQL session. All routes require the `ManageGrants` privilege (see
// `require_token`).
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize)]
struct CreateRoleBody {
    name: String,
}

#[derive(serde::Deserialize)]
struct GrantBody {
    principal: String,
    privilege: String,
    database: String,
    schema: String,
    table: String,
}

async fn list_roles(State(state): State<AdminState>) -> Json<Value> {
    let principals = state.catalog.list_principals().unwrap_or_default();
    let out: Vec<Value> = principals
        .iter()
        .map(|p| {
            json!({
                "id": p.id.to_string(),
                "name": p.name,
                "type": format!("{:?}", p.principal_type),
            })
        })
        .collect();
    Json(json!(out))
}

async fn create_role(
    State(state): State<AdminState>,
    Json(body): Json<CreateRoleBody>,
) -> Response {
    // Catalog writes route through Raft, whose `submit` blocks the calling
    // thread; offload it so we don't block (and panic on) the async reactor.
    let writer = state.catalog_writer.clone();
    let result = tokio::task::spawn_blocking(move || {
        writer.create_role(nodus_catalog::CreateRoleRequest {
            id: PrincipalId::new(),
            name: body.name,
            principal_type: nodus_catalog::PrincipalType::Role,
            database_id: None,
            attributes: Default::default(),
        })
    })
    .await;
    match result {
        Ok(Ok(p)) => (
            StatusCode::OK,
            Json(json!({ "created": true, "id": p.id.to_string(), "name": p.name })),
        )
            .into_response(),
        Ok(Err(e)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "created": false, "error": e.to_string() })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "created": false, "error": format!("task failed: {e}") })),
        )
            .into_response(),
    }
}

async fn list_grants(State(state): State<AdminState>) -> Json<Value> {
    let grants = state.catalog.list_grants().unwrap_or_default();
    let out: Vec<Value> = grants
        .iter()
        .map(|g| {
            let principal = state
                .catalog
                .get_principal_by_id(g.principal_id)
                .map(|p| p.name)
                .unwrap_or_else(|_| g.principal_id.to_string());
            let resource = match &g.resource {
                ResourceRef::Table(id) => state
                    .catalog
                    .get_table_by_id(*id)
                    .map(|t| format!("table {}", t.name))
                    .unwrap_or_else(|_| format!("table {id}")),
                other => format!("{other:?}"),
            };
            json!({
                "id": g.id.to_string(),
                "principal": principal,
                "privilege": g.privilege,
                "resource": resource,
            })
        })
        .collect();
    Json(json!(out))
}

/// Resolves the `(principal, table)` named in a grant request to their ids.
fn resolve_grant_target(
    state: &AdminState,
    body: &GrantBody,
) -> Result<(PrincipalId, TableId), String> {
    let principal = state
        .catalog
        .get_principal_by_name(&body.principal)
        .map_err(|e| e.to_string())?;
    let table = state
        .catalog
        .get_table(&body.database, &body.schema, &body.table)
        .map_err(|e| e.to_string())?;
    Ok((principal.id, table.id))
}

async fn create_grant(State(state): State<AdminState>, Json(body): Json<GrantBody>) -> Response {
    let (principal_id, table_id) = match resolve_grant_target(&state, &body) {
        Ok(ids) => ids,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "granted": false, "error": e })),
            )
                .into_response();
        }
    };
    let writer = state.catalog_writer.clone();
    let privilege = body.privilege.to_uppercase();
    let result = tokio::task::spawn_blocking(move || {
        writer.grant_privileges(nodus_catalog::GrantPrivilegesRequest {
            id: nodus_catalog::GrantId::new(),
            principal_id,
            resource: ResourceRef::Table(table_id),
            privilege,
            grantable: false,
            grantor: None,
        })
    })
    .await;
    match result {
        Ok(Ok(g)) => (
            StatusCode::OK,
            Json(json!({ "granted": true, "id": g.id.to_string() })),
        )
            .into_response(),
        Ok(Err(e)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "granted": false, "error": e.to_string() })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "granted": false, "error": format!("task failed: {e}") })),
        )
            .into_response(),
    }
}

async fn revoke_grant(State(state): State<AdminState>, Json(body): Json<GrantBody>) -> Response {
    let (principal_id, table_id) = match resolve_grant_target(&state, &body) {
        Ok(ids) => ids,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "revoked": false, "error": e })),
            )
                .into_response();
        }
    };
    let writer = state.catalog_writer.clone();
    let privilege = body.privilege.to_uppercase();
    let result = tokio::task::spawn_blocking(move || {
        writer.revoke_privileges(nodus_catalog::RevokePrivilegesRequest {
            principal_id,
            resource: ResourceRef::Table(table_id),
            privilege,
        })
    })
    .await;
    match result {
        Ok(Ok(())) => (StatusCode::OK, Json(json!({ "revoked": true }))).into_response(),
        Ok(Err(e)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "revoked": false, "error": e.to_string() })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "revoked": false, "error": format!("task failed: {e}") })),
        )
            .into_response(),
    }
}

async fn kill_session(State(state): State<AdminState>, Path(id): Path<String>) -> Json<bool> {
    Json(state.registry.kill(&id))
}

async fn query_audit(
    State(state): State<AdminState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let query = AuditQuery {
        actor: params
            .get("actor")
            .and_then(|s| Uuid::parse_str(s).ok())
            .map(PrincipalId),
        action: params.get("action").cloned(),
        result: params.get("result").cloned(),
        since: None,
        until: None,
        limit: params.get("limit").and_then(|s| s.parse().ok()),
    };
    // File-backed queries read and decode rotated segments under the sink lock.
    // A failed read must be distinguishable from a successful empty search.
    let audit = state.audit;
    match tokio::task::spawn_blocking(move || audit.query(&query)).await {
        Ok(Ok(events)) => return Json(events).into_response(),
        Ok(Err(error)) => {
            // A decoder error may include text from the audit record.
            tracing::error!(io_kind = ?error.downcast_ref::<std::io::Error>().map(|e| e.kind()), "audit trail read failed");
        }
        Err(error) => tracing::error!(panic = error.is_panic(), "audit query task failed"),
    }
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"code": "audit_unavailable", "error": "Audit trail unavailable"})),
    )
        .into_response()
}

/// `GET /api/v1/authz/explain?principal=<uuid>&action=SELECT&table=<name>`
/// Returns the step-by-step authorization decision. Table lookups accept
/// optional `database` and `schema` parameters (default.public). Omit `table`
/// to check a cluster-wide `System` action.
async fn explain_authz(
    State(state): State<AdminState>,
    Query(params): Query<HashMap<String, String>>,
) -> Json<AuthzExplanation> {
    let principal_id = params
        .get("principal")
        .and_then(|s| Uuid::parse_str(s).ok())
        .map(PrincipalId)
        .unwrap_or_default();

    let action = params
        .get("action")
        .and_then(|s| Action::from_privilege(s))
        .unwrap_or(Action::Select);

    // Only the resolved descriptor can supply the subject's database scope.
    let database = params.get("database").map_or("default", String::as_str);
    let schema = params.get("schema").map_or("public", String::as_str);
    let (resource, database_id) = match params.get("table") {
        Some(name) => match state.catalog.get_table(database, schema, name) {
            Ok(tbl) => (ResourceRef::Table(tbl.id), Some(tbl.database_id)),
            Err(_) => {
                return Json(AuthzExplanation {
                    is_allowed: false,
                    steps: vec![format!("Table '{name}' not found in {database}.{schema}.")],
                });
            }
        },
        None => (ResourceRef::System, None),
    };

    let explanation = state
        .authz
        .explain(AuthzRequest {
            principal_id,
            active_roles: vec![],
            action,
            resource,
            context: AuthzContext { database_id },
        })
        .unwrap_or(AuthzExplanation {
            is_allowed: false,
            steps: vec!["authorization engine error".into()],
        });
    Json(explanation)
}

async fn list_backups(State(state): State<AdminState>) -> Response {
    match state.backup.list_backups().await {
        Ok(ids) => Json(ids).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": error.to_string() })),
        )
            .into_response(),
    }
}

#[derive(serde::Deserialize)]
pub struct CreateBackupQuery {
    pub parent_backup_id: Option<String>,
}

fn catalog_snapshot_for_backup(
    catalog: &dyn CatalogReader,
    cluster_version: u64,
) -> CatalogSnapshot {
    let mut snapshot = catalog.export_snapshot();
    if cluster_version < 2 {
        snapshot.roles.clear();
        snapshot.memberships.clear();
    }
    snapshot
}

/// Creates a full backup capturing a catalog snapshot and the audit trail.
///
/// At the finalized migration level the backup is journaled on the meta group
/// before any export: the job pins GC for incremental windows, excludes
/// concurrent migrations (and vice versa), and is marked `Failed` by the meta
/// leader's sweep if this node dies mid-export. Below that level the
/// node-local path is unchanged.
async fn create_backup(
    State(state): State<AdminState>,
    Query(query): Query<CreateBackupQuery>,
) -> (StatusCode, Json<Value>) {
    let cluster_version = match nodus_raftstore::upgrade::read(state.upgrade.kv.as_ref()) {
        Ok(record) => record.cluster_version,
        Err(error) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": error.to_string()})),
            );
        }
    };
    let cluster_id = match state.catalog.get_database("default") {
        Ok(database) => database.id.to_string(),
        Err(error) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": format!("read backup cluster identity: {error}")})),
            );
        }
    };
    let journaled = cluster_version >= nodus_raftstore::upgrade::MIGRATION_LEVEL;
    if journaled {
        match crate::migration_coordinator::active_migration(&state.manager).await {
            Ok(Some(active)) => {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": format!("migration in flight for table {active}; backups wait for it to complete or cancel")
                    })),
                );
            }
            Ok(None) => {}
            Err(e) => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({ "error": format!("migration journal scan failed: {e}") })),
                );
            }
        }
    }
    let parent_snapshot_ts = if let Some(parent_id) = query.parent_backup_id.as_ref() {
        match state.backup.load_manifest(parent_id).await {
            Ok(manifest) => Some(manifest.snapshot_ts),
            Err(e) => {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({
                        "error": format!("Failed to load parent backup {parent_id}: {e}")
                    })),
                );
            }
        }
    } else {
        None
    };

    // Plan the journaled job before the export reads anything: an
    // incremental's GC pin (parent snapshot + 1) must cover the whole scan,
    // and a rejected plan means nothing was exported at all. The job id
    // doubles as the manifest's backup id, so the cluster-visible job and the
    // repository object share one identity. `backup_ts` is chosen by the scan
    // below; the manifest carries it.
    let job_id = Uuid::new_v4();
    let mut heartbeat_stop = None;
    if journaled {
        let kind = match query.parent_backup_id.as_ref() {
            Some(parent) => nodus_raftstore::backup::KindV1::Incremental {
                parent: parent.clone(),
            },
            None => nodus_raftstore::backup::KindV1::Full,
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let job = nodus_raftstore::backup::JobV1 {
            job_id,
            backup_id: job_id.to_string(),
            creator: state.manager.node_id(),
            cluster_id: cluster_id.clone(),
            kind,
            backup_ts: 0,
            protected_ts: parent_snapshot_ts.map(|ts| ts.saturating_add(1)),
            updated_at_ms: now_ms,
            phase: nodus_raftstore::backup::PhaseV1::Exporting,
            error: None,
        };
        if let Err(e) = crate::backup_coordinator::plan_job(&state.router, job).await {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": format!("backup job not journaled; nothing exported: {e}")
                })),
            );
        }
        // Heartbeat while the export runs so a long scan is never mistaken
        // for a dead creator by the meta leader's sweep.
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        let heartbeat_router = state.router.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(30));
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let now_ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0);
                        if let Err(e) =
                            crate::backup_coordinator::heartbeat_job(&heartbeat_router, job_id, now_ms).await
                        {
                            tracing::warn!("backup job heartbeat failed: {e}");
                        }
                    }
                    _ = stop_rx.changed() => break,
                }
            }
        });
        heartbeat_stop = Some(stop_tx);
    }
    let result = export_backup(
        &state,
        query.parent_backup_id.as_deref(),
        parent_snapshot_ts,
        &cluster_id,
        cluster_version,
        job_id,
    )
    .await;
    drop(heartbeat_stop);
    match result {
        Ok(manifest) => {
            if journaled
                && let Err(e) = crate::backup_coordinator::complete_job(&state.router, job_id).await
            {
                tracing::warn!("backup job completion not journaled: {e}");
            }
            (
                StatusCode::OK,
                Json(json!({
                    "backup_id": manifest.backup_id,
                    "status": format!("{:?}", manifest.status),
                    "files": manifest.files.len(),
                })),
            )
        }
        Err(error) => {
            let reason = format!("{error:#}");
            if journaled
                && let Err(e) =
                    crate::backup_coordinator::fail_job(&state.router, job_id, reason.clone()).await
            {
                tracing::warn!("backup job failure not journaled: {e}");
            }
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": reason })),
            )
        }
    }
}

struct BackupSnapshot {
    catalog: CatalogSnapshot,
    catalog_version: u64,
    versions: Box<dyn Iterator<Item = anyhow::Result<nodus_storage_api::KvVersion>> + Send>,
}

enum BackupBaseline {
    Timestamp(u64),
    KeyVersions(HashMap<Bytes, u64>),
}

impl BackupBaseline {
    fn scan(
        self,
        kv: &dyn nodus_storage_api::KvEngine,
    ) -> anyhow::Result<Box<dyn Iterator<Item = anyhow::Result<nodus_storage_api::KvVersion>> + Send>>
    {
        let range = nodus_storage_api::KeyRange {
            start: Bytes::new(),
            end: Bytes::from(vec![255u8; 1024]),
        };
        match self {
            Self::Timestamp(since) => kv.scan_versions(range, since, u64::MAX),
            Self::KeyVersions(parent) => {
                let versions = kv.scan_versions(range, 0, u64::MAX)?;
                Ok(Box::new(versions.filter(move |result| {
                    match result {
                        Ok(row) => parent
                            .get(&row.key)
                            .is_none_or(|&known| row.version > known),
                        Err(_) => true,
                    }
                })))
            }
        }
    }
}

fn snapshot_rows(
    catalog: &dyn CatalogReader,
    kv: &dyn nodus_storage_api::KvEngine,
    baseline: BackupBaseline,
    level: u64,
) -> anyhow::Result<BackupSnapshot> {
    Ok(BackupSnapshot {
        catalog: catalog_snapshot_for_backup(catalog, level),
        catalog_version: catalog.get_cluster_version()?.active_version,
        versions: baseline.scan(kv)?,
    })
}

/// Capture committed rows only after every locally hosted replica has applied
/// decisions that were complete on meta at the start of its read barrier. The
/// decision journal's high water changes atomically with each terminal decision.
/// Holding the meta apply read lock at the second check keeps a new decision or
/// catalog publication from crossing the physical MVCC snapshot.
async fn capture_backup_snapshot(
    state: &AdminState,
    baseline: BackupBaseline,
    level: u64,
) -> anyhow::Result<BackupSnapshot> {
    if level < nodus_raftstore::upgrade::TRANSACTIONAL_DDL_LEVEL {
        return snapshot_rows(state.catalog.as_ref(), state.kv.as_ref(), baseline, level);
    }
    use nodus_raftstore::txn_resolution;
    let meta = state
        .manager
        .get(crate::multi_raft::META_SHARD)
        .await
        .context("meta group unavailable")?;
    let leader = meta
        .ensure_linearizable()
        .await?
        .context("meta log unavailable")?
        .leader_id;
    let machine = state.manager.machine(crate::multi_raft::META_SHARD).await?;
    let kv = state.manager.base_kv();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let guard = machine.read().await;
        let start = txn_resolution::high_water(kv.as_ref())?;
        let drained = txn_resolution::pending_page(kv.as_ref(), 0, start, 1)?.is_empty();
        drop(guard);
        if drained {
            let router = state.router.clone();
            let groups = state.manager.hosted_group_ids();
            tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
                for group in groups {
                    if group != crate::multi_raft::META_SHARD {
                        router.read_barrier(&group)?;
                    }
                }
                Ok(())
            })
            .await??;
            let guard = machine.clone().read_owned().await;
            if txn_resolution::high_water(kv.as_ref())? == start {
                // Open SQL transactions have no terminal decision. Their data
                // and catalog intents are invisible in both committed reads.
                let snapshot = tokio::task::spawn_blocking(move || {
                    let bytes = nodus_storage_api::catalog::read_at(kv.as_ref(), u64::MAX)?
                        .context("missing committed catalog in backup source")?;
                    let catalog = nodus_catalog::MemoryCatalog::from_raft_catalog(&bytes)?;
                    let snap = snapshot_rows(&catalog, kv.as_ref(), baseline, level);
                    drop(guard);
                    snap
                })
                .await??;
                // A remote meta leader can publish decisions while our local
                // apply lock is held. A change of leadership invalidates the cut.
                let confirmed = meta
                    .ensure_linearizable()
                    .await?
                    .context("meta log unavailable")?;
                anyhow::ensure!(
                    confirmed.leader_id == leader,
                    "meta leadership changed during backup; retry"
                );
                return Ok(snapshot);
            }
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "backup could not capture a consistent snapshot while distributed commits were resolving; retry"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

async fn export_backup(
    state: &AdminState,
    parent_id: Option<&str>,
    parent_snapshot_ts: Option<u64>,
    cluster_id: &str,
    cluster_version: u64,
    job_id: Uuid,
) -> anyhow::Result<nodus_backup::BackupManifest> {
    let generation = state.backup.capture_generation()?;
    let baseline = if let Some(id) = parent_id
        && cluster_version >= nodus_raftstore::upgrade::TRANSACTIONAL_DDL_LEVEL
    {
        BackupBaseline::KeyVersions(state.backup.parent_key_versions(id, cluster_id).await?)
    } else {
        BackupBaseline::Timestamp(parent_snapshot_ts.unwrap_or(0))
    };
    let BackupSnapshot {
        catalog: snapshot,
        catalog_version: version,
        versions,
    } = capture_backup_snapshot(state, baseline, cluster_version).await?;
    let mut objects = vec![
        BackupObject {
            name: "catalog.json".into(),
            bytes: serde_json::to_vec(&snapshot)?.into(),
        },
        BackupObject {
            name: "audit.jsonl".into(),
            bytes: serde_json::to_vec(&state.audit.query(&AuditQuery::default())?)?.into(),
        },
    ];

    let journaled = cluster_version >= nodus_raftstore::upgrade::MIGRATION_LEVEL;
    let mut rows = Vec::new();
    let mut shard_rows = std::collections::BTreeMap::<String, Vec<Value>>::new();
    let mut max_kv_version = 0;
    let mut add_row = |v: nodus_storage_api::KvVersion| {
        // The HLC watermark reserves future time. Restore the key, but use
        // data timestamps to select the snapshot for wall-clock PITR.
        if v.key.as_ref() != crate::HLC_WATERMARK_KEY {
            max_kv_version = max_kv_version.max(v.version);
        }
        let dest = if journaled && let Some(group) = shard_group_of_key(&v.key) {
            shard_rows.entry(group).or_default()
        } else {
            &mut rows
        };
        dest.push(json!({
            "key": v.key.as_ref(),
            "value": v.value.as_deref(),
            "deleted": v.value.is_none(),
            "version": v.version,
        }));
    };
    let mut latest = HashMap::<Bytes, nodus_storage_api::KvVersion>::new();
    for row in versions {
        let v = row.context("scan backup KV history")?;
        if nodus_backup::is_backup_excluded_key(&v.key) {
            continue;
        }
        if parent_snapshot_ts.is_some() {
            add_row(v);
        } else if latest
            .get(&v.key)
            .is_none_or(|old| old.version <= v.version)
        {
            // Full exports retain the latest entry, including tombstones.
            latest.insert(v.key.clone(), v);
        }
    }
    for v in latest.into_values() {
        add_row(v);
    }
    objects.push(BackupObject {
        name: if journaled {
            "meta.json"
        } else {
            "kv_data.json"
        }
        .into(),
        bytes: serde_json::to_vec(&rows)?.into(),
    });
    let shard_coverage = if journaled {
        let machine = state.manager.machine(crate::multi_raft::META_SHARD).await?;
        let meta = machine
            .read()
            .await
            .meta_store
            .clone()
            .context("backup routing metadata unavailable")?;
        let retired = state.manager.completed_migration_sources()?;
        Some(export_shards(
            meta,
            snapshot.tables.iter().map(|t| t.id),
            shard_rows,
            &mut objects,
            &retired,
            |group| state.manager.hosts(group),
        )?)
    } else {
        None
    };
    state.backup.seal_export(generation, &mut objects)?;
    let backup_ts = parent_snapshot_ts
        .map(|parent_ts| max_kv_version.max(parent_ts.saturating_add(1)))
        .unwrap_or(max_kv_version);

    let backup_id = job_id.to_string();
    if let Some(parent_id) = parent_id {
        state
            .backup
            .create_incremental_backup_named(
                &backup_id,
                cluster_id,
                parent_id,
                backup_ts,
                version,
                cluster_version,
                objects,
                shard_coverage,
            )
            .await
    } else {
        state
            .backup
            .create_full_backup_named(
                &backup_id,
                cluster_id,
                backup_ts,
                version,
                cluster_version,
                objects,
                shard_coverage,
            )
            .await
    }
}

fn export_shards(
    meta: Arc<dyn nodus_meta::MetaStore>,
    tables: impl Iterator<Item = TableId>,
    mut rows: std::collections::BTreeMap<String, Vec<Value>>,
    objects: &mut Vec<BackupObject>,
    retired: &std::collections::HashSet<String>,
    hosts: impl Fn(&str) -> bool,
) -> anyhow::Result<Vec<nodus_backup::ShardCoverage>> {
    use nodus_sharding::{CatalogShardRouter, ShardRouter};
    let placements = meta
        .get_shard_placements()
        .context("read backup shard placements")?;
    let router = CatalogShardRouter::new(meta);
    let mut coverage = Vec::new();
    let mut claimed = std::collections::HashSet::new();
    for table in tables {
        let Some(map) = router
            .snapshot(table)
            .with_context(|| format!("read backup shard map for {table}"))?
        else {
            continue; // An explicitly unsharded table lives in the meta dump.
        };
        for (id, start, end) in map.ranges() {
            let group = crate::multi_raft::MultiRaftManager::data_group_id(id);
            anyhow::ensure!(
                claimed.insert(id),
                "multiple tables claim backup shard {group}"
            );
            anyhow::ensure!(hosts(&group), "backup shard {group} has no local replica");
            let shard_rows = rows.remove(&group).unwrap_or_default();
            let object = format!("{group}.json");
            objects.push(BackupObject {
                name: object.clone(),
                bytes: serde_json::to_vec(&shard_rows)?.into(),
            });
            coverage.push(nodus_backup::ShardCoverage {
                shard_id: id.to_string(),
                group,
                start_key: start.to_vec(),
                end_key: end.to_vec(),
                placed_on: placements.get(&id).cloned().unwrap_or_default(),
                object,
                rows: shard_rows.len() as u64,
            });
        }
    }
    if let Some(group) = rows.keys().find(|group| !retired.contains(*group)) {
        anyhow::bail!(
            "backup data group {group} has no authoritative shard map or completed migration"
        );
    }
    Ok(coverage)
}

async fn delete_backup(State(state): State<AdminState>, Path(id): Path<String>) -> Response {
    match state.backup.delete_backup(&id).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "deleted": true }))).into_response(),
        Err(e) => (
            StatusCode::CONFLICT,
            Json(json!({ "deleted": false, "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn verify_backup(
    State(state): State<AdminState>,
    Path(id): Path<String>,
) -> (StatusCode, Json<Value>) {
    match state.backup.verify(&id).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "verified": true }))),
        Err(e) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "verified": false, "error": format!("{e:#}") })),
        ),
    }
}

#[derive(serde::Deserialize)]
pub struct RestoreQuery {
    pub target_ts: Option<u64>,
}

/// Applies a restore to the engine, validating that every backup object parses
/// **before** mutating anything — so a malformed backup is rejected with zero
/// changes instead of leaving the catalog and KV in an inconsistent half-restored
/// state. Catalog is imported before KV so a catalog failure leaves no orphan
/// rows. Validation is separated from mutation so the caller can fence queries
/// only once mutation begins: a validation failure changes nothing, while a
/// failure after mutation has begun keeps the engine fenced (fail-closed) so a
/// partially restored state is never served.
type PitrInput = (
    nodus_backup::PitrRestorePlan,
    Vec<nodus_backup::PitrWalSegmentBytes>,
);

/// Validates that every backup object parses, mutating nothing. Returns the
/// parsed catalog snapshot (if present) for the mutation phase.
/// Validates that every backup object parses, mutating nothing. Returns the
/// parsed catalog snapshot (if present) for the mutation phase. When the base
/// manifest records shard coverage (per-shard export layout), every covered
/// shard's object must be present with its recorded row count.
fn validate_restore_objects(
    objects: &[BackupObject],
    base_manifest: Option<&nodus_backup::BackupManifest>,
) -> anyhow::Result<Option<CatalogSnapshot>> {
    if let Some(manifest) = base_manifest {
        BackupOrchestrator::validate_coverage(manifest, objects)?;
    }
    let mut catalog_snapshot = None;
    for obj in objects {
        match obj.name.as_str() {
            "catalog.json" => {
                catalog_snapshot = Some(
                    serde_json::from_slice::<CatalogSnapshot>(&obj.bytes)
                        .map_err(|e| anyhow::anyhow!("invalid catalog snapshot in backup: {e}"))?,
                );
            }
            name if name == "kv_data.json"
                || name == "meta.json"
                || (name.starts_with("shard-") && name.ends_with(".json")) =>
            {
                serde_json::from_slice::<Vec<serde_json::Value>>(&obj.bytes)
                    .map_err(|e| anyhow::anyhow!("invalid row dump {name} in backup: {e}"))?;
            }
            _ => {}
        }
    }
    Ok(catalog_snapshot)
}

/// Applies a validated restore to the engine: catalog first, then KV, then WAL
/// replay. Mutates; must run with queries fenced.
fn apply_restore_mutations(
    objects: &[BackupObject],
    catalog_snapshot: Option<CatalogSnapshot>,
    pitr: Option<PitrInput>,
    kv: &dyn nodus_storage_api::KvEngine,
    catalog_writer: &dyn CatalogWriter,
    wal_key: Option<[u8; 32]>,
) -> anyhow::Result<nodus_backup::PitrReplayReport> {
    if let Some(snapshot) = catalog_snapshot {
        catalog_writer.import_snapshot(snapshot)?;
    }
    let scratch = nodus_storage_mem::MemKvEngine::new();
    let (report, recovered_catalog) = BackupOrchestrator::restore_logical_data(
        objects,
        pitr.as_ref()
            .map(|(plan, segments)| (plan, segments.as_slice())),
        kv,
        &scratch,
        wal_key,
    )?;
    if let Some(bytes) = recovered_catalog {
        let recovered = nodus_catalog::MemoryCatalog::from_raft_catalog(&bytes)?;
        catalog_writer.import_snapshot(recovered.export_snapshot())?;
    }
    Ok(report)
}

/// Validates then applies a restore in one step (used by tests).
#[cfg(test)]
fn apply_restore(
    objects: &[BackupObject],
    pitr: Option<PitrInput>,
    kv: &dyn nodus_storage_api::KvEngine,
    catalog_writer: &dyn CatalogWriter,
    wal_key: Option<[u8; 32]>,
) -> anyhow::Result<nodus_backup::PitrReplayReport> {
    let catalog_snapshot = validate_restore_objects(objects, None)?;
    apply_restore_mutations(objects, catalog_snapshot, pitr, kv, catalog_writer, wal_key)
}

/// Records the identity of a restore that is about to mutate the engine, or —
/// when a previous restore failed mid-mutation and left the engine fenced —
/// verifies the retry is the same restore. Overlaying a different backup onto
/// a partially restored engine would silently merge the two states.
fn record_or_check_restore(
    in_flight: &parking_lot::Mutex<Option<String>>,
    identity: &str,
    resume_after_failure: bool,
) -> Result<(), String> {
    let mut guard = in_flight.lock();
    if !resume_after_failure {
        *guard = Some(identity.to_string());
        return Ok(());
    }
    match guard.as_deref() {
        Some(previous) if previous == identity => Ok(()),
        Some(previous) => Err(format!(
            "a previous restore ({previous}) failed mid-mutation and the engine stays fenced; retry that restore to completion (or restart with an empty data directory) before restoring {identity}"
        )),
        None => Err(format!(
            "the engine is fenced by a previous restore whose identity is unknown; restart with an empty data directory before restoring {identity}"
        )),
    }
}

/// Why a restore was refused before mutating anything. Mapped to `409
/// Conflict` (with a `code` field) so operators and automation can distinguish
/// a rejected restore from a failed one. Note the mismatched-retry case is
/// rejected while the engine remains fenced by the earlier failed restore.
enum RestoreFailure {
    /// Pre-mutation guard rejection; the engine is untouched and unfenced.
    Rejected(&'static str, String),
    /// Validation or mid-mutation failure (existing semantics: a mid-mutation
    /// failure keeps the engine fenced).
    Failed(anyhow::Error),
}

/// Keys a freshly bootstrapped — but never written — engine legitimately
/// holds: node-local/consensus-local namespaces (the same set backups exclude)
/// plus the HLC clock reservation and the bootstrap catalog blob. Anything
/// else means the destination has (or once had) user/catalog/cluster data, so
/// an overlaying restore would silently merge two states.
fn is_restore_bootstrap_key(key: &[u8]) -> bool {
    (nodus_backup::is_backup_excluded_key(key) && !nodus_backup::is_transaction_control_key(key))
        || key == crate::HLC_WATERMARK_KEY
        || matches!(
            key,
            nodus_storage_api::catalog::STATE_KEY | nodus_storage_api::catalog::SQL_STATE_KEY
        )
}

/// Scans the destination engine for any key beyond bootstrap-internal state
/// (tombstones count: a deleted dataset's MVCC history would still merge with
/// the restored versions). Returns the first offending key. Runs inside the
/// restore fence, so no concurrent write can slip past the check.
fn restore_destination_data_key(
    kv: &dyn nodus_storage_api::KvEngine,
) -> anyhow::Result<Option<Vec<u8>>> {
    let range = nodus_storage_api::KeyRange {
        start: Bytes::new(),
        end: Bytes::from(vec![255u8; 1024]),
    };
    for version in kv.scan_versions(range, 0, u64::MAX)? {
        let version = version?;
        if !is_restore_bootstrap_key(&version.key) {
            return Ok(Some(version.key.to_vec()));
        }
    }
    Ok(None)
}

async fn restore_backup(
    State(state): State<AdminState>,
    Path(id): Path<String>,
    Query(query): Query<RestoreQuery>,
) -> axum::response::Response {
    // Serialize restores: two interleaving restores would corrupt the result.
    let _restore_guard = match state.restore_lock.try_lock() {
        Ok(guard) => guard,
        Err(_) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "restored": 0, "error": "a restore is already in progress" })),
            )
                .into_response();
        }
    };

    // Replay writes go through each group's Raft log (raw `shard-*` and meta
    // keys via the meta group, table rows via their shard group once routing
    // is restored), so content reaches every member. What a clustered restore
    // must not do is merge onto live data: the replay only writes keys present
    // in the backup, and peer nodes keep serving reads mid-replay, so a
    // cluster with existing data would serve a torn mix. Permit the restore
    // only into a demonstrably fresh cluster — nothing to merge, nothing to
    // tear. The gated check inside the replay re-verifies emptiness under the
    // write fence before mutating.
    if state.manager.cluster_members().await.len() > 1 {
        match restore_destination_data_key(state.kv.as_ref()) {
            Ok(Some(key)) => {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "restored": 0,
                        "code": "restore_clustered_not_empty",
                        "error": format!("restore into a cluster requires a fresh cluster with no data (found data key 0x{})", hex::encode(key))
                    })),
                )
                    .into_response();
            }
            Ok(None) => {}
            Err(error) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "restored": 0, "error": error.to_string() })),
                )
                    .into_response();
            }
        }
    }

    let (objects, pitr) = if let Some(target_ts) = query.target_ts {
        let plan = match state.backup.plan_pitr_restore(target_ts).await {
            Ok(plan) => plan,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "restored": 0, "error": e.to_string() })),
                )
                    .into_response();
            }
        };
        let objects = match state.backup.restore(&plan.base_backup_id).await {
            Ok(objects) => objects,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "restored": 0, "error": e.to_string() })),
                )
                    .into_response();
            }
        };
        let wal_segments = match state.backup.load_pitr_wal_segments(&plan).await {
            Ok(segments) => segments,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "restored": 0, "error": e.to_string() })),
                )
                    .into_response();
            }
        };
        (objects, Some((plan, wal_segments)))
    } else {
        let objects = match state.backup.restore(&id).await {
            Ok(objects) => objects,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "restored": 0, "error": e.to_string() })),
                )
                    .into_response();
            }
        };
        (objects, None)
    };

    let names: Vec<String> = objects.iter().map(|o| o.name.clone()).collect();
    // The manifest anchoring this restore (for PITR: the plan's base). Shard
    // coverage validation runs against the chain's full base: incremental
    // deltas share object names with it and are checksum-verified instead.
    let anchor_id = pitr
        .as_ref()
        .map(|(plan, _)| plan.base_backup_id.clone())
        .unwrap_or_else(|| id.clone());
    let mut base_manifest = match state.backup.load_manifest(&anchor_id).await {
        Ok(manifest) => manifest,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "restored": 0, "error": e.to_string() })),
            )
                .into_response();
        }
    };
    while base_manifest.backup_type == nodus_backup::BackupType::Incremental {
        let Some(parent) = base_manifest.parent_backup_id.clone() else {
            break;
        };
        match state.backup.load_manifest(&parent).await {
            Ok(manifest) => base_manifest = manifest,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "restored": 0, "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }
    let pitr_response = pitr.as_ref().map(|(plan, _)| {
        json!({
            "base_backup_id": &plan.base_backup_id,
            "base_backup_chain": &plan.base_backup_chain,
            "target_ts": plan.target_ts,
            "wal_segments": plan.wal_segments.len(),
        })
    });

    // Identity of this restore, recorded while the engine is fenced so that a
    // retry after a mid-mutation failure can only resume the same restore.
    let restore_identity = match &pitr {
        Some((plan, _)) => format!("pitr:{}:{}", plan.base_backup_id, plan.target_ts),
        None => format!("backup:{id}"),
    };

    // Catalog/KV writes route through the synchronous traits, which submit
    // to the async RaftRouter via `blocking_recv`; run them on the blocking
    // pool so we never park (or panic on) a reactor worker thread.
    let kv = state.kv.clone();
    let catalog_writer = state.catalog_writer.clone();
    let wal_key = state.wal_key;
    let restoring = state.restoring.clone();
    let restore_gate = state.restore_gate.clone();
    let restore_in_flight = state.restore_in_flight.clone();
    let base_manifest = Some(base_manifest);
    let replay = tokio::task::spawn_blocking(move || {
        // Validate first — a bad backup changes nothing and must not fence.
        let catalog_snapshot =
            validate_restore_objects(&objects, base_manifest.as_ref())
                .map_err(RestoreFailure::Failed)?;

        // Begin fencing: reject new statements, then take the exclusive gate,
        // which blocks until every in-flight statement has drained. From here no
        // query can observe the engine until we finish.
        // `resume_after_failure`: a previous restore that failed mid-mutation
        // left the engine fenced; that attempt's retry must skip the emptiness
        // guard — the partial state it overlays is its own, and completing the
        // idempotent restore is the recovery path. The retry must name the
        // same restore: a different backup would silently merge with the
        // partial state.
        let resume_after_failure = restoring.swap(true, std::sync::atomic::Ordering::Release);
        let _exclusive = restore_gate.write();

        if let Err(message) =
            record_or_check_restore(&restore_in_flight, &restore_identity, resume_after_failure)
        {
            // Stay fenced: the earlier partial restore still owns the engine.
            return Err(RestoreFailure::Rejected("restore_mismatched_retry", message));
        }

        // Backup contract #10: in-place restore over live data is out of scope.
        // The replay only writes keys present in the backup, so restoring into
        // a non-empty engine would silently merge destination and backup states.
        // Refuse while nothing has been mutated (the check runs under the
        // exclusive gate, so no write can race it).
        if !resume_after_failure {
            match restore_destination_data_key(kv.as_ref()) {
                Ok(Some(key)) => {
                    *restore_in_flight.lock() = None;
                    restoring.store(false, std::sync::atomic::Ordering::Release);
                    return Err(RestoreFailure::Rejected(
                        "restore_destination_not_empty",
                        format!(
                            "restore destination is not empty (found data key 0x{}); restore requires a fresh data directory — restart the node with empty storage and retry",
                            hex::encode(key)
                        ),
                    ));
                }
                Ok(None) => {}
                Err(error) => {
                    *restore_in_flight.lock() = None;
                    restoring.store(false, std::sync::atomic::Ordering::Release);
                    return Err(RestoreFailure::Failed(error));
                }
            }
        }

        let result = apply_restore_mutations(
            &objects,
            catalog_snapshot,
            pitr,
            kv.as_ref(),
            catalog_writer.as_ref(),
            wal_key,
        );
        // On success, resume serving. On a mid-write failure, stay fenced
        // (fail-closed) so a partially restored state is never served; the
        // idempotent restore can be retried to completion.
        if result.is_ok() {
            *restore_in_flight.lock() = None;
            restoring.store(false, std::sync::atomic::Ordering::Release);
        }
        result.map_err(RestoreFailure::Failed)
    })
    .await;

    match replay {
        Ok(Ok(report)) => Json(json!({
            "restored": names.len(),
            "objects": names,
            "pitr": pitr_response,
            "replay": report,
        }))
        .into_response(),
        Ok(Err(RestoreFailure::Rejected(code, message))) => (
            StatusCode::CONFLICT,
            Json(json!({
                "restored": 0,
                "code": code,
                "error": message,
                "queries_fenced": state.restoring.load(std::sync::atomic::Ordering::Acquire),
            })),
        )
            .into_response(),
        Ok(Err(RestoreFailure::Failed(e))) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "restored": 0,
                "error": e.to_string(),
                "queries_fenced": state.restoring.load(std::sync::atomic::Ordering::Acquire),
            })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "restored": 0,
                "error": format!("restore task failed: {e}"),
                "queries_fenced": state.restoring.load(std::sync::atomic::Ordering::Acquire),
            })),
        )
            .into_response(),
    }
}

/// Serializes the current upgrade state, or wraps an operation error alongside
/// the (unchanged) state so clients always get a consistent shape.
async fn upgrade_response(state: &AdminState, op: Result<(), anyhow::Error>) -> Json<Value> {
    let current = match state.upgrade.get_state().await {
        Ok(value) => value,
        Err(error) => {
            return Json(
                json!({"error": op.err().map_or_else(|| error.to_string(), |e| e.to_string())}),
            );
        }
    };
    match op {
        Ok(()) => Json(current),
        Err(e) => Json(json!({ "error": e.to_string(), "state": current })),
    }
}

async fn upgrade_state(State(state): State<AdminState>) -> Json<Value> {
    upgrade_response(&state, Ok(())).await
}

async fn upgrade_start(
    State(state): State<AdminState>,
    Query(params): Query<HashMap<String, String>>,
) -> Json<Value> {
    let target = params
        .get("target")
        .cloned()
        .unwrap_or_else(|| "next".to_string());
    let upgrade = state.upgrade.clone();
    let op = upgrade.start_upgrade(target).await;
    upgrade_response(&state, op).await
}

async fn upgrade_node_upgraded(
    State(state): State<AdminState>,
    Query(params): Query<HashMap<String, String>>,
) -> Json<Value> {
    let node = params.get("node").cloned().unwrap_or_else(|| "node".into());
    let upgrade = state.upgrade.clone();
    let op = upgrade.report_node_upgraded(&node).await;
    upgrade_response(&state, op).await
}

async fn upgrade_finalize(State(state): State<AdminState>) -> Json<Value> {
    let upgrade = state.upgrade.clone();
    let op = upgrade.finalize_upgrade().await;
    upgrade_response(&state, op).await
}

async fn upgrade_rollback(State(state): State<AdminState>) -> Json<Value> {
    let upgrade = state.upgrade.clone();
    let op = upgrade.rollback().await;
    upgrade_response(&state, op).await
}

fn parse_table(id: &str) -> Option<TableId> {
    Uuid::parse_str(id).ok().map(TableId)
}

/// The owning data group of a raw store key, from its `shard-{id}\0`
/// namespace prefix; `None` for meta-group (unprefixed) keys.
fn shard_group_of_key(key: &[u8]) -> Option<String> {
    let rest = key.strip_prefix(b"shard-")?;
    let end = rest.iter().position(|b| *b == 0)?;
    let group = std::str::from_utf8(&key[..b"shard-".len() + end]).ok()?;
    Some(group.to_string())
}

/// Meta-group content for planning a V3 operation, read behind a linearizable
/// barrier so the plan's expected content matches what the conditional apply
/// compares.
struct MetaPlanning {
    placements: HashMap<ShardId, String>,
    meta_epoch: u64,
    meta: Arc<dyn nodus_meta::MetaStore>,
}

fn plan_error(status: StatusCode, error: impl std::fmt::Display) -> Box<Response> {
    Box::new((status, Json(json!({ "error": error.to_string() }))).into_response())
}

async fn meta_planning_state(state: &AdminState) -> Result<MetaPlanning, Box<Response>> {
    let router = state.router.clone();
    let barrier =
        tokio::task::spawn_blocking(move || router.read_barrier(crate::multi_raft::META_SHARD))
            .await;
    if let Err(e) = barrier
        .map_err(|e| anyhow::anyhow!(e.to_string()))
        .and_then(|r| r)
    {
        return Err(plan_error(
            StatusCode::SERVICE_UNAVAILABLE,
            format_args!("meta read barrier failed: {e}"),
        ));
    }
    let machine = state
        .manager
        .machine(crate::multi_raft::META_SHARD)
        .await
        .map_err(|e| {
            plan_error(
                StatusCode::SERVICE_UNAVAILABLE,
                format_args!("meta group unavailable: {e}"),
            )
        })?;
    let sm = machine.read().await;
    let (Some(kv), Some(meta)) = (sm.kv.clone(), sm.meta_store.clone()) else {
        return Err(plan_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "meta storage unavailable",
        ));
    };
    let placements = meta
        .get_shard_placements()
        .map_err(|e| plan_error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let fence = nodus_raftstore::migration::read_fence(kv.as_ref())
        .map_err(|e| plan_error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(MetaPlanning {
        placements,
        meta_epoch: fence.map_or(0, |f| f.epoch),
        meta,
    })
}

/// The current fence epoch of a locally hosted group (0 when never fenced).
/// All groups are replicated to every member once formed, so a missing group
/// means the placement owner has not formed it yet.
async fn group_fence_epoch(state: &AdminState, group: &str) -> Result<u64, Box<Response>> {
    let machine = state.manager.machine(group).await.map_err(|e| {
        plan_error(
            StatusCode::CONFLICT,
            format_args!("source group {group} not hosted yet: {e}"),
        )
    })?;
    let sm = machine.read().await;
    let Some(kv) = sm.kv.clone() else {
        return Err(plan_error(
            StatusCode::SERVICE_UNAVAILABLE,
            format_args!("group {group} storage unavailable"),
        ));
    };
    nodus_raftstore::migration::read_fence(kv.as_ref())
        .map(|fence| fence.map_or(0, |f| f.epoch))
        .map_err(|e| plan_error(StatusCode::INTERNAL_SERVER_ERROR, e))
}

/// Journals a V3 plan through the meta group (the router forwards to the meta
/// leader over mTLS when needed). A rejection means nothing was journaled, so
/// the operation is safe to re-plan and retry.
async fn submit_v3_plan(
    state: &AdminState,
    plan: nodus_raftstore::migration::coordinator::v3::PlanV3,
) -> Result<(), Box<Response>> {
    // Refuse to plan while a cluster backup is exporting (the apply path
    // enforces the exclusion regardless; this surfaces a clean 409).
    match crate::backup_coordinator::active_job(&state.manager).await {
        Ok(None) => {}
        Ok(Some(job)) => {
            return Err(plan_error(
                StatusCode::CONFLICT,
                format_args!("cluster backup {job} is exporting; migration waits"),
            ));
        }
        Err(e) => {
            return Err(plan_error(
                StatusCode::SERVICE_UNAVAILABLE,
                format_args!("backup journal scan failed: {e}"),
            ));
        }
    }
    let router = state.router.clone();
    let submit = tokio::task::spawn_blocking(move || {
        router.submit(
            crate::multi_raft::META_SHARD,
            nodus_raftstore::ShardCommand::MigrationV3(
                nodus_raftstore::migration::coordinator::v3::CommandV3::Plan(plan),
            ),
        )
    })
    .await;
    match submit {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(plan_error(
            StatusCode::CONFLICT,
            format_args!("migration plan rejected (not journaled; safe to retry): {e}"),
        )),
        Err(e) => Err(plan_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format_args!("plan submission failed: {e}"),
        )),
    }
}

/// Drives a journaled operation and maps the outcome: 200 when the drive
/// reached `Done`; 202 when it is journaled but unfinished — the meta leader's
/// discovery worker resumes it (the response says which, never inferred).
async fn drive_v3(
    state: &AdminState,
    table: TableId,
    operation: Uuid,
    ok_fields: Value,
) -> Response {
    use nodus_raftstore::migration::coordinator::v3;
    let backend = crate::migration_coordinator::v3_backend::ProductionBackendV3::new(
        state.manager.clone(),
        state.router.clone(),
    );
    let outcome = v3::driver::run(
        &backend,
        table,
        crate::migration_coordinator::v3_backend::STEP_DEADLINE,
        256,
    )
    .await;
    let mut body = json!({ "table": table.to_string(), "operation": operation.to_string() });
    if let (Value::Object(body), Value::Object(fields)) = (&mut body, ok_fields) {
        body.extend(fields);
    }
    match outcome {
        Ok(v3::PhaseV3::Done) => {
            body["phase"] = json!("done");
            Json(body).into_response()
        }
        Ok(phase) => {
            body["phase"] = json!(format!("{phase:?}"));
            body["note"] = json!("journaled; the meta leader's discovery worker resumes it");
            (StatusCode::ACCEPTED, Json(body)).into_response()
        }
        Err(e) => {
            body["error"] = json!(e.to_string());
            body["note"] = json!("journaled; the meta leader's discovery worker resumes it");
            (StatusCode::ACCEPTED, Json(body)).into_response()
        }
    }
}

/// Initializes a table's first shard through the V3 migration journal: the
/// plan fences the meta group first (racing INSERTs are rejected, never lost),
/// moves any pre-map rows off the meta group, forms the destination group, and
/// publishes the map conditionally at the expected current content. Admitted
/// only with the finalized migration cluster level; before that the
/// containment middleware answers 501 (and this handler re-checks).
async fn shards_init(State(state): State<AdminState>, Path(table): Path<String>) -> Response {
    use nodus_raftstore::migration::{MigrationPlan, coordinator::v3};
    let Some(table_id) = parse_table(&table) else {
        return Json(json!({ "error": "invalid table id" })).into_response();
    };
    if !migration_level_finalized(&state) {
        return shard_migration_unavailable();
    }
    let planning = match meta_planning_state(&state).await {
        Ok(p) => p,
        Err(response) => return *response,
    };
    if planning.meta.get_shard_map(table_id).is_ok() {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": format!("table {table_id} already has a shard map") })),
        )
            .into_response();
    }
    let now = nodus_temporal::UtcTimestamp::now();
    let destination = nodus_catalog::ShardDescriptor {
        id: ShardId::new(),
        name: "shard-0".into(),
        version: 1,
        created_at: now,
        updated_at: now,
        state: nodus_catalog::DescriptorState::Public,
        table_id,
        start_key: vec![],
        end_key: vec![],
    };
    let node = state.manager.node_id().to_string();
    let plan = v3::PlanV3 {
        migration: MigrationPlan {
            operation_id: Uuid::new_v4(),
            table_id,
            source_epochs: std::collections::BTreeMap::from([(
                crate::multi_raft::META_SHARD.to_string(),
                planning.meta_epoch,
            )]),
            sources: vec![crate::multi_raft::META_SHARD.to_string()],
            destinations: vec![v3::destination_group(destination.id)],
        },
        expected_map: None,
        expected_placements: planning.placements,
        destination_map: Some(nodus_meta::ShardMap {
            table_id,
            shards: vec![destination.clone()],
        }),
        destination_placements: HashMap::from([(destination.id, node)]),
    };
    let operation = plan.migration.operation_id;
    let shard_id = destination.id;
    if let Err(response) = submit_v3_plan(&state, plan).await {
        return *response;
    }
    drive_v3(
        &state,
        table_id,
        operation,
        json!({ "shard_id": shard_id.to_string() }),
    )
    .await
}

async fn shards_map(State(state): State<AdminState>, Path(table): Path<String>) -> Json<Value> {
    let Some(table_id) = parse_table(&table) else {
        return Json(json!({ "error": "invalid table id" }));
    };
    match state.shards.shard_map(table_id) {
        Ok(map) => {
            let shards: Vec<Value> = map
                .shards
                .iter()
                .map(|s| {
                    json!({
                        "id": s.id.to_string(),
                        "start_key": s.start_key,
                        "end_key": s.end_key,
                    })
                })
                .collect();
            Json(json!({ "shards": shards }))
        }
        Err(e) => Json(json!({ "error": e.to_string() })),
    }
}

/// Splits one shard at `key` through the V3 migration journal: fences the meta
/// group and the source, copies the exact key/version multiset into the two
/// children at a protected timestamp, validates the digest, then flips routing
/// conditionally. The children inherit the source's placement (default: this
/// node). Admitted only with the finalized migration cluster level.
async fn shards_split(
    State(state): State<AdminState>,
    Path(table): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    use nodus_raftstore::migration::{MigrationPlan, coordinator::v3};
    let Some(table_id) = parse_table(&table) else {
        return Json(json!({ "error": "invalid table id" })).into_response();
    };
    if !migration_level_finalized(&state) {
        return shard_migration_unavailable();
    }
    let shard_id = match params.get("shard").and_then(|s| Uuid::parse_str(s).ok()) {
        Some(u) => ShardId(u),
        None => {
            return Json(json!({ "error": "missing or invalid shard id" })).into_response();
        }
    };
    // The split key is the raw row-key split point (`{table}:{pk}` space).
    let split_key: Vec<u8> = match params.get("key") {
        Some(k) if !k.is_empty() => k.clone().into_bytes(),
        _ => {
            return Json(json!({ "error": "missing split key (raw row-key bytes)" }))
                .into_response();
        }
    };
    let planning = match meta_planning_state(&state).await {
        Ok(p) => p,
        Err(response) => return *response,
    };
    let map = match planning.meta.get_shard_map(table_id) {
        Ok(map) => map,
        Err(e) if e.downcast_ref::<nodus_meta::ShardMapNotFound>().is_some() => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "table has no shard map; initialize it first" })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("failed to load shard map: {e}") })),
            )
                .into_response();
        }
    };
    let split = match state.shards.plan_split(table_id, shard_id, split_key) {
        Ok(plan) => plan,
        Err(e) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    let source_group = crate::multi_raft::MultiRaftManager::data_group_id(shard_id);
    let source_epoch = match group_fence_epoch(&state, &source_group).await {
        Ok(epoch) => epoch,
        Err(response) => return *response,
    };
    // The children inherit the source's placement; an unplaced source defaults
    // to this node.
    let node = split
        .source_node
        .clone()
        .unwrap_or_else(|| state.manager.node_id().to_string());
    let plan = v3::PlanV3 {
        migration: MigrationPlan {
            operation_id: Uuid::new_v4(),
            table_id,
            source_epochs: std::collections::BTreeMap::from([
                (
                    crate::multi_raft::META_SHARD.to_string(),
                    planning.meta_epoch,
                ),
                (source_group.clone(), source_epoch),
            ]),
            sources: vec![crate::multi_raft::META_SHARD.to_string(), source_group],
            destinations: vec![
                v3::destination_group(split.left.id),
                v3::destination_group(split.right.id),
            ],
        },
        expected_map: Some(map),
        expected_placements: planning.placements,
        destination_map: Some(split.new_map),
        destination_placements: HashMap::from([
            (split.left.id, node.clone()),
            (split.right.id, node),
        ]),
    };
    let operation = plan.migration.operation_id;
    let (left, right) = (split.left.id, split.right.id);
    if let Err(response) = submit_v3_plan(&state, plan).await {
        return *response;
    }
    drive_v3(
        &state,
        table_id,
        operation,
        json!({ "left": left.to_string(), "right": right.to_string() }),
    )
    .await
}

/// Merges two adjacent shards through the V3 migration journal: fences the
/// meta group and both sources, copies both exact key/version multisets into
/// the merged group, validates the digest, then flips routing conditionally.
/// The merged shard inherits the sources' placement (default: this node).
/// Admitted only with the finalized migration cluster level.
async fn shards_merge(
    State(state): State<AdminState>,
    Path(table): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    use nodus_raftstore::migration::{MigrationPlan, coordinator::v3};
    let Some(table_id) = parse_table(&table) else {
        return Json(json!({ "error": "invalid table id" })).into_response();
    };
    if !migration_level_finalized(&state) {
        return shard_migration_unavailable();
    }
    let left = match params.get("left").and_then(|s| Uuid::parse_str(s).ok()) {
        Some(u) => ShardId(u),
        None => {
            return Json(json!({ "error": "missing or invalid left shard id" })).into_response();
        }
    };
    let right = match params.get("right").and_then(|s| Uuid::parse_str(s).ok()) {
        Some(u) => ShardId(u),
        None => {
            return Json(json!({ "error": "missing or invalid right shard id" })).into_response();
        }
    };
    let planning = match meta_planning_state(&state).await {
        Ok(p) => p,
        Err(response) => return *response,
    };
    let map = match planning.meta.get_shard_map(table_id) {
        Ok(map) => map,
        Err(e) if e.downcast_ref::<nodus_meta::ShardMapNotFound>().is_some() => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "table has no shard map; initialize it first" })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("failed to load shard map: {e}") })),
            )
                .into_response();
        }
    };
    let merge = match state.shards.plan_merge(table_id, left, right) {
        Ok(plan) => plan,
        Err(e) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    let left_group = crate::multi_raft::MultiRaftManager::data_group_id(left);
    let right_group = crate::multi_raft::MultiRaftManager::data_group_id(right);
    let left_epoch = match group_fence_epoch(&state, &left_group).await {
        Ok(epoch) => epoch,
        Err(response) => return *response,
    };
    let right_epoch = match group_fence_epoch(&state, &right_group).await {
        Ok(epoch) => epoch,
        Err(response) => return *response,
    };
    let node = merge
        .source_node
        .clone()
        .unwrap_or_else(|| state.manager.node_id().to_string());
    let plan = v3::PlanV3 {
        migration: MigrationPlan {
            operation_id: Uuid::new_v4(),
            table_id,
            source_epochs: std::collections::BTreeMap::from([
                (
                    crate::multi_raft::META_SHARD.to_string(),
                    planning.meta_epoch,
                ),
                (left_group.clone(), left_epoch),
                (right_group.clone(), right_epoch),
            ]),
            sources: vec![
                crate::multi_raft::META_SHARD.to_string(),
                left_group,
                right_group,
            ],
            destinations: vec![v3::destination_group(merge.merged.id)],
        },
        expected_map: Some(map),
        expected_placements: planning.placements,
        destination_map: Some(merge.new_map),
        destination_placements: HashMap::from([(merge.merged.id, node)]),
    };
    let operation = plan.migration.operation_id;
    let merged = merge.merged.id;
    if let Err(response) = submit_v3_plan(&state, plan).await {
        return *response;
    }
    drive_v3(
        &state,
        table_id,
        operation,
        json!({ "merged": merged.to_string() }),
    )
    .await
}

/// Brings hosted Raft groups in line with current placements after an admin
/// operation changed them, so a newly placed shard activates without a restart.
async fn reconcile_shards(state: &AdminState) {
    let placements = match state.shards.try_placements() {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!("skipping shard reconcile after placement read failed: {e}");
            return;
        }
    };
    if let Err(e) = state.manager.reconcile(&placements).await {
        tracing::warn!("post-admin shard reconcile failed: {e}");
    }
}

/// Reassigns a table's shard placements across `nodes`. Data groups are
/// replicated to every cluster member, so a placement change moves primacy,
/// not bytes: the write is a single Raft-replicated placements record (atomic,
/// convergent on every node), and the reconcile loop re-forms groups on their
/// new owners. Admitted only with the finalized migration cluster level, and
/// refused while any migration journal could still drive routing changes — a
/// migration's conditional publishes expect the placements it planned against.
async fn shards_rebalance(
    State(state): State<AdminState>,
    Path(table): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let Some(table_id) = parse_table(&table) else {
        return Json(json!({ "error": "invalid table id" })).into_response();
    };
    if !migration_level_finalized(&state) {
        return shard_migration_unavailable();
    }
    let nodes: Vec<String> = params
        .get("nodes")
        .map(|s| {
            s.split(',')
                .map(|n| n.trim().to_string())
                .filter(|n| !n.is_empty())
                .collect()
        })
        .unwrap_or_default();
    if nodes.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "cannot rebalance onto zero nodes" })),
        )
            .into_response();
    }
    // Placements must name live cluster members.
    let roster = state.manager.cluster_members().await;
    let unknown: Vec<&String> = nodes
        .iter()
        .filter(|n| !n.parse::<u64>().is_ok_and(|id| roster.contains_key(&id)))
        .collect();
    if !unknown.is_empty() {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": format!("nodes not in the cluster roster: {unknown:?}") })),
        )
            .into_response();
    }
    // Freshness barrier, then refuse while any migration journal is active:
    // an in-flight operation's conditional publishes expect the placements it
    // planned against (the race is also safe — drift cancels the migration —
    // but refusing keeps the operator's intent explicit).
    let router = state.router.clone();
    let barrier =
        tokio::task::spawn_blocking(move || router.read_barrier(crate::multi_raft::META_SHARD))
            .await;
    if let Err(e) = barrier
        .map_err(|e| anyhow::anyhow!(e.to_string()))
        .and_then(|r| r)
    {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("meta read barrier failed: {e}") })),
        )
            .into_response();
    }
    match crate::migration_coordinator::active_migration(&state.manager).await {
        Ok(None) => {}
        Ok(Some(active)) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": format!("migration in flight for table {active}; retry after it completes or cancels")
                })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": format!("migration journal scan failed: {e}") })),
            )
                .into_response();
        }
    }
    // The placement write replicates through Raft (blocking submit) — run
    // off-reactor.
    let shards = state.shards.clone();
    let nodes_for_task = nodes.clone();
    let level = match nodus_raftstore::upgrade::read(state.manager.base_kv().as_ref()) {
        Ok(authority) => authority.cluster_version,
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": e.to_string()})),
            )
                .into_response();
        }
    };
    let manager = state.manager.clone();
    let result = tokio::spawn(async move {
        if level < nodus_raftstore::upgrade::PLACEMENT_LEVEL {
            return tokio::task::spawn_blocking(move || {
                shards.rebalance(table_id, &nodes_for_task)
            })
            .await?;
        }
        let plan = tokio::task::spawn_blocking(move || {
            anyhow::Ok(nodus_raftstore::rebalance::PlanV7 {
                map: shards.shard_map(table_id)?,
                expected: shards.try_placements()?,
                nodes: nodes_for_task,
            })
        })
        .await??;
        let assigned = plan.assignments()?;
        let command = nodus_raftstore::ShardCommand::RebalanceV7(plan);
        command.check_proposal_size()?;
        let raft = manager
            .get(crate::multi_raft::META_SHARD)
            .await
            .ok_or_else(|| anyhow::anyhow!("meta group unavailable"))?;
        let reply = raft.client_write(command).await?.data;
        anyhow::ensure!(
            reply.success,
            "{}",
            reply.error.unwrap_or_else(|| "rebalance rejected".into())
        );
        Ok(assigned)
    })
    .await;
    match result {
        Ok(Ok(assigned)) => {
            reconcile_shards(&state).await;
            let assignments: Vec<Value> = assigned
                .iter()
                .map(|(shard, node)| json!({ "shard_id": shard.to_string(), "node": node }))
                .collect();
            Json(json!({ "rebalanced": true, "nodes": nodes, "assignments": assignments }))
                .into_response()
        }
        Ok(Err(e)) if level >= nodus_raftstore::upgrade::PLACEMENT_LEVEL => {
            (StatusCode::CONFLICT, Json(json!({"error": e.to_string()}))).into_response()
        }
        Ok(Err(e)) => Json(json!({ "error": e.to_string() })).into_response(),
        Err(e) => Json(json!({ "error": format!("task failed: {e}") })).into_response(),
    }
}

/// Instantiates a local replica of data group `table` (a `shard-{id}` group id)
/// so it can receive the group's log from the primary. Idempotent — recreating
/// an existing group is a no-op that reloads its durable Raft state. Driven by
/// the group's primary during formation/reconcile, never by an operator.
async fn shards_replica(
    State(state): State<AdminState>,
    Path(group): Path<String>,
) -> (StatusCode, Json<Value>) {
    match state.manager.get_or_create_data(&group).await {
        Ok(_) => (StatusCode::OK, Json(json!({ "hosted": group }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

/// Resolves a table's catalog id (`uuid`) by name, so operators and tests can
/// turn a `db.schema.table` into the id the shard APIs and row keys are keyed
/// by. Defaults `db` to `default` and `schema` to `public`.
async fn catalog_table(
    State(state): State<AdminState>,
    Query(params): Query<HashMap<String, String>>,
) -> Json<Value> {
    let db = params.get("db").map(String::as_str).unwrap_or("default");
    let schema = params.get("schema").map(String::as_str).unwrap_or("public");
    let Some(name) = params.get("name") else {
        return Json(json!({ "error": "missing 'name'" }));
    };
    match state.catalog.get_table(db, schema, name) {
        Ok(desc) => Json(json!({ "id": desc.id.to_string(), "name": name })),
        Err(e) => Json(json!({ "error": e.to_string() })),
    }
}

/// Reports the data-shard Raft groups this node hosts and their membership, so
/// operators and tests can confirm a group formed across the cluster. The meta
/// group is excluded.
async fn cluster_groups(State(state): State<AdminState>) -> Json<Value> {
    let rafts = state.raft_state.rafts.read().await;
    let mut groups: Vec<Value> = Vec::new();
    for (id, raft) in rafts.iter() {
        if id == crate::multi_raft::META_SHARD {
            continue;
        }
        let metrics = raft.metrics().borrow().clone();
        let voters: Vec<u64> = metrics.membership_config.membership().voter_ids().collect();
        groups.push(json!({
            "id": id,
            "voters": voters,
            "leader": metrics.current_leader,
            "applied": metrics.last_applied.map(|l| l.index),
        }));
    }
    Json(json!({ "groups": groups }))
}

/// Query parameters for the dump-import endpoint.
#[derive(serde::Deserialize)]
pub struct ImportQuery {
    /// `stop` to abort on the first failing statement; defaults to `continue`.
    pub on_error: Option<String>,
    /// Rows folded into each synthesized `INSERT` (defaults to 500).
    pub batch_rows: Option<usize>,
}

/// An [`nodus_import::ImportSink`] that replays translated statements through
/// the in-process executor. Each statement is parsed, planned, and executed
/// synchronously; DDL/DML therefore flows through the executor's normal
/// authorization and audit path.
struct ExecutorImportSink {
    executor: Arc<dyn nodus_executor::Executor>,
    ctx: nodus_executor::ExecutionContext,
}

impl nodus_import::ImportSink for ExecutorImportSink {
    fn execute(&mut self, stmt: &nodus_import::ImportStatement) -> anyhow::Result<u64> {
        for parsed in nodus_sql::parse_sql(&stmt.sql)? {
            let plan = nodus_executor::plan_statement(&parsed, &[])?;
            // The report shows the error's message, without the fields
            // (DETAIL, constraint) that travel after it.
            self.executor
                .execute_logical(&self.ctx, plan)
                .map_err(|e| {
                    anyhow::anyhow!("{}", nodus_executor::error_message(&e.to_string()))
                })?;
        }
        Ok(stmt.rows)
    }
}

/// Imports a plain-format PostgreSQL dump supplied as the request body. The dump
/// is translated by `nodus_import` and replayed against the in-process executor
/// on the blocking pool; the response is the versioned import report.
async fn import_dump(
    State(state): State<AdminState>,
    Extension(AuthPrincipal(principal_id)): Extension<AuthPrincipal>,
    Query(query): Query<ImportQuery>,
    body: String,
) -> Response {
    let executor = state.executor.clone();
    // Run the import AS the authenticated caller, not as the `nodus` superuser:
    // every translated DDL/DML statement is authorized against the caller's own
    // privileges and the executor audits it under their identity. Running as
    // superuser (as before) let any holder of the ManageBackups action execute
    // arbitrary catalog/data mutations and misattributed them to `nodus`.
    let database_id = match state.catalog.get_database("default") {
        Ok(database) => database.id,
        Err(error) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": format!("default database unavailable: {error}")})),
            )
                .into_response();
        }
    };
    let ctx = nodus_executor::ExecutionContext {
        cancellation: None,
        session_id: format!("admin-import-{}", Uuid::new_v4()),
        principal_id,
        active_roles: vec![],
        authz_catalog_version: 1,
        database_id: Some(database_id),
    };
    let opts = nodus_import::ImportOptions {
        batch_rows: query.batch_rows.unwrap_or(500).max(1),
        on_error: match query.on_error.as_deref() {
            Some("stop") => nodus_import::OnError::Stop,
            _ => nodus_import::OnError::Continue,
        },
        ..nodus_import::ImportOptions::default()
    };

    // Executor writes route through synchronous traits, so run the whole replay
    // on the blocking pool to avoid parking a reactor worker.
    let result = tokio::task::spawn_blocking(move || {
        let mut sink = ExecutorImportSink { executor, ctx };
        nodus_import::import_str(&body, &opts, &mut sink)
    })
    .await;

    match result {
        Ok(report) => (StatusCode::OK, Json(json!({ "report": report }))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("import task failed: {e}") })),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod import_tests {
    use super::*;
    use nodus_import::{ImportOptions, import_str};

    /// Imports a dump (schema + COPY data + folded PK) through the in-process
    /// executor, then confirms the rows are queryable.
    #[test]
    fn imports_dump_through_in_process_executor() {
        use nodus_catalog::{CreateRoleRequest, GrantPrivilegeRequest, PrincipalType};

        let audit = Arc::new(nodus_audit::MemoryAuditSink::new());
        let (executor, catalog) = nodus_executor::MemExecutor::shared(audit);

        // A superuser principal (ALL on System) so DDL/DML is authorized, the
        // same role the real endpoint resolves via `get_principal_by_name`.
        let admin = catalog
            .create_role(CreateRoleRequest {
                id: PrincipalId::new(),
                name: "importer".into(),
                principal_type: PrincipalType::User,
                database_id: None,

                attributes: Default::default(),
            })
            .unwrap();
        catalog
            .grant_privilege(GrantPrivilegeRequest {
                id: nodus_catalog::GrantId::new(),
                principal_id: admin.id,
                resource: ResourceRef::System,
                privilege: "ALL".into(),

                grantable: false,
                grantor: None,
            })
            .unwrap();

        let executor: Arc<dyn nodus_executor::Executor> = executor;
        let ctx = nodus_executor::ExecutionContext {
            cancellation: None,
            session_id: "test-import".into(),
            principal_id: admin.id,
            active_roles: vec![],
            authz_catalog_version: 1,
            database_id: catalog.get_database("default").unwrap().id.into(),
        };

        let dump = "\
CREATE TABLE t (id integer, name text);
COPY t (id, name) FROM stdin;
1\talpha
2\tbeta
\\.
ALTER TABLE ONLY t ADD CONSTRAINT t_pkey PRIMARY KEY (id);
";
        let mut sink = ExecutorImportSink {
            executor: executor.clone(),
            ctx: ctx.clone(),
        };
        let report = import_str(dump, &ImportOptions::default(), &mut sink);

        assert_eq!(report.tables_created, 1);
        assert_eq!(report.rows_inserted, 2);
        assert_eq!(report.constraints_folded, 1);
        assert!(
            report.is_clean(),
            "unexpected failures: {:?}",
            report.failures
        );

        let stmts = nodus_sql::parse_sql("SELECT id, name FROM t ORDER BY id").unwrap();
        let plan = nodus_executor::plan_statement(&stmts[0], &[]).unwrap();
        let out = executor.execute_logical(&ctx, plan).unwrap();
        assert_eq!(out.rows.len(), 2);
    }
}

#[cfg(test)]
mod backup_export_tests {
    use super::*;
    use nodus_meta::{MetaStore, PersistentMetaStore};
    use nodus_storage_api::{KvEngine, TxnId};
    use std::collections::{BTreeMap, HashSet};

    #[test]
    fn incremental_keeps_late_commits_below_the_parent_timestamp() {
        use nodus_storage_mem::MemKvEngine;

        let kv = MemKvEngine::new();
        let value = Bytes::from_static(b"value");
        for (key, ts) in [
            ("advanced", 90),
            ("updated", 7),
            ("updated", 15),
            ("new", 18),
        ] {
            let txn = TxnId::new();
            kv.write_intent(txn, Bytes::copy_from_slice(key.as_bytes()), value.clone())
                .unwrap();
            kv.commit(txn, ts).unwrap();
        }
        let parent = HashMap::from([
            (Bytes::from_static(b"advanced"), 90),
            (Bytes::from_static(b"updated"), 7),
        ]);
        let rows = BackupBaseline::KeyVersions(parent)
            .scan(&kv)
            .unwrap()
            .map(|v| {
                let v = v.unwrap();
                (v.key, v.version)
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            rows,
            BTreeMap::from([
                (Bytes::from_static(b"updated"), 15),
                (Bytes::from_static(b"new"), 18)
            ])
        );
    }

    #[test]
    fn backup_requires_readable_routing_even_when_a_shard_has_no_rows() {
        let kv = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let meta = Arc::new(PersistentMetaStore::new(kv.clone()));
        let table = TableId::new();
        let export = || {
            export_shards(
                meta.clone(),
                std::iter::once(table),
                BTreeMap::new(),
                &mut vec![],
                &HashSet::new(),
                |_| true,
            )
        };
        assert!(export().unwrap().is_empty());

        let txn = TxnId::new();
        kv.write_intent(
            txn,
            format!("meta:shard_map:{table}").into(),
            Bytes::from_static(b"broken"),
        )
        .unwrap();
        kv.commit(txn, 1).unwrap();
        assert!(format!("{:#}", export().unwrap_err()).contains("read backup shard map"));

        // A decodable but incomplete map is equally unsafe.
        meta.update_shard_map(nodus_meta::ShardMap {
            table_id: table,
            shards: vec![],
        })
        .unwrap();
        assert!(format!("{:#}", export().unwrap_err()).contains("empty coverage"));
    }

    #[test]
    fn only_sources_from_completed_migrations_can_be_omitted() {
        let meta = Arc::new(nodus_meta::MemMetaStore::new());
        let group = "shard-unclaimed";
        let export = |retired: &HashSet<String>| {
            let rows = BTreeMap::from([(group.to_string(), vec![json!({"key":[1]})])]);
            export_shards(
                meta.clone(),
                std::iter::empty(),
                rows,
                &mut vec![],
                retired,
                |_| true,
            )
        };
        assert!(
            export(&HashSet::new())
                .unwrap_err()
                .to_string()
                .contains(group)
        );
        assert!(
            export(&HashSet::from([group.to_string()]))
                .unwrap()
                .is_empty()
        );
    }
}

#[cfg(test)]
mod restore_tests {
    use super::*;

    #[test]
    fn query_target_ts_parses_only_a_valid_restore_target() {
        assert_eq!(
            query_target_ts(Some("target_ts=1750000000000")),
            Some(1750000000000)
        );
        assert_eq!(query_target_ts(Some("foo=1&target_ts=42")), Some(42));
        assert_eq!(query_target_ts(Some("target_ts=not-a-number")), None);
        assert_eq!(query_target_ts(Some("target_ts=")), None);
        assert_eq!(query_target_ts(Some("other=1")), None);
        assert_eq!(query_target_ts(None), None);
    }

    #[test]
    fn source_transaction_control_is_excluded_but_makes_destination_nonempty() {
        for key in [
            b"\x01txn-authority/v1/txn".as_slice(),
            b"shard-7\0\x01txn-participant/v1/txn",
            b"\x01txn-resolution/v1/high-water",
        ] {
            assert!(nodus_backup::is_backup_excluded_key(key));
            assert!(!is_restore_bootstrap_key(key));
        }
    }

    fn engine_and_catalog() -> (
        std::sync::Arc<dyn nodus_storage_api::KvEngine>,
        std::sync::Arc<nodus_catalog::MemoryCatalog>,
    ) {
        let (exec, cat) =
            nodus_executor::MemExecutor::shared(Arc::new(nodus_audit::MemoryAuditSink::new()));
        (exec.kv(), cat)
    }

    fn kv_object(json: serde_json::Value) -> BackupObject {
        BackupObject {
            name: "kv_data.json".into(),
            bytes: Bytes::from(serde_json::to_vec(&json).unwrap()),
        }
    }

    #[test]
    fn apply_restore_loads_valid_objects() {
        let (kv, cat) = engine_and_catalog();
        // key [107]='k', value [118]='v', committed at version 10.
        let objects = vec![kv_object(
            json!([{"key": [107], "value": [118], "version": 10}]),
        )];

        let report = apply_restore(&objects, None, kv.as_ref(), cat.as_ref(), None).unwrap();
        assert_eq!(report.base_kv_versions_restored, 1);
        assert_eq!(
            kv.get(b"k", u64::MAX).unwrap(),
            Some(Bytes::from_static(b"v"))
        );
    }

    #[test]
    fn apply_restore_rejects_malformed_kv_without_mutating() {
        let (kv, cat) = engine_and_catalog();
        let objects = vec![BackupObject {
            name: "kv_data.json".into(),
            bytes: Bytes::from_static(b"this is not json"),
        }];

        assert!(apply_restore(&objects, None, kv.as_ref(), cat.as_ref(), None).is_err());
        // Validate-first: nothing was written.
        assert!(kv.get(b"k", u64::MAX).unwrap().is_none());
    }

    #[test]
    fn apply_restore_rejects_malformed_catalog_before_touching_kv() {
        let (kv, cat) = engine_and_catalog();
        // A *valid* KV dump alongside a *malformed* catalog: the catalog failure
        // must abort the whole restore before any KV write.
        let objects = vec![
            BackupObject {
                name: "catalog.json".into(),
                bytes: Bytes::from_static(b"not a snapshot"),
            },
            kv_object(json!([{"key": [107], "value": [118], "version": 10}])),
        ];

        assert!(apply_restore(&objects, None, kv.as_ref(), cat.as_ref(), None).is_err());
        assert!(kv.get(b"k", u64::MAX).unwrap().is_none());
    }

    #[test]
    fn backup_catalog_snapshot_gates_memberships_on_cluster_compatibility() {
        let (_kv, catalog) = engine_and_catalog();
        let group = catalog
            .create_role(nodus_catalog::CreateRoleRequest {
                id: PrincipalId::new(),
                name: "readers".into(),
                principal_type: nodus_catalog::PrincipalType::Role,
                database_id: None,
                attributes: Default::default(),
            })
            .unwrap();
        let user = catalog
            .create_role(nodus_catalog::CreateRoleRequest {
                id: PrincipalId::new(),
                name: "reader".into(),
                principal_type: nodus_catalog::PrincipalType::User,
                database_id: None,
                attributes: Default::default(),
            })
            .unwrap();
        catalog
            .add_role_member(nodus_catalog::AddRoleMemberRequest {
                role_principal_id: group.id,
                member_id: user.id,
                admin_option: false,
                grantor: None,
            })
            .unwrap();

        let compatible = catalog_snapshot_for_backup(catalog.as_ref(), 1);
        assert!(compatible.roles.is_empty());
        assert!(compatible.memberships.is_empty());
        let security_complete = catalog_snapshot_for_backup(catalog.as_ref(), 2);
        assert_eq!(security_complete.memberships.len(), 1);
    }

    #[test]
    fn restore_retry_must_match_the_fenced_restore() {
        let in_flight = parking_lot::Mutex::new(None);

        // A fresh restore records its identity.
        record_or_check_restore(&in_flight, "backup:a", false).unwrap();
        assert_eq!(in_flight.lock().as_deref(), Some("backup:a"));

        // A fenced retry of the same restore resumes; a PITR variant of the
        // same base is a different restore and must not overlay the partial
        // state.
        record_or_check_restore(&in_flight, "backup:a", true).unwrap();
        let err = record_or_check_restore(&in_flight, "pitr:a:123", true).unwrap_err();
        assert!(err.contains("backup:a"), "{err}");
        assert_eq!(
            in_flight.lock().as_deref(),
            Some("backup:a"),
            "a rejected retry must not displace the fenced restore's identity"
        );

        // A fenced engine whose restore identity is unknown (e.g. state lost)
        // rejects any resume attempt.
        let unknown = parking_lot::Mutex::new(None);
        assert!(record_or_check_restore(&unknown, "backup:b", true).is_err());
    }
    /// Per-shard export coverage is validated against fetched objects before
    /// any mutation: row-count drift, a missing object, and a tampered
    /// manifest all fail the restore.
    #[tokio::test]
    async fn restore_validates_shard_coverage() {
        let repo = Arc::new(nodus_backup::MemBackupRepository::new());
        let orchestrator = BackupOrchestrator::new(repo);
        let objects = vec![
            BackupObject {
                name: "meta.json".into(),
                bytes: Bytes::from_static(b"[]"),
            },
            BackupObject {
                name: "shard-abc.json".into(),
                bytes: Bytes::from(
                    serde_json::to_vec(&json!([{"key": [1], "value": [2], "version": 7}])).unwrap(),
                ),
            },
        ];
        let coverage = vec![nodus_backup::ShardCoverage {
            shard_id: "abc".into(),
            group: "shard-abc".into(),
            start_key: vec![],
            end_key: vec![],
            placed_on: "1".into(),
            object: "shard-abc.json".into(),
            rows: 1,
        }];
        let manifest = orchestrator
            .create_full_backup_named("b1", "local", 10, 1, 3, objects.clone(), Some(coverage))
            .await
            .unwrap();
        assert_eq!(manifest.object_format_version, 3);
        validate_restore_objects(&objects, Some(&manifest)).unwrap();

        let mut wrong_count = manifest.clone();
        wrong_count.shard_coverage.as_mut().unwrap()[0].rows = 2;
        assert!(validate_restore_objects(&objects, Some(&wrong_count)).is_err());

        let mut missing = manifest.clone();
        missing.shard_coverage.as_mut().unwrap()[0].object = "shard-nope.json".into();
        assert!(validate_restore_objects(&objects, Some(&missing)).is_err());

        // A legacy manifest (no coverage) validates as before.
        let mut legacy = manifest.clone();
        legacy.shard_coverage = None;
        validate_restore_objects(&objects, Some(&legacy)).unwrap();
    }
}
