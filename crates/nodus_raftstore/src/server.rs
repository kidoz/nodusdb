use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use openraft::Raft;
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::RwLock;

use crate::{NodusTypeConfig, ReadIndexResponse, ShardCommand, ShardResponse};
mod transactions;

pub type NodusRaft = Raft<NodusTypeConfig>;

/// Header carrying a forwarded write's stable request id, so a retried forward
/// (whose previous response was lost in flight) is recognized on the leader.
pub const REQUEST_ID_HEADER: &str = "x-nodus-request-id";

/// Response header carrying the serving node's current HLC timestamp, so peers
/// converge their clocks on every Raft RPC instead of only on applied
/// commits/snapshots. Purely additive: older peers never send it and newer
/// peers tolerate its absence, so this is rolling-upgrade safe by construction.
pub const CLOCK_HEADER: &str = "x-nodus-clock";

/// How many recent forwarded-write request ids the leader remembers.
const REQUEST_DEDUP_CAPACITY: usize = 4096;

/// Bounded, in-memory set of recently-applied forwarded-write request ids. It
/// lets a leader recognize a retried forward and answer it *without* submitting
/// a second Raft log entry for the same logical write. It is best-effort: a
/// leader change or restart drops the set, after which the state machine's
/// command idempotency (a re-applied intent/commit is a no-op) is the
/// correctness backstop.
#[derive(Default)]
pub struct RequestDedup {
    order: VecDeque<String>,
    seen: HashSet<String>,
}

impl RequestDedup {
    fn contains(&self, id: &str) -> bool {
        self.seen.contains(id)
    }

    fn record(&mut self, id: String) {
        if self.seen.insert(id.clone()) {
            self.order.push_back(id);
            if self.order.len() > REQUEST_DEDUP_CAPACITY
                && let Some(evicted) = self.order.pop_front()
            {
                self.seen.remove(&evicted);
            }
        }
    }
}

/// Forms a local replica of a data group on demand (installed by the server's
/// group manager at startup).
type InstantiateHook = Arc<
    dyn Fn(
            String,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<()>> + Send>>
        + Send
        + Sync,
>;

// Define a struct to hold our Raft instances so they can be passed via Axum State.
#[derive(Clone)]
pub struct RaftState {
    pub rafts: Arc<RwLock<HashMap<String, NodusRaft>>>,
    /// Recently-applied forwarded-write request ids (see [`RequestDedup`]).
    dedup: Arc<Mutex<RequestDedup>>,
    node_id: Arc<std::sync::atomic::AtomicU64>,
    capability_kv: Arc<std::sync::OnceLock<Arc<dyn nodus_storage_api::KvEngine>>>,
    ddl_drain: Arc<std::sync::OnceLock<Arc<dyn Fn() -> bool + Send + Sync>>>,
    /// Forms a local replica of a data group on demand (the server's group
    /// manager owns the mechanics; the hook is installed at startup).
    instantiate_hook: Arc<std::sync::OnceLock<InstantiateHook>>,
    peer_transport: Arc<std::sync::OnceLock<crate::network::RaftTransport>>,
    /// Reports this node's current HLC timestamp; served as [`CLOCK_HEADER`] on
    /// every raft-route response so peers converge their clocks on each RPC.
    clock_probe: Arc<std::sync::OnceLock<Arc<dyn Fn() -> u64 + Send + Sync>>>,
}

impl RaftState {
    /// Install the production peer client for capability and authority checks.
    pub fn set_peer_transport(&self, transport: crate::network::RaftTransport) {
        let _ = self.peer_transport.set(transport);
    }
    pub fn set_ddl_drain_probe(&self, probe: Arc<dyn Fn() -> bool + Send + Sync>) {
        let _ = self.ddl_drain.set(probe);
    }
    pub fn check_ddl_preflight(&self, report: &mut crate::upgrade::CapabilityV1) {
        report.catalog_transition_applied = self.capability_kv.get().is_some_and(|kv| {
            crate::upgrade::read(kv.as_ref())
                .is_ok_and(|record| crate::upgrade::catalog_upgrade_in_flight(&record))
        });
        if report.txn_authority_version >= Some(crate::upgrade::CATALOG_TXN_READER)
            && !self.ddl_drain.get().is_some_and(|probe| probe())
        {
            report.txn_authority_version = Some(crate::upgrade::TXN_AUTHORITY_VERSION);
        }
    }
    pub fn set_capability_storage(&self, kv: Arc<dyn nodus_storage_api::KvEngine>) {
        let _ = self.capability_kv.set(kv);
    }
    pub fn set_node_id(&self, id: u64) {
        self.node_id.store(id, std::sync::atomic::Ordering::Release);
    }
    /// Installs the replica-instantiation hook (idempotent; the first wins).
    pub fn set_instantiate_hook(&self, hook: InstantiateHook) {
        let _ = self.instantiate_hook.set(hook);
    }
    /// Installs the HLC probe served as [`CLOCK_HEADER`] on raft-route
    /// responses (idempotent; the first wins).
    pub fn set_clock_probe(&self, probe: Arc<dyn Fn() -> u64 + Send + Sync>) {
        let _ = self.clock_probe.set(probe);
    }
    pub fn new() -> Self {
        Self {
            rafts: Arc::new(RwLock::new(HashMap::new())),
            dedup: Arc::new(Mutex::new(RequestDedup::default())),
            node_id: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            capability_kv: Arc::new(std::sync::OnceLock::new()),
            ddl_drain: Default::default(),
            instantiate_hook: Arc::new(std::sync::OnceLock::new()),
            peer_transport: Arc::new(std::sync::OnceLock::new()),
            clock_probe: Arc::new(std::sync::OnceLock::new()),
        }
    }
}

impl Default for RaftState {
    fn default() -> Self {
        Self::new()
    }
}

/// How the Raft HTTP endpoints (`/raft/...`) authenticate callers. These
/// endpoints carry inter-node consensus RPCs and forwarded client writes —
/// including shard-map and transaction commands — so they must never be
/// reachable anonymously on a listener that untrusted clients can reach.
#[derive(Clone)]
pub enum RaftRouteAuth {
    /// The routes share a listener with admin/web traffic. Callers must present
    /// `Authorization: Bearer <token>` matching the configured admin token —
    /// the same credential the admin API accepts — so internode and forwarded
    /// writes are authenticated with the cluster's shared secret. When no token
    /// is configured, anonymous access is permitted only with the same explicit
    /// `admin.allow_insecure` opt-in that opens the admin API; otherwise every
    /// request is rejected (mirroring the admin API, which is also unusable in
    /// that configuration, so no working deployment regressions).
    AdminToken {
        token: Option<Arc<str>>,
        allow_insecure: bool,
    },
    /// The routes are served on a dedicated peer listener whose transport
    /// already authenticates callers: `cluster.tls` mandates a client
    /// certificate signed by the cluster CA, so the TLS handshake itself is the
    /// peer credential. Bearer tokens are not required here — mixed-version
    /// clusters during a rolling upgrade include older binaries that present
    /// their certificate but no token, and rejecting them would break Raft
    /// mid-upgrade.
    TransportAuthenticated,
}

/// Which listener authentication admitted a `/raft/...` request. Recorded by
/// `require_raft_auth` in the request extensions so handlers can distinguish
/// the mTLS peer listener from the shared bearer-token one.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RaftAuthMode {
    /// Admitted by the admin bearer token (or the explicit insecure opt-in) on
    /// a listener that untrusted clients may also reach.
    AdminToken,
    /// Admitted by the TLS handshake itself: the peer presented a certificate
    /// signed by the cluster CA on the dedicated peer listener.
    TransportAuthenticated,
}

/// Constant-time bearer-token comparison (avoids timing oracles on the token).
fn bearer_token_matches(provided: &str, expected: &str) -> bool {
    let (a, b) = (provided.as_bytes(), expected.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

async fn require_raft_auth(
    State(auth): State<RaftRouteAuth>,
    mut req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let admitted = match &auth {
        RaftRouteAuth::TransportAuthenticated => Some(RaftAuthMode::TransportAuthenticated),
        RaftRouteAuth::AdminToken {
            token,
            allow_insecure,
        } => {
            let ok = match token {
                Some(expected) => req
                    .headers()
                    .get(axum::http::header::AUTHORIZATION)
                    .and_then(|h| h.to_str().ok())
                    .and_then(|h| h.strip_prefix("Bearer "))
                    .is_some_and(|bearer| bearer_token_matches(bearer, expected)),
                None => *allow_insecure,
            };
            ok.then_some(RaftAuthMode::AdminToken)
        }
    };
    match admitted {
        Some(mode) => {
            req.extensions_mut().insert(mode);
            Ok(next.run(req).await)
        }
        None => Err(StatusCode::UNAUTHORIZED),
    }
}

/// Attaches this node's current HLC timestamp as [`CLOCK_HEADER`] to every
/// response from the raft routes — including auth rejections and error/404
/// responses, since even failed calls carry convergence signal (mixed-version
/// peers probe with requests a newer node may refuse). Registered outermost so
/// it wraps the auth layer too.
async fn attach_clock_header(State(state): State<RaftState>, req: Request, next: Next) -> Response {
    let mut response = next.run(req).await;
    if let Some(probe) = state.clock_probe.get() {
        response
            .headers_mut()
            .insert(CLOCK_HEADER, axum::http::HeaderValue::from(probe()));
    }
    response
}

pub fn raft_routes(auth: RaftRouteAuth) -> Router<RaftState> {
    Router::new()
        .route("/raft/capabilities/v1", post(capabilities))
        .route("/raft/{shard_id}/vote", post(vote))
        .route("/raft/{shard_id}/append", post(append))
        .route("/raft/{shard_id}/snapshot", post(snapshot))
        .route("/raft/{shard_id}/write", post(write))
        .route("/raft/{shard_id}/read_index", post(read_index))
        .route("/raft/{shard_id}/instantiate", post(instantiate))
        .layer(axum::extract::DefaultBodyLimit::max(
            crate::proposal::BODY_LIMIT,
        ))
        .route_layer(axum::middleware::from_fn_with_state(
            auth,
            require_raft_auth,
        ))
}

/// Like [`raft_routes`], plus the [`CLOCK_HEADER`] middleware bound to
/// `state`'s installed clock probe (a clone shares the probe cell). The header
/// needs the state at router construction — axum middleware cannot extract the
/// router state — so it lives on this separate constructor rather than
/// changing every existing `raft_routes` caller; production serving uses this
/// one. Peers tolerate the header's absence, so routers built with plain
/// [`raft_routes`] simply serve no clock signal.
pub fn raft_routes_with_clock(auth: RaftRouteAuth, state: &RaftState) -> Router<RaftState> {
    raft_routes(auth).route_layer(axum::middleware::from_fn_with_state(
        state.clone(),
        attach_clock_header,
    ))
}

#[derive(Default, serde::Deserialize)]
struct CapabilityQuery {
    #[serde(default)]
    catalog_barrier: bool,
}

async fn capabilities(
    State(state): State<RaftState>,
    axum::extract::Query(mode): axum::extract::Query<CapabilityQuery>,
    Json(request): Json<crate::upgrade::ProbeV1>,
) -> impl IntoResponse {
    let mut report = crate::upgrade::CapabilityV1::local(
        state.node_id.load(std::sync::atomic::Ordering::Acquire),
        request.challenge,
    );
    if !state
        .peer_transport
        .get()
        .is_some_and(|t| t.scheme() == "https")
    {
        report.txn_authority_version = None;
    }
    if !request.preflight {
        return Json(report).into_response();
    }
    if mode.catalog_barrier
        && report.txn_authority_version >= Some(crate::upgrade::CATALOG_TXN_READER)
    {
        let Some(raft) = state.rafts.read().await.get("shard-meta").cloned() else {
            return (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "missing meta replica",
            )
                .into_response();
        };
        let transport = state
            .peer_transport
            .get()
            .expect("reader v2 requires the peer transport");
        if let Err(error) = crate::read_barrier::ensure_local(raft, "shard-meta", transport).await {
            return (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                format!("catalog transition read barrier: {error}"),
            )
                .into_response();
        }
    }
    state.check_ddl_preflight(&mut report);
    let Some(kv) = state.capability_kv.get().cloned() else {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "capability storage unavailable",
        )
            .into_response();
    };
    match tokio::task::spawn_blocking(move || crate::upgrade::preflight(kv.as_ref())).await {
        Ok(Ok(ready)) => {
            report.ready_for_finalize = ready;
            Json(report).into_response()
        }
        error => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            format!("capability preflight failed: {error:?}"),
        )
            .into_response(),
    }
}

async fn get_raft(state: &RaftState, shard_id: &str) -> Option<NodusRaft> {
    state.rafts.read().await.get(shard_id).cloned()
}

async fn vote(
    Path(shard_id): Path<String>,
    State(state): State<RaftState>,
    auth_mode: Option<axum::Extension<RaftAuthMode>>,
    Json(req): Json<VoteRequest<u64>>,
) -> impl axum::response::IntoResponse {
    if let Err(error) =
        transactions::verify_consensus_peer(&state, auth_mode, req.vote.leader_id.voted_for()).await
    {
        return (StatusCode::FORBIDDEN, error.to_string()).into_response();
    }
    if let Some(raft) = get_raft(&state, &shard_id).await {
        let res = raft.vote(req).await;
        Json(res).into_response()
    } else {
        (axum::http::StatusCode::NOT_FOUND, "Shard not found").into_response()
    }
}

async fn append(
    Path(shard_id): Path<String>,
    State(state): State<RaftState>,
    auth_mode: Option<axum::Extension<RaftAuthMode>>,
    Json(req): Json<AppendEntriesRequest<NodusTypeConfig>>,
) -> impl axum::response::IntoResponse {
    if let Err(error) =
        transactions::verify_consensus_peer(&state, auth_mode, req.vote.leader_id.voted_for()).await
    {
        return (StatusCode::FORBIDDEN, error.to_string()).into_response();
    }
    if let Some(raft) = get_raft(&state, &shard_id).await {
        let res = raft.append_entries(req).await;
        Json(res).into_response()
    } else {
        (axum::http::StatusCode::NOT_FOUND, "Shard not found").into_response()
    }
}

async fn snapshot(
    Path(shard_id): Path<String>,
    State(state): State<RaftState>,
    auth_mode: Option<axum::Extension<RaftAuthMode>>,
    Json(req): Json<InstallSnapshotRequest<NodusTypeConfig>>,
) -> impl axum::response::IntoResponse {
    if let Err(error) =
        transactions::verify_consensus_peer(&state, auth_mode, req.vote.leader_id.voted_for()).await
    {
        return (StatusCode::FORBIDDEN, error.to_string()).into_response();
    }
    if let Some(raft) = get_raft(&state, &shard_id).await {
        let res = raft.install_snapshot(req).await;
        Json(res).into_response()
    } else {
        (axum::http::StatusCode::NOT_FOUND, "Shard not found").into_response()
    }
}

/// Applies a client command on this node's replica of `shard_id` — used to
/// *forward* a write to the group's leader. The write path posts here when its
/// local `client_write` returns `ForwardToLeader`. Returns `503` (retryable)
/// when this node isn't the leader either (leadership moved again), so the
/// forwarder re-evaluates and retries.
async fn write(
    Path(shard_id): Path<String>,
    State(state): State<RaftState>,
    auth_mode: Option<axum::Extension<RaftAuthMode>>,
    headers: HeaderMap,
    Json(cmd): Json<ShardCommand>,
) -> impl axum::response::IntoResponse {
    // Rebalance is an authenticated admin operation on the meta leader.
    // Never admit the new log variant through the generic write forwarder.
    if matches!(cmd, ShardCommand::RebalanceV7(_)) {
        return (
            StatusCode::FORBIDDEN,
            "rebalance requires the meta leader admin endpoint",
        )
            .into_response();
    }
    let participant_clear = matches!(
        cmd,
        ShardCommand::TxnParticipantV1(crate::txn_participant::CommandV1 {
            operation: crate::txn_participant::OperationV1::ClearIntentV6 { .. },
            ..
        })
    );
    if cmd.requires_catalog_reader()
        && ((shard_id != "shard-meta" && !participant_clear)
            || !matches!(
                auth_mode,
                Some(axum::Extension(RaftAuthMode::TransportAuthenticated))
            )
            || !state
                .capability_kv
                .get()
                .and_then(|kv| crate::upgrade::read(kv.as_ref()).ok())
                .is_some_and(|r| r.cluster_version >= crate::upgrade::TRANSACTIONAL_DDL_LEVEL))
    {
        return (
            StatusCode::NOT_IMPLEMENTED,
            "catalog mutation requires finalized level six and peer authentication",
        )
            .into_response();
    }
    if cmd.requires_txn_authority_protocol() {
        let required = if matches!(cmd, ShardCommand::ReadFenceV8 { .. }) {
            crate::upgrade::READ_FENCE_LEVEL
        } else {
            crate::upgrade::TXN_AUTHORITY_LEVEL
        };
        let finalized = state
            .capability_kv
            .get()
            .and_then(|kv| crate::upgrade::read(kv.as_ref()).ok())
            .is_some_and(|r| r.cluster_version >= required);
        if !finalized
            || !matches!(
                auth_mode,
                Some(axum::Extension(RaftAuthMode::TransportAuthenticated))
            )
            || !state
                .peer_transport
                .get()
                .is_some_and(|t| t.scheme() == "https")
        {
            return (
                axum::http::StatusCode::NOT_IMPLEMENTED,
                "transaction protocol requires finalized level 5 and authenticated peer transport",
            )
                .into_response();
        }
    }
    if cmd.is_upgrade_command() {
        return (
            axum::http::StatusCode::FORBIDDEN,
            "upgrade commands require direct authenticated leader verification",
        )
            .into_response();
    }
    if cmd.requires_migration_protocol() {
        let authenticated = matches!(
            auth_mode,
            Some(axum::Extension(RaftAuthMode::TransportAuthenticated))
        );
        let cluster_version = state
            .capability_kv
            .get()
            .and_then(|kv| crate::upgrade::read(kv.as_ref()).ok())
            .map_or(0, |authority| authority.cluster_version);
        let required_level = if cmd.requires_write_batch_protocol() {
            crate::upgrade::WRITE_BATCH_LEVEL
        } else {
            crate::upgrade::MIGRATION_LEVEL
        };
        if !authenticated || cluster_version < required_level {
            return (
                axum::http::StatusCode::NOT_IMPLEMENTED,
                "protocol activation requires verified cluster-wide compatibility",
            )
                .into_response();
        }
    }
    let Some(raft) = get_raft(&state, &shard_id).await else {
        return (axum::http::StatusCode::NOT_FOUND, "Shard not found").into_response();
    };
    if cmd.requires_txn_authority_protocol() {
        match transactions::verify(&state, &shard_id, &cmd).await {
            Ok(true) => {}
            Ok(false) => return Json(ShardResponse {
                success: false,
                error: Some(
                    "transaction command has no matching authoritative decision; retry transaction"
                        .into(),
                ),
            })
            .into_response(),
            Err(error) => {
                return (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response();
            }
        }
    }
    if let Err(error) = cmd.check_proposal_size() {
        return (StatusCode::PAYLOAD_TOO_LARGE, error.to_string()).into_response();
    }
    let request_id = headers
        .get(REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(|id| id.to_string());

    // `PrepareTxn` changes no state and its vote reflects the *current* intents,
    // so it is never deduped — a retried prepare must re-vote, not get a stale
    // ack. All other commands keep dedup to avoid a duplicate Raft log entry.
    let is_prepare =
        matches!(cmd, ShardCommand::PrepareTxn { .. }) || cmd.requires_txn_authority_protocol();

    // A retried forward (the original's response was lost) carries the same
    // request id; if we already applied it, ack without writing a duplicate
    // entry to the Raft log.
    if !is_prepare
        && let Some(id) = &request_id
        && state.dedup.lock().unwrap().contains(id)
    {
        return axum::Json(ShardResponse {
            success: true,
            error: None,
        })
        .into_response();
    }

    match raft.client_write(cmd).await {
        Ok(resp) => {
            if resp.data.success
                && !is_prepare
                && let Some(id) = request_id
            {
                state.dedup.lock().unwrap().record(id);
            }
            // Return the applied response so a forwarded prepare's vote (and any
            // other applied result) reaches the forwarding node.
            axum::Json(resp.data).into_response()
        }
        Err(e) => (axum::http::StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
    }
}

/// Forms a local replica of a data group on demand so it can receive the
/// group's log. Driven by the group's primary during formation/reconcile over
/// the peer transport, never by an operator. Idempotent: re-instantiating
/// reloads durable Raft state. Peer-authenticated like every raft route.
async fn instantiate(
    Path(shard_id): Path<String>,
    State(state): State<RaftState>,
) -> impl axum::response::IntoResponse {
    if get_raft(&state, &shard_id).await.is_some() {
        return axum::http::StatusCode::OK.into_response();
    }
    let Some(hook) = state.instantiate_hook.get().cloned() else {
        return (
            axum::http::StatusCode::NOT_IMPLEMENTED,
            "replica instantiation is not wired on this node",
        )
            .into_response();
    };
    match hook(shard_id).await {
        Ok(()) => axum::http::StatusCode::OK.into_response(),
        Err(e) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// Returns the leader's read log index for `shard_id`, used by a follower to
/// satisfy a linearizable read. `get_read_log_id` confirms this node is still
/// the leader by heartbeating a quorum before answering, so the index it returns
/// is a safe linearization point. A non-leader (or a node that can't confirm
/// leadership) answers `503` so the caller re-resolves the leader and retries.
async fn read_index(
    Path(shard_id): Path<String>,
    State(state): State<RaftState>,
) -> impl axum::response::IntoResponse {
    let Some(raft) = get_raft(&state, &shard_id).await else {
        return (axum::http::StatusCode::NOT_FOUND, "Shard not found").into_response();
    };
    match raft.get_read_log_id().await {
        Ok((read_log_id, _applied)) => axum::Json(ReadIndexResponse {
            index: read_log_id.map(|l| l.index),
        })
        .into_response(),
        Err(e) => (axum::http::StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodus_storage_api::{KvEngine, TxnId};
    use std::sync::Arc;

    #[test]
    fn request_dedup_remembers_and_bounds() {
        let mut dedup = RequestDedup::default();
        dedup.record("a".to_string());
        assert!(dedup.contains("a"));
        assert!(!dedup.contains("b"));
        // Recording the same id twice is idempotent.
        dedup.record("a".to_string());
        assert_eq!(dedup.order.len(), 1);

        // The set is bounded: the oldest entries are evicted past capacity.
        for i in 0..REQUEST_DEDUP_CAPACITY {
            dedup.record(format!("k{i}"));
        }
        assert!(dedup.order.len() <= REQUEST_DEDUP_CAPACITY);
        assert!(!dedup.contains("a"), "oldest id evicted once over capacity");
    }

    /// Stores a valid finalized upgrade-authority record at the migration
    /// cluster level, the state a level-3 node serves from.
    fn store_finalized_level3(kv: &dyn KvEngine) {
        use openraft::{CommittedLeaderId, LogId, Membership, StoredMembership};
        let session = uuid::Uuid::new_v4();
        let mut report = crate::upgrade::CapabilityV1::local(1, session);
        report.ready_for_finalize = true;
        let record = crate::upgrade::RecordV1 {
            version: 1,
            revision: 3,
            phase: crate::upgrade::Phase::Finalized,
            cluster_version: crate::upgrade::MIGRATION_LEVEL,
            session,
            membership: StoredMembership::new(
                Some(LogId::new(CommittedLeaderId::new(1, 1), 1)),
                Membership::new(
                    vec![[1].into()],
                    std::collections::BTreeMap::from([(1, openraft::BasicNode::new("one"))]),
                ),
            ),
            reports: std::collections::BTreeMap::from([(1, report)]),
        };
        crate::upgrade::decode(&serde_json::to_vec(&record).unwrap()).unwrap();
        let txn = TxnId::new();
        kv.write_intent(
            txn,
            bytes::Bytes::from_static(crate::upgrade::KEY),
            bytes::Bytes::from(serde_json::to_vec(&record).unwrap()),
        )
        .unwrap();
        kv.commit(txn, 1).unwrap();
    }

    /// Serves the Raft routes with `auth` over plain HTTP and returns the
    /// bound address.
    async fn serve(auth: RaftRouteAuth, state: RaftState) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = raft_routes(auth).with_state(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    async fn post_write(
        addr: std::net::SocketAddr,
        cmd: &ShardCommand,
        token: Option<&str>,
    ) -> reqwest::StatusCode {
        let mut req = reqwest::Client::new()
            .post(format!("http://{addr}/raft/shard-x/write"))
            .json(cmd);
        if let Some(token) = token {
            req = req.bearer_auth(token);
        }
        req.send().await.unwrap().status()
    }

    fn migration_command() -> ShardCommand {
        ShardCommand::EpochPrepareV2 {
            epoch: 1,
            txn_id: uuid::Uuid::new_v4(),
            expect_intents: false,
        }
    }

    #[tokio::test]
    async fn transaction_ingress_requires_configured_peer_tls_even_at_level_five() {
        let cmd = ShardCommand::TxnAuthorityV1(crate::txn_authority::CommandV1 {
            txn_id: uuid::Uuid::new_v4(),
            expected: None,
            operation: crate::txn_authority::OperationV1::Begin {
                owner: crate::txn_authority::OwnerV1 {
                    node_id: 1,
                    incarnation: uuid::Uuid::new_v4(),
                },
            },
        });
        let participant = ShardCommand::TxnParticipantV1(crate::txn_participant::CommandV1 {
            txn_id: uuid::Uuid::new_v4(),
            owner: crate::txn_authority::OwnerV1 {
                node_id: 1,
                incarnation: uuid::Uuid::new_v4(),
            },
            generation: 1,
            epoch: 0,
            operation: crate::txn_participant::OperationV1::Prepare { keys_hash: [0; 32] },
        });
        for level in 1..=crate::upgrade::MAX_CLUSTER_VERSION {
            for peer in [false, true] {
                let kv = Arc::new(nodus_storage_mem::MemKvEngine::new());
                if level > 1 {
                    store_finalized_level3(kv.as_ref());
                    let mut record = crate::upgrade::read(kv.as_ref()).unwrap();
                    record.cluster_version = level;
                    let txn = nodus_storage_api::TxnId::new();
                    use nodus_storage_api::KvEngine;
                    kv.write_intent(
                        txn,
                        bytes::Bytes::from_static(crate::upgrade::KEY),
                        bytes::Bytes::from(serde_json::to_vec(&record).unwrap()),
                    )
                    .unwrap();
                    kv.commit(txn, 2).unwrap();
                }
                let state = RaftState::new();
                state.set_capability_storage(kv.clone());
                let auth = if peer {
                    RaftRouteAuth::TransportAuthenticated
                } else {
                    RaftRouteAuth::AdminToken {
                        token: Some("t0ken".into()),
                        allow_insecure: false,
                    }
                };
                let addr = serve(auth, state).await;
                for command in [&cmd, &participant] {
                    assert_eq!(
                        post_write(addr, command, Some("t0ken")).await,
                        reqwest::StatusCode::NOT_IMPLEMENTED
                    );
                }
                use nodus_storage_api::KvEngine;
                assert!(
                    kv.scan(
                        nodus_storage_api::KeyRange {
                            start: bytes::Bytes::from_static(crate::txn_authority::PREFIX),
                            end: bytes::Bytes::from_static(b"\x01txn-authority0"),
                        },
                        u64::MAX
                    )
                    .unwrap()
                    .next()
                    .is_none()
                );
            }
        }
    }

    /// Serves the Raft routes with the clock-header middleware bound to
    /// `state` and returns the bound address.
    async fn serve_with_clock_probe(state: RaftState, probe: Option<u64>) -> std::net::SocketAddr {
        if let Some(ts) = probe {
            state.set_clock_probe(Arc::new(move || ts));
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app =
            raft_routes_with_clock(RaftRouteAuth::TransportAuthenticated, &state).with_state(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    /// The `x-nodus-clock` response header carries the installed probe's value
    /// on every raft-route response — even a 404 for an unknown group — so
    /// peers converge their clocks on each RPC, failed calls included.
    #[tokio::test]
    async fn clock_header_is_served_on_every_response_when_probe_installed() {
        let addr = serve_with_clock_probe(RaftState::new(), Some(424_242)).await;

        let response = reqwest::Client::new()
            .post(format!("http://{addr}/raft/no-such-group/read_index"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
        assert_eq!(
            response.headers().get(CLOCK_HEADER).unwrap(),
            "424242",
            "the clock header must ride even error responses"
        );

        // The instantiate route (501 without a hook) carries it too.
        let response = reqwest::Client::new()
            .post(format!("http://{addr}/raft/no-such-group/instantiate"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NOT_IMPLEMENTED);
        assert_eq!(response.headers().get(CLOCK_HEADER).unwrap(), "424242");
    }

    /// Without a probe (an older binary, or one where the clock was never
    /// wired) no clock header is served, and peers must tolerate its absence.
    #[tokio::test]
    async fn clock_header_is_absent_without_probe() {
        let addr = serve_with_clock_probe(RaftState::new(), None).await;

        let response = reqwest::Client::new()
            .post(format!("http://{addr}/raft/no-such-group/read_index"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
        assert!(response.headers().get(CLOCK_HEADER).is_none());
    }

    /// Migration-protocol ingress: admitted only on the mTLS peer listener
    /// (TransportAuthenticated) with a finalized level-3 authority; the shared
    /// bearer-token listener never carries them, whatever the durable level.
    /// The unknown-shard 404 proves a request passed the gate and reached the
    /// handler body.
    #[tokio::test]
    async fn migration_ingress_requires_peer_transport_and_finalized_level() {
        let ordinary = ShardCommand::PrepareTxn {
            txn_id: "t".into(),
            shard_id: None,
        };

        // Peer listener, no finalized authority (level 1): rejected.
        let state = RaftState::new();
        state.set_capability_storage(Arc::new(nodus_storage_mem::MemKvEngine::new()));
        let addr = serve(RaftRouteAuth::TransportAuthenticated, state).await;
        assert_eq!(
            post_write(addr, &migration_command(), None).await,
            reqwest::StatusCode::NOT_IMPLEMENTED
        );
        // Ordinary commands are unaffected on the same listener.
        assert_eq!(
            post_write(addr, &ordinary, None).await,
            reqwest::StatusCode::NOT_FOUND
        );

        // Peer listener, finalized level 3: the gate opens.
        let kv = nodus_storage_mem::MemKvEngine::new();
        store_finalized_level3(&kv);
        let state = RaftState::new();
        state.set_capability_storage(Arc::new(kv));
        let addr = serve(RaftRouteAuth::TransportAuthenticated, state).await;
        assert_eq!(
            post_write(addr, &migration_command(), None).await,
            reqwest::StatusCode::NOT_FOUND,
            "finalized level-3 peer listener admits migration commands"
        );

        // Shared bearer-token listener: never carries migration commands, even
        // with a valid token and a finalized level-3 authority.
        let kv = nodus_storage_mem::MemKvEngine::new();
        store_finalized_level3(&kv);
        let state = RaftState::new();
        state.set_capability_storage(Arc::new(kv));
        let addr = serve(
            RaftRouteAuth::AdminToken {
                token: Some("t0ken".into()),
                allow_insecure: false,
            },
            state,
        )
        .await;
        assert_eq!(
            post_write(addr, &migration_command(), Some("t0ken")).await,
            reqwest::StatusCode::NOT_IMPLEMENTED
        );
        assert_eq!(
            post_write(addr, &ordinary, Some("t0ken")).await,
            reqwest::StatusCode::NOT_FOUND
        );
        assert_eq!(
            post_write(addr, &ordinary, Some("wrong")).await,
            reqwest::StatusCode::UNAUTHORIZED
        );
    }
}
