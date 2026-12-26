use std::sync::Arc;

use nodus_security::SessionRegistry;

mod client_meta;
mod copy;
mod copy_out;
mod encoding;
mod extended_query;
mod server;
mod simple_query;
mod startup;
mod streaming;
mod type_map;
mod wire_format;
pub use server::start_pgwire_server;

pub(crate) const METADATA_NODUS_SESSION_ID: &str = "nodus_session_id";
pub(crate) const METADATA_NODUS_PRINCIPAL_ID: &str = "nodus_principal_id";
pub(crate) const METADATA_NODUS_DATABASE_ID: &str = "nodus_database_id";
pub(crate) const METADATA_BACKEND_PID: &str = "nodus_backend_pid";
pub(crate) const METADATA_BACKEND_SECRET: &str = "nodus_backend_secret";
pub(crate) const METADATA_TX_STATUS: &str = "nodus_tx_status";
pub(crate) const METADATA_COPY_ROWS: &str = "nodus_copy_rows";
pub(crate) const METADATA_COPY_EXTENDED: &str = "nodus_copy_extended";
/// The `COPY ... FROM STDIN` statement text, stashed when entering copy-in so
/// the copy handler can resolve the target table, columns, and format.
pub(crate) const METADATA_COPY_STMT: &str = "nodus_copy_stmt";
pub(crate) const METADATA_SESSION_STARTED: &str = "nodus_session_started";

pub(crate) const POSTGRES_TYPEMOD_NONE: i32 = -1;

/// Runs the synchronous executor on the blocking pool so the calling reactor
/// worker is never parked. This is required for correctness: executor write
/// paths route through the async `RaftRouter`, which waits via `blocking_recv`
/// and would panic (and risk worker-pool starvation) if called on a runtime
/// worker thread.
/// Sends the notices the session's statements raised, ahead of the
/// statement's result or error.
pub(crate) async fn send_notices<C>(
    client: &mut C,
    executor: &dyn nodus_executor::Executor,
    session_id: &str,
) -> pgwire::error::PgWireResult<()>
where
    C: futures_util::Sink<pgwire::messages::PgWireBackendMessage> + Unpin,
    pgwire::error::PgWireError: From<C::Error>,
{
    use futures_util::SinkExt;
    for notice in executor.take_notices(session_id) {
        let fields = nodus_executor::error_fields(&notice);
        let field = |wanted: &str| {
            fields
                .iter()
                .find(|(name, _)| *name == wanted)
                .map(|(_, value)| *value)
        };
        let info = wire_format::error_info(
            field("severity").unwrap_or("NOTICE"),
            field("code").unwrap_or("00000"),
            &notice,
        );
        client
            .send(pgwire::messages::PgWireBackendMessage::NoticeResponse(
                info.into(),
            ))
            .await?;
    }
    // Reported settings a statement changed, as PostgreSQL reports them.
    for (name, value) in executor.take_parameter_changes(session_id) {
        client
            .send(pgwire::messages::PgWireBackendMessage::ParameterStatus(
                pgwire::messages::startup::ParameterStatus::new(name, value),
            ))
            .await?;
    }
    // Notifications on the channels the session listens on.
    for (pid, channel, payload) in executor.take_notifications(session_id) {
        client
            .send(
                pgwire::messages::PgWireBackendMessage::NotificationResponse(
                    pgwire::messages::response::NotificationResponse::new(pid, channel, payload),
                ),
            )
            .await?;
    }
    Ok(())
}

pub(crate) async fn execute_off_reactor(
    executor: Arc<dyn nodus_executor::Executor>,
    ctx: nodus_executor::ExecutionContext,
    plan: nodus_executor::LogicalPlan,
) -> anyhow::Result<nodus_executor::QueryOutput> {
    match tokio::task::spawn_blocking(move || executor.execute_logical(&ctx, plan)).await {
        Ok(result) => result,
        Err(join_err) => {
            // `spawn_blocking` is our unwind boundary: a panic inside the
            // executor unwinds into a `JoinError` here rather than aborting the
            // process or tearing down the connection task. Surface the panic
            // payload so the client gets an actionable error instead of an
            // opaque "task failed", and the panic is reported as a normal query
            // failure. (Any `std::sync` lock the panicking statement held is now
            // poison-tolerant — see the parking_lot locks in the catalog and
            // executor — so one panicking query can't brick later ones.)
            let detail = if join_err.is_panic() {
                match join_err.into_panic().downcast::<String>() {
                    Ok(s) => *s,
                    Err(p) => match p.downcast::<&'static str>() {
                        Ok(s) => s.to_string(),
                        Err(_) => "unknown panic".to_string(),
                    },
                }
            } else {
                "execution task cancelled".to_string()
            };
            Err(anyhow::anyhow!("internal error executing query: {detail}"))
        }
    }
}

pub struct NodusQueryHandler {
    /// Fallback session id for tests that instantiate the handler directly.
    pub session_id: String,
    pub session_state: nodus_sql::SessionState,
    pub executor: Arc<dyn nodus_executor::Executor>,
    pub metrics: nodus_monitoring::Metrics,
    pub(crate) registry: Arc<SessionRegistry>,
    pub(crate) query_logging: QueryLogging,
}

/// Query diagnostics shared by pgwire tracing and both admin inspectors.
#[derive(Clone)]
pub struct QueryLogging {
    slow_log: Arc<nodus_monitoring::SlowQueryLog>,
    redact: bool,
}

impl QueryLogging {
    pub fn new(slow_log: Arc<nodus_monitoring::SlowQueryLog>, redact: bool) -> Self {
        Self { slow_log, redact }
    }

    fn observe<'a>(
        &self,
        registry: &SessionRegistry,
        session_id: &str,
        sql: &'a str,
    ) -> std::borrow::Cow<'a, str> {
        let query_text = nodus_sql::query_for_display(sql, self.redact);
        tracing::debug!(sql = %query_text, "Received query");
        registry.set_current_query(session_id, query_text.as_ref());
        query_text
    }

    fn time_query<'a>(
        &'a self,
        registry: &SessionRegistry,
        session_id: &'a str,
        sql: &'a str,
        metrics: &'a nodus_monitoring::Metrics,
    ) -> QueryTimer<'a> {
        QueryTimer {
            start: std::time::Instant::now(),
            sql: self.observe(registry, session_id, sql),
            session_id,
            metrics,
            slow_log: &self.slow_log,
        }
    }
}

impl From<Arc<nodus_monitoring::SlowQueryLog>> for QueryLogging {
    fn from(slow_log: Arc<nodus_monitoring::SlowQueryLog>) -> Self {
        Self::new(slow_log, true)
    }
}

/// Observes query latency on drop, so every `do_query` return path is covered:
/// records into the histogram and, if slow, into the slow-query log.
struct QueryTimer<'a> {
    start: std::time::Instant,
    sql: std::borrow::Cow<'a, str>,
    session_id: &'a str,
    metrics: &'a nodus_monitoring::Metrics,
    slow_log: &'a nodus_monitoring::SlowQueryLog,
}

impl Drop for QueryTimer<'_> {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        self.metrics
            .query_latency_seconds
            .observe(elapsed.as_secs_f64());
        let ms = elapsed.as_millis() as u64;
        if ms >= self.slow_log.threshold_ms() {
            self.slow_log
                .record(self.sql.to_string(), ms, self.session_id.to_string());
            self.metrics.slow_queries_total.inc();
        }
    }
}

pub(crate) struct CurrentQueryGuard<'a> {
    pub(crate) registry: &'a SessionRegistry,
    pub(crate) session_id: &'a str,
}

impl Drop for CurrentQueryGuard<'_> {
    fn drop(&mut self) {
        self.registry.finish_current_query(self.session_id);
    }
}

impl Drop for NodusQueryHandler {
    fn drop(&mut self) {
        if !self.session_id.is_empty() {
            self.registry.deregister(&self.session_id);
        }
    }
}

impl NodusQueryHandler {
    fn execution_context<C: pgwire::api::ClientInfo>(
        &self,
        client: &C,
        session_id: String,
        principal_id: nodus_catalog::PrincipalId,
    ) -> nodus_executor::ExecutionContext {
        let mut ctx = client_meta::execution_context(client, session_id.clone(), principal_id);
        let registry = self.registry.clone();
        ctx.cancellation = Some(Arc::new(move || {
            registry.is_cancelled(&session_id) || registry.is_query_cancelled(&session_id)
        }));
        ctx
    }
}

impl extended_query::NodusExtendedQueryHandler {
    fn execution_context<C: pgwire::api::ClientInfo>(
        &self,
        client: &C,
        session_id: String,
        principal_id: nodus_catalog::PrincipalId,
    ) -> nodus_executor::ExecutionContext {
        let mut ctx = client_meta::execution_context(client, session_id.clone(), principal_id);
        let registry = self.registry.clone();
        ctx.cancellation = Some(Arc::new(move || {
            registry.is_cancelled(&session_id) || registry.is_query_cancelled(&session_id)
        }));
        ctx
    }
}
