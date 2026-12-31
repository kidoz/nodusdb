//! The simple-query protocol handler: executes a `Query` message end-to-end,
//! streaming RowDescription/DataRow/CommandComplete and handling COPY, SET,
//! transaction control, and metadata introspection.

use std::fmt::Debug;

use async_trait::async_trait;
use futures_util::{Sink, SinkExt, StreamExt, stream};
use pgwire::api::query::SimpleQueryHandler;
use pgwire::api::results::{FieldFormat, QueryResponse, Response, Tag};
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, PgWireConnectionState};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::response::{CommandComplete, EmptyQueryResponse, ReadyForQuery};
use tracing::error;

use crate::client_meta::*;
use crate::encoding::*;
use crate::streaming::{join_producer, start_row_stream};
use crate::wire_format::*;
use crate::{CurrentQueryGuard, NodusQueryHandler, execute_off_reactor};
use crate::{METADATA_COPY_EXTENDED, METADATA_COPY_ROWS, METADATA_COPY_STMT};

#[async_trait]
impl SimpleQueryHandler for NodusQueryHandler {
    async fn on_query<C>(
        &self,
        client: &mut C,
        query: pgwire::messages::simplequery::Query,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        client.set_state(PgWireConnectionState::QueryInProgress);
        let query_string = query.query;
        if query_string.trim().is_empty() || query_string.trim() == ";" {
            client
                .feed(PgWireBackendMessage::EmptyQueryResponse(
                    EmptyQueryResponse::new(),
                ))
                .await?;
        } else if is_copy_from_stdin(&query_string) {
            ensure_transaction_usable(client)?;
            let session_id = session_id_from_client(client);
            self.query_logging
                .observe(&self.registry, &session_id, &query_string);
            client.metadata_mut().extend([
                (METADATA_COPY_ROWS.to_owned(), "0".to_owned()),
                (METADATA_COPY_EXTENDED.to_owned(), "0".to_owned()),
                (METADATA_COPY_STMT.to_owned(), query_string.clone()),
            ]);
            client
                .send(PgWireBackendMessage::CopyInResponse(
                    pgwire::messages::copy::CopyInResponse::new(
                        copy_format_code(&query_string),
                        copy_column_count(&query_string),
                        vec![
                            copy_format_code(&query_string) as i16;
                            copy_column_count(&query_string) as usize
                        ],
                    ),
                ))
                .await?;
            client.flush().await?;
            client.set_state(PgWireConnectionState::CopyInProgress(false));
            return Ok(());
        } else if is_copy_to_stdout(&query_string) {
            self.metrics.queries_total.inc();
            let result = crate::copy_out::stream_copy_out(
                client,
                self.executor.clone(),
                &self.registry,
                &query_string,
                &self.metrics,
                &self.query_logging,
            )
            .await;
            if result.is_err() {
                self.metrics.query_errors_total.inc();
                mark_error_status(client);
            }
            result?;
        } else if self.try_stream_select(client, &query_string).await? {
            // A single-statement SELECT was streamed straight to the socket.
        } else {
            let resp = self.do_query(client, &query_string).await?;
            for r in resp {
                match r {
                    Response::EmptyQuery => {
                        client
                            .feed(PgWireBackendMessage::EmptyQueryResponse(
                                EmptyQueryResponse::new(),
                            ))
                            .await?;
                    }
                    Response::Query(mut results) => {
                        let row_desc = row_description(&results.row_schema());
                        client
                            .send(PgWireBackendMessage::RowDescription(row_desc))
                            .await?;
                        let command_tag = results.command_tag().to_owned();
                        let mut rows = 0;
                        let data_rows = results.data_rows();
                        while let Some(row) = data_rows.next().await {
                            rows += 1;
                            client.feed(PgWireBackendMessage::DataRow(row?)).await?;
                        }
                        client
                            .send(PgWireBackendMessage::CommandComplete(
                                Tag::new(&command_tag).with_rows(rows).into(),
                            ))
                            .await?;
                    }
                    Response::Execution(tag)
                    | Response::TransactionStart(tag)
                    | Response::TransactionEnd(tag) => {
                        let command: CommandComplete = tag.into();
                        client
                            .send(PgWireBackendMessage::CommandComplete(command))
                            .await?;
                    }
                    Response::Error(e) => {
                        mark_error_status(client);
                        client
                            .send(PgWireBackendMessage::ErrorResponse((*e).into()))
                            .await?;
                    }
                    Response::CopyIn(_) | Response::CopyOut(_) | Response::CopyBoth(_) => {
                        return Err(user_error(
                            "ERROR",
                            "0A000",
                            "COPY response is only supported by COPY statements",
                        ));
                    }
                }
            }
        }

        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                tx_status_from_client(client),
            )))
            .await?;
        client.flush().await?;
        client.set_state(PgWireConnectionState::ReadyForQuery);
        Ok(())
    }

    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.metrics.queries_total.inc();

        let session_id = {
            let id = session_id_from_client(client);
            if id.is_empty() {
                self.session_id.clone()
            } else {
                id
            }
        };

        // Honor administrative termination and PostgreSQL cancel requests.
        if self.registry.is_cancelled(&session_id) {
            self.metrics.query_errors_total.inc();
            return Err(user_error(
                "ERROR",
                "57P01",
                "session terminated by administrator",
            ));
        }
        if self.registry.is_query_cancelled(&session_id) {
            self.metrics.query_errors_total.inc();
            return Err(user_error(
                "ERROR",
                "57014",
                "canceling statement due to user request",
            ));
        }
        let _current_query = CurrentQueryGuard {
            registry: &self.registry,
            session_id: &session_id,
        };

        // OpenTelemetry span covering the statement (no-op unless OTLP is on).
        let _otel_span = nodus_telemetry::start_span("pgwire.simple_query");

        // Times the whole statement regardless of which branch returns.
        let _timer =
            self.query_logging
                .time_query(&self.registry, &session_id, query, &self.metrics);

        // The authenticated principal was stashed in connection metadata by the
        // startup handler; carry it into the execution context for authorization.
        let principal_id = principal_id_from_client(client);

        let ctx = self.execution_context(client, session_id.clone(), principal_id);

        let query_str = query;
        ensure_session_started(client, self.executor.as_ref())?;
        // Parse SQL and translate every statement in a simple-query batch.
        // Drivers such as Npgsql issue startup metadata batches and expect one
        // protocol result for each statement before ReadyForQuery.
        let statements = match nodus_sql::parse_sql(query_str) {
            Ok(stmts) if !stmts.is_empty() => stmts,
            Ok(_) => return Ok(vec![Response::Execution(Tag::new("OK"))]),
            Err(e) => {
                error!("Failed to parse SQL");
                self.metrics.query_errors_total.inc();
                let err = ErrorInfo::new(
                    "ERROR".to_owned(),
                    "42601".to_owned(),
                    format!("Syntax error: {}", e),
                );
                return Err(PgWireError::UserError(Box::new(err)));
            }
        };

        // A multi-statement simple query is one implicit transaction block in
        // PostgreSQL: its writes go through together when the last statement
        // has run, and are rolled back when any statement fails. A lone
        // statement keeps its own implicit transaction.
        let batch = statements.len() > 1;
        let mut responses = Vec::new();
        let mut failed = false;
        let block_open = batch;
        if batch {
            let plan = nodus_executor::LogicalPlan::BatchBegin;
            if let Err(e) = execute_off_reactor(self.executor.clone(), ctx.clone(), plan).await {
                let err_str = e.to_string();
                let code = sqlstate_for_execution_error(&err_str);
                responses.push(Response::Error(Box::new(error_info(
                    "ERROR", code, &err_str,
                ))));
                return Ok(responses);
            }
        }
        for stmt in statements {
            let plan =
                match plan_off_reactor(move || nodus_executor::plan_statement(&stmt, &[])).await {
                    Ok(plan) => plan,
                    Err(e) => {
                        error!("Failed to plan SQL");
                        self.metrics.query_errors_total.inc();
                        // A batch stops at its first failure, after the
                        // statements before it report, as PostgreSQL's does.
                        let message = e.to_string();
                        let code = match sqlstate_for_execution_error(&message) {
                            "XX000" => "0A000",
                            code => code,
                        };
                        responses.push(Response::Error(Box::new(error_info(
                            "ERROR", code, &message,
                        ))));
                        failed = true;
                        break;
                    }
                };

            let plan = transaction_plan(client, plan)?;
            let executed_plan = plan.clone();
            let result = execute_off_reactor(self.executor.clone(), ctx.clone(), plan).await;
            crate::send_notices(client, self.executor.as_ref(), &session_id).await?;
            let out = match result {
                Ok(out) => out,
                Err(e) => {
                    let err_str = e.to_string();
                    let code = sqlstate_for_execution_error(&err_str);
                    let err = error_info("ERROR", code, &err_str);
                    mark_execution_failed(client, &executed_plan);
                    responses.push(Response::Error(Box::new(err)));
                    failed = true;
                    break;
                }
            };

            if self.registry.is_query_cancelled(&session_id) {
                self.metrics.query_errors_total.inc();
                mark_error_status(client);
                responses.push(Response::Error(Box::new(error_info(
                    "ERROR",
                    "57014",
                    "canceling statement due to user request",
                ))));
                failed = true;
                break;
            }

            // A statement that ends the block (`COMMIT`, `ROLLBACK`) leaves
            // the batch's later statements in a fresh one, as PostgreSQL
            // wraps each run of them.
            if batch
                && matches!(
                    executed_plan,
                    nodus_executor::LogicalPlan::Commit | nodus_executor::LogicalPlan::Rollback
                )
            {
                let plan = nodus_executor::LogicalPlan::BatchBegin;
                let _ = execute_off_reactor(self.executor.clone(), ctx.clone(), plan).await;
            }

            // No projected columns => a command tag (CREATE TABLE, INSERT, BEGIN...).
            apply_plan_tx_status(client, &executed_plan);
            if out.columns.is_empty() {
                let tag = command_tag_from_output_tag(&out.tag);
                responses.push(Response::Execution(tag));
                continue;
            }

            // Otherwise a row set: build field descriptors and encode each row.
            let field_info =
                field_info_for_output(&out.columns, &out.types, |_, _| FieldFormat::Text);
            let mut data_rows = Vec::new();
            for row in &out.rows {
                data_rows.push(
                    encode_row(&row.values, field_info.clone()).map_err(PgWireError::IoError),
                );
            }
            let mut response = QueryResponse::new(field_info, stream::iter(data_rows));
            response.set_command_tag(&row_response_command(&out.tag));
            responses.push(Response::Query(response));
        }
        if block_open {
            let plan = nodus_executor::LogicalPlan::BatchEnd { commit: !failed };
            let ended = execute_off_reactor(self.executor.clone(), ctx.clone(), plan).await;
            // A commit a deferred constraint refuses fails after the
            // statements before it reported — but the last one's result is
            // held back until the block commits, as PostgreSQL holds it, so
            // only the error goes out for it.
            if let Err(e) = ended
                && !failed
            {
                self.metrics.query_errors_total.inc();
                responses.pop();
                let err_str = e.to_string();
                let code = sqlstate_for_execution_error(&err_str);
                responses.push(Response::Error(Box::new(error_info(
                    "ERROR", code, &err_str,
                ))));
            }
        }
        Ok(responses)
    }
}

impl NodusQueryHandler {
    /// Streams a single-statement `SELECT` straight to the socket: the executor
    /// produces rows on the blocking pool into a bounded channel, and this task
    /// writes each `DataRow` as it arrives, so neither side holds the whole result
    /// (a slow client back-pressures the scan). Returns `Ok(true)` when it handled
    /// the query; `Ok(false)` for anything else (multi-statement batches, parse or
    /// plan failures, non-`SELECT` statements), which the caller routes to the
    /// buffered path.
    async fn try_stream_select<C>(&self, client: &mut C, query: &str) -> PgWireResult<bool>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // Stream only a lone SELECT; batches and other statements keep the
        // existing path (which echoes ParameterStatus, drives tx state, etc.).
        let plan = match nodus_sql::parse_sql(query) {
            Ok(mut stmts) if stmts.len() == 1 => {
                let Some(stmt) = stmts.pop() else {
                    return Ok(false);
                };
                match plan_off_reactor(move || nodus_executor::plan_statement(&stmt, &[])).await {
                    Ok(plan @ nodus_executor::LogicalPlan::Select { .. }) => plan,
                    _ => return Ok(false),
                }
            }
            _ => return Ok(false),
        };

        let plan = transaction_plan(client, plan)?;

        self.metrics.queries_total.inc();
        let session_id = {
            let id = session_id_from_client(client);
            if id.is_empty() {
                self.session_id.clone()
            } else {
                id
            }
        };

        if self.registry.is_cancelled(&session_id) {
            self.metrics.query_errors_total.inc();
            return Err(user_error(
                "ERROR",
                "57P01",
                "session terminated by administrator",
            ));
        }
        if self.registry.is_query_cancelled(&session_id) {
            self.metrics.query_errors_total.inc();
            return Err(user_error(
                "ERROR",
                "57014",
                "canceling statement due to user request",
            ));
        }
        let _current_query = CurrentQueryGuard {
            registry: &self.registry,
            session_id: &session_id,
        };
        let _otel_span = nodus_telemetry::start_span("pgwire.simple_query");
        let _timer =
            self.query_logging
                .time_query(&self.registry, &session_id, query, &self.metrics);

        ensure_session_started(client, self.executor.as_ref())?;

        let principal_id = principal_id_from_client(client);
        let ctx = self.execution_context(client, session_id.clone(), principal_id);

        // Producer: the (blocking) executor streams rows into the bounded channel.
        // The simple-query protocol always uses text format.
        let crate::streaming::RowStream {
            schema_rx,
            mut row_rx,
            producer,
        } = start_row_stream(
            self.executor.clone(),
            ctx,
            plan,
            pgwire::api::portal::Format::UnifiedText,
        )
        .await;

        let to_exec_error = |e: anyhow::Error, this: &Self| -> PgWireError {
            this.metrics.query_errors_total.inc();
            let msg = e.to_string();
            let code = sqlstate_for_execution_error(&msg);
            PgWireError::UserError(Box::new(error_info("ERROR", code, &msg)))
        };

        // Wait for the schema (sent before the first row) — or an early failure.
        let field_info = match schema_rx.await {
            Ok(field_info) => field_info,
            Err(_) => {
                // No schema arrived: the producer finished early (an error, since a
                // SELECT always has a schema).
                let result = join_producer(producer).await?;
                return match result {
                    Ok(_) => Ok(true),
                    Err(e) => {
                        mark_error_status(client);
                        Err(to_exec_error(e, self))
                    }
                };
            }
        };

        client
            .send(PgWireBackendMessage::RowDescription(row_description(
                &field_info,
            )))
            .await?;

        let mut count = 0usize;
        while let Some(data_row) = row_rx.recv().await {
            client.feed(PgWireBackendMessage::DataRow(data_row)).await?;
            count += 1;
            // Honor cancel/terminate mid-stream. Dropping the receiver makes the
            // producer's next send fail, stopping the scan.
            if count.is_multiple_of(1024)
                && (self.registry.is_query_cancelled(&session_id)
                    || self.registry.is_cancelled(&session_id))
            {
                drop(row_rx);
                let _ = producer.await;
                self.metrics.query_errors_total.inc();
                mark_error_status(client);
                return Err(user_error(
                    "ERROR",
                    "57014",
                    "canceling statement due to user request",
                ));
            }
        }

        match join_producer(producer).await? {
            Ok(_tag) => {
                client
                    .send(PgWireBackendMessage::CommandComplete(
                        Tag::new("SELECT").with_rows(count).into(),
                    ))
                    .await?;
                Ok(true)
            }
            Err(e) => {
                // Rows may already have been sent; an ErrorResponse after them is
                // valid and the established behavior for a mid-result failure.
                mark_error_status(client);
                Err(to_exec_error(e, self))
            }
        }
    }
}

/// Runs `plan_statement` on the blocking pool so CPU-heavy constant folding or
/// planning cannot stall the async connection task. Panics inside planning are
/// caught at the `spawn_blocking` boundary and surfaced as internal errors.
pub(crate) async fn plan_off_reactor<F>(plan_fn: F) -> anyhow::Result<nodus_executor::LogicalPlan>
where
    F: FnOnce() -> anyhow::Result<nodus_executor::LogicalPlan> + Send + 'static,
{
    match tokio::task::spawn_blocking(plan_fn).await {
        Ok(result) => result,
        Err(join_err) => {
            let detail = if join_err.is_panic() {
                match join_err.into_panic().downcast::<String>() {
                    Ok(s) => *s,
                    Err(p) => match p.downcast::<&'static str>() {
                        Ok(s) => s.to_string(),
                        Err(_) => "unknown panic".to_string(),
                    },
                }
            } else {
                "planning task cancelled".to_string()
            };
            Err(anyhow::anyhow!("internal error planning query: {detail}"))
        }
    }
}

#[cfg(test)]
mod availability_fix_tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn plan_off_reactor_plans_and_maps_errors_and_panics() {
        let stmts = nodus_sql::parse_sql("select 1").unwrap();
        let stmt = stmts[0].clone();
        let plan = plan_off_reactor(move || nodus_executor::plan_statement(&stmt, &[]))
            .await
            .unwrap();
        assert!(matches!(
            plan,
            nodus_executor::LogicalPlan::Select { .. }
                | nodus_executor::LogicalPlan::SelectLiteral { .. }
        ));

        let bad = nodus_sql::parse_sql("select from").unwrap_err();
        assert!(
            plan_off_reactor(move || Err(anyhow::anyhow!(bad.to_string())))
                .await
                .is_err()
        );

        let join_panic = plan_off_reactor(|| panic!("planner boom"))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            join_panic.contains("internal error planning query"),
            "{join_panic}"
        );
        assert!(join_panic.contains("planner boom"), "{join_panic}");
    }
}
