//! Refusing what the client sends: rejecting a batch or a Query with an
//! error, failing the client's transaction to match, and ending the session
//! when it can't go on.

use crate::errors::Error;
use log::error;

use crate::messages::*;
use crate::plugins::{PROTOCOL_VIOLATION, UNSUPPORTED};
use crate::pool::ConnectionPool;
use crate::query_router::QueryRouter;
use crate::server::Server;
use crate::trace_context;

use super::{Client, CALL_NO_SHARD, CALL_ON_SHARDS, CALL_UNCHECKED};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Drops the buffered batch and sends the client `error`. As Postgres does
    /// after an error, at a Flush the error is sent at once and everything
    /// until the next Sync is ignored; at a Sync, the error is followed by
    /// ReadyForQuery.
    pub(super) async fn reject_batch(
        &mut self,
        error: &str,
        sync: bool,
        server: Option<&mut Server>,
    ) -> Result<(), Error> {
        trace_context::batch_refused(&mut self.traces, error, &self.pool_name, &self.username);
        self.reset_buffered_state();
        let status = self.fail_transaction(server).await?;

        if sync {
            error_response_with_status(&mut self.write, error, status).await
        } else {
            self.discard_until_sync = true;
            error_response_terminal(&mut self.write, error).await
        }
    }

    /// Ends the session at a statement pgcat refuses before it runs: its trace
    /// spans end as refused, and the client gets `error` and nothing more. A
    /// server the client holds, which the caller has marked bad, is closed
    /// with the session, and so is a COPY it was reading data for.
    pub(super) async fn end_session_refused(&mut self, error: &str) -> Result<(), Error> {
        trace_context::server_detached(&mut self.traces);
        trace_context::refused(&mut self.traces, error, &self.pool_name, &self.username);
        error_response_terminal(&mut self.write, error).await
    }

    /// Answers a simple Query that pgcat refused. Extended-protocol messages
    /// the client sent before it, waiting for their Sync, are not refused:
    /// they run at that Sync.
    pub(super) async fn refuse_query(
        &mut self,
        error: &str,
        server: Option<&mut Server>,
    ) -> Result<(), Error> {
        trace_context::query_refused(&mut self.traces, error, &self.pool_name, &self.username);
        let status = self.fail_transaction(server).await?;
        error_response_with_status(&mut self.write, error, status).await
    }

    /// Why the client's FunctionCall can't run, if it can't. pgcat can't see
    /// what the function does, so the call is refused in a transaction pgcat
    /// keeps on several shards, and where plugins or the tenant guard would
    /// have to check it. Without a chosen shard, pgcat can't tell where it
    /// goes either. `server` is the server the client holds, if any, which is
    /// on its shard.
    pub(super) fn refuses_function_call(
        &self,
        query_router: &QueryRouter,
        pool: &ConnectionPool,
        server: Option<&Server>,
    ) -> Option<String> {
        let why = if self.distributed.is_some() {
            CALL_ON_SHARDS
        } else if query_router.plugins_enabled() || pool.settings.tenant_guard.is_some() {
            CALL_UNCHECKED
        } else if server.is_none()
            && pool.shards() > 1
            && query_router.shard().is_none()
            && !matches!(
                pool.settings.default_shard,
                crate::config::DefaultShard::Shard(_)
            )
        {
            CALL_NO_SHARD
        } else {
            return None;
        };
        Some(with_sqlstate(UNSUPPORTED, why))
    }

    /// Ends the session at a message type no client sends after startup, as
    /// Postgres does: the message can't be answered, and the client would
    /// wait forever. The `server` held, which didn't see the message, is
    /// closed.
    pub(super) async fn unknown_message(
        &mut self,
        code: u8,
        server: Option<&mut Server>,
    ) -> Result<(), Error> {
        error!("Unexpected code: {}", code as char);
        if let Some(server) = server {
            server.mark_bad("its client sent an unknown message");
        }
        let error = format!("invalid frontend message type {}", code);
        fatal_response(&mut self.write, PROTOCOL_VIOLATION, &error).await?;
        Err(Error::ProtocolSyncError(error))
    }

    /// After a refused statement, fails the client's transaction on the
    /// server, if it is in one, so the client can't commit the rest of it. A
    /// transaction pgcat opened (at a Flush, for example) is rolled back
    /// instead, because the client never began it. Returns the transaction
    /// status for the client's ReadyForQuery.
    pub(super) async fn fail_transaction(
        &mut self,
        server: Option<&mut Server>,
    ) -> Result<u8, Error> {
        let server = match server {
            Some(server) => server,
            None => return Ok(b'I'),
        };
        if self.implicit_transaction {
            self.abandon_implicit_transaction(server).await?;
        } else {
            server.fail_transaction().await?;
        }
        Ok(server.transaction_status())
    }
}
