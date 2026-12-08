//! Sending the client's messages to the server and forwarding the server's
//! replies: the statement timeout, restoring the client's startup settings
//! after a RESET, and following DEALLOCATE ALL and DISCARD ALL in the reply.

use crate::errors::Error;
use crate::identity::unreadable_session;
use crate::pool::BanReason;
use bytes::BytesMut;
use log::{debug, warn};
use std::collections::HashSet;
use std::time::Instant;

use crate::config::Address;
use crate::messages::*;
use crate::mirrors;
use crate::plugins::diagnostics::withhold_server_text;
use crate::plugins::UNSUPPORTED;
use crate::pool::ConnectionPool;
use crate::server::Server;
use crate::startup_settings;
use crate::stats::ClientStats;
use crate::trace_context;

use super::{command_complete_tag, Client};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Sends the server `message`, or the buffered batch if there is none,
    /// and forwards the server's replies to the client. `shadowed` is the
    /// read it is, if the shadow shards read it too.
    pub(super) async fn send_and_receive_loop(
        &mut self,
        message: Option<&BytesMut>,
        server: &mut Server,
        address: &Address,
        pool: &ConnectionPool,
        client_stats: &ClientStats,
        mut shadowed: Option<mirrors::Read>,
    ) -> Result<(), Error> {
        debug!("Sending to server");
        self.sending_statements(server);
        server.take_settings_set();
        server.take_settings_reset();

        self.send_server_message(server, message.unwrap_or(&self.buffer), address, pool)
            .await?;

        let query_start = Instant::now();
        // The reply can arrive in several chunks: `Server::recv` returns early
        // once it has buffered 8196 bytes of rows or COPY data.
        loop {
            let response = self
                .receive_server_message(server, address, pool, client_stats)
                .await?;
            if let Some(read) = shadowed.as_mut() {
                read.replied(&response, server.last_reply().0, query_start.elapsed());
            }
            let response = self.rewrite_response(response, server, pool).await?;
            // This must follow `rewrite_response`, which removes the replies to
            // Describes pgcat added.
            self.observe_deallocate_in_reply(
                &response,
                server.last_reply_deallocated_all(),
                !server.is_data_available(),
            );
            let response = self.splice_held_replies(response, server)?;
            let mut response = self.finish_batch(response, server).await?;

            if !server.is_data_available() {
                let sent = message.unwrap_or(&self.buffer);
                let set = server.take_settings_set();
                // After a SET that may have changed the client's startup
                // settings, pgcat no longer knows the server's values, so they
                // are set again at the next checkout.
                if set
                    && (self.prepared_changes_settings
                        || startup_settings::may_change(sent, &self.startup_settings.other))
                {
                    server.forget_startup_settings();
                }
                // After RESET, RESET ALL, DISCARD ALL or SET ... TO DEFAULT,
                // the client's startup settings are set again too, once the
                // server is out of any transaction.
                let binds_default = std::mem::take(&mut self.binds_default);
                let reset = server.take_settings_reset()
                    || (set && (binds_default || startup_settings::says_default(sent)));
                self.restore_pending |= reset;
                if self.restore_pending {
                    response = self
                        .restore_startup_settings(response, server, pool)
                        .await?;
                }
            }

            match write_all_flush(&mut self.write, &response).await {
                Ok(_) => (),
                Err(err) => {
                    // The client is gone in the middle of the server's
                    // reply, so the server is closed.
                    server.mark_bad(err.to_string().as_str());
                    return Err(err);
                }
            };

            if !server.is_data_available() {
                break;
            }
        }

        client_stats.query();
        server.stats().query(
            Instant::now().duration_since(query_start).as_millis() as u64,
            self.server_parameters.get_application_name(),
        );

        if let Some(read) = shadowed {
            read.answered(message.unwrap_or(&self.buffer));
        }

        Ok(())
    }

    /// Sets the client's startup settings again after its statements returned
    /// settings to the server connection's defaults (RESET, RESET ALL,
    /// DISCARD ALL, SET ... TO DEFAULT). On Postgres, those return to the
    /// values the client gave at startup, but pgcat's server connection was
    /// started with other values. They are set once the batch's `response`
    /// ends with the server idle, outside any transaction, so nothing runs
    /// inside one, and the ParameterStatus messages they produce go before
    /// the ReadyForQuery. If the server refuses one (a value it no longer
    /// accepts, or a cancel), that one keeps the server's default, a warning
    /// is logged, and the session goes on.
    async fn restore_startup_settings(
        &mut self,
        mut response: BytesMut,
        server: &mut Server,
        pool: &ConnectionPool,
    ) -> Result<BytesMut, Error> {
        let idle = response.len() >= 6 && response[response.len() - 6..] == *b"Z\0\0\0\x05I";
        if !idle {
            // Not idle yet: in a transaction, the settings are set at the
            // next idle point; in COPY or after a Flush, at the batch's end.
            return Ok(response);
        }
        self.restore_pending = false;
        if server.in_copy_mode() || server.is_bad() || server.in_transaction() {
            return Ok(response);
        }
        let defaults = self
            .startup_settings
            .defaults(pool.settings.sync_application_name, server.server_major());
        let Some(query) = startup_settings::restore_query(&defaults) else {
            return Ok(response);
        };
        let (mut statuses, error) = server
            .run_for_client(&query, &mut self.server_parameters)
            .await?;
        if error.is_some() {
            // The server refused one, for example a value it no longer
            // accepts. The settings are then set one at a time, and the
            // refused one keeps the server's default.
            server.forget_startup_settings();
            for setting in &defaults {
                let one = startup_settings::restore_query(std::slice::from_ref(setting))
                    .unwrap_or_default();
                let (one_statuses, error) = server
                    .run_for_client(&one, &mut self.server_parameters)
                    .await?;
                statuses.extend_from_slice(&one_statuses);
                if let Some(error) = error {
                    let error = PgErrorMsg::parse(&error[5..])?;
                    warn!(
                        "Client {:?}: startup setting \"{}\" not set again after a RESET ({}: {})",
                        self.addr, setting.0, error.code, error.message
                    );
                }
            }
        }
        let ready_for_query = response.split_off(response.len() - 6);
        response.extend_from_slice(&statuses);
        response.extend_from_slice(&ready_for_query);
        Ok(response)
    }

    /// Sends `message` to the server. If sending fails, the server is banned.
    pub(super) async fn send_server_message(
        &self,
        server: &mut Server,
        message: &BytesMut,
        address: &Address,
        pool: &ConnectionPool,
    ) -> Result<(), Error> {
        self.write.forwarded();
        match server.send(message).await {
            Ok(_) => Ok(()),
            Err(err) => {
                pool.ban(address, BanReason::MessageSendFailed, Some(&self.stats));
                Err(err)
            }
        }
    }

    /// Clears the client's named prepared statements when the server
    /// completed `DEALLOCATE ALL` or `DISCARD ALL`, keeping the unnamed
    /// statement (`""`) and any statements parsed after that command in the
    /// same pipelined batch. `message` is a chunk of the reply, `reset` says
    /// the server saw such a command, and `reply_done` that the chunk ends the
    /// reply.
    pub(super) fn observe_deallocate_in_reply(
        &mut self,
        message: &[u8],
        reset: bool,
        reply_done: bool,
    ) {
        if self.batch_parses.is_empty() {
            if reset {
                self.statements.clear_named();
                self.local_statements.retain(|name, _| name.is_empty());
            }
            return;
        }

        let mut offset = 0;
        while offset + 5 <= message.len() {
            let code = message[offset];
            let len = i32::from_be_bytes([
                message[offset + 1],
                message[offset + 2],
                message[offset + 3],
                message[offset + 4],
            ]);
            if len < 4 {
                break;
            }
            let end = offset + 1 + len as usize;
            if end > message.len() {
                break;
            }
            match code {
                b'1' | b'2' | b'3' | b'T' | b'n' | b'C' | b'I' | b's' if !self.batch_errored => {
                    self.batch_answered += 1;
                    if code == b'C' {
                        if let Some(tag) = command_complete_tag(&message[offset..end]) {
                            if tag == "DEALLOCATE ALL" || tag == "DISCARD ALL" {
                                self.batch_deallocated_at = Some(self.batch_answered);
                            }
                        }
                    }
                }
                b'E' => self.batch_errored = true,
                _ => (),
            }
            offset = end;
        }

        if reply_done {
            if let Some(reset_at) = self.batch_deallocated_at.take() {
                let mut keep: HashSet<String> = self
                    .batch_parses
                    .iter()
                    .filter(|(pos, _, sent_to_server)| {
                        let after_reset = if *sent_to_server {
                            *pos > reset_at
                        } else {
                            *pos >= reset_at
                        };
                        after_reset && *pos <= self.batch_answered
                    })
                    .map(|(_, name, _)| name.clone())
                    .collect();
                keep.insert(String::new());
                self.statements.clear_except(&keep);
                self.local_statements.retain(|name, _| keep.contains(name));
            }
            self.batch_parses.clear();
            self.batch_answered = 0;
            self.batch_errored = false;
        }
    }

    /// Reads the next chunk of the server's reply, with the server's text
    /// withheld if the pool asks for it. If the pool's statement timeout
    /// passes first, the server is closed and banned, and the queries running
    /// for the client are cancelled.
    pub(super) async fn receive_server_message(
        &mut self,
        server: &mut Server,
        address: &Address,
        pool: &ConnectionPool,
        client_stats: &ClientStats,
    ) -> Result<BytesMut, Error> {
        let statement_timeout_duration = match pool.settings.user.statement_timeout {
            0 => tokio::time::Duration::MAX,
            timeout => tokio::time::Duration::from_millis(timeout),
        };

        match tokio::time::timeout(
            statement_timeout_duration,
            server.recv(Some(&mut self.server_parameters)),
        )
        .await
        {
            Ok(result) => match result {
                Ok(mut message) => {
                    if self.withhold_server_text {
                        withhold_server_text(&mut message);
                    }

                    // The server says its session now reads strings
                    // differently (for example, a function changed
                    // standard_conforming_strings), so the tenant guard can't
                    // check what the client sends next.
                    if pool.settings.tenant_guard.is_some() {
                        if let Some(error) = unreadable_session(&self.server_parameters) {
                            server.mark_bad("the session can't be read by the tenant guard");
                            error_response_terminal(
                                &mut self.write,
                                &with_sqlstate(UNSUPPORTED, &error),
                            )
                            .await?;
                            return Err(Error::ClientError(error));
                        }
                    }

                    let (error, ready_for_query) = server.last_reply();
                    if let Some(bound) = self.bound_since_reload.as_mut() {
                        bound.answered(error, ready_for_query.is_some());
                    }
                    if let Some(observer) = self.observer.as_deref_mut() {
                        observer.server_replied(error, ready_for_query);
                    }
                    trace_context::server_replied(
                        &mut self.traces,
                        &message,
                        error,
                        ready_for_query,
                        address,
                    );
                    Ok(message)
                }
                Err(err) => {
                    trace_context::server_failed(&mut self.traces, address, "server_connection");
                    pool.ban(address, BanReason::MessageReceiveFailed, Some(client_stats));
                    fatal_response(
                        &mut self.write,
                        SERVER_CONNECTION_LOST,
                        &format!("error receiving data from server: {:?}", err),
                    )
                    .await?;
                    Err(err)
                }
            },
            Err(_) => {
                server.mark_bad(
                    format!(
                        "Statement timeout while talking to {:?} with user {}",
                        address, pool.settings.user.username
                    )
                    .as_str(),
                );
                trace_context::server_failed(&mut self.traces, address, "statement_timeout");
                pool.ban(address, BanReason::StatementTimeout, Some(client_stats));
                let _ = self.cancel_claimed().await;
                Err(Error::StatementTimeout)
            }
        }
    }
}
