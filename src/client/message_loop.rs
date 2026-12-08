//! The main loop of a client session: reading the client's messages,
//! checking out a server when a message needs one, and serving the client on
//! it until the server can be released. Also pgcat's own commands, such as
//! SET SHARD.

use crate::errors::{ClientIdentifier, Error};
use crate::identity::Identity;
use bytes::{BufMut, BytesMut};
use log::{debug, error, trace};

use crate::admin::handle_admin;
use crate::config::{get_config, Role};
use crate::distributed::Control;
use crate::messages::*;
use crate::plugins::UNSUPPORTED;
use crate::pool::{get_pool, pools_generation, ConnectionPool, NOWHERE};
use crate::query_router::{Command, QueryRouter, Route};
use crate::sql_observer::Gap;
use crate::trace_context;

use super::identity::span_caller;
use super::{
    held_settings, idle_in_transaction, Client, FreshPortals, ABORTED, IDLE_IN_TRANSACTION,
    IN_FAILED_TRANSACTION, NOT_ON_EVERY_SHARD, NO_SHARD, READY_FOR_QUERY_SIZE, SYNC_BYTES,
};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Serves a connected, authenticated client until the session ends. If it
    /// ends because of the pool's statement timeout, the client is sent a
    /// final ErrorResponse saying so.
    pub async fn handle(&mut self) -> Result<(), Error> {
        let result = self.handle_client().await;
        if matches!(result, Err(Error::StatementTimeout)) {
            let _ = error_response_terminal(&mut self.write, "pool statement timeout").await;
        }
        result
    }

    /// The main loop: reads each message of the client and acts on it, checking
    /// a server out of the pool when a message needs one.
    async fn handle_client(&mut self) -> Result<(), Error> {
        // A connection that sent a CancelRequest only cancels, then closes.
        if self.cancel_mode {
            trace!("Sending CancelRequest");
            return self.cancel_claimed().await;
        }

        // The query router decides where each query goes: the primary or a
        // replica, and which shard.
        let mut query_router = QueryRouter::new();

        self.stats.register(self.stats.clone());

        let client_identifier = ClientIdentifier::new(
            self.server_parameters.get_application_name(),
            &self.username,
            &self.pool_name,
        );

        // The pool as of now. It is looked up again when a reload changes the
        // pools (`pools_generation`), so queries use the latest config.
        let mut pool_generation = pools_generation();
        let mut pool = if self.admin {
            // Admin clients do not use pools.
            ConnectionPool::default()
        } else {
            self.get_pool().await?
        };

        query_router.update_pool_settings(&pool.settings);
        self.withhold_server_text = query_router.withholds_server_text();
        query_router.set_default_role();

        // Each turn reads one message while the client holds no server. A
        // message that needs a server checks one out, and the inner loop
        // further down serves the client on it until the server is released.
        loop {
            trace!(
                "Client idle, waiting for message, transaction mode: {}",
                self.transaction_mode
            );
            // Portals end with their transaction, and no transaction is open
            // here.
            self.bound_since_reload = None;

            // The message is read before a server is checked out, so pgcat's
            // own commands, such as SET SHARDING KEY TO '1', need no server.
            //
            // `read_message` isn't cancel-safe, so the same future is polled
            // until it completes. The other branches of the select only set
            // the drain time or end the session.
            let mut message = {
                let read = read_message(&mut self.read);
                tokio::pin!(read);
                loop {
                    tokio::select! {
                        // Admin clients ignore shutdown.
                        _ = self.shutdown.recv(), if !self.admin && self.drain_at.is_none() => {
                            let spread = get_config().general.shutdown_drain_spread;
                            let delay = rand::random_range(0..=spread);
                            self.drain_at = Some(
                                tokio::time::Instant::now()
                                    + tokio::time::Duration::from_millis(delay),
                            );
                        },
                        // The servers of a transaction pgcat keeps on several
                        // shards are held no longer than the client may idle
                        // in a transaction. The session then ends, as a
                        // Postgres session does at
                        // idle_in_transaction_session_timeout, because a
                        // message the client may be sending can't be read.
                        _ = tokio::time::sleep(idle_in_transaction()),
                            if self.distributed.is_some() =>
                        {
                            fatal_response(
                                &mut self.write,
                                IDLE_IN_TRANSACTION,
                                "idle transaction timeout"
                            ).await?;

                            self.stats.disconnect();
                            return Ok(());
                        },
                        // The drain time. `select!` builds the future of a
                        // disabled branch too, hence the fallback instant. A
                        // transaction pgcat keeps is left to end first, as is
                        // a transaction on a server the client holds.
                        _ = tokio::time::sleep_until(
                            self.drain_at.unwrap_or_else(tokio::time::Instant::now)
                        ), if self.drain_at.is_some() && self.distributed.is_none() => {
                            // No server is held here, but a server released in
                            // the middle of an exchange may have run what the
                            // client sent since its last ReadyForQuery. Then the
                            // client is told the server connection was lost
                            // (08006), not that pgcat is shutting down, since
                            // what it sent may have run.
                            let code = if self.write.unanswered() {
                                SERVER_CONNECTION_LOST
                            } else {
                                SHUTTING_DOWN
                            };
                            fatal_response(
                                &mut self.write,
                                code,
                                "terminating connection due to administrator command"
                            ).await?;

                            self.stats.disconnect();
                            return Ok(());
                        },
                        message_result = &mut read => break message_result?,
                    }
                }
            };

            if message[0] as char == 'X' {
                debug!("Client disconnecting");

                self.stats.disconnect();

                return Ok(());
            }

            if self.admin {
                debug!("Handling admin command");
                handle_admin(&mut self.write, message, self.client_server_map.clone()).await?;
                continue;
            }

            trace_context::client_message(&mut self.traces, &message, || {
                span_caller(
                    self.identity.as_ref(),
                    &self.identity_lapse,
                    &self.server_parameters,
                    &query_router.pool_settings().sql_observer,
                )
            });

            // Statements are planned with the pool's current settings, so the
            // pool is refreshed here and not only at checkout. A reload since
            // the client's last transaction may have changed what the plugins
            // cover or what verifies identities. The refresh at checkout comes
            // after Parse and Bind are planned, and an Execute, Sync or Flush
            // that pgcat answers itself needs no checkout at all.
            //
            // A paused pool may come back with other shards, so the message is
            // routed after the wait, for the shards it will run on. A client in
            // a transaction pgcat keeps holds servers that the pause waits for,
            // so it doesn't wait.
            if self.distributed.is_none() {
                pool.wait_paused().await;
            }
            if matches!(message[0], b'Q' | b'P' | b'B' | b'E' | b'S' | b'H' | b'F')
                && pools_generation() != pool_generation
            {
                pool_generation = pools_generation();
                if let Some(current) = get_pool(&self.pool_name, &self.username) {
                    if current.config_hash != pool.config_hash {
                        pool = current;
                        self.plan_with(&mut query_router, &pool.settings);
                    }
                }
            }
            self.same_pool(&pool).await?;
            // Each message is recorded by the SQL observer at most once (see
            // `sql_observed`).
            self.sql_observed = false;
            self.refresh_observer(&query_router);

            self.expire_identity();
            if self
                .recheck_identity(&query_router, message[0], None)
                .await?
            {
                continue;
            }

            // Identity commands are answered by pgcat and never reach a server.
            if message[0] == b'Q'
                && self
                    .handle_identity_query(&query_router, &message, None)
                    .await?
            {
                continue;
            }

            // The identity is settled, so the router pins the client to the
            // shard of the identity's tenant.
            query_router.pin(self.identity.as_ref().and_then(Identity::tenant));

            // pgcat's own commands, such as SET SHARD.
            if self
                .handle_custom_protocol(&mut query_router, &message, &pool)
                .await?
            {
                continue;
            }

            // The first message already went through the query parser and the
            // plugins.
            let mut initial_message_processed = false;
            // How the message runs on several shards, if it has to.
            let mut scatter = None;
            // Where a Query goes.
            let mut route = Route::default();

            match message[0] as char {
                'Q' => {
                    if query_router.query_parser_enabled() || query_router.plugins_enabled() {
                        (message, scatter, route) = match self
                            .run_query_plugins(
                                &mut query_router,
                                message,
                                true,
                                None,
                                &client_identifier,
                            )
                            .await?
                        {
                            Some(planned) => planned,
                            None => continue,
                        };

                        initial_message_processed = true;

                        // Transaction control (BEGIN, COMMIT, SAVEPOINT and
                        // so on) of a transaction pgcat keeps on several shards
                        // is run by pgcat. Once that transaction has failed,
                        // any other query is refused, as Postgres refuses it
                        // (25P02).
                        let control = route.control.take();
                        if let Some(control) = control.filter(|it| self.keeps(it, &query_router)) {
                            let sql = String::from_utf8_lossy(query_text(&message)).into_owned();
                            self.control(control, sql, true, &pool).await?;
                            continue;
                        }
                        if self.write.transaction == Some(b'E') {
                            let aborted = with_sqlstate(IN_FAILED_TRANSACTION, ABORTED);
                            self.refuse_query(&aborted, None).await?;
                            continue;
                        }

                        // The checkout hook refuses what can't run before a
                        // server is held for it.
                        if let Some(error) = self.run_query_checkout_hook(&pool).await? {
                            self.query_plan = None;
                            self.refuse_query(&error, None).await?;
                            continue;
                        }
                    } else {
                        self.observe_gap(&query_router, Gap::UnparsedQuery);
                        self.sql_observed = true;
                    }
                }

                // Extended-protocol messages are buffered without a server.
                // The server's replies to them come only after a Sync or
                // Flush, so the server is checked out then, and an error
                // found earlier is also sent then.
                'P' => {
                    self.handle_parse(&mut query_router, message, &pool, true, &client_identifier)
                        .await?;
                    continue;
                }

                'B' => {
                    if self.discarding_extended_messages() {
                        continue;
                    }

                    if let Some(error) = self
                        .replan_stale_statement(
                            &mut query_router,
                            &message,
                            &pool,
                            &client_identifier,
                        )
                        .await?
                    {
                        self.extended_protocol_error = Some(error);
                        continue;
                    }

                    self.route_bind(&mut query_router, &message, None)?;
                    self.buffer_bind(message).await?;

                    continue;
                }

                'D' => {
                    if !self.discarding_extended_messages() {
                        self.buffer_describe(message).await?;
                    }
                    continue;
                }

                'E' => {
                    if !self.discarding_extended_messages() {
                        self.buffer_execute(&query_router, message).await?;
                    }
                    continue;
                }

                'C' => {
                    if !self.discarding_extended_messages() {
                        self.buffer_close(message)?;
                    }
                    continue;
                }

                // Sync or Flush: the batch is answered without a server when
                // possible.
                'S' | 'H' => {
                    let sync = message[0] == b'S';
                    if let Some(control) = self.batch_control.take() {
                        // A Flush can end a batch that only BEGINs a
                        // transaction pgcat keeps: no shard runs the BEGIN, so
                        // nothing needs to wait for the Sync.
                        let begins = matches!(control, Control::Begin(_))
                            && self.write.transaction != Some(b'E');
                        let alone = self.batch_statement().filter(|_| sync || begins);
                        match alone {
                            Some(sql) => {
                                self.control_batch(control, sql, sync, &pool).await?;
                                continue;
                            }
                            // Other statements in a transaction pgcat keeps
                            // would have to run on every shard, each bound and
                            // executed as the client's is. That isn't
                            // supported.
                            None if self.distributed.is_some() => {
                                let error = with_sqlstate(UNSUPPORTED, NOT_ON_EVERY_SHARD);
                                self.extended_protocol_error.get_or_insert(error);
                            }
                            // A BEGIN of a transaction on one shard: the
                            // server runs it.
                            None => (),
                        }
                    }
                    if self.finish_batch_without_server(sync, None).await? {
                        continue;
                    }
                    if self.write.transaction == Some(b'E') && !self.parses_ends(&query_router) {
                        // A Flush with nothing buffered gets no answer, as
                        // from Postgres. psycopg sends one after the Sync of
                        // a pipeline.
                        if sync || !self.extended_protocol_data_buffer.is_empty() {
                            let aborted = with_sqlstate(IN_FAILED_TRANSACTION, ABORTED);
                            self.reject_batch(&aborted, sync, None).await?;
                        }
                        continue;
                    }

                    // The checkout hook refuses what can't run before a server
                    // is held for it.
                    if let Some(error) = self.run_checkout_hooks(&pool).await? {
                        self.reject_batch(&error, sync, None).await?;
                        continue;
                    }

                    scatter = match self.scatter_batch(sync, &query_router) {
                        Ok(scatter) => scatter,
                        Err(why) => {
                            // Postgres would have run the Parses and Closes of
                            // the batch, so they are kept and only its Binds
                            // are refused.
                            self.statements.commit();
                            self.enders_journal.clear();
                            let error = with_sqlstate(UNSUPPORTED, why);
                            self.reject_batch(&error, sync, None).await?;
                            continue;
                        }
                    };
                }

                // FunctionCall: it is checked below, against the pool it
                // runs on.
                'F' => (),

                // Postgres ignores CopyData, CopyDone and CopyFail outside a
                // COPY, so pgcat does too.
                'd' | 'c' | 'f' => (),

                _ => return self.unknown_message(message[0], None).await,
            }

            // A paused pool is waited for, unless the client is in a
            // transaction pgcat keeps: the pause waits for its servers.
            if self.distributed.is_none() {
                pool.wait_paused().await;
            }

            // The pool may have been reloaded during the pause.
            self.pools_generation = pools_generation();
            pool_generation = self.pools_generation;
            pool = self.get_pool().await?;
            self.same_pool(&pool).await?;
            let replanned = self.plan_with(&mut query_router, &pool.settings);
            // The router is pinned again, because a reload since the last pin
            // may have moved the tenant to another shard.
            query_router.pin(self.identity.as_ref().and_then(Identity::tenant));
            if message[0] == b'F' {
                if let Some(error) = self.refuses_function_call(&query_router, &pool, None) {
                    self.refuse_query(&error, None).await?;
                    continue;
                }
            }
            // Whether the text of server replies is withheld on the pool the
            // server is checked out from. A reload must not change it while
            // the server is held (see below).
            let checked_out_withholds = self.withhold_server_text;

            if let Some(scatter) = scatter.take() {
                self.scatter(scatter, &mut query_router, &pool, replanned)
                    .await?;
                continue;
            }

            let batch = matches!(message[0], b'S' | b'H');
            let cursor = if batch { self.portal_shard()? } else { None };
            let shard = cursor.or(query_router.shard());
            let taken = match message[0] {
                // A function call may write, so it runs on the primary
                // unless the client chose a role. In a transaction pgcat
                // keeps, it was refused above.
                b'F' => {
                    let role = query_router.chosen_role().or(Some(Role::Primary));
                    // It was already checked against the current plan, so it
                    // is not replanned.
                    self.check_out(&mut query_router, &pool, shard, role, b'F', false, false)
                        .await?
                }
                code => {
                    self.take(&mut query_router, &pool, shard, code, replanned, false)
                        .await?
                }
            };
            let Some((mut reference, address)) = taken else {
                continue;
            };
            if batch {
                self.portals_bound(address.shard)?;
            }
            let server = &mut *reference;

            // A copy of the message for the shadow shards, if they also read it.
            let mut shadowed = self.shadowed(&pool, &query_router, &route, &message);
            let mut initial_message = Some(message);
            let mut after_sync = false;

            let idle_client_timeout_duration = idle_in_transaction();

            // The inner loop serves the client on the checked-out server. In
            // transaction mode, the server is the client's until the
            // transaction ends; in session mode, until the client disconnects.
            // pgcat's own commands (SET SHARD and the like) are only handled
            // in the outer loop, so they are not recognized here.
            loop {
                let message = match initial_message {
                    None => {
                        // After a Flush, an idle server would be held for
                        // the Bind that follows. When the shard is inferred
                        // from the sharding key in the Bind, the server is released
                        // instead, and the Bind is read as a first message:
                        // the statement cache prepares the statement on the
                        // server of the shard the Bind picks.
                        if self.prepared_statements_enabled
                            && query_router.infers_shard()
                            && !server.in_transaction()
                            && !server.in_copy_mode()
                        {
                            self.portal_plans.clear();
                            break;
                        }
                        // The next message of a transaction pgcat keeps may
                        // go to another shard, so it is read as a first
                        // message.
                        if self.distributed.is_some() && !server.in_copy_mode() {
                            break;
                        }

                        trace!("Waiting for message inside transaction or in session mode");

                        // Unlike the first message, this one hasn't been
                        // through the parser and plugins yet.
                        initial_message_processed = false;
                        shadowed = None;
                        self.sql_observed = false;
                        self.refresh_observer(&query_router);

                        match tokio::time::timeout(
                            idle_client_timeout_duration,
                            read_message(&mut self.read),
                        )
                        .await
                        {
                            Ok(Ok(message)) => {
                                trace_context::client_message(&mut self.traces, &message, || {
                                    span_caller(
                                        self.identity.as_ref(),
                                        &self.identity_lapse,
                                        &self.server_parameters,
                                        &query_router.pool_settings().sql_observer,
                                    )
                                });
                                message
                            }
                            Ok(Err(err)) => {
                                // The client disconnected while holding the
                                // server. The server is cleaned up and returned
                                // to the pool.
                                self.stats.disconnect();
                                if !self.transaction_mode {
                                    server.mark_session_over();
                                }
                                // The server is first removed from the cancel
                                // map, so a CancelRequest from the client can't
                                // interrupt the cleanup.
                                self.release();
                                server.checkin_cleanup().await?;
                                self.detach_server();

                                return Err(err);
                            }
                            Err(_) => {
                                error_response(&mut self.write, "idle transaction timeout").await?;
                                error!(
                                    "Client idle in transaction timeout: \
                                    {{ \
                                        pool_name: {}, \
                                        username: {}, \
                                        shard: {:?}, \
                                        role: \"{:?}\" \
                                    }}",
                                    self.pool_name,
                                    self.username,
                                    query_router.shard(),
                                    query_router.role()
                                );

                                break;
                            }
                        }
                    }

                    Some(message) => {
                        initial_message = None;
                        message
                    }
                };

                // `read_message` returns at least the message type byte.
                let code = *message.first().unwrap() as char;

                trace!("Client message: {}", code);

                // A reload since the server was checked out may have changed
                // what the plugins cover or what verifies identities. The first
                // message was planned at checkout; later ones are planned with
                // the reloaded settings. After such a reload, a batch bound
                // before it is refused at Sync or Flush, as is an Execute of a
                // portal bound before it or answered by a plugin before it.
                if !initial_message_processed
                    && matches!(code, 'Q' | 'P' | 'B' | 'E' | 'S' | 'H' | 'F')
                {
                    // Portals end with their transaction, so none is open
                    // after a Sync or Query that left the server idle.
                    if after_sync && !server.in_transaction() {
                        self.bound_since_reload = None;
                    }
                    after_sync = matches!(code, 'Q' | 'S');
                    if self.follow_reload(&mut query_router) {
                        self.bound_since_reload = Some(FreshPortals::default());
                    }
                }

                // The tenant guard, the tenant parameter pgcat sets, and whether
                // server text is withheld must stay those of the pool the
                // server was checked out from. A reload that changes them (for
                // example by turning on a plugin that withholds server text),
                // here or while the client waited for the server, ends the
                // session: what it set without the guard can't be trusted, and
                // its replies would go out unsanitized.
                if held_settings(query_router.pool_settings(), self.withhold_server_text)
                    != held_settings(&pool.settings, checked_out_withholds)
                {
                    let error = "the pool's plugin settings changed in a reload: connect again";
                    server.mark_bad(error);
                    self.end_session_refused(&with_sqlstate(UNSUPPORTED, error))
                        .await?;
                    return Err(Error::ClientError(error.into()));
                }

                self.expire_identity();
                if self
                    .recheck_identity(&query_router, code as u8, Some(&mut *server))
                    .await?
                {
                    continue;
                }

                match code {
                    // Query
                    'Q' => {
                        // Identity commands never reach the server.
                        if !initial_message_processed
                            && self
                                .handle_identity_query(&query_router, &message, Some(&mut *server))
                                .await?
                        {
                            continue;
                        }

                        // The initial message was already parsed and run through the plugins.
                        let message = if !initial_message_processed
                            && (query_router.query_parser_enabled()
                                || query_router.plugins_enabled())
                        {
                            match self
                                .run_query_plugins(
                                    &mut query_router,
                                    message,
                                    false,
                                    Some(&mut *server),
                                    &client_identifier,
                                )
                                .await?
                            {
                                Some((message, _, _)) => message,
                                None => continue,
                            }
                        } else {
                            if !initial_message_processed {
                                self.observe_gap(&query_router, Gap::UnparsedQuery);
                            }
                            message
                        };

                        self.sync_tenant(server, &pool).await?;

                        let message = match self.query_plan.take() {
                            Some(plan) => {
                                match self.run_query_hook(&plan, message, server, &pool).await? {
                                    Some(message) => message,
                                    // The hook refused the query and the
                                    // client has been answered without the
                                    // server.
                                    None => {
                                        if self.server_lost(server)?
                                            || (self.transaction_mode && !server.in_transaction())
                                        {
                                            break;
                                        }
                                        continue;
                                    }
                                }
                            }
                            None => message,
                        };

                        debug!("Sending query to server");

                        self.response_rewriter.start();
                        self.begin_implicit_transaction(server).await?;
                        if let Some(observer) = self.observer.as_deref_mut() {
                            observer.send_query();
                        }
                        self.send_and_receive_loop(
                            Some(&message),
                            server,
                            &address,
                            &pool,
                            &self.stats.clone(),
                            shadowed.take(),
                        )
                        .await?;

                        if !server.in_transaction() {
                            // Portals end with their transaction.
                            self.portal_plans.clear();

                            self.stats.transaction();
                            server
                                .stats()
                                .transaction(self.server_parameters.get_application_name());

                            // In transaction mode the server goes back to
                            // the pool; in session mode it is kept until the
                            // client disconnects.
                            if self.transaction_mode && !server.in_copy_mode() {
                                self.stats.idle();

                                break;
                            }
                        }
                    }

                    // Terminate.
                    'X' => {
                        if !self.transaction_mode {
                            server.mark_session_over();
                        }
                        // The server is first removed from the cancel map, so
                        // a CancelRequest from the client can't interrupt the
                        // cleanup.
                        self.release();
                        server.checkin_cleanup().await?;
                        self.detach_server();
                        self.stats.disconnect();

                        return Ok(());
                    }

                    // Parse: a statement with placeholders, such as
                    // `SELECT * FROM users WHERE email = $1`.
                    'P' => {
                        self.handle_parse(
                            &mut query_router,
                            message,
                            &pool,
                            false,
                            &client_identifier,
                        )
                        .await?;
                    }

                    // Bind: the values of a statement's placeholders. A
                    // statement planned before a reload is planned again first.
                    'B' => {
                        if !self.discarding_extended_messages() {
                            match self
                                .replan_stale_statement(
                                    &mut query_router,
                                    &message,
                                    &pool,
                                    &client_identifier,
                                )
                                .await?
                            {
                                Some(error) => self.extended_protocol_error = Some(error),
                                None => {
                                    self.route_bind(
                                        &mut query_router,
                                        &message,
                                        Some(address.shard),
                                    )?;
                                    self.buffer_bind(message).await?
                                }
                            }
                        }
                    }

                    // Describe: of a prepared statement or a portal.
                    'D' => {
                        if !self.discarding_extended_messages() {
                            self.buffer_describe(message).await?;
                        }
                    }

                    // Execute: runs a portal created by a Bind.
                    'E' => {
                        if !self.discarding_extended_messages() {
                            self.buffer_execute(&query_router, message).await?;
                        }
                    }

                    // Close: of a prepared statement or a portal.
                    'C' => {
                        if !self.discarding_extended_messages() {
                            self.buffer_close(message)?;
                        }
                    }

                    // Flush. asyncpg sends Parse, Describe, Flush when it
                    // prepares a statement. pgcat sends the server a Sync in
                    // place of the Flush, so the server's state is known when
                    // the server may be released, and removes the
                    // ReadyForQuery the Sync produces from the reply, because
                    // a Flush gets none.
                    'H' => {
                        debug!("Flush received, converting to Sync");

                        if self
                            .finish_batch_without_server(false, Some(&mut *server))
                            .await?
                        {
                            continue;
                        }

                        // The tenant parameter is set before the hooks run,
                        // because they may query the server.
                        self.sync_tenant(server, &pool).await?;

                        if let Some(error) = self.run_bind_hooks(&pool, server, false).await? {
                            self.reject_batch(&error, false, Some(&mut *server)).await?;
                            if self.server_lost(server)? {
                                break;
                            }
                            continue;
                        }

                        self.process_extended_protocol_buffer(server, &pool, &address)
                            .await?;
                        self.response_rewriter.start();

                        self.buffer.put(&SYNC_BYTES[..]);

                        let mut should_send_to_server = true;

                        // If the buffer holds only that Sync, the prepared
                        // statement cache answered everything and the server
                        // isn't needed. No ReadyForQuery is queued, because a
                        // Flush gets none.
                        if *self.buffer.first().unwrap() == b'S' {
                            should_send_to_server = false;
                        }

                        // Replies pgcat made itself, such as a ParseComplete
                        // for a statement the cache already prepared.
                        if !self.response_message_queue_buffer.is_empty() {
                            if let Err(err) = write_all_flush(
                                &mut self.write,
                                &self.response_message_queue_buffer,
                            )
                            .await
                            {
                                server.mark_bad(err.to_string().as_str());
                                return Err(err);
                            }

                            self.response_message_queue_buffer.clear();
                        }

                        if let Some(observer) = self.observer.as_deref_mut() {
                            if should_send_to_server {
                                observer.send_batch();
                            } else {
                                observer.accept_local_batch();
                            }
                        }

                        if should_send_to_server {
                            // As at a Sync, the batch runs in a transaction
                            // pgcat opens, so a failing response hook doesn't
                            // leave the batch's writes committed.
                            self.begin_implicit_transaction(server).await?;
                            self.sending_statements(server);
                            self.send_server_message(server, &self.buffer, &address, &pool)
                                .await?;

                            // The replies are forwarded without the final
                            // ReadyForQuery, which answers the Sync pgcat sent.
                            loop {
                                let response = self
                                    .receive_server_message(
                                        server,
                                        &address,
                                        &pool,
                                        &self.stats.clone(),
                                    )
                                    .await?;
                                let response =
                                    self.rewrite_response(response, server, &pool).await?;
                                // This must follow `rewrite_response`, which
                                // removes the replies to Describes pgcat added.
                                self.observe_deallocate_in_reply(
                                    &response,
                                    server.last_reply_deallocated_all(),
                                    !server.is_data_available(),
                                );
                                let response = self.splice_held_replies(response, server)?;

                                if server.is_data_available() {
                                    // Not the last part of the reply: it is
                                    // forwarded as it is.
                                    match write_all_flush(&mut self.write, &response).await {
                                        Ok(_) => (),
                                        Err(err) => {
                                            server.mark_bad(err.to_string().as_str());
                                            return Err(err);
                                        }
                                    };
                                } else {
                                    // The last part ends with the
                                    // ReadyForQuery, which is removed.
                                    if response.len() > READY_FOR_QUERY_SIZE {
                                        let trimmed =
                                            &response[..response.len() - READY_FOR_QUERY_SIZE];
                                        match write_all_flush(&mut self.write, trimmed).await {
                                            Ok(_) => (),
                                            Err(err) => {
                                                server.mark_bad(err.to_string().as_str());
                                                return Err(err);
                                            }
                                        };
                                    }
                                    // A part that is only the ReadyForQuery
                                    // leaves nothing to forward.
                                    break;
                                }
                            }

                            // The transaction pgcat opened stays open until
                            // the Sync, unless a BEGIN of the client's made it
                            // the client's transaction.
                            let (failed, client_began) = self.take_round_outcome();
                            if client_began {
                                self.implicit_transaction = false;
                            }

                            // A response hook failed and the client has its
                            // error. As after any error in a batch, the rest
                            // is ignored until Sync. As at a Sync
                            // (`finish_batch`), a transaction pgcat opened is
                            // rolled back, and a transaction of the client's
                            // is failed.
                            if failed {
                                self.fail_transaction(Some(&mut *server)).await?;
                                self.discard_until_sync = true;
                            }
                        }

                        self.buffer.clear();
                        // A Flush doesn't end a transaction, so it counts no
                        // transaction and doesn't release the server.
                    }

                    // Sync: the end of a batch. Postgres answers it with
                    // ReadyForQuery.
                    'S' => {
                        debug!("Sending query to server");

                        let mut answered = self
                            .finish_batch_without_server(true, Some(&mut *server))
                            .await?;

                        if !answered {
                            // Before the hooks, which may query the server.
                            self.sync_tenant(server, &pool).await?;

                            if let Some(error) = self.run_bind_hooks(&pool, server, true).await? {
                                self.reject_batch(&error, true, Some(&mut *server)).await?;
                                if self.server_lost(server)? {
                                    break;
                                }
                                answered = true;
                            }
                        }

                        if answered {
                            if !server.in_transaction() && self.transaction_mode {
                                break;
                            }
                            continue;
                        }

                        // Clients prepare a statement in one of these ways,
                        // each of which the buffer processing below handles:
                        //
                        // - Parse, Sync. The server answers ParseComplete,
                        //   ReadyForQuery.
                        // - Parse, Describe of the unnamed statement, Sync.
                        // - Parse, Describe of the named statement, Sync. In
                        //   both, the server answers ParseComplete,
                        //   ParameterDescription, RowDescription (or NoData),
                        //   ReadyForQuery.

                        self.process_extended_protocol_buffer(server, &pool, &address)
                            .await?;
                        self.response_rewriter.start();

                        self.buffer.put(&message[..]);

                        let mut should_send_to_server = true;

                        // If only the Sync is left, because pgcat answered the
                        // other messages itself, the server isn't needed and
                        // pgcat answers the Sync with a ReadyForQuery that
                        // carries the server's transaction status. The
                        // exception is a transaction pgcat opened at a Flush:
                        // the Sync ends it, and `finish_batch` commits it when
                        // the server replies.
                        if *self.buffer.first().unwrap() == b'S' && !self.implicit_transaction {
                            should_send_to_server = false;
                            self.response_message_queue_buffer
                                .put(ready_for_query_status(server.transaction_status()));
                        }

                        // The replies pgcat made itself for messages before
                        // the first one the server answers are sent now. The
                        // others are inserted among the server's replies
                        // (`splice_held_replies`).
                        if !self.response_message_queue_buffer.is_empty() {
                            if let Err(err) = write_all_flush(
                                &mut self.write,
                                &self.response_message_queue_buffer,
                            )
                            .await
                            {
                                // The server may be in the middle of an
                                // exchange the client will never finish.
                                server.mark_bad(err.to_string().as_str());
                                return Err(err);
                            }

                            self.response_message_queue_buffer.clear();
                        }

                        if let Some(observer) = self.observer.as_deref_mut() {
                            if should_send_to_server {
                                observer.send_batch();
                            } else {
                                observer.accept_local_batch();
                            }
                        }

                        if should_send_to_server {
                            self.begin_implicit_transaction(server).await?;
                            self.send_and_receive_loop(
                                None,
                                server,
                                &address,
                                &pool,
                                &self.stats.clone(),
                                shadowed.take(),
                            )
                            .await?;
                            self.copy_in_extended = server.in_copy_mode();
                        }

                        self.buffer.clear();

                        if !server.in_transaction() {
                            // Portals end with their transaction.
                            self.portal_plans.clear();

                            self.stats.transaction();
                            server
                                .stats()
                                .transaction(self.server_parameters.get_application_name());

                            // In transaction mode the server goes back to
                            // the pool; in session mode it is kept until the
                            // client disconnects.
                            if self.transaction_mode && !server.in_copy_mode() {
                                break;
                            }
                        }
                    }

                    // CopyData. It is buffered and forwarded to the server
                    // once more than 8196 bytes have gathered.
                    'd' => {
                        self.buffer.put(&message[..]);

                        if self.buffer.len() > 8196 {
                            self.send_server_message(server, &self.buffer, &address, &pool)
                                .await?;
                            self.buffer.clear();
                        }
                    }

                    // CopyDone or CopyFail: the client ends the COPY,
                    // successfully or not.
                    'c' | 'f' => {
                        // It goes after any CopyData still buffered.
                        self.buffer.put(&message[..]);

                        // The server answers the end of a COPY started with
                        // the extended protocol only at the client's next
                        // Sync, and it would run whatever came before that
                        // Sync in the COPY's batch. pgcat accepts only a Sync
                        // as the next message.
                        let extended = std::mem::take(&mut self.copy_in_extended);
                        if extended {
                            // The COPY is still running on the server, so the
                            // wait is bounded by the idle-in-transaction
                            // timeout or by the pool's statement timeout,
                            // whichever is shorter.
                            let (budget, timed_out) = match pool.settings.user.statement_timeout {
                                ms if ms > 0
                                    && tokio::time::Duration::from_millis(ms)
                                        < idle_client_timeout_duration =>
                                {
                                    (
                                        tokio::time::Duration::from_millis(ms),
                                        "pool statement timeout",
                                    )
                                }
                                _ => (idle_client_timeout_duration, "idle transaction timeout"),
                            };
                            match tokio::time::timeout(budget, read_message(&mut self.read)).await {
                                Ok(Ok(next)) if next[0] == b'S' => self.buffer.put(&next[..]),
                                next => {
                                    server
                                        .mark_bad("an extended-protocol COPY didn't end with Sync");
                                    let error = match next {
                                        Ok(Ok(_)) => Some(with_sqlstate(
                                            UNSUPPORTED,
                                            "an extended-protocol COPY must end with CopyDone or CopyFail, then Sync",
                                        )),
                                        Err(_) => Some(timed_out.to_string()),
                                        // The client is gone.
                                        Ok(Err(_)) => None,
                                    };
                                    if let Some(error) = error {
                                        error_response_terminal(&mut self.write, &error).await?;
                                    }
                                    return Err(Error::ProtocolSyncError(
                                        "an extended-protocol COPY didn't end with Sync".into(),
                                    ));
                                }
                            }
                        }

                        self.send_server_message(server, &self.buffer, &address, &pool)
                            .await?;

                        self.buffer.clear();

                        // The rest of a simple Query can follow the COPY, so
                        // the reply can take more than one read. The client
                        // gets the whole reply, ReadyForQuery included,
                        // before the server is checked in.
                        let mut failed = false;
                        loop {
                            let response = self
                                .receive_server_message(
                                    server,
                                    &address,
                                    &pool,
                                    &self.stats.clone(),
                                )
                                .await?;
                            failed |= server.last_reply().0;
                            self.observe_deallocate_in_reply(
                                &response,
                                server.last_reply_deallocated_all(),
                                !server.is_data_available(),
                            );

                            match write_all_flush(&mut self.write, &response).await {
                                Ok(_) => (),
                                Err(err) => {
                                    server.mark_bad(err.to_string().as_str());
                                    return Err(err);
                                }
                            };

                            if !server.is_data_available() {
                                break;
                            }
                        }

                        // An extended-protocol COPY that fails before the
                        // server reads the client's first Sync (in a statement
                        // trigger, for example) leaves the server answering
                        // that Sync and then the one after CopyDone, each with
                        // a ReadyForQuery. pgcat can't tell which of them this
                        // reply ended with, so the server may still owe one.
                        // It is marked bad, so that it isn't given to another
                        // client with that ReadyForQuery pending.
                        if extended && failed {
                            server.mark_bad("an extended-protocol COPY failed, and its server may owe a ReadyForQuery");
                        }

                        // A later statement of the same Query can start
                        // another COPY, which still needs the server.
                        if !server.in_transaction() && !server.in_copy_mode() {
                            self.stats.transaction();
                            server
                                .stats()
                                .transaction(self.server_parameters.get_application_name());

                            // In transaction mode the server goes back to
                            // the pool; in session mode it is kept until the
                            // client disconnects.
                            if self.transaction_mode {
                                break;
                            }
                        }
                    }

                    // FunctionCall: the fast-path interface, used for large
                    // objects for example. It runs and is answered as a simple
                    // Query is.
                    'F' => {
                        if let Some(error) =
                            self.refuses_function_call(&query_router, &pool, Some(&*server))
                        {
                            self.refuse_query(&error, Some(&mut *server)).await?;
                            if self.server_lost(server)?
                                || (self.transaction_mode && !server.in_transaction())
                            {
                                break;
                            }
                            continue;
                        }

                        // No command tag says what the function changed
                        // (set_config(), for example), so in transaction mode
                        // the server is marked dirty. That is done before the
                        // call is sent, so it holds if the reply is never read.
                        if self.transaction_mode {
                            server.mark_dirty();
                        }
                        self.sync_tenant(server, &pool).await?;
                        self.send_and_receive_loop(
                            Some(&message),
                            server,
                            &address,
                            &pool,
                            &self.stats.clone(),
                            None,
                        )
                        .await?;

                        if !server.in_transaction() {
                            self.stats.transaction();
                            server
                                .stats()
                                .transaction(self.server_parameters.get_application_name());

                            // In transaction mode the server goes back to
                            // the pool.
                            if self.transaction_mode {
                                self.stats.idle();
                                break;
                            }
                        }
                    }

                    // A message type pgcat doesn't support, or the peer is
                    // not a Postgres client.
                    _ => return self.unknown_message(code as u8, Some(&mut *server)).await,
                }
            }

            self.give_back((reference, address)).await?;
        }
    }

    /// Runs pgcat's own commands (SET SHARD, SET SHARDING KEY, SHOW SHARD and
    /// so on) and answers the client. Returns whether `message` was one.
    async fn handle_custom_protocol(
        &mut self,
        query_router: &mut QueryRouter,
        message: &BytesMut,
        pool: &ConnectionPool,
    ) -> Result<bool, Error> {
        let current_shard = query_router.shard();
        let chose_shard = query_router.chose_shard();

        match query_router.try_execute_command(message) {
            None => Ok(false),

            Some(custom) => {
                match custom {
                    (Command::SetShard, _) => {
                        match query_router.shard() {
                            None => {}
                            Some(selected_shard) => {
                                if selected_shard >= pool.shards() {
                                    // No such shard: the client stays on the
                                    // shard it was on.
                                    query_router.set_shard(current_shard, chose_shard);

                                    error_response(
                                                    &mut self.write,
                                                    &format!(
                                                        "shard {} is not configured {}, staying on shard {:?} (shard numbers start at 0)",
                                                        selected_shard,
                                                        pool.shards(),
                                                        current_shard,
                                                    ),
                                                )
                                                    .await?;
                                } else {
                                    custom_protocol_response_ok(&mut self.write, "SET SHARD")
                                        .await?;
                                }
                            }
                        }
                    }

                    (Command::SetPrimaryReads, _) => {
                        custom_protocol_response_ok(&mut self.write, "SET PRIMARY READS").await?;
                    }

                    // The key maps to no shard: the client stays on the shard
                    // it was on.
                    (Command::SetShardingKey, _) if query_router.shard() == Some(NOWHERE) => {
                        query_router.set_shard(current_shard, chose_shard);
                        let error = format!("{NO_SHARD}, staying on shard {current_shard:?}");
                        error_response(&mut self.write, &error).await?;
                    }
                    (Command::SetShardingKey, _) => {
                        custom_protocol_response_ok(&mut self.write, "SET SHARDING KEY").await?;
                    }

                    (Command::SetServerRole, _) => {
                        custom_protocol_response_ok(&mut self.write, "SET SERVER ROLE").await?;
                    }

                    (Command::ShowServerRole, value) => {
                        show_response(&mut self.write, "server role", &value).await?;
                    }

                    (Command::ShowShard, value) => {
                        show_response(&mut self.write, "shard", &value).await?;
                    }

                    (Command::ShowPrimaryReads, value) => {
                        show_response(&mut self.write, "primary reads", &value).await?;
                    }
                };

                Ok(true)
            }
        }
    }
}
