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

use super::caller::span_caller;
use super::{
    held_settings, idle_in_transaction, Client, FreshPortals, ABORTED, IDLE_IN_TRANSACTION,
    IN_FAILED_TRANSACTION, NOT_ON_EVERY_SHARD, NO_SHARD, READY_FOR_QUERY_SIZE, SYNC_BYTES,
};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Handle a connected and authenticated client.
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
        // The client wants to cancel a query it has issued previously.
        if self.cancel_mode {
            trace!("Sending CancelRequest");
            return self.cancel_claimed().await;
        }

        // The query router determines where the query is going to go,
        // e.g. primary, replica, which shard.
        let mut query_router = QueryRouter::new();

        self.stats.register(self.stats.clone());

        let client_identifier = ClientIdentifier::new(
            self.server_parameters.get_application_name(),
            &self.username,
            &self.pool_name,
        );

        // Get a pool instance referenced by the most up-to-date
        // pointer. This ensures we always read the latest config
        // when starting a query.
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

        // Our custom protocol loop.
        // We expect the client to either start a transaction with regular queries
        // or issue commands for our sharding and server selection protocol.
        loop {
            trace!(
                "Client idle, waiting for message, transaction mode: {}",
                self.transaction_mode
            );
            // Portals die with their transaction: none is open here.
            self.bound_since_reload = None;

            // Read a complete message from the client, which normally would be
            // either a `Q` (query) or `P` (prepare, extended protocol).
            // We can parse it here before grabbing a server from the pool,
            // in case the client is sending some custom protocol messages, e.g.
            // SET SHARDING KEY TO 'bigint';

            // read_message isn't cancel-safe, so the same future is polled until
            // it completes: the client keeps serving while it waits to drain.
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
                        // select! builds every branch's future, even a disabled one.
                        // A transaction pgcat keeps is left to end first, as
                        // is a transaction on a server the client holds.
                        _ = tokio::time::sleep_until(
                            self.drain_at.unwrap_or_else(tokio::time::Instant::now)
                        ), if self.drain_at.is_some() && self.distributed.is_none() => {
                            // No server connection is held here, but one let
                            // go mid-exchange may have run what the client sent
                            // since its last ReadyForQuery.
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

            // Handle admin database queries.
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

            // Plan statements with the pool's current settings. A reload since the
            // client's last transaction may have changed what the plugins cover,
            // and the refresh before checkout comes after Parse and Bind are planned,
            // and an Execute, Sync or Flush pgcat answers itself needs no checkout.
            // Or what verifies identities: an Execute may set one verified before.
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
            // One observation decision per message: see `sql_observed`.
            self.sql_observed = false;
            self.refresh_observer(&query_router);

            self.expire_identity();
            if self
                .recheck_identity(&query_router, message[0], None)
                .await?
            {
                continue;
            }

            // Identity commands never reach the server.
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

            // Handle all custom protocol commands, if any.
            if self
                .handle_custom_protocol(&mut query_router, &message, &pool)
                .await?
            {
                continue;
            }

            // The initial message already went through the query parser and plugins.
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

                        // Refuse what can't run before holding a server for it.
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

                // Buffer extended protocol messages even if we do not have
                // a server connection yet. Hopefully, when we get the S message
                // we'll be able to allocate a connection. Also, clients do not expect
                // the server to respond to these messages so even if we were not able to
                // allocate a connection, we wouldn't be able to send back an error message
                // to the client so we buffer them and defer the decision to error out or not
                // to when we get the S message
                // Parse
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

                // Sync or Flush: answer without a server when we can.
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

                    // Refuse what can't run before holding a server for it.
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

            // Refresh pool information, something might have changed.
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
            // Whether the text of the server's replies is withheld on the pool
            // the server is checked out from.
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

            // The read the shadow shards repeat, if they read this message too.
            let mut shadowed = self.shadowed(&pool, &query_router, &route, &message);
            let mut initial_message = Some(message);
            let mut after_sync = false;

            let idle_client_timeout_duration = idle_in_transaction();

            // Transaction loop. Multiple queries can be issued by the client here.
            // The connection belongs to the client until the transaction is over,
            // or until the client disconnects if we are in session mode.
            //
            // If the client is in session mode, no more custom protocol
            // commands will be accepted.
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

                        // This is not an initial message, it hasn't been processed yet.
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
                                // Client disconnected inside a transaction.
                                // Clean up the server and re-use it.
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
                                // Client idle in transaction timeout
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

                // The message will be forwarded to the server intact. We still would like to
                // parse it below to figure out what to do with it.

                // Safe to unwrap because we know this message has a certain length and has the code
                // This reads the first byte without advancing the internal pointer and mutating the bytes
                let code = *message.first().unwrap() as char;

                trace!("Client message: {}", code);

                // A reload may have changed what the plugins cover, or what
                // verifies identities, since the server was checked out; the
                // initial message was checked then. At Sync or Flush, a batch
                // bound before it is refused, as is an Execute of a portal
                // bound before it or of one a plugin answered before it.
                if !initial_message_processed
                    && matches!(code, 'Q' | 'P' | 'B' | 'E' | 'S' | 'H' | 'F')
                {
                    // Portals die with their transaction: none is open after
                    // a Sync or Query that left the server idle.
                    if after_sync && !server.in_transaction() {
                        self.bound_since_reload = None;
                    }
                    after_sync = matches!(code, 'Q' | 'S');
                    if self.follow_reload(&mut query_router) {
                        self.bound_since_reload = Some(FreshPortals::default());
                    }
                }

                // The tenant guard, the tenant parameter pgcat sets and whether
                // server text is withheld stay those of the pool the server was
                // checked out from. A session can't follow a reload that changes
                // them (one that turns on a plugin that withholds server text,
                // say), here or while it waited for the server: what it set
                // unguarded can't be trusted, and its replies would go out
                // unsanitized.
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
                                    // Refused, and answered without the server.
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
                            // Portals don't outlive the transaction.
                            self.portal_plans.clear();

                            // Report transaction executed statistics.
                            self.stats.transaction();
                            server
                                .stats()
                                .transaction(self.server_parameters.get_application_name());

                            // Release server back to the pool if we are in transaction mode.
                            // If we are in session mode, we keep the server until the client disconnects.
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

                    // Parse
                    // The query with placeholders is here, e.g. `SELECT * FROM users WHERE email = $1 AND active = $2`.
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

                    // Bind
                    // The placeholder's replacements are here, e.g. 'user@email.com' and 'true'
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

                    // Describe
                    // Command a client can issue to describe a previously prepared named statement.
                    'D' => {
                        if !self.discarding_extended_messages() {
                            self.buffer_describe(message).await?;
                        }
                    }

                    // Execute
                    // Execute a prepared statement prepared in `P` and bound in `B`.
                    'E' => {
                        if !self.discarding_extended_messages() {
                            self.buffer_execute(&query_router, message).await?;
                        }
                    }

                    // Close
                    // Close the prepared statement.
                    'C' => {
                        if !self.discarding_extended_messages() {
                            self.buffer_close(message)?;
                        }
                    }

                    // Flush
                    // asyncpg sends Parse → Describe → Flush during prepared statement
                    // initialization. We convert this to a Sync, then strip the resulting
                    // ReadyForQuery from the server response so the client never sees it.
                    'H' => {
                        debug!("Flush received, converting to Sync");

                        if self
                            .finish_batch_without_server(false, Some(&mut *server))
                            .await?
                        {
                            continue;
                        }

                        // Before the hooks, which may query the server.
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

                        // Inject a Sync message instead of the original Flush
                        self.buffer.put(&SYNC_BYTES[..]);

                        let mut should_send_to_server = true;

                        // If buffer contains only the Sync we just added, everything was
                        // handled from the prepared statement cache — no server round-trip needed.
                        if *self.buffer.first().unwrap() == b'S' {
                            should_send_to_server = false;
                            // Unlike Sync, Flush does NOT produce a ReadyForQuery for the client,
                            // so we do not enqueue one here.
                        }

                        // Send cached responses (e.g. ParseComplete from cache) to the client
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
                            // As at a Sync: a response hook failing mustn't leave
                            // the batch's writes committed.
                            self.begin_implicit_transaction(server).await?;
                            self.sending_statements(server);
                            self.send_server_message(server, &self.buffer, &address, &pool)
                                .await?;

                            // Receive responses, stripping the trailing ReadyForQuery that Sync
                            // produces but the client does not expect from a Flush.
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
                                    // Not the last chunk — forward as-is
                                    match write_all_flush(&mut self.write, &response).await {
                                        Ok(_) => (),
                                        Err(err) => {
                                            server.mark_bad(err.to_string().as_str());
                                            return Err(err);
                                        }
                                    };
                                } else {
                                    // Last chunk — strip trailing ReadyForQuery (6 bytes)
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
                                    // If response is exactly READY_FOR_QUERY_SIZE, it's just
                                    // ReadyForQuery — nothing to forward.
                                    break;
                                }
                            }

                            // pgcat's transaction stays open to the Sync, unless the
                            // client's own BEGIN made it the client's.
                            let (failed, client_began) = self.take_round_outcome();
                            if client_began {
                                self.implicit_transaction = false;
                            }

                            // A response hook failed: the client has its error. As after
                            // any error, the rest of the batch is ignored until Sync.
                            // As at a Sync (`finish_batch`), a transaction pgcat opened
                            // is rolled back, and the client's fails.
                            if failed {
                                self.fail_transaction(Some(&mut *server)).await?;
                                self.discard_until_sync = true;
                            }
                        }

                        self.buffer.clear();
                        // No transaction stats or pool release for Flush
                    }

                    // Sync
                    // Frontend (client) is asking for the query result now.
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

                        // Add the sync message
                        self.buffer.put(&message[..]);

                        let mut should_send_to_server = true;

                        // If we have just a sync message left (maybe after omitting sending some messages to the server) no need to send it to the server
                        // Unless a transaction pgcat opened at a Flush is open: the Sync ends it, and
                        // `finish_batch` commits it at the server's reply.
                        if *self.buffer.first().unwrap() == b'S' && !self.implicit_transaction {
                            should_send_to_server = false;
                            // queue up a ready for query message to send to the client, respecting the transaction state of the server
                            self.response_message_queue_buffer
                                .put(ready_for_query_status(server.transaction_status()));
                        }

                        // Send the replies pgcat gave itself ahead of every message the server
                        // answers; the others follow the server's replies (`splice_held_replies`).
                        if !self.response_message_queue_buffer.is_empty() {
                            if let Err(err) = write_all_flush(
                                &mut self.write,
                                &self.response_message_queue_buffer,
                            )
                            .await
                            {
                                // We might be in some kind of error/in between protocol state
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
                            // Portals don't outlive the transaction.
                            self.portal_plans.clear();

                            self.stats.transaction();
                            server
                                .stats()
                                .transaction(self.server_parameters.get_application_name());

                            // Release server back to the pool if we are in transaction mode.
                            // If we are in session mode, we keep the server until the client disconnects.
                            if self.transaction_mode && !server.in_copy_mode() {
                                break;
                            }
                        }
                    }

                    // CopyData. It is buffered and forwarded to the server
                    // once more than 8196 bytes have gathered.
                    'd' => {
                        self.buffer.put(&message[..]);

                        // Want to limit buffer size
                        if self.buffer.len() > 8196 {
                            // Forward the data to the server,
                            self.send_server_message(server, &self.buffer, &address, &pool)
                                .await?;
                            self.buffer.clear();
                        }
                    }

                    // CopyDone or CopyFail
                    // Copy is done, successfully or not.
                    'c' | 'f' => {
                        // We may already have some copy data in the buffer, add this message to buffer
                        self.buffer.put(&message[..]);

                        // The server answers an extended-protocol COPY's end at the
                        // client's next Sync, and runs what comes before that Sync in
                        // the COPY's batch: pgcat takes only the Sync.
                        let extended = std::mem::take(&mut self.copy_in_extended);
                        if extended {
                            // The COPY is still running on the server: the wait is bounded
                            // as the client's idleness is and as the statement is.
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

                        // Clear the buffer
                        self.buffer.clear();

                        // The rest of a simple Query can follow the COPY, so the reply
                        // can take more than one read. The client has its
                        // ReadyForQuery before the server is checked in.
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

                        // An extended COPY that fails before the server reads the
                        // client's first Sync, e.g. at a statement trigger, answers
                        // that Sync and then the one after CopyDone, each with a
                        // ReadyForQuery. pgcat can't tell which one this reply
                        // ended with, so the server may still owe one. It isn't
                        // checked in to answer another client's request with it.
                        if extended && failed {
                            server.mark_bad("an extended-protocol COPY failed, and its server may owe a ReadyForQuery");
                        }

                        // The same Query can start another COPY, which is
                        // still part of it and still needs the server.
                        if !server.in_transaction() && !server.in_copy_mode() {
                            self.stats.transaction();
                            server
                                .stats()
                                .transaction(self.server_parameters.get_application_name());

                            // Release server back to the pool if we are in transaction mode.
                            // If we are in session mode, we keep the server until the client disconnects.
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

                            // Release server back to the pool if we are in transaction mode.
                            if self.transaction_mode {
                                self.stats.idle();
                                break;
                            }
                        }
                    }

                    // Some unexpected message. We either did not implement the protocol correctly
                    // or this is not a Postgres client we're talking to.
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
                                    // Bad shard number, send error message to client.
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
