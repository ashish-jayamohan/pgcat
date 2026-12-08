//! Checking servers out of the pool for a client and giving them back,
//! including the servers of a transaction pgcat keeps on several shards.

use crate::errors::Error;
use crate::identity::Identity;
use bytes::BytesMut;
use futures::future::join_all;
use log::{debug, error, warn};

use crate::config::{Address, Role};
use crate::messages::*;
use crate::mirrors;
use crate::plugins::diagnostics::withhold_server_text;
use crate::plugins::UNSUPPORTED;
use crate::pool::{get_pool, ConnectionPool, PooledConnection, NOWHERE};
use crate::query_router::{Chose, QueryRouter, Route};
use crate::server::Server;
use crate::trace_context;

use super::{Client, NO_SHARD};

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// A server of `shard` for the client's message with this `code`. Outside
    /// a transaction pgcat keeps, this is `check_out`. In one, it is the
    /// server the transaction already holds on that shard; a shard the
    /// transaction hasn't reached yet joins it, its new server beginning the
    /// transaction as the others did. `beside` says the client holds other
    /// servers of the pool meanwhile, as a statement on several shards does.
    pub(super) async fn take(
        &mut self,
        query_router: &mut QueryRouter,
        pool: &ConnectionPool,
        shard: Option<usize>,
        code: u8,
        replanned: bool,
        beside: bool,
    ) -> Result<Option<(PooledConnection, Address)>, Error> {
        let Some(transaction) = &mut self.distributed else {
            let role = query_router.role();
            return self
                .check_out(query_router, pool, shard, role, code, replanned, beside)
                .await;
        };
        // A statement that names no shard runs on any shard already in the
        // transaction.
        let of_shard = |(_, address): &(PooledConnection, Address)| {
            shard.is_none_or(|shard| address.shard == shard)
        };
        if let Some(held) = transaction.held.iter().position(of_shard) {
            let (mut server, address) = transaction.held.swap_remove(held);
            self.attach(&mut server, &address);
            // The tenant parameter is set as at checkout, because statements
            // sent to several shards at once go to the servers directly.
            self.sync_tenant(&mut server, pool).await?;
            return Ok(Some((server, address)));
        }

        let joining = transaction.joining();
        let beside = beside || !transaction.held.is_empty();
        // The transaction may read what it wrote, so it runs on primaries.
        let primary = Some(Role::Primary);
        let Some((mut server, address)) = self
            .check_out(query_router, pool, shard, primary, code, replanned, beside)
            .await?
        else {
            return Ok(None);
        };
        let Some(mut error) = server.run_statement(&joining).await? else {
            return Ok(Some((server, address)));
        };
        // The shard couldn't join: its server refused one of the statements
        // the others ran (the BEGIN, a SET or a savepoint), for example a
        // setting it doesn't have. The server goes back to the pool.
        self.check_in(&mut server).await?;
        if self.withhold_server_text {
            withhold_server_text(&mut error);
        }
        let error = PgErrorMsg::parse(&error[5..])?;
        let error = with_sqlstate(&error.code, &error.message);
        match code {
            b'S' | b'H' => self.reject_batch(&error, code == b'S', None).await?,
            _ => self.refuse_query(&error, None).await?,
        }
        Ok(None)
    }

    /// The client's message is done with a server. Outside a transaction
    /// pgcat keeps, the server goes back to the pool. In one, the transaction
    /// keeps it, and the transaction is marked failed if the server is bad or
    /// no longer in a healthy transaction.
    pub(super) async fn give_back(
        &mut self,
        (mut server, address): (PooledConnection, Address),
    ) -> Result<(), Error> {
        let Some(transaction) = &mut self.distributed else {
            return self.check_in(&mut server).await;
        };
        // A server still in COPY would read the next statement as COPY data.
        if server.in_copy_mode() {
            server.mark_bad("kept while still in copy mode");
        }
        if server.is_bad() || server.transaction_status() != b'T' {
            self.write.transaction = Some(b'E');
        }
        transaction.held.push((server, address));
        Ok(())
    }

    /// Checks a server of `shard` with this `role` out of the pool for the
    /// client's message with this `code`, and prepares it for the client.
    /// Returns `None`, with the client already answered, if no server could
    /// be had or what was planned can no longer run. `beside` says the client
    /// holds another server of the pool, so a pause doesn't hold it up.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn check_out(
        &mut self,
        query_router: &mut QueryRouter,
        pool: &ConnectionPool,
        shard: Option<usize>,
        role: Option<Role>,
        code: u8,
        mut replanned: bool,
        beside: bool,
    ) -> Result<Option<(PooledConnection, Address)>, Error> {
        debug!("Waiting for connection from pool");
        if !self.admin {
            self.stats.waiting();
        }

        // Grab a server from the pool.
        let checkout = pool.get_beside(shard, role, &self.stats, beside);
        let (mut reference, address) = match checkout.await {
            Ok(conn) => {
                debug!("Got connection from pool");
                conn
            }
            Err(err) => {
                // Client is attempting to get results from the server,
                // but we were unable to grab a connection from the pool
                // We'll send back an error message and clean the extended
                // protocol buffer
                self.stats.idle();
                self.response_rewriter.reset();
                self.query_plan = None;

                // A sharding key that maps to no shard is not a failure to
                // get a server: retrying can't help, so it doesn't count
                // toward the checkout failure limit.
                let nowhere = matches!(err, Error::InvalidShardId(NOWHERE));
                if nowhere {
                    // Otherwise the statements after it without a key
                    // would stay on the key's shard, which doesn't exist.
                    query_router.set_shard(None, Chose::Nothing);
                }
                let error = match nowhere {
                    true => with_sqlstate(UNSUPPORTED, NO_SHARD),
                    false => with_sqlstate(
                        NO_SERVER_CONNECTION,
                        &format!("could not get connection from the pool - {}", err),
                    ),
                };
                match code {
                    // The buffered batch was not sent, so it is dropped: a
                    // later Sync must not run it. On Flush, as the server
                    // would, everything until the next Sync is ignored,
                    // and no ReadyForQuery is sent before it.
                    b'S' | b'H' => {
                        let sync = code == b'S';
                        if sync {
                            error!("Got Sync message but failed to get a connection from the pool");
                        }
                        self.reject_batch(&error, sync, None).await?;
                    }
                    // Extended messages buffered before a simple Query
                    // stay buffered: only the Query is refused.
                    b'Q' => {
                        trace_context::query_refused(
                            &mut self.traces,
                            &error,
                            &self.pool_name,
                            &self.username,
                        );
                        error_response(&mut self.write, &error).await?
                    }
                    // A function call, say, which has no span.
                    _ => error_response(&mut self.write, &error).await?,
                }

                error!(
                    "Could not get connection from pool: \
                    {{ \
                        pool_name: {:?}, \
                        username: {:?}, \
                        shard: {:?}, \
                        role: \"{:?}\", \
                        error: \"{:?}\" \
                    }}",
                    self.pool_name, self.username, shard, role, err
                );
                self.checkout_failures += u64::from(!nowhere);
                if let Some(limit) = pool.settings.checkout_failure_limit {
                    if self.checkout_failures >= limit {
                        error!(
                            "Checkout failure limit reached ({} / {}) - disconnecting client",
                            self.checkout_failures, limit
                        );
                        let error = format!(
                            "checkout failure limit reached ({} / {})",
                            self.checkout_failures, limit
                        );
                        // The session ends: extended messages still waiting
                        // for their Sync never run.
                        trace_context::refused(
                            &mut self.traces,
                            &with_sqlstate(NO_SERVER_CONNECTION, &error),
                            &self.pool_name,
                            &self.username,
                        );
                        fatal_response(&mut self.write, NO_SERVER_CONNECTION, &error).await?;
                        return Err(Error::ClientError(error));
                    }
                }
                return Ok(None);
            }
        };

        // What was planned before a reload changed the plugin configuration
        // (while the pool was paused, or the client waited for a server)
        // can't run.
        replanned |= self.follow_reload(query_router);
        // Nothing was sent on the server yet: it goes back to the pool.
        if (replanned && self.refuse_stale_plan(code).await?)
            || self.recheck_identity(query_router, code, None).await?
        {
            self.stats.idle();
            return Ok(None);
        }

        let server = &mut *reference;
        self.attach(server, &address);

        debug!(
            "Client {:?} talking to server {:?}",
            self.addr,
            server.address()
        );

        server
            .sync_parameters(&self.server_parameters, pool.settings.sync_application_name)
            .await?;
        let sync = server
            .sync_startup_settings(&self.startup_settings.other, &self.startup_settings.lenient)
            .await?;
        for (name, error) in sync.refused {
            let error = PgErrorMsg::parse(&error[5..])?;
            warn!(
                "Client {:?}: ignoring startup parameter \"{}\", which the server refused ({}: {})",
                self.addr, name, error.code, error.message
            );
            self.startup_settings.remove(&name);
        }
        if let Some(mut error) = sync.error {
            // Postgres would have refused the session at startup.
            if self.withhold_server_text {
                withhold_server_text(&mut error);
            }
            let error = PgErrorMsg::parse(&error[5..])?;
            fatal_response(&mut self.write, &error.code, &error.message).await?;
            return Err(Error::ClientError(error.message));
        }
        // The last user's statements may have changed the tenant parameter
        // without naming it (a function, view or default that sets it), so
        // it's set at every checkout, whatever pgcat set before.
        server.forget_tenant();
        self.sync_tenant(server, pool).await?;
        // From here the server's session is the client's: if an error returns
        // the server to the pool before its cleanup, the pool closes it.
        if !self.transaction_mode {
            server.hold_for_session();
        }

        Ok(Some((reference, address)))
    }

    /// The read that `message` checks a server out for, if the shadow shards
    /// (the shards the pool's rows are moving to) should read it too. That is
    /// a Query or a Sync whose statement one sharding key sent to one shard.
    pub(super) fn shadowed(
        &self,
        pool: &ConnectionPool,
        query_router: &QueryRouter,
        route: &Route,
        message: &BytesMut,
    ) -> Option<mirrors::Read> {
        // A transaction may read what it wrote, which the shadow shards don't
        // have.
        if self.distributed.is_some() {
            return None;
        }
        let shadow = pool.shadow.load_full()?;
        let tenant = self.identity.as_ref().and_then(Identity::tenant);
        let (key, prepared) = match message[0] {
            b'Q' => (query_router.read_key(route, None, tenant)?, Vec::new()),
            b'S' => mirrors::batch_read(
                &self.extended_protocol_data_buffer,
                &self.statements,
                query_router,
                tenant,
            )?,
            _ => return None,
        };
        Some(mirrors::Read {
            shadow,
            key,
            prepared,
            tenant: tenant.map(String::from),
            span: trace_context::pending(&self.traces),
            source: Default::default(),
        })
    }

    /// The client's message runs on `server`, at `address`.
    fn attach(&mut self, server: &mut Server, address: &Address) {
        // Server is assigned to the client in case the client wants to
        // cancel a query later.
        server.claim(self.process_id, self.secret_key);
        self.connected_to_server = true;

        // Update statistics
        self.stats.active();

        self.last_address_id = Some(address.id);
        self.last_server_stats = Some(server.stats());
    }

    /// The client's server goes back to the pool.
    pub(super) async fn check_in(&mut self, server: &mut Server) -> Result<(), Error> {
        // The server is no longer bound to us, we can't cancel its queries anymore.
        debug!("Releasing server back into the pool");

        // The server is unclaimed first, so a CancelRequest from the client
        // can't interrupt the cleanup.
        server.unclaim(self.process_id, self.secret_key);
        // A bad server is closed, which ends whatever it has open, so it
        // isn't cleaned up.
        if !server.is_bad() {
            server.checkin_cleanup().await?;
        }
        self.detach_server();

        server.stats().idle();
        self.connected_to_server = false;

        self.stats.idle();
        Ok(())
    }

    /// Retrieve connection pool, if it exists.
    /// Return an error to the client otherwise.
    pub(super) async fn get_pool(&mut self) -> Result<ConnectionPool, Error> {
        match get_pool(&self.pool_name, &self.username) {
            Some(pool) => Ok(pool),
            None => {
                error_response(
                    &mut self.write,
                    &format!(
                        "No pool configured for database: {}, user: {}",
                        self.pool_name, self.username
                    ),
                )
                .await?;

                Err(Error::ClientError(format!(
                    "Invalid pool name {{ username: {}, pool_name: {}, application_name: {} }}",
                    self.username,
                    self.pool_name,
                    self.server_parameters.get_application_name()
                )))
            }
        }
    }

    /// Release the server from the client: it can't cancel its queries anymore.
    pub fn release(&self) {
        let mut guard = self.client_server_map.lock();
        guard.remove(&(self.process_id, self.secret_key));
    }

    /// Sends a CancelRequest to every server that the client with this
    /// client's process ID and secret key holds. That is the client itself
    /// after a statement timeout, or the client named by a cancel request.
    pub(super) async fn cancel_claimed(&self) -> Result<(), Error> {
        let servers = {
            let guard = self.client_server_map.lock();

            match guard.get(&(self.process_id, self.secret_key)) {
                // Drop the mutex as soon as possible.
                Some(servers) if !servers.is_empty() => servers.clone(),

                // No client has this key, or it holds no server. As in
                // Postgres, nothing is sent back.
                _ => return Ok(()),
            }
        };

        // As the protocol requires, each CancelRequest goes on a new
        // connection to the server, with the server's own process ID and
        // secret key, and nothing else is sent on it.
        let cancels =
            servers
                .into_iter()
                .map(|(process_id, secret_key, address, port)| async move {
                    Server::cancel(&address, port, process_id, secret_key).await
                });
        let mut result = Ok(());
        for outcome in join_all(cancels).await {
            if let Err(err) = outcome {
                result = Err(err);
            }
        }
        result
    }
}
