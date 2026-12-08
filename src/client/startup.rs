use crate::client_writer::ClientWriter;
use crate::errors::{ClientIdentifier, Error};
use crate::held_replies::HeldReplies;
use crate::identity::unreadable_session;
use bytes::{Buf, BufMut, BytesMut};
use futures::future::join_all;
use futures::FutureExt;
use log::{debug, error, info, trace, warn};
use std::collections::{HashMap, HashSet, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use tokio::io::{split, AsyncReadExt, BufReader, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::sync::broadcast::Receiver;
use tokio::sync::mpsc::Sender;

use crate::admin::generate_server_parameters_for_admin;
use crate::auth_passthrough::refetch_auth_hash;
use crate::config::{get_config, AuthType, PoolMode};
use crate::constants::*;
use crate::identity_label::IdentityLapse;
use crate::messages::*;
use crate::plugins::response::ResponseRewriter;
use crate::plugins::statement_plans::StatementPlans;
use crate::plugins::{BatchState, UNSUPPORTED};
use crate::pool::{get_pool, ClientServerMap};
use crate::server::{Server, ServerParameters};
use crate::sql_observer::Snap;
use crate::startup_settings::{self, StartupSettings};
use crate::stats::ClientStats;
use crate::tls::Tls;

use tokio_rustls::server::TlsStream;

use super::{Client, ClientConnectionType};

/// Runs a connected client's handler. A client that isn't an admin counts
/// toward the drain total while the handler runs, and the client is reported
/// disconnected when the handler fails. Both also happen when the handler
/// panics; the panic then continues.
pub(super) async fn handle_with_accounting(
    handle: impl std::future::Future<Output = Result<(), Error>>,
    admin: bool,
    stats: &ClientStats,
    drain: &Sender<i32>,
) -> Result<(), Error> {
    if !admin {
        let _ = drain.send(1).await;
    }

    let result = AssertUnwindSafe(handle).catch_unwind().await;

    if !admin {
        let _ = drain.send(-1).await;
    }

    match result {
        Ok(result) => {
            if result.is_err() {
                stats.disconnect();
            }
            result
        }
        Err(panic) => {
            stats.disconnect();
            std::panic::resume_unwind(panic)
        }
    }
}

/// Client entrypoint.
pub async fn client_entrypoint(
    mut stream: TcpStream,
    client_server_map: ClientServerMap,
    shutdown: Receiver<()>,
    drain: Sender<i32>,
    admin_only: bool,
    tls_certificate: Option<String>,
    log_client_connections: bool,
) -> Result<(), Error> {
    // Figure out if the client wants TLS or not.
    let addr = match stream.peer_addr() {
        Ok(addr) => addr,
        Err(err) => {
            return Err(Error::SocketError(format!(
                "Failed to get peer address: {:?}",
                err
            )));
        }
    };

    let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;

    match by(deadline, get_startup::<TcpStream>(&mut stream)).await {
        // Client requested a TLS connection.
        Ok((ClientConnectionType::Tls, _)) => {
            // TLS settings are configured, will setup TLS now.
            if tls_certificate.is_some() {
                debug!("Accepting TLS request");

                let mut yes = BytesMut::new();
                yes.put_u8(b'S');
                write_all(&mut stream, yes).await?;

                // Negotiate TLS.
                match by(
                    deadline,
                    startup_tls(stream, client_server_map, shutdown, admin_only),
                )
                .await
                {
                    Ok(mut client) => {
                        if log_client_connections {
                            info!("Client {:?} connected (TLS)", addr);
                        } else {
                            debug!("Client {:?} connected (TLS)", addr);
                        }

                        let admin = client.is_admin();
                        let stats = client.stats.clone();
                        handle_with_accounting(client.handle(), admin, &stats, &drain).await
                    }
                    Err(err) => Err(err),
                }
            }
            // TLS is not configured, we cannot offer it.
            else {
                // Rejecting client request for TLS.
                let mut no = BytesMut::new();
                no.put_u8(b'N');
                write_all(&mut stream, no).await?;

                // Attempting regular startup. Client can disconnect now
                // if they choose.
                match by(deadline, get_startup::<TcpStream>(&mut stream)).await {
                    // Client accepted unencrypted connection.
                    Ok((ClientConnectionType::Startup, bytes)) => {
                        let (read, write) = split(stream);

                        // Continue with regular startup.
                        match by(
                            deadline,
                            Client::startup(
                                read,
                                write,
                                addr,
                                bytes,
                                client_server_map,
                                shutdown,
                                admin_only,
                            ),
                        )
                        .await
                        {
                            Ok(mut client) => {
                                if log_client_connections {
                                    info!("Client {:?} connected (plain)", addr);
                                } else {
                                    debug!("Client {:?} connected (plain)", addr);
                                }

                                let admin = client.is_admin();
                                let stats = client.stats.clone();
                                handle_with_accounting(client.handle(), admin, &stats, &drain).await
                            }
                            Err(err) => Err(err),
                        }
                    }

                    Ok((ClientConnectionType::CancelQuery, bytes)) => {
                        let (read, write) = split(stream);
                        let mut client =
                            Client::cancel(read, write, addr, bytes, client_server_map, shutdown)
                                .await?;
                        client.handle().await
                    }

                    // Client probably disconnected rejecting our plain text connection.
                    Ok((ClientConnectionType::Tls, _)) => Err(Error::ProtocolSyncError(
                        "Bad postgres client (plain)".into(),
                    )),

                    Err(err) => Err(err),
                }
            }
        }

        // Client wants to use plain connection without encryption.
        Ok((ClientConnectionType::Startup, bytes)) => {
            let (read, write) = split(stream);

            // Continue with regular startup.
            match by(
                deadline,
                Client::startup(
                    read,
                    write,
                    addr,
                    bytes,
                    client_server_map,
                    shutdown,
                    admin_only,
                ),
            )
            .await
            {
                Ok(mut client) => {
                    if log_client_connections {
                        info!("Client {:?} connected (plain)", addr);
                    } else {
                        debug!("Client {:?} connected (plain)", addr);
                    }

                    let admin = client.is_admin();
                    let stats = client.stats.clone();
                    handle_with_accounting(client.handle(), admin, &stats, &drain).await
                }
                Err(err) => Err(err),
            }
        }

        // Client wants to cancel a query.
        Ok((ClientConnectionType::CancelQuery, bytes)) => {
            let (read, write) = split(stream);

            // Continue with cancel query request.
            match Client::cancel(read, write, addr, bytes, client_server_map, shutdown).await {
                Ok(mut client) => {
                    info!("Client {:?} issued a cancel query request", addr);

                    let admin = client.is_admin();
                    let stats = client.stats.clone();
                    handle_with_accounting(client.handle(), admin, &stats, &drain).await
                }

                Err(err) => Err(err),
            }
        }

        // Something failed, probably the socket.
        Err(err) => Err(err),
    }
}

/// The longest startup message body pgcat reads: Postgres's
/// `MAX_STARTUP_PACKET_LENGTH`.
pub(super) const MAX_STARTUP_BODY: usize = 10_000;

/// The longest password message body pgcat reads: Postgres's
/// `PG_MAX_AUTH_TOKEN_LENGTH`.
pub(super) const MAX_PASSWORD_BODY: usize = 65_535;

/// The body length a message's length word claims, if it's in `bodies`. The
/// word counts itself. It's the client's claim, read before authentication, so
/// it's bounded as Postgres bounds it.
pub(super) fn claimed_body(len: i32, bodies: std::ops::RangeInclusive<usize>) -> Option<usize> {
    let body = usize::try_from(len).ok()?.checked_sub(4)?;
    bodies.contains(&body).then_some(body)
}

/// How long a client has to connect: TLS, the startup message and
/// authentication. Postgres's `authentication_timeout` default.
pub(super) const STARTUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// `step`, if it finishes before `deadline`.
pub(super) async fn by<T>(
    deadline: tokio::time::Instant,
    step: impl std::future::Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    tokio::time::timeout_at(deadline, step)
        .await
        .unwrap_or_else(|_| {
            Err(Error::SocketError(format!(
                "client startup didn't finish within {}s",
                STARTUP_TIMEOUT.as_secs()
            )))
        })
}

/// Handle the first message the client sends.
pub(super) async fn get_startup<S>(
    stream: &mut S,
) -> Result<(ClientConnectionType, BytesMut), Error>
where
    S: tokio::io::AsyncRead + std::marker::Unpin + tokio::io::AsyncWrite,
{
    // Get startup message length.
    let len = match stream.read_i32().await {
        Ok(len) => len,
        Err(_) => return Err(Error::ClientBadStartup),
    };

    // The body starts with a 4-byte code.
    let body = match claimed_body(len, 4..=MAX_STARTUP_BODY) {
        Some(body) => body,
        None => return Err(Error::ClientBadStartup),
    };

    // Get the rest of the message.
    let mut startup = vec![0u8; body];
    match stream.read_exact(&mut startup).await {
        Ok(_) => (),
        Err(_) => return Err(Error::ClientBadStartup),
    };

    let mut bytes = BytesMut::from(&startup[..]);
    let code = bytes.get_i32();

    match code {
        // Client is requesting SSL (TLS).
        SSL_REQUEST_CODE => Ok((ClientConnectionType::Tls, bytes)),

        // Client wants to use plain text, requesting regular startup.
        PROTOCOL_VERSION_NUMBER => Ok((ClientConnectionType::Startup, bytes)),

        // Client is requesting to cancel a running query (plain text connection).
        CANCEL_REQUEST_CODE => Ok((ClientConnectionType::CancelQuery, bytes)),

        // Something else, probably something is wrong and it's not our fault,
        // e.g. badly implemented Postgres client.
        _ => Err(Error::ProtocolSyncError(format!(
            "Unexpected startup code: {}",
            code
        ))),
    }
}

/// Handle TLS connection negotiation.
pub async fn startup_tls(
    stream: TcpStream,
    client_server_map: ClientServerMap,
    shutdown: Receiver<()>,
    admin_only: bool,
) -> Result<Client<ReadHalf<TlsStream<TcpStream>>, WriteHalf<TlsStream<TcpStream>>>, Error> {
    // Negotiate TLS.
    let tls = Tls::new()?;
    let addr = match stream.peer_addr() {
        Ok(addr) => addr,
        Err(err) => {
            return Err(Error::SocketError(format!(
                "Failed to get peer address: {:?}",
                err
            )));
        }
    };

    let mut stream = match tls.acceptor.accept(stream).await {
        Ok(stream) => stream,

        // TLS negotiation failed.
        Err(err) => {
            error!("TLS negotiation failed: {:?}", err);
            return Err(Error::TlsError);
        }
    };

    // TLS negotiation successful.
    // Continue with regular startup using encrypted connection.
    match get_startup::<TlsStream<TcpStream>>(&mut stream).await {
        // Got good startup message, proceeding like normal except we
        // are encrypted now.
        Ok((ClientConnectionType::Startup, bytes)) => {
            let (read, write) = split(stream);

            Client::startup(
                read,
                write,
                addr,
                bytes,
                client_server_map,
                shutdown,
                admin_only,
            )
            .await
        }

        Ok((ClientConnectionType::CancelQuery, bytes)) => {
            let (read, write) = split(stream);
            Client::cancel(read, write, addr, bytes, client_server_map, shutdown).await
        }

        // Bad Postgres client.
        Ok((ClientConnectionType::Tls, _)) => {
            Err(Error::ProtocolSyncError("Bad postgres client (tls)".into()))
        }

        Err(err) => Err(err),
    }
}

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    pub fn is_admin(&self) -> bool {
        self.admin
    }

    /// Handle Postgres client startup after TLS negotiation is complete
    /// or over plain text.
    pub async fn startup(
        mut read: S,
        mut write: T,
        addr: std::net::SocketAddr,
        bytes: BytesMut, // The rest of the startup message.
        client_server_map: ClientServerMap,
        shutdown: Receiver<()>,
        admin_only: bool,
    ) -> Result<Client<S, T>, Error> {
        let parameters = parse_startup(bytes.clone())?;

        // This parameter is mandatory by the protocol.
        let username = match parameters.get("user") {
            Some(user) => user,
            None => {
                return Err(Error::ClientError(
                    "Missing user parameter on client startup".into(),
                ))
            }
        };

        let pool_name = match parameters.get("database") {
            Some(db) => db,
            None => username,
        };

        let application_name = match parameters.get("application_name") {
            Some(application_name) => application_name,
            None => "pgcat",
        };

        let client_identifier = ClientIdentifier::new(application_name, username, pool_name);

        let admin = ["pgcat", "pgbouncer"]
            .iter()
            .filter(|db| *db == pool_name)
            .count()
            == 1;

        if !admin && admin_only {
            // Kick any client that's not admin while we're in admin-only mode.
            debug!(
                "Rejecting non-admin connection to {} when in admin only mode",
                pool_name
            );
            fatal_response(
                &mut write,
                SHUTTING_DOWN,
                "terminating connection due to administrator command",
            )
            .await?;
            return Err(Error::ShuttingDown);
        }

        // Generate random backend ID and secret key
        let process_id: i32 = rand::random();
        let secret_key: i32 = rand::random();

        let mut prepared_statements_enabled = false;

        // Authenticate admin user.
        let (transaction_mode, mut server_parameters, tenant_guarded, tenant_parameter) = if admin {
            let config = get_config();
            // TODO: Add SASL support.
            // Perform MD5 authentication.
            match config.general.admin_auth_type {
                AuthType::Trust => (),
                AuthType::MD5 => {
                    let salt = md5_challenge(&mut write).await?;

                    let code = match read.read_u8().await {
                        Ok(p) => p,
                        Err(_) => {
                            return Err(Error::ClientSocketError(
                                "password code".into(),
                                client_identifier,
                            ))
                        }
                    };

                    // PasswordMessage
                    if code as char != 'p' {
                        return Err(Error::ProtocolSyncError(format!(
                            "Expected p, got {}",
                            code as char
                        )));
                    }

                    let body = match read.read_i32().await {
                        Ok(len) => claimed_body(len, 0..=MAX_PASSWORD_BODY),
                        Err(_) => None,
                    };
                    let body = match body {
                        Some(body) => body,
                        None => {
                            return Err(Error::ClientSocketError(
                                "password message length".into(),
                                client_identifier,
                            ))
                        }
                    };

                    let mut password_response = vec![0u8; body];

                    match read.read_exact(&mut password_response).await {
                        Ok(_) => (),
                        Err(_) => {
                            return Err(Error::ClientSocketError(
                                "password message".into(),
                                client_identifier,
                            ))
                        }
                    };

                    // Compare server and client hashes.
                    let password_hash = md5_hash_password(
                        &config.general.admin_username,
                        &config.general.admin_password,
                        &salt,
                    );

                    if password_hash != password_response {
                        let error =
                            Error::ClientGeneralError("Invalid password".into(), client_identifier);

                        warn!("{}", error);
                        authentication_failed(&mut write, username).await?;

                        return Err(error);
                    }
                }
            }
            (false, generate_server_parameters_for_admin(), false, None)
        }
        // Authenticate normal user.
        else {
            let pool = match get_pool(pool_name, username) {
                Some(pool) => pool,
                None => {
                    error_response(
                        &mut write,
                        &format!(
                            "No pool configured for database: {:?}, user: {:?}",
                            pool_name, username
                        ),
                    )
                    .await?;

                    return Err(Error::ClientGeneralError(
                        "Invalid pool name".into(),
                        client_identifier,
                    ));
                }
            };

            // Obtain the hash to compare, we give preference to that written in cleartext in config
            // if there is nothing set in cleartext and auth passthrough (auth_query) is configured, we use the hash obtained
            // when the pool was created. If there is no hash there, we try to fetch it one more time.
            match pool.settings.user.auth_type {
                AuthType::Trust => (),
                AuthType::MD5 => {
                    // Perform MD5 authentication.
                    // TODO: Add SASL support.
                    let salt = md5_challenge(&mut write).await?;

                    let code = match read.read_u8().await {
                        Ok(p) => p,
                        Err(_) => {
                            return Err(Error::ClientSocketError(
                                "password code".into(),
                                client_identifier,
                            ))
                        }
                    };

                    // PasswordMessage
                    if code as char != 'p' {
                        return Err(Error::ProtocolSyncError(format!(
                            "Expected p, got {}",
                            code as char
                        )));
                    }

                    let body = match read.read_i32().await {
                        Ok(len) => claimed_body(len, 0..=MAX_PASSWORD_BODY),
                        Err(_) => None,
                    };
                    let body = match body {
                        Some(body) => body,
                        None => {
                            return Err(Error::ClientSocketError(
                                "password message length".into(),
                                client_identifier,
                            ))
                        }
                    };

                    let mut password_response = vec![0u8; body];

                    match read.read_exact(&mut password_response).await {
                        Ok(_) => (),
                        Err(_) => {
                            return Err(Error::ClientSocketError(
                                "password message".into(),
                                client_identifier,
                            ))
                        }
                    };

                    let password_hash = if let Some(password) = &pool.settings.user.password {
                        Some(md5_hash_password(username, password, &salt))
                    } else {
                        if !get_config().is_auth_query_configured() {
                            authentication_failed(&mut write, username).await?;
                            return Err(Error::ClientAuthImpossible(username.into()));
                        }

                        let mut hash = (*pool.auth_hash.read()).clone();

                        if hash.is_none() {
                            warn!(
                                "Query auth configured \
                                  but no hash password found \
                                  for pool {}. Will try to refetch it.",
                                pool_name
                            );

                            match refetch_auth_hash(&pool).await {
                                Ok(fetched_hash) => {
                                    warn!(
                                        "Password for {}, obtained. Updating.",
                                        client_identifier
                                    );

                                    {
                                        let mut pool_auth_hash = pool.auth_hash.write();
                                        *pool_auth_hash = Some(fetched_hash.clone());
                                    }

                                    hash = Some(fetched_hash);
                                }

                                Err(err) => {
                                    authentication_failed(&mut write, username).await?;

                                    return Err(Error::ClientAuthPassthroughError(
                                        err.to_string(),
                                        client_identifier,
                                    ));
                                }
                            }
                        };

                        Some(md5_hash_second_pass(&hash.unwrap(), &salt))
                    };

                    // Once we have the resulting hash, we compare with what the client gave us.
                    // If they do not match and auth query is set up, we try to refetch the hash one more time
                    // to see if the password has changed since the pool was created.
                    //
                    // @TODO: we could end up fetching again the same password twice (see above).
                    if password_hash.unwrap() != password_response {
                        warn!(
                            "Invalid password {}, will try to refetch it.",
                            client_identifier
                        );

                        let fetched_hash = match refetch_auth_hash(&pool).await {
                            Ok(fetched_hash) => fetched_hash,
                            Err(err) => {
                                authentication_failed(&mut write, username).await?;

                                return Err(err);
                            }
                        };

                        let new_password_hash = md5_hash_second_pass(&fetched_hash, &salt);

                        // Ok password changed in server an auth is possible.
                        if new_password_hash == password_response {
                            warn!(
                                "Password for {}, changed in server. Updating.",
                                client_identifier
                            );

                            {
                                let mut pool_auth_hash = pool.auth_hash.write();
                                *pool_auth_hash = Some(fetched_hash);
                            }
                        } else {
                            authentication_failed(&mut write, username).await?;
                            return Err(Error::ClientGeneralError(
                                "Invalid password".into(),
                                client_identifier,
                            ));
                        }
                    }
                }
            }
            let transaction_mode = pool.settings.pool_mode == PoolMode::Transaction;
            prepared_statements_enabled =
                transaction_mode && pool.prepared_statement_cache.is_some();

            // If the pool hasn't been validated yet,
            // connect to the servers and figure out what's what.
            if !pool.validated() {
                match pool.validate().await {
                    Ok(_) => (),
                    Err(err) => {
                        error_response(
                            &mut write,
                            &format!(
                                "Pool down for database: {:?}, user: {:?}",
                                pool_name, username
                            ),
                        )
                        .await?;
                        return Err(Error::ClientError(format!("Pool down: {:?}", err)));
                    }
                }
            }

            (
                transaction_mode,
                pool.server_parameters(),
                pool.settings.tenant_guard.is_some(),
                pool.settings
                    .tenant_guard
                    .as_ref()
                    .map(|guard| guard.parameter().to_string()),
            )
        };

        // Update the parameters to merge what the application sent and what's originally on the server
        server_parameters.set_from_hashmap(&parameters, false);

        // The client's other startup parameters and `options` are settings too,
        // which Postgres would refuse the session for if they're wrong.
        let startup_settings = if admin {
            StartupSettings::default()
        } else {
            match StartupSettings::read(&parameters, tenant_parameter.as_deref()) {
                Ok(settings) => settings,
                Err((code, error)) => {
                    fatal_response(&mut write, code, &error).await?;
                    return Err(Error::ClientGeneralError(error, client_identifier));
                }
            }
        };
        for ignored in &startup_settings.ignored {
            warn!("Client {:?}: ignoring {}", addr, ignored);
        }
        for (name, value) in &startup_settings.tracked {
            server_parameters.set_param(name.clone(), value.clone(), false);
        }
        // The server reports these too: the client is told its own value,
        // as Postgres would, when pgcat can write it the way Postgres does.
        for (name, value) in &startup_settings.other {
            if let Some((key, value)) = startup_settings::reported(name, value) {
                if server_parameters.get(key).is_some() {
                    server_parameters.set_param(key.to_string(), value, true);
                }
            }
        }

        // These go to the server connection without passing the tenant guard, and
        // some change how Postgres reads the queries the guard checks.
        if tenant_guarded {
            if let Some(error) = unreadable_session(&server_parameters) {
                error_response_terminal(&mut write, &with_sqlstate(UNSUPPORTED, &error)).await?;
                return Err(Error::ClientGeneralError(error, client_identifier));
            }
        }

        debug!("Password authentication successful");

        auth_ok(&mut write).await?;
        write_all(&mut write, (&server_parameters).into()).await?;
        backend_key_data(&mut write, process_id, secret_key).await?;
        send_ready_for_query(&mut write).await?;

        trace!("Startup OK");
        let stats = Arc::new(ClientStats::new(
            process_id,
            application_name,
            username,
            pool_name,
            tokio::time::Instant::now(),
        ));

        Ok(Client {
            read: BufReader::new(read),
            write: ClientWriter::new(write),
            buffer: BytesMut::with_capacity(8196),
            response_message_queue_buffer: BytesMut::with_capacity(8196),
            held_replies: HeldReplies::default(),
            batch_parses: Vec::new(),
            batch_answered: 0,
            batch_deallocated_at: None,
            batch_errored: false,
            addr,
            cancel_mode: false,
            transaction_mode,
            process_id,
            secret_key,
            client_server_map,
            parameters: parameters.clone(),
            stats,
            admin,
            last_address_id: None,
            last_server_stats: None,
            connected_to_server: false,
            pool_name: pool_name.clone(),
            username: username.clone(),
            server_parameters,
            startup_settings,
            prepared_changes_settings: false,
            restore_pending: false,
            shutdown,
            drain_at: None,
            prepared_statements_enabled,
            extended_protocol_data_buffer: VecDeque::new(),
            scatter: None,
            distributed: None,
            checkout_failures: 0,
            local_statements: HashMap::new(),
            local_portals: HashMap::new(),
            verifier_generation: 0,
            identity_recheck: false,
            withhold_server_text: false,
            extended_protocol_error: None,
            discard_until_sync: false,
            copy_in_extended: false,
            statements: StatementPlans::default(),
            portal_plans: HashMap::new(),
            response_rewriter: ResponseRewriter::default(),
            implicit_transaction: false,
            transaction_enders: HashSet::new(),
            default_statements: HashSet::new(),
            binds_default: false,
            lock_releasers: HashSet::new(),
            enders_journal: Vec::new(),
            ending_binds: Vec::new(),
            releasing_binds: Vec::new(),
            batch_state: BatchState::default(),
            pools_generation: 0,
            identity: None,
            authorization: 0,
            identity_lapse: IdentityLapse::default(),
            tenant_may_change: false,
            sql_observed: false,
            observer: None,
            traces: None,
            parse_meta: Snap::Unparsed,
            portal_effects: HashMap::new(),
            pending_identity: Vec::new(),
            bound_since_reload: None,
            pending_session_reset: false,
            batch_begins: false,
            batch_control: None,
            batch_shard: None,
            query_plan: None,
        })
    }

    /// Handle cancel request.
    pub async fn cancel(
        read: S,
        write: T,
        addr: std::net::SocketAddr,
        mut bytes: BytesMut, // The rest of the startup message.
        client_server_map: ClientServerMap,
        shutdown: Receiver<()>,
    ) -> Result<Client<S, T>, Error> {
        let process_id = bytes.get_i32();
        let secret_key = bytes.get_i32();
        Ok(Client {
            read: BufReader::new(read),
            write: ClientWriter::new(write),
            buffer: BytesMut::with_capacity(8196),
            response_message_queue_buffer: BytesMut::with_capacity(8196),
            held_replies: HeldReplies::default(),
            batch_parses: Vec::new(),
            batch_answered: 0,
            batch_deallocated_at: None,
            batch_errored: false,
            addr,
            cancel_mode: true,
            transaction_mode: false,
            process_id,
            secret_key,
            client_server_map,
            parameters: HashMap::new(),
            stats: Arc::new(ClientStats::default()),
            admin: false,
            last_address_id: None,
            last_server_stats: None,
            connected_to_server: false,
            pool_name: String::from("undefined"),
            username: String::from("undefined"),
            server_parameters: ServerParameters::new(),
            startup_settings: StartupSettings::default(),
            prepared_changes_settings: false,
            restore_pending: false,
            shutdown,
            drain_at: None,
            prepared_statements_enabled: false,
            extended_protocol_data_buffer: VecDeque::new(),
            scatter: None,
            distributed: None,
            checkout_failures: 0,
            local_statements: HashMap::new(),
            local_portals: HashMap::new(),
            verifier_generation: 0,
            identity_recheck: false,
            withhold_server_text: false,
            extended_protocol_error: None,
            discard_until_sync: false,
            copy_in_extended: false,
            statements: StatementPlans::default(),
            portal_plans: HashMap::new(),
            response_rewriter: ResponseRewriter::default(),
            implicit_transaction: false,
            transaction_enders: HashSet::new(),
            default_statements: HashSet::new(),
            binds_default: false,
            lock_releasers: HashSet::new(),
            enders_journal: Vec::new(),
            ending_binds: Vec::new(),
            releasing_binds: Vec::new(),
            batch_state: BatchState::default(),
            pools_generation: 0,
            identity: None,
            authorization: 0,
            identity_lapse: IdentityLapse::default(),
            tenant_may_change: false,
            sql_observed: false,
            observer: None,
            traces: None,
            parse_meta: Snap::Unparsed,
            portal_effects: HashMap::new(),
            pending_identity: Vec::new(),
            bound_since_reload: None,
            pending_session_reset: false,
            batch_begins: false,
            batch_control: None,
            batch_shard: None,
            query_plan: None,
        })
    }

    /// Sends a Postgres CancelRequest to every server currently claimed by this client.
    pub(super) async fn cancel_claimed(&self) -> Result<(), Error> {
        let servers = {
            let guard = self.client_server_map.lock();

            match guard.get(&(self.process_id, self.secret_key)) {
                // Drop the mutex as soon as possible.
                // We found the servers the client is using for its query
                // that it wants to cancel.
                Some(servers) if !servers.is_empty() => servers.clone(),

                // The client doesn't know / got the wrong server,
                // we're closing the connection for security reasons.
                _ => return Ok(()),
            }
        };

        // Opens a new separate connection to each server, sends its
        // backend_id and secret_key and then closes it for security reasons.
        // No other interactions take place.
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
