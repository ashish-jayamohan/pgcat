//! Client connections. Each connection gets a `Client`, which speaks the
//! Postgres frontend/backend protocol to the client the way a Postgres server
//! would, and relays the client's statements to server connections taken from
//! the pool.
//!
//! This file holds the client's state and a few helpers that every part uses.
//! The rest is split by what it does:
//!
//! - `startup`: accepting a connection, TLS, authentication, and cancel
//!   requests.
//! - `message_loop`: the loop that reads each client message and acts on it.
//! - `checkout`: taking a server connection from the pool and giving it back.
//! - `planning`: routing statements and running the query plugins on them.
//! - `hooks`: the plugin hooks that run as statements are sent, and the
//!   transaction pgcat opens around a batch that runs them.
//! - `extended`: buffering the extended-protocol messages (Parse, Bind,
//!   Describe, Execute, Close) until a Sync or Flush.
//! - `batch`: sending a buffered batch to the server, or answering it without
//!   one.
//! - `server_io`: sending to the server and relaying its replies.
//! - `refuse`: refusing a statement or a batch with an error.
//! - `identity`: the `PGCAT_IDENTITY` commands, the tenant guard, and the rows
//!   pgcat answers itself.
//! - `cross_shard`: the transaction pgcat keeps open on several shards. Its
//!   commit uses two-phase commit, described in `crate::two_phase`.
//! - `scatter`: statements and COPYs sent to several shards at once, whose
//!   replies pgcat merges.

use crate::client_writer::ClientWriter;
use crate::errors::Error;
use crate::held_replies::HeldReplies;
use crate::identity::{Identity, TenantGuard};
use bytes::{BufMut, BytesMut};
use once_cell::sync::Lazy;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{atomic::AtomicUsize, Arc};
use tokio::io::BufReader;
use tokio::sync::broadcast::Receiver;

use crate::codec::convert;
use crate::config::get_idle_client_in_transaction_timeout;
use crate::distributed::{Control, Distributed};
use crate::identity_label::IdentityLapse;
use crate::messages::*;
use crate::next_id::Ids;
use crate::plugins::response::{PortalPlan, ResponseRewriter};
use crate::plugins::statement_plans::{Effects, StatementPlans};
use crate::plugins::{BatchState, StatementPlan, PLUGIN_FAILED};
use crate::pool::{ClientServerMap, PoolSettings};
use crate::query_router::QueryRouter;
use crate::scatter::Plan;
use crate::server::ServerParameters;
use crate::sql::{ast::TransactionStmtKind as Transaction, Statement};
use crate::sql_observer::{ClientObserver, Gap, QueryAdmission, Snap};
use crate::startup_settings::StartupSettings;
use crate::stats::{ClientStats, ServerStats};
use crate::trace_context;

mod batch;
mod checkout;
mod cross_shard;
mod extended;
mod hooks;
mod identity;
mod message_loop;
mod planning;
mod refuse;
mod scatter;
mod server_io;
mod startup;
#[cfg(test)]
mod tests;

use identity::{identity_row_description, next_id_row_description, IdentityAction};
pub use startup::{client_entrypoint, startup_tls};

/// Numbers the names pgcat gives the prepared statements it creates on
/// server connections (`PGCAT_<n>`, see `Parse::rewrite`), so that no two
/// statements get the same name.
pub static PREPARED_STATEMENT_COUNTER: Lazy<Arc<AtomicUsize>> =
    Lazy::new(|| Arc::new(AtomicUsize::new(0)));

/// A Sync message: the type byte 'S' and the length 4 (big-endian), with no
/// body. pgcat sends it to the server in place of a client's Flush.
const SYNC_BYTES: [u8; 5] = [b'S', 0, 0, 0, 4];

/// The size of a ReadyForQuery message: the type byte 'Z', a 4-byte length,
/// and the 1-byte transaction status.
const READY_FOR_QUERY_SIZE: usize = 6;

/// The error a client gets when the pool's sharding function maps its
/// sharding key to no shard.
const NO_SHARD: &str = "the sharding function has no shard for the sharding key";

/// What the first message of a new connection asks for: a normal startup,
/// TLS, or the cancellation of another connection's query.
enum ClientConnectionType {
    Startup,
    Tls,
    CancelQuery,
}

/// The state of one client connection.
pub struct Client<S, T> {
    /// The client's side of the connection, read through a buffer.
    read: BufReader<S>,

    /// The client's side of the connection, for writing. `ClientWriter`
    /// also records whether something sent to a server for the client is
    /// still waiting for its ReadyForQuery.
    write: ClientWriter<T>,

    /// Messages for the server, collected until they are sent.
    buffer: BytesMut,

    /// Replies for the client that pgcat produced itself, sent ahead of the
    /// server's reply to the same batch.
    response_message_queue_buffer: BytesMut,

    /// Replies pgcat gives itself to messages of the batch being sent, held
    /// until the server has answered the messages before them.
    held_replies: HeldReplies,

    /// The Parses of the current extended-protocol batch, as `(position,
    /// client's statement name, sent to the server)`. When a `DEALLOCATE ALL`
    /// or `DISCARD ALL` completes in the middle of the batch, the statements
    /// parsed after it are kept (see `observe_deallocate_in_reply`).
    batch_parses: Vec<(usize, String, bool)>,
    /// How many replies to the batch's messages the server has sent so far.
    batch_answered: usize,
    /// The value of `batch_answered` when a `DEALLOCATE ALL` or `DISCARD ALL`
    /// in the batch completed.
    batch_deallocated_at: Option<usize>,
    /// The server sent an ErrorResponse in reply to the batch. Postgres skips
    /// the rest of the batch up to the Sync after an error.
    batch_errored: bool,

    /// The client's network address.
    addr: std::net::SocketAddr,

    /// The connection was opened only to cancel another connection's query.
    cancel_mode: bool,

    /// In transaction mode, the connection is released after each transaction.
    /// Session mode has slightly higher throughput per client, but lower capacity.
    transaction_mode: bool,

    /// The process ID and secret key pgcat gives the client at startup
    /// (BackendKeyData). A cancel request names a client by these two.
    process_id: i32,
    secret_key: i32,

    /// Which server each client is using, so that a cancel request from a
    /// client can be sent on to its server.
    client_server_map: ClientServerMap,

    /// The parameters of the client's startup message, such as user and
    /// client_encoding.
    #[allow(dead_code)]
    parameters: HashMap<String, String>,

    /// This client's statistics.
    stats: Arc<ClientStats>,

    /// The client connected to pgcat's admin database.
    admin: bool,

    /// The id of the address of the last server the client used.
    last_address_id: Option<usize>,

    /// The statistics of the last server the client used.
    last_server_stats: Option<Arc<ServerStats>>,

    /// The client holds a server connection.
    connected_to_server: bool,

    /// The pool's name: the database name the client connected with.
    pool_name: String,

    /// The user name the client connected with.
    username: String,

    /// The server parameters of the client's session (ParameterStatus),
    /// updated as servers report changes.
    server_parameters: ServerParameters,

    /// The settings the client connected with, which its server connections
    /// are given.
    startup_settings: StartupSettings,

    /// The client prepared a statement that may change its startup settings
    /// (`startup_settings::may_change`).
    prepared_changes_settings: bool,

    /// The client's statements returned settings to the server connection's
    /// defaults: its startup settings are set again at the next idle point.
    restore_pending: bool,

    /// Tells the client that pgcat is shutting down.
    shutdown: Receiver<()>,

    /// When a draining client disconnects. Each client picks its own time in
    /// the drain window, so clients don't all reconnect elsewhere at once.
    drain_at: Option<tokio::time::Instant>,

    /// pgcat keeps the client's prepared statements and prepares them on
    /// each server connection the client uses. This is on in transaction mode
    /// when the pool has a prepared statement cache
    /// (`prepared_statements_cache_size`).
    prepared_statements_enabled: bool,

    /// The extended-protocol messages buffered until the next Sync or Flush.
    extended_protocol_data_buffer: VecDeque<ExtendedProtocolData>,

    /// How the buffered batch runs on every shard, if a Bind of it has to,
    /// or why it can't.
    scatter: Option<Result<Plan, &'static str>>,

    /// The transaction pgcat keeps open for the client on several shards.
    /// The client began it where its statements may go to any shard. `write`
    /// holds the transaction status the client is told.
    distributed: Option<Distributed>,

    /// How many times in a row the pool had no server for the client.
    checkout_failures: u64,

    /// Prepared statements that pgcat answers itself, such as those a plugin
    /// intercepts, by the client's statement name.
    local_statements: HashMap<String, LocalStatement>,

    /// Portals bound to local statements, keyed by portal name.
    local_portals: HashMap<String, LocalStatement>,

    /// Counts the reloads that changed what verifies identity tokens on the
    /// client's pool (`QueryRouter::verifier_key`). A prepared `SET
    /// PGCAT_IDENTITY` that was verified before the latest such reload is
    /// verified again.
    verifier_generation: u64,

    /// Such a reload came after the client's identity was verified, so its
    /// token is verified again before the client's next statement runs
    /// (`recheck_identity`).
    identity_recheck: bool,

    /// The text of the server's errors and notices is withheld from the
    /// client. It is the query router's `withholds_server_text`, taken
    /// together with the pool settings the router plans with.
    withhold_server_text: bool,

    /// A message in the current extended-protocol batch was refused. The rest
    /// of the batch is discarded, and the error is sent at the Sync or Flush.
    extended_protocol_error: Option<String>,

    /// An error was already sent at a Flush, so messages are ignored until the
    /// next Sync, as Postgres does after an error.
    discard_until_sync: bool,

    /// A COPY FROM STDIN began in an extended-protocol batch. The server
    /// ignores a Sync while in COPY mode, so it answers the CopyDone or
    /// CopyFail only at the client's next Sync.
    copy_in_extended: bool,

    /// The plugins' plans for the client's prepared statements, and what
    /// each is planned again from after a reload.
    statements: StatementPlans,

    /// Portals bound to planned statements, keyed by portal name.
    portal_plans: HashMap<String, Arc<PortalPlan>>,

    /// Rewrites the server's replies for planned statements.
    response_rewriter: ResponseRewriter,

    /// pgcat opened a transaction around the batch being sent, and will end
    /// it.
    implicit_transaction: bool,

    /// Prepared statements, by name, that end a transaction (such as COMMIT
    /// or ROLLBACK), or that pgcat couldn't parse and so might.
    transaction_enders: HashSet<String>,

    /// Prepared statements, by name, that set a setting to its default
    /// (`startup_settings::says_default`).
    default_statements: HashSet<String>,
    /// The batch binds one of `default_statements`.
    binds_default: bool,

    /// The statements in `transaction_enders`, and the statements that
    /// release a transaction's locks without ending it (ROLLBACK TO
    /// SAVEPOINT).
    lock_releasers: HashSet<String>,

    /// For each statement the buffered batch parses, oldest first: whether
    /// it was in `transaction_enders` and in `lock_releasers` before. If the
    /// batch is refused, both sets are put back as they were.
    enders_journal: Vec<(String, bool, bool)>,

    /// Where in the buffered batch the Binds of `transaction_enders` are.
    ending_binds: Vec<usize>,

    /// Where in the buffered batch Binds of `lock_releasers` are.
    releasing_binds: Vec<usize>,

    /// The state the plugins' Bind hooks keep for the batch being run.
    batch_state: BatchState,

    /// The value of `pool::pools_generation` when the client last read its
    /// pool's settings.
    pools_generation: u64,

    /// The caller's identity, set with `SET PGCAT_IDENTITY`. It belongs to the
    /// client, not to a server connection, and is never sent to the server.
    identity: Option<Identity>,

    /// Counts the changes to what a planned Bind's hooks checked: the
    /// identity, and the plugin configuration that statements are planned
    /// with. A portal bound before such a change is not executed after it.
    authorization: u64,

    /// Why `identity` is None. Only the SQL observer's labels use it.
    identity_lapse: IdentityLapse,

    /// The statements about to be sent may change the tenant parameter.
    /// pgcat refuses the statements it can tell set it, and sets it again
    /// after these anyway.
    tenant_may_change: bool,

    /// The SQL observer already recorded the simple Query being handled, as
    /// an unparsed gap when it was admitted. If the query is handled again
    /// after a pool reload, it is still recorded only once.
    sql_observed: bool,

    /// The SQL observer's state for this client's extended-protocol
    /// messages. None unless the pool's observer is enabled.
    observer: Option<Box<ClientObserver>>,

    /// The client's statements that are part of a caller's trace. None
    /// unless statement tracing is on and the client sent a sampled
    /// statement.
    traces: Option<Box<trace_context::ClientTraces>>,

    /// What the SQL observer records for the statement of the Parse being
    /// handled, each time that statement is executed.
    parse_meta: Snap,

    /// The effects of executing the portals bound to the client's prepared
    /// statements, by portal name. Portals without effects are not kept.
    portal_effects: HashMap<String, Effects>,

    /// The identity commands in the buffered batch, as (where the reply goes
    /// in the batch, the command, its statement). They run when pgcat answers
    /// the batch, which pgcat must answer without a server.
    pending_identity: Vec<(usize, IdentityAction, LocalStatement)>,

    /// The buffered batch resets the session, so the identity is cleared once
    /// the batch is sent.
    pending_session_reset: bool,

    /// The batch being sent executes a BEGIN, so a transaction pgcat opened
    /// for the batch becomes the client's (see `take_round_outcome`).
    batch_begins: bool,

    /// What the buffered batch does to the transaction pgcat keeps on
    /// several shards (begin it, end it, or a savepoint, for example).
    batch_control: Option<Control>,

    /// The shard that the buffered batch's sharding keys map to.
    batch_shard: Option<usize>,

    /// The portals bound since a reload changed the plan during the
    /// transaction. The other portals were bound under the old plan, so an
    /// Execute of one is refused, unless it runs an identity command, which is
    /// verified again. None until such a reload.
    bound_since_reload: Option<FreshPortals>,

    /// The plan for the simple Query about to be sent.
    query_plan: Option<Arc<StatementPlan>>,
}

/// The portals bound since a reload, in three sets: those the server has
/// bound (`bound`), those the buffered batch binds (`batch`), and those the
/// batch already sent binds (`sent`), until the server has answered it.
#[derive(Default)]
struct FreshPortals {
    bound: HashSet<String>,
    batch: HashSet<String>,
    sent: HashSet<String>,
}

impl FreshPortals {
    /// The buffered batch is sent to the server.
    fn send(&mut self) {
        self.sent.extend(self.batch.drain());
    }

    /// Records the server's reply to what was sent. An error drops the sent
    /// batch's Binds, because which of them ran isn't known. A ReadyForQuery
    /// without an error before it keeps them. Binds still buffered wait for
    /// their own batch's reply, because a simple Query is sent without them.
    fn answered(&mut self, error: bool, ready_for_query: bool) {
        if error {
            self.sent.clear();
        }
        if ready_for_query {
            self.bound.extend(self.sent.drain());
        }
    }

    /// Records that pgcat answered the buffered batch itself.
    fn answered_locally(&mut self) {
        self.bound.extend(self.batch.drain());
    }
}

/// The reasons a statement for every shard, or for several, is refused.
const NEEDS_EVERY_ROW: &str = "the statement needs the rows of every shard together, which a client gets in the UTF8 client encoding, from a pgcat built with the `datafusion` feature";
const NOT_ALONE: &str = "a statement for every shard has to be sent alone, with no plugin hooks, outside session mode and outside a transaction that didn't begin with a BEGIN sent alone as a simple query";
const NOT_ONE_EXECUTE: &str = "a prepared statement for every shard has to be bound once and executed once, in a batch of its own that ends with that Execute and Sync, with no plugin hooks, outside session mode and outside a transaction that didn't begin with a BEGIN sent alone as a simple query";
const NOT_ROWS_WITH_KEYS: &str = "an INSERT for several shards has to be of rows (VALUES), each with its sharding key as a value or a parameter, in a column list";
const NOT_AN_INTEGER: &str = "a LIMIT or an OFFSET of a statement for every shard has to be an integer: a parameter of it is sent as the text of one, or in binary as an int2, int4 or int8";
const NOT_WITH_LISTS: &str = "a prepared statement that pgcat merges the shards' rows for, or answers itself, can't have its IN lists sent as arrays (`normalize_in_lists`)";
const NOT_COPY_ROWS: &str = "a COPY for several shards has to be of rows from the client (FROM STDIN) in the text or the CSV format and the UTF8 client encoding, in a simple query, with the sharding key in a column list, and no option but FORMAT, DELIMITER, QUOTE, ESCAPE and HEADER";
const NOT_SIMPLE_COPY: &str =
    "a COPY of the client's data for several shards has to be a simple query";
const SHARD_FAILED: &str = "another shard failed";
/// The SQLSTATE `internal_error`, sent when some shards committed and
/// another didn't.
const PARTLY_COMMITTED: &str = "XX000";
/// Why a statement in a transaction pgcat keeps on several shards is
/// refused.
const NOT_ON_EVERY_SHARD: &str = "in a transaction on several shards, BEGIN, COMMIT, ROLLBACK, savepoints and SET have to be sent alone, and it can't be prepared or chained";
/// Why statements sent together for several shards are refused.
const ANOTHER_SHARD: &str = "statements sent together run on one shard, and so does a transaction that didn't begin with a BEGIN sent alone: these are for another";
const ABORTED: &str =
    "current transaction is aborted, commands ignored until end of transaction block";
const SHARD_LOST: &str =
    "a shard's part of the transaction is lost: the transaction can only be rolled back";
const COMMIT_LOST: &str =
    "a shard lost its part of the transaction: it is rolled back on every shard";
/// Why a function call (the protocol's fast-path interface, which large
/// objects use) is refused.
const CALL_NO_SHARD: &str =
    "a function call runs on one shard, and none is chosen: choose one with SET SHARD or SET SHARDING KEY";
const CALL_UNCHECKED: &str =
    "a function call can't be checked by the pool's plugins or tenant guard";
const CALL_ON_SHARDS: &str = "a function call can't run in a transaction on several shards";
/// The SQLSTATE `transaction_rollback`.
const ROLLED_BACK: &str = "40000";
const POOL_CHANGED: &str = "the pool changed in a reload during the transaction: connect again";
/// The SQLSTATE `in_failed_sql_transaction`.
const IN_FAILED_TRANSACTION: &str = "25P02";
/// The SQLSTATE `invalid_savepoint_specification`.
const NO_SAVEPOINT: &str = "3B001";
/// The SQLSTATE `idle_in_transaction_session_timeout`.
const IDLE_IN_TRANSACTION: &str = "25P03";
/// The least amount of COPY data, in bytes, that pgcat collects for a shard
/// before sending it. The last piece may be smaller.
const COPY_DATA: usize = 8192;

/// A prepared statement, or a portal bound to one, that pgcat answers
/// without a server.
#[derive(Clone, Debug, Default)]
struct LocalStatement {
    /// The columns an Execute returns, in text format, or None if it returns
    /// no rows.
    row_description: Option<RowDescription>,

    /// The DataRows, in text format, and the CommandComplete an Execute
    /// returns.
    execute_response: BytesMut,

    /// An identity command that an Execute runs, in place of returning
    /// `execute_response`.
    identity_command: Option<IdentityAction>,

    /// Set for `SELECT pgcat.next_id()`: each Execute returns a new id from
    /// these.
    ids: Option<&'static Ids>,

    /// The pool's plan generation when a plugin answered the statement, or 0
    /// when pgcat answers it. Once the plugin configuration has changed, its
    /// portals are not executed, because the plugin might answer differently.
    planned_with: u64,

    /// The client's `verifier_generation` when the statement's `SET
    /// PGCAT_IDENTITY` was verified.
    verified_with: u64,

    /// The result format codes of the Bind, once bound to a portal.
    result_formats: Vec<i16>,
}

impl LocalStatement {
    /// Builds a statement from the reply to a simple Query (RowDescription,
    /// DataRows, CommandComplete, ReadyForQuery), such as the reply the
    /// intercept plugin returns.
    fn from_simple_query_response(response: &BytesMut) -> Result<LocalStatement, Error> {
        let mut statement = LocalStatement::default();

        for message in split_messages(response)? {
            match message[0] {
                b'T' if statement.row_description.is_none() => {
                    statement.row_description = Some(message[..].try_into()?)
                }
                b'D' => statement.execute_response.put(message),
                b'C' => {
                    statement.execute_response.put(message);
                    break;
                }
                _ => (),
            }
        }

        Ok(statement)
    }

    /// A statement that runs an identity command.
    fn identity(command: IdentityAction) -> LocalStatement {
        LocalStatement {
            row_description: match command {
                IdentityAction::Show => Some(
                    identity_row_description()[..]
                        .try_into()
                        .expect("valid RowDescription"),
                ),
                _ => None,
            },
            identity_command: Some(command),
            ..Default::default()
        }
    }

    /// The statement `SELECT pgcat.next_id()`.
    fn next_id(ids: &'static Ids) -> LocalStatement {
        LocalStatement {
            row_description: Some(
                next_id_row_description()[..]
                    .try_into()
                    .expect("valid RowDescription"),
            ),
            ids: Some(ids),
            ..Default::default()
        }
    }

    /// A copy of the statement, bound to a portal with these result formats.
    fn bind(&self, result_formats: &[i16]) -> LocalStatement {
        LocalStatement {
            result_formats: result_formats.to_vec(),
            ..self.clone()
        }
    }

    /// The reply to a Describe: a RowDescription, or NoData. A statement is
    /// described with text formats, and a portal with the formats it was bound
    /// with.
    fn describe(&self) -> BytesMut {
        match self.row_description {
            Some(ref description) => {
                let mut description = description.clone();
                let formats = column_formats(&self.result_formats, description.fields.len());
                for (field, format) in description.fields.iter_mut().zip(formats) {
                    field.format = format;
                }
                BytesMut::from(&description)
            }
            None => no_data(),
        }
    }

    /// Converts DataRows from text format to the formats the portal was bound
    /// with.
    fn encode_rows(&self, response: BytesMut) -> Result<BytesMut, Error> {
        let description = match self.row_description {
            Some(ref description) if self.result_formats.iter().any(|f| *f != 0) => description,
            _ => return Ok(response),
        };

        let formats = column_formats(&self.result_formats, description.fields.len());
        let mut encoded = BytesMut::with_capacity(response.len());

        for message in split_messages(&response)? {
            if message[0] != b'D' {
                encoded.put(message);
                continue;
            }

            let mut row: DataRow = message[..].try_into()?;
            for ((value, field), format) in
                row.values.iter_mut().zip(&description.fields).zip(&formats)
            {
                if let Some(text) = value {
                    *value = Some(convert(field.type_oid, text, 0, *format)?.into());
                }
            }
            encoded.put(BytesMut::from(&row));
        }

        Ok(encoded)
    }
}

impl<S, T> Client<S, T>
where
    S: tokio::io::AsyncRead + std::marker::Unpin,
    T: tokio::io::AsyncWrite + std::marker::Unpin,
{
    /// Records a gap event in the SQL observer for the simple Query being
    /// handled, unless it was already recorded (see `sql_observed`).
    fn observe_gap(&mut self, query_router: &QueryRouter, gap: Gap) {
        if !self.sql_observed {
            query_router
                .pool_settings()
                .sql_observer
                .gap(gap, self.caller());
            if let Some(observer) = self.observer.as_deref_mut() {
                observer.admit_query(QueryAdmission::Unparsed);
            }
        }
    }

    /// Tells the SQL observer and the trace that the server went back to the
    /// pool. Its portals are gone, and a simple Query or batch it was running,
    /// such as a COPY whose data it was still reading, gets no ReadyForQuery
    /// from it. Every check-in calls this.
    fn detach_server(&mut self) {
        if let Some(observer) = self.observer.as_deref_mut() {
            observer.server_released();
        }
        trace_context::server_detached(&mut self.traces);
    }

    /// Whether nothing on the client side needs a query's parsed statements
    /// (neither the SQL observer nor tracing), so the router may route the
    /// query by its shape (`QueryRouter::route_by_shape`).
    fn routes_by_shape(&self) -> bool {
        self.observer.is_none() && self.traces.is_none()
    }

    /// Creates or drops the client's SQL observer state, to match whether the
    /// pool's observer is enabled.
    fn refresh_observer(&mut self, query_router: &QueryRouter) {
        let enabled = query_router.pool_settings().sql_observer.enabled();
        match (enabled, self.observer.is_some()) {
            (true, false) => {
                let observer = if self.prepared_statements_enabled {
                    ClientObserver::cached()
                } else {
                    ClientObserver::new()
                };
                self.observer = Some(Box::new(observer));
            }
            (false, true) => self.observer = None,
            _ => (),
        }
    }
}

/// The error for a statement planned with the plugins or the shards the pool
/// had before a reload or a cutover. The statement was not run, so the client
/// can send it again.
fn stale_plan_error() -> String {
    with_sqlstate(
        PLUGIN_FAILED,
        "the pool's configuration changed after the statement was planned, send it again",
    )
}

/// The error Postgres sends, SQLSTATE 26000 (`invalid_sql_statement_name`),
/// for a Bind or Describe that names a prepared statement that does not exist.
fn unknown_statement_error(name: &str) -> String {
    with_sqlstate(
        "26000",
        &format!("prepared statement \"{}\" does not exist", name),
    )
}

/// The command tag of a CommandComplete ('C') message, which is a
/// null-terminated string.
fn command_complete_tag(frame: &[u8]) -> Option<&str> {
    let body = frame.get(5..)?;
    let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
    std::str::from_utf8(&body[..end]).ok()
}

impl<S, T> Drop for Client<S, T> {
    fn drop(&mut self) {
        let mut guard = self.client_server_map.lock();
        guard.remove(&(self.process_id, self.secret_key));

        // The client went away while it held a server, without a check-in,
        // so the server's statistics are set to idle here.
        if self.connected_to_server {
            if let Some(stats) = self.last_server_stats.as_ref() {
                stats.idle();
            }
        }
    }
}

/// The kind of a transaction control statement, if it is one.
fn transaction(statement: &Statement) -> Option<Transaction> {
    match statement {
        Statement::TransactionStmt(statement) => Some(statement.kind()),
        _ => None,
    }
}

/// Whether the SQL is `DEALLOCATE ALL` or `DISCARD ALL`, which drop every
/// prepared statement of the session.
fn drops_statements(sql: &str) -> bool {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    sql.eq_ignore_ascii_case("DEALLOCATE ALL") || sql.eq_ignore_ascii_case("DISCARD ALL")
}

/// COMMIT, END, ROLLBACK and ABORT end the transaction, and so does PREPARE
/// TRANSACTION. COMMIT PREPARED and ROLLBACK PREPARED end a prepared
/// transaction. ROLLBACK TO SAVEPOINT does not end one.
fn is_transaction_end(statement: &Statement) -> bool {
    matches!(
        transaction(statement),
        Some(
            Transaction::TransStmtCommit
                | Transaction::TransStmtRollback
                | Transaction::TransStmtPrepare
                | Transaction::TransStmtCommitPrepared
                | Transaction::TransStmtRollbackPrepared
        )
    )
}

/// What a session that keeps its server holds on to from the pool the server
/// was checked out from: the tenant guard's session parameter, and whether
/// the text of the server's errors and notices is withheld (`withholds`).
fn held_settings(settings: &PoolSettings, withholds: bool) -> (Option<&str>, bool) {
    (
        settings.tenant_guard.as_ref().map(TenantGuard::parameter),
        withholds,
    )
}

/// How long a client may idle in a transaction.
fn idle_in_transaction() -> tokio::time::Duration {
    match get_idle_client_in_transaction_timeout() {
        0 => tokio::time::Duration::MAX,
        timeout => tokio::time::Duration::from_millis(timeout),
    }
}

/// Whether the statement is BEGIN or START TRANSACTION.
fn is_transaction_begin(statement: &Statement) -> bool {
    matches!(
        transaction(statement),
        Some(Transaction::TransStmtBegin | Transaction::TransStmtStart)
    )
}

/// Whether the statement releases locks: the end of a transaction releases
/// all of its locks, and ROLLBACK TO SAVEPOINT those taken since the
/// savepoint.
fn is_lock_release(statement: &Statement) -> bool {
    is_transaction_end(statement)
        || transaction(statement) == Some(Transaction::TransStmtRollbackTo)
}
