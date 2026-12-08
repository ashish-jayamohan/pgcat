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
mod caller;
mod checkout;
mod cross_shard;
mod extended;
mod fan_out;
mod hooks;
mod message_loop;
mod planning;
mod refuse;
mod server_io;
mod startup;
#[cfg(test)]
mod tests;

use caller::{identity_row_description, next_id_row_description, IdentityAction};
pub use startup::{client_entrypoint, startup_tls};

/// Numbers the names pgcat gives the prepared statements it creates on
/// server connections (`PGCAT_<n>`, see `Parse::rewrite`), so that no two
/// statements get the same name.
pub static PREPARED_STATEMENT_COUNTER: Lazy<Arc<AtomicUsize>> =
    Lazy::new(|| Arc::new(AtomicUsize::new(0)));

/// Sync message: 'S' (1 byte) + length 4 (4 bytes big-endian) = 5 bytes.
/// Used to convert Flush messages into Sync messages before sending to the server.
const SYNC_BYTES: [u8; 5] = [b'S', 0, 0, 0, 4];

/// Size of a ReadyForQuery message: 'Z' (1) + length (4) + transaction status (1) = 6 bytes.
const READY_FOR_QUERY_SIZE: usize = 6;

/// The error a client gets when the pool's sharding function maps its
/// sharding key to no shard.
const NO_SHARD: &str = "the sharding function has no shard for the sharding key";

/// Type of connection received from client.
enum ClientConnectionType {
    Startup,
    Tls,
    CancelQuery,
}

/// The client state. One of these is created per client.
pub struct Client<S, T> {
    /// The reads are buffered (8K by default).
    read: BufReader<S>,

    /// We buffer the writes ourselves because we know the protocol
    /// better than a stock buffer.
    write: ClientWriter<T>,

    /// Internal buffer, where we place messages until we have to flush
    /// them to the backend.
    buffer: BytesMut,

    /// Used to buffer response messages to the client
    response_message_queue_buffer: BytesMut,

    /// Replies pgcat gives itself to messages of the batch being sent, held
    /// until the server has answered the messages before them.
    held_replies: HeldReplies,

    /// Parses in the current extended-protocol batch: `(position, client_name, sent_to_server)`.
    /// Used when `DEALLOCATE ALL` / `DISCARD ALL` completes mid-pipeline so
    /// statements parsed after it in the same batch are not wiped.
    batch_parses: Vec<(usize, String, bool)>,
    /// How many replies to the batch's messages the server has sent so far.
    batch_answered: usize,
    /// The value of `batch_answered` when a `DEALLOCATE ALL` or `DISCARD ALL`
    /// in the batch completed.
    batch_deallocated_at: Option<usize>,
    /// The server sent an ErrorResponse in reply to the batch. Postgres skips
    /// the rest of the batch up to the Sync after an error.
    batch_errored: bool,

    /// Address
    addr: std::net::SocketAddr,

    /// The client was started with the sole reason to cancel another running query.
    cancel_mode: bool,

    /// In transaction mode, the connection is released after each transaction.
    /// Session mode has slightly higher throughput per client, but lower capacity.
    transaction_mode: bool,

    /// For query cancellation, the client is given a random process ID and secret on startup.
    process_id: i32,
    secret_key: i32,

    /// Clients are mapped to servers while they use them. This allows a client
    /// to connect and cancel a query.
    client_server_map: ClientServerMap,

    /// Client parameters, e.g. user, client_encoding, etc.
    #[allow(dead_code)]
    parameters: HashMap<String, String>,

    /// Statistics related to this client
    stats: Arc<ClientStats>,

    /// Clients want to talk to admin database.
    admin: bool,

    /// Last address the client talked to.
    last_address_id: Option<usize>,

    /// Last server process stats we talked to.
    last_server_stats: Option<Arc<ServerStats>>,

    /// Connected to server
    connected_to_server: bool,

    /// Name of the server pool for this client (This comes from the database name in the connection string)
    pool_name: String,

    /// Postgres user for this client (This comes from the user in the connection string)
    username: String,

    /// Server startup and session parameters that we're going to track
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

    /// Used to notify clients about an impending shutdown
    shutdown: Receiver<()>,

    /// When a draining client disconnects. Each client picks its own time in
    /// the drain window, so clients don't all reconnect elsewhere at once.
    drain_at: Option<tokio::time::Instant>,

    /// Whether prepared statements are enabled for this client
    prepared_statements_enabled: bool,

    /// Mapping of client named prepared statement to rewritten parse messages

    /// Buffered extended protocol data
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

    /// Statements answered by pgcat itself (e.g. plugin intercepts),
    /// keyed by client statement name.
    local_statements: HashMap<String, LocalStatement>,

    /// Portals bound to local statements, keyed by portal name.
    local_portals: HashMap<String, LocalStatement>,

    /// Counts the reloads that changed what verifies identity tokens on the
    /// client's pool (`QueryRouter::verifier_key`). A cached `SET
    /// PGCAT_IDENTITY` verified with an older one is verified again.
    verifier_generation: u64,

    /// Such a reload came after the client's identity was verified: its
    /// token is verified again before the client's next statement runs
    /// (`recheck_identity`).
    identity_recheck: bool,
    /// The text of the server's errors and notices is withheld from the
    /// client: its query router's `withholds_server_text`, kept with the pool
    /// settings it plans with.
    withhold_server_text: bool,

    /// A message in the current extended protocol batch was rejected.
    /// The rest of the batch is discarded and the error is reported at Sync or Flush.
    extended_protocol_error: Option<String>,

    /// An error was already reported at Flush, ignore messages until Sync.
    discard_until_sync: bool,

    /// A COPY FROM STDIN began in an extended protocol batch. The server
    /// ignored that batch's Sync, so it answers CopyDone or CopyFail only at
    /// the client's next Sync.
    copy_in_extended: bool,

    /// Plugin plans for the client's prepared statements, and what to plan
    /// them again from.
    statements: StatementPlans,

    /// Portals bound to planned statements, keyed by portal name.
    portal_plans: HashMap<String, Arc<PortalPlan>>,

    /// Rewrites the server's replies for planned statements.
    response_rewriter: ResponseRewriter,

    /// pgcat opened a transaction around the batch being sent (it ends it).
    implicit_transaction: bool,

    /// Statements, by name, that end a transaction (COMMIT, ROLLBACK), or that
    /// pgcat couldn't parse, so might.
    transaction_enders: HashSet<String>,

    /// Prepared statements, by name, that set a setting to its default
    /// (`startup_settings::says_default`).
    default_statements: HashSet<String>,
    /// The batch binds one of `default_statements`.
    binds_default: bool,

    /// Those, and statements that release a transaction's locks without
    /// ending it (ROLLBACK TO SAVEPOINT).
    lock_releasers: HashSet<String>,

    /// Whether each statement the buffered batch parses was in
    /// `transaction_enders` and `lock_releasers` before, oldest first, to put
    /// back if the batch is rejected.
    enders_journal: Vec<(String, bool, bool)>,

    /// Where in the buffered batch Binds of such statements are.
    ending_binds: Vec<usize>,

    /// Where in the buffered batch Binds of `lock_releasers` are.
    releasing_binds: Vec<usize>,

    /// What the plugins' Bind hooks keep for the batch being run.
    batch_state: BatchState,

    /// `pool::pools_generation` when the client last looked at its pool's settings.
    pools_generation: u64,

    /// Caller identity set with `SET PGCAT_IDENTITY`. Lives on the client, not on
    /// the server connection, and is never sent to the server.
    identity: Option<Identity>,

    /// Counts the changes of what a planned Bind's hooks checked: the identity
    /// and the plugin configuration statements are planned with. A portal bound
    /// before one can't be executed after.
    authorization: u64,

    /// Why `identity` is None, for the SQL observer's labels only.
    identity_lapse: IdentityLapse,

    /// Statements about to be sent may change the tenant parameter: pgcat
    /// refused what it can tell sets it, and sets it again after them anyway.
    tenant_may_change: bool,

    /// The SQL observer already recorded the simple Query being handled
    /// (as an unparsed gap, at its admission). Whatever the query is run
    /// through again after a pool reload, it is recorded only once.
    sql_observed: bool,

    /// What the client's extended protocol messages let the SQL observer
    /// count. None unless the pool's observer is enabled.
    observer: Option<Box<ClientObserver>>,

    /// The client's statements that join a caller's trace. None unless
    /// statement tracing is on and the client sent a sampled one.
    traces: Option<Box<trace_context::ClientTraces>>,

    /// What the Parse being handled counts when its statement is executed.
    parse_meta: Snap,

    /// What the portals bound to the client's prepared statements do when
    /// executed, by name. Only portals with an effect are kept.
    portal_effects: HashMap<String, Effects>,

    /// Identity commands in the buffered batch, run once pgcat answers the batch
    /// (it must be answered by pgcat alone): where their reply goes in the
    /// batch, the command, and its statement.
    pending_identity: Vec<(usize, IdentityAction, LocalStatement)>,

    /// The buffered batch resets the session: the identity goes once it's sent.
    pending_session_reset: bool,

    /// The batch being sent executes a BEGIN: a transaction pgcat opened for
    /// it is then the client's (`take_round_outcome`).
    batch_begins: bool,

    /// What the buffered batch does to the transaction pgcat keeps on
    /// several shards (begin it, end it, or a savepoint, for example).
    batch_control: Option<Control>,

    /// The shard that the buffered batch's sharding keys map to.
    batch_shard: Option<usize>,

    /// The portals bound since a reload changed the plan in the transaction.
    /// The others were bound under the old plan: an Execute of one is refused,
    /// unless it runs an identity command, verified again. None until then.
    bound_since_reload: Option<FreshPortals>,

    /// Plan for the simple Query about to be sent.
    query_plan: Option<Arc<StatementPlan>>,
}

/// The portals bound since a reload: those the server bound, those the
/// buffered batch binds, and those the batch sent binds, until the server has
/// answered it.
#[derive(Default)]
struct FreshPortals {
    bound: HashSet<String>,
    batch: HashSet<String>,
    sent: HashSet<String>,
}

impl FreshPortals {
    /// The buffered batch goes to the server.
    fn send(&mut self) {
        self.sent.extend(self.batch.drain());
    }

    /// The server's reply to what was sent. An error drops the sent batch's
    /// Binds, as which of them ran isn't known; a ReadyForQuery after none
    /// keeps them. Binds still buffered wait for their batch's reply: a simple
    /// Query is sent without them.
    fn answered(&mut self, error: bool, ready_for_query: bool) {
        if error {
            self.sent.clear();
        }
        if ready_for_query {
            self.bound.extend(self.sent.drain());
        }
    }

    /// pgcat answered the buffered batch itself.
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

/// A statement pgcat answers without the server.
#[derive(Clone, Debug, Default)]
struct LocalStatement {
    /// Columns returned by Execute (in text format), or None for no rows.
    row_description: Option<RowDescription>,

    /// DataRows (in text format) and CommandComplete returned by Execute.
    execute_response: BytesMut,

    /// Identity command run on Execute, instead of returning `execute_response`.
    identity_command: Option<IdentityAction>,

    /// Set for `SELECT pgcat.next_id()`: each Execute returns a new id from
    /// these.
    ids: Option<&'static Ids>,

    /// The pool's plan generation when a plugin answered it, 0 for pgcat's
    /// own answers. Once the plugin configuration changed, its portals aren't
    /// executed: the plugin might answer otherwise now.
    planned_with: u64,

    /// The client's `verifier_generation` when its `SET` was verified.
    verified_with: u64,

    /// Result format codes, once bound to a portal.
    result_formats: Vec<i16>,
}

impl LocalStatement {
    /// Build from a simple query response (RowDescription, DataRows, CommandComplete,
    /// ReadyForQuery), e.g. what the intercept plugin returns.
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

    /// Copy of the statement bound to a portal with these result formats.
    fn bind(&self, result_formats: &[i16]) -> LocalStatement {
        LocalStatement {
            result_formats: result_formats.to_vec(),
            ..self.clone()
        }
    }

    /// RowDescription (or NoData) for a Describe. Statements are described with
    /// text formats, portals with the formats they were bound with.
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

    /// Convert DataRows produced in text format to the formats the portal was bound with.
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
    /// A gap event for the simple Query being handled, unless it was already
    /// recorded (see `sql_observed`).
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

    /// The server goes back to the pool: its portals are gone, and a simple
    /// Query or batch it was running, such as a COPY whose data it was still
    /// reading, gets no ReadyForQuery from it. Every check-in goes through here.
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

    /// Keep the client's observer state only while the pool observes.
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

/// Postgres SQLSTATE 26000 (`invalid_sql_statement_name`) for a Bind or
/// Describe targeting a prepared statement name that does not exist.
fn unknown_statement_error(name: &str) -> String {
    with_sqlstate(
        "26000",
        &format!("prepared statement \"{}\" does not exist", name),
    )
}

/// Extract the null-terminated command tag from a `CommandComplete` (`'C'`) frame.
fn command_complete_tag(frame: &[u8]) -> Option<&str> {
    let body = frame.get(5..)?;
    let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
    std::str::from_utf8(&body[..end]).ok()
}

impl<S, T> Drop for Client<S, T> {
    fn drop(&mut self) {
        let mut guard = self.client_server_map.lock();
        guard.remove(&(self.process_id, self.secret_key));

        // Dirty shutdown
        // TODO: refactor, this is not the best way to handle state management.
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

/// The session parameter pgcat sets to the client's tenant.
/// What a session holding its server keeps from the pool it was checked out
/// from: its tenant guard's parameter, and whether the text of the server's
/// replies is withheld (`withholds`).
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

/// BEGIN and START TRANSACTION.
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
