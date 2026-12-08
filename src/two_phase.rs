//! Two-phase commit for a transaction that pgcat has open on several shards,
//! so that either every shard commits or none does. It is used when the
//! pool's `two_phase_commit` setting is on.
//!
//! # Roles
//!
//! One shard's transaction is the decider; the others are participants. The
//! decider is the last entry of the `writers` slice that every function here
//! takes. Each participant ends its part with `PREPARE TRANSACTION`, after
//! which Postgres keeps the transaction on disk, still able to commit or roll
//! back, even if the connection or the server goes away. The decider is never
//! prepared: whether its plain `COMMIT` succeeded is the decision for all of
//! them.
//!
//! # Order of operations
//!
//! 1. `decide` sends the decider an INSERT of a new random id, with the pool's
//!    name, into the `DECISIONS` table, creating the table first if it is
//!    missing. The row is part of the decider's transaction.
//! 2. `decided` reads the decider's reply and builds the decision's name,
//!    `pgcat_<decider shard>_<system identifier>_<database oid>_<id>`. If
//!    the INSERT failed, there is no decision and no participant is prepared.
//! 3. `prepare` sends each participant
//!    `PREPARE TRANSACTION '<name>_<participant shard>'`. It does not wait for
//!    the reply.
//! 4. `commit` reads the participants' replies to their PREPAREs. If one
//!    failed, or the client's write had failed, the decider is sent
//!    `ROLLBACK`; otherwise it is sent `COMMIT`.
//! 5. `commit` then sends every participant `COMMIT PREPARED` or
//!    `ROLLBACK PREPARED`, to match the decider. If every `COMMIT PREPARED`
//!    succeeded, it deletes the decision's row.
//!
//! The decision becomes durable when the decider's `COMMIT` succeeds: from
//! then on its row is in `DECISIONS`. If the decider's transaction rolls back
//! for any reason, the row is never there. The id is random and is never used
//! again, so a row can't be mistaken for another transaction's decision. A
//! transaction id wouldn't do: one is given again when a shard crashes before
//! it commits.
//!
//! # Where the client runs these steps
//!
//! For a transaction the client began (`BEGIN` across shards), everything
//! happens at the client's `COMMIT`, in `Client::end_transaction`
//! (`src/client/cross_shard.rs`): `several_wrote` checks that more than one
//! shard wrote and moves a shard that wrote to the end to decide, then
//! `decide`, `decided` and `prepare` run in order, and `Client::end` calls
//! `commit`.
//!
//! For a single statement that writes on several shards outside such a
//! transaction, the steps are spread over `Client::ask` and `Client::scatter`
//! (`src/client/fan_out.rs`). `ask` sends every shard `BEGIN`, and sends the
//! decider `decide` right after its BEGIN, before any shard's part. Once the
//! first parts are sent, it reads the replies to the BEGINs and to `decide`
//! (`decided`). It sends each participant `prepare` right behind its part,
//! and counts the replies still to be read. For a COPY, `scatter` sends the
//! PREPAREs after the end of the copy data instead. `scatter` then calls
//! `Client::end`, which calls `commit`. If the pool's statement timeout
//! expires in `ask` after the decision was made, or, for a COPY, once the
//! PREPAREs are being sent but before `commit` runs, `scatter` calls `abort`,
//! which reads the replies still in flight and rolls back the decider and the
//! prepared participants. If it expires while a COPY's data is being sent,
//! after the decision was made, the servers are only marked bad: closing them
//! rolls back their open transactions, and nothing is prepared.
//!
//! # Timeouts
//!
//! With the pool's statement timeout, `commit` gives up waiting for a
//! participant's PREPARE reply: that server is closed and its query
//! cancelled, the decider and the other participants roll back, and the
//! client gets SQLSTATE `57014`, unless the client's write had failed, in
//! which case it already has that error. If that participant did prepare,
//! recovery rolls it back. If the timeout expires while the decider's
//! `COMMIT` is running, the decider is closed, the client gets SQLSTATE
//! `40003` (the outcome is unknown), and the participants are sent nothing:
//! recovery ends them as the decider's outcome says.
//!
//! # Recovery
//!
//! `start_recovery` runs `recover` on the primary of every shard of every pool
//! with `two_phase_commit`, when pgcat starts and every `RECOVERY_PERIOD`
//! after. `recover` lists the transactions named `pgcat_...` that the pool's
//! user prepared in the pool's database. For each, it asks the shards of the
//! pool in turn, since the decider's shard number may have changed: only the
//! database whose system identifier and oid are in the name answers. That
//! database runs, in a transaction it then rolls back, an INSERT of the
//! decision's id that does nothing on conflict. A conflict means the decider
//! committed, and the prepared transaction is committed. No conflict means the
//! decider's transaction ended without committing, and the prepared
//! transaction is rolled back. While the decider's transaction is still open,
//! the INSERT waits for it, for at most a second (`lock_timeout`), and the
//! prepared transaction is left for a later pass.
//!
//! What recovery does for a pgcat or connection lost at each point:
//!
//! - Before any PREPARE completed, nothing is prepared: Postgres rolls back
//!   the open transactions when their connections close.
//! - After some participants prepared, but before the decider's `COMMIT`:
//!   the decider's transaction rolls back when its connection closes, so the
//!   row is not there, and recovery rolls the prepared participants back.
//! - After the decider's `COMMIT`, before every `COMMIT PREPARED`: the row is
//!   there, and recovery commits the participants still prepared.
//! - After every `COMMIT PREPARED`, before the row is deleted: nothing is left
//!   prepared, and the row stays in `DECISIONS`, unused.
//!
//! A prepared transaction that recovery can't end (its name doesn't parse, no
//! shard answers, or ending it fails) holds its locks. It is logged as a
//! warning once two passes in a row have left it, because a single pass may
//! see one that a live `commit` is still ending, and it is counted in
//! `unresolved_counts` for the metrics.

use bytes::BytesMut;
use futures::future::join_all;
use log::{info, warn};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

use crate::config::Address;
use crate::errors::Error;
use crate::messages::{error_message, simple_query, split_messages, with_sqlstate, PgErrorMsg};
use crate::pool::{get_all_pools, ConnectionPool, PooledConnection};
use crate::server::parse_query_message;

/// The SQLSTATE `query_canceled`, which Postgres returns for a statement
/// timeout or a cancel request.
const STATEMENT_TIMEOUT: &str = "57014";
/// The SQLSTATE `statement_completion_unknown`, sent to the client when the
/// decider's `COMMIT` timed out, so pgcat can't tell whether it committed.
const OUTCOME_UNKNOWN: &str = "40003";
/// The message sent with `OUTCOME_UNKNOWN`.
const COMMIT_TIMEOUT_UNKNOWN: &str =
    "statement timeout while committing; transaction outcome unknown";

/// How often recovery looks for prepared transactions to end.
const RECOVERY_PERIOD: Duration = Duration::from_secs(10);

/// The table where each decider writes the id of its decision, with the
/// pool's name.
pub const DECISIONS: &str = "public.pgcat_decisions";

/// Creates `DECISIONS` if it doesn't exist. It doesn't use
/// `CREATE TABLE IF NOT EXISTS`, which a user without the privilege to create
/// tables can't run even when the table exists. If two transactions create
/// the table at the same time, the second fails on the catalog's unique index
/// once the first commits, and the error is ignored because the table now
/// exists. If the table still doesn't exist, another object has the name,
/// and that error is raised.
const DECISIONS_TABLE: &str = "DO $$ BEGIN \
    IF to_regclass('public.pgcat_decisions') IS NULL THEN \
    CREATE TABLE public.pgcat_decisions (id uuid PRIMARY KEY, pool text NOT NULL); \
    END IF; \
    EXCEPTION WHEN unique_violation OR duplicate_table OR duplicate_object THEN \
    IF to_regclass('public.pgcat_decisions') IS NULL THEN RAISE; END IF; END $$";

/// The oid of the current database, which no other database in the same
/// cluster has.
const DATABASE: &str = "(SELECT oid FROM pg_database WHERE datname = current_database())";

/// Whether the current transaction has written anything: Postgres assigns a
/// transaction id only once a transaction writes.
const WROTE: &str = "SELECT txid_current_if_assigned() IS NOT NULL";

/// The names of the transactions that the current user prepared in the
/// current database through pgcat.
const PREPARED: &str = "SELECT gid FROM pg_prepared_xacts \
    WHERE left(gid, 6) = 'pgcat_' AND owner = current_user AND database = current_database()";

/// Whether more than one of `servers`, each in a transaction, has written.
/// The last server that wrote is moved to the end of `servers`, so that it
/// is the decider: a transaction that only read may be read only, and then
/// can't write the decision. With one writer or none, two-phase commit isn't
/// needed.
pub async fn several_wrote(servers: &mut [(PooledConnection, Address)]) -> Result<bool, Error> {
    for (server, _) in servers.iter_mut() {
        server.send(&simple_query(WROTE)).await?;
    }
    let mut wrote = Vec::new();
    for (server, _) in servers.iter_mut() {
        wrote.push(server.reply_rows().await? == ["t"]);
    }
    let Some(decider) = wrote.iter().rposition(|wrote| *wrote) else {
        return Ok(false);
    };
    servers.swap(decider, servers.len() - 1);
    Ok(wrote.iter().filter(|wrote| **wrote).count() > 1)
}

/// Sends the decider, the last of `writers`, the INSERT of a new decision id
/// into `DECISIONS`, creating the table first if needed. The reply is read
/// by `decided`.
pub async fn decide(writers: &mut [(PooledConnection, Address)]) -> Result<(), Error> {
    let Some((decider, address)) = writers.last_mut() else {
        return Ok(());
    };
    let id = Uuid::from_u128(rand::random());
    let pool = address.pool_name.replace('\'', "''");
    let deciding = format!(
        "{DECISIONS_TABLE}; INSERT INTO {DECISIONS} VALUES ('{id}', '{pool}') \
        RETURNING (SELECT system_identifier FROM pg_control_system()), {DATABASE}, id"
    );
    decider.send(&simple_query(&deciding)).await
}

/// Reads the decider's reply to `decide`. Returns the decision's name,
/// `pgcat_<shard>_<system identifier>_<database oid>_<id>`, or the
/// decider's error if it couldn't write the decision.
pub async fn decided(
    writers: &mut [(PooledConnection, Address)],
) -> Result<Result<String, BytesMut>, Error> {
    let Some((decider, address)) = writers.last_mut() else {
        return Err(Error::ProtocolSyncError("no shard to decide".into()));
    };
    let mut reply = BytesMut::new();
    loop {
        reply.extend_from_slice(&decider.recv(None).await?);
        if !decider.is_data_available() {
            break;
        }
    }
    let messages = split_messages(&reply)?;
    if let Some(error) = messages.iter().find(|m| m[0] == b'E') {
        return Ok(Err(error.clone()));
    }
    // The reply to the DO block that creates the table comes first; the
    // INSERT's row comes after it.
    let mut rows: BytesMut = messages
        .into_iter()
        .skip_while(|m| m[0] != b'T')
        .flatten()
        .collect();
    let deciding = parse_query_message(&mut rows).await?.join("_");
    Ok(Ok(format!("pgcat_{}_{}", address.shard, deciding)))
}

/// Sends `writer`, unless it is the decider, `PREPARE TRANSACTION` under the
/// decision `name`, to run after what it was already sent. The reply is read
/// by `commit`.
pub async fn prepare(
    writers: &mut [(PooledConnection, Address)],
    writer: usize,
    name: &str,
) -> Result<(), Error> {
    let participants = writers
        .split_last_mut()
        .map_or(&mut [][..], |(_, rest)| rest);
    let Some((server, address)) = participants.get_mut(writer) else {
        return Ok(());
    };
    let prepare = format!("PREPARE TRANSACTION '{name}_{}'", address.shard);
    server.send(&simple_query(&prepare)).await
}

/// Runs `future` until `deadline`, returning `Ok(None)` if the deadline
/// passes first.
async fn with_deadline<T>(
    deadline: Option<Instant>,
    future: impl Future<Output = Result<T, Error>>,
) -> Result<Option<T>, Error> {
    match deadline {
        Some(deadline) => match tokio::time::timeout_at(deadline, future).await {
            Ok(result) => result.map(Some),
            Err(_) => Ok(None),
        },
        None => future.await.map(Some),
    }
}

/// Commits the transactions of `writers`, whose participants were sent
/// `prepare` under the decision `name`, or rolls all of them back. They roll
/// back if a write `failed`, in which case the client already has the error,
/// or if a shard can't prepare or the decider can't commit, in which case
/// that error is returned.
///
/// If `timeout` expires while a participant prepares, every shard rolls back
/// and the error has SQLSTATE `57014`. If it expires while the decider's
/// `COMMIT` is running, the prepared participants are left for `recover` and
/// the error has SQLSTATE `40003`.
pub async fn commit(
    writers: &mut [(PooledConnection, Address)],
    name: &str,
    failed: bool,
    timeout: Option<Duration>,
) -> Result<Option<BytesMut>, Error> {
    let Some(((decider, _), participants)) = writers.split_last_mut() else {
        return Ok(None);
    };
    let deadline = timeout.map(|t| Instant::now() + t);
    let mut error = None;
    let replies: Vec<Result<Option<BytesMut>, Error>> =
        join_all(participants.iter_mut().map(|(server, _)| async move {
            match with_deadline(deadline, server.reply()).await? {
                Some(reply) => Ok(reply),
                None => {
                    server.mark_bad("statement timeout while preparing transaction");
                    let _ = server.cancel_query().await;
                    Ok(Some(error_message(&with_sqlstate(
                        STATEMENT_TIMEOUT,
                        "pool statement timeout",
                    ))))
                }
            }
        }))
        .await;
    for reply in replies {
        error = error.or(reply?);
    }
    if failed || error.is_some() {
        decider.query("ROLLBACK").await?;
    } else {
        match with_deadline(deadline, decider.run_statement("COMMIT")).await? {
            Some(reply) => error = reply,
            None => {
                decider.mark_bad("statement timeout while committing transaction");
                return Ok(Some(error_message(&with_sqlstate(
                    OUTCOME_UNKNOWN,
                    COMMIT_TIMEOUT_UNKNOWN,
                ))));
            }
        }
    }

    // A participant that isn't ended here is ended by `recover`. One that
    // didn't prepare has rolled back already, and has nothing to end.
    let end = match failed || error.is_some() {
        true => "ROLLBACK PREPARED",
        false => "COMMIT PREPARED",
    };
    // Once every participant has committed, no recovery needs the decision,
    // so its row is deleted. Otherwise the row is kept, because recovery
    // can't tell which shards took part and so can't tell when it is no
    // longer needed.
    if each(participants, end, name).await && end == "COMMIT PREPARED" {
        let id = name.rsplit('_').next().unwrap_or_default();
        let forget = format!("DELETE FROM {DECISIONS} WHERE id = '{id}'");
        let _ = decider.query(&forget).await;
    }
    Ok(error.filter(|_| !failed))
}

/// The longest `abort` waits for the shards to reply and roll back, before
/// leaving prepared transactions to `recover`.
const ABORT_TIMEOUT: Duration = Duration::from_secs(2);

/// Rolls back the decider and any transactions that `writers` prepared under
/// `name`, after a statement timed out before `commit` ran. `pending[i]` is
/// the number of replies writer `i` still has to send (its cancelled
/// statement, a queued `PREPARE TRANSACTION`, or both). They are read first,
/// so that `ROLLBACK PREPARED` can run on the same connection once Postgres
/// has handled the cancel. A participant still prepared after
/// `ABORT_TIMEOUT` is rolled back by `recover`, because the decider never
/// commits.
pub async fn abort(writers: &mut [(PooledConnection, Address)], name: &str, pending: &[usize]) {
    let Some(((decider, _), participants)) = writers.split_last_mut() else {
        return;
    };
    let deadline = Some(Instant::now() + ABORT_TIMEOUT);
    let decider_pending = pending.last().copied().unwrap_or(0);
    let decider_abort = async {
        for _ in 0..decider_pending {
            if !matches!(with_deadline(deadline, decider.reply()).await, Ok(Some(_))) {
                return;
            }
        }
        let _ = with_deadline(deadline, decider.query("ROLLBACK")).await;
    };
    let participants_abort = join_all(participants.iter_mut().enumerate().map(
        |(i, (server, address))| async move {
            let replies = pending.get(i).copied().unwrap_or(0);
            if replies == 0 {
                return;
            }
            for _ in 0..replies {
                if !matches!(with_deadline(deadline, server.reply()).await, Ok(Some(_))) {
                    return;
                }
            }
            let rollback = format!("ROLLBACK PREPARED '{name}_{}'", address.shard);
            while let Ok(Some(Some(error))) =
                with_deadline(deadline, server.run_statement(&rollback)).await
            {
                if PgErrorMsg::parse(&error)
                    .map(|e| e.code != STATEMENT_TIMEOUT)
                    .unwrap_or(true)
                {
                    break;
                }
            }
        },
    ));
    futures::future::join(decider_abort, participants_abort).await;
}

/// Sends each of `participants`, all at once, `end` (`COMMIT PREPARED` or
/// `ROLLBACK PREPARED`) for the transaction it prepared under `name`.
/// Returns whether all of them ended. The decision has been made by then, so
/// a statement stopped by a cancel, which the client may send to every
/// shard, is run again. A server that was closed is skipped.
async fn each(participants: &mut [(PooledConnection, Address)], end: &str, name: &str) -> bool {
    let ended = participants.iter_mut().map(|(server, address)| async move {
        if server.is_bad() {
            return Ok(false);
        }
        let prepared = format!("{end} '{name}_{}'", address.shard);
        while let Some(error) = server.run_statement(&prepared).await? {
            if PgErrorMsg::parse(&error)?.code != STATEMENT_TIMEOUT {
                return Ok(false);
            }
        }
        Ok::<_, Error>(true)
    });
    let ended = join_all(ended).await;
    ended.iter().all(|ended| matches!(ended, Ok(true)))
}

/// The query that asks whether the decision for the prepared transaction
/// `name` was to commit, `t` or `f`, or `None` if `name` isn't in the form
/// pgcat gives. The query returns a row only in the database the decision
/// was made in, found by its system identifier and oid rather than by shard
/// number, since a shard's number may have changed. It inserts the
/// decision's id, which makes it wait for a decider that is still open, and
/// so must run in a transaction that is rolled back.
fn deciding(name: &str) -> Option<String> {
    let parts = name.strip_prefix("pgcat_")?.split('_');
    let [shard, cluster, database, id, participant] = parts.collect::<Vec<_>>()[..] else {
        return None;
    };
    shard.parse::<usize>().ok()?;
    let cluster: i64 = cluster.parse().ok()?;
    let database: u32 = database.parse().ok()?;
    let id: Uuid = id.parse().ok()?;
    participant.parse::<usize>().ok()?;
    let here = format!(
        "FROM pg_control_system() \
        WHERE system_identifier = {cluster} AND {DATABASE} = {database}"
    );
    Some(format!(
        "WITH undecided AS (INSERT INTO {DECISIONS} SELECT '{id}', '' {here} \
        ON CONFLICT DO NOTHING RETURNING id) \
        SELECT NOT EXISTS (SELECT FROM undecided) {here}"
    ))
}

/// The values in `query`'s rows on the primary of `shard`.
async fn rows(pool: &ConnectionPool, shard: usize, query: &str) -> Result<Vec<String>, Error> {
    pool.primary(shard).await?.rows(query).await
}

/// The reason logged for a prepared transaction whose decision is on no
/// shard of the pool, although every shard answered.
const NOT_IN_POOL: &str = "the database its decision was made in is not a shard of this pool";

/// Runs the `deciding` query `status` on the primary of `shard`, in a
/// transaction that is rolled back, so the id it inserts is not kept. It
/// waits for a decider that is still open for at most a second. Returns
/// `None` when this shard is not the database the decision was made in, and
/// an error saying why when the shard can't answer.
async fn decision(
    pool: &ConnectionPool,
    shard: usize,
    status: &str,
) -> Result<Option<String>, String> {
    let failed = |err: Error| format!("asking shard {shard} for its decision failed: {err:?}");
    let mut decider = pool
        .primary(shard)
        .await
        .map_err(|err| format!("shard {shard} is unreachable: {err:?}"))?;
    decider
        .query("BEGIN; SET LOCAL lock_timeout = '1s'")
        .await
        .map_err(failed)?;
    let decision = decider.rows(status).await;
    decider.query("ROLLBACK").await.map_err(failed)?;
    match decision.map_err(failed)?.as_slice() {
        [] => Ok(None),
        [said] => Ok(Some(said.clone())),
        rows => Err(format!("shard {shard} answered {rows:?}")),
    }
}

/// Asks each of the `shards` with `ask` until the database the decision was
/// made in answers, `t` or `f`. When none does, the reason returned is the
/// first shard that failed, since that shard may be the one with the
/// decision.
async fn decided_in_any<F, Asked>(shards: usize, mut ask: F) -> Result<String, String>
where
    F: FnMut(usize) -> Asked,
    Asked: Future<Output = Result<Option<String>, String>>,
{
    let mut reason = None;
    for shard in 0..shards {
        match ask(shard).await {
            Ok(Some(said)) => return Ok(said),
            Ok(None) => {}
            Err(failed) => reason = reason.or(Some(failed)),
        }
    }
    Err(reason.unwrap_or_else(|| NOT_IN_POOL.into()))
}

/// Ends each of the prepared transactions `names` with `end`, committing or
/// rolling back as `decide` says its decision was. Returns those it left
/// prepared, each with the reason, and the first error from ending one. An
/// error doesn't stop the others from being tried, so that every stuck one
/// is reported.
async fn resolve<D, Decided, E, Ended>(
    names: Vec<String>,
    mut decide: D,
    mut end: E,
) -> (Vec<(String, String)>, Result<(), Error>)
where
    D: FnMut(String) -> Decided,
    Decided: Future<Output = Result<String, String>>,
    E: FnMut(String) -> Ended,
    Ended: Future<Output = Result<(), Error>>,
{
    let mut stuck = Vec::new();
    let mut result = Ok(());
    for name in names {
        let Some(status) = deciding(&name) else {
            let why = "its name does not say where it was decided, so it has to be ended by hand";
            stuck.push((name, why.into()));
            continue;
        };
        let statement = match decide(status).await.as_deref() {
            Ok("t") => format!("COMMIT PREPARED '{name}'"),
            Ok("f") => format!("ROLLBACK PREPARED '{name}'"),
            Ok(said) => {
                stuck.push((name, format!("its decision was answered as {said:?}")));
                continue;
            }
            Err(why) => {
                stuck.push((name, why.into()));
                continue;
            }
        };
        if let Err(err) = end(statement.clone()).await {
            stuck.push((name, format!("{statement} failed: {err:?}")));
            result = result.and(Err(err));
        }
    }
    (stuck, result)
}

/// A shard of a pool: the pool's database, its user and the shard's number.
type ShardKey = (String, String, usize);

/// For each shard, the prepared transactions that the last recovery pass
/// left prepared, by name, with whether a warning was logged for it.
static UNRESOLVED: Lazy<Mutex<HashMap<ShardKey, HashMap<String, bool>>>> =
    Lazy::new(Default::default);

/// Records the prepared transactions `found` that a pass over `shard` left
/// prepared, and returns those to log. One is returned with its reason when
/// two passes in a row have left it, because a transaction that a live
/// commit is still ending is seen by a single pass only. One that was warned
/// about is returned without a reason once it is gone.
fn track(
    unresolved: &mut HashMap<ShardKey, HashMap<String, bool>>,
    shard: ShardKey,
    found: Vec<(String, String)>,
) -> Vec<(String, Option<String>)> {
    let mut previous = unresolved.remove(&shard).unwrap_or_default();
    let mut current = HashMap::new();
    let mut changes = Vec::new();
    for (name, reason) in found {
        let seen = previous.remove(&name);
        if seen == Some(false) {
            changes.push((name.clone(), Some(reason)));
        }
        current.insert(name, seen.is_some());
    }
    let gone = previous.into_iter().filter(|(_, warned)| *warned);
    changes.extend(gone.map(|(name, _)| (name, None)));
    unresolved.insert(shard, current);
    changes
}

/// The number of prepared transactions on each shard that recovery has left
/// prepared for at least two passes in a row, by database, user and shard.
pub fn unresolved_counts() -> Vec<(ShardKey, u64)> {
    let unresolved = UNRESOLVED.lock();
    let mut counts: Vec<_> = unresolved
        .iter()
        .map(|(shard, names)| {
            let warned = names.values().filter(|warned| **warned).count();
            (shard.clone(), warned as u64)
        })
        .collect();
    counts.sort();
    counts
}

/// Ends the transactions left prepared on `shard` whose decisions can be
/// found, and records those it can't end, warning about them.
async fn recover(pool: &ConnectionPool, shard: usize) -> Result<(), Error> {
    let user = &pool.settings.user.username;
    pool.primary(shard).await?.query(DECISIONS_TABLE).await?;
    let names = rows(pool, shard, PREPARED).await?;
    let decide = |status: String| async move {
        decided_in_any(pool.shards(), |decider| decision(pool, decider, &status)).await
    };
    let end = |statement: String| async move {
        info!(
            "[pool: {}][user: {}] shard {}: {}",
            pool.settings.db, user, shard, statement
        );
        // The pgcat that prepared it may end it first, and then this fails.
        pool.primary(shard).await?.query(&statement).await
    };
    let (stuck, result) = resolve(names, decide, end).await;

    let key = (pool.settings.db.clone(), user.clone(), shard);
    let changes = track(&mut UNRESOLVED.lock(), key, stuck);
    for (name, reason) in changes {
        match reason {
            Some(reason) => warn!(
                "[pool: {}][user: {}] shard {}: prepared transaction '{}' is left unresolved, holding its locks: {}",
                pool.settings.db, user, shard, name, reason
            ),
            None => info!(
                "[pool: {}][user: {}] shard {}: prepared transaction '{}' is no longer left unresolved",
                pool.settings.db, user, shard, name
            ),
        }
    }
    result
}

/// Starts the task that ends the transactions left prepared on the shards of
/// the pools with `two_phase_commit`: once now, for those a previous pgcat
/// left when it stopped, and every `RECOVERY_PERIOD` after.
pub fn start_recovery() {
    tokio::task::spawn(async {
        loop {
            let pools = get_all_pools().into_values();
            let mut recovered = Vec::new();
            for pool in pools.filter(|pool| pool.settings.two_phase_commit) {
                for shard in 0..pool.shards() {
                    let user = &pool.settings.user.username;
                    recovered.push((pool.settings.db.clone(), user.clone(), shard));
                    if let Err(err) = recover(&pool, shard).await {
                        warn!(
                            "[pool: {}][user: {}] shard {}: prepared transactions not ended: {:?}",
                            pool.settings.db, user, shard, err
                        );
                    }
                }
            }
            // A shard that is gone, or whose pool no longer has two-phase
            // commit, is no longer recovered, so its count is dropped rather
            // than left stale.
            UNRESOLVED
                .lock()
                .retain(|shard, _| recovered.contains(shard));
            tokio::time::sleep(RECOVERY_PERIOD).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::*;
    use crate::pool::connections::tests::{answering, options, pool};
    use bytes::BufMut;
    use parking_lot::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    /// What three shards were asked by a `commit`, in order, with `failing`
    /// cancelled the first time, and what the commit returned.
    async fn committed(failing: &'static str) -> (Vec<String>, bool) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut writers = Vec::new();
        for shard in 0..3 {
            let log = log.clone();
            let failed = AtomicBool::new(false);
            let server = answering(move |query| {
                let deciding = query.contains("INSERT INTO public.pgcat_decisions VALUES (");
                let asked = match deciding {
                    true => format!("{shard}: decide"),
                    false => format!("{shard}: {query}"),
                };
                let mut answer = match query {
                    _ if deciding => {
                        let columns = vec![
                            ("cluster", DataType::Text),
                            ("database", DataType::Text),
                            ("id", DataType::Text),
                        ];
                        let mut row = row_description(&columns);
                        row.put(data_row(&["7", "5", "42"].map(String::from).to_vec()));
                        row
                    }
                    _ if asked == failing && !failed.swap(true, Ordering::SeqCst) => {
                        error_message(&with_sqlstate(STATEMENT_TIMEOUT, "canceled"))
                    }
                    _ => BytesMut::new(),
                };
                log.lock().push(asked);
                answer.put(command_complete("DONE"));
                answer.put(ready_for_query(false));
                answer.to_vec()
            });
            let address = Address { shard, ..server };
            let server = pool(address.clone(), options()).get().await.unwrap();
            writers.push((server, address));
        }

        decide(&mut writers).await.unwrap();
        let name = decided(&mut writers).await.unwrap().unwrap();
        for writer in 0..writers.len() {
            prepare(&mut writers, writer, &name).await.unwrap();
        }
        // Prepared transactions are rolled back once a write failed.
        let write_failed = failing == WRITE || failing.contains("ROLLBACK PREPARED");
        let error = commit(&mut writers, &name, write_failed, None)
            .await
            .unwrap();
        let mut log = log.lock().clone();
        // The first two shards are asked at once.
        log[1..3].sort();
        log[4..].sort();
        (log, error.is_some())
    }

    /// A shard's write failed, as the client was told.
    const WRITE: &str = "a write";

    #[tokio::test]
    async fn the_last_shard_commits_once_the_others_prepared() {
        let (log, failed) = committed("").await;
        assert!(!failed);
        assert_eq!(
            log,
            [
                "2: decide",
                "0: PREPARE TRANSACTION 'pgcat_2_7_5_42_0'",
                "1: PREPARE TRANSACTION 'pgcat_2_7_5_42_1'",
                "2: COMMIT",
                "0: COMMIT PREPARED 'pgcat_2_7_5_42_0'",
                "1: COMMIT PREPARED 'pgcat_2_7_5_42_1'",
                "2: DELETE FROM public.pgcat_decisions WHERE id = '42'",
            ]
        );
    }

    #[tokio::test]
    async fn a_cancelled_commit_prepared_runs_again() {
        let (log, failed) = committed("0: COMMIT PREPARED 'pgcat_2_7_5_42_0'").await;
        assert!(!failed);
        assert_eq!(
            log[3..],
            [
                "2: COMMIT",
                "0: COMMIT PREPARED 'pgcat_2_7_5_42_0'",
                "0: COMMIT PREPARED 'pgcat_2_7_5_42_0'",
                "1: COMMIT PREPARED 'pgcat_2_7_5_42_1'",
                "2: DELETE FROM public.pgcat_decisions WHERE id = '42'",
            ]
        );
    }

    #[tokio::test]
    async fn a_cancelled_rollback_prepared_runs_again() {
        let (log, failed) = committed("0: ROLLBACK PREPARED 'pgcat_2_7_5_42_0'").await;
        // The client has the write's error already.
        assert!(!failed);
        assert_eq!(
            log[3..],
            [
                "2: ROLLBACK",
                "0: ROLLBACK PREPARED 'pgcat_2_7_5_42_0'",
                "0: ROLLBACK PREPARED 'pgcat_2_7_5_42_0'",
                "1: ROLLBACK PREPARED 'pgcat_2_7_5_42_1'",
            ]
        );
    }

    #[tokio::test]
    async fn no_shard_commits_if_one_cannot_prepare() {
        let (log, failed) = committed("1: PREPARE TRANSACTION 'pgcat_2_7_5_42_1'").await;
        assert!(failed);
        assert_eq!(
            log[3..],
            [
                "2: ROLLBACK",
                "0: ROLLBACK PREPARED 'pgcat_2_7_5_42_0'",
                "1: ROLLBACK PREPARED 'pgcat_2_7_5_42_1'",
            ]
        );
    }

    #[tokio::test]
    async fn no_shard_commits_if_a_write_failed() {
        let (log, failed) = committed(WRITE).await;
        // The client has the error already.
        assert!(!failed);
        assert_eq!(
            log[3..],
            [
                "2: ROLLBACK",
                "0: ROLLBACK PREPARED 'pgcat_2_7_5_42_0'",
                "1: ROLLBACK PREPARED 'pgcat_2_7_5_42_1'",
            ]
        );
    }

    #[tokio::test]
    async fn no_shard_commits_if_the_last_cannot() {
        let (log, failed) = committed("2: COMMIT").await;
        assert!(failed);
        assert_eq!(
            log[3..],
            [
                "2: COMMIT",
                "0: ROLLBACK PREPARED 'pgcat_2_7_5_42_0'",
                "1: ROLLBACK PREPARED 'pgcat_2_7_5_42_1'",
            ]
        );
    }

    async fn committed_with_stall(
        stalling: &'static str,
        timeout: Duration,
    ) -> (Vec<String>, Option<PgErrorMsg>, Vec<bool>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut writers = Vec::new();
        for shard in 0..3 {
            let log = log.clone();
            let server = answering(move |query| {
                let asked = format!("{shard}: {query}");
                log.lock().push(asked.clone());
                if asked == stalling {
                    tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(250)));
                }
                // Every query gets the decision's row: only the deciding one reads it.
                let columns = vec![
                    ("cluster", DataType::Text),
                    ("database", DataType::Text),
                    ("id", DataType::Text),
                ];
                let mut answer = row_description(&columns);
                answer.put(data_row(&["7", "5", "42"].map(String::from).to_vec()));
                answer.put(command_complete("DONE"));
                answer.put(ready_for_query(false));
                answer.to_vec()
            });
            let address = Address { shard, ..server };
            let server = pool(address.clone(), options()).get().await.unwrap();
            writers.push((server, address));
        }

        decide(&mut writers).await.unwrap();
        let name = decided(&mut writers).await.unwrap().unwrap();
        for writer in 0..writers.len() {
            prepare(&mut writers, writer, &name).await.unwrap();
        }
        let error = commit(&mut writers, &name, false, Some(timeout))
            .await
            .unwrap()
            .map(|bytes| PgErrorMsg::parse(&bytes[5..]).unwrap());
        let bad = writers.iter().map(|(s, _)| s.is_bad()).collect();
        let mut log = log.lock().clone();
        log[1..3].sort();
        (log, error, bad)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn timeout_while_preparing_rolls_back_all_shards() {
        let (log, error, bad) = committed_with_stall(
            "0: PREPARE TRANSACTION 'pgcat_2_7_5_42_0'",
            Duration::from_millis(50),
        )
        .await;
        let error = error.expect("timed-out prepare returns an error");
        assert_eq!(error.code, STATEMENT_TIMEOUT);
        assert_eq!(bad, [true, false, false]);
        assert_eq!(
            log[3..],
            ["2: ROLLBACK", "1: ROLLBACK PREPARED 'pgcat_2_7_5_42_1'"]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn timeout_while_decider_commits_returns_outcome_unknown_without_guessing() {
        let (log, error, bad) = committed_with_stall("2: COMMIT", Duration::from_millis(50)).await;
        let error = error.expect("timed-out decider commit returns an error");
        assert_eq!(error.code, OUTCOME_UNKNOWN);
        assert!(error.message.contains("outcome unknown"));
        assert_eq!(bad, [false, false, true]);
        // Neither COMMIT PREPARED nor ROLLBACK PREPARED is sent to participants.
        assert_eq!(log[3..], ["2: COMMIT"]);
    }

    #[tokio::test]
    async fn abort_drains_pending_replies_and_rolls_back_prepared() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let mut writers = Vec::new();
        for shard in 0..3 {
            let log = log.clone();
            let server = answering(move |query| {
                log.lock().push(format!("{shard}: {query}"));
                let mut answer = match query {
                    q if q.contains("pgcat_decisions") => {
                        let columns = vec![("cluster", DataType::Text), ("id", DataType::Text)];
                        let mut row = row_description(&columns);
                        row.put(data_row(&vec!["7".to_string(), "42".to_string()]));
                        row
                    }
                    _ => BytesMut::new(),
                };
                answer.put(command_complete("DONE"));
                answer.put(ready_for_query(false));
                answer.to_vec()
            });
            let address = Address { shard, ..server };
            let server = pool(address.clone(), options()).get().await.unwrap();
            writers.push((server, address));
        }

        decide(&mut writers).await.unwrap();
        let name = decided(&mut writers).await.unwrap().unwrap();
        // Shard 0 finished its write and had PREPARE queued (1 pending reply).
        prepare(&mut writers, 0, &name).await.unwrap();
        // Shard 1 timed out mid-write with PREPARE queued behind it (2 pending replies).
        writers[1]
            .0
            .send(&simple_query("UPDATE orders SET amount = 1"))
            .await
            .unwrap();
        prepare(&mut writers, 1, &name).await.unwrap();
        writers[1].0.mark_bad("statement timeout");

        abort(&mut writers, &name, &[1, 2, 0]).await;

        let log = log.lock().clone();
        assert!(log.contains(&"2: ROLLBACK".to_string()), "{log:?}");
        assert!(
            log.contains(&"0: ROLLBACK PREPARED 'pgcat_2_7_42_0'".to_string()),
            "{log:?}"
        );
        assert!(
            log.contains(&"1: ROLLBACK PREPARED 'pgcat_2_7_42_1'".to_string()),
            "{log:?}"
        );
    }

    /// What `decided_in_any` makes of the shards' `answers`, in order, and
    /// how many of them it asked.
    async fn decided_by(
        answers: Vec<Result<Option<&str>, &str>>,
    ) -> (Result<String, String>, usize) {
        let asked = Mutex::new(0);
        let decided = decided_in_any(answers.len(), |shard| {
            *asked.lock() += 1;
            let answer = answers[shard]
                .map(|said| said.map(String::from))
                .map_err(String::from);
            async move { answer }
        })
        .await;
        (decided, asked.into_inner())
    }

    #[tokio::test]
    async fn the_first_shard_with_the_decision_answers_whatever_failed_before() {
        let (decided, asked) =
            decided_by(vec![Err("down"), Ok(None), Ok(Some("t")), Ok(Some("f"))]).await;
        assert_eq!(decided.unwrap(), "t");
        assert_eq!(asked, 3);
    }

    #[tokio::test]
    async fn a_decision_no_shard_has_is_outside_the_pool() {
        let (decided, _) = decided_by(vec![Ok(None), Ok(None)]).await;
        assert_eq!(decided.unwrap_err(), NOT_IN_POOL);
    }

    #[tokio::test]
    async fn the_first_shard_that_failed_is_the_reason() {
        let (decided, _) = decided_by(vec![Ok(None), Err("timed out"), Err("down")]).await;
        assert_eq!(decided.unwrap_err(), "timed out");
    }

    #[tokio::test]
    async fn a_failed_end_is_reported_and_the_others_are_still_ended() {
        let id = "0b6c7a4e-5d1f-4c2a-9e3b-7f8a9b0c1d2e";
        let names: Vec<_> = (0..3).map(|n| format!("pgcat_2_7_5_{id}_{n}")).collect();
        let ended = Mutex::new(Vec::new());
        let (stuck, result) = resolve(
            [&names[..], &["legacy".to_string()]].concat(),
            |_| async { Ok("t".to_string()) },
            |statement: String| {
                ended.lock().push(statement.clone());
                let failed = statement.ends_with("_0'");
                async move {
                    match failed {
                        true => Err(Error::BadQuery("ended by another pgcat".into())),
                        false => Ok(()),
                    }
                }
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(ended.into_inner().len(), 3);
        let stuck: Vec<_> = stuck.into_iter().map(|(name, _)| name).collect();
        assert_eq!(stuck, [names[0].clone(), "legacy".to_string()]);
    }

    #[test]
    fn a_transaction_left_unresolved_is_warned_about_once() {
        let mut unresolved = HashMap::new();
        let shard = || ("db".to_string(), "user".to_string(), 1);
        let left = |names: &[&str]| {
            let reason = |name: &&str| (name.to_string(), format!("{name} is stuck"));
            names.iter().map(reason).collect::<Vec<_>>()
        };
        let mut pass = |names: &[&str]| {
            let mut changes = track(&mut unresolved, shard(), left(names));
            changes.sort();
            let counted = unresolved[&shard()].values().filter(|w| **w).count();
            (changes, counted)
        };
        let warned = |name: &str| (name.to_string(), Some(format!("{name} is stuck")));
        let gone = |name: &str| (name.to_string(), None);

        // One pass may see a transaction that a live commit is ending.
        assert_eq!(pass(&["a", "b"]), (vec![], 0));
        // Left by two passes in a row, it is stuck, and said so once.
        assert_eq!(pass(&["a", "b"]), (vec![warned("a"), warned("b")], 2));
        assert_eq!(pass(&["a", "b", "c"]), (vec![], 2));
        // One that is gone is said so once it was warned about.
        assert_eq!(pass(&["a"]), (vec![gone("b")], 1));
        assert_eq!(pass(&[]), (vec![gone("a")], 0));
    }

    #[test]
    fn the_gauge_counts_only_transactions_left_by_two_passes() {
        let shard = ("gauge test pool".to_string(), "user".to_string(), 3);
        let count = || {
            unresolved_counts()
                .into_iter()
                .find(|(key, _)| *key == shard)
                .map(|(_, count)| count)
        };
        let left = || vec![("a".to_string(), NOT_IN_POOL.to_string())];
        track(&mut UNRESOLVED.lock(), shard.clone(), left());
        assert_eq!(count(), Some(0));
        track(&mut UNRESOLVED.lock(), shard.clone(), left());
        assert_eq!(count(), Some(1));
        track(&mut UNRESOLVED.lock(), shard.clone(), vec![]);
        assert_eq!(count(), Some(0));
        UNRESOLVED.lock().remove(&shard);
    }

    #[test]
    fn a_prepared_transaction_names_its_decision() {
        let id = "0b6c7a4e-5d1f-4c2a-9e3b-7f8a9b0c1d2e";
        let status = deciding(&format!("pgcat_2_7714503157501145030_16384_{id}_0")).unwrap();
        let here = "FROM pg_control_system() \
            WHERE system_identifier = 7714503157501145030 \
            AND (SELECT oid FROM pg_database WHERE datname = current_database()) = 16384";
        assert_eq!(
            status,
            format!(
                "WITH undecided AS (INSERT INTO public.pgcat_decisions SELECT '{id}', '' {here} \
                ON CONFLICT DO NOTHING RETURNING id) \
                SELECT NOT EXISTS (SELECT FROM undecided) {here}"
            )
        );
        // A cluster made after 2038 has a negative identifier.
        assert!(deciding(&format!("pgcat_0_-5_1_{id}_1")).is_some());
    }

    #[test]
    fn other_names_are_left_alone() {
        let id = "0b6c7a4e-5d1f-4c2a-9e3b-7f8a9b0c1d2e";
        for name in [
            // Named after a transaction id, before decisions were written.
            "pgcat_2_77_766_0".to_string(),
            // Named without the database the decision was made in.
            format!("pgcat_2_77_{id}_0"),
            format!("pgcat_2_77_{id}"),
            format!("pgcat_2_77_5_{id}_0_1"),
            format!("pgcat_2_77_-5_{id}_0"),
            format!("pgcat_-2_77_{id}_0"),
            format!("pgcat_2_77_{id}_0'; DROP TABLE t; --"),
            format!("pgcat_2_77_{id}'; DROP TABLE t; --_0"),
            format!("pgcat_2_x_{id}_0"),
            format!("pgcat__77_{id}_0"),
            format!("other_2_77_{id}_0"),
        ] {
            assert_eq!(deciding(&name), None, "{}", name);
        }
    }
}
