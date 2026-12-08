//! Two-phase commit of the transactions a statement has open on several
//! shards, so that all of them commit or none does (`two_phase_commit`).
//!
//! Every shard but the last prepares its transaction (`PREPARE TRANSACTION`),
//! which it can then still end either way, whatever happens to pgcat or to
//! itself. The last shard's transaction decides: once it has committed, the
//! prepared ones are committed, and if it rolled back, so are they.
//!
//! The deciding transaction first writes a row of a new random id to
//! `DECISIONS`, and the prepared transactions are named after that id. So
//! the row is there once the deciding transaction has committed, and never
//! if it didn't: no pgcat has to remember what was decided, and the id isn't
//! given again, as a transaction id is when a shard crashes before it
//! commits. `recover` asks the deciding shard whether the row is there, and
//! ends as it says the prepared transactions that a pgcat left, having
//! stopped or lost a server.
//!
//! Preparing takes no wait of its own. The deciding shard is told to write
//! the row as it begins its transaction (`decide`), and says its id before
//! any shard writes (`decided`). The others are told to prepare right
//! behind what they write (`prepare`): only `commit` reads whether they did.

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

/// query_canceled: Postgres SQLSTATE for statement timeout.
const STATEMENT_TIMEOUT: &str = "57014";
/// statement_completion_unknown: decider COMMIT timed out in flight.
const OUTCOME_UNKNOWN: &str = "40003";
const COMMIT_TIMEOUT_UNKNOWN: &str =
    "statement timeout while committing; transaction outcome unknown";

/// How often the pools' shards are asked for prepared transactions to end.
const RECOVERY_PERIOD: Duration = Duration::from_secs(10);

/// Where the deciding transactions write the ids of their decisions, with
/// the name of the pool.
pub const DECISIONS: &str = "public.pgcat_decisions";

/// Makes `DECISIONS` where it isn't. Not with `CREATE TABLE IF NOT EXISTS`,
/// which a user who may not create tables can't run even when it's there.
/// A transaction that makes it at the same time as another fails on the
/// catalog's unique index once the other commits: then it's there. If it
/// still isn't, the name is another object's, and that error is the one.
const DECISIONS_TABLE: &str = "DO $$ BEGIN \
    IF to_regclass('public.pgcat_decisions') IS NULL THEN \
    CREATE TABLE public.pgcat_decisions (id uuid PRIMARY KEY, pool text NOT NULL); \
    END IF; \
    EXCEPTION WHEN unique_violation OR duplicate_table OR duplicate_object THEN \
    IF to_regclass('public.pgcat_decisions') IS NULL THEN RAISE; END IF; END $$";

/// The id of the database that asks, which no other database of its
/// cluster has.
const DATABASE: &str = "(SELECT oid FROM pg_database WHERE datname = current_database())";

/// Whether the transaction that asks has written: it has an id.
const WROTE: &str = "SELECT txid_current_if_assigned() IS NOT NULL";

/// The names of the transactions that the user prepared here through pgcat.
const PREPARED: &str = "SELECT gid FROM pg_prepared_xacts \
    WHERE left(gid, 6) = 'pgcat_' AND owner = current_user AND database = current_database()";

/// Whether more than one of `servers`, in a transaction, has written: if so,
/// the last of them that has is put last, to decide. The others need no
/// two-phase commit, and a transaction that is read only can't decide.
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

/// Tells the deciding shard, the last of `writers`, to write a decision of
/// a new id, as its transaction begins: in `DECISIONS`, which it makes if
/// it's not there yet.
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

/// Reads what the deciding shard says: the name of its decision,
/// `pgcat_<shard>_<cluster>_<database>_<id>`, or its error if it couldn't
/// write it.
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
    // The rows come after the table is made.
    let mut rows: BytesMut = messages
        .into_iter()
        .skip_while(|m| m[0] != b'T')
        .flatten()
        .collect();
    let deciding = parse_query_message(&mut rows).await?.join("_");
    Ok(Ok(format!("pgcat_{}_{}", address.shard, deciding)))
}

/// Tells `writer`, unless it is the deciding shard, to prepare its
/// transaction for the decision `name`, once it has run what it was sent.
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

/// Runs `future` up to `deadline`, returning `Ok(None)` if the deadline
/// elapsed before it finished.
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

/// Commits the transactions of `writers`, which were told to prepare for
/// the decision `name`, or rolls all of them back: so if a write `failed`,
/// of which the client has the error, or a shard can't prepare or commit,
/// which is the error returned.
///
/// With `timeout`: expiring while a participant prepares rolls back every
/// shard and returns `57014`; expiring while the decider's `COMMIT` is in
/// flight leaves prepared participants for `recover` and returns `40003`.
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

    // One that isn't ended here is ended by `recover`. One that didn't
    // prepare rolled back, and has nothing to end.
    let end = match failed || error.is_some() {
        true => "ROLLBACK PREPARED",
        false => "COMMIT PREPARED",
    };
    // A decision no transaction is prepared for any more is needed by no
    // recovery. One that recovery ends keeps it: it can't see every shard
    // that took part.
    if each(participants, end, name).await && end == "COMMIT PREPARED" {
        let id = name.rsplit('_').next().unwrap_or_default();
        let forget = format!("DELETE FROM {DECISIONS} WHERE id = '{id}'");
        let _ = decider.query(&forget).await;
    }
    Ok(error.filter(|_| !failed))
}

/// Maximum time to wait for a cancelled shard to reply and roll back a
/// prepared transaction before leaving it to `recover`.
const ABORT_TIMEOUT: Duration = Duration::from_secs(2);

/// Rolls back any transactions that `writers` prepared under `name` after a
/// statement timed out before `commit` ran. Each shard has `pending[i]`
/// replies still in flight (its cancelled statement and/or a queued
/// `PREPARE TRANSACTION`); draining them first lets `ROLLBACK PREPARED` run
/// on the same connection once Postgres has processed the cancel. Any
/// participant that hits `ABORT_TIMEOUT` is safely rolled back by `recover`
/// since the decider never commits.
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

/// Ends, with `end`, the transaction that each of `participants` prepared
/// for the decision `name`, on all of them at once. The decision is made:
/// one a cancel stopped, which the client may send every shard, runs again.
/// Whether all of them ended.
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

/// The query of whether the decision of the prepared transaction `name`
/// was to commit, `t` or `f`, which has a row only in the database it was
/// made in: the shard's number may be another's since. The query writes
/// the decision, so that it waits for a deciding transaction that is still
/// open, and is to be rolled back.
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

/// The values of `query`'s rows on the primary of `shard`.
async fn rows(pool: &ConnectionPool, shard: usize, query: &str) -> Result<Vec<String>, Error> {
    pool.primary(shard).await?.rows(query).await
}

/// The reason given for a prepared transaction whose decision no shard of
/// the pool has, although every shard answered.
const NOT_IN_POOL: &str = "the database its decision was made in is not a shard of this pool";

/// What the `deciding` query `status` says on the primary of `shard`, in a
/// transaction that is rolled back: so nothing can write that decision
/// later. It waits for the deciding transaction a second at most. The
/// answer is `None` when this shard is not the database the decision was
/// made in, and the error says why the shard could not answer.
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

/// What the database a decision was made in says of it, `t` or `f`,
/// whichever of the `shards` it is, asking each with `ask`. When no shard
/// answers, the reason is the first shard that failed, since that shard may
/// be the one with the decision.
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

/// Ends each of the prepared transactions `names` with `end`, as `decide`
/// says its decision was. Returns those it left as they are, with the
/// reason, and the first error of ending one. An error does not stop the
/// others from being tried, so that every stuck one is still reported.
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

/// A shard of a pool, as the pool's database, its user and the shard's
/// number.
type ShardKey = (String, String, usize);

/// The prepared transactions that the last completed recovery pass over
/// each shard left as they are, by name, with whether that was warned about.
static UNRESOLVED: Lazy<Mutex<HashMap<ShardKey, HashMap<String, bool>>>> =
    Lazy::new(Default::default);

/// Records the prepared transactions `found` that the last pass over
/// `shard` left as they are, and returns those to log: once when one has
/// been left by two passes in a row, because one that a live commit is
/// still ending is seen by a single pass only, with its reason, and once
/// when such a one is gone, with no reason.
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
/// as they are for at least two passes in a row, by pool, user and shard.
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

/// Ends the transactions left prepared on `shard` whose decisions were
/// made, and records, with a warning, those that it cannot end.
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
        // The pgcat that prepared it may end it first.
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

/// Starts the task that ends the prepared transactions left on the shards
/// of the pools with `two_phase_commit`: now, for those of a pgcat that
/// stopped, and every `RECOVERY_PERIOD` after.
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
            // commit, is no longer recovered, so its count would be stale.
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
