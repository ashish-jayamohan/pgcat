//! Online resharding: a pool's rows move from its shards to the shards of
//! its `reshard` section, while clients keep using it.
//!
//! Each source shard is copied as of a snapshot, then followed through
//! logical replication (`replicate`): every row goes to the new shard of
//! its sharding key. Once the new shards have every change, the pool is
//! paused for as long as the last ones take to arrive, and resumes on them.
//!
//! One task runs a resharding from `RESHARD START` to its end (`run`): it
//! starts the replication of each source shard, watches it, and when the
//! resharding is cut over, aborted, or fails, stops it and leaves the old
//! shards as they were. Starting, cutting over and aborting a resharding,
//! and reloading the config, are done one at a time.

pub mod pgoutput;

mod apply;
mod source;

pub use source::replicate;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::join_all;
use log::{error, info, warn};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{interval, sleep, timeout_at};

use crate::config::{get_config, Config};
use crate::errors::Error;
use crate::messages::PgErrorMsg;
use crate::mirrors::Shadow;
use crate::pool::{self, get_pool, ClientServerMap, ConnectionPool};
use crate::schema::Schema;

/// The publication of the tables being moved, on each source shard.
pub const PUBLICATION: &str = "pgcat_reshard";

/// The name of the replication slot of a pool's source shard. The slot is
/// temporary: it goes when the connection that reads it does, so a shard
/// keeps no WAL for a pgcat that is gone.
pub fn slot(pool: &str, shard: usize) -> String {
    let pool: String = pool
        .chars()
        .map(|c| match c.to_ascii_lowercase() {
            c @ ('a'..='z' | '0'..='9') => c,
            _ => '_',
        })
        .take(40)
        .collect();
    format!("pgcat_reshard_{pool}_{shard}")
}

/// How far the move of one source shard's rows is.
#[derive(Debug, Default)]
pub struct Progress {
    /// The rows copied from the snapshot.
    pub copied: AtomicU64,
    /// Whether the snapshot is copied: the changes made since are followed.
    pub streaming: AtomicBool,
    /// The position in the shard's WAL up to which the new shards have
    /// every change.
    pub applied: AtomicU64,
}

/// How long a cutover may keep the pool's clients waiting. Past it they go
/// on, on the old shards.
const CUTOVER_DEADLINE: Duration = Duration::from_secs(5);

/// How often a cutover looks whether what it waits for has come.
const CUTOVER_POLL: Duration = Duration::from_millis(5);

/// How often a resharding is watched.
const WATCH_PERIOD: Duration = Duration::from_secs(1);

/// Marks a shard's WAL, in a transaction that commits synchronously
/// whatever `synchronous_commit` is: what was committed before the mark is
/// flushed with it, and is sent to the new shards at once. Says where the
/// mark is, and how many transactions are prepared on the shard.
const MARKER: &str = "SELECT pg_logical_emit_message(true, 'pgcat', 'cutover') - '0/0', \
    (SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()) \
    FROM set_config('synchronous_commit', 'on', true)";

/// A resharding and the task that runs it.
type Running = (Arc<Resharding>, JoinHandle<()>);

/// The reshardings, by database. It's locked while one starts, is cut over
/// or aborted, and while the config is reloaded.
pub static RESHARDS: Lazy<tokio::sync::Mutex<BTreeMap<String, Running>>> =
    Lazy::new(Default::default);

/// How a resharding ended, if it has.
#[derive(Debug, PartialEq)]
enum Outcome {
    Running,
    /// The pool is on its new shards.
    Done,
    /// The pool is on its old shards, and this is why.
    Failed(String),
}

impl Outcome {
    /// What `RESHARD STATUS` says of a source shard, whose snapshot is
    /// copied (`streaming`) or not yet.
    fn state(&self, streaming: bool) -> &'static str {
        match (self, streaming) {
            (Outcome::Running, false) => "copying",
            (Outcome::Running, true) => "streaming",
            (Outcome::Done, _) => "done",
            (Outcome::Failed(_), _) => "failed",
        }
    }

    /// Why a reload doesn't give a database with a resharding the config
    /// the file has for it, of hash `file`, when its pools don't run that
    /// one but the config of hash `runs`.
    fn keeps(&self, runs: u64, file: Option<u64>) -> Option<&'static str> {
        if file == Some(runs) {
            return None;
        }
        Some(match self {
            Outcome::Running => "RESHARD CUTOVER or RESHARD ABORT it first",
            Outcome::Failed(_) => "its resharding failed, RESHARD ABORT it first",
            Outcome::Done => {
                "it is on its new shards: make them its `shards` in the file, \
                 and delete its `reshard` section"
            }
        })
    }
}

/// A source shard of a resharding.
#[derive(Default)]
struct Shard {
    progress: Progress,
    /// The position its WAL had reached when it was last watched.
    wal: AtomicU64,
    /// The bytes of WAL it kept for the resharding then.
    retained: AtomicU64,
}

/// What `RESHARD STATUS` and the metrics say of a source shard.
pub struct Status {
    pub database: String,
    pub shard: usize,
    pub state: &'static str,
    pub copied: u64,
    /// The bytes of WAL the new shards are behind, once they follow it.
    pub lag: Option<u64>,
    /// The bytes of WAL the shard keeps for the resharding, while it runs.
    pub retained: Option<u64>,
    pub error: String,
}

/// The move of a database's rows to its new shards.
pub struct Resharding {
    db: String,
    /// The pool of each of the database's users, on the shards the rows
    /// move from and on those they move to. The first is of the user that
    /// replicates.
    pools: Vec<(ConnectionPool, ConnectionPool)>,
    shards: Vec<Shard>,
    config: crate::config::Reshard,
    /// Whether the rows are written on the new shards in `replica` role.
    replica: bool,
    outcome: Mutex<Outcome>,
    /// Wakes `run` when the outcome is known.
    ended: Notify,
}

/// A reason a resharding can't start or go on.
fn refused(why: impl Into<String>) -> Error {
    Error::Reshard(why.into())
}

/// A table, named `schema.table` as `Schema` does, as SQL names it.
fn quoted(table: &str) -> String {
    let (schema, table) = table.split_once('.').unwrap_or_default();
    format!("{}.{}", apply::quoted(schema), apply::quoted(table))
}

/// A table, named `schema.table` as `Schema` does, as a `regclass` value:
/// an `E''` string, read the same whatever `standard_conforming_strings` is.
fn regclass(table: &str) -> String {
    let name = quoted(table).replace('\\', "\\\\").replace('\'', "''");
    format!("E'{name}'::regclass")
}

/// The values of `query`'s rows on the primary of `shard`.
async fn rows(pool: &ConnectionPool, shard: usize, query: &str) -> Result<Vec<String>, Error> {
    pool.primary(shard).await?.rows(query).await
}

/// Fails unless the user may set `session_replication_role`: a superuser
/// may, and on PostgreSQL 15 and later a user granted `SET ON PARAMETER`.
/// The setting is local to the statement's own transaction: the connection
/// is left as it was.
const MAY_REPLICA: &str = "SELECT set_config('session_replication_role', 'replica', true)";

/// What on a new shard's table would change, refuse or hide the rows moved
/// there, when they are written in `replica` role or not: a query that has
/// a row if the table, as `regclass` names it, has it, and why that's
/// refused. A subscription fires a table's `ENABLE REPLICA` and `ENABLE
/// ALWAYS` triggers and no rule: without `replica` an ordinary trigger
/// would fire again on rows it fired for on the old shards, and an `ENABLE
/// REPLICA` one wouldn't. COPY fires no rule, but the statements that
/// follow the changes do.
fn rewrites(regclass: &str, replica: bool) -> Vec<(String, &'static str)> {
    let fired = if replica { "'R', 'A'" } else { "'O', 'A'" };
    let mut checks = Vec::new();
    // Those of a TRUNCATE don't matter: a TRUNCATE ends the move.
    if !replica {
        checks.push((
            format!(
                "SELECT 1 FROM pg_catalog.pg_trigger WHERE tgrelid = {regclass} \
                 AND NOT tgisinternal AND tgenabled IN ('O', 'R') AND tgtype & 28 <> 0 LIMIT 1"
            ),
            "has a trigger that would fire on the rows moved there, or an ENABLE REPLICA one \
             that wouldn't, as the resharding's user can't set session_replication_role: make \
             it a superuser (on PostgreSQL 15 and later, GRANT SET ON PARAMETER \
             session_replication_role is enough), or disable the trigger until the cutover",
        ));
    }
    checks.extend([
        (
            format!(
                "SELECT 1 FROM pg_catalog.pg_rewrite WHERE ev_class = {regclass} \
                 AND ev_enabled IN ({fired}) LIMIT 1"
            ),
            "has a rule that would rewrite the rows moved there: disable it until the cutover",
        ),
        // A policy would hide rows from the UPDATEs and DELETEs that follow
        // the changes: they would change nothing, and say nothing.
        (
            format!("SELECT 1 WHERE row_security_active({regclass})"),
            "has row-level security for the resharding's user, which would hide rows moved \
             there or refuse them: let the user bypass it (BYPASSRLS) until the cutover",
        ),
        // The old shards' values are written as they are.
        (
            format!(
                "SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid = {regclass} \
                 AND attidentity = 'a' AND NOT attisdropped LIMIT 1"
            ),
            "has a GENERATED ALWAYS identity column, which refuses the values of the rows \
             moved there: make it GENERATED BY DEFAULT until the cutover",
        ),
    ]);
    checks
}

/// Refuses to move the rows of `source` to shards that aren't ready for
/// them: each must have every table, empty, with nothing that would change
/// the rows written there. Says whether they are written in `replica` role,
/// which they are if the resharding's user may on every new shard.
async fn preflight(source: &ConnectionPool, target: &ConnectionPool) -> Result<bool, Error> {
    let schema = source.settings.schema.load();
    let key = source.settings.automatic_sharding_key.as_deref();
    let mut tables: Vec<&String> = schema.sharded.keys().collect();
    tables.sort();
    if tables.is_empty() {
        return Err(refused("the pool has no table, or its schema isn't loaded"));
    }

    let mut replica = true;
    for shard in 0..target.shards() {
        let unread = |err| refused(format!("new shard {shard} can't be read: {err}"));
        let mut server = target.primary(shard).await.map_err(unread)?;
        if let Some(refusal) = server.run_statement(MAY_REPLICA).await.map_err(unread)? {
            let why = PgErrorMsg::parse(&refusal[5..]).map(|error| error.message);
            info!(
                "[pool: {}] new shard {}: the rows are written in role origin, as the user \
                 can't set session_replication_role: {}",
                source.settings.db,
                shard,
                why.unwrap_or_default()
            );
            replica = false;
        }
    }

    for shard in 0..target.shards() {
        let unread = |err| refused(format!("new shard {shard} can't be read: {err}"));
        let there = rows(target, shard, &Schema::query(key.unwrap_or_default())).await;
        let there = Schema::new(&there.map_err(unread)?);
        for table in &tables {
            if !there.sharded.contains_key(*table) {
                return Err(refused(format!("new shard {shard} has no table {table}")));
            }
            let row = format!("SELECT 1 FROM {} LIMIT 1", quoted(table));
            if !rows(target, shard, &row).await.map_err(unread)?.is_empty() {
                return Err(refused(format!(
                    "table {table} isn't empty on new shard {shard}"
                )));
            }
            for (check, why) in rewrites(&regclass(table), replica) {
                if !rows(target, shard, &check)
                    .await
                    .map_err(unread)?
                    .is_empty()
                {
                    return Err(refused(format!("table {table} on new shard {shard} {why}")));
                }
            }
        }
    }

    for shard in 0..source.shards() {
        let kept = rows(source, shard, "SHOW max_slot_wal_keep_size").await;
        if kept.unwrap_or_default() == ["-1"] {
            warn!(
                "[pool: {}] shard {}: max_slot_wal_keep_size is -1, so only max_wal_bytes \
                 bounds the WAL the shard keeps for the resharding",
                source.settings.db, shard
            );
        }
    }
    Ok(replica)
}

/// Marks the WAL of `shard`, which no client is on: what they committed
/// is before the mark. `Err` if a transaction is prepared there: it would
/// commit after the mark, where the new shards don't look any more.
async fn mark(source: ConnectionPool, shard: usize) -> Result<u64, Error> {
    let marked = rows(&source, shard, MARKER).await;
    let marked =
        marked.map_err(|err| refused(format!("old shard {shard} can't be asked: {err}")))?;
    let marked: Vec<u64> = marked.iter().flat_map(|value| value.parse()).collect();
    match marked[..] {
        [mark, 0] => Ok(mark),
        _ => Err(refused(format!(
            "old shard {shard} has prepared transactions: try again once they are committed or rolled back"
        ))),
    }
}

impl Resharding {
    /// Runs the resharding to its end: replicates each source shard and
    /// watches it until the outcome is known, then stops and leaves the old
    /// shards as they were.
    async fn run(self: Arc<Self>) {
        let mut replicators = JoinSet::new();
        for shard in 0..self.shards.len() {
            let reshard = self.clone();
            replicators.spawn(async move {
                let (source, target) = &reshard.pools[0];
                let progress = &reshard.shards[shard].progress;
                let why = replicate(source, target, shard, progress, reshard.replica).await;
                format!("shard {shard}: {why}")
            });
        }

        let mut ticks = interval(WATCH_PERIOD);
        let failed = loop {
            tokio::select! {
                _ = self.ended.notified() => break None,
                Some(ended) = replicators.join_next() => {
                    break Some(ended.unwrap_or_else(|panic| panic.to_string()))
                }
                _ = ticks.tick() => {
                    if let Err(why) = self.watch().await {
                        break Some(why);
                    }
                }
            }
        };
        if let Some(why) = failed {
            error!("[pool: {}] resharding failed: {}", self.db, why);
            self.end(Outcome::Failed(why));
        }

        // Their connections close, and the replication slots go with them.
        replicators.shutdown().await;
        let (source, _) = &self.pools[0];
        for (pool, _) in &self.pools {
            pool.shadow.store(None);
        }
        for shard in 0..self.shards.len() {
            let publication = format!("DROP PUBLICATION IF EXISTS {PUBLICATION}");
            let dropped = async {
                source
                    .primary(shard)
                    .await?
                    .query_checked(&publication)
                    .await
            };
            if let Err(err) = dropped.await {
                warn!(
                    "[pool: {}] shard {}: publication not dropped: {}",
                    self.db, shard, err
                );
            }
        }
    }

    /// Looks how far each source shard is, and has the new shards read once
    /// all are streaming. `Err` if a shard keeps more WAL for the
    /// resharding than it may: a slot that isn't read keeps WAL until the
    /// shard's disk is full.
    async fn watch(&self) -> Result<(), String> {
        let (source, _) = &self.pools[0];
        for (shard, watched) in self.shards.iter().enumerate() {
            let wal = format!(
                "SELECT pg_current_wal_lsn() - '0/0', coalesce((\
                 SELECT pg_current_wal_lsn() - restart_lsn FROM pg_replication_slots \
                 WHERE slot_name = '{}'), 0)",
                slot(&self.db, shard)
            );
            let wal = rows(source, shard, &wal).await.unwrap_or_default();
            let wal: Vec<u64> = wal.iter().flat_map(|bytes| bytes.parse()).collect();
            // A shard that doesn't answer is as it was.
            let [wal, retained] = wal[..] else {
                continue;
            };
            watched.wal.store(wal, Ordering::Relaxed);
            watched.retained.store(retained, Ordering::Relaxed);
            let most = self.config.max_wal_bytes;
            if retained > most {
                return Err(format!(
                    "shard {shard} keeps {retained} bytes of WAL for it, more than max_wal_bytes ({most})"
                ));
            }
        }

        if self.config.shadow_reads > 0 && self.streaming() {
            for (source, target) in &self.pools {
                if source.shadow.load().is_none() {
                    let shadow = Shadow::new(target.clone(), self.config.shadow_reads);
                    source.shadow.store(Some(Arc::new(shadow)));
                }
            }
        }
        Ok(())
    }

    /// Ends the resharding with `outcome`, unless it has ended: whether it
    /// did.
    fn end(&self, outcome: Outcome) -> bool {
        let mut current = self.outcome.lock();
        let running = *current == Outcome::Running;
        if running {
            *current = outcome;
            self.ended.notify_one();
        }
        running
    }

    /// Whether every source shard is copied and followed.
    fn streaming(&self) -> bool {
        let copied = |shard: &Shard| shard.progress.streaming.load(Ordering::Relaxed);
        *self.outcome.lock() == Outcome::Running && self.shards.iter().all(copied)
    }

    /// Ends the resharding as done, if it still runs and `commit` agrees.
    fn done(&self, commit: impl FnOnce(u64) -> Result<(), Error>) -> Result<(), Error> {
        let mut outcome = self.outcome.lock();
        if *outcome != Outcome::Running {
            return Err(refused("it failed meanwhile"));
        }
        let (_, target) = &self.pools[0];
        commit(target.config_hash)?;
        *outcome = Outcome::Done;
        self.ended.notify_one();
        Ok(())
    }

    /// Moves the database's clients to the new shards, once those have
    /// every change made on the old ones. Meanwhile the clients wait, and
    /// if that takes too long they go on, on the old shards.
    ///
    /// `commit` has the last word, before any client is on the new shards:
    /// it's told the hash of the pool config they run.
    async fn cutover(&self, commit: impl FnOnce(u64) -> Result<(), Error>) -> Result<(), Error> {
        if !self.streaming() {
            return Err(refused("not every shard is streaming: see RESHARD STATUS"));
        }
        let sources = || self.pools.iter().map(|(source, _)| source);
        let targets = self.pools.iter().map(|(_, target)| target.clone());

        // Those paused already, by a fence or `PAUSE`, stay so if it fails.
        let ours: Vec<&ConnectionPool> = sources().filter(|source| !source.paused()).collect();
        sources().for_each(ConnectionPool::pause);
        let caught_up = self.caught_up(Instant::now() + CUTOVER_DEADLINE).await;
        let moved = caught_up.and_then(|()| self.done(commit)).map(|()| {
            // A client that still has an old pool finds the new one.
            sources().for_each(ConnectionPool::retire);
            pool::replace(targets);
        });
        // Clients look their pool up when they wake: it's the new one now.
        match moved {
            Ok(()) => sources().for_each(ConnectionPool::resume),
            Err(_) => ours.into_iter().for_each(ConnectionPool::resume),
        }
        moved
    }

    /// Waits until no client holds a server of the old shards, and then
    /// until the new shards have every change made on them. `Err` if
    /// either takes past `deadline`, or an old shard has a transaction
    /// that may still commit.
    async fn caught_up(&self, deadline: Instant) -> Result<(), Error> {
        let held = || {
            self.pools
                .iter()
                .map(|(source, _)| source.held())
                .sum::<usize>()
        };
        let deadline = deadline.into();

        let drained = async {
            while held() > 0 {
                sleep(CUTOVER_POLL).await;
            }
        };
        if timeout_at(deadline, drained).await.is_err() {
            return Err(refused(format!(
                "clients still held {} servers of the old shards after {CUTOVER_DEADLINE:?}",
                held()
            )));
        }

        // Each in a task: stopped at the deadline, this doesn't leave a
        // server with a reply on its way to its next client.
        let (source, _) = &self.pools[0];
        let mark = |shard| tokio::spawn(mark(source.clone(), shard));
        let marks = join_all((0..self.shards.len()).map(mark));
        let applied = async {
            for (shard, mark) in self.shards.iter().zip(marks.await) {
                let mark = mark.unwrap_or(Err(Error::ServerError))?;
                while shard.progress.applied.load(Ordering::Relaxed) < mark {
                    sleep(CUTOVER_POLL).await;
                }
            }
            Ok(())
        };
        let behind = |_| {
            refused(format!(
                "the new shards were still behind after {CUTOVER_DEADLINE:?}"
            ))
        };
        timeout_at(deadline, applied).await.map_err(behind)?
    }

    /// Why a reload doesn't give the database the config `config` has for
    /// it, if it's another than the one its pools run.
    fn kept(&self, config: &Config) -> Option<String> {
        let (source, target) = &self.pools[0];
        let file = config.pools.get(&self.db);
        let file = file.map(|pool| pool.hash_value_inheriting(config.plugins.as_ref()));
        let outcome = self.outcome.lock();
        let runs = match *outcome {
            Outcome::Done => target.config_hash,
            _ => source.config_hash,
        };
        let why = outcome.keeps(runs, file)?;
        Some(format!("[pool: {}] not reloaded: {why}", self.db))
    }

    fn status(&self) -> impl Iterator<Item = Status> + '_ {
        self.shards.iter().enumerate().map(|(shard, moved)| {
            let outcome = self.outcome.lock();
            let running = *outcome == Outcome::Running;
            let streaming = moved.progress.streaming.load(Ordering::Relaxed);
            let wal = moved.wal.load(Ordering::Relaxed);
            // 0 until the first change, or word that there is none, comes.
            let applied = moved.progress.applied.load(Ordering::Relaxed);
            Status {
                database: self.db.clone(),
                shard,
                state: outcome.state(streaming),
                copied: moved.progress.copied.load(Ordering::Relaxed),
                lag: (running && applied > 0).then(|| wal.saturating_sub(applied)),
                retained: running.then(|| moved.retained.load(Ordering::Relaxed)),
                error: match &*outcome {
                    Outcome::Failed(why) => why.clone(),
                    _ => String::new(),
                },
            }
        })
    }
}

/// Starts moving the rows of the database `db` to the shards of its
/// `reshard` section, replicating as its user `user`.
pub async fn start(db: &str, user: &str, client_server_map: ClientServerMap) -> Result<(), Error> {
    let mut reshards = RESHARDS.lock().await;
    let config = get_config();
    let Some(pool_config) = config.pools.get(db) else {
        return Err(refused(format!("no pool {db}")));
    };
    let (Some(reshard), Some(resharded)) = (&pool_config.reshard, pool_config.resharded()) else {
        return Err(refused(format!("pool {db} has no reshard section")));
    };
    if reshards.contains_key(db) {
        return Err(refused(format!("pool {db} has a resharding already")));
    }

    let mut pools = Vec::new();
    let mut address_id = 0;
    for pool_user in pool_config.users.values() {
        let name = &pool_user.username;
        let Some(source) = get_pool(db, name) else {
            return Err(refused(format!("pool {db} isn't loaded for user {name}")));
        };
        let map = client_server_map.clone();
        let target = ConnectionPool::new(&config, db, &resharded, pool_user, map, &mut address_id);
        let target = target.await?;
        if target.validate().await.is_err() {
            return Err(refused(format!(
                "user {name} can't connect to the new shards"
            )));
        }
        target.load_schema().await;
        pools.push((source, target));
    }
    let replicates = |(source, _): &(ConnectionPool, _)| source.settings.user.username == user;
    let Some(replicating) = pools.iter().position(replicates) else {
        return Err(refused(format!("pool {db} has no user {user}")));
    };
    pools.swap(0, replicating);
    let (source, target) = &pools[0];
    let replica = preflight(source, target).await?;

    info!(
        "[pool: {}] resharding from {} shards to {}, session_replication_role {}",
        db,
        source.shards(),
        target.shards(),
        if replica { "replica" } else { "origin" }
    );
    let resharding = Arc::new(Resharding {
        db: db.to_string(),
        shards: (0..source.shards()).map(|_| Shard::default()).collect(),
        pools,
        config: reshard.clone(),
        replica,
        outcome: Mutex::new(Outcome::Running),
        ended: Notify::new(),
    });
    let task = tokio::spawn(resharding.clone().run());
    reshards.insert(db.to_string(), (resharding, task));
    Ok(())
}

/// Moves the clients of the database `db` to its new shards, if `commit`
/// agrees once the new shards have every change: see `Resharding::cutover`.
pub async fn cutover(
    db: &str,
    client_server_map: ClientServerMap,
    commit: impl FnOnce(u64) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut reshards = RESHARDS.lock().await;
    let Some((resharding, task)) = reshards.get_mut(db) else {
        return Err(refused(format!("pool {db} has no resharding")));
    };
    let paused = Instant::now();
    resharding.cutover(commit).await?;
    info!(
        "[pool: {}] cut over to its new shards: its clients waited {:?}",
        db,
        paused.elapsed()
    );
    let _ = task.await;
    drop(reshards);
    settle(client_server_map).await;
    Ok(())
}

/// Stops the resharding of the database `db`, which stays on its old
/// shards, and forgets it. The new shards keep what was copied.
pub async fn abort(db: &str, client_server_map: ClientServerMap) -> Result<(), Error> {
    let mut reshards = RESHARDS.lock().await;
    let Some((resharding, _)) = reshards.get(db) else {
        return Err(refused(format!("pool {db} has no resharding")));
    };
    resharding.end(Outcome::Failed("aborted".into()));
    if *resharding.outcome.lock() == Outcome::Done {
        return Err(refused(format!("pool {db} is cut over already")));
    }
    if let Some((_, task)) = reshards.remove(db) {
        let _ = task.await;
    }
    info!("[pool: {}] resharding aborted", db);
    drop(reshards);
    settle(client_server_map).await;
    Ok(())
}

/// Reloads the pools once a resharding is over. A reload during it left
/// its database as it was, and the config file hasn't changed since: the
/// next reload would find nothing to do. And the file says the database is
/// on its old shards: a database that isn't any more is told so.
async fn settle(client_server_map: ClientServerMap) {
    match ConnectionPool::from_config(client_server_map).await {
        Ok(()) => pool::load_schemas().await,
        Err(err) => error!("Config reload error: {:?}", err),
    }
}

/// How far each source shard of each resharding is.
pub async fn status() -> Vec<Status> {
    let reshards = RESHARDS.lock().await;
    let reshardings = reshards.values().map(|(resharding, _)| resharding);
    reshardings
        .flat_map(|resharding| resharding.status())
        .collect()
}

/// Why a reload to `config` would leave a database with a resharding as
/// it is, for each that `config` would change.
pub fn kept(reshards: &BTreeMap<String, Running>, config: &Config) -> Vec<String> {
    let kept = |(resharding, _): &Running| resharding.kept(config);
    reshards.values().filter_map(kept).collect()
}

/// What a reload does about the databases with a resharding. One that is
/// cut over and has the config it runs in the file is like any other again:
/// its resharding is forgotten. The others keep their pools as they are:
/// returned is why, as `kept` says it.
pub fn reload(reshards: &mut BTreeMap<String, Running>, config: &Config) -> Vec<String> {
    let kept = kept(reshards, config);
    reshards.retain(|_, (resharding, _)| {
        *resharding.outcome.lock() != Outcome::Done || resharding.kept(config).is_some()
    });
    kept
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slot_is_named_after_its_pool_and_shard() {
        assert_eq!(slot("sharded_db", 2), "pgcat_reshard_sharded_db_2");
        assert_eq!(slot("My-Pool.1", 0), "pgcat_reshard_my_pool_1_0");
        assert!(slot(&"x".repeat(100), 12345678).len() <= 63);
    }

    fn resharding(shards: usize) -> Resharding {
        Resharding {
            db: "db".into(),
            pools: Vec::new(),
            shards: (0..shards).map(|_| Shard::default()).collect(),
            config: crate::config::Reshard {
                max_wal_bytes: 100,
                shadow_reads: 0,
                shards: Default::default(),
            },
            replica: true,
            outcome: Mutex::new(Outcome::Running),
            ended: Notify::new(),
        }
    }

    fn states(resharding: &Resharding) -> Vec<&'static str> {
        resharding.status().map(|shard| shard.state).collect()
    }

    #[test]
    fn a_shard_copies_then_streams_until_the_resharding_ends() {
        let resharding = resharding(2);
        let streaming = |shard: usize| &resharding.shards[shard].progress.streaming;
        assert_eq!(states(&resharding), ["copying", "copying"]);
        assert!(!resharding.streaming());

        streaming(0).store(true, Ordering::Relaxed);
        assert_eq!(states(&resharding), ["streaming", "copying"]);
        assert!(!resharding.streaming());

        streaming(1).store(true, Ordering::Relaxed);
        assert_eq!(states(&resharding), ["streaming", "streaming"]);
        assert!(resharding.streaming());

        assert!(resharding.end(Outcome::Done));
        assert_eq!(states(&resharding), ["done", "done"]);
        assert!(!resharding.streaming());
    }

    #[test]
    fn a_resharding_ends_once_and_says_why_it_failed() {
        let resharding = resharding(1);
        assert!(resharding.end(Outcome::Failed("shard 0: gone".into())));
        assert!(!resharding.end(Outcome::Done));
        assert!(!resharding.end(Outcome::Failed("aborted".into())));

        let status: Vec<Status> = resharding.status().collect();
        assert_eq!(status[0].state, "failed");
        assert_eq!(status[0].error, "shard 0: gone");
    }

    #[test]
    fn lag_and_retained_wal_are_those_of_a_resharding_that_runs() {
        let resharding = resharding(1);
        let shard = &resharding.shards[0];
        shard.wal.store(1000, Ordering::Relaxed);
        shard.retained.store(300, Ordering::Relaxed);
        shard.progress.copied.store(7, Ordering::Relaxed);
        let status = || resharding.status().next().unwrap();

        // Nothing is applied yet: there is no position to be behind.
        assert_eq!((status().lag, status().retained), (None, Some(300)));
        assert_eq!(status().copied, 7);

        shard.progress.applied.store(900, Ordering::Relaxed);
        assert_eq!((status().lag, status().retained), (Some(100), Some(300)));

        // Applied since the shard was last watched.
        shard.progress.applied.store(1001, Ordering::Relaxed);
        assert_eq!(status().lag, Some(0));

        resharding.end(Outcome::Done);
        assert_eq!((status().lag, status().retained), (None, None));
    }

    #[test]
    fn a_reload_keeps_a_database_until_its_resharding_is_done_and_in_the_file() {
        let failed = Outcome::Failed("why".into());
        // The file has what the pools run: nothing to say, whatever the state.
        for outcome in [&Outcome::Running, &failed, &Outcome::Done] {
            assert_eq!(outcome.keeps(1, Some(1)), None);
        }
        // It has something else, or the database no more.
        for file in [Some(2), None] {
            assert!(Outcome::Running.keeps(1, file).unwrap().contains("CUTOVER"));
            assert!(failed.keeps(1, file).unwrap().contains("ABORT"));
            assert!(Outcome::Done.keeps(1, file).unwrap().contains("new shards"));
        }
    }

    #[test]
    fn what_would_change_a_moved_row_depends_on_the_role_it_is_written_in() {
        let checks = |replica| {
            let checks = rewrites("'t'::regclass", replica).into_iter();
            checks
                .map(|(check, _)| check)
                .collect::<Vec<_>>()
                .join("\n")
        };
        // In replica role the triggers that fire are those a subscription fires.
        assert!(!checks(true).contains("pg_trigger"));
        assert!(checks(false).contains("tgenabled IN ('O', 'R') AND tgtype & 28 <> 0"));
        // A subscription fires no rule.
        assert!(checks(true).contains("ev_enabled IN ('R', 'A')"));
        assert!(checks(false).contains("ev_enabled IN ('O', 'A')"));
        for replica in [true, false] {
            assert!(checks(replica).contains("row_security_active('t'::regclass)"));
            assert!(checks(replica).contains("attidentity = 'a'"));
        }
    }

    #[test]
    fn a_regclass_is_read_the_same_whatever_standard_conforming_strings_is() {
        assert_eq!(
            regclass("public.orders"),
            r#"E'"public"."orders"'::regclass"#
        );
        // A backslash can't end the string early.
        assert_eq!(
            regclass(r"public.x\'; DROP TABLE y; --"),
            r#"E'"public"."x\\''; DROP TABLE y; --"'::regclass"#
        );
    }

    #[test]
    fn a_table_is_quoted_as_sql_names_it() {
        assert_eq!(quoted("public.orders"), r#""public"."orders""#);
        assert_eq!(quoted(r#"My.we"ird"#), r#""My"."we""ird""#);
    }
}
