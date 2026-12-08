//! Shadow reads: while a pool's rows move to new shards (`reshard`), the
//! SELECTs its clients send are also run on the new shards, to compare how
//! long each takes and how each fails before the pool is cut over.
//!
//! A read is repeated if one sharding key sent it to one shard, and it's the
//! message a server was checked out for: not a write, not a statement for
//! every shard, not one in a transaction. The new shard is asked once the
//! client has its answer, in a transaction that can't write and is rolled
//! back, and its rows are dropped unread. At most `reads` run at once; one
//! more is dropped and counted, never queued.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use parking_lot::Mutex;
use tokio::sync::Semaphore;

use crate::errors::Error;
use crate::messages::{
    split_messages, sync, ExtendedProtocolData, Parse, NO_SERVER_CONNECTION, SERVER_CONNECTION_LOST,
};
use crate::plugins::statement_plans::StatementPlans;
use crate::pool::{get_all_pools, ConnectionPool};
use crate::query_router::QueryRouter;
use crate::server::Server;
use crate::sharding::Key;
use crate::sql_observer::label;
use crate::stats::ClientStats;
use crate::trace_context::{self, Pending};

/// The SQLSTATE of a statement's error, if it failed.
type Sqlstate = Option<[u8; 5]>;

/// Reads the new shards as the clients read the pool's.
#[derive(Debug)]
pub struct Shadow {
    /// The pool of the new shards.
    target: ConnectionPool,
    /// How many reads may still start.
    limit: Arc<Semaphore>,
    /// How the reads went.
    reads: Mutex<Reads>,
    /// The reads dropped because `limit` were running.
    dropped: AtomicU64,
}

impl Shadow {
    /// Reads `target` with up to `reads` SELECTs at once.
    pub fn new(target: ConnectionPool, reads: usize) -> Shadow {
        Shadow {
            target,
            limit: Arc::new(Semaphore::new(reads)),
            reads: Mutex::default(),
            dropped: AtomicU64::new(0),
        }
    }
}

/// A read the pool's shard is answering, for its key's new shard to answer
/// next.
pub struct Read {
    pub shadow: Arc<Shadow>,
    pub key: Key,
    /// The statements its Binds name, as pgcat prepares them on a server.
    pub prepared: Vec<Arc<Parse>>,
    /// The client's tenant, which the pool's tenant parameter holds.
    pub tenant: Option<String>,
    /// The read's span, if it's traced.
    pub span: Option<Pending>,
    /// How long the pool's shard took, and the SQLSTATE of its error.
    pub source: (Duration, Sqlstate),
}

/// The key an extended-protocol `batch` reads by and the statements it
/// names, if every Bind in it reads by that one key.
pub fn batch_read(
    batch: &VecDeque<ExtendedProtocolData>,
    statements: &StatementPlans,
    router: &QueryRouter,
    tenant: Option<&str>,
) -> Option<(Key, Vec<Arc<Parse>>)> {
    let mut read = None;
    let mut prepared = Vec::new();
    for message in batch {
        match message {
            ExtendedProtocolData::Bind { data, metadata, .. } => {
                // Without the prepared statement cache, pgcat doesn't know
                // which statement a Bind runs.
                let (name, parse, _) = metadata.as_ref()?;
                // The route is the name's: not if a Parse after the Bind
                // gave the name another statement.
                let cached = statements.cached(name)?;
                if !Arc::ptr_eq(&cached.parse, parse) {
                    return None;
                }
                let key = router.read_key(statements.route(name)?, Some(data), tenant)?;
                if read.as_ref().is_some_and(|read| *read != key) {
                    return None;
                }
                read = Some(key);
                prepared.push(parse.clone());
            }
            ExtendedProtocolData::Parse { metadata, .. } => {
                prepared.push(metadata.as_ref()?.1.clone())
            }
            ExtendedProtocolData::Describe { metadata, .. } => {
                prepared.extend(metadata.iter().map(|(_, parse, _)| parse.clone()))
            }
            _ => (),
        }
    }
    Some((read?, prepared))
}

impl Read {
    /// Notes a `reply` of the pool's shard, `took` after pgcat sent it the
    /// read: the last one is its answer.
    pub fn replied(&mut self, reply: &[u8], error: bool, took: Duration) {
        self.source.0 = took;
        if error && self.source.1.is_none() {
            self.source.1 = trace_context::sqlstate(reply);
        }
    }

    /// The client has its answer: the new shard gets `sent`, what the
    /// pool's shard got, unless as many reads as allowed are running.
    pub fn answered(self, sent: &BytesMut) {
        let Ok(permit) = self.shadow.limit.clone().try_acquire_owned() else {
            self.shadow.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let sent = sent.clone();
        tokio::spawn(async move {
            let target = self.repeat(&sent).await;
            self.shadow.reads.lock().record(self.source, target);
            drop(permit);
        });
    }

    /// Makes the read on the key's new shard: how long the shard took and
    /// the SQLSTATE of its error, or pgcat's SQLSTATE for no answer.
    async fn repeat(&self, sent: &BytesMut) -> Result<(Duration, Sqlstate), &'static str> {
        let target = &self.shadow.target;
        let shard = target.settings.shard_of(&self.key);
        let (mut server, address) = target
            .get(Some(shard), None, &ClientStats::default())
            .await
            .map_err(|_| NO_SERVER_CONNECTION)?;
        let server = &mut *server;
        // Not with the last client's settings.
        server
            .clear_startup_settings(
                &target.server_parameters(),
                target.settings.sync_application_name,
            )
            .await
            .map_err(|_| NO_SERVER_CONNECTION)?;

        let timeout = match target.settings.user.statement_timeout {
            0 => Duration::MAX,
            timeout => Duration::from_millis(timeout),
        };
        match tokio::time::timeout(timeout, self.ask(server, sent)).await {
            Ok(Ok((took, sqlstate))) => {
                server.stats().idle();
                if let Some(span) = &self.span {
                    trace_context::shadow_read(span, &address, took, sqlstate);
                }
                Ok((took, sqlstate))
            }
            // The server may still be answering.
            _ => {
                server.mark_bad("a shadow read got no answer");
                Err(SERVER_CONNECTION_LOST)
            }
        }
    }

    /// Asks `server` what the client asked, in a transaction that can't
    /// write and is rolled back: how long the answer took and the SQLSTATE
    /// of its error. `Err` leaves the server unfit for another statement.
    async fn ask(
        &self,
        server: &mut Server,
        sent: &BytesMut,
    ) -> Result<(Duration, Sqlstate), Error> {
        server.query_checked("BEGIN READ ONLY").await?;
        // Rolled back with the transaction.
        if let Some(guard) = &self.shadow.target.settings.tenant_guard {
            server
                .sync_tenant(guard.parameter(), self.tenant.as_deref())
                .await?;
        }

        let start = Instant::now();
        let error = self.send(server, sent).await?;
        let took = start.elapsed();

        server.query_checked("ROLLBACK").await?;
        server.checkin_cleanup().await?;
        Ok((took, error.as_deref().and_then(trace_context::sqlstate)))
    }

    /// Sends `server` the read after the statements it names that the
    /// server doesn't have: the first error it answers with.
    async fn send(&self, server: &mut Server, sent: &BytesMut) -> Result<Option<BytesMut>, Error> {
        for parse in &self.prepared {
            if server.has_prepared_statement(&parse.name) {
                continue;
            }
            // Each on its own: the server's cache drops the one statement
            // being prepared when an error comes.
            server.register_prepared_statement(parse, false).await?;
            let mut prepare: BytesMut = parse.as_ref().try_into()?;
            prepare.extend_from_slice(&sync());
            server.send(&prepare).await?;
            if let Some(error) = server.reply().await? {
                return Ok(Some(error));
            }
        }
        server.send(&without_parses(sent)?).await?;
        server.reply().await
    }
}

/// The messages without the Parses: the pool's server got those it didn't
/// have the statements of, and the new shard's may have others.
fn without_parses(messages: &BytesMut) -> Result<BytesMut, Error> {
    let kept = split_messages(messages)?
        .into_iter()
        .filter(|message| message[0] != b'P');
    Ok(kept.flatten().collect())
}

/// The upper bounds of the latency buckets, in seconds.
const BUCKETS: [f64; 14] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// How long reads took, as a Prometheus histogram.
#[derive(Debug, Default)]
struct Latency {
    /// The reads that took no longer than each of `BUCKETS`.
    buckets: [u64; BUCKETS.len()],
    count: u64,
    seconds: f64,
}

impl Latency {
    fn observe(&mut self, took: Duration) {
        let seconds = took.as_secs_f64();
        for (bucket, bound) in self.buckets.iter_mut().zip(BUCKETS) {
            *bucket += u64::from(seconds <= bound);
        }
        self.count += 1;
        self.seconds += seconds;
    }

    /// The histogram's lines with these `labels`.
    fn lines(&self, labels: &str) -> Vec<String> {
        let name = "pgcat_shadow_read_duration_seconds";
        let bounds = BUCKETS.iter().map(f64::to_string);
        let buckets = bounds
            .zip(self.buckets)
            .chain([("+Inf".into(), self.count)]);
        let mut lines: Vec<String> = buckets
            .map(|(bound, count)| format!("{name}_bucket{{{labels},le=\"{bound}\"}} {count}"))
            .collect();
        lines.push(format!("{name}_sum{{{labels}}} {}", self.seconds));
        lines.push(format!("{name}_count{{{labels}}} {}", self.count));
        lines
    }
}

/// How a pool's shadow reads went.
#[derive(Debug, Default)]
struct Reads {
    /// How long the pool's shards took for the reads the new shards
    /// answered, and how long those took.
    source: Latency,
    target: Latency,
    /// The reads by how each side went: `ok`, or a SQLSTATE.
    outcomes: BTreeMap<(String, String), u64>,
}

impl Reads {
    fn record(
        &mut self,
        source: (Duration, Sqlstate),
        target: Result<(Duration, Sqlstate), &'static str>,
    ) {
        let outcome = |sqlstate: Sqlstate| match sqlstate {
            Some(sqlstate) => String::from_utf8_lossy(&sqlstate).into_owned(),
            None => "ok".into(),
        };
        let target = match target {
            Ok((took, sqlstate)) => {
                self.source.observe(source.0);
                self.target.observe(took);
                outcome(sqlstate)
            }
            Err(sqlstate) => sqlstate.into(),
        };
        *self
            .outcomes
            .entry((outcome(source.1), target))
            .or_default() += 1;
    }
}

/// The shadow reads' lines for the Prometheus `/metrics` page: none unless
/// a pool has them.
pub fn prometheus_lines() -> Vec<String> {
    let (mut latency, mut reads, mut dropped) = (vec![], vec![], vec![]);
    let mut pools: Vec<_> = get_all_pools().into_iter().collect();
    pools.sort_by(|(a, _), (b, _)| (&a.db, &a.user).cmp(&(&b.db, &b.user)));
    for (pool, shadow) in pools
        .iter()
        .filter_map(|(id, pool)| Some((id, pool.shadow.load_full()?)))
    {
        let labels = format!(
            "pool=\"{}\",user=\"{}\"",
            label(&pool.db),
            label(&pool.user)
        );
        let recorded = shadow.reads.lock();
        latency.extend(recorded.source.lines(&format!("{labels},side=\"source\"")));
        latency.extend(recorded.target.lines(&format!("{labels},side=\"target\"")));
        for ((source, target), count) in &recorded.outcomes {
            reads.push(format!(
                "pgcat_shadow_reads_total{{{labels},source=\"{source}\",target=\"{target}\"}} {count}"
            ));
        }
        dropped.push(format!(
            "pgcat_shadow_reads_dropped_total{{{labels}}} {}",
            shadow.dropped.load(Ordering::Relaxed)
        ));
    }
    if dropped.is_empty() {
        return dropped;
    }

    let mut lines = vec![
        "# HELP pgcat_shadow_read_duration_seconds How long the reads repeated on the new \
         shards took, on the pool's shard (source) and on the new one (target)"
            .to_string(),
        "# TYPE pgcat_shadow_read_duration_seconds histogram".into(),
    ];
    lines.extend(latency);
    lines.push(
        "# HELP pgcat_shadow_reads_total Reads repeated on the new shards, by how each side \
         went: ok or the SQLSTATE of its error"
            .into(),
    );
    lines.push("# TYPE pgcat_shadow_reads_total counter".into());
    lines.extend(reads);
    lines.push(
        "# HELP pgcat_shadow_reads_dropped_total Reads not repeated on the new shards: as \
         many as allowed were running"
            .into(),
    );
    lines.push("# TYPE pgcat_shadow_reads_dropped_total counter".into());
    lines.extend(dropped);
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::simple_query;
    use crate::plugins::statement_plans::Cached;
    use crate::pool::PoolSettings;
    use crate::query_router::Chose;
    use bytes::BufMut;

    /// A message of this `code` and `body`.
    fn message(code: u8, body: &[u8]) -> BytesMut {
        let mut message = BytesMut::from(&[code][..]);
        message.put_i32(body.len() as i32 + 4);
        message.put(body);
        message
    }

    #[test]
    fn test_the_new_shard_gets_the_batch_without_its_parses() {
        let parse = message(b'P', b"s\0SELECT 1\0\0\0");
        let bind = message(b'B', b"\0s\0\0\0\0\0\0\0");
        let execute = message(b'E', b"\0\0\0\0\0");
        let sync = message(b'S', b"");
        let rest = [&bind[..], &execute, &sync].concat();

        let batch = BytesMut::from(&[&parse[..], &rest, &parse].concat()[..]);
        assert_eq!(without_parses(&batch).unwrap(), rest);
        let query = simple_query("SELECT 1");
        assert_eq!(without_parses(&query).unwrap(), query);
    }

    #[test]
    fn test_latency_counts_the_reads_within_each_bound() {
        let mut latency = Latency::default();
        for millis in [0, 1, 2, 30_000] {
            latency.observe(Duration::from_millis(millis));
        }
        let lines = latency.lines("pool=\"p\"");
        let name = "pgcat_shadow_read_duration_seconds";
        assert_eq!(lines.len(), BUCKETS.len() + 3);
        assert_eq!(
            lines[0],
            format!("{name}_bucket{{pool=\"p\",le=\"0.0005\"}} 1")
        );
        // A bound counts the reads that took exactly as long.
        assert_eq!(
            lines[1],
            format!("{name}_bucket{{pool=\"p\",le=\"0.001\"}} 2")
        );
        assert_eq!(
            lines[2],
            format!("{name}_bucket{{pool=\"p\",le=\"0.0025\"}} 3")
        );
        assert_eq!(
            lines[13],
            format!("{name}_bucket{{pool=\"p\",le=\"10\"}} 3")
        );
        assert_eq!(
            lines[14],
            format!("{name}_bucket{{pool=\"p\",le=\"+Inf\"}} 4")
        );
        assert_eq!(lines[15], format!("{name}_sum{{pool=\"p\"}} 30.003"));
        assert_eq!(lines[16], format!("{name}_count{{pool=\"p\"}} 4"));
    }

    #[test]
    fn test_reads_are_counted_by_how_each_side_went() {
        let mut reads = Reads::default();
        let took = Duration::from_millis(1);
        reads.record((took, None), Ok((took, None)));
        reads.record((took, None), Ok((took, None)));
        reads.record((took, None), Ok((took, Some(*b"42703"))));
        reads.record((took, Some(*b"22012")), Ok((took, Some(*b"22012"))));
        // Without the new shard's answer there is no latency to compare.
        reads.record((took, None), Err(SERVER_CONNECTION_LOST));

        let pair = |source: &str, target: &str| (source.to_string(), target.to_string());
        let outcomes = [
            (pair("22012", "22012"), 1),
            (pair("ok", "08006"), 1),
            (pair("ok", "42703"), 1),
            (pair("ok", "ok"), 2),
        ];
        assert_eq!(reads.outcomes, outcomes.into());
        assert_eq!((reads.source.count, reads.target.count), (4, 4));
    }

    /// A client's statement, as the pool's cache holds it.
    fn prepare(
        router: &QueryRouter,
        statements: &mut StatementPlans,
        name: &str,
        sql: &str,
    ) -> Arc<Parse> {
        let parse = message(b'P', format!("{name}\0{sql}\0\0\0").as_bytes());
        let parse = Arc::new(Parse::try_from(&parse).unwrap());
        let cached = Cached {
            parse: parse.clone(),
            hash: 0,
            rewritten: false,
            label: None,
            lists: None,
        };
        statements.cache(name.into(), Some(cached));
        let route = router.route_of(&router.parse(&simple_query(sql)).unwrap());
        statements.set(name.into(), None, None, Default::default(), route);
        parse
    }

    /// A Bind of a prepared statement with a key.
    fn bind(name: &str, parse: &Arc<Parse>, key: &str) -> ExtendedProtocolData {
        let mut bind = format!("\0{name}\0\0\0\0\u{1}").into_bytes();
        bind.put_i32(key.len() as i32);
        bind.put(key.as_bytes());
        bind.put_i16(0);
        let metadata = Some((name.to_string(), parse.clone(), 0));
        ExtendedProtocolData::create_new_bind(message(b'B', &bind), metadata, None, None)
    }

    /// The key a batch reads by and how many statements it names, once the
    /// router sent it by its first Bind.
    fn read(
        router: &mut QueryRouter,
        statements: &StatementPlans,
        batch: &[&ExtendedProtocolData],
    ) -> Option<(Key, usize)> {
        let batch: VecDeque<_> = batch.iter().copied().cloned().collect();
        router.set_shard(None, Chose::Nothing);
        let bound = batch.iter().find_map(|message| match message {
            ExtendedProtocolData::Bind { data, metadata, .. } => {
                Some((statements.route(&metadata.as_ref()?.0)?, data))
            }
            _ => None,
        });
        if let Some((route, bind)) = bound {
            router.bind(route, bind, false);
        }
        let (key, prepared) = batch_read(&batch, statements, router, None)?;
        Some((key, prepared.len()))
    }

    #[test]
    fn test_a_batch_reads_by_the_one_key_of_its_binds() {
        QueryRouter::setup();
        let mut router = QueryRouter::new();
        router.update_pool_settings(&PoolSettings {
            query_parser_enabled: true,
            query_parser_read_write_splitting: true,
            automatic_sharding_key: Some("data.id".into()),
            shards: 3,
            ..Default::default()
        });
        let mut statements = StatementPlans::default();
        let select = "SELECT * FROM data WHERE id = $1";
        let statement = prepare(&router, &mut statements, "read", select);
        let (five, six) = (bind("read", &statement, "5"), bind("read", &statement, "6"));
        let write = prepare(
            &router,
            &mut statements,
            "write",
            "DELETE FROM data WHERE id = $1",
        );
        let write = bind("write", &write, "5");
        let parse = ExtendedProtocolData::create_new_parse(
            BytesMut::new(),
            Some(("read".to_string(), statement, 0)),
        );
        let five_of = |count| Some((Key::Int(5), count));

        assert_eq!(read(&mut router, &statements, &[&five]), five_of(1));
        assert_eq!(read(&mut router, &statements, &[&five, &five]), five_of(2));
        assert_eq!(read(&mut router, &statements, &[&parse, &five]), five_of(2));
        // Not with two keys, a write, or no Bind.
        assert_eq!(read(&mut router, &statements, &[&five, &six]), None);
        assert_eq!(read(&mut router, &statements, &[&five, &write]), None);
        assert_eq!(read(&mut router, &statements, &[&write]), None);
        assert_eq!(read(&mut router, &statements, &[&parse]), None);
        // Not without the cache, or once the name is another statement.
        let ExtendedProtocolData::Bind { data, .. } = &five else {
            unreachable!()
        };
        let uncached = ExtendedProtocolData::create_new_bind(data.clone(), None, None, None);
        assert_eq!(read(&mut router, &statements, &[&uncached]), None);
        prepare(&router, &mut statements, "read", select);
        assert_eq!(read(&mut router, &statements, &[&five]), None);
    }
}
