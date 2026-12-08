//! The connections to one server, kept open for the next client.
//!
//! A client holds a slot while it has a connection. With a slot, it takes an
//! idle connection, or opens one if none is idle. A connection is idle again
//! before its slot is free, so the pool never has more connections than
//! slots: `max_size`, and `reserve_size` more that are only for a client that
//! has waited half its `connect_timeout`.

use std::collections::VecDeque;
use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::{interval_at, sleep, timeout, Instant};

use super::ServerPool;
use crate::errors::Error;
use crate::server::Server;

pub struct Options {
    /// Connections that clients can hold at once.
    pub max_size: u32,
    /// More of them, for clients that have waited half their `connect_timeout`.
    pub reserve_size: u32,
    /// Connections kept idle, open before a client wants them.
    pub min_idle: u32,
    /// How long a client waits for a connection.
    pub connect_timeout: Duration,
    /// How long a connection stays idle before it's closed.
    pub idle_timeout: Duration,
    /// How long a connection lives.
    pub max_lifetime: Duration,
    /// How often the idle connections are checked for the two above.
    pub reaper_rate: Duration,
    /// The connection idle the longest is used next, not the one used last.
    pub round_robin: bool,
}

/// What `SHOW DATABASES` and the metrics report of a pool.
#[derive(Debug)]
pub struct State {
    /// Open connections, idle or held by a client.
    pub connections: u32,
    pub idle_connections: u32,
    pub statistics: Statistics,
}

/// Connections opened and closed since the pool was made.
#[derive(Debug)]
pub struct Statistics {
    pub connections_created: u64,
    pub connections_closed_broken: u64,
    pub connections_closed_max_lifetime: u64,
    pub connections_closed_idle_timeout: u64,
}

#[derive(Clone)]
pub struct Pool(Arc<Shared>);

struct Shared {
    connector: ServerPool,
    options: Options,
    slots: Arc<Semaphore>,
    reserve: Arc<Semaphore>,
    /// The next connection to use is at the front.
    idle: Mutex<VecDeque<Idle>>,
    /// Wakes `maintain` when fewer than `min_idle` connections may be idle.
    low: Arc<Notify>,
    /// One `fill` at a time, so each is done only when `min_idle` are idle.
    filling: tokio::sync::Mutex<()>,
    created: AtomicU64,
    closed_broken: AtomicU64,
    closed_max_lifetime: AtomicU64,
    closed_idle_timeout: AtomicU64,
}

struct Idle {
    server: Server,
    born: Instant,
    since: Instant,
}

/// A connection a client holds. Dropped, it's idle again, or closed if it
/// can't be used again.
pub struct PooledConnection {
    /// `None` only once dropped.
    server: Option<Server>,
    born: Instant,
    pool: Arc<Shared>,
    _slot: OwnedSemaphorePermit,
}

impl Pool {
    /// A pool that opens its `min_idle` connections on the side.
    pub fn new(connector: ServerPool, options: Options) -> Pool {
        let shared = Arc::new(Shared {
            slots: Arc::new(Semaphore::new(options.max_size as usize)),
            reserve: Arc::new(Semaphore::new(options.reserve_size as usize)),
            idle: Mutex::default(),
            low: Arc::new(Notify::new()),
            filling: tokio::sync::Mutex::default(),
            created: AtomicU64::new(0),
            closed_broken: AtomicU64::new(0),
            closed_max_lifetime: AtomicU64::new(0),
            closed_idle_timeout: AtomicU64::new(0),
            connector,
            options,
        });
        shared.low.notify_one();
        tokio::spawn(maintain(Arc::downgrade(&shared), shared.low.clone()));
        Pool(shared)
    }

    /// Waits until `min_idle` connections are idle: `Err` if one can't be opened.
    pub async fn fill(&self) -> Result<(), Error> {
        self.0.fill().await
    }

    /// A connection, once the client has waited its turn for one.
    pub async fn get(&self) -> Result<PooledConnection, Error> {
        let pool = &self.0;
        let mut last_error = None;
        let checkout = async {
            let slot = pool.slot().await;
            let (server, born) = match pool.take_idle() {
                Some(idle) => (idle.server, idle.born),
                None => (pool.connect(&mut last_error).await, Instant::now()),
            };
            PooledConnection {
                server: Some(server),
                born,
                pool: pool.clone(),
                _slot: slot,
            }
        };
        match timeout(pool.options.connect_timeout, checkout).await {
            Ok(connection) => Ok(connection),
            Err(_) => {
                let message = match last_error {
                    Some(err) => {
                        format!("no server connection within connect_timeout (last error: {err})")
                    }
                    None => "no server connection within connect_timeout".into(),
                };
                Err(Error::SocketError(message))
            }
        }
    }

    /// The slots taken: one by each client that has a connection or waits
    /// to open it, and by `fill` while it opens one.
    pub fn held(&self) -> usize {
        let options = &self.0.options;
        (options.max_size + options.reserve_size) as usize
            - self.0.slots.available_permits()
            - self.0.reserve.available_permits()
    }

    pub fn state(&self) -> State {
        let count = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let statistics = Statistics {
            connections_created: count(&self.0.created),
            connections_closed_broken: count(&self.0.closed_broken),
            connections_closed_max_lifetime: count(&self.0.closed_max_lifetime),
            connections_closed_idle_timeout: count(&self.0.closed_idle_timeout),
        };
        let closed = statistics.connections_closed_broken
            + statistics.connections_closed_max_lifetime
            + statistics.connections_closed_idle_timeout;
        State {
            // The counters aren't read at one instant: never below zero.
            connections: statistics.connections_created.saturating_sub(closed) as u32,
            idle_connections: self.0.idle.lock().len() as u32,
            statistics,
        }
    }
}

impl Shared {
    /// A slot, once one is free: one of the reserve only after half the
    /// `connect_timeout`, which leaves the other half to open a connection.
    async fn slot(&self) -> OwnedSemaphorePermit {
        let reserve = async {
            sleep(self.options.connect_timeout / 2).await;
            self.reserve.clone().acquire_owned().await
        };
        let slot = tokio::select! {
            biased;
            slot = self.slots.clone().acquire_owned() => slot,
            slot = reserve => slot,
        };
        slot.expect("the pool never closes its semaphores")
    }

    fn take_idle(&self) -> Option<Idle> {
        let mut idle = self.idle.lock();
        let taken = idle.pop_front();
        if idle.len() < self.options.min_idle as usize {
            self.low.notify_one();
        }
        taken
    }

    fn add_idle(&self, server: Server, born: Instant) {
        let idle = Idle {
            server,
            born,
            since: Instant::now(),
        };
        match self.options.round_robin {
            true => self.idle.lock().push_back(idle),
            false => self.idle.lock().push_front(idle),
        }
    }

    /// A new connection, if the server answers within the `connect_timeout`.
    async fn open(&self) -> Result<Server, Error> {
        let silent = || Error::SocketError("server silent for connect_timeout".into());
        let server = timeout(self.options.connect_timeout, self.connector.connect())
            .await
            .map_err(|_| silent())??;
        self.created.fetch_add(1, Ordering::Relaxed);
        Ok(server)
    }

    /// Opens a connection, however many tries it takes: the client that
    /// waits for it gives up at its `connect_timeout`.
    async fn connect(&self, last_error: &mut Option<Error>) -> Server {
        let mut wait = Duration::from_millis(200);
        loop {
            match self.open().await {
                Ok(server) => return server,
                Err(err) => {
                    log::debug!("Server connection attempt failed, will retry: {}", err);
                    *last_error = Some(err);
                }
            }
            wait = (wait * 2).min(self.options.connect_timeout / 2);
            sleep(wait).await;
        }
    }

    /// The connection a client held is idle again, or closed.
    fn check_in(&self, server: Server, born: Instant) {
        // A transaction left open, by an error on the way, ends with its
        // connection: it's rolled back. So does what a client set on it, if
        // the error skipped its cleanup.
        if server.is_bad() || server.in_transaction() || server.left_unclean() {
            self.closed_broken.fetch_add(1, Ordering::Relaxed);
            self.low.notify_one();
        } else {
            self.add_idle(server, born);
        }
    }

    /// Closes the idle connections that have been idle, or open, too long.
    fn reap(&self) {
        self.idle.lock().retain(|idle| {
            let closed = if idle.since.elapsed() >= self.options.idle_timeout {
                &self.closed_idle_timeout
            } else if idle.born.elapsed() >= self.options.max_lifetime {
                &self.closed_max_lifetime
            } else {
                return true;
            };
            closed.fetch_add(1, Ordering::Relaxed);
            false
        });
    }

    /// Opens connections until `min_idle` are idle, as far as there's room.
    async fn fill(&self) -> Result<(), Error> {
        let _filling = self.filling.lock().await;
        loop {
            let Ok(_slot) = self.slots.try_acquire() else {
                return Ok(());
            };
            // The slot is for the new connection. The idle ones need a free
            // slot each too, or clients could hold `max_size` connections
            // with more left idle. The lock keeps a connection from going
            // idle between the two counts.
            let room = {
                let idle = self.idle.lock();
                idle.len() < self.options.min_idle as usize
                    && idle.len() <= self.slots.available_permits()
            };
            if !room {
                return Ok(());
            }
            let server = self.open().await?;
            self.add_idle(server, Instant::now());
        }
    }
}

/// Reaps and fills the pool, at its `reaper_rate` and when it's `low`, until
/// the pool is dropped.
async fn maintain(pool: Weak<Shared>, low: Arc<Notify>) {
    let Some(rate) = pool.upgrade().map(|pool| pool.options.reaper_rate) else {
        return;
    };
    // Tokio panics on a zero interval period, which would silently stop reaping
    // and min_idle filling if a caller passed Duration::ZERO directly.
    let rate = rate.max(Duration::from_millis(1));
    let mut ticks = interval_at(Instant::now() + rate, rate);
    loop {
        tokio::select! {
            _ = ticks.tick() => (),
            _ = low.notified() => (),
        }
        let Some(pool) = pool.upgrade() else {
            return;
        };
        pool.reap();
        if let Err(err) = pool.fill().await {
            log::debug!("Pool fill failed: {}", err);
        }
    }
}

impl Deref for PooledConnection {
    type Target = Server;

    fn deref(&self) -> &Server {
        self.server
            .as_ref()
            .expect("the server is there until dropped")
    }
}

impl DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Server {
        self.server
            .as_mut()
            .expect("the server is there until dropped")
    }
}

impl Drop for PooledConnection {
    /// The server is checked in here, and its slot freed after: fields are
    /// dropped once this returns.
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            self.pool.check_in(server, self.born);
        }
    }
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.state().fmt(f)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::config::{Address, User};
    use std::future::Future;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    struct RemovedOnDrop(PathBuf);

    impl Drop for RemovedOnDrop {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A server that lets every client in, at a UNIX socket of its own, for
    /// as long as the test runs.
    fn postgres() -> Address {
        answering(|_| Vec::new())
    }

    /// One that answers a query with the messages of `answer`.
    pub(crate) fn answering(answer: impl Fn(&str) -> Vec<u8> + Send + Sync + 'static) -> Address {
        static SERVERS: AtomicUsize = AtomicUsize::new(0);
        let server = SERVERS.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("pgcat-{}-{server}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let listener = UnixListener::bind(dir.join(".s.PGSQL.5432")).unwrap();
        let address = Address {
            host: dir.to_str().unwrap().into(),
            port: 5432,
            ..Address::default()
        };

        let answer = Arc::new(answer);
        tokio::spawn(async move {
            let _dir = RemovedOnDrop(dir);
            while let Ok((mut client, _)) = listener.accept().await {
                let answer = answer.clone();
                tokio::spawn(async move {
                    let startup = client.read_i32().await.unwrap() as usize - 4;
                    client.read_exact(&mut vec![0; startup]).await.unwrap();
                    // AuthenticationOk and ReadyForQuery.
                    let ready = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
                    client.write_all(ready).await.unwrap();
                    // Open until the pool closes it.
                    while let Ok(code) = client.read_u8().await {
                        let length = client.read_i32().await.unwrap() as usize - 4;
                        let mut body = vec![0; length];
                        client.read_exact(&mut body).await.unwrap();
                        if code == b'Q' {
                            let query = String::from_utf8_lossy(&body[..length - 1]);
                            client.write_all(&answer(&query)).await.unwrap();
                        }
                    }
                });
            }
        });
        address
    }

    /// The options of a pool of one connection, which nothing closes.
    pub(crate) fn options() -> Options {
        Options {
            max_size: 1,
            reserve_size: 0,
            min_idle: 0,
            connect_timeout: Duration::from_millis(300),
            idle_timeout: Duration::from_secs(3600),
            max_lifetime: Duration::from_secs(3600),
            reaper_rate: Duration::from_millis(10),
            round_robin: false,
        }
    }

    pub(crate) fn pool(address: Address, options: Options) -> Pool {
        let connector = ServerPool::new(
            address,
            User::default(),
            "db",
            Default::default(),
            Default::default(),
            None,
            false,
            false,
            0,
        );
        Pool::new(connector, options)
    }

    /// (open, idle) connections.
    fn connections(pool: &Pool) -> (u32, u32) {
        let state = pool.state();
        (state.connections, state.idle_connections)
    }

    /// Waits for what the pool does on the side.
    async fn eventually(mut done: impl FnMut() -> bool) {
        let wait = async {
            while !done() {
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(Duration::from_secs(5), wait).await.unwrap()
    }

    async fn waited<T>(wait: impl Future<Output = T>) -> (T, Duration) {
        let start = Instant::now();
        (wait.await, start.elapsed())
    }

    fn id(server: &PooledConnection) -> i32 {
        server.stats().server_id()
    }

    #[tokio::test]
    async fn an_idle_connection_is_used_again() {
        let pool = pool(postgres(), options());

        let first = id(&pool.get().await.unwrap());
        let second = id(&pool.get().await.unwrap());

        assert_eq!(first, second);
        assert_eq!(connections(&pool), (1, 1));
    }

    #[tokio::test]
    async fn a_connection_given_back_with_what_a_client_set_on_it_is_closed() {
        let cleaned = ServerPool::new(
            postgres(),
            User::default(),
            "db",
            Default::default(),
            Default::default(),
            None,
            true,
            false,
            0,
        );
        let pool = Pool::new(cleaned, options());

        // An error took it back before its cleanup ran.
        let mut held = pool.get().await.unwrap();
        let first = id(&held);
        held.mark_session_set();
        drop(held);

        assert_eq!(connections(&pool), (0, 0));
        assert_eq!(pool.state().statistics.connections_closed_broken, 1);
        assert_ne!(id(&pool.get().await.unwrap()), first);
    }

    #[tokio::test]
    async fn a_client_waits_for_a_connection_until_its_timeout() {
        let pool = pool(postgres(), options());
        let held = pool.get().await.unwrap();

        let (second, wait) = waited(pool.get()).await;
        assert!(second.is_err());
        assert!(wait >= Duration::from_millis(300));

        drop(held);
        assert!(pool.get().await.is_ok());
        assert_eq!(connections(&pool), (1, 1));
    }

    #[tokio::test]
    async fn the_reserve_is_for_a_client_that_waited() {
        let options = Options {
            reserve_size: 1,
            ..options()
        };
        let pool = pool(postgres(), options);
        let _first = pool.get().await.unwrap();

        let (second, wait) = waited(pool.get()).await;
        assert!(second.is_ok());
        assert!(wait >= Duration::from_millis(150));

        assert!(pool.get().await.is_err());
        assert_eq!(connections(&pool), (2, 0));
    }

    #[tokio::test]
    async fn the_connection_used_last_is_next_unless_round_robin() {
        for round_robin in [false, true] {
            let options = Options {
                max_size: 2,
                round_robin,
                ..options()
            };
            let pool = pool(postgres(), options);
            let (first, second) = (pool.get().await.unwrap(), pool.get().await.unwrap());
            let (longest_idle, used_last) = (id(&first), id(&second));
            drop(first);
            drop(second);

            let next = id(&pool.get().await.unwrap());
            assert_eq!(next, [used_last, longest_idle][round_robin as usize]);
        }
    }

    #[tokio::test]
    async fn min_idle_connections_are_open_as_far_as_max_size_allows() {
        let options = Options {
            max_size: 2,
            min_idle: 2,
            ..options()
        };
        let pool = pool(postgres(), options);
        pool.fill().await.unwrap();
        assert_eq!(connections(&pool), (2, 2));

        // A third connection would be one more than `max_size`.
        let mut held = pool.get().await.unwrap();
        sleep(Duration::from_millis(50)).await;
        assert_eq!(connections(&pool), (2, 1));

        // A broken connection is closed, and another opened in its place.
        held.mark_bad("test");
        drop(held);
        eventually(|| connections(&pool) == (2, 2)).await;
        let statistics = pool.state().statistics;
        assert_eq!(statistics.connections_created, 3);
        assert_eq!(statistics.connections_closed_broken, 1);
    }

    #[tokio::test]
    async fn idle_connections_are_closed_at_their_timeouts() {
        let idle_timeout = Options {
            idle_timeout: Duration::from_millis(50),
            ..options()
        };
        let max_lifetime = Options {
            max_lifetime: Duration::from_millis(50),
            ..options()
        };
        for options in [idle_timeout, max_lifetime] {
            let pool = pool(postgres(), options);
            drop(pool.get().await.unwrap());
            assert_eq!(connections(&pool), (1, 1));

            eventually(|| connections(&pool) == (0, 0)).await;
            let statistics = pool.state().statistics;
            let closed = statistics.connections_closed_idle_timeout
                + statistics.connections_closed_max_lifetime;
            assert_eq!(closed, 1);
        }
    }

    #[tokio::test]
    async fn no_connection_to_a_server_that_is_down() {
        let down = Address {
            host: "/nowhere".into(),
            ..Address::default()
        };
        let options = Options {
            min_idle: 1,
            ..options()
        };
        let pool = pool(down, options);

        assert!(pool.fill().await.is_err());
        let (server, wait) = waited(pool.get()).await;
        assert!(server.is_err());
        assert!(wait >= Duration::from_millis(300));
        assert_eq!(connections(&pool), (0, 0));
    }

    #[tokio::test]
    async fn no_connection_to_a_server_that_is_silent() {
        let dir = std::env::temp_dir().join(format!("pgcat-{}-silent", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let _dir = RemovedOnDrop(dir.clone());
        // Clients connect to it, and are never answered.
        let _listener = UnixListener::bind(dir.join(".s.PGSQL.5432")).unwrap();
        let silent = Address {
            host: dir.to_str().unwrap().into(),
            port: 5432,
            ..Address::default()
        };
        let options = Options {
            min_idle: 1,
            ..options()
        };
        let pool = pool(silent, options);

        let filled = timeout(Duration::from_secs(5), pool.fill()).await;
        assert!(filled.expect("gives up at the connect_timeout").is_err());
        assert_eq!(connections(&pool), (0, 0));
    }

    #[tokio::test]
    async fn zero_reaper_rate_does_not_stop_maintenance() {
        let options = Options {
            min_idle: 1,
            reaper_rate: Duration::ZERO,
            ..options()
        };
        let pool = pool(postgres(), options);
        eventually(|| connections(&pool) == (1, 1)).await;
    }

    #[tokio::test]
    async fn connect_timeout_keeps_the_last_connection_error() {
        let down = Address {
            host: "/nowhere".into(),
            ..Address::default()
        };
        let pool = pool(down, options());

        let err = pool.get().await.err().unwrap().to_string();
        assert!(
            err.contains("no server connection within connect_timeout"),
            "unexpected error: {err}"
        );
        assert!(
            err.contains("last error:"),
            "expected underlying error in timeout message, got: {err}"
        );
        assert!(
            err.contains("No such file") || err.contains("os error 2"),
            "expected OS error from /nowhere in timeout message, got: {err}"
        );
    }
}
