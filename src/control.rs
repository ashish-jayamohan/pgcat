//! The control plane: an HTTP API through which several pgcat instances are
//! run as one (`fleet`, and the `pgcatctl` binary).
//!
//! An instance is sent `.wasm` bundles and config files. It checks a config
//! when it gets it (`stage`) and runs it when told to (`apply`), so every
//! instance has accepted a config before any runs it.
//!
//! A database that is resharded is cut over on every instance at once.
//! Each holds the database's clients (`fence`) while the instance that
//! moves the rows cuts over (`cutover`), which puts the staged config, with
//! the database on its new shards, in place: that file is where the
//! database is, through a restart of any instance. A fence belongs to the
//! cutover run that asked for it, and only that run's cutover goes through
//! under it.
//!
//! Every request carries `control_token`. With `tls_certificate` set the API
//! is HTTPS on `host`; without, it's on the loopback interface only, as the
//! token would cross the network in the clear.

pub mod fleet;

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use hmac::{Hmac, Mac};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::header::{HeaderValue, AUTHORIZATION};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use log::{debug, error, info};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use serde_derive::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

use crate::admin::reload_now;
use crate::config::{self, get_config, Config, VERSION};
use crate::errors::Error;
use crate::pool::{get_all_pools, ClientServerMap, ConnectionPool, PoolIdentifier, PoolMap};
use crate::reshard;
use crate::tls::Tls;

/// The most a request's body may be: a `.wasm` bundle's size.
const MAX_BODY: usize = 64 << 20;

/// How long a fence waits for the database's clients to give back the
/// servers they hold. Past it they go on.
const FENCE_DEADLINE: Duration = Duration::from_secs(5);

/// How long a connection may take to start: its TLS handshake.
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(10);

/// What an instance says of itself.
#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq)]
pub struct Status {
    pub node_id: u64,
    pub version: String,
    /// The SHA-256 of the config file it runs.
    pub config: String,
    /// The SHA-256 of the config it checked last, for `apply`.
    pub staged: Option<String>,
    /// The databases whose clients it holds.
    pub fenced: Vec<String>,
    /// The databases whose rows it moves to new shards: how far each source
    /// shard is, as `RESHARD STATUS` says it.
    pub reshards: BTreeMap<String, Vec<String>>,
}

/// The answer to a request, or the status and reason it's refused with.
type Reply = Result<String, (StatusCode, String)>;

fn conflict(why: impl ToString) -> (StatusCode, String) {
    (StatusCode::CONFLICT, why.to_string())
}

fn failed(err: std::io::Error) -> (StatusCode, String) {
    (StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
}

/// The fenced databases, each with the cutover runs that fenced it. Its
/// clients wait until every run has lifted its fence.
type Fences = BTreeMap<String, BTreeSet<String>>;

/// It's locked while pools are published: a fenced database has no pool
/// that isn't paused.
static FENCED: Lazy<Mutex<Fences>> = Lazy::new(Default::default);

/// The config pgcat checked last, with the file it's read from.
static STAGED: Mutex<Option<Arc<(Config, Bytes)>>> = Mutex::new(None);

/// The staged config, if it's the one of that SHA-256.
fn staged(sha256: &str) -> Option<Arc<(Config, Bytes)>> {
    let staged = STAGED.lock().clone();
    staged.filter(|staged| staged.0.sha256 == sha256)
}

/// The fences, as JSON: what a restart reads.
fn fence_file() -> String {
    format!("{}.fenced", get_config().path)
}

/// Writes the file whole or not at all: a reader never sees half of it.
/// Only pgcat's user can read it: a config has passwords.
fn write_atomically(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    // A name of its own: two writers don't share it.
    let partial = format!("{}.{:x}.partial", path.display(), rand::random::<u64>());
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);

    let written = options.open(&partial).and_then(|mut file| {
        file.write_all(contents)?;
        file.sync_all()?;
        std::fs::rename(&partial, path)
    });
    if written.is_err() {
        let _ = std::fs::remove_file(&partial);
    }
    written?;

    // The file is in place. It stays so through a power loss once its
    // directory is on disk too.
    #[cfg(unix)]
    {
        let dir = path.parent().filter(|dir| !dir.as_os_str().is_empty());
        let dir = dir.unwrap_or(Path::new("."));
        if let Err(err) = std::fs::File::open(dir).and_then(|dir| dir.sync_all()) {
            error!("{} isn't synced to disk: {}", dir.display(), err);
        }
    }
    Ok(())
}

/// `write_atomically`, for a request's body: off the threads clients are
/// served on.
async fn save(path: impl AsRef<Path>, contents: Bytes) -> Result<(), (StatusCode, String)> {
    let path = path.as_ref().to_owned();
    let written = tokio::task::spawn_blocking(move || write_atomically(&path, &contents));
    written
        .await
        .map_err(std::io::Error::other)
        .flatten()
        .map_err(failed)
}

/// The SHA-256 of the file, if it can be read.
async fn sha256_of(path: &str) -> Option<String> {
    let contents = tokio::fs::read(path).await.ok()?;
    Some(format!("{:x}", Sha256::digest(contents)))
}

/// Whether the request carries `token`. Compared in constant time: how long
/// a refusal takes says nothing of the token.
fn authorized(header: Option<&HeaderValue>, token: Option<&str>) -> bool {
    let tag = |token: &str| {
        Hmac::<Sha256>::new_from_slice(token.as_bytes())
            .expect("any key length works")
            .chain_update("pgcat")
    };
    let given = header.and_then(|header| header.to_str().ok());
    match (given.and_then(|given| given.strip_prefix("Bearer ")), token) {
        (Some(given), Some(token)) if !token.is_empty() => tag(given)
            .verify_slice(&tag(token).finalize().into_bytes())
            .is_ok(),
        _ => false,
    }
}

async fn status() -> Status {
    // Before the config: a resharding that is cut over is forgotten once
    // its config runs, so one of the two always says the database moved.
    let mut reshards: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for shard in reshard::status().await {
        let shards = reshards.entry(shard.database).or_default();
        shards.push(shard.state.to_string());
    }
    let config = get_config();
    let staged = STAGED.lock().clone();
    Status {
        node_id: config.general.node_id,
        version: VERSION.to_string(),
        config: config.sha256,
        staged: staged.map(|staged| staged.0.sha256.clone()),
        fenced: FENCED.lock().keys().cloned().collect(),
        reshards,
    }
}

/// Keeps a `.wasm` bundle where a config can name it: says where.
async fn put_bundle(bundle: Bytes) -> Reply {
    let Some(dir) = get_config().general.control_bundle_dir else {
        return Err(conflict("control_bundle_dir is not set"));
    };
    let path = Path::new(&dir).join(format!("{:x}.wasm", Sha256::digest(&bundle)));
    save(&path, bundle).await?;
    Ok(path.display().to_string())
}

/// Checks a config and keeps it for `apply`: says its SHA-256.
async fn stage(contents: Bytes) -> Reply {
    let invalid = |why: &str| (StatusCode::UNPROCESSABLE_ENTITY, why.to_string());
    let Ok(text) = String::from_utf8(contents.to_vec()) else {
        return Err(invalid("the config isn't UTF-8"));
    };
    let Ok(config) = config::check(&get_config().path, text).await else {
        return Err(invalid("the config isn't valid: pgcat's log says why"));
    };
    // Every instance is sent the same file, and each has its own node_id.
    if config.general.node_id != get_config().general.node_id {
        let why = "the config's node_id isn't this instance's: start pgcat with --node-id";
        return Err(invalid(why));
    }
    let sha256 = config.sha256.clone();
    *STAGED.lock() = Some(Arc::new((config, contents)));
    Ok(sha256)
}

/// Runs the config of that SHA-256, which is staged, or in place already:
/// asked again, it does what is left to do.
async fn apply(sha256: &str, client_server_map: ClientServerMap) -> Reply {
    let path = get_config().path;
    match staged(sha256) {
        Some(staged) => {
            // The file is where a database is, through a restart: a config
            // that a resharding keeps from running whole isn't put there.
            // Nor over the file a cutover puts there meanwhile.
            let reshards = reshard::RESHARDS.lock().await;
            let kept = reshard::kept(&reshards, &staged.0);
            if !kept.is_empty() {
                return Err(conflict(kept.join("\n")));
            }
            save(&path, staged.1.clone()).await?
        }
        None if sha256_of(&path).await.as_deref() == Some(sha256) => (),
        None => return Err(conflict("that config isn't staged")),
    }

    match reload_now(client_server_map).await {
        Ok(kept) if !kept.is_empty() => Err(conflict(kept.join("\n"))),
        Ok(_) if get_config().sha256 == sha256 => Ok("applied".into()),
        Ok(_) => Err(conflict("another config was put in place meanwhile")),
        Err(_) => {
            let why = "the config is in place, but its reload failed: pgcat's log says why";
            Err((StatusCode::INTERNAL_SERVER_ERROR, why.into()))
        }
    }
}

fn pools_of(db: &str) -> Vec<ConnectionPool> {
    let pools = get_all_pools().into_iter();
    let of_db = pools.filter(|(identifier, _)| identifier.db == db);
    of_db.map(|(_, pool)| pool).collect()
}

/// Has `publish` put the pools `new` in the place of `old`, which clients
/// use, with the fences as they are: a fenced database's pools are paused
/// before a client finds them, and those they replace send theirs on.
pub fn hold(old: &PoolMap, new: &PoolMap, publish: impl FnOnce()) {
    let fenced = FENCED.lock();
    let is_fenced = |(pool, _): &(&PoolIdentifier, &ConnectionPool)| fenced.contains_key(&pool.db);
    let fenced_pools = new.iter().filter(is_fenced);
    fenced_pools.for_each(|(_, pool)| pool.pause());
    publish();
    for (identifier, pool) in old.iter().filter(is_fenced) {
        if new.get(identifier).map(|new| new.config_hash) != Some(pool.config_hash) {
            pool.retire();
            pool.resume();
        }
    }
}

/// `RESUME`, for a pool of the database `db`: whether it did. The clients
/// of a fenced database go on when its fences are lifted, not before.
pub fn resume(db: &str, pool: &ConnectionPool) -> bool {
    let fenced = FENCED.lock();
    let free = !fenced.contains_key(db);
    if free {
        pool.resume();
    }
    free
}

/// Takes the fence of `run`, or of every run, off the database `db`:
/// whether that was its last, so its clients go on.
fn lift(fences: &mut Fences, db: &str, run: Option<&str>) -> bool {
    let Some(runs) = fences.get_mut(db) else {
        return false;
    };
    runs.retain(|fenced| run.is_some_and(|run| run != fenced));
    let last = runs.is_empty();
    if last {
        fences.remove(db);
    }
    last
}

fn save_fences(fences: &Fences) -> std::io::Result<()> {
    let fences = serde_json::to_vec(fences)?;
    write_atomically(Path::new(&fence_file()), &fences)
}

/// Holds the clients of the database `db` until the cutover run `run`, and
/// every other that fenced it, lifts its fence: through a reload and a
/// restart too. Answers once none of them holds a server; if that takes too
/// long, the fence is lifted.
async fn fence(db: &str, run: &str) -> Reply {
    let pools = {
        let mut fenced = FENCED.lock();
        let pools = pools_of(db);
        if pools.is_empty() {
            return Err((StatusCode::NOT_FOUND, format!("no pool {db}")));
        }
        // On file first: a fence that isn't wouldn't hold through a restart.
        let mut fences = fenced.clone();
        fences.entry(db.into()).or_default().insert(run.into());
        save_fences(&fences).map_err(failed)?;
        *fenced = fences;
        pools.iter().for_each(ConnectionPool::pause);
        pools
    };

    // The pools a reload puts in their place meanwhile are paused from the
    // start: no client ever holds a server of those.
    let held = || pools.iter().map(ConnectionPool::held).sum::<usize>();
    let drained = async {
        while held() > 0 {
            sleep(Duration::from_millis(5)).await;
        }
    };
    if timeout(FENCE_DEADLINE, drained).await.is_err() {
        unfence(db, Some(run))?;
        return Err(conflict(format!(
            "clients still held {} servers of {db} after {FENCE_DEADLINE:?}",
            held()
        )));
    }
    Ok("fenced".into())
}

/// Lifts the fence of the cutover run `run`, or of every run, off the
/// database `db`. Its clients go on once no run fences it.
fn unfence(db: &str, run: Option<&str>) -> Reply {
    let mut fenced = FENCED.lock();
    // On file first: a fence that still is would be back after a restart.
    let mut fences = fenced.clone();
    let last = lift(&mut fences, db, run);
    save_fences(&fences).map_err(failed)?;
    *fenced = fences;
    if last {
        pools_of(db).iter().for_each(ConnectionPool::resume);
    }
    Ok("lifted".into())
}

/// Reads the fences pgcat had when it stopped: whether it had any. The
/// pools of those databases are paused as they are made, so call it before
/// any is.
pub fn restore_fences() -> std::io::Result<bool> {
    let fences: Fences = match std::fs::read(fence_file()) {
        Ok(fences) => serde_json::from_slice(&fences)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err),
    };
    for db in fences.keys() {
        info!(
            "[pool: {}] fenced: its clients wait for the control plane",
            db
        );
    }
    let any = !fences.is_empty();
    *FENCED.lock() = fences;
    Ok(any)
}

/// Cuts the resharding of the database `db` over for the cutover run
/// `run`, which fenced it, and puts the staged config, of that SHA-256, in
/// place: it must have the database on its new shards. Either both happen
/// or neither.
async fn cutover(sha256: &str, run: &str, db: &str, client_server_map: ClientServerMap) -> Reply {
    let Some(staged) = staged(sha256) else {
        return Err(conflict("that config isn't staged"));
    };
    let (new, contents) = &*staged;
    let path = get_config().path;
    let new_pool = new.pools.get(db);
    let new_pool = new_pool.map(|pool| pool.hash_value_inheriting(new.plugins.as_ref()));

    let commit = |cut_over: u64| {
        if new_pool != Some(cut_over) {
            let why = format!("the staged config doesn't have {db} on its new shards");
            return Err(Error::Reshard(why));
        }
        // A run whose fence was lifted was told to give up: the other
        // instances let their clients go on, on the old shards. It isn't
        // lifted while the config is put in place.
        let fenced = FENCED.lock();
        if !fenced.get(db).is_some_and(|runs| runs.contains(run)) {
            let why = format!("{db} isn't fenced by this cutover any more");
            return Err(Error::Reshard(why));
        }
        write_atomically(Path::new(&path), contents).map_err(|err| {
            Error::Reshard(format!("the staged config can't be put in place: {err}"))
        })?;
        // Before the fence can be lifted: the clients it lets go on then
        // don't find the old shards.
        pools_of(db).iter().for_each(ConnectionPool::retire);
        Ok(())
    };
    match reshard::cutover(db, client_server_map, commit).await {
        Ok(()) => Ok("cut over".into()),
        Err(err) => Err(conflict(err)),
    }
}

async fn route(request: Request<Incoming>, client_server_map: ClientServerMap) -> Reply {
    let token = get_config().general.control_token;
    if !authorized(request.headers().get(AUTHORIZATION), token.as_deref()) {
        let why = "the request doesn't carry control_token";
        return Err((StatusCode::UNAUTHORIZED, why.into()));
    }

    let (request, body) = request.into_parts();
    let body = match Limited::new(body, MAX_BODY).collect().await {
        Ok(body) => body.to_bytes(),
        Err(err) => return Err((StatusCode::PAYLOAD_TOO_LARGE, err.to_string())),
    };
    // A database's name: any text, so it's sent as the body.
    let db = String::from_utf8_lossy(&body);
    let path: Vec<&str> = request.uri.path().split('/').skip(1).collect();

    match (&request.method, path.as_slice()) {
        (&Method::GET, ["status"]) => Ok(serde_json::to_string(&status().await).unwrap()),
        (&Method::PUT, ["bundle"]) => put_bundle(body).await,
        (&Method::PUT, ["config"]) => stage(body).await,
        (&Method::POST, ["apply", sha256]) => apply(sha256, client_server_map).await,
        (&Method::POST, ["fence", run]) => fence(&db, run).await,
        (&Method::POST, ["unfence", run]) => unfence(&db, Some(run)),
        (&Method::POST, ["unfence"]) => unfence(&db, None),
        (&Method::POST, ["cutover", sha256, run]) => {
            cutover(sha256, run, &db, client_server_map).await
        }
        _ => Err((StatusCode::NOT_FOUND, "no such request".into())),
    }
}

async fn serve_connection(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    client_server_map: ClientServerMap,
) {
    let service = service_fn(|request| {
        let client_server_map = client_server_map.clone();
        async move {
            let (status, body) = match route(request, client_server_map).await {
                Ok(answer) => (StatusCode::OK, answer),
                Err(refused) => refused,
            };
            let mut response = Response::new(Full::new(Bytes::from(body)));
            *response.status_mut() = status;
            Ok::<_, Infallible>(response)
        }
    });
    // With a timer, a connection that doesn't send its request is closed.
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new());
    let served = http.serve_connection(TokioIo::new(stream), service);
    if let Err(err) = served.await {
        debug!("Control plane connection error: {}", err);
    }
}

/// Serves the control plane on `port`, for as long as pgcat runs.
pub async fn serve(port: u16, client_server_map: ClientServerMap) {
    let general = get_config().general;
    let tls = general.tls_certificate.is_some();
    let host = match tls {
        true => general.host.as_str(),
        false => "127.0.0.1",
    };
    let listener = match TcpListener::bind((host, port)).await {
        Ok(listener) => listener,
        Err(err) => {
            error!(
                "Failed to bind the control plane to {}:{}: {}",
                host, port, err
            );
            return;
        }
    };
    match tls {
        true => info!("Control plane on https://{}:{}", host, port),
        false => info!(
            "Control plane on http://{}:{}: other hosts need tls_certificate set to reach it",
            host, port
        ),
    }

    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(err) => {
                error!("Error accepting control plane connection: {}", err);
                continue;
            }
        };
        let client_server_map = client_server_map.clone();
        tokio::task::spawn(async move {
            if !tls {
                return serve_connection(stream, client_server_map).await;
            }
            // The certificate clients get: read per connection, as theirs is.
            let stream = match Tls::new() {
                Ok(tls) => timeout(HANDSHAKE_DEADLINE, tls.acceptor.accept(stream)).await,
                Err(err) => Ok(Err(std::io::Error::other(format!("{err:?}")))),
            };
            match stream {
                Ok(Ok(stream)) => serve_connection(stream, client_server_map).await,
                Ok(Err(err)) => debug!("Control plane TLS error: {}", err),
                Err(_) => debug!("Control plane TLS handshake took too long"),
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_is_authorized_by_the_token_and_nothing_else() {
        let header = |value: &'static str| Some(HeaderValue::from_static(value));
        let authorized = |header: Option<HeaderValue>, token| authorized(header.as_ref(), token);

        assert!(authorized(header("Bearer secret"), Some("secret")));
        for refused in [
            "Bearer secre",
            "Bearer secret ",
            "secret",
            "Basic secret",
            "Bearer ",
        ] {
            assert!(!authorized(header(refused), Some("secret")), "{refused}");
        }
        assert!(!authorized(None, Some("secret")));
        // No token, no control plane: nothing is authorized, not even nothing.
        assert!(!authorized(header("Bearer "), Some("")));
        assert!(!authorized(header("Bearer "), None));
    }

    #[test]
    fn a_file_is_replaced_whole() {
        let dir = std::env::temp_dir().join(format!("pgcat_control_{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("file");
        write_atomically(&path, b"first").unwrap();
        write_atomically(&path, b"second").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"second");
        // Nothing else is left behind, and no other user reads it.
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_database_is_fenced_until_every_run_has_lifted_its_fence() {
        let fences = |fenced: &[(&str, &[&str])]| -> Fences {
            let runs = |runs: &[&str]| runs.iter().map(|run| run.to_string()).collect();
            let fenced = fenced.iter().map(|(db, of)| (db.to_string(), runs(of)));
            fenced.collect()
        };
        let mut fenced = fences(&[("db", &["first", "second"]), ("other", &["first"])]);

        // A run lifts its own fence, and nobody else's.
        assert!(!lift(&mut fenced, "db", Some("stranger")));
        assert!(!lift(&mut fenced, "db", Some("first")));
        assert_eq!(
            fenced,
            fences(&[("db", &["second"]), ("other", &["first"])])
        );
        assert!(lift(&mut fenced, "db", Some("second")));
        assert_eq!(fenced, fences(&[("other", &["first"])]));

        // A database that isn't fenced has nobody to let go on.
        assert!(!lift(&mut fenced, "db", Some("second")));
        assert!(!lift(&mut fenced, "db", None));

        // Every run's at once.
        let mut fenced = fences(&[("db", &["first", "second"])]);
        assert!(lift(&mut fenced, "db", None));
        assert!(fenced.is_empty());

        // They are read as they are written.
        let fenced = fences(&[("db", &["first", "second"]), ("other", &[])]);
        let written = serde_json::to_vec(&fenced).unwrap();
        assert_eq!(serde_json::from_slice::<Fences>(&written).unwrap(), fenced);
    }

    #[test]
    fn the_pools_of_a_fenced_database_are_paused_before_clients_find_them() {
        let pool = |config_hash| {
            let mut pool = ConnectionPool::default();
            pool.config_hash = config_hash;
            pool
        };
        let pools = |pools: &[(&str, &str, &ConnectionPool)]| -> PoolMap {
            let pool = |(db, user, pool): &(&str, &str, &ConnectionPool)| {
                (PoolIdentifier::new(db, user), (*pool).clone())
            };
            pools.iter().map(pool).collect()
        };
        let db = "fenced in this test";
        let (kept, changed, gone, free) = (pool(1), pool(2), pool(3), pool(4));
        let (new, added) = (pool(5), pool(6));
        let old = pools(&[
            (db, "kept", &kept),
            (db, "changed", &changed),
            (db, "gone", &gone),
            ("free", "user", &free),
        ]);
        let reloaded = pools(&[
            (db, "kept", &kept),
            (db, "changed", &new),
            (db, "added", &added),
            ("free", "user", &free),
        ]);

        // The fence paused the pools the database had.
        FENCED
            .lock()
            .insert(db.into(), BTreeSet::from(["run".into()]));
        old.values()
            .filter(|pool| pool.config_hash < 4)
            .for_each(ConnectionPool::pause);
        let mut published = false;
        hold(&old, &reloaded, || published = true);
        // `RESUME` isn't a way around the fence.
        assert!(!resume(db, &kept) && resume("free", &free));
        FENCED.lock().remove(db);

        assert!(published);
        assert!(kept.paused() && new.paused() && added.paused());
        // The clients of a pool that isn't any more wake, and look for the
        // one in its place.
        assert!(!changed.paused() && !gone.paused());
        assert!(!free.paused());
    }

    #[test]
    fn a_status_is_read_as_it_is_written() {
        let status = Status {
            node_id: 3,
            version: "1.3.0".into(),
            config: "abc".into(),
            staged: None,
            fenced: vec!["db".into()],
            reshards: BTreeMap::from([("db".into(), vec!["streaming".into()])]),
        };
        let written = serde_json::to_string(&status).unwrap();
        assert_eq!(serde_json::from_str::<Status>(&written).unwrap(), status);
    }
}
