//! What `pgcatctl` does with the control planes of every pgcat instance of a
//! deployment, its nodes: see `control`.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::join_all;
use http_body_util::{BodyExt, Full};
use hyper::header::{AUTHORIZATION, HOST};
use hyper::{Method, Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

use super::Status;
use crate::tls::{crypto_provider, load_certs};

/// How long a node may take to answer: a cutover waits for the last
/// changes, and for the replication to stop.
const TIMEOUT: Duration = Duration::from_secs(60);

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The nodes of a deployment, and what their control planes are told.
pub struct Fleet {
    nodes: Vec<Uri>,
    token: String,
    tls: TlsConnector,
}

async fn send(
    stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    request: Request<Full<Bytes>>,
) -> Result<(StatusCode, String), BoxError> {
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    let connection = tokio::spawn(connection);
    let response = sender.send_request(request).await;
    let answered = async {
        let response = response?;
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();
        Ok((status, String::from_utf8_lossy(&body).into_owned()))
    };
    let answered = answered.await;
    connection.abort();
    answered
}

impl Fleet {
    /// The nodes at these URLs, `http://` or `https://`. A node's
    /// certificate is checked against the usual authorities and those of
    /// `ca_file`.
    pub fn new(nodes: &[String], token: String, ca_file: Option<&Path>) -> Result<Fleet, String> {
        let mut roots = RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        if let Some(ca_file) = ca_file {
            let certs = load_certs(ca_file).map_err(|err| format!("{}: {err}", ca_file.display()));
            roots.add_parsable_certificates(certs?);
        }
        let tls = ClientConfig::builder_with_provider(crypto_provider())
            .with_safe_default_protocol_versions()
            .map_err(|err| err.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();

        // The token isn't sent in the clear past this host.
        let local = |node: &Uri| matches!(node.host(), Some("127.0.0.1" | "[::1]" | "localhost"));
        let node = |url: &String| match url.parse::<Uri>() {
            Ok(node) if node.scheme_str() == Some("https") => Ok(node),
            Ok(node) if node.scheme_str() == Some("http") && local(&node) => Ok(node),
            Ok(node) if node.scheme_str() == Some("http") => {
                Err(format!("{url} isn't on this host: it needs https://"))
            }
            _ => Err(format!("{url} isn't an http:// or https:// URL")),
        };
        let nodes: Result<Vec<Uri>, String> = nodes.iter().map(node).collect();
        match nodes?.as_slice() {
            [] => Err("no node is named".into()),
            nodes => Ok(Fleet {
                nodes: nodes.to_vec(),
                token,
                tls: TlsConnector::from(Arc::new(tls)),
            }),
        }
    }

    /// What `node` answers, or why it doesn't.
    async fn ask(
        &self,
        node: &Uri,
        method: Method,
        path: &str,
        body: &[u8],
    ) -> Result<String, String> {
        let https = node.scheme_str() == Some("https");
        let host = node.host().unwrap_or_default();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = node.port_u16().unwrap_or(if https { 443 } else { 80 });

        let answered = async {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header(HOST, node.authority().map_or("", |host| host.as_str()))
                .header(AUTHORIZATION, format!("Bearer {}", self.token))
                .body(Full::new(Bytes::copy_from_slice(body)))?;
            let stream = TcpStream::connect((host, port)).await?;
            match https {
                false => send(stream, request).await,
                true => {
                    let name = ServerName::try_from(host.to_string())?;
                    send(self.tls.connect(name, stream).await?, request).await
                }
            }
        };
        match timeout(TIMEOUT, answered).await {
            Ok(Ok((StatusCode::OK, answer))) => Ok(answer),
            Ok(Ok((status, why))) => Err(format!("{node}: {why} ({status})")),
            Ok(Err(err)) => Err(format!("{node}: {err}")),
            Err(_) => Err(format!("{node}: no answer after {TIMEOUT:?}")),
        }
    }

    /// What every node answers, asked at once: or why some don't.
    async fn all(&self, method: Method, path: &str, body: &[u8]) -> Result<Vec<String>, String> {
        let asked = self
            .nodes
            .iter()
            .map(|node| self.ask(node, method.clone(), path, body));
        let (answers, failures): (Vec<_>, Vec<_>) =
            join_all(asked).await.into_iter().partition(Result::is_ok);
        match failures.is_empty() {
            true => Ok(answers.into_iter().flatten().collect()),
            false => Err(failures
                .into_iter()
                .filter_map(Result::err)
                .collect::<Vec<_>>()
                .join("\n")),
        }
    }

    async fn status_of(&self, node: &Uri) -> Result<Status, String> {
        let status = self.ask(node, Method::GET, "/status", b"").await?;
        serde_json::from_str(&status).map_err(|err| format!("{node}: {err}"))
    }

    /// What every node says of itself.
    pub async fn status(&self) -> Result<Vec<(&Uri, Status)>, String> {
        let asked = self
            .nodes
            .iter()
            .map(|node| async move { Ok((node, self.status_of(node).await?)) });
        join_all(asked).await.into_iter().collect()
    }

    /// Has every node run `config`, with the `.wasm` bundles it names. All
    /// of them check it first: if one refuses it, none runs it. Then they
    /// run it one after the other, until one can't.
    ///
    /// Not while a node is resharding: a config with the database on its
    /// new shards would move the other nodes' clients there at once, ahead
    /// of its rows. `cutover` is what moves them.
    pub async fn push(&self, config: &[u8], bundles: &[Vec<u8>]) -> Result<(), String> {
        for (node, status) in self.status().await? {
            if let Some(db) = status.reshards.keys().next() {
                return Err(format!(
                    "{node} is resharding {db}: `pgcatctl cutover` or RESHARD ABORT it first"
                ));
            }
        }
        for bundle in bundles {
            self.all(Method::PUT, "/bundle", bundle).await?;
        }
        self.all(Method::PUT, "/config", config).await?;
        let apply = format!("/apply/{:x}", Sha256::digest(config));
        for node in &self.nodes {
            self.ask(node, Method::POST, &apply, b"").await?;
        }
        Ok(())
    }

    /// Moves the clients of the database `db`, which one node is
    /// resharding, to its new shards on every node. `config` is the config
    /// they run from then on: it has the database on its new shards.
    ///
    /// Every node holds the database's clients while the one that moves
    /// its rows cuts over. If it can't, they go on, on the old shards. Once
    /// it has, this can be run again until every node has followed. Run
    /// when no node moves the rows any more, it lets the clients a run
    /// that died left held go on, if the nodes run one config.
    pub async fn cutover(&self, db: &str, config: &[u8]) -> Result<(), String> {
        let sha256 = format!("{:x}", Sha256::digest(config));
        // A node that moves the database's rows says where it is by how far
        // it is: the others, by the config they run.
        let moved = |status: &Status| match status.reshards.get(db) {
            Some(shards) => shards.iter().all(|state| state == "done"),
            None => status.config == sha256,
        };
        let moves = |status: &Status| status.reshards.contains_key(db) && !moved(status);

        // With the word of every node, or not at all.
        let nodes = self.status().await?;
        let movers: Vec<&Uri> = nodes
            .iter()
            .filter(|(_, status)| moves(status))
            .map(|(node, _)| *node)
            .collect();
        let mover = match (nodes.iter().any(|(_, status)| moved(status)), &movers[..]) {
            (true, []) => None,
            (false, &[mover]) => Some(mover),
            (true, _) => {
                return Err(format!(
                    "{db} is on its new shards on some nodes, and still moved by others"
                ))
            }
            (false, []) => {
                // Nobody can cut over. Clients an earlier run left held go
                // on if every node has them on the same shards: those that
                // run one config do.
                let nothing = format!("0 nodes are resharding {db}: there is nothing to cut over");
                if nodes
                    .iter()
                    .any(|(_, status)| status.config != nodes[0].1.config)
                {
                    return Err(format!(
                        "{nothing}\nThe nodes don't run one config: `pgcatctl push` one, \
                         then run this again. Clients an earlier cutover left held stay so."
                    ));
                }
                self.all(Method::POST, "/unfence", db.as_bytes()).await?;
                return Err(nothing);
            }
            (false, _) => {
                return Err(format!(
                    "{} nodes are resharding {db}: one must",
                    movers.len()
                ))
            }
        };

        // Every node checks the config: that changes nothing yet.
        self.all(Method::PUT, "/config", config).await?;
        if let Some(mover) = mover {
            // The fences of this run are its own: giving up, it lifts no
            // fence another run cuts over under.
            let run = format!("{:x}", rand::random::<u64>());
            let unfence = format!("/unfence/{run}");
            let cut_over = async {
                let fence = format!("/fence/{run}");
                self.all(Method::POST, &fence, db.as_bytes()).await?;
                let cutover = format!("/cutover/{sha256}/{run}");
                self.ask(mover, Method::POST, &cutover, db.as_bytes()).await
            };
            if let Err(why) = cut_over.await {
                // Once the mover's fence is lifted it can't cut over for
                // this run any more: what it says then of where the
                // database is, stays so.
                let unknown = |err| {
                    format!("{why}\n{err}\nwhether {db} was cut over isn't known: its clients are held. Run this again.")
                };
                self.ask(mover, Method::POST, &unfence, db.as_bytes())
                    .await
                    .map_err(unknown)?;
                if !moved(&self.status_of(mover).await.map_err(unknown)?) {
                    let lifted = self.all(Method::POST, &unfence, db.as_bytes()).await;
                    let held = lifted
                        .err()
                        .map_or(String::new(), |err| format!("\nstill fenced: {err}"));
                    return Err(format!("{why}\n{db} stays on its old shards{held}"));
                }
            }
        }

        // The database is on its new shards: every node follows.
        let follow = async {
            let apply = format!("/apply/{sha256}");
            self.all(Method::POST, &apply, b"").await?;
            self.all(Method::POST, "/unfence", db.as_bytes()).await
        };
        let behind = |why| {
            format!("{why}\n{db} is cut over, and not every node follows yet: its clients are held. Run this again.")
        };
        follow.await.map(drop).map_err(behind)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::{lift, Fences};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use parking_lot::Mutex;
    use std::collections::BTreeSet;
    use std::convert::Infallible;
    use tokio::net::TcpListener;

    const OLD: &[u8] = b"shards = 2";
    const NEW: &[u8] = b"shards = 4";

    fn sha256(config: &[u8]) -> String {
        format!("{:x}", Sha256::digest(config))
    }

    /// A node that does what it's asked, except the request it `refuses`.
    /// The one it `loses` it does, and then says it didn't.
    #[derive(Default)]
    struct Node {
        status: Mutex<Status>,
        fences: Mutex<Fences>,
        refuses: Option<&'static str>,
        loses: Option<&'static str>,
    }

    /// The requests the nodes got, in order, as `<node> <path>`.
    type Asked = Arc<Mutex<Vec<String>>>;

    impl Node {
        fn answer(&self, path: &str, body: &[u8]) -> Result<String, String> {
            let (mut status, mut fences) = (self.status.lock(), self.fences.lock());
            let db = String::from_utf8_lossy(body).into_owned();
            let fenced_by = |run| fences.get(&db).is_some_and(|runs| runs.contains(run));
            let path: Vec<&str> = path.split('/').skip(1).collect();
            match path[..] {
                ["status"] => {
                    status.fenced = fences.keys().cloned().collect();
                    return Ok(serde_json::to_string(&*status).unwrap());
                }
                ["bundle"] => (),
                ["config"] => status.staged = Some(sha256(body)),
                ["fence", run] => drop(fences.entry(db).or_default().insert(run.into())),
                ["unfence", run] => drop(lift(&mut fences, &db, Some(run))),
                ["unfence"] => drop(lift(&mut fences, &db, None)),
                ["cutover", sha256, run]
                    if fenced_by(run) && status.staged.as_deref() == Some(sha256) =>
                {
                    status.reshards.insert(db, vec!["done".into(); 2]);
                }
                // A resharding that is cut over is forgotten once its
                // config runs.
                ["apply", sha256] if status.staged.as_deref() == Some(sha256) => {
                    status.config = sha256.into();
                    let done = |shards: &Vec<String>| shards.iter().all(|state| state == "done");
                    status.reshards.retain(|_, shards| !done(shards));
                }
                _ => return Err("it can't".into()),
            }
            Ok(String::new())
        }

        /// Serves the node: its URL.
        async fn serve(self: Arc<Self>, name: usize, asked: Asked) -> String {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let (node, asked) = (self.clone(), asked.clone());
                    let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                        let (node, asked) = (node.clone(), asked.clone());
                        async move {
                            let (request, body) = request.into_parts();
                            let body = body.collect().await.unwrap().to_bytes();
                            let path = request.uri.path();
                            let authorized = request.headers.get(AUTHORIZATION)
                                == Some(&"Bearer secret".parse().unwrap());
                            asked.lock().push(format!("{name} {path}"));

                            let refused = |why: &str| (StatusCode::CONFLICT, why.to_string());
                            let starts =
                                |it: Option<&str>| it.is_some_and(|it| path.starts_with(it));
                            let (status, answer) = match () {
                                _ if !authorized => (StatusCode::UNAUTHORIZED, String::new()),
                                _ if starts(node.refuses) => refused("refused"),
                                _ => match node.answer(path, &body) {
                                    Ok(_) if starts(node.loses) => refused("lost"),
                                    Ok(answer) => (StatusCode::OK, answer),
                                    Err(why) => refused(&why),
                                },
                            };
                            let mut response = hyper::Response::new(Full::new(Bytes::from(answer)));
                            *response.status_mut() = status;
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let connection = http1::Builder::new();
                    tokio::spawn(connection.serve_connection(TokioIo::new(stream), service));
                }
            });
            url
        }
    }

    fn refusing(mut node: Node, path: &'static str) -> Node {
        node.refuses = Some(path);
        node
    }

    /// A node that runs the old config: a mover moves `db` to new shards.
    fn node(mover: bool) -> Node {
        let node = Node::default();
        node.status.lock().config = sha256(OLD);
        if mover {
            let streaming = vec!["streaming".to_string(); 2];
            node.status.lock().reshards.insert("db".into(), streaming);
        }
        node
    }

    /// A node that holds the clients of `db` for the run `run`.
    fn fenced(node: Node, run: &str) -> Node {
        let runs = BTreeSet::from([run.to_string()]);
        node.fences.lock().insert("db".into(), runs);
        node
    }

    struct Deployment {
        fleet: Fleet,
        nodes: Vec<Arc<Node>>,
        asked: Asked,
    }

    impl Deployment {
        async fn of(nodes: Vec<Node>) -> Deployment {
            let asked = Asked::default();
            let nodes: Vec<Arc<Node>> = nodes.into_iter().map(Arc::new).collect();
            let mut urls = Vec::new();
            for (name, node) in nodes.iter().enumerate() {
                urls.push(node.clone().serve(name, asked.clone()).await);
            }
            let fleet = Fleet::new(&urls, "secret".into(), None).unwrap();
            Deployment {
                fleet,
                nodes,
                asked,
            }
        }

        /// The config each node runs, and whether any holds clients.
        fn state(&self) -> (Vec<String>, bool) {
            let config = |node: &Arc<Node>| node.status.lock().config.clone();
            let configs = self.nodes.iter().map(config).collect();
            let fenced = self.nodes.iter().any(|node| !node.fences.lock().is_empty());
            (configs, fenced)
        }

        /// The runs each node holds the clients of `db` for.
        fn fences(&self) -> Vec<Vec<String>> {
            let runs = |node: &Arc<Node>| {
                let fences = node.fences.lock();
                fences.get("db").into_iter().flatten().cloned().collect()
            };
            self.nodes.iter().map(runs).collect()
        }

        /// The requests that changed something, without the nodes' names
        /// where every node got the same.
        fn steps(&self) -> Vec<String> {
            let mut steps: Vec<String> = Vec::new();
            for asked in self.asked.lock().iter() {
                let (node, path) = asked.split_once(' ').unwrap();
                let step = match path.starts_with("/cutover") {
                    true => format!("{node} /cutover"),
                    false => path.split('/').take(2).collect::<Vec<_>>().join("/"),
                };
                if path != "/status" && steps.last() != Some(&step) {
                    steps.push(step);
                }
            }
            steps
        }
    }

    fn all(config: &[u8]) -> Vec<String> {
        vec![sha256(config); 3]
    }

    #[tokio::test]
    async fn every_node_holds_its_clients_while_one_cuts_over_then_all_follow() {
        let nodes = Deployment::of(vec![node(false), node(true), node(false)]).await;
        nodes.fleet.cutover("db", NEW).await.unwrap();
        assert_eq!(nodes.state(), (all(NEW), false));
        assert_eq!(
            nodes.steps(),
            ["/config", "/fence", "1 /cutover", "/apply", "/unfence"]
        );
    }

    #[tokio::test]
    async fn a_cutover_that_cannot_start_leaves_every_node_as_it_was() {
        // A node that doesn't answer, one that refuses the config, and one
        // whose clients can't be held.
        for refused in ["/status", "/config", "/fence"] {
            let nodes = vec![node(true), node(false), refusing(node(false), refused)];
            let nodes = Deployment::of(nodes).await;
            let why = nodes.fleet.cutover("db", NEW).await.unwrap_err();
            assert!(why.contains("refused"), "{why}");
            assert_eq!(nodes.state(), (all(OLD), false), "{refused}");
            assert!(!nodes.steps().contains(&"0 /cutover".to_string()));
        }

        // More than one node moves the database's rows.
        let nodes = Deployment::of(vec![node(true), node(true), node(false)]).await;
        let why = nodes.fleet.cutover("db", NEW).await.unwrap_err();
        assert!(why.contains("2 nodes are resharding db"), "{why}");
        assert!(nodes.steps().is_empty());
    }

    #[tokio::test]
    async fn clients_left_held_go_on_once_no_node_moves_the_database() {
        // A run died with its fences up, and the resharding was aborted.
        let nodes = vec![node(false), fenced(node(false), "dead"), node(false)];
        let nodes = Deployment::of(nodes).await;
        let why = nodes.fleet.cutover("db", NEW).await.unwrap_err();
        assert!(why.contains("0 nodes are resharding db"), "{why}");
        assert_eq!(nodes.state(), (all(OLD), false));
        assert_eq!(nodes.steps(), ["/unfence"]);
    }

    #[tokio::test]
    async fn clients_left_held_stay_so_while_the_nodes_run_different_configs() {
        // The mover ran the new config and forgot its resharding, another
        // node couldn't: run again with a third config, nothing has moved.
        let dead = |node| fenced(node, "dead");
        let nodes = Deployment::of(vec![dead(node(false)), dead(node(false))]).await;
        nodes.nodes[0].status.lock().config = sha256(NEW);
        let why = nodes.fleet.cutover("db", b"shards = 5").await.unwrap_err();
        assert!(why.contains("don't run one config"), "{why}");
        assert_eq!(nodes.fences(), vec![vec!["dead".to_string()]; 2]);
        assert!(nodes.steps().is_empty());

        // Once they all run it, they are all let go.
        nodes.fleet.push(b"shards = 5", &[]).await.unwrap();
        nodes.fleet.cutover("db", b"shards = 5").await.unwrap();
        assert!(!nodes.state().1);
    }

    #[tokio::test]
    async fn a_run_that_gives_up_lifts_its_own_fences_and_no_others() {
        // Another run holds the clients of every node: it may be cutting over.
        let other = |node| fenced(node, "other");
        let nodes = vec![
            other(refusing(node(true), "/cutover")),
            other(node(false)),
            other(node(false)),
        ];
        let nodes = Deployment::of(nodes).await;
        let why = nodes.fleet.cutover("db", NEW).await.unwrap_err();
        assert!(why.contains("db stays on its old shards"), "{why}");
        assert_eq!(nodes.fences(), vec![vec!["other".to_string()]; 3]);
    }

    #[tokio::test]
    async fn the_node_that_moves_the_rows_says_where_the_database_is() {
        // It runs the new config already, and isn't done: it cuts over.
        let nodes = Deployment::of(vec![node(true), node(false), node(false)]).await;
        nodes.nodes[0].status.lock().config = sha256(NEW);
        nodes.fleet.cutover("db", NEW).await.unwrap();
        assert_eq!(nodes.state(), (all(NEW), false));
        assert!(nodes.steps().contains(&"0 /cutover".to_string()));

        // It is done, and doesn't run the new config yet: every node follows.
        let nodes = vec![node(true), fenced(node(false), "dead"), node(false)];
        let nodes = Deployment::of(nodes).await;
        let done = vec!["done".to_string(); 2];
        nodes.nodes[0]
            .status
            .lock()
            .reshards
            .insert("db".into(), done);
        nodes.fleet.cutover("db", NEW).await.unwrap();
        assert_eq!(nodes.state(), (all(NEW), false));
        assert_eq!(nodes.steps(), ["/config", "/apply", "/unfence"]);
    }

    #[tokio::test]
    async fn a_database_that_is_not_cut_over_stays_on_its_old_shards() {
        let nodes = vec![refusing(node(true), "/cutover"), node(false), node(false)];
        let nodes = Deployment::of(nodes).await;
        let why = nodes.fleet.cutover("db", NEW).await.unwrap_err();
        assert!(why.contains("db stays on its old shards"), "{why}");
        assert_eq!(nodes.state(), (all(OLD), false));
    }

    #[tokio::test]
    async fn a_database_that_is_cut_over_is_followed_whatever_was_heard_of_it() {
        let mut mover = node(true);
        mover.loses = Some("/cutover");
        let nodes = Deployment::of(vec![mover, node(false), node(false)]).await;
        nodes.fleet.cutover("db", NEW).await.unwrap();
        assert_eq!(nodes.state(), (all(NEW), false));
    }

    #[tokio::test]
    async fn a_cutover_whose_outcome_is_not_known_holds_the_clients_until_it_is() {
        // The mover cut over, and then says nothing any more.
        let mut mover = refusing(node(true), "/unfence");
        mover.loses = Some("/cutover");
        let nodes = Deployment::of(vec![mover, node(false), node(false)]).await;
        let why = nodes.fleet.cutover("db", NEW).await.unwrap_err();
        assert!(why.contains("whether db was cut over isn't known"), "{why}");
        let fences = nodes.fences();
        assert_eq!((fences[1].len(), fences[2].len()), (1, 1));
        assert_eq!(nodes.nodes[1].status.lock().config, sha256(OLD));
    }

    #[tokio::test]
    async fn a_cutover_that_was_interrupted_is_finished_when_it_is_run_again() {
        // The mover is on the new shards, the others still hold their clients.
        let dead = |node| fenced(node, "dead");
        let nodes = vec![node(false), dead(node(false)), dead(node(false))];
        let nodes = Deployment::of(nodes).await;
        nodes.nodes[0].status.lock().config = sha256(NEW);
        nodes.fleet.cutover("db", NEW).await.unwrap();
        assert_eq!(nodes.state(), (all(NEW), false));
        assert_eq!(nodes.steps(), ["/config", "/apply", "/unfence"]);

        // A node that is ahead of one still moving the rows: nobody follows.
        let nodes = Deployment::of(vec![node(true), node(false)]).await;
        nodes.nodes[1].status.lock().config = sha256(NEW);
        let why = nodes.fleet.cutover("db", NEW).await.unwrap_err();
        assert!(why.contains("still moved by others"), "{why}");
        assert!(nodes.steps().is_empty());
    }

    #[tokio::test]
    async fn a_config_runs_on_no_node_unless_every_node_accepts_it() {
        let nodes = vec![node(false), node(false), refusing(node(false), "/config")];
        let nodes = Deployment::of(nodes).await;
        nodes.fleet.push(NEW, &[]).await.unwrap_err();
        assert_eq!(nodes.state(), (all(OLD), false));

        let nodes = Deployment::of(vec![node(false), node(false), node(false)]).await;
        nodes
            .fleet
            .push(NEW, &[b"a bundle".to_vec()])
            .await
            .unwrap();
        assert_eq!(nodes.state(), (all(NEW), false));
        assert_eq!(nodes.steps(), ["/bundle", "/config", "/apply"]);

        // A node that is resharding would be the only one left behind.
        let resharding = Deployment::of(vec![node(false), node(true)]).await;
        let why = resharding.fleet.push(NEW, &[]).await.unwrap_err();
        assert!(why.contains("is resharding db"), "{why}");
        assert!(resharding.steps().is_empty());

        // A node that isn't given the token does nothing.
        let urls: Vec<String> = nodes.fleet.nodes.iter().map(Uri::to_string).collect();
        let stranger = Fleet::new(&urls, "guess".into(), None).unwrap();
        let why = stranger.push(OLD, &[]).await.unwrap_err();
        assert!(why.contains("401"), "{why}");
        assert_eq!(nodes.state(), (all(NEW), false));
    }

    #[test]
    fn nodes_are_named_by_their_urls() {
        let fleet = |nodes: &[&str]| {
            let nodes: Vec<String> = nodes.iter().map(|node| node.to_string()).collect();
            Fleet::new(&nodes, "secret".into(), None).map(|_| ())
        };
        assert!(fleet(&["https://pgcat-0:6433", "http://[::1]:6433"]).is_ok());
        assert!(fleet(&["http://127.0.0.1:6433", "http://localhost:6433"]).is_ok());
        // The token isn't sent in the clear to another host.
        let far = &["http://pgcat-0:6433"][..];
        for refused in [&[][..], &["pgcat-0:6433"], &["ftp://pgcat-0"], far] {
            assert!(fleet(refused).is_err(), "{refused:?}");
        }
    }
}
