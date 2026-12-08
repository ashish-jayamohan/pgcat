/// Route queries automatically based on explicitly requested
/// or implied query characteristics.
use bytes::BytesMut;
use log::{debug, error};
use mini_moka::sync::Cache;
use once_cell::sync::OnceCell;
use regex::{Regex, RegexSet};
use std::sync::Arc;
use std::sync::OnceLock;

use crate::config::Role;
use crate::errors::Error;
use crate::messages::{BytesMutReader, CheckedReader};
use crate::plugins::hook_errors::NO_PLUGIN;
use crate::plugins::registry::{self, PluginRegistry};
use crate::pool::{PoolSettings, NOWHERE};
use crate::sharding::{Key, KeyType};
use crate::sql::{self, ast, Statement};

use std::io::Cursor;
use std::time::Duration;
use std::{cmp, mem};

mod plugins;
mod shard_routing;

#[cfg(test)]
use plugins::might_quote_token;
#[cfg(test)]
pub(crate) use plugins::Verifying;
use shard_routing::Touched;
#[cfg(test)]
use shard_routing::NOT_IN_TWO_PHASES;
pub(crate) use shard_routing::{casts_to, modifies, node, writes};
pub use shard_routing::{Route, ShardingKey};

/// Regexes used to parse custom commands.
const CUSTOM_SQL_REGEXES: [&str; 7] = [
    r"(?i)^ *SET SHARDING KEY TO '?([^']+?)'? *;? *$",
    r"(?i)^ *SET SHARD TO '?([0-9]+|ANY)'? *;? *$",
    r"(?i)^ *SHOW SHARD *;? *$",
    r"(?i)^ *SET SERVER ROLE TO '(PRIMARY|REPLICA|ANY|AUTO|DEFAULT)' *;? *$",
    r"(?i)^ *SHOW SERVER ROLE *;? *$",
    r"(?i)^ *SET PRIMARY READS TO '?(on|off|default)'? *;? *$",
    r"(?i)^ *SHOW PRIMARY READS *;? *$",
];

/// Custom commands.
#[derive(PartialEq, Debug)]
pub enum Command {
    SetShardingKey,
    SetShard,
    ShowShard,
    SetServerRole,
    ShowServerRole,
    SetPrimaryReads,
    ShowPrimaryReads,
}

/// Quickly test for match when a query is received.
static CUSTOM_SQL_REGEX_SET: OnceCell<RegexSet> = OnceCell::new();

// Get the value inside the custom command.
static CUSTOM_SQL_REGEX_LIST: OnceCell<Vec<Regex>> = OnceCell::new();

#[derive(Debug, Clone, PartialEq)]
enum DatabaseActivityState {
    Active,
    Initializing,
}

// A moka cache for the databases
// the key is the database name and the value is the database activity state
static DATABASE_ACTIVITY_CACHE: OnceLock<Cache<String, DatabaseActivityState>> = OnceLock::new();
// A moka cache for the tables, the key is the db_table.
static TABLE_MUTATIONS_CACHE: OnceLock<Cache<String, bool>> = OnceLock::new();

/// Per-pool cache mapping a SQL fingerprint (`sql::fingerprint`) to its routing
/// outcome: `Some(true)` for a write, `Some(false)` for a read, or `None` when
/// the client must inspect the parsed statements (for example, transaction
/// control or unparseable SQL). Because the fingerprint is an unkeyed 64-bit
/// hash, colliding query shapes would share a cached route.
#[derive(Clone, Debug)]
pub struct Routes(Cache<u64, Option<bool>>);

impl Default for Routes {
    fn default() -> Self {
        Routes(Cache::new(10_000))
    }
}

/// Records how the client selected its current shard.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Chose {
    /// No explicit client choice; the shard came from statement sharding keys, if any.
    #[default]
    Nothing,
    /// Selected by explicit shard number via `SET SHARD` or a `shard_id` comment.
    Shard,
    /// Selected by sharding key via `SET SHARDING KEY` or a `sharding_key` comment.
    /// The key is retained so the shard can be recomputed if the pool's shard count changes.
    Key(Key),
}

/// The query router.
pub struct QueryRouter {
    /// Which shard we should be talking to right now.
    active_shard: Option<usize>,

    /// How the client selected `active_shard`.
    chose: Chose,

    /// Shard pinned by the client's verified tenant via `pin`, which takes precedence over other shard selection.
    tenant_shard: Option<usize>,

    /// Which server should we be talking to.
    active_role: Option<Role>,

    /// Should we try to parse queries to route them to replicas or primary automatically
    query_parser_enabled: Option<bool>,

    /// Include the primary into the replica pool for reads.
    primary_reads_enabled: Option<bool>,

    /// Pool configuration.
    pool_settings: PoolSettings,

    registered_plugins: Arc<PluginRegistry>,

    /// Cached value of `plan_generation()`, updated whenever pool settings change.
    plan_generation: u64,

    /// Name of the plugin most recently invoked by the plugin chain, used to attribute chain errors and timeouts.
    running: parking_lot::Mutex<&'static str>,
}

impl QueryRouter {
    /// One-time initialization of regexes
    /// that parse our custom SQL protocol.
    pub fn setup() -> bool {
        let set = match RegexSet::new(CUSTOM_SQL_REGEXES) {
            Ok(rgx) => rgx,
            Err(err) => {
                error!("QueryRouter::setup Could not compile regex set: {:?}", err);
                return false;
            }
        };

        let list: Vec<_> = CUSTOM_SQL_REGEXES
            .iter()
            .map(|rgx| Regex::new(rgx).unwrap())
            .collect();

        assert_eq!(list.len(), set.len());

        match CUSTOM_SQL_REGEX_LIST.set(list) {
            Ok(_) => true,
            Err(_) => return false,
        };

        CUSTOM_SQL_REGEX_SET.set(set).is_ok()
    }

    /// Create a new instance of the query router.
    /// Each client gets its own.
    pub fn new() -> QueryRouter {
        Self::with_plugins(registry::process_plugins())
    }

    /// Creates a router with an injected plugin registry so library callers and
    /// tests stay independent of the process-wide registry. The `Arc` is shared
    /// rather than cloned per statement.
    pub fn with_plugins(registered_plugins: Arc<PluginRegistry>) -> QueryRouter {
        let mut router = QueryRouter {
            active_shard: None,
            chose: Chose::Nothing,
            tenant_shard: None,
            active_role: None,
            query_parser_enabled: None,
            primary_reads_enabled: None,
            pool_settings: PoolSettings::default(),
            registered_plugins,
            plan_generation: 0,
            running: parking_lot::Mutex::new(NO_PLUGIN),
        };
        router.plan_generation = router.compute_plan_generation();
        router
    }

    /// Pool settings can change because of a config reload.
    pub fn update_pool_settings(&mut self, pool_settings: &PoolSettings) {
        self.pool_settings = pool_settings.clone();
        self.plan_generation = self.compute_plan_generation();
        // Recompute the active shard in case a reload changed the pool's sharding layout.
        if let Chose::Key(key) = &self.chose {
            self.active_shard = Some(self.shard_of(key));
        }
    }

    pub fn pool_settings(&self) -> &PoolSettings {
        &self.pool_settings
    }

    /// Try to parse a command and execute it.
    pub fn try_execute_command(&mut self, message_buffer: &BytesMut) -> Option<(Command, String)> {
        let mut message_cursor = Cursor::new(message_buffer);

        // A message too short to have a header is not a command.
        let code = message_cursor.take_u8().ok()? as char;
        let len = message_cursor.take_i32().ok()? as usize;

        let comment_shard_routing_enabled = self.pool_settings.shard_id_regex.is_some()
            || self.pool_settings.sharding_key_regex.is_some();

        // Check for any sharding regex matches in any queries
        if comment_shard_routing_enabled {
            match code {
                // For Parse and Query messages peek to see if they specify a shard_id as a comment early in the statement
                'P' | 'Q' => {
                    // Check only the first block of bytes configured by the pool settings
                    let query_start_index = mem::size_of::<u8>() + mem::size_of::<i32>();

                    // Clamp the search window to both the declared message length and the
                    // actual received bytes so a mismatched length header cannot panic.
                    let body = &message_buffer[query_start_index..];
                    let seg = cmp::min(len.saturating_sub(5), body.len());
                    let seg = cmp::min(seg, self.pool_settings.regex_search_limit);

                    let initial_segment = String::from_utf8_lossy(&body[..seg]);

                    // Check for a shard_id included in the query
                    if let Some(shard_id_regex) = &self.pool_settings.shard_id_regex {
                        let shard_id = shard_id_regex.captures(&initial_segment).and_then(|cap| {
                            cap.get(1).and_then(|id| id.as_str().parse::<usize>().ok())
                        });
                        if let Some(shard_id) = shard_id {
                            debug!("Setting shard to {:?}", shard_id);
                            self.set_shard(Some(shard_id), Chose::Shard);
                            // Skip other command processing since a sharding command was found
                            return None;
                        }
                    }

                    // Check for a sharding_key included in the query
                    if let Some(sharding_key_regex) = &self.pool_settings.sharding_key_regex {
                        let key = sharding_key_regex
                            .captures(&initial_segment)
                            .and_then(|cap| cap.get(1))
                            .and_then(|key| self.key_type().key(key.as_str()));
                        if let Some(shard) = key.map(|key| self.choose(key)) {
                            debug!("Setting shard to {:?}, from the sharding key", shard);
                            // Skip other command processing since a sharding command was found
                            return None;
                        }
                    }
                }
                _ => {}
            }
        }

        // Only simple protocol supported for commands processed below
        if code != 'Q' {
            return None;
        }

        // Forward malformed or non-string payloads to the server so it rejects them.
        let query = message_cursor.read_string().ok()?;

        let regex_set = CUSTOM_SQL_REGEX_SET.get()?;

        let regex_list = CUSTOM_SQL_REGEX_LIST.get()?;

        let matches: Vec<_> = regex_set.matches(&query).into_iter().collect();

        // This is not a custom query, try to infer which
        // server it'll go to if the query parser is enabled.
        if matches.len() != 1 {
            debug!("Regular query, not a command");
            return None;
        }

        let command = match matches[0] {
            0 => Command::SetShardingKey,
            1 => Command::SetShard,
            2 => Command::ShowShard,
            3 => Command::SetServerRole,
            4 => Command::ShowServerRole,
            5 => Command::SetPrimaryReads,
            6 => Command::ShowPrimaryReads,
            _ => unreachable!(),
        };

        let mut value = match command {
            Command::SetShardingKey
            | Command::SetShard
            | Command::SetServerRole
            | Command::SetPrimaryReads => {
                // Capture value. I know this re-runs the regex engine, but I haven't
                // figured out a better way just yet. I think I can write a single Regex
                // that matches all 5 custom SQL patterns, but maybe that's not very legible?
                //
                // I think this is faster than running the Regex engine 5 times.
                regex_list[matches[0]]
                    .captures(&query)?
                    .get(1)?
                    .as_str()
                    .to_string()
            }

            Command::ShowShard => self
                .shard()
                .map_or_else(|| "unset".to_string(), |x| x.to_string()),
            Command::ShowServerRole => match self.active_role {
                Some(Role::Primary) => Role::Primary.to_string(),
                Some(Role::Replica) => Role::Replica.to_string(),
                None => {
                    if self.query_parser_enabled() {
                        String::from("auto")
                    } else {
                        String::from("any")
                    }
                }
            },

            Command::ShowPrimaryReads => match self.primary_reads_enabled() {
                true => String::from("on"),
                false => String::from("off"),
            },
        };

        match command {
            Command::SetShardingKey => {
                // Leave invalid key values to the server so it rejects the query.
                value = self.choose(self.key_type().key(&value)?).to_string();
            }

            Command::SetShard => {
                let shard = match value.to_ascii_uppercase().as_ref() {
                    "ANY" => rand::random_range(0..self.pool_settings.shards),
                    // The regex matches only digits, so a parse failure means the
                    // number overflows `usize` and exceeds every pool's shard count;
                    // `usize::MAX` lets the caller report an unconfigured shard.
                    _ => value.parse::<usize>().unwrap_or(usize::MAX),
                };
                self.set_shard(Some(shard), Chose::Shard);
            }

            Command::SetServerRole => {
                self.active_role = match value.to_ascii_lowercase().as_ref() {
                    "primary" => {
                        self.query_parser_enabled = Some(false);
                        Some(Role::Primary)
                    }

                    "replica" => {
                        self.query_parser_enabled = Some(false);
                        Some(Role::Replica)
                    }

                    "any" => {
                        self.query_parser_enabled = Some(false);
                        None
                    }

                    "auto" => {
                        self.query_parser_enabled = Some(true);
                        None
                    }

                    "default" => {
                        self.active_role = self.pool_settings.default_role;
                        self.query_parser_enabled = None;
                        self.active_role
                    }

                    _ => unreachable!(),
                };
            }

            Command::SetPrimaryReads => {
                if value == "on" {
                    debug!("Setting primary reads to on");
                    self.primary_reads_enabled = Some(true);
                } else if value == "off" {
                    debug!("Setting primary reads to off");
                    self.primary_reads_enabled = Some(false);
                } else if value == "default" {
                    debug!("Setting primary reads to default");
                    self.primary_reads_enabled = None;
                }
            }

            _ => (),
        }

        Some((command, value))
    }

    pub fn parse(&self, message: &BytesMut) -> Result<Vec<Statement>, Error> {
        Self::parse_sql(&self.sql(message)?)
    }

    /// Routes a query using the cached decision for its SQL fingerprint without
    /// parsing the full AST on cache hits. Returns `false` when full statement
    /// inspection is required (for plugins, SQL observer, automatic shard
    /// inference, database activity routing, transaction control, or unparseable
    /// queries).
    pub fn route_by_shape(&mut self, message: &BytesMut) -> bool {
        let settings = &self.pool_settings;
        if !self.query_parser_enabled()
            || !settings.query_parser_read_write_splitting
            || self.plugins_enabled()
            || settings.sql_observer.enabled()
            || settings.automatic_sharding_key.is_some()
            || settings.db_activity_based_routing
        {
            return false;
        }
        let Ok(query) = self.sql(message) else {
            return false;
        };
        let Ok(shape) = sql::fingerprint(&query) else {
            return false;
        };
        let route = match settings.routes.0.get(&shape) {
            Some(route) => route,
            None => {
                let route = Self::parse_sql(&query)
                    .ok()
                    .and_then(|ast| self.route(&ast));
                self.pool_settings.routes.0.insert(shape, route);
                route
            }
        };
        let Some(writes) = route else {
            return false;
        };
        self.active_role = match writes {
            true => Some(Role::Primary),
            false => self.read_role(),
        };
        true
    }

    /// Infers whether `ast` writes (`Some(true)`) or only reads (`Some(false)`).
    /// Returns `None` for transaction statements or statements whose role cannot
    /// be inferred, which the caller must handle directly.
    fn route(&mut self, ast: &Vec<Statement>) -> Option<bool> {
        let transaction = |statement| matches!(statement, &Statement::TransactionStmt(_));
        let inferred = !ast.iter().any(transaction) && self.infer(ast).is_ok();
        // `infer` sets `Role::Primary` explicitly only for write statements.
        inferred.then(|| self.active_role == Some(Role::Primary))
    }

    /// Returns the role used for read-only queries: `Role::Replica`, or `None`
    /// (any server) when primary reads are enabled.
    fn read_role(&self) -> Option<Role> {
        match self.primary_reads_enabled() {
            false => Some(Role::Replica),
            true => None,
        }
    }

    /// Extracts the SQL string from a Postgres `Query` (`'Q'`) or `Parse` (`'P'`)
    /// message if its length is within `query_parser_max_length`.
    fn sql(&self, message: &BytesMut) -> Result<String, Error> {
        let mut message_cursor = Cursor::new(message);

        let code = message_cursor.take_u8()? as char;
        let len = message_cursor.take_i32()? as usize;

        if let Some(max_length) = self.pool_settings.query_parser_max_length {
            if len > max_length {
                return Err(Error::QueryRouterParserError(format!(
                    "Query too long for parser: {} > {}",
                    len, max_length
                )));
            }
        };

        let query = match code {
            // Query
            'Q' => {
                let query = message_cursor.read_string()?;
                debug!("Parsing simple query");
                query
            }

            // Parse (prepared statement)
            'P' => {
                // Reads statement name
                let _name = message_cursor.read_string()?;

                // Reads query string
                let query = message_cursor.read_string()?;

                debug!("Parsing prepared statement");

                query
            }

            _ => return Err(Error::UnsupportedStatement),
        };

        Ok(query)
    }

    /// Reparses SQL produced by a plugin rewrite under the same length limit as
    /// client queries so downstream checks see the statements Postgres will execute.
    fn parse_rewrite(&self, sql: &str) -> Result<Vec<Statement>, Error> {
        match self.pool_settings.query_parser_max_length {
            Some(max_length) if sql.len() > max_length => Err(Error::QueryRouterParserError(
                "rewrite too long for parser".into(),
            )),
            _ => Self::parse_sql(sql),
        }
    }

    fn parse_sql(query: &str) -> Result<Vec<Statement>, Error> {
        match sql::parse(query) {
            // A `DO` block body is an opaque string that the SQL parser does not
            // inspect, so plugins cannot check it; treat it as unparseable.
            Ok(ast) if !ast.iter().any(|q| matches!(q, Statement::DoStmt(_))) => Ok(ast),
            _ => {
                // Return a fixed error message because parser diagnostics can quote
                // SQL literals (such as passwords), and callers may log or forward it.
                debug!("SQL parsing failed");
                Err(Error::QueryRouterParserError(
                    "SQL syntax is not supported by the query parser".into(),
                ))
            }
        }
    }

    fn database_activity_cache(&self) -> Cache<String, DatabaseActivityState> {
        DATABASE_ACTIVITY_CACHE
            .get_or_init(|| {
                Cache::builder()
                    .time_to_idle(Duration::from_secs(self.pool_settings.db_activity_ttl))
                    .build()
            })
            .clone()
    }

    /// Check database activity state and reset it if necessary
    fn database_activity_state(&self, db: &String) -> DatabaseActivityState {
        let cache = self.database_activity_cache();

        // Exists in cache
        if cache.contains_key(db) {
            return cache.get(db).unwrap();
        }

        // Not in cache
        debug!("Adding database to cache: {}", db);

        cache.insert(db.to_string(), DatabaseActivityState::Initializing);

        // Set a timer to update the cache
        let db = db.clone();
        let db_activity_init_delay = self.pool_settings.db_activity_init_delay;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(db_activity_init_delay)).await;
            cache.insert(db, DatabaseActivityState::Active);
        });

        DatabaseActivityState::Initializing
    }

    /// Try to infer which server to connect to based on the contents of the query.
    pub fn infer(&mut self, ast: &Vec<Statement>) -> Result<(), Error> {
        if !self.pool_settings.query_parser_read_write_splitting {
            return Ok(()); // Nothing to do
        }

        debug!("Inferring role");

        if ast.is_empty() {
            // That's weird, no idea, let's go to primary
            self.active_role = Some(Role::Primary);
            return Err(Error::QueryRouterParserError("empty query".into()));
        }

        let mut primary_set_based_on_activity = false;
        let mut visited_write_statement = false;
        let mut prev_inferred_shard = None;

        if self.pool_settings.db_activity_based_routing {
            let db = self.pool_settings.db.clone();
            let state = self.database_activity_state(&db);
            debug!("Database activity state: {:?}", state);

            if let DatabaseActivityState::Initializing = state {
                debug!("Database is initializing, going to primary");

                self.active_role = Some(Role::Primary);
                primary_set_based_on_activity = true;
            }
        }

        for q in ast {
            match q {
                // All transactions go to the primary, probably a write.
                Statement::TransactionStmt(transaction)
                    if matches!(
                        transaction.kind(),
                        ast::TransactionStmtKind::TransStmtBegin
                            | ast::TransactionStmtKind::TransStmtStart
                    ) =>
                {
                    visited_write_statement = true;
                    self.active_role = Some(Role::Primary);
                }

                // Likely a read-only query
                Statement::SelectStmt(query) => {
                    if primary_set_based_on_activity {
                        // If we already set the role based on activity, we don't need to do it again
                        continue;
                    }

                    if self.pool_settings.db_activity_based_routing {
                        // Check if the tables in the query have been written to recently
                        if self.query_handles_tables_in_mutation_cache(q) {
                            debug!("Query handles tables in mutation cache, going to primary");

                            self.active_role = Some(Role::Primary);
                            primary_set_based_on_activity = true;
                            continue;
                        }
                    }

                    if self.infers_shard() {
                        // TODO: if we have multiple queries in the same message,
                        // we can either split them and execute them individually
                        // or discard shard selection. If they point to the same shard though,
                        // we can let them through as-is.
                        // This is basically building a database now :)
                        let (inferred_shard, _) = self.infer_shard(q)?;
                        self.handle_inferred_shard(inferred_shard, &mut prev_inferred_shard)?;
                    }

                    if writes(query) {
                        visited_write_statement = true;
                        self.active_role = Some(Role::Primary);
                    } else if !visited_write_statement {
                        // If we already visited a write statement, we should be going to the primary.
                        self.active_role = self.read_role();
                    }
                }

                // Likely a write
                _ => {
                    debug!("Write statement found, going to primary");

                    if self.pool_settings.db_activity_based_routing {
                        // add all of the query tables to the mutation cache
                        self.update_mutation_cache_on_write(q);
                    }

                    if self.infers_shard() {
                        // TODO: similar to the above, if we have multiple queries in the
                        // same message, we can either split them and execute them individually
                        // or discard shard selection. If they point to the same shard though,
                        // we can let them through as-is.
                        let (inferred_shard, _) = self.infer_shard(q)?;
                        self.handle_inferred_shard(inferred_shard, &mut prev_inferred_shard)?;
                    }
                    visited_write_statement = true;
                    self.active_role = Some(Role::Primary);
                }
            };
        }

        Ok(())
    }

    fn handle_inferred_shard(
        &mut self,
        inferred_shard: Option<usize>,
        prev_inferred_shard: &mut Option<usize>,
    ) -> Result<(), Error> {
        if let Some(shard) = inferred_shard {
            if let Some(prev_shard) = *prev_inferred_shard {
                if prev_shard != shard {
                    debug!("Found more than one shard in the query, not supported yet");
                    // Callers may still execute the message after this error, so
                    // record `NOWHERE` to prevent running a key that maps to no shard.
                    if shard == NOWHERE {
                        self.set_shard(Some(NOWHERE), Chose::Nothing);
                    }
                    return Err(Error::QueryRouterParserError(
                        "multiple shards in query".into(),
                    ));
                }
            }
            *prev_inferred_shard = Some(shard);
            self.set_shard(Some(shard), Chose::Nothing);
            debug!("Automatically using shard: {:?}", self.active_shard);
        };
        Ok(())
    }

    fn table_mutations_cache(&self) -> Cache<String, bool> {
        TABLE_MUTATIONS_CACHE
            .get_or_init(|| {
                Cache::builder()
                    .time_to_live(Duration::from_millis(
                        self.pool_settings.table_mutation_cache_ms_ttl,
                    ))
                    .build()
            })
            .clone()
    }

    fn query_handles_tables_in_mutation_cache(&self, q: &Statement) -> bool {
        let table_mutations_cache = self.table_mutations_cache();
        debug!("Checking if query handles tables in mutation cache");
        debug!("Table mutations cache: {:?}", table_mutations_cache);

        self.table_mutation_cache_keys(q)
            .iter()
            .any(|key| table_mutations_cache.contains_key(key))
    }

    fn update_mutation_cache_on_write(&self, q: &Statement) {
        debug!("Updating mutation cache on write");
        let table_mutations_cache = self.table_mutations_cache();
        for key in self.table_mutation_cache_keys(q) {
            table_mutations_cache.insert(key, true);
        }
    }

    /// Builds table mutation cache keys (`"<db>.<name_part>"`) for every
    /// non-empty catalog, schema, and relation name referenced by `q`.
    fn table_mutation_cache_keys(&self, q: &Statement) -> Vec<String> {
        let tables = Touched::by(q).map_or(Vec::new(), |touched| touched.tables);
        let parts = tables
            .iter()
            .flat_map(|table| [&table.catalogname, &table.schemaname, &table.relname]);
        parts
            .filter(|part| !part.is_empty())
            .map(|part| format!("{}.{}", self.pool_settings.db, part))
            .collect()
    }

    fn key_type(&self) -> KeyType {
        self.pool_settings.sharding_key_type
    }

    fn shard_of(&self, key: &Key) -> usize {
        self.pool_settings.shard_of(key)
    }

    /// Pins this router to the shard of the client's verified `tenant` when the
    /// pool shards by tenant. Once pinned, SQL sharding-key extraction is skipped
    /// and nothing else can move the client to another shard.
    pub fn pin(&mut self, tenant: Option<&str>) {
        self.tenant_shard = self.pool_settings.tenant_shard(tenant);
    }

    /// Returns `true` when the router infers shards from SQL sharding keys.
    pub fn infers_shard(&self) -> bool {
        self.pool_settings.automatic_sharding_key.is_some() && self.tenant_shard.is_none()
    }

    /// Returns the role explicitly chosen via `SET SERVER ROLE`, if any.
    pub fn chosen_role(&self) -> Option<Role> {
        match self.query_parser_enabled {
            Some(false) => self.active_role,
            _ => None,
        }
    }

    /// Set active_role as the default_role specified in the pool.
    pub fn set_default_role(&mut self) {
        self.active_role = self.pool_settings.default_role;
    }

    /// Get the current desired server role we should be talking to.
    pub fn role(&self) -> Option<Role> {
        self.active_role
    }

    /// Get desired shard we should be talking to.
    pub fn shard(&self) -> Option<usize> {
        self.tenant_shard.or(self.active_shard)
    }

    /// Sets the active shard and records how it was selected (`chose`).
    pub fn set_shard(&mut self, shard: Option<usize>, chose: Chose) {
        self.active_shard = shard;
        self.chose = chose;
    }

    /// Selects the shard for `key` and records `Chose::Key(key)` so it can be
    /// recomputed on config reload.
    fn choose(&mut self, key: Key) -> usize {
        let shard = self.shard_of(&key);
        self.set_shard(Some(shard), Chose::Key(key));
        shard
    }

    /// Returns how the client selected its current shard.
    pub fn chose_shard(&self) -> Chose {
        self.chose.clone()
    }

    /// Should we attempt to parse queries?
    pub fn query_parser_enabled(&self) -> bool {
        match self.query_parser_enabled {
            None => {
                debug!(
                    "Using pool settings, query_parser_enabled: {}",
                    self.pool_settings.query_parser_enabled
                );
                self.pool_settings.query_parser_enabled
            }

            Some(value) => {
                debug!(
                    "Using query parser override, query_parser_enabled: {}",
                    value
                );
                value
            }
        }
    }

    pub fn primary_reads_enabled(&self) -> bool {
        match self.primary_reads_enabled {
            None => self.pool_settings.primary_reads_enabled,
            Some(value) => value,
        }
    }
}

impl Default for QueryRouter {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod plugin_tests;
#[cfg(test)]
mod shard_routing_tests;
#[cfg(test)]
mod tests;
