/// Route queries automatically based on explicitly requested
/// or implied query characteristics.
use bytes::{Buf, BytesMut};
use log::{debug, error};
use mini_moka::sync::Cache;
use once_cell::sync::{Lazy, OnceCell};
use regex::{Regex, RegexSet};
use std::sync::Arc;
use std::sync::OnceLock;

use crate::config::{DefaultShard, Role};
use crate::distributed::Control;
use crate::errors::Error;
use crate::identity::{Identity, IdentityToken, VerifiedIdentity};
use crate::messages::{BytesMutReader, CheckedReader};
use crate::plugins::hook_errors::{self, Hook, NO_PLUGIN};
use crate::plugins::registry::{self, PluginRegistry, Section};
use crate::plugins::{
    Intercept, Plugin, PluginContext, PluginOutput, PluginResult, QueryLogger, TableAccess,
};
use crate::pool::{PoolSettings, NOWHERE};
use crate::scatter::{self, Local, Plan, Rows};
use crate::sharding::{Key, KeyType};
use crate::sql::{self, ast, Statement, Visitor};

use std::collections::BTreeMap;
use std::io::Cursor;
use std::time::Duration;
use std::{cmp, mem};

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

#[derive(PartialEq, Debug)]
pub enum ShardingKey {
    /// The key as the query writes it.
    Value(String),
    Placeholder(i16),
}

/// Statements the parser doesn't understand that can't reference a table.
static TABLE_FREE_UNPARSED_REGEX: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?is)^\s*RESET\s+[a-z_][a-z0-9_.]*\s*;?\s*$").unwrap());

/// The first word of a query, after the whitespace, comments and empty
/// statements before it.
fn first_word(query: &str) -> &str {
    let mut rest = query;
    loop {
        // Postgres drops empty statements, so the first word can follow `;`.
        rest = rest.trim_start_matches(|c: char| c.is_whitespace() || c == ';');
        if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.find(['\n', '\r']).map_or("", |end| &comment[end..]);
        } else if rest.starts_with("/*") {
            // Block comments nest.
            let bytes = rest.as_bytes();
            let (mut depth, mut i) = (1, 2);
            while depth > 0 {
                match bytes.get(i..i + 2) {
                    Some(b"/*") => (depth, i) = (depth + 1, i + 2),
                    Some(b"*/") => (depth, i) = (depth - 1, i + 2),
                    Some(_) => i += 1,
                    None => return "",
                }
            }
            rest = &rest[i..];
        } else {
            // Postgres reads letters, digits, `_`, `$` and non-ASCII
            // characters as part of a word.
            let end = rest
                .find(|c: char| {
                    c.is_ascii() && !(c.is_ascii_alphanumeric() || c == '_' || c == '$')
                })
                .unwrap_or(rest.len());
            return &rest[..end];
        }
    }
}

/// Whether a query has a statement that runs a string as code: `DO`, or
/// `CREATE [OR REPLACE] FUNCTION` or `PROCEDURE`, whose bodies are strings
/// the parser doesn't read. One that has one of those words and can't be
/// split into words might.
fn runs_string_body(query: &str) -> bool {
    use ast::Token;

    // Keywords can't be escaped, so a statement can only start with these if
    // the text has them. Queries without any of the three aren't scanned.
    let has = |word: &[u8]| {
        query
            .as_bytes()
            .windows(word.len())
            .any(|window| window.eq_ignore_ascii_case(word))
    };
    if !has(b"do") && !has(b"function") && !has(b"procedure") {
        return false;
    }
    let Ok(tokens) = sql::tokens(query) else {
        return true;
    };
    // Quoted words aren't keywords.
    let words: Vec<Token> = tokens
        .iter()
        .map(|word| word.token())
        .filter(|word| !matches!(word, Token::SqlComment | Token::CComment))
        .collect();
    words
        .split(|word| *word == Token::Ascii59)
        .any(|statement| {
            matches!(
                statement,
                [Token::Do, ..]
                    | [Token::Create, Token::Function | Token::Procedure, ..]
                    | [
                        Token::Create,
                        Token::Or,
                        Token::Replace,
                        Token::Function | Token::Procedure,
                        ..
                    ]
            )
        })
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

/// How a pool's queries are routed, by shape (`sql::fingerprint`): whether a
/// query of that shape writes. None for a shape the client reads the
/// statements of: one that begins or ends a transaction, or isn't parsed.
/// Two shapes with one fingerprint, 64 bits of a hash that isn't keyed, would
/// share a route.
#[derive(Clone, Debug)]
pub struct Routes(Cache<u64, Option<bool>>);

impl Default for Routes {
    fn default() -> Self {
        Routes(Cache::new(10_000))
    }
}

/// Refuses identities on a pool where more than one plugin verifies them,
/// which config validation doesn't allow.
const MANY_VERIFIERS: &str = "more than one plugin verifies identities on the pool";
/// Why a write to a table that every shard holds all of is refused.
const NOT_IN_TWO_PHASES: &str = "a write to a table that every shard holds all of needs `two_phase_commit`: without it, one shard could commit the rows and another fail to";

/// What the client gets instead of a configured verifier's refusal that
/// might quote the token.
const REDACTED_REFUSAL: &str = "the plugin refused the identity";

/// Whether a refusal has 20 or more characters in a row a token is made of
/// (`A-Z a-z 0-9 - _`): the token, without its `v1.`, or a slice of it. One
/// pass, so the cost depends on the message's length only; a long identifier
/// is hidden too. Considered instead: always sending [`REDACTED_REFUSAL`],
/// which loses the plugin's reason, and searching for the token and the token
/// without `v1.`, which misses a cut or sliced one.
fn might_quote_token(message: &str) -> bool {
    let mut run = 0;
    message.bytes().any(|byte| {
        let in_token = byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_';
        run = if in_token { run + 1 } else { 0 };
        run >= 20
    })
}

/// Why a token is verified, which decides the SQLSTATE a client gets when
/// it isn't.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Verifying {
    /// `SET PGCAT_IDENTITY`: a refusal is 28000.
    Set,
    /// The identity a client holds, again after a reload changed its
    /// verifier: a refusal ends the session with 0A000 (`Identity::recheck`).
    Again,
}

/// `plugin`'s answer to a token, its refusal or failure counted with the
/// SQLSTATE the client gets: the hook's (PH001, PH002), else 28000 for a
/// `SET`, or 0A000 when verified `Again`.
fn counted(
    plugin: &'static str,
    verifying: Verifying,
    verified: Result<VerifiedIdentity, String>,
) -> Result<VerifiedIdentity, String> {
    if let Err(error) = &verified {
        let code = match (crate::messages::sqlstate_of(error).0, verifying) {
            (Some(code @ (crate::plugins::HOOK_TIMED_OUT | crate::plugins::HOOK_BUSY)), _) => code,
            (_, Verifying::Again) => crate::plugins::UNSUPPORTED,
            (code, Verifying::Set) => code.unwrap_or(crate::plugins::IDENTITY_REFUSED),
        };
        hook_errors::count_code(plugin, Hook::VerifyIdentity, Some(code));
    }
    verified
}

/// Where the Binds of a statement go.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Route {
    /// The parameters that are its sharding key.
    pub placeholders: Vec<i16>,
    /// How it runs on every shard, when no key says which and every shard is
    /// the pool's default, or why it can't.
    pub scatter: Option<Result<Plan, &'static str>>,
    /// The sharding keys written in the statement.
    pub keys: Vec<Key>,
    /// The types its Parse gave its parameters: 0, or none, for one whose
    /// type Postgres finds.
    pub types: Vec<i32>,
    /// Whether it only reads.
    pub reads: bool,
    /// What it says about the client's transaction, if anything.
    pub control: Option<Control>,
    /// Why it's refused wherever it would run.
    pub refused: Option<&'static str>,
}

/// How the client chose the shard it's on.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Chose {
    /// It didn't: a statement's sharding key said, if anything did.
    #[default]
    Nothing,
    /// By number: SET SHARD, a `shard_id` comment.
    Shard,
    /// By sharding key: SET SHARDING KEY, a `sharding_key` comment. The
    /// key's shard is found again when the pool's shards change.
    Key(Key),
}

/// The query router.
pub struct QueryRouter {
    /// Which shard we should be talking to right now.
    active_shard: Option<usize>,

    /// How the client chose `active_shard`.
    chose: Chose,

    /// The shard of the client's tenant (`pin`), which comes first.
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

    /// `plan_generation()`, kept current with the pool settings.
    plan_generation: u64,

    /// The plugin the plugin chain last called: the one a chain error or
    /// timeout is counted for.
    running: parking_lot::Mutex<&'static str>,
}

/// The node a tree's field holds, if it holds one.
pub(crate) fn node(holder: &Option<Box<ast::Node>>) -> Option<&Statement> {
    holder.as_ref()?.node.as_ref()
}

/// What a statement says about the rows it touches: enough to pick a shard,
/// and to remember which tables were written.
#[derive(Default)]
struct Touched<'a> {
    /// The tables it reads and writes, outside subqueries.
    tables: Vec<&'a ast::RangeVar>,
    /// Its WHERE, and the ON of its inner joins.
    conditions: Vec<&'a Statement>,
    /// Each `column` and `value` of `INSERT INTO t (column) VALUES (value)`.
    inserted: Vec<(&'a str, &'a Statement)>,
    /// The columns an UPDATE sets.
    updated: Vec<&'a str>,
}

impl<'a> Touched<'a> {
    /// `None` for a statement that is neither a query nor a write of rows.
    fn by(statement: &'a Statement) -> Option<Touched<'a>> {
        let mut touched = Touched::default();
        match statement {
            Statement::SelectStmt(select) => touched.select(select, &[]),
            Statement::InsertStmt(insert) => {
                touched.tables.extend(&insert.relation);
                let columns: Vec<&str> = insert.cols.iter().filter_map(column).collect();
                if let Some(Statement::SelectStmt(select)) = node(&insert.select_stmt) {
                    touched.select(select, &columns);
                }
                if let Some(conflict) = &insert.on_conflict_clause {
                    touched.updated = conflict.target_list.iter().filter_map(column).collect();
                }
            }
            Statement::UpdateStmt(update) => {
                touched.tables.extend(&update.relation);
                touched.from(&update.from_clause);
                touched.conditions.extend(node(&update.where_clause));
                touched.updated = update.target_list.iter().filter_map(column).collect();
            }
            Statement::DeleteStmt(delete) => {
                touched.tables.extend(&delete.relation);
                touched.from(&delete.using_clause);
                touched.conditions.extend(node(&delete.where_clause));
            }
            Statement::CopyStmt(copy) if !copy.is_from => return Touched::by(node(&copy.query)?),
            _ => return None,
        }
        Some(touched)
    }

    /// A SELECT's tables and conditions, or the rows of a VALUES, which are
    /// the values of `columns`. A set operation (`UNION`) gives nothing.
    fn select(&mut self, select: &'a ast::SelectStmt, columns: &[&'a str]) {
        self.from(&select.from_clause);
        self.conditions.extend(node(&select.where_clause));
        for row in &select.values_lists {
            if let Some(Statement::List(row)) = &row.node {
                let values = row.items.iter().filter_map(|value| value.node.as_ref());
                self.inserted.extend(columns.iter().copied().zip(values));
            }
        }
    }

    /// The tables of a FROM, joined ones included.
    fn from(&mut self, items: &'a [ast::Node]) {
        for item in items {
            self.joined(item.node.as_ref(), true);
        }
    }

    /// `filters`: whether a condition on `item` filters the rows of the
    /// whole FROM. It doesn't on the side of an outer join that the join
    /// fills with NULLs where nothing matches.
    fn joined(&mut self, item: Option<&'a Statement>, filters: bool) {
        use ast::JoinType::{JoinInner, JoinLeft, JoinRight};
        match item {
            Some(Statement::RangeVar(table)) => self.tables.push(table),
            Some(Statement::JoinExpr(join)) => {
                let kind = join.jointype();
                self.joined(
                    node(&join.larg),
                    filters && matches!(kind, JoinInner | JoinLeft),
                );
                self.joined(
                    node(&join.rarg),
                    filters && matches!(kind, JoinInner | JoinRight),
                );
                // An inner join keeps only the rows its condition matches,
                // like a WHERE: e.g.
                // SELECT * FROM t INNER JOIN b ON b.sharding_key = 5;
                if filters && kind == JoinInner {
                    self.conditions.extend(node(&join.quals));
                }
            }
            _ => (),
        }
    }
}

/// The VALUES of an INSERT of rows.
fn values(insert: &mut Statement) -> Option<&mut ast::SelectStmt> {
    let Statement::InsertStmt(insert) = insert else {
        return None;
    };
    match &mut insert.select_stmt.as_mut()?.node {
        Some(Statement::SelectStmt(values)) => Some(values),
        _ => None,
    }
}

/// The column an `INSERT` lists or an `UPDATE` sets.
fn column(target: &ast::Node) -> Option<&str> {
    match &target.node {
        Some(Statement::ResTarget(target)) => Some(&target.name),
        _ => None,
    }
}

/// The sharding keys a condition pins: the values of each `key = value` in
/// it, through `AND` and `OR`. `is_key` tells whether a column's name, of one
/// or two parts, is the sharding key's.
fn sharding_keys(
    condition: &Statement,
    is_key: &impl Fn(&[&str]) -> bool,
    key_type: KeyType,
    keys: &mut Vec<ShardingKey>,
) {
    match condition {
        Statement::BoolExpr(all) if all.boolop() == ast::BoolExprType::AndExpr => {
            for condition in all.args.iter().filter_map(|arg| arg.node.as_ref()) {
                sharding_keys(condition, is_key, key_type, keys);
            }
        }
        // A side of an OR without a key matches rows of any shard.
        Statement::BoolExpr(any) if any.boolop() == ast::BoolExprType::OrExpr => {
            let mut of_sides = Vec::new();
            for condition in any.args.iter().filter_map(|arg| arg.node.as_ref()) {
                let found = of_sides.len();
                sharding_keys(condition, is_key, key_type, &mut of_sides);
                if of_sides.len() == found {
                    return;
                }
            }
            keys.append(&mut of_sides);
        }
        // This reads `sharding_key = 5`. It's legal to write
        // `5 = sharding_key` too, but ORMs use the first.
        // TODO: support other operators than equality.
        Statement::AExpr(equals)
            if equals.kind() == ast::AExprKind::AexprOp
                && matches!(equals.name.as_slice(), [ast::Node { node: Some(Statement::String(name)) }] if name.sval == "=") =>
        {
            let Some(Statement::ColumnRef(column)) = node(&equals.lexpr) else {
                return;
            };
            let name: Option<Vec<&str>> = column
                .fields
                .iter()
                .map(|part| match &part.node {
                    Some(Statement::String(part)) => Some(part.sval.as_str()),
                    _ => None,
                })
                .collect();
            if name.is_some_and(|name| is_key(&name)) {
                keys.extend(node(&equals.rexpr).and_then(|value| sharding_key(value, key_type)));
            }
        }
        _ => (),
    }
}

/// A sharding key's value: a number or a string, or a placeholder (`$1`)
/// for one, as a key of `key_type`, also cast to a type of the key's. `None`
/// for a value Postgres may read as another key than pgcat would: one cast
/// to another type (`3.7::bigint` is 4), a NULL, a `DEFAULT`, or text the
/// key's type doesn't read the same way (`' 3'` is 3 for a `bigint`).
fn sharding_key(value: &Statement, key_type: KeyType) -> Option<ShardingKey> {
    use ast::a_const::Val;

    match value {
        Statement::AConst(constant) => {
            let written = match constant.val.as_ref()? {
                Val::Ival(number) => number.ival.to_string(),
                // A number too big for 32 bits: as text it's written as
                // Postgres writes it, without leading zeros.
                Val::Fval(number) if key_type == KeyType::Text => {
                    let number: i64 = number.fval.parse().ok()?;
                    number.to_string()
                }
                Val::Fval(number) => number.fval.clone(),
                Val::Sval(string) => string.sval.clone(),
                _ => return None,
            };
            key_type.key(&written)?;
            Some(ShardingKey::Value(written))
        }
        Statement::ParamRef(placeholder) => placeholder
            .number
            .try_into()
            .ok()
            .map(ShardingKey::Placeholder),
        Statement::TypeCast(cast) if casts_to(cast.type_name.as_ref()?, key_type) => {
            match node(&cast.arg)? {
                value @ (Statement::AConst(_) | Statement::ParamRef(_)) => {
                    sharding_key(value, key_type)
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Whether a cast is to a type of `key_type`'s, which keeps the value of a
/// key of it: `int8` and `int4`, but not `numeric`, which rounds, nor
/// `varchar(2)`, which cuts.
pub(crate) fn casts_to(type_name: &ast::TypeName, key_type: KeyType) -> bool {
    let names: Option<Vec<&str>> = type_name
        .names
        .iter()
        .map(|part| match &part.node {
            Some(Statement::String(part)) => Some(part.sval.as_str()),
            _ => None,
        })
        .collect();
    let name = match names.as_deref() {
        Some([name] | ["pg_catalog", name]) => *name,
        _ => return false,
    };
    let of_key = match key_type {
        KeyType::Int => matches!(name, "int2" | "int4" | "int8"),
        KeyType::Uuid => name == "uuid",
        KeyType::Text => matches!(name, "text" | "varchar"),
    };
    of_key
        && type_name.typmods.is_empty()
        && type_name.array_bounds.is_empty()
        && !type_name.setof
        && !type_name.pct_type
}

/// Whether a statement only reads: a SELECT that neither writes nor locks.
fn reads(statement: &Statement) -> bool {
    matches!(statement, Statement::SelectStmt(select) if !writes(select))
}

/// Whether a query writes or locks rows, anywhere in it: in a CTE
/// (`WITH x AS (DELETE ...)`), a subquery, or either side of a `UNION`.
/// `SELECT ... INTO t` creates t.
pub(crate) fn writes(select: &ast::SelectStmt) -> bool {
    has_writes(select, true)
}

/// Whether a query modifies data (`INSERT`/`UPDATE`/`DELETE`/`MERGE`/`INTO`),
/// ignoring row locks (`FOR UPDATE`/`FOR SHARE`) that are safe on one shard.
pub(crate) fn modifies(select: &ast::SelectStmt) -> bool {
    has_writes(select, false)
}

fn has_writes(select: &ast::SelectStmt, count_locks: bool) -> bool {
    struct Writes {
        found: bool,
        count_locks: bool,
    }

    impl Visitor for Writes {
        fn enter(&mut self, node: &'static str, _: &'static str, _: &'static str) {
            self.found |= matches!(
                node,
                "InsertStmt" | "UpdateStmt" | "DeleteStmt" | "MergeStmt" | "IntoClause"
            ) || (self.count_locks && node == "LockingClause");
        }
    }

    let mut writes = Writes {
        found: false,
        count_locks,
    };
    sql::walk(select, &mut writes);
    writes.found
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

    /// Explicit injection keeps library callers and tests independent of the
    /// process-wide runner. The registry is shared, never copied per statement.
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
        // The key the client chose may be on another shard now.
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

                    // The length the client gives may not match the bytes it
                    // sent, so the segment never goes past either of them.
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

        // A query that isn't a string is left to the server, which refuses it.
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
                // What isn't a key is left to the server, which refuses the
                // query.
                value = self.choose(self.key_type().key(&value)?).to_string();
            }

            Command::SetShard => {
                let shard = match value.to_ascii_uppercase().as_ref() {
                    "ANY" => rand::random_range(0..self.pool_settings.shards),
                    // The regex allows only digits, so a number that doesn't
                    // parse is too large for any pool: the client is told the
                    // shard is not configured.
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

    /// Route a query like the last one of its shape, without reading its
    /// statements: a sixth of the work. False if something needs them: a
    /// plugin, the observer, shard inference or activity routing, or the
    /// client, for a query that begins or ends a transaction or isn't parsed.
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

    /// Where `infer` sends a query, as whether it writes. None for a query
    /// the client reads the statements of.
    fn route(&mut self, ast: &Vec<Statement>) -> Option<bool> {
        let transaction = |statement| matches!(statement, &Statement::TransactionStmt(_));
        let inferred = !ast.iter().any(transaction) && self.infer(ast).is_ok();
        // Only a write is sent to the primary by name.
        inferred.then(|| self.active_role == Some(Role::Primary))
    }

    /// Where reads go: a replica, or any server if the primary takes them too.
    fn read_role(&self) -> Option<Role> {
        match self.primary_reads_enabled() {
            false => Some(Role::Replica),
            true => None,
        }
    }

    /// The SQL of a Query or a Parse, if it's short enough to parse.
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

    /// Parse a plugin's rewrite again from the SQL that's sent, with the limits
    /// of a client's query, so it's checked as the server will read it.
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
            // The body of a DO block is a string the parser doesn't read, so
            // plugins couldn't check it: it counts as not parsed.
            Ok(ast) if !ast.iter().any(|q| matches!(q, Statement::DoStmt(_))) => Ok(ast),
            _ => {
                // Parser errors can quote SQL literals, including passwords.
                // Callers log this error and may also return it to the client.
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

    /// Where the Binds of the statements go, whoever sends them and whenever.
    pub fn route_of(&self, ast: &[Statement]) -> Route {
        let mut route = Route::default();
        let schema = self.pool_settings.schema.load();
        // Only a pool with two-phase commit makes pgcat's decisions, and
        // only one whose shards have them can lose them. The shards of
        // another pool's may get them after the schema was read, so only a
        // pool of one shard goes by that.
        if self.pool_settings.two_phase_commit || self.pool_settings.shards > 1 || schema.decisions
        {
            route.refused = ast
                .iter()
                .find_map(|q| scatter::refused_anywhere(q, &schema));
        }
        // As `infer`, which reads no key without it.
        if !self.pool_settings.query_parser_read_write_splitting {
            return route;
        }
        let every_shard = self.pool_settings.default_shard == DefaultShard::All;
        let key = self.key_column().unwrap_or_default();

        for q in ast {
            // A write to a table that every shard holds all of is for all
            // of them, whatever key it has; a view of a sharded table and
            // any statement before the schema is loaded are refused
            // whatever key they have.
            let bypass_key = every_shard
                && (!schema.loaded
                    || scatter::replicates(q, &schema)
                    || scatter::is_refused(q, &schema)
                    || scatter::updates_key(q, &schema, &key)
                    || !scatter::colocated(q, &schema, &key));
            let (keys, placeholders) = match bypass_key {
                true => Default::default(),
                false => self.keys_of(q).unwrap_or_default(),
            };
            let shard = self.one_shard(&keys);
            // The first statement that may have no one shard is the plan:
            // none is found for it, or a Bind's key may be on another.
            let unsure = shard.is_none() || !placeholders.is_empty();
            if unsure && every_shard && route.scatter.is_none() {
                route.scatter = scatter::plan(q, &schema, &key).transpose();
            }
            route.placeholders.extend(placeholders);
            route.keys.extend(keys);
        }
        route.reads = !ast.is_empty() && ast.iter().all(reads);
        route.control = Control::of(ast);
        route
    }

    /// How a statement runs on every shard, if it has to, or why it can't:
    /// one no shard is found for does, unless the client chose a shard.
    pub fn every_shard(&self, route: &Route) -> Option<Result<Plan, &'static str>> {
        if let Some(why) = route.refused {
            return Some(Err(why));
        }
        let plan = route.scatter.clone().filter(|_| self.scatters())?;
        let settings = &self.pool_settings;
        Some(match plan {
            // The copies of a table would differ for good if one shard
            // committed its rows and another failed to.
            Ok(Plan::Replicate { .. }) if settings.shards > 1 && !settings.two_phase_commit => {
                Err(NOT_IN_TWO_PHASES)
            }
            plan => plan,
        })
    }

    /// Whether a statement no one shard is found for runs on every shard.
    pub fn scatters(&self) -> bool {
        self.pool_settings.default_shard == DefaultShard::All
            && self.chose == Chose::Nothing
            && self.infers_shard()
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
                    // The client runs the message all the same: not if one
                    // of its keys is on no shard.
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

    /// The shard of a statement, from the sharding key's value in it, and the
    /// parameters that are its sharding key.
    fn infer_shard(&self, q: &Statement) -> Result<(Option<usize>, Vec<i16>), Error> {
        let (keys, placeholders) = self.keys_of(q)?;
        Ok((self.one_shard(&keys), placeholders))
    }

    /// The shard the keys live on, if it's one: a statement runs on one shard.
    /// With a key that is on none, it's `NOWHERE`, which is above every shard.
    fn one_shard(&self, keys: &[Key]) -> Option<usize> {
        let shards: Vec<usize> = keys.iter().map(|key| self.shard_of(key)).collect();
        let (first, last) = (*shards.iter().min()?, *shards.iter().max()?);
        (first == last || last == NOWHERE).then_some(last)
    }

    /// The sharding key's values written in a statement, and the parameters
    /// that are its sharding key. An UPDATE can't set the key.
    fn keys_of(&self, q: &Statement) -> Result<(Vec<Key>, Vec<i16>), Error> {
        let none = Ok((Vec::new(), Vec::new()));
        let Some(touched) = Touched::by(q) else {
            return none;
        };
        let Some(key) = &self.pool_settings.automatic_sharding_key else {
            return none;
        };
        // The key is `table.column`, or `*.column` for the column of any table.
        let key = key.to_lowercase();
        let Some((key_table, key_column)) = key.split_once('.') else {
            return none;
        };

        let updates_key_table = key_table == "*"
            || touched
                .tables
                .first()
                .is_some_and(|table| table.relname.to_lowercase() == key_table);
        if updates_key_table
            && touched
                .updated
                .iter()
                .any(|name| name.to_lowercase() == key_column)
        {
            return Err(Error::QueryRouterParserError(
                "Sharding key cannot be updated.".into(),
            ));
        }

        // A column without a table is the only table's, if the statement has
        // one table: its schema doesn't count.
        let only_table = match touched.tables.as_slice() {
            [table] if table.catalogname.is_empty() => Some(table.relname.to_lowercase()),
            _ => None,
        };
        let is_key = |column: &[&str]| match column {
            [column] => {
                column.to_lowercase() == key_column
                    && (key_table == "*" || only_table.as_deref() == Some(key_table))
            }
            // The key is fully qualified in the query,
            // it will exist or Postgres will throw an error.
            [table, column] => {
                (key_table == "*" || table.to_lowercase() == key_table)
                    && column.to_lowercase() == key_column
            }
            // TODO: key can have schema as well, e.g. public.data.id
            _ => false,
        };

        let key_type = self.key_type();
        let mut keys = Vec::new();
        for condition in &touched.conditions {
            sharding_keys(condition, &is_key, key_type, &mut keys);
        }
        for (column, value) in &touched.inserted {
            if is_key(&[column]) {
                // A row whose key pgcat can't read may be for another shard
                // than the rows it can: a `DEFAULT` may be any key, and a
                // NULL is taken where the column allows it.
                keys.push(match sharding_key(value, key_type) {
                    Some(key) => key,
                    None => return none,
                });
            }
        }
        // The keys are the query's literals.
        if !self.redact_queries() {
            debug!("Sharding keys found: {:?}", keys);
        }

        let mut written = Vec::new();
        let mut placeholders = Vec::new();
        for key in keys {
            match key {
                ShardingKey::Value(value) => written.extend(key_type.key(&value)),
                ShardingKey::Placeholder(position) => placeholders.push(position),
            }
        }
        Ok((written, placeholders))
    }

    fn update_mutation_cache_on_write(&self, q: &Statement) {
        debug!("Updating mutation cache on write");
        let table_mutations_cache = self.table_mutations_cache();
        for key in self.table_mutation_cache_keys(q) {
            table_mutations_cache.insert(key, true);
        }
    }

    /// The keys of a statement's tables in the table mutation cache: the
    /// database name and each part of a table's name, e.g. "mydb.mytable".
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

    /// An INSERT's rows as an INSERT for each shard: of the rows whose
    /// sharding key, a value or a parameter of `bind`, is on that shard.
    /// `bind` is a Bind and the types its Parse gave the parameters.
    /// `None` if a row doesn't say its key, or the INSERT isn't of rows.
    fn split(
        &self,
        insert: &ast::InsertStmt,
        bind: Option<(&BytesMut, &[i32])>,
    ) -> Option<BTreeMap<usize, Statement>> {
        let mut part = Statement::InsertStmt(Box::new(insert.clone()));
        let rows = mem::take(&mut values(&mut part)?.values_lists);
        // Nothing after the rows leaves some out, as a LIMIT would.
        let only_rows = ast::SelectStmt {
            limit_option: ast::LimitOption::Default.into(),
            op: ast::SetOperation::SetopNone.into(),
            ..Default::default()
        };
        if *values(&mut part)? != only_rows {
            return None;
        }

        // Each row's key is read from the INSERT of that row alone.
        let mut shards = BTreeMap::new();
        for row in rows {
            values(&mut part)?.values_lists.push(row);
            let (shard, placeholders) = self.infer_shard(&part).ok()?;
            let key = bind.and_then(|(bind, types)| self.shard_of_bind(&placeholders, types, bind));
            let of_shard: &mut Vec<_> = shards.entry(key.or(shard)?).or_default();
            of_shard.append(&mut values(&mut part)?.values_lists);
        }

        let parts = shards.into_iter().map(|(shard, rows)| {
            let mut part = part.clone();
            values(&mut part)?.values_lists = rows;
            Some((shard, part))
        });
        parts.collect()
    }

    /// The shards a `plan` runs on: each with its rows of an INSERT, or all
    /// with the statement as it is, or as they sort it. `None` if the
    /// INSERT doesn't `split`.
    pub fn parts(
        &self,
        plan: &Plan,
        bind: Option<(&BytesMut, &[i32])>,
    ) -> Option<Vec<(usize, Option<Statement>)>> {
        match plan {
            Plan::Insert(insert) => {
                let parts = self.split(insert, bind)?.into_iter();
                Some(parts.map(|(shard, rows)| (shard, Some(rows))).collect())
            }
            Plan::Sorted(sorted) => {
                let shards = 0..self.pool_settings.shards;
                Some(
                    shards
                        .map(|shard| (shard, Some(sorted.statement.clone())))
                        .collect(),
                )
            }
            // No shard runs it: what answers it asks them for its rows,
            // once a shard has said what it is.
            Plan::DataFusion => {
                let any_shard = rand::random_range(0..self.pool_settings.shards);
                Some(vec![(any_shard, None)])
            }
            _ => {
                let shards = 0..self.pool_settings.shards;
                Some(shards.map(|shard| (shard, None)).collect())
            }
        }
    }

    /// What answers a statement in pgcat, on the rows of every shard, in
    /// a session of this TimeZone. `None` in a pgcat built without it.
    pub fn local(&self, sql: &str, time_zone: Option<&str>) -> Option<Local> {
        let settings = &self.pool_settings;
        let schema = settings.schema.load_full();
        Local::new(
            sql,
            schema,
            settings.shards,
            settings.scatter_memory_limit,
            settings.scatter_disk_limit,
        )
        .map(|local| local.in_zone(time_zone))
    }

    /// The column of the pool's `automatic_sharding_key`, in lowercase.
    fn key_column(&self) -> Option<String> {
        let key = self.pool_settings.automatic_sharding_key.as_ref()?;
        Some(key.split_once('.')?.1.to_lowercase())
    }

    /// The rows of the data of a COPY for several shards. `None` if pgcat
    /// can't tell them and their sharding keys apart (`Rows::of`).
    pub fn copy_rows(&self, copy: &ast::CopyStmt) -> Option<Rows> {
        let limit = self.pool_settings.scatter_memory_limit;
        Rows::of(copy, &self.key_column()?, limit)
    }

    /// The shard of a sharding key written as text.
    pub fn shard_of_text(&self, key: &[u8]) -> Option<usize> {
        Some(self.shard_of(&self.key_type().parameter(key, false)?))
    }

    /// Route a Bind of a statement: to the shard of the sharding key among
    /// its parameters, unless the client `holds` a server. Without a key,
    /// returns how the statement runs on every shard, if it has to, or why
    /// it can't.
    pub fn bind(
        &mut self,
        route: &Route,
        message: &BytesMut,
        holds: bool,
    ) -> Option<Result<Plan, &'static str>> {
        if route.refused.is_some() {
            return self.every_shard(route);
        }
        // A client on its tenant's shard stays there.
        if !self.infers_shard() {
            return None;
        }
        match self.shard_of_bound(route, message) {
            Some(shard) if !holds => self.set_shard(Some(shard), Chose::Nothing),
            Some(_) => (),
            None => return self.every_shard(route),
        }
        None
    }

    /// The one shard a Bind of a statement is for, if it has one.
    pub fn shard_of_bound(&self, route: &Route, message: &BytesMut) -> Option<usize> {
        // A parameter pgcat can't read may be a key of any shard.
        let bound = self.keys_of_bind(&route.placeholders, &route.types, message)?;
        let key = self.one_shard(&bound);
        // The parameters' keys are on several shards: the statement's
        // written keys don't say which one.
        if key.is_none() && !bound.is_empty() {
            return None;
        }
        // Found now, not when the statement was parsed: the pool's shards
        // may have changed since.
        let written = self.one_shard(&route.keys);
        match (key, written) {
            (Some(NOWHERE), _) | (_, Some(NOWHERE)) => Some(NOWHERE),
            // A key among the parameters and another in the statement are
            // two shards, where a statement can run on every shard.
            (Some(key), Some(written)) if key != written => {
                self.every_shard(route).is_none().then_some(key)
            }
            _ => key.or(written),
        }
    }

    /// Whether statements sent together, with the sharding keys of
    /// `route`, are for one shard: `on` that of the server the client
    /// holds, if it does.
    pub fn one_server(&self, route: &Route, on: Option<usize>) -> bool {
        let mut shards = route.keys.iter().map(|key| self.shard_of(key)).chain(on);
        let first = shards.next();
        shards.all(|shard| Some(shard) == first)
    }

    /// The shard of the sharding key among a Bind's parameters, of which
    /// `placeholders` are the key's, and `types` the types the Parse gave.
    fn shard_of_bind(
        &self,
        placeholders: &[i16],
        types: &[i32],
        message: &BytesMut,
    ) -> Option<usize> {
        self.one_shard(&self.keys_of_bind(placeholders, types, message)?)
    }

    /// The sharding key's values among a Bind's parameters, of which
    /// `placeholders` are the key's, and `types` the types the Parse gave
    /// the parameters, 0 or none for a type Postgres finds. `None` if one of
    /// them is NULL, isn't read as a key, or is of a type Postgres converts
    /// to the key's (`numeric`, `text` for an `int8` key): it may be a key
    /// of any shard.
    fn keys_of_bind(
        &self,
        placeholders: &[i16],
        types: &[i32],
        message: &BytesMut,
    ) -> Option<Vec<Key>> {
        debug!("Parsing bind message");

        let mut message_cursor = Cursor::new(message);

        // A message that can't be read could hold a key of any shard.
        let code = message_cursor.take_u8().ok()? as char;
        let len = message_cursor.take_i32().ok()?;

        if code != 'B' {
            debug!("Not a bind packet");
            return Some(Vec::new());
        }

        // Check message length
        if usize::try_from(len).map_or(true, |len| message.len() != len + 1) {
            debug!(
                "Message has wrong length, expected {}, but have {}",
                len,
                message.len()
            );
            return None;
        }

        // There are no shard keys in the prepared statement.
        if placeholders.is_empty() {
            debug!("There are no placeholders in the prepared statement that matched the automatic sharding key");
            return Some(Vec::new());
        }

        let key_type = self.key_type();
        let mut keys = Vec::new();

        let _portal = message_cursor.read_string();
        let _name = message_cursor.read_string();

        // The parameters' formats, 1 for binary: none if all are text, one
        // if all are the same, or one for each. Postgres reads the counts as
        // unsigned, and a Bind whose counts don't match its bytes could hold
        // a key of any shard.
        let formats: Vec<i16> = (0..message_cursor.take_count().ok()?)
            .map(|_| message_cursor.take_i16())
            .collect::<Result<_, _>>()
            .ok()?;

        let num_parameters = message_cursor.take_count().ok()?;

        for i in 0..num_parameters {
            // Postgres counts placeholders starting at 1. A key's placeholder
            // is never above what an i16 holds.
            let is_key = i16::try_from(i + 1).is_ok_and(|p| placeholders.contains(&p));
            // -1 for NULL, which has no value.
            let Ok(len) = usize::try_from(message_cursor.take_i32().ok()?) else {
                if is_key {
                    debug!("Bind value of parameter {} is NULL", i + 1);
                    return None;
                }
                continue;
            };
            if len > message_cursor.remaining() {
                debug!("Parameter {} is longer than the message", i + 1);
                return None;
            }
            let value = message_cursor.copy_to_bytes(len);

            if !is_key {
                continue;
            }
            let format = match formats[..] {
                [format] => Some(format),
                _ => formats.get(i).copied(),
            };
            let declared = types.get(i).copied().unwrap_or(0);
            // A numeric written as a whole number is that integer exactly;
            // one with a fraction or an exponent Postgres may round.
            let whole = |value: &[u8]| {
                let digits = value.strip_prefix(b"-").or(value.strip_prefix(b"+"));
                let digits = digits.unwrap_or(value);
                !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
            };
            const NUMERIC: i32 = 1700;
            let numeric = declared == NUMERIC
                && key_type == KeyType::Int
                && format != Some(1)
                && whole(&value);
            if declared != 0 && !numeric && KeyType::of(&declared.to_string()) != Some(key_type) {
                debug!("Parameter {} is of another type than the key", i + 1);
                return None;
            }

            let Some(key) = key_type.parameter(&value, format == Some(1)) else {
                debug!("Bind value of parameter {} isn't a sharding key", i + 1);
                return None;
            };
            keys.push(key);
        }
        if keys.len() == 1 {
            debug!("Found one sharding key");
        }
        Some(keys)
    }

    /// Ask the plugins to verify an identity token the client set. With no
    /// plugin that verifies tokens, the token is kept as it is, without a tenant.
    /// Config validation allows one verifier per pool; should a pool have more,
    /// or a section its plugin hasn't parsed, the token is refused, unless the
    /// test-only `testing` verifier is on, which takes priority.
    ///
    /// A configured verifier runs like a plugin hook: under the pool's
    /// `plugin_hook_timeout` and `general.plugin_hook_concurrency`.
    ///
    /// An error is a refusal (28000), unless it has a SQLSTATE: the hook's
    /// `PH001` (timed out) or `PH002` (no slot).
    pub async fn verify_identity(&self, token: &IdentityToken) -> Result<VerifiedIdentity, String> {
        self.verify_identity_in(&crate::plugins::HOOK_SLOTS, token, Verifying::Set)
            .await
    }

    /// [`Self::verify_identity`], for the identity a client holds after a
    /// reload changed its verifier: a refusal is counted as the 0A000 that
    /// ends the session, not 28000.
    pub async fn verify_identity_again(
        &self,
        token: &IdentityToken,
    ) -> Result<VerifiedIdentity, String> {
        self.verify_identity_in(&crate::plugins::HOOK_SLOTS, token, Verifying::Again)
            .await
    }

    /// [`Self::verify_identity`], with a configured verifier holding one of
    /// `slots` while it runs.
    pub(crate) async fn verify_identity_in(
        &self,
        slots: &tokio::sync::Semaphore,
        token: &IdentityToken,
        verifying: Verifying,
    ) -> Result<VerifiedIdentity, String> {
        #[cfg(any(test, feature = "test-plugins"))]
        if let Some(testing) = self
            .pool_settings
            .plugins
            .as_ref()
            .and_then(|plugins| plugins.testing.as_ref())
        {
            if testing.enabled && testing.verify_identity {
                return counted(
                    "testing",
                    verifying,
                    crate::plugins::testing::verify_identity(token),
                );
            }
        }

        let mut verifier = None;
        for (name, section) in self.named_configured_sections() {
            match section {
                Section::On(plugin, config) if plugin.verifies_identity(config) => {
                    if verifier.replace((name, plugin, config)).is_some() {
                        return Err(MANY_VERIFIERS.into());
                    }
                }
                Section::On(..) | Section::Off => {}
                Section::NotLoaded => return Err(registry::NOT_LOADED.into()),
            }
        }

        match verifier {
            Some((name, plugin, config)) => {
                let verify = async { Ok(plugin.verify_identity(config, token).await) };
                let timeout = self.pool_settings.plugin_hook_timeout;
                let verified = match crate::plugins::run_hook_with(slots, timeout, verify).await {
                    // A refusal: the client gets the message with 28000, so
                    // it can't pick a SQLSTATE of its own, or hold the token.
                    Ok(verified) => verified.map_err(|message| {
                        let (_, message) = crate::messages::sqlstate_of(&message);
                        // With no NUL left, client.rs can't read a SQLSTATE
                        // out of it, however many the plugin nested.
                        let refusal = message.replace('\0', " ");
                        // The whole token is looked for too, as a plugin's may
                        // have other characters; before and after, so a NUL
                        // can't hide it.
                        if might_quote_token(&refusal)
                            || message.contains(token.as_str())
                            || refusal.contains(token.as_str())
                        {
                            REDACTED_REFUSAL.to_string()
                        } else {
                            refusal
                        }
                    }),
                    // Timed out or no hook slot: the hook's SQLSTATE (PH001,
                    // PH002), not a refusal's 28000.
                    Err(error) => Err(error.to_string()),
                };
                counted(name, verifying, verified)
            }
            None => Ok(VerifiedIdentity::default()),
        }
    }

    /// Identifies what verifies identity tokens on the pool, as
    /// [`Self::verify_identity`] finds it, with its section: 0 if nothing
    /// does. A client's identity verified with another is verified again
    /// before its next statement (see `Identity::recheck`).
    pub fn verifier_key(&self) -> u64 {
        use std::hash::{Hash, Hasher};

        let plugins = match self.pool_settings.plugins.as_ref() {
            Some(plugins) => plugins,
            None => return 0,
        };
        #[cfg(any(test, feature = "test-plugins"))]
        let testing = plugins
            .testing
            .as_ref()
            .is_some_and(|testing| testing.enabled && testing.verify_identity);
        #[cfg(not(any(test, feature = "test-plugins")))]
        let testing = false;
        // A section no plugin parsed refuses every token.
        let sections: Vec<_> = plugins
            .configured
            .iter()
            .filter(|(name, section)| {
                match Section::resolve(self.registered_plugins.configured_plugin(name), section) {
                    Section::On(plugin, config) => plugin.verifies_identity(config),
                    Section::Off => false,
                    Section::NotLoaded => true,
                }
            })
            .collect();
        if !testing && sections.is_empty() {
            return 0;
        }

        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        testing.hash(&mut hasher);
        sections.hash(&mut hasher);
        hasher.finish() | 1
    }

    /// Run the plugins on a simple Query.
    pub async fn execute_plugins(&self, ast: &Vec<Statement>) -> Result<PluginOutput, Error> {
        Ok(self.execute_query_plugins(ast, None).await?.output)
    }

    /// Run the plugins on a simple Query, keeping the plan for its results.
    pub async fn execute_query_plugins(
        &self,
        ast: &Vec<Statement>,
        identity: Option<&Identity>,
    ) -> Result<PluginResult, Error> {
        self.execute_plugin_chain(ast, None, identity).await
    }

    /// Run the plugins on a Parse. `param_types` are the types the client declared.
    pub async fn execute_parse_plugins(
        &self,
        ast: &Vec<Statement>,
        param_types: &[i32],
        identity: Option<&Identity>,
    ) -> Result<PluginResult, Error> {
        self.execute_plugin_chain(ast, Some(param_types), identity)
            .await
    }

    /// Add your plugins here and execute them.
    ///
    /// Registered plugins run first, then `query_logger`, `intercept`,
    /// `table_access`, the newer built-ins, and the configured plugins the pool
    /// turns on. Every plugin sees the original statements. After them, the
    /// final rewrite is checked (`check_rewrite`), another plugin's as parsed
    /// again from its SQL: by `table_access`, so a rewrite cannot reach a
    /// blocked table, and by each configured plugin that checks rewrites, so
    /// another plugin's rewrite cannot reach what it covers.
    /// The first `Deny` or `Intercept` wins and stops the chain. At most one
    /// plugin may return `Overwrite` (or a statement plan); a second one denies the
    /// query, since the two can't be combined safely.
    ///
    /// `parse` holds the declared parameter types when this is a Parse.
    async fn execute_plugin_chain(
        &self,
        ast: &Vec<Statement>,
        parse: Option<&[i32]>,
        identity: Option<&Identity>,
    ) -> Result<PluginResult, Error> {
        let no_builtins = crate::config::Plugins::default();
        let plugins = match self.pool_settings.plugins {
            Some(ref plugins) => plugins,
            None if !self.registered_plugins.has_process_plugins() => {
                return Ok(PluginOutput::Allow.into())
            }
            None => &no_builtins,
        };

        // External plugins see every parsed statement before a legacy intercept
        // can answer it. They use the existing single-plan/single-rewrite rule.
        let mut merged = PluginResult::from(PluginOutput::Allow);
        let ctx = PluginContext {
            query_router: self,
            declared_param_types: parse.unwrap_or(&[]),
            identity,
        };
        let hook = match parse {
            Some(_) => Hook::Parse,
            None => Hook::Query,
        };
        self.note(NO_PLUGIN);
        for (name, plugin) in self.registered_plugins.plugins() {
            self.note(name);
            // An error stops the chain: `chain_failed` counts it.
            let result = match parse {
                Some(_) => plugin.on_parse(&ctx, ast).await?,
                None => plugin.on_query(&ctx, ast).await?,
            };
            if let Some(output) = Self::merge_from(name, hook, Ok(result), &mut merged) {
                return Ok(output.into());
            }
        }

        if let Some(ref query_logger) = plugins.query_logger {
            self.note("query_logger");
            let mut query_logger = QueryLogger {
                enabled: query_logger.enabled && !self.redact_queries(),
                user: &self.pool_settings.user.username,
                db: &self.pool_settings.db,
            };

            let _ = query_logger.run(self, ast).await;
        }

        if let Some(ref intercept) = plugins.intercept {
            self.note("intercept");
            let mut intercept = Intercept {
                enabled: intercept.enabled,
                config: intercept,
            };

            let result = intercept.run(self, ast).await;

            if let Ok(PluginOutput::Intercept(output)) = result {
                return Ok(PluginOutput::Intercept(output).into());
            }
        }

        if let Some(ref table_access) = plugins.table_access {
            self.note("table_access");
            let mut table_access = TableAccess {
                enabled: table_access.enabled,
                tables: &table_access.tables,
            };

            let result = table_access.run(self, ast).await;

            if let Ok(PluginOutput::Deny(error)) = result {
                return Ok(PluginOutput::Deny(error).into());
            }
        }

        // Newer plugins. Unlike the ones above, an error from these denies the query.
        #[cfg(any(test, feature = "test-plugins"))]
        if let Some(ref testing) = plugins.testing {
            self.note("testing");
            let mut testing = crate::plugins::testing::Testing {
                enabled: testing.enabled,
                config: testing,
            };

            let result = match parse {
                Some(_) => testing.on_parse(&ctx, ast).await,
                None => testing.on_query(&ctx, ast).await,
            };

            if let Some(output) = Self::merge_from("testing", hook, result, &mut merged) {
                return Ok(output.into());
            }
        }

        // Configured plugins the pool turns on, in registration order.
        // `rewriter` is the configured plugin whose rewrite the chain carries,
        // and whether its rewrite is checked as it built it.
        let mut rewriter = None;
        for (name, section) in self.named_configured_sections() {
            let result = match section {
                Section::Off => continue,
                Section::NotLoaded => Ok(PluginOutput::Deny(registry::not_loaded()).into()),
                Section::On(plugin, config) => {
                    self.note(name);
                    let result = plugin.run(config, &ctx, ast, parse.is_some()).await;
                    if let Ok(PluginResult {
                        output: PluginOutput::Overwrite(_),
                        ..
                    }) = &result
                    {
                        rewriter = Some((name, plugin.rewrite_checked_as_built(config)));
                    }
                    result
                }
            };

            if let Some(output) = Self::merge_from(name, hook, result, &mut merged) {
                return Ok(output.into());
            }
        }

        if merged.plan.as_ref().is_some_and(|plan| {
            plan.client_params
                .saturating_add(plan.appended_param_types.len())
                > crate::plugins::MAX_PARAMS
        }) {
            return Ok(merged);
        }

        if let PluginOutput::Overwrite(ref statements) = merged.output {
            let table_access = plugins.table_access.as_ref();
            if let Some(output) = self.check_rewrite(table_access, statements, rewriter).await {
                return Ok(output.into());
            }
        }

        Ok(merged)
    }

    /// Check the final rewrite after all plugins ran. Another plugin's rewrite
    /// is checked as the server will read it: its SQL, parsed again, since a
    /// plugin's statements can print as SQL that names other tables than they
    /// hold. It's parsed once, and only if a check below applies. `rewriter`
    /// is the configured plugin that rewrote, if one did, and whether its
    /// rewrite is checked as it built it. Returns the output that refuses the
    /// rewrite, if one does.
    async fn check_rewrite(
        &self,
        table_access: Option<&crate::config::TableAccess>,
        rewrite: &Vec<Statement>,
        rewriter: Option<(&'static str, bool)>,
    ) -> Option<PluginOutput> {
        // A configured plugin plans the client's statements, not another
        // plugin's rewrite of them, so each one on the pool that checks
        // rewrites gets to refuse it. Its own rewrite is the one it planned.
        let rewriter_name = rewriter.map(|(name, _)| name);
        let checkers = || {
            self.named_configured_sections()
                .filter_map(move |(name, section)| match section {
                    Section::On(plugin, config)
                        if Some(name) != rewriter_name && plugin.checks_rewrites(config) =>
                    {
                        Some((plugin, config))
                    }
                    _ => None,
                })
        };
        // table_access checks both sides of a rewrite: the original SQL in the
        // chain, so a query naming a blocked table can't be rewritten away from
        // it, and the final SQL here, so a rewrite can't reach a blocked table.
        let table_access = table_access.filter(|table_access| table_access.enabled);
        if table_access.is_none() && checkers().next().is_none() {
            return None;
        }

        // A rewrite checked as built is checked from the plugin's own
        // statements. Another plugin's rewrite is printed and parsed again;
        // what can't be parsed can't be checked, so that fails closed.
        let parsed;
        let sent: &Vec<Statement> = if matches!(rewriter, Some((_, true))) {
            rewrite
        } else {
            let reparsed = match crate::plugins::statements_to_sql(rewrite) {
                Ok(sql) => self.parse_rewrite(&sql),
                Err(_) => Err(Error::QueryRouterParserError("rewrite is not SQL".into())),
            };
            parsed = match reparsed {
                Ok(parsed) => parsed,
                Err(err) => {
                    // The parser's errors are fixed text, without the SQL.
                    debug!("refused a plugin's rewrite: {}", err);
                    return Some(PluginOutput::Deny(crate::messages::with_sqlstate(
                        crate::plugins::PLUGIN_FAILED,
                        "a plugin's rewrite can't be parsed",
                    )));
                }
            };
            &parsed
        };

        for (plugin, config) in checkers() {
            if let Err(error) = plugin.check_rewrite(config, sent) {
                return Some(PluginOutput::Deny(error));
            }
        }

        if let Some(table_access) = table_access {
            self.note("table_access");
            let mut table_access = TableAccess {
                enabled: true,
                tables: &table_access.tables,
            };

            // Anything but Allow refuses the rewrite.
            if !matches!(table_access.run(self, sent).await, Ok(PluginOutput::Allow)) {
                // The client didn't write the rewritten SQL, so the error doesn't
                // name the table the rewrite reached: it can be plugin-derived,
                // for example per tenant.
                return Some(PluginOutput::Deny(crate::messages::with_sqlstate(
                    crate::plugins::PLUGIN_DENIED,
                    "permission denied for rewritten statement",
                )));
            }
        }

        None
    }

    /// The plugin chain calls `plugin` next.
    fn note(&self, plugin: &'static str) {
        *self.running.lock() = plugin;
    }

    /// The plugin the plugin chain last called.
    pub(crate) fn running_plugin(&self) -> &'static str {
        *self.running.lock()
    }

    /// The message a client gets when the plugin chain on `hook` fails with
    /// `err`, the error a registered plugin returned or the chain's hook
    /// timeout (PH001) or slot (PH002), counted for the plugin it called last.
    pub(crate) fn chain_failed(&self, hook: Hook, err: &Error) -> String {
        let message = crate::messages::or_sqlstate(crate::plugins::PLUGIN_FAILED, &err.to_string());
        hook_errors::count(self.running_plugin(), hook, &message);
        message
    }

    /// [`Self::merge_plugin_result`] for `plugin`'s result: its plan is
    /// stamped with the plugin's name, and its error, which denies the
    /// statement (42501), counted.
    fn merge_from(
        plugin: &'static str,
        hook: Hook,
        mut result: Result<PluginResult, Error>,
        merged: &mut PluginResult,
    ) -> Option<PluginOutput> {
        match &mut result {
            Ok(PluginResult {
                plan: Some(plan), ..
            }) => plan.plugin = plugin,
            Ok(_) => {}
            Err(_) => hook_errors::count_code(plugin, hook, Some(crate::plugins::PLUGIN_DENIED)),
        }
        Self::merge_plugin_result(result, merged)
    }

    /// Fold one plugin's result into the chain. Returns `Some` if the chain
    /// should stop with that output.
    #[allow(dead_code)]
    fn merge_plugin_result(
        result: Result<PluginResult, Error>,
        merged: &mut PluginResult,
    ) -> Option<PluginOutput> {
        let result = match result {
            Ok(result) => result,
            Err(err) => return Some(PluginOutput::Deny(format!("plugin error: {}", err))),
        };

        // Every plugin sees the original AST. A plan from one plugin cannot
        // safely describe SQL rewritten by a different plugin.
        if (result.plan.is_some() && matches!(merged.output, PluginOutput::Overwrite(_)))
            || (matches!(result.output, PluginOutput::Overwrite(_)) && merged.plan.is_some())
        {
            return Some(PluginOutput::Deny(crate::messages::with_sqlstate(
                crate::plugins::PLUGIN_DENIED,
                "statement transformed by more than one plugin",
            )));
        }

        if result.plan.is_some() {
            if merged.plan.is_some() {
                error!("More than one plugin planned the same statement");
                return Some(PluginOutput::Deny(
                    "statement planned by more than one plugin".into(),
                ));
            }
            merged.plan = result.plan;
        }

        match result.output {
            PluginOutput::Allow => None,
            PluginOutput::Overwrite(statements) => {
                if let PluginOutput::Overwrite(_) = merged.output {
                    error!("More than one plugin rewrote the same query");
                    return Some(PluginOutput::Deny(
                        "query rewritten by more than one plugin".into(),
                    ));
                }
                merged.output = PluginOutput::Overwrite(statements);
                None
            }
            output => Some(output),
        }
    }

    /// Queries may hold values that must not be logged: with a configured
    /// plugin that says so, SQL text, literals and parse errors (which quote
    /// the query) stay out of the logs. So they do if a section isn't loaded.
    pub fn redact_queries(&self) -> bool {
        self.configured_sections().any(|section| match section {
            Section::On(plugin, config) => plugin.sensitive_queries(config),
            Section::Off => false,
            Section::NotLoaded => true,
        })
    }

    /// The text of the server's errors and notices is withheld from clients:
    /// a configured plugin that's on says so. So it is if a section isn't
    /// loaded.
    pub fn withholds_server_text(&self) -> bool {
        self.configured_sections().any(|section| match section {
            Section::On(plugin, config) => plugin.withholds_server_text(config),
            Section::Off => false,
            Section::NotLoaded => true,
        })
    }

    /// The pool's `[plugins.<name>]` sections: those of registered configured
    /// plugins in registration order, then any no plugin is registered for.
    /// It runs for every statement, so it doesn't allocate.
    fn configured_sections(&self) -> impl Iterator<Item = Section<'_>> + '_ {
        self.named_configured_sections().map(|(_, section)| section)
    }

    /// [`Self::configured_sections`], with each one's plugin name:
    /// `NO_PLUGIN` for those no plugin is registered for.
    fn named_configured_sections(&self) -> impl Iterator<Item = (&'static str, Section<'_>)> + '_ {
        let sections = self
            .pool_settings
            .plugins
            .as_ref()
            .map(|plugins| &plugins.configured)
            .filter(|sections| !sections.is_empty());
        let registered = sections.into_iter().flat_map(move |sections| {
            self.registered_plugins
                .configured_plugins()
                .filter_map(move |(name, plugin)| {
                    sections
                        .get(name)
                        .map(|section| (name, Section::resolve(Some(plugin), section)))
                })
        });
        let unregistered = sections
            .into_iter()
            .flatten()
            .filter(move |(name, _)| self.registered_plugins.configured_plugin(name).is_none())
            .map(|(_, section)| (NO_PLUGIN, Section::resolve(None, section)));
        registered.chain(unregistered)
    }

    /// Identifies the plugin configuration statements are planned with: 0 if
    /// no plugin that plans them is on. A statement planned with another
    /// generation must be planned again.
    pub fn plan_generation(&self) -> u64 {
        self.plan_generation
    }

    fn compute_plan_generation(&self) -> u64 {
        use std::hash::{Hash, Hasher};

        if !self.plugins_enabled() {
            return 0;
        }
        let sections: Vec<_> = match self.pool_settings.plugins {
            Some(ref plugins) => plugins
                .configured
                .iter()
                .filter(|(name, section)| {
                    !matches!(
                        Section::resolve(self.registered_plugins.configured_plugin(name), section),
                        Section::Off
                    )
                })
                .collect(),
            None => Vec::new(),
        };
        if sections.is_empty() {
            return 0;
        }

        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        sections.hash(&mut hasher);
        hasher.finish() | 1
    }

    /// Registered code runs independently of pool TOML and parser routing
    /// settings. Legacy plugins retain their configured parser requirement.
    pub fn plugins_enabled(&self) -> bool {
        self.registered_plugins.has_process_plugins()
            || (self.pool_settings.plugins.is_some() && self.pool_settings.query_parser_enabled)
    }

    /// Queries that can't be parsed must be rejected instead of forwarded,
    /// because a plugin needs to see every query.
    pub fn plugins_require_parse(&self) -> bool {
        self.registered_plugins.has_process_plugins()
            || (self.plugins_enabled() && self.pool_settings.plugins_require_parse)
    }

    /// External policy is opaque to the core, so no unparsed query can bypass
    /// it. Nor can one bypass a configured plugin that's on, unless it allows
    /// unparsed queries outside its gated tables. Legacy plugins, and those
    /// that allow them, retain their table-scoped compatibility exceptions.
    pub fn rejects_unparsed(&self, message: &BytesMut) -> bool {
        if self.registered_plugins.has_process_plugins() {
            return true;
        }
        // A section no plugin parsed can't say what it checks.
        if self.plugins_enabled()
            && self
                .configured_sections()
                .any(|section| matches!(section, Section::NotLoaded))
        {
            return true;
        }
        // How a statement runs on every shard is read from it.
        let every = self.refuses_every_unparsed() || self.scatters();
        if !every && !self.plugins_require_parse() {
            return false;
        }

        let mut cursor = Cursor::new(message);
        // A message too short to have a header can't be parsed.
        let Ok(code) = cursor.take_u8() else {
            return true;
        };
        if cursor.take_i32().is_err() {
            return true;
        }
        let code = code as char;

        if code == 'P' && cursor.read_string().is_err() {
            return true;
        }

        match cursor.read_string() {
            Ok(query) => {
                !TABLE_FREE_UNPARSED_REGEX.is_match(&query)
                    && (every || self.might_touch_gated(&query))
            }
            Err(_) => true,
        }
    }

    /// A configured plugin that's on sees every statement that reaches the
    /// server, unless it allows unparsed ones outside its gated tables (see
    /// `ConfiguredPlugin::allows_unparsed_outside_gated_tables`).
    fn refuses_every_unparsed(&self) -> bool {
        self.plugins_enabled()
            && self.configured_sections().any(|section| match section {
                Section::On(plugin, config) => !plugin.allows_unparsed_outside_gated_tables(config),
                Section::Off | Section::NotLoaded => false,
            })
    }

    /// A query the parser couldn't read might touch a table a plugin checks:
    /// its text has a name a plugin gates (a table's, or a function's that
    /// runs SQL given as text, which can build any name), or Unicode escapes
    /// (`U&"..."`), which can spell any name. A VACUUM without a table name
    /// processes every table, so any VACUUM might, as might a `DO` block or a
    /// function or procedure whose body is a string.
    fn might_touch_gated(&self, original: &str) -> bool {
        let query = original.to_ascii_lowercase();
        let gated = self.gated_tables();
        query.contains("u&")
            || (!gated.is_empty() && first_word(&query) == "vacuum")
            // Dollar-quote tags are case-sensitive, so the tokenizer reads the
            // text as written.
            || (!gated.is_empty() && runs_string_body(original))
            || gated
                .iter()
                .any(|table| query.contains(&table.to_ascii_lowercase()))
    }

    /// Names plugins gate: the tables they check statements on, and others an
    /// unparsed query mustn't mention (see `ConfiguredPlugin::gated_tables`).
    fn gated_tables(&self) -> Vec<&str> {
        let mut tables = Vec::new();
        if let Some(ref plugins) = self.pool_settings.plugins {
            if let Some(ref table_access) = plugins.table_access {
                if table_access.enabled {
                    tables.extend(table_access.tables.iter().map(String::as_str));
                }
            }
        }
        for section in self.configured_sections() {
            if let Section::On(plugin, config) = section {
                tables.extend(plugin.gated_tables(config));
            }
        }
        tables
    }

    /// The type of the pool's sharding keys.
    fn key_type(&self) -> KeyType {
        self.pool_settings.sharding_key_type
    }

    /// The shard a sharding key lives on.
    fn shard_of(&self, key: &Key) -> usize {
        self.pool_settings.shard_of(key)
    }

    /// The sharding key whose shard a statement that only reads was routed
    /// to, with a `bind`'s parameters: the `tenant`'s for a client on its
    /// tenant's shard, else the only one in the statement.
    pub fn read_key(
        &self,
        route: &Route,
        bind: Option<&BytesMut>,
        tenant: Option<&str>,
    ) -> Option<Key> {
        if !route.reads {
            return None;
        }
        let key = match self.tenant_shard {
            Some(_) => self.key_type().key(tenant?)?,
            None => {
                let bound = match bind {
                    Some(bind) => self.keys_of_bind(&route.placeholders, &route.types, bind)?,
                    None => Vec::new(),
                };
                let mut keys = route.keys.iter().chain(&bound);
                let key = keys.next()?;
                keys.all(|other| other == key).then(|| key.clone())?
            }
        };
        // Not if the client chose another shard than the key's.
        (Some(self.shard_of(&key)) == self.shard()).then_some(key)
    }

    /// Send the client's queries to the shard of its tenant, the tenant of
    /// the identity it set, if the pool shards by it. That needs no SQL read,
    /// and nothing else moves the client to another shard.
    pub fn pin(&mut self, tenant: Option<&str>) {
        self.tenant_shard = self.pool_settings.tenant_shard(tenant);
    }

    /// Whether a query's shard is read from the sharding key in it.
    pub fn infers_shard(&self) -> bool {
        self.pool_settings.automatic_sharding_key.is_some() && self.tenant_shard.is_none()
    }

    /// The role the client chose with SET SERVER ROLE, if it chose one.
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

    /// Go to a shard, as the client `chose` or a statement's sharding key
    /// said.
    pub fn set_shard(&mut self, shard: Option<usize>, chose: Chose) {
        self.active_shard = shard;
        self.chose = chose;
    }

    /// Go to the shard of a sharding key the client chose.
    fn choose(&mut self, key: Key) -> usize {
        let shard = self.shard_of(&key);
        self.set_shard(Some(shard), Chose::Key(key));
        shard
    }

    /// How the client chose the shard it's on.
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
mod sharding_tests;
#[cfg(test)]
mod tests;
