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
mod test {
    use super::*;
    use crate::config::PoolMode;
    use crate::messages::simple_query;
    use crate::sharding::{Sharder, ShardingFunction};
    use bytes::BufMut;
    use serial_test::serial;

    #[test]
    fn test_might_quote_token() {
        let twenty = "aZ09-_".repeat(4)[..20].to_string();
        assert!(might_quote_token(&twenty));
        assert!(might_quote_token(&format!("bad token: {}.", twenty)));
        assert!(!might_quote_token(&twenty[..19]));
        // Other characters end a run.
        for separator in [".", "+", "/", "=", " ", "\0", "é"] {
            let split = format!("{}{}{}", &twenty[..10], separator, &twenty[10..]);
            assert!(!might_quote_token(&split), "{:?}", split);
        }
    }

    #[test]
    fn test_defaults() {
        QueryRouter::setup();
        let qr = QueryRouter::new();

        assert_eq!(qr.role(), None);
    }

    #[test]
    fn test_split_cte_queries() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.query_parser_read_write_splitting = true;
        qr.pool_settings.query_parser_enabled = true;

        let query = simple_query(
            "WITH t AS (
                SELECT id FROM users WHERE name ILIKE '%ja%'
            )
            UPDATE user_languages
               SET settings = '{}'
              FROM t WHERE t.id = user_id;",
        );
        let ast = qr.parse(&query).unwrap();
        assert!(qr.infer(&ast).is_ok());
        assert_eq!(qr.role(), Some(Role::Primary));
    }

    #[test]
    fn test_data_modifying_bodies_and_ctes_go_to_primary() {
        QueryRouter::setup();
        let role_of = |sql: &str| {
            let mut qr = QueryRouter::new();
            qr.pool_settings.query_parser_read_write_splitting = true;
            qr.pool_settings.primary_reads_enabled = false;
            assert!(qr.infer(&qr.parse(&simple_query(sql)).unwrap()).is_ok());
            qr.role()
        };

        for sql in [
            // The parser reads these as a query whose body is the DELETE or
            // MERGE.
            "WITH x AS (SELECT 1) DELETE FROM data WHERE id = 5",
            "WITH x AS (SELECT 1) MERGE INTO data USING a ON data.id = a.id \
             WHEN MATCHED THEN DELETE",
            // A SELECT over a CTE that writes.
            "WITH x AS (DELETE FROM data WHERE id = 5 RETURNING *) SELECT * FROM x",
            "WITH x AS (UPDATE data SET v = 1 RETURNING *) SELECT * FROM x",
            "WITH x AS (INSERT INTO data VALUES (1) RETURNING *) SELECT * FROM x",
            "WITH r AS (SELECT 1), x AS (DELETE FROM data RETURNING *) SELECT * FROM r",
            "WITH x AS (WITH y AS (DELETE FROM data RETURNING *) SELECT * FROM y) \
             SELECT * FROM x",
            "SELECT 1 UNION ALL (WITH x AS (DELETE FROM data RETURNING *) SELECT 1)",
            // A read after one of these, or after a locking read, in the same
            // message stays on the primary.
            "WITH x AS (SELECT 1) DELETE FROM data WHERE id = 5; SELECT 1",
            "WITH x AS (SELECT 1) MERGE INTO data USING a ON data.id = a.id \
             WHEN MATCHED THEN DELETE; SELECT 1",
            "WITH x AS (DELETE FROM data RETURNING *) SELECT * FROM x; SELECT 1",
            "SELECT * FROM data FOR UPDATE; SELECT 1",
            // SELECT INTO creates a table.
            "SELECT 1 INTO t",
            "SELECT * INTO TEMP t FROM data",
            "WITH x AS (SELECT 1) SELECT * INTO t FROM x",
            "SELECT 1 INTO t UNION ALL SELECT 2",
        ] {
            assert_eq!(role_of(sql), Some(Role::Primary), "{}", sql);
        }

        for sql in [
            "SELECT 1; SELECT 1",
            "WITH x AS (SELECT * FROM data) SELECT * FROM x",
            "WITH x AS (WITH y AS (SELECT 1) SELECT * FROM y) SELECT * FROM x",
            "SELECT 1 UNION ALL (WITH x AS (SELECT 1) SELECT * FROM x)",
        ] {
            assert_eq!(role_of(sql), Some(Role::Replica), "{}", sql);
        }
    }

    #[test]
    fn test_infer_replica() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.query_parser_read_write_splitting = true;
        assert!(qr
            .try_execute_command(&simple_query("SET SERVER ROLE TO 'auto'"))
            .is_some());
        assert!(qr.query_parser_enabled());

        assert!(qr
            .try_execute_command(&simple_query("SET PRIMARY READS TO off"))
            .is_some());

        let queries = vec![
            simple_query("SELECT * FROM items WHERE id = 5"),
            simple_query(
                "SELECT id, name, value FROM items INNER JOIN prices ON item.id = prices.item_id",
            ),
            simple_query("WITH t AS (SELECT * FROM items) SELECT * FROM t"),
        ];

        for query in queries {
            // It's a recognized query
            assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());
            assert_eq!(qr.role(), Some(Role::Replica));
        }
    }

    /// A router that only splits reads from writes.
    fn splitting() -> QueryRouter {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&PoolSettings {
            query_parser_enabled: true,
            query_parser_read_write_splitting: true,
            primary_reads_enabled: false,
            ..Default::default()
        });
        qr
    }

    #[test]
    fn test_a_query_is_routed_by_its_shape_as_by_its_statements() {
        for (query, role) in [
            ("SELECT * FROM items WHERE id = 5", Role::Replica),
            ("SELECT 1; SELECT 2", Role::Replica),
            (
                "WITH t AS (SELECT * FROM items) SELECT * FROM t",
                Role::Replica,
            ),
            ("SELECT * FROM items WHERE id = 5 FOR UPDATE", Role::Primary),
            ("SELECT * INTO copy FROM items", Role::Primary),
            (
                "WITH t AS (DELETE FROM items RETURNING *) SELECT * FROM t",
                Role::Primary,
            ),
            ("SELECT 1; UPDATE items SET name = 'pumpkin'", Role::Primary),
            ("INSERT INTO items (id) VALUES (5)", Role::Primary),
            ("EXPLAIN SELECT 1", Role::Primary),
            ("SET statement_timeout = 5", Role::Primary),
        ] {
            let mut inferred = splitting();
            let ast = inferred.parse(&simple_query(query)).unwrap();
            assert!(inferred.infer(&ast).is_ok());
            assert_eq!(inferred.role(), Some(role), "{}", query);

            // A shape that's new, then one that's known, in either protocol.
            let mut qr = splitting();
            for message in [
                simple_query(query),
                simple_query(query),
                parse_message("", query, &[]),
            ] {
                qr.set_default_role();
                assert!(qr.route_by_shape(&message), "{}", query);
                assert_eq!(qr.role(), Some(role), "{}", query);
            }
        }

        // The primary takes reads too: any server will do.
        let mut qr = splitting();
        qr.pool_settings.primary_reads_enabled = true;
        for _ in 0..2 {
            qr.active_role = Some(Role::Primary);
            assert!(qr.route_by_shape(&simple_query("SELECT 1")));
            assert_eq!(qr.role(), None);
        }
    }

    #[test]
    fn test_queries_that_differ_in_values_share_a_route() {
        let mut qr = splitting();
        assert!(qr.route_by_shape(&simple_query("SELECT * FROM items WHERE id = 5")));
        assert_eq!(qr.role(), Some(Role::Replica));

        // Were the shape a write's, the next query isn't read to learn better.
        let shape = sql::fingerprint("SELECT * FROM items WHERE id = 5").unwrap();
        qr.pool_settings.routes.0.insert(shape, Some(true));
        assert!(qr.route_by_shape(&simple_query("select * from items where id = 6")));
        assert_eq!(qr.role(), Some(Role::Primary));

        // The pool's other clients share its routes, another pool's don't.
        let mut same_pool = QueryRouter::new();
        same_pool.update_pool_settings(qr.pool_settings());
        for (mut qr, role) in [(same_pool, Role::Primary), (splitting(), Role::Replica)] {
            assert!(qr.route_by_shape(&simple_query("SELECT * FROM items WHERE id = 7")));
            assert_eq!(qr.role(), Some(role));
        }
    }

    #[test]
    fn test_statements_the_client_reads_are_not_routed_by_shape() {
        let mut qr = splitting();
        for query in [
            "BEGIN",
            "COMMIT",
            "ROLLBACK TO SAVEPOINT a",
            "SELECT 1; COMMIT",
            "DO $$ BEGIN DELETE FROM items; END $$",
            "SELEKT 1",
            "",
        ] {
            // New or known.
            for _ in 0..2 {
                assert!(!qr.route_by_shape(&simple_query(query)), "{}", query);
                assert!(
                    !qr.route_by_shape(&parse_message("", query, &[])),
                    "{}",
                    query
                );
            }
        }

        // Nor is a query too long for the parser, whatever its shape.
        qr.pool_settings.query_parser_max_length = Some(64);
        assert!(qr.route_by_shape(&simple_query("SELECT 'short'")));
        let long = format!("SELECT '{}'", "long".repeat(16));
        assert!(!qr.route_by_shape(&simple_query(&long)));
    }

    #[test]
    fn test_statements_something_else_reads_are_not_routed_by_shape() {
        use crate::config::Plugins;
        use crate::sql_observer::SqlObserver;

        let settings: [fn(&mut PoolSettings); 6] = [
            |settings| settings.query_parser_enabled = false,
            |settings| settings.query_parser_read_write_splitting = false,
            |settings| settings.plugins = Some(Plugins::default()),
            |settings| settings.automatic_sharding_key = Some("items.id".into()),
            |settings| settings.db_activity_based_routing = true,
            |settings| {
                let id = crate::pool::PoolIdentifier::new("db", "user");
                settings.sql_observer = SqlObserver::new(true, &[], None, &id)
            },
        ];
        for set in settings {
            let mut qr = splitting();
            set(&mut qr.pool_settings);
            assert!(!qr.route_by_shape(&simple_query("SELECT 1")));
            assert_eq!(qr.pool_settings.routes.0.iter().count(), 0);
        }
    }

    #[test]
    fn test_infer_primary() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.query_parser_read_write_splitting = true;

        let queries = vec![
            simple_query("UPDATE items SET name = 'pumpkin' WHERE id = 5"),
            simple_query("INSERT INTO items (id, name) VALUES (5, 'pumpkin')"),
            simple_query("DELETE FROM items WHERE id = 5"),
            simple_query("BEGIN"), // Transaction start
        ];

        for query in queries {
            // It's a recognized query
            assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());
            assert_eq!(qr.role(), Some(Role::Primary));
        }
    }

    #[test]
    fn test_select_for_update() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.query_parser_read_write_splitting = true;

        let queries_in_primary_role = vec![
            simple_query("BEGIN"), // Transaction start
            simple_query("SELECT * FROM items WHERE id = 5 FOR UPDATE"),
            simple_query("UPDATE items SET name = 'pumpkin' WHERE id = 5"),
        ];

        for query in queries_in_primary_role {
            assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());
            assert_eq!(qr.role(), Some(Role::Primary));
        }

        // query without lock do not change role
        let query = simple_query("SELECT * FROM items WHERE id = 5");
        assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());
        assert_eq!(qr.role(), None);
    }

    #[test]
    fn test_infer_primary_reads_enabled() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        let query = simple_query("SELECT * FROM items WHERE id = 5");
        assert!(qr
            .try_execute_command(&simple_query("SET PRIMARY READS TO on"))
            .is_some());

        assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());
        assert_eq!(qr.role(), None);
    }

    #[test]
    fn test_infer_parse_prepared() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.query_parser_read_write_splitting = true;

        qr.try_execute_command(&simple_query("SET SERVER ROLE TO 'auto'"));
        assert!(qr
            .try_execute_command(&simple_query("SET PRIMARY READS TO off"))
            .is_some());

        let prepared_stmt = BytesMut::from(
            &b"WITH t AS (SELECT * FROM items WHERE name = $1) SELECT * FROM t WHERE id = $2\0"[..],
        );
        let mut res = BytesMut::from(&b"P"[..]);
        res.put_i32(prepared_stmt.len() as i32 + 4 + 1 + 2);
        res.put_u8(0);
        res.put(prepared_stmt);
        res.put_i16(0);

        assert!(qr.infer(&qr.parse(&res).unwrap()).is_ok());
        assert_eq!(qr.role(), Some(Role::Replica));
    }

    #[test]
    fn test_regex_set() {
        QueryRouter::setup();

        let tests = [
            // Upper case
            "SET SHARDING KEY TO '1'",
            "SET SHARD TO '1'",
            "SHOW SHARD",
            "SET SERVER ROLE TO 'replica'",
            "SET SERVER ROLE TO 'primary'",
            "SET SERVER ROLE TO 'any'",
            "SET SERVER ROLE TO 'auto'",
            "SHOW SERVER ROLE",
            "SET PRIMARY READS TO 'on'",
            "SET PRIMARY READS TO 'off'",
            "SET PRIMARY READS TO 'default'",
            "SHOW PRIMARY READS",
            // Lower case
            "set sharding key to '1'",
            "set shard to '1'",
            "show shard",
            "set server role to 'replica'",
            "set server role to 'primary'",
            "set server role to 'any'",
            "set server role to 'auto'",
            "show server role",
            "set primary reads to 'on'",
            "set primary reads to 'OFF'",
            "set primary reads to 'deFaUlt'",
            // No quotes
            "SET SHARDING KEY TO 11235",
            "SET SHARD TO 15",
            "SET PRIMARY READS TO off",
            // Spaces and semicolon
            "  SET SHARDING KEY TO 11235  ; ",
            "  SET SHARD TO 15;   ",
            "  SET SHARDING KEY TO 11235  ;",
            " SET SERVER ROLE TO 'primary';   ",
            "    SET SERVER ROLE TO 'primary'  ; ",
            "  SET SERVER ROLE TO 'primary'  ;",
            "  SET PRIMARY READS TO 'off'    ;",
        ];

        // Which regexes it'll match to in the list
        let matches = [
            0, 1, 2, 3, 3, 3, 3, 4, 5, 5, 5, 6, 0, 1, 2, 3, 3, 3, 3, 4, 5, 5, 5, 0, 1, 5, 0, 1, 0,
            3, 3, 3, 5,
        ];

        let list = CUSTOM_SQL_REGEX_LIST.get().unwrap();
        let set = CUSTOM_SQL_REGEX_SET.get().unwrap();

        for (i, test) in tests.iter().enumerate() {
            if !list[matches[i]].is_match(test) {
                println!("{} does not match {}", test, list[matches[i]]);
                panic!();
            }
            assert_eq!(set.matches(test).into_iter().count(), 1);
        }

        let bad = [
            "SELECT * FROM table",
            "SELECT * FROM table WHERE value = 'set sharding key to 5'", // Don't capture things in the middle of the query
        ];

        for query in &bad {
            assert_eq!(set.matches(query).into_iter().count(), 0);
        }
    }

    #[test]
    fn test_try_execute_command() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();

        // SetShardingKey
        let query = simple_query("SET SHARDING KEY TO 13");
        assert_eq!(
            qr.try_execute_command(&query),
            Some((Command::SetShardingKey, String::from("0")))
        );
        assert_eq!(qr.shard().unwrap(), 0);

        // SetShard
        let query = simple_query("SET SHARD TO '1'");
        assert_eq!(
            qr.try_execute_command(&query),
            Some((Command::SetShard, String::from("1")))
        );
        assert_eq!(qr.shard().unwrap(), 1);

        // ShowShard
        let query = simple_query("SHOW SHARD");
        assert_eq!(
            qr.try_execute_command(&query),
            Some((Command::ShowShard, String::from("1")))
        );

        // SetServerRole
        let roles = ["primary", "replica", "any", "auto", "primary"];
        let verify_roles = [
            Some(Role::Primary),
            Some(Role::Replica),
            None,
            None,
            Some(Role::Primary),
        ];
        let query_parser_enabled = [false, false, false, true, false];

        for (idx, role) in roles.iter().enumerate() {
            let query = simple_query(&format!("SET SERVER ROLE TO '{}'", role));
            assert_eq!(
                qr.try_execute_command(&query),
                Some((Command::SetServerRole, String::from(*role)))
            );
            assert_eq!(qr.role(), verify_roles[idx],);
            assert_eq!(qr.query_parser_enabled(), query_parser_enabled[idx],);

            // ShowServerRole
            let query = simple_query("SHOW SERVER ROLE");
            assert_eq!(
                qr.try_execute_command(&query),
                Some((Command::ShowServerRole, String::from(*role)))
            );
        }

        let primary_reads = ["on", "off", "default"];
        let primary_reads_enabled = ["on", "off", "on"];

        for (idx, primary_reads) in primary_reads.iter().enumerate() {
            assert_eq!(
                qr.try_execute_command(&simple_query(&format!(
                    "SET PRIMARY READS TO {}",
                    primary_reads
                ))),
                Some((Command::SetPrimaryReads, String::from(*primary_reads)))
            );
            assert_eq!(
                qr.try_execute_command(&simple_query("SHOW PRIMARY READS")),
                Some((
                    Command::ShowPrimaryReads,
                    String::from(primary_reads_enabled[idx])
                ))
            );
        }
    }

    #[test]
    fn test_enable_query_parser() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.query_parser_read_write_splitting = true;

        let query = simple_query("SET SERVER ROLE TO 'auto'");
        assert!(qr
            .try_execute_command(&simple_query("SET PRIMARY READS TO off"))
            .is_some());

        assert!(qr.try_execute_command(&query).is_some());
        assert!(qr.query_parser_enabled());
        assert_eq!(qr.role(), None);

        let query = simple_query("INSERT INTO test_table VALUES (1)");
        assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());
        assert_eq!(qr.role(), Some(Role::Primary));

        let query = simple_query("SELECT * FROM test_table");
        assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());
        assert_eq!(qr.role(), Some(Role::Replica));

        assert!(qr.query_parser_enabled());
        let query = simple_query("SET SERVER ROLE TO 'default'");
        assert!(qr.try_execute_command(&query).is_some());
        assert!(!qr.query_parser_enabled());
    }

    #[test]
    fn test_query_parser() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.query_parser_read_write_splitting = true;

        let query = simple_query("SELECT req_tab_0.*  FROM validation req_tab_0  WHERE  array['http://www.w3.org/ns/shacl#ValidationResult'] && req_tab_0.type::text[] AND ( (  (req_tab_0.focusnode = 'DataSource_Credilogic_DataSourceAddress_144959227') )  )");
        assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());

        let query = simple_query("WITH EmployeeSalaries AS (SELECT Department, Salary FROM Employees) SELECT Department, AVG(Salary) AS AverageSalary FROM EmployeeSalaries GROUP BY Department;");
        assert!(qr.infer(&qr.parse(&query).unwrap()).is_ok());
    }

    #[test]
    fn test_update_from_pool_settings() {
        QueryRouter::setup();

        let pool_settings = PoolSettings {
            pool_mode: PoolMode::Transaction,
            load_balancing_mode: crate::config::LoadBalancingMode::Random,
            checkout_failure_limit: None,
            shards: 2,
            user: crate::config::User::default(),
            default_role: Some(Role::Replica),
            query_parser_enabled: true,
            query_parser_max_length: None,
            query_parser_read_write_splitting: true,
            primary_reads_enabled: false,
            sharding_function: ShardingFunction::PgBigintHash,
            automatic_sharding_key: Some(String::from("test.id")),
            healthcheck_delay: PoolSettings::default().healthcheck_delay,
            healthcheck_timeout: PoolSettings::default().healthcheck_timeout,
            ban_time: PoolSettings::default().ban_time,
            sharding_key_regex: None,
            shard_id_regex: None,
            default_shard: crate::config::DefaultShard::Shard(0),
            regex_search_limit: 1000,
            auth_query: None,
            auth_query_password: None,
            auth_query_user: None,
            db: "test".to_string(),
            db_activity_based_routing: PoolSettings::default().db_activity_based_routing,
            db_activity_init_delay: PoolSettings::default().db_activity_init_delay,
            db_activity_ttl: PoolSettings::default().db_activity_ttl,
            table_mutation_cache_ms_ttl: PoolSettings::default().table_mutation_cache_ms_ttl,
            plugins: None,
            ..Default::default()
        };
        let mut qr = QueryRouter::new();
        assert_eq!(qr.active_role, None);
        assert_eq!(qr.active_shard, None);
        assert_eq!(qr.query_parser_enabled, None);
        assert_eq!(qr.primary_reads_enabled, None);

        // Internal state must not be changed due to this, only defaults
        qr.update_pool_settings(&pool_settings);

        assert_eq!(qr.active_role, None);
        assert_eq!(qr.active_shard, None);
        assert!(qr.query_parser_enabled());
        assert!(!qr.primary_reads_enabled());

        let q1 = simple_query("SET SERVER ROLE TO 'primary'");
        assert!(qr.try_execute_command(&q1).is_some());
        assert_eq!(qr.active_role.unwrap(), Role::Primary);

        let q2 = simple_query("SET SERVER ROLE TO 'default'");
        assert!(qr.try_execute_command(&q2).is_some());
        assert_eq!(qr.active_role.unwrap(), pool_settings.default_role);
    }

    #[test]
    fn test_parse_multiple_queries() {
        QueryRouter::setup();

        let mut qr = QueryRouter::new();
        assert!(qr
            .infer(&qr.parse(&simple_query("BEGIN; SELECT 1; COMMIT;")).unwrap())
            .is_ok());
        assert_eq!(qr.role(), Role::Primary);

        assert!(qr
            .infer(&qr.parse(&simple_query("SELECT 1; SELECT 2;")).unwrap())
            .is_ok());
        assert_eq!(qr.role(), Role::Replica);

        assert!(qr
            .infer(
                &qr.parse(&simple_query(
                    "SELECT 123; INSERT INTO t VALUES (5); SELECT 1;"
                ))
                .unwrap()
            )
            .is_ok());
        assert_eq!(qr.role(), Role::Primary);
    }

    #[test]
    fn test_regex_shard_parsing() {
        QueryRouter::setup();

        let pool_settings = PoolSettings {
            pool_mode: PoolMode::Transaction,
            load_balancing_mode: crate::config::LoadBalancingMode::Random,
            checkout_failure_limit: Some(10),
            shards: 5,
            user: crate::config::User::default(),
            default_role: Some(Role::Replica),
            query_parser_enabled: true,
            query_parser_max_length: None,
            query_parser_read_write_splitting: true,
            primary_reads_enabled: false,
            sharding_function: ShardingFunction::PgBigintHash,
            automatic_sharding_key: None,
            healthcheck_delay: PoolSettings::default().healthcheck_delay,
            healthcheck_timeout: PoolSettings::default().healthcheck_timeout,
            ban_time: PoolSettings::default().ban_time,
            sharding_key_regex: Some(Regex::new(r"/\* sharding_key: (\d+) \*/").unwrap()),
            shard_id_regex: Some(Regex::new(r"/\* shard_id: (\d+) \*/").unwrap()),
            default_shard: crate::config::DefaultShard::Shard(0),
            regex_search_limit: 1000,
            auth_query: None,
            auth_query_password: None,
            auth_query_user: None,
            db: "test".to_string(),
            db_activity_based_routing: PoolSettings::default().db_activity_based_routing,
            db_activity_init_delay: PoolSettings::default().db_activity_init_delay,
            db_activity_ttl: PoolSettings::default().db_activity_ttl,
            table_mutation_cache_ms_ttl: PoolSettings::default().table_mutation_cache_ms_ttl,
            plugins: None,
            ..Default::default()
        };

        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&pool_settings);

        // Shard should start out unset
        assert_eq!(qr.active_shard, None);

        // Don't panic when short query eg. ; is sent
        let q0 = simple_query(";");
        assert!(qr.try_execute_command(&q0).is_none());
        assert_eq!(qr.active_shard, None);

        // Make sure setting it works
        let q1 = simple_query("/* shard_id: 1 */ select 1 from foo;");
        assert!(qr.try_execute_command(&q1).is_none());
        assert_eq!(qr.active_shard, Some(1));

        // And make sure changing it works
        let q2 = simple_query("/* shard_id: 0 */ select 1 from foo;");
        assert!(qr.try_execute_command(&q2).is_none());
        assert_eq!(qr.active_shard, Some(0));

        // Validate setting by shard with expected shard copied from sharding.rs tests
        let q2 = simple_query("/* sharding_key: 6 */ select 1 from foo;");
        assert!(qr.try_execute_command(&q2).is_none());
        assert_eq!(qr.active_shard, Some(2));
    }

    #[test]
    fn test_automatic_sharding_key() {
        QueryRouter::setup();

        let mut qr = QueryRouter::new();
        qr.pool_settings.automatic_sharding_key = Some("data.id".to_string());
        qr.pool_settings.shards = 3;
        qr.pool_settings.query_parser_read_write_splitting = true;

        assert!(qr
            .infer(
                &qr.parse(&simple_query("SELECT * FROM data WHERE id = 5"))
                    .unwrap(),
            )
            .is_ok());
        assert_eq!(qr.shard().unwrap(), 2);

        assert!(qr
            .infer(
                &qr.parse(&simple_query(
                    "SELECT one, two, three FROM public.data WHERE id = 6"
                ))
                .unwrap()
            )
            .is_ok());
        assert_eq!(qr.shard().unwrap(), 0);

        assert!(qr
            .infer(
                &qr.parse(&simple_query(
                    "SELECT * FROM data
            INNER JOIN t2 ON data.id = 5
            AND t2.data_id = data.id
        WHERE data.id = 5"
                ))
                .unwrap()
            )
            .is_ok());
        assert_eq!(qr.shard().unwrap(), 2);

        // Shard did not move because we couldn't determine the sharding key since it could be ambiguous
        // in the query.
        assert!(qr
            .infer(
                &qr.parse(&simple_query(
                    "SELECT * FROM t2 INNER JOIN data ON id = 6 AND data.id = t2.data_id"
                ))
                .unwrap()
            )
            .is_ok());
        assert_eq!(qr.shard().unwrap(), 2);

        assert!(qr
            .infer(
                &qr.parse(&simple_query(
                    r#"SELECT * FROM "public"."data" WHERE "id" = 6"#
                ))
                .unwrap()
            )
            .is_ok());
        assert_eq!(qr.shard().unwrap(), 0);

        assert!(qr
            .infer(
                &qr.parse(&simple_query(
                    r#"SELECT * FROM "public"."data" WHERE "data"."id" = 5"#
                ))
                .unwrap()
            )
            .is_ok());
        assert_eq!(qr.shard().unwrap(), 2);

        // Super unique sharding key
        qr.pool_settings.automatic_sharding_key = Some("*.unique_enough_column_name".to_string());
        assert!(qr
            .infer(
                &qr.parse(&simple_query(
                    "SELECT * FROM table_x WHERE unique_enough_column_name = 6"
                ))
                .unwrap()
            )
            .is_ok());
        assert_eq!(qr.shard().unwrap(), 0);

        assert!(qr
            .infer(
                &qr.parse(&simple_query("SELECT * FROM table_y WHERE another_key = 5"))
                    .unwrap()
            )
            .is_ok());
        assert_eq!(qr.shard().unwrap(), 0);
    }

    #[test]
    fn test_automatic_sharding_key_in_join_on() {
        QueryRouter::setup();

        let mut qr = QueryRouter::new();
        qr.pool_settings.automatic_sharding_key = Some("data.id".to_string());
        qr.pool_settings.shards = 3;
        qr.pool_settings.query_parser_read_write_splitting = true;

        let mut shard_of = |sql: &str| {
            assert!(qr.infer(&qr.parse(&simple_query(sql)).unwrap()).is_ok());
            qr.shard()
        };

        // The key is only in ON. Each query moves to a different shard than
        // the previous one, so a join whose ON isn't read keeps the previous
        // shard.
        assert_eq!(shard_of("SELECT * FROM data WHERE id = 6"), Some(0));
        assert_eq!(
            shard_of("SELECT * FROM data JOIN t2 ON data.id = 5 AND t2.data_id = data.id"),
            Some(2)
        );
        assert_eq!(shard_of("SELECT * FROM data WHERE id = 6"), Some(0));
        assert_eq!(
            shard_of("SELECT * FROM data INNER JOIN t2 ON data.id = 5 AND t2.data_id = data.id"),
            Some(2)
        );
        assert_eq!(
            shard_of("SELECT * FROM t2 JOIN data ON data.id = 6 AND t2.data_id = data.id"),
            Some(0)
        );

        // An outer join's ON doesn't filter the rows of both tables, so it
        // still doesn't choose a shard.
        assert_eq!(
            shard_of("SELECT * FROM data LEFT JOIN t2 ON data.id = 5 AND t2.data_id = data.id"),
            Some(0)
        );

        // Nor does the ON of an inner join choose one, where an outer join
        // fills that join's side with NULLs.
        for (sql, shard) in [
            (
                "SELECT * FROM t1 LEFT JOIN (data JOIN t2 ON data.id = 5) ON true",
                0,
            ),
            (
                "SELECT * FROM data JOIN t2 ON data.id = 5 RIGHT JOIN t1 ON true",
                0,
            ),
            (
                "SELECT * FROM data JOIN t2 ON data.id = 5 FULL JOIN t1 ON true",
                0,
            ),
            (
                "SELECT * FROM data JOIN t2 ON data.id = 5 LEFT JOIN t1 ON true",
                2,
            ),
            (
                "SELECT * FROM t1 RIGHT JOIN (data JOIN t2 ON data.id = 6) ON true",
                0,
            ),
        ] {
            assert_eq!(shard_of(sql), Some(shard), "{}", sql);
        }
    }

    fn auto_shard_wrapper(qry: &str, should_succeed: bool) -> Option<usize> {
        let mut qr = QueryRouter::new();
        qr.pool_settings.automatic_sharding_key = Some("*.w_id".to_string());
        qr.pool_settings.shards = 3;
        qr.pool_settings.query_parser_read_write_splitting = true;
        assert_eq!(qr.shard(), None);
        let infer_res = qr.infer(&qr.parse(&simple_query(qry)).unwrap());
        assert_eq!(infer_res.is_ok(), should_succeed);
        qr.shard()
    }

    fn auto_shard(qry: &str) -> Option<usize> {
        auto_shard_wrapper(qry, true)
    }

    fn auto_shard_fails(qry: &str) -> Option<usize> {
        auto_shard_wrapper(qry, false)
    }

    #[test]
    fn test_automatic_sharding_insert_update_delete() {
        QueryRouter::setup();

        assert_eq!(
            auto_shard_fails(
                "UPDATE ORDERS SET w_id = 3 WHERE O_ID = 3 AND O_D_ID = 3 AND W_ID = 5"
            ),
            None
        );

        // In SET, `w_id.x` is a field of the column w_id.
        assert_eq!(
            auto_shard_fails(
                "UPDATE ORDERS o SET W_ID.x = 3 WHERE o.O_ID = 3 AND o.O_D_ID = 3 AND o.W_ID = 5"
            ),
            None
        );

        assert_eq!(
            auto_shard(
                "UPDATE ORDERS o SET O_CARRIER_ID = 3 WHERE o.O_ID = 3 AND o.O_D_ID = 3 AND o.W_ID = 5"
            ),
            Some(2)
        );
    }

    #[test]
    fn test_automatic_sharding_key_tpcc() {
        QueryRouter::setup();

        assert_eq!(auto_shard("SELECT * FROM my_tbl WHERE w_id = 5"), Some(2));
        assert_eq!(
            auto_shard("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ"),
            None
        );
        assert_eq!(auto_shard("COMMIT"), None);
        assert_eq!(auto_shard("ROLLBACK"), None);

        assert_eq!(auto_shard("SELECT NO_O_ID FROM NEW_ORDER WHERE NO_D_ID = 7 AND W_ID = 5 AND NO_O_ID > 3 LIMIT 3"), Some(2));
        assert_eq!(auto_shard("SELECT NO_O_ID FROM NEW_ORDER no WHERE no.NO_D_ID = 7 AND no.W_ID = 5 AND no.NO_O_ID > 3 LIMIT 3"), Some(2));

        assert_eq!(
            auto_shard("DELETE FROM NEW_ORDER WHERE NO_D_ID = 7 AND W_ID = 5 AND NO_O_ID = 3"),
            Some(2)
        );

        assert_eq!(
            auto_shard("SELECT O_C_ID FROM ORDERS WHERE O_ID = 3 AND O_D_ID = 3 AND W_ID = 5"),
            Some(2)
        );
        assert_eq!(
            auto_shard(
                "UPDATE ORDERS SET O_CARRIER_ID = 3 WHERE O_ID = 3 AND O_D_ID = 3 AND W_ID = 5"
            ),
            Some(2)
        );

        assert_eq!(
            auto_shard("UPDATE ORDER_LINE SET OL_DELIVERY_D = 3 WHERE OL_O_ID = 3 AND OL_D_ID = 3 AND W_ID = 5"),
            Some(2)
        );

        assert_eq!(
            auto_shard("SELECT SUM(OL_AMOUNT) FROM ORDER_LINE WHERE OL_O_ID = 3 AND OL_D_ID = 3 AND W_ID = 5"),
            Some(2)
        );

        assert_eq!(
            auto_shard("UPDATE CUSTOMER SET C_BALANCE = C_BALANCE + 3 WHERE C_ID = 3 AND C_D_ID = 3 AND W_ID = 5"),
            Some(2)
        );

        assert_eq!(
            auto_shard("SELECT W_TAX FROM WAREHOUSE WHERE W_ID = 5"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT D_TAX, D_NEXT_O_ID FROM DISTRICT WHERE D_ID = 3 AND W_ID = 5"),
            Some(2)
        );
        assert_eq!(
            auto_shard("UPDATE DISTRICT SET D_NEXT_O_ID = 3 WHERE D_ID = 3 AND W_ID = 5"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT C_DISCOUNT, C_LAST, C_CREDIT FROM CUSTOMER WHERE W_ID = 5 AND C_D_ID = 3 AND C_ID = 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard("INSERT INTO ORDERS (O_ID, O_D_ID, W_ID, O_C_ID, O_ENTRY_D, O_CARRIER_ID, O_OL_CNT, O_ALL_LOCAL) VALUES (3, 3, 5, 3, 3, 3, 3, 3)"),
            Some(2)
        );
        assert_eq!(
            auto_shard("INSERT INTO NEW_ORDER (NO_O_ID, NO_D_ID, W_ID) VALUES (3, 3, 5)"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT I_PRICE, I_NAME, I_DATA FROM ITEM WHERE I_ID = 3"),
            None
        );
        assert_eq!(
            auto_shard("SELECT S_QUANTITY, S_DATA, S_YTD, S_ORDER_CNT, S_REMOTE_CNT, S_DIST_03 FROM STOCK WHERE S_I_ID = 3 AND W_ID = 5"),
            Some(2)
        );
        assert_eq!(
            auto_shard("UPDATE STOCK SET S_QUANTITY = 3, S_YTD = 3, S_ORDER_CNT = 3, S_REMOTE_CNT = 3 WHERE S_I_ID = 3 AND W_ID = 5"),
            Some(2)
        );
        assert_eq!(
            auto_shard("INSERT INTO ORDER_LINE (OL_O_ID, OL_D_ID, W_ID, OL_NUMBER, OL_I_ID, OL_SUPPLY_W_ID, OL_DELIVERY_D, OL_QUANTITY, OL_AMOUNT, OL_DIST_INFO) VALUES (3, 3, 5, 3, 3, 3, 3, 3, 3, 3)"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT C_ID, C_FIRST, C_MIDDLE, C_LAST, C_BALANCE FROM CUSTOMER WHERE W_ID = 5 AND C_D_ID = 3 AND C_ID = 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT C_ID, C_FIRST, C_MIDDLE, C_LAST, C_BALANCE FROM CUSTOMER WHERE W_ID = 5 AND C_D_ID = 3 AND C_LAST = '3' ORDER BY C_FIRST"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT O_ID, O_CARRIER_ID, O_ENTRY_D FROM ORDERS WHERE W_ID = 5 AND O_D_ID = 3 AND O_C_ID = 3 ORDER BY O_ID DESC LIMIT 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT OL_SUPPLY_W_ID, OL_I_ID, OL_QUANTITY, OL_AMOUNT, OL_DELIVERY_D FROM ORDER_LINE WHERE W_ID = 5 AND OL_D_ID = 3 AND OL_O_ID = 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT W_NAME, W_STREET_1, W_STREET_2, W_CITY, W_STATE, W_ZIP FROM WAREHOUSE WHERE W_ID = 5"),
            Some(2)
        );
        assert_eq!(
            auto_shard("UPDATE WAREHOUSE SET W_YTD = W_YTD + 3 WHERE W_ID = 5"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT D_NAME, D_STREET_1, D_STREET_2, D_CITY, D_STATE, D_ZIP FROM DISTRICT WHERE W_ID = 5 AND D_ID = 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard("UPDATE DISTRICT SET D_YTD = D_YTD + 3 WHERE W_ID  = 5 AND D_ID = 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT C_ID, C_FIRST, C_MIDDLE, C_LAST, C_STREET_1, C_STREET_2, C_CITY, C_STATE, C_ZIP, C_PHONE, C_SINCE, C_CREDIT, C_CREDIT_LIM, C_DISCOUNT, C_BALANCE, C_YTD_PAYMENT, C_PAYMENT_CNT, C_DATA FROM CUSTOMER WHERE W_ID = 5 AND C_D_ID = 3 AND C_ID = 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard("SELECT C_ID, C_FIRST, C_MIDDLE, C_LAST, C_STREET_1, C_STREET_2, C_CITY, C_STATE, C_ZIP, C_PHONE, C_SINCE, C_CREDIT, C_CREDIT_LIM, C_DISCOUNT, C_BALANCE, C_YTD_PAYMENT, C_PAYMENT_CNT, C_DATA FROM CUSTOMER WHERE W_ID = 5 AND C_D_ID = 3 AND C_LAST = '3' ORDER BY C_FIRST"),
            Some(2)
        );
        assert_eq!(
            auto_shard("UPDATE CUSTOMER SET C_BALANCE = 3, C_YTD_PAYMENT = 3, C_PAYMENT_CNT = 3, C_DATA = 3 WHERE W_ID = 5 AND C_D_ID = 3 AND C_ID = 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard("UPDATE CUSTOMER SET C_BALANCE = 3, C_YTD_PAYMENT = 3, C_PAYMENT_CNT = 3 WHERE W_ID = 5 AND C_D_ID = 3 AND C_ID = 3"),
            Some(2)
        );

        assert_eq!(auto_shard("INSERT INTO HISTORY (H_C_ID, H_C_D_ID, H_C_W_ID, H_D_ID, W_ID, H_DATE, H_AMOUNT, H_DATA) VALUES (3, 3, 5, 3, 5, 3, 3, 3)"), Some(2));
        assert_eq!(
            auto_shard("SELECT D_NEXT_O_ID FROM DISTRICT WHERE W_ID = 5 AND D_ID = 3"),
            Some(2)
        );
        assert_eq!(
            auto_shard(
                "SELECT COUNT(DISTINCT(OL_I_ID)) FROM ORDER_LINE, STOCK
                 WHERE ORDER_LINE.W_ID = 5
                 AND OL_D_ID = 3
                 AND OL_O_ID < 3
                 AND OL_O_ID >= 3
                 AND STOCK.W_ID = 5
                 AND S_I_ID = OL_I_ID
                 AND S_QUANTITY < 3"
            ),
            Some(2)
        );

        // This is a distributed query and contains two shards
        assert_eq!(
            auto_shard(
                "SELECT COUNT(DISTINCT(OL_I_ID)) FROM ORDER_LINE, STOCK
                 WHERE ORDER_LINE.W_ID = 5
                 AND OL_D_ID = 3
                 AND OL_O_ID < 3
                 AND OL_O_ID >= 3
                 AND STOCK.W_ID = 7
                 AND S_I_ID = OL_I_ID
                 AND S_QUANTITY < 3"
            ),
            None
        );
    }

    #[test]
    fn test_prepared_statements() {
        let stmt = "SELECT * FROM data WHERE id = $1";

        let mut bind = BytesMut::from(&b"B"[..]);

        let mut payload = BytesMut::from(&b"\0\0"[..]);
        payload.put_i16(0);
        payload.put_i16(1);
        payload.put_i32(1);
        payload.put(&b"5"[..]);
        payload.put_i16(0);

        bind.put_i32(payload.len() as i32 + 4);
        bind.put(payload);

        let mut qr = QueryRouter::new();
        qr.pool_settings.automatic_sharding_key = Some("data.id".to_string());
        qr.pool_settings.shards = 3;
        qr.pool_settings.query_parser_read_write_splitting = true;

        let route = qr.route_of(&qr.parse(&simple_query(stmt)).unwrap());
        assert_eq!(route.placeholders, [1]);

        assert_eq!(qr.bind(&route, &bind, false), None);
        assert_eq!(qr.shard().unwrap(), 2);
        // The client stays with the server it holds.
        qr.set_shard(Some(0), Chose::Nothing);
        assert_eq!(qr.bind(&route, &bind, true), None);
        assert_eq!(qr.shard().unwrap(), 0);
    }

    /// A router of a pool with 3 shards and tables sharded by an `id` of
    /// type `key`.
    fn sharded_by(key: KeyType) -> QueryRouter {
        let mut qr = splitting();
        qr.pool_settings.automatic_sharding_key = Some("data.id".to_string());
        qr.pool_settings.shards = 3;
        qr.pool_settings.sharding_key_type = key;
        qr
    }

    /// The shard a query is sent to.
    fn shard_for(qr: &mut QueryRouter, sql: &str) -> Option<usize> {
        qr.set_shard(None, Chose::Nothing);
        qr.infer(&qr.parse(&simple_query(sql)).unwrap()).unwrap();
        qr.shard()
    }

    /// The shard a Bind of a statement goes to.
    fn shard_bound(qr: &mut QueryRouter, sql: &str, bind: &BytesMut) -> Option<usize> {
        qr.set_shard(None, Chose::Nothing);
        let route = qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
        qr.bind(&route, bind, false);
        qr.shard()
    }

    /// The shard of a key on 3 shards.
    fn shard_of(key: Key) -> Option<usize> {
        Sharder::new(3, ShardingFunction::PgBigintHash).shard(&key)
    }

    /// A Bind message with these parameters: whether each is in the binary
    /// format, and its value, None for NULL.
    fn bind_message(parameters: &[(bool, Option<&[u8]>)]) -> BytesMut {
        let mut payload = BytesMut::from(&b"\0\0"[..]);
        payload.put_i16(parameters.len() as i16);
        for (binary, _) in parameters {
            payload.put_i16(*binary as i16);
        }
        payload.put_i16(parameters.len() as i16);
        for (_, value) in parameters {
            match value {
                Some(value) => {
                    payload.put_i32(value.len() as i32);
                    payload.put(*value);
                }
                None => payload.put_i32(-1),
            }
        }
        payload.put_i16(0);

        let mut bind = BytesMut::from(&b"B"[..]);
        bind.put_i32(payload.len() as i32 + 4);
        bind.put(payload);
        bind
    }

    const ID: &str = "123e4567-e89b-12d3-a456-426614174000";

    #[test]
    fn test_a_sharding_key_is_read_as_its_type() {
        let id = shard_of(Key::Uuid(ID.parse().unwrap()));
        let acme = shard_of(Key::Text("acme".into()));
        let text = shard_of(Key::Text("5".into()));
        let number = shard_of(Key::Int(5));
        let big = shard_of(Key::Int(5000000000));
        assert_ne!(text, number);

        for (key_type, value, shard) in [
            (KeyType::Uuid, format!("'{ID}'"), id),
            (KeyType::Uuid, "'acme'".into(), None),
            (KeyType::Uuid, "5".into(), None),
            (KeyType::Text, "'acme'".into(), acme),
            (KeyType::Text, "'5'".into(), text),
            (KeyType::Int, "'5'".into(), number),
            (KeyType::Int, "5".into(), number),
            (KeyType::Int, "5000000000".into(), big),
            (KeyType::Int, "5.5".into(), None),
            (KeyType::Int, "'acme'".into(), None),
        ] {
            let mut qr = sharded_by(key_type);
            let sql = format!("SELECT * FROM data WHERE id = {value}");
            assert_eq!(shard_for(&mut qr, &sql), shard, "{key_type:?} {sql}");
        }
    }

    #[test]
    fn test_a_bound_sharding_key_is_read_as_its_type() {
        let id: uuid::Uuid = ID.parse().unwrap();
        let (id, uuid) = (&id.as_bytes()[..], shard_of(Key::Uuid(id)));
        let text = shard_of(Key::Text("né".into()));
        let five = shard_of(Key::Int(5));

        for (key_type, binary, value, shard) in [
            (KeyType::Uuid, true, id, uuid),
            (KeyType::Uuid, false, ID.as_bytes(), uuid),
            (KeyType::Uuid, true, b"short", None),
            (KeyType::Text, true, "né".as_bytes(), text),
            (KeyType::Text, false, "né".as_bytes(), text),
            (KeyType::Text, false, b"\xff", None),
            (KeyType::Int, true, &5i16.to_be_bytes(), five),
            (KeyType::Int, true, &5i32.to_be_bytes(), five),
            (KeyType::Int, true, &5i64.to_be_bytes(), five),
            (KeyType::Int, true, b"555", None),
            (KeyType::Int, false, b"5", five),
            (KeyType::Int, false, b"acme", None),
        ] {
            // The key comes after a NULL and a value in the other format.
            let mut qr = sharded_by(key_type);
            let sql = "SELECT * FROM data WHERE a = $1 AND b = $2 AND id = $3";
            assert_eq!(shard_for(&mut qr, sql), None);
            let bind = bind_message(&[
                (false, None),
                (!binary, Some(b"another value")),
                (binary, Some(value)),
            ]);

            let bound = shard_bound(&mut qr, sql, &bind);
            assert_eq!(bound, shard, "{key_type:?} {binary} {value:?}");
        }

        // The key is NULL, or its length is past the end of the message:
        // the message ends with the length, the value "5" and two more bytes.
        let mut cut = bind_message(&[(false, Some(b"5"))]);
        let length = cut.len() - 7;
        cut[length..length + 4].copy_from_slice(&100i32.to_be_bytes());

        for bind in [bind_message(&[(false, None)]), cut] {
            let mut qr = sharded_by(KeyType::Text);
            let sql = "SELECT * FROM data WHERE id = $1";
            assert_eq!(shard_bound(&mut qr, sql, &bind), None);
        }
    }

    #[test]
    fn test_set_sharding_key_of_the_keys_type() {
        let new_york = shard_of(Key::Text("New York".into()));
        let mut qr = sharded_by(KeyType::Text);
        assert_eq!(
            qr.try_execute_command(&simple_query("SET SHARDING KEY TO 'New York';")),
            Some((Command::SetShardingKey, new_york.unwrap().to_string()))
        );
        assert_eq!(qr.shard(), new_york);

        // The same in a comment.
        let mut qr = sharded_by(KeyType::Text);
        qr.pool_settings.sharding_key_regex =
            Some(Regex::new(r"/\* sharding_key: (.+?) \*/").unwrap());
        let query = simple_query("/* sharding_key: New York */ SELECT 1");
        assert_eq!(qr.try_execute_command(&query), None);
        assert_eq!(qr.shard(), new_york);

        // What isn't a key is the server's to refuse.
        let mut qr = sharded_by(KeyType::Int);
        for query in [
            "SET SHARDING KEY TO 'New York'",
            "/* sharding_key: New York */ SELECT 1",
        ] {
            assert_eq!(qr.try_execute_command(&simple_query(query)), None);
            assert_eq!(qr.shard(), None);
        }
    }

    #[test]
    fn test_a_tenant_pins_its_shard() {
        let acme = shard_of(Key::Text("acme".into()));
        let other = (0..3).find(|shard| Some(*shard) != acme).unwrap();
        let elsewhere = ["a", "b", "c", "d", "e", "f"]
            .into_iter()
            .find(|key| shard_of(Key::Text(key.to_string())) != acme)
            .unwrap();
        let query = format!("SELECT * FROM data WHERE id = '{elsewhere}'");

        // Only a pool that shards by tenant pins.
        let mut qr = sharded_by(KeyType::Text);
        qr.pin(Some("acme"));
        assert_eq!(qr.shard(), None);
        assert_ne!(shard_for(&mut qr, &query), acme);

        // Pinned, no query moves the client, and none is read for a shard.
        qr.pool_settings.shard_by_tenant = true;
        qr.pin(Some("acme"));
        assert_eq!(qr.shard(), acme);
        assert_eq!(shard_for(&mut qr, &query), acme);
        let bind = bind_message(&[(false, Some(elsewhere.as_bytes()))]);
        let bound = shard_bound(&mut qr, "SELECT * FROM data WHERE id = $1", &bind);
        assert_eq!(bound, acme);
        qr.try_execute_command(&simple_query(&format!("SET SHARD TO '{other}'")));
        assert_eq!(qr.shard(), acme);

        // Without the tenant, the client is where it put itself.
        qr.pin(None);
        assert_eq!(qr.shard(), Some(other));

        // A tenant that isn't a sharding key pins nothing.
        let mut qr = sharded_by(KeyType::Int);
        qr.pool_settings.shard_by_tenant = true;
        qr.pin(Some("acme"));
        assert_eq!(qr.shard(), None);
        qr.pin(Some("5"));
        assert_eq!(qr.shard(), shard_of(Key::Int(5)));
    }

    #[cfg(feature = "wasm")]
    #[test]
    fn test_a_key_its_sharding_function_does_not_place_goes_nowhere() {
        #[derive(serde::Deserialize)]
        struct Pool {
            sharding_function: ShardingFunction,
        }
        let source = crate::wasm::test_source("router");
        let pool: Pool = toml::from_str(&format!("[sharding_function.wasm]\n{source}")).unwrap();
        assert_eq!(pool.sharding_function.to_string(), "wasm");

        let mut qr = sharded_by(KeyType::Text);
        qr.pool_settings.sharding_function = pool.sharding_function;
        qr.pool_settings.shard_by_tenant = true;
        qr.pool_settings.sharding_key_regex =
            Some(Regex::new(r"/\* sharding_key: (.+?) \*/").unwrap());
        let written = |key: &str| format!("SELECT * FROM data WHERE id = '{key}'");
        let bound = |key: &str| bind_message(&[(false, Some(key.as_bytes()))]);

        // The module puts a key on the shard of its length.
        assert_eq!(shard_for(&mut qr, &written("abcd")), Some(1));

        // It has no shard for these: none, one the pool doesn't have, and
        // no answer. Nothing runs nowhere, so no statement of them does.
        for key in ["nowhere", "far", "loop"] {
            assert_eq!(shard_for(&mut qr, &written(key)), Some(NOWHERE), "{key}");
            let bind = shard_bound(&mut qr, "SELECT * FROM data WHERE id = $1", &bound(key));
            assert_eq!(bind, Some(NOWHERE), "{key}");

            let set = simple_query(&format!("SET SHARDING KEY TO '{key}'"));
            qr.try_execute_command(&set);
            assert_eq!(qr.shard(), Some(NOWHERE), "{key}");
            let comment = simple_query(&format!("/* sharding_key: {key} */ SELECT 1"));
            qr.set_shard(None, Chose::Nothing);
            qr.try_execute_command(&comment);
            assert_eq!(qr.shard(), Some(NOWHERE), "{key}");

            qr.pin(Some(key));
            assert_eq!(qr.shard(), Some(NOWHERE), "{key}");
            assert_eq!(shard_for(&mut qr, &written("abcd")), Some(NOWHERE));
            qr.pin(None);

            let copied = qr.shard_of_text(key.as_bytes());
            assert_eq!(copied, Some(NOWHERE), "{key}");
        }

        // Nor one that has a key with a shard too: written, or bound.
        for both in [
            "SELECT * FROM data WHERE id = 'abcd' OR id = 'nowhere'",
            "DELETE FROM data WHERE id = 'nowhere' OR id = 'abcd'",
            "UPDATE data SET value = 'x' WHERE id = 'abcd' OR id = 'nowhere'",
        ] {
            assert_eq!(shard_for(&mut qr, both), Some(NOWHERE), "{both}");
        }
        for both in [["abcd", "nowhere"], ["nowhere", "abcd"]] {
            let both = both.map(&written).join("; ");
            qr.set_shard(None, Chose::Nothing);
            qr.infer(&qr.parse(&simple_query(&both)).unwrap())
                .unwrap_err();
            assert_eq!(qr.shard(), Some(NOWHERE), "{both}");
        }
        for (written, key) in [("abcd", "nowhere"), ("nowhere", "abcd")] {
            let sql = format!("SELECT * FROM data WHERE id = '{written}' OR id = $1");
            let bind = shard_bound(&mut qr, &sql, &bound(key));
            assert_eq!(bind, Some(NOWHERE), "{sql}");
        }
        let both = "INSERT INTO data (id) VALUES ('abcd'), ('nowhere')";
        let Statement::InsertStmt(insert) = &qr.parse(&simple_query(both)).unwrap()[0] else {
            panic!("an INSERT");
        };
        let shards = qr.split(insert, None).unwrap();
        assert_eq!(shards.into_keys().collect::<Vec<_>>(), [1, NOWHERE]);
    }

    #[test]
    fn test_a_key_finds_its_shard_again_when_the_pools_shards_change() {
        let function = ShardingFunction::PgBigintHash;
        let among = |shards, key: i64| Sharder::new(shards, function.clone()).shard(&Key::Int(key));
        let key = (1..).find(|key| among(2, *key) != among(3, *key)).unwrap();
        // A router of a pool with 2 shards, and the pool with 3.
        let mut qr = sharded_by(KeyType::Int);
        qr.pool_settings.sharding_key_regex =
            Some(Regex::new(r"/\* sharding_key: (\d+) \*/").unwrap());
        let moved = qr.pool_settings.clone();
        let mut pool = moved.clone();
        pool.shards = 2;
        let before = |qr: &mut QueryRouter| {
            qr.update_pool_settings(&pool);
            qr.set_shard(None, Chose::Nothing);
        };

        // A key written in a statement, at each Bind of it.
        before(&mut qr);
        let written = format!("SELECT * FROM data WHERE id = {key}");
        let route = qr.route_of(&qr.parse(&simple_query(&written)).unwrap());
        let bind = bind_message(&[]);
        qr.bind(&route, &bind, false);
        assert_eq!(qr.shard(), among(2, key));
        qr.update_pool_settings(&moved);
        qr.bind(&route, &bind, false);
        assert_eq!(qr.shard(), among(3, key));

        // A key the client chose, as the client that restores its choice
        // after a SET SHARD to no shard does.
        for sql in [
            format!("SET SHARDING KEY TO '{key}'"),
            format!("/* sharding_key: {key} */ SELECT 1"),
        ] {
            before(&mut qr);
            qr.try_execute_command(&simple_query(&sql));
            assert_eq!(qr.shard(), among(2, key), "{sql}");
            let chosen = (qr.shard(), qr.chose_shard());
            qr.try_execute_command(&simple_query("SET SHARD TO '9'"));
            qr.set_shard(chosen.0, chosen.1);
            qr.update_pool_settings(&moved);
            assert_eq!(qr.shard(), among(3, key), "{sql}");
        }

        // A number the client chose, or a statement's key left, stays.
        before(&mut qr);
        let number = among(2, key).unwrap();
        qr.try_execute_command(&simple_query(&format!("SET SHARD TO '{number}'")));
        qr.update_pool_settings(&moved);
        assert_eq!(qr.shard(), Some(number));
        before(&mut qr);
        assert_eq!(shard_for(&mut qr, &written), among(2, key));
        qr.update_pool_settings(&moved);
        assert_eq!(qr.shard(), among(2, key));
    }

    #[test]
    fn test_read_key_is_the_one_key_of_a_read_on_its_shard() {
        let mut qr = sharded_by(KeyType::Int);
        // The key a query routed by itself is read by, with a Bind's.
        let mut read_key = |sql: &str, bind: Option<&BytesMut>| {
            qr.set_shard(None, Chose::Nothing);
            let ast = qr.parse(&simple_query(sql)).unwrap();
            let _ = qr.infer(&ast);
            let route = qr.route_of(&ast);
            if let Some(bind) = bind {
                qr.bind(&route, bind, false);
            }
            qr.read_key(&route, bind, None)
        };
        let five = Some(Key::Int(5));
        let near = (6..).find(|key| shard_of(Key::Int(*key)) == shard_of(Key::Int(5)));
        let near = near.unwrap().to_string();

        assert_eq!(read_key("SELECT * FROM data WHERE id = 5", None), five);
        let twice = "SELECT 1 FROM data WHERE id = 5; SELECT 2 FROM data WHERE id = 5";
        assert_eq!(read_key(twice, None), five);

        // Not a write, a lock, or no statement of the client's tables.
        for sql in [
            "INSERT INTO data (id) VALUES (5)",
            "UPDATE data SET value = 1 WHERE id = 5",
            "DELETE FROM data WHERE id = 5",
            "SELECT * FROM data WHERE id = 5 FOR UPDATE",
            "WITH old AS (DELETE FROM data WHERE id = 5 RETURNING id) SELECT * FROM old",
            "SELECT * FROM data WHERE id = 5; DELETE FROM data WHERE id = 5",
            "BEGIN",
            "SET search_path TO public",
        ] {
            assert_eq!(read_key(sql, None), None, "{sql}");
        }

        // Not without a key, nor with two: their new shards may differ.
        assert_eq!(read_key("SELECT * FROM data", None), None);
        let two = format!("SELECT * FROM data WHERE id IN (5, {near})");
        assert_eq!(read_key(&two, None), None);

        // A Bind's key counts as one written in the statement does.
        let bound = bind_message(&[(false, Some(b"5"))]);
        let other = bind_message(&[(false, Some(near.as_bytes()))]);
        let null = bind_message(&[(false, None)]);
        let keyed = "SELECT * FROM data WHERE id = $1";
        assert_eq!(read_key(keyed, Some(&bound)), five);
        assert_eq!(read_key(keyed, Some(&null)), None);
        assert_eq!(
            read_key("DELETE FROM data WHERE id = $1", Some(&bound)),
            None
        );
        let either = "SELECT * FROM data WHERE id = 5 OR id = $1";
        assert_eq!(read_key(either, Some(&bound)), five);
        assert_eq!(read_key(either, Some(&other)), None);

        // Not where the client chose another shard than the key's.
        let route = qr.route_of(&qr.parse(&simple_query(keyed)).unwrap());
        let elsewhere = (0..3).find(|shard| Some(*shard) != shard_of(Key::Int(5)));
        qr.set_shard(elsewhere, Chose::Nothing);
        assert_eq!(qr.read_key(&route, Some(&bound), None), None);

        // On its tenant's shard, a client reads by its tenant.
        qr.pool_settings.shard_by_tenant = true;
        qr.pin(Some("7"));
        assert_eq!(
            qr.read_key(&route, Some(&bound), Some("7")),
            Some(Key::Int(7))
        );
        assert_eq!(qr.read_key(&route, Some(&bound), None), None);
        let write = qr.route_of(&qr.parse(&simple_query("DELETE FROM data")).unwrap());
        assert_eq!(qr.read_key(&write, None, Some("7")), None);
    }

    /// A router of a pool whose default is every shard: `data` is sharded by
    /// `id`, and `countries` isn't sharded.
    fn scattering() -> QueryRouter {
        let mut qr = sharded_by(KeyType::Int);
        qr.pool_settings.default_shard = DefaultShard::All;
        qr.pool_settings.two_phase_commit = true;
        let tables = [("public.data", true), ("public.countries", false)];
        let sharded = tables.map(|(table, sharded)| (table.to_string(), sharded));
        let schema = crate::schema::Schema {
            loaded: true,
            sharded: sharded.into(),
            ..Default::default()
        };
        qr.pool_settings.schema.store(Arc::new(schema));
        qr
    }

    #[test]
    fn test_copy_to_stdout_with_key_routes_to_key_shard() {
        let mut qr = scattering();
        let sql = "COPY (SELECT * FROM data WHERE id = 7) TO STDOUT";
        assert_eq!(scatter_of(&mut qr, sql), None);
        assert_eq!(qr.shard(), Some(qr.shard_of(&Key::Int(7))));
        assert!(scatter_of(&mut qr, "COPY (SELECT * FROM data) TO STDOUT")
            .unwrap()
            .is_err());
    }

    #[test]
    fn test_unloaded_schema_refuses_all_and_keyed_statements() {
        let mut qr = sharded_by(KeyType::Int);
        qr.pool_settings.default_shard = DefaultShard::All;
        for sql in [
            "SELECT * FROM data",
            "SELECT * FROM data WHERE id = 1",
            "INSERT INTO countries VALUES ('fr')",
        ] {
            let err = scatter_of(&mut qr, sql).unwrap().unwrap_err();
            assert!(err.contains("schema isn't loaded"), "{sql}: {err}");
        }
    }

    #[test]
    fn pgcats_decisions_are_guarded_where_a_pool_may_have_them() {
        let decisions = Some(Err("pgcat_decisions is pgcat's own table"));
        let administration = [
            "DROP OWNED BY sharding_user",
            "REASSIGN OWNED BY sharding_user TO postgres",
            "GRANT SELECT ON ALL TABLES IN SCHEMA public TO PUBLIC",
            "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM sharding_user",
            "DROP SCHEMA public CASCADE",
            "ALTER SCHEMA public RENAME TO old",
        ];
        let without_2pc = |shards| {
            let mut qr = scattering();
            qr.pool_settings.two_phase_commit = false;
            qr.pool_settings.shards = shards;
            qr
        };

        // A shard of its own, without two-phase commit, has no decisions.
        let mut qr = splitting();
        qr.pool_settings.shards = 1;
        for sql in administration {
            assert_eq!(scatter_of(&mut qr, sql), None, "{sql}");
        }
        let mut qr = without_2pc(1);
        for sql in administration.iter().chain(&["DROP TABLE pgcat_decisions"]) {
            assert_eq!(scatter_of(&mut qr, sql), None, "{sql}");
        }

        // With it; with shards another pool's two-phase commits may use;
        // or with decisions left on the shard by an earlier one.
        let left = without_2pc(1);
        left.pool_settings
            .schema
            .store(Arc::new(crate::schema::Schema {
                loaded: true,
                sharded: [("public.data".to_string(), true)].into(),
                decisions: true,
                ..Default::default()
            }));
        for mut qr in [scattering(), without_2pc(3), left] {
            for sql in administration.iter().chain(&["DROP TABLE pgcat_decisions"]) {
                assert_eq!(scatter_of(&mut qr, sql), decisions, "{sql}");
            }
        }
    }

    /// How a query runs on every shard, if it has to.
    fn scatter_of(qr: &mut QueryRouter, sql: &str) -> Option<Result<Plan, &'static str>> {
        let ast = qr.parse(&simple_query(sql)).unwrap();
        let _ = qr.infer(&ast);
        qr.every_shard(&qr.route_of(&ast))
    }

    #[test]
    fn test_a_statement_without_a_shard_is_for_every_shard() {
        let append = Some(Ok(Plan::Append {
            limit: scatter::Count::Rows(u64::MAX),
        }));
        let mut qr = scattering();
        assert_eq!(scatter_of(&mut qr, "SELECT * FROM data"), append);
        // A side of an OR without a key has rows on any shard.
        let either = "SELECT * FROM data WHERE id = 5 OR value = 3";
        assert_eq!(scatter_of(&mut qr, either), append);
        // What didn't parse can't say how it runs on every shard.
        assert!(qr.rejects_unparsed(&simple_query("SELEKT * FROM data")));

        // One shard has a key's rows, and any shard all of an unsharded table.
        for sql in [
            "SELECT * FROM data WHERE id = 5",
            "SELECT * FROM countries",
            "UPDATE data SET value = 1 WHERE id = 5",
            "SELECT 1",
            "BEGIN",
        ] {
            assert_eq!(scatter_of(&mut qr, sql), None, "{sql}");
        }
        // The shard of the last statement's key isn't this statement's.
        assert_eq!(qr.shard(), shard_of(Key::Int(5)));
        assert_eq!(scatter_of(&mut qr, "SELECT * FROM data"), append);

        // Every shard writes its rows of a sharded table, and all the rows
        // of a table that isn't sharded: whatever key the statement has.
        for (sql, plan) in [
            ("UPDATE data SET value = 1", Plan::Write("UPDATE")),
            ("DELETE FROM data", Plan::Write("DELETE")),
            (
                "INSERT INTO countries VALUES (1)",
                Plan::Replicate { copy: false },
            ),
            (
                "DELETE FROM countries WHERE data.id = 5",
                Plan::Replicate { copy: false },
            ),
            ("COPY countries FROM STDIN", Plan::Replicate { copy: true }),
        ] {
            assert_eq!(scatter_of(&mut qr, sql), Some(Ok(plan)), "{sql}");
        }

        // A shard that failed to commit would leave the others with rows
        // it doesn't have: one shard has no others.
        qr.pool_settings.two_phase_commit = false;
        let insert = "INSERT INTO countries VALUES (1)";
        assert_eq!(scatter_of(&mut qr, insert), Some(Err(NOT_IN_TWO_PHASES)));
        let update = Some(Ok(Plan::Write("UPDATE")));
        assert_eq!(scatter_of(&mut qr, "UPDATE data SET value = 1"), update);
        qr.pool_settings.shards = 1;
        let replicate = Some(Ok(Plan::Replicate { copy: false }));
        assert_eq!(scatter_of(&mut qr, insert), replicate);
        (qr.pool_settings.shards, qr.pool_settings.two_phase_commit) = (3, true);

        for sql in [
            "UPDATE data SET id = 1",
            "ALTER TABLE data ADD COLUMN more int",
            "SELECT * FROM data FOR UPDATE",
            "UPDATE countries SET name = (SELECT value FROM data WHERE id = 5)",
        ] {
            assert!(matches!(scatter_of(&mut qr, sql), Some(Err(_))), "{sql}");
        }

        // Of several statements, the first that is for every shard counts.
        for sql in [
            "SELECT 1; SELECT * FROM data",
            "BEGIN; SELECT * FROM data; COMMIT",
            "SELECT * FROM data WHERE id = 5; SELECT * FROM data",
        ] {
            assert_eq!(scatter_of(&mut qr, sql), append, "{sql}");
        }
        let refused = scatter_of(&mut qr, "TRUNCATE data; SELECT * FROM data; SELECT 1");
        assert!(matches!(refused, Some(Err(_))));
    }

    #[test]
    fn test_keyed_writes_setting_the_sharding_key_are_refused() {
        for key in ["data.id", "*.id"] {
            let mut qr = scattering();
            qr.pool_settings.automatic_sharding_key = Some(key.to_string());
            for sql in [
                "UPDATE data SET id = 2 WHERE id = 1",
                "UPDATE data SET (value, id) = (0, 2) WHERE id = 1",
                "INSERT INTO data (id, value) VALUES (1, 10) \
                 ON CONFLICT (id) DO UPDATE SET id = 2",
                "INSERT INTO data (id, value) VALUES (1, 10) \
                 ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id",
                "INSERT INTO data (id, value) VALUES (1, 10) \
                 ON CONFLICT (id) DO UPDATE SET (value, id) = (0, 2)",
                "INSERT INTO data (id, value) VALUES (1, 10), (2, 20) \
                 ON CONFLICT (id) DO UPDATE SET id = 99",
            ] {
                assert_eq!(
                    scatter_of(&mut qr, sql),
                    Some(Err("the sharding key can't be updated")),
                    "{key}: {sql}"
                );
            }
            // An upsert that doesn't touch the key still routes to its shard.
            let ok = "INSERT INTO data (id, value) VALUES (1, 10) \
                      ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value";
            assert_eq!(scatter_of(&mut qr, ok), None, "{key}: {ok}");
        }
    }

    #[test]
    fn test_a_shard_the_client_chose_is_not_every_shard() {
        let append = Some(Ok(Plan::Append {
            limit: scatter::Count::Rows(u64::MAX),
        }));
        let mut qr = scattering();
        qr.pool_settings.shard_id_regex = Some(Regex::new(r"/\* shard_id: (\d+) \*/").unwrap());

        for choice in [
            "SET SHARD TO '1'",
            "SET SHARDING KEY TO '5'",
            "/* shard_id: 1 */ SELECT 1",
        ] {
            qr.try_execute_command(&simple_query(choice));
            let chosen = qr.shard();
            assert!(chosen.is_some(), "{choice}");
            for sql in ["SELECT * FROM data", "ALTER TABLE data ADD COLUMN more int"] {
                assert_eq!(scatter_of(&mut qr, sql), None, "{choice}: {sql}");
                assert_eq!(qr.shard(), chosen, "{choice}: {sql}");
            }

            // A statement's key moves the client off the shard it chose.
            assert_eq!(scatter_of(&mut qr, "SELECT * FROM data WHERE id = 6"), None);
            assert_eq!(
                scatter_of(&mut qr, "SELECT * FROM data"),
                append,
                "{choice}"
            );
        }

        // Every shard is the default of this pool only, for a client that
        // isn't on its tenant's shard.
        qr.pool_settings.shard_by_tenant = true;
        qr.pin(Some("5"));
        assert_eq!(scatter_of(&mut qr, "SELECT * FROM data"), None);
        qr.pin(None);
        qr.pool_settings.default_shard = DefaultShard::Random;
        assert_eq!(scatter_of(&mut qr, "SELECT * FROM data"), None);
    }

    #[test]
    fn test_a_bind_without_a_key_is_for_every_shard() {
        let mut qr = scattering();
        let route =
            |qr: &QueryRouter, sql: &str| qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
        let five = bind_message(&[(false, Some(b"5"))]);
        let null = bind_message(&[(false, None)]);
        let count = Some(Ok(Plan::Combine(vec![scatter::Aggregate::Count])));

        // The key among the parameters says which shard, each time.
        let keyed = route(&qr, "SELECT count(*) FROM data WHERE id = $1");
        for _ in 0..2 {
            qr.set_shard(None, Chose::Nothing);
            assert_eq!(qr.bind(&keyed, &five, false), None);
            assert_eq!(qr.shard(), shard_of(Key::Int(5)));
        }
        // No key does, and no key was asked for.
        assert_eq!(qr.bind(&keyed, &null, false), count);
        let keyless = route(&qr, "SELECT count(*) FROM data WHERE value = $1");
        assert_eq!(qr.bind(&keyless, &five, false), count);
        let write = route(&qr, "DELETE FROM data WHERE value = $1");
        let delete = Some(Ok(Plan::Write("DELETE")));
        assert_eq!(qr.bind(&write, &five, false), delete);
        // A write to a table that isn't sharded has no key, whatever it says.
        let all = route(&qr, "UPDATE countries SET name = 'x' WHERE data.id = $1");
        let replicate = Some(Ok(Plan::Replicate { copy: false }));
        assert_eq!(qr.bind(&all, &five, false), replicate);
        let refused = route(&qr, "DELETE FROM data WHERE id IN (SELECT $1 FROM data)");
        assert!(matches!(qr.bind(&refused, &five, false), Some(Err(_))));
        assert_eq!(qr.bind(&route(&qr, "SELECT $1"), &five, false), None);

        // The key written in the statement does, whatever ran since.
        let literal = route(&qr, "SELECT count(*) FROM data WHERE id = 7");
        assert_eq!(qr.bind(&keyed, &five, false), None);
        assert_eq!(qr.bind(&literal, &five, false), None);
        assert_eq!(qr.shard(), shard_of(Key::Int(7)));

        // A key among the parameters and another written are two shards.
        let other = (6..).find(|key| shard_of(Key::Int(*key)) != shard_of(Key::Int(5)));
        let other = bind_message(&[(false, Some(other.unwrap().to_string().as_bytes()))]);
        let either = route(&qr, "SELECT count(*) FROM data WHERE id = 5 OR id = $1");
        assert_eq!(qr.bind(&either, &other, false), count);
        assert_eq!(qr.bind(&either, &five, false), None);

        // A key moves the client off the shard it chose, unless it holds a
        // server. The shard it chose isn't every shard.
        qr.try_execute_command(&simple_query("SET SHARD TO '1'"));
        assert_eq!(qr.bind(&keyless, &five, false), None);
        assert_eq!(qr.bind(&keyed, &five, true), None);
        assert_eq!(qr.bind(&keyless, &five, false), None);
        assert_eq!(qr.shard(), Some(1));
        assert_eq!(qr.bind(&keyed, &five, false), None);
        assert_eq!(qr.shard(), shard_of(Key::Int(5)));
        assert_eq!(qr.bind(&keyless, &five, false), count);

        // Nor is the shard of its tenant, whatever the key.
        qr.pool_settings.shard_by_tenant = true;
        qr.pin(Some("7"));
        for route in [&keyed, &keyless] {
            assert_eq!(qr.bind(route, &five, false), None);
            assert_eq!(qr.shard(), shard_of(Key::Int(7)));
        }
    }

    #[test]
    fn test_statements_sent_together_are_for_one_server() {
        let qr = scattering();
        let route = |sql: &str| qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
        let shard_of = |key: i64| qr.shard_of(&Key::Int(key));
        let s5 = shard_of(5);
        let other = (6..).find(|key| shard_of(*key) != s5).unwrap();

        let five = route("UPDATE data SET v = 1 WHERE id = 5; SELECT * FROM data WHERE id = 5");
        assert!(qr.one_server(&five, None));
        assert!(qr.one_server(&five, Some(s5)));
        assert!(!qr.one_server(&five, Some(shard_of(other))));
        let two = route(&format!(
            "UPDATE data SET v = 1 WHERE id = 5; UPDATE data SET v = 1 WHERE id = {other}"
        ));
        assert!(!qr.one_server(&two, None));
        assert!(qr.one_server(&route("SELECT 1"), Some(shard_of(other))));

        let keyed = route("UPDATE data SET v = 1 WHERE id = $1");
        let five = bind_message(&[(false, Some(b"5"))]);
        assert_eq!(qr.shard_of_bound(&keyed, &five), Some(s5));
    }

    #[test]
    fn test_a_begin_sent_with_a_statement_takes_its_shard() {
        let mut qr = scattering();
        let sql = "BEGIN; UPDATE data SET v = 1 WHERE id = 5";
        qr.infer(&qr.parse(&simple_query(sql)).unwrap()).unwrap();
        assert_eq!(qr.shard(), Some(qr.shard_of(&Key::Int(5))));
        assert_eq!(qr.role(), Role::Primary);
    }

    #[test]
    fn test_an_insert_is_split_by_the_keys_of_its_rows() {
        let qr = scattering();
        // Each shard's rows as an INSERT, in SQL.
        let split = |sql: &str, bind: Option<&BytesMut>| {
            let ast = qr.parse(&simple_query(sql)).unwrap();
            let Statement::InsertStmt(insert) = &ast[0] else {
                panic!("{sql}");
            };
            let parts = qr
                .split(insert, bind.map(|bind| (bind, &[][..])))?
                .into_iter();
            let parts = parts.map(|(shard, rows)| (shard, sql::to_sql(&[rows]).unwrap()));
            Some(parts.collect::<Vec<_>>())
        };
        // Keys 1 to 6, each on the row of the shard it's on.
        let mut keys = [vec![], vec![], vec![]];
        for key in 1..=6 {
            keys[shard_of(Key::Int(key)).unwrap()].push(key);
        }
        let expected = |row: &dyn Fn(&i64) -> String, rest: &str| {
            let shards = keys.iter().enumerate().filter(|(_, keys)| !keys.is_empty());
            let parts = shards.map(|(shard, keys)| {
                let rows = keys.iter().map(row).collect::<Vec<_>>().join(", ");
                let insert = format!("INSERT INTO data (id, value) VALUES {rows}{rest}");
                (shard, insert)
            });
            parts.collect::<Vec<_>>()
        };
        assert!(expected(&|_| String::new(), "").len() > 1);

        // The rest of the INSERT goes to each shard.
        let rest = " ON CONFLICT DO NOTHING RETURNING id";
        let written = format!(
            "INSERT INTO data (id, value) VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60){rest}"
        );
        let row = |key: &i64| format!("({key}, {})", key * 10);
        assert_eq!(split(&written, None), Some(expected(&row, rest)));

        // A parameter is a key too, and keeps its number.
        let bound = "INSERT INTO data (id, value) VALUES ($1, $2), ($3, $4), ($5, $6), ($7, $8), ($9, $10), ($11, $12)";
        let values: Vec<_> = (1..=6)
            .flat_map(|key| [key.to_string(), "0".into()])
            .collect();
        let parameters: Vec<_> = values
            .iter()
            .map(|value| (false, Some(value.as_bytes())))
            .collect();
        let row = |key: &i64| format!("(${}, ${})", key * 2 - 1, key * 2);
        assert_eq!(
            split(bound, Some(&bind_message(&parameters))),
            Some(expected(&row, ""))
        );

        // Each row says its key, in a column the INSERT names.
        let mut null = parameters.clone();
        null[2] = (false, None);
        assert_eq!(split(bound, Some(&bind_message(&null))), None);
        assert_eq!(split(bound, None), None);
        for sql in [
            "INSERT INTO data (id, value) VALUES (1, 10), (1 + 1, 20)",
            "INSERT INTO data (id, value) VALUES (1, 10), (DEFAULT, 20)",
            "INSERT INTO data (value) VALUES (10), (20)",
            "INSERT INTO data VALUES (1, 10), (2, 20)",
            // Not all of its rows are inserted, or they aren't written in it.
            "INSERT INTO data (id, value) VALUES (1, 10), (2, 20) LIMIT 1",
            "INSERT INTO data (id, value) SELECT 1, 10",
            "INSERT INTO data DEFAULT VALUES",
        ] {
            assert_eq!(split(sql, None), None, "{sql}");
        }
    }

    #[test]
    fn test_a_key_is_read_through_a_cast_that_keeps_its_value() {
        let three = shard_of(Key::Int(3));
        let big = shard_of(Key::Int(5000000000));
        let text = shard_of(Key::Text("3".into()));
        let id = shard_of(Key::Uuid(ID.parse().unwrap()));
        let uuid = format!("'{ID}'::uuid");

        for (key_type, value, shard) in [
            (KeyType::Int, "3::bigint", three),
            (KeyType::Int, "3::int4", three),
            (KeyType::Int, "CAST(3 AS smallint)", three),
            (KeyType::Int, "'3'::pg_catalog.int8", three),
            (KeyType::Int, "(-3)::bigint", shard_of(Key::Int(-3))),
            (KeyType::Int, "5000000000::bigint", big),
            // Postgres rounds 3.7 to 4, reads ' 3' as 3, and compares
            // 3.0 as a numeric: pgcat reads none of them.
            (KeyType::Int, "3.7::bigint", None),
            (KeyType::Int, "'3.7'::bigint", None),
            (KeyType::Int, "' 3'::bigint", None),
            (KeyType::Int, "' 3'", None),
            (KeyType::Int, "3.0", None),
            (KeyType::Int, "3::numeric", None),
            (KeyType::Int, "3::text", None),
            (KeyType::Int, "'3'::text::bigint", None),
            (KeyType::Int, "-3::bigint", None),
            (KeyType::Text, "'3'::text", text),
            (KeyType::Text, "'3'::varchar", text),
            (KeyType::Text, "3::text", text),
            (KeyType::Text, "3", text),
            (
                KeyType::Text,
                "5000000000",
                shard_of(Key::Text("5000000000".into())),
            ),
            (
                KeyType::Text,
                "05000000000",
                shard_of(Key::Text("5000000000".into())),
            ),
            // As text, Postgres writes these 1000, '3', '3 ' and 3.
            (KeyType::Text, "1e3", None),
            (KeyType::Text, "'3  '::varchar(1)", None),
            (KeyType::Text, "'3'::char(2)", None),
            (KeyType::Text, "'3'::name", None),
            (KeyType::Text, "true", None),
            (KeyType::Uuid, &uuid, id),
            (KeyType::Uuid, &format!("'{ID}'::text"), None),
        ] {
            let mut qr = sharded_by(key_type);
            let sql = format!("SELECT * FROM data WHERE id = {value}");
            assert_eq!(shard_for(&mut qr, &sql), shard, "{key_type:?} {sql}");
            let sql = format!("INSERT INTO data (id, value) VALUES ({value}, 1)");
            assert_eq!(shard_for(&mut qr, &sql), shard, "{key_type:?} {sql}");
        }

        // A key pgcat can't read is on any shard, as a side of an OR.
        let mut qr = sharded_by(KeyType::Int);
        let one = shard_of(Key::Int(1));
        for (or, shard) in [
            ("id = 1 OR id = 1::bigint", one),
            ("id = 1 OR id = 3.0", None),
            ("id = 1 OR id = ' 3'", None),
            ("id = 1 OR id = 3.7::bigint", None),
            // In an AND, the other side's key says where the rows are.
            ("id = 1 AND id = 3.0", one),
        ] {
            let sql = format!("SELECT * FROM data WHERE {or}");
            assert_eq!(shard_for(&mut qr, &sql), shard, "{sql}");
            let sql = format!("DELETE FROM data WHERE {or}");
            assert_eq!(shard_for(&mut qr, &sql), shard, "{sql}");
        }
    }

    #[test]
    fn test_an_insert_is_split_only_if_every_row_says_its_key() {
        let qr = scattering();
        let shards = |sql: &str, bind: Option<(&BytesMut, &[i32])>| {
            let ast = qr.parse(&simple_query(sql)).unwrap();
            let Statement::InsertStmt(insert) = &ast[0] else {
                panic!("{sql}");
            };
            let parts = qr.split(insert, bind)?;
            Some(parts.into_keys().collect::<Vec<_>>())
        };
        let other = (2..).find(|key| shard_of(Key::Int(*key)) != shard_of(Key::Int(1)));
        let other = other.unwrap();
        let mut both = vec![
            shard_of(Key::Int(1)).unwrap(),
            shard_of(Key::Int(other)).unwrap(),
        ];
        both.sort();

        // A cast that keeps the key's value.
        for cast in [
            "{other}::bigint",
            "'{other}'::int8",
            "CAST({other} AS integer)",
        ] {
            let cast = cast.replace("{other}", &other.to_string());
            let sql = format!("INSERT INTO data (id, value) VALUES (1, 10), ({cast}, 20)");
            assert_eq!(shards(&sql, None), Some(both.clone()), "{sql}");
        }
        // Not one that may change it, nor a row whose key Postgres finds,
        // or takes as NULL where the column allows it.
        for key in [
            "3.7::bigint",
            "' 3'",
            "3::numeric",
            "$1::text",
            "DEFAULT",
            "NULL",
            "NULL::bigint",
        ] {
            let sql = format!("INSERT INTO data (id, value) VALUES (1, 10), ({key}, 20)");
            assert_eq!(shards(&sql, None), None, "{sql}");
            let route = qr.route_of(&qr.parse(&simple_query(&sql)).unwrap());
            assert!(
                route.keys.is_empty() && route.placeholders.is_empty(),
                "{sql}"
            );
        }

        // A parameter is read as the type its Parse gave it, which Postgres
        // converts to the key's: not if it's another.
        let sql = "INSERT INTO data (id, value) VALUES ($1, 10), ($2::bigint, 20)";
        let other_text = other.to_string();
        let text = bind_message(&[(false, Some(b"1")), (false, Some(other_text.as_bytes()))]);
        let binary = bind_message(&[
            (true, Some(&1i64.to_be_bytes())),
            (true, Some(&other.to_be_bytes())),
        ]);
        for types in [&[][..], &[0, 0][..], &[20, 23][..], &[20][..]] {
            assert_eq!(shards(sql, Some((&text, types))), Some(both.clone()));
            assert_eq!(shards(sql, Some((&binary, types))), Some(both.clone()));
        }
        // Eight bytes of text, or a numeric, aren't an int8.
        for types in [&[20, 25][..], &[1700, 20][..], &[0, 701][..]] {
            assert_eq!(shards(sql, Some((&binary, types))), None, "{types:?}");
        }
        // A parameter that's NULL, or that pgcat can't read, as a key.
        for key in [None, Some(&b" 3"[..]), Some(&b"3.7"[..])] {
            let bind = bind_message(&[(false, Some(b"1")), (false, key)]);
            assert_eq!(shards(sql, Some((&bind, &[]))), None, "{key:?}");
        }
    }

    #[test]
    fn test_a_bind_with_a_key_pgcat_cant_read_is_for_every_shard() {
        let mut qr = scattering();
        let route =
            |qr: &QueryRouter, sql: &str| qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
        let other = (2..).find(|key| shard_of(Key::Int(*key)) != shard_of(Key::Int(1)));
        let other = other.unwrap().to_string();
        let one = shard_of(Key::Int(1));

        let read = route(&qr, "SELECT count(*) FROM data WHERE id = $1 OR id = $2");
        let delete = route(&qr, "DELETE FROM data WHERE id = $1 OR id = $2 OR id = 1");
        let insert = route(&qr, "INSERT INTO data (id, value) VALUES ($1, 1), ($2, 2)");
        let count = Some(Ok(Plan::Combine(vec![scatter::Aggregate::Count])));
        let write = Some(Ok(Plan::Write("DELETE")));

        // Both keys on one shard, then the second NULL, unread, or of
        // another shard.
        let same = bind_message(&[(false, Some(b"1")), (false, Some(b"1"))]);
        assert_eq!(qr.shard_of_bound(&read, &same), one);
        assert_eq!(qr.shard_of_bound(&delete, &same), one);
        assert_eq!(qr.shard_of_bound(&insert, &same), one);
        for second in [
            None,
            Some(&b" 1"[..]),
            Some(&b"1.0"[..]),
            Some(other.as_bytes()),
        ] {
            let bind = bind_message(&[(false, Some(b"1")), (false, second)]);
            assert_eq!(qr.shard_of_bound(&read, &bind), None, "{second:?}");
            assert_eq!(qr.bind(&read, &bind, false), count, "{second:?}");
            assert_eq!(qr.bind(&delete, &bind, false), write, "{second:?}");
            let plan = qr.bind(&insert, &bind, false);
            assert!(matches!(plan, Some(Ok(Plan::Insert(_)))), "{second:?}");
        }

        // A parameter the Parse gave another type than the key's.
        let mut numeric = route(&qr, "SELECT count(*) FROM data WHERE id = $1");
        let eight = bind_message(&[(true, Some(&1i64.to_be_bytes()))]);
        assert_eq!(qr.shard_of_bound(&numeric, &eight), one);
        numeric.types = vec![701];
        assert_eq!(qr.shard_of_bound(&numeric, &eight), None);
        assert_eq!(qr.bind(&numeric, &eight, false), count);
        qr.set_shard(one, Chose::Nothing);
        assert_eq!(qr.read_key(&numeric, Some(&eight), None), None);

        // A numeric is read only as text, and only if it's a whole number.
        numeric.types = vec![1700];
        for (value, shard) in [
            (&b"1"[..], one),
            (b"+1", one),
            (b"-0001", shard_of(Key::Int(-1))),
            (b"1.0", None),
            (b"1e0", None),
            (b" 1", None),
            (b"NaN", None),
            (b"-", None),
        ] {
            let bind = bind_message(&[(false, Some(value))]);
            assert_eq!(qr.shard_of_bound(&numeric, &bind), shard, "{value:?}");
        }
        let binary = bind_message(&[(true, Some(b"1"))]);
        assert_eq!(qr.shard_of_bound(&numeric, &binary), None);
    }

    /// A router with the table_access plugin forbidding `secrets`, and
    /// plugins_require_parse on.
    fn forbidding_secrets() -> QueryRouter {
        use crate::config::{Plugins, TableAccess};
        QueryRouter::setup();
        let pool_settings = PoolSettings {
            query_parser_enabled: true,
            plugins_require_parse: true,
            plugins: Some(Plugins {
                table_access: Some(TableAccess {
                    enabled: true,
                    tables: vec![String::from("secrets")],
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&pool_settings);
        qr
    }

    #[test]
    fn test_parse_fuzz() {
        use crate::fuzz::Rng;
        let qr = forbidding_secrets();
        let pieces: [&[u8]; 6] = [
            b"SELECT 1",
            b"\0",
            b"s",
            b"COPY secrets FROM STDIN",
            b";",
            b"\xff",
        ];
        for seed in 0..5_000 {
            let mut rng = Rng::new(seed);
            let mut body = Vec::new();
            for _ in 0..rng.below(5) {
                match rng.one_in(3) {
                    true => body.extend(rng.bytes(4)),
                    false => body.extend(*rng.pick(&pieces)),
                }
            }
            let mut message = BytesMut::new();
            message.put_u8(*rng.pick(b"QP"));
            message.put_i32(body.len() as i32 + 4);
            message.put_slice(&body);
            // Whatever the bytes, each returns.
            let _ = qr.parse(&message);
            let _ = qr.rejects_unparsed(&message);
        }
    }

    #[tokio::test]
    async fn test_forbidden_table_fuzz() {
        use crate::fuzz::Rng;
        let qr = forbidding_secrets();
        let spellings = [
            "secrets",
            "SECRETS",
            "Secrets",
            "\"secrets\"",
            "public.secrets",
            "public.\"secrets\"",
            "\"public\".secrets",
        ];
        let statements = [
            "SELECT * FROM {t}",
            "SELECT a FROM {t} WHERE b = 1",
            "SELECT * FROM other JOIN {t} ON true",
            "SELECT * FROM (SELECT * FROM {t}) s",
            "WITH w AS (SELECT * FROM {t}) SELECT * FROM w",
            "SELECT 1 UNION SELECT a FROM {t}",
            "SELECT (SELECT a FROM {t} LIMIT 1)",
            "SELECT * FROM other WHERE a IN (SELECT a FROM {t})",
            "INSERT INTO {t} VALUES (1)",
            "INSERT INTO other SELECT * FROM {t}",
            "UPDATE {t} SET a = 1",
            "DELETE FROM {t}",
            "COPY {t} TO STDOUT",
            "COPY (SELECT * FROM {t}) TO STDOUT",
            "COPY {t} FROM STDIN",
            "TABLE {t}",
            "SELECT * FROM ONLY {t}",
            "EXPLAIN ANALYZE SELECT * FROM {t}",
            "CREATE TABLE copied AS SELECT * FROM {t}",
        ];
        let spaces = [" ", "  ", "\n", "\t", " /* c */ ", " -- c\n"];

        for seed in 0..5_000 {
            let mut rng = Rng::new(seed);
            let statement = rng.pick(&statements).replace("{t}", rng.pick(&spellings));
            let mut sql = String::new();
            let mut quoted = false;
            for c in statement.chars() {
                quoted ^= c == '"';
                match c {
                    ' ' => sql.push_str(rng.pick(&spaces)),
                    // Outside quotes, Postgres folds names and keywords to lower case.
                    _ if !quoted && rng.one_in(2) => sql.push(c.to_ascii_uppercase()),
                    _ => sql.push(c),
                }
            }

            // Refused unread, or read and denied: never forwarded unchecked.
            let message = simple_query(&sql);
            match qr.parse(&message) {
                Ok(ast) => assert!(
                    matches!(qr.execute_plugins(&ast).await, Ok(PluginOutput::Deny(_))),
                    "seed {}: {:?}",
                    seed,
                    sql
                ),
                Err(_) => assert!(qr.rejects_unparsed(&message), "seed {}: {:?}", seed, sql),
            }
        }
    }

    #[tokio::test]
    async fn test_only_checks_the_real_table() {
        let qr = forbidding_secrets();
        for sql in [
            "SELECT * FROM ONLY secrets",
            "SELECT * FROM ONLY (secrets)",
            "SELECT * FROM other JOIN ONLY public.secrets s ON true",
            "SELECT * FROM secrets *",
            "UPDATE ONLY Secrets SET a = 1",
            "DELETE FROM ONLY secrets",
            "MERGE INTO ONLY secrets USING other ON true WHEN MATCHED THEN DELETE",
        ] {
            let ast = qr.parse(&simple_query(sql)).expect(sql);
            assert!(
                matches!(qr.execute_plugins(&ast).await, Ok(PluginOutput::Deny(_))),
                "{}",
                sql
            );
        }
        let ast = qr.parse(&simple_query("SELECT * FROM ONLY other")).unwrap();
        assert_eq!(qr.execute_plugins(&ast).await.unwrap(), PluginOutput::Allow);
    }

    #[tokio::test]
    async fn test_statements_after_copy_from_stdin_are_checked() {
        let qr = forbidding_secrets();
        // The server runs the INSERT after the COPY in each of these, and so
        // does the parser: the COPY's data comes in messages of its own.
        for sql in [
            "COPY labels FROM STDIN; INSERT INTO secrets VALUES (1)",
            "COPY labels FROM STDIN;\nINSERT INTO secrets VALUES (1)",
            "COPY labels FROM STDIN;\r\nINSERT INTO secrets VALUES (1)",
            "COPY labels FROM STDIN; SELECT 1;\nINSERT INTO secrets VALUES (1)",
            "COPY labels FROM STDIN;\n\nINSERT INTO secrets VALUES (1)",
            "COPY labels FROM STDIN; /*\n*/ INSERT INTO secrets VALUES (1)",
            "COPY labels FROM STDIN;\nCOPY other FROM STDIN;\nINSERT INTO secrets VALUES (1)",
        ] {
            let ast = qr.parse(&simple_query(sql)).expect(sql);
            assert!(
                matches!(qr.execute_plugins(&ast).await, Ok(PluginOutput::Deny(_))),
                "{:?}",
                sql
            );
        }
        // `\.` ends data, and isn't SQL: refused unread.
        let message = simple_query("COPY labels FROM STDIN;\n\\.\nINSERT INTO secrets VALUES (1)");
        assert!(qr.parse(&message).is_err());
        assert!(qr.rejects_unparsed(&message));
    }

    #[tokio::test]
    async fn test_partitions_and_parents_are_checked() {
        let qr = forbidding_secrets();
        let run = |sql: &str| {
            let ast = qr.parse(&simple_query(sql)).expect(sql);
            let qr = &qr;
            async move { qr.execute_plugins(&ast).await.unwrap() }
        };
        for sql in [
            // Reads secrets through p.
            "CREATE TABLE p (LIKE secrets) PARTITION BY LIST (a); \
             ALTER TABLE p ATTACH PARTITION secrets DEFAULT; SELECT * FROM p",
            "ALTER TABLE p ATTACH PARTITION public.secrets FOR VALUES IN (1); SELECT * FROM p",
            "ALTER TABLE p ATTACH PARTITION \"secrets\" DEFAULT",
            "ALTER TABLE p ATTACH PARTITION secrets FOR VALUES WITH (MODULUS 1, REMAINDER 0)",
            "ALTER TABLE p DETACH PARTITION secrets CONCURRENTLY",
            "ALTER TABLE p INHERIT secrets",
            "ALTER TABLE IF EXISTS ONLY p ADD COLUMN b int, NO INHERIT Secrets",
            "ALTER FOREIGN TABLE p INHERIT secrets",
            "CREATE FOREIGN TABLE f (a int) INHERITS (other, secrets) SERVER s",
            "CREATE FUNCTION f() RETURNS void LANGUAGE sql \
             BEGIN ATOMIC ALTER TABLE p INHERIT secrets; END",
            // Rows inserted into f are read from secrets.
            "CREATE TABLE f () INHERITS (secrets)",
            "CREATE TABLE f (a int) INHERITS (other, public.\"secrets\")",
            "CREATE UNLOGGED TABLE f () INHERITS (other, public.secrets)",
            "CREATE UNLOGGED TABLE f (a int) INHERITS (secrets); INSERT INTO f VALUES (7)",
            "DROP FOREIGN TABLE secrets",
            "DROP FOREIGN TABLE IF EXISTS other, secrets CASCADE",
        ] {
            assert!(matches!(run(sql).await, PluginOutput::Deny(_)), "{}", sql);
        }
        for sql in [
            "ALTER TABLE p ATTACH PARTITION other DEFAULT",
            "ALTER TABLE p ATTACH PARTITION \"Secrets\" DEFAULT",
            "ALTER TABLE p INHERIT other",
            "CREATE FOREIGN TABLE f (a int) INHERITS (other) SERVER s",
            "CREATE TABLE f () INHERITS (other)",
            "CREATE UNLOGGED TABLE f () INHERITS (other)",
            "DROP FOREIGN TABLE other",
        ] {
            assert_eq!(run(sql).await, PluginOutput::Allow, "{}", sql);
        }
    }

    #[test]
    fn test_nested_calls_parse_in_bounded_time() {
        use std::sync::mpsc;
        use std::time::Duration;
        let nested = |open: &str, close: &str, depth: usize| {
            format!("SELECT {}1{}", open.repeat(depth), close.repeat(depth))
        };
        for (sql, parses) in [
            (nested("f(", ")", 30), true),
            (nested("ROW(", ")", 30), true),
            (nested("ARRAY[", "]", 30), true),
            // Past the depth a tree is read to: an error, but a quick one.
            (nested("ARRAY[", "]", 48), false),
            (nested("f(", ")", 2_000), false),
        ] {
            let (tx, rx) = mpsc::channel();
            let query = sql.clone();
            // A slow parse is left running: the test fails without waiting for it.
            std::thread::spawn(move || {
                let _ = tx.send(QueryRouter::parse_sql(&query).is_ok());
            });
            let result = rx.recv_timeout(Duration::from_secs(1));
            assert_eq!(result, Ok(parses), "{}", &sql[..20]);
        }
    }

    #[tokio::test]
    async fn test_table_access_plugin() {
        use crate::config::{Plugins, TableAccess};
        let table_access = TableAccess {
            enabled: true,
            tables: vec![String::from("pg_database")],
        };
        let plugins = Plugins {
            table_access: Some(table_access),
            intercept: None,
            query_logger: None,
            prewarmer: None,
            ..Default::default()
        };

        QueryRouter::setup();
        let pool_settings = PoolSettings {
            query_parser_enabled: true,
            plugins: Some(plugins),
            ..Default::default()
        };
        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&pool_settings);

        let query = simple_query("SELECT * FROM pg_database");
        let ast = qr.parse(&query).unwrap();

        let res = qr.execute_plugins(&ast).await;

        assert_eq!(
            res,
            Ok(PluginOutput::Deny(
                "permission for table \"pg_database\" denied".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn test_table_access_checks_original_and_rewritten_statements() {
        use crate::config::{Plugins, TableAccess, Testing};

        let rewrites = [
            ("select * from allowed where false", "SELECT * FROM blocked"),
            ("select * from blocked where false", "SELECT * FROM allowed"),
            ("select * from other where false", "SELECT * FROM allowed"),
            // `COPY t` isn't visited as a relation; table_access checks it.
            ("select * from copied where false", "COPY blocked TO STDOUT"),
        ];
        let pool_settings = PoolSettings {
            query_parser_enabled: true,
            plugins: Some(Plugins {
                table_access: Some(TableAccess {
                    enabled: true,
                    tables: vec![String::from("blocked")],
                }),
                testing: Some(Testing {
                    enabled: true,
                    rewrites: rewrites
                        .iter()
                        .map(|(from, to)| (from.to_string(), to.to_string()))
                        .collect(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&pool_settings);
        let run = |sql: &str| {
            let ast = qr.parse(&simple_query(sql)).unwrap();
            let qr = &qr;
            async move { qr.execute_plugins(&ast).await.unwrap() }
        };
        let original_denial = PluginOutput::Deny("permission for table \"blocked\" denied".into());

        assert_eq!(run("SELECT * FROM blocked").await, original_denial);
        assert_eq!(run("SELECT * FROM allowed").await, PluginOutput::Allow);
        assert_eq!(
            run("SELECT * FROM blocked WHERE false").await,
            original_denial
        );
        assert_eq!(
            run("SELECT * FROM other WHERE false").await,
            PluginOutput::Overwrite(qr.parse(&simple_query("SELECT * FROM allowed")).unwrap())
        );
        for sql in [
            "SELECT * FROM allowed WHERE false",
            "SELECT * FROM copied WHERE false",
        ] {
            assert_eq!(
                run(sql).await,
                PluginOutput::Deny(crate::messages::with_sqlstate(
                    crate::plugins::PLUGIN_DENIED,
                    "permission denied for rewritten statement",
                )),
                "{}",
                sql
            );
        }
    }

    /// A plugin whose rewrite holds no table but prints as SQL that names one.
    struct Smuggles(&'static str);

    #[async_trait::async_trait]
    impl crate::plugins::registry::RegisteredPlugin for Smuggles {
        async fn on_query(
            &self,
            _context: &PluginContext<'_>,
            _statements: &[Statement],
        ) -> Result<PluginResult, Error> {
            // A number is printed as it is held.
            let mut statements = sql::parse("SELECT 1.5").unwrap();
            let Statement::SelectStmt(select) = &mut statements[0] else {
                unreachable!()
            };
            let Some(Statement::ResTarget(target)) = &mut select.target_list[0].node else {
                unreachable!()
            };
            let Some(Statement::AConst(number)) = &mut target.val.as_mut().unwrap().node else {
                unreachable!()
            };
            number.val = Some(ast::a_const::Val::Fval(ast::Float {
                fval: self.0.into(),
            }));
            Ok(PluginOutput::Overwrite(statements).into())
        }
    }

    #[tokio::test]
    async fn test_rewrites_are_checked_as_the_sql_that_is_sent() {
        use crate::config::{Plugins, TableAccess};
        use crate::messages::with_sqlstate;
        use crate::plugins::registry::PluginRegistry;
        use crate::plugins::{statements_to_sql, PLUGIN_DENIED, PLUGIN_FAILED};

        let settings = PoolSettings {
            query_parser_enabled: true,
            plugins: Some(Plugins {
                table_access: Some(TableAccess {
                    enabled: true,
                    tables: vec!["blocked".into()],
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        QueryRouter::setup();
        let ast = sql::parse("SELECT 1").unwrap();
        for (smuggled, expected) in [
            // table_access sees the table.
            (
                "1 FROM blocked",
                Some((PLUGIN_DENIED, "permission denied for rewritten statement")),
            ),
            (
                "1 FROM",
                Some((PLUGIN_FAILED, "a plugin's rewrite can't be parsed")),
            ),
            ("1 FROM allowed", None),
        ] {
            let mut registry = PluginRegistry::default();
            registry.register("smuggles", Smuggles(smuggled)).unwrap();
            let mut qr = QueryRouter::with_plugins(std::sync::Arc::new(registry));
            qr.update_pool_settings(&settings);

            for parse in [false, true] {
                let result = match parse {
                    true => qr.execute_parse_plugins(&ast, &[], None).await,
                    false => qr.execute_query_plugins(&ast, None).await,
                };
                match (result.unwrap().output, expected) {
                    (PluginOutput::Deny(error), Some((code, message))) => {
                        assert_eq!(error, with_sqlstate(code, message), "{}", smuggled)
                    }
                    (PluginOutput::Overwrite(statements), None) => {
                        assert_eq!(
                            statements_to_sql(&statements).as_deref(),
                            Ok("SELECT 1 FROM allowed")
                        )
                    }
                    (output, _) => panic!("{} (parse: {}): {:?}", smuggled, parse, output),
                }
            }
        }
    }

    fn testing_plugin_settings(require_parse: bool) -> PoolSettings {
        use crate::config::{Plugins, Testing};

        let testing = Testing {
            enabled: true,
            rewrites: [("select 1".to_string(), "SELECT 2".to_string())].into(),
            ..Default::default()
        };

        PoolSettings {
            query_parser_enabled: true,
            plugins_require_parse: require_parse,
            plugins: Some(Plugins {
                testing: Some(testing),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_plugin_overwrite_simple_query() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&testing_plugin_settings(false));

        let ast = qr.parse(&simple_query("SELECT 1")).unwrap();
        let statements = match qr.execute_plugins(&ast).await {
            Ok(PluginOutput::Overwrite(statements)) => statements,
            other => panic!("expected a rewrite, got {:?}", other),
        };

        // This is the Q message the client code sends instead.
        let rewritten = simple_query(&crate::plugins::statements_to_sql(&statements).unwrap());
        assert_eq!(rewritten, simple_query("SELECT 2"));

        // Other queries are left alone.
        let ast = qr.parse(&simple_query("SELECT 3")).unwrap();
        assert_eq!(qr.execute_plugins(&ast).await, Ok(PluginOutput::Allow));
    }

    fn parse_message(name: &str, query: &str, param_types: &[i32]) -> BytesMut {
        let mut payload = BytesMut::new();
        payload.put_slice(format!("{}\0{}\0", name, query).as_bytes());
        payload.put_i16(param_types.len() as i16);
        for oid in param_types {
            payload.put_i32(*oid);
        }

        let mut message = BytesMut::from(&b"P"[..]);
        message.put_i32(payload.len() as i32 + 4);
        message.put(payload);
        message
    }

    #[tokio::test]
    async fn test_plugin_overwrite_parse() {
        use crate::messages::Parse;

        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&testing_plugin_settings(false));

        let message = parse_message("my_stmt", "SELECT 1", &[23, 25]);
        let ast = qr.parse(&message).unwrap();
        let statements = match qr.execute_plugins(&ast).await {
            Ok(PluginOutput::Overwrite(statements)) => statements,
            other => panic!("expected a rewrite, got {:?}", other),
        };

        // Same steps as the client code: swap the query, keep name and param OIDs.
        let parse: Parse = (&message).try_into().unwrap();
        let rewritten: BytesMut = parse
            .with_query(crate::plugins::statements_to_sql(&statements).unwrap())
            .try_into()
            .unwrap();

        assert_eq!(rewritten, parse_message("my_stmt", "SELECT 2", &[23, 25]));
    }

    #[tokio::test]
    async fn test_plugin_overwrite_shares_prepared_statement_cache() {
        use crate::messages::Parse;
        use crate::pool::PreparedStatementCache;

        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&testing_plugin_settings(false));

        let mut cache = PreparedStatementCache::new(10);
        let mut names = Vec::new();

        // Two clients with different statement names, and one that sends the
        // rewritten SQL directly, all share one server-side statement.
        for (name, query) in [("a", "SELECT 1"), ("b", "SELECT 1"), ("c", "SELECT 2")] {
            let message = parse_message(name, query, &[]);
            let ast = qr.parse(&message).unwrap();
            let parse: Parse = (&message).try_into().unwrap();
            let parse = match qr.execute_plugins(&ast).await {
                Ok(PluginOutput::Overwrite(statements)) => {
                    parse.with_query(crate::plugins::statements_to_sql(&statements).unwrap())
                }
                _ => parse,
            };

            assert_eq!(parse.query(), "SELECT 2");
            names.push(cache.get_or_insert(&parse, parse.get_hash()).name.clone());
        }

        assert_eq!(names[0], names[1]);
        assert_eq!(names[0], names[2]);
    }

    #[tokio::test]
    async fn test_plugin_plans_bind() {
        use crate::config::TestingCopyParam;
        use crate::messages::Bind;
        use crate::plugins::ExecuteContext;

        QueryRouter::setup();
        let mut settings = testing_plugin_settings(false);
        if let Some(ref mut plugins) = settings.plugins {
            plugins.testing.as_mut().unwrap().copy_param = Some(TestingCopyParam {
                table: "t".into(),
                from: "a".into(),
                to: "b".into(),
            });
        }
        let mut qr = QueryRouter::new();
        qr.update_pool_settings(&settings);

        let message = parse_message("", "INSERT INTO t (c, a) VALUES ($2, $1), ($3, $4)", &[]);
        let ast = qr.parse(&message).unwrap();
        let result = qr.execute_parse_plugins(&ast, &[], None).await.unwrap();

        match result.output {
            PluginOutput::Overwrite(ref statements) => assert_eq!(
                crate::plugins::statements_to_sql(statements).unwrap(),
                "INSERT INTO t (c, a, b) VALUES ($2, $1, $5), ($3, $4, $6)"
            ),
            ref other => panic!("expected a rewrite, got {:?}", other),
        }

        let plan = result.plan.expect("a plan");
        assert_eq!(plan.client_params, 4);
        assert_eq!(plan.appended_param_types, vec![25, 25]);

        // Bind: c1, a1, c2, a2 in text format.
        let mut payload = BytesMut::from(&b"\0\0"[..]);
        payload.put_i16(0);
        payload.put_i16(4);
        for value in [&b"a1"[..], b"c1", b"c2", b"a2"] {
            payload.put_i32(value.len() as i32);
            payload.put_slice(value);
        }
        payload.put_i16(0);
        let mut bind = BytesMut::from(&b"B"[..]);
        bind.put_i32(payload.len() as i32 + 4);
        bind.put(payload);

        let bind: Bind = (&bind).try_into().unwrap();
        let mut params = bind.params();
        let mut ctx = ExecuteContext::new(qr.pool_settings(), None);
        plan.hooks
            .on_bind(&mut ctx, &plan, &mut params)
            .await
            .unwrap();

        assert!(params.modified());
        assert_eq!(params.len(), 6);
        assert_eq!(params.value(4), Some(&b"a1"[..]));
        assert_eq!(params.value(5), Some(&b"a2"[..]));
    }

    #[test]
    fn test_merge_plugin_result() {
        let mut merged = PluginResult::from(PluginOutput::Allow);
        let statements = sql::parse("SELECT 2").unwrap();
        let overwrite = || Ok(PluginOutput::Overwrite(statements.clone()).into());

        assert!(
            QueryRouter::merge_plugin_result(Ok(PluginOutput::Allow.into()), &mut merged).is_none()
        );
        assert!(QueryRouter::merge_plugin_result(overwrite(), &mut merged).is_none());
        assert_eq!(merged.output, PluginOutput::Overwrite(statements.clone()));

        // A second rewrite can't be combined with the first one.
        assert!(matches!(
            QueryRouter::merge_plugin_result(overwrite(), &mut merged),
            Some(PluginOutput::Deny(_))
        ));

        // Deny stops the chain, and so does a plugin error.
        let mut merged = PluginResult::from(PluginOutput::Allow);
        assert_eq!(
            QueryRouter::merge_plugin_result(
                Ok(PluginOutput::Deny("no".into()).into()),
                &mut merged
            ),
            Some(PluginOutput::Deny("no".into()))
        );
        assert!(matches!(
            QueryRouter::merge_plugin_result(Err(Error::UnsupportedStatement), &mut merged),
            Some(PluginOutput::Deny(_))
        ));
    }

    #[test]
    fn test_plugins_require_parse() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();

        // No plugins: nothing is required, even if the flag is set.
        qr.update_pool_settings(&PoolSettings {
            plugins_require_parse: true,
            ..Default::default()
        });
        assert!(!qr.plugins_require_parse());

        // Plugins from the global config on a pool with the parser off don't run.
        let mut settings = testing_plugin_settings(true);
        settings.query_parser_enabled = false;
        qr.update_pool_settings(&settings);
        assert!(!qr.plugins_enabled());
        assert!(!qr.plugins_require_parse());

        let mut settings = testing_plugin_settings(false);
        qr.update_pool_settings(&settings);
        assert!(!qr.plugins_require_parse());

        settings.plugins_require_parse = true;
        settings.query_parser_max_length = Some(48);
        if let Some(ref mut plugins) = settings.plugins {
            plugins.table_access = Some(crate::config::TableAccess {
                enabled: true,
                tables: vec!["secrets".into(), "a_very_long_table_name".into()],
            });
        }
        qr.update_pool_settings(&settings);
        assert!(qr.plugins_require_parse());

        // These might touch a table a plugin checks: rejected by the client
        // instead of being forwarded.
        for query in [
            "SELEKT * FROM secrets",
            "SELECT 1 FROM a_very_long_table_name, and_another_one",
            "INSERT INTO ONLY secrets VALUES (1)",
            "SELEKT * FROM U&\"\\0073ecrets\"",
        ] {
            let message = simple_query(query);
            assert!(qr.parse(&message).is_err(), "{}", query);
            assert!(qr.rejects_unparsed(&message), "{}", query);
            assert!(
                qr.rejects_unparsed(&parse_message("", query, &[])),
                "{}",
                query
            );
        }

        // These can't: forwarded, for the server to answer.
        for query in ["SELEKT 1", "INSERT INTO ONLY other VALUES (1)"] {
            let message = simple_query(query);
            assert!(qr.parse(&message).is_err(), "{}", query);
            assert!(!qr.rejects_unparsed(&message), "{}", query);
        }

        // RESET can't touch a table, parsed or not.
        let message = simple_query("RESET ALL");
        assert!(qr.parse(&message).is_ok());
        assert!(!qr.rejects_unparsed(&message));
        assert!(!qr.rejects_unparsed(&simple_query("reset search_path;")));
        assert!(!qr.rejects_unparsed(&parse_message("", "RESET ALL", &[])));
    }

    #[tokio::test]
    async fn test_vacuum_of_every_table_is_refused_while_a_table_is_gated() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        let with_gated = |tables: Vec<String>| {
            let mut settings = testing_plugin_settings(true);
            if let Some(ref mut plugins) = settings.plugins {
                plugins.table_access = Some(crate::config::TableAccess {
                    enabled: true,
                    tables,
                });
            }
            settings
        };

        // These process every table, so they might touch a gated one.
        let vacuums = [
            "VACUUM (FULL)",
            "vacuum (full, freeze)",
            "VACUUM FREEZE VERBOSE",
            "  -- comment\n\tVACUUM VERBOSE ANALYZE",
            "/* a /* nested */ comment */ VACUUM(FULL)",
            ";VACUUM (FULL)",
            "; ;VACUUM (FULL)",
            ";;VACUUM (FULL)",
            "/* c */;VACUUM (FULL)",
            "; -- c\nVACUUM (FULL)",
            "/* a */;/* b */VACUUM (FULL)",
            "\x0c;\x0bVACUUM (FULL)",
        ];
        // The same, in a query the parser can't read.
        let unread = |query: &str| format!("{}; SELEKT 1", query);

        qr.update_pool_settings(&with_gated(vec!["secrets".into()]));
        for query in vacuums {
            let ast = qr.parse(&simple_query(query)).expect(query);
            assert!(
                matches!(qr.execute_plugins(&ast).await, Ok(PluginOutput::Deny(_))),
                "{}",
                query
            );

            let query = unread(query);
            let message = simple_query(&query);
            assert!(qr.parse(&message).is_err(), "{}", query);
            assert!(qr.rejects_unparsed(&message), "{}", query);
            assert!(
                qr.rejects_unparsed(&parse_message("", &query, &[])),
                "{}",
                query
            );
        }
        for query in ["VACUUMS (FULL)", "/* VACUUM */ SELEKT 1"] {
            let message = simple_query(query);
            assert!(qr.parse(&message).is_err(), "{}", query);
            assert!(!qr.rejects_unparsed(&message), "{}", query);
        }

        qr.update_pool_settings(&with_gated(vec![]));
        for query in vacuums {
            let ast = qr.parse(&simple_query(query)).expect(query);
            assert_eq!(
                qr.execute_plugins(&ast).await.unwrap(),
                PluginOutput::Allow,
                "{}",
                query
            );
            assert!(
                !qr.rejects_unparsed(&simple_query(&unread(query))),
                "{}",
                query
            );
        }
    }

    #[test]
    fn test_unparsed_string_bodies_are_rejected_while_a_table_is_gated() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        let with_gated = |tables: Vec<String>| {
            let mut settings = testing_plugin_settings(true);
            if let Some(ref mut plugins) = settings.plugins {
                plugins.table_access = Some(crate::config::TableAccess {
                    enabled: true,
                    tables,
                });
            }
            settings
        };

        // The body of a DO block is a string that can name any table, so the
        // block counts as not parsed. So does the body of a function or
        // procedure in a query the parser can't read.
        let bodies = [
            "DO $$ BEGIN PERFORM 1; END $$",
            "do language plpgsql 'BEGIN PERFORM 1; END'",
            "/* c */ DO $x$ BEGIN PERFORM 1; END $x$",
            "SELECT 1; DO $$ BEGIN PERFORM 1; END $$",
            "CREATE PROCEDURE p() LANGUAGE plpgsql AS $$ BEGIN PERFORM 1; END $$; SELEKT 1",
            "create or replace procedure p() language sql as 'SELECT 1'; SELEKT 1",
            "SELEKT 1; CREATE OR REPLACE FUNCTION f() RETURNS SETOF record LANGUAGE sql \
             AS $$ SELECT 1 $$ ROWS 10",
            "SELEKT 1; CREATE FUNCTION f() RETURNS int LANGUAGE sql COST 1 AS $$ SELECT 1 $$",
            // Unterminated: the server reads up to the end.
            "DO $$ BEGIN PERFORM 1",
            // Dollar-quote tags are case-sensitive: `$A$` doesn't end `$a$`.
            "SELECT $a$ x $A$ y $a$; DO $$ BEGIN PERFORM 1; END $$; SELECT $A$ z $a$ w $A$",
            // The server runs what follows a COPY as statements: the COPY's
            // data comes in messages of its own.
            "COPY labels FROM STDIN;\nDO $$ BEGIN RAISE NOTICE 'hi'; END $$",
            "COPY labels FROM STDIN;\r\nDO $$ BEGIN PERFORM 1; END $$",
            "COPY labels FROM STDIN;\n/*\n\\.\nhello */ DO $$ BEGIN PERFORM 1; END $$",
        ];
        qr.update_pool_settings(&with_gated(vec!["secrets".into()]));
        for query in bodies {
            let message = simple_query(query);
            assert!(qr.parse(&message).is_err(), "{}", query);
            assert!(qr.rejects_unparsed(&message), "{}", query);
            assert!(
                qr.rejects_unparsed(&parse_message("", query, &[])),
                "{}",
                query
            );
        }
        for query in [
            "SELEKT 'DO $$ $$'",
            "SELEKT 1; /* DO */ SELEKT 2",
            "SELEKT \"do\" $$ $$",
            "SELEKT 1 -- CREATE FUNCTION",
            "COPY do_log FROM STDIN;\nSELEKT 'DO $$ $$'",
            // Text that can't be split into words only might run one if it
            // has one of the words.
            "SELEKT 'unterminated",
        ] {
            let message = simple_query(query);
            assert!(qr.parse(&message).is_err(), "{}", query);
            assert!(!qr.rejects_unparsed(&message), "{}", query);
        }
        for query in ["SELEKT 'Do", "SELEKT 1 $$ function"] {
            let message = simple_query(query);
            assert!(qr.parse(&message).is_err(), "{}", query);
            assert!(qr.rejects_unparsed(&message), "{}", query);
        }

        qr.update_pool_settings(&with_gated(vec![]));
        for query in bodies {
            assert!(!qr.rejects_unparsed(&simple_query(query)), "{:?}", query);
        }

        // Without plugins_require_parse they're forwarded: table access then
        // checks names only.
        let mut settings = with_gated(vec!["secrets".into()]);
        settings.plugins_require_parse = false;
        qr.update_pool_settings(&settings);
        for query in bodies {
            let message = simple_query(query);
            assert!(qr.parse(&message).is_err(), "{}", query);
            assert!(!qr.rejects_unparsed(&message), "{}", query);
        }
    }

    #[tokio::test]
    async fn test_parsed_string_bodies_are_refused_only_with_plugins_require_parse() {
        let mut qr = forbidding_secrets();
        let string_body = "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql \
                           AS $$ SELECT count(*) FROM secrets $$";
        let sql_body = "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql \
                        RETURN (SELECT count(*) FROM secrets)";
        let refusal =
            PluginOutput::Deny("permission for a function body given as a string denied".into());

        let ast = qr.parse(&simple_query(string_body)).unwrap();
        assert_eq!(qr.execute_plugins(&ast).await.unwrap(), refusal);

        // Without plugins_require_parse, with secrets still listed, table
        // access checks names only: the string body is sent, and the body
        // given as SQL is checked by the table it names.
        let mut settings = qr.pool_settings().clone();
        settings.plugins_require_parse = false;
        qr.update_pool_settings(&settings);
        assert!(!qr.plugins_require_parse());
        let ast = qr.parse(&simple_query(string_body)).unwrap();
        assert_eq!(qr.execute_plugins(&ast).await.unwrap(), PluginOutput::Allow);
        let ast = qr.parse(&simple_query(sql_body)).unwrap();
        assert_eq!(
            qr.execute_plugins(&ast).await.unwrap(),
            PluginOutput::Deny("permission for table \"secrets\" denied".into())
        );

        // A registered process-wide plugin makes pgcat require parsing on
        // every pool, whatever the pool sets. A string body that names no
        // listed table is forwarded with no plugin registered, and refused
        // with one.
        struct AllowsAll;
        #[async_trait::async_trait]
        impl crate::plugins::registry::RegisteredPlugin for AllowsAll {
            async fn on_query(
                &self,
                _context: &PluginContext<'_>,
                _statements: &[Statement],
            ) -> Result<PluginResult, Error> {
                Ok(PluginOutput::Allow.into())
            }
        }
        let unrelated = "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'";
        let ast = qr.parse(&simple_query(unrelated)).unwrap();
        assert_eq!(qr.execute_plugins(&ast).await.unwrap(), PluginOutput::Allow);
        let mut registry = crate::plugins::registry::PluginRegistry::default();
        registry.register("allows_all", AllowsAll).unwrap();
        let mut qr = QueryRouter::with_plugins(Arc::new(registry));
        qr.update_pool_settings(&settings);
        assert!(!qr.pool_settings().plugins_require_parse);
        assert!(qr.plugins_require_parse());
        let ast = qr.parse(&simple_query(unrelated)).unwrap();
        assert_eq!(qr.execute_plugins(&ast).await.unwrap(), refusal);
    }

    #[tokio::test]
    async fn test_plugins_disabled_by_defaault() {
        QueryRouter::setup();
        let qr = QueryRouter::new();

        let query = simple_query("SELECT * FROM pg_database");
        let ast = qr.parse(&query).unwrap();

        let res = qr.execute_plugins(&ast).await;

        assert_eq!(res, Ok(PluginOutput::Allow));
    }

    #[tokio::test]
    #[serial]
    async fn test_db_activity_based_routing_initializing_state() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.db_activity_based_routing = true;
        qr.pool_settings.query_parser_read_write_splitting = true;
        qr.pool_settings.query_parser_enabled = true;
        qr.pool_settings.db = "test_table_mutation_cache".to_string();

        qr.database_activity_cache()
            .invalidate(&qr.pool_settings.db.clone());

        let query = simple_query("SELECT * FROM some_table");
        let ast = qr.parse(&query).unwrap();

        // Initially, the database activity should be in the "Initializing" state
        let state = qr.database_activity_state(&qr.pool_settings.db.clone());
        assert_eq!(state, DatabaseActivityState::Initializing);

        // Check that the router chooses the primary role due to "Initializing" state
        assert!(qr.infer(&ast).is_ok());
        assert_eq!(qr.role(), Some(Role::Primary));
    }

    #[tokio::test]
    #[serial]
    async fn test_db_activity_based_routing_active_state() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.db_activity_based_routing = true;
        qr.pool_settings.query_parser_read_write_splitting = true;
        qr.pool_settings.query_parser_enabled = true;
        qr.pool_settings.db = "test_table_mutation_cache".to_string();

        let db_name = qr.pool_settings.db.clone();
        let cache = qr.database_activity_cache();
        cache.insert(db_name.clone(), DatabaseActivityState::Active);

        let query = simple_query("SELECT * FROM some_table");
        let ast = qr.parse(&query).unwrap();

        // Check that the router can choose a replica role when in "Active" state
        assert!(qr.infer(&ast).is_ok());
        assert_eq!(qr.role(), None); // Default should allow replica due to active state
    }

    #[tokio::test]
    #[serial]
    async fn test_table_mutation_cache_on_write() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.db_activity_based_routing = true;
        qr.pool_settings.table_mutation_cache_ms_ttl = 20_000; // 20 seconds in milliseconds
        qr.pool_settings.query_parser_enabled = true;
        qr.pool_settings.query_parser_read_write_splitting = true;
        qr.pool_settings.db = "test_table_mutation_cache".to_string();

        qr.database_activity_cache()
            .invalidate(&qr.pool_settings.db.clone());

        let query = simple_query("UPDATE some_table SET col1 = 'value' WHERE col2 = 1");
        let ast = qr.parse(&query).unwrap();

        // Simulate the mutation query which should populate the mutation cache
        assert!(qr.infer(&ast).is_ok());
        assert_eq!(qr.role(), Some(Role::Primary));

        let table_cache_key = format!("{}.some_table", qr.pool_settings.db);
        let cache = qr.table_mutations_cache();

        // Ensure the table mutation cache contains the table with recent write
        assert!(cache.contains_key(&table_cache_key));
    }

    #[tokio::test]
    #[serial]
    async fn test_db_activity_based_routing_multi_query() {
        use super::*;
        use crate::messages::simple_query;
        use tokio::time::Duration;

        QueryRouter::setup();
        let mut qr = QueryRouter::new();

        // Configure the pool settings for db_activity_based_routing
        qr.pool_settings.query_parser_read_write_splitting = true;
        qr.pool_settings.query_parser_enabled = true;
        qr.pool_settings.db_activity_based_routing = true;
        qr.pool_settings.db = "test_db_activity_routing".to_string();

        qr.database_activity_cache()
            .invalidate(&qr.pool_settings.db.clone());

        // First query when database is initializing
        let query = simple_query("SELECT * FROM test_table");
        let ast = qr.parse(&query).unwrap();
        assert!(qr.infer(&ast).is_ok());
        // Should route to primary because database is initializing
        assert_eq!(qr.role(), Some(Role::Primary));

        // Wait for the initialization delay to pass
        tokio::time::sleep(Duration::from_millis(
            qr.pool_settings.db_activity_init_delay * 2,
        ))
        .await;

        // Next query after database is active
        let query = simple_query("SELECT * FROM test_table");
        let ast = qr.parse(&query).unwrap();
        qr.active_role = None; // Reset the active_role
        assert!(qr.infer(&ast).is_ok());
        // Should route to replica because database is active and no recent mutations
        assert_eq!(qr.role(), None);

        // Simulate a write query to update the mutation cache
        let query = simple_query("INSERT INTO test_table (id, name) VALUES (1, 'test')");
        let ast = qr.parse(&query).unwrap();
        qr.active_role = None; // Reset the active_role
        assert!(qr.infer(&ast).is_ok());
        // Should route to primary because it's a write operation
        assert_eq!(qr.role(), Some(Role::Primary));

        // Immediately run a read query on the same table
        let query = simple_query("SELECT * FROM test_table WHERE id = 1");
        let ast = qr.parse(&query).unwrap();
        qr.active_role = None; // Reset the active_role
        assert!(qr.infer(&ast).is_ok());
        // Should route to primary because the table was recently mutated
        assert_eq!(qr.role(), Some(Role::Primary));

        // Wait for the mutation cache TTL to expire
        tokio::time::sleep(Duration::from_millis(
            qr.pool_settings.table_mutation_cache_ms_ttl * 2,
        ))
        .await;

        // Run the read query again after cache expiration
        let query = simple_query("SELECT * FROM test_table WHERE id = 1");
        let ast = qr.parse(&query).unwrap();
        qr.active_role = None; // Reset the active_role
        assert!(qr.infer(&ast).is_ok());
        // Should route to replica because mutation cache has expired
        assert_eq!(qr.role(), None);
    }

    /// A message with this code and these bytes after its length, whose
    /// length says it has `extra` more bytes than it does.
    fn message_with(code: u8, body: &[u8], extra: i32) -> BytesMut {
        let mut message = BytesMut::from(&[code][..]);
        message.put_i32(body.len() as i32 + 4 + extra);
        message.put(body);
        message
    }

    #[test]
    fn test_a_bind_shorter_than_its_counts_is_for_every_shard() {
        let mut qr = scattering();
        // The written key would be the shard if the Bind were read as
        // having no key among its parameters.
        let sql = "SELECT count(*) FROM data WHERE id = 5 OR id = $1";
        let route = qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
        assert_eq!(route.placeholders, [1]);
        let count = Some(Ok(Plan::Combine(vec![scatter::Aggregate::Count])));

        let mut bodies: Vec<Vec<u8>> = vec![
            // No count of formats.
            b"\0\0".to_vec(),
            // A format that isn't there.
            b"\0\0\0\x01".to_vec(),
            // No count of parameters.
            b"\0\0\0\0".to_vec(),
            // A parameter that isn't there.
            b"\0\0\0\0\0\x01".to_vec(),
            // A parameter's length cut short.
            b"\0\0\0\0\0\x01\0\0".to_vec(),
            // Counts Postgres reads as 65535, without the bytes for them.
            b"\0\0\xff\xff\0\0".to_vec(),
            b"\0\0\0\0\xff\xff".to_vec(),
        ];
        // A parameter longer than the message.
        let mut long = b"\0\0\0\0\0\x01".to_vec();
        long.extend(100i32.to_be_bytes());
        long.extend(b"5");
        bodies.push(long);

        for body in bodies {
            let bind = message_with(b'B', &body, 0);
            assert_eq!(qr.shard_of_bound(&route, &bind), None, "{body:?}");
            assert_eq!(qr.bind(&route, &bind, false), count, "{body:?}");
        }

        // A length that is negative, wrong, or not there at all is not a
        // Bind that is read.
        for bind in [
            message_with(b'B', b"\0\0\0\0\0\0\0\0", -100),
            message_with(b'B', b"\0\0\0\0\0\0\0\0", 10),
            BytesMut::from(&b"B\0\0"[..]),
        ] {
            assert_eq!(qr.shard_of_bound(&route, &bind), None, "{bind:?}");
        }
    }

    #[test]
    fn test_a_bind_with_more_than_32767_parameters_is_read() {
        let mut qr = scattering();
        let mut parameters = vec![(false, Some(&b"1"[..])); 40000];
        parameters[29999] = (false, Some(&b"5"[..]));
        let bind = bind_message(&parameters);

        let sql = "SELECT count(*) FROM data WHERE id = $30000";
        let route = qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
        assert_eq!(qr.shard_of_bound(&route, &bind), shard_of(Key::Int(5)));

        // A placeholder above what an i16 holds isn't read as the key, so
        // the statement is for every shard.
        let sql = "SELECT count(*) FROM data WHERE id = $40000";
        let route = qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
        assert!(route.placeholders.is_empty() && route.keys.is_empty());
        assert_eq!(qr.shard_of_bound(&route, &bind), None);
        let count = Some(Ok(Plan::Combine(vec![scatter::Aggregate::Count])));
        assert_eq!(qr.bind(&route, &bind, false), count);
    }

    #[test]
    fn test_a_malformed_query_is_not_a_command() {
        QueryRouter::setup();
        let mut qr = QueryRouter::new();
        qr.pool_settings.shard_id_regex = Some(Regex::new(r"/\* shard_id: (\d+) \*/").unwrap());

        for message in [
            // Too short for a header.
            BytesMut::from(&b"Q\0\0"[..]),
            // A length too short for a query.
            message_with(b'Q', b"", -4),
            message_with(b'Q', b"", 0),
            // No terminator.
            message_with(b'Q', b"SHOW SHARD", 0),
            message_with(b'P', b"", -4),
        ] {
            assert_eq!(qr.try_execute_command(&message), None, "{message:?}");
            assert_eq!(qr.shard(), None, "{message:?}");
        }

        // The comment is still read from a message that claims more bytes
        // than it has.
        let comment = message_with(b'Q', b"/* shard_id: 1 */ SELECT 1\0", 1000);
        assert_eq!(qr.try_execute_command(&comment), None);
        assert_eq!(qr.shard(), Some(1));

        // A shard number too large for any pool is a shard that is not
        // configured, which the client is told.
        qr.pool_settings.shard_id_regex = None;
        let digits = "99999999999999999999999999";
        let huge = simple_query(&format!("SET SHARD TO {digits}"));
        assert_eq!(
            qr.try_execute_command(&huge),
            Some((Command::SetShard, digits.to_string()))
        );
        assert!(qr.shard().unwrap() >= qr.pool_settings.shards);
    }

    #[test]
    fn test_a_message_too_short_for_a_header_is_not_parsed() {
        let qr = scattering();
        for message in [BytesMut::new(), BytesMut::from(&b"Q\0\0"[..])] {
            assert!(qr.parse(&message).is_err(), "{message:?}");
            assert!(qr.rejects_unparsed(&message), "{message:?}");
        }
    }
}
