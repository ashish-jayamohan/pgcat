//! Sharding-key extraction, `Bind` parameter inspection, multi-row `INSERT`
//! splitting, and scatter routing for [`QueryRouter`].

use bytes::{Buf, BytesMut};
use log::debug;
use std::collections::BTreeMap;
use std::io::Cursor;
use std::mem;

use super::{Chose, QueryRouter};
use crate::config::DefaultShard;
use crate::distributed::Control;
use crate::errors::Error;
use crate::messages::{BytesMutReader, CheckedReader};
use crate::pool::NOWHERE;
use crate::scatter::{self, Local, Plan, Rows};
use crate::sharding::{Key, KeyType};
use crate::sql::{self, ast, Statement, Visitor};

#[derive(PartialEq, Debug)]
pub enum ShardingKey {
    /// Literal key text as written in the SQL query.
    Value(String),
    /// 1-based parameter placeholder index (for example, `$1`).
    Placeholder(i16),
}

/// Error message used when refusing writes to a replicated table without two-phase commit.
pub(super) const NOT_IN_TWO_PHASES: &str = "a write to a table that every shard holds all of needs `two_phase_commit`: without it, one shard could commit the rows and another fail to";

/// Precomputed routing metadata for a parsed statement, reused across `Bind` messages.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Route {
    /// 1-based parameter indices that supply the statement's sharding key.
    pub placeholders: Vec<i16>,
    /// Multi-shard scatter plan when no single shard is selected and the pool
    /// defaults to all shards, or an error explaining why the statement cannot scatter.
    pub scatter: Option<Result<Plan, &'static str>>,
    /// Literal sharding keys extracted from the statement text.
    pub keys: Vec<Key>,
    /// Parameter type OIDs declared in the `Parse` message (`0` or omitted means Postgres infers the type).
    pub types: Vec<i32>,
    /// `true` when every statement in the message is a read-only `SELECT` without row locks.
    pub reads: bool,
    /// Transaction control action represented by the statement, if any.
    pub control: Option<Control>,
    /// Fixed refusal reason when the statement must be rejected regardless of target shard.
    pub refused: Option<&'static str>,
}

/// Unwraps the inner [`Statement`] from an optional AST node field.
pub(crate) fn node(holder: &Option<Box<ast::Node>>) -> Option<&Statement> {
    holder.as_ref()?.node.as_ref()
}

/// Summary of tables, predicates, and written columns referenced by a statement,
/// used for sharding-key extraction and table mutation tracking.
#[derive(Default)]
pub(super) struct Touched<'a> {
    /// Top-level tables read or written by the statement (excluding subqueries).
    pub(super) tables: Vec<&'a ast::RangeVar>,
    /// `WHERE` clauses and `ON` clauses of inner joins that constrain the result rows.
    conditions: Vec<&'a Statement>,
    /// `(column, value)` pairs from `INSERT INTO t (column) VALUES (value)`.
    inserted: Vec<(&'a str, &'a Statement)>,
    /// Column names assigned by `UPDATE ... SET` or `ON CONFLICT DO UPDATE SET`.
    updated: Vec<&'a str>,
}

impl<'a> Touched<'a> {
    /// Extracts touched tables, conditions, and written columns from a DML or `COPY TO`
    /// statement. Returns `None` for statements that neither query nor write rows.
    pub(super) fn by(statement: &'a Statement) -> Option<Touched<'a>> {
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

    /// Collects tables and filter conditions from a `SELECT`, or `(column, value)`
    /// pairs from a `VALUES` clause. Set operations such as `UNION` yield nothing.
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

    /// Walks all items in a `FROM` or `USING` clause, including nested joins.
    fn from(&mut self, items: &'a [ast::Node]) {
        for item in items {
            self.joined(item.node.as_ref(), true);
        }
    }

    /// Walks a join tree item. `filters` is `true` only when predicates on `item`
    /// filter the overall `FROM` result; it becomes `false` on the nullable side
    /// of an outer join, where unmatched rows are padded with `NULL`.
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
                // An inner join keeps only rows matching its `ON` clause, so its
                // predicate constrains the sharding key just like a `WHERE` clause
                // (for example, `SELECT * FROM t INNER JOIN b ON b.sharding_key = 5`).
                if filters && kind == JoinInner {
                    self.conditions.extend(node(&join.quals));
                }
            }
            _ => (),
        }
    }
}

/// Returns the mutable `VALUES` [`ast::SelectStmt`] backing an `INSERT` statement.
fn values(insert: &mut Statement) -> Option<&mut ast::SelectStmt> {
    let Statement::InsertStmt(insert) = insert else {
        return None;
    };
    match &mut insert.select_stmt.as_mut()?.node {
        Some(Statement::SelectStmt(values)) => Some(values),
        _ => None,
    }
}

/// Extracts the target column name from an `INSERT` column list or `UPDATE` assignment.
fn column(target: &ast::Node) -> Option<&str> {
    match &target.node {
        Some(Statement::ResTarget(target)) => Some(&target.name),
        _ => None,
    }
}

/// Collects sharding keys pinned by `key = value` predicates inside `condition`,
/// traversing `AND` and `OR` expressions. `is_key` matches one- or two-part
/// column references against the pool's configured sharding key.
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
        // If any branch of an `OR` does not pin a sharding key, that branch can
        // match rows on any shard, so the `OR` as a whole pins no shard.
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
        // Matches `sharding_key = value` (column on the left); `value = sharding_key`
        // is valid SQL but uncommon in ORM-generated queries.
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

/// Extracts a sharding key literal or parameter placeholder (`$1`) matching
/// `key_type`, unwrapping lossless casts to the same key type. Returns `None`
/// when Postgres might interpret the value differently from pgcat—such as a
/// lossy cast (`3.7::bigint` rounds to `4`), `NULL`, `DEFAULT`, or padded text
/// (`' 3'` parses as `3` for `bigint`).
fn sharding_key(value: &Statement, key_type: KeyType) -> Option<ShardingKey> {
    use ast::a_const::Val;

    match value {
        Statement::AConst(constant) => {
            let written = match constant.val.as_ref()? {
                Val::Ival(number) => number.ival.to_string(),
                // Integers larger than 32 bits arrive as `Fval`; normalize to
                // canonical decimal text without leading zeros to match Postgres.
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

/// Returns `true` if `type_name` is a value-preserving type for `key_type`
/// (for example, `int2`/`int4`/`int8` for integer keys, excluding types such as
/// `numeric` that can round or `varchar(2)` that can truncate).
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

/// Returns `true` for a `SELECT` statement that neither modifies data nor locks rows.
fn reads(statement: &Statement) -> bool {
    matches!(statement, Statement::SelectStmt(select) if !writes(select))
}

/// Returns `true` if `select` writes data or acquires row locks anywhere in its
/// AST, including CTEs (`WITH x AS (DELETE ...)`), subqueries, `UNION` branches,
/// or `SELECT ... INTO` table creation.
pub(crate) fn writes(select: &ast::SelectStmt) -> bool {
    has_writes(select, true)
}

/// Returns `true` if `select` modifies data (`INSERT`, `UPDATE`, `DELETE`, `MERGE`,
/// or `SELECT ... INTO`), ignoring row locks (`FOR UPDATE`/`FOR SHARE`) that are
/// safe to execute on a single shard.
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
    /// Computes the reusable [`Route`] for a parsed message so subsequent `Bind`
    /// executions can pick a shard or scatter plan without reparsing.
    pub fn route_of(&self, ast: &[Statement]) -> Route {
        let mut route = Route::default();
        let schema = self.pool_settings.schema.load();
        // Guard pgcat's internal two-phase-commit decision table whenever this pool
        // uses 2PC, spans multiple shards that another pool's 2PC might share, or
        // already has decisions recorded in its loaded schema.
        if self.pool_settings.two_phase_commit || self.pool_settings.shards > 1 || schema.decisions
        {
            route.refused = ast
                .iter()
                .find_map(|q| scatter::refused_anywhere(q, &schema));
        }
        // Match `infer`, which skips sharding-key extraction when read/write splitting is off.
        if !self.pool_settings.query_parser_read_write_splitting {
            return route;
        }
        let every_shard = self.pool_settings.default_shard == DefaultShard::All;
        let key = self.key_column().unwrap_or_default();

        for q in ast {
            // Replicated writes must reach every shard regardless of any key predicate,
            // and refused statements, unloaded schemas, key updates, or non-colocated
            // queries must bypass single-shard routing.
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
            // Record the scatter plan for the first statement that may not resolve
            // to a single shard (either no key was found or bound parameters may vary).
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

    /// Returns the multi-shard execution [`Plan`] for `route` when the statement
    /// must scatter (or an error explaining why it is refused), or `None` when
    /// scattering does not apply.
    pub fn every_shard(&self, route: &Route) -> Option<Result<Plan, &'static str>> {
        if let Some(why) = route.refused {
            return Some(Err(why));
        }
        let plan = route.scatter.clone().filter(|_| self.scatters())?;
        let settings = &self.pool_settings;
        Some(match plan {
            // Without two-phase commit, a partial commit across shards would leave
            // replicated tables permanently divergent.
            Ok(Plan::Replicate { .. }) if settings.shards > 1 && !settings.two_phase_commit => {
                Err(NOT_IN_TWO_PHASES)
            }
            plan => plan,
        })
    }

    /// Returns `true` when statements with no resolved shard should scatter across
    /// every shard (pool default is `All`, client has not pinned a shard, and shard
    /// inference is active).
    pub fn scatters(&self) -> bool {
        self.pool_settings.default_shard == DefaultShard::All
            && self.chose == Chose::Nothing
            && self.infers_shard()
    }

    /// Extracts the single target shard (if any) and sharding-key placeholder
    /// indices from `q`.
    pub(super) fn infer_shard(&self, q: &Statement) -> Result<(Option<usize>, Vec<i16>), Error> {
        let (keys, placeholders) = self.keys_of(q)?;
        Ok((self.one_shard(&keys), placeholders))
    }

    /// Returns the single shard shared by all `keys`, or `None` if `keys` is empty
    /// or spans multiple shards. If any key maps to `NOWHERE`, returns `Some(NOWHERE)`
    /// because `NOWHERE` (`usize::MAX`) dominates all shard indices.
    fn one_shard(&self, keys: &[Key]) -> Option<usize> {
        let shards: Vec<usize> = keys.iter().map(|key| self.shard_of(key)).collect();
        let (first, last) = (*shards.iter().min()?, *shards.iter().max()?);
        (first == last || last == NOWHERE).then_some(last)
    }

    /// Extracts literal sharding keys and parameter placeholder indices from `q`.
    /// Returns an error if an `UPDATE` or `ON CONFLICT DO UPDATE` modifies the
    /// sharding key column.
    fn keys_of(&self, q: &Statement) -> Result<(Vec<Key>, Vec<i16>), Error> {
        let none = Ok((Vec::new(), Vec::new()));
        let Some(touched) = Touched::by(q) else {
            return none;
        };
        let Some(key) = &self.pool_settings.automatic_sharding_key else {
            return none;
        };
        // Configured as `table.column`, or `*.column` to match any table.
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

        // An unqualified column belongs to the statement's sole table when only one
        // table is referenced (ignoring schema qualification).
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
                // If any inserted row has an unreadable key (such as `DEFAULT` or
                // `NULL`), it could belong to a different shard, so bail out.
                keys.push(match sharding_key(value, key_type) {
                    Some(key) => key,
                    None => return none,
                });
            }
        }
        // Extracted keys contain query literals, so suppress them when redacting queries.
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

    /// Splits a multi-row `INSERT ... VALUES` statement into one `INSERT` per
    /// target shard, resolving each row's sharding key from literals or from `bind`
    /// (`(bind_message, declared_param_types)`). Returns `None` if the `INSERT` is
    /// not a plain `VALUES` list or if any row lacks a readable sharding key.
    pub(super) fn split(
        &self,
        insert: &ast::InsertStmt,
        bind: Option<(&BytesMut, &[i32])>,
    ) -> Option<BTreeMap<usize, Statement>> {
        let mut part = Statement::InsertStmt(Box::new(insert.clone()));
        let rows = mem::take(&mut values(&mut part)?.values_lists);
        // Reject `VALUES` clauses with trailing modifiers such as `LIMIT` or `ORDER BY`
        // that could change which rows are inserted.
        let only_rows = ast::SelectStmt {
            limit_option: ast::LimitOption::Default.into(),
            op: ast::SetOperation::SetopNone.into(),
            ..Default::default()
        };
        if *values(&mut part)? != only_rows {
            return None;
        }

        // Reuse `infer_shard` on a single-row `INSERT` to extract each row's shard.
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

    /// Produces the `(shard, optional_rewritten_statement)` pairs needed to
    /// execute `plan`. Returns `None` if a `Plan::Insert` cannot be split by row.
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
            // DataFusion runs locally inside pgcat, so send the describe/prepare
            // probe to one random shard instead of executing on every shard.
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

    /// Creates a local DataFusion execution context over all shards for `sql` in
    /// the given Postgres `TimeZone`. Returns `None` when built without the
    /// `datafusion` feature.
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

    /// Returns the lowercase column portion of `automatic_sharding_key`.
    fn key_column(&self) -> Option<String> {
        let key = self.pool_settings.automatic_sharding_key.as_ref()?;
        Some(key.split_once('.')?.1.to_lowercase())
    }

    /// Prepares a `COPY FROM` row splitter for multi-shard copy data. Returns
    /// `None` if pgcat cannot parse the copy format or identify the sharding key
    /// column (`Rows::of`).
    pub fn copy_rows(&self, copy: &ast::CopyStmt) -> Option<Rows> {
        let limit = self.pool_settings.scatter_memory_limit;
        Rows::of(copy, &self.key_column()?, limit)
    }

    /// Computes the target shard for a text-encoded sharding key.
    pub fn shard_of_text(&self, key: &[u8]) -> Option<usize> {
        Some(self.shard_of(&self.key_type().parameter(key, false)?))
    }

    /// Routes a Postgres `Bind` message using its bound sharding-key parameters.
    /// Updates the active shard unless the client already holds a server (`holds`).
    /// When no single shard is determined, returns the scatter plan or refusal.
    pub fn bind(
        &mut self,
        route: &Route,
        message: &BytesMut,
        holds: bool,
    ) -> Option<Result<Plan, &'static str>> {
        if route.refused.is_some() {
            return self.every_shard(route);
        }
        // Skip shard inference when automatic sharding is off or pinned by tenant.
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

    /// Resolves the single target shard for a `Bind` message, combining bound
    /// parameter keys with literal keys from `route`.
    pub fn shard_of_bound(&self, route: &Route, message: &BytesMut) -> Option<usize> {
        // An unreadable parameter could target any shard, so fall back to `None`.
        let bound = self.keys_of_bind(&route.placeholders, &route.types, message)?;
        let key = self.one_shard(&bound);
        // Bound parameters spanned multiple shards; literal keys cannot resolve that conflict.
        if key.is_none() && !bound.is_empty() {
            return None;
        }
        // Recompute from the stored literal keys because pool shards may have changed since Parse.
        let written = self.one_shard(&route.keys);
        match (key, written) {
            (Some(NOWHERE), _) | (_, Some(NOWHERE)) => Some(NOWHERE),
            // If bound and literal keys target different shards, scatter when possible;
            // otherwise keep the bound key's shard.
            (Some(key), Some(written)) if key != written => {
                self.every_shard(route).is_none().then_some(key)
            }
            _ => key.or(written),
        }
    }

    /// Returns `true` if all literal sharding keys in `route` (together with the
    /// shard `on` of a server the client already holds) map to the same shard.
    pub fn one_server(&self, route: &Route, on: Option<usize>) -> bool {
        let mut shards = route.keys.iter().map(|key| self.shard_of(key)).chain(on);
        let first = shards.next();
        shards.all(|shard| Some(shard) == first)
    }

    /// Resolves the single shard targeted by the sharding-key parameters in a `Bind` message.
    fn shard_of_bind(
        &self,
        placeholders: &[i16],
        types: &[i32],
        message: &BytesMut,
    ) -> Option<usize> {
        self.one_shard(&self.keys_of_bind(placeholders, types, message)?)
    }

    /// Extracts sharding-key values from a Postgres `Bind` (`'B'`) message for the
    /// 1-based parameter indices in `placeholders`, using `types` from the matching
    /// `Parse` message (`0` or omitted means Postgres infers the type). Returns
    /// `None` if the message is malformed, a key parameter is `NULL`, or a parameter
    /// uses a type that Postgres may convert differently from pgcat (such as `numeric`
    /// with a fraction or `text` for an `int8` key).
    fn keys_of_bind(
        &self,
        placeholders: &[i16],
        types: &[i32],
        message: &BytesMut,
    ) -> Option<Vec<Key>> {
        debug!("Parsing bind message");

        let mut message_cursor = Cursor::new(message);

        // Treat a truncated or unreadable Bind message as potentially targeting any shard.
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

        // Parameter format codes (`0` = text, `1` = binary): empty means all text,
        // a single entry applies to every parameter, otherwise one per parameter.
        // Postgres interprets wire counts as unsigned 16-bit integers, so any
        // count mismatch causes us to bail out rather than misread a key.
        let formats: Vec<i16> = (0..message_cursor.take_count().ok()?)
            .map(|_| message_cursor.take_i16())
            .collect::<Result<_, _>>()
            .ok()?;

        let num_parameters = message_cursor.take_count().ok()?;

        for i in 0..num_parameters {
            // Postgres parameter placeholders are 1-based, and extracted key
            // placeholder indices fit in `i16`.
            let is_key = i16::try_from(i + 1).is_ok_and(|p| placeholders.contains(&p));
            // In Postgres Bind messages, a length of `-1` encodes `NULL` with no payload bytes.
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
            // A text-encoded `numeric` with only an optional sign and digits represents
            // an exact integer; fractional or scientific notation may be rounded by Postgres.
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

    /// Returns the single sharding key that routed a read-only statement (using the
    /// pinned `tenant` if tenant-sharded, otherwise the unique key across `route`
    /// and `bind`), provided that key maps to the router's active shard.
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
        // Omit the key if the client explicitly routed to a different shard.
        (Some(self.shard_of(&key)) == self.shard()).then_some(key)
    }
}
