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
    /// The key as the query writes it.
    Value(String),
    Placeholder(i16),
}

/// Why a write to a table that every shard holds all of is refused.
pub(super) const NOT_IN_TWO_PHASES: &str = "a write to a table that every shard holds all of needs `two_phase_commit`: without it, one shard could commit the rows and another fail to";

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

/// The node a tree's field holds, if it holds one.
pub(crate) fn node(holder: &Option<Box<ast::Node>>) -> Option<&Statement> {
    holder.as_ref()?.node.as_ref()
}

/// What a statement says about the rows it touches: enough to pick a shard,
/// and to remember which tables were written.
#[derive(Default)]
pub(super) struct Touched<'a> {
    /// The tables it reads and writes, outside subqueries.
    pub(super) tables: Vec<&'a ast::RangeVar>,
    /// Its WHERE, and the ON of its inner joins.
    conditions: Vec<&'a Statement>,
    /// Each `column` and `value` of `INSERT INTO t (column) VALUES (value)`.
    inserted: Vec<(&'a str, &'a Statement)>,
    /// The columns an UPDATE sets.
    updated: Vec<&'a str>,
}

impl<'a> Touched<'a> {
    /// `None` for a statement that is neither a query nor a write of rows.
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

    /// The shard of a statement, from the sharding key's value in it, and the
    /// parameters that are its sharding key.
    pub(super) fn infer_shard(&self, q: &Statement) -> Result<(Option<usize>, Vec<i16>), Error> {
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

    /// An INSERT's rows as an INSERT for each shard: of the rows whose
    /// sharding key, a value or a parameter of `bind`, is on that shard.
    /// `bind` is a Bind and the types its Parse gave the parameters.
    /// `None` if a row doesn't say its key, or the INSERT isn't of rows.
    pub(super) fn split(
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
}
