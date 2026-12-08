//! Statements that no single shard can answer, run on every shard.
//!
//! When the query router finds no one shard for a statement, it calls
//! [`plan`] (`QueryRouter::route_of`). The [`Plan`] says what each shard is
//! sent and how the shards' replies become the client's one reply:
//!
//! - `Append`, `Combine`, `Write` and `Replicate`: every shard is sent the
//!   client's statement as it is.
//! - `Insert`: each shard is sent an INSERT of only the rows whose sharding
//!   key belongs to it (`QueryRouter::split`).
//! - `Copy`: every shard runs the COPY and is sent only its rows of the
//!   client's data, which [`Rows`] splits by sharding key.
//! - `Sorted`: every shard is sent a rewritten SELECT that also returns the
//!   values pgcat merges the shards' rows by ([`Sorted`]).
//! - `DataFusion`: one shard is asked to describe the statement, and pgcat
//!   then asks shards for the rows of the tables it reads and runs it
//!   itself ([`Local`], only with the `datafusion` feature).
//!
//! `Client::scatter` (under `src/client/`) sends the parts and passes every
//! reply to a [`Gather`], whose module doc describes how the replies are
//! read and merged. `plan` refuses, with the message the client gets, a
//! statement whose answer pgcat can't build from the shards' replies.
//! `joins` decides whether the sharded tables of a statement are
//! co-located, so that each shard's rows are right on their own.

#[cfg(feature = "datafusion")]
mod avg;
#[cfg(feature = "datafusion")]
mod checked;
mod copy;
mod gather;
mod joins;
#[cfg(feature = "datafusion")]
mod local;
mod sorted;
#[cfg(feature = "datafusion")]
mod zone;

/// Without the `datafusion` feature, `Local::new` always returns `None`,
/// so pgcat never answers a statement itself.
#[cfg(not(feature = "datafusion"))]
mod local {
    use std::sync::Arc;

    use bytes::BytesMut;

    use crate::messages::BindParams;
    use crate::schema::Schema;

    pub enum Local {}

    impl Local {
        pub fn new(_: &str, _: Arc<Schema>, _: usize, _: usize, _: u64) -> Option<Local> {
            None
        }

        pub fn in_zone(self, _: Option<&str>) -> Local {
            match self {}
        }

        pub fn bind(self, _: BindParams, _: i32) -> Local {
            match self {}
        }

        pub fn bound(&self) -> bool {
            match *self {}
        }

        pub async fn ask(&mut self) -> Vec<(usize, String)> {
            match *self {}
        }

        pub fn read(&mut self, _: &[u8]) -> Result<(), String> {
            match *self {}
        }

        pub async fn rows(&mut self) -> Result<Option<(BytesMut, u64)>, String> {
            match *self {}
        }
    }
}

pub use copy::Rows;
pub use gather::Gather;
pub use local::Local;
pub use sorted::Sorted;

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use crate::codec::{INT2_OID, INT4_OID, INT8_OID};
use crate::messages::BindParams;
use crate::plugins::table_access::{listed_tables, with_held};
use crate::query_router::{modifies, node, writes};
use crate::schema::Schema;
use crate::sql::{self, ast, Statement};

/// How many rows a LIMIT lets through, or an OFFSET skips: a number, or
/// the index of the parameter whose Bind value gives it (`$1` is 0).
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Count {
    Rows(u64),
    Param(usize),
}

impl Count {
    /// The number of rows this count stands for, given a Bind's parameter
    /// values and their declared types. Without a Bind, a parameter gives
    /// `all`. A NULL value gives `all`, and so does a negative one, which
    /// the shards reject anyway. `None` if the parameter isn't an integer:
    /// declared with a type other than int2, int4 or int8, which the shards
    /// would round or not read as a count, or a value pgcat can't read.
    pub fn rows(self, bind: Option<(&BindParams, &[i32])>, all: u64) -> Option<u64> {
        let (index, (params, types)) = match (self, bind) {
            (Count::Rows(rows), _) => return Some(rows),
            (Count::Param(_), None) => return Some(all),
            (Count::Param(index), Some(bind)) => (index, bind),
        };
        // A Bind without this parameter is rejected by the shards, so the
        // count it gives doesn't matter.
        let Some(value) = (index < params.len())
            .then(|| params.value(index))
            .flatten()
        else {
            return Some(all);
        };
        // A parameter of undeclared type (0) is a bigint: the server types
        // it from the LIMIT or OFFSET, as `counts` only accepts a parameter
        // that appears nowhere else in the statement.
        let rows: i64 = match (params.format(index), types.get(index).unwrap_or(&0), value) {
            (_, type_oid, _) if ![0, INT2_OID, INT4_OID, INT8_OID].contains(type_oid) => {
                return None
            }
            // Postgres ignores spaces around an integer in text.
            (0, _, text) => std::str::from_utf8(text).ok()?.trim_ascii().parse().ok()?,
            (_, &INT2_OID, &[a, b]) => i16::from_be_bytes([a, b]).into(),
            (_, &INT4_OID, bytes) => i32::from_be_bytes(bytes.try_into().ok()?).into(),
            (_, _, bytes) => i64::from_be_bytes(bytes.try_into().ok()?),
        };
        Some(rows.try_into().unwrap_or(all))
    }
}

/// How the shards' replies to a statement become one reply.
#[derive(Debug, PartialEq, Clone)]
pub enum Plan {
    /// Every shard runs the statement as it is, and the reply is all the
    /// shards' rows, cut off after `limit` rows (`u64::MAX` without a
    /// LIMIT).
    Append { limit: Count },

    /// Each shard returns one row of aggregates, and so does the reply: each
    /// of its columns combines the shards' values of that column as its
    /// aggregate says (counts and sums are added, the least min and the
    /// greatest max are kept).
    Combine(Vec<Aggregate>),

    /// Each shard runs a rewritten SELECT that sorts its rows, or its groups
    /// of them, as this says. pgcat merges the shards' rows into one order,
    /// and combines the rows that different shards return for one group
    /// into one row.
    Sorted(Arc<Sorted>),

    /// The shards' replies to the statement can't be combined into its
    /// answer, as for a join of sharded tables on columns other than the
    /// sharding key. pgcat asks the shards for the rows of the tables the
    /// statement reads and runs it itself with DataFusion.
    DataFusion,

    /// Each shard is sent this INSERT with only the rows whose sharding key
    /// belongs to it (`QueryRouter::split`). The reply is the rows the
    /// shards return, if the INSERT returns any, and the total number of
    /// rows they inserted.
    Insert(Arc<ast::InsertStmt>),

    /// Every shard runs this COPY and is sent only the rows of the client's
    /// data whose sharding key belongs to it (`QueryRouter::copy_rows`).
    /// The reply gives the total number of rows copied.
    Copy(Arc<ast::CopyStmt>),

    /// Every shard runs the statement as it is, and updates or deletes its
    /// own rows of a sharded table. The reply is the rows the shards
    /// return, if the statement returns any, and the total number of rows
    /// written. The string is the command tag: `UPDATE` or `DELETE`.
    Write(&'static str),

    /// Every shard runs the statement as it is, and writes the same rows of
    /// a table that every shard holds all of. The reply is the first
    /// shard's. Every other shard's CommandComplete and returned rows (in
    /// any order) must be the same as the first's, or the statement fails.
    Replicate {
        /// Whether it's a COPY of the client's data, which every shard is
        /// then sent all of.
        copy: bool,
    },
}

// What the client is told when pgcat refuses a statement for several
// shards (`DECISIONS`: any statement, wherever it would run).
const UNSURE: &str = "a table is sharded in one schema and not in another: name its schema";
const READS_SHARDED: &str =
    "a statement that writes a table every shard holds all of can't read a sharded table";
const SETS_KEY: &str = "the sharding key can't be updated";
const SHARDED_VIEW: &str = "views of sharded tables aren't supported";
const NONDETERMINISTIC_COLLATION: &str =
    "columns with a nondeterministic collation can't be merged across shards";
const DECISIONS: &str = "pgcat_decisions is pgcat's own table";
const SET_ALL: &str = "INTERSECT ALL and EXCEPT ALL can't be merged across shards";
const SCHEMA_NOT_LOADED: &str = "the pool's schema isn't loaded";
const NOT_FOR_SEVERAL: &str = "only a SELECT that writes nothing, an INSERT of rows, a COPY of rows from the client, or an UPDATE or a DELETE of one sharded table and tables joined to it on the sharding key, can run on several shards";

/// An aggregate whose value over all shards follows from its value on each.
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Aggregate {
    Count,
    Sum,
    Min,
    Max,
}

/// How `statement` runs on every shard, or why it can't. `Ok(None)` if it
/// doesn't have to: it names no sharded table, so any one shard has all the
/// rows it reads. `key` is the sharding key's column, in lowercase.
pub fn plan(
    statement: &Statement,
    schema: &Schema,
    key: &str,
) -> Result<Option<Plan>, &'static str> {
    if !schema.loaded {
        return Err(SCHEMA_NOT_LOADED);
    }
    let tables = Tables::of(statement, schema);
    type Condition = Option<Box<ast::Node>>;
    let colocated = |target: &Option<ast::RangeVar>, from: &[ast::Node], condition: &Condition| {
        let joined = joins::colocated(target.as_ref(), from, node(condition), schema, key);
        joined == Some(tables.sharded)
    };

    if let Some(why) = tables.refused {
        return Err(why);
    }
    let replicated = tables.replicated && !copies_out(statement);

    match statement {
        _ if tables.unsure => Err(UNSURE),
        // A row given another key would stay on a shard that isn't the
        // new key's.
        _ if updates_key(statement, schema, key) => Err(SETS_KEY),
        // A write to a table every shard holds all of must be the same on
        // every shard, but if it read a sharded table, each shard would
        // write what its own rows of that table say.
        _ if replicated && tables.sharded > 0 => Err(READS_SHARDED),
        // These would not write the same rows on every shard, or not be
        // checked: a COPY from a file or a program reads each server's own;
        // the rows a COPY (...) TO sends are only the first shard's, which
        // the others' rows aren't compared with; and a PREPAREd write runs
        // later, by an EXECUTE, on one shard.
        Statement::CopyStmt(copy) if replicated && !copies_in(copy) => Err(NOT_FOR_SEVERAL),
        Statement::PrepareStmt(_) if replicated => Err(NOT_FOR_SEVERAL),
        _ if replicated => Ok(Some(Plan::Replicate {
            copy: matches!(statement, Statement::CopyStmt(_)),
        })),
        // A COPY TO only reads. pgcat doesn't merge the COPY output of
        // several shards, so it runs only if no sharded table is named.
        Statement::CopyStmt(copy) if !copy.is_from => match tables.sharded {
            0 => Ok(None),
            _ => Err(NOT_FOR_SEVERAL),
        },
        _ if tables.sharded == 0 => Ok(None),
        Statement::SelectStmt(select) if !writes(select) => {
            // If the FROM isn't co-located, or a sharded table is named
            // outside it (in a subquery, which would see one shard's rows
            // only; `joins::colocated` counts as many as `Tables` does),
            // DataFusion runs it.
            let sorted =
                || sorted::plan(select, schema).map(|sorted| Plan::Sorted(Arc::new(sorted)));
            let merged = match colocated(&None, &select.from_clause, &select.where_clause) {
                true => whole(select, schema, key)
                    .or_else(|| match merge(select) {
                        // pgcat compares times and text for a min or max only
                        // in the form that a sorted plan has the shards send
                        // (`Sorted::picks_by_bytes`). `Combine` accepts only
                        // number columns (`gather::is_number`); it is kept
                        // when there is no sorted plan, or it needs no such
                        // form.
                        Some(Plan::Combine(of))
                            if of.contains(&Aggregate::Min) || of.contains(&Aggregate::Max) =>
                        {
                            let by_bytes =
                                |plan: &Plan| matches!(plan, Plan::Sorted(s) if s.picks_by_bytes());
                            sorted().filter(by_bytes).or(Some(Plan::Combine(of)))
                        }
                        merged => merged,
                    })
                    .or_else(sorted),
                false => None,
            };
            let plan = merged.unwrap_or(Plan::DataFusion);
            // DataFusion would answer INTERSECT ALL and EXCEPT ALL as if they
            // had no ALL, keeping every row of a value or none of them.
            if plan == Plan::DataFusion && intersects_or_excepts_all(statement) {
                return Err(SET_ALL);
            }
            if uses_nondeterministic(&plan, statement, select, schema) {
                return Err(NONDETERMINISTIC_COLLATION);
            }
            Ok(Some(plan))
        }
        // An INSERT into a sharded table that names no other sharded
        // table and has no WITH: its rows can be split by their keys.
        Statement::InsertStmt(insert)
            if tables.sharded == 1
                && insert.with_clause.is_none()
                && sharded(&insert.relation, schema) =>
        {
            Ok(Some(Plan::Insert(Arc::new((**insert).clone()))))
        }
        Statement::CopyStmt(copy) if tables.sharded == 1 => {
            Ok(Some(Plan::Copy(Arc::new((**copy).clone()))))
        }
        // An UPDATE or DELETE of a sharded table, without WITH, whose other
        // tables are co-located with it: each shard finds the rows it writes
        // with its own rows of the others.
        Statement::UpdateStmt(update)
            if update.with_clause.is_none()
                && sharded(&update.relation, schema)
                && colocated(&update.relation, &update.from_clause, &update.where_clause) =>
        {
            Ok(Some(Plan::Write("UPDATE")))
        }
        Statement::DeleteStmt(delete)
            if delete.with_clause.is_none()
                && sharded(&delete.relation, schema)
                && colocated(&delete.relation, &delete.using_clause, &delete.where_clause) =>
        {
            Ok(Some(Plan::Write("DELETE")))
        }
        _ => Err(NOT_FOR_SEVERAL),
    }
}

/// Whether a statement writes a table that every shard holds all of (a
/// COPY of such a table TO somewhere only reads it). Every shard has to
/// run it, so no sharding key says which shard does.
pub fn replicates(statement: &Statement, schema: &Schema) -> bool {
    !copies_out(statement) && Tables::of(statement, schema).replicated
}

/// Whether a statement names a view or materialized view of a sharded
/// table, which is refused whatever key it has.
pub fn is_refused(statement: &Statement, schema: &Schema) -> bool {
    Tables::of(statement, schema).refused.is_some()
}

/// Why a statement is refused wherever it would run: it could touch
/// `pgcat_decisions`, the table of pgcat's two-phase commit decisions. It
/// names that table anywhere a table is named, or in another way that
/// `listed_tables` finds (as an object it drops, renames or comments on, or
/// as part of another object's name);
/// or it, or a statement it holds (`with_held`), reaches every table of a
/// role or of the schema `public` (`reaches_every_table`).
pub fn refused_anywhere(statement: &Statement, schema: &Schema) -> Option<&'static str> {
    let mut statements = Vec::new();
    with_held(statement, &mut statements);
    let named = Tables::of(statement, schema).decisions
        || statements.into_iter().any(|statement| {
            listed_tables(statement).contains(&"pgcat_decisions") || reaches_every_table(statement)
        });
    named.then_some(DECISIONS)
}

/// Whether a statement reaches every table of a role (DROP OWNED, REASSIGN
/// OWNED) or of the schema `public` (GRANT on all its tables, DROP SCHEMA,
/// renaming the schema), `pgcat_decisions` among them, without naming them.
fn reaches_every_table(statement: &Statement) -> bool {
    let public = |names: &[ast::Node]| {
        names.iter().any(
            |name| matches!(&name.node, Some(Statement::String(name)) if name.sval == "public"),
        )
    };
    let schema = ast::ObjectType::ObjectSchema as i32;
    match statement {
        Statement::DropOwnedStmt(_) | Statement::ReassignOwnedStmt(_) => true,
        Statement::GrantStmt(grant) => {
            grant.targtype == ast::GrantTargetType::AclTargetAllInSchema as i32
                && grant.objtype == ast::ObjectType::ObjectTable as i32
                && public(&grant.objects)
        }
        Statement::DropStmt(drop) => drop.remove_type == schema && public(&drop.objects),
        Statement::RenameStmt(rename) => rename.rename_type == schema && rename.subname == "public",
        _ => false,
    }
}

/// Whether a statement has an INTERSECT ALL or an EXCEPT ALL, anywhere in it.
fn intersects_or_excepts_all(statement: &Statement) -> bool {
    struct Found {
        op: i64,
        found: bool,
    }
    impl sql::Visitor for Found {
        fn number(&mut self, node: &'static str, field: &'static str, value: i64) {
            use ast::SetOperation::{SetopExcept, SetopIntersect};

            match (node, field) {
                // The walk visits a SelectStmt's `all` right after its `op`,
                // so `self.op` is the operation that `all` belongs to.
                ("SelectStmt", "op") => self.op = value,
                ("SelectStmt", "all") => {
                    self.found |=
                        value == 1 && [SetopIntersect as i64, SetopExcept as i64].contains(&self.op)
                }
                _ => (),
            }
        }
    }
    let mut found = Found {
        op: 0,
        found: false,
    };
    sql::walk(statement, &mut found);
    found.found
}

/// Whether a statement is a COPY of a table TO somewhere, which only reads
/// the table.
fn copies_out(statement: &Statement) -> bool {
    matches!(statement, Statement::CopyStmt(copy) if !copy.is_from && copy.relation.is_some())
}

/// Whether `plan` would compare a column whose collation is nondeterministic
/// by bytes in pgcat (`Plan::Sorted` merge keys or `Plan::DataFusion`).
fn uses_nondeterministic(
    plan: &Plan,
    statement: &Statement,
    select: &ast::SelectStmt,
    schema: &Schema,
) -> bool {
    if schema.nondeterministic.is_empty() || !matches!(plan, Plan::Sorted(_) | Plan::DataFusion) {
        return false;
    }

    // Collect every table (alias, schema, name) referenced in the statement.
    struct RelNames {
        tables: Vec<(String, String, String)>,
        in_range: bool,
        in_alias: bool,
    }
    impl sql::Visitor for RelNames {
        fn enter(&mut self, node: &'static str, parent: &'static str, _: &'static str) {
            match node {
                "RangeVar" => {
                    self.tables
                        .push((String::new(), String::new(), String::new()));
                    self.in_range = true;
                }
                "Alias" if parent == "RangeVar" => self.in_alias = true,
                _ => (),
            }
        }
        fn leave(&mut self, node: &'static str) {
            match node {
                "RangeVar" => self.in_range = false,
                "Alias" => self.in_alias = false,
                _ => (),
            }
        }
        fn text(&mut self, node: &'static str, field: &'static str, value: &str) {
            let Some(last) = self.tables.last_mut() else {
                return;
            };
            match (node, field) {
                ("RangeVar", "schemaname") if self.in_range => last.1 = value.to_string(),
                ("RangeVar", "relname") if self.in_range => last.2 = value.to_string(),
                ("Alias", "aliasname") if self.in_alias => last.0 = value.to_string(),
                _ => (),
            }
        }
    }

    let mut rels = RelNames {
        tables: Vec::new(),
        in_range: false,
        in_alias: false,
    };
    sql::walk(statement, &mut rels);
    if !rels
        .tables
        .iter()
        .any(|(_, s, t)| schema.is_nondeterministic(s, t, ""))
    {
        return false;
    }

    fn walk_expr(
        expr: &Statement,
        tables: &[(String, String, String)],
        targets: &[ast::Node],
        schema: &Schema,
        resolve_aliases: bool,
    ) -> bool {
        struct Cols<'a> {
            tables: &'a [(String, String, String)],
            targets: &'a [ast::Node],
            schema: &'a Schema,
            resolve_aliases: bool,
            in_colref: bool,
            parts: Vec<Option<String>>,
            found: bool,
        }
        impl sql::Visitor for Cols<'_> {
            fn enter(&mut self, node: &'static str, _: &'static str, _: &'static str) {
                match node {
                    "ColumnRef" => {
                        self.in_colref = true;
                        self.parts.clear();
                    }
                    "AStar" if self.in_colref => self.parts.push(None),
                    _ => (),
                }
            }
            fn text(&mut self, node: &'static str, field: &'static str, value: &str) {
                if self.in_colref && (node, field) == ("String", "sval") {
                    self.parts.push(Some(value.to_string()));
                }
            }
            fn leave(&mut self, node: &'static str) {
                if node != "ColumnRef" || !self.in_colref {
                    return;
                }
                self.in_colref = false;
                if self.found {
                    return;
                }
                let matches_table = |tbl: &str, col: &str| {
                    self.tables.iter().any(|(alias, s, t)| {
                        (alias == tbl || (alias.is_empty() && t == tbl))
                            && self.schema.is_nondeterministic(s, t, col)
                    })
                };
                self.found = match self.parts.as_slice() {
                    [None] => true,
                    [Some(tbl), None] => matches_table(tbl, ""),
                    [Some(col)] => {
                        self.tables
                            .iter()
                            .any(|(_, s, t)| self.schema.is_nondeterministic(s, t, col))
                            || (self.resolve_aliases
                                && self.targets.iter().any(|target| {
                                    matches!(&target.node, Some(Statement::ResTarget(res)) if res.name == *col
                                        && node_ref(&res.val).is_some_and(|v| {
                                            walk_expr(v, self.tables, self.targets, self.schema, false)
                                        }))
                                }))
                    }
                    [Some(tbl), Some(col)] => matches_table(tbl, col),
                    [Some(sch), Some(tbl), Some(col)] => {
                        self.schema.is_nondeterministic(sch, tbl, col)
                    }
                    _ => false,
                };
            }
        }
        let mut cols = Cols {
            tables,
            targets,
            schema,
            resolve_aliases,
            in_colref: false,
            parts: Vec::new(),
            found: false,
        };
        sql::walk(expr, &mut cols);
        cols.found
    }

    fn node_ref(n: &Option<Box<ast::Node>>) -> Option<&Statement> {
        n.as_deref().and_then(|n| n.node.as_ref())
    }

    let Plan::Sorted(sorted) = plan else {
        return walk_expr(statement, &rels.tables, &select.target_list, schema, true);
    };

    let check_key = |expr: &Statement| -> bool {
        if let Statement::AConst(c) = expr {
            if let Some(ast::a_const::Val::Ival(n)) = &c.val {
                if let Some(t) = usize::try_from(n.ival - 1)
                    .ok()
                    .and_then(|i| select.target_list.get(i))
                    .and_then(|n| n.node.as_ref())
                {
                    return walk_expr(t, &rels.tables, &select.target_list, schema, false);
                }
            }
        }
        walk_expr(expr, &rels.tables, &select.target_list, schema, true)
    };

    let plain_distinct =
        select.distinct_clause.len() == 1 && select.distinct_clause[0].node.is_none();
    let distinct_items = if plain_distinct {
        select.target_list.as_slice()
    } else {
        select.distinct_clause.as_slice()
    };

    (sorted.merges_groups()
        && (select
            .group_clause
            .iter()
            .filter_map(|n| n.node.as_ref())
            .any(&check_key)
            || distinct_items
                .iter()
                .filter_map(|n| n.node.as_ref())
                .any(&check_key)))
        || select
            .sort_clause
            .iter()
            .filter_map(|n| match &n.node {
                Some(Statement::SortBy(sort)) => node_ref(&sort.node),
                other => other.as_ref(),
            })
            .any(&check_key)
}

/// The numbers of the placeholders (`$1`) a statement has.
pub fn placeholders(statement: &Statement) -> BTreeSet<i64> {
    struct Placeholders(BTreeSet<i64>);

    impl sql::Visitor for Placeholders {
        fn number(&mut self, node: &'static str, field: &'static str, value: i64) {
            if (node, field) == ("ParamRef", "number") {
                self.0.insert(value);
            }
        }
    }

    let mut placeholders = Placeholders(BTreeSet::new());
    sql::walk(statement, &mut placeholders);
    placeholders.0
}

/// Whether the data a COPY reads is the client's.
fn copies_in(copy: &ast::CopyStmt) -> bool {
    copy.is_from && !copy.is_program && copy.filename.is_empty()
}

/// Whether the table a statement writes is sharded.
fn sharded(table: &Option<ast::RangeVar>, schema: &Schema) -> bool {
    let table = table.as_ref();
    table.and_then(|table| schema.is_sharded(&table.schemaname, &table.relname)) == Some(true)
}

/// Whether `statement` has no sharded table outside its co-located target/FROM,
/// so routing it to one shard by its key sees every sharded row it needs.
pub fn colocated(statement: &Statement, schema: &Schema, key: &str) -> bool {
    if let Statement::CopyStmt(copy) = statement {
        return !copy.is_from && node(&copy.query).is_some_and(|q| colocated(q, schema, key));
    }
    let with_clause = match statement {
        Statement::SelectStmt(s) => s.with_clause.as_ref(),
        Statement::UpdateStmt(u) => u.with_clause.as_ref(),
        Statement::DeleteStmt(d) => d.with_clause.as_ref(),
        Statement::InsertStmt(i) => i.with_clause.as_ref(),
        _ => None,
    };
    let Some((cte_sharded, ctes, cte_keys)) = colocated_ctes(with_clause, schema, key) else {
        return false;
    };
    let tables = Tables::of_ignoring(statement, schema, &ctes);
    if tables.unsure {
        return false;
    }
    if tables.sharded == 0 {
        return true;
    }
    let check = |target: Option<&ast::RangeVar>,
                 from: &[ast::Node],
                 condition: Option<&Statement>,
                 extra: &[&[ast::Node]]| {
        let Some((outer, outer_key)) =
            joins::colocated_keyed(target, from, condition, extra, &ctes, schema, key)
        else {
            return false;
        };
        cte_keys.iter().all(|k| outer_key.as_ref() == Some(k))
            && cte_sharded + outer == tables.sharded
    };
    match statement {
        Statement::SelectStmt(select) => {
            !modifies(select)
                && check(
                    None,
                    &select.from_clause,
                    node(&select.where_clause),
                    &[&select.target_list],
                )
        }
        Statement::UpdateStmt(update) => {
            sharded(&update.relation, schema)
                && check(
                    update.relation.as_ref(),
                    &update.from_clause,
                    node(&update.where_clause),
                    &[&update.target_list, &update.returning_list],
                )
        }
        Statement::DeleteStmt(delete) => {
            sharded(&delete.relation, schema)
                && check(
                    delete.relation.as_ref(),
                    &delete.using_clause,
                    node(&delete.where_clause),
                    &[&delete.returning_list],
                )
        }
        Statement::InsertStmt(insert) => {
            cte_sharded == 0
                && sharded(&insert.relation, schema)
                && joins::colocated_insert(insert, &ctes, schema, key) == Some(tables.sharded)
        }
        _ => false,
    }
}

/// Validates non-recursive read-only CTEs: each must read only reference tables
/// or be co-located and filtered on the sharding key. Returns the sharded table
/// count accounted for by the CTEs, their lowercase names, and the key value of
/// each sharded CTE (to be matched against the outer statement's key).
fn colocated_ctes(
    with: Option<&ast::WithClause>,
    schema: &Schema,
    key: &str,
) -> Option<(usize, HashSet<String>, Vec<joins::KeyValue>)> {
    let Some(with) = with else {
        return Some((0, HashSet::new(), Vec::new()));
    };
    if with.recursive {
        return None;
    }
    let mut names = HashSet::new();
    let mut keys = Vec::new();
    let mut total = 0;
    for cte in &with.ctes {
        let Some(Statement::CommonTableExpr(cte)) = &cte.node else {
            return None;
        };
        let query = node(&cte.ctequery)?;
        let Statement::SelectStmt(select) = query else {
            return None;
        };
        if writes(select) || select.op() != ast::SetOperation::SetopNone {
            return None;
        }
        let tables = Tables::of_ignoring(query, schema, &names);
        if tables.unsure {
            return None;
        }
        if tables.sharded > 0 {
            let (count, Some(cte_key)) = joins::colocated_keyed(
                None,
                &select.from_clause,
                node(&select.where_clause),
                &[&select.target_list],
                &names,
                schema,
                key,
            )?
            else {
                return None;
            };
            if count != tables.sharded {
                return None;
            }
            keys.push(cte_key);
            total += tables.sharded;
        }
        names.insert(cte.ctename.to_lowercase());
    }
    Some((total, names, keys))
}

/// Whether any target of an UPDATE sets the sharding key.
fn sets_key(targets: &[ast::Node], key: &str) -> bool {
    targets.iter().any(|target| {
        matches!(&target.node, Some(Statement::ResTarget(target)) if target.name.to_lowercase() == key)
    })
}

/// Whether `statement` (or any CTE or COPY query inside it) updates the
/// sharding key of a sharded table.
pub fn updates_key(statement: &Statement, schema: &Schema, key: &str) -> bool {
    let ctes = |with: Option<&ast::WithClause>| {
        with.into_iter()
            .flat_map(|with| &with.ctes)
            .filter_map(|cte| match &cte.node {
                Some(Statement::CommonTableExpr(cte)) => cte.ctequery.as_deref()?.node.as_ref(),
                _ => None,
            })
            .any(|query| updates_key(query, schema, key))
    };
    match statement {
        Statement::UpdateStmt(update) => {
            (sharded(&update.relation, schema) && sets_key(&update.target_list, key))
                || ctes(update.with_clause.as_ref())
        }
        Statement::InsertStmt(insert) => {
            (sharded(&insert.relation, schema)
                && insert
                    .on_conflict_clause
                    .as_ref()
                    .is_some_and(|conflict| sets_key(&conflict.target_list, key)))
                || ctes(insert.with_clause.as_ref())
        }
        Statement::SelectStmt(select) => ctes(select.with_clause.as_ref()),
        Statement::DeleteStmt(delete) => ctes(delete.with_clause.as_ref()),
        Statement::CopyStmt(copy) => copy
            .query
            .as_deref()
            .and_then(|q| q.node.as_ref())
            .is_some_and(|q| updates_key(q, schema, key)),
        _ => false,
    }
}

/// What a walk of a statement finds of the tables it names.
struct Tables<'s, 'c> {
    schema: &'s Schema,
    /// Unqualified CTE names already validated by the caller.
    ctes: &'c HashSet<String>,
    /// The schema of the table being visited: empty if the statement gives
    /// none.
    table_schema: String,
    /// Whether the table being visited is one the statement writes: the
    /// relation of an INSERT, UPDATE, DELETE, MERGE or COPY (TO as well as
    /// FROM), or one of a TRUNCATE's.
    written: bool,
    /// How many of the tables are sharded, a table counting each time it's
    /// named.
    sharded: usize,
    /// Whether a table's name is sharded in one schema and not in another,
    /// so `Schema::is_sharded` can't say which it is.
    unsure: bool,
    /// Why a table named is refused: it's a view or materialized view of a
    /// sharded table.
    refused: Option<&'static str>,
    /// Whether `pgcat_decisions` is named, unqualified or in `public`.
    decisions: bool,
    /// Whether a table the statement writes is omnisharded: every shard
    /// holds all of it.
    replicated: bool,
}

impl Tables<'_, '_> {
    /// The tables a statement names, anywhere in it.
    fn of<'s>(statement: &Statement, schema: &'s Schema) -> Tables<'s, 'static> {
        static EMPTY: std::sync::OnceLock<HashSet<String>> = std::sync::OnceLock::new();
        Self::of_ignoring(statement, schema, EMPTY.get_or_init(HashSet::new))
    }

    /// Like [`Tables::of`], ignoring unqualified references to `ctes`.
    fn of_ignoring<'s, 'c>(
        statement: &Statement,
        schema: &'s Schema,
        ctes: &'c HashSet<String>,
    ) -> Tables<'s, 'c> {
        let mut tables = Tables {
            schema,
            ctes,
            table_schema: String::new(),
            written: false,
            sharded: 0,
            unsure: false,
            refused: None,
            decisions: false,
            replicated: false,
        };
        sql::walk(statement, &mut tables);
        tables
    }
}

impl sql::Visitor for Tables<'_, '_> {
    fn enter(&mut self, node: &'static str, parent: &'static str, field: &'static str) {
        if node == "RangeVar" {
            self.written = matches!(
                (parent, field),
                (
                    "InsertStmt" | "UpdateStmt" | "DeleteStmt" | "MergeStmt" | "CopyStmt",
                    "relation"
                ) | ("TruncateStmt", "relations")
            );
        }
    }

    fn text(&mut self, node: &'static str, field: &'static str, value: &str) {
        match (node, field) {
            // The walk visits a table's schema before its name, even when
            // the schema is empty.
            ("RangeVar", "schemaname") => self.table_schema = value.to_owned(),
            ("RangeVar", "relname") => {
                if self.table_schema.is_empty() && self.ctes.contains(&value.to_lowercase()) {
                    return;
                }
                match self.schema.is_sharded(&self.table_schema, value) {
                    Some(sharded) => self.sharded += usize::from(sharded),
                    None => self.unsure = true,
                }
                if self.schema.is_sharded_view(&self.table_schema, value) {
                    self.refused = Some(SHARDED_VIEW);
                }
                self.decisions |= ["", "public"].contains(&self.table_schema.as_str())
                    && value == "pgcat_decisions";
                let omnisharded = self.schema.is_omnisharded(&self.table_schema, value);
                self.replicated |= self.written && omnisharded;
            }
            _ => (),
        }
    }
}

/// The plan for a SELECT whose FROM is co-located (`joins::colocated`: one
/// sharded table, or several joined on the sharding key) when the shards'
/// replies can be used as they are. `None` if they can't.
///
/// They can when every shard's rows are right whatever the other shards
/// hold: the SELECT filters the rows of its FROM, may stop at a LIMIT, and
/// does nothing else (`plain`, with no GROUP BY, ORDER BY or OFFSET). It is
/// `Combine` if every target is a `count`, `sum`, `min` or `max` and there
/// is no LIMIT, and `Append` if no target calls a function.
fn merge(select: &ast::SelectStmt) -> Option<Plan> {
    // Sorting, grouping or skipping each shard's rows on its own doesn't
    // do the same as on all of the shards' rows together.
    let whole = select.group_clause.is_empty()
        && select.sort_clause.is_empty()
        && select.limit_offset.is_none();
    if !plain(select) || !whole {
        return None;
    }

    let (limit, _) = counts(select)?;
    let aggregates: Option<Vec<Aggregate>> = select.target_list.iter().map(aggregate).collect();
    match aggregates {
        Some(aggregates) if !aggregates.is_empty() && limit == Count::Rows(u64::MAX) => {
            Some(Plan::Combine(aggregates))
        }
        _ if calls(&select.target_list) => None,
        _ => Some(Plan::Append { limit }),
    }
}

/// Whether a SELECT whose FROM is co-located can run whole on every shard
/// because every output group or distinct row lives on a single shard: its
/// `GROUP BY`, `DISTINCT` or `DISTINCT ON` includes the sharding key of a
/// sharded table. Without `ORDER BY` or `OFFSET`, pgcat only appends; with
/// either, each shard sorts its own output and pgcat merges them
/// (`sorted::plan_whole`).
fn whole(select: &ast::SelectStmt, schema: &Schema, key: &str) -> Option<Plan> {
    if !whole_plain(select) || has_window(select) || !partitioned_by_key(select, schema, key) {
        return None;
    }
    if select.sort_clause.is_empty() && select.limit_offset.is_none() {
        if select.limit_option() == ast::LimitOption::WithTies {
            return None;
        }
        let (limit, _) = counts(select)?;
        return Some(Plan::Append { limit });
    }
    sorted::plan_whole(select, schema).map(|sorted| Plan::Sorted(Arc::new(sorted)))
}

/// Like `plain`, also allowing `DISTINCT` / `DISTINCT ON` and `HAVING`.
fn whole_plain(select: &ast::SelectStmt) -> bool {
    *select
        == ast::SelectStmt {
            distinct_clause: select.distinct_clause.clone(),
            target_list: select.target_list.clone(),
            from_clause: select.from_clause.clone(),
            where_clause: select.where_clause.clone(),
            group_clause: select.group_clause.clone(),
            having_clause: select.having_clause.clone(),
            sort_clause: select.sort_clause.clone(),
            limit_offset: select.limit_offset.clone(),
            limit_count: select.limit_count.clone(),
            limit_option: select.limit_option,
            op: ast::SetOperation::SetopNone.into(),
            ..Default::default()
        }
}

/// Whether `select` has any window function (`OVER (...)`).
fn has_window(select: &ast::SelectStmt) -> bool {
    struct Windows(bool);
    impl sql::Visitor for Windows {
        fn enter(&mut self, node: &'static str, _: &'static str, _: &'static str) {
            self.0 |= node == "WindowDef";
        }
    }
    let mut w = Windows(false);
    sql::walk(select, &mut w);
    w.0
}

/// Whether every group or distinct row of `select` belongs to a single shard:
/// its `GROUP BY` (without ROLLUP/CUBE/GROUPING SETS), `DISTINCT`, or
/// `DISTINCT ON` includes the sharding key of a sharded table in `FROM`.
fn partitioned_by_key(select: &ast::SelectStmt, schema: &Schema, key: &str) -> bool {
    let mut from_tables = vec![];
    collect_from_tables(&select.from_clause, &mut from_tables);
    let has_sharded = from_tables
        .iter()
        .any(|t| schema.is_sharded(&t.schemaname, &t.relname) == Some(true));
    if !has_sharded {
        return false;
    }

    if !select.group_clause.is_empty() {
        // ROLLUP, CUBE and GROUPING SETS also make groups without the key,
        // such as the grand total, which take rows of every shard.
        if select
            .group_clause
            .iter()
            .any(|n| matches!(n.node, Some(Statement::GroupingSet(_))))
        {
            return false;
        }
        let grouped = select.group_clause.iter().any(|item| {
            group_item_is_key(
                item.node.as_ref(),
                &select.target_list,
                &from_tables,
                schema,
                key,
            )
        });
        // A DISTINCT of the groups would have to drop equal rows of
        // different shards, unless it has the key too (checked below).
        if !grouped || select.distinct_clause.is_empty() {
            return grouped;
        }
    }

    if !select.distinct_clause.is_empty() {
        // `SELECT DISTINCT ...` has a single empty Node; `DISTINCT ON (...)` has expressions.
        if matches!(select.distinct_clause.as_slice(), [n] if n.node.is_none()) {
            return select.target_list.iter().any(|target| {
                let Some(Statement::ResTarget(res)) = target.node.as_ref() else {
                    return false;
                };
                expr_is_key_or_sharded_star(node(&res.val), &from_tables, schema, key)
            });
        }
        return select.distinct_clause.iter().any(|item| {
            distinct_on_is_key(
                item.node.as_ref(),
                &select.target_list,
                &from_tables,
                schema,
                key,
            )
        });
    }

    false
}

/// Collects every `RangeVar` in `from` that is not on the nullable side of an
/// outer join (a NULL-extended sharding key can appear on every shard, so it
/// does not partition groups or distinct rows).
fn collect_from_tables<'a>(from: &'a [ast::Node], out: &mut Vec<&'a ast::RangeVar>) {
    use ast::JoinType::{JoinFull, JoinInner, JoinLeft, JoinRight};

    for item in from {
        match item.node.as_ref() {
            Some(Statement::RangeVar(table))
                if table.alias.as_ref().is_none_or(|a| a.colnames.is_empty()) =>
            {
                out.push(table);
            }
            Some(Statement::JoinExpr(join)) if join.alias.is_none() => {
                let (left_ok, right_ok) = match join.jointype() {
                    JoinInner => (true, true),
                    JoinLeft => (true, false),
                    JoinRight => (false, true),
                    JoinFull => (false, false),
                    _ => (false, false),
                };
                if left_ok {
                    if let Some(l) = join.larg.as_deref() {
                        collect_from_tables(std::slice::from_ref(l), out);
                    }
                }
                if right_ok {
                    if let Some(r) = join.rarg.as_deref() {
                        collect_from_tables(std::slice::from_ref(r), out);
                    }
                }
            }
            _ => (),
        }
    }
}

/// Whether a `GROUP BY` item (column, ordinal `1`, or output alias) is the
/// sharding key of a sharded table in `tables`.
fn group_item_is_key(
    item: Option<&Statement>,
    targets: &[ast::Node],
    tables: &[&ast::RangeVar],
    schema: &Schema,
    key: &str,
) -> bool {
    use ast::a_const::Val;

    match item {
        Some(Statement::AConst(ast::AConst {
            val: Some(Val::Ival(number)),
            ..
        })) => {
            let Some(index) = usize::try_from(number.ival)
                .ok()
                .and_then(|n| n.checked_sub(1))
            else {
                return false;
            };
            let Some(prefix) = targets.get(..=index) else {
                return false;
            };
            // A star before the ordinal makes its position unknown.
            if prefix.iter().any(target_is_star) {
                return false;
            }
            let Some(Statement::ResTarget(res)) = targets[index].node.as_ref() else {
                return false;
            };
            expr_is_sharded_key(node(&res.val), tables, schema, key)
        }
        Some(Statement::ColumnRef(col)) if col.fields.len() == 1 => {
            if expr_is_sharded_key(item, tables, schema, key) {
                return true;
            }
            // In GROUP BY, an unqualified name falls back to an output alias
            // only if no table in FROM has a column with that name.
            let Some(Statement::String(name)) = col.fields[0].node.as_ref() else {
                return false;
            };
            let in_from = tables.iter().any(|t| {
                schema
                    .type_of(&t.schemaname, &t.relname, &name.sval)
                    .is_some()
            });
            if in_from {
                return false;
            }
            let mut matched = None;
            for target in targets {
                let Some(Statement::ResTarget(res)) = target.node.as_ref() else {
                    return false;
                };
                if res.name == name.sval {
                    if matched.is_some() {
                        return false;
                    }
                    matched = Some(node(&res.val));
                }
            }
            matched.is_some_and(|val| expr_is_sharded_key(val, tables, schema, key))
        }
        _ => expr_is_sharded_key(item, tables, schema, key),
    }
}

/// Whether a `DISTINCT ON` item is the sharding key of a sharded table in
/// `tables`. As in ORDER BY, Postgres takes a bare name there for an output
/// column's first: with `region AS customer_id` in the targets,
/// `DISTINCT ON (customer_id)` is of regions. So every target that may be
/// named so has to be the key.
fn distinct_on_is_key(
    item: Option<&Statement>,
    targets: &[ast::Node],
    tables: &[&ast::RangeVar],
    schema: &Schema,
    key: &str,
) -> bool {
    if let Some(Statement::ColumnRef(col)) = item {
        if let [ast::Node {
            node: Some(Statement::String(name)),
        }] = col.fields.as_slice()
        {
            let mut named = targets
                .iter()
                .filter(|target| may_be_named(target, &name.sval, tables, schema, key))
                .peekable();
            if named.peek().is_some() {
                return named.all(|target| {
                    matches!(&target.node, Some(Statement::ResTarget(res))
                        if expr_is_sharded_key(node(&res.val), tables, schema, key))
                });
            }
        }
    }
    expr_is_sharded_key(item, tables, schema, key)
}

/// Whether Postgres may name the output column of `target` `name`: by its
/// alias, or else by the name it gives an expression's column (a column's
/// name, a function's). A star that `expr_is_key_or_sharded_star` accepts
/// (`*`, or the star of a sharded table in `tables`) is taken not to: its
/// columns are the FROM's own, so a bare name matching one is the same
/// column (or ambiguous, which Postgres refuses). Any other star may name a
/// column anything.
fn may_be_named(
    target: &ast::Node,
    name: &str,
    tables: &[&ast::RangeVar],
    schema: &Schema,
    key: &str,
) -> bool {
    fn named(expr: Option<&Statement>, name: &str) -> bool {
        let last = |names: &[ast::Node]| match names.last().and_then(|n| n.node.as_ref()) {
            Some(Statement::String(last)) => last.sval == name,
            _ => false,
        };
        match expr {
            Some(Statement::ColumnRef(col)) => last(&col.fields),
            Some(Statement::FuncCall(call)) => last(&call.funcname),
            Some(Statement::TypeCast(cast)) => {
                named(node(&cast.arg), name)
                    || cast
                        .type_name
                        .as_ref()
                        .is_some_and(|type_name| last(&type_name.names))
            }
            Some(Statement::CollateClause(collate)) => named(node(&collate.arg), name),
            Some(Statement::AIndirection(indirection)) => {
                let field = indirection
                    .indirection
                    .iter()
                    .rev()
                    .find_map(|n| match &n.node {
                        Some(Statement::String(field)) => Some(field.sval.as_str()),
                        _ => None,
                    });
                match field {
                    Some(field) => field == name,
                    None => named(node(&indirection.arg), name),
                }
            }
            // Of the expressions parsed as an AExpr, only NULLIF names its
            // column.
            Some(Statement::AExpr(_)) => name == "nullif",
            Some(Statement::CaseExpr(_)) => name == "case",
            Some(Statement::CoalesceExpr(_)) => name == "coalesce",
            Some(Statement::MinMaxExpr(_)) => name == "greatest" || name == "least",
            Some(Statement::AArrayExpr(_)) => name == "array",
            Some(Statement::RowExpr(_)) => name == "row",
            Some(Statement::GroupingFunc(_)) => name == "grouping",
            Some(Statement::SqlvalueFunction(_)) => [
                "current_date",
                "current_time",
                "current_timestamp",
                "localtime",
                "localtimestamp",
                "current_role",
                "current_user",
                "user",
                "session_user",
                "current_catalog",
                "current_schema",
            ]
            .contains(&name),
            // A scalar subquery's column has the name of the subquery's
            // column, which may be any.
            Some(Statement::SubLink(sublink)) => match sublink.sub_link_type {
                t if t == ast::SubLinkType::ExistsSublink as i32 => name == "exists",
                t if t == ast::SubLinkType::ArraySublink as i32 => name == "array",
                t if t == ast::SubLinkType::ExprSublink as i32 => true,
                _ => false,
            },
            Some(
                Statement::AConst(_)
                | Statement::BoolExpr(_)
                | Statement::BooleanTest(_)
                | Statement::NullTest(_)
                | Statement::ParamRef(_),
            ) => false,
            // Others, such as XML and JSON ones, have names of their own, so
            // any name is taken as possible.
            _ => true,
        }
    }
    match &target.node {
        Some(Statement::ResTarget(res)) if !res.name.is_empty() => res.name == name,
        Some(Statement::ResTarget(res)) if target_is_star(target) => {
            !expr_is_key_or_sharded_star(node(&res.val), tables, schema, key)
        }
        Some(Statement::ResTarget(res)) => named(node(&res.val), name),
        _ => true,
    }
}

fn target_is_star(target: &ast::Node) -> bool {
    let Some(Statement::ResTarget(res)) = target.node.as_ref() else {
        return true;
    };
    matches!(
        node(&res.val),
        Some(Statement::ColumnRef(col))
            if matches!(col.fields.last().and_then(|f| f.node.as_ref()), Some(Statement::AStar(_)))
    )
}

fn table_name(t: &ast::RangeVar) -> &str {
    match &t.alias {
        Some(a) => a.aliasname.as_str(),
        None => t.relname.as_str(),
    }
}

/// Whether `expr` is the sharding key of a sharded table in `tables`, or `*`
/// / `sharded_table.*` (for `SELECT DISTINCT`).
fn expr_is_key_or_sharded_star(
    expr: Option<&Statement>,
    tables: &[&ast::RangeVar],
    schema: &Schema,
    key: &str,
) -> bool {
    if expr_is_sharded_key(expr, tables, schema, key) {
        return true;
    }
    let Some(Statement::ColumnRef(col)) = expr else {
        return false;
    };
    match col.fields.as_slice() {
        [ast::Node {
            node: Some(Statement::AStar(_)),
        }] => true,
        [ast::Node {
            node: Some(Statement::String(tbl)),
        }, ast::Node {
            node: Some(Statement::AStar(_)),
        }] => tables.iter().any(|t| {
            table_name(t) == tbl.sval && schema.is_sharded(&t.schemaname, &t.relname) == Some(true)
        }),
        _ => false,
    }
}

/// Whether `expr` is the sharding key column of a sharded table in `tables`
/// (not a same-named column of a reference table).
fn expr_is_sharded_key(
    expr: Option<&Statement>,
    tables: &[&ast::RangeVar],
    schema: &Schema,
    key: &str,
) -> bool {
    let Some(Statement::ColumnRef(col)) = expr else {
        return false;
    };
    let parts: Option<Vec<&str>> = col
        .fields
        .iter()
        .map(|f| match f.node.as_ref() {
            Some(Statement::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect();
    let Some(parts) = parts else {
        return false;
    };
    let Some((col_name, qualifier)) = parts.split_last() else {
        return false;
    };
    if col_name.to_lowercase() != key {
        return false;
    }
    let is_sharded = |t: &ast::RangeVar| schema.is_sharded(&t.schemaname, &t.relname) == Some(true);
    match qualifier {
        [] => {
            let ref_has_key = tables.iter().any(|t| {
                !is_sharded(t)
                    && schema
                        .type_of(&t.schemaname, &t.relname, col_name)
                        .is_some()
            });
            !ref_has_key && tables.iter().any(|t| is_sharded(t))
        }
        [tbl] => tables
            .iter()
            .any(|t| table_name(t) == *tbl && is_sharded(t)),
        [sch, tbl] => tables.iter().any(|t| {
            t.alias.is_none() && t.schemaname == *sch && t.relname == *tbl && is_sharded(t)
        }),
        _ => false,
    }
}

/// Whether a SELECT is no more than its columns, its FROM and WHERE, a
/// GROUP BY, an ORDER BY, an OFFSET and a LIMIT. It's compared with a copy
/// of itself that has only those, so anything else (DISTINCT, HAVING,
/// UNION, WITH) makes the two differ.
fn plain(select: &ast::SelectStmt) -> bool {
    *select
        == ast::SelectStmt {
            target_list: select.target_list.clone(),
            from_clause: select.from_clause.clone(),
            where_clause: select.where_clause.clone(),
            group_clause: select.group_clause.clone(),
            sort_clause: select.sort_clause.clone(),
            limit_offset: select.limit_offset.clone(),
            limit_count: select.limit_count.clone(),
            limit_option: select.limit_option,
            op: ast::SetOperation::SetopNone.into(),
            ..Default::default()
        }
}

/// What a SELECT's LIMIT and OFFSET say (`count`). `None` if either is
/// neither a number nor a parameter, or is a parameter that appears
/// elsewhere in the statement too: only one that appears in nothing but
/// the LIMIT and the OFFSET is sure to be typed bigint by the server.
fn counts(select: &ast::SelectStmt) -> Option<(Count, Count)> {
    let mut rest = select.clone();
    rest.limit_count = None;
    rest.limit_offset = None;
    let rest = sql::to_sql(&[Statement::SelectStmt(Box::new(rest))]).ok()?;
    let elsewhere = |count| match count {
        Some(Count::Param(index)) => {
            let name = format!("${}", index + 1);
            let next = |(at, _)| rest[at + name.len()..].chars().next();
            rest.match_indices(&name)
                .any(|at| !next(at).is_some_and(|c| c.is_ascii_digit()))
        }
        _ => false,
    };
    let limit = count(&select.limit_count, u64::MAX);
    let offset = count(&select.limit_offset, 0);
    (!elsewhere(limit) && !elsewhere(offset)).then_some((limit?, offset?))
}

/// What a LIMIT or an OFFSET says: `all` without one, for NULL (LIMIT ALL),
/// and for a negative number, which the shards reject anyway. `None` if it
/// is neither a number nor a parameter.
fn count(count: &Option<Box<ast::Node>>, all: u64) -> Option<Count> {
    use ast::a_const::Val;

    match count.as_ref().and_then(|count| count.node.as_ref()) {
        Some(Statement::ParamRef(param)) => {
            let index = usize::try_from(param.number).ok()?.checked_sub(1)?;
            Some(Count::Param(index))
        }
        Some(Statement::AConst(ast::AConst {
            val: Some(Val::Fval(number)),
            ..
        })) => Some(Count::Rows(
            number.fval.parse::<i64>().ok()?.try_into().unwrap_or(all),
        )),
        Some(Statement::AConst(ast::AConst {
            val: Some(Val::Ival(number)),
            ..
        })) => Some(Count::Rows(number.ival.try_into().unwrap_or(all))),
        _ => rows(count, all).map(Count::Rows),
    }
}

/// The rows a SELECT's LIMIT allows, or its OFFSET skips: `all` of them
/// without one. `None` if it isn't a number that says so, like `$1`.
fn rows(count: &Option<Box<ast::Node>>, all: u64) -> Option<u64> {
    use ast::a_const::Val;

    let Some(count) = count else {
        return Some(all);
    };
    match &count.node {
        Some(Statement::AConst(ast::AConst {
            val: Some(Val::Ival(count)),
            ..
        })) => count.ival.try_into().ok(),
        // LIMIT ALL is parsed as LIMIT NULL.
        Some(Statement::AConst(ast::AConst { isnull: true, .. })) => Some(all),
        _ => None,
    }
}

/// The aggregate a target is, if it's nothing but one that combines:
/// `count(*)`, not `count(*) + 1` or `count(DISTINCT id)`.
fn aggregate(target: &ast::Node) -> Option<Aggregate> {
    let Some(Statement::ResTarget(target)) = &target.node else {
        return None;
    };
    let Some(Statement::FuncCall(call)) = &target.val.as_ref()?.node else {
        return None;
    };
    match aggregated(call)? {
        "count" => Some(Aggregate::Count),
        "sum" => Some(Aggregate::Sum),
        "min" => Some(Aggregate::Min),
        "max" => Some(Aggregate::Max),
        _ => None,
    }
}

/// The name of a called function, unqualified or in `pg_catalog`, if the
/// call takes the rows one at a time, as an aggregate that each shard can
/// compute a part of does: `count` for `count(*)`, but `None` for
/// `count(DISTINCT id)`.
fn aggregated(call: &ast::FuncCall) -> Option<&str> {
    // DISTINCT, ORDER BY, WITHIN GROUP and OVER need all the rows together.
    if call.agg_distinct
        || !call.agg_order.is_empty()
        || call.agg_within_group
        || call.over.is_some()
    {
        return None;
    }

    let name = call.funcname.iter().filter_map(|part| match &part.node {
        Some(Statement::String(part)) => Some(part.sval.as_str()),
        _ => None,
    });
    let ([name] | ["pg_catalog", name]) = name.collect::<Vec<_>>()[..] else {
        return None;
    };
    Some(name)
}

/// Whether the targets call a function, or JSON_OBJECTAGG or JSON_ARRAYAGG.
/// Any call may be an aggregate, even a user-defined one, and the shards'
/// rows of an aggregate can't just be appended.
fn calls(targets: &[ast::Node]) -> bool {
    struct Calls(bool);

    impl sql::Visitor for Calls {
        fn enter(&mut self, node: &'static str, _: &'static str, _: &'static str) {
            self.0 |= matches!(node, "FuncCall" | "JsonObjectAgg" | "JsonArrayAgg");
        }
    }

    let mut calls = Calls(false);
    sql::walk(&targets, &mut calls);
    calls.0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `orders` and `order_items` are sharded, on `customer_id`, and
    /// `countries` isn't. `events` is sharded in one schema and not in the
    /// other.
    fn schema() -> Schema {
        let tables = [
            ("public.orders", true),
            ("public.order_items", true),
            ("public.countries", false),
            ("public.events", true),
            ("archive.events", false),
        ];
        let columns = [
            ("public.orders.id", 20),
            ("public.orders.country", 23),
            ("public.orders.placed", 1184),
            ("public.orders.note", 25),
        ];
        Schema {
            loaded: true,
            sharded: tables
                .map(|(table, sharded)| (table.to_string(), sharded))
                .into(),
            sharded_views: ["public.v_orders".to_string()].into(),
            types: columns.map(|(column, of)| (column.to_string(), of)).into(),
            nondeterministic: HashSet::new(),
            decisions: false,
        }
    }

    #[test]
    fn unloaded_schema_refuses_statements() {
        let unloaded = Schema::default();
        for sql in [
            "SELECT * FROM orders",
            "SELECT * FROM countries",
            "INSERT INTO countries VALUES ('fr')",
        ] {
            let statements = sql::parse(sql).unwrap();
            assert_eq!(
                plan(&statements[0], &unloaded, "customer_id"),
                Err(SCHEMA_NOT_LOADED),
                "{sql}"
            );
        }
    }

    fn plan_of(sql: &str) -> Result<Option<Plan>, &'static str> {
        let statements = sql::parse(sql).unwrap();
        plan(&statements[0], &schema(), "customer_id")
    }

    #[test]
    fn views_of_sharded_tables_are_refused() {
        for sql in [
            "SELECT * FROM v_orders",
            "SELECT * FROM public.v_orders WHERE customer_id = 1",
        ] {
            assert_eq!(plan_of(sql), Err(SHARDED_VIEW), "{sql}");
        }
    }

    #[test]
    fn pgcats_decisions_are_refused_anywhere() {
        let refused = |sql: &str| refused_anywhere(&sql::parse(sql).unwrap()[0], &schema());
        for sql in [
            "DELETE FROM pgcat_decisions",
            "SELECT * FROM public.pgcat_decisions",
            "INSERT INTO countries SELECT 1, pool FROM pgcat_decisions",
            "TRUNCATE countries, pgcat_decisions",
            "DROP TABLE pgcat_decisions",
            "DROP TABLE IF EXISTS countries, public.pgcat_decisions CASCADE",
            "ALTER TABLE countries RENAME TO pgcat_decisions",
            "COMMENT ON TABLE pgcat_decisions IS 'x'",
            // What reaches it without naming it.
            "DROP OWNED BY sharding_user",
            "REASSIGN OWNED BY sharding_user TO postgres",
            "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM sharding_user",
            "GRANT SELECT ON ALL TABLES IN SCHEMA archive, public TO PUBLIC",
            "DROP SCHEMA public CASCADE",
            "ALTER SCHEMA public RENAME TO old",
            // Statements a statement holds.
            "CREATE SCHEMA s GRANT SELECT ON ALL TABLES IN SCHEMA public TO r",
            "CREATE PROCEDURE p() BEGIN ATOMIC DROP TABLE pgcat_decisions; END",
        ] {
            assert_eq!(refused(sql), Some(DECISIONS), "{sql}");
        }
        // Another schema's table of that name is the client's.
        assert_eq!(refused("SELECT * FROM archive.pgcat_decisions"), None);
        for sql in [
            "DROP TABLE countries",
            "GRANT SELECT ON ALL TABLES IN SCHEMA archive TO PUBLIC",
            "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO PUBLIC",
            "GRANT SELECT ON countries TO PUBLIC",
            "DROP SCHEMA archive",
        ] {
            assert_eq!(refused(sql), None, "{sql}");
        }
    }

    #[test]
    fn statements_without_a_sharded_table_need_one_shard() {
        for sql in [
            "SELECT 1",
            "SET statement_timeout = 0",
            "SELECT * FROM countries ORDER BY name",
            "SELECT * FROM archive.orders",
            "SELECT * FROM archive.events",
            "SELECT * FROM countries FOR UPDATE",
            "COPY countries TO STDOUT",
            // Tables the database didn't have when its tables were read.
            "INSERT INTO sessions VALUES (1)",
            "UPDATE archive.countries SET name = 'Peru'",
            "CREATE TABLE cities (id int)",
        ] {
            assert_eq!(plan_of(sql), Ok(None), "{sql}");
        }
    }

    #[test]
    fn a_write_to_a_table_every_shard_holds_runs_on_all_of_them() {
        for sql in [
            "INSERT INTO countries VALUES (1, 'Peru')",
            "INSERT INTO public.countries SELECT * FROM archive.events RETURNING id",
            "UPDATE countries SET name = 'Peru' WHERE id = 1",
            "UPDATE countries SET name = 'Peru' WHERE customer_id = 1",
            "DELETE FROM countries",
            "DELETE FROM countries USING archive.events e WHERE e.country = countries.id",
            "MERGE INTO countries c USING archive.events e ON e.country = c.id \
             WHEN MATCHED THEN DELETE",
            "TRUNCATE countries",
            "TRUNCATE cities, countries",
            "COPY countries FROM STDIN",
            "WITH gone AS (DELETE FROM countries RETURNING *) SELECT * FROM gone",
            "WITH new AS (INSERT INTO countries VALUES (1) RETURNING id) \
             INSERT INTO sessions SELECT id FROM new",
        ] {
            let copy = sql == "COPY countries FROM STDIN";
            assert_eq!(plan_of(sql), Ok(Some(Plan::Replicate { copy })), "{sql}");
            let statement = &sql::parse(sql).unwrap()[0];
            assert!(replicates(statement, &schema()), "{sql}");
        }

        // The shards wouldn't write the same rows, or the client would get
        // one shard's reply without the others' being checked against it.
        for sql in [
            "COPY countries FROM '/tmp/countries.csv'",
            "COPY countries FROM PROGRAM 'cat /tmp/countries.csv'",
            "COPY (DELETE FROM countries RETURNING *) TO STDOUT",
            "PREPARE gone AS DELETE FROM countries",
        ] {
            assert_eq!(plan_of(sql), Err(NOT_FOR_SEVERAL), "{sql}");
            let statement = &sql::parse(sql).unwrap()[0];
            assert!(replicates(statement, &schema()), "{sql}");
        }

        // What each shard would write is what its own rows say.
        for sql in [
            "INSERT INTO countries SELECT country FROM orders",
            "UPDATE countries SET orders = (SELECT count(*) FROM orders)",
            "DELETE FROM countries USING orders WHERE orders.country = countries.id",
            "WITH gone AS (DELETE FROM countries RETURNING *) SELECT * FROM gone, orders",
        ] {
            assert_eq!(plan_of(sql), Err(READS_SHARDED), "{sql}");
            let statement = &sql::parse(sql).unwrap()[0];
            assert!(replicates(statement, &schema()), "{sql}");
        }

        for sql in [
            "SELECT * FROM countries",
            "COPY countries TO STDOUT",
            "UPDATE orders SET country = (SELECT id FROM countries LIMIT 1)",
            "INSERT INTO sessions SELECT id FROM countries",
        ] {
            let statement = &sql::parse(sql).unwrap()[0];
            assert!(!replicates(statement, &schema()), "{sql}");
        }
    }

    #[test]
    fn an_update_or_a_delete_of_a_sharded_table_runs_on_every_shard() {
        for (sql, wrote) in [
            ("UPDATE orders SET total = 0", "UPDATE"),
            (
                "UPDATE public.orders o SET total = 0 WHERE note IS NULL RETURNING *",
                "UPDATE",
            ),
            ("DELETE FROM orders", "DELETE"),
            ("DELETE FROM orders WHERE total < $1 RETURNING id", "DELETE"),
            (
                "UPDATE orders SET country = (SELECT id FROM countries LIMIT 1)",
                "UPDATE",
            ),
            (
                "UPDATE orders o SET total = c.tax FROM countries c WHERE c.id = o.country",
                "UPDATE",
            ),
            (
                "UPDATE orders o SET total = i.price FROM order_items i \
                 WHERE i.customer_id = o.customer_id AND i.order_id = o.id",
                "UPDATE",
            ),
            (
                "DELETE FROM order_items i USING orders o \
                 WHERE o.customer_id = i.customer_id AND o.total = 0",
                "DELETE",
            ),
        ] {
            assert_eq!(plan_of(sql), Ok(Some(Plan::Write(wrote))), "{sql}");
        }

        for (sql, why) in [
            ("UPDATE orders SET customer_id = 5", SETS_KEY),
            (
                "UPDATE orders SET (total, \"Customer_ID\") = (0, 5)",
                SETS_KEY,
            ),
            (
                "INSERT INTO orders (customer_id, total) VALUES (1, 10) \
                 ON CONFLICT (customer_id) DO UPDATE SET customer_id = EXCLUDED.customer_id",
                SETS_KEY,
            ),
            (
                "INSERT INTO orders (customer_id, total) VALUES (1, 10) \
                 ON CONFLICT (customer_id) DO UPDATE SET (total, customer_id) = (0, 5)",
                SETS_KEY,
            ),
            (
                "WITH u AS (UPDATE orders SET customer_id = 5 WHERE customer_id = 1 RETURNING customer_id) \
                 SELECT * FROM u WHERE customer_id = 1",
                SETS_KEY,
            ),
            (
                "WITH u AS (INSERT INTO orders (customer_id, total) VALUES (1, 10) \
                 ON CONFLICT (customer_id) DO UPDATE SET customer_id = 5 RETURNING customer_id) \
                 SELECT * FROM u WHERE customer_id = 1",
                SETS_KEY,
            ),
            // The table isn't sharded, so the column isn't a sharding key.
            (
                "UPDATE sessions SET customer_id = o.customer_id FROM orders o",
                NOT_FOR_SEVERAL,
            ),
            // Rows of two shards would match, or a subquery would see one
            // shard's rows only.
            (
                "UPDATE orders o SET total = i.price FROM order_items i WHERE i.order_id = o.id",
                NOT_FOR_SEVERAL,
            ),
            ("DELETE FROM orders USING order_items", NOT_FOR_SEVERAL),
            (
                "DELETE FROM orders WHERE id IN (SELECT order_id FROM order_items)",
                NOT_FOR_SEVERAL,
            ),
            (
                "UPDATE orders SET total = (SELECT max(total) FROM orders)",
                NOT_FOR_SEVERAL,
            ),
            (
                "WITH big AS (SELECT 1) UPDATE orders SET total = 0",
                NOT_FOR_SEVERAL,
            ),
            (
                "UPDATE sessions SET total = o.total FROM orders o",
                NOT_FOR_SEVERAL,
            ),
        ] {
            assert_eq!(plan_of(sql), Err(why), "{sql}");
        }
    }

    #[test]
    fn rows_of_one_sharded_table_append() {
        for (sql, limit) in [
            ("SELECT * FROM orders", u64::MAX),
            ("SELECT FROM orders", u64::MAX),
            ("SELECT * FROM public.orders o", u64::MAX),
            ("SELECT * FROM public.events", u64::MAX),
            (
                "SELECT id, total * 2 AS double, note::text FROM orders WHERE total > 5",
                u64::MAX,
            ),
            // A subquery may read a table every shard has all of.
            (
                "SELECT * FROM orders WHERE country IN (SELECT id FROM countries)",
                u64::MAX,
            ),
            ("SELECT * FROM orders LIMIT ALL", u64::MAX),
            ("SELECT * FROM ONLY orders", u64::MAX),
            ("TABLE orders", u64::MAX),
            ("SELECT * FROM orders LIMIT 10", 10),
            ("SELECT 1 FROM orders LIMIT 0", 0),
            ("SELECT * FROM orders FETCH FIRST 3 ROWS ONLY", 3),
        ] {
            assert_eq!(
                plan_of(sql),
                Ok(Some(Plan::Append {
                    limit: Count::Rows(limit)
                })),
                "{sql}"
            );
        }
    }

    #[test]
    fn rows_of_tables_joined_on_the_sharding_key_append() {
        for (sql, limit) in [
            (
                "SELECT * FROM orders o JOIN order_items i ON i.customer_id = o.customer_id",
                u64::MAX,
            ),
            (
                "SELECT o.id, i.id FROM orders o, order_items i \
                 WHERE o.customer_id = i.customer_id AND i.order_id = o.id LIMIT 5",
                5,
            ),
            (
                "SELECT * FROM orders LEFT JOIN order_items USING (customer_id)",
                u64::MAX,
            ),
            // A table every shard has all of joins any other.
            (
                "SELECT * FROM orders JOIN countries ON countries.id = orders.country",
                u64::MAX,
            ),
            (
                "SELECT * FROM archive.events e JOIN orders ON orders.id = e.order_id",
                u64::MAX,
            ),
            ("SELECT * FROM orders, countries", u64::MAX),
            (
                "SELECT * FROM orders o JOIN order_items i USING (customer_id) \
                 LEFT JOIN countries c ON c.id = o.country",
                u64::MAX,
            ),
        ] {
            assert_eq!(
                plan_of(sql),
                Ok(Some(Plan::Append {
                    limit: Count::Rows(limit)
                })),
                "{sql}"
            );
        }

        let counted = "SELECT count(*), max(i.price) FROM orders o \
                       JOIN order_items i ON i.customer_id = o.customer_id";
        let combined = Plan::Combine(vec![Aggregate::Count, Aggregate::Max]);
        assert_eq!(plan_of(counted), Ok(Some(combined)));
    }

    #[test]
    fn aggregates_of_one_sharded_table_combine() {
        use Aggregate::{Count, Max, Min, Sum};

        for (sql, aggregates) in [
            ("SELECT count(*) FROM orders", vec![Count]),
            (
                "SELECT COUNT(id) AS n FROM orders WHERE total > 5",
                vec![Count],
            ),
            (
                "SELECT count(*), sum(total), min(id), max(id) FROM orders",
                vec![Count, Sum, Min, Max],
            ),
            ("SELECT pg_catalog.sum(total * 2) FROM orders", vec![Sum]),
            (
                "SELECT count(*) FILTER (WHERE total > 5) FROM orders",
                vec![Count],
            ),
            ("SELECT count(*) FROM orders LIMIT ALL", vec![Count]),
        ] {
            assert_eq!(plan_of(sql), Ok(Some(Plan::Combine(aggregates))), "{sql}");
        }
    }

    #[test]
    fn a_min_or_max_of_a_time_is_sorted() {
        // Only a sorted plan has the shards send the bytes of a time.
        for sql in [
            "SELECT min(placed) FROM orders",
            "SELECT count(*), max(placed) FROM orders WHERE id > 1",
        ] {
            let plan = plan_of(sql);
            assert!(matches!(plan, Ok(Some(Plan::Sorted(_)))), "{sql}: {plan:?}");
        }
        let combined = Plan::Combine(vec![Aggregate::Min, Aggregate::Count]);
        assert_eq!(
            plan_of("SELECT min(id), count(*) FROM orders"),
            Ok(Some(combined))
        );
    }

    #[test]
    fn a_limit_that_is_a_parameter_or_a_bigint_is_appended() {
        for (sql, limit) in [
            ("SELECT * FROM orders LIMIT $1", Count::Param(0)),
            (
                "SELECT * FROM orders WHERE id = $10 LIMIT $1",
                Count::Param(0),
            ),
            (
                "SELECT * FROM orders WHERE id = $1 LIMIT $2",
                Count::Param(1),
            ),
            (
                "SELECT * FROM orders LIMIT 5000000000",
                Count::Rows(5_000_000_000),
            ),
            // The shards fail it.
            ("SELECT * FROM orders LIMIT -1", Count::Rows(u64::MAX)),
        ] {
            assert_eq!(plan_of(sql), Ok(Some(Plan::Append { limit })), "{sql}");
        }
        // A parameter that is elsewhere too has the type it has there.
        for sql in [
            "SELECT * FROM orders WHERE id = $1 LIMIT $1",
            "SELECT * FROM orders WHERE id > $2 ORDER BY id LIMIT 5 OFFSET $2",
        ] {
            assert_eq!(plan_of(sql), Ok(Some(Plan::DataFusion)), "{sql}");
        }
    }

    #[test]
    fn a_count_that_is_a_parameter_is_the_binds_value() {
        let mut params = BindParams::default();
        for (format, value) in [
            (0, Some(b"7".to_vec())),
            (1, Some(7i16.to_be_bytes().to_vec())),
            (1, Some(7i32.to_be_bytes().to_vec())),
            (1, Some(7i64.to_be_bytes().to_vec())),
            (0, None),
            (0, Some(b"-1".to_vec())),
        ] {
            params.push(format, value);
        }
        let types = [0, INT2_OID, INT4_OID, INT8_OID, 0, 0];
        let rows = |index| Count::Param(index).rows(Some((&params, &types)), 99);
        assert_eq!((0..4).map(rows).collect::<Vec<_>>(), [Some(7); 4]);
        // NULL, a negative number (which the shards fail), or none.
        assert_eq!([4, 5, 6].map(rows), [Some(99); 3]);
        assert_eq!(Count::Rows(3).rows(None, 99), Some(3));
        // Spaces around it, as Postgres reads one, and a bigint undeclared.
        let mut params = BindParams::default();
        params.push(0, Some(b" 4\n".to_vec()));
        params.push(1, Some(4i64.to_be_bytes().to_vec()));
        let rows = |index| Count::Param(index).rows(Some((&params, &[0, 0])), 99);
        assert_eq!([0, 1].map(rows), [Some(4); 2]);
        // What the shards would round, or not read as a bigint, and a
        // binary value of another length.
        let mut params = BindParams::default();
        params.push(0, Some(b"5.5".to_vec()));
        params.push(0, Some(b"5".to_vec()));
        params.push(0, Some(b"5".to_vec()));
        params.push(1, Some(5.0f64.to_be_bytes().to_vec()));
        params.push(1, Some(7i32.to_be_bytes().to_vec()));
        use crate::codec::{FLOAT8_OID, NUMERIC_OID, TEXT_OID};
        let types = [0, NUMERIC_OID, TEXT_OID, FLOAT8_OID, INT8_OID];
        let rows = |index| Count::Param(index).rows(Some((&params, &types)), 99);
        assert_eq!((0..5).map(rows).collect::<Vec<_>>(), [None; 5]);
    }

    #[test]
    fn what_needs_all_rows_together_goes_to_datafusion() {
        for sql in [
            "SELECT country, avg(total) FROM orders GROUP BY country",
            "SELECT * FROM orders LIMIT 10 OFFSET 5",
            "SELECT * FROM orders OFFSET 5",
            "SELECT * FROM orders LIMIT 5 + 5",
            "SELECT id FROM orders UNION SELECT id FROM orders",
            "WITH big AS (SELECT * FROM orders WHERE total > 5) SELECT * FROM big",
            // Joins that aren't on the sharding key: rows of two shards match.
            "SELECT * FROM orders JOIN order_items ON order_items.order_id = orders.id",
            "SELECT * FROM orders, order_items",
            "SELECT * FROM countries LEFT JOIN orders ON countries.id = orders.country",
            "SELECT * FROM (SELECT * FROM orders) o",
            "SELECT * FROM orders TABLESAMPLE SYSTEM (10)",
            "SELECT * FROM orders WHERE id IN (SELECT order_id FROM order_items)",
            "SELECT * FROM countries WHERE id IN (SELECT country FROM orders)",
            "SELECT (SELECT count(*) FROM orders)",
            // Calls that aren't one of the four aggregates, alone.
            "SELECT avg(total) FROM orders",
            "SELECT count(DISTINCT country) FROM orders",
            "SELECT array_agg(id ORDER BY id) FROM orders",
            "SELECT count(*) + 1 FROM orders",
            "SELECT (SELECT max(o.total)) FROM orders o",
            "SELECT count(*)::int FROM orders",
            "SELECT max(id) - min(id) FROM orders",
            "SELECT \"COUNT\"(*) FROM orders",
            "SELECT lower(note) FROM orders",
            "SELECT id, row_number() OVER () FROM orders",
            "SELECT sum(total) OVER () FROM orders",
            "SELECT JSON_ARRAYAGG(id) FROM orders",
            "SELECT JSON_OBJECTAGG(id: note) FROM orders",
        ] {
            assert_eq!(plan_of(sql), Ok(Some(Plan::DataFusion)), "{sql}");
        }
    }

    #[test]
    fn an_intersect_all_or_an_except_all_across_shards_is_refused() {
        for sql in [
            "SELECT id FROM orders INTERSECT ALL SELECT id FROM orders WHERE total > 5",
            "SELECT id FROM orders EXCEPT ALL SELECT id FROM orders WHERE total > 5",
            "SELECT id FROM countries EXCEPT ALL SELECT country FROM orders",
            "SELECT id FROM orders UNION SELECT id FROM orders EXCEPT ALL SELECT 1",
            "SELECT count(*) FROM (SELECT id FROM orders INTERSECT ALL SELECT 1) o",
            "WITH e AS (SELECT id FROM orders EXCEPT ALL SELECT 1) SELECT * FROM e",
            "SELECT * FROM orders WHERE id IN (SELECT 1 INTERSECT ALL SELECT order_id FROM order_items)",
        ] {
            assert_eq!(plan_of(sql), Err(SET_ALL), "{sql}");
        }
        for sql in [
            "SELECT id FROM orders UNION ALL SELECT id FROM orders",
            "SELECT id FROM orders INTERSECT SELECT id FROM orders WHERE total > 5",
            "SELECT id FROM orders EXCEPT SELECT id FROM orders WHERE total > 5",
        ] {
            assert_eq!(plan_of(sql), Ok(Some(Plan::DataFusion)), "{sql}");
        }
        // Each shard has all of a table every shard holds.
        let only_countries = "SELECT * FROM orders WHERE country IN \
            (SELECT id FROM countries INTERSECT ALL SELECT id FROM countries)";
        assert!(matches!(
            plan_of(only_countries),
            Ok(Some(Plan::Append { .. }))
        ));
    }

    #[test]
    fn rows_the_shards_sort_or_group_merge() {
        for sql in [
            "SELECT * FROM orders ORDER BY id",
            "SELECT * FROM orders ORDER BY id + 1",
            "SELECT DISTINCT country FROM orders",
            "SELECT * FROM orders WHERE total > 5 ORDER BY id DESC LIMIT 10 OFFSET 5",
            "SELECT country, count(*) FROM orders GROUP BY country",
            "SELECT o.id FROM orders o JOIN order_items i USING (customer_id) ORDER BY o.id",
        ] {
            let plan = plan_of(sql);
            assert!(matches!(plan, Ok(Some(Plan::Sorted(_)))), "{sql}: {plan:?}");
        }

        // Each shard would sort the rows it joins, not all that join.
        let sql = "SELECT * FROM orders o JOIN order_items i ON i.order_id = o.id ORDER BY o.id";
        assert_eq!(plan_of(sql), Ok(Some(Plan::DataFusion)));
    }

    #[test]
    fn aggregates_that_pgcat_finishes_merge() {
        for sql in [
            "SELECT country, avg(id) FROM orders GROUP BY country",
            "SELECT avg(id), max(country) FROM orders",
            // The one row of all the rows, cut by a LIMIT.
            "SELECT count(*) FROM orders LIMIT 1",
            // Not SQL: each shard says so (42803), as Postgres does.
            "SELECT count(*), id FROM orders",
            // pgcat applies the HAVING to the one group.
            "SELECT count(*) FROM orders HAVING count(*) > 5",
        ] {
            let plan = plan_of(sql);
            assert!(matches!(plan, Ok(Some(Plan::Sorted(_)))), "{sql}: {plan:?}");
        }
    }

    #[test]
    fn a_table_that_may_be_sharded_or_not_is_refused() {
        for sql in [
            "SELECT * FROM events",
            "SELECT * FROM countries WHERE id IN (SELECT country FROM events)",
            "INSERT INTO events VALUES (1)",
        ] {
            assert!(
                plan_of(sql).unwrap_err().contains("name its schema"),
                "{sql}"
            );
        }
    }

    #[test]
    fn an_insert_into_a_sharded_table_is_split() {
        for sql in [
            "INSERT INTO orders (id) VALUES (1), (2)",
            "INSERT INTO public.orders (id, total) VALUES ($1, $2), ($3, $4) RETURNING id",
            "INSERT INTO orders (id) VALUES (1) ON CONFLICT DO NOTHING",
            "INSERT INTO orders (id, country) VALUES (1, (SELECT id FROM countries LIMIT 1))",
        ] {
            let Statement::InsertStmt(insert) = &sql::parse(sql).unwrap()[0] else {
                panic!("{sql}");
            };
            let split = Plan::Insert(Arc::new((**insert).clone()));
            assert_eq!(plan_of(sql), Ok(Some(split)), "{sql}");
        }
    }

    #[test]
    fn a_copy_into_a_sharded_table_is_split() {
        for sql in [
            "COPY orders FROM STDIN",
            "COPY public.orders (id, total) FROM STDIN (FORMAT csv)",
            "COPY orders (id) FROM STDIN WHERE id > 5",
        ] {
            let Statement::CopyStmt(copy) = &sql::parse(sql).unwrap()[0] else {
                panic!("{sql}");
            };
            let split = Plan::Copy(Arc::new((**copy).clone()));
            assert_eq!(plan_of(sql), Ok(Some(split)), "{sql}");
        }
    }

    #[test]
    fn only_a_select_that_writes_nothing_runs_on_every_shard() {
        for sql in [
            "INSERT INTO orders (id) SELECT order_id FROM order_items",
            "INSERT INTO orders (id) VALUES ((SELECT max(id) FROM orders))",
            "INSERT INTO countries SELECT country FROM orders",
            "TRUNCATE orders",
            "ALTER TABLE orders ADD COLUMN note text",
            "EXPLAIN SELECT * FROM orders",
            "COPY orders TO STDOUT",
            "COPY (SELECT * FROM orders) TO STDOUT",
            "SELECT * FROM orders FOR UPDATE",
            "SELECT * INTO backup FROM orders",
            "WITH gone AS (DELETE FROM orders RETURNING *) SELECT * FROM gone",
        ] {
            assert!(plan_of(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn subqueries_on_the_sharding_key_push_down() {
        for sql in [
            "SELECT * FROM orders o WHERE EXISTS (SELECT 1 FROM order_items i WHERE i.customer_id = o.customer_id)",
            "SELECT * FROM orders o WHERE NOT EXISTS (SELECT 1 FROM order_items i WHERE i.customer_id = o.customer_id AND i.price > 10)",
            "SELECT * FROM orders WHERE customer_id IN (SELECT customer_id FROM order_items)",
        ] {
            assert_eq!(
                plan_of(sql),
                Ok(Some(Plan::Append { limit: Count::Rows(u64::MAX) })),
                "{sql}"
            );
        }

        // NOT IN, non-key subqueries, and shadowed/non-table FROM stay on DataFusion.
        for sql in [
            "SELECT * FROM orders WHERE customer_id NOT IN (SELECT customer_id FROM order_items WHERE price > 10)",
            "SELECT * FROM orders WHERE NOT (customer_id IN (SELECT customer_id FROM order_items))",
            "SELECT * FROM orders o WHERE EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.id)",
            "SELECT * FROM orders WHERE id IN (SELECT order_id FROM order_items)",
            "SELECT * FROM orders WHERE customer_id IN (SELECT customer_id FROM order_items LIMIT 5)",
            "SELECT * FROM orders WHERE EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = orders.customer_id)",
            "SELECT * FROM orders o WHERE EXISTS (SELECT 1 FROM order_items i, (VALUES (1)) o(customer_id) WHERE i.customer_id = o.customer_id)",
        ] {
            assert_eq!(plan_of(sql), Ok(Some(Plan::DataFusion)), "{sql}");
        }
    }

    #[test]
    fn group_by_and_distinct_on_sharding_key_push_whole() {
        let mut s = schema();
        s.sharded.insert("public.ref_with_key".into(), false);
        for (col, oid) in [
            ("public.orders.customer_id", 23),
            ("public.orders.total", 1700),
            ("public.orders.note", 25),
            ("public.order_items.customer_id", 23),
            ("public.order_items.price", 1700),
            ("public.ref_with_key.customer_id", 23),
        ] {
            s.types.insert(col.into(), oid);
        }
        let plan_with = |sql: &str| {
            let statements = sql::parse(sql).unwrap();
            plan(&statements[0], &s, "customer_id")
        };

        // Unordered GROUP BY / DISTINCT / DISTINCT ON containing the sharding key -> Append.
        for (sql, limit) in [
            (
                "SELECT customer_id, count(*), avg(total), count(DISTINCT note) FROM orders GROUP BY customer_id",
                u64::MAX,
            ),
            (
                "SELECT customer_id, sum(total) FROM orders GROUP BY customer_id HAVING count(*) > 2 LIMIT 10",
                10,
            ),
            (
                "SELECT customer_id AS cid, count(*) FROM orders GROUP BY 1",
                u64::MAX,
            ),
            (
                "SELECT customer_id AS cid, count(*) FROM orders GROUP BY cid",
                u64::MAX,
            ),
            (
                "SELECT o.customer_id, count(i.price) FROM orders o JOIN order_items i ON i.customer_id = o.customer_id GROUP BY o.customer_id",
                u64::MAX,
            ),
            ("SELECT DISTINCT customer_id, note FROM orders", u64::MAX),
            (
                "SELECT DISTINCT customer_id, note FROM orders GROUP BY customer_id, note",
                u64::MAX,
            ),
            (
                "SELECT DISTINCT ON (customer_id) customer_id AS customer_id, total FROM orders",
                u64::MAX,
            ),
            (
                "SELECT DISTINCT ON (customer_id) note, total * 2, * FROM orders",
                u64::MAX,
            ),
            (
                "SELECT DISTINCT ON (customer_id) customer_id, COALESCE(note, ''), CASE WHEN total > 1 THEN 'big' END, \
                 GREATEST(total, 0), ARRAY[total], ROW(note), current_date, note IS NOT TRUE, EXISTS (SELECT 1), o.* FROM orders o",
                u64::MAX,
            ),
            ("SELECT DISTINCT * FROM orders", u64::MAX),
            (
                "SELECT DISTINCT ON (customer_id) customer_id, total FROM orders",
                u64::MAX,
            ),
        ] {
            assert_eq!(
                plan_with(sql),
                Ok(Some(Plan::Append { limit: Count::Rows(limit) })),
                "{sql}"
            );
        }

        // Ordered GROUP BY / DISTINCT / DISTINCT ON containing the sharding key -> Sorted.
        for sql in [
            "SELECT customer_id, count(*) AS n, avg(total) FROM orders GROUP BY customer_id HAVING count(*) > 1 ORDER BY n DESC, customer_id ASC LIMIT 10 OFFSET 5",
            "SELECT customer_id, sum(total) AS s FROM orders GROUP BY customer_id ORDER BY sum(total) * 2 DESC, customer_id LIMIT 5",
            "SELECT DISTINCT customer_id, note FROM orders ORDER BY note, customer_id LIMIT 10",
            "SELECT DISTINCT ON (customer_id) customer_id, total FROM orders ORDER BY customer_id, total DESC LIMIT 10 OFFSET 2",
        ] {
            match plan_with(sql) {
                Ok(Some(Plan::Sorted(_))) => (),
                other => panic!("{sql}: expected Plan::Sorted, got {other:?}"),
            }
        }

        // Nullable side of an outer join can produce NULL groups on every shard,
        // so it must not be pushed whole as Plan::Append.
        for sql in [
            "SELECT i.customer_id, count(*) FROM orders o LEFT JOIN order_items i ON i.customer_id = o.customer_id GROUP BY i.customer_id",
            "SELECT o.customer_id, count(*) FROM orders o RIGHT JOIN order_items i ON i.customer_id = o.customer_id GROUP BY o.customer_id",
            "SELECT o.customer_id, count(*) FROM orders o FULL JOIN order_items i ON i.customer_id = o.customer_id GROUP BY o.customer_id",
            "SELECT DISTINCT i.customer_id FROM orders o LEFT JOIN order_items i ON i.customer_id = o.customer_id",
            "SELECT DISTINCT ON (i.customer_id) i.customer_id, o.id FROM orders o LEFT JOIN order_items i ON i.customer_id = o.customer_id",
        ] {
            assert!(
                !matches!(plan_with(sql), Ok(Some(Plan::Append { .. }))),
                "{sql}: must not push whole"
            );
        }

        // What isn't pushed whole: pgcat merges the groups, or DataFusion runs it.
        for sql in [
            // Same-named column on a reference table does not partition by sharding key.
            "SELECT r.customer_id, avg(o.total) FROM orders o JOIN ref_with_key r ON o.country = r.customer_id GROUP BY r.customer_id",
            "SELECT DISTINCT r.customer_id FROM orders o JOIN ref_with_key r ON o.country = r.customer_id",
            // Unqualified customer_id when both sharded and reference table have it is ambiguous -> don't push whole.
            "SELECT customer_id, avg(total) FROM orders JOIN ref_with_key USING (customer_id) GROUP BY customer_id",
            // ROLLUP / CUBE / GROUPING SETS aggregate across shards.
            "SELECT customer_id, count(*) FROM orders GROUP BY ROLLUP (customer_id)",
            // Window function runs across all groups.
            "SELECT customer_id, count(*), row_number() OVER (ORDER BY count(*) DESC) FROM orders GROUP BY customer_id",
            // DISTINCT without sharding key.
            "SELECT DISTINCT note FROM orders",
            // A DISTINCT of groups that have the key, without it.
            "SELECT DISTINCT note FROM orders GROUP BY customer_id, note",
            "SELECT DISTINCT count(*) FROM orders GROUP BY customer_id",
            "SELECT DISTINCT ON (note) note, customer_id FROM orders GROUP BY customer_id, note",
            // A bare name in DISTINCT ON is an output column's first.
            "SELECT DISTINCT ON (customer_id) note AS customer_id, total FROM orders",
            "SELECT DISTINCT ON (customer_id) total::bigint AS customer_id FROM orders",
            "SELECT DISTINCT ON (customer_id) note AS customer_id, count(*) FROM orders GROUP BY customer_id",
            "SELECT DISTINCT ON (customer_id) customer_id(note) FROM orders",
            "SELECT DISTINCT ON (customer_id) (SELECT r.customer_id FROM ref_with_key r) FROM orders",
            // As does a star of what isn't a sharded table of the FROM.
            "SELECT DISTINCT ON (customer_id) s.* FROM orders o, LATERAL (SELECT o.note AS customer_id) s",
            "SELECT DISTINCT ON (customer_id) r.* FROM orders o LEFT JOIN ref_with_key r ON o.country = r.customer_id",
            "SELECT DISTINCT ON (customer_id) r.* FROM orders o JOIN ref_with_key r ON o.country = r.customer_id",
            // GROUP BY without sharding key.
            "SELECT country, avg(total) FROM orders GROUP BY country",
        ] {
            let Statement::SelectStmt(select) = &sql::parse(sql).unwrap()[0] else {
                panic!("{sql}");
            };
            assert_eq!(whole(select, &s, "customer_id"), None, "{sql}");
        }
    }

    #[test]
    fn colocated_requires_every_sharded_table_to_join_on_the_key() {
        let s = schema();
        let is_colocated = |sql: &str| {
            let statement = &sql::parse(sql).unwrap()[0];
            colocated(statement, &s, "customer_id")
        };
        for sql in [
            "SELECT * FROM orders WHERE customer_id = 5",
            "SELECT * FROM orders WHERE customer_id = $1 FOR UPDATE",
            "SELECT * FROM orders WHERE customer_id = $1 FOR SHARE",
            "SELECT * FROM orders o JOIN order_items i USING (customer_id) WHERE customer_id = $1 FOR UPDATE OF o",
            "SELECT * FROM orders o JOIN order_items i ON o.customer_id = i.customer_id WHERE o.customer_id = 5",
            "SELECT o.total, (SELECT count(*) FROM order_items i WHERE i.customer_id = o.customer_id) FROM orders o WHERE o.customer_id = $1",
            "SELECT o.total, (SELECT count(*) FROM order_items i WHERE i.customer_id::int = o.customer_id) FROM orders o WHERE o.customer_id = 1",
            "SELECT o.total, (SELECT count(*) FROM order_items i WHERE i.customer_id IS NOT DISTINCT FROM o.customer_id) FROM orders o WHERE o.customer_id = 1",
            "UPDATE orders SET total = (SELECT count(*) FROM countries) WHERE customer_id = 5",
            "UPDATE orders SET total = (SELECT count(*) FROM order_items i WHERE i.customer_id = orders.customer_id) WHERE customer_id = $1",
            "UPDATE orders SET total = 1 WHERE customer_id = 1 AND EXISTS (SELECT 1 FROM order_items i WHERE i.customer_id::int = orders.customer_id)",
            "UPDATE orders SET total = 1 WHERE customer_id = 1 AND EXISTS (SELECT 1 FROM order_items i WHERE i.customer_id IS NOT DISTINCT FROM orders.customer_id)",
            "UPDATE orders SET total = 1 WHERE customer_id = $1 RETURNING (SELECT count(*) FROM order_items i WHERE i.customer_id = orders.customer_id)",
            "WITH r AS (SELECT code FROM countries WHERE code = 'US') UPDATE orders SET country = (SELECT code FROM r) WHERE customer_id = $1",
            "WITH r AS (SELECT * FROM countries) SELECT o.total, r.name FROM orders o JOIN r ON o.country = r.code WHERE o.customer_id = $1",
            "WITH i AS (SELECT * FROM order_items WHERE customer_id = $1) UPDATE orders SET total = (SELECT count(*) FROM i) WHERE customer_id = $1",
            "INSERT INTO orders (customer_id, total) VALUES (5, 10)",
            "INSERT INTO orders (id, customer_id, total) VALUES (99, 1, (SELECT count(*) FROM orders WHERE customer_id = 1))",
            "INSERT INTO orders (id, customer_id, total) VALUES (99, $1, (SELECT count(*) FROM orders WHERE customer_id = $1))",
            "INSERT INTO orders (customer_id, total) VALUES ($1, 10) ON CONFLICT (customer_id) DO UPDATE SET total = (SELECT count(*) FROM order_items WHERE order_items.customer_id = EXCLUDED.customer_id)",
            "DELETE FROM orders WHERE customer_id = $1 AND id IN (SELECT id FROM orders WHERE customer_id = $1 AND total > 100)",
            "COPY (SELECT * FROM orders WHERE customer_id = 5) TO STDOUT",
        ] {
            assert!(is_colocated(sql), "{sql}");
        }
        for sql in [
            "UPDATE orders SET total = (SELECT count(*) FROM orders) WHERE customer_id = 5",
            "SELECT (SELECT count(*) FROM orders) FROM orders WHERE customer_id = 5",
            "DELETE FROM orders WHERE customer_id = 5 AND total < (SELECT avg(total) FROM orders)",
            "DELETE FROM orders WHERE customer_id = $1 AND id IN (SELECT id FROM orders WHERE total > 100)",
            "DELETE FROM orders WHERE id IN (SELECT id FROM orders WHERE customer_id = 5)",
            // Sublink or CTE filtered on a different key or different $param than the outer query.
            "SELECT o.total, (SELECT count(*) FROM order_items i WHERE i.customer_id = 3) FROM orders o WHERE o.customer_id = 1",
            "SELECT o.total, (SELECT count(*) FROM order_items i WHERE i.customer_id = $1) FROM orders o WHERE o.customer_id = $2",
            "WITH x AS (SELECT * FROM order_items WHERE customer_id = 3) SELECT o.total, (SELECT count(*) FROM x) FROM orders o WHERE o.customer_id = 1",
            "SELECT o.total, (SELECT count(*) FROM order_items i WHERE i.customer_id = o.customer_id AND EXISTS (SELECT 1 FROM order_items i2 WHERE i2.customer_id = 3)) FROM orders o WHERE o.customer_id = 1",
            "SELECT * FROM orders o WHERE o.customer_id = 1 AND EXISTS (SELECT 1 FROM order_items i WHERE i.customer_id = 3) FOR UPDATE",
            "UPDATE orders o SET total = 1 WHERE o.customer_id = 1 AND EXISTS (SELECT 1 FROM order_items i WHERE i.customer_id = 3)",
            "UPDATE orders SET total = (SELECT count(*) FROM order_items i WHERE i.customer_id = 3) WHERE customer_id = 1",
            "WITH x AS (SELECT * FROM order_items WHERE customer_id = 3) UPDATE orders SET total = (SELECT count(*) FROM x) WHERE customer_id = 1",
            "WITH x AS (SELECT count(*) n FROM order_items WHERE customer_id = 3) UPDATE orders o SET total = x.n FROM x WHERE o.customer_id = 1",
            "DELETE FROM orders WHERE customer_id = 1 AND EXISTS (SELECT 1 FROM order_items i WHERE i.customer_id = 3)",
            "DELETE FROM orders WHERE customer_id = 1 AND id IN (SELECT id FROM orders WHERE customer_id = 3)",
            "DELETE FROM orders WHERE customer_id = $1 AND id IN (SELECT id FROM orders WHERE customer_id = $2)",
            "DELETE FROM orders WHERE customer_id = 1 RETURNING (SELECT count(*) FROM order_items i WHERE i.customer_id = 3)",
            "INSERT INTO orders (customer_id, total) VALUES (5, (SELECT count(*) FROM orders))",
            "INSERT INTO orders (id, customer_id, total) VALUES (99, 1, (SELECT count(*) FROM orders WHERE customer_id = 3))",
            "INSERT INTO orders (id, customer_id, total) VALUES (99, $1, (SELECT count(*) FROM orders WHERE customer_id = $2))",
            "INSERT INTO orders (id, customer_id, total) VALUES (99, 1, (SELECT count(*) FROM orders WHERE customer_id = 1)), (100, 2, 0)",
            "SELECT o.total, (SELECT count(*) FROM order_items i WHERE i.customer_id::bool = o.customer_id::bool) FROM orders o WHERE o.customer_id = 1",
            "SELECT * FROM orders o JOIN order_items i ON o.customer_id IS NOT DISTINCT FROM i.customer_id",
            "WITH c AS (SELECT count(*) AS n FROM orders) SELECT c.n FROM orders, c WHERE orders.customer_id = 5",
            "WITH c AS (SELECT count(*) AS n FROM orders) UPDATE orders SET total = (SELECT n FROM c) WHERE customer_id = 5",
            "WITH w AS (UPDATE order_items SET price = 1 WHERE customer_id = $1 RETURNING *) SELECT * FROM orders WHERE customer_id = $1",
            "UPDATE orders o SET total = 1 FROM order_items i WHERE o.customer_id = 5",
            "SELECT * INTO new_orders FROM orders WHERE customer_id = 5",
        ] {
            assert!(!is_colocated(sql), "{sql}");
        }
        // Unkeyed locking SELECT still refused when scattering across shards.
        assert!(plan(
            &sql::parse("SELECT * FROM orders FOR UPDATE").unwrap()[0],
            &s,
            "customer_id"
        )
        .is_err());
    }

    #[test]
    fn nondeterministic_collation_refuses_cross_shard_merge() {
        let mut s = schema();
        s.nondeterministic.insert("public.orders.note".to_string());
        let plan_with = |sql: &str| plan(&sql::parse(sql).unwrap()[0], &s, "customer_id");

        for sql in [
            "SELECT DISTINCT note FROM orders",
            "SELECT DISTINCT country, note FROM orders",
            "SELECT note, count(*) FROM orders GROUP BY note",
            "SELECT note, count(*) FROM orders GROUP BY 1",
            "SELECT note AS n, count(*) FROM orders GROUP BY n",
            "SELECT count(DISTINCT note) FROM orders",
            "SELECT id, note FROM orders ORDER BY note",
        ] {
            assert_eq!(plan_with(sql), Err(NONDETERMINISTIC_COLLATION), "{sql}");
        }
        // Append, whole pushdown (including DISTINCT * / GROUP BY with sharding key),
        // and sorting by a deterministic column still work.
        for sql in [
            "SELECT id, note FROM orders",
            "SELECT DISTINCT * FROM orders",
            "SELECT id, note FROM orders ORDER BY id",
            "SELECT customer_id, note, count(*) FROM orders GROUP BY customer_id, note",
        ] {
            assert!(plan_with(sql).is_ok(), "{sql}");
        }
    }
}
