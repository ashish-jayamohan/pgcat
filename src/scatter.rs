//! Statements that no one shard can answer. Every shard runs such a
//! SELECT, or each shard its rows of an INSERT or of a COPY, and pgcat
//! merges their replies into one.
//!
//! `plan` says how, for a statement the query router found no shard for,
//! and a `Gather` does the merging. A reply the shards' don't add up to is
//! `Local`'s, with the `datafusion` feature.

mod copy;
mod gather;
mod joins;
#[cfg(feature = "datafusion")]
mod local;
mod sorted;

/// Without DataFusion, pgcat answers no statement itself.
#[cfg(not(feature = "datafusion"))]
mod local {
    use std::sync::Arc;

    use bytes::BytesMut;

    use crate::messages::BindParams;
    use crate::schema::Schema;

    pub enum Local {}

    impl Local {
        pub fn new(_: &str, _: Arc<Schema>, _: usize, _: usize) -> Option<Local> {
            None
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

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::query_router::{node, writes};
use crate::schema::Schema;
use crate::sql::{self, ast, Statement};

/// How the shards' replies to a statement become one reply.
#[derive(Debug, PartialEq, Clone)]
pub enum Plan {
    /// The reply is the shards' rows, up to `limit` of them: `u64::MAX`
    /// without a LIMIT.
    Append { limit: u64 },

    /// Each shard returns one row of aggregates, and so does the reply: each
    /// column is the shards' values of it, combined as its aggregate says.
    Combine(Vec<Aggregate>),

    /// Each shard sorts its rows, or its groups of them, as this says, and
    /// the reply is the shards' rows in the one order: the rows of a group
    /// as one row.
    Sorted(Arc<Sorted>),

    /// The shards' replies don't add up to the answer. It takes the rows of
    /// all shards together, as a join of tables on other columns than the
    /// sharding key does: DataFusion reads them and runs the statement.
    DataFusion,

    /// Each shard is sent this INSERT with the rows of its sharding keys
    /// (`QueryRouter::split`). The reply is the shards' rows, if it returns
    /// any, and how many rows they inserted together.
    Insert(Arc<ast::InsertStmt>),

    /// Every shard runs this COPY, and is sent the rows of its sharding
    /// keys in the client's data (`QueryRouter::copy_rows`). The reply says
    /// how many rows they copied together.
    Copy(Arc<ast::CopyStmt>),

    /// Every shard runs the statement as it is, and writes its own rows of
    /// a sharded table. The reply is the shards' rows, if it returns any,
    /// and how many rows they wrote together, after what they did with
    /// them: `UPDATE` or `DELETE`.
    Write(&'static str),

    /// Every shard runs the statement as it is, and writes the same rows of
    /// a table that all of them hold. The reply is the first shard's, and
    /// the others have to say they did the same.
    Replicate {
        /// Whether it's a COPY of the client's data, which every shard is
        /// then sent all of.
        copy: bool,
    },
}

/// Why a statement that names a sharded table can't run on several shards.
const UNSURE: &str = "a table is sharded in one schema and not in another: name its schema";
const READS_SHARDED: &str =
    "a statement that writes a table every shard holds all of can't read a sharded table";
const SETS_KEY: &str = "the sharding key can't be updated";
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
/// doesn't have to: it names no sharded table, so any shard has all it reads.
/// `key` is the sharding key's column, in lowercase.
pub fn plan(
    statement: &Statement,
    schema: &Schema,
    key: &str,
) -> Result<Option<Plan>, &'static str> {
    let tables = Tables::of(statement, schema);
    type Condition = Option<Box<ast::Node>>;
    let colocated = |target: &Option<ast::RangeVar>, from: &[ast::Node], condition: &Condition| {
        let joined = joins::colocated(target.as_ref(), from, node(condition), schema, key);
        joined == Some(tables.sharded)
    };

    let replicated = tables.replicated && !copies_out(statement);

    match statement {
        _ if tables.unsure => Err(UNSURE),
        // Each shard would write what its own rows say.
        _ if replicated && tables.sharded > 0 => Err(READS_SHARDED),
        // The shards wouldn't write the same rows: a file is each server's
        // own, the rows a COPY TO writes are one shard's reply, and what is
        // prepared now writes later, on one of them.
        Statement::CopyStmt(copy) if replicated && !copies_in(copy) => Err(NOT_FOR_SEVERAL),
        Statement::PrepareStmt(_) if replicated => Err(NOT_FOR_SEVERAL),
        _ if replicated => Ok(Some(Plan::Replicate {
            copy: matches!(statement, Statement::CopyStmt(_)),
        })),
        // A COPY TO only reads.
        Statement::CopyStmt(copy) if !copy.is_from => match tables.sharded {
            0 => Ok(None),
            _ => Err(NOT_FOR_SEVERAL),
        },
        _ if tables.sharded == 0 => Ok(None),
        Statement::SelectStmt(select) if !writes(select) => {
            // A sharded table outside the FROM is in a subquery, which
            // would see one shard's rows only.
            let sorted =
                || sorted::plan(select, schema).map(|sorted| Plan::Sorted(Arc::new(sorted)));
            let merged = match colocated(&None, &select.from_clause, &select.where_clause) {
                true => merge(select).or_else(sorted),
                false => None,
            };
            Ok(Some(merged.unwrap_or(Plan::DataFusion)))
        }
        // Its rows are the sharded table's, and it reads no other.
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
        // A row with another key would stay on a shard that isn't its key's.
        Statement::UpdateStmt(update)
            if sharded(&update.relation, schema)
                && update.target_list.iter().any(|set| sets(set, key)) =>
        {
            Err(SETS_KEY)
        }
        // Each shard writes its rows of the table, which it finds with the
        // rows it holds of the others.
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

/// Whether a statement writes a table that every shard holds all of: no
/// sharding key says which shard runs it, as all of them have to.
pub fn replicates(statement: &Statement, schema: &Schema) -> bool {
    !copies_out(statement) && Tables::of(statement, schema).replicated
}

/// Whether a statement is a COPY of a table TO somewhere, which only reads
/// the table.
fn copies_out(statement: &Statement) -> bool {
    matches!(statement, Statement::CopyStmt(copy) if !copy.is_from && copy.relation.is_some())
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

/// Whether a target of an UPDATE sets the sharding key.
fn sets(target: &ast::Node, key: &str) -> bool {
    matches!(&target.node, Some(Statement::ResTarget(target)) if target.name.to_lowercase() == key)
}

/// The tables a walk names.
struct Tables<'s> {
    schema: &'s Schema,
    /// The schema of the table being read: empty if the statement gives none.
    table_schema: String,
    /// Whether the table being read is one the statement writes.
    written: bool,
    /// How many are sharded, a table counting each time it's named.
    sharded: usize,
    /// Whether one may be sharded or not, as `Schema::is_sharded` can't say.
    unsure: bool,
    /// Whether one that is written is omnisharded.
    replicated: bool,
}

impl Tables<'_> {
    /// The tables a statement names, anywhere in it.
    fn of<'s>(statement: &Statement, schema: &'s Schema) -> Tables<'s> {
        let mut tables = Tables {
            schema,
            table_schema: String::new(),
            written: false,
            sharded: 0,
            unsure: false,
            replicated: false,
        };
        sql::walk(statement, &mut tables);
        tables
    }
}

impl sql::Visitor for Tables<'_> {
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
            // A table's schema comes before its name, even when empty.
            ("RangeVar", "schemaname") => self.table_schema = value.to_owned(),
            ("RangeVar", "relname") => {
                match self.schema.is_sharded(&self.table_schema, value) {
                    Some(sharded) => self.sharded += usize::from(sharded),
                    None => self.unsure = true,
                }
                let omnisharded = self.schema.is_omnisharded(&self.table_schema, value);
                self.replicated |= self.written && omnisharded;
            }
            _ => (),
        }
    }
}

/// How the shards' replies merge as they are, to a SELECT whose FROM is
/// each shard's share of it (`joins::colocated`): one sharded table, or
/// several joined on the sharding key. `None` if they don't.
///
/// They do when every shard's rows are right whatever the other shards hold:
/// the SELECT filters the rows of its FROM, may stop at a LIMIT, and does
/// nothing else.
fn merge(select: &ast::SelectStmt) -> Option<Plan> {
    // What sorts, groups or skips rows doesn't on those of every shard.
    let whole = select.group_clause.is_empty()
        && select.sort_clause.is_empty()
        && select.limit_offset.is_none();
    if !plain(select) || !whole {
        return None;
    }

    let limit = rows(&select.limit_count, u64::MAX)?;
    let aggregates: Option<Vec<Aggregate>> = select.target_list.iter().map(aggregate).collect();
    match aggregates {
        Some(aggregates) if !aggregates.is_empty() && limit == u64::MAX => {
            Some(Plan::Combine(aggregates))
        }
        _ if calls(&select.target_list) => None,
        _ => Some(Plan::Append { limit }),
    }
}

/// Whether a SELECT is no more than its columns, its FROM and WHERE, a
/// GROUP BY, an ORDER BY, an OFFSET and a LIMIT. One with anything else
/// (DISTINCT, HAVING, UNION, WITH) isn't equal to itself with only those.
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
        // LIMIT ALL, which is LIMIT NULL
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
    match name {
        "count" => Some(Aggregate::Count),
        "sum" => Some(Aggregate::Sum),
        "min" => Some(Aggregate::Min),
        "max" => Some(Aggregate::Max),
        _ => None,
    }
}

/// Whether targets call anything. A call may be an aggregate, even one the
/// database's owner made, and the rows of an aggregate don't append.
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
        let columns = [("public.orders.id", 20), ("public.orders.country", 23)];
        Schema {
            sharded: tables
                .map(|(table, sharded)| (table.to_string(), sharded))
                .into(),
            types: columns.map(|(column, of)| (column.to_string(), of)).into(),
        }
    }

    fn plan_of(sql: &str) -> Result<Option<Plan>, &'static str> {
        let statements = sql::parse(sql).unwrap();
        plan(&statements[0], &schema(), "customer_id")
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
            assert_eq!(plan_of(sql), Ok(Some(Plan::Append { limit })), "{sql}");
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
            assert_eq!(plan_of(sql), Ok(Some(Plan::Append { limit })), "{sql}");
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
    fn what_needs_all_rows_together_goes_to_datafusion() {
        for sql in [
            "SELECT * FROM orders ORDER BY id + 1",
            "SELECT country, avg(total) FROM orders GROUP BY country",
            "SELECT count(*) FROM orders HAVING count(*) > 5",
            "SELECT DISTINCT country FROM orders",
            "SELECT * FROM orders LIMIT 10 OFFSET 5",
            "SELECT * FROM orders OFFSET 5",
            "SELECT * FROM orders LIMIT $1",
            "SELECT * FROM orders LIMIT 5 + 5",
            "SELECT * FROM orders LIMIT 5000000000",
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
            "SELECT count(*), id FROM orders",
            "SELECT count(*) FROM orders LIMIT 1",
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
    fn rows_the_shards_sort_or_group_merge() {
        for sql in [
            "SELECT * FROM orders ORDER BY id",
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
}
