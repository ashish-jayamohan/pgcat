//! Statements that no one shard can answer. Every shard runs such a
//! SELECT, or each shard its rows of an INSERT or of a COPY, and pgcat
//! merges their replies into one.
//!
//! `plan` says how, for a statement the query router found no shard for,
//! and a `Gather` does the merging. A reply the shards' don't add up to is
//! `Local`'s, with the `datafusion` feature.

mod copy;
mod gather;
#[cfg(feature = "datafusion")]
mod local;

/// Without DataFusion, pgcat answers no statement itself.
#[cfg(not(feature = "datafusion"))]
mod local {
    use std::sync::Arc;

    use bytes::BytesMut;

    use crate::schema::Schema;

    pub enum Local {}

    impl Local {
        pub fn new(_: &str, _: Arc<Schema>, _: usize, _: usize) -> Option<Local> {
            None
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

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::query_router::writes;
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

    /// The shards' replies don't add up to the answer. It takes the rows of
    /// all shards together, as a join, a GROUP BY or an ORDER BY does:
    /// DataFusion reads them and runs the statement.
    DataFusion,

    /// Each shard is sent this INSERT with the rows of its sharding keys
    /// (`QueryRouter::split`). The reply is the shards' rows, if it returns
    /// any, and how many rows they inserted together.
    Insert(Arc<ast::InsertStmt>),

    /// Every shard runs this COPY, and is sent the rows of its sharding
    /// keys in the client's data (`QueryRouter::copy_rows`). The reply says
    /// how many rows they copied together.
    Copy(Arc<ast::CopyStmt>),
}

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
pub fn plan(statement: &Statement, schema: &Schema) -> Result<Option<Plan>, &'static str> {
    let mut tables = Tables {
        schema,
        table_schema: String::new(),
        sharded: 0,
        unsure: false,
    };
    sql::walk(statement, &mut tables);

    match statement {
        _ if tables.unsure => {
            Err("a table is sharded in one schema and not in another: name its schema")
        }
        _ if tables.sharded == 0 => Ok(None),
        Statement::SelectStmt(select) if !writes(select) => {
            // Two sharded tables are a join, or a subquery that would see
            // one shard's rows only.
            let merged = if tables.sharded == 1 {
                merge(select, schema)
            } else {
                None
            };
            Ok(Some(merged.unwrap_or(Plan::DataFusion)))
        }
        // Its rows are the sharded table's, and it reads no other.
        Statement::InsertStmt(insert)
            if tables.sharded == 1 && insert.with_clause.is_none() && sharded(insert, schema) =>
        {
            Ok(Some(Plan::Insert(Arc::new((**insert).clone()))))
        }
        Statement::CopyStmt(copy) if tables.sharded == 1 && copy.is_from => {
            Ok(Some(Plan::Copy(Arc::new((**copy).clone()))))
        }
        _ => Err("only a SELECT that writes nothing, an INSERT of rows, or a COPY of rows from the client, can run on several shards"),
    }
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

/// Whether an INSERT's table is sharded.
fn sharded(insert: &ast::InsertStmt, schema: &Schema) -> bool {
    let table = insert.relation.as_ref();
    table.and_then(|table| schema.is_sharded(&table.schemaname, &table.relname)) == Some(true)
}

/// The tables a walk names.
struct Tables<'s> {
    schema: &'s Schema,
    /// The schema of the table being read: empty if the statement gives none.
    table_schema: String,
    /// How many are sharded, a table counting each time it's named.
    sharded: usize,
    /// Whether one may be sharded or not, as `Schema::is_sharded` can't say.
    unsure: bool,
}

impl sql::Visitor for Tables<'_> {
    fn text(&mut self, node: &'static str, field: &'static str, value: &str) {
        match (node, field) {
            // A table's schema comes before its name, even when empty.
            ("RangeVar", "schemaname") => self.table_schema = value.to_owned(),
            ("RangeVar", "relname") => match self.schema.is_sharded(&self.table_schema, value) {
                Some(sharded) => self.sharded += usize::from(sharded),
                None => self.unsure = true,
            },
            _ => (),
        }
    }
}

/// How the shards' replies to a SELECT that names one sharded table merge as
/// they are. `None` if they don't.
///
/// They do when every shard's rows are right whatever the other shards hold:
/// the SELECT filters the rows of the sharded table, may stop at a LIMIT, and
/// does nothing else.
fn merge(select: &ast::SelectStmt, schema: &Schema) -> Option<Plan> {
    // The sharded table is the FROM, not a table of a subquery.
    let [ast::Node {
        node: Some(Statement::RangeVar(table)),
    }] = select.from_clause.as_slice()
    else {
        return None;
    };
    if schema.is_sharded(&table.schemaname, &table.relname) != Some(true) {
        return None;
    }

    // A SELECT with anything more (GROUP BY, ORDER BY, OFFSET, UNION, WITH)
    // isn't equal to this one.
    let plain = ast::SelectStmt {
        target_list: select.target_list.clone(),
        from_clause: select.from_clause.clone(),
        where_clause: select.where_clause.clone(),
        limit_count: select.limit_count.clone(),
        limit_option: select.limit_option,
        op: ast::SetOperation::SetopNone.into(),
        ..Default::default()
    };
    if *select != plain {
        return None;
    }

    let limit = limit(select)?;
    let aggregates: Option<Vec<Aggregate>> = select.target_list.iter().map(aggregate).collect();
    match aggregates {
        Some(aggregates) if !aggregates.is_empty() && limit == u64::MAX => {
            Some(Plan::Combine(aggregates))
        }
        _ if calls(&select.target_list) => None,
        _ => Some(Plan::Append { limit }),
    }
}

/// The rows a SELECT's LIMIT allows: `u64::MAX` without one. `None` if the
/// LIMIT isn't a number that says so, like `$1`.
fn limit(select: &ast::SelectStmt) -> Option<u64> {
    use ast::a_const::Val;

    let Some(count) = &select.limit_count else {
        return Some(u64::MAX);
    };
    match &count.node {
        Some(Statement::AConst(ast::AConst {
            val: Some(Val::Ival(count)),
            ..
        })) => count.ival.try_into().ok(),
        // LIMIT ALL, which is LIMIT NULL
        Some(Statement::AConst(ast::AConst { isnull: true, .. })) => Some(u64::MAX),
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

    /// `orders` and `order_items` are sharded and `countries` isn't.
    /// `events` is sharded in one schema and not in the other.
    fn plan_of(sql: &str) -> Result<Option<Plan>, &'static str> {
        let tables = [
            ("public.orders", true),
            ("public.order_items", true),
            ("public.countries", false),
            ("public.events", true),
            ("archive.events", false),
        ];
        let schema = Schema {
            sharded: tables
                .map(|(table, sharded)| (table.to_string(), sharded))
                .into(),
        };
        let statements = sql::parse(sql).unwrap();
        plan(&statements[0], &schema)
    }

    #[test]
    fn statements_without_a_sharded_table_need_one_shard() {
        for sql in [
            "SELECT 1",
            "SET statement_timeout = 0",
            "SELECT * FROM countries ORDER BY name",
            "SELECT * FROM archive.orders",
            "SELECT * FROM archive.events",
            "INSERT INTO countries VALUES (1, 'Peru')",
            "UPDATE countries SET name = 'Peru' WHERE id = 1",
        ] {
            assert_eq!(plan_of(sql), Ok(None), "{sql}");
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
            "SELECT * FROM orders ORDER BY id",
            "SELECT country, count(*) FROM orders GROUP BY country",
            "SELECT count(*) FROM orders HAVING count(*) > 5",
            "SELECT DISTINCT country FROM orders",
            "SELECT * FROM orders LIMIT 10 OFFSET 5",
            "SELECT * FROM orders OFFSET 5",
            "SELECT * FROM orders LIMIT $1",
            "SELECT * FROM orders LIMIT 5 + 5",
            "SELECT * FROM orders LIMIT 5000000000",
            "SELECT id FROM orders UNION SELECT id FROM orders",
            "WITH big AS (SELECT * FROM orders WHERE total > 5) SELECT * FROM big",
            "SELECT * FROM orders JOIN order_items ON order_items.order_id = orders.id",
            "SELECT * FROM orders JOIN countries ON countries.id = orders.country",
            "SELECT * FROM archive.events e JOIN orders ON orders.id = e.order_id",
            "SELECT * FROM orders, countries",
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
        assert_eq!(plan_of("COPY countries FROM STDIN"), Ok(None));
    }

    #[test]
    fn only_a_select_that_writes_nothing_runs_on_every_shard() {
        for sql in [
            "UPDATE orders SET total = 0",
            "DELETE FROM orders",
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
