use bytes::BufMut;

use super::super::gather::tests::{failure, said, shard};
use super::super::{Gather, Plan};
use std::sync::Arc;

use bytes::BytesMut;

use super::super::Count;
use super::*;
use crate::codec::{FLOAT4_OID, FLOAT8_OID, INT4_OID, INT8_OID, NUMERIC_OID, TEXT_OID};
use crate::messages::{BindParams, DataRow, FieldDescription, RowDescription};
use crate::schema::Schema;
use crate::sql::{self, Statement};

const JSONB_OID: i32 = 3802;

/// `orders` and `order_items` are sharded, and `countries` isn't.
fn schema() -> Schema {
    let columns = [
        ("public.orders.id", INT8_OID),
        ("public.orders.customer_id", INT8_OID),
        ("public.orders.total", NUMERIC_OID),
        ("public.orders.note", TEXT_OID),
        ("public.orders.country", INT4_OID),
        ("public.orders.placed", TIMESTAMPTZ_OID),
        ("public.orders.score", FLOAT8_OID),
        ("public.orders.weight", FLOAT4_OID),
        ("public.orders.day", DATE_OID),
        ("public.orders.tags", JSONB_OID),
        ("public.order_items.id", INT8_OID),
        ("public.order_items.customer_id", INT8_OID),
        ("public.order_items.price", NUMERIC_OID),
        ("public.countries.id", INT4_OID),
        ("public.countries.name", TEXT_OID),
    ];
    let tables = [
        ("public.orders", true),
        ("public.order_items", true),
        ("public.countries", false),
    ];
    Schema {
        sharded: tables
            .map(|(table, sharded)| (table.to_string(), sharded))
            .into(),
        types: columns.map(|(column, of)| (column.to_string(), of)).into(),
        ..Default::default()
    }
}

fn plan_of(sql: &str) -> Option<Sorted> {
    let Statement::SelectStmt(select) = &sql::parse(sql).unwrap()[0] else {
        panic!("{sql} is no SELECT");
    };
    plan(select, &schema())
}

/// What each shard runs of a SELECT.
fn shard_runs(sql: &str) -> Option<String> {
    Some(sql::to_sql(&[plan_of(sql)?.statement]).unwrap())
}

/// The reply to shards that run a SELECT, read as the client reads
/// them: more of the one the next row waits for, a message at a time.
fn merged(sql: &str, shards: &[Vec<BytesMut>]) -> Vec<String> {
    merged_in(sql, shards, usize::MAX)
}

/// `merged`, with `memory` bytes to hold rows in.
fn merged_in(sql: &str, shards: &[Vec<BytesMut>], memory: usize) -> Vec<String> {
    merged_with(sql, shards, memory, (&BindParams::default(), &[]))
}

/// `merged_in`, of a Bind of `params`.
fn merged_with(
    sql: &str,
    shards: &[Vec<BytesMut>],
    memory: usize,
    (params, types): (&BindParams, &[i32]),
) -> Vec<String> {
    let plan = Plan::Sorted(Arc::new(plan_of(sql).unwrap()));
    let gather = Gather::new(plan, &[], true).unwrap().holding(memory);
    let mut gather = gather.bound(params, types).unwrap();
    let mut shards: Vec<_> = shards.iter().map(|shard| shard.iter()).collect();
    let mut reply = BytesMut::new();
    while let Some(shard) = gather.waits(shards.len()) {
        reply.put(gather.reply(shards[shard].next().unwrap()).unwrap());
    }
    reply.put(gather.end());
    said(&reply)
}

#[test]
fn each_shard_sorts_its_rows_and_ends_them_with_what_it_sorts_by() {
    for (sql, shard) in [
        (
            "SELECT * FROM orders ORDER BY id",
            "SELECT *, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST",
        ),
        (
            "SELECT note FROM orders o WHERE total > 5 ORDER BY o.total DESC, score NULLS FIRST",
            "SELECT note, o.total, pg_catalog.encode(pg_catalog.float8send(o.score), 'hex') \
             FROM orders o WHERE total > 5 \
             ORDER BY o.total DESC NULLS FIRST, o.score ASC NULLS FIRST",
        ),
        // The shards' text is in the order of its bytes, and their
        // times, like their floats, are the hex of their bytes.
        (
            "SELECT id FROM public.orders ORDER BY public.orders.note, placed DESC NULLS LAST",
            "SELECT id, orders.note, \
             pg_catalog.encode(pg_catalog.timestamptz_send(orders.placed), 'hex') \
             FROM public.orders \
             ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST, orders.placed DESC NULLS LAST",
        ),
        (
            "SELECT o.id, i.price FROM orders o JOIN order_items i USING (customer_id) \
             ORDER BY price, o.id",
            "SELECT o.id, i.price, i.price, o.id \
             FROM orders o JOIN order_items i USING (customer_id) \
             ORDER BY i.price ASC NULLS LAST, o.id ASC NULLS LAST",
        ),
        (
            "SELECT id FROM orders \"O\"\"x\" ORDER BY \"O\"\"x\".id",
            "SELECT id, \"O\"\"x\".id FROM orders \"O\"\"x\" ORDER BY \"O\"\"x\".id ASC NULLS LAST",
        ),
    ] {
        assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
    }
}

#[test]
fn a_name_is_a_column_of_the_select_before_a_tables() {
    for (sql, by) in [
        ("SELECT id AS total FROM orders ORDER BY total", "orders.id"),
        ("SELECT o.id FROM orders o ORDER BY id", "o.id"),
        ("SELECT total, id FROM orders ORDER BY 2", "orders.id"),
        ("SELECT id, id AS id FROM orders ORDER BY id", "orders.id"),
        (
            "SELECT total + 1, note FROM orders ORDER BY id",
            "orders.id",
        ),
        ("SELECT * FROM orders ORDER BY id", "orders.id"),
        (
            "SELECT id AS total FROM orders ORDER BY orders.total",
            "orders.total",
        ),
        // Not in a GROUP BY.
        (
            "SELECT id AS country FROM orders GROUP BY country, id",
            "orders.country",
        ),
        // Unaliased cast in SELECT: ORDER BY bare name resolves to the cast output column.
        (
            "SELECT id, total::text FROM orders ORDER BY total ASC, id ASC",
            "orders.total::text COLLATE \"C\"",
        ),
        // Alias shadowing a table column: ORDER BY sorts by the alias, not the table column.
        (
            "SELECT id, total AS country FROM orders ORDER BY country ASC, id ASC",
            "orders.total",
        ),
        // GROUP BY output alias that is not a table column falls back to the SELECT target.
        (
            "SELECT country AS grp, count(*) FROM orders GROUP BY grp ORDER BY grp",
            "orders.country",
        ),
    ] {
        let shard = shard_runs(sql).unwrap();
        let (_, sorted_by) = shard.split_once(" ORDER BY ").unwrap();
        assert!(
            sorted_by.starts_with(&format!("{by} ASC")),
            "{sql}: {shard}"
        );
    }
}

#[test]
fn each_shard_stops_at_the_rows_the_client_may_get_of_it() {
    let sorted = plan_of("SELECT id FROM orders ORDER BY id LIMIT 10 OFFSET 5").unwrap();
    assert_eq!(
        (sorted.limit, sorted.offset),
        (Count::Rows(10), Count::Rows(5))
    );
    assert_eq!(
        sql::to_sql(&[sorted.statement]).unwrap(),
        "SELECT id, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST LIMIT 15"
    );

    let sorted = plan_of("SELECT id FROM orders ORDER BY id OFFSET 5").unwrap();
    assert_eq!(
        (sorted.limit, sorted.offset),
        (Count::Rows(u64::MAX), Count::Rows(5))
    );
    assert_eq!(
        sql::to_sql(&[sorted.statement]).unwrap(),
        "SELECT id, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST"
    );
}

#[test]
fn each_shard_groups_its_rows_and_sorts_its_groups() {
    for (sql, shard) in [
        (
            "SELECT country, count(*), sum(total) FROM orders GROUP BY country",
            "SELECT country, count(*), sum(total), orders.country FROM orders \
             GROUP BY country ORDER BY orders.country ASC NULLS LAST",
        ),
        // The groups are in the order of all they are grouped by.
        (
            "SELECT country, note, max(score) FROM orders GROUP BY note, 1 \
             ORDER BY note DESC LIMIT 3",
            "SELECT country, note, max(score), orders.note, orders.country FROM orders \
             GROUP BY note, 1 \
             ORDER BY orders.note COLLATE \"C\" DESC NULLS FIRST, orders.country ASC NULLS LAST \
             LIMIT 3",
        ),
        (
            "SELECT min(o.id), country + 1 FROM orders o GROUP BY o.country",
            "SELECT min(o.id), country + 1, o.country FROM orders o \
             GROUP BY o.country ORDER BY o.country ASC NULLS LAST",
        ),
    ] {
        assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
    }
}

#[test]
fn what_the_shards_cannot_sort_for_pgcat_does_not_merge() {
    for sql in [
        "SELECT * FROM orders",
        // What it sorts by is not an expression pgcat can merge.
        "SELECT * FROM orders ORDER BY random()",
        "SELECT * FROM orders ORDER BY 1",
        "SELECT id, * FROM orders ORDER BY 2",
        "SELECT id FROM orders ORDER BY 2",
        "SELECT id FROM orders ORDER BY $1",
        // Nor one of a type pgcat knows the order of.
        "SELECT * FROM orders ORDER BY tags",
        "SELECT * FROM orders ORDER BY missing",
        "SELECT * FROM orders ORDER BY id USING >",
        // A column of the SELECT that may have the name.
        "SELECT id AS total, total FROM orders ORDER BY total",
        "SELECT id::numeric(10, 2) FROM orders ORDER BY id",
        "SELECT o.*, i.id FROM orders o JOIN order_items i USING (customer_id) ORDER BY id",
        // A column that two tables have, or none that pgcat knows.
        "SELECT * FROM orders JOIN order_items USING (customer_id) ORDER BY id",
        "SELECT * FROM orders o ORDER BY orders.id",
        "SELECT * FROM orders o (a, b) ORDER BY a",
        "SELECT * FROM orders JOIN sessions USING (customer_id) ORDER BY total",
        "SELECT * FROM (orders JOIN order_items USING (customer_id)) j ORDER BY j.total",
        "SELECT * FROM (SELECT * FROM orders) o ORDER BY id",
        // More than the rows in order.
        "SELECT DISTINCT ON (id) * FROM orders ORDER BY id",
        "SELECT id FROM orders ORDER BY id FETCH FIRST 2 ROWS WITH TIES",
        "SELECT id FROM orders ORDER BY id OFFSET 1 + 1",
        "SELECT id FROM orders ORDER BY id FOR UPDATE",
        "SELECT id FROM orders UNION SELECT id FROM orders ORDER BY id",
        "SELECT lower(note) FROM orders ORDER BY id",
        "SELECT id, row_number() OVER () FROM orders ORDER BY id",
        // Groups that don't follow each other, or don't combine.
        "SELECT country, count(*) FROM orders GROUP BY country ORDER BY id",
        // Postgres has no comparison of a number and text.
        "SELECT country FROM orders GROUP BY country HAVING max(id) > $1::text",
        "SELECT count(*) FROM orders GROUP BY country + 1",
        "SELECT count(*) FROM orders GROUP BY tags",
        "SELECT count(*) FROM orders GROUP BY ROLLUP (country)",
        // A count(DISTINCT x) without a GROUP BY, of two x's, or of an expression.
        "SELECT count(DISTINCT note) FROM orders",
        "SELECT country, count(DISTINCT note), count(DISTINCT id) FROM orders GROUP BY country",
        "SELECT country, count(DISTINCT id + 1) FROM orders GROUP BY country",
        "SELECT country, count(*) + 1 FROM orders GROUP BY country",
        "SELECT country, sum(total + 1) FROM orders GROUP BY country",
        "SELECT country, lower(note) FROM orders GROUP BY country, note",
        "SELECT * FROM orders GROUP BY id",
    ] {
        assert_eq!(shard_runs(sql), None, "{sql}");
    }
}

#[test]
fn a_count_distinct_groups_by_its_column_too() {
    for (sql, shard) in [
        ("SELECT country, count(DISTINCT note) FROM orders GROUP BY country",
         "SELECT country, count(DISTINCT note), orders.country, orders.note COLLATE \"C\" FROM orders \
          GROUP BY country, orders.note COLLATE \"C\" \
          ORDER BY orders.country ASC NULLS LAST, orders.note COLLATE \"C\" ASC NULLS LAST"),
        ("SELECT country, count(DISTINCT note), avg(total) FROM orders GROUP BY country",
         "SELECT country, count(DISTINCT note), pg_catalog.sum(total) AS avg, pg_catalog.count(total), \
          orders.country, orders.note COLLATE \"C\" FROM orders \
          GROUP BY country, orders.note COLLATE \"C\" \
          ORDER BY orders.country ASC NULLS LAST, orders.note COLLATE \"C\" ASC NULLS LAST"),
        ("SELECT country, count(DISTINCT id) FROM orders GROUP BY country",
         "SELECT country, count(DISTINCT id), orders.country, orders.id FROM orders \
          GROUP BY country, orders.id ORDER BY orders.country ASC NULLS LAST, orders.id ASC NULLS LAST"),
    ] {
        assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
    }
}

#[test]
fn the_shards_rows_merge_in_their_order() {
    let sql = "SELECT note FROM orders ORDER BY id";
    let types = [TEXT_OID, INT8_OID];
    let shards = [
        shard(&types, &["b,2", "c,9", "e,10"]),
        shard(&types, &[]),
        shard(&types, &["a,-1", "d,9"]),
    ];
    let rows = ["T ", "D a", "D b", "D c", "D d", "D e", "C SELECT 5"];
    assert_eq!(merged(sql, &shards), rows);
}

#[test]
fn rows_merge_by_every_column_they_are_sorted_by() {
    let sql = "SELECT id FROM orders ORDER BY total DESC, note NULLS FIRST";
    let types = [INT8_OID, NUMERIC_OID, TEXT_OID];
    let shards = [
        shard(
            &types,
            &["1,NULL,x", "2,10.50,NULL", "3,10.5,b", "4,-0.5,a"],
        ),
        shard(
            &types,
            &["5,NaN,a", "6,10.5,B", "7,9,a", "8,-0.50,a", "9,-2,a"],
        ),
    ];
    let rows = [1, 5, 2, 6, 3, 7, 4, 8, 9].map(|id| format!("D {id}"));
    assert_eq!(merged(sql, &shards)[1..=9], rows);
}

#[test]
fn floats_and_times_merge_by_their_bytes() {
    // What a shard sends of a value it sorts by: the hex of its bytes.
    let float = |id: i64, score: f64| format!("{id},{:016x}", score.to_bits());
    let time = |id: i64, micros: i64| format!("{id},{micros:016x}");
    let day = |id: i64, days: i32| format!("{id},{days:08x}");
    let sent = |types: &[i32], rows: &[String]| {
        let rows: Vec<_> = rows.iter().map(String::as_str).collect();
        shard(types, &rows)
    };
    let ids = [INT8_OID, TEXT_OID];

    let sql = "SELECT id FROM orders ORDER BY score";
    let shards = [
        sent(
            &ids,
            &[
                float(1, f64::NEG_INFINITY),
                float(2, 9.0),
                float(3, 1e20),
                float(4, f64::NAN),
                "5,NULL".into(),
            ],
        ),
        sent(
            &ids,
            &[
                float(6, -1.5),
                float(7, 10.0),
                float(8, f64::INFINITY),
                float(9, f64::NAN),
            ],
        ),
    ];
    let rows = [1, 6, 2, 7, 3, 8, 4, 9, 5].map(|id| format!("D {id}"));
    assert_eq!(merged(sql, &shards)[1..=9], rows);

    // Microseconds since 2000, the last of which is infinity.
    let sql = "SELECT id FROM orders ORDER BY placed DESC";
    let shards = [
        sent(&ids, &[time(1, i64::MAX), time(2, 800_000_000_500_000)]),
        sent(
            &ids,
            &["3,NULL".into(), time(4, 800_000_000_500_001), time(5, -5)],
        ),
    ];
    let rows = [3, 1, 4, 2, 5].map(|id| format!("D {id}"));
    assert_eq!(merged(sql, &shards)[1..=5], rows);

    // Days since 2000.
    let sql = "SELECT id FROM orders ORDER BY day";
    let shards = [
        sent(&ids, &[day(1, -366), day(2, 1)]),
        sent(&ids, &[day(3, -1), day(4, 0), day(5, i32::MAX)]),
    ];
    let rows = [1, 3, 4, 2, 5].map(|id| format!("D {id}"));
    assert_eq!(merged(sql, &shards)[1..=5], rows);

    // Floats that a session may write the same are two groups, and
    // zero is one, whatever its sign.
    let sql = "SELECT score, count(*) FROM orders GROUP BY score";
    let types = [FLOAT8_OID, INT8_OID, TEXT_OID];
    let group = |score: f64, said: &str| format!("{said},1,{:016x}", score.to_bits());
    let shards = [
        sent(&types, &[group(-0.0, "-0"), group(0.3, "0.3")]),
        sent(&types, &[group(0.0, "0"), group(0.1 + 0.2, "0.3")]),
    ];
    let groups = ["D -0,2", "D 0.3,1", "D 0.3,1"];
    assert_eq!(merged(sql, &shards)[1..=3], groups);

    // What isn't the hex of a value's bytes doesn't merge.
    let sql = "SELECT id FROM orders ORDER BY score";
    let shards = [1, 2].map(|id| sent(&ids, &[format!("{id},1.5")]));
    assert_eq!(merged(sql, &shards), ["T ", "E 08P01"]);
}

#[test]
fn rows_skip_the_offset_and_stop_at_the_limit() {
    let sql = "SELECT id FROM orders ORDER BY id LIMIT 3 OFFSET 2";
    let types = [INT8_OID, INT8_OID];
    let shards = [
        shard(&types, &["1,1", "4,4", "5,5", "8,8", "9,9"]),
        shard(&types, &["2,2", "3,3", "6,6", "7,7", "10,10"]),
    ];
    assert_eq!(
        merged(sql, &shards),
        ["T ", "D 3", "D 4", "D 5", "C SELECT 3"]
    );
}

#[test]
fn the_rows_of_a_group_become_one() {
    let sql = "SELECT country, count(*), sum(total), min(score), max(score), country + 1 \
               FROM orders GROUP BY country ORDER BY country DESC";
    let types = [
        INT4_OID,
        INT8_OID,
        NUMERIC_OID,
        FLOAT8_OID,
        FLOAT8_OID,
        INT4_OID,
        INT4_OID,
    ];
    let shards = [
        shard(
            &types,
            &[
                "NULL,1,5,1,1,NULL,NULL",
                "7,2,1.5,-1,4,8,7",
                "3,1,NULL,NULL,NULL,4,3",
            ],
        ),
        shard(&types, &["7,3,0.25,0,9,8,7", "5,1,2,2,2,6,5"]),
        shard(
            &types,
            &[
                "NULL,2,1,0.5,3,NULL,NULL",
                "7,1,1,-2,2,8,7",
                "3,4,9,6,7,4,3",
            ],
        ),
    ];
    let groups = [
        "T ",
        "D NULL,3,6,0.5,3,NULL",
        "D 7,6,2.75,-2,9,8",
        "D 5,1,2,2,2,6",
        "D 3,5,9,6,7,4",
        "C SELECT 4",
    ];
    assert_eq!(merged(sql, &shards), groups);
}

#[test]
fn a_count_distinct_counts_each_value_of_a_group_once() {
    let sql = "SELECT country, count(DISTINCT note), count(DISTINCT note) FILTER (WHERE id > 5), \
               count(*) FROM orders GROUP BY country";
    let types = [INT4_OID, INT8_OID, INT8_OID, INT8_OID, INT4_OID, TEXT_OID];
    // Each shard's groups of (country, note), with a 0 for a NULL note
    // and for a note the FILTER leaves out.
    let shards = [
        shard(
            &types,
            &[
                "1,1,1,2,1,a",
                "1,1,0,1,1,b",
                "1,0,0,3,1,NULL",
                "2,1,0,1,2,a",
            ],
        ),
        shard(&types, &["1,1,0,4,1,a", "1,1,1,1,1,c", "3,0,0,2,3,NULL"]),
    ];
    let groups = ["T ", "D 1,3,2,11", "D 2,1,0,1", "D 3,0,0,2", "C SELECT 3"];
    assert_eq!(merged(sql, &shards), groups);
}

#[test]
fn a_limit_and_an_offset_that_are_parameters_are_the_binds() {
    let sql = "SELECT id FROM orders ORDER BY id LIMIT $1 OFFSET $2";
    let types = [INT8_OID, INT8_OID];
    let shards = [
        shard(&types, &["1,1", "4,4", "5,5", "8,8", "9,9"]),
        shard(&types, &["2,2", "3,3", "6,6", "7,7", "10,10"]),
    ];
    let text = |value: &str| (0, Some(value.as_bytes().to_vec()));
    let binary = |value: &[u8]| (1, Some(value.to_vec()));
    for (bound, rows) in [
        ([text("3"), text("2")], &[3, 4, 5][..]),
        (
            [binary(&3i64.to_be_bytes()), binary(&2i32.to_be_bytes())],
            &[3, 4, 5],
        ),
        // NULL is no LIMIT, or no OFFSET.
        ([binary(&3i64.to_be_bytes()), (0, None)], &[1, 2, 3]),
        ([(0, None), text("8")], &[9, 10]),
        ([text("0"), text("1")], &[]),
    ] {
        let mut params = BindParams::default();
        for (format, value) in bound {
            params.push(format, value);
        }
        let mut reply = vec!["T ".to_string()];
        reply.extend(rows.iter().map(|id| format!("D {id}")));
        reply.push(format!("C SELECT {}", rows.len()));
        // As a Parse declares them.
        let bind = (&params, &[INT8_OID, INT4_OID][..]);
        assert_eq!(
            merged_with(sql, &shards, usize::MAX, bind),
            reply,
            "{params:?}"
        );
    }
}

#[test]
fn each_shard_fails_a_negative_limit_or_offset_as_postgres_does() {
    let sorted = "SELECT id, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST";
    let offset = "OFFSET CASE WHEN $2::int8 >= 0 THEN 0 ELSE $2::int8 END";
    for (sql, shard) in [
        (
            "SELECT id FROM orders ORDER BY id LIMIT $1 OFFSET $2",
            format!(
                "{sorted} LIMIT CASE WHEN $1::int8 >= 0 THEN $1::int8 + \
                 LEAST($2::int8, 9223372036854775807 - $1::int8) ELSE $1::int8 END {offset}"
            ),
        ),
        (
            "SELECT id FROM orders ORDER BY id LIMIT -1",
            format!("{sorted} LIMIT -1"),
        ),
        (
            "SELECT id FROM orders ORDER BY id OFFSET $2",
            format!("{sorted} {offset}"),
        ),
        (
            "SELECT id FROM orders ORDER BY id LIMIT 3 OFFSET $2",
            format!(
                "{sorted} LIMIT CASE WHEN 3 >= 0 THEN 3 + \
                 LEAST($2::int8, 9223372036854775807 - 3) ELSE 3 END {offset}"
            ),
        ),
        // Each shard sends all its groups until pgcat has them all.
        (
            "SELECT country, count(*) FROM orders GROUP BY country \
             ORDER BY count(*) DESC LIMIT $1",
            "SELECT country, count(*), count(*), orders.country FROM orders GROUP BY country \
             ORDER BY orders.country ASC NULLS LAST \
             LIMIT CASE WHEN $1::int8 >= 0 THEN NULL ELSE $1::int8 END"
                .to_string(),
        ),
    ] {
        assert_eq!(shard_runs(sql), Some(shard), "{sql}");
    }
    // Until the Bind says it, the OFFSET may be any.
    let fetch = |sql| plan_of(sql).unwrap().fetch(5);
    assert_eq!(
        fetch("SELECT id FROM orders ORDER BY id LIMIT $1 OFFSET 2"),
        7
    );
    assert_eq!(
        fetch("SELECT id FROM orders ORDER BY id LIMIT 9 OFFSET $1"),
        0
    );
}

#[test]
fn groups_skip_the_offset_and_stop_at_the_limit() {
    let sql = "SELECT note, count(*) FROM orders GROUP BY note, country \
               ORDER BY note LIMIT 2 OFFSET 1";
    let types = [TEXT_OID, INT8_OID, TEXT_OID, INT4_OID];
    let shards = [
        shard(&types, &["a,1,a,1", "a,1,a,2", "b,1,b,1"]),
        shard(&types, &["a,2,a,2", "b,5,b,1", "c,1,c,1"]),
    ];
    assert_eq!(merged(sql, &shards), ["T ", "D a,3", "D b,6", "C SELECT 2"]);
}

#[test]
fn binary_values_merge() {
    let sql = "SELECT count(*) FROM orders GROUP BY id";
    let field = |format| FieldDescription {
        name: "column".into(),
        table_oid: 0,
        column_id: 0,
        type_oid: INT8_OID,
        type_size: 8,
        type_modifier: -1,
        format,
    };
    let shard = |ids: &[i64]| {
        let mut reply = shard(&[], &[]);
        reply[0] = BytesMut::from(&RowDescription {
            fields: vec![field(1), field(1)],
        });
        let binary = |id: &i64| Some(id.to_be_bytes().to_vec().into());
        let rows = ids.iter().map(|id| DataRow {
            values: vec![binary(&2), binary(id)],
        });
        reply.splice(1..1, rows.map(|row| BytesMut::from(&row)));
        reply
    };
    let shards = [shard(&[-300, 2, 256]), shard(&[-2, 2, 255])];

    let plan = Plan::Sorted(Arc::new(plan_of(sql).unwrap()));
    let mut gather = Gather::new(plan, &[1], true).unwrap();
    let mut shards: Vec<_> = shards.iter().map(|shard| shard.iter()).collect();
    let mut counts = vec![];
    while let Some(shard) = gather.waits(shards.len()) {
        let reply = gather.reply(shards[shard].next().unwrap()).unwrap();
        for message in crate::messages::split_messages(&reply).unwrap() {
            if let Ok(row) = DataRow::try_from(&message[..]) {
                counts.push(row.values[0].as_deref().map(<[u8]>::to_vec));
            }
        }
    }
    let count = |count: i64| Some(count.to_be_bytes().to_vec());
    assert_eq!(counts, [2, 2, 4, 2, 2].map(count));
}

#[test]
fn a_shards_error_ends_the_merge() {
    let sql = "SELECT id FROM orders ORDER BY id";
    let types = [INT8_OID, INT8_OID];
    let shards = [
        shard(&types, &["1,1", "3,3"]),
        failure("57014"),
        shard(&types, &["2,2"]),
    ];
    assert_eq!(merged(sql, &shards), ["T ", "E 57014"]);
}

#[test]
fn columns_of_other_types_than_the_schema_said_do_not_merge() {
    let sql = "SELECT id FROM orders ORDER BY id";
    let shards = [shard(&[INT8_OID, TEXT_OID], &["1,1"])];
    assert_eq!(merged(sql, &shards), ["E 0A000"]);

    let sql = "SELECT max(total) FROM orders GROUP BY id";
    let shards = [shard(&[TEXT_OID, INT8_OID], &["1,1"])];
    assert_eq!(merged(sql, &shards), ["E 0A000"]);

    // A row that isn't of the columns described.
    let sql = "SELECT id FROM orders ORDER BY id";
    let mut reply = shard(&[INT8_OID, INT8_OID], &[]);
    reply.insert(1, shard(&[INT8_OID], &["1"]).remove(1));
    assert_eq!(merged(sql, &[reply]), ["T ", "E 08P01"]);
}

#[test]
fn numbers_of_any_length_merge() {
    let sql = "SELECT id FROM orders ORDER BY total";
    let types = [INT8_OID, NUMERIC_OID];
    let long = "1".to_string() + &"0".repeat(40);
    let (most, least) = (format!("5,{long}"), format!("1,-{long}"));
    let shards = [
        shard(
            &types,
            &[&least, "2,-0.5", "3,0.0000000001", "4,1.5", &most],
        ),
        shard(&types, &["6,-2", "7,0", "8,1.50", "9,5", "10,12"]),
    ];
    let rows = [1, 6, 2, 7, 3, 4, 8, 9, 10, 5].map(|id| format!("D {id}"));
    assert_eq!(merged(sql, &shards)[1..=10], rows);

    let sql = "SELECT id FROM orders ORDER BY total DESC";
    let shards = [
        shard(&types, &["1,NaN", "2,Infinity", "3,00.10"]),
        shard(&types, &["4,NaN", "5,0.1", "6,-0.0", "7,-Infinity"]),
    ];
    let rows = [1, 4, 2, 3, 5, 6, 7].map(|id| format!("D {id}"));
    assert_eq!(merged(sql, &shards)[1..=7], rows);
}

#[test]
fn a_shard_sends_the_rows_the_client_fetches_and_those_it_skips() {
    let fetch = |sql: &str, rows: i32| plan_of(sql).unwrap().fetch(rows);
    assert_eq!(fetch("SELECT id FROM orders ORDER BY id", 5), 5);
    assert_eq!(fetch("SELECT id FROM orders ORDER BY id OFFSET 3", 5), 8);
    // All of them, when the client fetches all, or more than a shard
    // counts to.
    assert_eq!(fetch("SELECT id FROM orders ORDER BY id OFFSET 3", 0), 0);
    assert_eq!(fetch("SELECT id FROM orders ORDER BY id OFFSET 3", -1), 0);
    assert_eq!(
        fetch("SELECT id FROM orders ORDER BY id OFFSET 3", i32::MAX),
        0
    );
}

#[test]
fn order_by_collate_c_and_posix_merge() {
    for (sql, shard) in [
        (
            "SELECT id FROM orders ORDER BY note COLLATE \"C\"",
            "SELECT id, orders.note FROM orders ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST",
        ),
        (
            "SELECT id FROM orders ORDER BY note COLLATE \"POSIX\" DESC NULLS LAST",
            "SELECT id, orders.note FROM orders ORDER BY orders.note COLLATE \"C\" DESC NULLS LAST",
        ),
        (
            "SELECT id FROM orders ORDER BY note COLLATE pg_catalog.\"C\"",
            "SELECT id, orders.note FROM orders ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST",
        ),
        (
            "SELECT note COLLATE \"C\" AS n FROM orders ORDER BY n",
            "SELECT note COLLATE \"C\" AS n, orders.note FROM orders ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST",
        ),
        (
            "SELECT note COLLATE \"C\" FROM orders ORDER BY 1",
            "SELECT note COLLATE \"C\", orders.note FROM orders ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST",
        ),
        (
            "SELECT note, count(*) FROM orders GROUP BY note ORDER BY note COLLATE \"C\" DESC",
            "SELECT note, count(*), orders.note FROM orders GROUP BY note ORDER BY orders.note COLLATE \"C\" DESC NULLS FIRST",
        ),
    ] {
        assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
    }

    // Other collations, or COLLATE on a non-text column, don't merge.
    for sql in [
        "SELECT id FROM orders ORDER BY note COLLATE \"default\"",
        "SELECT id FROM orders ORDER BY note COLLATE \"en_US.utf8\"",
        "SELECT id FROM orders ORDER BY id COLLATE \"C\"",
        "SELECT note COLLATE \"en_US.utf8\" AS n FROM orders ORDER BY n",
    ] {
        assert_eq!(shard_runs(sql), None, "{sql}");
    }
}

#[test]
fn plan_whole_merges_aggregates_and_expressions() {
    let plan_sql = |sql: &str| {
        let Statement::SelectStmt(select) = &sql::parse(sql).unwrap()[0] else {
            panic!("{sql}");
        };
        plan_whole(select, &schema())
    };

    // Aggregate + arithmetic expression ORDER BY with LIMIT + OFFSET.
    let sql = "SELECT id, count(*) AS n, avg(total) AS a FROM orders GROUP BY id ORDER BY count(*) + 1 DESC, id ASC LIMIT 2 OFFSET 1";
    let plan = plan_sql(sql).expect("plan_whole");
    assert_eq!(plan.keys.len(), 2);
    assert_eq!(plan.keys[0].type_oid, 0); // dynamic integer/numeric expression
    assert_eq!(plan.keys[1].type_oid, INT8_OID);

    // Merge with dynamic type_oid == 0 (INT8 from shard RowDescription).
    let types = [INT8_OID, INT8_OID, NUMERIC_OID, INT8_OID, INT8_OID];
    let shards = [
        shard(&types, &["10,5,2.5,6,10", "30,1,1.0,2,30"]),
        shard(&types, &["20,4,3.0,5,20", "40,1,9.0,2,40"]),
    ];
    let mut gather = Gather::new(Plan::Sorted(Arc::new(plan)), &[], true).unwrap();
    let mut iters: Vec<_> = shards.iter().map(|s| s.iter()).collect();
    let mut reply = BytesMut::new();
    while let Some(s) = gather.waits(iters.len()) {
        reply.put(gather.reply(iters[s].next().unwrap()).unwrap());
    }
    reply.put(gather.end());
    // Sorted by (n+1 DESC, id ASC): 10(6), 20(5), 30(2), 40(2); OFFSET 1 LIMIT 2 -> 20, 30.
    assert_eq!(
        said(&reply),
        ["T ", "D 20,4,3.0", "D 30,1,1.0", "C SELECT 2"]
    );
}

#[test]
fn each_shard_sums_and_counts_the_values_of_an_avg() {
    for (sql, shard) in [
        (
            "SELECT country, avg(total) FROM orders GROUP BY country",
            "SELECT country, pg_catalog.sum(total) AS avg, pg_catalog.count(total), \
             orders.country FROM orders GROUP BY country ORDER BY orders.country ASC NULLS LAST",
        ),
        // Without a GROUP BY, all the rows are one group.
        (
            "SELECT avg(score) AS mean, count(*), pg_catalog.avg(id) FILTER (WHERE id > 5) \
             FROM orders",
            "SELECT pg_catalog.sum(score) AS mean, count(*), \
             pg_catalog.sum(id) FILTER (WHERE id > 5) AS avg, pg_catalog.count(score), \
             pg_catalog.count(id) FILTER (WHERE id > 5) FROM orders",
        ),
        (
            "SELECT max(score), 1 FROM orders LIMIT 1",
            "SELECT max(score), 1 FROM orders LIMIT 1",
        ),
        // Postgres adds reals up as float8s for their avg.
        (
            "SELECT avg(weight) FILTER (WHERE id > 5) FROM orders",
            "SELECT pg_catalog.sum(weight::double precision) FILTER (WHERE id > 5) AS avg, \
             pg_catalog.count(weight) FILTER (WHERE id > 5) FROM orders",
        ),
    ] {
        assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
    }

    for sql in [
        "SELECT avg(total + 1) FROM orders",
        "SELECT avg(DISTINCT total) FROM orders",
        "SELECT avg(note) FROM orders",
        "SELECT country, avg(total) OVER () FROM orders GROUP BY country",
        "SELECT lower(note), count(*) FROM orders",
        "SELECT avg(score) + 1 FROM orders",
    ] {
        assert_eq!(shard_runs(sql), None, "{sql}");
    }
}

#[test]
fn each_shard_sends_the_bytes_of_a_min_or_max_of_a_time() {
    // In hex, after the SELECT's own columns and before the keys.
    let sql = "SELECT country, min(day), max(placed) FILTER (WHERE id > 5), min(note) \
               FROM orders GROUP BY country";
    let shard = "SELECT country, min(day), max(placed) FILTER (WHERE id > 5), min(note COLLATE \"C\"), \
                 pg_catalog.encode(pg_catalog.date_send(min(day)), 'hex'), \
                 pg_catalog.encode(pg_catalog.timestamptz_send(max(placed) FILTER (WHERE id > 5)), 'hex'), \
                 orders.country FROM orders GROUP BY country ORDER BY orders.country ASC NULLS LAST";
    assert_eq!(shard_runs(sql).as_deref(), Some(shard));
    // Each shard picks text by its bytes, as pgcat does.
    let sql = "SELECT country, max(note) FROM orders GROUP BY country";
    let shard =
        "SELECT country, max(note COLLATE \"C\"), orders.country FROM orders GROUP BY country \
                 ORDER BY orders.country ASC NULLS LAST";
    assert_eq!(shard_runs(sql).as_deref(), Some(shard));

    // pgcat compares numbers only, once the groups are whole.
    for sql in [
        "SELECT country, max(placed) FROM orders GROUP BY country ORDER BY max(placed)",
        "SELECT country, min(note) FROM orders GROUP BY country ORDER BY 2 DESC",
        "SELECT country FROM orders GROUP BY country HAVING max(placed) > '2026-01-01'",
        "SELECT country FROM orders GROUP BY country HAVING min(note) > 'a'",
        "SELECT country FROM orders GROUP BY country HAVING max(note) > min(note)",
    ] {
        assert_eq!(shard_runs(sql), None, "{sql}");
    }
}

#[test]
fn a_min_or_max_of_a_time_is_the_one_of_the_least_or_greatest_bytes() {
    // Days since 2000: -1, 1, before Christ, and the infinities, whose
    // text sorts otherwise. Text is byte by byte.
    let sql = "SELECT country, min(day), max(day), max(note) FROM orders GROUP BY country";
    let types = [
        INT4_OID, DATE_OID, DATE_OID, TEXT_OID, TEXT_OID, TEXT_OID, INT4_OID,
    ];
    let shards = [
        shard(
            &types,
            &[
                "1,1999-12-31,1999-12-31,Zurich,ffffffff,ffffffff,1",
                "2,NULL,NULL,NULL,NULL,NULL,2",
                "3,-infinity,infinity,a,80000000,7fffffff,3",
            ],
        ),
        shard(
            &types,
            &[
                "1,2000-01-02,2000-01-02,Zürich,00000001,00000001,1",
                "2,0044-03-15 BC,0044-03-15 BC,B,fff49d7b,fff49d7b,2",
                "3,0001-01-01,0001-01-01,b,fff4dbf9,fff4dbf9,3",
            ],
        ),
    ];
    let groups = [
        "T ",
        "D 1,1999-12-31,2000-01-02,Zürich",
        "D 2,0044-03-15 BC,0044-03-15 BC,B",
        "D 3,-infinity,infinity,b",
        "C SELECT 3",
    ];
    assert_eq!(merged(sql, &shards), groups);

    // Without a GROUP BY, all the rows are one group.
    let sql = "SELECT max(placed), count(*) FROM orders";
    let types = [TIMESTAMPTZ_OID, INT8_OID, TEXT_OID];
    let shards = [
        shard(&types, &["2026-11-01 01:30:00-07,2,000302319a915200"]),
        shard(&types, &["2026-11-01 01:10:00-08,1,00030232299e6a00"]),
        shard(&types, &["NULL,0,NULL"]),
    ];
    let rows = ["T ", "D 2026-11-01 01:10:00-08,3", "C SELECT 1"];
    assert_eq!(merged(sql, &shards), rows);
}

#[test]
fn an_avg_is_the_groups_sum_divided_by_its_count() {
    // Postgres's avg of 1.5, 2 and 0 and of 5 and 0, of none, of 4 and 6.
    let sql = "SELECT country, avg(total) FROM orders GROUP BY country";
    let types = [INT4_OID, NUMERIC_OID, INT8_OID, INT4_OID];
    let shards = [
        shard(&types, &["1,3.5,2,1", "2,NULL,0,2", "3,5,1,3"]),
        shard(&types, &["1,0,1,1", "3,0,1,3", "4,10,2,4"]),
    ];
    let groups = [
        "T ",
        "D 1,1.16666666666666666667",
        "D 2,NULL",
        "D 3,2.5000000000000000",
        "D 4,5.0000000000000000",
        "C SELECT 4",
    ];
    assert_eq!(merged(sql, &shards), groups);

    // A float's avg is a float.
    let sql = "SELECT avg(score) FROM orders";
    let types = [FLOAT8_OID, INT8_OID];
    let shards = [shard(&types, &["3.5,2"]), shard(&types, &["0.5,1"])];
    assert_eq!(
        merged(sql, &shards),
        ["T ", "D 1.3333333333333333", "C SELECT 1"]
    );

    // Of no rows, it's NULL.
    let shards = [shard(&types, &["NULL,0"]), shard(&types, &["NULL,0"])];
    assert_eq!(merged(sql, &shards), ["T ", "D NULL", "C SELECT 1"]);
}

#[test]
fn each_shard_sends_what_a_having_or_an_order_by_aggregates_compare() {
    for (sql, shard) in [
        // After the SELECT's own: what pgcat sorts by, then each side
        // of each comparison. No HAVING, and no LIMIT.
        (
            "SELECT country, count(*) FROM orders GROUP BY country \
             HAVING count(*) > 1 ORDER BY count(*) DESC, country LIMIT 2",
            "SELECT country, count(*), count(*), country, count(*), 1, orders.country \
             FROM orders GROUP BY country ORDER BY orders.country ASC NULLS LAST",
        ),
        (
            "SELECT country, count(*) AS n FROM orders GROUP BY country ORDER BY n",
            "SELECT country, count(*) AS n, count(*), orders.country FROM orders \
             GROUP BY country ORDER BY orders.country ASC NULLS LAST",
        ),
        (
            "SELECT country FROM orders GROUP BY country HAVING $1 <= avg(total) AND max(id) <> 3",
            "SELECT country, $1, pg_catalog.sum(total) AS avg, max(id), 3, \
             pg_catalog.count(total), orders.country FROM orders GROUP BY country \
             ORDER BY orders.country ASC NULLS LAST",
        ),
        (
            "SELECT country FROM orders GROUP BY country HAVING max(id) > $1::numeric",
            "SELECT country, max(id), $1::numeric, orders.country FROM orders \
             GROUP BY country ORDER BY orders.country ASC NULLS LAST",
        ),
        (
            "SELECT count(*) FROM orders HAVING count(*) > 5",
            "SELECT count(*), count(*), 5 FROM orders",
        ),
        (
            "SELECT count(*) FROM orders ORDER BY 1",
            "SELECT count(*), count(*) FROM orders",
        ),
        // NOT, OR and IS [NOT] NULL: each value once in the order said.
        (
            "SELECT country, count(*) FROM orders GROUP BY country HAVING NOT count(*) > 1",
            "SELECT country, count(*), count(*), 1, orders.country FROM orders \
             GROUP BY country ORDER BY orders.country ASC NULLS LAST",
        ),
        (
            "SELECT country FROM orders GROUP BY country \
             HAVING max(id) > 1 OR NOT (max(score) IS NOT NULL AND min(note) IS NULL)",
            "SELECT country, max(id), 1, max(score), min(note COLLATE \"C\"), orders.country \
             FROM orders \
             GROUP BY country ORDER BY orders.country ASC NULLS LAST",
        ),
        (
            "SELECT country, count(*) FROM orders GROUP BY country ORDER BY 2",
            "SELECT country, count(*), count(*), orders.country FROM orders \
             GROUP BY country ORDER BY orders.country ASC NULLS LAST",
        ),
    ] {
        assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
    }

    for sql in [
        // Of what isn't an aggregate or a key of the groups.
        "SELECT country, count(*) FROM orders GROUP BY country ORDER BY id",
        "SELECT country, count(*) FROM orders GROUP BY country ORDER BY country + 1",
        "SELECT country, count(*) FROM orders GROUP BY country ORDER BY max(placed)",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) > id",
        // Of no number, or not a comparison, AND, OR, NOT or IS [NOT] NULL.
        "SELECT country, count(*) FROM orders GROUP BY country HAVING 1 < 2",
        "SELECT note, count(*) FROM orders GROUP BY note HAVING note > 'a'",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) > 1 OR true",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING NOT count(*) > id",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING (count(*) > 1) IS TRUE",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING max(id) IS NULL OR id > 1",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING id IS NULL",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING (SELECT 1) IS NULL",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING max(id) + 1 IS NULL",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) + 1 > 1",
        "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) IN (1, 2)",
        // Sorted as the database's collation has it.
        "SELECT note, count(*) FROM orders GROUP BY note ORDER BY count(*), note COLLATE \"de-DE\"",
    ] {
        assert_eq!(shard_runs(sql), None, "{sql}");
    }
}

#[test]
fn pgcat_holds_the_groups_it_sorts_in_its_memory() {
    // Each group's row is 5 values of 1 byte and their 5 lengths: 25
    // bytes. All 4 groups are more than 80.
    let sql = "SELECT country, count(*) FROM orders GROUP BY country \
               ORDER BY count(*) DESC, country";
    let types = [INT4_OID, INT8_OID, INT8_OID, INT4_OID, INT4_OID];
    let rows = ["1,1,1,1,1", "2,3,3,2,2", "3,2,2,3,3", "4,1,1,4,4"];
    let shards = [shard(&types, &rows)];
    assert_eq!(merged_in(sql, &shards, 80), ["T ", "E 54000"]);
    assert_eq!(merged_in(sql, &shards, 100).len(), 6);

    // With a LIMIT, pgcat only holds the best few.
    let sql = format!("{sql} LIMIT 1");
    assert_eq!(merged_in(&sql, &shards, 80), ["T ", "D 2,3", "C SELECT 1"]);
}

#[test]
fn pgcat_holds_the_counted_groups_it_sorts_in_its_memory() {
    let sql = "SELECT country, count(DISTINCT note) FROM orders GROUP BY country \
               ORDER BY count(DISTINCT note) DESC, country";
    // The shard sends groups of (country, note); pgcat holds the 4
    // groups of a country, more than 80 bytes in all.
    let types = [INT4_OID, INT8_OID, INT8_OID, INT4_OID, INT4_OID, TEXT_OID];
    let rows = [
        "1,1,1,1,1,a",
        "2,1,1,2,2,a",
        "2,1,1,2,2,b",
        "2,1,1,2,2,c",
        "3,1,1,3,3,a",
        "3,1,1,3,3,b",
        "4,1,1,4,4,a",
    ];
    let shards = [shard(&types, &rows)];
    assert_eq!(merged_in(sql, &shards, 80), ["T ", "E 54000"]);
    let groups = ["T ", "D 2,3", "D 3,2", "D 1,1", "D 4,1", "C SELECT 4"];
    assert_eq!(merged_in(sql, &shards, 200), groups);

    // With a LIMIT, pgcat only holds the best few.
    let sql = format!("{sql} LIMIT 1");
    assert_eq!(merged_in(&sql, &shards, 80), ["T ", "D 2,3", "C SELECT 1"]);
}

#[test]
fn pgcat_keeps_the_groups_a_having_holds_for_and_sorts_them_whole() {
    // The groups 1, 2, 3, 4, 5 have 3, 1, 5, 2 and 3 rows: HAVING
    // keeps 1, 3, 4 and 5. Sorted, 3 is first, then 1 and 5 by
    // country, then 4. The OFFSET skips 3.
    let sql = "SELECT country, count(*) FROM orders GROUP BY country \
               HAVING count(*) > 1 ORDER BY count(*) DESC, country LIMIT 2 OFFSET 1";
    let types = [
        INT4_OID, INT8_OID, INT8_OID, INT4_OID, INT8_OID, INT4_OID, INT4_OID,
    ];
    let shards = [
        shard(&types, &["1,2,2,1,2,1,1", "2,1,1,2,1,1,2", "3,1,1,3,1,1,3"]),
        shard(
            &types,
            &[
                "1,1,1,1,1,1,1",
                "3,4,4,3,4,1,3",
                "4,2,2,4,2,1,4",
                "5,3,3,5,3,1,5",
            ],
        ),
    ];
    assert_eq!(merged(sql, &shards), ["T ", "D 1,3", "D 5,3", "C SELECT 2"]);

    // A NULL is never greater.
    let sql = "SELECT country FROM orders GROUP BY country HAVING max(id) > 1";
    let types = [INT4_OID, INT8_OID, INT4_OID, INT4_OID];
    let shards = [
        shard(&types, &["1,NULL,1,1", "2,5,1,2"]),
        shard(&types, &["1,NULL,1,1"]),
    ];
    assert_eq!(merged(sql, &shards), ["T ", "D 2", "C SELECT 1"]);

    // Nor is its NOT; but an OR of it and a true is true.
    let types = [INT4_OID, INT8_OID, INT4_OID, INT8_OID, INT4_OID];
    let shards = [
        shard(&types, &["1,NULL,1,NULL,1", "2,5,1,5,2", "3,0,1,0,3"]),
        shard(&types, &["1,NULL,1,NULL,1"]),
    ];
    for (having, kept) in [
        (
            "NOT max(id) > 1 AND max(id) IS NOT NULL",
            vec!["D 3", "C SELECT 1"],
        ),
        (
            "NOT max(id) > 1 OR max(id) IS NOT NULL",
            vec!["D 2", "D 3", "C SELECT 2"],
        ),
        (
            "max(id) > 1 OR max(id) IS NULL",
            vec!["D 1", "D 2", "C SELECT 2"],
        ),
        (
            "NOT (max(id) > 1 OR max(id) IS NULL)",
            vec!["D 3", "C SELECT 1"],
        ),
    ] {
        let sql = format!("SELECT country FROM orders GROUP BY country HAVING {having}");
        assert_eq!(merged(&sql, &shards)[1..], kept[..], "{having}");
    }
}

#[test]
fn plain_distinct_merges() {
    for sql in [
        "SELECT DISTINCT country FROM orders",
        "SELECT DISTINCT note FROM orders ORDER BY note DESC NULLS FIRST LIMIT 4",
        "SELECT DISTINCT country, note FROM orders ORDER BY country ASC LIMIT 5 OFFSET 2",
        "SELECT DISTINCT lower(note) FROM orders",
        "SELECT DISTINCT score FROM orders",
    ] {
        assert!(shard_runs(sql).is_some(), "{sql}");
    }

    for sql in [
        "SELECT DISTINCT * FROM orders",
        "SELECT DISTINCT tags FROM orders",
        "SELECT DISTINCT country FROM orders ORDER BY id",
        "SELECT DISTINCT ON (country) * FROM orders ORDER BY country",
        "SELECT DISTINCT count(*) FROM orders GROUP BY country",
    ] {
        assert_eq!(shard_runs(sql), None, "{sql}");
    }

    // Duplicate values across shards collapse, including NULLs.
    let sql = "SELECT DISTINCT country FROM orders ORDER BY country ASC NULLS LAST";
    let types = [INT4_OID, INT4_OID];
    let shards = [
        shard(&types, &["1,1", "2,2", "NULL,NULL"]),
        shard(&types, &["2,2", "3,3", "NULL,NULL"]),
    ];
    assert_eq!(
        merged(sql, &shards),
        ["T ", "D 1", "D 2", "D 3", "D NULL", "C SELECT 4"]
    );

    // Floats with opposite-signed zero collapse into one distinct row.
    let sql = "SELECT DISTINCT score FROM orders";
    let types = [FLOAT8_OID, TEXT_OID];
    let row = |score: f64, said: &str| format!("{said},{:016x}", score.to_bits());
    let shards = [
        shard(&types, &[&row(-0.0, "-0"), &row(1.5, "1.5")]),
        shard(&types, &[&row(0.0, "0"), &row(1.5, "1.5")]),
    ];
    assert_eq!(merged(sql, &shards), ["T ", "D -0", "D 1.5", "C SELECT 2"]);
}

#[test]
fn order_by_expression_merges() {
    for sql in [
        "SELECT id, score FROM orders ORDER BY score * 2 DESC LIMIT 10",
        "SELECT id, note FROM orders ORDER BY lower(note) COLLATE \"C\" ASC, id ASC LIMIT 10",
        "SELECT id, total * 2 AS doubled FROM orders ORDER BY 2 DESC LIMIT 10",
        "SELECT id, total * 2 AS doubled FROM orders ORDER BY doubled DESC LIMIT 10",
        "SELECT id, country FROM orders ORDER BY coalesce(country, -1) ASC, id ASC LIMIT 10",
        "SELECT id, country FROM orders ORDER BY abs(country - 50) ASC NULLS LAST, id ASC LIMIT 10",
        "SELECT id, country FROM orders ORDER BY CASE WHEN country IS NULL THEN 0 ELSE country END DESC LIMIT 10",
        "SELECT id, note FROM orders ORDER BY lower(note) ASC, id ASC LIMIT 10",
    ] {
        assert!(shard_runs(sql).is_some(), "{sql}");
    }

    for sql in [
        "SELECT id FROM orders ORDER BY random()",
        "SELECT id FROM orders ORDER BY random()::int",
        "SELECT id FROM orders ORDER BY tags",
        "SELECT id FROM orders ORDER BY lower(note) COLLATE \"en_US\"",
        "SELECT id FROM orders ORDER BY (SELECT max(id) FROM orders)",
    ] {
        assert_eq!(shard_runs(sql), None, "{sql}");
    }

    // Dynamic numeric expression sort key merges using RowDescription type.
    let sql =
        "SELECT id, country FROM orders ORDER BY country + 10 DESC NULLS LAST, id ASC LIMIT 3";
    let types = [INT8_OID, INT4_OID, INT4_OID, INT8_OID];
    let shards = [
        shard(&types, &["2,20,30,2", "4,5,15,4"]),
        shard(&types, &["1,20,30,1", "3,10,20,3"]),
    ];
    assert_eq!(
        merged(sql, &shards),
        ["T ", "D 1,20", "D 2,20", "D 3,10", "C SELECT 3"]
    );
}

#[test]
fn distinct_on_without_key_merges() {
    for sql in [
        "SELECT DISTINCT ON (country) country, id, total FROM orders ORDER BY country, total DESC LIMIT 5",
        "SELECT DISTINCT ON (note) note, id FROM orders ORDER BY note, id DESC",
        "SELECT DISTINCT ON (country) country, id FROM orders",
        "SELECT DISTINCT country, coalesce(country, -1) AS ord FROM orders ORDER BY coalesce(country, -1) ASC LIMIT 5 OFFSET 1",
        "SELECT DISTINCT note COLLATE \"C\" AS note, country + 10 AS adj FROM orders ORDER BY adj DESC, note COLLATE \"C\" ASC NULLS LAST LIMIT 5",
    ] {
        assert!(shard_runs(sql).is_some(), "{sql}");
    }

    // ORDER BY prefix must match DISTINCT ON expressions.
    for sql in [
        "SELECT DISTINCT ON (country) country, id FROM orders ORDER BY id, country",
        "SELECT DISTINCT ON (tags) tags, id FROM orders ORDER BY tags",
    ] {
        assert_eq!(shard_runs(sql), None, "{sql}");
    }

    // Overlapping DISTINCT ON key across shards keeps the row winning the full ORDER BY.
    let sql = "SELECT DISTINCT ON (country) country, id, total FROM orders ORDER BY country ASC NULLS LAST, total DESC NULLS FIRST";
    let types = [INT4_OID, INT8_OID, NUMERIC_OID, INT4_OID, NUMERIC_OID];
    let shards = [
        shard(
            &types,
            &["1,10,50,1,50", "2,20,10,2,10", "NULL,30,5,NULL,5"],
        ),
        shard(
            &types,
            &["1,11,90,1,90", "2,21,5,2,5", "NULL,31,15,NULL,15"],
        ),
    ];
    assert_eq!(
        merged(sql, &shards),
        ["T ", "D 1,11,90", "D 2,20,10", "D NULL,31,15", "C SELECT 3"]
    );
}
