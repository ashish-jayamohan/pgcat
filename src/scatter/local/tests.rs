//! Unit tests of `Local`, with shard replies written by hand.

use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use super::engine::ENGINE_THREAD;
use super::functions::canonical_numeric;
use super::rewrite::INVALID_TEXT;
use super::*;
use crate::codec::{BOOL_OID, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, TEXT_OID};
use crate::messages::{parameter_description, ready_for_query, split_messages};

/// The modifier of the type `numeric(precision, scale)`.
const fn numeric(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | scale) + 4
}

/// A statement for three shards, each with rows of its own of `t`
/// and with every row of `countries`.
fn local(sql: &str, memory: usize) -> Local {
    local_with_disk(sql, memory, 0)
}

fn local_with_disk(sql: &str, memory: usize, disk: u64) -> Local {
    let tables = [("public.t", true), ("public.countries", false)];
    let sharded = tables.map(|(table, sharded)| (table.to_string(), sharded));
    let schema = Schema {
        sharded: sharded.into(),
        ..Default::default()
    };
    Local::new(sql, Arc::new(schema), 3, memory, disk).unwrap()
}

/// What says the columns of a shard's rows: each column's name, type
/// and type modifier.
fn columns(columns: &[(&str, i32, i32)]) -> BytesMut {
    let field = |&(name, type_oid, type_modifier): &(&str, i32, i32)| FieldDescription {
        name: name.into(),
        table_oid: 0,
        column_id: 0,
        type_oid,
        type_size: -1,
        type_modifier,
        format: 0,
    };
    BytesMut::from(&RowDescription {
        fields: columns.iter().map(field).collect(),
    })
}

/// The statement, as a shard describes it: of no parameters, with the
/// columns `answer`.
fn described(mut local: Local, answer: &[(&str, i32, i32)]) -> Local {
    reply(&mut local, [parameter_description(&[]), columns(answer)]).unwrap();
    local
}

/// A row of a shard: its values with a `|` between two, `NULL` for none.
fn row(values: &str) -> BytesMut {
    let value = |value: &str| (value != "NULL").then(|| Bytes::copy_from_slice(value.as_bytes()));
    BytesMut::from(&DataRow {
        values: values.split('|').map(value).collect(),
    })
}

/// Reads a shard's reply to a query, to its end.
fn reply(local: &mut Local, messages: impl IntoIterator<Item = BytesMut>) -> Result<(), String> {
    for message in messages {
        local.read(&message)?;
    }
    local.read(&ready_for_query(false))
}

/// The answer: its columns, each a name and a type, and its rows, written
/// as `row` reads them.
async fn answer(local: &mut Local) -> Result<(String, Vec<String>), String> {
    let mut reply = BytesMut::new();
    while let Some((rows, _)) = local.rows().await? {
        reply.put(rows);
    }
    let mut messages = split_messages(&reply).unwrap().into_iter();
    let columns = RowDescription::try_from(&messages.next().unwrap()[..]).unwrap();
    let columns = columns.fields.iter();
    let columns = columns.map(|column| format!("{}:{}", column.name, column.type_oid));
    let rows = messages.map(|row| {
        let values = DataRow::try_from(&row[..]).unwrap().values.into_iter();
        let values = values.map(|value| match value {
            Some(value) => String::from_utf8(value.to_vec()).unwrap(),
            None => "NULL".into(),
        });
        values.collect::<Vec<_>>().join("|")
    });
    Ok((columns.collect::<Vec<_>>().join("|"), rows.collect()))
}

const MEMORY: usize = 16 << 20;
const T: [(&str, i32, i32); 3] = [
    ("id", INT8_OID, -1),
    ("code", TEXT_OID, -1),
    ("doc", 114, -1),
];
const COUNTRIES: [(&str, i32, i32); 2] = [("code", TEXT_OID, -1), ("name", TEXT_OID, -1)];

#[tokio::test]
async fn every_shard_is_asked_for_the_rows_the_statement_reads() {
    let sql = "SELECT code, count(*) AS n FROM t GROUP BY code ORDER BY code DESC";
    let said = [("code", TEXT_OID, -1), ("n", INT8_OID, -1)];
    let mut local = described(local(sql, MEMORY), &said);

    // First, a shard says the columns of the table.
    let asked = local.ask().await;
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].1, "SELECT * FROM \"t\" LIMIT 0");
    reply(&mut local, [columns(&T)]).unwrap();

    let read = "SELECT \"code\" FROM \"t\"".to_string();
    let shards = [0, 1, 2].map(|shard| (shard, read.clone()));
    assert_eq!(local.ask().await, shards);
    reply(&mut local, [row("fr"), row("us")]).unwrap();
    reply(&mut local, [row("fr")]).unwrap();
    reply(&mut local, [row("NULL")]).unwrap();

    // With their rows, it has its answer.
    assert_eq!(local.ask().await, []);
    let rows = ["NULL|1", "us|1", "fr|2"].map(String::from);
    assert_eq!(
        answer(&mut local).await,
        Ok(("code:25|n:20".into(), rows.into()))
    );
}

#[tokio::test]
async fn a_shard_filters_the_rows_it_filters_as_pgcat_does() {
    let sql = "SELECT t.id, c.name FROM t JOIN countries c ON c.code = t.code \
        WHERE t.id > 5 AND t.id <> 8 AND c.name LIKE 'F%' AND t.code IN ('fr', 'us') \
        AND upper(c.name) <> 'FIJI' AND t.code < 'z' AND c.name <> 'a\\b' \
        ORDER BY t.id";
    let said = [("id", INT8_OID, -1), ("name", TEXT_OID, -1)];
    let mut local = described(local(sql, MEMORY), &said);

    let asked = local.ask().await;
    let tables = "SELECT * FROM \"countries\" LIMIT 0; SELECT * FROM \"t\" LIMIT 0";
    assert_eq!(asked[0].1, tables);
    reply(&mut local, [columns(&COUNTRIES), columns(&T)]).unwrap();

    // A table that isn't sharded is read on one shard. A shard doesn't
    // order text, run a function, or read a backslash for pgcat.
    let asked = local.ask().await;
    let codes = "(((\"code\" = 'fr') OR (\"code\" = 'us')))";
    let countries = format!(
        "SELECT \"code\", \"name\" FROM \"countries\" WHERE {codes} AND (\"name\" LIKE 'F%')"
    );
    let t = format!(
        "SELECT \"id\", \"code\" FROM \"t\" WHERE {codes} AND ((\"id\" <> 8)) AND ((\"id\" > 5))"
    );
    let (countries, t) = (countries.as_str(), t.as_str());
    let reads: Vec<_> = asked.iter().map(|(_, read)| read.as_str()).collect();
    assert_eq!(reads, [countries, t, t, t]);
    assert!(asked[0].0 < 3);
    let shards: Vec<_> = asked[1..].iter().map(|(shard, _)| *shard).collect();
    assert_eq!(shards, [0, 1, 2]);

    reply(
        &mut local,
        [row("fr|France"), row("fj|Fiji"), row("us|United States")],
    )
    .unwrap();
    reply(&mut local, [row("9|fr"), row("3|fr")]).unwrap();
    reply(&mut local, [row("7|us")]).unwrap();
    reply(&mut local, [row("6|fr"), row("8|fr")]).unwrap();

    // The rows a shard lets pass are filtered again.
    assert_eq!(local.ask().await, []);
    let rows = ["6|France", "9|France"].map(String::from);
    assert_eq!(
        answer(&mut local).await,
        Ok(("id:20|name:25".into(), rows.into()))
    );
}

#[tokio::test]
async fn the_shards_are_asked_once_for_what_they_read_as_pgcat_does() {
    let sql = "SELECT id FROM t WHERE at < now() AND f4 = 0.1::real ORDER BY id";
    let mut local = described(local(sql, MEMORY), &[("id", INT8_OID, -1)]);
    local.ask().await;
    let t = [
        ("id", INT8_OID, -1),
        ("at", TIMESTAMP_OID, -1),
        ("f4", FLOAT4_OID, -1),
    ];
    reply(&mut local, [columns(&t)]).unwrap();

    // A shard would read `0.1` as a number that no float4 equals.
    let asked = local.ask().await;
    let read = "SELECT \"id\", \"at\", \"f4\" FROM \"t\" WHERE ((\"at\" < CAST('";
    assert_eq!(asked.len(), 3);
    assert!(asked[0].1.starts_with(read), "{}", asked[0].1);
    assert!(asked[0].1.ends_with("' AS TIMESTAMP)))"), "{}", asked[0].1);
    for _ in 0..3 {
        reply(&mut local, [row("1|2020-01-01 00:00:00|0.1")]).unwrap();
    }

    // Planned again, `now()` would be a later time, and another read.
    assert_eq!(local.ask().await, []);
    let rows = vec!["1".to_string(); 3];
    assert_eq!(answer(&mut local).await, Ok(("id:20".into(), rows)));
}

#[tokio::test]
async fn values_are_read_and_written_as_postgres_writes_them() {
    let kinds = [
        ("b", BOOL_OID, -1),
        ("small", INT2_OID, -1),
        ("f4", FLOAT4_OID, -1),
        ("f8", FLOAT8_OID, -1),
        ("n", NUMERIC_OID, numeric(10, 2)),
        ("u", UUID_OID, -1),
        ("d", DATE_OID, -1),
        ("ts", TIMESTAMP_OID, -1),
        ("tz", TIMESTAMPTZ_OID, -1),
    ];
    let mut local = described(local("SELECT * FROM t ORDER BY small", MEMORY), &kinds);
    local.ask().await;
    reply(&mut local, [columns(&kinds)]).unwrap();
    assert_eq!(local.ask().await.len(), 3);

    let one = "t|1|1.5|-Infinity|12.50|a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11|2024-02-29\
        |2024-02-29 12:34:56.789|2024-02-29 04:34:56-08";
    let two = "f|2|NaN|0.1|-0.01|NULL|1999-12-31|1999-12-31 23:59:59|2000-01-01 00:00:00.5+02";
    let none = "NULL|3|NULL|NULL|NULL|NULL|NULL|NULL|NULL";
    reply(&mut local, [row(two)]).unwrap();
    reply(&mut local, [row(none), row(one)]).unwrap();
    reply(&mut local, []).unwrap();

    // An instant is written in UTC. A uuid is read as text, and is a
    // uuid, as Postgres says.
    let types = "b:16|small:21|f4:700|f8:701|n:1700|u:2950|d:1082|ts:1114|tz:1184";
    let rows = [
        one.replace("04:34:56-08", "12:34:56+00"),
        two.replace("2000-01-01 00:00:00.5+02", "1999-12-31 22:00:00.5+00"),
        none.to_string(),
    ];
    local.ask().await;
    assert_eq!(answer(&mut local).await, Ok((types.into(), rows.into())));

    // A numeric has its digits in its type, or any number of them.
    assert_eq!(
        column_type(NUMERIC_OID, numeric(38, 4), "UTC"),
        DataType::Decimal128(38, 4)
    );
    assert_eq!(
        column_type(NUMERIC_OID, numeric(39, 4), "UTC"),
        DataType::Null
    );
    assert_eq!(column_type(NUMERIC_OID, -1, "UTC"), DataType::Null);
}

#[tokio::test]
async fn a_statement_fails_that_pgcat_cannot_answer() {
    // The reason, of the statement sent after the tables' columns.
    async fn why(sql: &str, memory: usize, rows: &[&str]) -> String {
        let mut local = local(sql, memory);
        local.ask().await;
        reply(&mut local, [columns(&T)]).unwrap();
        for _ in local.ask().await {
            if let Err(why) = reply(&mut local, rows.iter().map(|values| row(values))) {
                return why;
            }
        }
        local.ask().await;
        answer(&mut local).await.unwrap_err()
    }
    let unsupported = |why: String| why.starts_with(&with_sqlstate(UNSUPPORTED, ""));
    let too_much = with_sqlstate(
        LIMIT_EXCEEDED,
        "the statement takes more memory in pgcat than scatter_memory_limit allows",
    );

    // A column of a type that isn't read fails what reads it.
    assert!(unsupported(
        why("SELECT doc FROM t ORDER BY id", MEMORY, &[]).await
    ));
    let mut reads_id = local("SELECT id FROM t ORDER BY id", MEMORY);
    reads_id.ask().await;
    reply(&mut reads_id, [columns(&T)]).unwrap();
    assert_eq!(reads_id.ask().await.len(), 3);

    // So does a value that isn't of its column's type.
    assert!(unsupported(
        why("SELECT id FROM t ORDER BY id", MEMORY, &["one"]).await
    ));
    // And a function DataFusion doesn't have, or a statement that writes.
    assert!(unsupported(
        why("SELECT pg_sleep(id) FROM t", MEMORY, &[]).await
    ));
    assert!(unsupported(
        why("INSERT INTO t SELECT * FROM t", MEMORY, &[]).await
    ));
    assert!(unsupported(why("COPY t TO 'rows.csv'", MEMORY, &[]).await));

    // The rows read, a batch of 128 bytes from each shard, are more than
    // the memory allows. Or they are with what DataFusion keeps to sort
    // them.
    let sorted = "SELECT id FROM t ORDER BY id";
    assert_eq!(why(sorted, 300, &["1", "2", "3"]).await, too_much);
    assert_eq!(why(sorted, 400, &["1", "2", "3"]).await, too_much);
}

/// A prepared statement, bound with `params`, each a format and a
/// value, to return columns in `formats`, that a shard says has
/// parameters of `types` and the columns `described`. The client
/// fetches so many rows of its answer: all, if none.
fn bound(
    sql: &str,
    params: &[(i16, Option<&[u8]>)],
    formats: &[i16],
    types: &[i32],
    described: &[(&str, i32, i32)],
    fetch: i32,
) -> Local {
    let mut bind = BindParams::default();
    for (format, value) in params {
        bind.push(*format, value.map(<[u8]>::to_vec));
    }
    bind.set_result_formats(formats.to_vec());
    let mut local = local(sql, MEMORY).bind(bind, fetch);
    let said = [parameter_description(types), columns(described)];
    reply(&mut local, said).unwrap();
    local
}

/// The rows of the answer to a prepared statement, which come with no
/// description: each value as its bytes.
async fn values(local: &mut Local) -> Result<Vec<Vec<Option<Bytes>>>, String> {
    let mut reply = BytesMut::new();
    while let Some((rows, _)) = local.rows().await? {
        reply.put(rows);
    }
    let rows = split_messages(&reply).unwrap().into_iter();
    Ok(rows
        .map(|row| DataRow::try_from(&row[..]).unwrap().values)
        .collect())
}

#[tokio::test]
async fn a_prepared_statement_runs_with_the_values_it_is_bound_with() {
    let sql = "SELECT code, count(*) AS n FROM t WHERE id > $1 AND code <> $2 \
        GROUP BY code ORDER BY code";
    let five = 5i64.to_be_bytes();
    let params: [(i16, Option<&[u8]>); 2] = [(1, Some(&five)), (0, Some(b"it's"))];
    let described = [("code", TEXT_OID, -1), ("n", INT8_OID, -1)];
    let mut local = bound(sql, &params, &[0, 1], &[INT8_OID, TEXT_OID], &described, 0);
    assert!(local.bound());

    local.ask().await;
    reply(&mut local, [columns(&T)]).unwrap();
    // The shards filter by the values, as text of their types.
    let asked = local.ask().await;
    let read =
        "SELECT \"id\", \"code\" FROM \"t\" WHERE ((\"id\" > 5)) AND ((\"code\" <> 'it''s'))";
    assert_eq!(asked.len(), 3);
    assert!(asked.iter().all(|(_, sql)| sql == read));
    reply(&mut local, [row("6|fr"), row("7|us")]).unwrap();
    reply(&mut local, [row("8|fr")]).unwrap();
    reply(&mut local, []).unwrap();
    assert_eq!(local.ask().await, []);

    // Its columns are in the formats it's bound with, of the types the
    // shard said.
    let count = |rows: i64| Some(Bytes::copy_from_slice(&rows.to_be_bytes()));
    let rows = vec![
        vec![Some(Bytes::from("fr")), count(2)],
        vec![Some(Bytes::from("us")), count(1)],
    ];
    assert_eq!(values(&mut local).await, Ok(rows));
}

#[tokio::test]
async fn a_prepared_statement_is_read_and_written_as_a_shard_describes_it() {
    let table = [
        ("id", INT8_OID, -1),
        ("day", DATE_OID, -1),
        ("at", TIMESTAMPTZ_OID, -1),
        ("price", NUMERIC_OID, numeric(10, 2)),
    ];
    let sql = "SELECT max(day) AS day, max(at) AS at, sum(price) AS total, avg(id) AS mean, \
        count(*) AS rows FROM t WHERE at > $1 AND day > $2 AND price > $3 AND id <> $4";
    // In binary, a time is its microseconds since 2000, and a date its
    // days: here, noon on the second day of 2000, and its first day.
    let (at, day) = (129_600_000_000i64.to_be_bytes(), 0i32.to_be_bytes());
    let params: [(i16, Option<&[u8]>); 4] = [
        (1, Some(&at)),
        (1, Some(&day)),
        (0, Some(b"1.5")),
        (0, None),
    ];
    let types = [TIMESTAMPTZ_OID, DATE_OID, NUMERIC_OID, INT8_OID];
    // Postgres says a sum and an average are numerics of any digits,
    // and a count is a bigint: the client is told so, not as DataFusion
    // has them.
    let described = [
        ("day", DATE_OID, -1),
        ("at", TIMESTAMPTZ_OID, -1),
        ("total", NUMERIC_OID, -1),
        ("mean", NUMERIC_OID, -1),
        ("rows", INT4_OID, -1),
    ];
    let mut local = bound(sql, &params, &[1], &types, &described, 0);
    local.ask().await;
    reply(&mut local, [columns(&table)]).unwrap();

    // No id is other than NULL: no row passes, and no shard is asked.
    let binary = |type_oid, text: &str| {
        Some(Bytes::from(
            convert(type_oid, text.as_bytes(), 0, 1).unwrap(),
        ))
    };
    assert_eq!(local.ask().await, []);
    let none = vec![vec![None, None, None, None, binary(INT4_OID, "0")]];
    assert_eq!(values(&mut local).await, Ok(none));

    // With an id, those do that are later, and cost more.
    let seven = 7i64.to_be_bytes();
    let mut params = params;
    params[3] = (1, Some(&seven));
    let mut local = bound(sql, &params, &[1], &types, &described, 0);
    local.ask().await;
    reply(&mut local, [columns(&table)]).unwrap();
    let asked = local.ask().await;
    assert_eq!(asked.len(), 3);
    assert!(asked[0].1.contains("\"price\" > 1.5"), "{}", asked[0].1);
    reply(
        &mut local,
        [row("1|2000-01-03|2000-01-03 00:00:00+00|2.25")],
    )
    .unwrap();
    reply(
        &mut local,
        [row("4|2000-01-05|2000-01-02 12:00:00.000001+00|10.50")],
    )
    .unwrap();
    reply(&mut local, []).unwrap();
    local.ask().await;
    let micros = 129_600_000_000i64 + 43_200_000_000;
    let rows = vec![vec![
        Some(Bytes::copy_from_slice(&4i32.to_be_bytes())),
        Some(Bytes::copy_from_slice(&micros.to_be_bytes())),
        binary(NUMERIC_OID, "12.75"),
        // Postgres's avg of 1 and 4.
        binary(NUMERIC_OID, "2.5000000000000000"),
        binary(INT4_OID, "2"),
    ]];
    assert_eq!(values(&mut local).await, Ok(rows));
}

#[test]
fn a_numeric_has_the_digits_of_its_text() {
    for (numeric, precision, scale) in [
        ("12.50", 4, 2),
        ("-12.50", 4, 2),
        ("1250e-2", 4, 2),
        ("1.5E+3", 4, 0),
        ("1e3", 4, 0),
        ("0.001", 4, 3),
        ("1e-3", 4, 3),
        ("7", 1, 0),
    ] {
        assert_eq!(digits(numeric), Some((precision, scale)), "{numeric}");
    }
    // More digits than DataFusion keeps, on either side of the point.
    let long = format!("0.{}1", "0".repeat(254));
    for numeric in [long.as_str(), "1e38", "1e-38", "1e99999999999999999999"] {
        assert_eq!(digits(numeric), None, "{numeric}");
    }
}

#[tokio::test]
async fn a_numeric_parameter_is_read_as_it_is_written() {
    let table = [("id", INT8_OID, -1), ("price", NUMERIC_OID, numeric(10, 2))];
    let sql = "SELECT id FROM t WHERE price < $1 ORDER BY id";
    let described = [("id", INT8_OID, -1)];
    let ids = |price: &'static str| async move {
        let params: [(i16, Option<&[u8]>); 1] = [(0, Some(price.as_bytes()))];
        let mut local = bound(sql, &params, &[], &[NUMERIC_OID], &described, 0);
        local.ask().await;
        reply(&mut local, [columns(&table)]).unwrap();
        for shard in local.ask().await {
            reply(&mut local, (shard.0 == 0).then(|| row("1|999.99"))).unwrap();
        }
        local.ask().await;
        values(&mut local).await.map(|rows| rows.len())
    };

    for price in ["1000", "1e3", "1.0E+3", " 1000.000 ", "100000e-2"] {
        assert_eq!(ids(price).await, Ok(1), "{price}");
    }
    for price in ["999.99", "9.9999e2", "-1e3", "0"] {
        assert_eq!(ids(price).await, Ok(0), "{price}");
    }
    // One that DataFusion can't keep fails: it isn't rounded.
    let small = format!("0.{}1", "0".repeat(254));
    let small: &'static str = small.leak();
    for price in [small, "NaN", "one"] {
        assert!(ids(price).await.is_err(), "{price}");
    }
}

#[tokio::test]
async fn a_prepared_statement_fails_that_is_not_as_the_shard_describes_it() {
    let unsupported = |why: String| why.starts_with(&with_sqlstate(UNSUPPORTED, ""));
    let sql = "SELECT id, code FROM t WHERE code = $1 ORDER BY id";
    let params: [(i16, Option<&[u8]>); 1] = [(0, Some(b"fr"))];
    // The answer to a statement sent after the tables' columns, with a
    // shard's row.
    async fn answered(mut local: Local) -> Result<Vec<Vec<Option<Bytes>>>, String> {
        local.ask().await;
        reply(&mut local, [columns(&T)]).unwrap();
        for shard in local.ask().await {
            reply(&mut local, (shard.0 == 0).then(|| row("300000|fr"))).unwrap();
        }
        local.ask().await;
        values(&mut local).await
    }
    let described = [("id", INT8_OID, -1), ("code", TEXT_OID, -1)];

    // A parameter of a type that isn't read, or with a value that isn't
    // of its type, or one too few.
    for types in [vec![114], vec![INT8_OID], vec![TEXT_OID, TEXT_OID]] {
        let local = bound(sql, &params, &[], &types, &described, 0);
        assert!(unsupported(answered(local).await.unwrap_err()));
    }
    // A column of a type that isn't read, or that its values aren't of,
    // or that isn't there.
    for described in [
        vec![("id", INT8_OID, -1), ("code", 114, -1)],
        vec![("id", INT2_OID, -1), ("code", TEXT_OID, -1)],
        vec![("id", INT8_OID, -1)],
    ] {
        let local = bound(sql, &params, &[], &[TEXT_OID], &described, 0);
        assert!(unsupported(answered(local).await.unwrap_err()));
    }

    // As described, it has its answer: the first rows the client
    // fetches of it.
    // In a format that there isn't, it has none.
    let local = bound(sql, &params, &[0, 2], &[TEXT_OID], &described, 0);
    assert!(unsupported(answered(local).await.unwrap_err()));

    let local = bound(sql, &params, &[], &[TEXT_OID], &described, 1);
    let row = vec![Some(Bytes::from("300000")), Some(Bytes::from("fr"))];
    assert_eq!(answered(local).await, Ok(vec![row]));
}

#[tokio::test]
async fn spilling_sort_exceeds_memory_limit_and_respects_disk_limit() {
    let sql = "SELECT id, code FROM t ORDER BY code, id";
    let pad = "x".repeat(400);
    // 3 shards * 800 rows * ~420 bytes ≈ 1 MiB, well above the 256 KiB limit.
    let said = [("id", INT8_OID, -1), ("code", TEXT_OID, -1)];
    let mut local = described(local_with_disk(sql, 256 << 10, 64 << 20), &said);
    local.ask().await;
    reply(&mut local, [columns(&T)]).unwrap();
    let asked = local.ask().await;
    for (i, _) in asked.iter().enumerate() {
        let mut msgs = Vec::with_capacity(800);
        for r in 0..800 {
            let id = i * 800 + r;
            let code = format!("{:04}_{pad}", (id * 7) % 997);
            msgs.push(row(&format!("{id}|{code}")));
        }
        reply(&mut local, msgs).unwrap();
    }
    assert!(local.ask().await.is_empty());
    let (_, rows) = answer(&mut local).await.unwrap();
    assert_eq!(rows.len(), 2400);

    // With a tiny disk limit, spilling fails cleanly with SQLSTATE 54000.
    let mut capped = described(local_with_disk(sql, 256 << 10, 64 << 10), &said);
    capped.ask().await;
    reply(&mut capped, [columns(&T)]).unwrap();
    let asked = capped.ask().await;
    let mut err = None;
    for (i, _) in asked.iter().enumerate() {
        let mut msgs = Vec::with_capacity(800);
        for r in 0..800 {
            let id = i * 800 + r;
            let code = format!("{:04}_{pad}", (id * 7) % 997);
            msgs.push(row(&format!("{id}|{code}")));
        }
        if let Err(e) = reply(&mut capped, msgs) {
            err = Some(e);
            break;
        }
    }
    let err = match err {
        Some(e) => e,
        None => {
            capped.ask().await;
            answer(&mut capped).await.unwrap_err()
        }
    };
    assert!(
        err.starts_with(&with_sqlstate(LIMIT_EXCEEDED, "")),
        "expected 54000, got: {err}"
    );
    assert!(err.contains("scatter_disk_limit"), "got: {err}");
}

#[tokio::test]
async fn spilling_join_exceeds_memory_limit() {
    let sql = "SELECT a.id, b.id FROM t a JOIN t b ON a.code = b.code";
    let pad = "x".repeat(200);
    let said = [("id", INT8_OID, -1), ("id", INT8_OID, -1)];
    let mut local = described(local_with_disk(sql, 512 << 10, 64 << 20), &said);
    local.ask().await;
    reply(&mut local, [columns(&T), columns(&T)]).unwrap();
    let asked = local.ask().await;
    for (i, _) in asked.iter().enumerate() {
        let mut msgs = Vec::with_capacity(600);
        for r in 0..600 {
            let id = i * 600 + r;
            let code = format!("k{:03}_{pad}", id % 100);
            msgs.push(row(&format!("{id}|{code}")));
        }
        reply(&mut local, msgs).unwrap();
    }
    assert!(local.ask().await.is_empty());
    let (_, rows) = answer(&mut local).await.unwrap();
    assert!(!rows.is_empty());
    assert!(local.spill_joins.load(Ordering::Relaxed));

    // A join that fits in memory keeps HashJoinExec (spill_joins stays false).
    let mut small = described(local_with_disk(sql, 4 << 20, 64 << 20), &said);
    small.ask().await;
    reply(&mut small, [columns(&T), columns(&T)]).unwrap();
    let asked = small.ask().await;
    for (i, _) in asked.iter().enumerate() {
        let msgs: Vec<_> = (0..10)
            .map(|r| row(&format!("{}|k{:02}", i * 10 + r, r % 5)))
            .collect();
        reply(&mut small, msgs).unwrap();
    }
    assert!(small.ask().await.is_empty());
    let (_, rows) = answer(&mut small).await.unwrap();
    assert!(!rows.is_empty());
    assert!(!small.spill_joins.load(Ordering::Relaxed));
}

#[tokio::test]
async fn numeric_and_float_casts_to_int_round_like_postgres() {
    // Numeric rounds half away from zero; float rounds half to even (rint).
    let sql = "SELECT (v * 1)::int, (-v)::int, f::int FROM n ORDER BY id";
    let cols = [
        ("id", INT4_OID, -1),
        ("v", NUMERIC_OID, numeric(10, 2)),
        ("f", FLOAT8_OID, -1),
    ];
    let said = [("int4", INT4_OID, -1); 3];
    let mut local = described(local_with_disk(sql, 4 << 20, 64 << 20), &said);
    local.ask().await;
    reply(&mut local, [columns(&cols)]).unwrap();
    let asked = local.ask().await;
    assert_eq!(asked.len(), 1);
    reply(
        &mut local,
        [
            row("1|2.50|2.5"),
            row("2|3.50|3.5"),
            row("3|-2.50|-2.5"),
            row("4|1.40|-1.5"),
            row("5|1.60|0.5"),
        ],
    )
    .unwrap();
    assert!(local.ask().await.is_empty());
    let (_, rows) = answer(&mut local).await.unwrap();
    assert_eq!(
        rows,
        vec!["3|-3|2", "4|-4|4", "-3|3|-2", "1|-1|-2", "2|-2|0"]
    );
}

#[tokio::test]
async fn right_and_full_join_using_merges_join_column() {
    let cols_a = [("id", INT4_OID, -1), ("tag", TEXT_OID, -1)];
    let cols_b = [("id", INT4_OID, -1), ("tag", TEXT_OID, -1)];

    // FULL JOIN USING (tag) must project COALESCE(a.tag, b.tag).
    let sql = "SELECT tag, count(*) FROM a FULL JOIN b USING (tag) GROUP BY tag ORDER BY tag";
    let said = [("tag", TEXT_OID, -1), ("count", INT8_OID, -1)];
    let mut local = described(local_with_disk(sql, 4 << 20, 64 << 20), &said);
    local.ask().await;
    reply(&mut local, [columns(&cols_a), columns(&cols_b)]).unwrap();
    let asked = local.ask().await;
    assert_eq!(asked.len(), 2);
    reply(&mut local, [row("left_only"), row("both")]).unwrap();
    reply(&mut local, [row("both"), row("right_only")]).unwrap();
    assert!(local.ask().await.is_empty());
    let (_, rows) = answer(&mut local).await.unwrap();
    assert_eq!(rows, vec!["both|1", "left_only|1", "right_only|1"]);

    // RIGHT JOIN USING (tag) must project b.tag.
    let sql = "SELECT tag FROM a RIGHT JOIN b USING (tag) ORDER BY tag";
    let said = [("tag", TEXT_OID, -1)];
    let mut local = described(local_with_disk(sql, 4 << 20, 64 << 20), &said);
    local.ask().await;
    reply(&mut local, [columns(&cols_a), columns(&cols_b)]).unwrap();
    let asked = local.ask().await;
    assert_eq!(asked.len(), 2);
    reply(&mut local, [row("left_only"), row("both")]).unwrap();
    reply(&mut local, [row("both"), row("right_only")]).unwrap();
    assert!(local.ask().await.is_empty());
    let (_, rows) = answer(&mut local).await.unwrap();
    assert_eq!(rows, vec!["both", "right_only"]);
}

#[tokio::test]
async fn a_natural_right_or_full_join_is_refused() {
    // DataFusion takes the left side's column of a NATURAL join, which
    // a RIGHT or FULL one has as NULL for the right side's other rows.
    let cols = [("tag", TEXT_OID, -1)];
    for join in ["RIGHT", "FULL"] {
        for columns_of in ["*", "tag"] {
            let sql = format!("SELECT {columns_of} FROM a NATURAL {join} JOIN b ORDER BY 1");
            let said = [("tag", TEXT_OID, -1)];
            let mut local = described(local(&sql, MEMORY), &said);
            local.ask().await;
            reply(&mut local, [columns(&cols), columns(&cols)]).unwrap();
            assert_eq!(local.ask().await, [], "{sql}");
            let why = answer(&mut local).await.unwrap_err();
            assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
            assert!(why.contains("NATURAL"), "{why}");
        }
    }
}

#[tokio::test]
async fn an_outer_join_using_that_isnt_rewritten_is_refused() {
    // DataFusion would answer each of these with the left side's NULL
    // where only the right side has the row: [both, NULL] for the first,
    // where Postgres answers [both, right_only].
    let cols = [("tag", TEXT_OID, -1)];
    for sql in [
        "SELECT tag FROM (a RIGHT JOIN b USING (tag)) ORDER BY 1",
        "SELECT tag FROM (a NATURAL FULL JOIN b) ORDER BY 1",
        "SELECT tag FROM a RIGHT JOIN b USING (tag) UNION ALL SELECT 'x' UNION ALL SELECT 'y'",
        "SELECT 'x' AS tag WHERE 'right_only' IN (SELECT tag FROM a RIGHT JOIN b USING (tag))",
        "SELECT (SELECT max(tag) FROM a FULL JOIN b USING (tag)) AS tag",
        "SELECT 'x' AS tag WHERE EXISTS (SELECT 1 FROM a NATURAL RIGHT JOIN b)",
    ] {
        let said = [("tag", TEXT_OID, -1)];
        let mut local = described(local(sql, MEMORY), &said);
        local.ask().await;
        reply(&mut local, [columns(&cols), columns(&cols)]).unwrap();
        assert_eq!(local.ask().await, [], "{sql}");
        let why = answer(&mut local).await.unwrap_err();
        assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
        assert!(why.contains("cannot rewrite"), "{sql}: {why}");
        assert!(why.contains("join with ON"), "{sql}: {why}");
    }
}

#[tokio::test]
async fn a_join_using_after_an_outer_join_using_is_refused() {
    // The answers of a statement over a, b and c, each with a column x.
    async fn xs(sql: &str) -> Result<Vec<String>, String> {
        let cols = [("x", TEXT_OID, -1)];
        let mut local = described(local(sql, MEMORY), &[("x", TEXT_OID, -1)]);
        local.ask().await;
        reply(&mut local, [columns(&cols), columns(&cols), columns(&cols)]).unwrap();
        for (_, read) in local.ask().await {
            let rows: &[&str] = if read.contains("\"a\"") {
                &["left_only", "both"]
            } else if read.contains("\"b\"") {
                &["both", "right_only"]
            } else {
                &["both", "right_only", "c_only"]
            };
            reply(&mut local, rows.iter().map(|x| row(x)))?;
        }
        local.ask().await;
        answer(&mut local).await.map(|(_, rows)| rows)
    }
    // Postgres joins c on the merged x; DataFusion would fail with
    // "Ambiguous reference to unqualified field x", so these are refused.
    for sql in [
        "SELECT x FROM a RIGHT JOIN b USING (x) JOIN c USING (x) ORDER BY 1",
        "SELECT x FROM a RIGHT JOIN b USING (x) LEFT JOIN c USING (x) ORDER BY 1",
        "SELECT x FROM a FULL JOIN b USING (x) JOIN c USING (x) ORDER BY 1",
        "SELECT x FROM a RIGHT JOIN b USING (x) NATURAL JOIN c ORDER BY 1",
    ] {
        let why = xs(sql).await.unwrap_err();
        assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
        assert!(why.contains("join with ON"), "{sql}: {why}");
    }
    // An outer join after one is rewritten on the merged column too.
    let sql = "SELECT x FROM a FULL JOIN b USING (x) FULL JOIN c USING (x) ORDER BY 1";
    let all = ["both", "c_only", "left_only", "right_only"];
    assert_eq!(xs(sql).await, Ok(all.map(String::from).to_vec()));

    // A join USING a column that isn't the merged one is answered, as
    // Postgres answers it: b's y is the only y left of c.
    let sql = "SELECT x, y FROM a RIGHT JOIN b USING (x) JOIN c USING (y) ORDER BY 1";
    let said = [("x", TEXT_OID, -1), ("y", INT4_OID, -1)];
    let mut local = described(local(sql, MEMORY), &said);
    local.ask().await;
    let x = [("x", TEXT_OID, -1)];
    let b = [("x", TEXT_OID, -1), ("y", INT4_OID, -1)];
    let c = [("y", INT4_OID, -1)];
    reply(&mut local, [columns(&x), columns(&b), columns(&c)]).unwrap();
    for (_, read) in local.ask().await {
        let rows: &[&str] = if read.contains("\"a\"") {
            &["left_only", "both"]
        } else if read.contains("\"b\"") {
            &["both|1", "right_only|2"]
        } else {
            &["1", "2", "3"]
        };
        reply(&mut local, rows.iter().map(|x| row(x))).unwrap();
    }
    assert!(local.ask().await.is_empty());
    let (_, rows) = answer(&mut local).await.unwrap();
    assert_eq!(rows, ["both|1", "right_only|2"]);
}

#[tokio::test]
async fn a_name_in_a_subquery_is_not_the_merged_column() {
    // The answer of a statement over a, b and c, each with a column x,
    // and d, with a column y.
    async fn xs(sql: &str) -> Result<Vec<String>, String> {
        let x = [("x", TEXT_OID, -1)];
        let mut local = described(local(sql, MEMORY), &x);
        local.ask().await;
        let tables = ["a", "b", "c", "d"].into_iter();
        let tables = tables.filter(|table| sql.contains(&format!(" {table} ")));
        let y = [("y", TEXT_OID, -1)];
        let cols = tables.map(|table| columns(if table == "d" { &y } else { &x }));
        reply(&mut local, cols.collect::<Vec<_>>())?;
        for (_, read) in local.ask().await {
            let rows: &[&str] = if read.contains("\"a\"") {
                &["left_only", "both"]
            } else if read.contains("\"b\"") {
                &["both", "right_only"]
            } else if read.contains("\"c\"") {
                &["both", "right_only", "c_only"]
            } else {
                &["right_only"]
            };
            reply(&mut local, rows.iter().map(|x| row(x)))?;
        }
        local.ask().await;
        answer(&mut local).await.map(|(_, rows)| rows)
    }
    let both = ["both".to_string(), "right_only".to_string()];
    // Postgres reads x in the subquery as c's, so every row passes. Read
    // as b.x, no row would pass, as no row of b has 'c_only'.
    let sql = "SELECT x FROM a RIGHT JOIN b USING (x) \
               WHERE EXISTS (SELECT 1 FROM c WHERE x = 'c_only') ORDER BY 1";
    assert_eq!(xs(sql).await.as_deref(), Ok(&both[..]));

    // One that means the merged column fails, rather than answer with
    // one side's.
    let sql = "SELECT x FROM a RIGHT JOIN b USING (x) \
               WHERE EXISTS (SELECT 1 FROM d WHERE d.y = x) ORDER BY 1";
    let why = xs(sql).await.unwrap_err();
    assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");

    // A subquery that doesn't use the name is answered.
    let sql = "SELECT x FROM a RIGHT JOIN b USING (x) WHERE x IN (SELECT y FROM d ) ORDER BY 1";
    assert_eq!(xs(sql).await, Ok(vec!["right_only".into()]));
    let sql = "SELECT x FROM a RIGHT JOIN b USING (x) \
               WHERE (SELECT max(y) FROM d ) = 'right_only' ORDER BY 1";
    assert_eq!(xs(sql).await.as_deref(), Ok(&both[..]));
}

/// A function that takes a while, and keeps the names of the threads
/// that plan and run it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Slow {
    signature: Signature,
}

static SLOW_THREADS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn this_thread() -> String {
    std::thread::current()
        .name()
        .unwrap_or_default()
        .to_string()
}

impl ScalarUDFImpl for Slow {
    fn name(&self) -> &str {
        "slow"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        SLOW_THREADS.lock().push(this_thread());
        Ok(arg_types[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        SLOW_THREADS.lock().push(this_thread());
        std::thread::sleep(std::time::Duration::from_millis(300));
        Ok(args.args[0].clone())
    }
}

#[tokio::test]
async fn a_slow_statement_runs_apart_from_the_clients_runtime() {
    let sql = "SELECT slow(id) AS id FROM t";
    let mut local = described(local(sql, MEMORY), &[("id", INT8_OID, -1)]);
    let slow = Slow {
        signature: Signature::any(1, Volatility::Volatile),
    };
    local.context.register_udf(ScalarUDF::from(slow));
    local.ask().await;
    reply(&mut local, [columns(&T)]).unwrap();
    for _ in local.ask().await {
        reply(&mut local, [row("1")]).unwrap();
    }

    // This test's runtime has one thread: another task of it goes on
    // while the statement runs, as it couldn't if the statement ran on it.
    let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let ticking = ticks.clone();
    let ticker = tokio::spawn(async move {
        loop {
            ticking.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    });
    assert_eq!(local.ask().await, []);
    let (_, rows) = answer(&mut local).await.unwrap();
    ticker.abort();
    assert_eq!(rows, ["1", "1", "1"]);
    assert!(ticks.load(Ordering::Relaxed) > 10, "{ticks:?}");
    let threads = SLOW_THREADS.lock().clone();
    assert!(threads.len() >= 2, "{threads:?}");
    assert!(
        threads.iter().all(|name| name == ENGINE_THREAD),
        "{threads:?}"
    );
}

#[tokio::test]
async fn a_table_sharded_in_one_schema_and_not_another_is_refused() {
    let tables = [("public.t", true), ("archive.t", false)];
    let schema = Schema {
        sharded: tables
            .map(|(table, sharded)| (table.to_string(), sharded))
            .into(),
        ..Default::default()
    };
    let sql = "SELECT count(*) AS n FROM t";
    let local = Local::new(sql, Arc::new(schema), 3, MEMORY, 0).unwrap();
    let mut local = described(local, &[("n", INT8_OID, -1)]);
    local.ask().await;
    let why = reply(&mut local, [columns(&T)]).unwrap_err();
    assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
    assert!(why.contains("name its schema"), "{why}");
}

#[tokio::test]
async fn select_star_over_a_right_or_full_join_using_is_refused() {
    let cols = [("id", INT4_OID, -1), ("tag", TEXT_OID, -1)];
    for join in ["RIGHT", "FULL"] {
        let sql = format!("SELECT * FROM a {join} JOIN b USING (tag)");
        let said = [
            ("tag", TEXT_OID, -1),
            ("id", INT4_OID, -1),
            ("id", INT4_OID, -1),
        ];
        let mut local = described(local(&sql, MEMORY), &said);
        local.ask().await;
        reply(&mut local, [columns(&cols), columns(&cols)]).unwrap();
        assert_eq!(local.ask().await, []);
        let why = answer(&mut local).await.unwrap_err();
        assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
        assert!(why.contains("list the columns"), "{why}");
    }
}

#[tokio::test]
async fn a_uuid_is_compared_in_any_of_its_spellings() {
    let uuid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    // The ids of the rows the statement returns, bound with `params`.
    async fn ids(sql: &str, params: &[(i16, Option<&[u8]>)]) -> Result<Vec<String>, String> {
        let table = [("id", INT8_OID, -1), ("u", UUID_OID, -1)];
        let said = [("id", INT8_OID, -1)];
        let mut local = match params.is_empty() {
            true => described(local(sql, MEMORY), &said),
            false => bound(sql, params, &[], &[UUID_OID], &said, 0),
        };
        local.ask().await;
        reply(&mut local, [columns(&table)]).unwrap();
        for (shard, read) in local.ask().await {
            // A shard is asked for the uuid as it writes them.
            assert!(!read.contains("A0EE"), "{read}");
            let rows = match shard {
                0 => vec![row("1|a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")],
                _ => vec![row(&format!(
                    "{}|{}",
                    shard + 1,
                    "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
                ))],
            };
            reply(&mut local, rows)?;
        }
        local.ask().await;
        match params.is_empty() {
            true => answer(&mut local).await.map(|(_, rows)| rows),
            false => values(&mut local).await.map(|rows| {
                let id = |row: &Vec<Option<Bytes>>| {
                    String::from_utf8(row[0].as_ref().unwrap().to_vec()).unwrap()
                };
                rows.iter().map(id).collect()
            }),
        }
    }

    let upper = uuid.to_uppercase();
    let braced = format!("{{{}}}", uuid.replace('-', ""));
    for spelling in [uuid, upper.as_str(), braced.as_str()] {
        for sql in [
            format!("SELECT id FROM t WHERE u = '{spelling}' ORDER BY id"),
            format!("SELECT id FROM t WHERE '{spelling}' = u ORDER BY id"),
            format!("SELECT id FROM t WHERE u IN ('{spelling}') ORDER BY id"),
        ] {
            assert_eq!(ids(&sql, &[]).await, Ok(vec!["1".into()]), "{sql}");
        }
        let sql = format!("SELECT id FROM t WHERE u <> '{spelling}' ORDER BY id");
        assert_eq!(
            ids(&sql, &[]).await,
            Ok(vec!["2".into(), "3".into()]),
            "{sql}"
        );
        let sql = "SELECT id FROM t WHERE u = $1 ORDER BY id";
        let params = [(0, Some(spelling.as_bytes()))];
        assert_eq!(ids(sql, &params).await, Ok(vec!["1".into()]), "{spelling}");
    }

    // Postgres reads a uuid with a hyphen after any group of four
    // digits but the last, in braces or not, and nothing else.
    let hyphens = "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11";
    for spelling in [hyphens, &format!("{{{uuid}}}")] {
        let sql = format!("SELECT id FROM t WHERE u = '{spelling}' ORDER BY id");
        assert_eq!(ids(&sql, &[]).await, Ok(vec!["1".into()]), "{sql}");
    }
    let invalid = |why: &str| why.starts_with(&with_sqlstate(INVALID_TEXT, ""));
    for spelling in [
        "zzz",
        &format!(" {uuid}"),
        &format!("{uuid} "),
        "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
        "a0eebc9-99c0b-4ef8-bb6d-6bb9bd380a11",
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
        "-a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
    ] {
        let sql = format!("SELECT id FROM t WHERE u = '{spelling}'");
        let why = ids(&sql, &[]).await.unwrap_err();
        assert!(invalid(&why), "{sql}: {why}");
        assert!(why.contains("invalid input syntax for type uuid"), "{why}");
    }

    // The column cast to text is compared as text, as Postgres does:
    // only a literal written as a shard writes it matches.
    for sql in [
        format!("SELECT id FROM t WHERE u::text = '{upper}'"),
        format!("SELECT id FROM t WHERE lower(u::text) = '{upper}'"),
        "SELECT id FROM t WHERE u::text = 'zzz'".to_string(),
    ] {
        assert_eq!(ids(&sql, &[]).await, Ok(vec![]), "{sql}");
    }
    let sql = format!("SELECT id FROM t WHERE lower(u::text) = '{uuid}'");
    assert_eq!(ids(&sql, &[]).await, Ok(vec!["1".into()]));

    // DataFusion drops the cast to text, and a shard would read text
    // compared with the bare column as a uuid: it's asked for no
    // comparison of the column with text that isn't a uuid as it
    // writes them, and none with LIKE.
    async fn reads(sql: &str, params: &[(i16, Option<&[u8]>)]) -> Vec<String> {
        let table = [("id", INT8_OID, -1), ("u", UUID_OID, -1)];
        let said = [("id", INT8_OID, -1)];
        let mut local = match params.is_empty() {
            true => described(local(sql, MEMORY), &said),
            false => bound(sql, params, &[], &[UUID_OID], &said, 0),
        };
        local.ask().await;
        reply(&mut local, [columns(&table)]).unwrap();
        local
            .ask()
            .await
            .into_iter()
            .map(|(_, read)| read)
            .collect()
    }
    for sql in [
        "SELECT id FROM t WHERE u::text = 'zzz'".to_string(),
        "SELECT id FROM t WHERE u::text IN ('zzz')".to_string(),
        "SELECT id FROM t WHERE u::text <> 'zzz'".to_string(),
        "SELECT id FROM t WHERE u::text LIKE 'a0ee%'".to_string(),
        format!("SELECT id FROM t WHERE u::text = '{upper}'"),
        format!("SELECT id FROM t WHERE u::text IN ('{uuid}', 'zzz')"),
    ] {
        let reads = reads(&sql, &[]).await;
        assert!(!reads.is_empty(), "{sql}");
        for read in reads {
            assert!(!read.contains("WHERE"), "{sql}: {read}");
        }
    }
    // A uuid as a shard writes it is still asked of the shard, so that
    // it sends only the rows that have it.
    let other = "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    let param = [(0, Some(upper.as_bytes()))];
    for (sql, params, uuids) in [
        (
            format!("SELECT id FROM t WHERE u::text = '{uuid}'"),
            &[][..],
            &[uuid][..],
        ),
        (format!("SELECT id FROM t WHERE u = '{uuid}'"), &[], &[uuid]),
        (
            format!("SELECT id FROM t WHERE u = '{upper}'"),
            &[],
            &[uuid],
        ),
        ("SELECT id FROM t WHERE u = $1".to_string(), &param, &[uuid]),
        (
            format!("SELECT id FROM t WHERE u IN ('{uuid}', '{other}')"),
            &[],
            &[uuid, other],
        ),
    ] {
        let reads = reads(&sql, params).await;
        assert!(!reads.is_empty(), "{sql}");
        for read in reads {
            assert!(
                read.contains(" WHERE (") && read.contains("(\"u\" "),
                "{sql}: {read}"
            );
            for uuid in uuids {
                assert!(read.contains(&format!("'{uuid}'")), "{sql}: {read}");
            }
        }
    }

    // An expression that keeps the uuid type, compared with a uuid not
    // written as a shard writes it, is refused.
    let unsupported = |why: &str| why.starts_with(&with_sqlstate(UNSUPPORTED, ""));
    for sql in [
        format!("SELECT id FROM t WHERE coalesce(u, u) = '{upper}'"),
        format!("SELECT id FROM t WHERE nullif(u, u) = '{upper}'"),
        format!("SELECT id FROM t WHERE CASE WHEN id > 0 THEN u END = '{upper}'"),
    ] {
        let why = ids(&sql, &[]).await.unwrap_err();
        assert!(unsupported(&why), "{sql}: {why}");
    }
}

#[tokio::test]
async fn no_more_statements_run_at_once_than_there_are_slots() {
    let sql = "SELECT id FROM t ORDER BY id";
    let slots = Arc::<Slots>::default();
    let with_slots = |slots: &Arc<Slots>| {
        let mut local = described(local(sql, MEMORY), &[("id", INT8_OID, -1)]);
        local.slots = slots.clone();
        local
    };
    // All but one of the slots the config allows are taken.
    let limit = crate::config::get_scatter_query_concurrency();
    let taken: Vec<_> = (1..limit).map(|_| slots.take(limit).unwrap()).collect();
    let mut first = with_slots(&slots);
    assert_eq!(first.ask().await.len(), 1);

    // While the first runs, a second fails before a shard is asked.
    let mut second = with_slots(&slots);
    assert_eq!(second.ask().await, []);
    let why = answer(&mut second).await.unwrap_err();
    assert!(why.starts_with(&with_sqlstate(ENGINE_BUSY, "")), "{why}");
    assert!(why.contains("scatter_query_concurrency"), "{why}");

    // Once the first is done, another runs.
    drop(first);
    let mut third = with_slots(&slots);
    assert_eq!(third.ask().await.len(), 1);
    drop((taken, third));

    // A reload that raises the limit counts for the next statement.
    let one = slots.take(1).unwrap();
    assert!(slots.take(1).is_none());
    let two = slots.take(2).unwrap();

    // One that lowers it lets those running end, and no other start
    // until fewer than it are running.
    assert!(slots.take(1).is_none());
    drop(one);
    assert!(slots.take(1).is_none());
    drop(two);
    assert!(slots.take(1).is_some());
}

#[tokio::test]
async fn the_memory_of_a_reply_counts_what_its_text_becomes() {
    // The rows of a table that isn't sharded, from one shard: 1000 rows
    // of 20 bytes, whose ids take 8 bytes each once they're numbers.
    async fn read(memory: usize) -> Result<usize, String> {
        let sql = "SELECT id FROM n";
        let mut local = described(local(sql, memory), &[("id", INT8_OID, -1)]);
        local.ask().await;
        reply(&mut local, [columns(&[("id", INT8_OID, -1)])])?;
        assert_eq!(local.ask().await.len(), 1);
        reply(&mut local, (0..1000).map(|_| row("123456789")))?;
        local.ask().await;
        Ok(answer(&mut local).await?.1.len())
    }
    let too_much = with_sqlstate(
        LIMIT_EXCEEDED,
        "the statement takes more memory in pgcat than scatter_memory_limit allows",
    );
    assert_eq!(read(25_000).await, Err(too_much));
    assert_eq!(read(30_000).await, Ok(1000));
}

#[test]
fn canonical_numeric_normalizes_for_equality() {
    for (input, want) in [
        ("0", "0"),
        ("-0.00", "0"),
        ("0.0000", "0"),
        ("1", "1"),
        ("1.00", "1"),
        ("001.0", "1"),
        ("+1.2500", "1.25"),
        ("-0.00000100", "-0.000001"),
        ("NaN", "NaN"),
        ("Infinity", "Infinity"),
        ("-Infinity", "-Infinity"),
    ] {
        assert_eq!(canonical_numeric(input), want, "input={input}");
    }
}
