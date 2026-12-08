//! Unit tests for sharding-key extraction, `Bind` parameter reading,
//! multi-row `INSERT` splitting, tenant pinning, and scatter planning.

use super::tests::{message_with, splitting};
use super::*;
use crate::config::DefaultShard;
use crate::messages::simple_query;
use crate::scatter::{self, Plan};
use crate::sharding::{Sharder, ShardingFunction};
use bytes::BufMut;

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
        auto_shard_fails("UPDATE ORDERS SET w_id = 3 WHERE O_ID = 3 AND O_D_ID = 3 AND W_ID = 5"),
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

    assert_eq!(
        auto_shard(
            "SELECT NO_O_ID FROM NEW_ORDER WHERE NO_D_ID = 7 AND W_ID = 5 AND NO_O_ID > 3 LIMIT 3"
        ),
        Some(2)
    );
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
        auto_shard("UPDATE ORDERS SET O_CARRIER_ID = 3 WHERE O_ID = 3 AND O_D_ID = 3 AND W_ID = 5"),
        Some(2)
    );

    assert_eq!(
        auto_shard("UPDATE ORDER_LINE SET OL_DELIVERY_D = 3 WHERE OL_O_ID = 3 AND OL_D_ID = 3 AND W_ID = 5"),
        Some(2)
    );

    assert_eq!(
        auto_shard(
            "SELECT SUM(OL_AMOUNT) FROM ORDER_LINE WHERE OL_O_ID = 3 AND OL_D_ID = 3 AND W_ID = 5"
        ),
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
    qr.pool_settings.sharding_key_regex = Some(Regex::new(r"/\* sharding_key: (.+?) \*/").unwrap());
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
    qr.pool_settings.sharding_key_regex = Some(Regex::new(r"/\* sharding_key: (.+?) \*/").unwrap());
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
    qr.pool_settings.sharding_key_regex = Some(Regex::new(r"/\* sharding_key: (\d+) \*/").unwrap());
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
    let route = |qr: &QueryRouter, sql: &str| qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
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
    let route = |qr: &QueryRouter, sql: &str| qr.route_of(&qr.parse(&simple_query(sql)).unwrap());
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
fn test_a_message_too_short_for_a_header_is_not_parsed() {
    let qr = scattering();
    for message in [BytesMut::new(), BytesMut::from(&b"Q\0\0"[..])] {
        assert!(qr.parse(&message).is_err(), "{message:?}");
        assert!(qr.rejects_unparsed(&message), "{message:?}");
    }
}
