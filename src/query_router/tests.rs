//! Unit tests for core query routing, read/write inference, custom commands,
//! shape-based route caching, and database-activity routing.

use super::*;
use crate::config::PoolMode;
use crate::messages::simple_query;
use crate::sharding::ShardingFunction;
use bytes::BufMut;
use serial_test::serial;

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
pub(super) fn splitting() -> QueryRouter {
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
        0, 1, 2, 3, 3, 3, 3, 4, 5, 5, 5, 6, 0, 1, 2, 3, 3, 3, 3, 4, 5, 5, 5, 0, 1, 5, 0, 1, 0, 3,
        3, 3, 5,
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

pub(super) fn parse_message(name: &str, query: &str, param_types: &[i32]) -> BytesMut {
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
pub(super) fn message_with(code: u8, body: &[u8], extra: i32) -> BytesMut {
    let mut message = BytesMut::from(&[code][..]);
    message.put_i32(body.len() as i32 + 4 + extra);
    message.put(body);
    message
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
