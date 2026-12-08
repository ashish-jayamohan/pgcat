//! Unit tests for plugin execution, rewrite validation, table access gating,
//! and unparsed query rejection.

use super::tests::parse_message;
use super::*;
use crate::messages::simple_query;
use crate::plugins::{PluginContext, PluginOutput, PluginResult};
use bytes::BufMut;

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
        QueryRouter::merge_plugin_result(Ok(PluginOutput::Deny("no".into()).into()), &mut merged),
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
