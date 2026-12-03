//! This query router plugin will check if the user can access a particular
//! table as part of their query. If they can't, the query will not be routed.
//!
//! The check goes by name: a statement is refused if it names a forbidden
//! table as a relation it reads or writes, or as the table of DDL, a
//! privilege, a comment, a trigger, a foreign key, `LIKE`, `SELECT INTO`,
//! `TABLE t` or a rename. It doesn't follow objects that already exist on the
//! server. A view, a parent table or partition tree, a function, a rule or a
//! trigger that reaches a forbidden table is used by its own name, so a
//! statement naming only it is allowed. Neither does it read names inside
//! strings: a foreign table's `OPTIONS (table_name '...')`, `dblink` or
//! `table_to_xml`/`query_to_xml`, nor a function body given as a string, which
//! is refused instead while pgcat requires parsing (`plugins_require_parse`, or
//! a process-wide plugin) and forwarded otherwise. Block those on the server,
//! with privileges, if they matter.

use async_trait::async_trait;

use crate::{
    errors::Error,
    plugins::{Plugin, PluginOutput},
    query_router::QueryRouter,
    sql::{self, ast, Statement},
};

use log::debug;

pub struct TableAccess<'a> {
    pub enabled: bool,
    pub tables: &'a Vec<String>,
}

#[async_trait]
impl<'a> Plugin for TableAccess<'a> {
    async fn run(
        &mut self,
        query_router: &QueryRouter,
        ast: &Vec<Statement>,
    ) -> Result<PluginOutput, Error> {
        // With no table listed, there's nothing to refuse.
        if !self.enabled || self.tables.is_empty() {
            return Ok(PluginOutput::Allow);
        }

        // Every relation, wherever a statement names one.
        let mut relations = Relations {
            tables: self.tables,
            forbidden: None,
        };
        sql::walk(ast, &mut relations);

        let mut statements = Vec::new();
        for statement in ast {
            with_held(statement, &mut statements);
        }
        let listed = || {
            let mut names = statements.iter().copied().flat_map(listed_tables);
            names.find(|name| self.tables.iter().any(|table| table == name))
        };

        if let Some(table) = relations.forbidden.or_else(listed) {
            debug!("Blocking access to table \"{}\"", table);

            return Ok(PluginOutput::Deny(format!(
                "permission for table \"{}\" denied",
                table
            )));
        }

        // A VACUUM without a table processes every table, and a GRANT or
        // REVOKE on all tables in a schema every table there: listed ones
        // too.
        if let Some(every) = statements.iter().copied().find_map(every_table) {
            debug!("Blocking {}", every);

            return Ok(PluginOutput::Deny(format!(
                "permission for {} denied",
                every
            )));
        }

        // A function body given as a string isn't parsed, so the tables it
        // names can't be checked. One given as SQL (`BEGIN ATOMIC`, `RETURN`)
        // is, above. The refusal comes with plugins_require_parse. Without
        // it, table access checks names only.
        if statements.iter().copied().any(has_string_body) && query_router.plugins_require_parse() {
            debug!("Blocking a function body given as a string");

            return Ok(PluginOutput::Deny(
                "permission for a function body given as a string denied".into(),
            ));
        }

        Ok(PluginOutput::Allow)
    }
}

/// Finds the first listed table among the relations of a walk. The parser
/// reads a relation's name wherever the grammar has one (`FROM`, the target
/// of a write or of DDL, `LIKE`, `REFERENCES`, `INHERITS`, a partition, a
/// trigger's table, `SELECT INTO`, `TABLE t`) as a `RangeVar`, already folded
/// to lower case unless it was quoted.
struct Relations<'t> {
    tables: &'t [String],
    forbidden: Option<&'t str>,
}

impl sql::Visitor for Relations<'_> {
    fn text(&mut self, node: &'static str, field: &'static str, value: &str) {
        if (node, field) == ("RangeVar", "relname") && self.forbidden.is_none() {
            let mut tables = self.tables.iter();
            self.forbidden = tables.find(|table| *table == value).map(String::as_str);
        }
    }
}

/// A statement, and the statements it holds that the checks below apply to:
/// the SQL body of a function or procedure, and the elements of a
/// `CREATE SCHEMA`. Queries hold no such statement.
pub(crate) fn with_held<'s>(statement: &'s Statement, statements: &mut Vec<&'s Statement>) {
    statements.push(statement);
    let held = match statement {
        Statement::List(list) => list.items.as_slice(),
        Statement::CreateSchemaStmt(schema) => schema.schema_elts.as_slice(),
        Statement::CreateFunctionStmt(function) => match &function.sql_body {
            Some(body) => std::slice::from_ref(&**body),
            None => &[],
        },
        _ => &[],
    };
    for statement in held.iter().filter_map(|node| node.node.as_ref()) {
        with_held(statement, statements);
    }
}

/// The tables a statement names that aren't relations in its tree, but parts
/// of a name:
///
/// - the objects a `DROP`, `COMMENT ON`, `SECURITY LABEL` or
///   `ALTER EXTENSION ... ADD/DROP` names, for kinds that share the namespace
///   of tables, and the table of a column, trigger, rule, policy or
///   constraint they name;
/// - the new name a relation is renamed to;
/// - the table of the column a sequence is `OWNED BY`.
pub(crate) fn listed_tables(statement: &Statement) -> Vec<&str> {
    let (kind, names): (i32, Vec<&ast::Node>) = match statement {
        Statement::DropStmt(drop) => (drop.remove_type, drop.objects.iter().collect()),
        Statement::CommentStmt(comment) => (
            comment.objtype,
            comment.object.iter().map(|name| &**name).collect(),
        ),
        Statement::SecLabelStmt(label) => (
            label.objtype,
            label.object.iter().map(|name| &**name).collect(),
        ),
        Statement::AlterExtensionContentsStmt(alter) => (
            alter.objtype,
            alter.object.iter().map(|name| &**name).collect(),
        ),
        Statement::RenameStmt(rename) => {
            return match table_part(rename.rename_type) {
                Some(0) => vec![rename.newname.as_str()],
                _ => Vec::new(),
            }
        }
        Statement::CreateSeqStmt(ast::CreateSeqStmt { options, .. })
        | Statement::AlterSeqStmt(ast::AlterSeqStmt { options, .. }) => {
            let owners = options.iter().filter_map(|option| match &option.node {
                Some(Statement::DefElem(option)) if option.defname == "owned_by" => {
                    option.arg.as_deref()
                }
                _ => None,
            });
            (ast::ObjectType::ObjectColumn as i32, owners.collect())
        }
        _ => return Vec::new(),
    };
    let Some(part) = table_part(kind) else {
        return Vec::new();
    };
    names
        .into_iter()
        .filter_map(|name| match &name.node {
            Some(Statement::List(parts)) => match &parts.items.iter().rev().nth(part)?.node {
                Some(Statement::String(part)) => Some(part.sval.as_str()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Where the table is in the name of an object of this kind, counted from the
/// name's end: last for the kinds that share the namespace of tables, and
/// before the own name of a column, trigger, rule, policy or constraint.
/// `None` for the kinds that name no table.
fn table_part(kind: i32) -> Option<usize> {
    use ast::ObjectType::*;

    match ast::ObjectType::try_from(kind).ok()? {
        ObjectTable | ObjectForeignTable | ObjectView | ObjectMatview | ObjectIndex
        | ObjectSequence => Some(0),
        ObjectColumn | ObjectTrigger | ObjectRule | ObjectPolicy | ObjectTabconstraint => Some(1),
        _ => None,
    }
}

/// What a statement processes every table with, if it does: a VACUUM
/// without a table, or a GRANT or REVOKE on all tables in a schema.
fn every_table(statement: &Statement) -> Option<&'static str> {
    match statement {
        Statement::VacuumStmt(vacuum) if vacuum.is_vacuumcmd && vacuum.rels.is_empty() => {
            Some("VACUUM of every table")
        }
        Statement::GrantStmt(grant)
            if grant.targtype == ast::GrantTargetType::AclTargetAllInSchema as i32
                && grant.objtype == ast::ObjectType::ObjectTable as i32 =>
        {
            Some(if grant.is_grant {
                "GRANT on every table in a schema"
            } else {
                "REVOKE on every table in a schema"
            })
        }
        _ => None,
    }
}

/// Whether a statement creates a function or procedure with anything but a
/// `RETURN` or `BEGIN ATOMIC` body. Those two are parsed, and their tables
/// are checked like any statement's. Every other body is a string,
/// `AS 'body'` or `AS $$body$$`, in any language, an object file's too.
/// A `DO` block's is as well: a client's query with one counts as not
/// parsed, but a plugin's rewrite can hold one.
fn has_string_body(statement: &Statement) -> bool {
    match statement {
        Statement::CreateFunctionStmt(function) => function.sql_body.is_none(),
        Statement::DoStmt(_) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRETS: &[&str] = &["secrets"];

    /// Whether table access refuses `sql` with only `secrets` listed.
    async fn refused(sql: &str) -> bool {
        refused_by(&QueryRouter::new(), SECRETS, sql).await
    }

    async fn refused_by(router: &QueryRouter, tables: &[&str], sql: &str) -> bool {
        let tables = tables.iter().map(|table| table.to_string()).collect();
        let mut plugin = TableAccess {
            enabled: true,
            tables: &tables,
        };
        let ast = sql::parse(sql).unwrap();
        matches!(
            plugin.run(router, &ast).await.unwrap(),
            PluginOutput::Deny(_)
        )
    }

    /// A router for a pool that sets plugins_require_parse.
    fn strict() -> QueryRouter {
        let mut router = QueryRouter::new();
        router.update_pool_settings(&crate::pool::PoolSettings {
            query_parser_enabled: true,
            plugins_require_parse: true,
            plugins: Some(crate::config::Plugins::default()),
            ..Default::default()
        });
        assert!(router.plugins_require_parse());
        router
    }

    #[tokio::test]
    async fn test_copy_of_a_forbidden_table_is_refused() {
        for sql in [
            "SELECT * FROM secrets",
            "COPY secrets TO STDOUT",
            "COPY public.secrets (a) TO STDOUT",
            "COPY (SELECT a FROM secrets) TO STDOUT",
        ] {
            assert!(refused(sql).await, "{}", sql);
        }
        assert!(!refused("COPY other TO STDOUT").await);
    }

    #[tokio::test]
    async fn test_string_function_bodies_are_refused_with_plugins_require_parse() {
        let strict = strict();
        let string_bodies = [
            "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM secrets $$",
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
            "CREATE OR REPLACE FUNCTION f() RETURNS int AS $body$ SELECT 1 $body$ LANGUAGE sql",
            "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$",
            "CREATE FUNCTION f() RETURNS int AS 'MODULE_PATHNAME', 'f' LANGUAGE c",
            "SELECT 1; CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
        ];
        for sql in string_bodies {
            assert!(refused_by(&strict, SECRETS, sql).await, "{}", sql);
            // Without plugins_require_parse, table access checks names only.
            assert!(!refused(sql).await, "{}", sql);
        }

        // A body given as SQL is checked by the tables it names, either way.
        for sql in [
            "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql \
             RETURN (SELECT count(*) FROM secrets)",
            "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql BEGIN ATOMIC \
             SELECT count(*) FROM secrets; END",
        ] {
            assert!(refused_by(&strict, SECRETS, sql).await, "{}", sql);
            assert!(refused(sql).await, "{}", sql);
        }

        for sql in [
            "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql \
             RETURN (SELECT count(*) FROM other)",
            "CREATE FUNCTION f() RETURNS bigint LANGUAGE sql BEGIN ATOMIC \
             SELECT count(*) FROM other; END",
            "CREATE PROCEDURE p() BEGIN ATOMIC SELECT 1; END",
        ] {
            assert!(!refused_by(&strict, SECRETS, sql).await, "{}", sql);
        }

        // Nothing to protect, nothing refused.
        let sql = "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'";
        assert!(!refused_by(&strict, &[], sql).await);
    }

    #[tokio::test]
    async fn test_only_sql_function_bodies_are_read() {
        // A function or procedure without a `RETURN` or `BEGIN ATOMIC` body,
        // or with no body at all, is refused as unread.
        let tables = vec!["secrets".to_string()];
        let mut plugin = TableAccess {
            enabled: true,
            tables: &tables,
        };
        let strict = strict();
        let refusal =
            PluginOutput::Deny("permission for a function body given as a string denied".into());

        for sql in [
            "CREATE PROCEDURE p() BEGIN ATOMIC SELECT 1; END",
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql RETURN 1",
        ] {
            let mut ast = sql::parse(sql).unwrap();
            assert_eq!(
                plugin.run(&strict, &ast).await.unwrap(),
                PluginOutput::Allow
            );

            let Statement::CreateFunctionStmt(function) = &mut ast[0] else {
                panic!("{:?}", ast);
            };
            function.sql_body = None;
            assert_eq!(plugin.run(&strict, &ast).await.unwrap(), refusal);
        }

        let block = sql::parse("DO $$ BEGIN DELETE FROM secrets; END $$").unwrap();
        assert_eq!(plugin.run(&strict, &block).await.unwrap(), refusal);
    }

    #[tokio::test]
    async fn test_vacuum_of_a_forbidden_table_is_refused() {
        for sql in [
            "VACUUM secrets",
            "VACUUM FULL secrets",
            "VACUUM FULL public.secrets",
            r#"VACUUM "secrets""#,
            r#"VACUUM FULL "public"."secrets""#,
            "VACUUM SECRETS",
            "SELECT 1; VACUUM secrets",
        ] {
            assert!(refused(sql).await, "{}", sql);
        }
        for sql in [
            "VACUUM other",
            "VACUUM FULL public.other",
            r#"VACUUM "SECRETS""#,
        ] {
            assert!(!refused(sql).await, "{}", sql);
        }
    }

    #[tokio::test]
    async fn test_vacuum_of_every_table_is_refused() {
        // Without a table, VACUUM processes every table, so it's refused
        // while any table is forbidden.
        for sql in [
            "VACUUM",
            "VACUUM FULL",
            "VACUUM;",
            "VACUUM VERBOSE",
            "VACUUM FULL FREEZE",
            "VACUUM analyze",
            "SELECT 1; VACUUM",
        ] {
            assert!(refused(sql).await, "{}", sql);
        }

        // A table named like an option is one when it's quoted.
        assert!(!refused(r#"VACUUM "verbose""#).await);

        assert!(!refused_by(&QueryRouter::new(), &[], "VACUUM FULL").await);
        // ANALYZE without a table only gathers statistics.
        assert!(!refused("ANALYZE").await);
        assert!(refused("ANALYZE secrets").await);
    }

    #[tokio::test]
    async fn test_names_outside_queries_are_checked() {
        for sql in [
            "DROP TABLE secrets",
            "DROP TABLE other, public.secrets",
            "DROP VIEW secrets",
            "DROP MATERIALIZED VIEW secrets",
            "DROP FOREIGN TABLE secrets",
            "GRANT SELECT ON secrets TO r",
            "GRANT SELECT ON TABLE public.secrets TO r",
            "REVOKE ALL ON secrets FROM r",
            "COMMENT ON TABLE secrets IS 'x'",
            "COMMENT ON COLUMN secrets.secret IS 'x'",
            "COMMENT ON COLUMN public.secrets.secret IS 'x'",
            "CREATE TRIGGER t AFTER INSERT ON secrets FOR EACH ROW EXECUTE FUNCTION f()",
            "CREATE CONSTRAINT TRIGGER t AFTER INSERT ON other FROM secrets \
             FOR EACH ROW EXECUTE FUNCTION f()",
            "DROP TRIGGER t ON public.secrets",
            "CREATE TABLE c (LIKE secrets)",
            "CREATE TABLE c (id int REFERENCES secrets(id))",
            "CREATE TABLE c (id int CONSTRAINT k REFERENCES secrets)",
            "CREATE TABLE c (id int, FOREIGN KEY (id) REFERENCES secrets(id))",
            "ALTER TABLE c ADD CONSTRAINT k FOREIGN KEY (id) REFERENCES secrets(id)",
            "ALTER TABLE c ADD COLUMN x int REFERENCES secrets(id)",
            "SELECT 1 INTO secrets",
            "SELECT * INTO public.secrets FROM other",
            "WITH q AS (SELECT 1) SELECT * INTO secrets FROM q",
            "SELECT 1 INTO secrets UNION ALL SELECT 2",
            "ALTER TABLE other RENAME TO secrets",
            "ALTER TABLE IF EXISTS other RENAME TO secrets",
            "ALTER VIEW other RENAME TO secrets",
            "ALTER MATERIALIZED VIEW other RENAME TO secrets",
            "ALTER INDEX other RENAME TO secrets",
            // Postgres renames a table with ALTER INDEX too.
            "ALTER INDEX secrets RENAME TO other",
            "ALTER INDEX public.secrets RENAME TO other",
            // A LIKE after a column.
            "CREATE TABLE c (a int, LIKE secrets)",
            "CREATE TABLE c (a int, like public.secrets)",
            "CREATE FOREIGN TABLE c (LIKE secrets) SERVER s",
            "CREATE FOREIGN TABLE c (a int, LIKE public.secrets) SERVER s",
            // Nested statements.
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC \
             COPY secrets TO STDOUT; END",
            "CREATE PROCEDURE p() BEGIN ATOMIC VACUUM secrets; END",
            "CREATE RULE r AS ON INSERT TO other DO ALSO DELETE FROM secrets",
            "CREATE SCHEMA s CREATE VIEW v AS SELECT * FROM secrets",
            "EXPLAIN ANALYZE SELECT * FROM secrets",
            "PREPARE p AS SELECT * FROM secrets",
            "DECLARE c CURSOR FOR SELECT * FROM secrets",
            // Names that are parts of a list, not relations.
            "DROP INDEX secrets",
            "DROP SEQUENCE IF EXISTS secrets",
            "DROP RULE r ON secrets",
            "DROP POLICY p ON public.secrets",
            "COMMENT ON TRIGGER t ON secrets IS 'x'",
            "COMMENT ON CONSTRAINT k ON secrets IS 'x'",
            "COMMENT ON POLICY p ON secrets IS 'x'",
            "SECURITY LABEL ON TABLE secrets IS 'x'",
            "SECURITY LABEL ON COLUMN secrets.secret IS 'x'",
            "ALTER EXTENSION e ADD TABLE secrets",
            "ALTER EXTENSION e DROP TABLE public.secrets",
            "CREATE SEQUENCE s OWNED BY secrets.id",
            "ALTER SEQUENCE s OWNED BY public.secrets.id",
            "CREATE SCHEMA s CREATE SEQUENCE q OWNED BY secrets.id",
            // Statements the old parser didn't read.
            "TRUNCATE other, secrets",
            "LOCK TABLE secrets",
            "CLUSTER secrets",
            "REINDEX TABLE secrets",
            "REFRESH MATERIALIZED VIEW secrets",
            "CREATE STATISTICS s ON a, b FROM secrets",
            "CREATE POLICY p ON secrets USING (true)",
            "ALTER PUBLICATION p ADD TABLE secrets",
            "ALTER TABLE other ATTACH PARTITION secrets FOR VALUES IN (1)",
            "ALTER TABLE other INHERIT secrets",
            "CREATE TABLE c () INHERITS (secrets)",
            "CREATE TABLE c PARTITION OF secrets FOR VALUES IN (1)",
            "MERGE INTO other USING secrets ON true WHEN MATCHED THEN DELETE",
            "SELECT * FROM other WHERE EXISTS (SELECT 1 FROM secrets)",
            "SELECT (SELECT max(id) FROM secrets)",
            "INSERT INTO other SELECT * FROM secrets",
            "UPDATE other SET a = 1 FROM secrets",
            "DELETE FROM other USING secrets",
            "SELECT * FROM other FOR UPDATE OF secrets",
            // A relation takes the name, whatever its kind.
            "CREATE SEQUENCE secrets",
            "CREATE TABLE secrets (a int)",
            "CREATE VIEW secrets AS SELECT 1",
            "CREATE SCHEMA s GRANT SELECT ON ALL TABLES IN SCHEMA public TO r",
            "CREATE PROCEDURE p() BEGIN ATOMIC DROP TABLE secrets; END",
            // These reach every table in the schema, in any schema: the
            // forbidden names have none. A REVOKE is refused like a GRANT.
            "GRANT SELECT ON ALL TABLES IN SCHEMA public TO r",
            "GRANT SELECT ON ALL TABLES IN SCHEMA other_schema TO r",
            "REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM r",
            "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC",
            "REVOKE SELECT ON secrets FROM r",
        ] {
            assert!(refused(sql).await, "{}", sql);
        }

        // Other names, and the same name for objects outside the namespace of
        // tables, a column or a role, aren't.
        for sql in [
            "DROP TABLE other",
            "DROP ROLE secrets",
            "GRANT SELECT ON other TO secrets",
            "COMMENT ON SCHEMA secrets IS 'x'",
            "COMMENT ON COLUMN other.secrets IS 'x'",
            "CREATE TABLE c (LIKE other)",
            "CREATE TABLE c (id int REFERENCES other(id))",
            "SELECT 1 INTO other",
            "ALTER TABLE other RENAME TO another",
            "ALTER INDEX other RENAME TO another",
            "CREATE TABLE c (a int, LIKE other)",
            // A column named "like", of a type named as the table.
            r#"CREATE TABLE c (a int, "like" secrets)"#,
            "CREATE FOREIGN TABLE c (LIKE other) SERVER s",
            r#"CREATE FOREIGN TABLE c (a int, "like" secrets) SERVER s"#,
            // Not the table, though they share its name.
            "CREATE INDEX secrets ON other (a)",
            "GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO r",
            "DROP FUNCTION secrets()",
            "DROP SCHEMA secrets",
            "DROP TRIGGER secrets ON other",
            "COMMENT ON TRIGGER secrets ON other IS 'x'",
            "ALTER TABLE other RENAME COLUMN a TO secrets",
            "ALTER SEQUENCE s OWNED BY other.secrets",
            "ALTER SEQUENCE s OWNED BY NONE",
            "SELECT secrets FROM other",
            "SELECT 'secrets'",
            "SELECT * FROM other AS secrets",
            "NOTIFY secrets",
        ] {
            assert!(!refused(sql).await, "{}", sql);
        }
    }

    #[tokio::test]
    async fn test_like_of_a_table_named_as_a_type_is_refused() {
        let tables = ["json", "text", "timestamptz"];
        for sql in [
            "CREATE TABLE c (a int, LIKE json)",
            "CREATE TABLE c (a int, LIKE text)",
            "CREATE TABLE c (a int, like JSON)",
            "CREATE FOREIGN TABLE c (a int, LIKE timestamptz) SERVER s",
        ] {
            assert!(
                refused_by(&QueryRouter::new(), &tables, sql).await,
                "{}",
                sql
            );
        }
        // A quoted "like" is a column, and a column of a type isn't a table.
        for sql in [
            r#"CREATE TABLE c (a int, "like" json)"#,
            "CREATE TABLE c (a json, b text, c timestamptz)",
        ] {
            assert!(
                !refused_by(&QueryRouter::new(), &tables, sql).await,
                "{}",
                sql
            );
        }
    }

    #[tokio::test]
    async fn test_table_command_is_checked() {
        // `TABLE t` reads t. Nested queries are visited on their own.
        for sql in [
            "WITH x AS (TABLE secrets) SELECT * FROM x",
            "CREATE TABLE c AS TABLE secrets",
            "SELECT * FROM other WHERE id IN (TABLE secrets)",
            "SELECT * FROM other WHERE id IN (TABLE public.secrets)",
            r#"WITH x AS (TABLE "secrets") SELECT * FROM x"#,
            "SELECT * FROM (TABLE secrets) s",
            "SELECT 1 UNION TABLE secrets",
        ] {
            assert!(refused(sql).await, "{}", sql);
        }
        for sql in [
            "WITH x AS (TABLE other) SELECT * FROM x",
            "CREATE TABLE c AS TABLE other",
            r#"WITH x AS (TABLE "SECRETS") SELECT * FROM x"#,
        ] {
            assert!(!refused(sql).await, "{}", sql);
        }
    }

    #[tokio::test]
    async fn test_every_table_grants_are_refused_only_with_a_forbidden_table() {
        for sql in [
            "GRANT SELECT ON ALL TABLES IN SCHEMA public TO r",
            "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC",
        ] {
            assert!(!refused_by(&QueryRouter::new(), &[], sql).await, "{}", sql);
        }
    }

    #[test]
    fn test_table_access_struct_creation() {
        let tables = vec!["secret_table".to_string()];
        let ta = TableAccess {
            enabled: true,
            tables: &tables,
        };
        assert!(ta.enabled);
        assert_eq!(ta.tables.len(), 1);
    }

    #[test]
    fn test_table_access_disabled() {
        let tables = vec!["secret_table".to_string()];
        let ta = TableAccess {
            enabled: false,
            tables: &tables,
        };
        assert!(!ta.enabled);
    }

    #[test]
    fn test_table_access_with_multiple_tables() {
        let tables = vec![
            "users".to_string(),
            "passwords".to_string(),
            "secrets".to_string(),
        ];
        let ta = TableAccess {
            enabled: true,
            tables: &tables,
        };
        assert_eq!(ta.tables.len(), 3);
        assert!(ta.tables.contains(&"users".to_string()));
        assert!(ta.tables.contains(&"passwords".to_string()));
        assert!(ta.tables.contains(&"secrets".to_string()));
    }

    #[test]
    fn test_table_access_empty_tables() {
        let tables: Vec<String> = vec![];
        let ta = TableAccess {
            enabled: true,
            tables: &tables,
        };
        assert!(ta.tables.is_empty());
    }
}
