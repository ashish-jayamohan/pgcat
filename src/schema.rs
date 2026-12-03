//! What a pool's database says about its tables, as far as sharding goes.
//! It's read from `pg_catalog` at startup and at every reload: DDL run on
//! the database in between isn't seen until then.

use std::collections::HashMap;

use crate::sharding::KeyType;

/// The tables of a pool's database.
#[derive(Debug, Default, PartialEq)]
pub struct Schema {
    /// Each table, as `schema.table`, with whether it's sharded: it has the
    /// sharding key. A table without it is omnisharded: every shard holds
    /// all of it.
    pub sharded: HashMap<String, bool>,
    /// The type of each column, as `schema.table.column`.
    pub types: HashMap<String, i32>,
}

/// The rows in the values of `Schema::query`'s reply, one row after another:
/// a table, a column of it, its type, and whether it's the sharding key.
/// A table without a column has one row all the same.
fn rows(values: &[String]) -> impl Iterator<Item = (&String, &str, &str, bool)> {
    values
        .chunks_exact(4)
        .map(|row| (&row[0], row[1].as_str(), row[2].as_str(), row[3] == "1"))
}

impl Schema {
    /// The query for each column of each table: its type, and whether it's
    /// the sharding key. A domain counts as the type it's made of. `key` is
    /// the pool's `automatic_sharding_key`: `table.column`, or `*.column`
    /// for the column of any table.
    pub fn query(key: &str) -> String {
        let key = key.to_lowercase().replace('\'', "''");
        let (table, column) = key.split_once('.').unwrap_or_default();
        format!(
            "SELECT n.nspname || '.' || c.relname, coalesce(a.attname, ''), \
             coalesce(nullif(t.typbasetype, 0), t.oid, 0), \
             (coalesce(lower(a.attname), '') = '{column}' \
             AND '{table}' IN ('*', lower(c.relname)))::int \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
             AND a.attnum > 0 AND NOT a.attisdropped \
             LEFT JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
             WHERE c.relkind IN ('r', 'p') \
             AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'"
        )
    }

    /// The schema in the values of `Schema::query`'s reply.
    pub fn new(values: &[String]) -> Schema {
        let mut schema = Schema::default();
        for (table, column, type_oid, key) in rows(values) {
            *schema.sharded.entry(table.clone()).or_default() |= key;
            if let Ok(type_oid) = type_oid.parse() {
                schema.types.insert(format!("{table}.{column}"), type_oid);
            }
        }
        schema
    }

    /// Each table a statement may name, with whether it's sharded. A name
    /// without a schema is that table of any schema, since the search path
    /// isn't known.
    fn named<'a>(
        &'a self,
        schema: &'a str,
        table: &'a str,
    ) -> impl Iterator<Item = (&'a String, bool)> + 'a {
        self.sharded.iter().filter_map(move |(name, sharded)| {
            let (its_schema, its_table) = name.split_once('.')?;
            let named = its_table == table && (schema.is_empty() || its_schema == schema);
            named.then_some((name, *sharded))
        })
    }

    /// Whether the table a statement names is sharded: `None` if it's
    /// sharded in one schema and not in another. A table the database
    /// didn't have when it was read isn't.
    pub fn is_sharded(&self, schema: &str, table: &str) -> Option<bool> {
        let mut named = self.named(schema, table).map(|(_, sharded)| sharded);
        let sharded = named.next().unwrap_or(false);
        named.all(|other| other == sharded).then_some(sharded)
    }

    /// Whether the table a statement names is omnisharded: one the database
    /// had when it was read, that every shard holds all of.
    pub fn is_omnisharded(&self, schema: &str, table: &str) -> bool {
        let mut named = self.named(schema, table).peekable();
        named.peek().is_some() && named.all(|(_, sharded)| !sharded)
    }

    /// The type of a column of the table a statement names. `None` if the
    /// database didn't have the column when it was read, or it's of one
    /// type in one schema and of another in another.
    pub fn type_of(&self, schema: &str, table: &str, column: &str) -> Option<i32> {
        let mut types = self
            .named(schema, table)
            .map(|(name, _)| self.types.get(&format!("{name}.{column}")));
        let first = types.next()??;
        types.all(|other| other == Some(first)).then_some(*first)
    }

    /// The tables whose sharding key isn't of the pool's `sharding_key_type`,
    /// in the values of `Schema::query`'s reply.
    pub fn mismatched(values: &[String], key_type: KeyType) -> Vec<&String> {
        rows(values)
            .filter(|(.., of, key)| *key && KeyType::of(of) != Some(key_type))
            .map(|(table, ..)| table)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reply for tables of one column, `id`: the sharding key, unless
    /// its type is 0, which no type is.
    fn values(rows: &[(&str, &str)]) -> Vec<String> {
        let row = |(table, key): &(&str, &str)| {
            let key = (*key != "0").then_some(("id", *key, "1"));
            let (column, of, key) = key.unwrap_or(("name", "25", "0"));
            [*table, column, of, key].map(str::to_string)
        };
        rows.iter().flat_map(row).collect()
    }

    #[test]
    fn tables_with_the_key_are_sharded() {
        let schema = Schema::new(&values(&[
            ("public.orders", "2950"),
            ("public.countries", "0"),
            ("billing.invoices", "1700"),
        ]));

        assert!(schema.sharded["public.orders"]);
        assert!(schema.sharded["billing.invoices"]);
        assert!(!schema.sharded["public.countries"]);
        assert_eq!(schema.sharded.len(), 3);
    }

    #[test]
    fn a_table_is_sharded_in_its_schema_or_in_all() {
        let schema = Schema::new(&values(&[
            ("public.orders", "20"),
            ("public.events", "20"),
            ("archive.events", "0"),
            ("public.countries", "0"),
        ]));

        for (table_schema, table, sharded) in [
            ("", "orders", Some(true)),
            ("public", "orders", Some(true)),
            ("archive", "orders", Some(false)),
            ("", "countries", Some(false)),
            ("", "missing", Some(false)),
            ("public", "events", Some(true)),
            ("archive", "events", Some(false)),
            ("", "events", None),
        ] {
            assert_eq!(
                schema.is_sharded(table_schema, table),
                sharded,
                "{table_schema}.{table}"
            );
        }
    }

    #[test]
    fn a_table_without_the_key_is_omnisharded_if_the_database_has_it() {
        let schema = Schema::new(&values(&[
            ("public.orders", "20"),
            ("public.events", "20"),
            ("archive.events", "0"),
            ("public.countries", "0"),
        ]));

        for (table_schema, table, omnisharded) in [
            ("", "countries", true),
            ("public", "countries", true),
            ("archive", "events", true),
            ("", "orders", false),
            ("", "events", false),
            ("", "missing", false),
            ("archive", "countries", false),
        ] {
            assert_eq!(
                schema.is_omnisharded(table_schema, table),
                omnisharded,
                "{table_schema}.{table}"
            );
        }
    }

    #[test]
    fn a_column_has_the_type_the_database_gave_it() {
        let row =
            |table: &str, column: &str, of: &str| [table, column, of, "0"].map(str::to_string);
        let schema = Schema::new(
            &[
                row("public.orders", "id", "20"),
                row("public.orders", "Note", "25"),
                row("public.events", "at", "1184"),
                row("archive.events", "at", "1114"),
                row("archive.events", "id", "20"),
                row("public.empty", "", "0"),
            ]
            .concat(),
        );
        assert_eq!(schema.sharded.len(), 4);

        for (table_schema, table, column, of) in [
            ("", "orders", "id", Some(20)),
            ("public", "orders", "Note", Some(25)),
            ("", "orders", "note", None),
            ("", "orders", "missing", None),
            ("", "missing", "id", None),
            ("archive", "events", "at", Some(1114)),
            // Of one type in one schema, and of another or missing in another.
            ("", "events", "at", None),
            ("", "events", "id", None),
            ("", "empty", "", Some(0)),
        ] {
            assert_eq!(
                schema.type_of(table_schema, table, column),
                of,
                "{table_schema}.{table}.{column}"
            );
        }
    }

    #[test]
    fn keys_of_another_type_are_mismatched() {
        let values = values(&[
            ("public.a", "23"),
            ("public.b", "20"),
            ("public.c", "25"),
            // numeric
            ("public.d", "1700"),
            ("public.countries", "0"),
        ]);

        assert_eq!(
            Schema::mismatched(&values, KeyType::Int),
            ["public.c", "public.d"]
        );
        assert_eq!(
            Schema::mismatched(&values, KeyType::Text),
            ["public.a", "public.b", "public.d"]
        );
    }

    #[test]
    fn the_query_names_the_key() {
        let query = Schema::query("Orders.Tenant_ID");
        assert!(
            query.contains("lower(a.attname), '') = 'tenant_id'"),
            "{query}"
        );
        assert!(
            query.contains("'orders' IN ('*', lower(c.relname))"),
            "{query}"
        );

        let query = Schema::query("*.o'id");
        assert!(query.contains("= 'o''id'"), "{query}");
        assert!(query.contains("'*' IN ('*',"), "{query}");
        assert!(crate::sql::parse(&query).is_ok());
    }
}
