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
}

/// The rows in the values of `Schema::query`'s reply, one row after another:
/// each table, and the type of the sharding key in it.
fn rows(values: &[String]) -> impl Iterator<Item = (&String, &str)> {
    values.chunks_exact(2).map(|row| (&row[0], row[1].as_str()))
}

impl Schema {
    /// The query for each table and the type of the sharding key in it, 0
    /// without one. A domain counts as the type it's made of. `key` is the
    /// pool's `automatic_sharding_key`: `table.column`, or `*.column` for the
    /// column of any table.
    pub fn query(key: &str) -> String {
        let key = key.to_lowercase().replace('\'', "''");
        let (table, column) = key.split_once('.').unwrap_or_default();
        format!(
            "SELECT n.nspname || '.' || c.relname, \
             coalesce(nullif(t.typbasetype, 0), t.oid, 0) \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
             AND NOT a.attisdropped AND lower(a.attname) = '{column}' \
             AND '{table}' IN ('*', lower(c.relname)) \
             LEFT JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
             WHERE c.relkind IN ('r', 'p') \
             AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'"
        )
    }

    /// The schema in the values of `Schema::query`'s reply.
    pub fn new(values: &[String]) -> Schema {
        let sharded = rows(values)
            .map(|(table, key)| (table.clone(), key != "0"))
            .collect();
        Schema { sharded }
    }

    /// Whether the table a statement names is sharded. A name without a
    /// schema is that table of any schema, since the search path isn't
    /// known: `None` if it's sharded in one and not in another.
    pub fn is_sharded(&self, schema: &str, table: &str) -> Option<bool> {
        let mut named = self.sharded.iter().filter_map(|(name, sharded)| {
            let (its_schema, its_table) = name.split_once('.')?;
            (its_table == table && (schema.is_empty() || its_schema == schema)).then_some(*sharded)
        });
        let sharded = named.next().unwrap_or(false);
        named.all(|other| other == sharded).then_some(sharded)
    }

    /// The tables whose sharding key isn't of the pool's `sharding_key_type`,
    /// in the values of `Schema::query`'s reply.
    pub fn mismatched(values: &[String], key_type: KeyType) -> Vec<&String> {
        rows(values)
            .filter(|(_, key)| *key != "0" && KeyType::of(key) != Some(key_type))
            .map(|(table, _)| table)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn values(rows: &[(&str, &str)]) -> Vec<String> {
        rows.iter()
            .flat_map(|(table, key)| [table.to_string(), key.to_string()])
            .collect()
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
        assert!(query.contains("lower(a.attname) = 'tenant_id'"), "{query}");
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
