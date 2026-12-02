//! The statements that make on the new shards the changes a source shard
//! reports.

use std::collections::HashMap;
use std::mem;
use std::ops::Range;

use crate::errors::Error;
use crate::sharding::{KeyType, Sharder, ShardingFunction};

use super::pgoutput::{Message, Relation, Row, Value};

/// Which of the new shards hold a row.
pub struct NewShards {
    count: usize,
    sharder: Sharder,
    key_type: KeyType,
    /// The table of the sharding key, or `*` for any, and its column.
    key: (String, String),
}

impl NewShards {
    /// `key` is the pool's `automatic_sharding_key`, read as `Schema::query`
    /// reads it.
    pub fn new(
        count: usize,
        function: ShardingFunction,
        key_type: KeyType,
        key: &str,
    ) -> NewShards {
        let key = key.to_lowercase();
        let (table, column) = key.split_once('.').unwrap_or_default();
        NewShards {
            count,
            sharder: Sharder::new(count, function),
            key_type,
            key: (table.to_string(), column.to_string()),
        }
    }

    /// Which of a table's columns is the sharding key. `None` for a table
    /// without it, which is omnisharded: every shard holds all of it.
    pub fn key(&self, table: &Relation) -> Option<usize> {
        let (key_table, key_column) = &self.key;
        let named = |name: &str, key: &str| name.to_lowercase() == key;
        if key_table != "*" && !named(&table.name, key_table) {
            return None;
        }
        let mut columns = table.columns.iter();
        columns.position(|column| named(&column.name, key_column))
    }

    /// The shards that hold a row: all of them if its table has no sharding
    /// `key`, else the shard of the `value` of that column. `None` if the
    /// row doesn't say its key.
    pub fn of<'a>(
        &self,
        key: Option<usize>,
        value: impl FnOnce(usize) -> Option<&'a [u8]>,
    ) -> Option<Range<usize>> {
        let Some(column) = key else {
            return Some(0..self.count);
        };
        let key = self.key_type.parameter(value(column)?, false)?;
        let shard = self.sharder.shard(&key)?;
        Some(shard..shard + 1)
    }
}

/// The changes of one transaction of the source shard, as the statements
/// that make them on each new shard.
pub struct Changes {
    shards: NewShards,
    /// The tables the source has told of, by the id its changes call them.
    relations: HashMap<u32, Relation>,
    statements: Vec<String>,
}

impl Changes {
    pub fn new(shards: NewShards) -> Changes {
        Changes {
            statements: vec![String::new(); shards.count],
            relations: HashMap::new(),
            shards,
        }
    }

    /// Reads a message of the stream: the change it tells of is added to
    /// the statements of the shards that hold the row.
    pub fn read(&mut self, message: Message) -> Result<(), Error> {
        match message {
            Message::Relation(relation) => {
                self.relations.insert(relation.id, relation);
            }
            Message::Insert { relation, new } => {
                let table = self.table(relation)?;
                let to = self.shards_of(table, &new).ok_or_else(|| no_key(table))?;
                let insert = insert(table, &new)?;
                self.add(to, insert);
            }
            Message::Update { relation, old, new } => {
                let table = self.table(relation)?;
                let to = self.shards_of(table, &new).ok_or_else(|| no_key(table))?;
                // An old row that doesn't say its sharding key is where the
                // new one goes.
                let from = old.as_ref().and_then(|old| self.shards_of(table, old));
                let from = from.unwrap_or(to.clone());
                match old {
                    Some(old) if from != to => {
                        let delete = delete(table, &old)?;
                        let insert = insert(table, &whole(new, &old))?;
                        self.add(from, delete);
                        self.add(to, insert);
                    }
                    old => {
                        let identified = old.as_ref().unwrap_or(&new);
                        if let Some(update) = update(table, &new, identified)? {
                            self.add(to, update);
                        }
                    }
                }
            }
            Message::Delete { relation, old } => {
                let table = self.table(relation)?;
                // One that doesn't say its sharding key may be on any shard.
                let from = self.shards_of(table, &old);
                let delete = delete(table, &old)?;
                self.add(from.unwrap_or(0..self.shards.count), delete);
            }
            // Which rows it removed here, and not on other shards, isn't said.
            Message::Truncate { relations } => {
                let tables = relations.iter().filter_map(|id| self.relations.get(id));
                let tables: Vec<String> = tables.map(name).collect();
                return Err(Error::Reshard(format!("TRUNCATE of {}", tables.join(", "))));
            }
            Message::Begin | Message::Commit { .. } | Message::Other => (),
        }
        Ok(())
    }

    /// How much SQL the changes read since the last `take` are.
    pub fn size(&self) -> usize {
        self.statements.iter().map(String::len).sum()
    }

    /// The statements of the changes read since the last time, for each new
    /// shard: none for a shard they leave as it is.
    pub fn take(&mut self) -> Vec<String> {
        self.statements.iter_mut().map(mem::take).collect()
    }

    fn table(&self, id: u32) -> Result<&Relation, Error> {
        let untold = || Error::Reshard("a change to a table the source didn't tell of".into());
        self.relations.get(&id).ok_or_else(untold)
    }

    /// The shards that hold a row of `table`, if it says its sharding key.
    fn shards_of(&self, table: &Relation, row: &Row) -> Option<Range<usize>> {
        self.shards
            .of(self.shards.key(table), |column| match row.get(column)? {
                Value::Text(key) => Some(&key[..]),
                _ => None,
            })
    }

    fn add(&mut self, shards: Range<usize>, statement: String) {
        for statements in &mut self.statements[shards] {
            statements.push_str(&statement);
            statements.push_str(";\n");
        }
    }
}

/// A sharded table's row that doesn't say which shard is its own.
pub fn no_key(table: &Relation) -> Error {
    refused(table, "a row has no sharding key that says its shard")
}

/// Why a resharding can't go on, because of a table.
pub fn refused(table: &Relation, why: &str) -> Error {
    Error::Reshard(format!("{}: {}", name(table), why))
}

pub fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A table as statements name it.
pub fn name(table: &Relation) -> String {
    format!("{}.{}", quoted(&table.schema), quoted(&table.name))
}

/// A table's columns as statements list them.
pub fn columns(table: &Relation) -> String {
    let columns: Vec<String> = table.columns.iter().map(|c| quoted(&c.name)).collect();
    columns.join(", ")
}

/// A value as a statement writes it, for the server to read as the type of
/// its column: a string that means the same whatever
/// `standard_conforming_strings` is.
fn literal(table: &Relation, value: &Value) -> Result<String, Error> {
    match value {
        Value::Null => Ok("NULL".into()),
        Value::Unchanged => Err(refused(table, "a change leaves out a value it needs")),
        Value::Text(text) => {
            let text =
                std::str::from_utf8(text).map_err(|_| refused(table, "a value isn't UTF-8"))?;
            Ok(format!(
                "E'{}'",
                text.replace('\\', "\\\\").replace('\'', "''")
            ))
        }
    }
}

fn insert(table: &Relation, row: &Row) -> Result<String, Error> {
    let values: Result<Vec<String>, Error> = row.iter().map(|v| literal(table, v)).collect();
    Ok(format!(
        "INSERT INTO {} ({}) VALUES ({})",
        name(table),
        columns(table),
        values?.join(", ")
    ))
}

/// The condition only the row that `row` identifies meets: one row, also
/// of several that are the same in a table whose replica identity is FULL.
fn only(table: &Relation, row: &Row) -> Result<String, Error> {
    let identity = table.columns.iter().zip(row).filter(|(c, _)| c.key);
    let identity: Result<Vec<String>, Error> = identity
        .map(|(column, value)| {
            Ok(match value {
                Value::Null => format!("{} IS NULL", quoted(&column.name)),
                value => format!("{} = {}", quoted(&column.name), literal(table, value)?),
            })
        })
        .collect();
    Ok(format!(
        "ctid = (SELECT ctid FROM {} WHERE {} LIMIT 1)",
        name(table),
        identity?.join(" AND ")
    ))
}

/// `None` if the change left every value as it was.
fn update(table: &Relation, new: &Row, identified: &Row) -> Result<Option<String>, Error> {
    let changed = table.columns.iter().zip(new);
    let changed = changed.filter(|(_, value)| **value != Value::Unchanged);
    let set: Result<Vec<String>, Error> = changed
        .map(|(column, value)| {
            Ok(format!(
                "{} = {}",
                quoted(&column.name),
                literal(table, value)?
            ))
        })
        .collect();
    let (set, only) = (set?, only(table, identified)?);
    Ok((!set.is_empty()).then(|| {
        format!(
            "UPDATE {} SET {} WHERE {}",
            name(table),
            set.join(", "),
            only
        )
    }))
}

fn delete(table: &Relation, row: &Row) -> Result<String, Error> {
    Ok(format!(
        "DELETE FROM {} WHERE {}",
        name(table),
        only(table, row)?
    ))
}

/// The new row, with the old one's values where the change left them as
/// they were, if the old row has them.
fn whole(new: Row, old: &Row) -> Row {
    let values = new.into_iter().zip(old);
    values
        .map(|(new, old)| match (&new, old) {
            (Value::Unchanged, Value::Text(_)) => old.clone(),
            _ => new,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reshard::pgoutput::Column;
    use crate::sharding::Key;
    use bytes::Bytes;

    const ORDERS: u32 = 1;
    const EVENTS: u32 = 2;
    const COUNTRIES: u32 = 3;
    const LOGS: u32 = 4;

    fn table(id: u32, name: &str, columns: &[(&str, bool)]) -> Message {
        Message::Relation(Relation {
            id,
            schema: "public".into(),
            name: name.into(),
            columns: columns
                .iter()
                .map(|(name, key)| Column {
                    name: name.to_string(),
                    key: *key,
                })
                .collect(),
        })
    }

    /// Three new shards, told of: `orders`, whose key is `id`; `events`,
    /// whose key has the sharding key; `countries`, omnisharded; `logs`,
    /// whose replica identity is FULL.
    fn changes() -> Changes {
        let shards = NewShards::new(
            3,
            ShardingFunction::PgBigintHash,
            KeyType::Int,
            "*.tenant_id",
        );
        let mut changes = Changes::new(shards);
        for relation in [
            table(
                ORDERS,
                "orders",
                &[("id", true), ("tenant_id", false), ("note", false)],
            ),
            table(
                EVENTS,
                "events",
                &[("tenant_id", true), ("seq", true), ("body", false)],
            ),
            table(COUNTRIES, "countries", &[("code", true), ("name", false)]),
            table(LOGS, "logs", &[("tenant_id", true), ("line", true)]),
        ] {
            changes.read(relation).unwrap();
        }
        changes
    }

    /// A row: `-` is NULL, `~` a value left as it was.
    fn row(values: &[&str]) -> Row {
        values
            .iter()
            .map(|value| match *value {
                "-" => Value::Null,
                "~" => Value::Unchanged,
                text => Value::Text(Bytes::copy_from_slice(text.as_bytes())),
            })
            .collect()
    }

    fn shard(tenant: i64) -> usize {
        Sharder::new(3, ShardingFunction::PgBigintHash)
            .shard(&Key::Int(tenant))
            .unwrap()
    }

    /// What each new shard runs for `messages`.
    fn statements(messages: Vec<Message>) -> Result<Vec<String>, Error> {
        let mut changes = changes();
        for message in messages {
            changes.read(message)?;
        }
        Ok(changes.take())
    }

    /// `statement` on the shards of `tenants`, nothing on the others.
    fn on(tenants: &[i64], statement: &str) -> Vec<String> {
        let mut shards = vec![String::new(); 3];
        for tenant in tenants {
            shards[shard(*tenant)] = format!("{statement};\n");
        }
        shards
    }

    fn reason(result: Result<Vec<String>, Error>) -> String {
        match result {
            Err(Error::Reshard(reason)) => reason,
            other => panic!("{other:?}"),
        }
    }

    const ORDER_7: &str =
        "ctid = (SELECT ctid FROM \"public\".\"orders\" WHERE \"id\" = E'7' LIMIT 1)";

    #[test]
    fn the_test_tenants_are_on_three_shards() {
        assert_eq!([shard(1), shard(2), shard(3)], [2, 0, 1]);
    }

    #[test]
    fn the_sharding_key_is_a_column_of_its_table() {
        let key = |setting: &str, relation: Message| {
            let Message::Relation(relation) = relation else {
                unreachable!()
            };
            NewShards::new(3, ShardingFunction::PgBigintHash, KeyType::Int, setting).key(&relation)
        };
        let orders = || table(ORDERS, "Orders", &[("id", true), ("Tenant_ID", false)]);
        assert_eq!(key("*.tenant_id", orders()), Some(1));
        assert_eq!(key("ORDERS.Tenant_Id", orders()), Some(1));
        assert_eq!(key("events.tenant_id", orders()), None);
        assert_eq!(key("*.id", orders()), Some(0));
        assert_eq!(key("*.code", orders()), None);
    }

    #[test]
    fn an_insert_goes_to_the_shard_of_its_key() {
        let insert = |tenant: &str| Message::Insert {
            relation: ORDERS,
            new: row(&["7", tenant, "-"]),
        };
        for tenant in [1, 2, 3] {
            let values = format!("E'7', E'{tenant}', NULL");
            assert_eq!(
                statements(vec![insert(&tenant.to_string())]),
                Ok(on(
                    &[tenant],
                    &format!("INSERT INTO \"public\".\"orders\" (\"id\", \"tenant_id\", \"note\") VALUES ({values})")
                ))
            );
        }

        for tenant in ["-", "~", "x", ""] {
            assert_eq!(
                reason(statements(vec![insert(tenant)])),
                "\"public\".\"orders\": a row has no sharding key that says its shard"
            );
        }
        // The source didn't send a value: nothing stands for it.
        let unsent = Message::Insert {
            relation: ORDERS,
            new: row(&["7", "1", "~"]),
        };
        assert_eq!(
            reason(statements(vec![unsent])),
            "\"public\".\"orders\": a change leaves out a value it needs"
        );
    }

    #[test]
    fn values_and_names_are_quoted() {
        let mut changes = changes();
        let odd = table(9, "o\"dd", &[("tenant_id", true), ("a\"b", false)]);
        changes.read(odd).unwrap();
        let new = row(&["1", "it's a \\ back\\\\slash\n\tand 'quotes' é"]);
        changes.read(Message::Insert { relation: 9, new }).unwrap();
        assert_eq!(
            changes.take()[shard(1)],
            "INSERT INTO \"public\".\"o\"\"dd\" (\"tenant_id\", \"a\"\"b\") VALUES \
             (E'1', E'it''s a \\\\ back\\\\\\\\slash\n\tand ''quotes'' é');\n"
        );

        let new = vec![
            row(&["1"])[0].clone(),
            Value::Text(Bytes::from_static(b"\xff")),
        ];
        assert_eq!(
            changes.read(Message::Insert { relation: 9, new }),
            Err(Error::Reshard(
                "\"public\".\"o\"\"dd\": a value isn't UTF-8".into()
            ))
        );
    }

    #[test]
    fn an_update_sets_what_changed_on_the_row_the_key_identifies() {
        let update = |old: Option<&[&str]>, new: &[&str]| Message::Update {
            relation: ORDERS,
            old: old.map(row),
            new: row(new),
        };
        assert_eq!(
            statements(vec![update(None, &["7", "2", "-"])]),
            Ok(on(
                &[2],
                &format!("UPDATE \"public\".\"orders\" SET \"id\" = E'7', \"tenant_id\" = E'2', \"note\" = NULL WHERE {ORDER_7}")
            ))
        );
        // A value the change left as it was isn't set.
        assert_eq!(
            statements(vec![update(None, &["7", "2", "~"])]),
            Ok(on(
                &[2],
                &format!("UPDATE \"public\".\"orders\" SET \"id\" = E'7', \"tenant_id\" = E'2' WHERE {ORDER_7}")
            ))
        );
        // The key changed: the old one identifies the row. It doesn't say
        // the sharding key, so the row is where the new one goes.
        assert_eq!(
            statements(vec![update(Some(&["7", "-", "-"]), &["8", "2", "~"])]),
            Ok(on(
                &[2],
                &format!("UPDATE \"public\".\"orders\" SET \"id\" = E'8', \"tenant_id\" = E'2' WHERE {ORDER_7}")
            ))
        );
        assert_eq!(
            reason(statements(vec![update(None, &["7", "-", "a"])])),
            "\"public\".\"orders\": a row has no sharding key that says its shard"
        );
    }

    #[test]
    fn an_update_that_leaves_every_value_changes_nothing() {
        let update = Message::Update {
            relation: LOGS,
            old: Some(row(&["1", "long"])),
            new: row(&["~", "~"]),
        };
        // Its old row says where it is, though.
        assert_eq!(
            reason(statements(vec![update])),
            "\"public\".\"logs\": a row has no sharding key that says its shard"
        );

        let mut changes = changes();
        let only_text = table(9, "notes", &[("a", true), ("b", true)]);
        changes.read(only_text).unwrap();
        let update = Message::Update {
            relation: 9,
            old: Some(row(&["long", "longer"])),
            new: row(&["~", "~"]),
        };
        changes.read(update).unwrap();
        assert_eq!(changes.take(), vec![String::new(); 3]);
    }

    #[test]
    fn a_row_whose_sharding_key_changes_moves_to_its_shard() {
        let update = |old: &[&str], new: &[&str]| Message::Update {
            relation: EVENTS,
            old: Some(row(old)),
            new: row(new),
        };
        let delete = "DELETE FROM \"public\".\"events\" WHERE ctid = (SELECT ctid FROM \"public\".\"events\" \
                      WHERE \"tenant_id\" = E'1' AND \"seq\" = E'5' LIMIT 1)";
        let insert = |body: &str| {
            format!("INSERT INTO \"public\".\"events\" (\"tenant_id\", \"seq\", \"body\") VALUES (E'2', E'5', {body})")
        };
        let mut moved = on(&[1], delete);
        moved[shard(2)] = format!("{};\n", insert("E'{}'"));
        assert_eq!(
            statements(vec![update(&["1", "5", "-"], &["2", "5", "{}"])]),
            Ok(moved)
        );

        // A value the change left as it was is the old row's, if it's whole.
        let mut moved = on(&[1], delete);
        moved[shard(2)] = format!("{};\n", insert("E'big'"));
        let whole = Message::Update {
            relation: EVENTS,
            old: Some(row(&["1", "5", "big"])),
            new: row(&["2", "5", "~"]),
        };
        assert_eq!(statements(vec![whole]), Ok(moved));
        assert_eq!(
            reason(statements(vec![update(&["1", "5", "-"], &["2", "5", "~"])])),
            "\"public\".\"events\": a change leaves out a value it needs"
        );

        // Another key of the same shard: the row stays.
        let same = (4..).find(|tenant| shard(*tenant) == shard(1)).unwrap();
        let stays = statements(vec![update(
            &["1", "5", "-"],
            &[&same.to_string(), "5", "~"],
        )]);
        let update = format!(
            "UPDATE \"public\".\"events\" SET \"tenant_id\" = E'{same}', \"seq\" = E'5' WHERE ctid = \
             (SELECT ctid FROM \"public\".\"events\" WHERE \"tenant_id\" = E'1' AND \"seq\" = E'5' LIMIT 1)"
        );
        assert_eq!(stays, Ok(on(&[1], &update)));
    }

    #[test]
    fn a_delete_goes_to_the_shard_of_the_old_key_or_to_all() {
        let delete = |relation: u32, old: &[&str]| Message::Delete {
            relation,
            old: row(old),
        };
        assert_eq!(
            statements(vec![delete(EVENTS, &["3", "5", "-"])]),
            Ok(on(
                &[3],
                "DELETE FROM \"public\".\"events\" WHERE ctid = (SELECT ctid FROM \"public\".\"events\" \
                 WHERE \"tenant_id\" = E'3' AND \"seq\" = E'5' LIMIT 1)"
            ))
        );
        // The key doesn't say the sharding key.
        assert_eq!(
            statements(vec![delete(ORDERS, &["7", "-", "-"])]),
            Ok(on(
                &[1, 2, 3],
                &format!("DELETE FROM \"public\".\"orders\" WHERE {ORDER_7}")
            ))
        );
        // A whole row identifies itself, NULLs included.
        assert_eq!(
            statements(vec![delete(LOGS, &["3", "-"])]),
            Ok(on(
                &[3],
                "DELETE FROM \"public\".\"logs\" WHERE ctid = (SELECT ctid FROM \"public\".\"logs\" \
                 WHERE \"tenant_id\" = E'3' AND \"line\" IS NULL LIMIT 1)"
            ))
        );
    }

    #[test]
    fn an_omnisharded_table_changes_on_every_shard() {
        let all = |statement: &str| Ok(on(&[1, 2, 3], statement));
        let only =
            "ctid = (SELECT ctid FROM \"public\".\"countries\" WHERE \"code\" = E'fr' LIMIT 1)";
        assert_eq!(
            statements(vec![Message::Insert {
                relation: COUNTRIES,
                new: row(&["fr", "France"]),
            }]),
            all("INSERT INTO \"public\".\"countries\" (\"code\", \"name\") VALUES (E'fr', E'France')")
        );
        assert_eq!(
            statements(vec![Message::Update {
                relation: COUNTRIES,
                old: None,
                new: row(&["fr", "-"]),
            }]),
            all(&format!(
                "UPDATE \"public\".\"countries\" SET \"code\" = E'fr', \"name\" = NULL WHERE {only}"
            ))
        );
        assert_eq!(
            statements(vec![Message::Delete {
                relation: COUNTRIES,
                old: row(&["fr", "-"]),
            }]),
            all(&format!(
                "DELETE FROM \"public\".\"countries\" WHERE {only}"
            ))
        );
    }

    #[test]
    fn a_transaction_is_each_shards_statements_in_order() {
        let mut changes = changes();
        let insert = |id: &str, tenant: &str| Message::Insert {
            relation: ORDERS,
            new: row(&[id, tenant, "-"]),
        };
        for message in [
            Message::Begin,
            insert("1", "1"),
            Message::Other,
            insert("2", "2"),
            insert("3", "1"),
            Message::Commit { end: 9 },
        ] {
            changes.read(message).unwrap();
        }
        let size = changes.size();
        let statements = changes.take();
        assert_eq!(size, statements.iter().map(String::len).sum::<usize>());
        let ids = |shard: usize| -> Vec<&str> {
            let values = statements[shard]
                .lines()
                .map(|line| line.split("E'").nth(1));
            values.map(|id| &id.unwrap()[..1]).collect()
        };
        assert_eq!(ids(shard(1)), ["1", "3"]);
        assert_eq!(ids(shard(2)), ["2"]);
        assert_eq!(ids(shard(3)), Vec::<&str>::new());

        // The next transaction starts from nothing.
        assert_eq!(changes.size(), 0);
        assert_eq!(changes.take(), vec![String::new(); 3]);
    }

    #[test]
    fn a_truncate_or_an_unknown_table_ends_the_move() {
        let truncate = Message::Truncate {
            relations: vec![ORDERS, COUNTRIES],
        };
        assert_eq!(
            reason(statements(vec![truncate])),
            "TRUNCATE of \"public\".\"orders\", \"public\".\"countries\""
        );
        let unknown = Message::Insert {
            relation: 99,
            new: row(&["1"]),
        };
        assert_eq!(
            reason(statements(vec![unknown])),
            "a change to a table the source didn't tell of"
        );
    }
}
