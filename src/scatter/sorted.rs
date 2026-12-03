//! A SELECT whose rows every shard sorts, or groups, for pgcat to merge.
//! The shards' replies are read together, and of each shard's rows pgcat
//! holds no more than it has read and not yet sent.
//!
//! `plan` says what each shard runs: the client's SELECT, with the columns
//! it sorts by once more at the end of every row, as values pgcat knows the
//! order of. A `Merge` puts the shards' rows in one order by them, and
//! makes one row of the rows of a group.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use bytes::BytesMut;

use super::gather::is_number;
use super::{aggregate, calls, plain, rows, Aggregate};
use crate::codec::{
    convert, BOOL_OID, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NUMERIC_OID, TEXT_OID,
    UUID_OID, VARCHAR_OID,
};
use crate::messages::{with_sqlstate, DataRow, FieldDescription, RowDescription};
use crate::plugins::{OUT_OF_RANGE, PROTOCOL_VIOLATION, UNSUPPORTED};
use crate::query_router::node;
use crate::schema::Schema;
use crate::sql::{self, ast, Statement};

const DATE_OID: i32 = 1082;
const TIMESTAMP_OID: i32 = 1114;
const TIMESTAMPTZ_OID: i32 = 1184;

/// How the shards sort the rows of a SELECT, and pgcat merges them.
#[derive(Debug, PartialEq, Clone)]
pub struct Sorted {
    /// What each shard runs: the SELECT, sorted by the `keys`, which are
    /// the last columns of its rows, after the SELECT's own.
    pub statement: Statement,
    /// What the shards' rows are sorted by, the first first.
    keys: Vec<Key>,
    /// For a GROUP BY, how the shards' rows of a group, which have the same
    /// keys, become one row: each column of the SELECT as an aggregate of
    /// the shards' values, or as it is, being the same in all of them.
    groups: Option<Vec<Option<Aggregate>>>,
    /// How many of the first rows the client doesn't get: the OFFSET.
    offset: u64,
    /// The most rows it gets after those: `u64::MAX` without a LIMIT.
    pub limit: u64,
}

impl Sorted {
    /// How many columns the shards' rows have after the SELECT's own.
    pub fn keys(&self) -> usize {
        self.keys.len()
    }

    /// How many of its rows a shard is to send when the client fetches
    /// `rows` at most: as many, and those the client skips. 0 is all.
    pub fn fetch(&self, rows: i32) -> i32 {
        let skipped = i32::try_from(self.offset).ok();
        let most = skipped.and_then(|skipped| rows.checked_add(skipped));
        most.filter(|_| rows > 0).unwrap_or(0)
    }
}

/// A column that the shards sort their rows by.
#[derive(Debug, PartialEq, Clone, Copy)]
struct Key {
    /// The type of the column.
    type_oid: i32,
    descending: bool,
    nulls_first: bool,
}

impl Key {
    /// The type of its values in the shards' rows: text, for the hex of
    /// the bytes of a float or a time.
    fn sent(&self) -> i32 {
        match send(self.type_oid) {
            Some(_) => TEXT_OID,
            None => self.type_oid,
        }
    }
}

/// The function that says the bytes of a float or of a time. A shard sends
/// their hex, which is the same whatever the session's settings: the text
/// of the value isn't, and may leave out its last digits.
fn send(type_oid: i32) -> Option<&'static str> {
    Some(match type_oid {
        FLOAT4_OID => "float4send",
        FLOAT8_OID => "float8send",
        DATE_OID => "date_send",
        TIMESTAMP_OID => "timestamp_send",
        TIMESTAMPTZ_OID => "timestamptz_send",
        _ => return None,
    })
}

/// A column of a table of a FROM.
#[derive(PartialEq, Clone, Copy)]
struct Column<'a> {
    /// The table, by the name the statement calls it.
    table: &'a str,
    name: &'a str,
    type_oid: i32,
}

/// How every shard sorts the rows of a SELECT whose FROM is each shard's
/// share of it (`joins::colocated`), for pgcat to merge them. `None` if
/// their rows don't merge.
///
/// They do when the SELECT sorts by columns of its tables, of types pgcat
/// knows the order of, and does nothing else but filter rows, skip an
/// OFFSET and stop at a LIMIT. It may also GROUP BY such columns, if each
/// column of its own is one of them, or a count, a sum, a min or a max.
pub fn plan(select: &ast::SelectStmt, schema: &Schema) -> Option<Sorted> {
    use ast::SortByDir::{SortbyAsc, SortbyDefault, SortbyDesc};
    use ast::SortByNulls::{SortbyNullsDefault, SortbyNullsFirst, SortbyNullsLast};

    // WITH TIES is more rows than the LIMIT.
    if !plain(select) || select.limit_option() == ast::LimitOption::WithTies {
        return None;
    }
    let limit = rows(&select.limit_count, u64::MAX)?;
    let offset = rows(&select.limit_offset, 0)?;

    let mut tables = vec![];
    tables_of(&select.from_clause, schema, &mut tables)?;
    let column = |value| column(value, &tables, schema);
    let targets = &select.target_list;

    let mut sorted = vec![];
    for item in &select.sort_clause {
        let Statement::SortBy(by) = item.node.as_ref()? else {
            return None;
        };
        let descending = match by.sortby_dir() {
            SortbyDefault | SortbyAsc => false,
            SortbyDesc => true,
            // USING an operator
            _ => return None,
        };
        let nulls_first = match by.sortby_nulls() {
            SortbyNullsFirst => true,
            SortbyNullsLast => false,
            // NULLs are the greatest.
            SortbyNullsDefault => descending,
            _ => return None,
        };
        sorted.push((
            named(node(&by.node)?, targets, &column, true)?,
            descending,
            nulls_first,
        ));
    }

    let grouped = select.group_clause.iter();
    let grouped = grouped.map(|item| named(item.node.as_ref()?, targets, &column, false));
    let grouped = grouped.collect::<Option<Vec<_>>>()?;
    let groups = if grouped.is_empty() {
        // A call may be an aggregate, of all the rows.
        if calls(targets) {
            return None;
        }
        None
    } else {
        // Groups come in the order of all their columns: the shards' rows
        // of a group follow each other.
        if sorted.iter().any(|(by, ..)| !grouped.contains(by)) {
            return None;
        }
        let rest = grouped
            .iter()
            .filter(|column| sorted.iter().all(|(by, ..)| by != *column));
        let rest: Vec<_> = rest.map(|column| (*column, false, false)).collect();
        sorted.extend(rest);
        let combined = targets.iter().map(|target| combined(target, &column));
        Some(combined.collect::<Option<Vec<_>>>()?)
    };
    if sorted.is_empty() {
        return None;
    }

    // The end of what each shard runs: its rows' last columns, their order,
    // and as many of them as the client may get of one shard.
    let (mut keys, mut shown, mut order) = (vec![], vec![], vec![]);
    for (column, descending, nulls_first) in sorted {
        let name = format!("{}.{}", quoted(column.table), quoted(column.name));
        let (by, value) = match (column.type_oid, send(column.type_oid)) {
            (_, Some(send)) => {
                let bytes = format!("pg_catalog.encode(pg_catalog.{send}({name}), 'hex')");
                (name, bytes)
            }
            (INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID | UUID_OID | BOOL_OID, _) => {
                (name.clone(), name)
            }
            // Byte by byte, as pgcat compares, not as the database's
            // collation has it.
            (TEXT_OID | VARCHAR_OID, _) => (format!("{name} COLLATE \"C\""), name),
            _ => return None,
        };
        let direction = if descending { "DESC" } else { "ASC" };
        let nulls = if nulls_first { "FIRST" } else { "LAST" };
        order.push(format!("{by} {direction} NULLS {nulls}"));
        shown.push(value);
        keys.push(Key {
            type_oid: column.type_oid,
            descending,
            nulls_first,
        });
    }
    let mut end = format!("SELECT {} ORDER BY {}", shown.join(", "), order.join(", "));
    if limit != u64::MAX {
        let most = limit.saturating_add(offset).min(i64::MAX as u64);
        end += &format!(" LIMIT {most}");
    }
    let Statement::SelectStmt(end) = sql::parse(&end).ok()?.pop()? else {
        return None;
    };

    let mut shard = select.clone();
    shard.target_list.extend(end.target_list);
    shard.sort_clause = end.sort_clause;
    shard.limit_count = end.limit_count;
    shard.limit_option = end.limit_option;
    shard.limit_offset = None;
    Some(Sorted {
        statement: Statement::SelectStmt(Box::new(shard)),
        keys,
        groups,
        offset,
        limit,
    })
}

/// A name as an identifier that means it, whatever is in it.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The tables of a FROM, through its joins. `None` if it has anything
/// whose columns the schema doesn't say: a subquery, a table the database
/// didn't have when it was read, or one whose alias renames its columns,
/// as `orders o (a, b)` does.
fn tables_of<'a>(
    from: &'a [ast::Node],
    schema: &Schema,
    tables: &mut Vec<&'a ast::RangeVar>,
) -> Option<()> {
    for item in from {
        match item.node.as_ref()? {
            Statement::RangeVar(table) => {
                let (of, name) = (&table.schemaname, &table.relname);
                let known = schema.is_sharded(of, name)? || schema.is_omnisharded(of, name);
                let renamed = table
                    .alias
                    .as_ref()
                    .is_some_and(|alias| !alias.colnames.is_empty());
                if !known || renamed {
                    return None;
                }
                tables.push(table);
            }
            // `(a JOIN b) AS j` hides the names of its tables.
            Statement::JoinExpr(join) if join.alias.is_none() => {
                tables_of(std::slice::from_ref(join.larg.as_deref()?), schema, tables)?;
                tables_of(std::slice::from_ref(join.rarg.as_deref()?), schema, tables)?;
            }
            _ => return None,
        }
    }
    Some(())
}

/// What a statement calls a table it reads.
fn called(table: &ast::RangeVar) -> &str {
    match &table.alias {
        Some(alias) => &alias.aliasname,
        None => &table.relname,
    }
}

/// The column of one of the `tables` that a value is, if it's nothing
/// more, and the schema says its type.
fn column<'a>(
    value: &'a Statement,
    tables: &[&'a ast::RangeVar],
    schema: &Schema,
) -> Option<Column<'a>> {
    let Statement::ColumnRef(column) = value else {
        return None;
    };
    let names = column.fields.iter().map(|field| match &field.node {
        Some(Statement::String(name)) => Some(name.sval.as_str()),
        // A star
        _ => None,
    });
    let names = names.collect::<Option<Vec<_>>>()?;
    let (name, table) = names.split_last()?;

    let type_of = |table: &ast::RangeVar| schema.type_of(&table.schemaname, &table.relname, name);
    let has = |of: &&&ast::RangeVar| match *table {
        [] => type_of(of).is_some(),
        [name] => called(of) == name,
        [schema, name] => of.alias.is_none() && of.schemaname == schema && of.relname == name,
        _ => false,
    };

    let mut of = tables.iter().filter(has);
    let (table, None) = (of.next()?, of.next()) else {
        return None;
    };
    Some(Column {
        table: called(*table),
        name,
        type_oid: type_of(table)?,
    })
}

/// The value of a column of a SELECT, and its alias: empty without one.
fn target(target: &ast::Node) -> Option<(&str, &Statement)> {
    let Statement::ResTarget(target) = target.node.as_ref()? else {
        return None;
    };
    Some((&target.name, node(&target.val)?))
}

/// The last of the names a column or a function is called by. A star is
/// called nothing.
fn last(names: &[ast::Node]) -> &str {
    match names.last().and_then(|name| name.node.as_ref()) {
        Some(Statement::String(name)) => &name.sval,
        _ => "",
    }
}

/// The column of a table that an item of an ORDER BY or a GROUP BY names:
/// by its name, or as a column of the SELECT's own, one of its `targets`,
/// by that one's number or name. To a name, a column of the SELECT's own
/// comes before a table's if it's `own_first`, as it does in an ORDER BY.
fn named<'a>(
    item: &'a Statement,
    targets: &'a [ast::Node],
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
    own_first: bool,
) -> Option<Column<'a>> {
    use ast::a_const::Val;

    match item {
        Statement::AConst(ast::AConst {
            val: Some(Val::Ival(number)),
            ..
        }) => {
            let index = usize::try_from(number.ival).ok()?.checked_sub(1)?;
            // A star before it is more columns than one.
            let starred = |target| self::target(target).is_none_or(|(_, value)| stars(value));
            if targets.get(..=index)?.iter().any(starred) {
                return None;
            }
            column(self::target(&targets[index])?.1)
        }
        Statement::ColumnRef(by) if own_first && by.fields.len() == 1 => {
            let name = last(&by.fields);
            let (mut own, mut starred) = (None, false);
            for target in targets {
                let (alias, value) = self::target(target)?;
                // What Postgres calls a column without an alias.
                let called = match alias {
                    "" => last_of(value)?,
                    alias => alias,
                };
                starred |= stars(value);
                if called == name {
                    let its = column(value)?;
                    if own.is_some_and(|own| own != its) {
                        return None;
                    }
                    own = Some(its);
                }
            }
            match own {
                // One of the star's columns may have the name too.
                Some(_) if starred => None,
                own => own.or_else(|| column(item)),
            }
        }
        _ => column(item),
    }
}

/// Whether a column of a SELECT is a star: all the columns of a table.
fn stars(value: &Statement) -> bool {
    matches!(value, Statement::ColumnRef(column) if last(&column.fields).is_empty())
}

/// What Postgres calls a column of a SELECT that has this value and no
/// alias, as far as pgcat knows. A star, which is columns under their
/// tables' names for them, is called nothing.
fn last_of(value: &Statement) -> Option<&str> {
    match value {
        Statement::ColumnRef(column) => Some(last(&column.fields)),
        Statement::FuncCall(call) => Some(last(&call.funcname)),
        Statement::AExpr(_) | Statement::AConst(_) => Some("?column?"),
        _ => None,
    }
}

/// How a column of a GROUP BY's rows is one value for a group whose rows
/// several shards have: an aggregate of theirs, or `Some(None)` if they
/// all have the same. `None` if it isn't one value pgcat can make.
fn combined<'a>(
    target: &'a ast::Node,
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
) -> Option<Option<Aggregate>> {
    let (_, value) = self::target(target)?;
    let Some(aggregate) = aggregate(target) else {
        // What calls nothing is made of the group's columns.
        let same = !calls(std::slice::from_ref(target)) && !stars(value);
        return same.then_some(None);
    };
    let Statement::FuncCall(call) = value else {
        return None;
    };
    // The sum, the min and the max that pgcat can make are of numbers.
    let number = |value: &'a ast::Node| Some(is_number(column(value.node.as_ref()?)?.type_oid));
    match (aggregate, call.args.as_slice()) {
        (Aggregate::Count, _) => Some(Some(aggregate)),
        (_, [value]) if number(value)? => Some(Some(aggregate)),
        _ => None,
    }
}

/// Puts the rows of shards that each sorted theirs in the one order, and
/// makes one row of the rows of a group.
pub struct Merge {
    plan: Arc<Sorted>,
    /// The type and the format of each column of the shards' rows, once a
    /// shard's RowDescription says.
    columns: Vec<(i32, i16)>,
    /// What each shard has replied that the client hasn't got: its next
    /// rows, in its order, and whether they are its last.
    shards: Vec<(VecDeque<DataRow>, bool)>,
    /// The shard whose reply is being read.
    shard: usize,
    /// The rows of the group that the shards' last row was of, as one.
    group: Option<DataRow>,
    /// How many of the next rows the client doesn't get: what is left of
    /// the OFFSET.
    skip: u64,
}

impl Merge {
    pub fn new(plan: Arc<Sorted>) -> Merge {
        Merge {
            skip: plan.offset,
            plan,
            columns: vec![],
            shards: vec![],
            shard: 0,
            group: None,
        }
    }

    /// The shard, of `shards`, whose reply has to be read on for the next
    /// row to be known: it has more rows, and pgcat has none of them.
    /// `None` once every shard's reply is read.
    pub fn waits(&mut self, shards: usize) -> Option<usize> {
        self.shards.resize_with(shards, Default::default);
        self.shard = self.waited()?;
        Some(self.shard)
    }

    /// The first shard that has more rows, none of which pgcat has.
    fn waited(&self) -> Option<usize> {
        let waited = |(rows, ended): &(VecDeque<DataRow>, bool)| rows.is_empty() && !ended;
        self.shards.iter().position(waited)
    }

    /// Whether a shard's reply was read to its end.
    pub fn ended(&self, shard: usize) -> bool {
        self.shards.get(shard).is_some_and(|(_, ended)| *ended)
    }

    /// Takes in a message of the reply of the shard that `waits` said. A
    /// RowDescription is left as the client gets it: of the SELECT's own
    /// columns. `Err` is why the shards' rows don't merge.
    pub fn read(&mut self, message: &mut BytesMut) -> Result<(), String> {
        let keys = &self.plan.keys;
        let shard = self.shards.get_mut(self.shard).ok_or_else(unreadable)?;

        match message[0] {
            b'T' => {
                let description = RowDescription::try_from(&message[..]);
                let mut description = description.map_err(|_| unreadable())?;
                let own = description.fields.len().checked_sub(keys.len());
                let (own, sorted_by) = description.fields.split_at(own.ok_or_else(unreadable)?);

                let sorted = |(key, field): (&Key, &FieldDescription)| key.sent() == field.type_oid;
                let sorted = keys.iter().zip(sorted_by).all(sorted);
                let grouped = self.plan.groups.as_ref().is_none_or(|groups| {
                    let mut combined = groups.iter().zip(own);
                    groups.len() == own.len()
                        && combined.all(|(of, field)| of.is_none() || is_number(field.type_oid))
                });
                if !sorted || !grouped {
                    let why = "can't merge the shards' rows: their columns aren't of the types the tables had when pgcat read them";
                    return Err(with_sqlstate(UNSUPPORTED, why));
                }

                let columns = description.fields.iter();
                self.columns = columns
                    .map(|field| (field.type_oid, field.format))
                    .collect();
                description.fields.truncate(own.len());
                *message = BytesMut::from(&description);
            }
            b'D' => {
                // A row has the columns its description said, and there are
                // some: those it is sorted by.
                let row = DataRow::try_from(&message[..]).ok();
                let row = row.filter(|row| row.values.len() == self.columns.len());
                let row = row.filter(|row| row.values.len() >= keys.len());
                shard.0.push_back(row.ok_or_else(unreadable)?);
            }
            b'Z' => shard.1 = true,
            _ => (),
        }
        Ok(())
    }

    /// The next row for the client, if the shards' replies so far say which
    /// it is: every shard that has more rows has one read.
    pub fn next(&mut self) -> Result<Option<DataRow>, String> {
        let own = self.columns.len().saturating_sub(self.plan.keys.len());
        loop {
            match self.merged()? {
                Some(_) if self.skip > 0 => self.skip -= 1,
                row => {
                    return Ok(row.map(|mut row| {
                        row.values.truncate(own);
                        row
                    }))
                }
            }
        }
    }

    /// The next of the shards' rows in their one order, or of their groups
    /// as one row each, if their replies so far say which it is.
    fn merged(&mut self) -> Result<Option<DataRow>, String> {
        while self.waited().is_none() {
            // The first of the shards' next rows. Of rows that sort the
            // same, the first shard's is.
            let mut first: Option<(usize, &DataRow)> = None;
            for (shard, (rows, _)) in self.shards.iter().enumerate() {
                let Some(row) = rows.front() else {
                    continue;
                };
                match first {
                    Some((_, least)) if self.order(row, least)?.is_ge() => (),
                    _ => first = Some((shard, row)),
                }
            }
            let first = first.map(|(shard, _)| shard);
            let row = first.and_then(|shard| self.shards[shard].0.pop_front());

            let Some(groups) = &self.plan.groups else {
                return Ok(row);
            };
            match (self.group.take(), row) {
                (Some(group), Some(row)) if self.order(&group, &row)?.is_eq() => {
                    self.group = Some(combine(groups, &self.columns, group, row)?)
                }
                (None, Some(row)) => self.group = Some(row),
                // The group before is whole: no shard has more of it.
                (group, row) => {
                    self.group = row;
                    return Ok(group);
                }
            }
        }
        Ok(None)
    }

    /// The order of two of the shards' rows, by what they are sorted by.
    fn order(&self, a: &DataRow, b: &DataRow) -> Result<Ordering, String> {
        let keys = &self.plan.keys;
        // Every row read has them (`read`).
        let first = self.columns.len() - keys.len();
        for (key, column) in keys.iter().zip(first..) {
            let (_, format) = self.columns[column];
            let type_oid = key.type_oid;
            let order = match (&a.values[column], &b.values[column]) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) if key.nulls_first => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) if key.nulls_first => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(a), Some(b)) => {
                    let order = order(type_oid, format, a, b).ok_or_else(unreadable)?;
                    match key.descending {
                        true => order.reverse(),
                        false => order,
                    }
                }
            };
            if order.is_ne() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }
}

/// Two shards' rows of a group as one: each column as `groups` says.
fn combine(
    groups: &[Option<Aggregate>],
    columns: &[(i32, i16)],
    mut group: DataRow,
    row: DataRow,
) -> Result<DataRow, String> {
    let values = group.values.iter_mut().zip(row.values);
    for ((value, other), (aggregate, (type_oid, format))) in values.zip(groups.iter().zip(columns))
    {
        if let Some(aggregate) = aggregate {
            let combined = aggregate.combined(*type_oid, *format, value.take(), other);
            *value = combined.ok_or_else(|| {
                with_sqlstate(
                    OUT_OF_RANGE,
                    "can't combine the shards' values: out of range",
                )
            })?;
        }
    }
    Ok(group)
}

fn unreadable() -> String {
    with_sqlstate(PROTOCOL_VIOLATION, "a shard's reply is unreadable")
}

/// The order of two values that shards sort by, of a column of a type, in
/// a format (0 text, 1 binary), as Postgres sorts them. `None` if they
/// aren't of it.
fn order(type_oid: i32, format: i16, a: &[u8], b: &[u8]) -> Option<Ordering> {
    let text = |value: &[u8]| String::from_utf8(convert(type_oid, value, format, 0).ok()?).ok();
    // The bytes that a shard sent the hex of (`send`), as one number.
    let bytes = |hex: &[u8]| u64::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok();
    // NaN is the greatest float, and equal to itself.
    let floats = |a: f64, b: f64| a.partial_cmp(&b).unwrap_or(a.is_nan().cmp(&b.is_nan()));

    Some(match type_oid {
        INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID => decimals(&text(a)?, &text(b)?),
        FLOAT4_OID => {
            let float = |hex| Some(f32::from_bits(bytes(hex)? as u32).into());
            floats(float(a)?, float(b)?)
        }
        FLOAT8_OID => floats(f64::from_bits(bytes(a)?), f64::from_bits(bytes(b)?)),
        // Its days, or its microseconds, since 2000: before it, negative.
        DATE_OID => (bytes(a)? as i32).cmp(&(bytes(b)? as i32)),
        TIMESTAMP_OID | TIMESTAMPTZ_OID => (bytes(a)? as i64).cmp(&(bytes(b)? as i64)),
        // Text, which the shards sort byte by byte, and what is written
        // in the order of its values: a uuid, a boolean.
        _ => a.cmp(b),
    })
}

/// The order of two integers or numerics in text, however many digits they
/// have.
fn decimals(a: &str, b: &str) -> Ordering {
    // Where a number that isn't one stands among those that are.
    let rank = |number: &str| match number {
        "-Infinity" => -1,
        "Infinity" => 1,
        "NaN" => 2,
        _ => 0,
    };
    // How far a number is from zero: the more digits its whole part has
    // the further, then the greater they are, then those of its fraction.
    fn size(number: &str) -> (usize, &str, &str) {
        let digits = number.trim_start_matches('-');
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let whole = whole.trim_start_matches('0');
        (whole.len(), whole, fraction.trim_end_matches('0'))
    }
    let negative = |number: &str| number.starts_with('-') && size(number) != (0, "", "");

    rank(a)
        .cmp(&rank(b))
        .then_with(|| match (negative(a), negative(b)) {
            (false, false) => size(a).cmp(&size(b)),
            (true, true) => size(b).cmp(&size(a)),
            (a, b) => b.cmp(&a),
        })
}

#[cfg(test)]
mod tests {
    use bytes::BufMut;

    use super::super::gather::tests::{failure, said, shard};
    use super::super::{Gather, Plan};
    use super::*;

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
        let plan = Plan::Sorted(Arc::new(plan_of(sql).unwrap()));
        let mut gather = Gather::new(plan, &[], true).unwrap();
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
        assert_eq!((sorted.limit, sorted.offset), (10, 5));
        assert_eq!(
            sql::to_sql(&[sorted.statement]).unwrap(),
            "SELECT id, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST LIMIT 15"
        );

        let sorted = plan_of("SELECT id FROM orders ORDER BY id OFFSET 5").unwrap();
        assert_eq!((sorted.limit, sorted.offset), (u64::MAX, 5));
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
            // What it sorts by is no column of a table.
            "SELECT * FROM orders ORDER BY total + 1",
            "SELECT * FROM orders ORDER BY lower(note)",
            "SELECT total + 1 AS more FROM orders ORDER BY more",
            "SELECT total + 1 FROM orders ORDER BY 1",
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
            "SELECT id::text FROM orders ORDER BY id",
            "SELECT o.*, i.id FROM orders o JOIN order_items i USING (customer_id) ORDER BY id",
            // A column that two tables have, or none that pgcat knows.
            "SELECT * FROM orders JOIN order_items USING (customer_id) ORDER BY id",
            "SELECT * FROM orders o ORDER BY orders.id",
            "SELECT * FROM orders o (a, b) ORDER BY a",
            "SELECT * FROM orders JOIN sessions USING (customer_id) ORDER BY total",
            "SELECT * FROM (orders JOIN order_items USING (customer_id)) j ORDER BY j.total",
            "SELECT * FROM (SELECT * FROM orders) o ORDER BY id",
            // More than the rows in order.
            "SELECT DISTINCT id FROM orders ORDER BY id",
            "SELECT id FROM orders ORDER BY id FETCH FIRST 2 ROWS WITH TIES",
            "SELECT id FROM orders ORDER BY id LIMIT $1",
            "SELECT id FROM orders ORDER BY id OFFSET 1 + 1",
            "SELECT id FROM orders ORDER BY id FOR UPDATE",
            "SELECT id FROM orders UNION SELECT id FROM orders ORDER BY id",
            "SELECT lower(note) FROM orders ORDER BY id",
            "SELECT count(*) FROM orders ORDER BY 1",
            "SELECT id, row_number() OVER () FROM orders ORDER BY id",
            // Groups that don't follow each other, or don't combine.
            "SELECT country, count(*) FROM orders GROUP BY country ORDER BY count(*)",
            "SELECT country, count(*) FROM orders GROUP BY country ORDER BY 2",
            "SELECT country, count(*) FROM orders GROUP BY country ORDER BY id",
            "SELECT count(*) FROM orders GROUP BY country + 1",
            "SELECT count(*) FROM orders GROUP BY tags",
            "SELECT count(*) FROM orders GROUP BY ROLLUP (country)",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) > 1",
            "SELECT country, avg(total) FROM orders GROUP BY country",
            "SELECT country, count(DISTINCT note) FROM orders GROUP BY country",
            "SELECT country, count(*) + 1 FROM orders GROUP BY country",
            "SELECT country, max(note) FROM orders GROUP BY country",
            "SELECT country, sum(total + 1) FROM orders GROUP BY country",
            "SELECT country, lower(note) FROM orders GROUP BY country, note",
            "SELECT * FROM orders GROUP BY id",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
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
}
