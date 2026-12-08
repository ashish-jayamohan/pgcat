use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};

use super::super::gather::{is_number, quotient};
use super::super::Aggregate;
use super::{Condition, Key, Sorted, DATE_OID, TIMESTAMPTZ_OID, TIMESTAMP_OID};
use crate::codec::{
    convert, BOOL_OID, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NUMERIC_OID, TEXT_OID,
    UUID_OID, VARCHAR_OID,
};
use crate::messages::{with_sqlstate, BindParams, DataRow, FieldDescription, RowDescription};
use crate::plugins::{LIMIT_EXCEEDED, OUT_OF_RANGE, PROTOCOL_VIOLATION, UNSUPPORTED};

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
    /// For a `count(DISTINCT x)`, the groups of x so far of the group of
    /// the SELECT, as one, with how many x each count has.
    counting: Option<DataRow>,
    counts: Vec<u64>,
    /// The OFFSET and the LIMIT, as the Bind says them.
    offset: u64,
    limit: u64,
    /// How many of the next rows the client doesn't get: what is left of
    /// the OFFSET.
    skip: u64,
    /// The groups so far, until all of them are, if pgcat sorts them.
    whole: Option<Vec<DataRow>>,
    /// The groups that pgcat has sorted, the next first.
    sorted: VecDeque<DataRow>,
    /// How many bytes of groups pgcat may hold to sort them, and holds.
    pub(in crate::scatter) memory: usize,
    held: usize,
}

impl Merge {
    pub fn new(plan: Arc<Sorted>) -> Merge {
        Merge {
            offset: plan.offset.rows(None, 0).unwrap_or(0),
            limit: plan.limit.rows(None, u64::MAX).unwrap_or(u64::MAX),
            skip: plan.offset.rows(None, 0).unwrap_or(0),
            whole: (!plan.then.is_empty()).then(Vec::new),
            sorted: VecDeque::new(),
            memory: usize::MAX,
            held: 0,
            plan,
            columns: vec![],
            shards: vec![],
            shard: 0,
            group: None,
            counting: None,
            counts: vec![],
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

                let sorted = |(key, field): (&Key, &FieldDescription)| match key.type_oid {
                    0 => matches!(
                        field.type_oid,
                        INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID | UUID_OID | BOOL_OID
                    ),
                    _ => key.sent() == field.type_oid,
                };
                let sorted = keys.iter().zip(sorted_by).all(sorted);
                // Of the types the schema said: a number, but for the
                // min and max of a time or of text.
                let plan = &self.plan;
                let grouped = plan.groups.as_ref().is_none_or(|groups| {
                    let mut combined = groups.iter().zip(own).enumerate();
                    groups.len() == own.len()
                        && combined.all(|(at, (of, field))| {
                            let time = plan.times.iter().any(|(time, _)| *time == at);
                            let text = matches!(field.type_oid, TEXT_OID | VARCHAR_OID);
                            of.is_none()
                                || is_number(field.type_oid)
                                || time
                                || text && plan.texts.contains(&at)
                        })
                });
                if !sorted || !grouped {
                    let why = "can't merge the shards' rows: their columns aren't of the types the tables had when pgcat read them";
                    return Err(with_sqlstate(UNSUPPORTED, why));
                }

                let columns = description.fields.iter();
                self.columns = columns
                    .map(|field| (field.type_oid, field.format))
                    .collect();
                description.fields.truncate(self.shown());
                // The avg of integers is a numeric, as their sum may not be.
                for at in &self.plan.averages {
                    if let Some(field) = description.fields.get_mut(*at) {
                        if field.type_oid != FLOAT8_OID {
                            (field.type_oid, field.type_size) = (NUMERIC_OID, -1);
                        }
                    }
                }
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
        let counts = self.columns.len().saturating_sub(
            self.plan.keys.len() + self.plan.times.len() + self.plan.averages.len(),
        );
        while let Some(mut row) = self.merged()? {
            for (count, at) in (counts..).zip(&self.plan.averages) {
                row.values[*at] = self.average(*at, count, &row)?;
            }
            if !self.holds(&row)? {
                continue;
            }
            if self.whole.is_some() {
                self.hold(row)?;
            } else if let Some(row) = self.cut(row) {
                return Ok(Some(row));
            }
        }
        // The groups are whole once no shard has more rows.
        let ended = self.waited().is_none();
        if let Some(mut whole) = self.whole.take_if(|_| ended) {
            self.sort(&mut whole)?;
            self.sorted = whole.into();
        }
        while let Some(row) = self.sorted.pop_front() {
            if let Some(row) = self.cut(row) {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    /// The OFFSET and the LIMIT, of a Bind's values and their types.
    /// Returns the LIMIT, or `None` if either is no integer.
    pub(in crate::scatter) fn bind(&mut self, bind: (&BindParams, &[i32])) -> Option<u64> {
        self.offset = self.plan.offset.rows(Some(bind), 0)?;
        self.limit = self.plan.limit.rows(Some(bind), u64::MAX)?;
        self.skip = self.offset;
        Some(self.limit)
    }

    /// Holds a group until all are, in up to `memory` bytes. With a LIMIT,
    /// only the groups the client may get: once there are twice as many,
    /// pgcat sorts them and drops the rest.
    fn hold(&mut self, row: DataRow) -> Result<(), String> {
        // Each value, and its length.
        let size = |row: &DataRow| {
            let values = row.values.iter().flatten().map(Bytes::len);
            values.sum::<usize>() + 4 * row.values.len()
        };
        let mut whole = self.whole.take().unwrap_or_default();
        self.held += size(&row);
        whole.push(row);
        let kept = self.offset.saturating_add(self.limit);
        if whole.len() as u64 > kept.saturating_mul(2) {
            self.sort(&mut whole)?;
            whole.truncate(kept as usize);
            self.held = whole.iter().map(size).sum();
        }
        if self.held > self.memory {
            let why = "the statement takes more memory in pgcat than scatter_memory_limit allows";
            return Err(with_sqlstate(LIMIT_EXCEEDED, why));
        }
        self.whole = Some(whole);
        Ok(())
    }

    /// Sorts whole groups by what pgcat sorts them by. Of groups that
    /// sort the same, the first stays first.
    fn sort(&self, rows: &mut [DataRow]) -> Result<(), String> {
        let mut failed = None;
        rows.sort_by(|a, b| {
            self.then(a, b).unwrap_or_else(|why| {
                failed = Some(why);
                Ordering::Equal
            })
        });
        failed.map_or(Ok(()), Err)
    }

    /// How many of the shards' columns the client gets: the SELECT's own.
    fn shown(&self) -> usize {
        self.columns.len().saturating_sub(self.plan.keys())
    }

    /// A row as the client gets it, unless the OFFSET skips it.
    fn cut(&mut self, mut row: DataRow) -> Option<DataRow> {
        if self.skip > 0 {
            self.skip -= 1;
            return None;
        }
        row.values.truncate(self.shown());
        Some(row)
    }

    /// Whether a group's row is kept: its HAVING is true.
    fn holds(&self, row: &DataRow) -> Result<bool, String> {
        match &self.plan.having {
            Some(having) => Ok(self.is(row, having)? == Some(true)),
            None => Ok(true),
        }
    }

    /// Whether a condition is true of a group's row: `None` if it is
    /// neither, as a comparison with a NULL.
    fn is(&self, row: &DataRow, condition: &Condition) -> Result<Option<bool>, String> {
        Ok(match condition {
            Condition::Compare(a, holds, b) => match (self.value(row, *a)?, self.value(row, *b)?) {
                (Some(a), Some(b)) => {
                    let order = values(a, b).ok_or_else(not_a_number)?;
                    Some(holds[(order as i8 + 1) as usize])
                }
                _ => None,
            },
            Condition::Null(at) => Some(self.value(row, *at)?.is_none()),
            Condition::Not(condition) => self.is(row, condition)?.map(|is| !is),
            // False if one is, else neither if one is, else true.
            Condition::All(conditions) => {
                let mut all = Some(true);
                for condition in conditions {
                    match self.is(row, condition)? {
                        Some(false) => return Ok(Some(false)),
                        None => all = None,
                        Some(true) => (),
                    }
                }
                all
            }
        })
    }

    /// The order of two whole groups' rows, by what pgcat sorts them by.
    fn then(&self, a: &DataRow, b: &DataRow) -> Result<Ordering, String> {
        for (at, descending, nulls_first) in &self.plan.then {
            let order = match (self.value(a, *at)?, self.value(b, *at)?) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) if *nulls_first => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) if *nulls_first => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(a), Some(b)) => {
                    let order = values(a, b).ok_or_else(not_a_number)?;
                    if *descending {
                        order.reverse()
                    } else {
                        order
                    }
                }
            };
            if order.is_ne() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }

    /// A column of a row, once its avg is made, as its type and its text.
    fn value(&self, row: &DataRow, at: usize) -> Result<Option<(i32, String)>, String> {
        let (mut type_oid, format) = self.columns[at];
        if self.plan.averages.contains(&at) && type_oid != FLOAT8_OID {
            type_oid = NUMERIC_OID;
        }
        let Some(value) = &row.values[at] else {
            return Ok(None);
        };
        let text = convert(type_oid, value, format, 0).ok();
        let text = text.and_then(|text| String::from_utf8(text).ok());
        Ok(Some((type_oid, text.ok_or_else(unreadable)?)))
    }

    /// The avg that a column of a group's row is the sum of, with the
    /// count of its values in another column: NULL of none.
    fn average(&self, sum: usize, count: usize, row: &DataRow) -> Result<Option<Bytes>, String> {
        let text = |at: usize| {
            let (type_oid, format) = self.columns[at];
            let value = convert(type_oid, row.values[at].as_deref()?, format, 0).ok()?;
            String::from_utf8(value).ok()
        };
        let (type_oid, format) = self.columns[sum];
        let (Some(sum), Some(count)) = (text(sum), text(count)) else {
            return Ok(None);
        };
        // The avg of integers is a numeric.
        let type_oid = if type_oid == FLOAT8_OID {
            FLOAT8_OID
        } else {
            NUMERIC_OID
        };
        let average = quotient(type_oid, &sum, &count)
            .ok_or_else(|| with_sqlstate(OUT_OF_RANGE, "can't make the avg: out of range"))?;
        let average = convert(type_oid, average.as_bytes(), 0, format);
        Ok(Some(average.map_err(|_| unreadable())?.into()))
    }

    /// The next group's row, if the shards' replies so far say which it is.
    /// For a `count(DISTINCT x)`, of the groups of x that `grouped` makes.
    fn merged(&mut self) -> Result<Option<DataRow>, String> {
        if self.plan.distinct_counts.is_empty() {
            return self.grouped();
        }
        let keys = self.plan.keys.len() - 1;
        // A count of one x is 1, or 0 for NULL: a bigint, in text or binary.
        let one = |value: &Option<Bytes>| {
            matches!(value.as_deref(), Some(b"1" | [0, 0, 0, 0, 0, 0, 0, 1]))
        };
        while let Some(row) = self.grouped()? {
            let ones: Vec<u64> = (self.plan.distinct_counts.iter())
                .map(|at| u64::from(one(&row.values[*at])))
                .collect();
            match self.counting.take() {
                Some(group) if self.order_n(&group, &row, keys)?.is_eq() => {
                    self.counts
                        .iter_mut()
                        .zip(ones)
                        .for_each(|(count, one)| *count += one);
                    self.counting = Some(combine(&self.plan, &self.columns, group, row, true)?);
                }
                group => {
                    let done = group.map(|group| self.with_counts(group)).transpose()?;
                    (self.counting, self.counts) = (Some(row), ones);
                    if done.is_some() {
                        return Ok(done);
                    }
                }
            }
        }
        if self.waited().is_some() {
            return Ok(None);
        }
        self.counting
            .take()
            .map(|group| self.with_counts(group))
            .transpose()
    }

    /// A group's row with the counts of its x.
    fn with_counts(&self, mut group: DataRow) -> Result<DataRow, String> {
        for (at, count) in self.plan.distinct_counts.iter().zip(&self.counts) {
            let format = self.columns[*at].1;
            let count = convert(INT8_OID, count.to_string().as_bytes(), 0, format);
            group.values[*at] = Some(count.map_err(|_| unreadable())?.into());
        }
        Ok(group)
    }

    /// The next of the shards' rows in their one order, or of their groups
    /// as one row each, if their replies so far say which it is.
    fn grouped(&mut self) -> Result<Option<DataRow>, String> {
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

            if self.plan.groups.is_none() {
                return Ok(row);
            }
            let group_keys = if self.plan.distinct_on > 0 {
                self.plan.distinct_on
            } else {
                self.plan.keys.len()
            };
            match (self.group.take(), row) {
                (Some(group), Some(row)) if self.order_n(&group, &row, group_keys)?.is_eq() => {
                    self.group = Some(combine(&self.plan, &self.columns, group, row, false)?)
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
        self.order_n(a, b, self.plan.keys.len())
    }

    /// The order of two of the shards' rows by their first `count` sort keys.
    fn order_n(&self, a: &DataRow, b: &DataRow, count: usize) -> Result<Ordering, String> {
        let keys = &self.plan.keys;
        // Every row read has them (`read`).
        let first = self.columns.len() - keys.len();
        for (key, column) in keys[..count].iter().zip(first..) {
            let (col_oid, format) = self.columns[column];
            let type_oid = if key.type_oid == 0 {
                col_oid
            } else {
                key.type_oid
            };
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

/// Two shards' rows of a group as one: each column as `groups` says, and a
/// time as the one of the least or the greatest bytes. Of rows of two x
/// (`counting`), pgcat counts a `count(DISTINCT x)` itself.
fn combine(
    plan: &Sorted,
    columns: &[(i32, i16)],
    mut group: DataRow,
    mut row: DataRow,
    counting: bool,
) -> Result<DataRow, String> {
    let groups = plan.groups.as_deref().unwrap_or_default();
    for (at, sent) in &plan.times {
        let (type_oid, format) = (columns[*at].0, columns[*sent].1);
        // The row's, if the group's is NULL, or comes before it.
        let takes = match (&group.values[*sent], &row.values[*sent]) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(a), Some(b)) => {
                let order = order(type_oid, format, a, b).ok_or_else(unreadable)?;
                let before = match groups[*at] {
                    Some(Aggregate::Min) => Ordering::Greater,
                    _ => Ordering::Less,
                };
                order == before
            }
        };
        if takes {
            group.values[*at] = row.values[*at].take();
            group.values[*sent] = row.values[*sent].take();
        }
    }
    let values = group.values.iter_mut().zip(row.values);
    for (at, ((value, other), (aggregate, (type_oid, format)))) in
        values.zip(groups.iter().zip(columns)).enumerate()
    {
        let time = plan.times.iter().any(|(time, _)| *time == at);
        let counted = counting && plan.distinct_counts.contains(&at);
        if let Some(aggregate) = aggregate.filter(|_| !time && !counted) {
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

fn not_a_number() -> String {
    with_sqlstate("22P02", "invalid input syntax for a number")
}

/// The order of two values in text, of types: as numbers if either is one,
/// or else byte by byte. `None` if one isn't a number that it has to be.
fn values((a_type, a): (i32, String), (b_type, b): (i32, String)) -> Option<Ordering> {
    let float = |type_oid| matches!(type_oid, FLOAT4_OID | FLOAT8_OID);
    if !is_number(a_type) && !is_number(b_type) {
        return Some(a.as_bytes().cmp(b.as_bytes()));
    }
    if float(a_type) || float(b_type) {
        let (a, b) = (a.parse::<f64>().ok()?, b.parse::<f64>().ok()?);
        // NaN is the greatest float, and equal to itself.
        return Some(a.partial_cmp(&b).unwrap_or(a.is_nan().cmp(&b.is_nan())));
    }
    // Text, as a $1 of no type is, has to be written as the numbers are.
    let decimal = |type_oid, number: &str| {
        let digits = number.strip_prefix('-').unwrap_or(number);
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, "0"));
        let digits =
            |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
        is_number(type_oid) || digits(whole) && digits(fraction)
    };
    (decimal(a_type, &a) && decimal(b_type, &b)).then(|| decimals(&a, &b))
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
