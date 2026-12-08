//! Streaming k-way merge and group combiner for sorted shard replies.
//!
//! Buffering and emission:
//! Each shard has a `VecDeque<DataRow>` holding rows already read from that shard
//! but not yet consumed, plus a flag set when `ReadyForQuery` (`'Z'`) arrives.
//! `Merge::waits` reports the first unfinished shard whose buffer is empty so the
//! caller reads from it next. A row can only be emitted once every unfinished shard
//! has at least one row buffered; `Merge::grouped` then compares the front rows
//! across all non-empty shards and pops the least one (ties go to the lower shard
//! index). When merging `GROUP BY`, `DISTINCT`, or `DISTINCT ON`, rows sharing the
//! same group key are folded into `self.group` (and into `self.counting` for
//! `count(DISTINCT x)`) and emitted only when a different key arrives or every
//! shard has finished. If a post-group `ORDER BY` (`plan.then`) is present, all
//! completed groups are collected in `self.whole` (bounded by `self.memory`),
//! sorted once every shard has finished, and drained from `self.sorted`.
//!
//! Ordering with `NULLS FIRST`/`LAST` and `DESC`:
//! Both shard-key comparison (`order_n`) and post-group sorting (`then`) delegate
//! to `order_option`. Two `NULL` values compare equal; a `NULL` and a non-`NULL`
//! compare `Less` when `nulls_first` is true and `Greater` otherwise. `DESC`
//! reverses only the comparison of two non-`NULL` values and does not change `NULL`
//! placement.
//!
//! Handling `LIMIT` and `OFFSET`:
//! Shards receive `LIMIT (limit + offset)` with no `OFFSET` (or no `LIMIT` when
//! groups must be materialized whole). `Merge::cut` drops the first `self.skip`
//! (`offset`) merged rows and truncates hidden columns from each emitted row; the
//! caller stops after `limit` rows. When `self.whole` buffers groups for post-group
//! sorting and a limit applies, once the buffer exceeds `2 * (offset + limit)` rows
//! it is sorted and truncated to `offset + limit` to bound memory use.
//!
//! Types whose text order differs from value order:
//! Integers and `numeric` are converted to text and compared in `decimals` by
//! special-value rank (`-Infinity`, finite, `Infinity`, `NaN`), sign, integer digit
//! length, integer digits, and trimmed fractional digits. Floats (`float4`,
//! `float8`) and date/time types (`date`, `timestamp`, `timestamptz`) are requested
//! from shards via `pg_catalog.*send` encoded as hex so `order` decodes IEEE-754
//! bits (with `NaN` ordered greatest and equal to itself) or signed days/microseconds
//! since 2000-01-01 independently of session formatting settings. Text and `varchar`
//! are sorted on shards with `COLLATE "C"` and compared byte-by-byte, as are `bool`
//! and `uuid`.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};

use super::super::gather::{is_number, quotient};
use super::super::Aggregate;
use super::{
    avg_result_oid, is_direct_key_oid, is_float_oid, is_text_oid, Condition, Key, Sorted, DATE_OID,
    DYNAMIC_OID, TIMESTAMPTZ_OID, TIMESTAMP_OID,
};
use crate::codec::{convert, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NUMERIC_OID};
use crate::messages::{with_sqlstate, BindParams, DataRow, FieldDescription, RowDescription};
use crate::plugins::{LIMIT_EXCEEDED, OUT_OF_RANGE, PROTOCOL_VIOLATION, UNSUPPORTED};

/// Merges pre-sorted rows from multiple shards in order and combines partial groups.
pub struct Merge {
    plan: Arc<Sorted>,
    /// Type OID and wire format (`0` text, `1` binary) for each column in the shard rows,
    /// populated from the first `RowDescription`.
    columns: Vec<(i32, i16)>,
    /// Buffered unread rows per shard and whether that shard has sent `ReadyForQuery`.
    shards: Vec<(VecDeque<DataRow>, bool)>,
    /// Index of the shard currently being read.
    shard: usize,
    /// Active group row being accumulated across shards for `GROUP BY`, `DISTINCT`, or `DISTINCT ON`.
    group: Option<DataRow>,
    /// Active outer group row being accumulated for `count(DISTINCT x)`, paired with `counts`.
    counting: Option<DataRow>,
    counts: Vec<u64>,
    /// Resolved `OFFSET` and `LIMIT` counts (updated on `Bind` when parameterized).
    offset: u64,
    limit: u64,
    /// Remaining rows to skip for `OFFSET` before emitting to the client.
    skip: u64,
    /// Buffer of completed groups awaiting post-group `ORDER BY` (`plan.then`).
    whole: Option<Vec<DataRow>>,
    /// Sorted groups ready to be drained to the client after all shards finish.
    sorted: VecDeque<DataRow>,
    /// Maximum allowed byte size for `whole`, and the current estimated byte count held.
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

    /// Returns the index of the next shard that must be read before the next
    /// merged row can be determined, or `None` when every shard has finished
    /// or already has a buffered row.
    pub fn waits(&mut self, shards: usize) -> Option<usize> {
        self.shards.resize_with(shards, Default::default);
        self.shard = self.waited()?;
        Some(self.shard)
    }

    /// Returns the first unfinished shard whose row buffer is empty.
    fn waited(&self) -> Option<usize> {
        let waited = |(rows, ended): &(VecDeque<DataRow>, bool)| rows.is_empty() && !ended;
        self.shards.iter().position(waited)
    }

    /// Returns whether the given shard has sent `ReadyForQuery`.
    pub fn ended(&self, shard: usize) -> bool {
        self.shards.get(shard).is_some_and(|(_, ended)| *ended)
    }

    /// Consumes one wire message from the shard selected by `waits`.
    /// A `RowDescription` message is rewritten in place to expose only the
    /// client's columns with their final output types.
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
                    DYNAMIC_OID => is_direct_key_oid(field.type_oid),
                    _ => key.sent() == field.type_oid,
                };
                let sorted = keys.iter().zip(sorted_by).all(sorted);
                // Verify that aggregated columns have numeric, time, or text types matching the plan.
                let plan = &self.plan;
                let grouped = plan.groups.as_ref().is_none_or(|groups| {
                    let mut combined = groups.iter().zip(own).enumerate();
                    groups.len() == own.len()
                        && combined.all(|(at, (of, field))| {
                            let time = plan.times.iter().any(|(time, _)| *time == at);
                            let text = is_text_oid(field.type_oid);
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
                // Postgres returns `numeric` for `avg` over integer columns even when `sum` is `bigint`.
                for at in &self.plan.averages {
                    if let Some(field) = description.fields.get_mut(*at) {
                        let oid = avg_result_oid(field.type_oid);
                        if field.type_oid != oid {
                            (field.type_oid, field.type_size) = (oid, -1);
                        }
                    }
                }
                *message = BytesMut::from(&description);
            }
            b'D' => {
                // Reject rows whose column count does not match the RowDescription.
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

    /// Returns the next merged row for the client if enough shard data has been
    /// read to determine it, or `Ok(None)` when more shard messages are needed
    /// or all rows have been emitted.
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
        // Once all shards finish, sort any buffered post-group rows and begin draining them.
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

    /// Resolves parameterized `OFFSET` and `LIMIT` values from a `Bind` message.
    /// Returns the resolved `LIMIT`, or `None` if either parameter is not a valid integer.
    pub(in crate::scatter) fn bind(&mut self, bind: (&BindParams, &[i32])) -> Option<u64> {
        self.offset = self.plan.offset.rows(Some(bind), 0)?;
        self.limit = self.plan.limit.rows(Some(bind), u64::MAX)?;
        self.skip = self.offset;
        Some(self.limit)
    }

    /// Buffers a completed group row for post-group sorting while enforcing `self.memory`.
    /// When a `LIMIT` applies and the buffer exceeds `2 * (offset + limit)` rows, it sorts
    /// and truncates to `offset + limit` so memory stays bounded.
    fn hold(&mut self, row: DataRow) -> Result<(), String> {
        // Account for each column's payload bytes plus its 4-byte wire length prefix.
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

    /// Stably sorts completed group rows by `plan.then`.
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

    /// Returns the number of client-visible columns (excluding appended hidden columns).
    fn shown(&self) -> usize {
        self.columns.len().saturating_sub(self.plan.keys())
    }

    /// Applies `OFFSET` skipping and strips hidden columns before emitting a row to the client.
    fn cut(&mut self, mut row: DataRow) -> Option<DataRow> {
        if self.skip > 0 {
            self.skip -= 1;
            return None;
        }
        row.values.truncate(self.shown());
        Some(row)
    }

    /// Returns whether a completed group row satisfies the `HAVING` clause (if any).
    fn holds(&self, row: &DataRow) -> Result<bool, String> {
        match &self.plan.having {
            Some(having) => Ok(self.is(row, having)? == Some(true)),
            None => Ok(true),
        }
    }

    /// Evaluates a `HAVING` condition in SQL three-valued logic (`None` represents unknown).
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
            // In three-valued AND, any false yields false; otherwise any unknown yields unknown.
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

    /// Compares two completed group rows according to the post-group `ORDER BY` (`plan.then`).
    fn then(&self, a: &DataRow, b: &DataRow) -> Result<Ordering, String> {
        for &(at, descending, nulls_first) in &self.plan.then {
            let order = order_option(
                self.value(a, at)?,
                self.value(b, at)?,
                descending,
                nulls_first,
                |a, b| values(a, b).ok_or_else(not_a_number),
            )?;
            if order.is_ne() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }

    /// Decodes column `at` of a row to `(type_oid, text)` after `avg` substitution.
    fn value(&self, row: &DataRow, at: usize) -> Result<Option<(i32, String)>, String> {
        let (mut type_oid, format) = self.columns[at];
        if self.plan.averages.contains(&at) {
            type_oid = avg_result_oid(type_oid);
        }
        let Some(value) = &row.values[at] else {
            return Ok(None);
        };
        let text = convert(type_oid, value, format, 0).ok();
        let text = text.and_then(|text| String::from_utf8(text).ok());
        Ok(Some((type_oid, text.ok_or_else(unreadable)?)))
    }

    /// Computes an `avg` column by dividing its combined `sum` column by its `count` column.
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
        let type_oid = avg_result_oid(type_oid);
        let average = quotient(type_oid, &sum, &count)
            .ok_or_else(|| with_sqlstate(OUT_OF_RANGE, "can't make the avg: out of range"))?;
        let average = convert(type_oid, average.as_bytes(), 0, format);
        Ok(Some(average.map_err(|_| unreadable())?.into()))
    }

    /// Returns the next merged row, collapsing inner `(group, x)` rows into outer
    /// group rows when `count(DISTINCT x)` is present.
    fn merged(&mut self) -> Result<Option<DataRow>, String> {
        if self.plan.distinct_counts.is_empty() {
            return self.grouped();
        }
        let keys = self.plan.keys.len() - 1;
        // Each shard's per-x count is 1 for a non-NULL x or 0 for NULL/filtered, as int8 text or binary.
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

    /// Writes the accumulated `count(DISTINCT x)` totals into their output columns.
    fn with_counts(&self, mut group: DataRow) -> Result<DataRow, String> {
        for (at, count) in self.plan.distinct_counts.iter().zip(&self.counts) {
            let format = self.columns[*at].1;
            let count = convert(INT8_OID, count.to_string().as_bytes(), 0, format);
            group.values[*at] = Some(count.map_err(|_| unreadable())?.into());
        }
        Ok(group)
    }

    /// Pops the next row in merged sort order across all shards, combining adjacent
    /// rows that belong to the same group when `plan.groups` is set.
    fn grouped(&mut self) -> Result<Option<DataRow>, String> {
        while self.waited().is_none() {
            // Pick the least front row across all shards; ties keep the lower shard index.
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
                // The new row starts a new group (or shards are exhausted), so the prior group is complete.
                (group, row) => {
                    self.group = row;
                    return Ok(group);
                }
            }
        }
        Ok(None)
    }

    /// Compares two shard rows across all sort keys.
    fn order(&self, a: &DataRow, b: &DataRow) -> Result<Ordering, String> {
        self.order_n(a, b, self.plan.keys.len())
    }

    /// Compares two shard rows across their first `count` sort keys.
    fn order_n(&self, a: &DataRow, b: &DataRow, count: usize) -> Result<Ordering, String> {
        let keys = &self.plan.keys;
        // `read` guarantees every row has at least `keys.len()` columns.
        let first = self.columns.len() - keys.len();
        for (key, column) in keys[..count].iter().zip(first..) {
            let (col_oid, format) = self.columns[column];
            let type_oid = if key.type_oid == DYNAMIC_OID {
                col_oid
            } else {
                key.type_oid
            };
            let order = order_option(
                a.values[column].as_deref(),
                b.values[column].as_deref(),
                key.descending,
                key.nulls_first,
                |a, b| order(type_oid, format, a, b).ok_or_else(unreadable),
            )?;
            if order.is_ne() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }
}

/// Folds `row` into `group` according to `plan.groups`, updating time `min`/`max`
/// columns using their hex-encoded wire bytes. When `counting` is true, `count(DISTINCT x)`
/// columns are skipped because `Merge::merged` tracks them separately.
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
        // Replace the group's value if it is NULL or the incoming value wins the min/max.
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

/// Orders two nullable values with Postgres `NULLS FIRST`/`LAST` and `DESC`.
fn order_option<T>(
    a: Option<T>,
    b: Option<T>,
    descending: bool,
    nulls_first: bool,
    cmp: impl FnOnce(T, T) -> Result<Ordering, String>,
) -> Result<Ordering, String> {
    Ok(match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) if nulls_first => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) if nulls_first => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(a), Some(b)) => {
            let ord = cmp(a, b)?;
            if descending {
                ord.reverse()
            } else {
                ord
            }
        }
    })
}

/// Orders two floats as Postgres does: NaN is greatest and equals itself.
fn cmp_floats(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or(a.is_nan().cmp(&b.is_nan()))
}

/// Compares two text-formatted values for `HAVING` or post-group `ORDER BY`.
/// Values are compared numerically if either side has a numeric OID, or byte-by-byte
/// otherwise; returns `None` when a required numeric value cannot be parsed.
fn values((a_type, a): (i32, String), (b_type, b): (i32, String)) -> Option<Ordering> {
    if !is_number(a_type) && !is_number(b_type) {
        return Some(a.as_bytes().cmp(b.as_bytes()));
    }
    if is_float_oid(a_type) || is_float_oid(b_type) {
        let (a, b) = (a.parse::<f64>().ok()?, b.parse::<f64>().ok()?);
        return Some(cmp_floats(a, b));
    }
    // Untyped text parameters (such as `$1`) must match decimal syntax when compared with numbers.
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

/// Compares two raw wire values of a shard sort key in Postgres value order.
/// `format` is `0` for text or `1` for binary; returns `None` if decoding fails.
fn order(type_oid: i32, format: i16, a: &[u8], b: &[u8]) -> Option<Ordering> {
    let text = |value: &[u8]| String::from_utf8(convert(type_oid, value, format, 0).ok()?).ok();
    // Parse the hex-encoded binary payload produced by `pg_catalog.*send`.
    let bytes = |hex: &[u8]| u64::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok();

    Some(match type_oid {
        INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID => decimals(&text(a)?, &text(b)?),
        FLOAT4_OID => {
            let float = |hex| Some(f32::from_bits(bytes(hex)? as u32).into());
            cmp_floats(float(a)?, float(b)?)
        }
        FLOAT8_OID => cmp_floats(f64::from_bits(bytes(a)?), f64::from_bits(bytes(b)?)),
        // Dates are signed days since 2000-01-01; timestamps are signed microseconds since 2000-01-01.
        DATE_OID => (bytes(a)? as i32).cmp(&(bytes(b)? as i32)),
        TIMESTAMP_OID | TIMESTAMPTZ_OID => (bytes(a)? as i64).cmp(&(bytes(b)? as i64)),
        // Text (sorted under `COLLATE "C"`), `uuid`, and `bool` sort directly in byte order.
        _ => a.cmp(b),
    })
}

/// Compares two arbitrary-precision integers or `numeric` values in Postgres text form.
fn decimals(a: &str, b: &str) -> Ordering {
    // Order non-finite numeric values around finite numbers: -Infinity < finite < Infinity < NaN.
    let rank = |number: &str| match number {
        "-Infinity" => -1,
        "Infinity" => 1,
        "NaN" => 2,
        _ => 0,
    };
    // Compare magnitude by integer digit count, then integer digits, then trimmed fractional digits.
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
