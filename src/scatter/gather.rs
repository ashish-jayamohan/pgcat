//! The one reply to a statement that every shard replied to.

use std::cmp::Ordering;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::mem;
use std::ops::Add;
use std::str::FromStr;

use bytes::{BufMut, Bytes, BytesMut};

use super::sorted::Merge;
use super::{Aggregate, Count, Local, Plan};
use crate::codec::{
    convert, float_text, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NUMERIC_OID,
    TEXT_OID, VARCHAR_OID,
};
use crate::errors::Error;
use crate::messages::{
    column_formats, command_complete, error_message, simple_query, split_messages, with_sqlstate,
    BindParams, DataRow, RowDescription,
};
use crate::plugins::{COPIES_DIFFER, OUT_OF_RANGE, PROTOCOL_VIOLATION, UNSUPPORTED};

const PORTAL_SUSPENDED: &[u8] = b"s\0\0\0\x04";

/// Merges the shards' replies to a statement into the reply of one server.
/// They are read one shard after another, or together when their rows
/// merge in an order (`waits`).
#[derive(Default)]
pub struct Gather {
    /// The most of the shards' rows the client gets.
    limit: u64,
    /// The LIMIT of rows that are appended, which may be a parameter.
    appended: Option<Count>,
    /// The columns of the row a plan that combines replies with. A plan that
    /// appends has none.
    columns: Vec<Column>,
    /// Whether the reply being read is the first shard's. What isn't a row
    /// reaches the client from it alone, as every shard says the same.
    first: bool,
    /// Whether the client asked for the description of the rows. A plan that
    /// combines asks each shard for it, whether the client did or not.
    described: bool,
    /// Whether the client was sent an error, which is the last it gets.
    failed: bool,
    /// How many rows the client was sent.
    rows: u64,
    /// How many rows the client's Execute fetches at most. With that many
    /// sent, the portal isn't complete but suspended. `u64::MAX` is all.
    fetch: u64,
    /// What the shards say they wrote, if they write.
    written: Option<Written>,
    /// What the rows of the reply being read add up to, whatever their
    /// order: shards that wrote the same rows return the same ones.
    returned: u64,
    /// The first shard's CopyInResponse. The client is asked for a COPY's
    /// data with it, once every shard waits for the data.
    copy_in: BytesMut,
    /// Whether each shard runs its part of the statement, which pgcat
    /// parsed, not the client: its rows of an INSERT, or a SELECT as the
    /// shard sorts it.
    parts: bool,
    /// Whether the reply being read may begin with the ParseComplete of
    /// the shard's part.
    parsed_part: bool,
    /// What answers the statement in pgcat, if the shards' replies don't
    /// add up to its answer: they say the rows it asks them for.
    local: Option<Local>,
    /// What puts the shards' rows in one order, if each sorted its own.
    /// Their replies are then read together, not one after another.
    merge: Option<Merge>,
}

/// What shards that write say they did.
enum Written {
    /// Each wrote its own rows: what it did with them, and how many rows
    /// that is so far.
    Rows(&'static str, u64),
    /// All wrote the same rows: the first shard's CommandComplete, and
    /// what the rows it returned add up to (`Gather::returned`), which
    /// have to be every shard's.
    Same(BytesMut, u64),
}

/// A column of aggregates: a value from each shard, combined into one.
struct Column {
    aggregate: Aggregate,
    /// The format of its values: 0 text, 1 binary.
    format: i16,
    /// Its type, once a shard's RowDescription says.
    type_oid: Option<i32>,
    /// The values so far, combined. `None` is NULL.
    value: Option<Bytes>,
}

impl Gather {
    /// `None` if the plan isn't to merge replies. `formats` are the result
    /// formats of the statement's Bind: none for a simple query, which is
    /// always `described`.
    pub fn new(plan: Plan, formats: &[i16], described: bool) -> Option<Gather> {
        let parts = matches!(plan, Plan::Insert(_) | Plan::Sorted(_));
        let mut merge = None;
        let appended = match plan {
            Plan::Append { limit } => Some(limit),
            _ => None,
        };
        let (limit, aggregates, written) = match plan {
            Plan::Append { limit } => (limit.rows(None, u64::MAX)?, vec![], None),
            Plan::Sorted(sorted) => {
                let limit = sorted.limit.rows(None, u64::MAX)?;
                merge = Some(Merge::new(sorted));
                (limit, vec![], None)
            }
            // The client gets none of the shards' rows.
            Plan::Combine(aggregates) => (0, aggregates, None),
            Plan::Insert(_) => (u64::MAX, vec![], Some(Written::Rows("INSERT 0", 0))),
            Plan::Copy(_) => (u64::MAX, vec![], Some(Written::Rows("COPY", 0))),
            Plan::Write(wrote) => (u64::MAX, vec![], Some(Written::Rows(wrote, 0))),
            Plan::Replicate { .. } => {
                let same = Written::Same(BytesMut::new(), 0);
                (u64::MAX, vec![], Some(same))
            }
            Plan::DataFusion => return None,
        };
        let formats = column_formats(formats, aggregates.len());
        let column = |(aggregate, format)| Column {
            aggregate,
            format,
            type_oid: None,
            value: None,
        };

        Some(Gather {
            limit,
            appended,
            columns: aggregates.into_iter().zip(formats).map(column).collect(),
            first: true,
            described,
            fetch: u64::MAX,
            written,
            parts,
            parsed_part: parts,
            merge,
            ..Default::default()
        })
    }

    /// The reply to a statement that `local` answers. Of the shards'
    /// replies, the client gets nothing but an error: none is the `first`.
    /// But for a prepared statement the client bound, the first is a
    /// shard's reply to the client's batch without its Execute, and with a
    /// Describe of the statement after it, for `local`.
    pub fn local(local: Local, described: bool) -> Gather {
        Gather {
            fetch: u64::MAX,
            first: local.bound(),
            described,
            local: Some(local),
            ..Default::default()
        }
    }

    /// The client's Execute fetches `rows` at most. As to the server, none
    /// is all.
    pub fn fetching(mut self, rows: i32) -> Gather {
        if rows > 0 {
            self.fetch = rows.unsigned_abs().into();
            self.limit = self.limit.min(self.fetch);
        }
        self
    }

    /// The rows that a Bind's values and their types say the LIMIT and
    /// OFFSET are. Before `fetching`. `None` if either is no integer.
    pub fn bound(mut self, params: &BindParams, types: &[i32]) -> Option<Gather> {
        self.limit = match (&mut self.merge, self.appended) {
            (Some(merge), _) => merge.bind((params, types))?,
            (None, Some(limit)) => limit.rows(Some((params, types)), u64::MAX)?,
            (None, None) => self.limit,
        };
        Some(self)
    }

    /// Holds no more than `bytes` of the rows it sorts (`scatter_memory_limit`).
    pub fn holding(mut self, bytes: usize) -> Gather {
        if let Some(merge) = &mut self.merge {
            merge.memory = bytes;
        }
        self
    }

    /// Whether the shards write.
    pub fn writes(&self) -> bool {
        self.written.is_some()
    }

    /// What asks the client for the data of a COPY: the first shard's
    /// CopyInResponse.
    pub fn copy_in(&mut self) -> BytesMut {
        mem::take(&mut self.copy_in)
    }

    /// Whether the client was sent an error.
    pub fn failed(&self) -> bool {
        self.failed
    }

    /// The client was sent an error that isn't a shard's.
    pub fn fail(&mut self) {
        self.failed = true;
    }

    /// The queries to send next, each to its shard, for a statement that
    /// is answered in pgcat. None once the shards' replies say every row
    /// it reads, or the statement failed.
    pub async fn ask(&mut self) -> Vec<(usize, BytesMut)> {
        let Some(local) = self.local.as_mut().filter(|_| !self.failed) else {
            return vec![];
        };
        let asked = local.ask().await.into_iter();
        asked
            .map(|(shard, sql)| (shard, simple_query(&sql)))
            .collect()
    }

    /// The next rows of an answer made in pgcat, or the error that ends
    /// it. `None` after the last, and for a reply made of the shards'.
    pub async fn rows(&mut self) -> Option<BytesMut> {
        let local = self.local.as_mut().filter(|_| !self.failed)?;
        match local.rows().await {
            Ok(rows) => {
                let (rows, count) = rows?;
                self.rows += count;
                Some(rows)
            }
            Err(why) => {
                self.failed = true;
                Some(error_message(&why))
            }
        }
    }

    /// The shard, of `shards` whose replies merge, to read more of the
    /// reply of next: the client's next row waits for its rows. `None` once
    /// the client has all it gets, and for replies read one after another.
    pub fn waits(&mut self, shards: usize) -> Option<usize> {
        let merge = self.merge.as_mut().filter(|_| !self.failed)?;
        let shard = merge.waits(shards)?;
        self.first = shard == 0;
        Some(shard)
    }

    /// Whether a shard's reply was read to its end, with the others'.
    pub fn ended(&self, shard: usize) -> bool {
        self.merge.as_ref().is_some_and(|merge| merge.ended(shard))
    }

    /// What the client gets of `messages`: whole messages of a shard's reply,
    /// up to its ReadyForQuery.
    pub fn reply(&mut self, messages: &[u8]) -> Result<BytesMut, Error> {
        let mut reply = BytesMut::new();

        for mut message in split_messages(messages)? {
            if let Err(why) = self.combine(&mut message) {
                message = error_message(&why);
            }
            let sent = match message[0] {
                b'Z' => {
                    self.first = false;
                    self.returned = 0;
                    self.parsed_part = self.parts;
                    false
                }
                _ if self.failed => false,
                b'1' if mem::take(&mut self.parsed_part) => false,
                b'E' => {
                    self.failed = true;
                    true
                }
                // The rows every shard wrote are the first's.
                b'D' if !self.first && matches!(self.written, Some(Written::Same(..))) => false,
                // The row waits for its turn among the other shards'.
                b'D' if self.merge.is_some() => false,
                b'D' => {
                    let sent = self.rows < self.limit;
                    self.rows += u64::from(sent);
                    sent
                }
                // `end` says how many rows there are, or that there may be more.
                b'C' | b's' => {
                    if let Some(Written::Rows(_, rows)) = &mut self.written {
                        *rows += rows_of(&message);
                    }
                    false
                }
                // The client is asked for a COPY's data once every shard
                // waits for it.
                b'G' => {
                    if self.copy_in.is_empty() {
                        self.copy_in.clone_from(&message);
                    }
                    false
                }
                b'T' => self.first && self.described,
                // The client asked for no description of the statement:
                // pgcat did, and what follows is it.
                b't' => {
                    self.first = false;
                    false
                }
                _ => self.first,
            };
            if sent {
                reply.put(message);
            }
        }

        // The rows that are next, whatever the shards say after.
        while let Some(merge) = self.merge.as_mut().filter(|_| !self.failed) {
            match merge.next() {
                Ok(Some(row)) if self.rows < self.limit => {
                    self.rows += 1;
                    reply.put(BytesMut::from(&row));
                }
                Ok(Some(_)) => (),
                Ok(None) => break,
                Err(why) => {
                    self.failed = true;
                    reply.put(error_message(&why));
                }
            }
        }
        Ok(reply)
    }

    /// The end of the reply, after every shard's. ReadyForQuery follows it.
    pub fn end(self) -> BytesMut {
        let mut end = BytesMut::new();
        if self.failed {
            return end;
        }

        let rows = if self.columns.is_empty() {
            self.rows
        } else {
            let values = self.columns.into_iter().map(|column| column.value);
            end.put(BytesMut::from(&DataRow {
                values: values.collect(),
            }));
            1
        };
        end.put(match (rows == self.fetch, self.written) {
            (true, _) => BytesMut::from(PORTAL_SUSPENDED),
            (false, Some(Written::Rows(wrote, rows))) => {
                command_complete(&format!("{wrote} {rows}"))
            }
            (false, Some(Written::Same(said, _))) => said,
            (false, None) => command_complete(&format!("SELECT {rows}")),
        });
        end
    }

    /// Counts in what a message of a shard says of the columns to combine:
    /// their types, or their values. `Err` is why they don't combine, or
    /// why the shards didn't write the same rows. A description of rows
    /// that merge is left as the client gets it.
    fn combine(&mut self, message: &mut BytesMut) -> Result<(), String> {
        if let Some(local) = &mut self.local {
            return local.read(message);
        }
        if let Some(merge) = &mut self.merge {
            // The client has all the rows it gets: the rest are dropped.
            let dropped = message[0] == b'D' && (self.failed || self.rows >= self.limit);
            return match dropped {
                true => Ok(()),
                false => merge.read(message),
            };
        }
        // The client has a shard's error, and nothing after it.
        if self.failed {
            return Ok(());
        }
        if let Some(Written::Same(said, rows)) = &mut self.written {
            match message[0] {
                b'D' => {
                    let mut row = DefaultHasher::new();
                    message.hash(&mut row);
                    self.returned = self.returned.wrapping_add(row.finish());
                }
                b'C' | b's' if self.first => (*said, *rows) = (message.clone(), self.returned),
                b'C' | b's' if said[..] != message[..] => {
                    return Err(with_sqlstate(COPIES_DIFFER, &differ(said, message)));
                }
                b'C' | b's' if *rows != self.returned => {
                    let why = "the shards don't hold the same rows of the table: they returned different rows";
                    return Err(with_sqlstate(COPIES_DIFFER, why));
                }
                _ => (),
            }
            return Ok(());
        }
        if self.columns.is_empty() {
            return Ok(());
        }
        let unreadable = with_sqlstate(PROTOCOL_VIOLATION, "a shard's reply is unreadable");

        match message[0] {
            b'T' => {
                let description = RowDescription::try_from(&message[..]);
                let description = description.map_err(|_| unreadable)?;
                for (column, field) in self.columns.iter_mut().zip(description.fields) {
                    let type_oid = *column.type_oid.get_or_insert(field.type_oid);
                    if type_oid != field.type_oid || !is_number(type_oid) {
                        let why = format!(
                            "can't combine the shards' values: all must be of the same integer, float or numeric type, and one is of type {}",
                            field.type_oid
                        );
                        return Err(with_sqlstate(UNSUPPORTED, &why));
                    }
                }
            }
            b'D' => {
                let row = DataRow::try_from(&message[..])
                    .ok()
                    .filter(|row| row.values.len() == self.columns.len())
                    .ok_or(unreadable)?;
                for (column, value) in self.columns.iter_mut().zip(row.values) {
                    let why = "can't combine the shards' values: out of range";
                    column
                        .add(value)
                        .ok_or_else(|| with_sqlstate(OUT_OF_RANGE, why))?;
                }
            }
            _ => (),
        }
        Ok(())
    }
}

/// Why a statement that writes the same rows on every shard fails: two
/// shards' ends of their replies to it say they didn't.
fn differ(one: &[u8], other: &[u8]) -> String {
    // A shard's CommandComplete may lack its tag or its terminator.
    let did = |end: &[u8]| match end.first() {
        Some(b'C') => {
            let tag = end.get(5..).unwrap_or_default();
            String::from_utf8_lossy(tag.strip_suffix(b"\0").unwrap_or(tag)).to_string()
        }
        _ => "more rows".to_string(),
    };
    format!(
        "the shards don't hold the same rows of the table: one did {} and another {}",
        did(one),
        did(other)
    )
}

/// How many rows a CommandComplete says a command touched: 5 for
/// `INSERT 0 5`, and none for one that doesn't say, like `BEGIN`.
fn rows_of(command_complete: &[u8]) -> u64 {
    let tag = String::from_utf8_lossy(&command_complete[5..]);
    let rows = tag.trim_end_matches('\0').rsplit(' ').next();
    rows.and_then(|rows| rows.parse().ok()).unwrap_or(0)
}

impl Column {
    /// Counts a shard's value in. `None` if it can't be.
    fn add(&mut self, value: Option<Bytes>) -> Option<()> {
        // No type is a number.
        let type_oid = self.type_oid.unwrap_or_default();
        let combined = self
            .aggregate
            .combined(type_oid, self.format, self.value.take(), value);
        self.value = combined?;
        Some(())
    }
}

impl Aggregate {
    /// This aggregate of two values of it, of a type and in a format (0
    /// text, 1 binary), either of which may be NULL. `None` if `of` has
    /// none.
    pub(super) fn combined(
        self,
        type_oid: i32,
        format: i16,
        a: Option<Bytes>,
        b: Option<Bytes>,
    ) -> Option<Option<Bytes>> {
        let (Some(a), Some(b)) = (&a, &b) else {
            // NULL is an aggregate of no rows.
            return Some(a.or(b));
        };
        let text = |value: &[u8]| String::from_utf8(convert(type_oid, value, format, 0).ok()?).ok();
        let combined = self.of(type_oid, &text(a)?, &text(b)?)?;
        let combined = convert(type_oid, combined.as_bytes(), 0, format);
        Some(Some(combined.ok()?.into()))
    }

    /// This aggregate of two values of it, in text: their sum, or the lesser
    /// or greater of them. `None` if their type isn't a number or text, or
    /// the aggregate isn't in its range.
    pub(super) fn of(self, type_oid: i32, a: &str, b: &str) -> Option<String> {
        let (order, sum) = match type_oid {
            // Floats order and add NaN and the infinities as Postgres does
            // a numeric's.
            NUMERIC_OID if special(a) || special(b) => floats::<f64>(a, b)?,
            INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID => {
                let (x, y, decimals) = units(a, b)?;
                let fits = |sum: &i128| type_oid == NUMERIC_OID || i64::try_from(*sum).is_ok();
                let sum = x.checked_add(y).filter(fits);
                (x.cmp(&y), sum.map(|sum| decimal_text(sum, decimals)))
            }
            FLOAT4_OID => floats::<f32>(a, b)?,
            FLOAT8_OID => floats::<f64>(a, b)?,
            // Byte by byte, as ORDER BY merges it.
            TEXT_OID | VARCHAR_OID => (a.cmp(b), None),
            _ => return None,
        };

        match (self, order) {
            (Aggregate::Count | Aggregate::Sum, _) => sum,
            (Aggregate::Min, Ordering::Greater) | (Aggregate::Max, Ordering::Less) => {
                Some(b.into())
            }
            _ => Some(a.into()),
        }
    }

    /// Whether pgcat makes it of values of a type: of two zeros of it.
    pub(super) fn combines(self, type_oid: i32) -> bool {
        self.of(type_oid, "0", "0").is_some()
    }
}

/// The order of two floats in text, and their sum: `None` if it's too large
/// for a float, as Postgres fails it too.
fn floats<Float>(a: &str, b: &str) -> Option<(Ordering, Option<String>)>
where
    Float: FromStr + Add<Output = Float> + Into<f64> + ToString + std::fmt::LowerExp + Copy,
{
    let (x, y): (Float, Float) = (a.parse().ok()?, b.parse().ok()?);
    let sum = float_text(x + y);
    let (x, y): (f64, f64) = (x.into(), y.into());
    let overflows = sum.ends_with("Infinity") && x.is_finite() && y.is_finite();
    Some((x.total_cmp(&y), (!overflows).then_some(sum)))
}

/// Whether a numeric in text is NaN or an infinity.
fn special(number: &str) -> bool {
    matches!(number, "NaN" | "Infinity" | "-Infinity")
}

/// Whether pgcat sums and compares the values of a type.
pub(super) fn is_number(type_oid: i32) -> bool {
    Aggregate::Sum.combines(type_oid)
}

/// Two decimal numbers in units of the last decimal place of either, and how
/// many decimals that is: 150, 25 and 2 for `1.5` and `0.25`.
fn units(a: &str, b: &str) -> Option<(i128, i128, usize)> {
    let decimal = |text: &str| {
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let units: i128 = format!("{whole}{fraction}").parse().ok()?;
        Some((units, fraction.len()))
    };
    let ((a, a_decimals), (b, b_decimals)) = (decimal(a)?, decimal(b)?);
    let decimals = a_decimals.max(b_decimals);
    let in_units = |units: i128, of: usize| {
        let more = u32::try_from(decimals - of).ok()?;
        units.checked_mul(10_i128.checked_pow(more)?)
    };
    Some((in_units(a, a_decimals)?, in_units(b, b_decimals)?, decimals))
}

/// The text of a number of units of a decimal place: `-0.05` for -5 and 2.
fn decimal_text(units: i128, decimals: usize) -> String {
    let digits = units.unsigned_abs().to_string();
    // One digit before the point at least.
    let zeros = "0".repeat((decimals + 1).saturating_sub(digits.len()));
    let digits = zeros + &digits;
    let (whole, fraction) = digits.split_at(digits.len() - decimals);
    let sign = if units < 0 { "-" } else { "" };
    match decimals {
        0 => format!("{sign}{whole}"),
        _ => format!("{sign}{whole}.{fraction}"),
    }
}

/// A sum divided by how many values it is of, in text, as Postgres's avg
/// makes it of a type: a float8, or a numeric of as many decimals as
/// Postgres gives a quotient (`select_div_scale`), rounded half away from
/// zero. `None` if it isn't in range.
pub(super) fn quotient(type_oid: i32, sum: &str, count: &str) -> Option<String> {
    if type_oid == FLOAT8_OID || special(sum) {
        let (sum, count): (f64, f64) = (sum.parse().ok()?, count.parse().ok()?);
        return Some(float_text(sum / count));
    }
    let (sum, count, decimals) = units(sum, count)?;
    // At least 16 digits, counted from the first of the quotient's 4-digit
    // groups, and no fewer decimals than the sum's.
    let ((weight, first), (count_weight, count_first)) =
        (leading(sum, decimals), leading(count, decimals));
    let weight = weight - count_weight - i64::from(first <= count_first);
    let decimals = (16 - 4 * weight).max(decimals as i64).clamp(0, 1000) as usize;
    let scaled = sum.checked_mul(10_i128.checked_pow(decimals.try_into().ok()?)?)?;
    let (quotient, rest) = (scaled / count, scaled % count);
    let half_or_more = 2 * rest.abs() >= count.abs();
    Some(decimal_text(
        quotient + i128::from(half_or_more) * scaled.signum(),
        decimals,
    ))
}

/// The first 4-digit group of a number of units of a decimal place, as
/// Postgres keeps a numeric: how many groups after the point it is (its
/// weight), and its value. 0 and 0 for zero.
fn leading(units: i128, decimals: usize) -> (i64, i128) {
    let digits = units.unsigned_abs().to_string();
    if units == 0 {
        return (0, 0);
    }
    // The power of ten of the first digit.
    let power = digits.len() as i64 - 1 - decimals as i64;
    let weight = power.div_euclid(4);
    let width = (power - 4 * weight + 1) as usize;
    let first = format!("{:0<width$}", &digits[..width.min(digits.len())]);
    (weight, first.parse().ok().unwrap_or_default())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::messages::{bind_complete, parse_complete, ready_for_query, FieldDescription};

    const TIMESTAMP_OID: i32 = 1114;

    fn description(types: &[i32]) -> BytesMut {
        let field = |type_oid: &i32| FieldDescription {
            name: "column".into(),
            table_oid: 0,
            column_id: 0,
            type_oid: *type_oid,
            type_size: -1,
            type_modifier: -1,
            format: 0,
        };
        BytesMut::from(&RowDescription {
            fields: types.iter().map(field).collect(),
        })
    }

    fn row<const N: usize>(values: [Option<&[u8]>; N]) -> BytesMut {
        let values = values.map(|value| value.map(Bytes::copy_from_slice));
        BytesMut::from(&DataRow {
            values: values.into(),
        })
    }

    /// A shard's reply to a simple query: rows of text values with commas
    /// between them, of which `NULL` is one.
    pub(in crate::scatter) fn shard(types: &[i32], rows: &[&str]) -> Vec<BytesMut> {
        let rows = rows.iter().map(|row| {
            let values = row.split(',').map(|value| match value {
                "NULL" => None,
                value => Some(Bytes::copy_from_slice(value.as_bytes())),
            });
            BytesMut::from(&DataRow {
                values: values.collect(),
            })
        });
        let end = [
            command_complete(&format!("SELECT {}", rows.len())),
            ready_for_query(false),
        ];
        [description(types)]
            .into_iter()
            .chain(rows)
            .chain(end)
            .collect()
    }

    pub(in crate::scatter) fn failure(code: &str) -> Vec<BytesMut> {
        vec![
            error_message(&with_sqlstate(code, "failed")),
            ready_for_query(false),
        ]
    }

    /// The reply to the shards' replies, as `said`.
    fn gather(plan: Plan, formats: &[i16], shards: &[Vec<BytesMut>]) -> Vec<String> {
        let mut gather = Gather::new(plan, formats, true).unwrap();
        let mut reply = BytesMut::new();
        for shard in shards {
            reply.put(gather.reply(&shard.concat()).unwrap());
        }
        reply.put(gather.end());
        said(&reply)
    }

    /// Each message of a reply in text: its code, and what a row, a
    /// CommandComplete or an error says.
    pub(in crate::scatter) fn said(reply: &[u8]) -> Vec<String> {
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).to_string();
        let said = |message: &BytesMut| match message[0] {
            b'D' => {
                let values = DataRow::try_from(&message[..]).unwrap().values;
                let values = values.iter().map(|value| match value {
                    Some(value) => text(value),
                    None => "NULL".into(),
                });
                values.collect::<Vec<_>>().join(",")
            }
            b'C' => text(&message[5..message.len() - 1]),
            // An error's fields end in a zero. Its SQLSTATE is field C.
            b'E' => message[5..]
                .split(|byte| *byte == 0)
                .find_map(|field| field.strip_prefix(b"C"))
                .map(text)
                .unwrap(),
            _ => String::new(),
        };
        split_messages(reply)
            .unwrap()
            .iter()
            .map(|message| format!("{} {}", message[0] as char, said(message)))
            .collect()
    }

    fn combine<const N: usize>(aggregates: [Aggregate; N]) -> Plan {
        Plan::Combine(aggregates.into())
    }

    const ALL: Plan = Plan::Append {
        limit: Count::Rows(u64::MAX),
    };

    #[test]
    fn rows_of_every_shard_append() {
        let shards = [
            shard(&[INT4_OID, 25], &["1,a", "2,NULL"]),
            shard(&[INT4_OID, 25], &[]),
            shard(&[INT4_OID, 25], &["3,c"]),
        ];
        assert_eq!(
            gather(ALL, &[], &shards),
            ["T ", "D 1,a", "D 2,NULL", "D 3,c", "C SELECT 3"]
        );
    }

    #[test]
    fn the_rows_each_shard_inserted_add_up() {
        let insert = || Plan::Insert(Default::default());
        // A shard's reply to its rows: to pgcat's Parse, the client's Parse,
        // which pgcat answers, Bind and Execute.
        let shard = |rows: &[&str], end: BytesMut| {
            let rows = rows.iter().map(|value| row([Some(value.as_bytes())]));
            let begin = [parse_complete(), parse_complete(), bind_complete()];
            let end = [end, ready_for_query(false)];
            begin.into_iter().chain(rows).chain(end).collect::<Vec<_>>()
        };
        let inserted = |rows| command_complete(&format!("INSERT 0 {rows}"));
        let reply = |fetch, shards: &[Vec<BytesMut>]| {
            let mut gather = Gather::new(insert(), &[], false).unwrap().fetching(fetch);
            let mut reply = BytesMut::new();
            for shard in shards {
                reply.put(gather.reply(&shard.concat()).unwrap());
            }
            reply.put(gather.end());
            let messages = split_messages(&reply).unwrap();
            let codes: String = messages.iter().map(|message| message[0] as char).collect();
            let end = messages.last().unwrap();
            (codes, String::from_utf8_lossy(&end[5..]).to_string())
        };

        let shards = [shard(&[], inserted(2)), shard(&[], inserted(3))];
        assert_eq!(reply(0, &shards), ("12C".into(), "INSERT 0 5\0".into()));
        // With RETURNING, of which the Execute may fetch a part: each shard
        // inserted all its rows, and stopped there too.
        let shards = [shard(&["1", "2"], inserted(2)), shard(&["3"], inserted(1))];
        assert_eq!(reply(0, &shards), ("12DDDC".into(), "INSERT 0 3\0".into()));
        assert_eq!(reply(5, &shards), ("12DDDC".into(), "INSERT 0 3\0".into()));
        let shards = [
            shard(&["1", "2"], PORTAL_SUSPENDED.into()),
            shard(&["3"], inserted(1)),
        ];
        assert_eq!(reply(2, &shards), ("12DDs".into(), String::new()));

        // A shard that fails ends it.
        let mut gather = Gather::new(insert(), &[], false).unwrap();
        gather.reply(&shards[1].concat()).unwrap();
        gather.reply(&failure("23505").concat()).unwrap();
        assert!(gather.failed());
        assert!(gather.end().is_empty());
    }

    #[test]
    fn the_rows_each_shard_updated_add_up() {
        let shard = |rows: &[&str], updated| {
            let mut shard = shard(&[INT4_OID], rows);
            let end = shard.len() - 2;
            shard[end] = command_complete(&format!("UPDATE {updated}"));
            shard
        };
        let shards = [shard(&["1", "2"], 2), shard(&[], 0), shard(&["3"], 4)];
        assert_eq!(
            gather(Plan::Write("UPDATE"), &[], &shards),
            ["T ", "D 1", "D 2", "D 3", "C UPDATE 6"]
        );
    }

    #[test]
    fn shards_that_write_the_same_rows_reply_as_one() {
        let replicate = || Plan::Replicate { copy: false };
        let shard = |rows: &[&str], end: &str| {
            let mut shard = shard(&[INT4_OID], rows);
            let last = shard.len() - 2;
            shard[last] = command_complete(end);
            shard
        };

        let same = [
            shard(&["1", "2"], "DELETE 2"),
            shard(&["1", "2"], "DELETE 2"),
        ];
        assert_eq!(
            gather(replicate(), &[], &same),
            ["T ", "D 1", "D 2", "C DELETE 2"]
        );
        let same = [shard(&[], "TRUNCATE TABLE"), shard(&[], "TRUNCATE TABLE")];
        assert_eq!(gather(replicate(), &[], &same), ["T ", "C TRUNCATE TABLE"]);

        // The others' replies to what the first shard failed aren't compared.
        let first_failed = [failure("23514"), shard(&["1"], "INSERT 0 1")];
        assert_eq!(gather(replicate(), &[], &first_failed), ["E 23514"]);

        // A shard that didn't do what the first did fails it for all.
        let differ = [
            shard(&["1"], "UPDATE 1"),
            shard(&["1"], "UPDATE 1"),
            shard(&[], "UPDATE 0"),
        ];
        let mut gather = Gather::new(replicate(), &[], true).unwrap();
        let mut reply = BytesMut::new();
        for shard in &differ {
            reply.put(gather.reply(&shard.concat()).unwrap());
        }
        assert_eq!(said(&reply), ["T ", "D 1", "E XX001"]);
        assert!(gather.failed() && gather.writes());
        assert!(gather.end().is_empty());

        // The rows a shard returns are the ones it wrote, in any order.
        let returned = |rows: [&[&str]; 2]| {
            let mut gather = Gather::new(replicate(), &[], true).unwrap();
            let mut reply = BytesMut::new();
            for rows in rows {
                reply.put(gather.reply(&shard(rows, "UPDATE 2").concat()).unwrap());
            }
            reply.put(gather.end());
            said(&reply).join(", ")
        };
        assert_eq!(
            returned([&["1", "2"], &["2", "1"]]),
            "T , D 1, D 2, C UPDATE 2"
        );
        assert_eq!(
            returned([&["1", "2"], &["1", "3"]]),
            "T , D 1, D 2, E XX001"
        );
        assert_eq!(
            returned([&["1", "2"], &["1", "1"]]),
            "T , D 1, D 2, E XX001"
        );

        // As much as the Execute fetches of the first shard's rows.
        let suspended = |rows: &[&str]| {
            let mut shard = shard(rows, "");
            let last = shard.len() - 2;
            shard[last] = PORTAL_SUSPENDED.into();
            shard
        };
        let mut gather = Gather::new(replicate(), &[], true).unwrap().fetching(1);
        let mut reply = BytesMut::new();
        for shard in [suspended(&["1"]), suspended(&["1"])] {
            reply.put(gather.reply(&shard.concat()).unwrap());
        }
        reply.put(gather.end());
        assert_eq!(said(&reply), ["T ", "D 1", "s "]);
    }

    #[test]
    fn the_first_shard_asks_for_the_data_of_a_copy() {
        let asks = |columns: i16| {
            let mut asks = BytesMut::from(&b"G"[..]);
            asks.put_i32(7 + 2 * i32::from(columns));
            asks.put_u8(1);
            asks.put_i16(columns);
            asks.put_bytes(1, 2 * columns as usize);
            asks
        };
        let copied = [command_complete("COPY 3"), ready_for_query(false)].concat();

        for (plan, rows) in [
            (Plan::Copy(Default::default()), "C COPY 6"),
            (Plan::Replicate { copy: true }, "C COPY 3"),
        ] {
            let mut gather = Gather::new(plan, &[], true).unwrap();
            assert!(gather.reply(&asks(2)).unwrap().is_empty());
            assert!(gather.reply(&asks(2)).unwrap().is_empty());
            assert_eq!(gather.copy_in(), asks(2));
            assert!(gather.reply(&copied).unwrap().is_empty());
            assert!(gather.reply(&copied).unwrap().is_empty());
            assert_eq!(said(&gather.end()), [rows]);
        }
    }

    #[test]
    fn rows_stop_at_the_limit() {
        let shards = [
            shard(&[INT4_OID], &["1", "2"]),
            shard(&[INT4_OID], &["3", "4"]),
        ];
        for (limit, reply) in [
            (3, &["T ", "D 1", "D 2", "D 3", "C SELECT 3"][..]),
            (1, &["T ", "D 1", "C SELECT 1"]),
            (0, &["T ", "C SELECT 0"]),
            (9, &["T ", "D 1", "D 2", "D 3", "D 4", "C SELECT 4"]),
        ] {
            assert_eq!(
                gather(
                    Plan::Append {
                        limit: Count::Rows(limit)
                    },
                    &[],
                    &shards
                ),
                reply
            );
        }
    }

    #[test]
    fn rows_stop_where_the_execute_does() {
        // Every shard stops there too, with rows left or not.
        let shard = |rows: &[&str]| {
            let mut shard = shard(&[INT4_OID], rows);
            let end = shard.len() - 2;
            shard[end] = PORTAL_SUSPENDED.into();
            shard
        };
        let reply = |plan, fetch, shards: &[Vec<BytesMut>]| {
            let mut gather = Gather::new(plan, &[], true).unwrap().fetching(fetch);
            let mut reply = BytesMut::new();
            for shard in shards {
                reply.put(gather.reply(&shard.concat()).unwrap());
            }
            (reply, gather.end())
        };
        let rows = [shard(&["1", "2"]), shard(&["3", "4"])];

        // Suspended at the Execute's limit, complete at the statement's.
        let (sent, end) = reply(ALL, 2, &rows[..1]);
        assert_eq!(split_messages(&sent).unwrap().len(), 3);
        assert_eq!(end, PORTAL_SUSPENDED);
        let (.., end) = reply(
            Plan::Append {
                limit: Count::Rows(3),
            },
            4,
            &rows,
        );
        assert_eq!(end, command_complete("SELECT 3"));
        let (.., end) = reply(
            Plan::Append {
                limit: Count::Rows(4),
            },
            4,
            &rows,
        );
        assert_eq!(end, PORTAL_SUSPENDED);
        for none in [0, -1] {
            let (.., end) = reply(ALL, none, &rows);
            assert_eq!(end, command_complete("SELECT 4"));
        }

        // The one row of aggregates is the last, which a limit of 1 can't tell.
        let counts = [shard(&["1"]), shard(&["3"])];
        for (fetch, complete) in [(1, false), (2, true)] {
            let (sent, end) = reply(combine([Aggregate::Sum]), fetch, &counts);
            assert_eq!(split_messages(&sent).unwrap().len(), 1);
            assert_eq!(end.ends_with(b"SELECT 1\0"), complete);
            assert_eq!(end.ends_with(PORTAL_SUSPENDED), !complete);
        }
    }

    #[test]
    fn aggregates_combine() {
        use Aggregate::*;

        // What Postgres says count, sum, min and max are of.
        let types = [INT8_OID, NUMERIC_OID, INT4_OID, FLOAT8_OID];
        let shards = [
            shard(&types, &["2,10.5,7,1.5"]),
            // A shard without a row to count
            shard(&types, &["0,NULL,NULL,NULL"]),
            shard(&types, &["3,-0.75,-4,2.25"]),
        ];
        assert_eq!(
            gather(combine([Count, Sum, Min, Max]), &[], &shards),
            ["T ", "D 5,9.75,-4,2.25", "C SELECT 1"]
        );
        assert_eq!(
            gather(combine([Sum, Max, Max, Sum]), &[], &shards),
            ["T ", "D 5,10.5,7,3.75", "C SELECT 1"]
        );
        assert_eq!(
            gather(combine([Max, Min, Sum, Min]), &[], &shards),
            ["T ", "D 3,-0.75,3,1.5", "C SELECT 1"]
        );
    }

    #[test]
    fn aggregates_of_no_rows_are_null() {
        let shards = [
            shard(&[NUMERIC_OID, INT8_OID], &["NULL,0"]),
            shard(&[NUMERIC_OID, INT8_OID], &["NULL,0"]),
        ];
        assert_eq!(
            gather(combine([Aggregate::Sum, Aggregate::Count]), &[], &shards),
            ["T ", "D NULL,0", "C SELECT 1"]
        );
    }

    #[test]
    fn binary_values_combine() {
        use Aggregate::*;

        let binary = |type_oid, text: &str| convert(type_oid, text.as_bytes(), 0, 1).unwrap();
        // The third value is text: its format is 0, and the others' 1.
        let counted = |count, sum, max: &str, min| {
            let (count, sum, min) = (
                binary(INT8_OID, count),
                binary(NUMERIC_OID, sum),
                binary(INT4_OID, min),
            );
            row([&count[..], &sum, max.as_bytes(), &min].map(Some))
        };

        let mut gather = Gather::new(combine([Count, Sum, Max, Min]), &[1, 1, 0, 1], true).unwrap();
        let types = [INT8_OID, NUMERIC_OID, FLOAT8_OID, INT4_OID];
        gather.reply(&description(&types)).unwrap();
        gather.reply(&counted("2", "10.5", "1.5", "7")).unwrap();
        gather.reply(&counted("3", "-0.75", "2.25", "-4")).unwrap();

        let end = split_messages(&gather.end()).unwrap();
        assert_eq!(end[0], counted("5", "9.75", "2.25", "-4"));
    }

    #[test]
    fn one_format_is_every_columns() {
        let counted =
            |count: i64, sum: i64| row([Some(&count.to_be_bytes()[..]), Some(&sum.to_be_bytes())]);

        let plan = combine([Aggregate::Count, Aggregate::Sum]);
        let mut gather = Gather::new(plan, &[1], true).unwrap();
        gather.reply(&description(&[INT8_OID, INT8_OID])).unwrap();
        gather.reply(&counted(1, 20)).unwrap();
        gather.reply(&counted(2, 30)).unwrap();

        let end = split_messages(&gather.end()).unwrap();
        assert_eq!(end[0], counted(3, 50));
    }

    #[test]
    fn types_that_are_not_numbers_do_not_combine() {
        // Refused for what the type is, whatever the values are.
        let shards = [
            shard(&[INT8_OID, TIMESTAMP_OID], &["0,NULL"]),
            shard(&[INT8_OID, TIMESTAMP_OID], &["0,NULL"]),
        ];
        let plan = combine([Aggregate::Count, Aggregate::Max]);
        assert_eq!(gather(plan, &[], &shards), ["E 0A000"]);
    }

    #[test]
    fn shards_that_disagree_on_a_type_do_not_combine() {
        let shards = [shard(&[INT8_OID], &["1"]), shard(&[NUMERIC_OID], &["2"])];
        assert_eq!(
            gather(combine([Aggregate::Sum]), &[], &shards),
            ["T ", "E 0A000"]
        );
    }

    #[test]
    fn a_row_without_a_value_for_each_aggregate_is_unreadable() {
        let shards = [shard(&[INT8_OID, INT8_OID], &["1"])];
        let plan = combine([Aggregate::Count, Aggregate::Sum]);
        assert_eq!(gather(plan, &[], &shards), ["T ", "E 08P01"]);
    }

    #[test]
    fn aggregates_out_of_range_fail() {
        for (type_oid, aggregate, a, b) in [
            (INT8_OID, Aggregate::Sum, "9223372036854775807", "1"),
            (INT8_OID, Aggregate::Count, "-9223372036854775808", "-1"),
            (FLOAT8_OID, Aggregate::Sum, "1e308", "1e308"),
            (FLOAT4_OID, Aggregate::Sum, "3e38", "3e38"),
        ] {
            let shards = [shard(&[type_oid], &[a]), shard(&[type_oid], &[b])];
            assert_eq!(
                gather(combine([aggregate]), &[], &shards),
                ["T ", "E 22003"],
                "{a} {b}"
            );
        }
    }

    #[test]
    fn a_shards_error_ends_the_reply() {
        let rows = || shard(&[INT4_OID], &["1"]);
        assert_eq!(
            gather(
                ALL,
                &[],
                &[rows(), failure("57014"), rows(), failure("42P01")]
            ),
            ["T ", "D 1", "E 57014"]
        );
        assert_eq!(
            gather(ALL, &[], &[failure("42P01"), failure("42P01")]),
            ["E 42P01"]
        );
        assert_eq!(
            gather(combine([Aggregate::Max]), &[], &[rows(), failure("57014")]),
            ["T ", "E 57014"]
        );
    }

    /// Each shard replies to Parse, Bind, Describe, Execute and Sync.
    #[test]
    fn prepared_statements_append() {
        let complete = |code: u8| BytesMut::from(&[code, 0, 0, 0, 4][..]);
        let shard = |value: &str| {
            let mut reply = vec![complete(b'1'), complete(b'2')];
            reply.extend(shard(&[INT4_OID], &[value]));
            reply
        };
        assert_eq!(
            gather(ALL, &[1], &[shard("1"), shard("2")]),
            ["1 ", "2 ", "T ", "D 1", "D 2", "C SELECT 2"]
        );
    }

    #[test]
    fn a_reply_may_come_in_pieces() {
        let shards = [shard(&[INT8_OID], &["1", "2"]), shard(&[INT8_OID], &["3"])];
        let pieces: Vec<_> = shards
            .concat()
            .into_iter()
            .map(|piece| vec![piece])
            .collect();

        for plan in [
            || Plan::Append {
                limit: Count::Rows(2),
            },
            || combine([Aggregate::Sum]),
        ] {
            assert_eq!(gather(plan(), &[], &pieces), gather(plan(), &[], &shards));
        }
        // A piece that isn't whole messages
        let mut gather = Gather::new(ALL, &[], true).unwrap();
        assert!(gather.reply(&shards[0][0][..7]).is_err());
    }

    #[test]
    fn a_description_the_client_did_not_ask_for_is_hidden() {
        let codes = |described| {
            let mut gather = Gather::new(combine([Aggregate::Sum]), &[], described).unwrap();
            let mut reply = BytesMut::new();
            for sum in ["1", "2"] {
                reply.put(gather.reply(&shard(&[INT8_OID], &[sum]).concat()).unwrap());
            }
            reply.put(gather.end());
            let codes = split_messages(&reply).unwrap();
            codes.iter().map(|m| m[0] as char).collect::<String>()
        };
        assert_eq!(codes(true), "TDC");
        assert_eq!(codes(false), "DC");
    }

    #[test]
    fn datafusion_merges_no_replies() {
        assert!(Gather::new(Plan::DataFusion, &[], true).is_none());
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn an_answer_made_in_pgcat_is_all_the_client_gets() {
        use crate::messages::parameter_description;

        let local = || {
            let schema = crate::schema::Schema {
                sharded: [("public.t".to_string(), true)].into(),
                ..Default::default()
            };
            let sql = "SELECT sum(\"column\") AS sum FROM t";
            let local = Local::new(sql, schema.into(), 2, 1 << 20, 0);
            let mut gather = Gather::local(local.unwrap(), true);
            // First, a shard describes the statement, which the client
            // isn't told yet.
            let described = [
                parse_complete(),
                parameter_description(&[]),
                description(&[INT8_OID]),
                ready_for_query(false),
            ];
            assert!(gather.reply(&described.concat()).unwrap().is_empty());
            gather
        };

        // Then a shard says the table's columns, and each shard its rows.
        let mut gather = local();
        let mut reply = BytesMut::new();
        for shards in [vec![vec![]], vec![vec!["1", "2"], vec!["3"]]] {
            assert_eq!(gather.ask().await.len(), shards.len());
            for rows in shards {
                let shard = shard(&[INT4_OID], &rows).concat();
                reply.put(gather.reply(&shard).unwrap());
            }
        }
        assert!(reply.is_empty());
        assert!(gather.ask().await.is_empty());
        while let Some(rows) = gather.rows().await {
            reply.put(rows);
        }
        reply.put(gather.end());
        assert_eq!(said(&reply), ["T ", "D 6", "C SELECT 1"]);

        // It has no answer once a shard fails, or pgcat does on its rows.
        for (described, code) in [
            (failure("42P01"), "42P01"),
            (shard(&[INT4_OID], &[]), "0A000"),
        ] {
            let mut gather = local();
            gather.ask().await;
            let mut reply = gather.reply(&described.concat()).unwrap();
            for _ in gather.ask().await {
                let rows = shard(&[INT4_OID], &["one"]).concat();
                reply.put(gather.reply(&rows).unwrap());
            }
            assert_eq!(said(&reply), [format!("E {code}")]);
            assert!(gather.failed() && gather.ask().await.is_empty());
            assert!(gather.rows().await.is_none() && gather.end().is_empty());
        }
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn a_shard_says_what_a_prepared_statement_is_and_pgcat_answers_it() {
        use crate::messages::{parameter_description, BindParams};

        let schema = crate::schema::Schema {
            sharded: [("public.t".to_string(), true)].into(),
            ..Default::default()
        };
        let sql = "SELECT sum(\"column\") AS sum FROM t WHERE \"column\" > $1";
        let mut params = BindParams::default();
        params.push(0, Some(b"1".to_vec()));
        let local = Local::new(sql, schema.into(), 2, 1 << 20, 0).unwrap();
        // The client asked for no description, and for a row at most.
        let mut gather = Gather::local(local.bind(params, 1), false).fetching(1);

        // A shard parses and binds the statement, as the client is told,
        // and describes it, as pgcat asked.
        let described = [
            parse_complete(),
            bind_complete(),
            parameter_description(&[INT4_OID]),
            description(&[INT8_OID]),
            ready_for_query(false),
        ];
        let mut reply = gather.reply(&described.concat()).unwrap();
        assert_eq!(said(&reply), ["1 ", "2 "]);

        for shards in [vec![vec![]], vec![vec!["2"], vec!["3", "4"]]] {
            assert_eq!(gather.ask().await.len(), shards.len());
            for rows in shards {
                let shard = shard(&[INT4_OID], &rows).concat();
                reply.put(gather.reply(&shard).unwrap());
            }
        }
        assert!(gather.ask().await.is_empty());
        while let Some(rows) = gather.rows().await {
            reply.put(rows);
        }
        reply.put(gather.end());
        // As many rows as the client fetches: there may be more.
        assert_eq!(said(&reply), ["1 ", "2 ", "D 9", "s "]);
    }

    #[test]
    fn aggregates_of_two_values() {
        use Aggregate::*;

        for (aggregate, type_oid, a, b, of) in [
            (Count, INT8_OID, "2", "3", Some("5")),
            (Sum, INT8_OID, "-2", "3", Some("1")),
            (Sum, INT8_OID, "-2", "2", Some("0")),
            (
                Sum,
                INT8_OID,
                "9223372036854775806",
                "1",
                Some("9223372036854775807"),
            ),
            (Sum, INT8_OID, "9223372036854775807", "1", None),
            (
                Max,
                INT8_OID,
                "9223372036854775807",
                "1",
                Some("9223372036854775807"),
            ),
            (Min, INT2_OID, "-2", "3", Some("-2")),
            (Max, INT4_OID, "-2", "3", Some("3")),
            // A sum has the decimals of the value with the most.
            (Sum, NUMERIC_OID, "1.50", "0.250", Some("1.750")),
            (Sum, NUMERIC_OID, "1.5", "2", Some("3.5")),
            (Sum, NUMERIC_OID, "-0.05", "0.02", Some("-0.03")),
            (Sum, NUMERIC_OID, "-0.5", "0.5", Some("0.0")),
            (
                Sum,
                NUMERIC_OID,
                "9223372036854775807",
                "1",
                Some("9223372036854775808"),
            ),
            // The lesser and greater are as their shards wrote them.
            (Min, NUMERIC_OID, "1.50", "1.5", Some("1.50")),
            (Min, NUMERIC_OID, "-0.5", "-0.25", Some("-0.5")),
            (Max, NUMERIC_OID, "10", "9.99", Some("10")),
            // 39 digits are one too many.
            (
                Sum,
                NUMERIC_OID,
                &"9".repeat(38),
                "0",
                Some(&"9".repeat(38)),
            ),
            (Sum, NUMERIC_OID, &"9".repeat(39), "0", None),
            (Sum, NUMERIC_OID, &"9".repeat(38), "0.1", None),
            // To Postgres, NaN is the greatest numeric too, and a sum of
            // an infinity is it, or NaN.
            (Max, NUMERIC_OID, "NaN", "1", Some("NaN")),
            (Max, NUMERIC_OID, "1", "Infinity", Some("Infinity")),
            (Min, NUMERIC_OID, "NaN", "Infinity", Some("Infinity")),
            (Min, NUMERIC_OID, "-Infinity", "-0.5", Some("-Infinity")),
            (Sum, NUMERIC_OID, "NaN", "1", Some("NaN")),
            (Sum, NUMERIC_OID, "Infinity", "1.25", Some("Infinity")),
            (
                Sum,
                NUMERIC_OID,
                &"9".repeat(39),
                "-Infinity",
                Some("-Infinity"),
            ),
            (Sum, NUMERIC_OID, "Infinity", "-Infinity", Some("NaN")),
            (Sum, FLOAT8_OID, "1.5", "2.25", Some("3.75")),
            (Sum, FLOAT8_OID, "0.1", "0.2", Some("0.30000000000000004")),
            // Added as float8 and then made a float4, it's 0.44255897.
            (
                Sum,
                FLOAT4_OID,
                "0.24319838",
                "0.19936058",
                Some("0.44255894"),
            ),
            (Sum, FLOAT8_OID, "1e+20", "1", Some("1e+20")),
            (Sum, FLOAT8_OID, "Infinity", "1", Some("Infinity")),
            (Sum, FLOAT8_OID, "Infinity", "-Infinity", Some("NaN")),
            (Sum, FLOAT8_OID, "1e308", "1e308", None),
            (Min, FLOAT8_OID, "1.5e-07", "-Infinity", Some("-Infinity")),
            // To Postgres, nothing is greater than NaN.
            (Max, FLOAT8_OID, "NaN", "Infinity", Some("NaN")),
            (Min, FLOAT8_OID, "NaN", "Infinity", Some("Infinity")),
            // Text, byte by byte, as ORDER BY merges it: it has no sum.
            (Min, TEXT_OID, "a", "B", Some("B")),
            (Max, TEXT_OID, "Zurich", "Zürich", Some("Zürich")),
            (Max, VARCHAR_OID, "", "a", Some("a")),
            (Sum, TEXT_OID, "a", "b", None),
            // A time is picked by the bytes the shards send of it.
            (Max, TIMESTAMP_OID, "2026-01-01", "2026-01-02", None),
            (Sum, INT8_OID, "1", "one", None),
            (Sum, INT8_OID, "", "1", None),
            (Sum, FLOAT8_OID, "1", "one", None),
        ] {
            assert_eq!(
                aggregate.of(type_oid, a, b).as_deref(),
                of,
                "{aggregate:?} of {a} and {b}"
            );
        }
    }

    #[test]
    fn a_quotient_is_postgress_avg() {
        // What Postgres's avg says of the sums and counts of such values.
        for (sum, count, average) in [
            ("3", "2", "1.5000000000000000"),
            ("0", "3", "0.00000000000000000000"),
            ("-0.245", "3", "-0.08166666666666666667"),
            ("-3", "2", "-1.5000000000000000"),
            ("-5", "2", "-2.5000000000000000"),
            ("123456789017", "2", "61728394508.50000000"),
            ("0.0005", "3", "0.00016666666666666667"),
            ("99999999.99", "1", "99999999.990000000000"),
            ("9", "8", "1.1250000000000000"),
            ("20000", "2", "10000.0000000000000000"),
            ("10000", "2", "5000.0000000000000000"),
            (
                "999999999999999999999999999999",
                "7",
                "142857142857142857142857142857",
            ),
        ] {
            assert_eq!(
                quotient(NUMERIC_OID, sum, count).as_deref(),
                Some(average),
                "{sum} / {count}"
            );
        }
        assert_eq!(quotient(FLOAT8_OID, "1.5", "2").as_deref(), Some("0.75"));
        assert_eq!(
            quotient(FLOAT8_OID, "0.30000000000000004", "2").as_deref(),
            Some("0.15000000000000002")
        );
        assert_eq!(quotient(FLOAT8_OID, "NaN", "2").as_deref(), Some("NaN"));
        // A sum of more digits than pgcat adds up isn't divided.
        assert_eq!(quotient(NUMERIC_OID, &"9".repeat(39), "7"), None);
        for special in ["NaN", "Infinity", "-Infinity"] {
            assert_eq!(
                quotient(NUMERIC_OID, special, "7").as_deref(),
                Some(special)
            );
        }
    }

    #[test]
    fn a_short_command_complete_says_what_it_can() {
        let short = b"C\0\0\0\x04";
        let unterminated = b"C\0\0\0\x0aINSERT 0 1";
        let why = differ(short, unterminated);
        assert!(why.ends_with("one did  and another INSERT 0 1"), "{why}");
        assert!(differ(b"", b"").ends_with("more rows and another more rows"));
    }
}
