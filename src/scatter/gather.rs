//! The one reply to a statement that every shard replied to.

use std::cmp::Ordering;
use std::ops::Add;
use std::str::FromStr;

use bytes::{BufMut, Bytes, BytesMut};

use super::{Aggregate, Plan};
use crate::codec::{
    convert, float_text, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NUMERIC_OID,
};
use crate::errors::Error;
use crate::messages::{
    column_formats, command_complete, error_message, split_messages, with_sqlstate, DataRow,
    RowDescription,
};
use crate::plugins::{OUT_OF_RANGE, PROTOCOL_VIOLATION, UNSUPPORTED};

/// Merges the shards' replies to a statement, read one shard after another,
/// into the reply of one server.
pub struct Gather {
    /// The most of the shards' rows the client gets.
    limit: u64,
    /// The columns of the row a plan that combines replies with. A plan that
    /// appends has none.
    columns: Vec<Column>,
    /// Whether the reply being read is the first shard's. What isn't a row
    /// reaches the client from it alone, as every shard says the same.
    first: bool,
    /// Whether the client was sent an error, which is the last it gets.
    failed: bool,
    /// How many rows the client was sent.
    rows: u64,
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
    /// formats of the statement's Bind: none for a simple query.
    pub fn new(plan: Plan, formats: &[i16]) -> Option<Gather> {
        let (limit, aggregates) = match plan {
            Plan::Append { limit } => (limit, vec![]),
            // The client gets none of the shards' rows.
            Plan::Combine(aggregates) => (0, aggregates),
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
            columns: aggregates.into_iter().zip(formats).map(column).collect(),
            first: true,
            failed: false,
            rows: 0,
        })
    }

    /// What the client gets of `messages`: whole messages of a shard's reply,
    /// up to its ReadyForQuery.
    pub fn reply(&mut self, messages: &[u8]) -> Result<BytesMut, Error> {
        let mut reply = BytesMut::new();

        for mut message in split_messages(messages)? {
            if let Err(why) = self.combine(&message) {
                message = error_message(&why);
            }
            let sent = match message[0] {
                b'Z' => {
                    self.first = false;
                    false
                }
                _ if self.failed => false,
                b'E' => {
                    self.failed = true;
                    true
                }
                b'D' => {
                    let sent = self.rows < self.limit;
                    self.rows += u64::from(sent);
                    sent
                }
                // `end` says how many rows there are.
                b'C' => false,
                _ => self.first,
            };
            if sent {
                reply.put(message);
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
        end.put(command_complete(&format!("SELECT {rows}")));
        end
    }

    /// Counts in what a message of a shard says of the columns to combine:
    /// their types, or their values. `Err` is why they don't combine.
    fn combine(&mut self, message: &[u8]) -> Result<(), String> {
        if self.columns.is_empty() {
            return Ok(());
        }
        let unreadable = with_sqlstate(PROTOCOL_VIOLATION, "a shard's reply is unreadable");

        match message[0] {
            b'T' => {
                let description = RowDescription::try_from(message).map_err(|_| unreadable)?;
                for (column, field) in self.columns.iter_mut().zip(description.fields) {
                    let type_oid = *column.type_oid.get_or_insert(field.type_oid);
                    // Any aggregate of two zeros: is the type a number?
                    let number = Aggregate::Sum.of(type_oid, "0", "0").is_some();
                    if type_oid != field.type_oid || !number {
                        let why = format!(
                            "can't combine the shards' values: all must be of the same integer, float or numeric type, and one is of type {}",
                            field.type_oid
                        );
                        return Err(with_sqlstate(UNSUPPORTED, &why));
                    }
                }
            }
            b'D' => {
                let row = DataRow::try_from(message)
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

impl Column {
    /// Counts a shard's value in. `None` if it can't be.
    fn add(&mut self, value: Option<Bytes>) -> Option<()> {
        self.value = match (self.value.take(), value) {
            (Some(a), Some(b)) => {
                let type_oid = self.type_oid?;
                let text = |value: &[u8]| {
                    String::from_utf8(convert(type_oid, value, self.format, 0).ok()?).ok()
                };
                let combined = self.aggregate.of(type_oid, &text(&a)?, &text(&b)?)?;
                let combined = convert(type_oid, combined.as_bytes(), 0, self.format);
                Some(combined.ok()?.into())
            }
            // NULL is an aggregate of no rows.
            (a, b) => a.or(b),
        };
        Some(())
    }
}

impl Aggregate {
    /// This aggregate of two values of it, in text: their sum, or the lesser
    /// or greater of them. `None` if their type isn't a number, or the
    /// aggregate isn't in its range.
    fn of(self, type_oid: i32, a: &str, b: &str) -> Option<String> {
        let (order, sum) = match type_oid {
            INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID => {
                let (x, y, decimals) = units(a, b)?;
                let fits = |sum: &i128| type_oid == NUMERIC_OID || i64::try_from(*sum).is_ok();
                let sum = x.checked_add(y).filter(fits);
                (x.cmp(&y), sum.map(|sum| decimal_text(sum, decimals)))
            }
            FLOAT4_OID => floats::<f32>(a, b)?,
            FLOAT8_OID => floats::<f64>(a, b)?,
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
}

/// The order of two floats in text, and their sum: `None` if it's too large
/// for a float, as Postgres fails it too.
fn floats<Float>(a: &str, b: &str) -> Option<(Ordering, Option<String>)>
where
    Float: FromStr + Add<Output = Float> + Into<f64> + ToString + Copy,
{
    let (x, y): (Float, Float) = (a.parse().ok()?, b.parse().ok()?);
    let sum = float_text(x + y);
    let (x, y): (f64, f64) = (x.into(), y.into());
    let overflows = sum.ends_with("Infinity") && x.is_finite() && y.is_finite();
    Some((x.total_cmp(&y), (!overflows).then_some(sum)))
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::{ready_for_query, FieldDescription};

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
    fn shard(types: &[i32], rows: &[&str]) -> Vec<BytesMut> {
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

    fn failure(code: &str) -> Vec<BytesMut> {
        vec![
            error_message(&with_sqlstate(code, "failed")),
            ready_for_query(false),
        ]
    }

    /// The reply to the shards' replies, each message of it in text: its
    /// code, and what a row, a CommandComplete or an error says.
    fn gather(plan: Plan, formats: &[i16], shards: &[Vec<BytesMut>]) -> Vec<String> {
        let mut gather = Gather::new(plan, formats).unwrap();
        let mut reply = BytesMut::new();
        for shard in shards {
            reply.put(gather.reply(&shard.concat()).unwrap());
        }
        reply.put(gather.end());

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
        split_messages(&reply)
            .unwrap()
            .iter()
            .map(|message| format!("{} {}", message[0] as char, said(message)))
            .collect()
    }

    fn combine<const N: usize>(aggregates: [Aggregate; N]) -> Plan {
        Plan::Combine(aggregates.into())
    }

    const ALL: Plan = Plan::Append { limit: u64::MAX };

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
            assert_eq!(gather(Plan::Append { limit }, &[], &shards), reply);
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

        let mut gather = Gather::new(combine([Count, Sum, Max, Min]), &[1, 1, 0, 1]).unwrap();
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
        let mut gather = Gather::new(plan, &[1]).unwrap();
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
            (NUMERIC_OID, Aggregate::Sum, "NaN", "1"),
            (NUMERIC_OID, Aggregate::Max, "1", "Infinity"),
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

        for plan in [|| Plan::Append { limit: 2 }, || combine([Aggregate::Sum])] {
            assert_eq!(gather(plan(), &[], &pieces), gather(plan(), &[], &shards));
        }
        // A piece that isn't whole messages
        let mut gather = Gather::new(ALL, &[]).unwrap();
        assert!(gather.reply(&shards[0][0][..7]).is_err());
    }

    #[test]
    fn datafusion_merges_no_replies() {
        assert!(Gather::new(Plan::DataFusion, &[]).is_none());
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
            (Max, NUMERIC_OID, "NaN", "1", None),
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
            (Sum, FLOAT8_OID, "1e+20", "1", Some("100000000000000000000")),
            (Sum, FLOAT8_OID, "Infinity", "1", Some("Infinity")),
            (Sum, FLOAT8_OID, "Infinity", "-Infinity", Some("NaN")),
            (Sum, FLOAT8_OID, "1e308", "1e308", None),
            (Min, FLOAT8_OID, "1.5e-07", "-Infinity", Some("-Infinity")),
            // To Postgres, nothing is greater than NaN.
            (Max, FLOAT8_OID, "NaN", "Infinity", Some("NaN")),
            (Min, FLOAT8_OID, "NaN", "Infinity", Some("Infinity")),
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
}
