//! Times in the session's TimeZone, as Postgres has them, in a statement
//! pgcat answers with DataFusion. A timestamptz column is of DataFusion's
//! type of an instant in that zone, which its functions honour: its date,
//! time of day, truncation and parts. Here are the zone Arrow reads for
//! Postgres's TimeZone, the text of an instant as Postgres writes it, and
//! the casts of a plan that have to be in the session's zone.

use std::borrow::Cow;

use chrono::{DateTime, Duration, NaiveDateTime, NaiveTime, Offset, TimeZone, Timelike};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::plan_err;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::error::Result;
use datafusion::functions::datetime::to_local_time;
use datafusion::logical_expr::expr::{Cast, ScalarFunction};
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;
use datafusion::optimizer::AnalyzerRule;

/// The zone Arrow reads for Postgres's TimeZone: its name, or its fixed
/// offset. Postgres reads and writes an offset as POSIX does, with west of
/// UTC positive: `<-08>+08` and `+05:30` are 8 and 5:30 hours behind UTC,
/// which Arrow reads as `-08:00` and `-05:30`. `None` for a zone Arrow
/// can't read, such as a POSIX rule of daylight saving time.
pub(super) fn arrow_zone(time_zone: &str) -> Option<String> {
    let west = match time_zone.split_once('>') {
        Some((_, west)) => west,
        None if time_zone.starts_with(['+', '-']) => time_zone,
        None => return time_zone.parse::<Tz>().ok().map(|_| time_zone.into()),
    };
    let (sign, west) = match west.strip_prefix('-') {
        Some(west) => ('+', west),
        None => ('-', west.strip_prefix('+').unwrap_or(west)),
    };
    let (hours, minutes) = west.split_once(':').unwrap_or((west, "0"));
    let hours: u8 = hours.parse().ok()?;
    let minutes: u8 = minutes.parse().ok()?;
    let zone = format!("{sign}{hours:02}:{minutes:02}");
    zone.parse::<Tz>().ok().map(|_| zone)
}

/// The time an instant (`micros` since 1970) is in a zone, as Postgres
/// writes it: the local time as `text` writes it, then the offset, with
/// minutes and seconds only if it has them.
pub(super) fn zoned_text(
    micros: i64,
    zone: &Tz,
    text: impl Fn(i64) -> Option<String>,
) -> Option<String> {
    let utc = DateTime::from_timestamp_micros(micros)?.naive_utc();
    let offset = zone.offset_from_utc_datetime(&utc).fix().local_minus_utc();
    let local = text(micros + i64::from(offset) * 1_000_000)?;
    let sign = if offset < 0 { '-' } else { '+' };
    let (hours, minutes, seconds) = (
        offset.abs() / 3600,
        offset.abs() / 60 % 60,
        offset.abs() % 60,
    );
    let mut offset = format!("{sign}{hours:02}");
    if minutes != 0 || seconds != 0 {
        offset += &format!(":{minutes:02}");
    }
    if seconds != 0 {
        offset += &format!(":{seconds:02}");
    }
    Some(local + &offset)
}

fn is_text(of: &DataType) -> bool {
    matches!(
        of,
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    )
}

fn is_time(of: &DataType) -> bool {
    matches!(
        of,
        DataType::Timestamp(..) | DataType::Date32 | DataType::Time64(_)
    )
}

/// A timestamptz in text as Arrow reads it. Postgres writes the offset of
/// a time from before its zone had a whole number of minutes with seconds
/// (`-07:52:58`): such a time is written in UTC instead.
pub(super) fn whole_minutes(text: &str) -> Cow<'_, str> {
    let in_utc = || {
        let (local, offset) = text.split_at(text.len().checked_sub(9)?);
        let west = match offset.as_bytes()[0] {
            b'+' => false,
            b'-' => true,
            _ => return None,
        };
        let offset = NaiveTime::parse_from_str(&offset[1..], "%H:%M:%S").ok()?;
        let mut offset = Duration::seconds(offset.num_seconds_from_midnight().into());
        if west {
            offset = -offset;
        }
        let local = NaiveDateTime::parse_from_str(local, "%Y-%m-%d %H:%M:%S%.f").ok()?;
        Some(
            (local - offset)
                .format("%Y-%m-%d %H:%M:%S%.f+00")
                .to_string(),
        )
    };
    in_utc().map_or(Cow::Borrowed(text), Cow::Owned)
}

/// The plan, where a timestamptz cast to a timestamp is its time in the
/// session's zone, not in UTC. `to_char`, whose format isn't Postgres's,
/// and a cast of a time to text are refused.
pub(super) fn local_times(plan: LogicalPlan, options: &ConfigOptions) -> Result<LogicalPlan> {
    // Coerced first, so a cast DataFusion adds, as of a timestamptz
    // compared with a date, is in the session's zone too.
    let plan = TypeCoercion::new().analyze(plan, options)?;
    plan.transform_up_with_subqueries(|plan| {
        let schema = plan.inputs().first().map(|input| input.schema().clone());
        let type_of = |expr: &Expr| expr.get_type(schema.as_ref()?).ok();
        plan.map_expressions(|expr| {
            expr.transform_up(|expr| match expr {
                Expr::ScalarFunction(ScalarFunction { func, .. }) if func.name() == "to_char" => {
                    plan_err!("pgcat doesn't answer to_char on the rows of every shard")
                }
                // Arrow's text of a time isn't Postgres's.
                Expr::Cast(Cast { expr, field })
                    if is_text(field.data_type())
                        && type_of(&expr).as_ref().is_some_and(is_time) =>
                {
                    plan_err!("pgcat doesn't write a time as text on the rows of every shard")
                }
                Expr::Cast(Cast {
                    expr: instant,
                    field,
                }) if matches!(field.data_type(), DataType::Timestamp(_, None)) => {
                    match type_of(&instant) {
                        Some(DataType::Timestamp(_, Some(_))) => {
                            let local = Box::new(to_local_time().call(vec![*instant]));
                            Ok(Transformed::yes(Expr::Cast(Cast { expr: local, field })))
                        }
                        _ => Ok(Transformed::no(Expr::Cast(Cast {
                            expr: instant,
                            field,
                        }))),
                    }
                }
                expr => Ok(Transformed::no(expr)),
            })
        })
    })
    .data()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_in_seconds_are_read_in_utc() {
        assert_eq!(
            whole_minutes("1880-01-01 04:07:02-07:52:58"),
            "1880-01-01 12:00:00+00"
        );
        assert_eq!(
            whole_minutes("1960-01-01 11:15:30.5-00:44:30"),
            "1960-01-01 12:00:00.500+00"
        );
        assert_eq!(
            whole_minutes("1880-01-01 17:21:10+05:21:10"),
            "1880-01-01 12:00:00+00"
        );
        // Whole minutes are Arrow's to read.
        assert_eq!(
            whole_minutes("2024-06-01 05:30:15-07"),
            "2024-06-01 05:30:15-07"
        );
        assert_eq!(
            whole_minutes("2024-06-01 18:00:15+05:30"),
            "2024-06-01 18:00:15+05:30"
        );
    }

    #[test]
    fn postgres_time_zones_are_read() {
        assert_eq!(
            arrow_zone("America/Los_Angeles").as_deref(),
            Some("America/Los_Angeles")
        );
        assert_eq!(arrow_zone("UTC").as_deref(), Some("UTC"));
        // SET TIME ZONE -8, and INTERVAL '+05:30' HOUR TO MINUTE.
        assert_eq!(arrow_zone("<-08>+08").as_deref(), Some("-08:00"));
        assert_eq!(arrow_zone("<+05:30>-05:30").as_deref(), Some("+05:30"));
        // SET TimeZone = '+05:30', kept as written; and one Arrow can't read.
        assert_eq!(arrow_zone("+05:30").as_deref(), Some("-05:30"));
        assert_eq!(arrow_zone("-04:45").as_deref(), Some("+04:45"));
        assert_eq!(arrow_zone("UTC+3"), None);
        assert_eq!(arrow_zone("EST5EDT,M3.2.0,M11.1.0"), None);
    }

    #[test]
    fn an_instant_is_written_as_postgres_writes_it() {
        let text = |micros: i64| {
            Some(
                DateTime::from_timestamp_micros(micros)?
                    .format("%Y-%m-%d %H:%M:%S")
                    .to_string(),
            )
        };
        // 2024-06-02 03:30:00 UTC.
        let micros = 1_717_299_000_000_000;
        let zoned = |zone: &str| zoned_text(micros, &zone.parse().unwrap(), text).unwrap();
        assert_eq!(zoned("America/Los_Angeles"), "2024-06-01 20:30:00-07");
        assert_eq!(zoned("Asia/Kolkata"), "2024-06-02 09:00:00+05:30");
        assert_eq!(zoned("Asia/Kathmandu"), "2024-06-02 09:15:00+05:45");
        assert_eq!(zoned("UTC"), "2024-06-02 03:30:00+00");
        // Monrovia was 44 minutes 30 seconds behind UTC, in 1960.
        let micros = -302_387_400_000_000;
        let zone = "Africa/Monrovia".parse().unwrap();
        assert_eq!(
            zoned_text(micros, &zone, text).unwrap(),
            "1960-06-02 02:45:30-00:44:30"
        );
    }
}
