//! Conversions between Postgres and Arrow values: the Arrow type a column
//! of a Postgres type is read as, the digits of a `numeric`'s text, and the
//! answer's values written as Postgres writes them, in text or binary.

use bytes::Bytes;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Float32Type, Float64Type, Time64MicrosecondType, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion::common::plan_datafusion_err;
use datafusion::error::Result;

use super::{DATE_OID, DAYS_TO_2000, MICROS_TO_2000, TIMESTAMPTZ_OID, TIMESTAMP_OID, TIME_OID};
use crate::codec::{
    convert, float_text, BOOL_OID, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NAME_OID,
    NUMERIC_OID, TEXT_OID, UUID_OID, VARCHAR_OID,
};
use crate::scatter::zone::zoned_text;

/// The precision and scale of a numeric written as text: (4, 2) for
/// `12.50`, and also for `1250e-2`. `None` if the precision is over 38, the
/// most a `Decimal128` holds, or the text can't be read.
pub(super) fn digits(numeric: &str) -> Option<(u8, i8)> {
    let (digits, exponent) = match numeric.split_once(['e', 'E']) {
        Some((digits, exponent)) => (digits, exponent.parse::<i64>().ok()?),
        None => (numeric, 0),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let count = |digits: &str| digits.bytes().filter(u8::is_ascii_digit).count() as i64;
    let scale = count(fraction).checked_sub(exponent)?.max(0);
    let whole = count(whole).checked_add(exponent)?.max(1);
    let precision = whole.checked_add(scale).filter(|digits| *digits <= 38)?;
    Some((precision as u8, scale as i8))
}

/// The Arrow type that text values of a column of Postgres type `type_oid`
/// (with `modifier`) are cast to. `Null` for a type that isn't supported,
/// and for an unconstrained `numeric` or one that a `Decimal128` can't
/// hold.
pub(super) fn column_type(type_oid: i32, modifier: i32, zone: &str) -> DataType {
    match type_oid {
        BOOL_OID => DataType::Boolean,
        INT2_OID => DataType::Int16,
        INT4_OID => DataType::Int32,
        INT8_OID => DataType::Int64,
        FLOAT4_OID => DataType::Float32,
        FLOAT8_OID => DataType::Float64,
        TEXT_OID | VARCHAR_OID | NAME_OID | UUID_OID => DataType::Utf8,
        DATE_OID => DataType::Date32,
        TIMESTAMP_OID => DataType::Timestamp(TimeUnit::Microsecond, None),
        TIMESTAMPTZ_OID => DataType::Timestamp(TimeUnit::Microsecond, Some(zone.into())),
        TIME_OID => DataType::Time64(TimeUnit::Microsecond),
        // The type modifier of numeric(precision, scale) is
        // `(precision << 16 | scale) + 4`.
        NUMERIC_OID => {
            let (precision, scale) = ((modifier - 4) >> 16, (modifier - 4) & 0xffff);
            match modifier >= 4 && precision <= 38 && scale <= precision {
                true => DataType::Decimal128(precision as u8, scale as i8),
                // A numeric without precision and scale has any number of
                // digits. One with a precision over 38 or a scale over its
                // precision, which a Decimal128 can't hold, is handled the
                // same way.
                false => DataType::Null,
            }
        }
        _ => DataType::Null,
    }
}

/// A column of the answer as text, written as Postgres writes it.
fn text(column: &ArrayRef) -> Result<StringArray> {
    Ok(match column.data_type() {
        DataType::Boolean => {
            let values = column.as_boolean().iter();
            values
                .map(|value| value.map(|value| if value { "t" } else { "f" }))
                .collect()
        }
        DataType::Float32 => {
            let values = column.as_primitive::<Float32Type>().iter();
            values.map(|value| value.map(float_text)).collect()
        }
        DataType::Float64 => {
            let values = column.as_primitive::<Float64Type>().iter();
            values.map(|value| value.map(float_text)).collect()
        }
        // A timestamptz is written as its local time in the column's zone,
        // followed by that zone's offset; a timestamp without a zone as it
        // is.
        DataType::Timestamp(_, zone) => {
            let micros = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
            let micros = cast(column, &micros)?;
            let values = micros.as_primitive::<TimestampMicrosecondType>().iter();
            match zone {
                Some(zone) => {
                    let zone: Tz = zone.parse()?;
                    let text = |micros| zoned_text(micros, &zone, timestamp_text);
                    values.map(|value| value.and_then(text)).collect()
                }
                None => values.map(|value| value.and_then(timestamp_text)).collect(),
            }
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let values = column.as_primitive::<Time64MicrosecondType>().iter();
            let text = |micros: i64| timestamp_text(micros).map(|text| text[11..].to_string());
            values.map(|value| value.and_then(text)).collect()
        }
        _ => cast(column, &DataType::Utf8)?.as_string::<i32>().clone(),
    })
}

/// The values of a column of the answer of Postgres type `type_oid`, in
/// `format`: 0 for text, 1 for binary.
pub(super) fn written(column: &ArrayRef, type_oid: i32, format: i16) -> Result<Vec<Option<Bytes>>> {
    let bytes = |value: &[u8]| Bytes::copy_from_slice(value);
    Ok(match (format, column.data_type()) {
        (1, DataType::Date32) => {
            let days = column.as_primitive::<Date32Type>().iter();
            days.map(|days| Some(bytes(&days?.wrapping_sub(DAYS_TO_2000).to_be_bytes())))
                .collect()
        }
        (1, DataType::Time64(TimeUnit::Microsecond)) => {
            let micros = column.as_primitive::<Time64MicrosecondType>().iter();
            micros
                .map(|micros| Some(bytes(&micros?.to_be_bytes())))
                .collect()
        }
        (1, DataType::Timestamp(_, zone)) => {
            let micros = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
            let micros = cast(column, &micros)?;
            let micros = micros.as_primitive::<TimestampMicrosecondType>().iter();
            micros
                .map(|micros| Some(bytes(&micros?.wrapping_sub(MICROS_TO_2000).to_be_bytes())))
                .collect()
        }
        _ => {
            let value = |text: Option<&str>| {
                let value = text.map(|text| convert(type_oid, text.as_bytes(), 0, format));
                let unwritten = |_| plan_datafusion_err!("a column isn't written in binary");
                Ok(value.transpose().map_err(unwritten)?.map(Bytes::from))
            };
            text(column)?.iter().map(value).collect::<Result<_>>()?
        }
    })
}

/// The date and time `micros` microseconds after 1970-01-01, with the
/// fraction of a second cut after its last nonzero digit (and left out if
/// it is zero).
fn timestamp_text(micros: i64) -> Option<String> {
    let time = chrono::DateTime::from_timestamp_micros(micros)?;
    let text = time.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
    Some(text.trim_end_matches('0').trim_end_matches('.').into())
}
