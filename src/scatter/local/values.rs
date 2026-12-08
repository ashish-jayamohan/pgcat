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

/// How many digits a numeric in text has, and how many of them follow its
/// point: 4 and 2 for `12.50`, as for `1250e-2`. `None` if they are more
/// than DataFusion keeps.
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

/// The type DataFusion reads a column of a Postgres type as, from its
/// values in text. `Null` for a type it doesn't read.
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
        // The modifier of numeric(precision, scale) is both, and 4.
        NUMERIC_OID => {
            let (precision, scale) = ((modifier - 4) >> 16, (modifier - 4) & 0xffff);
            match modifier >= 4 && precision <= 38 && scale <= precision {
                true => DataType::Decimal128(precision as u8, scale as i8),
                // A numeric without them has any number of digits.
                false => DataType::Null,
            }
        }
        _ => DataType::Null,
    }
}

/// A column of the answer, as Postgres writes its values.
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
        // An instant is written as its time in its zone, and that zone's offset.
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

/// The values of a column of the answer, of a Postgres type, in a format:
/// 0 text, 1 binary.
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

/// The time that is so many microseconds after 1970: its fraction of a
/// second ends at its last digit that isn't zero.
fn timestamp_text(micros: i64) -> Option<String> {
    let time = chrono::DateTime::from_timestamp_micros(micros)?;
    let text = time.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
    Some(text.trim_end_matches('0').trim_end_matches('.').into())
}
