use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrowNativeTypeOp, AsArray, Decimal128Array, Decimal256Array, Float32Array,
    Float64Array, StringArray,
};
use datafusion::arrow::datatypes::{i256, DataType, Field, Float32Type, Float64Type};
use datafusion::common::{plan_datafusion_err, plan_err};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

/// Rounds `Decimal128`/`Decimal256` half-away-from-zero to scale 0.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct PgRoundDecimal {
    signature: Signature,
}

impl PgRoundDecimal {
    pub(super) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PgRoundDecimal {
    fn name(&self) -> &str {
        "pg_round_decimal"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types.first() {
            Some(DataType::Decimal128(p, s)) if *s > 0 => Ok(DataType::Decimal128((*p).max(1), 0)),
            Some(DataType::Decimal256(p, s)) if *s > 0 => Ok(DataType::Decimal256((*p).max(1), 0)),
            Some(other) => Ok(other.clone()),
            None => plan_err!("pg_round_decimal requires 1 argument"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        match array.data_type() {
            DataType::Decimal128(p, s) if *s > 0 => {
                let scale = 10_i128.pow(*s as u32);
                let half = scale / 2;
                let dec = array.as_primitive::<datafusion::arrow::datatypes::Decimal128Type>();
                let out: Decimal128Array = dec
                    .iter()
                    .map(|opt| {
                        opt.map(|v| {
                            let q = v / scale;
                            let r = v % scale;
                            if r >= half {
                                q + 1
                            } else if r <= -half {
                                q - 1
                            } else {
                                q
                            }
                        })
                    })
                    .collect();
                let out = out.with_precision_and_scale((*p).max(1), 0)?;
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            DataType::Decimal256(p, s) if *s > 0 => {
                let scale = i256::from_i128(10)
                    .pow_checked(*s as u32)
                    .map_err(|e| plan_datafusion_err!("{e}"))?;
                let half = scale / i256::from_i128(2);
                let one = i256::ONE;
                let neg_half = half.wrapping_neg();
                let dec = array.as_primitive::<datafusion::arrow::datatypes::Decimal256Type>();
                let out: Decimal256Array = dec
                    .iter()
                    .map(|opt| {
                        opt.map(|v| {
                            let q = v / scale;
                            let r = v % scale;
                            if r >= half {
                                q + one
                            } else if r <= neg_half {
                                q - one
                            } else {
                                q
                            }
                        })
                    })
                    .collect();
                let out = out.with_precision_and_scale((*p).max(1), 0)?;
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            _ => Ok(ColumnarValue::Array(array)),
        }
    }
}

/// Rounds `Float32`/`Float64` half-to-even (`rint`), matching PostgreSQL's
/// float-to-integer cast semantics.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(in crate::scatter) struct PgRint {
    signature: Signature,
}

impl PgRint {
    pub(in crate::scatter) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PgRint {
    fn name(&self) -> &str {
        "pg_rint"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        arg_types
            .first()
            .cloned()
            .ok_or_else(|| plan_datafusion_err!("pg_rint requires 1 argument"))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        match array.data_type() {
            DataType::Float32 => {
                let f = array.as_primitive::<Float32Type>();
                let out: Float32Array = f.iter().map(|v| v.map(f32::round_ties_even)).collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            DataType::Float64 => {
                let f = array.as_primitive::<Float64Type>();
                let out: Float64Array = f.iter().map(|v| v.map(f64::round_ties_even)).collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            _ => Ok(ColumnarValue::Array(array)),
        }
    }
}

/// Metadata key marking an unconstrained Postgres `numeric` column carried as
/// exact text (`Utf8`).
pub(super) const UNCONSTRAINED_NUMERIC: &str = "pgcat.numeric";

pub(super) fn is_unconstrained_numeric(field: &Field) -> bool {
    field.metadata().contains_key(UNCONSTRAINED_NUMERIC)
}

/// Canonical decimal string for Postgres `numeric` text equality: strips
/// leading/trailing zeros and normalizes `-0` to `0`, preserving specials.
pub(super) fn canonical_numeric(text: &str) -> String {
    let text = text.trim();
    if matches!(text, "NaN" | "Infinity" | "-Infinity") {
        return text.into();
    }
    let (neg, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (int, frac) = rest.split_once('.').unwrap_or((rest, ""));
    let int = int.trim_start_matches('0');
    let frac = frac.trim_end_matches('0');
    if int.is_empty() && frac.is_empty() {
        return "0".into();
    }
    let int = if int.is_empty() { "0" } else { int };
    let sign = if neg { "-" } else { "" };
    if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    }
}

/// Canonicalizes unconstrained `numeric` text for exact `count(DISTINCT ...)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct PgNumericKey {
    signature: Signature,
}

impl PgNumericKey {
    pub(super) fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PgNumericKey {
    fn name(&self) -> &str {
        "pg_numeric_key"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        let out: StringArray = array
            .as_string::<i32>()
            .iter()
            .map(|v| v.map(canonical_numeric))
            .collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}
