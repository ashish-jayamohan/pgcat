//! `avg` as Postgres has it, in a statement pgcat answers with DataFusion.
//!
//! Postgres's avg of integers or numerics is a numeric with as many
//! decimals as Postgres gives the quotient of their sum and count
//! (`gather::quotient`). These may differ from row to row, which the type
//! of a DataFusion column can't, so this avg is the numeric's text, in a
//! field marked `TEXT_OF_NUMERIC`. `read_as_numbers` has a plan read that
//! text as a number where it's compared, and `Round` rounds it as
//! Postgres's round does. The avg of floats is a float8, as DataFusion's.

use std::collections::HashMap;
use std::mem;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Int64Type};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{internal_err, plan_err, DFSchemaRef, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::math::round;
use datafusion::functions_aggregate::average::avg_udaf;
use datafusion::logical_expr::expr::{Cast, ScalarFunction};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    cast, Accumulator, AggregateUDFImpl, ColumnarValue, Expr, LogicalPlan, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};

use super::gather::quotient;
use crate::codec::NUMERIC_OID;

/// The metadata key that marks the field of an avg that is a numeric's
/// text.
const TEXT_OF_NUMERIC: &str = "pgcat.avg";

/// The type an avg's text is read as, to be compared. It has all of the
/// avg's digits, but the last decimals of one with more than 38.
const NUMBER: DataType = DataType::Decimal256(76, 38);

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct Avg {
    signature: Signature,
}

impl Avg {
    pub(super) fn new() -> Avg {
        Avg {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

/// Whether an avg of values of this type is a numeric's text.
fn of_numbers(of: &DataType) -> bool {
    matches!(of, DataType::Decimal128(..))
}

impl AggregateUDFImpl for Avg {
    fn name(&self) -> &str {
        "avg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// An integer is summed as a numeric of no decimals.
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(vec![match types {
            [of] if of.is_integer() => DataType::Decimal128(38, 0),
            [DataType::Decimal128(_, scale)] => DataType::Decimal128(38, *scale),
            [DataType::Float32 | DataType::Float64 | DataType::Null] => DataType::Float64,
            _ => return plan_err!("pgcat has no avg of {types:?}"),
        }])
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match of_numbers(&types[0]) {
            true => Ok(DataType::Utf8),
            false => avg_udaf().return_type(types),
        }
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let of = self.return_type(&[fields[0].data_type().clone()])?;
        let field = Field::new(self.name(), of, true);
        Ok(Arc::new(match of_numbers(fields[0].data_type()) {
            true => field.with_metadata(HashMap::from([(TEXT_OF_NUMERIC.into(), "".into())])),
            false => field,
        }))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let DataType::Decimal128(_, scale) = *args.expr_fields[0].data_type() else {
            return avg_udaf().accumulator(args);
        };
        if args.is_distinct {
            return plan_err!("pgcat has no avg(DISTINCT) of integers or numerics");
        }
        Ok(Box::new(Sum {
            sum: 0,
            count: 0,
            scale,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let DataType::Decimal128(_, scale) = *args.input_fields[0].data_type() else {
            return avg_udaf().inner().state_fields(args);
        };
        let field =
            |name: &str, of| Arc::new(Field::new(format!("{}[{name}]", args.name), of, true));
        Ok(vec![
            field("sum", DataType::Decimal128(38, scale)),
            field("count", DataType::Int64),
        ])
    }
}

/// The sum of the values of an avg, in units of their last decimal, and
/// how many they are.
#[derive(Debug)]
struct Sum {
    sum: i128,
    count: i64,
    scale: i8,
}

impl Sum {
    fn add(&mut self, sum: i128, count: i64) -> Result<()> {
        let too_big = || DataFusionError::Execution("the sum of avg is too big for pgcat".into());
        self.sum = self.sum.checked_add(sum).ok_or_else(too_big)?;
        self.count += count;
        Ok(())
    }
}

impl Accumulator for Sum {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for value in values[0].as_primitive::<Decimal128Type>().iter().flatten() {
            self.add(value, 1)?;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let sums = states[0].as_primitive::<Decimal128Type>().iter();
        let counts = states[1].as_primitive::<Int64Type>().iter();
        for (sum, count) in sums.zip(counts) {
            self.add(sum.unwrap_or(0), count.unwrap_or(0))?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Decimal128(Some(self.sum), 38, self.scale),
            ScalarValue::Int64(Some(self.count)),
        ])
    }

    /// The sum divided by the count, as `gather::quotient` makes Postgres's
    /// quotient. NULL of no values.
    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.count == 0 {
            return Ok(ScalarValue::Utf8(None));
        }
        let sum = ScalarValue::Decimal128(Some(self.sum), 38, self.scale).to_string();
        let avg = quotient(NUMERIC_OID, &sum, &self.count.to_string());
        let too_big = || DataFusionError::Execution("avg is too big for pgcat".into());
        Ok(ScalarValue::Utf8(Some(avg.ok_or_else(too_big)?)))
    }

    fn size(&self) -> usize {
        mem::size_of_val(self)
    }
}

/// DataFusion's `round`, but of an avg's text it rounds the number the text
/// is, half away from zero, to a numeric of as many decimals as asked (0 to
/// 38), as Postgres's round does.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct Round {
    signature: Signature,
}

impl Round {
    pub(super) fn new() -> Round {
        let text = |of: Vec<DataType>| TypeSignature::Exact([vec![DataType::Utf8], of].concat());
        let round = round().signature().type_signature.clone();
        let of = vec![round, text(vec![]), text(vec![DataType::Int64])];
        Round {
            signature: Signature::one_of(of, Volatility::Immutable),
        }
    }
}

/// The decimals asked of round, if it's of an avg's text: 0 without a
/// second argument. Refused if they aren't a constant from 0 to 38.
fn decimals(args: &[FieldRef], scalars: &[Option<&ScalarValue>]) -> Result<Option<i8>> {
    if !args[0].metadata().contains_key(TEXT_OF_NUMERIC) {
        return Ok(None);
    }
    match scalars.get(1) {
        None => Ok(Some(0)),
        Some(Some(ScalarValue::Int64(Some(decimals @ 0..=38)))) => Ok(Some(*decimals as i8)),
        _ => refused(),
    }
}

impl ScalarUDFImpl for Round {
    fn name(&self) -> &str {
        "round"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!("round's type is of its arguments")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        match decimals(args.arg_fields, args.scalar_arguments)? {
            Some(decimals) => Ok(Arc::new(Field::new(
                self.name(),
                DataType::Decimal128(38, decimals),
                true,
            ))),
            None => round().return_field_from_args(args),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.arg_fields[0].data_type() {
            DataType::Utf8 => {
                let number = args.args[0].cast_to(&NUMBER, None)?;
                number.cast_to(args.return_field.data_type(), None)
            }
            _ => round().invoke_with_args(args),
        }
    }
}

/// Whether a field is an avg's text, not yet cast to another type.
fn is_avg(field: &Field) -> bool {
    field.data_type() == &DataType::Utf8 && field.metadata().contains_key(TEXT_OF_NUMERIC)
}

/// The plan, where an avg that is a numeric's text is read as a number:
/// compared in a filter, ordered by, or cast to a type other than text or
/// a float. It can be output as it is, rounded, or cast to text or a
/// float, which read the text. Any other use of it is refused, as pgcat
/// can't give it the decimals Postgres would.
pub(super) fn read_as_numbers(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| {
        let inputs = plan
            .inputs()
            .into_iter()
            .map(|input| Arc::clone(input.schema()));
        let inputs: Vec<DFSchemaRef> = inputs.collect();
        let is_text = |expr: &Expr| match expr {
            Expr::Column(column) => inputs.iter().any(|schema| {
                let field = schema.qualified_field_from_column(column);
                field.is_ok_and(|(_, field)| is_avg(field))
            }),
            _ => false,
        };
        // A union or a DISTINCT would compare the texts.
        if let LogicalPlan::Union(_) | LogicalPlan::Distinct(_) = plan {
            let mut fields = inputs.iter().flat_map(|schema| schema.fields().iter());
            if fields.any(|field| is_avg(field)) {
                return refused();
            }
        }
        let compared = matches!(plan, LogicalPlan::Filter(_) | LogicalPlan::Sort(_));
        let projected = matches!(plan, LogicalPlan::Projection(_));
        plan.map_expressions(|expr| {
            let output = match &expr {
                Expr::Alias(alias) => &alias.expr,
                expr => expr,
            };
            if projected && is_text(output) {
                return Ok(Transformed::no(expr));
            }
            expr.transform_down(|expr| match expr {
                Expr::Cast(Cast { expr: avg, field }) if is_text(&avg) => {
                    let read = match field.data_type() {
                        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => *avg,
                        DataType::Float32 | DataType::Float64 => *avg,
                        _ => cast(*avg, NUMBER),
                    };
                    let expr = Expr::Cast(Cast {
                        expr: Box::new(read),
                        field,
                    });
                    Ok(Transformed::new(expr, true, TreeNodeRecursion::Jump))
                }
                Expr::ScalarFunction(ScalarFunction { ref func, .. }) if func.name() == "round" => {
                    Ok(Transformed::new(expr, false, TreeNodeRecursion::Jump))
                }
                expr if is_text(&expr) && compared => {
                    let expr = cast(expr, NUMBER);
                    Ok(Transformed::new(expr, true, TreeNodeRecursion::Jump))
                }
                expr if is_text(&expr) => refused(),
                expr => Ok(Transformed::no(expr)),
            })
        })
    })
    .data()
}

fn refused<T>() -> Result<T> {
    plan_err!("pgcat answers avg of integers or numerics as it is, compared, ordered by or rounded, but not in another expression")
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Decimal128Array, Int64Array, StringArray};
    use datafusion::config::ConfigOptions;

    use super::*;

    fn avg(scale: i8, values: &[i128]) -> ScalarValue {
        let mut sum = Sum {
            sum: 0,
            count: 0,
            scale,
        };
        let values = Decimal128Array::from(values.to_vec()).with_precision_and_scale(38, scale);
        sum.update_batch(&[Arc::new(values.unwrap())]).unwrap();
        sum.evaluate().unwrap()
    }

    #[test]
    fn avg_has_the_decimals_of_postgres() {
        // SELECT avg(x) FROM (VALUES (1), (2), (2)) v(x) is 1.6666666666666667.
        assert_eq!(avg(0, &[1, 2, 2]), ScalarValue::from("1.6666666666666667"));
        // Of numerics 1.10 and 2.20, 1.6500000000000000.
        assert_eq!(avg(2, &[110, 220]), ScalarValue::from("1.6500000000000000"));
        assert_eq!(avg(0, &[]), ScalarValue::Utf8(None));
    }

    #[test]
    fn avg_of_shards_is_their_sum_and_count() {
        let mut sum = Sum {
            sum: 0,
            count: 0,
            scale: 0,
        };
        let sums = Decimal128Array::from(vec![Some(3), None, Some(2)]);
        let counts = Int64Array::from(vec![Some(2), None, Some(1)]);
        sum.merge_batch(&[
            Arc::new(sums.with_precision_and_scale(38, 0).unwrap()),
            Arc::new(counts),
        ])
        .unwrap();
        assert_eq!(
            sum.evaluate().unwrap(),
            ScalarValue::from("1.6666666666666667")
        );
    }

    #[test]
    fn a_sum_too_big_is_an_error() {
        let mut sum = Sum {
            sum: i128::MAX,
            count: 1,
            scale: 0,
        };
        assert!(sum.add(1, 1).is_err());
    }

    fn rounded(text: &str, decimals: i64) -> ScalarValue {
        let args = vec![
            ColumnarValue::Array(Arc::new(StringArray::from(vec![text]))),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(decimals))),
        ];
        let arg_fields = vec![
            Avg::new()
                .return_field(&[Arc::new(Field::new("x", DataType::Decimal128(38, 0), true))])
                .unwrap(),
            Arc::new(Field::new("n", DataType::Int64, true)),
        ];
        let n = ScalarValue::Int64(Some(decimals));
        let return_field = Round::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None, Some(&n)],
            })
            .unwrap();
        let args = ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        };
        let ColumnarValue::Array(out) = Round::new().invoke_with_args(args).unwrap() else {
            panic!("round gave a scalar");
        };
        ScalarValue::try_from_array(&out, 0).unwrap()
    }

    #[test]
    fn round_of_an_avg_is_half_away_from_zero() {
        assert_eq!(
            rounded("2.345", 2),
            ScalarValue::Decimal128(Some(235), 38, 2)
        );
        assert_eq!(
            rounded("-2.345", 2),
            ScalarValue::Decimal128(Some(-235), 38, 2)
        );
        assert_eq!(rounded("0.5", 0), ScalarValue::Decimal128(Some(1), 38, 0));
        assert_eq!(
            rounded("1.6666666666666667", 5),
            ScalarValue::Decimal128(Some(166667), 38, 5)
        );
    }
}
