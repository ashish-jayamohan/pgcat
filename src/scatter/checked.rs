//! Integer and float arithmetic as Postgres does it, in a statement pgcat
//! answers. An integer literal is an `integer` if it fits one, as
//! `score * 50000000` is an `integer` product. `+`, `-`, `*` and a minus sign
//! fail with 22003 past their type's range, where DataFusion wraps around,
//! and so does a float's `/`, and a division by zero with 22012. The `sum` of
//! a `bigint` is a `numeric`, which doesn't overflow. A `real` next to an
//! integer is a `double precision`, `round` of a float rounds half to even,
//! and a float's text is Postgres's. A `char(n)` is refused, and a cast to
//! `varchar(n)` is cut to `n` characters.

use std::ops::ControlFlow;

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, StringArray};
use datafusion::arrow::compute::cast as cast_array;
use datafusion::arrow::compute::kernels::arity::try_binary;
use datafusion::arrow::compute::kernels::numeric::{add, mul, sub};
use datafusion::arrow::datatypes::{DataType, Float32Type, Float64Type};
use datafusion::arrow::error::ArrowError;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{plan_err, DFSchema, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::{ScalarFunction, WindowFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::logical_expr::{
    cast, lit, Aggregate, BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, WindowFunctionDefinition,
};

use super::local::PgRint;
use crate::codec::float_text;
use crate::messages::with_sqlstate;

const OUT_OF_RANGE: &str = "22003";
const DIVISION_BY_ZERO: &str = "22012";
const INVALID_LOG: &str = "2201E";
const INVALID_POWER: &str = "2201F";

/// The plan, before its parameters are put in, with integer literals that
/// fit an `integer` made ones. `LIMIT` and `VALUES` keep theirs.
pub(super) fn literals(plan: LogicalPlan) -> Result<LogicalPlan> {
    rewrite(plan, |expr, _| match expr {
        Expr::Literal(ScalarValue::Int64(Some(n)), field) if i32::try_from(n).is_ok() => Ok(
            Transformed::yes(Expr::Literal(ScalarValue::Int32(Some(n as i32)), field)),
        ),
        expr => Ok(Transformed::no(expr)),
    })
}

/// The plan, with arithmetic that fails past its type's range, the sum of a
/// `bigint` a `numeric`, and floats rounded and written as Postgres does.
pub(super) fn arithmetic(plan: LogicalPlan) -> Result<LogicalPlan> {
    rewrite(sorted_and_grouped(plan)?, |expr, schema| {
        let of = |expr: &Expr| expr.get_type(schema).ok();
        let integer = of(&expr).filter(is_integer);
        Ok(match (expr, integer) {
            (Expr::BinaryExpr(binary), _) => self::binary(binary, schema),
            (Expr::Cast(text), _)
                if is_text(text.field.data_type())
                    && of(&text.expr).is_some_and(|of| is_float(&of)) =>
            {
                let to = text.field.data_type().clone();
                Transformed::yes(cast(written(*text.expr), to))
            }
            (Expr::ScalarFunction(ScalarFunction { func, args }), _)
                if func.name() == "round"
                    && matches!(args.as_slice(), [x] if of(x).is_some_and(|of| is_float(&of))) =>
            {
                Transformed::yes(ScalarUDF::from(PgRint::new()).call(args))
            }
            (Expr::ScalarFunction(ScalarFunction { func, args }), _)
                if matches!(func.name(), "power" | "pow")
                    && of(&Expr::ScalarFunction(ScalarFunction::new_udf(
                        Arc::clone(&func),
                        args.clone(),
                    )))
                    .is_some_and(|of| is_float(&of)) =>
            {
                return plan_err!("power of floats isn't run across shards");
            }
            (Expr::ScalarFunction(ScalarFunction { func, args }), _)
                if Math::of(func.name(), &args).is_some()
                    && of(&args[0]).is_some_and(|of| is_float(&of) || is_integer(&of)) =>
            {
                let math = Math::of(func.name(), &args).unwrap();
                let udf = ScalarUDF::from(Math {
                    name: math,
                    signature: Signature::any(1, Volatility::Immutable),
                });
                Transformed::yes(udf.call(vec![cast(
                    args.into_iter().next().unwrap(),
                    DataType::Float64,
                )]))
            }
            (Expr::Negative(value), Some(of)) => {
                Transformed::yes(checked(Operator::Minus, cast(lit(0), of), *value))
            }
            (Expr::AggregateFunction(mut aggregate), _) => {
                let numeric = aggregate.func.name() == "sum"
                    && numeric_sum(&mut aggregate.params.args, schema);
                let distinct =
                    aggregate.params.distinct && zeros(&mut aggregate.params.args, schema);
                Transformed::new_transformed(
                    Expr::AggregateFunction(aggregate),
                    numeric || distinct,
                )
            }
            (Expr::WindowFunction(mut window), _) => {
                let numeric = is_sum(&window) && numeric_sum(&mut window.params.args, schema);
                let params = &mut window.params;
                let ordered = params.order_by.iter_mut().map(|sort| &mut sort.expr);
                let keyed = zeros(params.partition_by.iter_mut().chain(ordered), schema);
                Transformed::new_transformed(Expr::WindowFunction(window), numeric || keyed)
            }
            (expr, _) => Transformed::no(expr),
        })
    })
}

/// The plan, with `f` applied to every expression of it and of its
/// subqueries, each node's schema made again for the types it changes. A
/// changed output keeps its name, which the nodes above read it by.
fn rewrite(
    plan: LogicalPlan,
    f: impl Fn(Expr, &DFSchema) -> Result<Transformed<Expr>>,
) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| {
        if let LogicalPlan::Limit(_) | LogicalPlan::Values(_) = plan {
            return Ok(Transformed::no(plan));
        }
        let plan = plan.recompute_schema()?;
        let schema = match plan.inputs().as_slice() {
            [input] => Arc::clone(input.schema()),
            _ => Arc::clone(plan.schema()),
        };
        let names = NamePreserver::new(&plan);
        let plan = plan.map_expressions(|expr| {
            let name = names.save(&expr);
            let expr = expr.transform_up(|expr| f(expr, &schema))?;
            Ok(expr.update_data(|expr| name.restore(expr)))
        })?;
        plan.map_data(LogicalPlan::recompute_schema)
    })
    .data()
}

/// `left op right` as Postgres does it. A `real` next to an integer is a
/// `double precision`, as Postgres casts both to one, and a float next to
/// `||` is its text. Arithmetic of integers or of floats fails past their
/// type's range.
fn binary(BinaryExpr { left, op, right }: BinaryExpr, schema: &DFSchema) -> Transformed<Expr> {
    let (mut left, mut right) = (*left, *right);
    let (Ok(mut left_of), Ok(mut right_of)) = (left.get_type(schema), right.get_type(schema))
    else {
        return Transformed::no(Expr::BinaryExpr(BinaryExpr::new(
            left.into(),
            op,
            right.into(),
        )));
    };
    let mut changed = true;
    // A float on either side casts both the same way: one case for each side.
    #[allow(clippy::if_same_then_else)]
    if op == Operator::StringConcat && is_float(&left_of) {
        (left, left_of) = (written(left), DataType::Utf8);
    } else if op == Operator::StringConcat && is_float(&right_of) {
        (right, right_of) = (written(right), DataType::Utf8);
    } else if is_float(&left_of)
        && (is_integer(&right_of) || is_decimal(&right_of))
        && left_of != right_of
    {
        (left, left_of) = (cast(left, DataType::Float64), DataType::Float64);
        (right, right_of) = (cast(right, DataType::Float64), DataType::Float64);
    } else if is_float(&right_of)
        && (is_integer(&left_of) || is_decimal(&left_of))
        && left_of != right_of
    {
        (left, left_of) = (cast(left, DataType::Float64), DataType::Float64);
        (right, right_of) = (cast(right, DataType::Float64), DataType::Float64);
    } else {
        changed = false;
    }
    let of = BinaryTypeCoercer::new(&left_of, &op, &right_of)
        .get_result_type()
        .ok();
    // Of integers or floats only: a float next to a numeric is the numeric
    // guard's to refuse. A float's `/` fails as Postgres's does too, and an
    // integer's already does.
    let number = |of: &DataType| is_integer(of) || is_float(of);
    let checks = |of: &DataType| {
        number(&left_of)
            && number(&right_of)
            && match op {
                Operator::Plus | Operator::Minus | Operator::Multiply => true,
                Operator::Divide => is_float(of),
                _ => false,
            }
    };
    match of {
        Some(of) if checks(&of) => {
            Transformed::yes(checked(op, cast(left, of.clone()), cast(right, of)))
        }
        _ => Transformed::new_transformed(
            Expr::BinaryExpr(BinaryExpr::new(left.into(), op, right.into())),
            changed,
        ),
    }
}

fn is_float(of: &DataType) -> bool {
    matches!(of, DataType::Float32 | DataType::Float64)
}

fn is_decimal(of: &DataType) -> bool {
    matches!(of, DataType::Decimal128(..) | DataType::Decimal256(..))
}

fn is_text(of: &DataType) -> bool {
    matches!(
        of,
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    )
}

fn is_integer(of: &DataType) -> bool {
    matches!(of, DataType::Int16 | DataType::Int32 | DataType::Int64)
}

fn is_sum(window: &WindowFunction) -> bool {
    matches!(&window.fun, WindowFunctionDefinition::AggregateUDF(sum) if sum.name() == "sum")
}

/// Makes the argument of a `sum` of a `bigint` a `numeric`, which the sum
/// of any number of them fits. False if it isn't one.
fn numeric_sum(args: &mut [Expr], schema: &DFSchema) -> bool {
    let [arg] = args else { return false };
    let bigint = arg.get_type(schema).is_ok_and(|of| of == DataType::Int64);
    if bigint {
        *arg = cast(arg.clone(), DataType::Decimal128(38, 0));
    }
    bigint
}

/// `left op right`, of one integer type, failing past its range.
fn checked(op: Operator, left: Expr, right: Expr) -> Expr {
    let udf = Checked {
        op,
        signature: Signature::any(2, Volatility::Immutable),
    };
    ScalarUDF::from(udf).call(vec![left, right])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Checked {
    op: Operator,
    signature: Signature,
}

impl ScalarUDFImpl for Checked {
    fn name(&self) -> &str {
        match self.op {
            Operator::Plus => "pg_add",
            Operator::Minus => "pg_sub",
            Operator::Multiply => "pg_mul",
            _ => "pg_div",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] =
            [&args.args[0], &args.args[1]].map(|arg| arg.to_array(args.number_rows));
        let (left, right) = (left?, right?);
        if is_float(left.data_type()) {
            return Ok(ColumnarValue::Array(floats(self.op, &left, &right)?));
        }
        let kernel = match self.op {
            Operator::Plus => add,
            Operator::Minus => sub,
            _ => mul,
        };
        match kernel(&left, &right) {
            Ok(result) => Ok(ColumnarValue::Array(result)),
            Err(ArrowError::ArithmeticOverflow(_)) => {
                let name = match left.data_type() {
                    DataType::Int16 => "smallint",
                    DataType::Int32 => "integer",
                    _ => "bigint",
                };
                let why = ArrowError::ArithmeticOverflow(format!("{name} out of range"));
                Err(DataFusionError::ArrowError(Box::new(why), None))
            }
            Err(error) => Err(error.into()),
        }
    }
}

/// `left op right` of floats of one type, failing as Postgres's does: past
/// the type's range, at 0 of numbers that aren't, and by a zero divisor.
fn floats(op: Operator, left: &ArrayRef, right: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let of = left.data_type();
    let (left, right) = (
        cast_array(left, &DataType::Float64)?,
        cast_array(right, &DataType::Float64)?,
    );
    let out: Float64Array = try_binary(
        left.as_primitive::<Float64Type>(),
        right.as_primitive::<Float64Type>(),
        |a, b| {
            if op == Operator::Divide && b == 0.0 && !a.is_nan() {
                return Err(ArrowError::DivideByZero);
            }
            let result = match op {
                Operator::Plus => a + b,
                Operator::Minus => a - b,
                Operator::Multiply => a * b,
                _ => a / b,
            };
            // A real's is a double's rounded, as both are exact to past twice
            // a real's digits.
            let result = if *of == DataType::Float32 {
                result as f32 as f64
            } else {
                result
            };
            let (a_finite, b_finite) = (a.is_finite() || a.is_nan(), b.is_finite() || b.is_nan());
            let overflow = a_finite && (b_finite || op == Operator::Divide);
            let underflow = match op {
                Operator::Multiply => a != 0.0 && b != 0.0,
                Operator::Divide => a != 0.0 && b_finite,
                _ => false,
            };
            let why = match () {
                _ if result.is_infinite() && overflow => "value out of range: overflow",
                _ if result == 0.0 && underflow => "value out of range: underflow",
                _ => return Ok(result),
            };
            Err(ArrowError::ArithmeticOverflow(why.into()))
        },
    )?;
    cast_array(&out, of)
}

/// A float's text, as Postgres writes it.
fn written(float: Expr) -> Expr {
    ScalarUDF::from(Written {
        signature: Signature::any(1, Volatility::Immutable),
    })
    .call(vec![float])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Written {
    signature: Signature,
}

impl ScalarUDFImpl for Written {
    fn name(&self) -> &str {
        "pg_float_text"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let floats = args.args[0].to_array(args.number_rows)?;
        let text: StringArray = match floats.data_type() {
            DataType::Float32 => floats
                .as_primitive::<Float32Type>()
                .iter()
                .map(|x| x.map(float_text))
                .collect(),
            _ => floats
                .as_primitive::<Float64Type>()
                .iter()
                .map(|x| x.map(float_text))
                .collect(),
        };
        Ok(ColumnarValue::Array(Arc::new(text)))
    }
}

/// The statement, with each unnamed column of its outer `SELECT` named
/// apart, for DataFusion, which can't have two of one name. The client's
/// are the shard's.
pub(super) fn named_apart(
    mut statement: datafusion::sql::parser::Statement,
) -> datafusion::sql::parser::Statement {
    use datafusion::sql::sqlparser::ast::{self, Ident, SelectItem, SetExpr};
    if let datafusion::sql::parser::Statement::Statement(statement) = &mut statement {
        if let ast::Statement::Query(query) = statement.as_mut() {
            if let SetExpr::Select(select) = query.body.as_mut() {
                for (at, item) in select.projection.iter_mut().enumerate() {
                    if let SelectItem::UnnamedExpr(expr) = item {
                        let expr =
                            std::mem::replace(expr, ast::Expr::Value(ast::Value::Null.into()));
                        let alias = Ident::new(format!("pgcat_column_{at}"));
                        *item = SelectItem::ExprWithAlias { expr, alias };
                    }
                }
            }
        }
    }
    statement
}

/// Fails a statement with a cast to `char(n)` or a `char(n)` literal, which
/// DataFusion reads as text, without the rules of its padding, or a cast to
/// `varchar(n)` that `cut_varchar` left, which it doesn't cut to `n` characters.
pub(super) fn refuse_char(statement: &datafusion::sql::parser::Statement) -> Result<()> {
    use datafusion::sql::sqlparser::ast::{self, visit_expressions, TypedString};
    let datafusion::sql::parser::Statement::Statement(statement) = statement else {
        return Ok(());
    };
    let is_char = |of: &ast::DataType| match of {
        ast::DataType::Char(_) | ast::DataType::Character(_) => true,
        ast::DataType::Varchar(length)
        | ast::DataType::CharacterVarying(length)
        | ast::DataType::CharVarying(length) => length.is_some(),
        ast::DataType::Custom(name, modifiers) => {
            let name = name.to_string().to_lowercase();
            name.ends_with("bpchar") || name.ends_with("varchar") && !modifiers.is_empty()
        }
        _ => false,
    };
    let char = visit_expressions(statement.as_ref(), |expr| match expr {
        ast::Expr::Cast { data_type, .. }
        | ast::Expr::TypedString(TypedString { data_type, .. })
            if is_char(data_type) =>
        {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    });
    if char.is_break() {
        return plan_err!("a char(n) or varchar(n) isn't read across shards");
    }
    Ok(())
}

/// Writes a cast to `varchar(n)` as `left(CAST(x AS varchar), n)`: Postgres
/// cuts an explicit cast to `n` characters, and DataFusion ignores the `n`.
pub(super) fn cut_varchar(statement: &mut datafusion::sql::parser::Statement) {
    use datafusion::sql::sqlparser::ast::{
        self, visit_expressions_mut, CastKind, CharLengthUnits, CharacterLength,
    };
    use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};
    let datafusion::sql::parser::Statement::Statement(statement) = statement else {
        return;
    };
    let _ = visit_expressions_mut(statement.as_mut(), |expr| {
        let ast::Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            data_type:
                ast::DataType::Varchar(length)
                | ast::DataType::CharacterVarying(length)
                | ast::DataType::CharVarying(length),
            format: None,
            ..
        } = expr
        else {
            return ControlFlow::<()>::Continue(());
        };
        // A length of 0, or in octets, stays for refuse_char.
        let Some(CharacterLength::IntegerLength {
            length: n @ 1..,
            unit: None | Some(CharLengthUnits::Characters),
        }) = *length
        else {
            return ControlFlow::Continue(());
        };
        let Ok(mut left) = Parser::new(&PostgreSqlDialect {})
            .try_with_sql(&format!("left(NULL, {n})"))
            .and_then(|mut parser| parser.parse_expr())
        else {
            return ControlFlow::Continue(());
        };
        if let ast::Expr::Function(ast::Function {
            args: ast::FunctionArguments::List(list),
            ..
        }) = &mut left
        {
            if let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(first))) =
                list.args.first_mut()
            {
                let ast::Expr::Cast { data_type, .. } = expr else {
                    unreachable!()
                };
                *data_type = ast::DataType::Varchar(None);
                *first = std::mem::replace(expr, ast::Expr::Value(ast::Value::Null.into()));
                *expr = left;
            }
        }
        ControlFlow::Continue(())
    });
}

/// The plan, with a float's -0 made 0 where rows are sorted or grouped by
/// it, as Postgres's -0 equals 0.
fn sorted_and_grouped(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| match plan {
        LogicalPlan::Sort(mut sort) => {
            let schema = Arc::clone(sort.input.schema());
            let keyed = zeros(sort.expr.iter_mut().map(|sort| &mut sort.expr), &schema);
            Ok(Transformed::new_transformed(LogicalPlan::Sort(sort), keyed))
        }
        LogicalPlan::Aggregate(aggregate) => {
            let names = NamePreserver::new_for_projection();
            let mut group = aggregate.group_expr.clone();
            let saved: Vec<_> = group.iter().map(|expr| names.save(expr)).collect();
            if !zeros(group.iter_mut(), aggregate.input.schema()) {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            }
            let group = group
                .into_iter()
                .zip(saved)
                .map(|(expr, name)| name.restore(expr))
                .collect();
            let aggregate = Aggregate::try_new(aggregate.input, group, aggregate.aggr_expr)?;
            Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
        }
        plan => Ok(Transformed::no(plan)),
    })
    .data()
}

/// Makes each float of `exprs` one whose -0 is 0. False if none is a float.
fn zeros<'a>(exprs: impl IntoIterator<Item = &'a mut Expr>, schema: &DFSchema) -> bool {
    let mut any = false;
    for expr in exprs {
        if expr.get_type(schema).is_ok_and(|of| is_float(&of)) {
            let float = std::mem::replace(expr, lit(0));
            *expr = ScalarUDF::from(Math {
                name: "zero",
                signature: Signature::any(1, Volatility::Immutable),
            })
            .call(vec![float]);
            any = true;
        }
    }
    any
}

/// A float function as Postgres's, which fails where it isn't defined or
/// is past a double's range, or `zero`: -0 made 0.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Math {
    name: &'static str,
    signature: Signature,
}

impl Math {
    /// The name of one of a float, if `name` is one. `log` of one number is
    /// Postgres's `log10`.
    fn of(name: &str, args: &[Expr]) -> Option<&'static str> {
        match (name, args.len()) {
            ("log" | "log10", 1) => Some("log10"),
            ("ln", 1) => Some("ln"),
            ("sqrt", 1) => Some("sqrt"),
            ("exp", 1) => Some("exp"),
            _ => None,
        }
    }
}

impl ScalarUDFImpl for Math {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let x = args.args[0].to_array(args.number_rows)?;
        if self.name == "zero" {
            return Ok(ColumnarValue::Array(match x.data_type() {
                DataType::Float32 => Arc::new(
                    x.as_primitive::<Float32Type>()
                        .unary::<_, Float32Type>(|x| x + 0.0),
                ),
                _ => Arc::new(
                    x.as_primitive::<Float64Type>()
                        .unary::<_, Float64Type>(|x| x + 0.0),
                ),
            }));
        }
        let fail = |code, why| Err(ArrowError::ExternalError(Box::new(Failure(code, why))));
        let out: Float64Array = x.as_primitive::<Float64Type>().try_unary(|x| {
            let y = match self.name {
                "ln" => x.ln(),
                "log10" => x.log10(),
                "sqrt" => x.sqrt(),
                _ => x.exp(),
            };
            let finite = x.is_finite();
            match self.name {
                "sqrt" if x < 0.0 => fail(
                    INVALID_POWER,
                    "cannot take square root of a negative number",
                ),
                "exp" if y.is_infinite() && finite => {
                    fail(OUT_OF_RANGE, "value out of range: overflow")
                }
                "exp" if y == 0.0 && finite => fail(OUT_OF_RANGE, "value out of range: underflow"),
                "ln" | "log10" if x == 0.0 => fail(INVALID_LOG, "cannot take logarithm of zero"),
                "ln" | "log10" if x < 0.0 => {
                    fail(INVALID_LOG, "cannot take logarithm of a negative number")
                }
                _ => Ok(y),
            }
        })?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// An error of Postgres's: its code, and why.
#[derive(Debug)]
struct Failure(&'static str, &'static str);

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.1)
    }
}

impl std::error::Error for Failure {}

/// Why a statement fails as Postgres would say it, for an error of
/// arithmetic: a value out of its type's range, or a division by zero.
pub(super) fn failure(error: &DataFusionError) -> Option<String> {
    let DataFusionError::ArrowError(error, _) = error else {
        return None;
    };
    match &**error {
        ArrowError::ArithmeticOverflow(why) => Some(with_sqlstate(OUT_OF_RANGE, why)),
        ArrowError::DivideByZero => Some(with_sqlstate(DIVISION_BY_ZERO, "division by zero")),
        ArrowError::ExternalError(error) => {
            let Failure(code, why) = error.downcast_ref::<Failure>()?;
            Some(with_sqlstate(code, why))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        Decimal128Array, Float32Array, Int16Array, Int32Array, Int64Array, RecordBatch,
    };
    use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
    use datafusion::config::Dialect;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use datafusion::sql::parser::Statement;

    fn parse(sql: &str) -> Statement {
        SessionContext::new()
            .state()
            .sql_to_statement(sql, &Dialect::PostgreSQL)
            .unwrap()
    }

    fn test_schema() -> Arc<ArrowSchema> {
        Arc::new(ArrowSchema::new(vec![
            Field::new("i2", DataType::Int16, true),
            Field::new("i4", DataType::Int32, true),
            Field::new("i8", DataType::Int64, true),
            Field::new("f4", DataType::Float32, true),
            Field::new("f8", DataType::Float64, true),
            Field::new("d", DataType::Decimal128(10, 2), true),
            Field::new("s", DataType::Utf8, true),
        ]))
    }

    struct Row {
        i2: Option<i16>,
        i4: Option<i32>,
        i8: Option<i64>,
        f4: Option<f32>,
        f8: Option<f64>,
        d: Option<i128>,
        s: Option<&'static str>,
    }

    impl Default for Row {
        fn default() -> Self {
            Self {
                i2: Some(1),
                i4: Some(1),
                i8: Some(1),
                f4: Some(1.0),
                f8: Some(1.0),
                d: Some(100),
                s: Some("abc"),
            }
        }
    }

    fn batch_of(rows: &[Row]) -> RecordBatch {
        let i2: Int16Array = rows.iter().map(|r| r.i2).collect();
        let i4: Int32Array = rows.iter().map(|r| r.i4).collect();
        let i8: Int64Array = rows.iter().map(|r| r.i8).collect();
        let f4: Float32Array = rows.iter().map(|r| r.f4).collect();
        let f8: Float64Array = rows.iter().map(|r| r.f8).collect();
        let d: Decimal128Array = rows
            .iter()
            .map(|r| r.d)
            .collect::<Decimal128Array>()
            .with_precision_and_scale(10, 2)
            .unwrap();
        let s: StringArray = rows.iter().map(|r| r.s).collect();
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(i2),
                Arc::new(i4),
                Arc::new(i8),
                Arc::new(f4),
                Arc::new(f8),
                Arc::new(d),
                Arc::new(s),
            ],
        )
        .unwrap()
    }

    async fn context_with(rows: &[Row]) -> SessionContext {
        let ctx = SessionContext::new();
        let table = MemTable::try_new(test_schema(), vec![vec![batch_of(rows)]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
        ctx
    }

    async fn rewrite_plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan> {
        let state = ctx.state();
        let mut statement = state.sql_to_statement(sql, &Dialect::PostgreSQL)?;
        cut_varchar(&mut statement);
        refuse_char(&statement)?;
        let plan = match state.statement_to_plan(statement.clone()).await {
            Err(error) if error.to_string().contains("unique expression names") => {
                state.statement_to_plan(named_apart(statement)).await?
            }
            plan => plan?,
        };
        let plan = literals(plan)?;
        arithmetic(plan)
    }

    async fn eval(sql: &str, rows: &[Row]) -> Result<Vec<RecordBatch>> {
        let ctx = context_with(rows).await;
        let plan = rewrite_plan(&ctx, sql).await?;
        ctx.execute_logical_plan(plan).await?.collect().await
    }

    async fn eval_failure(sql: &str, rows: &[Row]) -> Option<String> {
        let err = eval(sql, rows).await.expect_err(sql);
        failure(err.find_root())
    }

    #[tokio::test]
    async fn integer_literals_within_i32_become_int32_except_in_limit_and_values() {
        let ctx = context_with(&[Row::default()]).await;
        let state = ctx.state();

        let plan = state
            .statement_to_plan(parse(
                "SELECT 0, 42, 2147483647, -2147483648, 2147483648, -2147483649, 'x', 1.5, true FROM t LIMIT 5",
            ))
            .await
            .unwrap();
        let rewritten = literals(plan).unwrap();
        let display = rewritten.display_indent().to_string();

        assert!(display.contains("Int32(0)"), "{display}");
        assert!(display.contains("Int32(42)"), "{display}");
        assert!(display.contains("Int32(2147483647)"), "{display}");
        assert!(display.contains("Int64(2147483648)"), "{display}");
        assert!(display.contains("Int64(-2147483649)"), "{display}");
        assert!(display.contains("Limit: skip=0, fetch=5"), "{display}");
        assert!(display.contains("Utf8(\"x\")"), "{display}");

        let values_plan = state
            .statement_to_plan(parse("SELECT * FROM (VALUES (1), (2)) AS v(x)"))
            .await
            .unwrap();
        let values_rewritten = literals(values_plan).unwrap();
        let values_display = values_rewritten.display_indent().to_string();
        assert!(
            values_display.contains("Values: (Int64(1))"),
            "{values_display}"
        );

        // Subqueries also narrow their integer literals.
        let sub_plan = state
            .statement_to_plan(parse("SELECT x FROM (SELECT 7 AS x FROM t) sub"))
            .await
            .unwrap();
        let sub_rewritten = literals(sub_plan).unwrap();
        assert!(
            sub_rewritten
                .display_indent()
                .to_string()
                .contains("Int32(7)"),
            "{}",
            sub_rewritten.display_indent()
        );
    }

    #[tokio::test]
    async fn integer_addition_subtraction_and_multiplication_are_rewritten_and_checked() {
        let ctx = context_with(&[Row {
            i2: Some(10),
            i4: Some(20),
            i8: Some(30),
            ..Default::default()
        }])
        .await;
        let plan = rewrite_plan(&ctx, "SELECT i2 + i2, i4 - 5, i8 * 2::bigint FROM t")
            .await
            .unwrap();
        let display = plan.display_indent().to_string();
        assert!(display.contains("pg_add("), "{display}");
        assert!(display.contains("pg_sub("), "{display}");
        assert!(display.contains("pg_mul("), "{display}");

        let batches = eval(
            "SELECT i2 + i2, i4 - 5, i8 * 2::bigint FROM t",
            &[Row {
                i2: Some(10),
                i4: Some(20),
                i8: Some(30),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int16Type>()
                .value(0),
            20
        );
        assert_eq!(
            batches[0]
                .column(1)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .value(0),
            15
        );
        assert_eq!(
            batches[0]
                .column(2)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            60
        );
    }

    #[tokio::test]
    async fn integer_overflow_fails_with_sqlstate_22003_for_each_width_and_operator() {
        let cases = [
            (
                "SELECT i2 + 1::smallint FROM t",
                Row {
                    i2: Some(i16::MAX),
                    ..Default::default()
                },
                "smallint out of range",
            ),
            (
                "SELECT i2 - 1::smallint FROM t",
                Row {
                    i2: Some(i16::MIN),
                    ..Default::default()
                },
                "smallint out of range",
            ),
            (
                "SELECT i2 * 2::smallint FROM t",
                Row {
                    i2: Some(i16::MAX),
                    ..Default::default()
                },
                "smallint out of range",
            ),
            (
                "SELECT i4 + 1 FROM t",
                Row {
                    i4: Some(i32::MAX),
                    ..Default::default()
                },
                "integer out of range",
            ),
            (
                "SELECT i4 - 1 FROM t",
                Row {
                    i4: Some(i32::MIN),
                    ..Default::default()
                },
                "integer out of range",
            ),
            (
                "SELECT i4 * 2 FROM t",
                Row {
                    i4: Some(i32::MAX),
                    ..Default::default()
                },
                "integer out of range",
            ),
            (
                "SELECT i8 + 1 FROM t",
                Row {
                    i8: Some(i64::MAX),
                    ..Default::default()
                },
                "bigint out of range",
            ),
            (
                "SELECT i8 - 1 FROM t",
                Row {
                    i8: Some(i64::MIN),
                    ..Default::default()
                },
                "bigint out of range",
            ),
            (
                "SELECT i8 * 2 FROM t",
                Row {
                    i8: Some(i64::MAX),
                    ..Default::default()
                },
                "bigint out of range",
            ),
        ];
        for (sql, row, expected_msg) in cases {
            assert_eq!(
                eval_failure(sql, &[row]).await,
                Some(with_sqlstate("22003", expected_msg)),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn unary_minus_on_integers_is_checked_and_negating_min_fails() {
        let ctx = context_with(&[Row::default()]).await;
        let plan = rewrite_plan(&ctx, "SELECT -i2, -i4, -i8, -f8 FROM t")
            .await
            .unwrap();
        let display = plan.display_indent().to_string();
        assert!(
            display.contains("pg_sub(CAST(Int32(0) AS Int16), t.i2)"),
            "{display}"
        );
        assert!(
            display.contains("pg_sub(CAST(Int32(0) AS Int32), t.i4)"),
            "{display}"
        );
        assert!(
            display.contains("pg_sub(CAST(Int32(0) AS Int64), t.i8)"),
            "{display}"
        );
        // Float negation is left untouched.
        assert!(display.contains("(- t.f8)"), "{display}");

        let cases = [
            (
                "SELECT -i2 FROM t",
                Row {
                    i2: Some(i16::MIN),
                    ..Default::default()
                },
                "smallint out of range",
            ),
            (
                "SELECT -i4 FROM t",
                Row {
                    i4: Some(i32::MIN),
                    ..Default::default()
                },
                "integer out of range",
            ),
            (
                "SELECT -i8 FROM t",
                Row {
                    i8: Some(i64::MIN),
                    ..Default::default()
                },
                "bigint out of range",
            ),
        ];
        for (sql, row, expected_msg) in cases {
            assert_eq!(
                eval_failure(sql, &[row]).await,
                Some(with_sqlstate("22003", expected_msg)),
                "{sql}"
            );
        }

        let batches = eval(
            "SELECT -i2, -i4, -i8 FROM t",
            &[Row {
                i2: Some(7),
                i4: Some(-8),
                i8: Some(9),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int16Type>()
                .value(0),
            -7
        );
        assert_eq!(
            batches[0]
                .column(1)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .value(0),
            8
        );
        assert_eq!(
            batches[0]
                .column(2)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            -9
        );
    }

    #[tokio::test]
    async fn integer_division_and_modulo_by_zero_fail_with_sqlstate_22012() {
        let ctx = context_with(&[Row::default()]).await;
        let plan = rewrite_plan(&ctx, "SELECT i2 / i2, i4 % i4, i8 / i8 FROM t")
            .await
            .unwrap();
        let display = plan.display_indent().to_string();
        assert!(!display.contains("pg_div("), "{display}");

        for sql in [
            "SELECT 1::smallint / i2 FROM t",
            "SELECT 1 / i4 FROM t",
            "SELECT 1::bigint / i8 FROM t",
            "SELECT 1::smallint % i2 FROM t",
            "SELECT 1 % i4 FROM t",
            "SELECT 1::bigint % i8 FROM t",
        ] {
            let zero = Row {
                i2: Some(0),
                i4: Some(0),
                i8: Some(0),
                ..Default::default()
            };
            assert_eq!(
                eval_failure(sql, &[zero]).await,
                Some(with_sqlstate("22012", "division by zero")),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn integer_min_divided_by_minus_one_fails_with_sqlstate_22003() {
        let cases = [
            (
                "SELECT i2 / (-1)::smallint FROM t",
                Row {
                    i2: Some(i16::MIN),
                    ..Default::default()
                },
            ),
            (
                "SELECT i4 / (-1) FROM t",
                Row {
                    i4: Some(i32::MIN),
                    ..Default::default()
                },
            ),
            (
                "SELECT i8 / (-1)::bigint FROM t",
                Row {
                    i8: Some(i64::MIN),
                    ..Default::default()
                },
            ),
        ];
        for (sql, row) in cases {
            let err = eval(sql, &[row]).await.expect_err(sql);
            let msg = failure(err.find_root());
            assert!(
                msg.as_deref().is_some_and(|m| m.starts_with("\x0022003\0")),
                "{sql}: got {msg:?} (raw: {err:?})"
            );
        }
    }

    #[tokio::test]
    async fn integer_min_modulo_minus_one_returns_zero_as_postgres_does() {
        let i2 = eval(
            "SELECT i2 % (-1)::smallint FROM t",
            &[Row {
                i2: Some(i16::MIN),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
        assert_eq!(
            i2[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int16Type>()
                .value(0),
            0
        );

        let i4 = eval(
            "SELECT i4 % (-1) FROM t",
            &[Row {
                i4: Some(i32::MIN),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
        assert_eq!(
            i4[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .value(0),
            0
        );

        let i8 = eval(
            "SELECT i8 % (-1)::bigint FROM t",
            &[Row {
                i8: Some(i64::MIN),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
        assert_eq!(
            i8[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            0
        );
    }

    #[tokio::test]
    async fn nested_arithmetic_and_nulls_evaluate_correctly() {
        let batches = eval(
            "SELECT (i4 + 2) * (i4 - 1), -(i2 + 3::smallint), i4 + 1 FROM t",
            &[
                Row {
                    i2: Some(4),
                    i4: Some(5),
                    ..Default::default()
                },
                Row {
                    i2: None,
                    i4: None,
                    ..Default::default()
                },
            ],
        )
        .await
        .unwrap();
        let c0 = batches[0]
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int32Type>();
        let c1 = batches[0]
            .column(1)
            .as_primitive::<datafusion::arrow::datatypes::Int16Type>();
        let c2 = batches[0]
            .column(2)
            .as_primitive::<datafusion::arrow::datatypes::Int32Type>();
        assert_eq!(c0.value(0), 28);
        assert!(c0.is_null(1));
        assert_eq!(c1.value(0), -7);
        assert!(c1.is_null(1));
        assert_eq!(c2.value(0), 6);
        assert!(c2.is_null(1));

        // Overflow inside a nested subexpression fails even when the outer expression would fit.
        assert_eq!(
            eval_failure(
                "SELECT (i4 + 1) - 1 FROM t",
                &[Row {
                    i4: Some(i32::MAX),
                    ..Default::default()
                }],
            )
            .await,
            Some(with_sqlstate("22003", "integer out of range"))
        );
    }

    #[tokio::test]
    async fn float_arithmetic_checks_overflow_underflow_and_division_by_zero() {
        let ctx = context_with(&[Row::default()]).await;
        let plan = rewrite_plan(&ctx, "SELECT f4 + f4, f4 - f4, f8 * f8, f8 / f8 FROM t")
            .await
            .unwrap();
        let display = plan.display_indent().to_string();
        assert!(display.contains("pg_add("), "{display}");
        assert!(display.contains("pg_sub("), "{display}");
        assert!(display.contains("pg_mul("), "{display}");
        assert!(display.contains("pg_div("), "{display}");

        // Overflow and underflow for Float64 and Float32.
        let overflow_cases = [
            (
                "SELECT f8 * 10.0::double precision FROM t",
                Row {
                    f8: Some(1e308),
                    ..Default::default()
                },
            ),
            (
                "SELECT f8 + f8 FROM t",
                Row {
                    f8: Some(1e308),
                    ..Default::default()
                },
            ),
            (
                "SELECT f4 * 10.0::real FROM t",
                Row {
                    f4: Some(3e38),
                    ..Default::default()
                },
            ),
            (
                "SELECT f4 / 1e-10::real FROM t",
                Row {
                    f4: Some(1e35),
                    ..Default::default()
                },
            ),
        ];
        for (sql, row) in overflow_cases {
            assert_eq!(
                eval_failure(sql, &[row]).await,
                Some(with_sqlstate("22003", "value out of range: overflow")),
                "{sql}"
            );
        }

        let underflow_cases = [
            (
                "SELECT f8 / 1e30::double precision FROM t",
                Row {
                    f8: Some(1e-308),
                    ..Default::default()
                },
            ),
            (
                "SELECT f8 * f8 FROM t",
                Row {
                    f8: Some(1e-200),
                    ..Default::default()
                },
            ),
            (
                "SELECT f4 / 1e10::real FROM t",
                Row {
                    f4: Some(1e-38),
                    ..Default::default()
                },
            ),
            (
                "SELECT f4 * f4 FROM t",
                Row {
                    f4: Some(1e-25),
                    ..Default::default()
                },
            ),
        ];
        for (sql, row) in underflow_cases {
            assert_eq!(
                eval_failure(sql, &[row]).await,
                Some(with_sqlstate("22003", "value out of range: underflow")),
                "{sql}"
            );
        }

        // Division by zero (including 0/0 and Inf/0), but NaN/0 is NaN.
        for row in [
            Row {
                f8: Some(1.0),
                ..Default::default()
            },
            Row {
                f8: Some(0.0),
                ..Default::default()
            },
            Row {
                f8: Some(f64::INFINITY),
                ..Default::default()
            },
        ] {
            assert_eq!(
                eval_failure("SELECT f8 / 0.0::double precision FROM t", &[row]).await,
                Some(with_sqlstate("22012", "division by zero"))
            );
        }

        let nan_div_zero = eval(
            "SELECT f8 / 0.0::double precision FROM t",
            &[Row {
                f8: Some(f64::NAN),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
        assert!(nan_div_zero[0]
            .column(0)
            .as_primitive::<Float64Type>()
            .value(0)
            .is_nan());

        // Infinity + 1 is Infinity (not overflow), 1 / Infinity is 0 (not underflow), 0 * tiny is 0.
        let special = eval(
            "SELECT f8 + 1.0::double precision, 1.0::double precision / f8, 0.0::double precision * 1e-308::double precision FROM t",
            &[Row { f8: Some(f64::INFINITY), ..Default::default() }],
        )
        .await
        .unwrap();
        assert!(special[0]
            .column(0)
            .as_primitive::<Float64Type>()
            .value(0)
            .is_infinite());
        assert_eq!(
            special[0].column(1).as_primitive::<Float64Type>().value(0),
            0.0
        );
        assert_eq!(
            special[0].column(2).as_primitive::<Float64Type>().value(0),
            0.0
        );
    }

    #[tokio::test]
    async fn real_next_to_integer_or_decimal_promotes_both_sides_to_float64() {
        let ctx = context_with(&[Row::default()]).await;
        for sql in [
            "SELECT f4 + i4 FROM t",
            "SELECT i4 + f4 FROM t",
            "SELECT f4 = i4 FROM t",
            "SELECT f4 + d FROM t",
            "SELECT d + f4 FROM t",
        ] {
            let plan = rewrite_plan(&ctx, sql).await.unwrap();
            let display = plan.display_indent().to_string();
            assert!(display.contains("AS Float64"), "{sql}: {display}");
        }

        let batches = eval(
            "SELECT f4 + i4, i4 + f4 FROM t",
            &[Row {
                f4: Some(1.5),
                i4: Some(2),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
        assert_eq!(batches[0].column(0).data_type(), &DataType::Float64);
        assert_eq!(
            batches[0].column(0).as_primitive::<Float64Type>().value(0),
            3.5
        );
        assert_eq!(
            batches[0].column(1).as_primitive::<Float64Type>().value(0),
            3.5
        );
    }

    #[tokio::test]
    async fn float_casts_and_string_concatenation_use_postgres_float_text() {
        let ctx = context_with(&[Row::default()]).await;
        let plan = rewrite_plan(
            &ctx,
            "SELECT CAST(f8 AS text), CAST(f4 AS varchar), f8 || s, s || f4 FROM t",
        )
        .await
        .unwrap();
        let display = plan.display_indent().to_string();
        assert_eq!(display.matches("pg_float_text(").count(), 4, "{display}");

        let batches = eval(
            "SELECT CAST(f8 AS text), CAST(f4 AS text), f8 || s, s || f4 FROM t",
            &[
                Row {
                    f4: Some(1.5),
                    f8: Some(2.0),
                    s: Some("x"),
                    ..Default::default()
                },
                Row {
                    f4: None,
                    f8: None,
                    s: Some("x"),
                    ..Default::default()
                },
            ],
        )
        .await
        .unwrap();
        let text_col = |idx: usize| {
            cast_array(batches[0].column(idx), &DataType::Utf8)
                .unwrap()
                .as_string::<i32>()
                .clone()
        };
        assert_eq!(text_col(0).value(0), "2");
        assert!(text_col(0).is_null(1));
        assert_eq!(text_col(1).value(0), "1.5");
        assert_eq!(text_col(2).value(0), "2x");
        assert_eq!(text_col(3).value(0), "x1.5");
    }

    #[tokio::test]
    async fn round_of_one_float_rounds_half_to_even_and_power_of_floats_is_refused() {
        let ctx = context_with(&[Row::default()]).await;
        let plan = rewrite_plan(&ctx, "SELECT round(f8), round(f8, 1) FROM t")
            .await
            .unwrap();
        let display = plan.display_indent().to_string();
        assert!(display.contains("pg_rint(t.f8)"), "{display}");
        // Two-argument round is left alone.
        assert!(display.contains("round(t.f8, Int32(1))"), "{display}");

        let batches = eval(
            "SELECT round(f8) FROM t",
            &[
                Row {
                    f8: Some(2.5),
                    ..Default::default()
                },
                Row {
                    f8: Some(3.5),
                    ..Default::default()
                },
            ],
        )
        .await
        .unwrap();
        let out = batches[0].column(0).as_primitive::<Float64Type>();
        assert_eq!(out.value(0), 2.0);
        assert_eq!(out.value(1), 4.0);

        for sql in [
            "SELECT power(f8, 2.0::double precision) FROM t",
            "SELECT pow(f4, 2.0::real) FROM t",
        ] {
            let err = rewrite_plan(&ctx, sql).await.expect_err(sql);
            assert!(
                err.to_string()
                    .contains("power of floats isn't run across shards"),
                "{sql}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn math_functions_fail_where_postgres_does_and_treat_log_as_log10() {
        let batches = eval(
            "SELECT log(100.0::double precision), log10(1000), ln(1.0::double precision), sqrt(9), exp(0) FROM t",
            &[Row::default()],
        )
        .await
        .unwrap();
        assert_eq!(
            batches[0].column(0).as_primitive::<Float64Type>().value(0),
            2.0
        );
        assert_eq!(
            batches[0].column(1).as_primitive::<Float64Type>().value(0),
            3.0
        );
        assert_eq!(
            batches[0].column(2).as_primitive::<Float64Type>().value(0),
            0.0
        );
        assert_eq!(
            batches[0].column(3).as_primitive::<Float64Type>().value(0),
            3.0
        );
        assert_eq!(
            batches[0].column(4).as_primitive::<Float64Type>().value(0),
            1.0
        );

        // Two-argument log is not rewritten to single-arg log10.
        let ctx = context_with(&[Row::default()]).await;
        let two_arg = rewrite_plan(&ctx, "SELECT log(2.0::double precision, f8) FROM t")
            .await
            .unwrap();
        assert!(!two_arg.display_indent().to_string().contains("log10("));

        let error_cases = [
            (
                "SELECT sqrt(f8) FROM t",
                -1.0,
                "2201F",
                "cannot take square root of a negative number",
            ),
            (
                "SELECT ln(f8) FROM t",
                0.0,
                "2201E",
                "cannot take logarithm of zero",
            ),
            (
                "SELECT ln(f8) FROM t",
                -1.0,
                "2201E",
                "cannot take logarithm of a negative number",
            ),
            (
                "SELECT log(f8) FROM t",
                0.0,
                "2201E",
                "cannot take logarithm of zero",
            ),
            (
                "SELECT log10(f8) FROM t",
                -2.0,
                "2201E",
                "cannot take logarithm of a negative number",
            ),
            (
                "SELECT exp(f8) FROM t",
                1000.0,
                "22003",
                "value out of range: overflow",
            ),
            (
                "SELECT exp(f8) FROM t",
                -1000.0,
                "22003",
                "value out of range: underflow",
            ),
        ];
        for (sql, val, code, msg) in error_cases {
            assert_eq!(
                eval_failure(
                    sql,
                    &[Row {
                        f8: Some(val),
                        ..Default::default()
                    }]
                )
                .await,
                Some(with_sqlstate(code, msg)),
                "{sql} ({val})"
            );
        }

        // Non-finite inputs to exp do not trigger finite overflow/underflow.
        let inf = eval(
            "SELECT exp(f8) FROM t",
            &[
                Row {
                    f8: Some(f64::INFINITY),
                    ..Default::default()
                },
                Row {
                    f8: Some(f64::NEG_INFINITY),
                    ..Default::default()
                },
            ],
        )
        .await
        .unwrap();
        let out = inf[0].column(0).as_primitive::<Float64Type>();
        assert!(out.value(0).is_infinite());
        assert_eq!(out.value(1), 0.0);
    }

    #[tokio::test]
    async fn sum_of_bigint_casts_to_decimal_and_does_not_overflow() {
        let ctx = context_with(&[Row::default()]).await;
        let plan = rewrite_plan(&ctx, "SELECT sum(i8), sum(i4), avg(i8) FROM t")
            .await
            .unwrap();
        let display = plan.display_indent().to_string();
        assert!(
            display.contains("sum(CAST(t.i8 AS Decimal128(38, 0)))"),
            "{display}"
        );
        assert!(display.contains("sum(t.i4)"), "{display}");
        assert!(display.contains("avg(t.i8)"), "{display}");

        let batches = eval(
            "SELECT sum(i8) FROM t",
            &[
                Row {
                    i8: Some(i64::MAX),
                    ..Default::default()
                },
                Row {
                    i8: Some(i64::MAX),
                    ..Default::default()
                },
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            batches[0].column(0).data_type(),
            &DataType::Decimal128(38, 0)
        );
        assert_eq!(
            batches[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Decimal128Type>()
                .value(0),
            i64::MAX as i128 * 2
        );

        let win_plan = rewrite_plan(&ctx, "SELECT sum(i8) OVER (PARTITION BY i4) FROM t")
            .await
            .unwrap();
        assert!(
            win_plan
                .display_indent()
                .to_string()
                .contains("CAST(t.i8 AS Decimal128(38, 0))"),
            "{}",
            win_plan.display_indent()
        );
    }

    #[tokio::test]
    async fn negative_zero_is_normalized_in_group_by_order_by_distinct_and_windows() {
        let ctx = context_with(&[Row::default()]).await;
        for sql in [
            "SELECT f8, count(*) FROM t GROUP BY f8",
            "SELECT f8 FROM t ORDER BY f8",
            "SELECT count(DISTINCT f8) FROM t",
            "SELECT sum(i4) OVER (PARTITION BY f8 ORDER BY f4) FROM t",
        ] {
            let plan = rewrite_plan(&ctx, sql).await.unwrap();
            let display = plan.display_indent().to_string();
            assert!(display.contains("zero("), "{sql}: {display}");
        }

        // Non-float grouping/sorting keys are not wrapped in zero().
        let non_float = rewrite_plan(
            &ctx,
            "SELECT i4, count(DISTINCT s) FROM t GROUP BY i4 ORDER BY i4",
        )
        .await
        .unwrap();
        assert!(!non_float.display_indent().to_string().contains("zero("));

        // -0.0 and +0.0 collapse into one group and one distinct value.
        let rows = [
            Row {
                f8: Some(-0.0),
                ..Default::default()
            },
            Row {
                f8: Some(0.0),
                ..Default::default()
            },
        ];
        let grouped = eval("SELECT count(*) FROM t GROUP BY f8", &rows)
            .await
            .unwrap();
        assert_eq!(grouped.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            grouped[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            2
        );

        let distinct = eval("SELECT count(DISTINCT f8) FROM t", &rows)
            .await
            .unwrap();
        assert_eq!(
            distinct[0]
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            1
        );
    }

    #[tokio::test]
    async fn expressions_without_checked_rewrites_are_left_alone() {
        let ctx = context_with(&[Row::default()]).await;
        let plan = rewrite_plan(
            &ctx,
            "SELECT i4 = i4, f8 < f8, s || s, CAST(i4 AS text), CAST(f8 AS integer), d + d FROM t",
        )
        .await
        .unwrap();
        let display = plan.display_indent().to_string();
        for udf in [
            "pg_add(",
            "pg_sub(",
            "pg_mul(",
            "pg_div(",
            "pg_float_text(",
            "pg_rint(",
            "zero(",
        ] {
            assert!(!display.contains(udf), "unexpected {udf} in {display}");
        }
    }

    #[test]
    fn named_apart_aliases_only_unnamed_outer_select_items() {
        let statement = named_apart(parse("SELECT 1, 1, a AS keep, * FROM t"));
        assert_eq!(
            statement.to_string(),
            "SELECT 1 AS pgcat_column_0, 1 AS pgcat_column_1, a AS keep, * FROM t"
        );

        let union = named_apart(parse("SELECT 1 UNION SELECT 2"));
        assert_eq!(union.to_string(), "SELECT 1 UNION SELECT 2");
    }

    #[test]
    fn cut_varchar_rewrites_positive_lengths_and_leaves_others_for_refuse_char() {
        let cases = [
            (
                "SELECT CAST(s AS varchar(5)) FROM t",
                "SELECT left(CAST(s AS VARCHAR), 5) FROM t",
            ),
            (
                "SELECT s::varchar(5) FROM t",
                "SELECT left(s::VARCHAR, 5) FROM t",
            ),
            (
                "SELECT CAST(s AS character varying(3)) FROM t",
                "SELECT left(CAST(s AS VARCHAR), 3) FROM t",
            ),
            (
                "SELECT CAST(s AS char varying(4)) FROM t",
                "SELECT left(CAST(s AS VARCHAR), 4) FROM t",
            ),
            (
                "SELECT CAST(CAST(s AS varchar(5)) AS varchar(3)) FROM t",
                "SELECT left(CAST(left(CAST(s AS VARCHAR), 5) AS VARCHAR), 3) FROM t",
            ),
            // Unbounded varchar, zero length, octets, and char(n) stay untouched.
            (
                "SELECT CAST(s AS varchar) FROM t",
                "SELECT CAST(s AS VARCHAR) FROM t",
            ),
            (
                "SELECT CAST(s AS varchar(0)) FROM t",
                "SELECT CAST(s AS VARCHAR(0)) FROM t",
            ),
            (
                "SELECT CAST(s AS varchar(5 OCTETS)) FROM t",
                "SELECT CAST(s AS VARCHAR(5 OCTETS)) FROM t",
            ),
            (
                "SELECT CAST(s AS char(5)) FROM t",
                "SELECT CAST(s AS CHAR(5)) FROM t",
            ),
        ];
        for (sql, expected) in cases {
            let mut stmt = parse(sql);
            cut_varchar(&mut stmt);
            assert_eq!(stmt.to_string(), expected, "{sql}");
        }
    }

    #[test]
    fn refuse_char_rejects_char_bpchar_and_bounded_varchar_and_allows_unbounded() {
        for sql in [
            "SELECT CAST(s AS char(5)) FROM t",
            "SELECT s::char(5) FROM t",
            "SELECT CAST(s AS character(5)) FROM t",
            "SELECT char(5) 'abc'",
            "SELECT s::bpchar FROM t",
            "SELECT s::pg_catalog.bpchar FROM t",
            "SELECT CAST(s AS varchar(5)) FROM t",
            "SELECT CAST(s AS character varying(5)) FROM t",
            "SELECT CAST(s AS char varying(5)) FROM t",
            "SELECT CAST(s AS varchar(0)) FROM t",
            "SELECT CAST(s AS varchar(5 OCTETS)) FROM t",
            "SELECT s::pg_catalog.varchar(5) FROM t",
        ] {
            let err = refuse_char(&parse(sql)).expect_err(sql);
            assert!(
                err.to_string()
                    .contains("a char(n) or varchar(n) isn't read across shards"),
                "{sql}: {err}"
            );
        }

        for sql in [
            "SELECT CAST(s AS varchar) FROM t",
            "SELECT CAST(s AS text) FROM t",
            "SELECT CAST(i4 AS bigint) FROM t",
        ] {
            assert!(refuse_char(&parse(sql)).is_ok(), "{sql}");
        }

        // After cut_varchar rewrites a positive varchar(n), refuse_char accepts it.
        let mut stmt = parse("SELECT CAST(s AS varchar(5)) FROM t");
        cut_varchar(&mut stmt);
        assert!(refuse_char(&stmt).is_ok());
    }

    #[test]
    fn failure_maps_checked_arrow_errors_to_postgres_sqlstates() {
        let ovf = DataFusionError::ArrowError(
            Box::new(ArrowError::ArithmeticOverflow(
                "integer out of range".into(),
            )),
            None,
        );
        assert_eq!(
            failure(&ovf),
            Some(with_sqlstate("22003", "integer out of range"))
        );

        let div = DataFusionError::ArrowError(Box::new(ArrowError::DivideByZero), None);
        assert_eq!(
            failure(&div),
            Some(with_sqlstate("22012", "division by zero"))
        );

        let ext = DataFusionError::ArrowError(
            Box::new(ArrowError::ExternalError(Box::new(Failure(
                INVALID_LOG,
                "cannot take logarithm of zero",
            )))),
            None,
        );
        assert_eq!(
            failure(&ext),
            Some(with_sqlstate("2201E", "cannot take logarithm of zero"))
        );

        let other_arrow = DataFusionError::ArrowError(
            Box::new(ArrowError::InvalidArgumentError("other".into())),
            None,
        );
        assert_eq!(failure(&other_arrow), None);

        let other_df = DataFusionError::Plan("not arithmetic".into());
        assert_eq!(failure(&other_df), None);
    }
}
