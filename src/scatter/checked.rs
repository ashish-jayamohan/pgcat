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
    use datafusion::arrow::datatypes::{
        ArrowPrimitiveType, Decimal128Type, Field, Int16Type, Int32Type, Int64Type,
        Schema as ArrowSchema, UInt64Type,
    };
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

    impl Row {
        fn i2(mut self, v: i16) -> Self {
            self.i2 = Some(v);
            self
        }
        fn i4(mut self, v: i32) -> Self {
            self.i4 = Some(v);
            self
        }
        fn i8(mut self, v: i64) -> Self {
            self.i8 = Some(v);
            self
        }
        fn f4(mut self, v: f32) -> Self {
            self.f4 = Some(v);
            self
        }
        fn f8(mut self, v: f64) -> Self {
            self.f8 = Some(v);
            self
        }
        fn s(mut self, v: &'static str) -> Self {
            self.s = Some(v);
            self
        }
    }

    fn r() -> Row {
        Row::default()
    }

    fn val<T: ArrowPrimitiveType>(batches: &[RecordBatch], col: usize, row: usize) -> T::Native {
        batches[0].column(col).as_primitive::<T>().value(row)
    }

    fn assert_has(haystack: &str, needles: &[&str]) {
        for needle in needles {
            assert!(haystack.contains(needle), "missing {needle} in {haystack}");
        }
    }

    fn batch_of(rows: &[Row]) -> RecordBatch {
        let i2: Int16Array = rows.iter().map(|r| r.i2).collect();
        let i4: Int32Array = rows.iter().map(|r| r.i4).collect();
        let i8: Int64Array = rows.iter().map(|r| r.i8).collect();
        let f4: Float32Array = rows.iter().map(|r| r.f4).collect();
        let f8: Float64Array = rows.iter().map(|r| r.f8).collect();
        let d = rows
            .iter()
            .map(|r| r.d)
            .collect::<Decimal128Array>()
            .with_precision_and_scale(10, 2)
            .unwrap();
        let s: StringArray = rows.iter().map(|r| r.s).collect();
        let cols: Vec<ArrayRef> = vec![
            Arc::new(i2),
            Arc::new(i4),
            Arc::new(i8),
            Arc::new(f4),
            Arc::new(f8),
            Arc::new(d),
            Arc::new(s),
        ];
        RecordBatch::try_new(test_schema(), cols).unwrap()
    }

    fn context_with(rows: &[Row]) -> SessionContext {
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
        arithmetic(literals(plan)?)
    }

    async fn plan_text(sql: &str) -> String {
        rewrite_plan(&context_with(&[r()]), sql)
            .await
            .unwrap()
            .display_indent()
            .to_string()
    }

    async fn eval(sql: &str, rows: &[Row]) -> Result<Vec<RecordBatch>> {
        let ctx = context_with(rows);
        let plan = rewrite_plan(&ctx, sql).await?;
        ctx.execute_logical_plan(plan).await?.collect().await
    }

    async fn eval_expr(expr: &str, rows: &[Row]) -> Result<Vec<RecordBatch>> {
        eval(&format!("SELECT {expr} FROM t"), rows).await
    }

    async fn assert_fail(expr: &str, row: Row, code: &str, msg: &str) {
        let err = eval_expr(expr, &[row]).await.expect_err(expr);
        assert_eq!(
            failure(err.find_root()),
            Some(with_sqlstate(code, msg)),
            "{expr}"
        );
    }

    #[tokio::test]
    async fn integer_literals_within_i32_become_int32_except_in_limit_and_values() {
        let state = context_with(&[r()]).state();
        let lit_plan = |sql: &'static str| {
            let state = state.clone();
            async move {
                let plan = state.statement_to_plan(parse(sql)).await.unwrap();
                literals(plan).unwrap().display_indent().to_string()
            }
        };

        let display = lit_plan(
            "SELECT 0, 42, 2147483647, -2147483648, 2147483648, -2147483649, 'x', 1.5, true FROM t LIMIT 5",
        )
        .await;
        assert_has(
            &display,
            &[
                "Int32(0)",
                "Int32(42)",
                "Int32(2147483647)",
                "Int64(2147483648)",
                "Int64(-2147483649)",
                "Limit: skip=0, fetch=5",
                "Utf8(\"x\")",
            ],
        );

        let values = lit_plan("SELECT * FROM (VALUES (1), (2)) AS v(x)").await;
        assert!(values.contains("Values: (Int64(1))"), "{values}");

        // Subqueries also narrow their integer literals.
        let sub = lit_plan("SELECT x FROM (SELECT 7 AS x FROM t) sub").await;
        assert!(sub.contains("Int32(7)"), "{sub}");
    }

    #[tokio::test]
    async fn integer_addition_subtraction_and_multiplication_are_rewritten_and_checked() {
        let expr = "i2 + i2, i4 - 5, i8 * 2::int8";
        assert_has(
            &plan_text(&format!("SELECT {expr} FROM t")).await,
            &["pg_add(", "pg_sub(", "pg_mul("],
        );

        let batches = eval_expr(expr, &[r().i2(10).i4(20).i8(30)]).await.unwrap();
        assert_eq!(val::<Int16Type>(&batches, 0, 0), 20);
        assert_eq!(val::<Int32Type>(&batches, 1, 0), 15);
        assert_eq!(val::<Int64Type>(&batches, 2, 0), 60);
    }

    #[tokio::test]
    async fn integer_overflow_fails_with_sqlstate_22003_for_each_width_and_operator() {
        for (expr, row, msg) in [
            ("i2 + 1::int2", r().i2(i16::MAX), "smallint out of range"),
            ("i2 - 1::int2", r().i2(i16::MIN), "smallint out of range"),
            ("i2 * 2::int2", r().i2(i16::MAX), "smallint out of range"),
            ("i4 + 1", r().i4(i32::MAX), "integer out of range"),
            ("i4 - 1", r().i4(i32::MIN), "integer out of range"),
            ("i4 * 2", r().i4(i32::MAX), "integer out of range"),
            ("i8 + 1", r().i8(i64::MAX), "bigint out of range"),
            ("i8 - 1", r().i8(i64::MIN), "bigint out of range"),
            ("i8 * 2", r().i8(i64::MAX), "bigint out of range"),
        ] {
            assert_fail(expr, row, "22003", msg).await;
        }
    }

    #[tokio::test]
    async fn unary_minus_on_integers_is_checked_and_negating_min_fails() {
        assert_has(
            &plan_text("SELECT -i2, -i4, -i8, -f8 FROM t").await,
            &[
                "pg_sub(CAST(Int32(0) AS Int16), t.i2)",
                "pg_sub(CAST(Int32(0) AS Int32), t.i4)",
                "pg_sub(CAST(Int32(0) AS Int64), t.i8)",
                "(- t.f8)",
            ],
        );

        for (expr, row, msg) in [
            ("-i2", r().i2(i16::MIN), "smallint out of range"),
            ("-i4", r().i4(i32::MIN), "integer out of range"),
            ("-i8", r().i8(i64::MIN), "bigint out of range"),
        ] {
            assert_fail(expr, row, "22003", msg).await;
        }

        let batches = eval_expr("-i2, -i4, -i8", &[r().i2(7).i4(-8).i8(9)])
            .await
            .unwrap();
        assert_eq!(val::<Int16Type>(&batches, 0, 0), -7);
        assert_eq!(val::<Int32Type>(&batches, 1, 0), 8);
        assert_eq!(val::<Int64Type>(&batches, 2, 0), -9);
    }

    #[tokio::test]
    async fn integer_division_and_modulo_handle_zero_and_mixed_widths() {
        let display = plan_text("SELECT i2 / i2, i4 % i4, i8 / i8 FROM t").await;
        assert!(!display.contains("pg_div("), "{display}");

        for expr in [
            "1::int2 / i2",
            "1 / i4",
            "1::int8 / i8",
            "1::int2 % i2",
            "1 % i4",
            "1::int8 % i8",
            "i2 / i4",
            "i4 % i8",
        ] {
            assert_fail(expr, r().i2(0).i4(0).i8(0), "22012", "division by zero").await;
        }

        let mixed = eval_expr("i2 / i4, i4 % i8", &[r().i2(7).i4(2).i8(3)])
            .await
            .unwrap();
        assert_eq!(mixed[0].column(0).data_type(), &DataType::Int32);
        assert_eq!(val::<Int32Type>(&mixed, 0, 0), 3);
        assert_eq!(mixed[0].column(1).data_type(), &DataType::Int64);
        assert_eq!(val::<Int64Type>(&mixed, 1, 0), 2);

        let neg_mod = eval_expr("i4 % i8", &[r().i4(-7).i8(3)]).await.unwrap();
        assert_eq!(val::<Int64Type>(&neg_mod, 0, 0), -1);
    }

    #[tokio::test]
    async fn integer_min_divided_by_minus_one_fails_with_sqlstate_22003() {
        // Integer division is not rewritten, so Arrow's overflow text surfaces instead of
        // Postgres's "smallint/integer/bigint out of range" message (a known difference).
        for (expr, row, msg) in [
            (
                "i2 / (-1)::int2",
                r().i2(i16::MIN),
                "Overflow happened on: -32768 / -1",
            ),
            (
                "i4 / (-1)",
                r().i4(i32::MIN),
                "Overflow happened on: -2147483648 / -1",
            ),
            (
                "i8 / (-1)::int8",
                r().i8(i64::MIN),
                "Overflow happened on: -9223372036854775808 / -1",
            ),
        ] {
            assert_fail(expr, row, "22003", msg).await;
        }
    }

    #[tokio::test]
    async fn integer_min_modulo_minus_one_returns_zero_as_postgres_does() {
        let row = r().i2(i16::MIN).i4(i32::MIN).i8(i64::MIN);
        let batches = eval_expr("i2 % (-1)::int2, i4 % (-1), i8 % (-1)::int8", &[row])
            .await
            .unwrap();
        assert_eq!(val::<Int16Type>(&batches, 0, 0), 0);
        assert_eq!(val::<Int32Type>(&batches, 1, 0), 0);
        assert_eq!(val::<Int64Type>(&batches, 2, 0), 0);
    }

    #[tokio::test]
    async fn nested_arithmetic_and_nulls_evaluate_correctly() {
        let null_row = Row {
            i2: None,
            i4: None,
            ..r()
        };
        let batches = eval_expr(
            "(i4 + 2) * (i4 - 1), -(i2 + 3::int2), i4 + 1",
            &[r().i2(4).i4(5), null_row],
        )
        .await
        .unwrap();
        assert_eq!(val::<Int32Type>(&batches, 0, 0), 28);
        assert_eq!(val::<Int16Type>(&batches, 1, 0), -7);
        assert_eq!(val::<Int32Type>(&batches, 2, 0), 6);
        for col in 0..3 {
            assert!(batches[0].column(col).is_null(1));
        }

        // Overflow inside a nested subexpression fails even when the outer expression would fit.
        assert_fail(
            "(i4 + 1) - 1",
            r().i4(i32::MAX),
            "22003",
            "integer out of range",
        )
        .await;
    }

    #[tokio::test]
    async fn float_arithmetic_checks_overflow_underflow_and_division_by_zero() {
        assert_has(
            &plan_text("SELECT f4 + f4, f4 - f4, f8 * f8, f8 / f8 FROM t").await,
            &["pg_add(", "pg_sub(", "pg_mul(", "pg_div("],
        );

        const OVF: &str = "value out of range: overflow";
        const UDF: &str = "value out of range: underflow";
        for (expr, row, msg) in [
            ("f8 * 10.0::float8", r().f8(1e308), OVF),
            ("f8 + f8", r().f8(1e308), OVF),
            ("f4 * 10.0::float4", r().f4(3e38), OVF),
            ("f4 / 1e-10::float4", r().f4(1e35), OVF),
            ("f8 / 1e30::float8", r().f8(1e-308), UDF),
            ("f8 * f8", r().f8(1e-200), UDF),
            ("f4 / 1e10::float4", r().f4(1e-38), UDF),
            ("f4 * f4", r().f4(1e-25), UDF),
        ] {
            assert_fail(expr, row, "22003", msg).await;
        }

        // Division by zero (including 0/0 and Inf/0), but NaN/0 is NaN.
        for x in [1.0, 0.0, f64::INFINITY] {
            assert_fail("f8 / 0.0::float8", r().f8(x), "22012", "division by zero").await;
        }
        let nan = eval_expr("f8 / 0.0::float8", &[r().f8(f64::NAN)])
            .await
            .unwrap();
        assert!(val::<Float64Type>(&nan, 0, 0).is_nan());

        // Infinity + 1 is Infinity (not overflow), 1 / Infinity is 0 (not underflow), 0 * tiny is 0.
        let special = eval_expr(
            "f8 + 1.0::float8, 1.0::float8 / f8, 0.0::float8 * 1e-308::float8",
            &[r().f8(f64::INFINITY)],
        )
        .await
        .unwrap();
        assert!(val::<Float64Type>(&special, 0, 0).is_infinite());
        assert_eq!(val::<Float64Type>(&special, 1, 0), 0.0);
        assert_eq!(val::<Float64Type>(&special, 2, 0), 0.0);
    }

    #[tokio::test]
    async fn real_next_to_integer_or_decimal_promotes_both_sides_to_float64() {
        for expr in ["f4 + i4", "i4 + f4", "f4 = i4", "f4 + d", "d + f4"] {
            let display = plan_text(&format!("SELECT {expr} FROM t")).await;
            assert!(display.contains("AS Float64"), "{expr}: {display}");
        }

        let batches = eval_expr("f4 + i4, i4 + f4", &[r().f4(1.5).i4(2)])
            .await
            .unwrap();
        assert_eq!(batches[0].column(0).data_type(), &DataType::Float64);
        assert_eq!(val::<Float64Type>(&batches, 0, 0), 3.5);
        assert_eq!(val::<Float64Type>(&batches, 1, 0), 3.5);
    }

    #[tokio::test]
    async fn float_casts_and_string_concatenation_use_postgres_float_text() {
        let display =
            plan_text("SELECT CAST(f8 AS text), CAST(f4 AS varchar), f8 || s, s || f4 FROM t")
                .await;
        assert_eq!(display.matches("pg_float_text(").count(), 4, "{display}");

        let rows = [
            r().f4(1.5).f8(2.0).s("x"),
            Row {
                f4: None,
                f8: None,
                s: Some("x"),
                ..r()
            },
        ];
        let batches = eval_expr(
            "CAST(f8 AS text), CAST(f4 AS text), f8 || s, s || f4",
            &rows,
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
    async fn round_of_one_float_rounds_half_to_even_and_power_is_checked() {
        // Two-argument round is left alone.
        assert_has(
            &plan_text("SELECT round(f8), round(f8, 1) FROM t").await,
            &["pg_rint(t.f8)", "round(t.f8, Int32(1))"],
        );

        let batches = eval_expr("round(f8)", &[r().f8(2.5), r().f8(3.5)])
            .await
            .unwrap();
        assert_eq!(val::<Float64Type>(&batches, 0, 0), 2.0);
        assert_eq!(val::<Float64Type>(&batches, 0, 1), 4.0);

        // power(int, int) returns double precision in Postgres and Float64 in DataFusion, so the
        // float-return check refuses integer power as well as float power.
        let ctx = context_with(&[r()]);
        for expr in [
            "power(f8, 2.0::float8)",
            "pow(f4, 2.0::float4)",
            "power(i2, i2)",
            "power(i4, i4)",
            "power(i8, i8)",
        ] {
            let err = rewrite_plan(&ctx, &format!("SELECT {expr} FROM t"))
                .await
                .expect_err(expr);
            assert!(
                err.to_string()
                    .contains("power of floats isn't run across shards"),
                "{expr}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn math_functions_fail_where_postgres_does_and_treat_log_as_log10() {
        let batches = eval_expr(
            "log(100.0::float8), log10(1000), ln(1.0::float8), sqrt(9), exp(0)",
            &[r()],
        )
        .await
        .unwrap();
        for (col, expected) in [(0, 2.0), (1, 3.0), (2, 0.0), (3, 3.0), (4, 1.0)] {
            assert_eq!(val::<Float64Type>(&batches, col, 0), expected);
        }

        // Two-argument log is not rewritten to single-arg log10.
        assert!(!plan_text("SELECT log(2.0::float8, f8) FROM t")
            .await
            .contains("log10("));

        for (expr, x, code, msg) in [
            (
                "sqrt(f8)",
                -1.0,
                "2201F",
                "cannot take square root of a negative number",
            ),
            ("ln(f8)", 0.0, "2201E", "cannot take logarithm of zero"),
            (
                "ln(f8)",
                -1.0,
                "2201E",
                "cannot take logarithm of a negative number",
            ),
            ("log(f8)", 0.0, "2201E", "cannot take logarithm of zero"),
            (
                "log10(f8)",
                -2.0,
                "2201E",
                "cannot take logarithm of a negative number",
            ),
            ("exp(f8)", 1000.0, "22003", "value out of range: overflow"),
            ("exp(f8)", -1000.0, "22003", "value out of range: underflow"),
        ] {
            assert_fail(expr, r().f8(x), code, msg).await;
        }

        // Non-finite inputs to exp do not trigger finite overflow/underflow.
        let inf = eval_expr(
            "exp(f8)",
            &[r().f8(f64::INFINITY), r().f8(f64::NEG_INFINITY)],
        )
        .await
        .unwrap();
        assert!(val::<Float64Type>(&inf, 0, 0).is_infinite());
        assert_eq!(val::<Float64Type>(&inf, 0, 1), 0.0);
    }

    #[tokio::test]
    async fn sum_of_bigint_casts_to_decimal_and_does_not_overflow() {
        assert_has(
            &plan_text("SELECT sum(i8), sum(i4), avg(i8) FROM t").await,
            &[
                "sum(CAST(t.i8 AS Decimal128(38, 0)))",
                "sum(t.i4)",
                "avg(t.i8)",
            ],
        );

        let batches = eval_expr("sum(i8)", &[r().i8(i64::MAX), r().i8(i64::MAX)])
            .await
            .unwrap();
        assert_eq!(
            batches[0].column(0).data_type(),
            &DataType::Decimal128(38, 0)
        );
        assert_eq!(val::<Decimal128Type>(&batches, 0, 0), i64::MAX as i128 * 2);

        let win = plan_text("SELECT sum(i8) OVER (PARTITION BY i4) FROM t").await;
        assert!(win.contains("CAST(t.i8 AS Decimal128(38, 0))"), "{win}");
    }

    #[tokio::test]
    async fn negative_zero_is_normalized_in_group_by_order_by_distinct_and_windows() {
        for sql in [
            "SELECT f8, count(*) FROM t GROUP BY f8",
            "SELECT f8 FROM t ORDER BY f8",
            "SELECT count(DISTINCT f8) FROM t",
            "SELECT sum(i4) OVER (PARTITION BY f8 ORDER BY f4) FROM t",
        ] {
            let display = plan_text(sql).await;
            assert!(display.contains("zero("), "{sql}: {display}");
        }

        // Non-float grouping/sorting keys are not wrapped in zero().
        let non_float =
            plan_text("SELECT i4, count(DISTINCT s) FROM t GROUP BY i4 ORDER BY i4").await;
        assert!(!non_float.contains("zero("));

        let rows = [r().i4(2).f4(-0.0).f8(-0.0), r().i4(1).f4(0.0).f8(0.0)];

        // -0.0 and +0.0 collapse into one group and one distinct value.
        let grouped = eval("SELECT count(*) FROM t GROUP BY f8", &rows)
            .await
            .unwrap();
        assert_eq!(grouped.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(val::<Int64Type>(&grouped, 0, 0), 2);

        let distinct = eval_expr("count(DISTINCT f8)", &rows).await.unwrap();
        assert_eq!(val::<Int64Type>(&distinct, 0, 0), 1);

        // ORDER BY treats -0.0 and +0.0 as equal, so the secondary key i4 breaks the tie.
        let ordered = eval("SELECT i4 FROM t ORDER BY f8, i4", &rows)
            .await
            .unwrap();
        assert_eq!(val::<Int32Type>(&ordered, 0, 0), 1);
        assert_eq!(val::<Int32Type>(&ordered, 0, 1), 2);

        // Window PARTITION BY f8 collapses -0.0 and +0.0 into one partition, and ORDER BY f4
        // treats them as peers so i4 breaks the tie.
        let windowed = eval(
            "SELECT i4, sum(i4) OVER (PARTITION BY f8), row_number() OVER (ORDER BY f4, i4) FROM t ORDER BY i4",
            &rows,
        )
        .await
        .unwrap();
        assert_eq!(val::<Int32Type>(&windowed, 0, 0), 1);
        assert_eq!(val::<Int64Type>(&windowed, 1, 0), 3);
        assert_eq!(val::<UInt64Type>(&windowed, 2, 0), 1);
        assert_eq!(val::<Int32Type>(&windowed, 0, 1), 2);
        assert_eq!(val::<Int64Type>(&windowed, 1, 1), 3);
        assert_eq!(val::<UInt64Type>(&windowed, 2, 1), 2);
    }

    #[tokio::test]
    async fn expressions_without_checked_rewrites_are_left_alone() {
        let display = plan_text(
            "SELECT i4 = i4, f8 < f8, s || s, CAST(i4 AS text), CAST(f8 AS integer), d + d FROM t",
        )
        .await;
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
        assert_eq!(
            named_apart(parse("SELECT 1, 1, a AS keep, * FROM t")).to_string(),
            "SELECT 1 AS pgcat_column_0, 1 AS pgcat_column_1, a AS keep, * FROM t"
        );
        assert_eq!(
            named_apart(parse("SELECT 1 UNION SELECT 2")).to_string(),
            "SELECT 1 UNION SELECT 2"
        );
    }

    #[test]
    fn cut_varchar_rewrites_positive_lengths_and_leaves_others_for_refuse_char() {
        for (expr, expected) in [
            ("CAST(s AS varchar(5))", "left(CAST(s AS VARCHAR), 5)"),
            ("s::varchar(5)", "left(s::VARCHAR, 5)"),
            (
                "CAST(s AS character varying(3))",
                "left(CAST(s AS VARCHAR), 3)",
            ),
            ("CAST(s AS char varying(4))", "left(CAST(s AS VARCHAR), 4)"),
            (
                "CAST(CAST(s AS varchar(5)) AS varchar(3))",
                "left(CAST(left(CAST(s AS VARCHAR), 5) AS VARCHAR), 3)",
            ),
            // Unbounded varchar, zero length, octets, and char(n) stay untouched.
            ("CAST(s AS varchar)", "CAST(s AS VARCHAR)"),
            ("CAST(s AS varchar(0))", "CAST(s AS VARCHAR(0))"),
            (
                "CAST(s AS varchar(5 OCTETS))",
                "CAST(s AS VARCHAR(5 OCTETS))",
            ),
            ("CAST(s AS char(5))", "CAST(s AS CHAR(5))"),
        ] {
            let mut stmt = parse(&format!("SELECT {expr} FROM t"));
            cut_varchar(&mut stmt);
            assert_eq!(
                stmt.to_string(),
                format!("SELECT {expected} FROM t"),
                "{expr}"
            );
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

        for expr in [
            "CAST(s AS varchar)",
            "CAST(s AS text)",
            "CAST(i4 AS bigint)",
        ] {
            assert!(
                refuse_char(&parse(&format!("SELECT {expr} FROM t"))).is_ok(),
                "{expr}"
            );
        }

        // After cut_varchar rewrites a positive varchar(n), refuse_char accepts it.
        let mut stmt = parse("SELECT CAST(s AS varchar(5)) FROM t");
        cut_varchar(&mut stmt);
        assert!(refuse_char(&stmt).is_ok());
    }

    #[test]
    fn failure_maps_checked_arrow_errors_to_postgres_sqlstates() {
        let arrow = |e| DataFusionError::ArrowError(Box::new(e), None);
        assert_eq!(
            failure(&arrow(ArrowError::ArithmeticOverflow(
                "integer out of range".into()
            ))),
            Some(with_sqlstate("22003", "integer out of range"))
        );
        assert_eq!(
            failure(&arrow(ArrowError::DivideByZero)),
            Some(with_sqlstate("22012", "division by zero"))
        );
        assert_eq!(
            failure(&arrow(ArrowError::ExternalError(Box::new(Failure(
                INVALID_LOG,
                "cannot take logarithm of zero",
            ))))),
            Some(with_sqlstate("2201E", "cannot take logarithm of zero"))
        );
        assert_eq!(
            failure(&arrow(ArrowError::InvalidArgumentError("other".into()))),
            None
        );
        assert_eq!(
            failure(&DataFusionError::Plan("not arithmetic".into())),
            None
        );
    }
}
