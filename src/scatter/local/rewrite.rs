//! Changes made to a statement, before and after DataFusion plans it, so
//! that DataFusion answers as Postgres would, and refusals (error `0A000`
//! unless said otherwise) of the forms it would answer differently.
//!
//! These forms are rewritten:
//!
//! - A `RIGHT` or `FULL JOIN ... USING (c)` becomes a join `ON l.c = r.c`,
//!   and each unqualified `c` outside subqueries in the select list,
//!   `WHERE`, `GROUP BY`, `HAVING` and `ORDER BY` becomes `r.c` for a
//!   `RIGHT JOIN` or `COALESCE(l.c, r.c)` for a `FULL JOIN`. DataFusion
//!   would otherwise give the left side's column, which is NULL where only
//!   the right side has the row. This is done in the top-level query, its
//!   CTEs, the subqueries in its `FROM`, and the two sides of a set
//!   operation, when the first table of the `FROM` item and the joined one
//!   are each a table or an aliased subquery, and every `USING` name is a
//!   plain identifier. A later `RIGHT` or `FULL JOIN USING` the same name
//!   joins on the merged column.
//! - An explicit `COLLATE "C"` or `COLLATE "POSIX"` (also with
//!   `pg_catalog.`) is removed, since DataFusion already compares text byte
//!   by byte but can't plan a `COLLATE`. Any other collation is left in,
//!   and DataFusion refuses it.
//! - A text literal compared (`=`, `<>`, `<`, `<=`, `>`, `>=`,
//!   `IS [NOT] DISTINCT FROM`, `IN`, `BETWEEN`) with a uuid column is
//!   rewritten in the lower case, hyphenated spelling the shards write, as
//!   Postgres reads it as a uuid in any spelling.
//! - A cast of a decimal with a positive scale to `smallint`, `integer` or
//!   `bigint` rounds half away from zero (`pg_round_decimal`), and one of
//!   a float rounds half to even (`pg_rint`), as Postgres does, instead of
//!   truncating.
//! - `count(DISTINCT x)` of an unconstrained `numeric` column counts the
//!   canonical text of each value (`pg_numeric_key`), so that equal
//!   numbers written differently count once.
//!
//! These forms are refused:
//!
//! - An unconstrained `numeric` or `decimal` cast (`x::numeric`) or typed
//!   literal (`NUMERIC '1.5'`), which DataFusion gives a fixed scale of 10
//!   rather than the scale of its input.
//! - A `NATURAL RIGHT JOIN` or `NATURAL FULL JOIN`, a `SELECT *` over a
//!   `RIGHT` or `FULL JOIN ... USING`, and a `RIGHT` or `FULL JOIN` with
//!   `USING` or `NATURAL` that isn't rewritten (in parentheses, in a set
//!   operation inside another, in a subquery of an expression, or with a
//!   side or `USING` name the rewrite doesn't take): DataFusion would give
//!   the left side's columns.
//! - After a rewritten outer join, an inner or `LEFT JOIN` with `NATURAL`,
//!   or with `USING` on a column that the outer join merged: DataFusion
//!   can't tell that Postgres means the merged column.
//! - A text literal compared with a uuid column that isn't a valid uuid
//!   (error `22P02`, as in Postgres), and a uuid in another spelling than
//!   the shards' compared with an expression of a uuid column other than
//!   the column itself or the column cast to text, such as `COALESCE(u, v)`.
//! - An unconstrained `numeric` column used anywhere but as it is in the
//!   select list, in `IS [NOT] NULL` (in the select list, `WHERE`, or an
//!   aggregate's `FILTER`), and in `count(x)` or `count(DISTINCT x)`: it is
//!   carried as text, which doesn't compare, sort or compute as a number.
//! - Division with a `numeric` operand, and `+`, `-`, `*`, `/` or `%` with
//!   one float and one `numeric` operand, where DataFusion's result scale or
//!   type differs from Postgres's.
//! - `round` or `trunc` of a `numeric` with a scale that isn't a constant;
//!   `power`, `pow`, `sqrt`, `exp`, `ln`, `log`, `log10` or `log2` with a
//!   `numeric` argument; `COALESCE`, `CASE`, `least` or `greatest` whose
//!   `numeric` values have different scales, or mix a `numeric` with
//!   another type; `trunc`, `round`, `ceil`, `ceiling` or `floor`, with
//!   one argument, of a `numeric` with a positive scale; and `stddev` or
//!   `variance` (in any of their forms, also as window functions) of an
//!   integer or a `numeric`.
//! - An interval in the answer's columns, or compared, ordered by, grouped
//!   by, made distinct, joined on, used in a window's `PARTITION BY` or
//!   `ORDER BY`, passed to `min` or `max`, or cast to text: Arrow compares
//!   intervals field by field and writes them differently from Postgres.

use std::collections::BTreeMap;
use std::fmt;
use std::mem;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{plan_err, DFSchema, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{expr, Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF};

use super::functions::{is_unconstrained_numeric, PgNumericKey, PgRint, PgRoundDecimal};

/// Refuses an unconstrained `::numeric` or `CAST(x AS NUMERIC)` (or
/// `DECIMAL`) cast, and a typed literal of that type, which DataFusion makes
/// a `Decimal128(38, 10)`, with a fixed scale of 10, where Postgres keeps
/// the scale of the input.
pub(super) fn refuse_unconstrained_numeric_casts(
    statement: &datafusion::sql::parser::Statement,
) -> Result<()> {
    use datafusion::sql::sqlparser::ast::{visit_expressions, DataType, ExactNumberInfo, Expr};
    use std::ops::ControlFlow;

    let datafusion::sql::parser::Statement::Statement(stmt) = statement else {
        return Ok(());
    };
    let found = visit_expressions(stmt.as_ref(), |expr| {
        let data_type = match expr {
            Expr::Cast { data_type, .. } => Some(data_type),
            Expr::TypedString(ts) => Some(&ts.data_type),
            _ => None,
        };
        if matches!(
            data_type,
            Some(
                DataType::Numeric(ExactNumberInfo::None) | DataType::Decimal(ExactNumberInfo::None)
            )
        ) {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    if found.is_break() {
        return plan_err!("unconstrained numeric cast is not supported across shards");
    }
    Ok(())
}

/// Removes an explicit `COLLATE "C"` or `COLLATE "POSIX"` (also qualified
/// with `pg_catalog`). DataFusion already compares text byte by byte, as
/// those collations do, but its planner refuses `COLLATE`. Any other
/// collation is left in, and the statement fails with `0A000`.
pub(super) fn strip_c_collation(statement: &mut datafusion::sql::parser::Statement) {
    use datafusion::sql::sqlparser::ast::{visit_expressions_mut, Expr, Value};
    use std::ops::ControlFlow;

    let datafusion::sql::parser::Statement::Statement(stmt) = statement else {
        return;
    };
    let _ = visit_expressions_mut(stmt.as_mut(), |expr| {
        if let Expr::Collate {
            expr: inner,
            collation,
        } = expr
        {
            let parts: Vec<&str> = collation
                .0
                .iter()
                .filter_map(|p| p.as_ident().map(|id| id.value.as_str()))
                .collect();
            if matches!(
                parts.as_slice(),
                ["C" | "POSIX"] | ["pg_catalog", "C" | "POSIX"]
            ) {
                let uncollated = mem::replace(inner.as_mut(), Expr::Value(Value::Null.into()));
                *expr = uncollated;
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// Refuses a RIGHT or FULL join with USING or NATURAL that is still one
/// after `rewrite_outer_using`: one in parentheses, in a set operation
/// inside another, or in a subquery of an expression, or one whose sides
/// or USING names the rewrite doesn't take. DataFusion's answer would have
/// the left side's columns, which are NULL where only the right side has
/// the row.
pub(super) fn refuse_outer_using(statement: &datafusion::sql::parser::Statement) -> Result<()> {
    use datafusion::sql::sqlparser::ast::{self as sqla, Visit, Visitor};
    use std::ops::ControlFlow;

    fn outer(joins: &[sqla::Join]) -> bool {
        joins.iter().any(|join| match &join.join_operator {
            sqla::JoinOperator::RightOuter(constraint)
            | sqla::JoinOperator::Right(constraint)
            | sqla::JoinOperator::FullOuter(constraint) => matches!(
                constraint,
                sqla::JoinConstraint::Using(_) | sqla::JoinConstraint::Natural
            ),
            _ => false,
        })
    }
    // The sides of a set operation aren't `Query` nodes, so the visitor's
    // `pre_visit_query` doesn't see them: they are looked into here.
    fn in_body(body: &sqla::SetExpr) -> bool {
        match body {
            sqla::SetExpr::Select(select) => select.from.iter().any(|from| outer(&from.joins)),
            sqla::SetExpr::SetOperation { left, right, .. } => in_body(left) || in_body(right),
            _ => false,
        }
    }
    struct Joins;
    impl Visitor for Joins {
        type Break = ();

        fn pre_visit_query(&mut self, query: &sqla::Query) -> ControlFlow<()> {
            match in_body(&query.body) {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        }

        fn pre_visit_table_factor(&mut self, factor: &sqla::TableFactor) -> ControlFlow<()> {
            match factor {
                sqla::TableFactor::NestedJoin {
                    table_with_joins, ..
                } if outer(&table_with_joins.joins) => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }

    let datafusion::sql::parser::Statement::Statement(statement) = statement else {
        return Ok(());
    };
    if statement.visit(&mut Joins).is_break() {
        return plan_err!(
            "a RIGHT or FULL JOIN with USING or NATURAL that pgcat cannot rewrite is not \
             supported across shards: join with ON instead"
        );
    }
    Ok(())
}

/// Rewrites `RIGHT JOIN ... USING (c)` and `FULL JOIN ... USING (c)` into
/// joins `ON l.c = r.c`, and replaces unqualified references to `c` with
/// `r.c` (RIGHT) or `COALESCE(l.c, r.c)` (FULL). DataFusion's planner
/// otherwise gives only the left side's column for an outer `USING` join.
///
/// `SELECT *` over such a join is refused: to merge the columns they would
/// have to be listed, and DataFusion's own columns would be wrong. So is a
/// `NATURAL RIGHT` or `FULL JOIN`, and, after a rewritten join, an inner or
/// LEFT join with NATURAL or with USING on a merged column.
pub(super) fn rewrite_outer_using(
    statement: &mut datafusion::sql::parser::Statement,
) -> Result<()> {
    use datafusion::sql::sqlparser::ast as sqla;

    let datafusion::sql::parser::Statement::Statement(stmt) = statement else {
        return Ok(());
    };
    if let sqla::Statement::Query(query) = stmt.as_mut() {
        rewrite_query_outer_using(query)?;
    }
    Ok(())
}

fn rewrite_query_outer_using(query: &mut datafusion::sql::sqlparser::ast::Query) -> Result<()> {
    use datafusion::sql::sqlparser::ast as sqla;

    if let Some(with) = &mut query.with {
        for cte in &mut with.cte_tables {
            rewrite_query_outer_using(&mut cte.query)?;
        }
    }
    match query.body.as_mut() {
        sqla::SetExpr::Select(select) => {
            rewrite_select_outer_using(select, query.order_by.as_mut())?;
        }
        sqla::SetExpr::Query(inner) => rewrite_query_outer_using(inner)?,
        sqla::SetExpr::SetOperation { left, right, .. } => {
            for side in [left.as_mut(), right.as_mut()] {
                match side {
                    sqla::SetExpr::Select(select) => rewrite_select_outer_using(select, None)?,
                    sqla::SetExpr::Query(inner) => rewrite_query_outer_using(inner)?,
                    _ => {}
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn rewrite_select_outer_using(
    select: &mut datafusion::sql::sqlparser::ast::Select,
    order_by: Option<&mut datafusion::sql::sqlparser::ast::OrderBy>,
) -> Result<()> {
    use datafusion::sql::sqlparser::ast as sqla;
    use std::ops::ControlFlow;

    let factor_alias = |factor: &sqla::TableFactor| -> Option<sqla::Ident> {
        match factor {
            sqla::TableFactor::Table { name, alias, .. } => {
                if let Some(a) = alias {
                    Some(a.name.clone())
                } else {
                    name.0.last().and_then(|p| p.as_ident()).cloned()
                }
            }
            sqla::TableFactor::Derived { alias: Some(a), .. } => Some(a.name.clone()),
            _ => None,
        }
    };

    for twj in &mut select.from {
        if let sqla::TableFactor::Derived { subquery, .. } = &mut twj.relation {
            rewrite_query_outer_using(subquery)?;
        }
        for join in &mut twj.joins {
            if let sqla::TableFactor::Derived { subquery, .. } = &mut join.relation {
                rewrite_query_outer_using(subquery)?;
            }
        }
    }

    // DataFusion's NATURAL join gives the left side's columns, which a
    // RIGHT or FULL one has as NULL where only the right side has the row.
    let natural_outer = select.from.iter().flat_map(|twj| &twj.joins).any(|join| {
        matches!(
            &join.join_operator,
            sqla::JoinOperator::RightOuter(sqla::JoinConstraint::Natural)
                | sqla::JoinOperator::Right(sqla::JoinConstraint::Natural)
                | sqla::JoinOperator::FullOuter(sqla::JoinConstraint::Natural)
        )
    });
    if natural_outer {
        return plan_err!(
            "a NATURAL RIGHT or FULL JOIN is not supported across shards: join with USING"
        );
    }

    if select
        .projection
        .iter()
        .any(|item| matches!(item, sqla::SelectItem::Wildcard(_)))
    {
        let outer_using = select.from.iter().flat_map(|twj| &twj.joins).any(|join| {
            matches!(
                &join.join_operator,
                sqla::JoinOperator::RightOuter(sqla::JoinConstraint::Using(_))
                    | sqla::JoinOperator::Right(sqla::JoinConstraint::Using(_))
                    | sqla::JoinOperator::FullOuter(sqla::JoinConstraint::Using(_))
            )
        });
        if outer_using {
            return plan_err!(
                "SELECT * with a RIGHT or FULL JOIN ... USING is not supported across shards: \
                 list the columns"
            );
        }
        return Ok(());
    }

    let mut replaced: BTreeMap<String, sqla::Expr> = BTreeMap::new();
    for twj in &mut select.from {
        let left_alias = factor_alias(&twj.relation);
        let mut rewritten = false;
        for join in &mut twj.joins {
            let right_alias = factor_alias(&join.relation);
            let (is_full, constraint) = match &mut join.join_operator {
                sqla::JoinOperator::RightOuter(c) | sqla::JoinOperator::Right(c) => (false, c),
                sqla::JoinOperator::FullOuter(c) => (true, c),
                // After a rewritten join, the left side has the column of
                // both of its sides, and DataFusion can't tell which one a
                // later USING or NATURAL join means. Postgres means the
                // merged one, which the rewritten join, now joined ON,
                // doesn't have. So a NATURAL join, or a USING join on a
                // merged column, is refused; a USING join on other columns
                // only is planned as it is.
                sqla::JoinOperator::Join(c)
                | sqla::JoinOperator::Inner(c)
                | sqla::JoinOperator::Left(c)
                | sqla::JoinOperator::LeftOuter(c)
                    if rewritten
                        && match &*c {
                            sqla::JoinConstraint::Natural => true,
                            sqla::JoinConstraint::Using(names) => {
                                names.iter().any(|name| match name.0.as_slice() {
                                    [part] => part.as_ident().is_none_or(|id| {
                                        replaced.contains_key(&id.value.to_ascii_lowercase())
                                    }),
                                    _ => true,
                                })
                            }
                            _ => false,
                        } =>
                {
                    return plan_err!(
                        "a JOIN with USING or NATURAL after a RIGHT or FULL JOIN ... USING is \
                         not supported across shards: join with ON"
                    );
                }
                _ => continue,
            };
            let sqla::JoinConstraint::Using(cols) = constraint else {
                continue;
            };
            let (Some(l_alias), Some(r_alias)) = (&left_alias, &right_alias) else {
                continue;
            };
            let idents: Option<Vec<sqla::Ident>> = cols
                .iter()
                .map(|name| {
                    (name.0.len() == 1)
                        .then(|| name.0[0].as_ident().cloned())
                        .flatten()
                })
                .collect();
            let Some(idents) = idents.filter(|v| !v.is_empty()) else {
                continue;
            };

            let mut on_expr: Option<sqla::Expr> = None;
            for col in idents {
                let key = col.value.to_ascii_lowercase();
                let l_expr = replaced.get(&key).cloned().unwrap_or_else(|| {
                    sqla::Expr::CompoundIdentifier(vec![l_alias.clone(), col.clone()])
                });
                let r_expr = sqla::Expr::CompoundIdentifier(vec![r_alias.clone(), col.clone()]);
                let eq = sqla::Expr::BinaryOp {
                    left: Box::new(l_expr.clone()),
                    op: sqla::BinaryOperator::Eq,
                    right: Box::new(r_expr.clone()),
                };
                on_expr = Some(match on_expr {
                    Some(prev) => sqla::Expr::BinaryOp {
                        left: Box::new(prev),
                        op: sqla::BinaryOperator::And,
                        right: Box::new(eq),
                    },
                    None => eq,
                });
                let merged = if is_full {
                    sqla::Expr::Function(sqla::Function {
                        name: sqla::ObjectName(vec![sqla::ObjectNamePart::Identifier(
                            sqla::Ident::new("coalesce"),
                        )]),
                        uses_odbc_syntax: false,
                        parameters: sqla::FunctionArguments::None,
                        args: sqla::FunctionArguments::List(sqla::FunctionArgumentList {
                            duplicate_treatment: None,
                            args: vec![
                                sqla::FunctionArg::Unnamed(sqla::FunctionArgExpr::Expr(l_expr)),
                                sqla::FunctionArg::Unnamed(sqla::FunctionArgExpr::Expr(r_expr)),
                            ],
                            clauses: vec![],
                        }),
                        filter: None,
                        null_treatment: None,
                        over: None,
                        within_group: vec![],
                    })
                } else {
                    r_expr
                };
                replaced.insert(key, merged);
            }
            if let Some(on) = on_expr {
                *constraint = sqla::JoinConstraint::On(on);
                rewritten = true;
            }
        }
    }

    if replaced.is_empty() {
        return Ok(());
    }

    // Inside a subquery, an unqualified name may be a column of the
    // subquery's own tables, as Postgres reads it, so only the names
    // outside any subquery are replaced.
    struct Merged<'a> {
        replaced: &'a BTreeMap<String, sqla::Expr>,
        subqueries: usize,
    }
    impl sqla::VisitorMut for Merged<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, _: &mut sqla::Query) -> ControlFlow<()> {
            self.subqueries += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &mut sqla::Query) -> ControlFlow<()> {
            self.subqueries -= 1;
            ControlFlow::Continue(())
        }

        fn post_visit_expr(&mut self, expr: &mut sqla::Expr) -> ControlFlow<()> {
            if let sqla::Expr::Identifier(id) = expr {
                if let Some(merged) = self.replaced.get(&id.value.to_ascii_lowercase()) {
                    if self.subqueries == 0 {
                        *expr = merged.clone();
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let replace_expr = |expr: &mut sqla::Expr| {
        let _ = sqla::VisitMut::visit(
            expr,
            &mut Merged {
                replaced: &replaced,
                subqueries: 0,
            },
        );
    };

    for item in &mut select.projection {
        match item {
            sqla::SelectItem::UnnamedExpr(expr) => {
                if let sqla::Expr::Identifier(id) = expr {
                    if let Some(rep) = replaced.get(&id.value.to_ascii_lowercase()) {
                        let alias = id.clone();
                        *item = sqla::SelectItem::ExprWithAlias {
                            expr: rep.clone(),
                            alias,
                        };
                        continue;
                    }
                }
                replace_expr(expr);
            }
            sqla::SelectItem::ExprWithAlias { expr, .. } => replace_expr(expr),
            _ => {}
        }
    }
    if let Some(sel) = &mut select.selection {
        replace_expr(sel);
    }
    if let sqla::GroupByExpr::Expressions(exprs, _) = &mut select.group_by {
        for expr in exprs {
            replace_expr(expr);
        }
    }
    if let Some(having) = &mut select.having {
        replace_expr(having);
    }
    if let Some(ob) = order_by {
        if let sqla::OrderByKind::Expressions(exprs) = &mut ob.kind {
            for oe in exprs {
                replace_expr(&mut oe.expr);
            }
        }
    }
    Ok(())
}

/// Metadata key marking a Postgres `uuid` column, carried as its text.
pub(super) const UUID: &str = "pgcat.uuid";

/// A shard writes a uuid in lower case with hyphens, and DataFusion compares
/// a uuid column's text as text. A text literal (or a parameter, which is
/// one by now) compared with a uuid column is rewritten in that spelling
/// first, as Postgres reads it as a uuid in any of its spellings; one that
/// isn't a uuid fails with `22P02`. One compared with the column cast to
/// text is compared as text, as Postgres does. One compared with another
/// expression of the column, such as COALESCE, NULLIF or CASE, which keep
/// the uuid type in Postgres, is refused if it is a uuid in another
/// spelling, and left as it is otherwise.
pub(super) fn uuid_literals(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| {
        let inputs: Vec<_> = plan
            .inputs()
            .into_iter()
            .map(|input| Arc::clone(input.schema()))
            .collect();
        let is_uuid = |expr: &Expr| match expr {
            Expr::Column(column) => inputs.iter().any(|schema| {
                schema
                    .qualified_field_from_column(column)
                    .is_ok_and(|(_, field)| field.metadata().contains_key(UUID))
            }),
            _ => false,
        };
        let has_uuid = |expr: &Expr| expr.exists(|expr| Ok(is_uuid(expr))).unwrap_or(false);
        let as_text = |expr: &Expr| only_as_text(expr, &is_uuid);
        // `value` as it is to be compared with `other`.
        let compared = |other: &Expr, value: Expr| -> Result<Expr> {
            let Expr::Literal(ScalarValue::Utf8(Some(text)), metadata) = &value else {
                return Ok(value);
            };
            if !has_uuid(other) || as_text(other) {
                return Ok(value);
            }
            match pg_uuid(text) {
                Some(canonical) if canonical == *text => Ok(value),
                Some(canonical) if is_uuid(other) => Ok(Expr::Literal(
                    ScalarValue::Utf8(Some(canonical)),
                    metadata.clone(),
                )),
                None if !is_uuid(other) => Ok(value),
                None => Err(DataFusionError::External(Box::new(Refusal(
                    INVALID_TEXT,
                    format!("invalid input syntax for type uuid: \"{text}\""),
                )))),
                Some(_) => plan_err!(
                    "a uuid not written in lower case with hyphens can only be compared \
                     with a uuid column, or the column cast to text, across shards"
                ),
            }
        };
        plan.map_expressions(|expr| {
            expr.transform_up(|expr| {
                Ok(Transformed::yes(match expr {
                    Expr::BinaryExpr(mut binary)
                        if matches!(
                            binary.op,
                            Operator::Eq
                                | Operator::NotEq
                                | Operator::Lt
                                | Operator::LtEq
                                | Operator::Gt
                                | Operator::GtEq
                                | Operator::IsDistinctFrom
                                | Operator::IsNotDistinctFrom
                        ) =>
                    {
                        *binary.right = compared(&binary.left, *binary.right)?;
                        *binary.left = compared(&binary.right, *binary.left)?;
                        Expr::BinaryExpr(binary)
                    }
                    Expr::InList(mut in_list) => {
                        let list = mem::take(&mut in_list.list).into_iter();
                        let list = list.map(|value| compared(&in_list.expr, value));
                        in_list.list = list.collect::<Result<_>>()?;
                        Expr::InList(in_list)
                    }
                    Expr::Between(mut between) => {
                        *between.low = compared(&between.expr, *between.low)?;
                        *between.high = compared(&between.expr, *between.high)?;
                        Expr::Between(between)
                    }
                    other => return Ok(Transformed::no(other)),
                }))
            })
        })
    })
    .data()
}

/// Whether every uuid column in `expr` is under a cast to text, so that
/// Postgres compares the expression as text.
fn only_as_text(expr: &Expr, is_uuid: &dyn Fn(&Expr) -> bool) -> bool {
    match expr {
        Expr::Cast(expr::Cast { field, .. }) | Expr::TryCast(expr::TryCast { field, .. })
            if matches!(
                field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) =>
        {
            true
        }
        expr if is_uuid(expr) => false,
        expr => {
            let mut all = true;
            let _ = expr.apply_children(|child| {
                all = only_as_text(child, is_uuid);
                Ok(match all {
                    true => TreeNodeRecursion::Continue,
                    false => TreeNodeRecursion::Stop,
                })
            });
            all
        }
    }
}

/// `text` read as Postgres reads a uuid, written as Postgres writes one: in
/// lower case, with hyphens. `None` if it isn't a uuid. Postgres takes 32
/// hex digits, optionally with a hyphen after any group of four but the
/// last, optionally in braces, and nothing else.
pub(super) fn pg_uuid(text: &str) -> Option<String> {
    let text = text.as_bytes();
    let text = match text {
        [b'{', inner @ .., b'}'] => inner,
        _ => text,
    };
    let mut digits = Vec::with_capacity(32);
    let mut rest = text;
    while digits.len() < 32 {
        let [high, low, tail @ ..] = rest else {
            return None;
        };
        if !high.is_ascii_hexdigit() || !low.is_ascii_hexdigit() {
            return None;
        }
        digits.extend([high.to_ascii_lowercase(), low.to_ascii_lowercase()]);
        rest = tail;
        if digits.len() % 4 == 0 && digits.len() < 32 {
            if let [b'-', tail @ ..] = rest {
                rest = tail;
            }
        }
    }
    if !rest.is_empty() {
        return None;
    }
    let digits = String::from_utf8(digits).ok()?;
    Some(format!(
        "{}-{}-{}-{}-{}",
        &digits[..8],
        &digits[8..12],
        &digits[12..16],
        &digits[16..20],
        &digits[20..]
    ))
}

/// The SQLSTATE for text that isn't a valid value of its type.
pub(super) const INVALID_TEXT: &str = "22P02";

/// A statement the engine refuses: the SQLSTATE Postgres would give, and
/// the message.
#[derive(Debug)]
pub(super) struct Refusal(pub(super) &'static str, pub(super) String);

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.1)
    }
}

impl std::error::Error for Refusal {}

/// Rewrites `CAST(x AS int2|int4|int8)` (and `TRY_CAST`) so that a decimal
/// with a positive scale rounds half away from zero and a float rounds half
/// to even (`rint`), as Postgres does, instead of Arrow's truncation toward
/// zero. A rewritten expression in a projection keeps its original name.
pub(super) fn round_int_casts(plan: LogicalPlan) -> Result<LogicalPlan> {
    let round_dec = Arc::new(ScalarUDF::from(PgRoundDecimal::new()));
    let rint = Arc::new(ScalarUDF::from(PgRint::new()));

    plan.transform_up(|node| {
        let is_projection = matches!(node, LogicalPlan::Projection(_));
        let schema: DFSchema = match node.inputs().as_slice() {
            [only] => (**only.schema()).clone(),
            _ => (**node.schema()).clone(),
        };
        let mut changed = false;
        let mapped = node.map_expressions(|expr| {
            let orig_name = (is_projection && !matches!(expr, Expr::Alias(_)))
                .then(|| expr.schema_name().to_string());
            let mut expr_changed = false;
            let out = expr.transform_up(|e| match e {
                Expr::Cast(mut cast)
                    if matches!(
                        cast.field.data_type(),
                        DataType::Int16 | DataType::Int32 | DataType::Int64
                    ) =>
                {
                    match cast.expr.get_type(&schema) {
                        Ok(DataType::Decimal128(_, s) | DataType::Decimal256(_, s)) if s > 0 => {
                            cast.expr = Box::new(round_dec.call(vec![*cast.expr]));
                            expr_changed = true;
                            Ok(Transformed::yes(Expr::Cast(cast)))
                        }
                        Ok(DataType::Float32 | DataType::Float64) => {
                            cast.expr = Box::new(rint.call(vec![*cast.expr]));
                            expr_changed = true;
                            Ok(Transformed::yes(Expr::Cast(cast)))
                        }
                        _ => Ok(Transformed::no(Expr::Cast(cast))),
                    }
                }
                Expr::TryCast(mut cast)
                    if matches!(
                        cast.field.data_type(),
                        DataType::Int16 | DataType::Int32 | DataType::Int64
                    ) =>
                {
                    match cast.expr.get_type(&schema) {
                        Ok(DataType::Decimal128(_, s) | DataType::Decimal256(_, s)) if s > 0 => {
                            cast.expr = Box::new(round_dec.call(vec![*cast.expr]));
                            expr_changed = true;
                            Ok(Transformed::yes(Expr::TryCast(cast)))
                        }
                        Ok(DataType::Float32 | DataType::Float64) => {
                            cast.expr = Box::new(rint.call(vec![*cast.expr]));
                            expr_changed = true;
                            Ok(Transformed::yes(Expr::TryCast(cast)))
                        }
                        _ => Ok(Transformed::no(Expr::TryCast(cast))),
                    }
                }
                other => Ok(Transformed::no(other)),
            })?;
            if expr_changed {
                changed = true;
                let expr = match orig_name {
                    Some(name) => out.data.alias(name),
                    None => out.data,
                };
                Ok(Transformed::yes(expr))
            } else {
                Ok(out)
            }
        })?;
        if changed {
            Ok(Transformed::yes(mapped.data))
        } else {
            Ok(Transformed::no(mapped.data))
        }
    })
    .data()
}

/// Allows an unconstrained `numeric` column (carried as its exact `Utf8`
/// text) only where text gives the same answer as Postgres: as it is in a
/// projection, in `IS [NOT] NULL` (in a projection, a filter, or an
/// aggregate's FILTER), in `count(col)`, and in `count(DISTINCT col)`, which
/// is rewritten to count `pg_numeric_key(col)`. Any other use, such as a
/// comparison, sort, group, join key, DISTINCT, UNION, arithmetic, or
/// another aggregate, is refused.
pub(super) fn guard_unconstrained_numeric(plan: LogicalPlan) -> Result<LogicalPlan> {
    let key_udf = Arc::new(ScalarUDF::from(PgNumericKey::new()));
    plan.transform_up_with_subqueries(|plan| {
        let inputs: Vec<_> = plan
            .inputs()
            .into_iter()
            .map(|i| Arc::clone(i.schema()))
            .collect();
        let is_num = |expr: &Expr| match expr {
            Expr::Column(column) => inputs.iter().any(|schema| {
                schema
                    .qualified_field_from_column(column)
                    .is_ok_and(|(_, field)| is_unconstrained_numeric(field))
            }),
            Expr::ScalarSubquery(sub) => sub
                .subquery
                .schema()
                .fields()
                .iter()
                .any(|f| is_unconstrained_numeric(f)),
            Expr::InSubquery(in_sub) => in_sub
                .subquery
                .subquery
                .schema()
                .fields()
                .iter()
                .any(|f| is_unconstrained_numeric(f)),
            _ => false,
        };
        let has_num = |expr: &Expr| expr.exists(|e| Ok(is_num(e))).unwrap_or(false);

        if let LogicalPlan::Distinct(_) | LogicalPlan::Union(_) = &plan {
            if inputs
                .iter()
                .flat_map(|s| s.fields().iter())
                .any(|f| is_unconstrained_numeric(f))
            {
                return refuse_unconstrained_numeric();
            }
        }

        if let LogicalPlan::Aggregate(mut agg) = plan {
            if agg.group_expr.iter().any(&has_num) {
                return refuse_unconstrained_numeric();
            }
            let mut changed = false;
            for expr in &mut agg.aggr_expr {
                if !has_num(expr) {
                    continue;
                }
                if let Some(new_expr) = rewrite_numeric_count(expr, &is_num, &has_num, &key_udf)? {
                    *expr = new_expr;
                    changed = true;
                }
            }
            let plan = LogicalPlan::Aggregate(agg);
            return Ok(if changed {
                Transformed::yes(plan)
            } else {
                Transformed::no(plan)
            });
        }

        let projected = matches!(plan, LogicalPlan::Projection(_));
        let filtered = matches!(plan, LogicalPlan::Filter(_));
        plan.map_expressions(|expr| {
            if !has_num(&expr) {
                return Ok(Transformed::no(expr));
            }
            let inner = match &expr {
                Expr::Alias(alias) => alias.expr.as_ref(),
                other => other,
            };
            if projected && is_num(inner) {
                return Ok(Transformed::no(expr));
            }
            if (projected || filtered) && is_numeric_null_pred(inner, &is_num, &has_num) {
                return Ok(Transformed::no(expr));
            }
            refuse_unconstrained_numeric()
        })
    })
    .data()
}

/// The refusal of an unconstrained `numeric` column in an expression.
fn refuse_unconstrained_numeric<T>() -> Result<T> {
    plan_err!("unconstrained numeric column can't be used in this expression")
}

/// For an aggregate that uses an unconstrained `numeric` column: refuses it
/// unless it is `count(col)` with no ORDER BY and a FILTER that uses the
/// column only in `IS [NOT] NULL`; returns `count(DISTINCT
/// pg_numeric_key(col))`, under the original name, for `count(DISTINCT
/// col)`; and `None` (keep it) for `count(col)`.
fn rewrite_numeric_count(
    expr: &Expr,
    is_num: &impl Fn(&Expr) -> bool,
    has_num: &impl Fn(&Expr) -> bool,
    key_udf: &Arc<ScalarUDF>,
) -> Result<Option<Expr>> {
    let (alias_info, inner) = match expr {
        Expr::Alias(a) => (
            Some((a.relation.clone(), a.name.clone(), a.metadata.clone())),
            a.expr.as_ref(),
        ),
        other => (None, other),
    };
    let Expr::AggregateFunction(af) = inner else {
        return plan_err!("unconstrained numeric column can't be used in this expression");
    };
    if af.func.name() != "count"
        || af.params.args.len() != 1
        || !is_num(&af.params.args[0])
        || !af.params.order_by.is_empty()
    {
        return plan_err!("unconstrained numeric column can't be used in this expression");
    }
    if let Some(filter) = &af.params.filter {
        if has_num(filter) && !is_numeric_null_pred(filter, is_num, has_num) {
            return plan_err!("unconstrained numeric column can't be used in this expression");
        }
    }
    if !af.params.distinct {
        return Ok(None);
    }
    let mut new_af = af.clone();
    new_af.params.args[0] = key_udf.call(vec![af.params.args[0].clone()]);
    let rewritten = Expr::AggregateFunction(new_af);
    let out = match alias_info {
        Some((relation, name, meta)) => {
            rewritten.alias_qualified_with_metadata(relation, name, meta)
        }
        None => rewritten.alias(expr.schema_name().to_string()),
    };
    Ok(Some(out))
}

/// Whether `expr` uses unconstrained `numeric` columns only in
/// `IS [NOT] NULL` of the column itself, combined with NOT, AND and OR.
fn is_numeric_null_pred(
    expr: &Expr,
    is_num: &impl Fn(&Expr) -> bool,
    has_num: &impl Fn(&Expr) -> bool,
) -> bool {
    if !has_num(expr) {
        return true;
    }
    match expr {
        Expr::IsNull(inner) | Expr::IsNotNull(inner) => is_num(inner),
        Expr::Not(inner) => is_numeric_null_pred(inner, is_num, has_num),
        Expr::BinaryExpr(b) if matches!(b.op, Operator::And | Operator::Or) => {
            is_numeric_null_pred(&b.left, is_num, has_num)
                && is_numeric_null_pred(&b.right, is_num, has_num)
        }
        _ => false,
    }
}

/// Refuses expressions whose `numeric` result DataFusion computes
/// differently from Postgres: division with a `numeric` operand (DataFusion
/// doesn't follow Postgres's rules for the scale of a quotient); `+`, `-`,
/// `*`, `/` or `%` with one float and one `numeric` operand (DataFusion
/// coerces them differently); `round` or `trunc` of a `numeric` with a
/// scale that isn't a constant; `power`, `pow`, `sqrt`, `exp`, `ln`, `log`,
/// `log10` or `log2` with a `numeric` argument; and `COALESCE` or `CASE`
/// whose results mix `numeric` scales (`has_mixed_decimal_scales`).
pub(super) fn guard_numeric_arithmetic(plan: LogicalPlan) -> Result<LogicalPlan> {
    let is_dec = |t: &DataType| matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..));
    let is_flt = |t: &DataType| matches!(t, DataType::Float32 | DataType::Float64);
    plan.transform_up_with_subqueries(|plan| {
        let schema = match plan.inputs().as_slice() {
            [input] => Arc::clone(input.schema()),
            _ => Arc::clone(plan.schema()),
        };
        plan.map_expressions(|expr| {
            expr.transform_down(|expr| {
                if let Expr::BinaryExpr(b) = &expr {
                    let lt = b.left.get_type(&schema).ok();
                    let rt = b.right.get_type(&schema).ok();
                    if let (Some(lt), Some(rt)) = (lt.as_ref(), rt.as_ref()) {
                        if b.op == Operator::Divide && (is_dec(lt) || is_dec(rt)) {
                            return plan_err!(
                                "numeric division is not supported across shards"
                            );
                        }
                        if matches!(
                            b.op,
                            Operator::Plus
                                | Operator::Minus
                                | Operator::Multiply
                                | Operator::Divide
                                | Operator::Modulo
                        ) && ((is_flt(lt) && is_dec(rt)) || (is_dec(lt) && is_flt(rt)))
                        {
                            return plan_err!(
                                "mixing float and numeric in arithmetic is not supported across shards"
                            );
                        }
                    }
                }
                if let Expr::ScalarFunction(sf) = &expr {
                    let name = sf.func.name();
                    if (name.eq_ignore_ascii_case("round") || name.eq_ignore_ascii_case("trunc"))
                        && sf.args.len() == 2
                        && sf.args[0].get_type(&schema).is_ok_and(|t| is_dec(&t))
                        && !is_const_expr(&sf.args[1])
                    {
                        return plan_err!(
                            "{name}() on numeric with a non-constant scale is not supported across shards"
                        );
                    }
                    if matches!(
                        name.to_ascii_lowercase().as_str(),
                        "power" | "pow" | "sqrt" | "exp" | "ln" | "log" | "log10" | "log2"
                    ) && sf
                        .args
                        .iter()
                        .any(|a| a.get_type(&schema).is_ok_and(|t| is_dec(&t)))
                    {
                        return plan_err!("{name}() on numeric is not supported across shards");
                    }
                    if name.eq_ignore_ascii_case("coalesce")
                        && has_mixed_decimal_scales(&sf.args, &schema)
                    {
                        return plan_err!(
                            "COALESCE mixing numeric scales is not supported across shards"
                        );
                    }
                }
                if let Expr::Case(case) = &expr {
                    let branches: Vec<Expr> = case
                        .when_then_expr
                        .iter()
                        .map(|(_, then)| (**then).clone())
                        .chain(case.else_expr.iter().map(|e| (**e).clone()))
                        .collect();
                    if has_mixed_decimal_scales(&branches, &schema) {
                        return plan_err!(
                            "CASE mixing numeric scales is not supported across shards"
                        );
                    }
                }
                Ok(Transformed::no(expr))
            })
        })
    })
    .data()
}

/// Whether the decimals among `exprs` have different scales, or a decimal
/// is mixed with a value of another type (NULL and untyped values aside).
fn has_mixed_decimal_scales(exprs: &[Expr], schema: &DFSchema) -> bool {
    let mut seen_dec_scale: Option<i8> = None;
    let mut has_non_dec = false;
    for e in exprs {
        match e.get_type(schema).ok() {
            Some(DataType::Null) | None => {}
            Some(DataType::Decimal128(_, s) | DataType::Decimal256(_, s)) => {
                if let Some(prev) = seen_dec_scale {
                    if prev != s {
                        return true;
                    }
                } else {
                    seen_dec_scale = Some(s);
                }
            }
            Some(_) => has_non_dec = true,
        }
    }
    seen_dec_scale.is_some() && has_non_dec
}

/// Whether `expr` is a literal, possibly negated, aliased or cast.
fn is_const_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(..) => true,
        Expr::Negative(inner) => is_const_expr(inner),
        Expr::Alias(a) => is_const_expr(&a.expr),
        Expr::Cast(c) => is_const_expr(&c.expr),
        _ => false,
    }
}

/// Refuses intervals where Arrow's answer differs from Postgres's (Arrow
/// compares intervals field by field and writes them differently): an
/// interval column in the answer, and an interval compared, sorted, made
/// DISTINCT, grouped, joined on, cast to text, passed to `min` or `max`, or
/// in a window's PARTITION BY or ORDER BY. Also refuses `numeric` results
/// of another scale than Postgres's: `trunc`, `round`, `ceil`, `ceiling` or
/// `floor`, with one argument, of a `numeric` with a positive scale, `least`
/// or `greatest` mixing `numeric` scales, and `stddev` or `variance` (in any
/// form, also as a window function) of an integer or a `numeric`.
pub(super) fn guard_intervals_and_numeric_scale(plan: LogicalPlan) -> Result<LogicalPlan> {
    use datafusion::logical_expr::WindowFunctionDefinition;

    let is_interval = |t: &DataType| matches!(t, DataType::Interval(..) | DataType::Duration(..));
    let is_str =
        |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let is_dec_scaled = |t: &DataType| {
        matches!(
            t,
            DataType::Decimal128(_, s) | DataType::Decimal256(_, s) if *s > 0
        )
    };
    let is_int_or_dec = |t: &DataType| {
        matches!(
            t,
            DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
    };
    let is_stat_agg = |name: &str| {
        matches!(
            name.to_ascii_lowercase().as_str(),
            "stddev" | "stddev_samp" | "stddev_pop" | "variance" | "var" | "var_samp" | "var_pop"
        )
    };

    if plan
        .schema()
        .fields()
        .iter()
        .any(|f| is_interval(f.data_type()))
    {
        return plan_err!("interval output is not supported across shards");
    }

    plan.transform_up_with_subqueries(|plan| {
        let schema = match plan.inputs().as_slice() {
            [input] => Arc::clone(input.schema()),
            _ => Arc::clone(plan.schema()),
        };
        let has_interval = |e: &Expr| e.get_type(&schema).is_ok_and(|t| is_interval(&t));
        match &plan {
            LogicalPlan::Sort(s) if s.expr.iter().any(|e| has_interval(&e.expr)) => {
                return plan_err!("interval ordering is not supported across shards");
            }
            LogicalPlan::Distinct(_)
                if schema.fields().iter().any(|f| is_interval(f.data_type())) =>
            {
                return plan_err!("DISTINCT on interval is not supported across shards");
            }
            LogicalPlan::Aggregate(a) if a.group_expr.iter().any(&has_interval) => {
                return plan_err!("GROUP BY on interval is not supported across shards");
            }
            LogicalPlan::Join(j)
                if j.on.iter().any(|(l, r)| has_interval(l) || has_interval(r)) =>
            {
                return plan_err!("joining on interval is not supported across shards");
            }
            _ => {}
        }
        plan.map_expressions(|expr| {
            expr.transform_down(|expr| {
                match &expr {
                    Expr::BinaryExpr(b)
                        if matches!(
                            b.op,
                            Operator::Eq
                                | Operator::NotEq
                                | Operator::Lt
                                | Operator::LtEq
                                | Operator::Gt
                                | Operator::GtEq
                                | Operator::IsDistinctFrom
                                | Operator::IsNotDistinctFrom
                        ) && (has_interval(&b.left) || has_interval(&b.right)) =>
                    {
                        return plan_err!("interval comparison is not supported across shards");
                    }
                    Expr::Between(b)
                        if has_interval(&b.expr)
                            || has_interval(&b.low)
                            || has_interval(&b.high) =>
                    {
                        return plan_err!("interval comparison is not supported across shards");
                    }
                    Expr::InList(in_list)
                        if has_interval(&in_list.expr)
                            || in_list.list.iter().any(&has_interval) =>
                    {
                        return plan_err!("interval comparison is not supported across shards");
                    }
                    Expr::Cast(c) if is_str(c.field.data_type()) && has_interval(&c.expr) => {
                        return plan_err!(
                            "casting interval to text is not supported across shards"
                        );
                    }
                    Expr::TryCast(c) if is_str(c.field.data_type()) && has_interval(&c.expr) => {
                        return plan_err!(
                            "casting interval to text is not supported across shards"
                        );
                    }
                    Expr::ScalarFunction(sf) => {
                        let name = sf.func.name();
                        if sf.args.len() == 1
                            && matches!(
                                name.to_ascii_lowercase().as_str(),
                                "trunc" | "round" | "ceil" | "ceiling" | "floor"
                            )
                            && sf.args[0]
                                .get_type(&schema)
                                .is_ok_and(|t| is_dec_scaled(&t))
                        {
                            return plan_err!(
                                "{name}() on scaled numeric is not supported across shards"
                            );
                        }
                        if (name.eq_ignore_ascii_case("least")
                            || name.eq_ignore_ascii_case("greatest"))
                            && has_mixed_decimal_scales(&sf.args, &schema)
                        {
                            return plan_err!(
                                "{name}() mixing numeric scales is not supported across shards"
                            );
                        }
                    }
                    Expr::AggregateFunction(agg) => {
                        let name = agg.func.name();
                        if (name.eq_ignore_ascii_case("min") || name.eq_ignore_ascii_case("max"))
                            && agg.params.args.iter().any(&has_interval)
                        {
                            return plan_err!(
                                "{name}() on interval is not supported across shards"
                            );
                        }
                        if is_stat_agg(name)
                            && agg
                                .params
                                .args
                                .iter()
                                .any(|a| a.get_type(&schema).is_ok_and(|t| is_int_or_dec(&t)))
                        {
                            return plan_err!(
                                "{name}() on integer or numeric is not supported across shards"
                            );
                        }
                    }
                    Expr::WindowFunction(win) => {
                        if win.params.partition_by.iter().any(&has_interval)
                            || win.params.order_by.iter().any(|e| has_interval(&e.expr))
                        {
                            return plan_err!(
                                "windowing on interval is not supported across shards"
                            );
                        }
                        if let WindowFunctionDefinition::AggregateUDF(f) = &win.fun {
                            let name = f.name();
                            if is_stat_agg(name)
                                && win
                                    .params
                                    .args
                                    .iter()
                                    .any(|a| a.get_type(&schema).is_ok_and(|t| is_int_or_dec(&t)))
                            {
                                return plan_err!(
                                    "{name}() on integer or numeric is not supported across shards"
                                );
                            }
                        }
                    }
                    _ => {}
                }
                Ok(Transformed::no(expr))
            })
        })
    })
    .data()
}
