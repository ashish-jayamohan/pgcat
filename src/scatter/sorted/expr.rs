//! Resolves table columns, output aliases, collations, and expression types for sorted scatter planning.
//!
//! Functions in this module map `ORDER BY`, `GROUP BY`, and `DISTINCT` AST expressions to
//! schema-verified column references or inferred Postgres type OIDs and render them back to SQL.

use super::super::gather::is_number;
use super::{is_text_oid, DYNAMIC_OID};
use crate::codec::{
    BOOL_OID, DATE_OID, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NUMERIC_OID,
    TEXT_OID, TIMESTAMPTZ_OID, TIMESTAMP_OID, UUID_OID, VARCHAR_OID,
};
use crate::query_router::node;
use crate::schema::Schema;
use crate::sql::{self, ast, Statement};

/// A resolved column from a `FROM` table, optionally wrapped in a mergeable type cast.
#[derive(PartialEq, Clone, Copy)]
pub(super) struct Column<'a> {
    /// Table name or alias as referenced in the query.
    pub(super) table: &'a str,
    pub(super) name: &'a str,
    pub(super) type_oid: i32,
    pub(super) cast: Option<&'static str>,
}

/// Resolves an `ORDER BY` item against the `SELECT` target list by ordinal position or
/// output column name, or returns the item unchanged if it does not refer to a target.
/// Returns `None` if the name is ambiguous or may be shadowed by a `*` target.
pub(super) fn output<'a>(item: &'a Statement, targets: &'a [ast::Node]) -> Option<&'a Statement> {
    use ast::a_const::Val;

    match item {
        Statement::AConst(ast::AConst {
            val: Some(Val::Ival(number)),
            ..
        }) => {
            let index = usize::try_from(number.ival).ok()?.checked_sub(1)?;
            let starred = |target| self::target(target).is_none_or(|(_, value)| stars(value));
            if targets.get(..=index)?.iter().any(starred) {
                return None;
            }
            Some(self::target(&targets[index])?.1)
        }
        Statement::ColumnRef(by) if by.fields.len() == 1 => {
            let name = last(&by.fields);
            let (mut own, mut starred) = (None, false);
            for target in targets {
                let (alias, value) = self::target(target)?;
                starred |= stars(value);
                let called = match alias {
                    "" => last_of(value),
                    alias => Some(alias),
                };
                if called == Some(name) {
                    if own.is_some_and(|prev| prev != value) {
                        return None;
                    }
                    own = Some(value);
                }
            }
            match own {
                Some(_) if starred => None,
                Some(value) => Some(value),
                None => Some(item),
            }
        }
        _ => Some(item),
    }
}

/// Unwraps a `COLLATE "C"` / `COLLATE "POSIX"` clause; returns `None` for any
/// other collation.
pub(super) fn unwrap_c_collate(expr: &Statement) -> Option<(&Statement, bool)> {
    match expr {
        Statement::CollateClause(collate) if is_c_collation(&collate.collname) => {
            Some((node(&collate.arg)?, true))
        }
        Statement::CollateClause(_) => None,
        _ => Some((expr, false)),
    }
}

/// Resolves an ORDER BY or DISTINCT expression to its unwrapped AST, SQL, and
/// mergeable type OID. Rejects bare constants/parameters, non-C collations,
/// aggregates, and volatile/unknown expressions.
pub(super) fn expr_key<'a>(
    item: &'a Statement,
    targets: &'a [ast::Node],
    tables: &[&ast::RangeVar],
    schema: &Schema,
) -> Option<(&'a Statement, String, i32)> {
    let (expr, collated) = unwrap_c_collate(output(item, targets)?)?;
    if matches!(expr, Statement::AConst(_) | Statement::ParamRef(_)) {
        return None;
    }
    let type_oid = expr_type(expr, tables, schema, false)?;
    if type_oid < 0 || (collated && !is_text_oid(type_oid)) {
        return None;
    }
    Some((expr, expr_to_sql(expr)?, type_oid))
}

const NULL_OID: i32 = -1;

fn is_numeric_oid(oid: i32) -> bool {
    matches!(
        oid,
        DYNAMIC_OID | INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID | FLOAT4_OID | FLOAT8_OID
    )
}

fn promote_numeric(a: Option<i32>, b: Option<i32>) -> i32 {
    match (a, b) {
        (Some(FLOAT8_OID), _) | (_, Some(FLOAT8_OID)) => FLOAT8_OID,
        (Some(FLOAT4_OID), Some(FLOAT4_OID))
        | (Some(FLOAT4_OID), None)
        | (None, Some(FLOAT4_OID)) => FLOAT4_OID,
        (Some(FLOAT4_OID), _) | (_, Some(FLOAT4_OID)) => FLOAT8_OID,
        _ => DYNAMIC_OID,
    }
}

/// Unifies result types across COALESCE / CASE branches.
fn unify_types(oids: impl IntoIterator<Item = i32>) -> Option<i32> {
    let mut acc: Option<i32> = None;
    for oid in oids {
        if oid == NULL_OID {
            continue;
        }
        acc = Some(match acc {
            None => oid,
            Some(prev) if prev == oid => prev,
            Some(prev) if is_text_oid(prev) && is_text_oid(oid) => TEXT_OID,
            Some(prev) if is_numeric_oid(prev) && is_numeric_oid(oid) => {
                promote_numeric(Some(prev), Some(oid))
            }
            _ => return None,
        });
    }
    acc
}

/// Checks whether a boolean condition inside a CASE expression is pure and
/// references only expressions `expr_type` accepts.
fn safe_predicate(
    expr: &Statement,
    tables: &[&ast::RangeVar],
    schema: &Schema,
    allow_agg: bool,
) -> bool {
    match expr {
        Statement::NullTest(nt) => node(&nt.arg)
            .and_then(|n| expr_type(n, tables, schema, allow_agg))
            .is_some(),
        Statement::BooleanTest(bt) => node(&bt.arg)
            .and_then(|n| expr_type(n, tables, schema, allow_agg))
            .is_some(),
        Statement::BoolExpr(be) => be.args.iter().all(|a| {
            a.node
                .as_ref()
                .is_some_and(|n| safe_predicate(n, tables, schema, allow_agg))
        }),
        Statement::AExpr(aexpr) => {
            let op_ok = match aexpr.kind() {
                ast::AExprKind::AexprOp => matches!(
                    aexpr.name.as_slice(),
                    [ast::Node { node: Some(Statement::String(op)) }]
                        if matches!(
                            op.sval.as_str(),
                            "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=" | "~~" | "!~~" | "~~*" | "!~~*"
                        )
                ),
                ast::AExprKind::AexprDistinct
                | ast::AExprKind::AexprNotDistinct
                | ast::AExprKind::AexprBetween
                | ast::AExprKind::AexprNotBetween
                | ast::AExprKind::AexprIn => true,
                _ => false,
            };
            if !op_ok {
                return false;
            }
            let ok = |n: &Option<Box<ast::Node>>| match node(n) {
                None => true,
                Some(Statement::List(list)) => list.items.iter().all(|i| {
                    i.node
                        .as_ref()
                        .and_then(|v| expr_type(v, tables, schema, allow_agg))
                        .is_some()
                }),
                Some(v) => expr_type(v, tables, schema, allow_agg).is_some(),
            };
            ok(&aexpr.lexpr) && ok(&aexpr.rexpr)
        }
        _ => expr_type(expr, tables, schema, allow_agg) == Some(BOOL_OID),
    }
}

/// Infers the Postgres type OID of an `ORDER BY` or `DISTINCT` expression.
/// Returns `DYNAMIC_OID` (`0`) when the concrete type is not known during planning and is
/// taken from the shards' `RowDescription`, and `NULL_OID` (`-1`) for a bare `NULL` literal.
pub(super) fn expr_type(
    expr: &Statement,
    tables: &[&ast::RangeVar],
    schema: &Schema,
    allow_agg: bool,
) -> Option<i32> {
    use ast::a_const::Val;

    match expr {
        Statement::ColumnRef(_) => column(expr, tables, schema).map(|c| c.type_oid),
        Statement::CollateClause(collate) if is_c_collation(&collate.collname) => {
            let oid = expr_type(node(&collate.arg)?, tables, schema, allow_agg)?;
            is_text_oid(oid).then_some(oid)
        }
        Statement::CollateClause(_) => None,
        Statement::FuncCall(call) => {
            if call.over.is_some() || call.agg_filter.is_some() {
                return None;
            }
            let parts: Vec<&str> = call
                .funcname
                .iter()
                .filter_map(|p| match &p.node {
                    Some(Statement::String(s)) => Some(s.sval.as_str()),
                    _ => None,
                })
                .collect();
            let ([name] | ["pg_catalog", name]) = parts.as_slice() else {
                return None;
            };
            if allow_agg {
                match *name {
                    "count" => return Some(INT8_OID),
                    "bool_and" | "bool_or" | "every" => return Some(BOOL_OID),
                    "sum" => {
                        return match call.args.as_slice() {
                            [arg] => match expr_type(arg.node.as_ref()?, tables, schema, true)? {
                                INT2_OID | INT4_OID => Some(INT8_OID),
                                INT8_OID | NUMERIC_OID => Some(NUMERIC_OID),
                                FLOAT4_OID => Some(FLOAT4_OID),
                                FLOAT8_OID => Some(FLOAT8_OID),
                                DYNAMIC_OID => Some(DYNAMIC_OID),
                                _ => None,
                            },
                            _ => None,
                        };
                    }
                    "avg" => {
                        return match call.args.as_slice() {
                            [arg] => match expr_type(arg.node.as_ref()?, tables, schema, true)? {
                                INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID => Some(NUMERIC_OID),
                                FLOAT4_OID | FLOAT8_OID => Some(FLOAT8_OID),
                                DYNAMIC_OID => Some(DYNAMIC_OID),
                                _ => None,
                            },
                            _ => None,
                        };
                    }
                    "min" | "max" => {
                        return match call.args.as_slice() {
                            [arg] => expr_type(arg.node.as_ref()?, tables, schema, true),
                            _ => None,
                        };
                    }
                    _ => {}
                }
            }
            if call.agg_star || call.agg_distinct || !call.agg_order.is_empty() {
                return None;
            }
            let arg_types: Option<Vec<i32>> = call
                .args
                .iter()
                .map(|a| expr_type(a.node.as_ref()?, tables, schema, allow_agg))
                .collect();
            let arg_types = arg_types?;
            match *name {
                "lower" | "upper" | "btrim" | "ltrim" | "rtrim" | "trim" | "left" | "right"
                | "substr" | "substring" | "replace" | "concat" | "concat_ws" | "initcap"
                | "reverse"
                    if !arg_types.is_empty() =>
                {
                    Some(TEXT_OID)
                }
                "length" | "char_length" | "character_length" | "octet_length" | "strpos"
                    if !arg_types.is_empty() =>
                {
                    Some(INT4_OID)
                }
                "abs" | "ceil" | "ceiling" | "floor" | "round" | "trunc" | "sign"
                    if !arg_types.is_empty() && arg_types.iter().all(|&o| is_numeric_oid(o)) =>
                {
                    match arg_types[0] {
                        FLOAT4_OID => Some(FLOAT4_OID),
                        FLOAT8_OID => Some(FLOAT8_OID),
                        _ => Some(DYNAMIC_OID),
                    }
                }
                "nullif" if arg_types.len() == 2 => unify_types(arg_types),
                _ => None,
            }
        }
        Statement::TypeCast(cast) => {
            expr_type(node(&cast.arg)?, tables, schema, allow_agg)?;
            cast_type_oid(cast.type_name.as_ref()?)
        }
        Statement::AExpr(aexpr) if aexpr.kind() == ast::AExprKind::AexprOp => {
            let [ast::Node {
                node: Some(Statement::String(op)),
            }] = aexpr.name.as_slice()
            else {
                return None;
            };
            let left = match node(&aexpr.lexpr) {
                Some(n) => Some(expr_type(n, tables, schema, allow_agg)?),
                None => None,
            };
            let right = match node(&aexpr.rexpr) {
                Some(n) => Some(expr_type(n, tables, schema, allow_agg)?),
                None => None,
            };
            match op.sval.as_str() {
                "+" | "-" | "*" | "/" | "%" => {
                    if left.is_some_and(|o| !is_numeric_oid(o))
                        || right.is_some_and(|o| !is_numeric_oid(o))
                    {
                        return None;
                    }
                    Some(promote_numeric(left, right))
                }
                "||" => match (left?, right?) {
                    (TEXT_OID | VARCHAR_OID | NULL_OID, TEXT_OID | VARCHAR_OID | NULL_OID) => {
                        Some(TEXT_OID)
                    }
                    _ => None,
                },
                _ => None,
            }
        }
        Statement::CoalesceExpr(ce) => {
            let types: Option<Vec<i32>> = ce
                .args
                .iter()
                .map(|a| expr_type(a.node.as_ref()?, tables, schema, allow_agg))
                .collect();
            unify_types(types?)
        }
        Statement::CaseExpr(case) => {
            let has_arg = case.arg.is_some();
            if let Some(arg) = node(&case.arg) {
                expr_type(arg, tables, schema, allow_agg)?;
            }
            let mut results = Vec::with_capacity(case.args.len() + 1);
            for when in &case.args {
                let Some(Statement::CaseWhen(when)) = when.node.as_ref() else {
                    return None;
                };
                let cond = node(&when.expr)?;
                if has_arg {
                    expr_type(cond, tables, schema, allow_agg)?;
                } else if !safe_predicate(cond, tables, schema, allow_agg) {
                    return None;
                }
                results.push(expr_type(node(&when.result)?, tables, schema, allow_agg)?);
            }
            if let Some(def) = node(&case.defresult) {
                results.push(expr_type(def, tables, schema, allow_agg)?);
            }
            unify_types(results)
        }
        Statement::AConst(ast::AConst { isnull: true, .. }) => Some(NULL_OID),
        Statement::AConst(ast::AConst { val: Some(val), .. }) => match val {
            Val::Ival(_) => Some(INT4_OID),
            Val::Fval(_) => Some(NUMERIC_OID),
            Val::Sval(_) => Some(TEXT_OID),
            Val::Boolval(_) => Some(BOOL_OID),
            _ => None,
        },
        Statement::ParamRef(_) => Some(DYNAMIC_OID),
        _ => None,
    }
}

/// Returns the Postgres OID and canonical SQL name for a type cast (`::type`)
/// that pgcat knows how to order.
fn cast_type(type_name: &ast::TypeName) -> Option<(i32, &'static str)> {
    if !type_name.array_bounds.is_empty() || !type_name.typmods.is_empty() {
        return None;
    }
    let parts: Vec<&str> = type_name
        .names
        .iter()
        .filter_map(|p| match &p.node {
            Some(Statement::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect();
    let ([name] | ["pg_catalog", name]) = parts.as_slice() else {
        return None;
    };
    Some(match *name {
        "bool" => (BOOL_OID, "bool"),
        "int2" => (INT2_OID, "int2"),
        "int4" => (INT4_OID, "int4"),
        "int8" => (INT8_OID, "int8"),
        "numeric" => (NUMERIC_OID, "numeric"),
        "float4" => (FLOAT4_OID, "float4"),
        "float8" => (FLOAT8_OID, "float8"),
        "text" => (TEXT_OID, "text"),
        "varchar" => (VARCHAR_OID, "varchar"),
        "uuid" => (UUID_OID, "uuid"),
        "date" => (DATE_OID, "date"),
        "timestamp" => (TIMESTAMP_OID, "timestamp"),
        "timestamptz" => (TIMESTAMPTZ_OID, "timestamptz"),
        _ => return None,
    })
}

pub(super) fn cast_type_oid(type_name: &ast::TypeName) -> Option<i32> {
    cast_type(type_name).map(|(oid, _)| oid)
}

/// Renders one expression AST node back to Postgres SQL.
pub(super) fn expr_to_sql(expr: &Statement) -> Option<String> {
    let mut select = sql::parse("SELECT 1").ok()?.pop()?;
    let Statement::SelectStmt(ref mut stmt) = select else {
        return None;
    };
    let Statement::ResTarget(ref mut target) = stmt.target_list.first_mut()?.node.as_mut()? else {
        return None;
    };
    target.val = Some(Box::new(ast::Node {
        node: Some(expr.clone()),
    }));
    let rendered = sql::to_sql(&[select]).ok()?;
    Some(rendered.strip_prefix("SELECT ")?.to_owned())
}

/// Returns whether pgcat can compare values of `type_oid` in Postgres order once groups
/// are complete: numeric types plus types whose text representation sorts byte-by-byte.
pub(super) fn sorts_by_value(type_oid: i32) -> bool {
    is_number(type_oid) || is_text_oid(type_oid) || matches!(type_oid, BOOL_OID | UUID_OID)
}

/// Quotes a SQL identifier, doubling any embedded double quotes.
pub(super) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Collects all base tables referenced by a `FROM` clause, recursing through joins.
/// Returns `None` if the clause contains a subquery, an unknown table, or a column-renaming
/// alias such as `orders o (a, b)`.
pub(super) fn tables_of<'a>(
    from: &'a [ast::Node],
    schema: &Schema,
    tables: &mut Vec<&'a ast::RangeVar>,
) -> Option<()> {
    for item in from {
        match item.node.as_ref()? {
            Statement::RangeVar(table) => {
                let (of, name) = (&table.schemaname, &table.relname);
                let known = schema.is_sharded(of, name)? || schema.is_omnisharded(of, name);
                let renamed = table
                    .alias
                    .as_ref()
                    .is_some_and(|alias| !alias.colnames.is_empty());
                if !known || renamed {
                    return None;
                }
                tables.push(table);
            }
            // A join alias such as `(a JOIN b) AS j` hides the inner table names.
            Statement::JoinExpr(join) if join.alias.is_none() => {
                tables_of(std::slice::from_ref(join.larg.as_deref()?), schema, tables)?;
                tables_of(std::slice::from_ref(join.rarg.as_deref()?), schema, tables)?;
            }
            _ => return None,
        }
    }
    Some(())
}

/// Returns the alias of a `FROM` table, or its relation name if unaliased.
fn called(table: &ast::RangeVar) -> &str {
    match &table.alias {
        Some(alias) => &alias.aliasname,
        None => &table.relname,
    }
}

/// Resolves a column reference (with an optional mergeable cast and/or `COLLATE "C"`/`"POSIX"`)
/// against `tables` and `schema`.
pub(super) fn column<'a>(
    value: &'a Statement,
    tables: &[&'a ast::RangeVar],
    schema: &Schema,
) -> Option<Column<'a>> {
    let (value, collated) = match value {
        Statement::CollateClause(collate) if is_c_collation(&collate.collname) => {
            (node(&collate.arg)?, true)
        }
        _ => (value, false),
    };
    let (value, cast) = match value {
        Statement::TypeCast(cast) => {
            let type_name = cast.type_name.as_ref()?;
            if !type_name.typmods.is_empty() {
                return None;
            }
            (node(&cast.arg)?, Some(cast_type(type_name)?))
        }
        _ => (value, None),
    };
    let Statement::ColumnRef(column) = value else {
        return None;
    };
    let names = column.fields.iter().map(|field| match &field.node {
        Some(Statement::String(name)) => Some(name.sval.as_str()),
        // Reject wildcard (`*`) segments.
        _ => None,
    });
    let names = names.collect::<Option<Vec<_>>>()?;
    let (name, table) = names.split_last()?;

    let type_of = |table: &ast::RangeVar| schema.type_of(&table.schemaname, &table.relname, name);
    let has = |of: &&&ast::RangeVar| match *table {
        [] => type_of(of).is_some(),
        [name] => called(of) == name,
        [schema, name] => of.alias.is_none() && of.schemaname == schema && of.relname == name,
        _ => false,
    };

    let mut of = tables.iter().filter(has);
    let (table, None) = (of.next()?, of.next()) else {
        return None;
    };
    let base_oid = type_of(table)?;
    let (type_oid, cast_sql) = match cast {
        Some((oid, sql)) => (oid, Some(sql)),
        None => (base_oid, None),
    };
    if collated && !is_text_oid(type_oid) {
        return None;
    }
    Some(Column {
        table: called(table),
        name,
        type_oid,
        cast: cast_sql,
    })
}

/// Returns whether a `COLLATE` clause specifies `"C"` or `"POSIX"`, which match byte order.
fn is_c_collation(names: &[ast::Node]) -> bool {
    let parts: Option<Vec<&str>> = names
        .iter()
        .map(|part| match &part.node {
            Some(Statement::String(part)) => Some(part.sval.as_str()),
            _ => None,
        })
        .collect();
    matches!(
        parts.as_deref(),
        Some(["C" | "POSIX"] | ["pg_catalog", "C" | "POSIX"])
    )
}

/// Returns `(alias, expr)` for a `ResTarget` node, using an empty string when unaliased.
pub(super) fn target(target: &ast::Node) -> Option<(&str, &Statement)> {
    let Statement::ResTarget(target) = target.node.as_ref()? else {
        return None;
    };
    Some((&target.name, node(&target.val)?))
}

/// Returns the final identifier segment of a qualified name, or `""` for a star or non-string node.
pub(super) fn last(names: &[ast::Node]) -> &str {
    match names.last().and_then(|name| name.node.as_ref()) {
        Some(Statement::String(name)) => &name.sval,
        _ => "",
    }
}

/// Resolves an `ORDER BY` or `GROUP BY` item to a table column, checking output target
/// ordinals and aliases. When `own_first` is true (`ORDER BY`), output aliases take
/// precedence over input table columns; when false (`GROUP BY`), input columns win first.
pub(super) fn named<'a>(
    item: &'a Statement,
    targets: &'a [ast::Node],
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
    own_first: bool,
) -> Option<Column<'a>> {
    use ast::a_const::Val;

    match item {
        Statement::AConst(ast::AConst {
            val: Some(Val::Ival(number)),
            ..
        }) => {
            let index = usize::try_from(number.ival).ok()?.checked_sub(1)?;
            // Reject ordinals that follow a `*` because a star expands to an unknown column count.
            let starred = |target| self::target(target).is_none_or(|(_, value)| stars(value));
            if targets.get(..=index)?.iter().any(starred) {
                return None;
            }
            column(self::target(&targets[index])?.1)
        }
        Statement::ColumnRef(by) if by.fields.len() == 1 => {
            // In `GROUP BY` (`!own_first`), an input table column takes precedence over an
            // output alias; only fall back to output targets if no table has that column.
            if !own_first {
                if let Some(col) = column(item) {
                    return Some(col);
                }
            }
            let name = last(&by.fields);
            let (mut own, mut starred) = (None, false);
            for target in targets {
                let (alias, value) = self::target(target)?;
                // Determine Postgres's implicit column name when no explicit alias is given.
                let called = match alias {
                    "" => last_of(value)?,
                    alias => alias,
                };
                starred |= stars(value);
                if called == name {
                    let its = column(value)?;
                    if own.is_some_and(|own| own != its) {
                        return None;
                    }
                    own = Some(its);
                }
            }
            match own {
                // A `*` target could also expand to a column with the same name.
                Some(_) if starred => None,
                own => own.or_else(|| own_first.then(|| column(item)).flatten()),
            }
        }
        _ => column(item),
    }
}

/// Returns whether a target expression is a wildcard (`*` or `table.*`).
pub(super) fn stars(value: &Statement) -> bool {
    matches!(value, Statement::ColumnRef(column) if last(&column.fields).is_empty())
}

/// Returns Postgres's implicit output column name for an unaliased target expression,
/// or `""` for wildcards and `None` for expressions whose implicit name is not tracked here.
fn last_of(value: &Statement) -> Option<&str> {
    match value {
        Statement::ColumnRef(column) => Some(last(&column.fields)),
        Statement::CollateClause(collate) => last_of(node(&collate.arg)?),
        Statement::TypeCast(cast) => match last_of(node(&cast.arg)?) {
            Some(name) if !name.is_empty() && name != "?column?" => Some(name),
            _ => cast.type_name.as_ref().map(|t| last(&t.names)),
        },
        Statement::FuncCall(call) => Some(last(&call.funcname)),
        Statement::AExpr(_) | Statement::AConst(_) => Some("?column?"),
        _ => None,
    }
}
