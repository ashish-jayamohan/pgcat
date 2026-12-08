//! Whether the sharded tables a SELECT joins are co-located: every row of
//! the join is made of rows that one shard holds, so the shards' joins add
//! up to the whole.
//!
//! Rows of two sharded tables are on one shard when their sharding keys are
//! equal, as every table is sharded on the same column. A table that isn't
//! sharded is whole on every shard.

use std::collections::HashSet;

use crate::query_router::{casts_to, node};
use crate::schema::Schema;
use crate::sharding::KeyType;
use crate::sql::{ast, Statement};

/// Sharded tables, by the name the statement calls each, in groups: where
/// the join puts rows of a group's tables together, they are all rows of
/// one shard.
type Groups<'a> = Vec<Vec<&'a str>>;

/// The names of two tables whose sharding keys a condition says are equal:
/// `a` and `b` of `a.key = b.key`.
type Equal<'a> = Vec<(&'a str, &'a str)>;

/// The sharding key's column, in lowercase, and the type of its values.
struct KeyColumn<'a> {
    column: &'a str,
    of: KeyType,
}

impl<'a> KeyColumn<'a> {
    /// The key's type is the type of a sharded table's key column in
    /// `schema`. It is the pool's key type, as pgcat refuses a sharded table
    /// with another.
    fn of(schema: &Schema, column: &'a str) -> Self {
        let of = schema.types.iter().find_map(|(name, of)| {
            let (table, name) = name.rsplit_once('.')?;
            let sharded = schema.sharded.get(table) == Some(&true);
            (sharded && name.to_lowercase() == column)
                .then(|| KeyType::of(&of.to_string()))
                .flatten()
        });
        KeyColumn {
            column,
            of: of.unwrap_or_default(),
        }
    }
}

impl std::ops::Deref for KeyColumn<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        self.column
    }
}

/// A literal or `$param` value compared to the sharding key in a `WHERE`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyValue {
    Literal(String),
    Param(i32),
}

/// How many sharded tables a statement joins, if they are co-located: the
/// `target` it writes, if it writes one, and the tables of its `from`,
/// which `condition` filters the rows of (including `IN`, `EXISTS` and
/// correlated scalar subqueries on the sharding key). `key` is the sharding
/// key's column, in lowercase.
pub fn colocated(
    target: Option<&ast::RangeVar>,
    from: &[ast::Node],
    condition: Option<&Statement>,
    schema: &Schema,
    key: &str,
) -> Option<usize> {
    let empty = HashSet::new();
    let key = &KeyColumn::of(schema, key);
    colocated_with(target, from, condition, &[], &empty, schema, key, false).map(|(n, _)| n)
}

/// Like [`colocated`], for a statement routed to one shard by its key: also
/// walks `extra` expression lists (target list, SET, RETURNING), ignores
/// already-validated `ctes`, and returns the outer `condition`'s sharding key
/// value if it filters on one.
pub fn colocated_keyed(
    target: Option<&ast::RangeVar>,
    from: &[ast::Node],
    condition: Option<&Statement>,
    extra: &[&[ast::Node]],
    ctes: &HashSet<String>,
    schema: &Schema,
    key: &str,
) -> Option<(usize, Option<KeyValue>)> {
    let key = &KeyColumn::of(schema, key);
    colocated_with(target, from, condition, extra, ctes, schema, key, true)
}

/// Like [`colocated_keyed`], for an `INSERT` into a sharded target with
/// optional `VALUES`, `ON CONFLICT DO UPDATE`, and `RETURNING` subqueries.
pub fn colocated_insert(
    insert: &ast::InsertStmt,
    ctes: &HashSet<String>,
    schema: &Schema,
    key: &str,
) -> Option<usize> {
    let key = &KeyColumn::of(schema, key);
    let target = insert.relation.as_ref()?;
    let groups = table(target, ctes, schema)?;
    let [tables] = groups.as_slice() else {
        return None;
    };
    let values = match node(&insert.select_stmt) {
        Some(Statement::SelectStmt(select))
            if !select.values_lists.is_empty()
                && select.from_clause.is_empty()
                && select.target_list.is_empty() =>
        {
            Some(select.values_lists.as_slice())
        }
        _ => None,
    };
    let outer_key = values.and_then(|rows| insert_key(&insert.cols, rows, key));
    let mut nested = 0;
    if let Some(rows) = values {
        for row in rows {
            if let Some(Statement::List(items)) = &row.node {
                for item in &items.items {
                    nested += sublinks(
                        item.node.as_ref(),
                        &[],
                        false,
                        false,
                        outer_key.as_ref(),
                        ctes,
                        schema,
                        key,
                    );
                }
            }
        }
    }
    let mut conflict_outer = tables.clone();
    conflict_outer.push("excluded");
    if let Some(conflict) = &insert.on_conflict_clause {
        nested += sublinks(
            node(&conflict.where_clause),
            &conflict_outer,
            false,
            false,
            outer_key.as_ref(),
            ctes,
            schema,
            key,
        );
        for item in &conflict.target_list {
            nested += sublinks(
                item.node.as_ref(),
                &conflict_outer,
                false,
                false,
                outer_key.as_ref(),
                ctes,
                schema,
                key,
            );
        }
    }
    for item in &insert.returning_list {
        nested += sublinks(
            item.node.as_ref(),
            tables,
            true,
            false,
            outer_key.as_ref(),
            ctes,
            schema,
            key,
        );
    }
    Some(tables.len() + nested)
}

/// The single literal or `$param` value for `key` if every row in `rows`
/// inserts that exact same value for the column named `key`.
fn insert_key(cols: &[ast::Node], rows: &[ast::Node], key: &KeyColumn) -> Option<KeyValue> {
    let col = cols.iter().position(
        |c| matches!(&c.node, Some(Statement::ResTarget(t)) if t.name.to_lowercase() == **key),
    )?;
    let mut found: Option<KeyValue> = None;
    for row in rows {
        let Some(Statement::List(items)) = &row.node else {
            return None;
        };
        let value = key_value(items.items.get(col).and_then(|n| n.node.as_ref()), key.of)?;
        if found.as_ref().is_some_and(|prev| prev != &value) {
            return None;
        }
        found = Some(value);
    }
    found
}

#[allow(clippy::too_many_arguments)]
fn colocated_with(
    target: Option<&ast::RangeVar>,
    from: &[ast::Node],
    condition: Option<&Statement>,
    extra: &[&[ast::Node]],
    ctes: &HashSet<String>,
    schema: &Schema,
    key: &KeyColumn,
    allow_keyed_sublinks: bool,
) -> Option<(usize, Option<KeyValue>)> {
    let mut groups = Groups::new();
    if let Some(target) = target {
        groups.extend(table(target, ctes, schema)?);
    }
    for item in from {
        groups.extend(joined(item, ctes, schema, key)?);
    }
    // The condition keeps the rows of them all that match it.
    let mut equal = Equal::new();
    equalities(condition, key, &mut equal);
    match merged(groups, &equal).as_slice() {
        [tables] => {
            let outer_plain =
                plain_from_names(from).map(|names| names.len() + usize::from(target.is_some()));
            let outer_all_sharded = outer_plain == Some(tables.len());
            let outer_key = key_filter(condition, tables, outer_all_sharded, key);
            let sublink_key = allow_keyed_sublinks.then_some(outer_key.as_ref()).flatten();
            let mut nested = sublinks(
                condition,
                tables,
                outer_all_sharded,
                false,
                sublink_key,
                ctes,
                schema,
                key,
            );
            for list in extra {
                for item in *list {
                    nested += sublinks(
                        item.node.as_ref(),
                        tables,
                        outer_all_sharded,
                        false,
                        sublink_key,
                        ctes,
                        schema,
                        key,
                    );
                }
            }
            Some((tables.len() + nested, outer_key))
        }
        _ => None,
    }
}

/// A table by the name the statement calls it, if it's sharded.
fn table<'a>(
    table: &'a ast::RangeVar,
    ctes: &HashSet<String>,
    schema: &Schema,
) -> Option<Groups<'a>> {
    let name = match &table.alias {
        // `orders o (a, b)` renames the columns: `o.a` may be the key.
        Some(alias) if !alias.colnames.is_empty() => return None,
        Some(alias) => &alias.aliasname,
        None => &table.relname,
    };
    if table.schemaname.is_empty() && ctes.contains(&table.relname.to_lowercase()) {
        return Some(vec![]);
    }
    let sharded = schema.is_sharded(&table.schemaname, &table.relname)?;
    Some(Vec::from_iter(sharded.then(|| vec![name.as_str()])))
}

/// The sharded tables of an item of a FROM, in groups. `None` if the
/// item's rows on a shard aren't that shard's share of its rows on all of
/// them, whatever is done with them next.
fn joined<'a>(
    item: &'a ast::Node,
    ctes: &HashSet<String>,
    schema: &Schema,
    key: &KeyColumn,
) -> Option<Groups<'a>> {
    use ast::JoinType::{JoinFull, JoinInner, JoinLeft, JoinRight};

    match item.node.as_ref()? {
        Statement::RangeVar(named) => table(named, ctes, schema),
        // `(a JOIN b) AS j` hides the names of its tables, and NATURAL the
        // columns it joins on, so neither is looked into.
        Statement::JoinExpr(join) if join.alias.is_none() && !join.is_natural => {
            let left = joined(join.larg.as_deref()?, ctes, schema, key)?;
            let right = joined(join.rarg.as_deref()?, ctes, schema, key)?;

            let mut equal = Equal::new();
            equalities(node(&join.quals), key, &mut equal);
            // USING (key) is `left.key = right.key`. Postgres refuses it if
            // two tables of a side have the column, unless a USING merged
            // them into one column, so each sharded table of a side is
            // paired with each of the other.
            if join.using_clause.iter().any(|column| is_key(column, key)) {
                let pairs = left.iter().flatten().flat_map(|left| {
                    let right = right.iter().flatten();
                    right.map(move |right| (*left, *right))
                });
                equal.extend(pairs);
            }

            match join.jointype() {
                // It keeps the rows its condition matches, as a WHERE does.
                JoinInner => Some(merged(left.into_iter().chain(right).collect(), &equal)),
                JoinLeft => outer(left, right, &equal),
                JoinRight => outer(right, left, &equal),
                // Both sides are kept, and both filled with NULLs: it is
                // co-located only with one group on each side, joined on the
                // key (`outer`), or no sharded table on either.
                JoinFull => match (left.len(), right.len()) {
                    (0, 0) => Some(vec![]),
                    (1, 1) => outer(left, right, &equal),
                    _ => None,
                },
                _ => None,
            }
        }
        // A subquery or a function has no sharded table here. If it reads
        // one, the caller finds fewer here than the statement names, and
        // the statement isn't co-located.
        _ => Some(vec![]),
    }
}

/// The groups of an outer join that keeps every row of `kept`, and fills
/// the other side with NULLs where nothing matches.
///
/// Its condition doesn't filter the rows of `kept`, so it merges none of
/// their groups. Each group of `filled` has to be joined on the key with
/// one of `kept`, which it joins: else a shard would fill in NULLs for rows
/// that match on another shard, or, if `kept` has no sharded table, every
/// shard would for the same rows of a table they all hold.
fn outer<'a>(mut kept: Groups<'a>, filled: Groups<'a>, equal: &Equal) -> Option<Groups<'a>> {
    for group in merged(filled, equal) {
        let joins = |kept: &Vec<&str>| {
            let pairs = |(a, b): &(&str, &str)| {
                group.contains(a) && kept.contains(b) || group.contains(b) && kept.contains(a)
            };
            equal.iter().any(pairs)
        };
        let to = kept.iter().position(joins)?;
        kept[to].extend(group);
    }
    Some(kept)
}

/// The groups, with any two that an equality of keys joins made one.
fn merged<'a>(mut groups: Groups<'a>, equal: &Equal) -> Groups<'a> {
    for (a, b) in equal {
        let of = |name: &str| groups.iter().position(|group| group.contains(&name));
        if let (Some(a), Some(b)) = (of(a), of(b)) {
            if a != b {
                let group = groups.remove(a.max(b));
                groups[a.min(b)].extend(group);
            }
        }
    }
    groups
}

/// The tables of each `a.key = b.key` in a condition, through its ANDs.
fn equalities<'a>(condition: Option<&'a Statement>, key: &KeyColumn, equal: &mut Equal<'a>) {
    equalities_with(condition, key, false, equal);
}

/// Like [`equalities`], optionally also accepting `IS NOT DISTINCT FROM`
/// (safe when the outer key is proven non-NULL by a `key = <val>` filter).
fn equalities_with<'a>(
    condition: Option<&'a Statement>,
    key: &KeyColumn,
    not_distinct: bool,
    equal: &mut Equal<'a>,
) {
    match condition {
        Some(Statement::BoolExpr(all)) if all.boolop() == ast::BoolExprType::AndExpr => {
            for condition in &all.args {
                equalities_with(condition.node.as_ref(), key, not_distinct, equal);
            }
        }
        Some(Statement::AExpr(equals))
            if (equals.kind() == ast::AExprKind::AexprOp
                && matches!(equals.name.as_slice(), [name] if is_string(name, "=")))
                || (not_distinct && equals.kind() == ast::AExprKind::AexprNotDistinct) =>
        {
            let tables = (
                table_of(node(&equals.lexpr), key),
                table_of(node(&equals.rexpr), key),
            );
            if let (Some(a), Some(b)) = tables {
                equal.push((a, b));
            }
        }
        _ => (),
    }
}

/// Unwraps type casts around a key column reference that keep its values
/// apart: to a type of the key's, or to `text` or `varchar`, without a
/// length. `varchar(1)`, `bpchar` (which ignores trailing spaces) or, for a
/// text key, `int8` would make keys of several shards equal.
fn unwrap_key_cast(value: Option<&Statement>, of: KeyType) -> Option<&Statement> {
    let mut current = value?;
    while let Statement::TypeCast(cast) = current {
        let to = cast.type_name.as_ref()?;
        if !casts_to(to, of) && !casts_to(to, KeyType::Text) {
            return None;
        }
        current = node(&cast.arg)?;
    }
    Some(current)
}

/// The table of `table.key` (possibly with an injective cast), if `value` is that.
fn table_of<'a>(value: Option<&'a Statement>, key: &KeyColumn) -> Option<&'a str> {
    let Statement::ColumnRef(column) = unwrap_key_cast(value, key.of)? else {
        return None;
    };
    match column.fields.as_slice() {
        [ast::Node {
            node: Some(Statement::String(table)),
        }, column]
            if is_key(column, key) =>
        {
            Some(&table.sval)
        }
        _ => None,
    }
}

/// How many sharded tables appear inside co-located `IN`, `EXISTS`, `NOT EXISTS`
/// and correlated scalar subqueries of `expr`, where `outer` are the outer
/// query's co-located sharded table names. `NOT IN` and `NOT (... IN ...)`
/// are never pushed across shards because a NULL on another shard changes the
/// global result; when `outer_key` is `Some`, a subquery filtered on that exact
/// same literal or `$param` is also co-located.
#[allow(clippy::too_many_arguments)]
fn sublinks(
    expr: Option<&Statement>,
    outer: &[&str],
    outer_all_sharded: bool,
    negated: bool,
    outer_key: Option<&KeyValue>,
    ctes: &HashSet<String>,
    schema: &Schema,
    key: &KeyColumn,
) -> usize {
    let walk = |child: Option<&Statement>, neg: bool| {
        sublinks(
            child,
            outer,
            outer_all_sharded,
            neg,
            outer_key,
            ctes,
            schema,
            key,
        )
    };
    let walk_all = |items: &[ast::Node], neg: bool| -> usize {
        items.iter().map(|arg| walk(arg.node.as_ref(), neg)).sum()
    };
    match expr {
        Some(Statement::BoolExpr(expr)) => {
            let neg = negated || expr.boolop() == ast::BoolExprType::NotExpr;
            walk_all(&expr.args, neg)
        }
        Some(Statement::SubLink(link)) => sublink(
            link,
            outer,
            outer_all_sharded,
            negated,
            outer_key,
            ctes,
            schema,
            key,
        )
        .unwrap_or(0),
        Some(Statement::ResTarget(res)) => walk(node(&res.val), negated),
        Some(Statement::TypeCast(cast)) => walk(node(&cast.arg), negated),
        Some(Statement::AExpr(expr)) => {
            walk(node(&expr.lexpr), negated) + walk(node(&expr.rexpr), negated)
        }
        Some(Statement::FuncCall(call)) => {
            walk_all(&call.args, negated) + walk(node(&call.agg_filter), negated)
        }
        Some(Statement::CoalesceExpr(expr)) => walk_all(&expr.args, negated),
        Some(Statement::CaseExpr(expr)) => {
            walk(node(&expr.arg), negated)
                + walk_all(&expr.args, negated)
                + walk(node(&expr.defresult), negated)
        }
        Some(Statement::CaseWhen(when)) => {
            walk(node(&when.expr), negated) + walk(node(&when.result), negated)
        }
        Some(Statement::NullTest(test)) => walk(node(&test.arg), negated),
        Some(Statement::BooleanTest(test)) => walk(node(&test.arg), negated),
        Some(Statement::ArrayExpr(arr)) => walk_all(&arr.elements, negated),
        Some(Statement::RowExpr(row)) => walk_all(&row.args, negated),
        _ => 0,
    }
}

/// How many sharded tables a single `SubLink` holds, if it is co-located with
/// `outer`: every row it reads for an outer row lives on that outer row's shard.
#[allow(clippy::too_many_arguments)]
fn sublink(
    link: &ast::SubLink,
    outer: &[&str],
    outer_all_sharded: bool,
    negated: bool,
    outer_key: Option<&KeyValue>,
    ctes: &HashSet<String>,
    schema: &Schema,
    key: &KeyColumn,
) -> Option<usize> {
    use ast::SubLinkType::{AnySublink, ExistsSublink, ExprSublink};

    let Statement::SelectStmt(select) = node(&link.subselect)? else {
        return None;
    };
    if select.op() != ast::SetOperation::SetopNone || select.with_clause.is_some() {
        return None;
    }

    // Inner FROM must be only plain tables / unaliased joins of plain tables
    // (no VALUES, set-returning functions, subqueries, or renamed columns).
    let inner_names = plain_from_names(&select.from_clause)?;
    let mut groups = Groups::new();
    for item in &select.from_clause {
        groups.extend(joined(item, ctes, schema, key)?);
    }
    let inner_sharded: usize = groups.iter().map(Vec::len).sum();
    if inner_sharded == 0 {
        return None;
    }
    let where_node = node(&select.where_clause);

    let correlate = || {
        let outer_visible: Vec<&str> = outer
            .iter()
            .copied()
            .filter(|name| !inner_names.contains(name))
            .collect();
        if outer_visible.is_empty() {
            return None;
        }
        let mut equal = Equal::new();
        equalities_with(where_node, key, outer_key.is_some(), &mut equal);
        let mut all_groups = Vec::with_capacity(groups.len() + 1);
        all_groups.push(outer_visible);
        all_groups.extend(groups.clone());
        match merged(all_groups, &equal).as_slice() {
            [all] => {
                let nested = sublinks(where_node, all, false, false, outer_key, ctes, schema, key);
                Some(inner_sharded + nested)
            }
            _ => None,
        }
    };

    let correlated = match link.sub_link_type() {
        ExistsSublink | ExprSublink => correlate(),
        AnySublink if !negated => {
            let is_eq = link.oper_name.is_empty()
                || matches!(link.oper_name.as_slice(), [op] if is_string(op, "="));
            let uncorrelated = if !is_eq
                || !is_key_of(node(&link.testexpr), outer, outer_all_sharded, key)
                || select.limit_count.is_some()
                || select.limit_offset.is_some()
                || !select.window_clause.is_empty()
            {
                None
            } else {
                let mut equal = Equal::new();
                equalities(where_node, key, &mut equal);
                let inner = merged(groups.clone(), &equal);
                match (inner.as_slice(), select.target_list.as_slice()) {
                    (
                        [inner_tables],
                        [ast::Node {
                            node: Some(Statement::ResTarget(target)),
                        }],
                    ) => {
                        let inner_all_sharded = inner_names.len() == inner_tables.len();
                        if is_key_of(node(&target.val), inner_tables, inner_all_sharded, key) {
                            let nested = sublinks(
                                where_node,
                                inner_tables,
                                inner_all_sharded,
                                false,
                                outer_key,
                                ctes,
                                schema,
                                key,
                            );
                            Some(inner_tables.len() + nested)
                        } else {
                            None
                        }
                    }
                    _ => None,
                }
            };
            uncorrelated.or_else(correlate)
        }
        AnySublink if outer_key.is_some() => correlate(),
        _ => None,
    };
    if correlated.is_some() {
        return correlated;
    }

    // In a statement filtered on a sharding key literal or `$param`, an inner
    // SELECT filtered on that exact same literal or `$param` reads only that
    // shard's rows.
    if let Some(expected) = outer_key {
        let mut equal = Equal::new();
        equalities(where_node, key, &mut equal);
        let inner = merged(groups, &equal);
        if let [inner_tables] = inner.as_slice() {
            let inner_all_sharded = inner_names.len() == inner_tables.len();
            if has_matching_key(where_node, inner_tables, inner_all_sharded, key, expected) {
                let nested = sublinks(
                    where_node,
                    inner_tables,
                    inner_all_sharded,
                    false,
                    Some(expected),
                    ctes,
                    schema,
                    key,
                );
                return Some(inner_tables.len() + nested);
            }
        }
    }
    None
}

/// The literal or `$param` value of a top-level AND-conjunct `key = <val>`
/// for one of `tables`.
fn key_filter(
    condition: Option<&Statement>,
    tables: &[&str],
    all_sharded: bool,
    key: &KeyColumn,
) -> Option<KeyValue> {
    match condition {
        Some(Statement::BoolExpr(all)) if all.boolop() == ast::BoolExprType::AndExpr => all
            .args
            .iter()
            .find_map(|arg| key_filter(arg.node.as_ref(), tables, all_sharded, key)),
        Some(Statement::AExpr(eq))
            if eq.kind() == ast::AExprKind::AexprOp
                && matches!(eq.name.as_slice(), [name] if is_string(name, "=")) =>
        {
            let left = node(&eq.lexpr);
            let right = node(&eq.rexpr);
            if is_key_of(left, tables, all_sharded, key) {
                key_value(right, key.of)
            } else if is_key_of(right, tables, all_sharded, key) {
                key_value(left, key.of)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Whether `condition` has a top-level AND-conjunct `key = expected` for one of `tables`.
fn has_matching_key(
    condition: Option<&Statement>,
    tables: &[&str],
    all_sharded: bool,
    key: &KeyColumn,
    expected: &KeyValue,
) -> bool {
    match condition {
        Some(Statement::BoolExpr(all)) if all.boolop() == ast::BoolExprType::AndExpr => all
            .args
            .iter()
            .any(|arg| has_matching_key(arg.node.as_ref(), tables, all_sharded, key, expected)),
        Some(Statement::AExpr(eq))
            if eq.kind() == ast::AExprKind::AexprOp
                && matches!(eq.name.as_slice(), [name] if is_string(name, "=")) =>
        {
            let left = node(&eq.lexpr);
            let right = node(&eq.rexpr);
            (is_key_of(left, tables, all_sharded, key)
                && key_value(right, key.of).as_ref() == Some(expected))
                || (is_key_of(right, tables, all_sharded, key)
                    && key_value(left, key.of).as_ref() == Some(expected))
        }
        _ => false,
    }
}

/// The literal or `$param` value of `value`, also through a cast that keeps
/// a value of the key's type as it is (`casts_to`, as the router reads
/// keys). Not through another, such as `'ab'::varchar(1)`, of which
/// Postgres compares `'a'`.
fn key_value(value: Option<&Statement>, of: KeyType) -> Option<KeyValue> {
    use ast::a_const::Val;

    match value {
        Some(Statement::AConst(constant)) => match constant.val.as_ref()? {
            Val::Ival(number) => Some(KeyValue::Literal(number.ival.to_string())),
            Val::Fval(number) => Some(KeyValue::Literal(number.fval.clone())),
            Val::Sval(string) => Some(KeyValue::Literal(string.sval.clone())),
            _ => None,
        },
        Some(Statement::ParamRef(p)) if p.number > 0 => Some(KeyValue::Param(p.number)),
        // Not of a number with a fraction, which an integer cast rounds:
        // such a number isn't read.
        Some(Statement::TypeCast(cast)) if casts_to(cast.type_name.as_ref()?, of) => {
            match node(&cast.arg) {
                value @ Some(Statement::ParamRef(_)) => key_value(value, of),
                // Postgres parses a whole number too big for 32 bits as an
                // Fval.
                Some(Statement::AConst(ast::AConst {
                    val: Some(Val::Fval(number)),
                    ..
                })) => {
                    let number: i64 = number.fval.parse().ok()?;
                    Some(KeyValue::Literal(number.to_string()))
                }
                value @ Some(Statement::AConst(_)) => key_value(value, of),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Whether `value` is the sharding key of one of `tables` (either `table.key`
/// or, when every table in scope is a plain sharded table, a bare `key`).
fn is_key_of(
    value: Option<&Statement>,
    tables: &[&str],
    all_sharded: bool,
    key: &KeyColumn,
) -> bool {
    let Some(Statement::ColumnRef(column)) = unwrap_key_cast(value, key.of) else {
        return false;
    };
    match column.fields.as_slice() {
        [col] => all_sharded && is_key(col, key),
        [ast::Node {
            node: Some(Statement::String(table)),
        }, col] => is_key(col, key) && tables.contains(&table.sval.as_str()),
        _ => false,
    }
}

/// Every table name (or alias) in `from`, if `from` contains only plain tables
/// and unaliased non-NATURAL joins of plain tables; `None` otherwise.
fn plain_from_names(from: &[ast::Node]) -> Option<Vec<&str>> {
    let mut names = vec![];
    for item in from {
        match item.node.as_ref()? {
            Statement::RangeVar(table)
                if table.alias.as_ref().is_none_or(|a| a.colnames.is_empty()) =>
            {
                let name = match &table.alias {
                    Some(alias) => alias.aliasname.as_str(),
                    None => table.relname.as_str(),
                };
                names.push(name);
            }
            Statement::JoinExpr(join) if join.alias.is_none() && !join.is_natural => {
                names.extend(plain_from_names(std::slice::from_ref(
                    join.larg.as_deref()?,
                ))?);
                names.extend(plain_from_names(std::slice::from_ref(
                    join.rarg.as_deref()?,
                ))?);
            }
            _ => return None,
        }
    }
    Some(names)
}

/// Whether a name is the sharding key's column.
fn is_key(name: &ast::Node, key: &str) -> bool {
    matches!(&name.node, Some(Statement::String(name)) if name.sval.to_lowercase() == key)
}

/// Whether a node is this string.
fn is_string(name: &ast::Node, string: &str) -> bool {
    matches!(&name.node, Some(Statement::String(name)) if name.sval == string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql;

    /// How many sharded tables a SELECT joins, co-located: `a`, `b` and `c`
    /// are sharded on `key`, and `r` and `s` aren't sharded.
    fn colocated_in(sql: &str) -> Option<usize> {
        let tables = ["a", "b", "c"].map(|table| (format!("public.{table}"), true));
        let others = ["r", "s"].map(|table| (format!("public.{table}"), false));
        let schema = Schema {
            sharded: tables.into_iter().chain(others).collect(),
            ..Default::default()
        };
        let (target, from, condition) = match &sql::parse(sql).unwrap()[0] {
            Statement::SelectStmt(select) => (
                None,
                select.from_clause.clone(),
                select.where_clause.clone(),
            ),
            Statement::UpdateStmt(update) => (
                update.relation.clone(),
                update.from_clause.clone(),
                update.where_clause.clone(),
            ),
            _ => panic!("{sql}"),
        };
        colocated(target.as_ref(), &from, node(&condition), &schema, "key")
    }

    #[test]
    fn tables_joined_on_the_key_are_colocated() {
        for (sql, tables) in [
            ("SELECT * FROM a", 1),
            ("SELECT * FROM a JOIN b ON a.key = b.key", 2),
            ("SELECT * FROM a JOIN b ON b.key = a.key AND a.x > b.x", 2),
            ("SELECT * FROM a JOIN b USING (key)", 2),
            ("SELECT * FROM a JOIN b USING (x, key)", 2),
            ("SELECT * FROM a x JOIN a y ON x.key = y.key", 2),
            ("SELECT * FROM a x JOIN b y ON x.\"KEY\" = y.key", 2),
            // An inner join's condition is as good in the WHERE.
            ("SELECT * FROM a, b WHERE a.key = b.key", 2),
            ("SELECT * FROM a, b WHERE a.x = 1 AND a.key = b.key", 2),
            ("SELECT * FROM a CROSS JOIN b WHERE a.key = b.key", 2),
            ("SELECT * FROM a JOIN b ON a.x = b.x WHERE a.key = b.key", 2),
            // Equal keys go on: a's is b's, and b's is c's.
            (
                "SELECT * FROM a JOIN b ON a.key = b.key JOIN c ON b.key = c.key",
                3,
            ),
            (
                "SELECT * FROM a, b, c WHERE a.key = b.key AND c.key = a.key",
                3,
            ),
            ("SELECT * FROM a JOIN b USING (key) JOIN c USING (key)", 3),
            (
                "SELECT * FROM a JOIN b ON true JOIN c ON a.key = c.key AND b.key = c.key",
                3,
            ),
            // An outer join's condition says where the other side's rows are.
            ("SELECT * FROM a LEFT JOIN b ON a.key = b.key", 2),
            ("SELECT * FROM a RIGHT JOIN b ON a.key = b.key", 2),
            ("SELECT * FROM a FULL JOIN b ON a.key = b.key", 2),
            ("SELECT * FROM a LEFT JOIN b USING (key)", 2),
            (
                "SELECT * FROM a LEFT JOIN (b JOIN c ON b.key = c.key) ON a.key = b.key",
                3,
            ),
            (
                "SELECT * FROM a LEFT JOIN (b CROSS JOIN c) ON a.key = b.key AND b.key = c.key",
                3,
            ),
            (
                "SELECT * FROM a LEFT JOIN b ON a.key = b.key JOIN c ON b.key = c.key",
                3,
            ),
            (
                "SELECT * FROM a CROSS JOIN b LEFT JOIN c ON c.key = a.key WHERE a.key = b.key",
                3,
            ),
        ] {
            assert_eq!(colocated_in(sql), Some(tables), "{sql}");
        }
    }

    #[test]
    fn a_table_every_shard_has_joins_any_other() {
        for (sql, tables) in [
            ("SELECT * FROM a, r", 1),
            ("SELECT * FROM a JOIN r ON a.x = r.x", 1),
            ("SELECT * FROM r JOIN a ON a.x = r.x JOIN s ON s.y = r.y", 1),
            ("SELECT * FROM a LEFT JOIN r ON a.x = r.x", 1),
            ("SELECT * FROM r RIGHT JOIN a ON a.x = r.x", 1),
            ("SELECT * FROM a JOIN (SELECT * FROM r) x ON a.x = x.x", 1),
            ("SELECT * FROM a, generate_series(1, 3)", 1),
            (
                "SELECT * FROM a JOIN b USING (key) LEFT JOIN r ON r.x = a.x",
                2,
            ),
            (
                "SELECT * FROM a LEFT JOIN (b JOIN r ON true) ON a.key = b.key",
                2,
            ),
        ] {
            assert_eq!(colocated_in(sql), Some(tables), "{sql}");
        }
    }

    #[test]
    fn rows_that_may_be_on_two_shards_are_not_colocated() {
        for sql in [
            "SELECT * FROM a, b",
            "SELECT * FROM a JOIN b ON a.x = b.x",
            "SELECT * FROM a JOIN b ON a.key = b.x",
            "SELECT * FROM a JOIN b ON a.key < b.key",
            "SELECT * FROM a JOIN b ON a.key = b.key OR a.x = b.x",
            "SELECT * FROM a JOIN b ON NOT (a.key = b.key)",
            "SELECT * FROM a JOIN b ON a.key = b.key + 1",
            "SELECT * FROM a JOIN b ON key = key",
            "SELECT * FROM a JOIN b USING (x)",
            "SELECT * FROM a NATURAL JOIN b",
            "SELECT * FROM a JOIN b ON a.key = b.key, c",
            "SELECT * FROM a, b, c WHERE a.key = b.key",
            "SELECT * FROM a x JOIN b y ON a.key = b.key",
            "SELECT * FROM (a JOIN b ON a.key = b.key) AS j",
            "SELECT * FROM a AS x (key) JOIN b ON x.key = b.key",
            // An outer join keeps the rows that its condition doesn't match.
            "SELECT * FROM a LEFT JOIN b ON a.x = b.x WHERE a.key = b.key",
            "SELECT * FROM a FULL JOIN b ON a.x = b.x",
            "SELECT * FROM a CROSS JOIN b LEFT JOIN c ON c.key = a.key AND c.key = b.key",
            "SELECT * FROM a CROSS JOIN b LEFT JOIN c ON c.key = a.key AND a.key = b.key",
            "SELECT * FROM a FULL JOIN (b CROSS JOIN c) ON b.key = c.key AND b.key = a.key",
            "SELECT * FROM a LEFT JOIN (b CROSS JOIN c) ON a.key = b.key",
            // Every shard would fill in for the same rows of `r`.
            "SELECT * FROM r LEFT JOIN a ON a.x = r.x",
            "SELECT * FROM a RIGHT JOIN r ON a.x = r.x",
            "SELECT * FROM a FULL JOIN r ON a.x = r.x",
            "SELECT * FROM r LEFT JOIN (a JOIN b USING (key)) ON a.x = r.x",
            // The sharded table isn't in the FROM, or no table is.
            "SELECT * FROM (SELECT * FROM a) x",
            "SELECT * FROM r",
            "SELECT 1",
        ] {
            assert_eq!(colocated_in(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_table_that_is_written_joins_as_one_of_the_from() {
        for (sql, tables) in [
            ("UPDATE a SET x = 1", Some(1)),
            ("UPDATE a SET x = r.x FROM r WHERE r.y = a.y", Some(1)),
            ("UPDATE a SET x = b.x FROM b WHERE b.key = a.key", Some(2)),
            ("UPDATE a t SET x = b.x FROM b WHERE b.key = t.key", Some(2)),
            (
                "UPDATE a SET x = c.x FROM b JOIN c USING (key) WHERE b.key = a.key",
                Some(3),
            ),
            ("UPDATE a SET x = b.x FROM b WHERE b.y = a.y", None),
            ("UPDATE a SET x = b.x FROM b", None),
            ("UPDATE a t SET x = b.x FROM b WHERE b.key = a.key", None),
            ("UPDATE r SET x = 1", None),
        ] {
            assert_eq!(colocated_in(sql), tables, "{sql}");
        }
    }

    #[test]
    fn sublinks_on_the_sharding_key_are_colocated() {
        for (sql, tables) in [
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.key = a.key)",
                2,
            ),
            (
                "SELECT * FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.key = a.key AND b.x > 0)",
                2,
            ),
            (
                "SELECT * FROM a WHERE a.x = 1 OR EXISTS (SELECT 1 FROM b WHERE b.key = a.key)",
                2,
            ),
            (
                "SELECT * FROM a WHERE key IN (SELECT key FROM b WHERE b.x > 0)",
                2,
            ),
            (
                "SELECT * FROM a WHERE a.key = ANY (SELECT b.key FROM b)",
                2,
            ),
            // Nested sublink on the key.
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.key = a.key AND b.key IN (SELECT c.key FROM c))",
                3,
            ),
            // Sublink joining two sharded tables on the key.
            (
                "SELECT * FROM a WHERE a.key IN (SELECT b.key FROM b JOIN c ON b.key = c.key)",
                3,
            ),
            // Reference table inside EXISTS.
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM r WHERE r.x = a.x)",
                1,
            ),
        ] {
            assert_eq!(colocated_in(sql), Some(tables), "{sql}");
        }

        // Sublinks NOT on the key (or NOT IN / shadowed / non-table FROM) don't count their sharded tables.
        for (sql, tables) in [
            ("SELECT * FROM a WHERE key NOT IN (SELECT key FROM b)", Some(1)),
            (
                "SELECT * FROM a WHERE NOT (a.key IN (SELECT b.key FROM b))",
                Some(1),
            ),
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b, (VALUES (1)) a(key) WHERE b.key = a.key)",
                Some(1),
            ),
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b, generate_series(1, 1) a(key) WHERE b.key = a.key)",
                Some(1),
            ),
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b, (SELECT 1 AS key) a WHERE b.key = a.key)",
                Some(1),
            ),
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM generate_series(1, 2) AS key WHERE key IN (SELECT key FROM b))",
                Some(1),
            ),
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.x = a.x)",
                Some(1),
            ),
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.key = a.key OR b.x = 1)",
                Some(1),
            ),
            (
                "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM a WHERE a.key = a.key)",
                Some(1),
            ),
            ("SELECT * FROM a WHERE x IN (SELECT x FROM b)", Some(1)),
            ("SELECT * FROM a WHERE key IN (SELECT x FROM b)", Some(1)),
            (
                "SELECT * FROM a WHERE key IN (SELECT key FROM b LIMIT 5)",
                Some(1),
            ),
            (
                "SELECT * FROM a WHERE key = (SELECT max(key) FROM b)",
                Some(1),
            ),
            (
                "SELECT * FROM r WHERE EXISTS (SELECT 1 FROM a WHERE a.x = r.x)",
                None,
            ),
        ] {
            assert_eq!(colocated_in(sql), tables, "{sql}");
        }
    }

    /// How many sharded tables a SELECT filtered on its key reads, co-located,
    /// with `a` and `b` sharded on `key`, a column of type `of`.
    fn colocated_keyed_in(sql: &str, of: i32) -> Option<usize> {
        let schema = Schema {
            sharded: [("public.a".into(), true), ("public.b".into(), true)].into(),
            types: [("public.a.key".into(), of), ("public.b.key".into(), of)].into(),
            ..Default::default()
        };
        let Statement::SelectStmt(select) = &sql::parse(sql).unwrap()[0] else {
            panic!("{sql}");
        };
        let (from, condition) = (&select.from_clause, node(&select.where_clause));
        let extra = [select.target_list.as_slice()];
        colocated_keyed(
            None,
            from,
            condition,
            &extra,
            &HashSet::new(),
            &schema,
            "key",
        )
        .map(|(tables, _)| tables)
    }

    #[test]
    fn a_subquery_on_a_key_a_cast_changes_is_not_colocated() {
        const BIGINT: i32 = 20;
        const TEXT: i32 = 25;
        let of_b = |condition: &str, outer: &str| {
            format!(
                "SELECT (SELECT count(*) FROM b WHERE {condition}) FROM a WHERE a.key = {outer}"
            )
        };
        for (of, condition, outer, tables) in [
            (BIGINT, "b.key = 1", "1", 2),
            (BIGINT, "b.key = 1::bigint", "1", 2),
            (BIGINT, "b.key::int = 1", "1", 2),
            (BIGINT, "b.key::text = '1'", "'1'", 2),
            (BIGINT, "b.key::text = a.key::text", "1", 2),
            (BIGINT, "b.key::varchar(1) = '1'", "'1'", 1),
            (BIGINT, "b.key::varchar(1) = a.key::text", "1", 1),
            (BIGINT, "b.key::numeric = 1", "1", 1),
            (BIGINT, "b.key = 1.7::bigint", "1.7", 1),
            (BIGINT, "b.key = '1'::text::bigint", "'1'", 1),
            (TEXT, "b.key = 'ab'::text", "'ab'", 2),
            (TEXT, "b.key::varchar = 'ab'", "'ab'", 2),
            (TEXT, "b.key = 'ab'::varchar(1)", "'ab'", 1),
            (TEXT, "b.key = 'ab '::bpchar", "'ab '", 1),
            (TEXT, "b.key::bpchar = 'ab'", "'ab'", 1),
            (TEXT, "b.key::int8 = 1", "'1'", 1),
            (TEXT, "b.key::int8 = a.key::int8", "'1'", 1),
        ] {
            let sql = of_b(condition, outer);
            assert_eq!(colocated_keyed_in(&sql, of), Some(tables), "{sql}");
        }
    }

    #[test]
    fn a_subquery_on_a_key_a_whole_number_cast_to_it_is_colocated() {
        let of_b = |value: &str| {
            format!(
                "SELECT (SELECT count(*) FROM b WHERE b.key = {value}) \
                 FROM a WHERE a.key = 5000000000"
            )
        };
        for (value, tables) in [
            ("5000000000::bigint", 2),
            ("5000000000::int8", 2),
            ("5000000000.5::bigint", 1),
            ("5e9::bigint", 1),
            ("99999999999999999999::bigint", 1),
            ("05000000000::bigint", 2),
        ] {
            let sql = of_b(value);
            assert_eq!(colocated_keyed_in(&sql, 20), Some(tables), "{sql}");
        }
        // Postgres compares a text key with the number as it writes it.
        let of_text = |value: &str, outer: &str| {
            format!(
                "SELECT (SELECT count(*) FROM b WHERE b.key = {value}) \
                 FROM a WHERE a.key = {outer}"
            )
        };
        for (value, outer, tables) in [
            ("5000000000::text", "'5000000000'", 2),
            ("05000000000::text", "'05000000000'", 1),
            ("05000000000::text", "'5000000000'", 2),
            ("(-05000000000)::text", "'-05000000000'", 1),
            ("(-05000000000)::text", "'-5000000000'", 2),
        ] {
            let sql = of_text(value, outer);
            assert_eq!(colocated_keyed_in(&sql, 25), Some(tables), "{sql}");
        }
    }
}
