//! Whether the sharded tables a SELECT joins are co-located: every row of
//! the join is made of rows that one shard holds, so the shards' joins add
//! up to the whole.
//!
//! Rows of two sharded tables are on one shard when their sharding keys are
//! equal, as every table is sharded on the same column. A table that isn't
//! sharded is whole on every shard.

use crate::query_router::node;
use crate::schema::Schema;
use crate::sql::{ast, Statement};

/// Sharded tables, by the name the statement calls each. The rows of a
/// group's tables are on one shard wherever the join puts them together.
type Groups<'a> = Vec<Vec<&'a str>>;

/// The names of two tables whose sharding keys a condition says are equal:
/// `a` and `b` of `a.key = b.key`.
type Equal<'a> = Vec<(&'a str, &'a str)>;

/// How many sharded tables a statement joins, if they are co-located: the
/// `target` it writes, if it writes one, and the tables of its `from`,
/// which `condition` filters the rows of. `key` is the sharding key's
/// column, in lowercase.
pub fn colocated(
    target: Option<&ast::RangeVar>,
    from: &[ast::Node],
    condition: Option<&Statement>,
    schema: &Schema,
    key: &str,
) -> Option<usize> {
    let mut groups = Groups::new();
    if let Some(target) = target {
        groups.extend(table(target, schema)?);
    }
    for item in from {
        groups.extend(joined(item, schema, key)?);
    }
    // The condition keeps the rows of them all that match it.
    let mut equal = Equal::new();
    equalities(condition, key, &mut equal);
    match merged(groups, &equal).as_slice() {
        [tables] => Some(tables.len()),
        _ => None,
    }
}

/// A table by the name the statement calls it, if it's sharded.
fn table<'a>(table: &'a ast::RangeVar, schema: &Schema) -> Option<Groups<'a>> {
    let name = match &table.alias {
        // `orders o (a, b)` renames the columns: `o.a` may be the key.
        Some(alias) if !alias.colnames.is_empty() => return None,
        Some(alias) => &alias.aliasname,
        None => &table.relname,
    };
    let sharded = schema.is_sharded(&table.schemaname, &table.relname)?;
    Some(Vec::from_iter(sharded.then(|| vec![name.as_str()])))
}

/// The sharded tables of an item of a FROM. `None` if its rows aren't each
/// shard's share of them, whatever is done with them next.
fn joined<'a>(item: &'a ast::Node, schema: &Schema, key: &str) -> Option<Groups<'a>> {
    use ast::JoinType::{JoinFull, JoinInner, JoinLeft, JoinRight};

    match item.node.as_ref()? {
        Statement::RangeVar(named) => table(named, schema),
        // `(a JOIN b) AS j` hides the names of its tables, and NATURAL the
        // columns it joins on.
        Statement::JoinExpr(join) if join.alias.is_none() && !join.is_natural => {
            let left = joined(join.larg.as_deref()?, schema, key)?;
            let right = joined(join.rarg.as_deref()?, schema, key)?;

            let mut equal = Equal::new();
            equalities(node(&join.quals), key, &mut equal);
            // USING (key) is `left.key = right.key`: no two tables of a
            // side can have the column, unless they were joined on it.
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
                // Both sides are kept, and both filled.
                JoinFull => match (left.len(), right.len()) {
                    (0, 0) => Some(vec![]),
                    (1, 1) => outer(left, right, &equal),
                    _ => None,
                },
                _ => None,
            }
        }
        // A subquery or a function. If it reads a sharded table, the caller
        // finds one fewer here than the statement names.
        _ => Some(vec![]),
    }
}

/// The groups of an outer join that keeps every row of `kept`, and fills
/// the other side with NULLs where nothing matches.
///
/// Its condition doesn't filter the rows of `kept`, so it joins none of
/// their groups. Each group of `filled` has to be joined on the key with
/// one of `kept`: else a shard would fill in for rows that match on
/// another shard, or every shard for the same rows of a table all have.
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

/// The groups, with those made one that an equality joins.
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
fn equalities<'a>(condition: Option<&'a Statement>, key: &str, equal: &mut Equal<'a>) {
    match condition {
        Some(Statement::BoolExpr(all)) if all.boolop() == ast::BoolExprType::AndExpr => {
            for condition in &all.args {
                equalities(condition.node.as_ref(), key, equal);
            }
        }
        Some(Statement::AExpr(equals))
            if equals.kind() == ast::AExprKind::AexprOp
                && matches!(equals.name.as_slice(), [name] if is_string(name, "=")) =>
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

/// The table of `table.key`, if `value` is that.
fn table_of<'a>(value: Option<&'a Statement>, key: &str) -> Option<&'a str> {
    let Statement::ColumnRef(column) = value? else {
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
}
