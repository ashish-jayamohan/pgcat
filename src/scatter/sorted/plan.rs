//! Plans shard queries for sorted, grouped, and deduplicated `SELECT` statements.
//!
//! `plan` handles queries whose rows or partial groups must be merged and combined
//! across shards. `plan_whole` handles queries grouped or deduplicated on the sharding
//! key where each shard already computes complete groups and pgcat only merges their order.

use super::super::gather::is_number;
use super::super::{aggregate, aggregated, calls, counts, plain, rows, Aggregate};
use super::expr::{
    self, cast_type_oid, column, expr_key, expr_to_sql, expr_type, named, output, quoted,
    sorts_by_value, stars, tables_of, target, unwrap_c_collate, Column,
};
use super::{is_direct_key_oid, is_text_oid, send, Condition, Key, Sorted, DYNAMIC_OID};
use crate::codec::{
    BOOL_OID, DATE_OID, FLOAT4_OID, INT2_OID, INT4_OID, INT8_OID, TIMESTAMPTZ_OID, TIMESTAMP_OID,
    UUID_OID,
};
use crate::query_router::node;
use crate::schema::Schema;
use crate::sql::{self, ast, Statement};

/// Builds a [`Sorted`] plan for a `SELECT` whose `FROM` tables are colocated per shard
/// (`joins::colocated`), or returns `None` if pgcat cannot merge the query's rows directly.
///
/// Supported queries sort by mergeable columns or expressions, optionally with `WHERE`,
/// `LIMIT`, `OFFSET`, `DISTINCT`, `DISTINCT ON`, `GROUP BY`, `HAVING`, and standard
/// aggregates (`count`, `sum`, `min`, `max`, `avg`, and single-column `count(DISTINCT x)`).
/// Without a `GROUP BY`, those aggregates form a single group over all rows.
pub fn plan(select: &ast::SelectStmt, schema: &Schema) -> Option<Sorted> {
    // Strip `HAVING`, `DISTINCT`, and `DISTINCT ON` before calling `plain`: pgcat applies
    // `HAVING` to completed groups, runs plain `DISTINCT` by having each shard group on all
    // output columns and deduplicating across shards, and runs `DISTINCT ON` by deduplicating
    // per shard and keeping the winning row per key. Reject `WITH TIES` because it can return
    // more rows than the `LIMIT`, so a `LIMIT` sent to a shard would cut off tied rows.
    let having = node(&select.having_clause);
    let distinct = select.distinct_clause.len() == 1 && select.distinct_clause[0].node.is_none();
    let distinct_on_exprs: Option<Vec<&Statement>> = (!select.distinct_clause.is_empty()
        && select.distinct_clause.iter().all(|n| n.node.is_some()))
    .then(|| {
        select
            .distinct_clause
            .iter()
            .filter_map(|n| n.node.as_ref())
            .collect()
    });
    let unfiltered = ast::SelectStmt {
        having_clause: None,
        distinct_clause: if distinct || distinct_on_exprs.is_some() {
            vec![]
        } else {
            select.distinct_clause.clone()
        },
        ..select.clone()
    };
    if !plain(&unfiltered) || select.limit_option() == ast::LimitOption::WithTies {
        return None;
    }
    let (limit, offset) = counts(select)?;

    let mut tables = vec![];
    tables_of(&select.from_clause, schema, &mut tables)?;
    let column = |value| column(value, &tables, schema);
    let targets = &select.target_list;

    let mut by = vec![];
    for item in &select.sort_clause {
        by.push(parse_sort_by(item)?);
    }
    let named_by = by.iter().map(|(item, descending, nulls_first)| {
        Some((
            named(item, targets, &column, true)?,
            *descending,
            *nulls_first,
        ))
    });
    let named_by = named_by.collect::<Option<Vec<_>>>();
    let col_key = |col: Column| {
        let base = format!("{}.{}", quoted(col.table), quoted(col.name));
        let name = match col.cast {
            Some(cast) => format!("({base})::{cast}"),
            None => base,
        };
        (name, col.type_oid)
    };

    let grouped = select.group_clause.iter();
    let grouped = grouped.map(|item| named(item.node.as_ref()?, targets, &column, false));
    let grouped = grouped.collect::<Option<Vec<_>>>()?;
    // Hidden expressions appended right after the client's target list for post-group
    // `ORDER BY` (`then`) and `HAVING` evaluation.
    let mut extras: Vec<&Statement> = vec![];
    let mut then = vec![];
    let mut condition = None;
    let mut distinct_on = 0;
    let (mut sorted, groups) = if distinct {
        if !grouped.is_empty() || having.is_some() || targets.is_empty() {
            return None;
        }
        let mut target_keys = Vec::with_capacity(targets.len());
        for t in targets {
            let (_, val) = target(t)?;
            if stars(val) {
                return None;
            }
            let (_, sql, type_oid) = expr_key(val, targets, &tables, schema)?;
            target_keys.push((sql, type_oid));
        }
        let mut sorted = Vec::with_capacity(targets.len());
        let mut seen = vec![false; targets.len()];
        for (item, descending, nulls_first) in &by {
            let (_, by_sql, _) = expr_key(item, targets, &tables, schema)?;
            let idx = target_keys.iter().position(|(sql, _)| sql == &by_sql)?;
            if !seen[idx] {
                seen[idx] = true;
                let (ref sql, type_oid) = target_keys[idx];
                sorted.push((sql.clone(), type_oid, *descending, *nulls_first));
            }
        }
        for (idx, (sql, type_oid)) in target_keys.into_iter().enumerate() {
            if !seen[idx] {
                sorted.push((sql, type_oid, false, false));
            }
        }
        (sorted, Some(vec![None; targets.len()]))
    } else if let Some(on_exprs) = distinct_on_exprs {
        if !grouped.is_empty() || calls(targets) || having.is_some() || targets.is_empty() {
            return None;
        }
        for t in targets {
            let (_, val) = target(t)?;
            if stars(val) {
                return None;
            }
        }
        let mut on_keys = Vec::with_capacity(on_exprs.len());
        for on in on_exprs {
            let (_, sql, type_oid) = expr_key(on, targets, &tables, schema)?;
            if !on_keys.iter().any(|(s, _)| s == &sql) {
                on_keys.push((sql, type_oid));
            }
        }
        let mut sorted = Vec::with_capacity(on_keys.len().max(by.len()));
        let mut matched = vec![false; on_keys.len()];
        let prefix = on_keys.len().min(by.len());
        for (i, (item, descending, nulls_first)) in by.iter().enumerate() {
            let (_, by_sql, by_oid) = expr_key(item, targets, &tables, schema)?;
            if i < prefix {
                let idx = on_keys
                    .iter()
                    .enumerate()
                    .position(|(j, (s, _))| !matched[j] && s == &by_sql)?;
                matched[idx] = true;
                let (ref sql, type_oid) = on_keys[idx];
                sorted.push((sql.clone(), type_oid, *descending, *nulls_first));
            } else {
                sorted.push((by_sql, by_oid, *descending, *nulls_first));
            }
        }
        for (idx, (sql, type_oid)) in on_keys.into_iter().enumerate() {
            if !matched[idx] {
                sorted.push((sql, type_oid, false, false));
            }
        }
        distinct_on = matched.len();
        (sorted, Some(vec![None; targets.len()]))
    } else if grouped.is_empty() && !calls(targets) && having.is_none() {
        let mut sorted = Vec::with_capacity(by.len());
        for (item, descending, nulls_first) in &by {
            let (sql, type_oid) = match named(item, targets, &column, true) {
                Some(col) => col_key(col),
                None => {
                    let (_, sql, type_oid) = expr_key(item, targets, &tables, schema)?;
                    (sql, type_oid)
                }
            };
            sorted.push((sql, type_oid, *descending, *nulls_first));
        }
        (sorted, None)
    } else {
        // Order groups by all grouping columns so matching groups arrive adjacent
        // across shards. An injective `::text` cast of a grouped column preserves
        // group adjacency and distinctness.
        let same_group_key = |by: &Column, g: &Column| {
            by == g
                || (by.cast == Some("text")
                    && g.cast.is_none()
                    && g.table == by.table
                    && g.name == by.name
                    && matches!(
                        g.type_oid,
                        INT2_OID | INT4_OID | INT8_OID | BOOL_OID | UUID_OID | DATE_OID
                    ))
        };
        let group_key = |by: &Column| grouped.iter().any(|g| same_group_key(by, g));
        let mut sorted = match named_by {
            Some(sorted) if sorted.iter().all(|(by, ..)| group_key(by)) => sorted,
            _ => {
                for (item, descending, nulls_first) in by {
                    then.push((targets.len() + extras.len(), descending, nulls_first));
                    extras.push(output(item, targets)?);
                }
                vec![]
            }
        };
        let rest = grouped
            .iter()
            .filter(|g| sorted.iter().all(|(by, ..)| !same_group_key(by, g)));
        let rest: Vec<_> = rest.map(|column| (*column, false, false)).collect();
        sorted.extend(rest);

        if let Some(having) = having {
            condition = Some(Condition::of(having, targets.len(), &mut extras)?);
        }
        let sorted = sorted
            .into_iter()
            .map(|(col, desc, nf)| {
                let (sql, oid) = col_key(col);
                (sql, oid, desc, nf)
            })
            .collect();
        (sorted, Some(vec![]))
    };
    if sorted.is_empty() && groups.is_none() {
        return None;
    }

    let mut all = targets.clone();
    all.extend(extras.iter().map(|value| ast::Node {
        node: Some(Statement::ResTarget(Box::new(ast::ResTarget {
            val: Some(Box::new(ast::Node {
                node: Some((*value).clone()),
            })),
            ..Default::default()
        }))),
    }));
    let groups = match groups {
        Some(done) if distinct => Some(done),
        Some(_) => {
            let combined = all.iter().map(|target| combined(target, &column));
            Some(combined.collect::<Option<Vec<_>>>()?)
        }
        None => None,
    };
    // For `count(DISTINCT x)`, append `x` to each shard's `GROUP BY` and `ORDER BY`
    // so pgcat receives one row per `(group, x)` and counts each distinct `x` once.
    let distinct_counts: Vec<usize> = (0..all.len())
        .filter(|at| {
            target(&all[*at])
                .and_then(|(_, value)| counted(value))
                .is_some()
        })
        .collect();
    let mut counted_by = None;
    if let Some(first) = distinct_counts.first() {
        let of = |at: &usize| column(counted(target(&all[*at])?.1)?);
        let x = of(first)?;
        // Without a `GROUP BY`, shards would have to send every distinct `x`; leave that to DataFusion.
        if grouped.is_empty() || !distinct_counts.iter().all(|at| of(at) == Some(x)) {
            return None;
        }
        let (sql, type_oid) = col_key(x);
        // Collate text byte-by-byte so the grouping order matches pgcat's merge order.
        let by = if is_text_oid(type_oid) {
            format!("({sql}) COLLATE \"C\"")
        } else {
            sql.clone()
        };
        sorted.push((sql, type_oid, false, false));
        counted_by = Some(by);
    }
    // Returns whether an extra expression is a numeric aggregate or a group key matching `by`.
    let of = |at: usize, by: fn(i32) -> bool| {
        let value = extras[at - targets.len()];
        let key = column(value).is_some_and(|key| grouped.contains(&key) && by(key.type_oid));
        let number = match value {
            Statement::FuncCall(call) => {
                aggregated(call) == Some("count")
                    || counted(value).is_some()
                    || call.args.iter().all(|arg| {
                        let column = arg.node.as_ref().and_then(&column);
                        column.is_some_and(|column| is_number(column.type_oid))
                    })
            }
            _ => false,
        };
        key || number && groups.as_ref().is_some_and(|groups| groups[at].is_some())
    };
    // Returns whether an extra expression is a constant, parameter, or numeric cast of one.
    let given = |at: usize| {
        let value = match extras[at - targets.len()] {
            Statement::TypeCast(cast) => cast
                .type_name
                .as_ref()
                .and_then(cast_type_oid)
                .filter(|type_oid| is_number(*type_oid))
                .and(node(&cast.arg)),
            value => Some(value),
        };
        matches!(value, Some(Statement::AConst(_) | Statement::ParamRef(_)))
    };
    let sorts = then.iter().all(|(at, ..)| of(*at, sorts_by_value));
    let (mut compared, mut nulls) = (vec![], vec![]);
    if let Some(condition) = &condition {
        condition.values(&mut compared, &mut nulls);
    }
    // `IS [NOT] NULL` is allowed on any group key or combined aggregate.
    let nulls = nulls.iter().all(|at| {
        let value = extras[at - targets.len()];
        let key = column(value).is_some_and(|key| grouped.contains(&key));
        key || groups.as_ref().is_some_and(|groups| groups[*at].is_some())
    });
    let compares = compared.iter().all(|(a, b)| {
        let number = |at| of(at, is_number);
        (number(*a) || number(*b)) && (number(*a) || given(*a)) && (number(*b) || given(*b))
    });
    if !sorts || !compares || !nulls {
        return None;
    }
    let averages: Vec<usize> = (0..all.len())
        .filter(|at| average(&all[*at]).is_some())
        .collect();
    // Collect the input type OID for `min`/`max` targets so time and text aggregates
    // can be rewritten to send byte-orderable values.
    let picked: Vec<_> = match &groups {
        Some(_) if !distinct => all.iter().map(|target| picked(target, &column)).collect(),
        _ => vec![],
    };
    let times: Vec<(usize, &str)> = (picked.iter().enumerate())
        .filter_map(|(at, type_oid)| Some((at, time((*type_oid)?)?)))
        .collect();
    let texts: Vec<usize> = (picked.iter().enumerate())
        .filter(|(_, type_oid)| type_oid.is_some_and(is_text_oid))
        .map(|(at, _)| at)
        .collect();
    let groups = groups.map(|mut groups| {
        groups.extend(averages.iter().map(|_| Some(Aggregate::Count)));
        // Hidden hex-byte columns for time `min`/`max` are updated by `combine`, not folded directly.
        groups.extend(times.iter().map(|_| None));
        groups
    });
    // When post-group sorting or `HAVING` is present, shards must send all groups without a `LIMIT`.
    let whole = !then.is_empty() || condition.is_some();

    // Build the hidden target columns, `ORDER BY`, and `LIMIT`/`OFFSET` clauses for each shard.
    let (mut keys, mut shown, mut order, mut distinct_on_by) = (vec![], vec![], vec![], vec![]);
    for (at, send) in &times {
        let value = expr_to_sql(target(&all[*at])?.1)?;
        shown.push(format!(
            "pg_catalog.encode(pg_catalog.{send}({value}), 'hex')"
        ));
    }
    for (idx, (name, type_oid, descending, nulls_first)) in sorted.into_iter().enumerate() {
        // For plain `DISTINCT` or `count(DISTINCT x)`, the shown value of a text key is the
        // `COLLATE "C"` expression the shard sorts by, not the bare expression.
        let by_group = distinct || counted_by.is_some();
        let (by, value) = sort_key_sql(name, type_oid, by_group)?;
        if idx < distinct_on {
            distinct_on_by.push(by.clone());
        }
        order.push(order_by_sql(&by, descending, nulls_first));
        shown.push(value);
        keys.push(Key {
            type_oid,
            descending,
            nulls_first,
        });
    }
    let mut end = if distinct_on > 0 {
        format!(
            "SELECT DISTINCT ON ({}) {}",
            distinct_on_by.join(", "),
            shown.join(", ")
        )
    } else {
        format!("SELECT {}", shown.join(", "))
    };
    if distinct {
        let positions: Vec<String> = (1..=targets.len()).map(|i| i.to_string()).collect();
        end += &format!(" GROUP BY {}", positions.join(", "));
    }
    if !order.is_empty() {
        end += &format!(" ORDER BY {}", order.join(", "));
    }
    end += &ends(select, whole || !distinct_counts.is_empty())?;
    let Statement::SelectStmt(end) = sql::parse(&end).ok()?.pop()? else {
        return None;
    };

    let mut shard = unfiltered;
    shard.target_list = all.clone();
    let mut counts = vec![];
    for at in &averages {
        let real = averaged(&all[*at], &column) == Some(FLOAT4_OID);
        let (sum, count) = sum_and_count(&all[*at], real)?;
        shard.target_list[*at] = sum;
        counts.push(count);
    }
    for at in &texts {
        shard.target_list[*at] = collated(&all[*at])?;
    }
    shard.target_list.extend(counts);
    shard.target_list.extend(end.target_list);
    if distinct {
        shard.group_clause = end.group_clause;
    }
    if let Some(by) = counted_by {
        let grouping = sql::parse(&format!("SELECT 1 GROUP BY {by}")).ok()?.pop()?;
        let Statement::SelectStmt(grouping) = grouping else {
            return None;
        };
        shard.group_clause.extend(grouping.group_clause);
    }
    if distinct_on > 0 {
        shard.distinct_clause = end.distinct_clause;
    }
    shard.sort_clause = end.sort_clause;
    shard.limit_count = end.limit_count;
    shard.limit_option = end.limit_option;
    shard.limit_offset = end.limit_offset;
    Some(Sorted {
        statement: Statement::SelectStmt(Box::new(shard)),
        keys,
        groups,
        offset,
        limit,
        extras: extras.len(),
        times: (times.iter().zip(all.len() + averages.len()..))
            .map(|((at, _), sent)| (*at, sent))
            .collect(),
        texts,
        averages,
        then,
        having: condition,
        distinct_on,
        distinct_counts,
    })
}

/// Builds the shard `LIMIT` and `OFFSET` SQL suffix.
///
/// When `whole` is false, each shard receives `LIMIT (limit + offset)` so enough rows arrive
/// to cover skipped rows; when `whole` is true, shards receive no `LIMIT` because pgcat drops,
/// re-sorts, or completes groups after the shards run, so a shard cannot know which of its
/// rows count toward the `LIMIT`. Literal non-negative offsets are omitted on shards, while
/// parameterized or negative bounds emit `CASE` expressions (including
/// `OFFSET CASE WHEN $n >= 0 THEN 0 ELSE $n END`) so shards still report Postgres's negative
/// `LIMIT`/`OFFSET` errors without overflowing `bigint`.
fn ends(select: &ast::SelectStmt, whole: bool) -> Option<String> {
    use ast::a_const::Val;

    let (count, skipped) = (&select.limit_count, &select.limit_offset);
    if let (Some(limit), Some(offset)) = (rows(count, u64::MAX), rows(skipped, 0)) {
        let most = limit.saturating_add(offset).min(i64::MAX as u64);
        let stops = limit != u64::MAX && !whole;
        return Some(if stops {
            format!(" LIMIT {most}")
        } else {
            String::new()
        });
    }
    // Render a parameter or numeric constant as SQL, returning `None` for omitted or unsupported nodes.
    let said = |count: &Option<Box<ast::Node>>| match count.as_ref()?.node.as_ref()? {
        Statement::ParamRef(param) => Some(format!("${}::int8", param.number)),
        Statement::AConst(ast::AConst {
            val: Some(Val::Ival(number)),
            ..
        }) => Some(format!("({})", number.ival)),
        Statement::AConst(ast::AConst {
            val: Some(Val::Fval(number)),
            ..
        }) => Some(format!("({})", number.fval)),
        _ => None,
    };
    let mut end = String::new();
    let offset = said(skipped);
    match (said(count), &offset, whole) {
        (None, ..) => (),
        (Some(limit), None, false) => end += &format!(" LIMIT {limit}"),
        (Some(limit), _, true) => {
            end += &format!(" LIMIT CASE WHEN {limit} >= 0 THEN NULL ELSE {limit} END")
        }
        (Some(limit), Some(o), false) => {
            let most = format!("{limit} + least({o}, 9223372036854775807 - {limit})");
            end += &format!(" LIMIT CASE WHEN {limit} >= 0 THEN {most} ELSE {limit} END");
        }
    }
    if let Some(offset) = offset {
        end += &format!(" OFFSET CASE WHEN {offset} >= 0 THEN 0 ELSE {offset} END");
    }
    Some(end)
}

/// Parses one `ORDER BY` item into its expression, direction, and NULL order.
fn parse_sort_by(item: &ast::Node) -> Option<(&Statement, bool, bool)> {
    use ast::SortByDir::{SortbyAsc, SortbyDefault, SortbyDesc};
    use ast::SortByNulls::{SortbyNullsDefault, SortbyNullsFirst, SortbyNullsLast};

    let Statement::SortBy(by) = item.node.as_ref()? else {
        return None;
    };
    let descending = match by.sortby_dir() {
        SortbyDefault | SortbyAsc => false,
        SortbyDesc => true,
        // Reject custom `ORDER BY ... USING <op>` clauses.
        _ => return None,
    };
    let nulls_first = match by.sortby_nulls() {
        SortbyNullsFirst => true,
        SortbyNullsLast => false,
        // Postgres defaults to `NULLS LAST` for `ASC` and `NULLS FIRST` for `DESC`.
        SortbyNullsDefault => descending,
        _ => return None,
    };
    Some((node(&by.node)?, descending, nulls_first))
}

/// Builds the `(order_by_expr, select_expr)` SQL pair for a shard sort key.
fn sort_key_sql(expr_sql: String, type_oid: i32, collate_value: bool) -> Option<(String, String)> {
    if let Some(send_fn) = send(type_oid) {
        let bytes = format!("pg_catalog.encode(pg_catalog.{send_fn}({expr_sql}), 'hex')");
        return Some((expr_sql, bytes));
    }
    if type_oid == DYNAMIC_OID || is_direct_key_oid(type_oid) {
        return Some((expr_sql.clone(), expr_sql));
    }
    // Sort text byte-by-byte (`COLLATE "C"`) so shard order matches pgcat's merge order.
    if is_text_oid(type_oid) {
        let collated = format!("({expr_sql}) COLLATE \"C\"");
        let value = if collate_value {
            collated.clone()
        } else {
            expr_sql
        };
        return Some((collated, value));
    }
    None
}

fn order_by_sql(by: &str, descending: bool, nulls_first: bool) -> String {
    let direction = if descending { "DESC" } else { "ASC" };
    let nulls = if nulls_first { "FIRST" } else { "LAST" };
    format!("{by} {direction} NULLS {nulls}")
}

/// Builds a [`Sorted`] plan for a whole-pushed `SELECT` (grouped or distinct on the
/// sharding key), where each shard computes complete groups and pgcat only merges their order.
pub fn plan_whole(select: &ast::SelectStmt, schema: &Schema) -> Option<Sorted> {
    if select.limit_option() == ast::LimitOption::WithTies || select.sort_clause.is_empty() {
        return None;
    }
    let (limit, offset) = counts(select)?;

    let mut tables = vec![];
    tables_of(&select.from_clause, schema, &mut tables)?;
    let targets = &select.target_list;
    let is_plain_distinct = matches!(select.distinct_clause.as_slice(), [n] if n.node.is_none());

    let (mut keys, mut shown, mut order) = (vec![], vec![], vec![]);
    for item in &select.sort_clause {
        let (sort_node, descending, nulls_first) = parse_sort_by(item)?;

        let (expr, collated) = unwrap_c_collate(output(sort_node, targets)?)?;

        let type_oid = expr_type(expr, &tables, schema, true)?;
        if type_oid < 0 || (collated && !is_text_oid(type_oid)) {
            return None;
        }
        let expr_sql = expr_to_sql(expr)?;
        let (by_sql, shown_sql) = sort_key_sql(expr_sql, type_oid, is_plain_distinct)?;

        order.push(order_by_sql(&by_sql, descending, nulls_first));
        shown.push(shown_sql);
        keys.push(Key {
            type_oid,
            descending,
            nulls_first,
        });
    }

    let mut end = format!("SELECT {} ORDER BY {}", shown.join(", "), order.join(", "));
    end += &ends(select, false)?;
    let Statement::SelectStmt(end) = sql::parse(&end).ok()?.pop()? else {
        return None;
    };

    let mut shard = select.clone();
    shard.target_list.extend(end.target_list);
    shard.sort_clause = end.sort_clause;
    shard.limit_count = end.limit_count;
    shard.limit_option = end.limit_option;
    shard.limit_offset = end.limit_offset;
    Some(Sorted {
        statement: Statement::SelectStmt(Box::new(shard)),
        keys,
        groups: None,
        // Each shard holds whole groups, so it averages them itself.
        averages: Vec::new(),
        offset,
        limit,
        extras: 0,
        times: vec![],
        texts: vec![],
        then: Vec::new(),
        having: None,
        distinct_counts: vec![],
        distinct_on: 0,
    })
}

/// Determines how a `GROUP BY` output target combines across shards.
/// Returns `Some(Some(agg))` for a mergeable aggregate (treating `avg` as `sum` here),
/// `Some(None)` for a non-aggregate expression identical across shards, or `None` if unsupported.
fn combined<'a>(
    target: &'a ast::Node,
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
) -> Option<Option<Aggregate>> {
    let (_, value) = expr::target(target)?;
    // Each `(group, x)` shard row reports 1 for a non-NULL `x` or 0 for NULL/filtered; combine with `Max`.
    if counted(value).is_some() {
        return Some(Some(Aggregate::Max));
    }
    let averaged = average(target).is_some();
    let Some(aggregate) = aggregate(target).or(averaged.then_some(Aggregate::Sum)) else {
        // Expressions without function calls or stars depend only on the group key columns.
        let same = !calls(std::slice::from_ref(target)) && !stars(value);
        return same.then_some(None);
    };
    let Statement::FuncCall(call) = value else {
        return None;
    };
    let type_of = |value: &'a ast::Node| Some(column(value.node.as_ref()?)?.type_oid);
    match (aggregate, call.args.as_slice()) {
        (Aggregate::Count, _) => Some(Some(aggregate)),
        _ if picked(target, column).and_then(time).is_some() => Some(Some(aggregate)),
        (_, [value]) if aggregate.combines(type_of(value)?) => Some(Some(aggregate)),
        _ => None,
    }
}

/// Extracts the column argument of a single-column `count(DISTINCT x)` call
/// (with an optional `FILTER` clause), or returns `None` otherwise.
fn counted(value: &Statement) -> Option<&Statement> {
    let Statement::FuncCall(call) = value else {
        return None;
    };
    let plain = ast::FuncCall {
        agg_distinct: false,
        ..(**call).clone()
    };
    let [x] = &call.args[..] else {
        return None;
    };
    let x = x.node.as_ref()?;
    let column = matches!(x, Statement::ColumnRef(_));
    (call.agg_distinct && aggregated(&plain) == Some("count") && column).then_some(x)
}

/// Returns the input column's type OID if `target` is a single-argument `min` or `max` call.
fn picked<'a>(
    target: &'a ast::Node,
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
) -> Option<i32> {
    let (_, Statement::FuncCall(call)) = expr::target(target)? else {
        return None;
    };
    let (Some(Aggregate::Min | Aggregate::Max), [value]) = (aggregate(target), &call.args[..])
    else {
        return None;
    };
    Some(column(value.node.as_ref()?)?.type_oid)
}

/// Rewrites a text `min(x)` or `max(x)` target to `min((x) COLLATE "C")` so each shard
/// picks the extreme value in the same byte order that pgcat uses when merging.
fn collated(target: &ast::Node) -> Option<ast::Node> {
    let mut target = target.clone();
    let Statement::ResTarget(res) = target.node.as_mut()? else {
        return None;
    };
    let Statement::FuncCall(call) = res.val.as_mut()?.node.as_mut()? else {
        return None;
    };
    let arg = call.args.pop()?;
    let collate = ast::CollateClause {
        arg: Some(Box::new(arg)),
        collname: vec![ast::Node {
            node: Some(Statement::String(ast::String { sval: "C".into() })),
        }],
        location: -1,
    };
    call.args.push(ast::Node {
        node: Some(Statement::CollateClause(Box::new(collate))),
    });
    Some(target)
}

/// Returns the input column's type OID if `target` is a single-argument `avg` call.
fn averaged<'a>(
    target: &'a ast::Node,
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
) -> Option<i32> {
    let [value] = &average(target)?.args[..] else {
        return None;
    };
    Some(column(value.node.as_ref()?)?.type_oid)
}

/// Returns the `pg_catalog` binary-send function for date/time types (`date`, `timestamp`, `timestamptz`).
fn time(type_oid: i32) -> Option<&'static str> {
    send(type_oid).filter(|_| matches!(type_oid, DATE_OID | TIMESTAMP_OID | TIMESTAMPTZ_OID))
}

/// Returns the `FuncCall` if `target` is a plain `avg` aggregate call.
fn average(target: &ast::Node) -> Option<&ast::FuncCall> {
    let (_, Statement::FuncCall(call)) = expr::target(target)? else {
        return None;
    };
    (aggregated(call)? == "avg").then_some(call)
}

/// Rewrites an `avg(x)` target into `(sum(x) AS <name>, count(x))` for shard execution.
/// When `real` is true (`float4`), `x` is cast to `float8` to match Postgres's `avg(float4)` precision.
fn sum_and_count(target: &ast::Node, real: bool) -> Option<(ast::Node, ast::Node)> {
    let call = average(target)?;
    let mut sum = call.clone();
    if real {
        sum.args = vec![float8(sum.args.pop()?)];
    }
    let name = match expr::target(target)?.0 {
        "" => "avg",
        alias => alias,
    };
    let column = |function: &str, name: &str, call: &ast::FuncCall| {
        let part = |name: &str| ast::Node {
            node: Some(Statement::String(ast::String { sval: name.into() })),
        };
        let call = ast::FuncCall {
            funcname: vec![part("pg_catalog"), part(function)],
            ..call.clone()
        };
        ast::Node {
            node: Some(Statement::ResTarget(Box::new(ast::ResTarget {
                name: name.into(),
                val: Some(Box::new(ast::Node {
                    node: Some(Statement::FuncCall(Box::new(call))),
                })),
                ..Default::default()
            }))),
        }
    };
    Some((column("sum", name, &sum), column("count", "", call)))
}

/// Wraps an AST expression node in a `::float8` type cast.
fn float8(value: ast::Node) -> ast::Node {
    let part = |name: &str| ast::Node {
        node: Some(Statement::String(ast::String { sval: name.into() })),
    };
    let cast = ast::TypeCast {
        arg: Some(Box::new(value)),
        type_name: Some(ast::TypeName {
            names: vec![part("pg_catalog"), part("float8")],
            typemod: -1,
            location: -1,
            ..Default::default()
        }),
        location: -1,
    };
    ast::Node {
        node: Some(Statement::TypeCast(Box::new(cast))),
    }
}
