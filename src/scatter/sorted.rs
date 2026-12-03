//! A SELECT whose rows every shard sorts, or groups, for pgcat to merge.
//! The shards' replies are read together, and of each shard's rows pgcat
//! holds no more than it has read and not yet sent.
//!
//! `plan` says what each shard runs: the client's SELECT, with the columns
//! it sorts by once more at the end of every row, as values pgcat knows the
//! order of. A `Merge` puts the shards' rows in one order by them, and
//! makes one row of the rows of a group.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};

use super::gather::is_number;
use super::gather::quotient;
use super::{aggregate, aggregated, calls, counts, plain, rows, Aggregate, Count};
use crate::codec::{
    convert, BOOL_OID, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NUMERIC_OID, TEXT_OID,
    UUID_OID, VARCHAR_OID,
};
use crate::messages::{with_sqlstate, BindParams, DataRow, FieldDescription, RowDescription};
use crate::plugins::{LIMIT_EXCEEDED, OUT_OF_RANGE, PROTOCOL_VIOLATION, UNSUPPORTED};
use crate::query_router::node;
use crate::schema::Schema;
use crate::sql::{self, ast, Statement};

const DATE_OID: i32 = 1082;
const TIMESTAMP_OID: i32 = 1114;
const TIMESTAMPTZ_OID: i32 = 1184;

/// How the shards sort the rows of a SELECT, and pgcat merges them.
#[derive(Debug, PartialEq, Clone)]
pub struct Sorted {
    /// What each shard runs: the SELECT, sorted by the `keys`, which are
    /// the last columns of its rows, after the SELECT's own.
    pub statement: Statement,
    /// What the shards' rows are sorted by, the first first.
    keys: Vec<Key>,
    /// For a GROUP BY, how the shards' rows of a group, which have the same
    /// keys, become one row: each column of the SELECT as an aggregate of
    /// the shards' values, or as it is, being the same in all of them.
    groups: Option<Vec<Option<Aggregate>>>,
    /// How many of the first rows the client doesn't get: the OFFSET.
    offset: Count,
    /// The most rows it gets after those: `u64::MAX` without a LIMIT.
    pub limit: Count,
    /// The columns of the SELECT that are an `avg`: the shards' sums, each
    /// divided by a count of the shards' rows, which come after the
    /// SELECT's own columns and the `extras`, in this order.
    averages: Vec<usize>,
    /// How many columns the shards' rows have after the SELECT's own for
    /// pgcat to sort whole groups by, or to apply a HAVING to.
    extras: usize,
    /// The columns of the SELECT that are a min or a max of a time, each
    /// with the one of the hex of its bytes, which come after the counts of
    /// the `averages`.
    times: Vec<(usize, usize)>,
    /// The columns of the SELECT that are a min or a max of text, which
    /// pgcat picks byte by byte.
    texts: Vec<usize>,
    /// What pgcat sorts the whole groups by, the first first: a column of
    /// the shards' rows, whether descending, and whether NULLs come first.
    then: Vec<(usize, bool, bool)>,
    /// What the HAVING says of the columns of the shards' rows.
    having: Option<Condition>,
    /// For `DISTINCT ON (e1, ..., ek)`, the number of leading `keys` that
    /// define group equality; 0 otherwise (all `keys` define group equality).
    distinct_on: usize,
    /// The columns that are a `count(DISTINCT x)`, of one x. Each shard's
    /// groups are also of x, the last key: pgcat makes their rows one
    /// group's, counting each x once.
    distinct_counts: Vec<usize>,
}

impl Sorted {
    /// How many columns the shards' rows have after the SELECT's own.
    pub fn keys(&self) -> usize {
        self.extras + self.averages.len() + self.times.len() + self.keys.len()
    }

    /// Whether pgcat combines groups or deduplicates rows across shards.
    pub fn merges_groups(&self) -> bool {
        self.groups.is_some()
    }

    /// Whether a min or a max is of a time's bytes or of text's: what only
    /// these shards send.
    pub fn picks_by_bytes(&self) -> bool {
        !self.times.is_empty() || !self.texts.is_empty()
    }

    /// Whether pgcat needs every group before it knows which ones the
    /// client gets.
    fn whole(&self) -> bool {
        !self.then.is_empty() || self.having.is_some() || !self.distinct_counts.is_empty()
    }

    /// How many of its rows a shard is to send when the client fetches
    /// `rows` at most: as many, and those the client skips. 0 is all.
    pub fn fetch(&self, rows: i32) -> i32 {
        // Until the Bind says it, the OFFSET may be any.
        let Count::Rows(offset) = self.offset else {
            return 0;
        };
        let skipped = i32::try_from(offset).ok();
        let most = skipped.and_then(|skipped| rows.checked_add(skipped));
        most.filter(|_| rows > 0 && !self.whole()).unwrap_or(0)
    }
}

/// A column that the shards sort their rows by.
#[derive(Debug, PartialEq, Clone, Copy)]
struct Key {
    /// The type of the column.
    type_oid: i32,
    descending: bool,
    nulls_first: bool,
}

impl Key {
    /// The type of its values in the shards' rows: text, for the hex of
    /// the bytes of a float or a time.
    fn sent(&self) -> i32 {
        match send(self.type_oid) {
            Some(_) => TEXT_OID,
            None => self.type_oid,
        }
    }
}

/// The function that says the bytes of a float or of a time. A shard sends
/// their hex, which is the same whatever the session's settings: the text
/// of the value isn't, and may leave out its last digits.
fn send(type_oid: i32) -> Option<&'static str> {
    Some(match type_oid {
        FLOAT4_OID => "float4send",
        FLOAT8_OID => "float8send",
        DATE_OID => "date_send",
        TIMESTAMP_OID => "timestamp_send",
        TIMESTAMPTZ_OID => "timestamptz_send",
        _ => return None,
    })
}

/// A column of a table of a FROM, optionally cast to a type pgcat can merge.
#[derive(PartialEq, Clone, Copy)]
struct Column<'a> {
    /// The table, by the name the statement calls it.
    table: &'a str,
    name: &'a str,
    type_oid: i32,
    cast: Option<&'static str>,
}

/// How every shard sorts the rows of a SELECT whose FROM is each shard's
/// share of it (`joins::colocated`), for pgcat to merge them. `None` if
/// their rows don't merge.
///
/// They do when the SELECT sorts by columns of its tables, of types pgcat
/// knows the order of, and does nothing else but filter rows, skip an
/// OFFSET and stop at a LIMIT. It may also GROUP BY such columns, if each
/// column of its own is one of them, or a count, a sum, a min, a max or an
/// avg. Without a GROUP BY, such aggregates are of one group: all the rows.
pub fn plan(select: &ast::SelectStmt, schema: &Schema) -> Option<Sorted> {
    use ast::SortByDir::{SortbyAsc, SortbyDefault, SortbyDesc};
    use ast::SortByNulls::{SortbyNullsDefault, SortbyNullsFirst, SortbyNullsLast};

    // A HAVING is for pgcat to apply to whole groups, a plain DISTINCT is each
    // shard grouping on all output columns for pgcat to deduplicate, and
    // DISTINCT ON deduplicates per shard then keeps the winning row per key.
    // WITH TIES is more rows than the LIMIT.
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
        let Statement::SortBy(item) = item.node.as_ref()? else {
            return None;
        };
        let descending = match item.sortby_dir() {
            SortbyDefault | SortbyAsc => false,
            SortbyDesc => true,
            // USING an operator
            _ => return None,
        };
        let nulls_first = match item.sortby_nulls() {
            SortbyNullsFirst => true,
            SortbyNullsLast => false,
            // NULLs are the greatest.
            SortbyNullsDefault => descending,
            _ => return None,
        };
        by.push((node(&item.node)?, descending, nulls_first));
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
    // What pgcat sorts the groups by once they are whole, and the
    // conditions of a HAVING: values that the shards' rows end with, after
    // the SELECT's own columns.
    let mut extras: Vec<&Statement> = vec![];
    let mut then = vec![];
    let mut condition = None;
    let mut distinct_on = 0;
    // A call may be an aggregate, of all the rows.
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
        // Groups come in the order of all their columns: the shards' rows
        // of a group follow each other. An injective `::text` cast of a
        // grouped column keeps groups adjacent and distinct too.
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
    // A count(DISTINCT x): the shards group by x too.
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
        // Without a GROUP BY (and so a DISTINCT), the shards would send
        // every x, which DataFusion counts sooner.
        if grouped.is_empty() || !distinct_counts.iter().all(|at| of(at) == Some(x)) {
            return None;
        }
        let (sql, type_oid) = col_key(x);
        // Text by its bytes, as it is sorted, so that one sort is both.
        let by = match type_oid {
            TEXT_OID | VARCHAR_OID => format!("({sql}) COLLATE \"C\""),
            _ => sql.clone(),
        };
        sorted.push((sql, type_oid, false, false));
        counted_by = Some(by);
    }
    // pgcat sorts by, and compares, aggregates of numbers and group keys.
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
    // A constant or a parameter, or one cast to a number.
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
    // Any aggregate or group key may be NULL.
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
    // What the min and max are of, but for DISTINCT, which has none.
    let picked: Vec<_> = match &groups {
        Some(_) if !distinct => all.iter().map(|target| picked(target, &column)).collect(),
        _ => vec![],
    };
    let times: Vec<(usize, &str)> = (picked.iter().enumerate())
        .filter_map(|(at, type_oid)| Some((at, time((*type_oid)?)?)))
        .collect();
    let texts: Vec<usize> = (picked.iter().enumerate())
        .filter(|(_, type_oid)| matches!(type_oid, Some(TEXT_OID | VARCHAR_OID)))
        .map(|(at, _)| at)
        .collect();
    let groups = groups.map(|mut groups| {
        groups.extend(averages.iter().map(|_| Some(Aggregate::Count)));
        // A time is the one of its group's least or greatest bytes.
        groups.extend(times.iter().map(|_| None));
        groups
    });
    // Until every group is whole, pgcat can't say which ones the client
    // gets: each shard sends all of them.
    let whole = !then.is_empty() || condition.is_some();

    // The end of what each shard runs: its rows' last columns, their order,
    // and as many of them as the client may get of one shard.
    let (mut keys, mut shown, mut order, mut distinct_on_by) = (vec![], vec![], vec![], vec![]);
    for (at, send) in &times {
        let value = expr_to_sql(self::target(&all[*at])?.1)?;
        shown.push(format!(
            "pg_catalog.encode(pg_catalog.{send}({value}), 'hex')"
        ));
    }
    for (idx, (name, type_oid, descending, nulls_first)) in sorted.into_iter().enumerate() {
        let (by, value) = match (type_oid, send(type_oid)) {
            (_, Some(send)) => {
                let bytes = format!("pg_catalog.encode(pg_catalog.{send}({name}), 'hex')");
                (name, bytes)
            }
            (0 | INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID | UUID_OID | BOOL_OID, _) => {
                (name.clone(), name)
            }
            // Byte by byte, as pgcat compares, not as the database's
            // collation has it.
            (TEXT_OID | VARCHAR_OID, _) => {
                let collated = format!("({name}) COLLATE \"C\"");
                // A group of the shards has to be shown as it is grouped.
                let by_group = distinct || counted_by.is_some();
                let value = if by_group { collated.clone() } else { name };
                (collated, value)
            }
            _ => return None,
        };
        if idx < distinct_on {
            distinct_on_by.push(by.clone());
        }
        let direction = if descending { "DESC" } else { "ASC" };
        let nulls = if nulls_first { "FIRST" } else { "LAST" };
        order.push(format!("{by} {direction} NULLS {nulls}"));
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

/// The LIMIT and OFFSET each shard runs: as many rows as the client may get
/// of one shard, but all until the groups are `whole`, and none skipped.
/// For a parameter or a negative number, the shards fail as Postgres does:
/// `LIMIT CASE WHEN $1 >= 0 THEN $1 + $2 ELSE $1 END OFFSET CASE WHEN $2 >=
/// 0 THEN 0 ELSE $2 END`, without going past the largest bigint.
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
    // Its SQL: `None` without one, or for NULL.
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

/// How every shard sorts the rows of a whole-pushed SELECT (grouped or
/// distinct on the sharding key), for pgcat to merge without combining groups.
/// Each shard computes its complete groups/distinct rows and sorts them by
/// their ORDER BY expressions (columns, aggregates, or arithmetic).
pub fn plan_whole(select: &ast::SelectStmt, schema: &Schema) -> Option<Sorted> {
    use ast::SortByDir::{SortbyAsc, SortbyDefault, SortbyDesc};
    use ast::SortByNulls::{SortbyNullsDefault, SortbyNullsFirst, SortbyNullsLast};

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
        let Statement::SortBy(by) = item.node.as_ref()? else {
            return None;
        };
        let descending = match by.sortby_dir() {
            SortbyDefault | SortbyAsc => false,
            SortbyDesc => true,
            _ => return None,
        };
        let nulls_first = match by.sortby_nulls() {
            SortbyNullsFirst => true,
            SortbyNullsLast => false,
            SortbyNullsDefault => descending,
            _ => return None,
        };

        let (expr, collated) = unwrap_c_collate(output(node(&by.node)?, targets)?)?;

        let type_oid = expr_type(expr, &tables, schema, true)?;
        if type_oid < 0 || (collated && !matches!(type_oid, TEXT_OID | VARCHAR_OID)) {
            return None;
        }
        let expr_sql = expr_to_sql(expr)?;
        let (by_sql, shown_sql) = match (type_oid, send(type_oid)) {
            (_, Some(send_fn)) => {
                let bytes = format!("pg_catalog.encode(pg_catalog.{send_fn}({expr_sql}), 'hex')");
                (expr_sql, bytes)
            }
            (0 | INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID | UUID_OID | BOOL_OID, _) => {
                (expr_sql.clone(), expr_sql)
            }
            (TEXT_OID | VARCHAR_OID, _) => {
                let collated_sql = format!("({expr_sql}) COLLATE \"C\"");
                let value_sql = if is_plain_distinct {
                    collated_sql.clone()
                } else {
                    expr_sql
                };
                (collated_sql, value_sql)
            }
            _ => return None,
        };

        let direction = if descending { "DESC" } else { "ASC" };
        let nulls = if nulls_first { "FIRST" } else { "LAST" };
        order.push(format!("{by_sql} {direction} NULLS {nulls}"));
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

/// The value an item of an ORDER BY sorts by: a column of the SELECT's
/// own, by its number or its name, or else the item. `None` if the name
/// is of columns with different values, or a `*` may hide the column.
fn output<'a>(item: &'a Statement, targets: &'a [ast::Node]) -> Option<&'a Statement> {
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
fn unwrap_c_collate(expr: &Statement) -> Option<(&Statement, bool)> {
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
fn expr_key<'a>(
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
    if type_oid < 0 || (collated && !matches!(type_oid, TEXT_OID | VARCHAR_OID)) {
        return None;
    }
    Some((expr, expr_to_sql(expr)?, type_oid))
}

const NULL_OID: i32 = -1;

fn is_numeric_oid(oid: i32) -> bool {
    matches!(
        oid,
        0 | INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID | FLOAT4_OID | FLOAT8_OID
    )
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
            Some(TEXT_OID | VARCHAR_OID) if matches!(oid, TEXT_OID | VARCHAR_OID) => TEXT_OID,
            Some(prev) if is_numeric_oid(prev) && is_numeric_oid(oid) => match (prev, oid) {
                (FLOAT8_OID, _) | (_, FLOAT8_OID) => FLOAT8_OID,
                (FLOAT4_OID, FLOAT4_OID) => FLOAT4_OID,
                (FLOAT4_OID, _) | (_, FLOAT4_OID) => FLOAT8_OID,
                _ => 0,
            },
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

/// The Postgres type OID of an ORDER BY or DISTINCT expression.
/// Returns `0` for integer/numeric expressions whose exact width is read from
/// the shards' RowDescription, and `NULL_OID` (-1) for a bare NULL literal.
fn expr_type(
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
            matches!(oid, TEXT_OID | VARCHAR_OID).then_some(oid)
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
                                0 => Some(0),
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
                                0 => Some(0),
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
                        _ => Some(0),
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
                    match (left, right) {
                        (Some(FLOAT8_OID), _) | (_, Some(FLOAT8_OID)) => Some(FLOAT8_OID),
                        (Some(FLOAT4_OID), Some(FLOAT4_OID))
                        | (Some(FLOAT4_OID), None)
                        | (None, Some(FLOAT4_OID)) => Some(FLOAT4_OID),
                        (Some(FLOAT4_OID), _) | (_, Some(FLOAT4_OID)) => Some(FLOAT8_OID),
                        _ => Some(0),
                    }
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
        Statement::ParamRef(_) => Some(0),
        _ => None,
    }
}

/// The OID and canonical SQL name of a Postgres type in a `::type` cast,
/// if pgcat knows its order.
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

fn cast_type_oid(type_name: &ast::TypeName) -> Option<i32> {
    cast_type(type_name).map(|(oid, _)| oid)
}

/// Renders one expression AST node back to Postgres SQL.
fn expr_to_sql(expr: &Statement) -> Option<String> {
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

/// Whether pgcat puts values of a type in order as Postgres does, once the
/// groups are whole: numbers, and what it orders byte by byte.
fn sorts_by_value(type_oid: i32) -> bool {
    is_number(type_oid) || matches!(type_oid, TEXT_OID | VARCHAR_OID | BOOL_OID | UUID_OID)
}

/// What a HAVING says of a group's row, in SQL's three values: true,
/// false, or neither (`None`) for a comparison with a NULL.
#[derive(Debug, PartialEq, Clone)]
enum Condition {
    /// Of two of its columns: whether it holds when the first is less
    /// than, equal to or greater than the second.
    Compare(usize, [bool; 3], usize),
    /// Whether a column is NULL.
    Null(usize),
    Not(Box<Condition>),
    /// All of them: an AND. An OR is NOT of the AND of their NOTs.
    All(Vec<Condition>),
}

impl Condition {
    /// The condition of a HAVING. It pushes the values it needs to
    /// `extras`, which the shards' rows end with, from column `at` on.
    fn of<'a>(
        having: &'a Statement,
        at: usize,
        extras: &mut Vec<&'a Statement>,
    ) -> Option<Condition> {
        use ast::BoolExprType::{AndExpr, NotExpr, OrExpr};
        let not = |condition| Condition::Not(Box::new(condition));

        Some(match having {
            Statement::BoolExpr(expr) => {
                let mut args = vec![];
                for arg in &expr.args {
                    args.push(Condition::of(arg.node.as_ref()?, at, extras)?);
                }
                match (expr.boolop(), &args[..]) {
                    (AndExpr, _) => Condition::All(args),
                    (OrExpr, _) => not(Condition::All(args.into_iter().map(not).collect())),
                    (NotExpr, [_]) => not(args.pop()?),
                    _ => return None,
                }
            }
            Statement::NullTest(test) => {
                let null = Condition::Null(at + extras.len());
                extras.push(node(&test.arg)?);
                match test.nulltesttype() {
                    ast::NullTestType::IsNull => null,
                    ast::NullTestType::IsNotNull => not(null),
                    _ => return None,
                }
            }
            Statement::AExpr(compare) if compare.kind() == ast::AExprKind::AexprOp => {
                let holds = match last(&compare.name) {
                    "<" => [true, false, false],
                    "<=" => [true, true, false],
                    "=" => [false, true, false],
                    "<>" => [true, false, true],
                    ">=" => [false, true, true],
                    ">" => [false, false, true],
                    _ => return None,
                };
                let ([_] | [_, _]) = compare.name[..] else {
                    return None;
                };
                let a = at + extras.len();
                extras.extend([node(&compare.lexpr)?, node(&compare.rexpr)?]);
                Condition::Compare(a, holds, a + 1)
            }
            _ => return None,
        })
    }

    /// The columns it compares, and those it asks are NULL.
    fn values(&self, compared: &mut Vec<(usize, usize)>, nulls: &mut Vec<usize>) {
        match self {
            Condition::Compare(a, _, b) => compared.push((*a, *b)),
            Condition::Null(at) => nulls.push(*at),
            Condition::Not(condition) => condition.values(compared, nulls),
            Condition::All(conditions) => conditions.iter().for_each(|c| c.values(compared, nulls)),
        }
    }
}

/// A name as an identifier that means it, whatever is in it.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The tables of a FROM, through its joins. `None` if it has anything
/// whose columns the schema doesn't say: a subquery, a table the database
/// didn't have when it was read, or one whose alias renames its columns,
/// as `orders o (a, b)` does.
fn tables_of<'a>(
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
            // `(a JOIN b) AS j` hides the names of its tables.
            Statement::JoinExpr(join) if join.alias.is_none() => {
                tables_of(std::slice::from_ref(join.larg.as_deref()?), schema, tables)?;
                tables_of(std::slice::from_ref(join.rarg.as_deref()?), schema, tables)?;
            }
            _ => return None,
        }
    }
    Some(())
}

/// What a statement calls a table it reads.
fn called(table: &ast::RangeVar) -> &str {
    match &table.alias {
        Some(alias) => &alias.aliasname,
        None => &table.relname,
    }
}

/// The column of one of the `tables` that a value is, optionally cast to a
/// type pgcat can merge and/or with `COLLATE "C"` / `"POSIX"`, if the schema
/// says its type.
fn column<'a>(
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
        // A star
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
    if collated && !matches!(type_oid, TEXT_OID | VARCHAR_OID) {
        return None;
    }
    Some(Column {
        table: called(*table),
        name,
        type_oid,
        cast: cast_sql,
    })
}

/// Whether a COLLATE names `"C"` or `"POSIX"`, pgcat's byte-by-byte order.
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

/// The value of a column of a SELECT, and its alias: empty without one.
fn target(target: &ast::Node) -> Option<(&str, &Statement)> {
    let Statement::ResTarget(target) = target.node.as_ref()? else {
        return None;
    };
    Some((&target.name, node(&target.val)?))
}

/// The last of the names a column or a function is called by. A star is
/// called nothing.
fn last(names: &[ast::Node]) -> &str {
    match names.last().and_then(|name| name.node.as_ref()) {
        Some(Statement::String(name)) => &name.sval,
        _ => "",
    }
}

/// The column of a table that an item of an ORDER BY or a GROUP BY names:
/// by its name, or as a column of the SELECT's own, one of its `targets`,
/// by that one's number or name. To a name, a column of the SELECT's own
/// comes before a table's if it's `own_first`, as it does in an ORDER BY.
fn named<'a>(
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
            // A star before it is more columns than one.
            let starred = |target| self::target(target).is_none_or(|(_, value)| stars(value));
            if targets.get(..=index)?.iter().any(starred) {
                return None;
            }
            column(self::target(&targets[index])?.1)
        }
        Statement::ColumnRef(by) if by.fields.len() == 1 => {
            // In GROUP BY (`!own_first`), an input table column takes precedence
            // over an output alias; only fall back to output targets if no table
            // has that column.
            if !own_first {
                if let Some(col) = column(item) {
                    return Some(col);
                }
            }
            let name = last(&by.fields);
            let (mut own, mut starred) = (None, false);
            for target in targets {
                let (alias, value) = self::target(target)?;
                // What Postgres calls a column without an alias.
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
                // One of the star's columns may have the name too.
                Some(_) if starred => None,
                own => own.or_else(|| own_first.then(|| column(item)).flatten()),
            }
        }
        _ => column(item),
    }
}

/// Whether a column of a SELECT is a star: all the columns of a table.
fn stars(value: &Statement) -> bool {
    matches!(value, Statement::ColumnRef(column) if last(&column.fields).is_empty())
}

/// What Postgres calls a column of a SELECT that has this value and no
/// alias, as far as pgcat knows. A star, which is columns under their
/// tables' names for them, is called nothing.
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

/// How a column of a GROUP BY's rows is one value for a group whose rows
/// several shards have: an aggregate of theirs, or `Some(None)` if they
/// all have the same. `None` if it isn't one value pgcat can make. An avg
/// is of the shards' sums.
fn combined<'a>(
    target: &'a ast::Node,
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
) -> Option<Option<Aggregate>> {
    let (_, value) = self::target(target)?;
    // Of a group of one x: 1, or 0 for NULL.
    if counted(value).is_some() {
        return Some(Some(Aggregate::Max));
    }
    let averaged = average(target).is_some();
    let Some(aggregate) = aggregate(target).or(averaged.then_some(Aggregate::Sum)) else {
        // What calls nothing is made of the group's columns.
        let same = !calls(std::slice::from_ref(target)) && !stars(value);
        return same.then_some(None);
    };
    let Statement::FuncCall(call) = value else {
        return None;
    };
    // The sum, the min and the max that pgcat can make are of numbers.
    let type_of = |value: &'a ast::Node| Some(column(value.node.as_ref()?)?.type_oid);
    match (aggregate, call.args.as_slice()) {
        (Aggregate::Count, _) => Some(Some(aggregate)),
        _ if picked(target, column).and_then(time).is_some() => Some(Some(aggregate)),
        (_, [value]) if aggregate.combines(type_of(value)?) => Some(Some(aggregate)),
        _ => None,
    }
}

/// What a `count(DISTINCT x)` counts, if it is one, of a column: x. It
/// may have a FILTER.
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

/// The type of the column that a target that is a min or a max is of.
fn picked<'a>(
    target: &'a ast::Node,
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
) -> Option<i32> {
    let (_, Statement::FuncCall(call)) = self::target(target)? else {
        return None;
    };
    let (Some(Aggregate::Min | Aggregate::Max), [value]) = (aggregate(target), &call.args[..])
    else {
        return None;
    };
    Some(column(value.node.as_ref()?)?.type_oid)
}

/// A min or a max of text by its bytes, as pgcat merges it, not by the
/// column's collation: `min((w) COLLATE "C")`.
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

/// The type of the column that a target that is an avg is of.
fn averaged<'a>(
    target: &'a ast::Node,
    column: &impl Fn(&'a Statement) -> Option<Column<'a>>,
) -> Option<i32> {
    let [value] = &average(target)?.args[..] else {
        return None;
    };
    Some(column(value.node.as_ref()?)?.type_oid)
}

/// The function that says the bytes of a time (`Sorted::times`).
fn time(type_oid: i32) -> Option<&'static str> {
    send(type_oid).filter(|_| matches!(type_oid, DATE_OID | TIMESTAMP_OID | TIMESTAMPTZ_OID))
}

/// The call of a target that is an `avg` of the rows one at a time.
fn average(target: &ast::Node) -> Option<&ast::FuncCall> {
    let (_, Statement::FuncCall(call)) = self::target(target)? else {
        return None;
    };
    (aggregated(call)? == "avg").then_some(call)
}

/// What a shard runs for a target that is an `avg`: the sum, under the
/// name the client gets, and the count, of the values it averages.
fn sum_and_count(target: &ast::Node, real: bool) -> Option<(ast::Node, ast::Node)> {
    let call = average(target)?;
    // Postgres adds reals up as float8s for their avg.
    let mut sum = call.clone();
    if real {
        sum.args = vec![float8(sum.args.pop()?)];
    }
    let name = match self::target(target)?.0 {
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

/// `(value)::float8`.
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

/// Puts the rows of shards that each sorted theirs in the one order, and
/// makes one row of the rows of a group.
pub struct Merge {
    plan: Arc<Sorted>,
    /// The type and the format of each column of the shards' rows, once a
    /// shard's RowDescription says.
    columns: Vec<(i32, i16)>,
    /// What each shard has replied that the client hasn't got: its next
    /// rows, in its order, and whether they are its last.
    shards: Vec<(VecDeque<DataRow>, bool)>,
    /// The shard whose reply is being read.
    shard: usize,
    /// The rows of the group that the shards' last row was of, as one.
    group: Option<DataRow>,
    /// For a `count(DISTINCT x)`, the groups of x so far of the group of
    /// the SELECT, as one, with how many x each count has.
    counting: Option<DataRow>,
    counts: Vec<u64>,
    /// The OFFSET and the LIMIT, as the Bind says them.
    offset: u64,
    limit: u64,
    /// How many of the next rows the client doesn't get: what is left of
    /// the OFFSET.
    skip: u64,
    /// The groups so far, until all of them are, if pgcat sorts them.
    whole: Option<Vec<DataRow>>,
    /// The groups that pgcat has sorted, the next first.
    sorted: VecDeque<DataRow>,
    /// How many bytes of groups pgcat may hold to sort them, and holds.
    pub(super) memory: usize,
    held: usize,
}

impl Merge {
    pub fn new(plan: Arc<Sorted>) -> Merge {
        Merge {
            offset: plan.offset.rows(None, 0).unwrap_or(0),
            limit: plan.limit.rows(None, u64::MAX).unwrap_or(u64::MAX),
            skip: plan.offset.rows(None, 0).unwrap_or(0),
            whole: (!plan.then.is_empty()).then(Vec::new),
            sorted: VecDeque::new(),
            memory: usize::MAX,
            held: 0,
            plan,
            columns: vec![],
            shards: vec![],
            shard: 0,
            group: None,
            counting: None,
            counts: vec![],
        }
    }

    /// The shard, of `shards`, whose reply has to be read on for the next
    /// row to be known: it has more rows, and pgcat has none of them.
    /// `None` once every shard's reply is read.
    pub fn waits(&mut self, shards: usize) -> Option<usize> {
        self.shards.resize_with(shards, Default::default);
        self.shard = self.waited()?;
        Some(self.shard)
    }

    /// The first shard that has more rows, none of which pgcat has.
    fn waited(&self) -> Option<usize> {
        let waited = |(rows, ended): &(VecDeque<DataRow>, bool)| rows.is_empty() && !ended;
        self.shards.iter().position(waited)
    }

    /// Whether a shard's reply was read to its end.
    pub fn ended(&self, shard: usize) -> bool {
        self.shards.get(shard).is_some_and(|(_, ended)| *ended)
    }

    /// Takes in a message of the reply of the shard that `waits` said. A
    /// RowDescription is left as the client gets it: of the SELECT's own
    /// columns. `Err` is why the shards' rows don't merge.
    pub fn read(&mut self, message: &mut BytesMut) -> Result<(), String> {
        let keys = &self.plan.keys;
        let shard = self.shards.get_mut(self.shard).ok_or_else(unreadable)?;

        match message[0] {
            b'T' => {
                let description = RowDescription::try_from(&message[..]);
                let mut description = description.map_err(|_| unreadable())?;
                let own = description.fields.len().checked_sub(keys.len());
                let (own, sorted_by) = description.fields.split_at(own.ok_or_else(unreadable)?);

                let sorted = |(key, field): (&Key, &FieldDescription)| match key.type_oid {
                    0 => matches!(
                        field.type_oid,
                        INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID | UUID_OID | BOOL_OID
                    ),
                    _ => key.sent() == field.type_oid,
                };
                let sorted = keys.iter().zip(sorted_by).all(sorted);
                // Of the types the schema said: a number, but for the
                // min and max of a time or of text.
                let plan = &self.plan;
                let grouped = plan.groups.as_ref().is_none_or(|groups| {
                    let mut combined = groups.iter().zip(own).enumerate();
                    groups.len() == own.len()
                        && combined.all(|(at, (of, field))| {
                            let time = plan.times.iter().any(|(time, _)| *time == at);
                            let text = matches!(field.type_oid, TEXT_OID | VARCHAR_OID);
                            of.is_none()
                                || is_number(field.type_oid)
                                || time
                                || text && plan.texts.contains(&at)
                        })
                });
                if !sorted || !grouped {
                    let why = "can't merge the shards' rows: their columns aren't of the types the tables had when pgcat read them";
                    return Err(with_sqlstate(UNSUPPORTED, why));
                }

                let columns = description.fields.iter();
                self.columns = columns
                    .map(|field| (field.type_oid, field.format))
                    .collect();
                description.fields.truncate(self.shown());
                // The avg of integers is a numeric, as their sum may not be.
                for at in &self.plan.averages {
                    if let Some(field) = description.fields.get_mut(*at) {
                        if field.type_oid != FLOAT8_OID {
                            (field.type_oid, field.type_size) = (NUMERIC_OID, -1);
                        }
                    }
                }
                *message = BytesMut::from(&description);
            }
            b'D' => {
                // A row has the columns its description said, and there are
                // some: those it is sorted by.
                let row = DataRow::try_from(&message[..]).ok();
                let row = row.filter(|row| row.values.len() == self.columns.len());
                let row = row.filter(|row| row.values.len() >= keys.len());
                shard.0.push_back(row.ok_or_else(unreadable)?);
            }
            b'Z' => shard.1 = true,
            _ => (),
        }
        Ok(())
    }

    /// The next row for the client, if the shards' replies so far say which
    /// it is: every shard that has more rows has one read.
    pub fn next(&mut self) -> Result<Option<DataRow>, String> {
        let counts = self.columns.len().saturating_sub(
            self.plan.keys.len() + self.plan.times.len() + self.plan.averages.len(),
        );
        while let Some(mut row) = self.merged()? {
            for (count, at) in (counts..).zip(&self.plan.averages) {
                row.values[*at] = self.average(*at, count, &row)?;
            }
            if !self.holds(&row)? {
                continue;
            }
            if self.whole.is_some() {
                self.hold(row)?;
            } else if let Some(row) = self.cut(row) {
                return Ok(Some(row));
            }
        }
        // The groups are whole once no shard has more rows.
        let ended = self.waited().is_none();
        if let Some(mut whole) = self.whole.take_if(|_| ended) {
            self.sort(&mut whole)?;
            self.sorted = whole.into();
        }
        while let Some(row) = self.sorted.pop_front() {
            if let Some(row) = self.cut(row) {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    /// The OFFSET and the LIMIT, of a Bind's values and their types.
    /// Returns the LIMIT, or `None` if either is no integer.
    pub(super) fn bind(&mut self, bind: (&BindParams, &[i32])) -> Option<u64> {
        self.offset = self.plan.offset.rows(Some(bind), 0)?;
        self.limit = self.plan.limit.rows(Some(bind), u64::MAX)?;
        self.skip = self.offset;
        Some(self.limit)
    }

    /// Holds a group until all are, in up to `memory` bytes. With a LIMIT,
    /// only the groups the client may get: once there are twice as many,
    /// pgcat sorts them and drops the rest.
    fn hold(&mut self, row: DataRow) -> Result<(), String> {
        // Each value, and its length.
        let size = |row: &DataRow| {
            let values = row.values.iter().flatten().map(Bytes::len);
            values.sum::<usize>() + 4 * row.values.len()
        };
        let mut whole = self.whole.take().unwrap_or_default();
        self.held += size(&row);
        whole.push(row);
        let kept = self.offset.saturating_add(self.limit);
        if whole.len() as u64 > kept.saturating_mul(2) {
            self.sort(&mut whole)?;
            whole.truncate(kept as usize);
            self.held = whole.iter().map(size).sum();
        }
        if self.held > self.memory {
            let why = "the statement takes more memory in pgcat than scatter_memory_limit allows";
            return Err(with_sqlstate(LIMIT_EXCEEDED, why));
        }
        self.whole = Some(whole);
        Ok(())
    }

    /// Sorts whole groups by what pgcat sorts them by. Of groups that
    /// sort the same, the first stays first.
    fn sort(&self, rows: &mut [DataRow]) -> Result<(), String> {
        let mut failed = None;
        rows.sort_by(|a, b| {
            self.then(a, b).unwrap_or_else(|why| {
                failed = Some(why);
                Ordering::Equal
            })
        });
        failed.map_or(Ok(()), Err)
    }

    /// How many of the shards' columns the client gets: the SELECT's own.
    fn shown(&self) -> usize {
        self.columns.len().saturating_sub(self.plan.keys())
    }

    /// A row as the client gets it, unless the OFFSET skips it.
    fn cut(&mut self, mut row: DataRow) -> Option<DataRow> {
        if self.skip > 0 {
            self.skip -= 1;
            return None;
        }
        row.values.truncate(self.shown());
        Some(row)
    }

    /// Whether a group's row is kept: its HAVING is true.
    fn holds(&self, row: &DataRow) -> Result<bool, String> {
        match &self.plan.having {
            Some(having) => Ok(self.is(row, having)? == Some(true)),
            None => Ok(true),
        }
    }

    /// Whether a condition is true of a group's row: `None` if it is
    /// neither, as a comparison with a NULL.
    fn is(&self, row: &DataRow, condition: &Condition) -> Result<Option<bool>, String> {
        Ok(match condition {
            Condition::Compare(a, holds, b) => match (self.value(row, *a)?, self.value(row, *b)?) {
                (Some(a), Some(b)) => {
                    let order = values(a, b).ok_or_else(not_a_number)?;
                    Some(holds[(order as i8 + 1) as usize])
                }
                _ => None,
            },
            Condition::Null(at) => Some(self.value(row, *at)?.is_none()),
            Condition::Not(condition) => self.is(row, condition)?.map(|is| !is),
            // False if one is, else neither if one is, else true.
            Condition::All(conditions) => {
                let mut all = Some(true);
                for condition in conditions {
                    match self.is(row, condition)? {
                        Some(false) => return Ok(Some(false)),
                        None => all = None,
                        Some(true) => (),
                    }
                }
                all
            }
        })
    }

    /// The order of two whole groups' rows, by what pgcat sorts them by.
    fn then(&self, a: &DataRow, b: &DataRow) -> Result<Ordering, String> {
        for (at, descending, nulls_first) in &self.plan.then {
            let order = match (self.value(a, *at)?, self.value(b, *at)?) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) if *nulls_first => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) if *nulls_first => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(a), Some(b)) => {
                    let order = values(a, b).ok_or_else(not_a_number)?;
                    if *descending {
                        order.reverse()
                    } else {
                        order
                    }
                }
            };
            if order.is_ne() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }

    /// A column of a row, once its avg is made, as its type and its text.
    fn value(&self, row: &DataRow, at: usize) -> Result<Option<(i32, String)>, String> {
        let (mut type_oid, format) = self.columns[at];
        if self.plan.averages.contains(&at) && type_oid != FLOAT8_OID {
            type_oid = NUMERIC_OID;
        }
        let Some(value) = &row.values[at] else {
            return Ok(None);
        };
        let text = convert(type_oid, value, format, 0).ok();
        let text = text.and_then(|text| String::from_utf8(text).ok());
        Ok(Some((type_oid, text.ok_or_else(unreadable)?)))
    }

    /// The avg that a column of a group's row is the sum of, with the
    /// count of its values in another column: NULL of none.
    fn average(&self, sum: usize, count: usize, row: &DataRow) -> Result<Option<Bytes>, String> {
        let text = |at: usize| {
            let (type_oid, format) = self.columns[at];
            let value = convert(type_oid, row.values[at].as_deref()?, format, 0).ok()?;
            String::from_utf8(value).ok()
        };
        let (type_oid, format) = self.columns[sum];
        let (Some(sum), Some(count)) = (text(sum), text(count)) else {
            return Ok(None);
        };
        // The avg of integers is a numeric.
        let type_oid = if type_oid == FLOAT8_OID {
            FLOAT8_OID
        } else {
            NUMERIC_OID
        };
        let average = quotient(type_oid, &sum, &count)
            .ok_or_else(|| with_sqlstate(OUT_OF_RANGE, "can't make the avg: out of range"))?;
        let average = convert(type_oid, average.as_bytes(), 0, format);
        Ok(Some(average.map_err(|_| unreadable())?.into()))
    }

    /// The next group's row, if the shards' replies so far say which it is.
    /// For a `count(DISTINCT x)`, of the groups of x that `grouped` makes.
    fn merged(&mut self) -> Result<Option<DataRow>, String> {
        if self.plan.distinct_counts.is_empty() {
            return self.grouped();
        }
        let keys = self.plan.keys.len() - 1;
        // A count of one x is 1, or 0 for NULL: a bigint, in text or binary.
        let one = |value: &Option<Bytes>| {
            matches!(value.as_deref(), Some(b"1" | [0, 0, 0, 0, 0, 0, 0, 1]))
        };
        while let Some(row) = self.grouped()? {
            let ones: Vec<u64> = (self.plan.distinct_counts.iter())
                .map(|at| u64::from(one(&row.values[*at])))
                .collect();
            match self.counting.take() {
                Some(group) if self.order_n(&group, &row, keys)?.is_eq() => {
                    self.counts
                        .iter_mut()
                        .zip(ones)
                        .for_each(|(count, one)| *count += one);
                    self.counting = Some(combine(&self.plan, &self.columns, group, row, true)?);
                }
                group => {
                    let done = group.map(|group| self.with_counts(group)).transpose()?;
                    (self.counting, self.counts) = (Some(row), ones);
                    if done.is_some() {
                        return Ok(done);
                    }
                }
            }
        }
        if self.waited().is_some() {
            return Ok(None);
        }
        self.counting
            .take()
            .map(|group| self.with_counts(group))
            .transpose()
    }

    /// A group's row with the counts of its x.
    fn with_counts(&self, mut group: DataRow) -> Result<DataRow, String> {
        for (at, count) in self.plan.distinct_counts.iter().zip(&self.counts) {
            let format = self.columns[*at].1;
            let count = convert(INT8_OID, count.to_string().as_bytes(), 0, format);
            group.values[*at] = Some(count.map_err(|_| unreadable())?.into());
        }
        Ok(group)
    }

    /// The next of the shards' rows in their one order, or of their groups
    /// as one row each, if their replies so far say which it is.
    fn grouped(&mut self) -> Result<Option<DataRow>, String> {
        while self.waited().is_none() {
            // The first of the shards' next rows. Of rows that sort the
            // same, the first shard's is.
            let mut first: Option<(usize, &DataRow)> = None;
            for (shard, (rows, _)) in self.shards.iter().enumerate() {
                let Some(row) = rows.front() else {
                    continue;
                };
                match first {
                    Some((_, least)) if self.order(row, least)?.is_ge() => (),
                    _ => first = Some((shard, row)),
                }
            }
            let first = first.map(|(shard, _)| shard);
            let row = first.and_then(|shard| self.shards[shard].0.pop_front());

            if self.plan.groups.is_none() {
                return Ok(row);
            }
            let group_keys = if self.plan.distinct_on > 0 {
                self.plan.distinct_on
            } else {
                self.plan.keys.len()
            };
            match (self.group.take(), row) {
                (Some(group), Some(row)) if self.order_n(&group, &row, group_keys)?.is_eq() => {
                    self.group = Some(combine(&self.plan, &self.columns, group, row, false)?)
                }
                (None, Some(row)) => self.group = Some(row),
                // The group before is whole: no shard has more of it.
                (group, row) => {
                    self.group = row;
                    return Ok(group);
                }
            }
        }
        Ok(None)
    }

    /// The order of two of the shards' rows, by what they are sorted by.
    fn order(&self, a: &DataRow, b: &DataRow) -> Result<Ordering, String> {
        self.order_n(a, b, self.plan.keys.len())
    }

    /// The order of two of the shards' rows by their first `count` sort keys.
    fn order_n(&self, a: &DataRow, b: &DataRow, count: usize) -> Result<Ordering, String> {
        let keys = &self.plan.keys;
        // Every row read has them (`read`).
        let first = self.columns.len() - keys.len();
        for (key, column) in keys[..count].iter().zip(first..) {
            let (col_oid, format) = self.columns[column];
            let type_oid = if key.type_oid == 0 {
                col_oid
            } else {
                key.type_oid
            };
            let order = match (&a.values[column], &b.values[column]) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) if key.nulls_first => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) if key.nulls_first => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(a), Some(b)) => {
                    let order = order(type_oid, format, a, b).ok_or_else(unreadable)?;
                    match key.descending {
                        true => order.reverse(),
                        false => order,
                    }
                }
            };
            if order.is_ne() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }
}

/// Two shards' rows of a group as one: each column as `groups` says, and a
/// time as the one of the least or the greatest bytes. Of rows of two x
/// (`counting`), pgcat counts a `count(DISTINCT x)` itself.
fn combine(
    plan: &Sorted,
    columns: &[(i32, i16)],
    mut group: DataRow,
    mut row: DataRow,
    counting: bool,
) -> Result<DataRow, String> {
    let groups = plan.groups.as_deref().unwrap_or_default();
    for (at, sent) in &plan.times {
        let (type_oid, format) = (columns[*at].0, columns[*sent].1);
        // The row's, if the group's is NULL, or comes before it.
        let takes = match (&group.values[*sent], &row.values[*sent]) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(a), Some(b)) => {
                let order = order(type_oid, format, a, b).ok_or_else(unreadable)?;
                let before = match groups[*at] {
                    Some(Aggregate::Min) => Ordering::Greater,
                    _ => Ordering::Less,
                };
                order == before
            }
        };
        if takes {
            group.values[*at] = row.values[*at].take();
            group.values[*sent] = row.values[*sent].take();
        }
    }
    let values = group.values.iter_mut().zip(row.values);
    for (at, ((value, other), (aggregate, (type_oid, format)))) in
        values.zip(groups.iter().zip(columns)).enumerate()
    {
        let time = plan.times.iter().any(|(time, _)| *time == at);
        let counted = counting && plan.distinct_counts.contains(&at);
        if let Some(aggregate) = aggregate.filter(|_| !time && !counted) {
            let combined = aggregate.combined(*type_oid, *format, value.take(), other);
            *value = combined.ok_or_else(|| {
                with_sqlstate(
                    OUT_OF_RANGE,
                    "can't combine the shards' values: out of range",
                )
            })?;
        }
    }
    Ok(group)
}

fn not_a_number() -> String {
    with_sqlstate("22P02", "invalid input syntax for a number")
}

/// The order of two values in text, of types: as numbers if either is one,
/// or else byte by byte. `None` if one isn't a number that it has to be.
fn values((a_type, a): (i32, String), (b_type, b): (i32, String)) -> Option<Ordering> {
    let float = |type_oid| matches!(type_oid, FLOAT4_OID | FLOAT8_OID);
    if !is_number(a_type) && !is_number(b_type) {
        return Some(a.as_bytes().cmp(b.as_bytes()));
    }
    if float(a_type) || float(b_type) {
        let (a, b) = (a.parse::<f64>().ok()?, b.parse::<f64>().ok()?);
        // NaN is the greatest float, and equal to itself.
        return Some(a.partial_cmp(&b).unwrap_or(a.is_nan().cmp(&b.is_nan())));
    }
    // Text, as a $1 of no type is, has to be written as the numbers are.
    let decimal = |type_oid, number: &str| {
        let digits = number.strip_prefix('-').unwrap_or(number);
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, "0"));
        let digits =
            |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
        is_number(type_oid) || digits(whole) && digits(fraction)
    };
    (decimal(a_type, &a) && decimal(b_type, &b)).then(|| decimals(&a, &b))
}

fn unreadable() -> String {
    with_sqlstate(PROTOCOL_VIOLATION, "a shard's reply is unreadable")
}

/// The order of two values that shards sort by, of a column of a type, in
/// a format (0 text, 1 binary), as Postgres sorts them. `None` if they
/// aren't of it.
fn order(type_oid: i32, format: i16, a: &[u8], b: &[u8]) -> Option<Ordering> {
    let text = |value: &[u8]| String::from_utf8(convert(type_oid, value, format, 0).ok()?).ok();
    // The bytes that a shard sent the hex of (`send`), as one number.
    let bytes = |hex: &[u8]| u64::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok();
    // NaN is the greatest float, and equal to itself.
    let floats = |a: f64, b: f64| a.partial_cmp(&b).unwrap_or(a.is_nan().cmp(&b.is_nan()));

    Some(match type_oid {
        INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID => decimals(&text(a)?, &text(b)?),
        FLOAT4_OID => {
            let float = |hex| Some(f32::from_bits(bytes(hex)? as u32).into());
            floats(float(a)?, float(b)?)
        }
        FLOAT8_OID => floats(f64::from_bits(bytes(a)?), f64::from_bits(bytes(b)?)),
        // Its days, or its microseconds, since 2000: before it, negative.
        DATE_OID => (bytes(a)? as i32).cmp(&(bytes(b)? as i32)),
        TIMESTAMP_OID | TIMESTAMPTZ_OID => (bytes(a)? as i64).cmp(&(bytes(b)? as i64)),
        // Text, which the shards sort byte by byte, and what is written
        // in the order of its values: a uuid, a boolean.
        _ => a.cmp(b),
    })
}

/// The order of two integers or numerics in text, however many digits they
/// have.
fn decimals(a: &str, b: &str) -> Ordering {
    // Where a number that isn't one stands among those that are.
    let rank = |number: &str| match number {
        "-Infinity" => -1,
        "Infinity" => 1,
        "NaN" => 2,
        _ => 0,
    };
    // How far a number is from zero: the more digits its whole part has
    // the further, then the greater they are, then those of its fraction.
    fn size(number: &str) -> (usize, &str, &str) {
        let digits = number.trim_start_matches('-');
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let whole = whole.trim_start_matches('0');
        (whole.len(), whole, fraction.trim_end_matches('0'))
    }
    let negative = |number: &str| number.starts_with('-') && size(number) != (0, "", "");

    rank(a)
        .cmp(&rank(b))
        .then_with(|| match (negative(a), negative(b)) {
            (false, false) => size(a).cmp(&size(b)),
            (true, true) => size(b).cmp(&size(a)),
            (a, b) => b.cmp(&a),
        })
}

#[cfg(test)]
mod tests {
    use bytes::BufMut;

    use super::super::gather::tests::{failure, said, shard};
    use super::super::{Gather, Plan};
    use super::*;

    const JSONB_OID: i32 = 3802;

    /// `orders` and `order_items` are sharded, and `countries` isn't.
    fn schema() -> Schema {
        let columns = [
            ("public.orders.id", INT8_OID),
            ("public.orders.customer_id", INT8_OID),
            ("public.orders.total", NUMERIC_OID),
            ("public.orders.note", TEXT_OID),
            ("public.orders.country", INT4_OID),
            ("public.orders.placed", TIMESTAMPTZ_OID),
            ("public.orders.score", FLOAT8_OID),
            ("public.orders.weight", FLOAT4_OID),
            ("public.orders.day", DATE_OID),
            ("public.orders.tags", JSONB_OID),
            ("public.order_items.id", INT8_OID),
            ("public.order_items.customer_id", INT8_OID),
            ("public.order_items.price", NUMERIC_OID),
            ("public.countries.id", INT4_OID),
            ("public.countries.name", TEXT_OID),
        ];
        let tables = [
            ("public.orders", true),
            ("public.order_items", true),
            ("public.countries", false),
        ];
        Schema {
            sharded: tables
                .map(|(table, sharded)| (table.to_string(), sharded))
                .into(),
            types: columns.map(|(column, of)| (column.to_string(), of)).into(),
            ..Default::default()
        }
    }

    fn plan_of(sql: &str) -> Option<Sorted> {
        let Statement::SelectStmt(select) = &sql::parse(sql).unwrap()[0] else {
            panic!("{sql} is no SELECT");
        };
        plan(select, &schema())
    }

    /// What each shard runs of a SELECT.
    fn shard_runs(sql: &str) -> Option<String> {
        Some(sql::to_sql(&[plan_of(sql)?.statement]).unwrap())
    }

    /// The reply to shards that run a SELECT, read as the client reads
    /// them: more of the one the next row waits for, a message at a time.
    fn merged(sql: &str, shards: &[Vec<BytesMut>]) -> Vec<String> {
        merged_in(sql, shards, usize::MAX)
    }

    /// `merged`, with `memory` bytes to hold rows in.
    fn merged_in(sql: &str, shards: &[Vec<BytesMut>], memory: usize) -> Vec<String> {
        merged_with(sql, shards, memory, (&BindParams::default(), &[]))
    }

    /// `merged_in`, of a Bind of `params`.
    fn merged_with(
        sql: &str,
        shards: &[Vec<BytesMut>],
        memory: usize,
        (params, types): (&BindParams, &[i32]),
    ) -> Vec<String> {
        let plan = Plan::Sorted(Arc::new(plan_of(sql).unwrap()));
        let gather = Gather::new(plan, &[], true).unwrap().holding(memory);
        let mut gather = gather.bound(params, types).unwrap();
        let mut shards: Vec<_> = shards.iter().map(|shard| shard.iter()).collect();
        let mut reply = BytesMut::new();
        while let Some(shard) = gather.waits(shards.len()) {
            reply.put(gather.reply(shards[shard].next().unwrap()).unwrap());
        }
        reply.put(gather.end());
        said(&reply)
    }

    #[test]
    fn each_shard_sorts_its_rows_and_ends_them_with_what_it_sorts_by() {
        for (sql, shard) in [
            (
                "SELECT * FROM orders ORDER BY id",
                "SELECT *, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST",
            ),
            (
                "SELECT note FROM orders o WHERE total > 5 ORDER BY o.total DESC, score NULLS FIRST",
                "SELECT note, o.total, pg_catalog.encode(pg_catalog.float8send(o.score), 'hex') \
                 FROM orders o WHERE total > 5 \
                 ORDER BY o.total DESC NULLS FIRST, o.score ASC NULLS FIRST",
            ),
            // The shards' text is in the order of its bytes, and their
            // times, like their floats, are the hex of their bytes.
            (
                "SELECT id FROM public.orders ORDER BY public.orders.note, placed DESC NULLS LAST",
                "SELECT id, orders.note, \
                 pg_catalog.encode(pg_catalog.timestamptz_send(orders.placed), 'hex') \
                 FROM public.orders \
                 ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST, orders.placed DESC NULLS LAST",
            ),
            (
                "SELECT o.id, i.price FROM orders o JOIN order_items i USING (customer_id) \
                 ORDER BY price, o.id",
                "SELECT o.id, i.price, i.price, o.id \
                 FROM orders o JOIN order_items i USING (customer_id) \
                 ORDER BY i.price ASC NULLS LAST, o.id ASC NULLS LAST",
            ),
            (
                "SELECT id FROM orders \"O\"\"x\" ORDER BY \"O\"\"x\".id",
                "SELECT id, \"O\"\"x\".id FROM orders \"O\"\"x\" ORDER BY \"O\"\"x\".id ASC NULLS LAST",
            ),
        ] {
            assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
        }
    }

    #[test]
    fn a_name_is_a_column_of_the_select_before_a_tables() {
        for (sql, by) in [
            ("SELECT id AS total FROM orders ORDER BY total", "orders.id"),
            ("SELECT o.id FROM orders o ORDER BY id", "o.id"),
            ("SELECT total, id FROM orders ORDER BY 2", "orders.id"),
            ("SELECT id, id AS id FROM orders ORDER BY id", "orders.id"),
            (
                "SELECT total + 1, note FROM orders ORDER BY id",
                "orders.id",
            ),
            ("SELECT * FROM orders ORDER BY id", "orders.id"),
            (
                "SELECT id AS total FROM orders ORDER BY orders.total",
                "orders.total",
            ),
            // Not in a GROUP BY.
            (
                "SELECT id AS country FROM orders GROUP BY country, id",
                "orders.country",
            ),
            // Unaliased cast in SELECT: ORDER BY bare name resolves to the cast output column.
            (
                "SELECT id, total::text FROM orders ORDER BY total ASC, id ASC",
                "orders.total::text COLLATE \"C\"",
            ),
            // Alias shadowing a table column: ORDER BY sorts by the alias, not the table column.
            (
                "SELECT id, total AS country FROM orders ORDER BY country ASC, id ASC",
                "orders.total",
            ),
            // GROUP BY output alias that is not a table column falls back to the SELECT target.
            (
                "SELECT country AS grp, count(*) FROM orders GROUP BY grp ORDER BY grp",
                "orders.country",
            ),
        ] {
            let shard = shard_runs(sql).unwrap();
            let (_, sorted_by) = shard.split_once(" ORDER BY ").unwrap();
            assert!(
                sorted_by.starts_with(&format!("{by} ASC")),
                "{sql}: {shard}"
            );
        }
    }

    #[test]
    fn each_shard_stops_at_the_rows_the_client_may_get_of_it() {
        let sorted = plan_of("SELECT id FROM orders ORDER BY id LIMIT 10 OFFSET 5").unwrap();
        assert_eq!(
            (sorted.limit, sorted.offset),
            (Count::Rows(10), Count::Rows(5))
        );
        assert_eq!(
            sql::to_sql(&[sorted.statement]).unwrap(),
            "SELECT id, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST LIMIT 15"
        );

        let sorted = plan_of("SELECT id FROM orders ORDER BY id OFFSET 5").unwrap();
        assert_eq!(
            (sorted.limit, sorted.offset),
            (Count::Rows(u64::MAX), Count::Rows(5))
        );
        assert_eq!(
            sql::to_sql(&[sorted.statement]).unwrap(),
            "SELECT id, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST"
        );
    }

    #[test]
    fn each_shard_groups_its_rows_and_sorts_its_groups() {
        for (sql, shard) in [
            (
                "SELECT country, count(*), sum(total) FROM orders GROUP BY country",
                "SELECT country, count(*), sum(total), orders.country FROM orders \
                 GROUP BY country ORDER BY orders.country ASC NULLS LAST",
            ),
            // The groups are in the order of all they are grouped by.
            (
                "SELECT country, note, max(score) FROM orders GROUP BY note, 1 \
                 ORDER BY note DESC LIMIT 3",
                "SELECT country, note, max(score), orders.note, orders.country FROM orders \
                 GROUP BY note, 1 \
                 ORDER BY orders.note COLLATE \"C\" DESC NULLS FIRST, orders.country ASC NULLS LAST \
                 LIMIT 3",
            ),
            (
                "SELECT min(o.id), country + 1 FROM orders o GROUP BY o.country",
                "SELECT min(o.id), country + 1, o.country FROM orders o \
                 GROUP BY o.country ORDER BY o.country ASC NULLS LAST",
            ),
        ] {
            assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
        }
    }

    #[test]
    fn what_the_shards_cannot_sort_for_pgcat_does_not_merge() {
        for sql in [
            "SELECT * FROM orders",
            // What it sorts by is not an expression pgcat can merge.
            "SELECT * FROM orders ORDER BY random()",
            "SELECT * FROM orders ORDER BY 1",
            "SELECT id, * FROM orders ORDER BY 2",
            "SELECT id FROM orders ORDER BY 2",
            "SELECT id FROM orders ORDER BY $1",
            // Nor one of a type pgcat knows the order of.
            "SELECT * FROM orders ORDER BY tags",
            "SELECT * FROM orders ORDER BY missing",
            "SELECT * FROM orders ORDER BY id USING >",
            // A column of the SELECT that may have the name.
            "SELECT id AS total, total FROM orders ORDER BY total",
            "SELECT id::numeric(10, 2) FROM orders ORDER BY id",
            "SELECT o.*, i.id FROM orders o JOIN order_items i USING (customer_id) ORDER BY id",
            // A column that two tables have, or none that pgcat knows.
            "SELECT * FROM orders JOIN order_items USING (customer_id) ORDER BY id",
            "SELECT * FROM orders o ORDER BY orders.id",
            "SELECT * FROM orders o (a, b) ORDER BY a",
            "SELECT * FROM orders JOIN sessions USING (customer_id) ORDER BY total",
            "SELECT * FROM (orders JOIN order_items USING (customer_id)) j ORDER BY j.total",
            "SELECT * FROM (SELECT * FROM orders) o ORDER BY id",
            // More than the rows in order.
            "SELECT DISTINCT ON (id) * FROM orders ORDER BY id",
            "SELECT id FROM orders ORDER BY id FETCH FIRST 2 ROWS WITH TIES",
            "SELECT id FROM orders ORDER BY id OFFSET 1 + 1",
            "SELECT id FROM orders ORDER BY id FOR UPDATE",
            "SELECT id FROM orders UNION SELECT id FROM orders ORDER BY id",
            "SELECT lower(note) FROM orders ORDER BY id",
            "SELECT id, row_number() OVER () FROM orders ORDER BY id",
            // Groups that don't follow each other, or don't combine.
            "SELECT country, count(*) FROM orders GROUP BY country ORDER BY id",
            // Postgres has no comparison of a number and text.
            "SELECT country FROM orders GROUP BY country HAVING max(id) > $1::text",
            "SELECT count(*) FROM orders GROUP BY country + 1",
            "SELECT count(*) FROM orders GROUP BY tags",
            "SELECT count(*) FROM orders GROUP BY ROLLUP (country)",
            // A count(DISTINCT x) without a GROUP BY, of two x's, or of an expression.
            "SELECT count(DISTINCT note) FROM orders",
            "SELECT country, count(DISTINCT note), count(DISTINCT id) FROM orders GROUP BY country",
            "SELECT country, count(DISTINCT id + 1) FROM orders GROUP BY country",
            "SELECT country, count(*) + 1 FROM orders GROUP BY country",
            "SELECT country, sum(total + 1) FROM orders GROUP BY country",
            "SELECT country, lower(note) FROM orders GROUP BY country, note",
            "SELECT * FROM orders GROUP BY id",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_count_distinct_groups_by_its_column_too() {
        for (sql, shard) in [
            ("SELECT country, count(DISTINCT note) FROM orders GROUP BY country",
             "SELECT country, count(DISTINCT note), orders.country, orders.note COLLATE \"C\" FROM orders \
              GROUP BY country, orders.note COLLATE \"C\" \
              ORDER BY orders.country ASC NULLS LAST, orders.note COLLATE \"C\" ASC NULLS LAST"),
            ("SELECT country, count(DISTINCT note), avg(total) FROM orders GROUP BY country",
             "SELECT country, count(DISTINCT note), pg_catalog.sum(total) AS avg, pg_catalog.count(total), \
              orders.country, orders.note COLLATE \"C\" FROM orders \
              GROUP BY country, orders.note COLLATE \"C\" \
              ORDER BY orders.country ASC NULLS LAST, orders.note COLLATE \"C\" ASC NULLS LAST"),
            ("SELECT country, count(DISTINCT id) FROM orders GROUP BY country",
             "SELECT country, count(DISTINCT id), orders.country, orders.id FROM orders \
              GROUP BY country, orders.id ORDER BY orders.country ASC NULLS LAST, orders.id ASC NULLS LAST"),
        ] {
            assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
        }
    }

    #[test]
    fn the_shards_rows_merge_in_their_order() {
        let sql = "SELECT note FROM orders ORDER BY id";
        let types = [TEXT_OID, INT8_OID];
        let shards = [
            shard(&types, &["b,2", "c,9", "e,10"]),
            shard(&types, &[]),
            shard(&types, &["a,-1", "d,9"]),
        ];
        let rows = ["T ", "D a", "D b", "D c", "D d", "D e", "C SELECT 5"];
        assert_eq!(merged(sql, &shards), rows);
    }

    #[test]
    fn rows_merge_by_every_column_they_are_sorted_by() {
        let sql = "SELECT id FROM orders ORDER BY total DESC, note NULLS FIRST";
        let types = [INT8_OID, NUMERIC_OID, TEXT_OID];
        let shards = [
            shard(
                &types,
                &["1,NULL,x", "2,10.50,NULL", "3,10.5,b", "4,-0.5,a"],
            ),
            shard(
                &types,
                &["5,NaN,a", "6,10.5,B", "7,9,a", "8,-0.50,a", "9,-2,a"],
            ),
        ];
        let rows = [1, 5, 2, 6, 3, 7, 4, 8, 9].map(|id| format!("D {id}"));
        assert_eq!(merged(sql, &shards)[1..=9], rows);
    }

    #[test]
    fn floats_and_times_merge_by_their_bytes() {
        // What a shard sends of a value it sorts by: the hex of its bytes.
        let float = |id: i64, score: f64| format!("{id},{:016x}", score.to_bits());
        let time = |id: i64, micros: i64| format!("{id},{micros:016x}");
        let day = |id: i64, days: i32| format!("{id},{days:08x}");
        let sent = |types: &[i32], rows: &[String]| {
            let rows: Vec<_> = rows.iter().map(String::as_str).collect();
            shard(types, &rows)
        };
        let ids = [INT8_OID, TEXT_OID];

        let sql = "SELECT id FROM orders ORDER BY score";
        let shards = [
            sent(
                &ids,
                &[
                    float(1, f64::NEG_INFINITY),
                    float(2, 9.0),
                    float(3, 1e20),
                    float(4, f64::NAN),
                    "5,NULL".into(),
                ],
            ),
            sent(
                &ids,
                &[
                    float(6, -1.5),
                    float(7, 10.0),
                    float(8, f64::INFINITY),
                    float(9, f64::NAN),
                ],
            ),
        ];
        let rows = [1, 6, 2, 7, 3, 8, 4, 9, 5].map(|id| format!("D {id}"));
        assert_eq!(merged(sql, &shards)[1..=9], rows);

        // Microseconds since 2000, the last of which is infinity.
        let sql = "SELECT id FROM orders ORDER BY placed DESC";
        let shards = [
            sent(&ids, &[time(1, i64::MAX), time(2, 800_000_000_500_000)]),
            sent(
                &ids,
                &["3,NULL".into(), time(4, 800_000_000_500_001), time(5, -5)],
            ),
        ];
        let rows = [3, 1, 4, 2, 5].map(|id| format!("D {id}"));
        assert_eq!(merged(sql, &shards)[1..=5], rows);

        // Days since 2000.
        let sql = "SELECT id FROM orders ORDER BY day";
        let shards = [
            sent(&ids, &[day(1, -366), day(2, 1)]),
            sent(&ids, &[day(3, -1), day(4, 0), day(5, i32::MAX)]),
        ];
        let rows = [1, 3, 4, 2, 5].map(|id| format!("D {id}"));
        assert_eq!(merged(sql, &shards)[1..=5], rows);

        // Floats that a session may write the same are two groups, and
        // zero is one, whatever its sign.
        let sql = "SELECT score, count(*) FROM orders GROUP BY score";
        let types = [FLOAT8_OID, INT8_OID, TEXT_OID];
        let group = |score: f64, said: &str| format!("{said},1,{:016x}", score.to_bits());
        let shards = [
            sent(&types, &[group(-0.0, "-0"), group(0.3, "0.3")]),
            sent(&types, &[group(0.0, "0"), group(0.1 + 0.2, "0.3")]),
        ];
        let groups = ["D -0,2", "D 0.3,1", "D 0.3,1"];
        assert_eq!(merged(sql, &shards)[1..=3], groups);

        // What isn't the hex of a value's bytes doesn't merge.
        let sql = "SELECT id FROM orders ORDER BY score";
        let shards = [1, 2].map(|id| sent(&ids, &[format!("{id},1.5")]));
        assert_eq!(merged(sql, &shards), ["T ", "E 08P01"]);
    }

    #[test]
    fn rows_skip_the_offset_and_stop_at_the_limit() {
        let sql = "SELECT id FROM orders ORDER BY id LIMIT 3 OFFSET 2";
        let types = [INT8_OID, INT8_OID];
        let shards = [
            shard(&types, &["1,1", "4,4", "5,5", "8,8", "9,9"]),
            shard(&types, &["2,2", "3,3", "6,6", "7,7", "10,10"]),
        ];
        assert_eq!(
            merged(sql, &shards),
            ["T ", "D 3", "D 4", "D 5", "C SELECT 3"]
        );
    }

    #[test]
    fn the_rows_of_a_group_become_one() {
        let sql = "SELECT country, count(*), sum(total), min(score), max(score), country + 1 \
                   FROM orders GROUP BY country ORDER BY country DESC";
        let types = [
            INT4_OID,
            INT8_OID,
            NUMERIC_OID,
            FLOAT8_OID,
            FLOAT8_OID,
            INT4_OID,
            INT4_OID,
        ];
        let shards = [
            shard(
                &types,
                &[
                    "NULL,1,5,1,1,NULL,NULL",
                    "7,2,1.5,-1,4,8,7",
                    "3,1,NULL,NULL,NULL,4,3",
                ],
            ),
            shard(&types, &["7,3,0.25,0,9,8,7", "5,1,2,2,2,6,5"]),
            shard(
                &types,
                &[
                    "NULL,2,1,0.5,3,NULL,NULL",
                    "7,1,1,-2,2,8,7",
                    "3,4,9,6,7,4,3",
                ],
            ),
        ];
        let groups = [
            "T ",
            "D NULL,3,6,0.5,3,NULL",
            "D 7,6,2.75,-2,9,8",
            "D 5,1,2,2,2,6",
            "D 3,5,9,6,7,4",
            "C SELECT 4",
        ];
        assert_eq!(merged(sql, &shards), groups);
    }

    #[test]
    fn a_count_distinct_counts_each_value_of_a_group_once() {
        let sql =
            "SELECT country, count(DISTINCT note), count(DISTINCT note) FILTER (WHERE id > 5), \
                   count(*) FROM orders GROUP BY country";
        let types = [INT4_OID, INT8_OID, INT8_OID, INT8_OID, INT4_OID, TEXT_OID];
        // Each shard's groups of (country, note), with a 0 for a NULL note
        // and for a note the FILTER leaves out.
        let shards = [
            shard(
                &types,
                &[
                    "1,1,1,2,1,a",
                    "1,1,0,1,1,b",
                    "1,0,0,3,1,NULL",
                    "2,1,0,1,2,a",
                ],
            ),
            shard(&types, &["1,1,0,4,1,a", "1,1,1,1,1,c", "3,0,0,2,3,NULL"]),
        ];
        let groups = ["T ", "D 1,3,2,11", "D 2,1,0,1", "D 3,0,0,2", "C SELECT 3"];
        assert_eq!(merged(sql, &shards), groups);
    }

    #[test]
    fn a_limit_and_an_offset_that_are_parameters_are_the_binds() {
        let sql = "SELECT id FROM orders ORDER BY id LIMIT $1 OFFSET $2";
        let types = [INT8_OID, INT8_OID];
        let shards = [
            shard(&types, &["1,1", "4,4", "5,5", "8,8", "9,9"]),
            shard(&types, &["2,2", "3,3", "6,6", "7,7", "10,10"]),
        ];
        let text = |value: &str| (0, Some(value.as_bytes().to_vec()));
        let binary = |value: &[u8]| (1, Some(value.to_vec()));
        for (bound, rows) in [
            ([text("3"), text("2")], &[3, 4, 5][..]),
            (
                [binary(&3i64.to_be_bytes()), binary(&2i32.to_be_bytes())],
                &[3, 4, 5],
            ),
            // NULL is no LIMIT, or no OFFSET.
            ([binary(&3i64.to_be_bytes()), (0, None)], &[1, 2, 3]),
            ([(0, None), text("8")], &[9, 10]),
            ([text("0"), text("1")], &[]),
        ] {
            let mut params = BindParams::default();
            for (format, value) in bound {
                params.push(format, value);
            }
            let mut reply = vec!["T ".to_string()];
            reply.extend(rows.iter().map(|id| format!("D {id}")));
            reply.push(format!("C SELECT {}", rows.len()));
            // As a Parse declares them.
            let bind = (&params, &[INT8_OID, INT4_OID][..]);
            assert_eq!(
                merged_with(sql, &shards, usize::MAX, bind),
                reply,
                "{params:?}"
            );
        }
    }

    #[test]
    fn each_shard_fails_a_negative_limit_or_offset_as_postgres_does() {
        let sorted = "SELECT id, orders.id FROM orders ORDER BY orders.id ASC NULLS LAST";
        let offset = "OFFSET CASE WHEN $2::int8 >= 0 THEN 0 ELSE $2::int8 END";
        for (sql, shard) in [
            (
                "SELECT id FROM orders ORDER BY id LIMIT $1 OFFSET $2",
                format!(
                    "{sorted} LIMIT CASE WHEN $1::int8 >= 0 THEN $1::int8 + \
                     LEAST($2::int8, 9223372036854775807 - $1::int8) ELSE $1::int8 END {offset}"
                ),
            ),
            (
                "SELECT id FROM orders ORDER BY id LIMIT -1",
                format!("{sorted} LIMIT -1"),
            ),
            (
                "SELECT id FROM orders ORDER BY id OFFSET $2",
                format!("{sorted} {offset}"),
            ),
            (
                "SELECT id FROM orders ORDER BY id LIMIT 3 OFFSET $2",
                format!(
                    "{sorted} LIMIT CASE WHEN 3 >= 0 THEN 3 + \
                     LEAST($2::int8, 9223372036854775807 - 3) ELSE 3 END {offset}"
                ),
            ),
            // Each shard sends all its groups until pgcat has them all.
            (
                "SELECT country, count(*) FROM orders GROUP BY country \
                 ORDER BY count(*) DESC LIMIT $1",
                "SELECT country, count(*), count(*), orders.country FROM orders GROUP BY country \
                 ORDER BY orders.country ASC NULLS LAST \
                 LIMIT CASE WHEN $1::int8 >= 0 THEN NULL ELSE $1::int8 END"
                    .to_string(),
            ),
        ] {
            assert_eq!(shard_runs(sql), Some(shard), "{sql}");
        }
        // Until the Bind says it, the OFFSET may be any.
        let fetch = |sql| plan_of(sql).unwrap().fetch(5);
        assert_eq!(
            fetch("SELECT id FROM orders ORDER BY id LIMIT $1 OFFSET 2"),
            7
        );
        assert_eq!(
            fetch("SELECT id FROM orders ORDER BY id LIMIT 9 OFFSET $1"),
            0
        );
    }

    #[test]
    fn groups_skip_the_offset_and_stop_at_the_limit() {
        let sql = "SELECT note, count(*) FROM orders GROUP BY note, country \
                   ORDER BY note LIMIT 2 OFFSET 1";
        let types = [TEXT_OID, INT8_OID, TEXT_OID, INT4_OID];
        let shards = [
            shard(&types, &["a,1,a,1", "a,1,a,2", "b,1,b,1"]),
            shard(&types, &["a,2,a,2", "b,5,b,1", "c,1,c,1"]),
        ];
        assert_eq!(merged(sql, &shards), ["T ", "D a,3", "D b,6", "C SELECT 2"]);
    }

    #[test]
    fn binary_values_merge() {
        let sql = "SELECT count(*) FROM orders GROUP BY id";
        let field = |format| FieldDescription {
            name: "column".into(),
            table_oid: 0,
            column_id: 0,
            type_oid: INT8_OID,
            type_size: 8,
            type_modifier: -1,
            format,
        };
        let shard = |ids: &[i64]| {
            let mut reply = shard(&[], &[]);
            reply[0] = BytesMut::from(&RowDescription {
                fields: vec![field(1), field(1)],
            });
            let binary = |id: &i64| Some(id.to_be_bytes().to_vec().into());
            let rows = ids.iter().map(|id| DataRow {
                values: vec![binary(&2), binary(id)],
            });
            reply.splice(1..1, rows.map(|row| BytesMut::from(&row)));
            reply
        };
        let shards = [shard(&[-300, 2, 256]), shard(&[-2, 2, 255])];

        let plan = Plan::Sorted(Arc::new(plan_of(sql).unwrap()));
        let mut gather = Gather::new(plan, &[1], true).unwrap();
        let mut shards: Vec<_> = shards.iter().map(|shard| shard.iter()).collect();
        let mut counts = vec![];
        while let Some(shard) = gather.waits(shards.len()) {
            let reply = gather.reply(shards[shard].next().unwrap()).unwrap();
            for message in crate::messages::split_messages(&reply).unwrap() {
                if let Ok(row) = DataRow::try_from(&message[..]) {
                    counts.push(row.values[0].as_deref().map(<[u8]>::to_vec));
                }
            }
        }
        let count = |count: i64| Some(count.to_be_bytes().to_vec());
        assert_eq!(counts, [2, 2, 4, 2, 2].map(count));
    }

    #[test]
    fn a_shards_error_ends_the_merge() {
        let sql = "SELECT id FROM orders ORDER BY id";
        let types = [INT8_OID, INT8_OID];
        let shards = [
            shard(&types, &["1,1", "3,3"]),
            failure("57014"),
            shard(&types, &["2,2"]),
        ];
        assert_eq!(merged(sql, &shards), ["T ", "E 57014"]);
    }

    #[test]
    fn columns_of_other_types_than_the_schema_said_do_not_merge() {
        let sql = "SELECT id FROM orders ORDER BY id";
        let shards = [shard(&[INT8_OID, TEXT_OID], &["1,1"])];
        assert_eq!(merged(sql, &shards), ["E 0A000"]);

        let sql = "SELECT max(total) FROM orders GROUP BY id";
        let shards = [shard(&[TEXT_OID, INT8_OID], &["1,1"])];
        assert_eq!(merged(sql, &shards), ["E 0A000"]);

        // A row that isn't of the columns described.
        let sql = "SELECT id FROM orders ORDER BY id";
        let mut reply = shard(&[INT8_OID, INT8_OID], &[]);
        reply.insert(1, shard(&[INT8_OID], &["1"]).remove(1));
        assert_eq!(merged(sql, &[reply]), ["T ", "E 08P01"]);
    }

    #[test]
    fn numbers_of_any_length_merge() {
        let sql = "SELECT id FROM orders ORDER BY total";
        let types = [INT8_OID, NUMERIC_OID];
        let long = "1".to_string() + &"0".repeat(40);
        let (most, least) = (format!("5,{long}"), format!("1,-{long}"));
        let shards = [
            shard(
                &types,
                &[&least, "2,-0.5", "3,0.0000000001", "4,1.5", &most],
            ),
            shard(&types, &["6,-2", "7,0", "8,1.50", "9,5", "10,12"]),
        ];
        let rows = [1, 6, 2, 7, 3, 4, 8, 9, 10, 5].map(|id| format!("D {id}"));
        assert_eq!(merged(sql, &shards)[1..=10], rows);

        let sql = "SELECT id FROM orders ORDER BY total DESC";
        let shards = [
            shard(&types, &["1,NaN", "2,Infinity", "3,00.10"]),
            shard(&types, &["4,NaN", "5,0.1", "6,-0.0", "7,-Infinity"]),
        ];
        let rows = [1, 4, 2, 3, 5, 6, 7].map(|id| format!("D {id}"));
        assert_eq!(merged(sql, &shards)[1..=7], rows);
    }

    #[test]
    fn a_shard_sends_the_rows_the_client_fetches_and_those_it_skips() {
        let fetch = |sql: &str, rows: i32| plan_of(sql).unwrap().fetch(rows);
        assert_eq!(fetch("SELECT id FROM orders ORDER BY id", 5), 5);
        assert_eq!(fetch("SELECT id FROM orders ORDER BY id OFFSET 3", 5), 8);
        // All of them, when the client fetches all, or more than a shard
        // counts to.
        assert_eq!(fetch("SELECT id FROM orders ORDER BY id OFFSET 3", 0), 0);
        assert_eq!(fetch("SELECT id FROM orders ORDER BY id OFFSET 3", -1), 0);
        assert_eq!(
            fetch("SELECT id FROM orders ORDER BY id OFFSET 3", i32::MAX),
            0
        );
    }

    #[test]
    fn order_by_collate_c_and_posix_merge() {
        for (sql, shard) in [
            (
                "SELECT id FROM orders ORDER BY note COLLATE \"C\"",
                "SELECT id, orders.note FROM orders ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST",
            ),
            (
                "SELECT id FROM orders ORDER BY note COLLATE \"POSIX\" DESC NULLS LAST",
                "SELECT id, orders.note FROM orders ORDER BY orders.note COLLATE \"C\" DESC NULLS LAST",
            ),
            (
                "SELECT id FROM orders ORDER BY note COLLATE pg_catalog.\"C\"",
                "SELECT id, orders.note FROM orders ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST",
            ),
            (
                "SELECT note COLLATE \"C\" AS n FROM orders ORDER BY n",
                "SELECT note COLLATE \"C\" AS n, orders.note FROM orders ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST",
            ),
            (
                "SELECT note COLLATE \"C\" FROM orders ORDER BY 1",
                "SELECT note COLLATE \"C\", orders.note FROM orders ORDER BY orders.note COLLATE \"C\" ASC NULLS LAST",
            ),
            (
                "SELECT note, count(*) FROM orders GROUP BY note ORDER BY note COLLATE \"C\" DESC",
                "SELECT note, count(*), orders.note FROM orders GROUP BY note ORDER BY orders.note COLLATE \"C\" DESC NULLS FIRST",
            ),
        ] {
            assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
        }

        // Other collations, or COLLATE on a non-text column, don't merge.
        for sql in [
            "SELECT id FROM orders ORDER BY note COLLATE \"default\"",
            "SELECT id FROM orders ORDER BY note COLLATE \"en_US.utf8\"",
            "SELECT id FROM orders ORDER BY id COLLATE \"C\"",
            "SELECT note COLLATE \"en_US.utf8\" AS n FROM orders ORDER BY n",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
        }
    }

    #[test]
    fn plan_whole_merges_aggregates_and_expressions() {
        let plan_sql = |sql: &str| {
            let Statement::SelectStmt(select) = &sql::parse(sql).unwrap()[0] else {
                panic!("{sql}");
            };
            plan_whole(select, &schema())
        };

        // Aggregate + arithmetic expression ORDER BY with LIMIT + OFFSET.
        let sql = "SELECT id, count(*) AS n, avg(total) AS a FROM orders GROUP BY id ORDER BY count(*) + 1 DESC, id ASC LIMIT 2 OFFSET 1";
        let plan = plan_sql(sql).expect("plan_whole");
        assert_eq!(plan.keys.len(), 2);
        assert_eq!(plan.keys[0].type_oid, 0); // dynamic integer/numeric expression
        assert_eq!(plan.keys[1].type_oid, INT8_OID);

        // Merge with dynamic type_oid == 0 (INT8 from shard RowDescription).
        let types = [INT8_OID, INT8_OID, NUMERIC_OID, INT8_OID, INT8_OID];
        let shards = [
            shard(&types, &["10,5,2.5,6,10", "30,1,1.0,2,30"]),
            shard(&types, &["20,4,3.0,5,20", "40,1,9.0,2,40"]),
        ];
        let mut gather = Gather::new(Plan::Sorted(Arc::new(plan)), &[], true).unwrap();
        let mut iters: Vec<_> = shards.iter().map(|s| s.iter()).collect();
        let mut reply = BytesMut::new();
        while let Some(s) = gather.waits(iters.len()) {
            reply.put(gather.reply(iters[s].next().unwrap()).unwrap());
        }
        reply.put(gather.end());
        // Sorted by (n+1 DESC, id ASC): 10(6), 20(5), 30(2), 40(2); OFFSET 1 LIMIT 2 -> 20, 30.
        assert_eq!(
            said(&reply),
            ["T ", "D 20,4,3.0", "D 30,1,1.0", "C SELECT 2"]
        );
    }

    #[test]
    fn each_shard_sums_and_counts_the_values_of_an_avg() {
        for (sql, shard) in [
            (
                "SELECT country, avg(total) FROM orders GROUP BY country",
                "SELECT country, pg_catalog.sum(total) AS avg, pg_catalog.count(total), \
                 orders.country FROM orders GROUP BY country ORDER BY orders.country ASC NULLS LAST",
            ),
            // Without a GROUP BY, all the rows are one group.
            (
                "SELECT avg(score) AS mean, count(*), pg_catalog.avg(id) FILTER (WHERE id > 5) \
                 FROM orders",
                "SELECT pg_catalog.sum(score) AS mean, count(*), \
                 pg_catalog.sum(id) FILTER (WHERE id > 5) AS avg, pg_catalog.count(score), \
                 pg_catalog.count(id) FILTER (WHERE id > 5) FROM orders",
            ),
            (
                "SELECT max(score), 1 FROM orders LIMIT 1",
                "SELECT max(score), 1 FROM orders LIMIT 1",
            ),
            // Postgres adds reals up as float8s for their avg.
            (
                "SELECT avg(weight) FILTER (WHERE id > 5) FROM orders",
                "SELECT pg_catalog.sum(weight::double precision) FILTER (WHERE id > 5) AS avg, \
                 pg_catalog.count(weight) FILTER (WHERE id > 5) FROM orders",
            ),
        ] {
            assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
        }

        for sql in [
            "SELECT avg(total + 1) FROM orders",
            "SELECT avg(DISTINCT total) FROM orders",
            "SELECT avg(note) FROM orders",
            "SELECT country, avg(total) OVER () FROM orders GROUP BY country",
            "SELECT lower(note), count(*) FROM orders",
            "SELECT avg(score) + 1 FROM orders",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
        }
    }

    #[test]
    fn each_shard_sends_the_bytes_of_a_min_or_max_of_a_time() {
        // In hex, after the SELECT's own columns and before the keys.
        let sql = "SELECT country, min(day), max(placed) FILTER (WHERE id > 5), min(note) \
                   FROM orders GROUP BY country";
        let shard = "SELECT country, min(day), max(placed) FILTER (WHERE id > 5), min(note COLLATE \"C\"), \
                     pg_catalog.encode(pg_catalog.date_send(min(day)), 'hex'), \
                     pg_catalog.encode(pg_catalog.timestamptz_send(max(placed) FILTER (WHERE id > 5)), 'hex'), \
                     orders.country FROM orders GROUP BY country ORDER BY orders.country ASC NULLS LAST";
        assert_eq!(shard_runs(sql).as_deref(), Some(shard));
        // Each shard picks text by its bytes, as pgcat does.
        let sql = "SELECT country, max(note) FROM orders GROUP BY country";
        let shard =
            "SELECT country, max(note COLLATE \"C\"), orders.country FROM orders GROUP BY country \
                     ORDER BY orders.country ASC NULLS LAST";
        assert_eq!(shard_runs(sql).as_deref(), Some(shard));

        // pgcat compares numbers only, once the groups are whole.
        for sql in [
            "SELECT country, max(placed) FROM orders GROUP BY country ORDER BY max(placed)",
            "SELECT country, min(note) FROM orders GROUP BY country ORDER BY 2 DESC",
            "SELECT country FROM orders GROUP BY country HAVING max(placed) > '2026-01-01'",
            "SELECT country FROM orders GROUP BY country HAVING min(note) > 'a'",
            "SELECT country FROM orders GROUP BY country HAVING max(note) > min(note)",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_min_or_max_of_a_time_is_the_one_of_the_least_or_greatest_bytes() {
        // Days since 2000: -1, 1, before Christ, and the infinities, whose
        // text sorts otherwise. Text is byte by byte.
        let sql = "SELECT country, min(day), max(day), max(note) FROM orders GROUP BY country";
        let types = [
            INT4_OID, DATE_OID, DATE_OID, TEXT_OID, TEXT_OID, TEXT_OID, INT4_OID,
        ];
        let shards = [
            shard(
                &types,
                &[
                    "1,1999-12-31,1999-12-31,Zurich,ffffffff,ffffffff,1",
                    "2,NULL,NULL,NULL,NULL,NULL,2",
                    "3,-infinity,infinity,a,80000000,7fffffff,3",
                ],
            ),
            shard(
                &types,
                &[
                    "1,2000-01-02,2000-01-02,Zürich,00000001,00000001,1",
                    "2,0044-03-15 BC,0044-03-15 BC,B,fff49d7b,fff49d7b,2",
                    "3,0001-01-01,0001-01-01,b,fff4dbf9,fff4dbf9,3",
                ],
            ),
        ];
        let groups = [
            "T ",
            "D 1,1999-12-31,2000-01-02,Zürich",
            "D 2,0044-03-15 BC,0044-03-15 BC,B",
            "D 3,-infinity,infinity,b",
            "C SELECT 3",
        ];
        assert_eq!(merged(sql, &shards), groups);

        // Without a GROUP BY, all the rows are one group.
        let sql = "SELECT max(placed), count(*) FROM orders";
        let types = [TIMESTAMPTZ_OID, INT8_OID, TEXT_OID];
        let shards = [
            shard(&types, &["2026-11-01 01:30:00-07,2,000302319a915200"]),
            shard(&types, &["2026-11-01 01:10:00-08,1,00030232299e6a00"]),
            shard(&types, &["NULL,0,NULL"]),
        ];
        let rows = ["T ", "D 2026-11-01 01:10:00-08,3", "C SELECT 1"];
        assert_eq!(merged(sql, &shards), rows);
    }

    #[test]
    fn an_avg_is_the_groups_sum_divided_by_its_count() {
        // Postgres's avg of 1.5, 2 and 0 and of 5 and 0, of none, of 4 and 6.
        let sql = "SELECT country, avg(total) FROM orders GROUP BY country";
        let types = [INT4_OID, NUMERIC_OID, INT8_OID, INT4_OID];
        let shards = [
            shard(&types, &["1,3.5,2,1", "2,NULL,0,2", "3,5,1,3"]),
            shard(&types, &["1,0,1,1", "3,0,1,3", "4,10,2,4"]),
        ];
        let groups = [
            "T ",
            "D 1,1.16666666666666666667",
            "D 2,NULL",
            "D 3,2.5000000000000000",
            "D 4,5.0000000000000000",
            "C SELECT 4",
        ];
        assert_eq!(merged(sql, &shards), groups);

        // A float's avg is a float.
        let sql = "SELECT avg(score) FROM orders";
        let types = [FLOAT8_OID, INT8_OID];
        let shards = [shard(&types, &["3.5,2"]), shard(&types, &["0.5,1"])];
        assert_eq!(
            merged(sql, &shards),
            ["T ", "D 1.3333333333333333", "C SELECT 1"]
        );

        // Of no rows, it's NULL.
        let shards = [shard(&types, &["NULL,0"]), shard(&types, &["NULL,0"])];
        assert_eq!(merged(sql, &shards), ["T ", "D NULL", "C SELECT 1"]);
    }

    #[test]
    fn each_shard_sends_what_a_having_or_an_order_by_aggregates_compare() {
        for (sql, shard) in [
            // After the SELECT's own: what pgcat sorts by, then each side
            // of each comparison. No HAVING, and no LIMIT.
            (
                "SELECT country, count(*) FROM orders GROUP BY country \
                 HAVING count(*) > 1 ORDER BY count(*) DESC, country LIMIT 2",
                "SELECT country, count(*), count(*), country, count(*), 1, orders.country \
                 FROM orders GROUP BY country ORDER BY orders.country ASC NULLS LAST",
            ),
            (
                "SELECT country, count(*) AS n FROM orders GROUP BY country ORDER BY n",
                "SELECT country, count(*) AS n, count(*), orders.country FROM orders \
                 GROUP BY country ORDER BY orders.country ASC NULLS LAST",
            ),
            (
                "SELECT country FROM orders GROUP BY country HAVING $1 <= avg(total) AND max(id) <> 3",
                "SELECT country, $1, pg_catalog.sum(total) AS avg, max(id), 3, \
                 pg_catalog.count(total), orders.country FROM orders GROUP BY country \
                 ORDER BY orders.country ASC NULLS LAST",
            ),
            (
                "SELECT country FROM orders GROUP BY country HAVING max(id) > $1::numeric",
                "SELECT country, max(id), $1::numeric, orders.country FROM orders \
                 GROUP BY country ORDER BY orders.country ASC NULLS LAST",
            ),
            (
                "SELECT count(*) FROM orders HAVING count(*) > 5",
                "SELECT count(*), count(*), 5 FROM orders",
            ),
            (
                "SELECT count(*) FROM orders ORDER BY 1",
                "SELECT count(*), count(*) FROM orders",
            ),
            // NOT, OR and IS [NOT] NULL: each value once in the order said.
            (
                "SELECT country, count(*) FROM orders GROUP BY country HAVING NOT count(*) > 1",
                "SELECT country, count(*), count(*), 1, orders.country FROM orders \
                 GROUP BY country ORDER BY orders.country ASC NULLS LAST",
            ),
            (
                "SELECT country FROM orders GROUP BY country \
                 HAVING max(id) > 1 OR NOT (max(score) IS NOT NULL AND min(note) IS NULL)",
                "SELECT country, max(id), 1, max(score), min(note COLLATE \"C\"), orders.country \
                 FROM orders \
                 GROUP BY country ORDER BY orders.country ASC NULLS LAST",
            ),
            (
                "SELECT country, count(*) FROM orders GROUP BY country ORDER BY 2",
                "SELECT country, count(*), count(*), orders.country FROM orders \
                 GROUP BY country ORDER BY orders.country ASC NULLS LAST",
            ),
        ] {
            assert_eq!(shard_runs(sql).as_deref(), Some(shard), "{sql}");
        }

        for sql in [
            // Of what isn't an aggregate or a key of the groups.
            "SELECT country, count(*) FROM orders GROUP BY country ORDER BY id",
            "SELECT country, count(*) FROM orders GROUP BY country ORDER BY country + 1",
            "SELECT country, count(*) FROM orders GROUP BY country ORDER BY max(placed)",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) > id",
            // Of no number, or not a comparison, AND, OR, NOT or IS [NOT] NULL.
            "SELECT country, count(*) FROM orders GROUP BY country HAVING 1 < 2",
            "SELECT note, count(*) FROM orders GROUP BY note HAVING note > 'a'",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) > 1 OR true",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING NOT count(*) > id",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING (count(*) > 1) IS TRUE",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING max(id) IS NULL OR id > 1",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING id IS NULL",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING (SELECT 1) IS NULL",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING max(id) + 1 IS NULL",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) + 1 > 1",
            "SELECT country, count(*) FROM orders GROUP BY country HAVING count(*) IN (1, 2)",
            // Sorted as the database's collation has it.
            "SELECT note, count(*) FROM orders GROUP BY note ORDER BY count(*), note COLLATE \"de-DE\"",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
        }
    }

    #[test]
    fn pgcat_holds_the_groups_it_sorts_in_its_memory() {
        // Each group's row is 5 values of 1 byte and their 5 lengths: 25
        // bytes. All 4 groups are more than 80.
        let sql = "SELECT country, count(*) FROM orders GROUP BY country \
                   ORDER BY count(*) DESC, country";
        let types = [INT4_OID, INT8_OID, INT8_OID, INT4_OID, INT4_OID];
        let rows = ["1,1,1,1,1", "2,3,3,2,2", "3,2,2,3,3", "4,1,1,4,4"];
        let shards = [shard(&types, &rows)];
        assert_eq!(merged_in(sql, &shards, 80), ["T ", "E 54000"]);
        assert_eq!(merged_in(sql, &shards, 100).len(), 6);

        // With a LIMIT, pgcat only holds the best few.
        let sql = format!("{sql} LIMIT 1");
        assert_eq!(merged_in(&sql, &shards, 80), ["T ", "D 2,3", "C SELECT 1"]);
    }

    #[test]
    fn pgcat_holds_the_counted_groups_it_sorts_in_its_memory() {
        let sql = "SELECT country, count(DISTINCT note) FROM orders GROUP BY country \
                   ORDER BY count(DISTINCT note) DESC, country";
        // The shard sends groups of (country, note); pgcat holds the 4
        // groups of a country, more than 80 bytes in all.
        let types = [INT4_OID, INT8_OID, INT8_OID, INT4_OID, INT4_OID, TEXT_OID];
        let rows = [
            "1,1,1,1,1,a",
            "2,1,1,2,2,a",
            "2,1,1,2,2,b",
            "2,1,1,2,2,c",
            "3,1,1,3,3,a",
            "3,1,1,3,3,b",
            "4,1,1,4,4,a",
        ];
        let shards = [shard(&types, &rows)];
        assert_eq!(merged_in(sql, &shards, 80), ["T ", "E 54000"]);
        let groups = ["T ", "D 2,3", "D 3,2", "D 1,1", "D 4,1", "C SELECT 4"];
        assert_eq!(merged_in(sql, &shards, 200), groups);

        // With a LIMIT, pgcat only holds the best few.
        let sql = format!("{sql} LIMIT 1");
        assert_eq!(merged_in(&sql, &shards, 80), ["T ", "D 2,3", "C SELECT 1"]);
    }

    #[test]
    fn pgcat_keeps_the_groups_a_having_holds_for_and_sorts_them_whole() {
        // The groups 1, 2, 3, 4, 5 have 3, 1, 5, 2 and 3 rows: HAVING
        // keeps 1, 3, 4 and 5. Sorted, 3 is first, then 1 and 5 by
        // country, then 4. The OFFSET skips 3.
        let sql = "SELECT country, count(*) FROM orders GROUP BY country \
                   HAVING count(*) > 1 ORDER BY count(*) DESC, country LIMIT 2 OFFSET 1";
        let types = [
            INT4_OID, INT8_OID, INT8_OID, INT4_OID, INT8_OID, INT4_OID, INT4_OID,
        ];
        let shards = [
            shard(&types, &["1,2,2,1,2,1,1", "2,1,1,2,1,1,2", "3,1,1,3,1,1,3"]),
            shard(
                &types,
                &[
                    "1,1,1,1,1,1,1",
                    "3,4,4,3,4,1,3",
                    "4,2,2,4,2,1,4",
                    "5,3,3,5,3,1,5",
                ],
            ),
        ];
        assert_eq!(merged(sql, &shards), ["T ", "D 1,3", "D 5,3", "C SELECT 2"]);

        // A NULL is never greater.
        let sql = "SELECT country FROM orders GROUP BY country HAVING max(id) > 1";
        let types = [INT4_OID, INT8_OID, INT4_OID, INT4_OID];
        let shards = [
            shard(&types, &["1,NULL,1,1", "2,5,1,2"]),
            shard(&types, &["1,NULL,1,1"]),
        ];
        assert_eq!(merged(sql, &shards), ["T ", "D 2", "C SELECT 1"]);

        // Nor is its NOT; but an OR of it and a true is true.
        let types = [INT4_OID, INT8_OID, INT4_OID, INT8_OID, INT4_OID];
        let shards = [
            shard(&types, &["1,NULL,1,NULL,1", "2,5,1,5,2", "3,0,1,0,3"]),
            shard(&types, &["1,NULL,1,NULL,1"]),
        ];
        for (having, kept) in [
            (
                "NOT max(id) > 1 AND max(id) IS NOT NULL",
                vec!["D 3", "C SELECT 1"],
            ),
            (
                "NOT max(id) > 1 OR max(id) IS NOT NULL",
                vec!["D 2", "D 3", "C SELECT 2"],
            ),
            (
                "max(id) > 1 OR max(id) IS NULL",
                vec!["D 1", "D 2", "C SELECT 2"],
            ),
            (
                "NOT (max(id) > 1 OR max(id) IS NULL)",
                vec!["D 3", "C SELECT 1"],
            ),
        ] {
            let sql = format!("SELECT country FROM orders GROUP BY country HAVING {having}");
            assert_eq!(merged(&sql, &shards)[1..], kept[..], "{having}");
        }
    }

    #[test]
    fn plain_distinct_merges() {
        for sql in [
            "SELECT DISTINCT country FROM orders",
            "SELECT DISTINCT note FROM orders ORDER BY note DESC NULLS FIRST LIMIT 4",
            "SELECT DISTINCT country, note FROM orders ORDER BY country ASC LIMIT 5 OFFSET 2",
            "SELECT DISTINCT lower(note) FROM orders",
            "SELECT DISTINCT score FROM orders",
        ] {
            assert!(shard_runs(sql).is_some(), "{sql}");
        }

        for sql in [
            "SELECT DISTINCT * FROM orders",
            "SELECT DISTINCT tags FROM orders",
            "SELECT DISTINCT country FROM orders ORDER BY id",
            "SELECT DISTINCT ON (country) * FROM orders ORDER BY country",
            "SELECT DISTINCT count(*) FROM orders GROUP BY country",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
        }

        // Duplicate values across shards collapse, including NULLs.
        let sql = "SELECT DISTINCT country FROM orders ORDER BY country ASC NULLS LAST";
        let types = [INT4_OID, INT4_OID];
        let shards = [
            shard(&types, &["1,1", "2,2", "NULL,NULL"]),
            shard(&types, &["2,2", "3,3", "NULL,NULL"]),
        ];
        assert_eq!(
            merged(sql, &shards),
            ["T ", "D 1", "D 2", "D 3", "D NULL", "C SELECT 4"]
        );

        // Floats with opposite-signed zero collapse into one distinct row.
        let sql = "SELECT DISTINCT score FROM orders";
        let types = [FLOAT8_OID, TEXT_OID];
        let row = |score: f64, said: &str| format!("{said},{:016x}", score.to_bits());
        let shards = [
            shard(&types, &[&row(-0.0, "-0"), &row(1.5, "1.5")]),
            shard(&types, &[&row(0.0, "0"), &row(1.5, "1.5")]),
        ];
        assert_eq!(merged(sql, &shards), ["T ", "D -0", "D 1.5", "C SELECT 2"]);
    }

    #[test]
    fn order_by_expression_merges() {
        for sql in [
            "SELECT id, score FROM orders ORDER BY score * 2 DESC LIMIT 10",
            "SELECT id, note FROM orders ORDER BY lower(note) COLLATE \"C\" ASC, id ASC LIMIT 10",
            "SELECT id, total * 2 AS doubled FROM orders ORDER BY 2 DESC LIMIT 10",
            "SELECT id, total * 2 AS doubled FROM orders ORDER BY doubled DESC LIMIT 10",
            "SELECT id, country FROM orders ORDER BY coalesce(country, -1) ASC, id ASC LIMIT 10",
            "SELECT id, country FROM orders ORDER BY abs(country - 50) ASC NULLS LAST, id ASC LIMIT 10",
            "SELECT id, country FROM orders ORDER BY CASE WHEN country IS NULL THEN 0 ELSE country END DESC LIMIT 10",
            "SELECT id, note FROM orders ORDER BY lower(note) ASC, id ASC LIMIT 10",
        ] {
            assert!(shard_runs(sql).is_some(), "{sql}");
        }

        for sql in [
            "SELECT id FROM orders ORDER BY random()",
            "SELECT id FROM orders ORDER BY random()::int",
            "SELECT id FROM orders ORDER BY tags",
            "SELECT id FROM orders ORDER BY lower(note) COLLATE \"en_US\"",
            "SELECT id FROM orders ORDER BY (SELECT max(id) FROM orders)",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
        }

        // Dynamic numeric expression sort key merges using RowDescription type.
        let sql =
            "SELECT id, country FROM orders ORDER BY country + 10 DESC NULLS LAST, id ASC LIMIT 3";
        let types = [INT8_OID, INT4_OID, INT4_OID, INT8_OID];
        let shards = [
            shard(&types, &["2,20,30,2", "4,5,15,4"]),
            shard(&types, &["1,20,30,1", "3,10,20,3"]),
        ];
        assert_eq!(
            merged(sql, &shards),
            ["T ", "D 1,20", "D 2,20", "D 3,10", "C SELECT 3"]
        );
    }

    #[test]
    fn distinct_on_without_key_merges() {
        for sql in [
            "SELECT DISTINCT ON (country) country, id, total FROM orders ORDER BY country, total DESC LIMIT 5",
            "SELECT DISTINCT ON (note) note, id FROM orders ORDER BY note, id DESC",
            "SELECT DISTINCT ON (country) country, id FROM orders",
            "SELECT DISTINCT country, coalesce(country, -1) AS ord FROM orders ORDER BY coalesce(country, -1) ASC LIMIT 5 OFFSET 1",
            "SELECT DISTINCT note COLLATE \"C\" AS note, country + 10 AS adj FROM orders ORDER BY adj DESC, note COLLATE \"C\" ASC NULLS LAST LIMIT 5",
        ] {
            assert!(shard_runs(sql).is_some(), "{sql}");
        }

        // ORDER BY prefix must match DISTINCT ON expressions.
        for sql in [
            "SELECT DISTINCT ON (country) country, id FROM orders ORDER BY id, country",
            "SELECT DISTINCT ON (tags) tags, id FROM orders ORDER BY tags",
        ] {
            assert_eq!(shard_runs(sql), None, "{sql}");
        }

        // Overlapping DISTINCT ON key across shards keeps the row winning the full ORDER BY.
        let sql = "SELECT DISTINCT ON (country) country, id, total FROM orders ORDER BY country ASC NULLS LAST, total DESC NULLS FIRST";
        let types = [INT4_OID, INT8_OID, NUMERIC_OID, INT4_OID, NUMERIC_OID];
        let shards = [
            shard(
                &types,
                &["1,10,50,1,50", "2,20,10,2,10", "NULL,30,5,NULL,5"],
            ),
            shard(
                &types,
                &["1,11,90,1,90", "2,21,5,2,5", "NULL,31,15,NULL,15"],
            ),
        ];
        assert_eq!(
            merged(sql, &shards),
            ["T ", "D 1,11,90", "D 2,20,10", "D NULL,31,15", "C SELECT 3"]
        );
    }
}
