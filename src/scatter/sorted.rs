//! A SELECT whose rows every shard sorts, or groups, for pgcat to merge.
//! The shards' replies are read together, and of each shard's rows pgcat
//! holds no more than it has read and not yet sent.
//!
//! `plan` says what each shard runs: the client's SELECT, with the columns
//! it sorts by once more at the end of every row, as values pgcat knows the
//! order of. A `Merge` puts the shards' rows in one order by them, and
//! makes one row of the rows of a group.

mod expr;
mod merge;
mod plan;
#[cfg(test)]
mod tests;

pub use merge::Merge;
pub use plan::{plan, plan_whole};

use super::{Aggregate, Count};
use crate::codec::{
    BOOL_OID, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NUMERIC_OID, TEXT_OID,
    UUID_OID, VARCHAR_OID,
};
use crate::query_router::node;
use crate::sql::{ast, Statement};
use expr::last;

/// Sentinel for an expression whose concrete numeric OID comes from the
/// shards' RowDescription.
const DYNAMIC_OID: i32 = 0;
const DATE_OID: i32 = 1082;
const TIMESTAMP_OID: i32 = 1114;
const TIMESTAMPTZ_OID: i32 = 1184;

fn is_text_oid(type_oid: i32) -> bool {
    matches!(type_oid, TEXT_OID | VARCHAR_OID)
}

fn is_direct_key_oid(type_oid: i32) -> bool {
    matches!(
        type_oid,
        INT2_OID | INT4_OID | INT8_OID | NUMERIC_OID | UUID_OID | BOOL_OID
    )
}

fn is_float_oid(type_oid: i32) -> bool {
    matches!(type_oid, FLOAT4_OID | FLOAT8_OID)
}

fn avg_result_oid(type_oid: i32) -> i32 {
    if type_oid == FLOAT8_OID {
        FLOAT8_OID
    } else {
        NUMERIC_OID
    }
}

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
