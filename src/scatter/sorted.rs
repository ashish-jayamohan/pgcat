//! Plans and merges sorted, grouped, or deduplicated `SELECT` statements across shards.
//!
//! Each shard runs a rewritten `SELECT` that appends sort-key columns at the end of every row
//! in a representation whose order pgcat can compare directly. A [`Merge`] reads the shards'
//! replies together, merges their rows in order, and combines partial groups when needed.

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

/// Sentinel OID for an expression whose concrete numeric type is learned from
/// the shards' `RowDescription`.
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

/// Execution plan for a `SELECT` whose rows are sorted on each shard and merged by pgcat.
#[derive(Debug, PartialEq, Clone)]
pub struct Sorted {
    /// Rewritten `SELECT` executed on every shard, with hidden merge columns appended
    /// after the client's own target list.
    pub statement: Statement,
    /// Sort keys appended at the very end of each shard row, in priority order.
    keys: Vec<Key>,
    /// Per-column combine rules for `GROUP BY`, `DISTINCT`, or `DISTINCT ON`.
    /// Each entry is `Some(agg)` to fold values across shards or `None` when the
    /// column is identical across shards (or kept from the winning row).
    groups: Option<Vec<Option<Aggregate>>>,
    /// Number of initial merged rows skipped before sending results to the client (`OFFSET`).
    offset: Count,
    /// Maximum number of merged rows sent to the client (`u64::MAX` when no `LIMIT` is present).
    pub limit: Count,
    /// Output column indexes that compute `avg`: each shard sends `sum` in that column
    /// and `count` in a hidden column placed after `extras`, in the same order.
    averages: Vec<usize>,
    /// Number of hidden columns appended right after the client's target list to evaluate
    /// post-group `ORDER BY` (`then`) or `HAVING` conditions.
    extras: usize,
    /// Output column indexes for `min`/`max` over date/time types, paired with the column
    /// index holding the hex-encoded binary representation appended after `averages` counts.
    times: Vec<(usize, usize)>,
    /// Output column indexes for `min`/`max` over text types, compared byte-by-byte.
    texts: Vec<usize>,
    /// Post-group sort keys evaluated by pgcat after all groups are combined:
    /// `(column_index, descending, nulls_first)`.
    then: Vec<(usize, bool, bool)>,
    /// `HAVING` predicate evaluated by pgcat on each combined group row.
    having: Option<Condition>,
    /// For `DISTINCT ON (e1, ..., ek)`, the number of leading `keys` that define group
    /// equality; `0` otherwise so all `keys` define group equality.
    distinct_on: usize,
    /// Output column indexes that compute `count(DISTINCT x)` over a single column `x`.
    /// Shards also group by `x` as the final sort key so pgcat counts each distinct `x` once.
    distinct_counts: Vec<usize>,
}

impl Sorted {
    /// Returns the total number of hidden columns appended after the client's target list.
    pub fn keys(&self) -> usize {
        self.extras + self.averages.len() + self.times.len() + self.keys.len()
    }

    /// Returns whether pgcat combines groups or deduplicates rows across shards.
    pub fn merges_groups(&self) -> bool {
        self.groups.is_some()
    }

    /// Returns whether any `min` or `max` aggregate relies on shard-supplied byte-order values.
    pub fn picks_by_bytes(&self) -> bool {
        !self.times.is_empty() || !self.texts.is_empty()
    }

    /// Returns whether pgcat must materialize all groups before deciding which rows to emit.
    fn whole(&self) -> bool {
        !self.then.is_empty() || self.having.is_some() || !self.distinct_counts.is_empty()
    }

    /// Returns the portal fetch limit to request from each shard when the client fetches
    /// `rows` rows: `rows + offset` so enough rows arrive to cover skipped rows, or `0`
    /// (fetch all) when `offset` is not yet bound or all groups are needed first.
    pub fn fetch(&self, rows: i32) -> i32 {
        let Count::Rows(offset) = self.offset else {
            return 0;
        };
        let skipped = i32::try_from(offset).ok();
        let most = skipped.and_then(|skipped| rows.checked_add(skipped));
        most.filter(|_| rows > 0 && !self.whole()).unwrap_or(0)
    }
}

/// A sort key appended to each shard's `ORDER BY` and target list.
#[derive(Debug, PartialEq, Clone, Copy)]
struct Key {
    type_oid: i32,
    descending: bool,
    nulls_first: bool,
}

impl Key {
    /// Returns the OID expected in the shards' `RowDescription` for this key column.
    /// Float and date/time keys are sent as hex-encoded text (`TEXT_OID`).
    fn sent(&self) -> i32 {
        match send(self.type_oid) {
            Some(_) => TEXT_OID,
            None => self.type_oid,
        }
    }
}

/// Returns the `pg_catalog` binary-send function for types whose text formatting
/// depends on session settings or loses precision. Shards send these values as
/// hex-encoded bytes so pgcat can decode and compare them reliably.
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

/// Three-valued SQL `HAVING` predicate (`Some(true)`, `Some(false)`, or `None` for unknown).
#[derive(Debug, PartialEq, Clone)]
enum Condition {
    /// Compares two columns; the `[lt, eq, gt]` array indicates which orderings satisfy the operator.
    Compare(usize, [bool; 3], usize),
    /// Tests whether a column is `NULL`.
    Null(usize),
    Not(Box<Condition>),
    /// Logical conjunction (`AND`). Disjunction (`OR`) is represented using De Morgan's law.
    All(Vec<Condition>),
}

impl Condition {
    /// Builds a `HAVING` condition from an AST expression, appending any referenced
    /// operand expressions to `extras` starting at column index `at`.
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

    /// Collects all column index pairs compared by this condition and all columns tested for `NULL`.
    fn values(&self, compared: &mut Vec<(usize, usize)>, nulls: &mut Vec<usize>) {
        match self {
            Condition::Compare(a, _, b) => compared.push((*a, *b)),
            Condition::Null(at) => nulls.push(*at),
            Condition::Not(condition) => condition.values(compared, nulls),
            Condition::All(conditions) => conditions.iter().for_each(|c| c.values(compared, nulls)),
        }
    }
}
