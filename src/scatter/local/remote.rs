//! The DataFusion table provider for a shard table.
//!
//! A scan of the table becomes a `SELECT` of the scanned columns, with the
//! filters that a shard evaluates exactly as DataFusion would, and the
//! limit. The first scan that makes a query only registers it as a read
//! and returns no rows; `Local` then sends the query to the shards, and
//! the next plan's scan returns the rows they replied with.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{plan_err, DFSchema, ScalarValue, TableReference};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::Result;
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{
    Expr, ExprSchemable, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::sql::unparser::dialect::PostgreSqlDialect;
use datafusion::sql::unparser::Unparser;

use super::rewrite::{pg_uuid, UUID};
use super::spill::SpillScanExec;
use super::{Read, Reads};

/// A shard table, as DataFusion sees it. Scanning it records a read that
/// the shards are asked for.
#[derive(Debug)]
pub(super) struct Remote {
    /// The table's name as it is written in a query to a shard.
    pub(super) name: String,
    pub(super) sharded: bool,
    pub(super) columns: SchemaRef,
    pub(super) reads: Reads,
}

impl Remote {
    /// `filter` as SQL a shard can evaluate, or `None` if a shard might
    /// evaluate it differently from DataFusion.
    fn filter(&self, filter: &Expr) -> Option<String> {
        let filter = unnormalize_col(filter.clone());
        let columns = DFSchema::try_from(self.columns.clone()).ok()?;
        // A shard orders text by its collation and DataFusion by its bytes,
        // so `<`, `<=`, `>`, `>=` and BETWEEN are pushed only on numeric and
        // temporal values.
        let ordered = |value: &Expr| {
            let of = value.get_type(&columns);
            of.is_ok_and(|of| of.is_numeric() || of.is_temporal())
        };
        let same = |part: &Expr| match part {
            Expr::Column(_)
            | Expr::Not(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::InList(_) => true,
            // A shard reads a float literal such as `0.1` as a numeric,
            // which no float4 value equals; it doesn't read `inf` or `NaN`
            // as numbers; and it may read a backslash in a string as an
            // escape. Such literals are not pushed.
            Expr::Literal(ScalarValue::Float32(_), _) => false,
            Expr::Literal(ScalarValue::Float64(Some(float)), _) => float.is_finite(),
            Expr::Literal(value, _) => !value.to_string().contains('\\'),
            Expr::BinaryExpr(binary) => match binary.op {
                Operator::Eq | Operator::NotEq | Operator::And | Operator::Or => true,
                Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                    ordered(&binary.left)
                }
                _ => false,
            },
            Expr::Between(between) => ordered(&between.expr),
            Expr::Like(like) => !like.case_insensitive && like.escape_char.is_none(),
            _ => false,
        };
        // A uuid column is text in DataFusion, and DataFusion drops a
        // client's cast of it to text, which a shard needs to compare it as
        // text. Without the cast, a shard reads text compared with the
        // column as a uuid, and fails on text that isn't one. So a
        // comparison or IN list with a uuid column is pushed only when each
        // value it compares with is another uuid column or a text literal
        // already in the canonical spelling of a uuid, and a LIKE on a uuid
        // column is never pushed; DataFusion
        // evaluates the rest.
        let is_uuid = |part: &Expr| match part {
            Expr::Column(column) => columns
                .field_with_unqualified_name(&column.name)
                .is_ok_and(|field| field.metadata().contains_key(UUID)),
            _ => false,
        };
        let as_uuid = |value: &Expr| match value {
            Expr::Literal(ScalarValue::Utf8(Some(text)), _) => {
                pg_uuid(text).is_some_and(|uuid| uuid == *text)
            }
            value => is_uuid(value),
        };
        let with_uuids = |part: &Expr| match part {
            Expr::BinaryExpr(binary) => {
                (!is_uuid(&binary.left) || as_uuid(&binary.right))
                    && (!is_uuid(&binary.right) || as_uuid(&binary.left))
            }
            Expr::InList(in_list) => !is_uuid(&in_list.expr) || in_list.list.iter().all(as_uuid),
            Expr::Like(like) => !is_uuid(&like.expr) && !is_uuid(&like.pattern),
            _ => true,
        };
        if filter
            .exists(|part| Ok(!same(part) || !with_uuids(part)))
            .ok()?
        {
            return None;
        }
        let sql = Unparser::new(&PostgreSqlDialect {}).expr_to_sql(&filter);
        Some(format!("({})", sql.ok()?))
    }
}

#[async_trait]
impl TableProvider for Remote {
    fn schema(&self) -> SchemaRef {
        self.columns.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let pushed = |filter: &&Expr| match self.filter(filter) {
            // DataFusion filters the shards' rows again, so a shard that
            // lets more rows through does no harm.
            Some(_) => TableProviderFilterPushDown::Inexact,
            None => TableProviderFilterPushDown::Unsupported,
        };
        Ok(filters.iter().map(pushed).collect())
    }

    /// Scans the projected columns. A read seen for the first time has no
    /// rows yet; registering it is how the shards come to be asked for it.
    /// A read that has spilled is scanned from its files.
    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let columns = match projection {
            Some(projection) => Arc::new(self.columns.project(projection)?),
            None => self.columns.clone(),
        };
        let names = columns
            .fields()
            .iter()
            .map(|column| match column.data_type() {
                DataType::Null => plan_err!(
                    "column {} of {} is of a type that isn't read",
                    column.name(),
                    self.name
                ),
                _ => Ok(quoted(column.name())),
            });
        let names = names.collect::<Result<Vec<_>>>()?.join(", ");

        let mut sql = format!("SELECT {names} FROM {}", self.name);
        let filters: Vec<_> = filters
            .iter()
            .filter_map(|filter| self.filter(filter))
            .collect();
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(limit) = limit {
            sql += &format!(" LIMIT {limit}");
        }

        let mut reads = self.reads.lock();
        let read = reads.entry(sql).or_insert_with(|| Read {
            sharded: self.sharded,
            columns: columns.clone(),
            asked: false,
            rows: vec![],
            spilled: vec![],
            manager: None,
        });
        if !read.spilled.is_empty() {
            return Ok(Arc::new(SpillScanExec::new(
                columns,
                read.manager.clone().unwrap(),
                read.spilled.clone(),
            )));
        }
        let rows = std::slice::from_ref(&read.rows);
        Ok(MemorySourceConfig::try_new_exec(rows, columns, None)?)
    }
}

/// `name` as a quoted identifier, which a shard reads exactly as written.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The quoted name of a table for a query to a shard, qualified with its
/// schema if the statement names one.
pub(super) fn name(table: &TableReference) -> String {
    let schema = table.schema().map(quoted);
    let names = schema.into_iter().chain([quoted(table.table())]);
    names.collect::<Vec<_>>().join(".")
}
