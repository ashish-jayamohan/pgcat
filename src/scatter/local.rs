//! The answer to a statement that takes the rows of every shard together: a
//! join, a GROUP BY, an ORDER BY, a window. DataFusion plans it, the shards
//! are asked for the rows of their tables that the plan reads, and
//! DataFusion runs the plan on them, in pgcat.

use std::collections::{BTreeMap, VecDeque};
use std::mem;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, StringArray, StringBuilder,
};
use datafusion::arrow::compute::{cast, cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Field, Float32Type, Float64Type, Schema as Columns, SchemaRef, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion::catalog::{MemorySchemaProvider, Session, TableProvider};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{plan_datafusion_err, plan_err, DFSchema, ScalarValue, TableReference};
use datafusion::config::Dialect;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown,
    TableType,
};
use datafusion::physical_plan::{execute_stream, ExecutionPlan};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::unparser::dialect::PostgreSqlDialect;
use datafusion::sql::unparser::Unparser;
use futures::StreamExt;
use parking_lot::Mutex;

use crate::codec::{
    convert, float_text, BOOL_OID, FLOAT4_OID, FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, NAME_OID,
    NUMERIC_OID, TEXT_OID, UUID_OID, VARCHAR_OID,
};
use crate::messages::{
    column_formats, with_sqlstate, BindParams, DataRow, FieldDescription, RowDescription,
};
use crate::plugins::{LIMIT_EXCEEDED, UNSUPPORTED};
use crate::schema::Schema;

const DATE_OID: i32 = 1082;
const TIMESTAMP_OID: i32 = 1114;
const TIMESTAMPTZ_OID: i32 = 1184;

/// What Postgres counts from 2000 in binary, and DataFusion from 1970: the
/// days of a date, and the microseconds of a time.
const DAYS_TO_2000: i32 = 10_957;
const MICROS_TO_2000: i64 = DAYS_TO_2000 as i64 * 86_400_000_000;

/// The catalog of DataFusion that the shards' tables are in.
const CATALOG: &str = "pgcat";
/// Its schema for the tables a statement names without one. No schema of
/// Postgres has this name, so no table named with its schema is in it.
const NO_SCHEMA: &str = "";
/// How many rows of a shard's reply are a batch of DataFusion's at most.
const BATCH: usize = 8192;

/// A statement that DataFusion answers in pgcat.
pub struct Local {
    sql: String,
    /// Says which of its tables are sharded.
    schema: Arc<Schema>,
    shards: usize,
    context: SessionContext,
    /// Its tables whose columns a shard is still to say. `None` until one
    /// is asked.
    tables: Option<VecDeque<TableReference>>,
    /// What DataFusion makes of it, once it knows the tables' columns.
    plan: Option<LogicalPlan>,
    reads: Reads,
    /// The reads the shards were asked for and didn't reply to yet, in the
    /// order they reply.
    asked: VecDeque<String>,
    /// The rows of the reply being read, since the last batch: how many,
    /// and their values in text, column by column.
    rows: usize,
    values: Vec<StringBuilder>,
    /// The memory the shards' rows take, out of what DataFusion may use,
    /// and how much of it the rows in batches do.
    memory: MemoryReservation,
    kept: usize,
    /// Its answer, once every read has its rows.
    answer: Option<SendableRecordBatchStream>,
    /// What the client gets ahead of the answer's next rows.
    description: BytesMut,
    /// Why it has no answer, until the client is told.
    failure: Option<String>,
    /// How a client binds it, if it's a prepared statement.
    bound: Option<Bound>,
}

/// A prepared statement as a client binds it, and as a shard describes it:
/// Postgres says what DataFusion's answer to it has to be read as.
struct Bound {
    /// The values of its parameters, and the formats of its answer's.
    params: BindParams,
    /// The types of its parameters.
    types: Vec<i32>,
    /// The columns of its answer.
    columns: Vec<FieldDescription>,
    /// The most rows of its answer that the client fetches, if not all.
    fetch: Option<usize>,
}

/// The reads of the shards' tables that a plan makes, each by the query a
/// shard is asked for its rows with.
type Reads = Arc<Mutex<BTreeMap<String, Read>>>;

/// Some rows of some columns of a table.
#[derive(Debug)]
struct Read {
    /// Whether each shard has rows of its own for it.
    sharded: bool,
    columns: SchemaRef,
    /// Whether the shards were asked for it.
    asked: bool,
    /// The rows they replied with so far.
    rows: Vec<RecordBatch>,
}

impl Local {
    /// A `sql` statement for the tables of `schema` on this many `shards`.
    /// It fails if it takes more than `memory` bytes.
    pub fn new(sql: &str, schema: Arc<Schema>, shards: usize, memory: usize) -> Option<Local> {
        let config = SessionConfig::new()
            // One at a time, as the shards are read.
            .with_target_partitions(1)
            .with_default_catalog_and_schema(CATALOG, NO_SCHEMA)
            // A sort keeps no memory aside for what it writes to disk.
            .with_sort_spill_reservation_bytes(0)
            // As in Postgres, 1.5 is a numeric.
            .set_bool("datafusion.sql_parser.parse_float_as_decimal", true);
        // Out of memory, it fails: nothing is written to disk instead.
        let no_disk = DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(memory, 1.0)
            .with_disk_manager_builder(no_disk)
            .build_arc()
            .ok()?;

        Some(Local {
            sql: sql.into(),
            schema,
            shards,
            memory: MemoryConsumer::new("the shards' rows").register(&runtime.memory_pool),
            kept: 0,
            context: SessionContext::new_with_config_rt(config, runtime),
            tables: None,
            plan: None,
            reads: Reads::default(),
            asked: VecDeque::new(),
            rows: 0,
            values: vec![],
            answer: None,
            description: BytesMut::new(),
            failure: None,
            bound: None,
        })
    }

    /// The statement as a prepared one, bound with `params`, of whose
    /// answer the client's Execute fetches `rows` at most: all, if none. A
    /// shard is to describe it, by its ParameterDescription and its
    /// RowDescription, before `ask`: a client has the description of its
    /// rows from a shard, not from this.
    pub fn bind(mut self, params: BindParams, rows: i32) -> Local {
        self.bound = Some(Bound {
            params,
            types: vec![],
            columns: vec![],
            fetch: usize::try_from(rows).ok().filter(|rows| *rows > 0),
        });
        self
    }

    /// Whether it's a prepared statement that a client bound.
    pub fn bound(&self) -> bool {
        self.bound.is_some()
    }

    /// The queries to send next, each to its shard, having read the replies
    /// to those before. None once it has its answer, or can't have one:
    /// `rows` returns either.
    pub async fn ask(&mut self) -> Vec<(usize, String)> {
        self.plan().await.unwrap_or_else(|error| {
            self.failure = Some(failure(error));
            vec![]
        })
    }

    async fn plan(&mut self) -> Result<Vec<(usize, String)>> {
        let state = self.context.state();
        let any_shard = rand::random_range(0..self.shards);

        // First, a shard says the columns of the statement's tables.
        if self.tables.is_none() {
            let statement = state.sql_to_statement(&self.sql, &Dialect::PostgreSQL)?;
            let tables = state.resolve_table_references(&statement)?;
            let columns = tables
                .iter()
                .map(|table| format!("SELECT * FROM {} LIMIT 0", name(table)));
            let columns = columns.collect::<Vec<_>>().join("; ");
            self.tables = Some(tables.into());
            return Ok(vec![(any_shard, columns)]);
        }

        // Then it's planned, once. Planned again, it could read other rows,
        // as `now()` is a later time, and the shards be asked without end.
        let plan = match &self.plan {
            Some(plan) => plan,
            None => {
                let statement = state.sql_to_statement(&self.sql, &Dialect::PostgreSQL)?;
                let plan = state.statement_to_plan(statement).await?;
                let mut plan = plan.with_param_values(self.params()?)?;
                if let Some(rows) = self.bound.as_ref().and_then(|bound| bound.fetch) {
                    plan = LogicalPlanBuilder::from(plan)
                        .limit(0, Some(rows))?
                        .build()?;
                }
                SQLOptions::new()
                    .with_allow_ddl(false)
                    .with_allow_dml(false)
                    .with_allow_statements(false)
                    .verify_plan(&plan)?;
                self.plan.insert(state.optimize(&plan)?)
            }
        };
        // Planning how it runs finds the reads it makes (`Remote::scan`).
        let planner = state.query_planner();
        let plan = planner.create_physical_plan(plan, &state).await?;

        let mut asked = vec![];
        for (sql, read) in self.reads.lock().iter_mut() {
            if !mem::replace(&mut read.asked, true) {
                // A table that isn't sharded is the same on any shard.
                let shards = match read.sharded {
                    true => 0..self.shards,
                    false => any_shard..any_shard + 1,
                };
                asked.extend(shards.map(|shard| (shard, sql.clone())));
            }
        }
        self.asked.extend(asked.iter().map(|(_, sql)| sql.clone()));
        // With the rows of every read, the plan is the answer's.
        if asked.is_empty() {
            // A client that bound it has its description from a shard.
            if self.bound.is_none() {
                self.description = description(&plan.schema())?;
            }
            self.answer = Some(execute_stream(plan, self.context.task_ctx())?);
        }
        Ok(asked)
    }

    /// Reads a message of a shard's reply to the query it was sent. `Err`
    /// is why the statement fails.
    pub fn read(&mut self, message: &[u8]) -> std::result::Result<(), String> {
        self.take(message).map_err(failure)
    }

    fn take(&mut self, message: &[u8]) -> Result<()> {
        match message[0] {
            // A shard describes the prepared statement.
            b't' => {
                if let Some(bound) = &mut self.bound {
                    let types = message.get(7..).unwrap_or_default().chunks_exact(4);
                    let type_oid =
                        |oid: &[u8]| i32::from_be_bytes([oid[0], oid[1], oid[2], oid[3]]);
                    bound.types = types.map(type_oid).collect();
                }
            }
            b'T' => {
                let columns = RowDescription::try_from(message).map_err(unreadable)?;
                // Before its tables are asked for, the columns are its own.
                let Some(tables) = &mut self.tables else {
                    if let Some(bound) = &mut self.bound {
                        bound.columns = columns.fields;
                    }
                    return Ok(());
                };
                // The rows of a read have the columns that were asked for.
                let Some(table) = tables.pop_front() else {
                    return Ok(());
                };
                let column = |column: &FieldDescription| {
                    let of = column_type(column.type_oid, column.type_modifier);
                    Field::new(&column.name, of, true)
                };
                let columns: Vec<_> = columns.fields.iter().map(column).collect();
                let schema = table.schema().unwrap_or_default();
                let remote = Remote {
                    name: name(&table),
                    sharded: self.schema.is_sharded(schema, table.table()) == Some(true),
                    columns: Arc::new(Columns::new(columns)),
                    reads: self.reads.clone(),
                };

                if let Some(catalog) = self.context.catalog(CATALOG) {
                    if catalog.schema(schema).is_none() {
                        catalog.register_schema(schema, Arc::new(MemorySchemaProvider::new()))?;
                    }
                }
                self.context.register_table(table, Arc::new(remote))?;
            }
            b'D' => {
                self.memory.try_grow(message.len())?;
                let row = DataRow::try_from(message).map_err(unreadable)?;
                self.values
                    .resize_with(row.values.len(), StringBuilder::new);
                for (values, value) in self.values.iter_mut().zip(&row.values) {
                    let text = value.as_deref().map(std::str::from_utf8).transpose();
                    values.append_option(text.map_err(unreadable)?);
                }
                self.rows += 1;
                if self.rows == BATCH {
                    self.batch()?;
                }
            }
            b'Z' => {
                self.batch()?;
                self.asked.pop_front();
            }
            _ => (),
        }
        Ok(())
    }

    /// The rows read since the last batch become one, of the read the
    /// shard replies to.
    fn batch(&mut self) -> Result<()> {
        let rows = mem::take(&mut self.rows);
        let values = mem::take(&mut self.values);
        let mut reads = self.reads.lock();
        let read = self.asked.front().and_then(|sql| reads.get_mut(sql));
        let Some(read) = read.filter(|_| rows > 0) else {
            return Ok(());
        };

        // A value that isn't of its column's type fails the statement.
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        let columns = values
            .into_iter()
            .zip(read.columns.fields())
            .map(|(mut text, column)| {
                cast_with_options(&text.finish(), column.data_type(), &strict)
            });
        let columns = columns.collect::<Result<Vec<_>, _>>()?;
        // Rows with no columns are still as many rows.
        let rows = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(read.columns.clone(), columns, &rows)?;
        // They take the memory of their batch now, not of a shard's reply.
        self.kept += batch.get_array_memory_size();
        self.memory.try_resize(self.kept)?;
        read.rows.push(batch);
        Ok(())
    }

    /// The next rows of the answer, after their description, and how many
    /// they are. `None` after the last. `Err` is why there are no more.
    pub async fn rows(&mut self) -> std::result::Result<Option<(BytesMut, u64)>, String> {
        if let Some(failure) = self.failure.take() {
            return Err(failure);
        }
        let Some(answer) = &mut self.answer else {
            return Ok(None);
        };
        let mut reply = mem::take(&mut self.description);
        let Some(batch) = answer.next().await.transpose().map_err(failure)? else {
            self.answer = None;
            return Ok(Some((reply, 0)));
        };

        let columns = self.columns(&batch).map_err(failure)?;
        for row in 0..batch.num_rows() {
            let values = columns.iter().map(|column| column[row].clone());
            reply.put(BytesMut::from(&DataRow {
                values: values.collect(),
            }));
        }
        Ok(Some((reply, batch.num_rows() as u64)))
    }

    /// The values of a prepared statement's parameters, each of the type a
    /// shard says it's of. None for a statement that isn't one.
    fn params(&self) -> Result<Vec<ScalarValue>> {
        let Some(bound) = &self.bound else {
            return Ok(vec![]);
        };
        if bound.types.len() != bound.params.len() {
            return plan_err!("the statement has {} parameters", bound.types.len());
        }
        let value = |(index, &type_oid): (usize, &i32)| {
            let unread = || plan_datafusion_err!("parameter ${} isn't read", index + 1);
            let of = match column_type(type_oid, -1) {
                DataType::Null if type_oid != NUMERIC_OID => return Err(unread()),
                of => of,
            };
            let Some(value) = bound.params.value(index) else {
                return ScalarValue::try_new_null(&of);
            };
            let format = bound.params.format(index);
            let value = match (type_oid, format) {
                // In binary, a date is its days, and a time its microseconds.
                (DATE_OID, 1) => {
                    let days = value.try_into().ok().map(i32::from_be_bytes);
                    let days = days.and_then(|days| days.checked_add(DAYS_TO_2000));
                    ScalarValue::Int32(Some(days.ok_or_else(unread)?))
                }
                (TIMESTAMP_OID | TIMESTAMPTZ_OID, 1) => {
                    let micros = value.try_into().ok().map(i64::from_be_bytes);
                    let micros = micros.and_then(|micros| micros.checked_add(MICROS_TO_2000));
                    ScalarValue::Int64(Some(micros.ok_or_else(unread)?))
                }
                _ => {
                    let text = convert(type_oid, value, format, 0).map_err(|_| unread())?;
                    ScalarValue::Utf8(Some(String::from_utf8(text).map_err(|_| unread())?))
                }
            };
            match (&value, of) {
                // A numeric with any number of digits has those of its text.
                (ScalarValue::Utf8(Some(text)), DataType::Null) => {
                    let (precision, scale) = digits(text.trim()).ok_or_else(unread)?;
                    let text = ScalarValue::Utf8(Some(text.trim().into()));
                    text.cast_to(&DataType::Decimal128(precision, scale))
                }
                (_, of) => value.cast_to(&of),
            }
        };
        bound.types.iter().enumerate().map(value).collect()
    }

    /// The columns of some rows of the answer, each value as the client
    /// reads it: for a prepared statement, of the type a shard says the
    /// column is of, in the format its Bind asks for.
    fn columns(&self, batch: &RecordBatch) -> Result<Vec<Vec<Option<Bytes>>>> {
        let Some(bound) = &self.bound else {
            let columns = batch.columns().iter();
            return columns.map(|column| written(column, TEXT_OID, 0)).collect();
        };
        if bound.columns.len() != batch.num_columns() {
            return plan_err!("the statement has {} columns", bound.columns.len());
        }
        let formats = column_formats(bound.params.result_formats(), batch.num_columns());
        if let Some(format) = formats.iter().find(|format| !matches!(format, 0 | 1)) {
            return plan_err!("unsupported format code: {format}");
        }
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        let columns = batch.columns().iter().zip(&bound.columns).zip(formats);
        let columns = columns.map(|((column, said), format)| {
            let column = match column_type(said.type_oid, said.type_modifier) {
                // Any number is a numeric.
                DataType::Null
                    if said.type_oid == NUMERIC_OID && column.data_type().is_numeric() =>
                {
                    column.clone()
                }
                DataType::Null => {
                    return plan_err!("column {} is of a type that isn't read", said.name)
                }
                of => cast_with_options(column, &of, &strict)?,
            };
            written(&column, said.type_oid, format)
        });
        columns.collect()
    }
}

/// A table of the shards. DataFusion reads it by asking them for its rows.
#[derive(Debug)]
struct Remote {
    /// Its name, as a shard is asked for it.
    name: String,
    sharded: bool,
    columns: SchemaRef,
    reads: Reads,
}

impl Remote {
    /// `filter` as a shard is asked for the rows that pass it. `None` if a
    /// shard may not read it as DataFusion does.
    fn filter(&self, filter: &Expr) -> Option<String> {
        let filter = unnormalize_col(filter.clone());
        let columns = DFSchema::try_from(self.columns.clone()).ok()?;
        // A shard orders text by its collation, and DataFusion by its bytes.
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
            // A shard reads `0.1` as a number that no float4 equals, no
            // number in `inf` or `NaN`, and maybe a backslash in a string
            // as an escape.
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
        if filter.exists(|part| Ok(!same(part))).ok()? {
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
            // DataFusion filters the shards' rows again: a shard that
            // lets more rows pass than it does no harm.
            Some(_) => TableProviderFilterPushDown::Inexact,
            None => TableProviderFilterPushDown::Unsupported,
        };
        Ok(filters.iter().map(pushed).collect())
    }

    /// Reads some rows of some columns: none, the first time a plan has
    /// this read, which is how the shards come to be asked for it.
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
        });
        let rows = std::slice::from_ref(&read.rows);
        Ok(MemorySourceConfig::try_new_exec(rows, columns, None)?)
    }
}

/// A name as an identifier a shard reads as it is.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A table as a shard is asked for it: in its schema, if the statement
/// names one.
fn name(table: &TableReference) -> String {
    let schema = table.schema().map(quoted);
    let names = schema.into_iter().chain([quoted(table.table())]);
    names.collect::<Vec<_>>().join(".")
}

/// How many digits a numeric in text has, and how many of them follow its
/// point: 4 and 2 for `12.50`, as for `1250e-2`. `None` if they are more
/// than DataFusion keeps.
fn digits(numeric: &str) -> Option<(u8, i8)> {
    let (digits, exponent) = match numeric.split_once(['e', 'E']) {
        Some((digits, exponent)) => (digits, exponent.parse::<i64>().ok()?),
        None => (numeric, 0),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let count = |digits: &str| digits.bytes().filter(u8::is_ascii_digit).count() as i64;
    let scale = count(fraction).checked_sub(exponent)?.max(0);
    let whole = count(whole).checked_add(exponent)?.max(1);
    let precision = whole.checked_add(scale).filter(|digits| *digits <= 38)?;
    Some((precision as u8, scale as i8))
}

/// The type DataFusion reads a column of a Postgres type as, from its
/// values in text. `Null` for a type it doesn't read.
fn column_type(type_oid: i32, modifier: i32) -> DataType {
    match type_oid {
        BOOL_OID => DataType::Boolean,
        INT2_OID => DataType::Int16,
        INT4_OID => DataType::Int32,
        INT8_OID => DataType::Int64,
        FLOAT4_OID => DataType::Float32,
        FLOAT8_OID => DataType::Float64,
        TEXT_OID | VARCHAR_OID | NAME_OID | UUID_OID => DataType::Utf8,
        DATE_OID => DataType::Date32,
        TIMESTAMP_OID => DataType::Timestamp(TimeUnit::Microsecond, None),
        TIMESTAMPTZ_OID => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        // The modifier of numeric(precision, scale) is both, and 4.
        NUMERIC_OID => {
            let (precision, scale) = ((modifier - 4) >> 16, (modifier - 4) & 0xffff);
            match modifier >= 4 && precision <= 38 && scale <= precision {
                true => DataType::Decimal128(precision as u8, scale as i8),
                // A numeric without them has any number of digits.
                false => DataType::Null,
            }
        }
        _ => DataType::Null,
    }
}

/// The Postgres type of a column of the answer. `None` if it has none.
fn type_oid(of: &DataType) -> Option<i32> {
    Some(match of {
        DataType::Boolean => BOOL_OID,
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => INT2_OID,
        DataType::Int32 | DataType::UInt16 => INT4_OID,
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => INT8_OID,
        DataType::Float32 => FLOAT4_OID,
        DataType::Float64 => FLOAT8_OID,
        DataType::Decimal128(..) | DataType::Decimal256(..) => NUMERIC_OID,
        DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => TEXT_OID,
        DataType::Date32 => DATE_OID,
        DataType::Timestamp(_, None) => TIMESTAMP_OID,
        DataType::Timestamp(_, Some(_)) => TIMESTAMPTZ_OID,
        _ => return None,
    })
}

/// The description of the answer's rows.
fn description(columns: &Columns) -> Result<BytesMut> {
    let field = |column: &Arc<Field>| {
        let of = column.data_type();
        let type_oid = type_oid(of).ok_or_else(|| {
            plan_datafusion_err!(
                "column {} is of type {of}, which Postgres has none for",
                column.name()
            )
        })?;
        Ok(FieldDescription {
            name: column.name().clone(),
            table_oid: 0,
            column_id: 0,
            type_oid,
            type_size: -1,
            type_modifier: -1,
            format: 0,
        })
    };
    let fields = columns.fields().iter().map(field).collect::<Result<_>>()?;
    Ok(BytesMut::from(&RowDescription { fields }))
}

/// A column of the answer, as Postgres writes its values.
fn text(column: &ArrayRef) -> Result<StringArray> {
    Ok(match column.data_type() {
        DataType::Boolean => {
            let values = column.as_boolean().iter();
            values
                .map(|value| value.map(|value| if value { "t" } else { "f" }))
                .collect()
        }
        DataType::Float32 => {
            let values = column.as_primitive::<Float32Type>().iter();
            values.map(|value| value.map(float_text)).collect()
        }
        DataType::Float64 => {
            let values = column.as_primitive::<Float64Type>().iter();
            values.map(|value| value.map(float_text)).collect()
        }
        // An instant is written as its time in UTC.
        DataType::Timestamp(_, zone) => {
            let micros = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
            let micros = cast(column, &micros)?;
            let values = micros.as_primitive::<TimestampMicrosecondType>().iter();
            let zone = if zone.is_some() { "+00" } else { "" };
            values
                .map(|value| value.and_then(timestamp_text).map(|text| text + zone))
                .collect()
        }
        _ => cast(column, &DataType::Utf8)?.as_string::<i32>().clone(),
    })
}

/// The values of a column of the answer, of a Postgres type, in a format:
/// 0 text, 1 binary.
fn written(column: &ArrayRef, type_oid: i32, format: i16) -> Result<Vec<Option<Bytes>>> {
    let bytes = |value: &[u8]| Bytes::copy_from_slice(value);
    Ok(match (format, column.data_type()) {
        (1, DataType::Date32) => {
            let days = column.as_primitive::<Date32Type>().iter();
            days.map(|days| Some(bytes(&days?.wrapping_sub(DAYS_TO_2000).to_be_bytes())))
                .collect()
        }
        (1, DataType::Timestamp(_, zone)) => {
            let micros = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
            let micros = cast(column, &micros)?;
            let micros = micros.as_primitive::<TimestampMicrosecondType>().iter();
            micros
                .map(|micros| Some(bytes(&micros?.wrapping_sub(MICROS_TO_2000).to_be_bytes())))
                .collect()
        }
        _ => {
            let value = |text: Option<&str>| {
                let value = text.map(|text| convert(type_oid, text.as_bytes(), 0, format));
                let unwritten = |_| plan_datafusion_err!("a column isn't written in binary");
                Ok(value.transpose().map_err(unwritten)?.map(Bytes::from))
            };
            text(column)?.iter().map(value).collect::<Result<_>>()?
        }
    })
}

/// The time that is so many microseconds after 1970: its fraction of a
/// second ends at its last digit that isn't zero.
fn timestamp_text(micros: i64) -> Option<String> {
    let time = chrono::DateTime::from_timestamp_micros(micros)?;
    let text = time.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
    Some(text.trim_end_matches('0').trim_end_matches('.').into())
}

fn unreadable<E>(_: E) -> DataFusionError {
    DataFusionError::Execution("a shard's reply is unreadable".into())
}

/// Why the statement fails, as the client is told.
fn failure(error: DataFusionError) -> String {
    match error.find_root() {
        DataFusionError::ResourcesExhausted(_) => with_sqlstate(
            LIMIT_EXCEEDED,
            "the statement takes more memory in pgcat than scatter_memory_limit allows",
        ),
        _ => with_sqlstate(
            UNSUPPORTED,
            &format!("can't run the statement on the rows of every shard: {error}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::{parameter_description, ready_for_query, split_messages};

    /// The modifier of the type `numeric(precision, scale)`.
    const fn numeric(precision: i32, scale: i32) -> i32 {
        ((precision << 16) | scale) + 4
    }

    /// A statement for three shards, each with rows of its own of `t`
    /// and with every row of `countries`.
    fn local(sql: &str, memory: usize) -> Local {
        let tables = [("public.t", true), ("public.countries", false)];
        let sharded = tables.map(|(table, sharded)| (table.to_string(), sharded));
        let schema = Schema {
            sharded: sharded.into(),
            ..Default::default()
        };
        Local::new(sql, Arc::new(schema), 3, memory).unwrap()
    }

    /// What says the columns of a shard's rows: each column's name, type
    /// and type modifier.
    fn columns(columns: &[(&str, i32, i32)]) -> BytesMut {
        let field = |&(name, type_oid, type_modifier): &(&str, i32, i32)| FieldDescription {
            name: name.into(),
            table_oid: 0,
            column_id: 0,
            type_oid,
            type_size: -1,
            type_modifier,
            format: 0,
        };
        BytesMut::from(&RowDescription {
            fields: columns.iter().map(field).collect(),
        })
    }

    /// A row of a shard: its values with a `|` between two, `NULL` for none.
    fn row(values: &str) -> BytesMut {
        let value =
            |value: &str| (value != "NULL").then(|| Bytes::copy_from_slice(value.as_bytes()));
        BytesMut::from(&DataRow {
            values: values.split('|').map(value).collect(),
        })
    }

    /// Reads a shard's reply to a query, to its end.
    fn reply(
        local: &mut Local,
        messages: impl IntoIterator<Item = BytesMut>,
    ) -> Result<(), String> {
        for message in messages {
            local.read(&message)?;
        }
        local.read(&ready_for_query(false))
    }

    /// The answer: its columns, each a name and a type, and its rows, written
    /// as `row` reads them.
    async fn answer(local: &mut Local) -> Result<(String, Vec<String>), String> {
        let mut reply = BytesMut::new();
        while let Some((rows, _)) = local.rows().await? {
            reply.put(rows);
        }
        let mut messages = split_messages(&reply).unwrap().into_iter();
        let columns = RowDescription::try_from(&messages.next().unwrap()[..]).unwrap();
        let columns = columns.fields.iter();
        let columns = columns.map(|column| format!("{}:{}", column.name, column.type_oid));
        let rows = messages.map(|row| {
            let values = DataRow::try_from(&row[..]).unwrap().values.into_iter();
            let values = values.map(|value| match value {
                Some(value) => String::from_utf8(value.to_vec()).unwrap(),
                None => "NULL".into(),
            });
            values.collect::<Vec<_>>().join("|")
        });
        Ok((columns.collect::<Vec<_>>().join("|"), rows.collect()))
    }

    const MEMORY: usize = 16 << 20;
    const T: [(&str, i32, i32); 3] = [
        ("id", INT8_OID, -1),
        ("code", TEXT_OID, -1),
        ("doc", 114, -1),
    ];
    const COUNTRIES: [(&str, i32, i32); 2] = [("code", TEXT_OID, -1), ("name", TEXT_OID, -1)];

    #[tokio::test]
    async fn every_shard_is_asked_for_the_rows_the_statement_reads() {
        let sql = "SELECT code, count(*) AS n FROM t GROUP BY code ORDER BY code DESC";
        let mut local = local(sql, MEMORY);

        // First, a shard says the columns of the table.
        let asked = local.ask().await;
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].1, "SELECT * FROM \"t\" LIMIT 0");
        reply(&mut local, [columns(&T)]).unwrap();

        let read = "SELECT \"code\" FROM \"t\"".to_string();
        let shards = [0, 1, 2].map(|shard| (shard, read.clone()));
        assert_eq!(local.ask().await, shards);
        reply(&mut local, [row("fr"), row("us")]).unwrap();
        reply(&mut local, [row("fr")]).unwrap();
        reply(&mut local, [row("NULL")]).unwrap();

        // With their rows, it has its answer.
        assert_eq!(local.ask().await, []);
        let rows = ["NULL|1", "us|1", "fr|2"].map(String::from);
        assert_eq!(
            answer(&mut local).await,
            Ok(("code:25|n:20".into(), rows.into()))
        );
    }

    #[tokio::test]
    async fn a_shard_filters_the_rows_it_filters_as_pgcat_does() {
        let sql = "SELECT t.id, c.name FROM t JOIN countries c ON c.code = t.code \
            WHERE t.id > 5 AND t.id <> 8 AND c.name LIKE 'F%' AND t.code IN ('fr', 'us') \
            AND upper(c.name) <> 'FIJI' AND t.code < 'z' AND c.name <> 'a\\b' \
            ORDER BY t.id";
        let mut local = local(sql, MEMORY);

        let asked = local.ask().await;
        let tables = "SELECT * FROM \"countries\" LIMIT 0; SELECT * FROM \"t\" LIMIT 0";
        assert_eq!(asked[0].1, tables);
        reply(&mut local, [columns(&COUNTRIES), columns(&T)]).unwrap();

        // A table that isn't sharded is read on one shard. A shard doesn't
        // order text, run a function, or read a backslash for pgcat.
        let asked = local.ask().await;
        let codes = "(((\"code\" = 'fr') OR (\"code\" = 'us')))";
        let countries = format!(
            "SELECT \"code\", \"name\" FROM \"countries\" WHERE {codes} AND (\"name\" LIKE 'F%')"
        );
        let t = format!(
            "SELECT \"id\", \"code\" FROM \"t\" WHERE {codes} AND ((\"id\" <> 8)) AND ((\"id\" > 5))"
        );
        let (countries, t) = (countries.as_str(), t.as_str());
        let reads: Vec<_> = asked.iter().map(|(_, read)| read.as_str()).collect();
        assert_eq!(reads, [countries, t, t, t]);
        assert!(asked[0].0 < 3);
        let shards: Vec<_> = asked[1..].iter().map(|(shard, _)| *shard).collect();
        assert_eq!(shards, [0, 1, 2]);

        reply(
            &mut local,
            [row("fr|France"), row("fj|Fiji"), row("us|United States")],
        )
        .unwrap();
        reply(&mut local, [row("9|fr"), row("3|fr")]).unwrap();
        reply(&mut local, [row("7|us")]).unwrap();
        reply(&mut local, [row("6|fr"), row("8|fr")]).unwrap();

        // The rows a shard lets pass are filtered again.
        assert_eq!(local.ask().await, []);
        let rows = ["6|France", "9|France"].map(String::from);
        assert_eq!(
            answer(&mut local).await,
            Ok(("id:20|name:25".into(), rows.into()))
        );
    }

    #[tokio::test]
    async fn the_shards_are_asked_once_for_what_they_read_as_pgcat_does() {
        let sql = "SELECT id FROM t WHERE at < now() AND f4 = 0.1::real ORDER BY id";
        let mut local = local(sql, MEMORY);
        local.ask().await;
        let t = [
            ("id", INT8_OID, -1),
            ("at", TIMESTAMP_OID, -1),
            ("f4", FLOAT4_OID, -1),
        ];
        reply(&mut local, [columns(&t)]).unwrap();

        // A shard would read `0.1` as a number that no float4 equals.
        let asked = local.ask().await;
        let read = "SELECT \"id\", \"at\", \"f4\" FROM \"t\" WHERE ((\"at\" < CAST('";
        assert_eq!(asked.len(), 3);
        assert!(asked[0].1.starts_with(read), "{}", asked[0].1);
        assert!(asked[0].1.ends_with("' AS TIMESTAMP)))"), "{}", asked[0].1);
        for _ in 0..3 {
            reply(&mut local, [row("1|2020-01-01 00:00:00|0.1")]).unwrap();
        }

        // Planned again, `now()` would be a later time, and another read.
        assert_eq!(local.ask().await, []);
        let rows = vec!["1".to_string(); 3];
        assert_eq!(answer(&mut local).await, Ok(("id:20".into(), rows)));
    }

    #[tokio::test]
    async fn values_are_read_and_written_as_postgres_writes_them() {
        let kinds = [
            ("b", BOOL_OID, -1),
            ("small", INT2_OID, -1),
            ("f4", FLOAT4_OID, -1),
            ("f8", FLOAT8_OID, -1),
            ("n", NUMERIC_OID, numeric(10, 2)),
            ("u", UUID_OID, -1),
            ("d", DATE_OID, -1),
            ("ts", TIMESTAMP_OID, -1),
            ("tz", TIMESTAMPTZ_OID, -1),
        ];
        let mut local = local("SELECT * FROM t ORDER BY small", MEMORY);
        local.ask().await;
        reply(&mut local, [columns(&kinds)]).unwrap();
        assert_eq!(local.ask().await.len(), 3);

        let one = "t|1|1.5|-Infinity|12.50|a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11|2024-02-29\
            |2024-02-29 12:34:56.789|2024-02-29 04:34:56-08";
        let two = "f|2|NaN|0.1|-0.01|NULL|1999-12-31|1999-12-31 23:59:59|2000-01-01 00:00:00.5+02";
        let none = "NULL|3|NULL|NULL|NULL|NULL|NULL|NULL|NULL";
        reply(&mut local, [row(two)]).unwrap();
        reply(&mut local, [row(none), row(one)]).unwrap();
        reply(&mut local, []).unwrap();

        // An instant is written in UTC.
        let types = "b:16|small:21|f4:700|f8:701|n:1700|u:25|d:1082|ts:1114|tz:1184";
        let rows = [
            one.replace("04:34:56-08", "12:34:56+00"),
            two.replace("2000-01-01 00:00:00.5+02", "1999-12-31 22:00:00.5+00"),
            none.to_string(),
        ];
        local.ask().await;
        assert_eq!(answer(&mut local).await, Ok((types.into(), rows.into())));

        // A numeric has its digits in its type, or any number of them.
        assert_eq!(
            column_type(NUMERIC_OID, numeric(38, 4)),
            DataType::Decimal128(38, 4)
        );
        assert_eq!(column_type(NUMERIC_OID, numeric(39, 4)), DataType::Null);
        assert_eq!(column_type(NUMERIC_OID, -1), DataType::Null);
    }

    #[tokio::test]
    async fn a_statement_fails_that_pgcat_cannot_answer() {
        // The reason, of the statement sent after the tables' columns.
        async fn why(sql: &str, memory: usize, rows: &[&str]) -> String {
            let mut local = local(sql, memory);
            local.ask().await;
            reply(&mut local, [columns(&T)]).unwrap();
            for _ in local.ask().await {
                if let Err(why) = reply(&mut local, rows.iter().map(|values| row(values))) {
                    return why;
                }
            }
            local.ask().await;
            answer(&mut local).await.unwrap_err()
        }
        let unsupported = |why: String| why.starts_with(&with_sqlstate(UNSUPPORTED, ""));
        let too_much = with_sqlstate(
            LIMIT_EXCEEDED,
            "the statement takes more memory in pgcat than scatter_memory_limit allows",
        );

        // A column of a type that isn't read fails what reads it.
        assert!(unsupported(
            why("SELECT doc FROM t ORDER BY id", MEMORY, &[]).await
        ));
        let mut reads_id = local("SELECT id FROM t ORDER BY id", MEMORY);
        reads_id.ask().await;
        reply(&mut reads_id, [columns(&T)]).unwrap();
        assert_eq!(reads_id.ask().await.len(), 3);

        // So does a value that isn't of its column's type.
        assert!(unsupported(
            why("SELECT id FROM t ORDER BY id", MEMORY, &["one"]).await
        ));
        // And a function DataFusion doesn't have, or a statement that writes.
        assert!(unsupported(
            why("SELECT pg_sleep(id) FROM t", MEMORY, &[]).await
        ));
        assert!(unsupported(
            why("INSERT INTO t SELECT * FROM t", MEMORY, &[]).await
        ));
        assert!(unsupported(why("COPY t TO 'rows.csv'", MEMORY, &[]).await));

        // The rows read, a batch of 128 bytes from each shard, are more than
        // the memory allows. Or they are with what DataFusion keeps to sort
        // them.
        let sorted = "SELECT id FROM t ORDER BY id";
        assert_eq!(why(sorted, 300, &["1", "2", "3"]).await, too_much);
        assert_eq!(why(sorted, 400, &["1", "2", "3"]).await, too_much);
    }

    /// A prepared statement, bound with `params`, each a format and a
    /// value, to return columns in `formats`, that a shard says has
    /// parameters of `types` and the columns `described`. The client
    /// fetches so many rows of its answer: all, if none.
    fn bound(
        sql: &str,
        params: &[(i16, Option<&[u8]>)],
        formats: &[i16],
        types: &[i32],
        described: &[(&str, i32, i32)],
        fetch: i32,
    ) -> Local {
        let mut bind = BindParams::default();
        for (format, value) in params {
            bind.push(*format, value.map(<[u8]>::to_vec));
        }
        bind.set_result_formats(formats.to_vec());
        let mut local = local(sql, MEMORY).bind(bind, fetch);
        let said = [parameter_description(types), columns(described)];
        reply(&mut local, said).unwrap();
        local
    }

    /// The rows of the answer to a prepared statement, which come with no
    /// description: each value as its bytes.
    async fn values(local: &mut Local) -> Result<Vec<Vec<Option<Bytes>>>, String> {
        let mut reply = BytesMut::new();
        while let Some((rows, _)) = local.rows().await? {
            reply.put(rows);
        }
        let rows = split_messages(&reply).unwrap().into_iter();
        Ok(rows
            .map(|row| DataRow::try_from(&row[..]).unwrap().values)
            .collect())
    }

    #[tokio::test]
    async fn a_prepared_statement_runs_with_the_values_it_is_bound_with() {
        let sql = "SELECT code, count(*) AS n FROM t WHERE id > $1 AND code <> $2 \
            GROUP BY code ORDER BY code";
        let five = 5i64.to_be_bytes();
        let params: [(i16, Option<&[u8]>); 2] = [(1, Some(&five)), (0, Some(b"it's"))];
        let described = [("code", TEXT_OID, -1), ("n", INT8_OID, -1)];
        let mut local = bound(sql, &params, &[0, 1], &[INT8_OID, TEXT_OID], &described, 0);
        assert!(local.bound());

        local.ask().await;
        reply(&mut local, [columns(&T)]).unwrap();
        // The shards filter by the values, as text of their types.
        let asked = local.ask().await;
        let read =
            "SELECT \"id\", \"code\" FROM \"t\" WHERE ((\"id\" > 5)) AND ((\"code\" <> 'it''s'))";
        assert_eq!(asked.len(), 3);
        assert!(asked.iter().all(|(_, sql)| sql == read));
        reply(&mut local, [row("6|fr"), row("7|us")]).unwrap();
        reply(&mut local, [row("8|fr")]).unwrap();
        reply(&mut local, []).unwrap();
        assert_eq!(local.ask().await, []);

        // Its columns are in the formats it's bound with, of the types the
        // shard said.
        let count = |rows: i64| Some(Bytes::copy_from_slice(&rows.to_be_bytes()));
        let rows = vec![
            vec![Some(Bytes::from("fr")), count(2)],
            vec![Some(Bytes::from("us")), count(1)],
        ];
        assert_eq!(values(&mut local).await, Ok(rows));
    }

    #[tokio::test]
    async fn a_prepared_statement_is_read_and_written_as_a_shard_describes_it() {
        let table = [
            ("id", INT8_OID, -1),
            ("day", DATE_OID, -1),
            ("at", TIMESTAMPTZ_OID, -1),
            ("price", NUMERIC_OID, numeric(10, 2)),
        ];
        let sql = "SELECT max(day) AS day, max(at) AS at, sum(price) AS total, avg(id) AS mean, \
            count(*) AS rows FROM t WHERE at > $1 AND day > $2 AND price > $3 AND id <> $4";
        // In binary, a time is its microseconds since 2000, and a date its
        // days: here, noon on the second day of 2000, and its first day.
        let (at, day) = (129_600_000_000i64.to_be_bytes(), 0i32.to_be_bytes());
        let params: [(i16, Option<&[u8]>); 4] = [
            (1, Some(&at)),
            (1, Some(&day)),
            (0, Some(b"1.5")),
            (0, None),
        ];
        let types = [TIMESTAMPTZ_OID, DATE_OID, NUMERIC_OID, INT8_OID];
        // Postgres says a sum and an average are numerics of any digits,
        // and a count is a bigint: the client is told so, not as DataFusion
        // has them.
        let described = [
            ("day", DATE_OID, -1),
            ("at", TIMESTAMPTZ_OID, -1),
            ("total", NUMERIC_OID, -1),
            ("mean", NUMERIC_OID, -1),
            ("rows", INT4_OID, -1),
        ];
        let mut local = bound(sql, &params, &[1], &types, &described, 0);
        local.ask().await;
        reply(&mut local, [columns(&table)]).unwrap();

        // No id is other than NULL: no row passes, and no shard is asked.
        let binary = |type_oid, text: &str| {
            Some(Bytes::from(
                convert(type_oid, text.as_bytes(), 0, 1).unwrap(),
            ))
        };
        assert_eq!(local.ask().await, []);
        let none = vec![vec![None, None, None, None, binary(INT4_OID, "0")]];
        assert_eq!(values(&mut local).await, Ok(none));

        // With an id, those do that are later, and cost more.
        let seven = 7i64.to_be_bytes();
        let mut params = params;
        params[3] = (1, Some(&seven));
        let mut local = bound(sql, &params, &[1], &types, &described, 0);
        local.ask().await;
        reply(&mut local, [columns(&table)]).unwrap();
        let asked = local.ask().await;
        assert_eq!(asked.len(), 3);
        assert!(asked[0].1.contains("\"price\" > 1.5"), "{}", asked[0].1);
        reply(
            &mut local,
            [row("1|2000-01-03|2000-01-03 00:00:00+00|2.25")],
        )
        .unwrap();
        reply(
            &mut local,
            [row("4|2000-01-05|2000-01-02 12:00:00.000001+00|10.50")],
        )
        .unwrap();
        reply(&mut local, []).unwrap();
        local.ask().await;
        let micros = 129_600_000_000i64 + 43_200_000_000;
        let rows = vec![vec![
            Some(Bytes::copy_from_slice(&4i32.to_be_bytes())),
            Some(Bytes::copy_from_slice(&micros.to_be_bytes())),
            binary(NUMERIC_OID, "12.75"),
            binary(NUMERIC_OID, "2.5"),
            binary(INT4_OID, "2"),
        ]];
        assert_eq!(values(&mut local).await, Ok(rows));
    }

    #[test]
    fn a_numeric_has_the_digits_of_its_text() {
        for (numeric, precision, scale) in [
            ("12.50", 4, 2),
            ("-12.50", 4, 2),
            ("1250e-2", 4, 2),
            ("1.5E+3", 4, 0),
            ("1e3", 4, 0),
            ("0.001", 4, 3),
            ("1e-3", 4, 3),
            ("7", 1, 0),
        ] {
            assert_eq!(digits(numeric), Some((precision, scale)), "{numeric}");
        }
        // More digits than DataFusion keeps, on either side of the point.
        let long = format!("0.{}1", "0".repeat(254));
        for numeric in [long.as_str(), "1e38", "1e-38", "1e99999999999999999999"] {
            assert_eq!(digits(numeric), None, "{numeric}");
        }
    }

    #[tokio::test]
    async fn a_numeric_parameter_is_read_as_it_is_written() {
        let table = [("id", INT8_OID, -1), ("price", NUMERIC_OID, numeric(10, 2))];
        let sql = "SELECT id FROM t WHERE price < $1 ORDER BY id";
        let described = [("id", INT8_OID, -1)];
        let ids = |price: &'static str| async move {
            let params: [(i16, Option<&[u8]>); 1] = [(0, Some(price.as_bytes()))];
            let mut local = bound(sql, &params, &[], &[NUMERIC_OID], &described, 0);
            local.ask().await;
            reply(&mut local, [columns(&table)]).unwrap();
            for shard in local.ask().await {
                reply(&mut local, (shard.0 == 0).then(|| row("1|999.99"))).unwrap();
            }
            local.ask().await;
            values(&mut local).await.map(|rows| rows.len())
        };

        for price in ["1000", "1e3", "1.0E+3", " 1000.000 ", "100000e-2"] {
            assert_eq!(ids(price).await, Ok(1), "{price}");
        }
        for price in ["999.99", "9.9999e2", "-1e3", "0"] {
            assert_eq!(ids(price).await, Ok(0), "{price}");
        }
        // One that DataFusion can't keep fails: it isn't rounded.
        let small = format!("0.{}1", "0".repeat(254));
        let small: &'static str = small.leak();
        for price in [small, "NaN", "one"] {
            assert!(ids(price).await.is_err(), "{price}");
        }
    }

    #[tokio::test]
    async fn a_prepared_statement_fails_that_is_not_as_the_shard_describes_it() {
        let unsupported = |why: String| why.starts_with(&with_sqlstate(UNSUPPORTED, ""));
        let sql = "SELECT id, code FROM t WHERE code = $1 ORDER BY id";
        let params: [(i16, Option<&[u8]>); 1] = [(0, Some(b"fr"))];
        // The answer to a statement sent after the tables' columns, with a
        // shard's row.
        async fn answered(mut local: Local) -> Result<Vec<Vec<Option<Bytes>>>, String> {
            local.ask().await;
            reply(&mut local, [columns(&T)]).unwrap();
            for shard in local.ask().await {
                reply(&mut local, (shard.0 == 0).then(|| row("300000|fr"))).unwrap();
            }
            local.ask().await;
            values(&mut local).await
        }
        let described = [("id", INT8_OID, -1), ("code", TEXT_OID, -1)];

        // A parameter of a type that isn't read, or with a value that isn't
        // of its type, or one too few.
        for types in [vec![114], vec![INT8_OID], vec![TEXT_OID, TEXT_OID]] {
            let local = bound(sql, &params, &[], &types, &described, 0);
            assert!(unsupported(answered(local).await.unwrap_err()));
        }
        // A column of a type that isn't read, or that its values aren't of,
        // or that isn't there.
        for described in [
            vec![("id", INT8_OID, -1), ("code", 114, -1)],
            vec![("id", INT2_OID, -1), ("code", TEXT_OID, -1)],
            vec![("id", INT8_OID, -1)],
        ] {
            let local = bound(sql, &params, &[], &[TEXT_OID], &described, 0);
            assert!(unsupported(answered(local).await.unwrap_err()));
        }

        // As described, it has its answer: the first rows the client
        // fetches of it.
        // In a format that there isn't, it has none.
        let local = bound(sql, &params, &[0, 2], &[TEXT_OID], &described, 0);
        assert!(unsupported(answered(local).await.unwrap_err()));

        let local = bound(sql, &params, &[], &[TEXT_OID], &described, 1);
        let row = vec![Some(Bytes::from("300000")), Some(Bytes::from("fr"))];
        assert_eq!(answered(local).await, Ok(vec![row]));
    }
}
