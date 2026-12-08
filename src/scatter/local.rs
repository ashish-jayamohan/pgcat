//! The answer to a statement that takes the rows of every shard together: a
//! join, a GROUP BY, an ORDER BY, a window. DataFusion plans it, the shards
//! are asked for the rows of their tables that the plan reads, and
//! DataFusion runs the plan on them, in pgcat.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::mem;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, AsArray, Decimal128Array, Decimal256Array, Float32Array,
    Float64Array, RecordBatch, RecordBatchOptions, StringArray, StringBuilder,
};
use datafusion::arrow::compute::{cast, cast_with_options, CastOptions, SortOptions};
use datafusion::arrow::datatypes::{
    i256, DataType, Date32Type, Field, Float32Type, Float64Type, Schema as Columns, SchemaRef,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
};
use datafusion::catalog::{MemorySchemaProvider, Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{plan_datafusion_err, plan_err, DFSchema, ScalarValue, TableReference};
use datafusion::config::{ConfigOptions, Dialect};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryReservation, TrackConsumersPool,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::{SendableRecordBatchStream, SpillFile, TaskContext};
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{
    expr, AggregateUDF, ColumnarValue, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder,
    Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableProviderFilterPushDown,
    TableType, Volatility,
};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    execute_stream, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::unparser::dialect::PostgreSqlDialect;
use datafusion::sql::unparser::Unparser;
use futures::StreamExt;
use parking_lot::Mutex;
use tokio::runtime::{Handle, Runtime, RuntimeFlavor};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::avg::{read_as_numbers, Avg, Round};
use super::checked;
use super::zone::{arrow_zone, local_times, whole_minutes, zoned_text};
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
const TIME_OID: i32 = 1083;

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
/// How much stack DataFusion's expression planner, optimizer and SQL parser
/// keep in a debug build before they go on on a new one, and how large the
/// new one is. The 128 KiB they keep by default are too little there: what
/// they call between two checks takes more in a debug build, and a nested
/// query ran off the end of a client's stack.
const DEBUG_STACK_KEPT: usize = 1 << 20;
const DEBUG_STACK_NEW: usize = 4 << 20;

/// A statement that DataFusion answers in pgcat.
pub struct Local {
    sql: String,
    /// Says which of its tables are sharded.
    schema: Arc<Schema>,
    shards: usize,
    context: SessionContext,
    /// The session's TimeZone, as Arrow reads it. `None` if it can't.
    zone: Option<String>,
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
    /// how many bytes of text they took, and their values column by column.
    rows: usize,
    buffered: usize,
    values: Vec<StringBuilder>,
    /// The memory the shards' rows take, out of what DataFusion may use,
    /// and how much of it the rows in batches do.
    memory: MemoryReservation,
    memory_limit: usize,
    disk_limit: u64,
    kept: usize,
    /// When set, `SpillableJoin` rewrites equijoins from `HashJoinExec` to
    /// `SortMergeJoinExec`. Left off while inputs fit in memory so fast
    /// in-memory hash joins pay no sort overhead.
    spill_joins: Arc<AtomicBool>,
    /// Whether any result batch has already been returned to the client.
    sent_rows: bool,
    /// Its answer, once every read has its rows.
    answer: Option<Answer>,
    /// What the client gets ahead of the answer's next rows.
    description: BytesMut,
    /// Why it has no answer, until the client is told.
    failure: Option<String>,
    /// How a client binds it, if it's a prepared statement.
    bound: Option<Bound>,
    /// The columns of its answer, as a shard describes the statement:
    /// Postgres says what DataFusion's answer has to be read as.
    columns: Vec<FieldDescription>,
    /// The slots of the statements running at once, and the one it holds
    /// from the first time it asks the shards until it's dropped.
    slots: Arc<Slots>,
    slot: Option<Slot>,
}

/// A prepared statement as a client binds it, and as a shard describes it.
struct Bound {
    /// The values of its parameters, and the formats of its answer's.
    params: BindParams,
    /// The types of its parameters.
    types: Vec<i32>,
    /// The most rows of its answer that the client fetches, if not all.
    fetch: Option<usize>,
}

/// The reads of the shards' tables that a plan makes, each by the query a
/// shard is asked for its rows with.
type Reads = Arc<Mutex<BTreeMap<String, Read>>>;

/// Some rows of some columns of a table.
struct Read {
    /// Whether each shard has rows of its own for it.
    sharded: bool,
    columns: SchemaRef,
    /// Whether the shards were asked for it.
    asked: bool,
    /// The rows they replied with so far, while kept in memory.
    rows: Vec<RecordBatch>,
    /// Temporary files written once the buffered rows outgrow memory.
    spilled: Vec<Arc<dyn SpillFile>>,
    manager: Option<SpillManager>,
}

impl fmt::Debug for Read {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Read")
            .field("sharded", &self.sharded)
            .field("asked", &self.asked)
            .field("rows", &self.rows.len())
            .field("spilled", &self.spilled.len())
            .finish()
    }
}

impl Local {
    /// A `sql` statement for the tables of `schema` on this many `shards`.
    /// It keeps at most `memory` bytes in RAM, spilling to up to `disk` bytes
    /// of temporary files when `disk > 0`, and fails if it needs more.
    pub fn new(
        sql: &str,
        schema: Arc<Schema>,
        shards: usize,
        memory: usize,
        disk: u64,
    ) -> Option<Local> {
        if cfg!(debug_assertions) {
            recursive::set_minimum_stack_size(DEBUG_STACK_KEPT);
            recursive::set_stack_allocation_size(DEBUG_STACK_NEW);
        }
        let spilling = disk > 0;
        let mut config = SessionConfig::new()
            .with_default_catalog_and_schema(CATALOG, NO_SCHEMA)
            // One partition at a time: avoids inter-partition memory races when spilling.
            .with_target_partitions(1)
            // As in Postgres, 1.5 is a numeric.
            .set_bool("datafusion.sql_parser.parse_float_as_decimal", true);
        config = if spilling {
            let merge_reserve = if memory >= 131_072 {
                (memory / 32).min(4 << 20)
            } else {
                0
            };
            let batch_size = (memory / 16_384).clamp(16, 8192);
            config
                .with_batch_size(batch_size)
                .with_sort_spill_reservation_bytes(merge_reserve)
        } else {
            config.with_sort_spill_reservation_bytes(0)
        };
        let disk_manager = if spilling {
            DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::OsTmpDirectory)
                .with_max_temp_directory_size(disk)
        } else {
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled)
        };
        let pool = Arc::new(TrackConsumersPool::new(
            FairSpillPool::new(memory),
            NonZeroUsize::new(5).unwrap(),
        ));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .with_disk_manager_builder(disk_manager)
            .build_arc()
            .ok()?;
        let spill_joins = Arc::new(AtomicBool::new(false));
        let context = if spilling {
            // Rewrite equijoins to SortMergeJoin before EnforceSorting when
            // `spill_joins` is set, so joins spill under target_partitions = 1
            // while in-memory joins keep HashJoinExec.
            let mut rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> =
                vec![Arc::new(SpillableJoin(Arc::clone(&spill_joins)))];
            rules.extend(PhysicalOptimizer::new().rules);
            let state = SessionStateBuilder::new()
                .with_config(config)
                .with_runtime_env(runtime.clone())
                .with_default_features()
                .with_physical_optimizer_rules(rules)
                .build();
            SessionContext::new_with_state(state)
        } else {
            SessionContext::new_with_config_rt(config, runtime.clone())
        };
        context.register_udaf(AggregateUDF::from(Avg::new()));
        context.register_udf(ScalarUDF::from(Round::new()));

        Some(Local {
            sql: sql.into(),
            schema,
            shards,
            zone: Some("UTC".into()),
            memory: MemoryConsumer::new("the shards' rows").register(&runtime.memory_pool),
            memory_limit: memory,
            disk_limit: disk,
            kept: 0,
            spill_joins,
            sent_rows: false,
            context,
            tables: None,
            plan: None,
            reads: Reads::default(),
            asked: VecDeque::new(),
            rows: 0,
            buffered: 0,
            values: vec![],
            answer: None,
            description: BytesMut::new(),
            failure: None,
            bound: None,
            columns: vec![],
            slots: engine_slots(),
            slot: None,
        })
    }

    /// The statement in a session of this TimeZone: UTC if none is said.
    pub fn in_zone(mut self, time_zone: Option<&str>) -> Local {
        self.zone = time_zone.map_or(Some("UTC".into()), arrow_zone);
        let zone = self.zone.as_ref().and_then(|zone| zone.parse().ok());
        let state = self.context.state_ref();
        state.write().config_mut().options_mut().execution.time_zone = zone;
        self
    }

    /// The statement as a prepared one, bound with `params`, of whose
    /// answer the client's Execute fetches `rows` at most: all, if none. A
    /// client has the description of its rows from the shard that
    /// describes it, not from this.
    pub fn bind(mut self, params: BindParams, rows: i32) -> Local {
        self.bound = Some(Bound {
            params,
            types: vec![],
            fetch: usize::try_from(rows).ok().filter(|rows| *rows > 0),
        });
        self
    }

    /// The session's zone, as Arrow reads it. A statement fails before any
    /// is read in a zone it can't.
    fn zone(&self) -> &str {
        self.zone.as_deref().unwrap_or("UTC")
    }

    /// Whether it's a prepared statement that a client bound.
    pub fn bound(&self) -> bool {
        self.bound.is_some()
    }

    /// The queries to send next, each to its shard, having read the replies
    /// to those before. None once it has its answer, or can't have one:
    /// `rows` returns either.
    pub async fn ask(&mut self) -> Vec<(usize, String)> {
        // A statement that can't have a slot fails before any shard is asked
        // for its rows, rather than wait for one with the client's
        // connection to the shards held.
        if self.slot.is_none() && self.failure.is_none() {
            match self
                .slots
                .take(crate::config::get_scatter_query_concurrency())
            {
                Some(slot) => self.slot = Some(slot),
                None => {
                    self.failure = Some(with_sqlstate(
                        ENGINE_BUSY,
                        "too many statements are running in pgcat at once \
                         (general.scatter_query_concurrency)",
                    ));
                    return vec![];
                }
            }
        }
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
                if self.zone.is_none() {
                    return plan_err!("pgcat doesn't read the session's TimeZone");
                }
                // Planning takes time and CPU for a large statement, so it
                // runs on the engine's runtime and not on the one that serves
                // every client's socket.
                let (sql, state) = (self.sql.clone(), state.clone());
                let params = self.params()?;
                let fetch = self.bound.as_ref().and_then(|bound| bound.fetch);
                let planned = on_engine(async move {
                    let mut statement = state.sql_to_statement(&sql, &Dialect::PostgreSQL)?;
                    refuse_unconstrained_numeric_casts(&statement)?;
                    strip_c_collation(&mut statement);
                    checked::cut_varchar(&mut statement);
                    checked::refuse_char(&statement)?;
                    rewrite_outer_using(&mut statement)?;
                    refuse_outer_using(&statement)?;
                    let plan = match state.statement_to_plan(statement.clone()).await {
                        // Two columns of one name, which only DataFusion minds.
                        Err(error) if error.to_string().contains("unique expression names") => {
                            state
                                .statement_to_plan(checked::named_apart(statement))
                                .await?
                        }
                        plan => plan?,
                    };
                    let plan = checked::literals(plan)?;
                    let mut plan = plan.with_param_values(params)?;
                    plan = uuid_literals(plan)?;
                    plan = read_as_numbers(plan)?;
                    plan = round_int_casts(plan)?;
                    plan = guard_unconstrained_numeric(plan)?;
                    plan = checked::arithmetic(plan)?;
                    plan = guard_numeric_arithmetic(plan)?;
                    plan = guard_intervals_and_numeric_scale(plan)?;
                    plan = local_times(plan, state.config_options())?;
                    if let Some(rows) = fetch {
                        plan = LogicalPlanBuilder::from(plan)
                            .limit(0, Some(rows))?
                            .build()?;
                    }
                    SQLOptions::new()
                        .with_allow_ddl(false)
                        .with_allow_dml(false)
                        .with_allow_statements(false)
                        .verify_plan(&plan)?;
                    state.optimize(&plan)
                })
                .await?;
                self.plan.insert(planned)
            }
        };
        // Before DataFusion runs, spill any leftover in-memory batches once
        // spilling has started so operators get the full memory budget, and
        // switch equijoins to SortMergeJoin so they can spill too.
        // Spilling writes files, so it runs on a thread that may block.
        // The check is quick, and only writing the files needs a thread
        // that may block: nothing spills while this statement plans.
        let spilling = || {
            self.reads
                .lock()
                .values()
                .any(|read| !read.spilled.is_empty())
        };
        if self.asked.is_empty() && self.disk_limit > 0 && spilling() {
            let (reads, env) = (self.reads.clone(), self.context.runtime_env());
            on_engine_blocking(move || spill_buffered(env, &mut reads.lock())).await?;
            self.kept = 0;
            self.memory.try_resize(0)?;
            self.spill_joins.store(true, Ordering::Relaxed);
        }
        // Planning how it runs finds the reads it makes (`Remote::scan`).
        let plan = physical_plan(plan.clone(), state).await?;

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
            // A client that bound it has its description from the shard.
            if self.bound.is_none() {
                let fields = self.columns.clone();
                self.description = BytesMut::from(&RowDescription { fields });
            }
            tracing::debug!("datafusion execute");
            self.answer = Some(Answer::start(plan, self.context.task_ctx()));
        }
        Ok(asked)
    }

    /// Reads a message of a shard's reply to the query it was sent. `Err`
    /// is why the statement fails.
    pub fn read(&mut self, message: &[u8]) -> std::result::Result<(), String> {
        self.take(message).map_err(failure)
    }

    fn take(&mut self, message: &[u8]) -> Result<()> {
        match *message.first().ok_or_else(|| unreadable(()))? {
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
                    self.columns = columns.fields;
                    return Ok(());
                };
                // The rows of a read have the columns that were asked for.
                let Some(table) = tables.pop_front() else {
                    return Ok(());
                };
                let column = |column: &FieldDescription| {
                    let of = column_type(column.type_oid, column.type_modifier, self.zone());
                    if of == DataType::Null && column.type_oid == NUMERIC_OID {
                        Field::new(&column.name, DataType::Utf8, true).with_metadata(HashMap::from(
                            [(UNCONSTRAINED_NUMERIC.into(), String::new())],
                        ))
                    } else if column.type_oid == UUID_OID {
                        Field::new(&column.name, of, true)
                            .with_metadata(HashMap::from([(UUID.into(), String::new())]))
                    } else {
                        Field::new(&column.name, of, true)
                    }
                };
                let columns: Vec<_> = columns.fields.iter().map(column).collect();
                let schema = table.schema().unwrap_or_default();
                // A table named without its schema may be sharded in one
                // schema and not in another: pgcat can't tell which shards
                // to read it on.
                let Some(sharded) = self.schema.is_sharded(schema, table.table()) else {
                    return plan_err!(
                        "table {} is sharded in one schema and not in another: name its schema",
                        table.table()
                    );
                };
                let remote = Remote {
                    name: name(&table),
                    sharded,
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
                if self.disk_limit > 0 && self.rows > 0 {
                    let batch_bytes = (self.memory_limit / 32).clamp(4096, 1 << 20);
                    if self.buffered + message.len() > batch_bytes {
                        self.batch()?;
                    }
                }
                self.memory.try_grow(message.len())?;
                self.buffered += message.len();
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
        self.buffered = 0;
        let mut reads = self.reads.lock();
        let Some(sql) = self.asked.front().filter(|_| rows > 0) else {
            return Ok(());
        };
        let Some(columns_schema) = reads.get(sql).map(|r| r.columns.clone()) else {
            return Ok(());
        };

        // The arrays the text becomes take memory before the text's is given
        // back: as much as the text, or a fixed width a row.
        let converted =
            values
                .iter()
                .zip(columns_schema.fields())
                .map(
                    |(text, column)| match column.data_type().primitive_width() {
                        Some(width) => width * rows,
                        None => text.values_slice().len() + mem::size_of_val(text.offsets_slice()),
                    },
                );
        self.memory.try_grow(converted.sum())?;

        // A value that isn't of its column's type fails the statement.
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        let columns = values
            .into_iter()
            .zip(columns_schema.fields())
            .map(|(mut text, column)| {
                let mut text = text.finish();
                if let DataType::Timestamp(_, Some(_)) = column.data_type() {
                    text = text.iter().map(|text| text.map(whole_minutes)).collect();
                }
                cast_with_options(&text, column.data_type(), &strict)
            });
        let columns = columns.collect::<Result<Vec<_>, _>>()?;
        // Rows with no columns are still as many rows.
        let rows = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(columns_schema, columns, &rows)?;
        let size = batch.get_array_memory_size();

        // Keep at most a quarter of the memory budget in buffered shard rows
        // when spilling is enabled, leaving the rest for DataFusion operators.
        if self.disk_limit > 0 && self.kept + size > self.memory_limit / 4 {
            reads.get_mut(sql).unwrap().rows.push(batch);
            // A shard's reply is read synchronously, so the files are
            // written here, but not on a thread that other clients wait for.
            let env = self.context.runtime_env();
            blocking(|| spill_buffered(env, &mut reads))?;
            self.kept = 0;
            self.memory.try_resize(0)?;
        } else {
            // They take the memory of their batch now, not of a shard's reply.
            self.kept += size;
            self.memory.try_resize(self.kept)?;
            reads.get_mut(sql).unwrap().rows.push(batch);
        }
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
        let batch = match answer.next().await.transpose() {
            Ok(Some(batch)) => {
                self.sent_rows = true;
                batch
            }
            Ok(None) => {
                self.answer = None;
                return Ok(Some((reply, 0)));
            }
            Err(error)
                if !self.sent_rows
                    && self.disk_limit > 0
                    && !is_disk_limit(&error)
                    && matches!(error.find_root(), DataFusionError::ResourcesExhausted(_))
                    && !self.spill_joins.swap(true, Ordering::Relaxed) =>
            {
                // The first batch failed with OOM before any row went to the
                // client: drop the hash-join plan, spill buffered shard rows,
                // and retry once with SortMergeJoin enabled.
                let Some(batch) = self.retry_spilling().await.map_err(failure)? else {
                    self.answer = None;
                    return Ok(Some((reply, 0)));
                };
                self.sent_rows = true;
                batch
            }
            Err(error) => return Err(failure(error)),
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

    async fn retry_spilling(&mut self) -> Result<Option<RecordBatch>> {
        // The failed answer gives back its memory once its task has ended.
        if let Some(answer) = self.answer.take() {
            answer.stop().await;
        }
        let (reads, env) = (self.reads.clone(), self.context.runtime_env());
        on_engine_blocking(move || spill_buffered(env, &mut reads.lock())).await?;
        self.kept = 0;
        self.memory.try_resize(0)?;
        let Some(logical) = &self.plan else {
            return Ok(None);
        };
        let physical = physical_plan(logical.clone(), self.context.state()).await?;
        let mut answer = Answer::start(physical, self.context.task_ctx());
        let batch = answer.next().await.transpose()?;
        self.answer = Some(answer);
        Ok(batch)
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
            let of = match column_type(type_oid, -1, self.zone()) {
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
    /// reads it: of the type a shard says the column is of, in the format
    /// a prepared statement's Bind asks for, or in text.
    fn columns(&self, batch: &RecordBatch) -> Result<Vec<Vec<Option<Bytes>>>> {
        if self.columns.len() != batch.num_columns() {
            return plan_err!("the statement has {} columns", self.columns.len());
        }
        let formats = self
            .bound
            .as_ref()
            .map(|bound| bound.params.result_formats());
        let formats = column_formats(formats.unwrap_or_default(), batch.num_columns());
        if let Some(format) = formats.iter().find(|format| !matches!(format, 0 | 1)) {
            return plan_err!("unsupported format code: {format}");
        }
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        let columns = batch.columns().iter().zip(&self.columns).zip(formats);
        let columns = columns.map(|((column, said), format)| {
            let column = match column_type(said.type_oid, said.type_modifier, self.zone()) {
                // Any number, or an avg's text, is a numeric.
                DataType::Null
                    if said.type_oid == NUMERIC_OID
                        && (column.data_type().is_numeric()
                            || column.data_type() == &DataType::Utf8) =>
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

/// The runtime that plans and runs the statements DataFusion answers. It is
/// apart from the runtime that serves every client's and server's socket, so
/// that a statement that takes long to plan, sort or join doesn't keep that
/// runtime's threads from other clients.
fn engine() -> &'static Runtime {
    static ENGINE: OnceLock<Runtime> = OnceLock::new();
    ENGINE.get_or_init(|| {
        // Each statement runs as one partition, so it keeps one thread busy
        // at a time: more threads than statements may run would be idle.
        // A reload of `scatter_query_concurrency` doesn't change them.
        let cores = std::thread::available_parallelism().map_or(2, |threads| threads.get());
        let threads = cores
            .min(crate::config::get_scatter_query_concurrency())
            .max(1);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name(ENGINE_THREAD)
            // As much stack as the threads of pgcat's own runtime have: a
            // statement that nests its subqueries takes much of it.
            .thread_stack_size(crate::upstream_main::THREAD_STACK)
            .enable_all()
            .build()
            .expect("the query engine's runtime can't start")
    })
}

/// The statements the engine runs at once in the whole process, as many as
/// `general.scatter_query_concurrency` says at the time one starts. With each
/// one's `scatter_memory_limit` and `scatter_disk_limit`, they bound the
/// memory and disk the engine takes in all.
fn engine_slots() -> Arc<Slots> {
    // Tests run many statements at once in one process, and a bound shared
    // by all of them would fail some at random: each statement of a test
    // has slots of its own, and the test of the bound makes its own.
    if cfg!(test) {
        return Arc::default();
    }
    static SLOTS: OnceLock<Arc<Slots>> = OnceLock::new();
    SLOTS.get_or_init(Arc::default).clone()
}

/// How many statements are running.
#[derive(Default)]
struct Slots {
    running: AtomicUsize,
}

impl Slots {
    /// A slot, if fewer than `limit` are running. The limit is the config's
    /// at the time a statement starts, so that a reload counts for the
    /// statements that start after it; one that lowers it doesn't stop the
    /// statements already running.
    fn take(self: &Arc<Self>, limit: usize) -> Option<Slot> {
        self.running
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |running| {
                (running < limit).then_some(running + 1)
            })
            .ok()?;
        Some(Slot(self.clone()))
    }
}

/// A running statement's place among `Slots`, given back when it's dropped.
struct Slot(Arc<Slots>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Too many statements were running in the engine for one more to start.
const ENGINE_BUSY: &str = "53000";

/// The name of the engine runtime's threads.
const ENGINE_THREAD: &str = "pgcat-engine";

/// A task on another runtime, which ends if what waits for it is dropped,
/// as when the client goes away.
struct Task<T>(JoinHandle<T>);

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What a task's end was, as an error if it panicked.
fn ended<T>(result: std::result::Result<Result<T>, tokio::task::JoinError>) -> Result<T> {
    result.map_err(|error| DataFusionError::External(Box::new(error)))?
}

/// Runs `work` on the engine's runtime, and waits for it without blocking
/// the caller's.
async fn on_engine<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let mut task = Task(engine().spawn(work));
    ended((&mut task.0).await)
}

/// Runs `work`, which blocks, on the engine's threads for blocking work, and
/// waits for it without blocking the caller's runtime.
async fn on_engine_blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let mut task = Task(engine().spawn_blocking(work));
    ended((&mut task.0).await)
}

/// Runs `work`, which blocks, from synchronous code on the caller's runtime.
/// On a runtime of several threads, the thread hands its other tasks to
/// another one first, so they don't wait. A runtime of one thread (as in a
/// test) can't, and just runs it.
fn blocking<T>(work: impl FnOnce() -> T) -> T {
    match Handle::try_current().map(|runtime| runtime.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        _ => work(),
    }
}

/// How `plan` runs, planned on the engine's runtime.
async fn physical_plan(
    plan: LogicalPlan,
    state: datafusion::execution::SessionState,
) -> Result<Arc<dyn ExecutionPlan>> {
    on_engine(async move {
        let planner = state.query_planner();
        planner.create_physical_plan(&plan, &state).await
    })
    .await
}

/// The batches of an answer, as a task on the engine's runtime computes
/// them. The task computes one batch ahead of what the client was sent, and
/// ends when the answer is dropped.
struct Answer {
    batches: mpsc::Receiver<Result<RecordBatch>>,
    task: Option<Task<()>>,
}

impl Answer {
    fn start(plan: Arc<dyn ExecutionPlan>, context: Arc<TaskContext>) -> Answer {
        let (sender, batches) = mpsc::channel(1);
        let task = engine().spawn(async move {
            let mut stream = match execute_stream(plan, context) {
                Ok(stream) => stream,
                Err(error) => {
                    let _ = sender.send(Err(error)).await;
                    return;
                }
            };
            // After an error there is no next batch: the stream is dropped
            // at once, and gives back its memory.
            while let Some(batch) = stream.next().await {
                let failed = batch.is_err();
                if sender.send(batch).await.is_err() || failed {
                    break;
                }
            }
        });
        Answer {
            batches,
            task: Some(Task(task)),
        }
    }

    /// The next batch. `None` after the last.
    async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if let Some(batch) = self.batches.recv().await {
            return Some(batch);
        }
        // The task ended without another batch: it had sent the last, or
        // it panicked, which isn't the end of the rows.
        let mut task = self.task.take()?;
        match (&mut task.0).await {
            Err(error) if error.is_panic() => Some(Err(DataFusionError::External(Box::new(error)))),
            _ => None,
        }
    }

    /// Ends the task, and waits until it has dropped what it held.
    async fn stop(mut self) {
        if let Some(mut task) = self.task.take() {
            task.0.abort();
            let _ = (&mut task.0).await;
        }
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
        // DataFusion drops a client's cast of a uuid column to text, which a
        // shard needs to compare it as text: without it, a shard reads text
        // compared with the column as a uuid, and fails on one that isn't.
        // Only text a shard reads as the same uuid is asked of it, and
        // DataFusion compares the rest.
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

/// Writes every buffered batch of `reads` into temporary spill files.
fn spill_buffered(
    env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    reads: &mut BTreeMap<String, Read>,
) -> Result<()> {
    for read in reads.values_mut() {
        if read.rows.is_empty() {
            continue;
        }
        let manager = read.manager.get_or_insert_with(|| {
            let metrics = SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
            SpillManager::new(Arc::clone(&env), metrics, read.columns.clone())
        });
        let to_spill = mem::take(&mut read.rows);
        if let Some(file) = manager.spill_record_batch_and_finish(&to_spill, "shards_rows")? {
            tracing::debug!("datafusion spill: {:?}", file.path());
            read.spilled.push(file);
        }
    }
    Ok(())
}

/// Rewrites equijoins from `HashJoinExec` to `SortMergeJoinExec` when enabled
/// so they can spill to disk under single-partition execution.
#[derive(Debug)]
struct SpillableJoin(Arc<AtomicBool>);

impl PhysicalOptimizerRule for SpillableJoin {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !self.0.load(Ordering::Relaxed) {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(join) = (&*node as &dyn std::any::Any).downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if join.null_aware || join.projection.is_some() {
                return Ok(Transformed::no(node));
            }
            let Ok(smj) = SortMergeJoinExec::try_new(
                Arc::clone(join.left()),
                Arc::clone(join.right()),
                join.on().to_vec(),
                join.filter().cloned(),
                *join.join_type(),
                vec![SortOptions::default(); join.on().len()],
                join.null_equality(),
            ) else {
                return Ok(Transformed::no(node));
            };
            Ok(Transformed::yes(Arc::new(smj)))
        })
        .data()
    }

    fn name(&self) -> &str {
        "spillable_join"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Streams a read's spilled batches back from temporary files.
struct SpillScanExec {
    schema: SchemaRef,
    manager: SpillManager,
    files: Vec<Arc<dyn SpillFile>>,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for SpillScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpillScanExec")
            .field("files", &self.files.len())
            .finish()
    }
}

impl SpillScanExec {
    fn new(schema: SchemaRef, manager: SpillManager, files: Vec<Arc<dyn SpillFile>>) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            schema,
            manager,
            files,
            properties: Arc::new(properties),
        }
    }
}

impl DisplayAs for SpillScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SpillScanExec")
    }
}

impl ExecutionPlan for SpillScanExec {
    fn name(&self) -> &'static str {
        "SpillScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let manager = self.manager.clone();
        let files = self.files.clone();
        let stream = futures::stream::iter(files).flat_map(move |file| {
            match manager.read_spill_as_stream_unbuffered(file, None) {
                Ok(stream) => stream.boxed(),
                Err(error) => futures::stream::once(async move { Err(error) }).boxed(),
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream,
        )))
    }
}

/// Refuses unconstrained `::numeric` / `CAST(x AS NUMERIC)` casts, which
/// DataFusion maps to `Decimal128(38, 10)` (fixed scale 10) instead of
/// preserving PostgreSQL's input scale.
fn refuse_unconstrained_numeric_casts(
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

/// DataFusion compares text byte-by-byte (UTF-8 / `"C"` order) already, but its
/// planner rejects `COLLATE` nodes. Strip explicit `"C"` / `"POSIX"` collations
/// so statements that fall back to DataFusion (e.g. parameterized LIMIT/OFFSET)
/// still succeed, while leaving other collations to fail with 0A000.
fn strip_c_collation(statement: &mut datafusion::sql::parser::Statement) {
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
/// after `rewrite_outer_using`, as in parentheses, in a set operation inside
/// another, in a subquery of an expression, or one whose sides or USING
/// names the rewrite doesn't take. DataFusion's answer would
/// have the left side's columns, which are NULL where only the right side
/// has the row.
fn refuse_outer_using(statement: &datafusion::sql::parser::Statement) -> Result<()> {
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
    // A set operation's sides aren't queries of their own, which the
    // visitor would see: they're looked into here.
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
/// explicit `ON l.c = r.c` joins and replaces unqualified references to `c` with
/// `r.c` (RIGHT) or `COALESCE(l.c, r.c)` (FULL). DataFusion's planner otherwise
/// projects only the left side's column for outer `USING` joins.
///
/// `SELECT *` over such a join is refused: its columns would have to be
/// listed to merge them, and DataFusion's would be wrong.
fn rewrite_outer_using(statement: &mut datafusion::sql::parser::Statement) -> Result<()> {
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

    // DataFusion's NATURAL join has the left side's columns, which a RIGHT
    // or FULL one has as NULL where only the right side has the row.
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
                // both its sides, and DataFusion can't tell which one a
                // USING or NATURAL join means: Postgres means the merged
                // one, which only an outer join rewritten here has. A
                // USING join on other columns only is planned as it is.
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

    // A name in a subquery may be of the subquery's own tables, as Postgres
    // reads it: only the names outside any subquery are replaced.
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
const UUID: &str = "pgcat.uuid";

/// A shard writes a uuid in lower case with hyphens, and DataFusion compares
/// a uuid column's text as text. A text literal (or parameter) compared with
/// a uuid column is written the same way first, as Postgres reads it as a
/// uuid in any of its spellings. One compared with the column cast to text
/// is compared as text, as Postgres does. One compared with another
/// expression of the column, such as COALESCE, NULLIF or CASE, which keep
/// the uuid type in Postgres, is refused unless it's written as a shard
/// writes it already.
fn uuid_literals(plan: LogicalPlan) -> Result<LogicalPlan> {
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
        // `value` as it's compared with `other`.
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
/// Postgres compares what it's in as text.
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

/// `text` as Postgres reads a uuid, written as it writes one: lower case,
/// with hyphens. Postgres takes 32 hex digits, with a hyphen after any group
/// of four but the last, in braces or not, and nothing else.
fn pg_uuid(text: &str) -> Option<String> {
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

/// The SQLSTATE of text that isn't a value of its type.
const INVALID_TEXT: &str = "22P02";

/// A statement the engine refuses, with the SQLSTATE Postgres gives.
#[derive(Debug)]
struct Refusal(&'static str, String);

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.1)
    }
}

impl std::error::Error for Refusal {}

/// Rewrites `CAST(x AS int2|int4|int8)` so decimals round half-away-from-zero
/// and floats round half-to-even (`rint`), matching PostgreSQL instead of
/// Arrow's default truncation toward zero.
fn round_int_casts(plan: LogicalPlan) -> Result<LogicalPlan> {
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

/// Rounds `Decimal128`/`Decimal256` half-away-from-zero to scale 0.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PgRoundDecimal {
    signature: Signature,
}

impl PgRoundDecimal {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PgRoundDecimal {
    fn name(&self) -> &str {
        "pg_round_decimal"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types.first() {
            Some(DataType::Decimal128(p, s)) if *s > 0 => Ok(DataType::Decimal128((*p).max(1), 0)),
            Some(DataType::Decimal256(p, s)) if *s > 0 => Ok(DataType::Decimal256((*p).max(1), 0)),
            Some(other) => Ok(other.clone()),
            None => plan_err!("pg_round_decimal requires 1 argument"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        match array.data_type() {
            DataType::Decimal128(p, s) if *s > 0 => {
                let scale = 10_i128.pow(*s as u32);
                let half = scale / 2;
                let dec = array.as_primitive::<datafusion::arrow::datatypes::Decimal128Type>();
                let out: Decimal128Array = dec
                    .iter()
                    .map(|opt| {
                        opt.map(|v| {
                            let q = v / scale;
                            let r = v % scale;
                            if r >= half {
                                q + 1
                            } else if r <= -half {
                                q - 1
                            } else {
                                q
                            }
                        })
                    })
                    .collect();
                let out = out.with_precision_and_scale((*p).max(1), 0)?;
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            DataType::Decimal256(p, s) if *s > 0 => {
                let scale = i256::from_i128(10)
                    .pow_checked(*s as u32)
                    .map_err(|e| plan_datafusion_err!("{e}"))?;
                let half = scale / i256::from_i128(2);
                let one = i256::ONE;
                let neg_half = half.wrapping_neg();
                let dec = array.as_primitive::<datafusion::arrow::datatypes::Decimal256Type>();
                let out: Decimal256Array = dec
                    .iter()
                    .map(|opt| {
                        opt.map(|v| {
                            let q = v / scale;
                            let r = v % scale;
                            if r >= half {
                                q + one
                            } else if r <= neg_half {
                                q - one
                            } else {
                                q
                            }
                        })
                    })
                    .collect();
                let out = out.with_precision_and_scale((*p).max(1), 0)?;
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            _ => Ok(ColumnarValue::Array(array)),
        }
    }
}

/// Rounds `Float32`/`Float64` half-to-even (`rint`), matching PostgreSQL's
/// float-to-integer cast semantics.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct PgRint {
    signature: Signature,
}

impl PgRint {
    pub(super) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PgRint {
    fn name(&self) -> &str {
        "pg_rint"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        arg_types
            .first()
            .cloned()
            .ok_or_else(|| plan_datafusion_err!("pg_rint requires 1 argument"))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        match array.data_type() {
            DataType::Float32 => {
                let f = array.as_primitive::<Float32Type>();
                let out: Float32Array = f.iter().map(|v| v.map(f32::round_ties_even)).collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            DataType::Float64 => {
                let f = array.as_primitive::<Float64Type>();
                let out: Float64Array = f.iter().map(|v| v.map(f64::round_ties_even)).collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            _ => Ok(ColumnarValue::Array(array)),
        }
    }
}

/// Metadata key marking an unconstrained Postgres `numeric` column carried as
/// exact text (`Utf8`).
const UNCONSTRAINED_NUMERIC: &str = "pgcat.numeric";

fn is_unconstrained_numeric(field: &Field) -> bool {
    field.metadata().contains_key(UNCONSTRAINED_NUMERIC)
}

/// Canonical decimal string for Postgres `numeric` text equality: strips
/// leading/trailing zeros and normalizes `-0` to `0`, preserving specials.
fn canonical_numeric(text: &str) -> String {
    let text = text.trim();
    if matches!(text, "NaN" | "Infinity" | "-Infinity") {
        return text.into();
    }
    let (neg, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (int, frac) = rest.split_once('.').unwrap_or((rest, ""));
    let int = int.trim_start_matches('0');
    let frac = frac.trim_end_matches('0');
    if int.is_empty() && frac.is_empty() {
        return "0".into();
    }
    let int = if int.is_empty() { "0" } else { int };
    let sign = if neg { "-" } else { "" };
    if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    }
}

/// Canonicalizes unconstrained `numeric` text for exact `count(DISTINCT ...)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PgNumericKey {
    signature: Signature,
}

impl PgNumericKey {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PgNumericKey {
    fn name(&self) -> &str {
        "pg_numeric_key"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        let out: StringArray = array
            .as_string::<i32>()
            .iter()
            .map(|v| v.map(canonical_numeric))
            .collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Ensures unconstrained `numeric` columns (stored as exact `Utf8` text) are
/// only used where text semantics match Postgres exactly: pass-through
/// projection, `IS [NOT] NULL`, `count(col)`, and `count(DISTINCT col)` (via
/// `pg_numeric_key`). Any comparison, sort, group, join key, distinct, union,
/// or arithmetic on them is refused.
fn guard_unconstrained_numeric(plan: LogicalPlan) -> Result<LogicalPlan> {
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

fn refuse_unconstrained_numeric<T>() -> Result<T> {
    plan_err!("unconstrained numeric column can't be used in this expression")
}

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

/// Refuses numeric division (DataFusion truncates scale instead of following
/// Postgres's division scale rules) and arithmetic mixing floating-point with
/// decimal/numeric operands (where DataFusion's coercion differs from Postgres).
fn guard_numeric_arithmetic(plan: LogicalPlan) -> Result<LogicalPlan> {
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

fn is_const_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(..) => true,
        Expr::Negative(inner) => is_const_expr(inner),
        Expr::Alias(a) => is_const_expr(&a.expr),
        Expr::Cast(c) => is_const_expr(&c.expr),
        _ => false,
    }
}

/// Refuses interval comparisons/ordering/text-casts/outputs (Arrow compares
/// intervals field-by-field and formats them differently from Postgres) and
/// numeric scale mismatches (`trunc`/`round`/`ceil`/`floor` on scaled numeric,
/// `least`/`greatest` mixing scales, and `stddev`/`variance` on int or numeric).
fn guard_intervals_and_numeric_scale(plan: LogicalPlan) -> Result<LogicalPlan> {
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
fn column_type(type_oid: i32, modifier: i32, zone: &str) -> DataType {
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
        TIMESTAMPTZ_OID => DataType::Timestamp(TimeUnit::Microsecond, Some(zone.into())),
        TIME_OID => DataType::Time64(TimeUnit::Microsecond),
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
        // An instant is written as its time in its zone, and that zone's offset.
        DataType::Timestamp(_, zone) => {
            let micros = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
            let micros = cast(column, &micros)?;
            let values = micros.as_primitive::<TimestampMicrosecondType>().iter();
            match zone {
                Some(zone) => {
                    let zone: Tz = zone.parse()?;
                    let text = |micros| zoned_text(micros, &zone, timestamp_text);
                    values.map(|value| value.and_then(text)).collect()
                }
                None => values.map(|value| value.and_then(timestamp_text)).collect(),
            }
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let values = column.as_primitive::<Time64MicrosecondType>().iter();
            let text = |micros: i64| timestamp_text(micros).map(|text| text[11..].to_string());
            values.map(|value| value.and_then(text)).collect()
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
        (1, DataType::Time64(TimeUnit::Microsecond)) => {
            let micros = column.as_primitive::<Time64MicrosecondType>().iter();
            micros
                .map(|micros| Some(bytes(&micros?.to_be_bytes())))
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

fn is_disk_limit(error: &DataFusionError) -> bool {
    error.to_string().contains(
        "The used disk space during the spilling process has exceeded the allowable limit",
    )
}

/// Why the statement fails, as the client is told.
fn failure(error: DataFusionError) -> String {
    tracing::debug!("datafusion failure: {error}");
    if is_disk_limit(&error) {
        return with_sqlstate(
            LIMIT_EXCEEDED,
            "the statement takes more disk space in pgcat than scatter_disk_limit allows",
        );
    }
    if let Some(why) = checked::failure(error.find_root()) {
        return why;
    }
    if let DataFusionError::External(refused) = error.find_root() {
        if let Some(Refusal(code, why)) = refused.downcast_ref::<Refusal>() {
            return with_sqlstate(code, why);
        }
    }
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
        local_with_disk(sql, memory, 0)
    }

    fn local_with_disk(sql: &str, memory: usize, disk: u64) -> Local {
        let tables = [("public.t", true), ("public.countries", false)];
        let sharded = tables.map(|(table, sharded)| (table.to_string(), sharded));
        let schema = Schema {
            sharded: sharded.into(),
            ..Default::default()
        };
        Local::new(sql, Arc::new(schema), 3, memory, disk).unwrap()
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

    /// The statement, as a shard describes it: of no parameters, with the
    /// columns `answer`.
    fn described(mut local: Local, answer: &[(&str, i32, i32)]) -> Local {
        reply(&mut local, [parameter_description(&[]), columns(answer)]).unwrap();
        local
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
        let said = [("code", TEXT_OID, -1), ("n", INT8_OID, -1)];
        let mut local = described(local(sql, MEMORY), &said);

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
        let said = [("id", INT8_OID, -1), ("name", TEXT_OID, -1)];
        let mut local = described(local(sql, MEMORY), &said);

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
        let mut local = described(local(sql, MEMORY), &[("id", INT8_OID, -1)]);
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
        let mut local = described(local("SELECT * FROM t ORDER BY small", MEMORY), &kinds);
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

        // An instant is written in UTC. A uuid is read as text, and is a
        // uuid, as Postgres says.
        let types = "b:16|small:21|f4:700|f8:701|n:1700|u:2950|d:1082|ts:1114|tz:1184";
        let rows = [
            one.replace("04:34:56-08", "12:34:56+00"),
            two.replace("2000-01-01 00:00:00.5+02", "1999-12-31 22:00:00.5+00"),
            none.to_string(),
        ];
        local.ask().await;
        assert_eq!(answer(&mut local).await, Ok((types.into(), rows.into())));

        // A numeric has its digits in its type, or any number of them.
        assert_eq!(
            column_type(NUMERIC_OID, numeric(38, 4), "UTC"),
            DataType::Decimal128(38, 4)
        );
        assert_eq!(
            column_type(NUMERIC_OID, numeric(39, 4), "UTC"),
            DataType::Null
        );
        assert_eq!(column_type(NUMERIC_OID, -1, "UTC"), DataType::Null);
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
            // Postgres's avg of 1 and 4.
            binary(NUMERIC_OID, "2.5000000000000000"),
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

    #[tokio::test]
    async fn spilling_sort_exceeds_memory_limit_and_respects_disk_limit() {
        let sql = "SELECT id, code FROM t ORDER BY code, id";
        let pad = "x".repeat(400);
        // 3 shards * 800 rows * ~420 bytes ≈ 1 MiB, well above the 256 KiB limit.
        let said = [("id", INT8_OID, -1), ("code", TEXT_OID, -1)];
        let mut local = described(local_with_disk(sql, 256 << 10, 64 << 20), &said);
        local.ask().await;
        reply(&mut local, [columns(&T)]).unwrap();
        let asked = local.ask().await;
        for (i, _) in asked.iter().enumerate() {
            let mut msgs = Vec::with_capacity(800);
            for r in 0..800 {
                let id = i * 800 + r;
                let code = format!("{:04}_{pad}", (id * 7) % 997);
                msgs.push(row(&format!("{id}|{code}")));
            }
            reply(&mut local, msgs).unwrap();
        }
        assert!(local.ask().await.is_empty());
        let (_, rows) = answer(&mut local).await.unwrap();
        assert_eq!(rows.len(), 2400);

        // With a tiny disk limit, spilling fails cleanly with SQLSTATE 54000.
        let mut capped = described(local_with_disk(sql, 256 << 10, 64 << 10), &said);
        capped.ask().await;
        reply(&mut capped, [columns(&T)]).unwrap();
        let asked = capped.ask().await;
        let mut err = None;
        for (i, _) in asked.iter().enumerate() {
            let mut msgs = Vec::with_capacity(800);
            for r in 0..800 {
                let id = i * 800 + r;
                let code = format!("{:04}_{pad}", (id * 7) % 997);
                msgs.push(row(&format!("{id}|{code}")));
            }
            if let Err(e) = reply(&mut capped, msgs) {
                err = Some(e);
                break;
            }
        }
        let err = match err {
            Some(e) => e,
            None => {
                capped.ask().await;
                answer(&mut capped).await.unwrap_err()
            }
        };
        assert!(
            err.starts_with(&with_sqlstate(LIMIT_EXCEEDED, "")),
            "expected 54000, got: {err}"
        );
        assert!(err.contains("scatter_disk_limit"), "got: {err}");
    }

    #[tokio::test]
    async fn spilling_join_exceeds_memory_limit() {
        let sql = "SELECT a.id, b.id FROM t a JOIN t b ON a.code = b.code";
        let pad = "x".repeat(200);
        let said = [("id", INT8_OID, -1), ("id", INT8_OID, -1)];
        let mut local = described(local_with_disk(sql, 512 << 10, 64 << 20), &said);
        local.ask().await;
        reply(&mut local, [columns(&T), columns(&T)]).unwrap();
        let asked = local.ask().await;
        for (i, _) in asked.iter().enumerate() {
            let mut msgs = Vec::with_capacity(600);
            for r in 0..600 {
                let id = i * 600 + r;
                let code = format!("k{:03}_{pad}", id % 100);
                msgs.push(row(&format!("{id}|{code}")));
            }
            reply(&mut local, msgs).unwrap();
        }
        assert!(local.ask().await.is_empty());
        let (_, rows) = answer(&mut local).await.unwrap();
        assert!(!rows.is_empty());
        assert!(local.spill_joins.load(Ordering::Relaxed));

        // A join that fits in memory keeps HashJoinExec (spill_joins stays false).
        let mut small = described(local_with_disk(sql, 4 << 20, 64 << 20), &said);
        small.ask().await;
        reply(&mut small, [columns(&T), columns(&T)]).unwrap();
        let asked = small.ask().await;
        for (i, _) in asked.iter().enumerate() {
            let msgs: Vec<_> = (0..10)
                .map(|r| row(&format!("{}|k{:02}", i * 10 + r, r % 5)))
                .collect();
            reply(&mut small, msgs).unwrap();
        }
        assert!(small.ask().await.is_empty());
        let (_, rows) = answer(&mut small).await.unwrap();
        assert!(!rows.is_empty());
        assert!(!small.spill_joins.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn numeric_and_float_casts_to_int_round_like_postgres() {
        // Numeric rounds half away from zero; float rounds half to even (rint).
        let sql = "SELECT (v * 1)::int, (-v)::int, f::int FROM n ORDER BY id";
        let cols = [
            ("id", INT4_OID, -1),
            ("v", NUMERIC_OID, numeric(10, 2)),
            ("f", FLOAT8_OID, -1),
        ];
        let said = [("int4", INT4_OID, -1); 3];
        let mut local = described(local_with_disk(sql, 4 << 20, 64 << 20), &said);
        local.ask().await;
        reply(&mut local, [columns(&cols)]).unwrap();
        let asked = local.ask().await;
        assert_eq!(asked.len(), 1);
        reply(
            &mut local,
            [
                row("1|2.50|2.5"),
                row("2|3.50|3.5"),
                row("3|-2.50|-2.5"),
                row("4|1.40|-1.5"),
                row("5|1.60|0.5"),
            ],
        )
        .unwrap();
        assert!(local.ask().await.is_empty());
        let (_, rows) = answer(&mut local).await.unwrap();
        assert_eq!(
            rows,
            vec!["3|-3|2", "4|-4|4", "-3|3|-2", "1|-1|-2", "2|-2|0"]
        );
    }

    #[tokio::test]
    async fn right_and_full_join_using_merges_join_column() {
        let cols_a = [("id", INT4_OID, -1), ("tag", TEXT_OID, -1)];
        let cols_b = [("id", INT4_OID, -1), ("tag", TEXT_OID, -1)];

        // FULL JOIN USING (tag) must project COALESCE(a.tag, b.tag).
        let sql = "SELECT tag, count(*) FROM a FULL JOIN b USING (tag) GROUP BY tag ORDER BY tag";
        let said = [("tag", TEXT_OID, -1), ("count", INT8_OID, -1)];
        let mut local = described(local_with_disk(sql, 4 << 20, 64 << 20), &said);
        local.ask().await;
        reply(&mut local, [columns(&cols_a), columns(&cols_b)]).unwrap();
        let asked = local.ask().await;
        assert_eq!(asked.len(), 2);
        reply(&mut local, [row("left_only"), row("both")]).unwrap();
        reply(&mut local, [row("both"), row("right_only")]).unwrap();
        assert!(local.ask().await.is_empty());
        let (_, rows) = answer(&mut local).await.unwrap();
        assert_eq!(rows, vec!["both|1", "left_only|1", "right_only|1"]);

        // RIGHT JOIN USING (tag) must project b.tag.
        let sql = "SELECT tag FROM a RIGHT JOIN b USING (tag) ORDER BY tag";
        let said = [("tag", TEXT_OID, -1)];
        let mut local = described(local_with_disk(sql, 4 << 20, 64 << 20), &said);
        local.ask().await;
        reply(&mut local, [columns(&cols_a), columns(&cols_b)]).unwrap();
        let asked = local.ask().await;
        assert_eq!(asked.len(), 2);
        reply(&mut local, [row("left_only"), row("both")]).unwrap();
        reply(&mut local, [row("both"), row("right_only")]).unwrap();
        assert!(local.ask().await.is_empty());
        let (_, rows) = answer(&mut local).await.unwrap();
        assert_eq!(rows, vec!["both", "right_only"]);
    }

    #[tokio::test]
    async fn a_natural_right_or_full_join_is_refused() {
        // DataFusion takes the left side's column of a NATURAL join, which
        // a RIGHT or FULL one has as NULL for the right side's other rows.
        let cols = [("tag", TEXT_OID, -1)];
        for join in ["RIGHT", "FULL"] {
            for columns_of in ["*", "tag"] {
                let sql = format!("SELECT {columns_of} FROM a NATURAL {join} JOIN b ORDER BY 1");
                let said = [("tag", TEXT_OID, -1)];
                let mut local = described(local(&sql, MEMORY), &said);
                local.ask().await;
                reply(&mut local, [columns(&cols), columns(&cols)]).unwrap();
                assert_eq!(local.ask().await, [], "{sql}");
                let why = answer(&mut local).await.unwrap_err();
                assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
                assert!(why.contains("NATURAL"), "{why}");
            }
        }
    }

    #[tokio::test]
    async fn an_outer_join_using_that_isnt_rewritten_is_refused() {
        // Each of these had the left side's NULL where only the right side
        // has the row: DataFusion answered [both, NULL] for the first, where
        // Postgres answers [both, right_only].
        let cols = [("tag", TEXT_OID, -1)];
        for sql in [
            "SELECT tag FROM (a RIGHT JOIN b USING (tag)) ORDER BY 1",
            "SELECT tag FROM (a NATURAL FULL JOIN b) ORDER BY 1",
            "SELECT tag FROM a RIGHT JOIN b USING (tag) UNION ALL SELECT 'x' UNION ALL SELECT 'y'",
            "SELECT 'x' AS tag WHERE 'right_only' IN (SELECT tag FROM a RIGHT JOIN b USING (tag))",
            "SELECT (SELECT max(tag) FROM a FULL JOIN b USING (tag)) AS tag",
            "SELECT 'x' AS tag WHERE EXISTS (SELECT 1 FROM a NATURAL RIGHT JOIN b)",
        ] {
            let said = [("tag", TEXT_OID, -1)];
            let mut local = described(local(sql, MEMORY), &said);
            local.ask().await;
            reply(&mut local, [columns(&cols), columns(&cols)]).unwrap();
            assert_eq!(local.ask().await, [], "{sql}");
            let why = answer(&mut local).await.unwrap_err();
            assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
            assert!(why.contains("cannot rewrite"), "{sql}: {why}");
            assert!(why.contains("join with ON"), "{sql}: {why}");
        }
    }

    #[tokio::test]
    async fn a_join_using_after_an_outer_join_using_is_refused() {
        // The answers of a statement over a, b and c, each with a column x.
        async fn xs(sql: &str) -> Result<Vec<String>, String> {
            let cols = [("x", TEXT_OID, -1)];
            let mut local = described(local(sql, MEMORY), &[("x", TEXT_OID, -1)]);
            local.ask().await;
            reply(&mut local, [columns(&cols), columns(&cols), columns(&cols)]).unwrap();
            for (_, read) in local.ask().await {
                let rows: &[&str] = if read.contains("\"a\"") {
                    &["left_only", "both"]
                } else if read.contains("\"b\"") {
                    &["both", "right_only"]
                } else {
                    &["both", "right_only", "c_only"]
                };
                reply(&mut local, rows.iter().map(|x| row(x)))?;
            }
            local.ask().await;
            answer(&mut local).await.map(|(_, rows)| rows)
        }
        // These failed with DataFusion's "Ambiguous reference to unqualified
        // field x", where Postgres joins c on the merged x.
        for sql in [
            "SELECT x FROM a RIGHT JOIN b USING (x) JOIN c USING (x) ORDER BY 1",
            "SELECT x FROM a RIGHT JOIN b USING (x) LEFT JOIN c USING (x) ORDER BY 1",
            "SELECT x FROM a FULL JOIN b USING (x) JOIN c USING (x) ORDER BY 1",
            "SELECT x FROM a RIGHT JOIN b USING (x) NATURAL JOIN c ORDER BY 1",
        ] {
            let why = xs(sql).await.unwrap_err();
            assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
            assert!(why.contains("join with ON"), "{sql}: {why}");
        }
        // An outer join after one is rewritten on the merged column too.
        let sql = "SELECT x FROM a FULL JOIN b USING (x) FULL JOIN c USING (x) ORDER BY 1";
        let all = ["both", "c_only", "left_only", "right_only"];
        assert_eq!(xs(sql).await, Ok(all.map(String::from).to_vec()));

        // A join USING a column that isn't the merged one is answered, as
        // Postgres answers it: b's y is the only y left of c.
        let sql = "SELECT x, y FROM a RIGHT JOIN b USING (x) JOIN c USING (y) ORDER BY 1";
        let said = [("x", TEXT_OID, -1), ("y", INT4_OID, -1)];
        let mut local = described(local(sql, MEMORY), &said);
        local.ask().await;
        let x = [("x", TEXT_OID, -1)];
        let b = [("x", TEXT_OID, -1), ("y", INT4_OID, -1)];
        let c = [("y", INT4_OID, -1)];
        reply(&mut local, [columns(&x), columns(&b), columns(&c)]).unwrap();
        for (_, read) in local.ask().await {
            let rows: &[&str] = if read.contains("\"a\"") {
                &["left_only", "both"]
            } else if read.contains("\"b\"") {
                &["both|1", "right_only|2"]
            } else {
                &["1", "2", "3"]
            };
            reply(&mut local, rows.iter().map(|x| row(x))).unwrap();
        }
        assert!(local.ask().await.is_empty());
        let (_, rows) = answer(&mut local).await.unwrap();
        assert_eq!(rows, ["both|1", "right_only|2"]);
    }

    #[tokio::test]
    async fn a_name_in_a_subquery_is_not_the_merged_column() {
        // The answer of a statement over a, b and c, each with a column x,
        // and d, with a column y.
        async fn xs(sql: &str) -> Result<Vec<String>, String> {
            let x = [("x", TEXT_OID, -1)];
            let mut local = described(local(sql, MEMORY), &x);
            local.ask().await;
            let tables = ["a", "b", "c", "d"].into_iter();
            let tables = tables.filter(|table| sql.contains(&format!(" {table} ")));
            let y = [("y", TEXT_OID, -1)];
            let cols = tables.map(|table| columns(if table == "d" { &y } else { &x }));
            reply(&mut local, cols.collect::<Vec<_>>())?;
            for (_, read) in local.ask().await {
                let rows: &[&str] = if read.contains("\"a\"") {
                    &["left_only", "both"]
                } else if read.contains("\"b\"") {
                    &["both", "right_only"]
                } else if read.contains("\"c\"") {
                    &["both", "right_only", "c_only"]
                } else {
                    &["right_only"]
                };
                reply(&mut local, rows.iter().map(|x| row(x)))?;
            }
            local.ask().await;
            answer(&mut local).await.map(|(_, rows)| rows)
        }
        let both = ["both".to_string(), "right_only".to_string()];
        // Postgres reads x in the subquery as c's: every row passes. It was
        // b.x, which no row of b has as 'c_only', and so no row passed.
        let sql = "SELECT x FROM a RIGHT JOIN b USING (x) \
                   WHERE EXISTS (SELECT 1 FROM c WHERE x = 'c_only') ORDER BY 1";
        assert_eq!(xs(sql).await.as_deref(), Ok(&both[..]));

        // One that means the merged column fails, rather than answer with
        // one side's.
        let sql = "SELECT x FROM a RIGHT JOIN b USING (x) \
                   WHERE EXISTS (SELECT 1 FROM d WHERE d.y = x) ORDER BY 1";
        let why = xs(sql).await.unwrap_err();
        assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");

        // A subquery without the name runs as before.
        let sql = "SELECT x FROM a RIGHT JOIN b USING (x) WHERE x IN (SELECT y FROM d ) ORDER BY 1";
        assert_eq!(xs(sql).await, Ok(vec!["right_only".into()]));
        let sql = "SELECT x FROM a RIGHT JOIN b USING (x) \
                   WHERE (SELECT max(y) FROM d ) = 'right_only' ORDER BY 1";
        assert_eq!(xs(sql).await.as_deref(), Ok(&both[..]));
    }

    /// A function that takes a while, and keeps the names of the threads
    /// that plan and run it.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Slow {
        signature: Signature,
    }

    static SLOW_THREADS: Mutex<Vec<String>> = Mutex::new(Vec::new());

    fn this_thread() -> String {
        std::thread::current()
            .name()
            .unwrap_or_default()
            .to_string()
    }

    impl ScalarUDFImpl for Slow {
        fn name(&self) -> &str {
            "slow"
        }
        fn signature(&self) -> &Signature {
            &self.signature
        }
        fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
            SLOW_THREADS.lock().push(this_thread());
            Ok(arg_types[0].clone())
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            SLOW_THREADS.lock().push(this_thread());
            std::thread::sleep(std::time::Duration::from_millis(300));
            Ok(args.args[0].clone())
        }
    }

    #[tokio::test]
    async fn a_slow_statement_runs_apart_from_the_clients_runtime() {
        let sql = "SELECT slow(id) AS id FROM t";
        let mut local = described(local(sql, MEMORY), &[("id", INT8_OID, -1)]);
        let slow = Slow {
            signature: Signature::any(1, Volatility::Volatile),
        };
        local.context.register_udf(ScalarUDF::from(slow));
        local.ask().await;
        reply(&mut local, [columns(&T)]).unwrap();
        for _ in local.ask().await {
            reply(&mut local, [row("1")]).unwrap();
        }

        // This test's runtime has one thread: another task of it goes on
        // while the statement runs, as it couldn't if the statement ran on it.
        let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ticking = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                ticking.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        });
        assert_eq!(local.ask().await, []);
        let (_, rows) = answer(&mut local).await.unwrap();
        ticker.abort();
        assert_eq!(rows, ["1", "1", "1"]);
        assert!(ticks.load(Ordering::Relaxed) > 10, "{ticks:?}");
        let threads = SLOW_THREADS.lock().clone();
        assert!(threads.len() >= 2, "{threads:?}");
        assert!(
            threads.iter().all(|name| name == ENGINE_THREAD),
            "{threads:?}"
        );
    }

    #[tokio::test]
    async fn a_table_sharded_in_one_schema_and_not_another_is_refused() {
        let tables = [("public.t", true), ("archive.t", false)];
        let schema = Schema {
            sharded: tables
                .map(|(table, sharded)| (table.to_string(), sharded))
                .into(),
            ..Default::default()
        };
        let sql = "SELECT count(*) AS n FROM t";
        let local = Local::new(sql, Arc::new(schema), 3, MEMORY, 0).unwrap();
        let mut local = described(local, &[("n", INT8_OID, -1)]);
        local.ask().await;
        let why = reply(&mut local, [columns(&T)]).unwrap_err();
        assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
        assert!(why.contains("name its schema"), "{why}");
    }

    #[tokio::test]
    async fn select_star_over_a_right_or_full_join_using_is_refused() {
        let cols = [("id", INT4_OID, -1), ("tag", TEXT_OID, -1)];
        for join in ["RIGHT", "FULL"] {
            let sql = format!("SELECT * FROM a {join} JOIN b USING (tag)");
            let said = [
                ("tag", TEXT_OID, -1),
                ("id", INT4_OID, -1),
                ("id", INT4_OID, -1),
            ];
            let mut local = described(local(&sql, MEMORY), &said);
            local.ask().await;
            reply(&mut local, [columns(&cols), columns(&cols)]).unwrap();
            assert_eq!(local.ask().await, []);
            let why = answer(&mut local).await.unwrap_err();
            assert!(why.starts_with(&with_sqlstate(UNSUPPORTED, "")), "{why}");
            assert!(why.contains("list the columns"), "{why}");
        }
    }

    #[tokio::test]
    async fn a_uuid_is_compared_in_any_of_its_spellings() {
        let uuid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        // The ids of the rows the statement returns, bound with `params`.
        async fn ids(sql: &str, params: &[(i16, Option<&[u8]>)]) -> Result<Vec<String>, String> {
            let table = [("id", INT8_OID, -1), ("u", UUID_OID, -1)];
            let said = [("id", INT8_OID, -1)];
            let mut local = match params.is_empty() {
                true => described(local(sql, MEMORY), &said),
                false => bound(sql, params, &[], &[UUID_OID], &said, 0),
            };
            local.ask().await;
            reply(&mut local, [columns(&table)]).unwrap();
            for (shard, read) in local.ask().await {
                // A shard is asked for the uuid as it writes them.
                assert!(!read.contains("A0EE"), "{read}");
                let rows = match shard {
                    0 => vec![row("1|a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")],
                    _ => vec![row(&format!(
                        "{}|{}",
                        shard + 1,
                        "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
                    ))],
                };
                reply(&mut local, rows)?;
            }
            local.ask().await;
            match params.is_empty() {
                true => answer(&mut local).await.map(|(_, rows)| rows),
                false => values(&mut local).await.map(|rows| {
                    let id = |row: &Vec<Option<Bytes>>| {
                        String::from_utf8(row[0].as_ref().unwrap().to_vec()).unwrap()
                    };
                    rows.iter().map(id).collect()
                }),
            }
        }

        let upper = uuid.to_uppercase();
        let braced = format!("{{{}}}", uuid.replace('-', ""));
        for spelling in [uuid, upper.as_str(), braced.as_str()] {
            for sql in [
                format!("SELECT id FROM t WHERE u = '{spelling}' ORDER BY id"),
                format!("SELECT id FROM t WHERE '{spelling}' = u ORDER BY id"),
                format!("SELECT id FROM t WHERE u IN ('{spelling}') ORDER BY id"),
            ] {
                assert_eq!(ids(&sql, &[]).await, Ok(vec!["1".into()]), "{sql}");
            }
            let sql = format!("SELECT id FROM t WHERE u <> '{spelling}' ORDER BY id");
            assert_eq!(
                ids(&sql, &[]).await,
                Ok(vec!["2".into(), "3".into()]),
                "{sql}"
            );
            let sql = "SELECT id FROM t WHERE u = $1 ORDER BY id";
            let params = [(0, Some(spelling.as_bytes()))];
            assert_eq!(ids(sql, &params).await, Ok(vec!["1".into()]), "{spelling}");
        }

        // Postgres reads a uuid with a hyphen after any group of four
        // digits but the last, in braces or not, and nothing else.
        let hyphens = "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11";
        for spelling in [hyphens, &format!("{{{uuid}}}")] {
            let sql = format!("SELECT id FROM t WHERE u = '{spelling}' ORDER BY id");
            assert_eq!(ids(&sql, &[]).await, Ok(vec!["1".into()]), "{sql}");
        }
        let invalid = |why: &str| why.starts_with(&with_sqlstate(INVALID_TEXT, ""));
        for spelling in [
            "zzz",
            &format!(" {uuid}"),
            &format!("{uuid} "),
            "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc9-99c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
            "-a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
        ] {
            let sql = format!("SELECT id FROM t WHERE u = '{spelling}'");
            let why = ids(&sql, &[]).await.unwrap_err();
            assert!(invalid(&why), "{sql}: {why}");
            assert!(why.contains("invalid input syntax for type uuid"), "{why}");
        }

        // The column cast to text is compared as text, as Postgres does:
        // only a literal written as a shard writes it matches.
        for sql in [
            format!("SELECT id FROM t WHERE u::text = '{upper}'"),
            format!("SELECT id FROM t WHERE lower(u::text) = '{upper}'"),
            "SELECT id FROM t WHERE u::text = 'zzz'".to_string(),
        ] {
            assert_eq!(ids(&sql, &[]).await, Ok(vec![]), "{sql}");
        }
        let sql = format!("SELECT id FROM t WHERE lower(u::text) = '{uuid}'");
        assert_eq!(ids(&sql, &[]).await, Ok(vec!["1".into()]));

        // DataFusion drops the cast to text, and a shard would read text
        // compared with the bare column as a uuid: it's asked for no
        // comparison of the column with text that isn't a uuid as it
        // writes them, and none with LIKE.
        async fn reads(sql: &str, params: &[(i16, Option<&[u8]>)]) -> Vec<String> {
            let table = [("id", INT8_OID, -1), ("u", UUID_OID, -1)];
            let said = [("id", INT8_OID, -1)];
            let mut local = match params.is_empty() {
                true => described(local(sql, MEMORY), &said),
                false => bound(sql, params, &[], &[UUID_OID], &said, 0),
            };
            local.ask().await;
            reply(&mut local, [columns(&table)]).unwrap();
            local
                .ask()
                .await
                .into_iter()
                .map(|(_, read)| read)
                .collect()
        }
        for sql in [
            "SELECT id FROM t WHERE u::text = 'zzz'".to_string(),
            "SELECT id FROM t WHERE u::text IN ('zzz')".to_string(),
            "SELECT id FROM t WHERE u::text <> 'zzz'".to_string(),
            "SELECT id FROM t WHERE u::text LIKE 'a0ee%'".to_string(),
            format!("SELECT id FROM t WHERE u::text = '{upper}'"),
            format!("SELECT id FROM t WHERE u::text IN ('{uuid}', 'zzz')"),
        ] {
            let reads = reads(&sql, &[]).await;
            assert!(!reads.is_empty(), "{sql}");
            for read in reads {
                assert!(!read.contains("WHERE"), "{sql}: {read}");
            }
        }
        // A uuid as a shard writes it is still asked of the shard, so that
        // it sends only the rows that have it.
        let other = "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        let param = [(0, Some(upper.as_bytes()))];
        for (sql, params, uuids) in [
            (
                format!("SELECT id FROM t WHERE u::text = '{uuid}'"),
                &[][..],
                &[uuid][..],
            ),
            (format!("SELECT id FROM t WHERE u = '{uuid}'"), &[], &[uuid]),
            (
                format!("SELECT id FROM t WHERE u = '{upper}'"),
                &[],
                &[uuid],
            ),
            ("SELECT id FROM t WHERE u = $1".to_string(), &param, &[uuid]),
            (
                format!("SELECT id FROM t WHERE u IN ('{uuid}', '{other}')"),
                &[],
                &[uuid, other],
            ),
        ] {
            let reads = reads(&sql, params).await;
            assert!(!reads.is_empty(), "{sql}");
            for read in reads {
                assert!(
                    read.contains(" WHERE (") && read.contains("(\"u\" "),
                    "{sql}: {read}"
                );
                for uuid in uuids {
                    assert!(read.contains(&format!("'{uuid}'")), "{sql}: {read}");
                }
            }
        }

        // An expression that keeps the uuid type, compared with a uuid not
        // written as a shard writes it, is refused.
        let unsupported = |why: &str| why.starts_with(&with_sqlstate(UNSUPPORTED, ""));
        for sql in [
            format!("SELECT id FROM t WHERE coalesce(u, u) = '{upper}'"),
            format!("SELECT id FROM t WHERE nullif(u, u) = '{upper}'"),
            format!("SELECT id FROM t WHERE CASE WHEN id > 0 THEN u END = '{upper}'"),
        ] {
            let why = ids(&sql, &[]).await.unwrap_err();
            assert!(unsupported(&why), "{sql}: {why}");
        }
    }

    #[tokio::test]
    async fn no_more_statements_run_at_once_than_there_are_slots() {
        let sql = "SELECT id FROM t ORDER BY id";
        let slots = Arc::<Slots>::default();
        let with_slots = |slots: &Arc<Slots>| {
            let mut local = described(local(sql, MEMORY), &[("id", INT8_OID, -1)]);
            local.slots = slots.clone();
            local
        };
        // All but one of the slots the config allows are taken.
        let limit = crate::config::get_scatter_query_concurrency();
        let taken: Vec<_> = (1..limit).map(|_| slots.take(limit).unwrap()).collect();
        let mut first = with_slots(&slots);
        assert_eq!(first.ask().await.len(), 1);

        // While the first runs, a second fails before a shard is asked.
        let mut second = with_slots(&slots);
        assert_eq!(second.ask().await, []);
        let why = answer(&mut second).await.unwrap_err();
        assert!(why.starts_with(&with_sqlstate(ENGINE_BUSY, "")), "{why}");
        assert!(why.contains("scatter_query_concurrency"), "{why}");

        // Once the first is done, another runs.
        drop(first);
        let mut third = with_slots(&slots);
        assert_eq!(third.ask().await.len(), 1);
        drop((taken, third));

        // A reload that raises the limit counts for the next statement.
        let one = slots.take(1).unwrap();
        assert!(slots.take(1).is_none());
        let two = slots.take(2).unwrap();

        // One that lowers it lets those running end, and no other start
        // until fewer than it are running.
        assert!(slots.take(1).is_none());
        drop(one);
        assert!(slots.take(1).is_none());
        drop(two);
        assert!(slots.take(1).is_some());
    }

    #[tokio::test]
    async fn the_memory_of_a_reply_counts_what_its_text_becomes() {
        // The rows of a table that isn't sharded, from one shard: 1000 rows
        // of 20 bytes, whose ids take 8 bytes each once they're numbers.
        async fn read(memory: usize) -> Result<usize, String> {
            let sql = "SELECT id FROM n";
            let mut local = described(local(sql, memory), &[("id", INT8_OID, -1)]);
            local.ask().await;
            reply(&mut local, [columns(&[("id", INT8_OID, -1)])])?;
            assert_eq!(local.ask().await.len(), 1);
            reply(&mut local, (0..1000).map(|_| row("123456789")))?;
            local.ask().await;
            Ok(answer(&mut local).await?.1.len())
        }
        let too_much = with_sqlstate(
            LIMIT_EXCEEDED,
            "the statement takes more memory in pgcat than scatter_memory_limit allows",
        );
        assert_eq!(read(25_000).await, Err(too_much));
        assert_eq!(read(30_000).await, Ok(1000));
    }

    #[test]
    fn canonical_numeric_normalizes_for_equality() {
        for (input, want) in [
            ("0", "0"),
            ("-0.00", "0"),
            ("0.0000", "0"),
            ("1", "1"),
            ("1.00", "1"),
            ("001.0", "1"),
            ("+1.2500", "1.25"),
            ("-0.00000100", "-0.000001"),
            ("NaN", "NaN"),
            ("Infinity", "Infinity"),
            ("-Infinity", "-Infinity"),
        ] {
            assert_eq!(canonical_numeric(input), want, "input={input}");
        }
    }
}
