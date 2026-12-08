//! The answer to a statement that takes the rows of every shard together: a
//! join, a GROUP BY, an ORDER BY, a window. DataFusion plans it, the shards
//! are asked for the rows of their tables that the plan reads, and
//! DataFusion runs the plan on them, in pgcat.

mod engine;
mod functions;
mod remote;
mod rewrite;
mod spill;
#[cfg(test)]
mod tests;
mod values;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::mem;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use datafusion::arrow::array::{Array, RecordBatch, RecordBatchOptions, StringBuilder};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema as Columns, SchemaRef};
use datafusion::catalog::MemorySchemaProvider;
use datafusion::common::{plan_datafusion_err, plan_err, ScalarValue, TableReference};
use datafusion::config::Dialect;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryReservation, TrackConsumersPool,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::SpillFile;
use datafusion::logical_expr::{AggregateUDF, LogicalPlan, LogicalPlanBuilder, ScalarUDF};
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::spill::SpillManager;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use parking_lot::Mutex;

use super::avg::{read_as_numbers, Avg, Round};
use super::checked;
use super::zone::{arrow_zone, local_times, whole_minutes};
use crate::codec::{convert, NUMERIC_OID, UUID_OID};
use crate::messages::{
    column_formats, with_sqlstate, BindParams, DataRow, FieldDescription, RowDescription,
};
use crate::plugins::{LIMIT_EXCEEDED, UNSUPPORTED};
use crate::schema::Schema;

pub(super) use functions::PgRint;

use engine::{
    blocking, engine_slots, on_engine, on_engine_blocking, physical_plan, Answer, Slot, Slots,
    ENGINE_BUSY,
};
use functions::UNCONSTRAINED_NUMERIC;
use remote::{name, Remote};
use rewrite::{
    guard_intervals_and_numeric_scale, guard_numeric_arithmetic, guard_unconstrained_numeric,
    refuse_outer_using, refuse_unconstrained_numeric_casts, rewrite_outer_using, round_int_casts,
    strip_c_collation, uuid_literals, Refusal, UUID,
};
use spill::{spill_buffered, SpillableJoin};
use values::{column_type, digits, written};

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
