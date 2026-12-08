//! Runs a statement that needs the rows of every shard at once (a join, a
//! GROUP BY, an ORDER BY, a window function) inside pgcat with DataFusion.
//!
//! DataFusion plans the statement, each shard is asked for the rows of its
//! tables that the plan reads, and DataFusion then runs the plan on those
//! rows. `Local` drives this exchange with the shards; the submodules hold
//! the parts it uses:
//!
//! - `engine`: the runtime and threads DataFusion plans and runs on, and the
//!   limit on how many statements run at once.
//! - `remote`: the table provider that turns a scan of a shard table into a
//!   query the shards are asked.
//! - `spill`: writing buffered shard rows to temporary files and the
//!   optimizer rule that switches joins to ones that can spill.
//! - `rewrite`: changes made to a statement or plan so that DataFusion
//!   answers as Postgres would, and the refusals of what it can't. Others
//!   are in `scatter::checked`, `avg` and `zone`.
//! - `functions`: the scalar functions those rewrites, and
//!   `scatter::checked`, call.
//! - `values`: converting between Postgres types and Arrow types and
//!   writing answer values in the client's format.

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
use crate::codec::{convert, DATE_OID, NUMERIC_OID, TIMESTAMPTZ_OID, TIMESTAMP_OID, UUID_OID};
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

const TIME_OID: i32 = 1083;

/// The offset between the Postgres epoch (2000-01-01), which binary dates
/// and timestamps count from, and the Unix epoch (1970-01-01), which
/// DataFusion counts from: in days for a date, in microseconds for a
/// timestamp.
const DAYS_TO_2000: i32 = 10_957;
const MICROS_TO_2000: i64 = DAYS_TO_2000 as i64 * 86_400_000_000;

/// The DataFusion catalog that the shards' tables are registered in.
const CATALOG: &str = "pgcat";
/// The schema in `CATALOG` for tables that a statement names without a
/// schema. No Postgres schema has the empty name, so a table named with a
/// schema is never registered here.
const NO_SCHEMA: &str = "";
/// The most rows of a shard's reply that go into one Arrow batch.
const BATCH: usize = 8192;
/// In a debug build, how much stack DataFusion's SQL parser, planner and
/// optimizer must have left before they continue on a newly allocated stack
/// (`DEBUG_STACK_KEPT`), and how large that new stack is (`DEBUG_STACK_NEW`).
/// The default minimum of 128 KiB is too small in a debug build, where each
/// recursion step between two checks uses more stack, and a deeply nested
/// query can overflow the stack.
const DEBUG_STACK_KEPT: usize = 1 << 20;
const DEBUG_STACK_NEW: usize = 4 << 20;

/// A statement that DataFusion answers in pgcat.
pub struct Local {
    sql: String,
    /// Says which tables are sharded.
    schema: Arc<Schema>,
    shards: usize,
    context: SessionContext,
    /// The session's TimeZone in the form Arrow accepts, or `None` if Arrow
    /// can't read it.
    zone: Option<String>,
    /// The statement's tables whose columns a shard has not described yet.
    /// `None` until a shard has been asked for them.
    tables: Option<VecDeque<TableReference>>,
    /// The optimized logical plan, made once the columns of every table are
    /// known.
    plan: Option<LogicalPlan>,
    reads: Reads,
    /// The queries of the reads that the shards were sent and haven't
    /// finished replying to, in the order the replies arrive.
    asked: VecDeque<String>,
    /// The rows of the current reply since the last batch was made: their
    /// count, the bytes of their messages, and their text values column by
    /// column.
    rows: usize,
    buffered: usize,
    values: Vec<StringBuilder>,
    /// The reservation for the memory that shard rows take, out of the pool
    /// DataFusion uses; the memory and disk limits; and `kept`, the bytes of
    /// batches currently held in memory rather than spilled.
    memory: MemoryReservation,
    memory_limit: usize,
    disk_limit: u64,
    kept: usize,
    /// When set, `SpillableJoin` replaces each `HashJoinExec` equijoin with
    /// a `SortMergeJoinExec`, which can spill. It stays unset while the
    /// inputs fit in memory, so that hash joins don't pay for sorting.
    spill_joins: Arc<AtomicBool>,
    /// Whether any rows of the answer have been returned to the client.
    sent_rows: bool,
    /// The running answer, started once every read has its rows.
    answer: Option<Answer>,
    /// Messages to send to the client ahead of the next rows of the answer
    /// (the RowDescription).
    description: BytesMut,
    /// Why the statement failed, kept until the client is told.
    failure: Option<String>,
    /// The client's Bind, if it is a prepared statement.
    bound: Option<Bound>,
    /// The columns of the answer as a shard describes the statement. The
    /// types Postgres gives here are the ones DataFusion's answer is
    /// converted to.
    columns: Vec<FieldDescription>,
    /// The shared slots that limit how many statements run at once, and the
    /// slot this statement holds from its first query to the shards until it
    /// is dropped.
    slots: Arc<Slots>,
    slot: Option<Slot>,
}

/// A prepared statement: the client's Bind and the shard's description.
struct Bound {
    /// The parameter values, and the formats the result columns are wanted
    /// in.
    params: BindParams,
    /// The parameter type OIDs, from the shard's ParameterDescription.
    types: Vec<i32>,
    /// The most rows the client's Execute fetches, or `None` for all.
    fetch: Option<usize>,
}

/// The reads of shard tables that a plan makes, keyed by the query each
/// shard is sent for its rows.
type Reads = Arc<Mutex<BTreeMap<String, Read>>>;

/// One read: the rows of some columns of a table, as one query asks for
/// them.
struct Read {
    /// Whether the table is sharded, so each shard has rows of its own.
    sharded: bool,
    columns: SchemaRef,
    /// Whether the shards have been sent its query.
    asked: bool,
    /// The rows replied so far that are held in memory.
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
    /// Prepares `sql` for the tables of `schema` on `shards` shards. It uses
    /// at most `memory` bytes of memory; when `disk > 0` it spills to at most
    /// `disk` bytes of temporary files; it fails if it needs more. `None` if
    /// the DataFusion runtime can't be built.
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
            // One partition, so that partitions don't compete for memory while
            // spilling.
            .with_target_partitions(1)
            // As in Postgres, a literal such as 1.5 is a numeric, not a float.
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
            // `SpillableJoin` runs before the default rules (and so before
            // EnforceSorting). Once `spill_joins` is set it makes equijoins
            // SortMergeJoins, which can spill with a single partition; until
            // then joins stay HashJoins.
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

    /// Sets the session's TimeZone, or UTC if `time_zone` is `None`.
    pub fn in_zone(mut self, time_zone: Option<&str>) -> Local {
        self.zone = time_zone.map_or(Some("UTC".into()), arrow_zone);
        let zone = self.zone.as_ref().and_then(|zone| zone.parse().ok());
        let state = self.context.state_ref();
        state.write().config_mut().options_mut().execution.time_zone = zone;
        self
    }

    /// Makes it a prepared statement bound with `params`, whose Execute
    /// fetches at most `rows` rows (all of them if `rows` isn't positive).
    /// The client gets the RowDescription from the shard that describes the
    /// statement, so none is sent from here.
    pub fn bind(mut self, params: BindParams, rows: i32) -> Local {
        self.bound = Some(Bound {
            params,
            types: vec![],
            fetch: usize::try_from(rows).ok().filter(|rows| *rows > 0),
        });
        self
    }

    /// The session's TimeZone in the form Arrow accepts. If Arrow can't read
    /// it, the statement fails when it is planned, before any rows are read.
    fn zone(&self) -> &str {
        self.zone.as_deref().unwrap_or("UTC")
    }

    /// Whether it is a prepared statement that a client bound.
    pub fn bound(&self) -> bool {
        self.bound.is_some()
    }

    /// The queries to send next, each with the shard to send it to, once
    /// the replies to the previous ones have been read. Empty when the
    /// answer is ready or the statement has failed; `rows` then returns the
    /// answer or the failure.
    pub async fn ask(&mut self) -> Vec<(usize, String)> {
        // A statement that can't get a slot fails before any shard is asked
        // for rows, rather than wait for a slot while holding the client's
        // connections to the shards.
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

        // First, one shard is asked for the columns of the statement's tables.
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

        // Then the statement is planned, once. Planning it again could
        // produce different reads (for example `now()` would be a later
        // time), and the shards would be asked again without end.
        let plan = match &self.plan {
            Some(plan) => plan,
            None => {
                if self.zone.is_none() {
                    return plan_err!("pgcat doesn't read the session's TimeZone");
                }
                // Planning a large statement takes time and CPU, so it runs
                // on the engine's runtime, not on the one that serves every
                // client's socket.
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
                        // DataFusion refuses two expressions with the same name,
                        // which Postgres allows: plan again with them named apart.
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
        // When no reply is outstanding, spilling is enabled, and some read
        // has already spilled, the batches still in memory are spilled too,
        // so that DataFusion's operators get the whole memory budget, and
        // equijoins are switched to SortMergeJoin so they can spill as well.
        // Checking is quick and done here; only writing the files runs on a
        // thread that may block.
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
        // Making the physical plan calls `Remote::scan`, which records the
        // reads the plan makes.
        let plan = physical_plan(plan.clone(), state).await?;

        let mut asked = vec![];
        for (sql, read) in self.reads.lock().iter_mut() {
            if !mem::replace(&mut read.asked, true) {
                // A table that isn't sharded is the same on every shard, so
                // only one shard is asked.
                let shards = match read.sharded {
                    true => 0..self.shards,
                    false => any_shard..any_shard + 1,
                };
                asked.extend(shards.map(|shard| (shard, sql.clone())));
            }
        }
        self.asked.extend(asked.iter().map(|(_, sql)| sql.clone()));
        // When there is nothing left to ask, every read has its rows and the
        // answer starts running.
        if asked.is_empty() {
            // A client that bound the statement has its RowDescription from
            // the shard.
            if self.bound.is_none() {
                let fields = self.columns.clone();
                self.description = BytesMut::from(&RowDescription { fields });
            }
            tracing::debug!("datafusion execute");
            self.answer = Some(Answer::start(plan, self.context.task_ctx()));
        }
        Ok(asked)
    }

    /// Reads one message of a shard's reply. `Err` is the reason the
    /// statement fails, as the client is told.
    pub fn read(&mut self, message: &[u8]) -> std::result::Result<(), String> {
        self.take(message).map_err(failure)
    }

    fn take(&mut self, message: &[u8]) -> Result<()> {
        match *message.first().ok_or_else(|| unreadable(()))? {
            // ParameterDescription of the prepared statement.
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
                // A RowDescription that comes before the tables are asked for
                // describes the statement's own answer.
                let Some(tables) = &mut self.tables else {
                    self.columns = columns.fields;
                    return Ok(());
                };
                // Otherwise it describes the next table whose columns were
                // asked for.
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
                // schema and not in another; pgcat can't then tell which
                // shards to read it on.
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

    /// Turns the rows read since the last batch into one batch of the read
    /// that the current reply is for.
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

        // The arrays made from the text take memory before the text's memory
        // is given back: the column type's fixed width per row, or, for a
        // type without one, as much as the text.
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

        // A value that can't be cast to its column's type fails the
        // statement.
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
        // The row count is set explicitly, so rows with no columns still
        // count.
        let rows = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(columns_schema, columns, &rows)?;
        let size = batch.get_array_memory_size();

        // When spilling is enabled, at most a quarter of the memory limit is
        // kept in buffered shard rows, leaving the rest to DataFusion's
        // operators.
        if self.disk_limit > 0 && self.kept + size > self.memory_limit / 4 {
            reads.get_mut(sql).unwrap().rows.push(batch);
            // A shard's reply is read synchronously, so the files are written
            // here, through `blocking` so other clients' tasks aren't held up.
            let env = self.context.runtime_env();
            blocking(|| spill_buffered(env, &mut reads))?;
            self.kept = 0;
            self.memory.try_resize(0)?;
        } else {
            // The reservation now counts the batches, not the reply messages.
            self.kept += size;
            self.memory.try_resize(self.kept)?;
            reads.get_mut(sql).unwrap().rows.push(batch);
        }
        Ok(())
    }

    /// The next rows of the answer as DataRow messages, preceded by any
    /// pending description, and how many rows they are. `None` after the
    /// last. `Err` is the reason the statement fails, as the client is told.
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
                // The answer ran out of memory (not disk) before any row
                // went to the client, spilling is enabled, and joins weren't
                // switched to SortMergeJoin yet: drop the running plan, spill
                // the buffered shard rows, and run it again once with
                // SortMergeJoin.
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
        // The failed answer's memory is given back once its task has ended,
        // so it is waited for.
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

    /// The values of a prepared statement's parameters, each of the type
    /// the shard's ParameterDescription gives. Empty for a statement that
    /// isn't prepared.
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
                // In binary, a date is days and a timestamp microseconds since
                // 2000-01-01.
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
                // An unconstrained numeric takes the precision and scale of
                // its text.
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

    /// The values of a batch of the answer, column by column, as the client
    /// reads them: cast to the type the shard gives for the column, and
    /// written in the format the Bind asks for, or in text if there is none.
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
                // For an unconstrained numeric column, any numeric array, or
                // the text an `avg` produces, is written as it is.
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

/// The error message the client is told, with its SQLSTATE.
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
