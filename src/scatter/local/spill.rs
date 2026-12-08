//! Spilling shard rows to disk when a statement's memory limit is reached:
//! writing a read's buffered batches to temporary files, scanning them back,
//! and the physical optimizer rule that makes equijoins sort-merge joins,
//! which can spill, once spilling has started.

use std::collections::BTreeMap;
use std::fmt;
use std::mem;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, SpillFile, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::StreamExt;

use super::Read;

/// Writes the batches that each of `reads` holds in memory to a temporary
/// file of that read, and empties its in-memory batches.
pub(super) fn spill_buffered(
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

/// When its flag is set, replaces each `HashJoinExec` with a
/// `SortMergeJoinExec`, which can spill to disk with a single partition. A
/// hash join that is null-aware or has a projection, or that a sort-merge
/// join can't express, is kept.
#[derive(Debug)]
pub(super) struct SpillableJoin(pub(super) Arc<AtomicBool>);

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
pub(super) struct SpillScanExec {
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
    pub(super) fn new(
        schema: SchemaRef,
        manager: SpillManager,
        files: Vec<Arc<dyn SpillFile>>,
    ) -> Self {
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
