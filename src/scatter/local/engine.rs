use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::{execute_stream, ExecutionPlan};
use futures::StreamExt;
use tokio::runtime::{Handle, Runtime, RuntimeFlavor};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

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
pub(super) fn engine_slots() -> Arc<Slots> {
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
pub(super) struct Slots {
    running: AtomicUsize,
}

impl Slots {
    /// A slot, if fewer than `limit` are running. The limit is the config's
    /// at the time a statement starts, so that a reload counts for the
    /// statements that start after it; one that lowers it doesn't stop the
    /// statements already running.
    pub(super) fn take(self: &Arc<Self>, limit: usize) -> Option<Slot> {
        self.running
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |running| {
                (running < limit).then_some(running + 1)
            })
            .ok()?;
        Some(Slot(self.clone()))
    }
}

/// A running statement's place among `Slots`, given back when it's dropped.
pub(super) struct Slot(Arc<Slots>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Too many statements were running in the engine for one more to start.
pub(super) const ENGINE_BUSY: &str = "53000";

/// The name of the engine runtime's threads.
pub(super) const ENGINE_THREAD: &str = "pgcat-engine";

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
pub(super) async fn on_engine<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let mut task = Task(engine().spawn(work));
    ended((&mut task.0).await)
}

/// Runs `work`, which blocks, on the engine's threads for blocking work, and
/// waits for it without blocking the caller's runtime.
pub(super) async fn on_engine_blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let mut task = Task(engine().spawn_blocking(work));
    ended((&mut task.0).await)
}

/// Runs `work`, which blocks, from synchronous code on the caller's runtime.
/// On a runtime of several threads, the thread hands its other tasks to
/// another one first, so they don't wait. A runtime of one thread (as in a
/// test) can't, and just runs it.
pub(super) fn blocking<T>(work: impl FnOnce() -> T) -> T {
    match Handle::try_current().map(|runtime| runtime.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        _ => work(),
    }
}

/// How `plan` runs, planned on the engine's runtime.
pub(super) async fn physical_plan(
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
pub(super) struct Answer {
    batches: mpsc::Receiver<Result<RecordBatch>>,
    task: Option<Task<()>>,
}

impl Answer {
    pub(super) fn start(plan: Arc<dyn ExecutionPlan>, context: Arc<TaskContext>) -> Answer {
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
    pub(super) async fn next(&mut self) -> Option<Result<RecordBatch>> {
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
    pub(super) async fn stop(mut self) {
        if let Some(mut task) = self.task.take() {
            task.0.abort();
            let _ = (&mut task.0).await;
        }
    }
}
