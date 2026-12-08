//! The runtime that DataFusion plans and runs statements on, separate from
//! the runtime that serves pgcat's sockets; helpers that run work there or
//! on blocking threads; and the process-wide limit on how many statements
//! run at once (`general.scatter_query_concurrency`).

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
/// separate from the runtime that serves every client and server socket, so
/// that a statement that takes long to plan, sort or join doesn't take that
/// runtime's threads away from other clients.
fn engine() -> &'static Runtime {
    static ENGINE: OnceLock<Runtime> = OnceLock::new();
    ENGINE.get_or_init(|| {
        // Each statement runs as one partition, so it keeps one thread busy
        // at a time: more threads than statements allowed to run at once
        // would be idle. The thread count is fixed when the runtime starts;
        // a later reload of `scatter_query_concurrency` doesn't change it.
        let cores = std::thread::available_parallelism().map_or(2, |threads| threads.get());
        let threads = cores
            .min(crate::config::get_scatter_query_concurrency())
            .max(1);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name(ENGINE_THREAD)
            // The same stack size as the threads of pgcat's main runtime: a
            // statement with deeply nested subqueries needs a lot of stack.
            .thread_stack_size(crate::upstream_main::THREAD_STACK)
            .enable_all()
            .build()
            .expect("the query engine's runtime can't start")
    })
}

/// The slots shared by every statement the engine runs in the process; a
/// statement can start while fewer than `general.scatter_query_concurrency`
/// (read when it starts) are running. Together with each statement's
/// `scatter_memory_limit` and `scatter_disk_limit`, this bounds the total
/// memory and disk the engine uses.
pub(super) fn engine_slots() -> Arc<Slots> {
    // Tests run many statements at once in one process, and a limit shared
    // by all of them would fail some at random. In a test build, each
    // statement gets slots of its own; a test of the limit creates and
    // shares its own `Slots`.
    if cfg!(test) {
        return Arc::default();
    }
    static SLOTS: OnceLock<Arc<Slots>> = OnceLock::new();
    SLOTS.get_or_init(Arc::default).clone()
}

/// Counts the statements that are running.
#[derive(Default)]
pub(super) struct Slots {
    running: AtomicUsize,
}

impl Slots {
    /// Takes a slot if fewer than `limit` statements are running. The limit
    /// is read from the config when a statement starts, so a reload applies
    /// to statements that start after it; lowering it doesn't stop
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

/// A running statement's slot, given back when it is dropped.
pub(super) struct Slot(Arc<Slots>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::AcqRel);
    }
}

/// SQLSTATE for a statement refused because too many statements were
/// running in the engine.
pub(super) const ENGINE_BUSY: &str = "53000";

/// The name of the engine runtime's threads.
pub(super) const ENGINE_THREAD: &str = "pgcat-engine";

/// A task on the engine's runtime that is aborted when this handle is
/// dropped, for example when the client goes away. (A blocking task that
/// has started runs to completion.)
struct Task<T>(JoinHandle<T>);

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The result of a finished task, with a panic or cancellation turned into
/// an error.
fn ended<T>(result: std::result::Result<Result<T>, tokio::task::JoinError>) -> Result<T> {
    result.map_err(|error| DataFusionError::External(Box::new(error)))?
}

/// Runs `work` on the engine's runtime, and waits for it without blocking
/// the caller's runtime.
pub(super) async fn on_engine<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let mut task = Task(engine().spawn(work));
    ended((&mut task.0).await)
}

/// Runs blocking `work` on the engine's blocking-thread pool, and waits for
/// it without blocking the caller's runtime.
pub(super) async fn on_engine_blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let mut task = Task(engine().spawn_blocking(work));
    ended((&mut task.0).await)
}

/// Runs blocking `work` from synchronous code on the caller's runtime. On a
/// multi-threaded runtime, the thread first hands its other tasks to
/// another thread (`block_in_place`), so they don't wait. On a
/// current-thread runtime (as in a test), or outside a runtime, it just runs
/// `work`.
pub(super) fn blocking<T>(work: impl FnOnce() -> T) -> T {
    match Handle::try_current().map(|runtime| runtime.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        _ => work(),
    }
}

/// The physical plan for `plan`, made on the engine's runtime.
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

/// The batches of an answer, computed by a task on the engine's runtime.
/// The channel between them holds one batch, so the task runs only a little
/// ahead of what the client has taken. The task is aborted when the answer
/// is dropped.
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
            // at once, which gives back its memory.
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

    /// The next batch, or `None` after the last.
    pub(super) async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if let Some(batch) = self.batches.recv().await {
            return Some(batch);
        }
        // The channel closed: either the task sent the last batch, or it
        // panicked, which is reported as an error rather than the end of
        // the rows.
        let mut task = self.task.take()?;
        match (&mut task.0).await {
            Err(error) if error.is_panic() => Some(Err(DataFusionError::External(Box::new(error)))),
            _ => None,
        }
    }

    /// Aborts the task, and waits until it has dropped what it held.
    pub(super) async fn stop(mut self) {
        if let Some(mut task) = self.task.take() {
            task.0.abort();
            let _ = (&mut task.0).await;
        }
    }
}
