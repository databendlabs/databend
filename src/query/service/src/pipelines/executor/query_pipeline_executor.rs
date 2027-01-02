// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Logs from this module will show up as "[PIPELINE-EXECUTOR] ...".
databend_common_tracing::register_module_tag!("[PIPELINE-EXECUTOR]");

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::mpsc::Receiver;
use std::time::Instant;

use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::ExecutorStatsSnapshot;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_base::runtime::PerfEvent;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::Thread;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::catch_unwind;
use databend_common_base::runtime::defer;
use databend_common_base::runtime::error_info::NodeErrorType;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::FinishedCallbackChain;
use databend_common_pipeline::core::LockGuard;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::PlanProfile;
use databend_common_pipeline::core::WakeCallback;
use fastrace::prelude::*;
use futures::future::select;
use futures_util::future::Either;
use log::info;
use log::warn;
use parking_lot::Mutex;
use petgraph::graph::NodeIndex;
use petgraph::matrix_graph::Zero;

use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::ExecutorWorkerContext;
use crate::pipelines::executor::PlanNodeMemoryUsage;
use crate::pipelines::executor::QueryExecutorTasksQueue;
use crate::pipelines::executor::QueryWorkerPool;
use crate::pipelines::executor::RunningGraph;
use crate::pipelines::executor::WatchNotify;
use crate::pipelines::executor::WorkersCondvar;
use crate::pipelines::executor::executor_graph::ScheduleQueue;
use crate::pipelines::executor::executor_worker_context::CompletedAsyncTask;
use crate::pipelines::executor::memory_limit_diagnostics::log_memory_limit_diagnostics;
use crate::servers::flight::v1::packets::NodePerfCounters;

pub type InitCallback = Box<dyn FnOnce() -> Result<()> + Send + Sync + 'static>;

pub struct QueryPipelineExecutor {
    threads_num: usize,
    pub(crate) graph: Arc<RunningGraph>,
    workers_condvar: Arc<WorkersCondvar>,
    pub async_runtime: Arc<Runtime>,
    pub global_tasks_queue: Arc<QueryExecutorTasksQueue>,
    on_init_callback: Mutex<Option<InitCallback>>,
    on_finished_chain: Mutex<FinishedCallbackChain>,
    settings: ExecutorSettings,
    finished_notify: Arc<WatchNotify>,
    finished_error: Mutex<Option<ErrorCode>>,
    #[allow(unused)]
    lock_guards: Vec<Arc<LockGuard>>,
    perf_event_groups: Vec<Vec<PerfEvent>>,
}

impl QueryPipelineExecutor {
    pub fn create(
        mut pipeline: Pipeline,
        settings: ExecutorSettings,
    ) -> Result<Arc<QueryPipelineExecutor>> {
        let threads_num = pipeline.get_max_threads();

        if threads_num.is_zero() {
            return Err(ErrorCode::Internal("Pipeline max threads cannot be zero"));
        }

        let on_init_callback = pipeline.take_on_init();
        let mut on_finished_chain = pipeline.take_on_finished();
        let lock_guards = pipeline.take_lock_guards();

        match RunningGraph::create(
            pipeline,
            settings.query_id.clone(),
            settings.perf_event_groups.clone(),
        ) {
            Err(cause) => {
                let info = ExecutionInfo::create(Err(cause.clone()), HashMap::new());
                let _ = on_finished_chain.apply(info);

                Err(cause)
            }
            Ok(running_graph) => Self::try_create(
                running_graph,
                threads_num,
                Mutex::new(Some(on_init_callback)),
                Mutex::new(on_finished_chain),
                settings,
                lock_guards,
            ),
        }
    }

    #[fastrace::trace(name = "QueryPipelineExecutor::from_pipelines")]
    pub fn from_pipelines(
        mut pipelines: Vec<Pipeline>,
        settings: ExecutorSettings,
    ) -> Result<Arc<QueryPipelineExecutor>> {
        if pipelines.is_empty() {
            return Err(ErrorCode::Internal("Executor pipelines cannot be empty"));
        }

        let threads_num = pipelines
            .iter()
            .map(|x| x.get_max_threads())
            .max()
            .unwrap_or(0);

        if threads_num.is_zero() {
            return Err(ErrorCode::Internal("Pipeline max threads cannot be zero"));
        }

        let on_init_callback = {
            let pipelines_callback = pipelines
                .iter_mut()
                .map(|x| x.take_on_init())
                .collect::<Vec<_>>();

            pipelines_callback.into_iter().reduce(|left, right| {
                Box::new(move || {
                    left()?;
                    right()
                })
            })
        };

        let mut finished_chain = FinishedCallbackChain::create();
        for pipeline in &mut pipelines {
            finished_chain.extend(pipeline.take_on_finished());
        }

        let lock_guards = pipelines
            .iter_mut()
            .flat_map(|x| x.take_lock_guards())
            .collect::<Vec<_>>();

        match RunningGraph::from_pipelines(
            pipelines,
            settings.query_id.clone(),
            settings.perf_event_groups.clone(),
        ) {
            Err(cause) => {
                let info = ExecutionInfo::create(Err(cause.clone()), HashMap::new());
                let _ignore_res = finished_chain.apply(info);
                Err(cause)
            }
            Ok(running_graph) => Self::try_create(
                running_graph,
                threads_num,
                Mutex::new(on_init_callback),
                Mutex::new(finished_chain),
                settings,
                lock_guards,
            ),
        }
    }

    fn try_create(
        graph: Arc<RunningGraph>,
        threads_num: usize,
        on_init_callback: Mutex<Option<InitCallback>>,
        on_finished_chain: Mutex<FinishedCallbackChain>,
        settings: ExecutorSettings,
        lock_guards: Vec<Arc<LockGuard>>,
    ) -> Result<Arc<QueryPipelineExecutor>> {
        let workers_condvar = WorkersCondvar::create(threads_num);
        let global_tasks_queue = QueryExecutorTasksQueue::create(threads_num);

        let executor = Arc::new(QueryPipelineExecutor {
            graph,
            threads_num,
            workers_condvar,
            global_tasks_queue,
            on_init_callback,
            on_finished_chain,
            async_runtime: GlobalIORuntime::instance(),
            perf_event_groups: settings.perf_event_groups.clone(),
            settings,
            finished_error: Mutex::new(None),
            finished_notify: Arc::new(WatchNotify::new()),
            lock_guards,
        });

        // Bind waker
        executor.bind_waker();

        Ok(executor)
    }

    fn bind_waker(self: &Arc<Self>) {
        let executor_weak = Arc::downgrade(self);

        struct QueryWakeCallback {
            executor_weak: Weak<QueryPipelineExecutor>,
        }

        impl WakeCallback for QueryWakeCallback {
            fn wake(&self, id: NodeIndex, worker_id: usize) -> Result<()> {
                let executor = self
                    .executor_weak
                    .upgrade()
                    .ok_or_else(|| ErrorCode::Internal("Executor has been dropped"))?;

                executor.global_tasks_queue.completed_async_task(
                    executor.workers_condvar.clone(),
                    CompletedAsyncTask {
                        id,
                        worker_id,
                        res: Ok(()),
                        graph: executor.graph.clone(),
                    },
                );

                // The caller may hold a channel lock that the graph's pending futures take
                // when they are dropped, so the last reference must go to another thread.
                if let Some(executor) = Arc::into_inner(executor) {
                    Thread::named_spawn(Some("DropExecutor".to_string()), move || drop(executor));
                }

                Ok(())
            }
        }

        self.graph
            .get_waker()
            .bind(Arc::new(QueryWakeCallback { executor_weak }));
    }

    #[fastrace::trace(name = "QueryPipelineExecutor::on_finished")]
    fn on_finished(&self, info: ExecutionInfo) -> Result<()> {
        let mut on_finished_chain = self.on_finished_chain.lock();

        // untracking for on finished
        let tracking_payload = ThreadTracker::new_tracking_payload();
        let _guard = ThreadTracker::tracking(tracking_payload);
        on_finished_chain.apply(info)
    }

    #[fastrace::trace(name = "QueryPipelineExecutor::finish")]
    pub fn finish<C>(&self, cause: Option<ErrorCode<C>>) {
        let cause = cause.map(|err| err.with_context("Pipeline executor finished"));

        let mut diagnose_cause = None;
        {
            let mut finished_error = self.finished_error.lock();
            if let Some(cause) = cause {
                // Save the first concrete cause before interrupting sibling processors.
                // A generic interruption can race a concrete cause from another node.
                if finished_error.as_ref().is_none_or(|previous| {
                    previous.is_abort_propagation() && !cause.is_abort_propagation()
                }) {
                    if !self.graph.is_should_finish()
                        && cause.code() == ErrorCode::MEMORY_EXCEEDS_LIMIT
                    {
                        diagnose_cause = Some(cause.clone());
                    }
                    *finished_error = Some(cause);
                }
            }
        }

        self.global_tasks_queue.finish(self.workers_condvar.clone());
        self.graph.interrupt();
        self.finished_notify.notify_waiters();

        // Collect diagnostics after releasing `finished_error` and interrupting the graph.
        // The diagnostics lock DataExchangeManager, while DataExchangeManager::shutdown_query
        // calls finish() with that lock held, so holding `finished_error` here can deadlock.
        // The diagnostics may run on a thread that has already exceeded its memory limit.
        if let Some(cause) = diagnose_cause {
            let _guard = LimitMemGuard::enter_unlimited();
            log_memory_limit_diagnostics(&cause, "memory limit exceeded");
        }
    }

    pub fn is_finished(&self) -> bool {
        self.global_tasks_queue.is_finished()
    }

    #[fastrace::trace(name = "QueryPipelineExecutor::execute")]
    pub fn execute(self: &Arc<Self>) -> Result<()> {
        let start = Instant::now();
        let _guard = defer(move || info!("Execution completed, elapsed: {:?}", start.elapsed()));
        self.init(self.graph.clone())?;

        self.start_executor_daemon()?;

        for worker in self.execute_threads(self.threads_num).into_iter().rev() {
            let result = worker.recv().unwrap_or_else(|_| {
                Err(ErrorCode::Internal(
                    "Pipeline worker exited without a result",
                ))
            });
            if let Err(error) = result {
                self.finish(Some(error));
            }
            if self.finished_error.lock().is_some() {
                break;
            }
        }

        let error = self.finished_error.lock().clone();
        if let Some(error) = error {
            let profiling = self.fetch_profiling(true);
            self.on_finished(ExecutionInfo::create(Err(error.clone()), profiling))?;
            return Err(error);
        }

        if let Err(error) = self.graph.assert_finished_graph() {
            let profiling = self.fetch_profiling(true);
            self.on_finished(ExecutionInfo::create(Err(error.clone()), profiling))?;
            return Err(error);
        }

        let profiling = self.fetch_profiling(true);
        self.on_finished(ExecutionInfo::create(Ok(()), profiling))?;
        Ok(())
    }

    #[fastrace::trace(name = "QueryPipelineExecutor::init")]
    fn init(self: &Arc<Self>, graph: Arc<RunningGraph>) -> Result<()> {
        unsafe {
            // TODO: the on init callback cannot be killed.
            {
                let instant = Instant::now();
                let mut guard = self.on_init_callback.lock();
                if let Some(callback) = guard.take() {
                    drop(guard);

                    // untracking for on finished
                    let tracking_payload = ThreadTracker::new_tracking_payload();
                    if let Err(cause) = Result::flatten(catch_unwind(move || {
                        let _guard = ThreadTracker::tracking(tracking_payload);

                        callback()
                    })) {
                        return Err(cause.add_message_back("(while in query pipeline init)"));
                    }
                }

                info!(query_id = self.settings.query_id, elapsed:? = instant.elapsed();
                    "Pipeline initialized successfully",
                );
            }

            let mut init_schedule_queue = graph.init_schedule_queue(self.threads_num)?;

            let mut wakeup_worker_id = 0;
            while let Some(proc) = init_schedule_queue.async_queue.pop_front() {
                ScheduleQueue::schedule_async_task(
                    proc,
                    self.settings.query_id.clone(),
                    self,
                    wakeup_worker_id,
                    self.workers_condvar.clone(),
                    self.global_tasks_queue.clone(),
                );
                wakeup_worker_id += 1;

                if wakeup_worker_id == self.threads_num {
                    wakeup_worker_id = 0;
                }
            }

            let sync_queue = std::mem::take(&mut init_schedule_queue.sync_queue);
            self.global_tasks_queue.init_sync_tasks(sync_queue);
            Ok(())
        }
    }

    fn start_executor_daemon(self: &Arc<Self>) -> Result<()> {
        if !self.settings.max_execute_time_in_seconds.is_zero() {
            // NOTE(wake ref): When runtime scheduling is blocked, holding executor strong ref may cause the executor can not stop.
            let this = Arc::downgrade(self);
            let max_execute_time_in_seconds = self.settings.max_execute_time_in_seconds;
            let finished_notify = self.finished_notify.clone();
            self.async_runtime.spawn(async move {
                let finished_future = Box::pin(finished_notify.notified());
                let max_execute_future = Box::pin(tokio::time::sleep(max_execute_time_in_seconds));
                if let Either::Left(_) = select(max_execute_future, finished_future).await {
                    if let Some(executor) = this.upgrade() {
                        executor.finish(Some(ErrorCode::QueryTimeout(
                            "Query aborted due to execution time exceeding maximum limit",
                        )));
                    }
                }
            });
        }

        Ok(())
    }

    fn execute_threads(self: &Arc<Self>, threads: usize) -> Vec<Receiver<Result<()>>> {
        let pool = GlobalInstance::get::<Arc<QueryWorkerPool>>();
        let mut workers = Vec::with_capacity(threads);

        for thread_num in 0..threads {
            let this = self.clone();
            let span = Span::enter_with_local_parent("QueryPipelineExecutor::execute_threads");
            let worker = pool.spawn(move || unsafe {
                span.add_properties(|| {
                    let thread = std::thread::current();
                    [
                        ("thread_name", thread.name().unwrap_or_default().to_owned()),
                        ("worker_id", thread_num.to_string()),
                    ]
                });
                let _g = span.set_local_parent();
                let this_clone = this.clone();
                let try_result = catch_unwind(|| this_clone.execute_single_thread(thread_num));

                // Save the original error before interrupting other processors. Workers must
                // not interrupt the graph first, or a secondary abort can win finished_error.
                if let Err(cause) = try_result.flatten() {
                    span.with_property(|| ("error", "true")).add_properties(|| {
                        [
                            ("error.type", cause.code().to_string()),
                            ("error.message", cause.display_text()),
                        ]
                    });
                    this.finish(Some(cause));
                }

                Ok(())
            });
            match worker {
                Ok(worker) => workers.push(worker),
                Err(error) => {
                    self.finish(Some(error));
                    break;
                }
            }
        }
        workers
    }

    /// # Safety
    ///
    /// Method is thread unsafe and require thread safe call
    pub unsafe fn execute_single_thread(self: &Arc<Self>, thread_num: usize) -> Result<()> {
        unsafe {
            let workers_condvar = self.workers_condvar.clone();
            let mut context = ExecutorWorkerContext::create(thread_num, workers_condvar);
            context.init_perf_counters(&self.perf_event_groups);

            while !self.global_tasks_queue.is_finished() {
                // When there are not enough tasks, the thread will be blocked, so we need loop check.
                while !self.global_tasks_queue.is_finished() && !context.has_task() {
                    self.global_tasks_queue
                        .steal_task_to_context(&self.graph, &mut context);
                }

                while !self.global_tasks_queue.is_finished() && context.has_task() {
                    let task_info = context.get_task_info();
                    let execute_res = context.execute_task();
                    match execute_res {
                        Ok((executed_pid, graph)) => {
                            // Not scheduled graph if pipeline is finished.
                            if !self.global_tasks_queue.is_finished() {
                                // We immediately schedule the processor again.
                                let schedule_queue_res = graph.clone().schedule_queue(executed_pid);
                                match schedule_queue_res {
                                    Ok(schedule_queue) => {
                                        schedule_queue.schedule(
                                            &self.global_tasks_queue,
                                            &mut context,
                                            self,
                                        );
                                    }
                                    Err(cause) => {
                                        graph.record_node_error(
                                            executed_pid,
                                            NodeErrorType::ScheduleEventError(cause.clone()),
                                        );
                                        return Err(cause);
                                    }
                                }
                            }
                        }
                        Err(error_type) => {
                            let cause = error_type.get_error_code();
                            if let Some((graph, node_index)) = task_info {
                                graph.record_node_error(node_index, *error_type);
                            }
                            return Err(cause);
                        }
                    }
                }
            }

            Ok(())
        }
    }

    pub fn format_graph_nodes(&self) -> String {
        self.graph.format_graph_nodes(false)
    }

    pub fn fetch_profiling(&self, collect_metrics: bool) -> HashMap<u32, PlanProfile> {
        match collect_metrics {
            true => self
                .graph
                .fetch_profiling(Some(self.settings.executor_node_id.clone())),
            false => self.graph.fetch_profiling(None),
        }
    }

    pub fn top_memory_plan_nodes(&self, limit: usize) -> Vec<PlanNodeMemoryUsage> {
        self.graph.top_memory_plan_nodes(limit)
    }

    pub fn fetch_perf_counters(&self) -> NodePerfCounters {
        self.graph.fetch_perf_counters()
    }

    pub fn get_query_execution_stats(&self) -> ExecutorStatsSnapshot {
        self.graph.get_query_execution_stats()
    }
}

impl Drop for QueryPipelineExecutor {
    fn drop(&mut self) {
        let _guard = LimitMemGuard::enter_unlimited();

        self.finish::<()>(None);

        let cause = match self.finished_error.lock().as_ref() {
            Some(cause) => cause.clone(),
            None => ErrorCode::Internal("Pipeline illegal state: not successfully shutdown"),
        };

        let mut on_finished_chain = self.on_finished_chain.lock();

        // untracking for on finished
        let tracking_payload = ThreadTracker::new_tracking_payload();
        let _guard = ThreadTracker::tracking(tracking_payload);
        let profiling = self.fetch_profiling(true);
        let info = ExecutionInfo::create(Err(cause), profiling);
        if let Err(cause) = on_finished_chain.apply(info) {
            warn!("Shutdown failure: {:?}", cause);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::time::Duration;
    use std::time::Instant;

    use databend_common_base::runtime::Thread;
    use databend_common_base::runtime::ThreadTracker;
    use databend_common_exception::ErrorCode;
    use databend_common_exception::Result;
    use databend_common_pipeline::core::Event;
    use databend_common_pipeline::core::ExecutionInfo;
    use databend_common_pipeline::core::Pipe;
    use databend_common_pipeline::core::PipeItem;
    use databend_common_pipeline::core::Pipeline;
    use databend_common_pipeline::core::Processor;
    use databend_common_pipeline::core::ProcessorPtr;
    use databend_common_pipeline::core::SyncTaskHandle;
    use databend_common_pipeline::core::SyncTaskSet;
    use databend_common_pipeline::core::basic_callback;
    use databend_common_pipeline::core::check_interrupt;
    use parking_lot::Mutex;
    use petgraph::graph::NodeIndex;

    use super::QueryPipelineExecutor;
    use crate::pipelines::executor::ExecutorSettings;
    use crate::servers::flight::v1::exchange::DataExchangeManager;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_worker_error_precedes_interrupt() -> anyhow::Result<()> {
        let _fixture = TestFixture::setup().await?;

        // Exercise errors from both process() and the subsequent event() call.
        for fail_in_process in [true, false] {
            let executor =
                create_test_executor("test-worker-error-precedes-interrupt", fail_in_process)?;
            executor.init(executor.graph.clone())?;
            let cause = unsafe { executor.execute_single_thread(0) }.unwrap_err();
            assert_eq!(cause.code(), ErrorCode::UNRESOLVABLE_CONFLICT);

            // Pause the failing worker before its outer finish() call and let a sibling
            // observe interruption. This interleaving used to save ABORTED_QUERY first.
            let sibling = executor.clone();
            let payload = executor
                .graph
                .get_node_tracking_payload(NodeIndex::new(0))
                .clone();
            Thread::spawn(move || {
                let _guard = ThreadTracker::tracking(payload);
                if let Err(cause) = check_interrupt() {
                    sibling.finish(Some(cause));
                }
            })
            .join()
            .unwrap();

            executor.finish(Some(cause));
            assert!(executor.graph.is_should_finish());
            executor.finish(Some(ErrorCode::aborting()));
            assert_eq!(
                executor.finished_error.lock().as_ref().unwrap().code(),
                ErrorCode::UNRESOLVABLE_CONFLICT,
            );
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_finish_preserves_first_concrete_cause() -> anyhow::Result<()> {
        let _fixture = TestFixture::setup().await?;
        let executor = create_test_executor("test-finish-preserves-first-concrete-cause", true)?;
        let finished_code = || executor.finished_error.lock().as_ref().unwrap().code();

        executor.finish(Some(ErrorCode::aborting()));
        assert_eq!(finished_code(), ErrorCode::ABORTED_QUERY);

        executor.finish(Some(ErrorCode::QueryKilled("KILL QUERY")));
        assert_eq!(finished_code(), ErrorCode::QUERY_KILLED);

        executor.finish(Some(ErrorCode::Internal("later failure")));
        assert_eq!(finished_code(), ErrorCode::QUERY_KILLED);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_memory_limit_diagnostics_release_finished_error() -> anyhow::Result<()> {
        let _fixture = TestFixture::setup().await?;
        let executor = create_test_executor("test-memory-limit-diagnostics-lock-order", true)?;

        // Hold the coordinator lock like DataExchangeManager::shutdown_query does before it
        // calls finish(). The OOM worker's diagnostics wait for this lock.
        let exchange_manager = DataExchangeManager::instance();
        let coordinator_guard = exchange_manager.lock_queries_coordinator_for_test();

        let oom_worker = executor.clone();
        let oom_handle = Thread::spawn(move || {
            oom_worker.finish(Some(ErrorCode::MemoryExceedsLimit("test memory limit")));
        });

        // The OOM worker must save its error and interrupt the graph before it waits in the
        // diagnostics. Before the fix it waited while it held `finished_error`.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !executor.graph.is_should_finish() {
            assert!(
                Instant::now() < deadline,
                "memory limit diagnostics blocked graph interruption"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

        // This call deadlocked when the OOM worker held `finished_error` in the diagnostics.
        executor.finish(Some(ErrorCode::aborting()));
        assert_eq!(
            executor.finished_error.lock().as_ref().unwrap().code(),
            ErrorCode::MEMORY_EXCEEDS_LIMIT,
        );

        drop(coordinator_guard);
        oom_handle.join().unwrap();
        Ok(())
    }

    /// `try_send` wakes the receiver while it holds the channel's listener lock, and the
    /// pending `recv` future takes the same lock when it is dropped. The waker must not
    /// destroy the graph on that thread, even if it holds the last executor reference.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_waker_with_last_reference_does_not_drop_graph_inline() -> anyhow::Result<()> {
        let _fixture = TestFixture::setup().await?;
        let timeout = Duration::from_secs(10);

        let (data_tx, data_rx) = async_channel::unbounded::<()>();
        let (drop_started_tx, drop_started_rx) = mpsc::channel();
        let (resume_drop_tx, resume_drop_rx) = mpsc::channel::<()>();
        let resume_drop_rx = Mutex::new(resume_drop_rx);

        let mut pipeline = Pipeline::create();
        let tasks = SyncTaskSet::new(0, pipeline.get_waker());
        pipeline.add_pipe(Pipe::create(0, 0, vec![PipeItem::create(
            ProcessorPtr::create(Box::new(PendingRecvProcessor {
                tasks,
                receiver: data_rx,
                handle: None,
            })),
            vec![],
            vec![],
        )]));
        pipeline.set_max_threads(1);
        pipeline.set_on_finished(basic_callback(move |_: &ExecutionInfo| {
            let _ = drop_started_tx.send(std::thread::current().id());
            let _ = resume_drop_rx.lock().recv_timeout(timeout);
            Ok(())
        }));
        let executor =
            QueryPipelineExecutor::create(pipeline, test_settings("test-waker-last-reference"))?;
        executor.init(executor.graph.clone())?;

        // Pause the waker after it upgrades its weak reference, then release ours.
        let tasks_queue = executor.global_tasks_queue.clone();
        let tasks_guard = tasks_queue.lock_workers_tasks_for_test();
        let (sent_tx, sent_rx) = mpsc::channel();
        let sender = data_tx.clone();
        Thread::spawn(move || {
            let sent = sender.try_send(()).is_ok();
            let _ = sent_tx.send((std::thread::current().id(), sent));
        });
        let deadline = Instant::now() + timeout;
        while Arc::strong_count(&executor) != 2 {
            assert!(Instant::now() < deadline, "waker did not run");
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(executor);
        drop(tasks_guard);

        // The queued wake-up owns the graph, so the queue must be released before the
        // executor drops its fields. The on_finished callback holds the drop until then.
        let drop_thread = drop_started_rx.recv_timeout(timeout)?;
        drop(tasks_queue);
        resume_drop_tx.send(())?;

        let (send_thread, sent) = sent_rx
            .recv_timeout(timeout)
            .expect("sender deadlocked while dropping the executor in its waker");
        assert!(sent);
        assert_ne!(send_thread, drop_thread);

        // The graph owns every receiver, including the one in the pending recv, so the
        // channel closes only after the graph is dropped.
        let deadline = Instant::now() + timeout;
        while !data_tx.is_closed() {
            assert!(Instant::now() < deadline, "graph was not dropped");
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    fn create_test_executor(
        query_id: &str,
        fail_in_process: bool,
    ) -> Result<Arc<QueryPipelineExecutor>> {
        let mut pipeline = Pipeline::create();
        pipeline.add_pipe(Pipe::create(0, 0, vec![PipeItem::create(
            ProcessorPtr::create(Box::new(FailingProcessor {
                fail_in_process,
                processed: false,
            })),
            vec![],
            vec![],
        )]));
        pipeline.set_max_threads(1);
        QueryPipelineExecutor::create(pipeline, test_settings(query_id))
    }

    fn test_settings(query_id: &str) -> ExecutorSettings {
        ExecutorSettings {
            query_id: Arc::new(query_id.to_string()),
            max_threads: 1,
            max_execute_time_in_seconds: Default::default(),
            executor_node_id: String::new(),
            perf_event_groups: vec![],
        }
    }

    struct PendingRecvProcessor {
        tasks: SyncTaskSet,
        receiver: async_channel::Receiver<()>,
        handle: Option<SyncTaskHandle<'static, bool>>,
    }

    impl Processor for PendingRecvProcessor {
        fn name(&self) -> String {
            "PendingRecvProcessor".to_string()
        }

        fn as_any(&mut self) -> &mut dyn Any {
            self
        }

        fn event(&mut self) -> Result<Event> {
            let receiver = self.receiver.clone();
            self.handle = Some(self.tasks.spawn(
                NodeIndex::new(0),
                Box::pin(async move { receiver.recv().await.is_ok() }),
            ));
            Ok(Event::NeedData)
        }
    }

    struct FailingProcessor {
        fail_in_process: bool,
        processed: bool,
    }

    impl Processor for FailingProcessor {
        fn name(&self) -> String {
            "FailingProcessor".to_string()
        }

        fn as_any(&mut self) -> &mut dyn Any {
            self
        }

        fn event(&mut self) -> Result<Event> {
            if self.processed {
                return Err(ErrorCode::UnresolvableConflict("test conflict"));
            }
            Ok(Event::Sync)
        }

        fn process(&mut self) -> Result<()> {
            self.processed = true;
            if self.fail_in_process {
                return Err(ErrorCode::UnresolvableConflict("test conflict"));
            }
            Ok(())
        }
    }
}
