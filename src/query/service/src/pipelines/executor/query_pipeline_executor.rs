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
    use std::time::Duration;
    use std::time::Instant;

    use databend_common_base::runtime::Thread;
    use databend_common_base::runtime::ThreadTracker;
    use databend_common_exception::ErrorCode;
    use databend_common_exception::Result;
    use databend_common_pipeline::core::Event;
    use databend_common_pipeline::core::Pipe;
    use databend_common_pipeline::core::PipeItem;
    use databend_common_pipeline::core::Pipeline;
    use databend_common_pipeline::core::Processor;
    use databend_common_pipeline::core::ProcessorPtr;
    use databend_common_pipeline::core::check_interrupt;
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
        let settings = ExecutorSettings {
            query_id: Arc::new(query_id.to_string()),
            max_threads: 1,
            max_execute_time_in_seconds: Default::default(),
            executor_node_id: String::new(),
            perf_event_groups: vec![],
        };
        QueryPipelineExecutor::create(pipeline, settings)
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

    mod fairness {
        use std::any::Any;
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        use databend_common_base::base::GlobalInstance;
        use databend_common_base::runtime::GlobalIORuntime;
        use databend_common_exception::ErrorCode;
        use databend_common_exception::Result;
        use databend_common_expression::DataBlock;
        use databend_common_pipeline::basic::create_resize_item;
        use databend_common_pipeline::core::Event;
        use databend_common_pipeline::core::InputPort;
        use databend_common_pipeline::core::OutputPort;
        use databend_common_pipeline::core::Pipe;
        use databend_common_pipeline::core::PipeItem;
        use databend_common_pipeline::core::Pipeline;
        use databend_common_pipeline::core::Processor;
        use databend_common_pipeline::core::ProcessorPtr;
        use databend_common_pipeline_transforms::processors::AsyncAccumulatingTransform;
        use databend_common_pipeline_transforms::processors::AsyncAccumulatingTransformer;
        use databend_common_pipeline_transforms::processors::TransformDummy;

        use crate::pipelines::executor::ExecutorSettings;
        use crate::pipelines::executor::QueryPipelineExecutor;
        use crate::pipelines::executor::QueryWorkerPool;

        struct TestEnvGuard {
            #[cfg(debug_assertions)]
            thread_name: String,
        }

        impl TestEnvGuard {
            fn init() -> Self {
                #[cfg(debug_assertions)]
                {
                    let thread_name = std::thread::current()
                        .name()
                        .unwrap_or("executor_test")
                        .to_string();
                    GlobalInstance::init_testing(&thread_name);
                    let _ = GlobalIORuntime::init(4);
                    GlobalInstance::set(QueryWorkerPool::new(16, Duration::from_secs(30)));
                    Self { thread_name }
                }
                #[cfg(not(debug_assertions))]
                {
                    static INIT: std::sync::Once = std::sync::Once::new();
                    INIT.call_once(|| {
                        GlobalInstance::init_production();
                        let _ = GlobalIORuntime::init(4);
                        GlobalInstance::set(QueryWorkerPool::new(16, Duration::from_secs(30)));
                    });
                    Self {}
                }
            }
        }

        impl Drop for TestEnvGuard {
            fn drop(&mut self) {
                #[cfg(debug_assertions)]
                {
                    GlobalInstance::drop_testing(&self.thread_name);
                }
            }
        }

        fn test_settings(name: &str, max_threads: usize) -> ExecutorSettings {
            ExecutorSettings {
                query_id: Arc::new(name.to_string()),
                max_execute_time_in_seconds: Duration::from_secs(10),
                max_threads: max_threads as u64,
                executor_node_id: "node-0".to_string(),
                perf_event_groups: vec![],
            }
        }

        struct SlowSyncSource {
            output: Arc<OutputPort>,
            remaining: usize,
            sleep_ms: u64,
            row_tag: usize,
            fail_after: Option<usize>,
            produced: usize,
            produced_counter: Arc<AtomicUsize>,
            ready_block: Option<DataBlock>,
        }

        #[async_trait::async_trait]
        impl Processor for SlowSyncSource {
            fn name(&self) -> String {
                "SlowSyncSource".to_string()
            }
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }
            fn event(&mut self) -> Result<Event> {
                if self.output.is_finished() {
                    return Ok(Event::Finished);
                }
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                if let Some(block) = self.ready_block.take() {
                    self.output.push_data(Ok(block));
                    return Ok(Event::NeedConsume);
                }
                if self.remaining == 0 {
                    self.output.finish();
                    return Ok(Event::Finished);
                }
                Ok(Event::Sync)
            }
            fn process(&mut self) -> Result<()> {
                if self.sleep_ms > 0 {
                    std::thread::sleep(Duration::from_millis(self.sleep_ms));
                }
                if self.fail_after.is_some_and(|n| self.produced >= n) {
                    return Err(ErrorCode::Internal("injected sync failure"));
                }
                self.remaining -= 1;
                self.produced += 1;
                self.produced_counter.fetch_add(1, Ordering::SeqCst);
                self.ready_block = Some(DataBlock::new(vec![], self.row_tag));
                Ok(())
            }
        }

        struct FastAsyncSource {
            output: Arc<OutputPort>,
            rx: async_channel::Receiver<Result<DataBlock>>,
            pending: Option<DataBlock>,
            finished: bool,
        }

        #[async_trait::async_trait]
        impl Processor for FastAsyncSource {
            fn name(&self) -> String {
                "FastAsyncSource".to_string()
            }
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }
            fn event(&mut self) -> Result<Event> {
                if self.output.is_finished() || self.finished {
                    self.output.finish();
                    return Ok(Event::Finished);
                }
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                if let Some(block) = self.pending.take() {
                    self.output.push_data(Ok(block));
                }
                Ok(Event::Async)
            }
            async fn async_process(&mut self) -> Result<()> {
                match self.rx.recv().await {
                    Ok(res) => {
                        self.pending = Some(res?);
                    }
                    Err(_) => self.finished = true,
                }
                Ok(())
            }
        }

        struct AsyncUploadPassthrough {
            input: Arc<InputPort>,
            output: Arc<OutputPort>,
            pending: Option<DataBlock>,
            ready: Option<DataBlock>,
        }

        #[async_trait::async_trait]
        impl Processor for AsyncUploadPassthrough {
            fn name(&self) -> String {
                "AsyncUploadPassthrough".to_string()
            }
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }
            fn event(&mut self) -> Result<Event> {
                if self.output.is_finished() {
                    self.input.finish();
                    return Ok(Event::Finished);
                }
                if let Some(b) = self.ready.take() {
                    if self.output.can_push() {
                        self.output.push_data(Ok(b));
                        return Ok(Event::NeedConsume);
                    }
                    self.ready = Some(b);
                    return Ok(Event::NeedConsume);
                }
                if self.pending.is_some() {
                    return Ok(Event::Async);
                }
                if self.input.has_data() {
                    self.pending = Some(self.input.pull_data().unwrap()?);
                    return Ok(Event::Async);
                }
                if self.input.is_finished() {
                    self.output.finish();
                    return Ok(Event::Finished);
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
            async fn async_process(&mut self) -> Result<()> {
                let b = self.pending.take().unwrap();
                tokio::task::yield_now().await;
                self.ready = Some(b);
                Ok(())
            }
        }

        struct SyncDeserPassthrough {
            input: Arc<InputPort>,
            output: Arc<OutputPort>,
            pending: Option<DataBlock>,
            ready: Option<DataBlock>,
        }

        #[async_trait::async_trait]
        impl Processor for SyncDeserPassthrough {
            fn name(&self) -> String {
                "SyncDeserPassthrough".to_string()
            }
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }
            fn event(&mut self) -> Result<Event> {
                if self.output.is_finished() {
                    self.input.finish();
                    return Ok(Event::Finished);
                }
                if let Some(b) = self.ready.take() {
                    if self.output.can_push() {
                        self.output.push_data(Ok(b));
                        return Ok(Event::NeedConsume);
                    }
                    self.ready = Some(b);
                    return Ok(Event::NeedConsume);
                }
                if self.pending.is_some() {
                    return Ok(Event::Sync);
                }
                if self.input.has_data() {
                    let b = self.input.pull_data().unwrap()?;
                    // Mirror TransformExchangeDeserializer: remote blocks (num_rows==2) run Event::Sync,
                    // local blocks (num_rows==1) pass through directly.
                    if b.num_rows() == 2 {
                        self.pending = Some(b);
                        return Ok(Event::Sync);
                    }
                    if self.output.can_push() {
                        self.output.push_data(Ok(b));
                    } else {
                        self.ready = Some(b);
                    }
                    return Ok(Event::NeedConsume);
                }
                if self.input.is_finished() {
                    self.output.finish();
                    return Ok(Event::Finished);
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
            fn process(&mut self) -> Result<()> {
                self.ready = self.pending.take();
                Ok(())
            }
        }

        struct SyncAgg {
            local_done: Arc<AtomicUsize>,
            local_total: usize,
            local_seen: usize,
            remote_seen: usize,
            remote_total: Arc<AtomicUsize>,
            remote_before_local_half: Arc<AtomicUsize>,
            finished_total: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl AsyncAccumulatingTransform for SyncAgg {
            const NAME: &'static str = "TestSyncAgg";
            const SYNC_TRANSFORM: bool = true;

            fn transform_sync(&mut self, data: DataBlock) -> Result<Option<DataBlock>> {
                if data.num_rows() == 2 {
                    self.remote_seen += 1;
                    self.remote_total.fetch_add(1, Ordering::SeqCst);
                    if self.local_done.load(Ordering::SeqCst) < self.local_total / 2 {
                        self.remote_before_local_half.fetch_add(1, Ordering::SeqCst);
                    }
                } else {
                    self.local_seen += 1;
                }
                Ok(None)
            }

            async fn transform(&mut self, data: DataBlock) -> Result<Option<DataBlock>> {
                self.transform_sync(data)
            }

            async fn on_finish(&mut self, _output: bool) -> Result<Option<DataBlock>> {
                tokio::task::yield_now().await;
                let total = self.local_seen + self.remote_seen;
                self.finished_total.store(total, Ordering::SeqCst);
                Ok(Some(DataBlock::new(vec![], total)))
            }
        }

        struct DrainSink {
            input: Arc<InputPort>,
            limit: Option<usize>,
            received: Arc<AtomicUsize>,
            local_seen: Option<Arc<AtomicUsize>>,
            async_seen: Option<Arc<AtomicUsize>>,
            sync_before_async_cap: Option<(usize, Arc<AtomicUsize>)>,
        }

        #[async_trait::async_trait]
        impl Processor for DrainSink {
            fn name(&self) -> String {
                "DrainSink".to_string()
            }
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }
            fn event(&mut self) -> Result<Event> {
                if let Some(lim) = self.limit
                    && self.received.load(Ordering::SeqCst) >= lim
                {
                    self.input.finish();
                    return Ok(Event::Finished);
                }
                if self.input.has_data() {
                    let block = self.input.pull_data().unwrap()?;
                    let n = self.received.fetch_add(1, Ordering::SeqCst) + 1;
                    if block.num_rows() == 1 {
                        if let Some(c) = &self.local_seen {
                            c.fetch_add(1, Ordering::SeqCst);
                        }
                        if let Some((cap, sync_early)) = &self.sync_before_async_cap
                            && let Some(a) = &self.async_seen
                            && a.load(Ordering::SeqCst) < *cap
                        {
                            sync_early.fetch_add(1, Ordering::SeqCst);
                        }
                    } else if block.num_rows() == 2
                        && let Some(c) = &self.async_seen
                    {
                        c.fetch_add(1, Ordering::SeqCst);
                    }
                    if let Some(lim) = self.limit
                        && n >= lim
                    {
                        self.input.finish();
                        return Ok(Event::Finished);
                    }
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
                if self.input.is_finished() {
                    return Ok(Event::Finished);
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
        }

        #[test]
        fn test_cow_merge_exchange_sync_aggregator_and_collapsed_ports() -> Result<()> {
            let _guard = TestEnvGuard::init();

            let threads = 4usize;
            let upload_width = 16usize;
            let local_blocks_per_thread = 25usize;
            let local_total = threads * local_blocks_per_thread;
            let remote_sources = 3usize;
            let remote_blocks_per_source = 60usize;
            let expected_remote = remote_sources * remote_blocks_per_source;

            let local_done = Arc::new(AtomicUsize::new(0));
            let remote_total = Arc::new(AtomicUsize::new(0));
            let remote_before_local_half = Arc::new(AtomicUsize::new(0));
            let finished_total = Arc::new(AtomicUsize::new(0));

            // Local DataMutation: 4 SlowSyncSource -> Resize(4->16) -> 16 AsyncUpload -> Resize(16->1)
            let mut local_sources = Vec::with_capacity(threads);
            for _ in 0..threads {
                let output = OutputPort::create();
                local_sources.push(PipeItem::create(
                    ProcessorPtr::create(Box::new(SlowSyncSource {
                        output: output.clone(),
                        remaining: local_blocks_per_thread,
                        sleep_ms: 20,
                        row_tag: 1,
                        fail_after: None,
                        produced: 0,
                        produced_counter: local_done.clone(),
                        ready_block: None,
                    })),
                    vec![],
                    vec![output],
                ));
            }

            let mut pipeline = Pipeline::create();
            pipeline.add_pipe(Pipe::create(0, threads, local_sources));
            pipeline.add_pipe(Pipe::create(threads, upload_width, vec![
                create_resize_item(threads, upload_width),
            ]));
            let mut uploads = Vec::with_capacity(upload_width);
            for _ in 0..upload_width {
                let i = InputPort::create();
                let o = OutputPort::create();
                uploads.push(PipeItem::create(
                    ProcessorPtr::create(Box::new(AsyncUploadPassthrough {
                        input: i.clone(),
                        output: o.clone(),
                        pending: None,
                        ready: None,
                    })),
                    vec![i],
                    vec![o],
                ));
            }
            pipeline.add_pipe(Pipe::create(upload_width, upload_width, uploads));
            // Collapsed matched output ports (matching add_matched_mutation_workers Resize(uw -> 1)).
            pipeline.add_pipe(Pipe::create(upload_width, 1, vec![create_resize_item(
                upload_width,
                1,
            )]));

            // via_exchange_source: 1 local Dummy + 3 remote FastAsyncSource -> Deser -> Resize(4->1) -> SyncAgg
            let mut merge_items = Vec::with_capacity(1 + remote_sources);
            {
                let i = InputPort::create();
                let o = OutputPort::create();
                merge_items.push(PipeItem::create(
                    TransformDummy::create(i.clone(), o.clone()),
                    vec![i],
                    vec![o],
                ));
            }
            for _ in 0..remote_sources {
                let (tx, rx) = async_channel::bounded(1);
                GlobalIORuntime::instance().spawn(async move {
                    for _ in 0..remote_blocks_per_source {
                        if tx.send(Ok(DataBlock::new(vec![], 2))).await.is_err() {
                            break;
                        }
                    }
                });
                let o = OutputPort::create();
                merge_items.push(PipeItem::create(
                    ProcessorPtr::create(Box::new(FastAsyncSource {
                        output: o.clone(),
                        rx,
                        pending: None,
                        finished: false,
                    })),
                    vec![],
                    vec![o],
                ));
            }
            pipeline.add_pipe(Pipe::create(1, 1 + remote_sources, merge_items));

            let mut desers = Vec::with_capacity(1 + remote_sources);
            for _ in 0..(1 + remote_sources) {
                let i = InputPort::create();
                let o = OutputPort::create();
                desers.push(PipeItem::create(
                    ProcessorPtr::create(Box::new(SyncDeserPassthrough {
                        input: i.clone(),
                        output: o.clone(),
                        pending: None,
                        ready: None,
                    })),
                    vec![i],
                    vec![o],
                ));
            }
            pipeline.add_pipe(Pipe::create(1 + remote_sources, 1 + remote_sources, desers));
            pipeline.add_pipe(Pipe::create(1 + remote_sources, 1, vec![
                create_resize_item(1 + remote_sources, 1),
            ]));

            let agg_in = InputPort::create();
            let agg_out = OutputPort::create();
            pipeline.add_pipe(Pipe::create(1, 1, vec![PipeItem::create(
                ProcessorPtr::create(AsyncAccumulatingTransformer::create(
                    agg_in.clone(),
                    agg_out.clone(),
                    SyncAgg {
                        local_done: local_done.clone(),
                        local_total,
                        local_seen: 0,
                        remote_seen: 0,
                        remote_total: remote_total.clone(),
                        remote_before_local_half: remote_before_local_half.clone(),
                        finished_total: finished_total.clone(),
                    },
                )),
                vec![agg_in],
                vec![agg_out],
            )]));

            let sink_in = InputPort::create();
            let sink_received = Arc::new(AtomicUsize::new(0));
            pipeline.add_pipe(Pipe::create(1, 0, vec![PipeItem::create(
                ProcessorPtr::create(Box::new(DrainSink {
                    input: sink_in.clone(),
                    limit: None,
                    received: sink_received.clone(),
                    local_seen: None,
                    async_seen: None,
                    sync_before_async_cap: None,
                })),
                vec![sink_in],
                vec![],
            )]));
            pipeline.set_max_threads(threads);

            let executor = QueryPipelineExecutor::create(
                pipeline,
                test_settings("test_cow_merge_exchange_fixed", threads),
            )?;
            executor.execute()?;

            let drained_early = remote_before_local_half.load(Ordering::SeqCst);
            assert_eq!(remote_total.load(Ordering::SeqCst), expected_remote);
            assert_eq!(
                finished_total.load(Ordering::SeqCst),
                local_total + expected_remote
            );
            assert_eq!(sink_received.load(Ordering::SeqCst), 1);
            assert!(
                drained_early >= expected_remote * 4 / 5,
                "remote blocks should drain promptly alongside saturated local sync CoW, got {drained_early}/{expected_remote}"
            );
            Ok(())
        }

        #[test]
        fn test_single_thread_mixed_sync_and_async_no_hang() -> Result<()> {
            let _guard = TestEnvGuard::init();

            let local_total = 20usize;
            let expected_remote = 100usize;
            let local_done = Arc::new(AtomicUsize::new(0));
            let remote_total = Arc::new(AtomicUsize::new(0));
            let remote_before_local_half = Arc::new(AtomicUsize::new(0));
            let finished_total = Arc::new(AtomicUsize::new(0));

            let (tx, rx) = async_channel::bounded(1);
            GlobalIORuntime::instance().spawn(async move {
                for _ in 0..expected_remote {
                    if tx.send(Ok(DataBlock::new(vec![], 2))).await.is_err() {
                        break;
                    }
                }
            });

            let sync_out = OutputPort::create();
            let async_out = OutputPort::create();
            let mut pipeline = Pipeline::create();
            pipeline.add_pipe(Pipe::create(0, 2, vec![
                PipeItem::create(
                    ProcessorPtr::create(Box::new(SlowSyncSource {
                        output: sync_out.clone(),
                        remaining: local_total,
                        sleep_ms: 5,
                        row_tag: 1,
                        fail_after: None,
                        produced: 0,
                        produced_counter: local_done.clone(),
                        ready_block: None,
                    })),
                    vec![],
                    vec![sync_out],
                ),
                PipeItem::create(
                    ProcessorPtr::create(Box::new(FastAsyncSource {
                        output: async_out.clone(),
                        rx,
                        pending: None,
                        finished: false,
                    })),
                    vec![],
                    vec![async_out],
                ),
            ]));
            pipeline.add_pipe(Pipe::create(2, 1, vec![create_resize_item(2, 1)]));

            let agg_in = InputPort::create();
            let agg_out = OutputPort::create();
            pipeline.add_pipe(Pipe::create(1, 1, vec![PipeItem::create(
                ProcessorPtr::create(AsyncAccumulatingTransformer::create(
                    agg_in.clone(),
                    agg_out.clone(),
                    SyncAgg {
                        local_done: local_done.clone(),
                        local_total,
                        local_seen: 0,
                        remote_seen: 0,
                        remote_total: remote_total.clone(),
                        remote_before_local_half: remote_before_local_half.clone(),
                        finished_total: finished_total.clone(),
                    },
                )),
                vec![agg_in],
                vec![agg_out],
            )]));

            let sink_in = InputPort::create();
            let sink_received = Arc::new(AtomicUsize::new(0));
            pipeline.add_pipe(Pipe::create(1, 0, vec![PipeItem::create(
                ProcessorPtr::create(Box::new(DrainSink {
                    input: sink_in.clone(),
                    limit: None,
                    received: sink_received.clone(),
                    local_seen: None,
                    async_seen: None,
                    sync_before_async_cap: None,
                })),
                vec![sink_in],
                vec![],
            )]));
            pipeline.set_max_threads(1);

            let executor = QueryPipelineExecutor::create(
                pipeline,
                test_settings("test_single_thread_no_hang", 1),
            )?;
            executor.execute()?;

            assert_eq!(remote_total.load(Ordering::SeqCst), expected_remote);
            assert_eq!(
                finished_total.load(Ordering::SeqCst),
                local_total + expected_remote
            );
            assert_eq!(sink_received.load(Ordering::SeqCst), 1);
            let single_thread_early = remote_before_local_half.load(Ordering::SeqCst);
            // With 1 thread and 1 async source, each sync step yields once to drain >= 1 ready async
            // completion, so async progresses at least roughly 1:1 with the slow sync source instead
            // of starving until the entire sync chain finishes.
            assert!(
                single_thread_early >= local_total / 4,
                "single-thread executor starved async source: only {single_thread_early} drained before local half {}",
                local_total / 2
            );
            Ok(())
        }

        #[test]
        fn test_heavy_async_stream_does_not_starve_sync_branch() -> Result<()> {
            let _guard = TestEnvGuard::init();

            let threads = 1usize; // Worst case: single worker shared by heavy async stream + sync source.
            let async_blocks = 400usize;
            let sync_blocks = 40usize;

            let (tx, rx) = async_channel::bounded(16);
            GlobalIORuntime::instance().spawn(async move {
                for _ in 0..async_blocks {
                    if tx.send(Ok(DataBlock::new(vec![], 2))).await.is_err() {
                        break;
                    }
                }
            });

            let sync_done = Arc::new(AtomicUsize::new(0));
            let local_seen = Arc::new(AtomicUsize::new(0));
            let async_seen = Arc::new(AtomicUsize::new(0));
            let sync_early = Arc::new(AtomicUsize::new(0));
            let received = Arc::new(AtomicUsize::new(0));

            let sync_out = OutputPort::create();
            let async_out = OutputPort::create();
            let mut pipeline = Pipeline::create();
            pipeline.add_pipe(Pipe::create(0, 2, vec![
                PipeItem::create(
                    ProcessorPtr::create(Box::new(SlowSyncSource {
                        output: sync_out.clone(),
                        remaining: sync_blocks,
                        sleep_ms: 0,
                        row_tag: 1,
                        fail_after: None,
                        produced: 0,
                        produced_counter: sync_done,
                        ready_block: None,
                    })),
                    vec![],
                    vec![sync_out],
                ),
                PipeItem::create(
                    ProcessorPtr::create(Box::new(FastAsyncSource {
                        output: async_out.clone(),
                        rx,
                        pending: None,
                        finished: false,
                    })),
                    vec![],
                    vec![async_out],
                ),
            ]));
            pipeline.add_pipe(Pipe::create(2, 1, vec![create_resize_item(2, 1)]));

            let sink_in = InputPort::create();
            pipeline.add_pipe(Pipe::create(1, 0, vec![PipeItem::create(
                ProcessorPtr::create(Box::new(DrainSink {
                    input: sink_in.clone(),
                    limit: None,
                    received: received.clone(),
                    local_seen: Some(local_seen.clone()),
                    async_seen: Some(async_seen.clone()),
                    sync_before_async_cap: Some((async_blocks * 4 / 5, sync_early.clone())),
                })),
                vec![sink_in],
                vec![],
            )]));
            pipeline.set_max_threads(threads);

            let executor = QueryPipelineExecutor::create(
                pipeline,
                test_settings("test_heavy_async_no_sync_starvation", threads),
            )?;
            executor.execute()?;

            assert_eq!(local_seen.load(Ordering::SeqCst), sync_blocks);
            assert_eq!(async_seen.load(Ordering::SeqCst), async_blocks);
            assert_eq!(received.load(Ordering::SeqCst), sync_blocks + async_blocks);
            assert!(
                sync_early.load(Ordering::SeqCst) > 0,
                "sync branch was starved until heavy async stream drained"
            );
            Ok(())
        }

        #[test]
        fn test_sync_and_async_errors_and_early_finish_no_hang() -> Result<()> {
            let _guard = TestEnvGuard::init();

            // Case 1: Sync error while async sources are active.
            {
                let (tx, rx) = async_channel::bounded(1);
                GlobalIORuntime::instance().spawn(async move {
                    for _ in 0..200 {
                        if tx.send(Ok(DataBlock::new(vec![], 2))).await.is_err() {
                            break;
                        }
                    }
                });
                let sync_out = OutputPort::create();
                let async_out = OutputPort::create();
                let mut pipeline = Pipeline::create();
                pipeline.add_pipe(Pipe::create(0, 2, vec![
                    PipeItem::create(
                        ProcessorPtr::create(Box::new(SlowSyncSource {
                            output: sync_out.clone(),
                            remaining: 50,
                            sleep_ms: 5,
                            row_tag: 1,
                            fail_after: Some(2),
                            produced: 0,
                            produced_counter: Arc::new(AtomicUsize::new(0)),
                            ready_block: None,
                        })),
                        vec![],
                        vec![sync_out],
                    ),
                    PipeItem::create(
                        ProcessorPtr::create(Box::new(FastAsyncSource {
                            output: async_out.clone(),
                            rx,
                            pending: None,
                            finished: false,
                        })),
                        vec![],
                        vec![async_out],
                    ),
                ]));
                pipeline.add_pipe(Pipe::create(2, 1, vec![create_resize_item(2, 1)]));
                let sink_in = InputPort::create();
                pipeline.add_pipe(Pipe::create(1, 0, vec![PipeItem::create(
                    ProcessorPtr::create(Box::new(DrainSink {
                        input: sink_in.clone(),
                        limit: None,
                        received: Arc::new(AtomicUsize::new(0)),
                        local_seen: None,
                        async_seen: None,
                        sync_before_async_cap: None,
                    })),
                    vec![sink_in],
                    vec![],
                )]));
                pipeline.set_max_threads(2);
                let err = QueryPipelineExecutor::create(pipeline, test_settings("err_sync", 2))?
                    .execute()
                    .unwrap_err();
                assert!(err.message().contains("injected sync failure"), "got {err}");
            }

            // Case 2: Async error while sync threads are saturated.
            {
                let (tx, rx) = async_channel::bounded(1);
                GlobalIORuntime::instance().spawn(async move {
                    let _ = tx.send(Ok(DataBlock::new(vec![], 2))).await;
                    let _ = tx
                        .send(Err(ErrorCode::Internal("injected async failure")))
                        .await;
                });
                let mut items = Vec::new();
                for _ in 0..2 {
                    let sync_out = OutputPort::create();
                    items.push(PipeItem::create(
                        ProcessorPtr::create(Box::new(SlowSyncSource {
                            output: sync_out.clone(),
                            remaining: 100,
                            sleep_ms: 10,
                            row_tag: 1,
                            fail_after: None,
                            produced: 0,
                            produced_counter: Arc::new(AtomicUsize::new(0)),
                            ready_block: None,
                        })),
                        vec![],
                        vec![sync_out],
                    ));
                }
                let async_out = OutputPort::create();
                items.push(PipeItem::create(
                    ProcessorPtr::create(Box::new(FastAsyncSource {
                        output: async_out.clone(),
                        rx,
                        pending: None,
                        finished: false,
                    })),
                    vec![],
                    vec![async_out],
                ));
                let mut pipeline = Pipeline::create();
                pipeline.add_pipe(Pipe::create(0, 3, items));
                pipeline.add_pipe(Pipe::create(3, 1, vec![create_resize_item(3, 1)]));
                let sink_in = InputPort::create();
                pipeline.add_pipe(Pipe::create(1, 0, vec![PipeItem::create(
                    ProcessorPtr::create(Box::new(DrainSink {
                        input: sink_in.clone(),
                        limit: None,
                        received: Arc::new(AtomicUsize::new(0)),
                        local_seen: None,
                        async_seen: None,
                        sync_before_async_cap: None,
                    })),
                    vec![sink_in],
                    vec![],
                )]));
                pipeline.set_max_threads(2);
                let err = QueryPipelineExecutor::create(pipeline, test_settings("err_async", 2))?
                    .execute()
                    .unwrap_err();
                assert!(
                    err.message().contains("injected async failure"),
                    "got {err}"
                );
            }

            // Case 3: Early LIMIT-style sink finish cancels both sync and async sources cleanly.
            {
                let (tx, rx) = async_channel::bounded(1);
                GlobalIORuntime::instance().spawn(async move {
                    for _ in 0..500 {
                        if tx.send(Ok(DataBlock::new(vec![], 2))).await.is_err() {
                            break;
                        }
                    }
                });
                let mut items = Vec::new();
                for _ in 0..2 {
                    let sync_out = OutputPort::create();
                    items.push(PipeItem::create(
                        ProcessorPtr::create(Box::new(SlowSyncSource {
                            output: sync_out.clone(),
                            remaining: 200,
                            sleep_ms: 10,
                            row_tag: 1,
                            fail_after: None,
                            produced: 0,
                            produced_counter: Arc::new(AtomicUsize::new(0)),
                            ready_block: None,
                        })),
                        vec![],
                        vec![sync_out],
                    ));
                }
                let async_out = OutputPort::create();
                items.push(PipeItem::create(
                    ProcessorPtr::create(Box::new(FastAsyncSource {
                        output: async_out.clone(),
                        rx,
                        pending: None,
                        finished: false,
                    })),
                    vec![],
                    vec![async_out],
                ));
                let mut pipeline = Pipeline::create();
                pipeline.add_pipe(Pipe::create(0, 3, items));
                pipeline.add_pipe(Pipe::create(3, 1, vec![create_resize_item(3, 1)]));
                let sink_in = InputPort::create();
                let received = Arc::new(AtomicUsize::new(0));
                pipeline.add_pipe(Pipe::create(1, 0, vec![PipeItem::create(
                    ProcessorPtr::create(Box::new(DrainSink {
                        input: sink_in.clone(),
                        limit: Some(10),
                        received: received.clone(),
                        local_seen: None,
                        async_seen: None,
                        sync_before_async_cap: None,
                    })),
                    vec![sink_in],
                    vec![],
                )]));
                pipeline.set_max_threads(2);
                QueryPipelineExecutor::create(pipeline, test_settings("early_limit", 2))?
                    .execute()?;
                assert_eq!(received.load(Ordering::SeqCst), 10);
            }

            Ok(())
        }
    }
}
