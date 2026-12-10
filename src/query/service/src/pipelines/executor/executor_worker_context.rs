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

use std::fmt::Debug;
use std::fmt::Formatter;
use std::intrinsics::assume;
use std::sync::Arc;
use std::time::Instant;
use std::time::SystemTime;

use databend_common_base::runtime::PerfCounters;
use databend_common_base::runtime::PerfEvent;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::error_info::NodeErrorType;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use petgraph::prelude::NodeIndex;

use crate::pipelines::executor::RunningGraph;
use crate::pipelines::executor::WorkersCondvar;
use crate::pipelines::executor::executor_graph::ProcessorWrapper;
use crate::pipelines::executor::memory_limit_diagnostics::out_of_limit_error;

pub enum ExecutorTask {
    None,
    Sync(ProcessorWrapper),
    AsyncCompleted(CompletedAsyncTask),
}

pub struct CompletedAsyncTask {
    pub id: NodeIndex,
    pub worker_id: usize,
    pub res: Result<()>,
    pub graph: Arc<RunningGraph>,
}

impl CompletedAsyncTask {
    pub fn create(
        id: NodeIndex,
        worker_id: usize,
        res: Result<()>,
        graph: Arc<RunningGraph>,
    ) -> Self {
        CompletedAsyncTask {
            id,
            worker_id,
            res,
            graph,
        }
    }
}

/// Yield a long-running sync chain back to the global queue once it has run for at
/// least 1 ms and completed async tasks (e.g. network exchange / S3 I/O) are waiting.
const SYNC_CHAIN_YIELD_NANOS: u128 = 1_000_000;
/// Cap consecutive async completions per worker so heavy async streams cannot starve sync work.
const MAX_CONSECUTIVE_ASYNC_TASKS: usize = 64;

pub struct ExecutorWorkerContext {
    worker_id: usize,
    task: ExecutorTask,
    workers_condvar: Arc<WorkersCondvar>,
    perf_counters: Option<PerfCounters>,
    sync_chain_nanos: u128,
    consecutive_async_tasks: usize,
}

impl ExecutorWorkerContext {
    pub fn create(worker_id: usize, workers_condvar: Arc<WorkersCondvar>) -> Self {
        ExecutorWorkerContext {
            worker_id,
            workers_condvar,
            task: ExecutorTask::None,
            perf_counters: None,
            sync_chain_nanos: 0,
            consecutive_async_tasks: 0,
        }
    }

    #[inline]
    pub(crate) fn reset_sync_chain(&mut self) {
        self.sync_chain_nanos = 0;
    }

    #[inline]
    pub(crate) fn should_prefer_async(&self) -> bool {
        self.consecutive_async_tasks < MAX_CONSECUTIVE_ASYNC_TASKS
    }

    #[inline]
    pub(crate) fn should_yield_for_async(&self) -> bool {
        self.sync_chain_nanos >= SYNC_CHAIN_YIELD_NANOS
    }

    #[inline]
    pub(crate) fn on_global_task_popped(&mut self, task: &ExecutorTask) {
        match task {
            ExecutorTask::Sync(_) => self.consecutive_async_tasks = 0,
            ExecutorTask::AsyncCompleted(_) => {
                self.consecutive_async_tasks = self.consecutive_async_tasks.saturating_add(1);
            }
            ExecutorTask::None => {}
        }
    }

    /// Initialize hardware performance counters for this worker thread.
    /// Silently does nothing if perf events are unavailable (non-Linux, no permissions, etc).
    pub fn init_perf_counters(&mut self, event_groups: &[Vec<PerfEvent>]) {
        self.perf_counters = PerfCounters::try_new(event_groups);
    }

    pub fn has_task(&self) -> bool {
        !matches!(&self.task, ExecutorTask::None)
    }

    pub fn get_worker_id(&self) -> usize {
        self.worker_id
    }

    pub fn set_task(&mut self, task: ExecutorTask) {
        self.task = task
    }

    pub fn take_task(&mut self) -> ExecutorTask {
        std::mem::replace(&mut self.task, ExecutorTask::None)
    }

    pub fn get_task_info(&self) -> Option<(Arc<RunningGraph>, NodeIndex)> {
        unsafe {
            match &self.task {
                ExecutorTask::None => None,
                ExecutorTask::Sync(p) => Some((p.graph.clone(), p.processor.id())),
                ExecutorTask::AsyncCompleted(p) => Some((p.graph.clone(), p.id)),
            }
        }
    }

    /// # Safety
    pub unsafe fn execute_task(
        &mut self,
    ) -> std::result::Result<(NodeIndex, Arc<RunningGraph>), Box<NodeErrorType>> {
        unsafe {
            match self.take_task() {
                ExecutorTask::None => Err(Box::new(NodeErrorType::LocalError(
                    ErrorCode::Internal("Execute none task."),
                ))),
                ExecutorTask::Sync(processor) => self
                    .execute_sync_task(processor)
                    .map_err(|cause| Box::new(NodeErrorType::SyncProcessError(cause))),
                ExecutorTask::AsyncCompleted(task) => task
                    .res
                    .map(|()| (task.id, task.graph))
                    .map_err(|cause| Box::new(NodeErrorType::AsyncProcessError(cause))),
            }
        }
    }

    /// # Safety
    unsafe fn execute_sync_task(
        &mut self,
        proc: ProcessorWrapper,
    ) -> Result<(NodeIndex, Arc<RunningGraph>)> {
        unsafe {
            let payload = proc.graph.get_node_tracking_payload(proc.processor.id());
            let guard = ThreadTracker::tracking(payload.clone());
            let begin = SystemTime::now();
            let instant = Instant::now();

            let perf_enabled = payload.perf_enabled;
            if perf_enabled {
                if let Some(counters) = &mut self.perf_counters {
                    let _ = counters.reset_and_enable();
                }
            }

            proc.processor.process()?;

            if perf_enabled {
                if let Some(counters) = &mut self.perf_counters {
                    if let Ok(values) = counters.disable_and_read() {
                        Profile::record_perf_counters(values);
                    }
                }
            }

            let nanos = instant.elapsed().as_nanos();
            self.sync_chain_nanos = self.sync_chain_nanos.saturating_add(nanos);
            assume(nanos < 18446744073709551615_u128);
            Profile::record_usize_profile(ProfileStatisticsName::CpuTime, nanos as usize);
            let process_rows = proc.process_rows;
            proc.graph
                .record_process(begin, nanos as usize / 1_000, process_rows);

            if let Err(out_of_limit) = guard.flush() {
                return Err(out_of_limit_error(out_of_limit));
            }

            Ok((proc.processor.id(), proc.graph))
        }
    }

    pub fn get_workers_condvar(&self) -> &Arc<WorkersCondvar> {
        &self.workers_condvar
    }
}

impl Debug for ExecutorTask {
    fn fmt(&self, f: &mut Formatter) -> core::fmt::Result {
        unsafe {
            match self {
                ExecutorTask::None => write!(f, "ExecutorTask::None"),
                ExecutorTask::Sync(p) => write!(
                    f,
                    "ExecutorTask::Sync {{ id: {}, name: {}}}",
                    p.processor.id().index(),
                    p.processor.name()
                ),
                ExecutorTask::AsyncCompleted(_) => write!(f, "ExecutorTask::CompletedAsync"),
            }
        }
    }
}
