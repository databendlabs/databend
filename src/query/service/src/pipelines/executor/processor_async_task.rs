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

use std::future::Future;
use std::intrinsics::assume;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

#[cfg(debug_assertions)]
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::catch_unwind;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_pipeline::core::ProcessorPtr;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use futures_util::future::Either;
use log::error;
use log::warn;
use petgraph::prelude::NodeIndex;
use tokio::time::sleep;

use crate::pipelines::executor::CompletedAsyncTask;
use crate::pipelines::executor::QueryExecutorTasksQueue;
use crate::pipelines::executor::RunningGraph;
use crate::pipelines::executor::WorkersCondvar;

const TARGET_DUMP_GRAPH: &str = "databend::log::dump_graph";

pub struct ProcessorAsyncTask {
    worker_id: usize,
    processor_id: NodeIndex,
    queue: Arc<QueryExecutorTasksQueue>,
    workers_condvar: Arc<WorkersCondvar>,
    instant: Instant,
    last_nanos: usize,
    graph: Arc<RunningGraph>,
    #[cfg(debug_assertions)]
    processor_name: Arc<str>,
    #[cfg(debug_assertions)]
    slow_polls: u32,
    inner: BoxFuture<'static, Result<()>>,
}

impl ProcessorAsyncTask {
    pub fn create<Inner: Future<Output = Result<()>> + Send + 'static>(
        query_id: Arc<String>,
        worker_id: usize,
        processor: ProcessorPtr,
        queue: Arc<QueryExecutorTasksQueue>,
        workers_condvar: Arc<WorkersCondvar>,
        graph: Arc<RunningGraph>,
        inner: Inner,
    ) -> ProcessorAsyncTask {
        let finished_notify = queue.get_finished_notify();

        let inner = async move {
            let left = Box::pin(inner);
            let right = Box::pin(finished_notify.notified());
            match futures::future::select(left, right).await {
                Either::Left((res, _)) => res,
                Either::Right((_, _)) => Err(ErrorCode::AbortedQuery(
                    "Query aborted due to server shutdown or query termination",
                )),
            }
        };

        let processor_id = unsafe { processor.id() };
        #[cfg(not(debug_assertions))]
        let processor_name = unsafe { processor.name() };
        #[cfg(debug_assertions)]
        let processor_name: Arc<str> = unsafe { processor.name() }.into();
        #[cfg(debug_assertions)]
        let poll_processor_name = Arc::clone(&processor_name);
        let queue_clone = queue.clone();
        let graph_clone = graph.clone();
        let inner = async move {
            let start = Instant::now();
            let mut inner = inner.boxed();
            let mut log_graph = false;

            loop {
                let interval = Box::pin(sleep(Duration::from_secs(5)));
                match futures::future::select(interval, inner).await {
                    Either::Left((_, right)) => {
                        inner = right;
                        let elapsed = start.elapsed();
                        let active_workers = queue_clone.active_workers();
                        warn!(
                            "Slow async task detected - query: {:?}, processor: {:?} ({}), elapsed: {:?}, active workers: {:?}",
                            query_id, processor_id, processor_name, elapsed, active_workers
                        );
                        if elapsed >= Duration::from_secs(200) && active_workers == 0 && !log_graph
                        {
                            log_graph = true;
                            error!(
                                target: TARGET_DUMP_GRAPH,
                                "Slow async task running graph dump - query: {:?}, processor: {:?} ({}), elapsed: {:?}, active workers: {:?}, {}",
                                query_id,
                                processor_id,
                                processor_name,
                                elapsed,
                                active_workers,
                                graph_clone.format_graph_nodes(false)
                            );
                        }
                    }
                    Either::Right((res, _)) => {
                        return res;
                    }
                }
            }
        };

        let instant = Instant::now();
        ProcessorAsyncTask {
            worker_id,
            processor_id,
            queue,
            workers_condvar,
            last_nanos: instant.elapsed().as_nanos() as usize,
            instant,
            graph,
            #[cfg(debug_assertions)]
            processor_name: poll_processor_name,
            #[cfg(debug_assertions)]
            slow_polls: 0,
            inner: inner.boxed(),
        }
    }
}

impl Future for ProcessorAsyncTask {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.queue.is_finished() {
            return Poll::Ready(());
        }

        let last_nanos = this.last_nanos;
        let last_instant = this.instant;
        let inner = this.inner.as_mut();
        #[cfg(debug_assertions)]
        let processor_name = &this.processor_name;
        #[cfg(debug_assertions)]
        let slow_polls = &mut this.slow_polls;

        let before_poll_nanos = elapsed_nanos(last_instant);
        let wait_nanos = before_poll_nanos - last_nanos;
        Profile::record_usize_profile(ProfileStatisticsName::WaitTime, wait_nanos);

        let poll_res = catch_unwind(move || {
            #[cfg(debug_assertions)]
            {
                GlobalIORuntime::guard_poll_cpu(processor_name, slow_polls, || inner.poll(cx))
            }
            #[cfg(not(debug_assertions))]
            {
                inner.poll(cx)
            }
        });

        let after_poll_nanos = elapsed_nanos(last_instant);
        Profile::record_usize_profile(
            ProfileStatisticsName::CpuTime,
            after_poll_nanos - before_poll_nanos,
        );

        match poll_res {
            Ok(Poll::Pending) => {
                this.last_nanos = after_poll_nanos;
                Poll::Pending
            }
            Ok(Poll::Ready(res)) => {
                this.queue.completed_async_task(
                    this.workers_condvar.clone(),
                    CompletedAsyncTask::create(
                        this.processor_id,
                        this.worker_id,
                        res,
                        this.graph.clone(),
                    ),
                );
                Poll::Ready(())
            }
            Err(cause) => {
                this.queue.completed_async_task(
                    this.workers_condvar.clone(),
                    CompletedAsyncTask::create(
                        this.processor_id,
                        this.worker_id,
                        Err(cause),
                        this.graph.clone(),
                    ),
                );

                Poll::Ready(())
            }
        }
    }
}

fn elapsed_nanos(instant: Instant) -> usize {
    let nanos = (Instant::now() - instant).as_nanos();
    unsafe {
        assume(nanos < 18446744073709551615_u128);
    }
    nanos as usize
}
