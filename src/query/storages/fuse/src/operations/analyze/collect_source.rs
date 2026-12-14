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

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::runtime::spawn;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_storages_common_cache::SegmentStatistics;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::Statistics;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::FuseLazyPartInfo;
use crate::operations::analyze::AnalyzeAccumulator;
use crate::operations::analyze::FetchedSegment;
use crate::operations::analyze::PreparedStatsWrite;
use crate::operations::analyze::RawScannedBlock;
use crate::operations::analyze::SegmentAnalyzer;
use crate::operations::analyze::SegmentScanPlan;

/// Shared progress reporting for all collect sources of one ANALYZE run.
pub struct AnalyzeSegmentProgress {
    processed: AtomicUsize,
    total: usize,
    stride: usize,
    started_at: Instant,
}

impl AnalyzeSegmentProgress {
    pub fn new(total: usize, max_threads: usize) -> Arc<Self> {
        Arc::new(Self {
            processed: AtomicUsize::new(0),
            total,
            stride: std::cmp::max(max_threads * 4, 1),
            started_at: Instant::now(),
        })
    }

    fn record(&self, ctx: &dyn TableContext) {
        let processed = self.processed.fetch_add(1, Ordering::Relaxed) + 1;
        if processed == self.total || processed.is_multiple_of(self.stride) {
            ctx.set_status_info(&format!(
                "analyze: read segment files:{}/{}, cost:{:?}",
                processed,
                self.total,
                self.started_at.elapsed()
            ));
        }
    }
}

struct SharedSegmentState {
    persisted: SegmentStatistics,
    changed: bool,
}

struct SharedSegmentJob {
    location: Location,
    summary: Statistics,
    block_metas: Vec<Arc<BlockMeta>>,
    rescan_top_n: Option<usize>,
    state: Mutex<SharedSegmentState>,
    remaining: AtomicUsize,
}

struct SharedBlockTask {
    job: Arc<SharedSegmentJob>,
    block_idx: usize,
}

struct AnalyzeHubInner {
    block_tasks: VecDeque<SharedBlockTask>,
    partitions_exhausted: bool,
    in_flight_work: usize,
    aborted: bool,
}

/// Coordinates multi-block segment fan-out across all parallel [`AnalyzeCollectSource`]
/// processors so even a single large segment uses all `max_threads` `QueryWorkerPool` workers
/// for CPU decoding/sketching while bounding resident raw blocks.
pub struct AnalyzeWorkHub {
    inner: Mutex<AnalyzeHubInner>,
    notify: Notify,
}

struct WorkGuard {
    hub: Arc<AnalyzeWorkHub>,
}

impl Drop for WorkGuard {
    fn drop(&mut self) {
        let should_notify = {
            let mut inner = self.hub.inner.lock();
            inner.in_flight_work = inner.in_flight_work.saturating_sub(1);
            inner.in_flight_work == 0 && inner.partitions_exhausted && inner.block_tasks.is_empty()
        };
        if should_notify {
            self.hub.notify.notify_waiters();
        }
    }
}

enum HubPoll {
    Segment(PartInfoPtr, WorkGuard),
    Block(SharedBlockTask, WorkGuard),
    Wait,
    Done,
}

impl AnalyzeWorkHub {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(AnalyzeHubInner {
                block_tasks: VecDeque::new(),
                partitions_exhausted: false,
                in_flight_work: 0,
                aborted: false,
            }),
            notify: Notify::new(),
        })
    }

    fn abort(&self) {
        let mut inner = self.inner.lock();
        inner.aborted = true;
        inner.block_tasks.clear();
        drop(inner);
        self.notify.notify_waiters();
    }

    fn push_block_tasks(&self, tasks: impl IntoIterator<Item = SharedBlockTask>) {
        let mut inner = self.inner.lock();
        if inner.aborted {
            return;
        }
        inner.block_tasks.extend(tasks);
        drop(inner);
        self.notify.notify_waiters();
    }

    fn try_pop_block_task(self: &Arc<Self>) -> Option<(SharedBlockTask, WorkGuard)> {
        let mut inner = self.inner.lock();
        if inner.aborted {
            return None;
        }
        let task = inner.block_tasks.pop_front()?;
        inner.in_flight_work += 1;
        Some((task, WorkGuard { hub: self.clone() }))
    }

    fn poll_work(self: &Arc<Self>, ctx: &dyn TableContext) -> HubPoll {
        loop {
            let need_partition = {
                let mut inner = self.inner.lock();
                if inner.aborted {
                    return HubPoll::Done;
                }
                if let Some(task) = inner.block_tasks.pop_front() {
                    inner.in_flight_work += 1;
                    return HubPoll::Block(task, WorkGuard { hub: self.clone() });
                }
                if !inner.partitions_exhausted {
                    // Reserve in_flight_work BEFORE releasing lock to pull a partition so
                    // sibling workers cannot observe `partitions_exhausted && in_flight_work == 0`
                    // while we hold the last partition.
                    inner.in_flight_work += 1;
                    true
                } else if inner.in_flight_work == 0 {
                    return HubPoll::Done;
                } else {
                    return HubPoll::Wait;
                }
            };
            if need_partition {
                let guard = WorkGuard { hub: self.clone() };
                if let Some(part) = ctx.get_partition() {
                    return HubPoll::Segment(part, guard);
                }
                self.inner.lock().partitions_exhausted = true;
                drop(guard);
            }
        }
    }

    fn has_immediate_action(&self) -> bool {
        let inner = self.inner.lock();
        inner.aborted
            || !inner.block_tasks.is_empty()
            || !inner.partitions_exhausted
            || inner.in_flight_work == 0
    }
}

struct PrefetchBlock {
    handle: JoinHandle<Result<(SharedBlockTask, RawScannedBlock, WorkGuard)>>,
}

impl Drop for PrefetchBlock {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

enum CollectStage {
    Idle,
    WaitHub,
    FetchSegment(Location, WorkGuard),
    PlanSegment(FetchedSegment, WorkGuard),
    FetchBlock(SharedBlockTask, WorkGuard),
    AwaitPrefetch,
    SketchBlock(SharedBlockTask, RawScannedBlock, WorkGuard),
    WriteStats(PreparedStatsWrite, WorkGuard),
    Done,
}

/// Drives a [`SegmentAnalyzer`] over the partitions assigned to this source and ships the
/// accumulated statistics to the sink once, separating storage IO (`Event::Async` on
/// `GlobalIORuntime`) from CPU decode/sketching (`Event::Sync` on `QueryWorkerPool`).
pub struct AnalyzeCollectSource {
    output: Arc<OutputPort>,
    ctx: Arc<dyn TableContext>,
    analyzer: Arc<SegmentAnalyzer>,
    progress: Arc<AnalyzeSegmentProgress>,
    hub: Arc<AnalyzeWorkHub>,
    acc: Option<AnalyzeAccumulator>,
    stage: CollectStage,
    prefetch: Option<PrefetchBlock>,
}

impl Drop for AnalyzeCollectSource {
    fn drop(&mut self) {
        self.prefetch = None;
        if !matches!(self.stage, CollectStage::Done) && self.acc.is_some() {
            self.hub.abort();
        }
    }
}

impl AnalyzeCollectSource {
    pub fn try_create(
        output: Arc<OutputPort>,
        ctx: Arc<dyn TableContext>,
        analyzer: Arc<SegmentAnalyzer>,
        progress: Arc<AnalyzeSegmentProgress>,
        hub: Arc<AnalyzeWorkHub>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(Self {
            output,
            ctx,
            analyzer,
            progress,
            hub,
            acc: Some(AnalyzeAccumulator::default()),
            stage: CollectStage::Idle,
            prefetch: None,
        })))
    }

    fn maybe_spawn_prefetch(&mut self) {
        if self.prefetch.is_some() {
            return;
        }
        let Some((next_task, next_guard)) = self.hub.try_pop_block_task() else {
            return;
        };
        let analyzer = self.analyzer.clone();
        let block_idx = next_task.block_idx;
        let block_meta = next_task.job.block_metas[block_idx].clone();
        let handle = spawn(async move {
            let raw = analyzer.fetch_block(block_idx, block_meta).await?;
            Ok((next_task, raw, next_guard))
        });
        self.prefetch = Some(PrefetchBlock { handle });
    }

    fn next_idle_stage(&mut self) -> Result<()> {
        if self.prefetch.is_some() {
            self.stage = CollectStage::AwaitPrefetch;
            return Ok(());
        }
        match self.hub.poll_work(self.ctx.as_ref()) {
            HubPoll::Segment(part, guard) => {
                let part = FuseLazyPartInfo::from_part(&part)?;
                self.stage = CollectStage::FetchSegment(part.segment_location.clone(), guard);
            }
            HubPoll::Block(task, guard) => {
                self.stage = CollectStage::FetchBlock(task, guard);
            }
            HubPoll::Wait => {
                self.stage = CollectStage::WaitHub;
            }
            HubPoll::Done => {
                self.stage = CollectStage::Done;
            }
        }
        Ok(())
    }

    fn fail(&mut self) {
        self.prefetch = None;
        self.stage = CollectStage::Done;
        self.hub.abort();
    }
}

#[async_trait::async_trait]
impl Processor for AnalyzeCollectSource {
    fn name(&self) -> String {
        "AnalyzeCollectSource".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.acc.is_none() {
            self.output.finish();
            return Ok(Event::Finished);
        }

        if self.output.is_finished() {
            self.fail();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if matches!(self.stage, CollectStage::Idle) {
            if let Err(e) = self.next_idle_stage() {
                self.fail();
                return Err(e);
            }
        }

        match &self.stage {
            CollectStage::WaitHub
            | CollectStage::FetchSegment(..)
            | CollectStage::FetchBlock(..)
            | CollectStage::AwaitPrefetch
            | CollectStage::WriteStats(..) => Ok(Event::Async),
            CollectStage::PlanSegment(..) | CollectStage::SketchBlock(..) => Ok(Event::Sync),
            CollectStage::Done => {
                let acc = self.acc.take().unwrap();
                self.output
                    .push_data(Ok(DataBlock::empty_with_meta(Box::new(acc))));
                Ok(Event::NeedConsume)
            }
            CollectStage::Idle => unreachable!(),
        }
    }

    fn process(&mut self) -> Result<()> {
        let res = (|| -> Result<()> {
            match std::mem::replace(&mut self.stage, CollectStage::Idle) {
                CollectStage::PlanSegment(fetched, guard) => {
                    let acc = self.acc.as_mut().unwrap();
                    match self.analyzer.plan_segment(fetched, acc)? {
                        None => {
                            self.progress.record(self.ctx.as_ref());
                            drop(guard);
                        }
                        Some(SegmentScanPlan {
                            location,
                            summary,
                            block_metas,
                            persisted,
                            scan_blocks,
                            rescan_top_n,
                        }) => {
                            let total = scan_blocks.len();
                            let job = Arc::new(SharedSegmentJob {
                                location,
                                summary,
                                block_metas,
                                rescan_top_n,
                                state: Mutex::new(SharedSegmentState {
                                    persisted,
                                    changed: false,
                                }),
                                remaining: AtomicUsize::new(total),
                            });
                            let mut iter = scan_blocks.into_iter();
                            let first_idx = iter.next().expect("scan_blocks is non-empty");
                            if total > 1 {
                                let job_ref = job.clone();
                                self.hub.push_block_tasks(iter.map(move |block_idx| {
                                    SharedBlockTask {
                                        job: job_ref.clone(),
                                        block_idx,
                                    }
                                }));
                            }
                            self.stage = CollectStage::FetchBlock(
                                SharedBlockTask {
                                    job,
                                    block_idx: first_idx,
                                },
                                guard,
                            );
                        }
                    }
                }
                CollectStage::SketchBlock(task, raw_block, guard) => {
                    let acc = self.acc.as_mut().unwrap();
                    let (block_idx, persisted_hll, persisted_top_n) = self
                        .analyzer
                        .sketch_and_fold_block(raw_block, task.job.rescan_top_n, acc)?;
                    {
                        let mut st = task.job.state.lock();
                        if let Some(hll) = persisted_hll {
                            st.persisted.block_hlls[block_idx] = hll;
                            st.changed = true;
                        }
                        if let Some(top_n) = persisted_top_n {
                            st.persisted.block_top_ns[block_idx] = top_n;
                            st.changed = true;
                        }
                    }
                    if task.job.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                        let maybe_persisted = {
                            let mut st = task.job.state.lock();
                            st.changed.then(|| {
                                std::mem::replace(
                                    &mut st.persisted,
                                    SegmentStatistics::new(Vec::new(), Vec::new()),
                                )
                            })
                        };
                        if let Some(persisted) = maybe_persisted {
                            let prepared = self.analyzer.prepare_persisted_block_stats_write(
                                &task.job.location,
                                task.job.summary.clone(),
                                task.job.block_metas.clone(),
                                persisted,
                            )?;
                            self.stage = CollectStage::WriteStats(prepared, guard);
                        } else {
                            self.progress.record(self.ctx.as_ref());
                            drop(guard);
                        }
                    } else {
                        drop(guard);
                    }
                }
                other => {
                    self.stage = other;
                    return Err(ErrorCode::Internal(
                        "AnalyzeCollectSource invalid sync state",
                    ));
                }
            }
            Ok(())
        })();
        if res.is_err() {
            self.fail();
        }
        res
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let res = async {
            match std::mem::replace(&mut self.stage, CollectStage::Idle) {
                CollectStage::WaitHub => {
                    let fut = self.hub.notify.notified();
                    tokio::pin!(fut);
                    fut.as_mut().enable();
                    if !self.hub.has_immediate_action() {
                        fut.await;
                    }
                }
                CollectStage::FetchSegment(location, guard) => {
                    let fetched = self.analyzer.fetch_segment(location).await?;
                    self.stage = CollectStage::PlanSegment(fetched, guard);
                }
                CollectStage::FetchBlock(task, guard) => {
                    self.maybe_spawn_prefetch();
                    let block_meta = task.job.block_metas[task.block_idx].clone();
                    let raw = self
                        .analyzer
                        .fetch_block(task.block_idx, block_meta)
                        .await?;
                    self.stage = CollectStage::SketchBlock(task, raw, guard);
                }
                CollectStage::AwaitPrefetch => {
                    let mut prefetch = self
                        .prefetch
                        .take()
                        .expect("AwaitPrefetch requires an active prefetch handle");
                    self.maybe_spawn_prefetch();
                    let (task, raw, guard) = (&mut prefetch.handle).await.map_err(|e| {
                        ErrorCode::StorageOther(format!(
                            "[ANALYZE-TABLE] Prefetch block task failed: {e}"
                        ))
                    })??;
                    self.stage = CollectStage::SketchBlock(task, raw, guard);
                }
                CollectStage::WriteStats(prepared, guard) => {
                    self.analyzer.write_persisted_block_stats(prepared).await?;
                    self.progress.record(self.ctx.as_ref());
                    drop(guard);
                }
                other => {
                    self.stage = other;
                    return Err(ErrorCode::Internal(
                        "AnalyzeCollectSource invalid async state",
                    ));
                }
            }
            Ok(())
        }
        .await;
        if res.is_err() {
            self.fail();
        }
        res
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use databend_storages_common_table_meta::meta::SegmentInfo;
    use databend_storages_common_table_meta::meta::Versioned;

    use super::*;

    fn dummy_job(blocks: usize) -> Arc<SharedSegmentJob> {
        Arc::new(SharedSegmentJob {
            location: ("1/2/_sg/0.mpk".to_owned(), SegmentInfo::VERSION),
            summary: Statistics::default(),
            block_metas: Vec::new(),
            rescan_top_n: None,
            state: Mutex::new(SharedSegmentState {
                persisted: SegmentStatistics::new(Vec::new(), Vec::new()),
                changed: false,
            }),
            remaining: AtomicUsize::new(blocks),
        })
    }

    #[tokio::test]
    async fn test_analyze_work_hub_fanout_and_abort_wakeup() {
        let hub = AnalyzeWorkHub::new();

        // Mark partitions exhausted while worker 0 holds in_flight_work for a 4-block segment.
        {
            let mut inner = hub.inner.lock();
            inner.partitions_exhausted = true;
            inner.in_flight_work = 1;
        }
        let seg_guard = WorkGuard { hub: hub.clone() };
        assert!(!hub.has_immediate_action());

        // Sibling waiter wakes as soon as multi-block tasks are pushed.
        let waiter_hub = hub.clone();
        let waiter = spawn(async move {
            let fut = waiter_hub.notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if !waiter_hub.has_immediate_action() {
                fut.await;
            }
            waiter_hub.try_pop_block_task().map(|(t, _g)| t.block_idx)
        });
        tokio::task::yield_now().await;

        let job = dummy_job(4);
        hub.push_block_tasks((0..4).map(|idx| SharedBlockTask {
            job: job.clone(),
            block_idx: idx,
        }));
        let popped = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter should wake on pushed block tasks")
            .unwrap();
        assert_eq!(popped, Some(0));

        // Dropping the last WorkGuard after draining remaining tasks notifies termination.
        let mut drained = Vec::new();
        while let Some((task, _g)) = hub.try_pop_block_task() {
            drained.push(task.block_idx);
        }
        assert_eq!(drained, vec![1, 2, 3]);
        assert!(!hub.has_immediate_action());
        drop(seg_guard);
        assert!(hub.has_immediate_action());

        // Abort wakes waiters and clears queued tasks immediately.
        let hub2 = AnalyzeWorkHub::new();
        {
            let mut inner = hub2.inner.lock();
            inner.partitions_exhausted = true;
            inner.in_flight_work = 1;
        }
        let _held = WorkGuard { hub: hub2.clone() };
        hub2.push_block_tasks([SharedBlockTask {
            job: dummy_job(1),
            block_idx: 0,
        }]);
        hub2.abort();
        assert!(hub2.has_immediate_action());
        assert!(hub2.try_pop_block_task().is_none());
    }
}
