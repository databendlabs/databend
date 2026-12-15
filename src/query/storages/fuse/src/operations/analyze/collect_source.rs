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
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_storages_common_cache::SegmentStatistics;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::Statistics;
use parking_lot::Mutex;

use crate::FuseLazyPartInfo;
use crate::operations::analyze::AnalyzeAccumulator;
use crate::operations::analyze::FetchedSegment;
use crate::operations::analyze::PreparedStatsWrite;
use crate::operations::analyze::RawScannedBlock;
use crate::operations::analyze::SegmentAnalyzer;
use crate::operations::analyze::SegmentScanPlan;

/// Shared progress reporting for all collect sources/workers of one ANALYZE run.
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

struct SegmentScanJob {
    location: Location,
    summary: Statistics,
    block_metas: Vec<Arc<BlockMeta>>,
    rescan_top_n: Option<usize>,
    state: Mutex<(SegmentStatistics, bool)>,
    remaining: AtomicUsize,
}

struct AnalyzeBlockTask {
    job: Arc<SegmentScanJob>,
    block_idx: usize,
}

impl Debug for AnalyzeBlockTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnalyzeBlockTask")
            .field("block_idx", &self.block_idx)
            .finish()
    }
}

local_block_meta_serde!(AnalyzeBlockTask);

#[typetag::serde(name = "analyze_block_task")]
impl BlockMetaInfo for AnalyzeBlockTask {}

enum SourceStage {
    Idle,
    FetchSeg(Location),
    PlanSeg(FetchedSegment),
}

/// Stage 1 source: fetches segment metadata (`Event::Async`), plans reuse/scan (`Event::Sync`),
/// and emits per-block scan tasks through `Resize(max_threads)` so even a single large segment
/// fans out across all `QueryWorkerPool` workers with native pipeline backpressure.
pub struct AnalyzeCollectSource {
    output: Arc<OutputPort>,
    ctx: Arc<dyn TableContext>,
    analyzer: Arc<SegmentAnalyzer>,
    progress: Arc<AnalyzeSegmentProgress>,
    acc: Option<AnalyzeAccumulator>,
    pending_out: VecDeque<DataBlock>,
    stage: SourceStage,
}

impl AnalyzeCollectSource {
    pub fn try_create(
        output: Arc<OutputPort>,
        ctx: Arc<dyn TableContext>,
        analyzer: Arc<SegmentAnalyzer>,
        progress: Arc<AnalyzeSegmentProgress>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(Self {
            output,
            ctx,
            analyzer,
            progress,
            acc: Some(AnalyzeAccumulator::default()),
            pending_out: VecDeque::new(),
            stage: SourceStage::Idle,
        })))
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
        if self.output.is_finished() {
            self.pending_out.clear();
            return Ok(Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        if let Some(block) = self.pending_out.pop_front() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }
        match &self.stage {
            SourceStage::FetchSeg(_) => return Ok(Event::Async),
            SourceStage::PlanSeg(_) => return Ok(Event::Sync),
            SourceStage::Idle => {}
        }
        if self.acc.is_none() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        match self.ctx.get_partition() {
            Some(part) => {
                let part = FuseLazyPartInfo::from_part(&part)?;
                self.stage = SourceStage::FetchSeg(part.segment_location.clone());
                Ok(Event::Async)
            }
            None => {
                let acc = self.acc.take().unwrap();
                self.output
                    .push_data(Ok(DataBlock::empty_with_meta(Box::new(acc))));
                Ok(Event::NeedConsume)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        let SourceStage::PlanSeg(fetched) = std::mem::replace(&mut self.stage, SourceStage::Idle)
        else {
            return Err(ErrorCode::Internal(
                "AnalyzeCollectSource invalid sync state",
            ));
        };
        let acc = self.acc.as_mut().unwrap();
        match self.analyzer.plan_segment(fetched, acc)? {
            None => self.progress.record(self.ctx.as_ref()),
            Some(SegmentScanPlan {
                location,
                summary,
                block_metas,
                persisted,
                scan_blocks,
                rescan_top_n,
            }) => {
                let job = Arc::new(SegmentScanJob {
                    location,
                    summary,
                    block_metas,
                    rescan_top_n,
                    state: Mutex::new((persisted, false)),
                    remaining: AtomicUsize::new(scan_blocks.len()),
                });
                for block_idx in scan_blocks {
                    self.pending_out
                        .push_back(DataBlock::empty_with_meta(Box::new(AnalyzeBlockTask {
                            job: job.clone(),
                            block_idx,
                        })));
                }
            }
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let SourceStage::FetchSeg(loc) = std::mem::replace(&mut self.stage, SourceStage::Idle)
        else {
            return Err(ErrorCode::Internal(
                "AnalyzeCollectSource invalid async state",
            ));
        };
        self.stage = SourceStage::PlanSeg(self.analyzer.fetch_segment(loc).await?);
        Ok(())
    }
}

enum WorkerStage {
    Idle,
    MergeAcc(AnalyzeAccumulator),
    FetchBlock(AnalyzeBlockTask),
    SketchBlock(AnalyzeBlockTask, RawScannedBlock),
    WriteStats(PreparedStatsWrite),
}

/// Stage 2 transform: fetches raw block bytes in `Event::Async`, sketches and folds into its
/// local accumulator in `Event::Sync`, and writes persisted stats on the last block of each segment.
pub struct TransformAnalyzeBlock {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    ctx: Arc<dyn TableContext>,
    analyzer: Arc<SegmentAnalyzer>,
    progress: Arc<AnalyzeSegmentProgress>,
    acc: Option<AnalyzeAccumulator>,
    pending_write: Option<PreparedStatsWrite>,
    stage: WorkerStage,
}

impl TransformAnalyzeBlock {
    pub fn try_create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        ctx: Arc<dyn TableContext>,
        analyzer: Arc<SegmentAnalyzer>,
        progress: Arc<AnalyzeSegmentProgress>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(Self {
            input,
            output,
            ctx,
            analyzer,
            progress,
            acc: Some(AnalyzeAccumulator::default()),
            pending_write: None,
            stage: WorkerStage::Idle,
        })))
    }
}

#[async_trait::async_trait]
impl Processor for TransformAnalyzeBlock {
    fn name(&self) -> String {
        "TransformAnalyzeBlock".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            self.pending_write = None;
            return Ok(Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        match &self.stage {
            WorkerStage::FetchBlock(_) | WorkerStage::WriteStats(_) => return Ok(Event::Async),
            WorkerStage::MergeAcc(_) | WorkerStage::SketchBlock(..) => return Ok(Event::Sync),
            WorkerStage::Idle => {}
        }
        if let Some(write) = self.pending_write.take() {
            self.stage = WorkerStage::WriteStats(write);
            return Ok(Event::Async);
        }
        if self.acc.is_none() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        if self.input.has_data() {
            let mut block = self.input.pull_data().unwrap()?;
            if let Some(meta) = block.take_meta() {
                match AnalyzeBlockTask::downcast_from_err(meta) {
                    Ok(task) => {
                        self.stage = WorkerStage::FetchBlock(task);
                        return Ok(Event::Async);
                    }
                    Err(meta) => {
                        if let Some(acc) = AnalyzeAccumulator::downcast_from(meta) {
                            self.stage = WorkerStage::MergeAcc(acc);
                            return Ok(Event::Sync);
                        }
                    }
                }
            }
        }
        if self.input.is_finished() {
            let acc = self.acc.take().unwrap();
            self.output
                .push_data(Ok(DataBlock::empty_with_meta(Box::new(acc))));
            return Ok(Event::NeedConsume);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.stage, WorkerStage::Idle) {
            WorkerStage::MergeAcc(other) => {
                self.acc
                    .as_mut()
                    .unwrap()
                    .merge(other, self.analyzer.cluster_key_info())?;
            }
            WorkerStage::SketchBlock(task, raw) => {
                let acc = self.acc.as_mut().unwrap();
                let (idx, hll, top_n) =
                    self.analyzer
                        .sketch_and_fold_block(raw, task.job.rescan_top_n, acc)?;
                {
                    let mut st = task.job.state.lock();
                    if let Some(hll) = hll {
                        st.0.block_hlls[idx] = hll;
                        st.1 = true;
                    }
                    if let Some(top_n) = top_n {
                        st.0.block_top_ns[idx] = top_n;
                        st.1 = true;
                    }
                }
                if task.job.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                    let changed = {
                        let mut st = task.job.state.lock();
                        st.1.then(|| {
                            std::mem::replace(
                                &mut st.0,
                                SegmentStatistics::new(Vec::new(), Vec::new()),
                            )
                        })
                    };
                    if let Some(persisted) = changed {
                        self.pending_write =
                            Some(self.analyzer.prepare_persisted_block_stats_write(
                                &task.job.location,
                                task.job.summary.clone(),
                                task.job.block_metas.clone(),
                                persisted,
                            )?);
                    } else {
                        self.progress.record(self.ctx.as_ref());
                    }
                }
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "TransformAnalyzeBlock invalid sync state",
                ));
            }
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.stage, WorkerStage::Idle) {
            WorkerStage::FetchBlock(task) => {
                let meta = task.job.block_metas[task.block_idx].clone();
                let raw = self.analyzer.fetch_block(task.block_idx, meta).await?;
                self.stage = WorkerStage::SketchBlock(task, raw);
            }
            WorkerStage::WriteStats(prepared) => {
                self.analyzer.write_persisted_block_stats(prepared).await?;
                self.progress.record(self.ctx.as_ref());
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "TransformAnalyzeBlock invalid async state",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_pipeline::core::port::connect;
    use databend_storages_common_table_meta::meta::SegmentInfo;
    use databend_storages_common_table_meta::meta::Versioned;

    use super::*;

    #[test]
    fn test_analyze_block_task_roundtrip_and_segment_countdown() {
        let job = Arc::new(SegmentScanJob {
            location: ("1/2/_sg/0.mpk".to_owned(), SegmentInfo::VERSION),
            summary: Statistics::default(),
            block_metas: Vec::new(),
            rescan_top_n: None,
            state: Mutex::new((SegmentStatistics::new(Vec::new(), Vec::new()), false)),
            remaining: AtomicUsize::new(3),
        });
        let (up, down) = (OutputPort::create(), InputPort::create());
        unsafe { connect(&down, &up) };

        for block_idx in 0..3 {
            down.set_need_data();
            up.push_data(Ok(DataBlock::empty_with_meta(Box::new(AnalyzeBlockTask {
                job: job.clone(),
                block_idx,
            }))));
            let mut blk = down.pull_data().unwrap().unwrap();
            let task = AnalyzeBlockTask::downcast_from(blk.take_meta().unwrap()).unwrap();
            assert_eq!(task.block_idx, block_idx);
            let prev = task.job.remaining.fetch_sub(1, Ordering::AcqRel);
            assert_eq!(prev == 1, block_idx == 2);
        }
        assert_eq!(job.remaining.load(Ordering::Acquire), 0);
    }
}
