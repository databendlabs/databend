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
use std::fmt;
use std::sync::Arc;
use std::time::Instant;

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

use super::open::IndexSourceOpened;
use super::state::ReclusterIndexMergeState;
use super::state::ReclusterIndexMergeStats;
use crate::io::block_index::BlockIndexMerger;
use crate::io::block_index::BlockIndexOpenedSource;

/// The merger of one index, as the stages hand it on with the partitions.
#[derive(Clone)]
pub struct IndexMerger(pub Arc<dyn BlockIndexMerger>);

impl fmt::Debug for IndexMerger {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IndexMerger")
            .field("partitions", &self.0.num_partitions())
            .finish()
    }
}

/// One partition of one index. Ids run through the indexes in order, so a later index's
/// partitions all follow an earlier index's.
#[derive(Debug)]
pub struct IndexPartition {
    pub id: u32,
    pub index: u16,
    pub partition: u32,
    /// Partitions over every index.
    pub total: u32,
    pub merger: IndexMerger,
}

local_block_meta_serde!(IndexPartition);
#[typetag::serde(name = "recluster_index_partition")]
impl BlockMetaInfo for IndexPartition {}

/// Collects the sources the openers opened. Once every source arrived, creates the merger of
/// every index, which cuts its partitions, then waits for the lineage and hands the partitions
/// out in id order to whichever reader can take one, the way the k-way merge sort partitioner
/// hands out its tasks. Each reader therefore sees increasing ids, which is what the scatter
/// relies on. Finishing the outputs tells the stages downstream that every partition was sent.
pub struct ReclusterIndexPartitioner {
    inputs: Vec<Arc<InputPort>>,
    outputs: Vec<Arc<OutputPort>>,
    state: Arc<ReclusterIndexMergeState>,
    phase: Phase,
    /// `opened[index][source]`.
    opened: Vec<Vec<Option<BlockIndexOpenedSource>>>,
    partitions: VecDeque<IndexPartition>,
    next_output: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Sources still arrive.
    Collecting,
    /// Every source arrived; mergers not yet created.
    Planning,
    /// Partitions known; the lineage not yet seen.
    WaitingLineage,
    /// Handing out partitions.
    Dispatching,
}

impl ReclusterIndexPartitioner {
    pub fn create(
        inputs: Vec<Arc<InputPort>>,
        outputs: Vec<Arc<OutputPort>>,
        state: Arc<ReclusterIndexMergeState>,
    ) -> ProcessorPtr {
        let sources = state.inputs.source_rows().len();
        let mut opened = Vec::with_capacity(state.inputs.specs().len());
        for _ in 0..state.inputs.specs().len() {
            let mut slots = Vec::with_capacity(sources);
            slots.resize_with(sources, || None);
            opened.push(slots);
        }
        ProcessorPtr::create(Box::new(Self {
            inputs,
            outputs,
            state,
            phase: Phase::Collecting,
            opened,
            partitions: VecDeque::new(),
            next_output: 0,
        }))
    }

    /// Next output that can take a block, round-robin.
    fn find_output(&mut self) -> Option<usize> {
        let n = self.outputs.len();
        for step in 0..n {
            let index = (self.next_output + step) % n;
            let output = &self.outputs[index];
            if !output.is_finished() && output.can_push() {
                self.next_output = (index + 1) % n;
                return Some(index);
            }
        }
        None
    }

    /// Takes the sources the openers pushed; true once every opener finished.
    fn collect(&mut self) -> Result<bool> {
        let mut finished = true;
        for input in &self.inputs {
            if input.has_data() {
                let mut block = input.pull_data().unwrap()?;
                let opened = block
                    .take_meta()
                    .and_then(IndexSourceOpened::downcast_from)
                    .ok_or_else(|| ErrorCode::Internal("unexpected recluster index source"))?;
                let slot = self
                    .opened
                    .get_mut(opened.index)
                    .and_then(|sources| sources.get_mut(opened.source))
                    .ok_or_else(|| ErrorCode::Internal("unknown recluster index source"))?;
                if slot.replace(opened.opened).is_some() {
                    return Err(ErrorCode::Internal("recluster index source opened twice"));
                }
            }
            if !input.is_finished() {
                input.set_need_data();
                finished = false;
            }
        }
        Ok(finished)
    }

    /// Creates the merger of every index over its opened sources and lists the partitions.
    fn plan(&mut self) -> Result<()> {
        let state = self.state.clone();
        let mut mergers = Vec::with_capacity(self.opened.len());
        let mut total = 0u32;
        for (index, opened) in std::mem::take(&mut self.opened).into_iter().enumerate() {
            state.context.abort_checker.try_check_aborting()?;
            let mut sources = Vec::with_capacity(opened.len());
            for source in opened {
                sources.push(source.ok_or_else(|| {
                    ErrorCode::Internal("recluster index source was never opened")
                })?);
            }
            let merger = state.inputs.specs()[index].new_merger(sources, &state.context)?;
            let partitions = u32::try_from(merger.num_partitions())
                .ok()
                .and_then(|partitions| total.checked_add(partitions).map(|_| partitions))
                .ok_or_else(|| ErrorCode::Internal("recluster index has too many partitions"))?;
            mergers.push((IndexMerger(merger), total, partitions));
            total += partitions;
        }
        for (index, (merger, first, partitions)) in mergers.into_iter().enumerate() {
            for partition in 0..partitions {
                self.partitions.push_back(IndexPartition {
                    id: first + partition,
                    index: index as u16,
                    partition,
                    total,
                    merger: merger.clone(),
                });
            }
        }
        let stats = &state.stats;
        let _ = stats.partitions_total.set(total);
        stats.mark(&stats.planned_nanos);
        log::info!(
            "recluster index merge opened {} sources of {} indexes and cut {total} partitions \
             after {:?}: prefetches={}, prefetch={:?}, prefetched_bytes={}, open={:?}",
            ReclusterIndexMergeStats::get(&stats.sources_opened),
            state.inputs.specs().len(),
            stats.started.elapsed(),
            ReclusterIndexMergeStats::get(&stats.prefetches),
            ReclusterIndexMergeStats::duration(&stats.prefetch_nanos),
            ReclusterIndexMergeStats::get(&stats.prefetched_bytes),
            ReclusterIndexMergeStats::duration(&stats.open_nanos),
        );
        self.phase = Phase::WaitingLineage;
        Ok(())
    }
}

#[async_trait::async_trait]
impl Processor for ReclusterIndexPartitioner {
    fn name(&self) -> String {
        "ReclusterIndexPartitioner".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        let mut all_finished = true;
        for output in &self.outputs {
            if !output.is_finished() {
                all_finished = false;
            }
        }
        if all_finished {
            for input in &self.inputs {
                input.finish();
            }
            return Ok(Event::Finished);
        }
        match self.phase {
            Phase::Collecting => {
                if !self.collect()? {
                    return Ok(Event::NeedData);
                }
                self.phase = Phase::Planning;
                Ok(Event::Sync)
            }
            Phase::Planning => Ok(Event::Sync),
            Phase::WaitingLineage => Ok(Event::Async),
            Phase::Dispatching => {
                if self.partitions.is_empty() {
                    for output in &self.outputs {
                        output.finish();
                    }
                    return Ok(Event::Finished);
                }
                let Some(index) = self.find_output() else {
                    return Ok(Event::NeedConsume);
                };
                let partition = self.partitions.pop_front().expect("checked above");
                let block = DataBlock::empty_with_meta(Box::new(partition));
                self.outputs[index].push_data(Ok(block));
                Ok(Event::NeedConsume)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        if self.phase == Phase::Planning {
            self.plan()?;
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let start = Instant::now();
        self.state.wait_mapping().await;
        log::info!(
            "recluster index merge waited {:?} for the lineage after its partitions were cut",
            start.elapsed()
        );
        self.phase = Phase::Dispatching;
        Ok(())
    }
}
