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

use databend_common_base::runtime::MemorySnapshot;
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

/// One output of one index to prepare ahead of its writer.
#[derive(Debug)]
pub struct IndexOutputPrepare {
    pub output: usize,
    pub merger: IndexMerger,
}

local_block_meta_serde!(IndexOutputPrepare);
#[typetag::serde(name = "recluster_index_output_prepare")]
impl BlockMetaInfo for IndexOutputPrepare {}

/// Collects the sources the openers opened. Once every source arrived, creates the merger of
/// every index, which cuts its partitions, then waits for the lineage and hands the partitions
/// out in id order to whichever reader can take one, the way the k-way merge sort partitioner
/// hands out its tasks. Each reader therefore sees increasing ids, which is what the scatter
/// relies on. Finishing the outputs tells the stages downstream that every partition was sent.
///
/// With the lineage it also hands out, on ports of their own, the outputs an index prepares
/// ahead: that work is long and unordered, and a partition queued behind it on the same port
/// would hold back every partition after it.
pub struct ReclusterIndexPartitioner {
    inputs: Vec<Arc<InputPort>>,
    outputs: Vec<Arc<OutputPort>>,
    prepare_outputs: Vec<Arc<OutputPort>>,
    prepares: VecDeque<IndexOutputPrepare>,
    mergers: Vec<IndexMerger>,
    next_prepare_output: usize,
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
        prepare_outputs: Vec<Arc<OutputPort>>,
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
            prepare_outputs,
            prepares: VecDeque::new(),
            mergers: Vec::new(),
            next_prepare_output: 0,
            state,
            phase: Phase::Collecting,
            opened,
            partitions: VecDeque::new(),
            next_output: 0,
        }))
    }

    /// Next of `outputs` that can take a block, round-robin from `next`.
    fn find_output(outputs: &[Arc<OutputPort>], next: &mut usize) -> Option<usize> {
        let n = outputs.len();
        for step in 0..n {
            let index = (*next + step) % n;
            let output = &outputs[index];
            if !output.is_finished() && output.can_push() {
                *next = (index + 1) % n;
                return Some(index);
            }
        }
        None
    }

    /// Hands out what the ports can take; true once everything was handed out.
    fn dispatch(&mut self) -> bool {
        while !self.prepares.is_empty() {
            let Some(index) =
                Self::find_output(&self.prepare_outputs, &mut self.next_prepare_output)
            else {
                // Nobody left to prepare them: the writers do that work themselves.
                if self
                    .prepare_outputs
                    .iter()
                    .all(|output| output.is_finished())
                {
                    self.prepares.clear();
                }
                break;
            };
            let prepare = self.prepares.pop_front().expect("checked above");
            self.prepare_outputs[index]
                .push_data(Ok(DataBlock::empty_with_meta(Box::new(prepare))));
        }
        if self.prepares.is_empty() {
            for output in &self.prepare_outputs {
                output.finish();
            }
        }
        while !self.partitions.is_empty() {
            let Some(index) = Self::find_output(&self.outputs, &mut self.next_output) else {
                // The readers are gone: nothing is left to hand the partitions to.
                if self.outputs.iter().all(|output| output.is_finished()) {
                    self.partitions.clear();
                    self.prepares.clear();
                    for output in &self.prepare_outputs {
                        output.finish();
                    }
                }
                break;
            };
            let partition = self.partitions.pop_front().expect("checked above");
            self.outputs[index].push_data(Ok(DataBlock::empty_with_meta(Box::new(partition))));
        }
        if self.partitions.is_empty() {
            for output in &self.outputs {
                output.finish();
            }
        }
        self.prepares.is_empty() && self.partitions.is_empty()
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
            self.mergers.push(merger.clone());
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
             after {:?}: prefetches={}, prefetch={:?}, prefetched_bytes={}, open={:?}, \
             memory_mib=[{}]",
            ReclusterIndexMergeStats::get(&stats.sources_opened),
            state.inputs.specs().len(),
            stats.started.elapsed(),
            ReclusterIndexMergeStats::get(&stats.prefetches),
            ReclusterIndexMergeStats::duration(&stats.prefetch_nanos),
            ReclusterIndexMergeStats::get(&stats.prefetched_bytes),
            ReclusterIndexMergeStats::duration(&stats.open_nanos),
            MemorySnapshot::current(),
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
        // Nobody reads partitions any more: the merge was given up downstream. While
        // dispatching, the partition ports also finish once the last partition is out, and the
        // outputs still to prepare keep the partitioner going.
        if self.phase != Phase::Dispatching
            && self.outputs.iter().all(|output| output.is_finished())
        {
            for input in &self.inputs {
                input.finish();
            }
            for output in &self.prepare_outputs {
                output.finish();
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
            Phase::Dispatching => match self.dispatch() {
                true => Ok(Event::Finished),
                false => Ok(Event::NeedConsume),
            },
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
        let mapping = self.state.wait_mapping().await;
        for merger in std::mem::take(&mut self.mergers) {
            if !merger.0.prepares_outputs() {
                continue;
            }
            let num_outputs = mapping.num_outputs();
            if num_outputs == 0 {
                continue;
            }
            // Emit at least `prepare_outputs.len()` tokens so all worker threads cooperate on
            // column-parallel fast-field merges even when `num_outputs < threads` (e.g. 8 large
            // outputs on a 32-core node, or 1 output in a full compaction).
            let tokens = num_outputs.max(self.prepare_outputs.len());
            for i in 0..tokens {
                self.prepares.push_back(IndexOutputPrepare {
                    output: i % num_outputs,
                    merger: merger.clone(),
                });
            }
        }
        log::info!(
            "recluster index merge waited {:?} for the lineage after its partitions were cut",
            start.elapsed()
        );
        self.phase = Phase::Dispatching;
        Ok(())
    }
}
