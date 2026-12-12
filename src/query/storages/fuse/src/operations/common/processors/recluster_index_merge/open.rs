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
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use opendal::Buffer;

use super::state::ReclusterIndexMergeState;
use super::state::ReclusterIndexMergeStats;
use crate::io::block_index::BlockIndexOpenedSource;

/// One opened source of one index, on its way to the partitioner.
#[derive(Debug)]
pub struct IndexSourceOpened {
    pub index: usize,
    pub source: usize,
    pub opened: BlockIndexOpenedSource,
}

local_block_meta_serde!(IndexSourceOpened);
#[typetag::serde(name = "recluster_index_source_opened")]
impl BlockMetaInfo for IndexSourceOpened {}

/// What an opener holds between two steps.
enum Step {
    /// Nothing taken.
    Idle,
    /// A source taken and its first bytes fetched.
    Fetched(usize, usize, Option<Buffer>),
    /// A source parsed that wants more bytes fetched before the merge reads it.
    Warming(
        usize,
        usize,
        BlockIndexOpenedSource,
        Vec<(String, Range<u64>)>,
    ),
    Warmed(usize, usize, BlockIndexOpenedSource, Vec<Buffer>),
    /// A source opened, on its way to the partitioner.
    Opened(DataBlock),
    /// Every source was taken.
    Finished,
}

/// Start of the index branch. Every opener takes the next source of the task and opens it:
/// the bytes its index kind reads are fetched without holding an executor thread, and parsed
/// on one. The sources of a task open independently, so the openers run side by side from the
/// moment the pipeline starts, while the data branch still reads.
pub struct ReclusterIndexSourceOpen {
    output: Arc<OutputPort>,
    state: Arc<ReclusterIndexMergeState>,
    step: Step,
}

impl ReclusterIndexSourceOpen {
    pub fn create(output: Arc<OutputPort>, state: Arc<ReclusterIndexMergeState>) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(Self {
            output,
            state,
            step: Step::Idle,
        }))
    }

    async fn fetch(&self, location: &str, range: Range<u64>) -> Result<Buffer> {
        let stats = &self.state.stats;
        let start = Instant::now();
        let buffer = self
            .state
            .context
            .operator
            .read_with(location)
            .range(range)
            .await?;
        ReclusterIndexMergeStats::add_elapsed(&stats.prefetch_nanos, start);
        ReclusterIndexMergeStats::add(&stats.prefetches, 1);
        ReclusterIndexMergeStats::add(&stats.prefetched_bytes, buffer.len() as u64);
        Ok(buffer)
    }

    fn opened(
        &self,
        index: usize,
        source: usize,
        opening: BlockIndexOpenedSource,
        warmup: Vec<Buffer>,
    ) -> Result<Step> {
        let state = &self.state;
        let spec = &state.inputs.specs()[index];
        let opened = spec.finish_merge_source(opening, warmup, &state.context)?;
        ReclusterIndexMergeStats::add(&state.stats.sources_opened, 1);
        Ok(Step::Opened(DataBlock::empty_with_meta(Box::new(
            IndexSourceOpened {
                index,
                source,
                opened,
            },
        ))))
    }
}

#[async_trait::async_trait]
impl Processor for ReclusterIndexSourceOpen {
    fn name(&self) -> String {
        "ReclusterIndexSourceOpen".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            return Ok(Event::Finished);
        }
        if matches!(self.step, Step::Opened(_)) {
            if !self.output.can_push() {
                return Ok(Event::NeedConsume);
            }
            if let Step::Opened(block) = std::mem::replace(&mut self.step, Step::Idle) {
                self.output.push_data(Ok(block));
            }
        }
        match self.step {
            Step::Fetched(..) | Step::Warmed(..) => Ok(Event::Sync),
            Step::Warming(..) => Ok(Event::Async),
            Step::Finished => {
                self.output.finish();
                Ok(Event::Finished)
            }
            // Take the next source only when the partitioner took the last one.
            Step::Idle if self.output.can_push() => Ok(Event::Async),
            Step::Idle | Step::Opened(_) => Ok(Event::NeedConsume),
        }
    }

    fn process(&mut self) -> Result<()> {
        let start = Instant::now();
        let state = self.state.clone();
        self.step = match std::mem::replace(&mut self.step, Step::Idle) {
            Step::Fetched(index, source, prefetched) => {
                let spec = &state.inputs.specs()[index];
                let input = state.inputs.merge_source(source);
                let opening = spec.open_merge_source(&input, prefetched, &state.context)?;
                let warmup = spec.merge_source_warmup(&opening)?;
                match warmup.is_empty() {
                    true => self.opened(index, source, opening, vec![])?,
                    false => Step::Warming(index, source, opening, warmup),
                }
            }
            Step::Warmed(index, source, opening, warmup) => {
                self.opened(index, source, opening, warmup)?
            }
            step => step,
        };
        ReclusterIndexMergeStats::add_elapsed(&state.stats.open_nanos, start);
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        self.state.context.abort_checker.try_check_aborting()?;
        self.step = match std::mem::replace(&mut self.step, Step::Idle) {
            Step::Idle => match self.state.next_source() {
                None => Step::Finished,
                Some((index, source)) => {
                    let inputs = &self.state.inputs;
                    let prefetch =
                        inputs.specs()[index].merge_source_prefetch(&inputs.merge_source(source));
                    let prefetched = match prefetch {
                        Some((location, range)) if !range.is_empty() => {
                            Some(self.fetch(&location, range).await?)
                        }
                        _ => None,
                    };
                    Step::Fetched(index, source, prefetched)
                }
            },
            Step::Warming(index, source, opening, ranges) => {
                let mut fetches = Vec::with_capacity(ranges.len());
                for (location, range) in &ranges {
                    fetches.push(self.fetch(location, range.clone()));
                }
                let warmup = futures::future::try_join_all(fetches).await?;
                Step::Warmed(index, source, opening, warmup)
            }
            step => step,
        };
        Ok(())
    }
}
