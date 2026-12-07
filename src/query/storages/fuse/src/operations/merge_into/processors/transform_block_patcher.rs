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
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;

use ahash::AHashMap;
use databend_common_catalog::plan::build_origin_block_row_num;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_metrics::storage::*;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_storage::MutationStatus;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;

use crate::operations::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::merge_into::mutator::BlockPatch;
use crate::operations::merge_into::mutator::MatchedAggregatorConfig;
use crate::operations::merge_into::mutator::PatchSpec;
use crate::operations::merge_into::mutator::PatchedBlock;
use crate::operations::merge_into::mutator::PreparedMatchedMutation;
use crate::operations::merge_into::mutator::split_runs;
use crate::operations::merge_into::mutator::start_prefix;
use crate::operations::mutation::SegmentIndex;
use crate::operations::read_block;

struct CurrentPatch {
    prefix: u64,
    index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
    patch: BlockPatch,
}

enum Step {
    Consume,
    Split(DataBlock),
    Apply,
    Read(u64),
    Finish,
}

/// Patches the target blocks of the matched rows of its lane, one block at a time: reads the
/// block once, applies the matched clauses to it, and writes it back. Emits a [`MutationLogs`]
/// per changed block.
///
/// The input comes from [`super::TransformMatchedGrouper`]: the rows of a target block are
/// consecutive.
pub struct TransformBlockPatcher {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    ctx: Arc<dyn TableContext>,
    config: MatchedAggregatorConfig,
    spec: PatchSpec,
    segment_locations: AHashMap<SegmentIndex, Location>,
    segments: AHashMap<SegmentIndex, SegmentInfo>,
    runs: VecDeque<(u64, DataBlock)>,
    patch: Option<CurrentPatch>,
    started_prefixes: HashSet<u64>,
    output_data: Option<DataBlock>,
    step: Step,
}

impl TransformBlockPatcher {
    pub(crate) fn into_pipe_item(
        config: MatchedAggregatorConfig,
        spec: PatchSpec,
        segment_locations: Vec<(SegmentIndex, Location)>,
    ) -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Box::new(Self {
            input: input.clone(),
            output: output.clone(),
            ctx: config.ctx.clone(),
            config,
            spec,
            segment_locations: AHashMap::from_iter(segment_locations),
            segments: AHashMap::new(),
            runs: VecDeque::new(),
            patch: None,
            started_prefixes: HashSet::new(),
            output_data: None,
            step: Step::Consume,
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
    }

    async fn read(&mut self, prefix: u64) -> Result<()> {
        start_prefix(&mut self.started_prefixes, prefix)?;
        let (segment_idx, reverse_block_idx) = split_prefix(prefix);
        let segment_idx = segment_idx as usize;
        if !self.segments.contains_key(&segment_idx) {
            let location = self.segment_locations.get(&segment_idx).ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "unexpected, segment (idx {}) not found, during applying mutation log",
                    segment_idx
                ))
            })?;
            let segment = self.config.read_segment(location).await?;
            self.segments.insert(segment_idx, segment);
        }
        let segment = &self.segments[&segment_idx];
        let block_idx = segment.blocks.len() - reverse_block_idx as usize - 1;
        let block_meta = segment.blocks[block_idx].clone();

        let context = &self.config.aggregation_ctx;
        let mut stored = read_block(
            context.write_settings.storage_format,
            &context.block_reader,
            &block_meta,
            &context.read_settings,
        )
        .await?;
        if context.stream_ctx.is_some() {
            stored.add_entry(build_origin_block_row_num(stored.num_rows()));
        }
        self.patch = Some(CurrentPatch {
            prefix,
            index: BlockMetaIndex {
                segment_idx,
                block_idx,
            },
            block_meta,
            patch: BlockPatch::new(stored),
        });
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        let CurrentPatch {
            index,
            block_meta,
            patch,
            ..
        } = self.patch.take().unwrap();
        let origin_num_rows = block_meta.row_count as usize;
        let Some(PatchedBlock {
            block,
            updated_rows,
            deleted_rows,
        }) = patch.finish(&self.spec)?
        else {
            return Ok(());
        };
        self.ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows: 0,
                update_rows: updated_rows,
                deleted_rows,
            });

        let context = &self.config.aggregation_ctx;
        let mutation = match block {
            None => {
                metrics_inc_merge_into_deleted_blocks_counter(1);
                metrics_inc_merge_into_deleted_blocks_rows_counter(origin_num_rows as u32);
                PreparedMatchedMutation::Log {
                    entry: MutationLogEntry::DeletedBlock { index },
                    logical_updated_rows: updated_rows,
                    logical_deleted_rows: deleted_rows,
                }
            }
            Some(mut block) => {
                if let Some(stream_ctx) = &context.stream_ctx {
                    let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0)?;
                    block = stream_ctx.apply(block, &stream_meta)?;
                }
                PreparedMatchedMutation::Rewrite {
                    context: context.clone(),
                    index,
                    block,
                    origin_stats: block_meta.cluster_stats.clone(),
                    origin_num_rows,
                    logical_updated_rows: updated_rows,
                    logical_deleted_rows: deleted_rows,
                }
            }
        };
        let (entry, logical_updated_rows, logical_deleted_rows) = mutation.finish().await?;
        self.output_data = Some(DataBlock::empty_with_meta(Box::new(MutationLogs {
            entries: vec![entry],
            logical_updated_rows,
            logical_deleted_rows,
        })));
        Ok(())
    }
}

#[async_trait::async_trait]
impl Processor for TransformBlockPatcher {
    fn name(&self) -> String {
        "BlockPatcher".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if let Some(data) = self.output_data.take() {
            if !self.output.can_push() {
                self.output_data = Some(data);
                return Ok(Event::NeedConsume);
            }
            self.output.push_data(Ok(data));
            return Ok(Event::NeedConsume);
        }

        if let Some((prefix, _)) = self.runs.front() {
            let (step, event) = match &self.patch {
                Some(patch) if patch.prefix == *prefix => (Step::Apply, Event::Sync),
                Some(_) => (Step::Finish, Event::Async),
                None => (Step::Read(*prefix), Event::Async),
            };
            self.step = step;
            return Ok(event);
        }
        if self.input.has_data() {
            self.step = Step::Split(self.input.pull_data().unwrap()?);
            return Ok(Event::Sync);
        }
        if self.input.is_finished() {
            if self.patch.is_some() {
                self.step = Step::Finish;
                return Ok(Event::Async);
            }
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.step, Step::Consume) {
            Step::Split(data) => self.runs.extend(split_runs(&data)),
            Step::Apply => {
                let (_, run) = self.runs.pop_front().unwrap();
                let patch = self.patch.as_mut().unwrap();
                patch.patch.apply(&self.spec, run)?;
            }
            _ => return Err(ErrorCode::Internal("block patcher has no sync work")),
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.step, Step::Consume) {
            Step::Read(prefix) => self.read(prefix).await,
            Step::Finish => self.finish().await,
            _ => Err(ErrorCode::Internal("block patcher has no async work")),
        }
    }
}
