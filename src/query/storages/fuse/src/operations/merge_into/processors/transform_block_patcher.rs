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

use crate::io::BlockReadResult;
use crate::io::BlockSerialization;
use crate::operations::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::merge_into::mutator::BlockPatch;
use crate::operations::merge_into::mutator::MatchedAggregatorConfig;
use crate::operations::merge_into::mutator::PatchSpec;
use crate::operations::merge_into::mutator::PatchedBlock;
use crate::operations::merge_into::mutator::serialize_resorted_block;
use crate::operations::merge_into::mutator::serialize_rewritten_block;
use crate::operations::merge_into::mutator::split_runs;
use crate::operations::merge_into::mutator::start_prefix;
use crate::operations::merge_into::mutator::write_rewritten_block;
use crate::operations::mutation::SegmentIndex;

struct CurrentPatch {
    prefix: u64,
    index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
    patch: BlockPatch,
}

/// The bytes of a target block, read and not decoded yet.
struct ReadBlock {
    prefix: u64,
    index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
    data: BlockReadResult,
}

/// A patched block, encoded and not written yet.
struct EncodedBlock {
    index: BlockMetaIndex,
    serialized: BlockSerialization,
    origin_num_rows: usize,
    logical_updated_rows: u64,
    logical_deleted_rows: u64,
}

/// The IO steps run on the async runtime, which also drives the object storage requests of
/// the query; the CPU steps (decode, patch, encode) run on the pipeline threads.
enum Step {
    Consume,
    Split(DataBlock),
    /// Read the bytes of the target block of a prefix.
    ReadIo(u64),
    Decode,
    Apply,
    /// Finish the current patch and encode the block.
    Encode,
    WriteIo,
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
    read: Option<ReadBlock>,
    patch: Option<CurrentPatch>,
    encoded: Option<EncodedBlock>,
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
            read: None,
            patch: None,
            encoded: None,
            started_prefixes: HashSet::new(),
            output_data: None,
            step: Step::Consume,
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
    }

    async fn read_io(&mut self, prefix: u64) -> Result<()> {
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
        let data = context
            .block_reader
            .read_files_by_merge_io(&context.read_settings, &block_meta.data_files(), &None)
            .await?;
        self.read = Some(ReadBlock {
            prefix,
            index: BlockMetaIndex {
                segment_idx,
                block_idx,
            },
            block_meta,
            data,
        });
        Ok(())
    }

    fn decode(&mut self) -> Result<()> {
        let ReadBlock {
            prefix,
            index,
            block_meta,
            data,
        } = self.read.take().unwrap();
        let context = &self.config.aggregation_ctx;
        let mut stored = context.block_reader.deserialize_files(
            block_meta.row_count as usize,
            &block_meta.data_files(),
            data.columns_chunks()?,
            &context.write_settings.storage_format,
        )?;
        if context.stream_ctx.is_some() {
            stored.add_entry(build_origin_block_row_num(stored.num_rows()));
        }
        self.patch = Some(CurrentPatch {
            prefix,
            index,
            block_meta,
            patch: BlockPatch::new(stored),
        });
        Ok(())
    }

    fn encode(&mut self) -> Result<()> {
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
            cluster_key_changed,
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
        let Some(mut block) = block else {
            metrics_inc_merge_into_deleted_blocks_counter(1);
            metrics_inc_merge_into_deleted_blocks_rows_counter(origin_num_rows as u32);
            self.output_data = Some(mutation_logs(
                MutationLogEntry::DeletedBlock { index },
                updated_rows,
                deleted_rows,
            ));
            return Ok(());
        };
        // The stream columns keep the position of each row in the stored block.
        if let Some(stream_ctx) = &context.stream_ctx {
            let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0)?;
            block = stream_ctx.apply(block, &stream_meta)?;
        }
        let serialized = if cluster_key_changed {
            serialize_resorted_block(context, block)?
        } else {
            serialize_rewritten_block(context, block, block_meta.cluster_stats.clone())?
        };
        self.encoded = Some(EncodedBlock {
            index,
            serialized,
            origin_num_rows,
            logical_updated_rows: updated_rows,
            logical_deleted_rows: deleted_rows,
        });
        Ok(())
    }

    async fn write_io(&mut self) -> Result<()> {
        let EncodedBlock {
            index,
            serialized,
            origin_num_rows,
            logical_updated_rows,
            logical_deleted_rows,
        } = self.encoded.take().unwrap();
        let context = &self.config.aggregation_ctx;
        let entry = write_rewritten_block(context, index, serialized, origin_num_rows).await?;
        self.output_data = Some(mutation_logs(
            entry,
            logical_updated_rows,
            logical_deleted_rows,
        ));
        Ok(())
    }
}

fn mutation_logs(
    entry: MutationLogEntry,
    logical_updated_rows: u64,
    logical_deleted_rows: u64,
) -> DataBlock {
    DataBlock::empty_with_meta(Box::new(MutationLogs {
        entries: vec![entry],
        logical_updated_rows,
        logical_deleted_rows,
    }))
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
        if self.encoded.is_some() {
            self.step = Step::WriteIo;
            return Ok(Event::Async);
        }
        if self.read.is_some() {
            self.step = Step::Decode;
            return Ok(Event::Sync);
        }

        if let Some((prefix, _)) = self.runs.front() {
            let (step, event) = match &self.patch {
                Some(patch) if patch.prefix == *prefix => (Step::Apply, Event::Sync),
                Some(_) => (Step::Encode, Event::Sync),
                None => (Step::ReadIo(*prefix), Event::Async),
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
                self.step = Step::Encode;
                return Ok(Event::Sync);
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
            Step::Decode => self.decode()?,
            Step::Apply => {
                let (_, run) = self.runs.pop_front().unwrap();
                let patch = self.patch.as_mut().unwrap();
                patch.patch.apply(&self.spec, run)?;
            }
            Step::Encode => self.encode()?,
            _ => return Err(ErrorCode::Internal("block patcher has no sync work")),
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.step, Step::Consume) {
            Step::ReadIo(prefix) => self.read_io(prefix).await,
            Step::WriteIo => self.write_io().await,
            _ => Err(ErrorCode::Internal("block patcher has no async work")),
        }
    }
}
