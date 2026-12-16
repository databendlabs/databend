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

//! The stages of the in-place matched path after the matched rows are sorted by `_row_id`:
//! prefetch a target block, patch it, then upload it with the copy-on-write upload stage.

use std::collections::HashSet;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;

use ahash::AHashMap;
use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::build_origin_block_row_num;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::DataType;
use databend_common_metrics::storage::*;
use databend_common_sql::StreamContext;
use databend_common_storage::MutationStatus;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use itertools::Itertools;
use parking_lot::Mutex;
use tokio::sync::OnceCell;

use super::BlockPatch;
use super::PatchSpec;
use super::PatchedBlock;
use super::block_patch::start_prefix;
use super::cow_pipeline::BatchCompletion;
use super::cow_pipeline::ByteBudget;
use super::cow_pipeline::ByteBudgetPermit;
use super::cow_pipeline::MatchedBlockUploadTask;
use super::cow_pipeline::compute_matched_prefetch_width;
use super::cow_pipeline::compute_matched_upload_width;
use super::cow_pipeline::impl_stage_meta;
use super::cow_pipeline::limit_matched_io_operator;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::FieldLevelsCache;
use crate::io::FuseCaches;
use crate::io::SegmentCache;
use crate::io::SegmentInfoReader;
use crate::io::TableFileOwner;
use crate::operations::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::mutation::SegmentIndex;

/// The matched rows of one target block, as payload blocks with `_row_id` at position 0.
pub struct BlockPatchTask {
    pub prefix: u64,
    pub runs: Vec<DataBlock>,
}
impl_stage_meta!(BlockPatchTask, "block_patch_task");

/// A [`BlockPatchTask`] with the files of its target block read.
pub(crate) struct InPlacePrefetchedTask {
    index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
    runs: Vec<DataBlock>,
    read: BlockReadResult,
    permit: ByteBudgetPermit,
}
impl_stage_meta!(InPlacePrefetchedTask, "in_place_prefetched_task");

/// What the in-place prefetch and patch workers of a mutation share: the readers and writer of
/// the target blocks, the segments they read once, the target blocks they patch, and the byte
/// budgets of the copy-on-write path.
pub struct InPlacePatchShared {
    ctx: Arc<dyn TableContext>,
    file_owner: Arc<TableFileOwner>,
    segment_cache: SegmentCache,
    segment_reader: SegmentInfoReader,
    segment_locations: AHashMap<SegmentIndex, Location>,
    segments: Mutex<AHashMap<SegmentIndex, Arc<OnceCell<Arc<SegmentInfo>>>>>,
    started_prefixes: Mutex<HashSet<u64>>,
    read_settings: ReadSettings,
    block_builder: BlockBuilder,
    /// Reads every column of a stored block.
    block_reader: Arc<BlockReader>,
    pub(crate) stored_types: Vec<DataType>,
    stream_ctx: Option<StreamContext>,
    prefetch_budget: ByteBudget,
    upload_budget: ByteBudget,
    concurrent_upload: bool,
}

impl InPlacePatchShared {
    pub(crate) fn try_create(
        table: &FuseTable,
        block_builder: BlockBuilder,
        segment_locations: Vec<(SegmentIndex, Location)>,
    ) -> Result<Arc<Self>> {
        let ctx = block_builder.ctx.clone();
        let stored_schema = Arc::new(table.schema_with_stream().remove_virtual_computed_fields());
        let settings = ctx.get_settings();
        let max_threads = settings.get_max_threads()? as usize;
        let max_io = settings.get_max_storage_io_requests()? as usize;
        let operator = limit_matched_io_operator(table.get_operator(), max_io);
        // The budgets of the copy-on-write path, see `MatchedAggregatorConfig`.
        let prefetch_width = compute_matched_prefetch_width(max_threads, max_io) as u64;
        let upload_width = compute_matched_upload_width(max_threads, max_io) as u64;
        let file_owner = table.file_owner();
        let block_reader = BlockReader::create(
            ctx.clone(),
            file_owner.clone(),
            operator.clone(),
            stored_schema.clone(),
            Projection::Columns((0..stored_schema.num_fields()).collect_vec()),
            CachePolicy::READ_ONLY,
        )?;
        let stream_ctx = if table.change_tracking_enabled() {
            Some(StreamContext::try_create(
                ctx.get_function_context()?,
                stored_schema.clone(),
                table.get_table_info().ident.seq,
                true,
                false,
            )?)
        } else {
            None
        };
        Ok(Arc::new(Self {
            segment_cache: FuseCaches::instance()
                .segments
                .with_policy(ctx.cache_policy()),
            segment_reader: SegmentInfoReader::new(operator, stored_schema.clone()),
            segment_locations: AHashMap::from_iter(segment_locations),
            segments: Mutex::new(AHashMap::new()),
            started_prefixes: Mutex::new(HashSet::new()),
            read_settings: ReadSettings::from_ctx(&ctx)?,
            ctx,
            file_owner,
            block_builder,
            block_reader,
            stored_types: stored_schema
                .fields()
                .iter()
                .map(|field| DataType::from(field.data_type()))
                .collect(),
            stream_ctx,
            prefetch_budget: ByteBudget::new(
                (prefetch_width * (16 << 20)).clamp(64 << 20, 512 << 20),
            ),
            upload_budget: ByteBudget::new(
                (upload_width * (16 << 20)).clamp(128 << 20, 1024 << 20),
            ),
            concurrent_upload: max_io > 1,
        }))
    }

    pub(crate) fn field_levels_cache(&self) -> FieldLevelsCache {
        self.block_reader.field_levels_cache()
    }

    /// Each segment is read once for all the workers.
    async fn segment(&self, segment_idx: SegmentIndex) -> Result<Arc<SegmentInfo>> {
        let cell = self.segments.lock().entry(segment_idx).or_default().clone();
        let segment = cell
            .get_or_try_init(|| async {
                let location = self.segment_locations.get(&segment_idx).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "unexpected, segment (idx {}) not found, during applying mutation log",
                        segment_idx
                    ))
                })?;
                let segment = self
                    .segment_cache
                    .get_for_table(&self.file_owner, &self.segment_reader, location)
                    .await?;
                Ok::<_, ErrorCode>(Arc::new(segment.try_into()?))
            })
            .await?;
        Ok(segment.clone())
    }

    /// Reads the files of the target block of `task`, within the prefetch budget.
    #[async_backtrace::framed]
    pub(crate) async fn prefetch(&self, task: BlockPatchTask) -> Result<InPlacePrefetchedTask> {
        // A target block is patched once only, as a second patch would write over the first.
        start_prefix(&mut self.started_prefixes.lock(), task.prefix)?;
        let (segment_idx, reverse_block_idx) = split_prefix(task.prefix);
        let segment_idx = segment_idx as usize;
        let segment = self.segment(segment_idx).await?;
        let block_idx = segment.blocks.len() - reverse_block_idx as usize - 1;
        let block_meta = segment.blocks[block_idx].clone();
        let permit = self.prefetch_budget.acquire(block_meta.file_size).await?;
        let read = self
            .block_reader
            .read_files_by_merge_io(&self.read_settings, &block_meta.data_files(), &None)
            .await?;
        Ok(InPlacePrefetchedTask {
            index: BlockMetaIndex {
                segment_idx,
                block_idx,
            },
            block_meta,
            runs: task.runs,
            read,
            permit,
        })
    }

    /// The budget and the bytes the upload of the patched block of `task` holds.
    pub(crate) fn upload_budget_req(&self, task: &InPlacePrefetchedTask) -> (ByteBudget, u64) {
        let meta = &task.block_meta;
        (
            self.upload_budget.clone(),
            meta.file_size.saturating_add(meta.bloom_filter_index_size),
        )
    }

    /// Decodes the target block of `task`, applies the matched rows to it and encodes it.
    /// `None` if no row changed.
    pub(crate) fn patch(
        &self,
        task: InPlacePrefetchedTask,
        spec: &PatchSpec,
        field_levels: &mut FieldLevelsCache,
        upload_permit: ByteBudgetPermit,
    ) -> Result<Option<MatchedBlockUploadTask>> {
        let InPlacePrefetchedTask {
            index,
            block_meta,
            runs,
            read,
            permit,
        } = task;
        let origin_num_rows = block_meta.row_count as usize;
        let mut stored = {
            // The read files and their budget are released once the block is decoded.
            let (_permit, read) = (permit, read);
            self.block_reader.deserialize_files_with_field_levels(
                origin_num_rows,
                &block_meta.data_files(),
                read.columns_chunks()?,
                &self.block_builder.write_settings.storage_format,
                Some(field_levels),
            )?
        };
        if self.stream_ctx.is_some() {
            stored.add_entry(build_origin_block_row_num(origin_num_rows));
        }
        let mut patch = BlockPatch::new(stored);
        for run in runs {
            patch.apply(spec, run)?;
        }
        let cluster_stats_gen = &self.block_builder.cluster_stats_gen;
        let has_matching_origin_stats =
            cluster_stats_gen.matches_origin_cluster_key(block_meta.cluster_stats.as_ref());
        let Some(PatchedBlock {
            block,
            updated_rows,
            deleted_rows,
            cluster_key_changed,
            changed_columns,
        }) = patch.finish(spec, Some((cluster_stats_gen, has_matching_origin_stats)))?
        else {
            return Ok(None);
        };
        self.ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows: 0,
                update_rows: updated_rows,
                deleted_rows,
            });

        let Some(mut block) = block else {
            metrics_inc_merge_into_deleted_blocks_counter(1);
            metrics_inc_merge_into_deleted_blocks_rows_counter(origin_num_rows as u32);
            let logs = MutationLogs {
                entries: vec![MutationLogEntry::DeletedBlock { index }],
                logical_updated_rows: updated_rows,
                logical_deleted_rows: deleted_rows,
            };
            return Ok(Some(MatchedBlockUploadTask::Log(
                logs,
                BatchCompletion(None),
            )));
        };
        if deleted_rows == 0 && changed_columns.is_empty() && self.stream_ctx.is_none() {
            // Every updated row keeps its stored values: the block is kept, the rows count.
            if updated_rows > 0 {
                self.ctx.get_write_progress().incr(&ProgressValues {
                    rows: updated_rows as usize,
                    bytes: 0,
                });
            }
            let logs = MutationLogs {
                entries: vec![MutationLogEntry::DoNothing],
                logical_updated_rows: updated_rows,
                logical_deleted_rows: 0,
            };
            return Ok(Some(MatchedBlockUploadTask::Log(
                logs,
                BatchCompletion(None),
            )));
        }
        // The stream columns keep the position of each row in the stored block.
        if let Some(stream_ctx) = &self.stream_ctx {
            let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0)?;
            block = stream_ctx.apply(block, &stream_meta)?;
        }
        let serialized = if cluster_key_changed {
            // Sorted by the cluster key, with new cluster statistics of level 0, as an UPDATE
            // writes a block.
            self.block_builder.build(block, |block, generator| {
                let block = generator
                    .eval_operators
                    .iter()
                    .try_fold(block, |block, op| op.execute(&generator.func_ctx, block))?;
                let sort_descs = generator.sort_descs();
                let block = if sort_descs.is_empty() {
                    block
                } else {
                    DataBlock::sort(&block, &sort_descs, None)?
                };
                generator.gen_stats_for_append(block)
            })?
        } else {
            let origin_stats = block_meta.cluster_stats.clone();
            self.block_builder.build(block, |block, generator| {
                generator.gen_with_origin_stats(block, origin_stats.clone())
            })?
        };
        Ok(Some(MatchedBlockUploadTask::Upload(
            Box::new((
                self.block_reader.operator(),
                index,
                serialized,
                origin_num_rows,
                (updated_rows, deleted_rows),
                Some(upload_permit),
                self.concurrent_upload,
                Some(self.ctx.get_write_progress()),
            )),
            BatchCompletion(None),
        )))
    }
}
