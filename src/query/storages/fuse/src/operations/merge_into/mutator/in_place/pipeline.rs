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
//! prefetch a target block, patch it (via turbo fast path or full fallback), then upload it with
//! the copy-on-write upload stage.

use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;

use ahash::AHashMap;
use arrow_schema::Schema;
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
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_metrics::storage::*;
use databend_common_sql::StreamContext;
use databend_common_storage::MutationStatus;
use databend_storages_common_blocks::ParquetAssemblePlan;
use databend_storages_common_blocks::SingleLeafEncoder;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::filters::BlockFilter;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Compression;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::Versioned;
use itertools::Itertools;
use opendal::Buffer;
use opendal::Operator;
use parking_lot::Mutex;
use parquet::arrow::FieldLevels;
use parquet::file::properties::WriterPropertiesPtr;
use tokio::sync::OnceCell;

use super::super::cow_pipeline::BatchCompletion;
use super::super::cow_pipeline::ByteBudget;
use super::super::cow_pipeline::ByteBudgetPermit;
use super::super::cow_pipeline::MatchedBlockUploadTask;
use super::super::cow_pipeline::compute_in_place_prefetch_width;
use super::super::cow_pipeline::compute_in_place_upload_width;
use super::super::cow_pipeline::impl_stage_meta;
use super::super::cow_pipeline::is_remote_object_storage;
use super::super::cow_pipeline::limit_matched_io_operator;
use super::BlockPatch;
use super::EvaluatedPatchDelta;
use super::PatchSpec;
use super::PatchedBlock;
use super::block_patch::start_prefix;
use super::bloom_splice::BloomSplicePlan;
use super::parquet_splice::build_non_dict_page_props;
use super::turbo_patch::TurboPatchOutcome;
use super::turbo_patch::try_patch_turbo;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::FieldLevelsCache;
use crate::io::FuseCaches;
use crate::io::SegmentCache;
use crate::io::SegmentInfoReader;
use crate::io::TableFileOwner;
use crate::io::cache::BlockMetas;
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
pub(crate) struct InPlacePrefetchedBlock {
    pub(super) index: BlockMetaIndex,
    pub(super) block_meta: Arc<BlockMeta>,
    pub(super) runs: Vec<DataBlock>,
    pub(super) pre_evaluated_delta: Option<EvaluatedPatchDelta>,
    pub(super) read: BlockReadResult,
    pub(super) old_bloom: Option<Buffer>,
    pub(super) permit: ByteBudgetPermit,
}

/// Output of stage 1 (`TransformInPlacePrefetch`): either a prefetched block ready to patch, or
/// a direct `MutationLogs` entry (such as a zero-IO full-block `DELETE`) that bypasses upload
/// budget acquisition, block decoding, and object-storage writes.
pub(crate) enum InPlacePrefetchedTask {
    Patch(Box<InPlacePrefetchedBlock>),
    Log(MutationLogs),
}
impl_stage_meta!(InPlacePrefetchedTask, "in_place_prefetched_task");

/// What the in-place prefetch and patch workers of a mutation share: the readers and writer of
/// the target blocks, the segments they read once, the target blocks they patch, and the byte
/// budgets of the copy-on-write path.
pub struct InPlacePatchShared {
    pub(super) ctx: Arc<dyn TableContext>,
    file_owner: Arc<TableFileOwner>,
    segment_cache: SegmentCache,
    segment_reader: SegmentInfoReader,
    segment_locations: AHashMap<SegmentIndex, Location>,
    segment_blocks: Mutex<AHashMap<SegmentIndex, Arc<OnceCell<BlockMetas>>>>,
    started_prefixes: Mutex<HashSet<u64>>,
    read_settings: ReadSettings,
    pub(super) block_builder: BlockBuilder,
    /// Reads every column of a stored block.
    pub(super) block_reader: Arc<BlockReader>,
    prefetch_operator: Operator,
    pub(super) upload_operator: Operator,
    pub(super) stored_schema: TableSchemaRef,
    pub(super) arrow_schema: Arc<Schema>,
    pub(super) assemble_plan: ParquetAssemblePlan,
    pub(super) base_writer_props: WriterPropertiesPtr,
    pub(super) bloom_splice_plan: BloomSplicePlan,
    pub(crate) stored_types: Vec<DataType>,
    pub(super) single_field_levels: Vec<FieldLevels>,
    /// Per stored field: `(leaf_column_ids_with_repeated_flag, is_single_non_repeated_leaf)`.
    pub(super) field_leaf_info: Vec<(Vec<(ColumnId, bool)>, bool)>,
    pub(super) single_leaf_encoders: Vec<Option<SingleLeafEncoder>>,
    /// Leaf column IDs of `stored_schema`, used to exclude dropped columns from single-file reads.
    schema_leaf_ids: HashSet<ColumnId>,
    turbo_eligible_table: bool,
    stream_ctx: Option<StreamContext>,
    prefetch_budget: ByteBudget,
    upload_budget: ByteBudget,
    pub(super) concurrent_upload: bool,
    is_remote_storage: bool,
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
        let max_mem = settings.get_max_memory_usage()?;
        let is_remote = is_remote_object_storage(&table.get_operator());

        // On remote object storage, isolate GET and PUT concurrency so block prefetches never
        // starve uploads (bounded safely per node).
        let (prefetch_operator, upload_operator) = if is_remote {
            let io_cap = max_io.saturating_mul(2).min(256);
            (
                limit_matched_io_operator(table.get_operator(), io_cap),
                limit_matched_io_operator(table.get_operator(), io_cap),
            )
        } else {
            let op = limit_matched_io_operator(table.get_operator(), max_io);
            (op.clone(), op)
        };
        let prefetch_width = compute_in_place_prefetch_width(max_threads, max_io, is_remote) as u64;
        let upload_width = compute_in_place_upload_width(max_threads, max_io, is_remote) as u64;
        let mem_cap = if max_mem > 0 { max_mem / 16 } else { u64::MAX };
        let per_task = if is_remote { 24 << 20 } else { 16 << 20 };
        let prefetch_budget_bytes = (prefetch_width * per_task)
            .min(mem_cap)
            .clamp(64 << 20, if is_remote { 2048 << 20 } else { 512 << 20 });
        let upload_budget_bytes = (upload_width * per_task)
            .min(mem_cap)
            .clamp(128 << 20, if is_remote { 2560 << 20 } else { 1024 << 20 });

        let file_owner = table.file_owner();
        let block_reader = BlockReader::create(
            ctx.clone(),
            file_owner.clone(),
            prefetch_operator.clone(),
            stored_schema.clone(),
            Projection::Columns((0..stored_schema.num_fields()).collect_vec()),
            CachePolicy::READ_ONLY,
        )?;
        let schema_leaf_ids = block_reader.schema().to_leaf_column_id_set();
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
        let arrow_schema = Arc::new(Schema::from(stored_schema.as_ref()));
        let assemble_plan = ParquetAssemblePlan::try_new(&arrow_schema)?;
        let ws = &block_builder.write_settings;
        let base_writer_props = Arc::new(build_parquet_writer_properties(
            ws.table_compression,
            ws.enable_parquet_dictionary,
            None::<&StatisticsOfColumns>,
            None,
            0,
            &stored_schema,
            ws.data_page_rows,
            ws.data_page_bytes,
            ws.string_dictionary_page_size,
        ));
        let bloom_splice_plan = BloomSplicePlan::try_new(&block_builder.bloom_columns_map)?;
        let num_fields = stored_schema.num_fields();
        let mut single_field_levels = Vec::with_capacity(num_fields);
        let mut field_leaf_info = Vec::with_capacity(num_fields);
        let mut single_leaf_encoders = Vec::with_capacity(num_fields);
        for (i, field) in stored_schema.fields.iter().enumerate() {
            single_field_levels.push(block_reader.single_field_levels(i)?);
            let leaves = block_reader.field_leaves(i);
            let is_single_non_repeated = !matches!(
                field.data_type().remove_nullable(),
                TableDataType::Tuple { .. }
                    | TableDataType::Array(_)
                    | TableDataType::Map(_)
                    | TableDataType::Vector(_)
            ) && leaves.len() == 1
                && !leaves[0].1
                && leaves[0].0 == field.column_id();
            field_leaf_info.push((leaves, is_single_non_repeated));
            let encoder = if is_single_non_repeated {
                let props = build_non_dict_page_props(&block_builder.write_settings, field);
                SingleLeafEncoder::try_new(arrow_schema.fields()[i].clone(), props).ok()
            } else {
                None
            };
            single_leaf_encoders.push(encoder);
        }
        let turbo_eligible_table = stream_ctx.is_none()
            && !block_builder.column_group_file
            && matches!(
                block_builder.write_settings.storage_format,
                FuseStorageFormat::Parquet
            )
            && block_builder.virtual_column_builder.is_none()
            && block_builder.top_n.is_none()
            && block_builder.block_index_specs.len() <= 1
            && table
                .table_info
                .meta
                .indexes
                .values()
                .all(|index| index.index_type == TableIndexType::Secondary);
        let stored_types = stored_schema
            .fields()
            .iter()
            .map(|field| DataType::from(field.data_type()))
            .collect();
        Ok(Arc::new(Self {
            segment_cache: FuseCaches::instance()
                .segments
                .with_policy(ctx.cache_policy()),
            segment_reader: SegmentInfoReader::new(
                prefetch_operator.clone(),
                stored_schema.clone(),
            ),
            segment_locations: AHashMap::from_iter(segment_locations),
            segment_blocks: Mutex::new(AHashMap::new()),
            started_prefixes: Mutex::new(HashSet::new()),
            read_settings: ReadSettings::from_ctx(&ctx)?,
            ctx,
            file_owner,
            block_builder,
            block_reader,
            prefetch_operator,
            upload_operator,
            stored_schema,
            arrow_schema,
            assemble_plan,
            base_writer_props,
            bloom_splice_plan,
            stored_types,
            single_field_levels,
            field_leaf_info,
            single_leaf_encoders,
            schema_leaf_ids,
            turbo_eligible_table,
            stream_ctx,
            prefetch_budget: ByteBudget::new(prefetch_budget_bytes),
            upload_budget: ByteBudget::new(upload_budget_bytes),
            concurrent_upload: max_io > 1,
            is_remote_storage: is_remote,
        }))
    }

    pub fn is_remote_storage(&self) -> bool {
        self.is_remote_storage
    }

    pub(crate) fn field_levels_cache(&self) -> FieldLevelsCache {
        self.block_reader.field_levels_cache()
    }

    fn can_turbo_block(&self, block_meta: &BlockMeta) -> bool {
        self.turbo_eligible_table
            && !block_meta.is_split()
            && block_meta.row_count > 0
            && block_meta.ngram_filter_index_size.is_none()
            && block_meta.compression
                == Compression::from(self.block_builder.write_settings.table_compression)
            && self.stored_schema.fields().iter().all(|f| {
                !matches!(
                    f.computed_expr(),
                    Some(databend_common_expression::ComputedExpr::Stored(_))
                ) || f
                    .leaf_column_ids()
                    .iter()
                    .all(|id| block_meta.col_metas.contains_key(id))
            })
            && (!self.block_builder.cluster_stats_gen.is_hilbert()
                || self
                    .block_builder
                    .cluster_stats_gen
                    .matches_origin_cluster_key(block_meta.cluster_stats.as_ref()))
    }

    /// Each segment's block metas are read once for all workers via `SegmentCache::block_metas`.
    async fn segment_blocks(&self, segment_idx: SegmentIndex) -> Result<BlockMetas> {
        let cell = self
            .segment_blocks
            .lock()
            .entry(segment_idx)
            .or_default()
            .clone();
        let blocks = cell
            .get_or_try_init(|| async {
                let location = self.segment_locations.get(&segment_idx).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "unexpected, segment (idx {}) not found, during applying mutation log",
                        segment_idx
                    ))
                })?;
                if let Some(blocks) = self.segment_cache.lookup_block_metas(&location.0) {
                    return Ok(blocks);
                }
                let compact_segment = self
                    .segment_cache
                    .get_for_table(&self.file_owner, &self.segment_reader, location)
                    .await?;
                self.segment_cache
                    .block_metas(&location.0, || compact_segment.block_metas())
            })
            .await?;
        Ok(blocks.clone())
    }

    /// Records a full-block deletion in `mutation_state` and metrics, returning its `MutationLogs`.
    pub(crate) fn record_full_block_deleted_logs(
        &self,
        index: BlockMetaIndex,
        row_count: u64,
    ) -> MutationLogs {
        self.ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows: 0,
                update_rows: 0,
                deleted_rows: row_count,
            });
        metrics_inc_merge_into_deleted_blocks_counter(1);
        metrics_inc_merge_into_deleted_blocks_rows_counter(row_count as u32);
        MutationLogs {
            entries: vec![MutationLogEntry::DeletedBlock { index }],
            logical_updated_rows: 0,
            logical_deleted_rows: row_count,
        }
    }

    /// Claims `prefix` once and resolves its `(BlockMetaIndex, Arc<BlockMeta>)`.
    #[async_backtrace::framed]
    pub(crate) async fn resolve_target_block(
        &self,
        prefix: u64,
    ) -> Result<(BlockMetaIndex, Arc<BlockMeta>)> {
        // A target block is patched once only, as a second patch would write over the first.
        start_prefix(&mut self.started_prefixes.lock(), prefix)?;
        let (segment_idx, reverse_block_idx) = split_prefix(prefix);
        let segment_idx = segment_idx as usize;
        let blocks = self.segment_blocks(segment_idx).await?;
        let block_idx = blocks.len() - reverse_block_idx as usize - 1;
        let block_meta = blocks[block_idx].clone();
        Ok((
            BlockMetaIndex {
                segment_idx,
                block_idx,
            },
            block_meta,
        ))
    }

    /// Reads the files of `(index, block_meta)` within the prefetch budget.
    #[async_backtrace::framed]
    pub(crate) async fn fetch_block_files(
        &self,
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        runs: Vec<DataBlock>,
        pre_evaluated_delta: Option<EvaluatedPatchDelta>,
    ) -> Result<InPlacePrefetchedTask> {
        let turbo_block = pre_evaluated_delta.is_none() && self.can_turbo_block(&block_meta);
        let old_bloom_path = turbo_block
            .then(|| {
                block_meta
                    .bloom_filter_index_location
                    .as_ref()
                    .filter(|(_, ver)| *ver == BlockFilter::VERSION)
                    .map(|(path, _)| path.clone())
            })
            .flatten();
        let prefetch_bytes = if old_bloom_path.is_some() {
            block_meta
                .file_size
                .saturating_add(block_meta.bloom_filter_index_size)
        } else {
            block_meta.file_size
        };
        let permit = self.prefetch_budget.acquire(prefetch_bytes).await?;

        // On remote object storage, fetch the whole column-chunk span of a non-split turbo block
        // in ONE single range GET instead of splitting into ~3-4 small range GETs via merge-IO.
        // Restrict the span and column map to `self.schema_leaf_ids` so columns dropped by
        // `ALTER TABLE DROP COLUMN` are neither fetched nor passed to fallback deserialization.
        let single_file_span = (self.is_remote_storage
            && turbo_block
            && block_meta.column_groups.is_empty()
            && !block_meta.col_metas.is_empty())
        .then(|| single_file_column_ranges(&block_meta, &self.schema_leaf_ids))
        .flatten();

        let data_fut = async {
            if let Some((min_off, max_end, col_ranges)) = single_file_span {
                let path = block_meta.location.0.clone();
                let buf = self
                    .prefetch_operator
                    .read_with(&path)
                    .range(min_off..max_end)
                    .await?;
                let expected = (max_end - min_off) as usize;
                if buf.len() != expected {
                    return Err(ErrorCode::StorageOther(format!(
                        "short single-file read for {path}: got {} bytes, expected {expected}",
                        buf.len()
                    )));
                }
                Ok(BlockReadResult::from_single_file(path, buf, col_ranges))
            } else {
                self.block_reader
                    .read_files_by_merge_io(&self.read_settings, &block_meta.data_files(), &None)
                    .await
            }
        };

        let (read, old_bloom) = if let Some(bf_path) = old_bloom_path {
            let (data_res, bf_res) = tokio::join!(data_fut, self.prefetch_operator.read(&bf_path));
            (data_res?, bf_res.ok())
        } else {
            (data_fut.await?, None)
        };

        Ok(InPlacePrefetchedTask::Patch(Box::new(
            InPlacePrefetchedBlock {
                index,
                block_meta,
                runs,
                pre_evaluated_delta,
                read,
                old_bloom,
                permit,
            },
        )))
    }

    /// The budget and the bytes the upload of the patched block holds.
    pub(crate) fn upload_budget_req(&self, block: &InPlacePrefetchedBlock) -> (ByteBudget, u64) {
        let meta = &block.block_meta;
        (
            self.upload_budget.clone(),
            meta.file_size.saturating_add(meta.bloom_filter_index_size),
        )
    }

    /// Decodes the target block of `task`, applies the matched rows to it and encodes it.
    /// `None` if no row changed.
    pub(crate) fn patch(
        &self,
        task: InPlacePrefetchedBlock,
        spec: &PatchSpec,
        field_levels: &mut FieldLevelsCache,
        upload_permit: ByteBudgetPermit,
    ) -> Result<Option<MatchedBlockUploadTask>> {
        let InPlacePrefetchedBlock {
            index,
            block_meta,
            mut runs,
            mut pre_evaluated_delta,
            mut read,
            old_bloom,
            mut permit,
        } = task;
        let mut upload_permit = upload_permit;

        if pre_evaluated_delta.is_none() && self.can_turbo_block(&block_meta) {
            match try_patch_turbo(
                self,
                &index,
                &block_meta,
                runs,
                read,
                old_bloom,
                permit,
                spec,
                field_levels,
                upload_permit,
            )? {
                TurboPatchOutcome::Done(res) => return Ok(res),
                TurboPatchOutcome::Fallback {
                    runs: r,
                    pre_evaluated_delta: delta,
                    read: rd,
                    permit: p,
                    upload_permit: up,
                } => {
                    runs = r;
                    pre_evaluated_delta = delta;
                    read = rd;
                    permit = p;
                    upload_permit = up;
                }
            }
        }

        let origin_num_rows = block_meta.row_count as usize;
        let mut stored = {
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
        let delta = match pre_evaluated_delta {
            Some(delta) => delta,
            None => {
                let capacity_hint = runs
                    .iter()
                    .map(DataBlock::num_rows)
                    .sum::<usize>()
                    .min(origin_num_rows);
                EvaluatedPatchDelta::evaluate_runs(
                    origin_num_rows,
                    capacity_hint,
                    spec,
                    runs,
                    |position, offsets| stored.get_by_offset(position).take(offsets),
                )?
            }
        };
        let patch = BlockPatch::from_delta(stored, delta);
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
        if let Some(stream_ctx) = &self.stream_ctx {
            let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0)?;
            block = stream_ctx.apply(block, &stream_meta)?;
        }
        let serialized = if cluster_key_changed {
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
                self.upload_operator.clone(),
                index,
                serialized,
                origin_num_rows,
                (updated_rows, deleted_rows),
                Some(upload_permit),
                self.concurrent_upload,
                Some(self.ctx.get_write_progress()),
                false,
            )),
            BatchCompletion(None),
        )))
    }
}

/// Computes the byte span and relative per-column byte ranges for a single-file remote GET,
/// keeping only leaf columns present in `schema_leaf_ids`.
fn single_file_column_ranges(
    block_meta: &BlockMeta,
    schema_leaf_ids: &HashSet<ColumnId>,
) -> Option<(u64, u64, HashMap<ColumnId, std::ops::Range<usize>>)> {
    let mut min_off = u64::MAX;
    let mut max_end = 0u64;
    for (&col_id, col_meta) in &block_meta.col_metas {
        if !schema_leaf_ids.contains(&col_id) {
            continue;
        }
        let (off, len) = col_meta.offset_length();
        let end = off.checked_add(len)?;
        if len > 0 {
            min_off = min_off.min(off);
            max_end = max_end.max(end);
        }
    }
    if min_off >= max_end || max_end > block_meta.file_size {
        return None;
    }
    let mut col_ranges = HashMap::with_capacity(schema_leaf_ids.len());
    for (&col_id, col_meta) in &block_meta.col_metas {
        if !schema_leaf_ids.contains(&col_id) {
            continue;
        }
        let (off, len) = col_meta.offset_length();
        let range = if len == 0 {
            0..0
        } else {
            let start = (off - min_off) as usize;
            start..(start + len as usize)
        };
        col_ranges.insert(col_id, range);
    }
    Some((min_off, max_end, col_ranges))
}

#[cfg(test)]
mod tests {
    use databend_storages_common_table_meta::meta::ColumnMeta;
    use databend_storages_common_table_meta::meta::SingleColumnMeta;

    use super::*;

    #[test]
    fn test_single_file_column_ranges_excludes_dropped_columns() {
        let mut col_metas = HashMap::new();
        col_metas.insert(
            1,
            ColumnMeta::Parquet(SingleColumnMeta {
                offset: 10,
                len: 40,
                num_values: 4,
            }),
        );
        col_metas.insert(
            2,
            ColumnMeta::Parquet(SingleColumnMeta {
                offset: 50,
                len: 60,
                num_values: 4,
            }),
        );
        col_metas.insert(
            3,
            ColumnMeta::Parquet(SingleColumnMeta {
                offset: 200,
                len: 100,
                num_values: 4,
            }),
        );
        let block_meta = BlockMeta {
            row_count: 4,
            block_size: 300,
            file_size: 400,
            col_stats: HashMap::new(),
            col_metas,
            cluster_stats: None,
            partition_stats: None,
            location: ("b.parquet".into(), 0),
            bloom_filter_index_location: None,
            bloom_filter_index_size: 0,
            ngram_filter_index_size: None,
            vector_index_size: None,
            vector_index_location: None,
            vector_index_metas: None,
            spatial_index_size: None,
            spatial_index_location: None,
            spatial_stats: None,
            vector_stats: None,
            packed_vector_stats: None,
            compression: Compression::Zstd,
            inverted_index_size: None,
            inverted_index_metas: None,
            virtual_path_statistics: None,
            column_groups: Vec::new(),
            virtual_block_meta: None,
            create_on: None,
        };

        // Column 3 was dropped; only columns 1 and 2 remain in the current schema.
        let schema_leaf_ids = HashSet::from([1, 2]);
        let (min_off, max_end, ranges) =
            single_file_column_ranges(&block_meta, &schema_leaf_ids).unwrap();
        assert_eq!((min_off, max_end), (10, 110));
        assert_eq!(ranges.len(), 2);
        assert_eq!(ranges.get(&1), Some(&(0..40)));
        assert_eq!(ranges.get(&2), Some(&(40..100)));
        assert!(!ranges.contains_key(&3));
    }
}
