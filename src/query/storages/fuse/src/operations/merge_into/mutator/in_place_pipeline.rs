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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;

use ahash::AHashMap;
use arrow_schema::Schema;
use chrono::Utc;
use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::build_origin_block_row_num;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::DataType;
use databend_common_hashtable::RowPtr;
use databend_common_metrics::storage::*;
use databend_common_sql::StreamContext;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storage::MutationStatus;
use databend_storages_common_blocks::SerializedParquet;
use databend_storages_common_blocks::assemble_parquet_with_passthrough;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::Index;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_index::filters::BlockFilter;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::Compression;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::meta::encode_column_hll;
use itertools::Itertools;
use opendal::Buffer;
use opendal::Operator;
use parking_lot::Mutex;
use parquet::arrow::FieldLevels;
use parquet::basic::Compression as ParquetCompression;
use parquet::file::properties::WriterPropertiesPtr;
use tokio::sync::OnceCell;

use super::BlockPatch;
use super::MatchedOpsResult;
use super::PatchSpec;
use super::PatchedBlock;
use super::block_patch::cast_column;
use super::block_patch::patch_column;
use super::block_patch::same_value;
use super::block_patch::start_prefix;
use super::cow_pipeline::BatchCompletion;
use super::cow_pipeline::ByteBudget;
use super::cow_pipeline::ByteBudgetPermit;
use super::cow_pipeline::MatchedBlockUploadTask;
use super::cow_pipeline::compute_in_place_prefetch_width;
use super::cow_pipeline::compute_in_place_upload_width;
use super::cow_pipeline::impl_stage_meta;
use super::cow_pipeline::is_remote_object_storage;
use super::cow_pipeline::limit_matched_io_operator;
use super::multiple_source_rows_matched;
use super::page_splice::TouchedPagesDecoded;
use super::page_splice::build_non_dict_page_props;
use super::page_splice::decode_touched_pages;
use super::page_splice::evaluated_cluster_keys_changed_from_slices;
use super::page_splice::partition_keys_preserved_from_slices;
use super::page_splice::passthrough_chunk_from_raw;
use super::page_splice::splice_bloom_index;
use super::page_splice::splice_changed_column;
use super::page_splice::verify_linear_cluster_order_and_stats;
use super::row_offsets;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::BlockSerialization;
use crate::io::BlockStatsBuilder;
use crate::io::DataItem;
use crate::io::FieldLevelsCache;
use crate::io::FuseCaches;
use crate::io::SegmentCache;
use crate::io::SegmentInfoReader;
use crate::io::TableFileOwner;
use crate::io::block_index::PendingBlockIndexOutput;
use crate::io::cache::BlockMetas;
use crate::operations::BlockMetaIndex;
use crate::operations::column_parquet_metas;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::mutation::SegmentIndex;
use crate::statistics::gen_columns_statistics;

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
    old_bloom: Option<Buffer>,
    permit: ByteBudgetPermit,
}
impl_stage_meta!(InPlacePrefetchedTask, "in_place_prefetched_task");

enum TargetColData {
    Touched(TouchedPagesDecoded),
    Full(Column),
    Default(Scalar),
}

enum TurboPatchOutcome {
    Done(Option<MatchedBlockUploadTask>),
    Fallback {
        runs: Vec<DataBlock>,
        read: BlockReadResult,
        permit: ByteBudgetPermit,
        upload_permit: ByteBudgetPermit,
    },
}

/// What the in-place prefetch and patch workers of a mutation share: the readers and writer of
/// the target blocks, the segments they read once, the target blocks they patch, and the byte
/// budgets of the copy-on-write path.
pub struct InPlacePatchShared {
    ctx: Arc<dyn TableContext>,
    file_owner: Arc<TableFileOwner>,
    segment_cache: SegmentCache,
    segment_reader: SegmentInfoReader,
    segment_locations: AHashMap<SegmentIndex, Location>,
    segment_blocks: Mutex<AHashMap<SegmentIndex, Arc<OnceCell<BlockMetas>>>>,
    started_prefixes: Mutex<HashSet<u64>>,
    read_settings: ReadSettings,
    block_builder: BlockBuilder,
    /// Reads every column of a stored block.
    block_reader: Arc<BlockReader>,
    prefetch_operator: Operator,
    upload_operator: Operator,
    stored_schema: TableSchemaRef,
    arrow_schema: Arc<Schema>,
    pub(crate) stored_types: Vec<DataType>,
    single_field_levels: Vec<FieldLevels>,
    /// Per stored field: `(leaf_column_ids_with_repeated_flag, is_single_non_repeated_leaf)`.
    field_leaf_info: Vec<(Vec<(ColumnId, bool)>, bool)>,
    non_dict_page_props: Vec<WriterPropertiesPtr>,
    turbo_eligible_table: bool,
    stream_ctx: Option<StreamContext>,
    prefetch_budget: ByteBudget,
    upload_budget: ByteBudget,
    concurrent_upload: bool,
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
        // On remote object storage with large warehouses, isolate GET and PUT concurrency so
        // concurrent block+.bf prefetches never starve concurrent block+.bf uploads.
        let (prefetch_operator, upload_operator) = if is_remote && max_threads >= 8 && max_io >= 64
        {
            let io_cap = if max_threads >= 16 {
                max_io.saturating_mul(4)
            } else {
                max_io.saturating_mul(2)
            };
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
        let (prefetch_budget_bytes, upload_budget_bytes) = if is_remote && max_mem >= (64 << 30) {
            (
                (prefetch_width * (24 << 20)).clamp(64 << 20, 2048 << 20),
                (upload_width * (24 << 20)).clamp(128 << 20, 2560 << 20),
            )
        } else if is_remote && max_mem >= (32 << 30) {
            (
                (prefetch_width * (24 << 20)).clamp(64 << 20, 1536 << 20),
                (upload_width * (24 << 20)).clamp(128 << 20, 2048 << 20),
            )
        } else {
            (
                (prefetch_width * (16 << 20)).clamp(64 << 20, 512 << 20),
                (upload_width * (16 << 20)).clamp(128 << 20, 1024 << 20),
            )
        };
        let file_owner = table.file_owner();
        let block_reader = BlockReader::create(
            ctx.clone(),
            file_owner.clone(),
            prefetch_operator.clone(),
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
        let arrow_schema = Arc::new(Schema::from(stored_schema.as_ref()));
        let num_fields = stored_schema.num_fields();
        let mut single_field_levels = Vec::with_capacity(num_fields);
        let mut field_leaf_info = Vec::with_capacity(num_fields);
        let mut non_dict_page_props = Vec::with_capacity(num_fields);
        for (i, field) in stored_schema.fields.iter().enumerate() {
            single_field_levels.push(block_reader.single_field_levels(i)?);
            let leaves = block_reader.field_leaves(i);
            let is_single_non_repeated =
                leaves.len() == 1 && !leaves[0].1 && leaves[0].0 == field.column_id();
            field_leaf_info.push((leaves, is_single_non_repeated));
            non_dict_page_props.push(build_non_dict_page_props(
                &block_builder.write_settings,
                field,
            ));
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
            && table.table_info.meta.indexes.is_empty();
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
            stored_types,
            single_field_levels,
            field_leaf_info,
            non_dict_page_props,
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

    /// Reads the files of the target block of `task`, within the prefetch budget.
    #[async_backtrace::framed]
    pub(crate) async fn prefetch(&self, task: BlockPatchTask) -> Result<InPlacePrefetchedTask> {
        // A target block is patched once only, as a second patch would write over the first.
        start_prefix(&mut self.started_prefixes.lock(), task.prefix)?;
        let (segment_idx, reverse_block_idx) = split_prefix(task.prefix);
        let segment_idx = segment_idx as usize;
        let blocks = self.segment_blocks(segment_idx).await?;
        let block_idx = blocks.len() - reverse_block_idx as usize - 1;
        let block_meta = blocks[block_idx].clone();
        let old_bloom_path = if self.can_turbo_block(&block_meta) {
            block_meta
                .bloom_filter_index_location
                .as_ref()
                .filter(|(_, ver)| *ver == BlockFilter::VERSION)
                .map(|(path, _)| path.clone())
        } else {
            None
        };
        let prefetch_bytes = if old_bloom_path.is_some() {
            block_meta
                .file_size
                .saturating_add(block_meta.bloom_filter_index_size)
        } else {
            block_meta.file_size
        };
        let permit = self.prefetch_budget.acquire(prefetch_bytes).await?;
        // On remote object storage, fetch the whole column-chunk span of a non-split turbo
        // block in ONE single range GET instead of splitting into ~3–4 small range GETs via
        // `read_files_by_merge_io` (eliminates redundant S3 TTFB round trips).
        let single_file_span = if self.is_remote_storage
            && self.can_turbo_block(&block_meta)
            && block_meta.column_groups.is_empty()
            && !block_meta.col_metas.is_empty()
        {
            let mut min_off = u64::MAX;
            let mut max_end = 0u64;
            let mut valid = true;
            for col_meta in block_meta.col_metas.values() {
                let (off, len) = col_meta.offset_length();
                let Some(end) = off.checked_add(len) else {
                    valid = false;
                    break;
                };
                if len > 0 {
                    min_off = min_off.min(off);
                    max_end = max_end.max(end);
                }
            }
            (valid && min_off < max_end && max_end <= block_meta.file_size)
                .then_some((min_off, max_end))
        } else {
            None
        };

        let read_single_file = |min_off: u64, max_end: u64| {
            let op = self.prefetch_operator.clone();
            let path = block_meta.location.0.clone();
            let col_metas = block_meta.col_metas.clone();
            async move {
                let buf = op.read_with(&path).range(min_off..max_end).await?;
                let expected = (max_end - min_off) as usize;
                if buf.len() != expected {
                    return Err(ErrorCode::StorageOther(format!(
                        "short single-file read for {path}: got {} bytes, expected {expected}",
                        buf.len()
                    )));
                }
                let mut col_ranges = HashMap::with_capacity(col_metas.len());
                for (col_id, col_meta) in col_metas {
                    let (off, len) = col_meta.offset_length();
                    let range = if len == 0 {
                        0..0
                    } else {
                        let start = (off - min_off) as usize;
                        start..(start + len as usize)
                    };
                    col_ranges.insert(col_id, range);
                }
                Ok(BlockReadResult::from_single_file(path, buf, col_ranges))
            }
        };

        let (read, old_bloom) = match (single_file_span, old_bloom_path) {
            (Some((min_off, max_end)), Some(bf_path)) => {
                let data_fut = read_single_file(min_off, max_end);
                let bf_fut = self.prefetch_operator.read(&bf_path);
                let (data_res, bf_res) = tokio::join!(data_fut, bf_fut);
                (data_res?, bf_res.ok())
            }
            (Some((min_off, max_end)), None) => (read_single_file(min_off, max_end).await?, None),
            (None, Some(bf_path)) => {
                let data_files = block_meta.data_files();
                let data_fut = self.block_reader.read_files_by_merge_io(
                    &self.read_settings,
                    &data_files,
                    &None,
                );
                let bf_fut = self.prefetch_operator.read(&bf_path);
                let (data_res, bf_res) = tokio::join!(data_fut, bf_fut);
                (data_res?, bf_res.ok())
            }
            (None, None) => {
                let read = self
                    .block_reader
                    .read_files_by_merge_io(&self.read_settings, &block_meta.data_files(), &None)
                    .await?;
                (read, None)
            }
        };
        Ok(InPlacePrefetchedTask {
            index: BlockMetaIndex {
                segment_idx,
                block_idx,
            },
            block_meta,
            runs: task.runs,
            read,
            old_bloom,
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

    /// Turbo in-place block patching via selective touched-page decoding, zero-copy raw column
    /// passthrough, page-level Parquet splicing for changed non-dictionary columns, incremental
    /// `.bf` Bloom splicing, and partial HLL emission.
    ///
    /// Falls back cleanly with zero extra I/O if any row is deleted, any cluster key or computed
    /// column changes, or any column/Bloom cannot be spliced.
    #[allow(clippy::too_many_arguments)]
    fn try_patch_turbo(
        &self,
        index: &BlockMetaIndex,
        block_meta: &Arc<BlockMeta>,
        runs: Vec<DataBlock>,
        read: BlockReadResult,
        old_bloom: Option<Buffer>,
        permit: ByteBudgetPermit,
        spec: &PatchSpec,
        upload_permit: ByteBudgetPermit,
    ) -> Result<TurboPatchOutcome> {
        macro_rules! fallback {
            () => {
                return Ok(TurboPatchOutcome::Fallback {
                    runs,
                    read,
                    permit,
                    upload_permit,
                })
            };
        }

        let origin_num_rows = block_meta.row_count as usize;

        // 1. Collect sorted unique matched row offsets across all runs.
        let mut matched_offsets: Vec<u32> = Vec::new();
        for run in &runs {
            if !run.is_empty() {
                matched_offsets.extend(row_offsets(run, 0));
            }
        }
        if matched_offsets.is_empty() {
            return Ok(TurboPatchOutcome::Done(None));
        }
        matched_offsets.sort_unstable();
        matched_offsets.dedup();
        if *matched_offsets.last().unwrap() as usize >= origin_num_rows {
            fallback!();
        }
        let offset_to_sorted: AHashMap<u32, u32> = matched_offsets
            .iter()
            .enumerate()
            .map(|(i, &off)| (off, i as u32))
            .collect();

        // 2. Extract raw column chunk buffers from the prefetched block (require RawData).
        let raw_by_col_id: HashMap<ColumnId, Buffer> = {
            let chunks = read.columns_chunks()?;
            let mut raw = HashMap::with_capacity(chunks.len());
            for (col_id, item) in chunks {
                match item {
                    DataItem::RawData(buf) => {
                        raw.insert(col_id, buf);
                    }
                    DataItem::ColumnArray(_) => fallback!(),
                }
            }
            raw
        };

        // 3. Decode ONLY touched pages of columns referenced by `spec.target_columns`.
        let mut decoded_target_cols: HashMap<usize, TargetColData> =
            HashMap::with_capacity(spec.target_columns.len());
        for &(pos, _) in &spec.target_columns {
            if decoded_target_cols.contains_key(&pos) {
                continue;
            }
            let (leaves, is_single_non_repeated) = &self.field_leaf_info[pos];
            let all_present = leaves.iter().all(|(id, _)| {
                block_meta.col_metas.contains_key(id) && raw_by_col_id.contains_key(id)
            });
            if !all_present {
                let any_present = leaves
                    .iter()
                    .any(|(id, _)| block_meta.col_metas.contains_key(id));
                if any_present {
                    fallback!();
                }
                decoded_target_cols.insert(
                    pos,
                    TargetColData::Default(self.block_reader.default_value(pos).clone()),
                );
                continue;
            }
            if *is_single_non_repeated {
                let col_id = leaves[0].0;
                let raw = &raw_by_col_id[&col_id];
                let Some(decoded) = decode_touched_pages(
                    &self.block_reader,
                    pos,
                    &self.single_field_levels[pos],
                    col_id,
                    raw,
                    block_meta.compression,
                    &matched_offsets,
                    origin_num_rows,
                )?
                else {
                    fallback!();
                };
                decoded_target_cols.insert(pos, TargetColData::Touched(decoded));
            } else {
                let leaf_chunks: Vec<(ColumnId, Buffer, Compression)> = leaves
                    .iter()
                    .map(|&(id, _)| (id, raw_by_col_id[&id].clone(), block_meta.compression))
                    .collect();
                let full_col = self.block_reader.decode_field_pages_with_levels(
                    pos,
                    &self.single_field_levels[pos],
                    origin_num_rows,
                    &leaf_chunks,
                )?;
                decoded_target_cols.insert(pos, TargetColData::Full(full_col));
            }
        }

        // 4. Evaluate matched clauses on ONLY the matched rows.
        let mut seen_updated: AHashMap<u32, (usize, usize)> =
            AHashMap::with_capacity(matched_offsets.len());
        let mut updates: Vec<DataBlock> = Vec::with_capacity(runs.len());
        for run in &runs {
            if run.is_empty() {
                continue;
            }
            let num_rows = run.num_rows();
            let run_offsets = row_offsets(run, 0);
            let run_sorted_idxs: Vec<u32> =
                run_offsets.iter().map(|o| offset_to_sorted[o]).collect();
            let mut entries = run.columns().to_vec();
            if spec.wrap_row_id {
                entries[0] = entries[0].to_column().wrap_nullable(None).into();
            }
            for &(pos, wrap_nullable) in &spec.target_columns {
                let entry: BlockEntry = match &decoded_target_cols[&pos] {
                    TargetColData::Touched(d) => {
                        let mini_idxs: Vec<u32> = run_sorted_idxs
                            .iter()
                            .map(|&si| d.matched_mini_indices[si as usize])
                            .collect();
                        BlockEntry::Column(d.mini_col.clone()).take(mini_idxs.as_slice())?
                    }
                    TargetColData::Full(c) => {
                        BlockEntry::Column(c.clone()).take(run_offsets.as_slice())?
                    }
                    TargetColData::Default(s) => BlockEntry::new_const_column(
                        self.stored_types[pos].clone(),
                        s.clone(),
                        num_rows,
                    ),
                };
                entries.push(if wrap_nullable {
                    entry.to_column().wrap_nullable(None).into()
                } else {
                    entry
                });
            }

            let MatchedOpsResult {
                delete_row_ids,
                updated,
            } = spec.ops.apply(DataBlock::new(entries, num_rows))?;

            if delete_row_ids.iter().any(|b| !b.is_empty()) {
                fallback!();
            }
            if updated.is_empty() {
                continue;
            }
            let chunk_idx = updates.len();
            for (row_idx, offset) in row_offsets(&updated, 0).into_iter().enumerate() {
                if seen_updated.insert(offset, (chunk_idx, row_idx)).is_some() {
                    return Err(multiple_source_rows_matched());
                }
            }
            let values = spec
                .update_columns
                .iter()
                .map(|(field, _, data_type)| {
                    let entry = updated.get_by_offset(spec.ops.value_position(*field));
                    Ok(cast_column(entry, updated.num_rows(), data_type, &spec.func_ctx)?.into())
                })
                .collect::<Result<Vec<_>>>()?;
            updates.push(DataBlock::new(values, updated.num_rows()));
        }

        if seen_updated.is_empty() {
            return Ok(TurboPatchOutcome::Done(None));
        }

        let mut updated_rows: Vec<(u32, usize, usize)> = seen_updated
            .into_iter()
            .map(|(off, (c, r))| (off, c, r))
            .collect();
        updated_rows.sort_unstable_by_key(|&(off, _, _)| off);
        let updated_rows_count = updated_rows.len() as u64;

        // 5. Identify which assigned columns actually changed on any updated row.
        let mut changed_columns = BTreeSet::new();
        let mut update_pos_to_k: HashMap<usize, usize> =
            HashMap::with_capacity(spec.update_columns.len());
        for (k, (_, pos, _)) in spec.update_columns.iter().enumerate() {
            let Some(target_data) = decoded_target_cols.get(pos) else {
                fallback!();
            };
            let unchanged = updated_rows.iter().all(|&(row_off, chunk_idx, row_idx)| {
                let old_val = match target_data {
                    TargetColData::Touched(d) => {
                        let mini_idx = d.matched_mini_indices[offset_to_sorted[&row_off] as usize];
                        d.mini_col.index(mini_idx as usize)
                    }
                    TargetColData::Full(c) => c.index(row_off as usize),
                    TargetColData::Default(s) => Some(s.as_ref()),
                };
                let new_val = updates[chunk_idx].get_by_offset(k).index(row_idx);
                match (old_val, new_val) {
                    (Some(old), Some(new)) => same_value(old, new),
                    _ => false,
                }
            });
            if !unchanged {
                changed_columns.insert(*pos);
                update_pos_to_k.insert(*pos, k);
            }
        }

        // 6. Stored computed columns may depend on session context (e.g., timezone) even when
        //    their referenced columns are unchanged; always evaluate them via `BlockPatch`.
        if !spec.computed_columns.is_empty() {
            fallback!();
        }

        // 7. Zero-change no-op fast path: no column value actually changed!
        if changed_columns.is_empty() {
            drop((permit, read, old_bloom, upload_permit));
            self.ctx
                .mutation_state()
                .add_mutation_status(MutationStatus {
                    insert_rows: 0,
                    update_rows: updated_rows_count,
                    deleted_rows: 0,
                });
            self.ctx.get_write_progress().incr(&ProgressValues {
                rows: updated_rows_count as usize,
                bytes: 0,
            });
            let logs = MutationLogs {
                entries: vec![MutationLogEntry::DoNothing],
                logical_updated_rows: updated_rows_count,
                logical_deleted_rows: 0,
            };
            return Ok(TurboPatchOutcome::Done(Some(MatchedBlockUploadTask::Log(
                logs,
                BatchCompletion(None),
            ))));
        }

        // 8. Check partition keys and cluster keys.
        let cluster_stats_gen = &self.block_builder.cluster_stats_gen;
        let updated_offsets_only: Vec<u32> = updated_rows.iter().map(|&(off, _, _)| off).collect();
        let updated_sorted_idxs: Vec<u32> = updated_offsets_only
            .iter()
            .map(|o| offset_to_sorted[o])
            .collect();

        // Helper: load a stored column's BEFORE value on `updated_rows` (only touched pages).
        let load_before_on_updated = |col_idx: usize| -> Result<Option<BlockEntry>> {
            if let Some(td) = decoded_target_cols.get(&col_idx) {
                let entry = match td {
                    TargetColData::Touched(d) => {
                        let idxs: Vec<u32> = updated_sorted_idxs
                            .iter()
                            .map(|&si| d.matched_mini_indices[si as usize])
                            .collect();
                        BlockEntry::Column(d.mini_col.clone()).take(idxs.as_slice())?
                    }
                    TargetColData::Full(c) => {
                        BlockEntry::Column(c.clone()).take(updated_offsets_only.as_slice())?
                    }
                    TargetColData::Default(s) => BlockEntry::new_const_column(
                        self.stored_types[col_idx].clone(),
                        s.clone(),
                        updated_rows.len(),
                    ),
                };
                return Ok(Some(entry));
            }
            let (leaves, is_single) = &self.field_leaf_info[col_idx];
            let all_present = leaves.iter().all(|(id, _)| {
                block_meta.col_metas.contains_key(id) && raw_by_col_id.contains_key(id)
            });
            if !all_present {
                return Ok(Some(BlockEntry::new_const_column(
                    self.stored_types[col_idx].clone(),
                    self.block_reader.default_value(col_idx).clone(),
                    updated_rows.len(),
                )));
            }
            if *is_single {
                let col_id = leaves[0].0;
                let Some(d) = decode_touched_pages(
                    &self.block_reader,
                    col_idx,
                    &self.single_field_levels[col_idx],
                    col_id,
                    &raw_by_col_id[&col_id],
                    block_meta.compression,
                    &updated_offsets_only,
                    origin_num_rows,
                )?
                else {
                    return Ok(None);
                };
                Ok(Some(
                    BlockEntry::Column(d.mini_col.clone())
                        .take(d.matched_mini_indices.as_slice())?,
                ))
            } else {
                Ok(None)
            }
        };

        // Helper: load a stored column's AFTER value on `updated_rows`.
        let load_after_on_updated = |col_idx: usize| -> Result<Option<BlockEntry>> {
            if let Some(&k) = update_pos_to_k.get(&col_idx) {
                let patch_src: Vec<RowPtr> = updated_rows
                    .iter()
                    .map(|&(_, chunk_idx, row_idx)| RowPtr {
                        chunk_index: chunk_idx as u32,
                        row_index: row_idx as u32,
                    })
                    .collect();
                let patch_cols: Vec<Column> = updates
                    .iter()
                    .map(|u| u.get_by_offset(k).to_column())
                    .collect();
                let downcast = Column::take_downcast_column_vec(&patch_cols);
                Ok(Some(
                    Column::take_column_vec_indices(
                        &downcast,
                        self.stored_types[col_idx].clone(),
                        &patch_src,
                    )
                    .into(),
                ))
            } else {
                load_before_on_updated(col_idx)
            }
        };

        if !cluster_stats_gen.partition_key_index.is_empty() {
            let Some(origin_partition_stats) = block_meta.partition_stats.as_ref().filter(|p| {
                p.partition_key_id.is_some()
                    && p.partition_key_id == cluster_stats_gen.partition_key_id
            }) else {
                fallback!();
            };
            let partition_cols_touched = cluster_stats_gen
                .partition_key_index
                .iter()
                .any(|idx| changed_columns.contains(idx))
                || cluster_stats_gen.eval_operators.iter().any(|op| match op {
                    BlockOperator::Map { exprs, .. } => exprs
                        .iter()
                        .any(|e| e.column_refs().keys().any(|c| changed_columns.contains(c))),
                    _ => true,
                });
            if partition_cols_touched {
                // Evaluate ONLY the partition expression on updated rows (e.g., same-day
                // `DATE_TRUNC(DAY, ts)` updates stay on the turbo path without falling back!).
                let preserved = partition_keys_preserved_from_slices(
                    cluster_stats_gen,
                    origin_partition_stats,
                    self.stored_schema.num_fields(),
                    updated_rows.len(),
                    &load_after_on_updated,
                )?;
                if !preserved {
                    fallback!();
                }
            }
        }

        let mut turbo_cluster_stats =
            if cluster_stats_gen.matches_origin_cluster_key(block_meta.cluster_stats.as_ref()) {
                block_meta.cluster_stats.clone()
            } else {
                None
            };

        let changed_cluster_positions: Vec<usize> = spec
            .cluster_key_positions
            .iter()
            .copied()
            .filter(|p| changed_columns.contains(p))
            .collect();
        if !changed_cluster_positions.is_empty() {
            let Some(origin_cluster_stats) = block_meta
                .cluster_stats
                .as_ref()
                .filter(|s| cluster_stats_gen.matches_origin_cluster_key(Some(s)))
            else {
                fallback!();
            };
            let changed_cluster = evaluated_cluster_keys_changed_from_slices(
                cluster_stats_gen,
                &changed_cluster_positions,
                self.stored_schema.num_fields(),
                updated_rows.len(),
                |col_idx| {
                    let Some(before_entry) = load_before_on_updated(col_idx)? else {
                        return Ok(None);
                    };
                    let after_entry = if update_pos_to_k.contains_key(&col_idx) {
                        let Some(after) = load_after_on_updated(col_idx)? else {
                            return Ok(None);
                        };
                        after
                    } else {
                        before_entry.clone()
                    };
                    Ok(Some((before_entry, after_entry)))
                },
            )?;
            if changed_cluster {
                // For linear cluster keys (e.g., `CLUSTER BY (pk1, pk2, status, upd_dt)`),
                // check whether updating tie-breaker columns preserves row sort order across
                // the `{r-1, r, r+1}` neighborhood of every updated row.
                let preserved_stats = verify_linear_cluster_order_and_stats(
                    cluster_stats_gen,
                    origin_cluster_stats,
                    self.stored_schema.num_fields(),
                    origin_num_rows,
                    &updated_offsets_only,
                    |col_idx, check_offsets| {
                        let (leaves, is_single) = &self.field_leaf_info[col_idx];
                        let all_present = leaves.iter().all(|(id, _)| {
                            block_meta.col_metas.contains_key(id) && raw_by_col_id.contains_key(id)
                        });
                        let old_at_check: BlockEntry = if !all_present {
                            BlockEntry::new_const_column(
                                self.stored_types[col_idx].clone(),
                                self.block_reader.default_value(col_idx).clone(),
                                check_offsets.len(),
                            )
                        } else if let Some(TargetColData::Full(c)) =
                            decoded_target_cols.get(&col_idx)
                        {
                            BlockEntry::Column(c.clone()).take(check_offsets)?
                        } else if *is_single {
                            let col_id = leaves[0].0;
                            let Some(d) = decode_touched_pages(
                                &self.block_reader,
                                col_idx,
                                &self.single_field_levels[col_idx],
                                col_id,
                                &raw_by_col_id[&col_id],
                                block_meta.compression,
                                check_offsets,
                                origin_num_rows,
                            )?
                            else {
                                return Ok(None);
                            };
                            BlockEntry::Column(d.mini_col.clone())
                                .take(d.matched_mini_indices.as_slice())?
                        } else {
                            return Ok(None);
                        };

                        let Some(&k) = update_pos_to_k.get(&col_idx) else {
                            return Ok(Some(old_at_check));
                        };
                        let mut patch_src = Vec::with_capacity(check_offsets.len());
                        let mut u = 0usize;
                        for (i, &off) in check_offsets.iter().enumerate() {
                            while u < updated_rows.len() && updated_rows[u].0 < off {
                                u += 1;
                            }
                            if u < updated_rows.len() && updated_rows[u].0 == off {
                                patch_src.push(RowPtr {
                                    chunk_index: updated_rows[u].1 as u32 + 1,
                                    row_index: updated_rows[u].2 as u32,
                                });
                            } else {
                                patch_src.push(RowPtr {
                                    chunk_index: 0,
                                    row_index: i as u32,
                                });
                            }
                        }
                        let base = old_at_check.to_column().decode_owned();
                        let patches = updates.iter().map(|upd| upd.get_by_offset(k).to_column());
                        Ok(Some(
                            patch_column(base, patches, &self.stored_types[col_idx], &patch_src)
                                .into(),
                        ))
                    },
                )?;
                let Some(new_stats) = preserved_stats else {
                    fallback!();
                };
                turbo_cluster_stats = Some(new_stats);
            }
        }

        // 9. Determine the set of columns to rebuild: changed columns + columns missing from
        //    old `block_meta.col_metas` (e.g., columns added via `ALTER TABLE ADD COLUMN`).
        let num_fields = self.stored_schema.num_fields();
        let mut rebuild_columns = changed_columns.clone();
        let mut missing_columns = HashSet::new();
        for (pos, (leaves, _)) in self.field_leaf_info.iter().enumerate() {
            let all_present = leaves.iter().all(|(id, _)| {
                block_meta.col_metas.contains_key(id) && raw_by_col_id.contains_key(id)
            });
            if !all_present {
                let any_present = leaves
                    .iter()
                    .any(|(id, _)| block_meta.col_metas.contains_key(id));
                if any_present {
                    fallback!();
                }
                rebuild_columns.insert(pos);
                missing_columns.insert(pos);
            }
        }

        // 10. Prepare passthrough chunks, page-spliced chunks, and full rebuilt entries ONLY for
        //     the columns in `rebuild_columns`.
        let parquet_compression = ParquetCompression::from(block_meta.compression);
        let mut passthrough_leaves =
            HashMap::with_capacity(self.stored_schema.to_leaf_column_ids().len());
        let mut encoded_fields = HashMap::with_capacity(rebuild_columns.len());
        let mut rebuilt_full_entries: HashMap<usize, BlockEntry> =
            HashMap::with_capacity(rebuild_columns.len());
        let mut col_stats = StatisticsOfColumns::with_capacity(block_meta.col_stats.len());
        let mut block_size_delta: i64 = 0;

        // Lazily built full-block `RowPtr` table (only allocated if at least one changed column
        // actually requires a full-column patch).
        let mut full_src_opt: Option<Vec<RowPtr>> = None;

        let mut leaf_offset = 0usize;
        for pos in 0..num_fields {
            let (leaves, is_single_non_repeated) = &self.field_leaf_info[pos];
            let field_leaf_count = leaves.len();

            if !rebuild_columns.contains(&pos) {
                // Unchanged column: zero-copy raw Parquet chunk passthrough + copy col_stats!
                for (j, &(col_id, _)) in leaves.iter().enumerate() {
                    let Some(ColumnMeta::Parquet(single_meta)) = block_meta.col_metas.get(&col_id)
                    else {
                        fallback!();
                    };
                    let Some(raw) = raw_by_col_id.get(&col_id) else {
                        fallback!();
                    };
                    let Some(pre) = passthrough_chunk_from_raw(
                        raw,
                        parquet_compression,
                        single_meta.num_values as i64,
                    ) else {
                        fallback!();
                    };
                    passthrough_leaves.insert(leaf_offset + j, pre);
                    if let Some(stat) = block_meta.col_stats.get(&col_id) {
                        col_stats.insert(col_id, stat.clone());
                    }
                }
                leaf_offset += field_leaf_count;
                continue;
            }

            // Rebuilt column (changed or ADD COLUMN default).
            let is_missing = missing_columns.contains(&pos);
            let needs_full_stats_or_index = is_missing
                || !*is_single_non_repeated
                || self.block_builder.bloom_columns_map.contains_key(&pos)
                || self.block_builder.ndv_columns_map.contains_key(&pos)
                || RangeIndex::supported_type(&self.stored_types[pos]);

            // Try page-level Parquet splicing first when single non-repeated leaf & present in old
            // block (covers ALL changed VARIANT columns AND high-cardinality non-dict VARCHARs!).
            let mut spliced_chunk: Option<(
                databend_storages_common_blocks::PreEncodedColumnChunk,
                i64,
            )> = None;
            if !is_missing
                && *is_single_non_repeated
                && let Some(&k) = update_pos_to_k.get(&pos)
                && let Some(TargetColData::Touched(decoded)) = decoded_target_cols.get(&pos)
            {
                let col_id = leaves[0].0;
                spliced_chunk = splice_changed_column(
                    &raw_by_col_id[&col_id],
                    decoded,
                    &updated_rows,
                    &updates,
                    k,
                    &self.stored_types[pos],
                    &self.arrow_schema.fields()[pos],
                    parquet_compression,
                    &self.non_dict_page_props[pos],
                )?;
            }

            if !needs_full_stats_or_index && let Some((pre, delta)) = spliced_chunk {
                // Huge VARIANT fast path: never decoded untouched pages, never re-compressed
                // untouched pages, no Bloom/HLL/col_stats needed!
                passthrough_leaves.insert(leaf_offset, pre);
                block_size_delta += delta;
                leaf_offset += field_leaf_count;
                continue;
            }

            // Decode/construct full column ONLY for this changed column.
            let old_full_entry: BlockEntry = if is_missing {
                BlockEntry::new_const_column(
                    self.stored_types[pos].clone(),
                    self.block_reader.default_value(pos).clone(),
                    origin_num_rows,
                )
            } else if let Some(TargetColData::Full(col)) = decoded_target_cols.remove(&pos) {
                BlockEntry::Column(col)
            } else {
                let leaf_chunks: Vec<(ColumnId, Buffer, Compression)> = leaves
                    .iter()
                    .map(|&(id, _)| (id, raw_by_col_id[&id].clone(), block_meta.compression))
                    .collect();
                BlockEntry::Column(self.block_reader.decode_field_pages_with_levels(
                    pos,
                    &self.single_field_levels[pos],
                    origin_num_rows,
                    &leaf_chunks,
                )?)
            };

            let new_full_entry: BlockEntry = if let Some(&k) = update_pos_to_k.get(&pos) {
                let full_src = full_src_opt.get_or_insert_with(|| {
                    let mut src: Vec<RowPtr> = (0..origin_num_rows as u32)
                        .map(|row_index| RowPtr {
                            chunk_index: 0,
                            row_index,
                        })
                        .collect();
                    for &(row_off, chunk_idx, row_idx) in &updated_rows {
                        src[row_off as usize] = RowPtr {
                            chunk_index: chunk_idx as u32 + 1,
                            row_index: row_idx as u32,
                        };
                    }
                    src
                });
                let old_mem = if is_missing {
                    0i64
                } else {
                    old_full_entry.value().memory_size(false) as i64
                };
                let base = old_full_entry.to_column().decode_owned();
                let patches = updates.iter().map(|u| u.get_by_offset(k).to_column());
                let patched = patch_column(base, patches, &self.stored_types[pos], full_src);
                block_size_delta += patched.memory_size(false) as i64 - old_mem;
                BlockEntry::Column(patched)
            } else {
                // Missing (ADD COLUMN) column that wasn't updated: keep Const default!
                block_size_delta += old_full_entry.value().memory_size(false) as i64;
                old_full_entry
            };

            // If we already page-spliced this changed non-dict column (e.g. high-cardinality
            // VARCHAR title/permalink/metadata), still use the spliced Parquet chunk to skip
            // ZSTD re-compression on untouched pages!
            if let Some((pre, _)) = spliced_chunk {
                passthrough_leaves.insert(leaf_offset, pre);
            } else {
                encoded_fields.insert(pos, new_full_entry.clone());
            }
            rebuilt_full_entries.insert(pos, new_full_entry);
            leaf_offset += field_leaf_count;
        }

        // 11. Generate fresh locations for the replacement block & Bloom index.
        let (block_location, block_id) = self
            .block_builder
            .meta_locations
            .gen_block_location(self.block_builder.table_meta_timestamps);
        let bloom_location = self
            .block_builder
            .meta_locations
            .block_bloom_index_location(&block_id);

        // 12. Incrementally splice `.bf` Bloom filter (0-copy for unchanged cols, build only changed).
        let Some(spliced_bloom) = splice_bloom_index(
            old_bloom,
            block_meta.bloom_filter_index_location.is_some(),
            &self.block_builder.bloom_columns_map,
            &rebuild_columns,
            &rebuilt_full_entries,
            origin_num_rows,
            self.ctx.get_function_context()?,
            self.block_builder.write_settings.bloom_index_type,
            bloom_location,
        )?
        else {
            fallback!();
        };
        let pending_bloom = spliced_bloom.pending;
        let mut column_distinct_count = spliced_bloom.column_distinct_count;

        // 13. Build HLL sketches ONLY for `rebuild_columns ∩ ndv_columns_map` (unchanged cols'
        //     HLLs are inherited from the old segment in `TableMutationAggregator`).
        let mut sub_ndv_map = BTreeMap::new();
        let mut sub_ndv_entries = Vec::new();
        for (&field_idx, field) in &self.block_builder.ndv_columns_map {
            if rebuild_columns.contains(&field_idx)
                && let Some(entry) = rebuilt_full_entries.get(&field_idx)
            {
                let local_idx = sub_ndv_entries.len();
                sub_ndv_map.insert(local_idx, field.clone());
                sub_ndv_entries.push(entry.clone());
            }
        }
        let column_hlls = if !sub_ndv_map.is_empty() {
            let sub_ndv_block = DataBlock::new(sub_ndv_entries, origin_num_rows);
            let mut stats_builder = BlockStatsBuilder::new(&sub_ndv_map, None, None)?;
            stats_builder.add_block(&sub_ndv_block)?;
            let block_stats = stats_builder.finalize_with_top_n()?;
            let hlls = block_stats.and_then(|s| (!s.hll.is_empty()).then_some(s.hll));
            if let Some(hlls) = &hlls {
                for (key, val) in hlls {
                    if let Entry::Vacant(entry) = column_distinct_count.entry(*key) {
                        entry.insert(val.count());
                    }
                }
            }
            hlls.map(|hlls| {
                if self.block_builder.serialize_hll {
                    encode_column_hll(&hlls).map(BlockHLLState::Serialized)
                } else {
                    Ok(BlockHLLState::Deserialized(hlls))
                }
            })
            .transpose()?
        } else {
            None
        };

        // 14. Compute `ColumnStatistics` ONLY for `rebuild_columns` (unchanged copied above).
        // Use `stored_schema.project(...)` so original `ColumnId`s are preserved!
        let mut sub_stat_positions = Vec::new();
        let mut sub_stat_entries = Vec::new();
        for &pos in &rebuild_columns {
            if let Some(entry) = rebuilt_full_entries.get(&pos) {
                sub_stat_positions.push(pos);
                sub_stat_entries.push(entry.clone());
            }
        }
        if !sub_stat_positions.is_empty() {
            let sub_schema = Arc::new(self.stored_schema.project(&sub_stat_positions));
            let sub_block = DataBlock::new(sub_stat_entries, origin_num_rows);
            let new_stats = gen_columns_statistics(
                &sub_block,
                Some(column_distinct_count),
                &sub_schema,
                &self.block_builder.write_settings.col_stats_truncate_lens,
                HashMap::new(),
            )?;
            col_stats.extend(new_stats);
        }

        // 15. Assemble the replacement single-row-group Parquet file zero-copy.
        let ws = &self.block_builder.write_settings;
        let out_props = Arc::new(build_parquet_writer_properties(
            ws.table_compression,
            ws.enable_parquet_dictionary,
            Some(&col_stats),
            None,
            origin_num_rows,
            &self.stored_schema,
            ws.data_page_rows,
            ws.data_page_bytes,
            ws.string_dictionary_page_size,
        ));
        let SerializedParquet { payload, metadata } = assemble_parquet_with_passthrough(
            &self.arrow_schema,
            out_props,
            origin_num_rows,
            passthrough_leaves,
            encoded_fields,
        )?;
        // Release prefetch permit and intermediate decode structures before upload.
        drop((
            permit,
            read,
            raw_by_col_id,
            decoded_target_cols,
            rebuilt_full_entries,
        ));

        let col_metas = column_parquet_metas(&metadata, &self.stored_schema)?;
        let buffer = Buffer::from(payload);
        let new_block_size = (block_meta.block_size as i64 + block_size_delta).max(1) as u64;

        let cluster_stats = turbo_cluster_stats;
        let partition_stats = if cluster_stats_gen.partition_key_index.is_empty() {
            None
        } else {
            block_meta.partition_stats.clone()
        };

        let block_indexes = PendingBlockIndexOutput {
            bloom: pending_bloom,
            ..Default::default()
        };
        let new_block_meta = BlockMeta {
            row_count: origin_num_rows as u64,
            block_size: new_block_size,
            file_size: buffer.len() as u64,
            col_stats,
            col_metas,
            cluster_stats,
            partition_stats,
            location: block_location,
            bloom_filter_index_location: block_indexes
                .bloom
                .as_ref()
                .map(|v| v.file.location.clone()),
            bloom_filter_index_size: block_indexes
                .bloom
                .as_ref()
                .map(|v| v.file.size())
                .unwrap_or_default(),
            ngram_filter_index_size: None,
            vector_index_size: None,
            vector_index_location: None,
            vector_index_metas: Some(Vec::new()),
            spatial_index_size: None,
            spatial_index_location: None,
            spatial_stats: None,
            vector_stats: None,
            packed_vector_stats: None,
            compression: ws.table_compression.into(),
            inverted_index_size: None,
            inverted_index_metas: Some(Vec::new()),
            virtual_path_statistics: None,
            column_groups: Vec::new(),
            virtual_block_meta: None,
            create_on: Some(Utc::now()),
        };

        let serialized = BlockSerialization {
            block_raw_data: buffer,
            block_meta: new_block_meta,
            block_indexes,
            virtual_column_state: None,
            path_statistics: None,
            column_hlls,
            column_top_n: None,
        };

        self.ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows: 0,
                update_rows: updated_rows_count,
                deleted_rows: 0,
            });

        Ok(TurboPatchOutcome::Done(Some(
            MatchedBlockUploadTask::Upload(
                Box::new((
                    self.upload_operator.clone(),
                    index.clone(),
                    serialized,
                    origin_num_rows,
                    (updated_rows_count, 0),
                    Some(upload_permit),
                    self.concurrent_upload,
                    Some(self.ctx.get_write_progress()),
                    true,
                )),
                BatchCompletion(None),
            ),
        )))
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
            mut runs,
            mut read,
            old_bloom,
            mut permit,
        } = task;
        let mut upload_permit = upload_permit;

        if self.can_turbo_block(&block_meta) {
            match self.try_patch_turbo(
                &index,
                &block_meta,
                runs,
                read,
                old_bloom,
                permit,
                spec,
                upload_permit,
            )? {
                TurboPatchOutcome::Done(res) => return Ok(res),
                TurboPatchOutcome::Fallback {
                    runs: r,
                    read: rd,
                    permit: p,
                    upload_permit: up,
                } => {
                    runs = r;
                    read = rd;
                    permit = p;
                    upload_permit = up;
                }
            }
        }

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
