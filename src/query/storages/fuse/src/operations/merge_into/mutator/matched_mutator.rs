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

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use ahash::AHashMap;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::build_origin_block_row_num;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::plan::split_row_id;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::DataType;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NumberDataType;
use databend_common_metrics::storage::*;
use databend_common_sql::StreamContext;
use databend_common_storage::MutationStatus;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use itertools::Itertools;
use log::info;
use opendal::Operator;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::BlockSerialization;
use crate::io::BlockWriter;
use crate::io::FuseCaches;
use crate::io::SegmentCache;
use crate::io::SegmentInfoReader;
use crate::io::TableFileOwner;
use crate::io::WriteSettings;
use crate::operations::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::merge_into::processors::RowIdKind;
use crate::operations::mutation::BlockIndex;
use crate::operations::mutation::SegmentIndex;

const MAX_MATCHED_BLOCK_PREFETCH_WORKERS: usize = 32;
const MAX_MATCHED_BLOCK_UPLOAD_WORKERS: usize = 64;

// Full-block CoW rewrites read every column in the block. Coalescing contiguous column
// chunks up to 32 MiB (and bridging tiny <= 256 KiB cached-column gaps) turns ~35 tiny
// 512 KiB S3 Range GETs per wide block into a single Range GET without re-reading large
// cached columns.
const COW_FULL_BLOCK_MIN_MAX_RANGE_BYTES: u64 = 32 * 1024 * 1024;
const COW_FULL_BLOCK_MIN_MAX_GAP_BYTES: u64 = 256 * 1024;

const BUDGET_UNIT_BYTES: u64 = 1024;
const MIN_PREFETCH_BUDGET_BYTES: u64 = 64 * 1024 * 1024;
const MAX_PREFETCH_BUDGET_BYTES: u64 = 512 * 1024 * 1024;
const PREFETCH_BUDGET_PER_WORKER_BYTES: u64 = 16 * 1024 * 1024;
const MIN_UPLOAD_BUDGET_BYTES: u64 = 128 * 1024 * 1024;
const MAX_UPLOAD_BUDGET_BYTES: u64 = 1024 * 1024 * 1024;
const UPLOAD_BUDGET_PER_WORKER_BYTES: u64 = 16 * 1024 * 1024;

pub fn compute_matched_prefetch_width(max_threads: usize, max_io_requests: usize) -> usize {
    let worker_width = max_threads.max(1);
    worker_width
        .saturating_mul(2)
        .min(max_io_requests.max(worker_width))
        .min(MAX_MATCHED_BLOCK_PREFETCH_WORKERS)
        .max(worker_width)
}

pub fn compute_matched_upload_width(max_threads: usize, max_io_requests: usize) -> usize {
    let worker_width = max_threads.max(1);
    worker_width
        .saturating_mul(4)
        .min(max_io_requests.max(worker_width))
        .min(MAX_MATCHED_BLOCK_UPLOAD_WORKERS)
        .max(worker_width)
}

fn compute_prefetch_budget_bytes(prefetch_width: usize) -> u64 {
    (prefetch_width as u64)
        .saturating_mul(PREFETCH_BUDGET_PER_WORKER_BYTES)
        .clamp(MIN_PREFETCH_BUDGET_BYTES, MAX_PREFETCH_BUDGET_BYTES)
}

fn compute_upload_budget_bytes(upload_width: usize) -> u64 {
    (upload_width as u64)
        .saturating_mul(UPLOAD_BUDGET_PER_WORKER_BYTES)
        .clamp(MIN_UPLOAD_BUDGET_BYTES, MAX_UPLOAD_BUDGET_BYTES)
}

fn coalesce_cow_full_block_read_settings(mut read_settings: ReadSettings) -> ReadSettings {
    read_settings.max_range_size = read_settings
        .max_range_size
        .max(COW_FULL_BLOCK_MIN_MAX_RANGE_BYTES);
    read_settings.max_gap_size = read_settings
        .max_gap_size
        .max(COW_FULL_BLOCK_MIN_MAX_GAP_BYTES);
    read_settings
}

/// Bounded memory-permit pool shared across stages of the CoW rewrite pipeline.
/// Requests larger than the budget are clamped to `capacity_units` so a single oversized
/// block can still make forward progress without deadlocking.
#[derive(Clone)]
pub(crate) struct ByteBudget {
    semaphore: Arc<Semaphore>,
    capacity_units: u32,
}

pub(crate) struct ByteBudgetPermit {
    _permit: OwnedSemaphorePermit,
}

impl ByteBudget {
    pub(crate) fn new(capacity_bytes: u64) -> Self {
        let capacity_units = capacity_bytes
            .div_ceil(BUDGET_UNIT_BYTES)
            .clamp(1, u32::MAX as u64) as u32;
        Self {
            semaphore: Arc::new(Semaphore::new(capacity_units as usize)),
            capacity_units,
        }
    }

    fn units_for(&self, bytes: u64) -> u32 {
        bytes
            .div_ceil(BUDGET_UNIT_BYTES)
            .clamp(1, self.capacity_units as u64) as u32
    }

    pub(crate) fn try_acquire(&self, bytes: u64) -> Option<ByteBudgetPermit> {
        let units = self.units_for(bytes);
        self.semaphore
            .clone()
            .try_acquire_many_owned(units)
            .ok()
            .map(|permit| ByteBudgetPermit { _permit: permit })
    }

    pub(crate) async fn acquire(&self, bytes: u64) -> Result<ByteBudgetPermit> {
        let units = self.units_for(bytes);
        let permit = self
            .semaphore
            .clone()
            .acquire_many_owned(units)
            .await
            .map_err(|e| {
                ErrorCode::Internal(format!("matched block byte budget semaphore closed: {e}"))
            })?;
        Ok(ByteBudgetPermit { _permit: permit })
    }

    #[cfg(test)]
    pub(crate) fn available_units(&self) -> usize {
        self.semaphore.available_permits()
    }

    #[cfg(test)]
    pub(crate) fn capacity_units(&self) -> u32 {
        self.capacity_units
    }
}

pub(crate) struct AggregationContext {
    write_settings: WriteSettings,
    read_settings: ReadSettings,
    block_builder: BlockBuilder,
    block_reader: Arc<BlockReader>,
    stream_ctx: Option<StreamContext>,
    prefetch_budget: ByteBudget,
    upload_budget: ByteBudget,
}

type UpdateOffset = HashSet<usize>;
type DeleteOffset = HashSet<usize>;

fn take_mutation_offsets(
    offsets: &mut HashMap<u64, (UpdateOffset, DeleteOffset)>,
) -> Result<HashMap<u64, (UpdateOffset, DeleteOffset)>> {
    // Validate the entire batch before transferring ownership to block tasks.
    for (updates, deletes) in offsets.values() {
        if !updates.is_disjoint(deletes) {
            return Err(ErrorCode::MultipleSourceRowsMatched(
                "multi rows from source match one and the same row in the target_table multi times",
            ));
        }
    }
    Ok(std::mem::take(offsets))
}

fn validate_matched_mutation_log(
    target_build_optimization: bool,
    logs: &MutationLogs,
) -> Result<()> {
    if !target_build_optimization || !logs.entries.is_empty() || logs.logical_deleted_rows != 0 {
        return Err(ErrorCode::Internal(
            "unexpected mutation log in matched aggregator",
        ));
    }
    Ok(())
}

fn is_full_block_deleted(
    stream_ctx: &Option<StreamContext>,
    block_meta: &BlockMeta,
    modified_offsets: &HashSet<usize>,
) -> bool {
    stream_ctx.is_none()
        && block_meta.row_count > 0
        && modified_offsets.len() as u64 == block_meta.row_count
        && modified_offsets
            .iter()
            .all(|&row| (row as u64) < block_meta.row_count)
}

fn build_surviving_row_bitmap(
    origin_num_rows: usize,
    modified_offsets: &HashSet<usize>,
) -> MutableBitmap {
    let mut bitmap = MutableBitmap::from_len_set(origin_num_rows);
    for &row in modified_offsets {
        if row < origin_num_rows {
            bitmap.set(row, false);
        }
    }
    bitmap
}

async fn write_down_block_concurrent(
    dal: &Operator,
    serialized: BlockSerialization,
) -> Result<ExtendedBlockMeta> {
    let BlockSerialization {
        block_raw_data,
        block_meta,
        block_indexes,
        virtual_column_state,
        path_statistics,
        column_hlls,
        column_top_n,
    } = serialized;
    let block_location = block_meta.location.0.clone();

    let draft_virtual_block_meta = match (
        virtual_column_state
            .as_ref()
            .and_then(|state| state.draft_virtual_block_meta.virtual_columns.clone()),
        path_statistics,
    ) {
        (None, None) => None,
        (virtual_columns, path_statistics) => Some(DraftVirtualBlockMeta {
            virtual_columns,
            path_statistics,
        }),
    };
    let extended_block_meta = ExtendedBlockMeta {
        block_meta,
        draft_virtual_block_meta,
        column_hlls,
        column_top_n,
    };

    // Upload the Parquet block, Bloom/other block indexes, and virtual column state
    // concurrently so Bloom `.bf` PUT RTTs never serialize behind the `.parquet` PUT.
    tokio::try_join!(
        BlockWriter::write_down_data_block(dal, block_raw_data, &block_location),
        BlockWriter::write_down_block_indexes(dal, block_indexes),
        BlockWriter::write_down_virtual_column_state(dal, virtual_column_state),
    )?;

    Ok(extended_block_meta)
}

#[cfg_attr(test, allow(dead_code))]
pub(crate) struct MatchedMutationBatch {
    remaining: AtomicUsize,
    started: Instant,
}

impl MatchedMutationBatch {
    fn new(tasks: usize, started: Instant) -> Arc<Self> {
        Arc::new(Self {
            remaining: AtomicUsize::new(tasks),
            started,
        })
    }

    pub(crate) fn complete(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            metrics_inc_merge_into_apply_milliseconds(self.started.elapsed().as_millis() as u64);
        }
    }
}

pub(crate) struct BatchCompletion(Option<Arc<MatchedMutationBatch>>);

impl BatchCompletion {
    pub(crate) fn complete(mut self) {
        if let Some(batch) = self.0.take() {
            batch.complete();
        }
    }
}

enum MatchedBlockMutationKind {
    Apply {
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        modified_offsets: HashSet<usize>,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    },
    Log {
        entry: MutationLogEntry,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    },
}

pub(crate) struct MatchedBlockMutationTask {
    context: Arc<AggregationContext>,
    kind: MatchedBlockMutationKind,
    batch: Arc<MatchedMutationBatch>,
}

impl Debug for MatchedBlockMutationTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MatchedBlockMutationTask").finish()
    }
}

local_block_meta_serde!(MatchedBlockMutationTask);

#[typetag::serde(name = "matched_block_mutation_task")]
impl BlockMetaInfo for MatchedBlockMutationTask {}

enum MatchedBlockPrefetchedKind {
    Log {
        entry: MutationLogEntry,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    },
    Apply {
        context: Arc<AggregationContext>,
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        modified_offsets: HashSet<usize>,
        read_result: BlockReadResult,
        prefetch_permit: ByteBudgetPermit,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    },
}

pub(crate) struct MatchedBlockPrefetchedTask {
    kind: MatchedBlockPrefetchedKind,
    completion: BatchCompletion,
}

impl Debug for MatchedBlockPrefetchedTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MatchedBlockPrefetchedTask").finish()
    }
}

local_block_meta_serde!(MatchedBlockPrefetchedTask);

#[typetag::serde(name = "matched_block_prefetched_task")]
impl BlockMetaInfo for MatchedBlockPrefetchedTask {}

enum MatchedBlockUploadKind {
    Log {
        entry: MutationLogEntry,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    },
    Upload {
        dal: Operator,
        index: BlockMetaIndex,
        serialized: BlockSerialization,
        origin_num_rows: usize,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
        _upload_permit: Option<ByteBudgetPermit>,
    },
}

pub(crate) struct MatchedBlockUploadTask {
    kind: MatchedBlockUploadKind,
    completion: BatchCompletion,
}

impl Debug for MatchedBlockUploadTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MatchedBlockUploadTask").finish()
    }
}

local_block_meta_serde!(MatchedBlockUploadTask);

#[typetag::serde(name = "matched_block_upload_task")]
impl BlockMetaInfo for MatchedBlockUploadTask {}

impl MatchedBlockMutationTask {
    pub(crate) fn try_from(data: DataBlock) -> Result<Self> {
        let meta = data
            .get_owned_meta()
            .ok_or_else(|| ErrorCode::Internal("matched block mutation task has no metadata"))?;
        Self::downcast_from(meta).ok_or_else(|| {
            ErrorCode::Internal("matched block mutation task metadata has unexpected type")
        })
    }

    /// Resolves tasks that require no storage I/O (precomputed log entries or blocks whose
    /// rows are 100% modified without change tracking) without scheduling an async hop.
    pub(crate) fn try_take_without_io(
        self,
    ) -> std::result::Result<MatchedBlockPrefetchedTask, Self> {
        match &self.kind {
            MatchedBlockMutationKind::Log { .. } => {
                let Self { kind, batch, .. } = self;
                let MatchedBlockMutationKind::Log {
                    entry,
                    logical_updated_rows,
                    logical_deleted_rows,
                } = kind
                else {
                    unreachable!()
                };
                Ok(MatchedBlockPrefetchedTask {
                    kind: MatchedBlockPrefetchedKind::Log {
                        entry,
                        logical_updated_rows,
                        logical_deleted_rows,
                    },
                    completion: BatchCompletion(Some(batch)),
                })
            }
            MatchedBlockMutationKind::Apply {
                block_meta,
                modified_offsets,
                ..
            } if is_full_block_deleted(&self.context.stream_ctx, block_meta, modified_offsets) => {
                let Self { kind, batch, .. } = self;
                let MatchedBlockMutationKind::Apply {
                    index,
                    block_meta,
                    logical_updated_rows,
                    logical_deleted_rows,
                    ..
                } = kind
                else {
                    unreachable!()
                };
                info!(
                    "[MERGE-INTO] Applying update and delete operations to segment_idx={}, block_idx={} (full block deleted)",
                    index.segment_idx, index.block_idx
                );
                metrics_inc_merge_into_deleted_blocks_counter(1);
                metrics_inc_merge_into_deleted_blocks_rows_counter(block_meta.row_count as u32);
                Ok(MatchedBlockPrefetchedTask {
                    kind: MatchedBlockPrefetchedKind::Log {
                        entry: MutationLogEntry::DeletedBlock { index },
                        logical_updated_rows,
                        logical_deleted_rows,
                    },
                    completion: BatchCompletion(Some(batch)),
                })
            }
            MatchedBlockMutationKind::Apply { .. } => Err(self),
        }
    }

    /// Stage 1: Acquires a bounded read-ahead memory permit and fetches compressed block
    /// column chunks asynchronously with coalesced full-block Range GETs.
    #[async_backtrace::framed]
    pub(crate) async fn prefetch(self) -> Result<MatchedBlockPrefetchedTask> {
        let task = match self.try_take_without_io() {
            Ok(prefetched) => return Ok(prefetched),
            Err(task) => task,
        };
        let completion = BatchCompletion(Some(task.batch));
        let MatchedBlockMutationKind::Apply {
            index,
            block_meta,
            modified_offsets,
            logical_updated_rows,
            logical_deleted_rows,
        } = task.kind
        else {
            unreachable!()
        };

        let prefetch_permit = task
            .context
            .prefetch_budget
            .acquire(block_meta.file_size)
            .await?;
        let read_result = task
            .context
            .block_reader
            .read_files_by_merge_io(&task.context.read_settings, &block_meta.data_files(), &None)
            .await?;

        Ok(MatchedBlockPrefetchedTask {
            kind: MatchedBlockPrefetchedKind::Apply {
                context: task.context,
                index,
                block_meta,
                modified_offsets,
                read_result,
                prefetch_permit,
                logical_updated_rows,
                logical_deleted_rows,
            },
            completion,
        })
    }
}

impl MatchedBlockPrefetchedTask {
    pub(crate) fn try_from(data: DataBlock) -> Result<Self> {
        let meta = data
            .get_owned_meta()
            .ok_or_else(|| ErrorCode::Internal("matched block prefetched task has no metadata"))?;
        Self::downcast_from(meta).ok_or_else(|| {
            ErrorCode::Internal("matched block prefetched task metadata has unexpected type")
        })
    }

    pub(crate) fn try_into_log_upload_task(
        self,
    ) -> std::result::Result<MatchedBlockUploadTask, Self> {
        match self.kind {
            MatchedBlockPrefetchedKind::Log {
                entry,
                logical_updated_rows,
                logical_deleted_rows,
            } => Ok(MatchedBlockUploadTask {
                kind: MatchedBlockUploadKind::Log {
                    entry,
                    logical_updated_rows,
                    logical_deleted_rows,
                },
                completion: self.completion,
            }),
            MatchedBlockPrefetchedKind::Apply { .. } => Err(self),
        }
    }

    fn estimated_upload_bytes(&self) -> Option<(ByteBudget, u64)> {
        match &self.kind {
            MatchedBlockPrefetchedKind::Log { .. } => None,
            MatchedBlockPrefetchedKind::Apply {
                context,
                block_meta,
                ..
            } => Some((
                context.upload_budget.clone(),
                block_meta
                    .file_size
                    .saturating_add(block_meta.bloom_filter_index_size),
            )),
        }
    }

    pub(crate) fn try_acquire_upload_budget(&self) -> Option<ByteBudgetPermit> {
        let (budget, bytes) = self.estimated_upload_bytes()?;
        budget.try_acquire(bytes)
    }

    pub(crate) async fn acquire_upload_budget(&self) -> Result<Option<ByteBudgetPermit>> {
        let Some((budget, bytes)) = self.estimated_upload_bytes() else {
            return Ok(None);
        };
        budget.acquire(bytes).await.map(Some)
    }

    /// Stage 2: Decodes the prefetched compressed chunks synchronously on a CPU worker
    /// thread (immediately releasing the compressed read buffer and prefetch permit),
    /// filters surviving rows, and encodes the replacement Parquet + Bloom index buffers.
    pub(crate) fn build_upload_task(
        self,
        upload_permit: Option<ByteBudgetPermit>,
    ) -> Result<MatchedBlockUploadTask> {
        let completion = self.completion;
        let kind = match self.kind {
            MatchedBlockPrefetchedKind::Log {
                entry,
                logical_updated_rows,
                logical_deleted_rows,
            } => {
                drop(upload_permit);
                MatchedBlockUploadKind::Log {
                    entry,
                    logical_updated_rows,
                    logical_deleted_rows,
                }
            }
            MatchedBlockPrefetchedKind::Apply {
                context,
                index,
                block_meta,
                modified_offsets,
                read_result,
                prefetch_permit,
                logical_updated_rows,
                logical_deleted_rows,
            } => {
                info!(
                    "[MERGE-INTO] Applying update and delete operations to segment_idx={}, block_idx={}",
                    index.segment_idx, index.block_idx
                );
                let mut origin_data_block = {
                    let _prefetch_permit = prefetch_permit;
                    let column_chunks = read_result.columns_chunks()?;
                    context.block_reader.deserialize_files(
                        block_meta.row_count as usize,
                        &block_meta.data_files(),
                        column_chunks,
                        &context.write_settings.storage_format,
                    )?
                };
                let origin_num_rows = origin_data_block.num_rows();
                if context.stream_ctx.is_some() {
                    origin_data_block.add_entry(build_origin_block_row_num(origin_num_rows));
                }

                let bitmap = build_surviving_row_bitmap(origin_num_rows, &modified_offsets);
                let mut res_block = origin_data_block.filter_with_bitmap(&bitmap.into())?;

                if res_block.is_empty() {
                    drop(upload_permit);
                    metrics_inc_merge_into_deleted_blocks_counter(1);
                    metrics_inc_merge_into_deleted_blocks_rows_counter(origin_num_rows as u32);
                    MatchedBlockUploadKind::Log {
                        entry: MutationLogEntry::DeletedBlock { index },
                        logical_updated_rows,
                        logical_deleted_rows,
                    }
                } else {
                    if let Some(stream_ctx) = &context.stream_ctx {
                        let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0)?;
                        res_block = stream_ctx.apply(res_block, &stream_meta)?;
                    }
                    let origin_stats = block_meta.cluster_stats.clone();
                    let serialized =
                        context.block_builder.build(res_block, |block, generator| {
                            let state =
                                generator.gen_with_origin_stats(block, origin_stats.clone())?;
                            info!(
                                "[MERGE-INTO] Serializing block with cluster stats: {:?}",
                                state.cluster_stats
                            );
                            Ok(state)
                        })?;
                    MatchedBlockUploadKind::Upload {
                        dal: context.block_reader.operator(),
                        index,
                        serialized,
                        origin_num_rows,
                        logical_updated_rows,
                        logical_deleted_rows,
                        _upload_permit: upload_permit,
                    }
                }
            }
        };
        Ok(MatchedBlockUploadTask { kind, completion })
    }
}

impl MatchedBlockUploadTask {
    pub(crate) fn try_from(data: DataBlock) -> Result<Self> {
        let meta = data
            .get_owned_meta()
            .ok_or_else(|| ErrorCode::Internal("matched block upload task has no metadata"))?;
        Self::downcast_from(meta).ok_or_else(|| {
            ErrorCode::Internal("matched block upload task metadata has unexpected type")
        })
    }

    pub(crate) fn try_take_log(self) -> std::result::Result<(MutationLogs, BatchCompletion), Self> {
        match self.kind {
            MatchedBlockUploadKind::Log {
                entry,
                logical_updated_rows,
                logical_deleted_rows,
            } => Ok((
                MutationLogs {
                    entries: vec![entry],
                    logical_updated_rows,
                    logical_deleted_rows,
                },
                self.completion,
            )),
            MatchedBlockUploadKind::Upload { .. } => Err(self),
        }
    }

    /// Stage 3: Uploads the replacement `.parquet` block and its `.bf` Bloom / auxiliary
    /// indexes concurrently on the high-concurrency async upload worker pool.
    #[async_backtrace::framed]
    pub(crate) async fn write_down(self) -> Result<(MutationLogs, BatchCompletion)> {
        let task = match self.try_take_log() {
            Ok(ready) => return Ok(ready),
            Err(task) => task,
        };
        let completion = task.completion;
        let MatchedBlockUploadKind::Upload {
            dal,
            index,
            serialized,
            origin_num_rows,
            logical_updated_rows,
            logical_deleted_rows,
            _upload_permit,
        } = task.kind
        else {
            unreachable!()
        };
        let extended_block_meta = write_down_block_concurrent(&dal, serialized).await?;
        drop(_upload_permit);
        metrics_inc_merge_into_replace_blocks_counter(1);
        metrics_inc_merge_into_replace_blocks_rows_counter(origin_num_rows as u32);
        Ok((
            MutationLogs {
                entries: vec![MutationLogEntry::ReplacedBlock {
                    index,
                    block_meta: Arc::new(extended_block_meta),
                }],
                logical_updated_rows,
                logical_deleted_rows,
            },
            completion,
        ))
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_test_upload(
        dal: Operator,
        index: BlockMetaIndex,
        serialized: BlockSerialization,
        origin_num_rows: usize,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
        upload_permit: Option<ByteBudgetPermit>,
        batch: Arc<MatchedMutationBatch>,
    ) -> Self {
        Self {
            kind: MatchedBlockUploadKind::Upload {
                dal,
                index,
                serialized,
                origin_num_rows,
                logical_updated_rows,
                logical_deleted_rows,
                _upload_permit: upload_permit,
            },
            completion: BatchCompletion(Some(batch)),
        }
    }
}

#[cfg(test)]
impl MatchedMutationBatch {
    pub(crate) fn new_for_test(tasks: usize) -> Arc<Self> {
        Self::new(tasks, Instant::now())
    }

    pub(crate) fn remaining_for_test(&self) -> usize {
        self.remaining.load(Ordering::Acquire)
    }
}

#[cfg(test)]
impl MatchedBlockPrefetchedTask {
    pub(crate) fn new_test_log(
        entry: MutationLogEntry,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
        batch: Arc<MatchedMutationBatch>,
    ) -> Self {
        Self {
            kind: MatchedBlockPrefetchedKind::Log {
                entry,
                logical_updated_rows,
                logical_deleted_rows,
            },
            completion: BatchCompletion(Some(batch)),
        }
    }
}

pub struct MatchedAggregatorConfig {
    ctx: Arc<dyn TableContext>,
    file_owner: Arc<TableFileOwner>,
    segment_cache: SegmentCache,
    segment_reader: SegmentInfoReader,
    aggregation_ctx: Arc<AggregationContext>,
}

impl MatchedAggregatorConfig {
    pub fn try_create(table: &FuseTable, block_builder: BlockBuilder) -> Result<Self> {
        let ctx = block_builder.ctx.clone();
        let target_table_schema =
            Arc::new(table.schema_with_stream().remove_virtual_computed_fields());
        let data_accessor = table.get_operator();
        let write_settings = table.get_write_settings();
        let read_settings = coalesce_cow_full_block_read_settings(ReadSettings::from_ctx(&ctx)?);
        let settings = ctx.get_settings();
        let max_threads = settings.get_max_threads()? as usize;
        let max_io_requests = settings.get_max_storage_io_requests()? as usize;
        let prefetch_width = compute_matched_prefetch_width(max_threads, max_io_requests);
        let upload_width = compute_matched_upload_width(max_threads, max_io_requests);
        let prefetch_budget = ByteBudget::new(compute_prefetch_budget_bytes(prefetch_width));
        let upload_budget = ByteBudget::new(compute_upload_budget_bytes(upload_width));
        let segment_reader =
            SegmentInfoReader::new(data_accessor.clone(), target_table_schema.clone());
        let projection = Projection::Columns((0..target_table_schema.num_fields()).collect_vec());
        let file_owner = table.file_owner();
        let block_reader = BlockReader::create(
            ctx.clone(),
            file_owner.clone(),
            data_accessor,
            target_table_schema.clone(),
            projection,
            CachePolicy::READ_ONLY,
        )?;
        let stream_ctx = if table.change_tracking_enabled() {
            Some(StreamContext::try_create(
                ctx.get_function_context()?,
                target_table_schema,
                table.get_table_info().ident.seq,
                true,
                false,
            )?)
        } else {
            None
        };
        Ok(Self {
            file_owner,
            segment_cache: FuseCaches::instance()
                .segments
                .with_policy(ctx.cache_policy()),
            ctx,
            segment_reader,
            aggregation_ctx: Arc::new(AggregationContext {
                write_settings,
                read_settings,
                block_builder,
                block_reader,
                stream_ctx,
                prefetch_budget,
                upload_budget,
            }),
        })
    }
}

pub struct MatchedAggregator {
    config: MatchedAggregatorConfig,
    segment_locations: AHashMap<SegmentIndex, Location>,
    block_mutation_row_offset: HashMap<u64, (UpdateOffset, DeleteOffset)>,
    target_build_optimization: bool,
    meta_indexes: HashSet<(SegmentIndex, BlockIndex)>,
    logical_updated_rows: u64,
    logical_deleted_rows: u64,
}

impl MatchedAggregator {
    pub fn create(
        config: MatchedAggregatorConfig,
        segment_locations: Vec<(SegmentIndex, Location)>,
        target_build_optimization: bool,
    ) -> Self {
        Self {
            config,
            block_mutation_row_offset: HashMap::new(),
            segment_locations: AHashMap::from_iter(segment_locations),
            target_build_optimization,
            meta_indexes: HashSet::new(),
            logical_updated_rows: 0,
            logical_deleted_rows: 0,
        }
    }

    #[async_backtrace::framed]
    pub async fn accumulate(&mut self, data_block: DataBlock) -> Result<()> {
        // An optimization: If we use target table as build side, the deduplicate will be done
        // in hashtable probe phase. In this case, we don't support delete for now, so we
        // don't add MutationStatus here.
        if data_block.get_meta().is_some() && data_block.is_empty() {
            if let Some(logs) = MutationLogs::downcast_ref_from(data_block.get_meta().unwrap()) {
                validate_matched_mutation_log(self.target_build_optimization, logs)?;
                self.logical_updated_rows += logs.logical_updated_rows;
                return Ok(());
            }
            if let Some(meta_index) =
                BlockMetaIndex::downcast_ref_from(data_block.get_meta().unwrap())
            {
                if !self
                    .meta_indexes
                    .insert((meta_index.segment_idx, meta_index.block_idx))
                {
                    info!(
                        "[MERGE-INTO] Duplicated block detected: segment_idx={}, block_idx={}",
                        meta_index.segment_idx, meta_index.block_idx
                    );
                }
            }
            return Ok(());
        }
        if data_block.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let row_id_col = data_block.get_by_offset(0);
        debug_assert!(
            row_id_col.data_type().remove_nullable() == DataType::Number(NumberDataType::UInt64)
        );
        let row_ids = row_id_col.to_column();
        let row_id_kind = RowIdKind::downcast_ref_from(data_block.get_meta().unwrap()).unwrap();
        match row_id_kind {
            RowIdKind::Update => {
                for row_id in row_ids.iter() {
                    let (prefix, offset) =
                        split_row_id(row_id.as_number().unwrap().into_u_int64().unwrap());
                    if !self
                        .block_mutation_row_offset
                        .entry(prefix)
                        .or_insert_with(|| (HashSet::new(), HashSet::new()))
                        .0
                        .insert(offset as usize)
                    {
                        return Err(ErrorCode::MultipleSourceRowsMatched(
                            "multi rows from source match one and the same row in the target_table multi times",
                        ));
                    }
                }
            }
            RowIdKind::Delete => {
                let mut num_deleted_rows = 0;
                for row_id in row_ids.iter() {
                    let (prefix, offset) =
                        split_row_id(row_id.as_number().unwrap().into_u_int64().unwrap());
                    let value = self.block_mutation_row_offset.get(&prefix);
                    if value.is_none() || !value.unwrap().1.contains(&(offset as usize)) {
                        num_deleted_rows += 1;
                    }
                    // Support idempotent delete.
                    self.block_mutation_row_offset
                        .entry(prefix)
                        .or_insert_with(|| (HashSet::new(), HashSet::new()))
                        .1
                        .insert(offset as usize);
                }
                self.config
                    .ctx
                    .mutation_state()
                    .add_mutation_status(MutationStatus {
                        insert_rows: 0,
                        update_rows: 0,
                        deleted_rows: num_deleted_rows,
                    });
            }
        };
        metrics_inc_merge_into_accumulate_milliseconds(start.elapsed().as_millis() as u64);
        Ok(())
    }

    #[async_backtrace::framed]
    pub(crate) async fn prepare_tasks(&mut self) -> Result<VecDeque<DataBlock>> {
        let start = Instant::now();
        let mut segment_infos = HashMap::<SegmentIndex, SegmentInfo>::new();
        let segment_indexes = if self.target_build_optimization {
            self.meta_indexes
                .iter()
                .map(|(segment_idx, _)| *segment_idx)
                .collect::<Vec<_>>()
        } else {
            self.block_mutation_row_offset
                .keys()
                .map(|prefix| split_prefix(*prefix).0 as usize)
                .collect::<Vec<_>>()
        };

        for segment_idx in segment_indexes {
            if let Entry::Vacant(entry) = segment_infos.entry(segment_idx) {
                let location = self.segment_locations.get(&segment_idx).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "unexpected, segment (idx {}) not found, during applying mutation log",
                        segment_idx
                    ))
                })?;
                let compact_segment_info = self
                    .config
                    .segment_cache
                    .get_for_table(
                        &self.config.file_owner,
                        &self.config.segment_reader,
                        location,
                    )
                    .await?;
                entry.insert(compact_segment_info.try_into()?);
            }
        }

        let mut kinds = Vec::new();
        if self.target_build_optimization {
            kinds.reserve(self.meta_indexes.len().max(1));
            let mut logical_updated_rows = std::mem::take(&mut self.logical_updated_rows);
            let mut logical_deleted_rows = std::mem::take(&mut self.logical_deleted_rows);
            for (segment_idx, reverse_block_idx) in &self.meta_indexes {
                let segment_info = segment_infos.get(segment_idx).unwrap();
                let block_idx = segment_info.blocks.len() - reverse_block_idx - 1;
                info!(
                    "[MERGE-INTO] Target build optimization applying: segment_idx={}, block_idx={}",
                    segment_idx, block_idx
                );
                kinds.push(MatchedBlockMutationKind::Log {
                    entry: MutationLogEntry::DeletedBlock {
                        index: BlockMetaIndex {
                            segment_idx: *segment_idx,
                            block_idx,
                        },
                    },
                    logical_updated_rows: std::mem::take(&mut logical_updated_rows),
                    logical_deleted_rows: std::mem::take(&mut logical_deleted_rows),
                });
            }
            if kinds.is_empty() && (logical_updated_rows > 0 || logical_deleted_rows > 0) {
                kinds.push(MatchedBlockMutationKind::Log {
                    entry: MutationLogEntry::DoNothing,
                    logical_updated_rows,
                    logical_deleted_rows,
                });
            }
        } else {
            let offsets = take_mutation_offsets(&mut self.block_mutation_row_offset)?;
            kinds.reserve(offsets.len());
            for (prefix, (mut update_offsets, mut delete_offsets)) in offsets {
                let (segment_idx, reverse_block_idx) = split_prefix(prefix);
                let segment_idx = segment_idx as usize;
                let segment_info = segment_infos.get(&segment_idx).unwrap();
                let block_idx = segment_info.blocks.len() - reverse_block_idx as usize - 1;
                assert!(block_idx < segment_info.blocks.len());
                info!(
                    "[MERGE-INTO] Applying mutation: segment_idx={}, block_idx={}",
                    segment_idx, block_idx
                );

                let logical_updated_rows = update_offsets.len() as u64;
                let logical_deleted_rows = delete_offsets.len() as u64;
                // Reuse the larger allocation instead of retaining a second set
                // of offsets for every queued block. Counts above keep their roles.
                if update_offsets.capacity() < delete_offsets.capacity() {
                    std::mem::swap(&mut update_offsets, &mut delete_offsets);
                }
                update_offsets.extend(delete_offsets);

                kinds.push(MatchedBlockMutationKind::Apply {
                    index: BlockMetaIndex {
                        segment_idx,
                        block_idx,
                    },
                    block_meta: segment_info.blocks[block_idx].clone(),
                    modified_offsets: update_offsets,
                    logical_updated_rows,
                    logical_deleted_rows,
                });
            }
            kinds.sort_unstable_by_key(|kind| match kind {
                MatchedBlockMutationKind::Apply { index, .. } => {
                    (index.segment_idx, index.block_idx)
                }
                MatchedBlockMutationKind::Log { .. } => (usize::MAX, usize::MAX),
            });
        }

        if kinds.is_empty() {
            metrics_inc_merge_into_apply_milliseconds(start.elapsed().as_millis() as u64);
            return Ok(VecDeque::new());
        }

        let batch = MatchedMutationBatch::new(kinds.len(), start);
        Ok(kinds
            .into_iter()
            .map(|kind| {
                DataBlock::empty_with_meta(Box::new(MatchedBlockMutationTask {
                    context: self.config.aggregation_ctx.clone(),
                    kind,
                    batch: batch.clone(),
                }))
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use databend_common_base::rangemap::RangeMerger;
    use databend_storages_common_table_meta::meta::Compression;
    use opendal::Buffer;
    use opendal::services::Fs;
    use opendal::services::Memory;

    use super::*;
    use crate::io::block_index::PendingBlockIndexOutput;
    use crate::io::block_index::PendingBloomIndex;
    use crate::io::block_index::PendingIndexFile;

    fn test_block_meta(
        row_count: u64,
        block_path: String,
        file_size: u64,
        bloom_path: Option<String>,
        bloom_size: u64,
    ) -> BlockMeta {
        BlockMeta::new(
            row_count,
            row_count * 16,
            file_size,
            HashMap::new(),
            HashMap::new(),
            None,
            (block_path, 1),
            bloom_path.map(|p| (p, 1)),
            bloom_size,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Zstd,
            None,
        )
    }

    #[test]
    fn test_take_mutation_offsets_transfers_allocations() {
        let mut updates = HashSet::with_capacity(100);
        updates.insert(1);
        let mut deletes = HashSet::with_capacity(200);
        deletes.insert(2);
        let capacities = (updates.capacity(), deletes.capacity());
        let mut offsets = HashMap::from([(7, (updates, deletes))]);

        let taken = take_mutation_offsets(&mut offsets).unwrap();
        assert!(offsets.is_empty());
        assert_eq!(offsets.capacity(), 0);
        assert_eq!(taken[&7].0, HashSet::from([1]));
        assert_eq!(taken[&7].1, HashSet::from([2]));
        assert_eq!((taken[&7].0.capacity(), taken[&7].1.capacity()), capacities);
    }

    #[test]
    fn test_take_mutation_offsets_rejects_overlap_without_consuming_batch() {
        let mut offsets = HashMap::from([
            (0, (HashSet::from([1]), HashSet::new())),
            (1, (HashSet::new(), HashSet::from([2]))),
            (2, (HashSet::from([3]), HashSet::from([3, 4]))),
        ]);
        let original = offsets.clone();
        let error = take_mutation_offsets(&mut offsets).unwrap_err();
        assert_eq!(error.code(), ErrorCode::MULTIPLE_SOURCE_ROWS_MATCHED);
        assert_eq!(offsets, original);
    }

    #[test]
    fn test_validate_matched_mutation_log() {
        let valid = MutationLogs {
            entries: vec![],
            logical_updated_rows: 3,
            logical_deleted_rows: 0,
        };
        assert!(validate_matched_mutation_log(true, &valid).is_ok());
        assert!(validate_matched_mutation_log(false, &valid).is_err());

        let with_entries = MutationLogs {
            entries: vec![MutationLogEntry::DoNothing],
            logical_updated_rows: 3,
            logical_deleted_rows: 0,
        };
        assert!(validate_matched_mutation_log(true, &with_entries).is_err());

        let with_deletes = MutationLogs {
            entries: vec![],
            logical_updated_rows: 0,
            logical_deleted_rows: 1,
        };
        assert!(validate_matched_mutation_log(true, &with_deletes).is_err());
    }

    #[test]
    fn test_worker_width_and_coalesced_read_settings() {
        assert_eq!(compute_matched_prefetch_width(16, 64), 32);
        assert_eq!(compute_matched_upload_width(16, 64), 64);
        assert_eq!(compute_matched_prefetch_width(4, 64), 8);
        assert_eq!(compute_matched_upload_width(4, 64), 16);
        assert_eq!(compute_matched_prefetch_width(4, 4), 4);
        assert_eq!(compute_matched_upload_width(4, 4), 4);
        assert_eq!(compute_matched_prefetch_width(0, 64), 2);
        assert_eq!(compute_matched_upload_width(0, 64), 4);

        let default_settings = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * 1024,
            parquet_fast_read_bytes: 0,
        };
        let coalesced = coalesce_cow_full_block_read_settings(default_settings);
        assert_eq!(coalesced.max_range_size, COW_FULL_BLOCK_MIN_MAX_RANGE_BYTES);
        assert_eq!(coalesced.max_gap_size, COW_FULL_BLOCK_MIN_MAX_GAP_BYTES);

        // 120 contiguous 150 KiB column chunks (~17.6 MiB) coalesce into 1 GET instead of ~35.
        let ranges: Vec<_> = (0..120u64)
            .map(|i| (i * 150 * 1024)..((i + 1) * 150 * 1024))
            .collect();
        let baseline_merged = RangeMerger::from_iter(
            ranges.clone(),
            default_settings.max_gap_size,
            default_settings.max_range_size,
        );
        let coalesced_merged =
            RangeMerger::from_iter(ranges, coalesced.max_gap_size, coalesced.max_range_size);
        assert!(baseline_merged.ranges().len() >= 30);
        assert_eq!(coalesced_merged.ranges().len(), 1);
    }

    #[test]
    fn test_surviving_bitmap_and_full_block_deleted_fast_path() {
        let modified = HashSet::from([1, 3, 99]);
        let bitmap = build_surviving_row_bitmap(5, &modified);
        assert_eq!((0..5).map(|i| bitmap.get(i)).collect::<Vec<_>>(), vec![
            true, false, true, false, true
        ]);

        let meta = test_block_meta(4, "blk.parquet".to_string(), 512, None, 0);
        assert!(is_full_block_deleted(
            &None,
            &meta,
            &HashSet::from([0, 1, 2, 3])
        ));
        assert!(!is_full_block_deleted(
            &None,
            &meta,
            &HashSet::from([0, 1, 2])
        ));
        assert!(!is_full_block_deleted(
            &None,
            &meta,
            &HashSet::from([0, 1, 2, 4])
        ));
    }

    #[tokio::test]
    async fn test_byte_budget_backpressure_and_oversized_block() {
        // 4 KiB budget -> 4 units.
        let budget = ByteBudget::new(4 * 1024);
        assert_eq!(budget.capacity_units(), 4);
        assert_eq!(budget.available_units(), 4);

        let p1 = budget.try_acquire(3 * 1024).expect("3 KiB fits in 4 KiB");
        assert_eq!(budget.available_units(), 1);
        // 2 KiB cannot fit while 3 KiB is held.
        assert!(budget.try_acquire(2 * 1024).is_none());

        // Async acquire blocks until p1 is dropped.
        let acquired = Arc::new(AtomicUsize::new(0));
        let budget_clone = budget.clone();
        let acquired_clone = acquired.clone();
        let waiter = databend_common_base::runtime::spawn(async move {
            let permit = budget_clone.acquire(2 * 1024).await.unwrap();
            acquired_clone.store(1, Ordering::SeqCst);
            permit
        });
        tokio::task::yield_now().await;
        assert_eq!(acquired.load(Ordering::SeqCst), 0);

        drop(p1);
        let p2 = waiter.await.unwrap();
        assert_eq!(acquired.load(Ordering::SeqCst), 1);
        assert_eq!(budget.available_units(), 2);
        drop(p2);
        assert_eq!(budget.available_units(), 4);

        // Oversized block (16 KiB > 4 KiB budget) clamps to full budget instead of deadlocking.
        let p_big = budget.acquire(16 * 1024).await.unwrap();
        assert_eq!(budget.available_units(), 0);
        drop(p_big);
        assert_eq!(budget.available_units(), 4);
    }

    #[tokio::test]
    async fn test_write_down_block_concurrent_uploads_parquet_and_bloom() {
        let op = Operator::new(Memory::default()).unwrap().finish();
        let block_path = "blocks/test_block.parquet".to_string();
        let bloom_path = "index/test_block.bf".to_string();
        let block_payload = b"parquet-bytes-payload".to_vec();
        let bloom_payload = b"bloom-filter-bytes-payload".to_vec();

        let block_meta = test_block_meta(
            10,
            block_path.clone(),
            block_payload.len() as u64,
            Some(bloom_path.clone()),
            bloom_payload.len() as u64,
        );
        let serialized = BlockSerialization {
            block_raw_data: Buffer::from(block_payload.clone()),
            block_meta,
            block_indexes: PendingBlockIndexOutput {
                bloom: Some(PendingBloomIndex {
                    file: PendingIndexFile {
                        location: (bloom_path.clone(), 1),
                        data: Buffer::from(bloom_payload.clone()),
                    },
                    ngram_size: None,
                    column_distinct_count: HashMap::new(),
                }),
                ..Default::default()
            },
            virtual_column_state: None,
            path_statistics: None,
            column_hlls: None,
            column_top_n: None,
        };

        let extended = write_down_block_concurrent(&op, serialized).await.unwrap();
        assert_eq!(extended.block_meta.location.0, block_path);
        assert_eq!(
            extended
                .block_meta
                .bloom_filter_index_location
                .as_ref()
                .map(|l| l.0.as_str()),
            Some(bloom_path.as_str())
        );
        assert_eq!(op.read(&block_path).await.unwrap().to_vec(), block_payload);
        assert_eq!(op.read(&bloom_path).await.unwrap().to_vec(), bloom_payload);
    }

    #[tokio::test]
    async fn test_write_down_block_concurrent_propagates_bloom_and_parquet_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let conflict_dir = tmp.path().join("conflict_dir");
        std::fs::create_dir(&conflict_dir).unwrap();
        let op = Operator::new(Fs::default().root(tmp.path().to_str().unwrap()))
            .unwrap()
            .finish();

        // Bloom index upload fails (writing file onto an existing directory path).
        let bloom_fail = BlockSerialization {
            block_raw_data: Buffer::from(b"parquet-ok".to_vec()),
            block_meta: test_block_meta(
                5,
                "ok_block.parquet".to_string(),
                10,
                Some("conflict_dir".to_string()),
                10,
            ),
            block_indexes: PendingBlockIndexOutput {
                bloom: Some(PendingBloomIndex {
                    file: PendingIndexFile {
                        location: ("conflict_dir".to_string(), 1),
                        data: Buffer::from(b"bloom-fail".to_vec()),
                    },
                    ngram_size: None,
                    column_distinct_count: HashMap::new(),
                }),
                ..Default::default()
            },
            virtual_column_state: None,
            path_statistics: None,
            column_hlls: None,
            column_top_n: None,
        };
        assert!(write_down_block_concurrent(&op, bloom_fail).await.is_err());

        // Parquet block upload fails (writing file onto an existing directory path).
        let parquet_fail = BlockSerialization {
            block_raw_data: Buffer::from(b"parquet-fail".to_vec()),
            block_meta: test_block_meta(
                5,
                "conflict_dir".to_string(),
                12,
                Some("ok_bloom.bf".to_string()),
                8,
            ),
            block_indexes: PendingBlockIndexOutput {
                bloom: Some(PendingBloomIndex {
                    file: PendingIndexFile {
                        location: ("ok_bloom.bf".to_string(), 1),
                        data: Buffer::from(b"bloom-ok".to_vec()),
                    },
                    ngram_size: None,
                    column_distinct_count: HashMap::new(),
                }),
                ..Default::default()
            },
            virtual_column_state: None,
            path_statistics: None,
            column_hlls: None,
            column_top_n: None,
        };
        assert!(
            write_down_block_concurrent(&op, parquet_fail)
                .await
                .is_err()
        );
    }
}
