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

fn matched_io_width(max_threads: usize, max_io: usize, mul: usize, cap: usize) -> usize {
    let w = max_threads.max(1);
    w.saturating_mul(mul).min(max_io.max(w)).min(cap).max(w)
}
pub fn compute_matched_prefetch_width(max_threads: usize, max_io_requests: usize) -> usize {
    matched_io_width(max_threads, max_io_requests, 2, 32)
}
pub fn compute_matched_upload_width(max_threads: usize, max_io_requests: usize) -> usize {
    matched_io_width(max_threads, max_io_requests, 4, 64)
}
fn coalesce_cow_full_block_read_settings(mut s: ReadSettings) -> ReadSettings {
    s.max_range_size = s.max_range_size.max(32 * 1024 * 1024);
    s.max_gap_size = s.max_gap_size.max(256 * 1024);
    s
}

#[derive(Clone)]
pub(crate) struct ByteBudget(pub(crate) Arc<Semaphore>, u32);
pub(crate) type ByteBudgetPermit = OwnedSemaphorePermit;

impl ByteBudget {
    pub(crate) fn new(bytes: u64) -> Self {
        let cap = bytes.div_ceil(1024).clamp(1, u32::MAX as u64) as u32;
        Self(Arc::new(Semaphore::new(cap as usize)), cap)
    }
    fn units(&self, bytes: u64) -> u32 {
        bytes.div_ceil(1024).clamp(1, self.1 as u64) as u32
    }
    pub(crate) fn try_acquire(&self, bytes: u64) -> Option<ByteBudgetPermit> {
        self.0
            .clone()
            .try_acquire_many_owned(self.units(bytes))
            .ok()
    }
    pub(crate) async fn acquire(&self, bytes: u64) -> Result<ByteBudgetPermit> {
        let u = self.units(bytes);
        self.0
            .clone()
            .acquire_many_owned(u)
            .await
            .map_err(|e| ErrorCode::Internal(e.to_string()))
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

#[cfg_attr(test, allow(dead_code))]
pub(crate) struct MatchedMutationBatch {
    pub(crate) remaining: AtomicUsize,
    started: Instant,
}

impl MatchedMutationBatch {
    pub(crate) fn new(tasks: usize, started: Instant) -> Arc<Self> {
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

macro_rules! impl_stage_meta {
    ($ty:ty, $tag:literal) => {
        impl Debug for $ty {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($ty)).finish()
            }
        }
        local_block_meta_serde!($ty);
        #[typetag::serde(name = $tag)]
        impl BlockMetaInfo for $ty {}
        impl $ty {
            pub(crate) fn try_from(data: DataBlock) -> Result<Self> {
                let meta = data
                    .get_owned_meta()
                    .ok_or_else(|| ErrorCode::Internal($tag))?;
                Self::downcast_from(meta).ok_or_else(|| ErrorCode::Internal($tag))
            }
        }
    };
}

pub(crate) enum MatchedBlockPrefetchedTask {
    Log(MutationLogs, BatchCompletion),
    Apply(MatchedBlockMutationTask, BlockReadResult, ByteBudgetPermit),
}
impl_stage_meta!(MatchedBlockPrefetchedTask, "matched_block_prefetched_task");

pub(crate) type UploadPayload = (
    Operator,
    BlockMetaIndex,
    BlockSerialization,
    usize,
    (u64, u64),
    Option<ByteBudgetPermit>,
);

pub(crate) enum MatchedBlockUploadTask {
    Log(MutationLogs, BatchCompletion),
    Upload(Box<UploadPayload>, BatchCompletion),
}
impl_stage_meta!(MatchedBlockUploadTask, "matched_block_upload_task");

fn is_full_block_deleted(
    stream_ctx: &Option<StreamContext>,
    meta: &BlockMeta,
    modified: &HashSet<usize>,
) -> bool {
    stream_ctx.is_none()
        && meta.row_count > 0
        && modified.len() as u64 == meta.row_count
        && modified.iter().all(|&r| (r as u64) < meta.row_count)
}

async fn write_down_block_concurrent(
    dal: &Operator,
    s: BlockSerialization,
) -> Result<ExtendedBlockMeta> {
    let loc = s.block_meta.location.0.clone();
    let vcols = s
        .virtual_column_state
        .as_ref()
        .and_then(|st| st.draft_virtual_block_meta.virtual_columns.clone());
    let draft_virtual_block_meta =
        (vcols.is_some() || s.path_statistics.is_some()).then_some(DraftVirtualBlockMeta {
            virtual_columns: vcols,
            path_statistics: s.path_statistics,
        });
    let meta = ExtendedBlockMeta {
        block_meta: s.block_meta,
        draft_virtual_block_meta,
        column_hlls: s.column_hlls,
        column_top_n: s.column_top_n,
    };
    tokio::try_join!(
        BlockWriter::write_down_data_block(dal, s.block_raw_data, &loc),
        BlockWriter::write_down_block_indexes(dal, s.block_indexes),
        BlockWriter::write_down_virtual_column_state(dal, s.virtual_column_state),
    )?;
    Ok(meta)
}

impl MatchedBlockMutationTask {
    pub(crate) fn try_from(data: DataBlock) -> Result<Self> {
        let meta = data
            .get_owned_meta()
            .ok_or_else(|| ErrorCode::Internal("matched block mutation task has no metadata"))?;
        Self::downcast_from(meta).ok_or_else(|| {
            ErrorCode::Internal("matched block mutation task metadata has unexpected type")
        })
    }

    pub(crate) fn try_take_without_io(
        self,
    ) -> std::result::Result<MatchedBlockPrefetchedTask, Self> {
        let (entry, upd, del) = match self.kind {
            MatchedBlockMutationKind::Log {
                entry,
                logical_updated_rows: u,
                logical_deleted_rows: d,
            } => (entry, u, d),
            MatchedBlockMutationKind::Apply {
                index,
                block_meta,
                modified_offsets,
                logical_updated_rows: u,
                logical_deleted_rows: d,
            } if is_full_block_deleted(
                &self.context.stream_ctx,
                &block_meta,
                &modified_offsets,
            ) =>
            {
                metrics_inc_merge_into_deleted_blocks_counter(1);
                metrics_inc_merge_into_deleted_blocks_rows_counter(block_meta.row_count as u32);
                (MutationLogEntry::DeletedBlock { index }, u, d)
            }
            kind => {
                return Err(Self {
                    context: self.context,
                    kind,
                    batch: self.batch,
                });
            }
        };
        let logs = MutationLogs {
            entries: vec![entry],
            logical_updated_rows: upd,
            logical_deleted_rows: del,
        };
        Ok(MatchedBlockPrefetchedTask::Log(
            logs,
            BatchCompletion(Some(self.batch)),
        ))
    }

    #[async_backtrace::framed]
    pub(crate) async fn prefetch(self) -> Result<MatchedBlockPrefetchedTask> {
        let task = match self.try_take_without_io() {
            Ok(ready) => return Ok(ready),
            Err(task) => task,
        };
        let MatchedBlockMutationKind::Apply { ref block_meta, .. } = task.kind else {
            unreachable!()
        };
        let ctx = &task.context;
        let permit = ctx.prefetch_budget.acquire(block_meta.file_size).await?;
        let read = ctx
            .block_reader
            .read_files_by_merge_io(&ctx.read_settings, &block_meta.data_files(), &None)
            .await?;
        Ok(MatchedBlockPrefetchedTask::Apply(task, read, permit))
    }
}

pub(crate) struct BatchCompletion(pub(crate) Option<Arc<MatchedMutationBatch>>);

impl BatchCompletion {
    pub(crate) fn complete(mut self) {
        if let Some(batch) = self.0.take() {
            batch.complete();
        }
    }
}

impl MatchedBlockPrefetchedTask {
    pub(crate) fn upload_budget_req(&self) -> Option<(ByteBudget, u64)> {
        if let Self::Apply(t, ..) = self
            && let MatchedBlockMutationKind::Apply { block_meta: m, .. } = &t.kind
        {
            return Some((
                t.context.upload_budget.clone(),
                m.file_size.saturating_add(m.bloom_filter_index_size),
            ));
        }
        None
    }

    pub(crate) fn build_upload_task(
        self,
        upload_permit: Option<ByteBudgetPermit>,
    ) -> Result<MatchedBlockUploadTask> {
        match self {
            Self::Log(logs, c) => Ok(MatchedBlockUploadTask::Log(logs, c)),
            Self::Apply(t, read, p_permit) => t.context.apply_update_and_deletion_to_data_block(
                t.kind,
                read,
                p_permit,
                upload_permit,
                BatchCompletion(Some(t.batch)),
            ),
        }
    }
}

impl MatchedBlockUploadTask {
    #[async_backtrace::framed]
    pub(crate) async fn write_down(self) -> Result<(MutationLogs, BatchCompletion)> {
        match self {
            Self::Log(logs, c) => Ok((logs, c)),
            Self::Upload(u, completion) => {
                let (dal, index, serialized, origin_num_rows, (upd, del), permit) = *u;
                let meta = write_down_block_concurrent(&dal, serialized).await?;
                drop(permit);
                metrics_inc_merge_into_replace_blocks_counter(1);
                metrics_inc_merge_into_replace_blocks_rows_counter(origin_num_rows as u32);
                let entries = vec![MutationLogEntry::ReplacedBlock {
                    index,
                    block_meta: Arc::new(meta),
                }];
                Ok((
                    MutationLogs {
                        entries,
                        logical_updated_rows: upd,
                        logical_deleted_rows: del,
                    },
                    completion,
                ))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn new_test_upload(
        dal: Operator,
        bp: &str,
        fp: &str,
        permit: Option<ByteBudgetPermit>,
        batch: Arc<MatchedMutationBatch>,
    ) -> Self {
        let idx = BlockMetaIndex {
            segment_idx: 2,
            block_idx: 5,
        };
        let ser = tests::make_test_serialized(bp, b"pq", fp, b"bf");
        Self::Upload(
            Box::new((dal, idx, ser, 8, (3, 1), permit)),
            BatchCompletion(Some(batch)),
        )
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
        let s = ctx.get_settings();
        let (mt, mio) = (
            s.get_max_threads()? as usize,
            s.get_max_storage_io_requests()? as usize,
        );
        let pw = compute_matched_prefetch_width(mt, mio) as u64;
        let uw = compute_matched_upload_width(mt, mio) as u64;
        let prefetch_budget = ByteBudget::new((pw * (16 << 20)).clamp(64 << 20, 512 << 20));
        let upload_budget = ByteBudget::new((uw * (16 << 20)).clamp(128 << 20, 1024 << 20));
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
            kinds.sort_unstable_by_key(|k| match k {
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

impl AggregationContext {
    fn apply_update_and_deletion_to_data_block(
        self: &Arc<Self>,
        kind: MatchedBlockMutationKind,
        read_result: BlockReadResult,
        prefetch_permit: ByteBudgetPermit,
        upload_permit: Option<ByteBudgetPermit>,
        completion: BatchCompletion,
    ) -> Result<MatchedBlockUploadTask> {
        let MatchedBlockMutationKind::Apply {
            index,
            block_meta,
            modified_offsets,
            logical_updated_rows,
            logical_deleted_rows,
        } = kind
        else {
            unreachable!()
        };
        info!(
            "[MERGE-INTO] Applying update and delete operations to segment_idx={}, block_idx={}",
            index.segment_idx, index.block_idx
        );
        let mut origin_data_block = {
            let _permit = prefetch_permit;
            let chunks = read_result.columns_chunks()?;
            self.block_reader.deserialize_files(
                block_meta.row_count as usize,
                &block_meta.data_files(),
                chunks,
                &self.write_settings.storage_format,
            )?
        };
        let origin_num_rows = origin_data_block.num_rows();
        if self.stream_ctx.is_some() {
            origin_data_block.add_entry(build_origin_block_row_num(origin_num_rows));
        }

        let mut bitmap = MutableBitmap::from_len_set(origin_num_rows);
        for &row in &modified_offsets {
            if row < origin_num_rows {
                bitmap.set(row, false);
            }
        }
        let mut res_block = origin_data_block.filter_with_bitmap(&bitmap.into())?;

        if res_block.is_empty() {
            drop(upload_permit);
            metrics_inc_merge_into_deleted_blocks_counter(1);
            metrics_inc_merge_into_deleted_blocks_rows_counter(origin_num_rows as u32);
            return Ok(MatchedBlockUploadTask::Log(
                MutationLogs {
                    entries: vec![MutationLogEntry::DeletedBlock { index }],
                    logical_updated_rows,
                    logical_deleted_rows,
                },
                completion,
            ));
        }

        if let Some(stream_ctx) = &self.stream_ctx {
            let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0)?;
            res_block = stream_ctx.apply(res_block, &stream_meta)?;
        }

        let origin_stats = block_meta.cluster_stats.clone();
        let serialized = self.block_builder.build(res_block, |block, generator| {
            generator.gen_with_origin_stats(block, origin_stats.clone())
        })?;
        let payload = (
            self.block_reader.operator(),
            index,
            serialized,
            origin_num_rows,
            (logical_updated_rows, logical_deleted_rows),
            upload_permit,
        );
        Ok(MatchedBlockUploadTask::Upload(
            Box::new(payload),
            completion,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    pub(super) fn make_test_serialized(
        bp: &str,
        bb: &[u8],
        fp: &str,
        fb: &[u8],
    ) -> BlockSerialization {
        use crate::io::block_index::*;
        let block_meta = BlockMeta::new(
            8,
            128,
            bb.len() as u64,
            HashMap::new(),
            HashMap::new(),
            None,
            (bp.into(), 1),
            Some((fp.into(), 1)),
            fb.len() as u64,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            databend_storages_common_table_meta::meta::Compression::Zstd,
            None,
        );
        BlockSerialization {
            block_raw_data: opendal::Buffer::from(bb.to_vec()),
            block_meta,
            block_indexes: PendingBlockIndexOutput {
                bloom: Some(PendingBloomIndex {
                    file: PendingIndexFile {
                        location: (fp.into(), 1),
                        data: opendal::Buffer::from(fb.to_vec()),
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
        }
    }

    #[tokio::test]
    async fn test_cow_pipeline_invariants() {
        use databend_common_base::rangemap::RangeMerger;
        assert_eq!(compute_matched_prefetch_width(16, 64), 32);
        assert_eq!(compute_matched_upload_width(16, 64), 64);
        assert_eq!(compute_matched_prefetch_width(4, 4), 4);
        assert_eq!(compute_matched_upload_width(0, 64), 4);
        let base = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * 1024,
            parquet_fast_read_bytes: 0,
        };
        let coal = coalesce_cow_full_block_read_settings(base);
        let r: Vec<_> = (0..120u64)
            .map(|i| (i * 150 * 1024)..((i + 1) * 150 * 1024))
            .collect();
        let m0 = RangeMerger::from_iter(r.clone(), base.max_gap_size, base.max_range_size);
        let m1 = RangeMerger::from_iter(r, coal.max_gap_size, coal.max_range_size);
        assert!(m0.ranges().len() >= 30 && m1.ranges().len() == 1);

        let meta = make_test_serialized("b.pq", b"x", "b.bf", b"y").block_meta;
        assert!(is_full_block_deleted(&None, &meta, &(0..8).collect()));
        assert!(!is_full_block_deleted(&None, &meta, &(0..7).collect()));

        let b = ByteBudget::new(4 * 1024);
        let p1 = b.try_acquire(3 * 1024).unwrap();
        assert!(b.try_acquire(2 * 1024).is_none());
        let b2 = b.clone();
        let w = databend_common_base::runtime::spawn(async move { b2.acquire(2 * 1024).await });
        tokio::task::yield_now().await;
        drop(p1);
        drop(w.await.unwrap().unwrap());
        let big = b.acquire(16 * 1024).await.unwrap();
        assert_eq!(b.0.available_permits(), 0);
        drop(big);
        assert_eq!(b.0.available_permits(), 4);

        let op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let s = make_test_serialized("b.pq", b"pq", "b.bf", b"bf");
        write_down_block_concurrent(&op, s).await.unwrap();
        assert_eq!(op.read("b.pq").await.unwrap().to_vec(), b"pq");
        assert_eq!(op.read("b.bf").await.unwrap().to_vec(), b"bf");
        let e1 = make_test_serialized("ok.pq", b"a", "d/", b"b");
        let e2 = make_test_serialized("d/", b"a", "ok.bf", b"b");
        assert!(write_down_block_concurrent(&op, e1).await.is_err());
        assert!(write_down_block_concurrent(&op, e2).await.is_err());
    }
}
