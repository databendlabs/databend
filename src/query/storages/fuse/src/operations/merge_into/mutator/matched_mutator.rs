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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;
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
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::types::DataType;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NumberDataType;
use databend_common_metrics::storage::*;
use databend_common_sql::StreamContext;
use databend_common_storage::MutationStatus;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::Location;
use itertools::Itertools;
use log::info;

use super::cow_pipeline::BatchCompletion;
use super::cow_pipeline::ByteBudget;
use super::cow_pipeline::ByteBudgetPermit;
use super::cow_pipeline::MatchedBlockMutationKind;
use super::cow_pipeline::MatchedBlockMutationTask;
use super::cow_pipeline::MatchedBlockUploadTask;
use super::cow_pipeline::MatchedMutationBatch;
use super::cow_pipeline::coalesce_cow_full_block_read_settings;
use super::cow_pipeline::compute_matched_prefetch_width;
use super::cow_pipeline::compute_matched_upload_width;
use super::cow_pipeline::limit_matched_io_operator;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::FuseCaches;
use crate::io::SegmentCache;
use crate::io::SegmentInfoReader;
use crate::io::TableFileOwner;
use crate::io::WriteSettings;
use crate::io::cache::BlockMetas;
use crate::operations::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::merge_into::processors::RowIdKind;
use crate::operations::mutation::BlockIndex;
use crate::operations::mutation::SegmentIndex;

pub(super) struct AggregationContext {
    write_settings: WriteSettings,
    pub(super) read_settings: ReadSettings,
    block_builder: BlockBuilder,
    pub(super) block_reader: Arc<BlockReader>,
    pub(super) stream_ctx: Option<StreamContext>,
    pub(super) prefetch_budget: ByteBudget,
    pub(super) upload_budget: ByteBudget,
    pub(super) concurrent_upload: bool,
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
        let write_settings = table.get_write_settings();
        let read_settings = coalesce_cow_full_block_read_settings(ReadSettings::from_ctx(&ctx)?);
        let s = ctx.get_settings();
        let (mt, mio) = (
            s.get_max_threads()? as usize,
            s.get_max_storage_io_requests()? as usize,
        );
        let data_accessor = limit_matched_io_operator(table.get_operator(), mio);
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
                concurrent_upload: mio > 1,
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

    async fn load_segment_blocks(&self, segment_idx: SegmentIndex) -> Result<BlockMetas> {
        let location = self.segment_locations.get(&segment_idx).ok_or_else(|| {
            ErrorCode::Internal(format!(
                "unexpected, segment (idx {}) not found, during applying mutation log",
                segment_idx
            ))
        })?;
        if let Some(blocks) = self.config.segment_cache.lookup_block_metas(&location.0) {
            return Ok(blocks);
        }
        let compact_segment_info = self
            .config
            .segment_cache
            .get_for_table(
                &self.config.file_owner,
                &self.config.segment_reader,
                location,
            )
            .await?;
        self.config
            .segment_cache
            .block_metas(&location.0, || compact_segment_info.block_metas())
    }

    #[async_backtrace::framed]
    pub(crate) async fn prepare_tasks(&mut self) -> Result<VecDeque<DataBlock>> {
        let start = Instant::now();
        let mut kinds = Vec::new();
        if self.target_build_optimization {
            let mut by_segment: BTreeMap<SegmentIndex, Vec<BlockIndex>> = BTreeMap::new();
            for (segment_idx, reverse_block_idx) in std::mem::take(&mut self.meta_indexes) {
                by_segment
                    .entry(segment_idx)
                    .or_default()
                    .push(reverse_block_idx);
            }
            let mut logical_updated_rows = std::mem::take(&mut self.logical_updated_rows);
            let mut logical_deleted_rows = std::mem::take(&mut self.logical_deleted_rows);
            for (segment_idx, reverse_block_idxs) in by_segment {
                let block_count = self.load_segment_blocks(segment_idx).await?.len();
                for reverse_block_idx in reverse_block_idxs {
                    let block_idx = block_count - reverse_block_idx - 1;
                    info!(
                        "[MERGE-INTO] Target build optimization applying: segment_idx={}, block_idx={}",
                        segment_idx, block_idx
                    );
                    kinds.push(MatchedBlockMutationKind::Log {
                        entry: MutationLogEntry::DeletedBlock {
                            index: BlockMetaIndex {
                                segment_idx,
                                block_idx,
                            },
                        },
                        logical_updated_rows: std::mem::take(&mut logical_updated_rows),
                        logical_deleted_rows: std::mem::take(&mut logical_deleted_rows),
                    });
                }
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
            let mut by_segment: BTreeMap<SegmentIndex, Vec<(usize, UpdateOffset, DeleteOffset)>> =
                BTreeMap::new();
            for (prefix, (update_offsets, delete_offsets)) in offsets {
                let (segment_idx, reverse_block_idx) = split_prefix(prefix);
                by_segment.entry(segment_idx as usize).or_default().push((
                    reverse_block_idx as usize,
                    update_offsets,
                    delete_offsets,
                ));
            }
            // Decode one segment at a time so untouched block metadata is dropped before reading the next.
            for (segment_idx, entries) in by_segment {
                let blocks = self.load_segment_blocks(segment_idx).await?;
                for (reverse_block_idx, mut update_offsets, mut delete_offsets) in entries {
                    let block_idx = blocks.len() - reverse_block_idx - 1;
                    assert!(block_idx < blocks.len());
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
                        block_meta: blocks[block_idx].clone(),
                        modified_offsets: update_offsets,
                        logical_updated_rows,
                        logical_deleted_rows,
                    });
                }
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
    pub(super) fn apply_update_and_deletion_to_data_block(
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
            origin_data_block.add_entry(build_origin_block_row_num(0, origin_num_rows));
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
            let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0, 0)?;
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
            self.concurrent_upload,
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
}
