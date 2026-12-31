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
use std::sync::Arc;

use async_channel::Sender;
use chrono::DateTime;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::block_id_in_segment;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_catalog::runtime_filter_info::RuntimeScanStatistics;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BLOCK_NAME_COL_NAME;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::AsyncSink;
use databend_common_pipeline::sinks::AsyncSinker;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangeResult;
use databend_storages_common_pruner::RuntimeFilterPruneContext;
use databend_storages_common_table_meta::meta::BlockDataFile;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::ColumnMetaV0;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::Compression;
use databend_storages_common_table_meta::meta::column_oriented_segment::*;
use tokio::sync::OnceCell;
use tokio::sync::OwnedSemaphorePermit;

use super::PrunedColumnOrientedSegmentMeta;
use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::io::BlockReader;
use crate::io::read::read_column_oriented_segment;
use crate::pruning::BlockPruner;
use crate::pruning::BloomIndexFile;
use crate::pruning::PruningContext;

fn column_meta(column: &Column, row: usize) -> ColumnMeta {
    let fields = column.as_tuple().unwrap();
    ColumnMeta::Parquet(ColumnMetaV0 {
        offset: fields[0].as_number().unwrap().as_u_int64().unwrap()[row],
        len: fields[1].as_number().unwrap().as_u_int64().unwrap()[row],
        num_values: fields[2].as_number().unwrap().as_u_int64().unwrap()[row],
    })
}

type TextColumnMetas = HashMap<ColumnId, Column>;

async fn block_text_metas(
    cache: &OnceCell<Result<TextColumnMetas>>,
    block_idx: usize,
    load: impl Future<Output = Result<TextColumnMetas>>,
) -> Result<HashMap<ColumnId, ColumnMeta>> {
    // Share failures too: retrying a failed segment read for each block can
    // serialize the entire batch behind the same storage error.
    let metas = cache
        .get_or_init(|| load)
        .await
        .as_ref()
        .map_err(Clone::clone)?;
    Ok(metas
        .iter()
        .map(|(id, col)| (*id, column_meta(col, block_idx)))
        .collect())
}

async fn text_column_metas(
    ctx: &PruningContext,
    reader: &BlockReader,
    segment: &ColumnOrientedSegment,
    location: &str,
) -> Result<TextColumnMetas> {
    let mut ids = reader.projected_schema.to_leaf_column_id_set();
    if let Some(stored) = reader.stored_fallback.as_deref() {
        ids.extend(stored.missing_with_deps(|_| false).1);
    }
    let mut cols = segment.col_meta_cols(&ids);
    ids.retain(|id| !cols.contains_key(id));
    if !ids.is_empty() {
        let projection = ids.iter().copied().map(meta_name).collect();
        let extra = read_column_oriented_segment(
            ctx.dal.clone(),
            location,
            &projection,
            ctx.ctx.cache_policy(),
        )
        .await?;
        cols.extend(extra.col_meta_cols(&ids));
    }
    Ok(cols)
}

pub struct ColumnOrientedBlockPruneSink {
    block_pruner: Arc<BlockPruner>,
    column_ids: Vec<ColumnId>,
    sender: Option<Sender<Result<PartInfoPtr>>>,
    runtime_filter_prune_context: Option<RuntimeFilterPruneContext>,
    runtime_scan_filters: RuntimeScanFilters,
    /// An EXPLAIN-style dry run prunes without any part consumer: the pruning
    /// statistics are the product, so pruning must run to completion instead
    /// of stopping when the receiver disconnects.
    dry_run: bool,
}

impl ColumnOrientedBlockPruneSink {
    pub fn create(
        input: Arc<InputPort>,
        block_pruner: Arc<BlockPruner>,
        sender: Sender<Result<PartInfoPtr>>,
        column_ids: Vec<ColumnId>,
        runtime_filter_prune_context: Option<RuntimeFilterPruneContext>,
        runtime_scan_filters: RuntimeScanFilters,
        dry_run: bool,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(AsyncSinker::create(
            input,
            ColumnOrientedBlockPruneSink {
                block_pruner,
                column_ids,
                sender: Some(sender),
                runtime_filter_prune_context,
                runtime_scan_filters,
                dry_run,
            },
        )))
    }
}

#[async_trait::async_trait]
impl AsyncSink for ColumnOrientedBlockPruneSink {
    const NAME: &'static str = "ColumnOrientedBlockPruneSink";

    async fn on_finish(&mut self) -> Result<()> {
        drop(self.sender.take());
        Ok(())
    }

    async fn consume(&mut self, mut data: DataBlock) -> Result<bool> {
        if self.runtime_scan_filters.is_finished() {
            return Ok(true);
        }

        if !self.dry_run && self.sender.as_ref().is_none_or(Sender::is_closed) {
            return Ok(true);
        }

        let Some(ptr) = data.take_meta() else {
            return Err(ErrorCode::Internal(
                "Cannot downcast meta to PrunedColumnOrientedSegmentMeta",
            ));
        };

        let Some(meta) = PrunedColumnOrientedSegmentMeta::downcast_from(ptr) else {
            return Err(ErrorCode::Internal(
                "Cannot downcast meta to PrunedColumnOrientedSegmentMeta",
            ));
        };

        let (segment_location, segment) = meta.segments;

        let range_pruner = &self.block_pruner.pruning_ctx.range_pruner;
        let bloom_pruner = &self.block_pruner.pruning_ctx.bloom_pruner;
        let runtime_stats_pruner = match self.runtime_filter_prune_context.as_ref() {
            Some(context) => context.runtime_stats_pruner().await?,
            None => None,
        };

        let block_num = segment.block_metas.num_rows();
        let location_path_col = segment.location_path_col();
        let compression_col = segment.compression_col();
        let create_on_col = segment.col_by_name(&[CREATE_ON]).unwrap();
        let bloom_index_location_col = segment.col_by_name(&[BLOOM_FILTER_INDEX_LOCATION]).unwrap();
        let bloom_index_size_col = segment.bloom_filter_index_size_col();
        let block_size_col = segment.block_size_col();
        let file_size_col = segment.file_size_col();
        let row_count_col = segment.row_count_col();

        let pruning_semaphore = &self.block_pruner.pruning_ctx.pruning_semaphore;

        let mut pruning_tasks = Vec::with_capacity(block_num);
        // The scan projection may omit the searched text (e.g. count(*)). Fetch
        // its chunk locations at most once, only if a surviving block needs them.
        let inverted_index = self
            .block_pruner
            .pruning_ctx
            .inverted_index_pruner
            .as_ref()
            .map(|pruner| Arc::new((pruner.clone(), OnceCell::new())));

        for block_idx in 0..block_num {
            self.block_pruner.pruning_ctx.check_aborting()?;
            let location_path = location_path_col.index(block_idx).unwrap().to_string();

            let internal_pruner = &self.block_pruner.pruning_ctx.internal_column_pruner;
            if let Some(pruner) = internal_pruner {
                if !pruner.should_keep(BLOCK_NAME_COL_NAME, &location_path) {
                    continue;
                }
            }

            let column_ids = self.column_ids.clone();
            let segment = segment.clone();
            let segment_location = segment_location.clone();
            let range_pruner = range_pruner.clone();
            let bloom_pruner = bloom_pruner.clone();
            let inverted_index = inverted_index.clone();
            let inverted_index_metas = segment.inverted_index_metas(block_idx)?;
            let sender = self.sender.as_ref().unwrap().clone();
            let compression_col = compression_col.clone();
            let block_size_col = block_size_col.clone();
            let file_size_col = file_size_col.clone();
            let row_count_col = row_count_col.clone();
            let create_on_col = create_on_col.clone();
            let bloom_index_location_col = bloom_index_location_col.clone();
            let bloom_index_size_col = bloom_index_size_col.clone();
            let runtime_stats_pruner = runtime_stats_pruner.clone();
            let runtime_scan_filters = self.runtime_scan_filters.clone();

            let pruning_ctx = self.block_pruner.pruning_ctx.clone();
            pruning_tasks.push(move |permit: OwnedSemaphorePermit| {
                Box::pin(async move {
                    let _permit = permit;
                    pruning_ctx.check_aborting()?;
                    // 2. prune columns by range index
                    let mut columns_stat = HashMap::with_capacity(column_ids.len());
                    let mut columns_meta = HashMap::with_capacity(column_ids.len());

                    for column_id in &column_ids {
                        if let Some(stat) = segment.stat_col(*column_id) {
                            let stat = stat.index(block_idx).unwrap();
                            let stat = stat.as_tuple().unwrap();
                            let min = stat[0].to_owned();
                            let max = stat[1].to_owned();
                            let null_count = stat[2].as_number().unwrap().as_u_int64().unwrap();
                            let in_memory_size = stat[3].as_number().unwrap().as_u_int64().unwrap();
                            let distinct_of_values = match stat[4] {
                                ScalarRef::Number(number_scalar) => {
                                    Some(*number_scalar.as_u_int64().unwrap())
                                }
                                ScalarRef::Null => None,
                                _ => unreachable!(),
                            };
                            columns_stat.insert(
                                *column_id,
                                ColumnStatistics::new(
                                    min,
                                    max,
                                    *null_count,
                                    *in_memory_size,
                                    distinct_of_values,
                                ),
                            );
                        }
                    }

                    let row_count = row_count_col[block_idx];
                    let range_input = RangeIndexInput::from_columns(&columns_stat)
                        .with_row_count(Some(row_count));
                    let range = range_pruner.evaluate(&range_input, None);
                    let prewhere_all_true = pruning_ctx
                        .prewhere_all_true
                        .as_ref()
                        .is_some_and(|prewhere| prewhere.evaluate(range, &range_input, None));
                    if range == RangeResult::Drop
                        || runtime_scan_filters.should_prune(
                            RuntimeScanStatistics::from_columns(Some(&columns_stat))
                                .with_row_count(Some(row_count)),
                        )
                    {
                        return Ok::<_, ErrorCode>(());
                    }

                    if let Some(pruner) = runtime_stats_pruner.as_ref() {
                        if pruner.should_prune(Some(&columns_stat), row_count as usize) {
                            return Ok(());
                        }
                    }

                    let compression = Compression::from_u8(compression_col[block_idx]);
                    let block_size = block_size_col[block_idx];
                    let file_size = file_size_col[block_idx];
                    let location_scalar = bloom_index_location_col.index(block_idx).unwrap();
                    let bloom_filter_index_location = match location_scalar {
                        ScalarRef::Null => None,
                        ScalarRef::Tuple(tuple) => {
                            if tuple.len() != 2 {
                                unreachable!()
                            }
                            Some((
                                tuple[0].as_string().unwrap().to_string(),
                                *tuple[1].as_number().unwrap().as_u_int64().unwrap(),
                            ))
                        }
                        _ => unreachable!(),
                    };
                    let bloom_filter_index_size = bloom_index_size_col[block_idx];

                    // Bloom filter pruning, which keeps a block where the filters are true for
                    // every row.
                    if let Some(bloom_pruner) =
                        bloom_pruner.filter(|_| range != RangeResult::KeepAll)
                    {
                        // used to rebuild bloom index
                        let block_read_info = BlockReadInfo {
                            location: location_path.clone(),
                            row_count,
                            col_metas: columns_meta.clone(),
                            compression,
                            block_size,
                        };

                        let index_files = bloom_filter_index_location
                            .as_ref()
                            .map(|location| BloomIndexFile {
                                location,
                                size: bloom_filter_index_size,
                                column_ids: column_ids.clone(),
                            })
                            .into_iter()
                            .collect::<Vec<_>>();
                        if !bloom_pruner
                            .should_keep(&index_files, &columns_stat, Some(&block_read_info))
                            .await
                        {
                            return Ok(());
                        }
                    }

                    let inverted_index_matches = match inverted_index.as_deref() {
                        Some((inverted_index_pruner, text_metas)) => {
                            let matches = inverted_index_pruner
                                .should_keep(
                                    &pruning_ctx,
                                    inverted_index_metas.as_deref(),
                                    row_count,
                                    block_size,
                                    file_size,
                                    async |reader, settings| {
                                        let load = text_column_metas(
                                            &pruning_ctx,
                                            reader,
                                            &segment,
                                            &segment_location.location.0,
                                        );
                                        let col_metas =
                                            block_text_metas(text_metas, block_idx, load).await?;
                                        let files = [BlockDataFile {
                                            location: &location_path,
                                            col_metas: &col_metas,
                                            compression,
                                        }];
                                        let data = reader
                                            .read_files_by_merge_io(settings, &files, &None)
                                            .await?;
                                        reader.deserialize_files(
                                            row_count as usize,
                                            &files,
                                            data.columns_chunks()?,
                                            &FuseStorageFormat::Parquet,
                                        )
                                    },
                                )
                                .await?;
                            if matches.is_none() {
                                return Ok(());
                            }
                            matches
                        }
                        None => None,
                    };

                    // Get create_on value
                    let create_on = create_on_col.index(block_idx).unwrap();
                    let create_on = match create_on {
                        ScalarRef::Null => None,
                        ScalarRef::Number(number_scalar) => Some(
                            DateTime::from_timestamp(*number_scalar.as_int64().unwrap(), 0)
                                .unwrap(),
                        ),
                        _ => unreachable!(),
                    };

                    let block_meta_index = BlockMetaIndex {
                        segment_idx: segment_location.segment_idx,
                        block_idx,
                        range: None,
                        block_id: block_id_in_segment(block_num, block_idx),
                        block_location: location_path.clone(),
                        segment_location: segment_location.location.0.clone(),
                        snapshot_location: segment_location.snapshot_loc.clone(),
                        inverted_index_matches,
                        vector_index_matches: None,
                        virtual_block_meta: None,
                        prewhere_all_true,
                    };

                    // Collect column metadata
                    for column_id in &column_ids {
                        if let Some(meta) = segment.meta_col(*column_id) {
                            columns_meta.insert(*column_id, column_meta(&meta, block_idx));
                        }
                    }

                    let part_info = FuseBlockPartInfo::create(
                        location_path,
                        bloom_filter_index_location,
                        bloom_filter_index_size,
                        row_count,
                        columns_meta,
                        Some(columns_stat),
                        compression,
                        None, // TODO(Sky): sort_min_max
                        Some(block_meta_index),
                        create_on,
                        vec![],
                    );

                    let _ = sender.send(Ok(part_info)).await;
                    Ok(())
                })
            });
        }

        // Execute all pruning tasks in parallel
        if !pruning_tasks.is_empty() {
            // Wait for all tasks to complete and propagate both join errors and pruning errors.
            self.block_pruner
                .pruning_ctx
                .run_tasks(pruning_semaphore.clone(), pruning_tasks)
                .await?;
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use futures::future::join_all;

    use super::*;

    #[tokio::test]
    async fn text_metas_loaded_once_per_segment_even_on_error() {
        let attempts = Cell::new(0);
        let error = ErrorCode::StorageOther("failed to load text metadata");
        for fail in [true, false] {
            let cache = OnceCell::new();
            let results = join_all((0..64).map(|block_idx| {
                block_text_metas(&cache, block_idx, async {
                    attempts.set(attempts.get() + 1);
                    tokio::task::yield_now().await;
                    if fail {
                        return Err(error.clone());
                    }
                    Ok(HashMap::new())
                })
            }))
            .await;
            assert_eq!(attempts.replace(0), 1);
            for result in results {
                if fail {
                    let err = result.unwrap_err();
                    assert_eq!(err.code(), error.code());
                    assert_eq!(err.message(), error.message());
                } else {
                    assert!(result.unwrap().is_empty());
                }
            }
        }
    }
}
