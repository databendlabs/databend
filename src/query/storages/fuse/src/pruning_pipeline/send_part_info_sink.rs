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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use async_channel::Sender;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::TopK;
use databend_common_catalog::plan::VirtualColumnInfo;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_catalog::runtime_filter_info::RuntimeScanStatistics;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::AsyncSink;
use databend_common_pipeline::sinks::AsyncSinker;
use databend_common_storage::ColumnNodes;
use databend_common_storage::StorageMetrics;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_table_meta::meta::BlockMeta;
use parking_lot::Mutex;

use crate::FuseTable;
use crate::io::FuseCaches;
use crate::pruning::FusePruner;
use crate::pruning_pipeline::block_prune_result_meta::BlockPruneResult;

pub struct SendPartCache {
    partitions: Partitions,
    statistics: PartStatistics,
    derterministic_cache_key: Option<String>,
    fuse_pruner: Arc<FusePruner>,
}

pub struct SendPartState {
    cache: Mutex<SendPartCache>,
    limit: AtomicUsize,
    /// Set once the pruning result stops being a function of the plan alone:
    /// the consumer went away, or a runtime scan filter (`LIMIT` reached,
    /// TopN boundary) dropped blocks. Such a result must not be cached under
    /// the deterministic key, since a later query with the same plan may need
    /// the blocks that were skipped.
    incomplete: AtomicBool,
    data_metrics: Arc<StorageMetrics>,
}

impl SendPartState {
    pub fn create(
        derterministic_cache_key: Option<String>,
        limit: Option<usize>,
        fuse_pruner: Arc<FusePruner>,
        data_metrics: Arc<StorageMetrics>,
        partitions_total: usize,
    ) -> Self {
        let mut statistics = PartStatistics::default_exact();
        statistics.partitions_total = partitions_total;
        SendPartState {
            cache: Mutex::new(SendPartCache {
                partitions: Partitions::default(),
                statistics,
                derterministic_cache_key,
                fuse_pruner,
            }),
            limit: AtomicUsize::new(limit.unwrap_or(usize::MAX)),
            incomplete: AtomicBool::new(false),
            data_metrics,
        }
    }

    pub fn get_pruned_stats(&self) -> PartStatistics {
        let mut send_part_cache = self.cache.lock();
        let pruning_stats = send_part_cache.fuse_pruner.pruning_stats();
        send_part_cache.statistics.pruning_stats = pruning_stats;
        send_part_cache.statistics.clone()
    }

    pub fn mark_incomplete(&self) {
        self.incomplete.store(true, Ordering::Release);
    }

    pub fn is_incomplete(&self) -> bool {
        self.incomplete.load(Ordering::Acquire)
    }

    pub fn populating_cache(&self) {
        if self.is_incomplete() {
            return;
        }

        let send_part_cache = self.cache.lock();
        if let Some(cache_key) = &send_part_cache.derterministic_cache_key {
            let cache = &FuseCaches::instance().prune_results;
            if cache.is_enabled() {
                let mut cache_statistics = send_part_cache.statistics.clone();
                cache_statistics.pruning_stats = Default::default();
                cache.fill(
                    cache_key,
                    (cache_statistics, send_part_cache.partitions.clone()),
                );
            }
        }
    }

    pub fn detach_sinker(&self, partitions: &Partitions, statistics: &PartStatistics) {
        let mut send_part_cache = self.cache.lock();
        // concat partitions and statistics
        send_part_cache
            .partitions
            .partitions
            .extend(partitions.partitions.clone());
        send_part_cache.statistics.merge(statistics);
        if !statistics.is_exact {
            send_part_cache.statistics.is_exact = false;
        }
        // the kind is determined by the push_downs, should be same for all partitions
        send_part_cache.partitions.kind = partitions.kind.clone();
        self.data_metrics
            .inc_partitions_total(send_part_cache.statistics.partitions_total as u64);
        self.data_metrics
            .inc_partitions_scanned(send_part_cache.statistics.partitions_scanned as u64);
    }
}

pub struct SendPartInfoSink {
    sender: Option<Sender<Result<PartInfoPtr>>>,
    push_downs: Option<PushDownInfo>,
    top_k: Option<(TopK, Scalar)>,
    schema: TableSchemaRef,
    partitions: Partitions,
    statistics: PartStatistics,
    send_part_state: Arc<SendPartState>,
    runtime_scan_filters: RuntimeScanFilters,
    /// An EXPLAIN-style dry run prunes without any part consumer: the
    /// statistics are the product, so pruning must run to completion instead
    /// of stopping when the receiver disconnects.
    dry_run: bool,
    enable_cache: bool,
}

impl SendPartInfoSink {
    pub fn create(
        input: Arc<InputPort>,
        sender: Sender<Result<PartInfoPtr>>,
        push_downs: Option<PushDownInfo>,
        top_k: Option<(TopK, Scalar)>,
        schema: TableSchemaRef,
        send_part_state: Arc<SendPartState>,
        runtime_scan_filters: RuntimeScanFilters,
        dry_run: bool,
        enable_cache: bool,
    ) -> Result<ProcessorPtr> {
        let partitions = Partitions::default();
        let statistics = PartStatistics::default();
        Ok(ProcessorPtr::create(AsyncSinker::create(
            input,
            SendPartInfoSink {
                sender: Some(sender),
                push_downs,
                top_k,
                schema,
                partitions,
                statistics,
                send_part_state,
                runtime_scan_filters,
                dry_run,
                enable_cache,
            },
        )))
    }
}

#[async_trait::async_trait]
impl AsyncSink for SendPartInfoSink {
    const NAME: &'static str = "SendPartInfoSink";

    async fn on_finish(&mut self) -> Result<()> {
        self.send_part_state
            .detach_sinker(&self.partitions, &self.statistics);
        drop(self.sender.take());
        Ok(())
    }

    async fn consume(&mut self, mut data_block: DataBlock) -> Result<bool> {
        let Some(meta) = data_block.take_meta() else {
            return Err(ErrorCode::Internal(
                "Cannot downcast data block meta to BlockPruneResult".to_string(),
            ));
        };

        let Some(data) = BlockPruneResult::downcast_from(meta) else {
            return Err(ErrorCode::Internal(
                "Cannot downcast data block meta to BlockPruneResult".to_string(),
            ));
        };

        if self.runtime_scan_filters.is_finished() {
            self.send_part_state.mark_incomplete();
            return Ok(true);
        }

        if !self.dry_run && self.sender.as_ref().is_none_or(Sender::is_closed) {
            self.send_part_state.mark_incomplete();
            return Ok(true);
        }

        let table_schema: &TableSchema = &self.schema;
        let arrow_schema = table_schema.into();
        let column_nodes = ColumnNodes::new_from_schema(&arrow_schema, Some(&self.schema));
        let mut block_metas = data.block_metas;
        self.statistics.partitions_scanned += block_metas.len();
        if !self.runtime_scan_filters.is_empty() {
            let filters = &self.runtime_scan_filters;
            let before = block_metas.len();
            block_metas.retain(|(index, meta)| {
                let virtual_stats = index
                    .virtual_block_meta
                    .as_ref()
                    .map(|meta| &meta.virtual_column_stats);
                !filters.should_prune(
                    RuntimeScanStatistics::new(Some(&meta.col_stats), virtual_stats)
                        .with_row_count(Some(meta.row_count)),
                )
            });
            if block_metas.len() != before {
                self.send_part_state.mark_incomplete();
            }

            if let Some((_, order)) = filters.preferred_filter() {
                let mut ranked = Vec::with_capacity(block_metas.len());
                for block_meta in block_metas.drain(..) {
                    let virtual_stats = block_meta
                        .0
                        .virtual_block_meta
                        .as_ref()
                        .map(|meta| &meta.virtual_column_stats);
                    let rank = order
                        .rank(RuntimeScanStatistics::new(
                            Some(&block_meta.1.col_stats),
                            virtual_stats,
                        ))
                        .cloned();
                    ranked.push((rank, block_meta));
                }

                ranked.sort_by(|(left, _), (right, _)| order.compare_ranks(left, right));

                for (_, block_meta) in ranked {
                    block_metas.push(block_meta);
                }
            }
        }

        let block_metas = &block_metas;
        let info_ptr = match self.push_downs.clone() {
            None => self.all_columns_partitions(block_metas),
            Some(extras) => match &extras.projection {
                None => self.all_columns_partitions(block_metas),
                Some(projection) => self.projection_partitions(
                    block_metas,
                    projection,
                    &column_nodes,
                    &extras.output_columns,
                    &extras.virtual_column,
                ),
            },
        };

        if self.enable_cache {
            self.partitions.partitions.extend(info_ptr.clone());
        }

        for info in info_ptr {
            if self.runtime_scan_filters.is_finished() {
                self.send_part_state.mark_incomplete();
                return Ok(true);
            }
            let Some(sender) = &self.sender else {
                break;
            };

            let send_err = if self.runtime_scan_filters.is_empty() {
                sender.send(Ok(info)).await.is_err()
            } else {
                let send_fut = sender.send(Ok(info));
                tokio::pin!(send_fut);
                loop {
                    let rechecks = self.runtime_scan_filters.recheck_notified();
                    if self.runtime_scan_filters.is_finished() {
                        self.send_part_state.mark_incomplete();
                        return Ok(true);
                    }
                    tokio::select! {
                        res = &mut send_fut => break res.is_err(),
                        _ = futures::future::select_all(rechecks) => {}
                    }
                }
            };

            if send_err {
                if self.dry_run {
                    break;
                }
                self.send_part_state.mark_incomplete();
                return Ok(true);
            }
        }

        Ok(false)
    }
}

impl SendPartInfoSink {
    fn all_columns_partitions(
        &mut self,
        block_metas: &[(BlockMetaIndex, Arc<BlockMeta>)],
    ) -> Vec<PartInfoPtr> {
        self.partitions.kind = PartitionsShuffleKind::Mod;
        if self.send_part_state.limit.load(Ordering::SeqCst) == 0 {
            return vec![];
        }
        let mut parts = Vec::with_capacity(block_metas.len());

        for (block_meta_index, block_meta) in block_metas.iter() {
            let virtual_stats = block_meta_index
                .virtual_block_meta
                .as_ref()
                .map(|meta| &meta.virtual_column_stats);
            let stats = RuntimeScanStatistics::new(Some(&block_meta.col_stats), virtual_stats)
                .with_row_count(Some(block_meta.row_count));
            if self.runtime_scan_filters.should_prune(stats) {
                self.send_part_state.mark_incomplete();
                continue;
            }

            let rows = block_meta.row_count as usize;
            let previous_limit = self.send_part_state.limit.fetch_sub(
                rows.min(self.send_part_state.limit.load(Ordering::SeqCst)),
                Ordering::SeqCst,
            );
            parts.push(FuseTable::all_columns_part(
                Some(&self.schema),
                &Some(block_meta_index.to_owned()),
                &self.top_k,
                block_meta,
            ));
            self.statistics.read_rows += rows;
            self.statistics.read_bytes += block_meta.block_size as usize;

            if rows >= previous_limit {
                if rows != previous_limit {
                    self.statistics.is_exact = false;
                }
                break;
            }
        }
        parts
    }

    fn projection_partitions(
        &mut self,
        block_metas: &[(BlockMetaIndex, Arc<BlockMeta>)],
        projection: &Projection,
        column_nodes: &ColumnNodes,
        output_columns: &Option<Projection>,
        virtual_column: &Option<VirtualColumnInfo>,
    ) -> Vec<PartInfoPtr> {
        if self.send_part_state.limit.load(Ordering::SeqCst) == 0 {
            return vec![];
        }

        let mut parts = Vec::with_capacity(block_metas.len());

        // Output columns don't have source columns of virtual columns,
        // which can be ignored if all virtual columns are generated.
        let columns = if let Some(output_columns) = output_columns {
            output_columns.project_column_nodes(column_nodes).unwrap()
        } else {
            projection.project_column_nodes(column_nodes).unwrap()
        };

        for (block_meta_index, block_meta) in block_metas.iter() {
            let virtual_stats = block_meta_index
                .virtual_block_meta
                .as_ref()
                .map(|meta| &meta.virtual_column_stats);
            let stats = RuntimeScanStatistics::new(Some(&block_meta.col_stats), virtual_stats)
                .with_row_count(Some(block_meta.row_count));
            if self.runtime_scan_filters.should_prune(stats) {
                self.send_part_state.mark_incomplete();
                continue;
            }

            let rows = block_meta.row_count as usize;
            let previous_limit = self.send_part_state.limit.fetch_sub(
                rows.min(self.send_part_state.limit.load(Ordering::SeqCst)),
                Ordering::SeqCst,
            );
            parts.push(FuseTable::projection_part(
                block_meta,
                &Some(block_meta_index.to_owned()),
                column_nodes,
                self.top_k.clone(),
                projection,
            ));
            self.statistics.read_rows += rows;
            for column in &columns {
                for column_id in &column.leaf_column_ids {
                    // ignore all deleted field
                    if let Some(col_metas) = block_meta.column_meta(column_id) {
                        let (_, len) = col_metas.offset_length();
                        self.statistics.read_bytes += len as usize;
                    }
                }
            }
            let virtual_block_meta = &block_meta_index.virtual_block_meta;
            if let Some(virtual_column) = virtual_column {
                if let Some(virtual_block_meta) = virtual_block_meta {
                    // Add bytes of virtual columns.
                    for slot in &virtual_block_meta.read_slots {
                        self.statistics.read_bytes += slot.len as usize;
                    }

                    // Check whether source columns can be ignored.
                    // If not, add bytes of source columns.
                    for source_column_id in &virtual_column.source_column_ids {
                        if virtual_block_meta
                            .ignored_source_column_ids
                            .contains(source_column_id)
                        {
                            continue;
                        }
                        if let Some(col_metas) = block_meta.column_meta(source_column_id) {
                            let (_, len) = col_metas.offset_length();
                            self.statistics.read_bytes += len as usize;
                        }
                    }
                } else {
                    // If virtual column meta not exist, all source columns are needed.
                    for source_column_id in &virtual_column.source_column_ids {
                        if let Some(col_metas) = block_meta.column_meta(source_column_id) {
                            let (_, len) = col_metas.offset_length();
                            self.statistics.read_bytes += len as usize;
                        }
                    }
                }
            }

            if rows >= previous_limit {
                if rows != previous_limit {
                    self.statistics.is_exact = false;
                }
                break;
            }
        }

        parts
    }
}
