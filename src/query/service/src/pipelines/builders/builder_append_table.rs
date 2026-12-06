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
use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::LimitType;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::Scalar;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::group_hash_entries;
use databend_common_meta_app::schema::UpdateStreamMetaReq;
use databend_common_meta_app::schema::UpsertTableCopiedFileReq;
use databend_common_pipeline::basic::Exchange;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::sorts::SortedBlockIterator;
use databend_common_pipeline_transforms::sorts::TransformSortPartial;
use databend_common_pipeline_transforms::sorts::sort_merge;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storages_fuse::FuseTable;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use parking_lot::RwLock;

use crate::pipelines::PipelineBuilder;
use crate::pipelines::builders::SortPipelineBuilder;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

const MIN_SALT_THRESHOLD_BYTES: u64 = 64 * 1024 * 1024;
const MIN_SALT_STRIPE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_CLUSTERED_LANE_SORT_RUN_BYTES: usize = 128 * 1024 * 1024;
const MAX_UNCLUSTERED_LANE_SORT_RUN_BYTES: usize = 100 * 1024 * 1024;

/// Computes the per-lane in-memory buffer budget for [`TransformBoundedMergeSort`].
///
/// Returns `None` when `max_mem` cannot accommodate at least one `min_bytes_per_block`
/// buffer per lane (at 25% of `max_mem` across all lanes), instructing the caller to
/// fall back to the spillable local full-sort pipeline.
fn compute_lane_sort_budget(
    max_mem: usize,
    max_threads: usize,
    block_thresholds: &BlockThresholds,
    has_linear_cluster: bool,
) -> Option<usize> {
    let min_block_bytes = block_thresholds.min_bytes_per_block.max(1);
    let cap_bytes = if has_linear_cluster {
        MAX_CLUSTERED_LANE_SORT_RUN_BYTES.max(min_block_bytes)
    } else {
        MAX_UNCLUSTERED_LANE_SORT_RUN_BYTES.max(min_block_bytes)
    };
    if max_mem == 0 {
        return Some(cap_bytes);
    }
    let per_lane_mem = max_mem / (max_threads.max(1).saturating_mul(4));
    if per_lane_mem < min_block_bytes {
        return None;
    }
    Some(per_lane_mem.min(cap_bytes))
}

struct PartitionKeyExchange {
    key_offsets: Vec<usize>,
    /// Cumulative in-memory bytes routed per exact partition hash.
    /// Read-lock fast path avoids contention after a partition is first seen.
    partition_bytes: RwLock<HashMap<u64, AtomicU64>>,
    /// Bytes a partition accumulates in its primary lane before salting starts.
    salt_threshold_bytes: u64,
    /// Stripe size per lane rotation once a partition exceeds `salt_threshold_bytes + salt_stripe_bytes`.
    salt_stripe_bytes: u64,
}

impl PartitionKeyExchange {
    fn new(key_offsets: Vec<usize>, salt_threshold_bytes: u64, salt_stripe_bytes: u64) -> Self {
        Self {
            key_offsets,
            partition_bytes: RwLock::new(HashMap::new()),
            salt_threshold_bytes,
            salt_stripe_bytes: salt_stripe_bytes.max(1),
        }
    }

    fn add_partition_bytes(&self, hash: u64, bytes: u64) -> u64 {
        {
            let map = self.partition_bytes.read();
            if let Some(counter) = map.get(&hash) {
                return counter.fetch_add(bytes, Ordering::Relaxed);
            }
        }
        let mut map = self.partition_bytes.write();
        map.entry(hash)
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(bytes, Ordering::Relaxed)
    }

    fn select_lane(&self, hash: u64, bytes: u64, n: usize) -> usize {
        let base_lane = (hash % n as u64) as usize;
        if n <= 1 || self.salt_threshold_bytes == 0 {
            return base_lane;
        }
        let prev = self.add_partition_bytes(hash, bytes);
        let salt_start = self
            .salt_threshold_bytes
            .saturating_add(self.salt_stripe_bytes);
        if prev < salt_start {
            base_lane
        } else {
            let stripe = ((prev - self.salt_threshold_bytes) / self.salt_stripe_bytes) as usize;
            (base_lane + stripe) % n
        }
    }
}

impl Exchange for PartitionKeyExchange {
    const NAME: &'static str = "PartitionKey";

    fn partition(&self, data_block: DataBlock, n: usize) -> Result<Vec<DataBlock>> {
        if n <= 1 || data_block.is_empty() {
            let mut out = vec![DataBlock::empty(); n.max(1)];
            out[0] = data_block;
            return Ok(out);
        }

        let hash_columns = ProjectedBlock::project(&self.key_offsets, &data_block);
        let mut hashes = vec![0u64; data_block.num_rows()];
        group_hash_entries(hash_columns, &mut hashes);

        let first_hash = hashes[0];
        let block_bytes = data_block.memory_size() as u64;
        if hashes.iter().all(|&h| h == first_hash) {
            // Single-partition block fast path: route whole block without deep-copying via scatter.
            let lane = self.select_lane(first_hash, block_bytes, n);
            let mut out = vec![DataBlock::empty(); n];
            out[lane] = data_block;
            return Ok(out);
        }

        let num_rows = hashes.len() as u64;
        let mut counts: HashMap<u64, u64> = HashMap::new();
        for &h in &hashes {
            *counts.entry(h).or_insert(0) += 1;
        }
        let mut lane_by_hash: HashMap<u64, u64> = HashMap::with_capacity(counts.len());
        for (h, count) in counts {
            let part_bytes = ((block_bytes as u128 * count as u128) / num_rows as u128) as u64;
            let lane = self.select_lane(h, part_bytes.max(1), n) as u64;
            lane_by_hash.insert(h, lane);
        }
        let indices = hashes
            .into_iter()
            .map(|h| lane_by_hash[&h])
            .collect::<Vec<_>>();
        DataBlock::scatter(&data_block, &indices, n)
    }
}

struct PartitionSortBucket {
    blocks: Vec<DataBlock>,
    bytes: usize,
    seq: u64,
}

enum PendingFlush {
    None,
    Ready(Vec<DataBlock>),
    Merging(SortedBlockIterator),
    Direct(std::vec::IntoIter<DataBlock>),
}

fn row_partition_key(block: &DataBlock, offsets: &[usize], row: usize) -> Vec<Scalar> {
    let mut key = Vec::with_capacity(offsets.len());
    for &offset in offsets {
        key.push(block.get_by_offset(offset).index(row).unwrap().to_owned());
    }
    key
}

/// Streaming bounded-memory per-partition merge sort for table write lanes.
///
/// Groups incoming partially-sorted blocks by partition key into bounded per-lane memory.
/// When total buffered bytes reach `max_buffer_bytes`, only the largest partition bucket is
/// evicted and streamed out (via `sort_merge` in `block_size` chunks for clustered tables,
/// or directly for unclustered tables), keeping smaller partitions buffered so they are not
/// fragmented across runs. Writes smaller than `max_buffer_bytes` per lane flush once at EOF.
struct TransformBoundedMergeSort {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    schema: DataSchemaRef,
    sort_desc: Vec<SortColumnDescription>,
    partition_key_offsets: Vec<usize>,
    has_linear_cluster: bool,
    block_size: usize,
    max_buffer_bytes: usize,
    enable_fixed_rows: bool,
    enable_loser_tree: bool,

    buckets: HashMap<Vec<Scalar>, PartitionSortBucket>,
    total_buffered_bytes: usize,
    next_seq: u64,
    pending_input: Option<DataBlock>,
    pending_flush: PendingFlush,
    output_data: Option<DataBlock>,
}

impl TransformBoundedMergeSort {
    #[allow(clippy::too_many_arguments)]
    fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        schema: DataSchemaRef,
        sort_desc: Vec<SortColumnDescription>,
        partition_key_offsets: Vec<usize>,
        has_linear_cluster: bool,
        block_size: usize,
        max_buffer_bytes: usize,
        enable_fixed_rows: bool,
        enable_loser_tree: bool,
    ) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(Self {
            input,
            output,
            schema,
            sort_desc,
            partition_key_offsets,
            has_linear_cluster,
            block_size: block_size.max(1),
            max_buffer_bytes: max_buffer_bytes.max(1),
            enable_fixed_rows,
            enable_loser_tree,
            buckets: HashMap::new(),
            total_buffered_bytes: 0,
            next_seq: 0,
            pending_input: None,
            pending_flush: PendingFlush::None,
            output_data: None,
        }))
    }

    fn push_partition_block(&mut self, key: Vec<Scalar>, block: DataBlock) {
        let bytes = block.memory_size();
        self.total_buffered_bytes = self.total_buffered_bytes.saturating_add(bytes);
        let next_seq = &mut self.next_seq;
        let bucket = self.buckets.entry(key).or_insert_with(|| {
            let seq = *next_seq;
            *next_seq += 1;
            PartitionSortBucket {
                blocks: Vec::new(),
                bytes: 0,
                seq,
            }
        });
        bucket.bytes = bucket.bytes.saturating_add(bytes);
        bucket.blocks.push(block);
    }

    fn ingest_block(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        let num_rows = block.num_rows();
        let first_key = row_partition_key(&block, &self.partition_key_offsets, 0);
        let last_key = if num_rows == 1 {
            first_key.clone()
        } else {
            row_partition_key(&block, &self.partition_key_offsets, num_rows - 1)
        };
        if first_key == last_key {
            // Upstream TransformSortPartial ordered rows by partition key first, so equal
            // first and last keys guarantee a single-partition block without scanning or copying.
            self.push_partition_block(first_key, block);
            return Ok(());
        }

        let mut keys: Vec<Vec<Scalar>> = Vec::new();
        let mut indices: Vec<u64> = Vec::with_capacity(num_rows);
        let mut cur_key = first_key;
        let mut cur_idx = 0u64;
        keys.push(cur_key.clone());
        indices.push(0);

        for row in 1..num_rows {
            let key = row_partition_key(&block, &self.partition_key_offsets, row);
            if key != cur_key {
                cur_key = key;
                cur_idx = keys.len() as u64;
                keys.push(cur_key.clone());
            }
            indices.push(cur_idx);
        }

        // Scatter produces compact per-partition blocks that own their buffers so
        // evicting one partition releases its memory immediately.
        let parts = DataBlock::scatter(&block, &indices, keys.len())?;
        for (key, part_block) in keys.into_iter().zip(parts) {
            if !part_block.is_empty() {
                self.push_partition_block(key, part_block);
            }
        }
        Ok(())
    }

    fn take_largest_bucket(&mut self) -> Option<Vec<DataBlock>> {
        let key = self
            .buckets
            .iter()
            .max_by_key(|(_, b)| (b.bytes, Reverse(b.seq)))
            .map(|(k, _)| k.clone())?;
        let bucket = self.buckets.remove(&key)?;
        self.total_buffered_bytes = self.total_buffered_bytes.saturating_sub(bucket.bytes);
        Some(bucket.blocks)
    }

    fn take_oldest_bucket(&mut self) -> Option<Vec<DataBlock>> {
        let key = self
            .buckets
            .iter()
            .min_by_key(|(_, b)| b.seq)
            .map(|(k, _)| k.clone())?;
        let bucket = self.buckets.remove(&key)?;
        self.total_buffered_bytes = self.total_buffered_bytes.saturating_sub(bucket.bytes);
        Some(bucket.blocks)
    }

    fn start_flush(&mut self, blocks: Vec<DataBlock>) -> Result<()> {
        if blocks.is_empty() {
            return Ok(());
        }
        if !self.has_linear_cluster {
            // Coalesce small blocks of the same partition up to `self.block_size` rows
            // so downstream resize/compaction sees compact single-partition chunks without
            // paying sort-merge overhead.
            let mut chunks: Vec<DataBlock> = Vec::new();
            let mut group: Vec<DataBlock> = Vec::new();
            let mut group_rows = 0usize;
            for block in blocks {
                let rows = block.num_rows();
                if !group.is_empty() && group_rows.saturating_add(rows) > self.block_size {
                    let merged = if group.len() == 1 {
                        group.pop().unwrap()
                    } else {
                        DataBlock::concat(&group)?
                    };
                    chunks.push(merged);
                    group.clear();
                    group_rows = 0;
                }
                group_rows += rows;
                group.push(block);
            }
            if !group.is_empty() {
                let merged = if group.len() == 1 {
                    group.pop().unwrap()
                } else {
                    DataBlock::concat(&group)?
                };
                chunks.push(merged);
            }
            let mut iter = chunks.into_iter();
            if let Some(block) = iter.next() {
                self.output_data = Some(block);
                self.pending_flush = PendingFlush::Direct(iter);
            }
            return Ok(());
        }
        if blocks.len() == 1 && blocks[0].num_rows() <= self.block_size {
            self.output_data = blocks.into_iter().next();
            return Ok(());
        }
        let mut iter = sort_merge(
            self.schema.clone(),
            self.block_size,
            self.sort_desc.clone(),
            blocks,
            self.enable_fixed_rows,
            self.enable_loser_tree,
        )?;
        if let Some(block) = iter.next() {
            self.output_data = Some(block?);
            self.pending_flush = PendingFlush::Merging(iter);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Processor for TransformBoundedMergeSort {
    fn name(&self) -> String {
        "TransformBoundedMergeSort".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(block) = self.output_data.take() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }

        if self.pending_input.is_some() || !matches!(self.pending_flush, PendingFlush::None) {
            return Ok(Event::Sync);
        }

        if self.total_buffered_bytes >= self.max_buffer_bytes {
            if let Some(blocks) = self.take_largest_bucket() {
                self.pending_flush = PendingFlush::Ready(blocks);
                return Ok(Event::Sync);
            }
        }

        if self.input.is_finished() {
            if let Some(blocks) = self.take_oldest_bucket() {
                self.pending_flush = PendingFlush::Ready(blocks);
                return Ok(Event::Sync);
            }
            self.output.finish();
            return Ok(Event::Finished);
        }

        if self.input.has_data() {
            let block = self.input.pull_data().unwrap()?;
            if !block.is_empty() {
                self.pending_input = Some(block);
                return Ok(Event::Sync);
            }
            if self.input.is_finished() {
                if let Some(blocks) = self.take_oldest_bucket() {
                    self.pending_flush = PendingFlush::Ready(blocks);
                    return Ok(Event::Sync);
                }
            }
        }

        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if let Some(block) = self.pending_input.take() {
            self.ingest_block(block)?;
            if self.total_buffered_bytes >= self.max_buffer_bytes {
                if let Some(blocks) = self.take_largest_bucket() {
                    self.start_flush(blocks)?;
                }
            }
            return Ok(());
        }

        match std::mem::replace(&mut self.pending_flush, PendingFlush::None) {
            PendingFlush::None => {}
            PendingFlush::Ready(blocks) => {
                self.start_flush(blocks)?;
            }
            PendingFlush::Merging(mut iter) => {
                if let Some(block) = iter.next() {
                    self.output_data = Some(block?);
                    self.pending_flush = PendingFlush::Merging(iter);
                }
            }
            PendingFlush::Direct(mut iter) => {
                if let Some(block) = iter.next() {
                    self.output_data = Some(block);
                    self.pending_flush = PendingFlush::Direct(iter);
                }
            }
        }
        Ok(())
    }
}

/// This file implements append to table pipeline builder.
impl PipelineBuilder {
    /// Coalesce hash-partitioned writes on the current node. This only regroups rows
    /// within this node: for one writer per partition key across the cluster, callers
    /// must route the same partition keys to one node first (INSERT and COPY do this
    /// with a hash exchange; INSERT ALL and MERGE INTO do not).
    pub fn build_table_write_layout(
        ctx: Arc<QueryContext>,
        pipeline: &mut Pipeline,
        table: Arc<dyn Table>,
    ) -> Result<()> {
        let input_schema = DataSchema::from(&table.schema().remove_virtual_computed_fields());
        Self::build_table_write_layout_with_schema(ctx, pipeline, table.as_ref(), input_schema)
    }

    /// Same as [`Self::build_table_write_layout`] for inputs whose columns differ from the
    /// table schema (MERGE INTO carries stream columns, REPLACE INTO may carry a DELETE WHEN
    /// column). Partition keys are resolved by name.
    pub fn build_table_write_layout_with_schema(
        ctx: Arc<QueryContext>,
        pipeline: &mut Pipeline,
        table: &dyn Table,
        input_schema: DataSchema,
    ) -> Result<()> {
        if table.engine() != "FUSE" {
            return Ok(());
        }
        let fuse_table = FuseTable::try_from_table(table)?;
        if !fuse_table.use_hash_write_distribution() {
            return Ok(());
        }

        let num_input_columns = input_schema.num_fields();
        // Share the key evaluation and sort order with the serialize stage so the
        // lane layout and the persisted cluster statistics describe the same columns.
        let layout = fuse_table.get_cluster_stats_gen(
            ctx.clone(),
            0,
            fuse_table.get_block_thresholds(),
            Arc::new(input_schema),
        )?;
        if layout.partition_key_index.is_empty() {
            return Ok(());
        }

        let key_exprs = match layout.eval_operators.as_slice() {
            [] => Vec::new(),
            [BlockOperator::Map { exprs, .. }] => exprs.clone(),
            _ => {
                return Err(ErrorCode::Internal(
                    "unexpected key evaluation operators for table write layout",
                ));
            }
        };
        // `get_cluster_stats_gen` evaluates partition expressions first, then cluster
        // expressions. Only the partition columns are needed before the exchange; the
        // linear cluster columns are evaluated per lane for the sort. Hilbert and vector
        // keys are not lane sort keys and are not evaluated here.
        let num_partition_exprs = layout
            .partition_key_index
            .iter()
            .filter(|&&offset| offset >= num_input_columns)
            .count();
        let (partition_exprs, cluster_exprs) = key_exprs.split_at(num_partition_exprs);
        debug_assert_eq!(
            layout.out_fields.len(),
            num_input_columns + key_exprs.len() + usize::from(layout.vector_operator().is_some()),
            "out_fields must be the input schema, the evaluated keys, then the vector sort key"
        );
        debug_assert!(
            layout
                .partition_key_index
                .iter()
                .all(|&offset| offset < num_input_columns + num_partition_exprs),
            "partition expressions must be evaluated before cluster expressions"
        );
        debug_assert!(
            key_exprs
                .iter()
                .zip(&layout.out_fields[num_input_columns..])
                .all(|(expr, field)| expr.data_type() == field.data_type()),
            "evaluated key fields must follow the expression order"
        );
        let cluster_exprs = if layout.is_linear() {
            cluster_exprs.to_vec()
        } else {
            Vec::new()
        };
        let num_partition_columns = num_input_columns + partition_exprs.len();
        let num_sort_columns = num_partition_columns + cluster_exprs.len();
        let fields = layout.out_fields[..num_sort_columns].to_vec();

        // Sort each lane by the partition key, then by the linear cluster key, so a
        // partition's blocks within a lane do not overlap on the cluster key.
        let mut sort_desc: Vec<SortColumnDescription> = Vec::new();
        let mut push_key = |offset: usize| {
            if sort_desc.iter().all(|desc| desc.offset != offset) {
                sort_desc.push(SortColumnDescription {
                    offset,
                    asc: true,
                    nulls_first: false,
                });
            }
        };
        layout.partition_key_index.iter().for_each(|&i| push_key(i));
        if layout.is_linear() {
            layout.sort_descs().iter().for_each(|d| push_key(d.offset));
        }

        let func_ctx = ctx.get_function_context()?;
        if !partition_exprs.is_empty() {
            let op = BlockOperator::Map {
                exprs: partition_exprs.to_vec(),
                projections: None,
            };
            pipeline.add_transformer(|| {
                CompoundBlockOperator::new(vec![op.clone()], func_ctx.clone(), num_input_columns)
            });
        }

        let settings = ctx.get_settings();
        let max_threads = settings.get_max_threads()? as usize;
        let block_thresholds = table.get_block_thresholds();
        let has_linear_cluster = layout.is_linear() && !layout.sort_descs().is_empty();
        let salt_threshold_bytes =
            (block_thresholds.max_bytes_per_block as u64).max(MIN_SALT_THRESHOLD_BYTES);
        let salt_stripe_bytes =
            (block_thresholds.min_bytes_per_block as u64).max(MIN_SALT_STRIPE_BYTES);
        let partition_key_offsets = layout.partition_key_index;
        pipeline.exchange(
            max_threads,
            Arc::new(PartitionKeyExchange::new(
                partition_key_offsets.clone(),
                salt_threshold_bytes,
                salt_stripe_bytes,
            )),
        )?;

        if !cluster_exprs.is_empty() {
            let op = BlockOperator::Map {
                exprs: cluster_exprs,
                projections: None,
            };
            pipeline.add_transformer(|| {
                CompoundBlockOperator::new(
                    vec![op.clone()],
                    func_ctx.clone(),
                    num_partition_columns,
                )
            });
        }

        let sort_schema = DataSchemaRefExt::create(fields);
        let enable_fixed_rows = settings.get_enable_fixed_rows_sort()?;
        let enable_loser_tree = settings.get_enable_loser_tree_merge_sort()?;
        let max_mem = settings.get_max_memory_usage()? as usize;
        let merge_block_rows = (settings.get_max_block_size()? as usize)
            .clamp(1, block_thresholds.max_rows_per_block.max(1));

        if let Some(run_budget_bytes) =
            compute_lane_sort_budget(max_mem, max_threads, &block_thresholds, has_linear_cluster)
        {
            let sort_desc_arc: Arc<[SortColumnDescription]> = sort_desc.clone().into();
            pipeline.add_transformer(|| {
                TransformSortPartial::new(LimitType::None, sort_desc_arc.clone())
            });
            pipeline.add_transform(|input, output| {
                Ok(TransformBoundedMergeSort::create(
                    input,
                    output,
                    sort_schema.clone(),
                    sort_desc.clone(),
                    partition_key_offsets.clone(),
                    has_linear_cluster,
                    merge_block_rows,
                    run_budget_bytes,
                    enable_fixed_rows,
                    enable_loser_tree,
                ))
            })?;
        } else {
            let sort_builder = SortPipelineBuilder::create(
                ctx.clone(),
                sort_schema,
                sort_desc.into(),
                None,
                enable_fixed_rows,
            )?
            .with_block_size_hit(merge_block_rows);
            sort_builder.build_local_full_sort_pipeline(pipeline, false)?;
        }

        if num_sort_columns > num_input_columns {
            let projection = (0..num_input_columns).collect::<Vec<_>>();
            pipeline.add_transformer(|| {
                CompoundBlockOperator::new(
                    vec![BlockOperator::Project {
                        projection: projection.clone(),
                    }],
                    func_ctx.clone(),
                    num_sort_columns,
                )
            });
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn build_append2table_with_commit_pipeline(
        ctx: Arc<QueryContext>,
        main_pipeline: &mut Pipeline,
        table: Arc<dyn Table>,
        source_schema: DataSchemaRef,
        copied_files: Option<UpsertTableCopiedFileReq>,
        update_stream_meta: Vec<UpdateStreamMetaReq>,
        overwrite: bool,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        Self::fill_and_reorder_columns(ctx.clone(), main_pipeline, table.clone(), source_schema)?;
        Self::build_table_write_layout(ctx.clone(), main_pipeline, table.clone())?;

        table.append_data(ctx.clone(), main_pipeline, table_meta_timestamps)?;
        table.commit_insertion(
            ctx,
            main_pipeline,
            copied_files,
            update_stream_meta,
            overwrite,
            None,
            table_meta_timestamps,
        )?;

        Ok(())
    }

    pub fn build_append2table_without_commit_pipeline(
        ctx: Arc<QueryContext>,
        main_pipeline: &mut Pipeline,
        table: Arc<dyn Table>,
        source_schema: DataSchemaRef,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        Self::fill_and_reorder_columns(ctx.clone(), main_pipeline, table.clone(), source_schema)?;
        // This layout is local to each writer. Distributed COPY does not yet route
        // partition keys across nodes, so one partition may retain a tail block
        // from each worker.
        Self::build_table_write_layout(ctx.clone(), main_pipeline, table.clone())?;

        table.append_data(ctx, main_pipeline, table_meta_timestamps)?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use databend_common_expression::DataField;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_pipeline::core::port::connect;

    use super::*;

    fn int_block(p: Vec<i32>, c: Vec<i32>) -> DataBlock {
        DataBlock::new_from_columns(vec![Int32Type::from_data(p), Int32Type::from_data(c)])
    }

    fn int_schema() -> DataSchemaRef {
        DataSchemaRefExt::create(vec![
            DataField::new("p", DataType::Number(NumberDataType::Int32)),
            DataField::new("c", DataType::Number(NumberDataType::Int32)),
        ])
    }

    fn int_sort_desc() -> Vec<SortColumnDescription> {
        vec![
            SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            },
            SortColumnDescription {
                offset: 1,
                asc: true,
                nulls_first: false,
            },
        ]
    }

    type EmittedChunks = Vec<Vec<(i32, i32)>>;

    fn drive_bounded_merge_sort(
        blocks: Vec<DataBlock>,
        has_linear_cluster: bool,
        block_size: usize,
        max_buffer_bytes: usize,
    ) -> Result<(EmittedChunks, bool)> {
        let input = InputPort::create();
        let upstream = OutputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        downstream.set_need_data();

        let mut proc = TransformBoundedMergeSort {
            input,
            output,
            schema: int_schema(),
            sort_desc: int_sort_desc(),
            partition_key_offsets: vec![0],
            has_linear_cluster,
            block_size,
            max_buffer_bytes,
            enable_fixed_rows: true,
            enable_loser_tree: true,
            buckets: HashMap::new(),
            total_buffered_bytes: 0,
            next_seq: 0,
            pending_input: None,
            pending_flush: PendingFlush::None,
            output_data: None,
        };

        let mut pending = blocks.into_iter();
        let mut emitted: Vec<Vec<(i32, i32)>> = Vec::new();
        let mut flushed_before_eof = false;
        let mut eof_sent = false;

        loop {
            match proc.event()? {
                Event::NeedData => {
                    if let Some(b) = pending.next() {
                        upstream.push_data(Ok(b));
                    } else {
                        eof_sent = true;
                        upstream.finish();
                    }
                }
                Event::NeedConsume => {
                    if downstream.has_data() {
                        if !eof_sent {
                            flushed_before_eof = true;
                        }
                        let b = downstream.pull_data().unwrap()?;
                        let mut rows = Vec::with_capacity(b.num_rows());
                        for row in 0..b.num_rows() {
                            let Scalar::Number(NumberScalar::Int32(p)) =
                                b.get_by_offset(0).index(row).unwrap().to_owned()
                            else {
                                panic!("unexpected partition scalar");
                            };
                            let Scalar::Number(NumberScalar::Int32(c)) =
                                b.get_by_offset(1).index(row).unwrap().to_owned()
                            else {
                                panic!("unexpected cluster scalar");
                            };
                            rows.push((p, c));
                        }
                        emitted.push(rows);
                        downstream.set_need_data();
                    }
                }
                Event::Sync => proc.process()?,
                Event::Async => unreachable!(),
                Event::Finished => break,
            }
        }
        Ok((emitted, flushed_before_eof))
    }

    #[test]
    fn test_compute_lane_sort_budget() {
        let defaults = BlockThresholds::default();
        let gib = 1024 * 1024 * 1024;
        let mib = 1024 * 1024;

        // Default thresholds (min=100MiB, max=250MiB), 16 threads, 8 GiB:
        // must respect max_mem / (threads * 4) = 128 MiB instead of clamping up to 500 MiB.
        let budget = compute_lane_sort_budget(8 * gib, 16, &defaults, true).unwrap();
        assert!(budget <= (8 * gib) / (16 * 4));
        assert!(budget >= defaults.min_bytes_per_block);
        assert_eq!(budget, 128 * mib);

        let unclustered = compute_lane_sort_budget(8 * gib, 16, &defaults, false).unwrap();
        assert_eq!(unclustered, defaults.min_bytes_per_block);

        // When per-lane memory cannot hold even one min_bytes_per_block, fall back to spillable sort.
        assert_eq!(compute_lane_sort_budget(4 * gib, 16, &defaults, true), None);
        assert_eq!(
            compute_lane_sort_budget(4 * gib, 16, &defaults, false),
            None
        );

        // Large memory is still capped per lane.
        assert_eq!(
            compute_lane_sort_budget(128 * gib, 16, &defaults, true),
            Some(MAX_CLUSTERED_LANE_SORT_RUN_BYTES)
        );
        assert_eq!(
            compute_lane_sort_budget(0, 16, &defaults, true),
            Some(MAX_CLUSTERED_LANE_SORT_RUN_BYTES)
        );
    }

    #[test]
    fn test_partition_key_exchange_pins_cold_and_salts_hot_partition() -> Result<()> {
        let exchange = PartitionKeyExchange::new(vec![0], 1000, 500);
        let n = 4;

        // Partition slightly above threshold (1.2x = 1200 bytes) stays pinned to primary lane
        // because salting waits for a full stripe beyond threshold.
        let b1 = int_block(vec![7; 100], (0..100).collect()); // 800 bytes
        let b2 = int_block(vec![7; 50], (0..50).collect()); // 400 bytes (total 1200 = 1.2x)
        let out1 = exchange.partition(b1, n)?;
        let primary_lane = out1
            .iter()
            .enumerate()
            .find(|(_, b)| !b.is_empty())
            .map(|(i, _)| i)
            .unwrap();
        let out2 = exchange.partition(b2, n)?;
        assert_eq!(out2[primary_lane].num_rows(), 50);

        // Two distinct hashes that share the same low 10 bits (hash & 1023) must not collide.
        let h1 = 42u64;
        let h2 = 42u64 + 1024;
        assert_eq!(h1 & 1023, h2 & 1023);
        let lane_h1_a = exchange.select_lane(h1, 900, n);
        let lane_h2_a = exchange.select_lane(h2, 900, n);
        let lane_h1_b = exchange.select_lane(h1, 200, n);
        let lane_h2_b = exchange.select_lane(h2, 200, n);
        assert_eq!(lane_h1_a, lane_h1_b);
        assert_eq!(lane_h2_a, lane_h2_b);

        // Hot partition exceeding threshold + stripe rotates across all lanes.
        let mut seen_lanes = HashSet::new();
        seen_lanes.insert(primary_lane);
        for _ in 0..8 {
            let b = int_block(vec![7; 100], (0..100).collect());
            let out = exchange.partition(b, n)?;
            let lanes: Vec<usize> = out
                .iter()
                .enumerate()
                .filter(|(_, blk)| !blk.is_empty())
                .map(|(i, _)| i)
                .collect();
            assert_eq!(lanes.len(), 1);
            seen_lanes.insert(lanes[0]);
        }
        assert_eq!(
            seen_lanes.len(),
            n,
            "hot single partition should spread across all lanes"
        );
        Ok(())
    }

    #[test]
    fn test_bounded_merge_sort_streams_runs_and_preserves_order() -> Result<()> {
        let block1 = int_block(vec![1, 1], vec![10, 30]);
        let block2 = int_block(vec![1, 1], vec![20, 40]);
        let block3 = int_block(vec![1, 1], vec![5, 15]);
        let budget = block1.memory_size() + block2.memory_size();

        let (runs, flushed_before_eof) =
            drive_bounded_merge_sort(vec![block1, block2, block3], true, 4, budget)?;

        assert!(
            flushed_before_eof,
            "bounded merge sort must flush a run before EOF when budget is reached"
        );
        assert_eq!(runs, vec![vec![(1, 10), (1, 20), (1, 30), (1, 40)], vec![
            (1, 5),
            (1, 15)
        ],]);
        Ok(())
    }

    #[test]
    fn test_bounded_merge_sort_streams_in_max_block_size_chunks() -> Result<()> {
        // Three pre-sorted input blocks of 4 rows each (12 rows total).
        // With block_size = 3, sort_merge must stream 4 sorted chunks of <= 3 rows
        // instead of materializing a single 12-row monolithic block.
        let b1 = int_block(vec![1, 1, 1, 1], vec![1, 4, 7, 10]);
        let b2 = int_block(vec![1, 1, 1, 1], vec![2, 5, 8, 11]);
        let b3 = int_block(vec![1, 1, 1, 1], vec![3, 6, 9, 12]);
        let large_budget = (b1.memory_size() + b2.memory_size() + b3.memory_size()) * 4;

        let (chunks, flushed_before_eof) =
            drive_bounded_merge_sort(vec![b1, b2, b3], true, 3, large_budget)?;

        assert!(!flushed_before_eof);
        assert_eq!(chunks.len(), 4);
        assert!(chunks.iter().all(|c| c.len() <= 3));
        assert_eq!(chunks, vec![
            vec![(1, 1), (1, 2), (1, 3)],
            vec![(1, 4), (1, 5), (1, 6)],
            vec![(1, 7), (1, 8), (1, 9)],
            vec![(1, 10), (1, 11), (1, 12)],
        ]);
        Ok(())
    }

    #[test]
    fn test_bounded_merge_sort_preserves_small_partitions_across_runs() -> Result<()> {
        // Interleave 3 budget-sized hot partition batches with 8 small partitions.
        // Only the hot partition should evict on budget pressure; each of the 8 small
        // partitions must remain buffered and emit a single sorted block at EOF.
        let hot_chunk = int_block(vec![0; 64], (0..64).collect());
        let budget = hot_chunk.memory_size() * 2;

        let mut inputs = Vec::new();
        for run in 0..3 {
            // 8 small partitions (1 row each per run, already sorted by partition key 1..=8).
            let small_p: Vec<i32> = (1..=8).collect();
            let small_c: Vec<i32> = (1..=8).map(|p| (3 - run) * 100 + p).collect();
            inputs.push(int_block(small_p, small_c));
            // Two hot chunks exceed budget and trigger eviction of partition 0 only.
            inputs.push(int_block(
                vec![0; 64],
                (0..64).map(|i| run * 1000 + i).collect(),
            ));
            inputs.push(int_block(
                vec![0; 64],
                (0..64).map(|i| run * 1000 + 64 + i).collect(),
            ));
        }

        let (emitted, flushed_before_eof) = drive_bounded_merge_sort(inputs, true, 128, budget)?;
        assert!(flushed_before_eof);

        let mut blocks_per_partition: HashMap<i32, usize> = HashMap::new();
        let mut rows_per_partition: HashMap<i32, Vec<i32>> = HashMap::new();
        for chunk in emitted {
            let p = chunk[0].0;
            assert!(
                chunk.iter().all(|&(row_p, _)| row_p == p),
                "each emitted block must belong to one partition"
            );
            *blocks_per_partition.entry(p).or_insert(0) += 1;
            rows_per_partition
                .entry(p)
                .or_default()
                .extend(chunk.into_iter().map(|(_, c)| c));
        }

        for small_p in 1..=8 {
            assert_eq!(
                blocks_per_partition.get(&small_p),
                Some(&1),
                "small partition {small_p} should not be fragmented across hot runs"
            );
            assert_eq!(rows_per_partition[&small_p], vec![
                100 + small_p,
                200 + small_p,
                300 + small_p
            ]);
        }
        assert_eq!(rows_per_partition[&0].len(), 3 * 128);
        Ok(())
    }

    #[test]
    fn test_bounded_merge_sort_unclustered_emits_contiguous_partitions() -> Result<()> {
        let b1 = int_block(vec![1, 1, 2, 2], vec![20, 10, 40, 30]);
        let b2 = int_block(vec![1, 2], vec![5, 15]);
        let budget = (b1.memory_size() + b2.memory_size()) * 4;

        let (emitted, _) = drive_bounded_merge_sort(vec![b1, b2], false, 4, budget)?;
        // Unclustered path coalesces each partition's small blocks into a single chunk <= block_size
        // without invoking sort_merge (required by multi-branch INSERT ALL try_resize).
        assert_eq!(emitted.len(), 2);
        assert_eq!(emitted[0], vec![(1, 20), (1, 10), (1, 5)]);
        assert_eq!(emitted[1], vec![(2, 40), (2, 30), (2, 15)]);
        Ok(())
    }

    #[test]
    fn test_bounded_merge_sort_slices_single_block_and_handles_null_partition_keys() -> Result<()> {
        // 1) Single block exceeding block_size is streamed in <= block_size chunks.
        let single = int_block(vec![1; 7], vec![10, 20, 30, 40, 50, 60, 70]);
        let (chunks, _) = drive_bounded_merge_sort(vec![single], true, 3, 1024 * 1024)?;
        let chunk_lens: Vec<usize> = chunks.iter().map(Vec::len).collect();
        assert_eq!(chunk_lens, vec![3, 3, 1]);

        // 2) Nullable + composite partition keys group NULLs cleanly without panic.
        let schema = DataSchemaRefExt::create(vec![
            DataField::new(
                "p1",
                DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
            ),
            DataField::new("p2", DataType::Number(NumberDataType::Int32)),
            DataField::new("c", DataType::Number(NumberDataType::Int32)),
        ]);
        let sort_desc = vec![
            SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            },
            SortColumnDescription {
                offset: 1,
                asc: true,
                nulls_first: false,
            },
            SortColumnDescription {
                offset: 2,
                asc: true,
                nulls_first: false,
            },
        ];
        let b1 = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(vec![Some(1), Some(1), None, None]),
            Int32Type::from_data(vec![10, 10, 20, 20]),
            Int32Type::from_data(vec![5, 15, 2, 8]),
        ]);
        let b2 = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(vec![None, None]),
            Int32Type::from_data(vec![20, 20]),
            Int32Type::from_data(vec![1, 9]),
        ]);

        let input = InputPort::create();
        let upstream = OutputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        downstream.set_need_data();

        let mut proc = TransformBoundedMergeSort {
            input,
            output,
            schema,
            sort_desc,
            partition_key_offsets: vec![0, 1],
            has_linear_cluster: true,
            block_size: 8,
            max_buffer_bytes: 1024 * 1024,
            enable_fixed_rows: true,
            enable_loser_tree: true,
            buckets: HashMap::new(),
            total_buffered_bytes: 0,
            next_seq: 0,
            pending_input: None,
            pending_flush: PendingFlush::None,
            output_data: None,
        };

        let mut pending = vec![b1, b2].into_iter();
        let mut null_part_c = Vec::new();
        let mut non_null_part_c = Vec::new();
        loop {
            match proc.event()? {
                Event::NeedData => {
                    if let Some(b) = pending.next() {
                        upstream.push_data(Ok(b));
                    } else {
                        upstream.finish();
                    }
                }
                Event::NeedConsume => {
                    if downstream.has_data() {
                        let b = downstream.pull_data().unwrap()?;
                        for row in 0..b.num_rows() {
                            let p1 = b.get_by_offset(0).index(row).unwrap().to_owned();
                            let Scalar::Number(NumberScalar::Int32(c)) =
                                b.get_by_offset(2).index(row).unwrap().to_owned()
                            else {
                                panic!("unexpected scalar");
                            };
                            if matches!(p1, Scalar::Null) {
                                null_part_c.push(c);
                            } else {
                                non_null_part_c.push(c);
                            }
                        }
                        downstream.set_need_data();
                    }
                }
                Event::Sync => proc.process()?,
                Event::Async => unreachable!(),
                Event::Finished => break,
            }
        }
        assert_eq!(non_null_part_c, vec![5, 15]);
        assert_eq!(null_part_c, vec![1, 2, 8, 9]);
        Ok(())
    }
}
