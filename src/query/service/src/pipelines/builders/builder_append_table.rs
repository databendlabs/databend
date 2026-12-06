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
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::LimitType;
use databend_common_expression::ProjectedBlock;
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

use crate::pipelines::PipelineBuilder;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

const PARTITION_SALT_BUCKETS: usize = 1024;
const MIN_SALT_THRESHOLD_BYTES: u64 = 64 * 1024 * 1024;
const MIN_SALT_STRIPE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_LANE_SORT_RUN_BYTES: usize = 256 * 1024 * 1024;

struct PartitionKeyExchange {
    key_offsets: Vec<usize>,
    /// Cumulative in-memory bytes routed per partition hash bucket.
    /// Lock-free so parallel input pipes do not contend.
    bucket_bytes: Vec<AtomicU64>,
    /// Bytes a partition accumulates in its primary lane before salting starts.
    salt_threshold_bytes: u64,
    /// Stripe size per lane rotation once a partition exceeds `salt_threshold_bytes`.
    salt_stripe_bytes: u64,
}

impl PartitionKeyExchange {
    fn new(key_offsets: Vec<usize>, salt_threshold_bytes: u64, salt_stripe_bytes: u64) -> Self {
        let bucket_bytes = (0..PARTITION_SALT_BUCKETS)
            .map(|_| AtomicU64::new(0))
            .collect();
        Self {
            key_offsets,
            bucket_bytes,
            salt_threshold_bytes,
            salt_stripe_bytes: salt_stripe_bytes.max(1),
        }
    }

    fn select_lane(&self, hash: u64, bytes: u64, n: usize) -> usize {
        let base_lane = (hash % n as u64) as usize;
        if n <= 1 || self.salt_threshold_bytes == 0 {
            return base_lane;
        }
        let slot = (hash as usize) & (PARTITION_SALT_BUCKETS - 1);
        let prev = self.bucket_bytes[slot].fetch_add(bytes, Ordering::Relaxed);
        if prev < self.salt_threshold_bytes {
            base_lane
        } else {
            let stripe = ((prev - self.salt_threshold_bytes) / self.salt_stripe_bytes) as usize + 1;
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

/// Streaming bounded-memory merge sort for table write lanes.
///
/// Buffers partially-sorted blocks up to `max_buffer_bytes` and flushes sorted runs
/// straight to downstream block serialization without spilling to disk. Writes smaller
/// than `max_buffer_bytes` per lane are merged in a single run at EOF, preserving
/// non-overlapping cluster ranges within each partition.
struct TransformBoundedMergeSort {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    schema: DataSchemaRef,
    sort_desc: Vec<SortColumnDescription>,
    block_size: usize,
    max_buffer_bytes: usize,
    enable_fixed_rows: bool,
    enable_loser_tree: bool,

    buffered_blocks: Vec<DataBlock>,
    buffered_bytes: usize,
    pending_merge: bool,
    merging_iter: Option<SortedBlockIterator>,
    output_data: Option<DataBlock>,
}

impl TransformBoundedMergeSort {
    #[allow(clippy::too_many_arguments)]
    fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        schema: DataSchemaRef,
        sort_desc: Vec<SortColumnDescription>,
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
            block_size: block_size.max(1),
            max_buffer_bytes: max_buffer_bytes.max(1),
            enable_fixed_rows,
            enable_loser_tree,
            buffered_blocks: Vec::new(),
            buffered_bytes: 0,
            pending_merge: false,
            merging_iter: None,
            output_data: None,
        }))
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

        if self.pending_merge || self.merging_iter.is_some() {
            return Ok(Event::Sync);
        }

        if self.input.is_finished() {
            if !self.buffered_blocks.is_empty() {
                self.pending_merge = true;
                return Ok(Event::Sync);
            }
            self.output.finish();
            return Ok(Event::Finished);
        }

        if self.input.has_data() {
            let block = self.input.pull_data().unwrap()?;
            if !block.is_empty() {
                self.buffered_bytes = self.buffered_bytes.saturating_add(block.memory_size());
                self.buffered_blocks.push(block);
                if self.buffered_bytes >= self.max_buffer_bytes {
                    self.pending_merge = true;
                    return Ok(Event::Sync);
                }
            }
            if self.input.is_finished() && !self.buffered_blocks.is_empty() {
                self.pending_merge = true;
                return Ok(Event::Sync);
            }
        }

        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if self.pending_merge {
            self.pending_merge = false;
            let blocks = std::mem::take(&mut self.buffered_blocks);
            self.buffered_bytes = 0;
            if blocks.is_empty() {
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
                self.merging_iter = Some(iter);
            }
        } else if let Some(iter) = self.merging_iter.as_mut() {
            match iter.next() {
                Some(block) => self.output_data = Some(block?),
                None => self.merging_iter = None,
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
            (block_thresholds.max_bytes_per_block as u64 / 2).max(MIN_SALT_STRIPE_BYTES);
        let key_offsets = layout.partition_key_index;
        pipeline.exchange(
            max_threads,
            Arc::new(PartitionKeyExchange::new(
                key_offsets,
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
        let min_run_bytes = if has_linear_cluster {
            block_thresholds.max_bytes_per_block.saturating_mul(2)
        } else {
            block_thresholds.max_bytes_per_block
        };
        let max_run_bytes = if has_linear_cluster {
            MAX_LANE_SORT_RUN_BYTES.max(min_run_bytes)
        } else {
            min_run_bytes
        };
        let run_budget_bytes = if max_mem == 0 {
            max_run_bytes
        } else {
            (max_mem / (max_threads.max(1) * 4)).clamp(min_run_bytes, max_run_bytes)
        };
        let sort_desc_arc: Arc<[SortColumnDescription]> = sort_desc.clone().into();
        let target_block_rows = block_thresholds.max_rows_per_block;

        pipeline
            .add_transformer(|| TransformSortPartial::new(LimitType::None, sort_desc_arc.clone()));
        pipeline.add_transform(|input, output| {
            Ok(TransformBoundedMergeSort::create(
                input,
                output,
                sort_schema.clone(),
                sort_desc.clone(),
                target_block_rows,
                run_budget_bytes,
                enable_fixed_rows,
                enable_loser_tree,
            ))
        })?;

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

    #[test]
    fn test_partition_key_exchange_pins_cold_and_salts_hot_partition() -> Result<()> {
        let exchange = PartitionKeyExchange::new(vec![0], 1000, 500);
        let n = 4;

        // First small block (< 1000 bytes) stays in its primary lane.
        let b1 = int_block(vec![7; 50], (0..50).collect());
        assert!(b1.memory_size() < 1000);
        let out1 = exchange.partition(b1, n)?;
        let non_empty1: Vec<usize> = out1
            .iter()
            .enumerate()
            .filter(|(_, b)| !b.is_empty())
            .map(|(i, _)| i)
            .collect();
        assert_eq!(non_empty1.len(), 1);
        let primary_lane = non_empty1[0];

        // Second small block still starts with prev < 1000, stays on primary lane.
        let b2 = int_block(vec![7; 100], (0..100).collect());
        let out2 = exchange.partition(b2, n)?;
        assert_eq!(out2[primary_lane].num_rows(), 100);

        // Subsequent blocks exceed salt_threshold_bytes and rotate across all lanes.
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
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("p", DataType::Number(NumberDataType::Int32)),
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
        ];

        let input = InputPort::create();
        let upstream = OutputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        downstream.set_need_data();

        // Small buffer budget triggers streaming flush after 2 blocks while input is still open.
        let block1 = int_block(vec![1, 1], vec![10, 30]);
        let block2 = int_block(vec![1, 1], vec![20, 40]);
        let block3 = int_block(vec![1, 1], vec![5, 15]);
        let budget = block1.memory_size() + block2.memory_size();

        let mut proc = TransformBoundedMergeSort {
            input,
            output,
            schema,
            sort_desc,
            block_size: 4,
            max_buffer_bytes: budget,
            enable_fixed_rows: true,
            enable_loser_tree: true,
            buffered_blocks: Vec::new(),
            buffered_bytes: 0,
            pending_merge: false,
            merging_iter: None,
            output_data: None,
        };

        let mut pending = vec![block1, block2, block3].into_iter();
        let mut runs: Vec<Vec<i32>> = Vec::new();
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
                        let mut vals = Vec::new();
                        for row in 0..b.num_rows() {
                            let Scalar::Number(NumberScalar::Int32(v)) =
                                b.get_by_offset(1).index(row).unwrap().to_owned()
                            else {
                                panic!("unexpected scalar");
                            };
                            vals.push(v);
                        }
                        runs.push(vals);
                        downstream.set_need_data();
                    }
                }
                Event::Sync => proc.process()?,
                Event::Async => unreachable!(),
                Event::Finished => break,
            }
        }

        assert!(
            flushed_before_eof,
            "bounded merge sort must flush a run before EOF when budget is reached"
        );
        assert_eq!(runs, vec![vec![10, 20, 30, 40], vec![5, 15]]);
        Ok(())
    }
}
