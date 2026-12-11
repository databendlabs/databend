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

databend_common_tracing::register_module_tag!("[FUSE-RECLUSTER]");

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::SortColumnDescription;
use databend_common_meta_app::schema::TableInfo;
use databend_common_metrics::storage::metrics_inc_recluster_block_bytes_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_block_nums_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_row_nums_to_read;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::OrderedBlockCompactBuilder;
use databend_common_pipeline_transforms::TransformCompactBlock;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::columns::TransformAddStreamColumns;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_settings::FlightCompression;
use databend_common_sql::StreamContext;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::route_key_to_bucket;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::builders::SortPipelineBuilder;
use crate::servers::flight::v1::exchange::DataExchange;
use crate::servers::flight::v1::exchange::ExchangeInjector;
use crate::servers::flight::v1::exchange::ExchangeSorting;
use crate::servers::flight::v1::exchange::MergeExchangeParams;
use crate::servers::flight::v1::exchange::ShuffleExchangeParams;
use crate::servers::flight::v1::scatter::FlightScatter;
use crate::sessions::QueryContext;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextSettings;

/// Map logical range buckets `0..num_buckets` onto `GlobalShuffleExchange`
/// partition channels in round-robin order across cluster nodes.
///
/// Each bucket owns a disjoint cluster-key interval regardless of which node
/// sorts and writes it, while striping adjacent buckets across nodes balances
/// both memory and CPU when row byte widths vary across the key range.
pub(crate) fn build_bucket_to_partition(
    node_channel_counts: &[usize],
    num_buckets: usize,
) -> Vec<u64> {
    let total_partitions: usize = node_channel_counts.iter().sum();
    if total_partitions == 0 || num_buckets == 0 {
        return Vec::new();
    }

    let n = node_channel_counts.len();
    let mut node_offsets = Vec::with_capacity(n);
    let mut offset = 0usize;
    for &cap in node_channel_counts {
        node_offsets.push(offset);
        offset += cap;
    }

    // Build a node-striped ordering of all physical channels:
    // (node 0 ch 0, node 1 ch 0, ..., node N-1 ch 0, node 0 ch 1, ...).
    let mut striped_channels = Vec::with_capacity(total_partitions);
    let max_cap = node_channel_counts.iter().copied().max().unwrap_or(0);
    for ch in 0..max_cap {
        for (node_idx, &cap) in node_channel_counts.iter().enumerate() {
            if ch < cap {
                striped_channels.push((node_offsets[node_idx] + ch) as u64);
            }
        }
    }

    if num_buckets <= total_partitions {
        striped_channels.truncate(num_buckets);
        return striped_channels;
    }

    // More buckets than physical channels: interleave finer buckets round-robin
    // across node-striped channels so wide-row and key-density skew average out
    // across all nodes and threads. `ReclusterRangeSink` flushes compacted output
    // blocks at bucket boundaries so interleaved streams still emit strictly
    // non-overlapping blocks.
    (0..num_buckets)
        .map(|b| striped_channels[b % total_partitions])
        .collect()
}

/// Range-partitioning `FlightScatter` for distributed linear `RECLUSTER FINAL`.
pub(crate) struct ReclusterRangeScatter {
    converter: VariableRowConverter,
    split_keys: Arc<[Vec<u8>]>,
    bucket_to_partition: Vec<u64>,
    num_partitions: usize,
    salt: AtomicUsize,
}

impl ReclusterRangeScatter {
    pub(crate) fn try_create(
        key_desc: SortKeyDescription,
        split_keys: Arc<[Vec<u8>]>,
        node_channel_counts: &[usize],
        num_buckets: usize,
    ) -> Result<Self> {
        let num_partitions: usize = node_channel_counts.iter().sum();
        if num_partitions == 0 {
            return Err(ErrorCode::Internal(
                "ReclusterRangeScatter requires at least one destination channel",
            ));
        }
        let converter = VariableRowConverter::new(key_desc)?;
        let effective_buckets = (split_keys.len() + 1).max(1).min(num_buckets.max(1));
        let bucket_to_partition = build_bucket_to_partition(node_channel_counts, effective_buckets);
        Ok(Self {
            converter,
            split_keys,
            bucket_to_partition,
            num_partitions,
            salt: AtomicUsize::new(0),
        })
    }
}

impl FlightScatter for ReclusterRangeScatter {
    fn name(&self) -> &'static str {
        "ReclusterRangeScatter"
    }

    fn execute(&self, data_block: DataBlock) -> Result<Vec<DataBlock>> {
        let indices = self.scatter_indices(&data_block)?.unwrap_or_default();
        let indices_u32: Vec<u32> = indices.into_iter().map(|i| i as u32).collect();
        data_block.scatter(&indices_u32, self.num_partitions)
    }

    fn scatter_indices(&self, data_block: &DataBlock) -> Result<Option<Vec<u64>>> {
        let num_rows = data_block.num_rows();
        if num_rows == 0 {
            return Ok(Some(Vec::new()));
        }
        if self.split_keys.is_empty() || self.bucket_to_partition.len() <= 1 {
            let p = self.bucket_to_partition.first().copied().unwrap_or(0);
            return Ok(Some(vec![p; num_rows]));
        }

        let encoded = self.converter.convert(data_block)?;
        let base_salt = self.salt.fetch_add(num_rows, Ordering::Relaxed);
        let max_idx = self.bucket_to_partition.len() - 1;
        let mut indices = Vec::with_capacity(num_rows);
        for row_idx in 0..num_rows {
            let bucket = route_key_to_bucket(
                &self.split_keys,
                encoded.row(row_idx),
                base_salt.wrapping_add(row_idx),
            );
            indices.push(self.bucket_to_partition[bucket.min(max_idx)]);
        }
        Ok(Some(indices))
    }
}

/// `ExchangeInjector` installing `ReclusterRangeScatter` on `GlobalShuffleExchange`.
pub(crate) struct ReclusterRangeInjector {
    key_desc: SortKeyDescription,
    output_schema: DataSchemaRef,
    split_keys: Arc<[Vec<u8>]>,
    num_buckets: usize,
}

impl ReclusterRangeInjector {
    pub(crate) fn create(
        key_desc: SortKeyDescription,
        output_schema: DataSchemaRef,
        split_keys: Arc<[Vec<u8>]>,
        num_buckets: usize,
    ) -> Arc<dyn ExchangeInjector> {
        Arc::new(Self {
            key_desc,
            output_schema,
            split_keys,
            num_buckets,
        })
    }
}

impl ExchangeInjector for ReclusterRangeInjector {
    fn flight_scatter(
        &self,
        _ctx: &Arc<QueryContext>,
        exchange: &DataExchange,
    ) -> Result<Arc<Box<dyn FlightScatter>>> {
        let DataExchange::GlobalShuffleExchange(exchange) = exchange else {
            return Err(ErrorCode::Internal(format!(
                "ReclusterRange cannot shuffle through {exchange:?}"
            )));
        };
        let node_channel_counts: Vec<usize> = exchange
            .destination_channels
            .iter()
            .map(|(_, channels)| channels.len())
            .collect();
        let scatter = ReclusterRangeScatter::try_create(
            self.key_desc.clone(),
            self.split_keys.clone(),
            &node_channel_counts,
            self.num_buckets,
        )?;
        Ok(Arc::new(Box::new(scatter)))
    }

    fn global_shuffle_schema(&self, _: &DataSchemaRef) -> DataSchemaRef {
        self.output_schema.clone()
    }

    fn exchange_sorting(&self) -> Option<Arc<dyn ExchangeSorting>> {
        None
    }

    fn apply_merge_serializer(
        &self,
        _: &MergeExchangeParams,
        _: Option<FlightCompression>,
        _: &mut Pipeline,
    ) -> Result<()> {
        Err(ErrorCode::Internal(
            "ReclusterRange shuffles through the global shuffle",
        ))
    }

    fn apply_shuffle_serializer(
        &self,
        _: &ShuffleExchangeParams,
        _: Option<FlightCompression>,
        _: &mut Pipeline,
    ) -> Result<()> {
        Err(ErrorCode::Internal(
            "ReclusterRange shuffles through the global shuffle",
        ))
    }

    fn apply_merge_deserializer(&self, _: &MergeExchangeParams, _: &mut Pipeline) -> Result<()> {
        Err(ErrorCode::Internal(
            "ReclusterRange shuffles through the global shuffle",
        ))
    }

    fn apply_shuffle_deserializer(
        &self,
        _: &ShuffleExchangeParams,
        _: &mut Pipeline,
    ) -> Result<()> {
        Err(ErrorCode::Internal(
            "ReclusterRange shuffles through the global shuffle",
        ))
    }
}

/// Source fragment of a distributed range-partitioned recluster wave.
///
/// Reads redistributed blocks in parallel, evaluates cluster key expressions,
/// and installs `ReclusterRangeInjector` for the downstream `GlobalShuffle` exchange.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ReclusterRangeSource {
    pub meta: PhysicalPlanMeta,
    pub source: Box<DataSourcePlan>,
    pub table_info: TableInfo,
    pub level: i32,
    pub split_keys: Vec<Vec<u8>>,
    pub num_buckets: usize,
    pub output_schema: DataSchemaRef,
}

#[typetag::serde]
impl IPhysicalPlan for ReclusterRangeSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    #[recursive::recursive]
    fn output_schema(&self) -> Result<DataSchemaRef> {
        Ok(self.output_schema.clone())
    }

    fn try_find_single_data_source(&self) -> Option<&DataSourcePlan> {
        Some(&self.source)
    }

    fn get_all_data_source(&self, sources: &mut Vec<(u32, Box<DataSourcePlan>)>) {
        sources.push((self.get_id(), self.source.clone()));
    }

    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(self.clone())
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let table = FuseTable::try_from_table(table.as_ref())?;
        let block_thresholds = table.get_block_thresholds();
        let schema = table.schema_with_stream();
        let cluster_stats_gen = table.get_cluster_stats_gen(
            builder.ctx.clone(),
            self.level + 1,
            block_thresholds,
            DataSchema::from(schema.clone()).into(),
        )?;
        let sort_descs: Arc<[SortColumnDescription]> = cluster_stats_gen.sort_descs().into();
        let key_desc = SortKeyDescription::new(sort_descs, self.output_schema.clone(), false)?;
        builder.exchange_injector = ReclusterRangeInjector::create(
            key_desc,
            self.output_schema.clone(),
            Arc::from(self.split_keys.clone()),
            self.num_buckets,
        );

        if self.source.parts.is_empty() {
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }

        metrics_inc_recluster_block_nums_to_read(self.source.parts.len() as u64);
        metrics_inc_recluster_block_bytes_to_read(self.source.statistics.read_bytes as u64);
        metrics_inc_recluster_row_nums_to_read(self.source.statistics.read_rows as u64);

        let settings = builder.ctx.get_settings();
        let max_threads = settings.get_max_threads()? as usize;
        // Keep enough S3 GETs in flight to hide object-storage latency while
        // keeping read-ahead memory bounded for wide-row tables.
        let max_io_requests = (max_threads * 2).clamp(8, 16);

        builder.ctx.set_partitions(self.source.parts.clone())?;
        table.read_data_with_parallelism(
            builder.ctx.clone(),
            &self.source,
            &mut builder.main_pipeline,
            CachePolicy::READ_ONLY,
            max_threads,
            max_io_requests,
        )?;

        let num_input_columns = schema.fields().len();
        if table.change_tracking_enabled() {
            let stream_ctx = StreamContext::try_create(
                builder.ctx.get_function_context()?,
                schema,
                self.table_info.ident.seq,
                false,
                false,
            )?;
            builder
                .main_pipeline
                .add_transformer(|| TransformAddStreamColumns::new(stream_ctx.clone()));
        }

        if !cluster_stats_gen.eval_operators.is_empty() {
            let eval_operators = cluster_stats_gen.eval_operators.clone();
            let func_ctx = cluster_stats_gen.func_ctx.clone();
            builder.main_pipeline.add_transformer(move || {
                CompoundBlockOperator::new(
                    eval_operators.clone(),
                    func_ctx.clone(),
                    num_input_columns,
                )
            });
        }

        Ok(())
    }
}

/// Wraps `OrderedBlockCompactBuilder` to flush output blocks at range-bucket
/// boundaries when multiple interleaved buckets share a single sort channel.
///
/// Fast path encodes only the first and last row of each sorted input block
/// (~200 ns); only blocks straddling a bucket boundary are split via binary
/// search on the encoded sort key.
struct RangeBucketCompactBuilder {
    inner: OrderedBlockCompactBuilder,
    converter: VariableRowConverter,
    split_keys: Arc<[Vec<u8>]>,
    current_bucket: Option<usize>,
}

impl RangeBucketCompactBuilder {
    fn new(
        inner: OrderedBlockCompactBuilder,
        converter: VariableRowConverter,
        split_keys: Arc<[Vec<u8>]>,
    ) -> Self {
        Self {
            inner,
            converter,
            split_keys,
            current_bucket: None,
        }
    }

    #[inline]
    fn bucket_of(&self, key: &[u8]) -> usize {
        self.split_keys
            .partition_point(|bound| bound.as_slice() <= key)
    }

    fn push_single_bucket(
        &mut self,
        bucket: usize,
        block: DataBlock,
        out: &mut Vec<DataBlock>,
    ) -> Result<()> {
        if self.current_bucket.is_some_and(|prev| prev != bucket)
            && let Some(flushed) = self.inner.flush_current()
        {
            out.push(flushed);
        }
        self.current_bucket = Some(bucket);
        out.extend(self.inner.transform(block)?);
        Ok(())
    }
}

impl AccumulatingTransform for RangeBucketCompactBuilder {
    const NAME: &'static str = "RangeBucketCompactBuilder";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        let n = data.num_rows();
        if n == 0 || self.split_keys.is_empty() {
            return self.inner.transform(data);
        }

        let first_rows = self.converter.convert(&data.slice(0..1))?;
        let first_bucket = self.bucket_of(first_rows.row(0));
        let last_bucket = if n == 1 {
            first_bucket
        } else {
            let last_rows = self.converter.convert(&data.slice(n - 1..n))?;
            self.bucket_of(last_rows.row(0))
        };

        let mut out = Vec::new();
        if first_bucket == last_bucket {
            self.push_single_bucket(first_bucket, data, &mut out)?;
            return Ok(out);
        }

        // Rare boundary-crossing block: encode once and split along each crossed split key.
        let encoded = self.converter.convert(&data)?;
        let mut start = 0usize;
        let mut cur_bucket = first_bucket;
        while start < n {
            if cur_bucket >= last_bucket || cur_bucket >= self.split_keys.len() {
                let tail = if start == 0 {
                    data.clone()
                } else {
                    data.slice(start..n)
                };
                self.push_single_bucket(cur_bucket, tail, &mut out)?;
                break;
            }
            let bound = self.split_keys[cur_bucket].as_slice();
            let mut lo = start;
            let mut hi = n;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if encoded.row(mid) < bound {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let split_pos = lo;
            debug_assert!(split_pos > start && split_pos < n);
            self.push_single_bucket(cur_bucket, data.slice(start..split_pos), &mut out)?;
            if let Some(flushed) = self.inner.flush_current() {
                out.push(flushed);
            }
            start = split_pos;
            cur_bucket = self.bucket_of(encoded.row(start));
            self.current_bucket = Some(cur_bucket);
        }
        Ok(out)
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        self.inner.on_finish(output)
    }
}

/// Sink fragment of a distributed range-partitioned recluster wave.
///
/// Receives `T` independent range-partitioned streams from `ExchangeSource`,
/// sorts each stream independently (with spill support), compacts into full
/// blocks, and serializes standard blocks + indexes in parallel.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ReclusterRangeSink {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub level: i32,
    pub total_rows: usize,
    pub total_bytes: usize,
    pub total_compressed: usize,
    #[serde(default)]
    pub split_keys: Vec<Vec<u8>>,
    pub virtual_column_layout: Option<VirtualColumnLayout>,
}

#[typetag::serde]
impl IPhysicalPlan for ReclusterRangeSink {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    #[recursive::recursive]
    fn output_schema(&self) -> Result<DataSchemaRef> {
        Ok(DataSchemaRef::default())
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        PhysicalPlan::new(ReclusterRangeSink {
            meta: self.meta.clone(),
            input: children.remove(0),
            table_info: self.table_info.clone(),
            table_meta_timestamps: self.table_meta_timestamps,
            level: self.level,
            total_rows: self.total_rows,
            total_bytes: self.total_bytes,
            total_compressed: self.total_compressed,
            split_keys: self.split_keys.clone(),
            virtual_column_layout: self.virtual_column_layout.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let table = FuseTable::try_from_table(table.as_ref())?;
        let block_thresholds = table.get_block_thresholds();
        let schema = table.schema_with_stream();
        let cluster_stats_gen = table.get_cluster_stats_gen(
            builder.ctx.clone(),
            self.level + 1,
            block_thresholds,
            DataSchema::from(schema).into(),
        )?;
        let (rows_per_block, bytes_per_block) = block_thresholds.calc_rows_for_recluster(
            self.total_rows,
            self.total_bytes,
            self.total_compressed,
        );
        let compact_thresholds =
            block_thresholds.recluster_output_thresholds(rows_per_block, bytes_per_block);

        let sort_schema = DataSchemaRefExt::create(cluster_stats_gen.out_fields.clone());
        let sort_descs: Arc<[SortColumnDescription]> = cluster_stats_gen.sort_descs().into();
        let max_threads = builder.ctx.get_settings().get_max_threads()? as usize;
        SortPipelineBuilder::create(
            builder.ctx.clone(),
            sort_schema.clone(),
            sort_descs.clone(),
            None,
            builder.ctx.get_settings().get_enable_fixed_rows_sort()?,
        )?
        .with_block_size_hit(rows_per_block)
        .with_max_threads(max_threads)
        .with_local_disk_spill(true)
        .build_local_full_sort_pipeline(&mut builder.main_pipeline, false)?;

        let extra_key_num = cluster_stats_gen.extra_key_num;
        if self.split_keys.is_empty() {
            builder.main_pipeline.add_accumulating_transformer(move || {
                OrderedBlockCompactBuilder::new(compact_thresholds, extra_key_num)
            });
        } else {
            let key_desc = SortKeyDescription::new(sort_descs, sort_schema, false)?;
            let split_keys: Arc<[Vec<u8>]> = Arc::from(self.split_keys.clone());
            builder.main_pipeline.add_accumulating_transformer(move || {
                let converter = VariableRowConverter::new(key_desc.clone())
                    .expect("cluster key VariableRowConverter already validated");
                RangeBucketCompactBuilder::new(
                    OrderedBlockCompactBuilder::new(compact_thresholds, extra_key_num),
                    converter,
                    split_keys.clone(),
                )
            });
        }
        builder
            .main_pipeline
            .add_block_meta_transformer(|| TransformCompactBlock);
        // Decouple block serialization/upload workers from individual sort
        // streams so idle cores steal remaining output blocks from slower buckets.
        builder.main_pipeline.resize(max_threads.max(1), true)?;

        let virtual_column_layout = self.virtual_column_layout.clone();
        let query_ctx = builder.ctx.clone();
        let table_meta_timestamps = self.table_meta_timestamps;
        builder.main_pipeline.add_transform(
            move |transform_input_port, transform_output_port| {
                let proc = match &virtual_column_layout {
                    Some(layout) => TransformSerializeBlock::try_create_with_virtual_layout(
                        query_ctx.clone(),
                        transform_input_port,
                        transform_output_port,
                        table,
                        cluster_stats_gen.clone(),
                        MutationKind::Recluster,
                        Arc::new(layout.clone()),
                        table_meta_timestamps,
                    )?,
                    None => TransformSerializeBlock::try_create(
                        query_ctx.clone(),
                        transform_input_port,
                        transform_output_port,
                        table,
                        cluster_stats_gen.clone(),
                        MutationKind::Recluster,
                        table_meta_timestamps,
                    )?,
                }
                .with_max_in_flight_uploads(4);
                proc.into_processor()
            },
        )?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::DataField;
    use databend_common_expression::FromData;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_storages_fuse::operations::compute_split_keys;

    use super::*;

    #[test]
    fn test_build_bucket_to_partition_balances_across_nodes() {
        // 2 nodes x 15 channels, 10 buckets -> 5 per node striped round-robin.
        assert_eq!(build_bucket_to_partition(&[15, 15], 10), vec![
            0, 15, 1, 16, 2, 17, 3, 18, 4, 19
        ]);
        // 4 nodes x 8 channels, 10 buckets -> striped across nodes (3, 3, 2, 2).
        assert_eq!(build_bucket_to_partition(&[8, 8, 8, 8], 10), vec![
            0, 8, 16, 24, 1, 9, 17, 25, 2, 10
        ]);
        // Heterogeneous node thread counts.
        assert_eq!(build_bucket_to_partition(&[2, 8], 6), vec![
            0, 2, 1, 3, 4, 5
        ]);
        // More buckets than total partitions -> interleaved round-robin across channels.
        assert_eq!(build_bucket_to_partition(&[2, 2], 8), vec![
            0, 2, 1, 3, 0, 2, 1, 3
        ]);
    }

    #[test]
    fn test_range_bucket_compact_builder_flushes_interleaved_boundaries() {
        use databend_common_expression::BlockMetaInfoDowncast;
        use databend_common_expression::BlockThresholds;
        use databend_common_pipeline_transforms::BlockCompactMeta;

        let schema = DataSchemaRefExt::create(vec![DataField::new(
            "k",
            DataType::Number(NumberDataType::Int64),
        )]);
        let sort_descs: Arc<[SortColumnDescription]> = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }]
        .into();
        let key_desc = SortKeyDescription::new(sort_descs, schema, false).unwrap();
        let converter = VariableRowConverter::new(key_desc).unwrap();
        let split_block =
            DataBlock::new_from_columns(vec![Int64Type::from_data(vec![10i64, 20, 30])]);
        let enc_splits = converter.convert(&split_block).unwrap();
        let splits: Arc<[Vec<u8>]> = (0..enc_splits.len())
            .map(|i| enc_splits.row(i).to_vec())
            .collect::<Vec<_>>()
            .into();

        // Interleaved channel receives buckets 0 (<10) and 2 ([20..30)).
        let thresholds = BlockThresholds::new(1000, 1 << 20, 1 << 20, 1);
        let mut builder = RangeBucketCompactBuilder::new(
            OrderedBlockCompactBuilder::new(thresholds, 0),
            converter,
            splits,
        );

        let block =
            DataBlock::new_from_columns(vec![Int64Type::from_data(vec![1i64, 5, 9, 21, 25, 29])]);
        let mut emitted = builder.transform(block).unwrap();
        emitted.extend(builder.on_finish(true).unwrap());

        let mut ranges = Vec::new();
        for mut b in emitted {
            let meta = BlockCompactMeta::downcast_from(b.take_meta().unwrap()).unwrap();
            let blocks = match meta {
                BlockCompactMeta::NoChange(bs)
                | BlockCompactMeta::Concat(bs)
                | BlockCompactMeta::Split { blocks: bs, .. } => bs,
            };
            let merged = DataBlock::concat(&blocks).unwrap();
            let col = Int64Type::try_downcast_column(&merged.get_by_offset(0).to_column()).unwrap();
            ranges.push((*col.first().unwrap(), *col.last().unwrap()));
        }
        // Must split [1..9] and [21..29] into separate output blocks so bucket 1 ([10..20)) never overlaps.
        assert_eq!(ranges, vec![(1, 9), (21, 29)]);
    }

    #[test]
    fn test_recluster_range_scatter_routes_disjoint_and_skewed_keys() {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::Number(NumberDataType::Int64)),
            DataField::new("v", DataType::Number(NumberDataType::Int64)),
        ]);
        let sort_descs: Arc<[SortColumnDescription]> = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }]
        .into();
        let key_desc = SortKeyDescription::new(sort_descs, schema, false).unwrap();

        let sample_block = DataBlock::new_from_columns(vec![
            Int64Type::from_data((0i64..100).collect::<Vec<_>>()),
            Int64Type::from_data((0i64..100).collect::<Vec<_>>()),
        ]);
        let converter = VariableRowConverter::new(key_desc.clone()).unwrap();
        let encoded = converter.convert(&sample_block).unwrap();
        let mut samples: Vec<Vec<u8>> = (0..encoded.len())
            .map(|i| encoded.row(i).to_vec())
            .collect();
        let splits = compute_split_keys(&mut samples, 4);

        // 2 nodes x 4 channels, 4 buckets -> striped partitions [0, 4, 1, 5].
        let scatter =
            ReclusterRangeScatter::try_create(key_desc, Arc::from(splits), &[4, 4], 4).unwrap();

        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![0i64, 24, 25, 49, 50, 74, 75, 99]),
            Int64Type::from_data(vec![0i64; 8]),
        ]);
        let indices = scatter.scatter_indices(&block).unwrap().unwrap();
        assert_eq!(indices, vec![0, 0, 4, 4, 1, 1, 5, 5]);
    }
}
