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
use databend_common_pipeline::basic::create_resize_item;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::EmptySource;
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
use databend_common_storages_fuse::operations::NodeTightBlocks;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::route_key_to_bucket;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::clusters::ClusterHelper;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::physical_plans::recluster_range_stream::NodeReclusterState;
use crate::physical_plans::recluster_range_stream::ReclusterStreamingBucketProcessor;
use crate::physical_plans::recluster_range_stream::TransformSliceWideBlocks;
use crate::pipelines::PipelineBuilder;
use crate::servers::flight::v1::exchange::DataExchange;
use crate::servers::flight::v1::exchange::ExchangeInjector;
use crate::servers::flight::v1::exchange::ExchangeSorting;
use crate::servers::flight::v1::exchange::MergeExchangeParams;
use crate::servers::flight::v1::exchange::ShuffleExchangeParams;
use crate::servers::flight::v1::network::wire_format::BodyCompression;
use crate::servers::flight::v1::network::wire_format::FLIGHT_FAST_ZSTD_LEVEL;
use crate::servers::flight::v1::scatter::FlightScatter;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextSettings;

/// Map a node-local bucket `0..buckets_per_node` onto a local receive channel
/// `0..num_channels` in **contiguous super-bucket slices**.
///
/// Each receive channel owns a contiguous sub-range of its node's buckets so
/// Phase A can retain compressed remote `FlightData` frames per channel without
/// decompressing/recompressing, and Phase B can unpack one channel at a time in
/// bucket order right alongside the tight-block prefetcher.
pub(crate) fn bucket_to_local_channel(
    local_b: usize,
    buckets_per_node: usize,
    num_channels: usize,
) -> usize {
    if num_channels <= 1 || buckets_per_node <= 1 {
        return 0;
    }
    ((local_b * num_channels) / buckets_per_node).min(num_channels - 1)
}

/// Map logical range buckets `0..num_buckets` onto `GlobalShuffleExchange`
/// partition channels with **contiguous key-range ownership per cluster node
/// and per local receive channel**.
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

    let buckets_per_node = num_buckets.div_ceil(n).max(1);
    let mut mapping = Vec::with_capacity(num_buckets);
    for b in 0..num_buckets {
        let mut node_idx = (b / buckets_per_node).min(n - 1);
        if node_channel_counts[node_idx] == 0 {
            node_idx = node_channel_counts
                .iter()
                .position(|&c| c > 0)
                .expect("total_partitions > 0");
        }
        let local_b = b - node_idx * buckets_per_node;
        let ch = bucket_to_local_channel(local_b, buckets_per_node, node_channel_counts[node_idx]);
        mapping.push((node_offsets[node_idx] + ch) as u64);
    }
    mapping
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

    fn pass_through_remote_flight(&self) -> bool {
        true
    }

    fn flight_body_compression(&self) -> Option<BodyCompression> {
        Some(BodyCompression::FastZstd(FLIGHT_FAST_ZSTD_LEVEL))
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
        // bounding read-ahead memory on wide-row blocks (>= 64 MiB/block).
        let avg_block_bytes = self
            .source
            .statistics
            .read_bytes
            .checked_div(self.source.parts.len())
            .unwrap_or(0);
        let max_io_requests = if avg_block_bytes >= 64 * 1024 * 1024 {
            8
        } else {
            (max_threads * 2).clamp(8, 16)
        };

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

        // Slice wide blocks (>= 64 MiB) into <= 48 MiB zero-copy views before
        // `HashShuffleWriter` so per-sender double-buffered partition builders
        // never hold 2 x 200 MiB per thread during Phase A.
        if avg_block_bytes >= 64 * 1024 * 1024 {
            builder.main_pipeline.add_transform(|input, output| {
                Ok(TransformSliceWideBlocks::create(
                    input,
                    output,
                    48 * 1024 * 1024,
                ))
            })?;
        }

        Ok(())
    }
}

/// Sink fragment of a distributed range-partitioned recluster wave.
///
/// Receives `T` range-partitioned Phase-A streams from `ExchangeSource`, buffers
/// wide blocks in adaptively compressed per-bucket RAM queues, streams node-local
/// tight blocks directly from S3 in Phase B, sorts and gathers balanced output
/// blocks via work-stealing across all local threads, and serializes standard
/// blocks + indexes in parallel.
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
    #[serde(default)]
    pub buckets_per_node: usize,
    #[serde(default)]
    pub node_ids: Vec<String>,
    #[serde(default)]
    pub tight_blocks_by_node: Vec<NodeTightBlocks>,
    #[serde(default)]
    pub in_mem_compressed_budget_per_node: usize,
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
            buckets_per_node: self.buckets_per_node,
            node_ids: self.node_ids.clone(),
            tight_blocks_by_node: self.tight_blocks_by_node.clone(),
            in_mem_compressed_budget_per_node: self.in_mem_compressed_budget_per_node,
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

        let sort_schema = DataSchemaRefExt::create(cluster_stats_gen.out_fields.clone());
        let sort_descs: Arc<[SortColumnDescription]> = cluster_stats_gen.sort_descs().into();
        let key_desc = SortKeyDescription::new(sort_descs, sort_schema.clone(), false)?;

        let local_id = builder.ctx.get_cluster().local_id();
        let node_idx = if !self.node_ids.is_empty() {
            self.node_ids
                .iter()
                .position(|id| id == &local_id)
                .ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "local node {local_id} missing from ReclusterRangeSink node_ids"
                    ))
                })?
        } else {
            let nodes = builder.ctx.get_cluster().get_nodes();
            nodes.iter().position(|n| n.id == local_id).unwrap_or(0)
        };
        let buckets_per_node = self.buckets_per_node.max(1);
        let node_bucket_start = node_idx.saturating_mul(buckets_per_node);
        let tight_blocks = self
            .tight_blocks_by_node
            .get(node_idx)
            .cloned()
            .unwrap_or_default();

        let num_workers = builder.main_pipeline.output_len().max(1);
        let shared = NodeReclusterState::try_new(
            builder.ctx.clone(),
            table,
            cluster_stats_gen.clone(),
            sort_schema,
            Arc::from(self.split_keys.clone()),
            key_desc,
            buckets_per_node,
            node_bucket_start,
            rows_per_block,
            bytes_per_block,
            num_workers,
            tight_blocks,
            self.in_mem_compressed_budget_per_node,
        )?;

        let mut items = Vec::with_capacity(num_workers);
        for worker_id in 0..num_workers {
            let input = InputPort::create();
            let output = OutputPort::create();
            items.push(ReclusterStreamingBucketProcessor::create_item(
                worker_id,
                shared.clone(),
                input,
                output,
            )?);
        }
        builder
            .main_pipeline
            .add_pipe(Pipe::create(num_workers, num_workers, items));

        // Fan gathered output blocks across idle `TransformSerializeBlock`
        // encoders so 2 active bucket sorts saturate all CPU cores in Parquet
        // compression without blocking on a single 1-to-1 downstream encoder.
        let num_serializers = shared.recommended_serializers(num_workers);
        builder
            .main_pipeline
            .add_pipe(Pipe::create(num_workers, num_serializers, vec![
                create_resize_item(num_workers, num_serializers),
            ]));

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
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_storages_fuse::operations::compute_split_keys;

    use super::*;

    #[test]
    fn test_build_bucket_to_partition_contiguous_per_node() {
        // 2 nodes x 4 channels, 8 buckets -> node 0 owns 0..4, node 1 owns 4..8.
        assert_eq!(build_bucket_to_partition(&[4, 4], 8), vec![
            0, 1, 2, 3, 4, 5, 6, 7
        ]);
        // 4 nodes x 2 channels, 16 buckets (4/node) -> contiguous per node AND per local channel.
        assert_eq!(build_bucket_to_partition(&[2, 2, 2, 2], 16), vec![
            0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7
        ]);
        // Heterogeneous node thread counts: 2 nodes, 6 buckets (3/node).
        assert_eq!(build_bucket_to_partition(&[2, 4], 6), vec![
            0, 0, 1, 2, 3, 4
        ]);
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

        // 2 nodes x 4 channels, 4 buckets (2/node) -> node 0 gets [0, 2], node 1 gets [4, 6].
        let scatter =
            ReclusterRangeScatter::try_create(key_desc, Arc::from(splits), &[4, 4], 4).unwrap();

        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![0i64, 24, 25, 49, 50, 74, 75, 99]),
            Int64Type::from_data(vec![0i64; 8]),
        ]);
        let indices = scatter.scatter_indices(&block).unwrap().unwrap();
        assert_eq!(indices, vec![0, 0, 2, 2, 4, 4, 6, 6]);
    }
}
