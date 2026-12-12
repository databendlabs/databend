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
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use arrow_flight::FlightData;
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::Schema as ArrowSchema;
use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::spawn_blocking;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_catalog::table_context::TableContextQueryState;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockIndex;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::ChunkIndex;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataBlockVec;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::types::BinaryColumn;
use databend_common_meta_app::schema::TableInfo;
use databend_common_metrics::storage::metrics_inc_recluster_block_bytes_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_block_nums_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_row_nums_to_read;
use databend_common_pipeline::basic::create_resize_item;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::AccumulatingTransformer;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::columns::TransformAddStreamColumns;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_sql::StreamContext;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::BlockReader;
use databend_common_storages_fuse::operations::NodeTightBlocks;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::route_key_to_bucket;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use log::debug;
use tokio::sync::Notify;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::clusters::ClusterHelper;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::servers::flight::v1::exchange::DataExchange;
use crate::servers::flight::v1::exchange::ExchangeInjector;
use crate::servers::flight::v1::exchange::ExchangeSorting;
use crate::servers::flight::v1::network::inbound::RawFlightDataMeta;
use crate::servers::flight::v1::network::wire_format::BodyCompression;
use crate::servers::flight::v1::network::wire_format::FLIGHT_FAST_ZSTD_LEVEL;
use crate::servers::flight::v1::network::wire_format::deserialize_flight_data;
use crate::servers::flight::v1::network::wire_format::encode_block_for_thread;
use crate::servers::flight::v1::network::wire_format::flight_data_size;
use crate::servers::flight::v1::network::wire_format::flight_data_uncompressed_body_size;
use crate::servers::flight::v1::network::wire_format::strip_tid;
use crate::servers::flight::v1::scatter::FlightScatter;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextSettings;

const LOCAL_COMPRESS_CHUNK_BYTES: usize = 8 * 1024 * 1024;
pub const RECLUSTER_RANGE_BUCKET_OVERFLOW: &str = "RECLUSTER_RANGE_BUCKET_OVERFLOW";

/// Map node-local bucket `0..buckets_per_node` onto a contiguous receive channel `0..num_channels`.
pub(crate) fn bucket_to_local_channel(local_b: usize, bpn: usize, channels: usize) -> usize {
    if channels <= 1 || bpn <= 1 {
        0
    } else {
        ((local_b * channels) / bpn).min(channels - 1)
    }
}

/// Map logical buckets `0..num_buckets` onto `GlobalShuffleExchange` channels contiguously per node/channel.
pub(crate) fn build_bucket_to_partition(node_channels: &[usize], num_buckets: usize) -> Vec<u64> {
    if node_channels.iter().sum::<usize>() == 0 || num_buckets == 0 {
        return Vec::new();
    }
    let (n, mut off) = (node_channels.len(), 0usize);
    let offsets: Vec<usize> = node_channels
        .iter()
        .map(|&c| {
            let cur = off;
            off += c;
            cur
        })
        .collect();
    let bpn = num_buckets.div_ceil(n).max(1);
    (0..num_buckets)
        .map(|b| {
            let mut node = (b / bpn).min(n - 1);
            if node_channels[node] == 0 {
                node = node_channels.iter().position(|&c| c > 0).unwrap();
            }
            (offsets[node] + bucket_to_local_channel(b % bpn, bpn, node_channels[node])) as u64
        })
        .collect()
}

const ENCODE_CHUNK_BYTES: usize = 16 << 20;

enum EncodedKeys {
    Const { key: BinaryColumn, num_rows: usize },
    Rows(BinaryColumn),
}

impl EncodedKeys {
    fn len(&self) -> usize {
        match self {
            Self::Const { num_rows, .. } => *num_rows,
            Self::Rows(c) => c.len(),
        }
    }

    fn row(&self, r: usize) -> &[u8] {
        match self {
            Self::Const { key, .. } => key.row(0),
            Self::Rows(c) => c.row(r),
        }
    }

    fn memory_size(&self) -> usize {
        match self {
            Self::Const { key, .. } => key.memory_size(),
            Self::Rows(c) => c.memory_size(),
        }
    }
}

struct KeyEncoder {
    converter: VariableRowConverter,
    key_offsets: Vec<usize>,
}

impl KeyEncoder {
    fn new(key_desc: SortKeyDescription) -> Result<Self> {
        let key_offsets = key_desc
            .sort_column_desc()
            .iter()
            .map(|d| d.offset)
            .collect();
        Ok(Self {
            converter: VariableRowConverter::new(key_desc)?,
            key_offsets,
        })
    }

    fn all_const(&self, block: &DataBlock) -> bool {
        !self.key_offsets.is_empty()
            && self
                .key_offsets
                .iter()
                .all(|&off| matches!(block.get_by_offset(off).value(), Value::Scalar(_)))
    }

    fn estimated_encoded_bytes(&self, block: &DataBlock) -> usize {
        let n = block.num_rows();
        if n == 0 {
            return 0;
        }
        if self.all_const(block) {
            return self
                .key_offsets
                .iter()
                .map(|&off| match block.get_by_offset(off).value() {
                    Value::Scalar(s) => scalar_logical_bytes(&s)
                        .saturating_mul(2)
                        .saturating_add(16),
                    Value::Column(_) => 16,
                })
                .fold(0usize, usize::saturating_add);
        }
        self.key_offsets
            .iter()
            .map(|&off| match block.get_by_offset(off).value() {
                Value::Scalar(s) => n.saturating_mul(
                    scalar_logical_bytes(&s)
                        .saturating_mul(2)
                        .saturating_add(16),
                ),
                Value::Column(col) => column_slice_logical_bytes(&col, 0, col.len())
                    .saturating_mul(2)
                    .saturating_add(n.saturating_mul(16)),
            })
            .fold(0usize, usize::saturating_add)
    }

    fn encode_block(&self, block: &DataBlock) -> Result<EncodedKeys> {
        let n = block.num_rows();
        if n > 0 && self.all_const(block) {
            let one = block.slice(0..1);
            return Ok(EncodedKeys::Const {
                key: self.converter.convert(&one)?,
                num_rows: n,
            });
        }
        Ok(EncodedKeys::Rows(self.converter.convert(block)?))
    }
}

fn encode_bucket_ids(
    block: &DataBlock,
    split_keys: &[Vec<u8>],
    encoder: &KeyEncoder,
    salt: &AtomicUsize,
) -> Result<Vec<usize>> {
    let n = block.num_rows();
    if n == 0 {
        return Ok(Vec::new());
    }
    let base = salt.fetch_add(n, Ordering::Relaxed);
    if encoder.all_const(block) {
        let one = block.slice(0..1);
        let enc = encoder.converter.convert(&one)?;
        let key = enc.row(0);
        return Ok((0..n)
            .map(|r| route_key_to_bucket(split_keys, key, base.wrapping_add(r)))
            .collect());
    }
    if encoder.estimated_encoded_bytes(block) <= ENCODE_CHUNK_BYTES {
        let enc = encoder.converter.convert(block)?;
        return Ok((0..n)
            .map(|r| route_key_to_bucket(split_keys, enc.row(r), base.wrapping_add(r)))
            .collect());
    }
    let (mut fixed_per_row, mut var_cols) = (0usize, Vec::new());
    for &off in &encoder.key_offsets {
        match block.get_by_offset(off).value() {
            Value::Scalar(s) => {
                fixed_per_row = fixed_per_row.saturating_add(
                    scalar_logical_bytes(&s)
                        .saturating_mul(2)
                        .saturating_add(16),
                );
            }
            Value::Column(col) if column_has_var_width(&col) => {
                fixed_per_row = fixed_per_row.saturating_add(16);
                var_cols.push(col);
            }
            Value::Column(col) => {
                fixed_per_row = fixed_per_row.saturating_add(
                    (col.memory_size(true) / n.max(1))
                        .saturating_mul(2)
                        .saturating_add(16),
                );
            }
        }
    }
    let mut out = Vec::with_capacity(n);
    let mut s = 0usize;
    while s < n {
        let mut e = s;
        let mut cur = 0usize;
        while e < n {
            let r_sz = fixed_per_row.saturating_add(
                var_cols
                    .iter()
                    .map(|c| column_row_bytes(c, e).saturating_mul(2))
                    .sum::<usize>(),
            );
            if cur > 0 && cur.saturating_add(r_sz) > ENCODE_CHUNK_BYTES {
                break;
            }
            cur = cur.saturating_add(r_sz);
            e += 1;
        }
        let chunk = block.slice(s..e);
        let enc = encoder.converter.convert(&chunk)?;
        for r in 0..(e - s) {
            out.push(route_key_to_bucket(
                split_keys,
                enc.row(r),
                base.wrapping_add(s + r),
            ));
        }
        s = e;
    }
    Ok(out)
}

pub(crate) struct ReclusterRangeScatter {
    encoder: KeyEncoder,
    split_keys: Arc<[Vec<u8>]>,
    bucket_to_partition: Vec<u64>,
    num_partitions: usize,
    salt: AtomicUsize,
}

impl ReclusterRangeScatter {
    pub(crate) fn try_create(
        key_desc: SortKeyDescription,
        split_keys: Arc<[Vec<u8>]>,
        node_channels: &[usize],
        num_buckets: usize,
    ) -> Result<Self> {
        let num_partitions: usize = node_channels.iter().sum();
        if num_partitions == 0 {
            return Err(ErrorCode::Internal(
                "ReclusterRangeScatter requires destination channels",
            ));
        }
        let eff = (split_keys.len() + 1).max(1).min(num_buckets.max(1));
        Ok(Self {
            encoder: KeyEncoder::new(key_desc)?,
            split_keys,
            bucket_to_partition: build_bucket_to_partition(node_channels, eff),
            num_partitions,
            salt: AtomicUsize::new(0),
        })
    }
}

impl FlightScatter for ReclusterRangeScatter {
    fn name(&self) -> &'static str {
        "ReclusterRangeScatter"
    }

    fn execute(&self, block: DataBlock) -> Result<Vec<DataBlock>> {
        let idx: Vec<u32> = self
            .scatter_indices(&block)?
            .unwrap_or_default()
            .into_iter()
            .map(|i| i as u32)
            .collect();
        block.scatter(&idx, self.num_partitions)
    }

    fn scatter_indices(&self, block: &DataBlock) -> Result<Option<Vec<u64>>> {
        let n = block.num_rows();
        if n == 0 {
            return Ok(Some(Vec::new()));
        }
        if self.split_keys.is_empty() || self.bucket_to_partition.len() <= 1 {
            return Ok(Some(vec![
                self.bucket_to_partition
                    .first()
                    .copied()
                    .unwrap_or(0);
                n
            ]));
        }
        let max_idx = self.bucket_to_partition.len() - 1;
        Ok(Some(
            encode_bucket_ids(block, &self.split_keys, &self.encoder, &self.salt)?
                .into_iter()
                .map(|b| self.bucket_to_partition[b.min(max_idx)])
                .collect(),
        ))
    }
}

struct ReclusterRangeInjector {
    key_desc: SortKeyDescription,
    output_schema: DataSchemaRef,
    split_keys: Arc<[Vec<u8>]>,
    num_buckets: usize,
}

impl ExchangeInjector for ReclusterRangeInjector {
    fn flight_scatter(
        &self,
        _: &Arc<QueryContext>,
        ex: &DataExchange,
    ) -> Result<Arc<Box<dyn FlightScatter>>> {
        let DataExchange::GlobalShuffleExchange(ex) = ex else {
            return Err(ErrorCode::Internal(format!(
                "ReclusterRange cannot shuffle {ex:?}"
            )));
        };
        let counts: Vec<_> = ex
            .destination_channels
            .iter()
            .map(|(_, c)| c.len())
            .collect();
        let scatter = ReclusterRangeScatter::try_create(
            self.key_desc.clone(),
            self.split_keys.clone(),
            &counts,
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
}

fn block_materialized_bytes(block: &DataBlock) -> usize {
    let n = block.num_rows();
    let const_expanded: usize = block
        .columns()
        .iter()
        .filter_map(|e| match e.value() {
            Value::Scalar(s) => Some(n.saturating_mul(scalar_logical_bytes(&s))),
            Value::Column(_) => None,
        })
        .fold(0usize, usize::saturating_add);
    block.memory_size().saturating_add(const_expanded)
}

struct SliceWideBlocks(usize);

impl AccumulatingTransform for SliceWideBlocks {
    const NAME: &'static str = "SliceWideBlocks";
    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        let (n, mem) = (block.num_rows(), block_materialized_bytes(&block));
        if n <= 1 || mem <= self.0 {
            return Ok(vec![block]);
        }
        let step = n.div_ceil(mem.div_ceil(self.0).max(2)).max(1);
        Ok((0..n)
            .step_by(step)
            .map(|s| block.slice(s..(s + step).min(n)))
            .collect())
    }
}

fn prepare_recluster_context(
    ctx: &Arc<QueryContext>,
    table_info: &TableInfo,
    level: i32,
    schema_override: Option<DataSchemaRef>,
) -> Result<(
    Arc<dyn Table>,
    ClusterStatsGenerator,
    DataSchemaRef,
    SortKeyDescription,
)> {
    let table_arc = ctx.build_table_by_table_info(table_info, None)?;
    let fuse = FuseTable::try_from_table(table_arc.as_ref())?;
    let stats_gen = fuse.get_cluster_stats_gen(
        ctx.clone(),
        level + 1,
        fuse.get_block_thresholds(),
        DataSchema::from(fuse.schema_with_stream()).into(),
    )?;
    let sort_schema =
        schema_override.unwrap_or_else(|| DataSchemaRefExt::create(stats_gen.out_fields.clone()));
    let key_desc =
        SortKeyDescription::new(stats_gen.sort_descs().into(), sort_schema.clone(), false)?;
    Ok((table_arc, stats_gen, sort_schema, key_desc))
}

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
        let (table_arc, stats_gen, _, key_desc) = prepare_recluster_context(
            &builder.ctx,
            &self.table_info,
            self.level,
            Some(self.output_schema.clone()),
        )?;
        let table = FuseTable::try_from_table(table_arc.as_ref())?;
        builder.exchange_injector = Arc::new(ReclusterRangeInjector {
            key_desc,
            output_schema: self.output_schema.clone(),
            split_keys: Arc::from(self.split_keys.clone()),
            num_buckets: self.num_buckets,
        });
        if self.source.parts.is_empty() {
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }
        metrics_inc_recluster_block_nums_to_read(self.source.parts.len() as u64);
        metrics_inc_recluster_block_bytes_to_read(self.source.statistics.read_bytes as u64);
        metrics_inc_recluster_row_nums_to_read(self.source.statistics.read_rows as u64);

        let max_threads = builder.ctx.get_settings().get_max_threads()? as usize;
        let avg_block = self
            .source
            .statistics
            .read_bytes
            .checked_div(self.source.parts.len())
            .unwrap_or(0);
        let max_io = if avg_block >= 64 << 20 {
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
            max_io,
        )?;
        let schema = table.schema_with_stream();
        let num_cols = schema.fields().len();
        if table.change_tracking_enabled() {
            let sctx = StreamContext::try_create(
                builder.ctx.get_function_context()?,
                schema,
                self.table_info.ident.seq,
                false,
                false,
            )?;
            builder
                .main_pipeline
                .add_transformer(|| TransformAddStreamColumns::new(sctx.clone()));
        }
        if !stats_gen.eval_operators.is_empty() {
            let (ops, fctx) = (stats_gen.eval_operators.clone(), stats_gen.func_ctx.clone());
            builder.main_pipeline.add_transformer(move || {
                CompoundBlockOperator::new(ops.clone(), fctx.clone(), num_cols)
            });
        }
        builder.main_pipeline.add_transform(|i, o| {
            Ok(ProcessorPtr::create(AccumulatingTransformer::create(
                i,
                o,
                SliceWideBlocks(48 << 20),
            )))
        })?;
        Ok(())
    }
}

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
        let mut cloned = self.clone();
        cloned.input = children.remove(0);
        PhysicalPlan::new(cloned)
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;
        let (table_arc, stats_gen, sort_schema, key_desc) =
            prepare_recluster_context(&builder.ctx, &self.table_info, self.level, None)?;
        let table = FuseTable::try_from_table(table_arc.as_ref())?;
        let thresholds = table.get_block_thresholds();
        let (rpb, bpb) = thresholds.calc_rows_for_recluster(
            self.total_rows,
            self.total_bytes,
            self.total_compressed,
        );
        let out_t = thresholds.recluster_output_thresholds(rpb, bpb);
        let rows_per_block = out_t.max_rows_per_block;
        let min_rows_per_block = out_t.min_rows_per_block;
        let bytes_per_block = bpb.max(thresholds.min_bytes_per_block);
        let local_id = builder.ctx.get_cluster().local_id();
        let node_idx = if !self.node_ids.is_empty() {
            self.node_ids
                .iter()
                .position(|id| id == &local_id)
                .ok_or_else(|| {
                    ErrorCode::Internal(format!("local node {local_id} missing from node_ids"))
                })?
        } else {
            builder
                .ctx
                .get_cluster()
                .get_nodes()
                .iter()
                .position(|n| n.id == local_id)
                .unwrap_or(0)
        };
        let bpn = self.buckets_per_node.max(1);
        let num_workers = builder.main_pipeline.output_len().max(1);
        let shared = NodeReclusterState::try_new(
            builder.ctx.clone(),
            table,
            stats_gen.clone(),
            sort_schema,
            key_desc,
            self,
            node_idx,
            bpn,
            rows_per_block,
            min_rows_per_block,
            bytes_per_block,
            num_workers,
        )?;
        let items: Vec<_> = (0..num_workers)
            .map(|w| ReclusterStreamingBucketProcessor::create_item(w, shared.clone()))
            .collect::<Result<_>>()?;
        builder
            .main_pipeline
            .add_pipe(Pipe::create(num_workers, num_workers, items));

        let num_ser =
            recommended_serializers(shared.spill_limit, shared.bytes_per_block, num_workers);
        builder
            .main_pipeline
            .add_pipe(Pipe::create(num_workers, num_ser, vec![
                create_resize_item(num_workers, num_ser),
            ]));

        let (vc_layout, qctx, ts) = (
            self.virtual_column_layout.clone(),
            builder.ctx.clone(),
            self.table_meta_timestamps,
        );
        builder.main_pipeline.add_transform(move |inp, out| {
            match &vc_layout {
                Some(l) => TransformSerializeBlock::try_create_with_virtual_layout(
                    qctx.clone(),
                    inp,
                    out,
                    table,
                    stats_gen.clone(),
                    MutationKind::Recluster,
                    Arc::new(l.clone()),
                    ts,
                )?,
                None => TransformSerializeBlock::try_create(
                    qctx.clone(),
                    inp,
                    out,
                    table,
                    stats_gen.clone(),
                    MutationKind::Recluster,
                    ts,
                )?,
            }
            .into_processor()
        })?;
        Ok(())
    }
}

fn compute_spill_limit(max_mem: usize, used_mem: usize, query_mem: usize, ratio: usize) -> usize {
    let r = if ratio > 0 { ratio.min(100) } else { 60 };
    let global_lim =
        (max_mem > 0).then(|| max_mem.saturating_sub(used_mem).saturating_mul(r) / 100);
    let query_lim = (query_mem > 0).then_some(query_mem);
    match (global_lim, query_lim) {
        (None, None) => 4usize << 30,
        (Some(g), None) => g,
        (None, Some(q)) => q,
        (Some(g), Some(q)) => g.min(q),
    }
}

fn recommended_serializers(
    spill_limit: usize,
    bytes_per_block: usize,
    num_workers: usize,
) -> usize {
    let ser_mem = (spill_limit * 20 / 100).max(384 << 20);
    (ser_mem / bytes_per_block.max(32 << 20))
        .max(4)
        .min(num_workers.saturating_sub(1).max(1))
        .max(1)
}

#[derive(Default)]
struct BucketInputs {
    blocks: Vec<DataBlock>,
    phase_a_bytes: usize,
    tight_bytes: usize,
    rows: usize,
}

#[derive(Default)]
struct UnpackState {
    next_ch: usize,
    active: Option<(usize, Vec<FlightData>, usize)>,
}

#[derive(Default)]
struct TightBudgetTracker {
    live: AtomicUsize,
    notify: Notify,
}

struct TightReservationGuard {
    tracker: Arc<TightBudgetTracker>,
    reserved: usize,
}

impl TightReservationGuard {
    fn new(tracker: Arc<TightBudgetTracker>, est: usize) -> Self {
        tracker.live.fetch_add(est, Ordering::Relaxed);
        Self {
            tracker,
            reserved: est,
        }
    }

    fn grow_to(&mut self, actual: usize) {
        if actual > self.reserved {
            self.tracker
                .live
                .fetch_add(actual - self.reserved, Ordering::Relaxed);
            self.reserved = actual;
        }
    }

    fn commit(mut self, actual: usize) {
        if actual > self.reserved {
            self.tracker
                .live
                .fetch_add(actual - self.reserved, Ordering::Relaxed);
        } else if actual < self.reserved {
            self.tracker
                .live
                .fetch_sub(self.reserved - actual, Ordering::Relaxed);
            self.tracker.notify.notify_waiters();
        }
        self.reserved = 0;
    }
}

impl Drop for TightReservationGuard {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.tracker
                .live
                .fetch_sub(self.reserved, Ordering::Relaxed);
            self.tracker.notify.notify_waiters();
        }
    }
}

struct AbortTasks(FuturesUnordered<JoinHandle<Result<()>>>);
impl Drop for AbortTasks {
    fn drop(&mut self) {
        for h in self.0.iter() {
            h.abort();
        }
        self.0.clear();
    }
}

struct TightPrefetchCtx {
    abort_checker: AbortChecker,
    scan_progress: Arc<Progress>,
    block_reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    tight_blocks: NodeTightBlocks,
}

struct NodeReclusterState {
    cluster_stats_gen: ClusterStatsGenerator,
    sort_schema: DataSchemaRef,
    arrow_schema: Arc<ArrowSchema>,
    split_keys: Arc<[Vec<u8>]>,
    key_desc: SortKeyDescription,
    buckets_per_node: usize,
    node_bucket_start: usize,
    rows_per_block: usize,
    min_rows_per_block: usize,
    bytes_per_block: usize,
    spill_limit: usize,
    max_memory_usage: usize,
    max_bucket_bytes: usize,
    max_live_bytes: usize,
    unpack_trigger: usize,
    num_workers: usize,
    live_workers: AtomicUsize,
    phase_a_done: AtomicUsize,
    channel_ranges: Vec<(usize, usize)>,
    channels: Vec<Mutex<Vec<FlightData>>>,
    buckets: Vec<Mutex<BucketInputs>>,
    total_phase_a_comp: AtomicUsize,
    unpack_state: Mutex<UnpackState>,
    unpack_in_flight: Arc<AtomicUsize>,
    unpack_pending_bytes: Arc<AtomicUsize>,
    live_unpacked_bytes: AtomicUsize,
    live_sort_bytes: Arc<AtomicUsize>,
    unpack_notify: Arc<Notify>,
    bucket_blockers: Vec<AtomicUsize>,
    tight_blockers: Vec<AtomicUsize>,
    buckets_dispatched: AtomicUsize,
    tight_tracker: Arc<TightBudgetTracker>,
    ready_tx: async_channel::Sender<Result<usize>>,
    ready_rx: async_channel::Receiver<Result<usize>>,
    sort_permits: Arc<Semaphore>,
    salt: AtomicUsize,
    prefetch_ctx: Mutex<Option<TightPrefetchCtx>>,
    prefetch_handle: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for NodeReclusterState {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl NodeReclusterState {
    #[allow(clippy::too_many_arguments)]
    fn try_new(
        ctx: Arc<QueryContext>,
        table: &FuseTable,
        cluster_stats_gen: ClusterStatsGenerator,
        sort_schema: DataSchemaRef,
        key_desc: SortKeyDescription,
        sink: &ReclusterRangeSink,
        node_idx: usize,
        buckets_per_node: usize,
        rows_per_block: usize,
        min_rows_per_block: usize,
        bytes_per_block: usize,
        num_workers: usize,
    ) -> Result<Arc<Self>> {
        let schema = table.schema_with_stream();
        let proj = Projection::Columns((0..schema.fields().len()).collect());
        let block_reader = BlockReader::create(
            ctx.clone(),
            table.file_owner(),
            table.get_operator(),
            schema,
            proj,
            CachePolicy::READ_ONLY,
        )?;
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let read_settings = ReadSettings::from_ctx(&table_ctx)?;
        let arrow_schema = Arc::new(ArrowSchema::from(sort_schema.as_ref()));

        let mut channel_ranges = vec![(usize::MAX, 0usize); num_workers];
        for b in 0..buckets_per_node {
            let ch = bucket_to_local_channel(b, buckets_per_node, num_workers);
            channel_ranges[ch].0 = channel_ranges[ch].0.min(b);
            channel_ranges[ch].1 = channel_ranges[ch].1.max(b + 1);
        }
        for r in &mut channel_ranges {
            if r.0 == usize::MAX {
                *r = (0, 0);
            }
        }

        let tight_blocks = sink
            .tight_blocks_by_node
            .get(node_idx)
            .cloned()
            .unwrap_or_default();
        let bucket_blockers: Vec<_> = (0..buckets_per_node).map(|_| AtomicUsize::new(1)).collect();
        let tight_blockers: Vec<_> = (0..buckets_per_node).map(|_| AtomicUsize::new(0)).collect();
        for &(lo, hi, _) in &tight_blocks.spans {
            for b in
                (lo as usize).min(buckets_per_node - 1)..=(hi as usize).min(buckets_per_node - 1)
            {
                bucket_blockers[b].fetch_add(1, Ordering::Relaxed);
                tight_blockers[b].fetch_add(1, Ordering::Relaxed);
            }
        }
        let s = ctx.get_settings();
        let max_memory_usage = s.get_max_memory_usage()? as usize;
        let spill_limit = compute_spill_limit(
            max_memory_usage,
            GLOBAL_MEM_STAT.get_memory_usage(),
            s.get_max_query_memory_usage()? as usize,
            s.get_sort_spilling_memory_ratio()?,
        );
        let (ready_tx, ready_rx) = async_channel::unbounded();
        let scan_progress = ctx.get_scan_progress();
        let prefetch_ctx = (!tight_blocks.parts.is_empty()).then(|| TightPrefetchCtx {
            abort_checker: ctx.get_abort_checker(),
            scan_progress,
            block_reader,
            read_settings,
            storage_format: table.get_storage_format(),
            tight_blocks,
        });

        Ok(Arc::new(Self {
            cluster_stats_gen,
            sort_schema,
            arrow_schema,
            split_keys: Arc::from(sink.split_keys.clone()),
            key_desc,
            buckets_per_node,
            node_bucket_start: node_idx.saturating_mul(buckets_per_node),
            rows_per_block: rows_per_block.max(1),
            min_rows_per_block: min_rows_per_block.max(1),
            bytes_per_block: bytes_per_block.max(1 << 20),
            spill_limit,
            max_memory_usage,
            max_bucket_bytes: (spill_limit * 65 / 100).min(spill_limit),
            max_live_bytes: (spill_limit * 80 / 100).min(spill_limit),
            unpack_trigger: (spill_limit * 20 / 100).min(8 << 30),
            num_workers,
            live_workers: AtomicUsize::new(num_workers),
            phase_a_done: AtomicUsize::new(0),
            channel_ranges,
            channels: (0..num_workers).map(|_| Mutex::default()).collect(),
            buckets: (0..buckets_per_node).map(|_| Mutex::default()).collect(),
            total_phase_a_comp: AtomicUsize::new(0),
            unpack_state: Mutex::default(),
            unpack_in_flight: Arc::new(AtomicUsize::new(0)),
            unpack_pending_bytes: Arc::new(AtomicUsize::new(0)),
            live_unpacked_bytes: AtomicUsize::new(0),
            live_sort_bytes: Arc::new(AtomicUsize::new(0)),
            unpack_notify: Arc::new(Notify::new()),
            bucket_blockers,
            tight_blockers,
            buckets_dispatched: AtomicUsize::new(0),
            tight_tracker: Arc::new(TightBudgetTracker::default()),
            ready_tx,
            ready_rx,
            sort_permits: Arc::new(Semaphore::new(
                (spill_limit / (bytes_per_block.max(32 << 20).saturating_mul(4)))
                    .clamp(2, (num_workers / 2).clamp(2, 8)),
            )),
            salt: AtomicUsize::new(0),
            prefetch_ctx: Mutex::new(prefetch_ctx),
            prefetch_handle: Mutex::new(None),
        }))
    }

    fn shutdown(&self) {
        self.ready_tx.close();
        self.tight_tracker.notify.notify_waiters();
        self.unpack_notify.notify_waiters();
        *self.prefetch_ctx.lock().unwrap() = None;
        if let Some(h) = self.prefetch_handle.lock().unwrap().take() {
            h.abort();
        }
        for ch in &self.channels {
            ch.lock().unwrap().clear();
        }
        self.total_phase_a_comp.store(0, Ordering::Relaxed);
        for b in &self.buckets {
            *b.lock().unwrap() = BucketInputs::default();
        }
    }

    fn check_node_headroom(&self, extra_bytes: usize) -> Result<()> {
        if self.max_memory_usage > 0 {
            let used = GLOBAL_MEM_STAT.get_memory_usage();
            let cap = self.max_memory_usage.saturating_mul(85) / 100;
            if used.saturating_add(extra_bytes) > cap {
                return Err(ErrorCode::Internal(format!(
                    "{RECLUSTER_RANGE_BUCKET_OVERFLOW}: global memory {used} + {extra_bytes} exceeded headroom cap {cap}"
                )));
            }
        }
        Ok(())
    }

    fn push_phase_a_frame(&self, worker_id: usize, fd: FlightData) -> Result<()> {
        let sz = flight_data_size(&fd);
        self.check_node_headroom(sz)?;
        let retained = self
            .total_phase_a_comp
            .fetch_add(sz, Ordering::Relaxed)
            .saturating_add(sz);
        if let Err(err) = check_bucket_cap(worker_id, retained, self.max_bucket_bytes) {
            self.total_phase_a_comp.fetch_sub(sz, Ordering::Relaxed);
            return Err(err);
        }
        self.channels[worker_id].lock().unwrap().push(fd);
        Ok(())
    }

    fn release_bucket_blocker(&self, bucket_id: usize) {
        if self.bucket_blockers[bucket_id].fetch_sub(1, Ordering::AcqRel) == 1 {
            let _ = self.ready_tx.try_send(Ok(bucket_id));
            self.tight_tracker.notify.notify_waiters();
            if self.buckets_dispatched.fetch_add(1, Ordering::AcqRel) + 1 == self.buckets_per_node {
                self.ready_tx.close();
            }
            self.unpack_notify.notify_waiters();
        }
    }

    fn on_phase_a_worker_done(self: &Arc<Self>) {
        if self.phase_a_done.fetch_add(1, Ordering::AcqRel) + 1 != self.num_workers {
            return;
        }
        let init_comp = self.total_phase_a_comp.load(Ordering::Relaxed);
        debug!(event = "recluster.phase_a_done", comp_mb = init_comp >> 20, buckets = self.buckets_per_node; "Phase A done");
        self.unpack_notify.notify_waiters();
        if let Some(pctx) = self.prefetch_ctx.lock().unwrap().take() {
            let shared = self.clone();
            *self.prefetch_handle.lock().unwrap() =
                Some(GlobalIORuntime::instance().spawn(async move {
                    shared.run_tight_prefetcher(pctx, init_comp).await;
                }));
        }
    }

    fn can_start_next_channel(&self) -> bool {
        let live_unpacked = self.live_unpacked_bytes.load(Ordering::Relaxed);
        live_unpacked == 0
            || (live_unpacked < self.unpack_trigger
                && self.total_live_bytes() < self.max_live_bytes.saturating_mul(65) / 100)
    }

    fn can_dispatch_unpack(&self, est: usize) -> bool {
        let in_flight = self.unpack_in_flight.load(Ordering::Acquire);
        if in_flight == 0 {
            return true;
        }
        let max_conc = (self.num_workers / 2).clamp(2, 8);
        let pending = self
            .unpack_pending_bytes
            .load(Ordering::Relaxed)
            .saturating_add(est);
        in_flight < max_conc
            && self.total_live_bytes().saturating_add(est)
                <= self.max_live_bytes.saturating_mul(75) / 100
            && self.check_node_headroom(pending).is_ok()
    }

    fn has_unpack_work(&self) -> bool {
        if self.phase_a_done.load(Ordering::Acquire) < self.num_workers {
            return false;
        }
        let st = self.unpack_state.lock().unwrap();
        match &st.active {
            Some((_, items, _)) => items
                .last()
                .is_some_and(|fd| self.can_dispatch_unpack(flight_data_decoded_est(fd))),
            None => st.next_ch < self.num_workers && self.can_start_next_channel(),
        }
    }

    fn poll_unpack_work(&self) -> Option<(usize, FlightData, UnpackGuard)> {
        if self.phase_a_done.load(Ordering::Acquire) < self.num_workers {
            return None;
        }
        let mut empty_ranges = Vec::new();
        let work = {
            let mut st = self.unpack_state.lock().unwrap();
            let mut out = None;
            loop {
                if let Some((ch, items, _)) = &mut st.active {
                    let Some(next) = items.last() else {
                        break;
                    };
                    let est = flight_data_decoded_est(next);
                    if !self.can_dispatch_unpack(est) {
                        break;
                    }
                    let fd = items.pop().unwrap();
                    let guard = UnpackGuard::acquire(
                        self.live_sort_bytes.clone(),
                        self.unpack_in_flight.clone(),
                        self.unpack_pending_bytes.clone(),
                        self.unpack_notify.clone(),
                        est,
                    );
                    out = Some((*ch, fd, guard));
                    break;
                }
                if st.next_ch >= self.num_workers || !self.can_start_next_channel() {
                    break;
                }
                let ch = st.next_ch;
                st.next_ch += 1;
                let (lo, hi) = self.channel_ranges[ch];
                let mut frames = std::mem::take(&mut *self.channels[ch].lock().unwrap());
                if lo >= hi {
                    let dropped: usize = frames.iter().map(flight_data_size).sum();
                    if dropped > 0 {
                        self.total_phase_a_comp
                            .fetch_sub(dropped, Ordering::Relaxed);
                    }
                    continue;
                }
                let Some(first) = frames.pop() else {
                    empty_ranges.push((lo, hi));
                    continue;
                };
                let est = flight_data_decoded_est(&first);
                let guard = UnpackGuard::acquire(
                    self.live_sort_bytes.clone(),
                    self.unpack_in_flight.clone(),
                    self.unpack_pending_bytes.clone(),
                    self.unpack_notify.clone(),
                    est,
                );
                let rem = frames.len() + 1;
                st.active = Some((ch, frames, rem));
                out = Some((ch, first, guard));
                break;
            }
            out
        };
        for (lo, hi) in empty_ranges {
            for b in lo..hi {
                self.release_bucket_blocker(b);
            }
        }
        if work.is_some() {
            self.unpack_notify.notify_waiters();
        }
        work
    }

    fn total_live_bytes(&self) -> usize {
        self.total_phase_a_comp
            .load(Ordering::Relaxed)
            .saturating_add(self.live_unpacked_bytes.load(Ordering::Relaxed))
            .saturating_add(self.tight_tracker.live.load(Ordering::Relaxed))
            .saturating_add(self.live_sort_bytes.load(Ordering::Relaxed))
    }

    fn process_unpack_work(
        &self,
        ch: usize,
        fd: FlightData,
        mut decode_guard: UnpackGuard,
        encoder: &KeyEncoder,
    ) -> Result<()> {
        let (lo, hi) = self.channel_ranges[ch];
        let fd_sz = flight_data_size(&fd);
        // `decode_guard` reserved `est` in `live_sort_bytes` and
        // `unpack_pending_bytes` before dispatch; enforce caps before
        // allocating the decompressed Arrow IPC body.
        self.check_node_headroom(self.unpack_pending_bytes.load(Ordering::Relaxed))?;
        check_bucket_cap(lo, self.total_live_bytes(), self.max_live_bytes)?;
        let block = deserialize_flight_data(fd, &self.sort_schema, &self.arrow_schema);
        self.total_phase_a_comp.fetch_sub(fd_sz, Ordering::Relaxed);
        decode_guard.mark_decoded();
        let block = block?;
        if !block.is_empty() {
            let blk_sz = block.memory_size();
            if blk_sz > decode_guard.mem.reserved {
                decode_guard.mem.add(blk_sz - decode_guard.mem.reserved);
            }
            self.check_node_headroom(self.unpack_pending_bytes.load(Ordering::Relaxed))?;
            check_bucket_cap(lo, self.total_live_bytes(), self.max_live_bytes)?;
            let scattered = route_and_scatter_rows(
                block,
                lo,
                hi.saturating_sub(1).max(lo),
                self.node_bucket_start,
                &self.split_keys,
                encoder,
                &self.salt,
            )?;
            let total_sub: usize = scattered.iter().map(|(_, s)| s.memory_size()).sum();
            if total_sub > decode_guard.mem.reserved {
                decode_guard.mem.add(total_sub - decode_guard.mem.reserved);
            }
            self.check_node_headroom(self.unpack_pending_bytes.load(Ordering::Relaxed))?;
            check_bucket_cap(lo, self.total_live_bytes(), self.max_live_bytes)?;
            for (local_b, sub) in scattered {
                let (sz, nr) = (sub.memory_size(), sub.num_rows());
                self.live_unpacked_bytes.fetch_add(sz, Ordering::Relaxed);
                decode_guard.release_mem(sz);
                check_bucket_cap(local_b, self.total_live_bytes(), self.max_live_bytes)?;
                let mut b = self.buckets[local_b].lock().unwrap();
                b.phase_a_bytes = b.phase_a_bytes.saturating_add(sz);
                b.rows = b.rows.saturating_add(nr);
                check_bucket_cap(
                    local_b,
                    bucket_sort_footprint(b.phase_a_bytes + b.tight_bytes, b.rows),
                    self.max_bucket_bytes,
                )?;
                b.blocks.push(sub);
            }
        }
        let finished = {
            let mut st = self.unpack_state.lock().unwrap();
            let active = st.active.as_mut().expect("active channel");
            active.2 -= 1;
            let done = active.2 == 0;
            if done {
                st.active = None;
            }
            done
        };
        drop(decode_guard);
        if finished {
            for b in lo..hi {
                self.release_bucket_blocker(b);
            }
            self.tight_tracker.notify.notify_waiters();
            self.unpack_notify.notify_waiters();
        }
        Ok(())
    }

    fn fail_prefetch(&self, err: ErrorCode) {
        let _ = self.ready_tx.try_send(Err(err));
        self.ready_tx.close();
        self.unpack_notify.notify_waiters();
    }

    async fn run_tight_prefetcher(self: Arc<Self>, pctx: TightPrefetchCtx, init_comp: usize) {
        let pctx = Arc::new(pctx);
        let total = pctx.tight_blocks.parts.len();
        let avg = pctx
            .tight_blocks
            .spans
            .iter()
            .map(|s| s.2)
            .sum::<u64>()
            .checked_div(total as u64)
            .unwrap_or(0);
        let io_conc = if avg >= 64 << 20 {
            self.num_workers.clamp(4, 12)
        } else {
            self.num_workers.clamp(4, 16)
        };
        let tight_base = (self.spill_limit * 18 / 100).min(8 << 30);
        let tight_budget = if init_comp <= (512 << 20) {
            (self.spill_limit * 35 / 100).min(12 << 30).max(tight_base)
        } else {
            tight_base
        };
        let decode_permits = Arc::new(Semaphore::new((self.num_workers / 2).clamp(2, 8)));
        let mut in_flight = AbortTasks(FuturesUnordered::new());
        let mut next = 0usize;

        while next < total || !in_flight.0.is_empty() {
            // Register and enable wakeup BEFORE checking readiness/budget predicates so
            // concurrent `finish_bucket()` / `shutdown()` notifications cannot be lost.
            let fut = self.tight_tracker.notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();

            if self.ready_tx.is_closed() || self.live_workers.load(Ordering::Acquire) == 0 {
                return;
            }
            if let Err(err) = pctx.abort_checker.try_check_aborting() {
                return self.fail_prefetch(err);
            }
            while next < total && in_flight.0.len() < io_conc {
                let (lo_u16, hi_u16, est_u64) = pctx.tight_blocks.spans[next];
                let (lo, hi) = (
                    (lo_u16 as usize).min(self.buckets_per_node - 1),
                    (hi_u16 as usize).min(self.buckets_per_node - 1),
                );
                let est = (est_u64 as usize).max(1);
                let first_unready = self
                    .bucket_blockers
                    .iter()
                    .position(|b| b.load(Ordering::Acquire) > 0)
                    .unwrap_or(self.buckets_per_node);
                let must_read = first_unready < self.buckets_per_node
                    && self.tight_blockers[first_unready].load(Ordering::Acquire) > 0
                    && lo <= first_unready
                    && self.ready_rx.is_empty()
                    && in_flight.0.is_empty();
                if (self
                    .tight_tracker
                    .live
                    .load(Ordering::Relaxed)
                    .saturating_add(est)
                    > tight_budget
                    || self.total_live_bytes().saturating_add(est)
                        > self.max_live_bytes.saturating_mul(75) / 100)
                    && !must_read
                {
                    break;
                }
                let part_ptr = pctx.tight_blocks.parts.partitions[next].clone();
                next += 1;
                let res = TightReservationGuard::new(self.tight_tracker.clone(), est);
                let (shared, pc, dp) = (self.clone(), pctx.clone(), decode_permits.clone());
                in_flight
                    .0
                    .push(GlobalIORuntime::instance().spawn(async move {
                        shared.read_tight_block(pc, dp, part_ptr, lo, hi, res).await
                    }));
            }
            if in_flight.0.is_empty() && next >= total {
                break;
            }
            tokio::select! {
                Some(joined) = in_flight.0.next(), if !in_flight.0.is_empty() => match joined {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => return self.fail_prefetch(err),
                    Err(e) => return self.fail_prefetch(ErrorCode::Internal(format!("tight prefetch cancelled: {e}"))),
                },
                _ = &mut fut, if next < total => {}
            }
        }
    }

    async fn read_tight_block(
        self: Arc<Self>,
        pctx: Arc<TightPrefetchCtx>,
        decode_permits: Arc<Semaphore>,
        part_ptr: PartInfoPtr,
        lo: usize,
        hi: usize,
        reservation: TightReservationGuard,
    ) -> Result<()> {
        let part = FuseBlockPartInfo::from_part(&part_ptr)?;
        let data = pctx
            .block_reader
            .read_files_by_merge_io(&pctx.read_settings, &part.data_files(), &None)
            .await?;
        let _permit = decode_permits
            .acquire_owned()
            .await
            .map_err(|e| ErrorCode::Internal(format!("decode semaphore closed: {e}")))?;
        let shared = self.clone();
        spawn_blocking(move || -> Result<()> {
            let part = FuseBlockPartInfo::from_part(&part_ptr)?;
            let block = pctx.block_reader.deserialize_files(
                part.nums_rows,
                &part.data_files(),
                data.columns_chunks()?,
                &pctx.storage_format,
            )?;
            if block.is_empty() {
                reservation.commit(0);
                return Ok(());
            }
            pctx.scan_progress.incr(&ProgressValues {
                rows: block.num_rows(),
                bytes: block.memory_size(),
            });
            let mut reservation = reservation;
            let encoder = KeyEncoder::new(shared.key_desc.clone())?;
            let mut actual = 0usize;
            let mut push_chunk = |chunk: DataBlock| -> Result<()> {
                for (local_b, sub) in route_and_scatter_rows(
                    chunk,
                    lo,
                    hi,
                    shared.node_bucket_start,
                    &shared.split_keys,
                    &encoder,
                    &shared.salt,
                )? {
                    let (sz, nr) = (sub.memory_size(), sub.num_rows());
                    actual = actual.saturating_add(sz);
                    reservation.grow_to(actual);
                    let mut b = shared.buckets[local_b].lock().unwrap();
                    b.tight_bytes = b.tight_bytes.saturating_add(sz);
                    b.rows = b.rows.saturating_add(nr);
                    check_bucket_cap(
                        local_b,
                        bucket_sort_footprint(b.phase_a_bytes + b.tight_bytes, b.rows),
                        shared.max_bucket_bytes,
                    )?;
                    b.blocks.push(sub);
                }
                shared.check_node_headroom(0)?;
                check_bucket_cap(lo, shared.total_live_bytes(), shared.max_live_bytes)?;
                Ok(())
            };
            if shared.cluster_stats_gen.eval_operators.is_empty() {
                push_chunk(block)?;
            } else {
                eval_tight_block_chunks(
                    block,
                    lo,
                    shared.max_bucket_bytes,
                    shared.max_live_bytes,
                    |mut chunk| {
                        for op in &shared.cluster_stats_gen.eval_operators {
                            chunk = op.execute(&shared.cluster_stats_gen.func_ctx, chunk)?;
                        }
                        Ok(chunk)
                    },
                    |extra| {
                        shared.check_node_headroom(extra)?;
                        Ok(shared.total_live_bytes().saturating_add(extra))
                    },
                    &mut push_chunk,
                )?;
            }
            reservation.commit(actual);
            shared.check_node_headroom(0)?;
            check_bucket_cap(lo, shared.total_live_bytes(), shared.max_live_bytes)?;
            Ok(())
        })
        .await
        .map_err(|e| ErrorCode::Internal(format!("tight decode task cancelled: {e}")))??;
        for b in lo..=hi {
            self.tight_blockers[b].fetch_sub(1, Ordering::AcqRel);
            self.release_bucket_blocker(b);
        }
        Ok(())
    }

    fn finish_bucket(&self, phase_a_bytes: usize, tight_bytes: usize) {
        if phase_a_bytes > 0 {
            self.live_unpacked_bytes
                .fetch_sub(phase_a_bytes, Ordering::Relaxed);
        }
        if tight_bytes > 0 {
            self.tight_tracker
                .live
                .fetch_sub(tight_bytes, Ordering::Relaxed);
        }
        self.tight_tracker.notify.notify_waiters();
        self.unpack_notify.notify_waiters();
    }
}

const TIGHT_EVAL_PROBE_ROWS: usize = 256;
const TIGHT_EVAL_MAX_CHUNK_ROWS: usize = 8192;
const TIGHT_EVAL_TARGET_CHUNK_BYTES: usize = 48 << 20;

/// Evaluate cluster-key expressions on a tight block in bounded chunks: probe
/// the first 256 rows, reject with `RECLUSTER_RANGE_BUCKET_OVERFLOW` before
/// evaluating the rest if the projected expansion exceeds bucket/live caps,
/// and bound subsequent chunks to `<= 48 MiB` / `8192` rows.
fn eval_tight_block_chunks(
    block: DataBlock,
    lo: usize,
    max_bucket_bytes: usize,
    max_live_bytes: usize,
    mut eval_chunk: impl FnMut(DataBlock) -> Result<DataBlock>,
    mut check_extra: impl FnMut(usize) -> Result<usize>,
    mut on_chunk: impl FnMut(DataBlock) -> Result<()>,
) -> Result<()> {
    let total_rows = block.num_rows();
    let mut offset = 0usize;
    let mut chunk_rows = TIGHT_EVAL_PROBE_ROWS.min(total_rows);
    while offset < total_rows {
        let end = (offset + chunk_rows).min(total_rows);
        let slice = block.slice(offset..end);
        let evaluated = eval_chunk(slice).map_err(|e| {
            if e.code() == ErrorCode::MEMORY_EXCEEDS_LIMIT {
                ErrorCode::Internal(format!("{RECLUSTER_RANGE_BUCKET_OVERFLOW}: {e}"))
            } else {
                e
            }
        })?;
        let chunk_n = (end - offset).max(1);
        let chunk_bytes = block_materialized_bytes(&evaluated).max(evaluated.memory_size());
        let bpr = chunk_bytes / chunk_n;
        let rem_rows = total_rows.saturating_sub(end);
        if rem_rows > 0 {
            let est_rem = bpr.saturating_mul(rem_rows);
            let live_with_rem = check_extra(est_rem)?;
            check_bucket_cap(lo, live_with_rem, max_live_bytes)?;
            check_bucket_cap(
                lo,
                bucket_sort_footprint(chunk_bytes.saturating_add(est_rem), total_rows),
                max_bucket_bytes,
            )?;
            chunk_rows = (TIGHT_EVAL_TARGET_CHUNK_BYTES / bpr.max(1))
                .clamp(TIGHT_EVAL_PROBE_ROWS, TIGHT_EVAL_MAX_CHUNK_ROWS);
        }
        on_chunk(evaluated)?;
        offset = end;
    }
    Ok(())
}

/// Peak auxiliary sort bytes per row: `keyed` (16 B) + `order` (8 B) +
/// `VariableRows` offsets (8 B).
const SORT_AUX_BYTES_PER_ROW: usize = 32;
const SORT_INDEX_BYTES_PER_ROW: usize = 24;
const ORDER_BYTES_PER_ROW: usize = std::mem::size_of::<BlockIndex>();

fn bucket_sort_footprint(data_bytes: usize, rows: usize) -> usize {
    data_bytes.saturating_add(rows.saturating_mul(SORT_AUX_BYTES_PER_ROW))
}

struct SortMemGuard {
    counter: Arc<AtomicUsize>,
    reserved: usize,
}

impl SortMemGuard {
    fn reserve(counter: Arc<AtomicUsize>, bytes: usize) -> Self {
        counter.fetch_add(bytes, Ordering::Relaxed);
        Self {
            counter,
            reserved: bytes,
        }
    }

    fn add(&mut self, extra: usize) {
        self.counter.fetch_add(extra, Ordering::Relaxed);
        self.reserved = self.reserved.saturating_add(extra);
    }

    fn shrink_to(&mut self, target: usize) {
        if self.reserved > target {
            self.counter
                .fetch_sub(self.reserved - target, Ordering::Relaxed);
            self.reserved = target;
        }
    }
}

impl Drop for SortMemGuard {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.counter.fetch_sub(self.reserved, Ordering::Relaxed);
        }
    }
}

fn flight_data_decoded_est(fd: &FlightData) -> usize {
    flight_data_uncompressed_body_size(fd).max(flight_data_size(fd))
}

struct UnpackGuard {
    mem: SortMemGuard,
    in_flight: Arc<AtomicUsize>,
    pending_bytes: Arc<AtomicUsize>,
    pending: usize,
    notify: Arc<Notify>,
}

impl UnpackGuard {
    fn acquire(
        live_sort_bytes: Arc<AtomicUsize>,
        in_flight: Arc<AtomicUsize>,
        pending_bytes: Arc<AtomicUsize>,
        notify: Arc<Notify>,
        est: usize,
    ) -> Self {
        in_flight.fetch_add(1, Ordering::AcqRel);
        pending_bytes.fetch_add(est, Ordering::Relaxed);
        Self {
            mem: SortMemGuard::reserve(live_sort_bytes, est),
            in_flight,
            pending_bytes,
            pending: est,
            notify,
        }
    }

    fn mark_decoded(&mut self) {
        if self.pending > 0 {
            self.pending_bytes
                .fetch_sub(self.pending, Ordering::Relaxed);
            self.pending = 0;
        }
    }

    fn release_mem(&mut self, bytes: usize) {
        let target = self.mem.reserved.saturating_sub(bytes);
        self.mem.shrink_to(target);
    }
}

impl Drop for UnpackGuard {
    fn drop(&mut self) {
        self.mark_decoded();
        self.mem.shrink_to(0);
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
        self.notify.notify_waiters();
    }
}

fn check_bucket_cap(bucket_id: usize, bucket_bytes: usize, max_bucket_bytes: usize) -> Result<()> {
    if bucket_bytes > max_bucket_bytes {
        return Err(ErrorCode::Internal(format!(
            "{RECLUSTER_RANGE_BUCKET_OVERFLOW}: bucket {bucket_id} bytes {bucket_bytes} exceeded cap {max_bucket_bytes}"
        )));
    }
    Ok(())
}

fn compress_blocks_to_flight(
    blocks: Vec<DataBlock>,
    arrow_schema: &Arc<ArrowSchema>,
) -> Result<FlightData> {
    let merged = if blocks.len() == 1 {
        blocks.into_iter().next().unwrap()
    } else {
        DataBlock::concat(&blocks)?
    };
    Ok(strip_tid(encode_block_for_thread(
        0,
        merged,
        arrow_schema,
        &IpcWriteOptions::default(),
        Some(BodyCompression::FastZstd(FLIGHT_FAST_ZSTD_LEVEL)),
    )?))
}

fn route_and_scatter_rows(
    block: DataBlock,
    lo: usize,
    hi: usize,
    node_bucket_start: usize,
    split_keys: &[Vec<u8>],
    encoder: &KeyEncoder,
    salt: &AtomicUsize,
) -> Result<Vec<(usize, DataBlock)>> {
    if block.is_empty() {
        return Ok(Vec::new());
    }
    if lo >= hi || split_keys.is_empty() {
        return Ok(vec![(lo, block)]);
    }
    let raw: Vec<usize> = encode_bucket_ids(&block, split_keys, encoder, salt)?
        .into_iter()
        .map(|g| g.saturating_sub(node_bucket_start).clamp(lo, hi))
        .collect();
    if raw.iter().all(|&b| b == raw[0]) {
        return Ok(vec![(raw[0], block)]);
    }
    let mut slot_of = vec![u32::MAX; hi - lo + 1];
    let mut present = Vec::new();
    let indices: Vec<u32> = raw
        .into_iter()
        .map(|b| match slot_of[b - lo] {
            u32::MAX => {
                let s = present.len() as u32;
                slot_of[b - lo] = s;
                present.push(b);
                s
            }
            s => s,
        })
        .collect();
    let scattered = block.scatter(&indices, present.len())?;
    Ok(present
        .into_iter()
        .zip(scattered)
        .filter(|(_, s)| !s.is_empty())
        .collect())
}

#[inline]
fn key_prefix_u64(key: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = key.len().min(8);
    buf[..n].copy_from_slice(&key[..n]);
    u64::from_be_bytes(buf)
}

fn sort_blocks_by_key(
    blocks: &[DataBlock],
    encoder: &KeyEncoder,
    max_bucket_bytes: usize,
    max_live_bytes: usize,
    mut sort_guard: Option<&mut SortMemGuard>,
    live_bytes_fn: impl Fn(usize) -> Result<usize>,
) -> Result<(Vec<BlockIndex>, usize, usize)> {
    let (mut rows, mut bytes) = (0usize, 0usize);
    for b in blocks {
        rows = rows.saturating_add(b.num_rows());
        bytes = bytes.saturating_add(b.memory_size());
    }
    check_bucket_cap(0, bucket_sort_footprint(bytes, rows), max_bucket_bytes)?;
    let idx_bytes = rows.saturating_mul(SORT_INDEX_BYTES_PER_ROW);
    if let Some(g) = sort_guard.as_deref_mut() {
        g.add(idx_bytes);
    }
    check_bucket_cap(0, live_bytes_fn(idx_bytes)?, max_live_bytes)?;

    let mut encoded = Vec::with_capacity(blocks.len());
    let mut enc_bytes = 0usize;
    for b in blocks {
        let est = encoder.estimated_encoded_bytes(b);
        check_bucket_cap(
            0,
            bytes
                .saturating_add(enc_bytes)
                .saturating_add(est)
                .saturating_add(idx_bytes),
            max_bucket_bytes,
        )?;
        check_bucket_cap(0, live_bytes_fn(est)?.saturating_add(est), max_live_bytes)?;
        let enc = encoder.encode_block(b)?;
        let sz = enc.memory_size();
        enc_bytes = enc_bytes.saturating_add(sz);
        if let Some(g) = sort_guard.as_deref_mut() {
            g.add(sz);
        }
        check_bucket_cap(
            0,
            bytes.saturating_add(enc_bytes).saturating_add(idx_bytes),
            max_bucket_bytes,
        )?;
        check_bucket_cap(0, live_bytes_fn(idx_bytes)?, max_live_bytes)?;
        encoded.push(enc);
    }
    let mut keyed: Vec<(u64, u32, u32)> = Vec::with_capacity(rows);
    for (bi, enc) in encoded.iter().enumerate() {
        for ri in 0..enc.len() {
            keyed.push((key_prefix_u64(enc.row(ri)), bi as u32, ri as u32));
        }
    }
    keyed.sort_unstable_by(|&(p1, b1, r1), &(p2, b2, r2)| {
        p1.cmp(&p2).then_with(|| {
            encoded[b1 as usize]
                .row(r1 as usize)
                .cmp(encoded[b2 as usize].row(r2 as usize))
        })
    });
    let order: Vec<BlockIndex> = keyed.into_iter().map(|(_, b, r)| (b, r)).collect();
    if let Some(g) = sort_guard {
        g.shrink_to(rows.saturating_mul(ORDER_BYTES_PER_ROW));
    }
    Ok((order, rows, bytes))
}

fn compute_balanced_output_slices(
    total_rows: usize,
    total_bytes: usize,
    rows_per_block: usize,
    min_rows_per_block: usize,
    bytes_per_block: usize,
) -> Vec<(usize, usize)> {
    if total_rows == 0 {
        return Vec::new();
    }
    let target = rows_per_block
        .min((bytes_per_block / (total_bytes / total_rows).max(1)).max(1))
        .max(1);
    if total_rows <= target {
        return vec![(0, total_rows)];
    }
    let min_cut = min_rows_per_block.min(target * 80 / 100);
    let (full, rem) = (total_rows / target, total_rows % target);
    let n = if rem == 0 || rem * 4 < target || total_rows / (full + 1) < min_cut {
        full.max(1)
    } else {
        full + 1
    };
    (0..n)
        .filter_map(|i| {
            let (s, e) = ((total_rows * i) / n, (total_rows * (i + 1)) / n);
            (e > s).then_some((s, e))
        })
        .collect()
}

fn column_has_var_width(col: &Column) -> bool {
    match col {
        Column::String(_)
        | Column::Binary(_)
        | Column::Variant(_)
        | Column::Bitmap(_)
        | Column::Geometry(_)
        | Column::Geography(_)
        | Column::Array(_)
        | Column::Map(_)
        | Column::Encoded(_) => true,
        Column::Nullable(c) => column_has_var_width(c.column()),
        Column::Tuple(fs) => fs.iter().any(column_has_var_width),
        _ => false,
    }
}

/// Logical payload bytes for rows `[start..end)` of `col`, excluding shared
/// backing buffers so nested slices (`ARRAY(STRING)`, `MAP`, etc.) never
/// double-count parent buffers per row.
fn column_slice_logical_bytes(col: &Column, start: usize, end: usize) -> usize {
    let n = end.saturating_sub(start);
    if n == 0 {
        return 0;
    }
    match col {
        Column::String(c) => c.views()[start..end]
            .iter()
            .map(|v| 16usize.saturating_add(v.length as usize))
            .sum(),
        Column::Binary(c) | Column::Variant(c) | Column::Bitmap(c) | Column::Geometry(c) => {
            let offs = c.offsets();
            n.saturating_mul(8)
                .saturating_add((offs[end] - offs[start]) as usize)
        }
        Column::Geography(c) => {
            let offs = c.0.offsets();
            n.saturating_mul(8)
                .saturating_add((offs[end] - offs[start]) as usize)
        }
        Column::Array(c) | Column::Map(c) => {
            let offs = c.offsets();
            let s = offs[start] as usize;
            let e = offs[end] as usize;
            n.saturating_mul(8)
                .saturating_add(column_slice_logical_bytes(c.values(), s, e))
        }
        Column::Nullable(c) => {
            if n == 1 && !c.validity().get_bit(start) {
                1
            } else {
                n.saturating_add(column_slice_logical_bytes(c.column(), start, end))
            }
        }
        Column::Tuple(fs) => fs
            .iter()
            .map(|f| column_slice_logical_bytes(f, start, end))
            .sum(),
        Column::Encoded(enc) => (start..end)
            .map(|r| enc.with_row(r, |v, idx| column_slice_logical_bytes(v, idx, idx + 1)))
            .sum(),
        other => n.saturating_mul(other.memory_size(true) / other.len().max(1)),
    }
}

fn column_row_bytes(col: &Column, row: usize) -> usize {
    column_slice_logical_bytes(col, row, row + 1)
}

fn scalar_logical_bytes(scalar: &Scalar) -> usize {
    match scalar {
        Scalar::String(s) => 16usize.saturating_add(s.len()),
        Scalar::Binary(b) | Scalar::Variant(b) | Scalar::Bitmap(b) | Scalar::Geometry(b) => {
            8usize.saturating_add(b.len())
        }
        Scalar::Geography(g) => 8usize.saturating_add(g.0.len()),
        Scalar::Array(col) | Scalar::Map(col) => {
            8usize.saturating_add(column_slice_logical_bytes(col, 0, col.len()))
        }
        Scalar::Tuple(fs) => fs.iter().map(scalar_logical_bytes).sum(),
        other => other.as_ref().memory_size(),
    }
}

fn gather_slice(blocks: &DataBlockVec, indices: &[BlockIndex]) -> DataBlock {
    let mut chunk_idx = ChunkIndex::default();
    for &(bi, ri) in indices {
        chunk_idx.push_merge(bi, ri);
    }
    blocks.take(&chunk_idx)
}

/// Split any base slice whose actual materialized per-row payload exceeds
/// `bytes_per_block`, returning `(start, end, actual_bytes)` tuples so neither
/// `DataBlockVec::take` nor downstream Parquet serialization can spike memory on
/// skewed variable-width payloads or wide constant columns.
fn bound_slices_by_actual_bytes(
    blocks: &[DataBlock],
    order: &[BlockIndex],
    base_slices: Vec<(usize, usize)>,
    bytes_per_block: usize,
) -> Vec<(usize, usize, usize)> {
    let max_bytes = bytes_per_block.max(1);
    let mut fixed_per_row = Vec::with_capacity(blocks.len());
    let mut var_cols: Vec<Vec<Column>> = Vec::with_capacity(blocks.len());
    let mut any_var = false;
    for blk in blocks {
        let nr = blk.num_rows().max(1);
        let (mut fixed, mut vars) = (0usize, Vec::new());
        for entry in blk.columns() {
            match entry.value() {
                Value::Column(col) => {
                    if column_has_var_width(&col) {
                        any_var = true;
                        vars.push(col);
                    } else {
                        fixed = fixed.saturating_add(col.memory_size(true) / nr);
                    }
                }
                Value::Scalar(scalar) => {
                    fixed = fixed.saturating_add(scalar_logical_bytes(&scalar));
                }
            }
        }
        fixed_per_row.push(fixed.max(1));
        var_cols.push(vars);
    }
    if !any_var
        && fixed_per_row
            .first()
            .is_none_or(|&f| fixed_per_row.iter().all(|&x| x == f))
    {
        let r_sz = fixed_per_row.first().copied().unwrap_or(1);
        let max_rows = (max_bytes / r_sz.max(1)).max(1);
        let mut out = Vec::with_capacity(base_slices.len());
        for (s, e) in base_slices {
            let mut cur = s;
            while cur < e {
                let next = (cur + max_rows).min(e);
                out.push((cur, next, (next - cur).saturating_mul(r_sz)));
                cur = next;
            }
        }
        return out;
    }
    let mut out = Vec::with_capacity(base_slices.len());
    for (s, e) in base_slices {
        let (mut sub_s, mut cur_b) = (s, 0usize);
        for (i, &(bi, ri)) in order.iter().enumerate().take(e).skip(s) {
            let bi = bi as usize;
            let ri = ri as usize;
            let r_sz = fixed_per_row[bi].saturating_add(
                var_cols[bi]
                    .iter()
                    .map(|c| column_row_bytes(c, ri))
                    .sum::<usize>(),
            );
            if cur_b > 0 && cur_b.saturating_add(r_sz) > max_bytes {
                out.push((sub_s, i, cur_b));
                sub_s = i;
                cur_b = 0;
            }
            cur_b = cur_b.saturating_add(r_sz);
        }
        if sub_s < e {
            out.push((sub_s, e, cur_b));
        }
    }
    out
}

struct ActiveSortedBucket {
    phase_a_bytes: usize,
    tight_bytes: usize,
    blocks: DataBlockVec,
    order: Vec<BlockIndex>,
    slices: Vec<(usize, usize, usize)>,
    next_slice: usize,
    _sort_guard: SortMemGuard,
    _permit: OwnedSemaphorePermit,
}

enum WorkerState {
    PhaseA,
    PhaseAFlush(Vec<DataBlock>, bool),
    PhaseBWait,
    PhaseBUnpack(usize, FlightData, UnpackGuard),
    PhaseBSort(BucketInputs, OwnedSemaphorePermit),
    PhaseBGather(ActiveSortedBucket),
    Finished,
}

struct ReclusterStreamingBucketProcessor {
    worker_id: usize,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<NodeReclusterState>,
    encoder: KeyEncoder,
    local_buf: Vec<DataBlock>,
    local_buf_bytes: usize,
    pending_out: Option<(DataBlock, SortMemGuard)>,
    state: WorkerState,
}

impl Drop for ReclusterStreamingBucketProcessor {
    fn drop(&mut self) {
        if self.shared.live_workers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.shutdown();
        }
    }
}

impl ReclusterStreamingBucketProcessor {
    fn create_item(worker_id: usize, shared: Arc<NodeReclusterState>) -> Result<PipeItem> {
        let (input, output) = (InputPort::create(), OutputPort::create());
        let proc = ProcessorPtr::create(Box::new(Self {
            worker_id,
            input: input.clone(),
            output: output.clone(),
            encoder: KeyEncoder::new(shared.key_desc.clone())?,
            shared,
            local_buf: Vec::new(),
            local_buf_bytes: 0,
            pending_out: None,
            state: WorkerState::PhaseA,
        }));
        Ok(PipeItem::create(proc, vec![input], vec![output]))
    }

    fn release_active(&self, active: ActiveSortedBucket) {
        let (pa, tb) = (active.phase_a_bytes, active.tight_bytes);
        drop(active.blocks);
        drop(active._permit);
        self.shared.finish_bucket(pa, tb);
    }
}

#[async_trait::async_trait]
impl Processor for ReclusterStreamingBucketProcessor {
    fn name(&self) -> String {
        "ReclusterStreamingBucketProcessor".to_string()
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            self.pending_out = None;
            self.local_buf.clear();
            match std::mem::replace(&mut self.state, WorkerState::Finished) {
                WorkerState::PhaseBSort(inp, _) => self
                    .shared
                    .finish_bucket(inp.phase_a_bytes, inp.tight_bytes),
                WorkerState::PhaseBGather(active) => self.release_active(active),
                _ => {}
            }
            return Ok(Event::Finished);
        }
        if let Some((block, gather_guard)) = self.pending_out.take() {
            if !self.output.can_push() {
                self.pending_out = Some((block, gather_guard));
                return Ok(Event::NeedConsume);
            }
            drop(gather_guard);
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }
        match &mut self.state {
            WorkerState::PhaseA => {
                if self.input.is_finished() {
                    if !self.local_buf.is_empty() {
                        self.local_buf_bytes = 0;
                        self.state =
                            WorkerState::PhaseAFlush(std::mem::take(&mut self.local_buf), true);
                        return Ok(Event::Sync);
                    }
                    self.shared.on_phase_a_worker_done();
                    self.state = WorkerState::PhaseBWait;
                    return Ok(Event::Async);
                }
                if !self.input.has_data() {
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
                let mut block = self.input.pull_data().unwrap()?;
                if let Some(meta) = block.take_meta()
                    && let Some(raw) = RawFlightDataMeta::downcast_from(meta)
                {
                    self.shared
                        .push_phase_a_frame(self.worker_id, raw.flight_data)?;
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
                if !block.is_empty() {
                    self.local_buf_bytes = self
                        .local_buf_bytes
                        .saturating_add(block_materialized_bytes(&block));
                    self.local_buf.push(block);
                    if self.local_buf_bytes >= LOCAL_COMPRESS_CHUNK_BYTES {
                        self.local_buf_bytes = 0;
                        self.state =
                            WorkerState::PhaseAFlush(std::mem::take(&mut self.local_buf), false);
                        return Ok(Event::Sync);
                    }
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
            WorkerState::PhaseAFlush(..)
            | WorkerState::PhaseBUnpack(..)
            | WorkerState::PhaseBSort(..) => Ok(Event::Sync),
            WorkerState::PhaseBWait => Ok(Event::Async),
            WorkerState::PhaseBGather(_) => Ok(if self.output.can_push() {
                Event::Sync
            } else {
                Event::NeedConsume
            }),
            WorkerState::Finished => {
                self.output.finish();
                Ok(Event::Finished)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        let res = (|| -> Result<()> {
            match std::mem::replace(&mut self.state, WorkerState::PhaseBWait) {
                WorkerState::PhaseAFlush(blocks, is_eof) => {
                    let fd = compress_blocks_to_flight(blocks, &self.shared.arrow_schema)?;
                    self.shared.push_phase_a_frame(self.worker_id, fd)?;
                    if is_eof {
                        self.shared.on_phase_a_worker_done();
                    } else {
                        self.state = WorkerState::PhaseA;
                    }
                }
                WorkerState::PhaseBUnpack(ch, fd, decode_guard) => self
                    .shared
                    .process_unpack_work(ch, fd, decode_guard, &self.encoder)?,
                WorkerState::PhaseBSort(mut inputs, permit) => {
                    inputs.blocks.retain(|b| !b.is_empty());
                    if inputs.blocks.is_empty() {
                        self.shared
                            .finish_bucket(inputs.phase_a_bytes, inputs.tight_bytes);
                        return Ok(());
                    }
                    let mut sort_guard =
                        SortMemGuard::reserve(self.shared.live_sort_bytes.clone(), 0);
                    let (order, rows, bytes) = sort_blocks_by_key(
                        &inputs.blocks,
                        &self.encoder,
                        self.shared.max_bucket_bytes,
                        self.shared.max_live_bytes,
                        Some(&mut sort_guard),
                        |extra| {
                            self.shared.check_node_headroom(extra)?;
                            Ok(self.shared.total_live_bytes())
                        },
                    )?;
                    let mat_bytes = inputs
                        .blocks
                        .iter()
                        .map(block_materialized_bytes)
                        .fold(0usize, usize::saturating_add)
                        .max(bytes);
                    let base_slices = compute_balanced_output_slices(
                        rows,
                        mat_bytes,
                        self.shared.rows_per_block,
                        self.shared.min_rows_per_block,
                        self.shared.bytes_per_block,
                    );
                    let slices = bound_slices_by_actual_bytes(
                        &inputs.blocks,
                        &order,
                        base_slices,
                        self.shared.bytes_per_block,
                    );
                    if slices.is_empty() {
                        self.shared
                            .finish_bucket(inputs.phase_a_bytes, inputs.tight_bytes);
                    } else {
                        let block_vec = DataBlockVec::from_blocks(inputs.blocks)?;
                        self.state = WorkerState::PhaseBGather(ActiveSortedBucket {
                            phase_a_bytes: inputs.phase_a_bytes,
                            tight_bytes: inputs.tight_bytes,
                            blocks: block_vec,
                            order,
                            slices,
                            next_slice: 0,
                            _sort_guard: sort_guard,
                            _permit: permit,
                        });
                    }
                }
                WorkerState::PhaseBGather(mut active) => {
                    let (s, e, slice_bytes) = active.slices[active.next_slice];
                    active.next_slice += 1;
                    let gather_guard =
                        SortMemGuard::reserve(self.shared.live_sort_bytes.clone(), slice_bytes);
                    if let Err(err) = self.shared.check_node_headroom(slice_bytes).and_then(|()| {
                        check_bucket_cap(
                            0,
                            self.shared.total_live_bytes(),
                            self.shared.max_live_bytes,
                        )
                    }) {
                        drop(gather_guard);
                        self.release_active(active);
                        return Err(err);
                    }
                    let out = gather_slice(&active.blocks, &active.order[s..e]);
                    self.pending_out = Some((out, gather_guard));
                    if active.next_slice < active.slices.len() {
                        self.state = WorkerState::PhaseBGather(active);
                    } else {
                        self.release_active(active);
                    }
                }
                other => {
                    self.state = other;
                    return Err(ErrorCode::Internal(
                        "ReclusterStreamingBucketProcessor invalid state",
                    ));
                }
            }
            Ok(())
        })();
        if res.is_err() {
            self.shared.shutdown();
        }
        res
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        if !matches!(self.state, WorkerState::PhaseBWait) {
            return Err(ErrorCode::Internal(
                "ReclusterStreamingBucketProcessor invalid state",
            ));
        }
        loop {
            if !self.shared.ready_rx.is_empty()
                && let Ok(permit) = self.shared.sort_permits.clone().try_acquire_owned()
            {
                match self.shared.ready_rx.try_recv() {
                    Ok(bucket_res) => {
                        let id = bucket_res?;
                        let inputs = std::mem::take(&mut *self.shared.buckets[id].lock().unwrap());
                        self.state = WorkerState::PhaseBSort(inputs, permit);
                        return Ok(());
                    }
                    Err(async_channel::TryRecvError::Closed) => {
                        self.state = WorkerState::Finished;
                        return Ok(());
                    }
                    Err(async_channel::TryRecvError::Empty) => {
                        drop(permit);
                        self.shared.unpack_notify.notify_waiters();
                    }
                }
            }
            if let Some((ch, fd, guard)) = self.shared.poll_unpack_work() {
                self.state = WorkerState::PhaseBUnpack(ch, fd, guard);
                return Ok(());
            }
            if self.shared.ready_rx.is_closed() && self.shared.ready_rx.is_empty() {
                self.state = WorkerState::Finished;
                return Ok(());
            }
            let fut = self.shared.unpack_notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self.shared.has_unpack_work()
                || (!self.shared.ready_rx.is_empty()
                    && self.shared.sort_permits.available_permits() > 0)
                || (self.shared.ready_rx.is_closed() && self.shared.ready_rx.is_empty())
            {
                continue;
            }
            fut.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::DataField;
    use databend_common_expression::FromData;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::types::AnyType;
    use databend_common_expression::types::ArrayColumn;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_storages_fuse::operations::compute_split_keys;

    use super::*;

    fn int_str_schema() -> (DataSchemaRef, SortKeyDescription) {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::Nullable(Box::new(DataType::String))),
            DataField::new("v", DataType::Number(NumberDataType::Int64)),
        ]);
        let key_desc = SortKeyDescription::new(
            Arc::from(vec![SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }]),
            schema.clone(),
            false,
        )
        .unwrap();
        (schema, key_desc)
    }

    #[test]
    fn test_bucket_mapping_budgets_and_slices() {
        assert_eq!(bucket_to_local_channel(3, 1, 4), 0);
        assert_eq!(build_bucket_to_partition(&[0, 0], 4), Vec::<u64>::new());
        assert_eq!(build_bucket_to_partition(&[4, 4], 8), vec![
            0, 1, 2, 3, 4, 5, 6, 7
        ]);
        assert_eq!(build_bucket_to_partition(&[2, 2, 2, 2], 16), vec![
            0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7
        ]);
        assert_eq!(build_bucket_to_partition(&[2, 4], 6), vec![
            0, 0, 1, 2, 3, 4
        ]);
        assert_eq!(build_bucket_to_partition(&[0, 2], 4), vec![0, 1, 0, 1]);

        assert_eq!(compute_spill_limit(12 << 30, 0, 6 << 30, 60), 6 << 30);
        assert_eq!(
            compute_spill_limit(12 << 30, 10 << 30, 6 << 30, 60),
            (2usize << 30) * 60 / 100
        );
        assert_eq!(compute_spill_limit(0, 0, 0, 0), 4 << 30);
        assert_eq!(recommended_serializers(6 << 30, 200 << 20, 7), 6);

        assert!(compute_balanced_output_slices(0, 0, 100, 80, 1 << 20).is_empty());
        assert_eq!(
            compute_balanced_output_slices(40_500, 40_500 * 1000, 20_000, 16_000, 1 << 30),
            vec![(0, 20_250), (20_250, 40_500)]
        );
        assert_eq!(
            compute_balanced_output_slices(50_000, 50_000 * 1000, 20_000, 16_000, 1 << 30),
            vec![(0, 16_666), (16_666, 33_333), (33_333, 50_000)]
        );
        // Never split a bucket below min_rows_per_block (keeps constant-key blocks terminal).
        assert_eq!(
            compute_balanced_output_slices(200, 800, 100, 80, 1 << 30),
            vec![(0, 100), (100, 200)]
        );
        assert_eq!(
            compute_balanced_output_slices(150, 600, 100, 80, 1 << 30),
            vec![(0, 150)]
        );
        let wide =
            compute_balanced_output_slices(60_000, 60_000 * 10_240, 1_000_000, 800_000, 200 << 20);
        assert_eq!((wide.len(), wide[0].0, wide[2].1), (3, 0, 60_000));

        // Skewed payload width (tiny rows followed by huge strings) splits tail slices by actual bytes.
        let mut vals: Vec<String> = vec!["x".repeat(16); 90];
        vals.extend(vec!["y".repeat(64 << 10); 10]);
        let blk = DataBlock::new_from_columns(vec![StringType::from_data(vals)]);
        let order: Vec<BlockIndex> = (0..100).map(|i| (0u32, i as u32)).collect();
        let bounded = bound_slices_by_actual_bytes(&[blk], &order, vec![(0, 100)], 200 << 10);
        assert!(bounded.len() >= 4);
        assert!(bounded.iter().all(|&(_, _, b)| b <= 200 << 10));
        assert_eq!(bounded.first().unwrap().0, 0);
        assert_eq!(bounded.last().unwrap().1, 100);

        // Nested ARRAY(STRING) with a shared backing buffer must measure logical row bytes,
        // not re-charge the entire backing buffer for every row.
        let arr_strs: Vec<String> = (0..128).map(|i| format!("{:064}", i)).collect();
        let str_col = StringType::from_data(arr_strs);
        let offsets: Vec<u64> = (0..=128).map(|i| i as u64).collect();
        let arr_col = Column::Array(Box::new(ArrayColumn::<AnyType>::new(
            str_col,
            Buffer::from(offsets),
        )));
        assert!(column_row_bytes(&arr_col, 0) < 256);
        let arr_blk = DataBlock::new_from_columns(vec![arr_col]);
        let arr_order: Vec<BlockIndex> = (0..128).map(|i| (0u32, i as u32)).collect();
        let arr_slices =
            bound_slices_by_actual_bytes(&[arr_blk], &arr_order, vec![(0, 128)], 64 << 10);
        assert_eq!(arr_slices.len(), 1);
        assert_eq!((arr_slices[0].0, arr_slices[0].1), (0, 128));

        // Mixed scalar default (4 KiB binary) + materialized binary column: slices are bounded by
        // actual bytes and constant-aware gather keeps pure-constant slices constant.
        let const_blk = DataBlock::new(
            vec![BlockEntry::new_const_column(
                DataType::Binary,
                Scalar::Binary(vec![b'd'; 4096]),
                100,
            )],
            100,
        );
        let mat_blk = DataBlock::new_from_columns(vec![BinaryType::from_data(vec![
            vec![b'm'; 16],
            vec![b'm'; 16],
        ])]);
        let mix_order: Vec<BlockIndex> = (0..100)
            .map(|i| (0u32, i as u32))
            .chain([(1, 0), (1, 1)])
            .collect();
        let mix_blocks = vec![const_blk, mat_blk];
        let mix_slices =
            bound_slices_by_actual_bytes(&mix_blocks, &mix_order, vec![(0, 102)], 64 << 10);
        assert!(mix_slices.len() >= 7);
        assert!(mix_slices.iter().all(|&(_, _, b)| b <= 64 << 10));
        let bv = DataBlockVec::from_blocks(mix_blocks).unwrap();
        let first_out = gather_slice(&bv, &mix_order[mix_slices[0].0..mix_slices[0].1]);
        assert!(first_out.get_by_offset(0).as_const().is_some());
        let last = mix_slices.last().unwrap();
        let last_out = gather_slice(&bv, &mix_order[last.0..last.1]);
        assert_eq!(last_out.num_rows(), last.1 - last.0);

        // Uniform shared 16 KiB scalar default across all blocks must still be sliced
        // by materialized bytes so downstream Parquet serialization cannot spike memory.
        let shared_const = DataBlock::new(
            vec![
                Int64Type::from_data((0i64..100).collect::<Vec<_>>()).into(),
                BlockEntry::new_const_column(
                    DataType::Binary,
                    Scalar::Binary(vec![b's'; 16 << 10]),
                    100,
                ),
            ],
            100,
        );
        let sc_order: Vec<BlockIndex> = (0..100).map(|i| (0u32, i as u32)).collect();
        let sc_slices =
            bound_slices_by_actual_bytes(&[shared_const], &sc_order, vec![(0, 100)], 64 << 10);
        assert!(sc_slices.len() >= 25);
        assert!(sc_slices.iter().all(|&(_, _, b)| b <= 64 << 10));
    }

    #[test]
    fn test_scatter_and_route_rows_disjoint_and_skewed() {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::Number(NumberDataType::Int64)),
            DataField::new("v", DataType::Number(NumberDataType::Int64)),
        ]);
        let key_desc = SortKeyDescription::new(
            Arc::from(vec![SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }]),
            schema,
            false,
        )
        .unwrap();
        assert!(
            ReclusterRangeScatter::try_create(key_desc.clone(), Arc::from([]), &[0], 4).is_err()
        );

        let sample = DataBlock::new_from_columns(vec![
            Int64Type::from_data((0i64..100).collect::<Vec<_>>()),
            Int64Type::from_data((0i64..100).collect::<Vec<_>>()),
        ]);
        let encoder = KeyEncoder::new(key_desc.clone()).unwrap();
        let enc = encoder.encode_block(&sample).unwrap();
        let mut keys: Vec<Vec<u8>> = (0..enc.len()).map(|i| enc.row(i).to_vec()).collect();
        let splits = compute_split_keys(&mut keys, 8);

        let scatter = ReclusterRangeScatter::try_create(
            key_desc.clone(),
            Arc::from(splits.clone()),
            &[4, 4],
            8,
        )
        .unwrap();
        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![0i64, 24, 50, 99]),
            Int64Type::from_data(vec![0i64; 4]),
        ]);
        assert_eq!(scatter.scatter_indices(&block).unwrap().unwrap(), vec![
            0, 1, 4, 7
        ]);
        assert_eq!(
            scatter
                .execute(block)
                .unwrap()
                .iter()
                .map(DataBlock::num_rows)
                .sum::<usize>(),
            4
        );
        assert!(
            scatter
                .scatter_indices(&DataBlock::new(vec![], 0))
                .unwrap()
                .unwrap()
                .is_empty()
        );

        let salt = AtomicUsize::new(0);
        let mixed = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![55i64, 95, 70, 56, 98]),
            Int64Type::from_data(vec![0i64; 5]),
        ]);
        let out = route_and_scatter_rows(mixed, 0, 3, 4, &splits, &encoder, &salt).unwrap();
        assert_eq!(out.iter().map(|(_, b)| b.num_rows()).sum::<usize>(), 5);
        assert!(out.len() >= 2 && out.iter().all(|&(b, _)| b <= 3));

        let dup = vec![enc.row(50).to_vec(); 7];
        let hot = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![50i64; 32]),
            Int64Type::from_data(vec![0i64; 32]),
        ]);
        let out_hot = route_and_scatter_rows(hot, 1, 3, 4, &dup, &encoder, &salt).unwrap();
        assert_eq!(out_hot.iter().map(|(_, b)| b.num_rows()).sum::<usize>(), 32);
        assert!(out_hot.len() >= 2 && out_hot.iter().all(|&(b, _)| (1..=3).contains(&b)));
    }

    #[test]
    fn test_sort_key_ties_flight_zstd_guard_and_slice_wide() {
        let (schema, key_desc) = int_str_schema();
        let encoder = KeyEncoder::new(key_desc).unwrap();
        let blocks = vec![
            DataBlock::new_from_columns(vec![
                StringType::from_opt_data(vec![
                    Some("shared_prefix_99"),
                    None,
                    Some("shared_prefix_02"),
                ]),
                Int64Type::from_data(vec![99i64, -1, 2]),
            ]),
            DataBlock::new_from_columns(vec![
                StringType::from_opt_data(vec![Some("shared_prefix_01"), Some("aaa")]),
                Int64Type::from_data(vec![1i64, 0]),
            ]),
        ];
        let live_sort = Arc::new(AtomicUsize::new(0));
        let mut guard = SortMemGuard::reserve(live_sort.clone(), 0);
        let (order, rows, _) = sort_blocks_by_key(
            &blocks,
            &encoder,
            usize::MAX,
            usize::MAX,
            Some(&mut guard),
            |_| Ok(live_sort.load(Ordering::Relaxed)),
        )
        .unwrap();
        assert_eq!(rows, 5);
        assert_eq!(live_sort.load(Ordering::Relaxed), 5 * ORDER_BYTES_PER_ROW);
        drop(guard);
        assert_eq!(live_sort.load(Ordering::Relaxed), 0);

        // Narrow-row sort overhead (keyed + encoded + order) triggers bucket overflow before alloc.
        let narrow_err = sort_blocks_by_key(
            &blocks,
            &encoder,
            bucket_sort_footprint(0, 5) - 1,
            usize::MAX,
            None,
            |_| Ok(0),
        )
        .unwrap_err();
        assert!(
            narrow_err
                .message()
                .contains(RECLUSTER_RANGE_BUCKET_OVERFLOW)
        );

        // Aggregate concurrent sort memory cap triggers overflow before allocating keyed.
        let conc_sort = Arc::new(AtomicUsize::new(1000));
        let mut conc_guard = SortMemGuard::reserve(conc_sort.clone(), 0);
        let conc_err = sort_blocks_by_key(
            &blocks,
            &encoder,
            usize::MAX,
            1050,
            Some(&mut conc_guard),
            |_| Ok(conc_sort.load(Ordering::Relaxed)),
        )
        .unwrap_err();
        assert!(conc_err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW));
        drop(conc_guard);
        assert_eq!(conc_sort.load(Ordering::Relaxed), 1000);
        let sorted = DataBlock::take_blocks(&blocks, &order);
        let col = sorted.columns()[1].to_column();
        let vals = col.as_number().unwrap().as_int64().unwrap();
        assert_eq!(vals.as_slice(), &[0, 1, 2, 99, -1]);

        let arrow = Arc::new(ArrowSchema::from(schema.as_ref()));
        let fd = compress_blocks_to_flight(blocks.clone(), &arrow).unwrap();
        assert_eq!(
            deserialize_flight_data(fd, &schema, &arrow)
                .unwrap()
                .num_rows(),
            5
        );

        let tracker = Arc::new(TightBudgetTracker::default());
        TightReservationGuard::new(tracker.clone(), 100).commit(140);
        TightReservationGuard::new(tracker.clone(), 80).commit(30);
        {
            let _uncommitted = TightReservationGuard::new(tracker.clone(), 50);
            assert_eq!(tracker.live.load(Ordering::Relaxed), 220);
        }
        assert_eq!(tracker.live.load(Ordering::Relaxed), 170);

        let payload: Vec<String> = vec!["a".repeat(4096); 1000];
        let slices = SliceWideBlocks(1 << 20)
            .transform(DataBlock::new_from_columns(vec![StringType::from_data(
                payload,
            )]))
            .unwrap();
        assert!(slices.len() >= 3 && slices.iter().map(DataBlock::num_rows).sum::<usize>() == 1000);

        // Constant 16 KiB string key (50K rows): SliceWideBlocks bounds materialized size,
        // KeyEncoder encodes only 1 row instead of 800 MiB, and sort succeeds under a tight cap.
        let const_key_blk = DataBlock::new(
            vec![
                BlockEntry::new_const_column(
                    DataType::Nullable(Box::new(DataType::String)),
                    Scalar::String("k".repeat(16 << 10)),
                    50_000,
                ),
                BlockEntry::new_const_column(
                    DataType::Number(NumberDataType::Int64),
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::Int64(1),
                    ),
                    50_000,
                ),
            ],
            50_000,
        );
        let const_slices = SliceWideBlocks(1 << 20)
            .transform(const_key_blk.clone())
            .unwrap();
        assert!(
            const_slices.len() >= 500
                && const_slices.iter().map(DataBlock::num_rows).sum::<usize>() == 50_000
        );
        let const_enc = encoder.encode_block(&const_key_blk).unwrap();
        assert!(const_enc.memory_size() < 64 << 10 && const_enc.len() == 50_000);
        let salt = AtomicUsize::new(0);
        let routed = encode_bucket_ids(&const_key_blk, &[vec![b'a']], &encoder, &salt).unwrap();
        assert_eq!(routed.len(), 50_000);
        let (_, const_rows, _) =
            sort_blocks_by_key(&[const_key_blk], &encoder, 4 << 20, 4 << 20, None, |_| {
                Ok(0)
            })
            .unwrap();
        assert_eq!(const_rows, 50_000);

        // Composite key (16 KiB const string + non-const Int64): chunked encode routes cleanly
        // and sort_blocks_by_key rejects with overflow before encoding when cap is tight.
        let comp_desc = SortKeyDescription::new(
            Arc::from(vec![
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
            ]),
            schema,
            false,
        )
        .unwrap();
        let comp_enc = KeyEncoder::new(comp_desc).unwrap();
        let comp_blk = DataBlock::new(
            vec![
                BlockEntry::new_const_column(
                    DataType::Nullable(Box::new(DataType::String)),
                    Scalar::String("k".repeat(16 << 10)),
                    1500,
                ),
                Int64Type::from_data((0i64..1500).collect::<Vec<_>>()).into(),
            ],
            1500,
        );
        assert!(comp_enc.estimated_encoded_bytes(&comp_blk) > ENCODE_CHUNK_BYTES);
        let comp_routed = encode_bucket_ids(&comp_blk, &[vec![b'a']], &comp_enc, &salt).unwrap();
        assert_eq!(comp_routed.len(), 1500);
        let comp_err =
            sort_blocks_by_key(&[comp_blk], &comp_enc, 1 << 20, 1 << 20, None, |_| Ok(0))
                .unwrap_err();
        assert!(comp_err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW));

        assert!(check_bucket_cap(0, 100, 100).is_ok());
        let err = check_bucket_cap(3, 101, 100).unwrap_err();
        assert!(err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW));
    }

    #[tokio::test]
    async fn test_tight_notify_enabled_before_budget_check_never_loses_wakeup() {
        let tracker = Arc::new(TightBudgetTracker::default());
        let guard = TightReservationGuard::new(tracker.clone(), 100);
        let fut = tracker.notify.notified();
        tokio::pin!(fut);
        fut.as_mut().enable();
        drop(guard);
        assert_eq!(tracker.live.load(Ordering::Relaxed), 0);
        tokio::time::timeout(std::time::Duration::from_millis(200), fut)
            .await
            .expect("enabled notification must observe drop before await");
    }

    #[tokio::test]
    async fn test_unpack_guard_reserves_decoded_flight_bytes_and_notifies() {
        let (schema, _) = int_str_schema();
        let arrow = Arc::new(ArrowSchema::from(schema.as_ref()));
        let blk = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["payload_repeated_value_0123456789"; 4096]),
            Int64Type::from_data((0i64..4096).collect::<Vec<_>>()),
        ]);
        let fd = compress_blocks_to_flight(vec![blk], &arrow).unwrap();
        let comp_sz = flight_data_size(&fd);
        let est = flight_data_decoded_est(&fd);
        assert!(
            est > comp_sz * 2,
            "compressed fast-zstd frame must expose full uncompressed IPC length before decode: comp={comp_sz} est={est}"
        );

        let live_sort = Arc::new(AtomicUsize::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let pending = Arc::new(AtomicUsize::new(0));
        let notify = Arc::new(Notify::new());
        let mut g = UnpackGuard::acquire(
            live_sort.clone(),
            in_flight.clone(),
            pending.clone(),
            notify.clone(),
            est,
        );
        assert_eq!(live_sort.load(Ordering::Relaxed), est);
        assert_eq!(pending.load(Ordering::Relaxed), est);
        assert_eq!(in_flight.load(Ordering::Acquire), 1);

        g.mark_decoded();
        assert_eq!(pending.load(Ordering::Relaxed), 0);
        assert_eq!(live_sort.load(Ordering::Relaxed), est);

        g.release_mem(est / 2);
        assert_eq!(live_sort.load(Ordering::Relaxed), est - est / 2);

        let fut = notify.notified();
        tokio::pin!(fut);
        fut.as_mut().enable();
        drop(g);
        assert_eq!(live_sort.load(Ordering::Relaxed), 0);
        assert_eq!(in_flight.load(Ordering::Acquire), 0);
        tokio::time::timeout(std::time::Duration::from_millis(200), fut)
            .await
            .expect("dropping UnpackGuard must wake unpack waiters");
    }

    #[test]
    fn test_eval_tight_block_chunks_rejects_expanding_expression_on_probe() {
        let narrow = DataBlock::new_from_columns(vec![
            Int64Type::from_data((0i64..500_000).collect::<Vec<_>>()),
            Int64Type::from_data((0i64..500_000).collect::<Vec<_>>()),
        ]);
        let wide_val = "x".repeat(16 << 10);
        let mut eval_calls = 0usize;
        let err = eval_tight_block_chunks(
            narrow,
            0,
            4 << 30,
            4 << 30,
            |chunk| {
                eval_calls += 1;
                let n = chunk.num_rows();
                Ok(DataBlock::new_from_columns(vec![
                    Int64Type::from_data((0i64..n as i64).collect::<Vec<_>>()),
                    StringType::from_data(vec![wide_val.as_str(); n]),
                ]))
            },
            Ok,
            |_| Ok(()),
        )
        .unwrap_err();
        assert!(err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW));
        assert_eq!(eval_calls, 1, "must abort right after 256-row probe");

        let small = DataBlock::new_from_columns(vec![Int64Type::from_data(
            (0i64..20_000).collect::<Vec<_>>(),
        )]);
        let mut total_out = 0usize;
        eval_tight_block_chunks(small, 0, 64 << 20, 64 << 20, Ok, Ok, |c| {
            total_out += c.num_rows();
            Ok(())
        })
        .unwrap();
        assert_eq!(total_out, 20_000);
    }
}
