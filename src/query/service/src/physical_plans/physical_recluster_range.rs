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
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use arrow_flight::FlightData;
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::Schema as ArrowSchema;
use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::GlobalIORuntime;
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
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::ChunkIndex;
use databend_common_expression::DataBlock;
use databend_common_expression::DataBlockVec;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableDataType;
use databend_common_expression::local_block_meta_serde;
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
use databend_common_pipeline::sinks::EmptySink;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::columns::TransformAddStreamColumns;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_sql::StreamContext;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storages_fuse::BlockReadResult;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::BlockReader;
use databend_common_storages_fuse::operations::NodeTightBlocks;
use databend_common_storages_fuse::operations::ReclusterIndexMergeInputs;
use databend_common_storages_fuse::operations::ReclusterIndexMergeState;
use databend_common_storages_fuse::operations::TransformReclusterIndexMerge;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::TransformTtlFilter;
use databend_common_storages_fuse::operations::align_index_output_slices;
use databend_common_storages_fuse::operations::route_key_to_bucket;
use databend_common_storages_fuse::secondary_index::IndexRowFilter;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockDirectoryMeta;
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
use crate::pipelines::processors::recluster_lineage::build_recluster_lineage_pipeline;
use crate::pipelines::processors::recluster_lineage::lineage_key_fields;
use crate::servers::flight::v1::exchange::DataExchange;
use crate::servers::flight::v1::exchange::ExchangeInjector;
use crate::servers::flight::v1::exchange::ExchangeSorting;
use crate::servers::flight::v1::network::inbound::RawFlightDataMeta;
use crate::servers::flight::v1::network::wire_format::BodyCompression;
use crate::servers::flight::v1::network::wire_format::FLIGHT_FAST_ZSTD_LEVEL;
use crate::servers::flight::v1::network::wire_format::deserialize_flight_data;
use crate::servers::flight::v1::network::wire_format::encode_block_for_thread;
use crate::servers::flight::v1::network::wire_format::flight_data_size;
use crate::servers::flight::v1::network::wire_format::strip_tid;
use crate::servers::flight::v1::scatter::FlightScatter;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextSettings;

const LOCAL_COMPRESS_CHUNK_BYTES: usize = 8 << 20;
const LOCAL_WORKER_MAX_BUF_BYTES: usize = 32 << 20;
const SORT_AUX_BYTES_PER_ROW: usize = 32;
pub const RECLUSTER_RANGE_BUCKET_OVERFLOW: &str = "RECLUSTER_RANGE_BUCKET_OVERFLOW";

fn bucket_to_local_channel(local_b: usize, bpn: usize, channels: usize) -> usize {
    if channels <= 1 || bpn <= 1 {
        0
    } else {
        ((local_b * channels) / bpn).min(channels - 1)
    }
}

fn build_bucket_to_partition(node_channels: &[usize], num_buckets: usize) -> Vec<u64> {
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

fn encode_bucket_ids(
    block: &DataBlock,
    split_keys: &[Vec<u8>],
    converter: &VariableRowConverter,
    salt: &AtomicUsize,
) -> Result<Vec<usize>> {
    let n = block.num_rows();
    if n == 0 {
        return Ok(Vec::new());
    }
    let base = salt.fetch_add(n, Ordering::Relaxed);
    let enc = converter.convert(block)?;
    Ok((0..n)
        .map(|r| route_key_to_bucket(split_keys, enc.row(r), base.wrapping_add(r)))
        .collect())
}

/// Phase A reports deletions independently of the surviving rows, even if none survive.
#[derive(Debug)]
struct RangeDeletedRows(u64);

local_block_meta_serde!(RangeDeletedRows);

#[typetag::serde(name = "recluster_range_deleted_rows")]
impl BlockMetaInfo for RangeDeletedRows {}

struct ReclusterRangeScatter {
    converter: VariableRowConverter,
    split_keys: Arc<[Vec<u8>]>,
    bucket_to_partition: Vec<u64>,
    num_partitions: usize,
    local_partition: usize,
    salt: AtomicUsize,
}

impl ReclusterRangeScatter {
    fn try_create(
        key_desc: SortKeyDescription,
        split_keys: Arc<[Vec<u8>]>,
        node_channels: &[usize],
        num_buckets: usize,
        local_node: usize,
    ) -> Result<Self> {
        if node_channels.get(local_node).is_none_or(|&n| n == 0) {
            return Err(ErrorCode::Internal(
                "ReclusterRangeScatter needs a local channel",
            ));
        }
        let eff = (split_keys.len() + 1).max(1).min(num_buckets.max(1));
        Ok(Self {
            converter: VariableRowConverter::new(key_desc)?,
            split_keys,
            bucket_to_partition: build_bucket_to_partition(node_channels, eff),
            num_partitions: node_channels.iter().sum(),
            local_partition: node_channels[..local_node].iter().sum(),
            salt: AtomicUsize::new(0),
        })
    }
}

impl FlightScatter for ReclusterRangeScatter {
    fn name(&self) -> &'static str {
        "ReclusterRangeScatter"
    }
    fn execute(&self, block: DataBlock) -> Result<Vec<DataBlock>> {
        let idx: Vec<usize> = self
            .scatter_indices(&block)?
            .unwrap_or_default()
            .into_iter()
            .map(|i| i as usize)
            .collect();
        if let Some(runs) = contiguous_bucket_runs(&idx, 0, self.num_partitions.saturating_sub(1)) {
            let mut out = vec![block.slice(0..0); self.num_partitions];
            for (p, s, e) in runs {
                out[p] = block.slice(s..e);
            }
            return Ok(out);
        }
        let u32_idx: Vec<u32> = idx.into_iter().map(|i| i as u32).collect();
        block.scatter(&u32_idx, self.num_partitions)
    }
    fn route_meta_block(&self, block: DataBlock) -> Result<Option<Vec<DataBlock>>> {
        if block
            .get_meta()
            .and_then(RangeDeletedRows::downcast_ref_from)
            .is_none()
        {
            return Ok(None);
        }
        // Only one local sink counts this source's deletions. Never broadcast the count.
        let mut parts = vec![DataBlock::empty(); self.num_partitions];
        parts[self.local_partition] = block;
        Ok(Some(parts))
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
            encode_bucket_ids(block, &self.split_keys, &self.converter, &self.salt)?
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
        ctx: &Arc<QueryContext>,
        ex: &DataExchange,
    ) -> Result<Arc<Box<dyn FlightScatter>>> {
        let DataExchange::GlobalShuffleExchange(ex) = ex else {
            return Err(ErrorCode::Internal(format!(
                "ReclusterRange cannot shuffle {ex:?}"
            )));
        };
        let local_id = &ctx.get_cluster().local_id;
        let local_node = ex
            .destination_channels
            .iter()
            .position(|(id, _)| id == local_id)
            .ok_or_else(|| ErrorCode::Internal(format!("node {local_id} missing")))?;
        let counts: Vec<_> = ex
            .destination_channels
            .iter()
            .map(|(_, c)| c.len())
            .collect();
        Ok(Arc::new(Box::new(ReclusterRangeScatter::try_create(
            self.key_desc.clone(),
            self.split_keys.clone(),
            &counts,
            self.num_buckets,
            local_node,
        )?)))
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

struct SliceWideBlocks {
    max_bytes: usize,
    deleted_rows: Option<Arc<AtomicU64>>,
}

impl AccumulatingTransform for SliceWideBlocks {
    const NAME: &'static str = "SliceWideBlocks";
    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        let (n, mem) = (block.num_rows(), block.memory_size());
        if n <= 1 || mem <= self.max_bytes {
            return Ok(vec![block]);
        }
        let step = n.div_ceil(mem.div_ceil(self.max_bytes).max(2)).max(1);
        Ok((0..n)
            .step_by(step)
            .map(|s| block.slice(s..(s + step).min(n)))
            .collect())
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if output && let Some(rows) = &self.deleted_rows {
            // Other streams may still be filtering; the last one drains the remainder.
            let n = rows.swap(0, Ordering::Relaxed);
            if n != 0 {
                return Ok(vec![DataBlock::empty_with_meta(
                    RangeDeletedRows(n).boxed(),
                )]);
            }
        }
        Ok(vec![])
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
    pub ttl: Option<RemoteExpr<String>>,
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
                schema.clone(),
                self.table_info.ident.seq,
                false,
                false,
            )?;
            builder
                .main_pipeline
                .add_transformer(|| TransformAddStreamColumns::new(sctx.clone()));
        }
        // Preserve original row numbers for change tracking before removing expired rows.
        let mut deleted_rows = None;
        if let Some(ttl) = &self.ttl {
            let filter = TransformTtlFilter::try_create(stats_gen.func_ctx.clone(), ttl, &schema)?;
            deleted_rows = Some(filter.deleted_rows());
            builder.main_pipeline.add_transformer(|| filter.clone());
        }
        if !stats_gen.eval_operators.is_empty() {
            let (ops, fctx) = (stats_gen.eval_operators.clone(), stats_gen.func_ctx.clone());
            builder.main_pipeline.add_transformer(move || {
                CompoundBlockOperator::new(ops.clone(), fctx.clone(), num_cols)
            });
        }
        builder
            .main_pipeline
            .add_accumulating_transformer(|| SliceWideBlocks {
                max_bytes: 48 << 20,
                deleted_rows: deleted_rows.clone(),
            });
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
    #[serde(default)]
    pub use_lineage_gather: bool,
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    #[serde(default)]
    pub is_local: bool,
    /// The directory of the planned snapshot of the hidden table of a SECONDARY index: only
    /// the rows of the blocks it covers are rewritten (see `IndexRowFilter`).
    #[serde(default)]
    pub block_directory: Option<BlockDirectoryMeta>,
    pub ttl: Option<RemoteExpr<String>>,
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
        let bytes_per_block = bpb.max(thresholds.min_bytes_per_block);
        let settings = builder.ctx.get_settings();
        let max_threads = (settings.get_max_threads()? as usize).max(1);

        let node_idx = if self.is_local {
            0
        } else if !self.node_ids.is_empty() {
            let local_id = builder.ctx.get_cluster().local_id();
            self.node_ids
                .iter()
                .position(|id| id == &local_id)
                .ok_or_else(|| ErrorCode::Internal(format!("node {local_id} missing")))?
        } else {
            let local_id = builder.ctx.get_cluster().local_id();
            builder
                .ctx
                .get_cluster()
                .get_nodes()
                .iter()
                .position(|n| n.id == local_id)
                .unwrap_or(0)
        };

        let mut index_merge: Option<Arc<ReclusterIndexMergeState>> = None;
        let mut row_filter: Option<Arc<IndexRowFilter>> = None;
        // Lineage gather never filters rows: the planner does not pick it for index tables.
        let deleted_rows = if self.use_lineage_gather
            && self.block_directory.is_none()
            && stats_gen.vector_operator().is_none()
            && let Some(key_fields) = lineage_key_fields(&stats_gen, table.schema().fields().len())
            && let Some(local_tight) = self.tight_blocks_by_node.get(node_idx)
            && !super::physical_recluster::has_unmaterialized_stored_column(
                table.schema().as_ref(),
                &local_tight.parts,
            ) {
            if !self.is_local {
                self.input.build_pipeline(builder)?;
                builder
                    .main_pipeline
                    .add_sink(|inp| Ok(ProcessorPtr::create(EmptySink::create(inp))))?;
            }
            let local_bytes: u64 = local_tight.spans.iter().map(|(_, _, sz)| *sz).sum();
            let local_rows: u64 = local_tight
                .parts
                .partitions
                .iter()
                .filter_map(|p| FuseBlockPartInfo::from_part(p).ok())
                .map(|b| b.nums_rows as u64)
                .sum();
            metrics_inc_recluster_block_nums_to_read(local_tight.parts.len() as u64);
            metrics_inc_recluster_block_bytes_to_read(local_bytes);
            metrics_inc_recluster_row_nums_to_read(local_rows);
            let max_io = max_threads.max(settings.get_max_storage_io_requests()? as usize);
            let ttl = self
                .ttl
                .as_ref()
                .map(|ttl| {
                    TransformTtlFilter::try_create(stats_gen.func_ctx.clone(), ttl, &table.schema())
                })
                .transpose()?;
            let deleted_rows = ttl.as_ref().map(TransformTtlFilter::deleted_rows);
            let max_mem = GLOBAL_MEM_STAT.get_limit().max(0) as usize;
            let used_mem = GLOBAL_MEM_STAT.get_memory_usage();
            let query_mem = settings.get_max_memory_usage()? as usize;
            let lineage_budget = compute_spill_limit(max_mem, used_mem, query_mem, 50);
            if settings.get_enable_recluster_inverted_index_merge()?
                && !table
                    .schema()
                    .fields()
                    .iter()
                    .any(|f| matches!(f.data_type(), TableDataType::AggregateState { .. }))
                && let Some(inputs) = ReclusterIndexMergeInputs::try_create_from_parts(
                    table,
                    &local_tight.parts,
                    &local_tight.inverted_index_sources,
                    None,
                    settings.get_vector_index_build_threshold()? as usize,
                )?
            {
                let max_live_writer_bytes = (lineage_budget / 2).max(256 << 20);
                index_merge = Some(ReclusterIndexMergeState::create(
                    builder.ctx.clone(),
                    table,
                    inputs,
                    max_threads,
                    max_live_writer_bytes,
                    self.table_meta_timestamps,
                ));
            }
            let rebuilds_inverted = index_merge.is_none()
                && table.get_table_info().meta.indexes.values().any(|idx| {
                    matches!(
                        idx.index_type,
                        databend_common_meta_app::schema::TableIndexType::Inverted
                    ) && idx.sync_creation
                });
            let num_serializers = recommended_lineage_serializers(
                lineage_budget,
                bytes_per_block,
                max_threads,
                self.virtual_column_layout.is_some(),
                rebuilds_inverted,
            );
            build_recluster_lineage_pipeline(
                builder.ctx.clone(),
                &mut builder.main_pipeline,
                table,
                &local_tight.parts,
                self.total_bytes,
                self.total_compressed,
                &stats_gen,
                key_fields,
                out_t,
                settings.get_enable_fixed_rows_sort()?,
                max_threads,
                max_io,
                num_serializers,
                index_merge.clone(),
                ttl,
            )?;
            deleted_rows
        } else {
            self.input.build_pipeline(builder)?;
            if self.is_local && builder.main_pipeline.output_len() != max_threads {
                let src_len = builder.main_pipeline.output_len();
                builder
                    .main_pipeline
                    .add_pipe(Pipe::create(src_len, max_threads, vec![
                        create_resize_item(src_len, max_threads),
                    ]));
            }
            let num_workers = builder.main_pipeline.output_len().max(1);
            let shared = NodeReclusterState::try_new(
                builder.ctx.clone(),
                table,
                stats_gen.clone(),
                sort_schema,
                key_desc,
                self,
                node_idx,
                self.buckets_per_node.max(1),
                out_t.max_rows_per_block,
                out_t.min_rows_per_block,
                bytes_per_block,
                num_workers,
            )?;
            let items: Vec<_> = (0..num_workers)
                .map(|w| ReclusterStreamingBucketProcessor::create_item(w, shared.clone()))
                .collect::<Result<_>>()?;
            builder
                .main_pipeline
                .add_pipe(Pipe::create(num_workers, num_workers, items));

            row_filter = shared.row_filter.clone();
            let num_ser =
                recommended_serializers(shared.spill_limit, shared.bytes_per_block, num_workers);
            builder
                .main_pipeline
                .add_pipe(Pipe::create(num_workers, num_ser, vec![
                    create_resize_item(num_workers, num_ser),
                ]));
            shared
                .ttl_filter
                .as_ref()
                .map(TransformTtlFilter::deleted_rows)
        };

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
            .with_upstream_deleted_rows(deleted_rows.clone())
            .into_processor()
        })?;
        if let Some(index_merge) = index_merge {
            builder.main_pipeline.try_resize(1)?;
            builder.main_pipeline.add_accumulating_transformer(move || {
                TransformReclusterIndexMerge::new(index_merge.clone())
            });
        }
        // Every node reports its dropped rows, even if it serialized no block.
        if let Some(row_filter) = row_filter {
            row_filter.add_report(&mut builder.main_pipeline)?;
        }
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

/// Bounds concurrent `TransformSerializeBlock` instances on the lineage gather path so wide
/// blocks with hundreds of extracted virtual columns (each peaking ~2x block size during
/// `virtual_columns_finish` + Parquet encode) do not OOM shared background nodes.
fn recommended_lineage_serializers(
    budget: usize,
    bytes_per_block: usize,
    max_threads: usize,
    has_virtual_columns: bool,
    rebuilds_inverted_index: bool,
) -> usize {
    let blk = bytes_per_block.max(32 << 20);
    let mut per_ser = blk.saturating_add(blk / 4);
    if has_virtual_columns {
        per_ser = per_ser.saturating_add(blk);
    }
    if rebuilds_inverted_index {
        per_ser = per_ser.saturating_add(blk / 2);
    }
    (budget / per_ser.max(64 << 20))
        .max(4)
        .min(max_threads.max(1))
        .max(1)
}

struct TightGuard {
    live: Arc<AtomicUsize>,
    notify: Arc<Notify>,
    reserved: usize,
}

impl TightGuard {
    fn new(live: Arc<AtomicUsize>, notify: Arc<Notify>, bytes: usize) -> Self {
        live.fetch_add(bytes, Ordering::Relaxed);
        Self {
            live,
            notify,
            reserved: bytes,
        }
    }
    fn commit(mut self, actual: usize) {
        if actual > self.reserved {
            self.live
                .fetch_add(actual - self.reserved, Ordering::Relaxed);
        } else if actual < self.reserved {
            self.live
                .fetch_sub(self.reserved - actual, Ordering::Relaxed);
            self.notify.notify_waiters();
        }
        self.reserved = 0;
    }
}

impl Drop for TightGuard {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.live.fetch_sub(self.reserved, Ordering::Relaxed);
            self.notify.notify_waiters();
        }
    }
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

struct TightDecodeWork {
    pctx: Arc<TightPrefetchCtx>,
    part_ptr: PartInfoPtr,
    data: BlockReadResult,
    lo: usize,
    hi: usize,
    reservation: TightGuard,
}

struct NodeReclusterState {
    cluster_stats_gen: ClusterStatsGenerator,
    /// Filters tight blocks and counts both their deletions and those reported by Phase A.
    ttl_filter: Option<TransformTtlFilter>,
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
    is_local: bool,
    live_workers: AtomicUsize,
    phase_a_done: AtomicUsize,
    channel_ranges: Vec<(usize, usize)>,
    channels: Vec<Mutex<Vec<FlightData>>>,
    buckets: Vec<Mutex<BucketInputs>>,
    total_phase_a_comp: AtomicUsize,
    unpack_state: Mutex<UnpackState>,
    live_unpacked_bytes: AtomicUsize,
    tight_live_bytes: Arc<AtomicUsize>,
    tight_notify: Arc<Notify>,
    unpack_notify: Notify,
    tight_decode_queue: Mutex<VecDeque<TightDecodeWork>>,
    tight_decode_queued: AtomicUsize,
    tight_decode_permits: Arc<Semaphore>,
    bucket_blockers: Vec<AtomicUsize>,
    tight_blockers: Vec<AtomicUsize>,
    buckets_dispatched: AtomicUsize,
    ready_tx: async_channel::Sender<Result<usize>>,
    ready_rx: async_channel::Receiver<Result<usize>>,
    unpack_permits: Arc<Semaphore>,
    sort_permits: Arc<Semaphore>,
    salt: AtomicUsize,
    prefetch_ctx: Mutex<Option<TightPrefetchCtx>>,
    prefetch_handle: Mutex<Option<JoinHandle<()>>>,
    /// Drops the stale rows of a ready bucket, from Phase A and tight blocks alike, before
    /// it is sorted and cut into output blocks.
    row_filter: Option<Arc<IndexRowFilter>>,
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
        let ttl_filter = sink
            .ttl
            .as_ref()
            .map(|ttl| {
                TransformTtlFilter::try_create(cluster_stats_gen.func_ctx.clone(), ttl, &schema)
            })
            .transpose()?;
        let proj = Projection::Columns((0..schema.fields().len()).collect());
        let block_reader = BlockReader::create(
            ctx.clone(),
            table.file_owner(),
            table.get_operator(),
            schema,
            proj,
            CachePolicy::READ_ONLY,
        )?;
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
        let tctx: Arc<dyn TableContext> = ctx.clone();
        let read_settings = ReadSettings::from_ctx(&tctx)?;
        let prefetch_ctx = (!tight_blocks.parts.is_empty()).then(|| TightPrefetchCtx {
            abort_checker: ctx.clone().get_abort_checker(),
            scan_progress: ctx.get_scan_progress(),
            block_reader,
            read_settings,
            storage_format: table.get_storage_format(),
            tight_blocks,
        });
        let conc = (num_workers / 2).clamp(2, 8);
        let row_filter = IndexRowFilter::try_create(table, sink.block_directory.as_ref())?;
        Ok(Arc::new(Self {
            cluster_stats_gen,
            ttl_filter,
            arrow_schema: Arc::new(ArrowSchema::from(sort_schema.as_ref())),
            sort_schema,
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
            is_local: sink.is_local,
            live_workers: AtomicUsize::new(num_workers),
            phase_a_done: AtomicUsize::new(0),
            channel_ranges,
            channels: (0..num_workers).map(|_| Mutex::default()).collect(),
            buckets: (0..buckets_per_node).map(|_| Mutex::default()).collect(),
            total_phase_a_comp: AtomicUsize::new(0),
            unpack_state: Mutex::default(),
            live_unpacked_bytes: AtomicUsize::new(0),
            tight_live_bytes: Arc::new(AtomicUsize::new(0)),
            tight_notify: Arc::new(Notify::new()),
            unpack_notify: Notify::new(),
            tight_decode_queue: Mutex::new(VecDeque::new()),
            tight_decode_queued: AtomicUsize::new(0),
            tight_decode_permits: Arc::new(Semaphore::new(conc)),
            bucket_blockers,
            tight_blockers,
            buckets_dispatched: AtomicUsize::new(0),
            ready_tx,
            ready_rx,
            unpack_permits: Arc::new(Semaphore::new(conc)),
            sort_permits: Arc::new(Semaphore::new(
                (spill_limit / (bytes_per_block.max(32 << 20).saturating_mul(4))).clamp(2, conc),
            )),
            salt: AtomicUsize::new(0),
            prefetch_ctx: Mutex::new(prefetch_ctx),
            prefetch_handle: Mutex::new(None),
            row_filter,
        }))
    }

    fn shutdown(&self) {
        self.ready_tx.close();
        self.tight_notify.notify_waiters();
        self.unpack_notify.notify_waiters();
        *self.prefetch_ctx.lock().unwrap() = None;
        if let Some(h) = self.prefetch_handle.lock().unwrap().take() {
            h.abort();
        }
        self.tight_decode_queue.lock().unwrap().clear();
        self.tight_decode_queued.store(0, Ordering::Release);
        for ch in &self.channels {
            ch.lock().unwrap().clear();
        }
        self.total_phase_a_comp.store(0, Ordering::Relaxed);
        for b in &self.buckets {
            *b.lock().unwrap() = BucketInputs::default();
        }
    }

    fn total_live_bytes(&self) -> usize {
        self.total_phase_a_comp
            .load(Ordering::Relaxed)
            .saturating_add(self.live_unpacked_bytes.load(Ordering::Relaxed))
            .saturating_add(self.tight_live_bytes.load(Ordering::Relaxed))
    }

    fn check_node_headroom(&self, extra: usize) -> Result<()> {
        if self.max_memory_usage > 0 {
            let used = GLOBAL_MEM_STAT.get_memory_usage();
            let cap = self.max_memory_usage.saturating_mul(85) / 100;
            if used.saturating_add(extra) > cap {
                return Err(ErrorCode::Internal(format!(
                    "{RECLUSTER_RANGE_BUCKET_OVERFLOW}: global memory {used} + {extra} > {cap}"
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
            self.tight_notify.notify_waiters();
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
            *self.prefetch_handle.lock().unwrap() = Some(
                GlobalIORuntime::instance()
                    .spawn(async move { shared.run_tight_prefetcher(pctx, init_comp).await }),
            );
        }
    }

    fn can_start_next_channel(&self) -> bool {
        let unpacked = self.live_unpacked_bytes.load(Ordering::Relaxed);
        unpacked == 0
            || (unpacked < self.unpack_trigger
                && self.total_live_bytes() < self.max_live_bytes.saturating_mul(65) / 100)
    }

    fn has_unpack_work(&self) -> bool {
        if self.phase_a_done.load(Ordering::Acquire) < self.num_workers {
            return false;
        }
        let st = self.unpack_state.lock().unwrap();
        match &st.active {
            Some((_, items, _)) => !items.is_empty(),
            None => st.next_ch < self.num_workers && self.can_start_next_channel(),
        }
    }

    fn poll_unpack_work(&self) -> Option<(usize, FlightData)> {
        if self.phase_a_done.load(Ordering::Acquire) < self.num_workers {
            return None;
        }
        let mut empty_ranges = Vec::new();
        let work = {
            let mut st = self.unpack_state.lock().unwrap();
            let mut out = None;
            loop {
                if let Some((ch, items, _)) = &mut st.active {
                    out = items.pop().map(|fd| (*ch, fd));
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
                    self.total_phase_a_comp
                        .fetch_sub(dropped, Ordering::Relaxed);
                    continue;
                }
                let Some(first) = frames.pop() else {
                    empty_ranges.push((lo, hi));
                    continue;
                };
                let rem = frames.len() + 1;
                st.active = Some((ch, frames, rem));
                out = Some((ch, first));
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

    fn process_unpack_work(
        &self,
        ch: usize,
        fd: FlightData,
        converter: &VariableRowConverter,
    ) -> Result<()> {
        let (lo, hi) = self.channel_ranges[ch];
        let fd_sz = flight_data_size(&fd);
        let block = deserialize_flight_data(fd, &self.sort_schema, &self.arrow_schema);
        self.total_phase_a_comp.fetch_sub(fd_sz, Ordering::Relaxed);
        let block = block?;
        if !block.is_empty() {
            for (local_b, sub) in route_and_scatter_rows(
                block,
                lo,
                hi.saturating_sub(1).max(lo),
                self.node_bucket_start,
                &self.split_keys,
                converter,
                &self.salt,
            )? {
                let (sz, nr) = (sub.memory_size(), sub.num_rows());
                self.check_node_headroom(sz)?;
                self.live_unpacked_bytes.fetch_add(sz, Ordering::Relaxed);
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
        if finished {
            for b in lo..hi {
                self.release_bucket_blocker(b);
            }
            self.tight_notify.notify_waiters();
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
        let avg = pctx.tight_blocks.spans.iter().map(|s| s.2).sum::<u64>() / total.max(1) as u64;
        let io_conc = self
            .num_workers
            .clamp(4, if avg >= 64 << 20 { 12 } else { 16 });
        let tight_base = (self.spill_limit * 18 / 100).min(8 << 30);
        let tight_budget = if init_comp <= (512 << 20) {
            (self.spill_limit * 35 / 100).min(12 << 30).max(tight_base)
        } else {
            tight_base
        };
        let mut in_flight = AbortTasks(FuturesUnordered::new());
        let mut next = 0usize;

        while next < total || !in_flight.0.is_empty() {
            let fut = self.tight_notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self.ready_tx.is_closed() || self.live_workers.load(Ordering::Acquire) == 0 {
                return;
            }
            if let Err(err) = pctx.abort_checker.try_check_aborting() {
                return self.fail_prefetch(err);
            }
            while next < total
                && in_flight.0.len() + self.tight_decode_queued.load(Ordering::Acquire) < io_conc
            {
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
                    && in_flight.0.is_empty()
                    && self.tight_decode_queued.load(Ordering::Acquire) == 0;
                if (self
                    .tight_live_bytes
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
                let res = TightGuard::new(
                    self.tight_live_bytes.clone(),
                    self.tight_notify.clone(),
                    est,
                );
                let (shared, pc) = (self.clone(), pctx.clone());
                in_flight
                    .0
                    .push(GlobalIORuntime::instance().spawn(async move {
                        shared.read_tight_block(pc, part_ptr, lo, hi, res).await
                    }));
            }
            if in_flight.0.is_empty() && next >= total {
                break;
            }
            tokio::select! {
                Some(joined) = in_flight.0.next(), if !in_flight.0.is_empty() => match joined {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => return self.fail_prefetch(err),
                    Err(e) => return self.fail_prefetch(ErrorCode::Internal(format!("tight prefetch: {e}"))),
                },
                _ = &mut fut, if next < total => {}
            }
        }
    }

    async fn read_tight_block(
        self: Arc<Self>,
        pctx: Arc<TightPrefetchCtx>,
        part_ptr: PartInfoPtr,
        lo: usize,
        hi: usize,
        reservation: TightGuard,
    ) -> Result<()> {
        let part = FuseBlockPartInfo::from_part(&part_ptr)?;
        let data = pctx
            .block_reader
            .read_files_by_merge_io(&pctx.read_settings, &part.data_files(), &None)
            .await?;
        if self.ready_tx.is_closed() || self.live_workers.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        self.push_tight_decode_work(TightDecodeWork {
            pctx,
            part_ptr,
            data,
            lo,
            hi,
            reservation,
        });
        Ok(())
    }

    fn push_tight_decode_work(&self, work: TightDecodeWork) {
        self.tight_decode_queue.lock().unwrap().push_back(work);
        self.tight_decode_queued.fetch_add(1, Ordering::Release);
        self.unpack_notify.notify_waiters();
    }

    fn has_tight_decode_work(&self) -> bool {
        self.tight_decode_queued.load(Ordering::Acquire) > 0
    }

    fn poll_tight_decode_work(&self) -> Option<TightDecodeWork> {
        let work = self.tight_decode_queue.lock().unwrap().pop_front()?;
        self.tight_decode_queued.fetch_sub(1, Ordering::AcqRel);
        self.tight_notify.notify_waiters();
        Some(work)
    }

    fn process_tight_decode_work(
        &self,
        work: TightDecodeWork,
        converter: &VariableRowConverter,
    ) -> Result<()> {
        let TightDecodeWork {
            pctx,
            part_ptr,
            data,
            lo,
            hi,
            reservation,
        } = work;
        let part = FuseBlockPartInfo::from_part(&part_ptr)?;
        let mut block = pctx.block_reader.deserialize_files(
            part.nums_rows,
            &part.data_files(),
            data.columns_chunks()?,
            &pctx.storage_format,
        )?;
        if !block.is_empty() {
            pctx.scan_progress.incr(&ProgressValues {
                rows: block.num_rows(),
                bytes: block.memory_size(),
            });
        }
        if let Some(ttl) = &self.ttl_filter {
            block = ttl.filter(block)?;
        }
        if block.is_empty() {
            reservation.commit(0);
        } else {
            for op in &self.cluster_stats_gen.eval_operators {
                block = op
                    .execute(&self.cluster_stats_gen.func_ctx, block)
                    .map_err(|e| {
                        if e.code() == ErrorCode::MEMORY_EXCEEDS_LIMIT {
                            ErrorCode::Internal(format!("{RECLUSTER_RANGE_BUCKET_OVERFLOW}: {e}"))
                        } else {
                            e
                        }
                    })?;
            }
            let mut actual = 0usize;
            for (local_b, sub) in route_and_scatter_rows(
                block,
                lo,
                hi,
                self.node_bucket_start,
                &self.split_keys,
                converter,
                &self.salt,
            )? {
                let (sz, nr) = (sub.memory_size(), sub.num_rows());
                actual = actual.saturating_add(sz);
                let mut b = self.buckets[local_b].lock().unwrap();
                b.tight_bytes = b.tight_bytes.saturating_add(sz);
                b.rows = b.rows.saturating_add(nr);
                check_bucket_cap(
                    local_b,
                    bucket_sort_footprint(b.phase_a_bytes + b.tight_bytes, b.rows),
                    self.max_bucket_bytes,
                )?;
                b.blocks.push(sub);
            }
            reservation.commit(actual);
            self.check_node_headroom(0)?;
            check_bucket_cap(lo, self.total_live_bytes(), self.max_live_bytes)?;
        }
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
            self.tight_live_bytes
                .fetch_sub(tight_bytes, Ordering::Relaxed);
        }
        self.tight_notify.notify_waiters();
        self.unpack_notify.notify_waiters();
    }
}

fn bucket_sort_footprint(data_bytes: usize, rows: usize) -> usize {
    data_bytes.saturating_add(rows.saturating_mul(SORT_AUX_BYTES_PER_ROW))
}

fn check_bucket_cap(bucket_id: usize, bytes: usize, cap: usize) -> Result<()> {
    if bytes > cap {
        return Err(ErrorCode::Internal(format!(
            "{RECLUSTER_RANGE_BUCKET_OVERFLOW}: bucket {bucket_id} bytes {bytes} exceeded cap {cap}"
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

/// Returns `(bucket, start, end)` slices when `ids` groups every bucket into a single
/// contiguous run (always true for already-sorted blocks), enabling zero-copy slicing.
fn contiguous_bucket_runs(
    ids: &[usize],
    lo: usize,
    hi: usize,
) -> Option<Vec<(usize, usize, usize)>> {
    if ids.is_empty() {
        return Some(Vec::new());
    }
    let span = hi.checked_sub(lo)?.saturating_add(1);
    let mut seen = vec![false; span];
    let mut runs = Vec::new();
    let mut cur = ids[0];
    let mut start = 0usize;
    let cur_off = cur.checked_sub(lo)?;
    if cur_off >= span {
        return None;
    }
    seen[cur_off] = true;
    for (i, &b) in ids.iter().enumerate().skip(1) {
        if b != cur {
            let off = b.checked_sub(lo)?;
            if off >= span || seen[off] {
                return None;
            }
            runs.push((cur, start, i));
            seen[off] = true;
            cur = b;
            start = i;
        }
    }
    runs.push((cur, start, ids.len()));
    Some(runs)
}

fn scatter_by_ids(
    block: DataBlock,
    ids: &[usize],
    lo: usize,
    hi: usize,
) -> Result<Vec<(usize, DataBlock)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    if ids.iter().all(|&b| b == ids[0]) {
        return Ok(vec![(ids[0], block)]);
    }
    if let Some(runs) = contiguous_bucket_runs(ids, lo, hi) {
        return Ok(runs
            .into_iter()
            .map(|(b, s, e)| (b, block.slice(s..e)))
            .collect());
    }
    let (mut slot_of, mut present) = (vec![u32::MAX; hi - lo + 1], Vec::new());
    let indices: Vec<u32> = ids
        .iter()
        .map(|&b| match slot_of[b - lo] {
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

fn route_and_scatter_rows(
    block: DataBlock,
    lo: usize,
    hi: usize,
    node_bucket_start: usize,
    split_keys: &[Vec<u8>],
    converter: &VariableRowConverter,
    salt: &AtomicUsize,
) -> Result<Vec<(usize, DataBlock)>> {
    if block.is_empty() {
        return Ok(Vec::new());
    }
    if lo >= hi || split_keys.is_empty() {
        return Ok(vec![(lo, block)]);
    }
    let raw: Vec<usize> = encode_bucket_ids(&block, split_keys, converter, salt)?
        .into_iter()
        .map(|g| g.saturating_sub(node_bucket_start).clamp(lo, hi))
        .collect();
    scatter_by_ids(block, &raw, lo, hi)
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
    converter: &VariableRowConverter,
    max_bucket_bytes: usize,
) -> Result<(Vec<BlockIndex>, usize, usize)> {
    let (rows, bytes) = blocks.iter().fold((0usize, 0usize), |(r, b), blk| {
        (r + blk.num_rows(), b + blk.memory_size())
    });
    check_bucket_cap(0, bucket_sort_footprint(bytes, rows), max_bucket_bytes)?;
    let encoded: Vec<_> = blocks
        .iter()
        .map(|b| converter.convert(b))
        .collect::<Result<_>>()?;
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
    Ok((
        keyed.into_iter().map(|(_, b, r)| (b, r)).collect(),
        rows,
        bytes,
    ))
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

fn gather_slice(blocks: &DataBlockVec, indices: &[BlockIndex]) -> DataBlock {
    let mut chunk_idx = ChunkIndex::default();
    for &(bi, ri) in indices {
        chunk_idx.push_merge(bi, ri);
    }
    blocks.take(&chunk_idx)
}

struct ActiveSortedBucket {
    phase_a_bytes: usize,
    tight_bytes: usize,
    blocks: DataBlockVec,
    order: Vec<BlockIndex>,
    slices: Vec<(usize, usize)>,
    next_slice: usize,
    _permit: OwnedSemaphorePermit,
}

enum WorkerState {
    PhaseA,
    PhaseALocalRoute(DataBlock),
    PhaseAFlush(Vec<DataBlock>),
    PhaseAFlushAll,
    PhaseBWait,
    PhaseBTightDecode(TightDecodeWork, OwnedSemaphorePermit),
    PhaseBUnpack(usize, FlightData, OwnedSemaphorePermit),
    PhaseBSort(BucketInputs, OwnedSemaphorePermit),
    PhaseBGather(ActiveSortedBucket),
    Finished,
}

struct ReclusterStreamingBucketProcessor {
    worker_id: usize,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<NodeReclusterState>,
    converter: VariableRowConverter,
    local_bufs: Vec<(Vec<DataBlock>, usize)>,
    local_buf_total: usize,
    pending_out: Option<DataBlock>,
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
        let num_bufs = if shared.is_local {
            shared.num_workers
        } else {
            1
        };
        let proc = ProcessorPtr::create(Box::new(Self {
            worker_id,
            input: input.clone(),
            output: output.clone(),
            converter: VariableRowConverter::new(shared.key_desc.clone())?,
            shared,
            local_bufs: vec![(Vec::new(), 0); num_bufs],
            local_buf_total: 0,
            pending_out: None,
            state: WorkerState::PhaseA,
        }));
        Ok(PipeItem::create(proc, vec![input], vec![output]))
    }

    fn flush_local_buf(&mut self, slot: usize) -> Result<()> {
        let (buf, bytes) = &mut self.local_bufs[slot];
        if buf.is_empty() {
            return Ok(());
        }
        let flushed = std::mem::take(buf);
        self.local_buf_total = self.local_buf_total.saturating_sub(*bytes);
        *bytes = 0;
        let fd = compress_blocks_to_flight(flushed, &self.shared.arrow_schema)?;
        let target = if self.shared.is_local {
            slot
        } else {
            self.worker_id
        };
        self.shared.push_phase_a_frame(target, fd)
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
            for (buf, bytes) in &mut self.local_bufs {
                buf.clear();
                *bytes = 0;
            }
            self.local_buf_total = 0;
            match std::mem::replace(&mut self.state, WorkerState::Finished) {
                WorkerState::PhaseBSort(inp, permit) => {
                    drop(permit);
                    self.shared
                        .finish_bucket(inp.phase_a_bytes, inp.tight_bytes);
                }
                WorkerState::PhaseBGather(active) => self.release_active(active),
                _ => {}
            }
            return Ok(Event::Finished);
        }
        if let Some(block) = self.pending_out.take() {
            if !self.output.can_push() {
                self.pending_out = Some(block);
                return Ok(Event::NeedConsume);
            }
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }
        match &mut self.state {
            WorkerState::PhaseA => {
                if self.input.is_finished() {
                    if self.local_bufs.iter().any(|(b, _)| !b.is_empty()) {
                        self.state = WorkerState::PhaseAFlushAll;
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
                if let Some(meta) = block.take_meta() {
                    if let Some(rows) = RangeDeletedRows::downcast_ref_from(&meta) {
                        let ttl = self.shared.ttl_filter.as_ref().ok_or_else(|| {
                            ErrorCode::Internal("Range source reported deletions without a TTL")
                        })?;
                        ttl.add_deleted_rows(rows.0);
                    } else if let Some(raw) = RawFlightDataMeta::downcast_from(meta) {
                        self.shared
                            .push_phase_a_frame(self.worker_id, raw.flight_data)?;
                    }
                }
                if !block.is_empty() {
                    if self.shared.is_local {
                        self.state = WorkerState::PhaseALocalRoute(block);
                        return Ok(Event::Sync);
                    }
                    let sz = block.memory_size();
                    self.local_bufs[0].1 = self.local_bufs[0].1.saturating_add(sz);
                    self.local_buf_total = self.local_buf_total.saturating_add(sz);
                    self.local_bufs[0].0.push(block);
                    if self.local_bufs[0].1 >= LOCAL_COMPRESS_CHUNK_BYTES {
                        let flushed = std::mem::take(&mut self.local_bufs[0].0);
                        self.local_buf_total =
                            self.local_buf_total.saturating_sub(self.local_bufs[0].1);
                        self.local_bufs[0].1 = 0;
                        self.state = WorkerState::PhaseAFlush(flushed);
                        return Ok(Event::Sync);
                    }
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
            WorkerState::PhaseALocalRoute(..)
            | WorkerState::PhaseAFlush(..)
            | WorkerState::PhaseAFlushAll
            | WorkerState::PhaseBTightDecode(..)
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
                WorkerState::PhaseALocalRoute(block) => {
                    let n = block.num_rows();
                    let ch_ids: Vec<usize> =
                        if self.shared.num_workers <= 1 || self.shared.split_keys.is_empty() {
                            vec![0; n]
                        } else {
                            let max_b = self.shared.buckets_per_node - 1;
                            encode_bucket_ids(
                                &block,
                                &self.shared.split_keys,
                                &self.converter,
                                &self.shared.salt,
                            )?
                            .into_iter()
                            .map(|b| {
                                bucket_to_local_channel(
                                    b.min(max_b),
                                    self.shared.buckets_per_node,
                                    self.shared.num_workers,
                                )
                            })
                            .collect()
                        };
                    for (ch, sub) in scatter_by_ids(block, &ch_ids, 0, self.shared.num_workers - 1)?
                    {
                        let sz = sub.memory_size();
                        self.local_bufs[ch].1 = self.local_bufs[ch].1.saturating_add(sz);
                        self.local_buf_total = self.local_buf_total.saturating_add(sz);
                        self.local_bufs[ch].0.push(sub);
                        if self.local_bufs[ch].1 >= LOCAL_COMPRESS_CHUNK_BYTES {
                            self.flush_local_buf(ch)?;
                        }
                    }
                    while self.local_buf_total >= LOCAL_WORKER_MAX_BUF_BYTES {
                        let Some((ch, _)) = self
                            .local_bufs
                            .iter()
                            .enumerate()
                            .filter(|(_, (b, _))| !b.is_empty())
                            .max_by_key(|(_, (_, bytes))| *bytes)
                        else {
                            break;
                        };
                        self.flush_local_buf(ch)?;
                    }
                    self.state = WorkerState::PhaseA;
                }
                WorkerState::PhaseAFlush(blocks) => {
                    let fd = compress_blocks_to_flight(blocks, &self.shared.arrow_schema)?;
                    self.shared.push_phase_a_frame(self.worker_id, fd)?;
                    self.state = WorkerState::PhaseA;
                }
                WorkerState::PhaseAFlushAll => {
                    for slot in 0..self.local_bufs.len() {
                        self.flush_local_buf(slot)?;
                    }
                    self.shared.on_phase_a_worker_done();
                }
                WorkerState::PhaseBTightDecode(work, permit) => {
                    let r = self.shared.process_tight_decode_work(work, &self.converter);
                    drop(permit);
                    self.shared.unpack_notify.notify_waiters();
                    self.shared.tight_notify.notify_waiters();
                    r?;
                }
                WorkerState::PhaseBUnpack(ch, fd, permit) => {
                    let r = self.shared.process_unpack_work(ch, fd, &self.converter);
                    drop(permit);
                    self.shared.unpack_notify.notify_waiters();
                    r?;
                }
                WorkerState::PhaseBSort(mut inputs, permit) => {
                    inputs.blocks.retain(|b| !b.is_empty());
                    if inputs.blocks.is_empty() {
                        drop(permit);
                        self.shared
                            .finish_bucket(inputs.phase_a_bytes, inputs.tight_bytes);
                        return Ok(());
                    }
                    self.shared.check_node_headroom(0)?;
                    let (order, rows, bytes) = sort_blocks_by_key(
                        &inputs.blocks,
                        &self.converter,
                        self.shared.max_bucket_bytes,
                    )?;
                    let mut slices = compute_balanced_output_slices(
                        rows,
                        bytes,
                        self.shared.rows_per_block,
                        self.shared.min_rows_per_block,
                        self.shared.bytes_per_block,
                    );
                    if self.shared.row_filter.is_some() {
                        let key = self.shared.cluster_stats_gen.stats_keys()[0].offset;
                        align_index_output_slices(
                            &mut slices,
                            self.shared.rows_per_block / 20,
                            |a, b| {
                                let (ab, ar) = order[a];
                                let (bb, br) = order[b];
                                inputs.blocks[ab as usize]
                                    .get_by_offset(key)
                                    .index(ar as usize)
                                    == inputs.blocks[bb as usize]
                                        .get_by_offset(key)
                                        .index(br as usize)
                            },
                        );
                    }
                    if slices.is_empty() {
                        drop(permit);
                        self.shared
                            .finish_bucket(inputs.phase_a_bytes, inputs.tight_bytes);
                    } else {
                        self.state = WorkerState::PhaseBGather(ActiveSortedBucket {
                            phase_a_bytes: inputs.phase_a_bytes,
                            tight_bytes: inputs.tight_bytes,
                            blocks: DataBlockVec::from_blocks(inputs.blocks)?,
                            order,
                            slices,
                            next_slice: 0,
                            _permit: permit,
                        });
                    }
                }
                WorkerState::PhaseBGather(mut active) => {
                    let (s, e) = active.slices[active.next_slice];
                    active.next_slice += 1;
                    self.pending_out = Some(gather_slice(&active.blocks, &active.order[s..e]));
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
                        let mut inputs =
                            std::mem::take(&mut *self.shared.buckets[id].lock().unwrap());
                        if let Some(row_filter) = &self.shared.row_filter {
                            let blocks = std::mem::take(&mut inputs.blocks);
                            match row_filter.filter_blocks(blocks).await {
                                Ok(blocks) => inputs.blocks = blocks,
                                Err(err) => {
                                    drop(permit);
                                    self.shared
                                        .finish_bucket(inputs.phase_a_bytes, inputs.tight_bytes);
                                    self.shared.shutdown();
                                    return Err(err);
                                }
                            }
                        }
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
            if self.shared.has_tight_decode_work()
                && let Ok(permit) = self.shared.tight_decode_permits.clone().try_acquire_owned()
            {
                if let Some(work) = self.shared.poll_tight_decode_work() {
                    self.state = WorkerState::PhaseBTightDecode(work, permit);
                    return Ok(());
                }
                drop(permit);
            }
            if self.shared.has_unpack_work()
                && let Ok(permit) = self.shared.unpack_permits.clone().try_acquire_owned()
            {
                if let Some((ch, fd)) = self.shared.poll_unpack_work() {
                    self.state = WorkerState::PhaseBUnpack(ch, fd, permit);
                    return Ok(());
                }
                drop(permit);
            }
            if self.shared.ready_rx.is_closed() && self.shared.ready_rx.is_empty() {
                self.state = WorkerState::Finished;
                return Ok(());
            }
            let fut = self.shared.unpack_notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if (self.shared.has_tight_decode_work()
                && self.shared.tight_decode_permits.available_permits() > 0)
                || (self.shared.has_unpack_work()
                    && self.shared.unpack_permits.available_permits() > 0)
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
    use databend_common_expression::DataField;
    use databend_common_expression::FromData;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_storages_fuse::operations::compute_split_keys;

    use super::*;

    #[test]
    fn test_bucket_mapping_budgets_and_slices() {
        assert_eq!(bucket_to_local_channel(3, 1, 4), 0);
        assert_eq!(build_bucket_to_partition(&[0, 0], 4), Vec::<u64>::new());
        assert_eq!(build_bucket_to_partition(&[2, 2, 2, 2], 16), vec![
            0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7
        ]);
        assert_eq!(compute_spill_limit(100, 20, 40, 60), 40);
        assert_eq!(compute_spill_limit(100, 80, 40, 60), 12);
        assert_eq!(recommended_serializers(4 << 30, 64 << 20, 16), 12);
        assert_eq!(
            compute_balanced_output_slices(150, 600, 100, 80, 1 << 30),
            vec![(0, 150)]
        );
        assert_eq!(
            compute_balanced_output_slices(180, 180 << 10, 100, 80, 200 << 10),
            vec![(0, 90), (90, 180)]
        );
    }

    #[test]
    fn test_scatter_route_sort_and_overflow_cap() {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::String),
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
        let arrow = Arc::new(ArrowSchema::from(schema.as_ref()));
        let converter = VariableRowConverter::new(key_desc.clone()).unwrap();
        let blk = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["d", "a", "c", "b", "e", "b"]),
            Int64Type::from_data(vec![4i64, 1, 3, 2, 5, 6]),
        ]);
        let enc = converter.convert(&blk).unwrap();
        let mut keys: Vec<Vec<u8>> = (0..enc.len()).map(|i| enc.row(i).to_vec()).collect();
        let splits = compute_split_keys(&mut keys, 4);

        let scatter =
            ReclusterRangeScatter::try_create(key_desc, Arc::from(splits.clone()), &[2, 2], 4, 1)
                .unwrap();
        // Streams can finish while others are still filtering. Route each count once,
        // even when no data rows survive.
        let deleted_rows = Arc::new(AtomicU64::new(7));
        let [mut first, mut idle, mut last] = std::array::from_fn(|_| SliceWideBlocks {
            max_bytes: 1024,
            deleted_rows: Some(deleted_rows.clone()),
        });
        let route = |source: &mut SliceWideBlocks| {
            let [count]: [_; 1] = source.on_finish(true).unwrap().try_into().unwrap();
            let parts = scatter.route_meta_block(count).unwrap().unwrap();
            parts
                .iter()
                .map(|b| {
                    b.get_meta()
                        .and_then(RangeDeletedRows::downcast_ref_from)
                        .map(|m| m.0)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(route(&mut first), [None, None, Some(7), None]);
        assert!(idle.on_finish(true).unwrap().is_empty());
        deleted_rows.fetch_add(3, Ordering::Relaxed);
        assert_eq!(route(&mut last), [None, None, Some(3), None]);
        assert_eq!(
            scatter
                .execute(blk.clone())
                .unwrap()
                .iter()
                .map(DataBlock::num_rows)
                .sum::<usize>(),
            6
        );
        let fd = compress_blocks_to_flight(vec![blk.clone()], &arrow).unwrap();
        assert_eq!(
            deserialize_flight_data(fd, &schema, &arrow)
                .unwrap()
                .num_rows(),
            6
        );

        let salt = AtomicUsize::new(0);
        let routed =
            route_and_scatter_rows(blk.clone(), 0, 3, 0, &splits, &converter, &salt).unwrap();
        assert_eq!(routed.iter().map(|(_, b)| b.num_rows()).sum::<usize>(), 6);
        let (order, rows, _) = sort_blocks_by_key(&[blk.clone()], &converter, 1 << 20).unwrap();
        assert_eq!(rows, 6);
        assert_eq!(
            gather_slice(
                &DataBlockVec::from_blocks(vec![blk.clone()]).unwrap(),
                &order
            )
            .num_rows(),
            6
        );
        assert!(
            sort_blocks_by_key(&[blk], &converter, 16)
                .unwrap_err()
                .message()
                .contains(RECLUSTER_RANGE_BUCKET_OVERFLOW)
        );
    }

    #[tokio::test]
    async fn test_tight_guard_drop_wakes_enabled_notify() {
        let live = Arc::new(AtomicUsize::new(0));
        let notify = Arc::new(Notify::new());
        let guard = TightGuard::new(live.clone(), notify.clone(), 100);
        let fut = notify.notified();
        tokio::pin!(fut);
        fut.as_mut().enable();
        drop(guard);
        assert_eq!(live.load(Ordering::Relaxed), 0);
        tokio::time::timeout(std::time::Duration::from_millis(200), fut)
            .await
            .expect("enabled notification must observe drop before await");
    }

    #[test]
    fn test_contiguous_bucket_runs_zero_copy_slice() {
        assert_eq!(
            contiguous_bucket_runs(&[0, 0, 2, 2, 2, 3], 0, 3),
            Some(vec![(0, 0, 2), (2, 2, 5), (3, 5, 6)])
        );
        assert_eq!(contiguous_bucket_runs(&[0, 1, 0], 0, 3), None);
        assert_eq!(
            contiguous_bucket_runs(&[1, 1, 1], 1, 3),
            Some(vec![(1, 0, 3)])
        );
        assert_eq!(contiguous_bucket_runs(&[], 0, 3), Some(vec![]));
    }

    #[tokio::test]
    async fn test_tight_guard_commit_and_shutdown_release_wakeups() {
        let live = Arc::new(AtomicUsize::new(0));
        let tight_notify = Arc::new(Notify::new());
        let mut queue = VecDeque::from([
            TightGuard::new(live.clone(), tight_notify.clone(), 128),
            TightGuard::new(live.clone(), tight_notify.clone(), 256),
            TightGuard::new(live.clone(), tight_notify.clone(), 512),
        ]);
        assert_eq!(live.load(Ordering::Relaxed), 128 + 256 + 512);

        // Committing fewer bytes than reserved wakes backpressured prefetcher immediately.
        let commit_fut = tight_notify.notified();
        tokio::pin!(commit_fut);
        commit_fut.as_mut().enable();
        queue.pop_front().unwrap().commit(64);
        assert_eq!(live.load(Ordering::Relaxed), 64 + 256 + 512);
        tokio::time::timeout(std::time::Duration::from_millis(200), commit_fut)
            .await
            .expect("commit reducing reservation must wake tight_notify");

        // Clearing remaining queued guards on shutdown drops reservations and wakes prefetcher.
        let shutdown_fut = tight_notify.notified();
        tokio::pin!(shutdown_fut);
        shutdown_fut.as_mut().enable();
        queue.clear();
        assert_eq!(live.load(Ordering::Relaxed), 64);
        tokio::time::timeout(std::time::Duration::from_millis(200), shutdown_fut)
            .await
            .expect("dropping queued TightGuards must wake tight_notify");
    }
}
