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

//! Thin query-layer physical plan shell for FUSE reclustering:
//! - [`ReclusterRangeSource`] / [`ReclusterRangeSink`]: distributed & local Range execution
//!   delegating to `databend_common_storages_fuse::operations::recluster::range`.
//! - [`Recluster`]: task-sharded Hilbert & Vector execution delegating to
//!   `databend_common_storages_fuse::operations::recluster::{hilbert, vector}`.

databend_common_tracing::register_module_tag!("[FUSE-RECLUSTER]");

use std::any::Any;
use std::sync::Arc;

use arrow_flight::FlightData;
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::Schema as ArrowSchema;
use databend_common_ast::ast::FormatTreeNode;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::RemoteExpr;
use databend_common_expression::SortColumnDescription;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::EmptySink;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::NodeTaskPlan;
use databend_common_storages_fuse::operations::NodeTightBlocks;
use databend_common_storages_fuse::operations::RangeLineageMode;
use databend_common_storages_fuse::operations::RangePartitionRouter;
use databend_common_storages_fuse::operations::ReclusterSortRunner;
use databend_common_storages_fuse::operations::ShuffleFrameCodec;
use databend_common_storages_fuse::operations::build_hilbert_task_pipeline;
use databend_common_storages_fuse::operations::build_range_lineage_sink_pipeline;
use databend_common_storages_fuse::operations::build_range_shuffle_source_pipeline;
use databend_common_storages_fuse::operations::build_range_sort_sink_pipeline;
use databend_common_storages_fuse::operations::build_vector_task_pipeline;
use databend_common_storages_fuse::operations::resolve_lineage_key_fields;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::clusters::ClusterHelper;
use crate::physical_plans::format::FormatContext;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::builders::SortPipelineBuilder;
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
use crate::sessions::TableContextSettings;
use crate::spillers::ReclusterSpiller;

#[derive(Clone)]
struct FlightFrameCodec {
    sort_schema: DataSchemaRef,
    arrow_schema: Arc<ArrowSchema>,
}

impl FlightFrameCodec {
    fn new(sort_schema: DataSchemaRef) -> Self {
        let arrow_schema = Arc::new(ArrowSchema::from(sort_schema.as_ref()));
        Self {
            sort_schema,
            arrow_schema,
        }
    }
}

impl ShuffleFrameCodec for FlightFrameCodec {
    type Frame = FlightData;

    fn frame_size(frame: &Self::Frame) -> usize {
        flight_data_size(frame)
    }

    fn try_extract_pass_through(
        &self,
        meta: Box<dyn BlockMetaInfo>,
    ) -> std::result::Result<Self::Frame, Box<dyn BlockMetaInfo>> {
        if RawFlightDataMeta::downcast_ref_from(&meta).is_some() {
            Ok(RawFlightDataMeta::downcast_from(meta).unwrap().flight_data)
        } else {
            Err(meta)
        }
    }

    fn encode_blocks(&self, blocks: Vec<DataBlock>) -> Result<Self::Frame> {
        let merged = if blocks.len() == 1 {
            blocks.into_iter().next().unwrap()
        } else {
            DataBlock::concat(&blocks)?
        };
        Ok(strip_tid(encode_block_for_thread(
            0,
            merged,
            &self.arrow_schema,
            &IpcWriteOptions::default(),
            Some(BodyCompression::FastZstd(FLIGHT_FAST_ZSTD_LEVEL)),
        )?))
    }

    fn decode_frame(&self, frame: Self::Frame) -> Result<DataBlock> {
        deserialize_flight_data(frame, &self.sort_schema, &self.arrow_schema)
    }
}

struct ServiceSortRunner {
    ctx: Arc<QueryContext>,
}

impl ReclusterSortRunner for ServiceSortRunner {
    fn build_local_sort(
        &self,
        pipeline: &mut Pipeline,
        schema: DataSchemaRef,
        sort_descs: Arc<[SortColumnDescription]>,
        block_size_hint: usize,
    ) -> Result<()> {
        let enable_fixed = self.ctx.get_settings().get_enable_fixed_rows_sort()?;
        SortPipelineBuilder::create(self.ctx.clone(), schema, sort_descs, None, enable_fixed)?
            .with_block_size_hit(block_size_hint)
            .build_local_full_sort_pipeline(pipeline, false)
    }

    fn build_global_sort(
        &self,
        pipeline: &mut Pipeline,
        schema: DataSchemaRef,
        sort_descs: Arc<[SortColumnDescription]>,
        block_size_hint: usize,
        max_threads: usize,
    ) -> Result<()> {
        let enable_fixed = self.ctx.get_settings().get_enable_fixed_rows_sort()?;
        SortPipelineBuilder::create(self.ctx.clone(), schema, sort_descs, None, enable_fixed)?
            .with_block_size_hit(block_size_hint)
            .with_max_threads(max_threads)
            .build_full_sort_pipeline(pipeline, false)
    }
}

struct ReclusterRangeFlightScatter(RangePartitionRouter);

impl FlightScatter for ReclusterRangeFlightScatter {
    fn name(&self) -> &'static str {
        "ReclusterRangeFlightScatter"
    }

    fn execute(&self, block: DataBlock) -> Result<Vec<DataBlock>> {
        self.0.execute(block)
    }

    fn route_meta_block(&self, block: DataBlock) -> Result<Option<Vec<DataBlock>>> {
        self.0.route_meta_block(block)
    }

    fn scatter_indices(&self, block: &DataBlock) -> Result<Option<Vec<u64>>> {
        self.0.scatter_indices(block)
    }
}

struct ReclusterRangeInjector {
    key_desc: SortKeyDescription,
    output_schema: DataSchemaRef,
    split_keys: Arc<[Vec<u8>]>,
    num_buckets: usize,
    deterministic_ties: bool,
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
        let router = RangePartitionRouter::try_create(
            self.key_desc.clone(),
            self.split_keys.clone(),
            &counts,
            self.num_buckets,
            local_node,
            self.deterministic_ties,
        )?;
        Ok(Arc::new(Box::new(ReclusterRangeFlightScatter(router))))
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

type PreparedReclusterContext = (
    Arc<dyn Table>,
    ClusterStatsGenerator,
    DataSchemaRef,
    Option<SortKeyDescription>,
);

fn prepare_recluster_context(
    ctx: &Arc<QueryContext>,
    table_info: &TableInfo,
    level: i32,
    schema_override: Option<DataSchemaRef>,
    fallback_global_sort: bool,
) -> Result<PreparedReclusterContext> {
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
    let key_desc = if fallback_global_sort {
        None
    } else {
        Some(SortKeyDescription::new(
            stats_gen.sort_descs().into(),
            sort_schema.clone(),
            false,
        )?)
    };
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
    #[serde(default)]
    pub total_phase_a_blocks: usize,
    #[serde(default)]
    pub total_phase_a_rows: usize,
    pub output_schema: DataSchemaRef,
    #[serde(default)]
    pub fallback_global_sort: bool,
    pub ttl: Option<RemoteExpr<String>>,
}

impl ReclusterRangeSource {
    pub fn count_partition_rows(parts: &Partitions) -> usize {
        count_partition_rows(parts)
    }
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

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        let nodes = if self.total_phase_a_blocks == 0 {
            vec![FormatTreeNode::new(
                "phase_a_blocks: 0 (bypassed)".to_string(),
            )]
        } else {
            let mut stages = vec!["ParquetRead"];
            if self.ttl.is_some() {
                stages.push("TtlFilter");
            }
            stages.push("ClusterKeyEval");
            if !self.fallback_global_sort {
                stages.push("RangeScatter");
            }
            vec![
                FormatTreeNode::new(format!(
                    "phase_a_blocks: {}, read_rows: {}",
                    self.total_phase_a_blocks, self.total_phase_a_rows
                )),
                FormatTreeNode::new(format!("pipeline: [{}]", stages.join(" -> "))),
            ]
        };
        Ok(Box::new(ReclusterCustomFormatter {
            meta: &self.meta,
            nodes,
            child: None,
        }))
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let (table_arc, stats_gen, _, key_desc) = prepare_recluster_context(
            &builder.ctx,
            &self.table_info,
            self.level,
            Some(self.output_schema.clone()),
            self.fallback_global_sort,
        )?;
        let table = FuseTable::try_from_table(table_arc.as_ref())?;
        if let Some(key_desc) = key_desc {
            builder.exchange_injector = Arc::new(ReclusterRangeInjector {
                key_desc,
                output_schema: self.output_schema.clone(),
                split_keys: Arc::from(self.split_keys.clone()),
                num_buckets: self.num_buckets,
                deterministic_ties: is_materialized_view_engine(table.engine()),
            });
        }
        build_range_shuffle_source_pipeline(
            builder.ctx.clone(),
            &mut builder.main_pipeline,
            table,
            &self.table_info,
            &self.source,
            &stats_gen,
            self.ttl.as_ref(),
        )
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ReclusterRangeSink {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub level: i32,
    #[serde(default)]
    pub input_blocks: usize,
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
    #[serde(default)]
    pub lineage_mode: Option<RangeLineageMode>,
    #[serde(default)]
    pub index_merge: bool,
    #[serde(default)]
    pub fallback_global_sort: bool,
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    #[serde(default)]
    pub is_local: bool,
    #[serde(default)]
    pub spill_policy: String,
    #[serde(default)]
    pub removed_segments: usize,
    #[serde(default)]
    pub retained_blocks: usize,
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

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        let (table_name, cluster_key) = format_table_header(&self.table_info);
        let is_mv = is_materialized_view_engine(self.table_info.engine());
        let has_vc = self.virtual_column_layout.is_some();
        let has_ttl = self.ttl.is_some();
        let spill = if self.spill_policy.is_empty() {
            "enabled"
        } else {
            self.spill_policy.as_str()
        };
        let mode = if self.use_lineage_gather {
            self.lineage_mode
                .map_or("lineage_single", RangeLineageMode::as_str)
        } else if self.fallback_global_sort {
            "global_sort_fallback"
        } else {
            "range_shuffle"
        };
        let cluster_nodes = self
            .node_ids
            .len()
            .max(self.tight_blocks_by_node.len())
            .max(1);
        let execution = if self.is_local {
            "local (nodes: 1)".to_string()
        } else if self.use_lineage_gather {
            let active_nodes = self
                .tight_blocks_by_node
                .iter()
                .filter(|t| !t.parts.is_empty())
                .count();
            let vkr_slices = self
                .tight_blocks_by_node
                .iter()
                .filter(|t| {
                    !t.parts.is_empty() && (t.key_range_lo.is_some() || t.key_range_hi.is_some())
                })
                .count();
            format!(
                "distributed (cluster_nodes: {cluster_nodes}, active_nodes: {active_nodes}, vkr_slices: {vkr_slices})"
            )
        } else {
            format!(
                "distributed (cluster_nodes: {}, buckets_per_node: {}, flight_pass_through: fast_zstd)",
                cluster_nodes,
                self.buckets_per_node.max(1)
            )
        };
        let tight: usize = self
            .tight_blocks_by_node
            .iter()
            .map(|t| t.parts.len())
            .sum();
        let phase_a = self.input_blocks.saturating_sub(tight);
        let inputs = if self.use_lineage_gather {
            format!(
                "input_blocks: {}, rows: {}, commit: [removed_segments: {}, retained_blocks: {}]",
                self.input_blocks, self.total_rows, self.removed_segments, self.retained_blocks
            )
        } else {
            format!(
                "input_blocks: {} (phase_a: {}, tight_bypass: {}), rows: {}, commit: [removed_segments: {}, retained_blocks: {}]",
                self.input_blocks,
                phase_a,
                tight,
                self.total_rows,
                self.removed_segments,
                self.retained_blocks
            )
        };
        let mut stages = Vec::new();
        if self.use_lineage_gather {
            let has_vkr = self
                .tight_blocks_by_node
                .iter()
                .any(|t| t.key_range_lo.is_some() || t.key_range_hi.is_some());
            stages.push("KeyScan");
            if has_vkr {
                stages.push("VkrFilter");
            }
            if has_ttl {
                stages.push("TtlFilter");
            }
            if has_vkr || has_ttl {
                stages.push("DeadLeadingPageSkip");
            }
            stages.push("StreamingPageGather");
            if is_mv {
                stages.push("MvReaggregate");
            }
            if has_vc {
                stages.push("VirtualColumnSidecar");
            }
            if self.index_merge {
                stages.push("StreamingInvertedIndexMerge");
            }
            stages.push("BlockSerialize");
        } else if self.fallback_global_sort {
            stages.push("GlobalSort");
            if is_mv {
                stages.push("MvReaggregate");
            }
            if has_vc {
                stages.push("VirtualColumnSidecar");
            }
            stages.push("BlockSerialize");
        } else {
            if !self.is_local {
                stages.push("PhaseAChannelBuffer(FastZstd)");
            } else if phase_a > 0 {
                stages.push("LocalBucketRoute");
            }
            if tight > 0 {
                stages.push("TightBlockPrefetch");
            }
            if spill == "disabled" {
                stages.push("InMemBucketSort(WinnerTree)");
            } else {
                stages.push("SpillableBucketSort(WinnerTree)");
            }
            if is_mv {
                stages.push("MvReaggregate");
            }
            if has_vc {
                stages.push("VirtualColumnSidecar");
            }
            stages.push("BlockSerialize");
        }
        let features = if self.use_lineage_gather {
            format!(
                "features: [index_merge: {}, virtual_column: {}, ttl_filter: {}]",
                self.index_merge, has_vc, has_ttl
            )
        } else {
            format!(
                "features: [spill: {}, virtual_column: {}, ttl_filter: {}]",
                spill, has_vc, has_ttl
            )
        };
        let mut nodes = vec![
            FormatTreeNode::new(format!(
                "table: {table_name}, cluster_key: {cluster_key}, target_level: {}",
                self.level + 1
            )),
            FormatTreeNode::new(format!("mode: {mode}")),
            FormatTreeNode::new(format!("execution: {execution}")),
            FormatTreeNode::new(inputs),
            FormatTreeNode::new(format!("pipeline: [{}]", stages.join(" -> "))),
            FormatTreeNode::new(features),
        ];
        if !self.is_local {
            let slice_children = if self.use_lineage_gather {
                let key_ranges = format_vkr_key_ranges(&self.tight_blocks_by_node);
                (0..cluster_nodes)
                    .map(|idx| match self.tight_blocks_by_node.get(idx) {
                        Some(t) if !t.parts.is_empty() => {
                            let rows = count_partition_rows(&t.parts);
                            let idx_suffix = if self.index_merge {
                                let sources = t
                                    .inverted_index_sources
                                    .iter()
                                    .filter(|m| !m.is_empty())
                                    .count();
                                format!(", index_sources: {sources}")
                            } else {
                                String::new()
                            };
                            FormatTreeNode::new(format!(
                                "node[{idx}]: blocks: {}, source_rows: {rows}, key_range: {}{idx_suffix}",
                                t.parts.len(),
                                key_ranges[idx]
                            ))
                        }
                        _ => FormatTreeNode::new(format!(
                            "node[{idx}]: idle (blocks: 0, source_rows: 0)"
                        )),
                    })
                    .collect()
            } else {
                let bpn = self.buckets_per_node.max(1);
                (0..cluster_nodes)
                    .map(|idx| {
                        let lo = idx * bpn;
                        let hi = lo + bpn - 1;
                        let (blks, rows) =
                            self.tight_blocks_by_node
                                .get(idx)
                                .map_or((0, 0), |t| {
                                    (t.parts.len(), count_partition_rows(&t.parts))
                                });
                        FormatTreeNode::new(format!(
                            "node[{idx}]: buckets: [{lo}..={hi}], tight_bypass_blocks: {blks}, tight_rows: {rows}"
                        ))
                    })
                    .collect()
            };
            nodes.push(FormatTreeNode::with_children(
                "node slices".to_string(),
                slice_children,
            ));
        }
        Ok(Box::new(ReclusterCustomFormatter {
            meta: &self.meta,
            nodes,
            child: Some(self.input.formatter()?),
        }))
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let (table_arc, stats_gen, sort_schema, key_desc) = prepare_recluster_context(
            &builder.ctx,
            &self.table_info,
            self.level,
            None,
            self.fallback_global_sort,
        )?;
        let table = FuseTable::try_from_table(table_arc.as_ref())?;
        let thresholds = table.get_block_thresholds();
        let (rpb, bpb) = thresholds.calc_rows_for_recluster(
            self.total_rows,
            self.total_bytes,
            self.total_compressed,
        );
        let out_t = thresholds.recluster_output_thresholds(rpb, bpb);
        let bytes_per_block = bpb.max(thresholds.min_bytes_per_block);
        let max_threads = (builder.ctx.get_settings().get_max_threads()? as usize).max(1);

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

        if self.use_lineage_gather
            && !self.fallback_global_sort
            && stats_gen.vector_operator().is_none()
        {
            let local_tight = self.tight_blocks_by_node.get(node_idx);
            if local_tight.is_none_or(|t| t.parts.is_empty()) {
                if !self.is_local {
                    self.input.build_pipeline(builder)?;
                    builder
                        .main_pipeline
                        .add_sink(|inp| Ok(ProcessorPtr::create(EmptySink::create(inp))))?;
                }
                return builder.main_pipeline.add_source(EmptySource::create, 1);
            }
            let local_tight = local_tight.unwrap();
            if let Some(key_fields) =
                resolve_lineage_key_fields(table, &local_tight.parts, &stats_gen)
            {
                if !self.is_local {
                    self.input.build_pipeline(builder)?;
                    builder
                        .main_pipeline
                        .add_sink(|inp| Ok(ProcessorPtr::create(EmptySink::create(inp))))?;
                }
                return build_range_lineage_sink_pipeline(
                    builder.ctx.clone(),
                    &mut builder.main_pipeline,
                    table,
                    stats_gen,
                    local_tight,
                    key_fields,
                    self.total_bytes,
                    self.total_compressed,
                    out_t,
                    bytes_per_block,
                    max_threads,
                    self.virtual_column_layout.clone(),
                    self.table_meta_timestamps,
                    self.ttl.as_ref(),
                );
            }
        }

        self.input.build_pipeline(builder)?;
        let spiller = ReclusterSpiller::create(builder.ctx.clone())?;
        let memory_settings = spiller.memory_settings().clone();
        let sorter = ServiceSortRunner {
            ctx: builder.ctx.clone(),
        };
        let local_tight = self
            .tight_blocks_by_node
            .get(node_idx)
            .cloned()
            .unwrap_or_default();
        let codec = FlightFrameCodec::new(sort_schema.clone());
        build_range_sort_sink_pipeline(
            builder.ctx.clone(),
            &mut builder.main_pipeline,
            table,
            codec,
            stats_gen,
            sort_schema,
            key_desc,
            self.split_keys.clone(),
            local_tight,
            node_idx,
            self.buckets_per_node.max(1),
            out_t,
            bytes_per_block,
            self.total_bytes,
            max_threads,
            self.is_local,
            self.virtual_column_layout.clone(),
            self.table_meta_timestamps,
            self.ttl.as_ref(),
            spiller,
            memory_settings,
            &sorter,
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReclusterTaskLayout {
    MetadataOnly,
    Hilbert,
    Vector,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Recluster {
    pub meta: PhysicalPlanMeta,
    pub layout: ReclusterTaskLayout,
    pub tasks: Vec<NodeTaskPlan>,
    pub table_info: TableInfo,
    pub table_meta_timestamps: TableMetaTimestamps,
    #[serde(default)]
    pub spill_policy: String,
    #[serde(default)]
    pub removed_segments: usize,
    #[serde(default)]
    pub retained_blocks: usize,
    pub ttl: Option<RemoteExpr<String>>,
}

#[typetag::serde]
impl IPhysicalPlan for Recluster {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(self.clone())
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        let (table_name, cluster_key) = format_table_header(&self.table_info);
        let is_mv = is_materialized_view_engine(self.table_info.engine());
        let has_vc = self.tasks.iter().any(|t| t.virtual_column_layout.is_some());
        let has_ttl = self.ttl.is_some() && self.tasks.iter().any(|t| t.ttl_filter);
        let spill = if self.spill_policy.is_empty() {
            "enabled"
        } else {
            self.spill_policy.as_str()
        };
        let nodes = match self.layout {
            ReclusterTaskLayout::MetadataOnly => vec![
                FormatTreeNode::new(format!("table: {table_name}, cluster_key: {cluster_key}")),
                FormatTreeNode::new("mode: metadata_only".to_string()),
                FormatTreeNode::new("execution: local (nodes: 1)".to_string()),
                FormatTreeNode::new(format!(
                    "commit: [removed_segments: {}, retained_blocks: {}]",
                    self.removed_segments, self.retained_blocks
                )),
            ],
            ReclusterTaskLayout::Hilbert | ReclusterTaskLayout::Vector => {
                let is_hilbert = self.layout == ReclusterTaskLayout::Hilbert;
                let blocks: usize = self.tasks.iter().map(|t| t.parts.len()).sum();
                let rows: usize = self.tasks.iter().map(|t| t.total_rows).sum();
                let execution = if self.tasks.len() > 1 {
                    format!("distributed (tasks: {})", self.tasks.len())
                } else {
                    format!("local (tasks: {})", self.tasks.len())
                };
                let mut stages = vec!["ParquetRead"];
                if has_ttl {
                    stages.push("TtlFilter");
                }
                if is_hilbert {
                    stages.push("HilbertKeyEncode");
                    stages.push(if spill == "disabled" {
                        "InMemSort"
                    } else {
                        "SpillableSort"
                    });
                } else {
                    stages.push("CentroidAssignSort");
                }
                if is_mv {
                    stages.push("MvReaggregate");
                }
                if has_vc {
                    stages.push("VirtualColumnSidecar");
                }
                stages.push("BlockSerialize");
                let features = if is_hilbert {
                    format!(
                        "features: [spill: {}, virtual_column: {}, ttl_filter: {}]",
                        spill, has_vc, has_ttl
                    )
                } else {
                    format!(
                        "features: [virtual_column: {}, ttl_filter: {}]",
                        has_vc, has_ttl
                    )
                };
                let mut out = vec![
                    FormatTreeNode::new(format!("table: {table_name}, cluster_key: {cluster_key}")),
                    FormatTreeNode::new(format!(
                        "mode: {}",
                        if is_hilbert { "hilbert" } else { "vector" }
                    )),
                    FormatTreeNode::new(format!("execution: {execution}")),
                    FormatTreeNode::new(format!(
                        "input_blocks: {}, rows: {}, commit: [removed_segments: {}, retained_blocks: {}]",
                        blocks, rows, self.removed_segments, self.retained_blocks
                    )),
                    FormatTreeNode::new(format!("pipeline: [{}]", stages.join(" -> "))),
                    FormatTreeNode::new(features),
                ];
                if self.tasks.len() > 1 {
                    let task_children = self
                        .tasks
                        .iter()
                        .enumerate()
                        .map(|(idx, t)| {
                            FormatTreeNode::new(format!(
                                "task[{idx}]: blocks: {}, rows: {}, target_level: {}",
                                t.parts.len(),
                                t.total_rows,
                                t.level + 1
                            ))
                        })
                        .collect();
                    out.push(FormatTreeNode::with_children(
                        "node tasks".to_string(),
                        task_children,
                    ));
                }
                out
            }
        };
        Ok(Box::new(ReclusterCustomFormatter {
            meta: &self.meta,
            nodes,
            child: None,
        }))
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        if self.tasks.is_empty() || self.layout == ReclusterTaskLayout::MetadataOnly {
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }
        if self.tasks.len() > 1 {
            return Err(ErrorCode::Internal(format!(
                "Expected at most 1 recluster task per executor, got {}",
                self.tasks.len()
            )));
        }
        let task = &self.tasks[0];
        let settings = builder.ctx.get_settings();
        let max_threads = (settings.get_max_threads()? as usize).max(1);
        let max_io = max_threads.max(settings.get_max_storage_io_requests()? as usize);
        let table_arc = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let table = FuseTable::try_from_table(table_arc.as_ref())?;
        let sorter = ServiceSortRunner {
            ctx: builder.ctx.clone(),
        };
        match self.layout {
            ReclusterTaskLayout::MetadataOnly => unreachable!(),
            ReclusterTaskLayout::Hilbert => {
                let spiller = ReclusterSpiller::create(builder.ctx.clone())?;
                let memory_settings = spiller.memory_settings().clone();
                build_hilbert_task_pipeline(
                    builder.ctx.clone(),
                    &mut builder.main_pipeline,
                    table,
                    task,
                    self.ttl.as_ref(),
                    self.table_meta_timestamps,
                    max_threads,
                    max_io,
                    spiller,
                    memory_settings,
                    &sorter,
                )
            }
            ReclusterTaskLayout::Vector => build_vector_task_pipeline(
                builder.ctx.clone(),
                &mut builder.main_pipeline,
                table,
                task,
                self.ttl.as_ref(),
                self.table_meta_timestamps,
                max_threads,
                max_io,
                &sorter,
            ),
        }
    }
}

fn format_table_header(table_info: &TableInfo) -> (String, String) {
    let table_name = table_info.desc.replace('\'', "");
    let raw_ck = table_info.meta.cluster_key_str().unwrap_or("none");
    let is_hilbert = table_info
        .meta
        .options
        .get("cluster_type")
        .is_some_and(|t| t.eq_ignore_ascii_case("hilbert"));
    let cluster_key = if is_hilbert && raw_ck != "none" {
        format!("HILBERT{raw_ck}")
    } else {
        raw_ck.to_string()
    };
    (table_name, cluster_key)
}

fn count_partition_rows(parts: &Partitions) -> usize {
    parts
        .partitions
        .iter()
        .map(|p| {
            p.as_any()
                .downcast_ref::<FuseBlockPartInfo>()
                .map_or(0, |fp| fp.nums_rows)
        })
        .sum()
}

fn label_vkr_bound<'a>(
    split_bounds: &mut Vec<&'a [u8]>,
    bound: Option<&'a [u8]>,
    is_lo: bool,
) -> String {
    match bound {
        None => {
            if is_lo {
                "-inf".to_string()
            } else {
                "+inf".to_string()
            }
        }
        Some(bytes) => {
            let idx = match split_bounds.iter().position(|&b| b == bytes) {
                Some(pos) => pos,
                None => {
                    split_bounds.push(bytes);
                    split_bounds.len() - 1
                }
            };
            format!("split_{idx}")
        }
    }
}

fn format_vkr_key_ranges(slices: &[NodeTightBlocks]) -> Vec<String> {
    let mut split_bounds: Vec<&[u8]> = Vec::new();
    slices
        .iter()
        .map(|t| {
            if t.key_range_lo.is_none() && t.key_range_hi.is_none() {
                "full_blocks".to_string()
            } else {
                let lo = label_vkr_bound(&mut split_bounds, t.key_range_lo.as_deref(), true);
                let hi = label_vkr_bound(&mut split_bounds, t.key_range_hi.as_deref(), false);
                format!("[{lo}, {hi})")
            }
        })
        .collect()
}

struct ReclusterCustomFormatter<'a> {
    meta: &'a PhysicalPlanMeta,
    nodes: Vec<FormatTreeNode<String>>,
    child: Option<Box<dyn PhysicalFormat + 'a>>,
}

impl PhysicalFormat for ReclusterCustomFormatter<'_> {
    fn get_meta(&self) -> &PhysicalPlanMeta {
        self.meta
    }

    #[recursive::recursive]
    fn format(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        let mut children = self.nodes.clone();
        if let Some(child) = &self.child {
            children.push(child.dispatch(ctx)?);
        }
        Ok(FormatTreeNode::with_children(
            self.meta.name.clone(),
            children,
        ))
    }

    #[recursive::recursive]
    fn format_join(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        if let Some(child) = &self.child {
            return child.format_join(ctx);
        }
        Ok(FormatTreeNode::new(self.meta.name.clone()))
    }

    #[recursive::recursive]
    fn partial_format(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        if let Some(child) = &self.child {
            return child.partial_format(ctx);
        }
        Ok(FormatTreeNode::new(self.meta.name.clone()))
    }
}
