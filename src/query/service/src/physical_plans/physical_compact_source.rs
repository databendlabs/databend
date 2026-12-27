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
use std::sync::Arc;

use databend_common_ast::ast::FormatTreeNode;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::RemoteExpr;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline::sources::PrefetchAsyncSourcer;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::StreamContext;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::BlockCompactMutator;
use databend_common_storages_fuse::operations::CompactBlockPartInfo;
use databend_common_storages_fuse::operations::CompactIndexMerger;
use databend_common_storages_fuse::operations::CompactLazyPartInfo;
use databend_common_storages_fuse::operations::CompactSource as FuseCompactSource;
use databend_common_storages_fuse::operations::CompactTransform;
use databend_common_storages_fuse::operations::PlanOutcome;
use databend_common_storages_fuse::operations::TableMutationAggregator;
use databend_common_storages_fuse::operations::TransformCompactIndexJoin;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::TransformTtlFilter;
use databend_common_storages_fuse::operations::TtlDrop;
use databend_common_storages_fuse::operations::add_aggregate_state_reaggregate_transform;
use databend_common_storages_fuse::statistics::ColumnDefaults;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::interpreters::common::MaintenanceTtl;
use crate::interpreters::common::check_expected_table_id;
use crate::physical_plans::CommitSink;
use crate::physical_plans::CommitType;
use crate::physical_plans::Exchange;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::format::FormatContext;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanCast;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::sessions::TableContext;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextSettings;

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct CompactExplainInfo {
    pub touched_segments: usize,
    pub stopped_at_limit: bool,
    pub coordination: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct CompactSource {
    pub meta: PhysicalPlanMeta,
    pub parts: Partitions,
    pub table_info: TableInfo,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub ttl: Option<RemoteExpr<String>>,
    #[serde(default)]
    pub explain: CompactExplainInfo,
}

impl CompactSource {
    /// The blocks that the compaction in `plan` rewrites and their size. It is not known if
    /// the workers choose the blocks themselves.
    pub fn workload(plan: &PhysicalPlan) -> (usize, ProgressValues) {
        let mut blocks = 0;
        let mut total = ProgressValues::default();
        if let Some(source) = CompactSource::from_physical_plan(plan) {
            for part in &source.parts.partitions {
                let Ok(CompactBlockPartInfo::CompactTaskInfo(task)) =
                    CompactBlockPartInfo::from_part(part)
                else {
                    continue;
                };
                blocks += task.blocks.len();
                for block in &task.blocks {
                    total.rows += block.row_count as usize;
                    total.bytes += block.block_size as usize;
                }
            }
            return (blocks, total);
        }
        plan.children()
            .next()
            .map_or((blocks, total), Self::workload)
    }
}

#[typetag::serde]
impl IPhysicalPlan for CompactSource {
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
        PhysicalPlan::new(CompactSource {
            meta: self.meta.clone(),
            parts: self.parts.clone(),
            table_info: self.table_info.clone(),
            table_meta_timestamps: self.table_meta_timestamps,
            ttl: self.ttl.clone(),
            explain: self.explain.clone(),
        })
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        let is_lazy = self.parts.partitions_type() == PartInfoType::LazyLevel;
        let mut nodes = vec![
            FormatTreeNode::new(format!("table: {}", self.table_info.desc.replace('\'', ""))),
            FormatTreeNode::new(format!("mode: {}", if is_lazy { "lazy" } else { "eager" })),
        ];
        if is_lazy {
            nodes.push(FormatTreeNode::new(format!("units: {}", self.parts.len())));
        } else {
            let mut blocks = 0usize;
            let mut rows = 0usize;
            for part in &self.parts.partitions {
                if let Ok(CompactBlockPartInfo::CompactTaskInfo(task)) =
                    CompactBlockPartInfo::from_part(part)
                {
                    blocks += task.blocks.len();
                    rows += task
                        .blocks
                        .iter()
                        .map(|b| b.row_count as usize)
                        .sum::<usize>();
                }
            }
            nodes.push(FormatTreeNode::new(format!(
                "parts: {}, input_blocks: {}, rows: {}",
                self.parts.len(),
                blocks,
                rows
            )));
        }
        if self.explain.touched_segments > 0 {
            nodes.push(FormatTreeNode::new(format!(
                "touched_segments: {}, stopped_at_limit: {}",
                self.explain.touched_segments, self.explain.stopped_at_limit
            )));
        }
        nodes.push(FormatTreeNode::new(format!(
            "ttl_filter: {}",
            self.ttl.is_some()
        )));
        if !self.explain.coordination.is_empty() {
            nodes.push(FormatTreeNode::new(format!(
                "coordination: {}",
                self.explain.coordination
            )));
        }
        Ok(Box::new(CompactSourceFormatter {
            meta: &self.meta,
            nodes,
        }))
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let table = FuseTable::try_from_table(table.as_ref())?;

        if self.parts.is_empty() {
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }

        let is_lazy = self.parts.partitions_type() == PartInfoType::LazyLevel;
        let thresholds = table.get_block_thresholds();
        let cluster_key_info = table.cluster_key_info();
        let partition_key_count = table.partition_key_count();
        let partition_key_id = table.partition_key_id();
        let virtual_column_layout_policy = table.virtual_column_layout_policy();
        let mut max_threads = builder.settings.get_max_threads()? as usize;

        if is_lazy {
            let query_ctx = builder.ctx.clone();
            let dal = table.get_operator();
            let column_defaults =
                Arc::new(ColumnDefaults::new(builder.ctx.clone(), table.schema()));
            let ttl = self
                .ttl
                .as_ref()
                .map(|ttl| {
                    TtlDrop::try_create(builder.ctx.get_function_context()?, ttl, table.schema())
                        .map(Arc::new)
                })
                .transpose()?;

            let lazy_parts = self
                .parts
                .partitions
                .iter()
                .map(|v| {
                    v.as_any()
                        .downcast_ref::<CompactLazyPartInfo>()
                        .unwrap()
                        .clone()
                })
                .collect::<Vec<_>>();

            builder.main_pipeline.set_on_init(move || {
                let ctx = query_ctx.clone();
                let partitions =
                    Runtime::with_worker_threads(2, Some("build_compact_tasks".to_string()))?
                        .block_on(async move {
                            let partitions = BlockCompactMutator::build_compact_tasks(
                                ctx.clone(),
                                dal.clone(),
                                cluster_key_info,
                                partition_key_count,
                                partition_key_id,
                                thresholds,
                                virtual_column_layout_policy,
                                lazy_parts,
                                column_defaults,
                                ttl,
                            )
                            .await?;

                            Result::<_>::Ok(partitions)
                        })?;

                let partitions = Partitions::create(PartitionsShuffleKind::Mod, partitions);
                query_ctx.set_partitions(partitions)?;
                Ok(())
            });
        } else {
            max_threads = max_threads.min(self.parts.len()).max(1);
            builder.ctx.set_partitions(self.parts.clone())?;
        }

        let block_reader = table.create_block_reader(
            builder.ctx.clone(),
            Projection::Columns(table.all_column_indices()),
            CachePolicy::READ_ONLY,
        )?;
        let stream_ctx = if table.change_tracking_enabled() {
            Some(StreamContext::try_create(
                builder.ctx.get_function_context()?,
                table.schema_with_stream(),
                table.get_table_info().ident.seq,
                false,
                false,
            )?)
        } else {
            None
        };
        // Add source pipe.
        builder.main_pipeline.add_source(
            |output| {
                let source =
                    FuseCompactSource::create(builder.ctx.clone(), block_reader.clone(), 1);
                PrefetchAsyncSourcer::create(builder.ctx.get_scan_progress(), output, source)
            },
            max_threads,
        )?;
        let storage_format = table.get_storage_format();
        let ttl_filter = self
            .ttl
            .as_ref()
            .map(|ttl| {
                TransformTtlFilter::try_create(
                    builder.ctx.get_function_context()?,
                    ttl,
                    &block_reader.schema(),
                )
            })
            .transpose()?;
        let ttl_deleted_rows = ttl_filter.as_ref().map(TransformTtlFilter::deleted_rows);
        builder.main_pipeline.add_block_meta_transformer(|| {
            CompactTransform::create(
                builder.ctx.clone(),
                block_reader.clone(),
                storage_format,
                stream_ctx.clone(),
                ttl_filter.clone(),
            )
        });
        let reaggregates = add_aggregate_state_reaggregate_transform(
            &mut builder.main_pipeline,
            table.engine(),
            table.schema().as_ref(),
        )?;

        // Re-aggregation merges rows, so the outputs have no lineage and index them again.
        let index_merger = if reaggregates {
            None
        } else {
            CompactIndexMerger::try_create(
                builder.ctx.clone(),
                table,
                self.table_meta_timestamps,
                max_threads,
            )?
        };
        let cluster_stats_gen = table.cluster_gen_for_compact(
            builder.ctx.clone(),
            &mut builder.main_pipeline,
            thresholds,
            index_merger.clone(),
        )?;
        // Any free serializer can take the next block, even from the same task.
        builder.main_pipeline.resize(max_threads, true)?;
        builder.main_pipeline.add_transform(|input, output| {
            let proc = TransformSerializeBlock::try_create(
                builder.ctx.clone(),
                input,
                output,
                table,
                cluster_stats_gen.clone(),
                MutationKind::Compact,
                self.table_meta_timestamps,
            )?;
            proc.with_upstream_deleted_rows(ttl_deleted_rows.clone())
                .into_processor()
        })?;
        if index_merger.is_some() {
            builder.main_pipeline.try_resize(1)?;
            builder
                .main_pipeline
                .add_accumulating_transformer(TransformCompactIndexJoin::default);
        }

        if is_lazy {
            builder.main_pipeline.try_resize(1)?;
            builder
                .main_pipeline
                .add_async_accumulating_transformer(|| {
                    TableMutationAggregator::create(
                        table,
                        builder.ctx.clone(),
                        vec![],
                        vec![],
                        vec![],
                        Default::default(),
                        MutationKind::Compact,
                        self.table_meta_timestamps,
                    )
                });
        }
        Ok(())
    }
}

impl PhysicalPlanBuilder {
    pub async fn build_compact_block(
        &mut self,
        compact_block: &databend_common_sql::plans::OptimizeCompactBlock,
    ) -> Result<PhysicalPlan> {
        let Some((physical_plan, _)) =
            build_compact_block_plan(&self.ctx, compact_block, &std::collections::HashSet::new())
                .await?
                .plan
        else {
            return Err(ErrorCode::NoNeedToCompact(format!(
                "No need to do compact for '{}'.'{}'",
                compact_block.database, compact_block.table
            )));
        };
        Ok(physical_plan)
    }
}

pub(crate) async fn build_compact_block_plan(
    ctx: &Arc<dyn TableContext>,
    compact_block: &databend_common_sql::plans::OptimizeCompactBlock,
    claimed_segments: &std::collections::HashSet<String>,
) -> Result<
    PlanOutcome<(
        PhysicalPlan,
        databend_common_storages_fuse::operations::CompactBlocksPlan,
    )>,
> {
    let databend_common_sql::plans::OptimizeCompactBlock {
        catalog,
        database,
        table,
        expected_table_id,
        limit,
    } = compact_block;

    let tenant = ctx.get_tenant();
    let catalog = ctx.get_catalog(catalog).await?;
    let tbl = catalog.get_table(&tenant, database, table).await?;
    check_expected_table_id(tbl.get_id(), *expected_table_id)?;
    tbl.check_mutable_for_maintenance()?;
    let fuse_table = FuseTable::try_from_table(tbl.as_ref()).map_err(|_| {
        ErrorCode::Unimplemented(format!(
            "The 'compact_blocks' operation is not supported for the table '{}'. Table engine: '{}'.",
            tbl.name(),
            tbl.engine(),
        ))
    })?;

    let table_info = tbl.get_table_info().clone();
    let ttl = MaintenanceTtl::bind(ctx, &tbl);
    let outcome = fuse_table
        .compact_blocks(
            ctx.clone(),
            limit.clone(),
            ttl.as_ref().map(|ttl| ttl.drop.clone()),
            claimed_segments,
        )
        .await?;
    let Some(compact_plan) = outcome.plan else {
        return Ok(PlanOutcome::empty(outcome.skipped_claimed));
    };

    let table_meta_timestamps =
        ctx.get_table_meta_timestamps(tbl.as_ref(), Some(compact_plan.base_snapshot.clone()))?;

    let claims_enabled =
        !tbl.is_temp() && ctx.get_settings().get_enable_table_lock().unwrap_or(false);
    let coordination = if claims_enabled {
        format!(
            "segment_claims (max_segments_per_round: {})",
            MAX_SEGMENT_LOCATIONS_PER_CLAIM / 2
        )
    } else {
        "none".to_string()
    };
    let explain = CompactExplainInfo {
        touched_segments: compact_plan.touched_segments.len(),
        stopped_at_limit: compact_plan.stats.stopped_at_limit,
        coordination,
    };

    let merge_meta = compact_plan.partitions.partitions_type() == PartInfoType::LazyLevel;
    let mut root: PhysicalPlan = PhysicalPlan::new(CompactSource {
        parts: compact_plan.partitions.clone(),
        table_info: table_info.clone(),
        table_meta_timestamps,
        ttl: ttl.as_ref().map(|ttl| ttl.predicate.clone()),
        explain,
        meta: PhysicalPlanMeta::new("CompactSource"),
    });

    let is_distributed = !ctx.get_cluster().is_empty();
    if is_distributed {
        root = PhysicalPlan::new(Exchange {
            input: root,
            kind: FragmentKind::Merge,
            keys: vec![],
            allow_adjust_parallelism: true,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });
    }

    root = PhysicalPlan::new(CommitSink {
        input: root,
        table_info,
        snapshot: Some(compact_plan.base_snapshot.clone()),
        commit_type: CommitType::Mutation {
            kind: MutationKind::Compact,
            merge_meta,
        },
        update_stream_meta: vec![],
        recluster_info: None,
        table_meta_timestamps,
        meta: PhysicalPlanMeta::new("CommitSink"),
        expected_ttl: ttl.map(|ttl| ttl.binding.definition),
    });

    root.adjust_plan_id(&mut 0);
    Ok(PlanOutcome::planned(
        (root, compact_plan),
        outcome.skipped_claimed,
    ))
}

struct CompactSourceFormatter<'a> {
    meta: &'a PhysicalPlanMeta,
    nodes: Vec<FormatTreeNode<String>>,
}

impl PhysicalFormat for CompactSourceFormatter<'_> {
    fn get_meta(&self) -> &PhysicalPlanMeta {
        self.meta
    }

    fn format(&self, _ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        Ok(FormatTreeNode::with_children(
            self.meta.name.clone(),
            self.nodes.clone(),
        ))
    }

    fn format_join(&self, _ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        Ok(FormatTreeNode::new(self.meta.name.clone()))
    }

    fn partial_format(&self, _ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        Ok(FormatTreeNode::new(self.meta.name.clone()))
    }
}
