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

//! Shared pipeline assembly helpers for Linear (`Recluster`) and Range (`ReclusterRangeSink`)
//! lineage gather, block serialization, and streaming inverted-index merge.

use std::sync::Arc;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::ReclusterIndexMergeState;
use databend_common_storages_fuse::operations::TransformReclusterIndexMerge;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use super::sizing::compute_lineage_memory_budget;
use super::sizing::recommended_lineage_serializers;
use super::source::build_recluster_lineage_pipeline;
use super::source::lineage_key_fields;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

/// Returns true if any input block in `parts` lacks a `STORED` column's physical data.
pub fn has_unmaterialized_stored_column(schema: &TableSchema, parts: &Partitions) -> bool {
    let leaves = databend_common_storages_fuse::operations::stored_leaf_column_ids(schema);
    !leaves.is_empty()
        && parts.partitions.iter().any(|p| {
            FuseBlockPartInfo::from_part(p).is_ok_and(|p| {
                let files = p.data_files();
                leaves
                    .iter()
                    .any(|id| !files.iter().any(|f| f.col_metas.contains_key(id)))
            })
        })
}

/// Returns projected key column indices when `table` + `parts` + `stats_gen` are eligible for
/// key-first streaming lineage gather.
pub fn resolve_lineage_key_fields(
    table: &FuseTable,
    parts: &Partitions,
    stats_gen: &ClusterStatsGenerator,
) -> Option<Vec<usize>> {
    if !matches!(table.get_storage_format(), FuseStorageFormat::Parquet)
        || table.change_tracking_enabled()
        || is_materialized_view_engine(table.engine())
        || table.schema().fields().iter().any(|f| {
            matches!(f.data_type(), TableDataType::AggregateState { .. })
                || matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_)))
        })
        || has_unmaterialized_stored_column(table.schema().as_ref(), parts)
    {
        return None;
    }
    lineage_key_fields(stats_gen, table.schema().fields().len())
}

/// Computes the per-task lineage memory budget from live process/query memory limits.
pub fn current_lineage_memory_budget(ctx: &QueryContext, active_tasks: usize) -> Result<usize> {
    let max_mem = GLOBAL_MEM_STAT.get_limit().max(0) as usize;
    let used_mem = GLOBAL_MEM_STAT.get_memory_usage();
    let query_mem = ctx.get_settings().get_max_memory_usage()? as usize;
    Ok(compute_lineage_memory_budget(
        max_mem,
        used_mem,
        query_mem,
        50,
        active_tasks,
    ))
}

/// Sizes bounded serializer fan-out and mounts [`build_recluster_lineage_pipeline`] onto `pipeline`.
#[allow(clippy::too_many_arguments)]
pub fn mount_recluster_lineage_source(
    ctx: Arc<QueryContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    parts: &Partitions,
    total_bytes: usize,
    total_compressed: usize,
    stats_gen: &ClusterStatsGenerator,
    key_fields: Vec<usize>,
    thresholds: BlockThresholds,
    bytes_per_output_block: usize,
    max_threads: usize,
    max_io_requests: usize,
    lineage_budget: usize,
    has_virtual_columns: bool,
    index_merge: Option<Arc<ReclusterIndexMergeState>>,
) -> Result<()> {
    let rebuilds_inverted = index_merge.is_none()
        && table
            .get_table_info()
            .meta
            .indexes
            .values()
            .any(|idx| matches!(idx.index_type, TableIndexType::Inverted) && idx.sync_creation);
    let num_serializers = recommended_lineage_serializers(
        lineage_budget,
        bytes_per_output_block,
        max_threads,
        has_virtual_columns,
        rebuilds_inverted,
    );
    let enable_fixed_rows = ctx.get_settings().get_enable_fixed_rows_sort()?;
    build_recluster_lineage_pipeline(
        ctx,
        pipeline,
        table,
        parts,
        total_bytes,
        total_compressed,
        stats_gen,
        key_fields,
        thresholds,
        enable_fixed_rows,
        max_threads,
        max_io_requests,
        num_serializers,
        lineage_budget,
        index_merge,
    )
}

/// Appends the shared `TransformSerializeBlock` (with optional `VirtualColumnLayout`) and
/// optional `TransformReclusterIndexMerge` tail onto `pipeline`.
pub fn append_recluster_serialize_and_index_merge(
    ctx: Arc<QueryContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    stats_gen: ClusterStatsGenerator,
    virtual_column_layout: Option<VirtualColumnLayout>,
    table_meta_timestamps: TableMetaTimestamps,
    index_merge: Option<Arc<ReclusterIndexMergeState>>,
) -> Result<()> {
    pipeline.add_transform(move |inp, out| {
        match &virtual_column_layout {
            Some(layout) => TransformSerializeBlock::try_create_with_virtual_layout(
                ctx.clone(),
                inp,
                out,
                table,
                stats_gen.clone(),
                MutationKind::Recluster,
                Arc::new(layout.clone()),
                table_meta_timestamps,
            )?,
            None => TransformSerializeBlock::try_create(
                ctx.clone(),
                inp,
                out,
                table,
                stats_gen.clone(),
                MutationKind::Recluster,
                table_meta_timestamps,
            )?,
        }
        .into_processor()
    })?;
    if let Some(index_merge) = index_merge {
        pipeline.try_resize(1)?;
        pipeline.add_accumulating_transformer(move || {
            TransformReclusterIndexMerge::new(index_merge.clone())
        });
    }
    Ok(())
}
