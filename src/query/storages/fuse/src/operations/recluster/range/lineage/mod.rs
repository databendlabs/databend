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

//! Key-first streaming lineage gather for ordered Parquet recluster waves
//! (including Virtual Key-Range `[lo, hi)` multi-node slicing and dead-page skipping).

mod cutter;
mod plan;
mod source;

use std::sync::Arc;

use databend_common_catalog::plan::Partitions;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_pipeline::core::Pipeline;
pub use plan::RECLUSTER_LINEAGE_FALLBACK;
pub use source::LineageKeyRange;
pub use source::build_recluster_lineage_pipeline;
pub use source::lineage_key_fields;

use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::operations::TransformTtlFilter;
use crate::operations::recluster::base::ReclusterIndexMergeState;
use crate::operations::recluster::base::recommended_recluster_serializers;
use crate::operations::recluster::base::table_has_sync_inverted_index;
use crate::operations::stored_leaf_column_ids;
use crate::statistics::ClusterStatsGenerator;

/// Returns true if any input block in `parts` lacks a `STORED` column's physical data.
pub fn has_unmaterialized_stored_column(schema: &TableSchema, parts: &Partitions) -> bool {
    let leaves = stored_leaf_column_ids(schema);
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

/// Sizes bounded serializer fan-out and mounts [`build_recluster_lineage_pipeline`] onto `pipeline`.
#[allow(clippy::too_many_arguments)]
pub fn mount_recluster_lineage_source(
    ctx: Arc<dyn TableContext>,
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
    ttl: Option<TransformTtlFilter>,
    key_range: Option<LineageKeyRange>,
) -> Result<()> {
    let rebuilds_inverted = index_merge.is_none() && table_has_sync_inverted_index(table);
    let effective_budget = lineage_budget.max(1);
    let num_serializers = recommended_recluster_serializers(
        effective_budget,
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
        effective_budget,
        index_merge,
        ttl,
        key_range,
    )
}
