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
use std::sync::atomic::AtomicU64;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::ReclusterIndexMergeInputs;
use databend_common_storages_fuse::operations::ReclusterIndexMergeState;
use databend_common_storages_fuse::operations::TransformReclusterIndexMerge;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::TransformTtlFilter;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_index::estimate_index_merge_writer_bytes;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use super::sizing::LineageAdmission;
use super::sizing::LineageIndexMergeCost;
use super::sizing::compute_lineage_memory_budget;
use super::sizing::estimate_sort_key_working_bytes;
use super::sizing::evaluate_linear_lineage_admission;
use super::sizing::min_stored_column_bytes_per_row;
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
    let settings = ctx.get_settings();
    let global_max = GLOBAL_MEM_STAT.get_limit().max(0) as usize;
    let session_max = settings.get_max_memory_usage()? as usize;
    let max_mem = match (global_max > 0, session_max > 0) {
        (true, true) => global_max.min(session_max),
        (true, false) => global_max,
        (false, true) => session_max,
        (false, false) => 0,
    };
    let used_mem = GLOBAL_MEM_STAT.get_memory_usage();
    let query_mem = settings.get_max_query_memory_usage()? as usize;
    Ok(compute_lineage_memory_budget(
        max_mem,
        used_mem,
        query_mem,
        50,
        active_tasks,
    ))
}

/// Computes resident source-index and live `OutputWriter` memory requirements for `inputs`.
pub fn compute_lineage_index_merge_cost(
    inputs: &ReclusterIndexMergeInputs,
    inverted_index_sources: &[Vec<BlockIndexMeta>],
    total_rows: usize,
    total_bytes: usize,
    rows_per_output_block: usize,
    bytes_per_output_block: usize,
    max_live_writer_bytes: usize,
) -> LineageIndexMergeCost {
    let raw_resident = inputs.max_single_index_source_bytes(inverted_index_sources);
    let resident_source_bytes = usize::try_from(raw_resident).unwrap_or(usize::MAX);
    let est_outputs = total_rows
        .div_ceil(rows_per_output_block.max(1))
        .max(total_bytes.div_ceil(bytes_per_output_block.max(1)))
        .max(1);
    let writer_bytes =
        estimate_index_merge_writer_bytes(est_outputs, raw_resident).min(max_live_writer_bytes);
    LineageIndexMergeCost {
        resident_source_bytes,
        writer_bytes,
    }
}

fn table_has_sync_inverted_index(table: &FuseTable) -> bool {
    table
        .get_table_info()
        .meta
        .indexes
        .values()
        .any(|idx| matches!(idx.index_type, TableIndexType::Inverted) && idx.sync_creation)
}

/// Evaluates whether all input runs satisfy `u32` lineage bounds and whether Linear lineage gather
/// and optional streaming inverted-index merge fit within `lineage_budget` (accounting for stored,
/// evaluated, and encoded keys, multi-leaf whole-field decode residency, single-leaf page overshoot
/// across overlapping active runs, and resident source-index and writer memory).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_lineage_working_set(
    table: &FuseTable,
    parts: &Partitions,
    overlap_depth: usize,
    total_rows: usize,
    total_bytes: usize,
    total_compressed: usize,
    key_fields: &[usize],
    stats_gen: &ClusterStatsGenerator,
    enable_fixed_rows: bool,
    ttl: Option<&TransformTtlFilter>,
    bytes_per_output_block: usize,
    has_virtual_columns: bool,
    index_merge_cost: Option<LineageIndexMergeCost>,
    lineage_budget: usize,
) -> LineageAdmission {
    let reject = LineageAdmission {
        allow_lineage: false,
        allow_index_merge: false,
        runtime_hub_budget: lineage_budget,
    };
    if u32::try_from(parts.len()).is_err() {
        return reject;
    }
    let schema = table.schema();
    let mut projected_fields = key_fields.to_vec();
    if let Some(ttl) = ttl {
        projected_fields.extend(ttl.fields());
        projected_fields.sort_unstable();
        projected_fields.dedup();
    }
    let mut stored_per_row_floor = 0usize;
    let mut key_leaf_ids = std::collections::HashSet::new();
    for &idx in &projected_fields {
        let Some(field) = schema.fields().get(idx) else {
            return reject;
        };
        stored_per_row_floor = stored_per_row_floor.saturating_add(
            min_stored_column_bytes_per_row(&DataType::from(field.data_type())),
        );
        key_leaf_ids.extend(field.leaf_column_ids());
    }
    let mut whole_field_leaf_ids = std::collections::HashSet::new();
    let mut single_non_key_leaf_ids = std::collections::HashSet::new();
    for (idx, field) in schema.fields().iter().enumerate() {
        if projected_fields.binary_search(&idx).is_ok() {
            continue;
        }
        let leaves = field.leaf_column_ids();
        if leaves.len() > 1 {
            whole_field_leaf_ids.extend(leaves);
        } else {
            single_non_key_leaf_ids.extend(leaves);
        }
    }

    let mut key_compressed = 0u128;
    let mut meta_compressed = 0u128;
    let mut per_run_raw: Vec<(u128, Vec<u128>)> = Vec::with_capacity(parts.len());
    for part_ptr in &parts.partitions {
        let Ok(part) = FuseBlockPartInfo::from_part(part_ptr) else {
            return reject;
        };
        if u32::try_from(part.nums_rows).is_err() {
            return reject;
        }
        let mut whole_comp = 0u128;
        let mut single_comps = Vec::new();
        for file in part.data_files() {
            for (col_id, meta) in file.col_metas {
                let len = meta.offset_length().1 as u128;
                meta_compressed += len;
                if key_leaf_ids.contains(col_id) {
                    key_compressed += len;
                } else if whole_field_leaf_ids.contains(col_id) {
                    whole_comp += len;
                } else if single_non_key_leaf_ids.contains(col_id) {
                    single_comps.push(len);
                }
            }
        }
        if part.nums_rows > 0 {
            per_run_raw.push((whole_comp, single_comps));
        }
    }
    let denom = meta_compressed.max(total_compressed as u128).max(1);
    let uncomp = |comp: u128| -> usize {
        usize::try_from(comp.saturating_mul(total_bytes as u128).div_ceil(denom))
            .unwrap_or(usize::MAX)
    };
    let proportional_key_bytes = key_compressed
        .saturating_mul(total_bytes as u128)
        .checked_div(denom)
        .map_or(total_bytes, |b| usize::try_from(b).unwrap_or(usize::MAX));
    let stored_key_bytes =
        proportional_key_bytes.max(total_rows.saturating_mul(stored_per_row_floor));

    let exp_ratio =
        usize::try_from((total_bytes as u128).div_ceil(denom)).unwrap_or(usize::MAX / (1 << 20));
    let col_cap = (8usize << 20).max(exp_ratio.saturating_mul(1 << 20));
    let mut run_overs: Vec<usize> = per_run_raw
        .into_iter()
        .map(|(whole_comp, single_comps)| {
            single_comps.into_iter().fold(uncomp(whole_comp), |acc, c| {
                acc.saturating_add(uncomp(c).min(col_cap))
            })
        })
        .collect();
    run_overs.sort_unstable_by(|a, b| b.cmp(a));
    let decode_residency_bytes = if run_overs.is_empty() {
        0
    } else {
        let eff_overlap = if overlap_depth > 0 {
            overlap_depth.min(run_overs.len())
        } else {
            run_overs.len()
        };
        let active_runs = eff_overlap.saturating_mul(2).max(1).min(run_overs.len());
        run_overs[..active_runs]
            .iter()
            .copied()
            .fold(0usize, usize::saturating_add)
    };

    let sort_descs = stats_gen.sort_descs();
    let Some((eval_key_bytes, encoded_key_bytes)) = estimate_sort_key_working_bytes(
        total_rows,
        stored_key_bytes,
        schema.fields().len(),
        &stats_gen.out_fields,
        &sort_descs,
        enable_fixed_rows,
        ttl.is_some(),
    ) else {
        return reject;
    };
    evaluate_linear_lineage_admission(
        total_rows,
        total_bytes,
        stored_key_bytes,
        eval_key_bytes,
        encoded_key_bytes,
        decode_residency_bytes,
        bytes_per_output_block,
        has_virtual_columns,
        table_has_sync_inverted_index(table),
        index_merge_cost,
        lineage_budget,
    )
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
    ttl: Option<TransformTtlFilter>,
) -> Result<()> {
    let rebuilds_inverted = index_merge.is_none() && table_has_sync_inverted_index(table);
    let effective_budget = lineage_budget.max(1);
    let num_serializers = recommended_lineage_serializers(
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
    )
}

/// Appends the shared `TransformSerializeBlock` (with optional `VirtualColumnLayout` and
/// `upstream_deleted_rows`) and optional `TransformReclusterIndexMerge` tail onto `pipeline`.
#[allow(clippy::too_many_arguments)]
pub fn append_recluster_serialize_and_index_merge(
    ctx: Arc<QueryContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    stats_gen: ClusterStatsGenerator,
    virtual_column_layout: Option<VirtualColumnLayout>,
    table_meta_timestamps: TableMetaTimestamps,
    index_merge: Option<Arc<ReclusterIndexMergeState>>,
    upstream_deleted_rows: Option<Arc<AtomicU64>>,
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
        .with_upstream_deleted_rows(upstream_deleted_rows.clone())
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
