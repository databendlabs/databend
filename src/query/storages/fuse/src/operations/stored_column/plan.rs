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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::ORIGIN_VERSION_COLUMN_ID;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_sql::bind_normalized_key_exprs;
use databend_common_sql::parse_cluster_keys;
use databend_common_sql::plans::RefreshSelection;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableSnapshot;

use crate::FuseTable;
use crate::io::SegmentsIO;
use crate::operations::BlockMetaIndex;
use crate::operations::stored_column::meta::PlannedStoredColumnRefresh;
use crate::operations::stored_column::meta::StoredColumnRefreshPartInfo;
use crate::pruning::BlockPruner;
use crate::pruning::SegmentLocation;
use crate::pruning::SegmentPruner;

/// Once a split block already has this many column-group files (group 0 base file plus
/// secondary `_cg/` files), refreshing another stored column automatically coalesces the
/// secondary `_cg/` groups (`column_groups[1..]`) into the newly written `_cg/` file,
/// keeping per-block file count bounded (`<= 4`) without ever rewriting group 0.
const MAX_COLUMN_GROUPS_BEFORE_COALESCE: usize = 4;

/// Resolves target `STORED` computed columns on `schema`.
///
/// Empty `columns` selects all `STORED` computed columns; explicit names are validated to
/// exist and be `STORED` computed columns.
pub fn resolve_stored_columns(schema: &TableSchema, columns: &[String]) -> Result<Vec<TableField>> {
    if columns.is_empty() {
        return Ok(schema
            .fields()
            .iter()
            .filter(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
            .cloned()
            .collect());
    }

    let mut seen = HashSet::with_capacity(columns.len());
    let mut resolved = Vec::with_capacity(columns.len());
    for name in columns {
        let field = schema
            .field_with_name(name)
            .map_err(|_| ErrorCode::UnknownColumn(format!("Column '{name}' does not exist")))?;
        if !matches!(field.computed_expr(), Some(ComputedExpr::Stored(_))) {
            return Err(ErrorCode::BadArguments(format!(
                "Column '{}' is not a stored computed column",
                field.name()
            )));
        }
        if seen.insert(field.column_id()) {
            resolved.push(field.clone());
        }
    }
    Ok(resolved)
}

/// Checks whether any block in `snapshot` is missing the physical data of `field`.
pub async fn count_unmaterialized_blocks(
    ctx: &Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    snapshot: &TableSnapshot,
    field: &TableField,
) -> Result<u64> {
    if snapshot.segments.is_empty() || snapshot.summary.block_count == 0 {
        return Ok(0);
    }
    let leaf_ids = field.leaf_column_ids();
    // Summary `col_stats` retains a column only when every block in every segment has stats for it.
    if leaf_ids
        .iter()
        .all(|id| snapshot.summary.col_stats.contains_key(id))
    {
        return Ok(0);
    }

    let segments_io =
        SegmentsIO::create(ctx.clone(), fuse_table.get_operator(), fuse_table.schema());
    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let mut missing = 0u64;
    for chunk in snapshot.segments.chunks(max_threads * 4) {
        let segments = segments_io
            .read_segments::<Arc<CompactSegmentInfo>>(chunk, CachePolicy::READ_ONLY)
            .await?;
        for seg in segments {
            let blocks = seg?.block_metas()?;
            for block in &blocks {
                if !block_has_field(block, &leaf_ids) {
                    missing += 1;
                }
            }
        }
    }
    Ok(missing)
}

/// Plans a distributed `REFRESH STORED COLUMN` operation.
///
/// Segments are scanned newest-first (matching Fuse snapshot order where appended segments sit
/// at the front), and blocks within each segment are scanned newest-first so `LIMIT` naturally
/// prioritizes hot recent data.
#[allow(clippy::too_many_arguments)]
pub async fn plan_refresh_stored_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    columns: &[String],
    push_down: Option<PushDownInfo>,
    location_selection: Option<RefreshSelection>,
    limit: Option<u64>,
    overwrite: bool,
) -> Result<Option<PlannedStoredColumnRefresh>> {
    if !fuse_table.storage_format_as_parquet() || fuse_table.is_column_oriented() {
        return Err(ErrorCode::Unimplemented(
            "REFRESH STORED COLUMN is only supported on Parquet Fuse tables",
        ));
    }

    let table_schema = fuse_table.schema_with_stream();
    let change_tracking = fuse_table.change_tracking_enabled();
    let target_fields = resolve_stored_columns(&table_schema, columns)?;
    if target_fields.is_empty() {
        return Ok(None);
    }

    let partition_key_col_ids = collect_partition_key_col_ids(&ctx, fuse_table, &table_schema)?;
    let cluster_key_col_ids = collect_cluster_key_col_ids(&ctx, fuse_table, &table_schema)?;
    let current_cluster_key_id = fuse_table.cluster_key_id();

    let user_limit = match limit {
        Some(0) => return Ok(None),
        Some(n) => usize::try_from(n).unwrap_or(usize::MAX),
        None => usize::MAX,
    };

    let Some(snapshot) = fuse_table.read_table_snapshot().await? else {
        return Ok(None);
    };
    if snapshot.segments.is_empty() {
        return Ok(None);
    }

    let table_meta_timestamps =
        ctx.get_table_meta_timestamps(fuse_table, Some(snapshot.clone()))?;
    let expected_stored_columns: Vec<(ColumnId, String)> = target_fields
        .iter()
        .map(|f| {
            let expr = match f.computed_expr() {
                Some(ComputedExpr::Stored(sql)) => sql.clone(),
                _ => unreachable!("resolved stored columns always have ComputedExpr::Stored"),
            };
            (f.column_id(), expr)
        })
        .collect();

    // Candidate segment list, narrowed immediately if `WHERE segment_location = '...'` was given.
    let mut segment_locations: Vec<(usize, Location)> =
        snapshot.segments.iter().cloned().enumerate().collect();
    if let Some(RefreshSelection::SegmentLocation(loc)) = &location_selection {
        segment_locations.retain(|(_, seg_loc)| seg_loc.0 == *loc);
        if segment_locations.is_empty() {
            return Err(ErrorCode::BadArguments(format!(
                "segment_location '{loc}' not found"
            )));
        }
    }

    let pruners = if let Some(push_down) = push_down {
        let pruner = fuse_table.build_fuse_pruner(
            ctx.clone(),
            Some(push_down),
            fuse_table.schema_with_stream(),
            fuse_table.get_operator(),
        )?;
        let segment_pruner = SegmentPruner::create(
            pruner.pruning_ctx.clone(),
            pruner.table_schema.clone(),
            Default::default(),
        )?;
        let block_pruner = BlockPruner::create(pruner.pruning_ctx.clone())?;
        Some((segment_pruner, block_pruner))
    } else {
        None
    };

    let snapshot_loc = fuse_table
        .meta_location_generator()
        .gen_snapshot_location(&snapshot.snapshot_id, snapshot.format_version)?;
    let segments_io =
        SegmentsIO::create(ctx.clone(), fuse_table.get_operator(), table_schema.clone());

    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let chunk_size = if user_limit < usize::MAX {
        user_limit.div_ceil(8).clamp(1, max_threads)
    } else {
        max_threads.saturating_mul(2).max(1)
    };

    let mut parts = Vec::new();
    let mut matched_block_location = false;
    let block_filter = match &location_selection {
        Some(RefreshSelection::BlockLocation(loc)) => Some(loc.as_str()),
        _ => None,
    };

    for seg_chunk in segment_locations.chunks(chunk_size) {
        ctx.check_aborting()
            .map_err(|e| e.with_context("planning REFRESH STORED COLUMN"))?;

        let loaded_segments: Vec<(SegmentLocation, Arc<CompactSegmentInfo>)> =
            if let Some((segment_pruner, _)) = &pruners {
                let locs = seg_chunk
                    .iter()
                    .map(|(segment_idx, location)| SegmentLocation {
                        segment_idx: *segment_idx,
                        location: location.clone(),
                        snapshot_loc: Some(snapshot_loc.clone()),
                    })
                    .collect();
                segment_pruner.pruning(locs).await?
            } else {
                let raw_locs: Vec<Location> =
                    seg_chunk.iter().map(|(_, loc)| loc.clone()).collect();
                let segs = segments_io
                    .read_segments::<Arc<CompactSegmentInfo>>(&raw_locs, CachePolicy::READ_ONLY)
                    .await?;
                seg_chunk
                    .iter()
                    .zip(segs)
                    .map(|((segment_idx, location), seg)| {
                        Ok((
                            SegmentLocation {
                                segment_idx: *segment_idx,
                                location: location.clone(),
                                snapshot_loc: Some(snapshot_loc.clone()),
                            },
                            seg?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?
            };

        for (seg_loc, compact_segment) in loaded_segments {
            let block_metas = Arc::new(compact_segment.block_metas()?);
            let mut candidate_blocks: Vec<(usize, Arc<BlockMeta>)> =
                if let Some((_, block_pruner)) = &pruners {
                    block_pruner
                        .pruning(seg_loc.clone(), block_metas, None)
                        .await?
                        .into_iter()
                        .map(|(idx, bm)| (idx.block_idx, bm))
                        .collect()
                } else {
                    block_metas.iter().cloned().enumerate().collect()
                };

            // Process newest blocks within each segment first.
            candidate_blocks.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));

            for (block_idx, block_meta) in candidate_blocks {
                if let Some(target_loc) = block_filter {
                    let matches = block_meta.location.0 == target_loc
                        || block_meta
                            .data_files()
                            .iter()
                            .any(|f| f.location == target_loc);
                    if !matches {
                        continue;
                    }
                    matched_block_location = true;
                }

                let target_ids: Vec<ColumnId> = target_fields
                    .iter()
                    .filter(|f| overwrite || !block_has_field(&block_meta, &f.leaf_column_ids()))
                    .map(|f| f.column_id())
                    .collect();
                if target_ids.is_empty() {
                    continue;
                }

                if let Some(&col_id) = target_ids
                    .iter()
                    .find(|id| partition_key_col_ids.contains(id))
                {
                    let name = column_name(&table_schema, col_id);
                    return Err(ErrorCode::Unimplemented(format!(
                        "REFRESH STORED COLUMN cannot rewrite PARTITION BY column '{name}' in place"
                    )));
                }
                if let Some(&col_id) = target_ids
                    .iter()
                    .find(|id| cluster_key_col_ids.contains(id))
                    && (overwrite
                        || block_meta
                            .cluster_stats
                            .as_ref()
                            .is_some_and(|cs| current_cluster_key_id == Some(cs.cluster_key_id)))
                {
                    let name = column_name(&table_schema, col_id);
                    return Err(ErrorCode::Unimplemented(format!(
                        "REFRESH STORED COLUMN cannot rewrite CLUSTER BY column '{name}' in place"
                    )));
                }

                let coalesce_ids =
                    compute_coalesce_column_ids(&table_schema, &block_meta, &target_ids);
                let materialize_stream_origin =
                    change_tracking && needs_stream_origin_materialization(&block_meta);
                let record_logical_update = overwrite && change_tracking;
                parts.push(StoredColumnRefreshPartInfo::create(
                    BlockMetaIndex {
                        segment_idx: seg_loc.segment_idx,
                        block_idx,
                    },
                    block_meta,
                    target_ids,
                    coalesce_ids,
                    materialize_stream_origin,
                    record_logical_update,
                ));

                if parts.len() >= user_limit {
                    break;
                }
            }

            if parts.len() >= user_limit {
                break;
            }
        }

        if parts.len() >= user_limit {
            break;
        }
    }

    if let Some(target_loc) = block_filter
        && !matched_block_location
    {
        return Err(ErrorCode::BadArguments(format!(
            "block_location '{target_loc}' not found"
        )));
    }

    if parts.is_empty() {
        return Ok(None);
    }

    Ok(Some(PlannedStoredColumnRefresh {
        snapshot,
        parts: Partitions::create(PartitionsShuffleKind::Mod, parts),
        expected_stored_columns,
        table_meta_timestamps,
    }))
}

#[inline]
fn block_has_field(block_meta: &BlockMeta, leaf_ids: &[ColumnId]) -> bool {
    leaf_ids
        .iter()
        .all(|id| block_meta.column_meta(id).is_some())
}

fn collect_partition_key_col_ids(
    ctx: &Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    schema: &TableSchema,
) -> Result<HashSet<ColumnId>> {
    let Some(key_exprs) = fuse_table.resolve_partition_keys() else {
        return Ok(HashSet::new());
    };
    let keys = bind_normalized_key_exprs(ctx.clone(), Arc::new(fuse_table.clone()), key_exprs)?;
    Ok(keys
        .into_iter()
        .flat_map(|key| key.column_refs().into_keys())
        .map(|idx| schema.field(idx).column_id())
        .collect())
}

fn collect_cluster_key_col_ids(
    ctx: &Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    schema: &TableSchema,
) -> Result<HashSet<ColumnId>> {
    let Some(key_exprs) = fuse_table.resolve_cluster_keys() else {
        return Ok(HashSet::new());
    };
    let keys = parse_cluster_keys(ctx.clone(), Arc::new(fuse_table.clone()), key_exprs)?;
    Ok(keys
        .into_keys()
        .into_iter()
        .flat_map(|key| key.column_refs().into_keys())
        .map(|idx| schema.field(idx).column_id())
        .collect())
}

fn column_name(schema: &TableSchema, col_id: ColumnId) -> String {
    schema
        .fields()
        .iter()
        .find(|f| f.column_id() == col_id)
        .map(|f| f.name().clone())
        .unwrap_or_else(|| format!("#{col_id}"))
}

#[inline]
fn needs_stream_origin_materialization(block_meta: &BlockMeta) -> bool {
    block_meta
        .col_stats
        .get(&ORIGIN_VERSION_COLUMN_ID)
        .is_none_or(|stats| stats.null_count > 0)
}

/// When a block already has `>= MAX_COLUMN_GROUPS_BEFORE_COALESCE` column groups, collects
/// active (non-deleted, non-virtual) top-level columns stored in secondary groups (`[1..]`)
/// that are not already in `target_ids`, so writing them together with `target_ids` coalesces
/// all secondary `_cg/` files back into one without touching the base group 0 file.
fn compute_coalesce_column_ids(
    table_schema: &TableSchema,
    block_meta: &BlockMeta,
    target_ids: &[ColumnId],
) -> Vec<ColumnId> {
    if block_meta.column_groups.len() < MAX_COLUMN_GROUPS_BEFORE_COALESCE {
        return Vec::new();
    }

    let secondary_leaf_ids: HashSet<ColumnId> = block_meta.column_groups[1..]
        .iter()
        .flat_map(|g| g.leaf_column_metas.keys().copied())
        .collect();
    let target_set: HashSet<ColumnId> = target_ids.iter().copied().collect();

    table_schema
        .fields()
        .iter()
        .filter(|f| {
            !matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_)))
                && !target_set.contains(&f.column_id())
                && f.leaf_column_ids()
                    .iter()
                    .all(|leaf| secondary_leaf_ids.contains(leaf))
        })
        .map(|f| f.column_id())
        .collect()
}
