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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::RetainedBlockMeta;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::Evaluator;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::TableDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_storage::ColumnNodes;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use databend_storages_common_table_meta::table::ClusterType;
use log::info;
use tokio::sync::Semaphore;

use crate::FuseTable;
use crate::SegmentLocation;
use crate::io::BlockReader;
use crate::io::VirtualColumnLayoutPlanner;
use crate::operations::recluster::LinearReclusterStrategy;
use crate::operations::recluster::ReclusterBlock;
use crate::operations::recluster::ReclusterBlockStats;
use crate::operations::recluster::ReclusterFinalCarry;
use crate::operations::recluster::ReclusterGroup;
use crate::operations::recluster::ReclusterMode;
use crate::operations::recluster::ReclusterMutator;
use crate::statistics::reducers::merge_statistics_mut;

const RANGE_SEGMENT_SCAN_LIMIT: usize = 1024;
const SAMPLE_MAX_BLOCKS: usize = 32;
const SAMPLE_TARGET_ROWS: usize = 32_768;
const MIN_BLOCKS_PER_RANGE_BUCKET: usize = 2;

/// Physical plan payload for one distributed range-partitioned recluster wave.
pub struct DistributedRangeReclusterPlan {
    pub parts: Partitions,
    pub stats: PartStatistics,
    pub total_rows: usize,
    pub total_bytes: usize,
    pub total_compressed: usize,
    pub level: i32,
    pub split_keys: Vec<Vec<u8>>,
    pub num_buckets: usize,
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    pub remained_blocks: Vec<RetainedBlockMeta>,
    pub virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>>,
    pub removed_segment_indexes: Vec<usize>,
    pub removed_segment_summary: Statistics,
    pub snapshot: Arc<TableSnapshot>,
}

/// Compute `num_buckets - 1` sorted quantile split keys from sampled encoded rows.
pub fn compute_split_keys(samples: &mut [Vec<u8>], num_buckets: usize) -> Vec<Vec<u8>> {
    if num_buckets <= 1 || samples.is_empty() {
        return Vec::new();
    }
    samples.sort_unstable();
    let mut split_keys = Vec::with_capacity(num_buckets - 1);
    for i in 1..num_buckets {
        let idx = (samples.len() * i) / num_buckets;
        split_keys.push(samples[idx].clone());
    }
    split_keys
}

/// Route a mem-comparable encoded cluster key into `0..=split_keys.len()`.
///
/// Unique keys map to strictly disjoint intervals (`split[b-1] <= key < split[b]`).
/// Repeated split keys (hot duplicate keys) spread deterministically across their
/// contiguous bucket span so skewed keys never overload a single worker thread.
pub fn route_key_to_bucket(split_keys: &[Vec<u8>], key: &[u8], salt: usize) -> usize {
    if split_keys.is_empty() {
        return 0;
    }
    let lo = split_keys.partition_point(|bound| bound.as_slice() < key);
    let hi = split_keys.partition_point(|bound| bound.as_slice() <= key);
    let eq_count = hi - lo;
    if eq_count <= 1 {
        hi
    } else if lo == 0 && hi == split_keys.len() {
        salt % (split_keys.len() + 1)
    } else {
        (lo + 1) + (salt % eq_count)
    }
}

/// Compute the cluster-wide `(multi_wave_budget, single_wave_budget)` in
/// uncompressed bytes for one distributed range recluster wave.
///
/// Honors both the node-level `max_memory_usage * sort_spilling_memory_ratio`
/// threshold and the per-query `max_query_memory_usage` cap so waves complete
/// in memory without triggering Parquet sort spilling or query-level OOM.
pub(crate) fn range_wave_budgets(
    nodes: usize,
    memory_threshold: usize,
    max_memory_usage: usize,
    sort_spilling_memory_ratio: usize,
    max_query_memory_usage: usize,
    enable_sort_spill: bool,
) -> (usize, usize) {
    let min_cluster = memory_threshold.saturating_mul(nodes).max(memory_threshold);
    if !enable_sort_spill {
        return (min_cluster, min_cluster);
    }
    let global_limit = if max_memory_usage > 0 && sort_spilling_memory_ratio > 0 {
        Some(max_memory_usage.saturating_mul(sort_spilling_memory_ratio.min(100)) / 100)
    } else if max_memory_usage > 0 {
        Some(max_memory_usage.saturating_mul(60) / 100)
    } else {
        None
    };
    let query_limit = (max_query_memory_usage > 0).then_some(max_query_memory_usage);
    let spill_limit = match (global_limit, query_limit) {
        (Some(g), Some(q)) => g.min(q),
        (Some(g), None) => g,
        (None, Some(q)) => q,
        (None, None) => return (min_cluster, min_cluster),
    };
    let per_node_wave = (spill_limit * 48 / 100).max(memory_threshold);
    let per_node_single = (spill_limit * 52 / 100).max(per_node_wave);
    (
        per_node_wave.saturating_mul(nodes),
        per_node_single.saturating_mul(nodes),
    )
}

/// Compute output `base_level` for a cross-level wave using the same majority
/// rule as `ReclusterGroup::LowMaturity` so a few high-level seam blocks never
/// escalate levels across sequential waves.
fn cross_level_base_level(selected_indices: &[usize], blocks: &[&ReclusterBlock]) -> i32 {
    let max_level = selected_indices
        .iter()
        .map(|&idx| blocks[idx].stats().level)
        .max()
        .unwrap_or(0);
    if max_level <= 1 {
        return max_level;
    }
    let mut total_size = 0u64;
    let mut max_level_size = 0u64;
    for &idx in selected_indices {
        let blk = blocks[idx];
        total_size += blk.meta.block_size;
        if blk.stats().level == max_level {
            max_level_size += blk.meta.block_size;
        }
    }
    if max_level_size * 2 >= total_size {
        max_level
    } else {
        max_level - 1
    }
}

/// Select block indices from `candidates` within the wave uncompressed byte
/// budget and `max_segments`.
///
/// If the entire candidate set fits within `single_wave_budget` and
/// `max_segments`, all candidates are taken in one pass. Otherwise, when
/// `prefer_whole_segments` is true (unordered blocks), whole segments are
/// preferred to avoid partial-segment churn; for sorted overlapping blocks,
/// candidates are taken in peak-centered tight-span order up to `wave_budget`.
fn select_wave_block_indices(
    candidates: &[usize],
    blocks: &[&ReclusterBlock],
    wave_budget: usize,
    single_wave_budget: usize,
    max_segments: usize,
    prefer_whole_segments: bool,
) -> Vec<usize> {
    let mut total_uncomp = 0usize;
    let mut all_segs = HashSet::new();
    for &idx in candidates {
        total_uncomp = total_uncomp.saturating_add(blocks[idx].meta.block_size as usize);
        all_segs.insert(blocks[idx].index.segment_idx);
    }
    if total_uncomp <= single_wave_budget && all_segs.len() <= max_segments {
        return candidates.to_vec();
    }

    let mut selected = Vec::new();
    let mut used_uncomp = 0usize;
    let mut used_segs = HashSet::new();

    if prefer_whole_segments {
        let mut seg_order: Vec<usize> = Vec::new();
        let mut by_seg: HashMap<usize, (Vec<usize>, usize)> = HashMap::new();
        for &idx in candidates {
            let seg_pos = blocks[idx].index.segment_idx;
            let entry = by_seg.entry(seg_pos).or_insert_with(|| {
                seg_order.push(seg_pos);
                (Vec::new(), 0)
            });
            entry.0.push(idx);
            entry.1 = entry.1.saturating_add(blocks[idx].meta.block_size as usize);
        }

        for &seg_pos in &seg_order {
            if used_segs.len() >= max_segments {
                break;
            }
            let (seg_blocks, seg_uncomp) = &by_seg[&seg_pos];
            if used_uncomp.saturating_add(*seg_uncomp) <= wave_budget {
                selected.extend_from_slice(seg_blocks);
                used_uncomp = used_uncomp.saturating_add(*seg_uncomp);
                used_segs.insert(seg_pos);
            }
        }
        if selected.len() >= 2 {
            return selected;
        }
        selected.clear();
        used_uncomp = 0;
        used_segs.clear();
    }

    for &idx in candidates {
        let seg_pos = blocks[idx].index.segment_idx;
        if !used_segs.contains(&seg_pos) && used_segs.len() >= max_segments {
            continue;
        }
        let b_uncomp = blocks[idx].meta.block_size as usize;
        if !selected.is_empty() && used_uncomp.saturating_add(b_uncomp) > wave_budget {
            break;
        }
        selected.push(idx);
        used_uncomp = used_uncomp.saturating_add(b_uncomp);
        used_segs.insert(seg_pos);
    }

    selected
}

impl FuseTable {
    /// Plan one distributed range-partitioned wave for linear `RECLUSTER FINAL`.
    ///
    /// Returns `Ok(None)` whenever the remaining work is better handled by the
    /// existing local/batched `do_recluster` path (e.g., single-node, non-linear,
    /// materialized view, small tail cleanup, or no overlapping candidates).
    #[async_backtrace::framed]
    pub async fn plan_distributed_range_recluster(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        limit: Option<usize>,
        mode: ReclusterMode,
        carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
    ) -> Result<Option<DistributedRangeReclusterPlan>> {
        let start = Instant::now();
        if self.cluster_key_id().is_none()
            || limit == Some(0)
            || carry.vector_full_pass.is_some()
            || is_materialized_view_engine(self.engine())
        {
            return Ok(None);
        }

        let cluster = ctx.get_cluster();
        let nodes = cluster.nodes.len();
        if nodes < 2 {
            return Ok(None);
        }

        let Some(snapshot) = self
            .read_table_snapshot_with_policy(ctx.cache_policy())
            .await?
        else {
            return Ok(None);
        };

        let mutator = Arc::new(ReclusterMutator::try_create(
            self,
            ctx.clone(),
            snapshot.as_ref(),
            mode,
        )?);
        if mutator.properties.cluster_key_info.cluster_type != ClusterType::Linear
            || !mutator.strategy.supports_ordered_merge()
            || !mutator
                .properties
                .scalar_cluster_key_types
                .iter()
                .all(VariableRowConverter::support_data_type)
            || self
                .schema()
                .fields()
                .iter()
                .any(|field| matches!(field.data_type(), TableDataType::AggregateState { .. }))
        {
            return Ok(None);
        }

        let table_schema = self.schema();
        let schema_fields = table_schema.fields();
        let has_key_refs = mutator
            .properties
            .prepared_cluster_key_exprs
            .iter()
            .any(|key| !key.column_refs.is_empty());
        let references_virtual_or_internal_key_col = mutator
            .properties
            .prepared_cluster_key_exprs
            .iter()
            .flat_map(|key| key.column_refs.iter())
            .any(|&(col_idx, _, _)| {
                schema_fields
                    .get(col_idx)
                    .is_none_or(|f| matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))))
            });
        if !has_key_refs || references_virtual_or_internal_key_col {
            return Ok(None);
        }

        let carry_has_state = !carry.pending.is_empty() || carry.scan_cursor != 0;
        if carry_has_state
            && carry.cluster_key_id != mutator.properties.cluster_key_info.cluster_key_id()
        {
            carry.scan_cursor = 0;
            carry.pending.clear();
        }
        carry.cluster_key_id = mutator.properties.cluster_key_info.cluster_key_id();

        let settings = ctx.get_settings();
        let max_threads = settings.get_max_threads()? as usize;
        let segment_limit = limit.unwrap_or(RANGE_SEGMENT_SCAN_LIMIT);
        let chunk_size = segment_limit.max(max_threads * 4);
        let number_segments = snapshot.segments.len();
        let scan_start = carry.scan_cursor.min(number_segments);
        let scan_end = scan_start.saturating_add(chunk_size).min(number_segments);
        if scan_start >= scan_end {
            return Ok(None);
        }

        let live_segments = snapshot
            .segments
            .iter()
            .enumerate()
            .map(|(idx, location)| (location, idx))
            .collect::<HashMap<_, _>>();

        let scan_locations = snapshot.segments[scan_start..scan_end]
            .iter()
            .enumerate()
            .filter(|(_, loc)| !claimed_segments.contains(loc.0.as_str()))
            .map(|(offset, loc)| SegmentLocation {
                segment_idx: scan_start + offset,
                location: loc.clone(),
                snapshot_loc: None,
            })
            .collect::<Vec<_>>();
        if scan_locations.is_empty() {
            return Ok(None);
        }

        let (pruning_ctx, segment_pruner, max_concurrency) = Self::create_recluster_segment_pruner(
            &ctx,
            self.file_owner(),
            self.schema_with_stream(),
            self.get_operator(),
            &push_downs,
        )?;
        let probe_segments =
            Self::segment_pruning(pruning_ctx, segment_pruner, max_concurrency, scan_locations)
                .await?;
        if probe_segments.is_empty() {
            return Ok(None);
        }

        let segment_windows = mutator.select_segments(
            &probe_segments,
            segment_limit.min(MAX_SEGMENT_LOCATIONS_PER_CLAIM),
        )?;
        if segment_windows.is_empty() {
            return Ok(None);
        }

        let max_memory_usage = settings.get_max_memory_usage()? as usize;
        let sort_spilling_memory_ratio = settings.get_sort_spilling_memory_ratio()?;
        let max_query_memory_usage = settings.get_max_query_memory_usage()? as usize;
        let (wave_budget, single_wave_budget) = range_wave_budgets(
            nodes,
            mutator.properties.memory_threshold,
            max_memory_usage,
            sort_spilling_memory_ratio,
            max_query_memory_usage,
            ctx.get_enable_sort_spill(),
        );
        let min_wave_blocks = (nodes * 4).max(8);
        let decode_runtime = carry.decode_runtime(max_threads)?;
        let decode_semaphore = Arc::new(Semaphore::new(max_threads * 2));

        for window_segments in segment_windows {
            let mut window_locations = Vec::with_capacity(window_segments.len());
            let mut window_infos = Vec::with_capacity(window_segments.len());
            let mut gather_input = Vec::with_capacity(window_segments.len());
            for (window_pos, seg) in window_segments.into_iter().enumerate() {
                gather_input.push((window_pos, seg.loc.location.clone(), seg.info.clone()));
                window_locations.push(seg.loc.location);
                window_infos.push(seg.info);
            }

            let mut blocks_by_segment = mutator
                .gather_blocks(
                    gather_input,
                    decode_runtime.clone(),
                    decode_semaphore.clone(),
                )
                .await?;
            let mut blocks = Vec::new();
            for seg_blocks in &blocks_by_segment {
                blocks.extend(seg_blocks.iter());
            }

            let groups = mutator.bin_blocks_into_groups(&blocks);
            // Candidate tuple: (priority, optional_group, has_unordered, candidates, peak_cover_set)
            let mut best_group = None;

            // In aggressive mode, if a partition spans multiple level groups
            // (e.g. level 0 + level 2) and its entire overlapping hotspot fits
            // in one zero-spill wave, merge all levels together in a single pass.
            if mutator.properties.mode == ReclusterMode::Aggressive {
                let mut by_partition: BTreeMap<_, (usize, Vec<usize>)> = BTreeMap::new();
                for ((_, partition), indices) in &groups {
                    let entry = by_partition
                        .entry(partition.clone())
                        .or_insert_with(|| (0, Vec::new()));
                    entry.0 += 1;
                    entry.1.extend_from_slice(indices);
                }
                for (_, (group_count, part_indices)) in by_partition {
                    if group_count < 2 || part_indices.len() < min_wave_blocks {
                        continue;
                    }
                    if part_indices
                        .iter()
                        .any(|&idx| matches!(blocks[idx].stats, ReclusterBlockStats::Normalized(_)))
                    {
                        continue;
                    }
                    let Some(scan) = LinearReclusterStrategy::scan_hotspots(
                        &mutator.properties,
                        ReclusterGroup::LowMaturity,
                        &part_indices,
                        &blocks,
                    ) else {
                        continue;
                    };
                    let Some((peak_depth, ordered)) = scan
                        .range_wave_candidates(&part_indices, mutator.properties.depth_threshold)
                    else {
                        continue;
                    };
                    if peak_depth < 2 || ordered.len() < min_wave_blocks {
                        continue;
                    }
                    let mut total_uncomp = 0usize;
                    let mut segs = HashSet::new();
                    let mut peak_covers = HashSet::new();
                    let mut candidate_indices = Vec::with_capacity(ordered.len());
                    for (idx, covers_peak) in ordered {
                        total_uncomp =
                            total_uncomp.saturating_add(blocks[idx].meta.block_size as usize);
                        segs.insert(blocks[idx].index.segment_idx);
                        candidate_indices.push(idx);
                        if covers_peak {
                            peak_covers.insert(idx);
                        }
                    }
                    if total_uncomp <= single_wave_budget
                        && segs.len() <= MAX_SEGMENT_LOCATIONS_PER_CLAIM
                        && peak_covers.len() >= 2
                    {
                        let priority = (false, true, peak_depth);
                        if best_group
                            .as_ref()
                            .is_none_or(|(best_prio, _, _, _, _)| priority > *best_prio)
                        {
                            best_group =
                                Some((priority, None, false, candidate_indices, Some(peak_covers)));
                        }
                    }
                }
            }

            for ((group, _partition), indices) in groups {
                if indices.len() < min_wave_blocks {
                    continue;
                }
                let has_unordered = indices
                    .iter()
                    .any(|&idx| matches!(blocks[idx].stats, ReclusterBlockStats::Normalized(_)));
                let (priority, candidates, peak_cover_set) = if has_unordered {
                    ((true, false, indices.len()), indices, None)
                } else {
                    let Some(scan) = LinearReclusterStrategy::scan_hotspots(
                        &mutator.properties,
                        group,
                        &indices,
                        &blocks,
                    ) else {
                        continue;
                    };
                    let Some((peak_depth, ordered)) =
                        scan.range_wave_candidates(&indices, mutator.properties.depth_threshold)
                    else {
                        continue;
                    };
                    if peak_depth < 2 || ordered.len() < min_wave_blocks {
                        continue;
                    }
                    let mut peak_covers = HashSet::new();
                    let mut candidate_indices = Vec::with_capacity(ordered.len());
                    for (idx, covers_peak) in ordered {
                        candidate_indices.push(idx);
                        if covers_peak {
                            peak_covers.insert(idx);
                        }
                    }
                    (
                        (false, false, peak_depth),
                        candidate_indices,
                        Some(peak_covers),
                    )
                };

                if best_group
                    .as_ref()
                    .is_none_or(|(best_prio, _, _, _, _)| priority > *best_prio)
                {
                    best_group = Some((
                        priority,
                        Some(group),
                        has_unordered,
                        candidates,
                        peak_cover_set,
                    ));
                }
            }

            let Some((_, group_opt, has_unordered, group_indices, peak_cover_set)) = best_group
            else {
                continue;
            };

            let selected_indices = select_wave_block_indices(
                &group_indices,
                &blocks,
                wave_budget,
                single_wave_budget,
                MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                has_unordered,
            );
            if selected_indices.len() < min_wave_blocks {
                continue;
            }
            if let Some(peak_covers) = peak_cover_set {
                let covered_at_peak = selected_indices
                    .iter()
                    .filter(|idx| peak_covers.contains(idx))
                    .count();
                if covered_at_peak < 2 {
                    continue;
                }
            }

            let level = match group_opt {
                Some(group) => group.base_level(&selected_indices, &blocks),
                None => cross_level_base_level(&selected_indices, &blocks),
            };
            let mut selected_by_window_pos: HashMap<usize, Vec<usize>> = HashMap::new();
            let mut selected_block_metas: Vec<Arc<BlockMeta>> =
                Vec::with_capacity(selected_indices.len());
            let mut total_rows = 0usize;
            let mut total_bytes = 0usize;
            let mut total_compressed = 0usize;
            for &idx in &selected_indices {
                let blk = blocks[idx];
                selected_by_window_pos
                    .entry(blk.index.segment_idx)
                    .or_default()
                    .push(blk.index.block_idx);
                total_rows += blk.meta.row_count as usize;
                total_bytes += blk.meta.block_size as usize;
                total_compressed += blk.meta.file_size as usize;
                selected_block_metas.push(blk.meta.clone());
            }
            if total_rows == 0 || selected_by_window_pos.len() > MAX_SEGMENT_LOCATIONS_PER_CLAIM {
                continue;
            }

            let (rows_per_block, _) = mutator.properties.block_thresholds.calc_rows_for_recluster(
                total_rows,
                total_bytes,
                total_compressed,
            );
            let estimated_output_blocks = total_rows.div_ceil(rows_per_block.max(1));
            let max_buckets = nodes.saturating_mul(max_threads).max(nodes);
            let num_buckets =
                (estimated_output_blocks / MIN_BLOCKS_PER_RANGE_BUCKET).clamp(nodes, max_buckets);

            let sample_start = Instant::now();
            let split_keys = self
                .sample_cluster_key_splits(
                    ctx.clone(),
                    &mutator,
                    &selected_block_metas,
                    num_buckets,
                )
                .await?;
            let sample_elapsed = sample_start.elapsed();

            let schema = self.schema_with_stream();
            let arrow_schema = schema.as_ref().into();
            let column_nodes = ColumnNodes::new_from_schema(&arrow_schema, Some(&schema));
            let part_metas: Vec<(_, Arc<BlockMeta>)> = selected_block_metas
                .iter()
                .map(|m| (None, m.clone()))
                .collect();
            let (stats, parts) =
                FuseTable::to_partitions(Some(&schema), &part_metas, &column_nodes, None, None);

            let mut planner =
                VirtualColumnLayoutPlanner::create(mutator.virtual_column_layout_policy);
            let mut removed_segment_infos: HashMap<usize, Arc<SegmentInfo>> = HashMap::new();
            let mut selected_block_keys: HashSet<(usize, usize)> =
                HashSet::with_capacity(selected_indices.len());

            for (window_pos, block_indices) in &selected_by_window_pos {
                let location = &window_locations[*window_pos];
                let current_segment_idx = live_segments[location];
                let info = &window_infos[*window_pos];
                let seg_blocks = blocks_by_segment[*window_pos]
                    .drain(..)
                    .map(|b| b.meta)
                    .collect::<Vec<_>>();
                let segment_info = Arc::new(SegmentInfo {
                    format_version: info.format_version,
                    blocks: seg_blocks,
                    summary: info.summary.clone(),
                });
                planner.add_blocks(
                    segment_info.summary.virtual_segment_schema.as_ref(),
                    block_indices
                        .iter()
                        .map(|&block_idx| segment_info.blocks[block_idx].as_ref()),
                );
                for &block_idx in block_indices {
                    selected_block_keys.insert((current_segment_idx, block_idx));
                }
                removed_segment_infos.insert(current_segment_idx, segment_info);
            }
            let virtual_column_layout = planner.build();

            let mut removed_segment_indexes =
                removed_segment_infos.keys().copied().collect::<Vec<_>>();
            removed_segment_indexes.sort_unstable_by(|a, b| b.cmp(a));

            let cluster_key_info = Some(&mutator.properties.cluster_key_info);
            let mut removed_segment_summary = Statistics::default();
            for segment_info in removed_segment_infos.values() {
                merge_statistics_mut(
                    &mut removed_segment_summary,
                    &mutator
                        .column_defaults
                        .segment_summary(&segment_info.summary, &segment_info.blocks),
                    cluster_key_info,
                );
            }

            let mut virtual_schemas = Vec::new();
            let mut retained = Vec::new();
            for (segment_idx, segment) in removed_segment_infos {
                let unselected = (0..segment.blocks.len())
                    .filter(|block_idx| !selected_block_keys.contains(&(segment_idx, *block_idx)))
                    .collect::<Vec<_>>();
                if unselected.is_empty() {
                    continue;
                }
                let virtual_schema_index = virtual_schemas.len();
                virtual_schemas.push(segment.summary.virtual_segment_schema.clone().map(Arc::new));
                retained.push((virtual_schema_index, segment, unselected));
            }
            let remained_blocks = mutator.gather_retained_blocks(retained).await?;

            carry.pending.clear();
            carry.scan_cursor = scan_start;

            info!(
                event = "recluster.range_planned",
                table_id = self.get_id(),
                nodes,
                buckets = num_buckets,
                split_keys = split_keys.len(),
                base_level = level,
                cross_level = group_opt.is_none(),
                segments = removed_segment_indexes.len(),
                blocks = selected_block_metas.len(),
                rows = total_rows,
                bytes = total_bytes,
                compressed = total_compressed,
                sample_ms = sample_elapsed.as_millis() as u64,
                total_plan_ms = start.elapsed().as_millis() as u64;
                "Distributed range recluster wave planned"
            );

            return Ok(Some(DistributedRangeReclusterPlan {
                parts,
                stats,
                total_rows,
                total_bytes,
                total_compressed,
                level,
                split_keys,
                num_buckets,
                virtual_column_layout,
                remained_blocks,
                virtual_schemas,
                removed_segment_indexes,
                removed_segment_summary,
                snapshot,
            }));
        }

        Ok(None)
    }

    /// Sample cluster-key values from up to `SAMPLE_MAX_BLOCKS` evenly-spaced blocks
    /// using key-column-only projection, then build `num_buckets - 1` quantile boundaries.
    async fn sample_cluster_key_splits(
        &self,
        ctx: Arc<dyn TableContext>,
        mutator: &ReclusterMutator,
        block_metas: &[Arc<BlockMeta>],
        num_buckets: usize,
    ) -> Result<Vec<Vec<u8>>> {
        if num_buckets <= 1 || block_metas.is_empty() {
            return Ok(Vec::new());
        }

        let prepared = &mutator.properties.prepared_cluster_key_exprs;
        let mut used_col_set = BTreeSet::new();
        for key in prepared {
            for &(col_idx, _, _) in &key.column_refs {
                used_col_set.insert(col_idx);
            }
        }
        let used_cols: Vec<usize> = used_col_set.into_iter().collect();
        let col_map: HashMap<usize, usize> = used_cols
            .iter()
            .enumerate()
            .map(|(new_idx, &old_idx)| (old_idx, new_idx))
            .collect();

        let remapped_exprs: Vec<_> = prepared
            .iter()
            .map(|key| {
                Ok((
                    key.expr.clone().project_column_ref(|id| Ok(col_map[id]))?,
                    key.data_type.clone(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;

        let key_fields: Vec<DataField> = prepared
            .iter()
            .enumerate()
            .map(|(i, key)| DataField::new(&format!("__ck_{i}"), key.data_type.clone()))
            .collect();
        let key_schema = DataSchemaRefExt::create(key_fields);
        let sort_descs: Vec<SortColumnDescription> = (0..prepared.len())
            .map(|offset| SortColumnDescription {
                offset,
                asc: true,
                nulls_first: false,
            })
            .collect();
        let key_desc = SortKeyDescription::new(sort_descs.into(), key_schema, false)?;

        // Pick evenly-spaced non-empty blocks across the wave.
        let non_empty: Vec<Arc<BlockMeta>> = block_metas
            .iter()
            .filter(|m| m.row_count > 0)
            .cloned()
            .collect();
        if non_empty.is_empty() {
            return Ok(Vec::new());
        }
        let sample_blocks: Vec<Arc<BlockMeta>> = if non_empty.len() <= SAMPLE_MAX_BLOCKS {
            non_empty
        } else {
            (0..SAMPLE_MAX_BLOCKS)
                .map(|i| {
                    let idx = (i * non_empty.len()) / SAMPLE_MAX_BLOCKS;
                    non_empty[idx].clone()
                })
                .collect()
        };

        let sampled_total_rows: usize = sample_blocks.iter().map(|m| m.row_count as usize).sum();
        let global_step = (sampled_total_rows / SAMPLE_TARGET_ROWS).max(1);

        let projection = Projection::Columns(used_cols);
        let reader = BlockReader::create(
            ctx.clone(),
            self.file_owner(),
            self.get_operator(),
            self.schema(),
            projection,
            CachePolicy::READ_ONLY,
        )?;
        let read_settings = ReadSettings::from_ctx(&ctx)?;
        let storage_format = self.get_storage_format();
        let func_ctx = ctx.get_function_context()?;
        let max_threads = (ctx.get_settings().get_max_threads()? as usize).clamp(1, 32);

        let futures = sample_blocks.into_iter().map(|meta| {
            let reader = reader.clone();
            let remapped_exprs = remapped_exprs.clone();
            let key_desc = key_desc.clone();
            let func_ctx = func_ctx.clone();
            async move {
                let block = reader
                    .read_by_meta(&read_settings, &meta, &storage_format)
                    .await?;
                let num_rows = block.num_rows();
                if num_rows == 0 {
                    return Ok::<_, ErrorCode>(Vec::new());
                }
                let evaluator = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS);
                let mut entries = Vec::with_capacity(remapped_exprs.len());
                for (expr, data_type) in &remapped_exprs {
                    let val = evaluator.run(expr)?;
                    entries.push(BlockEntry::new(val, || (data_type.clone(), num_rows)));
                }
                let key_block = DataBlock::new(entries, num_rows);
                let converter = VariableRowConverter::new(key_desc)?;
                let encoded = converter.convert(&key_block)?;
                let mut local = Vec::with_capacity(encoded.len().div_ceil(global_step));
                for row_idx in (0..encoded.len()).step_by(global_step) {
                    local.push(encoded.row(row_idx).to_vec());
                }
                Ok(local)
            }
        });

        let sample_batches = execute_futures_in_parallel(
            futures,
            max_threads,
            max_threads * 2,
            "recluster-range-sample".to_owned(),
        )
        .await?;

        let mut samples = Vec::new();
        for batch in sample_batches {
            samples.extend(batch?);
        }

        Ok(compute_split_keys(&mut samples, num_buckets))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compute_split_keys_and_disjoint_routing() {
        let mut samples: Vec<Vec<u8>> = (0u8..100).map(|v| vec![v]).collect();
        let splits = compute_split_keys(&mut samples, 4);
        assert_eq!(splits, vec![vec![25], vec![50], vec![75]]);

        // Unique keys map to strictly disjoint intervals [0,25), [25,50), [50,75), [75,100).
        assert_eq!(route_key_to_bucket(&splits, &[0], 0), 0);
        assert_eq!(route_key_to_bucket(&splits, &[24], 7), 0);
        assert_eq!(route_key_to_bucket(&splits, &[25], 0), 1);
        assert_eq!(route_key_to_bucket(&splits, &[49], 3), 1);
        assert_eq!(route_key_to_bucket(&splits, &[50], 9), 2);
        assert_eq!(route_key_to_bucket(&splits, &[74], 1), 2);
        assert_eq!(route_key_to_bucket(&splits, &[75], 2), 3);
        assert_eq!(route_key_to_bucket(&splits, &[99], 5), 3);
    }

    #[test]
    fn test_route_hot_duplicate_key_spreads_without_polluting_left_bucket() {
        // 5 buckets with split keys [5, 10, 10, 20]:
        // bucket 0: <5, bucket 1: [5,10), buckets 2 & 3: hot key 10 (plus [10,20)), bucket 4: >=20.
        let splits = vec![vec![5], vec![10], vec![10], vec![20]];
        assert_eq!(route_key_to_bucket(&splits, &[4], 0), 0);
        assert_eq!(route_key_to_bucket(&splits, &[5], 0), 1);
        assert_eq!(route_key_to_bucket(&splits, &[9], 0), 1);
        assert_eq!(route_key_to_bucket(&splits, &[10], 0), 2);
        assert_eq!(route_key_to_bucket(&splits, &[10], 1), 3);
        assert_eq!(route_key_to_bucket(&splits, &[10], 2), 2);
        assert_eq!(route_key_to_bucket(&splits, &[15], 0), 3);
        assert_eq!(route_key_to_bucket(&splits, &[20], 0), 4);
    }

    #[test]
    fn test_route_all_identical_keys_spreads_across_all_buckets() {
        let mut samples = vec![vec![42u8]; 64];
        let splits = compute_split_keys(&mut samples, 4);
        assert_eq!(splits, vec![vec![42], vec![42], vec![42]]);

        let buckets: Vec<usize> = (0..8)
            .map(|salt| route_key_to_bucket(&splits, &[42], salt))
            .collect();
        assert_eq!(buckets, vec![0, 1, 2, 3, 0, 1, 2, 3]);
    }

    #[test]
    fn test_range_wave_budgets_stay_inside_sort_spill_limit() {
        let mem = 20 * 1024 * 1024 * 1024usize;
        let query_mem = 10 * 1024 * 1024 * 1024usize;
        let threshold = 4 * 1024 * 1024 * 1024usize;
        let (no_spill_wave, no_spill_single) =
            range_wave_budgets(2, threshold, mem, 60, query_mem, false);
        assert_eq!(no_spill_wave, 2 * threshold);
        assert_eq!(no_spill_single, 2 * threshold);

        // min(20 GiB * 60% = 12 GiB, query_mem = 10 GiB) = 10 GiB/node.
        let (spill_wave, spill_single) = range_wave_budgets(2, threshold, mem, 60, query_mem, true);
        assert_eq!(spill_wave, 2 * (query_mem * 48 / 100));
        assert_eq!(spill_single, 2 * (query_mem * 52 / 100));
        assert!(spill_single < 2 * query_mem);

        // Unlimited query_mem (0) falls back to global spill limit (12 GiB/node).
        let global_limit = mem * 60 / 100;
        let (global_wave, global_single) = range_wave_budgets(2, threshold, mem, 60, 0, true);
        assert_eq!(global_wave, 2 * (global_limit * 48 / 100));
        assert_eq!(global_single, 2 * (global_limit * 52 / 100));
    }
}
