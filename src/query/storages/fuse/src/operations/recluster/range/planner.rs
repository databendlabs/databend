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

//! Unified 1D scalar `CLUSTER BY` (`Range`) wave planner:
//! - Handles both non-`FINAL` (`Conservative`) and `FINAL` (`Aggressive` / `Conservative`),
//!   1-node and multi-node, unordered blocks (`1+`), small-block compaction, `2+` overlapping
//!   sorted blocks, metadata-only segment repacking, and TTL whole-segment drops.
//! - Multi-node Lineage Gather supports Mode 1 (disjoint block-range components), Mode 2
//!   (high-overlap block-sharded pre-merge), and **Mode 3: Sampled Virtual Key-Range (`[lo, hi)`)**
//!   partitioning down to `2` large overlapping sorted blocks with zero network shuffle.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::TableDataType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::number::F32;
use databend_common_expression::types::number::F64;
use databend_common_expression::types::number::NumberScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_io::constants::DEFAULT_BLOCK_BUFFER_SIZE;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_metrics::storage::metrics_inc_recluster_build_task_milliseconds;
use databend_common_metrics::storage::metrics_inc_recluster_segment_nums_scheduled;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_storage::ColumnNodes;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::estimate_index_merge_writer_bytes;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::Compression;
use log::debug;
use log::info;
use tokio::sync::Semaphore;

use super::shuffle::compute_split_keys;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::SegmentLocation;
use crate::io::BlockReader;
use crate::io::block_index::BlockIndexMergeSource;
use crate::io::block_index::BlockIndexSpec;
use crate::io::block_index::create_block_index_specs;
use crate::operations::TtlDrop;
use crate::operations::recluster::base::DEFAULT_MIN_RECLUSTER_SEGMENT_WINDOW;
use crate::operations::recluster::base::DEFAULT_RECLUSTER_SEGMENT_LIMIT;
use crate::operations::recluster::base::INDEX_MERGE_LINEAGE_BYTES_PER_ROW;
use crate::operations::recluster::base::LINEAGE_COL_OVERSHOOT_CAP;
use crate::operations::recluster::base::LineageStreamCosts;
use crate::operations::recluster::base::MAX_RECLUSTER_LEVEL_FOR_TWO_BLOCKS;
use crate::operations::recluster::base::RangeWaveBudgets;
use crate::operations::recluster::base::ReclusterBlock;
use crate::operations::recluster::base::ReclusterBlockStats;
use crate::operations::recluster::base::ReclusterCarry;
use crate::operations::recluster::base::ReclusterCommitMeta;
use crate::operations::recluster::base::ReclusterGroup;
use crate::operations::recluster::base::ReclusterMode;
use crate::operations::recluster::base::ReclusterProperties;
use crate::operations::recluster::base::ReclusterScanner;
use crate::operations::recluster::base::ScalarSlice;
use crate::operations::recluster::base::bucket_sort_footprint;
use crate::operations::recluster::base::calc_point_depth;
use crate::operations::recluster::base::compute_node_memory_budget;
use crate::operations::recluster::base::lineage_window_budget;
use crate::operations::recluster::base::passes_depth_gate;
use crate::operations::recluster::base::range_wave_budgets;
use crate::operations::recluster::base::select_scalar_segments;
use crate::operations::recluster::base::split_windows_by_block_limit;
use crate::operations::stored_leaf_column_ids;
use crate::statistics::RangeMaxTree;

const RANGE_WINDOW_MAX_BLOCKS: usize = 8_192;
const MAX_VKR_OVERLAPPING_BLOCKS: usize = 64;
const SAMPLE_MAX_BLOCKS: usize = 192;
const SAMPLE_TARGET_ROWS: usize = 65_536;
const MIN_BLOCKS_PER_RANGE_BUCKET: usize = 2;
const TARGET_BUCKET_UNCOMP_BYTES: usize = 640 << 20;
const MAX_TARGET_BUCKET_UNCOMP_BYTES: usize = 3 << 30;
const MAX_BUCKETS_PER_NODE: usize = 256;
const MAX_TIGHT_BUCKET_SPAN: usize = 4;

/// Single-node localized input blocks streamed directly from S3 in Phase B (or via Lineage Gather).
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct NodeTightBlocks {
    pub parts: Partitions,
    /// Per-part `(lo_bucket, hi_bucket, block_size)` in node-local coordinates, sorted by `(lo, hi)`.
    pub spans: Vec<(u16, u16, u64)>,
    /// Per-part inverted index metadata for lineage-gather index merging (empty when not merging).
    #[serde(default)]
    pub inverted_index_sources: Vec<Vec<BlockIndexMeta>>,
    /// Inclusive lower encoded key bound for Virtual Key-Range (`[lo, hi)`) lineage gather.
    #[serde(default)]
    pub key_range_lo: Option<Vec<u8>>,
    /// Exclusive upper encoded key bound for Virtual Key-Range (`[lo, hi)`) lineage gather.
    #[serde(default)]
    pub key_range_hi: Option<Vec<u8>>,
    /// Number of key ranges the rows of the blocks are divided into, one a node.
    #[serde(default)]
    pub key_slices: usize,
}

/// Lineage-gather partitioning strategy selected by the `Range` wave planner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RangeLineageMode {
    /// Single-node key-first Parquet page streaming lineage gather.
    SingleNode,
    /// Multi-node Mode 1: zero-overlap block-range components (1-round final, 0 sampling).
    DisjointComponents,
    /// Multi-node Mode 2: block-sharded pre-merge for >64 deeply overlapping blocks.
    ShardedPreMerge,
    /// Multi-node Mode 3: sampled Virtual Key-Range (`[lo, hi)`) slicing (1-round final, 0 shuffle).
    VirtualKeyRange,
}

impl RangeLineageMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SingleNode => "lineage_single",
            Self::DisjointComponents => "lineage_components",
            Self::ShardedPreMerge => "lineage_sharded_premerge",
            Self::VirtualKeyRange => "lineage_vkr",
        }
    }
}

/// Physical plan payload for one unified scalar `Range` recluster wave (or metadata-only commit).
#[derive(Clone)]
pub struct RangeReclusterPlan {
    pub parts: Partitions,
    pub stats: PartStatistics,
    pub input_blocks: usize,
    pub total_rows: usize,
    pub total_bytes: usize,
    pub total_compressed: usize,
    pub level: i32,
    pub split_keys: Vec<Vec<u8>>,
    pub num_buckets: usize,
    pub buckets_per_node: usize,
    pub tight_blocks_by_node: Vec<NodeTightBlocks>,
    pub use_lineage_gather: bool,
    pub lineage_mode: Option<RangeLineageMode>,
    pub index_merge: bool,
    pub fallback_global_sort: bool,
    pub is_local: bool,
    pub ttl_filter: bool,
    pub commit: ReclusterCommitMeta,
}

impl RangeReclusterPlan {
    pub fn is_metadata_only(&self) -> bool {
        self.parts.is_empty() && self.tight_blocks_by_node.iter().all(|t| t.parts.is_empty())
    }

    pub fn total_input_blocks(&self) -> usize {
        self.input_blocks
    }
}

pub fn can_reuse_scalar_stats(properties: &ReclusterProperties, stats: &ClusterStatistics) -> bool {
    stats.cluster_key_id == properties.cluster_key_info.cluster_key_id()
        && stats.min().len() == properties.scalar_cluster_key_types.len()
        && stats.max().len() == properties.scalar_cluster_key_types.len()
}

/// 1D interval sweep geometry for hotspot identification and wave block ordering.
pub struct HotspotScan {
    point_depths: Vec<usize>,
    ranges: Vec<(usize, usize)>,
    pub average_depth: f64,
    pub peaks: Vec<(usize, usize, usize)>,
}

impl HotspotScan {
    const PASS2_LEFT_SWEEP_MAX_DEPTH: usize = 64;

    pub fn scan_hotspots(
        properties: &ReclusterProperties,
        group: ReclusterGroup,
        indices: &[usize],
        blocks: &[&ReclusterBlock],
    ) -> Option<Self> {
        let arity = properties.scalar_cluster_key_types.len();
        let bounds = indices.iter().map(|&idx| {
            let stats = blocks[idx].stats();
            (stats.min().len() == arity && stats.max().len() == arity)
                .then(|| (ScalarSlice(stats.min()), ScalarSlice(stats.max())))
        });
        Self::scan_ranges(properties, group, bounds)
    }

    pub fn scan_ranges<K: Ord>(
        properties: &ReclusterProperties,
        group: ReclusterGroup,
        bounds: impl ExactSizeIterator<Item = Option<(K, K)>>,
    ) -> Option<Self> {
        let mut ranges = vec![(usize::MAX, 0); bounds.len()];
        let mut points_map = BTreeMap::<_, (Vec<usize>, Vec<usize>)>::new();
        for (idx, range) in bounds.enumerate() {
            if let Some((min, max)) = range {
                points_map.entry(min).or_default().0.push(idx);
                points_map.entry(max).or_default().1.push(idx);
            }
        }
        let mut point_depths = Vec::with_capacity(points_map.len());
        let mut live_count = 0usize;
        let mut peaks = Vec::new();
        let mut current_peak: Option<(usize, usize, usize)> = None;
        for (pos, (starts, ends)) in points_map.into_values().enumerate() {
            let depth = calc_point_depth(live_count, &starts, &ends);
            point_depths.push(depth);
            if depth as f64 > properties.depth_threshold {
                match &mut current_peak {
                    Some((peak_pos, peak_depth, width)) => {
                        *width += 1;
                        if depth > *peak_depth {
                            *peak_pos = pos;
                            *peak_depth = depth;
                        }
                    }
                    None => current_peak = Some((pos, depth, 1)),
                }
            } else if let Some(peak) = current_peak.take() {
                peaks.push(peak);
            }
            for &idx in &starts {
                ranges[idx].0 = pos;
            }
            for &idx in &ends {
                if ranges[idx].0 == usize::MAX {
                    debug!("recluster: group={} skip_reason=invalid_depth_range", group);
                    return None;
                }
                ranges[idx].1 = pos;
            }
            live_count += starts.len();
            live_count -= ends.len();
        }
        if let Some(peak) = current_peak {
            peaks.push(peak);
        }

        let max_depth = peaks.iter().map(|peak| peak.1).max()?;
        let tree = RangeMaxTree::build(&point_depths);
        let mut sum_depth = 0usize;
        let mut closed = 0usize;
        for (open, close) in &mut ranges {
            if *open == usize::MAX {
                continue;
            }
            let depth = tree.range_max(*open, *close);
            sum_depth += depth;
            closed += 1;
            if depth as f64 <= properties.depth_threshold {
                *open = usize::MAX;
            }
        }
        let average_depth = (10000.0 * sum_depth as f64 / closed as f64).round() / 10000.0;
        if !passes_depth_gate(properties.depth_threshold, average_depth, max_depth) {
            return None;
        }
        Some(Self {
            point_depths,
            ranges,
            average_depth,
            peaks,
        })
    }

    /// Return hotspot-overlapping block indices ordered for one range-recluster wave,
    /// paired with whether each block covers the selected anchor point.
    pub fn range_wave_candidates(
        &self,
        indices: &[usize],
        depth_threshold: f64,
    ) -> Option<(usize, Vec<(usize, bool)>)> {
        let &(peak_pos, peak_depth, _) = self
            .peaks
            .iter()
            .max_by_key(|&&(pos, depth, width)| (depth, width, Reverse(pos)))?;
        let left_sweep = peak_depth <= Self::PASS2_LEFT_SWEEP_MAX_DEPTH;
        let mut anchor = peak_pos;
        if left_sweep {
            while anchor > 0 && (self.point_depths[anchor - 1] as f64) > depth_threshold {
                anchor -= 1;
            }
        }
        let mut ranked = Vec::new();
        for (li, &idx) in indices.iter().enumerate() {
            let (open, close) = self.ranges[li];
            if open > close {
                continue;
            }
            let covers = open <= anchor && anchor <= close;
            let key = if left_sweep {
                if covers {
                    (0u8, close, open, li)
                } else if open > anchor {
                    (1u8, open, close, li)
                } else {
                    (2u8, anchor - close, open, li)
                }
            } else {
                let dist = if close < anchor {
                    anchor - close
                } else {
                    open.saturating_sub(anchor)
                };
                (
                    u8::from(!covers),
                    dist,
                    open.abs_diff(anchor).max(close.abs_diff(anchor)),
                    li,
                )
            };
            ranked.push((key, idx, covers));
        }
        ranked.sort_unstable_by_key(|&(k, _, _)| k);
        Some((
            peak_depth,
            ranked.into_iter().map(|(_, i, c)| (i, c)).collect(),
        ))
    }
}

/// True when `selected` consists solely of touching non-overlapping ordered blocks whose rewrite
/// will not reduce the output block count (preventing pointless boundary-only churn).
fn only_moves_boundaries(
    selected: &[usize],
    blocks: &[&ReclusterBlock],
    thresholds: &BlockThresholds,
) -> bool {
    if selected.len() < 2
        || selected
            .iter()
            .any(|&i| !matches!(blocks[i].stats, ReclusterBlockStats::Original))
    {
        return false;
    }
    let mut ranges: Vec<_> = selected
        .iter()
        .map(|&i| {
            let s = blocks[i].stats();
            (ScalarSlice(s.min()), ScalarSlice(s.max()))
        })
        .collect();
    if ranges.iter().any(|(mn, mx)| mn.0.is_empty() || mn > mx) {
        return false;
    }
    ranges.sort_unstable();
    let mut touches = false;
    for pair in ranges.windows(2) {
        let ((start, end), (next, _)) = (pair[0], pair[1]);
        if end > next || start == next {
            return false;
        }
        touches |= end == next;
    }
    if !touches {
        return false;
    }
    let (mut rows, mut bytes, mut compressed) = (0usize, 0usize, 0usize);
    for &i in selected {
        let m = &blocks[i].meta;
        rows = rows.saturating_add(m.row_count as usize);
        bytes = bytes.saturating_add(m.block_size as usize);
        compressed = compressed.saturating_add(m.file_size as usize);
    }
    if rows == 0 || bytes == 0 || compressed == 0 {
        return false;
    }
    let (rpb, _) = thresholds.calc_rows_for_recluster(rows, bytes, compressed);
    rows.div_ceil(rpb.max(1)) >= selected.len()
}

/// Maximum point overlap across sorted blocks using their cluster-key `[min, max]` intervals.
fn max_overlap_depth(idxs: &[usize], blocks: &[&ReclusterBlock]) -> usize {
    let (mut unbounded, mut events) = (0usize, Vec::with_capacity(idxs.len() * 2));
    for &i in idxs {
        let s = blocks[i].stats();
        if s.min().is_empty()
            || s.min().len() != s.max().len()
            || ScalarSlice(s.min()) > ScalarSlice(s.max())
        {
            unbounded += 1;
            continue;
        }
        events.push((s.min().as_slice(), 0u8));
        events.push((s.max().as_slice(), 1u8));
    }
    events.sort_unstable_by_key(|&(key, kind)| (ScalarSlice(key), kind));
    let (mut cur, mut peak) = (0usize, 0usize);
    for (_, kind) in events {
        if kind == 0 {
            cur += 1;
            peak = peak.max(cur);
        } else {
            cur -= 1;
        }
    }
    unbounded.saturating_add(peak)
}

fn group_has_mergeable_inverted_index(
    specs: &[Arc<dyn BlockIndexSpec>],
    idxs: &[usize],
    blocks: &[&ReclusterBlock],
) -> Result<bool> {
    if specs.is_empty() || idxs.is_empty() {
        return Ok(false);
    }
    let mut sources = Vec::with_capacity(idxs.len());
    let mut total_rows = 0u64;
    for &i in idxs {
        let meta = &blocks[i].meta;
        let Ok(num_rows) = u32::try_from(meta.row_count) else {
            return Ok(false);
        };
        total_rows += u64::from(num_rows);
        sources.push(BlockIndexMergeSource {
            num_rows,
            indexes: meta.inverted_index_metas.as_deref().unwrap_or(&[]),
        });
    }
    if total_rows == 0 {
        return Ok(false);
    }
    for spec in specs {
        if spec.prepare_merge(&sources)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn estimate_lineage_stream_costs(
    group_idxs: &[usize],
    blocks: &[&ReclusterBlock],
    key_leaf_ids: &HashSet<ColumnId>,
    whole_field_leaf_ids: &HashSet<ColumnId>,
    relax_ratio: bool,
) -> Option<LineageStreamCosts> {
    if group_idxs.is_empty()
        || !group_idxs
            .iter()
            .all(|&i| matches!(blocks[i].stats, ReclusterBlockStats::Original))
    {
        return None;
    }
    let step = (group_idxs.len() / 32).max(1);
    let (mut samples, mut sum_blk, mut sum_over, mut sum_key) = (0u128, 0u128, 0u128, 0u128);
    for &i in group_idxs.iter().step_by(step).take(32) {
        let m = &blocks[i].meta;
        if m.row_count == 0 || m.block_size == 0 {
            continue;
        }
        let (blk_sz, file_sz) = (m.block_size as u128, m.file_size.max(1) as u128);
        let col_cap = (LINEAGE_COL_OVERSHOOT_CAP as u128)
            .max(blk_sz.div_ceil(file_sz).saturating_mul(1 << 20));
        let (mut over, mut key_b) = (0u128, 0u128);
        let mut visit = |id: &ColumnId, len: u64| {
            let uncomp = (len as u128).saturating_mul(blk_sz) / file_sz;
            if key_leaf_ids.contains(id) {
                key_b += uncomp;
            } else if whole_field_leaf_ids.contains(id) {
                over += uncomp;
            } else {
                over += uncomp.min(col_cap);
            }
        };
        if m.column_groups.is_empty() {
            for (id, cm) in &m.col_metas {
                visit(id, cm.offset_length().1);
            }
        } else {
            for g in &m.column_groups {
                for (id, cm) in &g.leaf_column_metas {
                    visit(id, cm.offset_length().1);
                }
            }
        }
        if over == 0 && key_b == 0 {
            return None;
        }
        sum_blk += blk_sz;
        sum_over += over;
        sum_key += key_b;
        samples += 1;
    }
    if samples == 0 {
        return None;
    }
    let (avg_blk, avg_over, avg_key) = (
        (sum_blk / samples) as usize,
        (sum_over / samples) as usize,
        (sum_key / samples) as usize,
    );
    (relax_ratio || avg_over.saturating_add(avg_key).saturating_mul(2) <= avg_blk).then_some(
        LineageStreamCosts {
            avg_blk,
            avg_over: avg_over.max(avg_blk.min(1 << 20)).max(1),
            avg_key,
            avg_idx_writer: 0,
            avg_idx_resident: 0,
            index_lineage_per_row: 0,
        },
    )
}

fn apply_lineage_index_merge_costs(
    costs: &mut LineageStreamCosts,
    specs: &[Arc<dyn BlockIndexSpec>],
    group_idxs: &[usize],
    blocks: &[&ReclusterBlock],
    thresholds: &BlockThresholds,
) {
    if group_idxs.is_empty() {
        return;
    }
    let (mut total_rows, mut total_bytes, mut total_compressed, mut total_inv_bytes) =
        (0usize, 0usize, 0usize, 0u64);
    let mut per_index_bytes: HashMap<&str, u64> = HashMap::new();
    for spec in specs {
        if let Some(name) = spec.index_name() {
            per_index_bytes.entry(name).or_insert(0);
        }
    }
    for &i in group_idxs {
        let m = &blocks[i].meta;
        total_rows = total_rows.saturating_add(m.row_count as usize);
        total_bytes = total_bytes.saturating_add(m.block_size as usize);
        total_compressed = total_compressed.saturating_add(m.file_size as usize);
        total_inv_bytes = total_inv_bytes.saturating_add(m.inverted_index_size.unwrap_or(0));
        if let Some(metas) = m.inverted_index_metas.as_deref() {
            for meta in metas {
                if let Some(sum) = per_index_bytes.get_mut(meta.index_name.as_str()) {
                    *sum = sum.saturating_add(meta.size);
                }
            }
        }
    }
    costs.index_lineage_per_row = INDEX_MERGE_LINEAGE_BYTES_PER_ROW;
    let max_single_index_bytes = per_index_bytes
        .into_values()
        .max()
        .filter(|&sz| sz > 0)
        .unwrap_or(total_inv_bytes);
    costs.avg_idx_resident = (max_single_index_bytes as usize).div_ceil(group_idxs.len());
    if total_rows == 0 || total_bytes == 0 || total_compressed == 0 {
        return;
    }
    let (rpb, bpb) = thresholds.calc_rows_for_recluster(total_rows, total_bytes, total_compressed);
    let est_outputs = total_rows
        .div_ceil(rpb.max(1))
        .max(total_bytes.div_ceil(bpb.max(1)))
        .max(1);
    let total_writer_bytes = estimate_index_merge_writer_bytes(est_outputs, max_single_index_bytes);
    costs.avg_idx_writer = total_writer_bytes.div_ceil(group_idxs.len());
}

/// The window of a gather of `idxs`, which holds each of their bytes at most as source column, in
/// the gathered block and twice in a serializer.
fn window_bytes_of(idxs: &[usize], blocks: &[&ReclusterBlock], window_bytes: usize) -> usize {
    idxs.iter()
        .map(|&i| blocks[i].meta.block_size as usize)
        .fold(0usize, usize::saturating_add)
        .saturating_mul(4)
        .min(window_bytes)
}

fn lineage_peak_mem(
    idxs: &[usize],
    blocks: &[&ReclusterBlock],
    costs: LineageStreamCosts,
    window_outputs: usize,
    window_bytes: usize,
) -> usize {
    if idxs.is_empty() {
        return 0;
    }
    let lineage_bytes = idxs
        .iter()
        .map(|&i| blocks[i].meta.row_count as usize)
        .fold(0usize, usize::saturating_add)
        .saturating_mul(8usize.saturating_add(costs.index_lineage_per_row));
    let key_bytes = idxs.len().saturating_mul(costs.avg_key);
    let active_runs = max_overlap_depth(idxs, blocks)
        .saturating_add(window_outputs.saturating_mul(2))
        .min(idxs.len());
    let idx_mem_bytes = idxs
        .len()
        .saturating_mul(costs.avg_idx_writer.saturating_add(costs.avg_idx_resident));
    window_bytes_of(idxs, blocks, window_bytes)
        .saturating_add(active_runs.saturating_mul(costs.avg_over))
        .saturating_add(key_bytes)
        .saturating_add(lineage_bytes)
        .saturating_add(idx_mem_bytes)
}

/// Estimates per-node peak memory under Virtual Key-Range (`[lo, hi)`) slicing across `k` slices:
/// output lineage and index `OutputWriter` buffers scale with `1 / k` surviving rows on each node,
/// while opened source key columns and source index directories cover the intersecting blocks.
fn vkr_node_peak_mem(
    node_idxs: &[usize],
    blocks: &[&ReclusterBlock],
    costs: LineageStreamCosts,
    slices: usize,
    window_outputs: usize,
    window_bytes: usize,
) -> usize {
    if node_idxs.is_empty() {
        return 0;
    }
    let k = slices.max(1);
    let total_rows = node_idxs
        .iter()
        .map(|&i| blocks[i].meta.row_count as usize)
        .fold(0usize, usize::saturating_add);
    let slice_rows = total_rows.div_ceil(k);
    // `LineageMerge::visit_type` and (sequentially) `RowMapping::build_with_removed` each allocate
    // `8 B/row` across all source rows in `node_idxs`, while output `plan.lineage` (`8 B`) +
    // output index `SourceRows` (`12 B`) scale with `slice_rows` (`1 / k`).
    let slice_lineage_per_row =
        8usize.saturating_add(costs.index_lineage_per_row.saturating_sub(8));
    let lineage_bytes = total_rows
        .saturating_mul(8)
        .saturating_add(slice_rows.saturating_mul(slice_lineage_per_row));
    let key_bytes = node_idxs.len().saturating_mul(costs.avg_key);
    let active_runs = max_overlap_depth(node_idxs, blocks)
        .saturating_add(window_outputs.saturating_mul(2))
        .min(node_idxs.len());
    let idx_writer = node_idxs
        .len()
        .saturating_mul(costs.avg_idx_writer)
        .div_ceil(k);
    let idx_resident = node_idxs.len().saturating_mul(costs.avg_idx_resident);
    window_bytes_of(node_idxs, blocks, window_bytes)
        .saturating_add(active_runs.saturating_mul(costs.avg_over))
        .saturating_add(key_bytes)
        .saturating_add(lineage_bytes)
        .saturating_add(idx_writer)
        .saturating_add(idx_resident)
}

fn cap_indices_by_segments(
    idxs: &[usize],
    blocks: &[&ReclusterBlock],
    max_segs: usize,
) -> Vec<usize> {
    let mut segs = HashSet::new();
    idxs.iter()
        .copied()
        .filter(|&i| {
            let s = blocks[i].index.segment_idx;
            segs.contains(&s) || (segs.len() < max_segs && segs.insert(s))
        })
        .collect()
}

fn select_lineage_wave_indices(
    group_idxs: &[usize],
    blocks: &[&ReclusterBlock],
    costs: LineageStreamCosts,
    window_outputs: usize,
    window_bytes: usize,
    mem_budget: usize,
    max_segs: usize,
) -> Vec<usize> {
    let mut cands = cap_indices_by_segments(group_idxs, blocks, max_segs);
    let fits = |n: usize| {
        lineage_peak_mem(&cands[..n], blocks, costs, window_outputs, window_bytes) <= mem_budget
    };
    if cands.is_empty() || fits(cands.len()) {
        return cands;
    }
    if !fits(1) {
        return Vec::new();
    }
    let (mut lo, mut hi) = (1usize, cands.len());
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if fits(mid) {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    cands.truncate(lo);
    cands
}

type EncodedKeyRange = (Vec<u8>, Vec<u8>);
type NodeLineageSlice = (Vec<usize>, Option<Vec<u8>>, Option<Vec<u8>>);
type LineageWavePlan = (Vec<usize>, Vec<NodeLineageSlice>);

pub fn build_key_desc(key_types: &[DataType]) -> Result<SortKeyDescription> {
    let fields = key_types
        .iter()
        .enumerate()
        .map(|(i, ty)| DataField::new(&format!("__ck_{i}"), ty.clone()))
        .collect();
    let descs: Vec<_> = (0..key_types.len())
        .map(|offset| SortColumnDescription {
            offset,
            asc: true,
            nulls_first: false,
        })
        .collect();
    SortKeyDescription::new(descs.into(), DataSchemaRefExt::create(fields), false)
}

fn type_contains_nested_float(ty: &DataType) -> bool {
    match ty {
        DataType::Nullable(inner) => type_contains_nested_float(inner),
        DataType::Array(inner) => {
            matches!(
                inner.as_ref(),
                DataType::Number(NumberDataType::Float32 | NumberDataType::Float64)
            ) || type_contains_nested_float(inner)
        }
        DataType::Tuple(fields) => fields.iter().any(|f| {
            matches!(
                f,
                DataType::Number(NumberDataType::Float32 | NumberDataType::Float64)
            ) || type_contains_nested_float(f)
        }),
        DataType::Map(kv) => type_contains_nested_float(kv),
        _ => false,
    }
}

/// Widens persisted `±0.0` float bounds (`-0.0` for `min`, `+0.0` for `max`) so bitwise
/// `VariableRowConverter` split keys at `+0.0` never prune a block whose `OrderedFloat` stats
/// stored `-0.0`, and returns `None` for `NaN` or nested compound floats (unbounded fallback).
fn normalize_encoded_bound_scalar<'a>(
    sc: ScalarRef<'a>,
    ty: &DataType,
    is_max: bool,
) -> Option<ScalarRef<'a>> {
    if type_contains_nested_float(ty) {
        return None;
    }
    match sc {
        ScalarRef::Number(NumberScalar::Float32(v)) => {
            if v.is_nan() {
                None
            } else if v.0 == 0.0 {
                let z = if is_max { 0.0f32 } else { -0.0f32 };
                Some(ScalarRef::Number(NumberScalar::Float32(F32::from(z))))
            } else {
                Some(sc)
            }
        }
        ScalarRef::Number(NumberScalar::Float64(v)) => {
            if v.is_nan() {
                None
            } else if v.0 == 0.0 {
                let z = if is_max { 0.0f64 } else { -0.0f64 };
                Some(ScalarRef::Number(NumberScalar::Float64(F64::from(z))))
            } else {
                Some(sc)
            }
        }
        _ => Some(sc),
    }
}

fn encode_block_min_max_keys(
    indices: &[usize],
    blocks: &[&ReclusterBlock],
    key_types: &[DataType],
) -> Result<Vec<Option<EncodedKeyRange>>> {
    let mut out = vec![None; indices.len()];
    if key_types.is_empty() || indices.is_empty() {
        return Ok(out);
    }
    let mut enc_pos = Vec::with_capacity(indices.len());
    let mut builders: Vec<_> = key_types
        .iter()
        .map(|ty| ColumnBuilder::with_capacity(ty, indices.len() * 2))
        .collect();
    for (pos, &idx) in indices.iter().enumerate() {
        let s = blocks[idx].stats();
        let ok = matches!(blocks[idx].stats, ReclusterBlockStats::Original)
            && s.level >= 0
            && s.min().len() == key_types.len()
            && s.max().len() == key_types.len()
            && s.min()
                .iter()
                .chain(s.max())
                .zip(key_types.iter().cycle())
                .all(|(sc, ty)| !matches!(sc, Scalar::Null) || ty.is_nullable());
        if !ok {
            continue;
        }
        let mut norm_bounds = Vec::with_capacity(key_types.len());
        let mut valid_bounds = true;
        for ((mn, mx), ty) in s.min().iter().zip(s.max()).zip(key_types) {
            let (Some(n_mn), Some(n_mx)) = (
                normalize_encoded_bound_scalar(mn.as_ref(), ty, false),
                normalize_encoded_bound_scalar(mx.as_ref(), ty, true),
            ) else {
                valid_bounds = false;
                break;
            };
            norm_bounds.push((n_mn, n_mx));
        }
        if !valid_bounds {
            continue;
        }
        for (b, (mn, mx)) in builders.iter_mut().zip(norm_bounds) {
            b.push(mn);
            b.push(mx);
        }
        enc_pos.push(pos);
    }
    if !enc_pos.is_empty() {
        let conv = VariableRowConverter::new(build_key_desc(key_types)?)?;
        let entries = builders
            .into_iter()
            .map(|b| BlockEntry::Column(b.build()))
            .collect();
        let enc = conv.convert(&DataBlock::new(entries, enc_pos.len() * 2))?;
        for (i, &pos) in enc_pos.iter().enumerate() {
            let (mn, mx) = (enc.row(i * 2), enc.row(i * 2 + 1));
            if mn <= mx {
                out[pos] = Some((mn.to_vec(), mx.to_vec()));
            }
        }
    }
    Ok(out)
}

fn cap_per_node_by_segments(
    per_node: Vec<Vec<usize>>,
    blocks: &[&ReclusterBlock],
    max_segs: usize,
) -> (Vec<usize>, Vec<Vec<usize>>) {
    let nodes = per_node.len();
    let (mut cur, mut kept, mut segs) =
        (vec![0usize; nodes], vec![Vec::new(); nodes], HashSet::new());
    loop {
        let mut progressed = false;
        for n in 0..nodes {
            while cur[n] < per_node[n].len() {
                let idx = per_node[n][cur[n]];
                cur[n] += 1;
                let s = blocks[idx].index.segment_idx;
                if segs.contains(&s) || (segs.len() < max_segs && segs.insert(s)) {
                    kept[n].push(idx);
                    progressed = true;
                    break;
                }
            }
        }
        if !progressed {
            break;
        }
    }
    for v in &mut kept {
        if v.len() < 2 || max_overlap_depth(v, blocks) < 2 {
            v.clear();
        }
    }
    let all = kept.iter().flatten().copied().collect();
    (all, kept)
}

type EncodedRange<'a> = (usize, &'a [u8], &'a [u8]);

fn connected_key_components<'a, 'b>(sorted: &'b [EncodedRange<'a>]) -> Vec<&'b [EncodedRange<'a>]> {
    if sorted.is_empty() {
        return Vec::new();
    }
    let (mut comps, mut start, mut cur_max) = (Vec::new(), 0usize, sorted[0].2);
    for (pos, &(_, mn, mx)) in sorted.iter().enumerate().skip(1) {
        if cur_max < mn {
            comps.push(&sorted[start..pos]);
            start = pos;
            cur_max = mx;
        } else if mx > cur_max {
            cur_max = mx;
        }
    }
    comps.push(&sorted[start..]);
    comps
}

fn restrict_to_hotspot_component(
    group_idxs: &[usize],
    peak_set: Option<&HashSet<usize>>,
    blocks: &[&ReclusterBlock],
    key_types: &[DataType],
) -> Result<Vec<usize>> {
    let encoded = encode_block_min_max_keys(group_idxs, blocks, key_types)?;
    let sorted = sorted_encoded_ranges(group_idxs, &encoded);
    if sorted.len() < group_idxs.len() {
        return Ok(group_idxs.to_vec());
    }
    let comps = connected_key_components(&sorted);
    if comps.len() <= 1 {
        return Ok(group_idxs.to_vec());
    }
    let best: HashSet<usize> = comps
        .into_iter()
        .max_by_key(|c| {
            (
                peak_set.map_or(0, |pc| c.iter().filter(|(i, _, _)| pc.contains(i)).count()),
                c.len(),
            )
        })
        .unwrap_or_default()
        .iter()
        .map(|&(i, _, _)| i)
        .collect();
    Ok(group_idxs
        .iter()
        .copied()
        .filter(|i| best.contains(i))
        .collect())
}

fn sorted_encoded_ranges<'a>(
    idxs: &[usize],
    encoded: &'a [Option<EncodedKeyRange>],
) -> Vec<EncodedRange<'a>> {
    let mut out: Vec<_> = encoded
        .iter()
        .enumerate()
        .filter_map(|(p, kv)| {
            kv.as_ref()
                .map(|(mn, mx)| (idxs[p], mn.as_slice(), mx.as_slice()))
        })
        .collect();
    out.sort_unstable_by(|a, b| a.1.cmp(b.1).then(a.2.cmp(b.2)));
    out
}

fn partition_range_for_nodes(
    sorted: &[EncodedRange<'_>],
    blocks: &[&ReclusterBlock],
    k: usize,
) -> Option<(Vec<Vec<usize>>, u128)> {
    if k < 2 || sorted.len() < k * 2 {
        return None;
    }
    let mut prefix_bytes = Vec::with_capacity(sorted.len());
    let mut prefix_max = Vec::with_capacity(sorted.len());
    let (mut total_b, mut cur_max) = (0u128, sorted[0].2);
    for &(idx, _, mx) in sorted {
        total_b += blocks[idx].meta.block_size as u128;
        cur_max = cur_max.max(mx);
        prefix_bytes.push(total_b);
        prefix_max.push(cur_max);
    }
    if total_b == 0 {
        return None;
    }
    let slack_b = total_b / (k as u128 * 4);
    let (mut splits, mut prev) = (Vec::with_capacity(k - 1), 0usize);
    for s in 1..k {
        if prev + 1 >= sorted.len() {
            break;
        }
        let target_b = (total_b * s as u128) / k as u128;
        let target_pos =
            (prefix_bytes.partition_point(|&b| b < target_b) + 1).clamp(prev + 1, sorted.len() - 1);
        let lo = (prefix_bytes.partition_point(|&b| b < target_b.saturating_sub(slack_b)) + 1)
            .clamp(prev + 1, sorted.len() - 1);
        let hi = (prefix_bytes.partition_point(|&b| b <= target_b.saturating_add(slack_b)) + 1)
            .clamp(lo, sorted.len() - 1);
        let (pos, key) = match (lo..=hi)
            .filter(|&p| prefix_max[p - 1] < sorted[p].1)
            .min_by_key(|&p| prefix_bytes[p - 1].abs_diff(target_b))
        {
            Some(p) => (p, prefix_max[p - 1]),
            None => (target_pos, sorted[target_pos].1),
        };
        prev = pos;
        splits.push(key);
    }
    splits.sort_unstable();
    splits.dedup();
    if splits.is_empty() {
        return None;
    }
    let (mut buckets, mut node_b, mut local_b) = (vec![Vec::new(); k], vec![0u128; k], 0u128);
    for &(idx, mn, mx) in sorted {
        let lo_n = splits.partition_point(|&s| s < mn).min(k - 1);
        let hi_n = splits.partition_point(|&s| s < mx).min(k - 1);
        if lo_n == hi_n {
            let sz = blocks[idx].meta.block_size as u128;
            buckets[lo_n].push(idx);
            node_b[lo_n] += sz;
            local_b += sz;
        }
    }
    let max_share = (100 / k + 20).min(75) as u128;
    let active_buckets = buckets.iter().filter(|b| b.len() >= 2).count();
    (local_b > 0
        && active_buckets >= 2
        && local_b * 100 >= total_b * 80
        && node_b.into_iter().max().unwrap_or(0) * 100 <= local_b * max_share)
        .then_some((buckets, local_b))
}

/// Plans a zero-sampling multi-node lineage wave (`nodes >= 2`):
/// - `allow_sharded_premerge = false`: Mode 1 only (disjoint block-range components, 1-round final).
/// - `allow_sharded_premerge = true`: Mode 2 only (block-sharded pre-merge for >64 deeply overlapping blocks).
#[allow(clippy::too_many_arguments)]
fn plan_multi_node_lineage_wave(
    group_opt: Option<ReclusterGroup>,
    group_idxs: &[usize],
    peak_set: Option<&HashSet<usize>>,
    blocks: &[&ReclusterBlock],
    key_types: &[DataType],
    costs: LineageStreamCosts,
    nodes: usize,
    window_outputs: usize,
    window_bytes: usize,
    mem_budget: usize,
    min_blocks: usize,
    max_segs: usize,
    prefer_index_merge: bool,
    sharded_premerge_only: bool,
) -> Result<Option<LineageWavePlan>> {
    let finalize = |buckets: Vec<Vec<usize>>| -> Option<LineageWavePlan> {
        let per_node = buckets
            .into_iter()
            .map(|b| {
                if b.len() < 2 || max_overlap_depth(&b, blocks) < 2 {
                    Vec::new()
                } else {
                    select_lineage_wave_indices(
                        &b,
                        blocks,
                        costs,
                        window_outputs,
                        window_bytes,
                        mem_budget,
                        max_segs,
                    )
                }
            })
            .collect();
        let (sel, per_node) = cap_per_node_by_segments(per_node, blocks, max_segs);
        let ok = sel.len() >= min_blocks
            && peak_set.is_none_or(|pc| sel.iter().filter(|i| pc.contains(i)).count() >= 2);
        ok.then(|| {
            let slices = per_node
                .into_iter()
                .map(|idxs| (idxs, None, None))
                .collect();
            (sel, slices)
        })
    };

    if !sharded_premerge_only {
        let encoded = encode_block_min_max_keys(group_idxs, blocks, key_types)?;
        let valid = sorted_encoded_ranges(group_idxs, &encoded);
        if valid.len() >= min_blocks {
            let all_valid = valid.len() == group_idxs.len();
            let raw_comps = if all_valid {
                connected_key_components(&valid)
            } else {
                vec![valid.as_slice()]
            };
            let mut active: Vec<(&[EncodedRange<'_>], usize, u128)> = raw_comps
                .into_iter()
                .filter(|c| c.len() >= 2)
                .map(|c| {
                    let hits = peak_set
                        .map_or(0, |pc| c.iter().filter(|(i, _, _)| pc.contains(i)).count());
                    let bytes: u128 = c
                        .iter()
                        .map(|&(i, _, _)| blocks[i].meta.block_size as u128)
                        .sum();
                    (c, hits, bytes)
                })
                .collect();
            if !active.is_empty() {
                active.sort_unstable_by_key(|&(_, hits, bytes)| Reverse((hits, bytes)));
                let mut slots = vec![0usize; active.len()];
                slots[0] = 1;
                for _ in 1..nodes {
                    let Some(best) = active
                        .iter()
                        .enumerate()
                        .filter(|&(i, &(c, _, _))| slots[i] == 0 || c.len() >= (slots[i] + 1) * 4)
                        .max_by_key(|&(i, &(_, hits, bytes))| {
                            (
                                bytes / (slots[i] as u128 + 1),
                                usize::from(slots[i] == 0),
                                hits,
                            )
                        })
                        .map(|(i, _)| i)
                    else {
                        break;
                    };
                    slots[best] += 1;
                }
                let (mut buckets, mut selected_b, mut local_b) =
                    (Vec::with_capacity(nodes), 0u128, 0u128);
                for (&(comp, _, comp_b), &k) in active.iter().zip(&slots) {
                    if k == 0 {
                        continue;
                    }
                    selected_b += comp_b;
                    if k == 1 {
                        buckets.push(comp.iter().map(|&(i, _, _)| i).collect());
                        local_b += comp_b;
                    } else if let Some((parts, part_b)) = partition_range_for_nodes(comp, blocks, k)
                    {
                        buckets.extend(parts);
                        local_b += part_b;
                    } else {
                        buckets.push(comp.iter().map(|&(i, _, _)| i).collect());
                        local_b += comp_b;
                    }
                }
                buckets.resize_with(nodes, Vec::new);
                let base_b = if all_valid {
                    selected_b
                } else {
                    group_idxs
                        .iter()
                        .map(|&i| blocks[i].meta.block_size as u128)
                        .sum()
                };
                let max_share = (100 / nodes + 25).min(75) as u128;
                if local_b > 0
                    && local_b * 100 >= base_b * 80
                    && let Some((sel, per_node)) = finalize(buckets)
                {
                    let per_node_b: Vec<u128> = per_node
                        .iter()
                        .map(|(v, _, _)| {
                            v.iter()
                                .map(|&i| blocks[i].meta.block_size as u128)
                                .sum::<u128>()
                        })
                        .collect();
                    let final_b: u128 = per_node_b.iter().copied().sum();
                    if final_b > 0
                        && per_node_b.into_iter().max().unwrap_or(0) * 100 <= final_b * max_share
                    {
                        return Ok(Some((sel, per_node)));
                    }
                }
            }
        }
        return Ok(None);
    }

    if (costs.avg_over.saturating_mul(6) <= costs.avg_blk || prefer_index_merge)
        && max_overlap_depth(group_idxs, blocks) >= nodes.saturating_mul(4)
    {
        let cands = cap_indices_by_segments(group_idxs, blocks, max_segs);
        let mut shards = vec![Vec::new(); nodes];
        for (pos, &idx) in cands.iter().enumerate() {
            shards[pos % nodes].push(idx);
        }
        if let Some((sel, per_node)) = finalize(shards)
            && (matches!(group_opt, Some(ReclusterGroup::Level(0))) || sel.len() == cands.len())
        {
            return Ok(Some((sel, per_node)));
        }
    }
    Ok(None)
}

/// Mode 3: Partitions `2+` overlapping sorted blocks across `nodes` using sampled quantile
/// split keys into strictly disjoint half-open Virtual Key-Ranges `[lo, hi)`.
/// Every block whose `[min, max]` intersects `[lo, hi)` is included in that node's slice; blocks
/// outside `[lo, hi)` are pruned completely without opening on S3.
pub fn partition_sampled_virtual_key_ranges(
    sel_idxs: &[usize],
    encoded_bounds: &[Option<EncodedKeyRange>],
    mut split_keys: Vec<Vec<u8>>,
    nodes: usize,
) -> Option<Vec<NodeLineageSlice>> {
    if nodes < 2 || sel_idxs.len() < 2 || sel_idxs.len() != encoded_bounds.len() {
        return None;
    }
    split_keys.sort_unstable();
    split_keys.dedup();
    if split_keys.is_empty() || split_keys.len() >= nodes {
        split_keys.truncate(nodes.saturating_sub(1));
    }
    if split_keys.is_empty() {
        return None;
    }
    let active_slices = split_keys.len() + 1;
    let mut slices = Vec::with_capacity(nodes);
    let mut covered = vec![false; sel_idxs.len()];

    for s in 0..active_slices {
        let lo = (s > 0).then(|| split_keys[s - 1].clone());
        let hi = (s < split_keys.len()).then(|| split_keys[s].clone());
        let mut node_idxs = Vec::new();
        for (pos, &idx) in sel_idxs.iter().enumerate() {
            let intersects = match &encoded_bounds[pos] {
                Some((mn, mx)) => {
                    lo.as_ref().is_none_or(|l| mx.as_slice() >= l.as_slice())
                        && hi.as_ref().is_none_or(|h| mn.as_slice() < h.as_slice())
                }
                // Unbounded sentinel (e.g. truncated String max overflow): include in every slice;
                // `LineageSource` row-level `[lo, hi)` filtering preserves exact row partitioning.
                None => true,
            };
            if intersects {
                covered[pos] = true;
                node_idxs.push(idx);
            }
        }
        slices.push((node_idxs, lo, hi));
    }
    let non_empty = slices.iter().filter(|(v, _, _)| !v.is_empty()).count();
    if non_empty < 2 || !covered.into_iter().all(|c| c) {
        return None;
    }
    slices.resize_with(nodes, || (Vec::new(), None, None));
    Some(slices)
}

fn select_vkr_wave_indices(
    comp_idxs: &[usize],
    blocks: &[&ReclusterBlock],
    costs: LineageStreamCosts,
    slices: usize,
    window_outputs: usize,
    window_bytes: usize,
    mem_budget: usize,
    max_segs: usize,
) -> Vec<usize> {
    let mut cands = cap_indices_by_segments(comp_idxs, blocks, max_segs);
    let fits = |n: usize| {
        vkr_node_peak_mem(
            &cands[..n],
            blocks,
            costs,
            slices,
            window_outputs,
            window_bytes,
        ) <= mem_budget
    };
    if cands.is_empty() || fits(cands.len()) {
        return cands;
    }
    if !fits(2.min(cands.len())) {
        return Vec::new();
    }
    let (mut lo, mut hi) = (2usize, cands.len());
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if fits(mid) {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    cands.truncate(lo);
    cands
}

fn estimate_block_comp(blk: &ReclusterBlock) -> usize {
    let (u, c) = (blk.meta.block_size as usize, blk.meta.file_size as usize);
    if c > 0 {
        let pct = match blk.meta.compression {
            Compression::Zstd | Compression::Gzip => 215,
            Compression::Lz4 | Compression::Lz4Raw | Compression::Snappy => 140,
            Compression::None => 100,
        };
        c.saturating_mul(pct).saturating_div(100).min(u)
    } else {
        u
    }
}

fn estimate_candidates_phase_a_comp(
    candidates: &[usize],
    blocks: &[&ReclusterBlock],
    nodes: usize,
) -> Vec<usize> {
    let mut est: Vec<_> = candidates
        .iter()
        .map(|&i| estimate_block_comp(blocks[i]))
        .collect();
    let slots_per_node = if nodes == 1 { 16 } else { 4 };
    let slots = nodes.saturating_mul(slots_per_node);
    if candidates.len() < slots * 2 {
        return est;
    }
    let is_valid = |b: &ReclusterBlock| {
        let s = b.stats();
        matches!(b.stats, ReclusterBlockStats::Original)
            && !s.min().is_empty()
            && s.min().len() == s.max().len()
    };
    let mut mins: Vec<_> = candidates
        .iter()
        .filter(|&&i| is_valid(blocks[i]))
        .map(|&i| ScalarSlice(blocks[i].stats().min()))
        .collect();
    if mins.len() < slots * 2 {
        return est;
    }
    mins.sort_unstable();
    let splits: Vec<_> = (1..slots).map(|i| mins[(mins.len() * i) / slots]).collect();
    for (pos, &i) in candidates.iter().enumerate() {
        if is_valid(blocks[i]) {
            let s = blocks[i].stats();
            let lo = splits.partition_point(|&b| b < ScalarSlice(s.min()));
            let hi = splits.partition_point(|&b| b <= ScalarSlice(s.max()));
            if lo / slots_per_node == hi / slots_per_node && hi.saturating_sub(lo) <= 1 {
                est[pos] = (est[pos] / 8).max(1);
            }
        }
    }
    est
}

fn choose_buckets_per_node(
    nodes: usize,
    max_threads: usize,
    total_bytes: usize,
    est_output_blocks: usize,
    target_bucket_bytes: usize,
) -> usize {
    let nodes = nodes.max(1);
    let target = target_bucket_bytes.max(16 << 20);
    let by_bytes = total_bytes.div_ceil(nodes).div_ceil(target).max(1);
    let max_by_blocks = (est_output_blocks / (nodes * MIN_BLOCKS_PER_RANGE_BUCKET)).max(1);
    by_bytes
        .max(max_threads.max(1).min(max_by_blocks))
        .clamp(1, MAX_BUCKETS_PER_NODE)
}

fn cross_level_base_level(selected: &[usize], blocks: &[&ReclusterBlock]) -> i32 {
    let max_lv = selected
        .iter()
        .map(|&i| blocks[i].stats().level)
        .max()
        .unwrap_or(0);
    if max_lv <= 1 {
        return max_lv;
    }
    let tot: u64 = selected.iter().map(|&i| blocks[i].meta.block_size).sum();
    let max_sz: u64 = selected
        .iter()
        .filter(|&&i| blocks[i].stats().level == max_lv)
        .map(|&i| blocks[i].meta.block_size)
        .sum();
    if max_sz * 2 >= tot {
        max_lv
    } else {
        max_lv - 1
    }
}

type ClassifiedWave = (Vec<Arc<BlockMeta>>, Vec<Vec<(Arc<BlockMeta>, u16, u16)>>);

fn classify_wave_blocks(
    selected: &[usize],
    blocks: &[&ReclusterBlock],
    key_types: &[DataType],
    split_keys: &[Vec<u8>],
    nodes: usize,
    bpn: usize,
    allow_tight: bool,
) -> Result<ClassifiedWave> {
    let total_buckets = nodes.saturating_mul(bpn).max(1);
    let mut bounds = vec![None; selected.len()];
    if allow_tight && !split_keys.is_empty() && !key_types.is_empty() {
        let max_b = total_buckets - 1;
        for (pos, kv) in encode_block_min_max_keys(selected, blocks, key_types)?
            .into_iter()
            .enumerate()
        {
            if let Some((mn, mx)) = kv {
                let lo = split_keys
                    .partition_point(|b| b.as_slice() < mn.as_slice())
                    .min(max_b);
                let hi = split_keys
                    .partition_point(|b| b.as_slice() <= mx.as_slice())
                    .min(max_b);
                if lo <= hi {
                    bounds[pos] = Some((lo, hi));
                }
            }
        }
    }

    let (mut phase_a, mut tight_by_node) =
        (Vec::with_capacity(selected.len()), vec![Vec::new(); nodes]);
    for (pos, &idx) in selected.iter().enumerate() {
        let blk = blocks[idx];
        if let Some((lo, hi)) = bounds[pos] {
            let (lo_n, hi_n) = ((lo / bpn).min(nodes - 1), (hi / bpn).min(nodes - 1));
            if lo_n == hi_n {
                let (lo_l, hi_l) = (lo - lo_n * bpn, hi - hi_n * bpn);
                if hi_l.saturating_sub(lo_l) <= MAX_TIGHT_BUCKET_SPAN && hi_l <= u16::MAX as usize {
                    tight_by_node[lo_n].push((blk.meta.clone(), lo_l as u16, hi_l as u16));
                    continue;
                }
            }
        }
        phase_a.push(blk.meta.clone());
    }
    for t in &mut tight_by_node {
        t.sort_unstable_by_key(|(_, lo, hi)| (*lo, *hi));
    }
    Ok((phase_a, tight_by_node))
}

fn select_wave_block_indices(
    candidates: &[usize],
    est_comp: &[usize],
    blocks: &[&ReclusterBlock],
    budgets: RangeWaveBudgets,
    max_sort_footprint: usize,
    max_segments: usize,
) -> Vec<usize> {
    let (tot_u, tot_r) = candidates.iter().fold((0usize, 0usize), |(u, r), &i| {
        (
            u.saturating_add(blocks[i].meta.block_size as usize),
            r.saturating_add(blocks[i].meta.row_count as usize),
        )
    });
    let tot_c: usize = est_comp.iter().copied().fold(0, usize::saturating_add);
    let seg_cnt = candidates
        .iter()
        .map(|&i| blocks[i].index.segment_idx)
        .collect::<HashSet<_>>()
        .len();
    if budgets.fits(tot_u, tot_c, true)
        && bucket_sort_footprint(tot_u, tot_r) <= max_sort_footprint
        && seg_cnt <= max_segments
    {
        return candidates.to_vec();
    }
    let (mut sel, mut u, mut r, mut c, mut used) =
        (Vec::new(), 0usize, 0usize, 0usize, HashSet::new());
    for (&i, &comp) in candidates.iter().zip(est_comp) {
        let s = blocks[i].index.segment_idx;
        if !used.contains(&s) && used.len() >= max_segments {
            continue;
        }
        let (nu, nr, nc) = (
            u.saturating_add(blocks[i].meta.block_size as usize),
            r.saturating_add(blocks[i].meta.row_count as usize),
            c.saturating_add(comp),
        );
        if !budgets.fits(nu, nc, false) || bucket_sort_footprint(nu, nr) > max_sort_footprint {
            continue;
        }
        sel.push(i);
        (u, r, c) = (nu, nr, nc);
        used.insert(s);
    }
    sel
}

struct SelectedWaveGroup {
    group_opt: Option<ReclusterGroup>,
    is_unordered: bool,
    is_small_compaction: bool,
    candidates: Vec<usize>,
    peak_set: Option<HashSet<usize>>,
}

fn scan_hotspot_candidates(
    props: &ReclusterProperties,
    group: ReclusterGroup,
    indices: &[usize],
    blocks: &[&ReclusterBlock],
) -> Option<(usize, Vec<usize>, HashSet<usize>)> {
    if indices.len() < 2
        || (indices.len() == 2
            && indices
                .iter()
                .all(|&i| blocks[i].stats().level >= MAX_RECLUSTER_LEVEL_FOR_TWO_BLOCKS))
    {
        return None;
    }
    let (peak, ordered) = HotspotScan::scan_hotspots(props, group, indices, blocks)?
        .range_wave_candidates(indices, props.depth_threshold)?;
    if peak < 2 || ordered.len() < 2 {
        return None;
    }
    let peak_covers: HashSet<_> = ordered
        .iter()
        .filter(|&&(_, c)| c)
        .map(|&(i, _)| i)
        .collect();
    (peak_covers.len() >= 2).then(|| {
        (
            peak,
            ordered.into_iter().map(|(i, _)| i).collect(),
            peak_covers,
        )
    })
}

fn pick_best_wave_group(
    scanner: &ReclusterScanner,
    groups: BTreeMap<(ReclusterGroup, ScalarSlice<'_>), Vec<usize>>,
    blocks: &[&ReclusterBlock],
    nodes: usize,
    budgets: RangeWaveBudgets,
    max_sort_footprint: usize,
    is_mv: bool,
    cross_level_fits: impl Fn(&[usize]) -> bool,
) -> Option<SelectedWaveGroup> {
    let props = &scanner.properties;
    // Priority tuple: `(is_small_compaction, is_unordered, is_cross_level, depth_or_count, bytes)`
    type WavePriority = (bool, bool, bool, usize, usize);
    let mut best: Option<(WavePriority, SelectedWaveGroup)> = None;
    let is_unord = |idxs: &[usize]| {
        idxs.iter()
            .any(|&i| matches!(blocks[i].stats, ReclusterBlockStats::Normalized(_)))
    };
    let has_small_compaction = groups
        .iter()
        .any(|((group, _), idxs)| scanner.merges_small_blocks(*group, idxs, blocks));

    if props.mode == ReclusterMode::Aggressive && !has_small_compaction {
        let mut by_part: BTreeMap<_, (usize, Vec<usize>)> = BTreeMap::new();
        for ((_, part), idxs) in &groups {
            let e = by_part.entry(*part).or_insert_with(|| (0, Vec::new()));
            e.0 += 1;
            e.1.extend_from_slice(idxs);
        }
        for (_, (cnt, idxs)) in by_part {
            if cnt < 2 || idxs.len() < 2 || is_unord(&idxs) {
                continue;
            }
            let Some((peak, cands, pc)) =
                scan_hotspot_candidates(props, ReclusterGroup::LowMaturity, &idxs, blocks)
            else {
                continue;
            };
            let tot_u: usize = cands
                .iter()
                .map(|&i| blocks[i].meta.block_size as usize)
                .sum();
            let tot_c: usize = estimate_candidates_phase_a_comp(&cands, blocks, nodes)
                .into_iter()
                .fold(0, usize::saturating_add);
            let segs = cands
                .iter()
                .map(|&i| blocks[i].index.segment_idx)
                .collect::<HashSet<_>>()
                .len();
            let prio = (false, false, true, peak, tot_u);
            if (budgets.fits(tot_u, tot_c, true) || cross_level_fits(&cands))
                && segs <= MAX_SEGMENT_LOCATIONS_PER_CLAIM
                && !only_moves_boundaries(&cands, blocks, &props.block_thresholds)
                && best.as_ref().is_none_or(|(bp, _)| prio > *bp)
            {
                best = Some((prio, SelectedWaveGroup {
                    group_opt: None,
                    is_unordered: false,
                    is_small_compaction: false,
                    candidates: cands,
                    peak_set: Some(pc),
                }));
            }
        }
    }

    for ((group, _), idxs) in groups {
        if idxs.is_empty() {
            continue;
        }
        // 1. Sub-threshold physical small-block compaction takes precedence over overlap depth
        //    gates so fragmented layouts converge before cross-level or overlap merges.
        if scanner.merges_small_blocks(group, &idxs, blocks) {
            let bytes: usize = idxs
                .iter()
                .map(|&i| blocks[i].meta.block_size as usize)
                .sum();
            let unord = is_unord(&idxs);
            let prio = (true, unord, false, idxs.len(), bytes);
            if best.as_ref().is_none_or(|(bp, _)| prio > *bp) {
                best = Some((prio, SelectedWaveGroup {
                    group_opt: Some(group),
                    is_unordered: unord,
                    is_small_compaction: true,
                    candidates: idxs,
                    peak_set: None,
                }));
            }
            continue;
        }

        // 2. Unordered (`Normalized`) blocks (`1+` for standard tables, `2+` for MVs).
        if is_unord(&idxs) {
            let (ordered, mut unord_idxs): (Vec<_>, Vec<_>) = if is_mv {
                (Vec::new(), idxs)
            } else {
                idxs.into_iter()
                    .partition(|&i| matches!(blocks[i].stats, ReclusterBlockStats::Original))
            };
            unord_idxs.retain(|&i| {
                let m = &blocks[i].meta;
                (m.block_size as usize) <= budgets.max_uncomp
                    && bucket_sort_footprint(m.block_size as usize, m.row_count as usize)
                        <= max_sort_footprint
            });
            if (!is_mv && !unord_idxs.is_empty()) || (is_mv && unord_idxs.len() >= 2) {
                let bytes: usize = unord_idxs
                    .iter()
                    .map(|&i| blocks[i].meta.block_size as usize)
                    .sum();
                let prio = (false, true, false, unord_idxs.len(), bytes);
                if best.as_ref().is_none_or(|(bp, _)| prio > *bp) {
                    best = Some((prio, SelectedWaveGroup {
                        group_opt: Some(group),
                        is_unordered: true,
                        is_small_compaction: false,
                        candidates: unord_idxs,
                        peak_set: None,
                    }));
                }
                continue;
            }
            if ordered.len() >= 2
                && let Some((peak, cands, pc)) =
                    scan_hotspot_candidates(props, group, &ordered, blocks)
                && !only_moves_boundaries(&cands, blocks, &props.block_thresholds)
            {
                let bytes: usize = cands
                    .iter()
                    .map(|&i| blocks[i].meta.block_size as usize)
                    .sum();
                let prio = (false, false, false, peak, bytes);
                if best.as_ref().is_none_or(|(bp, _)| prio > *bp) {
                    best = Some((prio, SelectedWaveGroup {
                        group_opt: Some(group),
                        is_unordered: false,
                        is_small_compaction: false,
                        candidates: cands,
                        peak_set: Some(pc),
                    }));
                }
            }
            continue;
        }

        // 3. Ordered (`Original`) overlapping blocks (`2+` blocks).
        if let Some((peak, cands, pc)) = scan_hotspot_candidates(props, group, &idxs, blocks)
            && !only_moves_boundaries(&cands, blocks, &props.block_thresholds)
        {
            let bytes: usize = cands
                .iter()
                .map(|&i| blocks[i].meta.block_size as usize)
                .sum();
            let prio = (false, false, false, peak, bytes);
            if best.as_ref().is_none_or(|(bp, _)| prio > *bp) {
                best = Some((prio, SelectedWaveGroup {
                    group_opt: Some(group),
                    is_unordered: false,
                    is_small_compaction: false,
                    candidates: cands,
                    peak_set: Some(pc),
                }));
            }
        }
    }
    best.map(|(_, g)| g)
}

fn pick_byte_stratified_blocks(metas: &[Arc<BlockMeta>], max_blocks: usize) -> Vec<Arc<BlockMeta>> {
    if metas.len() <= max_blocks || max_blocks == 0 {
        return metas.to_vec();
    }
    let mut prefix = Vec::with_capacity(metas.len());
    let mut total = 0u128;
    for m in metas {
        total = total.saturating_add((m.block_size as u128).max(m.row_count as u128).max(1));
        prefix.push(total);
    }
    let mut picked = Vec::with_capacity(max_blocks);
    let mut seen = HashSet::with_capacity(max_blocks);
    for i in 0..max_blocks {
        let jitter = ((i as u128).wrapping_mul(618_033_989)) % 1_000_000_000;
        let target = (total.saturating_mul(i as u128)
            + total.saturating_mul(jitter) / 1_000_000_000)
            / (max_blocks as u128);
        let idx = prefix
            .partition_point(|&p| p <= target)
            .min(metas.len() - 1);
        if seen.insert(idx) {
            picked.push(metas[idx].clone());
        }
    }
    picked
}

async fn sample_cluster_key_splits(
    table: &FuseTable,
    ctx: Arc<dyn TableContext>,
    scanner: &ReclusterScanner,
    metas: &[Arc<BlockMeta>],
    num_buckets: usize,
    coord_budget: usize,
) -> Result<Vec<Vec<u8>>> {
    let non_empty: Vec<_> = metas.iter().filter(|m| m.row_count > 0).cloned().collect();
    if num_buckets <= 1 || non_empty.is_empty() {
        return Ok(Vec::new());
    }
    let prepared = &scanner.properties.prepared_cluster_key_exprs;
    let used_cols: Vec<usize> = prepared
        .iter()
        .flat_map(|k| k.column_refs.iter().map(|&(c, _, _)| c))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if used_cols.is_empty() {
        return Ok(Vec::new());
    }
    let col_map: HashMap<usize, usize> =
        used_cols.iter().enumerate().map(|(n, &o)| (o, n)).collect();
    let exprs: Vec<_> = prepared
        .iter()
        .map(|k| {
            Ok((
                k.expr.clone().project_column_ref(|id| Ok(col_map[id]))?,
                k.data_type.clone(),
            ))
        })
        .collect::<Result<_>>()?;
    let key_desc = build_key_desc(
        &prepared
            .iter()
            .map(|k| k.data_type.clone())
            .collect::<Vec<_>>(),
    )?;
    let sample_blks = pick_byte_stratified_blocks(&non_empty, SAMPLE_MAX_BLOCKS);
    let total_sample_bytes: usize = sample_blks
        .iter()
        .map(|m| (m.block_size as usize).max(m.row_count as usize))
        .sum();
    let est_key_blk_bytes = ((total_sample_bytes / sample_blks.len().max(1))
        .saturating_mul(used_cols.len().max(1))
        / table.schema().fields().len().max(1))
    .max(4 << 20);
    let max_conc = ((ctx.get_settings().get_max_threads()? as usize).clamp(1, 32) * 4).clamp(8, 32);
    let conc = (coord_budget / est_key_blk_bytes).clamp(1, max_conc);

    let reader = BlockReader::create(
        ctx.clone(),
        table.file_owner(),
        table.get_operator(),
        table.schema(),
        Projection::Columns(used_cols),
        CachePolicy::READ_ONLY,
    )?;
    let (read_settings, fmt, fctx) = (
        ReadSettings::from_ctx(&ctx)?,
        table.get_storage_format(),
        ctx.get_function_context()?,
    );
    let futs = sample_blks.into_iter().map(|meta| {
        let (reader, exprs, key_desc, fctx) = (
            reader.clone(),
            exprs.clone(),
            key_desc.clone(),
            fctx.clone(),
        );
        async move {
            let mut blk = reader.read_by_meta(&read_settings, &meta, &fmt).await?;
            let n = blk.num_rows();
            if n == 0 {
                return Ok::<_, ErrorCode>(Vec::new());
            }
            let blk_weight = (meta.block_size as usize).max(n);
            let k = ((blk_weight as u128).saturating_mul(SAMPLE_TARGET_ROWS as u128)
                / (total_sample_bytes.max(1) as u128))
                .clamp(1, n as u128) as usize;
            if k < n {
                let indices: Vec<u32> = (0..k).map(|j| ((j * n) / k) as u32).collect();
                blk = blk.take(indices.as_slice())?;
            }
            let m = blk.num_rows();
            let eval = Evaluator::new(&blk, &fctx, &BUILTIN_FUNCTIONS);
            let entries = exprs
                .iter()
                .map(|(e, ty)| Ok(BlockEntry::new(eval.run(e)?, || (ty.clone(), m))))
                .collect::<Result<Vec<_>>>()?;
            let enc = VariableRowConverter::new(key_desc)?.convert(&DataBlock::new(entries, m))?;
            Ok((0..enc.len()).map(|r| enc.row(r).to_vec()).collect())
        }
    });
    let mut samples = Vec::new();
    for batch in
        execute_futures_in_parallel(futs, conc, conc * 2, "recluster-range-sample".into()).await?
    {
        samples.extend(batch?);
    }
    Ok(compute_split_keys(&mut samples, num_buckets))
}

/// Plans one unified scalar `Range` recluster round (or metadata-only repack / TTL segment drop).
#[allow(clippy::too_many_arguments)]
#[async_backtrace::framed]
pub async fn plan_range_round(
    table: &FuseTable,
    ctx: Arc<dyn TableContext>,
    cluster_key_exprs: Vec<Expr<usize>>,
    push_downs: Option<PushDownInfo>,
    limit: Option<usize>,
    mode: ReclusterMode,
    carry: &mut ReclusterCarry,
    claimed_segments: &HashSet<String>,
    ttl: Option<Arc<TtlDrop>>,
) -> Result<Option<RangeReclusterPlan>> {
    let start = Instant::now();
    carry.range_planned = true;
    carry.memory_limited = false;
    if table.cluster_key_id().is_none() || limit == Some(0) {
        return Ok(None);
    }
    let Some(snapshot) = table
        .read_table_snapshot_with_policy(ctx.cache_policy())
        .await?
    else {
        return Ok(None);
    };

    let ttl_leaf_ids = ttl
        .as_ref()
        .map(|ttl| ttl.leaf_column_ids().to_vec())
        .unwrap_or_default();
    let mut scanner = ReclusterScanner::try_create(
        table,
        ctx.clone(),
        snapshot.as_ref(),
        mode,
        cluster_key_exprs,
        false,
    )?
    .with_ttl(ttl);
    carry.sync_cluster_key(scanner.properties.cluster_key_info.cluster_key_id());

    let settings = ctx.get_settings();
    let max_threads = (settings.get_max_threads()? as usize).max(1);
    let seg_limit = limit.unwrap_or(DEFAULT_RECLUSTER_SEGMENT_LIMIT);
    let chunk_size = seg_limit.max(max_threads * 4);
    let max_seg_num = seg_limit.min((max_threads * 2).max(DEFAULT_MIN_RECLUSTER_SEGMENT_WINDOW));
    let cap = seg_limit.min(MAX_SEGMENT_LOCATIONS_PER_CLAIM);
    if cap > max_seg_num {
        scanner.properties.max_window_segments = Some(cap);
    }
    let scanner = Arc::new(scanner);

    let cluster = ctx.get_cluster();
    let cluster_nodes = if cluster.is_empty() {
        1
    } else {
        cluster.nodes.len().max(1)
    };
    let is_mv = is_materialized_view_engine(table.engine());
    let table_schema = table.schema();
    let has_virtual_col = table_schema
        .fields()
        .iter()
        .any(|f| matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))));
    let prepared = &scanner.properties.prepared_cluster_key_exprs;
    let key_refs_virtual_or_const = !prepared.iter().any(|k| !k.column_refs.is_empty())
        || prepared
            .iter()
            .flat_map(|k| &k.column_refs)
            .any(|&(c, _, _)| {
                table_schema
                    .fields()
                    .get(c)
                    .is_none_or(|f| matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))))
            });
    let var_row_supported = prepared
        .iter()
        .all(|k| VariableRowConverter::support_data_type(&k.data_type));
    let keys_context_independent = prepared
        .iter()
        .all(|k| k.expr.is_context_independent(&BUILTIN_FUNCTIONS));
    let fallback_global_sort = !var_row_supported || key_refs_virtual_or_const;

    let global_max = GLOBAL_MEM_STAT.get_limit().max(0) as usize;
    let session_max = settings.get_max_memory_usage()? as usize;
    let max_mem = match (global_max > 0, session_max > 0) {
        (true, true) => global_max.min(session_max),
        (true, false) => global_max,
        (false, true) => session_max,
        (false, false) => 0,
    };
    let used_mem = GLOBAL_MEM_STAT
        .get_memory_usage()
        .max(ctx.get_max_node_memory_usage());
    let max_query_mem = settings.get_max_query_memory_usage()? as usize;
    let spill_ratio = settings.get_sort_spilling_memory_ratio()?;
    let shift = carry.range_budget_shift();
    let exec_node_budget =
        compute_node_memory_budget(max_mem, used_mem, max_query_mem, spill_ratio, 1).max(64 << 20);
    let bucket_cap = (((exec_node_budget * 65 / 100) * 3 / 4) >> shift).max(16 << 20);
    let per_node_cap = ((exec_node_budget * 60 / 100) >> shift).max(1);
    let use_node_mem =
        ctx.get_enable_sort_spill() && settings.get_query_out_of_memory_behavior()?.is_spilling();
    let budgets = range_wave_budgets(
        cluster_nodes,
        max_threads,
        scanner.properties.memory_threshold,
        max_mem,
        used_mem,
        spill_ratio,
        max_query_mem,
        use_node_mem,
        cluster_nodes == 1 || settings.get_query_flight_compression()?.is_some(),
    )
    .shrink(shift);
    let per_node_in_mem = if use_node_mem {
        budgets.in_mem_single / cluster_nodes.max(1)
    } else {
        budgets.in_mem_single.min(per_node_cap)
    }
    .max(1);
    // The bytes of a full output block: `calc_rows_for_recluster` exceeds the table's target by
    // at most the default block size.
    let target_block_bytes = scanner
        .properties
        .block_thresholds
        .max_bytes_per_block
        .div_ceil(2);
    let output_block_bytes = target_block_bytes + target_block_bytes.min(DEFAULT_BLOCK_BUFFER_SIZE);
    let (lineage_window_outputs, lineage_win_mem) =
        lineage_window_budget(exec_node_budget, output_block_bytes, max_threads);
    let lineage_mem_budget = if use_node_mem {
        // Below the least memory a gather of such blocks takes, the budget may be exceeded up to
        // what the node has left. After an overflow, only what the wave adds to it shrinks.
        let hard_limit = match max_mem {
            0 => usize::MAX,
            _ => (max_mem.saturating_sub(used_mem) / 5).saturating_mul(4),
        };
        let budget = exec_node_budget
            .max(lineage_win_mem.saturating_add(lineage_win_mem / 4))
            .min(hard_limit);
        let least = lineage_win_mem.min(budget);
        least + ((budget - least) >> shift)
    } else {
        per_node_in_mem
    };
    let cluster_max_sort_footprint = bucket_cap.saturating_mul(if fallback_global_sort {
        1
    } else {
        cluster_nodes.saturating_mul(MAX_BUCKETS_PER_NODE)
    });
    let coord_sample_budget =
        (budgets.in_mem_wave / cluster_nodes.max(1) / 4).clamp(64 << 20, 512 << 20);
    let decode_rt = carry.decode_runtime(max_threads)?;
    let decode_sem = Arc::new(Semaphore::new(max_threads * 2));
    let key_types: Vec<_> = prepared.iter().map(|k| k.data_type.clone()).collect();
    let stored_leaf_ids = stored_leaf_column_ids(&table_schema);
    let has_unmat_stored = |idxs: &[usize], blocks: &[&ReclusterBlock]| {
        !stored_leaf_ids.is_empty()
            && idxs.iter().any(|&i| {
                stored_leaf_ids
                    .iter()
                    .any(|id| blocks[i].meta.column_meta(id).is_none())
            })
    };
    let table_supports_lineage = !carry.is_lineage_disabled()
        && !fallback_global_sort
        && matches!(table.get_storage_format(), FuseStorageFormat::Parquet)
        && !table.change_tracking_enabled()
        && !is_mv
        && !has_virtual_col
        && !table_schema
            .fields()
            .iter()
            .any(|f| matches!(f.data_type(), TableDataType::AggregateState { .. }));
    let merge_specs: Vec<Arc<dyn BlockIndexSpec>> = if table_supports_lineage
        && !carry.is_index_merge_disabled()
        && settings.get_enable_recluster_inverted_index_merge()?
        && !table.table_info.meta.indexes.is_empty()
    {
        let vector_build_threshold = settings.get_vector_index_build_threshold()? as usize;
        create_block_index_specs(table, table.schema_with_stream(), vector_build_threshold)?
            .into_iter()
            .filter(|spec| spec.index_name().is_some())
            .collect()
    } else {
        Vec::new()
    };
    let (key_leaf_ids, whole_field_leaf_ids): (HashSet<ColumnId>, HashSet<ColumnId>) =
        if table_supports_lineage {
            let keys = prepared
                .iter()
                .flat_map(|k| k.column_refs.iter().map(|&(c, _, _)| c))
                .filter_map(|col_idx| table_schema.fields().get(col_idx))
                .flat_map(|f| f.leaf_column_ids())
                .chain(ttl_leaf_ids.iter().copied())
                .collect();
            let whole = table_schema
                .fields()
                .iter()
                .filter_map(|f| {
                    let leaves = f.leaf_column_ids();
                    (leaves.len() > 1).then_some(leaves)
                })
                .flatten()
                .collect();
            (keys, whole)
        } else {
            (HashSet::new(), HashSet::new())
        };

    let number_segments = snapshot.segments.len();
    loop {
        let scan_start = carry.scan_cursor.min(number_segments);
        let scan_end = scan_start.saturating_add(chunk_size).min(number_segments);
        let scan_locs: Vec<_> = snapshot.segments[scan_start..scan_end]
            .iter()
            .enumerate()
            .filter(|(_, loc)| !claimed_segments.contains(loc.0.as_str()))
            .map(|(off, loc)| SegmentLocation {
                segment_idx: scan_start + off,
                location: loc.clone(),
                snapshot_loc: None,
            })
            .collect();

        let (probed, mut expired_segments) = scanner
            .prune_and_split_segments(table, &push_downs, scan_locs, carry, max_threads)
            .await?;
        let scan_had_compact_segments = !probed.is_empty();
        let windows = if scan_had_compact_segments {
            split_windows_by_block_limit(
                scanner.select_partitioned_windows(&probed, max_seg_num, |segs, win_len| {
                    select_scalar_segments(&scanner, segs, win_len)
                })?,
                RANGE_WINDOW_MAX_BLOCKS,
            )
        } else {
            Vec::new()
        };

        let mut first_repack_window = None;
        for win_segs in windows {
            let blocks_by_seg = scanner
                .gather_blocks(
                    &win_segs,
                    decode_rt.clone(),
                    decode_sem.clone(),
                    can_reuse_scalar_stats,
                )
                .await?;
            let blocks = scanner.candidate_blocks(&blocks_by_seg);
            let Some(wave_group) = pick_best_wave_group(
                &scanner,
                scanner.bin_blocks_into_groups(&blocks),
                &blocks,
                cluster_nodes,
                budgets,
                cluster_max_sort_footprint,
                is_mv,
                |cands| {
                    let merge_ok = group_has_mergeable_inverted_index(&merge_specs, cands, &blocks)
                        .unwrap_or(false);
                    table_supports_lineage
                        && !has_unmat_stored(cands, &blocks)
                        && estimate_lineage_stream_costs(
                            cands,
                            &blocks,
                            &key_leaf_ids,
                            &whole_field_leaf_ids,
                            merge_ok,
                        )
                        .is_some_and(|mut costs| {
                            if merge_ok {
                                apply_lineage_index_merge_costs(
                                    &mut costs,
                                    &merge_specs,
                                    cands,
                                    &blocks,
                                    &scanner.properties.block_thresholds,
                                );
                            }
                            vkr_node_peak_mem(
                                cands,
                                &blocks,
                                costs,
                                cluster_nodes,
                                lineage_window_outputs,
                                lineage_win_mem,
                            ) <= lineage_mem_budget
                        })
                },
            ) else {
                if first_repack_window.is_none()
                    && scanner.window_needs_repack(&win_segs, &blocks_by_seg)
                {
                    first_repack_window = Some((win_segs, blocks_by_seg));
                }
                continue;
            };

            let SelectedWaveGroup {
                group_opt,
                is_unordered,
                is_small_compaction,
                candidates: group_idxs,
                peak_set,
            } = wave_group;

            // Estimate output block count on candidate group to decide local vs distributed wave.
            let (cand_rows, cand_bytes, cand_comp) =
                group_idxs
                    .iter()
                    .fold((0usize, 0usize, 0usize), |(r, b, c), &i| {
                        let m = &blocks[i].meta;
                        (
                            r.saturating_add(m.row_count as usize),
                            b.saturating_add(m.block_size as usize),
                            c.saturating_add(m.file_size as usize),
                        )
                    });
            if cand_rows == 0 {
                continue;
            }
            let (cand_rpb, cand_bpb) = scanner
                .properties
                .block_thresholds
                .calc_rows_for_recluster(cand_rows, cand_bytes, cand_comp);
            let out_thresholds = scanner
                .properties
                .block_thresholds
                .recluster_output_thresholds(cand_rpb, cand_bpb);
            let cand_est_outputs = if cand_rows
                <= scanner
                    .properties
                    .block_thresholds
                    .min_rows_per_block
                    .saturating_mul(2)
                && cand_bytes
                    < scanner
                        .properties
                        .block_thresholds
                        .min_bytes_per_block
                        .saturating_mul(2)
            {
                1
            } else {
                out_thresholds
                    .compact_split(BlockSize::new(cand_rows, cand_bytes, cand_comp))
                    .0
            };
            let has_remote_flight = cluster
                .nodes
                .iter()
                .any(|n| n.id != cluster.local_id && !n.flight_address.is_empty());
            let force_local = cluster_nodes <= 1
                || !has_remote_flight
                || fallback_global_sort
                || is_small_compaction
                || (!use_node_mem && budgets.in_mem_single <= per_node_cap)
                || (cand_est_outputs <= 1
                    && cand_bytes <= scanner.properties.memory_threshold.min(per_node_in_mem));
            let wave_nodes = if force_local { 1 } else { cluster_nodes };
            let node_lineage_budget = if use_node_mem || wave_nodes <= 1 {
                lineage_mem_budget
            } else {
                (lineage_mem_budget / wave_nodes).max(1)
            };

            let group_supports_lineage = !is_unordered
                && group_idxs.len() >= 2
                && table_supports_lineage
                && !has_unmat_stored(&group_idxs, &blocks);
            let has_mergeable_index = group_supports_lineage
                && group_has_mergeable_inverted_index(&merge_specs, &group_idxs, &blocks)?;
            let lineage_costs = group_supports_lineage
                .then(|| {
                    estimate_lineage_stream_costs(
                        &group_idxs,
                        &blocks,
                        &key_leaf_ids,
                        &whole_field_leaf_ids,
                        has_mergeable_index,
                    )
                    .map(|mut costs| {
                        if has_mergeable_index {
                            apply_lineage_index_merge_costs(
                                &mut costs,
                                &merge_specs,
                                &group_idxs,
                                &blocks,
                                &scanner.properties.block_thresholds,
                            );
                        }
                        costs
                    })
                })
                .flatten();

            let comp_idxs = if !is_unordered && !is_small_compaction && !fallback_global_sort {
                restrict_to_hotspot_component(&group_idxs, peak_set.as_ref(), &blocks, &key_types)?
            } else {
                group_idxs.clone()
            };

            let mut lineage_plan: Option<(LineageWavePlan, RangeLineageMode)> = None;
            if let Some(costs) = lineage_costs {
                if wave_nodes == 1 {
                    let l_sel = select_lineage_wave_indices(
                        &comp_idxs,
                        &blocks,
                        costs,
                        lineage_window_outputs,
                        lineage_win_mem,
                        node_lineage_budget,
                        MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                    );
                    if l_sel.len() >= 2
                        && peak_set
                            .as_ref()
                            .is_none_or(|pc| l_sel.iter().filter(|i| pc.contains(i)).count() >= 2)
                    {
                        lineage_plan = Some((
                            (l_sel.clone(), vec![(l_sel, None, None)]),
                            RangeLineageMode::SingleNode,
                        ));
                    }
                } else {
                    // 1. Mode 1 (disjoint block-range components, zero sampling, 1-round final).
                    if keys_context_independent {
                        lineage_plan = plan_multi_node_lineage_wave(
                            group_opt,
                            &group_idxs,
                            peak_set.as_ref(),
                            &blocks,
                            &key_types,
                            costs,
                            wave_nodes,
                            lineage_window_outputs,
                            lineage_win_mem,
                            node_lineage_budget,
                            (wave_nodes * 2).max(4),
                            MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                            has_mergeable_index,
                            false,
                        )?
                        .map(|p| (p, RangeLineageMode::DisjointComponents));
                    }

                    // Helper closure for Mode 3: Sampled Virtual Key-Range (`[lo, hi)`) partitioning.
                    let comp_idxs_ref = &comp_idxs;
                    let blocks_ref = &blocks;
                    let peak_set_ref = &peak_set;
                    let ctx_ref = &ctx;
                    let scanner_ref = &scanner;
                    let key_types_ref = &key_types;
                    let try_vkr = |require_full_fit: bool| async move {
                        if comp_idxs_ref.len() < 2 {
                            return Ok::<Option<LineageWavePlan>, ErrorCode>(None);
                        }
                        let vkr_cands =
                            &comp_idxs_ref[..comp_idxs_ref.len().min(MAX_VKR_OVERLAPPING_BLOCKS)];
                        let k = wave_nodes.min(cand_est_outputs).max(2);
                        let l_sel = select_vkr_wave_indices(
                            vkr_cands,
                            blocks_ref,
                            costs,
                            k,
                            lineage_window_outputs,
                            lineage_win_mem,
                            node_lineage_budget,
                            MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                        );
                        if l_sel.len() < 2
                            || (require_full_fit && l_sel.len() < comp_idxs_ref.len())
                            || peak_set_ref.as_ref().is_some_and(|pc| {
                                l_sel.iter().filter(|i| pc.contains(i)).count() < 2
                            })
                        {
                            return Ok(None);
                        }
                        let l_metas: Vec<_> =
                            l_sel.iter().map(|&i| blocks_ref[i].meta.clone()).collect();
                        let splits = match sample_cluster_key_splits(
                            table,
                            ctx_ref.clone(),
                            scanner_ref,
                            &l_metas,
                            k,
                            coord_sample_budget,
                        )
                        .await
                        {
                            Ok(s) => s,
                            Err(e) if e.code() == ErrorCode::MEMORY_EXCEEDS_LIMIT => Vec::new(),
                            Err(e) => return Err(e),
                        };
                        if !splits.is_empty() {
                            // Persisted min/max stats depend on write-time FunctionContext (e.g. session
                            // timezone); disable block-level pruning when any key expression is context-
                            // dependent so row-level `[lo, hi)` filtering partitions all blocks losslessly.
                            let enc_bounds = if keys_context_independent {
                                encode_block_min_max_keys(&l_sel, blocks_ref, key_types_ref)?
                            } else {
                                vec![None; l_sel.len()]
                            };
                            if let Some(vkr_slices) = partition_sampled_virtual_key_ranges(
                                &l_sel,
                                &enc_bounds,
                                splits,
                                wave_nodes,
                            ) {
                                let eff_k =
                                    vkr_slices.iter().filter(|(v, _, _)| !v.is_empty()).count();
                                if eff_k >= 2
                                    && (eff_k >= k
                                        || vkr_slices.iter().all(|(idxs, _, _)| {
                                            vkr_node_peak_mem(
                                                idxs,
                                                blocks_ref,
                                                costs,
                                                eff_k,
                                                lineage_window_outputs,
                                                lineage_win_mem,
                                            ) <= node_lineage_budget
                                        }))
                                {
                                    return Ok(Some((l_sel, vkr_slices)));
                                }
                            }
                        }
                        Ok(None)
                    };

                    // 2. For `2..=64` globally overlapping blocks whose key-column overhead across
                    //    `wave_nodes` is smaller than a 2nd full-payload rewrite round, prefer
                    //    1-round Mode 3 VKR directly over 2-round Mode 2 pre-merge!
                    let prefer_one_round_vkr = comp_idxs.len() <= MAX_VKR_OVERLAPPING_BLOCKS
                        && wave_nodes
                            .saturating_sub(1)
                            .saturating_mul(costs.avg_key)
                            .saturating_mul(2)
                            <= costs.avg_blk;
                    if lineage_plan.is_none() && prefer_one_round_vkr {
                        lineage_plan = try_vkr(true)
                            .await?
                            .map(|p| (p, RangeLineageMode::VirtualKeyRange));
                    }

                    // 3. Mode 2 (block-sharded pre-merge for >64 deeply overlapping blocks).
                    if lineage_plan.is_none() {
                        lineage_plan = plan_multi_node_lineage_wave(
                            group_opt,
                            &group_idxs,
                            peak_set.as_ref(),
                            &blocks,
                            &key_types,
                            costs,
                            wave_nodes,
                            lineage_window_outputs,
                            lineage_win_mem,
                            node_lineage_budget,
                            (wave_nodes * 2).max(4),
                            MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                            has_mergeable_index,
                            true,
                        )?
                        .map(|p| (p, RangeLineageMode::ShardedPreMerge));
                    }

                    // 4. Mode 3 VKR fallback for `<= 64` overlapping blocks or index-preserving waves;
                    //    for `> 64` non-index blocks rejected by Mode 2, fall through to distributed
                    //    `range_shuffle` so each block is read from S3 once instead of `N` times.
                    if lineage_plan.is_none()
                        && (comp_idxs.len() <= MAX_VKR_OVERLAPPING_BLOCKS || has_mergeable_index)
                    {
                        lineage_plan = try_vkr(false)
                            .await?
                            .map(|p| (p, RangeLineageMode::VirtualKeyRange));
                    }

                    // Single-node lineage fallback when multi-node VKR split keys collapse
                    // (e.g. 100% identical constant cluster key across all rows) and wave fits 1 node.
                    if lineage_plan.is_none() && comp_idxs.len() <= MAX_VKR_OVERLAPPING_BLOCKS {
                        let l_sel = select_lineage_wave_indices(
                            &comp_idxs,
                            &blocks,
                            costs,
                            lineage_window_outputs,
                            lineage_win_mem,
                            node_lineage_budget,
                            MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                        );
                        if l_sel.len() >= 2
                            && l_sel.len() == comp_idxs.len()
                            && peak_set.as_ref().is_none_or(|pc| {
                                l_sel.iter().filter(|i| pc.contains(i)).count() >= 2
                            })
                        {
                            lineage_plan = Some((
                                (l_sel.clone(), vec![(l_sel, None, None)]),
                                RangeLineageMode::SingleNode,
                            ));
                        }
                    }
                }
            }

            let (sel, lineage_slices, lineage_mode) = match lineage_plan {
                Some(((l_sel, slices), l_mode)) => (l_sel, Some(slices), Some(l_mode)),
                None => {
                    let wave_budgets = if force_local && use_node_mem {
                        RangeWaveBudgets {
                            in_mem_wave: budgets.in_mem_wave / cluster_nodes.max(1),
                            in_mem_single: per_node_in_mem,
                            max_uncomp: budgets.max_uncomp / cluster_nodes.max(1),
                            wave_comp_bytes: budgets.wave_comp_bytes / cluster_nodes.max(1),
                            single_wave_comp_bytes: budgets.single_wave_comp_bytes
                                / cluster_nodes.max(1),
                        }
                    } else if force_local {
                        RangeWaveBudgets {
                            in_mem_wave: budgets.in_mem_wave.min(per_node_cap),
                            in_mem_single: per_node_in_mem,
                            max_uncomp: budgets.max_uncomp.min(per_node_cap),
                            wave_comp_bytes: 0,
                            single_wave_comp_bytes: 0,
                        }
                    } else {
                        budgets
                    };
                    let wave_max_sort_footprint =
                        bucket_cap.saturating_mul(if fallback_global_sort {
                            1
                        } else {
                            wave_nodes.saturating_mul(MAX_BUCKETS_PER_NODE)
                        });
                    let est_comp =
                        estimate_candidates_phase_a_comp(&comp_idxs, &blocks, wave_nodes);
                    (
                        select_wave_block_indices(
                            &comp_idxs,
                            &est_comp,
                            &blocks,
                            wave_budgets,
                            wave_max_sort_footprint,
                            MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                        ),
                        None,
                        None,
                    )
                }
            };

            let min_sel = if is_unordered && !is_mv { 1 } else { 2 };
            if sel.len() < min_sel
                || peak_set
                    .as_ref()
                    .is_some_and(|pc| sel.iter().filter(|i| pc.contains(i)).count() < 2)
                || (!is_unordered
                    && !is_small_compaction
                    && only_moves_boundaries(&sel, &blocks, &scanner.properties.block_thresholds))
            {
                let truncated_by_mem = sel.len() < comp_idxs.len()
                    && comp_idxs.len() <= MAX_SEGMENT_LOCATIONS_PER_CLAIM;
                if truncated_by_mem
                    && (sel.len() < min_sel
                        || peak_set
                            .as_ref()
                            .is_some_and(|pc| sel.iter().filter(|i| pc.contains(i)).count() < 2)
                        || (!is_unordered
                            && !is_small_compaction
                            && !only_moves_boundaries(
                                &comp_idxs,
                                &blocks,
                                &scanner.properties.block_thresholds,
                            )))
                {
                    carry.memory_limited = true;
                }
                continue;
            }

            let metas: Vec<_> = sel.iter().map(|&i| blocks[i].meta.clone()).collect();
            let (total_rows, total_bytes, total_compressed) =
                metas.iter().fold((0usize, 0usize, 0usize), |(r, b, c), m| {
                    (
                        r.saturating_add(m.row_count as usize),
                        b.saturating_add(m.block_size as usize),
                        c.saturating_add(m.file_size as usize),
                    )
                });
            if total_rows == 0 {
                continue;
            }

            let is_local = force_local || lineage_slices.as_ref().is_some_and(|s| s.len() == 1);
            let exec_nodes = if is_local { 1 } else { cluster_nodes };
            let use_lineage_gather = lineage_slices.is_some();
            let merge_lineage_wave = use_lineage_gather && has_mergeable_index;

            let (split_keys, buckets_per_node, num_buckets, phase_a, tight_slices) = if let Some(
                slices,
            ) =
                lineage_slices
            {
                let tight: Vec<_> = slices
                    .into_iter()
                    .map(|(idxs, lo, hi)| {
                        let items: Vec<_> = idxs
                            .into_iter()
                            .map(|i| (blocks[i].meta.clone(), 0u16, 0u16))
                            .collect();
                        (items, lo, hi)
                    })
                    .collect();
                (Vec::new(), 1usize, exec_nodes, Vec::new(), tight)
            } else if fallback_global_sort {
                (Vec::new(), 1usize, 1usize, metas.clone(), vec![(
                    Vec::new(),
                    None,
                    None,
                )])
            } else {
                let (rpb, _) = scanner.properties.block_thresholds.calc_rows_for_recluster(
                    total_rows,
                    total_bytes,
                    total_compressed,
                );
                let target_bucket_bytes = (per_node_in_mem / max_threads.max(1))
                    .saturating_mul(2)
                    .clamp(TARGET_BUCKET_UNCOMP_BYTES, MAX_TARGET_BUCKET_UNCOMP_BYTES)
                    .min(bucket_cap);
                let sort_footprint = bucket_sort_footprint(total_bytes, total_rows);
                let buckets_per_node = if (is_small_compaction || (is_local && sel.len() == 1))
                    && sort_footprint <= target_bucket_bytes
                {
                    1
                } else {
                    choose_buckets_per_node(
                        exec_nodes,
                        max_threads,
                        sort_footprint,
                        total_rows.div_ceil(rpb.max(1)),
                        target_bucket_bytes,
                    )
                };
                let num_buckets = exec_nodes.saturating_mul(buckets_per_node);
                let split_keys = if num_buckets <= 1 {
                    Vec::new()
                } else {
                    ctx.set_status_info(&format!(
                            "[FUSE-RECLUSTER] stage=sample | segs={}..{}/{} wave={}blks({:.1}GiB) buckets={}",
                            scan_start,
                            scan_end,
                            snapshot.segments.len(),
                            metas.len(),
                            total_bytes as f64 / (1u64 << 30) as f64,
                            num_buckets,
                        ));
                    sample_cluster_key_splits(
                        table,
                        ctx.clone(),
                        &scanner,
                        &metas,
                        num_buckets,
                        coord_sample_budget,
                    )
                    .await?
                };
                // `BlockReader` in Phase-B tight prefetch reads raw stored columns without
                // stream-column generation or virtual/unmaterialized-stored expression evaluation.
                let allow_tight = keys_context_independent
                    && !table.change_tracking_enabled()
                    && !is_mv
                    && !has_virtual_col
                    && !has_unmat_stored(&sel, &blocks);
                let (phase_a, tight_by_node) = classify_wave_blocks(
                    &sel,
                    &blocks,
                    &key_types,
                    &split_keys,
                    exec_nodes,
                    buckets_per_node,
                    allow_tight,
                )?;
                let tight = tight_by_node
                    .into_iter()
                    .map(|items| (items, None, None))
                    .collect();
                (split_keys, buckets_per_node, num_buckets, phase_a, tight)
            };

            let level = match group_opt {
                Some(g) => g.base_level(&sel, &blocks),
                None => cross_level_base_level(&sel, &blocks),
            };
            let mut selected_by_win: BTreeMap<usize, HashSet<usize>> = BTreeMap::new();
            for &i in &sel {
                selected_by_win
                    .entry(blocks[i].index.segment_idx)
                    .or_default()
                    .insert(blocks[i].index.block_idx);
            }
            if selected_by_win.len() > MAX_SEGMENT_LOCATIONS_PER_CLAIM {
                continue;
            }

            let schema = table.schema_with_stream();
            let col_nodes = ColumnNodes::new_from_schema(&schema.as_ref().into(), Some(&schema));
            let pa_metas: Vec<_> = phase_a.into_iter().map(|m| (None, m)).collect();
            let (stats, parts) =
                FuseTable::to_partitions(Some(&schema), &pa_metas, &col_nodes, None, None);
            let carry_index_sources = use_lineage_gather && !merge_specs.is_empty();
            let key_slices = tight_slices
                .iter()
                .filter(|(_, lo, hi)| lo.is_some() || hi.is_some())
                .count();
            let has_vkr = key_slices > 0;
            let tight_blocks_by_node: Vec<_> = tight_slices
                .into_iter()
                .map(|(nt, key_range_lo, key_range_hi)| {
                    let spans = nt
                        .iter()
                        .map(|(m, lo, hi)| (*lo, *hi, m.block_size))
                        .collect();
                    let inverted_index_sources = if carry_index_sources {
                        nt.iter()
                            .map(|(m, _, _)| m.inverted_index_metas.clone().unwrap_or_default())
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let t_metas: Vec<_> = nt.into_iter().map(|(m, _, _)| (None, m)).collect();
                    let (_, t_parts) =
                        FuseTable::to_partitions(Some(&schema), &t_metas, &col_nodes, None, None);
                    NodeTightBlocks {
                        parts: t_parts,
                        spans,
                        inverted_index_sources,
                        key_range_lo,
                        key_range_hi,
                        key_slices,
                    }
                })
                .collect();

            let commit = scanner
                .materialize_commit_meta(
                    snapshot.clone(),
                    &win_segs,
                    &blocks_by_seg,
                    &selected_by_win,
                    false,
                    std::mem::take(&mut expired_segments),
                )
                .await?;
            carry.scan_cursor = if mode == ReclusterMode::Aggressive {
                scan_start
            } else {
                0
            };
            let seg_num = commit.removed_segment_indexes.len() as u64;
            metrics_inc_recluster_build_task_milliseconds(start.elapsed().as_millis() as u64);
            metrics_inc_recluster_segment_nums_scheduled(seg_num);
            info!(
                event = "recluster.range_planned",
                table_id = table.get_id(),
                nodes = exec_nodes,
                is_local,
                buckets = num_buckets,
                phase_a = parts.len(),
                tight = tight_blocks_by_node.iter().map(|t| t.parts.len()).sum::<usize>(),
                lineage_gather = use_lineage_gather,
                vkr = has_vkr,
                index_merge = merge_lineage_wave,
                bytes = total_bytes,
                plan_ms = start.elapsed().as_millis() as u64;
                "Range recluster wave planned"
            );
            return Ok(Some(RangeReclusterPlan {
                parts,
                stats,
                input_blocks: metas.len(),
                total_rows,
                total_bytes,
                total_compressed,
                level,
                split_keys,
                num_buckets,
                buckets_per_node,
                tight_blocks_by_node,
                use_lineage_gather,
                lineage_mode,
                index_merge: merge_lineage_wave,
                fallback_global_sort,
                is_local,
                ttl_filter: scanner.needs_ttl_filter(metas.iter()),
                commit,
            }));
        }

        // Metadata-only segment repacking or whole-expired TTL segment deletion when no wave matched.
        if first_repack_window.is_some() || !expired_segments.is_empty() {
            let (win_segs, blocks_by_seg, repack_all) = match first_repack_window {
                Some((ws, bs)) => (ws, bs, true),
                None => (Vec::new(), Vec::new(), false),
            };
            let commit = scanner
                .materialize_commit_meta(
                    snapshot.clone(),
                    &win_segs,
                    &blocks_by_seg,
                    &BTreeMap::new(),
                    repack_all,
                    expired_segments,
                )
                .await?;
            if !commit.removed_segment_indexes.is_empty() {
                carry.scan_cursor = if mode == ReclusterMode::Aggressive {
                    scan_start
                } else {
                    0
                };
                let seg_num = commit.removed_segment_indexes.len() as u64;
                metrics_inc_recluster_build_task_milliseconds(start.elapsed().as_millis() as u64);
                metrics_inc_recluster_segment_nums_scheduled(seg_num);
                return Ok(Some(RangeReclusterPlan {
                    parts: Partitions::default(),
                    stats: PartStatistics::default(),
                    input_blocks: 0,
                    total_rows: 0,
                    total_bytes: 0,
                    total_compressed: 0,
                    level: 0,
                    split_keys: Vec::new(),
                    num_buckets: 1,
                    buckets_per_node: 1,
                    tight_blocks_by_node: Vec::new(),
                    use_lineage_gather: false,
                    lineage_mode: None,
                    index_merge: false,
                    fallback_global_sort: false,
                    is_local: true,
                    ttl_filter: false,
                    commit,
                }));
            }
        }

        carry.scan_cursor = scan_end;
        if scan_end >= number_segments || (limit.is_some() && scan_had_compact_segments) {
            if mode != ReclusterMode::Aggressive {
                carry.reset();
            }
            return Ok(None);
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_storages_common_table_meta::meta::ColumnMeta;
    use databend_storages_common_table_meta::meta::SingleColumnMeta;

    use super::*;
    use crate::operations::common::BlockMetaIndex;

    fn make_blk(
        seg_idx: usize,
        idx: usize,
        mn: i64,
        mx: i64,
        sz: u64,
        level: i32,
        unord: bool,
    ) -> ReclusterBlock {
        let cs = ClusterStatistics::new(0, vec![Scalar::from(mn)], vec![Scalar::from(mx)], level);
        let meta = Arc::new(BlockMeta::new(
            100,
            sz,
            (sz / 5).max(1),
            HashMap::new(),
            HashMap::new(),
            (!unord).then(|| cs.clone()),
            (format!("b{idx}.parquet"), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Zstd,
            None,
        ));
        ReclusterBlock {
            index: BlockMetaIndex {
                segment_idx: seg_idx,
                block_idx: idx,
            },
            meta,
            stats: if unord {
                ReclusterBlockStats::Normalized(cs)
            } else {
                ReclusterBlockStats::Original
            },
        }
    }

    #[test]
    fn test_classify_wave_blocks_and_touching_boundary_guard() {
        let key_types = vec![DataType::Number(NumberDataType::Int64)];
        let conv = VariableRowConverter::new(build_key_desc(&key_types).unwrap()).unwrap();
        let enc = conv
            .convert(&DataBlock::new_from_columns(vec![Int64Type::from_data(
                (0i64..100).collect::<Vec<_>>(),
            )]))
            .unwrap();
        let mut keys: Vec<Vec<u8>> = (0..enc.len()).map(|i| enc.row(i).to_vec()).collect();
        let splits = compute_split_keys(&mut keys, 8);

        let owned = [
            make_blk(0, 0, 5, 10, 100, 0, false),
            make_blk(0, 1, 80, 95, 200, 2, false),
            make_blk(1, 2, 10, 90, 500, 1, false),
            make_blk(1, 3, 5, 10, 150, 0, true),
        ];
        let refs: Vec<&ReclusterBlock> = owned.iter().collect();
        let (phase_a, tight) =
            classify_wave_blocks(&[0, 1, 2, 3], &refs, &key_types, &splits, 2, 4, true).unwrap();
        assert_eq!((tight[0].len(), tight[1].len(), phase_a.len()), (1, 1, 2));
        assert_eq!(cross_level_base_level(&[0, 1, 2], &refs), 1);

        // Two touching 100-row blocks with `max_rows_per_block = 100` write 2 output blocks -> skip!
        let touching = [
            make_blk(0, 0, 0, 49, 10_000, 1, false),
            make_blk(1, 1, 49, 98, 10_000, 1, false),
        ];
        let t_refs: Vec<_> = touching.iter().collect();
        let thresholds = BlockThresholds {
            max_rows_per_block: 100,
            min_rows_per_block: 80,
            ..Default::default()
        };
        assert!(only_moves_boundaries(&[0, 1], &t_refs, &thresholds));
    }

    #[test]
    fn test_multi_node_lineage_modes_and_virtual_key_ranges() {
        let key_types = vec![DataType::Number(NumberDataType::Int64)];
        let wide = LineageStreamCosts {
            avg_blk: 200 << 20,
            avg_over: 55 << 20,
            avg_key: 1 << 20,
            avg_idx_writer: 0,
            avg_idx_resident: 0,
            index_lineage_per_row: 0,
        };

        // Mode 1B: connected overlapping chain partitioned across 4 nodes without VKR sampling.
        let all400: Vec<usize> = (0..400).collect();
        let chain: Vec<_> = (0..400)
            .map(|i| {
                make_blk(
                    i % 10,
                    i,
                    (i / 4) as i64 * 90,
                    (i / 4) as i64 * 90 + 99,
                    200 << 20,
                    1,
                    false,
                )
            })
            .collect();
        let chain_r: Vec<_> = chain.iter().collect();
        let (sel_1b, per_node_1b) = plan_multi_node_lineage_wave(
            Some(ReclusterGroup::LowMaturity),
            &all400,
            None,
            &chain_r,
            &key_types,
            wide,
            4,
            8,
            900 << 20,
            4800 << 20,
            8,
            1024,
            false,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(sel_1b.len(), 376);
        assert!(
            per_node_1b
                .iter()
                .all(|(n, lo, hi)| n.len() >= 90 && lo.is_none() && hi.is_none())
        );

        // Mode 3: few large overlapping sorted blocks (`[0, 1000]`, `[100, 900]`, `[800, 1200]`)
        // partitioned across 3 nodes via Virtual Key-Range `[lo, hi)`!
        let large_overlapping = [
            make_blk(0, 0, 0, 1000, 2 << 30, 1, false),
            make_blk(1, 1, 100, 900, 2 << 30, 1, false),
            make_blk(2, 2, 800, 1200, 2 << 30, 1, false),
        ];
        let m_refs: Vec<_> = large_overlapping.iter().collect();
        let sel = [0usize, 1, 2];
        let enc_bounds = encode_block_min_max_keys(&sel, &m_refs, &key_types).unwrap();

        let conv = VariableRowConverter::new(build_key_desc(&key_types).unwrap()).unwrap();
        let split_blk = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![400i64, 750])]);
        let split_enc = conv.convert(&split_blk).unwrap();
        let splits = vec![split_enc.row(0).to_vec(), split_enc.row(1).to_vec()];

        let vkr = partition_sampled_virtual_key_ranges(&sel, &enc_bounds, splits.clone(), 3)
            .expect("VKR must partition 3 overlapping blocks across 3 nodes");
        assert_eq!(vkr.len(), 3);
        // Slice 0: `[-inf, 400)` intersects block 0 `[0,1000]` and block 1 `[100,900]`, prunes block 2 `[800,1200]`!
        assert_eq!(vkr[0].0, vec![0, 1]);
        assert_eq!(
            (vkr[0].1.as_ref(), vkr[0].2.as_ref()),
            (None, Some(&splits[0]))
        );
        // Slice 1: `[400, 750)` intersects block 0 and block 1, prunes block 2 `[800,1200]`!
        assert_eq!(vkr[1].0, vec![0, 1]);
        assert_eq!(
            (vkr[1].1.as_ref(), vkr[1].2.as_ref()),
            (Some(&splits[0]), Some(&splits[1]))
        );
        // Slice 2: `[750, +inf)` intersects all 3 blocks `[0,1000]`, `[100,900]`, `[800,1200]`.
        assert_eq!(vkr[2].0, vec![0, 1, 2]);
        assert_eq!(
            (vkr[2].1.as_ref(), vkr[2].2.as_ref()),
            (Some(&splits[1]), None)
        );

        // Even just 2 completely co-extensive blocks `[0, 1000]` + `[0, 1000]` partition cleanly across 3 nodes!
        let two_sel = [0usize, 1];
        let two_bounds = encode_block_min_max_keys(&two_sel, &m_refs, &key_types).unwrap();
        let vkr2 = partition_sampled_virtual_key_ranges(&two_sel, &two_bounds, splits, 3)
            .expect("VKR must partition 2 globally overlapping blocks across 3 nodes");
        assert!(vkr2.iter().all(|(idxs, _, _)| idxs == &[0, 1]));
    }

    #[test]
    fn test_dictionary_expansion_overshoot_scaling() {
        // 5 GiB (5120 MiB) uncompressed / 100 MiB compressed (51.2x -> ceil 52x dictionary expansion)
        // scales single-column page overshoot cap to `52 MiB` instead of under-budgeting at `8 MiB`.
        let cs = ClusterStatistics::new(0, vec![Scalar::from(0i64)], vec![Scalar::from(100i64)], 1);
        let mut col_metas = HashMap::new();
        col_metas.insert(
            0u32,
            ColumnMeta::Parquet(SingleColumnMeta {
                offset: 0,
                len: 2 << 20,
                num_values: 1_000_000,
            }),
        );
        col_metas.insert(
            1u32,
            ColumnMeta::Parquet(SingleColumnMeta {
                offset: 2 << 20,
                len: 98 << 20,
                num_values: 1_000_000,
            }),
        );
        let meta = Arc::new(BlockMeta::new(
            1_000_000,
            5 << 30,
            100 << 20,
            HashMap::new(),
            col_metas,
            Some(cs),
            ("dict.parquet".to_string(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Zstd,
            None,
        ));
        let blk = ReclusterBlock {
            index: BlockMetaIndex {
                segment_idx: 0,
                block_idx: 0,
            },
            meta,
            stats: ReclusterBlockStats::Original,
        };
        let refs = [&blk];
        let costs = estimate_lineage_stream_costs(
            &[0],
            &refs,
            &HashSet::from([0u32]),
            &HashSet::new(),
            false,
        )
        .unwrap();
        assert_eq!(costs.avg_over, 52 << 20);
    }

    #[test]
    fn test_narrow_row_bucket_sizing_and_carry_shrink() {
        // 8M Int32 rows (~32 MiB raw, ~288 MiB with 32 B/row sort aux) under a 400 MiB node budget
        // and `max_threads = 1` must split into >= 2 buckets so each bucket stays <= 260 MiB cap.
        let node_budget = 400 << 20;
        let max_bucket_bytes = node_budget * 65 / 100;
        let bucket_cap = (max_bucket_bytes * 3 / 4).max(16 << 20);
        let sort_footprint = bucket_sort_footprint(32 << 20, 8_000_000);
        let bpn = choose_buckets_per_node(1, 1, sort_footprint, 8, bucket_cap);
        assert!(bpn >= 2);
        assert!(sort_footprint.div_ceil(bpn) <= max_bucket_bytes);
        assert_eq!(choose_buckets_per_node(4, 16, 200 << 30, 800, 3 << 30), 17);

        let mut carry = ReclusterCarry::default();
        assert!(!carry.can_shrink_range_wave());
        carry.range_planned = true;
        for expected in 1..=4 {
            assert!(carry.can_shrink_range_wave());
            assert!(carry.shrink_range_wave());
            assert_eq!(carry.range_budget_shift(), expected);
        }
        assert!(!carry.can_shrink_range_wave());
        assert!(!carry.shrink_range_wave());
        carry.on_round_committed();
        assert_eq!(carry.range_budget_shift(), 3);
        assert!(carry.can_shrink_range_wave());

        // Persisted `±0.0` float bounds must widen to `[-0.0, +0.0]` under bitwise encoding,
        // and `NaN` bounds must degrade to `None` (unbounded) rather than pruning VKR slices.
        let key_types = vec![DataType::Number(NumberDataType::Float64)];
        let mk_f64_blk = |idx: usize, mn: f64, mx: f64| {
            let cs = ClusterStatistics::new(
                0,
                vec![Scalar::Number(NumberScalar::Float64(F64::from(mn)))],
                vec![Scalar::Number(NumberScalar::Float64(F64::from(mx)))],
                1,
            );
            let meta = Arc::new(BlockMeta::new(
                10,
                80,
                80,
                HashMap::new(),
                HashMap::new(),
                Some(cs),
                (format!("f{idx}.parquet"), 0),
                None,
                0,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Compression::Zstd,
                None,
            ));
            ReclusterBlock {
                index: BlockMetaIndex {
                    segment_idx: idx,
                    block_idx: idx,
                },
                meta,
                stats: ReclusterBlockStats::Original,
            }
        };
        let b0 = mk_f64_blk(0, -2.0, -0.0);
        let b1 = mk_f64_blk(1, 0.0, 5.0);
        let b_nan = mk_f64_blk(2, 1.0, f64::NAN);
        let f_refs = [&b0, &b1, &b_nan];
        let enc_bounds = encode_block_min_max_keys(&[0, 1, 2], &f_refs, &key_types).unwrap();
        assert!(enc_bounds[2].is_none());
        let conv = VariableRowConverter::new(build_key_desc(&key_types).unwrap()).unwrap();
        let pos_zero_key = conv
            .convert(&DataBlock::new_from_columns(vec![
                databend_common_expression::types::Float64Type::from_data(vec![F64::from(0.0f64)]),
            ]))
            .unwrap()
            .row(0)
            .to_vec();
        let slices =
            partition_sampled_virtual_key_ranges(&[0, 1, 2], &enc_bounds, vec![pos_zero_key], 2)
                .unwrap();
        // Both `[ -2.0, -0.0 ]` (widened max `+0.0 >= +0.0`) and `NaN` (`None`) intersect `[+0.0, +inf)`.
        assert_eq!(slices[0].0, vec![0, 1, 2]);
        assert_eq!(slices[1].0, vec![0, 1, 2]);
    }
}
