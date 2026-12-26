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

use databend_common_base::runtime::GLOBAL_MEM_STAT;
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
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::Evaluator;
use databend_common_expression::Scalar;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::TableDataType;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_meta_app::schema::is_materialized_view_engine;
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
use databend_storages_common_table_meta::meta::Compression;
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
use crate::io::block_index::BlockIndexMergeSource;
use crate::io::block_index::BlockIndexSpec;
use crate::io::block_index::create_block_index_specs;
use crate::operations::TtlDrop;
use crate::operations::recluster::LinearReclusterStrategy;
use crate::operations::recluster::ReclusterBlock;
use crate::operations::recluster::ReclusterBlockStats;
use crate::operations::recluster::ReclusterFinalCarry;
use crate::operations::recluster::ReclusterGroup;
use crate::operations::recluster::ReclusterMode;
use crate::operations::recluster::ReclusterMutator;
use crate::operations::recluster::ReclusterProperties;
use crate::operations::recluster::ScalarSlice;
use crate::operations::recluster::SelectedReclusterSegment;
use crate::statistics::reducers::merge_statistics_mut;

const RANGE_SEGMENT_SCAN_LIMIT: usize = 1024;
const RANGE_WINDOW_MAX_BLOCKS: usize = 8_192;
const SAMPLE_MAX_BLOCKS: usize = 192;
const SAMPLE_TARGET_ROWS: usize = 65_536;
const MIN_BLOCKS_PER_RANGE_BUCKET: usize = 2;
const TARGET_BUCKET_UNCOMP_BYTES: usize = 640 << 20;
const MAX_TARGET_BUCKET_UNCOMP_BYTES: usize = 3 << 30;
const MAX_BUCKETS_PER_NODE: usize = 256;
const MAX_TIGHT_BUCKET_SPAN: usize = 4;
const LINEAGE_COL_OVERSHOOT_CAP: usize = 8 << 20;
/// Per-row memory of shared index-merge lineage (`SourceRows`, 12 B) plus `RowMapping`
/// destination arrays (`dest_ord` + `dest_row`, 8 B).
const INDEX_MERGE_LINEAGE_BYTES_PER_ROW: usize = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LineageStreamCosts {
    avg_blk: usize,
    avg_over: usize,
    avg_key: usize,
    /// Per-source-block amortized memory of simultaneously live inverted-index `OutputWriter`s
    /// (`0` when this wave does not merge inverted indexes).
    avg_idx_writer: usize,
    /// Per-source-block amortized resident source index bytes (`.term`/`.fast`/`.fieldnorm`/inline)
    /// for the largest mergeable inverted index opened at once (`0` when not merging indexes).
    avg_idx_resident: usize,
    /// Extra per-row memory for shared index-merge lineage + `RowMapping` (`0` when not merging).
    index_lineage_per_row: usize,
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

/// Whether any inverted-index spec in `specs` can merge all blocks in `idxs` instead of rebuilding.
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

/// Estimates per-block page overshoot and key bytes for key-first lineage gather on sorted blocks.
/// Multi-leaf fields (`whole_field_leaf_ids`) are decoded whole and charged full uncompressed size;
/// single-leaf columns are capped by `max(8 MiB, ceil(block_size / file_size) * 1 MiB)` so high
/// dictionary/RLE expansion ratios are budgeted accurately. Requires >= 2x working-set reduction
/// unless `relax_ratio` is set (e.g. when the wave merges inverted indexes instead of rebuilding).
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

/// Populates inverted-index merge memory costs on `costs` for a mergeable wave:
/// - amortized live `OutputWriter` buffers for the largest mergeable index,
/// - amortized resident source index bytes (`.term`/`.fast`/`.fieldnorm`/inline) for the largest
///   single mergeable index (opened one index at a time), and
/// - per-row shared index-lineage + `RowMapping` allocations (`20 B/row`).
fn apply_lineage_index_merge_costs(
    costs: &mut LineageStreamCosts,
    specs: &[Arc<dyn BlockIndexSpec>],
    group_idxs: &[usize],
    blocks: &[&ReclusterBlock],
    thresholds: &databend_common_expression::BlockThresholds,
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

/// Computes `(window_outputs, window_bytes)` for lineage gather planning, matching the executor's
/// bounded serializer concurrency (`recommended_lineage_serializers`): large-block tables cap
/// concurrent serializers below `max_threads` so the planner does not charge `max_threads + 2`
/// simultaneous large output blocks and falsely reject lineage gather + inverted-index merge.
fn lineage_window_budget(
    max_threads: usize,
    max_bytes_per_block: usize,
    lineage_mem_budget: usize,
) -> (usize, usize) {
    let lineage_out_blk = (max_bytes_per_block / 5).max(100 << 20);
    let max_window_by_budget =
        ((lineage_mem_budget * 35 / 100) / lineage_out_blk).saturating_sub(1);
    let window_outputs = max_window_by_budget.clamp(2, max_threads.max(1) + 1);
    let window_bytes = (window_outputs + 1).saturating_mul(lineage_out_blk);
    (window_outputs, window_bytes)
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
    window_bytes
        .saturating_add(active_runs.saturating_mul(costs.avg_over))
        .saturating_add(key_bytes)
        .saturating_add(lineage_bytes)
        .saturating_add(idx_mem_bytes)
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
type LineageWavePlan = (Vec<usize>, Vec<Vec<usize>>);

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
        for (b, (mn, mx)) in builders.iter_mut().zip(s.min().iter().zip(s.max())) {
            b.push(mn.as_ref());
            b.push(mx.as_ref());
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

/// Splits sorted `(idx, mn, mx)` blocks at strict zero-overlap gaps (`prefix_max < next_mn`).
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

/// Keeps only the hotspot component when sorted blocks split across clean zero-overlap gaps.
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

/// Byte-weighted range partition of one sorted slice into `k >= 2` strictly disjoint node buckets.
/// Prefers clean zero-overlap cuts within ±25% of each node's byte target and requires >= 80%
/// node-local bytes and balanced per-node share.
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

/// Plans a zero-shuffle multi-node lineage wave (`nodes >= 2`):
/// Mode 1 (proportional component/range partition with byte-weighted node balance >= 80% local)
/// or Mode 2 (block-sharded pre-merge for giant-column all-overlapping waves).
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
        ok.then_some((sel, per_node))
    };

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
                let hits =
                    peak_set.map_or(0, |pc| c.iter().filter(|(i, _, _)| pc.contains(i)).count());
                let bytes: u128 = c
                    .iter()
                    .map(|&(i, _, _)| blocks[i].meta.block_size as u128)
                    .sum();
                (c, hits, bytes)
            })
            .collect();
        if !active.is_empty() {
            active.sort_unstable_by_key(|&(_, hits, bytes)| std::cmp::Reverse((hits, bytes)));
            // Highest-average (D'Hondt) slot allocation by component bytes: guarantees the top
            // peak component gets slot 0 while splitting dominant components across multiple nodes.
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
                } else if let Some((parts, part_b)) = partition_range_for_nodes(comp, blocks, k) {
                    buckets.extend(parts);
                    local_b += part_b;
                } else {
                    // Component is internally all-overlapping; keep unsplit and let the cluster
                    // balance gate below reject skewed single-node dominance.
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
                    .map(|v| {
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

/// Single-node localized input blocks streamed directly from S3 in Phase B.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct NodeTightBlocks {
    pub parts: Partitions,
    /// Per-part `(lo_bucket, hi_bucket, block_size)` in node-local coordinates, sorted by `(lo, hi)`.
    pub spans: Vec<(u16, u16, u64)>,
    /// Per-part inverted index metadata for lineage-gather index merging (empty when not merging).
    #[serde(default)]
    pub inverted_index_sources: Vec<Vec<BlockIndexMeta>>,
}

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
    pub buckets_per_node: usize,
    pub tight_blocks_by_node: Vec<NodeTightBlocks>,
    pub use_lineage_gather: bool,
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    pub remained_blocks: Vec<RetainedBlockMeta>,
    pub virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>>,
    pub removed_segment_indexes: Vec<usize>,
    pub removed_segment_summary: Statistics,
    /// Rows dropped by metadata, apart from the rows filtered while reading the wave.
    pub deleted_rows: u64,
    pub ttl_filter: bool,
    pub snapshot: Arc<TableSnapshot>,
}

/// Compute `num_buckets - 1` sorted quantile split keys from sampled encoded rows.
pub fn compute_split_keys(samples: &mut [Vec<u8>], num_buckets: usize) -> Vec<Vec<u8>> {
    if num_buckets <= 1 || samples.is_empty() {
        return Vec::new();
    }
    samples.sort_unstable();
    (1..num_buckets)
        .map(|i| samples[(samples.len() * i) / num_buckets].clone())
        .collect()
}

/// Route a mem-comparable encoded cluster key into `0..=split_keys.len()`.
pub fn route_key_to_bucket(split_keys: &[Vec<u8>], key: &[u8], salt: usize) -> usize {
    if split_keys.is_empty() {
        return 0;
    }
    let lo = split_keys.partition_point(|b| b.as_slice() < key);
    let hi = split_keys.partition_point(|b| b.as_slice() <= key);
    let eq = hi - lo;
    if lo == 0 && hi == split_keys.len() {
        salt % (split_keys.len() + 1)
    } else if eq <= 1 {
        hi
    } else {
        (lo + 1) + (salt % eq)
    }
}

/// Move balanced output cuts off equal-key runs when there is a nearby legal cut.
/// Keep the original cut for very hot keys: a key can exceed a whole block, so
/// never enlarge a block without bound merely to avoid overlap.
pub fn align_index_output_slices(
    slices: &mut [(usize, usize)],
    max_shift: usize,
    same_key: impl Fn(usize, usize) -> bool,
) {
    for i in 1..slices.len() {
        let cut = slices[i].0;
        if !same_key(cut - 1, cut) {
            continue;
        }
        let lower = cut.saturating_sub(max_shift).max(slices[i - 1].0 + 1);
        let upper = cut.saturating_add(max_shift).min(slices[i].1 - 1);
        let left = (!same_key(lower - 1, cut)).then(|| {
            let (mut lo, mut hi) = (lower, cut);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if same_key(mid, cut) {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            lo
        });
        let right = (!same_key(upper, cut)).then(|| {
            let (mut lo, mut hi) = (cut + 1, upper);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if same_key(mid, cut) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            lo
        });
        if let Some(aligned) = left
            .into_iter()
            .chain(right)
            .min_by_key(|&i| i.abs_diff(cut))
        {
            slices[i - 1].1 = aligned;
            slices[i].0 = aligned;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RangeWaveBudgets {
    in_mem_wave: usize,
    in_mem_single: usize,
    max_uncomp: usize,
    wave_comp_bytes: usize,
    single_wave_comp_bytes: usize,
}

impl RangeWaveBudgets {
    fn fits(&self, uncomp: usize, est_comp: usize, single: bool) -> bool {
        let (u_lim, c_lim) = if single {
            (self.in_mem_single, self.single_wave_comp_bytes)
        } else {
            (self.in_mem_wave, self.wave_comp_bytes)
        };
        uncomp <= u_lim || (c_lim > 0 && uncomp <= self.max_uncomp && est_comp <= c_lim)
    }
}

fn estimate_block_comp(blk: &ReclusterBlock) -> usize {
    let (u, c) = (blk.meta.block_size as usize, blk.meta.file_size as usize);
    if c > 0 {
        // Phase A buffers Flight frames compressed with FastZstd/LZ4; scale
        // stored Parquet bytes by source codec (Zstd/Gzip are ~2x tighter).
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
    let target = target_bucket_bytes.max(TARGET_BUCKET_UNCOMP_BYTES);
    let by_bytes = total_bytes.div_ceil(nodes).div_ceil(target).max(1);
    let max_by_blocks = (est_output_blocks / (nodes * MIN_BLOCKS_PER_RANGE_BUCKET)).max(1);
    by_bytes
        .max(max_threads.max(1))
        .min(max_by_blocks)
        .clamp(1, MAX_BUCKETS_PER_NODE)
}

#[allow(clippy::too_many_arguments)]
fn range_wave_budgets(
    nodes: usize,
    max_threads: usize,
    memory_threshold: usize,
    max_memory_usage: usize,
    used_memory_usage: usize,
    sort_spilling_memory_ratio: usize,
    max_query_memory_usage: usize,
    enable_sort_spill: bool,
    flight_compressed: bool,
) -> RangeWaveBudgets {
    let min_c = memory_threshold.saturating_mul(nodes).max(memory_threshold);
    let ratio = if sort_spilling_memory_ratio > 0 {
        sort_spilling_memory_ratio.min(100)
    } else {
        60
    };
    let avail_global = if max_memory_usage > 0 {
        let rem = max_memory_usage.saturating_sub(used_memory_usage);
        if rem == 0 {
            return RangeWaveBudgets {
                in_mem_wave: 0,
                in_mem_single: 0,
                max_uncomp: 0,
                wave_comp_bytes: 0,
                single_wave_comp_bytes: 0,
            };
        }
        Some(rem.saturating_mul(ratio) / 100)
    } else {
        None
    };
    let limit = enable_sort_spill
        .then(|| {
            let q = (max_query_memory_usage > 0).then_some(max_query_memory_usage);
            match (avail_global, q) {
                (Some(g), Some(q)) => Some(g.min(q)),
                (g, q) => g.or(q),
            }
        })
        .flatten();
    let Some(limit) = limit else {
        return RangeWaveBudgets {
            in_mem_wave: min_c,
            in_mem_single: min_c,
            max_uncomp: min_c,
            wave_comp_bytes: 0,
            single_wave_comp_bytes: 0,
        };
    };
    let per_wave = (limit * 48 / 100)
        .max(memory_threshold)
        .min(limit * 55 / 100);
    let per_single = (limit * 52 / 100).max(per_wave).min(limit * 60 / 100);
    let (wave_comp_bytes, single_wave_comp_bytes) = if flight_compressed {
        let comp_node = limit * 36 / 100;
        (
            comp_node.saturating_mul(nodes),
            (limit * 42 / 100).max(comp_node).saturating_mul(nodes),
        )
    } else {
        (0, 0)
    };
    let chan_cap = (limit.saturating_mul(60) / 100).saturating_mul(max_threads.max(1));
    RangeWaveBudgets {
        in_mem_wave: per_wave.saturating_mul(nodes),
        in_mem_single: per_single.saturating_mul(nodes),
        max_uncomp: limit
            .saturating_mul(8)
            .min(chan_cap)
            .max(per_single)
            .saturating_mul(nodes),
        wave_comp_bytes,
        single_wave_comp_bytes,
    }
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

fn build_key_desc(key_types: &[DataType]) -> Result<SortKeyDescription> {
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

fn split_windows_by_block_limit(
    windows: Vec<Vec<SelectedReclusterSegment>>,
    max_blocks: usize,
) -> Vec<Vec<SelectedReclusterSegment>> {
    let max_blocks = max_blocks.max(1);
    let mut out = Vec::with_capacity(windows.len());
    for w in windows {
        if w.len() <= 2
            || w.iter()
                .map(|s| s.info.summary.block_count as usize)
                .sum::<usize>()
                <= max_blocks
        {
            out.push(w);
            continue;
        }
        let start = out.len();
        let (mut cur, mut cnt) = (Vec::new(), 0usize);
        for seg in w {
            let n = seg.info.summary.block_count as usize;
            if cur.len() >= 2 && cnt.saturating_add(n) > max_blocks {
                out.push(std::mem::take(&mut cur));
                cnt = 0;
            }
            cnt = cnt.saturating_add(n);
            cur.push(seg);
        }
        if cur.len() == 1 && out.len() > start {
            out.last_mut().unwrap().extend(cur);
        } else if !cur.is_empty() {
            out.push(cur);
        }
    }
    out
}

fn select_wave_block_indices(
    candidates: &[usize],
    est_comp: &[usize],
    blocks: &[&ReclusterBlock],
    budgets: RangeWaveBudgets,
    max_segments: usize,
) -> Vec<usize> {
    let tot_u: usize = candidates
        .iter()
        .map(|&i| blocks[i].meta.block_size as usize)
        .fold(0, usize::saturating_add);
    let tot_c: usize = est_comp.iter().copied().fold(0, usize::saturating_add);
    let seg_cnt = candidates
        .iter()
        .map(|&i| blocks[i].index.segment_idx)
        .collect::<HashSet<_>>()
        .len();
    if budgets.fits(tot_u, tot_c, true) && seg_cnt <= max_segments {
        return candidates.to_vec();
    }
    let (mut sel, mut u, mut c, mut used) = (Vec::new(), 0usize, 0usize, HashSet::new());
    for (&i, &comp) in candidates.iter().zip(est_comp) {
        let s = blocks[i].index.segment_idx;
        if !used.contains(&s) && used.len() >= max_segments {
            continue;
        }
        let (nu, nc) = (
            u.saturating_add(blocks[i].meta.block_size as usize),
            c.saturating_add(comp),
        );
        if !sel.is_empty() && !budgets.fits(nu, nc, false) {
            break;
        }
        sel.push(i);
        (u, c) = (nu, nc);
        used.insert(s);
    }
    sel
}

type WaveGroupChoice = (
    Option<ReclusterGroup>,
    bool,
    Vec<usize>,
    Option<HashSet<usize>>,
);

fn scan_hotspot_candidates(
    props: &ReclusterProperties,
    group: ReclusterGroup,
    indices: &[usize],
    blocks: &[&ReclusterBlock],
    min_blocks: usize,
) -> Option<(usize, Vec<usize>, HashSet<usize>)> {
    let (peak, ordered) = LinearReclusterStrategy::scan_hotspots(props, group, indices, blocks)?
        .range_wave_candidates(indices, props.depth_threshold)?;
    if peak < 2 || ordered.len() < min_blocks {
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

#[allow(clippy::too_many_arguments)]
fn pick_best_wave_group(
    props: &ReclusterProperties,
    groups: BTreeMap<(ReclusterGroup, ScalarSlice<'_>), Vec<usize>>,
    blocks: &[&ReclusterBlock],
    nodes: usize,
    budgets: RangeWaveBudgets,
    min_blocks_for: impl Fn(&[usize]) -> usize,
    cross_level_fits: impl Fn(&[usize]) -> bool,
) -> Option<WaveGroupChoice> {
    let mut best: Option<((bool, bool, usize), WaveGroupChoice)> = None;
    let is_unord = |idxs: &[usize]| {
        idxs.iter()
            .any(|&i| matches!(blocks[i].stats, ReclusterBlockStats::Normalized(_)))
    };
    if props.mode == ReclusterMode::Aggressive {
        let mut by_part: BTreeMap<_, (usize, Vec<usize>)> = BTreeMap::new();
        for ((_, part), idxs) in &groups {
            let e = by_part.entry(*part).or_insert_with(|| (0, Vec::new()));
            e.0 += 1;
            e.1.extend_from_slice(idxs);
        }
        for (_, (cnt, idxs)) in by_part {
            let min_blocks = min_blocks_for(&idxs);
            if cnt < 2 || idxs.len() < min_blocks || is_unord(&idxs) {
                continue;
            }
            let Some((peak, cands, pc)) = scan_hotspot_candidates(
                props,
                ReclusterGroup::LowMaturity,
                &idxs,
                blocks,
                min_blocks,
            ) else {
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
            let prio = (false, true, peak);
            if (budgets.fits(tot_u, tot_c, true) || cross_level_fits(&cands))
                && segs <= MAX_SEGMENT_LOCATIONS_PER_CLAIM
                && best.as_ref().is_none_or(|(bp, _)| prio > *bp)
            {
                best = Some((prio, (None, false, cands, Some(pc))));
            }
        }
    }
    for ((group, _), idxs) in groups {
        let min_blocks = min_blocks_for(&idxs);
        if idxs.len() < min_blocks {
            continue;
        }
        let unord = is_unord(&idxs);
        let (prio, cands, pc) = if unord {
            ((true, false, idxs.len()), idxs, None)
        } else if let Some((peak, c, pc)) =
            scan_hotspot_candidates(props, group, &idxs, blocks, min_blocks)
        {
            ((false, false, peak), c, Some(pc))
        } else {
            continue;
        };
        if best.as_ref().is_none_or(|(bp, _)| prio > *bp) {
            best = Some((prio, (Some(group), unord, cands, pc)));
        }
    }
    best.map(|(_, c)| c)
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

impl FuseTable {
    /// Plan one range-partitioned wave for linear `RECLUSTER FINAL` (single-node or multi-node).
    #[async_backtrace::framed]
    pub async fn plan_distributed_range_recluster(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        limit: Option<usize>,
        mode: ReclusterMode,
        carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
        ttl: Option<Arc<TtlDrop>>,
    ) -> Result<Option<DistributedRangeReclusterPlan>> {
        let start = Instant::now();
        let nodes = ctx.get_cluster().nodes.len().max(1);
        if self.cluster_key_id().is_none()
            || limit == Some(0)
            || carry.vector_full_pass.is_some()
            || is_materialized_view_engine(self.engine())
        {
            return Ok(None);
        }
        let Some(snapshot) = self
            .read_table_snapshot_with_policy(ctx.cache_policy())
            .await?
        else {
            return Ok(None);
        };
        // A wave that filters expired rows reads the TTL columns with the keys.
        let ttl_leaf_ids = ttl
            .as_ref()
            .map(|ttl| ttl.leaf_column_ids().to_vec())
            .unwrap_or_default();
        let mutator = Arc::new(
            ReclusterMutator::try_create(self, ctx.clone(), snapshot.as_ref(), mode)?.with_ttl(ttl),
        );
        let schema_fields = self.schema();
        let prepared = &mutator.properties.prepared_cluster_key_exprs;
        let bad_key = !prepared.iter().any(|k| !k.column_refs.is_empty())
            || prepared
                .iter()
                .flat_map(|k| &k.column_refs)
                .any(|&(c, _, _)| {
                    schema_fields
                        .fields()
                        .get(c)
                        .is_none_or(|f| matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))))
                });
        if mutator.properties.cluster_key_info.cluster_type != ClusterType::Linear
            || !mutator.strategy.supports_ordered_merge()
            || !prepared
                .iter()
                .all(|key| VariableRowConverter::support_data_type(&key.data_type))
            || schema_fields
                .fields()
                .iter()
                .any(|f| matches!(f.data_type(), TableDataType::AggregateState { .. }))
            || bad_key
        {
            return Ok(None);
        }
        let ck_id = mutator.properties.cluster_key_info.cluster_key_id();
        if carry.cluster_key_id != ck_id {
            (
                carry.scan_cursor,
                carry.range_exhausted_cursor,
                carry.cluster_key_id,
            ) = (0, None, ck_id);
            carry.pending.clear();
        }
        let settings = ctx.get_settings();
        let max_threads = settings.get_max_threads()? as usize;
        let seg_limit = limit.unwrap_or(RANGE_SEGMENT_SCAN_LIMIT);
        let scan_start = carry.scan_cursor.min(snapshot.segments.len());
        let scan_end = scan_start
            .saturating_add(seg_limit.max(max_threads * 4))
            .min(snapshot.segments.len());
        if scan_start >= scan_end || carry.range_exhausted_cursor == Some(scan_start) {
            return Ok(None);
        }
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
        let (windows, expired_segments) = if scan_locs.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let (pctx, pruner, conc) = Self::create_recluster_segment_pruner(
                &ctx,
                self.file_owner(),
                self.schema_with_stream(),
                self.get_operator(),
                &push_downs,
            )?;
            let probe = Self::segment_pruning(pctx, pruner, conc, scan_locs).await?;
            let (probe, expired) = mutator
                .split_expired_segments(probe, carry, max_threads)
                .await?;
            let windows = if probe.is_empty() {
                Vec::new()
            } else {
                split_windows_by_block_limit(
                    mutator
                        .select_segments(&probe, seg_limit.min(MAX_SEGMENT_LOCATIONS_PER_CLAIM))?,
                    RANGE_WINDOW_MAX_BLOCKS,
                )
            };
            (windows, expired)
        };
        // Without a range wave, linear planning also handles metadata-only deletions.
        if windows.is_empty() {
            if claimed_segments.is_empty() {
                carry.range_exhausted_cursor = Some(scan_start);
            }
            return Ok(None);
        }

        let max_mem = settings.get_max_memory_usage()? as usize;
        let used_mem = GLOBAL_MEM_STAT
            .get_memory_usage()
            .max(ctx.get_max_node_memory_usage());
        let max_query_mem = settings.get_max_query_memory_usage()? as usize;
        let budgets = range_wave_budgets(
            nodes,
            max_threads,
            mutator.properties.memory_threshold,
            max_mem,
            used_mem,
            settings.get_sort_spilling_memory_ratio()?,
            max_query_mem,
            ctx.get_enable_sort_spill(),
            nodes == 1 || settings.get_query_flight_compression()?.is_some(),
        );
        let per_node_in_mem = budgets.in_mem_single / nodes.max(1);
        let avail_node_mem = match (max_mem > 0, max_query_mem > 0) {
            (true, true) => max_mem.saturating_sub(used_mem).min(max_query_mem),
            (true, false) => max_mem.saturating_sub(used_mem),
            (false, true) => max_query_mem,
            (false, false) => per_node_in_mem,
        };
        let lineage_mem_budget = (avail_node_mem * 40 / 100).max(per_node_in_mem);
        let (lineage_window_outputs, lineage_win_mem) = lineage_window_budget(
            max_threads,
            mutator.properties.block_thresholds.max_bytes_per_block,
            lineage_mem_budget,
        );
        let coord_sample_budget =
            (budgets.in_mem_wave / nodes.max(1) / 4).clamp(64 << 20, 512 << 20);
        let base_min_blocks = (nodes * 4).max(8);
        let (decode_rt, decode_sem) = (
            carry.decode_runtime(max_threads)?,
            Arc::new(Semaphore::new(max_threads * 2)),
        );
        let key_types: Vec<_> = prepared.iter().map(|k| k.data_type.clone()).collect();
        let allow_tight = !self.change_tracking_enabled();
        let stored_leaf_ids = crate::operations::stored_leaf_column_ids(&self.schema());
        let has_unmat_stored = |idxs: &[usize], blocks: &[&ReclusterBlock]| {
            !stored_leaf_ids.is_empty()
                && idxs.iter().any(|&i| {
                    stored_leaf_ids
                        .iter()
                        .any(|id| blocks[i].meta.column_meta(id).is_none())
                })
        };
        // The narrow hidden table of a SECONDARY index gains nothing from gathering by lineage,
        // and its rewritten rows must pass `IndexRowFilter`, which only the sort path applies.
        let table_supports_lineage = !carry.lineage_disabled
            && !self.table_info.meta.is_secondary_index_table()
            && matches!(self.get_storage_format(), crate::FuseStorageFormat::Parquet)
            && !self.change_tracking_enabled()
            && !is_materialized_view_engine(self.engine())
            && !self.schema().fields().iter().any(|f| {
                matches!(f.data_type(), TableDataType::AggregateState { .. })
                    || matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_)))
            });
        let merge_specs: Vec<Arc<dyn BlockIndexSpec>> = if table_supports_lineage
            && !carry.index_merge_disabled
            && settings.get_enable_recluster_inverted_index_merge()?
            && !self.table_info.meta.indexes.is_empty()
        {
            let vector_build_threshold = settings.get_vector_index_build_threshold()? as usize;
            create_block_index_specs(self, self.schema_with_stream(), vector_build_threshold)?
                .into_iter()
                .filter(|spec| spec.index_name().is_some())
                .collect()
        } else {
            Vec::new()
        };
        let (key_leaf_ids, whole_field_leaf_ids): (HashSet<ColumnId>, HashSet<ColumnId>) =
            if table_supports_lineage {
                let table_schema = self.schema();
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

        for win_segs in windows {
            let mut blocks_by_seg = mutator
                .gather_blocks(&win_segs, decode_rt.clone(), decode_sem.clone())
                .await?;
            let blocks = mutator.candidate_blocks(&blocks_by_seg);
            let Some((group_opt, _unord, group_idxs, peak_set)) = pick_best_wave_group(
                &mutator.properties,
                mutator.bin_blocks_into_groups(&blocks),
                &blocks,
                nodes,
                budgets,
                |idxs| {
                    if nodes == 1
                        && group_has_mergeable_inverted_index(&merge_specs, idxs, &blocks)
                            .unwrap_or(false)
                    {
                        2
                    } else {
                        base_min_blocks
                    }
                },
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
                                    &mutator.properties.block_thresholds,
                                );
                            }
                            lineage_peak_mem(
                                cands,
                                &blocks,
                                costs,
                                lineage_window_outputs,
                                lineage_win_mem,
                            ) <= lineage_mem_budget
                        })
                },
            ) else {
                continue;
            };

            let group_supports_lineage =
                table_supports_lineage && !has_unmat_stored(&group_idxs, &blocks);
            let has_mergeable_index = group_supports_lineage
                && group_has_mergeable_inverted_index(&merge_specs, &group_idxs, &blocks)?;
            let lineage_min_blocks = if nodes == 1 && has_mergeable_index {
                2
            } else {
                base_min_blocks
            };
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
                                &mutator.properties.block_thresholds,
                            );
                        }
                        costs
                    })
                })
                .flatten();
            let lineage_plan: Option<LineageWavePlan> = match lineage_costs {
                Some(costs) if nodes == 1 => {
                    let comp_idxs = restrict_to_hotspot_component(
                        &group_idxs,
                        peak_set.as_ref(),
                        &blocks,
                        &key_types,
                    )?;
                    let l_sel = select_lineage_wave_indices(
                        &comp_idxs,
                        &blocks,
                        costs,
                        lineage_window_outputs,
                        lineage_win_mem,
                        lineage_mem_budget,
                        MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                    );
                    (l_sel.len() >= lineage_min_blocks
                        && peak_set
                            .as_ref()
                            .is_none_or(|pc| l_sel.iter().filter(|i| pc.contains(i)).count() >= 2))
                    .then(|| (l_sel.clone(), vec![l_sel]))
                }
                Some(costs) => plan_multi_node_lineage_wave(
                    group_opt,
                    &group_idxs,
                    peak_set.as_ref(),
                    &blocks,
                    &key_types,
                    costs,
                    nodes,
                    lineage_window_outputs,
                    lineage_win_mem,
                    lineage_mem_budget,
                    base_min_blocks,
                    MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                    has_mergeable_index,
                )?,
                None => None,
            };
            let (sel, lineage_by_node) = match lineage_plan {
                Some((l_sel, per_node)) => (l_sel, Some(per_node)),
                None => {
                    let comp_idxs = restrict_to_hotspot_component(
                        &group_idxs,
                        peak_set.as_ref(),
                        &blocks,
                        &key_types,
                    )?;
                    let est_comp = estimate_candidates_phase_a_comp(&comp_idxs, &blocks, nodes);
                    (
                        select_wave_block_indices(
                            &comp_idxs,
                            &est_comp,
                            &blocks,
                            budgets,
                            MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                        ),
                        None,
                    )
                }
            };
            let merge_lineage_wave = lineage_by_node.is_some() && has_mergeable_index;
            let min_sel = if nodes == 1 && merge_lineage_wave {
                2
            } else {
                base_min_blocks
            };
            if sel.len() < min_sel
                || peak_set
                    .as_ref()
                    .is_some_and(|pc| sel.iter().filter(|i| pc.contains(i)).count() < 2)
            {
                continue;
            }
            let metas: Vec<_> = sel.iter().map(|&i| blocks[i].meta.clone()).collect();
            let (total_rows, total_bytes, total_compressed) =
                metas.iter().fold((0, 0, 0), |(r, b, c), m| {
                    (
                        r + m.row_count as usize,
                        b + m.block_size as usize,
                        c + m.file_size as usize,
                    )
                });
            if total_rows == 0
                || (nodes == 1
                    && total_bytes <= mutator.properties.memory_threshold
                    && !merge_lineage_wave)
            {
                continue;
            }
            let use_lineage_gather = lineage_by_node.is_some();
            let (split_keys, buckets_per_node, num_buckets, phase_a, tight_by_node) = if let Some(
                per_node,
            ) =
                lineage_by_node
            {
                let tight = per_node
                    .into_iter()
                    .map(|idxs| {
                        idxs.into_iter()
                            .map(|i| (blocks[i].meta.clone(), 0u16, 0u16))
                            .collect::<Vec<_>>()
                    })
                    .collect();
                (Vec::new(), 1usize, nodes, Vec::new(), tight)
            } else {
                let (rpb, _) = mutator.properties.block_thresholds.calc_rows_for_recluster(
                    total_rows,
                    total_bytes,
                    total_compressed,
                );
                let target_bucket_bytes =
                    (budgets.in_mem_single / nodes.max(1) / max_threads.max(1))
                        .saturating_mul(2)
                        .clamp(TARGET_BUCKET_UNCOMP_BYTES, MAX_TARGET_BUCKET_UNCOMP_BYTES);
                let buckets_per_node = choose_buckets_per_node(
                    nodes,
                    max_threads,
                    total_bytes,
                    total_rows.div_ceil(rpb.max(1)),
                    target_bucket_bytes,
                );
                let num_buckets = nodes.saturating_mul(buckets_per_node);
                ctx.set_status_info(&format!(
                    "[FUSE-RECLUSTER] stage=sample | segs={}..{}/{} wave={}blks({:.1}GiB) buckets={}",
                    scan_start,
                    scan_end,
                    snapshot.segments.len(),
                    metas.len(),
                    total_bytes as f64 / (1u64 << 30) as f64,
                    num_buckets,
                ));
                let split_keys = match self
                    .sample_cluster_key_splits(
                        ctx.clone(),
                        &mutator,
                        &metas,
                        num_buckets,
                        coord_sample_budget,
                    )
                    .await
                {
                    Ok(s) => s,
                    Err(e) if e.code() == ErrorCode::MEMORY_EXCEEDS_LIMIT => return Ok(None),
                    Err(e) => return Err(e),
                };
                let (phase_a, tight_by_node) = classify_wave_blocks(
                    &sel,
                    &blocks,
                    &key_types,
                    &split_keys,
                    nodes,
                    buckets_per_node,
                    allow_tight,
                )?;
                (
                    split_keys,
                    buckets_per_node,
                    num_buckets,
                    phase_a,
                    tight_by_node,
                )
            };

            let level = match group_opt {
                Some(g) => g.base_level(&sel, &blocks),
                None => cross_level_base_level(&sel, &blocks),
            };
            let mut by_win: HashMap<usize, Vec<usize>> = HashMap::new();
            for &i in &sel {
                by_win
                    .entry(blocks[i].index.segment_idx)
                    .or_default()
                    .push(blocks[i].index.block_idx);
            }
            if by_win.len() > MAX_SEGMENT_LOCATIONS_PER_CLAIM {
                continue;
            }

            let schema = self.schema_with_stream();
            let col_nodes = ColumnNodes::new_from_schema(&schema.as_ref().into(), Some(&schema));
            let pa_metas: Vec<_> = phase_a.into_iter().map(|m| (None, m)).collect();
            let (stats, parts) =
                FuseTable::to_partitions(Some(&schema), &pa_metas, &col_nodes, None, None);
            let carry_index_sources = use_lineage_gather && !merge_specs.is_empty();
            let tight_blocks_by_node: Vec<_> = tight_by_node
                .into_iter()
                .map(|nt| {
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
                    }
                })
                .collect();

            let mut vc_planner =
                VirtualColumnLayoutPlanner::create(mutator.virtual_column_layout_policy);
            let (mut removed_idxs, mut removed_summary, mut vc_schemas, mut retained) = (
                Vec::with_capacity(by_win.len()),
                Statistics::default(),
                Vec::new(),
                Vec::new(),
            );
            let mut deleted_rows = 0;
            for (wpos, bidxs) in by_win {
                let info = &win_segs[wpos].info;
                let seg_info = Arc::new(SegmentInfo {
                    format_version: info.format_version,
                    blocks: blocks_by_seg[wpos].drain(..).map(|b| b.meta).collect(),
                    summary: info.summary.clone(),
                });
                vc_planner.add_blocks(
                    seg_info.summary.virtual_segment_schema.as_ref(),
                    bidxs.iter().map(|&bi| seg_info.blocks[bi].as_ref()),
                );
                merge_statistics_mut(
                    &mut removed_summary,
                    &mutator
                        .column_defaults
                        .segment_summary(&seg_info.summary, &seg_info.blocks),
                    Some(&mutator.properties.cluster_key_info),
                );
                removed_idxs.push(win_segs[wpos].loc.segment_idx);
                let sel_set: HashSet<usize> = bidxs.into_iter().collect();
                let unsel = mutator.retained_block_indices(
                    &seg_info,
                    |idx| sel_set.contains(&idx),
                    &mut deleted_rows,
                );
                if !unsel.is_empty() {
                    vc_schemas.push(
                        seg_info
                            .summary
                            .virtual_segment_schema
                            .clone()
                            .map(Arc::new),
                    );
                    retained.push((vc_schemas.len() - 1, seg_info, unsel));
                }
            }
            removed_idxs.sort_unstable_by(|a, b| b.cmp(a));
            deleted_rows += mutator.drop_expired_segments(
                expired_segments,
                &mut removed_idxs,
                &mut removed_summary,
            );
            let remained_blocks = mutator.gather_retained_blocks(retained).await?;
            carry.pending.clear();
            (carry.scan_cursor, carry.range_exhausted_cursor) = (scan_start, None);
            info!(
                event = "recluster.range_planned", table_id = self.get_id(), nodes, buckets = num_buckets,
                phase_a = parts.len(), tight = tight_blocks_by_node.iter().map(|t| t.parts.len()).sum::<usize>(),
                lineage_gather = use_lineage_gather, index_merge = merge_lineage_wave,
                bytes = total_bytes, plan_ms = start.elapsed().as_millis() as u64;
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
                buckets_per_node,
                tight_blocks_by_node,
                use_lineage_gather,
                virtual_column_layout: vc_planner.build(),
                remained_blocks,
                virtual_schemas: vc_schemas,
                removed_segment_indexes: removed_idxs,
                removed_segment_summary: removed_summary,
                deleted_rows,
                ttl_filter: mutator.needs_ttl_filter(metas.iter()),
                snapshot,
            }));
        }
        if claimed_segments.is_empty() {
            carry.range_exhausted_cursor = Some(scan_start);
        }
        Ok(None)
    }

    async fn sample_cluster_key_splits(
        &self,
        ctx: Arc<dyn TableContext>,
        mutator: &ReclusterMutator,
        metas: &[Arc<BlockMeta>],
        num_buckets: usize,
        coord_budget: usize,
    ) -> Result<Vec<Vec<u8>>> {
        let non_empty: Vec<_> = metas.iter().filter(|m| m.row_count > 0).cloned().collect();
        if num_buckets <= 1 || non_empty.is_empty() {
            return Ok(Vec::new());
        }
        let prepared = &mutator.properties.prepared_cluster_key_exprs;
        let used_cols: Vec<usize> = prepared
            .iter()
            .flat_map(|k| k.column_refs.iter().map(|&(c, _, _)| c))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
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
            / self.schema().fields().len().max(1))
        .max(4 << 20);
        let max_conc =
            ((ctx.get_settings().get_max_threads()? as usize).clamp(1, 32) * 4).clamp(8, 32);
        let conc = (coord_budget / est_key_blk_bytes).clamp(1, max_conc);

        let reader = BlockReader::create(
            ctx.clone(),
            self.file_owner(),
            self.get_operator(),
            self.schema(),
            Projection::Columns(used_cols),
            CachePolicy::READ_ONLY,
        )?;
        let (read_settings, fmt, fctx) = (
            ReadSettings::from_ctx(&ctx)?,
            self.get_storage_format(),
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
                let enc =
                    VariableRowConverter::new(key_desc)?.convert(&DataBlock::new(entries, m))?;
                Ok((0..enc.len()).map(|r| enc.row(r).to_vec()).collect())
            }
        });
        let mut samples = Vec::new();
        for batch in
            execute_futures_in_parallel(futs, conc, conc * 2, "recluster-range-sample".into())
                .await?
        {
            samples.extend(batch?);
        }
        Ok(compute_split_keys(&mut samples, num_buckets))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockThresholds;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_functions::local_fn;
    use databend_storages_common_table_meta::meta::ClusterKeyInfo;
    use databend_storages_common_table_meta::meta::ClusterStatistics;
    use databend_storages_common_table_meta::meta::CompactSegmentInfo;
    use databend_storages_common_table_meta::meta::MetaCompression;
    use databend_storages_common_table_meta::meta::MetaEncoding;
    use databend_storages_common_table_meta::meta::RawBlockMeta;

    use super::*;
    use crate::operations::common::BlockMetaIndex;
    use crate::statistics::ClusterStatsGenerator;
    use crate::statistics::ClusterStatsKey;
    use crate::statistics::ClusterStatsLayout;
    use crate::statistics::gen_columns_statistics;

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
            sz / 5,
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
    fn test_index_output_cuts_do_not_split_repeated_string_keys() -> Result<()> {
        let func_ctx = FunctionContext::default();
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "index_key",
            TableDataType::String,
        )]));
        let substr = local_fn!("substr").call(vec![
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                display_name: "index_key".to_string(),
                data_type: DataType::String,
            }),
            Constant {
                span: None,
                scalar: Scalar::from(1_i64),
                data_type: DataType::Number(NumberDataType::Int64),
            }
            .into(),
            Constant {
                span: None,
                scalar: Scalar::from(32_u64),
                data_type: DataType::Number(NumberDataType::UInt64),
            }
            .into(),
        ])?;
        let generator = ClusterStatsGenerator::new(
            1,
            vec![ClusterStatsKey {
                offset: 1,
                source_column_id: None,
            }],
            1,
            1,
            BlockThresholds::default(),
            vec![],
            ClusterStatsLayout::Linear,
            vec![],
            func_ctx.clone(),
        );
        for width in [16, 32] {
            // A sorted index has distinct (key, block ID) rows, not distinct keys.
            let keys: Vec<_> = (0..10_000).map(|i| format!("{:0width$}", i / 7)).collect();
            let mut block = DataBlock::new_from_columns(vec![StringType::from_data(
                keys.iter().map(String::as_str),
            )]);
            let cluster_key = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS).run(&substr)?;
            block.add_entry(BlockEntry::new(cluster_key, || {
                (DataType::String, keys.len())
            }));
            let mut slices: Vec<_> = (0..100).map(|i| (i * 100, (i + 1) * 100)).collect();
            let depth = |slices: &[(usize, usize)]| -> Result<_> {
                let mut events = Vec::new();
                for &(s, e) in slices {
                    let state = generator.gen_stats_for_append(block.slice(s..e))?;
                    let stats = state.cluster_stats.unwrap();
                    let col_stats = gen_columns_statistics(
                        &state.data_block,
                        None,
                        &schema,
                        &BTreeMap::from([(0, 32)]),
                        state.column_min_max,
                    )?;
                    assert_eq!(col_stats[&0].min(), &stats.min()[0]);
                    assert_eq!(col_stats[&0].max(), &stats.max()[0]);
                    events.push((stats.min()[0].clone(), 0));
                    events.push((stats.max()[0].clone(), 1));
                }
                events.sort_unstable();
                let mut live = 0;
                let mut max = 0;
                let mut sum = 0;
                for (_, kind) in events {
                    if kind == 0 {
                        live += 1;
                        max = max.max(live);
                        sum += live;
                    } else {
                        live -= 1;
                    }
                }
                Ok((max, sum as f64 / slices.len() as f64))
            };
            assert!(depth(&slices)?.1 > 1.8);
            align_index_output_slices(&mut slices, 10, |a, b| {
                block.get_by_offset(1).index(a) == block.get_by_offset(1).index(b)
            });
            assert_eq!(depth(&slices)?, (1, 1.0));
            assert_eq!(slices.first().unwrap().0, 0);
            assert_eq!(slices.last().unwrap().1, keys.len());
            assert!(slices.windows(2).all(|w| w[0].1 == w[1].0));
            assert!(slices.iter().all(|&(s, e)| (80..=120).contains(&(e - s))));
        }
        let mut hot = [(0, 100), (100, 200)];
        align_index_output_slices(&mut hot, 10, |_, _| true);
        assert_eq!(hot, [(0, 100), (100, 200)]);
        Ok(())
    }

    #[test]
    fn test_split_keys_routing_and_budgets() {
        let mut s: Vec<Vec<u8>> = (0u8..100).map(|v| vec![v]).collect();
        let splits = compute_split_keys(&mut s, 4);
        assert_eq!(splits, vec![vec![25], vec![50], vec![75]]);
        assert_eq!(route_key_to_bucket(&splits, &[25], 0), 1);
        assert_eq!(
            (0..6)
                .map(|salt| route_key_to_bucket(&[vec![7]], &[7], salt))
                .collect::<HashSet<_>>(),
            HashSet::from([0, 1])
        );

        let b = range_wave_budgets(4, 8, 1 << 30, 12 << 30, 0, 60, 6 << 30, true, true);
        assert_eq!(b.wave_comp_bytes, 4 * ((6usize << 30) * 36 / 100));
        assert!(b.fits(20 << 30, 4 << 30, false) && !b.fits(20 << 30, 12 << 30, false));
        assert!(!b.fits(250 << 30, 1 << 30, false));
        assert_eq!(choose_buckets_per_node(4, 16, 200 << 30, 800, 3 << 30), 17);
    }

    #[test]
    fn test_classify_wave_blocks_select_and_split_windows() {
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
        let (phase_a1, tight1) =
            classify_wave_blocks(&[0, 1, 2, 3], &refs, &key_types, &splits, 1, 8, true).unwrap();
        assert_eq!((tight1.len(), tight1[0].len(), phase_a1.len()), (1, 2, 2));
        assert_eq!(cross_level_base_level(&[0, 1, 2], &refs), 1);

        let big: Vec<_> = (0..20_000)
            .map(|i| SelectedReclusterSegment {
                loc: SegmentLocation {
                    segment_idx: i,
                    location: (format!("s{i}"), 4),
                    snapshot_loc: None,
                },
                info: Arc::new(CompactSegmentInfo {
                    format_version: 4,
                    summary: Statistics {
                        block_count: 5,
                        ..Default::default()
                    },
                    raw_block_metas: RawBlockMeta {
                        bytes: Vec::new(),
                        encoding: MetaEncoding::Bincode,
                        compression: MetaCompression::None,
                    },
                }),
            })
            .collect();
        let split = split_windows_by_block_limit(vec![big], RANGE_WINDOW_MAX_BLOCKS);
        assert_eq!(split.iter().map(Vec::len).sum::<usize>(), 20_000);
        assert!(split.iter().all(|w| {
            w.iter()
                .map(|s| s.info.summary.block_count as usize)
                .sum::<usize>()
                <= RANGE_WINDOW_MAX_BLOCKS
        }));
    }

    #[test]
    fn test_lineage_overlap_sizing_and_multi_node_fusion() {
        let key_types = vec![DataType::Number(NumberDataType::Int64)];
        let wide = LineageStreamCosts {
            avg_blk: 200 << 20,
            avg_over: 55 << 20,
            avg_key: 1 << 20,
            avg_idx_writer: 0,
            avg_idx_resident: 0,
            index_lineage_per_row: 0,
        };
        let giant = LineageStreamCosts {
            avg_blk: 180 << 20,
            avg_over: 10 << 20,
            avg_key: 1 << 20,
            avg_idx_writer: 0,
            avg_idx_resident: 0,
            index_lineage_per_row: 0,
        };

        // Low-overlap vs high-overlap single-node sizing.
        let low: Vec<_> = (0..400)
            .map(|i| {
                make_blk(
                    i % 10,
                    i,
                    (i / 4) as i64 * 100,
                    (i / 4) as i64 * 100 + 99,
                    200 << 20,
                    1,
                    false,
                )
            })
            .collect();
        let low_r: Vec<_> = low.iter().collect();
        let all400: Vec<usize> = (0..400).collect();
        assert_eq!(max_overlap_depth(&all400, &low_r), 4);
        assert_eq!(
            lineage_peak_mem(&all400[..10], &low_r, wide, 2, 100 << 20),
            (100 << 20) + 8 * wide.avg_over + 10 * wide.avg_key + 10 * 100 * 8
        );
        assert_eq!(
            select_lineage_wave_indices(&all400, &low_r, wide, 17, 1800 << 20, 12 << 30, 1024)
                .len(),
            400
        );

        let high: Vec<_> = (0..300)
            .map(|i| make_blk(i % 10, i, 0, 10_000, 200 << 20, 0, false))
            .collect();
        let high_r: Vec<_> = high.iter().collect();
        let all300: Vec<usize> = (0..300).collect();
        assert_eq!(max_overlap_depth(&all300, &high_r), 300);
        let sel_h =
            select_lineage_wave_indices(&all300, &high_r, wide, 17, 1800 << 20, 12 << 30, 1024);
        assert!(sel_h.len() > 150 && sel_h.len() < 220);

        // Mode 1B: connected overlapping chain partitioned across 4 nodes.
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
            16,
            1024,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(sel_1b.len(), 376);
        assert!(per_node_1b.iter().all(|n| n.len() >= 90));

        // Mode 1A: 3 disconnected pockets -> 1 pocket per node; single-stream keeps 1 component.
        let pockets: Vec<_> = [1_000i64, 5_000, 9_000]
            .into_iter()
            .enumerate()
            .flat_map(|(p, b)| {
                (0..7).map(move |j| make_blk(p, p * 7 + j, b, b + 50, 200 << 20, 1, false))
            })
            .collect();
        let pocket_r: Vec<_> = pockets.iter().collect();
        let all21: Vec<usize> = (0..21).collect();
        let (sel_1a, per_node_1a) = plan_multi_node_lineage_wave(
            Some(ReclusterGroup::LowMaturity),
            &all21,
            None,
            &pocket_r,
            &key_types,
            wide,
            4,
            8,
            900 << 20,
            4800 << 20,
            16,
            1024,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            (
                sel_1a.len(),
                per_node_1a.iter().map(Vec::len).collect::<Vec<_>>(),
            ),
            (21, vec![7, 7, 7, 0])
        );
        assert_eq!(
            restrict_to_hotspot_component(&all21, None, &pocket_r, &key_types)
                .unwrap()
                .len(),
            7
        );

        // Mode 2: giant-column all-overlapping sharding vs wide rejection.
        let (sel_2, per_node_2) = plan_multi_node_lineage_wave(
            Some(ReclusterGroup::Level(0)),
            &all300[..168],
            None,
            &high_r,
            &key_types,
            giant,
            4,
            8,
            900 << 20,
            4800 << 20,
            16,
            1024,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(sel_2.len(), 168);
        assert!(per_node_2.iter().all(|n| n.len() == 42));
        assert!(
            plan_multi_node_lineage_wave(
                Some(ReclusterGroup::Level(0)),
                &all300[..168],
                None,
                &high_r,
                &key_types,
                wide,
                4,
                8,
                900 << 20,
                4800 << 20,
                16,
                1024,
                false,
            )
            .unwrap()
            .is_none()
        );
        // With mergeable inverted indexes, all-overlapping Level 0 waves shard across nodes.
        let (sel_2_idx, per_node_2_idx) = plan_multi_node_lineage_wave(
            Some(ReclusterGroup::Level(0)),
            &all300[..168],
            None,
            &high_r,
            &key_types,
            wide,
            4,
            8,
            900 << 20,
            4800 << 20,
            16,
            1024,
            true,
        )
        .unwrap()
        .unwrap();
        assert_eq!(sel_2_idx.len(), 168);
        assert!(per_node_2_idx.iter().all(|n| n.len() == 42));

        // Skewed multi-component (88% dominant + 12% secondary on 4 nodes): proportional
        // allocation splits the dominant component across all 4 nodes instead of stranding 3 idle.
        let mut skewed: Vec<_> = (0..320)
            .map(|i| {
                make_blk(
                    i % 8,
                    i,
                    (i / 4) as i64 * 90,
                    (i / 4) as i64 * 90 + 99,
                    200 << 20,
                    1,
                    false,
                )
            })
            .collect();
        for j in 0..44 {
            skewed.push(make_blk(
                8,
                320 + j,
                100_000 + (j / 4) as i64 * 90,
                100_000 + (j / 4) as i64 * 90 + 99,
                200 << 20,
                1,
                false,
            ));
        }
        let skewed_refs: Vec<_> = skewed.iter().collect();
        let all_skewed: Vec<usize> = (0..skewed.len()).collect();
        let (skew_sel, skew_per_node) = plan_multi_node_lineage_wave(
            Some(ReclusterGroup::LowMaturity),
            &all_skewed,
            None,
            &skewed_refs,
            &key_types,
            wide,
            4,
            8,
            900 << 20,
            4800 << 20,
            16,
            1024,
            false,
        )
        .unwrap()
        .unwrap();
        assert!(skew_sel.len() >= 280);
        assert!(skew_per_node.iter().all(|n| n.len() >= 65 && n.len() <= 85));

        // Moderate 4-component skew (200, 100, 96, 80 blocks on 4 nodes): largest component gets
        // 2 nodes (~100 each) and next two get 1 node each, balancing all 4 nodes.
        let mut multi_comp = Vec::new();
        for (c_idx, (base, cnt)) in [
            (0i64, 200usize),
            (50_000, 100),
            (100_000, 96),
            (150_000, 80),
        ]
        .into_iter()
        .enumerate()
        {
            for j in 0..cnt {
                multi_comp.push(make_blk(
                    c_idx,
                    multi_comp.len(),
                    base + (j / 4) as i64 * 90,
                    base + (j / 4) as i64 * 90 + 99,
                    200 << 20,
                    1,
                    false,
                ));
            }
        }
        let multi_refs: Vec<_> = multi_comp.iter().collect();
        let all_multi: Vec<usize> = (0..multi_comp.len()).collect();
        let (multi_sel, multi_per_node) = plan_multi_node_lineage_wave(
            Some(ReclusterGroup::LowMaturity),
            &all_multi,
            None,
            &multi_refs,
            &key_types,
            wide,
            4,
            8,
            900 << 20,
            4800 << 20,
            16,
            1024,
            false,
        )
        .unwrap()
        .unwrap();
        assert!(multi_sel.len() >= 380);
        assert!(
            multi_per_node
                .iter()
                .all(|n| n.len() >= 85 && n.len() <= 105)
        );

        // Skewed all-overlapping dominant component (160 all-overlapping + 20 secondary): Mode 1
        // rejects single-node dominance (89% > 50%), falling through to Mode 2 (giant) or None (wide).
        let mut skew_overlap: Vec<_> = (0..160)
            .map(|i| make_blk(i % 4, i, 0, 10_000, 200 << 20, 0, false))
            .collect();
        for j in 0..20 {
            skew_overlap.push(make_blk(4, 160 + j, 50_000, 60_000, 200 << 20, 0, false));
        }
        let skew_overlap_refs: Vec<_> = skew_overlap.iter().collect();
        let all_skew_overlap: Vec<usize> = (0..skew_overlap.len()).collect();
        assert!(
            plan_multi_node_lineage_wave(
                Some(ReclusterGroup::Level(0)),
                &all_skew_overlap,
                None,
                &skew_overlap_refs,
                &key_types,
                wide,
                4,
                8,
                900 << 20,
                4800 << 20,
                16,
                1024,
                false,
            )
            .unwrap()
            .is_none()
        );
        let (overlap_sel, overlap_per_node) = plan_multi_node_lineage_wave(
            Some(ReclusterGroup::Level(0)),
            &all_skew_overlap,
            None,
            &skew_overlap_refs,
            &key_types,
            giant,
            4,
            8,
            900 << 20,
            4800 << 20,
            16,
            1024,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(overlap_sel.len(), 180);
        assert!(overlap_per_node.iter().all(|n| n.len() == 45));
    }

    #[test]
    fn test_estimate_lineage_stream_costs_whole_fields_and_dict_expansion() {
        use databend_storages_common_table_meta::meta::ColumnMeta;
        use databend_storages_common_table_meta::meta::SingleColumnMeta;

        let make_col_blk = |cols: &[(ColumnId, u64)], block_size: u64| {
            let file_size = cols.iter().map(|(_, l)| *l).sum::<u64>().max(1);
            let col_metas = cols
                .iter()
                .map(|&(id, l)| (id, ColumnMeta::Parquet(SingleColumnMeta::new(0, l, 100))))
                .collect();
            let cs =
                ClusterStatistics::new(0, vec![Scalar::from(0i64)], vec![Scalar::from(10i64)], 0);
            let meta = Arc::new(BlockMeta::new(
                100,
                block_size,
                file_size,
                HashMap::new(),
                col_metas,
                Some(cs),
                ("b.parquet".into(), 0),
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
                    segment_idx: 0,
                    block_idx: 0,
                },
                meta,
                stats: ReclusterBlockStats::Original,
            }
        };
        let (keys, no_whole, map_whole) = (
            HashSet::from([0u32]),
            HashSet::new(),
            HashSet::from([1u32, 2u32]),
        );

        // Single-leaf giant payload capped at 8 MiB; multi-leaf MAP charged full size and rejected.
        let giant_str = make_col_blk(&[(0, 1 << 20), (1, 180 << 20)], 181 << 20);
        assert_eq!(
            estimate_lineage_stream_costs(&[0], &[&giant_str], &keys, &no_whole, false)
                .unwrap()
                .avg_over,
            LINEAGE_COL_OVERSHOOT_CAP
        );

        let giant_map = make_col_blk(&[(0, 1 << 20), (1, 90 << 20), (2, 90 << 20)], 181 << 20);
        assert!(
            estimate_lineage_stream_costs(&[0], &[&giant_map], &keys, &map_whole, false).is_none()
        );

        let hybrid = make_col_blk(
            &[(0, 1 << 20), (1, 10 << 20), (2, 10 << 20), (3, 180 << 20)],
            201 << 20,
        );
        assert_eq!(
            estimate_lineage_stream_costs(&[0], &[&hybrid], &keys, &map_whole, false)
                .unwrap()
                .avg_over,
            (20 << 20) + LINEAGE_COL_OVERSHOOT_CAP
        );

        // High dictionary/RLE expansion (2 MiB stored -> 200 MiB uncompressed): col_cap scales to
        // 100 MiB so lineage gather is rejected rather than under-budgeted at 8 MiB.
        let dict_heavy = make_col_blk(&[(0, 64 << 10), (1, 2 << 20)], 200 << 20);
        assert!(
            estimate_lineage_stream_costs(&[0], &[&dict_heavy], &keys, &no_whole, false).is_none()
        );

        // Key-dominated tiny block rejected normally, allowed when merging inverted indexes without
        // inflating overshoot above block size.
        let tiny = make_col_blk(&[(0, 12 << 10), (1, 12 << 10)], 24 << 10);
        assert!(estimate_lineage_stream_costs(&[0], &[&tiny], &keys, &no_whole, false).is_none());
        let tiny_idx = estimate_lineage_stream_costs(&[0], &[&tiny], &keys, &no_whole, true)
            .expect("index merge wave allows small blocks");
        assert_eq!(tiny_idx.avg_over, 24 << 10);

        // Lineage fallback latch persists across carry resets.
        let mut carry = ReclusterFinalCarry::default();
        assert!(!carry.is_lineage_disabled());
        carry.disable_lineage_gather();
        carry.reset();
        assert!(carry.is_lineage_disabled());

        // Large-block tables cap planned window outputs to stay within budget instead of charging
        // `(max_threads + 2)` simultaneous large blocks and disabling lineage gather.
        let (norm_win, norm_mem) = lineage_window_budget(16, 200 << 20, 7 << 30);
        assert_eq!(norm_win, 17);
        assert_eq!(norm_mem, 18 * (100 << 20));

        let (large_win, large_mem) = lineage_window_budget(16, 2 << 30, 7 << 30);
        assert!((2..17).contains(&large_win));
        assert!(large_mem < (7 << 30) / 2);

        let (prod_win, prod_mem) = lineage_window_budget(32, 2 << 30, 13 << 30);
        assert!((2..33).contains(&prod_win));
        assert!(prod_mem < (13 << 30) / 2);

        // Live inverted-index OutputWriter memory bounds wave size so 512 large streamed outputs
        // (16 MiB/output = 8 GiB) cannot exceed a 7 GiB lineage budget.
        let streamed_idx_costs = LineageStreamCosts {
            avg_blk: 200 << 20,
            avg_over: 1 << 20,
            avg_key: 1 << 20,
            avg_idx_writer: 16 << 20,
            avg_idx_resident: 0,
            index_lineage_per_row: INDEX_MERGE_LINEAGE_BYTES_PER_ROW,
        };
        let blk_512: Vec<ReclusterBlock> = (0..512)
            .map(|i| {
                let mut b = make_col_blk(&[(0, 1 << 20), (1, 10 << 20)], 200 << 20);
                b.index.segment_idx = i;
                b
            })
            .collect();
        let refs_512: Vec<&ReclusterBlock> = blk_512.iter().collect();
        let all_512: Vec<usize> = (0..512).collect();
        let capped = select_lineage_wave_indices(
            &all_512,
            &refs_512,
            streamed_idx_costs,
            8,
            1800 << 20,
            7 << 30,
            1024,
        );
        assert!((2..512).contains(&capped.len()));
        assert!(
            lineage_peak_mem(&capped, &refs_512, streamed_idx_costs, 8, 1800 << 20) <= (7 << 30)
        );

        // Resident source dictionaries (128 sources × 64 MiB = 8 GiB) bound wave admission
        // below a 7 GiB budget even when data & writer estimates are small.
        let resident_dict_costs = LineageStreamCosts {
            avg_blk: 64 << 20,
            avg_over: 1 << 20,
            avg_key: 1 << 20,
            avg_idx_writer: 1 << 20,
            avg_idx_resident: 64 << 20,
            index_lineage_per_row: INDEX_MERGE_LINEAGE_BYTES_PER_ROW,
        };
        let all_128: Vec<usize> = (0..128).collect();
        let capped_dicts = select_lineage_wave_indices(
            &all_128,
            &refs_512,
            resident_dict_costs,
            4,
            512 << 20,
            7 << 30,
            1024,
        );
        assert!((2..128).contains(&capped_dicts.len()));
        assert!(
            lineage_peak_mem(&capped_dicts, &refs_512, resident_dict_costs, 4, 512 << 20)
                <= (7 << 30)
        );

        // High-row-count waves charge `8 + 20 = 28 B/row` for shared index lineage + RowMapping,
        // bounding a 500M-row wave (14 GiB lineage) below a 7 GiB budget.
        let dense_blocks: Vec<ReclusterBlock> = (0..100)
            .map(|i| {
                let mut b = make_col_blk(&[(0, 1 << 20), (1, 1 << 20)], 20 << 20);
                Arc::make_mut(&mut b.meta).row_count = 5_000_000;
                b.index.segment_idx = i;
                b
            })
            .collect();
        let dense_refs: Vec<&ReclusterBlock> = dense_blocks.iter().collect();
        let all_100: Vec<usize> = (0..100).collect();
        let dense_costs = LineageStreamCosts {
            avg_blk: 20 << 20,
            avg_over: 1 << 20,
            avg_key: 1 << 20,
            avg_idx_writer: 64 << 10,
            avg_idx_resident: 64 << 10,
            index_lineage_per_row: INDEX_MERGE_LINEAGE_BYTES_PER_ROW,
        };
        let capped_rows = select_lineage_wave_indices(
            &all_100,
            &dense_refs,
            dense_costs,
            4,
            512 << 20,
            7 << 30,
            1024,
        );
        assert!((2..100).contains(&capped_rows.len()));
        assert!(
            lineage_peak_mem(&capped_rows, &dense_refs, dense_costs, 4, 512 << 20) <= (7 << 30)
        );
    }

    /// Rows, uncompressed and Parquet bytes of a block of the hidden table of a SECONDARY
    /// index on 2B rows: `(index_key, block_id)` compresses about 25 times.
    const INDEX_BLOCK_ROWS: u64 = 260_000;
    const INDEX_BLOCK_BYTES: u64 = 15 << 20;
    const INDEX_BLOCK_FILE: u64 = 600 << 10;

    fn index_blk(
        seg: usize,
        idx: usize,
        mn: i64,
        mx: i64,
        rows: u64,
        level: i32,
    ) -> ReclusterBlock {
        let mut blk = make_blk(seg, idx, mn, mx, 0, level, false);
        let meta = Arc::make_mut(&mut blk.meta);
        meta.row_count = rows;
        meta.block_size = rows * INDEX_BLOCK_BYTES / INDEX_BLOCK_ROWS;
        meta.file_size = rows * INDEX_BLOCK_FILE / INDEX_BLOCK_ROWS;
        blk
    }

    /// `runs` sorted runs of `per_run` blocks, each over the whole key range, in 6 segments,
    /// as `REFRESH INDEX` writes them.
    fn sorted_runs(runs: usize, per_run: usize) -> Vec<ReclusterBlock> {
        let width = 1_000_000i64;
        let total = runs * per_run;
        (0..total)
            .map(|i| {
                let (run, pos) = (i / per_run, (i % per_run) as i64);
                let start = pos * width + (run as i64 * width) / runs as i64;
                index_blk(
                    i * 6 / total,
                    i,
                    start,
                    start + width - 1,
                    INDEX_BLOCK_ROWS,
                    0,
                )
            })
            .collect()
    }

    /// The blocks a wave writes from `selected`: cut where the rows of the inputs, each spread
    /// evenly over its key range, add up to a full block.
    fn wave_output(selected: &[&ReclusterBlock], level: i32, seg: usize) -> Vec<ReclusterBlock> {
        let bound = |b: &ReclusterBlock, max: bool| {
            let s = b.stats();
            let v = if max { s.max() } else { s.min() };
            v[0].as_ref().into_number().unwrap().into_int64().unwrap()
        };
        let mut events = Vec::new();
        for b in selected {
            let (mn, mx) = (bound(b, false), bound(b, true));
            let density = b.meta.row_count as f64 / (mx - mn + 1) as f64;
            events.push((mn, density));
            events.push((mx + 1, -density));
        }
        events.sort_by_key(|e| e.0);
        let (mut out, mut density, mut acc, mut start) = (Vec::new(), 0.0f64, 0.0f64, events[0].0);
        let emit = |out: &mut Vec<ReclusterBlock>, mn: i64, mx: i64, rows: f64| {
            let n = out.len();
            out.push(index_blk(seg, n, mn, mx, rows.round() as u64, level));
        };
        for pair in events.windows(2) {
            density += pair[0].1;
            let (mut at, end) = (pair[0].0, pair[1].0);
            while density > 0.0 && at < end {
                let need = INDEX_BLOCK_ROWS as f64 - acc;
                let cut = at + (need / density).ceil() as i64;
                if cut > end {
                    acc += (end - at) as f64 * density;
                    break;
                }
                emit(&mut out, start, cut - 1, INDEX_BLOCK_ROWS as f64);
                (at, start, acc) = (cut, cut, 0.0);
            }
        }
        if acc >= 1.0 {
            emit(&mut out, start, events.last().unwrap().0 - 1, acc);
        }
        out
    }

    struct PlannedWave {
        blocks: usize,
        tight: usize,
        bytes: usize,
        est_comp: usize,
        buckets_per_node: usize,
    }

    /// One wave of the sort path of `plan_distributed_range_recluster` over one window: the
    /// path of the hidden table of a SECONDARY index, which never gathers by lineage.
    fn plan_index_wave(
        blocks: &mut Vec<ReclusterBlock>,
        props: &ReclusterProperties,
        nodes: usize,
        max_threads: usize,
        budgets: RangeWaveBudgets,
        wave: usize,
    ) -> Option<PlannedWave> {
        let key_types = vec![DataType::Number(NumberDataType::Int64)];
        let refs: Vec<&ReclusterBlock> = blocks.iter().collect();
        let mut groups = BTreeMap::new();
        for (i, b) in refs.iter().enumerate() {
            groups
                .entry((
                    ReclusterGroup::assign(b.stats().level, props.mode),
                    ScalarSlice(&[][..]),
                ))
                .or_insert_with(Vec::new)
                .push(i);
        }
        let min_blocks = (nodes * 4).max(8);
        let (group, _, idxs, peak) = pick_best_wave_group(
            props,
            groups,
            &refs,
            nodes,
            budgets,
            |_| min_blocks,
            |_| false,
        )?;
        let comp = restrict_to_hotspot_component(&idxs, peak.as_ref(), &refs, &key_types).unwrap();
        let est = estimate_candidates_phase_a_comp(&comp, &refs, nodes);
        let sel =
            select_wave_block_indices(&comp, &est, &refs, budgets, MAX_SEGMENT_LOCATIONS_PER_CLAIM);
        if sel.len() < min_blocks
            || peak
                .as_ref()
                .is_some_and(|pc| sel.iter().filter(|i| pc.contains(i)).count() < 2)
        {
            return None;
        }
        let bytes: usize = sel.iter().map(|&i| refs[i].meta.block_size as usize).sum();
        let rows: usize = sel.iter().map(|&i| refs[i].meta.row_count as usize).sum();
        let target_bucket_bytes = (budgets.in_mem_single / nodes / max_threads)
            .saturating_mul(2)
            .clamp(TARGET_BUCKET_UNCOMP_BYTES, MAX_TARGET_BUCKET_UNCOMP_BYTES);
        let bpn = choose_buckets_per_node(
            nodes,
            max_threads,
            bytes,
            rows.div_ceil(INDEX_BLOCK_ROWS as usize),
            target_bucket_bytes,
        );
        let conv = VariableRowConverter::new(build_key_desc(&key_types).unwrap()).unwrap();
        let sample_keys: Vec<i64> = sel
            .iter()
            .flat_map(|&i| {
                let s = refs[i].stats();
                let v = |x: &[Scalar]| x[0].as_ref().into_number().unwrap().into_int64().unwrap();
                let (mn, mx) = (v(s.min()), v(s.max()));
                (0..8).map(move |k| mn + (mx - mn) * k / 8)
            })
            .collect();
        let enc = conv
            .convert(&DataBlock::new_from_columns(vec![Int64Type::from_data(
                sample_keys,
            )]))
            .unwrap();
        let mut samples: Vec<Vec<u8>> = (0..enc.len()).map(|i| enc.row(i).to_vec()).collect();
        let splits = compute_split_keys(&mut samples, nodes * bpn);
        let (_, tight) =
            classify_wave_blocks(&sel, &refs, &key_types, &splits, nodes, bpn, true).unwrap();
        let level = match group {
            Some(g) => g.base_level(&sel, &refs),
            None => cross_level_base_level(&sel, &refs),
        };
        let planned = PlannedWave {
            blocks: sel.len(),
            tight: tight.iter().map(Vec::len).sum(),
            bytes,
            est_comp: sel
                .iter()
                .map(|i| est[comp.iter().position(|c| c == i).unwrap()])
                .sum(),
            buckets_per_node: bpn,
        };
        let output = wave_output(
            &sel.iter().map(|&i| refs[i]).collect::<Vec<_>>(),
            level + 1,
            100 + wave,
        );
        let sel: HashSet<usize> = sel.into_iter().collect();
        let mut kept: Vec<_> = std::mem::take(blocks)
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !sel.contains(i))
            .map(|(_, b)| b)
            .collect();
        kept.extend(output);
        *blocks = kept;
        Some(planned)
    }

    /// Runs `RECLUSTER FINAL` waves over `blocks` until none is planned: the waves and the
    /// final overlap depth.
    fn recluster_final(
        mut blocks: Vec<ReclusterBlock>,
        nodes: usize,
        max_threads: usize,
        budgets: RangeWaveBudgets,
    ) -> (Vec<PlannedWave>, usize, usize) {
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("index_key", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("block_id", TableDataType::Binary),
        ]));
        let key = Expr::ColumnRef(ColumnRef {
            span: None,
            data_type: DataType::Number(NumberDataType::Int64),
            id: 0,
            display_name: "index_key".to_string(),
        });
        let (props, _) = ReclusterProperties::for_test(
            &schema,
            vec![key],
            ReclusterMode::Aggressive,
            2.0,
            BlockThresholds::default(),
            ClusterKeyInfo::new((0, "(index_key)".to_string()), ClusterType::Linear),
            0,
            1 << 30,
            None,
        );
        let mut waves = Vec::new();
        while let Some(wave) = plan_index_wave(
            &mut blocks,
            &props,
            nodes,
            max_threads,
            budgets,
            waves.len(),
        ) {
            waves.push(wave);
            assert!(waves.len() <= 64, "RECLUSTER FINAL does not converge");
        }
        let refs: Vec<&ReclusterBlock> = blocks.iter().collect();
        let all: Vec<usize> = (0..refs.len()).collect();
        (waves, max_overlap_depth(&all, &refs), blocks.len())
    }

    /// The sorted runs `REFRESH INDEX` writes into the hidden table of a SECONDARY index on 2B
    /// rows (6,610-6,930 blocks of ~15 MiB, ~100 GiB) fit one range wave on 2 nodes: almost
    /// every block is read by the node that owns its key range, and the table ends at depth 1.
    /// With a budget too small for one wave, the waves sweep the key range and still converge.
    #[test]
    fn test_sorted_index_runs_converge_in_range_waves() {
        let (nodes, max_threads) = (2, 16);
        // 24 GiB of memory, 3 GiB in use, the default sort spill ratio and query memory limit.
        let budgets = range_wave_budgets(
            nodes,
            max_threads,
            1 << 30,
            24 << 30,
            3 << 30,
            60,
            12 << 30,
            true,
            true,
        );
        for (runs, per_run) in [(10, 661), (15, 462)] {
            let input = sorted_runs(runs, per_run);
            let refs: Vec<&ReclusterBlock> = input.iter().collect();
            let all: Vec<usize> = (0..refs.len()).collect();
            assert_eq!(max_overlap_depth(&all, &refs), runs);
            let (waves, depth, count) = recluster_final(input, nodes, max_threads, budgets);
            assert_eq!(waves.len(), 1, "{runs} runs");
            let wave = &waves[0];
            assert_eq!(wave.blocks, runs * per_run);
            assert!(wave.bytes > 90 << 30 && wave.est_comp < 2 << 30);
            // Buckets of under 1 GiB, read without a shuffle.
            assert!((32..=128).contains(&wave.buckets_per_node));
            assert!(wave.tight * 100 >= wave.blocks * 99, "{runs} runs");
            assert_eq!(depth, 1, "{runs} runs");
            assert!(count <= runs * per_run + 1);
        }

        // 4 GiB of memory per node: the waves sweep the key range from its start.
        let small = range_wave_budgets(nodes, 8, 256 << 20, 4 << 30, 0, 60, 2 << 30, true, true);
        let (waves, depth, _) = recluster_final(sorted_runs(15, 462), nodes, 8, small);
        assert!(
            waves.len() > 1 && waves.len() <= 12,
            "{} waves",
            waves.len()
        );
        assert!(depth <= 2, "depth {depth} after {} waves", waves.len());
    }
}
