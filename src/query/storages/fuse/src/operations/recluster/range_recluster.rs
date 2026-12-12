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
use databend_storages_common_io::ReadSettings;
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
use crate::operations::recluster::LinearReclusterStrategy;
use crate::operations::recluster::ReclusterBlock;
use crate::operations::recluster::ReclusterBlockStats;
use crate::operations::recluster::ReclusterFinalCarry;
use crate::operations::recluster::ReclusterGroup;
use crate::operations::recluster::ReclusterMode;
use crate::operations::recluster::ReclusterMutator;
use crate::operations::recluster::ReclusterProperties;
use crate::operations::recluster::SelectedReclusterSegment;
use crate::statistics::reducers::merge_statistics_mut;

const RANGE_SEGMENT_SCAN_LIMIT: usize = 1024;
const RANGE_WINDOW_MAX_BLOCKS: usize = 8_192;
const SAMPLE_MAX_BLOCKS: usize = 192;
const SAMPLE_TARGET_ROWS: usize = 65_536;
const MIN_BLOCKS_PER_RANGE_BUCKET: usize = 2;
const TARGET_BUCKET_UNCOMP_BYTES: usize = 640 * 1024 * 1024;
const MAX_TARGET_BUCKET_UNCOMP_BYTES: usize = 3 * 1024 * 1024 * 1024;
const MAX_BUCKETS_PER_NODE: usize = 256;
const MAX_TIGHT_BUCKET_SPAN: usize = 4;

/// Single-node localized input blocks streamed directly from S3 in Phase B.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct NodeTightBlocks {
    pub parts: Partitions,
    /// Per-part `(lo_bucket, hi_bucket, block_size)` in node-local coordinates, sorted by `(lo, hi)`.
    pub spans: Vec<(u16, u16, u64)>,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RangeWaveBudgets {
    pub(crate) in_mem_wave: usize,
    pub(crate) in_mem_single: usize,
    pub(crate) max_uncomp: usize,
    pub(crate) wave_comp_bytes: usize,
    pub(crate) single_wave_comp_bytes: usize,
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
        // stored Parquet bytes by source codec because Zstd/Gzip compress ~2x
        // tighter than fast wire frames.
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

fn cmp_scalars(a: &[Scalar], b: &[Scalar]) -> std::cmp::Ordering {
    a.iter()
        .map(Scalar::as_ref)
        .cmp(b.iter().map(Scalar::as_ref))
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
    let slots = nodes.saturating_mul(4);
    if nodes < 2 || candidates.len() < slots * 2 {
        return est;
    }
    let is_valid = |b: &ReclusterBlock| {
        let s = b.stats();
        matches!(b.stats, ReclusterBlockStats::Original)
            && !s.min().is_empty()
            && s.min().len() == s.max().len()
    };
    let mut mins: Vec<&[Scalar]> = candidates
        .iter()
        .filter(|&&i| is_valid(blocks[i]))
        .map(|&i| blocks[i].stats().min().as_slice())
        .collect();
    if mins.len() < slots * 2 {
        return est;
    }
    mins.sort_unstable_by(|a, b| cmp_scalars(a, b));
    let splits: Vec<&[Scalar]> = (1..slots).map(|i| mins[(mins.len() * i) / slots]).collect();
    for (pos, &i) in candidates.iter().enumerate() {
        if is_valid(blocks[i]) {
            let s = blocks[i].stats();
            let lo = splits.partition_point(|b| cmp_scalars(b, s.min()).is_lt());
            let hi = splits.partition_point(|b| cmp_scalars(b, s.max()).is_le());
            if lo / 4 == hi / 4 && hi.saturating_sub(lo) <= 1 {
                est[pos] = (est[pos] / 8).max(1);
            }
        }
    }
    est
}

pub(crate) fn choose_buckets_per_node(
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
pub(crate) fn range_wave_budgets(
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
    // Respect pressure-reduced `memory_threshold` when global headroom is tight;
    // never expand past the remaining-headroom limit.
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
    // One Phase-B receive channel decodes ~1/max_threads of a node's Phase-A bytes
    // before releasing its buckets; cap expanded waves so even low `max_threads`
    // keeps an active channel within node memory.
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

type ClassifiedWave = (
    Vec<Arc<BlockMeta>>,
    Vec<Vec<(Arc<BlockMeta>, u16, u16)>>,
    usize,
);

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
    if allow_tight && !split_keys.is_empty() && !key_types.is_empty() && nodes >= 2 {
        let mut enc_pos = Vec::with_capacity(selected.len());
        let mut builders: Vec<_> = key_types
            .iter()
            .map(|ty| ColumnBuilder::with_capacity(ty, selected.len() * 2))
            .collect();
        for (pos, &idx) in selected.iter().enumerate() {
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
            let max_b = total_buckets - 1;
            for (i, &pos) in enc_pos.iter().enumerate() {
                let (mn, mx) = (enc.row(i * 2), enc.row(i * 2 + 1));
                if mn <= mx {
                    let lo = split_keys.partition_point(|b| b.as_slice() < mn).min(max_b);
                    let hi = split_keys
                        .partition_point(|b| b.as_slice() <= mx)
                        .min(max_b);
                    if lo <= hi {
                        bounds[pos] = Some((lo, hi));
                    }
                }
            }
        }
    }

    let (mut phase_a, mut tight_by_node, mut phase_a_comp) = (
        Vec::with_capacity(selected.len()),
        vec![Vec::new(); nodes],
        0usize,
    );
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
        phase_a_comp = phase_a_comp.saturating_add(estimate_block_comp(blk));
        phase_a.push(blk.meta.clone());
    }
    for t in &mut tight_by_node {
        t.sort_unstable_by_key(|(_, lo, hi)| (*lo, *hi));
    }
    Ok((phase_a, tight_by_node, phase_a_comp))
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
    prefer_whole_segments: bool,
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
    if prefer_whole_segments {
        let mut order = Vec::new();
        let mut by_seg: HashMap<usize, (Vec<usize>, usize, usize)> = HashMap::new();
        for (&i, &c) in candidates.iter().zip(est_comp) {
            let e = by_seg
                .entry(blocks[i].index.segment_idx)
                .or_insert_with(|| {
                    order.push(blocks[i].index.segment_idx);
                    (Vec::new(), 0, 0)
                });
            e.0.push(i);
            e.1 = e.1.saturating_add(blocks[i].meta.block_size as usize);
            e.2 = e.2.saturating_add(c);
        }
        let (mut sel, mut u, mut c, mut n) = (Vec::new(), 0usize, 0usize, 0usize);
        let mut skipped = Vec::new();
        for s in order {
            let (blks, su, sc) = &by_seg[&s];
            if n < max_segments && budgets.fits(u.saturating_add(*su), c.saturating_add(*sc), false)
            {
                sel.extend_from_slice(blks);
                (u, c, n) = (u.saturating_add(*su), c.saturating_add(*sc), n + 1);
            } else {
                skipped.push(s);
            }
        }
        let underfilled = u < budgets.in_mem_wave.saturating_mul(75) / 100
            && (budgets.wave_comp_bytes == 0
                || c < budgets.wave_comp_bytes.saturating_mul(75) / 100);
        if underfilled && !skipped.is_empty() && n < max_segments {
            let est_map: HashMap<usize, usize> = candidates
                .iter()
                .zip(est_comp)
                .map(|(&i, &comp)| (i, comp))
                .collect();
            for s in skipped {
                if n >= max_segments {
                    break;
                }
                let mut added = false;
                for &i in &by_seg[&s].0 {
                    let (nu, nc) = (
                        u.saturating_add(blocks[i].meta.block_size as usize),
                        c.saturating_add(est_map[&i]),
                    );
                    if !sel.is_empty() && !budgets.fits(nu, nc, false) {
                        break;
                    }
                    sel.push(i);
                    (u, c) = (nu, nc);
                    added = true;
                }
                if added {
                    n += 1;
                }
            }
        }
        if sel.len() >= 2 {
            return sel;
        }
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

type WaveGroupChoice = (
    Option<ReclusterGroup>,
    bool,
    Vec<usize>,
    Option<HashSet<usize>>,
);

fn pick_best_wave_group(
    props: &ReclusterProperties,
    groups: BTreeMap<(ReclusterGroup, Vec<Scalar>), Vec<usize>>,
    blocks: &[&ReclusterBlock],
    nodes: usize,
    budgets: RangeWaveBudgets,
    min_blocks: usize,
) -> Option<WaveGroupChoice> {
    let mut best: Option<((bool, bool, usize), WaveGroupChoice)> = None;
    let is_unord = |idxs: &[usize]| {
        idxs.iter()
            .any(|&i| matches!(blocks[i].stats, ReclusterBlockStats::Normalized(_)))
    };
    if props.mode == ReclusterMode::Aggressive {
        let mut by_part: BTreeMap<_, (usize, Vec<usize>)> = BTreeMap::new();
        for ((_, part), idxs) in &groups {
            let e = by_part
                .entry(part.clone())
                .or_insert_with(|| (0, Vec::new()));
            e.0 += 1;
            e.1.extend_from_slice(idxs);
        }
        for (_, (cnt, idxs)) in by_part {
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
            if budgets.fits(tot_u, tot_c, true)
                && segs <= MAX_SEGMENT_LOCATIONS_PER_CLAIM
                && best.as_ref().is_none_or(|(bp, _)| prio > *bp)
            {
                best = Some((prio, (None, false, cands, Some(pc))));
            }
        }
    }
    for ((group, _), idxs) in groups {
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

impl FuseTable {
    /// Plan one distributed range-partitioned wave for linear `RECLUSTER FINAL`.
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
        let nodes = ctx.get_cluster().nodes.len();
        if nodes < 2
            || self.cluster_key_id().is_none()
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
        let mutator = Arc::new(ReclusterMutator::try_create(
            self,
            ctx.clone(),
            snapshot.as_ref(),
            mode,
        )?);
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
            || !mutator
                .properties
                .scalar_cluster_key_types
                .iter()
                .all(VariableRowConverter::support_data_type)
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
        let windows = if scan_locs.is_empty() {
            Vec::new()
        } else {
            let (pctx, pruner, conc) = Self::create_recluster_segment_pruner(
                &ctx,
                self.file_owner(),
                self.schema_with_stream(),
                self.get_operator(),
                &push_downs,
            )?;
            let probe = Self::segment_pruning(pctx, pruner, conc, scan_locs).await?;
            if probe.is_empty() {
                Vec::new()
            } else {
                split_windows_by_block_limit(
                    mutator
                        .select_segments(&probe, seg_limit.min(MAX_SEGMENT_LOCATIONS_PER_CLAIM))?,
                    RANGE_WINDOW_MAX_BLOCKS,
                )
            }
        };
        if windows.is_empty() {
            if claimed_segments.is_empty() {
                carry.range_exhausted_cursor = Some(scan_start);
            }
            return Ok(None);
        }

        let flight_compressed = settings.get_query_flight_compression()?.is_some();
        let used_mem = GLOBAL_MEM_STAT
            .get_memory_usage()
            .max(ctx.get_max_node_memory_usage());
        let budgets = range_wave_budgets(
            nodes,
            max_threads,
            mutator.properties.memory_threshold,
            settings.get_max_memory_usage()? as usize,
            used_mem,
            settings.get_sort_spilling_memory_ratio()?,
            settings.get_max_query_memory_usage()? as usize,
            ctx.get_enable_sort_spill(),
            flight_compressed,
        );
        let coord_sample_budget =
            (budgets.in_mem_wave / nodes.max(1) / 4).clamp(64 << 20, 512 << 20);
        let min_blocks = (nodes * 4).max(8);
        let (decode_rt, decode_sem) = (
            carry.decode_runtime(max_threads)?,
            Arc::new(Semaphore::new(max_threads * 2)),
        );
        let key_types: Vec<_> = prepared.iter().map(|k| k.data_type.clone()).collect();
        let allow_tight = !self.change_tracking_enabled();

        for win_segs in windows {
            let win_seg_idxs: Vec<_> = win_segs.iter().map(|s| s.loc.segment_idx).collect();
            let win_infos: Vec<_> = win_segs.iter().map(|s| s.info.clone()).collect();
            let gather_in = win_segs
                .into_iter()
                .enumerate()
                .map(|(p, s)| (p, s.loc.location, s.info))
                .collect();
            let mut blocks_by_seg = mutator
                .gather_blocks(gather_in, decode_rt.clone(), decode_sem.clone())
                .await?;
            let blocks: Vec<&ReclusterBlock> =
                blocks_by_seg.iter().flat_map(|s| s.iter()).collect();
            let Some((group_opt, unord, group_idxs, peak_set)) = pick_best_wave_group(
                &mutator.properties,
                mutator.bin_blocks_into_groups(&blocks),
                &blocks,
                nodes,
                budgets,
                min_blocks,
            ) else {
                continue;
            };

            let est_comp = estimate_candidates_phase_a_comp(&group_idxs, &blocks, nodes);
            let mut sel = select_wave_block_indices(
                &group_idxs,
                &est_comp,
                &blocks,
                budgets,
                MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                unord,
            );
            let mut plan_data = None;
            for attempt in 0..2 {
                if sel.len() < min_blocks {
                    break;
                }
                let metas: Vec<_> = sel.iter().map(|&i| blocks[i].meta.clone()).collect();
                let (tot_r, tot_b, tot_c) = metas.iter().fold((0, 0, 0), |(r, b, c), m| {
                    (
                        r + m.row_count as usize,
                        b + m.block_size as usize,
                        c + m.file_size as usize,
                    )
                });
                if tot_r == 0 {
                    break;
                }
                let (rpb, _) = mutator
                    .properties
                    .block_thresholds
                    .calc_rows_for_recluster(tot_r, tot_b, tot_c);
                let target_bucket_bytes =
                    (budgets.in_mem_single / nodes.max(1) / max_threads.max(1))
                        .saturating_mul(2)
                        .clamp(TARGET_BUCKET_UNCOMP_BYTES, MAX_TARGET_BUCKET_UNCOMP_BYTES);
                let bpn = choose_buckets_per_node(
                    nodes,
                    max_threads,
                    tot_b,
                    tot_r.div_ceil(rpb.max(1)),
                    target_bucket_bytes,
                );
                let num_b = nodes.saturating_mul(bpn);
                ctx.set_status_info(&format!(
                    "[FUSE-RECLUSTER] stage=sample | segs={}..{}/{} wave={}blks({:.1}GiB) buckets={}",
                    scan_start,
                    scan_end,
                    snapshot.segments.len(),
                    metas.len(),
                    tot_b as f64 / (1u64 << 30) as f64,
                    num_b,
                ));
                let splits = match self
                    .sample_cluster_key_splits(
                        ctx.clone(),
                        &mutator,
                        &metas,
                        num_b,
                        coord_sample_budget,
                    )
                    .await
                {
                    Ok(s) => s,
                    Err(e) if e.code() == ErrorCode::MEMORY_EXCEEDS_LIMIT => return Ok(None),
                    Err(e) => return Err(e),
                };
                let (phase_a, tight_by_node, phase_a_comp) = classify_wave_blocks(
                    &sel,
                    &blocks,
                    &key_types,
                    &splits,
                    nodes,
                    bpn,
                    allow_tight,
                )?;
                if attempt == 0
                    && budgets.single_wave_comp_bytes > 0
                    && phase_a_comp > budgets.single_wave_comp_bytes.saturating_mul(12) / 10
                    && sel.len() > min_blocks
                {
                    let full_c: Vec<_> = group_idxs
                        .iter()
                        .map(|&i| estimate_block_comp(blocks[i]))
                        .collect();
                    sel = select_wave_block_indices(
                        &group_idxs,
                        &full_c,
                        &blocks,
                        budgets,
                        MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                        unord,
                    );
                    continue;
                }
                plan_data = Some((
                    tot_r,
                    tot_b,
                    tot_c,
                    bpn,
                    num_b,
                    splits,
                    phase_a,
                    tight_by_node,
                ));
                break;
            }
            let Some((
                total_rows,
                total_bytes,
                total_compressed,
                buckets_per_node,
                num_buckets,
                split_keys,
                phase_a,
                tight_by_node,
            )) = plan_data
            else {
                continue;
            };
            if peak_set
                .as_ref()
                .is_some_and(|pc| sel.iter().filter(|i| pc.contains(i)).count() < 2)
            {
                continue;
            }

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
            let tight_blocks_by_node: Vec<_> = tight_by_node
                .into_iter()
                .map(|nt| {
                    let spans = nt
                        .iter()
                        .map(|(m, lo, hi)| (*lo, *hi, m.block_size))
                        .collect();
                    let t_metas: Vec<_> = nt.into_iter().map(|(m, _, _)| (None, m)).collect();
                    let (_, t_parts) =
                        FuseTable::to_partitions(Some(&schema), &t_metas, &col_nodes, None, None);
                    NodeTightBlocks {
                        parts: t_parts,
                        spans,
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
            for (wpos, bidxs) in by_win {
                let info = &win_infos[wpos];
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
                removed_idxs.push(win_seg_idxs[wpos]);
                let sel_set: HashSet<usize> = bidxs.into_iter().collect();
                let unsel: Vec<_> = (0..seg_info.blocks.len())
                    .filter(|b| !sel_set.contains(b))
                    .collect();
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
            let remained_blocks = mutator.gather_retained_blocks(retained).await?;
            carry.pending.clear();
            (carry.scan_cursor, carry.range_exhausted_cursor) = (scan_start, None);
            info!(
                event = "recluster.range_planned", table_id = self.get_id(), nodes, buckets = num_buckets,
                phase_a = parts.len(), tight = tight_blocks_by_node.iter().map(|t| t.parts.len()).sum::<usize>(),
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
                virtual_column_layout: vc_planner.build(),
                remained_blocks,
                virtual_schemas: vc_schemas,
                removed_segment_indexes: removed_idxs,
                removed_segment_summary: removed_summary,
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
        let total_cols = self.schema().fields().len().max(1);
        let avg_blk_bytes = total_sample_bytes / sample_blks.len().max(1);
        let est_key_blk_bytes =
            (avg_blk_bytes.saturating_mul(used_cols.len().max(1)) / total_cols).max(4 << 20);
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
    // Golden-ratio jitter within each byte stratum avoids aliasing with periodic
    // `(month, site)` block layouts while keeping selection byte-proportional.
    let mut picked = Vec::with_capacity(max_blocks);
    let mut seen = HashSet::with_capacity(max_blocks);
    for i in 0..max_blocks {
        let jitter_num = ((i as u128).wrapping_mul(618_033_989)) % 1_000_000_000;
        let target = (total.saturating_mul(i as u128)
            + total.saturating_mul(jitter_num) / 1_000_000_000)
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

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_storages_common_table_meta::meta::ClusterStatistics;
    use databend_storages_common_table_meta::meta::CompactSegmentInfo;
    use databend_storages_common_table_meta::meta::MetaCompression;
    use databend_storages_common_table_meta::meta::MetaEncoding;
    use databend_storages_common_table_meta::meta::RawBlockMeta;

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

    fn make_seg(segment_idx: usize, block_count: u64) -> SelectedReclusterSegment {
        SelectedReclusterSegment {
            loc: SegmentLocation {
                segment_idx,
                location: (format!("s{segment_idx}"), 4),
                snapshot_loc: None,
            },
            info: Arc::new(CompactSegmentInfo {
                format_version: 4,
                summary: Statistics {
                    block_count,
                    ..Default::default()
                },
                raw_block_metas: RawBlockMeta {
                    bytes: Vec::new(),
                    encoding: MetaEncoding::Bincode,
                    compression: MetaCompression::None,
                },
            }),
        }
    }

    #[test]
    fn test_split_keys_and_routing_disjoint_and_hot_duplicates() {
        let mut s: Vec<Vec<u8>> = (0u8..100).map(|v| vec![v]).collect();
        let splits = compute_split_keys(&mut s, 4);
        assert_eq!(splits, vec![vec![25], vec![50], vec![75]]);
        assert_eq!(
            (
                route_key_to_bucket(&splits, &[0], 0),
                route_key_to_bucket(&splits, &[25], 0),
                route_key_to_bucket(&splits, &[75], 0),
                route_key_to_bucket(&[], &[99], 5)
            ),
            (0, 1, 3, 0)
        );
        let dup = vec![vec![5], vec![5], vec![5], vec![9]];
        assert_eq!(
            (0..12)
                .map(|salt| route_key_to_bucket(&dup, &[5], salt))
                .collect::<HashSet<_>>(),
            HashSet::from([1, 2, 3])
        );
        let all_eq = vec![vec![7]; 5];
        assert_eq!(
            (0..18)
                .map(|salt| route_key_to_bucket(&all_eq, &[7], salt))
                .collect::<HashSet<_>>(),
            HashSet::from([0, 1, 2, 3, 4, 5])
        );
        // 2-bucket all-identical single boundary must spread across both buckets {0, 1}.
        let two_bucket_eq = vec![vec![7]];
        assert_eq!(
            (0..6)
                .map(|salt| route_key_to_bucket(&two_bucket_eq, &[7], salt))
                .collect::<HashSet<_>>(),
            HashSet::from([0, 1])
        );
        assert_eq!(route_key_to_bucket(&two_bucket_eq, &[3], 0), 0);
        assert_eq!(route_key_to_bucket(&two_bucket_eq, &[9], 0), 1);
    }

    #[test]
    fn test_range_wave_budgets_and_buckets() {
        let b = range_wave_budgets(4, 8, 1 << 30, 12 << 30, 0, 60, 6 << 30, true, true);
        assert_eq!(b.wave_comp_bytes, 4 * ((6usize << 30) * 36 / 100));
        assert!(b.fits(20 << 30, 4 << 30, false) && !b.fits(20 << 30, 12 << 30, false));
        // Overly compressible wave exceeding per-node max_uncomp / chan_cap is rejected.
        assert!(!b.fits(250 << 30, 1 << 30, false));
        // Low max_threads bounds max_uncomp to keep a single receive channel within node memory.
        let low_t = range_wave_budgets(2, 1, 1 << 30, 12 << 30, 0, 60, 6 << 30, true, true);
        assert!(!low_t.fits(40 << 30, 1 << 30, false));
        // Under memory pressure (10 GiB of 12 GiB occupied), reject waves exceeding headroom.
        let pressured =
            range_wave_budgets(2, 8, 600 << 20, 12 << 30, 10 << 30, 60, 6 << 30, true, true);
        assert!(!pressured.fits(5 << 30, 5 << 30, false));
        assert!(pressured.wave_comp_bytes <= 2 * ((2usize << 30) * 60 / 100 * 36 / 100));
        // Disabled Flight compression disables compressed-budget expansion.
        assert_eq!(
            range_wave_budgets(4, 8, 1 << 30, 12 << 30, 0, 60, 6 << 30, true, false)
                .wave_comp_bytes,
            0
        );
        assert_eq!(
            range_wave_budgets(4, 8, 1 << 30, 12 << 30, 0, 60, 6 << 30, false, true)
                .wave_comp_bytes,
            0
        );
        assert_eq!(
            (
                choose_buckets_per_node(4, 7, 160 << 30, 800, TARGET_BUCKET_UNCOMP_BYTES),
                choose_buckets_per_node(4, 7, 1 << 30, 8, TARGET_BUCKET_UNCOMP_BYTES),
                choose_buckets_per_node(4, 16, 200 << 30, 800, 3 << 30),
            ),
            (64, 1, 17)
        );
    }

    #[test]
    fn test_split_windows_and_300k_segment_scale() {
        let big: Vec<_> = (0..200_000).map(|i| make_seg(i, 5)).collect();
        let split = split_windows_by_block_limit(vec![big], RANGE_WINDOW_MAX_BLOCKS);
        assert_eq!(split.iter().map(Vec::len).sum::<usize>(), 200_000);
        assert!(split.iter().all(|w| {
            w.iter()
                .map(|s| s.info.summary.block_count as usize)
                .sum::<usize>()
                <= RANGE_WINDOW_MAX_BLOCKS
        }));

        let mut s: Vec<Vec<u8>> = (0u32..300_000).map(|i| i.to_be_bytes().to_vec()).collect();
        let splits = compute_split_keys(&mut s, 64);
        assert_eq!(splits.len(), 63);
        let mut counts = vec![0usize; 64];
        for i in (0u32..300_000).step_by(3) {
            counts[route_key_to_bucket(&splits, &i.to_be_bytes(), i as usize)] += 1;
        }
        assert!(counts.iter().all(|&c| (1_400..=1_700).contains(&c)));
    }

    #[test]
    fn test_classify_wave_blocks_select_and_cross_level() {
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
        let (phase_a, tight, _) =
            classify_wave_blocks(&[0, 1, 2, 3], &refs, &key_types, &splits, 2, 4, true).unwrap();
        assert_eq!((tight[0].len(), tight[1].len(), phase_a.len()), (1, 1, 2));
        assert_eq!(cross_level_base_level(&[0, 1, 2], &refs), 1);

        let budgets = RangeWaveBudgets {
            in_mem_wave: 400,
            in_mem_single: 400,
            max_uncomp: 400,
            wave_comp_bytes: 0,
            single_wave_comp_bytes: 0,
        };
        assert_eq!(
            select_wave_block_indices(&[0, 1, 2, 3], &[20, 40, 100, 30], &refs, budgets, 10, true),
            vec![0, 1]
        );
    }
}
