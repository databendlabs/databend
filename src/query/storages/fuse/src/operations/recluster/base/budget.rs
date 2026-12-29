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

//! Single source of truth for recluster memory budgets, serializer fan-out, and wave sizing.

use std::sync::Arc;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::TableIndexType;

use crate::FuseTable;

pub const LINEAGE_COL_OVERSHOOT_CAP: usize = 8 << 20;
/// Per-row memory of shared index-merge lineage (`SourceRows`, 12 B) plus `RowMapping`
/// destination arrays (`dest_ord` + `dest_row`, 8 B).
pub const INDEX_MERGE_LINEAGE_BYTES_PER_ROW: usize = 20;
/// Per-row auxiliary memory (`encoded key` + `(prefix_u64, block_idx, row_idx)`) during bucket sort.
pub const SORT_AUX_BYTES_PER_ROW: usize = 32;

#[inline]
pub fn bucket_sort_footprint(data_bytes: usize, rows: usize) -> usize {
    data_bytes.saturating_add(rows.saturating_mul(SORT_AUX_BYTES_PER_ROW))
}

/// Per-source-block and per-row memory costs of key-first streaming lineage gather.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LineageStreamCosts {
    pub avg_blk: usize,
    pub avg_over: usize,
    pub avg_key: usize,
    /// Per-source-block amortized memory of simultaneously live inverted-index `OutputWriter`s.
    pub avg_idx_writer: usize,
    /// Per-source-block amortized resident source index bytes for the largest mergeable index.
    pub avg_idx_resident: usize,
    /// Extra per-row memory for shared index-merge lineage + `RowMapping` (`0` when not merging).
    pub index_lineage_per_row: usize,
}

/// Wave-level uncompressed and Flight-compressed memory budgets for Phase-A range shuffle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RangeWaveBudgets {
    pub in_mem_wave: usize,
    pub in_mem_single: usize,
    pub max_uncomp: usize,
    pub wave_comp_bytes: usize,
    pub single_wave_comp_bytes: usize,
}

impl RangeWaveBudgets {
    pub fn fits(&self, uncomp: usize, est_comp: usize, single: bool) -> bool {
        let (u_lim, c_lim) = if single {
            (self.in_mem_single, self.single_wave_comp_bytes)
        } else {
            (self.in_mem_wave, self.wave_comp_bytes)
        };
        uncomp <= u_lim || (c_lim > 0 && uncomp <= self.max_uncomp && est_comp <= c_lim)
    }

    pub fn shrink(self, shift: u8) -> Self {
        if shift == 0 {
            return self;
        }
        let scale = |v: usize| if v == 0 { 0 } else { (v >> shift).max(1) };
        Self {
            in_mem_wave: scale(self.in_mem_wave),
            in_mem_single: scale(self.in_mem_single),
            max_uncomp: scale(self.max_uncomp),
            wave_comp_bytes: scale(self.wave_comp_bytes),
            single_wave_comp_bytes: scale(self.single_wave_comp_bytes),
        }
    }
}

/// Computes the per-task live memory budget on one node from global and query limits.
pub fn compute_node_memory_budget(
    max_mem: usize,
    used_mem: usize,
    query_mem: usize,
    ratio: usize,
    concurrent_tasks: usize,
) -> usize {
    let r = if ratio > 0 { ratio.min(100) } else { 60 };
    let global_lim =
        (max_mem > 0).then(|| max_mem.saturating_sub(used_mem).saturating_mul(r) / 100);
    let query_lim = (query_mem > 0).then_some(query_mem);
    let node_budget = match (global_lim, query_lim) {
        (None, None) => 4usize << 30,
        (Some(g), None) => g,
        (None, Some(q)) => q,
        (Some(g), Some(q)) => g.min(q),
    };
    node_budget / concurrent_tasks.max(1)
}

/// Resolves the current node memory budget from `TableContext` and `GLOBAL_MEM_STAT`.
pub fn current_node_memory_budget(
    ctx: &Arc<dyn TableContext>,
    ratio: usize,
    concurrent_tasks: usize,
) -> Result<usize> {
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
    Ok(compute_node_memory_budget(
        max_mem,
        used_mem,
        query_mem,
        ratio,
        concurrent_tasks,
    ))
}

/// Returns true if `table` has any synchronous inverted index.
pub fn table_has_sync_inverted_index(table: &FuseTable) -> bool {
    table
        .get_table_info()
        .meta
        .indexes
        .values()
        .any(|idx| matches!(idx.index_type, TableIndexType::Inverted) && idx.sync_creation)
}

/// Memory of one `TransformSerializeBlock`: the block, its Parquet pages, and the indexes built
/// along with it. The buffer of a page keeps the capacity of the uncompressed page, so the pages
/// grow to the size of the block; serializers are not at the end of their blocks all at once.
fn serializer_bytes(
    bytes_per_block: usize,
    has_virtual_columns: bool,
    rebuilds_inverted_index: bool,
) -> usize {
    let blk = bytes_per_block.max(32 << 20);
    let mut bytes = blk.saturating_add(blk / 2);
    if has_virtual_columns {
        bytes = bytes.saturating_add(blk / 8);
    }
    if rebuilds_inverted_index {
        bytes = bytes.saturating_add(blk / 2);
    }
    bytes
}

/// Bounds concurrent `TransformSerializeBlock` instances downstream of a recluster source,
/// scaling down cleanly to a single serializer on multi-GiB blocks.
pub fn recommended_recluster_serializers(
    budget: usize,
    bytes_per_block: usize,
    max_threads: usize,
    has_virtual_columns: bool,
    rebuilds_inverted_index: bool,
) -> usize {
    (budget
        / serializer_bytes(
            bytes_per_block,
            has_virtual_columns,
            rebuilds_inverted_index,
        ))
    .clamp(1, max_threads.max(1))
}

/// How a lineage gather divides the memory budget of its node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LineageBudget {
    pub serializers: usize,
    /// Decoded source columns and gathered blocks no serializer has taken yet.
    pub stream_bytes: usize,
    /// Output writers of the index merge.
    pub index_writer_bytes: usize,
}

impl LineageBudget {
    /// `index_bytes` is the size of the source indexes a merge holds and of its output writers,
    /// `None` without one.
    pub fn split(
        budget: usize,
        bytes_per_block: usize,
        max_threads: usize,
        has_virtual_columns: bool,
        rebuilds_inverted_index: bool,
        index_bytes: Option<(usize, usize)>,
    ) -> Self {
        let (index_source_bytes, writer_bytes) = index_bytes.unwrap_or_default();
        let index_writer_bytes = match index_bytes {
            Some(_) => writer_bytes.min(budget / 4).max(256 << 20),
            None => 0,
        };
        let rest = budget
            .saturating_sub(index_writer_bytes)
            .saturating_sub(index_source_bytes);
        // The output being gathered is in memory twice: its source columns, and the new block.
        let min_stream = bytes_per_block.saturating_mul(2);
        let serializer = serializer_bytes(
            bytes_per_block,
            has_virtual_columns,
            rebuilds_inverted_index,
        );
        // To the nearest: the peaks of the stream and of the serializers rarely coincide.
        let serializers = (rest
            .saturating_sub(min_stream)
            .min(rest / 2 + serializer / 2)
            + serializer / 2)
            / serializer;
        let serializers = serializers.clamp(1, max_threads.max(1));
        let stream_bytes = rest
            .saturating_sub(serializers.saturating_mul(serializer))
            .max(min_stream);
        Self {
            serializers,
            stream_bytes,
            index_writer_bytes,
        }
    }
}

/// Computes `(window_outputs, window_bytes)` for lineage gather planning: the outputs in flight
/// and the least memory they take, with one serializer (see [`LineageBudget::split`]).
pub fn lineage_window_budget(
    budget: usize,
    bytes_per_block: usize,
    max_threads: usize,
) -> (usize, usize) {
    let serializers =
        LineageBudget::split(budget, bytes_per_block, max_threads, true, false, None).serializers;
    let window_outputs = (serializers + 2).min(max_threads.max(1) + 1);
    let window_bytes = bytes_per_block
        .saturating_mul(2)
        .saturating_add(serializer_bytes(bytes_per_block, true, false));
    (window_outputs, window_bytes)
}

#[allow(clippy::too_many_arguments)]
pub fn range_wave_budgets(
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
    let node_cap = {
        let q = (max_query_memory_usage > 0).then_some(max_query_memory_usage);
        match (avail_global, q) {
            (Some(g), Some(q)) => Some(g.min(q)),
            (g, q) => g.or(q),
        }
    };
    let Some(limit) = enable_sort_spill.then_some(node_cap).flatten() else {
        let capped = match node_cap {
            Some(c) => memory_threshold.min((c * 60 / 100).saturating_mul(nodes.max(1))),
            None => memory_threshold,
        };
        return RangeWaveBudgets {
            in_mem_wave: capped,
            in_mem_single: capped,
            max_uncomp: capped,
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
    // Bound total uncompressed wave bytes to what fits in Phase-A compressed wire channels in RAM
    // while keeping round commits incremental.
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

/// Exact per-row in-memory byte width for fixed-width [`DataType`]s, or `None` for variable-width.
pub fn fixed_column_bytes_per_row(dt: &DataType) -> Option<usize> {
    match dt {
        DataType::Null | DataType::EmptyArray | DataType::EmptyMap => Some(0),
        DataType::Boolean => Some(1),
        DataType::Date => Some(4),
        DataType::Timestamp | DataType::TimestampNtz => Some(8),
        DataType::TimestampTz | DataType::Interval => Some(16),
        DataType::Number(n) => Some(match n {
            NumberDataType::UInt8 | NumberDataType::Int8 => 1,
            NumberDataType::UInt16 | NumberDataType::Int16 => 2,
            NumberDataType::UInt32 | NumberDataType::Int32 | NumberDataType::Float32 => 4,
            NumberDataType::UInt64 | NumberDataType::Int64 | NumberDataType::Float64 => 8,
        }),
        DataType::Decimal(size) => Some(match size.data_kind() {
            DecimalDataKind::Decimal64 => 8,
            DecimalDataKind::Decimal128 => 16,
            DecimalDataKind::Decimal256 => 32,
        }),
        DataType::Nullable(inner) => fixed_column_bytes_per_row(inner).map(|b| b + 1),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_budgets_and_serializer_sizing() {
        assert_eq!(compute_node_memory_budget(0, 0, 0, 50, 2), 2 << 30);
        assert_eq!(
            compute_node_memory_budget(32 << 30, 4 << 30, 8 << 30, 50, 4),
            2 << 30
        );
        assert_eq!(compute_node_memory_budget(32 << 30, 32 << 30, 0, 50, 1), 0);
        assert_eq!(
            recommended_recluster_serializers(14 << 30, 4300 << 20, 16, true, false),
            2
        );
        assert_eq!(
            recommended_recluster_serializers(4 << 30, 4300 << 20, 16, true, true),
            1
        );
        assert_eq!(
            recommended_recluster_serializers(14 << 30, 125 << 20, 16, true, false),
            16
        );

        // The parts of a budget add up to it, within the half serializer it is rounded by.
        for (budget, blk, index) in [
            (
                20usize << 30,
                3600usize << 20,
                Some((1500usize << 20, 900usize << 20)),
            ),
            (32 << 30, 4 << 30, Some((1 << 30, 1 << 30))),
            (64 << 30, 4 << 30, None),
            (4 << 30, 125 << 20, Some((64 << 20, 64 << 20))),
        ] {
            let b = LineageBudget::split(budget, blk, 16, true, false, index);
            let serializer = serializer_bytes(blk, true, false);
            let used = b.serializers * serializer
                + b.stream_bytes
                + b.index_writer_bytes
                + index.map_or(0, |(sources, _)| sources);
            assert!(used >= budget && used <= budget + serializer / 2, "{blk}");
            assert!(b.serializers > 1 && b.stream_bytes >= 2 * blk);
        }
        // A budget below the least a gather takes still makes progress, one block at a time.
        let tight = LineageBudget::split(8 << 30, 4 << 30, 16, true, false, None);
        assert_eq!((tight.serializers, tight.stream_bytes), (1, 8 << 30));

        assert_eq!(lineage_window_budget(20 << 30, 125 << 20, 16).0, 17);
        let (outputs, bytes) = lineage_window_budget(20 << 30, 4 << 30, 16);
        assert_eq!(outputs, 4);
        assert_eq!(bytes, 14848 << 20);

        let b = range_wave_budgets(4, 8, 1 << 30, 12 << 30, 0, 60, 6 << 30, true, true);
        assert_eq!(b.wave_comp_bytes, 4 * ((6usize << 30) * 36 / 100));
        assert!(b.fits(20 << 30, 4 << 30, false) && !b.fits(20 << 30, 12 << 30, false));
        assert!(!b.fits(250 << 30, 1 << 30, false));
        assert_eq!(b.shrink(2).in_mem_wave, b.in_mem_wave >> 2);

        let throw_b = range_wave_budgets(3, 4, 8192, 16 << 30, 0, 60, 0, false, true);
        assert_eq!(throw_b.in_mem_single, 8192);
    }
}
