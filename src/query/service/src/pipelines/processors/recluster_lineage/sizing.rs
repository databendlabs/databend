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

//! Memory budget and serializer concurrency sizing shared by Linear and Range lineage gather.

use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::NumberDataType;

/// Memory footprint of streaming inverted-index merge for a single recluster task.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LineageIndexMergeCost {
    /// Total compressed bundle bytes across all task sources for the largest single merged index
    /// (pre-opened by `ReclusterIndexMergeState` and retained during `index.merge`).
    pub resident_source_bytes: usize,
    /// Peak live `OutputWriter` buffer bytes during `index.merge`.
    pub writer_bytes: usize,
}

/// Working-set admission decision for Linear key-first lineage gather.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LineageAdmission {
    pub allow_lineage: bool,
    pub allow_index_merge: bool,
    /// Runtime byte budget remaining for `LineageHub` + serializers after deducting concurrently
    /// resident source-index bytes when `allow_index_merge` is true.
    pub runtime_hub_budget: usize,
}

/// Computes the per-task live memory budget for a key-first streaming lineage-gather wave.
pub fn compute_lineage_memory_budget(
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

/// Bounds concurrent `TransformSerializeBlock` instances downstream of a lineage-gather source,
/// scaling down cleanly to `1..=3` serializers on multi-GiB blocks instead of forcing `.max(4)`.
pub fn recommended_lineage_serializers(
    budget: usize,
    bytes_per_block: usize,
    max_threads: usize,
    has_virtual_columns: bool,
    rebuilds_inverted_index: bool,
) -> usize {
    let blk = bytes_per_block.max(32 << 20);
    let mut per_ser = blk.saturating_add(blk / 4);
    if has_virtual_columns {
        per_ser = per_ser.saturating_add((blk * 3) / 8);
    }
    if rebuilds_inverted_index {
        per_ser = per_ser.saturating_add(blk / 2);
    }
    (budget / per_ser.max(64 << 20)).clamp(1, max_threads.max(1))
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

/// Estimates peak non-spillable working memory across planning, first-output streaming, and
/// index-merge completion for direct fixed-width cluster keys on single-leaf tables.
#[allow(clippy::too_many_arguments)]
pub fn estimate_lineage_planning_working_bytes(
    total_rows: usize,
    total_bytes: usize,
    stored_key_bytes: usize,
    encoded_key_bytes: usize,
    decode_residency_bytes: usize,
    bytes_per_output_block: usize,
    has_virtual_columns: bool,
    has_sync_inverted_index: bool,
    index_merge: Option<LineageIndexMergeCost>,
) -> usize {
    let resident_idx = index_merge.map_or(0, |c| c.resident_source_bytes);
    let planning_peak = total_rows
        .saturating_mul(16)
        .saturating_add(stored_key_bytes)
        .saturating_add(encoded_key_bytes)
        .saturating_add(resident_idx);

    let gather_lineage_per_row = if index_merge.is_some() { 16 } else { 8 };
    let one_output = bytes_per_output_block.min(total_bytes);
    let mut one_serializer = one_output.saturating_add(one_output / 4);
    if has_virtual_columns {
        one_serializer = one_serializer.saturating_add((one_output * 3) / 8);
    }
    if index_merge.is_none() && has_sync_inverted_index {
        one_serializer = one_serializer.saturating_add(one_output / 2);
    }
    let streaming_floor = total_rows
        .saturating_mul(gather_lineage_per_row)
        .saturating_add(stored_key_bytes)
        .saturating_add(decode_residency_bytes)
        .saturating_add(one_serializer)
        .saturating_add(resident_idx);

    let index_merge_floor = match index_merge {
        Some(cost) => total_rows
            .saturating_mul(28)
            .saturating_add(cost.resident_source_bytes)
            .saturating_add(cost.writer_bytes),
        None => 0,
    };

    planning_peak.max(streaming_floor).max(index_merge_floor)
}

/// Evaluates whether Linear lineage gather and optional streaming inverted-index merge fit within
/// `lineage_budget` (falling back to per-block index rebuild when only index merge exceeds budget).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_linear_lineage_admission(
    total_rows: usize,
    total_bytes: usize,
    stored_key_bytes: usize,
    encoded_key_bytes: usize,
    decode_residency_bytes: usize,
    bytes_per_output_block: usize,
    has_virtual_columns: bool,
    has_sync_inverted_index: bool,
    index_merge: Option<LineageIndexMergeCost>,
    lineage_budget: usize,
) -> LineageAdmission {
    let base_working = estimate_lineage_planning_working_bytes(
        total_rows,
        total_bytes,
        stored_key_bytes,
        encoded_key_bytes,
        decode_residency_bytes,
        bytes_per_output_block,
        has_virtual_columns,
        has_sync_inverted_index,
        None,
    );
    let allow_index_merge = index_merge.is_some_and(|cost| {
        estimate_lineage_planning_working_bytes(
            total_rows,
            total_bytes,
            stored_key_bytes,
            encoded_key_bytes,
            decode_residency_bytes,
            bytes_per_output_block,
            has_virtual_columns,
            has_sync_inverted_index,
            Some(cost),
        ) <= lineage_budget
    });
    let allow_lineage = allow_index_merge || base_working <= lineage_budget;
    let runtime_hub_budget = match (allow_index_merge, index_merge) {
        (true, Some(cost)) => lineage_budget.saturating_sub(cost.resident_source_bytes),
        _ => lineage_budget,
    };
    LineageAdmission {
        allow_lineage,
        allow_index_merge,
        runtime_hub_budget,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lineage_sizing_and_admission_guards() {
        assert_eq!(compute_lineage_memory_budget(0, 0, 0, 50, 2), 2 << 30);
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 4 << 30, 8 << 30, 50, 4),
            2 << 30
        );
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 32 << 30, 0, 50, 1),
            0
        );
        assert!((1..=3).contains(&recommended_lineage_serializers(
            14 << 30,
            4300 << 20,
            16,
            true,
            false
        )));
        assert_eq!(
            recommended_lineage_serializers(4 << 30, 4300 << 20, 16, true, true),
            1
        );

        let tight_budget = compute_lineage_memory_budget(1 << 30, 0, 0, 50, 1);
        let narrow = evaluate_linear_lineage_admission(
            188_743_680,
            180 << 20,
            180 << 20,
            0,
            0,
            100 << 20,
            false,
            false,
            None,
            tight_budget,
        );
        assert!(!narrow.allow_lineage);

        let idx_cost = LineageIndexMergeCost {
            resident_source_bytes: 1500 << 20,
            writer_bytes: 400 << 20,
        };
        let wide_ok = evaluate_linear_lineage_admission(
            28_000_000,
            20 << 30,
            224 << 20,
            0,
            256 << 20,
            200 << 20,
            true,
            true,
            Some(idx_cost),
            14 << 30,
        );
        assert!(wide_ok.allow_lineage && wide_ok.allow_index_merge);

        let idx_rebuild = evaluate_linear_lineage_admission(
            28_000_000,
            20 << 30,
            224 << 20,
            0,
            256 << 20,
            200 << 20,
            true,
            true,
            Some(idx_cost),
            2 << 30,
        );
        assert!(idx_rebuild.allow_lineage && !idx_rebuild.allow_index_merge);
    }
}
