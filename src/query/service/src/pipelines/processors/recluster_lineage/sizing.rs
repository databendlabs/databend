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

use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::NumberDataType;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;

/// Computes the per-task live memory budget for a key-first streaming lineage-gather wave.
///
/// Uses `ratio`% (`1..=100`, defaulting to `60` when `0`) of remaining process memory capped by
/// `query_mem` (when non-zero), divided evenly across `concurrent_tasks` running simultaneously on
/// the same node. Falls back to `4 GiB` split across `concurrent_tasks` only when neither process
/// nor query memory limit is configured.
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

/// Bounds concurrent `TransformSerializeBlock` instances downstream of a lineage-gather source.
///
/// Each active serializer holds one gathered output `DataBlock` plus compressed Parquet pages
/// (`1.25x` block size), column-by-column virtual-column tape/sidecar overhead (`0.375x` block
/// size when `has_virtual_columns`), and Tantivy writer overhead (`0.5x` block size only when
/// rebuilding inverted indexes instead of streaming-merging them). Unlike legacy sizing, this
/// never forces a `.max(4)` floor when `budget < 4 * per_ser`, scaling down to `1..=3` serializers
/// for multi-GiB blocks on memory-constrained nodes instead of OOMing.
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

/// Exact upper-bound per-row in-memory byte width for fixed-width [`DataType`]s, or `None` for
/// variable-width types (`String`, `Binary`, `Variant`, `Array`, `Map`, etc.).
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
        DataType::Tuple(fields) => fields.iter().try_fold(0usize, |acc, f| {
            Some(acc.saturating_add(fixed_column_bytes_per_row(f)?))
        }),
        _ => None,
    }
}

/// Minimum per-row in-memory `Column` footprint (fixed width or `BinView`/offset header floor).
pub fn min_stored_column_bytes_per_row(dt: &DataType) -> usize {
    if let Some(w) = fixed_column_bytes_per_row(dt) {
        return w;
    }
    match dt {
        DataType::Nullable(inner) => 1 + min_stored_column_bytes_per_row(inner),
        DataType::String | DataType::Binary | DataType::Variant => 16,
        DataType::Array(inner) | DataType::Map(inner) => 8 + min_stored_column_bytes_per_row(inner),
        _ => 8,
    }
}

/// Computes `(evaluated_and_ttl_bytes, encoded_sort_key_bytes)` across `total_rows` for
/// `out_fields` (`0..num_stored_fields` stored, `num_stored_fields..` evaluated) and `sort_descs`.
/// Returns `None` if any evaluated cluster-key column has an unbounded variable-width type.
pub fn estimate_sort_key_working_bytes(
    total_rows: usize,
    stored_key_bytes: usize,
    num_stored_fields: usize,
    out_fields: &[DataField],
    sort_descs: &[SortColumnDescription],
    enable_fixed_rows: bool,
    has_ttl: bool,
) -> Option<(usize, usize)> {
    if sort_descs.is_empty() || num_stored_fields > out_fields.len() {
        return None;
    }
    let mut eval_per_row = usize::from(has_ttl);
    for field in &out_fields[num_stored_fields..] {
        eval_per_row = eval_per_row.saturating_add(fixed_column_bytes_per_row(field.data_type())?);
    }
    let eval_bytes = total_rows.saturating_mul(eval_per_row);

    let key_desc = SortKeyDescription::new(
        sort_descs.into(),
        DataSchemaRefExt::create(out_fields.to_vec()),
        enable_fixed_rows,
    )
    .ok()?;
    if key_desc.uses_source_sort_col() {
        return Some((eval_bytes, 0));
    }

    let mut fixed_encoded = 0usize;
    let mut var_keys = 0usize;
    for desc in sort_descs {
        let dt = out_fields.get(desc.offset)?.data_type();
        if let Some(w) = fixed_column_bytes_per_row(dt) {
            fixed_encoded = fixed_encoded.saturating_add(1 + w);
        } else {
            var_keys += 1;
        }
    }
    let encoded_bytes = if var_keys == 0 {
        let per_row = fixed_encoded.next_multiple_of(8).max(8 + fixed_encoded);
        total_rows.saturating_mul(per_row)
    } else {
        let per_row = 8usize
            .saturating_add(fixed_encoded)
            .saturating_add(var_keys.saturating_mul(10));
        total_rows
            .saturating_mul(per_row)
            .saturating_add(stored_key_bytes)
            .saturating_add(stored_key_bytes / 8)
    };
    Some((eval_bytes, encoded_bytes))
}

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

/// Estimates the peak non-spillable memory required to plan and stream a Linear lineage-gather
/// task, before `LineageHub`'s per-page byte budget can throttle speculative column reads:
///
/// 1. Planning peak inside `plan_lineage`: decoded stored key/TTL columns (`stored_key_bytes`),
///    retained evaluated cluster-key columns + TTL survival bitmaps (`eval_key_bytes`), encoded
///    sort-key rows (`encoded_key_bytes`), two `UInt32` `(run, row)` position columns (`8 B/row`),
///    the output `Vec<BlockIndex>` (`8 B/row`), plus pre-opened source index bytes when merging.
/// 2. Streaming floor for the first output block: resident `Vec<BlockIndex>` (`8 B/row`, plus
///    `8 B/row` shared index-merge lineage when merging), pre-loaded key/TTL slots
///    (`stored_key_bytes`), active whole-field multi-leaf + page-overshoot decode residency
///    (`decode_residency_bytes`), one downstream serializer (`one_serializer`, including virtual
///    column tape and Tantivy per-block rebuild overhead when not merging indexes), plus
///    pre-opened source index bytes when merging.
/// 3. Index-merge floor in `on_finish`: `28 B/row` across lineage + `RowMapping`, resident source
///    index bytes, and live `OutputWriter` buffers.
#[allow(clippy::too_many_arguments)]
pub fn estimate_lineage_planning_working_bytes(
    total_rows: usize,
    total_bytes: usize,
    stored_key_bytes: usize,
    eval_key_bytes: usize,
    encoded_key_bytes: usize,
    decode_residency_bytes: usize,
    bytes_per_output_block: usize,
    has_virtual_columns: bool,
    has_sync_inverted_index: bool,
    index_merge: Option<LineageIndexMergeCost>,
) -> usize {
    let resident_idx = index_merge.map_or(0, |c| c.resident_source_bytes);
    let pos_and_lineage = total_rows.saturating_mul(16);
    let planning_peak = pos_and_lineage
        .saturating_add(stored_key_bytes)
        .saturating_add(eval_key_bytes)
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
/// `lineage_budget`. When `index_merge` exceeds `lineage_budget` due to large resident `.fast` or
/// `.term` files while `base_working` fits, keeps Linear lineage gather and falls back cleanly to
/// rebuilding inverted indexes one output block at a time (`allow_index_merge = false`).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_linear_lineage_admission(
    total_rows: usize,
    total_bytes: usize,
    stored_key_bytes: usize,
    eval_key_bytes: usize,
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
        eval_key_bytes,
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
            eval_key_bytes,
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
    use databend_common_expression::types::DecimalSize;

    use super::*;

    #[test]
    fn test_compute_lineage_memory_budget_caps_and_task_splits() {
        // Unlimited process + query defaults to 4 GiB split across concurrent tasks.
        assert_eq!(compute_lineage_memory_budget(0, 0, 0, 50, 1), 4 << 30);
        assert_eq!(compute_lineage_memory_budget(0, 0, 0, 50, 2), 2 << 30);

        // 50% of (32 GiB - 4 GiB) = 14 GiB; capped by query_mem when smaller.
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 4 << 30, 0, 50, 1),
            14 << 30
        );
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 4 << 30, 8 << 30, 50, 1),
            8 << 30
        );
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 4 << 30, 8 << 30, 50, 4),
            2 << 30
        );
        // Zero remaining RAM or sub-64 MiB query caps are never inflated above remaining memory.
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 32 << 30, 0, 50, 1),
            0
        );
        assert_eq!(
            compute_lineage_memory_budget(0, 0, 16 << 20, 50, 1),
            16 << 20
        );
    }

    #[test]
    fn test_recommended_lineage_serializers_scales_down_giant_blocks_without_unsafe_floor() {
        // 4.2 GiB blocks with virtual columns on a 32 GiB node (14 GiB lineage budget):
        // must scale down to <= 3 serializers instead of forcing 4 and exceeding node RAM.
        let giant_tight = recommended_lineage_serializers(14 << 30, 4300 << 20, 16, true, false);
        assert!((1..=3).contains(&giant_tight), "got {giant_tight}");

        // Under an ultra-tight 4 GiB budget, 4.2 GiB blocks drop cleanly to 1 serializer.
        assert_eq!(
            recommended_lineage_serializers(4 << 30, 4300 << 20, 16, true, true),
            1
        );

        // Normal 200 MiB blocks on a 96 GiB node (45 GiB budget) use full thread parallelism.
        assert_eq!(
            recommended_lineage_serializers(45 << 30, 200 << 20, 32, true, false),
            32
        );
    }

    #[test]
    fn test_estimate_lineage_planning_working_bytes_guards_narrow_and_computed_keys() {
        // 1. 188M TINYINT rows (180 MiB raw bytes) under a 1 GiB memory limit (512 MiB budget).
        let narrow_budget = compute_lineage_memory_budget(1 << 30, 0, 0, 50, 1);
        let narrow_fields = vec![DataField::new("k", DataType::Number(NumberDataType::Int8))];
        let narrow_descs = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }];
        let (eval_b, enc_b) = estimate_sort_key_working_bytes(
            188_743_680,
            180 << 20,
            1,
            &narrow_fields,
            &narrow_descs,
            true,
            false,
        )
        .unwrap();
        let narrow_working = estimate_lineage_planning_working_bytes(
            188_743_680,
            180 << 20,
            180 << 20,
            eval_b,
            enc_b,
            0,
            100 << 20,
            false,
            false,
            None,
        );
        assert!(
            narrow_working > narrow_budget,
            "narrow_working={narrow_working} <= budget={narrow_budget}"
        );

        // 2. Wide computed key `CLUSTER BY(CAST(k AS DECIMAL(76, 0)))` over 15M UInt64 rows
        // (120 MB stored, 480 MB evaluated Decimal256 + ~615 MB encoded sort keys + 240 MB
        // positions/lineage > 1.3 GiB): must reject under a 1 GiB limit (512 MiB budget).
        let dec_rows = 15_000_000usize;
        let dec_stored = dec_rows * 8;
        let dec_dt = DataType::Decimal(DecimalSize::new_unchecked(76, 0));
        let dec_fields = vec![
            DataField::new("k", DataType::Number(NumberDataType::UInt64)),
            DataField::new("_ck_0", dec_dt),
        ];
        let dec_descs = vec![SortColumnDescription {
            offset: 1,
            asc: true,
            nulls_first: false,
        }];
        let (dec_eval, dec_enc) = estimate_sort_key_working_bytes(
            dec_rows,
            dec_stored,
            1,
            &dec_fields,
            &dec_descs,
            true,
            false,
        )
        .unwrap();
        assert_eq!(dec_eval, dec_rows * 32);
        assert!(dec_enc >= dec_rows * 40);
        let dec_working = estimate_lineage_planning_working_bytes(
            dec_rows,
            dec_stored,
            dec_stored,
            dec_eval,
            dec_enc,
            0,
            100 << 20,
            false,
            false,
            None,
        );
        assert!(
            dec_working > narrow_budget,
            "dec_working={dec_working} <= budget={narrow_budget}"
        );

        // 3. Unbounded variable-width evaluated key (`CLUSTER BY(to_string(k))`) returns None so
        // callers retain the spill-capable MergeBlocks sort route.
        let var_eval_fields = vec![
            DataField::new("k", DataType::Number(NumberDataType::UInt64)),
            DataField::new("_ck_str", DataType::String),
        ];
        assert!(
            estimate_sort_key_working_bytes(
                dec_rows,
                dec_stored,
                1,
                &var_eval_fields,
                &dec_descs,
                true,
                false,
            )
            .is_none()
        );

        // 4. 28M wide VARIANT+FTS rows (20 GiB raw bytes, 224 MiB TIMESTAMP key, 1.5 GiB resident
        // `.fast`/`.term` index) on a 32 GiB node (14 GiB lineage budget): admits both lineage
        // gather and streaming index merge.
        let wide_budget = compute_lineage_memory_budget(32 << 30, 4 << 30, 0, 50, 1);
        let ts_fields = vec![DataField::new("ts", DataType::Timestamp)];
        let (ts_eval, ts_enc) = estimate_sort_key_working_bytes(
            28_000_000,
            224 << 20,
            1,
            &ts_fields,
            &narrow_descs,
            true,
            false,
        )
        .unwrap();
        assert_eq!((ts_eval, ts_enc), (0, 0));
        let idx_cost = LineageIndexMergeCost {
            resident_source_bytes: 1500 << 20,
            writer_bytes: 400 << 20,
        };
        let wide_adm = evaluate_linear_lineage_admission(
            28_000_000,
            20 << 30,
            224 << 20,
            ts_eval,
            ts_enc,
            256 << 20,
            200 << 20,
            true,
            true,
            Some(idx_cost),
            wide_budget,
        );
        assert!(wide_adm.allow_lineage && wide_adm.allow_index_merge);
        assert_eq!(wide_adm.runtime_hub_budget, wide_budget - (1500 << 20));

        // 5. Under a tighter 2 GiB budget, 1.5 GiB resident source indexes push index merge over
        // budget while base lineage gather + per-block index rebuild (~1.13 GiB) still fits:
        // admits lineage gather (`allow_lineage = true`) and disables index merge!
        let rebuild_adm = evaluate_linear_lineage_admission(
            28_000_000,
            20 << 30,
            224 << 20,
            ts_eval,
            ts_enc,
            256 << 20,
            200 << 20,
            true,
            true,
            Some(idx_cost),
            2 << 30,
        );
        assert!(rebuild_adm.allow_lineage && !rebuild_adm.allow_index_merge);
        assert_eq!(rebuild_adm.runtime_hub_budget, 2 << 30);

        // 6. Interleaved runs with 800 MiB whole-field `MAP` decode residency under a 512 MiB
        // budget: rejects lineage gather even though one 64 MiB output block fits.
        let whole_map_adm = evaluate_linear_lineage_admission(
            1_000_000,
            900 << 20,
            8 << 20,
            0,
            0,
            800 << 20,
            64 << 20,
            false,
            false,
            None,
            narrow_budget,
        );
        assert!(!whole_map_adm.allow_lineage && !whole_map_adm.allow_index_merge);
    }
}
