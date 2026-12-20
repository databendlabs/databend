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

//! Turbo in-place block patching for `MERGE INTO` / `UPDATE`.
//!
//! Uses batched `RowSelection` probing (skipping untouched Parquet pages), evaluates matched
//! clauses + `STORED` computed columns on ONLY updated rows, verifies partition/cluster key
//! preservation via [`super::cluster_order`], copies unchanged columns zero-copy and page-splices
//! changed non-dictionary columns via [`super::parquet_splice`], and incrementally updates `.bf`
//! Bloom filters via [`super::bloom_splice`] plus partial HLLs and `ColumnStatistics`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use ahash::AHashMap;
use chrono::Utc;
use databend_common_base::base::ProgressValues;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::DecimalScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_hashtable::RowPtr;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storage::MutationStatus;
use databend_storages_common_blocks::PreEncodedColumnChunk;
use databend_storages_common_blocks::SerializedParquet;
use databend_storages_common_blocks::assemble_parquet_with_passthrough_plan;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_index::Index;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::encode_column_hll;
use opendal::Buffer;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::basic::Compression as ParquetCompression;

use super::PatchSpec;
use super::block_patch::EvaluatedPatchDelta;
use super::block_patch::patch_column;
use super::block_patch::same_value;
use super::bloom_splice::splice_bloom_index;
use super::cluster_order::evaluated_cluster_keys_changed;
use super::cluster_order::partition_keys_preserved;
use super::cow_pipeline::BatchCompletion;
use super::cow_pipeline::ByteBudgetPermit;
use super::cow_pipeline::MatchedBlockUploadTask;
use super::in_place_pipeline::InPlacePatchShared;
use super::parquet_splice::NonDictInspectOutcome;
use super::parquet_splice::col_nulls;
use super::parquet_splice::inspect_and_splice_non_dict_column;
use super::parquet_splice::passthrough_chunk_from_raw;
use super::parquet_splice::splice_from_patched_column;
use super::row_offsets;
use crate::io::BlockReadResult;
use crate::io::BlockSerialization;
use crate::io::BlockStatsBuilder;
use crate::io::DataItem;
use crate::io::FieldLevelsCache;
use crate::io::block_index::PendingBlockIndexOutput;
use crate::operations::BlockMetaIndex;
use crate::operations::column_parquet_metas;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::statistics::STATS_STRING_PREFIX_LEN;
use crate::statistics::gen_columns_statistics;

pub(super) enum TurboPatchOutcome {
    Done(Option<MatchedBlockUploadTask>),
    Fallback {
        runs: Vec<DataBlock>,
        pre_evaluated_delta: Option<EvaluatedPatchDelta>,
        read: BlockReadResult,
        permit: ByteBudgetPermit,
        upload_permit: ByteBudgetPermit,
    },
}

fn row_selection(sorted_offsets: &[u32], origin_num_rows: usize) -> RowSelection {
    RowSelection::from_consecutive_ranges(
        sorted_offsets.iter().map(|&r| r as usize..(r as usize) + 1),
        origin_num_rows,
    )
}

/// Whether `scalar` has the exact non-float ordered representation of `inner_dt` (so `Ord`
/// comparisons and `min == max` equality match stored [`same_value`] semantics bit-for-bit).
fn scalar_matches_exact_ordered_type(scalar: &Scalar, inner_dt: &DataType) -> bool {
    match (scalar, inner_dt) {
        (Scalar::Boolean(_), DataType::Boolean)
        | (Scalar::Date(_), DataType::Date)
        | (Scalar::Timestamp(_), DataType::Timestamp)
        | (Scalar::TimestampNtz(_), DataType::TimestampNtz)
        | (Scalar::String(_), DataType::String) => true,
        (Scalar::Number(ns), DataType::Number(nt)) if nt.is_integer() => ns.data_type() == *nt,
        (Scalar::Decimal(ds), DataType::Decimal(s2)) => matches!(
            (ds, DecimalDataType::from(*s2)),
            (
                DecimalScalar::Decimal64(_, s1),
                DecimalDataType::Decimal64(sz)
            ) | (
                DecimalScalar::Decimal128(_, s1),
                DecimalDataType::Decimal128(sz)
            ) | (
                DecimalScalar::Decimal256(_, s1),
                DecimalDataType::Decimal256(sz)
            ) if *s1 == sz
        ),
        _ => false,
    }
}

/// Whether `dt` is a top-level non-nested nullable column whose leaf `ColumnStatistics.null_count`
/// counts nulls of the column itself (excluding `Tuple` / `Array` / `Map` / `Vector`, where a
/// single leaf's `null_count` counts inner field/element nulls such as `tuple(NULL)`).
fn is_top_level_nullable_scalar(dt: &DataType) -> bool {
    dt.is_nullable()
        && !matches!(
            dt.remove_nullable(),
            DataType::Tuple(_) | DataType::Array(_) | DataType::Map(_) | DataType::Vector(_)
        )
}

/// Whether `old_st` proves every row in the block holds the exact non-null value `old_st.min`.
fn is_exact_const_stat(
    dt: &DataType,
    col_id: ColumnId,
    old_st: &ColumnStatistics,
    truncate_lens: &BTreeMap<ColumnId, usize>,
) -> bool {
    if old_st.null_count != 0 || old_st.min == Scalar::Null || old_st.min != old_st.max {
        return false;
    }
    let inner_dt = dt.remove_nullable();
    if !scalar_matches_exact_ordered_type(&old_st.min, &inner_dt) {
        return false;
    }
    if let Scalar::String(s) = &old_st.min {
        return !truncate_lens.contains_key(&col_id) && s.len() < STATS_STRING_PREFIX_LEN;
    }
    true
}

/// Whether `new_col` writes at least one non-null value strictly outside `[old_st.min, old_st.max]`,
/// proving the column changed without decoding the stored column first.
fn is_definitely_out_of_range(dt: &DataType, old_st: &ColumnStatistics, new_col: &Column) -> bool {
    let inner_dt = dt.remove_nullable();
    let min_bound =
        scalar_matches_exact_ordered_type(&old_st.min, &inner_dt).then(|| old_st.min.as_ref());
    let max_bound =
        scalar_matches_exact_ordered_type(&old_st.max, &inner_dt).then(|| old_st.max.as_ref());
    if min_bound.is_none() && max_bound.is_none() {
        return false;
    }
    for i in 0..new_col.len() {
        let Some(v) = new_col.index(i) else {
            continue;
        };
        if matches!(v, ScalarRef::Null) {
            continue;
        }
        if min_bound.as_ref().is_some_and(|lo| &v < lo)
            || max_bound.as_ref().is_some_and(|hi| &v > hi)
        {
            return true;
        }
    }
    false
}

fn build_offset_to_sorted(matched: &[u32]) -> AHashMap<u32, u32> {
    matched
        .iter()
        .enumerate()
        .map(|(i, &off)| (off, i as u32))
        .collect()
}

fn collect_dirty_offsets<'a>(
    updated_offsets: &[u32],
    new_col: &Column,
    mut old_at: impl FnMut(usize) -> Option<ScalarRef<'a>>,
) -> Vec<u32> {
    let mut dirty = Vec::new();
    for (i, &off) in updated_offsets.iter().enumerate() {
        let same = match (old_at(i), new_col.index(i)) {
            (Some(old), Some(new)) => same_value(old, new),
            _ => false,
        };
        if !same {
            dirty.push(off);
        }
    }
    dirty
}

fn collect_dirty_offsets_entry(
    updated_offsets: &[u32],
    old_entry: &BlockEntry,
    new_col: &Column,
) -> Vec<u32> {
    let mut dirty = Vec::new();
    for (i, &off) in updated_offsets.iter().enumerate() {
        let same = match (old_entry.index(i), new_col.index(i)) {
            (Some(old), Some(new)) => same_value(old, new),
            _ => false,
        };
        if !same {
            dirty.push(off);
        }
    }
    dirty
}

#[allow(clippy::too_many_arguments)]
pub(super) fn try_patch_turbo(
    shared: &InPlacePatchShared,
    index: &BlockMetaIndex,
    block_meta: &Arc<BlockMeta>,
    runs: Vec<DataBlock>,
    read: BlockReadResult,
    old_bloom: Option<Buffer>,
    permit: ByteBudgetPermit,
    spec: &PatchSpec,
    field_levels: &mut FieldLevelsCache,
    upload_permit: ByteBudgetPermit,
) -> Result<TurboPatchOutcome> {
    macro_rules! fallback_runs {
        () => {
            return Ok(TurboPatchOutcome::Fallback {
                runs,
                pre_evaluated_delta: None,
                read,
                permit,
                upload_permit,
            })
        };
    }

    macro_rules! fallback_delta {
        ($delta:expr) => {
            return Ok(TurboPatchOutcome::Fallback {
                runs: Vec::new(),
                pre_evaluated_delta: Some($delta),
                read,
                permit,
                upload_permit,
            })
        };
    }

    let origin_num_rows = block_meta.row_count as usize;
    let num_fields = shared.stored_schema.num_fields();

    // 1. Collect sorted unique matched row offsets and extract raw column chunks.
    let mut matched_offsets: Vec<u32> = runs
        .iter()
        .filter(|r| !r.is_empty())
        .flat_map(|r| row_offsets(r, 0))
        .collect();
    if matched_offsets.is_empty() {
        return Ok(TurboPatchOutcome::Done(None));
    }
    matched_offsets.sort_unstable();
    matched_offsets.dedup();
    if *matched_offsets.last().unwrap() as usize >= origin_num_rows {
        fallback_runs!();
    }
    let mut offset_to_sorted_opt: Option<AHashMap<u32, u32>> = None;

    let mut raw_by_col_id = HashMap::new();
    for (col_id, item) in read.columns_chunks()? {
        match item {
            DataItem::RawData(buf) => {
                raw_by_col_id.insert(col_id, buf);
            }
            DataItem::ColumnArray(_) => fallback_runs!(),
        }
    }

    // 2. Decode ONLY target columns genuinely read by `spec.matched` (`eval_target_positions`).
    //    When `WHEN MATCHED` expressions only read source/payload columns, this decodes 0 columns.
    let matched_target = if spec.eval_target_positions.is_empty() {
        HashMap::new()
    } else {
        offset_to_sorted_opt = Some(build_offset_to_sorted(&matched_offsets));
        let Some(loaded) = shared.block_reader.deserialize_selected_fields(
            &spec.eval_target_positions,
            origin_num_rows,
            &raw_by_col_id,
            block_meta.compression,
            Some(row_selection(&matched_offsets, origin_num_rows)),
            field_levels,
        )?
        else {
            fallback_runs!();
        };
        loaded
    };

    // 3. Evaluate matched clauses once on ONLY the matched rows. Any fallback below reuses `delta`
    //    directly in `BlockPatch` without re-running `MatchedOps::apply` or `cast_column`.
    let mut delta = EvaluatedPatchDelta::evaluate_runs(
        origin_num_rows,
        matched_offsets.len(),
        spec,
        runs,
        |pos, offsets| {
            let map = offset_to_sorted_opt
                .as_ref()
                .expect("eval_target_positions populated offset_to_sorted");
            let run_sorted: Vec<u32> = offsets.iter().map(|o| map[o]).collect();
            matched_target[&pos].take(run_sorted.as_slice())
        },
    )?;
    if delta.deleted_count() == origin_num_rows {
        drop((
            permit,
            read,
            old_bloom,
            upload_permit,
            raw_by_col_id,
            matched_target,
        ));
        let logs = shared.record_full_block_deleted_logs(index.clone(), block_meta.row_count);
        return Ok(TurboPatchOutcome::Done(Some(MatchedBlockUploadTask::Log(
            logs,
            BatchCompletion(None),
        ))));
    }
    if delta.deleted_count() > 0 {
        fallback_delta!(delta);
    }
    if delta.updated_rows.is_empty() {
        return Ok(TurboPatchOutcome::Done(None));
    }

    let updated_offsets: Vec<u32> = delta.updated_rows.iter().map(|&(off, _)| off).collect();
    let updated_len = updated_offsets.len();
    let all_matched_updated = updated_len == matched_offsets.len();
    let updated_rows_count = updated_len as u64;
    let updated_sorted: Vec<u32> = if matched_target.is_empty() || all_matched_updated {
        Vec::new()
    } else {
        let map =
            offset_to_sorted_opt.get_or_insert_with(|| build_offset_to_sorted(&matched_offsets));
        updated_offsets.iter().map(|o| map[o]).collect()
    };

    let slice_matched = |pos: usize| -> Result<Option<BlockEntry>> {
        let Some(e) = matched_target.get(&pos) else {
            return Ok(None);
        };
        Ok(Some(if all_matched_updated {
            e.clone()
        } else {
            e.take(updated_sorted.as_slice())?
        }))
    };

    let mut leaf_offsets = Vec::with_capacity(num_fields);
    let mut cur_leaf = 0usize;
    for (leaves, _) in &shared.field_leaf_info {
        leaf_offsets.push(cur_leaf);
        cur_leaf += leaves.len();
    }

    // 4. Identify changed assigned columns using:
    //    - already-loaded `matched_target` slices,
    //    - `col_stats` zero-decode prechecks (all-null, exact-constant, and out-of-range bounds),
    //    - single-decompress dirty-page inspection & splicing for `!needs_full` columns (`VARIANT`),
    //    - one batched `RowSelection(updated_offsets)` pass over remaining uncertain columns.
    let mut changed_columns = BTreeSet::new();
    let mut updated_values: HashMap<usize, Column> = HashMap::new();
    let mut dirty_offsets_by_col: HashMap<usize, Vec<u32>> = HashMap::new();
    let mut known_old_const: HashMap<usize, Scalar> = HashMap::new();
    let mut ready_passthrough_leaves: HashMap<usize, PreEncodedColumnChunk> = HashMap::new();
    let mut spliced_stats_deltas: HashMap<usize, (i64, i64)> = HashMap::new();
    let mut before_on_updated: HashMap<usize, BlockEntry> = HashMap::new();

    let identity_updates = delta.updates.len() == 1
        && delta
            .updated_rows
            .iter()
            .enumerate()
            .all(|(i, &(_, ptr))| ptr.chunk_idx == 0 && ptr.row_idx as usize == i);
    let patch_src: Vec<RowPtr> = if identity_updates {
        Vec::new()
    } else {
        delta
            .updated_rows
            .iter()
            .map(|&(_, ptr)| RowPtr {
                chunk_index: ptr.chunk_idx,
                row_index: ptr.row_idx,
            })
            .collect()
    };

    let truncate_lens = &shared.block_builder.write_settings.col_stats_truncate_lens;
    let mut probe_candidates: Vec<(usize, Column)> = Vec::new();
    for (k, &(_, pos, ref dt)) in spec.update_columns.iter().enumerate() {
        let new_col = if identity_updates {
            delta.updates[0].get_by_offset(k).to_column()
        } else {
            let patch_cols: Vec<Column> = delta
                .updates
                .iter()
                .map(|u| u.get_by_offset(k).to_column())
                .collect();
            let downcast = Column::take_downcast_column_vec(&patch_cols);
            Column::take_column_vec_indices(&downcast, dt.clone(), &patch_src)
        };

        if let Some(old_sliced) = slice_matched(pos)? {
            let dirty = collect_dirty_offsets_entry(&updated_offsets, &old_sliced, &new_col);
            before_on_updated.insert(pos, old_sliced);
            if !dirty.is_empty() {
                changed_columns.insert(pos);
                updated_values.insert(pos, new_col);
                dirty_offsets_by_col.insert(pos, dirty);
            }
            continue;
        }

        let (leaves, is_single) = &shared.field_leaf_info[pos];
        let present = leaves
            .iter()
            .filter(|(id, _)| {
                block_meta.col_metas.contains_key(id) && raw_by_col_id.contains_key(id)
            })
            .count();
        if present == 0 {
            let default_val = shared.block_reader.default_value(pos).clone();
            let dirty =
                collect_dirty_offsets(&updated_offsets, &new_col, |_| Some(default_val.as_ref()));
            before_on_updated.insert(
                pos,
                BlockEntry::new_const_column(dt.clone(), default_val, updated_len),
            );
            if !dirty.is_empty() {
                changed_columns.insert(pos);
                updated_values.insert(pos, new_col);
                dirty_offsets_by_col.insert(pos, dirty);
            }
            continue;
        } else if present < leaves.len() {
            fallback_delta!(delta);
        }

        let needs_full = !*is_single
            || shared.block_builder.bloom_columns_map.contains_key(&pos)
            || shared.block_builder.ndv_columns_map.contains_key(&pos)
            || RangeIndex::supported_type(dt);

        if *is_single {
            let col_id = leaves[0].0;
            if let Some(old_st) = block_meta.col_stats.get(&col_id) {
                if is_top_level_nullable_scalar(dt) && old_st.null_count == origin_num_rows as u64 {
                    before_on_updated.insert(
                        pos,
                        BlockEntry::new_const_column(dt.clone(), Scalar::Null, updated_len),
                    );
                    if col_nulls(&new_col) < updated_len as i64 {
                        let dirty = collect_dirty_offsets(&updated_offsets, &new_col, |_| {
                            Some(ScalarRef::Null)
                        });
                        if !dirty.is_empty() {
                            changed_columns.insert(pos);
                            updated_values.insert(pos, new_col);
                            dirty_offsets_by_col.insert(pos, dirty);
                            known_old_const.insert(pos, Scalar::Null);
                        }
                    }
                    continue;
                }
                if is_exact_const_stat(dt, col_id, old_st, truncate_lens) {
                    let c_val = old_st.min.clone();
                    let dirty =
                        collect_dirty_offsets(&updated_offsets, &new_col, |_| Some(c_val.as_ref()));
                    before_on_updated.insert(
                        pos,
                        BlockEntry::new_const_column(dt.clone(), c_val.clone(), updated_len),
                    );
                    if !dirty.is_empty() {
                        changed_columns.insert(pos);
                        updated_values.insert(pos, new_col);
                        dirty_offsets_by_col.insert(pos, dirty);
                        known_old_const.insert(pos, c_val);
                    }
                    continue;
                }
                if needs_full
                    && ((old_st.null_count == 0 && col_nulls(&new_col) > 0)
                        || is_definitely_out_of_range(dt, old_st, &new_col))
                {
                    changed_columns.insert(pos);
                    updated_values.insert(pos, new_col);
                    continue;
                }
            }

            if !needs_full && let Some(encoder) = &shared.single_leaf_encoders[pos] {
                match inspect_and_splice_non_dict_column(
                    shared.block_reader.parquet_read_schema(),
                    shared.stored_schema.fields[pos].name(),
                    &shared.single_field_levels[pos],
                    col_id,
                    &raw_by_col_id[&col_id],
                    block_meta.compression,
                    origin_num_rows,
                    &updated_offsets,
                    &new_col,
                    dt,
                    encoder,
                )? {
                    NonDictInspectOutcome::Unchanged(pre) => {
                        ready_passthrough_leaves.insert(leaf_offsets[pos], pre);
                        continue;
                    }
                    NonDictInspectOutcome::Changed(sp) => {
                        changed_columns.insert(pos);
                        updated_values.insert(pos, new_col);
                        ready_passthrough_leaves.insert(leaf_offsets[pos], sp.chunk);
                        spliced_stats_deltas.insert(pos, (sp.mem_size_delta, sp.null_count_delta));
                        continue;
                    }
                    NonDictInspectOutcome::Unsupported => {}
                }
            }
        }

        probe_candidates.push((pos, new_col));
    }

    if !probe_candidates.is_empty() {
        let probe_positions: Vec<usize> = probe_candidates.iter().map(|&(pos, _)| pos).collect();
        let Some(mut probed) = shared.block_reader.deserialize_selected_fields(
            &probe_positions,
            origin_num_rows,
            &raw_by_col_id,
            block_meta.compression,
            Some(row_selection(&updated_offsets, origin_num_rows)),
            field_levels,
        )?
        else {
            fallback_delta!(delta);
        };
        for (pos, new_col) in probe_candidates {
            let Some(old_entry) = probed.remove(&pos) else {
                fallback_delta!(delta);
            };
            let dirty = collect_dirty_offsets_entry(&updated_offsets, &old_entry, &new_col);
            before_on_updated.insert(pos, old_entry);
            if !dirty.is_empty() {
                changed_columns.insert(pos);
                updated_values.insert(pos, new_col);
                dirty_offsets_by_col.insert(pos, dirty);
            }
        }
    }

    // 5. Evaluate STORED computed columns on ONLY `updated_offsets`.
    if !spec.computed_columns.is_empty() {
        let mut needed = BTreeSet::new();
        let mut computed_positions = BTreeSet::new();
        for (pos, expr, _) in &spec.computed_columns {
            computed_positions.insert(*pos);
            needed.insert(*pos);
            needed.extend(
                expr.column_refs()
                    .keys()
                    .copied()
                    .filter(|&c| c < num_fields),
            );
        }
        let extra: Vec<usize> = needed
            .iter()
            .copied()
            .filter(|c| {
                !before_on_updated.contains_key(c)
                    && !matched_target.contains_key(c)
                    && (computed_positions.contains(c) || !updated_values.contains_key(c))
            })
            .collect();
        if !extra.is_empty() {
            let Some(loaded) = shared.block_reader.deserialize_selected_fields(
                &extra,
                origin_num_rows,
                &raw_by_col_id,
                block_meta.compression,
                Some(row_selection(&updated_offsets, origin_num_rows)),
                field_levels,
            )?
            else {
                fallback_delta!(delta);
            };
            before_on_updated.extend(loaded);
        }
        let dummy = BlockEntry::new_const_column(DataType::Null, Scalar::Null, updated_len);
        let mut eval_entries = Vec::with_capacity(num_fields);
        for c in 0..num_fields {
            if let Some(new_col) = updated_values.get(&c) {
                eval_entries.push(BlockEntry::Column(new_col.clone()));
            } else if needed.contains(&c) {
                let entry = match before_on_updated.get(&c) {
                    Some(e) => e.clone(),
                    None => {
                        let Some(e) = slice_matched(c)? else {
                            fallback_delta!(delta);
                        };
                        before_on_updated.insert(c, e.clone());
                        e
                    }
                };
                eval_entries.push(entry);
            } else {
                eval_entries.push(dummy.clone());
            }
        }
        for (pos, expr, dt) in &spec.computed_columns {
            let eval_block = DataBlock::new(eval_entries.clone(), updated_len);
            let value = Evaluator::new(&eval_block, &spec.func_ctx, &BUILTIN_FUNCTIONS)
                .run(expr)?
                .convert_to_full_column(dt, updated_len)
                .decode_owned();
            let old = match before_on_updated.get(pos) {
                Some(e) => e.clone(),
                None => {
                    let Some(e) = slice_matched(*pos)? else {
                        return Err(ErrorCode::Internal("missing computed column slice"));
                    };
                    before_on_updated.insert(*pos, e.clone());
                    e
                }
            };
            let dirty = collect_dirty_offsets_entry(&updated_offsets, &old, &value);
            eval_entries[*pos] = BlockEntry::Column(value.clone());
            delta.computed_values.insert(*pos, value.clone());
            if !dirty.is_empty() {
                changed_columns.insert(*pos);
                updated_values.insert(*pos, value);
                dirty_offsets_by_col.insert(*pos, dirty);
            }
        }
    }

    // 6. Zero-change no-op fast path.
    if changed_columns.is_empty() {
        drop((permit, read, old_bloom, upload_permit));
        shared
            .ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows: 0,
                update_rows: updated_rows_count,
                deleted_rows: 0,
            });
        shared.ctx.get_write_progress().incr(&ProgressValues {
            rows: updated_len,
            bytes: 0,
        });
        return Ok(TurboPatchOutcome::Done(Some(MatchedBlockUploadTask::Log(
            MutationLogs {
                entries: vec![MutationLogEntry::DoNothing],
                logical_updated_rows: updated_rows_count,
                logical_deleted_rows: 0,
            },
            BatchCompletion(None),
        ))));
    }

    // 7. Verify partition-key and cluster-key preservation (fall back if block must re-sort/split).
    let cluster_stats_gen = &shared.block_builder.cluster_stats_gen;
    let mut load_before = |c: usize| -> Result<Option<BlockEntry>> {
        if let Some(e) = before_on_updated.get(&c) {
            return Ok(Some(e.clone()));
        }
        if let Some(e) = slice_matched(c)? {
            before_on_updated.insert(c, e.clone());
            return Ok(Some(e));
        }
        let Some(mut m) = shared.block_reader.deserialize_selected_fields(
            &[c],
            origin_num_rows,
            &raw_by_col_id,
            block_meta.compression,
            Some(row_selection(&updated_offsets, origin_num_rows)),
            field_levels,
        )?
        else {
            return Ok(None);
        };
        let Some(e) = m.remove(&c) else {
            return Ok(None);
        };
        before_on_updated.insert(c, e.clone());
        Ok(Some(e))
    };

    if !cluster_stats_gen.partition_key_index.is_empty() {
        let Some(origin_part) = block_meta.partition_stats.as_ref().filter(|p| {
            p.partition_key_id.is_some() && p.partition_key_id == cluster_stats_gen.partition_key_id
        }) else {
            fallback_delta!(delta);
        };
        let touched = cluster_stats_gen
            .partition_key_index
            .iter()
            .any(|i| changed_columns.contains(i))
            || cluster_stats_gen.eval_operators.iter().any(|op| match op {
                BlockOperator::Map { exprs, .. } => exprs
                    .iter()
                    .any(|e| e.column_refs().keys().any(|c| changed_columns.contains(c))),
                _ => true,
            });
        if touched
            && !partition_keys_preserved(
                cluster_stats_gen,
                origin_part,
                num_fields,
                updated_len,
                |c| match updated_values.get(&c) {
                    Some(col) => Ok(Some(BlockEntry::Column(col.clone()))),
                    None => load_before(c),
                },
            )?
        {
            fallback_delta!(delta);
        }
    }

    let changed_cluster: Vec<usize> = spec
        .cluster_key_positions
        .iter()
        .copied()
        .filter(|p| changed_columns.contains(p))
        .collect();
    if !changed_cluster.is_empty() {
        if !cluster_stats_gen.matches_origin_cluster_key(block_meta.cluster_stats.as_ref()) {
            fallback_delta!(delta);
        }
        if evaluated_cluster_keys_changed(
            cluster_stats_gen,
            &changed_cluster,
            num_fields,
            updated_len,
            |c| {
                let Some(b) = load_before(c)? else {
                    return Ok(None);
                };
                let a = updated_values
                    .get(&c)
                    .map(|col| BlockEntry::Column(col.clone()))
                    .unwrap_or_else(|| b.clone());
                Ok(Some((b, a)))
            },
        )? {
            fallback_delta!(delta);
        }
    }
    drop((matched_target, before_on_updated));

    // 8. Passthrough unchanged cols, page-splice changed `!needs_full` cols (VARIANT columns),
    //    and batch-decode remaining changed / missing columns in one Parquet pass.
    let mut rebuild_columns = changed_columns.clone();
    let mut missing_columns = HashSet::new();
    for (pos, (leaves, _)) in shared.field_leaf_info.iter().enumerate() {
        let present = leaves
            .iter()
            .filter(|(id, _)| {
                block_meta.col_metas.contains_key(id) && raw_by_col_id.contains_key(id)
            })
            .count();
        if present == 0 {
            rebuild_columns.insert(pos);
            missing_columns.insert(pos);
        } else if present < leaves.len() {
            fallback_delta!(delta);
        }
    }

    let pq_comp = ParquetCompression::from(block_meta.compression);
    let mut passthrough_leaves = HashMap::with_capacity(num_fields);
    let mut encoded_fields = HashMap::with_capacity(rebuild_columns.len());
    let mut rebuilt_full = HashMap::with_capacity(rebuild_columns.len());
    let mut col_stats = StatisticsOfColumns::with_capacity(block_meta.col_stats.len());
    let mut block_size_delta: i64 = 0;

    let mut full_decode_pos = Vec::new();
    for pos in 0..num_fields {
        let (leaves, is_single) = &shared.field_leaf_info[pos];
        let lo = leaf_offsets[pos];
        if !rebuild_columns.contains(&pos) {
            for (j, &(col_id, _)) in leaves.iter().enumerate() {
                let pre = if let Some(ready) = ready_passthrough_leaves.remove(&(lo + j)) {
                    ready
                } else {
                    let Some(ColumnMeta::Parquet(sm)) = block_meta.col_metas.get(&col_id) else {
                        fallback_delta!(delta);
                    };
                    let Some(p) = passthrough_chunk_from_raw(
                        &raw_by_col_id[&col_id],
                        pq_comp,
                        sm.num_values as i64,
                    ) else {
                        fallback_delta!(delta);
                    };
                    p
                };
                passthrough_leaves.insert(lo + j, pre);
                if let Some(st) = block_meta.col_stats.get(&col_id) {
                    col_stats.insert(col_id, st.clone());
                }
            }
            continue;
        }

        if let Some((mem_delta, null_delta)) = spliced_stats_deltas.remove(&pos)
            && let Some(pre) = ready_passthrough_leaves.remove(&lo)
        {
            let col_id = leaves[0].0;
            passthrough_leaves.insert(lo, pre);
            block_size_delta += mem_delta;
            if let Some(old_st) = block_meta.col_stats.get(&col_id)
                && old_st.min == Scalar::Null
                && old_st.max == Scalar::Null
            {
                let mut st = old_st.clone();
                st.null_count = (old_st.null_count as i64 + null_delta).max(0) as u64;
                st.in_memory_size = (old_st.in_memory_size as i64 + mem_delta).max(0) as u64;
                col_stats.insert(col_id, st);
            }
            continue;
        }

        let is_missing = missing_columns.contains(&pos);
        let needs_full = is_missing
            || !*is_single
            || shared.block_builder.bloom_columns_map.contains_key(&pos)
            || shared.block_builder.ndv_columns_map.contains_key(&pos)
            || RangeIndex::supported_type(&shared.stored_types[pos]);
        if !needs_full
            && let Some(new_vals) = updated_values.get(&pos)
            && let Some(encoder) = &shared.single_leaf_encoders[pos]
        {
            let col_id = leaves[0].0;
            if let NonDictInspectOutcome::Changed(sp) = inspect_and_splice_non_dict_column(
                shared.block_reader.parquet_read_schema(),
                shared.stored_schema.fields[pos].name(),
                &shared.single_field_levels[pos],
                col_id,
                &raw_by_col_id[&col_id],
                block_meta.compression,
                origin_num_rows,
                &updated_offsets,
                new_vals,
                &shared.stored_types[pos],
                encoder,
            )? {
                passthrough_leaves.insert(lo, sp.chunk);
                block_size_delta += sp.mem_size_delta;
                if let Some(old_st) = block_meta.col_stats.get(&col_id)
                    && old_st.min == Scalar::Null
                    && old_st.max == Scalar::Null
                {
                    let mut st = old_st.clone();
                    st.null_count = (old_st.null_count as i64 + sp.null_count_delta).max(0) as u64;
                    st.in_memory_size =
                        (old_st.in_memory_size as i64 + sp.mem_size_delta).max(0) as u64;
                    col_stats.insert(col_id, st);
                }
                continue;
            }
        }
        if !is_missing && !known_old_const.contains_key(&pos) {
            full_decode_pos.push(pos);
        }
    }

    let mut full_decoded = if full_decode_pos.is_empty() {
        HashMap::new()
    } else {
        let Some(d) = shared.block_reader.deserialize_selected_fields(
            &full_decode_pos,
            origin_num_rows,
            &raw_by_col_id,
            block_meta.compression,
            None,
            field_levels,
        )?
        else {
            fallback_delta!(delta);
        };
        d
    };

    let mut full_src_opt: Option<Vec<RowPtr>> = None;
    for &pos in &rebuild_columns {
        let (leaves, is_single) = &shared.field_leaf_info[pos];
        let lo = leaf_offsets[pos];
        if (lo..lo + leaves.len()).all(|i| passthrough_leaves.contains_key(&i)) {
            continue;
        }
        let is_missing = missing_columns.contains(&pos);
        let used_const_old = !is_missing && known_old_const.contains_key(&pos);
        let old_entry = if is_missing {
            BlockEntry::new_const_column(
                shared.stored_types[pos].clone(),
                shared.block_reader.default_value(pos).clone(),
                origin_num_rows,
            )
        } else if let Some(c_val) = known_old_const.remove(&pos) {
            BlockEntry::new_const_column(shared.stored_types[pos].clone(), c_val, origin_num_rows)
        } else {
            let Some(e) = full_decoded.remove(&pos) else {
                fallback_delta!(delta);
            };
            e
        };
        let new_entry = if let Some(new_vals) = updated_values.get(&pos) {
            let src = full_src_opt.get_or_insert_with(|| {
                let mut s: Vec<RowPtr> = (0..origin_num_rows as u32)
                    .map(|row_index| RowPtr {
                        chunk_index: 0,
                        row_index,
                    })
                    .collect();
                for (i, &off) in updated_offsets.iter().enumerate() {
                    s[off as usize] = RowPtr {
                        chunk_index: 1,
                        row_index: i as u32,
                    };
                }
                s
            });
            let computed_dirty;
            let dirty_offs: &[u32] = match dirty_offsets_by_col.get(&pos) {
                Some(d) => d.as_slice(),
                None => {
                    computed_dirty = collect_dirty_offsets(&updated_offsets, new_vals, |i| {
                        old_entry.index(updated_offsets[i] as usize)
                    });
                    computed_dirty.as_slice()
                }
            };
            let old_col = old_entry.to_column().decode_owned();
            let old_mem = if is_missing {
                0
            } else {
                old_col.memory_size(false) as i64
            };
            let patched = patch_column(
                old_col,
                std::iter::once(new_vals.clone()),
                &shared.stored_types[pos],
                src,
            );
            block_size_delta += patched.memory_size(false) as i64 - old_mem;
            let spliced = if !is_missing
                && !used_const_old
                && *is_single
                && let Some(encoder) = &shared.single_leaf_encoders[pos]
            {
                splice_from_patched_column(
                    &raw_by_col_id[&leaves[0].0],
                    &patched,
                    dirty_offs,
                    pq_comp,
                    encoder,
                )?
            } else {
                None
            };
            let entry = BlockEntry::Column(patched);
            if let Some(pre) = spliced {
                passthrough_leaves.insert(lo, pre);
            } else {
                encoded_fields.insert(pos, entry.clone());
            }
            entry
        } else {
            block_size_delta += old_entry.value().memory_size(false) as i64;
            encoded_fields.insert(pos, old_entry.clone());
            old_entry
        };
        rebuilt_full.insert(pos, new_entry);
    }

    // 9. Incremental `.bf` Bloom, partial HLL, partial `col_stats`, and zero-copy Parquet assembly.
    let (block_location, block_id) = shared
        .block_builder
        .meta_locations
        .gen_block_location(shared.block_builder.table_meta_timestamps);
    let bloom_location = shared
        .block_builder
        .meta_locations
        .block_bloom_index_location(&block_id);
    let Some(spliced_bloom) = splice_bloom_index(
        old_bloom,
        block_meta.bloom_filter_index_location.is_some(),
        &shared.bloom_splice_plan,
        &rebuild_columns,
        &rebuilt_full,
        origin_num_rows,
        shared.ctx.get_function_context()?,
        shared.block_builder.write_settings.bloom_index_type,
        bloom_location,
    )?
    else {
        fallback_delta!(delta);
    };

    // No further fallback paths exist below; release the prefetch permit early (`upload_permit`
    // already accounts for the output block budget) so the next remote block GET can start while
    // HLL, column statistics, and Parquet encoding finish.
    drop((permit, read, raw_by_col_id, updated_values, delta));

    let mut column_distinct_count = spliced_bloom.column_distinct_count;

    let mut sub_ndv_map = BTreeMap::new();
    let mut sub_ndv_entries = Vec::new();
    for (&field_idx, field) in &shared.block_builder.ndv_columns_map {
        if rebuild_columns.contains(&field_idx)
            && let Some(e) = rebuilt_full.get(&field_idx)
        {
            sub_ndv_map.insert(sub_ndv_entries.len(), field.clone());
            sub_ndv_entries.push(e.clone());
        }
    }
    let column_hlls = if !sub_ndv_map.is_empty() {
        let mut sb = BlockStatsBuilder::new(&sub_ndv_map, None, None)?;
        sb.add_block(&DataBlock::new(sub_ndv_entries, origin_num_rows))?;
        let hlls = sb
            .finalize_with_top_n()?
            .and_then(|s| (!s.hll.is_empty()).then_some(s.hll));
        if let Some(hlls) = &hlls {
            for (k, v) in hlls {
                if let Entry::Vacant(e) = column_distinct_count.entry(*k) {
                    e.insert(v.count());
                }
            }
        }
        hlls.map(|h| {
            if shared.block_builder.serialize_hll {
                encode_column_hll(&h).map(BlockHLLState::Serialized)
            } else {
                Ok(BlockHLLState::Deserialized(h))
            }
        })
        .transpose()?
    } else {
        None
    };

    let (mut stat_pos, mut stat_entries) = (Vec::new(), Vec::new());
    for &pos in &rebuild_columns {
        if let Some(e) = rebuilt_full.get(&pos) {
            stat_pos.push(pos);
            stat_entries.push(e.clone());
        }
    }
    if !stat_pos.is_empty() {
        let sub_schema = Arc::new(shared.stored_schema.project(&stat_pos));
        col_stats.extend(gen_columns_statistics(
            &DataBlock::new(stat_entries, origin_num_rows),
            Some(column_distinct_count),
            &sub_schema,
            &shared.block_builder.write_settings.col_stats_truncate_lens,
            HashMap::new(),
        )?);
    }
    drop(rebuilt_full);

    let ws = &shared.block_builder.write_settings;
    let needs_custom_ndv_props = ws.enable_parquet_dictionary
        && origin_num_rows > 0
        && encoded_fields.keys().any(|&pos| {
            shared.field_leaf_info[pos].0.iter().any(|&(col_id, _)| {
                col_stats
                    .get(&col_id)
                    .and_then(|st| st.distinct_of_values)
                    .is_some_and(|ndv| (ndv as f64 / origin_num_rows as f64) > 0.5)
            })
        });
    let out_props = if needs_custom_ndv_props {
        let mut encoded_pos: Vec<usize> = encoded_fields.keys().copied().collect();
        encoded_pos.sort_unstable();
        let sub_schema = shared.stored_schema.project(&encoded_pos);
        Arc::new(build_parquet_writer_properties(
            ws.table_compression,
            ws.enable_parquet_dictionary,
            Some(&col_stats),
            None,
            origin_num_rows,
            &sub_schema,
            ws.data_page_rows,
            ws.data_page_bytes,
            ws.string_dictionary_page_size,
        ))
    } else {
        shared.base_writer_props.clone()
    };
    let SerializedParquet { payload, metadata } = assemble_parquet_with_passthrough_plan(
        &shared.assemble_plan,
        &shared.arrow_schema,
        out_props,
        origin_num_rows,
        passthrough_leaves,
        encoded_fields,
    )?;

    let col_metas = column_parquet_metas(&metadata, &shared.stored_schema)?;
    let buffer = Buffer::from(payload);
    let block_indexes = PendingBlockIndexOutput {
        bloom: spliced_bloom.pending,
        ..Default::default()
    };
    let new_block_meta = BlockMeta {
        row_count: origin_num_rows as u64,
        block_size: (block_meta.block_size as i64 + block_size_delta).max(1) as u64,
        file_size: buffer.len() as u64,
        col_stats,
        col_metas,
        cluster_stats: cluster_stats_gen
            .matches_origin_cluster_key(block_meta.cluster_stats.as_ref())
            .then(|| block_meta.cluster_stats.clone())
            .flatten(),
        partition_stats: (!cluster_stats_gen.partition_key_index.is_empty())
            .then(|| block_meta.partition_stats.clone())
            .flatten(),
        location: block_location,
        bloom_filter_index_location: block_indexes
            .bloom
            .as_ref()
            .map(|v| v.file.location.clone()),
        bloom_filter_index_size: block_indexes.bloom.as_ref().map_or(0, |v| v.file.size()),
        ngram_filter_index_size: None,
        vector_index_size: None,
        vector_index_location: None,
        vector_index_metas: Some(Vec::new()),
        spatial_index_size: None,
        spatial_index_location: None,
        spatial_stats: None,
        vector_stats: None,
        packed_vector_stats: None,
        compression: ws.table_compression.into(),
        inverted_index_size: None,
        inverted_index_metas: Some(Vec::new()),
        virtual_path_statistics: None,
        column_groups: Vec::new(),
        virtual_block_meta: None,
        create_on: Some(Utc::now()),
    };

    let touches_variant = rebuild_columns.iter().any(|&pos| {
        matches!(
            shared.stored_types[pos].remove_nullable(),
            DataType::Variant
        )
    });
    let path_statistics = block_meta.retained_empty_draft_path_statistics(
        touches_variant,
        shared.block_builder.json_path_statistics_builder.is_some(),
    );

    shared
        .ctx
        .mutation_state()
        .add_mutation_status(MutationStatus {
            insert_rows: 0,
            update_rows: updated_rows_count,
            deleted_rows: 0,
        });
    Ok(TurboPatchOutcome::Done(Some(
        MatchedBlockUploadTask::Upload(
            Box::new((
                shared.upload_operator.clone(),
                index.clone(),
                BlockSerialization {
                    block_raw_data: buffer,
                    block_meta: new_block_meta,
                    block_indexes,
                    virtual_column_state: None,
                    path_statistics,
                    column_hlls,
                    column_top_n: None,
                },
                origin_num_rows,
                (updated_rows_count, 0),
                Some(upload_permit),
                shared.concurrent_upload,
                Some(shared.ctx.get_write_progress()),
                true,
            )),
            BatchCompletion(None),
        ),
    )))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn test_col_stats_const_and_range_prechecks() {
        let empty_trunc = BTreeMap::new();

        // 1. Float64 0.0 must NEVER be treated as exact constant because stored block could hold -0.0.
        let float_dt = DataType::Number(NumberDataType::Float64);
        let float_zero_st = ColumnStatistics::new(
            Scalar::Number(NumberScalar::Float64(0.0.into())),
            Scalar::Number(NumberScalar::Float64(0.0.into())),
            0,
            64,
            Some(1),
        );
        assert!(!is_exact_const_stat(
            &float_dt,
            1,
            &float_zero_st,
            &empty_trunc
        ));
        let neg_zero_col = Float64Type::from_data(vec![-0.0]);
        assert!(!is_definitely_out_of_range(
            &float_dt,
            &float_zero_st,
            &neg_zero_col
        ));

        // 2. Integer exact const & out-of-range check, plus schema-evolved width mismatch safety.
        let i64_dt = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64)));
        let i64_const_st = ColumnStatistics::new(
            Scalar::Number(NumberScalar::Int64(42)),
            Scalar::Number(NumberScalar::Int64(42)),
            0,
            64,
            Some(1),
        );
        assert!(is_exact_const_stat(&i64_dt, 2, &i64_const_st, &empty_trunc));
        assert!(!is_definitely_out_of_range(
            &i64_dt,
            &i64_const_st,
            &Int64Type::from_opt_data(vec![Some(42), None]),
        ));
        assert!(is_definitely_out_of_range(
            &i64_dt,
            &i64_const_st,
            &Int64Type::from_opt_data(vec![Some(42), Some(43)]),
        ));

        // Legacy Int32 stats on widened Int64 column must NOT match.
        let i32_legacy_st = ColumnStatistics::new(
            Scalar::Number(NumberScalar::Int32(42)),
            Scalar::Number(NumberScalar::Int32(42)),
            0,
            32,
            Some(1),
        );
        assert!(!is_exact_const_stat(
            &i64_dt,
            2,
            &i32_legacy_st,
            &empty_trunc
        ));
        assert!(!is_definitely_out_of_range(
            &i64_dt,
            &i32_legacy_st,
            &Int64Type::from_data(vec![100]),
        ));

        // 3. String exact const requires len < STATS_STRING_PREFIX_LEN (16) and no custom truncate len.
        let str_dt = DataType::String;
        let short_st = ColumnStatistics::new(
            Scalar::String("active".to_string()),
            Scalar::String("active".to_string()),
            0,
            64,
            Some(1),
        );
        assert!(is_exact_const_stat(&str_dt, 3, &short_st, &empty_trunc));
        assert!(!is_exact_const_stat(
            &str_dt,
            3,
            &short_st,
            &BTreeMap::from([(3, 4usize)]),
        ));
        let len16 = "a".repeat(STATS_STRING_PREFIX_LEN);
        let len16_st = ColumnStatistics::new(
            Scalar::String(len16.clone()),
            Scalar::String(len16),
            0,
            64,
            Some(1),
        );
        assert!(!is_exact_const_stat(&str_dt, 3, &len16_st, &empty_trunc));
        assert!(is_definitely_out_of_range(
            &str_dt,
            &short_st,
            &StringType::from_data(vec!["zebra"]),
        ));

        // 4. Decimal precision/scale and width check.
        let sz24_2 = DecimalSize::new(24, 2).unwrap();
        let dec_dt = DataType::Decimal(sz24_2);
        let dec_st = ColumnStatistics::new(
            Scalar::Decimal(DecimalScalar::Decimal128(1000, sz24_2)),
            Scalar::Decimal(DecimalScalar::Decimal128(1000, sz24_2)),
            0,
            64,
            Some(1),
        );
        assert!(is_exact_const_stat(&dec_dt, 4, &dec_st, &empty_trunc));
        let mismatched_scale_dt = DataType::Decimal(DecimalSize::new(24, 4).unwrap());
        assert!(!is_exact_const_stat(
            &mismatched_scale_dt,
            4,
            &dec_st,
            &empty_trunc
        ));
        let mismatched_width_dt = DataType::Decimal(DecimalSize::new(12, 2).unwrap());
        assert!(!is_exact_const_stat(
            &mismatched_width_dt,
            4,
            &dec_st,
            &empty_trunc
        ));

        // 5. Nullable 1-field Tuple must NOT be treated as top-level all-NULL from leaf stats.
        let nullable_tup1 =
            DataType::Nullable(Box::new(DataType::Tuple(vec![DataType::Nullable(
                Box::new(DataType::Number(NumberDataType::Int32)),
            )])));
        assert!(!is_top_level_nullable_scalar(&nullable_tup1));
        assert!(is_top_level_nullable_scalar(&i64_dt));
    }
}
