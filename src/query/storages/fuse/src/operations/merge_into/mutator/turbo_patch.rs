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
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_hashtable::RowPtr;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storage::MutationStatus;
use databend_storages_common_blocks::SerializedParquet;
use databend_storages_common_blocks::assemble_parquet_with_passthrough;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_index::Index;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::encode_column_hll;
use opendal::Buffer;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::basic::Compression as ParquetCompression;

use super::MatchedOpsResult;
use super::PatchSpec;
use super::block_patch::cast_column;
use super::block_patch::patch_column;
use super::block_patch::same_value;
use super::bloom_splice::splice_bloom_index;
use super::cluster_order::evaluated_cluster_keys_changed;
use super::cluster_order::partition_keys_preserved;
use super::cow_pipeline::BatchCompletion;
use super::cow_pipeline::ByteBudgetPermit;
use super::cow_pipeline::MatchedBlockUploadTask;
use super::in_place_pipeline::InPlacePatchShared;
use super::multiple_source_rows_matched;
use super::parquet_splice::passthrough_chunk_from_raw;
use super::parquet_splice::splice_from_patched_column;
use super::parquet_splice::splice_from_touched_pages;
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
use crate::statistics::gen_columns_statistics;

pub(super) enum TurboPatchOutcome {
    Done(Option<MatchedBlockUploadTask>),
    Fallback {
        runs: Vec<DataBlock>,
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
    macro_rules! fallback {
        () => {
            return Ok(TurboPatchOutcome::Fallback {
                runs,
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
        fallback!();
    }
    let offset_to_sorted: AHashMap<u32, u32> = matched_offsets
        .iter()
        .enumerate()
        .map(|(i, &off)| (off, i as u32))
        .collect();

    let mut raw_by_col_id = HashMap::new();
    for (col_id, item) in read.columns_chunks()? {
        match item {
            DataItem::RawData(buf) => {
                raw_by_col_id.insert(col_id, buf);
            }
            DataItem::ColumnArray(_) => fallback!(),
        }
    }

    // 2. Decode ONLY matched rows of `spec.target_columns` in one batched RowSelection pass.
    let target_positions: Vec<usize> = spec.target_columns.iter().map(|&(pos, _)| pos).collect();
    let Some(matched_target) = shared.block_reader.deserialize_selected_fields(
        &target_positions,
        origin_num_rows,
        &raw_by_col_id,
        block_meta.compression,
        Some(row_selection(&matched_offsets, origin_num_rows)),
        field_levels,
    )?
    else {
        fallback!();
    };

    // 3. Evaluate matched clauses on ONLY the matched rows.
    let mut seen_updated: AHashMap<u32, (usize, usize)> =
        AHashMap::with_capacity(matched_offsets.len());
    let mut updates: Vec<DataBlock> = Vec::with_capacity(runs.len());
    for run in &runs {
        if run.is_empty() {
            continue;
        }
        let num_rows = run.num_rows();
        let run_sorted: Vec<u32> = row_offsets(run, 0)
            .iter()
            .map(|o| offset_to_sorted[o])
            .collect();
        let mut entries = run.columns().to_vec();
        if spec.wrap_row_id {
            entries[0] = entries[0].to_column().wrap_nullable(None).into();
        }
        for &(pos, wrap_nullable) in &spec.target_columns {
            let entry = matched_target[&pos].take(run_sorted.as_slice())?;
            entries.push(if wrap_nullable {
                entry.to_column().wrap_nullable(None).into()
            } else {
                entry
            });
        }
        let MatchedOpsResult {
            delete_row_ids,
            updated,
        } = spec.ops.apply(DataBlock::new(entries, num_rows))?;
        if delete_row_ids.iter().any(|b| !b.is_empty()) {
            fallback!();
        }
        if updated.is_empty() {
            continue;
        }
        let chunk_idx = updates.len();
        for (row_idx, offset) in row_offsets(&updated, 0).into_iter().enumerate() {
            if seen_updated.insert(offset, (chunk_idx, row_idx)).is_some() {
                return Err(multiple_source_rows_matched());
            }
        }
        let values = spec
            .update_columns
            .iter()
            .map(|(field, _, dt)| {
                let e = updated.get_by_offset(spec.ops.value_position(*field));
                Ok(cast_column(e, updated.num_rows(), dt, &spec.func_ctx)?.into())
            })
            .collect::<Result<Vec<_>>>()?;
        updates.push(DataBlock::new(values, updated.num_rows()));
    }
    if seen_updated.is_empty() {
        return Ok(TurboPatchOutcome::Done(None));
    }

    let mut updated_rows: Vec<(u32, usize, usize)> = seen_updated
        .into_iter()
        .map(|(off, (c, r))| (off, c, r))
        .collect();
    updated_rows.sort_unstable_by_key(|&(off, _, _)| off);
    let updated_offsets: Vec<u32> = updated_rows.iter().map(|&(off, _, _)| off).collect();
    let updated_sorted: Vec<u32> = updated_offsets
        .iter()
        .map(|o| offset_to_sorted[o])
        .collect();
    let updated_len = updated_offsets.len();
    let all_matched_updated = updated_len == matched_offsets.len();
    let updated_rows_count = updated_len as u64;

    // 4. Identify changed assigned columns and compact their updated values (`updated_values`).
    let mut changed_columns = BTreeSet::new();
    let mut updated_values: HashMap<usize, Column> = HashMap::new();
    let patch_src: Vec<RowPtr> = updated_rows
        .iter()
        .map(|&(_, c, r)| RowPtr {
            chunk_index: c as u32,
            row_index: r as u32,
        })
        .collect();
    for (k, (_, pos, dt)) in spec.update_columns.iter().enumerate() {
        let Some(old_entry) = matched_target.get(pos) else {
            fallback!();
        };
        let unchanged = updated_rows.iter().enumerate().all(|(i, &(_, c, r))| {
            match (
                old_entry.index(updated_sorted[i] as usize),
                updates[c].get_by_offset(k).index(r),
            ) {
                (Some(old), Some(new)) => same_value(old, new),
                _ => false,
            }
        });
        if !unchanged {
            let patch_cols: Vec<Column> = updates
                .iter()
                .map(|u| u.get_by_offset(k).to_column())
                .collect();
            let downcast = Column::take_downcast_column_vec(&patch_cols);
            changed_columns.insert(*pos);
            updated_values.insert(
                *pos,
                Column::take_column_vec_indices(&downcast, dt.clone(), &patch_src),
            );
        }
    }
    drop(updates);

    let mut before_on_updated: HashMap<usize, BlockEntry> = HashMap::new();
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

    // 5. Evaluate STORED computed columns on ONLY `updated_offsets`.
    if !spec.computed_columns.is_empty() {
        let mut needed = BTreeSet::new();
        for (pos, expr, _) in &spec.computed_columns {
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
            .filter(|c| !matched_target.contains_key(c))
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
                fallback!();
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
                            fallback!();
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
            let old = before_on_updated
                .get(pos)
                .ok_or_else(|| ErrorCode::Internal("missing computed column slice"))?;
            let unchanged = (0..updated_len).all(|i| match (old.index(i), value.index(i)) {
                (Some(o), Some(n)) => same_value(o, n),
                _ => false,
            });
            eval_entries[*pos] = BlockEntry::Column(value.clone());
            if !unchanged {
                changed_columns.insert(*pos);
                updated_values.insert(*pos, value);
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
            fallback!();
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
            fallback!();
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
            fallback!();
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
            fallback!();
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
            fallback!();
        }
    }

    let pq_comp = ParquetCompression::from(block_meta.compression);
    let mut passthrough_leaves = HashMap::with_capacity(num_fields);
    let mut encoded_fields = HashMap::with_capacity(rebuild_columns.len());
    let mut rebuilt_full = HashMap::with_capacity(rebuild_columns.len());
    let mut col_stats = StatisticsOfColumns::with_capacity(block_meta.col_stats.len());
    let mut block_size_delta: i64 = 0;

    let mut leaf_offsets = Vec::with_capacity(num_fields);
    let mut cur_leaf = 0usize;
    for (leaves, _) in &shared.field_leaf_info {
        leaf_offsets.push(cur_leaf);
        cur_leaf += leaves.len();
    }

    let mut full_decode_pos = Vec::new();
    for pos in 0..num_fields {
        let (leaves, is_single) = &shared.field_leaf_info[pos];
        let lo = leaf_offsets[pos];
        if !rebuild_columns.contains(&pos) {
            for (j, &(col_id, _)) in leaves.iter().enumerate() {
                let Some(ColumnMeta::Parquet(sm)) = block_meta.col_metas.get(&col_id) else {
                    fallback!();
                };
                let Some(pre) = passthrough_chunk_from_raw(
                    &raw_by_col_id[&col_id],
                    pq_comp,
                    sm.num_values as i64,
                ) else {
                    fallback!();
                };
                passthrough_leaves.insert(lo + j, pre);
                if let Some(st) = block_meta.col_stats.get(&col_id) {
                    col_stats.insert(col_id, st.clone());
                }
            }
            continue;
        }
        let is_missing = missing_columns.contains(&pos);
        let needs_full = is_missing
            || !*is_single
            || shared.block_builder.bloom_columns_map.contains_key(&pos)
            || shared.block_builder.ndv_columns_map.contains_key(&pos)
            || RangeIndex::supported_type(&shared.stored_types[pos]);
        if !needs_full && let Some(new_vals) = updated_values.get(&pos) {
            let col_id = leaves[0].0;
            if let Some(sp) = splice_from_touched_pages(
                &shared.block_reader,
                pos,
                &shared.single_field_levels[pos],
                col_id,
                &raw_by_col_id[&col_id],
                block_meta.compression,
                origin_num_rows,
                &updated_offsets,
                new_vals,
                &shared.stored_types[pos],
                &shared.arrow_schema.fields()[pos],
                &shared.non_dict_page_props[pos],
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
        if !is_missing {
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
            fallback!();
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
        let old_entry = if is_missing {
            BlockEntry::new_const_column(
                shared.stored_types[pos].clone(),
                shared.block_reader.default_value(pos).clone(),
                origin_num_rows,
            )
        } else {
            let Some(e) = full_decoded.remove(&pos) else {
                fallback!();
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
            let old_mem = if is_missing {
                0
            } else {
                old_entry.value().memory_size(false) as i64
            };
            let patched = patch_column(
                old_entry.to_column().decode_owned(),
                std::iter::once(new_vals.clone()),
                &shared.stored_types[pos],
                src,
            );
            block_size_delta += patched.memory_size(false) as i64 - old_mem;
            let spliced = if !is_missing && *is_single {
                splice_from_patched_column(
                    &raw_by_col_id[&leaves[0].0],
                    &patched,
                    &updated_offsets,
                    &shared.arrow_schema.fields()[pos],
                    pq_comp,
                    &shared.non_dict_page_props[pos],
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
        &shared.block_builder.bloom_columns_map,
        &rebuild_columns,
        &rebuilt_full,
        origin_num_rows,
        shared.ctx.get_function_context()?,
        shared.block_builder.write_settings.bloom_index_type,
        bloom_location,
    )?
    else {
        fallback!();
    };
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

    let ws = &shared.block_builder.write_settings;
    let out_props = Arc::new(build_parquet_writer_properties(
        ws.table_compression,
        ws.enable_parquet_dictionary,
        Some(&col_stats),
        None,
        origin_num_rows,
        &shared.stored_schema,
        ws.data_page_rows,
        ws.data_page_bytes,
        ws.string_dictionary_page_size,
    ));
    let SerializedParquet { payload, metadata } = assemble_parquet_with_passthrough(
        &shared.arrow_schema,
        out_props,
        origin_num_rows,
        passthrough_leaves,
        encoded_fields,
    )?;
    drop((permit, read, raw_by_col_id, rebuilt_full, updated_values));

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
