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

//! Partition-key and expression cluster-key preservation checks for in-place block updates.
//! Shared by both [`super::BlockPatch`] and [`super::turbo_patch`].

use std::collections::BTreeSet;
use std::collections::HashMap;

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_sql::evaluator::BlockOperator;
use databend_storages_common_table_meta::meta::PartitionStatistics;

use super::block_patch::same_value;
use crate::statistics::ClusterStatsGenerator;

fn collect_eval_cols(
    generator: &ClusterStatsGenerator,
    expected_base: usize,
    out: &mut BTreeSet<usize>,
) -> bool {
    for op in &generator.eval_operators {
        let BlockOperator::Map {
            exprs,
            projections: None,
        } = op
        else {
            return false;
        };
        for expr in exprs {
            out.extend(
                expr.column_refs()
                    .keys()
                    .copied()
                    .filter(|&c| c < expected_base),
            );
        }
    }
    true
}

fn eval_on_slice(
    generator: &ClusterStatsGenerator,
    expected_base: usize,
    slice_len: usize,
    needs_eval: bool,
    referenced: &BTreeSet<usize>,
    mut load_col: impl FnMut(usize) -> Result<Option<BlockEntry>>,
) -> Result<Option<DataBlock>> {
    let dummy = BlockEntry::new_const_column(DataType::Null, Scalar::Null, slice_len);
    let mut cols = Vec::with_capacity(expected_base);
    for col_idx in 0..expected_base {
        if referenced.contains(&col_idx) {
            let Some(entry) = load_col(col_idx)? else {
                return Ok(None);
            };
            cols.push(entry);
        } else {
            cols.push(dummy.clone());
        }
    }
    let block = DataBlock::new(cols, slice_len);
    if !needs_eval {
        return Ok(Some(block));
    }
    Ok(Some(
        generator
            .eval_operators
            .iter()
            .try_fold(block, |b, op| op.execute(&generator.func_ctx, b))?,
    ))
}

/// Evaluates expression `CLUSTER BY` keys over ONLY the updated rows (`slice_len`) and returns
/// `true` if any evaluated cluster key value changed (or if a direct cluster key column changed
/// or expression evaluation cannot be isolated).
pub(super) fn evaluated_cluster_keys_changed(
    generator: &ClusterStatsGenerator,
    changed_cluster_positions: &[usize],
    base_cols: usize,
    slice_len: usize,
    mut load_before_after: impl FnMut(usize) -> Result<Option<(BlockEntry, BlockEntry)>>,
) -> Result<bool> {
    if generator.eval_operators.is_empty()
        || generator.vector_operator().is_some()
        || generator
            .stats_keys()
            .iter()
            .any(|k| k.source_column_id.is_some() && changed_cluster_positions.contains(&k.offset))
    {
        return Ok(true);
    }
    let expected_base = generator
        .out_fields
        .len()
        .saturating_sub(generator.extra_key_num);
    let mut referenced = BTreeSet::new();
    if expected_base > base_cols || !collect_eval_cols(generator, expected_base, &mut referenced) {
        return Ok(true);
    }
    if slice_len == 0 {
        return Ok(false);
    }

    let mut before_map = HashMap::with_capacity(referenced.len());
    let mut after_map = HashMap::with_capacity(referenced.len());
    for &c in &referenced {
        let Some((b, a)) = load_before_after(c)? else {
            return Ok(true);
        };
        before_map.insert(c, b);
        after_map.insert(c, a);
    }
    let (Some(before_eval), Some(after_eval)) = (
        eval_on_slice(
            generator,
            expected_base,
            slice_len,
            true,
            &referenced,
            |c| Ok(before_map.remove(&c)),
        )?,
        eval_on_slice(
            generator,
            expected_base,
            slice_len,
            true,
            &referenced,
            |c| Ok(after_map.remove(&c)),
        )?,
    ) else {
        return Ok(true);
    };

    for key in generator.stats_keys() {
        if key.source_column_id.is_some() {
            continue;
        }
        if key.offset >= before_eval.num_columns() || key.offset >= after_eval.num_columns() {
            return Ok(true);
        }
        let (b_col, a_col) = (
            before_eval.get_by_offset(key.offset),
            after_eval.get_by_offset(key.offset),
        );
        for row in 0..slice_len {
            let same = match (b_col.index(row), a_col.index(row)) {
                (Some(l), Some(r)) => same_value(l, r),
                _ => false,
            };
            if !same {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Evaluates `PARTITION BY` keys over ONLY the updated rows (`slice_len`) after the update and
/// returns `true` iff every updated row keeps `origin_partition_stats.values`.
pub(super) fn partition_keys_preserved(
    generator: &ClusterStatsGenerator,
    origin_partition_stats: &PartitionStatistics,
    base_cols: usize,
    slice_len: usize,
    load_after: impl FnMut(usize) -> Result<Option<BlockEntry>>,
) -> Result<bool> {
    if generator.partition_key_index.len() != origin_partition_stats.values.len() {
        return Ok(false);
    }
    if slice_len == 0 {
        return Ok(true);
    }
    let needs_eval = generator
        .partition_key_index
        .iter()
        .any(|&i| i >= base_cols);
    let expected_base = if needs_eval {
        generator
            .out_fields
            .len()
            .saturating_sub(generator.extra_key_num)
    } else {
        base_cols
    };
    if expected_base > base_cols {
        return Ok(false);
    }
    let mut referenced: BTreeSet<usize> = generator
        .partition_key_index
        .iter()
        .copied()
        .filter(|&i| i < expected_base)
        .collect();
    if needs_eval && !collect_eval_cols(generator, expected_base, &mut referenced) {
        return Ok(false);
    }
    let Some(evaluated) = eval_on_slice(
        generator,
        expected_base,
        slice_len,
        needs_eval,
        &referenced,
        load_after,
    )?
    else {
        return Ok(false);
    };
    for (&part_idx, expected_val) in generator
        .partition_key_index
        .iter()
        .zip(&origin_partition_stats.values)
    {
        if part_idx >= evaluated.num_columns() {
            return Ok(false);
        }
        let col = evaluated.get_by_offset(part_idx);
        for row in 0..slice_len {
            if !col
                .index(row)
                .is_some_and(|actual| same_value(actual, expected_val.as_ref()))
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}
